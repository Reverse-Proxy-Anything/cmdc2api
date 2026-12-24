package server

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"
)

// ---------- 请求体读取（413 排空模式） ----------

var errBodyTooLarge = errors.New("body too large")

// drainLimit 413 请求体超限拒绝后的排空上限：继续读取并丢弃剩余部分以复用 keep-alive 连接，
// 确保客户端能正常接收 413 响应而非连接被直接重置；若超额上传超过该上限则强制关闭。
const drainLimit = 32 << 20

type limitedReader struct {
	r         io.Reader
	remaining int64
}

func (l *limitedReader) Read(p []byte) (int, error) {
	n, err := l.r.Read(p)
	l.remaining -= int64(n)
	if l.remaining < 0 {
		return n, errBodyTooLarge
	}
	return n, err
}

// readBody 读取并校验请求体。超限/坏 JSON 时已按出站协议写好错误响应，返回 false。
// ew 决定错误体形状：入站协议决定错误形状，读体阶段同样不能硬编码 Anthropic 形状，
// 否则 OpenAI 端点会在开流前吐出下游 SDK 解析不了的错误体。
func (s *Server) readBody(w http.ResponseWriter, r *http.Request, ew ErrorWriter) ([]byte, bool) {
	lr := &limitedReader{r: r.Body, remaining: s.cfg.MaxBodyBytes}
	data, err := io.ReadAll(lr)
	if errors.Is(err, errBodyTooLarge) {
		_, _ = io.Copy(io.Discard, io.LimitReader(r.Body, drainLimit))
		mb := s.cfg.MaxBodyBytes / (1 << 20)
		ew.Write(w, http.StatusRequestEntityTooLarge, "invalid_request_error",
			fmt.Sprintf("Request body exceeds %dMB limit", mb), 0)
		return nil, false
	}
	if err != nil {
		ew.Write(w, http.StatusBadRequest, "invalid_request_error", "Invalid JSON body", 0)
		return nil, false
	}
	if !json.Valid(data) {
		ew.Write(w, http.StatusBadRequest, "invalid_request_error", "Invalid JSON body", 0)
		return nil, false
	}
	return data, true
}

// ---------- 鉴权 ----------

// missingAPIKeyMessage 三端点共用的 401 文案。只有「确实没发 key」才会走到这里，
// 因此文案点明期望的 cmdc key 形状（通常为 user_ 前缀）——按前缀过滤 key 会把
// 「发了但格式不对」误报成「没发」，那种情况一律透传上游、由上游报错原路返回。
const missingAPIKeyMessage = "Missing API key. Send a cmdc key (user_ prefix) in Authorization: Bearer <key> or x-api-key header"

// getAPIKey 从 Authorization: Bearer 或 x-api-key 提取客户端 key，原样透传上游。
//
// 不在代码里限制前缀：代理本身不校验 key 的合法性（见 docs/protocol.md §一），
// 上游未来也可能改用别的 key 形态（如 sk- 开头），此处按前缀过滤只会把
// 「格式不对」误报成「没发 key」。
func getAPIKey(h http.Header) string {
	if auth := h.Get("Authorization"); len(auth) >= 7 && auth[:7] == "Bearer " {
		if tok := strings.TrimSpace(auth[7:]); tok != "" {
			return tok
		}
	}
	return strings.TrimSpace(h.Get("x-api-key"))
}

// writeMissingAPIKey 三端点共用的 401 出口：状态码、错误类型与文案只在上面一处定义，
// 避免三份文案各自漂移（此前 messages/chat/responses 各抄了一份）。
func writeMissingAPIKey(w http.ResponseWriter, ew ErrorWriter) {
	ew.Write(w, http.StatusUnauthorized, "authentication_error", missingAPIKeyMessage, 0)
}

// ---------- 上游空闲超时 ----------

// idleReader 包装上游响应体：超时未收到新数据时主动断开连接，唤醒阻塞的 Read 并返回 ErrIdleTimeout
// （流式首字节默认 20s / 流式内容开始后默认 60s / 非流式默认 90s）。
// 支持流中途通过 SetIdle 动态切换阈值，以及通过 SetHalfWarn 注册半程空闲软告警（仅记录日志，绝不中断流）。
var ErrIdleTimeout = errors.New("upstream idle timeout")

type idleReader struct {
	rc        io.ReadCloser
	mu        sync.Mutex
	idle      time.Duration
	timer     *time.Timer
	warnTmr   *time.Timer
	halfWarn  func(half, idle time.Duration)
	gen       uint64    // 每次重新布防/关闭递增，屏蔽旧 timer 的迟到回调
	waitStart time.Time // 当前静默等待起点
	inRead    bool      // 当前是否处于阻塞的 rc.Read 中
	warned    bool      // 当前静默等待内是否已触发过半程软告警
	timedOut  bool
	closed    bool
	rcClosed  bool
}

func newIdleReader(rc io.ReadCloser, idle time.Duration) *idleReader {
	ir := &idleReader{rc: rc, idle: idle, waitStart: time.Now()}
	ir.mu.Lock()
	ir.armLocked(idle, idle/2, idle/2, idle)
	ir.mu.Unlock()
	return ir
}

// SetHalfWarn 注册半程空闲软告警回调：每次静默等待达到当前阈值一半时最多触发一次，
// 仅用于观测告警，绝不关闭或中断流。传 nil 禁用。
func (ir *idleReader) SetHalfWarn(fn func(half, idle time.Duration)) {
	ir.mu.Lock()
	defer ir.mu.Unlock()
	ir.halfWarn = fn
	if ir.warnTmr != nil {
		ir.warnTmr.Stop()
		ir.warnTmr = nil
	}
	if fn == nil || ir.closed || ir.timedOut || ir.warned || ir.idle <= 0 {
		return
	}
	half := ir.idle / 2
	if half <= 0 {
		return
	}
	delay := half - time.Since(ir.waitStart)
	if delay <= 0 {
		delay = time.Nanosecond
	}
	ir.armWarnLocked(ir.gen, delay, half, ir.idle)
}

// SetIdle 流中途动态切换空闲阈值，同时保持活跃 Read 的超时保护不断档。
// 非正值、已关闭或已超时时忽略。
func (ir *idleReader) SetIdle(d time.Duration) {
	if d <= 0 {
		return
	}
	ir.mu.Lock()
	if ir.closed || ir.timedOut {
		ir.mu.Unlock()
		return
	}
	ir.idle = d
	if !ir.inRead {
		ir.waitStart = time.Now()
		ir.warned = false
		ir.armLocked(d, d/2, d/2, d)
		ir.mu.Unlock()
		return
	}
	// Read 正在阻塞中：按已静默时长计算剩余时间，保证无缝切换到新阈值。
	elapsed := time.Since(ir.waitStart)
	rem := d - elapsed
	if rem <= 0 {
		ir.timedOut = true
		ir.gen++
		ir.stopTimersLocked()
		shouldClose := !ir.rcClosed
		ir.rcClosed = true
		ir.mu.Unlock()
		if shouldClose {
			_ = ir.rc.Close()
		}
		return
	}
	half := d / 2
	var warnDelay time.Duration
	if !ir.warned && half > 0 {
		warnDelay = half - elapsed
		if warnDelay <= 0 {
			warnDelay = time.Nanosecond
		}
	}
	ir.armLocked(rem, warnDelay, half, d)
	ir.mu.Unlock()
}

func (ir *idleReader) stopTimersLocked() {
	if ir.timer != nil {
		ir.timer.Stop()
		ir.timer = nil
	}
	if ir.warnTmr != nil {
		ir.warnTmr.Stop()
		ir.warnTmr = nil
	}
}

// armLocked 重新布防空闲超时与半程软告警计时器；调用方须持有 ir.mu。
func (ir *idleReader) armLocked(timeoutDelay, warnDelay, half, idle time.Duration) {
	ir.gen++
	gen := ir.gen
	ir.stopTimersLocked()
	if timeoutDelay > 0 {
		ir.timer = time.AfterFunc(timeoutDelay, func() {
			ir.mu.Lock()
			if ir.closed || ir.timedOut || ir.gen != gen {
				ir.mu.Unlock()
				return
			}
			ir.timedOut = true
			ir.stopTimersLocked()
			shouldClose := !ir.rcClosed
			ir.rcClosed = true
			ir.mu.Unlock()
			if shouldClose {
				_ = ir.rc.Close()
			}
		})
	}
	if warnDelay > 0 {
		ir.armWarnLocked(gen, warnDelay, half, idle)
	}
}

func (ir *idleReader) armWarnLocked(gen uint64, warnDelay, half, idle time.Duration) {
	if ir.halfWarn == nil || warnDelay <= 0 || half <= 0 {
		return
	}
	ir.warnTmr = time.AfterFunc(warnDelay, func() {
		ir.mu.Lock()
		if ir.closed || ir.timedOut || ir.gen != gen || ir.warned || ir.halfWarn == nil {
			ir.mu.Unlock()
			return
		}
		ir.warned = true
		fn := ir.halfWarn
		ir.mu.Unlock()
		fn(half, idle)
	})
}

func (ir *idleReader) Read(p []byte) (int, error) {
	ir.mu.Lock()
	if ir.timedOut {
		ir.mu.Unlock()
		return 0, ErrIdleTimeout
	}
	if !ir.closed {
		ir.inRead = true
		ir.waitStart = time.Now()
		ir.warned = false
		ir.armLocked(ir.idle, ir.idle/2, ir.idle/2, ir.idle)
	}
	ir.mu.Unlock()
	n, err := ir.rc.Read(p)
	ir.mu.Lock()
	ir.inRead = false
	if err != nil && ir.timedOut {
		err = ErrIdleTimeout
	}
	ir.mu.Unlock()
	return n, err
}

func (ir *idleReader) Close() error {
	ir.mu.Lock()
	ir.closed = true
	ir.gen++
	ir.stopTimersLocked()
	shouldClose := !ir.rcClosed
	ir.rcClosed = true
	ir.mu.Unlock()
	if !shouldClose {
		return nil
	}
	return ir.rc.Close()
}

// ---------- SSE 写出（延迟 200 头） ----------

// sseWriter 延迟发送 200 状态码与 SSE 响应头：在未确认产出实质内容（text/thinking/tool_use）前先缓冲事件。
// 若首帧前发生超时或错误，可直接回退为标准 HTTP JSON 错误响应，便于客户端 SDK 进行退避重试。
//
// 缓冲的是已编码的字节帧而非类型化事件：Anthropic / Responses / Chat 三种出站协议的帧形状不同，
// 在写出这一层只认字节，协议差异由 EventEncoder 吸收。
type sseWriter struct {
	w       http.ResponseWriter
	started bool
	pending [][]byte
}

func (s *sseWriter) add(frames ...[]byte) {
	if len(frames) == 0 {
		return
	}
	if s.started {
		s.write(frames)
		return
	}
	s.pending = append(s.pending, frames...)
}

// start 写 200 头并刷出缓冲。若从未有内容（错误/零输出），调用方
// 改走 JSON 错误路径，缓冲直接丢弃。
func (s *sseWriter) start() {
	if s.started {
		return
	}
	s.started = true
	s.w.Header().Set("Content-Type", "text/event-stream")
	s.w.Header().Set("Cache-Control", "no-cache")
	s.w.Header().Set("X-Accel-Buffering", "no")
	s.w.WriteHeader(http.StatusOK)
	s.write(s.pending)
	s.pending = nil
}

func (s *sseWriter) write(frames [][]byte) {
	for _, f := range frames {
		if _, err := s.w.Write(f); err != nil {
			return
		}
	}
	if f, ok := s.w.(http.Flusher); ok {
		f.Flush()
	}
}

// ---------- 小工具 ----------

func itoa(n int) string { return strconv.Itoa(n) }
func writeJSON(w io.Writer, v any) error {
	enc := json.NewEncoder(w)
	return enc.Encode(v)
}
