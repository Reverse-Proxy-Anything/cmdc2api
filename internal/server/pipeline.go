package server

import (
	"bufio"
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/B1anYu/cmdc2api/internal/errs"
	"github.com/B1anYu/cmdc2api/internal/masq"
	"github.com/B1anYu/cmdc2api/internal/translate"
	"github.com/B1anYu/cmdc2api/internal/types"
)

// scannerMaxLine 单行 NDJSON 上限：tool-call input 可能回显大段生成内容，
// 上限取 64MB（入站体上限 100MB 内）。
const scannerMaxLine = 64 << 20

// ---------- 出站协议适配接口 ----------
//
// 上游侧只有一条链路（types.Request → BuildCcRequest → cmdc → StreamTranslator），
// 协议差异全部收敛到下面三个接口：入站协议先把请求归一化为规范格式，
// 出站协议只需换一组 Encoder/Aggregator/Errors 实现，管线本身不再分支。

// EventEncoder 把规范格式的流式事件增量编码为出站协议的 SSE 字节帧（0..N 帧）。
// Finish 幂等，产出收尾帧（终态事件、usage 等）。
//
// 帧必须自带完整的 "event: ...\ndata: ...\n\n" 形状：管线只做缓冲与写出，
// 不感知也不解析帧内容。返回 [][]byte 而非类型化事件，正是为了容纳
// 一条上游事件展开成多帧（Responses 的 item 生命周期）或零帧（Chat 的忽略事件）的协议。
//
// 有状态（已发首帧/收尾/序号/usage 等请求级状态），每个请求都要新建。
type EventEncoder interface {
	Feed(ev types.StreamEvent) [][]byte
	Finish() [][]byte
}

// EventAggregator 把同一事件序列折叠为非流式响应对象。
// 与 EventEncoder 消费同一批事件，保证同一协议的流式/非流式语义不分裂。
// 有状态，每个请求都要新建。
type EventAggregator interface {
	Feed(ev types.StreamEvent)
	// Result 返回可直接 JSON 序列化的最终对象
	Result() any
}

// ErrorWriter 按出站协议写错误响应。retryAfter > 0 时附 Retry-After 头，
// 供客户端 SDK 退避重试。
type ErrorWriter interface {
	Write(w http.ResponseWriter, status int, errType, message string, retryAfter int)
}

// ---------- Anthropic 出站适配 ----------

// anthropicEncoder 每个 StreamEvent 编码为一帧（既有行为，逐字节不变）。
type anthropicEncoder struct{}

func (anthropicEncoder) Feed(ev types.StreamEvent) [][]byte { return [][]byte{ev.Encode()} }

// Finish Anthropic 流的收尾帧已由 StreamTranslator.Finish 给出，无需补帧。
func (anthropicEncoder) Finish() [][]byte { return nil }

// anthropicAggregator 复用既有 Aggregator，只做接口适配。
type anthropicAggregator struct{ inner *translate.Aggregator }

func newAnthropicAggregator() *anthropicAggregator {
	return &anthropicAggregator{inner: translate.NewAggregator()}
}

func (a *anthropicAggregator) Feed(ev types.StreamEvent) { a.inner.Feed(ev) }
func (a *anthropicAggregator) Result() any               { return a.inner.Message() }

// ---------- 错误出口 ----------

// anthropicErrors Anthropic 形状错误出口（现状）。
type anthropicErrors struct{}

func (anthropicErrors) Write(w http.ResponseWriter, status int, errType, message string, retryAfter int) {
	anthropicError(w, status, errType, message, retryAfter)
}

// openaiErrors OpenAI 形状错误出口，/v1/responses 与 /v1/chat/completions 共用。
// 状态码原样保留（只换形状不换码位），错误体走 translate.OpenAIErrorBody 的**唯一**实现
// （错误形状表只此一份，流内错误帧与本地错误响应因此不可能形状漂移）。
type openaiErrors struct{}

func (openaiErrors) Write(w http.ResponseWriter, status int, errType, message string, retryAfter int) {
	w.Header().Set("Content-Type", "application/json")
	if retryAfter > 0 {
		w.Header().Set("Retry-After", itoa(retryAfter))
	}
	w.WriteHeader(status)
	// param 恒为 null：OpenAI SDK 按字段存在性解析，缺字段比 null 更容易触发解码告警。
	// retry_after 不进 JSON 体（OpenAI 形状无此字段），只走 Retry-After 头。
	_ = writeJSON(w, map[string]any{"error": translate.OpenAIErrorBody(errType, message)})
}

// ---------- 共享上游管线 ----------

// PipelineRequest 一次「归一化完成后」的上游转发请求。
// 入站协议差异已在调用前抹平：Req 恒为规范格式（Anthropic 形状），
// 因此会话亲和、缓存断点、伪装、usage 换算全部免费继承。
type PipelineRequest struct {
	Req    *types.Request // 规范格式请求
	APIKey string         // 客户端 cmdc key，原样透传上游
	Header http.Header    // 客户端原始请求头：会话亲和解析与伪装透传共用
	// Stream 出站形态（客户端是否要求流式）：同时决定空闲超时档位与出站分支
	Stream     bool
	Encoder    EventEncoder    // Stream=true 时使用；有状态，每请求新建
	Aggregator EventAggregator // Stream=false 时使用；有状态，每请求新建
	Errors     ErrorWriter     // 错误出口形状（无状态，可复用）
}

// runPipeline 归一化完成后的共享上游管线：
// 会话亲和 → 信封构造 → 上游请求 → NDJSON 扫描 → 出站编码/聚合。
func (s *Server) runPipeline(w http.ResponseWriter, r *http.Request, pr *PipelineRequest) {
	start := time.Now()
	areq := pr.Req

	// 会话亲和解析：显式 session 请求头 > 前缀哈希派生（默认） > 按 Key 轮换
	prefixKey := translate.PrefixCacheKey(areq)
	session := s.sessions.ResolveSession(pr.Header, pr.APIKey, prefixKey)

	ccReq, warns := translate.BuildCcRequest(areq, translate.BuildOpts{
		Now:                time.Now(),
		NodeVersion:        s.cfg.FakeNodeVersion,
		WorkingDir:         masq.WorkingDirForSession(session),
		SessionID:          session,
		AssistantReasoning: s.cfg.AssistantReasoning,
		CacheMarkers:       s.cfg.CacheMarkers,
	})
	for _, wn := range warns {
		// "info: " 前缀的是观测性信息（如断点透传落点），不算异常
		if strings.HasPrefix(wn, "info: ") {
			slog.Info("convert", "detail", wn, "model", areq.Model)
			continue
		}
		slog.Warn("convert", "detail", wn, "model", areq.Model)
	}

	model := areq.Model
	if model == "" {
		model = translate.DefaultModel
	}
	messageID := "msg_" + masq.NewHexID(6)

	// 客户端断连会经由 ctx 取消打断上游读；超时/零输出由本地 cancel 触发
	ctx, cancel := context.WithCancel(r.Context())
	defer cancel()

	s.upstream.EnsureInitialized(pr.APIKey)
	resp, err := s.upstream.Generate(ctx, pr.APIKey, session, pr.Header, ccReq)
	if err != nil {
		if r.Context().Err() != nil {
			slog.Info("client disconnected before upstream response", "model", model)
			return
		}
		slog.Error("upstream request failed", "error", err)
		pr.Errors.Write(w, http.StatusBadGateway, "api_error", "Upstream error: "+err.Error(), 0)
		return
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode != http.StatusOK {
		errBody, _ := io.ReadAll(io.LimitReader(resp.Body, 64<<10))
		slog.Error("cc api error", "status", resp.StatusCode)
		mapHTTPError(w, pr.Errors, resp.StatusCode, errBody)
		return
	}

	tr := translate.NewStreamTranslator(model, messageID)
	if pr.Stream {
		s.serveStream(w, r, resp.Body, tr, pr, cancel, model, session, start)
	} else {
		s.serveBuffer(w, r, resp.Body, tr, pr, cancel, model, session, start)
	}
}

// sessionPrefix 返回会话 ID 的前 8 个字符用于日志关联（短串不越界、不切裂 UTF-8）。
func sessionPrefix(session string) string {
	if len(session) <= 8 {
		return session
	}
	count := 0
	for i := range session {
		if count == 8 {
			return session[:i]
		}
		count++
	}
	return session
}

// logUsage 在响应干净完成且存在有效输出时记录一条结构化 usage 日志，
// 用于在生产日志中直接观测 token 消耗与缓存命中率（异常/取消/零输出路径绝不调用）。
func logUsage(model, session string, tr *translate.StreamTranslator, start time.Time) {
	u := tr.DeltaUsage()
	cc := 0
	if u.CacheCreationInputTokens != nil {
		cc = *u.CacheCreationInputTokens
	}
	slog.Info("usage",
		"model", model,
		"session", sessionPrefix(session),
		"in", u.InputTokens,
		"cr", u.CacheReadInputTokens,
		"cc", cc,
		"out", u.OutputTokens,
		"duration", time.Since(start).Round(time.Millisecond),
	)
}

// encodeAll 把一批事件喂给编码器并展开为字节帧。
func encodeAll(enc EventEncoder, evs []types.StreamEvent) [][]byte {
	if len(evs) == 0 {
		return nil
	}
	var frames [][]byte
	for _, e := range evs {
		frames = append(frames, enc.Feed(e)...)
	}
	return frames
}

// serveStream 流式出站：cmdc NDJSON → 出站协议 SSE。
//
// 「何时发 200」沿用以内容为准的既有语义：message_start 级的事件同样缓冲，
// 只有 StreamTranslator 确认产出实质内容（text/thinking/tool_use）才落头，
// 使首帧前的超时/错误仍能回退为 JSON 错误响应。
// 空闲超时分两阶段：首字节前用 IdleFirstByte，实质内容出现后自动切换到 IdleStream。
func (s *Server) serveStream(w http.ResponseWriter, r *http.Request, body io.ReadCloser, tr *translate.StreamTranslator, pr *PipelineRequest, cancel context.CancelFunc, model, session string, start time.Time) {
	enc, ew := pr.Encoder, pr.Errors
	sw := &sseWriter{w: w}
	sw.add(encodeAll(enc, tr.Start())...)

	firstIdle, mult := s.sessionTimeout(session, s.cfg.IdleFirstByte)
	streamIdle := scaleTimeout(s.cfg.IdleStream, mult)

	var stateMu sync.Mutex
	phase := "first_byte"
	effIdle := firstIdle
	lastEvent := ""
	switched := false

	upstreamBody := newIdleReader(body, firstIdle)
	defer func() { _ = upstreamBody.Close() }()
	upstreamBody.SetHalfWarn(func(half, idle time.Duration) {
		stateMu.Lock()
		p, le := phase, lastEvent
		stateMu.Unlock()
		slog.Warn("stream idle slow",
			"phase", p,
			"halfIdle", half,
			"idle", idle,
			"mult", mult,
			"model", model,
			"session", sessionPrefix(session),
			"lastEvent", le,
		)
	})

	sc := bufio.NewScanner(upstreamBody)
	sc.Buffer(make([]byte, 64*1024), scannerMaxLine)
	for sc.Scan() {
		sw.add(encodeAll(enc, tr.Feed(sc.Bytes()))...)
		le := tr.LastEvent()
		if !switched && tr.ContentStarted() {
			switched = true
			stateMu.Lock()
			phase = "stream"
			effIdle = streamIdle
			lastEvent = le
			stateMu.Unlock()
			upstreamBody.SetIdle(streamIdle)
		} else {
			stateMu.Lock()
			lastEvent = le
			stateMu.Unlock()
		}
		if tr.ContentStarted() {
			sw.start()
		}
	}
	_ = upstreamBody.Close()

	if err := sc.Err(); err != nil {
		switch {
		case r.Context().Err() != nil:
			// 客户端已断连，ctx 取消打断了上游读，无需也无法再写响应
			slog.Info("client disconnected mid-stream", "model", model, "lastEvent", tr.LastEvent())
		case errors.Is(err, ErrIdleTimeout):
			cancel()
			hint := s.recordTimeout(session)
			stateMu.Lock()
			p, ei := phase, effIdle
			stateMu.Unlock()
			slog.Warn("stream idle timeout",
				"model", model,
				"session", sessionPrefix(session),
				"lastEvent", tr.LastEvent(),
				"phase", p,
				"idle", ei,
				"mult", mult,
			)
			if !sw.started {
				ew.Write(w, http.StatusTooManyRequests, "rate_limit_error", hint, 5)
			} else {
				sw.add(encodeAll(enc, []types.StreamEvent{types.NewErrorEvent("rate_limit_error", hint)})...)
				sw.add(enc.Finish()...)
			}
		default:
			cancel()
			slog.Error("stream read error", "error", err)
			if !sw.started {
				ew.Write(w, http.StatusBadGateway, "api_error", "Upstream error: "+err.Error(), 0)
			} else {
				sw.add(encodeAll(enc, []types.StreamEvent{types.NewErrorEvent("api_error", "Upstream error: "+err.Error())})...)
			}
		}
		return
	}

	sw.add(encodeAll(enc, tr.Finish())...)
	// 协议级收尾帧（Responses 的终态事件、Chat 的 [DONE]）：编码器自行判断是否已失败，
	// 因此这里无条件调用，幂等由编码器保证
	sw.add(enc.Finish()...)

	if tr.HasUpstreamError() {
		status, typ, msg, retry := resolveStreamEventError(tr)
		slog.Warn("upstream stream error", "status", status, "message", msg)
		if !sw.started {
			ew.Write(w, status, typ, msg, retry)
			return
		}
		return // started：错误事件已在流内发出
	}
	if tr.OutputTokens() == 0 {
		// 零输出转换为 429 错误处理，防止下游客户端异常计费；流已开启时在 Finish 中发出错误事件
		cancel()
		if !sw.started {
			ew.Write(w, http.StatusTooManyRequests, "rate_limit_error",
				"Empty response from upstream (zero output tokens)", 10)
		}
		return
	}
	s.resetTimeouts(session)
	sw.start() // 兜底：仅 usage 无内容等极端情形下也要完成 SSE 生命周期
	logUsage(model, session, tr, start)
}

// serveBuffer 非流式出站：聚合同一事件序列为完整响应对象。
func (s *Server) serveBuffer(w http.ResponseWriter, r *http.Request, body io.ReadCloser, tr *translate.StreamTranslator, pr *PipelineRequest, cancel context.CancelFunc, model, session string, start time.Time) {
	agg, ew := pr.Aggregator, pr.Errors
	for _, e := range tr.Start() {
		agg.Feed(e)
	}

	bufIdle, mult := s.sessionTimeout(session, s.cfg.IdleBuffer)

	var stateMu sync.Mutex
	lastEvent := ""

	upstreamBody := newIdleReader(body, bufIdle)
	defer func() { _ = upstreamBody.Close() }()
	upstreamBody.SetHalfWarn(func(half, idle time.Duration) {
		stateMu.Lock()
		le := lastEvent
		stateMu.Unlock()
		slog.Warn("buffer idle slow",
			"phase", "buffer",
			"halfIdle", half,
			"idle", idle,
			"mult", mult,
			"model", model,
			"session", sessionPrefix(session),
			"lastEvent", le,
		)
	})

	sc := bufio.NewScanner(upstreamBody)
	sc.Buffer(make([]byte, 64*1024), scannerMaxLine)
	for sc.Scan() {
		for _, e := range tr.Feed(sc.Bytes()) {
			agg.Feed(e)
		}
		le := tr.LastEvent()
		stateMu.Lock()
		lastEvent = le
		stateMu.Unlock()
	}
	_ = upstreamBody.Close()

	if err := sc.Err(); err != nil {
		switch {
		case r.Context().Err() != nil:
			slog.Info("client disconnected while buffering", "model", model, "lastEvent", tr.LastEvent())
		case errors.Is(err, ErrIdleTimeout):
			cancel()
			hint := s.recordTimeout(session)
			slog.Warn("buffer idle timeout",
				"model", model,
				"session", sessionPrefix(session),
				"lastEvent", tr.LastEvent(),
				"phase", "buffer",
				"idle", bufIdle,
				"mult", mult,
			)
			ew.Write(w, http.StatusTooManyRequests, "rate_limit_error", hint, 5)
		default:
			cancel()
			slog.Error("buffer read error", "error", err)
			ew.Write(w, http.StatusBadGateway, "api_error", "Upstream error: "+err.Error(), 0)
		}
		return
	}

	for _, e := range tr.Finish() {
		agg.Feed(e)
	}

	if tr.HasUpstreamError() {
		status, typ, msg, retry := resolveStreamEventError(tr)
		slog.Warn("upstream stream error (non-stream)", "status", status, "message", msg)
		ew.Write(w, status, typ, msg, retry)
		return
	}
	if tr.OutputTokens() == 0 {
		cancel()
		ew.Write(w, http.StatusTooManyRequests, "rate_limit_error",
			"Empty response from upstream (zero output tokens)", 10)
		return
	}
	s.resetTimeouts(session)
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_ = writeJSON(w, agg.Result())
	logUsage(model, session, tr, start)
}

// resolveStreamEventError 解析流内 error/abort 事件的状态码与错误类型：
// 若上游事件对象携带显式 statusCode，优先保留该状态映射；
// 否则复用既有的 mapStreamEventError。
func resolveStreamEventError(tr *translate.StreamTranslator) (status int, typ, msg string, retryAfter int) {
	if sc := tr.ErrStatus(); sc > 0 {
		return errs.MapEventWithStatus(tr.ErrMessage(), sc)
	}
	return mapStreamEventError(tr.ErrMessage())
}
