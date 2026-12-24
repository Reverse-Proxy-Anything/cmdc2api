package server

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/B1anYu/cmdc2api/internal/config"
)

// ===========================================================================
// 上游空闲超时：body.go 的 idleReader + pipeline.go 的两条消费路径。
//
// 这条链（上游停滞 → 本地主动断开 → 出站错误出口）在本次补齐前是整仓零覆盖：
// ErrIdleTimeout / idleReader 在全部 *_test.go 中零命中，即「上游挂住」从未被执行过。
// 档位按阶段与出站形态分开（IdleFirstByte 默认 20s / IdleStream 默认 60s / IdleBuffer 默认 90s），
// 下面全部用毫秒级档位驱动，不真的等半分钟。
// ===========================================================================

// stallBody 可控延迟的上游响应体替身：Read 在无数据时阻塞，Close 时唤醒。
// 用来复现「上游连上了但不再发数据」——读一半停住，正是空闲超时唯一能救场的形态。
type stallBody struct {
	mu      sync.Mutex
	cond    *sync.Cond
	pending []byte
	closed  bool
	closes  int
}

func newStallBody() *stallBody {
	b := &stallBody{}
	b.cond = sync.NewCond(&b.mu)
	return b
}

// push 追加一段可读数据并唤醒阻塞中的 Read。
func (b *stallBody) push(s string) {
	b.mu.Lock()
	b.pending = append(b.pending, s...)
	b.mu.Unlock()
	b.cond.Broadcast()
}

func (b *stallBody) Read(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	for len(b.pending) == 0 && !b.closed {
		b.cond.Wait()
	}
	if len(b.pending) == 0 {
		// 被关闭后读到 EOF：idleReader 必须把这个「因超时关闭而解开的读」改写成 ErrIdleTimeout，
		// 否则上层只会看到一次干净的流结束（读了半截却当成功）。
		return 0, io.EOF
	}
	n := copy(p, b.pending)
	b.pending = b.pending[n:]
	return n, nil
}

func (b *stallBody) Close() error {
	b.mu.Lock()
	b.closed = true
	b.closes++
	b.mu.Unlock()
	b.cond.Broadcast()
	return nil
}

func (b *stallBody) closeCount() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.closes
}

// TestIdleReader 单元级：直接驱动 idleReader，不需要 HTTP 栈。
func TestIdleReader(t *testing.T) {
	// 未超时：数据在空闲窗口内到达 → 原样读出，不得误报超时。
	t.Run("正常读取不受空闲计时影响", func(t *testing.T) {
		body := newStallBody()
		body.push("hello ")
		ir := newIdleReader(body, time.Second)
		defer func() { _ = ir.Close() }()

		buf := make([]byte, 64)
		n, err := ir.Read(buf)
		if err != nil {
			t.Fatalf("首个读返回错误 = %v, want nil", err)
		}
		if got := string(buf[:n]); got != "hello " {
			t.Errorf("读到 %q, want %q", got, "hello ")
		}
		if body.closeCount() != 0 {
			t.Error("未超时时不得关闭上游连接")
		}
	})

	// 每次成功读取都要重置空闲计时：否则「细水长流」的合法长流会被误判为停滞。
	// 这里让累计耗时（1.2s）超过 idle（1s），但每段间隔（0.6s）都小于 idle——
	// 若 Read 不重置计时器，第三次读会落在最初的 1s 期限之后而误报超时。
	t.Run("每次成功读取都重置空闲计时", func(t *testing.T) {
		const (
			idle = time.Second
			gap  = 600 * time.Millisecond
		)
		body := newStallBody()
		ir := newIdleReader(body, idle)
		defer func() { _ = ir.Close() }()

		buf := make([]byte, 64)
		for i := 0; i < 3; i++ {
			if i > 0 {
				time.Sleep(gap) // 累计 1.2s > idle，单段 0.6s < idle
			}
			body.push(fmt.Sprintf("chunk%d;", i))
			n, err := ir.Read(buf)
			if err != nil {
				t.Fatalf("第 %d 次读返回错误 = %v（空闲计时未按每次读取重置会导致这里误报超时）", i+1, err)
			}
			if want := fmt.Sprintf("chunk%d;", i); string(buf[:n]) != want {
				t.Fatalf("第 %d 次读到 %q, want %q", i+1, string(buf[:n]), want)
			}
		}
		if body.closeCount() != 0 {
			t.Error("读取都在空闲窗口内，不得关闭上游连接")
		}
	})

	// 停滞：上游既不发送也不关闭 → 本地必须主动断开并给出专用错误。
	t.Run("停滞超时返回 ErrIdleTimeout 并断开上游", func(t *testing.T) {
		const idle = 50 * time.Millisecond
		body := newStallBody()
		ir := newIdleReader(body, idle)
		defer func() { _ = ir.Close() }()

		buf := make([]byte, 64)
		start := time.Now()
		n, err := ir.Read(buf) // 上游不发数据 → 阻塞到计时器开火
		elapsed := time.Since(start)

		if n != 0 {
			t.Errorf("超时读返回 n = %d, want 0", n)
		}
		if !errors.Is(err, ErrIdleTimeout) {
			t.Fatalf("停滞读返回错误 = %v, want ErrIdleTimeout（底层是 io.EOF，必须被改写成超时）", err)
		}
		if errors.Is(err, io.EOF) {
			t.Error("不得把「因超时断开」误报成正常结束（io.EOF）")
		}
		if elapsed < idle {
			t.Errorf("在空闲期限（%v）前就返回了错误：%v", idle, elapsed)
		}
		if elapsed > 5*time.Second {
			t.Errorf("远超空闲期限才返回：%v", elapsed)
		}
		if got := body.closeCount(); got != 1 {
			t.Errorf("上游连接关闭次数 = %d, want 1（超时必须主动断开上游连接）", got)
		}

		// 超时已置位：后续读不得再去碰上游（上游已经不该被复用）。
		start = time.Now()
		if _, err := ir.Read(buf); !errors.Is(err, ErrIdleTimeout) {
			t.Errorf("超时后的读返回 %v, want ErrIdleTimeout", err)
		}
		if elapsed := time.Since(start); elapsed > 50*time.Millisecond {
			t.Errorf("超时后的读阻塞了 %v，应立刻返回", elapsed)
		}
		if got := body.closeCount(); got != 1 {
			t.Errorf("后续读不得再次关闭上游：关闭次数 = %d", got)
		}
	})

	// 显式 Close 必须停掉计时器，否则连接会被重复关闭。
	t.Run("Close 停止计时不再重复关闭上游", func(t *testing.T) {
		const idle = 60 * time.Millisecond
		body := newStallBody()
		ir := newIdleReader(body, idle)
		if err := ir.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
		time.Sleep(4 * idle) // 睡过空闲期限：计时器若没停，会再关一次
		if got := body.closeCount(); got != 1 {
			t.Errorf("关闭次数 = %d, want 1（计时器必须在 Close 时停止）", got)
		}
	})
}

func TestIdleReader_SetIdle(t *testing.T) {
	t.Run("两次 Read 之间切换阈值生效", func(t *testing.T) {
		body := newStallBody()
		body.push("first")
		ir := newIdleReader(body, 60*time.Millisecond)
		defer func() { _ = ir.Close() }()

		buf := make([]byte, 64)
		n, err := ir.Read(buf)
		if err != nil || string(buf[:n]) != "first" {
			t.Fatalf("first read = (%q, %v)", string(buf[:n]), err)
		}

		// 切换到更长的 mid-stream 阈值：在 120ms（> 旧阈值 60ms）后推送仍应成功读到。
		ir.SetIdle(300 * time.Millisecond)
		go func() {
			time.Sleep(120 * time.Millisecond)
			body.push("second")
		}()
		n, err = ir.Read(buf)
		if err != nil || string(buf[:n]) != "second" {
			t.Fatalf("second read after SetIdle = (%q, %v), want (%q, nil)", string(buf[:n]), err, "second")
		}

		// 随后彻底停滞：应按新阈值 300ms 超时。
		start := time.Now()
		_, err = ir.Read(buf)
		elapsed := time.Since(start)
		if !errors.Is(err, ErrIdleTimeout) {
			t.Fatalf("stalled read err = %v, want ErrIdleTimeout", err)
		}
		if elapsed < 250*time.Millisecond {
			t.Errorf("timed out too early at %v, want ~300ms", elapsed)
		}
	})

	t.Run("阻塞 Read 进行中并发 SetIdle 放宽不中断", func(t *testing.T) {
		body := newStallBody()
		ir := newIdleReader(body, 80*time.Millisecond)
		defer func() { _ = ir.Close() }()

		type readRes struct {
			s   string
			err error
		}
		done := make(chan readRes, 1)
		go func() {
			buf := make([]byte, 64)
			n, err := ir.Read(buf)
			done <- readRes{string(buf[:n]), err}
		}()

		time.Sleep(25 * time.Millisecond)
		ir.SetIdle(400 * time.Millisecond)
		// 等到 130ms（已超过最初 80ms，但小于新阈值 400ms）再推数据
		time.Sleep(110 * time.Millisecond)
		body.push("alive")

		select {
		case res := <-done:
			if res.err != nil || res.s != "alive" {
				t.Fatalf("read = (%q, %v), want (%q, nil)", res.s, res.err, "alive")
			}
		case <-time.After(3 * time.Second):
			t.Fatal("read did not finish")
		}
	})

	t.Run("阻塞 Read 进行中并发 SetIdle 收紧低于已静默时长立即超时", func(t *testing.T) {
		body := newStallBody()
		ir := newIdleReader(body, 2*time.Second)
		defer func() { _ = ir.Close() }()

		errCh := make(chan error, 1)
		go func() {
			buf := make([]byte, 64)
			_, err := ir.Read(buf)
			errCh <- err
		}()

		time.Sleep(35 * time.Millisecond)
		ir.SetIdle(15 * time.Millisecond)

		select {
		case err := <-errCh:
			if !errors.Is(err, ErrIdleTimeout) {
				t.Fatalf("err = %v, want ErrIdleTimeout", err)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("read did not time out after shrinking idle below elapsed")
		}
	})
}

func TestIdleReader_HalfWarn(t *testing.T) {
	t.Run("半程软告警每次静默最多一次且绝不断流", func(t *testing.T) {
		const idle = 200 * time.Millisecond
		body := newStallBody()
		ir := newIdleReader(body, idle)
		defer func() { _ = ir.Close() }()

		type warnEvt struct{ half, full time.Duration }
		warns := make(chan warnEvt, 4)
		var count atomic.Int32
		ir.SetHalfWarn(func(half, full time.Duration) {
			count.Add(1)
			warns <- warnEvt{half: half, full: full}
		})

		// 第 1 次静默等待：半程告警触发后推数据，流必须继续存活。
		readDone := make(chan string, 1)
		go func() {
			buf := make([]byte, 64)
			n, err := ir.Read(buf)
			if err != nil {
				readDone <- "ERR:" + err.Error()
				return
			}
			readDone <- string(buf[:n])
		}()

		select {
		case ev := <-warns:
			if ev.half != idle/2 || ev.full != idle {
				t.Errorf("warn = (%v, %v), want (%v, %v)", ev.half, ev.full, idle/2, idle)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("expected first half-idle warning")
		}
		if body.closeCount() != 0 {
			t.Fatal("soft half-idle warning must NEVER close upstream body")
		}
		body.push("still-alive")
		select {
		case got := <-readDone:
			if got != "still-alive" {
				t.Fatalf("read after warn = %q, want still-alive", got)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("read did not return after push")
		}
		if got := count.Load(); got != 1 {
			t.Errorf("warn count after 1st wait = %d, want 1", got)
		}

		// 第 2 次静默等待：可再次触发一次半程告警。
		go func() {
			buf := make([]byte, 64)
			n, err := ir.Read(buf)
			if err != nil {
				readDone <- "ERR:" + err.Error()
				return
			}
			readDone <- string(buf[:n])
		}()
		select {
		case <-warns:
		case <-time.After(2 * time.Second):
			t.Fatal("expected second half-idle warning on new wait")
		}
		body.push("second-ok")
		select {
		case got := <-readDone:
			if got != "second-ok" {
				t.Fatalf("2nd read after warn = %q, want second-ok", got)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("2nd read did not return")
		}
		if got := count.Load(); got != 2 {
			t.Errorf("warn count after 2nd wait = %d, want 2", got)
		}
	})

	t.Run("快速完成不触发半程软告警", func(t *testing.T) {
		body := newStallBody()
		body.push("fast")
		ir := newIdleReader(body, 400*time.Millisecond)
		var count atomic.Int32
		ir.SetHalfWarn(func(_, _ time.Duration) { count.Add(1) })

		buf := make([]byte, 64)
		if _, err := ir.Read(buf); err != nil {
			t.Fatalf("Read: %v", err)
		}
		_ = ir.Close()
		time.Sleep(250 * time.Millisecond)
		if got := count.Load(); got != 0 {
			t.Errorf("warn count = %d, want 0", got)
		}
	})
}

// ---------- 管线级：停滞的上游 ----------

// stallingProxy 上游写完 lines 后挂起：连接保持打开，既不发送也不关闭。
// fakeCC 只能写完整响应、truncatedProxy 是直接掐断，两者都表达不了「停滞」——
// 而停滞正是空闲超时唯一能救场的形态（掐断会走 read error 分支，出口不同）。
//
// 挂起的 handler 在代理侧断开（超时触发上游连接关闭）后立即返回，
// 因此 httptest.Server.Close() 不会等待超时。
func stallingProxy(t *testing.T, f *fakeCC, lines []string, mutate func(*config.Config)) *httptest.Server {
	t.Helper()
	return newChatProxy(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/generate" {
			f.serve(w, r) // 指纹/生命周期/models 等前置请求照常
			return
		}
		// 先排空请求体：之后对连接的 Read 才能只在「对端关闭」时返回。
		_, _ = io.Copy(io.Discard, r.Body)
		hj, ok := w.(http.Hijacker)
		if !ok {
			t.Error("upstream: hijack unsupported")
			return
		}
		conn, buf, err := hj.Hijack()
		if err != nil {
			t.Errorf("upstream: hijack failed: %v", err)
			return
		}
		defer func() { _ = conn.Close() }()
		_, _ = buf.WriteString("HTTP/1.1 200 OK\r\nContent-Type: application/x-ndjson\r\nTransfer-Encoding: chunked\r\n\r\n")
		for _, line := range lines {
			payload := line + "\n"
			_, _ = fmt.Fprintf(buf, "%x\r\n%s\r\n", len(payload), payload)
		}
		_ = buf.Flush()

		// 停滞：不写终止块、不关闭连接，直到代理侧主动断开（兜底超时防止用例挂死）。
		disconnected := make(chan struct{})
		go func() {
			var b [256]byte
			for {
				if _, err := buf.Read(b[:]); err != nil {
					break
				}
			}
			close(disconnected)
		}()
		select {
		case <-disconnected:
		case <-time.After(20 * time.Second):
		}
	}), mutate)
}

// TestIdleTimeout_StreamContentPathEmitsErrorFrame 流式路径（内容已开流）遇上游停滞：
// SSE 的 200 头已经发出，改不了状态码，只能以流内错误帧收场。
// 断言同时钉住「确实是等到空闲超时才报」——错误必须在 idle 之后才出现。
func TestIdleTimeout_StreamContentPathEmitsErrorFrame(t *testing.T) {
	const idle = 150 * time.Millisecond
	f := newFakeCC(t)
	proxy := stallingProxy(t, f, []string{
		`{"type":"start"}`,
		`{"type":"text-delta","text":"half"}`,
	}, func(c *config.Config) {
		// 内容到达后应切换到 IdleStream（150ms），而非沿用 IdleFirstByte（50ms）或误用 IdleBuffer（10s）。
		c.IdleFirstByte, c.IdleStream, c.IdleBuffer = 50*time.Millisecond, idle, 10*time.Second
	})

	start := time.Now()
	resp := postMessages(t, proxy, anthropicReq, map[string]string{"x-api-key": "user_test123"})
	sse := readAll(t, resp)
	elapsed := time.Since(start)

	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want 200（内容已开流，状态码改不了）\nbody:\n%s", resp.StatusCode, sse)
	}
	if !strings.Contains(sse, "event: message_start") {
		t.Fatalf("流未正常开启:\n%s", sse)
	}
	// 停滞前已产出的内容必须在线，错误帧必须排在它之后。
	assertOrdered(t, "sse", sse, []string{`"text":"half"`, "event: error"})
	if !strings.Contains(sse, `"type":"rate_limit_error"`) || !strings.Contains(sse, "Response timeout") {
		t.Errorf("流内错误帧不是空闲超时出口:\n%s", sse)
	}
	// 停滞不是正常结束：不得补发收尾帧（message_start 里的 "stop_reason":null 不算收尾）。
	assertAbsent(t, "sse", sse, []string{"event: message_delta", "event: message_stop"})
	if elapsed < idle {
		t.Errorf("在空闲期限（%v）前就返回了：%v（说明走的不是空闲超时分支）", idle, elapsed)
	}
	if elapsed > 5*time.Second {
		t.Errorf("耗时 %v：流式档位应为 IdleStream（%v），不是 IdleBuffer", elapsed, idle)
	}
}

// TestIdleTimeout_StreamBeforeContentFallsBackToJSON 流式请求遇停滞但尚无任何内容：
// 200 头还没发（首帧以内容为准），此时必须回退为标准 HTTP JSON 错误响应并带上
// Retry-After，客户端才能按状态码退避重试。错误形状按端点协议（Chat → OpenAI 形状）。
func TestIdleTimeout_StreamBeforeContentFallsBackToJSON(t *testing.T) {
	const idle = 150 * time.Millisecond
	f := newFakeCC(t)
	proxy := stallingProxy(t, f, []string{`{"type":"start"}`}, func(c *config.Config) {
		// 尚未产出实质内容：必须走 IdleFirstByte（150ms），而不是 IdleStream/IdleBuffer（10s）。
		c.IdleFirstByte, c.IdleStream, c.IdleBuffer = idle, 10*time.Second, 10*time.Second
	})

	start := time.Now()
	resp := postChat(t, proxy, chatRequestBody(true), chatAuth)
	body := readAll(t, resp)
	elapsed := time.Since(start)

	if resp.StatusCode != http.StatusTooManyRequests {
		t.Fatalf("status = %d, want 429\nbody:\n%s", resp.StatusCode, body)
	}
	if ct := resp.Header.Get("Content-Type"); !strings.Contains(ct, "application/json") {
		t.Errorf("content-type = %q, want application/json（未开流时必须回退 JSON）", ct)
	}
	if strings.Contains(body, "data: ") {
		t.Errorf("未开流时不得发 SSE 帧:\n%s", body)
	}
	if ra := resp.Header.Get("Retry-After"); ra != "5" {
		t.Errorf("Retry-After = %q, want 5（空闲超时出口）", ra)
	}
	assertOpenAIError(t, decodeJSON(t, body), "rate_limit_error", "rate_limit_exceeded", "Response timeout")
	if elapsed < idle {
		t.Errorf("在空闲期限（%v）前就返回了：%v", idle, elapsed)
	}
}

// TestIdleTimeout_BufferPathReturns429JSON 非流式（缓冲聚合）路径遇上游停滞：
// 用 IdleBuffer 档位（非流式默认 90s，比流式更宽），出口是 429 JSON 而非 502——
// 502 是「上游读错误」的出口，429 才代表「本地判定为超时、可退避重试」。
func TestIdleTimeout_BufferPathReturns429JSON(t *testing.T) {
	logs := captureSlog(t)
	const idle = 150 * time.Millisecond
	f := newFakeCC(t)
	proxy := stallingProxy(t, f, []string{
		`{"type":"start"}`,
		`{"type":"text-delta","text":"half"}`,
	}, func(c *config.Config) {
		// 只压非流式档位：若实现误用 IdleFirstByte/IdleStream（10s），耗时断言会拦下它。
		c.IdleFirstByte, c.IdleStream, c.IdleBuffer = 10*time.Second, 10*time.Second, idle
	})

	start := time.Now()
	resp := postMessages(t, proxy, strings.Replace(anthropicReq, `"stream": true`, `"stream": false`, 1),
		map[string]string{"x-api-key": "user_test123", "X-Session-Id": "sessBuf-9999"})
	body := readAll(t, resp)
	elapsed := time.Since(start)

	if resp.StatusCode != http.StatusTooManyRequests {
		t.Fatalf("status = %d, want 429（缓冲路径超时出口）\nbody:\n%s", resp.StatusCode, body)
	}
	if ra := resp.Header.Get("Retry-After"); ra != "5" {
		t.Errorf("Retry-After = %q, want 5（空闲超时出口）", ra)
	}
	// 已产出内容但仍然超时：必须报超时而非零输出（零输出出口的 Retry-After 是 10）
	assertAnthropicError(t, decodeJSON(t, body), "rate_limit_error", "Response timeout")
	if elapsed < idle {
		t.Errorf("在空闲期限（%v）前就返回了：%v（说明走的不是空闲超时分支）", idle, elapsed)
	}
	if elapsed > 5*time.Second {
		t.Errorf("耗时 %v：缓冲路径应使用 IdleBuffer（%v），不是 IdleStream", elapsed, idle)
	}

	timeouts := logs.findByMsg("buffer idle timeout")
	if len(timeouts) != 1 {
		t.Fatalf("buffer idle timeout logs = %d, want 1", len(timeouts))
	}
	a := timeouts[0].Attrs
	if a["phase"] != "buffer" || a["idle"] != idle || a["mult"] != int64(1) || a["session"] != "sessBuf-" {
		t.Errorf("buffer timeout attrs = %v", a)
	}
	if _, hasElapsed := a["elapsed"]; hasElapsed {
		t.Errorf("buffer timeout log must NOT include elapsed: %v", a)
	}
	if slows := logs.findByMsg("buffer idle slow"); len(slows) == 0 {
		t.Error("expected buffer idle slow soft warning")
	}
}

// ---------- slog 捕获工具（供超时日志与 usage 观测测试共用） ----------

type capturedLogRecord struct {
	Level slog.Level
	Msg   string
	Attrs map[string]any
}

type logCaptureHandler struct {
	mu      sync.Mutex
	records []capturedLogRecord
}

func (h *logCaptureHandler) Enabled(_ context.Context, _ slog.Level) bool { return true }

func (h *logCaptureHandler) Handle(_ context.Context, r slog.Record) error {
	attrs := make(map[string]any)
	r.Attrs(func(a slog.Attr) bool {
		attrs[a.Key] = a.Value.Any()
		return true
	})
	h.mu.Lock()
	h.records = append(h.records, capturedLogRecord{Level: r.Level, Msg: r.Message, Attrs: attrs})
	h.mu.Unlock()
	return nil
}

func (h *logCaptureHandler) WithAttrs(_ []slog.Attr) slog.Handler { return h }
func (h *logCaptureHandler) WithGroup(_ string) slog.Handler      { return h }

func (h *logCaptureHandler) findByMsg(msg string) []capturedLogRecord {
	h.mu.Lock()
	defer h.mu.Unlock()
	var out []capturedLogRecord
	for _, r := range h.records {
		if r.Msg == msg {
			out = append(out, r)
		}
	}
	return out
}

func captureSlog(t *testing.T) *logCaptureHandler {
	t.Helper()
	h := &logCaptureHandler{}
	orig := slog.Default()
	slog.SetDefault(slog.New(h))
	t.Cleanup(func() { slog.SetDefault(orig) })
	return h
}

// TestIdleTimeout_TwoPhaseAndStructuredLogs 验证两阶段空闲超时（first_byte vs stream）、
// 半程软告警、日志字段（含 phase/idle/mult/session 且不含 elapsed），以及 Responses 流中途超时时 item 正常收尾。
func TestIdleTimeout_TwoPhaseAndStructuredLogs(t *testing.T) {
	t.Run("首字节前停滞走 first_byte 阶段并记录软告警与超时日志", func(t *testing.T) {
		logs := captureSlog(t)
		const (
			firstIdle  = 100 * time.Millisecond
			streamIdle = 10 * time.Second
		)
		f := newFakeCC(t)
		proxy := stallingProxy(t, f, []string{`{"type":"start"}`}, func(c *config.Config) {
			c.IdleFirstByte, c.IdleStream, c.IdleBuffer = firstIdle, streamIdle, 10*time.Second
		})

		start := time.Now()
		resp := postMessages(t, proxy, anthropicReq, map[string]string{
			"x-api-key":    "user_test123",
			"X-Session-Id": "sess-firstbyte-12345",
		})
		_ = readAll(t, resp)
		elapsed := time.Since(start)

		if resp.StatusCode != http.StatusTooManyRequests {
			t.Fatalf("status = %d, want 429", resp.StatusCode)
		}
		if elapsed < firstIdle || elapsed > 3*time.Second {
			t.Errorf("elapsed = %v, want >= %v and << streamIdle", elapsed, firstIdle)
		}

		timeouts := logs.findByMsg("stream idle timeout")
		if len(timeouts) != 1 {
			t.Fatalf("stream idle timeout logs = %d, want 1", len(timeouts))
		}
		attrs := timeouts[0].Attrs
		if attrs["phase"] != "first_byte" {
			t.Errorf("phase = %v, want first_byte", attrs["phase"])
		}
		if attrs["idle"] != firstIdle {
			t.Errorf("idle = %v, want %v", attrs["idle"], firstIdle)
		}
		if attrs["mult"] != int64(1) {
			t.Errorf("mult = %v, want 1", attrs["mult"])
		}
		if attrs["session"] != "sess-fir" {
			t.Errorf("session = %v, want 8-char prefix sess-fir", attrs["session"])
		}
		if _, hasElapsed := attrs["elapsed"]; hasElapsed {
			t.Errorf("timeout log must NOT include elapsed attr: %v", attrs)
		}

		slows := logs.findByMsg("stream idle slow")
		if len(slows) == 0 {
			t.Error("expected at least one soft half-idle warning (stream idle slow)")
		} else {
			if slows[0].Attrs["phase"] != "first_byte" {
				t.Errorf("slow phase = %v, want first_byte", slows[0].Attrs["phase"])
			}
			if slows[0].Attrs["halfIdle"] != firstIdle/2 || slows[0].Attrs["idle"] != firstIdle {
				t.Errorf("slow halfIdle/idle = (%v, %v), want (%v, %v)",
					slows[0].Attrs["halfIdle"], slows[0].Attrs["idle"], firstIdle/2, firstIdle)
			}
		}
	})

	t.Run("内容开始后切换到 stream 阶段且停顿超过 first_byte 仍正常完成", func(t *testing.T) {
		const (
			firstIdle  = 80 * time.Millisecond
			streamIdle = 500 * time.Millisecond
		)
		f := newFakeCC(t)
		proxy := newChatProxy(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path != "/v1/generate" {
				f.serve(w, r)
				return
			}
			_, _ = io.Copy(io.Discard, r.Body)
			w.Header().Set("Content-Type", "application/x-ndjson")
			fl, _ := w.(http.Flusher)
			_, _ = w.Write([]byte("{\"type\":\"start\"}\n{\"type\":\"text-delta\",\"text\":\"hello \"}\n"))
			if fl != nil {
				fl.Flush()
			}
			// 停顿 180ms：大于 IdleFirstByte(80ms)，但小于 IdleStream(500ms)
			time.Sleep(180 * time.Millisecond)
			_, _ = w.Write([]byte("{\"type\":\"text-delta\",\"text\":\"world\"}\n{\"type\":\"finish\",\"finishReason\":\"stop\",\"totalUsage\":{\"inputTokens\":20,\"outputTokens\":10}}\n"))
			if fl != nil {
				fl.Flush()
			}
		}), func(c *config.Config) {
			c.IdleFirstByte, c.IdleStream, c.IdleBuffer = firstIdle, streamIdle, 10*time.Second
		})

		resp := postMessages(t, proxy, anthropicReq, map[string]string{"x-api-key": "user_test123"})
		sse := readAll(t, resp)
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("status = %d, want 200\nbody:\n%s", resp.StatusCode, sse)
		}
		if !strings.Contains(sse, `"text":"hello "`) || !strings.Contains(sse, `"text":"world"`) {
			t.Errorf("expected full response across pause > IdleFirstByte:\n%s", sse)
		}
		if !strings.Contains(sse, "event: message_stop") {
			t.Errorf("expected clean message_stop:\n%s", sse)
		}
	})

	t.Run("Responses 流内容开始后超时关闭残留 item 并记录 stream 阶段无 elapsed", func(t *testing.T) {
		logs := captureSlog(t)
		const (
			firstIdle  = 50 * time.Millisecond
			streamIdle = 160 * time.Millisecond
		)
		f := newFakeCC(t)
		proxy := stallingProxy(t, f, []string{
			`{"type":"start"}`,
			`{"type":"text-delta","text":"partial"}`,
		}, func(c *config.Config) {
			c.IdleFirstByte, c.IdleStream, c.IdleBuffer = firstIdle, streamIdle, 10*time.Second
		})

		resp := postResponses(t, proxy, responsesBody(true, ""), map[string]string{
			"Authorization": "Bearer user_test123",
			"X-Session-Id":  "sess-resp-midstream",
		})
		sse := readAll(t, resp)
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("status = %d, want 200\n%s", resp.StatusCode, sse)
		}
		assertOrdered(t, "responses sse", sse, []string{
			"event: response.output_item.added",
			"event: response.content_part.added",
			"event: response.output_text.delta",
			"event: response.content_part.done",
			"event: response.output_item.done",
			"event: response.failed",
		})

		timeouts := logs.findByMsg("stream idle timeout")
		if len(timeouts) != 1 {
			t.Fatalf("stream idle timeout logs = %d, want 1", len(timeouts))
		}
		attrs := timeouts[0].Attrs
		if attrs["phase"] != "stream" || attrs["idle"] != streamIdle || attrs["mult"] != int64(1) {
			t.Errorf("unexpected timeout attrs: %v", attrs)
		}
		if _, hasElapsed := attrs["elapsed"]; hasElapsed {
			t.Errorf("timeout log must NOT include elapsed attr: %v", attrs)
		}
	})
}

// TestIdleTimeout_PerSessionEscalationAndReset 端到端验证同一会话连续超时 ×2 递增、
// 跨会话完全隔离、以及成功完成后倍率重置为 1×。
func TestIdleTimeout_PerSessionEscalationAndReset(t *testing.T) {
	logs := captureSlog(t)
	const firstIdle = 60 * time.Millisecond
	var shouldStall atomic.Bool
	shouldStall.Store(true)

	f := newFakeCC(t)
	proxy := newChatProxy(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/generate" {
			f.serve(w, r)
			return
		}
		if !shouldStall.Load() {
			f.serve(w, r)
			return
		}
		_, _ = io.Copy(io.Discard, r.Body)
		hj, ok := w.(http.Hijacker)
		if !ok {
			return
		}
		conn, buf, err := hj.Hijack()
		if err != nil {
			return
		}
		defer func() { _ = conn.Close() }()
		_, _ = buf.WriteString("HTTP/1.1 200 OK\r\nContent-Type: application/x-ndjson\r\nTransfer-Encoding: chunked\r\n\r\n")
		payload := "{\"type\":\"start\"}\n"
		_, _ = fmt.Fprintf(buf, "%x\r\n%s\r\n", len(payload), payload)
		_ = buf.Flush()
		var b [64]byte
		for {
			if _, err := buf.Read(b[:]); err != nil {
				return
			}
		}
	}), func(c *config.Config) {
		c.IdleFirstByte, c.IdleStream, c.IdleBuffer = firstIdle, 10*time.Second, 10*time.Second
	})

	hit := func(session string) *http.Response {
		return postMessages(t, proxy, anthropicReq, map[string]string{
			"x-api-key":    "user_test123",
			"X-Session-Id": session,
		})
	}

	// 1. 会话 A 第 1 次超时：1× (60ms)
	r1 := hit("sessA-0001-xyz")
	_ = readAll(t, r1)
	if r1.StatusCode != http.StatusTooManyRequests {
		t.Fatalf("A#1 status = %d, want 429", r1.StatusCode)
	}

	// 2. 会话 A 第 2 次超时：2× (120ms)
	start := time.Now()
	r2 := hit("sessA-0001-xyz")
	_ = readAll(t, r2)
	if r2.StatusCode != http.StatusTooManyRequests {
		t.Fatalf("A#2 status = %d, want 429", r2.StatusCode)
	}
	if el := time.Since(start); el < 2*firstIdle {
		t.Errorf("A#2 elapsed = %v, want >= 2x firstIdle (%v)", el, 2*firstIdle)
	}

	// 3. 会话 B 第 1 次超时：隔离，仍为 1× (60ms)
	rB := hit("sessB-0001-xyz")
	_ = readAll(t, rB)
	if rB.StatusCode != http.StatusTooManyRequests {
		t.Fatalf("B#1 status = %d, want 429", rB.StatusCode)
	}

	// 4. 会话 A 成功完成一次：重置倍率
	shouldStall.Store(false)
	rOK := hit("sessA-0001-xyz")
	_ = readAll(t, rOK)
	if rOK.StatusCode != http.StatusOK {
		t.Fatalf("A#ok status = %d, want 200", rOK.StatusCode)
	}

	// 5. 会话 A 再次超时：应回落为 1× (60ms)
	shouldStall.Store(true)
	r3 := hit("sessA-0001-xyz")
	_ = readAll(t, r3)
	if r3.StatusCode != http.StatusTooManyRequests {
		t.Fatalf("A#3 status = %d, want 429", r3.StatusCode)
	}

	// 通过日志精确校验 4 次超时的 (session, mult, idle) 轨迹，完全确定性
	timeouts := logs.findByMsg("stream idle timeout")
	if len(timeouts) != 4 {
		t.Fatalf("timeout log count = %d, want 4", len(timeouts))
	}
	want := []struct {
		session string
		mult    int64
		idle    time.Duration
	}{
		{"sessA-00", 1, firstIdle},
		{"sessA-00", 2, 2 * firstIdle},
		{"sessB-00", 1, firstIdle},
		{"sessA-00", 1, firstIdle},
	}
	for i, w := range want {
		a := timeouts[i].Attrs
		if a["mult"] != w.mult || a["idle"] != w.idle || a["session"] != w.session {
			t.Errorf("timeout[%d] = (session=%v, mult=%v, idle=%v), want (%v, %v, %v)",
				i, a["session"], a["mult"], a["idle"], w.session, w.mult, w.idle)
		}
		if _, hasElapsed := a["elapsed"]; hasElapsed {
			t.Errorf("timeout[%d] must not contain elapsed", i)
		}
	}
}
