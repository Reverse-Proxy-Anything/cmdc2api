package server

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"reflect"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/B1anYu/cmdc2api/internal/config"
	"github.com/B1anYu/cmdc2api/internal/masq"
	"github.com/B1anYu/cmdc2api/internal/translate"
	"github.com/B1anYu/cmdc2api/internal/types"
)

// newFakeCC 模拟 cmdc 上游：记录收到的请求，按脚本回 NDJSON。
type fakeCC struct {
	mu         sync.Mutex
	script     []string
	status     int // 非 0 时 /v1/generate 返回该状态码
	errBody    string
	inits      int
	modelsHits int // /provider/v1/models 被真实请求的次数（缓存隔离断言用）
	genReqs    []capturedGen
}

type capturedGen struct {
	headers http.Header
	body    map[string]any
}

func newFakeCC(t *testing.T) *fakeCC {
	return &fakeCC{script: defaultScript()}
}

func defaultScript() []string {
	return []string{
		`{"type":"start"}`,
		`{"type":"reasoning-delta","text":"pondering"}`,
		`{"type":"text-delta","text":"Hello!"}`,
		`{"type":"tool-call","toolCallId":"toolu_1","toolName":"get_weather","input":{"city":"SF"}}`,
		`{"type":"finish","finishReason":"tool-calls","totalUsage":{"inputTokens":100,"outputTokens":42,"cachedInputTokens":10}}`,
	}
}

// newProxy 起一个连着假上游的代理。
func newProxy(t *testing.T, f *fakeCC, mutate func(*config.Config)) *httptest.Server {
	t.Helper()
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// 假上游本体
		f.serve(w, r)
	}))
	t.Cleanup(up.Close)

	cfg := config.Config{
		Port:               0,
		Host:               "127.0.0.1",
		APIBase:            up.URL,
		StateFile:          filepath.Join(t.TempDir(), "state.json"),
		ZDR:                false,
		MaxBodyBytes:       10 << 20,
		ModelRefresh:       time.Minute,
		IdleFirstByte:      5 * time.Second,
		IdleStream:         5 * time.Second,
		IdleBuffer:         5 * time.Second,
		SessionStrategy:    "prefix",
		AssistantReasoning: false,
		FakeNodeVersion:    "v22.21.0",
	}
	if mutate != nil {
		mutate(&cfg)
	}
	state := masq.LoadState(cfg.StateFile)
	ver := masq.NewCCVersion() // 不 Start()，避免测试访问 npm
	srv := New(cfg, state, ver)
	proxy := httptest.NewServer(srv.Handler())
	t.Cleanup(proxy.Close)
	return proxy
}

// serve 复用 mux 逻辑：直接把假上游做成独立 handler 集合。
func (f *fakeCC) serve(w http.ResponseWriter, r *http.Request) {
	switch {
	case r.URL.Path == "/v1/fingerprint/record" && r.Method == "POST":
		f.mu.Lock()
		f.inits++
		f.mu.Unlock()
		w.WriteHeader(http.StatusOK)
	case r.URL.Path == "/v1/lifecycle-events" && r.Method == "POST":
		w.WriteHeader(http.StatusOK)
	case r.URL.Path == "/provider/v1/models" && r.Method == "GET":
		f.mu.Lock()
		f.modelsHits++
		f.mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		// 按 key 返回不同列表：/v1/models 的缓存必须按 key 隔离（F28），
		// 否则后一个 key（或无 key 请求）会拿到前一个 key 拉回来的列表。
		if strings.HasSuffix(r.Header.Get("Authorization"), "user_keyb") {
			_, _ = w.Write([]byte(`{"data":[{"id":"provider/model-b"}]}`))
			return
		}
		_, _ = w.Write([]byte(`{"data":[{"id":"provider/model-x"}]}`))
	case r.URL.Path == "/v1/generate" && r.Method == "POST":
		// 模拟网关准入（CLI 1.96+）：头不合规直接 403，不进入成功记录路径。
		if r.Header.Get("User-Agent") != "cli" ||
			r.Header.Get("x-cli-environment") != "production" ||
			r.Header.Get("x-cli-surface") != "cli" ||
			!testVersionAtLeast(r.Header.Get("x-command-code-version"), "1.96.0") {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusForbidden)
			_, _ = w.Write([]byte(`{"error":{"message":"forbidden: CLI admission required"}}`))
			return
		}
		body, _ := io.ReadAll(r.Body)
		var parsed map[string]any
		_ = json.Unmarshal(body, &parsed)
		f.mu.Lock()
		f.genReqs = append(f.genReqs, capturedGen{headers: r.Header.Clone(), body: parsed})
		status, errBody, script := f.status, f.errBody, f.script
		f.mu.Unlock()
		if status != 0 {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(status)
			_, _ = w.Write([]byte(errBody))
			return
		}
		w.Header().Set("Content-Type", "application/x-ndjson")
		if flusher, ok := w.(http.Flusher); ok {
			for _, line := range script {
				_, _ = w.Write([]byte(line + "\n"))
				flusher.Flush()
			}
		} else {
			for _, line := range script {
				_, _ = w.Write([]byte(line + "\n"))
			}
		}
	default:
		w.WriteHeader(http.StatusNotFound)
	}
}

const anthropicReq = `{
	"model": "claude-sonnet-4-6",
	"max_tokens": 1024,
	"stream": true,
	"system": [{"type": "text", "text": "You are a weather bot.", "cache_control": {"type": "ephemeral"}}],
	"tools": [{"name": "get_weather", "description": "get weather", "input_schema": {"type": "object", "properties": {"city": {"type": "string"}}}}],
	"messages": [{"role": "user", "content": "weather in SF?"}]
}`

func postMessages(t *testing.T, proxy *httptest.Server, body string, headers map[string]string) *http.Response {
	t.Helper()
	req, err := http.NewRequest(http.MethodPost, proxy.URL+"/v1/messages", strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/json")
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	resp, err := proxy.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	return resp
}

func TestEndToEnd_StreamHappyPath(t *testing.T) {
	f := newFakeCC(t)
	proxy := newProxy(t, f, nil)

	resp := postMessages(t, proxy, anthropicReq, map[string]string{"x-api-key": "user_test123"})
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d", resp.StatusCode)
	}
	if ct := resp.Header.Get("Content-Type"); !strings.Contains(ct, "text/event-stream") {
		t.Errorf("content-type = %s", ct)
	}
	body, _ := io.ReadAll(resp.Body)
	sse := string(body)

	// SSE 生命周期完整性
	if !strings.HasPrefix(sse, "event: message_start") {
		t.Errorf("stream must start with message_start:\n%.200s", sse)
	}
	if !strings.Contains(sse, "thinking_delta") || !strings.Contains(sse, "signature_delta") {
		t.Errorf("thinking + signature missing:\n%s", sse)
	}
	if !strings.Contains(sse, `"partial_json":"{\"city\":\"SF\"}"`) {
		t.Errorf("tool input missing:\n%s", sse)
	}
	if !strings.Contains(sse, `"stop_reason":"tool_use"`) {
		t.Errorf("stop_reason missing:\n%s", sse)
	}
	if !strings.HasSuffix(strings.TrimSpace(sse), "event: message_stop\ndata: {\"type\":\"message_stop\"}") {
		t.Errorf("stream must end with message_stop:\n%.200s", sse)
	}

	// 上游侧断言：伪装头 + 直转信封
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.genReqs) != 1 {
		t.Fatalf("generate calls = %d", len(f.genReqs))
	}
	gen := f.genReqs[0]
	h := gen.headers
	checkUpstreamHeaders(t, h)
	// prefix 会话策略：无显式 session 头时必须带 x-session-id，且信封 threadId 与其一致
	sid := h.Get("x-session-id")
	if sid == "" {
		t.Error("x-session-id missing")
	}
	if gen.body["threadId"] != sid {
		t.Errorf("envelope threadId = %#v, want %q", gen.body["threadId"], sid)
	}
	if f.inits != 1 {
		t.Errorf("fingerprint init requests = %d, want 1 (via /v1/fingerprint/record)", f.inits)
	}
	if v, ok := gen.body["skills"]; !ok || v != nil {
		t.Errorf("envelope skills = (%v, %v), want (nil, true)", v, ok)
	}
	if cfg, ok := gen.body["config"].(map[string]any); !ok || cfg["environment"] != "win32" {
		t.Errorf("envelope config.environment = %v, want win32", gen.body["config"])
	}

	params := gen.body["params"].(map[string]any)
	if sys, ok := params["system"].(string); !ok || !strings.Contains(sys, "weather bot") {
		t.Errorf("params.system wrong: %v", params["system"])
	}
	if params["stream"] != true {
		t.Error("params.stream must be true")
	}
	if tools, ok := params["tools"].([]any); !ok || len(tools) == 0 {
		t.Error("params.tools missing")
	} else if t0, ok := tools[0].(map[string]any); ok {
		if _, hasType := t0["type"]; hasType {
			t.Errorf("1.96.2 tools must omit type field, got %v", t0)
		}
	}
	// system 带 cache_control 而 part 无 → 首个 user text part 合成 ephemeral 标记
	msgs := params["messages"].([]any)
	first := msgs[0].(map[string]any)
	parts := first["content"].([]any)
	part := parts[0].(map[string]any)
	if cc, ok := part["cache_control"].(map[string]any); !ok || cc["type"] != "ephemeral" {
		t.Errorf("synthesized cache marker missing: %v", part)
	}
}

func TestEndToEnd_SessionAffinity(t *testing.T) {
	f := newFakeCC(t)
	proxy := newProxy(t, f, nil)

	// 同一对话两轮：首条用户消息不变 → 同一会话
	post1 := postMessages(t, proxy, anthropicReq, map[string]string{"x-api-key": "user_test123"})
	_, _ = io.Copy(io.Discard, post1.Body)
	_ = post1.Body.Close()
	post2 := postMessages(t, proxy, `{
		"model": "claude-sonnet-4-6", "max_tokens": 1024, "stream": true,
		"system": [{"type": "text", "text": "You are a weather bot."}],
		"tools": [{"name": "get_weather", "description": "get weather", "input_schema": {"type": "object", "properties": {"city": {"type": "string"}}}}],
		"messages": [
			{"role": "user", "content": "weather in SF?"},
			{"role": "assistant", "content": "Let me check."},
			{"role": "user", "content": "thanks"}
		]
	}`, map[string]string{"x-api-key": "user_test123"})
	_, _ = io.Copy(io.Discard, post2.Body)
	_ = post2.Body.Close()

	f.mu.Lock()
	if len(f.genReqs) != 2 {
		f.mu.Unlock()
		t.Fatalf("generate calls = %d", len(f.genReqs))
	}
	s1 := f.genReqs[0].headers.Get("x-session-id")
	s2 := f.genReqs[1].headers.Get("x-session-id")
	f.mu.Unlock()
	if s1 == "" || s1 != s2 {
		t.Errorf("same conversation must reuse session: %q vs %q", s1, s2)
	}

	// 显式 session 头优先
	post3 := postMessages(t, proxy, anthropicReq, map[string]string{
		"x-api-key": "user_test123", "X-Session-Id": "explicit-session-42",
	})
	_, _ = io.Copy(io.Discard, post3.Body)
	_ = post3.Body.Close()
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.genReqs) != 3 {
		t.Fatalf("generate calls = %d, want 3", len(f.genReqs))
	}
	if s3 := f.genReqs[2].headers.Get("x-session-id"); s3 != "explicit-session-42" {
		t.Errorf("explicit session header must win, got %q", s3)
	}
	if _, hasThread := f.genReqs[2].body["threadId"]; hasThread {
		t.Errorf("non-UUID explicit session must omit threadId, got %v", f.genReqs[2].body["threadId"])
	}
}

func checkUpstreamHeaders(t *testing.T, h http.Header) {
	t.Helper()
	if ua := h.Get("User-Agent"); ua != "cli" {
		t.Errorf("User-Agent = %q, want %q", ua, "cli")
	}
	if h.Get("Authorization") != "Bearer user_test123" {
		t.Errorf("authorization = %q", h.Get("Authorization"))
	}
	if h.Get("x-cli-environment") != "production" {
		t.Error("x-cli-environment missing")
	}
	if h.Get("x-cli-surface") != "cli" {
		t.Errorf("x-cli-surface = %q, want %q", h.Get("x-cli-surface"), "cli")
	}
	version := h.Get("x-command-code-version")
	if version == "" {
		t.Error("x-command-code-version missing")
	} else if !testVersionAtLeast(version, "1.96.0") {
		t.Errorf("x-command-code-version = %q, want >= 1.96.0", version)
	}
	if v := h.Get("x-co-flag"); v != "" {
		t.Errorf("legacy x-co-flag must not be sent, got %q", v)
	}
	if h.Get("x-taste-learning") != "false" {
		t.Error("x-taste-learning missing")
	}
	if !strings.HasPrefix(h.Get("x-project-slug"), "c-users-dev-projects-") {
		t.Errorf("x-project-slug = %q", h.Get("x-project-slug"))
	}
	if !traceparentRe.MatchString(h.Get("traceparent")) {
		t.Errorf("traceparent = %q", h.Get("traceparent"))
	}
}

var traceparentRe = regexp.MustCompile(`^00-[0-9a-f]{32}-[0-9a-f]{16}-01$`)

// testVersionAtLeast 与 masq 的版本准入判定同口径：解析前三段十进制整数比较。
func testVersionAtLeast(v, min string) bool {
	parse := func(s string) ([3]int, bool) {
		s = strings.TrimPrefix(s, "v")
		parts := strings.Split(s, ".")
		if len(parts) < 3 {
			return [3]int{}, false
		}
		var nums [3]int
		for i := range 3 {
			if parts[i] == "" {
				return [3]int{}, false
			}
			for _, r := range parts[i] {
				if r < '0' || r > '9' {
					return [3]int{}, false
				}
			}
			n, err := strconv.Atoi(parts[i])
			if err != nil {
				return [3]int{}, false
			}
			nums[i] = n
		}
		return nums, true
	}
	a, okA := parse(v)
	b, okB := parse(min)
	if !okA || !okB {
		return false
	}
	for i := range 3 {
		if a[i] != b[i] {
			return a[i] > b[i]
		}
	}
	return true
}

func TestEndToEnd_NonStreamAggregation(t *testing.T) {
	f := newFakeCC(t)
	proxy := newProxy(t, f, nil)

	req := strings.Replace(anthropicReq, `"stream": true`, `"stream": false`, 1)
	resp := postMessages(t, proxy, req, map[string]string{"x-api-key": "user_test123"})
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d", resp.StatusCode)
	}
	var msg map[string]any
	if err := json.NewDecoder(resp.Body).Decode(&msg); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if msg["type"] != "message" || msg["role"] != "assistant" {
		t.Errorf("message meta wrong: %v", msg)
	}
	content := msg["content"].([]any)
	if len(content) != 3 {
		t.Fatalf("content = %d blocks, want 3 (thinking/text/tool_use): %v", len(content), content)
	}
	thinking := content[0].(map[string]any)
	if thinking["type"] != "thinking" || thinking["signature"] == nil {
		t.Errorf("thinking block wrong: %v", thinking)
	}
	tu := content[2].(map[string]any)
	if tu["type"] != "tool_use" || tu["name"] != "get_weather" {
		t.Errorf("tool_use block wrong: %v", tu)
	}
	if inp, ok := tu["input"].(map[string]any); !ok || inp["city"] != "SF" {
		t.Errorf("tool input wrong: %v", tu["input"])
	}
	if msg["stop_reason"] != "tool_use" {
		t.Errorf("stop_reason = %v", msg["stop_reason"])
	}
	usage := msg["usage"].(map[string]any)
	// input_tokens = inputTokens − cached = 100 − 10 = 90
	if usage["input_tokens"] != float64(90) || usage["output_tokens"] != float64(42) ||
		usage["cache_read_input_tokens"] != float64(10) {
		t.Errorf("usage wrong: %v", usage)
	}
}

func TestEndToEnd_AuthAndValidation(t *testing.T) {
	f := newFakeCC(t)
	proxy := newProxy(t, f, nil)

	// 401：缺 key（文案点明期望的 key 形状，见 missingAPIKeyMessage）
	resp := postMessages(t, proxy, anthropicReq, nil)
	body := readAll(t, resp)
	if resp.StatusCode != http.StatusUnauthorized {
		t.Errorf("no key: status = %d, want 401", resp.StatusCode)
	}
	if !strings.Contains(body, "user_") {
		t.Errorf("401 message must hint the user_ key shape: %s", body)
	}
	// 非 user_ 形态的 key 不再被本地拒绝：代理不校验 key 合法性，原样透传上游，
	// 由上游判定并把错误原路返回（F26）。断言见 TestEndToEnd_NonUserKeyPassedThrough。
	resp = postMessages(t, proxy, anthropicReq, map[string]string{"x-api-key": "sk-bad"})
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Errorf("non-user key: status = %d, want 200 (透传上游)", resp.StatusCode)
	}
	// 400：坏 JSON（Anthropic 端点 → Anthropic 形状；OpenAI 端点侧见
	// TestChatCompletions_ReadBodyErrorsUseOpenAIShape / TestResponses_ReadBodyErrorsUseOpenAIShape）
	resp = postMessages(t, proxy, `{not json`, map[string]string{"x-api-key": "user_test123"})
	body = readAll(t, resp)
	if resp.StatusCode != http.StatusBadRequest {
		t.Errorf("bad json: status = %d, want 400", resp.StatusCode)
	}
	assertAnthropicError(t, decodeJSON(t, body), "invalid_request_error", "Invalid JSON body")
	// 400：空 messages
	resp = postMessages(t, proxy, `{"model":"m","messages":[]}`, map[string]string{"x-api-key": "user_test123"})
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusBadRequest {
		t.Errorf("empty messages: status = %d, want 400", resp.StatusCode)
	}
	// 413：超限（MaxBodyBytes 压到 1KB）
	small := newProxy(t, f, func(c *config.Config) { c.MaxBodyBytes = 1024 })
	resp = postMessages(t, small, anthropicReq+strings.Repeat(" ", 4096), map[string]string{"x-api-key": "user_test123"})
	body = readAll(t, resp)
	if resp.StatusCode != http.StatusRequestEntityTooLarge {
		t.Errorf("oversize: status = %d, want 413", resp.StatusCode)
	}
	assertAnthropicError(t, decodeJSON(t, body), "invalid_request_error", "exceeds")
	// 404：未知路径
	resp2, _ := http.Get(proxy.URL + "/v1/unknown")
	_ = resp2.Body.Close()
	if resp2.StatusCode != http.StatusNotFound {
		t.Errorf("unknown path: status = %d, want 404", resp2.StatusCode)
	}
}

func TestEndToEnd_UpstreamErrorMapping(t *testing.T) {
	f := newFakeCC(t)
	f.mu.Lock()
	f.status = 429
	f.errBody = `{"error":{"message":"rate limited, slow down"}}`
	f.mu.Unlock()
	proxy := newProxy(t, f, nil)

	resp := postMessages(t, proxy, anthropicReq, map[string]string{"x-api-key": "user_test123"})
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusTooManyRequests {
		t.Fatalf("status = %d, want 429", resp.StatusCode)
	}
	if ra := resp.Header.Get("Retry-After"); ra != "30" {
		t.Errorf("Retry-After = %q, want 30", ra)
	}
	var body map[string]any
	_ = json.NewDecoder(resp.Body).Decode(&body)
	errObj := body["error"].(map[string]any)
	if errObj["type"] != "rate_limit_error" || !strings.Contains(errObj["message"].(string), "slow down") {
		t.Errorf("error body wrong: %v", errObj)
	}
}

func TestEndToEnd_ZeroOutputReturns429BeforeHeaders(t *testing.T) {
	f := newFakeCC(t)
	f.mu.Lock()
	f.script = []string{
		`{"type":"start"}`,
		`{"type":"finish","finishReason":"stop","totalUsage":{"inputTokens":50,"outputTokens":0}}`,
	}
	f.mu.Unlock()
	proxy := newProxy(t, f, nil)

	resp := postMessages(t, proxy, anthropicReq, map[string]string{"x-api-key": "user_test123"})
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusTooManyRequests {
		t.Fatalf("zero output: status = %d, want 429 (delayed 200)", resp.StatusCode)
	}
	if ct := resp.Header.Get("Content-Type"); !strings.Contains(ct, "application/json") {
		t.Errorf("content-type = %s", ct)
	}
}

func TestEndToEnd_LifecyclePreRequests(t *testing.T) {
	f := newFakeCC(t)
	proxy := newProxy(t, f, nil)

	resp := postMessages(t, proxy, anthropicReq, map[string]string{"x-api-key": "user_test456"})
	_, _ = io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()

	f.mu.Lock()
	defer f.mu.Unlock()
	if f.inits < 1 {
		t.Errorf("fingerprint/record should fire on first request per key, got %d", f.inits)
	}
}

func TestEndToEnd_Models(t *testing.T) {
	f := newFakeCC(t)
	proxy := newProxy(t, f, nil)

	// 无 key → 硬编码回退
	resp, _ := http.Get(proxy.URL + "/v1/models")
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("models status = %d", resp.StatusCode)
	}
	var body map[string]any
	_ = json.NewDecoder(resp.Body).Decode(&body)
	_ = resp.Body.Close()
	data := body["data"].([]any)
	first := data[0].(map[string]any)
	if first["type"] != "model" || first["id"] != "claude-sonnet-4-6" {
		t.Errorf("fallback models wrong: %v", first)
	}
}

func TestEndToEnd_Health(t *testing.T) {
	f := newFakeCC(t)
	proxy := newProxy(t, f, nil)
	resp, err := http.Get(proxy.URL + "/health")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	b, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != http.StatusOK || string(b) != "OK" {
		t.Errorf("health = %d %q", resp.StatusCode, b)
	}
}

// 兜底 404（未注册路径）与 panic 恢复这类「handler 之外的出口」也必须按端点协议出形状：
// OpenAI 端点出 OpenAI 形状，其余保持 Anthropic 形状，否则客户端 SDK 解析失败。
// 形状判定依据：Anthropic 体有顶层 "type":"error"，OpenAI 体只有 "error" 对象。
func TestEndToEnd_NotFoundShapeByPath(t *testing.T) {
	cases := []struct {
		path   string
		openAI bool
	}{
		{"/v1/messages/nope", false},
		{"/messages/nope", false},
		{"/v1/models/nope", false},
		{"/models/nope", false},
		{"/nope", false},
		{"/v1/chat/completions/nope", true},
		{"/chat/completions/nope", true},
		{"/v1/responses/nope", true},
		{"/responses/nope", true},
	}
	f := newFakeCC(t)
	proxy := newProxy(t, f, nil)
	for _, tc := range cases {
		t.Run(tc.path, func(t *testing.T) {
			resp, err := http.Post(proxy.URL+tc.path, "application/json", strings.NewReader("{}"))
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = resp.Body.Close() }()
			if resp.StatusCode != http.StatusNotFound {
				t.Fatalf("status = %d, want 404", resp.StatusCode)
			}
			var body map[string]any
			if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
				t.Fatalf("decode body: %v", err)
			}
			_, hasTopLevelType := body["type"]
			if hasTopLevelType == tc.openAI {
				t.Fatalf("body = %v, want openAI=%v", body, tc.openAI)
			}
			errObj, ok := body["error"].(map[string]any)
			if !ok || errObj["type"] != "not_found_error" {
				t.Errorf("error = %v, want {type: not_found_error}", body["error"])
			}
			if !tc.openAI {
				msg, _ := errObj["message"].(string)
				if !strings.Contains(msg, "POST /v1/messages") || !strings.Contains(msg, "GET /health") {
					t.Errorf("404 message should list valid endpoints, got %q", msg)
				}
			}
		})
	}
}

// TestEndToEnd_SelfDiagnosing404And405 覆盖 Issue #5 的 404/405 自诊断响应：
//   - 已知端点错用 HTTP 方法 → 405 Method Not Allowed + Allow 头（Anthropic & OpenAI 双协议形状）
//   - 重复 /v1/v1/ 前缀 → 404 专项提示不要在 Base URL 中包含 /v1（且 /v1/v1/chat/completions、/v1/v1/responses 保留 OpenAI 形状）
//   - 一般 404（含 GET /v1、拼写错误路径）→ 404 列出合法端点与 Base URL 指引
//   - OPTIONS 预检不受影响，仍返回 204
func TestEndToEnd_SelfDiagnosing404And405(t *testing.T) {
	f := newFakeCC(t)
	proxy := newProxy(t, f, nil)

	cases := []struct {
		name       string
		method     string
		path       string
		wantStatus int
		wantAllow  string
		wantType   string
		wantOpenAI bool
		wantSubs   []string
	}{
		{
			name:       "GET /v1 general 404",
			method:     http.MethodGet,
			path:       "/v1",
			wantStatus: http.StatusNotFound,
			wantType:   "not_found_error",
			wantOpenAI: false,
			wantSubs:   []string{"POST /v1/messages", "POST /v1/chat/completions", "POST /v1/responses", "GET /v1/models", "GET /health", "no /v1"},
		},
		{
			name:       "GET /v1/messages 405 Allow POST",
			method:     http.MethodGet,
			path:       "/v1/messages",
			wantStatus: http.StatusMethodNotAllowed,
			wantAllow:  "POST",
			wantType:   "invalid_request_error",
			wantOpenAI: false,
			wantSubs:   []string{"GET", "/v1/messages", "POST"},
		},
		{
			name:       "PUT /messages alias 405 Allow POST",
			method:     http.MethodPut,
			path:       "/messages",
			wantStatus: http.StatusMethodNotAllowed,
			wantAllow:  "POST",
			wantType:   "invalid_request_error",
			wantOpenAI: false,
			wantSubs:   []string{"PUT", "/messages", "POST"},
		},
		{
			name:       "GET /v1/chat/completions 405 OpenAI shape",
			method:     http.MethodGet,
			path:       "/v1/chat/completions",
			wantStatus: http.StatusMethodNotAllowed,
			wantAllow:  "POST",
			wantType:   "invalid_request_error",
			wantOpenAI: true,
			wantSubs:   []string{"GET", "/v1/chat/completions", "POST"},
		},
		{
			name:       "GET /chat/completions alias 405 OpenAI shape",
			method:     http.MethodGet,
			path:       "/chat/completions",
			wantStatus: http.StatusMethodNotAllowed,
			wantAllow:  "POST",
			wantType:   "invalid_request_error",
			wantOpenAI: true,
			wantSubs:   []string{"GET", "/chat/completions", "POST"},
		},
		{
			name:       "GET /v1/responses 405 OpenAI shape",
			method:     http.MethodGet,
			path:       "/v1/responses",
			wantStatus: http.StatusMethodNotAllowed,
			wantAllow:  "POST",
			wantType:   "invalid_request_error",
			wantOpenAI: true,
			wantSubs:   []string{"GET", "/v1/responses", "POST"},
		},
		{
			name:       "DELETE /responses alias 405 OpenAI shape",
			method:     http.MethodDelete,
			path:       "/responses",
			wantStatus: http.StatusMethodNotAllowed,
			wantAllow:  "POST",
			wantType:   "invalid_request_error",
			wantOpenAI: true,
			wantSubs:   []string{"DELETE", "/responses", "POST"},
		},
		{
			name:       "POST /v1/models 405 Allow GET",
			method:     http.MethodPost,
			path:       "/v1/models",
			wantStatus: http.StatusMethodNotAllowed,
			wantAllow:  "GET",
			wantType:   "invalid_request_error",
			wantOpenAI: false,
			wantSubs:   []string{"POST", "/v1/models", "GET"},
		},
		{
			name:       "POST /models alias 405 Allow GET",
			method:     http.MethodPost,
			path:       "/models",
			wantStatus: http.StatusMethodNotAllowed,
			wantAllow:  "GET",
			wantType:   "invalid_request_error",
			wantOpenAI: false,
			wantSubs:   []string{"POST", "/models", "GET"},
		},
		{
			name:       "POST /health 405 Allow GET",
			method:     http.MethodPost,
			path:       "/health",
			wantStatus: http.StatusMethodNotAllowed,
			wantAllow:  "GET",
			wantType:   "invalid_request_error",
			wantOpenAI: false,
			wantSubs:   []string{"POST", "/health", "GET"},
		},
		{
			name:       "POST / root 405 Allow GET",
			method:     http.MethodPost,
			path:       "/",
			wantStatus: http.StatusMethodNotAllowed,
			wantAllow:  "GET",
			wantType:   "invalid_request_error",
			wantOpenAI: false,
			wantSubs:   []string{"POST", "/", "GET"},
		},
		{
			name:       "POST /v1/v1/messages duplicate /v1 hint Anthropic shape",
			method:     http.MethodPost,
			path:       "/v1/v1/messages",
			wantStatus: http.StatusNotFound,
			wantType:   "not_found_error",
			wantOpenAI: false,
			wantSubs:   []string{"Duplicate /v1", "do not include /v1 in your base URL", "POST /v1/messages", "GET /health"},
		},
		{
			name:       "POST /v1/v1/chat/completions duplicate /v1 hint OpenAI shape",
			method:     http.MethodPost,
			path:       "/v1/v1/chat/completions",
			wantStatus: http.StatusNotFound,
			wantType:   "not_found_error",
			wantOpenAI: true,
			wantSubs:   []string{"Duplicate /v1", "do not include /v1 in your base URL", "POST /v1/chat/completions"},
		},
		{
			name:       "POST /v1/v1/responses duplicate /v1 hint OpenAI shape",
			method:     http.MethodPost,
			path:       "/v1/v1/responses",
			wantStatus: http.StatusNotFound,
			wantType:   "not_found_error",
			wantOpenAI: true,
			wantSubs:   []string{"Duplicate /v1", "do not include /v1 in your base URL", "POST /v1/responses"},
		},
		{
			name:       "POST /v1/messagess typo 404",
			method:     http.MethodPost,
			path:       "/v1/messagess",
			wantStatus: http.StatusNotFound,
			wantType:   "not_found_error",
			wantOpenAI: false,
			wantSubs:   []string{"/v1/messagess", "POST /v1/messages", "GET /health"},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			req, err := http.NewRequest(tc.method, proxy.URL+tc.path, nil)
			if err != nil {
				t.Fatal(err)
			}
			resp, err := proxy.Client().Do(req)
			if err != nil {
				t.Fatal(err)
			}
			body := readAll(t, resp)
			if resp.StatusCode != tc.wantStatus {
				t.Fatalf("status = %d, want %d\nbody: %s", resp.StatusCode, tc.wantStatus, body)
			}
			if tc.wantAllow != "" {
				if got := resp.Header.Get("Allow"); got != tc.wantAllow {
					t.Errorf("Allow = %q, want %q", got, tc.wantAllow)
				}
			}
			parsed := decodeJSON(t, body)
			_, hasTopLevelType := parsed["type"]
			if hasTopLevelType == tc.wantOpenAI {
				t.Fatalf("envelope mismatch: body = %v, wantOpenAI = %v", parsed, tc.wantOpenAI)
			}
			errObj := mMap(t, parsed, "error")
			if got := mStr(t, errObj, "type"); got != tc.wantType {
				t.Errorf("error.type = %q, want %q", got, tc.wantType)
			}
			msg := mStr(t, errObj, "message")
			for _, sub := range tc.wantSubs {
				if !strings.Contains(msg, sub) {
					t.Errorf("error.message = %q, missing substring %q", msg, sub)
				}
			}
		})
	}

	// CORS OPTIONS 预检不被 405 拦截
	optReq, _ := http.NewRequest(http.MethodOptions, proxy.URL+"/v1/messages", nil)
	optResp, err := proxy.Client().Do(optReq)
	if err != nil {
		t.Fatal(err)
	}
	_ = optResp.Body.Close()
	if optResp.StatusCode != http.StatusNoContent {
		t.Errorf("OPTIONS /v1/messages status = %d, want 204", optResp.StatusCode)
	}
}

// F16：OpenAI 形状错误只有一份实现（translate.OpenAIErrorBody）。两条出口——开流前的
// JSON 错误响应（openaiErrors.Write，保留可重试状态码与 Retry-After 头）与流内错误帧
// （编码器，HTTP 状态码已发出只能换形状）——对同一 (type, message) 必须给出逐字段相同的
// 错误对象：客户端按 type/code 分流重试，形状一旦随「错误发生的时点」漂移就会分流错。
func TestOpenAIErrorShapeConvergedAcrossExits(t *testing.T) {
	for _, errType := range []string{
		"authentication_error", "invalid_request_error", "rate_limit_error",
		"not_found_error", "api_error", "overloaded_error",
	} {
		t.Run(errType, func(t *testing.T) {
			// 出口一：开流前 JSON 错误响应（状态码与 Retry-After 原样保留）
			rec := httptest.NewRecorder()
			openaiErrors{}.Write(rec, http.StatusBadGateway, errType, "boom", 7)
			if rec.Code != http.StatusBadGateway {
				t.Errorf("status = %d, want 502（只换形状不换码位）", rec.Code)
			}
			if got := rec.Header().Get("Retry-After"); got != "7" {
				t.Errorf("Retry-After = %q, want 7", got)
			}
			jsonBody := decodeJSON(t, rec.Body.String())
			if _, hasType := jsonBody["type"]; hasType {
				t.Errorf("OpenAI 形状不得带顶层 type: %v", jsonBody)
			}
			jsonErr := mMap(t, jsonBody, "error")
			if want := translate.OpenAIErrorBody(errType, "boom"); !reflect.DeepEqual(jsonErr, want) {
				t.Errorf("JSON 出口 error = %v, want 共享实现 %v", jsonErr, want)
			}

			// 出口二：流内错误帧（首帧前的错误不产帧，故先喂一条文本增量开流）
			enc := translate.NewChatEncoder("test-model", "chatcmpl-test")
			enc.Feed(types.StreamEvent{Data: types.ContentBlockDeltaEvent{
				Index: 0, Delta: types.TextDelta{Type: "text_delta", Text: "x"},
			}})
			frames := enc.Feed(types.NewErrorEvent(errType, "boom"))
			if len(frames) != 1 {
				t.Fatalf("error frames = %d, want 1", len(frames))
			}
			payloads := chatDataLines(t, string(frames[0]))
			if len(payloads) != 1 {
				t.Fatalf("error frame payloads = %v, want 1", payloads)
			}
			streamErr := mMap(t, decodeJSON(t, payloads[0]), "error")
			if !reflect.DeepEqual(streamErr, jsonErr) {
				t.Errorf("两条出口形状漂移：stream = %v, json = %v", streamErr, jsonErr)
			}
		})
	}
}

// ---------- 鉴权：不校验 key 形态（F26） ----------
// assertAnthropicError 断言 Anthropic 形状错误体：顶层 "type":"error" + error.{type,message}。
// OpenAI 形状无顶层 type（判定依据见 TestEndToEnd_NotFoundShapeByPath）。
func assertAnthropicError(t *testing.T, body map[string]any, wantType, wantMsgSub string) {
	t.Helper()
	if got := mStr(t, body, "type"); got != "error" {
		t.Errorf("top-level type = %q, want error (Anthropic shape)", got)
	}
	errObj := mMap(t, body, "error")
	if got := mStr(t, errObj, "type"); got != wantType {
		t.Errorf("error.type = %q, want %q", got, wantType)
	}
	if msg := mStr(t, errObj, "message"); !strings.Contains(msg, wantMsgSub) {
		t.Errorf("error.message = %q, want substring %q", msg, wantMsgSub)
	}
	if _, ok := errObj["code"]; ok {
		t.Errorf("Anthropic shape must not carry error.code: %v", errObj)
	}
}

// postJSONPath 打任意端点路径（三端点仅路径不同，错误出口形状才是有差异的部分）。
func postJSONPath(t *testing.T, proxy *httptest.Server, path, body string, headers map[string]string) *http.Response {
	t.Helper()
	req, err := http.NewRequest(http.MethodPost, proxy.URL+path, strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/json")
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	resp, err := proxy.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	return resp
}

// TestGetAPIKey_NoPrefixRestriction 代理不校验 key 的合法性（docs/protocol.md §一）：
// getAPIKey 只做「取 Bearer 之后的 token / 取 x-api-key 原值」的提取，不限制前缀形状。
func TestGetAPIKey_NoPrefixRestriction(t *testing.T) {
	cases := []struct {
		name    string
		headers map[string]string
		want    string
	}{
		{"x-api-key user_", map[string]string{"x-api-key": "user_abc123"}, "user_abc123"},
		{"x-api-key sk-", map[string]string{"x-api-key": "sk-abc123"}, "sk-abc123"},
		{"x-api-key 原值去掉首尾空白", map[string]string{"x-api-key": "  sk-abc123  "}, "sk-abc123"},
		{"bearer user_", map[string]string{"Authorization": "Bearer user_abc123"}, "user_abc123"},
		{"bearer sk-", map[string]string{"Authorization": "Bearer sk-abc123"}, "sk-abc123"},
		{"bearer token 去掉首尾空白", map[string]string{"Authorization": "Bearer   sk-abc123 "}, "sk-abc123"},
		{"bearer 空 token 时回落到 x-api-key", map[string]string{"Authorization": "Bearer ", "x-api-key": "user_zzz"}, "user_zzz"},
		{"非 Bearer 方案不当作 key", map[string]string{"Authorization": "Basic dXNlcg=="}, ""},
		{"无鉴权头", nil, ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			h := http.Header{}
			for k, v := range tc.headers {
				h.Set(k, v)
			}
			if got := getAPIKey(h); got != tc.want {
				t.Errorf("getAPIKey = %q, want %q", got, tc.want)
			}
		})
	}
}

// TestMissingAPIKeyMessageMentionsUserPrefix 401 只在确实没发 key 时触发，
// 文案需点明期望的 cmdc key 形状（user_ 前缀），且三端点共用同一句（避免三份漂移）。
func TestMissingAPIKeyMessageMentionsUserPrefix(t *testing.T) {
	f := newFakeCC(t)
	proxy := newProxy(t, f, nil)

	cases := []struct{ name, path, body string }{
		{"messages", "/v1/messages", anthropicReq},
		{"messages_alias", "/messages", anthropicReq},
		{"chat", "/v1/chat/completions", chatRequestBody(false)},
		{"chat_alias", "/chat/completions", chatRequestBody(false)},
		{"responses", "/v1/responses", responsesBody(false, "")},
		{"responses_alias", "/responses", responsesBody(false, "")},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			resp := postJSONPath(t, proxy, tc.path, tc.body, nil)
			body := readAll(t, resp)
			if resp.StatusCode != http.StatusUnauthorized {
				t.Fatalf("status = %d, want 401\nbody: %s", resp.StatusCode, body)
			}
			if !strings.Contains(body, "user_") {
				t.Errorf("401 message must hint the user_ key shape: %s", body)
			}
			if !strings.Contains(body, "Missing API key") {
				t.Errorf("401 message must keep the 'Missing API key' phrasing: %s", body)
			}
		})
	}

	// 未鉴权的请求不得触上游
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.genReqs) != 0 {
		t.Errorf("unauthenticated requests must not reach upstream, got %d", len(f.genReqs))
	}
}

// TestEndToEnd_NonUserKeyPassedThrough 非 user_ 形态的 key（如 sk-…）不做本地格式校验：
// 必须原样透传给上游（上游会报 invalid api key，原路返回给客户端），
// 而不是在本地被判成「没发 key」——那会把「格式不对」误报成「没发」。
func TestEndToEnd_NonUserKeyPassedThrough(t *testing.T) {
	cases := []struct {
		name       string
		headers    map[string]string
		wantBearer string
	}{
		{"x-api-key", map[string]string{"x-api-key": "sk-test-key"}, "Bearer sk-test-key"},
		{"authorization bearer", map[string]string{"Authorization": "Bearer sk-test-key"}, "Bearer sk-test-key"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := newFakeCC(t)
			proxy := newProxy(t, f, nil)

			resp := postMessages(t, proxy, anthropicReq, tc.headers)
			body := readAll(t, resp)
			if resp.StatusCode != http.StatusOK {
				t.Fatalf("status = %d, want 200 (key 应透传上游)\nbody: %s", resp.StatusCode, body)
			}
			f.mu.Lock()
			defer f.mu.Unlock()
			if len(f.genReqs) != 1 {
				t.Fatalf("generate calls = %d, want 1", len(f.genReqs))
			}
			if got := f.genReqs[0].headers.Get("Authorization"); got != tc.wantBearer {
				t.Errorf("upstream Authorization = %q, want %q", got, tc.wantBearer)
			}
		})
	}
}

// ---------- /v1/models 缓存按 key 隔离（F28） ----------

// TestEndToEnd_ModelsCacheIsPerKey models 缓存曾挂在 Upstream 单例上（先填后串号）：
// 先用 key A 拉取，再用无 key 与 key B 请求，都必须拿到各自该拿的列表，
// 而不是 A 缓存里的那一份。
func TestEndToEnd_ModelsCacheIsPerKey(t *testing.T) {
	f := newFakeCC(t)
	proxy := newProxy(t, f, nil)

	fetch := func(t *testing.T, key string) string {
		t.Helper()
		req, err := http.NewRequest(http.MethodGet, proxy.URL+"/v1/models", nil)
		if err != nil {
			t.Fatal(err)
		}
		if key != "" {
			req.Header.Set("x-api-key", key)
		}
		resp, err := proxy.Client().Do(req)
		if err != nil {
			t.Fatal(err)
		}
		body := readAll(t, resp)
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("status = %d, body: %s", resp.StatusCode, body)
		}
		data := mList(t, decodeJSON(t, body), "data")
		if len(data) == 0 {
			t.Fatalf("data is empty: %s", body)
		}
		return mStr(t, data[0].(map[string]any), "id")
	}

	// key A 填充缓存
	if got := fetch(t, "user_keya"); got != "provider/model-x" {
		t.Fatalf("key A list = %q, want provider/model-x", got)
	}
	// 无 key：恒为兜底列表，不得命中 A 的缓存
	if got := fetch(t, ""); got != "claude-sonnet-4-6" {
		t.Errorf("无 key 请求拿到 %q，应为兜底列表（未隔离的缓存会串成 key A 的列表）", got)
	}
	// key B：拿到自己的列表，不得命中 A 的缓存
	if got := fetch(t, "user_keyb"); got != "provider/model-b" {
		t.Errorf("key B 拿到 %q，应为 provider/model-b（未隔离的缓存会串成 key A 的列表）", got)
	}
	// 同一 key 仍走 TTL 缓存（行为不变）
	if got := fetch(t, "user_keya"); got != "provider/model-x" {
		t.Errorf("key A 复取 = %q", got)
	}
	var modelsCalls int
	f.mu.Lock()
	modelsCalls = f.modelsHits
	f.mu.Unlock()
	if modelsCalls != 2 {
		t.Errorf("upstream models calls = %d, want 2 (A/B 各一次；同 key 复取走缓存)", modelsCalls)
	}
}

// TestRouteAliases_E2E 验证无 /v1 前缀的别名端点与标准 /v1 端点同等正常工作（支持下游 Base URL 不带 /v1）
func TestRouteAliases_E2E(t *testing.T) {
	f := newFakeCC(t)
	proxy := newProxy(t, f, nil)
	auth := map[string]string{"Authorization": "Bearer user_testkey"}

	// 1. GET /models 别名
	req, err := http.NewRequest(http.MethodGet, proxy.URL+"/models", nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer user_testkey")
	resp, err := proxy.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET /models status = %d, want 200", resp.StatusCode)
	}

	// 2. POST /messages 别名
	respMessages := postJSONPath(t, proxy, "/messages", anthropicReq, auth)
	defer func() { _ = respMessages.Body.Close() }()
	if respMessages.StatusCode != http.StatusOK {
		t.Fatalf("POST /messages status = %d, want 200", respMessages.StatusCode)
	}

	// 3. POST /chat/completions 别名
	respChat := postJSONPath(t, proxy, "/chat/completions", chatRequestBody(false), auth)
	defer func() { _ = respChat.Body.Close() }()
	if respChat.StatusCode != http.StatusOK {
		t.Fatalf("POST /chat/completions status = %d, want 200", respChat.StatusCode)
	}

	// 4. POST /responses 别名
	respResponses := postJSONPath(t, proxy, "/responses", responsesBody(false, ""), auth)
	defer func() { _ = respResponses.Body.Close() }()
	if respResponses.StatusCode != http.StatusOK {
		t.Fatalf("POST /responses status = %d, want 200", respResponses.StatusCode)
	}
}

// TestEndToEnd_StreamErrorAndAbort_1962 验证 1.96.2 流内 error（string/object+statusCode/nil）与 abort 事件的端到端映射。
func TestEndToEnd_StreamErrorAndAbort_1962(t *testing.T) {
	cases := []struct {
		name       string
		script     []string
		wantStatus int
		wantType   string
		wantMsg    string
		wantRetry  string
	}{
		{
			name:       "string error payload",
			script:     []string{`{"type":"start"}`, `{"type":"error","error":"upstream rate hit"}`},
			wantStatus: http.StatusBadGateway,
			wantType:   "api_error",
			wantMsg:    "upstream rate hit",
		},
		{
			name:       "object error payload with statusCode 429",
			script:     []string{`{"type":"start"}`, `{"type":"error","error":{"message":"slow down","statusCode":429,"isRetryable":true}}`},
			wantStatus: http.StatusTooManyRequests,
			wantType:   "rate_limit_error",
			wantMsg:    "slow down",
			wantRetry:  "30",
		},
		{
			name:       "nil error payload does not panic",
			script:     []string{`{"type":"start"}`, `{"type":"error"}`},
			wantStatus: http.StatusBadGateway,
			wantType:   "api_error",
			wantMsg:    "Stream error",
		},
		{
			name:       "abort event before content",
			script:     []string{`{"type":"start"}`, `{"type":"abort"}`},
			wantStatus: http.StatusBadGateway,
			wantType:   "api_error",
			wantMsg:    "Request aborted",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := newFakeCC(t)
			f.mu.Lock()
			f.script = tc.script
			f.mu.Unlock()
			proxy := newProxy(t, f, nil)

			// 流式（首帧前出错 → JSON 回退）
			resp := postMessages(t, proxy, anthropicReq, map[string]string{"x-api-key": "user_test123"})
			body := readAll(t, resp)
			if resp.StatusCode != tc.wantStatus {
				t.Fatalf("stream status = %d, want %d\nbody: %s", resp.StatusCode, tc.wantStatus, body)
			}
			if tc.wantRetry != "" && resp.Header.Get("Retry-After") != tc.wantRetry {
				t.Errorf("Retry-After = %q, want %q", resp.Header.Get("Retry-After"), tc.wantRetry)
			}
			assertAnthropicError(t, decodeJSON(t, body), tc.wantType, tc.wantMsg)

			// 非流式（同状态码与错误形状）
			nonStreamReq := strings.Replace(anthropicReq, `"stream": true`, `"stream": false`, 1)
			resp2 := postMessages(t, proxy, nonStreamReq, map[string]string{"x-api-key": "user_test123"})
			body2 := readAll(t, resp2)
			if resp2.StatusCode != tc.wantStatus {
				t.Fatalf("non-stream status = %d, want %d\nbody: %s", resp2.StatusCode, tc.wantStatus, body2)
			}
			assertAnthropicError(t, decodeJSON(t, body2), tc.wantType, tc.wantMsg)
		})
	}
}

// ---------- Issue #3：按会话隔离的超时放大、300s 封顶、TTL 过期与防溢出 ----------

func TestSessionTimeouts_Unit(t *testing.T) {
	now := time.Date(2026, 12, 24, 10, 0, 0, 0, time.UTC)
	s := &Server{
		sessionTimeouts: make(map[string]*timeoutState),
		now:             func() time.Time { return now },
	}

	// 1. 初始倍率 1×
	eff, mult := s.sessionTimeout("sess-a", 20*time.Second)
	if eff != 20*time.Second || mult != 1 {
		t.Fatalf("initial = (%v, %d), want (20s, 1)", eff, mult)
	}

	// 2. 连续超时倍率 ×2 递增：1 -> 2 -> 4 -> 8 -> 16，封顶 300s
	wantEff := []time.Duration{40 * time.Second, 80 * time.Second, 160 * time.Second, 300 * time.Second, 300 * time.Second}
	wantMult := []int{2, 4, 8, 16, 32}
	for i := range wantEff {
		hint := s.recordTimeout("sess-a")
		if i+1 < timeoutReduceContextThreshold {
			if strings.Contains(hint, "reducing context") {
				t.Errorf("timeout #%d hint = %q, should not suggest reducing context yet", i+1, hint)
			}
		} else {
			if !strings.Contains(hint, "reducing context") {
				t.Errorf("timeout #%d hint = %q, want reducing context hint", i+1, hint)
			}
		}
		eff, mult = s.sessionTimeout("sess-a", 20*time.Second)
		if eff != wantEff[i] || mult != wantMult[i] {
			t.Errorf("after timeout #%d: got (%v, %d), want (%v, %d)", i+1, eff, mult, wantEff[i], wantMult[i])
		}
	}

	// 3. 会话隔离：sess-b 不受 sess-a 连续超时影响
	effB, multB := s.sessionTimeout("sess-b", 20*time.Second)
	if effB != 20*time.Second || multB != 1 {
		t.Errorf("sess-b = (%v, %d), want (20s, 1)", effB, multB)
	}
	if hintB := s.recordTimeout("sess-b"); strings.Contains(hintB, "reducing context") {
		t.Errorf("sess-b first timeout hint = %q, must be isolated from sess-a", hintB)
	}

	// 4. 用户显式配置高于 300s 时不得缩水
	if effBig, _ := s.sessionTimeout("sess-fresh", 420*time.Second); effBig != 420*time.Second {
		t.Errorf("explicit base 420s shrunk to %v", effBig)
	}
	if effBigEsc, _ := s.sessionTimeout("sess-a", 420*time.Second); effBigEsc != 420*time.Second {
		t.Errorf("explicit base 420s with escalation = %v, want 420s cap", effBigEsc)
	}

	// 5. 极端连续超时不发生整型溢出
	for range 100 {
		s.recordTimeout("sess-overflow")
	}
	effOv, multOv := s.sessionTimeout("sess-overflow", 20*time.Second)
	if effOv != 300*time.Second || multOv <= 0 || multOv > timeoutMaxMult {
		t.Errorf("overflow check = (%v, %d), want (300s, <=%d)", effOv, multOv, timeoutMaxMult)
	}

	// 6. resetTimeouts 只清理目标会话
	s.resetTimeouts("sess-a")
	if eff, mult := s.sessionTimeout("sess-a", 20*time.Second); eff != 20*time.Second || mult != 1 {
		t.Errorf("after reset sess-a = (%v, %d), want (20s, 1)", eff, mult)
	}
	if _, multB := s.sessionTimeout("sess-b", 20*time.Second); multB != 2 {
		t.Errorf("sess-b mult = %d after resetting sess-a, want 2", multB)
	}

	// 7. TTL 懒过期（> 30m）与 CleanupSessions 清理
	s.recordTimeout("sess-stale")
	now = now.Add(20 * time.Minute)
	s.recordTimeout("sess-active") // 更新时间在 20m，后续 +15m 后仅过 15m（未过期）
	now = now.Add(15 * time.Minute)

	// sess-stale 已过 35m > 30m：sessionTimeout 懒过期回落为 1×
	if effS, multS := s.sessionTimeout("sess-stale", 20*time.Second); effS != 20*time.Second || multS != 1 {
		t.Errorf("stale sessionTimeout = (%v, %d), want (20s, 1)", effS, multS)
	}
	// sess-b 已过 35m：CleanupSessions 应清理它，同时保留 sess-active
	s.CleanupSessions()
	s.tmu.Lock()
	_, hasB := s.sessionTimeouts["sess-b"]
	_, hasActive := s.sessionTimeouts["sess-active"]
	s.tmu.Unlock()
	if hasB {
		t.Error("CleanupSessions should purge expired sess-b")
	}
	if !hasActive {
		t.Error("CleanupSessions must retain non-expired sess-active")
	}
}

// ---------- Issue #2：Usage 结构化日志观测 ----------

func TestSessionPrefix(t *testing.T) {
	cases := []struct{ in, want string }{
		{"", ""},
		{"short", "short"},
		{"12345678", "12345678"},
		{"12345678-90ab-cdef", "12345678"},
		{"你好世界测试日志多出来的字", "你好世界测试日志"},
	}
	for _, tc := range cases {
		if got := sessionPrefix(tc.in); got != tc.want {
			t.Errorf("sessionPrefix(%q) = %q, want %q", tc.in, got, tc.want)
		}
	}
}

func TestUsageLog_EmittedOnCleanCompletion(t *testing.T) {
	f := newFakeCC(t)
	f.mu.Lock()
	f.script = []string{
		`{"type":"start"}`,
		`{"type":"text-delta","text":"Hello!"}`,
		`{"type":"cache-write-tokens","cacheWriteTokens":15}`,
		`{"type":"finish","finishReason":"stop","totalUsage":{"inputTokens":100,"outputTokens":42,"cachedInputTokens":10}}`,
	}
	f.mu.Unlock()
	proxy := newProxy(t, f, nil)

	checkUsage := func(t *testing.T, logs *logCaptureHandler, wantSess string) {
		t.Helper()
		recs := logs.findByMsg("usage")
		if len(recs) != 1 {
			t.Fatalf("usage log count = %d, want 1", len(recs))
		}
		if recs[0].Level != slog.LevelInfo {
			t.Errorf("usage log level = %v, want INFO", recs[0].Level)
		}
		a := recs[0].Attrs
		if a["model"] != "claude-sonnet-4-6" {
			t.Errorf("model = %v, want claude-sonnet-4-6", a["model"])
		}
		if a["session"] != wantSess {
			t.Errorf("session = %v, want %q", a["session"], wantSess)
		}
		if a["in"] != int64(90) || a["cr"] != int64(10) || a["cc"] != int64(15) || a["out"] != int64(42) {
			t.Errorf("tokens = (in=%v, cr=%v, cc=%v, out=%v), want (90, 10, 15, 42)",
				a["in"], a["cr"], a["cc"], a["out"])
		}
		if d, ok := a["duration"].(time.Duration); !ok || d < 0 {
			t.Errorf("duration = %T(%v), want non-negative time.Duration", a["duration"], a["duration"])
		}
	}

	t.Run("streaming clean completion logs usage", func(t *testing.T) {
		logs := captureSlog(t)
		resp := postMessages(t, proxy, anthropicReq, map[string]string{
			"x-api-key":    "user_test123",
			"X-Session-Id": "sess-stream-abcdef",
		})
		_ = readAll(t, resp)
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("status = %d, want 200", resp.StatusCode)
		}
		checkUsage(t, logs, "sess-str")
	})

	t.Run("non-streaming clean completion logs usage", func(t *testing.T) {
		logs := captureSlog(t)
		req := strings.Replace(anthropicReq, `"stream": true`, `"stream": false`, 1)
		resp := postMessages(t, proxy, req, map[string]string{
			"x-api-key":    "user_test123",
			"X-Session-Id": "sess-buf-abcdef",
		})
		_ = readAll(t, resp)
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("status = %d, want 200", resp.StatusCode)
		}
		checkUsage(t, logs, "sess-buf")
	})
}

func TestUsageLog_NotEmittedOnErrorsOrCancel(t *testing.T) {
	t.Run("upstream stream error", func(t *testing.T) {
		logs := captureSlog(t)
		f := newFakeCC(t)
		f.mu.Lock()
		f.script = []string{`{"type":"start"}`, `{"type":"error","error":"boom"}`}
		f.mu.Unlock()
		proxy := newProxy(t, f, nil)

		resp := postMessages(t, proxy, anthropicReq, map[string]string{"x-api-key": "user_test123"})
		_ = readAll(t, resp)
		if n := len(logs.findByMsg("usage")); n != 0 {
			t.Errorf("usage logs on upstream error = %d, want 0", n)
		}
	})

	t.Run("zero output tokens", func(t *testing.T) {
		logs := captureSlog(t)
		f := newFakeCC(t)
		f.mu.Lock()
		f.script = []string{
			`{"type":"start"}`,
			`{"type":"finish","finishReason":"stop","totalUsage":{"inputTokens":50,"outputTokens":0}}`,
		}
		f.mu.Unlock()
		proxy := newProxy(t, f, nil)

		resp := postMessages(t, proxy, anthropicReq, map[string]string{"x-api-key": "user_test123"})
		_ = readAll(t, resp)
		if n := len(logs.findByMsg("usage")); n != 0 {
			t.Errorf("usage logs on zero output = %d, want 0", n)
		}
	})

	t.Run("idle timeout", func(t *testing.T) {
		logs := captureSlog(t)
		f := newFakeCC(t)
		proxy := stallingProxy(t, f, []string{
			`{"type":"start"}`,
			`{"type":"text-delta","text":"half"}`,
		}, func(c *config.Config) {
			c.IdleFirstByte, c.IdleStream, c.IdleBuffer = 50*time.Millisecond, 80*time.Millisecond, 80*time.Millisecond
		})

		resp := postMessages(t, proxy, anthropicReq, map[string]string{"x-api-key": "user_test123"})
		_ = readAll(t, resp)
		if n := len(logs.findByMsg("usage")); n != 0 {
			t.Errorf("usage logs on stream timeout = %d, want 0", n)
		}

		nonStream := strings.Replace(anthropicReq, `"stream": true`, `"stream": false`, 1)
		resp2 := postMessages(t, proxy, nonStream, map[string]string{"x-api-key": "user_test123"})
		_ = readAll(t, resp2)
		if n := len(logs.findByMsg("usage")); n != 0 {
			t.Errorf("usage logs on buffer timeout = %d, want 0", n)
		}
	})

	t.Run("client canceled mid-stream", func(t *testing.T) {
		logs := captureSlog(t)
		f := newFakeCC(t)
		sentFirst := make(chan struct{})
		releaseUpstream := make(chan struct{})
		proxy := newChatProxy(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path != "/v1/generate" {
				f.serve(w, r)
				return
			}
			_, _ = io.Copy(io.Discard, r.Body)
			w.Header().Set("Content-Type", "application/x-ndjson")
			fl, _ := w.(http.Flusher)
			_, _ = w.Write([]byte("{\"type\":\"start\"}\n{\"type\":\"text-delta\",\"text\":\"hi\"}\n"))
			if fl != nil {
				fl.Flush()
			}
			select {
			case <-sentFirst:
			default:
				close(sentFirst)
			}
			select {
			case <-r.Context().Done():
			case <-releaseUpstream:
			case <-time.After(5 * time.Second):
			}
		}), nil)
		defer close(releaseUpstream)

		ctx, cancel := context.WithCancel(context.Background())
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, proxy.URL+"/v1/messages", strings.NewReader(anthropicReq))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("x-api-key", "user_test123")
		resp, err := proxy.Client().Do(req)
		if err != nil {
			t.Fatal(err)
		}
		<-sentFirst
		buf := make([]byte, 64)
		_, _ = resp.Body.Read(buf)
		cancel()
		_ = resp.Body.Close()

		// 等服务端记录完 client disconnected mid-stream
		deadline := time.Now().Add(2 * time.Second)
		for time.Now().Before(deadline) {
			if len(logs.findByMsg("client disconnected mid-stream")) > 0 {
				break
			}
			time.Sleep(10 * time.Millisecond)
		}
		if n := len(logs.findByMsg("usage")); n != 0 {
			t.Errorf("usage logs on client cancel = %d, want 0", n)
		}
	})
}
