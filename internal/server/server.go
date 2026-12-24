// Package server 实现 HTTP 入口：路由、中间件（CORS/日志/panic 恢复）、
// /v1/messages 主 handler、/v1/models 与 /health。
package server

import (
	"fmt"
	"log/slog"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/B1anYu/cmdc2api/internal/config"
	"github.com/B1anYu/cmdc2api/internal/errs"
	"github.com/B1anYu/cmdc2api/internal/masq"
)

const (
	// timeoutMaxCap 单会话阶梯放大后的空闲超时封顶值（用户显式配置高于该值时不缩水）。
	timeoutMaxCap = 300 * time.Second
	// timeoutTTL 单会话超时放大状态的懒过期时长。
	timeoutTTL = 30 * time.Minute
	// timeoutReduceContextThreshold 连续超时达到该阈值后，返回包含缩减上下文提示的错误消息（通常为会话上下文过长引发）。
	timeoutReduceContextThreshold = 3
	// timeoutMaxMult 单会话放大倍率上限，防止连续超时导致整型溢出。
	timeoutMaxMult = 1 << 10
)

const validEndpointsHint = "POST /v1/messages, POST /v1/chat/completions, POST /v1/responses, GET /v1/models, GET /health"

type timeoutState struct {
	mult       int
	consec     int
	lastFailAt time.Time
}

type Server struct {
	cfg      config.Config
	upstream *masq.Upstream
	sessions *masq.SessionStore

	tmu             sync.Mutex
	sessionTimeouts map[string]*timeoutState // 按 session 隔离的连续超时计数与倍率放大状态
	now             func() time.Time         // 可注入时钟（测试 TTL 过期用），nil 时用 time.Now
}

func New(cfg config.Config, state *masq.StateStore, ver *masq.CCVersion) *Server {
	// 兜底非正超时配置：调用方（如旧测试）仅配置 IdleStream 而未显式填 IdleFirstByte 时，
	// 继承 IdleStream 避免 0 时长导致瞬时超时。
	if cfg.IdleFirstByte <= 0 {
		if cfg.IdleStream > 0 {
			cfg.IdleFirstByte = cfg.IdleStream
		} else {
			cfg.IdleFirstByte = 20 * time.Second
		}
	}
	if cfg.IdleStream <= 0 {
		cfg.IdleStream = 60 * time.Second
	}
	if cfg.IdleBuffer <= 0 {
		cfg.IdleBuffer = 90 * time.Second
	}
	return &Server{
		cfg:             cfg,
		upstream:        masq.NewUpstream(cfg.APIBase, cfg.ZDR, cfg.ModelRefresh, state, ver),
		sessions:        masq.NewSessionStore(cfg.SessionStrategy),
		sessionTimeouts: make(map[string]*timeoutState),
	}
}

func (s *Server) CleanupSessions() {
	if s.sessions != nil {
		s.sessions.Cleanup()
	}
	s.cleanupTimeouts()
}

func (s *Server) nowTime() time.Time {
	if s.now != nil {
		return s.now()
	}
	return time.Now()
}

func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	// 标准 /v1/* 路径
	mux.HandleFunc("POST /v1/messages", s.handleMessages)
	mux.HandleFunc("POST /v1/chat/completions", s.handleChatCompletions)
	mux.HandleFunc("POST /v1/responses", s.handleResponses)
	mux.HandleFunc("GET /v1/models", s.handleModels)

	// 别名兼容（支持客户端 Base URL 不带 /v1 前缀）
	mux.HandleFunc("POST /messages", s.handleMessages)
	mux.HandleFunc("POST /chat/completions", s.handleChatCompletions)
	mux.HandleFunc("POST /responses", s.handleResponses)
	mux.HandleFunc("GET /models", s.handleModels)

	mux.HandleFunc("GET /health", handleHealth)
	mux.HandleFunc("GET /{$}", handleHealth)
	mux.HandleFunc("/", handleFallback)
	return s.middleware(mux)
}

// handleFallback 兜底路由：为方法错误（405 + Allow）、重复 /v1/v1/ 前缀（404 专项提示）
// 与未知路径（404 附合法端点与 Base URL 指引）提供自诊断错误响应，并按路径保留 Anthropic/OpenAI 错误体形状。
func handleFallback(w http.ResponseWriter, r *http.Request) {
	path := r.URL.Path
	// 1. 已知端点但 HTTP 方法不匹配 → 405 Method Not Allowed + Allow 头
	switch path {
	case "/v1/messages", "/messages",
		"/v1/chat/completions", "/chat/completions",
		"/v1/responses", "/responses":
		w.Header().Set("Allow", "POST")
		writePathError(w, r, http.StatusMethodNotAllowed, "invalid_request_error",
			fmt.Sprintf("Method %s is not allowed for %s. Use POST instead.", r.Method, path))
		return
	case "/v1/models", "/models", "/health", "/":
		w.Header().Set("Allow", "GET")
		writePathError(w, r, http.StatusMethodNotAllowed, "invalid_request_error",
			fmt.Sprintf("Method %s is not allowed for %s. Use GET instead.", r.Method, path))
		return
	}

	// 2. 重复 /v1/v1/ 前缀（绝不静默重写，明确提示去掉 Base URL 中的 /v1）
	if strings.HasPrefix(path, "/v1/v1/") || path == "/v1/v1" {
		writePathError(w, r, http.StatusNotFound, "not_found_error",
			fmt.Sprintf("Duplicate /v1 prefix in %q: do not include /v1 in your base URL (e.g. set ANTHROPIC_BASE_URL=http://<host>:<port>). Valid endpoints: %s", path, validEndpointsHint))
		return
	}

	// 3. 一般 404（含 GET /v1、拼写错误路径等）：列出合法端点与 Base URL 指引
	writePathError(w, r, http.StatusNotFound, "not_found_error",
		fmt.Sprintf("Endpoint %s %s not found. Valid endpoints: %s. Base URL note: no /v1 suffix for Claude Code.", r.Method, path, validEndpointsHint))
}

func handleHealth(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "text/plain")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte("OK"))
}

// middleware：跨域支持（CORS 全开）、panic 恢复与结构化请求日志。
func (s *Server) middleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Access-Control-Allow-Origin", "*")
		w.Header().Set("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
		w.Header().Set("Access-Control-Allow-Headers", "*")
		if r.Method == http.MethodOptions {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		start := time.Now()
		sw := &statusWriter{ResponseWriter: w, status: http.StatusOK}
		defer func() {
			if rec := recover(); rec != nil {
				slog.Error("panic recovered", "path", r.URL.Path, "panic", rec)
				if !sw.wrote {
					writePathError(sw, r, http.StatusInternalServerError, "api_error", "internal server error")
				}
			}
			slog.Info("request",
				"method", r.Method, "path", r.URL.Path,
				"status", sw.status, "duration", time.Since(start).Round(time.Millisecond))
		}()
		next.ServeHTTP(sw, r)
	})
}

// statusWriter 捕获状态码并透传 Flush（SSE 必需）。
type statusWriter struct {
	http.ResponseWriter
	status int
	wrote  bool
}

func (s *statusWriter) WriteHeader(code int) {
	if !s.wrote {
		s.status = code
		s.wrote = true
	}
	s.ResponseWriter.WriteHeader(code)
}

func (s *statusWriter) Write(b []byte) (int, error) {
	s.wrote = true
	return s.ResponseWriter.Write(b)
}

func (s *statusWriter) Flush() {
	if f, ok := s.ResponseWriter.(http.Flusher); ok {
		f.Flush()
	}
}

// scaleTimeout 按给定倍率计算有效超时，封顶 timeoutMaxCap（若用户显式配置的 base 更高则保留 base，不缩水）。
func scaleTimeout(base time.Duration, mult int) time.Duration {
	if mult < 1 {
		mult = 1
	}
	capDur := timeoutMaxCap
	if base > capDur {
		capDur = base
	}
	if mult > 1 && base > capDur/time.Duration(mult) {
		return capDur
	}
	eff := base * time.Duration(mult)
	if eff > capDur {
		eff = capDur
	}
	return eff
}

// sessionTimeout 返回指定会话在基准阈值 base 下的有效空闲超时与当前倍率。
// 超过 timeoutTTL 未续期的状态会懒过期并恢复为 1×。
func (s *Server) sessionTimeout(session string, base time.Duration) (eff time.Duration, mult int) {
	now := s.nowTime()
	mult = 1
	s.tmu.Lock()
	if st, ok := s.sessionTimeouts[session]; ok {
		if now.Sub(st.lastFailAt) > timeoutTTL {
			delete(s.sessionTimeouts, session)
		} else if st.mult > 1 {
			mult = st.mult
		}
	}
	s.tmu.Unlock()
	return scaleTimeout(base, mult), mult
}

// recordTimeout 记录该会话的一次空闲超时：懒过期陈旧条目、累加连续超时次数并将下次倍率 ×2（上限 timeoutMaxMult 防溢出）。
// 仅当该会话自身连续超时达到 timeoutReduceContextThreshold 时返回缩减上下文提示（会话间隔离）。
func (s *Server) recordTimeout(session string) string {
	now := s.nowTime()
	s.tmu.Lock()
	defer s.tmu.Unlock()
	if s.sessionTimeouts == nil {
		s.sessionTimeouts = make(map[string]*timeoutState)
	}
	st, ok := s.sessionTimeouts[session]
	if !ok || now.Sub(st.lastFailAt) > timeoutTTL {
		st = &timeoutState{mult: 1}
		s.sessionTimeouts[session] = st
	}
	st.consec++
	if st.mult < timeoutMaxMult {
		st.mult *= 2
		if st.mult > timeoutMaxMult {
			st.mult = timeoutMaxMult
		}
	}
	st.lastFailAt = now
	if st.consec >= timeoutReduceContextThreshold {
		return "Response timeout - try reducing context length (summarize earlier messages)"
	}
	return "Response timeout - request timed out"
}

// resetTimeouts 在会话成功完成响应后清除其超时放大状态。
func (s *Server) resetTimeouts(session string) {
	s.tmu.Lock()
	defer s.tmu.Unlock()
	delete(s.sessionTimeouts, session)
}

func (s *Server) cleanupTimeouts() {
	now := s.nowTime()
	s.tmu.Lock()
	defer s.tmu.Unlock()
	for k, st := range s.sessionTimeouts {
		if now.Sub(st.lastFailAt) > timeoutTTL {
			delete(s.sessionTimeouts, k)
		}
	}
}

// writePathError 按请求路径选择错误出口形状，供中间件与兜底 404/405 这类拿不到 handler 上下文
// （或端点根本不存在）的出口使用：OpenAI 端点出 OpenAI 形状，其余（含 /v1/models）保持
// Anthropic 形状。「端点用什么协议，错误就用什么形状」在管线之外也必须成立，
// 否则客户端 SDK 会在这些路径上解析失败。
func writePathError(w http.ResponseWriter, r *http.Request, status int, errType, message string) {
	if isOpenAIErrorPath(r.URL.Path) {
		openaiErrors{}.Write(w, status, errType, message, 0)
		return
	}
	anthropicError(w, status, errType, message, 0)
}

// isOpenAIErrorPath 判断路径是否属于 OpenAI 形状端点。
// 剥离重复的 /v1/ 前缀后做前缀匹配：/v1/v1/chat/completions、/v1/v1/responses 以及带尾部子路径均按 OpenAI 协议出口。
func isOpenAIErrorPath(path string) bool {
	p := path
	for strings.HasPrefix(p, "/v1/") {
		p = strings.TrimPrefix(p, "/v1")
	}
	return strings.HasPrefix(p, "/responses") || strings.HasPrefix(p, "/chat/completions")
}

// anthropicError 统一错误出口：Anthropic 形状 + Retry-After 头。
func anthropicError(w http.ResponseWriter, status int, errType, message string, retryAfter int) {
	body := map[string]any{
		"type":  "error",
		"error": map[string]string{"type": errType, "message": message},
	}
	if retryAfter > 0 {
		body["retry_after"] = retryAfter
	}
	w.Header().Set("Content-Type", "application/json")
	if retryAfter > 0 {
		w.Header().Set("Retry-After", itoa(retryAfter))
	}
	w.WriteHeader(status)
	_ = writeJSON(w, body)
}

// mapHTTPError 上游 HTTP 错误响应 → 出站协议错误（形状由 ew 决定）。
func mapHTTPError(w http.ResponseWriter, ew ErrorWriter, ccStatus int, body []byte) {
	status, typ, msg, retry := errs.Map(ccStatus, body)
	ew.Write(w, status, typ, msg, retry)
}
