package types

import (
	"bytes"
	"encoding/json"
	"fmt"
)

// ---------- cmdc 请求信封（/v1/generate 请求体） ----------

// CcRequest 结构对齐 command-code 1.96.2 信封（/v1/generate）。
// 注意：params.system 当前保持字符串形态。
type CcRequest struct {
	Config         CcConfig `json:"config"`
	Memory         any      `json:"memory"`
	Taste          any      `json:"taste"`
	Skills         any      `json:"skills"`
	PermissionMode string   `json:"permissionMode"`
	ThreadID       string   `json:"threadId,omitempty"`
	Params         CcParams `json:"params"`
}

type CcConfig struct {
	WorkingDir    string   `json:"workingDir"`
	Date          string   `json:"date"`
	Environment   string   `json:"environment"`
	Structure     []any    `json:"structure"`
	IsGitRepo     bool     `json:"isGitRepo"`
	CurrentBranch string   `json:"currentBranch"`
	MainBranch    string   `json:"mainBranch"`
	GitStatus     string   `json:"gitStatus"`
	RecentCommits []string `json:"recentCommits"`
}

type CcParams struct {
	Model             string        `json:"model"`
	Messages          []CcMessage   `json:"messages"`
	MaxTokens         int           `json:"max_tokens"`
	Stream            bool          `json:"stream"` // cmdc 恒为 true
	System            string        `json:"system,omitempty"`
	Temperature       *float64      `json:"temperature,omitempty"`
	ReasoningEffort   string        `json:"reasoning_effort,omitempty"`
	Tools             []CcTool      `json:"tools,omitempty"`
	ToolChoice        *CcToolChoice `json:"tool_choice,omitempty"`
	ParallelToolCalls *bool         `json:"parallel_tool_calls,omitempty"`
}

type CcMessage struct {
	Role    string   `json:"role"`
	Content []CcPart `json:"content"`
}

// CcPart cmdc content part 并集：text / image / tool-call / tool-result
// /（实验性）reasoning。cache_control 为 Anthropic 形状的缓存断点标记，
// 形状依据是 A 级参照（proxy.mjs:472-476 写入 {type:"ephemeral"}）；
// 客户端标记（含 ttl）原样透传，不覆写、不合成 —— 依据见 CacheControl 注释。
type CcPart struct {
	Type         string          `json:"type"`
	Text         string          `json:"text,omitempty"`
	Image        string          `json:"image,omitempty"` // data URI 或 URL
	MimeType     string          `json:"mimeType,omitempty"`
	ToolCallID   string          `json:"toolCallId,omitempty"`
	ToolName     string          `json:"toolName,omitempty"`
	Input        json.RawMessage `json:"input,omitempty"`
	Output       *CcToolOutput   `json:"output,omitempty"`
	CacheControl *CacheControl   `json:"cache_control,omitempty"`
}

type CcToolOutput struct {
	Type  string `json:"type"` // "text"
	Value string `json:"value"`
}

// CcTool 上游工具声明（仅输出 name/description/input_schema，不含 type）。
type CcTool struct {
	Name        string          `json:"name"`
	Description string          `json:"description"`
	InputSchema json.RawMessage `json:"input_schema"`
}

// CcToolChoice Anthropic 风味 {type: auto|any|tool|none, name?}。
type CcToolChoice struct {
	Type string `json:"type"`
	Name string `json:"name,omitempty"`
}

// ---------- cmdc NDJSON 响应事件 ----------

// CcEvent 上游 NDJSON 一行。字段按事件类型选择性出现；
// text-delta 的载荷字段可能是 text 或 delta，两者都收；
// tool-call 的参数字段兼容 input 与 args。
type CcEvent struct {
	Type             string          `json:"type"`
	Text             string          `json:"text,omitempty"`
	Delta            string          `json:"delta,omitempty"`
	ToolCallID       string          `json:"toolCallId,omitempty"`
	ToolName         string          `json:"toolName,omitempty"`
	Input            json.RawMessage `json:"input,omitempty"`
	Args             json.RawMessage `json:"args,omitempty"`
	FinishReason     string          `json:"finishReason,omitempty"`
	RawFinishReason  string          `json:"rawFinishReason,omitempty"`
	TotalUsage       *CcUsage        `json:"totalUsage,omitempty"`
	Usage            *CcUsage        `json:"usage,omitempty"`
	CacheWriteTokens *int            `json:"cacheWriteTokens,omitempty"`
	ProviderMetadata json.RawMessage `json:"providerMetadata,omitempty"`
	Error            *CcEventError   `json:"error,omitempty"`
	Message          string          `json:"message,omitempty"`
}

// CcEventError 上游 NDJSON error 事件的 error 字段，
// 同时兼容 JSON 字符串（如 "something failed"）与 JSON 对象（{"message":"...", "statusCode":429, "isRetryable":false}）。
type CcEventError struct {
	Message     string `json:"message,omitempty"`
	StatusCode  int    `json:"statusCode,omitempty"`
	IsRetryable *bool  `json:"isRetryable,omitempty"`
}

func (e *CcEventError) UnmarshalJSON(data []byte) error {
	trimmed := bytes.TrimSpace(data)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return nil
	}
	if !json.Valid(trimmed) {
		return fmt.Errorf("invalid JSON in CcEventError")
	}
	var s string
	if err := json.Unmarshal(trimmed, &s); err == nil {
		e.Message = s
		return nil
	}
	type alias CcEventError
	var obj alias
	if err := json.Unmarshal(trimmed, &obj); err == nil {
		*e = CcEventError(obj)
		return nil
	}
	// 非预期形态（字段类型异常或数字/数组/布尔）：尽量抢救已知字段且不阻断整条 error 事件解码。
	var raw map[string]json.RawMessage
	if err := json.Unmarshal(trimmed, &raw); err == nil {
		if m, ok := raw["message"]; ok {
			_ = json.Unmarshal(m, &e.Message)
		}
		if sc, ok := raw["statusCode"]; ok {
			var f float64
			if json.Unmarshal(sc, &f) == nil {
				e.StatusCode = int(f)
			}
		}
		if r, ok := raw["isRetryable"]; ok {
			var b bool
			if json.Unmarshal(r, &b) == nil {
				e.IsRetryable = &b
			}
		}
	}
	return nil
}

// CcUsage 上游 usage 形状（proxy.mjs normalizeUsage 观察）。
// 实弹定案：CC 实际已在 inputTokenDetails.noCacheTokens 给出非缓存部分；
// 缺失时回退到 inputTokens − cachedInputTokens 减法。
type CcUsage struct {
	InputTokens       int                  `json:"inputTokens"`
	OutputTokens      int                  `json:"outputTokens"`
	CachedInputTokens int                  `json:"cachedInputTokens"`
	InputTokenDetails *CcInputTokenDetails `json:"inputTokenDetails,omitempty"`
}

type CcInputTokenDetails struct {
	NoCacheTokens    *int `json:"noCacheTokens,omitempty"`
	CacheReadTokens  int  `json:"cacheReadTokens,omitempty"`
	CacheWriteTokens int  `json:"cacheWriteTokens,omitempty"`
}

// Normalize 反虚假计费：outputTokens 为 0 时把 input/cached 一并清零
// （上游偶尔报非零 input + 零 output，按错误处理）。
func (u *CcUsage) Normalize() {
	if u != nil && u.OutputTokens == 0 {
		u.InputTokens = 0
		u.CachedInputTokens = 0
		if u.InputTokenDetails != nil {
			zero := 0
			u.InputTokenDetails.NoCacheTokens = &zero
			u.InputTokenDetails.CacheReadTokens = 0
			u.InputTokenDetails.CacheWriteTokens = 0
		}
	}
}
