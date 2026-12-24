# 会话亲和、Usage 计费与 Prompt Cache

## 一、会话亲和优先级

位于 `internal/masq/session.go:ResolveSession`、`internal/translate/request.go:PrefixCacheKey`：

1. 显式 Session Header：`x-session-id` / `x-claude-code-session-id` / `CommandCode-Session-Id` / `session_id`（≥ 8 字符直用；合法 UUID 才写 `threadId`）。
2. `prompt_cache_key`（Chat/Responses，≥ 8 字符，`prefix` 策略生效）：`sha256("prompt_cache_key:" + k)` 转 RFC 4122 v4 UUID（`uuidShape`），防客户端串直出到 `WorkingDirForSession` 与上游头。
3. 前缀哈希（`CC_SESSION_STRATEGY=prefix`，默认）：`sha256(system + tools + 首条 user 文本前 4096B)` 转 UUID。`parseSystem` 静默剥离 `x-anthropic-billing-header:`（数组/字符串均支持，保留 `hadCC`），防逐轮 `cch` 击穿前缀与缓存。
4. Per-Key 轮换（`CC_SESSION_STRATEGY=key`）：按 key 隔离，12h + 0–1h 抖动生成新 UUID。

## 二、Usage 计费与日志

cmdc 多步累加使 `inputTokens` 重复计入缓存命中（`cachedInputTokens / inputTokens` 常近 50%），`inputTokenDetails.noCacheTokens` 为去重后的非缓存输入。

- 内部公式（`stream.go:DeltaUsage`）：
  ```text
  input_tokens = (noCacheTokens != nil && noCacheTokens >= 0) ? noCacheTokens : max(0, inputTokens - cachedInputTokens)
  ```
  `cached` 取 `cachedInputTokens`（为 0 回退 `cacheReadTokens`）；无 usage 时输出用 `outEstimate` 兜底，`input`/`cached` 归 0。
- 反虚假计费（`cmdc.go:CcUsage.Normalize`、`pipeline.go`）：`outputTokens == 0` 清零 input/cache（缓存写入兜底亦需 `OutputTokens() > 0`），出站返 429 `rate_limit_error`（已开流发流内 error）。
- OpenAI 回填（`types/responses.go:ResponsesUsageFromDelta`，Responses/Chat 共用）：
  ```text
  input_tokens / prompt_tokens = noCache + cache_read (+ cache_creation 若 > 0)
  cached_tokens                = cache_read
  total_tokens                 = input_tokens + output_tokens
  ```
- `usage` 日志（`pipeline.go:logUsage`）：仅干净完成（`!HasUpstreamError() && OutputTokens() > 0`）打 INFO `usage`（`model`/`session` ≤8 rune/`in`/`cr`/`cc`/`out`/`duration`）；取消、超时、错误或零输出不打。

## 三、Prompt Cache 断点

位于 `internal/translate/request.go:synthesizeCacheMarker`：

### 1. 表现与合成位置

- 多步求和下 `cachedInputTokens / inputTokens ≈ 50%` 属正常命中，缓存观测以 `usage` 日志的 `in`/`cr` 为准。
- 从信封末尾向前回扫最后一个 `text` part 附 `{type: "ephemeral"}`（不可仅扫 `user`，Agent 链尾部常为 `role: "tool"`）。

### 2. 策略与日志

- `CC_CACHE_MARKERS=respect`（默认）透传客户端 part 级标记（含 `ttl`），缺失且需合成时落末尾；`replace` 剥除全部入站标记并强制末尾合成（诊断用）。
- Chat/Responses 无 `cache_control`，入站置 `SynthesizeTailCacheMarker = true`；Anthropic 不置，仅 `system`/`tools` 带标记时折算合成。
- 日志：透传与 Chat/Responses 自动合成打 `info:`；`system`/`tools` 折算合成或信封无 `text` part 打 WARN。

### 3. 待验证的上游问题

- 断点位置（信封末尾 vs 首条 user 末尾 `text`）未做上游 A/B 实测，勿单方面修改。
- `respect` 下 Anthropic 完全无标记时是否合成末尾断点尚未裁决，维持仅 `sysCC || toolsCC` 合成。
- 多断点上限未验证，新增前须补钳制；`tools[].cache_control` 不入信封，`ttl` 不生效。
