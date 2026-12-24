# 多协议入站与出站转换规范

## 一、鉴权提取

- `getAPIKey`（`internal/server/body.go`）依次取 `Authorization: Bearer <key>`、`x-api-key`（均 `TrimSpace`），原样透传上游，不做 `user_` 前缀过滤（未知格式交上游报错）。
- 双头皆空由共用的 `writeMissingAPIKey` + `missingAPIKeyMessage` 返本地 401（提示 `user_` 前缀）。明文 key 不入日志、不落盘。

## 二、星形拓扑与分层

- 内部规范格式为 `types.Request`（Anthropic Messages），直转 cmdc 信封，不引入 OpenAI Chat 中间层。
- 入站：`/v1/messages` 直进 `Server.runPipeline`（`pipeline.go`）；`/v1/responses`（`ResponsesToRequestBody`，`respin.go`）与 `/v1/chat/completions`（`ChatToRequestBody`，`chatin.go`）在 `BuildCcRequest` 前归一化为 `types.Request`。
- 出站：在 `types.StreamEvent` 后经 `EventEncoder`/`EventAggregator`/`ErrorWriter` 分叉，流式与非流式共用同一状态机。
- `StreamTranslator` 与 `internal/masq` 对入站协议零感知；上游规则归 `internal/masq` 与 `BuildCcRequest`。

## 三、Responses / Chat 出站约束与生命周期

- 手工构造 wire（`internal/types/responses.go`）：禁用 `omitempty`，保证 `output_index`/`content_index`/`summary_index` 的 `0`、`function_call.arguments` 键存在、`content`/`summary`/`output`/`tools` 恒数组；`reasoning` item 省略 `id`/`status`/`content`（防 OpenAI 未签发 id 报错与 C# SDK `null` 崩溃）。
- 序号与终态：`sequence_number` 从 `0` 递增；终态（`completed`/`incomplete`/`failed`）必带完整 `output` 与 `usage`。Responses **无** `data: [DONE]`；Chat **必以** finish chunk → usage chunk → `data: [DONE]` 收尾（`chatout.go`）。流内 error 在 `responsesOut.fail` 转 `response.failed`；`Finish()` 幂等。
- 终态闭合（`respout.go:closeOpen`）：任何已开 item（含 `message`/`reasoning`）在正常、流内 error、超时/断连三条终结路径均须先 part done 再 `output_item.done`。
- 交错与索引：text/thinking 交错切换前必须先 `closeOpen` 关旧 item，否则终态丢正文；`content_index` 仅在 `closeTextPart` 递增，防后 part 覆盖前 part。
- `output_item.added` 名字约定：`function_call` 靠 `name` 路由，名字晚到须延迟宣告并重放已缓冲参数。
- Codex 工具族与无状态：`custom`/`tool_search`/`namespace`/`additional_tools` 降级为普通 function 并产出 `ResponsesToolMapping`（`responses_mapping.go`），`respout.go` 按 `fc_`/`ctc_`/`tsc_` 前缀还原；`tool_search_call.arguments` 经 `responsesToolSearchArguments` 恒为对象（`null`/空/非法→`{}`）；工具参数按 10 rune 分片（`responsesArgChunkSize`/`chatArgChunkSize`）；`previous_response_id` 固定 400（`store: false`）。
- 延迟 200（`sseWriter`，`body.go`）：`message_start` 级事件先缓冲，待 `ContentStarted()` 为真再写 200/SSE 头，首内容前错误回退 JSON。
- 配对修复（`RepairToolPairing`，`pairing.go`）：Chat/Responses 共用 `mergeSameRole → pairToolCalls → mergeSameRole`，保证 `tool_result` 紧邻前条 `tool_use`、调用必被应答、角色严格交替；悬空调用与孤儿结果丢弃留痕。
- 上游 part 线名：cmdc 为 `tool-call`/`tool-result`（`toolCallId`/`toolName`，`role: "tool"`），非 `tool_use`/`tool_result`。

## 四、Thinking 回传、签名与档位

- 历史回传（`request.go:convertAssistant`）：默认 `{type: "reasoning", text}` 回传（`CC_ASSISTANT_REASONING=0` 禁用），块序 `[reasoning, text, tool-call]`；缺失会在思考模式下触发上游 502。
- 签名（`stream.go:FakeThinkingSignature`）：确定性 `0x12` + 长度 + `sha256(text)` base64，经 `signature_delta` 与 Responses `encrypted_content` 下发，发上游前过滤；出站仅丢空且无签名的 thinking 块。
- 档位（`chatin.go:chatReasoningEffort`、`request.go:thinkingEffort`）：`low`/`medium`/`high`/`max`/`xhigh` **原样透传**（禁收窄为 `high`）；`minimal → low`（未验证）；`""`/`none`/`disabled` 不发。Anthropic `budget_tokens` 按 `≥10000→high`、`≥5000→medium`、`>0→low`（C 级未实测）；`adaptive` 缺 `effort` 取 `medium`。

## 五、丢弃、降级、回显与留痕

### 1. 安全丢弃清单

- Anthropic：`stop_sequences`、`top_k`、`metadata.user_id`、`tool_result.is_error`。
- Responses（`types.ResponsesIgnoredFields` + 结构体）：`include`、`truncation`、`background`、`service_tier`、`safety_identifier`、`user`、`metadata`、`text`、`top_logprobs`、`stream_options`、`reasoning.summary`、`store: true`（`store: false` 不留痕）。
- Chat（结构体 + `types.ChatIgnoredFields`）：`stop`（不落 `StopSequences`）、`logprobs`、`top_logprobs`、`seed`、`user`、`stream_options`、`response_format`、`frequency_penalty`、`presence_penalty`、`logit_bias`、`store`、`prediction`、`extra_body`、`function_call`；`n > 1` 返 400（`ErrChatUnsupportedN`）。

### 2. 非丢弃项与静默例外

- `prompt_cache_key`（Chat/Responses）：消费为会话亲和候选（`Request.PromptCacheKey`，见 [`docs/usage-and-cache.md`](usage-and-cache.md) §一），不留痕。
- `top_p`（静默丢弃例外）：`BuildCcRequest` 仅转 `temperature`；`top_p` 不转发、不在 `ResponsesEcho` 回显（防谎报生效）、不留痕，三端点一致。
- `reasoning.encrypted_content`：还原为 thinking 块，发上游前过滤不留痕（Codex 每轮必发）。
- `x-anthropic-billing-header:`：`parseSystem`（`request.go`）静默剥离数组/字符串中的易变计费头，同时作用于 `BuildCcRequest` 与 `PrefixCacheKey`，保留被剥离块的 `hadCC`。

### 3. 降级、钳制与回显

- 工具 schema（`normalizeSchemaReport`）：非 `"object"`（含 `anyOf`/`oneOf`、缺 `type`、坏 JSON）替换为 `{"type":"object","properties":{}}` 并聚合留痕。
- `max_tokens`：`≤0` 补 `64000`；`>200000` 钳制至 `200000` 并留痕。
- Anthropic 原生 `tool_choice`：未知 `type` 降级 `auto`、`{type:"tool"}` 缺 `name` 原样发并留痕。
- `parallel_tool_calls`：`chatApplyParallelToolCalls`（在 `tool_choice` 后执行）将显式 `false` 写入 `tool_choice.disable_parallel_tool_use`，再经 `convertToolChoice` 写顶层 `params.parallel_tool_calls`。仅「显式 `false` 且无工具」打 WARN；`true`/未声明不留痕。`ResponsesEcho.ParallelToolCalls` 未声明回显 `true`，显式值回原值。
- Chat/Responses 共享容忍：`arguments` 坏 JSON 兜底 `{}` 并留痕，合法非对象原样透传并留痕（`chatToolArgsReport`）；Chat 非字符串 `function.arguments` 由 `types.chatFunctionArguments` 转原 JSON（不留痕）；未知 `role` 降级 `user` 并留痕；空 `tool_result` 归 `""`；Responses `tool_search_output` 仅 `status == "completed"` 提升。

### 4. `cache_control` 与留痕总口径

- `ccCC`（`request.go`）：part 级 `cache_control`（含 `ttl`）原样透传不覆写，仅缺 `type` 补 `"ephemeral"`，绝不合成 `ttl`（防压低 deepseek 等默认 24h 缓存）。
- 留痕：除 §五.2 例外均留痕（对象+动作+后果）；`info: ` 前缀打 INFO，其余 WARN；`aggregateRequestWarns` + `clipWarnValue`（200B UTF-8 截断）同请求按族聚合。
