# cmdc 上游协议与客户端伪装

## 一、`reference/` 本地隔离

`reference/` 已入 `.gitignore`：姊妹实现 `commandcode-proxy/proxy.mjs`（MIT，分级见 [`docs/evidence-and-review.md`](evidence-and-review.md)）、架构参考 `sub2api/backend/internal/pkg/apicompat`（LGPL-3.0，未复制）、只读 CLI 镜像 `commandcode-cli/`。不可删 `reference/sub2api/go.mod`（阻断 `go vet ./...`）。

```bash
git clone https://github.com/MAXeaglet/commandcode-proxy.git reference/commandcode-proxy
git clone --filter=blob:none --sparse https://github.com/Wei-Shaw/sub2api.git reference/sub2api
git -C reference/sub2api sparse-checkout set backend/internal/pkg/apicompat
printf 'module github.com/Wei-Shaw/sub2api\n\ngo 1.24\n' > reference/sub2api/go.mod
```

## 二、客户端伪装与传输层（`command-code 1.96.2`）

- 传输（`internal/masq/upstream.go:NewUpstream`）：禁 HTTP/2，ALPN 固定 `["http/1.1"]`；`baseHeaders` 设 `User-Agent: "cli"`、`x-cli-environment: "production"`、`x-command-code-version`（已移除 `x-co-flag`）。

| 端点 | 差异头 | 说明 |
|---|---|---|
| `POST /v1/generate` | `x-cli-surface: "cli"`、`x-session-id`、`x-taste-learning: "false"`、`x-project-slug`、`traceparent`、可选 `x-cmd-zdr: 1` | 主推理；`traceparent` 为 `00-<32hex>-<16hex>-01` |
| `POST /v1/lifecycle-events` | `x-cli-surface: "cli"`、`traceparent`、可选 `x-cmd-zdr: 1` | `eventType: "cli_session_exists"`、`sessionId: "sess_<16hex>"`、`os: "win32-x64"` |
| `POST /v1/fingerprint/record` | 无 `x-cli-surface`/`traceparent`；可选 `x-cmd-zdr: 1` | 与 lifecycle 经 `EnsureInitialized` 并行，8h+2h 抖动节流，失败不阻断 |
| `GET /provider/v1/models` | 仅基础头 | 按 `apiKey` TTL 缓存，无 key/失败走兜底列表 |

- Win32 x64 自洽（`fingerprint.go`、`upstream.go`）：域 `"command-code:device-fingerprint:v1"`、`collectorVersion: 1`、`runtime: "cli"`、`platform: "win32"`、`arch: "x64"`，`data/state.json` 向后兼容；`WorkingDirForSession` 为 `C:\Users\dev\projects\<name>-<suffix>`，`FakeProjectSlug` 保留盘符（`c-users-dev-projects-...`）。
- 动态版本（`version.go:CCVersion`）：启动及每 24h 拉取 `registry.npmjs.org/command-code/latest`，fallback `1.96.2`，下限 `1.96.0`。

## 三、cmdc 信封线格式

位于 `internal/types/cmdc.go`、`internal/translate/request.go:BuildCcRequest`：

- 顶层：`config.environment: "win32"`，`memory`/`taste`/`skills` 为 `null`，`permissionMode: "standard"`，`threadId` 仅合法 RFC 4122/9562 UUID 写入（`validThreadUUID`）。
- `params.system` 保持字符串（数组曾触发 400）；`params.stream` 恒 `true`。
- `params.tools` 仅 `{name, description, input_schema}`（无 `type`）；`params.tool_choice` 为 `{type: "auto"|"any"|"tool"|"none", name?}`，并行开关写 `params.parallel_tool_calls`。
- `params.messages`：`content` 恒数组；同轮 `tool_result` 合并入单条 `{role: "tool", content: [...]}`（文本 `"\n"` 拼接，内嵌图片迁至后续 `user`）；base64 图片附 `mimeType`（`imageToCc`）。

## 四、NDJSON 事件与错误兼容

位于 `internal/types/cmdc.go`、`internal/translate/stream.go`、`internal/errs/errs.go`：

- `CcEventError.UnmarshalJSON`：兼容字符串、对象（`{message, statusCode, isRetryable}`）与 `null`/缺失，防 nil 崩溃。
- 状态映射：`StatusFromMessage` 解析 `<NNN>` 与 `"NNN {\"error\":{\"message\":...}}"`；`MapEventWithStatus` 优先消息码，次取对象 `statusCode`，兜底 502；`402`/`429` 映为 `429 rate_limit_error` + `Retry-After: 30`。
- 事件：`abort` 转流内错误并阻断 `Finish()`；`text-delta` 兼容 `text`/`delta`；`tool-call` 兼容 `input`/`args`；`MapStopReason`/`finishEventStopReason` 将 `refusal`/`content_filter`/`content-filter` 映为 `"refusal"` 且拒答优先（`finish-step` 优先 `finish`）。
- 缓存写入兜底（`DeltaUsage`）：`totalUsage` 缺 `cacheWriteTokens` 且 `OutputTokens() > 0` 时，依次回退 `cache-write-tokens` 与 `provider-metadata` 的 `ephemeral_1h_input_tokens`。
