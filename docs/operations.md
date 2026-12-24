# 运行时机制、环境变量与运维

## 一、两阶段空闲超时与按会话退避

位于 `internal/server/{body,server,pipeline}.go`：

- 三档配置：`CC_IDLE_FIRST_BYTE`（`20s`）、`CC_IDLE_STREAM`（`60s`）、`CC_IDLE_BUFFER`（`90s`），启动日志 `cmdc2api started` 打印生效值。
- 流式切换：初始 `phase="first_byte"` 创建 `idleReader`，首次 `tr.ContentStarted()` 后经 `SetIdle` 切至 `phase="stream"` 的 `CC_IDLE_STREAM`。
- 半程软告警：`SetHalfWarn` 在静默达当前阈值一半时最多触发一次 WARN（`stream/buffer idle slow`），不中断流。
- 按会话退避（`sessionTimeouts`）：单会话连续超时倍率 ×2（防溢出上限 `1<<10`），封顶 `300s`（显式基础值 `>300s` 不缩水）；TTL `30m` 惰性过期并由每小时 `CleanupSessions` 清理；成功后 `resetTimeouts` 清零；单会话 `consec >= 3` 返回缩减上下文提示（会话隔离）。
- 超时出口：首内容前返 429 `rate_limit_error`（`Retry-After: 5`）；流中超时发流内 `rate_limit_error` 并调 `enc.Finish()` 闭合 item；WARN 记 `model`/`session`/`lastEvent`/`phase`/`idle`/`mult`（不记 `elapsed`）。

## 二、自诊断 404 / 405 路由

位于 `internal/server/server.go`（`handleFallback`、`writePathError`、`isOpenAIErrorPath`）：

- 端点：`/v1/{messages,chat/completions,responses,models}` 及无 `/v1` 别名，`GET /health` 与 `GET /`。
- 已知端点错方法 → `405` + `Allow`（推理 `POST`，`/models`/`/health`/`/` 为 `GET`）；重复 `/v1/v1` 或 `/v1/v1/...` → `404`（不重写），提示勿在 Base URL 附 `/v1`；其他未知路径（含 `GET /v1`）→ `404` 列可用端点与 `/health`。
- `isOpenAIErrorPath` 先剥除重复 `/v1/`，命中 `/responses` 或 `/chat/completions` 出 OpenAI JSON，其余出 Anthropic JSON。

## 三、环境变量清单

以 `internal/config/config.go` 为准：

| 变量 | 默认值 | 说明 |
|---|---|---|
| `PORT` | `8050` | 监听端口 |
| `HOST` | `127.0.0.1` | 监听地址（容器/远端需 `0.0.0.0`） |
| `CC_API_BASE` | `https://api.commandcode.ai` | 上游基址 |
| `CC_STATE_FILE` | `data/state.json` | 指纹与节流状态（容器默认 `/data/state.json`） |
| `CC_MAX_BODY_MB` | `100` | 请求体上限（MB） |
| `CC_MODEL_REFRESH` | `5m` | `/v1/models` 缓存 TTL（按 `apiKey` 隔离） |
| `CC_IDLE_FIRST_BYTE` | `20s` | 流式首内容前空闲超时 |
| `CC_IDLE_STREAM` | `60s` | 流式首内容后空闲超时（退避上限 `300s`） |
| `CC_IDLE_BUFFER` | `90s` | 非流式聚合空闲超时（退避上限 `300s`） |
| `CC_SESSION_STRATEGY` | `prefix` | 会话亲和：`prefix`/`key`（[`docs/usage-and-cache.md`](usage-and-cache.md) §一） |
| `CC_CACHE_MARKERS` | `respect` | 缓存断点：`respect`/`replace`（[`docs/usage-and-cache.md`](usage-and-cache.md) §三） |
| `CC_ASSISTANT_REASONING` | `1` | 回传历史思考块，`0` 禁用（[`docs/protocol.md`](protocol.md) §四） |
| `CC_FAKE_NODE_VERSION` | `v22.21.0` | 配置兼容保留（不入 `1.96.2` 信封） |
| `CMD_ZDR` | `false` | 置 `1` 全局附 `x-cmd-zdr: 1`（单请求可覆） |
| `TZ` | 空（UTC） | 日志时区；`main.go` 嵌入 `_ "time/tzdata"`，无需挂 `/usr/share/zoneinfo` |

## 四、构建、测试与验证

```bash
go vet ./... && go test -race -count=1 ./...     # 提交前必跑
go test -race -count=3 ./...                     # 超时类防抖
go build -o cmdc2api . && ./cmdc2api             # 本地运行
docker compose up -d                             # 容器运行（./data:/data）
git worktree add --detach /tmp/v <sha> && (cd /tmp/v && go test -race ./...) && git worktree remove /tmp/v
```

## 五、CI/CD 与状态迁移

- `main` push（`.github/workflows/{ci,docker-publish}.yml`）：触发 CI 与 GHCR `:dev`（`amd64`/`arm64`）；纯文档改动被 `paths-ignore` 跳过。
- Tag 发版（`docker-publish.yml`、`release.yml`）：仅单独推送 `v*` Tag 触发 GHCR `:latest`/`:X.Y.Z` 与多平台 Releases：`git tag vX.Y.Z && git push origin vX.Y.Z`。
- 状态迁移：换机或重建容器保留 `data/state.json`，维持设备指纹连续。
