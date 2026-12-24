# cmdc2api 开发指引

`CLAUDE.md` 为指向 `AGENTS.md` 的软链接。细则拆分在 `docs/`，本文件仅保留红线、不变式摘要、命令与索引。

## 一、项目概述

Go 编写的零第三方依赖多协议反向代理（静态二进制），将 Anthropic Messages（`/v1/messages`）、OpenAI Responses（`/v1/responses`，Codex CLI）与 Chat Completions（`/v1/chat/completions`）及无 `/v1` 别名单跳直转至 cmdc（`https://api.commandcode.ai`）。

## 二、安全红线

- 线上实测仅用专用测试账号且低频执行，禁用主账号。
- 测试前先确认测试账号未被上游封禁。
- 明文 API Key 严禁入日志或落盘（`data/state.json` 仅存 `sha256("cmdc2api:" + key)` 前 8 字节 hex）。

## 三、核心不变式

1. 鉴权只提取不校验：支持 `Authorization: Bearer` 与 `x-api-key` 原样透传，不做 `user_` 前缀过滤，双头皆空才本地 401（[`docs/protocol.md`](docs/protocol.md)）。
2. 星形单跳与分层：以 `types.Request` 为规范格式，不经 OpenAI Chat 中间层；流式/非流式共用状态机；上游规则归 `internal/masq` 与 `BuildCcRequest`，不渗进入站层（[`docs/protocol.md`](docs/protocol.md)、[`docs/evidence-and-review.md`](docs/evidence-and-review.md)）。
3. 透传、留痕与闭合：思考档位与 part 级 `cache_control`（含 `ttl`）原样透传；除静默例外外所有丢弃/降级聚合留痕；出站 item 在所有终结路径闭合（[`docs/protocol.md`](docs/protocol.md)）。
4. 伪装与信封对齐 `command-code 1.96.2`：HTTP/1.1、`User-Agent: "cli"`、`x-cli-surface: "cli"`、`config.environment: "win32"`、`params.system` 字符串（[`docs/cmdc-wire.md`](docs/cmdc-wire.md)）。
5. 计费与缓存：内部按 `noCacheTokens` 去重，OpenAI 出站加法回填；会话亲和 4 级解析（[`docs/usage-and-cache.md`](docs/usage-and-cache.md)）。
6. 证据约束：上游断言须标来源分级；无 `A` 级或实测依据不收窄透传字段，禁用 `C` 级定值域或互证升格（[`docs/evidence-and-review.md`](docs/evidence-and-review.md)）。

## 四、命令与发版

```bash
go vet ./... && go test -race -count=1 ./...     # 提交前必跑
go test -race -count=3 ./...                     # 确认超时测试无抖动
go build -o cmdc2api . && ./cmdc2api             # 默认 127.0.0.1:8050
docker compose up -d                             # 挂 ./data:/data，容器内需 HOST=0.0.0.0
```

- 不可删除 `reference/sub2api/go.mod`（防止 `go vet ./...` 扫描参考子树）。
- push `main` 仅构 CI 与 GHCR `:dev`；`:latest` 与多平台 Releases 仅在单独推送 Tag 时构建。功能/修复交付时须主动提醒用户打并单独推送 Tag（避免被 `paths-ignore` 跳过）：
  ```bash
  git tag vX.Y.Z && git push origin vX.Y.Z
  ```
- 换机迁移保留 `data/state.json`。

## 五、专题文档索引

| 文档 | 内容 | 代码范围 |
|---|---|---|
| [`docs/protocol.md`](docs/protocol.md) | 鉴权、星形拓扑、Responses/Chat 出站与生命周期、Thinking、丢弃/降级/回显/留痕 | `internal/types/`、`internal/translate/`、`internal/server/{messages,chat,responses}.go` |
| [`docs/cmdc-wire.md`](docs/cmdc-wire.md) | `reference/` 隔离、CLI `1.96.2` 伪装、动态版本、cmdc 信封、NDJSON 错误与事件 | `internal/masq/`、`internal/types/cmdc.go`、`internal/translate/{request,stream}.go`、`internal/errs/` |
| [`docs/usage-and-cache.md`](docs/usage-and-cache.md) | 4 级会话亲和、计费头剥离、Usage 公式与日志、Prompt Cache 断点与未决问题 | `internal/masq/session.go`、`internal/translate/{request,stream}.go`、`internal/server/pipeline.go` |
| [`docs/operations.md`](docs/operations.md) | 两阶段空闲超时与按会话退避、自诊断 404/405、环境变量、worktree、CI/CD | `internal/config/`、`internal/server/{body,pipeline,server}.go`、`main.go`、`.github/workflows/` |
| [`docs/evidence-and-review.md`](docs/evidence-and-review.md) | `A`/`A−`/`B+`/`C` 分级、真 CLI 单向权威、审查硬规则、分层红线与交付清单 | 全局协议适配与代码审查 |
