# 证据分级、架构边界与审查清单

## 一、参考源分级与真 CLI 单向权威

| 级别 | 来源 | 允许用途 |
|---|---|---|
| `A` | 线上抓包、上游报错回执；真 CLI（`command-code`）实际发出的线格式与常量；`reference/commandcode-proxy/` **仅限两域**（客户端伪装；cmdc 信封线格式） | 可作值域与字段形状依据（未覆盖＝零信息） |
| `A−` | `reference/commandcode-proxy/` 其余全部内容（协议转换、映射表、阈值、降级/容忍、超时、usage 口径） | 仅作方向参考，不可单独定值域或改行为 |
| `B+` | 其他面向同一 cmdc 上游的独立实现（如 axonhub） | 旁证，改行为须上游回执或实测 |
| `C` | 多上游网关启发式（litellm / sub2api / CLIProxyAPI 映射表与阈值） | 仅证存在该做法，禁止定值域 |

- 分域判据：仅靠真机/真 CLI 才能得知的伪装常量与信封形状属 `A`；映射、降级、容忍、位置与阈值选择属 `A−`。
- 透传与自造值：原样透传不造新值，无需值域依据；收窄、映射、钳制或默认值均在造新值，必须有 `A` 级或实测依据。
- 真 CLI 单向权威：发出即证明上游接受（`A` 级）；未发出＝零信息，不代表拒绝（如 `cache_control.ttl`、`top_p`、`max_tokens > 64000`）；语义与实际效果须上游回执或实测确认（cmdc 为聚合转发层，非底层 provider 原生格式）；引用结论须标版本号（`reference/commandcode-cli/` 按版本建 tag）。

## 二、审查硬规则

1. 上游能力断言必须标来源与等级；无出处标「未验证」，不得用于收窄或拒绝客户端字段。
2. 禁止用 `C` 级来源定值域。
3. 参照逐字段核对仅限 `reference/commandcode-proxy/` 的 `A` 级两域；两域外属 `A−`，差异不是改行为理由。
4. 代码现状以当前 HEAD/工作树为准（`git show HEAD:<file>`），不直接采信旧阶段自报结论。
5. `A` 级沉默不等于现有保守实现有错；无 `A` 级明确反对可保留保守实现，但须留痕并标未验证。
6. 禁止互证升格：`A−` 参照与本项目一致不构成独立证据（可能转引同一 `C` 级来源，如 `budget_tokens` 阈值）；升格只能靠上游回执或线上实测。

## 三、分层红线：上游知识不渗进入站层

`internal/translate/{chatin,respin}.go` 只处理入站协议差异；cmdc 上游规则归 `internal/masq/` 与 `internal/translate/request.go:BuildCcRequest`。

已知三处跨层渗透（维护时避免扩大，新增第 4 个入站协议时再拆层重构）：

| 形式 | 现存位置 |
|---|---|
| 规范类型 `json:"-"` 标记 | `types.Request` 的 `SynthesizeTailCacheMarker`、`PromptCacheKey` |
| 侧表返回值 | `ResponsesToolMapping` |
| 入站写上游方言/调信封规范化 | `chatin.go`/`respin.go` 写 `{type:"adaptive", effort}`；`respin.go` 为去重键调 `normalizeSchema` |

## 四、交付前检查清单

- [ ] 新增/修改字段均有 `A` 级或实测依据并写入注释（仅 `A−` 须标未验证且不单独改行为）。
- [ ] 三条入站路径对同语义口径一致，且有跨路径测试（`internal/translate/consistency_test.go`）。
- [ ] 无上游专属判断渗入 `chatin.go`/`respin.go`（无法避免须显式注释）。
- [ ] 除 [`docs/protocol.md`](protocol.md) §五.2 静默例外外，所有丢弃/降级/钳制均按请求聚合留痕。
- [ ] 涉及出站 item 在正常、流内 error、超时/断连三条终结路径均完整闭合。
- [ ] `AGENTS.md` 与 `docs/*.md` 和当前代码一致。
- [ ] 新增测试经反向破坏确认可失败。
