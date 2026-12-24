# Reference Samples（批次 5.4 设计稿）

状态：**设计稿，决策已拍板（Q21，2026-12-24），待实现**。本文与两个子设计
（`docs/reference-samples-memory-mcp.md`、`docs/reference-samples-credential-obo-proxy.md`）一起
定义批次 5.4 的两个参考样例：**Memory MCP** 与 **Credential/OBO Proxy**。

本文不修改已冻结的 wire 契约（`docs/runtime-protocol.md` v1、`docs/runtime-protocol-v2.md` v2、
`docs/api-contract.md` 租户 v2）。实现需要的平台改动（runtime 外部工具扩展点、控制面签发每 Actor
令牌、profile `egressRules`）都是 Q21 明确授权的，列在 §7，不在 wire 上新增字段。

## 1. 是什么 / 不是什么

参考样例是给 Vela 集成方复制、裁剪的外置服务，演示如何在 Vela 的边界（Actor、egress、Secret 注入、
审批）之外接一个外部服务，并把安全模型写清楚。

| | 核心 Vela | 参考样例（本批） |
| --- | --- | --- |
| 归属 | `runtime/`、`control-plane/`、冻结契约 | `samples/` 下独立部署的服务 |
| 接入 Actor | runtime 新增的通用外部工具扩展点（MCP bridge，Q21-3） | 样例服务以 MCP server 形式暴露工具 |
| 身份 | 控制面为每个 Actor 签发的样例令牌（Q21-1） | 只信令牌 claims，不信模型传参 |
| egress | profile `egressRules` 追加样例服务 SNI（Q21-2） | — |
| 配置 | 样例阶段用 env / 部署配置（Q21-6） | — |

**明确不是**：本批不承诺 Vela 给第三方签发通用 workload identity（SPIFFE），不在租户 API 引入终端
用户身份，不新增 `features.*` 能力位（MCP 工具对协议而言就是普通工具，照常出现在
`ToolCallRecord`）。

## 2. 架构不变量

1. **Runtime 从不调用控制面**。令牌由控制面在创建 / 唤醒 Actor 时写入该 Actor 的 Secret；runtime
   只读本地文件，样例服务也不回连控制面。
2. **凭证不进 prompt / 工具结果 / 日志 / egress policy / DB 明文**。上游 access token 永远不离开
   OBO Proxy（Q21-5 删除 exchange 模式）。
3. **egress 是 SNI 精确 allowlist**，禁止通配、禁止扩大端口（`dedicated-actors.md` §6）。
4. **capabilities 诚实**：不新增能力位；MCP bridge 未配置时 runtime 行为与现在完全一致。
5. **模型传参不是身份**：`tenant/agent/aggregate/scope` 只来自令牌 claims 或 runtime 的提交上下文。
6. **fail-closed**：服务不可达、令牌过期、越权一律返回工具 error 结果，不降级放行。
7. **不钉住休眠**：外部调用同步、有界超时（默认 5s，上限 60s），超时即返回 error，不阻塞
   `prepare-sleep`。

## 3. 每 Actor 令牌（Q21-1）

现状：ActorTemplate 来自 cluster profile 的 `adapterTemplates[harnessAdapter]`，env 全集群共用，
无法承载 tenant/agent 维度的身份。因此改为**控制面按 Actor 签发**：

- 控制面持有 ED25519 签名私钥（新配置 `CONTROL_SAMPLE_TOKEN_KEY[_PREVIOUS]`），样例服务只配公钥。
- 创建 Actor、每次唤醒（resume）时签发令牌，写入该 Actor 专属 Secret，以**文件**挂载到
  `/var/run/vela/sample-token`（文件可原地更新，不需要重启 Actor）；不放 env。
- claims：`iss=vela-control-plane`、`aud`（`memory` / `obo`）、`tenant`、`agent`、`actor`、
  `isolation`（`shared` / `dedicated`）、`aggregate`（仅 dedicated）、`jti`、`exp`（默认 24h）。
- 控制面在 `exp` 前 1/3 时刷新 Secret；Actor 删除即停止刷新，令牌自然过期。

**前置依赖（实现前必须验证，不是待决问题）**：Substrate 支持每 Actor 的 Secret 文件挂载并允许
更新。不支持则 5.4a 阻塞，回到 Q21-1 重议，不退回到全集群共享令牌。

**诚实边界**：
- `safe-env.ts` 只剥除 `env` 泄漏；模型驱动的 bash 仍可读令牌文件（与 `/proc/<pid>/environ`
  同理）。泄漏的影响面被限制为**该 Actor 自己的作用域 + 剩余有效期**，这是每 Actor 签发的意义。
- `shared` 隔离下一个 Actor 服务该 Agent 的多个 aggregate，令牌只到 `agent` 维度；aggregate 由
  runtime 的提交上下文写入请求头 `X-Vela-Aggregate`，模型无法通过工具参数改写，但同一 Actor 内的
  bash 可以伪造。需要 aggregate 级硬隔离的 Agent 应使用 `dedicated`（令牌里带 `aggregate`，服务端
  忽略请求头）。

## 4. runtime 外部工具扩展点（Q21-3）

在 `runtime/` 增加通用 MCP bridge（Streamable HTTP client），两个样例都以 MCP server 暴露工具：

- 配置（Q21-6，样例阶段 env）：`VELA_MCP_SERVERS` = JSON 数组
  `[{ "name": "memory", "url": "https://memory-mcp.<ns>.svc.cluster.local/mcp", "tokenAudience": "memory" }]`，
  启动时严格校验（https、名称 DNS-1123、≤8 个）；构造阶段不连网。
- 工具名 `mcp_<server>_<tool>`，在 `ready()` 时 `tools/list` 一次并缓存；不做运行时动态发现。
- 每次调用读取令牌文件，带 `Authorization: Bearer` 与 `X-Vela-Aggregate`；令牌只在 bridge 进程内。
- 纳入现有机制：工具调用进 `tool-audit`、可被 `VELA_APPROVAL_TOOLS` 列为需审批（走 v2 §4 pending
  审批），结果有界（≤256 KiB，超限截断并标注）。
- openai-agents / LangGraph adapter 后续按同一配置接入；未接入前不声明、不伪造。

## 5. egress（Q21-2）

profile `egressRules` 为每个样例服务追加一条 `tlsPassthrough`（服务 SNI + 443）。影响面是**整个集群**：
该 profile 下所有租户的 Actor 都能到达样例服务（靠令牌鉴权，不靠网络），并且所有 active Actor 会按
`egress_template_hash` 漂移流程 suspend → update → resume 一次。部署时选低峰窗口。OBO 的上游主机
**不进** Actor egress，只由代理出站。

## 6. 本地与实验室跑法

- **本地**：样例服务 `go run`，用测试私钥签令牌，`curl` 打 `/mcp`；bridge 用单元测试 + 假 MCP server。
- **实验室**：部署服务 → 配控制面签名密钥 → 追加 `egressRules`（触发漂移）→ runtime 配
  `VELA_MCP_SERVERS` → 用租户 API 提真实请求验证通路、隔离与过期。

## 7. 实现拆分（每个 PR ≤ 500 行）

| 子项 | 内容 |
| --- | --- |
| 5.4a | 验证 Substrate 每 Actor Secret 文件挂载；控制面签名密钥配置、签发与刷新、Actor 删除停刷；单元 + 集成测试 |
| 5.4b | runtime MCP bridge（pi-durable）：配置校验、`tools/list`、调用、令牌文件读取、审计 / 审批 / 截断；单元测试（假 MCP server） |
| 5.4c | `samples/memory-mcp`：存储、remember / recall / search / forget、admin 清除、TTL、部署清单 |
| 5.4d | `samples/obo-proxy`：provider 注册、client credentials、`obo_request` 透传、审计、部署清单 |
| 5.4e | 实验室 e2e 脚本与 runbook；`egressRules` 片段 |

## 8. 决策（Q21，2026-12-24 人工拍板）

| # | 问题 | 结论 |
| --- | --- | --- |
| Q21-1 | 令牌签发与粒度 | 控制面按 Actor 签发、写入每 Actor Secret（文件挂载）；不使用全集群共享令牌 |
| Q21-2 | 修改集群级 `egressRules` | 允许追加样例服务 SNI，接受全集群漂移代价 |
| Q21-3 | 工具接入方式 | runtime 增加通用外部工具 / MCP bridge 扩展点；不 fork adapter |
| Q21-4 | OBO 授权粒度 | 只做租户级 client credentials；不做终端用户级授权，租户 API 不加用户字段 |
| Q21-5 | `obo.exchange` | 删除；只保留代理透传，token 不出代理 |
| Q21-6 | 配置路径 | 样例阶段用 env / 部署配置；对齐 v2 §7.3（`AgentConfigRevision` 物化）留作后续 |
| Q21-7 | Memory forget 与 TTL | 模型可 forget + admin 清除；默认 TTL 30 天；recall 结果标注为不可信数据 |
