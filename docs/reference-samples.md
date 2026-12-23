# Reference Samples（批次 5.4 设计稿）

状态：**设计稿，待评审；尚未实现**（2026-12-24）。本文与两个子设计
（`docs/reference-samples-memory-mcp.md`、`docs/reference-samples-credential-obo-proxy.md`）一起
定义批次 5.4 的两个参考样例：**Memory MCP** 与 **Credential/OBO Proxy**。Notion backlog 已决策
「两个都做；先出设计再实现」。

本文只做设计，不修改任何已冻结的协议文档（`docs/runtime-protocol.md` v1、
`docs/runtime-protocol-v2.md` v2、`docs/api-contract.md` 租户 v2），也不新增 DB 迁移。

## 1. 是什么 / 不是什么

**参考样例（sample / reference deployment）是给 Vela 集成方复制、裁剪、改写的外置资产，不是
Vela 核心平台的保证。** 两者是同一件事的两种视角：样例演示「如何在 Vela 的既有边界（Actor、
egress、Secret 注入、actor identity、Policy Hook、审批、子调用）之外接一个外部服务」，并把安全
模型写死，让人看到什么该做、什么不该做。

| | 核心 Vela 保证 | 参考样例（本批） |
| --- | --- | --- |
| 归属 | `runtime/`、`control-plane/`、`docs/*` 冻结契约 | 独立部署的服务 + 集成方自己安装的适配器工具 |
| 可改 | 被冻结的 wire / 租户 API 不可改（additive only） | 自由改（是样例代码，不是契约） |
| 运行时 | runtime 进程内 `HarnessAdapter` | 外部进程；Actor 经 egress 直连 |
| 身份 | Actor/harness、租户 API key、Pod identity mTLS（仅控制面→ate-api） | 注入作用域令牌作为「身份」 |
| egress | 每 Actor `EgressPolicy`（profile `egressRules` 模板） | 在模板里追加一条 SNI 规则（部署配置） |
| 凭证 | `ActorTemplate` Secret env 注入；shell 环境白名单剥除 `VELA_*` | 同样用 Secret env 注入，且**只**经适配器读取 |

**明确不是**：本批不承诺「Vela 支持 MCP」「Vela 提供 OBO/credential broker」「Vela 给第三方服务
签发 actor workload identity」。这些若要做成平台能力，需要单独的规范/设计决策，且多数会触碰被
冻结的协议或要新增公开契约。本文会把每一个这样的点放进「非目标 / 待决问题」，而不是悄悄把它
写成样例就能得到的平台行为。

## 2. 两个样例共同的架构不变量（必须遵守）

这份清单来自已拍板的架构决策，两个样例的每一步设计都逐条对齐：

1. **Runtime 从不调用控制面**（v2 §1）。Memory MCP / OBO Proxy 都是**外部服务**，由 Actor 经
   egress 直连，控制面不处于数据路径上；样例服务也绝不回连控制面。
2. **不把凭证放进 prompt / 日志 / egress policy / DB 明文**（`runtime/README.md`、`dedicated-actors.md`
   §6）。样例令牌一律经 `ActorTemplate` Secret env 注入，命名带 `VELA_` 前缀，由
   `safe-env.ts` 的白名单三角自动从 shell 剥除；仅适配器进程内读取。
3. **egress 是每 Actor 的 `tlsPassthrough` SNI 精确 allowlist**（`dedicated-actors.md` §6、
   `runtime/deploy/substrate/egress-policy.json`）。样例服务各追加一条「服务 SNI + 443」规则；
   **禁止**通配 `*`、禁止扩大 port。这是 profile `egressRules` 的部署配置变更，不是规范变更。
4. **capabilities 必须诚实**（v2 §8）。样例给 Actor 安装的「memory / obo」工具只是普通工具，
   **不新增** `features.mcp`/`features.obo` 之类的协议能力位；不声明 = 不伪造。
5. **模型不可信的传参不能当身份**。模型给工具传的 `tenant` / `user` / `subject` / `scope` 都是可
   伪造的；两个样例**只**信任注入令牌里的声明（tenant/agent/aggregate/可选 user）。这是防止 prompt
   injection / 越权读写的核心。
6. **挂起 / 恢复不受影响**。样例是同步、有界超时的外部 HTTP 调用；超时默认 5s、上限 600s（对齐
   `safe-env.ts`/`bash-limits.ts` 的钳制风格），挂起的调用不能钉住 `prepare-sleep`（超时即放弃并
   报错结果）。
7. **失败一律 fail-closed**。样例服务不可达、令牌过期、越权、上游 401 → 工具返回 error 结果，绝不
   静默放行 / 降级到更宽权限。

## 3. 两个样例的共同部署形状

两个样例都是「服务 + 调用方工具 + 配置」三件套，目录建议放在仓库新 `samples/` 下（实现时创建；
本批只出设计，不建目录）：

```text
samples/
  memory-mcp/            # Memory MCP 服务（Go 或 TS 二选一，实现时定）
    server/              # MCP over Streamable HTTP + 持久存储
    deploy/              # K8s Service / Deployment / Secret / egress 规则片段
    test/
  memory-tools/          # 给 Vela adapter 装的 memory 工具（样例，不并入 runtime）
  obo-proxy/             # Credential/OBO Proxy 服务
    proxy/  deploy/  test/
  obo-tools/             # 给 Vela adapter 装的 exchange/request 工具（样例）
```

- **服务**各自有独立生命周期，可单副本或多副本；有状态（令牌/记忆）用外部 Postgres / 加密存储。
- **调用方工具**是集成方在自己的 harness adapter 里注册的普通工具（对 `openai-agents` 可用 SDK
  的 MCP client 或自写 HTTP 工具；对 `pi-durable` 用一个小扩展工具；对 `langgraph` 用 LangChain 工具）。
  这些工具不属于 `runtime/` 的冻结工具集（现状：`runtime/README.md` 明确「任何 MCP bridge 刻意不
  安装」，`tool_search` 是「deferred / future MCP-style」占位）。
- **配置**是部署侧改动：① profile `egressRules` 追加样例服务 SNI；② `ActorTemplate` env 注入样例
  令牌 Secret。都不改任何规范 / 迁移。

## 4. 本地跑法 vs 实验室跑法（共同模板）

- **本地（无 Substrate，纯样例服务自测）**：样例服务各自 `docker compose up` 或 `npm/go run`，用
  `curl` + 测试令牌直接打服务 API / MCP 端点；调用方工具跑单元测试（mock 服务）。不需要 Vela。
- **实验室（真 egress + 真 Actor）**：
  1. 把样例服务部署到集群（内部 DNS + TLS）；
  2. profile `egressRules` 追加该服务 SNI 一条 443 `tlsPassthrough`；重建/漂移对账后 Actor egress
     更新（`dedicated-actors.md` §6 的 `egress_template_hash` 漂移流程）；
  3. `ActorTemplate` env 注入令牌 Secret；suspend → 更新 template → resume，避免在途请求跨配置；
  4. 用租户 API 提一个真实 model 请求（或 `VELA_MODEL_PROVIDER=agentgateway`）验证 Actor→样例服务
     的通路与作用域隔离。
  每个样例的精确步骤见其子文档。

## 5. 指定要读的契约与现状（设计依据）

设计里引用但不修改的文档：`docs/runtime-protocol.md`（v1）、`docs/runtime-protocol-v2.md`（v2，
§4 pending/输入、§4.5 `subagent_call`、§4.7 挂起休眠、§7.2 artifacts 参考、§8 capabilities）、
`docs/api-contract.md`（租户 v2）、`docs/dedicated-actors.md`（Actor 生命周期、§6 egress、
egress 模板漂移）、`docs/policy-hooks.md`（`request.input` 出站安全基线）、`docs/agent-config-revisions.md`
（`AgentConfigRevision` / Skill / 别名表）、`docs/artifacts.md`（presigned 参考引用）、
`runtime/README.md`（`safe-env.ts` 凭证边界、工具集现状）、`control-plane/README.md`
（egress `egressRules`、Secret env 注入、wait 编排）。

## 6. 两个样例的索引

- **Memory MCP**：`docs/reference-samples-memory-mcp.md` —— 外部 MCP 记忆服务 + Actor 如何经
  egress/凭证/身份边界发现并调用；按 tenant/agent/aggregate/conversation/user 命名空间；持久
  存储、检索/工具面、鉴权、挂起/恢复、multi-agent/subagent、安全（prompt injection / 记忆数据
  外泄）、测试。
- **Credential/OBO Proxy**：`docs/reference-samples-credential-obo-proxy.md` —— OAuth
  on-behalf-of / 凭证代理，让 Actor/tool 不持有上游凭证即可调用上游；与 egress TLS passthrough /
  Secret 注入 / Policy Hook 的衔接；token 交换/委派、用户同意/吊销、租户隔离、密钥存储/轮换、
  审计、样例 API 与部署、失败/回退、测试。

两个样例共同的非目标、待决问题总结在各自文末，也会在最终交付回复里汇总。