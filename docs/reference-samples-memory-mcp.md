# Reference sample：Memory MCP

状态：**设计稿，待评审；尚未实现**（2026-12-24）。本文是 `docs/reference-samples.md` 的子设计，
定义批次 5.4 第一个参考样例「外部 MCP 记忆服务」。它不修改任何冻结协议 / 迁移。

## 1. 意图与用户故事

Vela 集成方想要「跨会话、跨 suspend/resume、可选跨 subagent 的持久记忆」，但不想把记忆写进
prompt（会泄漏、会超长），也不想让 Actor 直接碰自己的业务数据库。本样例给出一个可复制的
**外部 MCP 记忆服务**，以及 **Actor 如何在不改动 Vela 核心/runtime 协议的情况下**，经 Vela 的
egress / 凭证 / 身份边界去发现并调用它。

**集成方复制的是**：记忆服务的 MCP 工具面 + 持久存储 schema + 作用域/配额模型 + 一个注册进自己
Vela harness adapter 的「memory 工具」壳 + 部署清单（Service / Secret / egress 规则片段）。

**明确不是 Vela 平台保证**：Vela 的 runtime 目前**没有 MCP 桥**（`runtime/README.md`：「any MCP
bridge are deliberately not installed」；`tool_search` 是「deferred / future MCP-style」占位）。所以
「Actor 能调 MCP」是**样例侧**能力：集成方在自己 adapter 里装工具；本设计不给 runtime 加 MCP
client、不加 `features.mcp`。

## 2. 架构与组件

```text
┌────────────── Vela 平台（不改）──────────────┐
│  control-plane（不参与数据路径）               │
│  Actor（harness adapter + 样例 memory 工具）   │──egress SNI──▶ memory-mcp 服务
│     ▲ 注入 VELA_MEMORY_TOKEN（Secret env）    │                 │
└─────┼────────────────────────────────────────┘                 ▼
      ActorTemplate Secret                                  Postgres（记忆存储）
```

- **memory-mcp 服务**（`samples/memory-mcp/`）：独立进程。MCP over Streamable HTTP（JSON-RPC 2.0）
  接口 `/mcp`，外加一个只读 REST 调试面（`GET /healthz`、`GET /readyz`、`GET /v1/collections`）。
  存储用 Postgres（生产）/ 内嵌（本地 demo）。
- **memory 工具壳**（`samples/memory-tools/`）：注册进 harness adapter 的 4 个普通工具
  `memory.remember` / `memory.recall` / `memory.search` / `memory.list`。实现方式二选一（跟 adapter
  走）：`openai-agents` 用 SDK Streamable HTTP MCP client；`pi-durable`/`langgraph` 用简单 HTTP/JSON-RPC
  客户端。工具读 `VELA_MEMORY_ENDPOINT` + `VELA_MEMORY_TOKEN`（仅进程内），会话 `bash`/`env` 因
  `safe-env.ts` 白名单三角读不到。
- **egress**：profile `egressRules` 追加一条 `tlsPassthrough {hostnames:["memory-mcp.<ns>.svc.cluster.local"],
  ports:{numbers:[443]}}`（部署配置变更）。Actor 无到控制面、无到其它租户的通路。
- **控制面触点**：无新端点。可选（不做）：Console 展示记忆用量 —— 那是样例服务自己的仪表盘，
  不进 Vela Console。

## 3. 协议 / API 面

### 3.1 MCP 工具面（服务端）

工具参数 schema 固定，模型可见的文字说明由集成方自定（等价 v2 §4.5 对 `call_agent` 的约定）：

| 工具 | 参数（严格 JSON，未知字段 400） | 返回 |
| --- | --- | --- |
| `memory.remember` | `{ text: string(≤32 KiB), collection?: string(≤64), tags?: string[](≤16), ttlSeconds?: int(1..2592000), idempotencyKey?: string(≤200) }` | `{ id, collection, createdAt, expiresAt }` |
| `memory.recall` | `{ collection?: string, ids?: string[](≤64), limit?: int(1..200, 默认 20), after?: int, before?: int }` | `{ entries: [{id, text, tags, createdAt, expiresAt}] }` |
| `memory.search` | `{ query: string(≤2 KiB), collection?: string, limit?: int(1..50) }` | `{ entries: [...] }`（参考实现先做关键词/前缀，语义检索是开放项） |
| `memory.list` | `{ collection?: string }` | `{ collections: [{name, count, lastWriteAt}] }` |

- 所有响应 ≤ 服务端上限（单条 `text` 默认 64 KiB、列表 ≤ 256 KiB），超限截断并带 `truncated:true`。
- `memory.remember` 接受 `idempotencyKey`：以 `(tenant,agent,aggregate,key)` 去重，重试不重复写入
  （对齐 Actor 崩溃后 at-least-once 工具副作用）。`forget`（删除）**不在 v1 样例**，只提供
  `expiresAt` 软过期 + 墓碑（见 §6.4）。
- REST 调试面不鉴权写记忆，只做 health/就绪与只读 `list`，便于排查；生产建议整网段关闭或去掉。

### 3.2 鉴权（令牌 = 身份）

`Authorization: Bearer <VELA_MEMORY_TOKEN>`。令牌是签名令牌（参考实现 JWT/ED25519），claims：

```jsonc
{ "iss": "vela-memory-sample", "tenant": "acme", "agent": "<uuid>",
  "aggregate": "default", "user": null,           // 可选，见 §6.2 / 开放项
  "scopes": ["memory.read","memory.write"], "exp": 1700000000 }
```

- **作用域只从令牌取**，绝不从工具体参数里的 `tenant/agent/user/collection` 取身份。模型传的
  `collection` 只是「在本租户作用域内的子命名空间名」，不是权限边界。
- 验签 → 验 `exp` → 验 scope 与工具匹配（`remember` 需 `memory.write`）。失败统一
  `401 {"error":"invalid or expired token"}`（不含任何可被利用的细节）。
- 令牌经 ActorTemplate Secret 注入；**不进** prompt、`ToolCallRecord`、日志、egress policy、DB 明文。

### 3.3 错误码（服务端统一）

| 码 | 语义 |
| --- | --- |
| `400` | 参数非法 / 未知字段 / 超长（含 `arguments_too_large` 等价） |
| `401` | 令牌缺失 / 非法 / 过期 / scope 不符 |
| `404` | `collection`/`id` 不存在（`recall` 指定 ids 时逐条空化，不整体 404） |
| `409` | `idempotencyKey` 冲突（同 key 不同 payload） |
| `413` | 单条/响应超上限 |
| `429` | 每令牌限流（`Retry-After`） |
| `503` | 存储不可用 |

对接 Vela 的 adapter 工具把这些映射为「工具 error 结果交还模型」；只有不可重试的 401/400/409
直接交还，503/429 可让模型稍后重试（由样例工具的超时/重试策略决定，默认不自动重试）。

## 4. 安全模型

1. **作用域/租户隔离**：全部记录以 `(tenant,agent,aggregate)` 复合键落库 + Postgres RLS 兜底；服务
   端查询永远带令牌 claims 的 tenant/agent/aggregate 过滤，模型传参不能绕过。跨租户/跨 agent 读取
   返回空/404，不报错泄密。
2. **prompt injection / 越权读写**：模型可能在用户输入诱导下把「别人让记的东西」写进来、或把记忆
   `recall` 出来后写给 bash/workspace。缓解：① 读取只在本租户作用域内；② 写入 append-only + 配额
   （每 `(tenant,agent,aggregate)` 默认 10000 条 / 64 MiB，超限 429，防记忆投毒塞满）；③ 样例工具
   的 `remember` 不接收 `tenant/user` 身份参数（身份来自令牌）；④ 建议集成方把「记忆写入含
   instruction-like 文本」纳入自己的审查（本样例只做配额 + 作用域，不做内容审查）。
3. **数据外泄经记忆**：不提供「列出其它租户/agent」的接口；`list` 只列本作用域 collection；
   `search`/`recall` 只回本作用域。令牌有 `exp` 且短（默认 12h，随 Secret 轮换）。
4. **日志/审计**：服务侧结构化审计（tenant/agent/aggregate/tool/collection/结果码/字节数，
   **不落 text/tags/令牌**）。指标 `memory_ops_total{tool,result}` 低基数。
5. **限流/滥用**：每令牌 token-bucket（默认 50 rps / burst 100）；`remember` 写配额；`search` 结果条数
   上限。
6. **挂起/恢复**：记忆在外部，Actor suspend/resume 不丢；工具超时默认 5s / 上限 600s，超时返回
   error，不钉住 `prepare-sleep`。`idempotencyKey` 让崩溃重放不重复写。

## 5. 实现形状 / 部署 / 可选项

```text
samples/memory-mcp/
  server/                 # 实现：Go（推荐，与控制面一致）或 TS；MCP JSON-RPC + REST
    mcp.go / store.go / auth.go / limits.go
  deploy/
    service.yaml          # ClusterIP + 内部 TLS（cert-manager / 静态)
    deployment.yaml
    secret.yaml           # VELA_MEMORY_TOKEN（样例服务签名密钥 + 注入用令牌）
    egress-rule.yaml      # 参考片段：egressRules 追加 memory-mcp SNI 443
  test/                   # 单元 + 集成（内存/临时 PG）
samples/memory-tools/
  index.ts                # createMemoryTools({endpoint}) 返回 4 个适配器工具
  README.md
```

- **迁移**：样例服务自建 schema（`memory_entries` / `memory_collections`），**与 Vela 的控制面/runtime
  迁移无关、不进入 `migrations/`**。
- **本地**：`cd samples/memory-mcp && go run ./server`（内嵌存储）→ 用 `curl -H "Authorization: Bearer ..."`
  打 `/mcp` JSON-RPC。
- **实验室**：部署服务 + 追加 egress 规则 + `ActorTemplate` env 注入端点/令牌 → suspend/resume Actor
  → 真 model 请求里让模型用 `memory.remember`/`memory.recall` 验证（见 `reference-samples.md` §4 模板）。
- **可选性/feature flag**：整件事都是可选的——集成方不装 `memory-tools`、不加 egress 规则，Vela 行为
  与现在完全一致。不新增任何 Vela 能力位/flag。
- **v2 兼容**：纯外部调用，不触碰冻结 wire；`subagent_call`/`pendingInputs`/artifacts 均不涉及。

## 6. 具体子主题

### 6.1 发现与调用

发现是**静态配置**：adapter 启动读 `VELA_MEMORY_ENDPOINT` / `VELA_MEMORY_TOKEN`（点驱动，等价
`VELA_LLM_BASE_URL/VELA_LLM_API_KEY` 的接入风格），启动时不连网（构造阶段无副作用，符合
HarnessAdapter「构造不得连网/读凭证」要求）；`ready()` 时才验证可达。**不做**运行时 MCP 动态发现
（`tool_search` 的 deferred MCP 是未来平台项，本样例不依赖它）。

### 6.2 命名空间

- 主键 `(tenant,agent,aggregate,collection,id)`；`collection` 缺省 `"default"`。
- **conversation 维度**：Vela 租户 API 是 user-less 的，runtime 只见 `(harnessId,aggregateId)`。对齐
  平台现状，样例默认按 `aggregate` 命名空间；「conversation」在 `shared` isolation 下即 runtime 内
  每个 aggregateId 一个 conversation（`runtime/README.md`），无需额外维度。
- **user 维度**：令牌可选 `user` claim，由集成方自己的身份组件（例如 Studio BFF 把终端用户映射为
  aggregateId，或额外签发带 `user` 的令牌）提供。**开放项**：Vela 平台没有把 user 身份传到 Actor；
  如果需要「一 aggregate 多 user 记忆」，必须靠集成方令牌，本样例只预留 `user` claim，不自己发明
  user 身份管线。

### 6.3 挂起/恢复与 multi-agent/subagent

- suspend/resume：记忆在 Actor 外，无状态丢失；工具是短同步调用，不产生 pending，不影响
  `prepare-sleep`。
- `subagent_call`（`call_agent`）：子请求可能是同一 Actor 的 conversation，也可能是 dedicated
  子 Actor；两者持有同一租户令牌（同 template Secret）但 agent/aggregate 不同 → **默认隔离**。父要
  把记忆传给子：参考做法是父把引用写入父作用域，子用同 tenant 令牌但**不同 agent** 读不到 →
  开放项（是否允许同一 tenant 内跨 agent 读，默认关闭）。跨 agent 共享必须显式配置，绝不隐式。

### 6.4 持久 / 过期

append-only `memory_entries` + `expires_at`；过期由服务端惰性 + 周期清理；`forget` 用墓碑
（软删，`GET/搜索`过滤），不做物理立即擦除（与 `artifacts` 的 `deleting` 思想一致，明确「删除≠物理
消失」给集成方）。

## 7. 验收标准 / 测试计划

端到端（实验室，真 Actor + 真 egress）：

1. 让真实 model 用 `memory.remember` 写 1 条 → `memory.recall` 读回同一条（文本逐字节一致）。
2. suspend → resume Actor，再 `memory.recall` 仍能读回（记忆不随 Actor 休眠丢失）。
3. 两个不同 aggregate 的会话分别 `remember`，互不可见（`recall`/`list` 隔离）。
4. 换一个 tenant 令牌（或删 `memory.read` scope）→ 同 actor 工具收到 `401`/无误读。
5. 令牌过期 / 服务不可达 → 工具返回 error 结果，run 不 hang，`prepare-sleep` 仍能在 5s 内成功。
6. `idempotencyKey` 重放进`remember` 不重复写。

测试分层：

- 服务单元：auth（验签/scope/exp/tenant 过滤）、配额、RTLS、过期清理、MCP JSON-RPC 参数严格校验。
- 集成（样例内存/临时 PG + 假适配器工具）：4 工具回归、错误映射、限流。
- 实验室 e2e（手动/脚本）：上 1–6。
- **TCK 不适用**：无 runtime wire 变更；明确写进实现 README 以免误跑 TCK。

失败模式与 runbook：401 令牌失效 → 轮换 Secret 并重启 Actor；503 存储不可用 → 查服务 PG；超限 429 →
 查租户配额；具体交给实现时写 `samples/memory-mcp/README.md`。

## 8. 非目标 / 待决问题

**非目标**：语义/向量检索与 embedding 管线；`forget` 物理擦除与合规保留；跨租户记忆共享；动态 MCP
发现；把记忆内容并入 Vela artifacts/审计；给 runtime 加 MCP client 或 `features.mcp`。

**待决问题（需人工 owner 拍板，不自行选解释）**：

1. **MCP 传输**：采用 Streamable HTTP（当前 MCP 规范推荐）还是先给 stdio/本地？样例选 HTTP 是因其
   天然匹配 Vela 的「每 Actor 网络 + egress SNI」模型，需确认。
2. **user 维度身份管线**：Vela 不把 user 身份传到 Actor；是否需要/如何由集成方签发带 `user` 的
   令牌？（见 §6.2）
3. **跨 agent 共享**：同一 tenant 内是否默认允许跨 agent 读记忆？默认「否」，需要决策。
4. **语义检索**：`memory.search` 参考实现先做关键词；语义检索要不要进样例、用什么 embedding，
   待定。
5. **实现语言**：Go（与控制面一致）还是 TS（与 runtime 一致）？本设计不选，标注为开放项。
6. **`AgentConfigRevision` 扩展**：是否在 `config` schema 增加 `mcpServers` 让记忆端点进 Agent 配置
   （additive 配置 schema，不改 wire）？本样例先用 env；这是可选演进项，需规范 owner 同意。

**已知 gap / 与现状的对齐（不是规范冲突）**：runtime 无 MCP 桥，`tool_search` 只是 deferred 占位；
这是「样例侧装工具」的原因，本设计不把它写成核心能力。