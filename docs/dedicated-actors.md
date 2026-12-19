# Dedicated Actors per aggregate（设计草案）

状态：草案，待评审；不改变 `docs/api-contract.md`（v2）。范围仅控制面与
Substrate 集成，不改 runtime 内部 conversation 语义（见 §1）。

## 1. 目标 / 非目标

- **目标**：给 Agent 增加隔离策略 `isolation_policy ∈ {shared, dedicated}`
  （默认 `shared`，保持现状）。`shared`：所有 aggregate 共享 Agent 的一个
  Actor，actor 内按 `aggregateId` 映射到独立 pi-durable conversation（现有
  实现）。`dedicated`：每个 `(tenantId, agentId, aggregateId)` 拥有一个专属
  Substrate Actor，首次请求懒创建，空闲可 suspend，后续演进到删除。
- **HTTP API 不变**：仍然只有 `aggregateId`，不出现 session/conversation/actor
  命名；`aggregateId` 仍是 DNS-1123 label，默认 `default`。隔离策略属于 Agent
  配置，不是租户请求参数。
- **非目标**：会话/上下文内容跨 Actor 迁移；按请求自动扩缩容；多租户强隔离；
  在 runtime 内实现 Actor 创建；修改 attack surface/网络隔离模型。
- 阶段 1 继续由 dispatcher 用现有 `Submit/Query` 路径对话；runtime 在专属
  Actor 里收到什么 `aggregateId` 就仍按现有规则映射 conversation（通常该
  Actor 只会见到一个值），无需 runtime 改动。

## 2. 命名与标识

- Actor 名必须是 DNS-1123 label（≤63 字符），且在 `(clusterId, atespace)`
  内唯一（`actor_bindings` 已有唯一约束）。
- 确定性派生：`name = "agg-" + hex(sha256(canonical(clusterId, atespace,
  tenantId, agentId, aggregateId)))[:32]`（36 字符，128 bit，抗生日碰撞）。
  输入用带长度前缀的规范编码；散列常量带版本前缀（如 `v1:`），规则一旦
  上线不可改。创建前仍检查 DB/目录冲突，冲突 fail-closed，绝不静默复用。
- **关键耦合**：runtime 的 `server.ts` 用
  `harnessId = ${VELA_HARNESS_PREFIX}:${atespace}/${actorName}`。
  pi-durable 按 `harness_id` 在外部 PostgreSQL 中划分全部持久状态。因此：
  1) actor 名就是 pi-durable 状态主键的一部分；改名等于失联旧状态。
  2) 删除后以同名重建 Actor 会复用同一个 `harnessId`，从而重新挂上旧
     conversation/submission；这是“保留状态”的能力，也是“脏状态复用”的
     风险，必须显式决定。
  3) 从 `shared` 切到 `dedicated`（或反向）会换 harnessId，历史不自动迁移。

## 3. binding 与 UID 问题

现状：`actor_bindings` 不可变（触发器拒绝 UPDATE/DELETE），每个 Agent 一条
（`UNIQUE(agent_id)`），`agent_requests.binding_id` 外键指向它；Dispatcher 和
Reconciler 按 `binding_id` 分组、校验 Actor 上报 UID/Harness。Actor 重建换
UID 会导致 `dispatch deferred`。

建议方案（保留不可变 binding 与请求外键，增量引入聚合级 binding）：

1. `vela.agents` 增加 `isolation_policy text NOT NULL DEFAULT 'shared'`。
2. `vela.actor_bindings` 增加 `aggregate_id text`（NULL 表示 Agent 级/shared
   绑定），把 `UNIQUE(agent_id)` 改为：
   - `UNIQUE(agent_id) WHERE aggregate_id IS NULL`（shared 仍一条）；
   - `UNIQUE(tenant_id, agent_id, aggregate_id) WHERE aggregate_id IS NOT NULL`；
   - `UNIQUE(tenant_id, agent_id, id, harness_id)` 保持不变，复合外键继续生效。
   现有触发器不改：binding 仍不可变；Actor 重建时**新增** binding 行并把
   aggregate 映射指向新 binding，而不是改 UID。
3. 新增 `vela.aggregate_bindings`：`(tenant_id, agent_id, aggregate_id)` PK，
   字段包含 `active_binding_id`（FK→`actor_bindings`）、`state`
   （`provisioning|active|suspended|deleting|failed|retired`）、
   `desired_actor_name`、`last_activity_at`、`last_error`、时间戳。它是
   aggregate→当前 Actor 的权威指针，也是生命周期与并发控制点。
4. API 提交时：`shared` 仍钉 Agent 的 binding；`dedicated` 钉该 aggregate 当前
   active binding 的 `binding_id`。`agent_requests.binding_id/harness_id` 继续
   记录实际路由，请求路由不可变触发器不变；历史请求永久留在旧 binding，新
   请求走新 binding。

影响：旧 FK、Resolver、Dispatcher/Reconciler 分组查询可基本沿用；所有按
`(tenant, agent)` 查单条 binding 的查询（注册、bootstrap）要明确只查
`aggregate_id IS NULL` 的 Agent 级 binding。注册接口仍只注册 Agent 级 Actor；
dedicated binding 由控制面创建。需要迁移（新 migration，Non-destructive），
现有 Agent 默认 `shared`，不影响存量数据。

## 4. 生命周期

### 首个请求（懒创建）

1. API 在 `aggregate_bindings` 上以 `(tenant, agent, aggregate)` 唯一约束插入
   `state=provisioning` 占位行；只有插入成功者（或抢到行锁/租约者）负责创建。
2. provisioner 调 ate-api：`CreateActor`（使用集群 profile 指定的
   ActorTemplate，含 runtime 镜像/env/资源/wakeupProbe）→
   `CreateActorEgressPolicy`（见 §6）→ `ResumeActor`（若 Create 后不是
   RUNNING）→ 通过 router 探活 `/readyz` 和 `/health`，取得真实
   `actor_uid` 与 `harness_id`。
3. 在一个 PG 事务内写入子 `actor_bindings` 行、把 `active_binding_id` 指向它、
   `state=active`；然后插入 `agent_requests`（钉 binding）与 outbox，走现有
   Dispatcher/Relay/Reconciler。
4. **Resume 语义**：v1.1.0 已实测的流程是 create → create egress policy →
   显式 resume。虽然现有 `Inspect` 注释表明 router 连接可能唤醒 Actor，但
   未证明 Create 后可直接依赖自动唤醒；阶段 1 显式 `ResumeActor` 并等待
   ready。空闲 suspend 后由现有 Dispatcher `Ready`/`Inspect` 路径尝试经
   router 唤醒；若 router 未自动 resume，则 Dispatcher 前增加显式
   `ResumeActor` 的受控回退（待集群验证后二选一）。
5. 首个请求在 provision 完成前不写 `agent_requests`；provisioning 失败返回
   503/稍后重试语义，不消耗请求 dispatch 重试次数。

### 空闲回收

- **suspend**：仅当该 binding 没有 `queued/admitted` 请求且超过空闲阈值
  （可配置）时，先调 runtime `POST /prepare-sleep`（有未完成工作时返回 409，
  保持不变），成功后再 `SuspendActor`；保留快照、`aggregate_bindings` 映射
  和 binding UID。UID 在 suspend/resume 中不变（已验证）。新请求到来时由
  现有路径唤醒（或显式 resume 回退），不需要新 binding。
- **delete**：阶段 1 不做自动删除。手动/后续自动删除前必须确认无在途请求，
  将 `aggregate_bindings` 置 `retired`，保留旧 binding 行与历史请求。删除
  Actor **不会删除外部 PG 中 pi-durable 的 harness 数据**；同名重建会复用旧
  harness 状态，若需要干净状态必须换 actor 名（例如 name 加 generation）或
  通过受审计的离线清理 harness 数据（目前没有删 harness 的接口，禁止直接
  手删表）。因为 binding 钉 UID，重建后必须新建 binding 行并切
  `active_binding_id`，旧 queued/admitted 请求留在旧 binding（需明确失败或
  人工处理策略）。

### 并发 / 幂等 / 补偿

- 唯一约束保证每个 aggregate 只有一个 provisioning 行；创建者持行锁或租约
  并带超时，进程崩溃后由 reconciler 接管（`CreateActor` 幂等：AlreadyExists
  时探测现有 Actor 身份再决定接管或失败）。等待者轮询/短退避，不重复创建。
- 失败补偿：若 `CreateActor` 成功但 egress policy/探活失败，记录 `failed` 与
  `last_error`，按退避重试；确认是本流程刚创建且未被映射引用的 Actor 才
  调用 `DeleteActor` 清理，避免误删已有 Actor。探测到的 UID/Harness 与预期
  不一致时 fail-closed 且不写 active 映射。
- 全新请求的 `requestId` 幂等仍由 `(tenant, agent, request_id)` 保证。

### Worker 容量

现有 WorkerPool 每个 worker 只容纳一个 1000m Actor，`replicas: 3` 即最多
3 个并发 Actor（含 Agent 级 Actor）。dedicated 模式 Actor 数 = aggregate 数，
容量必须按“预期活跃 aggregate 数”扩 workerpool `replicas`，并设置每个 Agent
的 dedicated Actor 上限/quota；容量不足表现为 Actor 调度/pending，请求最终
会 `dispatch deferred`，不能当作无限容量。阶段 1 只做人工扩缩容。

## 5. 控制面访问 ate-api

- 增加独立 gRPC client（建议 `control-plane/internal/ateapi`）：mTLS，客户端
  证书复用 projected Pod identity
  （`CONTROL_ACTOR_CLIENT_CERT`，SPIFFE
  `spiffe://cluster.local/ns/vela-control-plane/sa/vela-control-plane`），
  服务端证书用 Service DNS trust bundle
  （`CONTROL_ACTOR_SERVER_CA`），证书每次握手重读。需在 ate-system 安装时
  allowlist 该 SPIFFE ID，并给 api/dispatcher（或独立 provisioner）增加
  到 `ate-system` ate-api 的 443 egress NetworkPolicy。
- 地址：放在 `profiles.json` 的 cluster profile（如
  `ateApiAddr: "api.ate-system.svc:443"`，与 routerAddr 同处配置，不硬编码
  URL/路径到 DB）。建议先集群内 Service + Pod identity；若 ate-api-server
  当前不支持 Pod identity 认证，则退化为受限 ServiceAccount/kubeconfig Secret
  （只授 Actor/EgressPolicy 管理权限），但需先验证。上线前必须确认
  ate-api-server 的实际 Service 名、端口、认证方式与 TLS 证书 SAN（仓库中
  尚无证据；不要假设 `api.ate-system.svc:443` 一定正确）。
- proto 来源：上游 `github.com/agent-substrate/substrate` 的
  `api/ateapi/v1/ateapi.proto`。建议将生成好的 Go 代码 vendor 到本仓库
  （附上游 tag/commit 与生成命令），避免引入整个 substrate module 造成依赖
  漂移；仅在生成阶段用 pinned protoc/buf，不把生成工具作为运行时依赖。

## 6. Egress policy 管理

- 每个新 Actor 单独创建 EgressPolicy，不由其他 Actor 继承（已验证）。
  规则模板来自 Agent/集群级配置：至少包含 PostgreSQL 5432 的**精确 SNI**
  （`pg-direct-tls.vela-runtime.svc.cluster.local`）和 LLM host 的 443 精确
  hostname（当前示例 policy 尚未包含 AgentGateway 443，需要在模板中显式
  增加并验证）。credential（API key）仍通过 ActorTemplate 的 Secret env
  注入，不放进 egress policy。
- 控制面 provisioner 是唯一创建者/更新者（按 actor 名管理 policy）；模板
  版本记录在 mapping/日志中，模板变更时由 reconciler 更新策略并 suspend/
  resume 生效（阶段 1 可先手动生效）。禁止使用通配 `*` 或扩大到未声明 host。

## 7. 运维 / 可观测 / 列出与清理

- Admin 只读接口（不进入租户 API/contract）：列出某 Agent 的
  `aggregate_bindings`（aggregateId、state、actorName、actorUID、bindingId、
  lastActivityAt、lastError），必要时按 tenant/agent/aggregate 过滤；日志/
  metrics 带 tenant/agent/aggregate/binding 标签，不打 prompt。
- Reconciler 扩展：现有按 binding 的查询分组可直接复用；新增租约过期的
  `provisioning` 回收、`failed` 重试（指数退避）、Actor 丢失/UID 漂移标记、
  空闲 suspend 候选（阶段 2）。孤儿 Actor（创建成功但 mapping 未提交）由
  对账清理。故障重试有上限并保留 `last_error`，不静默重建/改 UID。

## 8. 分阶段落地

- **阶段 1（最小可用）**：policy 字段与 schema/migration；确定性命名 +
  `aggregate_bindings` + 子 binding 行；API 同步懒创建（CreateActor +
  egress policy + 显式 resume + 探活）；沿用现有 dispatcher/reconciler，
  不做自动 suspend/delete；手工 suspend/清理；admin 列出；worker 容量手工
  扩容。先选一个小流量 Agent 灰度，现有 Agent 全保持 `shared`。
- **阶段 2**：自动空闲 suspend、provisioning 租约回收/失败补偿自动化、
  egress 模板动态更新、容量告警与 quota。
- **阶段 3**：自动删除与 harness 数据保留策略、删除/重建流程、跨 Actor
  数据清理工具、并发更高场景的 provisioner 独立部署。

## 9. 风险与未决问题

1. 删除后同名 Actor 复用旧 harness 状态，还是要换名得到干净状态？保留多久？
   harness 数据如何安全清理（目前无接口）？
2. ate-api-server 的认证方式、地址、端口、证书 SAN 尚未验证；Pod identity
  是否被接受？不支持时的降级方案取哪个？
3. 首个请求同步 provision 的延迟/失败语义（API 503 vs 入队异步）是否需要
   放宽 `agent_requests.binding_id NOT NULL`？建议先保持同步，观察体验。
4. `shared ↔ dedicated` 切换的历史处理（不迁移？拒绝？新建 Agent？）。
5. 容量：workerpool replicas 与每 Agent aggregate 上限/quota 由谁配置，耗尽
   时是排队还是拒绝？
6. Egress 模板的 host 列表、模型/凭证 owner 与更新流程；是否允许 Agent 级
   自定义 host。
7. 旧 binding/请求在 Actor 删除后的终态策略（继续重试到失败，还是显式
   标记/人工处理）。
8. 命名散列规则版本化与冲突处理；是否需要可读前缀（会占用 63 字符预算）。
