# Dedicated Actors per aggregate

状态：**阶段 1 已上线，阶段 2 实施完成（分支 `feat/dedicated-phase2`），阶段 3 实施完成（分支 `feat/dedicated-phase3`）**
（决策记录 2026-12-19；阶段 3 决策记录 2026-12-20）。不改变
`docs/api-contract.md`（v2）的租户 API 语义；范围仅控制面与 Substrate 集成，
不改 runtime 内部 conversation 语义（见 §1）。决策 1–4 已拍板（§9），
ate-api 接入已由 spike 实测验证（§5）。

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

- Actor 名必须是 DNS-1123 label（≤63 字符；本方案固定 36 字符）。阶段 3
  起同一 `(clusterId, atespace)` 允许历史 binding 行复用同名，但**活跃/
  在用**名称仍由注册冲突检查串行化保护（§3）。
- 确定性派生，只由确定性输入决定（**决策 1 / Q1=A**）。规范编码（长度前缀
  为字节数，`itoa` 为十进制、无符号、无前导零）：

  ```text
  # generation <= 1（含缺失/0，归一化为 1）：冻结 v1，与原阶段 1/2 逐字节一致
  canonicalV1 = "v1:" + itoa(len(clusterID)) + ":" + clusterID
              + itoa(len(atespace)) + ":" + atespace
              + itoa(len(tenantID)) + ":" + tenantID
              + itoa(len(agentID)) + ":" + agentID          // uuid 小写字符串
              + itoa(len(aggregateID)) + ":" + aggregateID  // len 为字节数
  name = "agg-" + hex(sha256(canonicalV1))[:32]            // 小写 hex，总长 36

  # generation > 1：阶段 3 generation 命名（v2 版本前缀 + 长度前缀）
  canonicalV2 = "v2:" + itoa(len(clusterID)) + ":" + clusterID
              + itoa(len(atespace)) + ":" + atespace
              + itoa(len(tenantID)) + ":" + tenantID
              + itoa(len(agentID)) + ":" + agentID
              + itoa(len(aggregateID)) + ":" + aggregateID
              + itoa(len("gen")) + ":" + "gen"               // 固定 5 字符 "3:gen"
              + itoa(generation)
  name = "agg-" + hex(sha256(canonicalV2))[:32]            // 小写 hex，总长 36
  ```

  说明：`generation` 字段以字面量 `3:gen` 作为带长度前缀的字段键，后接十进制
  generation（如 generation=2 时为 `...:3:gen2`）；字段位置固定、长度前缀
  无歧义且规则冻结。名称无版本前缀（`agg-` + 32 hex，共 36 字符），版本前缀
  在 canonical 的 `v1:` / `v2:` 里。`generation == 1` 永远走 v1 分支以保持
  存量 aggregate 名称不变；`generation` 存在 `aggregate_bindings.generation`
  （CHECK `>= 1`，默认 1），只有 reset 会 `+1`。创建前仍检查 DB/目录冲突，
  冲突 fail-closed，绝不静默复用。

  固定测试向量（`agentID = 00000000-0000-4000-8000-000000000001`）：

  | clusterID | atespace | tenantID | aggregateID | generation | name |
  | --- | --- | --- | --- | --- | --- |
  | substrate | vela-runtime | acme | default | 1（或 0） | `agg-3397973c390bba2e376ae50b005d4458` |
  | c1 | a | t | team-a | 1 | `agg-55191b1ddc032d715c82a4255459b184` |
  | substrate | vela-runtime | acme | default | 2 | `agg-389a8423c87ea781f0d5e9097e07801a` |
  | c1 | a | t | team-a | 2 | `agg-f8eafb6dfab8b7dff60298d420c80814` |
  | substrate | vela-runtime | acme | default | 3 | `agg-ec63fd2638212805ea3f5d2abd655558` |
- **关键耦合**：runtime 的 `server.ts` 用
  `harnessId = ${VELA_HARNESS_PREFIX}:${atespace}/${actorName}`。
  pi-durable 按 `harness_id` 在外部 PostgreSQL 中划分全部持久状态。因此：
  1) actor 名就是 pi-durable 状态主键的一部分；改名等于失联旧状态。
  2) 删除后以同名重建 Actor 会复用同一个 `harnessId`，从而重新挂上旧
     conversation/submission；这是“保留状态”的能力，也是“脏状态复用”的
     风险。
  3) 从 `shared` 切到 `dedicated`（或反向）会换 harnessId，历史不自动迁移。
- **决策 1 / Q1=A（同名重建复用旧 harness）**：actor 名只由确定性输入派生；
  `harnessId = ${VELA_HARNESS_PREFIX}:${atespace}/${actorName}`；删除后同名
  重建挂回旧 pi-durable 状态。Actor 丢失/UID 漂移自动恢复复用同名（同
  generation）以保留 harness；需要干净状态通过阶段 3 `generation += 1`
  reset 换名（新 Actor、新 harness、旧 binding/历史保留）。

## 3. binding 与 UID 问题

现状：`actor_bindings` 不可变（触发器拒绝 UPDATE/DELETE），每个 Agent 一条
（`UNIQUE(agent_id)`），`agent_requests.binding_id` 外键指向它；Dispatcher 和
Reconciler 按 `binding_id` 分组、校验 Actor 上报 UID/Harness。Actor 重建换
UID 会导致 `dispatch deferred`。

方案（保留不可变 binding 与请求外键，增量引入聚合级 binding），schema **v8**
（migration 008，Non-destructive，存量 Agent 默认 `shared`）：

1. `vela.agents` 增加 `isolation_policy text NOT NULL DEFAULT 'shared'`
   （取值 `shared | dedicated`，DB 约束/校验）。
2. `vela.actor_bindings` 增加 `aggregate_id text`（NULL 表示 Agent 级/shared
   绑定），把 `UNIQUE(agent_id)` 改为两个 partial unique indexes：
   - `UNIQUE(agent_id) WHERE aggregate_id IS NULL`（shared 仍一条）；
   - `UNIQUE(tenant_id, agent_id, aggregate_id) WHERE aggregate_id IS NOT NULL`；
   - `UNIQUE(tenant_id, agent_id, id, harness_id)` 保持不变，复合外键继续生效。
   现有触发器不改：binding 仍不可变；dedicated 每个 aggregate 新增 binding 行
   并切 `active_binding_id`，而不是改 UID。
3. 新增 `vela.aggregate_bindings`：

   ```text
   PRIMARY KEY (tenant_id, agent_id, aggregate_id)
   active_binding_id    uuid NULL, FK → vela.actor_bindings
   desired_actor_name   text NOT NULL
   state                text NOT NULL  -- provisioning | active | suspended | deleting | failed | retired
   lease_owner          text NULL
   lease_expires_at     timestamptz NULL
   last_activity_at     timestamptz NULL
   last_error           text NULL
   created_at           timestamptz NOT NULL
   updated_at           timestamptz NOT NULL
   ```

   它是 aggregate→当前 Actor 的权威指针，也是生命周期、并发控制（租约）与
   失败记录的集中点。阶段 2 的 schema **v9**（migration 009，Non-destructive）
   增加：`retry_count`（默认 0）、`next_retry_at`、`egress_template_hash`、
   `suspended_at`，并为 failed 重试与 provisioning 租约各建 partial index；
   阶段 1 存量行的新列取默认值/NULL（NULL hash 视为 egress 模板漂移，后续由
   reconciler 补齐）。阶段 3 的 schema **v11**（migration 011，Non-destructive）
   增加 `aggregate_bindings.generation integer NOT NULL DEFAULT 1 CHECK
   (generation >= 1)`，并调整 `actor_bindings` 约束以允许不可变历史的追加
   行（见下）。
4. API 提交时：`shared` 仍钉 Agent 的 binding；`dedicated` 钉该 aggregate 当前
   active binding 的 `binding_id`。`agent_requests.binding_id/harness_id` 继续
   记录实际路由，请求路由不可变触发器不变；历史请求永久留在旧 binding，新
   请求走新 binding。

影响：旧 FK、Resolver、Dispatcher/Reconciler 分组查询可基本沿用；所有按
`(tenant, agent)` 查单条 binding 的查询（注册、bootstrap）要明确只查
`aggregate_id IS NULL` 的 Agent 级 binding。注册接口仍只注册 Agent 级 Actor；
dedicated binding 由控制面创建。

### 阶段 3 binding 约束调整与兼容策略（schema v11）

`immutable_binding` 触发器保持不变（binding 仍不可 UPDATE/DELETE，历史行永久
保留），但允许同一 aggregate/同名 Actor 追加新的不可变 binding 行：

- **删除** `UNIQUE (cluster_id, atespace, actor_name)`（约束名
  `actor_bindings_cluster_id_atespace_actor_name_key`）；
- **删除** 阶段 1 partial unique `actor_bindings_agent_aggregate_idx`
  （`(tenant_id, agent_id, aggregate_id) WHERE aggregate_id IS NOT NULL`）；
- **删除** `UNIQUE (harness_id)`（约束名 `actor_bindings_harness_id_key`）：
  Q1 同名重建会复用同一个 `harness_id`，新 binding 行必须能再次 pin 它；
- **保留** `UNIQUE (tenant_id, agent_id, id)`、
  `UNIQUE (tenant_id, agent_id, id, harness_id)`、`UNIQUE (cluster_id,
  actor_uid)` 和 partial unique `(agent_id) WHERE aggregate_id IS NULL`；
- 新增非唯一索引 `actor_bindings_actor_name_idx (cluster_id, atespace,
  actor_name)` 与 `actor_bindings_tenant_agent_aggregate_idx (tenant_id,
  agent_id, aggregate_id)`。

DB 唯一约束移除后，`Store.RegisterAgent` 在事务内用 per-actor 名称 advisory
lock 串行化并执行兼容冲突检查（`ActorNameInUse`），满足以下任一即返回
`ErrConflict` / `409`：

1. 同 `(cluster_id, atespace, actor_name)` 存在 Agent 级 binding
   （`aggregate_id IS NULL`，含 disabled Agent）；
2. 同名的 `aggregate_bindings.desired_actor_name` 处于非
   `retired`/`failed` 状态（provisioning/active/suspended/deleting）；
3. 同名 binding 被某个非 `retired` aggregate 的 `active_binding_id` 引用
   （`failed` 但保留旧 active binding 的恢复窗口也视为在用）。

历史旧 binding 行（以及 `retired`/`failed` mapping）不阻塞同名重新注册或恢复。
`UNIQUE (cluster_id, actor_uid)` 继续保证同一 Actor UID 不会被两个 binding
同时占用（UID 漂移/同名重建必须得到新 UID）。

## 4. 生命周期

### 首个请求（懒创建）

**决策 3 / Q3=A（首个 dedicated 请求同步 provision）**：

1. API 在 `aggregate_bindings` 上以 `(tenant, agent, aggregate)` 唯一约束插入
   `state=provisioning` 占位行并取得租约（`lease_owner`、`lease_expires_at =
   now() + CONTROL_PROVISION_LEASE`）；只有插入成功或抢到租约者负责创建；
   并发同 aggregate 的请求等待占位行（按 `CONTROL_PROVISION_WAIT_POLL` 轮询）。
2. provisioner 调 ate-api（已由 spike 验证，见 §5）：
   `CreateActor`（使用集群 profile 指定的 ActorTemplate，含 runtime
   镜像/env/资源/wakeupProbe）→ `CreateActorEgressPolicy`（规则来自 profile 的
   `egressRules`，见 §6）→ `ResumeActor`（`CreateActor` 后状态为 `SUSPENDED`，
   `ResumeActor` 同步返回 `RUNNING`）。
3. 在一个 PG 事务内写入子 `actor_bindings` 行、把 `active_binding_id` 指向它、
   `state=active`、清除租约；然后插入 `agent_requests`（钉 binding）与
   outbox，走现有 Dispatcher/Relay/Reconciler，返回 `202`。
4. **失败语义**：provision 失败（超时 `CONTROL_PROVISION_TIMEOUT`、容量不足
   `ResourceExhausted`、无权限 `PermissionDenied`、探活失败等）返回
   `503 {"error":"dedicated actor provisioning is unavailable"}`；**不创建
   `agent_requests`**，不消耗 dispatch 重试次数。记录 `state=failed` 与
   `last_error`。客户端可重试，幂等由 `requestId` 保证。
5. **租约接管**：持租约者崩溃后，占位行保留到 `lease_expires_at` 过期；下一次
   同 aggregate 请求（或重试）接管过期租约并重新执行 provision 流程
   （`AlreadyExists` 幂等，见 §5）。
6. **Resume 语义**：v1.1.0 已实测 create → create egress policy → 显式 resume，
   控制面显式 `ResumeActor` 并等待 ready（`ResumeActor` 同步返回 `RUNNING`）。
   阶段 2 不依赖 router 自动唤醒：
   - API `EnsureAggregateBinding` 遇到 `state='suspended'` 且
     `active_binding_id` 非空时，用 `lease_owner/lease_expires_at` 作为
     **resume 租约**（`state` 保持 `suspended` 直到成功/失败），调用
     `ResumeActor(atespace, actorName)` → 校验 UID 与 binding 的 `actor_uid`
     一致（不一致 fail-closed，不写 active）→ `Probe` 校验 UID/Harness 与既有
     binding 一致 → 条件更新 `state='active'`、清租约、`suspended_at=NULL`、
     `last_activity_at=now()`。失败清租约并保持 `suspended`、记录 `last_error`，
     不覆盖 active 映射；resume 不新建 binding 行、不换 UID。并发请求按
     `CONTROL_PROVISION_WAIT_POLL` 轮询等待，超时/失败语义与 provision 一致。
   - Dispatcher 在 dispatch 前对 dedicated binding 检查 aggregate 状态；若
     `suspended` 则调用共享 resume 逻辑再 dispatch。若 DB 仍为 `active` 但
     Actor 已被外部 suspend（条件更新未命中的竞态），`Ready`/`Submit` 失败
     路径会调用强制恢复（`ResumeActor` + `Probe` 校验 UID/Harness）后重试一次；
     仍失败则走既有 dispatch 退避/重试上限，不破坏终态语义。
   - Reconciler 的 failed 自动重试/egress 更新也复用同一套 provision/resume
     校验逻辑。

### 空闲回收

- **自动 suspend（阶段 2）**：Reconciler 周期任务遍历满足以下条件的 active
  aggregate：`active_binding_id` 非空、`COALESCE(last_activity_at, created_at)`
  早于 `now() - CONTROL_IDLE_SUSPEND_AFTER`（默认 `10m`，设为 `0`/`0s` 禁用），
  且该 active binding 没有 `queued/admitted` 请求。处理步骤：
  1. 按 binding 通过 Resolver 取得 Actor client（`ClientForBinding`，复用有界
     LRU 并 pin 住 binding UID/Harness），带 `CONTROL_SUSPEND_PREPARE_TIMEOUT`
     （默认 `5s`）调用 runtime `POST /prepare-sleep`；
  2. `409`（`ErrActorBusy`，有未完成工作）只记 debug 并跳过，不标记 suspended；
  3. `200` 后调用 ate-api `SuspendActor`，校验返回 UID/状态为
     `ACTOR_STATE_SUSPENDED`；
  4. 条件更新 `state='suspended', suspended_at=now(), updated_at=now()`
     （`WHERE state='active' AND active_binding_id=...`）。若条件更新未命中
     （并发恢复/状态已变），Actor 已 suspend 而 DB 可能仍为 active，由
     Dispatcher 失败路径/API 下一次请求的 resume 逻辑恢复一致；
  5. 挂起后保留 binding 行/UID 不变，不删除 Actor；单个候选失败记 warn 继续。
- **provisioning 租约回收与 failed 自动重试**：Reconciler 将
  `state='provisioning'` 且 `lease_expires_at < now()`（或为空）的行回收为
  `failed`，`last_error='provisioning lease expired'`、清租约、
  `retry_count+1` 并设置退避 `next_retry_at`。任何 provision 失败同样写
  `state='failed'`、`retry_count+1`、`next_retry_at=now()+min(base*2^(retry_count-1), max)`
  （`CONTROL_FAILED_RETRY_BASE=30s`、`CONTROL_FAILED_RETRY_MAX=10m`）；
  成功 active 时重置 `retry_count=0, next_retry_at=NULL`。
  Reconciler 自动重试仅取 `retry_count < CONTROL_FAILED_RETRY_MAX_ATTEMPTS`
  （默认 `5`）且已到 `next_retry_at` 的行并复用 provision 流程；达到上限后
  不再自动重试，但客户端新请求仍可立即 claim 触发 provision（API 触发忽略
  `next_retry_at`）。
- **容量告警与 quota**：provision 前在 claim 事务内（per-agent advisory lock）
  检查该 Agent 非 `retired` 的 aggregate 数量；新建或 claim failed/retired 时
  若达到 `CONTROL_DEDICATED_MAX_AGGREGATES_PER_AGENT`（默认 `20`，`0` 表示
  不限制）则返回 quota 错误（API 仍为 503，日志含 `reason=quota_exceeded`），
  不插入 placeholder、不调用 RPC；已有 active/suspended aggregate 直接复用
  不受限。provision/resume 遇到 `ResourceExhausted`（`ErrCapacity`）记录结构化
  日志（tenant_id/agent_id/aggregate_id/actor_name/error/reason=capacity_exhausted），
  `last_error` 保留，不引入外部 metrics 系统。
- **delete / 保留策略（阶段 3 实现）**：配置
  `CONTROL_AGGREGATE_DELETE_AFTER`（默认 `0` 禁用；解析允许 `0`/`0s`，负值
  启动失败）。启用后 Reconciler/Maintainer 周期挑选满足以下条件的候选：
  `state='suspended'` 且 active binding 无 `queued/admitted` 请求，且
  `COALESCE(last_activity_at, suspended_at, updated_at) < now() - 阈值`
  （另包含 `state='deleting'` 的补偿重试行）。处理步骤：
  1. 条件更新 `suspended -> deleting`（`WHERE active_binding_id=...` 且再次
     确认无在途请求；竞态未命中跳过）；
  2. 调 ate-api `DeleteActor(atespace, actorName)`；`NotFound` 容忍并按
     `outcome=not_found` 继续退休；
  3. 成功后条件更新 `state='retired'`、清 `suspended_at`/租约/`last_error`、
     `updated_at=now()`，**保留 `active_binding_id`** 与全部旧 binding 行/历史
     请求用于审计；
  4. 失败（非 NotFound）写入 `last_error` 并保持 `state='deleting'`，下一轮
     补偿重试；指标 `vela_aggregate_delete_total{outcome="success"|"failed"|"not_found"}`，
     审计 `aggregate.delete`。

  删除 Actor **不会删除外部 PG 中 pi-durable 的 harness 数据**；同名（同
  generation）重建会复用旧 harness 状态（决策 1）。需要干净状态必须 reset
  换 generation/actor 名，或通过受审计的离线清理 harness 数据（目前没有删
  harness 的接口，禁止直接手删表）。阶段 3 起旧 binding 上未完成请求在切换
  active binding / actor 丢失 / reset 时显式失败，不再依赖 dispatcher 重试
  到上限。

### Actor 丢失 / UID 漂移检测与恢复（阶段 3）

Reconciler 周期调用 `Maintainer.ReconcileIdentity(ctx, limit)`（独立超时，
单个候选失败不阻塞其他任务；每轮最多 `limit` 个候选）。候选为
`aggregate_bindings.state IN ('active','suspended') AND active_binding_id IS
NOT NULL`，按 `updated_at` 分页上限批量检查；对每个候选：

1. 按 `active_binding_id` 加载 binding（校验 tenant/agent/aggregate/
   actorName 匹配），从 cluster profile 取 ate-api client；
2. 调 `GetActor(atespace, actorName)`：
   - `ErrNotFound` → Actor 丢失：`MarkAggregateBindingLost` 在同一事务内把
     aggregate 置 `state='failed'`、`last_error='actor not found'`、清租约与
     `suspended_at`、`retry_count+1`、`next_retry_at=now()+min(base*2^(retry_count-1), max)`
     （`CONTROL_FAILED_RETRY_BASE=30s`/`CONTROL_FAILED_RETRY_MAX=10m`），并把该
     active binding 上所有 `queued/admitted` 请求置 `failed`，result 为
     `{"status":"actor_failed","reason":"actor_lost"}`，`last_error` 写可读原因
     （UPDATE 触发器自动 NOTIFY SSE）；指标
     `vela_aggregate_lost_total{reason="not_found"}`，审计
     `aggregate.actor_lost`。
   - Actor 返回 UID ≠ binding `actor_uid` → UID 漂移：同样标记 failed
     （`last_error='actor uid drift'`）、退避、失败旧 binding 请求（reason
     `actor_uid_drift`）；指标 `{reason="uid_drift"}`，审计
     `aggregate.uid_drift`。
   - `ACTOR_STATE_SUSPENDED` 是正常状态，不算丢失；只比较 UID/NotFound。
   - `Unavailable`/`PermissionDenied` 等 GetActor 错误仅记录 warn 并跳过本轮，
     **不误标丢失**。
3. 恢复直接复用既有 failed 自动重试流程：Reconciler `RetryFailed` →
   `EnsureAggregateBinding` 认领 failed 行（保留旧 `active_binding_id` 直到
   提交）→ `CreateActor`（**同名**；若外部已重建则 `AlreadyExists` →
   `GetActor` 复用现有新 UID）→ `CreateActorEgressPolicy`（`AlreadyExists`
   容忍）→ `ResumeActor` → `Probe` 校验新 UID/Harness → `CommitAggregateBinding`
   插入**新 binding 行**（同 actor_name/aggregate_id、新 UID、同 harness；旧
   binding 行保留）并切 `active_binding_id`。提交同一事务内把**旧 active
   binding** 上仍 `queued/admitted` 的请求置 `failed`（reason
   `actor_replaced`），避免无限重试。
4. 请求呈现：`agent_requests.result` 的 `actor_failed` 若带 `reason`，
   `GET /v1/requests/:id` 的 `failure` 输出 additive 字段
   `{"kind":"actor_failed","reason":"actor_lost"|"actor_uid_drift"|"actor_replaced"|"aggregate_reset"}`；
   `unanswered`/`unknown_submission` 行为不变。
5. shared Agent 级 binding 仍不可变：不做自动重建；Dispatcher/Resolver 在
   UID/Harness mismatch 时继续 fail-closed/记录诊断，不自动重绑（离线运维仍
   走既有 `actor_bindings.actor_uid` 更新流程，见 README）。

### 手动 retire / reset（阶段 3 admin API）

均需 admin 鉴权，返回 `200 {"aggregateBinding": {...}}`（复用列表视图并
additive 包含 `generation`），校验 aggregate 存在（否则 404）：

- `POST /admin/v1/tenants/:tenantId/agents/:agentId/aggregate-bindings/:aggregateId/retire`
  - 若该 aggregate 仍有 `queued/admitted` 请求（按 tenant/agent/aggregate
    统计）→ `409 {"error":"aggregate has in-flight requests"}`；
  - 已 `retired` 幂等返回 200（跳过 DeleteActor）；
  - 否则调 `DeleteActor(atespace, desiredActorName)`（`NotFound` 容忍；其他
    错误 503 且状态不变），条件置 `state='retired'`、清
    `suspended_at`/租约/`last_error`、`updated_at`，保留 `active_binding_id`
    与历史；审计 `aggregate.retire`（失败也审计）；**不计入**
    `vela_aggregate_delete_total`（该指标只统计自动删除）。
- `POST /admin/v1/tenants/:tenantId/agents/:agentId/aggregate-bindings/:aggregateId/reset`
  - 有 `queued/admitted` 请求 → 反而 409 同上；
  - 删除旧 Actor（存在时；NotFound 容忍，其他错误 503 + reset 失败指标）；
  - 事务内锁定 row：fail 旧 active binding 上竞态遗留的未完成请求
    （reason `aggregate_reset`）；`generation += 1`，用新 generation 重新计算
    `desired_actor_name`，置 `state='retired'`、`active_binding_id=NULL`、
    `suspended_at=NULL`、`last_error=NULL`、清 `lease_owner/lease_expires_at`、
    `retry_count=0`、`next_retry_at=NULL`、`last_activity_at=NULL`、
    `updated_at=now()`；旧 binding 行与历史保留；
  - 下一次同 aggregate 请求由 `EnsureAggregateBinding` 从 `retired` 重新
    provision：新 generation → 新 actor 名 → 新 Actor/新 harness（干净
    pi-durable 状态），新 binding 行，旧行保留；审计 `aggregate.reset`，
    指标 `vela_aggregate_reset_total{outcome="success"|"failed"}`。
- 旧请求失败统一由 Store `FailBindingRequests` 执行（`status IN ('queued',
  'admitted')` → `failed`，写 result/last_error，触发器 NOTIFY SSE）。

### 自动删除 / 保留（阶段 3）

### 并发 / 幂等 / 补偿

- 唯一约束保证每个 aggregate 只有一个 provisioning 行；创建者持租约并带超时
  （`CONTROL_PROVISION_LEASE`），进程崩溃后由下一次请求在租约过期后接管
  （`CreateActor` 幂等：`AlreadyExists` 时 `GetActor` 复用现有 Actor）。
  等待者按 `CONTROL_PROVISION_WAIT_POLL` 轮询/短退避，不重复创建。
- 失败补偿：若 `CreateActor` 成功但 egress policy/探活失败，记录 `failed` 与
  `last_error`，后续请求按流程重试；探测到的 UID/Harness 与预期不一致时
  fail-closed 且不写 active 映射。
- 全新请求的 `requestId` 幂等仍由 `(tenant, agent, request_id)` 保证。

### Worker 容量

现有 WorkerPool 每个 worker 只容纳一个 1000m Actor，`replicas: 3` 即最多
3 个并发 Actor（含 Agent 级 Actor）。dedicated 模式 Actor 数 = 活跃 aggregate
数，容量必须按“预期活跃 aggregate 数”扩 workerpool `replicas`。容量不足时
`CreateActor`/`ResumeActor` 可能返回 `ResourceExhausted`，表现为请求 503 可
重试；不能当作无限容量。阶段 1 只做人工扩缩容，无 quota。

## 5. 控制面访问 ate-api

**决策 2 / Q2：已由 spike 实测验证**（Substrate v1.1.0）：

- **独立 gRPC client**（control-plane 内）：mTLS，客户端证书复用 projected
  Pod identity（`CONTROL_ACTOR_CLIENT_CERT`，默认
  `/run/podidentity.podcert.ate.dev/credential-bundle.pem`，SPIFFE
  `spiffe://cluster.local/ns/vela-control-plane/sa/vela-control-plane`），
  服务端证书用 Service DNS trust bundle（`CONTROL_ACTOR_SERVER_CA`，默认
  `/run/servicedns.podcert.ate.dev/trust-bundle.pem`），证书每次握手重读。
- **连接**：地址 `api.ate-system.svc:443`，TLS ServerName
  `api.ate-system.svc`，gRPC dial target `dns:///api.ate-system.svc:443`，
  load balancing `round_robin`。
- **前置条件**：
  1. namespace `vela-control-plane` 带 label `ate.dev/api-access: "true"`；
  2. NetworkPolicy 允许到 `ate-system` / `app: ate-api-server` 的 TCP 443
     （阶段 2 已给 `allow-api`、`allow-dispatcher`、`allow-reconciler` 全部
     放开；dispatcher 调 resume、reconciler 调 reclaim 重试/空闲 suspend/
     egress 更新）；
  3. atespace `vela-runtime` 的 AccessPolicy 给
     `user:spiffe://cluster.local/ns/vela-control-plane/sa/vela-control-plane`
     授 `editor`；无 AccessPolicy 时 ate-api 返回 `PermissionDenied`。
- **RPC 顺序与语义**：
  `CreateActor → CreateActorEgressPolicy → ResumeActor`。
  `CreateActor` 后 Actor 状态为 `SUSPENDED`；`ResumeActor` 同步返回
  `RUNNING`。`AlreadyExists` 幂等（`GetActor` 复用现有 Actor）。
  `ResourceExhausted` 视为容量不足、可重试。无 AccessPolicy 返回
  `PermissionDenied`。
- **配置**（profile 字段优先于 env）：profile 的
  `ateApiAddr`（`api.ate-system.svc:443`）、`actorTemplate`、`egressRules`
  见 §6；env 默认值：
  - `CONTROL_ATE_API_ADDR` = `api.ate-system.svc:443`
  - `CONTROL_ATE_API_SERVER_NAME` = `api.ate-system.svc`
  - `CONTROL_PROVISION_TIMEOUT` = `60s`
  - `CONTROL_PROVISION_LEASE` = `90s`
  - `CONTROL_PROVISION_WAIT_POLL` = `250ms`
- **proto 来源**：生成代码 vendor 自 `go.ate.dev/substrate` tag `v1.1.0`
  的 `api/ateapi/v1/`（不引入整个 substrate module 作为运行时依赖；记录
  tag/commit 与生成命令）。

## 6. Egress policy 管理

- 每个新 Actor 单独创建 EgressPolicy，不由其他 Actor 继承（已验证）。
  规则模板来自集群 profile 的 `egressRules`（见下），由控制面 provisioner
  作为唯一创建者按 actor 名管理 policy。
- **模板两条规则**（`profiles.json` 的 `egressRules`，字段名精确）：
  1. PostgreSQL 5432 精确 SNI：`pg-direct-tls.vela-runtime.svc.cluster.local`
     / ports `{numbers:[5432]}`；
  2. LLM host 443 精确 hostname：
     `agentgateway-aii.datarangers-onpremise.volces.com` / ports
     `{numbers:[443]}`。

  ```json
  "egressRules": [
    {"tlsPassthrough": {"hostnames": ["pg-direct-tls.vela-runtime.svc.cluster.local"], "ports": {"numbers": [5432]}}},
    {"tlsPassthrough": {"hostnames": ["agentgateway-aii.datarangers-onpremise.volces.com"], "ports": {"numbers": [443]}}}
  ]
  ```

  `runtime/deploy/substrate/egress-policy.json` 与 control-plane profile 模板
  保持一致。
- **动态更新（阶段 2）**：provision 成功写 active 时计算 profile `egressRules`
  的规范化 hash（固定字段/hostname 保序、ports numbers 排序后
  sha256(canonical JSON)）写入 `egress_template_hash`。Reconciler 周期比较
  active/suspended aggregate 的 hash 与当前 cluster profile：
  - running（state=active）：`PrepareSleep`（409 busy 跳过本轮）→ `SuspendActor`
    → `UpdateActorEgressPolicy`（客户端先 `GetActorEgressPolicy` 取 metadata
    UID/version 作为 precondition 做 full replacement；`Aborted`/冲突映射为
    可重试 `ErrUnavailable`）→ `ResumeActor` → `Probe` 校验 UID/Harness →
    条件更新 `egress_template_hash`；不刷新 `last_activity_at`，避免对象永不
    suspend；更新失败时尽量恢复 Actor 运行，下轮重试。
  - suspended：直接 `UpdateActorEgressPolicy` 并更新 hash，不 resume。
  - Actor NotFound 记录 warn 跳过（阶段 3 处理）；hash 为 NULL 的存量行视为
    drift。
- credential（API key）仍通过 ActorTemplate 的 Secret env 注入，不放进
  egress policy。禁止使用通配 `*` 或扩大到未声明 host。

## 7. 运维 / 可观测 / 列出与清理

- Admin 接口（不进入租户 API/contract）：

  ```
  GET  /admin/v1/tenants/:tenantId/agents/:agentId/aggregate-bindings
  POST /admin/v1/tenants/:tenantId/agents/:agentId/aggregate-bindings/:aggregateId/retire
  POST /admin/v1/tenants/:tenantId/agents/:agentId/aggregate-bindings/:aggregateId/reset
  → 200 {"aggregateBindings":[...]}` / 200 {"aggregateBinding":{
      tenantId, agentId, aggregateId, state, actorName, generation,
      actorUid?, bindingId?, harnessId?, lastActivityAt?, lastError?,
      createdAt, updatedAt
    }}
  ```

  可选字段在尚无对应记录时省略；`generation` 为 additive 字段。retire/reset
  的语义、幂等、409/503/404 见 §4。日志/metrics 带 tenant/agent/aggregate/
  binding 标签，不打 prompt。
- Reconciler 扩展（阶段 2/3 已实现）：保留现有按 binding 的 admitted 请求
  对账，每个 tick 额外执行彼此独立的生命周期任务（单个失败不阻塞其它）：过期
  `provisioning` 租约回收、`failed` 指数退避自动重试、空闲 active 自动 suspend、
  egress 模板漂移更新、Actor 丢失/UID 漂移身份对账、空闲 suspended 自动删除
  （`CONTROL_AGGREGATE_DELETE_AFTER`）；单个候选操作都有超时，per-agent 租约/
  条件更新保证幂等。
- 可观测性：新增指标 `vela_aggregate_delete_total{outcome}`、
  `vela_aggregate_reset_total{outcome}`、`vela_aggregate_lost_total{reason}`；
  新增审计事件 `aggregate.retire`、`aggregate.reset`、`aggregate.delete`、
  `aggregate.actor_lost`、`aggregate.uid_drift`。详见
  `docs/observability.md`。
- 清理：优先使用 admin retire/reset；自动删除只删 Substrate Actor 并置
  `retired`，保留 binding/历史，**不会删除外部 PG 的 pi-durable harness 数据**。
  离线清理 harness 数据必须走受审计流程（禁止直接手删表）。紧急情况下仍可
  用 `kubectl-ate delete actor` 配合 admin retire。

## 8. 分阶段落地

- **阶段 2（本分支实施完成）**：
  - schema v9：`retry_count`、`next_retry_at`、`egress_template_hash`、
    `suspended_at` + failed retry / provisioning lease partial indexes；
  - 自动空闲 suspend（`CONTROL_IDLE_SUSPEND_AFTER`，默认 `10m`，`0` 禁用）、
    `prepare-sleep` 409 跳过、条件更新与竞态恢复；
  - provisioning 租约回收、failed 自动重试（指数退避
    `CONTROL_FAILED_RETRY_BASE=30s` / `CONTROL_FAILED_RETRY_MAX=10m` /
    `CONTROL_FAILED_RETRY_MAX_ATTEMPTS=5`），成功重置；
  - per-Agent aggregate quota
    `CONTROL_DEDICATED_MAX_AGGREGATES_PER_AGENT`（默认 `20`，`0` 不限），
    超限 503 + `reason=quota_exceeded`，不写 placeholder/请求；
  - egress 模板 hash 与动态对账更新（active 走 suspend→update→resume→probe，
    suspended 仅 update）；
  - dispatcher/reconciler 接入 ate-api（NetworkPolicy 已放开），Dispatcher
    在 dispatch 前/Ready/Submit 失败时显式 resume；
  - provision/resume 的 `ErrCapacity` 结构化容量告警日志；
  - 新环境变量全部有默认值，见 `control-plane/README.md` 与
    `control-plane/deploy/kubernetes/README.md`。
- **阶段 1（已上线）**：
  - schema v8（migration 008）：`isolation_policy`、`actor_bindings.aggregate_id`
    + partial unique indexes、`aggregate_bindings`（含租约字段）；
  - 确定性命名（§2 v1 规则）+ 子 binding 行；
  - API 同步懒创建（`CreateActor` + `CreateActorEgressPolicy` + 显式
    `ResumeActor` + 探活），失败返回 503 且不写 `agent_requests`；
  - 仅 API 调 ate-api；**dispatcher/reconciler 阶段 1 不调 ate-api**；
  - 沿用现有 dispatcher/reconciler；**不做自动 suspend、不做自动删除、不做
    自动回收**；崩溃占位行由租约过期后下一次请求接管；
  - admin 列出 `aggregate-bindings`；`isolationPolicy` 注册后不可变；
  - worker 容量手工扩容；先选一个小流量 Agent 灰度，现有 Agent 全保持
    `shared`。
- **阶段 3（本分支实施完成）**：
  - schema v11（migration 011）：`aggregate_bindings.generation`（>=1，默认 1）；
    `actor_bindings` 放松同名/同 aggregate/同 harness 唯一约束（保留不可变
    触发器与 `cluster_id, actor_uid` 唯一、Agent 级 partial unique 等），新增
    非唯一查找索引；注册冲突检查保留 409 语义；
  - generation 命名（§2 v2 精确公式 + 固定向量，`generation<=1` 与 v1 逐字节
    一致）；
  - Actor 丢失/UID 漂移检测（GetActor NotFound / UID 不符；SUSPENDED 正常、
    Unavailable 不误标）→ 标记 failed + 旧 binding 未完成请求显式失败
    （`actor_lost`/`actor_uid_drift`）→ 既有 failed 重试同名重建新 UID、
    新 binding 行并切 active（旧行保留，旧请求 `actor_replaced`）；
  - 自动删除/保留策略 `CONTROL_AGGREGATE_DELETE_AFTER`（默认 0 禁用）：
    空闲超阈值 suspended + 无在途请求 → `deleting` → `DeleteActor`
    （NotFound 容忍）→ `retired`，保留 binding/历史；失败保持 `deleting`
    下一轮补偿重试；
  - admin 手动 retire / reset（in-flight 409、404、幂等、generation+1 干净
    重建、旧请求 `aggregate_reset`、审计/指标）；
  - `agent_requests` 失败呈现 additive `failure.reason`；
  - 指标/审计目录与告警示例更新；
  - 剩余限制：外部 PG harness 数据清理仍需离线受审计流程；跨 Actor 数据
    迁移未实现；shared Agent 级 binding 仍不自动重绑；provisioner 独立部署
    留待后续。

## 9. 风险与未决问题

### 已解决（决策记录 2026-12-19）

1. **Q1=A 同名重建复用旧 harness**：actor 名只由确定性输入派生；
   `harnessId = ${VELA_HARNESS_PREFIX}:${atespace}/${actorName}`；删除后同名
   重建挂回旧 pi-durable 状态；阶段 1 不做自动删除；干净状态留待阶段 3 用
   generation 换名。
2. **Q2 已实测验证（spike）**：Pod identity mTLS 接入 ate-api
   `api.ate-system.svc:443`（TLS ServerName `api.ate-system.svc`，
   `dns:///api.ate-system.svc:443` + round_robin）；namespace label
   `ate.dev/api-access: "true"`；egress 到 `ate-system`/`app: ate-api-server`
   443；AccessPolicy 给 control-plane SPIFFE `editor`；
   `CreateActor → CreateActorEgressPolicy → ResumeActor`；`AlreadyExists`
   幂等（`GetActor` 复用）；`ResourceExhausted` 可重试；无 AccessPolicy 返回
   `PermissionDenied`；proto vendor 自 `go.ate.dev/substrate` `v1.1.0`。
3. **Q3=A 首个 dedicated 请求同步 provision**：成功才写 `agent_requests` 并
   返回 202；失败返回 503
   `{"error":"dedicated actor provisioning is unavailable"}`（不写请求、不
   消耗 dispatch 重试）；并发同 aggregate 等待占位行；客户端重试幂等。
4. **Q4=A `isolationPolicy` 注册后不可变**：`PATCH
   /admin/v1/tenants/:tenantId/agents/:agentId` 带 `isolationPolicy` 返回 409
   `{"error":"isolationPolicy is immutable after registration"}`；切换需新建
   Agent。

### 保留（阶段 1 采用默认值 / 不阻塞）

5. **容量**：workerpool `replicas` 与每 Agent aggregate 上限/quota 由谁配置、
   耗尽时排队还是拒绝。阶段 1 采用默认值：人工扩 `replicas`，无 per-Agent
   quota；容量不足时 `CreateActor`/`ResumeActor` 返回 `ResourceExhausted` →
   请求 503 可重试（不排队）。
6. **Egress 模板**：host 列表、模型/凭证 owner 与更新流程、是否允许 Agent 级
   自定义 host。阶段 1 模板固定为两条规则（PG 5432 SNI + LLM host 443），由
   control-plane profile `egressRules` 提供，不支持 Agent 级自定义 host；更新
   走改 profile/发版，不阻塞。
7. **旧 binding/请求终态（阶段 3 已收口）**：阶段 1/2 旧请求依赖 dispatcher
   重试到上限；阶段 3 起切换 active binding（`actor_replaced`）、检测到
   Actor 丢失/UID 漂移（`actor_lost`/`actor_uid_drift`）或 reset
   （`aggregate_reset`）时，同一事务内把旧 binding 上 `queued/admitted`
   请求显式置 `failed`，避免无限重试。
8. **命名规则版本化（阶段 3 已扩展）**：v1（generation<=1）冻结不变；v2
   （generation>1）带 `v2:` 前缀与长度前缀的 generation 字段（§2 固定向量）；
   冲突 fail-closed。
9. **阶段 3 保留限制**：
   - 外部 PG 中 pi-durable harness 数据不做自动删除（删 Actor 不等于删状态），
     需要离线受审计清理流程；
   - reset 后旧 harness 数据仍保留在外部 PG，新 generation 使用全新名字/
     harness，不迁移旧会话内容；
   - shared Agent 级 binding 的 UID 漂移/丢失不自动重建（仍 fail-closed +
     运维更新）；只有 dedicated aggregate 自动恢复；
   - 身份对账按 `ListIdentityCandidates` 每轮上限批量检查，规模很大时需调大
     limit / 增加轮转策略（当前按 `updated_at` 排序）；
   - provisioner 仍是 API/Dispatcher/Reconciler 进程内组件，未独立部署。
