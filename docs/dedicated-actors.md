# Dedicated Actors per aggregate

状态：**阶段 1 已上线，阶段 2 实施完成（分支 `feat/dedicated-phase2`）**
（决策记录 2026-12-19）。不改变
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

- Actor 名必须是 DNS-1123 label（≤63 字符），且在 `(clusterId, atespace)`
  内唯一（`actor_bindings` 已有唯一约束）。
- 确定性派生，只由确定性输入决定（**决策 1 / Q1=A**）。规范编码（长度前缀
  为字节数，`itoa` 为十进制、无符号、无前导零）：

  ```text
  canonical = "v1:" + itoa(len(clusterID)) + ":" + clusterID
            + itoa(len(atespace)) + ":" + atespace
            + itoa(len(tenantID)) + ":" + tenantID
            + itoa(len(agentID)) + ":" + agentID          // uuid 小写字符串
            + itoa(len(aggregateID)) + ":" + aggregateID  // len 为字节数
  name = "agg-" + hex(sha256(canonical))[:32]            // 小写 hex，总长 36
  ```

  名称无版本前缀（`agg-` + 32 hex，共 36 字符），版本前缀在 canonical 的
  `v1:` 里；规则一旦上线不可改（阶段 1 冻结 v1）。创建前仍检查 DB/目录冲突，
  冲突 fail-closed，绝不静默复用。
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
  重建挂回旧 pi-durable 状态。阶段 1 不做自动删除；需要干净状态留待阶段 3
  用 generation 换名（例如把 generation 纳入 canonical/name）。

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
   reconciler 补齐）。
4. API 提交时：`shared` 仍钉 Agent 的 binding；`dedicated` 钉该 aggregate 当前
   active binding 的 `binding_id`。`agent_requests.binding_id/harness_id` 继续
   记录实际路由，请求路由不可变触发器不变；历史请求永久留在旧 binding，新
   请求走新 binding。

影响：旧 FK、Resolver、Dispatcher/Reconciler 分组查询可基本沿用；所有按
`(tenant, agent)` 查单条 binding 的查询（注册、bootstrap）要明确只查
`aggregate_id IS NULL` 的 Agent 级 binding。注册接口仍只注册 Agent 级 Actor；
dedicated binding 由控制面创建。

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
- **delete**：阶段 2 仍不做自动删除（留待阶段 3）。手动/后续自动删除前必须确认无在途请求，
  将 `aggregate_bindings` 置 `retired`，保留旧 binding 行与历史请求。删除
  Actor **不会删除外部 PG 中 pi-durable 的 harness 数据**；同名重建会复用旧
  harness 状态（决策 1），若需要干净状态必须换 actor 名（阶段 3 generation）
  或通过受审计的离线清理 harness 数据（目前没有删 harness 的接口，禁止直接
  手删表）。因为 binding 钉 UID，重建后必须新建 binding 行并切
  `active_binding_id`，旧 queued/admitted 请求留在旧 binding（阶段 1 沿用
  dispatcher 重试到 failed，见 §9.7）。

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

- Admin 只读接口（不进入租户 API/contract）：

  ```
  GET /admin/v1/tenants/:tenantId/agents/:agentId/aggregate-bindings
  → 200 {"aggregateBindings":[
      {tenantId, agentId, aggregateId, state, actorName,
       actorUid?, bindingId?, harnessId?, lastActivityAt?, lastError?,
       createdAt, updatedAt}
    ]}
  ```

  可选字段在尚无对应记录时省略。日志/metrics 带
  tenant/agent/aggregate/binding 标签，不打 prompt。
- Reconciler 扩展（阶段 2 已实现）：保留现有按 binding 的 admitted 请求对账，
  每个 tick 额外执行彼此独立的生命周期任务（单个失败不阻塞其它）：过期
  `provisioning` 租约回收、`failed` 指数退避自动重试、空闲 active 自动 suspend、
  egress 模板漂移更新；单个候选操作都有超时，per-agent 租约/条件更新保证
  幂等。
- 手动清理：确认无在途请求后手动 `kubectl-ate suspend/delete actor`，将
  `aggregate_bindings.state` 置 `suspended`/`retired`（保留旧 binding 行与
  历史请求）。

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
- **阶段 3（剩余）**：自动删除与 harness 数据保留策略、删除/重建流程
  （generation 换名）、跨 Actor 数据清理工具、Actor 丢失/UID 漂移的自动修复
  或标记（当前仅 warn/跳过）、并发更高场景的 provisioner 独立部署。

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
7. **旧 binding/请求终态**：阶段 1 沿用现有 dispatcher 重试语义，旧
   binding/请求继续重试到 `failed`（`actor_failed`），不自动迁移/人工批量
   处理；不阻塞。
8. **命名规则版本化**：阶段 1 先冻结 v1 规则（canonical 带 `v1:` 前缀，name
   无版本前缀 `agg-` + 32 hex）；冲突 fail-closed；是否需要可读前缀留待后续，
   不阻塞。
