# 控制面「等待外部事件」状态机（设计稿，批次 3.1）

状态：**已拍板，待实现**（2026-12-21，决策见 §10）。实现见批次 4.3 / 4.4；子调用编排细节（预算、扇出）在批次 5.1 落地。

依据：`docs/runtime-protocol-v2.md` §4.1–4.7、§10.2、§11（已拍板 A/F/G/H）；租户契约
`docs/api-contract.md` §2、§7；Actor 生命周期 `docs/dedicated-actors.md`。本文**不修改**任何 wire 协议，
只定义控制面内部状态机、表结构与租户 API 的 additive 扩展。与规范冲突处已在 §10 拍板，所需规范修订列在 §10.2。

## 1. 目标与范围

一个通用的**等待（wait）**原语，统一承载：

| 来源 | 例子 | 谁产生 wait | 谁解决 | 解决后做什么 |
| --- | --- | --- | --- | --- |
| runtime pending `tool_approval` / `tool_recovery` / `clarification` / `custom` | 审批或恢复 `bash` | reconciler 观测到 runtime `pendingInputs` | 租户（API / Console） | 投递 runtime `/input` |
| runtime pending `subagent_call` | `call_agent` | 同上 | 子请求终态 | 投递 `/input kind:result\|error` |
| runtime pending `event` | `wait_for_event` webhook / timer | 同上 | 事件入口 / 定时器 | 投递 `/input kind:result\|error` |
| 任意 wait 超时（F） | 审批 24h 未处理 | — | 定时扫描 | 投递 `/input kind:error code:expired` |
| `AgentConfigRevision` `pending_approval`（4.7） | 发布新配置需审批 | 控制面 | admin（非创建者；本批不建 wait，Q18） | 激活 revision |
| Policy Hook `pending`（4.8） | `request.input` 需二次确认 | 控制面 | Policy 回调 | 继续被拦截的动作 |

状态机、持久化、超时、幂等、审计、多副本并发**只实现一次**；各来源只是不同的 `subject` + 解决处理器。

**不在本文**：runtime 侧 durable pending 与休眠（3.2）；子调用的预算下传与扇出配额细节（5.1）；
callbackUrl（5.2，见 `docs/callbacks.md`）；Policy Hook 的 webhook 报文细节（4.8，须满足 Q17）。本文只为它们预留挂点。

## 2. 现状约束（实测，决定设计）

1. 请求状态只有 `queued|admitted|completed|failed`，租户契约写明「there are no other states」
   （`api-contract.md` §2；`migrations/005_drop_legacy.sql`）。
2. 结果观测靠 reconciler 每 `CONTROL_RECONCILE_INTERVAL`（默认 1s）轮询 runtime `GET /submissions/:id`；
   连续 3 次 unknown submission → `failed(unknown_submission)`（`internal/worker/reconciler.go:117-204`）。
3. 空闲休眠只针对 dedicated aggregate；`ListIdleActive` 排除任何 `queued|admitted` 请求
   （`queries/aggregate_bindings.sql:202-212`），runtime `prepare-sleep` 是第二道闸（409 → `ErrActorBusy`）。
   shared Agent 不休眠。
4. 多副本：outbox 用 `FOR UPDATE SKIP LOCKED`，没有 leader 选举；LISTEN/NOTIFY（`vela_requests`）
   驱动 SSE，带轮询兜底（`internal/store/notify.go`）。
5. 审计是结构化 `slog`（`internal/audit/audit.go`），无审计表。
6. `agent_requests` 有 `protect_request_route` 触发器保护路由/载荷列不可变（`003_pinned_routes.sql:19-29`）。
7. Policy Hook / ConfigRevision 尚无任何实现。

直接后果（必须在 4.4 一并修）：

- **R1**：若允许挂起态休眠而 reconciler 照旧轮询，会唤醒 Actor 或把休眠误判成 unknown submission
  失败。reconciler 必须跳过「已休眠且全部在等待」的请求（§6）。
- **R2**：`ListIdleActive` 必须放宽为「无 queued，且所有 admitted 请求都处于等待」（§6）。
- **R3**：请求状态不能新增 `interrupted`（见 §10 Q1），等待态只能以 additive 字段暴露。

## 3. 数据模型

### 3.1 `vela.request_waits`（新表）

一行 = 一个需要外部世界解决的等待。runtime pending 是最主要的来源，以 `(request_uuid, pending_id)`
唯一，保证 reconciler 重复观测幂等。

```sql
-- 014_request_waits.sql（草案，不要放进 migrations/，实现时由 4.4 新增）
CREATE TABLE vela.request_waits (
    id                uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id         text NOT NULL,
    agent_id          uuid NOT NULL,
    subject_type      text NOT NULL CHECK (subject_type IN ('submission_input','config_revision','policy_decision')),
    request_uuid      uuid NULL,              -- submission_input 必填；FK 见表尾（租户限定）
    subject_ref       text NULL,              -- config_revision: revision id；policy_decision: 被拦截动作 id
    submission_id     bigint NULL,            -- 观测时的 actorSubmissionId
    pending_id        text NULL,              -- runtime pendingInputs[].id
    kind              text NOT NULL,          -- tool_approval|tool_recovery|clarification|subagent_call|event|custom|config_approval|policy
    name              text NULL,              -- 工具名 / call_agent / wait_for_event
    call_id           text NULL,
    display           jsonb NULL,             -- 展示快照（§3.3），有界 16 KiB
    route             jsonb NULL,             -- 路由键：{agent} / {source,key} / {source:"timer",at}
    state             text NOT NULL CHECK (state IN ('open','resolved','delivering','accepted','void')),
    deadline_at       timestamptz NOT NULL,   -- min(创建+TTL(kind), runtime expiresAt, timer at)
    resolution_kind   text NULL,              -- approve|reject|message|result|error|custom|activate|allow|deny
    resolution_source text NULL CHECK (resolution_source IN ('user','subagent','event','timer','timeout','policy','cancel','runtime')),
    resolution        jsonb NULL,             -- 待投递载荷；wait 离开 runtime 列表或请求终态后才清空（I4）
    resolution_key    text NULL,              -- 解决方的幂等键（租户 idempotencyKey 等）
    resolution_hash   text NULL,              -- 摘要(kind,target,payload)，判定同 key 不同载荷 → 409；永久保留
    resolved_by       text NULL,              -- api key id / console session / child request id
    child_request_id  uuid NULL,              -- subagent_call 派生的子请求
    delivery_attempts integer NOT NULL DEFAULT 0,
    next_attempt_at   timestamptz NULL,
    claim_gen         bigint NOT NULL DEFAULT 0,  -- 每次领取 +1；所有投递结果写回以它为栅栏（§8）
    lease_owner       text NULL,
    lease_expires_at  timestamptz NULL,
    last_error        text NULL,
    created_at        timestamptz NOT NULL DEFAULT clock_timestamp(),
    updated_at        timestamptz NOT NULL DEFAULT clock_timestamp(),
    resolved_at       timestamptz NULL,
    accepted_at       timestamptz NULL,       -- runtime 202 受理（不等于已被 run 消费）
    cleared_at        timestamptz NULL,       -- runtime 不再列出 → 清空 resolution/display.arguments
    CHECK (subject_type <> 'submission_input'
           OR (request_uuid IS NOT NULL AND pending_id IS NOT NULL AND submission_id IS NOT NULL)),
    CHECK (subject_type <> 'policy_decision' OR request_uuid IS NOT NULL OR subject_ref IS NOT NULL),
    CHECK (state = 'open' OR state = 'void' OR resolution_kind IS NOT NULL),
    FOREIGN KEY (tenant_id, agent_id) REFERENCES vela.agents (tenant_id, id),
    -- 租户/Agent 一致性：wait 只能指向同租户同 Agent 的请求（需下方 agent_requests 新唯一键）
    FOREIGN KEY (tenant_id, agent_id, request_uuid)
        REFERENCES vela.agent_requests (tenant_id, agent_id, id) ON DELETE CASCADE,
    -- 子请求可在别的 Agent，但必须同租户
    FOREIGN KEY (tenant_id, child_request_id) REFERENCES vela.agent_requests (tenant_id, id)
);
CREATE UNIQUE INDEX request_waits_pending_uq ON vela.request_waits (request_uuid, pending_id)
    WHERE subject_type = 'submission_input';
CREATE INDEX request_waits_open_deadline ON vela.request_waits (deadline_at) WHERE state = 'open';
CREATE INDEX request_waits_delivery ON vela.request_waits (next_attempt_at)
    WHERE state IN ('resolved','delivering');
CREATE UNIQUE INDEX request_waits_receipt_uq ON vela.request_waits (request_uuid, resolution_key)
    WHERE resolution_key IS NOT NULL;     -- 租户重试先查收据（§5.1），与 wait 当前 state 无关
CREATE INDEX request_waits_event_key ON vela.request_waits (tenant_id, (route->>'key'))
    WHERE state = 'open' AND kind = 'event';
CREATE INDEX request_waits_request ON vela.request_waits (request_uuid, state);
CREATE UNIQUE INDEX request_waits_child_uq ON vela.request_waits (child_request_id)
    WHERE child_request_id IS NOT NULL;
```

### 3.2 `vela.agent_requests` 增列（调用树 + 观测态）

```sql
-- 供 request_waits / 调用树做租户限定 FK（id 已是 PK，以下唯一键只为复合 FK 服务）
ALTER TABLE vela.agent_requests
    ADD CONSTRAINT requests_tenant_id_key UNIQUE (tenant_id, id),
    ADD CONSTRAINT requests_tenant_agent_id_key UNIQUE (tenant_id, agent_id, id);
ALTER TABLE vela.agent_requests
    ADD COLUMN origin            text NOT NULL DEFAULT 'tenant' CHECK (origin IN ('tenant','subagent')),
    ADD COLUMN parent_request_id uuid NULL,
    ADD COLUMN root_request_id   uuid NULL,          -- 根请求 = 自己时为 NULL
    ADD COLUMN parent_wait_id    uuid NULL REFERENCES vela.request_waits(id),
    ADD COLUMN call_depth        integer NOT NULL DEFAULT 0 CHECK (call_depth >= 0),
    ADD COLUMN call_path         uuid[] NOT NULL DEFAULT '{}',  -- 祖先 agent_id 链，环检测
    ADD COLUMN runtime_state     text NULL,          -- 最近一次应用的 GET `state`（v2 §4.1，终态不写）
    ADD COLUMN runtime_observed_at timestamptz NULL, -- 最近应用观测的发出时间（DB 时钟），乱序观测丢弃（I4）
    ADD COLUMN observed_seq      bigint NULL,        -- 已废弃（2026-12-22 决策 Q11），不再读写
    ADD COLUMN cancel_requested_at timestamptz NULL, -- 持久化的取消意图（§5.2、§5.4）
    ADD COLUMN cancel_reason     text NULL,
    ADD CONSTRAINT requests_parent_fk FOREIGN KEY (tenant_id, parent_request_id)
        REFERENCES vela.agent_requests (tenant_id, id),
    ADD CONSTRAINT requests_root_fk FOREIGN KEY (tenant_id, root_request_id)
        REFERENCES vela.agent_requests (tenant_id, id),
    ADD CONSTRAINT requests_subagent_shape CHECK (
        (origin = 'tenant'   AND parent_request_id IS NULL AND parent_wait_id IS NULL AND call_depth = 0) OR
        (origin = 'subagent' AND parent_request_id IS NOT NULL AND parent_wait_id IS NOT NULL
                             AND root_request_id IS NOT NULL AND call_depth > 0));
CREATE UNIQUE INDEX agent_requests_parent_wait_uq ON vela.agent_requests (parent_wait_id)
    WHERE parent_wait_id IS NOT NULL;               -- 子请求的真实身份 = 父 wait
CREATE INDEX agent_requests_parent ON vela.agent_requests (parent_request_id) WHERE parent_request_id IS NOT NULL;
CREATE INDEX agent_requests_cancel ON vela.agent_requests (cancel_requested_at)
    WHERE cancel_requested_at IS NOT NULL AND status IN ('queued','admitted');
-- protect_request_route：CREATE OR REPLACE 时保留 003 的全部既有检查，再追加
-- origin / parent_request_id / root_request_id / parent_wait_id / call_depth / call_path 不可变；
-- cancel_requested_at 只允许 NULL → 非 NULL。
```

`request_waits` 与 `agent_requests` 互相引用：迁移中先建 `request_waits`（不含
`agent_requests` 新唯一键上的 FK），再 `ALTER` 请求表，最后 `ALTER TABLE request_waits ADD CONSTRAINT …`
补两条复合 FK。上面分开写只为可读。

`runtime_state` 只是缓存，权威在 runtime；它服务于 R1/R2 的 SQL 判定，避免为判定而唤醒 Actor。
它**只**取自 runtime `GET` 的 `state`（v2 §4.1，非终态时返回），控制面不因「看到 pending」自行推断为
`interrupted`（`interrupted` 是否意味着「没有任何工具在执行」见 Q9）。`GET` 未返回 `state` 时写 `NULL`
（未知），空闲判定按「非 interrupted」处理。

### 3.3 展示快照 `display`

`GET /v1/requests/:id` 需要在 Actor 休眠时也能显示待审批内容（审批人要看到 `bash` 的命令）。
`display` 存 runtime `pendingInputs[]` 元素的中立字段（`id/kind/callId/name/arguments/summary/createdAt/expiresAt`），
`arguments` 已由协议限制 8 KiB。它是**数据库字段，不进审计日志**。
注意 v2 §11 写的是「durable 登记只存于 runtime 状态存储」，控制面镜像 `arguments` 与 `resolution`
原文**与该句字面冲突**；已拍板修订 §11 允许在 wait 生命周期内存储（§10 Q2）。`cleared_at` 时清空 `display.arguments` 与 `resolution`，所有终态路径（accepted
后消失、void、请求终态、cancel）都必须走同一个清理函数。

## 4. 状态机

```text
            reconciler 观测 / 控制面创建
                       │
                       ▼
   ┌──────────────── open ───────────────┐
   │  解决（user/subagent/event/timer/    │ 请求终态 / runtime 侧已消失且未解决 / cancel
   │  timeout/policy），首写胜出          │
   ▼                                      ▼
resolved ──领取(claim_gen++)──▶ delivering ──runtime 202──▶ accepted ──runtime 不再列出──▶ (cleared)
   ▲                     │                                                       void
   └──可重试失败、退避──┘   不可重试 → void + 请求取消意图（§5.4）
```

| 迁移 | 条件 | 原子动作（同一事务） |
| --- | --- | --- |
| ∅ → `open` | reconciler 应用一次**发出时间晚于** `runtime_observed_at` 的观测（I4），看到新 pending id | 先 `SELECT … FOR UPDATE` 锁请求行并复核 `status='admitted'`、`actor_submission_id` 一致、`cancel_requested_at IS NULL`，否则丢弃观测；`INSERT … ON CONFLICT DO NOTHING`；计算 `deadline_at`；`subagent_call` 同时派生子请求（§5.2）；审计 `request.wait.open` |
| `open` → `resolved` | 任一解决源 | `UPDATE … WHERE state='open'`（首写胜出）；写 `resolution*`、`next_attempt_at=now()`；审计 `request.input`（来源） |
| 同 key 重放 | 租户输入收据 `(request_uuid, idempotency_key)` 已存在（§5.1） | **不看 wait 当前 state**：同 hash → 返回原结果；不同 hash → `409 idempotency key conflict` |
| 不同 key 解决非 `open` | 已被其他源解决 | `409 input already resolved` |
| `resolved` → `delivering` | 投递器或内联投递，同一领取函数 `FOR UPDATE SKIP LOCKED`（按条领取/续租，慢条目不会拖过后续条目的租约） | `claim_gen++`，写租约；回收过期 `delivering` 租约时 `delivery_attempts++`（有界） |
| `delivering` → `accepted` | runtime `202`（或同 key 重放返回的同一 `inputId`） | `UPDATE … WHERE claim_gen=$gen AND state='delivering'`；写 `accepted_at`，**保留** `resolution`；同事务把请求 `runtime_state` 置 `NULL`、`runtime_observed_at` 推进到当前 DB 时间（I4，使受理前发出的旧观测失效） |
| `delivering` → `resolved` | 可重试失败（网络、503、唤醒中、409 但无法证明已受理） | 同样以 `claim_gen` 为栅栏；`delivery_attempts++`，指数退避。409 先经 runtime `GET /submissions/:id` 检查目标 pending：仍在 → 继续有界退避、**不因达到最大尝试次数而 void/cancel**；GET 失败按可重试；目标已从 `pendingInputs` 消失 → 见下一条 |
| `resolved/delivering` → `open` | `resolution_source='user'` 的决策被 runtime 以 `400`（形状 / 改参不支持）或 `413` 拒绝（立即投递或后台投递均同） | 以 `claim_gen` 为栅栏；撤销 resolution，写 `last_rejection`；该 key 的收据记为 rejected（§5.1）。租户可换新 key 重新决策（Q12） |
| `open/resolved/delivering` → `void` | 请求终态；runtime 已不再列出该 pending 且我方仍 `open`（adapter 自行过期，记 `resolution_source='runtime'`）；target 404 / 409 校验发现 pending 已消失（清理但**不写取消意图**，请求继续）；投递永久失败（submission 404 / 501 / harness 不一致 / 超过重试上限；以及**非** `user` 来源的 400 / 413）→ 清理并写 `cancel_reason='wait_delivery_failed'`；cancel | 永久失败路径保留原 `resolution_source`；清理（§3.3）。请求健康时只清 wait，不置 `cancel_requested_at`。同事务把关联的未终结租户收据收敛（§5.1 第 7 条） |
| `accepted`/`void` → cleared | runtime 不再列出该 pending，或请求终态 | 清空 `resolution`、`display.arguments`，写 `cleared_at`；行保留以作收据 |

不变量：

- **I1 首写胜出**：一条 wait 只有一个 resolution，所有来源竞争同一个 `WHERE state='open'` 条件更新。
  超时与人工审批同时到达时，谁先提交谁生效，另一方得到 `409 input already resolved`。
- **I2 投递幂等**：投递给 runtime 的 `idempotencyKey` 固定为 `cpw:<wait.id>`，与重试次数、副本无关；
  runtime 按 `(submissionId, idempotencyKey)` 去重（v2 §4.2），因此「至少一次投递」安全。
  租户的 `idempotencyKey` 只用于控制面侧去重（`resolution_key`），不透传。只有 `202`（含重放 `202`）
  算受理；`409` 一律不算，按可重试处理直到 runtime 返回确定结果或 pending 消失。
- **I3 先落库后投递**：解决先持久化再异步投递，控制面重启、Actor 休眠都不丢决策。
- **I4 runtime 是权威，观测有序**：wait 表是镜像 + 待投递队列。runtime `GET` 不提供跨轮询的序号
  （progress `seq` 只在单条流内单调，v2 §4.1），观测顺序由控制面自己的 DB 时钟决定：
  - **发出时间**：reconciler 在加载候选请求的同一查询里取 `clock_timestamp()` 作为本批观测的
    `issued_at`。它早于 `GET` 实际发出，只会让观测显得更旧（偏保守），不会让旧观测冒充新观测；
    各副本共用 DB 时钟，不受本机时钟漂移影响。
  - **单调应用**：在锁请求行的事务内，仅当 `issued_at > runtime_observed_at`（或后者为 `NULL`）时
    应用，并把 `runtime_observed_at` 推进到 `issued_at`；否则整批丢弃。
  - **「已消失」判定**：只有 `issued_at` 晚于该 wait 的 `created_at` 时，「runtime 未列出」才可导致
    `open → void` 或 `accepted/void → cleared`，防止 pending 登记之前发出的轮询误清新 wait。
  - **受理后**：`delivering → accepted` 同事务推进 `runtime_observed_at`（见上表），受理前发出的
    `state:"interrupted"` 观测不会再让请求被判空闲。

  对账：新增 → `open`；runtime 已消失且我方
  `open` → `void`；我方 `accepted` 而 runtime 仍列出 → **不重投**（受理 ≠ 消费，run 可能等「全部齐」才
  继续），仅在超过 `CONTROL_WAIT_ACCEPT_STALL`（默认 10m）后告警并以原 `resolution`（未清空）同 key
  重投一次核对。`resolution` 在 cleared 前永不清空，所以任何重投都有原文。
- **I5 租户隔离**：FK 保证 wait / 子请求 / 父请求同租户；所有查询带 `(tenant_id, agent_id)`；
  事件路由按 `tenant_id` 限定。
- **I6 单一终态出口**：所有把请求置 `completed|failed` 的写入方（reconciler、dispatcher 失败、binding
  丢失、取消器）都调用同一个 `SettleRequest(tx, …)`，它在同一事务内：void/清理本请求的 wait、把
  结果写回父 wait（若有）、给所有未终态子请求置取消意图。

## 5. 各来源的解决方式

### 5.1 租户输入（`tool_approval` / `tool_recovery` / `clarification` / `custom`）

`POST /v1/requests/:id/input`（v2 §4.3，additive）：

1. **先查收据**：租户输入收据（独立表，`(request_uuid, idempotency_key)` 唯一，一个 key 一行、不被
   后续 key 覆盖；target 决策关联 `wait_id`）已有记录 → 同 hash 原样返回之前的响应（含被拒的状态码与
   错误），不同 hash → `409 idempotency key conflict`。这一步在任何 wait 状态检查之前，保证成功或失败后
   的重试都得到原结果，即使 wait 已 void/cleared、请求已终态。被拒后须换新 key 重试（Q12）。
2. 校验：`kind ∈ {approve,reject,message}`，`result|error` → `403`；`target` 必须是本请求的
   `submission_input` wait（不存在 → `404`，非 `open` → `409 input already resolved`）；`kind` 与 wait
   `kind` 不匹配 → `400`。`tool_recovery` 的 `approve` 只接受 `{}`，带 `arguments` 在 wait 校验时返回
   `400`。`tool_approval` 是否支持改参仍由 runtime 投递结果决定（见 §10 Q3）。
3. Policy Hook（4.8，Q17）：`event:"request.input"`；请求体带控制面计算的 `permissionDelta`；
   `deny` → `403`；调用失败 → fail-closed；`pending` → 建一条 `policy_decision` wait 挡住本次输入，
   输入本身暂存为该 wait 的 `resolution`，Policy 放行后才对原 wait 执行 `open→resolved`。
4. 条件更新 `open→resolved`（`resolution_source='user'`）。
5. **投递**：调用与投递器相同的领取函数（§4，`claim_gen` 栅栏）；Actor 已唤醒则当场投递一次（短超时）。
   - runtime `202` → 返回 `202 {"requestId","inputId":<wait.id>,"accepted":true}`（与 v2 §4.3 一致）；
   - runtime `400`/`413`（形状 / 改参不支持 / 过大）→ wait 回到 `open`（撤销本次 resolution、保留收据为
     失败），原样返回该 `4xx`；
   - 永久失败（submission `404`、`501`、harness 不一致）→ 按 §5.4 void + 请求取消意图，原样返回；
   - 目标已消失（`404 pending input not found`，或 `409` 经 `GET` 校验 pending 已不在）→ 只清理 wait，
     返回 `409 input already resolved`；无法证明的 `409` 按可重试处理，返回 `202 delivery:"queued"`；
   - 唤醒中 / 网络失败 → `202 {…,"delivery":"queued"}`，交给投递器；之后若 runtime 拒绝，wait 回到
     `open` 并在请求对象 `pendingInputs[].lastRejection` 暴露原因（SSE 推送，§10 Q3）。
6. 不带 `target` 的 `message`（v2 §6 排队注入）不是 wait 解决，没有 wait 行承载重试状态，因此以租户
   输入收据（`wait_id IS NULL`）作为**持久队列**（Q13），不在租户 HTTP 请求内同步唤醒 Actor：
   - 领取 / 租约 / `claim_gen` 栅栏与 wait 投递相同；runtime 幂等键固定为 `cpi:<receipt.id>`；
   - **按序**：同一请求同一时刻至多一条 message 在投递，按收据 `created_at` 顺序领取；立即投递只在
     该请求没有更早的 `queued`/`delivering` message 时进行，否则直接返回 `202 delivery:"queued"`
     （v2 §6「按队列顺序消费」）；
   - 请求尚未拿到 `actor_submission_id` 时排队，不拒绝；
   - 请求终态时只把 `queued` 收据收敛为 rejected（`409`）；`delivering` 收据由其栅栏写回决定结果。
7. **收据与 wait 一致**：任何使 wait 离开 `resolved/delivering` 的写入（accept / reopen / void / cleared，
   含结算、取消、超时、清理路径）在同一事务内把关联的未终结收据收敛到对应结果。runtime 已返回 `202`
   而写回栅栏失效（wait 已被其他路径推进）时，收据仍记为 accepted，不得停留在 `delivering`。

### 5.2 子调用（`subagent_call`）

wait 进入 `open` 的同一事务内完成派发，不另起异步步骤：

1. 解析别名（H）：只查调用方 Agent 当前 active revision 的别名表（Q18，无过渡白名单）。
   无 active revision 或别名不在表内 → 直接 `open→resolved(error, code:"forbidden")`。
2. 环/深度：目标 `agent_id ∈ parent.call_path ∪ {parent.agent_id}` → `error cycle`；
   `call_depth+1 > MaxCallDepth`（默认 5）→ `error depth_exceeded`。扇出与预算由 5.1 补充，
   本文只预留 `error code:"budget_exceeded"`。
3. 插入子请求：`origin='subagent'`，`request_id = "sub:" + parent_wait.id`；**子请求身份是
   `parent_wait_id`**（唯一索引），`request_id` 只是展示用。`INSERT … ON CONFLICT (parent_wait_id) DO NOTHING`
   后读回校验 lineage；若 `request_id` 撞上租户自建的同名请求（`requests_agent_key`），**不复用**，
   改用 `"sub:" + parent_wait.id + ":" + 随机后缀` 重试（`/v1` 不保留该前缀，§10 Q10）。
   `parent_request_id / root_request_id / parent_wait_id / call_depth / call_path` 写死；`aggregate_id`
   取值见 §10 Q4。走既有 outbox → dispatcher 路径。
4. wait 写 `child_request_id`，保持 `open`。
5. **子请求终态**：经 I6 `SettleRequest`，在子请求置 `completed|failed` 的同一事务内对父 wait
   `open→resolved`：`completed` → `result {output: answer, usage?, artifacts?}`（`artifacts` 为子请求
   已成功导入产出的控制面 ref，按发布顺序最多 64 条，见 `docs/agent-artifacts.md` §7；runtime 本地
   引用与子请求输入 artifacts 不注入）；`failed` → `error {code: "cancelled"|"failed", message}`。
   所有终态写入方都走它，不只 reconciler。预算超限不把已到达的 `completed` 结果改写为 `error`：
   超额记入共享树账本、立即取消其他活跃子请求，结果照常注回（见 5.2 实现注记）。
6. **取消级联（持久化意图，不做同步调用链）**：
   - 父请求被 cancel / 终态 / 父 wait void：给子请求写 `cancel_requested_at`；
   - 父 wait 超时：父 wait `resolved(error expired)`（**不是** void），子请求写取消意图；
   - **取消器**（新扫描，`agent_requests_cancel` 索引）推进取消意图：
     - `queued`：在 dispatcher 领取所用的同一行锁下直接置 `failed(cancelled)`；dispatcher 领取时
       也检查 `cancel_requested_at`，已置则不派发。这样「dispatcher 已读到 queued、随后父被取消」也会
       在派发前或派发后被收敛（派发后即落入下一条）；
       有未收敛 dispatch claim 时保留取消意图，由 [R4-6](actor-delivery.md#33-3-激活派发写入与在途新-run-边界)
       取得 submission ID 并转为 admitted 后执行下列取消路径。
     - `admitted`：唤醒（若休眠）→ runtime `cancel` → 等 reconciler 观测终态；runtime 受理/终态
      （`aborted` / `already_placed` / `settled`）记录 `cancel_accepted_at` 并停止重发，不计失败次数；
      只有失败计入 `cancel_attempts`，退避重试，超过 `CONTROL_CANCEL_MAX_ATTEMPTS` 后
      `SettleRequest(failed, cancel_unconfirmed)`。当请求 `cancel_reason='wait_delivery_failed'` 时，
      最终 `SettleRequest` 结果统一为 `failed` + reason `wait_delivery_failed`（Q7），不暴露运行时
      原因或 `cancel_unconfirmed`；租户配额与共享调用树预算仍按 runtime 终态中原始 `usage` 计费，
      再替换对外结果，避免投递失败抹掉已经发生的消耗；显式租户/内部取消原因保持既有结果。
   - 子请求进入终态又经 `SettleRequest` 给孙请求写意图，递归。
   - 租户对 `queued` 子请求调 `POST /v1/requests/:id/cancel` 目前返回 `409`（`api-contract.md` §7）；
     内部取消不走这个端点，因此不受影响。

**5.2 实现注记（批次 5.1，additive，不改 wire 协议；决策 Q19）**

- 校验顺序：`call_agent` 参数形状（`agent`/`prompt` 必填、无未知顶层字段、agent ≤64 字符、
  prompt ≤32768 字符，`artifacts` 按 §7.2 宽容规范化）→ alias 解析（仅调用方 active revision）→
  环 → 深度 → 目标 Agent/binding/aggregate 解析（不可用时 wait 仍以 open 落库，不预留预算）→
  锁根请求行/共享树账本 → 扇出 → 截止时间/剩余 token 预算 → 总调用数。**拒绝码只用于协议语义**：参数非法、alias 格式/未知、无 active revision → `forbidden`；
  环 → `cycle`；深度 → `depth_exceeded`；扇出/总调用数/树截止时间/token 预算耗尽 →
  `budget_exceeded`。目标 Agent 被禁用/删除、binding 缺失、dedicated aggregate 尚未 provision 或
  binding 过期等**目标不可用**不映射为 `forbidden`：wait 仍以 `open` 落库（无 `child_request_id`），
  同一次观测中父请求的其他 pending 继续正常打开/处理；目标解析移到预算预留之前，失败尝试不泄漏
  预留。后续观测发现既有 `open` 且无子请求的 wait 时重试派发（`parent_wait_id` 唯一保证幂等，
  就绪后自然派发）；持续不可用由超时扫描把 wait 解决为 `error expired`。真实内部 DB 错误仍回滚
  观测供 reconciler 重试。拒绝直接以 `resolution_kind='error', resolution_source='runtime'` 解决
  刚创建的 wait，**不创建子请求**。
  子请求身份仍是 `parent_wait_id`；`sub:` 冲突仅在确认是 `requests_agent_key` 唯一约束名
  （`Code=23505` + `ConstraintName`，不依赖 locale 相关的 `Detail`）时用子事务 savepoint 加随机
  后缀重试；`parent_wait_id` 冲突视为异常/lineage mismatch：回滚观测事务并审计
  `request.subagent.dispatch result:"lineage_mismatch"`，不复用已有子请求。
- 限额与预算（env 在启动时由 config 校验并注入 store，不在事务内重读；默认值有界）：
  - `CONTROL_SUBAGENT_MAX_DEPTH=5`：`parent.call_depth + 1 > max` 拒绝（根请求 depth=0，depth=5 允许）。
  - `CONTROL_SUBAGENT_MAX_FANOUT=8`：每个父请求**非终态**（`queued|admitted`）子请求数上限，在根请求
    行锁内检查；超限 `budget_exceeded`。
  - `CONTROL_SUBAGENT_MAX_CALLS=32`：同一调用树（`root_request_id`，根请求自身为 `NULL` 时取自己）
    下全部 `origin='subagent'` 请求总数上限。
  - `CONTROL_SUBAGENT_MAX_DURATION=1h`：根请求创建时以 **DB 时钟**写入
    `budget_deadline_at = db_now + max`；共享树账本记录该绝对截止时间并传给每个子请求的
    `budget_deadline_at`。派发时用 DB 时钟比较，超时 `budget_exceeded`；取消器每次 tick 扫描
    `origin='subagent'` 且未终结、截止时间已过的子请求，写 `cancel_requested_at` +
    `cancel_reason='subagent_budget_exceeded'`，再按 §5.2 第 6 条收敛（queued 直接失败，admitted
    走 runtime cancel），不会留下孤儿。旧/手工根请求缺列时回退为 `root.created_at + max`（DB
    `created_at`），同样用 DB 时钟比较；新根请求不再使用 Go 进程时间。
  - `CONTROL_SUBAGENT_MAX_TOKENS=1000000`：根请求 `budget_tokens` 是整棵调用树的**上限**；共享账本
    `vela.subagent_call_trees` 记录 `limit_tokens`、`used_tokens`、`reserved_tokens`、
    `root_reserved_tokens` 与 `root_charged_tokens`。建树时为根自身保留公平份额
    `root_reserved = floor(limit / (MaxFanout + 1))`（同时计入 `reserved_tokens` 与
    `root_reserved_tokens`），因此子请求无法吃掉根自身的预算份额。每次派发在根请求行锁下原子执行：
    `remaining = limit - used - reserved`，若 `remaining <= 0` → `budget_exceeded`；否则按当前剩余
    扇出槽位 `slots = max(1, MaxFanout - activeChildren)` 预留
    `reservation = max(1, floor(remaining/slots))`（且 `<= remaining`），立即写入
    `reserved_tokens += reservation`，子请求 `budget_tokens` 记录该预留额度。并发兄弟调用不会各自
    继承完整剩余额度，任意时刻派发预留满足 `used + reserved <= limit`。子请求终结（含
    failed/cancelled）时**精确**释放其预留（`reserved_tokens = reserved_tokens - reservation`，不再用
    `GREATEST(0, ...)` 掩盖下溢/多退错误；`WHERE reserved_tokens >= reservation` 与 CHECK 约束让异常
    直接报错回滚），并把 result 中报告的 `usage[]`（`inputTokens + outputTokens`，负值忽略）计入
    `used_tokens`；没有 usage 则计 0。根自身在观测中可读到 v2 §7.1 的 `usage` 时立即按累计增量计入
    账本（重复观测不重复计费），根终结时释放 `root_reserved_tokens` 并只补计最终 usage 相对已计量的
    增量；根终结即使 usage 为 0 也会释放其保留。每次结算/观测计费后若
    `used + reserved > limit`（超额或实际用量突破预留导致剩余预留不再有上限保障），立即以
    `cancel_reason='subagent_budget_exceeded'` 给树内其他活跃子请求（排除当前请求及其祖先链，使用
    `FOR UPDATE` 不跳过被锁行，配合结算事务 40P01 死锁重试）写取消意图，并拒绝后续派发（`remaining <= 0`）。
    已到达的 `completed` 结果即使实际用量超过预留/树剩余也**照常以 `result {output, usage?, artifacts?}`
    注回父 wait**，账本记录超额（`used_tokens` 可大于 `limit_tokens`），不把完成答案丢弃。
    残留限制：冻结的 runtime 协议没有向 `/submissions` 传递 per-request token cap 的字段，内置 adapter
    的 `runUsage` 仅为 `"final"`（只有显式声明 `"live+final"` 的 runtime 才会在 GET 暴露滚动 usage），
    因此控制面无法在模型生成过程中硬截断单个请求；它只能保证派发前预留/派发拒绝、终态与可观测
    增量即时入账、超额后立即取消其他活跃分支并阻止新派发。运行中的子请求仍可能报告超过其预留的
    实际用量，这是协议能力边界，不是账本遗漏。
    子请求结果里的 `artifacts` 由 D3d 改为注入已成功导入产出的控制面 ref（最多 64 条、按发布顺序）；
    runtime 结果中的原始 artifacts 不再透传，非法条目或导入失败不会让结算事务回滚重试。
- 迁移 `021_subagent_budget.sql`（additive，version 21）：`vela.agent_requests` 新增 `budget_tokens bigint NULL`、`budget_deadline_at timestamptz NULL`、
  `artifacts jsonb NULL`；`budget_tokens >= 0` 约束以 `NOT VALID` 添加后单独 `VALIDATE CONSTRAINT`，
  避免大表 ACCESS EXCLUSIVE 扫描；新增共享树账本表 `vela.subagent_call_trees` 与截止时间扫描部分索引。
  预算/artifacts 列更新不触发 SSE 请求唤醒。旧/手工请求缺预算列时回退为 env 默认值并按根
  `created_at` 计算期限（DB 时钟）。
- `call_agent` `artifacts` 传输：按 §7.2 规范化后的引用（保留 `uri`/`mediaType`/`name`/`size`/`digest`，
  丢弃未知/类型不符的可选字段以不严于 §4.5 schema；单条序列化 ≤2 KiB、≤64 条）写入子请求
  `artifacts` 列，并通过请求对象 additive 字段 `artifacts` 暴露（父 wait 的 `result.artifacts` 则是
  子请求已导入产出的控制面 ref，与输入 artifacts 不同）；
  **不再修改子请求 prompt**（移除自创的 `[vela:artifacts]` 注入块）。限制：当前 runtime 协议
  （§4.5 / §7.2）没有把调用方传入的 artifacts 引用送到子 Actor 的通道，`GET /submissions/:id` 也不
  暴露 artifacts（决策 L），因此控制面只持久化/暴露元数据，子 Agent 暂时无法通过协议收到这些引用；
  待 runtime 协议定义子请求输入通道后再透传。
- 审计：`request.subagent.dispatch`（成功/拒绝/lineage mismatch，仅 tenant/agent/request/wait/
  pending/child/target_agent_id/code，不含 prompt/arguments）与错误注入的 `request.input`
  （`source:"runtime"`, `kind:"error"`）；指标 `vela_subagent_dispatch_total{result}`（结果集合为
  `created|forbidden|cycle|depth_exceeded|budget_exceeded`）。成功派发仍写既有 outbox
  （`agent.request.queued.v1`）→ Relay → Dispatcher。目标不可用只保留 open wait 供下轮重试，不写
  拒绝审计/指标；真实内部 DB 错误仍作为观测错误记录并回滚重试。

### 5.3 事件（`event`）

- `source:"timer"`：`deadline_at = min(at, 创建+TTL, expiresAt)`。超时扫描在**同一条件更新**里按
  「哪个截止先到」选结果：`at` 最早（或并列）→ `resolved(result {output:{source:"timer",firedAt}},
  source:'timer')`；否则 → `error expired`。因此不会出现「计时器本该成功却被判过期」。
  `firedAt` 固定为触发截止时间的 UTC RFC3339 毫秒串（`YYYY-MM-DDTHH:MM:SS.mmmZ`，如
  `2026-12-22T01:02:03.456Z`）；`at` 最早或并列时它等于 `at`。
- `source:"webhook"`：新增租户端点 `POST /v1/events`（additive）`{key, payload}`：按 `(tenant_id, key)`
  把所有 `open` 的 event wait 条件更新为 `resolved(result {output: payload}, source:'event')`，返回
  `{"matched": n}`。`payload` 上限 64 KiB（序列化后），请求体硬上限 70 KiB。事件早于 wait 登记到达时
  不缓存（§10 Q6）；事件不按幂等键去重，同一事件在 wait 解决后重放返回 `matched:0`。
- 未知 `source`（或缺失/非法 `key`/`at`）→ 观测时直接 `resolved(error, code:"unsupported",
  source:'runtime')`，不会永远停留在 `open`。

### 5.4 超时（F）

- TTL：平台默认 `CONTROL_WAIT_DEFAULT_TTL=168h`；按 kind 覆盖 `CONTROL_WAIT_TTL_<KIND>`
  （审批建议 24h、event 30d）。Agent 级覆盖随 `AgentConfigRevision`（4.7），本文不加列。
- `deadline_at = min(created_at + TTL(kind), runtime expiresAt)`；控制面取较早者（v2 §4.2）。
- 扫描器：先选出 `state='open' AND deadline_at <= now()` 的候选，**逐条事务**处理：先锁请求行
  （`request_uuid` 存在时），再以条件更新 wait → `resolved(error {code:"expired"}, source:'timeout',
  next_attempt_at=now)`（timer 例外见 §5.3）。不保留会因同批一条死锁/失败而回滚整批的长事务。
  对**每种** kind 都投递 `error expired`；`tool_approval` 收到 `error` 的语义由 runtime 定为「不执行
  工具、以工具错误结果继续」（3.2 §2.5，fail-closed）。`subagent_call` 超时同时给子请求写取消意图。
- 投递永久失败（runtime submission 缺失的 `404`，body 为 `{"error":"submission not found"}` 或
  `{"error":"Unknown submission"}`；非 `user` 来源的 `400` 形状错误与 `413`（`user` 来源回到 `open`，
  §4 / Q12）；`501`；harness 不一致；或超过
  `CONTROL_WAIT_DELIVERY_MAX_ATTEMPTS`）：同一事务内 wait → `void`、记 `last_error`、保留原
  `resolution_source`，**并给请求写取消意图**（`cancel_reason='wait_delivery_failed'`）。之后由取消器
  （§5.2 第 6 条）负责唤醒、取消与有界失败收敛，最终结果为 `failed(wait_delivery_failed)`（Q7）。
  审计 `request.wait.delivery`（`result` + `attempts`，不落 resolution/参数原文）。
- `404` 目标缺失（body 为 `{"error":"pending input not found"}`）：只 void/清理该 wait（`resolution`
  与 `display.arguments` 清空），**不写请求取消意图**，请求继续；未知 404 body 保守按可重试处理，避免
  误取消健康请求。
- `409`（幂等冲突/已解决/无法证明）：通过 runtime `GET /submissions/:id` 检查 `pendingInputs[].id`
  是否仍含该 wait 目标；仍在 → 继续有上限的退避重试，**不因达到最大投递次数而 void/取消请求**；
  目标已消失 → 只 void/清理 wait，不写取消意图；GET 本身失败 → 按可重试处理。

### 5.5 ConfigRevision 与 Policy Hook 挂点

- `config_revision`（**推迟**，Q18）：`subject_ref = revision id`，解决 `activate|reject`，处理器调用 4.7
  的激活逻辑；投递目标不是 runtime，因此 `delivering` 阶段由处理器决定（同样租约 + 幂等）。4.7 本批
  不建此 wait，审批由 admin 直接调用激活/拒绝端点完成。
- `policy_decision`：`subject_ref = 被拦截动作 id`，解决 `allow|deny`，处理器把暂存的原动作继续执行
  或以 `403` 语义丢弃；超时一律按 `deny` 结算。处理器失败（永久错误或重试耗尽）只结算被拦截的这次
  输入（写 rejected 收据、void 该 wait），**不写请求取消意图**——不同于 §5.4 的投递永久失败。
  `policy_decision` wait 不计入请求的 `waiting` / `pendingInputs`（二者只反映 `submission_input`）。
  webhook 报文细节由 4.8 定义，须满足 Q17。
- 两者复用超时扫描、首写胜出、审计、租约；差别只在处理器注册表
  `map[subject_type]ResolutionHandler{ Deliver(ctx, wait) error }`。

## 6. 与 Actor 休眠 / reconciler 的配合（R1、R2）

- **观测**：reconciler 对 admitted 请求调用 `GET /submissions/:id`，在既有终态判定前处理
  `state`（v2 §4.1）与 `pendingInputs`（I4 对账），并写 `runtime_state`。
- **请求收尾**（`request-harvest.md` §2）：reconciler 观测到 runtime 终态（`done` / `unanswered` /
  `failed`）后不再直接结算，而是把结算输入写入 `agent_requests.pending_settlement`、置
  `harvest_state='pending'`，并在同一事务清除缓存的 `interrupted` runtime_state。请求保持
  `admitted`，`ListAdmitted` 排除 `harvest_state='pending'`，因此 reconciler 不会重复轮询或重复
  收尾。pending 请求满足上述非空闲谓词，不会在收尾中途被休眠或回收。收尾 worker 以租约执行
  收尾步骤，并在同一事务结算、写入 `harvest` 结果；回调 outbox 也在该结算事务内写入，因此
  回调一定晚于收尾（Q24-3）。
  若休眠在暂存提交前先取得 aggregate 栅栏，控制面不再暂存 pending，而是在同一锁顺序下直接以已观测的
  终态输入结算，并把所有收尾步骤记为 `unavailable`；这样无需唤醒 Actor 或等待外部恢复，也不会因休眠期间
  不轮询 `interrupted` 请求而永久丢失终态。已有 pending 收尾仍由 worker 结算；重复的陈旧观测不重复写入
  回调。Q7 覆盖由同一结算事务应用。
- **休眠前工具快照**（`request-harvest.md` §3.1）：dedicated aggregate 进入 `suspending`
  并持有 fence lease 后、调用 `prepare-sleep` 前，控制面为该 binding 上所有 `admitted`
  请求各拍一份 `suspend` 工具调用快照。快照失败只把该请求的快照标记为 `stale`，不阻止
  休眠；之后读取 `GET /v1/requests/:id/tools` 返回 `503`，不会唤醒 Actor。
- **空闲判定**（替换 `ListIdleActive` 的 NOT EXISTS）：

  ```sql
  AND NOT EXISTS (SELECT 1 FROM vela.agent_requests r
                  WHERE r.binding_id = ab.active_binding_id
                    AND (r.status = 'queued'
                         OR (r.status = 'admitted' AND COALESCE(r.runtime_state,'') <> 'interrupted')
                         OR (r.status IN ('queued','admitted') AND r.cancel_requested_at IS NOT NULL)
                         OR EXISTS (SELECT 1 FROM vela.request_waits w
                                    WHERE w.request_uuid = r.id AND w.state IN ('resolved','delivering'))))
  ```

  即：全部 admitted 都在等待，且没有待投递的决策、没有取消意图。取消意图只对仍处于 `queued`/`admitted`
  的请求生效：终态请求会保留 `cancel_requested_at`，不能因此永久阻止休眠（Q15）。runtime `prepare-sleep`
  仍是最终闸门（v2 §4.7：有 running 即 409）。
- **休眠栅栏**（`ListIdleActive` 只是候选，不是栅栏）：aggregate 新增中间态 `suspending`
  （`aggregate_bindings.state` CHECK 需扩展）。
  1. 休眠方：`UPDATE … SET state='suspending' WHERE state='active' AND active_binding_id=$b AND
     last_activity_at IS NOT DISTINCT FROM $seen AND <上面的空闲谓词>`，0 行即放弃；
  2. 成功后才调 `prepare-sleep` → 外部 suspend → `suspending→suspended`；任一步失败 → `suspending→active`；
  3. 投递方 / dispatcher / 取消器在调用 runtime **之前**执行 `UPDATE … SET last_activity_at=now()
     WHERE state='active' AND active_binding_id=$b`：1 行 → 继续；0 行（`suspending|suspended`）→ 退避，
     `suspended` 时调 `ResumeAggregate`，`suspending` 时等其落定。等待栅栏落定（以及 touch 未命中但
     aggregate 已回到 `active` 的竞争）只重排退避，**不计入** dispatch / 投递尝试次数，也不触发
     「超过最大尝试次数」的失败（Q15）。
  两边竞争同一 aggregate 行锁，因此「刚选中休眠、另一副本开始投递」只会有一方胜出。
  `suspending` 复用 `aggregate_bindings.lease_owner/lease_expires_at`；租约超时（崩溃）由新增的回收
  扫描（仿 `ReclaimExpiredProvisioning`）恢复为 `active` 并重新判定。
- **休眠后的轮询**：aggregate `state IN ('suspending','suspended')` 且请求 `runtime_state='interrupted'`
  时 reconciler **不轮询**、不分组调用 `Ready`、不计 unknown submission——这一过滤放在分组 `Ready`
  **之前**。唤醒只由投递器 / 取消器触发。
- **投递顺序**（v2 §4.7）：栅栏 touch → `ResumeAggregate` → `Ready`（等 readyz + harness 校验）→
  `POST /submissions/:id/input`。shared Agent 不休眠，直接 `Ready` → 投递。
- **`last_activity_at`**：观测轮询不刷新；栅栏 touch 与投递成功都刷新（避免刚唤醒就被判空闲）。
- **删除**：`ClaimAggregateDeleting` 已拒绝存在 `admitted` 请求的 aggregate，挂起请求因此会阻塞
  删除；删除流程需先对这些请求写取消意图（4.4c 一并处理）。这只适用于**自动删除**（空闲回收）流程；
  手动 retire / reset 遇到在途请求时仍按 `api-contract.md` 返回 `409 aggregate has in-flight requests`，
  且**无副作用**（不写取消意图，Q16）。

## 7. 租户 API 与 Console（additive）

- 请求对象新增可选字段（`status` 保持 `admitted`）：
  - `waiting`：boolean，存在 `open` 的 `submission_input` wait 时为 `true`；`policy_decision` 等非
    runtime 挂起不计入（与 `pendingInputs` 一致，只反映 runtime pending）；
  - `pendingInputs`：`open` 的 `submission_input` wait 的 `display`（展示快照）+ 控制面补充的
    `deadlineAt`、`childRequestId`（子调用时）。列表接口只给 `waiting`，详情给 `pendingInputs`。
  - 子请求额外带 `parentRequestId`；请求对象 additive 字段还包括 `budgetTokens`（根为树上限、
    子为预留额度）、`budgetDeadlineAt`（树绝对期限）与 `artifacts`（子请求从 `call_agent` 收到的
    规范化 §7.2 引用；仅元数据，暂不送达子 runtime，见 Q19）。
- SSE：既有 SSE 以 `requestVersion = updated_at + status` 判定是否推送（`internal/api/api.go:643`），
  只发 NOTIFY 不会产生新快照。因此**每次租户可见的 wait 变化**（open / resolved / accepted / void /
  lastRejection）都在同一事务内 `UPDATE agent_requests SET updated_at = clock_timestamp()`（既有
  `agent_requests_notify` 触发器随之发通知），`Last-Event-ID` 重连也能拿到新快照。4.3 需加
  「仅 wait 变化时重连」的测试。`event: progress` 原样透传 runtime 的 `pendingInputs`。
- 新端点：`POST /v1/requests/:id/input`（§5.1）、`POST /v1/events`（§5.3）。cookie 会话写操作要求
  `X-CSRF-Token`（沿用）。
- Console：只要详情返回 `pendingInputs` 就渲染卡片；`subagent_call` / `event` / `custom` / 未知类型
  始终只读，`subagent_call` 链接到子请求。仅当 `features.approvals === "live+decisions"` 时启用
  approve / reject / 改参与 clarification 回复；`"live"`（仅实时可见）、其他值、能力缺失或读取失败
  一律只读（Q14）。决策以 `delivery:"queued"` 返回后，Console 继续轮询直到 wait 受理或重新打开。
- 审计：`request.wait.open`、`request.input`（tenant/agent/request/actor/submission/kind/target/source，
  不含 payload）、`request.wait.expired`、`request.wait.delivery`（结果 + 尝试次数）。

## 8. 多副本与故障

- 所有扫描（超时、投递、取消）用 `FOR UPDATE SKIP LOCKED` + `lease_expires_at`；租约过期的
  `delivering` 视同 `resolved` 重新领取，并 `claim_gen++`、`delivery_attempts++`（重复卡住的 wait
  达到上限后 void + 取消意图）。无需 leader 选举。投递器/取消器逐条领取，避免批内慢条目耗尽后续条目
  的租约；取消成功（`cancel_accepted_at`）不重发、不计失败次数。
- **锁顺序**：所有写 wait 的路径（观测、结算、人工解决、超时、投递写回、清理、取消器）统一先锁请求
  行再锁/写 wait 行；超时与投递/取消按条独立事务，避免批事务死锁回滚。
- **栅栏**：投递结果（`accepted` / 退避 / `void`）写回都带 `WHERE claim_gen=$gen AND state='delivering'`；
  旧 worker 在被接管或 wait 被 cancel 后才返回，其写回影响 0 行并被丢弃。runtime 侧同 key 去重保证
  两个 worker 都投递了也只生效一次。
- 控制面崩溃于「runtime 已受理、未标记 accepted」之间：重启后重投同一 `cpw:<id>`，runtime 返回
  同一 `inputId`（I2）。
- runtime 崩溃 / Actor 被回收：pending 是 durable 的（3.2 保证），wake 后 `GET` 一致，I4 对账恢复。
  若 runtime 丢失了 submission，reconciler 既有 unknown-submission 规则让请求失败，wait 随之 `void`。
- 子请求派发与 wait `open` 同事务，避免「父等子但子不存在」。

## 9. 实现拆分建议（批次 4）

| 任务 | 内容 | 依赖 |
| --- | --- | --- |
| 4.4a | 迁移 014（§3）+ store/sqlc + reconciler 有序对账（I4）+ `runtime_state` + `SettleRequest`（I6） | 4.1/4.2 的 runtime 能返回 `pendingInputs` |
| 4.4a′ | runtime `GET` 返回非终态 `state`（v2 §4.1，两个 adapter）；reconciler 改用 `issued_at` / `runtime_observed_at` 排序与「已消失」判定（I4，Q11），不再读写 `observed_seq` | 4.4a；先于 4.4b 的 void 路径与 4.4c |
| 4.4b | 投递器（claim_gen 栅栏）+ 超时扫描 + 取消器 + 处理器注册表 | 4.4a |
| 4.3 | `POST /v1/requests/:id/input` + 请求对象 `waiting/pendingInputs` + 审计 + SSE 版本 + Console 卡片 | 4.4a/b |
| 4.4c | 休眠栅栏 `suspending`（§6 R1/R2）+ 删除前取消 + 集成测试：挂起 → 休眠 → 审批 → 唤醒 → 完成；休眠与投递竞争 | 4.4b，3.2 |
| 4.4d | `POST /v1/events` + timer | 4.4b |
| 5.1 | 子调用派发、别名、环/深度/扇出/预算、取消级联 | 4.4b |

每项单独 PR，≤500 行；4.4a 的迁移需强评审。

## 10. 决策记录（2026-12-21 已拍板）

### 10.1 决策

| # | 问题 | 决定 |
| --- | --- | --- |
| Q1 | 请求状态 | 保持 `status=admitted`，additive 字段 `waiting` / `pendingInputs`；不新增状态值 |
| Q2 | 控制面存原文 | 允许在 wait 生命周期内存 `display.arguments` / `resolution`，`cleared_at` 清空；审计不落原文。需修订 v2 §11 |
| Q3 | `/input` 异步 `202` | Actor 可达时同步代理（runtime `4xx` 原样返回）；唤醒中 / 网络失败返回 `202 delivery:"queued"`，被拒后以 `pendingInputs[].lastRejection` + SSE 告知。需在 v2 §4.3 注明 |
| Q4 | 子请求 `aggregateId` | 继承父请求 |
| Q5 | 过渡期白名单 | ~~新表 `vela.agent_subagent_routes` + admin API~~ **已由 Q18 取消**：不建过渡表，直接使用 revision 别名表 |
| Q6 | 事件先于 wait | 不缓存，返回 `matched:0`，调用方重试 |
| Q7 | 投递永久失败 | wait `void` + 请求取消意图，最终 `failed(wait_delivery_failed)` |
| Q8 | `resolution` 载荷上限 | 256 KiB（与 3.2 Q1 一致），超出 `413`，大结果走 `artifacts[]` |
| Q9 | `interrupted` 定义 | 存在未决 pending **且**没有正在执行的工具；否则 `running` + 非空 `pendingInputs` |
| Q10 | `sub:` id 冲突 | 冲突时加随机后缀；子请求身份 = `parent_wait_id`；`/v1` 不保留前缀 |
| Q11 | 观测状态与顺序（2026-12-22） | runtime `GET` 对非终态返回可选 `state`（v2 §4.1 / 已拍板 K），`runtime_state` 取自它；不用 progress `seq`（只在单条流内单调），改由控制面 DB 时钟的 `issued_at` 排序（I4）。`observed_seq` 列保留不用，不改迁移 014 |
| Q12 | 租户决策被 runtime `400`/`413` 拒绝（2026-12-22） | 按来源区分：`user` 来源回到 `open` + `lastRejection`，收据永久重放该失败，换新 key 重试；非 `user` 来源（timeout / subagent / event）按永久失败 void + `wait_delivery_failed`。harness 不一致一律永久失败 |
| Q13 | 无 `target` 的 `message`（2026-12-22） | 不同步代理；以租户输入收据作持久队列（§5.1 第 6 条），每请求串行、按到达顺序投递 |
| Q14 | Console 决策能力位（2026-12-22） | `approvals:"live"` 只读；`"live+decisions"` 才可操作；缺失/失败 fail-closed |
| Q15 | 休眠栅栏细节（2026-12-22） | 空闲谓词的取消意图只看 `queued`/`admitted` 请求；等待 `suspending` 落定只退避、不计入尝试次数 |
| Q16 | 手动 retire/reset 遇在途请求（2026-12-22） | 仍 `409`，无副作用；删除前写取消意图仅限自动删除流程 |
| Q17 | Policy Hook（4.8，2026-12-22，v2 决策 N） | ① **permissionDelta 由控制面计算并放入 Hook 请求体**，描述这次输入将放开什么（动作 `kind`、`target`、目标 pending 的 `kind`/工具名/安全摘要、是否改参；不含 arguments/payload 原文）；Hook 响应只有 `decision ∈ allow\|deny\|pending` + 可选 `reason`，不得携带任何放宽或改写权限的字段。② **失败策略只有 fail-closed**：超时/非 2xx/非法响应 → 拒绝本次输入、不写收据、可重试；不提供 `allow` 回退。`pending` 到期一律按 `deny` 结算。③ **`pending` 回调鉴权**：以该 Hook 的 secret 做 HMAC 签名（含时间戳，控制面强制校验重放窗口），决策 id 必须属于该 Hook 所在租户；不使用平台 admin 凭据。配置 Hook 必须同时配置 secret；secret 加密密钥独立配置，不得由 admin token 派生，密文带密钥版本以支持轮换。④ **出站基线**：强制 `https`；在建连时按解析出的 IP 拒绝私网/回环/链路本地/未指定地址（防 DNS rebinding），不跟随重定向、不继承代理环境变量；内网 Hook 只能经显式 host allowlist 放行。⑤ 策略续作失败不取消请求（§5.5）。 |
| Q18 | AgentConfigRevision（4.7，2026-12-22，v2 决策 O） | ① 子调用别名只查 active revision 别名表，无过渡白名单（取代 Q5）。② 本批审批仅 admin `activate`/`reject`；`pending_approval` 的批准者必须与 `created_by` 不同（无法区分主体时拒绝）；`config_revision` wait 推迟（§5.5）。③ OCI Skill 本批只拉取并校验 digest，不向 Actor 分发、不暴露本地物化路径；分发方式另行设计；runtime `configRevision` 保持 `"echo"`。④ `digest` 按 RFC 8785（JCS）规范化，控制面保存并返回规范化字节，返回的配置可原样复算 digest（v2 §7.3）。Agent 级 wait TTL 覆盖仍随后续 revision schema 扩展，本批不加。 |
| Q19 | 子调用预算、迁移 021 与 artifacts 传递（2026-12-23，批次 5.1；2026-12-23 人工确认维持现状） | ① 新增配置 `CONTROL_SUBAGENT_MAX_DEPTH`/`MAX_FANOUT`/`MAX_CALLS`/`MAX_DURATION`/`MAX_TOKENS`（默认 5/8/32/1h/1000000），启动校验后注入 store，事务内不读 env。② 迁移 021 新增 `agent_requests.budget_tokens`/`budget_deadline_at`/`artifacts` 与共享账本 `subagent_call_trees`；根请求保存树上限与 DB 时钟期限，子请求保存预留额度与继承期限；整棵树共享 `used_tokens`/`reserved_tokens`，建树时为根保留公平份额 `root_reserved_tokens = floor(limit/(MaxFanout+1))` 且子请求预留与根保留之和不超过上限；派发在根行锁下预留，子请求所有终态（含 failed/cancelled）精确释放预留并计入报告用量，根在可观测时按 GET usage 增量即时入账、终结时释放根保留并补计最终增量；释放预留不再用 `GREATEST(0,...)` 掩盖多退/下溢；结算/观测后 `used+reserved > limit` 视为超额，立即取消树内其他活跃分支（排除祖先链；使用 FOR UPDATE 不跳过被锁行，配合结算事务 40P01 死锁重试）并拒绝后续派发；完成结果即使超预算也按 `result {output, usage?, artifacts?}` 注回，不丢弃答案；截止时间超时由取消器给子请求写取消意图，避免孤儿。残留限制：冻结 runtime 协议无 per-request token cap 字段且内置 adapter `runUsage` 仅 `"final"`，无法在模型运行中硬截断，单个运行中子请求可超出其预留，控制面通过预留/拒绝/取消兄弟/即时入账尽量收口。③ `call_agent` 的 artifacts 只规范化存入子请求 `artifacts` 列并通过 additive API/父 wait result 暴露，不修改 prompt；runtime 协议当前无子请求输入 artifacts 通道，此限制明确保留；子请求结果 artifacts 按条宽容过滤（丢弃非法/超大/未知字段条目，保留合法子集），非法 artifacts 不会导致结算回滚重试。④ 目标 Agent 被禁用/删除、binding 缺失或 dedicated aggregate 未 provision 时，wait 仍以 `open` 落库（无 child）并让父请求其他 pending 正常处理，目标解析先于预算预留；后续观测对既有 `open` 且无 child 的 wait 重试派发（`parent_wait_id` 幂等），持续不可用由超时扫描解决为 `error expired`，不映射为 `forbidden`；`forbidden` 只表示参数非法或 alias/active revision 无效。⑤ 迁移 `021_subagent_budget.sql` / version 21。 |
| Q20 | callbackUrl（2026-12-23，批次 5.2） | 详见 `docs/callbacks.md` §9：admin 登记 endpoint，请求以 `callbackUrl` 逐字节引用；事件为 `request.completed`/`request.failed`/`request.waiting`（仅可人工处理的 pending）；outbox 与状态变化同事务写入，至少一次、无顺序保证；签名复用 Policy Hook 出站 HMAC，出站复用 `netguard`；约 21h/7 次退避后进死信，租户 API/Console/admin 均可查看与重投。不涉及 runtime 协议。 |
| Q21 | 参考样例 Memory MCP / Credential-OBO Proxy（2026-12-24，批次 5.4） | 详见 `docs/reference-samples.md` §8：控制面按 Actor 签发样例令牌并以文件挂载写入每 Actor Secret（runtime 不调控制面）；允许 profile `egressRules` 追加样例服务 SNI，接受全集群漂移；runtime 增加通用 MCP bridge 扩展点，不新增能力位；OBO 只做租户级 client credentials，删除 exchange 模式，token 不出代理；样例阶段用 env 配置，v2 §7.3 物化后续对齐；Memory 支持 forget + admin purge，默认 TTL 30 天，recall 结果标注不可信 |
| Q22 | 5.4 身份方案修订（2026-12-24，批次 5.4） | 详见 `docs/reference-samples.md` §3、§8：Q21-1 不可行（Substrate Volume 无 Secret 类型、Actor 不能单独注入文件），改为 Substrate egress 网关 `https` 规则注入 Actor JWT，样例服务 OIDC 验签 + atespace allowlist；控制面新增 admin 只读 `actor-bindings/lookup` 由样例服务反查 tenant/agent/aggregate（runtime 仍不调控制面）；OBO 改为 RFC 8693 token exchange 端点，网关 `tokenExchange` 注入上游 token；`EgressRule` 增量支持 `https` + `effects.replaceHeaders`，runtime 模板挂 trustBundle 并设 `NODE_EXTRA_CA_CERTS`；Q22-4：5.4a PoC 发现网关回源只信任系统根证书，改为修改 Substrate 部署，用 ClusterTrustBundle 合并系统根证书与私有 CA 作为回源 `trusted_ca` |
| Q23 | 租户配额（2026-12-26，D1） | 详见 `docs/tenant-quotas.md` §10：并发 / 每分钟请求数 / 每日 token（UTC 自然日）三个维度，推荐默认值 + 按租户覆盖，超限 `429` + `quota` 字段；并发不计等待中请求；token 超限只拦新请求；子调用计入，超限以 `error code:"quota_exceeded"` 注回父 Agent |
| Q24 | 请求收尾与工具调用快照（2026-12-26，D2） | 详见 `docs/request-harvest.md` §8：终态后先收尾（有总时限）再结算与发回调；请求结束时与 dedicated Actor 休眠前保存 `/tools` 快照，与请求同生命周期；`GET /v1/requests/:id/tools` 不再唤醒 Actor |
| Q25 | Agent 产出文件（2026-12-26，D3） | 详见 `docs/agent-artifacts.md` §11：adapter 提供 `publish_artifact`，runtime `GET` 只暴露本 submission 发布的文件并提供读取端点（解除 v2 决策 L 的暂缓），控制面收尾时导入 5.3 存储，默认保留 30 天可配置 |

### 10.2 需随实现落地的规范修订（单独 PR，先于 4.3/4.4）

- `runtime-protocol-v2.md` §11：数据隐私条款改为「durable 登记以 runtime 为权威；控制面可在 wait
  生命周期内镜像用于展示与重投，终结即清空；审计不落原文」（Q2）。
- §4.1 / §4.7：写明 Q9 的 `interrupted` 定义。
- §4.2：`/input` `payload` ≤256 KiB，超出 `413`（Q8 / 3.2 Q1）。
- §4.3：控制面 `/input` 允许 `202 delivery:"queued"` 及 `lastRejection`（Q3）。
- §4.5 / §4.1：`subagent_call` 的 `arguments` 上限放宽到 64 KiB（3.2 Q6）。
- `api-contract.md`：请求对象 additive 字段 `waiting` / `pendingInputs` / `parentRequestId`；
  新端点 `POST /v1/requests/:id/input`、`POST /v1/events`（Q1）。
