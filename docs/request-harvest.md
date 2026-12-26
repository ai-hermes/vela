# 请求收尾与工具调用快照（D2 设计）

状态：**设计稿，决策已拍板（Q24，2026-12-26），待实现**。

本文定义两件事：

1. **请求收尾（harvest）**：runtime 报告终态后、控制面把请求标为终态**之前**，从 Actor 取回需要长期保留
   的数据。本文定义框架与第一个收尾步骤（工具调用快照）；Agent 产出文件的导入（D3，
   `docs/agent-artifacts.md`）是第二个步骤。
2. **工具调用快照**：控制面保存请求的工具调用记录（v1 `ToolCallRecord`），使
   `GET /v1/requests/:id/tools` 不再唤醒 Actor，Actor 回收或重置后历史也不丢失。

runtime 协议不变：快照通过既有 v1 `GET /submissions/:id/tools` 读取。

## 1. 背景

`GET /v1/requests/:id/tools`（`api-contract.md`「request tool history」）返回的是**该请求的工具调用历史**，
不是 Agent 的工具清单。当前实现（`control-plane/internal/api/tools.go`）每次都先调 `runtime.Ready()`——
dedicated Actor 休眠时会被唤醒——再转发 runtime 的 `/submissions/:id/tools`；控制面不存任何记录。问题：

- 查看一个早已结束请求的历史，也会唤醒休眠的 Actor；
- Actor 被空闲回收、retire 或 reset 后，runtime 不再认识该 submission，接口永久返回 `503`。

## 2. 请求收尾

### 2.1 流程

reconciler 观测到 runtime 终态（`done` / `unanswered` / `failed`）时，不再直接调用 `SettleRequest`，而是：

1. 在同一事务内把待结算结果写入 `agent_requests.pending_settlement`（jsonb，即原本传给 `SettleRequest`
   的输入），并置 `harvest_state='pending'`、`harvest_deadline_at = now() + CONTROL_HARVEST_TIMEOUT`。
   请求仍是 `admitted`；
2. 收尾 worker 以租约认领 `harvest_state='pending'` 的请求（`FOR UPDATE SKIP LOCKED`，
   `harvest_lease_owner/harvest_claim_token/harvest_lease_expires_at`，崩溃后租约到期由其他副本接手），按顺序执行收尾步骤；
3. 全部步骤结束（成功、部分失败或超过 `harvest_deadline_at`）后，以 `pending_settlement` 调用
   `SettleRequest`，同一事务写入 `harvest_state='done'` 与收尾结果（§2.3）。回调 outbox
   （`request.completed`/`request.failed`）照旧在结算事务内写入，因此**回调一定在收尾之后**（Q24-3）。

取消、Actor 丢失等由控制面直接判定失败的路径：若 Actor 仍可达则同样走收尾，否则跳过收尾直接结算，
收尾结果记为 `unavailable`。

认领时若 `pending_settlement` 无法解码，或其 `id` 与请求不符、`status` 不是 `completed`/`failed`，
worker 不执行收尾步骤，而是在新事务中重新锁定该行并校验仍持有同一租约（`harvest_state='pending'`、
`harvest_claim_token`、owner 与到期时间均未变），随后直接结算为 `failed`：
`result = {"status":"actor_failed","reason":"harvest_corrupt"}`、`lastError = "harvest_corrupt"`，
每个收尾步骤记为 `unavailable`（Q7 `wait_delivery_failed` 覆盖仍优先），回调与父 wait 回传照常在该结算事务内完成。租约已变化时不做任何事；
结算本身失败时保留租约作为退避，到期后由下一次认领重试，避免损坏行在 `LIMIT` 认领下饿死正常行。

终态观测与休眠竞争时，休眠可能先取得 aggregate 栅栏。此时 `pending_settlement` 尚未写入，后续休眠轮询又不会
读取缓存为 `interrupted` 的请求，因此控制面不得丢弃已观测的终态，也不得为此唤醒 Actor 或等待外部恢复。
休眠已胜出时，在相同的 aggregate → request 锁顺序下直接以该终态输入结算，并将每个收尾步骤记为
`unavailable`；已有 pending 收尾仍由其 worker 完成，较晚的重复观测不得再次结算或写入回调。Q7 的
`wait_delivery_failed` 覆盖仍在同一结算事务内生效，回调也在该事务内写入。

### 2.2 与休眠、回收的关系

收尾期间请求仍是 `admitted` 且 `runtime_state` 不是 `interrupted`，现有空闲谓词（`control-plane-waits.md`
§6）天然把该 aggregate 视为不空闲，Actor 不会在收尾中途被休眠或回收，无需新增栅栏。reconciler 对
`harvest_state='pending'` 的请求不再轮询 runtime。

### 2.3 收尾结果

`agent_requests.harvest` jsonb，租户 API 以 additive 字段 `harvest` 暴露在请求详情与 SSE（仅终态请求）：

```json
{ "toolCalls": "complete", "artifacts": "none" }
```

| 键 | 取值 |
| --- | --- |
| `toolCalls` | `complete` \| `truncated`（超出 §3.3 上限）\| `unavailable`（runtime 不支持 `/tools`、Actor 不可达或超时） |
| `artifacts` | 见 D3 |

收尾失败**不改变**请求的 `completed`/`failed` 判定。

### 2.4 配置

| 环境变量 | 默认 | 说明 |
| --- | --- | --- |
| `CONTROL_HARVEST_TIMEOUT` | `120s` | 单个请求全部收尾步骤的总时限 |
| `CONTROL_HARVEST_CONCURRENCY` | `8` | 每副本并行收尾的请求数 |

### 2.5 迁移（025，编号随合入顺序顺延）

`agent_requests` 增列 `pending_settlement jsonb NULL`、`harvest_state text NULL CHECK (… IN ('pending','done'))`、
`harvest_deadline_at`、`harvest_lease_owner`、`harvest_claim_token`、`harvest_lease_expires_at`、`harvest jsonb NULL`，以及部分索引
`WHERE harvest_state='pending'`。注意迁移 014 对「观测缓存写入」有不触发 `updated_at` 的触发器白名单：
`harvest_*` 租约列的写入应同样不刷新 `updated_at`（避免 SSE 抖动），`harvest` 与结算一起写，照常刷新。

## 3. 工具调用快照

### 3.1 何时拍快照（Q24-1）

| 时机 | 类型 | 说明 |
| --- | --- | --- |
| 收尾 | `final` | 收尾第一步；之后该请求的历史只读快照 |
| 休眠前 | `suspend` | dedicated aggregate 进入 `suspending` 之后、调用 `prepare-sleep` 之前（Actor 一定醒着），为该 binding 上所有 `admitted` 请求各拍一份 |

休眠前快照失败（runtime 报错或超时）**不阻止休眠**，该请求的快照标记为 `stale`；之后读取时返回 `503`，
仍不唤醒 Actor（§4）。shared Agent 不休眠，不拍 `suspend` 快照。

`ClaimAggregateSuspending` 在进入 `suspending` 的同一条语句中记录 `aggregate_bindings.suspend_claimed_at`。
读取 `suspend` 快照时，只有 `captured_at` 不早于最近一次成功 claim 的快照才可作为当前历史；旧快照的首次读取返回
`503`，旧游标返回 `400`。该判断不依赖新快照或 `stale` 标记成功写入，`final` 快照不受后续 claim 影响。

### 3.2 读取方式

控制面按 v1 `GET /submissions/:id/tools?limit=200` 逐页读取直到 `nextCursor=null`，按 runtime 返回顺序编号
保存。每个 `ToolCallRecord` 已由 runtime 按 v1 规则限界，控制面原样保存，不解析、不改写。

### 3.3 上限

| 环境变量 | 默认 | 超出时 |
| --- | --- | --- |
| `CONTROL_TOOL_SNAPSHOT_MAX_RECORDS` | `2000` | 只保留前 N 条，`truncated=true` |
| `CONTROL_TOOL_SNAPSHOT_MAX_BYTES` | `16MiB`（序列化后合计） | 同上 |

### 3.4 存储

```sql
CREATE TABLE vela.request_tool_snapshots (
    request_id   uuid PRIMARY KEY REFERENCES vela.agent_requests (id) ON DELETE CASCADE,
    kind         text NOT NULL CHECK (kind IN ('suspend', 'final')),
    state        text NOT NULL CHECK (state IN ('ok', 'stale')),
    record_count integer NOT NULL,
    truncated    boolean NOT NULL,
    captured_at  timestamptz NOT NULL DEFAULT clock_timestamp()
);
CREATE TABLE vela.request_tool_calls (
    request_id uuid NOT NULL REFERENCES vela.request_tool_snapshots (request_id) ON DELETE CASCADE,
    ord        integer NOT NULL,
    record     jsonb NOT NULL,
    PRIMARY KEY (request_id, ord)
);
```

一个请求只有一份快照：新快照在同一事务内整体替换旧快照（`final` 覆盖 `suspend`；`final` 之后不再改写）。

### 3.5 留存（Q24-2）

快照与请求记录同生命周期：随请求行级联删除，不单独设 TTL。快照含工具参数与输出原文；这与请求本身已
保存完整 prompt 与 `result` 的做法一致。Q2 对 wait `display` 原文「生命周期内保存、结束后清空」的约束只针对
wait 展示快照，不适用于本表，此处明确区分。

## 4. `GET /v1/requests/:id/tools` 新行为

鉴权、`limit`、`404` 规则不变。**任何分支都不唤醒 Actor**：

1. 未派发（无 `actorSubmissionId`）→ `200 {"tools":[],"nextCursor":null}`（不变）；
2. 存在 `final` 快照 → 从快照分页返回；
3. 非终态，aggregate 为 `active`（或 shared Agent）→ 转发 runtime（与现在相同），但改用**不唤醒**的就绪检查：
   只做健康检查与 harness 校验（不一致仍返回 `409`），aggregate 不是 `active` 时不调用 `ResumeAggregate`；
4. 非终态，aggregate 为 `suspending`/`suspended` → 有 `ok` 且不早于最近一次 suspending claim 的 `suspend` 快照则从快照返回，否则
   `503 {"error":"tool history is unavailable"}`（与现有错误体一致）；
5. 收尾进行中（`harvest_state='pending'`）→ 转发 runtime（Actor 必然醒着），失败则 `503`。

游标仍对客户端不透明。控制面把来源编进游标（`snapshot` + 序号，或包装后的 runtime 游标）。来源变化时（例如分页中途
请求结束、改由快照提供），旧游标返回 `400 {"error":"invalid cursor"}`，客户端从第一页重新读取。快照分页
同样满足 v1 稳定分页语义（不重复、不跳过）。

响应可增加 additive 字段 `"source": "live" | "snapshot"` 与 `"truncated": boolean`，便于 Console 提示。

## 5. 可观测

- 指标：`vela_request_harvest_total{step,result}`、`vela_request_harvest_duration_seconds`、
  `vela_tool_snapshot_total{kind,result}`。
- 收尾超时写 `lastError` 诊断（不作为终态信号）。

## 6. 规范修订（随实现 PR 一并提交）

- `docs/api-contract.md`：「request tool history」一节改为 §4 的行为（不唤醒、快照、`source`/`truncated`、
  游标来源变化返回 `400`）；Request 对象增加 `harvest`。
- `docs/control-plane-waits.md` §6：注明收尾期间请求不空闲，以及休眠前快照步骤。

## 7. 实现拆分（每个 PR ≤ 500 行）

| 子项 | 内容 |
| --- | --- |
| D2a | 迁移 025、收尾框架（`pending_settlement`、租约 worker、超时、结算顺序、回调顺序测试） |
| D2b | 工具调用快照：`final` 步骤、休眠前 `suspend` 快照、`GET /tools` 新读取路径与游标、api-contract |

## 8. 决策（Q24，2026-12-26 人工拍板）

| # | 问题 | 结论 |
| --- | --- | --- |
| Q24-0 | 方案 | 控制面存工具调用记录快照，查询不唤醒 Actor（2026-12-26） |
| Q24-1 | 快照时机 | 请求结束时（收尾）+ dedicated Actor 休眠前 |
| Q24-2 | 留存 | 与请求记录同生命周期 |
| Q24-3 | 收尾与结算顺序 | 先收尾再标终态，收尾有总时限，超时后照常结算并记录失败项；回调在结算之后发出 |
