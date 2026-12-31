# Runtime durable pending 与挂起态休眠（设计稿，批次 3.2）

状态：**已拍板，待实现**（2026-12-21，决策见 §6；Q4 待在集群上确认）。实现见批次 4.1（pi-durable）/ 4.2（openai-agents）。

依据：`docs/runtime-protocol-v2.md` §4.1、§4.2、§4.4、§4.7、§8、§10.1、§10.3（用例组 3–6）。
wire 类型已在 0.3 落地（`runtime/src/protocol.ts:227-389` 的 `PendingInput`、`InputRequest`；
`runtime/src/harness/adapter.ts:132-136` 的可选 `input?`）。本文不改 wire，只定 adapter 内部实现方式。
控制面侧见 `docs/control-plane-waits.md`（3.1）。

## 1. 结论（spike 实测）

两个 spike 都在 **kill 进程后由全新进程恢复** 的条件下跑通，脚本与输出在会话产物目录
`spike-pi-durable/`、`spike-openai-agents/`（未入库）。

| 问题 | pi-durable 1.8.0 | @openai/agents 0.24.0 |
| --- | --- | --- |
| 挂起跨进程存活 | ✅ `kill -9` 后新进程（同库）找到全部 park，signal 后完成（PGlite；**未在真实 PG 上跑**） | ✅ `RunState.toString()` 落盘，新进程 `fromString` + 决策 + `Runner.run` 完成；`stream:true/false` 均通过（24/24） |
| approve / reject | ✅ `beforeTool` 闸门 sleep 等 signal，返回 `{arguments}` / `{block}` | ✅ `state.approve` / `state.reject({message})` |
| 审批改参 | ✅ 原生（闸门返回新 `arguments`，transcript 一致） | ⚠️ 无原生支持；侧表覆盖参数可行，但**模型历史仍显示原参数** |
| 注入结果（`call_agent` / `wait_for_event`） | ✅ 工具 `execute` 返回 `{kind:"sleep"}` park，唤醒后 `readSignal` 取值 | ✅ 工具恒 `needsApproval`；approve 后 `execute` 只读侧表注入值，缺失则 fail-closed |
| 多个并行 pending | ✅ 每个 tool call 独立 task，独立 park / 恢复 | ✅ 一次全部返回；可逐个决策并重新落盘；`getInterruptions()` **不反映**部分决策，需 adapter 自记 |
| 挂起中 cancel | ✅ 走现有 `abortTask` → `unanswered`/`aborted`；之后 signal 返回 `closed` | ✅ 无活跃 run，直接把 submission 置终态并清登记 |
| 挂起中 prepare-sleep | 现状已 200（`wake()` 为 `{active:false}`），但 progress 误报 `running` | 现状已 200（interrupted run 不在 live 集合） |
| 载荷大小 | 无硬上限；值存于 task record，每次改动整行重写；实测 1.45 MB 可用但不建议 | 侧表/RunState 文件，无硬上限 |

**能如实声明的能力（实现 + TCK 通过后）**：两者均可 `approvals:"live+decisions"`、`subagentCalls:true`、
`eventWaits:true`、`suspend:true`。openai-agents 的「审批改参」是模拟实现（§3.4），见 §6 Q2。

## 2. 共享约定（两个 adapter 都遵守）

1. **`pendingInputs` 的来源**：`GET /submissions/:id` 返回的 `pendingInputs` 由 adapter 的**持久化状态**
   计算，不依赖内存；wake 后与休眠前逐字段一致（`id`、`kind`、`callId`、`name`、`arguments`、`createdAt`）。
2. **状态映射**：submission 未终态、存在未决 pending、且**没有正在执行的工具** → progress 与 `GET` 的
   `state:"interrupted"`；有 pending 但仍有工具在跑 → `state:"running"` + 非空 `pendingInputs`
   （已拍板的 v2 §4.1/§4.7 澄清，3.1 §10 Q9）。v1 `status` 不变，`interrupted` 只出现在
   v2 的 progress `state` 与 `ToolCallRecord.status`（v1 已有）。openai-agents 现有投影把内部
   interrupted 映射为终态 `unanswered`（降级）；声明 `suspend`/审批能力后，**可恢复**的 interrupted
   不再投影为终态，只有不可恢复（config drift、反序列化失败）才是 `unanswered`。需覆盖「一个工具挂起、
   一个工具在跑」的用例。
3. **pending id**：稳定、可重建、submission 内唯一。pi-durable 用 `pi_<taskId>`，openai-agents 用
   `pi_<callId>`。一个 pending 只属于一个 submission（见 §4.2 followUp）。
4. **`/input` 收据**：收据以 `(submissionId, idempotencyKey)` 为键（v2 §4.2），内容
   `{pendingId, kind, idempotencyKey, digest=hash(target,kind,payload), inputId, outcome, at}`，与「决策生效」
   **原子**落盘，并在 pending 消失、run 结束后**保留**到 submission 被回收。判定顺序：
   1. 先查收据：同 key 同 digest → 原 `202` + 原 `inputId`；同 key 不同 digest → `409 idempotency key conflict`；
   2. 再查 pending：不存在 → `404`；kind 不匹配 → `400`；带改参但不支持 → `400`；
   3. 再查「每个 pending 至多一个生效决策」：已有其它 key 的决策 → `409 input already resolved`。
   由于第 1 步在 pending 状态检查之前，「首次输入已推进 run、pending 已消失」后的重放仍得到 `202`。
   `inputId` = `in_<pendingId>`（决策唯一，故可确定性生成）。
5. **超时与过期**：adapter **不设**自身截止（`expiresAt: null`），统一由控制面以 `error code:"expired"` 注回
   （F2）。框架自带超时的情况（目前两者都没有）才填 `expiresAt`。对**每种** kind 都必须接受 `error`：
   `tool_approval` 收到 `error` ⇒ 等价于 reject（**不执行工具**，以 `{error:{code,message}}` 为工具结果
   继续，fail-closed）；`subagent_call` / `event` 收到 `error` ⇒ 工具错误结果。
6. **载荷上限**：`/input` 的 `payload` 上限 256 KiB（`413`），大结果走 `artifacts[]` 引用（§6 Q1，需同步修订 v2 §4.2）。
7. **fail-closed**：能力未声明时，需审批的工具直接返回 error 结果；`call_agent` / `wait_for_event` 不注册。
8. **prepare-sleep（v2 §4.7）**：存在 running 的 run → `409`；全部 in-flight 都是 interrupted → `200`。
   刚 `open`/`wake` 且恢复尚未完成时一律 `409`（避免恢复过程中被休眠）。

## 3. openai-agents adapter（4.2）

### 3.1 持久化

现状：`RunState` 已按 run 落盘 `<state>/openai-agents/<conv>/runs/<id>.state.json`
（`runtime/src/adapters/openai-agents/store.ts:14,347`），interrupted 结束时也写（`adapter.ts:700`）；
无 PG 表，`SessionStore` 接口为 PG 后端预留。

新增**单一 checkpoint 文件** `<id>.checkpoint.json`，内含序列化 `RunState` 与 pending 登记，
整体原子替换（写临时文件 + `fsync` + `rename` + 目录 `fsync`；PG 后端则同一事务）。不用两个文件，
避免 RunState 与登记不一致。`version` 单调递增，并发的两条最后决策以 compare-and-swap（读到的
version 必须等于写前 version，否则重读重做）串行化。

```jsonc
{
  "version": 7,
  "phase": "waiting",                          // waiting | ready_to_resume | resuming | closed
  "submissionId": 139,
  "agentName": "vela-agent", "toolNames": ["bash", "call_agent", "wait_for_event"],
  "configDigest": "sha256:...",               // §7.3 回显值，恢复前比对
  "runState": "<RunState.toString()>",
  "pending": [
    { "id": "pi_call_1", "kind": "tool_approval", "callId": "call_1", "name": "bash",
      "arguments": {...}, "createdAt": 1700000000000,
      "decision": null }                       // 或 { kind, payload, idempotencyKey, digest, at }
  ],
  "receipts": { "<idempotencyKey>": { "pendingId": "pi_call_1", "digest": "...", "inputId": "in_pi_call_1" } }
}
```

**恢复触发是持久化的**：最后一条决策落盘时同一次写入把 `phase` 置 `ready_to_resume`，之后才回 `202`。
后台恢复先 CAS 到 `resuming` 再跑。启动 / `wake` 时扫描 `ready_to_resume`（以及崩溃遗留的
`resuming`）并重新认领恢复——`wake` 不再只恢复 `running`。这样「`202` 已返回、恢复还没开始就被
kill」不会丢失推进。需故障注入测试：(1) 决策落盘后、启动恢复前 kill；(2) 恢复中 kill；
(3) 两条最后决策并发到达。

### 3.2 挂起

- 需审批工具与 `call_agent` / `wait_for_event` 均 `needsApproval: true`（布尔常量；SDK 文档注明
  策略函数会在恢复后重新求值，不适合 durable 审批）。
- run 以 `interruptions` 结束 → 写 checkpoint（kind 由工具名映射，`phase:"waiting"`）→ submission 进
  `interrupted`、移出 live 集合。

### 3.3 `/input` 映射

| `/input kind` | 动作 |
| --- | --- |
| `approve` | 记录决策；恢复时 `state.approve(item)` |
| `approve` + `arguments` | 记录覆盖参数；恢复时 approve，工具 `execute` 优先读覆盖参数（§3.4） |
| `reject` | 恢复时 `state.reject(item, {message: reason ?? 默认})` |
| `result` | 恢复时 approve；中立工具 `execute` 从决策读 `output` 原样返回 |
| `error`（`subagent_call` / `event`） | 恢复时 approve；中立工具返回 `{error:{code,message}}` 作为工具结果（模型可见，run 继续） |
| `error`（`tool_approval`，即控制面过期） | 恢复时 `state.reject(item, {message: "expired: …"})`，工具不执行 |
| `message`（带 `target`，`clarification`） | 当前 SDK 无 clarification 原语，**不声明**，返回 `400` |

- **全部决策齐才恢复**：决策先落盘、立即 `202`；最后一条决策落盘时置 `ready_to_resume`（§3.1），
  后台认领后 `runState` → `fromString` → 逐条 apply → `Runner.run(agent, state, {stream:true})`。
  spike D1/D2 证明逐条恢复也可行，但「全齐再跑」语义最简单、与 §4.1 一致。
- 恢复前比对 `agentName` / `toolNames` / `configDigest`：不一致时不尝试恢复，submission 以
  `unanswered` + `reason:"config_drift"` 结束（避免 SDK 抛 `Tool X not found` 后状态不明）。见 §6 Q3。

### 3.4 审批改参的模拟

SDK 在 approve 时绑定原参数。adapter 在工具包装层读决策中的覆盖参数执行，并在
`ToolCallRecord.arguments` 记录**实际执行的参数**（审计以此为准）；模型历史中的 function_call 仍是原参数。
另一种做法（直接改写序列化 state 中的参数）spike 可行但参数散落多处、快照无签名，不采用。

### 3.5 休眠 / 唤醒 / cancel

- interrupted run 无活跃对象，`prepareSleep` 现状即 `200`；`ready_to_resume`/`resuming` 视为 running →
  `409`。`wake` 恢复 `running` 与 `ready_to_resume`/`resuming`（§3.1），纯 `waiting` 等 `/input`。
- **前提**：`<state>` 目录必须在 Actor 休眠后保留（Substrate 卷 / 快照）。这是 file 后端的硬前提，
  见 §6 Q4。
- cancel：checkpoint `phase:"closed"`、submission 置终态 `unanswered`/`aborted`；`receipts` 保留，
  之后新 key 的 `/input` → `409`，旧 key 重放仍返回原 `202`。

### 3.6 风险

- 快照无签名：只存于 runtime 状态目录，不经协议外传。
- SDK schema 版本（写出 `1.23`，可读 1.0–1.27）：升级 SDK 需重跑 spike/TCK 用例组 5。
- agent 名 / 工具名在挂起期间改变会导致无法恢复（§3.3 已处理为显式终态）。
- 工具执行后、state 落盘前崩溃 → 工具重复执行（at-least-once，与 v1 结论一致）。

## 4. pi-durable adapter（4.1）

### 4.1 挂起

- **需审批工具**：注册 `beforeTool` 闸门，返回 `{sleep:{signals:[vela.pending-input/approval]}}`；
  被唤醒后读 signal：`approve` → `undefined` 或 `{arguments}`（改参），`reject` 或 `error`（过期）→
  `{block: reason}`，工具不执行。
- **`call_agent` / `wait_for_event`**：`execute` 先把意图序列化并检查 pending `arguments` 上限（按 UTF-8
  字节计；`subagent_call` 64 KiB、其它 kind 8 KiB，§6 Q6）；超限直接返回工具错误
  `{code:"arguments_too_large"}`，**不 park、不截断**（截断会改变子 Agent 的 prompt）。
  未超限则首次返回
  `{kind:"sleep", signals:[vela.pending-input/resolution], checkpoint:{phase:"parked", kind}}`，不设 `until`；
  唤醒后 `readSignal` 得 `result` → 返回 `output`，`error` → 返回 error 结果。
- 一个 signal 类型 `vela.pending-input`（schema `{kind, idempotencyKey, payload}`），key 区分
  `approval` / `resolution`。

### 4.2 pending 登记（不新建表）

pending 列表**由 pi-durable 状态推导**：submission 所在 run 下 `status='sleeping'` 的 `pi.tool` task，
`checkpoint.phase:"call"`（闸门）→ `tool_approval`，`"parked"` → checkpoint 中的 kind。
`id = pi_<taskId>`，`createdAt` / `arguments` 取自 checkpoint 与 `ToolCallDoc`。spike 在 kill 后据此
完整重建。

`/input` 收据存为 session doc `vela.pending-input-receipt/<submissionId>`，以 `idempotencyKey` 为键
（§2.4），与 `tx.signal(...)` **同一个 `h.commit`** 写入（spike 已验证；`tx.signal` 必须在 commit 首次写表
之前）。判定顺序按 §2.4：先查收据，再查 sleeping task（无 → `404`），最后看 signal 结果——
`duplicate`/`closed` 只在**没有匹配收据**时才映射为 `409`。task 结束后收据保留。

`codemode` 父调用返回、脚本抛错或超时时，adapter 在 Pi 清理未完成的子调用前，以 `error`（`code:"expired"`）
结算其仍在等待输入的后代。提前结束与超时使用不同的错误消息。同一 pending 的外部输入和过期结算以先提交
的 signal 为准。过期 signal 与已结算标记原子写入，重启后用新 key 投递仍返回 `409`，已有 `/input` 收据
仍可重放。同一 submission 中的独立等待继续处理。

**一个 pending 只属于一个 submission**：parked task 的 checkpoint 记录发起它的 `submissionId`，
followUp 合并进同一 run 的其它 submission **不**在自己的 `pendingInputs` 中暴露它，避免控制面以两个父
请求各派生一次子调用。

不采用独立 SQL 表：无法与 pi-durable commit 原子化。

### 4.3 状态与 prepare-sleep

- `progressSnapshot` 现状把 park 中的 run 报成 `running`，需改为 §2.2 的定义：有 Vela pending 且所有
  未完成 slot 都是 `sleeping` → `interrupted`；有 pending 但仍有 slot 在执行 → `running` + `pendingInputs`。
- `prepareSleep` 现状：`wake().active || wake().at !== undefined` → `409`。改为：保留 `active` 检查；
  `at` 仅当**所有** sleeping task 都是 Vela pending 时忽略（其它带时间的 sleep 仍 `409`）；且只在
  `resume()` 完成后判定（重开后闸门会被重新唤醒一次，期间 `active:true`）。

### 4.4 cancel

沿用现有 `abortSubmission` → `already_placed` → `abortTask(run)` 路径（spike 验证：park 工具的
`cancel()` 钩子收到 checkpoint；终态 `unanswered`/`aborted`；之后 signal 返回 `closed`）。收据无需清理。

### 4.5 风险

- **重开时闸门重跑**：闸门必须幂等，且不得设置 deadline。
- **工具 schema 漂移噪声**：每次重开 pi-durable 都写入 `toolsRemoved/toolsAdded` 系统条目（JSONB 往返后
  schema 键序变化），污染 transcript、可能干扰模型。需上游修复或 adapter 规范化键序；**4.1 前必须确认**。
- **崩溃后 lease**：新进程在旧 lease 过期前（默认 30s）得 `PostgresStorageLocked`；wake 需在此窗口内重试，
  控制面 `Ready` 超时要覆盖。
- **大载荷**：signal 值存于 task record，随每次更新重写；靠 §2.6 上限约束。
- **followUp 合并**：被合并进已挂起 run 的 submission 不暴露该 run 的 pending（§4.2），但其完成依赖这些
  pending 被解决；行为需在 TCK 用例组 6 明确。
- `restartLimit` 在多次 park/wake 循环下的行为未测。
- spike 只跑在 PGlite 上，4.1 必须在真实 PostgreSQL 上补测。

## 5. TCK 与实现拆分

- 用例组 3（approval）、4（subagent_call/event）、5（挂起态休眠：`prepare-sleep` 200 → `wake` →
  `pendingInputs` 一致 → `/input` 完成；running 时 `409`）、6（`message`/`clarification`）。
  TCK 需新增：mock 模型脚本化「第 1 轮调 `call_agent`/需审批工具」；进程级重启驱动（本地 kill + 重启
  runtime 进程，模拟休眠）。
- 拆分（每项 ≤500 行）：
  1. `server.ts` `/input` 路由 + 体校验 + 错误映射（共享，先合）；
  2. openai-agents：单一 checkpoint + `ready_to_resume` 认领 + 状态映射 + `/input`（approve/reject/result/error）
     + 三个崩溃窗口的故障注入测试；
  3. openai-agents：改参模拟 + config drift 处理；
  4. pi-durable：闸门 + park 工具 + 推导 pending + 收据；
  5. pi-durable：状态映射 + prepare-sleep 规则 + 真实 PG 重启测试；
  6. TCK 用例组 3–5（两 adapter），通过后才翻 capabilities。

## 6. 决策记录（2026-12-21 已拍板）

| # | 问题 | 决定 |
| --- | --- | --- |
| Q1 | `/input` 载荷上限 | 256 KiB，超出 `413`，大结果走 `artifacts[]`；修订 v2 §4.2（3.1 §10.2） |
| Q2 | openai-agents 审批改参 | 模拟支持（§3.4）：按覆盖参数执行，`ToolCallRecord.arguments` 记实际执行参数；模型历史保留原参数，在 adapter 文档中注明 |
| Q3 | 恢复时配置漂移 | 显式以 `unanswered` + `reason:"config_drift"` 结束，不保留旧配置副本 |
| Q4 | 休眠时状态目录保留 | **已确认（2026-12-21，批次 4.0c）**：ActorTemplate `runtime-openai-v9` 把 durableDir 挂到 `/var/lib/vela-state` 并设置 `VELA_STATE_DIR`，profile 已切到 v9；实现不做运行时自检（`suspend` 声明依赖该运维前提）。原始分析：Substrate 支持（`DurableDirVolumeSource` 跨 resume 保留，快照 fidelity ≥ `VOLUMES`），但 Vela 的 ActorTemplate 在仓库外配置。前提：`<state>` 必须位于 durable 卷上；4.2 增加启动自检（state 目录不在持久卷上时不声明 `suspend`），并在集群模板上确认。若无法满足，openai-agents 先做 PG `SessionStore` 后端 |
| Q5 | pi-durable schema 漂移噪声 | adapter 侧规范化工具 schema 键序，作为 4.1 的前置小 PR；同时向上游报 issue |
| Q6 | `call_agent` prompt 与 pending 上限 | `subagent_call` 的 `arguments` 上限放宽到 64 KiB（其它 kind 仍 8 KiB）；`protocol.ts` 按 kind 区分上限；修订 v2 §4.1/§4.5 |
| Q7 | `interrupted` 定义 | 同 3.1 §10 Q9：有未决 pending 且没有工具在执行 |
