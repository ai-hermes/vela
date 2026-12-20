# Runtime Protocol v2（设计草案）

状态：**设计草案 / 待拍板**（2026-12-21，分支 `docs/runtime-protocol-v2`）。本文只做设计，
不改代码、不装依赖、不碰集群。它引用但不修改 `docs/runtime-protocol.md`（v1，已冻结）、
`docs/runtime-adapter-openai-agents.md`（spike 实测）、`docs/api-contract.md`（租户契约 v2）、
`docs/dedicated-actors.md`（Actor 生命周期）。v1 的任何字段/端点语义在 v2 中保持不变。

生产者现状：`pi-durable` adapter 是当前默认，另一为 `openai-agents` spike。协议中立层是
`runtime/src/harness/adapter.ts`（`HarnessAdapter` seam）与 `runtime/src/protocol.ts`（v1 wire 形状），
HTTP 信封是 `runtime/src/server.ts`。v2 设计都落在「seam 增可选方法 + envelope 增路由 +
capabilities 增可选字段」这一 additive 思路上。

## 1. 状态与目标

- v1 已冻结：`/capabilities`、`/submissions[/:id[/stream|/tools]]`、`/prepare-sleep`、`/wake`、
  `/health`、`/readyz`，capabilities 与 `ToolCallRecord`。v2 不重命名、不改义这些。
- v2 覆盖五件事，且都是 additive：
  1. **cancel**：对已 admitted 的 submission 主动取消（cooperative / best-effort）。
  2. **approval / HITL**：工具/步骤需人工批准时的通用 pending 模型与决策注入。
  3. **一等 handoff / 多 agent**：把「谁把控制权交给谁」表示为中立记录，而非塞进 `details`。
  4. **运行中输入注入**：给正在跑或排队的 run 注入用户消息 / 审批决策的统一入口。
  5. **能力协商扩展**：扩展 `features` 词表；消费方按能力降级。
- 非目标：不统一 pi-durable 与 OpenAI Agents SDK 的全部语义；不承诺跨 harness 历史/会话迁移；
  不承诺 cancel/审批分支上的 exactly-once 副作用；不改变租户 API 契约。

## 2. 版本与兼容策略

- `GET /capabilities.protocolVersion` 在 v2 生产者上为 `"2"`。版本号是**信息性**的：真正的门控是
  `features` 里对应能力是否可用。消费方必须以能力为准，不能仅凭版本号假设行为。
- 严格的加法规则（沿用 v1）：v2 生产者 MUST 完整保留 v1 端点/字段/语义；新增字段、端点、枚举值一律
  可选，缺失 = 不支持且消费方降级不报错；v2 消费方对接 v1 时忽略未知字段、缺失能力当 `false`/
  `"none"`；同版本内不得删除或改义已有字段（破坏性变更才递增 `protocolVersion`）。
- 租户契约（`docs/api-contract.md`）保持 v1 兼容：**control-plane 可以选择暴露或不暴露 v2 能力**
  （例如 v2 runtime 已支持 approval，但某租户/Agent 仍只走 v1，不显示审批 UI）。v2 只允许给 `/v1`
  增加可选字段/端点；不新增必填字段，不改变既有响应形状或状态码。
- 协商矩阵：

| 生产者 / 消费方 | v1 消费方 | v2 消费方 |
| --- | --- | --- |
| v1 生产者 | 现状 | 忽略未知能力，按 `false` 降级 |
| v2 生产者 | 忽略未知字段，正常 v1 行为 | 按 `features` 启用 cancel/HITL/handoff/input |

## 3. Cancel

### 3.1 端点（建议 `POST /submissions/:id/cancel`）

沿用 `/submissions/:id` 家族（与 `tools`/`stream` 一致），而不是另起 `/runs`。请求体严格 JSON；
允许空体或 `{}`，可选 `{"reason":"<≤200 chars>"}`，未知字段 `400`。

- 未知 submission → `404 {"error":"submission not found"}`。
- 已进入终态 → 幂等 `200`，返回同一 neutral 结果，不报错。
- 已受理 → `202`，返回：

```jsonc
{ "submissionId": 139, "cancel": { "state": "aborted" } }  // aborted | settled | already_placed
```

`state` 取自 pi-durable `Submission.abort()` / `Harness.abortSubmission()` 的返回
（`aborted | already_placed | settled | not_found`，后者 HTTP 映射 `404`）。终态以
`GET /submissions/:id` 为准；v2 建议 `unanswered` + `reason:"aborted"`，
`ToolCallRecord.status` 沿用 v1 的 `aborted`/`interrupted`，不新增语义。

### 3.2 语义

- **cooperative / best-effort**：cancel 是「尽快停止」而非「立即停止」。in-flight 的模型/HTTP 调用
  可被 abort，但已经发出的外部副作用（写入、网络请求）可能已经发生或仍会完成；与 v1 的
  at-least-once 结论一致，不宣称 exactly-once。
- **幂等**：对同一 submission 重复 cancel（含并发）都要返回相同 neutral 结果；实现用
  submission 上的可取消标记去重（pi-durable 由 abort mark 天然幂等；SDK adapter 需自建标记）。
- **与 `prepare-sleep` / abort 的关系**：`prepare-sleep` 在有 in-flight run 时返回 `409`；cancel 让该
  submission 进入终态后，该 run 不再算 in-flight，`prepare-sleep` 随之可成功。「abort」在 v1 只是
  progress 流的 `AbortSignal`（`server.ts` 断流），**不代表停了 durable task**；v2 的 cancel 才是对
  harness 的取消。
- **与 durableResume 的关系**：cancel 不等于「之后可恢复」。SDK adapter 在 abort 后
  `stream.state.toString()` 可用，但已完成 run 的 `RunState` 不可 resume（spike 实测）；不承诺
  cancel 后恢复同一 run。

### 3.3 映射

- **OpenAI SDK**：`Runner.run(...,{signal})` 接受 `AbortSignal`，abort 后 `cancelled===true`；
  adapter 触发 `run.abort.abort()`（spike `close()` 已用同路径）。
- **pi-durable**：`Conversation.abort()`（撤回 queued input、等 ownership 域 idle）、
  `Submission.abort()`（`aborted|already_placed|settled`）、`Harness.abortSubmission()`；
  queued input 的 `onAbort: "withdraw"|"keep"` 决定撤回还是保留。
- **`capabilities.cancel`**（v1 key，v2 扩展取值）：`false` | `"cooperative"`（受理并尽力 abort，
  模型可中断、工具/副作用不保证）| `"abort"`（保证中断模型调用）。建议两 adapter 起步
  `"cooperative"`，pi-durable 阶段 2 可升 `"abort"`；当前均声明 `false`。

## 4. Approval / HITL

### 4.1 通用 pending 模型（进度里的中立字段）

progress 快照新增可选 `pendingInputs[]`（中立名，语义对齐 SDK 的 `interruptions`/`needsApproval`，
但不暴露 SDK 类型）：

```jsonc
{
  "seq": 4, "submissionId": 139, "state": "interrupted",   // 新增 state 取值
  "text": "", "thinking": "", "tools": [ ... ],
  "pendingInputs": [
    {
      "id": "req_1",                 // 中立、stable，用于回传决策
      "kind": "tool_approval",       // tool_approval | clarification | custom
      "callId": "call_1",            // 关联的 ToolCallRecord，可空
      "name": "bash",
      "arguments": { "command": "rm -rf /tmp/x" },
      "summary": "approve this tool call",   // 展示用，可空
      "createdAt": 1700000000000,
      "expiresAt": null              // 或 epoch ms；超时由 harness 决定
    }
  ],
  "updatedAt": "..."
}
```

progress 的 `state` v2 增加 `"interrupted"`（run 暂停等待决策）；`"running"`/`"waiting"` 语义不变。
`pendingInputs` 是**快照的一部分**（与 progress 一样全量替换、不持久化、不重放）；权威的审批状态由
`GET /submissions/:id` 与决策端点返回。`arguments` 可能含敏感值，见 §10。

### 4.2 决策注入接口

与 §6 合并为同一入口 `POST /submissions/:id/input`（审批只是 `kind` 的一种）：

```jsonc
{
  "idempotencyKey": "cli-20261221-1",       // 必填，≤200
  "target": "req_1",                        // 审批时指向 pendingInputs[].id；message 时可省
  "kind": "approve",                        // approve | reject | message | custom
  "payload": { }                            // reject 可带 reason；custom 为中立 JSON
}
```

返回 `202 {"submissionId":139,"inputId":"...","accepted":true}`。语义：

- **幂等**：以 `(submissionId, idempotencyKey)` 或 `(submissionId, target)` 去重；重复返回同一
  结果；同一 key 不同 payload → `409 {"error":"idempotency key conflict"}`。
- **超时**：harness 可让 pending 过期；过期后该 pending 从 progress 消失，submission 转入
  `unanswered` + `reason:"approval_timeout"`（建议值，需拍板）。不给出 `expiresAt` 的实现可无限等待，
  由 control-plane 明确展示「等待中」而非静默超时。
- **fail-closed**：未实现 HITL 的 adapter 报 `features.approvals=false`；需要审批的工具在 v2 前
  应直接拒绝执行（返回 error 结果），不能默认放行。

### 4.3 control-plane / Console 暴露

- **只读**：请求对象与 SSE 的 `event: progress` 增加可选 `pendingInputs`（additive；`GET
  /v1/requests/:id` 也可派生子集，或只走 SSE，二选一需拍板）。Console 在 Playground/详情页渲染
  「待审批」卡片（工具名/参数摘要/批准·拒绝）。
- **写**：建议新增 `POST /v1/requests/:id/decisions`（additive，代理 runtime `/input`），body
  透传 `{idempotencyKey,target,kind,payload}`，成功 `202`。是否允许普通 tenant key 直接审批，或
  要求 admin/operator 角色，取决于租户策略——**需拍板**；建议默认 admin 可批、tenant 只读，
  避免任何持 key 的应用自动放行。cookie 会话写操作照既有规则要求 `X-CSRF-Token`。
- **审计**：决策是写操作，control-plane 记录 `request.approval_decision`（tenant/agent/request/
  actor/submission/kind/target，**不打 payload/参数原文**）。

### 4.4 现状差距

- **pi-durable**：无一等 approval。可用原语是工具 `park`（`ToolPark`）+ `Harness.signal()` /
  `readSignal()`（把值投递给某 task 的某 key）与 `Conversation.abort()`。落地需要：把等待审批的 call
  登记成 pending、用 `adapter.ref` 关联 park 的 task/token、并新增 decisions → `signal` 的桥（含审批
  登记表、决策去重、超时策略）。
- **OpenAI Agents SDK（spike 实测）**：`needsApproval` → `RunToolApprovalItem` + `RunResult.interruptions`，
  并有 `state.approve/reject`。spike 目前只在 interruptions 非空时记 `status="interrupted"`，
  **不消费**；且恢复同一 run 依赖 `RunState.fromString`，实测「完成态不可 resume」，中断态恢复
  理论上可行但**未验证**。因此 HITL 就绪前必须声明 `false`。

## 5. 一等 handoff / 多 agent

v1 只能把 handoff 塞进 `ToolCallRecord.details`（`kind` 仅 `"model" | "nested"`）。v2 给中立表示：

1. **`kind` 扩展**：`ToolCallRecord.kind` v2 增加 `"handoff"`（additive 枚举值）。
2. **`agent` 字段**：`ToolCallRecord` 与 progress 的 `tools[]` 元素增加可选：

```jsonc
{
  "kind": "handoff",
  "callId": "call_h1",
  "parentCallId": "call_main_1",         // 上一层 agent 最近一次 handoff 的 callId；首个为 null
  "name": "transfer_to_research",
  "agent": {
    "id": "research",                     // 中立、stable；配合 harness 前缀做全局唯一
    "name": "research",
    "handoffFrom": "main",                 // 可空
    "instructionsSummary": "..."           // ≤512 chars，可空，摘要而非全文
  },
  "status": "done", "arguments": { "task": "..." }, ...
}
```

3. **`agent.asTool`（嵌套子 run）**仍用 `kind:"nested"` + `parentCallId`；内层工具再带 `agent`
   标明由哪个子 agent 产生。两种形态都用 `parentCallId` 链表达调用栈。

- **边界**：v2 的 handoff 限定在**同一 submission / 同一 conversation / 同一 Actor**内。跨 session
  或跨 Actor 的多 agent 编排**不作为 v2 承诺**（与 dedicated-actors 的「历史不迁移」一致）。
- **不承诺**：跨 harness 的 handoff 历史迁移；handoff 两侧状态一致；子 agent 的独立 submission id。
- **对 control-plane / Console 的影响**：`GET /v1/requests/:id/tools` 已原样透传 `ToolCallRecord`，
  新增 `kind:"handoff"` 与 `agent` 对租户契约是加法，Console 可用 `parentCallId`+`agent`
  画调用图/加一列 agent。无需新租户端点。
- **现状**：pi-durable 有子 conversation / 子 agent 概念（可作为 `agent` 的来源），OpenAI SDK 有
  原生 `RunHandoffCallItem`/`RunHandoffOutputItem`（`sourceAgent`/`targetAgent`）；两者都尚未产出
  中立 handoff 记录。

## 6. 运行中输入注入

给正在跑 / 等待的 run 注入消息或决策的统一入口就是 §4.2 的 `POST /submissions/:id/input`。
`kind:"message"` 走本节的排队语义。

- **排队语义**（对齐 pi-durable `whenBusy`）：`mode:"steer"` busy 时引导当前 run、idle 时可拒绝或起
  新 run；`mode:"followUp"` busy 时排到当前 run 之后、idle 起新 run；`mode:"reject"` 不满足即
  `409`，不排队。
- **幂等/顺序**：同 `idempotencyKey` 只受理一次（重试返回同一 `inputId`）；注入至少一次、按队列
  顺序消费，副作用仍非 exactly-once。
- **审批 vs 消息**：同一端点、不同 `kind`，审批需 `target`、消息不需要；control-plane 只需代理一个写端点。
- **`capabilities.inputInjection`**：`false` | `"steer"` | `"followUp"` | `"steer+followUp"`。

## 7. 能力矩阵 v2（建议取值与降级）

| 能力 | pi-durable 建议 | OpenAI Agents 建议 | 缺失时降级 |
| --- | --- | --- | --- |
| `cancel` | `"cooperative"`（阶段 1；阶段 2 可 `"abort"`） | `"cooperative"`（`AbortController`，工具可能已执行） | 隐藏取消按钮 |
| `approvals` | `"live+decisions"`（park+signal，需新增登记表） | `"live+decisions"`（`interruptions`+`state.approve/reject`，待验证） | 工具 fail-closed；不显示待审批 |
| `inputInjection` | `"steer+followUp"`（`whenBusy`） | `"steer"` 或 `false`（SDK 无原生命中排队语义） | 只读，隐藏注入入口 |
| `handoff` | `"history"`（子 conversation 可作来源） | `"live+history"`（`RunHandoffCall/Output`） | 只展示普通工具 |
| `agentIdentity` | `"history"` | `"live+history"` | 不显示 agent 列/图 |
| `fullOutput`（可选） | 保持 `"path-only"`；若做下载另议 | 同 v1 | 不提供下载 |

- **诚实声明原则**：capabilities 的取值等于当前**实测**行为，不等于路线图。未实现/未验证的能力
  （如 pi-durable 的 approvals、SDK 的 interrupted-run resume）在就绪前一律 `false`。
- **降级一律 additive**：消费方先读 `features`，缺什么关什么 UI/路径，不能因为缺能力而报错或回退到
  不安全默认（例如无 approvals 时不能自动放行工具）。

## 8. 协议字段变更清单（v1 → v2 additive diff）

**端点（新增，全部可选）**

- `POST /submissions/:id/cancel`（§3）。
- `POST /submissions/:id/input`（§4/§6，审批 + 注入合一）。
- （可选，未在本文细化）`GET /submissions/:id/tools/:callId/output`，v1 已 reserved 给 v2，用于
  `fullOutput` 超 path-only 的受限下载。

**capabilities（新增 key / 扩展取值）**

- `cancel`：v1 key，v2 取值扩展为 `"cooperative"` / `"abort"`（v1 只有 `false`/`true`）。
- `approvals`：新增，`false` | `"live"` | `"live+decisions"`。
- `inputInjection`：新增，`false` | `"steer"` | `"followUp"` | `"steer+followUp"`。
- `handoff`：新增，`false` | `"live"` | `"history"` | `"live+history"`。
- `agentIdentity`：新增，`false` | `"live"` | `"history"` | `"live+history"`。
- 既有 key（`toolCall*`、`thinking`、`images`、`usage`、`suspend`、`durableResume`）取值与语义不变。

**progress 快照（additive）**

- `state` 增加 `"interrupted"`。
- 新增 `pendingInputs[]`（§4.1）。
- `tools[]` 元素增加 `agent`；`kind` 的取值集合增加 `"handoff"`。

**`ToolCallRecord`（additive）**

- `kind` 增加 `"handoff"`。
- 新增可选 `agent`。
- `adapter` 仍是可选、`ref` 不透明；v2 建议 `adapter.ref` 至少标明 harness 与存储行/trace，便于
  控制面不解析但可关联。

**v1 不变**：所有 v1 端点、`submissionId`/`status`/`answer` 语义、`ToolCallRecord` 既有字段、
`/capabilities` 既有结构、错误体 `{"error":...}` 与状态码全部保持。

## 9. 实现与验证计划

### 9.1 Adapter seam 落地

- `HarnessAdapter`（`runtime/src/harness/adapter.ts`）**增可选方法**（不改现有签名）：
  - `cancel?(submissionId: number, options?: { reason?: string }): Promise<CancelResult>`；
  - `input?(submissionId: number, payload: InputPayload): Promise<InputResult>`；
  - `capabilities()` 的返回类型 `CapabilitiesFeatures` 增可选字段（`protocol.ts` 递增
    `PROTOCOL_VERSION` 到 `"2"`，v1 字段保留）。
- `server.ts`：新增两条路由（cancel/input），复用现有鉴权/体解析/错误映射；能力缺失时返回
  `501 {"error":"not supported"}`（复用 `AdapterUnsupportedError`）。
- **pi-durable adapter**：`cancel` → `runtime` 的 `Harness.abortSubmission`（需在 `AgentRuntime` 暴露
  中立转发）；`input` → `Conversation.submit({type:"input", content, whenBusy})`；`approvals` 阶段 2
  用 park + `Harness.signal` 桥。
- **openai-agents adapter**：`cancel` → `run.abort.abort()`；`input`/`approvals` → 基于
  `interruptions` + `state.approve/reject`（需先验证 interrupted-run resume）；`handoff` →
  `RunHandoffCall/Output` + `agent` 字段；`agent.asTool` 阶段后续。

### 9.2 control-plane / Console / Studio

- control-plane：新增代理路由 `POST /v1/requests/:id/cancel`、`POST /v1/requests/:id/decisions`（或
  `/input`）；SSE `progress` 透传 `pendingInputs`；角色/审计与幂等透传（§4.3）。不加 DB 迁移
  （如需决策审计表另评估）。
- Console：取消按钮（按 `features.cancel` 门控）、待审批卡片（按 `features.approvals`）、
  agent/handoff 列（按 `features.handoff`）。
- Studio：走同一租户契约，无需另造字段。

### 9.3 集群验证用例

1. cancel：长 run（`VELA_TEST_HOLD=model|tool`）→ cancel → 终态 `unanswered`/`aborted`；重复
   cancel 幂等；`prepare-sleep` 随后成功。
2. approval：工具需审批 → progress 出现 `pendingInputs` → `approve`/`reject` → run 继续/终止；
   重复/冲突 `idempotencyKey`；超时分支。
3. input：busy 时 `steer`/`followUp` 各一条；idle 行为符合 §6。
4. handoff：SDK 多 agent → `kind:"handoff"` + `agent` + `parentCallId` 链；`/tools` 透传。
5. 兼容：v1 客户端对 v2 runtime 只走 v1；v2 客户端对 v1 runtime 见能力缺失即降级；两 adapter 的
   `/capabilities` 与实际行为一致。

### 9.4 分阶段与验收点

| 阶段 | 内容 | 验收点 |
| --- | --- | --- |
| **1 cancel** | cancel 端点、seam 可选方法、两 adapter cooperative、control-plane 代理 | 用例 1、5 通过；capabilities 与实际一致 |
| **2 approval + input** | pending 模型、决策端点、pi-durable park+signal 桥、SDK interruptions 消费 | 用例 2、3 通过；fail-closed 无审批能力时成立 |
| **3 handoff** | `kind:"handoff"` + `agent`、两 adapter 产出、Console 图 | 用例 4 通过；v1 消费方无感 |

## 10. 风险 / 未决

- **SDK 版本变动**：`@openai/agents@0.24.0` 迭代快，`RunState`/`interruptions`/streaming 形状可能变；
  映射集中在 adapter 一层并加契约测试；HITL 就绪前保持 `false`。
- **审批超时与多租户隔离**：pending/决策必须按 `(tenantId, agentId, requestId)` 隔离，不能跨租户串；
  超时策略（harness 过期 vs control-plane 呈现「等待中」）需拍板。
- **handoff 语义差异**：SDK handoff 是模型侧工具、pi-durable 是子 conversation，两者不保证等价；
  v2 只承诺中立可渲染，不承诺行为一致或跨 session 迁移。
- **快照 / 恢复限制**：SDK 完成态 `RunState` 不可 resume；cancel 后的恢复不承诺；`prepare-sleep`
  仍要求无 in-flight；异常冻结不承诺。
- **数据隐私**：`pendingInputs[].arguments` / 决策 `payload` 可能含敏感信息；progress 不持久化、
  不重放，但 control-plane 审计不得落 payload 原文；spill/下载类能力保持 path-only 直到单独设计。
- **副作用 at-least-once**：cancel/审批分支同样不能 exactly-once；需业务幂等键。
- **能力协商**：`protocolVersion` 仅信息；控制面必须以 `features` 为准，且「可以选择不暴露」v2 能力。

### 需要拍板

- **A**：审批决策的角色模型——tenant key 可批，还是 admin/operator 才能批（建议后者）。
- **B**：`/v1/requests/:id/decisions` 与 `/input` 命名二选一（建议统一叫 `/input`，`kind` 区分）。
- **C**：`pendingInputs` 暴露路径——只走 SSE，还是同时进 `GET /v1/requests/:id`。
- **D**：cancel 终态用 `unanswered + reason:"aborted"`，还是新增 neutral `cancelled` status。
- **E**：handoff `agent.id` 的全局唯一约定（`<harness>:<agentName>` 前缀 vs 仅 name）。
- **F**：审批超时默认值（无限等待 vs 固定 TTL + `approval_timeout`）。
