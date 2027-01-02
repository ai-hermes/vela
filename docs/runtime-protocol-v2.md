# Runtime Protocol v2（已冻结）

状态：**v2 已冻结（2026-12-22）** — 批次 1 + 2 + 4（4.1/4.2/4.4a′/4.4b/4.9/4.10）+ 4.11（artifacts 校验/透传）+ 4.6 LangGraph（Python）adapter 已实现并满足冻结条件；控制面批次 5.3 presigned artifact 端点已可用（`docs/artifacts.md`）。D3a 已按 Q25 修订 §7.2：`pi-durable` 声明 `features.artifacts:true`，`GET` 暴露本 submission 经 `publish_artifact` 发布的产出并提供 §7.2.3 content 端点；D3b 已在 `openai-agents` 与 Python LangGraph 补齐同名工具、GET 引用与 content 端点。wire 形状已定型，冻结后只允许 additive 变更（规则同 §2）。

- **当前实现进度（2026-12-22，批次 1 + 2 + 4 + 4.10 handoff + 4.11 artifacts）**：
  - **已落地**：
    - 批次 1：§3 cancel（`POST /submissions/:id/cancel`，`pi-durable` 与 `openai-agents` 均声明
      `cancel:"cooperative"`，D1 终态 `unanswered` + `reason:"aborted"`）；§10.3 TCK 骨架与用例组
      1/2/9（`tck/`，支持 `TCK_TARGET_URL` 外部 target）；operator-defined harness adapter 校验、
      profile `adapterTemplates` 检查与数据库迁移 013（`docs/api-contract.md` 已同步）。
    - 批次 2：control-plane cancel 代理 `POST /v1/requests/:id/cancel` + 审计 + `GET /v1/requests/:id/capabilities`
      + Console 按 `features.cancel` 门控的取消按钮（#60）；Actor 唤醒时 `/capabilities.harness` 与注册
      adapter 一致性校验及 harness mismatch 永久失败处理（#61）；§7.1 `usage[]`（final）与 §7.3 `config`
      回显，两个内置 adapter 声明 `runUsage:"final"`、`configRevision:"echo"`（#62）。
    - 批次 4.11：§7.2 `artifacts[]` 参考校验与透传（共享 validator：列表 ≤64、单条序列化 UTF-8
      ≤2 KiB、`uri` 必填；`/input kind:"result"` 严格校验未知字段 400 并经 pi-durable signal /
      openai neutral tool 把引用交给模型，不持久化顶层 `artifacts`；`call_agent` 参数按 §4.5 固定
      schema 宽容校验，额外字段丢弃规范化，不做持久化聚合；不解析模型 final output 文本）。该批次
      当时按决策 L 不暴露 `GET artifacts`；此暂缓已由 Q25/D3a 修订（见下一条）。
    - **D3a（2026-12-26，Q25）**：`pi-durable` 提供 `publish_artifact`（§7.2.1），把 workspace 文件复制到
      runtime 私有目录（`VELA_ARTIFACT_DIR`，默认 workspace 根的同级 `.vela-artifacts`），计算
      `size`/`sha256`，发布记录随 pi durable 状态持久化并按稳定工具调用身份去重；声明
      `features.artifacts:true`，`GET /submissions/:id` 只暴露本 submission 发布的产出（§7.2.2），新增
      `GET /submissions/:id/artifacts/:artifactId/content`（§7.2.3）；TCK 组 8 覆盖发布、内容、越界/目录/
      超限拒绝、源文件修改后内容不变与重启不重复。
    - **D3b（2026-12-26）**：`openai-agents` 与 Python LangGraph 均提供 `publish_artifact`，声明
      `features.artifacts:true`，仅暴露本 submission 的发布记录并提供 §7.2.3 content。OpenAI metadata 位于
      `SessionStore` 的 conversation artifact 文件，LangGraph metadata 位于 `StateStore` 的 `artifacts` namespace，
      均独立于框架 checkpoint。稳定 `submissionId + callId` 身份覆盖 crash/replay 去重，三个内置 adapter 的
      TCK 组 8 发布、拒绝、内容与重启用例均实际执行。
    - 批次 4.10：§5 一等 handoff / agent identity（按决策 M，内置 adapter 默认单 agent、不声明；
      `openai-agents` 仅在显式 `VELA_HANDOFF_DEMO=1` 时启用固定演示拓扑 `vela → research → reviewer`
      并声明 `handoff:"live+history"`、`agentIdentity:"live+history"`：SDK `RunHandoffCallItem`/
      `RunHandoffOutputItem` 映射为 `kind:"handoff"` 记录与 `agent` 身份，handoff 记录间 `parentCallId`
      成链，目标 agent 的非嵌套普通工具保持 v1 `parentCallId:null`，目标 instructions 摘要 ≤512 字，
      live progress 与持久历史/分页/重启透传；`pi-durable` 诚实不声明这两项能力）；
      §10.3 TCK 用例组 7 在 `VELA_HANDOFF_DEMO=1` 下执行，`pi-durable` 校验诚实缺席后跳过。
    - 批次 4.6：LangGraph（Python）外部 adapter（`sdk/python/vela_langgraph_adapter/` +
      `sdk/python/examples/langgraph_server.py`，基于 `vela_runtime_sdk` HTTP envelope / `HarnessAdapter`
      seam）。`StateGraph` agent/tools 循环 + OpenAI 兼容 Chat Completions；`call_agent` /
      `wait_for_event` 为中立 park 工具，`VELA_APPROVAL_TOOLS` 工具经 LangGraph `interrupt()` 挂起；
      checkpointer 经 SDK `StateStore` 持久化，pending/interrupted run 跨进程重启后 `GET pendingInputs`
      一致并经 `Command(resume=...)` 完成；`/input` 支持 approve（含改参）/reject/result/error 与幂等
      收据；默认关闭 pending 能力，开启 `VELA_DURABLE_PENDING=1` 后声明
      `approvals:"live+decisions"`、`subagentCalls:true`、`eventWaits:true`，不声明
      `inputInjection`/`handoff`/`agentIdentity`。D3b 另声明 `features.artifacts:true`。adapter 的实现与工具细节见
      `docs/runtime-adapter-langgraph.md`。TCK 实测 45 tests / 42 pass / 3 capability-gated skip /
      0 fail（含用例组 5 跨进程休眠唤醒；验证环境见 §10.3）。
  - **待实现**：`"verify"` / live usage、控制面收尾导入与 `producedArtifacts`（D3c）。
    §4 挂起/恢复、`POST /submissions/:id/input` 与 message 注入已实现（批次 4：4.1/4.2/4.4a′/4.4b/4.9 完成），但 durable pending
    默认仍关闭，相关能力仅在 `VELA_DURABLE_PENDING=1` 时声明。
- **冻结条件（已满足，2026-12-22）**：(1) `pi-durable` 与 `openai-agents` 通过 v2 协议 TCK（§10.3）中各自声明能力对应的全部
  用例；(2) 第一个非 TS 的外部 adapter（LangGraph，Python）通过同一 TCK，含挂起态休眠/唤醒用例。
  两个内置 adapter 始终声明 v1 + `cancel:"cooperative"` + `runUsage:"final"` + `configRevision:"echo"`，
  并在 `VELA_DURABLE_PENDING=1` 时追加 `approvals`/`subagentCalls`/`eventWaits`（`pi-durable` 另加
  `inputInjection`）；三个内置 adapter 均声明 `features.artifacts:true`（D3a/D3b）。`openai-agents` 另仅在显式 `VELA_HANDOFF_DEMO=1`
  时声明 `handoff:"live+history"` 与 `agentIdentity:"live+history"`（默认单 agent 省略）；`pi-durable`
  因无框架内 handoff/agent 身份来源而不声明这两项（缺席/false，不伪造）。对应 TCK 用例组
  1/2/3/4/5/6/7/8/9 已通过（组 7 对开启开关的 `openai-agents` 实际执行、对 `pi-durable` 校验诚实缺席
  后跳过；组 8 的 artifacts 校验/透传子用例在 `VELA_DURABLE_PENDING=1` 下实际运行）。LangGraph 默认声明
  v1 + `cancel:"cooperative"` + `suspend:true` + `runUsage:"final"` + `configRevision:"echo"`；
  `durableResume` 仅在设置 `VELA_STATE_DIR`（文件 store）时为 `true`，未设置（内存 store）时为 `false`；
  `VELA_DURABLE_PENDING=1` 时追加 `approvals:"live+decisions"` / `subagentCalls:true` / `eventWaits:true`；
  不声明 `inputInjection`/`handoff`/`agentIdentity`，并声明 `features.artifacts:true`。LangGraph 全量 TCK 实测 45 tests /
  42 pass / 3 capability-gated skip / 0 fail（含用例组 5 跨进程休眠/唤醒；该配置由 TCK 注入临时
  `VELA_STATE_DIR`，组 3/4/5/6/8 设 `VELA_DURABLE_PENDING=1`，组 3/5 另加 `VELA_APPROVAL_TOOLS=bash`），
  冻结条件满足。
- **已拍板的架构决策**（本文据此撰写）：
  - **Runtime 不主动调用控制面**。跨 Actor 子调用、人工审批、外部事件等待统一表达为「挂起 + 意图」
    （`pendingInputs[]`），由控制面代为执行并经 `POST /submissions/:id/input` 注回恢复（§4）。
    Runtime 不持有任何调用控制面的凭证，也不需要指向控制面的 egress。
  - **预留字段**：`usage`、`artifacts`、`config` 只定最小形状（§7），语义随 `AgentConfigRevision` /
    Artifact 端点落地再扩展。

本文是协议规范与实现计划（实现进度见上）。它引用但不修改 `docs/runtime-protocol.md`（v1，已冻结）、
`docs/runtime-adapter-openai-agents.md`（adapter 实测与映射）、`docs/runtime-adapter-langgraph.md`
（LangGraph adapter 实测与映射）、`docs/api-contract.md`（租户契约 v2）、
`docs/dedicated-actors.md`（Actor 生命周期）。v1 的任何字段/端点语义在 v2 中保持不变；唯一的语义
放宽是 `prepare-sleep` 对 v2 新增的 `interrupted` 状态返回成功（v1 不存在该状态，§4.7）。

生产者现状：`pi-durable`（默认）与 `openai-agents` 两个内置 adapter 已实现 v2 cancel 与 §7.1/§7.3
（`runUsage:"final"`、`configRevision:"echo"`），以及 §7.2 artifacts 校验/透传（`/input kind:"result"`
与 `call_agent`，随挂起类能力生效，不单独声明能力位）；挂起/恢复能力仅在 `VELA_DURABLE_PENDING=1`
时声明（默认关闭）。D3a/D3b 后三个内置 adapter 均提供 `publish_artifact` 并声明
`features.artifacts:true`，`GET` 只返回本 submission 发布的产出且提供 §7.2.3 content 端点。§5 handoff /
agentIdentity 由 `openai-agents` 在显式 `VELA_HANDOFF_DEMO=1` 下实测声明（`live+history`，默认单
agent 省略），`pi-durable` 诚实缺席（`false`/缺省）。第三个（非 TS）adapter `langgraph`（Python，
`docs/runtime-adapter-langgraph.md`）已实现并通过 TCK：默认声明 v1 + `cancel:"cooperative"` +
`suspend:true` + `runUsage:"final"` + `configRevision:"echo"`，`durableResume` 在设置 `VELA_STATE_DIR`
（文件 store）时为 `true`、未设置时为 `false`；开启 `VELA_DURABLE_PENDING=1` 后声明
`approvals:"live+decisions"` / `subagentCalls:true` / `eventWaits:true`；不声明
`inputInjection` / `handoff` / `agentIdentity`，声明 `features.artifacts:true`。
协议中立层是 `runtime/src/harness/adapter.ts`
（`HarnessAdapter` seam）与 `runtime/src/protocol.ts`（wire 形状），HTTP 信封是
`runtime/src/server.ts`。v2 实现都落在「seam 增可选方法 + envelope 增路由 + capabilities 增可选字段」
这一 additive 思路上。

## 1. 状态与目标

- v1 已冻结：`/capabilities`、`/submissions[/:id[/stream|/tools]]`、`/prepare-sleep`、`/wake`、
  `/health`、`/readyz`，capabilities 与 `ToolCallRecord`。v2 不重命名、不改义这些。
- v2 覆盖六件事，且都是 additive：
  1. **cancel**：对已 admitted 的 submission 主动取消（cooperative / best-effort）。
  2. **挂起 / 恢复**：run 因等待外部输入而暂停的通用模型——人工审批（HITL）、跨 Actor 子调用、
     外部事件——统一为 `pendingInputs[]` + `/input` 注回；挂起态可休眠（§4）。
  3. **一等 handoff / 多 agent**：把「谁把控制权交给谁」表示为中立记录，而非塞进 `details`。
  4. **运行中输入注入**：给正在跑或排队的 run 注入用户消息，与 §4 共用 `/input` 入口（§6）。
  5. **预留字段**：submission 级 `usage[]`、`artifacts[]`、`config` 引用（§7）。
  6. **能力协商扩展**：扩展 `features` 词表；消费方按能力降级。
- 非目标：不统一 pi-durable 与 OpenAI Agents SDK 的全部语义；不承诺跨 harness 历史/会话迁移；
  不承诺 cancel/审批分支上的 exactly-once 副作用；不改变租户 API 契约；**Runtime 不发起任何对控制面
  的调用**（子调用编排、白名单、深度/预算、取消级联全部在控制面完成）。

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
| v2 生产者 | 忽略未知字段，正常 v1 行为 | 按 `features` 启用 cancel/挂起恢复/handoff/input/预留字段 |

## 3. Cancel

### 3.1 端点（`POST /submissions/:id/cancel`）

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
`GET /submissions/:id` 为准；终态**固定为** `status:"unanswered"` + `reason:"aborted"`（不新增
`cancelled` status，保持 v1 消费方兼容；控制面对租户可自行映射展示），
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
  adapter 触发 `run.abort.abort()`。用户 cancel 落 `reason:"aborted"`；`close()`/关停同样通过
  `AbortController` abort，但落 `reason:"shutdown"`，二者不混淆。
- **pi-durable**：`Conversation.abort()`（撤回 queued input、等 ownership 域 idle）、
  `Submission.abort()`（`aborted|already_placed|settled`）、`Harness.abortSubmission()`；
  queued input 的 `onAbort: "withdraw"|"keep"` 决定撤回还是保留。
- **`capabilities.cancel`**（v1 key，v2 扩展取值）：`false` | `"cooperative"`（受理并尽力 abort，
  模型可中断、工具/副作用不保证）| `"abort"`（保证中断模型调用）。两个内置 adapter
  （`pi-durable` 与 `openai-agents`）当前均声明 `"cooperative"`；pi-durable 阶段 2 可升 `"abort"`。

## 4. 挂起 / 恢复（HITL、子调用、外部事件）

v2 只有**一个**暂停原语：run 需要外部世界提供某个输入才能继续时，adapter 登记一条 pending input，
run 进入 `interrupted`；外部（人、控制面、事件源）经 `POST /submissions/:id/input` 注回决策或结果，
run 恢复。人工审批、跨 Actor 子调用、等待外部事件都是这个原语的不同 `kind`，协议面和控制面状态机
只实现一次。

```text
running ──登记 pendingInputs──▶ interrupted ──(可 prepare-sleep / wake)──▶ interrupted
   ▲                                                                       │
   └──────────────── /input 解决全部 pending（或部分后继续跑）◀──────────────┘
```

### 4.1 通用 pending 模型

progress 快照与 `GET /submissions/:id` 新增可选 `pendingInputs[]`（中立名，语义对齐 SDK 的
`interruptions`/`needsApproval`、LangGraph 的 `interrupt()`，但不暴露框架类型）：

```jsonc
{
  "seq": 4, "submissionId": 139, "state": "interrupted",   // 新增 state 取值
  "text": "", "thinking": "", "tools": [ ... ],
  "pendingInputs": [
    {
      "id": "pi_1",                  // 中立、stable、submission 内唯一；/input 的 target
      "kind": "tool_approval",       // 见下表；词表可扩展，未知 kind 由消费方按 custom 处理
      "callId": "call_1",            // 关联的 ToolCallRecord，可空
      "name": "bash",
      "arguments": { "command": "rm -rf /tmp/x" },  // kind 相关的意图参数，有界（见下「大小上限」）
      "summary": "approve this tool call",          // 展示用，可空，≤512 chars
      "createdAt": 1700000000000,
      "expiresAt": null              // 或 epoch ms；见 §4.2 超时
    }
  ],
  "updatedAt": "..."
}
```

| `kind` | 意图 | 谁来解决 | `/input` 的 `kind` |
| --- | --- | --- | --- |
| `tool_approval` | 某个工具调用需人工批准 | 人（经控制面 / Console） | `approve` \| `reject` |
| `tool_recovery` | 已中断的工具调用可能已产生副作用，需人工决定是否以已保存的参数重试一次 | 人（经控制面 / Console） | `approve` \| `reject` |
| `clarification` | 模型向用户提问 | 人 | `message` |
| `subagent_call` | 请求调用另一个 Agent（§4.5） | 控制面 | `result` \| `error` |
| `event` | 等待一个外部事件（§4.6） | 控制面（事件源 / webhook / 定时） | `result` \| `error` |
| `custom` | adapter 自定义 | 消费方自定 | `custom` |

- **权威性与持久化**：pending 登记是 **durable** 的——它是 run 状态的一部分，必须跨进程重启与
  `prepare-sleep`/`wake` 存活；`GET /submissions/:id` 返回当前未解决的 `pendingInputs`（权威视图）。
  progress 快照里的 `pendingInputs` 仍按快照语义全量替换、不重放，只用于实时展示。
- **一个 run 可同时挂多个 pending**（例如并行工具各自需审批，或同时发起多个子调用）；adapter 决定是
  「全部解决才继续」还是「逐个解决逐个继续」，但所有 pending 被解决或过期前，run 不得终结。
- **`state:"interrupted"` 的定义**：run 存在至少一条未解决的 pending，**且**没有正在执行的工具。
  若仍有工具在执行（例如并行工具中只有一个在等审批），`state` 保持 `"running"`，同时
  `pendingInputs` 非空。消费方以 `pendingInputs` 是否非空判断「有待处理输入」，以 `interrupted`
  判断「run 已静止、可休眠」（§4.7）。
- **`GET` 的 `state`**：`GET /submissions/:id` 对**非终态** submission 增加可选 `state`，取值与
  语义同 progress 快照的 `state`（含 v2 新增的 `interrupted`），终态不返回。这让轮询方
  （控制面）无需订阅 progress 流即可判断「已静止」。凡声明任一挂起类能力（`approvals` /
  `subagentCalls` / `eventWaits`）的 adapter 必须返回；未声明时可省略，消费方按「未知」处理，
  不得当作 `interrupted`。`GET` **不**返回 `seq`：progress `seq` 只在单条流内单调（不同连接、进程
  重启后都会重新计数），不能用作跨轮询的顺序依据；观测排序由消费方自行负责。
- **大小上限**：`arguments` 按 UTF-8 序列化字节计，`subagent_call` ≤64 KiB（容纳 §4.5 的 32768
  字符 prompt），其它 `kind` ≤8 KiB。adapter 在登记前检查，超限不登记、不截断，直接以工具错误
  （`code:"arguments_too_large"`）交还模型。
- `arguments` / `payload` 可能含敏感值，见 §11。

### 4.2 决策与结果注入：`POST /submissions/:id/input`

审批、子调用结果、事件、消息（§6）共用同一入口：

```jsonc
{
  "idempotencyKey": "cp-20261221-1",        // 必填，≤200
  "target": "pi_1",                         // 指向 pendingInputs[].id；kind=message 时可省
  "kind": "approve",                        // approve | reject | message | result | error | custom
  "payload": { }                            // kind 相关，见下
}
```

| `kind` | `payload` |
| --- | --- |
| `approve` | `{}`，或 `{ "arguments": {...} }`（允许审批人改参，adapter 不支持则 `400`） |
| `reject` | `{ "reason"?: string }`；工具以 error 结果返回模型，run 继续 |
| `message` | `{ "text": string, "mode"?: "steer" \| "followUp" \| "reject" }`（§6） |
| `result` | `{ "output": ProtocolJson, "usage"?: Usage[], "artifacts"?: Artifact[] }`（§7） |
| `error` | `{ "code": string, "message": string }`；以 error 结果交还模型，run 继续 |
| `custom` | 中立 JSON |

返回 `202 {"submissionId":139,"inputId":"...","accepted":true}`。`kind:"message"` 无 `target`
注入并为消息创建了独立可跟踪的 submission（busy `followUp`、idle 起新 run）时，可附加
`"createdSubmissionId":140`（§6）；`submissionId` 始终回显被寻址的 submission 以保持兼容。语义：

- **大小上限**：`payload` 按 UTF-8 序列化字节计 ≤256 KiB，超出 → `413`。更大的结果用
  `artifacts[]`（§7.2）传引用。

- **幂等**：以 `(submissionId, idempotencyKey)` 去重；重复返回同一结果（含 `createdSubmissionId`）；
  同一 key 不同 payload → `409 {"error":"idempotency key conflict"}`。对已解决的 `target` 再投递不同
  key → `409 {"error":"input already resolved"}`。`kind:"message"` 省略 `mode` 时按默认
  `"followUp"` 归一化后再计算 digest，因此同 key 的省略 `mode` 与显式 `"followUp"` 是同一请求。
- **终态**：`kind:"message"`（带或不带 `target`）投递到已经终态（`done` / `unanswered`）的
  submission 返回 `409`，不创建新的 run/submission；已存在的同 key 收据重放仍返回原 `202`。
- **target 校验**（决策 P 固定）：带 `target` 的输入（含解决 `clarification` 的 `kind:"message"`）
  状态码固定为：未知 `target` → `404`；`target` 指向已知 pending 但 `kind` 不匹配（例如对
  `subagent_call` 发 `approve`）→ `400`；`target` 已解决、换 key 再投递 → `409`（见上条幂等）。
  同 key 重放先于以上校验（返回原收据），终态 submission 上的 `kind:"message"` `409` 也先于 target
  校验。
- **超时**：超时策略归控制面。控制面为每条 pending 设定截止时间：平台默认 TTL（建议 7 天），可被
  Agent 配置按 `kind` 覆盖（例如审批 24h、事件等待 30 天）。到期时控制面以 `/input kind:"error"`
  （`code:"expired"`）注回，adapter 把它作为 error 结果交还模型、run 继续，而不是直接终止
  submission。adapter 可在 pending 上给出可选的 `expiresAt` 作为**提示**（例如框架自带超时）；
  控制面取二者较早者。adapter 自行过期时同样必须按 `error`（`code:"expired"`）解决。
- **fail-closed**：未实现挂起能力的 adapter 报 `features.approvals=false`；需要审批的工具必须直接
  拒绝执行（返回 error 结果），不能默认放行。
- **对休眠 Actor**：`/input` 只能投递给已唤醒的 Actor；控制面负责先 `wake` 再投递（§4.7）。

### 4.3 control-plane / Console 暴露

- **只读**：请求对象与 SSE 的 `event: progress` 增加可选 `pendingInputs`；`GET /v1/requests/:id`
  同样返回当前未解决的 `pendingInputs`（来自 runtime 的权威视图，§4.1）。Console 渲染「待审批」
  卡片；`subagent_call` / `event` 类 pending 只展示「等待子 Agent / 事件」状态与链接，不可手动解决。
- **写**：`POST /v1/requests/:id/input`（additive，代理 runtime `/input`），body 透传
  `{idempotencyKey,target,kind,payload}`，成功 `202`。Actor 可达时控制面同步代理，runtime 的 `4xx`
  原样返回；Actor 正在唤醒或暂时不可达时，控制面持久化该决策并返回
  `202 {…,"delivery":"queued"}`，之后由控制面投递。若 runtime 随后拒绝，该 pending 保持未解决，
  并在请求对象的 `pendingInputs[].lastRejection` 暴露原因（SSE 推送）。租户只能投递 `approve`/`reject`/`message`；
  `result`/`error`（子调用与事件的结果）**只能由控制面内部产生**，租户 API 拒绝（`403`）。
  **审批权限**：默认持有该租户 API Key（或 Console 会话）的调用方即可投递 `approve`/`reject`，以便
  业务在自己的产品里实现审批；需要更严格控制的租户通过 Policy Hook（`event:"request.input"`，可返回
  deny）收紧，例如要求特定角色或二次确认。cookie 会话写操作照既有规则要求 `X-CSRF-Token`。
- **审计**：每次注入记录 `request.input`（tenant/agent/request/actor/submission/kind/target/来源：
  user|subagent|event|timeout，**不打 payload/参数原文**）。

### 4.4 现状差距

- **pi-durable**：无一等 approval。可用原语是工具 `park`（`ToolPark`）+ `Harness.signal()` /
  `readSignal()`（把值投递给某 task 的某 key）与 `Conversation.abort()`。落地需要：把等待中的 call
  登记成 durable pending、用 `adapter.ref` 关联 park 的 task/token、并新增 `/input` → `signal` 的桥
  （含登记表、去重、超时）。`park` 本身是 durable 的，是挂起态休眠的天然基础。
- **OpenAI Agents SDK（spike 实测）**：`needsApproval` → `RunToolApprovalItem` + `RunResult.interruptions`，
  并有 `state.approve/reject`。spike 目前只在 interruptions 非空时记 `status="interrupted"`，
  **不消费**；且恢复同一 run 依赖 `RunState.fromString`，实测「完成态不可 resume」，中断态恢复
  理论上可行但**未验证**。`subagent_call` 可实现为一个 `needsApproval` 恒真的中立工具，由
  `/input kind:"result"` 注回其输出。HITL 就绪前必须声明 `false`。
- **LangGraph（已实现并通过 TCK）**：`interrupt()` + checkpointer + `Command(resume=...)` 与本模型
  一一对应；checkpointer 存储（经 SDK `StateStore`）即 durable pending 的来源，详见
  `docs/runtime-adapter-langgraph.md`。

### 4.5 `kind: "subagent_call"`：跨 Actor 子调用

Runtime 不直接调用其它 Agent，而是登记一条子调用意图，由控制面代办：

```jsonc
{
  "id": "pi_7",
  "kind": "subagent_call",
  "callId": "call_9",                      // 模型侧发起该意图的工具调用
  "name": "call_agent",
  "arguments": {
    "agent": "analyst",                    // 调用方配置中声明的别名，由控制面解析为真实 Agent
    "prompt": "summarize s3://... by region",
    "artifacts": [ { "uri": "..." } ]      // 可选，按 §7 Artifact 形状传引用而非内容
  },
  "createdAt": 1700000000000,
  "expiresAt": null
}
```

**目标引用**：模型只能写**别名**。别名表由调用方 Agent 的配置声明（落在 `AgentConfigRevision`，
例如 `subagents: { analyst: <agentId> }`），别名表即白名单：不在表里的别名一律 `forbidden`。换目标
或回滚只需发布新 revision，不必改 Prompt。调用方 Agent 没有 active revision、或别名不在其 active
revision 的别名表内，一律 `forbidden`；不设「租户内 Agent 名称 + 静态白名单」的过渡写法（决策 O）。

控制面职责（**均不属于 runtime 协议面**，列出以界定边界）：

- 按别名表解析 `agent`（同租户），不通过 → `/input kind:"error"`（`code:"forbidden"`）。
- 目标解析完成后、调用树预算预留前，检查子请求所属租户的并发、每分钟请求数与每日 token 配额；超限时不创建
  子请求，立即将当前 wait 解决为 `/input kind:"error"`（`code:"quota_exceeded"`，`message` 写明超限维度），父 Agent
  自行处理。该错误不重试，父请求的其他 pending 不受影响。
- 以 `parentRequestId` 建立调用树；限制深度、扇出，并检测环（调用链中出现重复 Agent 即拒绝，
  `code:"cycle"`）；把剩余 token / 时长预算向下传递，超额 → `code:"budget_exceeded"`。
- 子请求终态后，以 `/input kind:"result"`（`output` = 子请求 answer，附 `usage`/`artifacts`）或
  `kind:"error"` 注回父 submission。
- **取消级联**：父 submission 被 cancel 时，控制面取消其全部未终态子请求；子请求被 cancel/失败时，
  以 `kind:"error"`（`code:"cancelled"`）注回父。
- 父 Actor 在等待期间可被休眠；注回前由控制面唤醒（§4.7）。

Runtime 侧唯一要求：adapter 把「调用其它 Agent」暴露为中立工具 `call_agent`，该工具不执行任何网络
请求，只登记 pending 并挂起。`features.subagentCalls` 声明是否支持（§8）。

**工具约定**：工具**名称与参数 schema 由协议固定**（控制面要解析它，TCK 要精确测试）；给模型看的
**说明文字由 adapter / Agent 配置自定**（属于 Prompt 调优范畴）。`call_agent` 参数 schema：

```jsonc
{
  "type": "object",
  "properties": {
    "agent":  { "type": "string", "maxLength": 64 },   // 别名（§4.5 目标引用）
    "prompt": { "type": "string", "maxLength": 32768 },
    "artifacts": { "type": "array", "maxItems": 64,
                   "items": { "type": "object", "required": ["uri"],
                              "properties": { "uri": { "type": "string" } } } }
  },
  "required": ["agent", "prompt"],
  "additionalProperties": false
}
```

adapter 可以向模型列出当前可用的别名（来自配置），但不得放宽上述 schema。

### 4.6 `kind: "event"`：等待外部事件

用于「等用户回邮件」「等 CI 完成」「明早 9 点再继续」一类长等待：

```jsonc
{
  "id": "pi_8",
  "kind": "event",
  "name": "wait_for_event",
  "arguments": { "source": "webhook", "key": "ci:run:123" }   // 或 { "source": "timer", "at": 1700000000000 }
}
```

`source`/`key` 的取值与事件路由由控制面定义，runtime 只透传。事件到达或计时到点后，控制面以
`/input kind:"result"` 注回；runtime 不实现定时器、不监听 webhook。`features.eventWaits` 声明是否支持。

工具约定同 §4.5：名称 `wait_for_event` 与参数 schema 由协议固定，说明文字自定：

```jsonc
{
  "type": "object",
  "oneOf": [
    { "properties": { "source": { "const": "webhook" },
                      "key": { "type": "string", "maxLength": 200 } },
      "required": ["source", "key"], "additionalProperties": false },
    { "properties": { "source": { "const": "timer" },
                      "at": { "type": "integer" } },            // epoch ms
      "required": ["source", "at"], "additionalProperties": false }
  ]
}
```

`source` 取值可在 RC 期间扩展；控制面对未知 `source` 以 `error`（`code:"unsupported"`）注回。

### 4.7 挂起态与休眠

- **`prepare-sleep` 的规则改为**：有 `running` 的 run 时仍返回 `409`；若所有 in-flight run 都处于
  `interrupted`（仅在等待 pending），`prepare-sleep` 必须成功。这是长时间子调用 / 事件等待不占资源
  的前提。
- **`wake` 之后**：`GET /submissions/:id` 必须返回与休眠前一致的 `pendingInputs`（相同 `id`、
  `kind`、`arguments`）；随后的 `/input` 必须能恢复 run。这是 TCK 的必测用例（§10.3），也是
  `features.suspend` 在 v2 下的含义扩展：声明 `suspend:true` 且声明任一挂起类能力的 adapter，
  必须支持挂起态休眠。
- 控制面对休眠 Actor 的投递顺序：`wake` → 等 `readyz` → `/input`；`/input` 的幂等保证重试安全。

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
    "id": "research",                     // 框架内 agent name；submission 内唯一即可，不加 harness 前缀
    "name": "research",
    "handoffFrom": "main",                 // 可空
    "instructionsSummary": "..."           // ≤512 chars，可空，摘要而非全文
  },
  "status": "done", "arguments": { "task": "..." }, ...
}
```

3. **`agent.asTool`（嵌套子 run）**仍用 `kind:"nested"` + `parentCallId`；内层工具再带 `agent`
   标明由哪个子 agent 产生。两种形态都用 `parentCallId` 链表达调用栈。
4. **非 handoff 记录的 `parentCallId`**：handoff 之后由目标 agent 产生的普通工具（`kind:"model"`）
   不因 handoff 改变 v1 语义——非嵌套调用的 `parentCallId` 仍为 `null`，由哪个 agent 产生只用 `agent`
   表达；`parentCallId` 链只串联 handoff 记录之间（第 2 条）与 `kind:"nested"` 调用（第 3 条）（决策 M）。

- **内置 adapter 不注入 agent**：`handoff` / `agentIdentity` 只能反映用户配置的 agent 图；内置 adapter
  默认不得自行添加 agent 或 handoff（否则会改变租户 instructions 的作用范围）。仅用于 TCK / 演示的固定
  拓扑必须由显式开关开启，且只在开启时声明这两项能力（决策 M）。
- **边界**：v2 的 handoff 限定在**同一 submission / 同一 conversation / 同一 Actor**内，Vela 只观测、
  不编排。跨 Actor（跨框架、跨权限、跨沙箱）的多 agent 协作走 §4.5 `subagent_call`，由控制面编排；
  两者不混用。
- **不承诺**：跨 harness 的 handoff 历史迁移；handoff 两侧状态一致；子 agent 的独立 submission id。
- **对 control-plane / Console 的影响**：`GET /v1/requests/:id/tools` 已原样透传 `ToolCallRecord`，
  新增 `kind:"handoff"` 与 `agent` 对租户契约是加法，Console 可用 `parentCallId`+`agent`
  画调用图/加一列 agent。无需新租户端点。
- **现状**：内置 adapter 默认单 agent（决策 M），不注入额外 agent、不声明 `handoff`/`agentIdentity`。
  `openai-agents` 仅在显式 `VELA_HANDOFF_DEMO=1` 时启用演示拓扑 `vela → research → reviewer` 并声明
  `handoff:"live+history"`/`agentIdentity:"live+history"`：SDK `RunHandoffCallItem`/`RunHandoffOutputItem`
  （`sourceAgent`/`targetAgent`）映射为一条 `kind:"handoff"` 记录（`callId`/`name`/`arguments`/输出 +
  目标 `agent` 身份），`parentCallId` 指向同 submission 的上一条 handoff（首个为 `null`）；handoff 后
  由目标 agent 产生的普通非嵌套工具保持 v1 语义 `parentCallId:null`，产生者只用 `agent` 表达（决策 M）；
  progress `tools[]` 同样带 `kind`/`parentCallId`/`agent`。`agent.id`/`name` 为框架 agent name（决策 E，
  不加 harness 前缀），`handoffFrom` 为来源 agent name，`instructionsSummary` 为 ≤512 字摘要而非完整
  instructions。历史记录（含 `kind`/`parentCallId`/`agent`）经 `/tools` 分页与进程重启保留。
  `pi-durable` 当前为单 agent 对话，未注册框架内 handoff 工具、也未编排子 conversation，故不声明
  `handoff`/`agentIdentity`（`false`/缺省，不伪造；跨 Actor 协作仍走 §4.5 `subagent_call`）。

## 6. 运行中输入注入

给正在跑 / 等待的 run 注入消息或决策的统一入口就是 §4.2 的 `POST /submissions/:id/input`。
`kind:"message"` 走本节的排队语义。

- **排队语义**（对齐 pi-durable `whenBusy`，`mode` 省略时默认 `"followUp"`）：`mode:"steer"` busy 时
  引导当前 run、idle 时可拒绝或起新 run；`mode:"followUp"` busy 时排到当前 run 之后、idle 起新
  run；`mode:"reject"` 不满足即 `409`，不排队。pi-durable 在非终态 submission 且会话 idle 时三种
  mode 都按 `Conversation.submit` 规则起新 run。
- **终态与可见性**：已在 `done`/`unanswered` 的 submission 拒绝新的 `kind:"message"`（`409`）。
  无 `target` 的 message 若创建了独立可跟踪的 submission（busy `followUp`、idle 起新 run），
  202 响应附加可选 `createdSubmissionId`；调用方可对 `GET /submissions/:createdSubmissionId`
  查询进度/答案/usage 或 cancel。busy `steer` 合并进当前 active run，可省略该字段。同
  `idempotencyKey` 重放返回相同的 `inputId` 与 `createdSubmissionId`。
- **幂等/顺序**：同 `idempotencyKey` 只受理一次（重试返回同一结果）；省略 `mode` 与显式
  `"followUp"` 按归一化后的 digest 视为同一 payload；注入至少一次、按队列顺序消费，副作用仍非
  exactly-once。
- **审批 vs 消息**：同一端点、不同 `kind`，审批需 `target`、消息不需要；control-plane 只需代理一个写端点。
- **与挂起的关系**：run 处于 `interrupted` 且存在 `kind:"clarification"` pending 时，`message` 应带
  `target` 解决该 pending；不带 `target` 的 `message` 按本节排队语义处理，不隐式解决任何 pending。
- **`capabilities.inputInjection`**：`false` | `"steer"` | `"followUp"` | `"steer+followUp"`。
- **门控范围**（决策 P）：`inputInjection` 只约束**不带** `target` 的 `message`。未声明（`false` /
  缺省）时 runtime 必须拒绝，且不得创建 run/submission、不得解决任何 pending；状态码 `400` 或
  `501` 均合规，调用方都按「不支持注入」处理。带 `target` 的 `message`（解决 `clarification`）
  不依赖 `inputInjection`，始终按 §4.2 target 校验处理。

## 7. 预留字段：`usage` / `artifacts` / `config`

只定最小形状与位置，语义随后续阶段扩展。全部可选、有界，缺失即不支持。

### 7.1 `usage[]`：submission 级 token 用量

`GET /submissions/:id`（及终态 progress）增加可选 `usage`，按 model 分条（一次 run 可能跨多个模型）：

```jsonc
"usage": [
  { "model": "gpt-5", "inputTokens": 1200, "outputTokens": 340,
    "cachedInputTokens": 800, "reasoningTokens": 120, "requests": 3 }
]
```

- `model`、`inputTokens`、`outputTokens` 必填；其余可选，未知则省略（不能填 0 冒充）。
- 是**本 submission 自身**的用量，不含子调用；子调用用量由控制面按调用树汇总。
- 用途：配额、成本归属、观测。v1 `ToolCallRecord.usage`（opaque）不变。
- `features.runUsage`：`false` | `"final"`（仅终态）| `"live+final"`（progress 中滚动更新）。

### 7.2 `artifacts[]`：产物引用

`GET /submissions/:id`、`/input kind:"result"` 的 `payload`、`subagent_call` 的 `arguments` 均可携带：

```jsonc
"artifacts": [
  { "uri": "s3://bucket/tenant/req/report.pdf", "mediaType": "application/pdf",
    "name": "report.pdf", "size": 182044, "digest": "sha256:..." }
]
```

- 只传**引用**，不传内容；`uri` 必填，其余可选。单条 ≤2 KiB，列表 ≤64 条。
- 协议不规定 `uri` scheme；Presigned 上传/下载端点由控制面提供（批次 5.3，`docs/artifacts.md`），
  runtime 只校验形状与上限并透传，不调用控制面。
- 消费方不得假设 `uri` 可被直接访问（可能需要经控制面换取短期 URL）。
- `features.artifacts`：`false` | `true`。声明 `true` 表示 runtime **同时**实现：
  1. `publish_artifact` 工具（§7.2.1）；
  2. `GET /submissions/:id` 暴露**仅本 submission 经 `publish_artifact` 发布**的产出（§7.2.2）；
  3. `GET /submissions/:id/artifacts/:artifactId/content`（§7.2.3）。
  经 `/input kind:"result"` 注回的子结果 ref 不汇总进 `GET` 的 `artifacts`；模型自由文本（如 final
  output 文本里的 JSON）在任何阶段都不得被当作 Artifact 引用。
- 控制面 artifact API 分离 metadata 与仅含本节五个字段的 `ref`（序列化 ≤2 KiB），客户端只应把
  `ref` 传入 `/input`/`call_agent`；`pending`/`expired` 状态的 ref 在上传完成（`uploaded`）前不得传入
  `/input`，该约束是**客户端指引**：runtime 仅按形状与上限校验、无法验证 artifact 状态，控制面下载
  端点则拒绝 pending/expired。
- **透传 ref 的校验**：`/input kind:"result"` 的 `payload.artifacts` 与 `call_agent` 的
  `arguments.artifacts` 按本节形状与上限校验（随 `subagentCalls` / `eventWaits` 能力生效，不单独声明
  能力位），通过后交给模型，不做持久化聚合。`call_agent` 的校验不得比 §4.5 固定 schema 更严：schema
  未禁止的条目字段不得导致工具调用失败（可丢弃）；`/input` 请求体维持既有严格校验（未知字段 `400`）。

#### 7.2.1 `publish_artifact`（adapter 工具约定）

内置 adapter（`pi-durable`、`openai-agents`、Python LangGraph）均提供同名工具（D3a/D3b）。参数与返回：

```jsonc
// 参数
{ "path": "reports/q4.pdf",          // 必填，相对 workspace 根
  "name": "q4.pdf",                  // 可选，默认 basename；≤255 UTF-8 字节，不含 / 与控制字符
  "mediaType": "application/pdf" }   // 可选，默认按扩展名推断，失败为 application/octet-stream
// 返回
{ "artifactId": "art_01J…", "name": "q4.pdf", "mediaType": "application/pdf",
  "size": 182044, "digest": "sha256:…" }
```

- 路径经既有 workspace boundary（`guardPath` / 等价检查）解析，符号链接解析后仍须在 workspace 内；
  只接受普通文件。越界、目录、非普通文件返回工具错误，不中断运行。
- 发布时把文件**复制**到 runtime 私有目录（不在 workspace 内，与 workspace 同一持久卷，随 Actor
  休眠保留），复制过程中计算 `size` 与 `sha256`；此后 workspace 原文件被修改或删除不影响已发布内容。
  默认目录为 workspace 根的同级 `.vela-artifacts`；若持久卷直接挂载在 workspace 根，需显式设置
  `VELA_ARTIFACT_DIR` 到该卷上、workspace 根之外的目录。
- 限制：单文件 ≤ `VELA_ARTIFACT_MAX_BYTES`（默认 64 MiB）；每个 submission ≤64 个、合计
  ≤ `VELA_ARTIFACT_MAX_TOTAL_BYTES`（默认 256 MiB）。超限返回工具错误，不中断运行。
- 同一 submission 内重复发布同一 `name` 产生两个独立产出，不覆盖。
- 发布记录（`artifactId`、元数据、私有文件位置）随 adapter 的持久状态保存；crash 恢复与 replay
  依据稳定的工具调用身份去重，不产生重复记录。
- `artifactId` 由 runtime 生成，submission 内唯一，`[A-Za-z0-9_-]{1,64}`。

#### 7.2.2 `GET /submissions/:id` 的 `artifacts`

声明 `features.artifacts: true` 的 runtime 在 `GET` 返回本 submission 已发布的产出，按发布顺序：

```jsonc
"artifacts": [
  { "uri": "vela-runtime-artifact:art_01J…", "name": "q4.pdf",
    "mediaType": "application/pdf", "size": 182044, "digest": "sha256:…" }
]
```

- 形状与上限沿用本节；`uri` 使用 runtime 本地 scheme `vela-runtime-artifact:<artifactId>`，只在该
  runtime 内有意义；`size` 与 `digest` 必填。
- **只含本 submission 发布的产出**（Q25-1）：经 `/input kind:"result"` 注回的子结果 ref 不汇总进来。
- 运行中发布后即可出现，终态后保持不变；§7.2.4 清理内容后仍保留全部已发布引用与元数据，
  `GET /submissions/:id` 仍为 `200`，不删除引用或改变 submission 状态、答案。

#### 7.2.3 `GET /submissions/:id/artifacts/:artifactId/content`

- 认证与其他 runtime 端点相同；仅在 `features.artifacts: true` 时存在。
- `200`：响应体为文件原始字节，`Content-Type` = 发布时的 `mediaType`，`Content-Length` = `size`，
  `X-Content-Type-Options: nosniff`，并带 `Digest` / `Repr-Digest`（值与 §7.2.2 的 `digest` 相同，
  即 `sha256:<hex>`）。
- `404`：submission 或 `artifactId` 未知，或本地文件已按 §7.2.4 清理；已发布元数据仍可从 `GET`
  读取。文件只能按 `artifactId` 读取，不接受路径。

#### 7.2.4 Runtime 本地产物保留期（E1）

- 三个内置 adapter 自动清理**已终态 submission 自身发布的本地文件**。默认从进入终态
  （`done` / `error` / `unanswered`，按 adapter 的既有状态集合）起保留 7 天；
  `VELA_ARTIFACT_RETENTION_DAYS` 可配置非负整数天，`0` 禁用。不从发布时间、文件 mtime 或 admission
  时间起算；仍可恢复或等待输入的 submission 与未到期 submission 不清理。OpenAI Agents 在
  `VELA_DURABLE_PENDING` 关闭时，没有 live run 的 `interrupted` submission 视为已结束，
  从记录的 `updatedAt` 起算。启用 durable 模式后，仍为 `interrupted` 的旧记录也会保留，
  直到进入 `done`、`error` 或 `unanswered`。
  清理完全在 runtime 本地执行，不请求控制面。
- 启动/重新打开并恢复后异步扫描，运行中每小时扫描一次，休眠或关闭时停止；到期不保证即时删除。清理幂等且尽力执行，
  失败记录日志、后续扫描或重启重试；部分删除不改变元数据，已经打开的下载不强制中止。
- 只删除持久发布记录指向的私有文件；不删除 workspace 源文件、未发布文件、外部 URI 内容或控制面
  导入副本。checkpoint、submission、工具/会话历史及 artifact 元数据均保留，§7.2.2/§7.2.3
  分别返回原引用和内容 `404`。终态时间持久保存，重启或重复 submit 不重置保留期。pi-durable 的
  submission 不含完成时间，使用独立持久文档保存首次确认终态的观察时间（GET 或扫描），因此可能
  比实际终态晚开始计时；升级前的产物同样适用，最终可清理，不改既有 submission 存储或 wire 格式。
  Python LangGraph 要在重启后清理此前发布的文件，必须通过 `VELA_STATE_DIR` 启用 `FileStateStore`，
  以保留清理所需的 submission 与发布记录。
- 重复 `requestId` admission 仍返回原 submission，publish replay 仍复用原 artifactId/元数据，
  不重新发布已清理内容。清理不改变非终态恢复、`/input`/cancel 幂等语义；终态不因重试或重启复活。
  控制面 D3c 的 artifact TTL 独立作用于导入控制面存储后的副本。

### 7.3 `config`：配置版本引用

`POST /submissions` 请求体增加可选 `config`，`GET /submissions/:id` 回显：

```jsonc
"config": { "revisionId": "rev_01H...", "digest": "sha256:..." }
```

- 只是**引用**：配置内容（Prompt、OCI Skill、MCP、模型参数）由控制面在 Actor 侧物化（例如只读挂载），
  不经协议传输。
- runtime 若能获知当前已物化配置的 digest，必须校验一致，不一致 → `409 {"error":"config
  mismatch"}`，防止旧配置执行新请求；不能获知则仅记录与回显（用于审计与回滚定位）。
- 生效边界：配置切换只发生在 submission 之间，不改变已 admitted 的 run。
- 重复 `requestId`：先按 `requestId` 去重，命中即返回既有 submission，`config` 以首次 admission 为准；`echo` 与 `verify` 都不比较、不覆盖，也不返回 `409`。`verify` 的 digest 校验只作用于新 admission（避免已在旧配置下运行的请求因配置切换后的重试被误判失败）。
- `digest` = `"sha256:"` + 配置对象按 RFC 8785（JCS）规范化后 UTF-8 字节的 SHA-256 十六进制；控制面保存
  并返回这份规范化字节，任何一方可对返回的配置原样复算 digest（决策 O）。
- `features.configRevision`：`false` | `"echo"`（仅记录回显）| `"verify"`（校验 digest）。

#### 7.3.1 Actor 配置挂载（#176）

为通过物化门控的 `verify` binding 派发带 `config` 的新请求时，控制面必须先将其 OCI bundle
以只读方式挂载到 `VELA_CONFIG_DIR`，并确认请求所需 digest 已挂载。该环境变量由部署设置，
未设置或为空时使用 `/run/vela/config`。同一挂载可以包含多个 revision。每个 revision 层包含
一份 `config.json`、`manifest.json` 和可选的 skill 内容。门控与切换见
[Actor Delivery §3.4](actor-delivery.md#34-4-dedicatedshared-休眠唤醒active-switch-与-substrate-版本门槛)。

```text
${VELA_CONFIG_DIR:-/run/vela/config}/
  revisions/
    sha256-<64hex>/
      config.json
      manifest.json
      skills/<skill-name>/...
  pricing/<version>/sha256-<64hex>/table.json   # 为 #209 平台价格层预留
```

- `config.json` 必须是控制面保存的原始 JCS UTF-8 字节，无 BOM 和末尾换行。配置 schema 与
  规范化规则见 [AgentConfigRevision §2](agent-config-revisions.md#2-配置-schema-与-rfc-8785-规范化)。
- `manifest.json` 是 UTF-8 JSON 对象。v1 必填字段为整数 `schemaVersion:1`、字符串
  `configDigest` 和数组 `skills`。`configDigest` 必须与目录名及 `config.json` 的实际 digest
  一致。无 skill 时 `skills` 为 `[]`。每项必填字符串 `name`、`image`、`digest`、`path`。
  `name` 为已解析且在 revision 内唯一的 DNS-1123 label，`image` 为已固定 digest 的 OCI 引用，
  `digest` 为该引用的 `sha256:<64hex>` 后缀，`path` 必须为相对该 revision 根目录的
  `skills/<name>`。每项对应物化的 skill。manifest 不携带 `revisionId`、租户或 Agent 身份。
- 每个 revision 使用独立、不可变的 OCI layer。控制面只能在同一租户内按
  `(tenant_id, configDigest, sorted skill digests, schemaVersion)` 复用。每层须有租户限定
  envelope，registry path、模板及缓存元数据按租户隔离。同一 `configDigest` 若解析到不同
  skill 内容须拒绝物化。bundle 不得包含凭据、环境变量内的凭据值、本地缓存路径或 egress
  规则。`config.json` 中的非密钥 `credentialRef` 原样保留。构建与激活见
  [Actor Delivery §3.2](actor-delivery.md#32-2-configmapvolumesubstrate-模板文件与-bundle-内容)。
- `pricing/` 为 D5 的独立平台价格层预留。该层与 `revisions/` 并列参与 binding composite，
  可改变 `bundleDigest`，不进入 `config.json`、revision manifest 或 `config.digest` 的计算。
  价格表的 schema、引用与校验见 [D5 规格](run-budget.md#32-单价快照与缺价d5)。

`config.json` 示例向量。下面两行是完整文件字节，各自独立，无末尾换行。以 UTF-8 执行
`printf '%s' '<配置行>' | shasum -a 256`，将输出的十六进制摘要加 `sha256:` 前缀。

```json
{}
```

对应 `manifest.json`：

```json
{
  "schemaVersion": 1,
  "configDigest": "sha256:44136fa355b3678a1146ad16f7e8649e94fb4fc21fe77e8310c060f61caaff8a",
  "skills": []
}
```

```json
{"prompt":"你好","skills":[{"image":"registry.example/ns/skill@sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef","name":"demo"}]}
```

对应 `manifest.json`（skill 镜像引用仅作示例）：

```json
{
  "schemaVersion": 1,
  "configDigest": "sha256:38c4b5485e6c13db1a1bc9a91d4fc814bdd002a47f59685ff028d8d991575d03",
  "skills": [
    {
      "name": "demo",
      "image": "registry.example/ns/skill@sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
      "digest": "sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
      "path": "skills/demo"
    }
  ]
}
```

#### 7.3.2 新准入、回显与恢复

- 两种模式均须先按 `requestId` 查重。命中直接返回既有 submission，不读取挂载、不比较或
  覆盖 `config`，也不因传入的 `config` 返回 `409`。并发重复提交仍以首次受理结果为准。
- `echo` 必须接受任意非空 digest 字符串，只持久化并回显引用，跳过挂载读取及 digest 比较。
  控制面可发送引用供 `echo` 回显，这条路径无需物化配置。`configRevision` 缺省或为 `false`、
  或 Agent 无 active revision 时，控制面省略 `config`。新 admission 未附 `config` 时沿用无配置
  引用行为，旧记录恢复时同样保留引用缺省。
- **Digest 格式（Q8）**。`verify` 的新 admission 在插入 submission 前必须校验 `config.digest`
  符合 `^sha256:[0-9a-f]{64}$`。格式错误时，必须在访问任何配置文件前返回
  `400 {"error":"invalid config"}`。只从已验证的十六进制部分构造
  `revisions/sha256-<64hex>/config.json`，不得直接拼接 wire 字符串，也不得用 `revisionId`
  寻址。`revisionId` 用于审计与回显。
- **H2（Q1）**。`verify` 必须读取请求引用的已挂载 `config.json`，对精确文件字节计算
  SHA-256，不重新序列化。目录或文件缺失、不可读、配置损坏或哈希不一致时返回
  `409 {"error":"config mismatch"}`，不创建 submission。配置校验失败不得使 `/readyz`
  失败。不同 `revisionId` 可引用同一份字节。控制面负责将固定 `{revisionId,digest}` 与租户
  请求准入作为同一逻辑步骤，并与 active revision 切换串行化。派发及重试使用该 pin。
- `verify` 通过后，runtime 必须使用同一份已校验的配置字节，并将 `config` 引用与 submission
  一起持久化。重启、冷启动和正常 wake 继续使用原引用。§4.7 的 `prepare-sleep`、wake 后的
  `pendingInputs` 和 `wake` → `readyz` → `/input` 规则继续适用。

#### 7.3.3 输入创建的 submission

§6 的 `/input` 若创建独立 submission 并返回 `createdSubmissionId`，runtime 必须在受理时
持久化该子 submission 对被寻址 submission 的 `config` 继承，包括引用缺省。有引用时，
`verify` 子 run 用所继承引用对应的已物化配置，`echo` 子 run 记录并回显该引用。已有 run
上的 `steer` 或 targeted input 保留原配置。`/input` 不携带配置覆盖字段。

§4.2 和 §6 的收据规则照常适用。`submissionId` 回显被寻址的 submission，同 key、同归一化
payload 先重放原 `202`、`inputId` 和原 `createdSubmissionId`（含缺省），不再次执行继承或
访问挂载。同 key 换 payload、已解决 target 换 key 和在终态投递新 message 的既有 `409`
继续适用。控制面通过同步和后台 input receipt 跟踪子引用。子 submission 未确认终态时
必须保留其所需 revision，即使被寻址的 submission 已进入终态。回滚后的收据补偿边界见
[部署契约](../control-plane/deploy/kubernetes/README.md#runtime-state-location-and-revert-176)。

### 7.4 单次 run 预算（#186 增量提案，待评审）

本节为非规范性内容，§8 / §9 未变更。[设计文档](run-budget.md)记录 D1–D6
及拟增 TCK 断言。以下扩展以预算能力协商并显式启用为前提。

- `features.runBudget` 拟用 `false` | `"fail"` | `"fail+pending"`。
  `POST /submissions` 拟新增可选 `runBudget`，携带当前 submission 的有效额度、
  上界、最小输出、模式及 `pricing:{version,digest}`。首次 admission 校验并持久化单价快照。
  Runtime 保留未终结 run 引用的快照。控制面保留整树固定版本并为后代物化。
  新 admission 缺少匹配快照时返回 `400 {"error":"budget pricing snapshot unavailable"}`，
  已接收的重复 `requestId` 重放原 submission。§7.3 的 `config` 引用和校验不变。
  拟议 `pricing` 为必带的快照引用，两字段均为字符串。`version` 匹配
  `^[a-z0-9][a-z0-9-]{0,63}$`，`digest` 匹配 `^sha256:[0-9a-f]{64}$`，按单价表 JCS UTF-8
  字节计算。表由控制面在派发前物化到 Actor 的本地只读挂载。
  缺少引用或引用格式错误时，新 admission 同样返回上述 `400`。
  [D5 表格式与物化](run-budget.md#32-单价快照与缺价d5)
- 超限终态拟复用 `status:"unanswered"`，增加 `reason:"budget_exhausted"`。
  可续批时由 runtime 按 §4.1 登记稳定、持久的 `kind:"budget"`，由控制面按 §4.2
  经 `/input` 投递决策。挂起、休眠、唤醒和收据沿用 §4.1、§4.2 和 §4.7。
  `features.runBudget:"fail+pending"` 视同挂起类能力，非终态的 `GET /submissions/:id`
  必须返回 §4.1 的 `state`。同时声明 `suspend:true` 时，必须支持 §4.7 的挂起态休眠和唤醒。
- `reject` 和任意合法的 `error` 按 §4.2 将错误作为有界中立合成消息写回 run 并继续。
  `code:"expired"` 使用固定的过期文本，其余 error code 使用 `Budget approval failed.`。
  合成消息计入调用前输入上界。历史未压缩且输入只增不减时，下一次调用前检查走正常的
  `budget_exhausted` 路径。若 adapter 压缩历史并保留错误消息，调用仍须通过预算检查。
  每个有效额度代次只登记一个预算 pending，批准提高有效额度后开启新代次。
- 子调用拟在 `subagent_call` 的顶层 `pendingInputs[].budgetReservation` 放置可选预留元数据，
  在对应的 `result` / `error` payload 放置可选结算元数据，
  在子 submission 的终态 GET 增加可选的自身预算扣减。控制面先派发并结算子树，再向父 submission
  投递结果。§7.1 的 `usage[]` 继续只报告本 submission 用量。
  Runtime 只做本地检查、登记意图和消费控制面注回的数据。

### 7.5 Submission identity

#184 为 `POST /submissions` 增加可选的顶层字段 `tenantId` 和 `agentId`，用于工具幂等键的租户与 Agent 作用域。

- **来源**。shared 和 dedicated 路径的 Dispatcher 都只从已加载的 pinned binding 派生这两个值，并在发送前
  断言其与请求记录一致。请求沿用 runtime bearer 鉴权。租户请求体、prompt、query 和配置 manifest 均不提供这两个值。
- **格式与校验**。支持 §7.5 的 runtime 只在新 admission 校验身份。两个字段可同时省略。出现以下任一情况时返回 `400`。
  - 只提供了一个字段。不得从环境变量补齐。
  - 任一字段的 JSON 类型不是字符串。
  - `tenantId` 为空、仅含空白字符，或 UTF-8 编码超过 128 字节。
  - `agentId` 不是 UUID。
- **受理与恢复**。先按 `requestId` 去重，命中时直接返回原 submission，不校验、比较或覆盖身份。新 admission
  接受大小写及混合大小写的 UUID。控制面发送规范小写 UUID。runtime 将收到的两个字符串原样随 submission 持久化，
  恢复与重放使用首次持久化的身份。`/input`（含 `kind:"message"`）不得携带或覆盖身份。
  `GET /submissions/:id` 不回显这两个字段。
- **兼容回退**。完整的 submission 身份优先。两套身份均可用但不一致时，runtime 使用 submission 身份并告警一次。
  比较时 `tenantId` 按原字符串匹配，Agent UUID 的十六进制字母忽略大小写。用于持久化和工具键计算的值仍保留原样。
  两个字段均缺省的新请求和没有身份的旧记录沿用 `VELA_TENANT_ID` / `VELA_AGENT_ID` 回退。任一变量缺失或为空白时，
  工具仍执行，但省略幂等键。恢复旧记录时不得借用后续请求的身份。工具键的构成和启动告警见
  [recovery X1](runtime-recovery-semantics.md#x1-external-effects-and-idempotency)。
- **能力与升级**。`features.submissionIdentity` 为可选布尔值。runtime 只有在实现身份持久化、按持久化身份计算工具键，
  并通过相应 TCK（含重启恢复与重放）后才声明 `true`。旧 runtime 按 §2 忽略新字段并继续使用 env/none，因此控制面
  可先于 runtime 升级。控制面无法判断是否使用工具幂等键，因此对所有缺少该能力（`false` 或缺省）的 dedicated Actor
  告警，每个 Actor client 实例最多一次。准入保持兼容，runtime 继续使用 env/none。

### 7.6 按请求选择模型（#397 增量，已实现）

本节为规范性内容，§8 / §9 已同步维护者批准的增量条目；三个内置 adapter 均已通过
TCK `modelSelection` 组并在支持的配置下声明 `modelSelection: true`。
[设计文档](model-selection.md)记录决策、数据流与失败模式。以下扩展以能力协商并显式声明为前提。

- `features.modelSelection` 为可选布尔值，缺省或 `false` 表示不支持。仅当实现按
  submission 固定模型、恢复沿用、支持会话内逐轮切换且不静默回退，并通过 TCK 验证
  后声明 `true`。
- `POST /submissions` 增加可选顶层字段 `model`，值为具体 `ModelRef`：

  ```json
  "model": {"provider": "agentgateway", "id": "gpt-6-astra"}
  ```

  `provider` 与 `id` 均为字符串，去除首尾空白后非空，各自 UTF-8 编码不超过 128 字节；
  对象只允许这两个字段，按原始字符串精确匹配、区分大小写。控制面只向声明
  `features.modelSelection: true` 的 runtime 发送该字段；未声明的 runtime 不得收到它。
- **准入校验与去重。** 先按 `requestId` 去重：命中时直接返回既有 submission，不校验、
  比较或覆盖 `model`。新 admission 中形状非法返回 `400 {"error":"invalid model"}`；
  模型不在 runtime 可用模型集合（gateway 列表或凭据）中返回
  `400 {"error":"model not available"}`，不创建 submission。允许集合由控制面负责，
  runtime 不重复解析配置版本。
- **固定语义。** `model` 与 submission 一起持久化；恢复、重放和进程重启沿用该值，
  只作用于该 submission 的所有模型调用（含工具循环、重试、pending 恢复与休眠/唤醒）。
  同一会话内后续未携带 `model` 的 submission 使用 runtime 默认模型；声明能力的 runtime
  必须支持同一会话内逐轮切换模型，取代当前“会话固定其模型”的行为。
- **`/input` 与子调用。** `steer` 与带 `target` 的输入沿用被寻址 submission 的模型；
  `/input kind:"message"` 创建独立 submission 时继承目标 submission 的 `model`
  （含缺省），`/input` 不新增模型覆盖字段。`call_agent` 创建的子请求不继承父
  submission 的模型，按子 Agent 自己的默认解析。
- **查询。** 声明能力的 runtime 在 `GET /submissions/:id` 返回
  `"model": ModelRef`，表示实际使用的有效模型；既有 `answer.provider` /
  `answer.model` 必须与该值一致。未声明能力的 runtime 不返回该字段。
- 未携带 `model` 的既有请求行为、`GET /submissions/:id` 其他既有字段以及 v1/v2 既有
  语义保持不变。实现并通过 TCK 的 runtime 声明 `modelSelection: true`。

## 8. 能力矩阵 v2（建议取值与降级）

| 能力 | pi-durable 建议 | OpenAI Agents 建议 | LangGraph（Python）实测 | 缺失时降级 |
| --- | --- | --- | --- | --- |
| `cancel` | `"cooperative"`（阶段 1；阶段 2 可 `"abort"`） | `"cooperative"`（`AbortController`，工具可能已执行） | `"cooperative"`（运行中 `bash` 杀进程组，取消即时落终态） | 隐藏取消按钮 |
| `approvals` | `"live+decisions"`（park+signal，需新增登记表） | `"live+decisions"`（`interruptions`+`state.approve/reject`，待验证） | `"live+decisions"`（仅 `VELA_DURABLE_PENDING=1`；默认缺省） | 工具 fail-closed；不显示待审批 |
| `subagentCalls` | `true`（`call_agent` 工具 park） | `true`（`call_agent` 恒 `needsApproval`，待验证） | `true`（仅 `VELA_DURABLE_PENDING=1`；默认缺省） | 不注册 `call_agent` 工具 |
| `eventWaits` | `true`（同上，`wait_for_event`） | `true`（同上，待验证） | `true`（仅 `VELA_DURABLE_PENDING=1`；默认缺省） | 不注册 `wait_for_event` 工具 |
| `inputInjection` | `"steer+followUp"`（`whenBusy`） | `"steer"` 或 `false`（SDK 无原生命中排队语义） | `false`（缺省；不实现 §6 队列语义；untargeted message 由 envelope 501 拒绝，targeted 走 target/kind 校验 404/400） | 只读，隐藏注入入口 |
| `handoff` | `"history"`（子 conversation 可作来源） | `"live+history"`（`RunHandoffCall/Output`） | `false`（缺省；单 agent） | 只展示普通工具 |
| `agentIdentity` | `"history"` | `"live+history"` | `false`（缺省；单 agent） | 不显示 agent 列/图 |
| `runUsage` | `"final"` | `"final"`（`RunResult` usage 聚合） | `"final"` | 不计量 / 不做配额 |
| `artifacts` | `true`（D3a/D3b：`publish_artifact` + `GET` 本 submission 产出 + §7.2.3 content） | `true`（D3b：同一完整路径） | `true`（D3b：同一完整路径） | 不展示产物 |
| `configRevision` | `"echo"`（物化校验随 `AgentConfigRevision` 升 `"verify"`） | `"echo"` | `"echo"` | 不记录配置版本 |
| `modelSelection` | `true` | `true` | `true`（仅文件 store / `durableResume` 配置；内存 store 不声明） | 不发送 `model`；目录 `selectable:false`，显式选择返回 `400 model selection not supported` |
| `submissionIdentity` | `true`（PostgreSQL） | `true`（文件 store） | `true`（文件 store）；内存 store 为 `false` | env/none；所有缺能力的 dedicated Actor 告警，准入兼容（§7.5） |
| `fullOutput`（可选） | 保持 `"path-only"`；若做下载另议 | 同 v1 | `"none"`（`toolCallFullOutput:"none"`） | 不提供下载 |

- **诚实声明原则**：capabilities 的取值等于当前**实测**行为，不等于路线图。未实现/未验证的能力
  （如 pi-durable 的 approvals、SDK 的 interrupted-run resume）在就绪前一律 `false`。§7.2
  `features.artifacts` 仅在 adapter 同时实现 `publish_artifact`、`GET` 本 submission 产出与 §7.2.3
  content 时声明；D3a/D3b 后三个内置 adapter 均为 `true`。
  `/input` result 与 `call_agent` 的 artifacts 校验/透传随挂起类能力（`VELA_DURABLE_PENDING=1`）生效，
  不单独声明能力位。`openai-agents` 的 `handoff`/`agentIdentity` 仅在显式 `VELA_HANDOFF_DEMO=1`
  时声明（TCK 组 7 在该模式下覆盖）；默认单 agent 省略；`pi-durable` 未实现即不声明（缺席/false），
  TCK 组 7 校验缺席后跳过。LangGraph 的 `durableResume` 仅在配置 `VELA_STATE_DIR`（文件 store）时为
  `true`，内存 store 时为 `false`；其余挂起类能力仅在 `VELA_DURABLE_PENDING=1` 时声明。
  三个内置 adapter 的持久化配置经 §7.5 TCK 验证后声明 `submissionIdentity: true`，此能力独立于挂起开关。
  Python SDK 参考 adapter 省略此能力。
- **降级一律 additive**：消费方先读 `features`，缺什么关什么 UI/路径，不能因为缺能力而报错或回退到
  不安全默认（例如无 approvals 时不能自动放行工具）。

## 9. 协议字段变更清单（v1 → v2 additive diff）

**端点（新增，全部可选）**

- `POST /submissions/:id/cancel`（§3）。
- `POST /submissions/:id/input`（§4/§6，审批、子调用结果、事件、消息合一；`payload` ≤256 KiB，超出
  `413`；`kind:"message"` 创建独立 submission 时 202 可附加 `createdSubmissionId`）。
- （可选，未在本文细化）`GET /submissions/:id/tools/:callId/output`，v1 已 reserved 给 v2，用于
  `fullOutput` 超 path-only 的受限下载。

**既有端点语义调整**

- `POST /prepare-sleep`：所有 in-flight run 均为 `interrupted` 时必须成功（§4.7）；有 `running` 仍 `409`。
- `POST /submissions`：请求体增加可选 `config`（§7.3）；digest 不一致 `409`。
- `POST /submissions` 增加可选且成对的 `tenantId` / `agentId`（§7.5）。支持 §7.5 的 runtime 只在新 admission
  执行身份校验。仅提供一个字段、任一字段类型不是字符串、`tenantId` 为空或仅含空白字符或 UTF-8 编码超过 128 字节、
  `agentId` 不是 UUID，均返回 `400`。runtime 接受 UUID 的大写和小写，并保留原字符串。重复 `requestId` 命中时
  跳过这些校验。旧 runtime 按 §2 忽略这两个字段。
- `POST /submissions`：请求体增加可选 `model`（§7.6）。控制面只向声明 `features.modelSelection: true`
  的 runtime 发送；新 admission 形状非法 `400 invalid model`，模型不在 runtime 可用模型集合
  `400 model not available`；重复 `requestId` 先重放原结果，不校验或比较 `model`。
- `GET /submissions/:id`：增加可选 `pendingInputs`（权威视图）、`state`（仅非终态，§4.1）、`usage`、
  `artifacts`、`config`；声明 `modelSelection` 时另返回 `model`（§7.6）。

**capabilities（新增 key / 扩展取值）**

- `cancel`：v1 key，v2 取值扩展为 `"cooperative"` / `"abort"`（v1 只有 `false`/`true`）。
- `approvals`：新增，`false` | `"live"` | `"live+decisions"`。
- `subagentCalls`：新增，`false` | `true`。
- `eventWaits`：新增，`false` | `true`。
- `inputInjection`：新增，`false` | `"steer"` | `"followUp"` | `"steer+followUp"`。
- `handoff`：新增，`false` | `"live"` | `"history"` | `"live+history"`。
- `agentIdentity`：新增，`false` | `"live"` | `"history"` | `"live+history"`。
- `runUsage`：新增，`false` | `"final"` | `"live+final"`。
- `artifacts`：新增，`false` | `true`（三个内置 adapter 在 D3a/D3b 后均声明 `true` 并实现 §7.2.1–7.2.3）。
- `configRevision`：新增，`false` | `"echo"` | `"verify"`。
- `modelSelection`：新增，`false` | `true`（§7.6；三个内置 adapter 在对应持久化配置下已通过 TCK 并声明 `true`）。
- `submissionIdentity`：新增，`false` | `true`（§7.5）。
- `suspend`：key 不变，v2 下含义扩展——同时声明任一挂起类能力时必须支持挂起态休眠（§4.7）。
- 其余既有 key（`toolCall*`、`thinking`、`images`、`usage`、`durableResume`）取值与语义不变。

**progress 快照（additive）**

- `state` 增加 `"interrupted"`（有未解决 pending 且无工具执行，§4.1）。
- 新增 `pendingInputs[]`（§4.1）；`runUsage` 为 `"live+final"` 时新增 `usage[]`。
- `tools[]` 元素增加 `agent`；`kind` 的取值集合增加 `"handoff"`。

**`ToolCallRecord`（additive）**

- `kind` 增加 `"handoff"`。
- 新增可选 `agent`。
- `adapter` 仍是可选、`ref` 不透明；v2 建议 `adapter.ref` 至少标明 harness 与存储行/trace，便于
  控制面不解析但可关联。

**v1 不变**：所有 v1 端点、`submissionId`/`status`/`answer` 语义、`ToolCallRecord` 既有字段、
`/capabilities` 既有结构、错误体 `{"error":...}` 与状态码全部保持。

## 10. 实现与验证计划

### 10.1 Adapter seam 落地

- `HarnessAdapter`（`runtime/src/harness/adapter.ts`）**增可选方法**（不改现有签名）：
  - `cancel?(submissionId: number, options?: { reason?: string }): Promise<CancelResult>`；
  - `input?(submissionId: number, payload: InputPayload): Promise<InputResult>`；
  - `capabilities()` 的返回类型 `CapabilitiesFeatures` 增可选字段（`protocol.ts` 递增
    `PROTOCOL_VERSION` 到 `"2"`，v1 字段保留）。
- `server.ts`：新增两条路由（cancel/input），复用现有鉴权/体解析/错误映射；能力缺失时返回
  `501 {"error":"not supported"}`（复用 `AdapterUnsupportedError`）。
- **pi-durable adapter**：`cancel` → `runtime` 的 `Harness.abortSubmission`（需在 `AgentRuntime` 暴露
  中立转发）；`input` → `Conversation.submit({type:"input", content, whenBusy})`；挂起类能力用
  park + `Harness.signal` 桥（`tool_approval`、`call_agent`、`wait_for_event` 共用一个登记表）。
- **openai-agents adapter**：`cancel` → `run.abort.abort()`；挂起类能力 → 基于 `interruptions` +
  `state.approve/reject` + `RunState` 持久化（需先验证 interrupted-run resume 与跨休眠恢复）；
  `handoff` → `RunHandoffCall/Output` + `agent` 字段（已落地，见 §5 现状）；`agent.asTool` 阶段后续。
  §7.3.3 配置继承 N/A。该 adapter 未声明 `inputInjection`，`/input` 不创建子 submission。
- **`runUsage` / `config` / `artifacts`**：三个 adapter 均已落地 `"final"` / `"echo"`；D3a/D3b 后三个 adapter 均提供
  `publish_artifact`、本 submission 的 `GET artifacts[]` 与 §7.2.3 content，并声明 `features.artifacts:true`。
  挂起类能力开启时仍对 `/input`/`call_agent` 引用做校验/透传，子结果不聚合，模型自由文本不解析。
  `configRevision:"verify"` 与控制面收尾导入仍待后续阶段（控制面上传/下载端点见批次 5.3）。

### 10.2 control-plane / Console / Studio

- control-plane：新增代理路由 `POST /v1/requests/:id/cancel`、`POST /v1/requests/:id/input`；SSE
  `progress` 与 `GET /v1/requests/:id` 透传 `pendingInputs`；角色/审计与幂等透传（§4.3）。
- control-plane artifact API（批次 5.3，`docs/artifacts.md`）：`POST/GET /v1/artifacts`、
  `GET/DELETE /v1/artifacts/:id`、`GET /v1/artifacts/:id/download-url` 与 token 鉴权的
  `PUT /v1/artifacts/upload/:token`、`GET|HEAD /v1/artifacts/download/:token`；响应返回 metadata
  与仅含 §7.2 字段的 `ref`（≤2 KiB），删除经 `deleting` 状态可重试/GC。Q25/D3a/D3b 已修订 runtime
  侧暴露规则，控制面收尾导入与 `producedArtifacts` 留给 D3c。
- control-plane 挂起编排（**协议外**，单独设计文档）：一个通用的「等待外部事件」状态机，统一承载
  `subagent_call` 子请求派发（调用树、白名单、深度/扇出/预算、环检测、取消级联）、`event` 路由、
  pending 超时，以及「wake → `/input`」投递。`AgentConfigRevision` 的 `pending_approval` 与 Policy
  Hook 将复用同一状态机。需要 DB 迁移（调用树与等待登记表）。
- Console：取消按钮（按 `features.cancel` 门控）、待审批卡片（按 `features.approvals`）、
  子调用/事件等待状态与调用树链接（按 `features.subagentCalls`/`eventWaits`）、agent/handoff 列
  （按 `features.handoff`）。
- Studio：走同一租户契约，无需另造字段。

### 10.3 协议 TCK（Technology Compatibility Kit）

TCK 是 v2 的**可执行定义**，也是 v2 冻结（及冻结后 additive 变更）与第三方 adapter 接入的唯一验收标准。

- **当前实现**：`tck/`（零依赖 Node ESM）已实现用例组 1、2、3、4、5、6、7、8、9 以及 v2 §7.6
  的 `modelSelection` 组（支持 `TCK_MODEL_SELECTION_REQUIRED=1` 强制要求能力声明），支持
  `TCK_TARGET_URL` 指向外部第三方 runtime；两个内置 adapter 与 LangGraph（Python）adapter 均通过。
  组 7 按 `features.handoff`/`agentIdentity` 门控：`openai-agents` 在 `VELA_HANDOFF_DEMO=1` 下实际执行
  多 agent 脚本化 handoff（按 `kind:"handoff"` 识别、不依赖工具名；`/tools` 记录、`agent`/
  `handoffFrom`/handoff `parentCallId` 链、普通工具 `parentCallId:null`、live progress、分页、重启
  持久化、摘要 ≤512 且非全文），`pi-durable`/`langgraph` 校验两项能力诚实缺席后跳过；组 9 默认关闭态
  校验两项能力缺席。组 8 的 artifacts 子用例在 `VELA_DURABLE_PENDING=1` 下校验
  `/input`/`call_agent` 透传与校验；`features.artifacts` 门控的 D3a/D3b `publish_artifact` 子用例对
  三个内置 adapter 均实际执行（发布、`GET`/§7.2.3 内容、越界/目录/超限拒绝、源文件修改后内容不变、重启不重复）。
- **挂起态休眠验证环境（组 5）**：TCK 为组 3/4/5/6/8 的子进程注入 `VELA_DURABLE_PENDING=1`，组 3/5
  另加 `VELA_APPROVAL_TOOLS=bash`，LangGraph 子进程另注入临时文件 `VELA_STATE_DIR`、workspace、
  mock `VELA_LLM_BASE_URL`/`VELA_LLM_MODEL=mock-model`/`VELA_LLM_API_KEY` 与唯一
  `VELA_HARNESS_ID`/`VELA_API_TOKEN`；组 1/2/9 默认关闭 pending 能力。冻结时 LangGraph 全量 TCK 实测
  `tests 45` / `pass 42` / `fail 0` / `skipped 3`，该 42 pass 即包含组 5 在
  `VELA_DURABLE_PENDING=1` + `VELA_APPROVAL_TOOLS=bash` + 文件 `VELA_STATE_DIR` 下的跨进程休眠/唤醒；
  3 个 skip 为能力诚实缺席（组 8 `verify`、组 7 handoff/agentIdentity、组 6 `inputInjection`）。
- **CI**：内置 TS adapter 由 `runtime` job 的 TCK 步骤覆盖；LangGraph（Python）由独立
  `python-langgraph` job（`sdk/python/**` 或 `tck/**` 变更触发）安装 pinned 依赖后运行
  `compileall` + Python unittest 与 `TCK_ADAPTERS=langgraph` 全量 TCK（不需要 PostgreSQL 或 runtime
  构建）。
- **组 6 clarification 覆盖**：内置 adapter（`pi-durable`/`openai-agents`/`langgraph`）均无生成
  `clarification` pending 的内置工具，相关用例覆盖 target 校验（未知 target 404、非 clarification target
  400）。同一 `python-langgraph` job 另用 `tck/fixtures/clarification_server.py` 运行独立的确定性 fixture，
  由 Python SDK `RuntimeServer` 提供实际 HTTP/SSE 接口，`ReferenceAdapter` 通过测试脚本产生
  `clarification` pending。用例覆盖 GET/SSE 挂起、正常重启后保留 pending、无 target 的 message 保留 pending、
  带 target 的回复恢复原 submission，以及幂等重放/冲突和终态拒绝。fixture 与内置 adapter 的能力测试分开运行。
- **黑盒**：独立程序，只经 HTTP 调用被测 runtime，不 import 任何 adapter 代码；Python/Go/TS adapter
  共用同一套。
- **按能力选测**：先读 `/capabilities`，只执行声明能力对应的用例；声明了却不通过即失败，未声明则
  跳过（并校验降级行为，如未声明 `approvals` 时需审批的工具必须 fail-closed）。
- **确定性模型**：TCK 内置一个 mock 模型端点（OpenAI 兼容），被测 runtime 指向它；每个用例以脚本
  控制模型逐轮输出（例如「第 1 轮调用 `call_agent`，收到结果后第 2 轮给出答案」），不依赖真实 LLM。
- **挂起编排桩**：TCK 自身扮演控制面，负责解决 pending、驱动 `prepare-sleep`/`wake`。
- **运行方式**：本地对单进程 runtime 运行（CI 可跑）；集群用例（Substrate 真实休眠/唤醒）作为扩展集。

用例清单（每条对应一个或多个 capability）：

1. **基础（v1 回归）**：capabilities 结构；submit 幂等；status/answer 终态；SSE 顺序与终态关流；
   tools 分页稳定性；错误体与状态码。
2. **cancel**：running 中 cancel → 终态 `unanswered` + `reason:"aborted"`；重复/并发 cancel 幂等；
   终态后 cancel `200`；cancel 后 `prepare-sleep` 成功。
3. **approval**：需审批工具 → `interrupted` + `pendingInputs`；`approve`/`reject`（含改参）→ 继续；
   重复/冲突 `idempotencyKey`；`target` 未知/kind 不匹配；`expiresAt` 过期按 `error` 继续。
4. **subagent_call / event**：`call_agent` / `wait_for_event` 登记 pending → `result` 注回 → 模型
   看到结果并完成；`error` 注回后 run 继续；多个并行 pending。
5. **挂起态休眠**：任一挂起类 pending 存在时 `prepare-sleep` 成功 → `wake` → `GET` 的
   `pendingInputs` 与休眠前一致 → `/input` 恢复并完成。running 时 `prepare-sleep` 仍 `409`。
   挂起期间 `GET` 的 `state` 为 `interrupted`，与 progress 快照一致；终态 `GET` 不含 `state`。
6. **input / message**：busy 时 `steer`/`followUp`；busy `reject` `409`；`followUp` 与 idle 新 run
   返回 `createdSubmissionId` 且可通过 `GET` 跟踪答案/进度；终态（`done`/`unanswered`）`409`；
   同 key 重放/冲突（含省略 `mode` 与显式 `"followUp"` 等价）；内置 adapter 用例覆盖
   `clarification` 的 target 校验，Python SDK fixture 覆盖从挂起到带 `target` 回复并恢复的流程（见上）。
7. **handoff**：`kind:"handoff"` + `agent` + `parentCallId` 链；`/tools` 透传。
8. **预留字段**：`runUsage` 形状与必填项；`config` 回显，`"verify"` 下新 admission digest 不一致 `409`、重复 `requestId` 返回既有 submission；
   `artifacts` 形状与上限（经 `/input kind:"result"` / `call_agent` 校验，随 `subagentCalls`/`eventWaits`
   执行；`GET` 暴露按已拍板 L 暂缓，未声明 `features.artifacts` 时 `GET` 不得出现该字段）。
   组 8 运行在 `VELA_DURABLE_PENDING=1` 下；默认关闭由组 9 校验能力诚实缺席。
9. **兼容**：v1 消费方对 v2 runtime 行为不变；未知字段被忽略；`/capabilities` 声明与实际行为一致。

### 10.4 分阶段与验收点

| 阶段 | 内容 | 验收点 | 当前状态（2026-12-22） |
| --- | --- | --- | --- |
| **1 TCK 骨架 + cancel** | TCK 框架、mock 模型、用例 1/2/9；cancel 端点、seam 可选方法、两 adapter cooperative、control-plane 代理 | 两 adapter 通过用例 1、2、9 | **完成（2026-12-21）**：TCK 骨架 + 用例 1/2/9、runtime cancel、control-plane cancel 代理 + Console（`features.cancel` 门控）均已合入 |
| **2 挂起 / 恢复** | durable pending 登记、`/input`、`prepare-sleep` 规则调整、pi-durable park+signal 桥、SDK interruptions 消费 | 用例 3、4、5、6 通过；fail-closed 成立 | **完成（PR #66–#74）**：durable pending 登记、`/input`（approval/subagent/event/result/error/message）、`prepare-sleep`/`wake`、pi-durable park+signal 桥与 SDK interruptions 消费均已合入，TCK 用例 3/4/5/6 在 `VELA_DURABLE_PENDING=1` 下通过；开关默认仍关闭，能力仅开启时声明 |
| **3 预留字段 + handoff** | `runUsage`、`config` 回显、`handoff`/`agent` | 用例 7、8 通过 | **基本完成（2026-12-22）**：§7.1 `usage[]`（final）、§7.3 `config` 回显、§7.2 `artifacts[]`（D3a/D3b 已完成 `publish_artifact`、本 submission 的 `GET` 暴露与 §7.2.3 content，三个内置 adapter 均声明 `features.artifacts:true`）与 §5 `handoff`/`agentIdentity`（决策 M：默认单 agent；`openai-agents` 仅显式 `VELA_HANDOFF_DEMO=1` 时声明并实测 `live+history`；`pi-durable` 诚实缺席）已合入，TCK 用例 7、8 通过（组 7 在开关开启态对 `openai-agents` 实际执行、对 `pi-durable` 跳过；组 8 artifacts 子用例在 `VELA_DURABLE_PENDING=1` 下实际执行）；`"verify"` 与控制面导入待后续阶段 |
| **4 RC 冻结** | LangGraph（Python）adapter 通过其声明能力的全部用例，含用例 5 | 满足冻结条件后 `状态` 改为「v2 已冻结」 | **完成（2026-12-22）**：LangGraph（Python）adapter 通过全量 TCK（45 tests / 42 pass / 3 capability-gated skip / 0 fail），含用例组 5 跨进程休眠/唤醒；两个内置 adapter 既有用例保持通过，冻结条件满足，`状态` 改为「v2 已冻结」 |

批次 2 额外完成（不属于上表阶段）：Actor 唤醒时 `/capabilities.harness` 与注册 adapter 一致性校验，harness mismatch 作为永久错误（dispatcher/reconciler/tools fail-closed）。

## 11. 风险 / 未决

- **SDK 版本变动**：`@openai/agents@0.24.0` 迭代快，`RunState`/`interruptions`/streaming 形状可能变；
  映射集中在 adapter 一层并加契约测试；HITL 就绪前保持 `false`。
- **多租户隔离**：pending/决策必须按 `(tenantId, agentId, requestId)` 隔离，不能跨租户串；子调用
  只允许同租户目标。
- **handoff 语义差异**：SDK handoff 是模型侧工具、pi-durable 是子 conversation，两者不保证等价；
  v2 只承诺中立可渲染，不承诺行为一致或跨 session 迁移。
- **快照 / 恢复限制**：SDK 完成态 `RunState` 不可 resume；cancel 后的恢复不承诺；`prepare-sleep`
  对 `running` 的 run 仍返回 `409`，仅放宽到 `interrupted`（§4.7）；异常冻结不承诺。
- **durable pending 的实现成本**：挂起态跨休眠要求 pending 登记与框架 run 状态（pi-durable park、
  SDK `RunState`、LangGraph checkpoint）一起持久化到 runtime 状态存储；这是各 adapter 工作量最大的
  部分，也是 v2 冻结前最可能暴露协议缺陷的地方。
- **子调用的长尾**：子调用链可能跨小时甚至跨天；预算、超时与取消级联全部依赖控制面状态机的正确性，
  runtime 侧只保证「挂起可休眠、注回可恢复」。
- **数据隐私**：`pendingInputs[].arguments` / `/input` `payload` 可能含敏感信息。durable 登记以
  runtime 状态存储为权威；控制面可在 pending 的生命周期内镜像 `arguments` 与已提交的决策 / 结果，
  用于展示与重投，pending 终结（解决、过期、取消）后必须清空。控制面审计不得落 payload 原文；
  spill/下载类能力保持 path-only 直到单独设计。
- **副作用 at-least-once**：cancel/审批/子调用分支同样不能 exactly-once；控制面派发子请求必须使用
  由 `(parentRequestId, pendingInputId)` 派生的幂等键，避免重试导致重复子调用。
- **能力协商**：`protocolVersion` 仅信息；控制面必须以 `features` 为准，且「可以选择不暴露」v2 能力。

### 已拍板

- **Runtime 不调用控制面**：子调用、事件、审批统一为挂起 + `/input` 注回（§4）。
- **租户写端点命名**：统一为 `POST /v1/requests/:id/input`，`kind` 区分。
- **`pendingInputs` 暴露**：SSE 实时 + `GET /v1/requests/:id` 权威视图。
- **A 审批权限**：默认租户 API Key / Console 会话可审批；严格租户经 Policy Hook 收紧（§4.3）。
- **D cancel 终态**：`unanswered` + `reason:"aborted"`，不新增 status（§3.1）。
- **E handoff `agent.id`**：仅框架内 name，不加 harness 前缀；跨 Agent 统计用
  `(agentId, harness, name)` 组合（§5）。
- **F pending 超时**：控制面统一默认 TTL（建议 7 天），Agent 配置可按 `kind` 覆盖；到期以
  `error`（`code:"expired"`）注回、run 继续；adapter 的 `expiresAt` 仅为提示（§4.2）。
- **G 工具约定**：`call_agent` / `wait_for_event` 的名称与参数 schema 由协议固定，说明文字自定
  （§4.5、§4.6）。
- **H 子调用目标**：模型只写别名，别名表由调用方 `AgentConfigRevision` 声明并兼作白名单（§4.5）。
  原定的过渡期写法（租户内名称 + 控制面静态白名单）已由决策 O 取消。
- **I 挂起态细节（2026-12-21，`docs/control-plane-waits.md` §10、`docs/runtime-durable-pending.md` §6）**：
  `interrupted` 仅在「有 pending 且无工具执行」时出现（§4.1）；`arguments` 上限
  `subagent_call` 64 KiB、其它 8 KiB（§4.1）；`/input` `payload` ≤256 KiB，超出 `413`（§4.2）；
  控制面 `/input` 可异步 `202 delivery:"queued"`（§4.3）；控制面可在 pending 生命周期内镜像原文，
  终结即清空（§11）。
- **J `verify` 下重复 `requestId`（2026-12-21）**：幂等优先，返回既有 submission，不做 digest 校验；
  校验只作用于新 admission（§7.3）。重试携带不同 `config` 是否视为错误，留待 `AgentConfigRevision`
  设计时以收紧方式追加。
- **K `GET` 的 `state` 与观测顺序（2026-12-22）**：`GET /submissions/:id` 对非终态 submission 增加
  可选 `state`（声明挂起类能力时必须返回，§4.1），供控制面判定休眠；不暴露 `seq`（只在单条流内
  单调），控制面以自身时钟为观测排序（`docs/control-plane-waits.md` I4）。
- **L §7.2 `GET artifacts` 暂缓（2026-12-22，已由 Q25/D3a/D3b 修订）**：`GET` 上 `artifacts` 的来源语义
  随 Artifact 端点定义；此前不返回、不声明 `features.artifacts`，只对 `/input` result 与 `call_agent`
  做校验与透传；模型自由文本不得被当作 Artifact 引用。Q25 定为「仅本 submission 经
  `publish_artifact` 发布的文件」，D3a 已在 `pi-durable` 实现 §7.2.1–7.2.3 并声明
  `features.artifacts:true`；D3b 已补齐 `openai-agents`/LangGraph，控制面导入随 D3c。
- **M handoff 的来源与 `parentCallId`（2026-12-22）**：内置 adapter 默认单 agent、不声明
  `handoff`/`agentIdentity`；演示/TCK 用的多 agent 拓扑只在显式开关下启用并声明能力（同
  `VELA_DURABLE_PENDING` 模式）。handoff 后的普通工具 `parentCallId` 保持 v1 语义（非嵌套为 `null`），
  产生者只用 `agent` 标识（§5）。TCK 组 7 不依赖具体 handoff 工具名，按 `kind:"handoff"` 识别。
- **N Policy Hook（2026-12-22，`docs/control-plane-waits.md` Q17）**：控制面计算本次动作的
  `permissionDelta` 发给 Hook，Hook 只回 `allow|deny|pending`，不能放宽任何既有校验；只有 fail-closed
  一种失败策略，`pending` 超时一律按 deny 结算；`pending` 回调以该 Hook 的 secret 做 HMAC 签名鉴权
  （租户自控，不需要平台 admin 凭据）；出站强制 https 并拒绝私网/回环/链路本地地址，内网 Hook 走
  显式 allowlist。不影响 runtime 协议面（§4.3）。
- **O AgentConfigRevision（2026-12-22，`docs/control-plane-waits.md` Q18）**：别名表即唯一白名单，无过渡
  写法（§4.5）；本批审批只由 admin `activate|reject`，`pending_approval` 不得由创建者本人批准，
  `config_revision` wait 推迟；OCI Skill 本批只拉取并校验 digest，不向 Actor 分发，`configRevision`
  保持 `"echo"`；`digest` 采用 RFC 8785 JCS（§7.3）。
- **P `/input` target 状态码与 `inputInjection` 门控（2026-12-23，冻结后 additive 澄清）**：未知
  `target` `404`、kind 不匹配 `400`、已解决 `409` 写入正文（§4.2）；`inputInjection` 只约束无
  `target` 的 `message`，未声明时拒绝且无副作用（`400`/`501` 均合规），带 `target` 的 `message` 不受
  其门控（§6）。与三个 adapter 及 Python SDK 的现有实测行为一致，不改代码。

### 需要拍板

v2 已于 2026-12-22 冻结；此后仅允许 additive 变更（规则同 §2），冻结语义与已拍板决策 A–O
保持不变（P 为冻结后的 additive 澄清）。LangGraph 接入暴露的以下协议边界仍待后续明确（当前实现按冻结语义与 TS runtime 实测
行为对齐，不改变既有规范）：

- **clarification 生成约定**：是否需要补充协议级工具/生成约定仍待定。组 6 通过 Python SDK fixture 的
  脚本产生 `clarification` pending 并覆盖解决流程；内置 adapter 的相关用例仍为 target 校验（§10.3）。
- 原列的「targeted `message` 与 `inputInjection` 门控顺序」「unknown-target 状态语义」两项已由决策 P
  落入正文（§4.2、§6）；clarification 生成约定按 2026-12-23 决定暂不定义。

## 12. Proposed tool audit collection (#189)

本节尚不属于冻结的 wire 契约、OpenAPI 或现有 TCK。移除 Proposed 标记前，
实现须实测并通过审计 TCK，在 §8 能力矩阵和 §9 增量清单补录 `toolAuditJournal`，
在 §9 补录 journal 的 GET 和 ACK 端点，并在控制面 OpenAPI 加入
`GET /v1/audit-events`。控制面发起全部调用，沿用 runtime bearer
鉴权及身份核对。Runtime 不获得控制面凭据。现有 `/tools`、`/stream`、`/input`
与工具结算语义沿用冻结规范。

`features.toolAuditJournal: true` 只在启用且 adapter 已验证持久记录、重放和确认时
声明。未声明时控制面沿用 §2 降级，并记录未覆盖的来源。该能力不改变
`protocolVersion`。建议 wire 如下。

- `GET /submissions/:id/tool-audit?after=<seq>&limit=<n>` 返回
  `{journalId, events, highWatermark, finalSeq, writeFailures, capacity, retained, droppedSinceSeq, droppedCount}`。
  默认 `after=0`，`limit` 取 `1..200`（默认 `50`）。每个纳入审计的工具
  最终结算分配一个从 1 开始的连续序号。可读记录与持久化缺口区间覆盖该序列。
  序号和计数均为非负 int64 十进制字符串。
- `journalId` 是每个持久 submission 日志的 UUID，在同一存储重启后稳定，
  替换或重建存储时生成新的身份。`highWatermark` 为已持久化记录或缺口的最大
  序号，初始为 `"0"`，与页内容同一快照读取。来源终止且每个结算序号均已
  持久化为记录或缺口后，`finalSeq` 等于最终 `highWatermark`，否则为 `null`。
  控制面的已提交进度到达 `finalSeq` 才算读完。若已记录缺口，覆盖状态为有缺口。
- 控制面首次从 `after=0` 拉取，在提交首个 `200` 页的事务内登记 `journalId`。
  之后每个 `200` 页（含空页）都在提交事务内核对已登记的 `journalId`。
  身份不一致时拒绝整页，不导入、不推进进度、不发 ACK，以 `source_changed`
  收尾并保留已导入前缀。身份相同但读取时的 `after` 已过期时，从当前已提交进度重读。
- `capacity` 是单个 journal 可保留的事件条数上限，`retained` 是尚未回收的
  事件条数。两值同页返回，控制面据剩余容量识别逼近上限。先回收可回收的已确认
  前缀。仍无空间时，将新结算序号记为缺口并留存区间元数据，工具照常执行。
- 分页从 `seq > after` 开始，升序返回最多 `limit` 条记录，在第一个缺口前
  停止。若缺口紧接本页末尾或本页从缺口开始，则 `droppedSinceSeq` 是页内
  缺口起始序号（含），`droppedCount` 是从该序号起连续缺失的条数。
  无缺口时分别为 `null` 和 `"0"`。控制面提交本页事件、缺口和进度后，
  用 `droppedSinceSeq + droppedCount - 1` 作为 `after` 继续读取后续记录。
  无缺口时用页末序号，空页保留请求的 `after`。一页最多报告一个连续缺口。
- `writeFailures` 只返回该 `journalId` 已持久化的写入失败次数。持久值
  单调不减，崩溃前未落盘的增量可能丢失，因此重启后可能少计。控制面按
  同一日志身份观测到的持久增量计数。容量丢弃由 `droppedCount` 单独记录。
- 每条事件只含 `seq`、安全的 `callId`、`name`、`endedAt`、结算
  `status` 和 `result`。`name` 为 v1 `ToolCallRecord.name` 中已纳入审计
  的注册工具名。`endedAt` 沿用 v1 的 epoch 毫秒，未知时为 `null`。
  同一 submission 的同一逻辑工具调用仅产生一条最终结算记录，确认后的
  记录也受重放去重保护。`pending`、`running`、`sleeping` 和 `waiting`
  不进入 journal。最终结算指该次调用已无法再恢复，例如所在 submission 已进入
  终态。`interrupted` 和 `unavailable` 只有达到这一条件时才分配序号。
- `POST /submissions/:id/tool-audit/ack` 接受严格 JSON
  `{journalId, through}`，确认到 `through`（含）的连续前缀，包括已记录的缺口。
  成功返回 `200 {ackedThrough}`。重复或更小的确认请求幂等，
  返回当前最大确认值。控制面只在同一 PG 事务提交事件及进度后发确认。
  Runtime 可回收已确认前缀。
- 错误体沿用 v1。无凭据或凭据无效返回 `401`。未知 submission
  返回 `404`。无效参数或请求体返回 `400`，临时不可读返回可重试的 `503`。
  - Actor 已唤醒且身份核对通过后，若对已登记来源的 GET 或 ACK 返回未知
    submission 的 `404`，控制面以 `journal_gap` 收尾并保留已导入前缀。
  - ACK 的 `journalId` 不匹配时返回
    `409 {"error":"tool audit journal mismatch","journalId":"<uuid>"}`，
    其中 `journalId` 为当前日志身份。
  - `after` 或 `through` 大于 `highWatermark` 时返回
    `409 {"error":"tool audit sequence exceeds high watermark","journalId":"<uuid>","highWatermark":"<seq>"}`，
    提供当前日志身份和持久化高水位。
  - 收到上述身份或序号冲突后，控制面核对已登记的日志身份与已提交进度。
    若返回的 `journalId` 已变更，以 `source_changed` 收尾。身份相同且响应中的
    `highWatermark` 小于该来源的已提交进度时，以 `journal_gap` 收尾。
    两种情况均保留已导入前缀。
    身份相同且 `highWatermark` 不低于已提交进度时，从已提交进度重新读取。
  - `after` 小于已回收的最大序号时返回
    `409 {"error":"tool audit cursor was compacted"}`。控制面重读已提交进度，
    若该游标仍落在回收边界之前（例如从备份恢复），以 `journal_gap` 收尾。
  - 容量导致的已知缺口使用正常分页字段表示。来源损坏等无法定位边界的永久缺口返回
    `409 {"error":"tool audit journal gap"}`，附可读取的 `journalId` 和
    `writeFailures`。缺口前仍可读的记录先正常分页。控制面保留已导入前缀并按设计收尾。

| 最终 `status` | 来源条件 | `result` |
| --- | --- | --- |
| `done` | v1 `isError` 为 `false` | `success` |
| `done` | v1 `isError` 为 `true` | `failure` |
| `blocked` | — | `denied` |
| `error`、`aborted`、`interrupted`、`unavailable` | — | `failure` |

未确认日志跨 `prepare-sleep`、同一持久存储上的进程重启及 `wake` 保留。
运行中的 submission 仍按 §4.7 对 `prepare-sleep` 返回 `409`。控制面只
在 Actor 已唤醒时拉取，续拉从已提交的序号开始。

后续按 §10.3 以能力门控新增 HTTP TCK。验收覆盖顺序、分页、跨进程休眠
续拉、确认、认证、状态映射和字段白名单。测试矩阵见
[可测验收断言](audit-events.md#可测验收断言)。
