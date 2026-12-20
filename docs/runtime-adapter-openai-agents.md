# Runtime adapter：OpenAI Agents SDK → Runtime Protocol v1

状态：**调研/设计稿**（2026-12-20，分支 `docs/openai-agents-adapter`，基于 `origin/main` `f1c3368`）。
本文只做第三方 harness 适配调研，不含实现计划之外的改动；引用但不修改
`docs/runtime-protocol.md`（Runtime 中立协议 v1，由 runtime agent 编写/冻结）、
`docs/api-contract.md`、`docs/dedicated-actors.md`、`runtime/src/*`。

调研对象：`@openai/agents` / `@openai/agents-core`（Agents SDK for TypeScript），
实测文档对应 npm `@openai/agents@0.24.0`（`llms-full.txt`，2026-12）。文中标
「待验证」的条目是基于当前文档的推断，落地前需以对应版本源码 spike 复核。

---

## 1. 目标与非目标

**目标**

- 把 **OpenAI Agents SDK 作为 Vela 的第二个 harness adapter** 接入 Runtime
  Protocol v1：runtime 对外仍只暴露 `/capabilities`、`/submissions`、
  `/submissions/:id`、`/submissions/:id/tools`、progress SSE、`/readyz`、
  `/health`、`/prepare-sleep`、`/wake` 这套中立协议，租户侧经 control-plane
  的 `GET /v1/requests/:id/tools` 只认中立字段。
- 明确 SDK 的 `Agent`/`Runner`/`RunResult`/`RunItem`/`Runner.stream`/
  `RunStreamEvent`/`Session`/`RunState`/tracing/guardrails/approvals/`tool()`
  到 `ToolCallRecord` 与 progress 快照的映射、缺口与降级方式。
- 给出可评审的接入形态、能力矩阵、分阶段落地与风险清单。

**非目标**

- 不统一 pi-durable 与 SDK 的全部语义；不把 pi-durable 的 `Entry/Task/
  Document` 概念写进对外契约（它只是现有 adapter 的内部实现）。
- 不在本分支写可运行代码、不装依赖、不改 control-plane/console/集群。
- 不承诺「同一 run 在任意时刻可恢复」「工具副作用 exactly-once」「hosted
  OpenAI tools 的完整可观测」。这些按能力协商诚实声明（§6）。

---

## 2. 接入形态

### 2.1 放置位置：runtime 进程内新 adapter（推荐）

现有 runtime 是「一个进程服务一个 `harnessId`」的 HTTP 信封
（`runtime/src/server.ts`），pi-durable 是它唯一的 harness 实现。建议新增
**同一 runtime 仓库内的 adapter 模块**（如 `runtime/src/adapters/openai-agents/`），
在启动时由 `VELA_HARNESS_ADAPTER`（或类似 env，待与 runtime agent 对齐命名）
选择 `pi-durable`（默认）或 `openai-agents`，复用同一套 auth、`/submissions`
路由、progress SSE 编码、`/readyz`、`/prepare-sleep`、`/wake`、lease/lifecycle
串行化。

理由：

- Substrate Actor 模板已经提供「每 Actor 一个进程 + 镜像 + env + 资源」的边界，
  不需要再在进程内多路复用两个 harness。
- pi-durable adapter 的 durability 来自外部 PG + lease fencing；OpenAI
  adapter 必须自带持久层（§4/§5），这天然是一个独立实现，而不是把 SDK
  包一层 pi-durable。
- 控制面/Console 只认中立协议，接入形态对它们透明。

**被否决的备选**：独立 runtime 服务。它隔离性更好，但要复制 lifecycle/
lease/`prepare-sleep`/镜像部署，且 Substrate 已有 per-Actor 进程边界，阶段 1
不采用；若未来需要强隔离或独立发布节奏，可把该模块抽成独立服务，协议面不变。

### 2.2 与 pi-durable actor 的共存/切换

- **共存**：按 Agent/aggregate 选择 adapter。「切换」= 换 harnessId：`harnessId`
  由 `VELA_HARNESS_PREFIX:atespace/actorName` 派生（见 `dedicated-actors.md`
  §2），adapter 是 harness 的一部分。因此**切换 adapter 必须新建/重建 Actor
  （新 actor template 或 generation 重置）**，不能在同一 Actor 内热切换，否则
  历史语义冲突。
- **profile/actor template**：为 OpenAI adapter 建一个 Actor template
  （镜像/env/egress/Secret 引用），类似现有 AgentGateway 的接入注意事项
  （`runtime/SUBSTRATE.md`）。control-plane 的 isolation policy 不需要为
  adapter 新增字段——adapter 由 Agent 注册时的 Actor 模板决定（待与
  control-plane agent 对齐，见 §9 拍板项）。
- **能力协商**：Adapter 通过 `/capabilities` 的 `harness` + `features` 告知
  自己支持的子集，control-plane/Console 据此降级（§6）。

### 2.3 Actor 生命周期与 SDK 进程内状态

- Substrate suspend 之前必须 `POST /prepare-sleep`。OpenAI adapter 的
  `/prepare-sleep` 语义与 pi-durable 相同：**拒绝在有 in-flight run 时休眠**
  （返回 `409`），否则 flush 持久层、关闭 OpenAI HTTP client / tracing
  exporter / 各 AsyncLocalStorage 上下文，再允许快照。
- SDK 依赖进程内的 `AsyncLocalStorage`（trace 上下文）、HTTP 连接、内存
  `Runner`；直接冻结快照**不安全**，与 pi-durable 的结论一致。恢复（`/wake`）
  时从持久层重建 `Runner`/`Session`。因此 `prepare-sleep` → suspend → resume
  是唯一被支持的路径；异常冻结仍不承诺（§5）。

---

## 3. 能力映射矩阵（SDK → Protocol v1）

图例：**直映** = 字段基本可直译；**转换** = adapter 需做有损/组合转换；
**extra** = 只能放进 `details`/`adapter.extra`，中立协议消费者默认忽略；
**缺失** = 当前协议/能力不支持。

| 协议能力 | SDK 对应 | 结论 | 说明 |
| --- | --- | --- | --- |
| submit + 幂等 `requestId` | `Runner.run(agent, input, opts)`；SDK **无** requestId 幂等 | 转换 | adapter 自建 `(harness,aggregate,requestId)→submission` 去重表，先持久化再起 run；重放返回同一 submission（§5）。 |
| run / 终态 / `answer` | `RunResult.finalOutput`；`cancelled`、`interruptions`、`error` | 转换 | 终态需扩展：`finalOutput`→answer text；`outputType` 结构化→`structuredOutput`；`interruptions` 非终态（→suspend，v2 §7）。 |
| 流式文本 | `Runner.run(...,{stream:true})` → `raw_model_stream_event`（文本 delta）、`stream.toTextStream()` | 直映 | 文本增量直接进 progress `text`；注意 `toTextStream` 只含文本，不含工具/交接。 |
| thinking / reasoning | `RunReasoningItem`、`response.reasoning_summary_text.delta` 原始事件 | 转换 | SDK 无一等「thinking 文本」；需从 reasoning item / 原始流事件提取，非 reasoning 模型为空（不伪造）。 |
| 工具调用（`tool()`） | `RunToolCallItem`（`rawItem.callId/name/arguments(JSON 字符串)/status`）+ `RunToolCallOutputItem` | 直映+转换 | 直接映射为 `ToolCallRecord`；`arguments` 需 `JSON.parse`，输出映射见 §4。 |
| 工具输出 | `RunToolCallOutputItem.output`（SDK 侧值）与 `rawItem.output`（模型可见） | 转换 | 取 SDK 侧 `output` 映射 `ContentItem[]`；`outputSchema` 结构化结果放 `structuredOutput`。 |
| 工具错误 / `isError` | 默认把错误序列化为模型可见输出；`errorFunction`/`ToolCallError`/`ToolTimeoutError` | 转换 | 需从 errorFunction 结果、异常、`status:"incomplete"` 推断 `isError/error`，SDK 无中立 error 字段。 |
| 工具耗时 | `FunctionSpan`（`started_at/ended_at`），turn/generation span | 转换 | 通过自定义 `TracingProcessor` 采集 span，否则只能 adapter 端打点（`extra`/best-effort）。 |
| handoff | `RunHandoffCallItem`/`RunHandoffOutputItem`（`sourceAgent`/`targetAgent`）；对模型是 `transfer_to_<agent>` 工具 | 转换+extra | 可作 `kind:"model"` 的工具记录，`details`/`extra` 标 handoff 与目标 agent；缺协议级语义（§7）。 |
| agent-as-tool / 嵌套 | `agent.asTool()` 产生外层 function tool，内层是完整子 run（`RunItem`、`agentToolInvocation`） | 转换 | 内层工具记录 `kind:"nested"`、`parentCallId` = 外层 agent tool 的 `callId`；`agentToolInvocation` 仅运行时、不进 RunState。 |
| session / state | `Session` 接口（`MemorySession`、`OpenAIConversationsSession`、自定义）；`RunState` 序列化 | 转换 | adapter 提供自定义耐久 `Session` + `RunState` 存储；hosted session 是外部状态，默认禁用（§5/§9）。 |
| cancel / abort | `run`/`Runner.run` 接受 `AbortSignal`；abort 后可从 `stream.state` 恢复 | 缺失 | v1 无 cancel 端点，progress/终态无 cancel 语义 → v2 候选（§7）。 |
| usage | `result.state.usage`（`requests/inputTokens/outputTokens/totalTokens`/entries） | 直映 | 归一化为 `usage`；SDK 不提供 cost，缺失字段留空。 |
| tracing | `RunConfig` tracing / `setTraceProcessors` / `TracingProcessor`；span 含 LLM/tool/handoff/guardrail | 转换 | 默认导出到 OpenAI Traces，隐私上不合规：改为自定义 processor 落 adapter 存储，并把 span 转 `diagnostics`/`durationMs`。 |
| guardrails | input/output/tool guardrails，`GuardrailFunctionOutput`/tripwire | 转换+extra | tripwire 可映射为 `isError:true`+`error`；判定详情进 `diagnostics`（可能被 SDK 脱敏）。 |
| approvals / HITL | `needsApproval` → `RunToolApprovalItem` + `interruptions` + `state.approve/reject` | 缺失 | v1 的 suspend/resume 无决策载荷 → v2 候选（§7）；无 approval 交互时 adapter 可拒绝（fail-closed）。 |
| 多模态（输入） | 输入项 `input_image`/`input_file`；`outputType` 等 | 转换 | 传入图片需映射到 SDK 输入项；中立协议输入侧目前只有 `prompt`（v2 候选）。 |
| 多模态（输出） | 工具输出可含 image/file；`ContentItem[]` | 转换+extra | 映射为 `ContentItem[]` 的 image/file（`path-only` vs inline 需协议约定）。 |
| hosted tools | `webSearchTool`/`fileSearchTool`/`codeInterpreterTool`/`imageGenerationTool`/`toolSearchTool`/`programmaticToolCallingTool` | extra/部分缺失 | 在 OpenAI 侧执行，本地 `RunItem` 可见性有限；细节只能 `extra`，部分结果不进 adapter 存储。 |
| MCP / built-in tools | `MCPServer*`、`computerTool`/`shellTool`/`applyPatchTool` | 转换 | 经 SDK 转换后成为普通 tool call，可映射；`computer` 的批量 actions、安全校验细节进 `extra`。 |
| progress SSE 形状 | `RunStreamEvent`（raw_run_item/agent_updated） | 转换 | 需把事件重编码为完整替换快照（`state/text/thinking/tools`），与现有 pi adapter 的「full snapshot，非 delta」约定一致。 |

---

## 4. 工具调用历史（`ToolCallRecord`）

### 4.1 SDK 可提供的字段

| `ToolCallRecord` 字段 | SDK 来源 |
| --- | --- |
| `callId` | `RunToolCallItem.rawItem.callId`（模型工具调用 id；`agent.asTool` 外层同） |
| `name` | `rawItem.name`（+ `rawItem.namespace` 进 `details`） |
| `kind` | 顶层 function/tool call = `model`；`agent.asTool` 内层子 run 的工具 = `nested` |
| `parentCallId` | 嵌套：外层 agent tool 的 `callId`；handoff 后子 agent 的工具：该 handoff 调用的 `callId`（实现上按调用栈维护） |
| `status` | `rawItem.status`：`in_progress`→`running`、`completed`→`done`、`incomplete`→`error`（待验证） |
| `isError`/`error` | 由 exception / `errorFunction` / `ToolTimeoutError` / guardrail tripwire 推断 |
| `arguments` | `JSON.parse(rawItem.arguments)`（hosted/computer 用 `rawItem.action(s)`） |
| `output` | `RunToolCallOutputItem.output`（SDK 侧）映射为 `ContentItem[]` |
| `structuredOutput` | `tool({ outputSchema })` 的校验结果 |
| `details` | `namespace`、`caller`（direct/program）、`providerData`、tool-search 项 |
| `diagnostics` | guardrail results、tool search 加载、MCP 细节（受 SDK 脱敏限制） |
| `usage` | 该工具所属 `TurnSpan`/`GenerationSpan`（若有） |
| `startedAt`/`endedAt`/`durationMs` | `FunctionSpan`；无 tracing 时 adapter 打点 |
| `truncated`/`originalBytes` | adapter 截断策略（现有 progress 有 `droppedBytes/droppedLines` 先例） |
| `adapter{harness,ref}` | `harness:"openai-agents"`，`ref`=traceId/spanId 或 run 内 RunItem 序号 |

`RunMessageOutputItem`（assistant 文本）与 `RunReasoningItem` 不进工具表，
进 progress `text`/`thinking`；`RunToolSearchCallItem`/`RunToolSearchOutputItem`
可作 `details`（kind 仍 `model`）。

### 4.2 nested / handoff 的 `parentCallId` 语义

- **agent-as-tool**：外层是模型的 function call（`callId=A`）；内层子 run 里的
  每个工具记录 `kind:"nested"`、`parentCallId=A`。SDK 的
  `agentToolInvocation.toolCallId`/`runContext.toolInput` 帮助建立关联，但它
  **不进 RunState**，恢复后需靠调用栈重放重建。
- **handoff**：模型发出 `transfer_to_<agent>` function call；后续子 agent 的
  工具记录以该 callId 为 `parentCallId`。SDK 有
  `RunHandoffCallItem`/`RunHandoffOutputItem`（`sourceAgent`/`targetAgent`），
  建议映射为独立记录后，子工具再挂到它；当前协议没有一等 handoff 类型，
  详见 §7。

### 4.3 retained 存储位置

「刷新后 / 历史查询」要求 `GET /submissions/:id/tools` 在进程重启后仍可读，
所以工具历史**必须在 adapter 自有的持久层**，不能只放 SDK 内存。

| 方案 | 评估 |
| --- | --- |
| SDK `Session` | 只存对话 `AgentInputItem`；不含稳定 `status`/`durationMs`/guardrail 诊断。**不作为工具历史源**。 |
| `RunState` 序列化 | 仅覆盖暂停/中断的 run；completed run 不保证保留全部工具细节。**只作恢复快照**。 |
| 自定义 `TracingProcessor` | span 在完成时逐条产出，含 tool/handoff/guardrail/generation，**是耗时与诊断的最佳来源**；写入 adapter 存储。 |
| adapter 自落盘 / Substrate durable dir | 阶段 1 可先用每条 submission 的 append-only 记录（JSONL/小表）+ TraceProcessor 汇入；后续可迁到外部 PG（与 pi adapter 同 schema 不同表族）。 |

结论：**adapter 自有持久层**（阶段 1 durable dir，阶段 2+ PG），
`adapter.ref` 指回 traceId/spanId/存储行；`Session` 只负责对话记忆。

---

## 5. 状态与恢复

- **SDK 两层状态**：`Session`（对话记忆，跨 run）+ `RunState`（单 run 执行
  快照，支持 `toString()` / `RunState.fromString(agent, str)` /
  `fromStringWithContext`）。`RunState` 含 approval 决策、pending tool call、
  工具参数、应用 context；**未签名**，只能反序列化可信存储（adapter 服务端
  存储即可信）。
- **checkpoint 策略**：在明确的边界持久化——turn 结束（模型响应落定）、工具
  执行完成、中断暂停、run 结束。**进程内 in-flight 模型调用无法 checkpoint**。
- **suspend/resume 能否恢复同一 run**：
  - 「暂停在 approval / 取消的 turn」→ 可：SDK 官方支持 `stream.state` 恢复
    同一 turn（`RunState` 往返）。
  - 「模型调用进行中冻结/崩溃」→ 不可确定性恢复；只能重跑该 turn
    （at-least-once）。因此 `/prepare-sleep` 必须在**无 in-flight run** 时成功。
- **崩溃语义**：进程崩溃丢 in-flight run；恢复 = 从持久层重建 `Runner` +
  `Session`，按同一 `requestId` 重放输入。外部副作用不能 exactly-once，需
  **业务幂等键**（SDK 文档亦建议对 reservation 之类使用幂等键）。不得宣称
  「lease 失效立即终止外部调用」——与 pi adapter 同限制。
- **幂等 `requestId`**：adapter 在起 run 前把 `(harnessId, aggregateId,
  requestId)` 与 `submissionId` 原子落盘；重复请求返回原 submission；同一
  requestId 不同 payload 建议 fail-closed（协议 v2 需定义 payload digest，
  现有 pi adapter 也缺这一步）。
- **Substrate 快照**：`AsyncLocalStorage` trace 上下文、OpenAI HTTP 客户端、
  tracing exporter 不会随快照恢复，`/wake` 时必须重建；`/prepare-sleep`
  先 flush 并关闭。

---

## 6. capabilities 设计

OpenAI adapter 的 `/capabilities`（示例；字段名以 `docs/runtime-protocol.md`
为准）：

```json
{
  "protocolVersion": "1",
  "harness": "openai-agents",
  "features": {
    "submit": true,
    "progress.text": "live",
    "progress.thinking": "live",
    "progress.tools": "live",
    "tools.history": "live+history",
    "tools.nested": true,
    "tools.diagnostics": "path-only",
    "usage": "live+history",
    "cancel": "none",
    "suspend": "live",
    "resume": "live",
    "approvals": "none",
    "multimodal.input": "path-only",
    "multimodal.output": "path-only",
    "handoff": "none",
    "tracing.export": "none"
  }
}
```

建议取值与「总是缺失」清单：

| feature | 建议值 | 依据 / 诚实声明 |
| --- | --- | --- |
| `submit` | `"live"` | 能接受并持久化 admission |
| `progress.text` | `"live"` | 文本 delta 可实时映射 |
| `progress.thinking` | `"live"` | 但**仅 reasoning 模型**有；否则空（不伪造） |
| `progress.tools` | `"live"` | 工具实时快照 |
| `tools.history` | `"live+history"` | adapter 持久层保证刷新/历史查询 |
| `tools.nested` | `true` | `parentCallId` 可表达嵌套 |
| `tools.diagnostics` | `"path-only"` | guardrail/脱敏后仅部分；hosted 细节缺 |
| `usage` | `"live+history"` | `state.usage` 持久化即可 |
| `cancel` | `"none"` | v1 无 cancel 端点 |
| `suspend`/`resume` | `"live"` | 仅限无 in-flight run / 中断边界；否则 `409` |
| `approvals` | `"none"` | v1 无决策载荷（§7） |
| `multimodal.input` | `"path-only"` | 依赖 assert 的输入面（v1 只有 prompt） |
| `multimodal.output` | `"path-only"` | `ContentItem[]` image/file 需协议约定 |
| `handoff` | `"none"`（或 `path-only`） | 只有近似（§7） |
| `hostedTools` | `"none"`/`"path-only"` | 结果在 OpenAI 侧，观测有限 |
| `session.resume` | `"live"` | 进程内恢复；跨重启为 `"history"` |
| `tracing.export` | `"none"` | 默认禁用 OpenAI 导出，改内部存储 |

**总是缺失**：cancel、approval 交互、一等 handoff、hosted tool 内部细节、
mid-model-call 的确定性 checkpoint、exactly-once 副作用。

**控制面/Console 降级**：凭 `features` 隐藏/禁用 cancel 与 approval UI；把
handoff 显示为普通工具调用；`thinking` 为空照常渲染；`tools.diagnostics`
缺失时只显示名称/状态/输出；不把 progress 当权威（终态 `answer`/`failure`
才是）。

---

## 7. 协议 v2 候选

| 候选 | 动机 | 兼容策略 |
| --- | --- | --- |
| `POST /submissions/:id/cancel`（或 `PUT state=cancel`） | SDK `AbortSignal` 原生可取消；v1 只有 suspend/resume | additive 端点；`features.cancel` 门控 |
| approval/human-in-the-loop 载荷 | `interruptions` + `state.approve/reject({message})`；v1 suspend/resume 无载荷 | 扩展 `resume`/新增 `POST /submissions/:id/input`（统一注入用户输入/审批决策）；additive |
| 一等 handoff 记录 | `RunHandoffCall/Output` 有 source/target agent；现协议只能塞 `details` | `ToolCallRecord.kind` 增加 `"handoff"` 枚举值，或新增 `agent` 字段；additive |
| `agent` 身份字段 | 多 agent 图中的 produced-by 信息 | `ToolCallRecord` 增 `details.agent`；additive |
| 多模态输入 | `input_image`/`input_file`；v1 输入只有 `prompt` | `submit` body 增 `content: ContentItem[]`（向后兼容字符串 prompt） |
| `usage` 规范化 | SDK usage 字段命名与 cost 缺失 | 明确定义 `usage` 子字段与「未知即省略」；additive |
| payload digest 幂等 | SDK 无 requestId 幂等；pi adapter 也缺 | `submit` 增 `requestId` 冲突语义（同 id 不同 payload → `409`）；additive |
| `structuredOutput` 语义收紧 | SDK `outputType` 已有一等结构化输出 | 已是 v1 字段，补类型/校验说明；additive |
| `diagnostics` 脱敏约定 | SDK 会脱敏 rejected terminal output / guardrail metadata | 明确 `diagnostics` 可裁剪、可含 `redacted:true`；additive |

兼容策略：`protocolVersion` 仅在**破坏性变更**时递增；以上全部为 additive，
消费方必须忽略未知字段/枚举值；`features` 是能力协商主入口，缺失即降级。

---

## 8. 分阶段计划

| 阶段 | 内容 | 验收点 |
| --- | --- | --- |
| **0 spike** | 最小 `Runner.run` → `POST /submissions`；`Runner.run(...,{stream:true})` → progress SSE；`/capabilities` 诚实声明。 | 用确定性/可注入模型跑通 submit→running→terminal→`answer`；无真实凭证也能本地测试；capabilities 与实际一致。 |
| **1 工具历史** | 自定义 `TracingProcessor` + `RunItem` 映射 → adapter 持久层 → `GET /submissions/:id/tools`（分页 `cursor`）。 | 进程重启/刷新后历史可查；`callId/name/status/output/durationMs` 正确；nested/handoff `parentCallId` 语义有测试。 |
| **2 session/恢复** | 自定义 Durability `Session` + `RunState` checkpoint；`/prepare-sleep`（无 in-flight 才成功）、suspend/resume、幂等去重表。 | 中断(approval/取消)后恢复同一 run；崩溃后同 `requestId` 幂等重放；无重复外部副作用（幂等键）；`409` 守卫。 |
| **3 handoff/guardrails/approvals** | handoff 映射 + guardrail `diagnostics`；接入协议 v2（approval 载荷 / cancel）后打通审批。 | 多 agent 图 parentCallId 正确；tripwire 呈现为 error/diagnostics；审批决策可经中立协议往返。 |
| **4 生产化** | provider 兼容（Responses vs Chat Completions）、egress/Secret、tracing 内部化、并发/容量、指标/审计、control-plane 集成。 | egress 精确 SNI + Secret 注入；tracing 不出 OpenAI；并发/hosted tool 边界有文档；控制面 `GET /v1/requests/:id/tools` 端到端。 |

---

## 9. 风险与未决问题

**风险**

- **版本/API 稳定性**：`@openai/agents@0.24.0` 迭代快，`RunState`/`RunItem`/
  streaming 形状可能变动；必须 pin 版本并把映射集中在 adapter 一层，加契约测试。
- **hosted vs local runner 与数据驻留**：`OpenAIConversationsSession`、
  `conversationId`、`previousResponseId` 把状态放在 OpenAI 侧，和租户隔离/
  数据驻留冲突。**建议只用本地自定义 Session，禁 hosted 会话状态**（待拍板）。
- **模型/提供商差异**：Responses 才是完整能力面；Chat Completions 缺 deferred
  tool / tool search / 部分多模态，`strictFeatureValidation` 可能直接拒绝。
  reasoning 文本只在部分模型有。adapter 需按 provider 动态降级 capabilities。
- **tracing 数据隐私**：默认导出到 OpenAI Traces dashboard（含 LLM/tool 输入
  输出，可能含敏感数据）。必须 `setTraceProcessors` 自定义或
  `tracingDisabled`，并设 `traceIncludeSensitiveData:false`；用内部存储。
- **依赖/供应链**：新增 `@openai/agents`（含 `openai` client、Zod 系）；
  需评估体积、License、CVE、镜像构建可复现性与离线可用性。
- **AsyncLocalStorage/网络不被快照**：`prepare-sleep` 语义必须严格；异常
  冻结不承诺（与 pi adapter 一致）。
- **副作用 at-least-once**：崩溃重放可能重复调用外部工具；只能靠业务幂等键。

**未决问题（需 spike 复核，标「待验证」）**

1. `RunState` 在 completed（非暂停）run 的序列化覆盖度；工具历史是否需要
   完全依赖自定义存储 + TraceProcessor。
2. `RunToolCallOutputItem` 对 hosted/MCP 输出的 `ContentItem[]` 可用字段。
3. abort 后 `stream.state` 恢复的限制（`maxTurns`、首个模型事件前后差异）。
4. `outputSchema`/`structuredOutput` 与协议 `structuredOutput` 的精确对齐。
5. `/capabilities`、`suspend/resume`、`cancel`、approval 载荷在
   `docs/runtime-protocol.md` 中的确切字段名与语义（本文按任务描述推断）。
6. control-plane 如何为 OpenAI adapter 的 Agent 选择 Actor 模板 / 注册字段
   （是否需要新的 `harnessAdapter` 概念）。

**需要主 agent / 用户拍板**

- A. 接入形态：**runtime 进程内新 adapter（推荐）** vs 独立 runtime 服务。
- B. 是否接受「切换 adapter = 新 Actor/新 harness、历史不迁移」。
- C. 是否默认禁用 hosted OpenAI session 与 tracing 导出（数据驻留优先）。
- D. 协议 v2 是否由本次采纳「cancel + approval 载荷 + 一等 handoff」，还是
  先用 `features` 降级、推迟到 runtime agent 统一排期。
- E. 持久层方案：阶段 1 durably dir → 阶段 2 外部 PG 的迁移时点与表族归属。
