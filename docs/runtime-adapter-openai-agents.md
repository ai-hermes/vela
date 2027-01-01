# Runtime adapter：OpenAI Agents SDK → Runtime Protocol v1

状态：**Phase 2 + v2 cancel/usage/config + §5 handoff/agentIdentity（显式 `VELA_HANDOFF_DEMO=1`） + §7.2 artifact 发布/内容端点（D3b） + durable pending 已实现**
（`@openai/agents@0.24.0`；Phase 2 见 `feat/openai-adapter-phase2`，Phase 1 spike 见
`spike/openai-agents-adapter`；v2 cancel 见 `docs/runtime-protocol-v2.md` §3 / PR #57，
usage/config 见 §7 / PR #62，durable pending 见 `docs/runtime-durable-pending.md` §3 / §0.11）。
实现位于 `runtime/src/adapters/openai-agents/`，适配器专属测试位于
`runtime/test/openai-agents-*.test.ts`（本地 mock Chat Completions，无外网即可跑），并导出
`createOpenAISpikeHarnessAdapter(options)`（原 spike 工厂）与
`createOpenAIHarnessAdapter(options)`（framework seam 兼容工厂）供框架 agent 用
`VELA_HARNESS_ADAPTER=openai-agents` 接线（见 §0.8）。
本文的「调研/待验证」段落保留为历史背景；**以 §0「spike 结果」和 §3/§6 的实测修正为准**。
引用但不修改 `docs/runtime-protocol.md`（Runtime 中立协议 v1，由 runtime agent 编写/冻结）、
`docs/api-contract.md`、`docs/dedicated-actors.md`。

调研对象：`@openai/agents` / `@openai/agents-core`（Agents SDK for TypeScript），
实测版本 npm `@openai/agents@0.24.0`（依赖 `openai@^7`、`@openai/agents-core@0.24.0`，
peer `zod@^4`，本仓库 pin `zod@4.1.12`）。文中区分「实测」与「待验证」。

---

## 0. spike 结果（实测）

本节是实现的实测结论；§1–§9 是原始调研，冲突处以本节与 §3/§6 的实测修正为准。

### 0.1 实际可用 API / 类型（`@openai/agents@0.24.0`）

| 用途 | 实测 API / 类型 |
| --- | --- |
| Agent | `new Agent({ name, instructions, model, tools })`；`model` 可为模型实例或字符串 |
| 执行 | `new Runner({ tracingDisabled: true, traceIncludeSensitiveData: false })`；`runner.run(agent, input, { stream: true, session, signal })` |
| 工具 | `tool({ name, description, parameters: <zod>, execute })`；`execute(input, runContext, details)`，`details.toolCall.callId` 拿到模型侧 callId |
| Provider | `new OpenAIProvider({ apiKey, baseURL, useResponses })` → `await provider.getModel(modelId)` 返回 `Model` 实例；`useResponses:false` 走 Chat Completions |
| Session | `Session` 接口：`getSessionId` / `getItems(limit?)` / `addItems(items)` / `popItem` / `clearSession`；可选 run-context / transaction / compaction hooks 本 spike 不实现 |
| RunResult | `finalOutput`、`newItems: RunItem[]`、`rawResponses`、`state.usage: Usage`、`interruptions: RunToolApprovalItem[]`、`history` |
| StreamedRunResult | `AsyncIterable<RunStreamEvent>`、`completed: Promise<void>`、`cancelled: boolean`、`state.toString()` |
| RunState | `state.toString()`；`RunState.fromString(agent, str)` / `fromStringWithContext` |
| 流事件 | `raw_model_stream_event`（含归一化 `output_text_delta` / `response.reasoning_summary_text.delta`）、`run_item_stream_event`（`tool_called` / `tool_output` / `message_output_created` / `reasoning_item_created` / …）、`agent_updated_stream_event` |
| RunItem 判别 | `item.type`：`tool_call_item`、`tool_call_output_item`、`message_output_item`、`reasoning_item`、`handoff_call_item`、`handoff_output_item`、`tool_approval_item`、`tool_search_*` |
| 工具字段 | `RunToolCallItem.rawItem`（`FunctionCallItem`：`callId/name/arguments(JSON 字符串)/status`）；`RunToolCallOutputItem.rawItem`（`FunctionCallResultItem`：`callId/name/status/output`）+ `.output` |
| tracing | `setTraceProcessors([])` + `setTracingDisabled(true)`（全局）；`RunConfig.tracingDisabled` / `traceIncludeSensitiveData` |

模块布局（`runtime/src/adapters/openai-agents/`）：

- `types.ts`：适配器对外接口/选项（`OpenAIHarnessAdapter`、`OpenAIAdapterOptions`、错误类型对齐的方法面）；
- `config.ts`：`VELA_LLM_BASE_URL/MODEL/API_KEY/API`、`VELA_WORKSPACE_ROOT`、`VELA_STATE_DIR`、`VELA_DURABLE_PENDING`、`VELA_APPROVAL_TOOLS` → Provider 映射与校验、`applyTracingPolicy`；
- `session.ts`：本地文件 `FileSession`（对话历史；Phase 2 由 adapter 自管，不再作为 SDK `Session` 传入）；
- `store.ts`：durable dir 持久层（fsync + 原子写 + per-path 锁 + 截断 JSONL 自愈），实现 `storage.ts` 接口；
- `storage.ts`：传输无关的 `WorkspaceStore`/`SessionStore`/`StorageBackend` 接口（PG 迁移点，§0.9）；
- `tools.ts`：`read/write/edit/bash`（zod schema + 工具 sink + replay guard），其中 `read/write/edit` 限在会话 workspace 内、`bash` 用白名单环境且有默认/上限超时（见 §0.10）；
- `adapter.ts`：`createOpenAIHarnessAdapter`（生命周期/提交/进度/恢复/durable pending）；
- `pending.ts` / `pending-tools.ts`：single-checkpoint 类型与持久化辅助、`call_agent` / `wait_for_event` 中立 park 工具；
- `handoff.ts`：显式开关下的固定 in-submission 多 agent 演示拓扑（`vela → research → reviewer`）、`AgentIdentity` 与 ≤512 字 `instructionsSummary` 生成；默认单 agent；
- `server.ts`：自包含 HTTP server + 鉴权（spike 专用，不改共享 `src/server.ts`）；
- `index.ts`：导出。

### 0.2 Run / stream / items → 协议映射（实测）

- 一次 `submit` = 一次 `Runner.run(..., { stream: true, session })` = 一个 submission。
- `progress` 快照（完整替换，非 delta）：
  - `state` 默认 `running`（终态以 `GET /submissions/:id` 为准）；durable pending 开启时，存在未决 pending 且无工具执行时为 `interrupted`，有工具仍在执行时为 `running` + 非空 `pendingInputs`；
  - `text` 来自归一化 `raw_model_stream_event.data.type === "output_text_delta"` 的 `delta` 累加，`message_output_item` 到达时用其完整文本覆盖当前轮；
  - `thinking` 来自 `response.reasoning_summary_text.delta` 与 `reasoning_item`（仅 reasoning 模型有，缺失即空，不伪造）；
  - `tools[]`：`tool_call_item` 提供 `running` + `arguments`；自定义工具 sink 在 settle 时提供 `done`/`error`、`output`、`details`、`elapsedMs`；
  - 相同内容的快照做去重，避免重复帧。
- 工具记录的**权威来源是 adapter 自己的工具 sink**，不是 SDK 的 `tool_output` 事件：`execute` 内计时与捕获 `details`/`structuredOutput`/`isError`，再经 `boundToolCallRecord` 套用 v1 预算后落盘。
- 终态：`answer = finalOutput`（text agent 为 string）；`usage = state.usage`（归一化 `requests/inputTokens/outputTokens/totalTokens`）；`interruptions` 非空记 `status="interrupted"`（本 spike 不消费）。

### 0.3 工具历史持久化（实测）

- 每个工具 settle 追加一行到 `<stateRoot>/openai-agents/<conversationId>/tools.jsonl`（`{ submissionId, record }`）。
- `GET /submissions/:id/tools` 复用 runtime 既有的 `paginateByStartedAt` / cursor 编码，因此 cursor 语义与 pi adapter 完全一致；`limit` 默认 50、范围 `1..200`、非法 cursor → 400。
- bash 输出超过 2000 行 / 50KB 时截尾并把完整输出写到临时 spill 文件，路径进 `details.fullOutputPath` / `structuredOutput.fullOutputPath` → `toolCallFullOutput = "path-only"`。
- 进程重启后，新 adapter 实例可读回 `submissions.json` / `tools.jsonl` / `session.jsonl`（实测通过）。

### 0.4 Session / 状态恢复（Phase 2 实测结论）

- **会话记忆改为 adapter 自管，不再把 `FileSession` 作为 SDK `Session` 传入 `Runner.run`。** 根因：SDK 在 `RunState.fromString` 时拒绝「session-bound」快照 —— `UserError: Serialized output guardrail session transaction authority cannot be resumed safely. Start a new run from the persisted session history.`（`@openai/agents-core@0.24.0` `runState.ts` 的 `validateOutputGuardrailSessionPersistenceState`）。因此只要 run 绑定了 SDK `Session`，它产出的 `RunState` 永远不可恢复。改为：run 前读 `session.jsonl` 的 `AgentInputItem[]`，把 `[...history, userMessage]` 作为 input 传入；run 后把 `result.state.history` 原子写回 `session.jsonl`。跨 run 记忆语义不变（实测：第二轮 mock 请求能看到上一轮的 `user/assistant/tool` 消息）。
- **`RunState` checkpoint 可恢复未完成的 run**（实测）：在 turn 边界（`tool_call_output_item` / `message_output_item`）、以及 run 开始与结束时把 `result.state.toString()` 落盘到 `runs/<id>.state.json`；`RunState.fromString(agent, str)` 后用 `runner.run(agent, restored)` 继续，若 checkpoint 已含 tool output 则工具**不会**重复执行，run 正常收尾（实测）。**完成态（terminal）仍不可 resume**（`Accepted final output cannot be resumed directly from serialized terminal state`）。
- **安全降级**：`wake` 对每个持久化 `running` submission：无 checkpoint → 标 `interrupted` + `reason`（durable pending 开关开启时为 `unanswered` + `reason`）；checkpoint 不可恢复（SDK 抛错）→ 同样安全降级；两者都**不重跑**。只有恢复成功才继续 run 并写终态。
- **工具副作用 at-least-once**：若 checkpoint 停在 tool 执行之前（崩溃窗口），resume 时 SDK 可能重新派发该 tool；adapter 用 `tools.jsonl` 的已存记录做 **replay guard**，命中已 settled 的 `callId` 时返回存量输出、不再执行 tool body。**不对 exactly-once 作承诺**。
- `prepareSleep`：无 in-flight run → 持久化并 park（`state="sleeping"`，返回 success）；有 in-flight run → `BusyError`(409)（保持）。所有写入在 park 前均已 await，不丢 session/submissions/tools 索引。
- `wake`：若本进程已有 in-flight run → `BusyError`(409)，避免两个 run 写同一 submission；否则 re-open 后扫描并恢复未完成的 run（后台继续，`wake` 返回 `ready`）。
- 结论：`durableResume = true`（best-effort：仅当存在可恢复 checkpoint；否则安全降级）。

### 0.5 capabilities 实测值（durable pending 默认关闭）

```json
{
  "protocolVersion": "2",
  "harness": "openai-agents",
  "features": {
    "toolCallArguments": "live+history",
    "toolCallDetails": "live+history",
    "toolCallOutput": "live+history",
    "nestedToolCalls": false,
    "toolCallHistory": true,
    "toolCallPagination": true,
    "toolCallFullOutput": "path-only",
    "thinking": "live",
    "images": false,
    "usage": true,
    "cancel": "cooperative",
    "suspend": true,
    "durableResume": true,
    "runUsage": "final",
    "configRevision": "echo"
  }
}
```

上表是**默认关闭/未设置** `VELA_DURABLE_PENDING` 且未开启 handoff 演示开关时的形状（等待控制面
4.3/4.4b–d 就绪前的安全默认）。按决策 M，内置 adapter 默认单 agent，使用租户配置的 instructions，
不注入额外 agent，也不声明 `handoff`/`agentIdentity`。显式设置 `VELA_HANDOFF_DEMO=1|true|yes|on`
（或 `handoffDemo: true`）时才启用固定演示拓扑 `vela → research → reviewer`（SDK `handoff()` 工具
`transfer_to_research` / `transfer_to_reviewer`），声明 `handoff:"live+history"` 与
`agentIdentity:"live+history"`（TCK 组 7 在该模式下执行）：`RunHandoffCallItem`/`RunHandoffOutputItem`
映射为 `kind:"handoff"` 记录，记录与 progress `tools[]` 携带目标 `agent`；`agent.id`/`name` 为框架
agent name（决策 E，不加 harness 前缀），`handoffFrom` 为来源 agent name，`instructionsSummary` 为
规范化并截断到 ≤512 字符的摘要（绝非完整 instructions）。`parentCallId`：首条 handoff 为 `null`，
后续 handoff 指向同 submission 的上一条 handoff callId；handoff 后目标 agent 产生的**非嵌套**普通工具
保持 v1 语义 `parentCallId:null`，产生者只用 `agent` 表示（决策 M）；`kind`/`parentCallId`/`agent`
经 `/tools` 分页与进程重启持久保留；handoff 输出也是 checkpoint 边界，durable pending 开启时随
`RunState` 一起恢复当前 agent。显式开启（`VELA_DURABLE_PENDING=1|true|yes|on` 或 `durablePending: true`）时，
`/capabilities` 追加 `approvals:"live+decisions"`、`subagentCalls:true`、`eventWaits:true`，
`input` 方法暴露，approval 门与 `call_agent` / `wait_for_event` 注册；TCK 组 3–5
在这种模式下通过，组 8 的 artifacts 校验/透传子用例实际执行，组 6 按 `inputInjection` absent 校验其诚实拒绝。
§7.2 的 `/input kind:"result"` 与 `call_agent` 引用继续只做校验/透传，子结果引用不聚合，模型自由文本不解析。
D3b 另提供始终可用的 `publish_artifact`，声明 `features.artifacts:true`，`GET` 仅暴露本 submission
显式发布的文件，并通过 §7.2.3 content 端点读取。`inputInjection` **始终不声明（absent）**：SDK 0.24.0 的 `RunState.addInput` 只为「已恢复
的 RunState 在下一次模型调用前」暂存输入，不能在流式 busy run 中安全 steer，也没有 pi-durable
式的 durable 排队队列；本 adapter 不伪造该能力，`kind:"message"` 在开启时返回 `400`
（`message input is not supported`）。关闭/默认（`0|false|no|off`、空串/未设置或
`durablePending: false`）时省略上述三个 pending 能力，`input` 方法不暴露
（`/submissions/:id/input` 返回 `501`），approval 工具 fail-closed、中立 park 工具不注册。
未识别的值（如 `flase`、`disable`）在启动/解析配置时直接报错，不会静默切换。

`thinking` 声明为 `"live"` 仅表示 adapter 会透传 reasoning 流；是否有内容取决于模型。`suspend` 为 `true` 表示「空闲时才允许 park」（有 in-flight run 返回 409），不是「任意时刻可挂起」。`durableResume` 为 `true`：可以从 `RunState` checkpoint 恢复未完成的 run，但仅限有 checkpoint 的 turn/tool 边界，恢复失败则安全降级（见 §0.4），且工具副作用为 at-least-once。

### 0.5.1 Artifact 发布（D3b，v2 §7.2）

`publish_artifact` 始终注册，不依赖 durable pending。路径复用既有 workspace boundary，只接受 workspace 内的相对路径与普通文件。
发布时由 D3a 的 `ArtifactStore` 流式复制到 `VELA_ARTIFACT_DIR`（默认 workspace 同级 `.vela-artifacts`），
同时计算实际 `size` 与 `sha256`，源文件后续修改不影响内容。单文件、submission 总字节与 64 条限制均在复制前/中检查。

Artifact metadata 保存在 `<conversation>/artifacts/<submissionId>.json`，与 `RunState` checkpoint 分离，避免终态 run 写入覆盖发布记录。
稳定 artifact ID 由 `submissionId + toolCallId` 派生，replay 先查 retained tool result，再查 invocation metadata。
因此复制后、metadata 提交前崩溃的重放会覆盖同一私有目标，metadata 提交后、tool history 提交前崩溃的重放返回原结果，均不增加重复记录。
崩溃遗留的 `.tmp-*` 文件在下次提交或 replay 时清理。

固定的 `@openai/agents@0.24.0` 将 `FunctionCallItem.callId` 定义为必填字符串，并在执行工具时通过
`details.toolCall` 传入。直接调用、自定义 runner 或其他 SDK 版本若未提供非空 call ID，工具会在 replay 查询或
文件复制前以 `invalid_tool_call_id` 明确拒绝，不会退回到共享 invocation key。这是有意的兼容边界，调用方必须
提供稳定的 per-call ID 才能安全使用 `publish_artifact`。

`GET /submissions/:id` 始终返回 `artifacts[]`，但只包含当前 submission 的发布记录。子调用经 `/input kind:"result"` 注回的引用不聚合。
共享 runtime envelope 与 standalone server 均提供 §7.2.3 content 路由，返回测得的 media type、size、digest 与 `nosniff`。
`cleanupArtifacts(submissionId)` 幂等删除当前 submission 已发布记录的私有文件并保留 metadata；
空目录会一并删除，意外/未发布文件不会被触碰。E1 自动保留期按终态 `updatedAt` 起算，默认 7 天，
`VELA_ARTIFACT_RETENTION_DAYS=0` 禁用；启动与每小时清理均不调用控制面，也不删除 submission、
RunState checkpoint、工具历史或 workspace 文件。已清理文件的 content 路由返回 `404`，`GET`
继续返回原 `artifacts[]`。未新增 HTTP 删除路由。

新增工具会改变 OpenAI Agents checkpoint 的工具集合。`publish_artifact` 不计入兼容用的 config digest payload，但恢复时仍完整比较 `toolNames`，因此旧 checkpoint 会按既有安全规则返回 `config_drift`，不会静默忽略工具集合变化。

### 0.6 完成 / 未完成 / 待验证

**已完成（Phase 1 + Phase 2 + v2 cancel/usage/config + §5 handoff/agentIdentity + §7.2 artifacts，实测）**：`createOpenAIHarnessAdapter` 工厂；env→Provider 映射与校验；本地 `FileSession`（Phase 2 改为 adapter 自管历史，见 §0.4）；`read`/`write`/`edit`/`bash`（语义对齐 pi）；工具历史 + 分页；progress SSE；submit/status；`prepareSleep`/`wake`；capabilities；自包含 HTTP server + `VELA_API_TOKEN` 鉴权 + 409/501 映射。Phase 2 追加：存储抽象（`SessionStore`/`WorkspaceStore` + `StorageBackend`，见 §0.9）；写入 fsync + 原子 rename + per-path 锁；截断 JSONL 自愈、完整损坏行报错；跨进程重启读回 session/submissions/tools；`RunState` checkpoint + `wake` 恢复未完成 run + 安全降级；replay guard 去重；崩溃重放幂等；v2 cancel（协作式 `AbortController`，终态 `unanswered` + `reason:"aborted"`，关停/close 走 `shutdown`）；v2 final usage[]（旧 usage 对象读时归一化）、config 持久化回显与 §7.2 artifacts（D3b：`publish_artifact`、私有存储、本 submission 的 `GET artifacts[]` 与 content 端点；durable pending 开启时另做 `/input`/`call_agent` 引用校验与透传，子结果不聚合、模型自由文本不解析）。本地测试位于 `runtime/test/openai-agents-*.test.ts`（mock Chat Completions，无外网即可跑，含 D3b artifact 专项用例），v2 cancel 另有 `runtime/test/cancel.test.ts`。

**已完成补充（handoff/agentIdentity，显式开关下实测）**：`VELA_HANDOFF_DEMO=1` 时启用固定 `vela → research → reviewer` 演示拓扑与 `handoff.ts`；`RunHandoffCallItem`/`RunHandoffOutputItem` → `kind:"handoff"` 记录（`agent`/`handoffFrom`/`parentCallId` 链、≤512 字 `instructionsSummary`）；目标 agent 的非嵌套工具记录与 progress `tools[]` 带 `agent` 且 `parentCallId:null`（决策 M）；`/tools` 分页与重启持久化；handoff 输出 checkpoint 边界与 durable pending 恢复；TCK 组 7 在 `VELA_HANDOFF_DEMO=1` 下通过。默认关闭时不声明这两项能力且只构造配置的单 agent。

**未完成**：Responses 真机 e2e（Phase 1 已用 AgentGateway Responses 跑通；mock 仍用 Chat Completions 降级，见 §0.7）；嵌套 `agent.asTool`；自定义多 agent 图；hosted 工具；图片；**外部 PG 后端**（§0.9 已预留接口）。approval/subagent/event 已实现并在显式开启 `VELA_DURABLE_PENDING=1` 时通过 TCK 组 3–5（默认关闭，能力仅在开启时声明）。
**运行中消息注入未实现**：`inputInjection` 不声明（absent），`kind:"message"` 返回 `400`
（关闭时 `/input` 返回 `501`），原因见 §0.5/§0.11（SDK 无原生命中排队语义，`RunState.addInput`
仅适用于恢复态的下一次模型调用，不能安全覆盖 busy stream/持久 checkpoint）。

**待验证（需连真机/Responses 端点）**：Responses 流事件、usage、reasoning 字段细节；`thinking` 在不同模型上的实际可得性；hosted 工具的可观测性；Responses 下 `previousResponseId` / compaction 的隔离影响（本 adapter 不使用）。

### 0.7 Responses vs Chat Completions（实测降级说明）

adapter 默认 `api="responses"`（`VELA_LLM_API` 不设时），符合任务决策 G。但本地 mock（Node http + SSE）对 Responses 协议过于复杂，**HTTP e2e 测试显式使用 `api="chat_completions"` 降级**（`test/openai-agents-e2e.test.ts`、`test/openai-agents-server.test.ts`）。adapter 到协议的映射代码两条路径共用，只有 SDK Provider 的 `useResponses` 不同；Responses 路径已随生产代码编译与 typecheck，但**真机行为待验证**。

### 0.8 与 framework seam 的兼容工厂（`index.js`）

framework agent 在 `runtime/src/harness/adapter.ts` 冻结了 `HarnessAdapter`（方法
`capabilities/open/close/health/ready/submit({requestId,aggregateId,prompt})/status/progress/toolCalls/prepareSleep/wake`），
并在 `VELA_HARNESS_ADAPTER=openai-agents` 时动态 `import("../adapters/openai-agents/index.js")`
取 `createOpenAIHarnessAdapter(options)`（`AdapterFactoryOptions = {harnessId, env?, workspaceRoot?, connection?}`）。
本 spike 分支没有该 seam 文件，因此 shim 用**结构类型** `FrameworkCompatibleAdapter` 实现、
**不 import** `../../harness/adapter.js`。

两个工厂：

| 工厂 | 签名 | 用途 |
| --- | --- | --- |
| `createOpenAISpikeHarnessAdapter` | `(options: OpenAIAdapterOptions) => OpenAIHarnessAdapter` | 原 spike 工厂（`adapter.ts` 里 `createOpenAIHarnessAdapter` 的公开别名）；自包含 `server.ts` 与 standalone 测试使用。 |
| `createOpenAIHarnessAdapter` | `(options?: {harnessId?; env?; workspaceRoot?}) => FrameworkCompatibleAdapter` | framework 动态装载器按名解析的工厂；返回结构化的 seam 面，不 import `harness/adapter.ts`。 |

`FrameworkCompatibleAdapter` 与 seam 对齐：`harnessId` 为只读属性，`ready()` 为 `Promise<void>`，
`submit` 接收 `{requestId?, aggregateId, prompt}`，`progress(submissionId, signal, emit)` 在流结束 /
`signal` abort 时 resolve，`toolCalls(submissionId, {limit, cursor})`。

**status 映射**（spike `SubmissionRecord.status` → seam `AdapterSubmission.status`）：

| spike status | 中性 status | 附加字段 |
| --- | --- | --- |
| `done` | `done` | `answerEntry = {model:[{provider:"openai-agents", model, content:[{type:"text",text:answer}]}]}`（兼容 control-plane `actorAnswerEntry` 解析） |
| `running` | `placed` | `pendingInputs`（durable pending 开启且有未决时） |
| `interrupted`（durable pending 开启） | `placed` | `pendingInputs`（权威视图，来自 checkpoint） |
| `error` / `interrupted`（开关关闭的 legacy 降级）/ `unanswered` | `unanswered` | `reason`（error 文本，非空时） |
| 其它 | `unanswered` | — |

未知 submission：spike `status()` 抛 `NotFoundError` → shim 返回 `undefined`（seam 约定），
envelope 据此 404；`progress()` 对未知 id 则抛出 `AdapterNotFoundError`（在发出第一帧前）。

**错误名映射**（framework 的服务器按 `error.name` 映射 HTTP 状态，因此 shim 构造新 `Error` 并设 `name`）：

| spike 错误 | shim `name` | HTTP |
| --- | --- | --- |
| `BusyError`（`status=409`） | `AdapterBusyError` | 409 |
| `UnsupportedError`（`status=501`） | `AdapterUnsupportedError` | 501 |
| `NotFoundError`（`status=404`） | `AdapterNotFoundError` | 404 |
| 其它 `AdapterHttpError`（如 `BadRequestError` 400） | `HttpError` + `status` 字段 | 同 `status` |
| 非 adapter 错误（如 `ConfigError`） | 原样抛出 | envelope 记为 unknown（默认 503） |

`ready()`：`spike.ready()` 为真直接返回，否则抛 `name:"HttpError" status:503`；`open()` 仍是唯一
读取凭证 / 建连的入口（工厂本身无副作用，`/capabilities` 与 `golden` actor 不需唤醒）。

`env`：`OpenAIAdapterOptions` 新增可选 `env` 与 `stateRoot`；`resolveConfig(options, options.env ?? process.env)`
与 `harnessId` 解析都优先使用它，`stateRoot` 也可从 `VELA_STATE_DIR` 读（见 §0.10）。framework 的
`AdapterFactoryOptions.env` 直接透传，因此测试 / 多租户可注入配置而不改全局 `process.env`；standalone 测试的既有调用不受影响。

**framework 服务器按名映射**：409/404/501 与 `HttpError.status` 的 HTTP 编码由 framework agent 的
`runtime/src/server.ts` 负责（本分支不改该文件）；只要 `error.name` 命中上表即可按中立协议返回。

### 0.9 Phase 2 持久层：存储抽象、恢复与 PG 迁移点

**模块**：`runtime/src/adapters/openai-agents/storage.ts` 定义传输无关接口，`store.ts` 提供 file 实现。

| 接口 | 职责 | file 实现 | 未来 PG 实现（设想） |
| --- | --- | --- | --- |
| `WorkspaceStore` | 全局身份：aggregate→conversation、submission id 分配、枚举未完成 ref | `FileWorkspaceStore`（`conversations.json`、`submissions-index.json`） | `conversations` / `submission_index` 表 |
| `SessionStore` | 单会话持久状态：submissions、tool records、history、RunState checkpoint | `FileSessionStore`（`submissions.json`、`tools.jsonl`、`session.jsonl`、`runs/*.checkpoint.json`；开关关闭/迁移兼容 legacy `runs/*.state.json`） | `submissions`、`tool_records`、`session_items`、`run_states` 表 |
| `StorageBackend` | 上述两者的工厂 | 默认 file | 构造时注入 `PgWorkspaceStore`/`PgSessionStore` |

adapter 通过 `OpenAIAdapterOptions.storage` 接收 `StorageBackend`；默认在 `openInternal()` 构造 file 后端。
**迁移点**：换 PG 只需实现这两个接口并注入，adapter 代码不改（`wake` 通过 `WorkspaceStore.listSubmissionRefs()` 枚举，不假设文件布局）。表族建议与 pi-durable **同 schema 不同表**（`openai_*` 前缀），避免两 adapter 互相污染。

**file 后端的可靠性**：

- `atomicWrite` = 同目录 temp file → `fsync(file)` → `rename` → best-effort `fsync(dir)`；
- `KeyedLock` 按路径串行化读改写（append-only JSONL 与 `submissions.json` 不交错）；
- `readJsonlTolerant`：崩溃截断的最后一行（无尾换行且不可解析）被丢弃并自愈重写；**完整但损坏**的行仍抛 `path:line is corrupt`；
- 写失败不回静默：`OpenAIAdapterOptions.onPersistenceError`（默认 stderr）+ `health().lastPersistenceError`。

**跨进程恢复**：新 adapter 实例指向同一 `VELA_WORKSPACE_ROOT` 与 `VELA_STATE_DIR` 即可读回 session/submissions/tools；`submissions.json` 的 `requestId` 去重使重启后重复 submit 返回原 submission，不重新调用模型。

### 0.10 Runtime hardening（审计优先级 ①）

两类 adapter 共用 `runtime/src/safe-env.ts`、`runtime/src/workspace-boundary.ts`、
`runtime/src/bash-limits.ts`。

**环境变量白名单**：`sanitizedShellEnv()` 只保留一组良性系统变量（`PATH`、`HOME`、`LANG`、
`TZ`、`TERM`、`USER`、`SHELL`、`TMPDIR`、`NODE_ENV` 等），绝不透传宿主 `process.env`。
因此 agent 无法用 `env`/`printenv` 读到 `VELA_API_TOKEN`、`VELA_LLM_API_KEY`、
`VELA_DATABASE_URL`、`VELA_PG_CA_PEM` 等部署密钥。需要子进程知道 `VELA_WORKSPACE_ROOT` 这类
非敏感值时，通过 `sanitizedShellEnv(extra)` 显式加入，而不是透传整个环境。OpenAI adapter 的
`bash` 在 `createLocalTools` 内把 `options.env` 默认设为白名单；pi-durable 侧除了把
`NodeExecutionEnv.shellEnv` 换成白名单，还在 `bash` 的 `prepare` 钩子里强制
`inheritEnv: false`（否则 `NodeExecutionEnv` 会把 `process.env` 合并回来）。**这是凭证边界，
不是文件系统沙箱**。

**状态目录移出 workspace**：metadata 根改为 `VELA_STATE_DIR`（默认 `$HOME/.vela-state`），
即 `<stateRoot>/openai-agents/<conversationId>/{session.jsonl,submissions.json,tools.jsonl,runs/*}`
与全局 `<stateRoot>/openai-agents/{conversations.json,submissions-index.json}`；agent cwd 仍是
`<VELA_WORKSPACE_ROOT>/<conversationId>`。因此 agent 工具无法用 `../.openai-agents/...` 命中
持久化状态（相对越界也会被下面的路径边界拒绝）。`VELA_STATE_DIR` 应指向持久卷，否则
suspend/resume 会丢状态。

**路径边界**：`read`/`write`/`edit` 先用 `assertWithinWorkspace(cwd, path)` 解析路径（逐段跟随
符号链接，含悬空链接），越出 `<VELA_WORKSPACE_ROOT>/<conversationId>` 即返回错误结果；返回的
canonical 路径就是实际读写路径，避免 check/use 之间的链接切换。pi-durable 在
`coding-tools` 注册时用 `guardPath` 包装这三个工具。恢复重跑时也用同一防护校验持久化路径。

**bash 超时**：`normalizeBashTimeoutSeconds` 对缺省/非法/非正数用默认值 120s，超过 600s 则截到
600s。OpenAI adapter 超时后用 `detached` 进程组 `SIGKILL` 整棵进程树（否则守护化子进程会握住
stdio 让 `close` 回调迟迟不返回），并返回 `isError` 结果；pi-durable 侧的 `coding-tools`
注册用 `guardBashTimeout` 对首次执行和恢复重跑应用同一默认值与上限。这样挂起的命令不会永久占住 run、
连带阻塞 `prepare-sleep`。

**剩余风险（不夸大）**：`bash` 仍运行未受限的 shell，可读绝对宿主路径、`/proc/<pid>/environ`
等，环境白名单只移除 `env` 这种最直接的泄漏；真正的隔离边界仍是 Substrate Actor/容器，而不是
本 adapter。`read/write/edit` 的边界是 Node 本地文件系统的 lexical+realpath 校验，不是内核级
沙箱；对同一主机上其它进程可直接访问的部分无能为力。

### 0.11 Durable pending（v2 §4 / `docs/runtime-durable-pending.md` §3，4.2）

**默认关闭（等待控制面 4.3/4.4b–d）**：`VELA_DURABLE_PENDING` 默认 off；显式开启
（`VELA_DURABLE_PENDING=1|true|yes|on` 或 `OpenAIAdapterOptions.durablePending: true`）才启用
single-checkpoint pending 行为、暴露 `input`，并声明 `approvals:"live+decisions"` /
`subagentCalls:true` / `eventWaits:true`（TCK 组 3–5 与组 8 artifacts 校验/透传子用例在
此模式下通过；§7.2 引用校验/透传随此开关生效，`features.artifacts:true` 则独立于该开关）；
`suspend:true` / `cancel:"cooperative"` / `runUsage:"final"` /
`configRevision:"echo"` 始终不变。关闭/默认（`0|false|no|off`、空串/未设置或
`durablePending: false`）保持之前的 v1 行为（只写 legacy `runs/<id>.state.json`，`open()` 不做
checkpoint 恢复，`wake()` 走 legacy `running` 恢复/降级，approval 工具 fail-closed、中立 park 工具
不注册；capabilities 省略上述三个 pending 能力，framework shim 不暴露 `input`）。未识别的值直接抛配置错误，不静默启用/关闭。

开启后：

- **单一 checkpoint 文件**：`<state>/openai-agents/<conv>/runs/<id>.checkpoint.json` 原子写入
  （temp + fsync + rename + dir fsync），包含 `RunState`、pending 登记、`/input` 收据、`version`
  （CAS 递增）、`phase ∈ waiting|ready_to_resume|resuming|closed`、`agentName` / `toolNames` /
  `configDigest`。`configDigest` 始终是当前 adapter 配置的 SHA-256（model/api/baseURL/instructions/
  approval 策略等），不使用提交里的 §7.3 `config.digest` 自比较；恢复前不一致 →
  `unanswered` + `reason:"config_drift"`。
- **pending 工具**：`VELA_APPROVAL_TOOLS=bash,write`（逗号分隔、trim、空=无）把对应本地工具标为
  静态 `needsApproval:true`；`call_agent` / `wait_for_event` 名称与参数 schema 固定取自
  `protocol.ts`，同样恒 `needsApproval:true`，`execute` 只读决策侧表（缺失 fail-closed）。参数大小
  Q6 在 interruption→pending 构建时先检查（`subagent_call` ≤64 KiB、其它 ≤8 KiB），超限不发布
  pending/progress，直接以 `arguments_too_large` 工具错误交还模型。
- **/input 决策**：`approve`（可带改参）、`reject`、`result`、`error`；`message` / `custom` 在
  pending 查询后返回 400（`message` 无 `target` 也直接返回 400，因为 `inputInjection` 未声明；
  不伪造 pi-durable 的 busy 排队语义；也不返回 `createdSubmissionId`）；校验顺序为收据 → pending
  查询（不存在/不属于本 submission → 404）→ kind/override 校验（400）→ 已解决（409）。收据以 `(submissionId, idempotencyKey)` 存于
  checkpoint，`inputId = in_<pendingId>`；最后一条决策与 `phase:"ready_to_resume"` 同一次 CAS 写入
  后返回 202，后台再 CAS 认领 `resuming` 并 `RunState.fromString` + `state.approve/reject` +
  `Runner.run`。恢复/取消竞争时由 resuming task 的 AbortController 阻止未注册 live run 的工具执行。
- **Q2 审批改参（模拟）**：approve+`arguments` 时工具包装层用覆盖参数执行，`ToolCallRecord.arguments`
  记录**实际执行参数**（审计以此为准）；模型历史中的 function_call 仍保留**原始参数**。
- **状态与休眠**：`GET /submissions/:id` 的 `pendingInputs` 来自 checkpoint；`prepareSleep` 允许纯
  `waiting`（全部 in-flight 都在等 pending），对 `running` / `ready_to_resume` / `resuming` / 恢复中
  返回 409；`wake`/启动恢复 `running` + `ready_to_resume` + 崩溃的 `resuming`，纯 `waiting` 等
  `/input`；cancel 在 pending/恢复中关闭 checkpoint、保留收据并阻止新 key。
- **CAS 假设**：file checkpoint 的 compare-and-swap 仅在同一进程内用共享路径锁串行化，不支持多进程
  并发写同一状态目录；多进程需要未来的 PG `SessionStore` 事务（`storage.ts` 已预留接口）。
- **环境变量**：`VELA_DURABLE_PENDING`（默认 false/关闭；显式 `1|true|yes|on` 开启上述行为与 framework `/input` 方法，`0|false|no|off` 保持关闭，未识别值报错）、
  `VELA_APPROVAL_TOOLS`（需审批本地工具列表）；`VELA_STATE_DIR` 下的状态目录需位于持久卷
  （运维上依赖 ActorTemplate `runtime-openai-v9` 将 `durableDir` 挂载到 `/var/lib/vela-state`
  并设置 `VELA_STATE_DIR`）。
- **Q4 声明冲突说明**：实现保持 `capabilities().suspend === true`（v1 声明不变），**不做**运行时
  挂载点/设备自检，也不根据状态目录是否位于持久卷动态修改能力声明。`docs/runtime-durable-pending.md`
  的 Q4 已改为「已确认」：持久性由 ActorTemplate `runtime-openai-v9` 的 durableDir /
  `VELA_STATE_DIR` 保证（运维确认），不做运行时自检。

### 0.12 配置版本校验（#176 P6）

- **准入（v2 §7.3.2）**。共享 HTTP 入口通过 `submitWithRawConfig` 把原始引用交给 adapter。
  串行准入先查 `requestId`，再校验和写入。默认 `echo` 在现有字段边界内接受任意 digest 格式并回显引用。
  内部开关 `VELA_OPENAI_CONFIG_REVISION=verify` 启用精确字节校验，`VELA_CONFIG_DIR` 未设置或为空时
  使用 `/run/vela/config`。非法引用返回 `400 {"error":"invalid config"}`，无法读取、损坏或摘要不匹配
  返回 `409 {"error":"config mismatch"}`。两类失败均不创建 submission，且 `/readyz` 独立于配置校验。
- **配置快照**。配置校验后再校验身份和价格快照，并分配会话与 submission ID。原始配置与价格快照
  随同一次 submission 写入持久化。重启和 wake 后保留原快照，
  `GET` 仅回显引用。revision 字段到 Agent run 的映射由后续交付，`features.configRevision` 的
  `verify` 声明和对应 TCK 由 P8 交付。
- **输入继承（v2 §7.3.3）**。N/A。OpenAI Agents 未声明 `inputInjection`，其 `/input` 只处理原
  submission 的 targeted 决策，不创建子 submission。

### 0.13 静态工具策略（#185）

仅在内部 `VELA_OPENAI_CONFIG_REVISION=verify` 准入路径读取已验证 `config.json` 的 `toolConfig`
和 `approvalConfig`，按 S1 规则解析后把 allow/deny、审批列表及准入时的 `VELA_APPROVAL_TOOLS`
并集固定到 submission。恢复、`/wake` 和 targeted input 继续使用该快照；之后删除配置目录、
切换 revision 或修改环境变量不改变已准入 run。`echo`、缺省配置或没有配置块的 submission 保持
原有工具和审批行为；未知字段被忽略，非法或历史遗留的已知规则按 fail-closed 禁止该 submission
的工具。

- **工具身份与基线**：每个 Agent 以 Vela function tools、用户/SDK 增加的可拦截 function tools
  和 client-side MCP 注册为基线；MCP 同时匹配 canonical `mcp:<server>/<tool>` 与已登记 provider
  别名。`allow` 缺省为整个基线，`[]` 表示无工具；`deny` 优先；`approvalConfig.tools ∪
  VELA_APPROVAL_TOOLS` 命中需要人工审批。
- **清单与执行**：`buildToolsForAgent` 在把工具交给 SDK 前过滤每个 Agent（含 handoff 目标 Agent）
  的注册；强行调用在工具边界以原 call ID 返回
  `{"error":{"code":"tool_denied","message":"Tool call denied by policy."}}`，不执行实现，
  工具历史记录 `status:"error"`、`isError:true`、`arguments:{}`、`diagnostics[].code:"tool_denied"`
  及 revision 引用。未协商 `features.approvals` 或审批不可用时以 `approval_required` fail-closed；
  未注册工具仍走 SDK 的未知工具错误。受策略约束的 `Runner` 使用
  `toolNotFoundBehavior:"return_error_to_model"` 与 `toolErrorFormatter`，在 output-item
  settle 分支用原 call ID 持久化合成结果。
- **能力与验证**：不声明 `features.toolPolicy`（待 P8 实测后声明），`configRevision` 默认仍为
  `echo`。`runtime/test/openai-tool-policy.test.ts` 覆盖多 Agent 清单过滤、deny/别名强行调用
  审计、审批并集跨重启及 targeted input 重放、空/非法/缺省策略与缺审批能力、重复 canonical
  注册拒绝。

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
| handoff | `RunHandoffCallItem`/`RunHandoffOutputItem`（`sourceAgent`/`targetAgent`）；对模型是 `transfer_to_<agent>` 工具 | 直映+转换 | 映射为 `kind:"handoff"` 记录，带目标 `agent` 身份、`handoffFrom`、`parentCallId` 链与 ≤512 字 `instructionsSummary`；live progress 与历史均透传（实测，§4.2）。 |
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

**实测修正（以 spike 实现为准）**：

- **Responses vs Chat Completions**：默认 Responses（决策 G），Chat Completions 为显式降级项；mock e2e 用后者（§0.7）。
- **thinking**：SDK 无独立 `RunReasoningItem` 文本入口的统一保证；归一化流事件 `response.reasoning_summary_text.delta` 与 `reasoning_item` 可提取，**仅 reasoning 模型有**，否则为空（不伪造）。
- **nested（agent.asTool）**：本 spike **未实现**，capabilities `nestedToolCalls:false`；非 handoff 顶层工具 `parentCallId` 为 `null`。
- **handoff**：默认单 agent 不声明；显式 `VELA_HANDOFF_DEMO=1` 时声明 `handoff:"live+history"` / `agentIdentity:"live+history"`。SDK `RunHandoffCallItem`/`RunHandoffOutputItem` 映射为 `kind:"handoff"` 记录（目标 `agent` + `handoffFrom` + handoff `parentCallId` 链 + ≤512 字 `instructionsSummary`），目标 agent 的后续**非嵌套**工具记录/进度带 `agent` 且 `parentCallId:null`（决策 M）；演示拓扑 `vela → research → reviewer`；详见 §4.2。
- **cancel**：`AbortController` 实测可 abort（`cancelled===true`）；v2 `POST /submissions/:id/cancel` 已接入，capabilities `cancel:"cooperative"`，终态 `unanswered` + `reason:"aborted"`（关停/close 使用不同的 `shutdown` reason，不冒充用户取消）。
- **suspend / durableResume**：`prepareSleep` 在无 in-flight run（或 durable pending 开启时全部为纯 `waiting` pending）时成功；`running` / `ready_to_resume` / `resuming` / 恢复中返回 409。`wake`/启动恢复持久化 `running`、`ready_to_resume` 与崩溃遗留的 `resuming`；`RunState` **无法 resume 已完成的 run**，恢复失败在开关关闭时降级为 `interrupted`+reason、开启时降级为 `unanswered`+reason。`durableResume:true`（best-effort）。
- **tracing**：全局 `setTraceProcessors([])` + `setTracingDisabled(true)`，RunConfig 双保险；**不外发**。
- **approval/HITL、guardrails**：approval / `call_agent` / `wait_for_event` 已实现，但默认关闭；显式开启 `VELA_DURABLE_PENDING=1`（或 `durablePending: true`）时注册并声明 `approvals` / `subagentCalls` / `eventWaits`，TCK 组 3–5 在该模式下通过；关闭/默认时 approval 工具 fail-closed、中立工具不注册且 capabilities 省略这三项。guardrails 未实现。
- **hosted tools / MCP / computer**：**未实现**；capabilities 无对应声明。
- **多模态输出（图片）**：`read` 只返回文本；`images:false`。

---

## 4. 工具调用历史（`ToolCallRecord`）

### 4.1 SDK 可提供的字段

| `ToolCallRecord` 字段 | SDK 来源 |
| --- | --- |
| `callId` | `RunToolCallItem.rawItem.callId`（模型工具调用 id；`agent.asTool` 外层同） |
| `name` | `rawItem.name`（+ `rawItem.namespace` 进 `details`） |
| `kind` | 顶层 function/tool call = `model`；`agent.asTool` 内层子 run 的工具 = `nested`；SDK handoff = `handoff` |
| `parentCallId` | 嵌套：外层 agent tool 的 `callId`；handoff 记录：上一条 handoff 的 `callId`（首个 `null`）；handoff 后目标 agent 的普通非嵌套工具保持 v1 语义 `null`（产生者由 `agent` 表示，决策 M） |
| `agent` | `RunHandoffCallItem.agent` / `RunHandoffOutputItem.sourceAgent`/`targetAgent` / `RunToolCallItem.agent`；`{id,name,handoffFrom,instructionsSummary}`，`id`/`name` 为框架 agent name，摘要 ≤512 字 |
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
- **handoff（显式 `VELA_HANDOFF_DEMO=1` 时已实现，v2 §5）**：演示拓扑 `vela → research → reviewer`，模型看到
  `transfer_to_research` / `transfer_to_reviewer` 工具。SDK 发出 `RunHandoffCallItem`
  （`rawItem.callId/name/arguments`，`agent` = source）后执行交接并发出
  `RunHandoffOutputItem`（`rawItem.callId/name/output`，`sourceAgent`/`targetAgent`）。
  adapter 在输出事件上写一条 `kind:"handoff"` 记录：`callId`/`name`/`arguments`/输出来自
  handoff call/output，`parentCallId` 为同 submission 上一条 handoff 的 callId（首个 `null`），
  `agent` 为**目标** agent 身份（`id`/`name` = 框架 agent name，`handoffFrom` = source name，
  `instructionsSummary` = 规范化截断到 ≤512 字符的摘要，不落完整 instructions）。随后目标 agent
  的普通非嵌套工具记录（及 progress `tools[]`）保持 `parentCallId:null`（决策 M），只携带同一
  `agent` 身份；handoff 自身在 live progress 中先以 `kind:"handoff"` + 目标 `agent` 显示为
  `running`，输出后转 `done` 并落盘。handoff 输出是 checkpoint 边界；`RunState` 恢复后按
  `restored.currentAgent` 与已落盘 handoff 记录重建当前 agent / handoff 链。当前限制：演示拓扑
  固定且仅显式开关开启，不支持自定义 agent 图或 `agent.asTool`，不承诺跨 harness handoff 迁移。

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

**实测已经落地**：字段名以 `docs/runtime-protocol.md` 的冻结 v1 字段为准（`CapabilitiesFeatures`），
实现值与 JSON 见 §0.5。下方早期草稿用了 `submit` / `progress.text` / `tools.*` 等**非 v1 自造字段名**，
保留仅作历史；不要按它实现。

§0.5 的实测值对照：

| v1 feature | 实测值 | 依据 / 诚实声明 |
| --- | --- | --- |
| `toolCallArguments` | `"live+history"` | `tool_call_item.arguments` 解析 + sink 落盘 |
| `toolCallDetails` | `"live+history"` | 工具 sink 的 `details`（bash 含 `fullOutputPath`） |
| `toolCallOutput` | `"live+history"` | 模型可见输出 |
| `nestedToolCalls` | `false` | 未实现 agent-as-tool |
| `toolCallHistory` | `true` | `tools.jsonl` 持久层 |
| `toolCallPagination` | `true` | 复用 `paginateByStartedAt` + cursor |
| `toolCallFullOutput` | `"path-only"` | bash spill 路径，字节不服务 |
| `thinking` | `"live"` | 透传 reasoning（仅 reasoning 模型有内容） |
| `images` | `false` | `read` 只返回文本 |
| `usage` | `true` | `state.usage` 持久化 |
| `cancel` | `"cooperative"` | v2 cancel 端点；`AbortController` 协作式中断，终态 `unanswered` + `reason:"aborted"`；close 走 `shutdown` |
| `suspend` | `true` | 保持不变（v1 语义）：无 in-flight run 时可 park；durable pending 开启后纯 `waiting` 也可 park，`running`/`ready_to_resume`/`resuming` 仍 409。**不做运行时设备自检**；持久性依赖 ActorTemplate `runtime-openai-v9` durableDir + `VELA_STATE_DIR`。设计稿 Q4 已确认（运维保证，无运行时自检） |
| `durableResume` | `true` | `wake` 从 `RunState` checkpoint 恢复未完成 run（turn/tool 边界）；无/不可恢复则安全降级（开关关闭 `interrupted`+reason；开启 `unanswered`+reason），工具 at-least-once |
| `handoff` | 显式 `VELA_HANDOFF_DEMO=1` 时 `"live+history"`；默认缺失 | 演示拓扑 `vela → research → reviewer`；SDK handoff call/output → `kind:"handoff"` 记录 + handoff `parentCallId` 链 + 目标 `agent`；普通工具 `parentCallId:null`；live progress 与 `/tools` 均暴露；TCK 组 7 在开关开启态覆盖 |
| `agentIdentity` | 显式 `VELA_HANDOFF_DEMO=1` 时 `"live+history"`；默认缺失 | 工具记录、handoff 记录与 progress `tools[]` 均带 `agent`（`id`/`name`/`handoffFrom`/≤512 字 `instructionsSummary`）；重启后保留；TCK 组 7 在开关开启态覆盖 |
| `runUsage` | `"final"` | 终态 `GET /submissions/:id` 返回本 submission 按 model 聚合的 `usage[]`；未知可选字段省略 |
| `artifacts` | `true`（D3b） | 始终注册 `publish_artifact`；文件复制到 runtime 私有目录并计算 size/sha256；`GET` 只返回本 submission 显式发布的引用，§7.2.3 返回原始字节与 Digest/Repr-Digest。`/input`/`call_agent` 子结果引用不聚合，模型自由文本不解析 |
| `configRevision` | `"echo"` | `POST /submissions` 的 `config` 引用持久化并在 `GET /submissions/:id` 回显，不校验 digest |
| `approvals` | 开启时 `"live+decisions"`；关闭时缺失 | 仅当显式开启 `VELA_DURABLE_PENDING=1|true|yes|on`（或 `durablePending: true`）；默认关闭时省略 |
| `subagentCalls` | 开启时 `true`；关闭时缺失 | 同上；`call_agent` 工具仅开启时注册 |
| `eventWaits` | 开启时 `true`；关闭时缺失 | 同上；`wait_for_event` 工具仅开启时注册 |

**仅显式开启时声明（TCK 组 3–5 通过）**：`approvals:"live+decisions"` / `subagentCalls:true` /
`eventWaits:true`；默认关闭或显式关闭 `VELA_DURABLE_PENDING` 时省略。**仅显式开启
`VELA_HANDOFF_DEMO=1` 时声明（TCK 组 7 在该模式下通过）**：`handoff:"live+history"`、
`agentIdentity:"live+history"`；默认单 agent 时省略。`features.artifacts:true` 由 D3b 的发布、GET 与
content 路径实测支撑。**总是缺失**（不声明）：
`inputInjection`（SDK 0.24.0 无原生命中排队语义，`RunState.addInput` 仅适用于恢复态；未实现即
不声明，TCK 组 6 验证其诚实降级与 `400`/`501` 拒绝）、hosted tool 内部细节、嵌套调用、
mid-model-call 的确定性 checkpoint、exactly-once 副作用。

**控制面/Console 降级**：凭 `features` 隐藏/禁用 cancel 与 approval UI；按 `features.handoff` /
`agentIdentity` 渲染 agent/handoff 列与调用图；`thinking` 为空照常渲染；不把 progress 当权威
（终态 `answer`/`failure` 才是）。

---

## 7. 协议 v2 候选

| 候选 | 动机 | 兼容策略 |
| --- | --- | --- |
| `POST /submissions/:id/cancel`（或 `PUT state=cancel`） | SDK `AbortSignal` 原生可取消；v1 只有 suspend/resume | additive 端点；`features.cancel` 门控；**已实现**（v2 §3，`cancel:"cooperative"`） |
| approval/human-in-the-loop 载荷 | `interruptions` + `state.approve/reject({message})`；v1 suspend/resume 无载荷 | 扩展 `resume`/新增 `POST /submissions/:id/input`（统一注入用户输入/审批决策）；additive |
| 一等 handoff 记录 | `RunHandoffCall/Output` 有 source/target agent；现协议只能塞 `details` | `ToolCallRecord.kind` 增加 `"handoff"` 枚举值，或新增 `agent` 字段；additive；**已实现**（v2 §5，`handoff:"live+history"`，TCK 组 7） |
| `agent` 身份字段 | 多 agent 图中的 produced-by 信息 | `ToolCallRecord` / progress `tools[]` 增 `agent`；additive；**已实现**（v2 §5，`agentIdentity:"live+history"`） |
| 多模态输入 | `input_image`/`input_file`；v1 输入只有 `prompt` | `submit` body 增 `content: ContentItem[]`（向后兼容字符串 prompt） |
| `usage` 规范化 | SDK usage 字段命名与 cost 缺失 | 明确定义 `usage` 子字段与「未知即省略」；additive；**已实现**（v2 §7.1，`usage[]` final） |
| payload digest 幂等 | SDK 无 requestId 幂等；pi adapter 也缺 | `submit` 增 `requestId` 冲突语义（同 id 不同 payload → `409`）；additive |
| `structuredOutput` 语义收紧 | SDK `outputType` 已有一等结构化输出 | 已是 v1 字段，补类型/校验说明；additive |
| `diagnostics` 脱敏约定 | SDK 会脱敏 rejected terminal output / guardrail metadata | 明确 `diagnostics` 可裁剪、可含 `redacted:true`；additive |

兼容策略：`protocolVersion` 仅在**破坏性变更**时递增；以上全部为 additive，
消费方必须忽略未知字段/枚举值；`features` 是能力协商主入口，缺失即降级。

---

## 8. 分阶段计划

| 阶段 | 内容 | 验收点 | spike 状态 |
| --- | --- | --- | --- |
| **0 spike** | 最小 `Runner.run` → `POST /submissions`；`Runner.run(...,{stream:true})` → progress SSE；`/capabilities` 诚实声明。 | 用确定性/可注入模型跑通 submit→running→terminal→`answer`；无真实凭证也能本地测试；capabilities 与实际一致。 | **已完成**（mock Chat Completions） |
| **1 工具历史** | 自定义 `TracingProcessor` + `RunItem` 映射 → adapter 持久层 → `GET /submissions/:id/tools`（分页 `cursor`）。 | 进程重启/刷新后历史可查；`callId/name/status/output/durationMs` 正确；nested/handoff `parentCallId` 语义有测试。 | **已完成（模型工具 + handoff）**；未用 TraceProcessor，改用工具 sink；handoff `parentCallId`/`agent` 已实现并有测试；nested 未实现 |
| **2 session/恢复** | adapter 自管历史 + `RunState` checkpoint；`/prepare-sleep`（无 in-flight 才成功）、`wake` resume + 安全降级、幂等去重表、存储抽象。 | 中断后恢复同一 run；崩溃后同 `requestId` 幂等重放；无重复外部副作用（replay guard）；`409` 守卫。 | **已完成（file 后端）**：历史自管、checkpoint 恢复、降级、幂等、replay guard、存储抽象（§0.9）；**外部 PG 未做** |
| **3 handoff/guardrails/approvals** | handoff 映射 + guardrail `diagnostics`；接入协议 v2（approval 载荷 / cancel）后打通审批。 | 多 agent 图 parentCallId 正确；tripwire 呈现为 error/diagnostics；审批决策可经中立协议往返。 | 部分：cancel 已接入（v2 §3 / #57）；approval/subagent/event 已实现，显式开启 `VELA_DURABLE_PENDING=1` 时通过 TCK 组 3–5（默认关闭）；**handoff/agentIdentity 在显式 `VELA_HANDOFF_DEMO=1` 下实现并通过 TCK 组 7**；guardrails 未开始 |
| **4 生产化** | provider 兼容（Responses vs Chat Completions）、egress/Secret、tracing 内部化、并发/容量、指标/审计、control-plane 集成。 | egress 精确 SNI + Secret 注入；tracing 不出 OpenAI；并发/hosted tool 边界有文档；控制面 `GET /v1/requests/:id/tools` 端到端。 | 部分：tracing 已禁用；外部 PG/control-plane 未做 |

**下一阶段建议**：
1. 框架 agent 接线 `VELA_HARNESS_ADAPTER=openai-agents`，复用共享 server（本 spike 的 `server.ts` 只在 spike 期自包含）。
2. 接一个真实 Responses/AgentGateway 端点，验证 §0.6「待验证」项，并用它替换 mock 做 e2e。
3. 阶段 2 持久层迁到外部 PG：实现 `storage.ts` 的 `WorkspaceStore`/`SessionStore`（`openai_*` 表族，与 pi adapter 同 schema 不同表），注入 `OpenAIAdapterOptions.storage`；把「崩溃后同 `requestId` 重放」做成真契约。
4. 待协议 v2 定义后再做 approval 载荷与 `/input`（cancel 已接入；SDK `interruptions` 已就绪）。

---

## 9. 风险与未决问题

**风险**

- **版本/API 稳定性**：`@openai/agents@0.24.0` 迭代快，`RunState`/`RunItem`/
  streaming 形状可能变动；已 pin 精确版本并把映射集中在 adapter 一层，后续加契约测试。
- **hosted vs local runner 与数据驻留**：已按决策 C① **只用地本地 Session，禁 hosted 会话**；
  `conversationId`/`previousResponseId` 未使用。
- **模型/提供商差异**：Responses 才是完整能力面；Chat Completions 为显式降级项。
  reasoning 文本只在部分模型有（`thinking` 不伪造）。
- **tracing 数据隐私**：已全局 `setTraceProcessors([])` + `setTracingDisabled(true)`，
  外加 RunConfig 双保险，不外发。
- **依赖/供应链**：新增 `@openai/agents@0.24.0`（含 `openai@^7`、`@openai/agents-core/openai/realtime`）
  与 peer `zod@4.1.12`；共新增 ~165 packages。需关注体积/License/CVE/离线构建。
- **AsyncLocalStorage/网络不被快照**：`prepare-sleep` 严格（有 in-flight run 即 409）；
  异常冻结不承诺。
- **副作用 at-least-once**：崩溃重放可能重复调用外部工具；replay guard 只在 checkpoint 已含 tool call 时避免重跑，工具 body 本身可能已产生副作用；只能靠业务幂等键。
- **resume 是 best-effort**：仅在 turn/tool 边界有 checkpoint 时可恢复，且依赖 `@openai/agents` 的 `RunState` schema；SDK 升级可能改变可恢复性，不可恢复时按设计安全降级（开关关闭 `interrupted`、开启 `unanswered`，不静默重跑）。

**未决问题（spike 复核结果）**

1. `RunState` completed 序列化：**已复核** —— 可序列化但**不可 resume**；工具历史确实必须依赖 adapter 自有存储。
2. `RunToolCallOutputItem` 对 hosted/MCP 输出的字段：**未复核**（本 spike 未实现 hosted，待验证）。
3. abort 后 `stream.state` 恢复：**部分复核** —— abort 后 `cancelled=true` 且 `state.toString()` 可用；审批态 resume 未测。
4. `outputSchema`/`structuredOutput` 对齐：**未用**（自身工具通过字符串返回模型可见输出，结构化结果进 `details`/`structuredOutput`）。
5. capabilities 字段名：**已定** —— 使用冻结的 v1 `CapabilitiesFeatures`（§0.5）。
6. control-plane 如何选择 Actor 模板：**未定**（需框架 agent/控制面拍板）。

**需要主 agent / 用户拍板**

- A. 接入形态：**runtime 进程内新 adapter（推荐）** vs 独立 runtime 服务。
- B. 是否接受「切换 adapter = 新 Actor/新 harness、历史不迁移」。
- C. 是否默认禁用 hosted OpenAI session 与 tracing 导出（数据驻留优先）。
- D. 协议 v2 是否由本次采纳「cancel + approval 载荷 + 一等 handoff」，还是
  先用 `features` 降级、推迟到 runtime agent 统一排期。
- E. 持久层方案：阶段 1 durable dir → 阶段 2 外部 PG 的迁移时点与表族归属。

