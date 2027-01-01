# Runtime 工具策略与 `tool.call` Policy Hook

设计已定稿。维护者确认 D1–D13 全部采用方案 A，备选及取舍保留供实现卡追溯。
[#185 S2][185] 定义 revision 工具策略的执行边界，[#187][187] 在获准工具执行前增加
可选的控制面 webhook。[维护者确认][decision]

## 已有契约

- [VELA-59 / #228][228]（S1，已合并）规定三份已知列表校验名称语法、每表最多 64 项、
  每项最多 128 字节，拒绝表内重复项。通配只出现在 `allow`/`deny`。未知字段保留并回读，
  runtime 忽略。相同条目写在两个表会被拒绝；允许一个 MCP 通配而拒绝其中的精确名时，拒绝优先。
- [Pi P5 #237][237]、[OpenAI P6 #235][235] 和 [LangGraph P7 #238][238] 均已合并。
  内部 verify 路径按 digest 读取精确字节并随 submission 持久化。P5–P7 保留 `echo` 能力声明，
  [#176 P8][176] 负责 verify 实测和声明。
  [Actor Delivery §3.7](actor-delivery.md#37-7-185186188-在该通道中的适用性) 规定
  admission 冻结 revision 策略、`VELA_APPROVAL_TOOLS` 以并集收紧、`toolPolicy` 实测后声明。
- 现有 Policy Hook 只订阅 `request.input`。webhook 只能收紧，超时 fail-closed。
  见[迁移 019](../control-plane/migrations/019_policy_hooks.sql)、
  [API 契约的输入接口](api-contract.md#new-request-input-post-v1requestsidinput)、
  [管理接口](api-contract.md#new-policy-hooks-admin-only)和
  [Policy Hooks](policy-hooks.md#2-webhook-协议)。
- [v2 §4.1–4.3](runtime-protocol-v2.md#41-通用-pending-模型) 定义人工 `tool_approval`、
  durable pending、`/input` 和审批能力缺失时的拒绝。runtime 只发布意图、消费 `/input`，
  控制面负责所有出站 webhook 调用。
  [VELA-56/57 的调用身份与恢复契约](runtime-recovery-semantics.md)用于审批前后关联同一工具调用。

## 执行与配置边界

### D1 · 各 adapter 的基线

有效集合由 runtime 计算。`effective = baseline ∩ allow − deny`。`baseline` 来自当前
adapter 实际启用、可由本地闸门控制的工具注册，保留 workspace、沙箱、egress、schema、
capability 等既有约束。策略条目只匹配基线。`call_agent`、`wait_for_event` 等模型可调用工具
也经过 allow/deny；其原有协议挂起类型由各自工具决定。把这类工具列入审批集或 hook 时，
先满足调用前闸门，再登记其原有意图。后续实现需要验证两个阶段能独立恢复、共享调用身份；
任何做不到这点的路径在命中闸门时直接拒绝执行。

| Adapter | 已采纳的基线 |
| --- | --- |
| Pi durable | `createProductionRegistry` 的固定工具集（coding tools、`tool_search`、`codemode`、`publish_artifact`、已启用的中立工具），加 `loadMcpTools` 在该部署成功解析的注册。测试 `deterministic` provider 使用自己的 `echo` fixture 基线。 |
| OpenAI Agents | 当前 Agent 实际组装的 Vela function tools 和用户/SDK 增加的可拦截 function tools、client-side MCP。逐 Agent 计算，涵盖交接后的 Agent 和可拦截的嵌套调用。 |
| LangGraph / Python SDK | 当前 graph 为 Agent 提供的定义与 dispatch registry 的交集。参考 adapter 来自 `build_tool_definitions` 与 `tools_node` 的实现；自定义 graph 由用户或 SDK 注册工具与 dispatch。 |

- **A（已采纳）**：用上述 adapter 原生注册与执行边界。无法在执行前拦截的 hosted 工具、
  provider-side MCP 或透传路径在启用策略的拓扑中禁用，直到有可测的前置闸门。保留自定义
  工具的价值，代价是每个注册入口都须证明覆盖。工具调用策略按工具身份生效；允许的通用执行工具
  自身的副作用仍由其沙箱及原有约束控制。
- **B**：首版仅支持经过 TCK 的固定 Vela 工具，在启用策略的拓扑中禁用其余工具。缩小验收面，
  OpenAI/LangGraph 自定义工具暂不能参与。

### D2 · MCP 名称与现有别名

- **A（已采纳）**：以注册时的 `(server, normalizedToolSegment)` 生成 `mcp:<server>/<tool>`。
  同时保留 provider 名（Pi 为 `mcp_<server>_<tool>`），原始 MCP 名仅用于 bridge 的 `tools/call`。
  `mcp:memory/*` 匹配 `server` 恰为 `memory` 的记录；`deny: ["mcp:memory/delete"]`
  再排除该条。`allow`/`deny` 及 revision 审批表的精确条目同时匹配 canonical 名和已登记
  provider 别名。任何名字命中 deny 都拒绝；审批命中任一名字都收紧。环境变量继续匹配既有
  provider 名。映射从注册元数据获得，不反解下划线；同一作用域发生身份或别名碰撞时拒绝配置。
  这可保留已有精确选择器，代价是须维护无歧义的别名索引。
- **B**：revision 策略中的 MCP 选择器只识别 canonical 名；环境变量仍识别旧 provider 名。
  规则面更小，既有合法的 provider 名精确条目需迁移。两种方案对非 MCP 名均按注册名称精确
  比较，通配只能匹配 S1 允许的完整 MCP server 前缀。

现有 Pi 的工具名与碰撞处理见 [`runtime/src/mcp.ts`](../runtime/src/mcp.ts) 的
`loadMcpTools`、`mcpToolName`、`createMcpToolRegistration`。

### D3 · 空 `allow`

- **A（已采纳）**：缺省 `allow` 意为整个基线可参与后续 deny；`allow: []` 意为零工具。
  缺省 `deny`、`deny: []` 都不排除工具。可以显式禁用所有工具，发布端须保留缺省与空数组的差异。
- **B**：缺省与空 `allow` 都表示整个基线。可兼容总是序列化空数组的客户端，但显式空名单
  会开放工具，且无法用空名单表达全部禁用。

### D4 · 旧 revision 中的无效规则

旧 revision 可包含在 S1 前写入的、当前会拒绝的已知字段（如 `allow:null`）。

- **A（已采纳）**：在已启用执行的 verify 路径识别无效已知字段，禁用该 submission 的工具，
  记录有界的无效策略原因。保存与回显沿用 digest 契约。
- **B**：在控制面启用策略前扫描并阻止引用无效规则的 binding，待发布修正 revision 后启用。
  部署诊断更早，仍需要 runtime 对误投递做拒绝。

两个方案都保留未知字段的 S1 语义。

### 模型清单与执行入口

在每次模型请求前用该 submission 的快照投影清单。动态加载、嵌套调用和历史中重新发布的
定义也要走相同策略。进入实现前检查实际目标和调用身份；拒绝发生在执行、审批登记与 hook
之前。审批允许列表内的工具继续出现在清单，缺少 `features.approvals` 时直接以
`approval_required` 结果拒绝，保持 v2 §4.2 fail-closed。审批集为
`approvalConfig.tools ∪ VELA_APPROVAL_TOOLS`，#187 hook 另设独立闸门。
`VELA_APPROVAL_TOOLS` 是迁移期兼容入口，后续废弃需单独安排。

| Adapter | 清单过滤点 | 执行与强行调用 |
| --- | --- | --- |
| Pi durable | `runtime/src/runtime.ts` 的 `dependencyBundle` 继续构造共享基线。在 `submissionConfigExtension` 的 run 配置解析边界取得 submission 策略，按 run 投影 Pi `AgentState.tools`/`modelTools`，在 generation `beforeRequest` 检查发往模型的工具定义。`tool_search` 的 `agent.deferred`、`codemode` 的 `agent.callable` 及 `addTools` 的追加路径应用同一集合。 | `withPiToolContext` 包裹的工具 dispatch 与 `runtime/src/pending.ts` 的 `beforeTool` 闸门使用同一 run pin。Pi 1.8.0 对 unoffered call 在 `ToolTask.call` 中先产生 `tool_unavailable`，会跳过 `beforeTool`。在 policy `afterTool` hook 中仅对确认被策略排除的基线工具，将该结果映射为 `tool_denied`，由现有 transcript/audit 收尾。 |
| OpenAI Agents | `buildToolsForAgent` 在 `buildAgent` 将工具交给 `new Agent({tools})` 前过滤。该路径覆盖每个 `spec`。动态 MCP、deferred/search 和嵌套 Agent 在进入 `Agent.getAllTools`/provider 清单前同样过滤。 | 在各工具 `invoke`/`needsApproval` 边界检查策略，再进入实现。受策略约束的 `Runner` 用 SDK 0.24.0 `toolNotFoundBehavior:"return_error_to_model"` 和 `toolErrorFormatter`，对已知被过滤的 name/namespace 产出 `tool_denied`。在 adapter 的 output-item settle 分支用原 call ID 持久化合成结果。保留未知工具的区别，按各自 provider 入口验证。 |
| LangGraph | `build_agent_graph` 在 `llm.bind_tools(build_tool_definitions(...))` 之前筛掉定义；每次 graph 重建从同一 run 快照取得策略。 | `tools_node` 的 `_classify_tool_call` 在构造 `interrupt()` descriptors 和 `execute_and_record` 之前拒绝；恢复后的最终 dispatch 再检查。用带原 `tool_call_id` 的 `ToolMessage` 交回错误，并走 `_record_tool_result`。自定义 SDK graph 在 bind、dispatch、resume 应用相同契约。 |

接线依据见 [Pi run config](../runtime/src/adapters/pi-durable/submission-config.ts)、
[Pi registry](../runtime/src/tools.ts)、[Pi tool context](../runtime/src/adapters/pi-durable/tool-context.ts)、
[OpenAI adapter](../runtime/src/adapters/openai-agents/adapter.ts)、
[LangGraph graph](../sdk/python/vela_langgraph_adapter/graph.py)及
[`runtime/package-lock.json`](../runtime/package-lock.json) 中的 SDK 锁定版本。

### 拒绝结果与审计

被策略排除的基线工具、或被 `tool.call` 拒绝的调用，按原 call ID 返回错误 tool result。
Pi 置 `isError:true` 并用文本 `ContentItem`，OpenAI 返回 function tool output 文本，
LangGraph 用 `ToolMessage.content`。三者的文本都可解析为下列 JSON，模型可继续推理。
用固定消息或脱敏后的有界原因；保持原有 unknown/unavailable 路径可区分。

```json
{"error":{"code":"tool_denied","message":"Tool call denied by policy."}}
```

每条拒绝记录包含已确认的工具身份、submission/调用关联、revision 引用（可用时）和固定原因码。
控制面从自己的 binding 记录补齐租户、Agent、请求归属。原始参数、输出、提示、路径、凭据和
webhook 正文均不得进入安全审计。工具历史中的拒绝记录用空参数对象和受控错误。控制面自身的
hook 决策沿用 `request.policy`、`policy.decision.resolve` 和投递审计。

**D5 · 拒绝审计的读取通道**

- **A（已采纳）**：使用现有 live progress 与持久工具历史的 `status:"error"`、`isError:true`
  和受控 `diagnostics[].code:"tool_denied"`；控制面从已认证 Actor `/tools` 分页读取或复用
  现有 suspend/harvest 快照，按 `(binding, submissionId, callId, code)` 去重。无须新 wire
  字段或新增从 runtime 出站的流量。progress 仅用于实时提示，工具历史存在保留上限和持久化
  缺口；安全账本若要求可确认的完整性，需要独立、可重放的来源。
- **B**：在既有工具记录上增可选 `policyDecision:{code,source}`，由控制面随历史读回。
  减少解析诊断的耦合，但需扩展所有 adapter/代理投影，仍受历史保留上限约束。
- **C**：将安全拒绝元数据纳入 [#189 的 audit journal 提案](audit-events.md#runtime-工具审计采集)，
  扩展覆盖到三个 adapter 的受策略工具与 MCP。可按游标确认、报告缺口，依赖 journal 的实现，
  且须定义新增覆盖与留存。

## Proposal · v2 增量与 #187

本节记录已采纳的增量设计，供后续协议变更和实现评审引用。
`features.toolPolicy` 声明 revision 工具策略执行能力，`features.toolCallPolicy` 声明 hook
闸门能力。`POST /submissions` 的 `toolCallPolicy` 字段携带当前 submission 的闸门指令。
工具结果用 `tool_denied` 表示策略拒绝，用 `approval_required` 表示所需审批能力不可用。

### D6 · `features.toolPolicy` 与未协商时的行为

echo、缺省 `config` 及没有已验证快照的旧 submission 保留原有工具行为，包含当前环境变量审批。
不得回读新 active revision 补齐旧 run。在新 admission 的 verify 路径，从已验证字节解析策略，
固定该次生效的环境审批并集，并随 submission 保存；恢复复用快照。请求重复命中既有 submission
时先回放原收据。回滚沿用 revision 发布/切换流程，后续新 submission 用回滚 revision 的策略，
已准入的 run 用原策略。`/input` 产生的独立 submission 按 v2 §7.3.3 继承，包括引用缺省；
targeted input 和 run 内 steer 继续使用原 run 的 pin。Pi 跨队列边界合并输入时按
`runConfig` 的独立 submission 所有权绑定同一个策略、清单和工具闸门。

- **A（已采纳）**：在 `/capabilities.features` 增可选 boolean `toolPolicy`。P8 之后，声明
  `configRevision:"verify"` 且实际通过清单、强行调用、审批/缺能力拒绝、恢复与回滚测试的
  adapter/运行模式才返回 `true`。其余省略或 `false`。`approvals` 单独协商。
- **B**：增可选枚举 `toolPolicy:"filter+enforce"`，明确组合保证，也为将来增加模式留词表。
  增加消费者分支，对首版的完整性没有额外信息。

### D7 · 控制面如何通知 runtime 挂起

控制面在首次准入固定匹配条件与 hook 路由，runtime 只看已固定的条件。已拒绝工具不进入
hook。没有 `tool.call` 订阅时，三个候选均复用既有 dispatch 和工具路径，不增加每工具的
网络调用、pending、wait 写入、睡眠或唤醒；按 tenant/agent 的已有事件配置给出准入快路径。

| 方案 | 增量及取舍 |
| --- | --- |
| A（已采纳）· 准入快照 | 在 `POST /submissions` 增加可选顶层字段 `toolCallPolicy`，例如 `{"selectors":["mcp:memory/*","write"]}`。它是控制面从 admin hook 计算出的调用前闸门指令，经现有受鉴权的运行时准入传递。控制面将 selectors 与 hook 路由/版本和 request pin 一起持久化；runtime 将 selectors 与 submission 一起持久化并于重试时复用。无需修改、合并或重哈希 `config.json`，也无需传输 revision 内容、hook URL、secret 或 admin 配置对象。覆盖普通调用，代价是新 wire/能力和两端持久化。 |
| B · 只处理既有审批 | 使用 `tool_approval`，控制面从已观测的人工审批中按 `toolFilter` 选择（可限定为 `approvalConfig.tools` 的子集）。没有新的 submission 字段或挂载。`allow` 只能解除额外的 hook 限制，人工审批仍须完成。覆盖范围限于原来就需要人工审批的调用。 |
| C · 独立物化层 | 挂载独立的、按 digest 寻址的 hook selector 快照。准入只传专用引用，runtime 校验并固定所读字节；revision 的 `config.digest` 独立。覆盖普通调用，避免 selector 数据随协议传递，但 hook 更新需要层的分发、挂载门控、保留和回收，可能触发 binding 切换。 |

方案 A 增加独立的 `features.toolCallPolicy:true`，待端到端实测，
且 runtime 同时声明 verify、`toolPolicy` 与 `approvals` 后才可使用。在 echo、无 revision
或能力不齐的 binding 上，现有无策略提交仍可按已声明能力运行；有生效 `tool.call` 订阅的
新请求应挡在控制面派发之前，等待兼容 binding 或按有界失败结算，不能静默派发为无 hook
的调用。无订阅时省略字段。首次准入校验指令，查重命中优先，内部重试与 wake 复用 pin；
由 `/input` 创建的子 submission 采用与 revision 相同的继承规则，控制面按收据跟踪路由。
按 D12 A，指令选择非空 `selectors` 或显式 `{"matchAll":true}` 之一。空过滤器不产生
指令或等待；遇到无法识别的指令形状，已声明 hook 能力的 runtime 拒绝首次准入。
识别 `toolCallPolicy` 但未声明 `features.toolCallPolicy` 的 runtime 在查重后对任何携带该字段的
首次准入返回 `400`，无论字段值是否合法。

**D8 · pending 类型**

- **A（已采纳）**：新增 `pendingInputs[].kind:"approval"` 作为 #187 的
  hook-only 请求，使用 v2 §4.1 的可扩展词表和稳定 `id/callId/name`。由控制面处理，
  租户 `/input`、Console 人工审批和 `request.waiting` 的人工通知不将其作为人工授权入口。
  原 `tool_approval` 保留人工语义。增量消费者需实现该 kind 的读、投递、超时及恢复。
- **B（适用于 D7 B）**：仅处理冻结的 `tool_approval`。控制面持久化 hook 阶段并在它通过前
  拦住人工 approve，hook 拒绝可以解决 wait，hook 同意只开放原人工流程。省一个 runtime
  kind，覆盖面按 D7 B 收窄。hook 拒绝可用内部 `kind:"error"` 投递 `tool_denied`，保留
  人工 reject 的语义。

冻结的 v2 §4.1 中没有 `approval`，原 `tool_approval` 的指定解决者是人。若直接让 webhook
放行 `tool_approval` 并代替人工审批，会与冻结语义相冲突。D8 A 把 #187 的 `approval`
明确登记为新 kind，使用同一暂停原语。旧消费者会将未知 kind 按 `custom` 处理，对应
`/input kind:"custom"`，因此控制面和 runtime 必须通过双向能力门控后才能启用 `approval`。

### 决策、超时与重放

控制面从权威 `GET /submissions/:id` 发现 durable pending，以
`(request UUID, binding, submissionId, pendingId)` 建唯一 wait。用持久 claim 领取评估，
以稳定 action ID 签名调用 webhook。崩溃导致发送结果不明时可能以同一 action ID 重发；
控制面只接受一条终局决策，接收端可按 action ID 去重外发事件。

| Hook 结果 | 控制面动作 |
| --- | --- |
| `allow` | 保存 hook allow，向 runtime 的 hook pending 投递 `/input` `kind:"approve", payload:{}`。有人工审批要求时，它只解除 hook 闸门，然后进入或继续人工审批。 |
| `deny` | 保存拒绝，向相同 pending 投递 `kind:"reject", payload:{"reason":"<受控原因>"}`。hook 路径将其转换为 `tool_denied` 工具结果。 |
| `pending` | 创建与调用 wait 关联的 `policy_decision`，保持工具挂起，复用已签名的回调与租户作用域。只有最终 allow/deny 决议才按上面投递；未决时不投递 `/input`。 |
| 超时或不可用 | 出站超时、网络、无效响应和未决回调过期均作拒绝，固定低基数原因（如 `policy_timeout`）。主动拒绝在截止前可投递时沿用 reject；§4.2 通用 wait 到期仍用内部 `kind:"error", code:"expired"`，hook pending 将它转换为拒绝结果。取消、终态或 target 消失时按既有 void/收敛规则处理。 |

`tool.call` webhook 只接受 `allow`、`deny` 或 `pending`，已签名的回调只能给出终局的 `allow` 或 `deny`。
`require_approval` 在 webhook 响应和回调中均视为无效响应，按 `deny` 结算，固定原因 `policy_invalid_response`。
由 hook 单独发起人工审批的映射另行提案。

以同一个持久决策生成稳定 `/input` key（如 `tc:<wait-uuid>:<stage>`）及固定规范化 payload。
写决策与投递队列同事务。回调、超时与人工流程按 wait 状态条件更新；过期后到达的 allow
不能覆盖拒绝。网络丢失后重发原 key、target 和 payload。v2 §4.2 返回原 `202` 收据，
相同 key 改 payload 或已解决 target 换 key 返回 `409`。新阶段使用自己的 pending ID，
同一个逻辑调用保留原 call ID/callIdentity。执行前先检查已 settle 结果，再走 adapter 的
durable 执行记录或恢复闸门；已结算只重放结果。运行中崩溃、外部副作用结果不明时沿用
[工具恢复契约](runtime-recovery-semantics.md)，避免自动重跑。

**D9 · 与人工审批的顺序**

- **A（已采纳）**：hook 先评估，allow 后才开放人工审批；两者均需通过。拒绝时没有人工任务，
  但两个等待串行增加延迟；控制面 `request.input` hook 仍对人工输入按现行规则执行。
- **B**：并行收集，仅在两者通过后提交执行许可；否决立即结算并撤掉另一 wait。
  降低等待时间，须持久化 join，处理早到批准、取消、过期和重复投递。

顺序方案以 hook 阶段的稳定 ID 结算一次，再登记原调用独立的 `tool_approval` ID。
hook allow 至登记人工等待之间的 crash 由已持久的 hook 决策恢复，不进入工具执行。

**D10 · 人工改参后如何保护已评估输入**

- **A（已采纳）**：该次调用经 `tool.call` 评估时，人工 `approve` 只接受 `{}`，改参 `400`
  并保留该等待。v2 已允许 adapter 拒绝改参，其他调用仍用原能力。避免已审参数与执行参数脱节。
- **B**：把改参视为新的评估代次。持久化新参数并先验证，再对新摘要重跑 hook，之前的 allow
  不能覆盖新参数。保留改参能力，增加代次 fencing、幂等键和过期处理。

### 参数摘要、webhook 与管理 API

安全投影复用 [审计证据字段规则](audit-events.md#持久化证据)、
[`control-plane/internal/audit/audit.go`](../control-plane/internal/audit/audit.go)
的有界单行规则，加上 [`control-plane/internal/policy/delta.go`](../control-plane/internal/policy/delta.go)
的 `PermissionDelta` 白名单和 `sanitizeBounded`。`runtime/src/tool-audit.ts` 的
`boundToolCallRecord` 是历史大小限制，截断后的工具历史可能仍含原文，不能作为 outbound 摘要。
控制面在构建 outbound payload 时从已认证的 pending 中重新生成安全摘要，忽略不可信的
显示摘要。先做白名单投影、移除控制字符并脱敏，再按 UTF-8 安全边界截断。v2 的 pending
参数 8 KiB 限制继续独立适用，超限按 `arguments_too_large` 返给模型。

**D11 · 摘要粒度**

- **A（已采纳）**：只发送 schema 已知的字段名、类型或存在性，任意值用固定 `[REDACTED]`。
  不见于白名单的键不抄送，未知或动态 schema 只给参数个数。摘要上限为 512 UTF-8 字节，
  截断置 `truncated:true`。默认压低泄露面，第三方只能基于工具名和粗粒度参数形状做判断。
- **B**：另允许逐工具、逐字段的预审非敏感有限枚举；自由文本、命令、路径、URL、可识别的
  token/秘密仍隐藏，不能安全识别时用固定脱敏值。提高判别精度，需维护和测试 schema 白名单。

示例采用已采纳的 D7/D8/D11。`permissionDelta` 由控制面推导，可表达允许这一次调用
继续越过 hook 闸门的变化。webhook 响应无权改参数或放宽别的限制。
`submissionId` 和 `target` 用于关联调用与等待，签名回调按 `id` 定位动作。

```json
{
  "event": "tool.call",
  "id": "ea95fc6a-8a43-4216-8529-ac8479beb91b",
  "tenantId": "acme",
  "agentId": "248855b8-2941-4051-8aed-2b4841853d73",
  "requestId": "092b04ac-2c64-4135-ba6d-2b1a7233ee45",
  "submissionId": 139,
  "hookId": "40972f8b-89f0-48d1-99dd-375e436371ef",
  "target": "policy_call_1",
  "callId": "call_1",
  "tool": {"name":"write","argumentSummary":"path=[REDACTED], content=[REDACTED]","truncated":false},
  "permissionDelta": {"kind":"approve","target":"policy_call_1","overrides":false,"manualApprovalRequired":true}
}
```

复用现有 HTTPS 客户端、HMAC 签名、安全出口、`timeoutMs` 和回调验证；事件头为
`X-Vela-Event: tool.call`。hook 正文从不进入审计。拒绝原因去控制字符、识别凭据并限长；
有残留风险时使用固定原因，避免将 webhook 回显引入模型与日志。

**D12 · `toolFilter` 与优先级**

- **A（已采纳）**：省略 `toolFilter` 匹配所有有效工具；`[]` 不匹配。采用 S1 allow/deny
  的语法、长度、数量与重复项约束，名称解析沿用 D2。准入先按现有 most-specific 规则选择
  启用且订阅该事件的唯一 hook，随后过滤。agent hook 匹配不到时不回退到 tenant hook。
  接近现有单 hook 语义，tenant default 无法覆盖 agent hook 的空白。
- **B**：按工具匹配后再选择最具体的 hook；agent hook 未匹配的工具回到 tenant default。
  tenant 可覆盖更多工具，但一次 submission 可能使用两个不同路由，准入和 runtime 都要固定
  有序条件，仍保证每次调用最多一个 hook。

**D13 · 管理变更的在途处理**

- **A（已采纳）**：准入固定 hook ID、generation、selectors；若该版本在发起评估前已更改、
  禁用或删除，按 `policy_unavailable` 拒绝匹配调用。回调须验证相同 generation 和签名，
  不能用更新后的路由或密钥兑现旧的 allow，未能认证按截止时间结算。已经提交的最终决定
  使用现有收据重放。新增的 hook 只适用于之后准入的 submission。旧调用可预测地 fail-closed，
  无须保留旧密钥，代价是管理变更可能拒绝在途调用。
- **B**：固定不可变 hook 版本至引用结束，保留加密的签名凭据与回调授权。减少在途拒绝，
  增加留存、轮换和撤销复杂度，新旧目标可能并存。

管理面增量提案在 `POST`/`PATCH` 和读取 `PolicyHook` 上新增可选 `toolFilter`，
`events` 的非空枚举范围增为 `request.input | tool.call`，原缺省仍为 `["request.input"]`。
按 D12 A，新增 `toolFilter` 时要求订阅 `tool.call`，PATCH 省略保留、显式 `null` 清除
（恢复缺省），去掉订阅后不带该过滤器；读取区分 `null` 缺省与 `[]`。现有 `request.input`
事件解析保持原契约。用独立的新 migration 给 `vela.policy_hooks` 增加 nullable `tool_filter`
（例如 `text[]`）、所选版本控制所需的元数据与长度约束。既有行无需回填订阅，迁移 019
保留；同步扩展 domain 校验、SQLC query、OpenAPI、admin 响应与测试。

## 后续实现 PR 和 #176 P8 依赖

以下每个 PR 控制在 **≤500 变更行**（含相关测试）；同一行中列出的多张卡分别遵守该上限。
按已采纳决策分批实施。冻结 wire 的后续规范增量另走评审。

| PR | 模块与验收 | 顺序与 P8 |
| --- | --- | --- |
| 控制面 hook · 管理与准入 | `control-plane/{internal/api,internal/domain,internal/store,queries,migrations}` 和 `internal/worker/dispatcher.go`、`internal/actor/client.go`。先独立交付 admin schema/migration，再交付准入 pin 和 capability gate；订阅启用须等投递路径就绪。 | 管理 schema 可先合，准入接线依赖选定的 D7/D12/D13；派发开启依赖 P8 verify 与适配器实测。 |
| 控制面 hook · wait 处理 | `internal/worker/{reconciler,policy,waits}.go`、`internal/store`、`internal/policy`、输入 API/callback 与 `integration`。按评估与投递/回调分开。覆盖 allow/deny/pending/超时及滤器未匹配、无订阅、回调与超时竞态、wake 和投递丢失。 | 依赖管理、准入和所选 pending 类型。可先用 mock 验证；生产开启在 P8 及 adapter 验证后。 |
| Runtime Pi | `runtime/src/{runtime,tools,mcp,pending,tool-audit}.ts`、`adapters/pi-durable`。先交付清单、拒绝、人工审批与回滚，再接 hook pending 和恢复。 | 基于 P5，可用内部 verify 测试，声明依赖 P8 和 Pi TCK。 |
| Runtime OpenAI | `runtime/src/adapters/openai-agents/{adapter,tools,pending,store}.ts` 及 envelope 共享类型。先落实各 Agent 的清单及强行调用错误，再接 hook pending、恢复和 replay。 | 依赖 P6；可提前写 adapter 测试，声明依赖 P8 和 OpenAI TCK。 |
| Python SDK | `sdk/python/vela_runtime_sdk/{protocol,envelope}.py`、`vela_langgraph_adapter/{adapter,graph,tools}.py`。SDK codec 与参考 LangGraph 实施可拆开；覆盖 `bind_tools`、强行调用、`interrupt` 重入和持久恢复。 | 依赖 P7；可用内部 verify 模式预验，声明依赖 P8 和 LangGraph TCK。 |
| TCK | `tck/lib/checks.mjs`、`tck/test` 和现有 model mock/fixture。先交付三 adapter 策略组，另交付 hook gate 组。验证缺省/空 allow、MCP 精确 deny 优先、模型清单和强行调用同 ID `tool_denied`、无 approvals fail-closed、pin/回滚、hook 与人工的两道闸门、跨重启收据重放和一次执行。控制面 webhook 路由本身由上面的集成测试覆盖。 | 复用 P8 verify fixtures。可用显式测试模式预验；端到端实测通过后按 adapter 声明，常规 TCK 对缺失能力诚实跳过。 |

[176]: https://github.com/ai-hermes/vela/issues/176
[185]: https://github.com/ai-hermes/vela/issues/185
[187]: https://github.com/ai-hermes/vela/issues/187
[228]: https://github.com/ai-hermes/vela/pull/228
[235]: https://github.com/ai-hermes/vela/pull/235
[237]: https://github.com/ai-hermes/vela/pull/237
[238]: https://github.com/ai-hermes/vela/pull/238
[decision]: https://github.com/ai-hermes/vela/pull/245#issuecomment-8257054006
