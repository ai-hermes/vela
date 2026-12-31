# 单次 run 的 token 与成本预算（#186 契约提案）

## 一、适用范围

本文记录已决定的 D1–D6，供后续实现和验收。[租户 API](api-contract.md#proposed-per-run-budget-gh-186) 与 [Runtime v2 §7.4](runtime-protocol-v2.md) 只描述拟增能力。现行 v1/v2 行为继续适用。预算能力通过对应 TCK 后才声明。

每次向模型提供方发出请求前执行预算检查，覆盖工具循环、多模型调用、重试和控制面派发的子树。Runtime 使用本地持久状态与控制面物化的配置，通过现有 pending 和 `/input` 参与子调用与续批。

## 二、配置、提交与续批

### 2.1 Revision 与单次覆盖（D1–D2）

`runBudget` 位于 revision 的 `config` 对象顶层，与 `modelParams` 同级。现有 `modelParams` 仅做对象校验（`control-plane/internal/domain/config.go:767`）。示例配置如下。

```json
{"runBudget":{"maxTokens":1000,"maxCostNanoUsd":25000000,"minOutputTokens":16,"onExhausted":"pending"}}
```

- 至少提供一个上限。`maxTokens`、`maxCostNanoUsd` 和显式的 `minOutputTokens` 均为正安全整数。1 USD = 10⁹ nanoUSD，成本计算向上取整。省略的预算维度不设限。`onExhausted` 默认 `fail`，`minOutputTokens` 默认 1。省略 `runBudget` 即未启用。
- 租户提交的 `runBudget` 只接受 `maxTokens` 和 `maxCostNanoUsd`。提供的值不得超过 revision 对应上限，省略维度取 revision 值。空对象与省略等价。`null`、未知字段、给未配置的维度设值或提高上限返回 `400`，不创建请求。
- 幂等比较只用租户显式提交的覆盖值。省略与 `{}` 等价，按 RFC 8785（JCS）做语法规范化并计算摘要，缺省维度不参与摘要。首次准入另行固定 revision、有效额度及上界。自然键重放先于当前 revision 和日配额检查。同键、同 prompt、同 aggregate 且覆盖摘要相同返回原请求和 `created:false`，包括 active revision 已切换时。摘要不同返回 `409`。Runtime 的重复 `requestId` 保留首次 admission 语义。
- **激活时静态检查。** 控制面按 binding 的 `harnessAdapter` 与已实现模式的静态支持表校验 revision，拒绝无法支持所选模式的激活。现有注册保存 harness 标识（`control-plane/internal/domain/registry.go:77–88`）。静态检查不当作 Actor 已声明能力的证据。
- **派发时动态检查。** 租户提交保持异步 `202`。控制面在向已就绪 Actor 发送 `POST /submissions` 前读 `/capabilities`。确认缺少所需 `features.runBudget` 时，结算已接收的租户请求为 `failed`，`failure:{"kind":"actor_failed","reason":"budget_unsupported"}`，不向 runtime 派发。本分支沿用 `actor_failed` 分类（`control-plane/internal/api/request.go:184–200`）。探测暂不可达沿用现有派发重试，探测成功前不派发。
  D5 的预算 admission 尚未接入时，能力匹配的请求沿用现有派发退避，等待计入同一个派发次数上限（`CONTROL_DISPATCH_MAX_ATTEMPTS`，默认 5 次）。若等待达到上限，控制面以同样的 `failed` / `actor_failed` / `budget_unsupported` 终态结算，并确认队列消息。
- Runtime 的可选 `runBudget` admission 字段携带服务端计算的额度、上界、模式、最小输出和计价快照引用，独立于 §7.3 的 `config`。对子调用，有效额度与上界还受祖先预留约束。以下为示例。

```json
{
  "runBudget": {
    "maxTokens": 600,
    "ceiling": {"maxTokens": 1000},
    "minOutputTokens": 16,
    "onExhausted": "pending",
    "pricing": {"version": "2026-12", "digest": "sha256:<64hex>"}
  }
}
```

### 2.2 耗尽、审批与超时（D3）

- **`fail`。** 调用前预算不足时按预算耗尽路径收尾，runtime 终态为 `status:"unanswered"` 和 `reason:"budget_exhausted"`。现有 progress 流交付终态，GET 为权威视图。租户请求为 `failed`，`failure.reason:"budget_exhausted"`。仍遵循 §4.1 的其他 pending 解决规则和现有 cancel 语义。
- **`pending`。** 若当前额度不足、固定上界内仍能批准足以容纳最小调用的额度，登记一个持久的 `kind:"budget"`，复用 §4.1 的 ID 和快照规则。展示参数只含受限维度、当前额度、上界和最小所需额度。`runBudget:"fail+pending"` 视同挂起类能力，非终态 GET 必须返回 `state`。等待中且没有运行中工具时，GET 与 progress 为 `interrupted`。固定上界也无法容纳最小调用时，走正常预算耗尽路径。
- **批准。** `approve` 的 `payload.arguments` 接收绝对额度 `maxTokens` 和/或 `maxCostNanoUsd`，省略的维度沿用当前额度。控制面沿用收据优先规则，对新批准先按等待快照校验再调用 hook。空 payload `{}` 或空 `arguments`、超过 revision 和祖先预留确定的固定上界、减额、新增维度、低于任一展示的最小所需额度、未提高任何额度均返回 `400`。这些请求不调用 hook，等待保持打开。
- **权限与最终校验。** 沿用同租户的 `/input` 权限。通过控制面校验后，`request.input` hook 的 `permissionDelta.budget` 只包含实际为正的增量（`tokens`、`costNanoUsd`）。Hook 的 `allow` 继续原决定，`deny` 或 `pending` 沿用现有策略流程。控制面负责审计和投递，续批由租户发起。Runtime 投递时按当时的权威预算与等待状态做最终校验。额度校验失败返回 `400`，控制面按现有规则重新打开等待并设置 `pendingInputs[].lastRejection`。有效批准与恢复点一并持久化，已用额度继续累计。
- **拒绝和错误。** 收到 `reject` 或任意合法的 `error` 后，按 §4.2 把错误作为 pending 的结果写回 run，再恢复执行。各 adapter 使用中立合成消息：`reject` 为 `Budget approval was rejected.`，`error` 的 `code:"expired"` 为 `Budget approval expired.`，其他 error code 为 `Budget approval failed.`。消息上限为 128 UTF-8 字节，不复制审批理由、错误载荷或构造工具调用 ID。消息进入模型上下文，连同 framing 一起计入下一次调用的输入上界。
- **恢复后的检查。** 在途预留先结算，拒绝和错误本身均不增加额度。在输入只增不减的路径上，恢复后对同一模型步骤的调用前检查必然以 `budget_exhausted` 结束，模型请求数不增加。只有 adapter 压缩历史后让输入上界加 `minOutputTokens` 实际落入当前预算内，才会继续调用。压缩时保留本次合成错误消息。终止由新的调用前检查触发。
- **防重复等待。** 每个 submission 持久化有效额度代次，自 0 开始。每个代次最多登记一次预算 pending，拒绝、错误、结算退款、休眠和重启均沿用原代次。只有批准实际提高至少一个有效额度时，才与批准收据原子地递增代次。已登记的代次再次耗尽时走正常预算终止路径。
- **恢复。** 预算、等待和批准收据随 run 持久化。同时声明 `runBudget:"fail+pending"` 和 `suspend:true` 的 adapter 必须按 §4.7 支持挂起态休眠和唤醒。相同幂等键与载荷重放原 `202`。同键不同载荷或已解决 target 换键返回 `409`，未知 target 返回 `404`，kind 不匹配返回 `400`。

## 三、模型调用前检查与计价

### 3.1 输入上界、输出上限与预留（D4）

按最终 provider 请求计算保守输入上界。首批支持的纯文本路由按输入项的 UTF-8 字节数求和，加上每条消息的 framing 和工具 schema 的路由固定开销。计入 system、历史、工具结果以及序列化后工具 schema 的全部 UTF-8 字节。固定开销须取该路由和模型已验证的上界。对无法验证字节上界、无法覆盖提供方隐式内容或不支持的多模态请求，预算模式在发出请求前拒绝该路径。

```text
remaining = effectiveLimit - charged - reserved
allow only if minOutputTokens <= enforcedOutputCap
          and inputUpperBound + enforcedOutputCap <= remainingTokens
          and upperCost <= remainingCost, where applicable
```

`enforcedOutputCap` 取 provider 默认输出上限与剩余 token 和成本可容纳的最大输出量中最小值，并覆盖提供方计费的推理 token。低于 `minOutputTokens` 时进入 `fail` / `pending` 判断。每次实际 provider 调用都注入上限，包括工具循环、handoff 和重试。无法强制限制计费输出的路由在发出请求前被拒绝。

| Adapter | 单次输出上限的拟注入位置 |
| --- | --- |
| pi-durable | pi-ai 单次 stream 调用的 `maxTokens` 选项。现有 generic 模型从 `VELA_LLM_MAX_TOKENS` 读取静态上限并写入模型定义（`runtime/src/llm.ts:114`、`runtime/src/llm.ts:199`）。 |
| OpenAI Agents | 在构造 Agent 时注入包装后的 SDK `Model`（`runtime/src/adapters/openai-agents/adapter.ts:1042–1047`）。包装器在每次 `getResponse` 及流式 `getStreamedResponse` 委托前执行调用前检查，复制该次请求设置并覆盖 `modelSettings.maxTokens`。现有路径使用流式 Runner（`runtime/src/adapters/openai-agents/adapter.ts:1080–1082`）。handoff 目标也使用同一包装策略。 |
| LangGraph | 每次在 agent node 的 `ChatOpenAI` 调用绑定 `max_tokens`（`sdk/python/vela_langgraph_adapter/graph.py:238–253`）。 |

- 如果预算把输出上限压低且 provider 返回 `finish_reason:"length"` 或等价信号，结算已用额度后直接进入 `budget_exhausted` 终止路径，`fail` 与 `pending` 模式都不登记预算等待。已流出的部分文本可以观察，终态不将其发布为成功答案。恰好用完预算且 provider 正常给出最终回答时仍成功。
- 每次真实请求发出前持久化预留和调用身份。权威用量到达后原子地结算并释放差额。用量无法确认时按全额预留扣减，只有可靠证据证明未执行或已有结算时才能释放。另一次重试须独立预留。实际用量超过已验证上界时记录异常及实际用量，阻止后续调用。
- `vela_run_budget_exhausted_total` 对每次持久化的耗尽计一次。重放、重启、同一等待恢复后沿耗尽路径终止均不重复计数。

### 3.2 单价快照与缺价（D5）

- 控制面物化按 provider/model 索引的单价快照。Runtime 在首次 admission 校验 `runBudget.pricing:{version,digest}` 与本地快照一致，并将引用与快照内容持久化到 run 状态。digest 是规范化价格表字节的 SHA-256。所有后代继承同一份快照，重试、审批和唤醒均使用该快照。
- Runtime 保留所有未终结 run 引用的快照版本，休眠和重启后仍可读取。控制面保留整树固定版本至调用树终结，并在派发后代前向目标 Actor 物化该版本。若支持预算的 runtime 在新 admission 找不到与 `version` 和 `digest` 都匹配的快照，返回 `400 {"error":"budget pricing snapshot unavailable"}`，不创建 submission。控制面把该确定性失败结算为 `failed` 和 `failure:{"kind":"actor_failed","reason":"budget_unsupported"}`。已接收的同 `requestId` 重放原 submission。§7.3 的配置引用校验及其 `409` 继续适用。
- 以每百万 token 的整数 nanoUSD 计入输入、输出，可选缓存价仅作用于缓存输入子集。已含在输出的推理 token 只计一次。预留用可能适用的最高单价，结算用该快照的实际计费分类，金额向上取整。pi-ai generic model 的 `cost` 字段当前初始化为 0（`runtime/src/llm.ts:196`）。预算计算读取固定单价快照，零占位值不视为报价。
- 缺价且有有效 token 上限时按 token 上限检查，发出告警并标记成本覆盖不全。成本未知不记作 0。只有成本上限且缺价时拒绝模型调用。日配额继续按各节点实际观测到的自身用量入账。[租户配额 §5](tenant-quotas.md#5-token-入账)

## 四、子树预留与结算（D6）

- Q19 现有根行锁与公平份额分配继续适用（`control-plane/internal/store/subagents.go:142`、`control-plane/internal/store/subagents.go:181`、`control-plane/internal/store/subagents.go:219–234`）。在预算启用的树内，控制面把有效并行扇出上限（现有配置 `CONTROL_SUBAGENT_MAX_FANOUT`，`control-plane/internal/config/config.go:460`）随预算配置物化给 runtime。
- 父 runtime 按同一批 `call_agent` 的记录顺序，在发布 `subagent_call` 前原子预留。对每个受限维度，按 `floor(remaining / (maxParallel - activeReservations + 1))` 分配。这里 `remaining` 已扣当前用量和预留，分母额外留一份给父节点。已达并行上限或某受限维度分得 0 时，以现有工具错误 `budget_exceeded` 回给模型。已预留额度以 pending ID 为键，在元素顶层的可选 `pendingInputs[].budgetReservation` 发布。既有 `arguments` 与 `call_agent` 参数保持原样。
- 控制面先检查租户配额和 Q19 再验证预留。子额度只能下调，取父级预留、子 revision 上限和 Q19 分配等适用限制的最小值，差额随 `budgetSettlement` 释放。无可分配额度时以 `budget_exceeded` 解决该子调用意图。已创建的子请求在派发时缺少能力，走 §2.1 的 `budget_unsupported` 终态和 §4.5 的失败回包。父下一次模型请求因在途预留暂时无法执行时，等待对应子调用结算后重新检查。
- 子 runtime 的终态 GET 拟通过 `budgetCharge` 报告自身的实际扣减和无法确认用量的保守扣减。控制面按请求身份结算各节点，包含失败和取消。能确认从未执行时按零结算。用量无法确认的子树按全额预留扣减，其后代不另计。
- 控制面在子树结束或保守结算后固定结算快照，通过已协商的 `result` / `error` payload 可选 `budgetSettlement` 注回，例如 `{"chargedTokens":20,"chargedCostNanoUsd":4000}`。父 runtime 按 pending ID 幂等替换预留并释放差额。直接子节点的 `usage` 保持 §7.1 自身用量口径，不叠加到已汇总的结算中。
- 派发前额度不足沿用 `budget_exceeded`。已派发的子 run 耗尽记录自身 `budget_exhausted`，向父级按 §4.5 发送失败结果及结算。父级继续执行并在下一次模型调用前检查自身预算。
- 示例：父上限 100，已用 25，并行上限 2，两个子树依次预留 25，父可用 25。一个子树结算 20（直接 8、失败后代 12），释放 5。另一个子树取消后无可靠用量，按 25 扣减。父可用 30，重放结算仍为 30。

## 五、Console 与 Studio（R1-10）

两端使用同一租户 API，按 §4.3 / §10.2 的方式读取请求能力。声明 `features.runBudget:"fail+pending"` 时展示预算等待卡片，列出受限维度、当前额度和可批准上界，提交操作走 `/input`。声明预算能力时展示 `budget_exhausted` 原因和可选只读 `runBudget:{limit,charged}`，数据来自请求详情与 SSE `request` 帧。能力探测失败导致的 `budget_unsupported` 仍按现有失败原因展示。缺价时显示成本覆盖不全。

## 六、拟增验收断言

Runtime TCK 按 `features.runBudget` 选测，使用纯文本路由 fixture 与可观测的 mock provider 记录最终请求。测试根据 mock 捕获的输入和已知 framing 开销独立计算输入上界。控制面集成测试覆盖租户权限、revision 管理、真实派发事务和入账。

| 场景 | Runtime TCK 可观测断言 |
| --- | --- |
| 缺省与能力 | 无预算提交保留现有结果和 usage，新增测试按能力选测。 |
| 工具循环、边界和截断 | 每次 mock 捕获的输入上界加实际下发的输出上限不超过本轮可用余额。脚本化用量恰好用尽时，完整回答成功，需下一轮时模型调用数不增加且 GET/SSE 终态为 `budget_exhausted`。两种模式下预算裁剪后返回 `length` 均到耗尽终态，无预算 pending。只能提供低于 `minOutputTokens` 的上限时模型调用数为 0。 |
| 无可靠上界或用量 | fixture 的路由开关声明无法强制计费输出上限，mock 请求数为 0。模拟发送后断连且用量缺失，重启与重试仍按全额预留限制余额。 |
| 计价与缺价 | 用已知单价、缓存和推理 token 断言成本边界。缺价且有 token 上限时依 token 放行并告警，仅有成本上限时无调用。更新已物化价格后，同一已准入 run 继续使用原版本及 digest。新 admission 找不到匹配快照时返回约定的 `400`，无模型调用。 |
| 等待、批准与唤醒 | `fail+pending` 目标的非终态 GET 都有 `state`。GET 和 SSE 可见同一预算 target，静止时为 `interrupted`。同时声明 `suspend:true` 的目标休眠并重启后保留 target、代次、余额和累计量。上述断言独立于其他挂起类能力。同一 submission 获批提高额度后按新上限续跑，再次耗尽可在新代次登记等待。过高或不足的批准返回 `400` 并保留等待。 |
| 拒绝、错误与防重复等待 | 在历史未压缩的场景中分别注入 `reject`、`error`（`expired`）和其他合法 `error`。通过标准 HTTP/SSE 和 mock 确认模型请求数不增长、终态为 `budget_exhausted`，且同一代次只观察到一个预算 pending ID。对支持历史压缩的 adapter，可选测压缩后预算足够的场景，断言下一次 mock 请求包含对应的合成错误消息。 |
| 并行子调用及结算 | 两个并行 `call_agent` 的预留之和不超过父可用额度。父下一轮输入上界与输出上限的和须小于或等于扣除尚未结算预留的余额，也可等结算后再调用。注入成功与失败子树的结算，直接子节点 `usage` 不重复扣减，结算重放不重复退款。 |
| 收据及指标 | 重放原批准收据，换载荷或对已解决 target 换键返回 `409`，未知 target 返回 `404`，已知 target 的错误 kind 返回 `400`。单次耗尽只计一次。 |

各 adapter 的单元测试验证拒绝、过期和其他错误的合成消息在恢复模型步骤前写回 run，文本在长度限制内并计入输入上界。TypeScript adapter 通过 `runtime/` 的 `npm test` 验证，LangGraph 通过 `sdk/python/` 的 `python3 -m unittest discover -s tests -v` 验证。

控制面集成测试覆盖以下断言：

- 预算 revision 静态不兼容时激活被拒绝。静态通过且合法提交返回 `202`，动态能力缺失时终态为 `failed` / `actor_failed` / `budget_unsupported`，没有向 runtime 派发。
- 合法下调返回 `202`。提高或增加维度返回 `400`。切换 revision 并改变未显式覆盖的默认维度后，同一覆盖仍重放原请求，改变显式覆盖返回 `409`。省略与 `{}` 互相重放。
- 同租户凭据可投递 approve/reject。空批准、超上界、减额、新增维度、未达到展示最小值或未实际加额均在 hook 前返回 `400`。Hook 经 `permissionDelta.budget` 仅收到正增量，deny/pending 沿用现有回执。Runtime 最终校验返回 `400` 时等待重新打开并更新 `lastRejection`。跨租户保持现有鉴权规则。
- 父 run 准入后更新单价，控制面派发其后代时仍携带旧版本及 digest，并物化旧快照。若目标缺少该快照且 runtime 返回约定的 `400`，子请求结算为 `failed` / `actor_failed` / `budget_unsupported`。
- 派发可缩小分配，差额由结算释放。失败、取消和未知用量按约定扣减。预留失败返回 `budget_exceeded`，租户准入失败仍返回 `quota_exceeded`，均不创建子请求。
- 日配额按各节点自身的实际 token 入账，重复观测幂等。续批和子树退款不改变日配额。

## 七、已决定

- **已决定 D1 · Revision 配置。** `config.runBudget` 与 `modelParams` 同级。默认 `fail`，成本使用整数 nanoUSD，向上取整。
- **已决定 D2 · 提交与能力。** 覆盖只下调并参与幂等。激活按 harness 静态检查，派发按实际能力检查，缺能力落 `budget_unsupported` 终态。
- **已决定 D3 · 续批。** 同租户 `/input` 审批受 hook 与固定上界约束，批准授予绝对额度。拒绝和任意 `error` 按 §4.2 写回再续跑，后续调用前据当前余额判定。每个有效额度代次最多登记一个预算 pending。
- **已决定 D4 · 调用前检查。** 保守字节上界、`minOutputTokens` 和持久预留；预算裁剪导致截断以耗尽收尾，未知用量按预留全额扣减。
- **已决定 D5 · 计价。** 整树固定同一单价快照，缺价按 token 上限降级并告警，无 token 上限则拒绝。
- **已决定 D6 · 子树计账。** 按确定性规则逐层预留并结算，用量无法确认的子树按全额预留扣减。
