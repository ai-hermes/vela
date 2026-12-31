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

#### 3.2.1 来源、发布与固定

- 平台运维维护一张跨 Agent 的参考单价表，通过控制面的 admin API 发布。控制面 PostgreSQL 是权威来源，保存所有版本的规范化字节和 digest，以及唯一的当前版本。首次部署在同一个迁移事务中建立空表版本 `{"schemaVersion":1,"providers":{}}` 并设为当前版本。空表是有效快照，各路由按缺价规则处理。[管理 API](api-contract.md#run-budget-pricing-administration-d5)
- 每次发布由控制面用 PostgreSQL 序列分配字符串 `p-<十进制序号>`（从 1 开始，允许跳号）。同一事务写入不可变版本、切换当前指针并记录操作者、前后版本、digest 和发布时间。旧版本同时下线，只停止用于新根请求。禁止覆盖、重用或重新激活版本号。回滚通过重新发布旧表生成新版本，digest 可以相同。撤销单条报价时发布删掉该路由的新表。首版保留所有历史版本，无删除接口。
- 预算根请求在 §2.1 的幂等检查后，随首次准入事务从数据库读取并固定当时的当前 `{version,digest}`，包括只设 token 上限的请求。派发重试读取已固定的版本。控制面创建后代请求时在同一事务复制根的引用，整树终结前始终可按引用取回原字节。发布与固定并发时准入只会读到提交前或提交后的完整版本。
- 按 provider/model 查价属于单次 run 的保护机制。租户日配额继续按实际 token 计数，相同 token 用量在不同模型下消耗相同的日配额。[租户配额 §1](tenant-quotas.md#1-目标与非目标)

#### 3.2.2 表格式与 digest

```json
{
  "schemaVersion": 1,
  "providers": {
    "example": {
      "text-v1": {
        "inputNanoUsdPerMillion": 2000000000,
        "outputNanoUsdPerMillion": 8000000000,
        "cachedInputNanoUsdPerMillion": 500000000
      }
    }
  }
}
```

- 顶层恰有 `schemaVersion:1` 和 `providers`。`providers` 是 provider ID → model ID → 价格对象的两级映射。按实际选定的 provider/model ID 精确匹配，区分大小写，保留原始 Unicode，不展开别名、通配或默认项。ID 分别为 1–64 和 1–256 UTF-8 字节，最多 64 个 provider、512 个 model 条目（全表合计）。`providers` 可空，每个已列出的 provider 至少包含一个 model。
- 三个价格字段均以每百万 token 的整数 nanoUSD 表示，范围 `0..9007199254740991`。输入价和输出价必填。缓存输入价可省略，省略时缓存输入按普通输入价计费。显式 0 是发布的零价。缺少精确匹配的路由才按本节的缺价规则处理。JSON 数值字段按十进制整数字面值校验，拒绝负数、分数、指数写法和字符串。
- 拒绝无效 UTF-8、重复键（包括转义解码后相同的键）、未知字段、`null` 和超限的表。规范化字节上限 64 KiB（65,536 字节）。先严格校验，再对整个表按 JCS 生成 UTF-8 字节。版本号、文件名和管理元数据均在表外。控制面保存并物化这份原始 JCS 字节，文件无 BOM 和末尾换行。digest 为 `sha256:` 加实际文件字节的 SHA-256 小写十六进制。Runtime 验证文件符合表格式、JCS 字节一致且摘要匹配。[RFC 8785](https://www.rfc-editor.org/rfc/rfc8785.html#section-3)
- Wire `version` 匹配 `^[a-z0-9][a-z0-9-]{0,63}$`，`digest` 匹配 `^sha256:[0-9a-f]{64}$`。按字面比较两个字段，禁止按 version 或 digest 单独回退。上例表的 digest 为 `sha256:6bd147a8d4851443728113e7675d934a03da88808464365dc397e8b3ac1b5293`。

#### 3.2.3 物化通道

各方案的 `400` 均指一个新 `POST /submissions` 已到达支持预算的 runtime。物化尚未完成时的控制面等待不会产生该响应。

| 候选 | shared 与 dedicated 的交付方式及取舍 | 何时返回 `400 budget pricing snapshot unavailable` |
| --- | --- | --- |
| A. Admission 内联 | 两类 Actor 都随 `runBudget` 接收整表，无生命周期切换。需要新增 wire 内容字段及 admission 安装语义。当前内置 runtime 的提交 body 上限为 64 KiB，表会和 prompt 争用额度，且每次派发重复传输。 | 新 admission 时所需的内联表缺失、无效或和引用不一致。超过请求体上限会先返回 `413`。 |
| **B. #176 bundle（推荐）** | 两类 Actor 都通过目标 binding 的只读 bundle 挂载平台价格层。Wire 只需短引用，允许多版本共存。依赖 #176 的首次挂载和卷切换，shared 还依赖 opt-in。版本集合变化可能冷启动。 | 本地无匹配版本、文件不可读、表格式或大小无效、JCS 字节或 digest 不匹配。 |
| C. Actor 启动配置 | 创建或重建时为两类 Actor 注入启动配置。dedicated 共用模板，shared 由运维注册。要安装旧版本需预装多个版本，或更新配置后重启。仅在启动时加载当前表无法覆盖后代对任意旧版本的需求。 | 启动时未装入请求固定的版本，或启动配置损坏、其 digest 与引用不符。 |

推荐方案复用 [#176 的切换、挂载和故障处理](actor-delivery.md#34-4-dedicatedshared-休眠唤醒active-switch-与-substrate-版本门槛)。价格层属于平台，在 binding 级 composite 中与 revision 层并列。切换价格表无需发布 revision，`config.digest` 仍由 revision 内容计算。价格文件路径如下，runtime 校验标识符后才构造路径。

```text
${VELA_CONFIG_DIR:-/run/vela/config}/pricing/<version>/sha256-<64hex>/table.json
```

- **派发前。** 控制面从已固定的版本读取字节，构建或复用不可变价格层。Dispatcher 在同一个 binding 和 Actor UID 下确认目标 bundle 已挂载精确引用，再携带 `runBudget.pricing:{version,digest}` 派发。换卷前按 #176 的 fence 排空在途 admission claim。复用已挂载的匹配层。多个版本可并存，价格字节计入 #176 的 composite 容量上限。需要切换时先保留结果待核对的派发引用，并按请求创建时间和请求 ID 依次加入待派发引用。装不下的请求继续等待。已准入的 run 用持久化副本，可在这次切换时移除其挂载版本。需要向该 Actor 再派发同版本的后代时按固定引用加回。
- **Dedicated。** 用 #176 兼容布局创建 Actor。若创建早于请求 pin，则首次派发前再安装固定版本。复用 #176 的 aggregate lease 和 fence 更新 bundle，在同一 UID 上完成同步休眠、换卷、唤醒及探测后再派发。挂起 Actor 在本次唤醒前准备所需的 bundle。
- **Shared。** 控制面只向已 opt-in 且具备可切换挂载的 shared Actor 派发预算请求。若后代固定的是目标 Actor 未挂载的旧版本，控制面按目标 shared binding 取得 assignment lease，将旧价格层加入其 composite，经整个 binding 的 fence 排空在途派发并按 #176 同步休眠、换卷、唤醒及探测，确认同一 UID 后才派发。已挂载的匹配版本复用。此过程与该 shared Agent 的当前 revision 或当前价格版本无关。
- **本地校验和保留。** Runtime 先按 `requestId` 去重，命中则重放原 submission。新 admission 读取并校验指定挂载文件，在返回 `202` 前将引用与已校验字节同 submission 原子持久化到其 durable state。所有未终结 run 都持有自己的引用，包括等待审批、休眠和待恢复的 run。继续执行从持久状态读取，即使旧挂载已移除也可恢复。若按精确引用共享字节，最后一个使用者进入持久终态后才允许回收，保留既有重放所需的 submission 记录。Runtime 不调用控制面。
- **失败边界。** 建议 pricing-only 物化失败沿用 #176 的有界切换等待（Q12，自请求创建起至多 10 分钟）。确认目标不支持该挂载、物化永久失败，或等待到期且确认未受理时，由控制面结算 `failed` / `actor_failed` / `budget_unsupported`。若投递结果不明，先按原请求身份收敛 admission 结果。若 runtime 已收到新 admission 但无法校验本地快照，返回本节既定的 `400`，不创建 submission，控制面按同一终态结算，区别于 §7.3 的 `409`。有效快照缺少某个报价时执行模型调用前的缺价规则。

实现验收应覆盖旧版本的子请求分别派发至未挂载该版本的 shared 和 dedicated Actor。先发布新版本，再验证目标 Actor 获得旧表才接收派发。移除旧挂载并重启后验证在途 run 仍按原价恢复，同 `requestId` 可重放，新 `requestId` 引用已移除版本时返回 `400`。缺少缓存价、空表、错误版本以及篡改文件字节分别独立验证。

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

### 6.1 `main` 上可复用的观测面

以下盘点以 `1f7759e` 为基线。§6.2 的 fixture 和 §6.3 的线协议、遥测细节均为待评审提案。

| 观测面 | 已实现，可复用 | 当前边界 |
| --- | --- | --- |
| HTTP / SSE | [`client.mjs`](../tck/lib/client.mjs) 可读 capability、状态和 `progress` 快照；[v2](runtime-protocol-v2.md) §4.1、§4.2、§4.7 的稳定 pending ID、输入收据和休眠接口已有 [TCK 用例](../tck/test/suspend.test.mjs)。§7.1 的 `usage` 可按声明能力对照 mock。 | 三个生产 adapter 均未声明 `features.runBudget`。现有 TCK 检查 progress 流结束，v2 §9 未规定预算终态 SSE 的原因字段；`usage` 只报告自身观测用量，也无法表示保守扣减或缺价。 |
| 准入 | 三个 adapter 在 `VELA_RUN_BUDGET_PRICING=1` 时校验并持久化价格快照。已有 [Pi](../runtime/test/runtime.test.ts)、[OpenAI Agents](../runtime/test/openai-agents-server.test.ts)、[LangGraph](../sdk/python/tests/test_langgraph_adapter.py) HTTP 测试。可复用 §3.2.3 的挂载路径、[JCS / digest 向量](../tck/fixtures/run-budget-pricing/vectors.json) 及 [config mount](../tck/lib/config-mount.mjs) 的临时目录和摘要做法。 | 该开关只接入价格准入。`202`、价格文件校验或同键重放都不足以证明模型调用受预算控制。 |
| 三个 gate | #330 的 [Pi](../runtime/src/pi-run-budget.ts) 有持久化预留、turn 恢复和内部 pending / 收据；#321 的 [OpenAI Agents](../runtime/src/openai-agents-run-budget.ts) 接收准备好的请求及上界，返回复制后的 `modelSettings.maxTokens`、缺价信号和待处理结果；#329 的 [LangGraph](../sdk/python/vela_langgraph_adapter/run_budget_gate.py) 可驱动单次 sender、结算 `length` 并生成内部 GET/progress 投影。 | 三个 gate 尚未接入生产模型循环和预算 HTTP/SSE 路径。Pi 的 pending 参数是 `dimensions/limit/ceiling/minimum`，LangGraph 投影是 `current/ceiling/minimum`；这些内部形状都尚未成为共享协议。 |
| 子调用 / 模型 fixture | [子调用 TCK](../tck/test/subagent-event.test.mjs) 已通过 `callId` 关联 `subagent_call` 并注入 `result` / `error`。[mock provider](../tck/lib/mock-model.mjs) 捕获 Chat Completions 的最终请求体和调用顺序，可脚本化文本、工具调用和 usage。 | `budgetReservation` / `budgetSettlement` 尚无端到端接线；现有并行测试发一条 `call_agent` 和一条 `wait_for_event`。通用 mock 固定 `stop` / `tool_calls`，`usage` 缺省时会补默认值，无法直接模拟 `length` 或已发送但无 usage 的断连。外部目标的现有 mock 句柄为空实现。 |
| metrics / 告警 | [本地进程 helper](../tck/lib/runtime-process.mjs) 捕获 stderr。Pi gate 有结构化 warning，OpenAI Agents gate 返回 `missingPriceWarning` 供调用方发出，LangGraph gate 有 Python 日志。 | 控制面的 [`/metrics`](../control-plane/internal/api/metrics.go) 是独立表面。Runtime 没有共享的预算 scrape 或告警采集约定，也没有可由 TCK 读取的 `vela_run_budget_exhausted_total`。 |

### 6.2 黑盒例程（提案）

测试只读取 Runtime HTTP/SSE、fixture 捕获的 provider 请求和约定的遥测。每例单独使用一份 run、aggregate、请求脚本和调用计数基线。先 `GET /capabilities`；无预算提交检查 `done`、答案和按 `runUsage` 协商的自身用量，预算专项只对 `"fail"` / `"fail+pending"` 执行。`"fail+pending"` 也执行 `onExhausted:"fail"` 用例；续批、休眠、子调用分别按 `runBudget`、组合 `suspend:true`、组合 `subagentCalls:true` 选测。`fail+pending` 的非终态 `state` 检查独立于其他挂起能力。

**纯文本 fixture。** 建议提供两条仅用于测试的路由档案，沿用 `mock-model` Chat Completions peer。档案给出精确 `provider/model` 查价键、计费输出 cap 字段和默认上限 `P`（例如 64），以及最终请求的 framing 规则。第一条支持限制全部计费输出；第二条指向同一 mock，但显式声明无法强制全部计费输出的上限。这个声明由测试启动配置提供，不能靠把 mock 改成忽略 cap 来模拟。无需新增生产入口；对外部目标，由测试部署方提供同样可达的 peer、请求记录和所需的重启控制。声明预算能力但缺少必需 fixture 观测时，报告环境配置失败。

建议上界档案对最终请求的每个 `messages[]` 元素和 `tools[]` 元素独立取 JCS UTF-8 字节数，另加每条消息 4 token 的 framing 和有工具时每次请求 2 token 的开销。完整元素包含 system、历史、工具调用及结果和工具 schema；fixture 无隐藏输入及多模态。`{"content":"汉🙂","role":"user"}` 为 35 字节，无工具时上界 `I=39`；再带 `{"function":{"name":"echo","parameters":{"type":"object"}},"type":"function"}` 时 `I=118`（35 + 4 + 77 + 2）。这些常量只定义 fixture，生产路由沿用 §3.1 的已验证上界。测试从捕获请求重算 `I`，对未发出的轮次用同一脚本、放宽预算的对照 run 预先捕获候选请求。各 run 使用同样的确定性上下文、工具结果和 mock call ID。输出上限以该档案指定的实际 provider 字段为准，例如 `max_tokens` 或 `max_completion_tokens`。若同时出现其他 cap 字段，须按档案规定的优先级核对实际生效值。

建议提供预算 test 私有的脚本 peer，沿用现有 `calls` / `setScript` 模式，增加显式 `finish_reason:"length"`、省略 usage、接收请求后主动关闭连接，以及可控的恢复/重试触发点。确认一次 wire 请求对应一次可计账的尝试，禁用隐式重试，另行脚本化要验证的重试。子进程可用现有 `startRuntime(adapter, options)` 模式注入 env 和管理状态，私有 peer 由测试单独持有；同一断言函数先经独立的 HTTP/SSE reference fixture 自检，再用于满足前置条件的真实目标。

**调用边界和零调用。** 令 `C` 为先前扣减、`H` 为在途预留、`L` 为有效 token 上限。原生 cap 未先约束时，每次实际调用应有 `cap = L - C - H - I`，一般情形取该值、`P` 和适用成本 cap 的最小值。脚本先返回工具调用及权威 usage，再捕获下一轮，使用实际用量而非首轮预留更新 `C`。单轮无工具时以 `I=39`、`L=45`、`minOutputTokens=2` 验证下发 6，mock 报 39 输入、6 输出并以 `stop` 回答，GET `done`。另用会产生工具调用的脚本，令 `L=I₁+6` 且首轮用量恰好耗完，给 `fail`（或固定上界也已耗尽的 `pending`）断言只收到一请求。裁剪用例以 `L=45`、`P>6` 模拟 `length`，即使上界允许续批，两种模式都终止且无预算 pending。以 `L=45`、`minOutputTokens=7`、不可提高的上界验证零调用；不能强制 cap 的路由则用充足预算验证零调用，并用可强制路由的相同请求作阳性对照。零调用在观察到确定的拒绝或终态后比较计数。

**耗尽、等待和恢复。** GET 检查 `status:"unanswered"`、`reason:"budget_exhausted"` 以及无成功答案；SSE 检查该 submission 的 `progress` 快照和流正常结束，并与终态 GET 配对。SSE 独立验证原因依赖 §6.3。等待时在 GET/SSE 观察同一 `kind:"budget"` target，静止时为 `interrupted`。SSE 重连读取新快照，`seq` 仅在各自连接内比较。

1. 用一次已结算的工具轮制造 `C>0`。初始额度至少足够第一轮，且 `L<C+I₂+minOutputTokens`，固定上界留足两次续批。取得 pending 后先试绝对额度 `C+I₂+minOutputTokens-1` 和比上界高 1 的值，均 `400`，target 和请求数不变。
2. 支持 `suspend` 时，`prepare-sleep` → 同一持久存储重启 → `wake` → 等 `readyz`，再次读相同 `id/kind/arguments`。批准前无新调用。向该 target 发 `approve`，`payload.arguments.maxTokens=C+I₂+minOutputTokens`；这轮恰能发出请求，cap 等于最小输出，且之前的 `C` 仍计入。脚本让该轮再发工具，下一轮的最小所需额度超过已批准额度而仍在上界内，观察到新的稳定 target。
3. 重放原批准的 key 和 payload 得相同 `202` 收据，新 target 与请求数不变。另测同 key 换载荷和已解决 target 换 key → `409`、未知 target → `404`、等待中的 target 用合法但不匹配的 `result` → `400`。在独立的历史不压缩例分别注入 `reject`、`error(expired)` 和另一合法 `error`，观察终态、无新 provider 请求、该轮只有原 pending ID。

**未知用量。** 在 mock 记录首轮请求后断开连接且不给 usage。令首轮 `P` 可用，设 `L=I₁+P+I₂+minOutputTokens-1`。同一存储恢复后触发下一次尝试，扣除完整 `I₁+P` 时必须在发请求前拦截。用相同的恢复/重试步骤和更宽额度做阳性对照，确认该路径确实会尝试发下一轮；用权威 usage 小于首轮预留的对照确认差额可释放。预留扣减通过后续 cap 或调用边界判定，`usage` 仍按 §7.1 只报告实际观测值。

**计价、缺价与快照。** 使用精确查价键，按 §3.2.2 写 JCS 快照并计算 digest。已报价用例设输入 / 缓存输入 / 输出单价为每百万 token `2_000_000 / 500_000 / 3_500_000` nanoUSD。首轮 mock 报 8 输入（其中 3 缓存）、4 输出（其中 2 推理），应扣 `ceil(5×2 + 3×0.5 + 4×3.5)=26` nanoUSD。第二轮设 cost-only `L=26+2×I₂+18`、`minOutputTokens=5`、`P>5`，须下发 cap 5；`L-1` 的对照须在第二轮零新增请求。这样同时验证预留取较高输入价、结算取缓存价、推理已含在输出、向上取整及成本边界。价格 pin 用在途等待的 run，移除旧挂载并安装同一查价键但单价不同的新版本；恢复后用能区分两张表的 cap 或调用边界验证旧价。相同 `requestId` 重放原 `202` 和 submission ID；用新 ID 引用旧快照得 `400 {"error":"budget pricing snapshot unavailable"}`，然后用该新 `requestId` 和有效引用提交，验证 `202`、新的 submission ID 和一次对应的模型调用；不依赖 `created`。

缺价用匹配 digest 的有效空表。相同请求分别带（1）token 上限与足以让报价对照阻断调用的极低成本上限，（2）只有该成本上限。前者按 token 边界下发 cap，检查成功的 fixture 响应、缺价告警和成本覆盖不全标记；后者通过价格准入后零 provider 请求，须观察到非成功终态。成本覆盖标记和告警通道见 §6.3，当前 gate 的缺价内部终态取值不一致，例程以调用和结果为判据。缺少匹配快照的 `400` 独立验证。

**并行子树。** Mock 在一轮内发两个有固定 `callId` 的 `call_agent`，配置并行上限 2，确认两个 `subagent_call` 同时未解决。按工具调用顺序在 GET/SSE 关联 ID 和预留。以父 `L=1000`、已用 250 为例，按 §四预留 250、250，合计 500 ≤ 父可用 750，留父 250。成本也可用独立维度重复同一公式，例如上限 200000、已用 50000，两次各留 50000。

先对第一条发 `result`，`payload.output` 给子答案，直接子 `usage` 为 80 token，`budgetSettlement.chargedTokens=200`（含后代 120）。同 key 同载荷重放原 `202`，换 key 得 `409`。再用 `error` 回传 `code:"cancelled"` 和 `message`，对第二条按 250 全额结算。若 Runtime 在结算齐全之前另发模型请求，按当时尚未结算的预留计算 cap 上界。若当时额度放不下最小调用，须等待结算。

两条结算后余额应为 `1000−250−200−250=300`，选能容纳实际父输入且 `P` 和成本 cap 都不约束的档案，断言下一轮 `cap=300-I`。如需容纳更大的工具请求，按比例放大示例中的 token 数。若中途发过额外模型请求，按权威 usage 更新父累计量，最后一轮再扣中途用量。成本维度用已知报价并把 token cap 放宽做同样的边界检查。余额过小可检出重复扣直接子节点 `usage`，过大可检出重复退款。Runtime TCK 注回已汇总结果，控制面跨节点汇总与派发事务由 §6.5 验证。

### 6.3 最小待决观测约定（提案）

| 待决项 | 推荐选项 |
| --- | --- |
| 终态原因 | GET 沿用 §7.4 的 `reason:"budget_exhausted"`。若按 §六要求 SSE 单独也可读原因，建议在流结束前的最后一条 `progress` 添加同名同值的可选字段，并让终态后新订阅也拿到该快照。沿用 `state` 词表。同时保留 SSE 正常结束与 GET 配对的断言；若评审接受只配对读取，可省去 SSE 字段。 |
| 等待参数 | 统一为 `pendingInputs[].arguments:{current,ceiling,minimum}`，三个对象使用 `maxTokens` / `maxCostNanoUsd`，省略未配置或不可计算的维度。`minimum` 为可计算的受限维度所需的绝对额度；可从 `minimum > current` 派生触发维度。示例 `{"current":{"maxTokens":45},"ceiling":{"maxTokens":100},"minimum":{"maxTokens":50}}`。稳定 ID、审批阈值和恢复后的调用足以观察代次和余额，无需发布代次号或账本快照。 |
| 子树字段 | 在 §7.4 已提议的 admission `runBudget` 内用 `maxParallel` 物化有效扇出；`pendingInputs[].budgetReservation` 复用 `{"maxTokens":250,"maxCostNanoUsd":50000}` 中适用的受限维度，保留在 pending 顶层。`result` / `error` 中沿用 §四 `payload.budgetSettlement:{chargedTokens,chargedCostNanoUsd}` 的含义，按 pending ID 与收据幂等；现有 `payload.usage` 口径不变。 |
| D5 成本覆盖与告警 | 复用 §四拟议的终态 GET `budgetCharge` 表达**本 submission** 的扣减，建议 `chargedTokens`、可选 `chargedCostNanoUsd` 和 `costCoverageIncomplete`。全无报价时省略成本额；部分有价时可报告已知扣减小计并标 `true`；有价且实际为零才可按已知零呈现。告警通过 fixture 提供的日志采集做独立检查，建议复用 `run_budget_pricing_unavailable` 事件和 `provider/model`；隔离单 run，断言第一次放行的缺价路径至少发出一条匹配告警。现有日志格式可在 fixture 归一化，无需为告警新增 Runtime HTTP 字段。 |
| 耗尽指标 | 若保留黑盒计数断言，为测试目标配置可 scrape 的 Runtime 运维指标采集面，读取现有设计名 `vela_run_budget_exhausted_total`，无需在 v2 增加通用 Runtime 路由。建议对同一隔离实例提供跨进程重启的持久累计视图。先读基线，首次持久耗尽（若登记等待，在登记时）`+1`，同代次拒绝/过期后终止、同键重放或重启均 `+0`；批准提高额度后再次耗尽 `+1`。不得用重启后的进程局部计数直接减旧基线。指标采集待落实期间，通过 HTTP/SSE 仅验证可观察的 pending/终态幂等。 |

### 6.4 VELA-104 实现清单

- **可立即实现。** 使用现有 HTTP/SSE client 编写能力门控、无预算答案和 `usage` 基线、终态状态及 pending ID 配对、通用 `/input` 收据矩阵和休眠/重启流程；用隔离 fixture 自检调用计数和脚本。对内置目标，D5 准入可按现有 `VELA_RUN_BUDGET_PRICING` 测价格匹配、缺快照 `400` 和同键重放，单独标为准入验证；未声明预算能力时模型预算用例明确 skip。对照 fixture 可先实现不绑定 wire 字段的 token / 成本算式、预算边界和请求数断言。
- **需待决或接线。** 共享纯文本档案及断连/重试控制就绪后执行工具循环、`length`、零调用、未知用量和价格切换的真实 adapter 断言。预算终态原因、续批参数、子树预留和结算字段、D5 告警及成本覆盖、指标读口有了批准的契约和 adapter 接线后，才能执行对应的完整黑盒断言。自检 mock 通过仅证明 TCK 断言可执行；内置 adapter 通过相同断言后才声明对应预算能力。

### 6.5 控制面集成测试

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
