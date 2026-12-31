# 请求到期取消与 Skill 再分发许可

本提案待维护者评审。A 对应 [#248](https://github.com/ai-hermes/vela/issues/248)，B 对应 [#249](https://github.com/ai-hermes/vela/issues/249)。两部分可独立实现。

核查基线为 `main` 的 `dcd40ca422e93d3c84049917fece4df64c528d46`。相对链接的行号基于该版本。同步 bundle 发布 [#275](https://github.com/ai-hermes/vela/pull/275) 已合入。Dedicated 派发 claim 的 Store 实现和后续 worker 恢复仍是 #248 的前置。[VELA-78 的 #277](https://github.com/ai-hermes/vela/pull/277)

## A · 非 subagent 请求的 deadline 到期取消（#248）

### A.1 · 来源和时钟

`vela.agent_requests.origin` 的数据库约束只有 `tenant` 和 `subagent`。请求状态为 `queued`、`admitted`、`completed`、`failed`。[014 的来源约束](../control-plane/migrations/014_request_waits.sql#L65-L76) · [005 的状态约束](../control-plane/migrations/005_drop_legacy.sql#L5-L8)

| 路径 | `origin` | `budget_deadline_at` 与 v1 行为 |
| --- | --- | --- |
| 租户 `POST /v1/requests`（含 shared / dedicated） | `tenant`（插入时使用 DB 默认值） | 两个 Store 插入路径均用 DB 当前时间加 `CONTROL_SUBAGENT_MAX_DURATION`（默认 1h）。提交时固定，幂等重试沿用原值。v1 扫描所有已有非空值的非终态行，包括启用前创建的行。 |
| `call_agent` 跨 Agent 子请求 | `subagent` | 写入从调用树预留得到的绝对 deadline。树优先使用根请求的 deadline，旧根缺值时可从 `created_at + MaxDuration` 建树。原扫描继续用子行、调用树或根行任一到期的规则，沿用 `subagent_budget_exceeded`。 |
| `POST /v1/events`、定时器/计划等待 | 无独立请求来源 | webhook 解析既有 `request_waits`，timer 到期解析等待并向现有 submission 交付结果。等待项有自己的 `deadline_at`，宿主请求仍按自己的来源及请求 deadline 处理。当前没有 `event` 或 `schedule` 创建 `agent_requests` 的路径。 |
| v2 `/input` 在同一 Agent 内创建 runtime 子 submission | 无独立请求来源 | 通过 input receipt 跟踪 runtime 的 `createdSubmissionId`。这条路径没有独立的请求 deadline，也不能把根请求的取消回执当作该子 submission 的终态。 |

[根请求插入](../control-plane/internal/store/store.go#L253-L269) · [绑定准入](../control-plane/internal/store/store.go#L388-L410) · [默认限时](../control-plane/internal/domain/subagent.go#L14-L21) · [配置](../control-plane/internal/config/config.go#L487-L495) · [子请求插入](../control-plane/queries/subagents.sql#L152-L166) · [建树](../control-plane/internal/store/subagents.go#L143-L169) · [webhook 等待](../control-plane/internal/store/events.go#L114-L156) · [timer 等待](../control-plane/queries/waits.sql#L264-L296) · [input receipt](../control-plane/internal/store/config_assignment_refs.go#L34-L44)

**推荐 v1 一次覆盖所有符合条件的非 subagent 来源。** 查询按当前 schema 显式匹配 `origin='tenant'`。未来新增 `event`、`schedule` 等请求生产者时，随新增来源声明是否写入并加入相同扫描。`NULL` 表示没有请求到期取消，保留旧行的空值。等待项超时、Q12 配置等待和 #186 每次 LLM 调用的预算判定各用原时钟。到期条件是 DB 时间 `now >= budget_deadline_at`。取消为异步、协作式处理，扫描滞后时仍可能观察到正常完成。启用前须明确默认 1 小时将扩展为根请求限时。

### A.2 · 标记、派发竞争与终态

1. **标记。** 在 `Canceler.Once` 复用现有批次调度，非 subagent 扫描单独设批次上限，避免根请求积压挤占子请求。用单一 DB 语句时间、`ORDER BY budget_deadline_at, id`、`FOR UPDATE SKIP LOCKED` 选取到期且尚无意图的 `queued`/`admitted` 行，跳过已 staged 终态的行。只写 `cancel_requested_at`、`cancel_reason='deadline_exceeded'`、`updated_at`。已持久化的取消意图、原因及确定的终态优先，重复扫描不延后取消。保留原有子请求扫描及其三条 deadline 路径。[子请求扫描](../control-plane/queries/subagents.sql#L103-L126) · [取消循环](../control-plane/internal/worker/waits.go#L1048-L1099)
2. **确定未派发的 `queued`。** Dispatcher 的首次 Submit 授权与 sweep、queued settlement 竞争同一请求行锁。取消意图先提交时，普通派发跳过该请求，取消器使用现有 `settleRequestTx` 本地终结。派发授权先提交时，后续取消在持久 claim 上处理，即使 Worker 在收到 Submit 回包前退出。锁内仅做 DB 检查和状态写入，Actor RPC 在事务外执行。[普通派发复查](../control-plane/internal/worker/dispatcher.go#L235-L282) · [queued 取消锁与结算](../control-plane/internal/store/waits_worker.go#L298-L345)
3. **带未收敛 claim 的 `queued`。** 取消器保存意图、跳过本地结算。恢复方在原 binding 的 fence 内，用原 `requestId`、原始 payload（含原有的 config/budget pin）幂等重放 Submit。拿到 `submissionID` 后在有效 claim 下写入 `admitted`，保留意图，再由普通取消器向此 ID 发 cancel。重放也可能是 runtime 首次收到该请求，因此须立即接续取消。claim lease 到期只允许重新认领，不能把投递未知当作未受理。只有获得权威的未受理结论且旧 claim 已无权发 RPC，才可本地结算。超时或 Actor 不可达时维持待收敛并退避。[VELA-78 决定](https://github.com/ai-hermes/vela/pull/277#issuecomment-8257710210) · [现有准入写入](../control-plane/queries/requests.sql#L27-L33)
4. **shared 同样要覆盖 Submit 窗口。** 基线的 shared `BeginEmergencyAwareDispatch` 只读 emergency cutoff。现有 `handleAdmissionRace` 只会在进程拿到 ID 时尽力取消。推荐在 VELA-78 后复用以 request 和 binding 为键的 `dispatch_claims`，shared 走 request 行锁和 claim owner/lease，dedicated 另有 aggregate fence 和 epoch。认领、续租、结算和回收必须校验当前 owner 与原 binding，RPC 的预算落在有效 claim 内。恢复入口须能重新挑出带意图的未收敛 claim，普通队列 ACK 或进程退出不能吞掉恢复。启用前排空旧 Dispatcher。可能由旧 Worker 投递且无法确认的存量 `queued`，在原 binding 和路由身份可验证时以结果未知 claim 接管。身份也无法确认的，留待核查并告警。能证明从未发出才走第 2 步。[现有 emergency 派发检查](../control-plane/internal/store/emergency.go#L173-L185) · [现有准入竞争补偿](../control-plane/internal/worker/dispatcher.go#L410-L445) · [普通队列恢复筛选](../control-plane/queries/outbox.sql#L5-L26) · [VELA-78 claim 表](https://github.com/ai-hermes/vela/blob/f97fba25484faa3656fe4a9ecfa945d64c8240f5/control-plane/migrations/048_dispatch_claims.sql#L1-L17)
5. **`admitted`（含 `interrupted`）。** 继续按 `cancel_claim_gen` 和 `cancel_next_attempt_at` 租约认领，每次处理一个 claim，按 pinned route 走唤醒/恢复与 v2 cancel。fence 推迟沿用现有退避且不扣失败次数。`aborted`、`already_placed`、`settled` 回执只记录 accepted。Reconciler 读 terminal outcome，harvest 后统一结算。重试耗尽沿用 `failed/cancel_unconfirmed` 并保留可能有运行的 pin。自然 `completed`、其他 runtime 失败和 Q7 `wait_delivery_failed` 保持各自语义。根结算复用等待/收据清理、`parent_settled` 子级取消及既有 callback outbox。[认领及条件写入](../control-plane/queries/waits.sql#L306-L345) · [取消 RPC 与重试](../control-plane/internal/worker/waits.go#L1103-L1248) · [结算与级联](../control-plane/internal/store/waits.go#L652-L714)

发布 gate 推荐默认关闭本轮新增 sweep。所有派发和结算实例升级后，用同一开关启用全部覆盖范围，按有界批次处理已过期的存量。关闭开关只停新增意图，已写入的意图继续收敛。监测每批标记数、最老待处理年龄、claim 恢复滞后和 `cancel_unconfirmed` 数，日志只记系统原因和现有安全标识。

### A.3 · 租户 API 增量

`api-contract.md` 冻结了 `failed` 终态及现有 cancel 映射。推荐继续使用 `status:"failed"`，在已结算为到期取消的 Request 上新增可选对象 `cancellation:{"reason":"deadline_exceeded"}`。它表示取消路径使用了已持久化的 deadline 意图。GET detail、列表/重试响应与 SSE `event: request` 使用同一规则，SSE 继续以 `failed` 帧结束。注册并订阅 `request.failed` 的 callback 在安全裁剪的 `request` 对象内携带同一字段。保持事件名、去重键、签名和重试/重驱动的已存快照语义。[冻结规则](api-contract.md#L3-L9) · [Request JSON](api-contract.md#L119-L146) · [取消映射](api-contract.md#L594-L618) · [SSE](api-contract.md#L1611-L1640) · [Callback 形状](../control-plane/internal/callback/payload.go#L8-L31)

| 结算结果 | GET / SSE 的现有字段 | 新字段 / Callback |
| --- | --- | --- |
| 证实未受理后本地到期取消 | `failed`，`failure.kind:"actor_failed"`，`failure.reason:"cancelled"` | `cancellation.reason:"deadline_exceeded"`，`request.failed` |
| runtime 已受理并以 `unanswered/aborted` 结算，持久意图为 deadline | `failed`，`failure.kind:"unanswered"`，`failure.reason:"aborted"` | 同上 |
| 已过期但仍 queued 或 admitted，包括已 accepted 或 harvest 待提交 | 原状态 | 省略 `cancellation`，尚无终态 callback |
| 自然完成、其他失败、`cancel_unconfirmed`、手工取消且无 deadline 意图 | 各自原有状态及原因 | 省略 `cancellation`，适用现有事件 |

请求 presenter 和 callback builder 共享由**持久化意图 + 最终结算结果**计算的判定，只认系统 `cancel_reason` 枚举。queued 分支严格匹配本地合成 `actor_failed/cancelled` 且未分配 submission ID，admitted 分支匹配 `unanswered/aborted` 且有 submission ID。普通租户 cancel 请求体的字符串不参与判定。与手工 cancel 并行时，按提交的异步意图和最终观察结果归类。v2 回执无法区分是哪次 RPC 令 runtime abort。已有 Q7 原因覆盖优先。无需修改 runtime v2 或改变 `POST /cancel` 的 200/202/409。把 `deadline_exceeded` 放进 `failure.reason` 会覆盖 `aborted`。增加 `cancelled` 顶层状态会改动 DB 枚举、SSE 终止和 callback 客户端处理。[Request presenter](../control-plane/internal/api/request.go#L184-L201) · [Callback builder](../control-plane/internal/store/callbacks.go#L171-L210)

### A.4 · digest 与 token 日配额

- **Q10 保留。** deadline、取消意图、cancel accepted、runtime 终态已观察但 harvest 未结算，都不能释放本请求的 digest 引用。终态事务提交后才可退出请求保留集合，同时沿用现有 `cancel_unconfirmed`、投递未知等例外。其他请求、active revision、未确认终态的 `/input` 子 submission、派生模板及 composite manifest 的引用独立判断。触及 Q9 的 8 revisions 或 512 MiB 时继续保留旧挂载，binding 可暂时停在 `blocked/capacity`。物理收缩按 R4-7 在原有 switch/idle suspend 时顺带进行，保留数据库内的 pin 记录。[Q9/Q10 和 lazy shrink](actor-delivery.md#L540-L553) · [决策表](actor-delivery.md#L736-L737) · [请求及 input pin 查询](../control-plane/internal/store/config_assignment_refs.go#L13-L44)
- **按实际观测入账。** 根或子分别使用自己的累计 `usage[]` 高水位，`delta=max(usageTotal-quotaChargedTokens,0)`。在 DB 观测时间所在 UTC 日入账。已观测支出不退款，最终报告只补增量。未受理且无报告为零。`cancel_unconfirmed` 保留已有实账，无法观测的用量不做估算。普通日配额仍只在新请求准入时判定。#186 的 run/subtree 预留与结算独立，父级不重复扣子节点用量，deadline 也不等同 `budget_exhausted`。[日配额契约](tenant-quotas.md#L127-L158) · [结算增量](../control-plane/internal/store/waits.go#L578-L618) · [高水位](../control-plane/internal/store/tenant_quota_usage.go#L14-L48)
- **实现差距。** 当前 Reconciler 的 `unanswered()` 在暂存最终结果前只保留 `status/reason`，随 `aborted` 返回的最终 `usage[]` 会丢失。须在裁剪前提取累计 token，用可选内部数值随 `SettleRequestInput` 写入既有 pending settlement JSON。结算取它与 `TokenUsage(input.Result)` 的较大值，以原用量进日账及树账。旧暂存记录缺该值时用原解析路径，保持租户 `result` 形状。最终报告无 `usage[]` 时维持已记账高水位。此修复可单独合入，先于新增 sweep 启用。[观测裁剪](../control-plane/internal/worker/reconciler.go#L266-L281) · [裁剪字段](../control-plane/internal/worker/reconciler.go#L469-L488) · [结算输入](../control-plane/internal/domain/waits.go#L63-L72)

### A.5 · 实现 PR 与验收矩阵

每个 PR 以总变更 ≤500 行为上限，含生成件和测试。A1–A4 合入后才启用 A5。下列 SQL/schema 文件名为计划范围，migration 使用合入时下一个编号。

| PR | 文件和迁移 | 集成断言 |
| --- | --- | --- |
| A1 · shared claim Store | 在 VELA-78 上扩展 `internal/store/dispatch_claims.go` 的 request/binding claim。沿用 `dispatch_claims`，shared 占用独立的 `fence_epoch` 约定值。若收敛需增加列或变更运行角色权限，另增 migration 并更新 `migrations/embed.go`，旧 migration 原样保留。 | 扩展 `integration/dispatch_claims_test.go`，断言 claim 和意图交替先提交、进程重启、lease 到期重新认领、旧 owner 写回失败、binding 不匹配。 |
| A2 · 派发和取消接线 | `worker/dispatcher.go`、`worker/queued_recovery.go`、`store/waits_worker.go`、`queries/waits.sql` 及生成件。旧 Worker 切换与存量接管在此明确。 | shared/dedicated 各测取消先到无 Submit、Submit 响应丢失和 DB 写回中断，验证重放原 payload、单一 submission、先 admitted 后 cancel、fence 退避、非终态 pin 不变。 |
| A3 · 终态用量 | `worker/reconciler.go`、`domain/waits.go`、`store/waits.go`，复用现有暂存 JSON 和高水位。无迁移。 | `request_harvest_test.go`、`tenant_quota_accounting_test.go` 覆盖仅最终 `aborted` 有用量、跨 UTC 零点补差、重复/低水位、父子各记一次、旧暂存解码。 |
| A4 · 终态呈现 | `domain/` 公用纯判定、`api/request.go`、`api/openapi.yaml`、`callback/payload.go`、`store/callbacks.go`，更新 `docs/api-contract.md` 与 `docs/callbacks.md`。无迁移。 | 比对 GET、SSE 终态、签名 callback 和 redrive。覆盖正常完成、手工 cancel、Q7、`cancel_unconfirmed`、没有 endpoint、非终态/旧快照省略字段、终态仅一个 outbox。 |
| A5 · 到期 sweep 与开关 | `queries/requests.sql`、`internal/db/` 生成件、`store/waits_worker.go`、`worker/waits.go`、`internal/config/config.go`、`cmd/control-plane/main.go`，同步 API 文档 `budgetDeadlineAt` 语义。新增 `(budget_deadline_at,id)` 部分索引（`origin='tenant'`、非空、`queued/admitted`、无意图）。无 deadline 数据回填。 | PG + Redis 断言精确边界、空值、存量过期、future、锁竞争、批次公平、开关撤回、terminal/harvest 不改写。`subagents_test.go` 和 `config_assignment_refs_test.go` 回归三条子路径及已确认终态才释放请求引用。 |

## B · OCI Skill 的再分发许可（#249）

### B.1 · 来源比较

控制面从 digest-pinned `skills[].image` 拉取 OCI manifest/index，校验选中 manifest 和层的 digest、大小及解包路径，然后写入本地只读缓存。现有 manifest 模型、缓存 marker、`SkillRef` 均无许可字段。#275 在 bundle 发布前用 `CONTROL_CONFIG_BUNDLE_APPROVED_SKILLS` 对完整 `ref.Image` 做精确匹配，激活和后台共用该白名单。普通 `echo` 路径只有本地校验。[SkillRef](../control-plane/internal/domain/config.go#L81-L89) · [manifest 与 marker](../control-plane/internal/skills/materializer.go#L93-L113) · [#275 Publisher](../control-plane/internal/configbundle/registry/publisher.go#L15-L34) · [#275 激活接线](../control-plane/internal/api/revisions.go#L375-L432)

| 方向 | 权威对象与取舍 |
| --- | --- |
| A · 归档 manifest | 约定单个根文件（例如 `vela-skill.json`）声明 SPDX `license`、布尔 `redistributable:true`。声明随包搬运且经层 digest 间接绑定。须先下载并验证解包，在叠层、重复文件名和路径处理后读唯一根文件。存量需重打包并换 digest。发布者仍需有权出具声明。 |
| B · OCI manifest annotations | 用 `org.opencontainers.image.licenses` 和 Vela 再分发注解。两项和内容层引用共同绑定到 manifest digest，能在下载层前检查。改注解需要新 manifest digest，原技能层可复用。须定义 index 的权威层级及可信发布者来源。 |
| C · revision 创建时租户 attestation | 每个 skill 的 `redistributionAttested` 与完整 OCI 引用绑定，加入 revision canonical bytes，并把声明主体、revision、digest 和决定写进 #189 审计链。会扩展 revision DTO 和规范化，声明可追责但不能独自证明第三方许可，适合作为以后可选的审计补充。 |
| D · 平台 SPDX 白名单与精确引用例外 | SPDX 策略解释 A 或 B 的声明，现有运维清单处理私有、紧急或遗留包。精确审批可审核但人工吞吐有限。registry、认证主体和复制权应纳入审批，单独的 SPDX ID 或可拉取权限不足以授权。 |

[OCI annotations](https://github.com/opencontainers/image-spec/blob/v1.1.1/annotations.md) · [SPDX license expressions](https://github.com/spdx/spdx-spec/blob/v2.3/chapters/SPDX-license-expressions.md) · [#189 审计](https://github.com/ai-hermes/vela/issues/189)

### B.2 · 推荐 B + D

**artifact 声明。** OCI image manifest 顶层 `annotations` 需有 `org.opencontainers.image.licenses` 和 `io.vela.skill.redistributable:"true"`（OCI 字符串，区分大小写）。直接 pin 的 manifest 用自身声明。pin index 时沿用 Materializer 的确定性选取，递归验证被选 descriptor 的大小和 digest，只读最终提供 `layers` 的 manifest 声明。index、descriptor、registry response headers 及 tag 都不作为授权来源。未选中的 leaf 不影响本次决定。直接 pin leaf 和 pin index 是不同的运维审批对象。[当前选取、校验顺序](../control-plane/internal/skills/materializer.go#L335-L396)

**平台决定。** 有元数据的 skill 须来自平台登记的可信发布仓库（建议运维配置 `CONTROL_CONFIG_BUNDLE_TRUSTED_SKILL_REPOSITORIES`，按解析后的完整 `registry/repository` 精确匹配且按写权限审核）。为 v1 建议版本化代码 allowlist `MIT`、`Apache-2.0`、`BSD-2-Clause`、`BSD-3-Clause`，只接受一个确切 SPDX ID，`AND`/`OR`/`WITH`、`LicenseRef-*` 留到支持完整表达式策略后。发布审核要求声明覆盖全部入包文件、保留所需 `LICENSE`/`NOTICE` 和归属信息，bundle 不剥离这些文件。OCI digest 保证声明与包的关联。可信发布者对其权利和声明负责，运维审批须检查授权依据。[#176 的许可边界](actor-delivery.md#L165-L171)

**例外。** `CONTROL_CONFIG_BUNDLE_APPROVED_SKILLS` 延续完整 `registry/repository@sha256:<digest>` 精确匹配。v1 只在两项均缺失且有运维逐 digest 审批时放行，可用于私有内部包和遗留迁移。审批记录绑定完整引用、选中 leaf、适用租户范围、授权依据和责任人。现有 env 是平台级清单，范围受限的授权须使用租户专用且受控的来源仓库，或等支持租户级例外后再发布。任一声明存在时必须满足 B + D，部分缺失、重复键、类型错误、未知 ID、非 `"true"` 或仓库不受信均拒绝。显式拒绝不能通过清单绕过。审批撤销对后续发布生效，换仓库或 digest 重新审批。

**执行点。** 保持 #275 的同步激活和后台 publisher 边界，使用一个共享入口完成授权和发布。在 digest/descriptor 校验后、读取层前校验元数据。已有解包缓存也须在进入 `Builder.Build`、push 或接受「ready 可用于新激活」前重新核对。v1 在授权路径复用受限 registry client 重新读并校验 manifest bytes，本地 marker 继续表示解包缓存。每次决策读取当前进程部署的策略，对正在滚动升级的集群须先切换全部发布者再开放新增授权。校验通过后试用原有缓存，未命中走现有 blob、credential、出站、容量及归档校验。共享发布入口接收本次校验过且与完整引用及选中 digest 绑定的结果，普通 `Materialize` 的产物不能直接作为授权。多 skill revision 须全部通过才允许构建或推送。拒绝映射现有 `400 {"error":"invalid skill artifact"}`，保留旧 active 和待激活状态。registry 网络或超时沿用 #275 的 `503 {"error":"config bundle materialization failed"}`。后台日志区分永久策略拒绝与可重试网络错误，按策略更新或引用变化恢复检查，保留已挂载集合。[现有 credential / cache / 校验顺序](../control-plane/internal/skills/materializer.go#L237-L309) · [#275 错误映射](../control-plane/internal/api/config_bundles.go#L26-L40) · [#275 后台发布](../control-plane/internal/worker/config_reconciler.go#L137-L165)

**审计。** 记 tenant/agent/revision、配置 digest、原始 OCI 引用/选中 leaf digest、来源类别、规范化 license ID、策略版本、批准/拒绝及原因码。仅用可安全记录的字段，凭据、归档内容与任意注解原文不入事件。成功激活与 #189 的审计 outbox 使用同一事务。后台确需重发时记录独立发布决定，拒绝通过失败审计路径记录。重放复用稳定的事件 idempotency key，许可来源始终来自所核验的 artifact 或运维审批。[#189 的 outbox 接口](../control-plane/internal/store/audit.go#L24-L38)

### B.3 · 存量兼容与迁移

1. **保持已激活 revision 的运行。** 使用已经发布的 ready 层和已挂载集合继续服务，保留在途 pin 和现有 `echo` 行为。启用新策略时盘点已经实际被 active/in-flight 引用的 ready 层，按租户记录 revision/digest 及 ready 内容标识。仅历史复用可走这个集合，同 digest 的新激活仍须过授权校验。已激活但尚未发布的 skill、丢失 ready layer 后的重建，以及从 `echo` 首次迁到 `verify`，都在下次向内部 registry 发布前执行新策略。证据不足时保留原运行路径并报告 bundle 不可用。
2. **新 bundle 激活即时生效。** 第一次发布或重新激活遇到无元数据且未命中精确审批就返回 400。即使有旧 materializer cache 或先前 `ready` 记录也要先校验。publisher 按租户隔离，不共享审批快照作为跨租户发布凭证。`echo` 或 bundle feature off 的激活继续做同样的只读校验，首次实质再分发时再校验许可。
3. **迁移在策略启用前开始。** 先清点 active/draft、ready 层和无注解的已审批引用。发布方追加 annotations，校验 notices，然后以新 OCI digest 创建新 revision（配置 digest 随之变化），按正常审批和激活切换。短期无法更新的包保留经核对的精确审批，迁移后删除条目。旧 digest 随已有保留规则退出挂载。政策若要求停止继续使用已经部署的内容，走现有运维撤换流程，#249 的启用不主动清除在途 bundle。

v1 的历史保留边界是 rollout 时已存在且在用的 ready 内容标识。持久化 `(tenant_id, agent_id, revision_id, config_digest, content_key, manifest_digest)` 对应的许可依据，历史记录由已部署记录和 #275 运维审批证据核对后一次性导入。切换后由成功授权的发布或激活写入当前策略决定，与 ready 标识关联。后台只对匹配的既有引用读取 ready 快路，缺少记录时先按当前策略验证。新激活即使复用同一份 ready 字节，也须重新授权。回填不得用 `created_at` 推断许可。

### B.4 · 实现 PR 与验收矩阵

每个 PR 总变更 ≤500 行。B1 可先落库外校验，B2 接入两条发布路径，B3 准备存量清单，B4 接审计。完成回填并按相同策略发布全部副本后，再开启 B + D 新增的授权路径。

| PR | 文件和迁移 | 集成断言 |
| --- | --- | --- |
| B1 · 提取与决策 | `internal/skills/materializer.go`、新增 `internal/skills/license.go` 和 Go tests，必要时扩展 `internal/domain/config.go` 的内部 materialization 类型。无 DB 迁移。 | registry fixture 测直 pin、index/leaf 不一致只用 leaf、manifest 或层摘要不符、missing/partial/duplicate/malformed、显式 false、未知或复合 SPDX、授权/未授权仓库、精确审批错仓库/错 digest、热缓存与已撤条目。 |
| B2 · 统一授权发布 | 在 #275 之上修改 `internal/configbundle/registry/publisher.go`、`internal/api/revisions.go`、`internal/worker/config_reconciler.go`、`internal/config/config.go`、`cmd/control-plane/main.go`，同步 `docs/agent-config-revisions.md` / `docs/api-contract.md`。无 schema 或 codec 变更。 | 扩展 `integration/config_bundle_activation_test.go` / `config_activation_tck_test.go`，断言混合许可 revision 一项被拒即无构建/push/active 切换，400/503 区分及重试。ready 快路不能绕过新激活授权。后台重建走同一 policy。echo/flag-off 不发布。 |
| B3 · 存量兼容 | 新增 `control-plane/migrations/` ready 许可依据表，以来源区分历史审批和当前策略决定。接到 `internal/store/config_reconcile.go`、`internal/configbundle/registry/publisher.go` 和 `internal/worker/config_reconciler.go`。受控回填步骤写入运维文档。 | PG 测旧 pin 和匹配 ready 层可继续读取。旧 cache、新激活、新租户、丢失层后的重建均无法沿用历史例外。重新标注后的新 digest 正常切换。 |
| B4 · 审计 | 扩展 `internal/store/revisions.go` 的激活事务，在 `internal/api/revisions.go` 和 `internal/worker/config_reconciler.go` 记录策略结果，复用 `internal/store/audit.go`。无迁移。 | `integration/audit_events_test.go` 检查拒绝原因、运维覆盖来源、后台发布，以及重复操作仅一条成功审计且无敏感数据。 |

## 维护者待决项

| 决策 | 候选与取舍 | 推荐 |
| --- | --- | --- |
| A1 · 首版覆盖和存量限时 | ① 一次覆盖所有当前有 deadline 的非 subagent 请求，旧根的默认 1h 会生效。② 只覆盖升级后新提交，短期冲击小但存量仍占容量。③ 按生产者分期，便于长期异构 rollout，当前只有 `tenant` 可选。 | ①。先升级 claim 与结算后有界启用，保留 `NULL`。 |
| A2 · 结果未知的 shared 派发 | ① 和 dedicated 同样加持久 claim、复用 fenced replay，开发量较大。② 先只对能确认无派发或已有 submission ID 的行标记，部分 shared `queued` 继续等待。③ 维持现有收到回包后的尽力补偿，无法处理回包丢失。 | ①。shared 及存量接管是全量启用的前置。 |
| A3 · 对外 deadline 表示 | ① `failed` + 可选 `cancellation.reason`，维持旧 `failure`，callback 同字段。② `failed` + 改写 `failure.reason`，字段少但会覆盖现行 `aborted` 映射。③ `cancelled` 新状态，需 DB 和客户端一起升级。 | ①。前后端评审可选字段并对齐 SSE 与 callback。 |
| B1 · 权威声明载体 | ① B + D，manifest 级校验、无需改层。② A + D，包内随附，下载解包后才能判定。③ C + D，便于记录责任但依赖租户声明。 | ①，验证 selected leaf，以可信发布仓库为信任来源。 |
| B2 · SPDX 与运维覆盖 | ① v1 单一 allowlist ID，精确覆盖只用于完全无元数据的审批包。② 首版即支持 SPDX 表达式求值并处理各分支义务。③ 所有 artifact 在 B 之外仍需逐 digest 运维审批，审核更集中但运维负担较高。 | ①，核准初始 ID 集合、可信仓库名单及审批记录要求。 |
| B3 · 存量许可迁移 | ① 延续已激活且已发布的层，新激活和新发布严格校验。② 升级时连历史 ready 层复用也立即拒绝，可能影响正在运行的 revision。③ 按旧 revision 永久放行，无法约束未来再发布。 | ①。启用前盘点在用 ready 内容、准备精确审批和重新发布清单。 |
