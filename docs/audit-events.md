# PostgreSQL 审计事件设计（#189）

状态为提案，文末记录维护者已决定的 D1–D5。租户查询见
[API 契约 §4](api-contract.md#proposed-tenant-audit-events-additive-189)。
已有 stdout 审计继续使用[原有事件、字段和级别](observability.md#2-audit-log)。

## Runtime 工具审计采集

控制面主动拉取按 submission 持久化的工具审计记录，见
[Runtime Protocol v2 §12](runtime-protocol-v2.md#12-proposed-tool-audit-collection-189)。
控制面通过已认证、已核对身份的 Actor binding 拉取。租户、Agent 和请求归属
由控制面自己的记录确定。Runtime 无需控制面凭据或指向控制面的出站访问。

- **记录来源。** 对声明能力并启用审计的 runtime，工具最终结算时将安全元数据写入
  可重放日志，或在同一个持久提交中写入重放所需的记录。稳定的工具结算身份防止
  重启和重放重复产生日志记录。该能力覆盖 adapter 用受控 fixture 验证过的工具。
  adapter 必须能恢复未写完的结算记录才能声明能力。已部署且未声明能力的 runtime
  继续原有流程，由控制面记录覆盖缺口。
- **休眠与 harvest。** 正常 suspend 调用 `prepare-sleep` 前，以及执行 harvest
  或正常退役前，控制面在已运行的 Actor 上先限时排空 journal 到当前高水位。
  排空结束或超时后 suspend 继续调用 `prepare-sleep`。读取或确认无法及时完成时，
  剩余条目跨 sleep/wake 持久保留。来源仍开放时，在正常唤醒后从已提交的序号续拉。
  `prepare-sleep` 对运行中 submission 的 `409` 沿用 v2 §4.7。控制面
  绝不为审计唤醒 Actor，遵循现有工具历史的休眠边界。
  [API 契约 §4](api-contract.md#new-request-tool-history) · [control-plane/internal/api/tools.go:36](https://github.com/ai-hermes/vela/blob/b170263d6ba362c4ae41e4042db80f07c23d7d60/control-plane/internal/api/tools.go#L36-L40)
- **交付与去重。** 控制面首次从 `after=0` 拉取，在首个 `200` 页的提交事务内登记
  `journalId`。之后每个 `200` 页（含空页）都在同一提交事务内核对已登记身份。
  不一致时不导入该页、不推进进度、不发 ACK，保留已导入前缀并以 `source_changed`
  收尾。核对通过后按连续序号追加审计（含已知缺口）并推进进度，提交后才向
  runtime 确认。来源键使用控制面保存的 request ID、绑定 ID、日志 ID 及序号，
  并由唯一约束去重。
  并发消费者以同一进度串行提交。事务失败从已提交的位置重读。确认丢失时重发，
  确认游标只会前进。Runtime 仅回收已确认的前缀，并保留当前来源的日志身份、
  进度和防重放所需的状态。
- **暂时失败。** Runtime 从持久结算记录重试写入，待写记录处理完成前保留
  未结束标记。Runtime 不提供 metrics 端点，故拉取响应携带每个 journal
  的 `writeFailures`。只有已持久化的计数单调不减。进程崩溃前未落盘的增量
  可能丢失，重启后统计可能少计。控制面持久保存每个 `journalId` 的最高
  已观测值和累计增量，重复或乱序页面不重复计数，新的日志身份从自己的累计值
  计入增量。控制面据此暴露 `vela_audit_write_failures_total{stage="runtime_journal"}`，
  PG 链写入和 outbox 写入失败分别计入 `ledger` 和 `control_outbox`。
  建议对所有 stage 告警 `increase(vela_audit_write_failures_total[5m]) > 0`。
  Runtime 无法保存计数时另输出无敏感字段的结构化错误，由运行日志监控告警。
  PG 写入失败时控制面从已提交进度重试，runtime 保留未确认记录。
- **挂起告警。** 控制面从部署环境变量 `CONTROL_AUDIT_COLLECTION_WARN_AFTER`
  读取正时长阈值，默认 `24h`。开放来源因休眠或暂时不可读而连续无法推进采集的
  时长达到阈值时告警。Actor 仍可恢复且 request 在等审批或外部事件时，告警和
  采集期限耗尽均保留来源，等正常唤醒后续拉。控制面不为审计唤醒 Actor。
- **收尾。** 采集期限由控制面环境变量 `CONTROL_AUDIT_COLLECTION_DEADLINE` 配置，
  取正时长，默认 `15m`，与 `CONTROL_AUDIT_COLLECTION_WARN_AFTER` 独立。
  控制面在 request 进入终态、Actor 确认退役或永久丢失、harvest 确认永久失败
  三类情况中首次发生任一项时起算并持久化截止时间。暂时 harvest 失败继续重试。
  Actor 退役时立即起算尚未开始的期限，期限耗尽且仍未读完就关闭该退役来源，
  无需等待 request 解除挂起或进入终态。
  确认 Actor 退役或永久丢失一律用 `source_lost`。其余来源因 request 终态或
  harvest 永久失败收尾时用 `not_collected`。
  控制面每个来源只追加一条收尾 `tool.audit_gap` 并告警，保存最后已导入序号
  及已知的缺口边界，与关闭标记原子提交。PG 暂不可用时重试同一收尾操作。
  关闭后保留已导入前缀，停止拉取该来源。紧急停止随时可执行。控制面收到日志身份
  或进度冲突时，按 v2 §12 核对已登记的 `journalId` 和已提交进度。日志身份变化用
  `source_changed`，身份相同但高水位回退到已提交进度之前等不可恢复缺口用
  `journal_gap`。身份相同且高水位不低于已提交进度时，从已提交进度重读。
  Actor 已唤醒并通过身份核对后，对已登记来源的 GET 或 ACK 若返回未知 submission
  的 `404`，统一以 `journal_gap` 收尾并保留已导入前缀。
- **容量缺口。** 拉取使用 `capacity`/`retained` 报压力，并用
  `droppedSinceSeq`/`droppedCount` 报可定位的丢弃区间。同一成功响应既能
  预警，又能定位后续续拉位置。每个区间以 `capacity_exhausted` 写入
  `tool.audit_gap` 并告警。工具照常执行，腾出空间后继续记录。
  进度到达 `finalSeq` 才结束读取。有已知缺口的来源标为有缺口，
  其余已读到 `finalSeq` 的来源标为完整。

现有工具历史不能作为独立 journal。其每个会话最多保留 1024 条索引，且
`safePersist` 捕获错误后会静默丢弃记录。控制面 harvest/suspend 快照另有
条数和字节上限，也没有持久确认。
[runtime/src/tool-audit.ts:66](https://github.com/ai-hermes/vela/blob/b170263d6ba362c4ae41e4042db80f07c23d7d60/runtime/src/tool-audit.ts#L66) · [runtime/src/tool-audit.ts:638](https://github.com/ai-hermes/vela/blob/b170263d6ba362c4ae41e4042db80f07c23d7d60/runtime/src/tool-audit.ts#L638-L639)

现有 `POST /v1/events` 是租户外部事件等待入口，`progress` SSE 是不可重放快照，
两条链路继续保留其原有语义。

LangGraph server 与 TypeScript runtime 均默认关闭工具审计。设置
`VELA_TOOL_AUDIT_ENABLED=1` 后，两者均写入工具审计 journal，只收录 `AUDITED_TOOLS` 中的已注册工具
（`read`、`write`、`edit`、`bash`、`codemode`、`tool_search` 和仅供
测试或演示的 `echo`）。MCP 即使出现在现有工具历史中也不进入首版 journal。
[runtime/src/tool-audit.ts:82](https://github.com/ai-hermes/vela/blob/b170263d6ba362c4ae41e4042db80f07c23d7d60/runtime/src/tool-audit.ts#L82-L90) · [runtime/src/tool-audit.ts:711](https://github.com/ai-hermes/vela/blob/b170263d6ba362c4ae41e4042db80f07c23d7d60/runtime/src/tool-audit.ts#L711-L712)

| Adapter | `AUDITED_TOOLS` | MCP |
| --- | --- | --- |
| `pi-durable` | 纳入 | 不纳入 |
| `openai-agents` | 纳入 | 不纳入 |
| `langgraph` | 纳入 | 不纳入 |

## 控制面事件与持久化

启用时持久化以下事件及其已鉴权、可归属的有效尝试结果。关闭时继续输出原有
stdout 审计。建议从部署级默认关闭开始，仅对启用后的操作采集。

控制面在操作或决策形成结果时记录 `occurredAt`，写入 outbox 后重试沿用原值。
`occurredAt` 随证据写入 `attrs` 并纳入哈希，租户 API 将它投影为顶层时间。
`createdAt` 表示最终追加时间，仍用于分页。工具结算用 runtime 的
`endedAt` 生成 `occurredAt`，未知时两字段均为 `null`。缺口事件用检测时间。

- **紧急终止。** 租户级 `tenant.suspend` / `tenant.resume`、全局级
  `global.suspend` / `global.resume`、实际 `aggregate.emergency_stop`
  尝试，以及紧急 `aggregate.reset`（`force_reset`）。包含失败及可归属的
  恢复尝试。全局切换追加到独立平台链，由运营侧查验。受影响租户的后续 Actor
  停止结果归各自租户链。有效的重复管理员尝试各自记录。同一 worker 尝试的
  存储重试只持久化一次。
- **租户配额与 revision。** `tenant_quota.update`、`config_revision.activate`
  使用操作自身的持久变更点，保留成功和可归属的失败结果。
- **拒绝 revision。** `config_revision.reject` 在管理员 POST `…/config-revisions/:revisionId/reject`
  调用 `RejectConfigRevision` 将 `draft` 或 `pending_approval` 改为 `rejected` 时记成功。
  内部证据保留 `agentId`、`revisionId`、`beforeStatus`、`afterStatus` 和
  `reason_length`。成功和可归属的失败均记录拒绝理由的 UTF-8 字节数，未填或为空时记 `0`。
- **归档 revision。** `config_revision.archive` 在管理员 POST `…/config-revisions/:revisionId/archive`
  调用 `ArchiveConfigRevision` 将非归档版本改为 `archived` 时记成功。内部证据保留
  `agentId`、`revisionId`、`beforeStatus` 和 `afterStatus`。激活时自动归档旧版本
  属于同一次切换，不另记管理员归档尝试。路由与状态见 [revision 生命周期 §3](agent-config-revisions.md#3-生命周期审批主体与事务)。
- **Agent 运行预算。** `agent.run_budget.update` 在管理员 POST `…/config-revisions/:revisionId/activate`
  （`ActivateConfigRevision`，含恢复后的激活）或上述显式归档 active 版本时，
  在同一事务内比较切换前后 active 版本的 `config.runBudget`，仅生效预算改变时记成功。
  内部证据保留 `agentId`、操作目标 `revisionId`、`beforeRunBudget`、`afterRunBudget`。
  无 active 版本或未启用预算记为 `null`。按 [运行预算 #186](run-budget.md) 补齐
  `minOutputTokens`（1）和 `onExhausted`（`fail`），未设限的 `maxTokens`、
  `maxCostNanoUsd` 省略。创建草稿、恢复复制、租户提交时收紧上限和运行中续批
  均不改变 Agent 生效预算。预算值仅供内部查验。成功时另存租户可见的 `changeType`
  和 `changedFields`，按上述规范化结果比较，字段名按 `maxTokens`、`maxCostNanoUsd`、
  `minOutputTokens`、`onExhausted` 的顺序列出。
  - `null` → 对象记 `enabled`，对象 → `null` 记 `disabled`。两种情况均列出对象侧
    的全部生效字段，包含补齐的默认字段，省略未设限的维度。例如从 `null` 切换到
    `{"maxTokens":100}` 或反向切换，均列出 `["maxTokens","minOutputTokens","onExhausted"]`。
  - 两侧均为对象且不同时记 `changed`，只列出新增、移除或值改变的字段。
    两侧相同（含均为 `null` 或仅显式写出默认值）时不记预算变更事件。
- **Policy 决策。** `request.policy` 记录 allow、deny、pending 及 hook 失败。
  异步 `policy.decision.resolve` 记录对应的最终决议。记录决策及其结果，
  包含无业务状态变更的 deny 和 fail-closed 路径。

`request.policy` 的 `decision` 和 `result` 沿用现有审计映射。

| 阶段和结果 | `decision` | `result` |
| --- | --- | --- |
| Hook allow / pending | `allow` / `pending` | `success` |
| Hook 明确拒绝 | `deny` | `denied` |
| Hook 报错、超时或无效决定，按 fail-closed 处理 | `deny` | `failure` |
| 等待决议后，worker 成功排队继续执行 / 继续执行失败并结算 | `allow` | `success` / `failure` |
| 等待决议后，worker 按拒绝结算（含超时拒绝） | `deny` | `denied` |

[control-plane/internal/api/policy.go:485](https://github.com/ai-hermes/vela/blob/b170263d6ba362c4ae41e4042db80f07c23d7d60/control-plane/internal/api/policy.go#L470-L490) · [control-plane/internal/api/policy.go:501](https://github.com/ai-hermes/vela/blob/b170263d6ba362c4ae41e4042db80f07c23d7d60/control-plane/internal/api/policy.go#L494-L502) · [control-plane/internal/worker/policy.go:79](https://github.com/ai-hermes/vela/blob/b170263d6ba362c4ae41e4042db80f07c23d7d60/control-plane/internal/worker/policy.go#L63-L92) · [control-plane/internal/worker/policy.go:119](https://github.com/ai-hermes/vela/blob/b170263d6ba362c4ae41e4042db80f07c23d7d60/control-plane/internal/worker/policy.go#L116-L142)

`policy.decision.resolve` 记录通过验证的回调结果。首次成功决议记为 `success`
（HTTP `200`），重复决议记为 `denied`（HTTP `409`，原因 `already_resolved`）。
通过 hook 签名校验且决议合法后，`ResolvePolicyDecision` 返回 `pgx.ErrNoRows` 导致
HTTP `404`，或其他存储错误导致 HTTP `503` 时，均记为 `failure`。
这些结果保留已验证回调的 `decision`。重复和失败决议通过已鉴权回调对应的 wait
记录反查，以 `wait.TenantID` 归属租户。无法通过 wait 确认租户的尝试不写入
租户链，验签前的不可用分支沿用运行诊断。验签后因无效 JSON 或不合法决议
返回的 `400` 不写入审计。

签名有效的 `tool.call` 回调若传入 `require_approval`，首次以 `deny` 结算且返回
`200` 时仅写一条 `policy.decision.resolve`，其 `decision` 为 `deny`、`result` 为
`success`，证据 `reason` 为固定码 `policy_invalid_response`。此分支不写额外的
`request.policy`，同类回调返回 `409` 时不新增审计事件。
[control-plane/internal/api/policy.go:807](https://github.com/ai-hermes/vela/blob/b170263d6ba362c4ae41e4042db80f07c23d7d60/control-plane/internal/api/policy.go#L806-L842) · [control-plane/internal/api/policy.go:886](https://github.com/ai-hermes/vela/blob/b170263d6ba362c4ae41e4042db80f07c23d7d60/control-plane/internal/api/policy.go#L885-L907) · [control-plane/internal/api/policy.go:877](https://github.com/ai-hermes/vela/blob/b170263d6ba362c4ae41e4042db80f07c23d7d60/control-plane/internal/api/policy.go#L872-L883) · [control-plane/internal/api/policy.go:846](https://github.com/ai-hermes/vela/blob/b170263d6ba362c4ae41e4042db80f07c23d7d60/control-plane/internal/api/policy.go#L845-L869) · [control-plane/internal/api/policy.go:798](https://github.com/ai-hermes/vela/blob/b170263d6ba362c4ae41e4042db80f07c23d7d60/control-plane/internal/api/policy.go#L796-L842)

业务状态与审计 outbox 在同一 PG 事务提交，由可重试的消费者追加链。
无状态变更的 deny 和失败路径先用独立事务保存 outbox，再让结果生效。
不可与 PG 同事务提交的 Actor 删除操作先在持久 claim 中记录尝试身份，
再以同一身份结算。崩溃后结果不确定时，按既有恢复路径继续查验。紧急围栏
和删除流程无需等待消费者追平。outbox 写入失败告警并沿用既有失败处理，
保持策略 fail-closed 和安全围栏语义。重试按相同来源身份去重。链追加前
事件暂不可查询，监控 outbox 积压量和最老待处理记录的年龄。

## 持久化证据

链行保存完整的安全审计证据。对可归属的管理操作，`attrs` 保留管理员
principal（`admin_principal`）、限长且清洗过的 `reason`，以及存在时的 `key_id`。
`config_revision.reject` 是 `reason` 规则的例外，拒绝理由只记 `reason_length`，
原文和清洗后的文本均不写入审计证据。
这些字段及 `occurredAt` 都纳入行哈希。清洗原因时去除控制字符，遮蔽可识别
的凭据，无法安全保留的内容用固定脱敏值代替。原始工具参数或结果、路径、hook 正文、token、
API key 明文和错误正文不进入证据。现有 stdout 记录管理员与原因，
并用 key ID 关联凭据操作。

紧急操作和 Policy Hook 审计的自由文本原因仅保留清洗后的工单号，
其余使用固定值 `[REDACTED]`。系统生成的固定原因码可直接保留。
[control-plane/internal/api/emergency.go:67](https://github.com/ai-hermes/vela/blob/b170263d6ba362c4ae41e4042db80f07c23d7d60/control-plane/internal/api/emergency.go#L67-L68) · [control-plane/internal/provision/emergency.go:359](https://github.com/ai-hermes/vela/blob/b170263d6ba362c4ae41e4042db80f07c23d7d60/control-plane/internal/provision/emergency.go#L353-L359) · [control-plane/internal/api/registry.go:77](https://github.com/ai-hermes/vela/blob/b170263d6ba362c4ae41e4042db80f07c23d7d60/control-plane/internal/api/registry.go#L77)

上述拒绝、归档和运行预算变更均记入所属租户链，`actor` 固定为 `admin`，
凭据身份仅按上文写入内部 `admin_principal`。成功事件通过 `enqueueAdminAudit`
随业务事务写入 outbox。可归属的失败尝试用 `RecordAdminAuditFailure` 在独立事务
按对应事件名记 `failure`，保留已核实的标识和可用的变更前证据，拒绝操作另记
`reason_length`。失败时不填变更后值、`changeType` 或 `changedFields`。预算变更失败仅在能确认本次切换尝试改变预算时记录。
不得写入完整配置、未清洗的理由、凭据、本地路径或错误正文。

## 租户可见字段与分页

### Tenant visibility

只对已鉴权租户返回自己链上的下列投影。白名单在读取时生效，未知事件和
未列出的字段默认排除。
`actor` 表示发起者类别（`admin`、`tenant`、`system`、`runtime`），
省略凭据标识、管理员身份和底层 Actor 标识。全局切换只从受限的平台链查验。
下表中的字段只在操作获得对应值时出现，始终返回 `attrs` 对象。

| 事件 | `attrs` 允许字段 |
| --- | --- |
| `tenant.suspend`、`tenant.resume` | `affectedRequests`、`changed` |
| `aggregate.emergency_stop`、紧急 `aggregate.reset` | `agentId`、`aggregateId`、`action`（`stop`、`retry`、`force_reset`、`orphan_cleanup`）、`affectedRequests` |
| `tenant_quota.update` | `changedFields`（实际变更的 `maxConcurrent`、`rpm`、`dailyTokens` 字段名数组） |
| `config_revision.reject`、`config_revision.archive` | `agentId`、`revisionId` |
| `agent.run_budget.update` | `agentId`、`revisionId`、`changeType`（`enabled`、`disabled`、`changed`）、`changedFields`（实际变更的 `maxTokens`、`maxCostNanoUsd`、`minOutputTokens`、`onExhausted` 字段名数组） |
| `config_revision.activate` | `agentId`、`revisionId` |
| `config_revision.restore` | `agentId`、`revisionId`（生成副本时）、`restoredFrom` |
| `request.policy`、`policy.decision.resolve` | `requestId`（控制面 UUID）、`policyDecisionId`、`decision`（`allow`、`deny`、`pending`） |
| `tool.settled` | `requestId`（控制面 UUID）、`callId`、`name`（已注册工具名）、`endedAt`（RFC 3339 或 `null`）、`status`（v2 §12 枚举） |
| `tool.audit_gap` | `requestId`（控制面 UUID）、`reasonCode`（`unsupported`、`source_lost`、`not_collected`、`source_changed`、`journal_gap`、`capacity_exhausted`） |

`aggregate.reset` 仅收录证据含 `forced:true` 的紧急恢复，投影为
`action:"force_reset"`。普通 reset 也使用同名 stdout 事件，本期审计链和
租户列表均不收录普通 reset。
[control-plane/internal/api/openapi.yaml:1806](https://github.com/ai-hermes/vela/blob/b170263d6ba362c4ae41e4042db80f07c23d7d60/control-plane/internal/api/openapi.yaml#L1805-L1808) · [control-plane/internal/provision/provision.go:1017](https://github.com/ai-hermes/vela/blob/b170263d6ba362c4ae41e4042db80f07c23d7d60/control-plane/internal/provision/provision.go#L1017-L1047)

租户列表省略持久化的管理员 principal、`reason`、`key_id`、诊断标识和
链校验字段。`callId` 使用 adapter 生成或验证过的标识。若来源由用户数据
构造，使用不透明关联值。

### 分页与关闭状态

列表沿用 [API 契约 §5](api-contract.md#5-pagination) 的降序 keyset，并额外
要求租户可见的游标锚点仍在在线表内。验证锚点和读取下一页使用同一读快照。
链按序追加，在链头锁内分配严格前进的 `createdAt`（同一时间或时钟回拨时
使用上一条时间加 1 微秒），新行排在已发出的游标之前。首版归档保留在线行，
锚点因保留期限失效的 `400` 为后续在线移出预留。无效锚点仍返回 `400`。
功能关闭时，认证成功后返回
`503 {"error":"audit events are disabled"}`，启用但无记录时返回空 `items`。

## 哈希链、验证与保留

- 在新 migration 建 `audit_events(id, tenant_id, event, result, actor, attrs, created_at, prev_hash, hash)`。
  每租户一条链，平台事件使用 `tenant_id IS NULL` 的独立链。事务锁定持久链头，
  写事件并推进链头。业务运行角色仅能通过受限追加入口写事件并读取授权范围，
  数据库权限禁止其 `UPDATE`、`DELETE`、`TRUNCATE`，另加触发器拒绝
  普通更新和删除。触发器测试用仍拥有相应 DML 权限的角色单独验证。
- 推荐规则 `sha256(prev_hash || canonical(row))`，前缀是 32 字节原始摘要，
  链首用 32 个零字节。canonical 为 RFC 8785 JCS 编码的 UTF-8，对象键固定为
  `id, tenant_id, event, result, actor, attrs, created_at`（JCS 排序），含 null 字段。
  UUID 小写，时间使用 UTC 固定六位小数的 RFC 3339。attrs 中超出 JSON 安全整数
  范围的业务整型用十进制字符串。写端和离线工具共享固定测试向量。
- 离线工具按链和时间升序从导出的行重算所有摘要，检查首锚、序列、前向引用和
  末尾摘要，与独立保存的可信清单核对。等长内容改写、中间删行和末尾截断都能被
  相应检查发现。只有锚定的范围能抵抗拥有数据库所有者权限的攻击者重写整段。
- 首版保留全部在线记录，按段将已提交的连续记录导出到受限且不可变的归档。
  每段清单包含租户或平台链身份、规则版本、首尾 ID、行数、前导和尾部摘要。
  清单在 PG 之外留存并签名。恢复时验证清单签名与归档段，再用归档尾摘要
  接上在线段。在线移出需另行评审。
- 在线尾部每条链的链头也要定期签名并存到 PG 之外，记录链身份、头行 ID、
  哈希、签名时间和签名键 ID。离线校验将在线段核对到最近的可信链头。
  最近一次签名之后追加的后缀还没有外部锚。

## 可测验收断言

跨进程用例使用同一个持久存储重启。OpenAI Agents 使用同一 `VELA_STATE_DIR`
文件 store，pi-durable 使用同一 PostgreSQL schema。Park 用例复用现有
`VELA_DURABLE_PENDING=1` 和 `VELA_APPROVAL_TOOLS=bash` fixture。
[tck/lib/runtime-process.mjs:122](https://github.com/ai-hermes/vela/blob/b170263d6ba362c4ae41e4042db80f07c23d7d60/tck/lib/runtime-process.mjs#L122-L129) · [tck/test/suspend.test.mjs:77](https://github.com/ai-hermes/vela/blob/b170263d6ba362c4ae41e4042db80f07c23d7d60/tck/test/suspend.test.mjs#L77-L80)

以下开关供后续实现的本地测试 fixture 使用。Runtime 与现有 `VELA_TEST_HOLD`
一样从传入的环境变量读取并校验 `VELA_TEST_*`。这些开关不影响 capabilities，
不属于 §12 wire，部署时禁止设置。
[runtime/src/adapters/pi-durable/adapter.ts:36](https://github.com/ai-hermes/vela/blob/b170263d6ba362c4ae41e4042db80f07c23d7d60/runtime/src/adapters/pi-durable/adapter.ts#L35-L39)

| 测试开关 | 注入行为 |
| --- | --- |
| `VELA_TEST_AUDIT_FAULT=fail_next_write` | 让下一次 journal 写入失败一次，随后允许重试和持久化计数。 |
| `VELA_TEST_AUDIT_FAULT=crash_before_failure_flush` | 制造一次写入失败并在计数持久化前终止进程。用同一存储关闭注入后重启。 |
| `VELA_TEST_AUDIT_JOURNAL_CAP=1` | fixture 把每个 journal 的可保留事件上限设为一条，用来稳定触发容量缺口。 |

| 验证层 | 场景与断言 |
| --- | --- |
| Runtime TCK · 分页与确认 | 对同一 submission 触发两次确定性的工具结算，按 `limit=1` 拉取。断言序号连续、同页重读一致、日志 ID 稳定，只含白名单字段，`name`、`endedAt` 和状态到结果的映射符合 §12。未结算的 `pending`、`running`、`sleeping`、`waiting` 不分配序号，暂停结算时 `finalSeq` 为空，持久结算后等于最终序号。确认幂等，越过末尾、错误日志 ID 和跨 submission 确认被拒绝。确认第一条后第二条仍可拉取。 |
| Runtime TCK · 结算与冲突 | 断言可恢复的 `interrupted` 或 `unavailable` 不分配序号，只有无法恢复的最终结算才写入。验证 §12 的三个 `409` 错误体。身份不匹配返回当前 `journalId`，GET 或 ACK 序号超出尾部时返回当前 `journalId` 和 `highWatermark`。 |
| Runtime TCK · 跨进程休眠 | Mock 先让一个已收录工具结算并读取其日志但暂不确认，再让下一次 `bash` 调用停在审批 park。运行中 `prepare-sleep` 返回 `409`，进入 park 后返回 `200`。对同一持久存储重启进程并 `wake`，从最后已确认的序号续拉，断言未确认的 `journalId`、序号、内容和累计失败计数仍在，再确认并注入审批结果。 |
| Runtime TCK · 鉴权与兼容 | 无凭据的新增端点请求返回 `401`。本地 fixture 启动 runtime 时不提供控制面地址或凭据，仍能执行工具并拉取日志。v1 tools、SSE、cancel 和外部事件等待的既有用例继续通过。 |
| 控制面采集集成 | 能力缺席时不请求新端点。对已启动的 Actor 先排空再调用 `prepare-sleep`，忙碌时仍收到 `409`。排空超时后，未确认记录在正常唤醒后可拉取，采集器本身不唤醒 Actor。 |
| Runtime TCK · 容量与故障 | 上限为一条时读取序号 1 暂不确认，断言 `capacity=retained="1"`。下一次工具照常结算，返回 `droppedSinceSeq="2"`、`droppedCount="1"`。确认至 2 后腾出空间，按 `after=2` 可读序号 3，终态 `finalSeq="3"`。单次注入失败并重试后能读到计数增量。计数刷盘前重启时保留原持久值，未落盘的增量可丢失。 |
| 控制面告警与收尾 | 为 `CONTROL_AUDIT_COLLECTION_WARN_AFTER` 和 `CONTROL_AUDIT_COLLECTION_DEADLINE` 分别设置不同的短时长，验证两者独立。可恢复 Actor 因审批或事件挂起达到告警阈值时只告警，正常唤醒后仍读到新结算。暂时 harvest 失败继续重试。Actor 未丢失时，request 终态或 harvest 永久失败导致的未收完来源逾期记一次 `not_collected`。仍挂起的 request 遇 Actor 退役当即开始计时，期限到后记一次 `source_lost`。两类收尾均保留已导入前缀，无审计唤醒。 |
| 控制面日志身份 | 首个 `200` 页登记 `journalId`。替换存储后，当新日志高水位不低于旧进度时，GET 返回新身份的 `200` 页，断言整页未导入、未 ACK，保留原前缀，仅记一次 `source_changed`。新高水位低于旧进度时通过 `409` 得到相同收尾结果。 |
| 控制面序号冲突 | 同身份回滚到已提交进度之前，或已提交游标在回收边界之前，记 `journal_gap`。同身份的过期冲突响应未显示回滚时，从已提交进度重读。Actor 已正常唤醒并通过身份核对，但存储清空导致已登记来源的 GET 或 ACK 返回未知 submission 的 `404` 时，也只记一次 `journal_gap`。保留已导入前缀。容量缺口独立记 `capacity_exhausted`，带缺口的来源不会标为完整。 |
| 故障注入集成 | 重读、乱序和同存储重启后只将 `writeFailures` 新增的持久差值计入指标。注入 PG 提交失败时进度不上移、无确认且指标递增。中断确认后重试仍只有一条链记录。暂停 outbox 消费者时业务状态与 outbox 仍原子提交，恢复后每个来源事件只追加一次。 |
| 控制面回调集成 | 已验证的回调首次成功返回 `200` 并记 `success`，重复返回 `409` 并记 `denied`。决议合法时注入 `pgx.ErrNoRows` 或其他存储错误，分别返回 `404` 或 `503`，outbox 可用时均记 `failure`。事件归属 wait 的租户。无法确认租户、验签前的 `503` 或验签后校验不通过的 `400` 均不写入租户链。 |
| 控制面 API 集成 | 执行租户紧急暂停和实际停止、配额变更、revision 激活及 policy 的 allow、明确 deny、pending、fail-closed 和回调，断言 `decision` 与 `result` 的组合。outbox 排空后本租户在 `items` 读到预期事件及 `occurredAt`，`createdAt` 为追加时间。强制 reset 投影为 `action:"force_reset"`，普通 reset 不出现。另一租户读不到这些行，admin 凭据返回 `401`，全局切换出现在平台链。跨租户和无效游标统一 `400`，保留期限导致的过期分支留待在线移出。关闭后认证成功返回约定的 `503`。翻页间追加新事件，原遍历无重复或跳项。 |
| PG 与离线工具 | 持久化的管理员 principal、清洗后的原因和适用的 key ID 可离线查验，租户投影只给 actor 类别且省略证据标识。注入的凭据、工具输入和 hook 正文均不进入归档或列表。普通运行角色无法 UPDATE、DELETE 或 TRUNCATE，具备 DML 的测试角色也触发更新/删除防护。并发追加同租户链无分叉、跨租户链独立。验证器接受签名清单、在线链头签名及完整链，拒绝伪造签名、数据改写、删行、重排及相对可信链头的截断。 |

Runtime TCK 经 HTTP 验证 Runtime Protocol。租户列表、数据库约束、outbox 和
监控由控制面集成测试验证，两类断言均为后续实现的验收条件。

## Decisions

- **已决定 D1 · 工具覆盖与容量。** 采用可确认的独立 journal。设置
  `VELA_TOOL_AUDIT_ENABLED=1` 后，覆盖 `pi-durable`、`openai-agents` 和
  `langgraph` 的 `AUDITED_TOOLS`。容量耗尽时维持工具可用，
  记录 `tool.audit_gap` 并告警，不做背压。
- **已决定 D2 · 租户可见范围。** 租户按字段白名单投影，`actor` 只给类别。
  持久行保留完整的安全 attrs 并纳入哈希。
- **已决定 D3 · 列表契约。** 使用 §5 keyset 和 `items` 响应键。为未来
  在线移出导致的锚点过期预留 `400`。关闭时认证成功后返回
  `503 {"error":"audit events are disabled"}`。
  - **过滤子项。** 首版定义 `limit` 和 `cursor`。按 `event`、`requestId` 和
    时间范围过滤列入后续增量，不改变已决定的分页及关闭行为。
- **已决定 D4 · 保留与归档。** 首版不在线清除。分段导出到不可变归档，清单在
  PG 之外留存并签名。在线链头也定期签名并在 PG 之外保存。在线移出另行评审。
- **已决定 D5 · 控制面故障。** 业务状态与 outbox 同事务提交。无状态变更的
  deny/失败使用独立事务先写 outbox，再让结果生效。紧急围栏无需等待消费者
  追平。监控 outbox 积压和最老待处理记录的年龄。
