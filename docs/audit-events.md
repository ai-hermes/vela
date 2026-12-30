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
  剩余条目跨 sleep/wake 持久保留，待下一次正常唤醒后从已提交的序号续拉。
  `prepare-sleep` 对运行中 submission 的 `409` 沿用 v2 §4.7。控制面
  绝不为审计唤醒 Actor，遵循现有工具历史的休眠边界。
  [API 契约 §4](api-contract.md#new-request-tool-history) · [control-plane/internal/api/tools.go:36](https://github.com/ai-hermes/vela/blob/dc9b74694175c66ea404e8f20c69eef4d9e4cadd/control-plane/internal/api/tools.go#L36-L40)
- **交付与去重。** 每个已登记的来源按连续序号消费。控制面在同一 PG 事务中追加
  审计、记录来源身份并推进进度，提交后才向 runtime 确认。来源键使用控制面保存的
  request ID、绑定 ID、runtime 持久日志 ID 及序号，并由唯一约束去重。
  并发消费者以同一进度串行提交。事务失败从已提交的位置重读。确认丢失时重发，
  确认游标只会前进。Runtime 仅回收已确认的前缀，并保留当前来源的日志身份、
  进度和防重放所需的状态。
- **暂时失败。** Runtime 从持久结算记录重试写入，待写记录处理完成前保留
  未结束标记。Runtime 不提供 metrics 端点，故拉取响应携带每个 journal
  持久化的单调计数 `writeFailures`。控制面持久保存每个 `journalId` 的最高
  已观测值和累计增量，重复或乱序页面不重复计数，新的日志身份从自己的累计值
  计入增量。控制面据此暴露 `vela_audit_write_failures_total{stage="runtime_journal"}`，
  PG 链写入和 outbox 写入失败分别计入 `ledger` 和 `control_outbox`。
  建议对所有 stage 告警 `increase(vela_audit_write_failures_total[5m]) > 0`。
  Runtime 无法保存计数时另输出无敏感字段的结构化错误，由运行日志监控告警。
  PG 写入失败时控制面从已提交进度重试，runtime 保留未确认记录。
- **无法补回。** 已开启采集的 submission 遇到永久 Actor 丢失、日志身份变化、
  不可重读的序号或不可恢复的本地持久化失败时，保留已导入前缀，报覆盖缺口并告警。
  PG 恢复后追加去重的 `tool.audit_gap`，附已确认可用的导入边界及固定原因码。
  控制面仅在已导入 runtime 声明的最终序号后标记完整。容量逼近上限时提前告警。
  容量耗尽时工具照常可用，记录 `tool.audit_gap` 并告警，无工具背压。
  紧急停止可立即执行。源在确认前永久毁损时，系统能证明已导入范围和已知缺口，
  无法恢复缺失的工具记录。

现有工具历史不能作为独立 journal。其每个会话最多保留 1024 条索引，且
`safePersist` 捕获错误后会静默丢弃记录。控制面 harvest/suspend 快照另有
条数和字节上限，也没有持久确认。
[runtime/src/tool-audit.ts:66](https://github.com/ai-hermes/vela/blob/dc9b74694175c66ea404e8f20c69eef4d9e4cadd/runtime/src/tool-audit.ts#L66) · [runtime/src/tool-audit.ts:638](https://github.com/ai-hermes/vela/blob/dc9b74694175c66ea404e8f20c69eef4d9e4cadd/runtime/src/tool-audit.ts#L638-L639)

现有 `POST /v1/events` 是租户外部事件等待入口，`progress` SSE 是不可重放快照，
两条链路继续保留其原有语义。

首版只收录 `AUDITED_TOOLS` 中的已注册工具
（`read`、`write`、`edit`、`bash`、`codemode`、`tool_search` 和仅供
测试或演示的 `echo`）。MCP 即使出现在现有工具历史中也不进入首版 journal。
[runtime/src/tool-audit.ts:82](https://github.com/ai-hermes/vela/blob/dc9b74694175c66ea404e8f20c69eef4d9e4cadd/runtime/src/tool-audit.ts#L82-L90) · [runtime/src/tool-audit.ts:711](https://github.com/ai-hermes/vela/blob/dc9b74694175c66ea404e8f20c69eef4d9e4cadd/runtime/src/tool-audit.ts#L711-L712)

| Adapter | `AUDITED_TOOLS` | MCP |
| --- | --- | --- |
| `pi-durable` | 纳入 | 不纳入 |
| `openai-agents` | 纳入 | 不纳入 |
| `langgraph` | 不纳入 | 不纳入 |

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
- **Policy 决策。** `request.policy` 记录 allow、deny、pending 及 hook 失败。
  异步 `policy.decision.resolve` 记录对应的最终决议。记录决策及其结果，
  包含无业务状态变更的 deny 和 fail-closed 路径。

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
这些字段及 `occurredAt` 都纳入行哈希。清洗原因时去除控制字符，遮蔽可识别
的凭据，无法安全保留的内容用固定脱敏值代替。原始工具参数或结果、路径、hook 正文、token、
API key 明文和错误正文不进入证据。现有 stdout 记录管理员与原因，
并用 key ID 关联凭据操作。
[control-plane/internal/api/emergency.go:67](https://github.com/ai-hermes/vela/blob/dc9b74694175c66ea404e8f20c69eef4d9e4cadd/control-plane/internal/api/emergency.go#L67-L68) · [control-plane/internal/provision/emergency.go:359](https://github.com/ai-hermes/vela/blob/dc9b74694175c66ea404e8f20c69eef4d9e4cadd/control-plane/internal/provision/emergency.go#L353-L359) · [control-plane/internal/api/registry.go:77](https://github.com/ai-hermes/vela/blob/dc9b74694175c66ea404e8f20c69eef4d9e4cadd/control-plane/internal/api/registry.go#L77)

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
| `config_revision.activate` | `agentId`、`revisionId` |
| `request.policy`、`policy.decision.resolve` | `requestId`（控制面 UUID）、`policyDecisionId`、`decision`（`allow`、`deny`、`pending`） |
| `tool.settled` | `requestId`（控制面 UUID）、`callId`、`name`（已注册工具名）、`endedAt`（RFC 3339 或 `null`）、`status`（v2 §12 枚举） |
| `tool.audit_gap` | `requestId`（控制面 UUID）、`reasonCode`（`unsupported`、`source_lost`、`source_changed`、`journal_gap`） |

`aggregate.reset` 仅收录证据含 `forced:true` 的紧急恢复，投影为
`action:"force_reset"`。普通 reset 也使用同名 stdout 事件，本期审计链和
租户列表均不收录普通 reset。
[control-plane/internal/api/openapi.yaml:1806](https://github.com/ai-hermes/vela/blob/dc9b74694175c66ea404e8f20c69eef4d9e4cadd/control-plane/internal/api/openapi.yaml#L1805-L1808) · [control-plane/internal/provision/provision.go:1017](https://github.com/ai-hermes/vela/blob/dc9b74694175c66ea404e8f20c69eef4d9e4cadd/control-plane/internal/provision/provision.go#L1017-L1047)

租户列表省略持久化的管理员 principal、`reason`、`key_id`、诊断标识和
链校验字段。`callId` 使用 adapter 生成或验证过的标识。若来源由用户数据
构造，使用不透明关联值。

### 分页与关闭状态

列表沿用 [API 契约 §5](api-contract.md#5-pagination) 的降序 keyset，并额外
要求租户可见的游标锚点仍在在线表内。验证锚点和读取下一页使用同一读快照。
链按序追加，在链头锁内分配严格前进的 `createdAt`（同一时间或时钟回拨时
使用上一条时间加 1 微秒），新行排在已发出的游标之前。归档后无法解析的
锚点按契约返回 `400`。功能关闭时，认证成功后返回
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

## 可测验收断言

跨进程用例使用同一个持久存储重启。OpenAI Agents 使用同一 `VELA_STATE_DIR`
文件 store，pi-durable 使用同一 PostgreSQL schema。Park 用例复用现有
`VELA_DURABLE_PENDING=1` 和 `VELA_APPROVAL_TOOLS=bash` fixture。
[tck/lib/runtime-process.mjs:122](https://github.com/ai-hermes/vela/blob/dc9b74694175c66ea404e8f20c69eef4d9e4cadd/tck/lib/runtime-process.mjs#L122-L129) · [tck/test/suspend.test.mjs:77](https://github.com/ai-hermes/vela/blob/dc9b74694175c66ea404e8f20c69eef4d9e4cadd/tck/test/suspend.test.mjs#L77-L80)

| 验证层 | 场景与断言 |
| --- | --- |
| Runtime TCK · 分页与确认 | 对同一 submission 触发两次确定性的工具结算，按 `limit=1` 拉取。断言序号连续、同页重读一致、日志 ID 稳定，只含白名单字段，`name`、`endedAt` 和状态到结果的映射符合 §12。暂停结算时 `finalSeq` 为空，持久结算后等于最终序号。确认幂等，越过末尾、错误日志 ID 和跨 submission 确认被拒绝。确认第一条后第二条仍可拉取。 |
| Runtime TCK · 跨进程休眠 | Mock 先让一个已收录工具结算并读取其日志但暂不确认，再让下一次 `bash` 调用停在审批 park。运行中 `prepare-sleep` 返回 `409`，进入 park 后返回 `200`。对同一持久存储重启进程并 `wake`，从最后已确认的序号续拉，断言未确认的 `journalId`、序号、内容和累计失败计数仍在，再确认并注入审批结果。 |
| Runtime TCK · 鉴权与兼容 | 无凭据的新增端点请求返回 `401`。本地 fixture 启动 runtime 时不提供控制面地址或凭据，仍能执行工具并拉取日志。v1 tools、SSE、cancel 和外部事件等待的既有用例继续通过。 |
| 控制面采集集成 | 能力缺席时不请求新端点。对已启动的 Actor 先排空再调用 `prepare-sleep`，忙碌时仍收到 `409`。排空超时后，未确认记录在正常唤醒后可拉取，采集器本身不唤醒 Actor。 |
| 故障注入集成 | Runtime 暂时写入失败时，后续拉取返回递增的 `writeFailures`。重读、乱序和同存储重启后只按新增差值增加控制面指标并告警。注入 PG 提交失败时进度不上移、无确认且指标递增。中断确认后重试仍只有一条链记录。永久丢失来源或容量耗尽时保留已导入前缀、记录 `tool.audit_gap` 并告警，容量耗尽不阻塞工具。暂停 outbox 消费者时业务状态与 outbox 仍原子提交，恢复后每个来源事件只追加一次。 |
| 控制面 API 集成 | 执行租户紧急暂停和实际停止、配额变更、revision 激活、policy allow/deny/pending 和回调。outbox 排空后本租户在 `items` 读到预期事件及 `occurredAt`，`createdAt` 为稍后追加时间。强制 reset 投影为 `action:"force_reset"`，普通 reset 不出现。另一租户读不到这些行，admin 凭据返回 `401`，全局切换出现在平台链。跨租户、无效和过期游标统一 `400`，关闭后认证成功返回约定的 `503`。翻页间追加新事件，原遍历无重复或跳项。 |
| PG 与离线工具 | 持久化的管理员 principal、清洗后的原因和适用的 key ID 可离线查验，租户投影只给 actor 类别且省略证据标识。注入的凭据、工具输入和 hook 正文均不进入归档或列表。普通运行角色无法 UPDATE、DELETE 或 TRUNCATE，具备 DML 的测试角色也触发更新/删除防护。并发追加同租户链无分叉、跨租户链独立。验证器接受签名清单和完整链，拒绝伪造清单、数据改写、删行、重排及相对可信末尾的截断。 |

Runtime TCK 经 HTTP 验证 Runtime Protocol。租户列表、数据库约束、outbox 和
监控由控制面集成测试验证，两类断言均为后续实现的验收条件。

## Decisions

- **已决定 D1 · 工具覆盖与容量。** 采用可确认的独立 journal。首版覆盖
  pi-durable 和 openai-agents 的 `AUDITED_TOOLS`。容量耗尽时维持工具可用，
  记录 `tool.audit_gap` 并告警，不做背压。
- **已决定 D2 · 租户可见范围。** 租户按字段白名单投影，`actor` 只给类别。
  持久行保留完整的安全 attrs 并纳入哈希。
- **已决定 D3 · 列表契约。** 使用 §5 keyset 和 `items` 响应键。过期锚点
  返回 `400`。关闭时认证成功后返回 `503 {"error":"audit events are disabled"}`。
  - **过滤子项。** 首版定义 `limit` 和 `cursor`。按 `event`、`requestId` 和
    时间范围过滤列入后续增量，不改变已决定的分页及关闭行为。
- **已决定 D4 · 保留与归档。** 首版不在线清除。分段导出到不可变归档，清单在
  PG 之外留存并签名。在线移出另行评审。
- **已决定 D5 · 控制面故障。** 业务状态与 outbox 同事务提交。无状态变更的
  deny/失败使用独立事务先写 outbox，再让结果生效。紧急围栏无需等待消费者
  追平。监控 outbox 积压和最老待处理记录的年龄。
