# PostgreSQL 审计事件设计（#189）

状态为提案。本文描述推荐行为，尚待文末 D1–D5 决定。租户查询见
[API 契约 §4](api-contract.md#proposed-tenant-audit-events-additive-189)。
已有 stdout 审计继续使用[原有事件、字段和级别](observability.md#2-audit-log)。

## Runtime 工具审计采集

推荐由控制面主动拉取按 submission 持久化的工具审计记录，见
[Runtime Protocol v2 §12](runtime-protocol-v2.md#12-tool-audit-collection-189-proposal)。
控制面通过已认证、已核对身份的 Actor binding 拉取。租户、Agent 和请求归属
由控制面自己的记录确定。Runtime 无需控制面凭据或指向控制面的出站访问。

- **记录来源。** 对声明能力并启用审计的 runtime，工具最终结算时将安全元数据写入
  可重放日志，或在同一个持久提交中写入重放所需的记录。稳定的工具结算身份防止
  重启和重放重复产生日志记录。该能力覆盖 adapter 用受控 fixture 验证过的工具。
  adapter 必须能恢复未写完的结算记录才能声明能力。控制面持续拉取，也在正常
  Actor 退役前尽力排空。已部署且未声明能力的 runtime 继续原有流程，并记录覆盖缺口。
- **交付与去重。** 每个已登记的来源按连续序号消费。控制面在同一 PG 事务中追加
  审计、记录来源身份并推进进度，提交后才向 runtime 确认。来源键使用控制面保存的
  request ID、绑定 ID、runtime 持久日志 ID 及序号，并由唯一约束去重。
  并发消费者以同一进度串行提交。事务失败从已提交的位置重读。确认丢失时重发，
  确认游标只会前进。Runtime 仅回收已确认的前缀，并保留当前来源的日志身份、
  进度和防重放所需的状态。
- **暂时失败。** Runtime 本地写入失败以结构化错误和可采集计数暴露，从持久
  结算记录重试，并在待写记录处理完成前保留未结束标记。PG 写入失败由控制面重试，
  期间保留未确认记录。两端均增加 `vela_audit_write_failures_total{stage}`
  （`runtime_journal`、`ledger` 或 `control_outbox`），告警建议对所有
  stage 使用 `increase(vela_audit_write_failures_total[5m]) > 0`。指标只用固定
  stage 标签。外部采集覆盖 runtime 计数和错误日志，
  包括进程可能在下一次指标抓取之前退出的情形。告警不记录参数、输出或凭据。
- **无法补回。** 已开启采集的 submission 遇到永久 Actor 丢失、日志身份变化、
  不可重读的序号或不可恢复的本地持久化失败时，保留已导入前缀，报覆盖缺口并告警。
  PG 恢复后追加去重的 `tool.audit_gap`，附已确认可用的导入边界及固定原因码。
  控制面仅在已导入 runtime 声明的最终序号后标记完整。容量逼近上限时提前告警。
  D1 决定容量耗尽后是维持工具可用并报告缺口，还是为未开始的工具启用背压。
  紧急停止可立即执行。源在确认前永久毁损时，系统能证明已导入范围和已知缺口，
  无法恢复缺失的工具记录。

备选是复用现有控制面 harvest/suspend 对 `GET /submissions/:id/tools` 的拉取。
它无需新增 runtime wire，适合可接受有限覆盖的首版。工具历史的 1024 条保留窗口、
快照条数/字节上限、不可用状态和缺少持久确认只能支持尽力采集。若采用该方案，
快照截断或不可用必须记录覆盖缺口，跳过的本地写入仍需显式告警。
现有 `POST /v1/events` 是租户外部事件等待入口，`progress` SSE 是不可重放快照，
两条链路继续保留其原有语义。

## 控制面事件与持久化

启用时持久化以下事件及其已鉴权、可归属的有效尝试结果。关闭时继续输出原有
stdout 审计。建议从部署级默认关闭开始，仅对启用后的操作采集。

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

推荐复用操作的 PG 事务，原子保存业务状态和审计 outbox，
由可重试的消费者追加链。无状态变更的决策或失败尝试用独立事务保存 outbox，
在允许结果生效前确保记录已持久化。不可与 PG 同事务提交的 Actor 删除操作，
先在持久 claim 中记录尝试身份，再以同一身份结算；若崩溃后结果不确定，
按既有恢复路径继续查验，保持尝试可追踪。紧急围栏和删除流程不等待 outbox
消费者追平。outbox 写入失败必须告警，重试按相同来源身份去重。
D5 决定审计独立故障时的语义。既有成功响应、策略 fail-closed 和安全围栏语义
是设计约束。若无法同时满足，需另行评审。

备选是在各业务事务直接追加链。可立即查询已提交事件，并省去消费者，但会把
每租户链头锁和哈希开销加到紧急处理、配额、revision 和 policy 路径上。
outbox 允许写入后短暂不可见，需监控最老待处理记录的年龄和积压量。

## 租户可见字段与分页

### Tenant visibility

推荐只对已鉴权租户返回自己链上的下列投影。未知事件和未列出的字段默认排除。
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
| `tool.settled` | `requestId`（控制面 UUID）、`callId`、`status`（固定枚举） |
| `tool.audit_gap` | `requestId`（控制面 UUID）、`reasonCode`（`unsupported`、`source_lost`、`source_changed`、`journal_gap`） |

列表和持久化均排除自由文本原因、错误详情、工具参数和结果、路径、hook
响应正文及 secret。诊断标识与链校验字段只供受限的离线归档流程使用。
推荐的 `callId` 来源是 adapter 生成或验证过的调用标识。以用户数据构造的标识必须
投影为不透明关联值。

D2 的备选是向租户增加可稳定关联的管理员假名、配额新值和受影响租户的
全局操作摘要。排障时能跨事件关联，代价是新增身份与全局操作的披露边界，
需要明确权限与投影字段。历史 stdout attrs 不作为响应 schema。

### 分页与关闭状态

推荐沿用 [API 契约 §5](api-contract.md#5-pagination) 的降序 keyset。
在租户可见数据上验证游标锚点并读取下一页，两步使用同一读快照。
链按序追加，在链头锁内分配严格前进的 `createdAt`（同一时间或时钟回拨时
使用上一条时间加 1 微秒），新行排在已发出的游标之前。归档后无法解析的
锚点按契约返回 `400`。备选是用签名的租户绑定游标封装排序键，
可在锚点归档后继续分页，但引入签名密钥生命周期与游标版本兼容。

功能关闭时推荐认证后返回明确的 `503`，使客户端区分功能关闭和没有记录。
备选 `200` 空页让客户端沿用正常渲染路径，也会掩盖覆盖状态。
备选 `404` 适合完全隐藏能力，客户端无法区分配置关闭和旧部署。
D3 同时审定页面形状、游标行为和关闭状态。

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
- 推荐首版不定时清除在线记录，定期导出已提交前缀到受限且不可变的归档。
  每段清单包含租户或平台链身份、规则版本、首尾 ID、行数、前导和尾部摘要，
  在 PG 之外为清单保留可信副本。恢复时先验归档段，再用归档尾摘要接上在线段。
  备选是在批准的在线窗口后仅移出已归档且验链成功的连续前缀，经专用运维路径
  进行，保留链头、已归档边界和去重进度。这样可控制在线容量，同时缩短 API
  可查询范围并让部分游标过期。D4 确定保留政策和归档证明要求。

## 可测验收断言

| 验证层 | 场景与断言 |
| --- | --- |
| Runtime TCK | 对同一 submission 触发两次确定性的工具结算，按 `limit=1` 拉取。序号连续，日志 ID 稳定，只含安全元数据。暂停结算时 `finalSeq` 为空，结算并持久化后等于最终序号。重复拉取同一区间得到相同记录，未确认记录跨同一存储的重启仍可拉取。确认幂等，越过末尾、错误日志 ID、跨 submission 确认都被拒绝。确认第一条后，第二条仍可拉取。 |
| Runtime TCK | 无凭据的新增端点请求返回 `401`。能力缺席时控制面 stub 不调用新端点，v1 tools、SSE、cancel 和外部事件等待用例继续通过。本地 fixture 启动 runtime 时不提供控制面地址或凭据，仍可执行工具并拉取完整日志。 |
| 故障注入集成 | 本地日志持久化暂时失败时出现 runtime 指标和告警事件，重试后记录可拉取，工具结果保持原语义。注入 PG 提交失败时进度不上移、无确认且指标递增。提交后中断确认再重试，只有一条链记录。永久丢失未导入的来源时保留已导入前缀，告警并记录 `tool.audit_gap`。让 outbox 消费者下线，操作与 outbox 仍原子提交，恢复后每个来源事件只追加一次。 |
| 控制面 API 集成 | 执行租户紧急暂停和实际停止、配额变更、revision 激活、policy allow/deny/pending 和回调。outbox 排空后，本租户能读预期事件、结果和投影。另一个租户读不到这些行，admin 凭据返回 `401`。全局切换出现在平台链，跨租户和无效游标统一 `400`，启用归档移出时过期游标也返回 `400`。功能关闭按 D3 返回约定响应。翻页间追加新事件，原遍历无重复或跳项。向管理员原因、hook 和工具输入注入秘密标记，确认列表和归档均不含标记。 |
| PG 与离线工具 | 应用角色的 UPDATE、DELETE 和 TRUNCATE 被拒绝。具有 DML 权限但无 DDL 权限的测试角色触发 UPDATE/DELETE 防护。并发追加同租户链无分叉、跨租户链独立。验证工具接受完整链和归档衔接，拒绝数据改写、删行、重排和相对可信末尾的截断。 |

Runtime TCK 经 HTTP 验证 Runtime Protocol。租户列表、数据库约束、outbox 和
监控由控制面集成测试验证，两类断言均为后续实现的验收条件。

## Pending decisions

- **待决定 D1 · 工具覆盖与容量。** 采用可确认的独立拉取日志，还是接受现有快照的
  尽力覆盖。选择前者时，确定首版 adapter/工具覆盖、日志容量及耗尽策略。推荐
  保持已开始工具的语义，容量耗尽时显式记录缺口并告警；前置背压需要单独批准。
- **待决定 D2 · 租户可见范围。** 采纳字段白名单和仅展示发起者类别，或批准具体
  管理员假名、配额值和全局操作摘要的披露。
- **待决定 D3 · 列表契约。** 审定响应形状、§5 游标及锚点过期行为、默认关闭
  时的 `503`。签名游标和关闭时返回 `200` 空页或 `404` 为备选。
- **待决定 D4 · 保留与归档。** 确定在线和归档期限、独立可信清单位置与签名要求、
  归档移出权限和执行窗口。推荐先完成不可变归档与验证，再引入在线移出。
- **待决定 D5 · 控制面故障。** 审定同事务 outbox、独立故障下的操作与告警语义
  及可见性延迟目标。推荐操作和 outbox 原子提交，紧急流程独立于链消费者。
  比较直接追加时对紧急处理延迟的影响。
