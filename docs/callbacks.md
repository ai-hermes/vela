# 请求回调 callbackUrl（批次 5.2 设计）

状态：**设计稿，待实现**。决策见 §9（Q20，2026-12-23 人工拍板）。

本文定义控制面在请求状态变化时向租户 HTTPS 端点推送签名事件的机制：endpoint 登记、请求如何引用、
事件与报文、签名、出站安全、重试与死信、租户 API 与 Console。**只涉及控制面与租户 API**；runtime
协议（v1/v2）不变，runtime 依旧不感知回调（`docs/runtime-protocol-v2.md` 架构不变量）。

## 1. 目标与非目标

目标：

- 租户无需轮询即可获知请求终态，以及请求需要人工处理（审批、澄清）的时刻，从而在自己的产品里接审批。
- 投递**至少一次**，可观测、可重投；不因回调失败影响请求本身。
- 出站安全与 Policy Hook 同一基线（https、建连时 IP 校验、不跟随重定向、不走代理）。

非目标：

- exactly-once 或跨事件的全局顺序（§5.4）。
- 子 Agent 请求（`origin = "subagent"`）的回调；子请求只是父请求的内部步骤。
- 推送 prompt、答案全文、`pendingInputs[].arguments` 原文；回调只是通知，权威状态以
  `GET /v1/requests/:id` 为准。
- 每请求任意 URL（Q20 选项 A，已否决）；按 Agent 订阅推送（选项 C，已否决）。

## 2. Callback endpoint 登记

做法与 Policy Hook 一致：admin 按租户登记 endpoint，请求只能引用已登记的 URL。

新表 `callback_endpoints`（迁移 022）：

| 列 | 说明 |
| --- | --- |
| `id` | uuid |
| `tenant_id` | 必填 |
| `agent_id` | 可选；非空时只允许该 Agent 的请求引用 |
| `url` | 必填，**仅 `https://`**，≤2048，不允许 userinfo 与 fragment；同 `(tenant_id, url)` 唯一 |
| `enabled` | 默认 `true` |
| `events` | 订阅的事件子集，默认全部（§4）；空数组非法 |
| `timeout_ms` | 默认 `10000`，范围 `1000..30000` |
| `secret_ciphertext` / `secret_key_version` | 签名 secret 的 AES-256-GCM 密文，复用 Policy Hook 的密钥环（`CONTROL_POLICY_SECRET_KEY[_PREVIOUS/_VERSION]`，`docs/policy-hooks.md` §1.1）；API 永不返回、日志永不记录明文 |
| `created_at` / `updated_at` | |

admin API（`/admin/v1/tenants/:tenantId/callback-endpoints`）：`POST` 创建（`secret` 必填，1..512 字节）、
`GET` 列表/详情、`PATCH`（`enabled`/`events`/`timeoutMs`/`secret` 替换/`agentId`）、`DELETE`、
`POST /:id/test`（发送签名的 `callback.test` 事件，响应只含低基数安全字段，同 Policy Hook `/test`）。
未配置加密密钥时创建返回 `503 secret encryption unavailable`，已有 endpoint 的投递按
`secret_unavailable` 失败并进入重试（§6），与 Policy Hook 的可选密钥语义一致。

租户 API：`GET /v1/callback-endpoints` 只读列出本租户 endpoint（不含 secret），供客户端确认可用的
`callbackUrl`。

## 3. 请求引用

`POST /v1/agents/:agentId/requests` 的 body 增加可选 `callbackUrl`（additive）：

- 必须与本租户一个 `enabled` 的 endpoint 的 `url` **逐字节相等**，且该 endpoint 的 `agent_id` 为空或等于
  `:agentId`；否则 `400 {"error":"callback endpoint not registered"}`。不做前缀或规范化匹配。
- 落库为 `agent_requests.callback_endpoint_id`（迁移 022，可空）。之后 endpoint 改名、改 URL 不影响
  已提交请求；endpoint 删除时外键置空，未投递的事件按 §6.3 进死信。
- 幂等重放（同 `requestId`）以首次 admission 为准，后续请求体里的 `callbackUrl` 不比较、不覆盖
  （同决策 J 的处理方式）。
- 请求对象增加可选 `callbackUrl` 字段回显（list / detail / SSE）。
- 子请求不继承 `callbackUrl`。

## 4. 事件

| 事件 | 触发 | 去重键 |
| --- | --- | --- |
| `request.completed` | 请求进入 `completed` | `(request_id, event)` |
| `request.failed` | 请求进入 `failed`（含取消） | `(request_id, event)` |
| `request.waiting` | 出现一个**可人工处理**的 open wait（`submission_input` 且 pending `kind` ∈ `tool_approval` / `tool_recovery` / `clarification` / `custom`） | `(request_id, event, wait_id)` |
| `callback.test` | admin `/test` | 不入库 |

- `request.waiting` 每个新 wait 一条；同一 wait 因 runtime 拒绝而重开（Q12）不再重复推送。
  `subagent_call` / `event` / Policy `pending` 不产生 `request.waiting`，因为租户无法直接处理它们。
- 事件与触发它的状态变化**同事务**写入 outbox（§5.1），不存在「状态已变、事件丢失」。

## 5. 报文与投递

### 5.1 Outbox

新表 `callback_deliveries`（迁移 022）：`id`（uuid，即 delivery id）、`tenant_id`、`endpoint_id`、`request_id`、
`event`、`dedupe_key`（唯一）、`payload`（jsonb，≤64 KiB）、`status`（`pending|delivering|delivered|dead`）、
`attempts`、`next_attempt_at`、`lease_until`、`last_error`（低基数代码）、`last_status_code`、
`created_at`、`delivered_at`、`dead_at`。

结算（`SettleRequest`）与 wait 打开的事务里，按 `callback_endpoint_id` 非空且事件在订阅内时插入一行，
`ON CONFLICT (dedupe_key) DO NOTHING`。

### 5.2 报文

```jsonc
POST <url>
Content-Type: application/json
X-Vela-Event: request.waiting
X-Vela-Delivery-Id: 6f1c…           // 同一事件的所有重试保持不变，接收方以此去重
X-Vela-Endpoint-Id: 2b9e…
X-Vela-Timestamp: 1798013473
X-Vela-Signature: v1=<hex(HMAC-SHA256(secret, timestamp + "." + rawBody))>

{
  "id": "6f1c…",                     // = X-Vela-Delivery-Id
  "event": "request.waiting",
  "occurredAt": "2026-12-23T08:00:00Z",  // 状态变化的 DB 时间，不是本次发送时间
  "attempt": 1,
  "request": { /* 请求对象 list 形状：无 prompt、无 result、无 pendingInputs 原文 */ },
  "pendingInput": {                  // 仅 request.waiting
    "id": "pi_1", "kind": "tool_approval", "name": "bash",
    "summary": "…", "deadlineAt": "…"
  }
}
```

签名、时间戳与 Policy Hook 出站一致（`docs/policy-hooks.md` 出站请求头）：接收方应拒绝
`|now - timestamp| > 300s` 的请求。每次重试重新签名（新 timestamp），body 中只有 `attempt` 变化。

`request.completed` 的 `request` 对象额外携带结算事务内固化的 `producedArtifacts` 快照（与请求对象
同形的 `{artifact, ref}` 数组）。序列化载荷
超过 48 KiB 编码上限（数据库列上限 64 KiB）时，按既有降级顺序丢弃可选的 `producedArtifacts`；
快照仍保留在 `vela.request_produced_artifacts`，供终态 SSE 重放。

到期取消结算后，`request.failed` 在内嵌的 `request` 对象中携带
`cancellation: {"reason":"deadline_exceeded"}`，采用与租户 GET 和 SSE 相同的规则。
其余事件省略该字段。该值随结算载荷固化，重试和重驱动沿用原快照。

### 5.3 出站安全

复用 `internal/netguard` 与 Policy Hook 同一类受保护客户端：

- 只允许 `https`；建连时 IP 校验（`netguard.BlockedIP`），内网地址仅当 host 出现在
  `CONTROL_CALLBACK_ALLOWLIST`（逗号分隔 host / host:port）时放行，元数据地址与 NAT64/6to4 内嵌地址
  始终拒绝；
- 不跟随重定向（3xx 视为失败）、不继承代理环境变量；
- 单次超时 `timeout_ms`；响应体只读取并丢弃前 64 KiB。

### 5.4 语义

- **成功**：任意 `2xx`。
- **至少一次**：投递成功但 ack 丢失会重投，接收方必须按 `X-Vela-Delivery-Id` 幂等。
- **不保证顺序**：`request.waiting` 可能晚于 `request.completed` 到达；接收方以 `occurredAt` 与
  `GET /v1/requests/:id` 为准。
- 回调失败**永不**影响请求状态、不阻塞结算、不触发取消。

## 6. 重试与死信

### 6.1 投递循环

在 reconciler 进程内（与投递器、超时扫描同进程）运行：

1. 按 endpoint 逐个领取：先 `SELECT … FROM callback_endpoints … FOR NO KEY UPDATE SKIP LOCKED` 锁 endpoint 行（同一时刻仅一个副本为某 endpoint 领取；`FOR NO KEY UPDATE` 避免与提交/结算出站写持有的 `FOR KEY SHARE` 外键锁冲突），候选查询同时排除已达并发上限的 endpoint（in-flight 计数 `< cap`）以免占满候选名额导致后续 endpoint 饥饿，并按各 endpoint 最早到期投递的 `MIN(next_attempt_at)` 排序（同值以 `e.id` 确定性打破平局），使有更早到期工作的 endpoint 优先于新入队 endpoint，避免低 id endpoint 持续抢占有限候选名额；事务内读 in-flight（`status='delivering' AND lease_until > now()` 的行数），
   再领取至多 `cap - in-flight` 条到期行（`next_attempt_at <= now() AND (lease_until IS NULL OR lease_until < now())`，`FOR UPDATE SKIP LOCKED`），
   置 `status='delivering'`、`lease_until = now() + timeout + 30s`；多副本下并发上限全局生效。
2. 事务外发送；结果单独事务写回，写回只在 `lease_until` 仍为本次值时生效（栅栏，防止过期 lease 覆盖）。
3. 每个 endpoint 的并发上限 `CONTROL_CALLBACK_PER_ENDPOINT_CONCURRENCY`（默认 4），避免一个慢端点拖垮全部；发送按 endpoint 各自进行，慢端点不阻塞其它 endpoint 的领取与发送。

### 6.2 退避

失败后 `attempts++`，`next_attempt_at` 依次为 1m、5m、30m、2h、6h、12h（加 ±10% 抖动），总计约 21 小时、
7 次尝试；第 7 次仍失败即进死信。重试的失败包括：网络/超时、`blocked`、非 2xx、`secret_unavailable`。
lease 超时（无写回）同样按一次失败计：reclaim 时 `attempts++`、`last_error = timeout`，用尽即进死信，
不无限重投。

例外：

- `410 Gone` → 立即进死信（接收方明确不再接收）。
- endpoint 被禁用或删除 → 立即进死信，`last_error = endpoint_disabled|endpoint_deleted`。

### 6.3 死信与重投

- `status='dead'` 的行保留 30 天，`delivered` 行保留 7 天，由清理任务删除。
- **租户 API**：
  - `GET /v1/callback-deliveries?status=&requestId=&endpointId=&event=`（游标分页，同 §5 Pagination），
    返回 `{id, endpointId, requestId, event, status, attempts, lastError, lastStatusCode, createdAt, deliveredAt, deadAt}`，
    **不返回 payload**；
  - `POST /v1/callback-deliveries/:id/redrive`：仅 `dead` 可重投，置 `status='pending'`、`attempts=0`、
    `next_attempt_at=now()`；endpoint 仍禁用或已删除返回 `409`；重投同一 delivery id，接收方去重仍有效。
- admin 有同样的接口（`/admin/v1/tenants/:tenantId/callback-deliveries…`）。
- **Console**：请求详情页显示该请求的回调投递记录；新增「回调死信」列表页，可单条重投。cookie 会话写操作
  照既有规则要求 `X-CSRF-Token`。

## 7. 审计与可观测

- 审计：endpoint 创建/修改/删除/test、`callback.redrive`（tenant/actor_kind/actor/delivery/request），不记 payload 与 secret。admin bearer 与 admin cookie 会话使用同一 `admin-token:*` actor。
- 指标：`vela_callback_deliveries_total{event,outcome}`（outcome：`delivered|retry|dead`）、
  `vela_callback_delivery_duration_seconds`、`vela_callback_outbox_pending`、`vela_callback_dead_total`；
  `last_error` 只取低基数代码（`timeout|network|blocked|http_status|secret_unavailable|endpoint_disabled|endpoint_deleted|gone`）。
- 告警（runbook）：outbox pending 持续增长、dead 速率异常。

## 8. 实现拆分（每个 PR ≤ 500 行）

| 子项 | 内容 |
| --- | --- |
| 5.2a | 迁移 022（`callback_endpoints`、`callback_deliveries`、`agent_requests.callback_endpoint_id`）、admin endpoint CRUD + `/test`、提交时 `callbackUrl` 校验与回显、租户 `GET /v1/callback-endpoints` |
| 5.2b | outbox 写入（结算 / wait 打开同事务）、投递循环、退避、死信、清理、指标、集成测试（真 PG + 本地 https 接收端，含 lease 栅栏与多副本竞争） |
| 5.2c | 租户与 admin 死信列表 / 重投 API、Console 投递记录与死信页、runbook |

`docs/api-contract.md` 的 additive 条目随各子项 PR 补充。

## 9. 决策（Q20，2026-12-23 人工拍板）

| # | 问题 | 结论 |
| --- | --- | --- |
| Q20-1 | 配置方式 | 先登记 endpoint（URL + secret + 可选 Agent 范围），请求用 `callbackUrl` 逐字节匹配引用；否决每请求任意 URL 与 Agent 级订阅 |
| Q20-2 | 事件范围 | `request.completed` / `request.failed` + 可人工处理 pending 出现时的 `request.waiting` |
| Q20-3 | 死信 | 租户 API、Console 与 admin 都能查看与重投 |
| Q20-4 | 投递语义 | 签名复用 Policy Hook 出站 HMAC；出站复用 `netguard`；至少一次、无顺序保证；约 21h / 7 次退避后进死信 |
