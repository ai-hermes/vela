# Policy Hooks（批次 4.8）

状态：**已实现**（控制面，migration `019_policy_hooks.sql`）。本文定义控制面侧 Policy Hook
配置、出站安全基线、webhook 报文、控制面计算的 `permissionDelta`、`pending` 回调鉴权与失败策略。
wire 协议不变量见 `docs/runtime-protocol-v2.md` §4.3 / 决策 N、`docs/control-plane-waits.md` §5.1 第 3 步与 §5.5（Q17）。

Policy Hook 是控制面对 `POST /v1/requests/:id/input`（租户审批/拒绝/消息）的可选 webhook 前置检查：
在收据/等待解析/消息入队之前、鉴权与基本形状/kind/权限校验之后调用。**没有配置 hook 时行为与原来完全一致。**

## 1. 配置与解析顺序

配置存储在 `vela.policy_hooks`，每个租户最多一个 tenant default（`agent_id IS NULL`）和每个 Agent 最多
一个 agent-specific hook（唯一索引保证）：

| 字段 | 说明 |
| --- | --- |
| `id` | uuid，主键 |
| `tenant_id` | 租户 id |
| `agent_id` | 可选 uuid；`NULL` = 租户默认 hook，非空 = 该 Agent 专用 hook |
| `url` | 必填，**仅 `https://`**，≤2048，不允许 userinfo；`http://` 拒绝（`400`） |
| `enabled` | 默认 `true` |
| `events` | 非空数组，支持 `"request.input"`（默认）与 `"tool.call"`（tool.call 的订阅与 `toolFilter` 语义见 `docs/tool-policy.md`） |
| `timeout_ms` | 默认 `3000`，范围 `100..30000` |
| `secret_ciphertext` | **必填**签名 secret 的 AES-256-GCM 密文（API 永不返回/记录明文） |
| `secret_key_version` | 加密所用密钥版本（支持轮换解密） |
| `created_at` / `updated_at` | 时间戳 |

未实现的外部凭证引用与 fail-open 回退字段已移除；失败策略只有 fail-closed 一种。

**解析顺序（most-specific）**：对一次 `request.input`，按以下顺序选择**第一个** `enabled=true` 且
`events` 包含 `"request.input"` 的 hook：

1. 该请求所属 Agent 的 agent-specific hook（`agent_id = request.agent_id`）；
2. 租户默认 hook（`agent_id IS NULL`）。

agent-specific hook 不存在、被禁用或不包含该事件时回退到租户默认 hook。两者都没有 → 不调用任何
webhook，直接放行（行为与旧实现一致）。**不会同时调用两个 hook**；如需组合规则请在单个 hook 内实现。

Admin API（仅 admin token / admin cookie，tenant key 返回 `401`；cookie 写操作需要 `X-CSRF-Token`）：

- `POST /admin/v1/tenants/:tenantId/policy-hooks` → `201 {"hook": PolicyHook}`
- `GET /admin/v1/tenants/:tenantId/policy-hooks` → `200 {"hooks": [PolicyHook]}`
- `GET /admin/v1/tenants/:tenantId/policy-hooks/:hookId` → `200 {"hook": PolicyHook}`
- `PATCH /admin/v1/tenants/:tenantId/policy-hooks/:hookId` → `200 {"hook": PolicyHook}`
- `DELETE /admin/v1/tenants/:tenantId/policy-hooks/:hookId` → `204`
- `POST /admin/v1/tenants/:tenantId/policy-hooks/:hookId/test` → `200 {"ok":bool,"decision"?:...,"reason"?:...,"statusCode"?:...,"error"?:...}`

创建 body：`{agentId?, url, enabled?, events?, timeoutMs?, secret}`。`secret` 必填且非空（1..512 字节），
缺失/空串/`null` 均 `400`。更新为部分字段：省略 `secret` 保留原密文；提供非空字符串则用**当前密钥版本**
重新加密并替换；`secret: null` 或空字符串拒绝（`400`，hook 不能清除 secret）。校验失败
`400 {"error":"<message>"}`；同 scope 重复 `409`；租户/Agent 不存在或跨租户 `404`。

`PolicyHook` 响应永不包含明文 secret，只含 `hasSecret`：

```json
{
  "id": "<uuid>",
  "tenantId": "acme",
  "agentId": "<uuid, omitted for tenant default>",
  "url": "https://policy.example.com/vela/input",
  "enabled": true,
  "events": ["request.input"],
  "timeoutMs": 3000,
  "hasSecret": true,
  "createdAt": "...",
  "updatedAt": "..."
}
```

### 1.1 Secret 加密密钥与轮换

独立配置加密密钥，**不从 admin token 派生**：

- `CONTROL_POLICY_SECRET_KEY`（API/`all` 模式可选；未配置时启动正常，创建 Hook 返回 503
  `secret encryption unavailable`，已有 Hook 运行时 fail-closed 返回 503）：32 字节原始密钥，编码为 base64（standard/raw/URL）
  或 64 位 hex；格式错误/长度错误在启动配置校验时报错（缺失不报错，行为如上）。
- `CONTROL_POLICY_SECRET_KEY_VERSION`（可选正整数）：当前密钥版本，默认 `1`；配置了
  `CONTROL_POLICY_SECRET_KEY_PREVIOUS` 且未显式指定时默认 `2`。
- `CONTROL_POLICY_SECRET_KEY_PREVIOUS`（可选）：上一版 32 字节密钥，版本固定为当前版本 `-1`（要求当前
  版本 ≥ 2），用于轮换期间解密旧密文。

新写入/替换的 secret 使用当前密钥加密并写入 `secret_key_version=当前版本`；解密按行内
`secret_key_version` 选择当前或上一版密钥。未知版本/缺失密钥/损坏密文统一返回 safe
`secret_unavailable`/`502/503`，日志与响应均不含密钥或明文。

### 1.2 出站安全基线

所有出站 hook 调用（`request.input`、`policy.test`）共用同一受保护客户端：

- **强制 `https`**（`ValidateHookURL` 与 `Evaluate` 双重校验），不发送明文 http。
- **建连时 IP 校验**：DNS 解析后、建立连接前由 `net.Dialer.Control` 检查实际目标 IP，拒绝私网
  （RFC1918/ULA）、回环、链路本地、未指定、组播与 `100.64.0.0/10` 共享地址，防 DNS rebinding。
  仅当完整 host/host:port 显式出现在 `CONTROL_POLICY_ALLOWLIST`（逗号分隔）时才允许访问内网地址。
- **不跟随重定向**（`CheckRedirect` 拒绝，3xx 按 `http_status` 失败）。
- **不继承代理环境变量**（`Transport.Proxy = nil`）。
- **超时**：单次调用受 `timeout_ms` 约束；**响应体上限 64 KiB**，超出按 `invalid_response` 失败。
- `/test` 端点复用同一客户端与 allowlist，不开启内部探测；响应只返回文档化的低基数安全字段
  `{ok, decision?, reason?, statusCode?, error?}`，不返回上游原始状态/错误文本。`error` 取值为
  `timeout|network|blocked|http_status|invalid_response|invalid_decision|secret_unavailable|invalid_url`。

## 2. Webhook 协议

### 2.1 触发与时机

`POST /v1/requests/:id/input` 在完成鉴权、请求存在性、请求体严格校验（idempotencyKey/target/kind/payload）之后：

1. **先查收据**：`(request_uuid, idempotency_key)` 已有收据 → 直接按原结果重放/冲突，**不调用 hook**；
2. **再查活动 policy_decision**：同一 `idempotency_key` 已有 `open|resolved|delivering` 的
   `policy_decision` wait → 同 digest 按原状态重放（open/allow-continuation 返回同一 pending `202`；
   resolved deny/timeout 返回同一 `403`），不同 digest `409 idempotency key conflict`，**不调用 hook**
   （覆盖 callback 已解决但 continuation 收据尚未写入的窗口，不重复建 pending）；
3. 解析适用 hook（§1）；无 hook → 正常流程；
4. **先校验请求/目标等待**：目标 `submission_input` wait 必须存在且为 `open`、请求已 admitted、kind
   匹配，无 target 消息的请求不能是终态。保证 404/409/400 的输入不会触发 hook；校验失败按既有错误返回；
5. 调用 hook 并按响应决策处理。

### 2.2 请求（control plane → hook）

`POST <hook.url>`，`Content-Type: application/json`，请求体为**安全元数据 + 控制面计算的 `permissionDelta`**，
绝不包含 `payload`/`arguments`/prompt/secret：

```json
{
  "event": "request.input",
  "id": "<policy action id / policyDecisionId (uuid)>",
  "tenantId": "acme",
  "agentId": "<uuid>",
  "requestId": "<control-plane request uuid>",
  "submissionId": 123,
  "actor": "<harnessId>",
  "hookId": "<hook uuid>",
  "kind": "approve",
  "target": "pi_1",
  "idempotencyKey": "tenant-key",
  "requestHash": "<sha256 digest of normalized target/kind/payload>",
  "source": "user",
  "resolvedBy": "<api key id / console session id>",
  "timestamp": "2026-12-22T01:02:03.456Z",
  "permissionDelta": {
    "kind": "approve",
    "target": "pi_1",
    "pending": {
      "kind": "tool_approval",
      "name": "bash",
      "summary": "approve bash"
    },
    "overrides": true
  }
}
```

`permissionDelta` 由控制面计算，描述这次输入将放开什么：

- `kind`：动作 kind `approve|reject|message`；
- `target`：目标 runtime pending id（无 target 的 message 省略）；
- `pending`：目标 `submission_input` wait 的安全元数据：`kind`、工具名 `name`、安全摘要 `summary`
  （来自不含量参数的展示快照）；无 target 时省略；
- `overrides`：approve payload 是否带 `arguments`（是否改参）；不含 arguments 原文。

`submissionId`/`actor`/`target`/`resolvedBy` 缺失时省略。`kind` 为 `approve|reject|message`。

请求头（出站始终签名，因为 hook 必须配置 secret）：

| Header | 值 |
| --- | --- |
| `X-Vela-Event` | `request.input`（test 为 `policy.test`） |
| `X-Vela-Delivery-Id` | 本次 action id（`id`，重试/幂等关联键） |
| `X-Vela-Hook-Id` | hook uuid |
| `X-Vela-Timestamp` | 当前 UTC Unix 秒（十进制） |
| `X-Vela-Signature` | `v1=<hex(HMAC-SHA256(secret, timestamp + "." + rawBody))>` |

接收方验证建议：读取 raw body，按 `timestamp + "." + rawBody` 重算 HMAC 并用常量时间比较；拒绝
`|now - timestamp| > 300s` 的请求（5 分钟重放窗口）。`X-Vela-Delivery-Id` 可作为接收方幂等键。

### 2.3 响应（严格校验）

Hook 响应**只有** `decision` 与可选 `reason`，不得携带任何放宽/改写权限的字段：

```json
{
  "decision": "allow",
  "reason": "optional safe reason"
}
```

- `decision` 必填，仅允许 `"allow" | "deny" | "pending"`；其他值 → `invalid_decision`。
- `reason` 可选字符串（≤1024 runes；截断并规范化空白后用于错误/审计，≤512 runes）。
- 响应必须是单个 JSON 对象，**未知顶层字段**（包括 `permissionDelta`/`allowedKinds` 等）、尾随 JSON、
  非 JSON → `invalid_response`。控制面不解析也不执行任何响应侧 delta。

### 2.4 决策处理与失败策略（只有 fail-closed）

| Hook 响应/情况 | 控制面行为 |
| --- | --- |
| `allow` | 继续原有 `POST /v1/requests/:id/input` 流程（收据/wait/消息/即时投递语义不变）；`permissionDelta` 只作为请求体上下文发送 |
| `deny` | `403 {"error":"input denied by policy","reason":"<sanitized reason>"}`；**写 `403` rejected 收据**（同 idempotencyKey 后续重放同一 `403`，不再调用 hook）；无 wait/runtime 变化 |
| `pending` | 创建 `policy_decision` wait，暂存原动作，返回 `202` pending 响应（§4）；不写输入收据、不解析原 wait/消息 |
| 调用失败：超时/网络/非 2xx/非法响应/未知 decision/被阻断地址/secret 不可用 | **fail-closed**：`503 {"error":"policy evaluation failed"}`；**不写收据、不改 wait、不调用 runtime**；同 key 可重试（会重新调用 hook） |
| `pending` wait 到期（timeout scanner） | **一律按 `deny` 结算**（`resolution_kind="deny"`、`resolution_source="timeout"`）；handler 写 `403` rejected 收据并清理 wait，后续同 key 重放 `403` |

不存在 fail-open 回退。显式 `deny` 与 hook 调用失败的区别是幂等语义：前者写 rejected
收据（重放 `403`），后者不写收据（允许重试）。

## 3. `permissionDelta`（请求体上下文）

`permissionDelta` 是控制面为本次动作计算并放入 hook **请求体**的只读描述（字段见 §2.2），不是 hook
响应的权限约束，也不能被 hook 改写。无 target 的 message 只带 `kind`/`overrides=false`；approve/reject
带 `target` 与目标 pending 的安全 `kind`/`name`/`summary`；approve payload 带 `arguments` 时
`overrides=true`，但不发送 arguments 原文。

## 4. `pending` 与 `policy_decision` wait

### 4.1 输入响应（`202`）

```json
{
  "requestId": "<request uuid>",
  "inputId": "<stable input id>",
  "waitId": "<policy decision wait id>",
  "accepted": false,
  "delivery": "pending",
  "status": "pending",
  "policyDecisionId": "<action id (uuid)>",
  "deadlineAt": "2026-12-29T01:02:03.456Z"
}
```

**稳定 `inputId` 规则**：同一 `idempotencyKey` 在 `pending → allow` 重放期间返回相同的 `inputId`，不会在
policy wait id 与 target wait/receipt id 之间切换：

- 有 target 的输入（approve/reject 或带 target 的 message）：`inputId` 始终是**原目标
  `submission_input` wait id**（与原 `/input` 202 语义一致）；`waitId` 在 pending 阶段指向
  `policy_decision` wait，allow 后指向目标 wait。
- 无 target 的 message（被策略 pending 拦截时）：此时尚无原 receipt，`inputId` 使用**policy action id**；
  allow 续作创建的消息收据以该 action id 作为 receipt id，因此后续 accepted/queued 重放仍返回同一
  `inputId`；pending 阶段 `waitId` 为 policy wait id，allow 后无 `waitId`。
- `policyDecisionId` = action id；`deadlineAt` = policy wait 到期时间；`delivery:"pending"`、`status:"pending"`。

同一 `idempotencyKey` 在 wait 仍 open 时重放返回同一响应，不重新调用 hook；同一 digest 但 callback 已
resolved allow、continuation 收据尚未写入时仍返回同一 pending 响应（不重复建 wait/不调 hook）；不同
digest 返回 `409 {"error":"idempotency key conflict"}`。

### 4.2 Wait 存储

在 `vela.request_waits` 创建一行：

- `subject_type = 'policy_decision'`，`kind = 'policy'`，`state = 'open'`；
- `request_uuid = <request uuid>`，`agent_id`/`tenant_id` 与请求一致；
- `subject_ref = <policyDecisionId/action id>`；`route = {"event":"request.input","actionId":"...","kind":"...","hookId":"..."}`；
- `display` 为安全展示快照（`policyDecisionId/inputId/event/kind/target?/hookId?/summary/deadlineAt`，**不含
  payload/arguments**）；
- `resolution` 保存 `{"action":{id,event,hookId?,kind,target?,hasTarget,payload,idempotencyKey,requestHash,resolvedBy?},"policy":{event,hookId?},"decision"?:{decision,reason?,source,resolvedBy?}}`；
  原输入 payload 受原 256 KiB 上限约束；
- `deadline_at = now + TTL(policy)`（默认 `CONTROL_WAIT_DEFAULT_TTL=168h`，可用 `CONTROL_WAIT_TTL_POLICY`
  覆盖）。

`policy_decision` wait **不计入请求的 `waiting` / `pendingInputs`**（二者只过滤 `subject_type='submission_input'`
的 open wait）。原目标 `submission_input` wait 保持 `open`，输入暂不生效。请求终态/取消结算（I6）会 void
并清空该 wait 的 `resolution`/`display.arguments`（I4）。

### 4.3 签名回调解析

`POST /v1/policy-decisions/:id`，其中 `:id` 为 `policyDecisionId`。**不使用平台 admin token/cookie**，
以该决策所属 hook 的 secret 做 HMAC 鉴权：

| Header | 值 / 校验 |
| --- | --- |
| `X-Vela-Policy-Timestamp` | 当前 UTC Unix 秒（十进制）；强制 `|now - timestamp| <= 300s` 重放窗口 |
| `X-Vela-Policy-Signature` | `v1=<hex(HMAC-SHA256(secret, timestamp + "." + id + "." + rawBody))>` |

控制面先按 `policyDecisionId` 查找 wait/action，确认其 `tenant_id` 与 action 的 `hookId` 属于同一租户，
再用该 hook 的 secret（按存储的 `secret_key_version` 解密）校验时间戳与签名。签名覆盖 decision id，
防止把某个决策的合法回调重放到另一个决策。缺失/过期/签名错误 → `401`；未知或跨租户/跨 hook 的
decision → `404`。请求体上限 64 KiB（超出 `413`）。

请求体严格 JSON，只允许 `decision` 与 `reason`：

```json
{ "decision": "allow", "reason": "optional" }
```

- `decision` 仅 `"allow" | "deny"`；未知字段（包括 `permissionDelta`）、非法 decision/reason → `400`，
  不改变 wait（等待超时或后续合法回调）。
- **首写胜出**：wait 已被其他回调或超时 scanner 解决 → `409 {"error":"policy decision already resolved"}`。
- 成功首写：`200`

```json
{
  "id": "<policyDecisionId>",
  "policyDecisionId": "<policyDecisionId>",
  "waitId": "<policy wait id>",
  "requestId": "<request uuid>",
  "decision": "allow",
  "state": "resolved",
  "reason": "optional"
}
```

- `allow`：合并 decision 后立即（或由后台 wait deliverer 重试）执行原动作，复用既有 4.3/4.4b 路径与
  claim/收据语义：
  - 有 `target`：以原 `idempotencyKey`/`requestHash`/payload 解析目标 `submission_input` wait
    （`open→resolved`，`resolution_source="user"`），插入 `queued` 输入收据，由后台 wait deliverer
    投递 runtime `/input`（`cpw:<target wait id>`），runtime `202` 后收据 `accepted`；runtime 400/413
    仍按既有 `ReopenWaitUserInput` 语义 reopen + `lastRejection`。
  - 无 `target`（message）：插入 `queued` 消息收据（receipt id = action id），由后台消息队列按序投递
    （`cpi:<receipt id>`）。
  - 目标 wait 已消失/不匹配/请求终态等：写入对应状态（`404`/`400`/`409`）的 rejected 收据，不改变原 wait。
- `deny`：不应用输入；写入 `403` rejected 收据（`last_error = "input denied by policy[: reason]"`），
  原 wait 保持 open；之后同一 `idempotencyKey` 重试重放该 `403`，不再调用 hook。
- 超时：timeout scanner 将 `policy_decision` wait 解析为 `resolution_kind="deny"`、
  `resolution_source="timeout"`、`resolution.decision={"decision":"deny","reason":"policy_timeout","source":"timeout"}`；
  后台 handler 写 `403` rejected 收据并清理 wait，后续同 key 重放 `403`。
- **续作失败不取消请求（§5.5）**：policy handler 永久错误/重试耗尽/租约回收上限等 failure 路径只写
  rejected 收据（`503`）、void `policy_decision` wait 并清空 resolution/display，**不写请求
  `cancel_requested_at`、不结算/取消用户请求**；原目标 `submission_input` wait 保持状态不变。
- 处理完成后 `policy_decision` wait 进入 `accepted` 并立即清理 `resolution`/`display`、写 `cleared_at`（I4），
  不修改请求的 runtime 观测状态（不会误清 `runtime_state`）。

## 5. 审计与指标

- 审计（结构化 slog，`audit=true`，绝不包含 payload/arguments/secret/URL）：
  - `policy.hook.create|update|delete|test`：`tenant_id`、`hook_id`、`agent_id?`、`reason?`、`error?`；
  - `request.policy`：`tenant_id`、`agent_id`、`request_id`、`hook_id`、`event`、`policy_decision_id`、
    `kind`、`target?`、`submission_id?`、`actor?`、`decision`（allow/deny/pending）、`source`
    （user/policy/timeout）、`outcome?`、`reason?`，result 为 `success`/`denied`/`failure`；
  - `policy.decision.resolve`：`policy_decision_id`、`wait_id`、`tenant_id`、`agent_id`、`hook_id`、
    `decision`、`source:"callback"`、`reason?`，result `success`/`denied`。
  - 既有 `request.input` 审计保持不变（payload 永不落审计）。
- Prometheus 指标（低基数标签，不含 tenant/agent/request/hook id）：
  - `vela_policy_evaluations_total{result="allow|deny|pending|error|timeout"}`
  - `vela_policy_decisions_total{decision="allow|deny|timeout|rejected"}`

## 6. 与既有语义的兼容性

- 未配置任何 hook：`POST /v1/requests/:id/input` 的所有状态码、响应体、收据/wait 语义与之前完全一致。
- 收据优先：`allow` 后的已接受输入、显式 `deny`/timeout 后的 `403` 重放都不会再次调用 hook。
- 租户隔离：hook 配置、解析、策略决策 wait、签名回调均按租户/Agent 限定；跨租户 admin hook 访问或
  跨租户/跨 hook 回调返回 `404`。
- 取消/结算：请求终态、取消或父请求结算通过 `SettleRequest` 的 `VoidRequestWaits` 清理 open policy wait，
  不会遗留永久 open 的 `policy_decision` wait；policy 续作失败自身绝不写请求取消意图。
