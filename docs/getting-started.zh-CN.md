# 上手指南：基于 Vela 构建上层系统

[English](getting-started.md) / 中文

本文从运维准备 Actor 开始，一直讲到上层应用提交请求、处理人在回路（HITL）输入，完整走一遍 Vela 的使用流程。本文是教程。规范性契约以 [`api-contract.md`](api-contract.md)（tenant / admin HTTP API）和 [`runtime-protocol-v2.md`](runtime-protocol-v2.md)（runtime 线协议）为准；两者与本文不一致时，以规范为准。

下文第 1–4 步已在一套 kind + Substrate 实验集群上端到端跑通，环境为：控制面 migration 021、`pi-durable` runtime、AgentGateway 模型。工具审批类 HITL（5.3 节）没有实测，因为实验模板没有设置 `VELA_APPROVAL_TOOLS`。

## 1. 角色与概念

```mermaid
flowchart LR
  subgraph Upper[你的应用 = 一个 Vela tenant]
    App[业务后端] -->|tenant key| API
  end
  Ops[平台运维] -->|admin token| API
  Ops -->|kubectl-ate| Actor
  API[Vela 控制面] --> Actor[运行 harness adapter 的 Actor]
  Actor --> LLM[模型网关]
```

| 你的应用里 | Vela 里 |
| --- | --- |
| 你的系统，或你的一个客户 | **tenant**，用 tenant API key 鉴权 |
| 一种 AI 能力（客服、分析师……） | **Agent**（`agentId`），绑定到一个 Actor |
| 一个终端用户会话 / 一个流程实例 | **`aggregateId`**：值相同的请求共享历史，值不同则互相隔离 |
| 一次调用 / 一条消息 | **request**，你传入的 `requestId` 就是幂等键 |
| 审批、澄清追问、外部事件 | **`pendingInputs`**，用 `POST /v1/requests/:id/input` 或 `POST /v1/events` 回答 |

runtime 从不回调控制面或你的应用。凡是需要外部输入的地方，都会体现为请求上的 `pendingInputs`。

## 2. 第 1 步：准备 Actor（运维）

Agent 的行为（模型、工具、系统行为）由 Actor 的 runtime 镜像和 ActorTemplate 环境变量决定，不能通过 tenant API 配置。

| Harness adapter | 模型 | 工具 | 适用场景 |
| --- | --- | --- | --- |
| `pi-durable`（默认） | `VELA_MODEL_PROVIDER` / `VELA_MODEL_ID` | 内置 coding 工具集（bash、文件工具等）；`VELA_APPROVAL_TOOLS` 里列出的工具需要审批 | 通用编码 / 执行类 Agent |
| `openai-agents` | 模板环境变量 | 你自己的模块（`VELA_OPENAI_ADAPTER_MODULE`） | 自定义 TypeScript Agent |
| 自定义（如通过 [`sdk/python`](../sdk/python/README.md) 接入 LangGraph） | 你的代码 | 你的代码 | 已有 Python Agent，或需要最大自由度 |

runtime 环境变量见 [`runtime/README.md`](../runtime/README.md)，各 adapter 见 [`runtime-adapter-openai-agents.md`](runtime-adapter-openai-agents.md) 和 [`runtime-adapter-langgraph.md`](runtime-adapter-langgraph.md)。接入自己的 Agent 见 [`custom-runtimes.md`](custom-runtimes.md)。

从模板创建 Actor。每个 Actor 都需要单独的 egress policy（放行 PG 和模型网关），而且必须在**第一次 resume 之前**创建。否则 wakeup probe（`/readyz`）会一直返回 503，Actor 最终进入 `ACTOR_STATE_CRASHED`。

```sh
ATE="kubectl-ate --context <ctx> --token-file <token>"
$ATE create actor my-agent-1 -a vela-runtime --template runtime-vNN
$ATE create egress-policy my-agent-1 -a vela-runtime -f egress-policy.json  # 参考 runtime/deploy/substrate/egress-policy.json
$ATE resume actor my-agent-1 -a vela-runtime
$ATE get actor my-agent-1 -a vela-runtime   # 期望 ACTOR_STATE_RUNNING
```

每个运行中的 Actor 占用一个 Substrate worker。worker 池的大小要能容纳 shared Actor 加上预计的 dedicated Actor（见第 3 步）。

## 3. 第 2 步：创建租户和 key（admin API）

所有 `/admin/v1` 调用都带 `Authorization: Bearer <admin token>`。

```sh
curl -X POST $BASE/admin/v1/tenants -H "$ADMIN" -d '{"id":"acme"}'
# 201 {"id":"acme"}；id 已存在时返回 409

curl -X POST $BASE/admin/v1/tenants/acme/api-keys -H "$ADMIN" -d '{}'
# 201 {"id":"<keyId>","tenantId":"acme","key":"acp_..."}  -- 明文只返回这一次
```

用 `DELETE /admin/v1/tenants/acme/api-keys/<keyId>` 吊销 key。使用这把 key 的 SSE 连接会在几秒内被关闭。

## 4. 第 3 步：注册 Agent（admin API）

```sh
curl -X POST $BASE/admin/v1/tenants/acme/agents -H "$ADMIN" -d '{
  "name": "support",
  "clusterId": "substrate",
  "atespace": "vela-runtime",
  "actorName": "my-agent-1",
  "credentialRef": "vela",
  "isolationPolicy": "shared",
  "harnessAdapter": "pi-durable"
}'
# 201 {"agent":{...,"id":"<agentId>"},"binding":{...}}
```

- 注册时会探测 Actor：Actor 必须在运行，且 `/capabilities.harness` 必须等于 `harnessAdapter`。不一致返回 `409`，探测不到返回 `503`。
- **一个 Actor 只能注册一次。** 如果 Actor 已经绑定在任何 Agent 上（不论哪个租户），再注册会返回 `409 {"error":"registration conflicts with an existing resource"}`。每个 shared Agent 都要单独建一个 Actor。
- `isolationPolicy` 和 `harnessAdapter` 注册后不可修改，想改只能新注册一个 Agent。停用 Agent 用 `PATCH .../agents/<agentId> {"enabled":false}`。

如何选择 `isolationPolicy`：

| | `shared`（默认） | `dedicated` |
| --- | --- | --- |
| Actor | 所有 aggregate 共用一个 Actor，每个 `aggregateId` 对应独立的 conversation | 每个 `aggregateId` 一个 Actor，在该 aggregate 的首个请求时按 profile 的 `adapterTemplates[harnessAdapter]` 创建 |
| 隔离程度 | 只隔离历史；工作区和进程是共享的 | 工作区和进程都独立 |
| 成本 | 一个 worker | 每个活跃 aggregate 占一个 worker；空闲超过 `CONTROL_IDLE_SUSPEND_AFTER`（默认 `10m`）后自动挂起 |
| 注册条件 | 需要一个运行中的 Actor | 同样要探测一个运行中的 Actor（作为 Agent 级 Actor 绑定），并且 cluster profile 的 `adapterTemplates` 里要配好该 adapter |

`dedicated` Agent 的请求跑在各 aggregate 自己的 Actor 上，不跑在注册时探测的那个 Agent 级 Actor 上。实验中，注册完把探测用的 Actor 挂起以腾出 worker，没有影响后续按 aggregate 创建 Actor。运维可以用 `GET .../agents/<agentId>/aggregate-bindings` 查看各 aggregate 的 Actor，并用 `suspend` / `resume` / `retire` / `reset` 操作管理它们。

每个 Agent 可选的能力：

- **配置版本**（`.../config-revisions`，见 [`agent-config-revisions.md`](agent-config-revisions.md)）：带审批流的版本化配置。目前只有 `subagents` 别名会生效，作用是让这个 Agent 可以调用其他 Agent。`prompt`、`instructions`、`modelParams`、`toolConfig` 会被存储和校验，但不会下发到 Actor。
- **Policy Hook**（见 [`policy-hooks.md`](policy-hooks.md)）：把审批决策交给你自己的 HTTPS webhook。需要控制面配置 `CONTROL_POLICY_SECRET_KEY`，否则创建 hook 会返回 `503`。

## 5. 第 4 步：上层应用对接（tenant API）

所有 `/v1` 调用都带 `Authorization: Bearer <tenant key>`。上层后端只需要对接这一组 API。

### 5.1 提交请求

```sh
curl -X POST $BASE/v1/agents/<agentId>/requests -H "$TENANT" -d '{
  "requestId": "msg-0001",
  "aggregateId": "user-42",
  "prompt": "总结一下昨天的工单"
}'
# 202 {"created":true,"request":{"id":"<uuid>","status":"queued",...}}
```

- 用相同的 `requestId`、prompt 和 `aggregateId` 重试，返回 `202`、`created:false` 和已存在的那个请求。prompt 或 `aggregateId` 不同则返回 `409`。所以建议始终带上 `requestId`，重试不会重复执行。
- `aggregateId` 必须是 DNS-1123 label（只能用 `[a-z0-9-]`，不超过 63 个字符）。含大写字母或下划线会返回 `400 {"error":"invalid aggregateId"}`。你自己的会话 ID 需要先哈希或编码成这种格式。
- 对 `dedicated` Agent，某个 aggregate 的第一个请求会触发创建它的 Actor。如果创建失败，submit 返回 `503`，并且不会创建请求；用同一个 `requestId` 重试即可。

### 5.2 获取结果

推荐用 SSE，也可以轮询 `GET /v1/requests/<id>`：

```sh
curl -N $BASE/v1/requests/<id>/events -H "$TENANT" -H 'Accept: text/event-stream'
```

```text
event: request      data: {...,"status":"queued"}
event: request      data: {...,"status":"admitted"}
event: progress     data: {"seq":1,"state":"running","text":"","tools":[],...}
event: request      data: {...,"status":"completed","answer":{...}}
```

- `request` 帧携带完整的 Request 对象。终态 `completed` / `failed` 帧是权威结果，发出后流就结束了。
- `progress` 帧是全量快照，收到后直接替换，不要累加；这类帧也可能完全没有。
- 断线后带 `Last-Event-ID` 重连。浏览器必须用基于 fetch 的流读取器，因为 `EventSource` 不能设置请求头。

结果从派生字段读取，不要解析原始的 `result`：

```json
{"status":"completed","answer":{"text":"PELICAN-42","provider":"agentgateway","model":"deepseek-v4.1-flash"}}
{"status":"failed","failure":{"kind":"unanswered","reason":"aborted"}}
```

`status` 只有 `queued`、`admitted`、`completed`、`failed` 四种取值。

### 5.3 人在回路

请求出现 `waiting:true` 时，状态保持为 `admitted`，同时列出 `pendingInputs[]`。每一项包含 `id`、`kind`、`name`、`arguments`、`summary`、`deadlineAt` 等字段。需要逐条回答：

```sh
# 工具审批
curl -X POST $BASE/v1/requests/<id>/input -H "$TENANT" -d '{
  "idempotencyKey":"approve-1","target":"<pendingInput id>","kind":"approve","payload":{}}'
# 拒绝：    "kind":"reject",  "payload":{"reason":"not allowed"}
# 澄清回答："kind":"message", "payload":{"text":"用 EU 区域"}
```

- `idempotencyKey` 保证重试安全。同一个 key 搭配不同的请求体会返回 `409`。`target` 不存在时返回 `404 {"error":"pending input not found"}`。
- 不带 `target` 的 `message` 会作为一条新消息注入到正在执行的 submission。
- 对事件等待，由你的系统调用 `POST /v1/events {"key":"order-123","payload":{...}}`。返回的 `{"matched":N}` 表示解除了几个等待。

### 5.4 控制与历史

| 需求 | 调用 |
| --- | --- |
| 取消 | `POST /v1/requests/<id>/cancel`，返回 `202`；请求最终变为 `failed`，`failure:{kind:"unanswered",reason:"aborted"}` |
| 查看工具调用 | `GET /v1/requests/<id>/tools`（工具名、参数、输出、耗时等） |
| 某个会话的历史 | `GET /v1/agents/<agentId>/requests?aggregateId=user-42`（按时间倒序，游标分页） |
| 租户可见的 Agent | `GET /v1/agents` |

### 5.5 浏览器前端

浏览器通过 `POST /auth/tenant/login {"apiKey":"..."}` 登录。服务端会设置 `HttpOnly` cookie 并返回 `csrfToken`，写操作需要带 `X-CSRF-Token`。API 不返回 CORS 头，所以前端要和 API 部署在同一个源下（比如放在同一个网关后面）。不要把 tenant key 下发到浏览器。

### 5.6 请求 Webhook 回调

请租户管理员先登记 HTTPS 回调端点。提交请求时，将登记的 URL 原样填入 `callbackUrl`。
控制面会为订阅的事件（`request.completed`、`request.failed`、`request.waiting`）发送签名通知。
回调至少投递一次。接收方应验证签名，按 `X-Vela-Delivery-Id` 去重，并通过
`GET /v1/requests/<id>` 获取当前状态。配置和投递细节见[请求回调](callbacks.md)。

### 5.7 租户配额

用租户凭据调用 `GET /v1/quota`，查看并发请求数、每分钟请求数和每日 token 数（UTC）的生效上限与当前用量。
提交请求超额时返回 `429`，并附带 `Retry-After` 响应头。管理员可以按租户覆盖各项上限。
详见[租户配额](tenant-quotas.md)。

### 5.8 Agent 产出文件

在支持的 runtime 上，Agent 可以通过 `publish_artifact` 显式发布文件。控制面将文件导入已配置的产出文件存储。
从已完成请求的 `producedArtifacts` 读取文件信息，再用租户凭据调用
`GET /v1/artifacts/<artifactId>/download-url` 获取短期下载地址。
存储配置、上传和保留期详见[产出文件](artifacts.md)。

## 6. 当前限制（设计上层时需要绕开）

1. **Agent 行为不能通过 API 配置。** 提示词、模型、工具都来自 ActorTemplate，配置版本目前还不会下发到 Actor。每一种 Agent 行为都要准备一个对应的模板。
2. **租户之下没有用户层。** Vela 不认识你的终端用户。你的后端要负责用户鉴权、把用户映射到 `aggregateId`、控制权限。tenant key 也没有权限范围（scope）的区分。
3. **提示词和回答是文本字段。** 文件通过 artifact API 传递。
4. **新增 Agent 需要运维参与。** 创建 Actor 和 egress policy 都要用 `kubectl-ate`，目前没有自助途径。

## 7. 验证一套部署

最小冒烟测试：
1. 创建一个临时 key。
2. 向一个已有 Agent 提交 `"Reply with exactly one word: ok"`。
3. 等到 `status:"completed"`，并确认 `answer.text` 非空。
4. 吊销这个 key。

完整流程：用一个新 Actor 重做第 1–4 步，并额外验证：
- 开两个 `aggregateId`，确认彼此看不到对方的历史；
- 取消一个请求；
- 注册一个 `dedicated` Agent，确认 `aggregate-bindings` 里新建的 Actor 状态为 `active`，然后把它 `retire` 掉。

运维细节见 [`operations-runbook.md`](operations-runbook.md)。
