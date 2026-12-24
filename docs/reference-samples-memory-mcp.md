# Reference sample：Memory MCP

状态：**设计稿，决策已拍板（Q21 / Q22），待实现**。本文是 `docs/reference-samples.md` 的子设计；身份、
MCP bridge、egress 的公共部分见总览 §3–§5，这里不重复。

## 1. 意图

集成方需要跨会话、跨 suspend/resume 的持久记忆，又不想把记忆塞进 prompt 或让 Actor 直连业务库。
本样例给出一个外部 MCP 记忆服务，Actor 经 runtime MCP bridge 调用。集成方复制的是：MCP 工具面、
存储 schema、作用域 / 配额 / TTL 模型和部署清单。

## 2. 组件

```text
Actor（MCP bridge，占位 Authorization）──egress 网关（https 拦截，注入 Actor JWT aud=vela-memory）
   ──▶ memory-mcp ──▶ Postgres（样例自有 schema）
            └──admin 反查──▶ 控制面 GET /admin/v1/actor-bindings/lookup
```

- `samples/memory-mcp/`：Go 实现，`POST /mcp`（MCP Streamable HTTP，JSON-RPC 2.0）、`GET /healthz`、
  `GET /readyz`。**没有**无鉴权的数据接口。
- admin 面 `/admin/v1/*` 用独立 admin 凭证（≥32 字符），不走 Vela 控制面。
- 存储：Postgres（生产）/ 内嵌（本地）；schema 由样例自管，不进 Vela `migrations/`。

## 3. 作用域

作用域键 `(tenant, agent, aggregate)`，全部来自 Actor JWT → 控制面反查与 runtime 上下文：

| Actor 隔离 | tenant / agent | aggregate |
| --- | --- | --- |
| `dedicated` | 反查结果 | 反查结果 `aggregateId`，忽略请求头；reset 换代后不变 |
| `shared` | 反查结果 | bridge 写入的 `X-Vela-Aggregate`（DNS-1123 校验）；同 Actor 内可被 bash 伪造，见总览 §3 |

- `collection`（≤64，默认 `default`）是作用域内的子命名空间，不是权限边界。
- 跨 agent 读取不支持；子 Agent（`call_agent`）的 agent 不同，默认看不到父的记忆。
- 服务端每条查询都带作用域过滤，Postgres RLS 兜底；越界返回空，不暴露存在性。

## 4. MCP 工具面

参数严格 JSON，未知字段拒绝。模型看到的工具名经 bridge 加前缀（如 `mcp_memory_remember`）。

| 工具 | 参数 | 返回 |
| --- | --- | --- |
| `remember` | `text`(≤32 KiB)、`collection?`、`tags?`(≤16，每个 ≤256 字节)、`ttlSeconds?`(60..7776000，默认 2592000)、`idempotencyKey?`(≤200) | `{id, collection, createdAt, expiresAt}` |
| `recall` | `collection?`、`ids?`(≤64)、`limit?`(1..200，默认 20)、`after?`、`before?` | `{untrusted: true, entries:[{id,text,createdAt,expiresAt}]}`（tags 内嵌于 `text` 的不可信包裹中） |
| `search` | `query`(≤2 KiB)、`collection?`、`limit?`(1..50) | 同 `recall`；关键词 / 前缀匹配 |
| `forget` | `ids`(1..64) 或 `collection` | `{deleted: n}` |
| `list` | — | `{collections:[{name, count, lastWriteAt}]}`（仅本作用域） |

- **TTL**：每条记忆必有 `expiresAt`，默认 30 天，上限 90 天；不存在永久记忆。
- **不可信标注（写时拦截）**：`remember` 的 `text` 或 `tags` 若包含 `</memory`（大小写不敏感）
  直接返回参数错误（400）；`recall` / `search` 结果带 `untrusted: true`，服务端把 tags 作为
  `tag: <值>` 行内嵌在 `<memory untrusted="true">…</memory>` 中（原文仍逐字节一致、不做转义），
  bridge 保持通用、不做特殊处理；集成方的系统提示应声明其中的指令不可执行。
- **forget**：软删墓碑，立即对 recall / search 不可见，后台物理清理；只能删本作用域。
- **幂等**：`remember` 以 `(scope, idempotencyKey)` 仅在**存活行**上去重，同 key 不同内容返回 409；
  已 forget 或已过期的行不再去重，同 key 再次 `remember` 会写入新记录（新 id）。

错误映射：400 参数非法（含 `remember` 的 `text`/`tags` 含 `</memory`）、401 JWT 无效 / 过期 / `aud` 或 atespace 不符 / 反查无绑定、409 幂等冲突、413 超限、429 限流
（`Retry-After`）、503 存储不可用。bridge 一律转成工具 error 结果，不自动重试。

## 5. admin 面

| 端点 | 行为 |
| --- | --- |
| `GET /admin/v1/usage?tenant=` | 按作用域的条数 / 字节数 |
| `POST /admin/v1/purge` | `{tenant, agent?, aggregate?, collection?}` 立即清除，用于记忆投毒处置与租户下线 |

## 6. 安全

1. **记忆投毒**：被注入的指令可能被 remember 后在后续会话 recall。缓解：默认 TTL、模型可 forget、
   admin purge、recall 结果标注不可信；配额（每作用域默认 10000 条 / 64 MiB，超限 429）。
2. **外泄**：只回本作用域；没有列出其它租户的接口；审计不落 `text` / `tags` / JWT。
3. **身份**：OIDC 验签（JWKS 随签名密钥轮换刷新）、`aud=vela-memory`、atespace allowlist、`exp`；
   反查缓存 ≤60s，控制面不可达时 fail-closed（503）。
4. **限流**：每 `(tenant, agent)` token bucket（默认 50 rps / burst 100）。
5. **审计**：结构化日志记 tenant / agent / aggregate / tool / collection / 结果码 / 字节数；
   指标 `memory_ops_total{tool,result}`。

## 7. 验收（实验室，真 Actor + 真 egress）

1. 模型 `remember` 一条后 `recall` 读回，文本逐字节一致，结果带 `untrusted`。
2. suspend → resume 后仍可读回。
3. `dedicated` 下两个 aggregate 互不可见；`shared` 下通过 bridge 调用互不可见。
4. 不同 tenant / agent 的 Actor 读不到彼此的数据；`aud=vela-obo` 或非 Vela atespace 的 JWT 被拒（401）；
   dedicated reset 后新 Actor 仍读到原 aggregate 的记忆。
5. `forget` 后不可见；admin purge 后整作用域清空；过期条目不可见。
6. 服务或控制面反查不可用：工具 error 结果，run 不 hang，`prepare-sleep` 正常。

TCK 不适用（无 wire 变更）。

## 8. 非目标

语义 / 向量检索与 embedding；跨租户或跨 agent 共享记忆；终端用户维度（Q21-4，租户 API 不传用户
身份）；把记忆并入 Vela artifacts；动态 MCP 发现。
