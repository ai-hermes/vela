# Reference sample：Credential / OBO Proxy

状态：**设计稿，决策已拍板（Q21），待实现**。本文是 `docs/reference-samples.md` 的子设计；令牌、
MCP bridge、egress 的公共部分见总览 §3–§5。

## 1. 意图

集成方想让 Agent 调用上游服务（SaaS、内部 API），但上游凭证（OAuth client secret、API key）不能
进入 Actor：Actor 由模型驱动、可跑 shell，凭证一旦出现在 Actor 里就等同泄漏。本样例给出一个外置
凭证代理：

- 代理集中持有上游凭证，按**租户级 client credentials**（Q21-4）换取短期 access token。
- Actor 只能请求代理**透传**调用；access token 只在代理内存中存在一次请求，不返回给模型（Q21-5）。
- 租户隔离、provider 白名单、审计、限流都在代理内。

名字里的 OBO 指「代理代表租户调用上游」，不是终端用户级 on-behalf-of；用户级授权是非目标。

## 2. 组件

```text
Actor（runtime + MCP bridge）──egress SNI 443──▶ obo-proxy ──出站（netguard 基线）──▶ 上游 provider
   ▲ /var/run/vela/sample-token（aud=obo）            │
                                                       ▼
                                        Postgres（密文 provider 凭证）+ 密钥环
```

- `samples/obo-proxy/`：Go 实现，`POST /mcp` 暴露 `request` 工具（模型看到 `mcp_obo_request`），
  `GET /healthz|/readyz`；admin 面 `/admin/v1/*` 用独立 admin 凭证。
- 上游主机**不进** Actor egress；Actor 只能到代理。

## 3. MCP 工具 `request`

```jsonc
{ "provider": "docs", "method": "GET", "path": "/v1/me",
  "query": { "limit": "10" }, "body": null, "maxResponseBytes": 65536 }
```

- `method ∈ {GET, POST}`；`path` 必须是相对路径、无 `..`，且匹配 provider 登记的路径前缀；
  `body ≤ 64 KiB`；`maxResponseBytes ≤ 256 KiB`。
- 目标 origin 由 provider 登记固定，不接受工具传 host；出站建连时做 IP 校验、不跟随重定向、不读代理
  环境变量（与 `docs/policy-hooks.md`、`docs/callbacks.md` §5.3 的 `netguard` 基线一致）。
- 返回 `{status, headers:{content-type}, body}`；只回 `application/json` 与 `text/*`，其它类型只回状态
  与类型；不透传 `set-cookie`、`www-authenticate`、`authorization`。
- 授权：令牌 `tenant` 必须已登记该 provider；provider 登记时可限定允许的 `agent` 列表（空 = 该租户
  所有 agent）。越界返回 403，不暴露其它租户的 provider 是否存在。

错误：400 参数非法、401 令牌无效 / 过期 / `aud` 不符、403 provider 未授权、429 限流、502 上游失败
（含上游 401，不重试旧 token）、503 代理或存储不可用。bridge 一律转成工具 error 结果。

## 4. admin 面

| 端点 | 行为 |
| --- | --- |
| `POST /admin/v1/providers` | `{id, tenant, origin, tokenEndpoint, clientId, clientSecret, scopes[], pathPrefixes[], agents[]?}`；secret 加密落库，响应只回 `hasSecret` |
| `PATCH /admin/v1/providers/:id` | 轮换 secret、调整 scope / 路径 / agents |
| `DELETE /admin/v1/providers/:id` | 立即失效并清空 token 缓存 |
| `GET /admin/v1/audit?tenant=` | 审计摘要 |

## 5. 安全

1. **凭证不出代理**：client secret AES-256-GCM 落库（密钥环 current + previous，思路同
   `docs/policy-hooks.md` 的 `CONTROL_POLICY_SECRET_KEY`）；access token 只在内存缓存（≤ 上游 TTL，
   按 `(provider, scopes)` 键），不落库、不进日志、不进工具结果。
2. **审批**：高风险 provider 由集成方把 `mcp_obo_request` 列进 `VELA_APPROVAL_TOOLS`，调用前走 v2 §4
   pending 审批；Policy Hook 只能在租户提交审批输入（`POST /v1/requests/:id/input`）时做二次校验，
   不能直接拦截工具调用。
3. **confused deputy**：所有调用都以租户身份发出，模型无法选择 subject；同租户内按 provider 的
   `agents` 列表收窄。
4. **SSRF**：只到登记 origin + 路径前缀；Actor 无到上游的网络通路。
5. **审计 / 限流**：每次调用记 tenant / agent / aggregate / provider / method / path 前缀 / 状态 /
   字节数，不落 body 与 token；每 `(tenant, provider)` token bucket；指标
   `obo_requests_total{provider,result}`。

## 6. 验收（实验室，真 Actor + 假上游 OAuth）

1. 模型调用 `mcp_obo_request` 读上游 `/v1/me`，得到有界 JSON；假上游断言收到的是代理换来的短期
   token，工具结果里没有 token。
2. 租户 A 的令牌请求租户 B 的 provider → 403，假上游未被访问。
3. provider 限定 `agents` 后，其它 agent 调用 → 403。
4. 删除 provider 后调用 → 403；上游返回 401 → 502，不重试旧 token。
5. 路径不在前缀内、含 `..` → 400，不发起出站。
6. 代理停掉 → 工具 error 结果，run 不 hang，`prepare-sleep` 正常。

TCK 不适用（无 wire 变更）。

## 7. 非目标

终端用户级授权与同意流程（Q21-4）；把 token 交给 Actor 或模型（Q21-5）；Vela 签发通用 workload
identity（SPIFFE / mTLS）；把 provider 配置搬进 Vela 控制面或 Console；Vault / KMS 后端（生产可替换
密钥环实现，样例不内置）。
