# Reference sample：Credential / OBO Proxy

状态：**设计稿，决策已拍板（Q21 / Q22），待实现**。本文是 `docs/reference-samples.md` 的子设计；
身份、egress 的公共部分见总览 §3、§5。

## 1. 意图

集成方想让 Agent 调用上游服务（SaaS、内部 API），但上游凭证（OAuth client secret、API key）与
access token 都不能进入 Actor：Actor 由模型驱动、可跑 shell。本样例给出一个外置 **RFC 8693 token
exchange 端点**（Q22-3），配合 Substrate 网关的 `tokenExchange` 凭证注入：

- Agent 直接请求上游，只带占位头 `Authorization: Bearer vela-placeholder`。
- 网关拦截该主机名的 HTTPS，现签 Actor JWT 作为 `subject_token` 提交给 obo-proxy；obo-proxy 识别
  租户，用该租户登记的 **client credentials**（Q21-4）向上游 IdP 取 access token 并返回；网关把它
  写入转发请求的 `Authorization`。
- 上游凭证只在 obo-proxy，access token 只在 obo-proxy 与网关之间流转，Actor 永远看不到（Q21-5）。

名字里的 OBO 指「代理代表租户调用上游」，不是终端用户级 on-behalf-of；用户级授权是非目标。

## 2. 组件

```text
Actor（占位 Authorization）──▶ egress 网关（https 拦截 api.example.com）──▶ 上游 API
                                   │ RFC 8693：subject_token = Actor JWT（aud=vela-obo）
                                   ▼
                              obo-proxy ──client credentials──▶ 上游 IdP
                                   ├──admin 反查──▶ 控制面 GET /admin/v1/actor-bindings/lookup
                                   └──▶ Postgres（密文 provider 凭证）+ 密钥环
```

- `samples/obo-proxy/`：Go 实现，`POST /token`（RFC 8693，`application/x-www-form-urlencoded`）、
  `GET /healthz|/readyz`；admin 面 `/admin/v1/*` 用独立 admin 凭证。不暴露 MCP 工具。
- profile `egressRules` 为每个上游主机加一条 `https` 规则（示例）：

```jsonc
{ "https": { "hostnames": ["api.example.com"],
  "effects": { "replaceHeaders": [{ "header": "Authorization", "prefix": "Bearer ",
    "tokenExchange": { "tokenUrl": "https://obo.<domain>/token",
      "subjectActorJwt": { "audiences": ["vela-obo"], "expirationSeconds": 600 },
      "audiences": ["provider:docs"],
      "requestedTokenType": "urn:ietf:params:oauth:token-type:access_token" } }] } } }
```

provider 由规则里的 `audiences`（`provider:<id>`）固定，模型无法选择。

## 3. token 端点

Substrate 的 token exchange 不带客户端认证（ate.dev 指南明确不支持 client credentials 客户端），
因此 obo-proxy 只靠 `subject_token` 鉴别调用方：

1. 校验 `grant_type=urn:ietf:params:oauth:grant-type:token-exchange`、
   `subject_token_type=urn:ietf:params:oauth:token-type:jwt`。
2. 按总览 §3 验 Actor JWT（仅接受 ES256 签名，`aud=vela-obo`、atespace allowlist）并反查得到
   `(tenant, agent)`；反查无绑定返回 `401 invalid_token`。
3. 解析 `audience=provider:<id>`；该 provider 必须登记给此 tenant，且若限定了 `agents` 则 agent
   必须在列。否则返回 `400 invalid_target`，不暴露其它租户的 provider 是否存在。
4. 用 provider 的 client credentials 取上游 token（按 `(tenant, provider id, provider version, scopes)`
   内存缓存，≤ 上游 TTL；`expires_in` 缺失/≤0 时不缓存），返回
   `{access_token, issued_token_type, token_type: "Bearer", expires_in}`。provider version 由持久化
   状态指纹得出，PATCH/DELETE 后所有副本立即失效；in-flight 拉取会重新校验状态，丢弃过期结果。

错误响应（RFC 8693 §2.2.2）：

| 结果 | HTTP | `error` |
| --- | --- | --- |
| 成功 | 200 | — |
| 缺少/不支持的 grant_type、subject_token_type、audience；无效 `subject_token` JWT | 400 | `invalid_request`（带 `error_description`） |
| 未登记/跨租户 provider、agent 不允许、audience 或 requested_token_type 不支持 | 400 | `invalid_target` |
| 反查无 Actor 绑定 | 401 | `invalid_token` |
| 限流 | 429 | `temporarily_unavailable` |
| 上游 IdP 失败 | 502 | `temporarily_unavailable` |
| 存储、控制面、密钥环或 issuer/JWKS 不可用 | 503 | `temporarily_unavailable` |

注：无效 `subject_token` JWT 按 RFC 8693 §2.2.2 映射为 `400 invalid_request`（带
`error_description`），不再返回 `401 invalid_token`。

## 4. admin 面

| 端点 | 行为 |
| --- | --- |
| `POST /admin/v1/providers` | `{id, tenant, tokenEndpoint, clientId, clientSecret, scopes[], agents[]?}`；secret 加密落库，响应只回 `hasSecret` |
| `PATCH /admin/v1/providers/:id` | 轮换 secret、调整 scope / agents；更新 provider version 并清空 token 缓存 |
| `DELETE /admin/v1/providers/:id` | 立即失效并清空 token 缓存 |
| `GET /admin/v1/audit?tenant=` | 审计摘要 |

provider 只管「谁能拿 token」；「能到哪个主机」由 profile `https` 规则决定，两者需同时配置。

## 5. 安全

1. **凭证不出代理**：client secret AES-256-GCM 落库（密钥环 current + previous，思路同
   `docs/policy-hooks.md` 的 `CONTROL_POLICY_SECRET_KEY`），AAD 绑定 `(tenant, provider id)`，防止
   密文在 provider 行间复制后跨租户/跨 provider 解密；access token 只在内存与网关请求头中，
   不落库、不进日志。
2. **全集群规则**：`https` 规则作用于该 profile 下所有 Actor；未登记 provider 的租户拿不到 token，
   网关返回 403，上游收不到请求（5.4a PoC 已验证 fail-closed）。
3. **confused deputy**：subject 来自网关签发的 Actor JWT，provider 来自 egress 规则，模型都无法
   选择；同租户内按 `agents` 收窄。
4. **SSRF / TLS**：Actor 只能到 egress 规则列出的上游主机；obo-proxy 只出站到登记的 `tokenEndpoint`，
   建连时做 IP 校验、不跟随重定向、不读代理环境变量（`netguard` 基线）。`/token` 通过
   `OBO_TLS_CERT_FILE`/`OBO_TLS_KEY_FILE` 启用 HTTPS（部署清单暴露 443）；OIDC issuer 与控制面
   反查客户端支持 `OBO_ISSUER_CA_FILE`/`OBO_CONTROL_PLANE_CA_FILE` 追加私有 CA；网关回源信任
   私有 CA 见总览 §6 Q22-4（ClusterTrustBundle `atenet-token-exchange-ca`）。
5. **审批**：调用上游走 Agent 已有的 HTTP 能力（bash / fetch），没有专门工具名；需要审批的集成方应
   把对应工具列进 `VELA_APPROVAL_TOOLS`，或通过 Policy Hook 收紧。
6. **审计 / 限流**：每次换 token 记 tenant / agent / provider / 结果，不落 token；未登记/未找到的
   provider 在指标与审计中折叠为有界值 `unknown`（仅已登记 provider id 作为标签）；每
   `(tenant, provider)` token bucket；指标 `obo_exchanges_total{provider,result}`。

## 6. 验收（实验室，真 Actor + 假上游 OAuth）

1. Agent 带占位头请求假上游 `/v1/me`，假上游断言收到 obo-proxy 换来的短期 token；Actor 内任何
   文件、env、工具结果都没有该 token。
2. 未登记 provider 的租户请求同一主机：obo-proxy 返回 `invalid_target`，假上游未收到带 token 的请求。
3. provider 限定 `agents` 后，其它 agent → 同上。
4. 删除 provider 后 → 同上；轮换 secret 后新 token 生效。
5. obo-proxy 停掉 → 请求失败，run 不 hang，`prepare-sleep` 正常。

TCK 不适用（无 wire 变更）。

## 7. 非目标

终端用户级授权与同意流程（Q21-4）；把 token 交给 Actor 或模型（Q21-5）；路径级访问控制（需要时
由上游 scope 或 Policy Hook 实现）；把 provider 配置搬进 Vela 控制面或 Console；Vault / KMS 后端。
