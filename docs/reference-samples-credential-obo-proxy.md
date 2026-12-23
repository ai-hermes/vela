# Reference sample：Credential / OBO Proxy

状态：**设计稿，待评审；尚未实现**（2026-12-24）。本文是 `docs/reference-samples.md` 的子设计，
定义批次 5.4 第二个参考样例「OAuth on-behalf-of / 凭证代理」。它不修改任何冻结协议 / 迁移。

## 1. 意图与用户故事

集成方想让 Actor / 工具调用上游服务（SaaS、内部 API），但**绝不把租户/用户的长期凭证
（refresh token、OAuth client secret）放进 Actor**——Actor 是模型驱动的、会跑未受限 shell，凭证一旦
在 Actor 环境/工作区出现就等同泄漏（`runtime/README.md` §0.10 的凭证边界）。

本样例给出一个外置 **OBO / 凭证代理**（broker）：

- 代理**集中持有**上游 OAuth 客户端与每租户/用户的 grant（refresh token / client credentials）。
- 只给 Actor 发**短生命周期、窄 scope 的委派令牌**（delegation token），Actor 用它换「短期上游
  access token」，或让代理直接**透传**上游调用、把 access token 到不了模型手里。
- 租户隔离、用户同意/吊销、密钥加密存储与轮换、全量审计都在代理内实现。

**集成方复制的是**：代理服务 + grant/密钥存储 schema + exchange/透传 API + 一个注册进自己 Vela
harness adapter 的 `obo.exchange`/`obo.request` 工具 + 部署清单（Secret / egress 规则片段）。

**明确不是 Vela 平台保证**：这不是「Vela 给 Actor 签发 workload identity（SPIFFE/mTLS）到第三方」，
也不是控制面的凭证管理能力。代理是独立服务；Actor 对它的身份是**注入的委派令牌**。若未来要真正的
actor workload identity 到第三方，那是单独的平台设计（见 §8 开放项）。

## 2. 架构与组件

```text
┌────────────── Vela 平台（不改）──────────────┐
│  control-plane（不参与数据路径）               │
│  Actor（harness adapter + 样例 obo 工具）      │──egress SNI──▶ obo-proxy ──▶ 上游 provider
│     ▲ 注入 VELA_OBO_DELEGATION（Secret env）  │        │                （exchange / 透传）
└─────┼────────────────────────────────────────┘        ▼
      ActorTemplate Secret                     Postgres(加密 grant) + 密钥环(签名/加密)
```

- **obo-proxy 服务**（`samples/obo-proxy/`）：独立进程。对外 `POST /v1/exchange`、`POST /v1/request`
  （透传），`GET /healthz|/readyz`；对内 admin 面（`/admin/v1/providers`、`/admin/v1/grants`，
  由集成方运维调用，不走 Vela 控制面）。Grant/令牌存 Postgres（密文），签名密钥与加密密钥分开。
- **obo 工具**（`samples/obo-tools/`）：`obo.exchange`（换短期 token，交还模型后由工具直接调上游）、
  `obo.request`（代理透传 upstream，模型只见有界响应，不见 token）。二者读 `VELA_OBO_ENDPOINT` +
  `VELA_OBO_DELEGATION`（仅进程内）。
- **egress**：profile `egressRules` 追加 `tlsPassthrough {hostnames:["obo-proxy.<ns>.svc.cluster.local"],
  ports:{numbers:[443]}}`。上游主机走代理出站，**不进** Actor egress（Actor 只能到代理，减少 SSRF
  面）。若集成方选 `exchange` 模式由 Actor 直连上游，则还需把上游主机加进 Actor egress——本样例
  **默认推荐 `request` 透传模式**，无需放开上游主机。
- **控制面触点**：无新端点。可选桥接：高危 scope 的交换前用 Policy Hook（`request.input`）+ 审批工具
  让人工批准（见 §4.4）；这只复用既有能力，不改契约。

## 3. 协议 / API 面

### 3.1 委派令牌（Actor → 代理的身份）

`Authorization: Bearer <delegation>`。签名令牌（ED25519/JWT），claims：

```jsonc
{ "iss": "vela-obo-sample", "tenant": "acme", "agent": "<uuid>", "aggregate": "default",
  "scopes": ["github:read_repo","docs:read"], "allowedSubjects": null,  // null=仅租户级 grant
  "jti": "...", "exp": 1700000000 }                                      // 短 TTL（默认 12h）
```

- 身份**只**来自 claims；工具传参里的 `subject/scope/provider` 只是「在令牌授权集合内的选择」，
  代理对 `provider`/`scope`/`subject` 都与令牌做**交集校验**，越界 403。
- 令牌经 ActorTemplate Secret 注入；不进 prompt、日志、egress、DB 明文。

### 3.2 `POST /v1/exchange`

请求（严格 JSON，未知字段 400）：

```jsonc
{ "provider": "github", "scopes": ["read_repo"], "subject": null, "audience": null }
```

成功 `200`：

```jsonc
{ "accessToken": "<short-lived, opaque, never logged>", "tokenType": "Bearer",
  "expiresAt": "2026-12-24T01:02:03Z", "scope": "read_repo", "upstreamSubject": "acme/automation" }
```

错误：`400 invalid arguments`；`401 invalid or expired delegation token`；`403 forbidden scope/subject
for this tenant`；`404 unknown provider/grant`；`409 consent required`（用户尚未同意该 scope，
走 §4.3 consent）；`410 grant revoked or expired`；`429 rate limit exceeded`；`502 upstream failed`；
`503 storage/provider unavailable`。代理**从不回退返回更长/更宽的 token**；上游不满足即失败。

### 3.3 `POST /v1/request`（透传，推荐）

```jsonc
{ "provider": "docs", "method": "GET", "path": "/v1/me",
  "query": { "limit": "10" }, "body": null, "maxResponseBytes": 65536 }
```

代理校验 `method ∈ {GET,POST}`、`path` 相对且无 `..`、`body ≤ 64 KiB`、`maxResponseBytes ≤ 256 KiB`，
换 token 后以**上游绑定 origin + allowlist path 前缀**发起调用，返回：

```jsonc
{ "status": 200, "headers": { "content-type": "application/json" }, "body": { "...": "..." } }
```

- `body` 只回 `application/json` / `text/*` 且 ≤ `maxResponseBytes`；其它 mediaType 回
  `{status, headers:{content-type}}` + 截断体或 `"body":"<binary truncated>"`。永不透传 `set-cookie`、
  `www-authenticate`。
- SSRF 防护：上游目标 host/port 由 provider 注册固定，不信任工具传的 host；path 前缀 allowlist；
  建连 IP 校验（拒绝回环/私网/链路本地，除非 provider 显式 allowlist），不跟随重定向，不走代理环境
  变量（整体对齐 `docs/agent-config-revisions.md` §4.3 的出站基线与 `policy-hooks.md` §1.2）。

### 3.4 Admin 面（集成方运维，不进 Vela 控制面）

| 端点 | 行为 |
| --- | --- |
| `POST /admin/v1/providers` | 注册上游：`{id, tokenEndpoint, clientId, clientSecretRef, pathPrefixes[]}`；密钥进密文存储，响应只回 `hasSecret` |
| `POST /admin/v1/grants` | 登记租户 grant：`{tenantId, provider, subject?, refreshTokenCiphertext 或 clientCredentials}` |
| `DELETE /admin/v1/grants/:id` | 吊销（立即失效 + 触发缓存失效） |
| `GET /admin/v1/audit?...` | 只读审计摘要 |

这些端点用独立 admin 凭证（`CONTROL_ADMIN_TOKEN` 风格，≥32 字符）；与 Vela 的 admin 体系解耦。

## 4. 安全模型

### 4.1 token 交换 / 委派

- **OBO**：租户级 grant = 客户端凭据（client credentials，服务到服务）；用户级 grant = 上游
  refresh token，代理做 refresh-token grant（或 provider 原生的 on-behalf-of / token-exchange）。
  参考实现支持 RFC 8693 token exchange 形状（`grant_type=urn:ietf:params:oauth:grant-type:token-exchange`）
  为可选后端。
- 换到的是**短期** access token（≤ 上游 TTL，代理不缓存明文 access token；透传模式下 token 只在
  单次请求内存在）。
- 委派令牌有 `exp`、`jti`，代理支持每租户吊销列表（撤销 `jti`/tenant），默认不实现 refresh 委派
  令牌（过期由 Secret 轮换续上）。

### 4.2 租户隔离

grant 以 `tenant` 为主键；exchange/request 只允许令牌 claim 的 tenant。`subject` 只能取该 tenant 已
登记 grant 的 subject；工具传的 `subject` 不在登记集 → 403。跨租户一律 404/403，不报存在性。

### 4.3 用户同意 / 吊销

- **同意**：集成方在自己的产品里跑 OAuth code/PKCE 流程，把得到的 refresh token 经 admin API 登记
  为 grant，并记录「已同意 scope」。代理不知道浏览器重定向细节（那是集成方 UI）。
- **吊销**：`DELETE /admin/v1/grants/:id` 删除 grant + 缓存失效；上游侧吊销由 `onDelete` 可选回调
  通知。上游突然 401（用户在外站吊销）→ 代理返回 `410 grant revoked` 给 Actor，工具把它作为 error
  结果交还模型并提示重新同意；**不回退到更宽权限 / 旧缓存 token**。

### 4.4 与 Vela 能力的衔接

- **Policy Hook / 审批**：对高危 scope，集成方把 `obo.exchange`/`obo.request` 放进
  `VELA_APPROVAL_TOOLS`（需人工 approve 才执行——这是既有 pending/审批能力，不需改协议），或在
  `request.input` 上挂 Policy Hook 做二次确认。这是复用既有能力，不是新契约。
- **egress TLS passthrough**：Actor 只到 obo-proxy（SNI 443）；上游连接由代理的出站（受 §3.3 SSRF）
  承担，Actor 的网络面保持最小。
- **Secret 注入**：`VELA_OBO_DELEGATION` 经 `ActorTemplate` Secret env 注入，复用既有 Secret 轮换
  流程（`control-plane/README.md`「credential 经 template Secret env 注入，不放 egress policy」）。

### 4.5 密钥存储 / 轮换 / 审计 / 限流

- 上游 `clientSecret` / refresh token 用 **AES-256-GCM** 落密文，密钥环独立（对齐
  `docs/policy-hooks.md` §1.1 的 `CONTROL_POLICY_SECRET_KEY[_PREVIOUS/_VERSION]` 思路）；签名密钥
  支持 current + previous 轮换（对齐 `docs/artifacts.md` §2 的「上一版保留过 TTL」）。
- 审计：结构化 slog，每条 exchange/request 记 `tenant/agent/aggregate/provider/scope/subject/结果/expiry/
  字节数`，**绝不落 accessToken/body 原文/委派令牌**。指标 `obo_exchange_total{provider,result}` 低基数。
- 限流：每 `(tenant,provider)` token-bucket；透传上限字节；exchange 结果不缓存明文。

## 5. 实现形状 / 部署 / 可选项

```text
samples/obo-proxy/
  proxy/                  # Go（推荐，与控制面一致）实现
    exchange.go request.go grants.go keystore.go audit.go
  deploy/
    service.yaml deployment.yaml secret.yaml      # 签名/加密密钥 + 委派令牌
    egress-rule.yaml                              # 追加 obo-proxy SNI 443
  test/                 # 单元 + 假上游 OAuth 集成
samples/obo-tools/
  index.ts              # createOboTools({endpoint}) -> obo.exchange / obo.request
  README.md
```

- **迁移**：代理自建 `providers`/`grants`/`audit` schema，**不进 Vela `migrations/`**。
- **本地**：`cd samples/obo-proxy && go run ./proxy` + 假上游 OAuth（`test/fake-upstream`）；curl 打
  exchange/request。
- **实验室**：部署代理 + 追加 egress + `ActorTemplate` env 注入 `VELA_OBO_ENDPOINT`/
  `VELA_OBO_DELEGATION` → suspend/resume → 真 model 请求让工具 `obo.request` 读上游，验证隔离。
- **可选性**：整件事可选；不装工具、不加 egress，Vela 行为不变。不新增 Vela 能力位。
- **v2 兼容**：纯外部调用；`subagent_call`/pending 不参与；子 subagent（`call_agent`）继承同一租户
  委派令牌（同 template Secret，agent/aggregate claims 不同）→ 默认能访问该租户的 grant，但越权
  subject/scope 仍被 `allScopes/subject` 交集挡住（见 §6.3）。

## 6. 具体子主题

### 6.1 exchange vs request（样例默认）

默认 `obo.request`（透传）：access token 不落到模型/工作区，SSRF 面最小，上游主机不进 Actor egress。
`obo.exchange` 仅当集成方需要 Actor 拿 token 直接调上游（例如 SDK 需要 token 才能工作）时用，此时
**必须**把上游主机加入 Actor egress 且接受更大的 SSRF 面。文档明确二者代价。

### 6.2 失败 / 回退

- 代理不可达 → 工具 error 结果（fail-closed），模型可稍后重试；不长等待、不钉 `prepare-sleep`。
- 上游 401/410 → `410 grant revoked or expired`，交还模型并提示重走同意；**不自动重试 stale token**。
- 同意缺失 → `409 consent required`。
- 限流 → `429`。
- 无任何 fail-open：代理返回不了就报错，绝不降级为「把上游长期凭证交给 Actor」。

### 6.3 subagent / 多 Actor

子 subagent（`call_agent` 派生，可能是 dedicated 子 Actor，同租户）持同一委派令牌（同租户 claims、
不同 agent/aggregate）。代理按 tenant 授权，`subject`/`scope` 交集仍强制 → 子级不可能放大权限；
如需子级更窄，集成方签发更窄的委派令牌（agent 维度附加声明），或 `oba` 工具用审批门禁。共享宽松
令牌的默认风险在文档里点明（「同租户所有 agent 默认同宽」是部署选择，不是隐性放大）。

## 7. 验收标准 / 测试计划

端到端（实验室，真 Actor + 假上游 OAuth）：

1. 模型调用 `obo.request` 读上游 `/v1/me` → 返回有界 JSON，模型可见，上游收到的是代理换的短期 token
   （假上游断言无长期凭据在请求里）。
2. 换 tenant A 的委派令牌去请求 tenant B 的 grant → `403`/`404`，假上游未被打。
3. 撤销 grant → 后续 `obo.request` 得到 `410`，模型提示重新同意。
4. `exchange` 请求一个令牌未授权的 scope → `403`，不返回 token。
5. 代理停掉 → 工具 error 结果，run 不 hang，`prepare-sleep` 成功。
6. SSRF：`obo.request` 传 `path=/../../etc` 或非法 host → 400，不发起出站。

测试分层：

- 单元：委派令牌验签/scope 交集、grant 加解密、rate limit、SSRF path/host 校验、审计字段无泄密。
- 集成（假上游 OAuth + init SQL）：exchange/refresh、吊销缓存失效、密钥轮换旧令牌仍可验。
- 实验室 e2e（手动/脚本）：上 1–6。
- **TCK 不适用**：无 runtime wire 变更。

失败模式与 runbook：令牌到期 → 轮换 Secret/委托令牌；上游 5xx → 查假/真 provider；密钥丢失 → 密文
grant 不可解，需重登（明确「密钥即 grant 可用性」）。实现时写 `samples/obo-proxy/README.md`。

## 8. 非目标 / 待决问题

**非目标**：真正的 Actor workload identity（SPIFFE/mTLS）签发到第三方；OIDC 用户同意 UI（PKCE 前端，
归集成方）；把 grant/provider 配置搬进 Vela 控制面/Console；把上游纳入 Vela artifacts/审计；给
runtime 加 `features.obo`；跨租户下的「代表用户」层级授权。

**待决问题（需人工 owner 拍板，不自行选解释）**：

1. **身份强度**：样例用「注入委派令牌」当 Actor 身份；真正的 workload identity（每个 Actor 一把
   SPIFFE 证书 / mTLS 握手）是平台级缺口，需决策是否将来做、由谁做。本样例不假装它已存在。
2. **委派令牌 per-tenant vs per-agent/aggregate**：dedicated 下同租户多 Actor 复用 template Secret，
  能否签发 per-aggregate 令牌要看 Substrate 是否支持 per-Actor Secret 注入（当前 template 级）；
   否则同租户默认同宽。需确认。
3. **`AgentConfigRevision` 是否加 `oboProviders`/`mcpServers`**：把端点/scope 纳入 Agent 配置
   （additive config schema）；本样例先用 env，列为可选演进项，需规范 owner 同意。
4. **上游凭证后端**：K8s Secret、Vault、还是加密 Postgres？样例默认加密 Postgres（自包含），生产
   建议外部 KMS/Vault——需 owner 选型。
5. **实现语言**：Go（推荐，与控制面一致）或 TS；标注为开放项。
6. **透传响应脱敏**：`obo.request` 返回体是否允许任何 `text/*`，还是要更严格 allowlist？默认 JSON +
   `text/*` 有界，需确认。

**已知 gap / 与现状的对齐（不是规范冲突）**：Vela 无「Actor 到第三方」的身份原语，只有控制面→
ate-api 的 Pod identity mTLS；本样例用委派令牌补齐，写成样例设计而不是平台规范变更。