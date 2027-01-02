# OBO 凭据代理治理与 credentialEnv 迁移方案

状态为待维护者审批的设计提案。目标是将 OBO（on-behalf-of）代理升级为外部工具访问受保护 HTTP API 的推荐路径。Actor 使用自身绑定的权限，代理负责装载并注入上游凭据。此处授权主体为租户与 Agent。
[#190](https://github.com/ai-hermes/vela/issues/190) · [#167 P2](https://github.com/ai-hermes/vela/issues/167)

## 一、现状与契约边界

- `Profile.CredentialEnv` 把引用名映射到**控制面进程**的环境变量。`NewResolver` 用 `os.Getenv` 装载值，`clientFor` 按 binding 的 `CredentialRef` 取值；`Client` 把它作为调用 Runtime 的入站 bearer。Actor 模板另行设置匹配的 `VELA_API_TOKEN`，外部 API 密钥也可能由运维另行配置到模板。迁移需要分别盘点这两个方向。
  [Resolver](../control-plane/internal/actor/resolver.go) · [Client](../control-plane/internal/actor/client.go) · [Profile 示例](../control-plane/deploy/profiles.local.json) · [Actor 模板](../runtime/deploy/substrate/actor-template.json)
- OBO 样例由 Substrate egress 网关在换票时签发 Actor JWT。`exchange.Service.Exchange` 验签、反查绑定，并按租户、provider 和 Agent 授权。网关经 `POST /token` 取得上游 token 并注入请求头。样例的 `obo.providers` 存放加密的 OAuth client secret，`obo.audit_events` 存放本地摘要。换票请求只提供 provider audience 等换票参数，代理看不到实际 HTTP 请求路径，也无法凭换票审计证明网关对每个请求都做了注入。
  [参考设计](reference-samples-credential-obo-proxy.md) · [Exchange](../samples/obo-proxy/internal/exchange/exchange.go) · [样例数据库](../samples/obo-proxy/internal/store/migrations/0001_init.sql)
- Runtime v1 的入站 bearer 已冻结，v2 保留该鉴权并禁止 Runtime 主动调用控制面。现行 dedicated 设计允许用 ActorTemplate Secret env 注入凭据。本提案把**禁止长期上游凭据进入 Actor env**作为目标基线，生效前由维护者批准并更新对应规范。移除 Resolver 的 env 来源和改造 Runtime 入站 bearer 装载分别迁移，后者受 D6 的契约评审约束。
  [Runtime v1](runtime-protocol.md) · [Runtime v2](runtime-protocol-v2.md) · [Dedicated Actor §6](dedicated-actors.md#6-egress-policy-管理)

## 二、Actor 身份认证与网络边界

### 2.1 Dedicated 与 Shared 共用绑定身份

推荐将受保护调用送到集群内 OBO HTTP 代理。Substrate egress 网关通过专用、双向认证的 TLS 连接送入请求，并投影短期 Actor JWT。代理验证网关服务身份与所属集群、允许的 issuer/JWKS、ES256 签名、专用 `aud=vela-obo`、`exp`、存在时的 `nbf`，以及签名中的 atespace、Actor 名、UID 与 `sub` 的一致性。JWT 仅在网关至代理链路传输。上线门槛是实测网关对代理入口剥离调用者传入的身份头，并只写入与当前 Actor 连接绑定的身份；样例的占位头替换需单独验证能否满足该门槛。建议 JWT 有效期上限 5 分钟，验签与复查时均检查时效。网关可以复用 JWT，`jti` 不能当作单次请求标识。
[参考样例 §3](reference-samples.md#3-身份网关注入-actor-jwt--控制面反查q22-1q22-2)

控制面仍以 `actor_bindings` 为身份事实源。派发使用 pinned binding 的 `tenantId`、`agentId` 并校验与请求一致；OBO 从可信集群和签名坐标反查同一 binding，得到 `(tenantId, agentId, bindingId, actorUid)`。Runtime 的 `submissionIdentity` 继续服务于工具幂等键及恢复。请求中的身份头、prompt、环境变量、revision 和工具上下文均无权改变代理解析出的身份。
[#184](https://github.com/ai-hermes/vela/issues/184) · [Actor 下发 §3.1](actor-delivery.md) · [Runtime v2 §7.5](runtime-protocol-v2.md#75-submission-identity) · [Dispatcher](../control-plane/internal/worker/dispatcher.go)

| 模式 | OBO 绑定验证 |
| --- | --- |
| Dedicated | 签名 UID 必须对应 aggregate 当前有效的 `active_binding_id` 和 generation。只允许经维护者确认的可服务状态，并检查请求时的禁用、停用及围栏状态。重建或 reset 后仅新绑定可授权，retired、删除中及历史 UID 拒绝。 |
| Shared | 一个物理 Actor UID 只允许绑定一个租户的一个 Agent。注册及反查均要求唯一归属，发现历史重复或无法判定时拒绝该 Actor 启用 OBO。同一 Actor 的所有 aggregate 与进程共享 Agent 权限。需要可信 aggregate 隔离时使用 Dedicated。 |

现有 `GET /admin/v1/actor-bindings/lookup` 是带 admin bearer 的样例查询，返回租户、Agent、隔离模式和可选 aggregate/generation。生产建议由受限服务身份读取与该查询共享事实源的专用投影，按 cluster、atespace、Actor 名和 UID 严格匹配，显式校验当前 binding、Agent 和租户状态及适用的全局停用。现有查询没有返回 binding ID，且 dedicated generation 通过 LEFT JOIN 得到，不能单靠它证明当前归属。OBO 首版每次请求查权威状态，凭据缓存命中也要核对；存储不可用或多行匹配时拒绝。若投影需要新增内部接口，先评审服务鉴权，保持现有 API 契约。
[查询](../control-plane/queries/registry.sql) · [样例查询处理器](../control-plane/internal/api/actor_lookup.go) · [返回结构](../control-plane/internal/domain/registry.go)

### 2.2 EgressPolicy 与凭据流

```text
Actor → per-Actor EgressPolicy / Substrate 网关 → 集群内 OBO HTTP 代理 → 受保护上游
                                 网关服务身份 + Actor JWT ↗      ↘ Secret 后端 / 必要的 IdP
```

- Actor 策略放行精确的 OBO 服务地址及端口，以及审批过的直连依赖，例如 PostgreSQL 或 LLM 网关。受保护上游及其等效入口从直连规则中移除，直连服务不得承载通用转发。代理数据入口仅接受已验证的网关服务，Actor 侧无法直接访问管理、身份反查、审计写入与 Secret 后端。代理通过独立网络策略约束到登记的上游、IdP 和必要的内部依赖。
- Dedicated 沿用每 Actor 独立策略及 profile 模板的漂移对账。共享同一 profile 的 Actor 群体一同受模板变更影响，启用前先核对覆盖范围。Shared 逐 binding 核对已注册 Actor 的有效策略和 UID，运维按受控流程更新存量规则。只有实际策略验证通过的 binding 才能切换到 OBO。
- OBO 校验实际方法、规范化后的路径与固定目标，清理调用者提供的应用凭据头，依规则注入上游凭据并仅向已验证的 HTTPS 目标发送。上游跳转由代理终止，客户端后续调用重新走完整授权。代理拒绝通用隧道及调用者指定任意主机、端口或转发目的地。只接入已验证不会在响应头、正文或错误页回显凭据的上游。
- JWT、上游 token 与 API key 仅在各自受信链路和所需的服务内存中流转。TLS、验签、绑定、授权、Secret 或审计任何一步无法确认时，受保护请求停止。故障回退只切换到兼容版本的受控代理。

现有 egress 代码校验 `https`/`tlsPassthrough` 及凭据头配置。D1 需要实测受支持 Substrate 版本能提供上述可信身份投影及网络限制，再决定受保护入口。只复用 `/token` 的主机级授权无法满足路径级约束。
[Dedicated Actor §6](dedicated-actors.md#6-egress-policy-管理) · [Egress 校验](../control-plane/internal/actor/egress.go) · [Runtime 部署说明](../runtime/deploy/substrate/README.md) · [Lab shared/dedicated 路径](../samples/e2e/README.md)

## 三、授权策略与凭据后端

### 3.1 路由、授权与策略发布

- 建议用 PostgreSQL 保存运营维护的路由和租户授权。路由以 `routeId` 映射固定 HTTPS origin、允许方法和路径前缀。工具通过形如 `/routes/<routeId>/<path>` 的代理地址调用，代理取实际将要转发的路径做授权。授权以 `(tenantId, agentId, targetHost, pathPrefix, credentialRef, scope)` 绑定路由及对应凭据，另有状态和单调策略版本。每个 Agent 必须显式授权。scope 由匹配规则固定并受后端凭据许可 scope 约束。无匹配、冲突或目标归属不明时默认拒绝。
- 以代理实际转发的规范化路径按段匹配前缀。例如 `/v1/docs` 包含 `/v1/docs/123`。拒绝歧义路径，并统一用于校验和转发。query 不授予权限，请求的 Host、转发头和 query 都不能覆盖固定 origin。代理对上游验证 TLS 和连接目标，遵循现有样例的受限出站原则。
- 运维事务内校验整批规则并发布版本。各副本可监听版本变更并定期校准，原子切换完整快照。首版每次使用缓存前查权威版本，读取失败或版本不一致时暂停该路由，直到装载并验证对应版本。请求在获取凭据后、注入前重新核对绑定、授权与凭据版本；已放行的在途请求可以结束，策略回退作为一次新版本发布。后续若要改为有界缓存，评审可接受的撤销延迟并实测再启用。
- #177 的 HTTP `mcpServers` 可声明经审查的 `credentialRef` 或 OBO `audience`，用于把已登记的工具 URL 映射到代理路由。值是非密钥引用，纳入 revision 的规范化与 digest。revision 登记和物化只负责选择路由，恢复旧 revision 时也按现行策略授权。stdio 或任意 shell 子进程若需 HTTP 出站，同样受 Actor 网络与代理约束。现有 binding 的 `credentialRef` 用于入站 bearer，当前 revision schema 里的 OCI skill `credentialRef` 用于 registry 拉取，三者按用途各自解析。
  [#177](https://github.com/ai-hermes/vela/issues/177) · [Revision schema](agent-config-revisions.md#2-配置-schema-与-rfc-8785-规范化) · [Runtime v2 §7.3](runtime-protocol-v2.md#73-config配置版本引用)

### 3.2 Secret 装载、缓存与轮换

推荐首版用 K8s Secret 只读目录投影到代理，由运维显式将逻辑 `credentialRef` 绑定到专用 Secret 及 key。外部 Secret Manager 可由代理服务身份按引用读取指定版本；两种方式都只给代理该凭据所需的读取权限。策略库保存引用和版本元数据。Secret 内容、派生 token 及私钥禁止进入 revision/bundle、Actor env、Actor 启动参数、审计、访问日志或 trace。OAuth client credentials 只用于向登记的 IdP 换取上游 token，静态 API key 只在代理发往其授权目标的请求上使用。

轮换时先发布新的后端版本，逐副本加载验证后发布新的授权版本。派生 token 的内存缓存按 `(tenantId, credentialRef, credentialVersion, upstreamAudience, scopes)` 隔离，TTL 取上游到期时间与配置上限的较小值；无可靠到期时间则每次换取。版本变更时弃用旧缓存及未完成换票结果。确认切换和在途请求排空后，在上游撤销旧 key/secret；紧急撤销先禁用路由并清除缓存，再按提供方能力撤销已签发 token。Secret 缺失、不可读或版本未就绪返回通用不可用错误并审计。

## 四、#189 审计接入

### 4.1 事件与字段白名单

事件名和租户投影为本提案新增项，按 #189 单独评审。代理每次成功注入、已处理的访问拒绝、凭据装载失败均生成一条事件。`credential_obo.injected` 表示代理已准备好注入后的请求并获得审计持久接收确认，随后才允许向上游发送。上游状态码、网络超时或业务操作是否成功由业务链路解释。缓存命中仍记录每次注入。
[审计设计](audit-events.md) · [租户查询契约](api-contract.md#proposed-tenant-audit-events-additive-189)

| 事件 / result | 归属 | 持久化 `attrs` 白名单（另加公共字段） |
| --- | --- | --- |
| `credential_obo.injected` / `success` | 已验证来源租户 | `agentId`、`bindingId`、`actorUid`、`routeId`、`policyVersion` |
| `credential_obo.denied` / `denied` | 能确认的来源租户；未确认来源进受限平台链 | 已确认时写 `agentId`、`bindingId`、`actorUid`；`reasonCode` 限 `invalid_identity`、`expired_identity`、`inactive_binding`、`target_not_allowed`、`grant_denied`、`rate_limited` |
| `credential_obo.unavailable` / `failure` | 能确认的来源租户；未确认来源进受限平台链 | 已确认时写 `agentId`、`bindingId`、`actorUid`、`routeId`、`policyVersion`；`reasonCode` 限 `credential_missing`、`credential_unavailable`、`binding_unavailable`、`policy_unavailable` |

公共字段为服务端时间 `occurredAt` 与代理生成的 UUID `attemptId`。租户链顶层 `tenant_id` 取已验证来源，`actor` 使用 `runtime`，无法确认身份的平台事件用 `system`。跨租户尝试只记来源链上的 `grant_denied`，与普通无授权请求使用相同客户端响应；过期或无效 JWT 不用于推断租户。若受保护请求在到达代理前被网关拒绝，需由可信网关提供相同范围的拒绝事件；普通网络层丢包由 egress 观测覆盖。

租户可见 `attrs` 建议限 `attemptId`、`agentId`、`reasonCode`，沿用 #189 的顶层时间及分页格式，新增事件获批前保持现有投影。路由 ID 只在确认来源获授权时记录，来自服务端登记。日志与证据只接受白名单字段，省略原始 host/path/query、请求头、正文、JWT claims、错误详情、Secret 引用和其他租户标识。指标标签使用有界枚举。
[租户白名单](audit-events.md#tenant-visibility)

### 4.2 持久化、容量与故障语义

- 推荐代理使用最小权限的内部审计写入入口，受限接收端校验调用身份、字段及可信授权上下文后批量提交 #189 outbox，返回逐事件持久 ACK。消费端沿用 `AppendPendingAuditEvents` 追加租户或平台链。以 `(producer, attemptId)` 作为全局来源键，交付重试沿用事件和时间，实际重复调用各自产生 ID。禁止代理获得通用 admin token 或写审计链表权限。
- 入口按小批次提交，调用等待时设上界。限制每租户并发与全局积压，给确定的拒绝留出审计容量。注入成功与已接收的鉴权拒绝、缺凭据事件全部入队，采样仅用于重复运行诊断。超过接收容量的请求在进入鉴权和注入之前拒绝并计数，受保护流量不以静默丢审计换取可用性。链追平异步，持续监控 outbox 积压和最老事件年龄。
- 成功写入 ACK 前，代理不发送上游请求。outbox 不可写或审计关闭时，返回通用不可用；拒绝仍生效，通过有界结构化日志及 `vela_audit_write_failures_total{stage="obo_outbox"}` 告警审计缺口。已提交的事件可由消费者恢复并去重。此取舍沿用 #189 D5 的先入 outbox、再让结果生效，具体入口、限额和故障语义交 D4 确认。

[Outbox 写入、消费与积压](../control-plane/internal/store/audit.go) · [#189 D5](audit-events.md#decisions)

## 五、credentialEnv 迁移与发布验收

### 5.1 预警与阶段门槛

在启动调用 `actor.LoadProfiles` 的路径上，严格解码后检查非空 `credentialEnv`，在 Resolver 解析引用前按 profile 和有效配置版本发出一次结构化告警 `credential_env_in_use`。未来如引入重载，在配置候选加载时按相同规则检查。告警字段限受控的 profile 标识、引用数及阶段，省略引用名、环境变量名和值。建议暴露低基数 gauge `vela_credential_env_profiles`（当前有效配置中使用旧字段的 profile 数）和 counter `vela_credential_env_in_use_total`（匹配加载次数）；聚合告警按部署取最大 gauge，避免副本重复计数。
[加载入口](../control-plane/cmd/control-plane/main.go) · [Profile 校验](../control-plane/internal/actor/resolver.go)

| 阶段 | 操作与进入下一阶段的条件 |
| --- | --- |
| 共存过渡期 | 盘点 profile 引用、ActorTemplate 和存量 Actor 中的上游凭据使用者。给每个工具登记路由与 Secret 引用，按 Shared/Dedicated 分批验证代理、审计与有效 egress；切换该批 Actor，重建或换模板清除旧 env，并检查休眠/唤醒后不会恢复旧值。确认直接持有的旧上游凭据已撤销。入站 bearer 的 Resolver 来源同期迁到拟议的受控密钥提供方式，先在保留现有 wire 的测试中验证。 |
| 默认拒绝新增 | 启动/配置验证默认只允许经运维确认的存量 profile/ref 名单；新增 profile 使用该字段、为存量新增引用或重新启用已迁移引用均拒绝。上游 OBO 路由无 env 回退。兼容名单由运维维护、带到期及退出指标。名单清空、连续一个发布周期 gauge 为零并验证回滚版本可读新配置后，才进入移除。 |
| 全面移除 | 删除 `Profile.CredentialEnv` 及 Resolver 的 env 解析、兼容名单和相应引用，严格解码拒绝旧字段。迁移 binding 所指的入站 bearer 来源并验证注册、派发、探活、休眠和恢复。彻底移除 Actor 进程长期入站 bearer env 的门槛由 D6 决定。更新安全基线和运维文档，回滚保持代理出站和新凭据来源可用。 |

`VELA_API_TOKEN` 是当前 Runtime 入站验证配置。内置 Runtime 和第三方部署可能依赖 env 装载。D6 须裁定是否分开交付 Resolver 去 env 与 Runtime 去 env，以及兼容装载的契约边界；在明确前保留现有入站鉴权。PostgreSQL、LLM 等现有依赖若仍持有长期凭据，按用途登记并逐项迁移，不能据 OBO 验收宣称整个 Actor 的进程环境已经无密钥。
[Runtime v1 鉴权](runtime-protocol.md) · [内置 Runtime 装载](../runtime/src/server.ts)

**P7c（#188）批准清单实现**：启动时从 `CONTROL_CREDENTIAL_ENV_EXEMPTIONS_FILE`（JSON 数组，元素为 `{"profile","keys","expiresAt"}`，严格解码拒绝未知字段）读取运维维护的存量名单；未配置该文件时默认拒绝一切 `credentialEnv` 使用（fail-closed）。profile 的每个 `credentialEnv` 引用都必须出现在名单对应 profile 的 `keys` 中且 `expiresAt`（RFC3339）未过，否则 control-plane 启动失败；为存量新增引用或重新启用已到期引用同样拒绝。告警与指标沿用本节 `credential_env_in_use`、`vela_credential_env_profiles`、`vela_credential_env_in_use_total`，拒绝与告警均不包含引用名、环境变量名或值。

**升级与运维操作（P7c）**：任何仍使用 `credentialEnv` 的部署在升级前必须配置 `CONTROL_CREDENTIAL_ENV_EXEMPTIONS_FILE`，否则 api/dispatcher/reconciler（及带 bootstrap 的 migrate）启动失败。仓库随附配置仅批准现有 `substrate`/`vela` 一对，`expiresAt` 为 `2028-01-01T00:00:00Z`（本规范未设数字上限，仓库清单取 12 个月窗口）：本地 quickstart 使用 `control-plane/deploy/credential-env-exemptions.local.json`（见 `control-plane/README.md` 导出步骤）；Kubernetes 使用 `control-plane-credential-env-exemptions` ConfigMap，挂载到 `/etc/control-plane-exemptions` 并通过 `CONTROL_CREDENTIAL_ENV_EXEMPTIONS_FILE=/etc/control-plane-exemptions/credential-env-exemptions.json` 指向它（api/dispatcher/reconciler Deployment 与 migrate Job 均已接线）。存量部署升级时需应用新 ConfigMap 与更新后的 Deployment/Job；到期前运维必须续期新的带日期条目或迁移到 `credentialFiles`，否则到期后启动失败。

**CredentialFiles 格式规则与运维注意（P7b，#392）**：`credentialFiles` 把 credential reference 映射到控制面进程可读的只读文件路径（相对控制面工作目录解释，通常由挂载提供），仅启动装载 profile 时读取一次。文件必须是常规文件且大小 ≤64KiB；内容去除首尾空白后即为入站 bearer token，长度 ≥16 字符，且不得包含 CR/LF/NUL。任一条件不满足（含引用或路径为空、路径含 NUL）都按"该引用未配置"处理，profile 装载失败，错误不泄露路径或值。回滚与轮换注意：合入 #392 之前的旧版本控制面对 profile 严格解码，遇到未知字段 `credentialFiles` 会拒绝整个 profile，回滚前必须先移除或迁移该配置；凭据文件只在启动时读取，Secret 轮换后必须重启 control-plane 才生效。

### 5.2 受支持组件清单与 Lab 验收

- 受支持组件复用样例的 OIDC 验签、受限出站及 OAuth 换票能力，在代理内部使用换票结果。发布清单包括版本化镜像、集群内 Service、Deployment、最小权限 ServiceAccount/RBAC、网络策略、非密钥 ConfigMap、按引用提供的 Secret/TLS/CA、监控和运维手册。样例已有 Deployment、Service 和配置模板可供复用。运维手册覆盖配置发布、凭据轮换、灰度、撤销及回滚。
- `/healthz` 只检查进程可服务，`/readyz` 限时检查有效策略、签发方信任、身份解析、Secret 后端和审计接收能力。单条路由缺 Secret 关闭该路由并计数，其余已就绪路由可继续服务。探针和指标仅暴露健康状态及有界计数。
- 继承 Lab 的假上游和计数器，正反用例均用确定性的工具调用和上下游证据断言。对 Shared 和 Dedicated 各跑一遍。记录请求关联标识、策略版本、计数变化和审计链结果。
  [样例部署](../samples/obo-proxy/deploy/kubernetes/README.md) · [探针实现](../samples/obo-proxy/internal/httpserver/server.go) · [Lab 脚本](../samples/e2e/run-lab-e2e.sh)

| 用例 | 通过条件 |
| --- | --- |
| 代理访问成功 | 真实 Actor 经生效 egress 策略走代理，假上游验证代理注入的 fixture 凭据并返回 200。重复请求覆盖 token 缓存命中，每次调用各有 `credential_obo.injected`。受保护目标的直连路径不可达。 |
| Actor env 无该凭据 | 使用独一的测试凭据与派生 token。受控探针分别检查真实 Runtime 进程环境与工具子进程环境，以及模板/挂载、工具结果和日志，仅输出匹配计数。首次启动、重建及正常唤醒后匹配均为零。 |
| 跨租户拒绝 | A、B 分别使用真实绑定，A 的路由/凭据只授权给 A。B 请求同一目标并附带 A 的身份提示仍被拒绝，A 的上游计数不变；只在 B 的链记录安全拒绝事件。另用集成 fixture 断言过期 JWT、失效 UID、未授权路径和域名及缺 Secret 均无上游流量。 |

### 5.3 P7d 退出检查清单

P7d（删除 `Profile.CredentialEnv` 及 Resolver 的 env 解析、兼容名单与相应引用，严格解码拒绝旧字段，更新基线文档）只有在以下门槛全部在 Lab 上以可观测证据通过后才可开工。观测沿用 §5.2 的 Lab 设施与 D1–D3 的取证模式（`samples/e2e/`，每次运行记录证据 JSON 并给出 run id）。发布周期按仓库现行发布节奏取一个完整周期，须覆盖至少一次配置重载、一次 control-plane 重启与 Actor 休眠/唤醒。

| 门槛 | Lab 观测方法 | 通过条件 |
| --- | --- | --- |
| 存量名单为空 | 以 P7c 的 `CONTROL_CREDENTIAL_ENV_EXEMPTIONS_FILE` 配置空名单（或仅含已迁移 profile 的名单），启动 control-plane 并抓取启动日志与 `/metrics` | 启动日志无任何 `credential_env_in_use`（WARN/ERROR）事件；`vela_credential_env_profiles{status="approved_active"}`、`{status="expired"}`、`{status="unapproved"}` 均为 0；无 profile 因 fail-closed 被拒 |
| gauge 连续一个发布周期为零 | 在 Lab control-plane 的 `/metrics` 端点按固定间隔连续抓取 `vela_credential_env_profiles` 与 `vela_credential_env_in_use_total`，覆盖配置重载、重启、Actor 休眠与唤醒 | 连续一个完整发布周期内三个 status 的 gauge 恒为 0，且 `vela_credential_env_in_use_total` 不再增长；采样间隔 ≤ 告警窗口，留存带时间戳的采样序列 |
| 回滚版本可读新配置 | 保留 P7d 之前的 control-plane 镜像作为回滚候选，用移除 `credentialEnv` 后的新配置启动它；若回滚目标为 #392 之前的版本（严格解码拒绝 `credentialFiles`），先按回滚 runbook 还原/移除 `credentialFiles` 配置再启动 | 回滚版本能正常启动并服务，或文档化的降级步骤在 Lab 演练通过并留证；反向同样验证：P7d 新二进制对仍含 `credentialEnv` 的旧配置严格解码拒绝，升级失败模式写入运维文档 |
| 入站 bearer 迁移验证 | 把 `control-plane/deploy/` 的 profile 指向 `credentialFiles` 并挂载 Secret，跑注册、派发、探活、休眠与恢复的 Lab 用例 | 新入站凭据来源在注册、派发、探活、休眠与恢复全路径可用，v1 wire 行为不变（#392 已验证的端到端行为在 Lab 复现） |

## 六、后续实现 PR 与显式授权

设计定稿并取得维护者显式授权后，按下表提交单一目的 PR（各自含聚焦测试，目标 ≤500 行）。涉及既有 migration 的调整只通过新增 migration 实现。冻结契约若仍存在冲突或歧义，由维护者先定规范。

下表“状态”列为截至 2027-01-02 的交付快照（PR 链接），P7d 为当前唯一未开工的行；其开工门槛见 §5.3，剩余拆分与顺序见 §8。

| PR | 可独立验证的增量 | 需显式授权的边界 | 状态（2027-01-02） |
| --- | --- | --- | --- |
| P1 | OBO 专用绑定投影及拒绝旧 UID、禁用和 Shared 多归属测试 | 服务鉴权；若增加内部端点，先确认接口契约 | ✅ 合入 [#386](https://github.com/ai-hermes/vela/pull/386)（VELA-176）；投影端点/服务鉴权与逐请求反查接线仍未开工 |
| P2 | 代理的可信网关身份校验和 HTTP 路由，使用 fixture 验证目标和路径约束 | 网关身份信任与认证；任何 Substrate 或 egress 配置改动另进 P6 | ⚠️ 核心包随 [#330](https://github.com/ai-hermes/vela/pull/330) 合入（来源 [#306](https://github.com/ai-hermes/vela/pull/306)，`samples/obo-proxy/internal/httproute`）；代理入口与受限出站传输接线、网关投影 Lab 验证未开工 |
| P3a / P3b | 两个 PR 分别验证授权版本发布/撤销，以及 Secret 装载/轮换与缓存失效 | 凭据装载及网络访问安全基线，真实 Secret 配置由运维授权 | ⚠️ 核心包随 [#330](https://github.com/ai-hermes/vela/pull/330) 合入（来源 [#310](https://github.com/ai-hermes/vela/pull/310) `policycache`、[#312](https://github.com/ai-hermes/vela/pull/312) `upstreamauth`）；PG 策略发布与代理接线、真实集群投影/多副本轮换验收未开工 |
| P4a / P4b | 两个 PR 分别验证 #189 受限接收与幂等接入，以及代理的每次注入审计、租户投影与失败降级 | 审计接收鉴权、#189 新事件及租户字段白名单评审 | ⚠️ 核心包随 [#330](https://github.com/ai-hermes/vela/pull/330) 合入（来源 [#315](https://github.com/ai-hermes/vela/pull/315) `auditoutbox`）；#189 受限接收服务与 DB 事务、容量告警、租户查询接线及代理入口接入未开工 |
| P5 | #177 HTTP MCP 引用接线与 schema/digest 校验，验收旧 revision 的实时授权 | #177 与配置物化就绪；涉及公共契约则先评审 | ⚠️ schema/digest 部分随 [#330](https://github.com/ai-hermes/vela/pull/330) 合入（来源 [#309](https://github.com/ai-hermes/vela/pull/309)，`mcpServers` 校验入 JCS digest）；mcpServers → OBO 路由接线与旧 revision 实时授权验收未开工 |
| P6a / P6b | 两个 PR 分别交付受支持组件清单与探针，以及 Shared/Dedicated egress 接入与 Lab 三项验收 | P6a 触及 `control-plane/deploy/` 和集群配置；P6b 触及 egress policy、Substrate 及 `runtime/deploy/substrate/`，若改 profile 模板还触及 `control-plane/deploy/` | ⬜ 未开工（样例部署清单与 `/healthz`、`/readyz`、Lab e2e 脚本已存在，但发布级清单、RBAC/网络策略/监控与三项验收未交付）；P6 尚未获维护者授权，见 [#190 维护者备注](https://github.com/ai-hermes/vela/issues/190) |
| P7a / P7b / P7c / P7d | 四个 PR 依次交付加载告警与指标、兼容的入站凭据新来源、存量名单和默认拒绝新增、删除旧字段及更新基线文档 | 安全基线、入站鉴权/凭据；如换部署配置或 Runtime 模板，明确授权 `control-plane/deploy/` 与相应 Runtime 部署目录 | P7a ✅ 随 [#330](https://github.com/ai-hermes/vela/pull/330) 合入（来源 [#308](https://github.com/ai-hermes/vela/pull/308)，告警与 `vela_credential_env_profiles`/`vela_credential_env_in_use_total`）；P7b ✅ 合入 [#392](https://github.com/ai-hermes/vela/pull/392)（VELA-184，D6=A）；P7c 🟡 开放 [#398](https://github.com/ai-hermes/vela/pull/398)（VELA-188，review 中）；P7d ⬜ 未开工（本准备卡 VELA-200 前置） |

## 七、维护者待决项

| 决策 | 候选及取舍 | 推荐 |
| --- | --- | --- |
| D1 · 代理形态及可信 Actor 证明 | A. 集群 HTTP 代理 + 网关 mTLS/短期 Actor JWT，能看到实际路径，须验证网关投影。B. 现有 RFC 8693 换票 + 网关执行路径授权与逐请求审计，改动集中在网关，需证实网关具备对应能力。C. 控制面签发与可信连接绑定的短期 capability，scope 更细，额外引入签发、交付及恢复机制。 | A。网关投影未验证前不启用，先用 Lab 确认。 |
| D2 · 授权和撤销传播 | A. PG 版本发布 + 每次核对权威版本，撤销窗口小，增加读负载。B. PG 版本发布 + 通知与有界 TTL，降低请求开销，但需接受撤销窗口。 | A。用 Lab 吞吐验证容量，达到瓶颈再评审 B。 |
| D3 · Secret 后端 | A. K8s Secret 投影，依赖少，需验证多副本更新与版本切换。B. 外部 Secret Manager，集中权限与轮换，增加后端和服务身份依赖。 | A 作为首版，接口按版本读取以保留 B。 |
| D4 · #189 写入与租户投影 | A. 受限接收后持久入 outbox，再注入，租户只见最小投影。B. 代理本地持久队列后异步汇入，降低依赖延迟，需要持久卷、重放及丢失治理。C. 与 A 同步入队，首版仅运营侧可见，租户查询延后。 | A。确认平台事件、字段白名单和过载阈值。 |
| D5 · legacy 淘汰节奏 | A. 审批存量名单并设置到期，用指标验收后删除。B. 固定版本一次强制迁移，兼容代码更少，遗留部署切换和回滚压力更大。 | A。确定存量名单负责人、到期日和发布门槛。 |
| D6 · 入站 bearer 迁移边界 | Resolver 侧已裁定 A（[#190 维护者评论](https://github.com/ai-hermes/vela/issues/190)，2027-01-01）并随 P7b 实现（[#392](https://github.com/ai-hermes/vela/pull/392)）：先移除 Resolver env 来源、保持 v1 wire、隔离兼容装载器。Runtime 侧（`VELA_API_TOKEN` 入站 bearer env）仍待裁定，选项见 §7.1。 | Resolver 侧按 A 实施；Runtime 侧推荐 §7.1 的 A2（P7d 只做 Resolver 侧，Runtime 去 env 单独后续卡）。 |

### 7.1 D6 Runtime 侧选项（VELA-200 待裁定）

Resolver 侧已经按维护者裁定（#190 评论，2027-01-01）为 A 并随 [#392](https://github.com/ai-hermes/vela/pull/392)（P7b）实现：`Profile.CredentialFiles` 受控文件新来源已上线，Resolver env 来源隔离为兼容装载器，v1 wire 不变。§7 D6 表中“未定”的剩余部分是 **Runtime 侧**：`VELA_API_TOKEN`（`runtime/src/server.ts`、适配器、SDK 与第三方部署经 env 装载的 Actor 入站 bearer）何时、以何种契约移除。

| 选项 | 取舍 |
| --- | --- |
| A1 · 随 P7d 同批移除 | 一次切干净，基线文档一次更新；但 P7d 范围变大，触及 `runtime/deploy/substrate/`、适配器与 `control-plane/deploy/`（授权边界扩大），所有受支持 Runtime 与第三方部署须同步适配，回滚面大，与 §5.3 的“回滚版本可读新配置”门槛相互牵扯 |
| A2 · 先 Resolver 后 Runtime（推荐） | P7d 只做 Resolver 侧（删除 `Profile.CredentialEnv` 与 Resolver env 解析、兼容名单与引用，严格解码拒绝旧字段）；`VELA_API_TOKEN` env 保留并文档化为已知遗留，Runtime 去 env 作为单独后续卡、逐 Runtime 评审受控装载契约后开工。P7d 三门槛（§5.3）全部可在不动 Runtime 部署的情况下于 Lab 观测，回滚窗口小；代价是 Actor 进程环境在一段窗口内仍含入站 bearer env，安全基线需明确“入站 bearer env 为已知遗留、上游出站凭据已禁止”的边界，P7d 的“彻底移除 Actor 进程长期入站 bearer env”验收项顺延到后续卡 |
| B · 同批完成（保留原选项） | 删除 `credentialEnv` 与删除 Actor 入站 bearer env 同批，需等待所有受支持 Runtime 与部署适配；兼容代码最少、基线一次到位，但阻塞所有前置 Runtime/部署改造，升级与回滚压力最大，且与 #190 已裁定的 A 冲突 |

推荐 A2：与 #190 维护者裁定（D6=A）和 #392 已实现方向一致；P7d 的观测门槛不依赖 Runtime 侧改造；Runtime 侧改动按 AGENTS.md 需要显式授权 `runtime/deploy/substrate/` 与适配器，单独成卡评审更稳。

## 八、剩余 PR 拆分与顺序（2027-01-02 审计）

按 §6 状态与 §5.3 门槛，P7d 开工前及并行推进的剩余工作如下。OBO 代理路径（P2–P6）与 credentialEnv 迁移路径（P7c/P7d）相互独立可并行；P7d 只依赖 P7a/b/c 与 §5.3 门槛，不依赖代理路径。

| 序 | PR | 内容 | 依赖与门槛 |
| --- | --- | --- | --- |
| 1 | 合入 [#398](https://github.com/ai-hermes/vela/pull/398)（P7c，VELA-188） | 存量名单 + 默认拒绝新增（fail-closed） | 已在 review；合入后运维须配置 `CONTROL_CREDENTIAL_ENV_EXEMPTIONS_FILE`，否则仍用 `credentialEnv` 的部署启动失败 |
| 2 | 新 PR · P2 接线 | 把 `httproute` 核心接入代理入口：可信网关身份接线、受限出站传输、Lab 网关投影验证 | P1 投影的内部接口/服务鉴权评审（#386 未新增端点）；网关身份信任授权 |
| 3 | 新 PR · P3 接线 | PG 策略发布与代理接线（P3a）；真实集群 Secret 投影与多副本轮换验收（P3b） | 凭据装载安全基线；真实 Secret 由运维授权 |
| 4 | 新 PR · P4 接线 | #189 受限接收服务 + DB 事务 + 容量告警 + 租户查询接线（P4a）；每次注入审计接入代理入口与失败降级（P4b） | #189 新事件与租户字段白名单评审；审计接收鉴权 |
| 5 | 新 PR · P5 | mcpServers → OBO 路由接线，验收旧 revision 的实时授权 | #177 与配置物化就绪（schema/digest 已随 #330 合入）；涉及公共契约先评审 |
| 6 | 新 PR · P6a | 受支持组件发布清单与探针（版本化镜像、RBAC、网络策略、监控、运维手册） | P6 显式授权（触及 `control-plane/deploy/` 与集群配置）；样例清单已有，整理为发布清单 |
| 7 | 新 PR · P6b | Shared/Dedicated egress 接入 + §5.2 Lab 三项验收 | P6 显式授权；前置：P2–P4 接线完成；触及 egress policy 与 `runtime/deploy/substrate/` |
| 8 | 新 PR · P7d | 删除 `Profile.CredentialEnv` 与 Resolver env 解析、兼容名单与引用，严格解码拒绝旧字段，更新基线文档 | 前置：§5.3 三门槛（+入站 bearer 迁移验证）在 Lab 全部通过；D6 Runtime 侧裁定（§7.1）；若按 A2 只动 Resolver 侧，无需 Runtime 部署授权 |
