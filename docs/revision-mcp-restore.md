# Agent 配置 revision 的 MCP 声明与不可变回滚（#177）

本文是 [#177][issue] 的设计提案，按文末「维护者待决项」的推荐方案描述实现与验收。

沿用 AgentConfigRevision 的 [§2 JCS 字节][r2]、[§3 状态机和双人审批][r3]、
[§4 skill 校验][r4]，
以及 [Actor delivery §3.2][bundle] / [§3.3][activation] 的 bundle 内容和激活顺序。
工具身份沿用 [工具策略 D2][d2] 的 `mcp:<server>/<tool>` 和无歧义 provider 别名。
`docs/tool-policy.md` 随 [#245][policy] 交付，本文引用该 PR 的已确认决定。
管理 API 的变化是增量。运行时继续使用 [v2 §7.3][wire] 的 `config` 引用与准入快照。

## 1. `config.mcpServers`

`mcpServers` 是可选的 JSON 对象，以 server 名称为键，允许 0–8 项，沿用现有
[Pi bridge][bridge] 的数量上限。键严格匹配 `^[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?$`，
即 1–63 字节的 DNS-1123 label，对应 `mcp:<server>/<tool>` 和 `mcp:<server>/*` 中
的 `<server>`。大小写敏感，拒绝重复键（包括 JSON 解码后相同的键）。`{}` 显式禁用
该 revision 的 MCP 工具。缺省保留旧 revision 的既有适配器行为。

```json
{
  "mcpServers": {
    "catalog": {
      "transport": "http",
      "url": "https://catalog.example.com/mcp",
      "auth": {"credentialRef": "catalog-read"},
      "timeoutMs": 5000
    },
    "memory": {
      "transport": "http",
      "url": "https://memory.example.com/mcp",
      "auth": {"audience": "provider:memory"},
      "maxRetries": 1
    }
  },
  "toolConfig": {"allow": ["mcp:catalog/*", "mcp:memory/search"]}
}
```

| 字段 | 接受值与运行时语义 |
| --- | --- |
| `transport` | 必填，精确匹配 `http`，表示 HTTPS 上的 [MCP Streamable HTTP][mcp-http]。允许同一 POST 的有界 `text/event-stream` 响应。首版只做客户端发起的请求，拒绝旧式独立 HTTP+SSE transport `sse`，也拒绝 `stdio`。 |
| `url` | 必填，1–2048 ASCII 字节。以精确的 `https://` 开头，后接最多 253 字节的小写 DNS 主机名，至少两个 DNS-1123 label，末级 label 首字符为字母。可带十进制端口 1–65535（无前导零，省略时为 443）。必须带 `/`，可接以 `/` 分隔的非空 `[A-Za-z0-9._~-]+` 路径段。拒绝 `.`、`..`、空段、IP 字面量、尾点主机名、userinfo、query、fragment、百分号转义、反斜杠及空格或控制字符。根路径 `/` 合法。 |
| `auth` | 可选，省略表示该端点的匿名访问，仍需出站许可。存在时必须是对象，精确包含 `credentialRef` 或 `audience` 之一。`credentialRef` 是同租户的登记引用，匹配 `^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$`。`audience` 是 `provider:<id>`，其中 `<id>` 使用上述 server label 语法，对应 [#190][obo-issue] 的 OBO provider。 |
| `timeoutMs` | 可选，JSON 十进制整数字面量，1–60000，缺省 5000。单次逻辑发现或调用的总预算覆盖建连、握手、读取及允许的重试。沿用 bridge 的 256 KiB 响应及工具结果上限。 |
| `maxRetries` | 可选，JSON 整数字面量 `0` 或 `1`，缺省 `0`。只允许 discovery（initialize / `tools/list`）在连接失败、408、429、502、503、504 或会话失效时重试一次，并受原截止时间限制。`tools/call` 始终只发送一次，包括超时和 session 404。下次独立调用可以重新握手。 |

首版的端点参数仅包含上表键。query、任意 header、环境变量、命令及命令参数均拒绝。
未来若支持 `stdio`，需独立评审 Actor 容器里的子进程权限。候选约束包括平台登记的固定
镜像内可执行文件和参数模板、无 shell 拼接、独立低权限沙箱、只读文件系统、
无凭据环境、受控出站、资源限额和超时回收。

### 1.1 创建校验与凭据边界

1. 对 JSON 做既有的 UTF-8、重复键和未配对 surrogate 检查。顶层属性名 `mcpServers` 按大小写
   精确匹配。其下的 map 键、server 对象及 `auth` 均按精确的语法和字段集合校验，逐层拒绝未知键、
   错型和 `null`。数值校验读取 JCS
   转换前的字面量。`headers`、`authorization`、`proxy-authorization`、`cookie`、`set-cookie`、
   `x-api-key`、`apiKey`、`accessToken`、`clientSecret`、`password` 的任何大小写写法均无合法位置，
   即使值为空也拒绝。URL userinfo 和全部 query 同样拒绝，包括空 userinfo 或空 query。
2. 对 JSON 解码后的 server 名、URL 的主机 label 与路径段、`credentialRef` 和 audience 的
   provider ID 应用额外筛查。拒绝首尾去掉 ASCII 空白后以 `Bearer` 加至少一个空格或制表符
   开头的字符串（ASCII 大小写不敏感）。拒绝以 `sk-`、`sk_live_`、`sk_test_`、`ghp_`、
   `github_pat_` 或 `xoxb-` 开头且有至少 16 个连续 ASCII 字母、数字、`_` 或 `-` 后缀字符
   的字符串（前缀 ASCII 大小写不敏感）。拒绝匹配
   `^eyJ[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+$` 的 JWT 形状。
   合法的引用名、provider ID 和路径不得复用为承载凭据的字符串。通过启发式筛查后仍需满足
   第 4 步的平台注册与授权。
3. 任一 MCP 规则失败固定返回 `400 {"error":"invalid mcpServers"}`。无法解析整个配置、
   无法归因的重复键等全局格式错误返回既有 `400`，错误正文使用固定的 `invalid agent config`。
   校验失败时日志、追踪和审计只用固定原因枚举与已验证的操作标识，省略请求体、未知键名、
   原始解析异常、MCP 字段值以及被拒绝配置的摘要。不得持久化被拒绝的配置。
4. Create 做本地 schema 校验，无须访问 MCP、DNS 或密钥后端。接线后由受信的控制面/网关登记
   `(tenantId, agentId, endpoint, auth)` 绑定。网关每次使用前用可信 Actor/submission 身份核对
   租户、Agent、完整 HTTPS 目标与引用授权。URL 与引用不授予 egress 权限。网关依既有
   profile/EgressPolicy 约束解析和实际连接，验证 TLS、拒绝重定向。缺少登记、引用已撤销、目标不符
   或代理不可用时拒绝连接。`credentialRef` 由控制面或受信网关解析，OBO provider 由网关按
   [既定 token exchange][obo] 规则选择，真实凭据和交换令牌留在控制面、代理或网关。
   Actor 只可使用平台既有的认证占位机制。凭据轮换走引用后端，并遵守其授权和失效规则。

### 1.2 规范化与兼容

沿用 [RFC 8785 JCS][jcs] 生成完整 `config` 的 UTF-8 字节。JCS 按 UTF-16 code unit 排序
对象键，包含 server map 的键。方案无需重排数组或改写 URL、字符串和大小写，也不补写缺省项。
因此同一个 map 的键顺序不影响摘要，省略 `mcpServers` 与 `{}`、省略 `timeoutMs` 与显式
`5000` 分别对应不同的字节与摘要。整个 `config` 的原始和规范化字节沿用 128 KiB 限制。
`digest = "sha256:" + lowerhex(SHA-256(canonical_config))`，由 `ConfigRevision.digest` 返回。
读取、restore 与 `config.json` 物化使用 `canonical_config` 精确字节，避免 JSONB 重写。

沿用 [#251][unknown] 和 [管理 API 契约][api] 的未知字段规则。`config` 顶层继续严格，
本次登记 `mcpServers` 为已知字段，子结构也严格。`toolConfig` / `approvalConfig` 内的
未知扩展键继续保存、回读和计入摘要，且不改变 `modelParams` / `metadata` 的既有开放结构。
此前无 `mcpServers` 的 revision 字节及摘要不变。滚动升级先更新会严格解码配置的控制面 API、
worker 和 bundle builder，再开放含新字段的写入。恢复从已保存的可信快照复制，不能因为既有策略
扩展字段或旧规则而改写其字节。

## 2. 不可变 restore 管理 API

```http
POST /admin/v1/tenants/:tenantId/agents/:agentId/config-revisions/:revisionId/restore
Idempotency-Key: 06f70971-2e10-44a2-8f4c-773bc15acc1a
```

现有路由由 [`api.go`][routes] 在 `/admin/v1` 组注册，[`revisions.go`][handlers] 实现同组
revision handlers。新增路由使用这个组和既有 admin bearer 或 admin cookie + CSRF，原 Issue 中
`/admin/tenants/...` 是简写。`:revisionId` 是源的实际 ID，保留字 `active` 仍非法。
请求体可为空或为严格的 JSON `{}`。拒绝 `revisionId`、`requireApproval` 等请求体字段。
`Idempotency-Key` 必须是一个小写规范格式 UUIDv4，按 `(tenantId, agentId)` 唯一。

### 2.1 源资格、结果和重放

| 条件 | HTTP 与结果 |
| --- | --- |
| 源为 `archived`，且 `activated_at IS NOT NULL` | 首次完成返回 `201 {"revision":ConfigRevision}`。含新 `revisionId`、`restoredFrom`、同一 `digest` 和 `Location`（新 revision 的 admin GET 相对路径）。要求审批时此处返回 `pending_approval`，否则激活完成后返回 `active`。 |
| 源为 `active`、`draft`、`pending_approval`、`rejected`，或从未激活即归档 | `409 {"error":"config revision is not restorable"}`，不创建副本。历史曾激活的 `archived` 可在当前没有 active 时恢复。 |
| tenant、Agent 或该作用域内的源缺失（含跨租户或同租户其他 Agent） | `404 {"error":"resource not found"}`。查询同时带 tenant、Agent 和源 ID。 |
| 请求非法 | 非法 Agent ID 用既有 `400 {"error":"invalid identifier"}`，非法源 ID 用 `400 {"error":"invalid revisionId"}`。幂等键或请求体不合规分别为 `400 {"error":"invalid idempotency key"}`、`400 {"error":"invalid JSON"}`。 |
| admin 主体无法确定 | 既有 `403 {"error":"admin principal is unavailable"}`。 |
| 同键、同源、同一 admin 主体 | 返回同一个副本。副本仍为 `draft` 时可续跑激活，成功返回 `200`。其余状态直接返回 `200` 与当前副本，包括已被拒绝或归档的状态。重放成功均携带 `Location`。 |
| 同一作用域下同键，源或 admin 主体不同 | `409 {"error":"idempotency key conflict"}`，不泄露已有操作的源、新 ID 或主体。按上面的作用域先确认请求源存在，再检查幂等键与源资格。 |

请求超时或响应丢失时，客户端用相同幂等键重试。相同键互斥创建只发生在同一 Agent 内。
幂等记录与不可删除的 revision 同寿命，新键明确发起新操作。同键并发激活时若另一个请求先完成，
重新读取目标即可按重放返回。已拒绝或归档的目标不会再激活。

### 2.2 新行与迁移

服务端沿用 `rev_` + 去连字符 UUIDv4 的 ID 生成方式，以作用域唯一约束兜底，生成碰撞时换 ID
重试插入。新行 `created_by` 取当前管理员主体。逐字节复制源 `canonical_config` 与 `digest`，
保持 JSONB 镜像一致，在同一事务内复制同作用域的子 Agent 别名。只复制快照内容及别名。
生命周期时间戳、拒绝原因、物化证据从新 revision 的生命周期生成。

在新 migration 中添加 `restored_from_revision_id text NULL` 与内部
`restore_idempotency_key uuid NULL`。组合自引用 FK
`(tenant_id, agent_id, restored_from_revision_id)` 指向同表唯一键
`(tenant_id, agent_id, revision_id)`。CHECK 约束两列同空或同非空，并排除自指；
对有 key 的行增加 `(tenant_id, agent_id, restore_idempotency_key)` 部分唯一索引。
替换 [018][migration] 的保护函数以冻结两列，保留既有的不可变字段、状态迁移及禁止删除约束。
旧行两列保持 `NULL`，无需回填。API 在 revision 表示中（restore/activate 及既有单项、列表和
active 读）以可选 `restoredFrom` 返回直接源的外部 ID。幂等键为内部字段。连续回滚记录逐跳来源。

### 2.3 审批与发布事务

按当前、可信的审批策略决定复制出的状态。任一租户或 Agent 强制审批时，新行进入
`pending_approval`，restore 到此完成。历史 `activated_at` 证明源曾生效。审批对象始终是新行。
复用既有 `/activate`，批准者必须是与新行 `created_by` 不同的、可验证的 admin 主体。
同一底层 token 的 bearer 和 cookie 登录是同一个主体。为待批副本重放 restore 只读取状态。

当前基线只有 create 请求的 `requireApproval`，没有可读的租户/Agent 审批策略，
且 [admin 路由][admin-auth] 基线配置单一 `AdminToken`。没有可信策略结果时 restore
默认 `pending_approval`。启用这一分支的生产范围须先具备两个独立、可区分的管理员主体。
只有可信策略明确给出该作用域可单人激活，才开放下文 `draft` 快速路径。治理策略的存储和管理入口
由后续卡交付。生效策略必须能在持有 Agent 锁时读取并防止决定与提交之间变更。审批预检在物化前进行，
激活事务中还要复查。若策略收紧或已无法判定，在短事务中将带 restore 来源的 `draft` 改为
`pending_approval`，保留当前 active。restore 返回更新后的行（本次创建为 `201`，重放为 `200`）。
单独调用 `/activate` 返回
`409 {"error":"config revision requires approval"}`，随后由第二主体显式 `/activate`。

1. **复制事务。** 先锁 Agent，再定位同作用域的源、检查同键记录及审批策略。幂等命中时
   复用已有行。新操作插入新行、别名与 `restore` 审计 outbox，提交后释放锁。
2. **事务外准备。** 只在激活阶段重新执行当前的 skill 校验与已有能力检查。对符合
   [#275][publish] 条件的激活同步构建并推送 revision layer，可按同租户内容键复用已就绪成果。
   待批副本进入此阶段前先检查主体资格。旧 `echo` 路径沿用 [Q13][q11]。整个过程不拨测 MCP。
3. **激活事务。** 复用现有 activate 语义，先锁 Agent 再锁目标，重查目标状态、审批和发布的
   ready 证据。原 active 的归档、新行的激活、物化元数据、`activate` 审计 outbox 同事务提交。
   并发的不同目标激活依 Agent 锁按提交顺序生效，保留至多一个 active。restore 不在请求内调用 Actor。
   binding reconciler 按 [#176][delivery-issue] 异步收敛。已准入的请求保留首次 `(revisionId,digest)`，
   后续新准入固定新 ID，即使 digest 与历史相同。
4. **失败与重试。** 复制事务失败则无新行。发布失败本身不改变已提交的副本状态或当前 active。
   #275 registry 网络或超时返回 `503 {"error":"config bundle materialization failed"}`。
   由 restore 返回的激活错误保留既有 `400` / `503` 正文，有已提交的副本时附 `Location`。
   调用方用同键续跑，或对新 ID 显式 `/activate`。待批副本的激活失败仍为 `pending_approval`，
   由合法批准者重试 `/activate`。发布侧按 #275 的租约、退避与内容键重试。reconciler 可以重试
   发布，激活仍由管理员操作触发。

### 2.4 审计

按 [#189][audit-issue] 的 [outbox 与租户投影][audit] 记录 `config_revision.restore`
（复制事务提交）和 `config_revision.activate`（激活结果），各记录实际执行该阶段的主体。
同键只读重放不重复记成功。可归属的拒绝或失败按审计设计单独入 outbox，每次真实激活尝试
独立结算，消费者重试以事件身份去重。缺失或跨作用域的源只做受限诊断，不写入租户链。
`config_revision.restore` 的租户可见投影限 `agentId`、`revisionId`、`restoredFrom`，没有副本时可
省略新 ID。`config_revision.activate` 保持现有投影，靠新 `revisionId` 关联。内部证据使用安全
标识和固定原因码，不含请求体、配置内容、URL、鉴权材料、幂等键或上游错误正文。

## 3. 物化与 runtime 接线

- #176 控制面物化 `config.json` 时逐字节携带已校验的 `mcpServers`（含非密钥引用）。
  不单独向 manifest 投影 MCP 字段。实际凭据和 egress rules 不进入 bundle、Actor 环境或 Vela wire。
  现有 [builder][builder] 对已保存字节重跑创建校验。实现时分开创建校验和已保存快照的完整性、
  安全及物化检查，避免因旧策略字段不符合新建规则而破坏既有激活资格。
- 后续 runtime 只在已实测的 `verify` 路径，根据首次准入固定的身份与 digest 读取同一份
  `config.json`、核对摘要、注册该快照声明的服务。在 shared Actor 内按 tenant、Agent、digest
  隔离工具清单与 MCP 会话。配置缺省沿用既有 env，存在时以该 map 为准，`{}` 清空。digest
  不匹配按 v2 §7.3 拒绝新准入。已声明服务校验失败或授权不可用时关闭对应 MCP 路径，
  不回退到 env。runtime 通过受信 egress 连接 MCP。
- 工具注册、模型清单与实际调用都使用 D2 的 canonical ID 与已登记别名。名称碰撞时拒绝该注册
  集合；schema 不要求策略选择器指向声明中的 server，以兼容现有 env 工具及既有策略。未经调用闸门
  的工具不得暴露给模型。按 verify 准入固定配置，恢复和 replay 继续使用同一快照。

下列每个实现 PR 含测试均不超过 500 变更行。控制面与 runtime 分批，运行时开放以 #176
verify、D2 调用闸门和所用代理能力为前置条件。

| PR | 范围与验证 |
| --- | --- |
| 1. MCP schema 与 digest | 严格校验、新字段回读及 schema 契约。覆盖次序、缺省与空对象、原始数值、未知/重复键、凭据形状、400 和日志脱敏。 |
| 2. 物化验证 | 补 #176 bundle 测试，解包后逐字节比对 `config.json`、复算摘要，验证 manifest 与发布元数据无 MCP URL 或已解析凭据。 |
| 3. Restore 数据与复制 | 新 migration、不可变来源、幂等唯一键、别名复制、源资格与事务并发测试。 |
| 4. Restore 管理 API 与待批 | 路由、OpenAPI、管理契约、admin/CSRF、统一 404、409、重放、`Location` 和第二主体审批。 |
| 5. Restore 审批策略 | 接入可信策略及收紧时的锁内转换。审批策略管理和第二主体认证由治理工作提供，作为对应生产路径的前置条件。 |
| 6. 快速激活与发布失败 | 复用 #275 激活，验证 503 保留 draft、重试、当前 active 和新准入边界。依赖审批策略接入。 |
| 7. Restore 审计 | 接入 #189 的同事务 outbox，覆盖归属、失败、投影与重放去重。生产启用持久审计时，restore 路由随 outbox 接线启用。 |
| 8. Runtime MCP 读取与隔离 | 从 verify 快照读声明，先接 Pi bridge，覆盖缺省、空对象、切换、冷启动和 shared 身份隔离。 |
| 9. MCP 网关鉴权与调用 | 复用 #190 的网关注入，验证匿名/引用/OBO、目标绑定、撤销和有界重试，断言调用不自动重放及 Actor 无凭据。 |
| 10. 工具策略与端到端验证 | 接工具策略 D2 注册和执行闸门，覆盖别名碰撞、deny、restore pin、同 digest 不同 ID、在途请求及相同 `requestId` 重放。其他 adapter 逐个验证后开放。 |

[issue]: https://github.com/ai-hermes/vela/issues/177
[delivery-issue]: https://github.com/ai-hermes/vela/issues/176
[r2]: agent-config-revisions.md#2-配置-schema-与-rfc-8785-规范化
[r3]: agent-config-revisions.md#3-生命周期审批主体与事务
[r4]: agent-config-revisions.md#4-oci-skill-只读拉取与校验internalskills
[bundle]: actor-delivery.md#32-2-configmapvolumesubstrate-模板文件与-bundle-内容
[activation]: actor-delivery.md#33-3-激活派发写入与在途新-run-边界
[wire]: runtime-protocol-v2.md#73-config配置版本引用
[api]: api-contract.md#new-admin-config-revisions-additive
[routes]: ../control-plane/internal/api/api.go#L238-L256
[admin-auth]: ../control-plane/internal/api/api.go#L833-L896
[handlers]: ../control-plane/internal/api/revisions.go
[migration]: ../control-plane/migrations/018_agent_config_revisions.sql
[builder]: ../control-plane/internal/configbundle/bundle.go#L74-L103
[bridge]: ../runtime/src/mcp.ts
[policy]: https://github.com/ai-hermes/vela/pull/245
[d2]: https://github.com/ai-hermes/vela/pull/245#issuecomment-8257054006
[unknown]: https://github.com/ai-hermes/vela/pull/251
[publish]: https://github.com/ai-hermes/vela/pull/275
[q11]: https://github.com/ai-hermes/vela/issues/176#issuecomment-8247051083
[obo-issue]: https://github.com/ai-hermes/vela/issues/190
[obo]: reference-samples-credential-obo-proxy.md#3-token-端点
[audit-issue]: https://github.com/ai-hermes/vela/issues/189
[audit]: audit-events.md#控制面事件与持久化
[mcp-http]: https://modelcontextprotocol.io/specification/2025-11-25/basic/transports#streamable-http
[jcs]: https://www.rfc-editor.org/rfc/rfc8785.html#section-3.2.3

## 维护者待决项

| 项 | 候选与取舍 | 推荐 |
| --- | --- | --- |
| R1 · 首版 transport | A. HTTPS Streamable HTTP，复用 bridge 并限制出站。B. 同时接 legacy SSE，兼容旧服务，增加双端点和长连接生命周期。C. 同时接 `stdio`，覆盖本地工具，需沙箱与进程治理。 | **A**，独立评审其他 transport。 |
| R2 · 可恢复源 | A. 只允许曾激活的 `archived`，回滚指向已生效历史。B. 也允许 `active`，便于复制同一配置，但同一操作会归档仍在使用的源。C. 允许所有 `archived`，能恢复未发布草稿，也会把曾被拒绝的配置带回发布路径。 | **A**，用 `activated_at` 区分两类归档。 |
| R3 · 审批 | A. 按当前可信策略判定，要求审批或策略未知时重新双人审批。单 token 环境须具备显式可信豁免或独立审批主体。B. 总是待批，最简单，单管理员环境只能提交副本。C. 曾获批便直接激活，操作最快，但跳过当前主体与审批策略。 | **A**，只在当前策略明确允许时开放快速路径。 |
| R4 · #275 发布失败 | A. 已提交的副本保留 `draft`（待批激活保留 `pending_approval`），同键或 `Location` 可重试。B. 先发布再原子复制和切换，失败无副本，但需要单独跟踪发布尝试及不确定提交的重放。 | **A**，保留操作的审计来源与可重试 ID。 |
| R5 · ID 与重试键 | A. 服务端生成 revision ID，必填独立幂等键，同键可跨超时续跑。B. 客户端指定目标 revision ID，以其判重，需处理普通 create 与 restore 的 ID 冲突。C. 服务端生成 ID，无幂等键，超时重试可能产生多个副本。 | **A**，用同一作用域的持久唯一约束去重。 |
| R6 · 声明形状与兼容 | A. 严格 server map，JCS 原生排序，显式声明接管 env。B. 按 name 排序的数组，贴近 env 格式，需 JCS 前额外排序和判重。C. 合并 env 与 map，便于渐进迁移，但同名冲突和隐式工具影响快照。 | **A**，保留缺省时的旧行为，支持显式清空。 |
| R7 · 端点与鉴权 | A. 严格 HTTPS URL、结构化引用、网关绑定，足以覆盖固定端点。B. 允许任意 query/header，兼容更多服务但扩大存储明文凭据的路径。C. 只接受网关登记的 endpoint ID，隔离更强，需引入额外的解析接口。 | **A**，任意连接参数留给受信网关登记。 |
