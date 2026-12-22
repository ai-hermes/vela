# AgentConfigRevision（批次 4.7 设计）

状态：**已实现**（2026-12-22）。对应迁移 `018_agent_config_revisions.sql`、
`docs/runtime-protocol-v2.md` §4.5 / §7.3 / §10（决策 H、J）、
`docs/control-plane-waits.md` §5.5 / §10 Q5、`docs/api-contract.md` §4。

本文定义 Agent 配置版本（`AgentConfigRevision`）、子调用别名表（H2）、只读 OCI Skill
物化原语，以及它们与现有租户契约、等待状态机的边界。**不修改** runtime wire 协议，也不改变
`/v1/requests` 的任何既有字段/状态语义。

## 1. 数据模型（迁移 018）

### 1.1 `vela.agent_config_revisions`

| 列 | 类型/约束 | 说明 |
| --- | --- | --- |
| `id` | `uuid PK` | 内部行标识 |
| `tenant_id`, `agent_id` | 复合 FK → `vela.agents(tenant_id, id)` | 租户/Agent 隔离 |
| `revision_id` | text, `[A-Za-z0-9][A-Za-z0-9._-]{0,127}` | API/运营方提供或生成；`(tenant_id, agent_id, revision_id)` 唯一 |
| `digest` | `sha256:<64hex>` | 规范化 `config` 的 SHA-256 |
| `status` | `draft` \| `pending_approval` \| `active` \| `rejected` \| `archived` | 生命周期状态 |
| `config` | jsonb object, `octet_length(config::text) <= 256 KiB` | 规范化配置快照（API 规范化字节上限 128 KiB；DB 硬上限 256 KiB 以容纳 jsonb 文本分隔符） |
| `created_by` | text (1–200) | `admin`（Bearer）或 `admin-session`（Cookie） |
| `created_at`, `updated_at` | timestamptz | |
| `activated_at` | timestamptz NULL | `active` 时必填（CHECK） |
| `rejected_reason`, `rejected_at` | text ≤1024 / timestamptz NULL | 拒绝原因与时间 |
| `archived_at` | timestamptz NULL | 归档时间 |
| `materialized_path` | text NULL | Skill 物化根目录（仅 admin 响应可见） |
| `materialized_at` | timestamptz NULL | 最近一次成功物化时间 |
| `materialized_skills` | jsonb array NULL | 无密钥的物化元数据 `[{name,image,digest,path}]` |

不变式与保护：

- 部分唯一索引 `agent_config_revisions_active_uq (tenant_id, agent_id) WHERE status = 'active'`：
  每个 Agent 至多一个 `active` revision。
- 触发器 `protect_agent_config_revision`：`tenant_id/agent_id/revision_id/digest/config/created_by`
  不可变；状态只允许以下迁移（数据库层与 store 双重校验）：
  - `draft` → `pending_approval` \| `active` \| `rejected` \| `archived`
  - `pending_approval` → `active` \| `rejected` \| `archived`
  - `active` → `archived`
  - `rejected` → `archived`
- `config` 中的 `digest` 只对规范化配置计算；修改配置必须创建新 revision，不能原地修改。

### 1.2 `vela.agent_config_aliases`（决策 H / Q5 H2）

| 列 | 说明 |
| --- | --- |
| `tenant_id`, `agent_id`, `revision_id` | 复合 FK → `agent_config_revisions(tenant_id, agent_id, revision_id)` |
| `alias` | DNS-1123 label（1–63，小写字母/数字/`-`，首尾字母数字） |
| `target_agent_id` | 复合 FK → `agents(tenant_id, id)`；`CHECK (target_agent_id <> agent_id)` |

主键 `(tenant_id, agent_id, revision_id, alias)` 消除同一 revision 内重复别名歧义；
目标 Agent 必须存在且属于同一租户，禁止自指向。别名随 revision 声明，触发器禁止 UPDATE/DELETE，因此 revision 内容与别名表均不可变；
不提供独立别名修改/删除端点，换目标或回滚通过发布新 revision（配置内 `subagents`）完成。
原 `docs/control-plane-waits.md` Q5 的过渡期静态白名单表不在本任务新增；4.7 的别名表以 revision
为单位，后续 5.1 派发可直接调用：

```go
ResolveSubagentAlias(ctx, tenantID, agentID, alias) (uuid.UUID, error)
```

解析只查询 `(tenant_id, agent_id)` 当前 `active` revision 的别名行：

- 没有 `active` revision → `domain.ErrNoActiveConfigRevision`（"agent has no active config revision"）；
- 有 `active` revision 但别名不存在 → `domain.ErrAliasNotFound`（含别名）；
- 非法别名格式 → `domain.ErrInvalidAlias`；
- 不实现 5.1 子调用派发/环检测/预算。

## 2. 配置 schema 与规范化

`config` 是 JSON object（严格未知字段拒绝，重复 JSON key 拒绝）：

```jsonc
{
  "prompt": "…",                    // 可选，≤64 KiB
  "instructions": "…",              // 可选，≤64 KiB
  "modelParams": { },               // 可选，JSON object ≤16 KiB
  "toolConfig": { },                // 可选，JSON object ≤16 KiB
  "approvalConfig": { },            // 可选，JSON object ≤8 KiB
  "metadata": { },                  // 可选，JSON object ≤4 KiB
  "skills": [                       // 可选，≤16 项
    {
      "image": "registry.example/ns/skill@sha256:<64hex>", // 必填，digest 必须固定
      "name": "skill-name",         // 可选，DNS-1123 label；缺省取 repository 末段并规范化；同一 revision 内唯一
      "credentialRef": "registry-cred" // 可选，非密钥引用名（≤128）
    }
  ],
  "subagents": {                    // 可选，≤64 项；alias -> 同租户 Agent UUID
    "analyst": "<agent-uuid>"
  }
}
```

- 总量 ≤128 KiB（规范化后字节数；DB 以 256 KiB 硬上限兜底 jsonb 文本分隔符）。
- `skills[].image` 必须是 `<registry>/<repository>@sha256:<64hex>`；仅 tag、缺 digest、大写 digest、
  `..`/非法 repository 段均拒绝。
- `subagents` 的 alias 必须为 DNS-1123 label，target 必须为 UUID、同租户存在且不等于自身；
  JSON 重复 key 由规范化器直接拒绝。
- **规范化/摘要**：递归按 key 字典序排序对象键、去除无意义空白、禁用 HTML 转义；数组顺序保留，
  数字保留词法形式；重复 key 报错。`digest = "sha256:" + hex(sha256(canonical_bytes))`。
  语义相同但 key 顺序/空白不同的配置得到相同 digest 与相同存储字节。
- 存储 `config` 为规范化 JSON；读取/响应直接返回该规范化对象。

## 3. 生命周期与事务

| 动作 | 允许的前置状态 | 结果 |
| --- | --- | --- |
| Create | Agent 存在 | `draft`；`requireApproval:true` 时为 `pending_approval` |
| Activate | `draft` / `pending_approval` | 当前 `active`（若有）在同一事务内 → `archived`；目标 → `active` 并写 `activated_at` |
| Reject | `draft` / `pending_approval` | → `rejected`，写 `rejected_reason`/`rejected_at` |
| Archive | 任意非 `archived` 状态 | → `archived`，写 `archived_at`；若原为 `active` 则该 Agent 暂无 active |

- Activate/Reject/Archive 都在事务内先锁 `agents` 行（按 `(tenant_id, agent_id)` 串行化），再锁
  revision 行；配合部分唯一索引保证并发激活不会产生两个 active。非法迁移返回 `409`。
- 激活时若目标 revision 声明了 `skills`，**在事务外**先完成只读物化，再进入激活事务；物化失败
  不改变 revision 状态、不影响现有 active revision（可重试）。详见 §4。
- 已 `active` 的 revision 再次 activate / reject 返回 `409`；已 `archived` 再 archive 返回 `409`。

### 3.1 `pending_approval` 与等待状态机（诚实范围）

4.7 实现 admin token（或 admin cookie+CSRF）直接 `activate` / `reject`，**不创建**
`vela.request_waits` 的 `config_revision` wait 行，也不把 `pending_approval` 伪装成等待状态机已接通。
`internal/worker/waits.go` 中 `config_revision` 仍注册为 `UnsupportedResolutionHandler`（既有占位，
行为与 4.7 前一致）。后续批次可复用 `request_waits(subject_type='config_revision',
subject_ref=revision_id)` 与处理器调用本文的激活/拒绝逻辑；本任务不实现该投递路径。

## 4. OCI Skill 只读拉取与物化（`internal/skills`）

### 4.1 何时拉取与失败行为

- **Create revision 不联网**：只校验 image 引用语法/digest 固定、字段边界与别名；不访问 registry。
- **Activate 时拉取**：若配置声明 `skills`，API 在激活事务前调用 `skills.Materializer.Materialize`
  逐个拉取/校验/解包，成功后把 `materialized_path`、`materialized_at`、`materialized_skills` 随激活
  原子写入 revision。失败时：
  - 引用/归档/大小/digest 校验失败、凭据不可用 → `400 {"error":"invalid skill artifact"}`
    （凭据缺失为 `400 {"error":"skill credential is unavailable"}`）；
  - registry 网络/非 200/IO 失败 → `503 {"error":"skill materialization failed"}`；
  - revision 保持原状态（通常 `draft`），现有 active revision 不变；已成功物化的不可变目录可被
    后续重试复用（幂等）。
- 未配置 `Skills` materializer 时激活含 skills 的 revision → `503 {"error":"skill materialization is unavailable"}`。
- 本任务只提供控制面拉取/物化原语与元数据，不部署、不挂载到集群 Actor（留待后续物化/挂载批次）。

### 4.2 registry v2 拉取流程

1. `GET {registry}/v2/{repository}/manifests/{manifestDigest}`，`Accept` 支持 OCI manifest
   (`application/vnd.oci.image.manifest.v1+json`) 与 Docker v2 manifest；响应体读取上限 1 MiB；
   **校验 manifest 字节的 sha256 等于引用中固定的 digest**，不匹配立即失败。
2. 解析 manifest（`schemaVersion == 2`，`layers` 非空且 ≤64）；每个 layer 声明
   `digest=sha256:<64hex>` 且 `size` 在 blob 上限内。
3. 逐个 `GET {registry}/v2/{repository}/blobs/{layerDigest}`：读取上限默认 32 MiB，校验实际长度
   与 manifest 声明 size 一致、校验 blob 字节 sha256 等于 layer digest。
4. 解包 layer（按魔数识别 gzip；否则按裸 tar）到临时目录：只接受普通文件与目录；
   拒绝绝对路径、`..` 路径段、反斜杠/NUL、symlink/hardlink/设备/FIFO、重复路径、保留 marker 名、
   超限条目（默认 4096）与超限解包总字节（默认 64 MiB）。
5. 最终权限：文件 `0444`、目录 `0555`；写入 `.vela-skill.json` marker（仅含 digest/image）；
   原子 `rename` 到 `<root>/<tenantHash>/<agentId>/<digestHex>`。已存在且 marker digest 匹配则
   直接复用（不联网、不改写）；不匹配/非目录/符号链接报错。
6. **路径隔离**：根目录来自 `CONTROL_SKILL_CACHE_DIR`（默认 `/var/lib/vela/skills`）；
   tenant 目录名为 `sha256(tenant_id)` 的十六进制（防路径穿越/跨租户碰撞）；agentId 为 UUID；
   目标目录名为 digest 十六进制；所有目标路径用 `filepath.Rel` 校验包含关系。
7. **只读/不写回**：只发 GET；不向 registry 上传/写入；默认拒绝 HTTP 重定向；不跟随符号链接。
8. **凭据**：`credentialRef` 经 `Materializer.Credentials[ref]` 或 `ResolveCredential(ctx, ref)`
   解析为 `Credential{Username,Password,Token}`，仅放入请求 `Authorization` 头（Bearer 或 Basic）。
   凭据/解析后的 secret 不写入 DB、不进入物化元数据/响应/错误/审计日志；审计只记录安全标识与错误摘要。
   配置与响应中的 `credentialRef` 是非密钥引用名，不是 secret。测试通过 `RegistryURL` 指向
   `httptest` 假 registry；生产默认 HTTPS（`https://<registry>`）。

## 5. API 与审计

完整字段/状态码见 `docs/api-contract.md` §4「New: admin config revisions」与 OpenAPI。
端点（admin token 或 admin cookie + `X-CSRF-Token`）：

```
POST   /admin/v1/tenants/:tenantId/agents/:agentId/config-revisions
GET    /admin/v1/tenants/:tenantId/agents/:agentId/config-revisions
GET    /admin/v1/tenants/:tenantId/agents/:agentId/config-revisions/active
GET    /admin/v1/tenants/:tenantId/agents/:agentId/config-revisions/:revisionId
GET    /admin/v1/tenants/:tenantId/agents/:agentId/config-revisions/:revisionId/aliases
POST   /admin/v1/tenants/:tenantId/agents/:agentId/config-revisions/:revisionId/activate
POST   /admin/v1/tenants/:tenantId/agents/:agentId/config-revisions/:revisionId/reject
POST   /admin/v1/tenants/:tenantId/agents/:agentId/config-revisions/:revisionId/archive
```

租户只读 active 查询（additive，不改变 `/v1/requests`）：

```
GET /v1/agents/:agentId/config-revisions/active   (tenant API key / tenant session)
```

- 租户响应省略 `materializedPath` / `materializedAt` / `materializedSkills`（避免暴露控制面主机路径）；
  保留 `config`、`digest`、`status`、`aliases` 等。
- 跨租户/未知 Agent 或 revision 一律 `404`；非法 revisionId/config/alias/skill 引用 `400`；
  重复 revisionId、非法状态迁移、并发冲突 `409`；存储/依赖不可用 `503`。
- 审计（`audit.Log`，仅安全标识，绝不落 config 原文/凭据）：`config_revision.create`、
  `config_revision.activate`、`config_revision.reject`、`config_revision.archive`，结果
  `success`/`failure`；字段含 `tenant_id`、`agent_id`、`revision_id`、`digest`、`status`、
  `created_by`、`materialized_skills` 数量或 `reason_length`，失败含截断 `error`。
- 与 `docs/runtime-protocol-v2.md` §7.3：本任务提供 active revision 查询与 digest；控制面/runtime
  后续可在 admission 时引用 `{revisionId,digest}`，但本任务**不修改** `/v1/requests` 请求体或响应
  （保持现有契约与 `"echo"` 能力行为）。
