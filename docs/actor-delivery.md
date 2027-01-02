# Control-plane → Actor 配置与身份下发设计（#176 / #184）

状态：**设计草案，已纳入 PR #195 第七轮复核与维护者决定**。
本 PR 只改设计文档，不写代码，不修改 v1/v2 冻结条款，不扩展到 #177。

本文统一设计控制面 → Actor 的两条通道。

- **#184（优先独立交付）**。在 `POST /submissions` 上增量下发 `tenantId`、`agentId`，用于工具幂等键。
- **#176（在 #184 后交付）**。在 Actor 侧物化 `AgentConfigRevision`，并实现 `configRevision:"verify"`。

硬约束以 `docs/runtime-protocol-v2.md` §7.3 为准。配置规范化内容由控制面在 Actor 侧物化，不经协议传输。
runtime 能获知 digest 时必须校验，不一致返回 `409 {"error":"config mismatch"}`。重复 `requestId`
先去重，不比较也不覆盖配置。runtime 绝不调用控制面，能力只声明实测行为。

维护者已批准多 revision `verify` 作为冻结 v2 §7.3 的解释（Q1），并选定 Substrate 上游路线（Q2）。
详见 §3.4、§5 和[维护者决定](https://github.com/ai-hermes/vela/pull/195#issuecomment-8225842766)。
Q7、Q12、Q16 及异常恢复路径的决定见[第四轮 review](https://github.com/ai-hermes/vela/pull/195#issuecomment-8227050137)。
R5-1 至 R5-8 见[第五轮复核](https://github.com/ai-hermes/vela/pull/195#issuecomment-8227510563)。R5-1 以维护者后续更正为准。
R6-1 采用方案 A。见[第六轮复核与维护者决定](https://github.com/ai-hermes/vela/pull/195#issuecomment-8228132517)。
R7-1 至 R7-7 见[第七轮复核](https://github.com/ai-hermes/vela/pull/195#issuecomment-8228431012)。
Q3、Q4、Q5、Q10、Q11、Q13 及 Q14 的别名方向见[维护者决定](https://github.com/ai-hermes/vela/issues/176#issuecomment-8247051083)。

## 0. 结论摘要

1. **按内容寻址的 revision 层 + 按 binding 组合**。每个 revision 是独立的只读 OCI layer，composite image 只引用目标 active digest 与该 binding 的非终态 digest（含 runtime 创建的 submission，见 §3.3）。目录名为 `sha256-<64hex>`，wire 为 `sha256:<64hex>`，`contentKey` 包含 `tenant_id`。
2. **在途 run 固定 digest，先 pin 再派发**。admission 固定 `{revisionId,digest}`。当前 `actor.Client.Submit` 尚未发送 `config`，`agent_requests` 也未 pin，因此 P1 是独立前置 PR。
3. **切换必须全量 fence**。控制面新增 dedicated `config_switching` 状态、aggregate lease、all-dispatch fence 与 in-flight dispatch claim，queued 新 digest 不阻塞切换。同步 suspend 并确认 durable snapshot 已 `COMPLETED` 后，使用支持卷引用替换的 Substrate 版本更新配置，见 §3.4。
4. **H2 是已批准的规范解释**。多 revision `verify` 校验“digest 指向已挂载 revision 且 `config.json` 精确字节哈希一致”。控制面负责在新准入时 pin 当时的 active revision。
5. **#184 只从 pinned binding 派生身份**。runtime 只在新 `POST /submissions` 接收并持久化。`/input`、`kind:"message"` 和重复请求均不覆盖。manifest 不承载身份，旧记录恢复走旧 env/none。
6. **先规格、先 #184**。P0a（#184 additive spec）→ P9/P10（#184）先合入，再 P0b（#176 spec）→ P1–P8。Q2 是 P1–P3 的平台门槛，已验证的 fork 镜像可用于开工。每个实现 PR 控制在 ≤500 changed lines，超过则继续拆分。

## 1. 现状与硬约束

| 事实 | 依据 | 对设计的约束 |
| --- | --- | --- |
| v2 已冻结，只允许 additive。§7.3 只传 `{revisionId,digest}`，verify 不一致返回 409，重复 `requestId` 不比较。digest 格式为 `sha256:<64hex>` | `docs/runtime-protocol-v2.md:1-3`、`:114-123`、`:636-652`、`:914-916` | `tenantId`/`agentId` 和配置契约只能增量。verify 只比较 digest，多 revision 解释已批准 |
| runtime 不调用控制面，能力必须反映实测行为 | `docs/runtime-protocol-v2.md:68-73`、`:697-707`、`docs/custom-runtimes.md:25-34` | Actor 只读本地挂载。`verify`/`submissionIdentity` 只能在 TCK 通过后声明 |
| 当前 `actor.Client.Submit` 只发 `requestId/prompt/aggregateId`，`InsertRequest` 没有 revision/digest 参数 | `control-plane/internal/actor/client.go:221-222`、`control-plane/internal/store/store.go:253-260` | P1 必须先给请求 pin revision 并由 Dispatcher 发送 `config`，否则 echo 也未接线 |
| revision 权威内容是 JCS 字节，总量 ≤128 KiB。skills 在激活时拉取、校验，总解包 ≤64 MiB、下载 ≤128 MiB，并受 SSRF 限制 | `docs/agent-config-revisions.md:68-104`、`:140-235`、`control-plane/internal/domain/config.go:22-36`、`control-plane/internal/skills/materializer.go:34-40` | `config.json` 必须逐字节等于 `canonical_config`。每个 revision 与 binding 都需要数量与体积上限 |
| shared 每个 Agent 一个 Actor。dedicated 每个 `(tenant,agent,aggregate)` 一个 Actor。migration 011 允许新 binding 行但保持旧历史 | `docs/dedicated-actors.md:11-23`、`:137-168`、`control-plane/migrations/011_dedicated_phase3.sql:1-24` | 挂载状态按 `(binding_id, actor_uid)` 记录。shared 需要新增 opt-in 状态机 |
| `adapterTemplates` 按 adapter 选共享模板 | `control-plane/internal/actor/resolver.go:36-65`、`:253-269` | 同一 adapter 的 dedicated Agent 共用模板，静态 tenant/agent env 必然不可靠 |
| Substrate v1.1.0 无 ConfigMap、无 per-Actor env、无 `UpdateActorTemplate`，且 `UpdateActor` 拒绝 volume/mount 变化 | `control-plane/internal/ateapi/ateapipb/ateapi.proto:291-307`、`:1595-1599`、`:1794-1799`、`:1977-1987`、`:2471-2494`、[substrate@v1.1.0 actor.go:348-420](https://github.com/agent-substrate/substrate/blob/98439b14ecc47f0dbf8937dd3e67965fd1e6040b/cmd/ateapi/internal/controlapi/actor.go#L348-L420) | 配置通过模板级只读 OCI image volume 传递。原地切换需要支持卷引用替换的 Substrate 版本，见 §3.4 |
| 当前三个内置 adapter 都声明 `configRevision:"echo"`。Pi 的 dedup 在 `conversation.admit` 内。旧 runtime 忽略未知顶层字段。HTTP 路由只靠 runtime bearer token | `runtime/src/protocol.ts:101-117`、`runtime/src/runtime.ts:938-948`、`runtime/src/server.ts:147-150`、`:397-414`、`sdk/python/vela_runtime_sdk/protocol.py:609` | verify 必须在独立 dedup lookup 后、insert 前。P9 可先于 P10。身份字段的信任边界是控制面到 Actor |
| 当前工具幂等身份只来自 `VELA_TENANT_ID`/`VELA_AGENT_ID` | `runtime/src/tool-context.ts:26-55`、`sdk/python/vela_langgraph_adapter/tool_context.py:28-51`、`docs/runtime-recovery-semantics.md:137-164` | #184 要把身份随 submission 持久化，并保留旧记录 env/none 恢复语义 |
| `budget_deadline_at` 在创建请求时写入，但自动到期取消目前只覆盖 `origin='subagent'` | `control-plane/internal/store/store.go:253-260`、`control-plane/queries/subagents.sql:103-126` | 不能假设所有非终态请求会按 deadline 自动清理。digest 保留以请求状态为准 |

## 2. 统一通道与配置布局

```text
tenant API admission -> pin active revision (revisionId, digest) on agent_requests [P1]
  -> revision OCI layer + binding composite manifest
     contentKey = (tenant_id, configDigest, sorted skill digests, schemaVersion)
     composite = target active digest + nonterminal request and runtime-created submission digests
  -> ActorTemplate image volume at ${VELA_CONFIG_DIR:-/run/vela/config}
  -> dispatcher POST /submissions with config:{revisionId,digest} and binding-derived identity
  -> runtime: requestId dedup -> verify digest only -> execute
```

挂载布局见 [v2 §7.3.1](runtime-protocol-v2.md#731-actor-配置挂载176)。`VELA_CONFIG_DIR`
默认 `/run/vela/config`。

```text
${VELA_CONFIG_DIR:-/run/vela/config}/revisions/sha256-<64hex>/
  config.json
  manifest.json
  skills/<skill-name>/...
```

`manifest.json` 的最小形状如下。它只描述一个 revision 的配置与 skills，不携带 tenant/agent 身份。
`revisionId` 不作为 key，也不参与 verify 比较。

```json
{
  "schemaVersion": 1,
  "configDigest": "sha256:<64hex>",
  "skills": [{"name":"skill-name","image":"registry.example/ns/skill@sha256:<64hex>",
              "digest":"sha256:<64hex>","path":"skills/skill-name"}]
}
```

- **digest 与路径**。`verify` 的 wire `config.digest` 必须匹配 `^sha256:[0-9a-f]{64}$`。runtime 在
  任何文件系统访问前校验格式，然后把冒号替换为连字符得到固定目录名 `sha256-<64hex>`。禁止把 wire
  字符串直接拼进路径，也禁止把 `revisionId` 用作路径。`revisionId` 只用于审计和回显。`echo` 兼容性
  见 Q8。
- **contentKey** 为 `(tenant_id, configDigest, sorted skill digests, schemaVersion)`。内容寻址只在
  同一租户内复用。相同 `configDigest` 对应不同 skill 内容时必须 fail-closed。
- **tenant 安全边界**。即使两个租户的字节完全相同，也不得共享 registry repository/path、
  ActorTemplate、挂载目录或缓存元数据。每个 revision 层包含租户限定 envelope（如不透明 tenant
  hash 目录或 marker），使 OCI layer digest/diffID 在租户间不同。Substrate 节点缓存按 diffID 共享
  layer，见 [substrate@v1.1.0 imagecache README](https://github.com/agent-substrate/substrate/blob/98439b14ecc47f0dbf8937dd3e67965fd1e6040b/internal/imagecache/README.md#L18-L35)，因此不能只靠 repository 路径隔离。
- **OCI layer**。每个 revision 单独构建一个不可变 OCI layer，包含 `config.json`、`manifest.json`
  与该 revision 的 skills。binding 的 composite image 只组合 §3.3 定义的 desired 集合，
  不重新复制或打包配置。切换只更新 manifest，降低构建延迟。manifest 变化
  会改变 `bundleDigest` 并使 snapshot 失效，冷启动成本明确接受。
- **verify 规则（H2 已批准，见 Q1）**。runtime 只接受“digest 格式合法、`revisions/sha256-<64hex>` 已挂载、
  且该目录 `config.json` 的精确字节 SHA-256 等于 digest”的新 admission。它不比较 `revisionId`。
  目录缺失、不可读、文件损坏或哈希不一致时返回 `409 {"error":"config mismatch"}`，不把 `/readyz`
  置为失败，避免唤醒时 crash-loop。格式错误的 digest 在配置文件访问前返回
  `400 {"error":"invalid config"}`，见 Q8。
- **新 admission 的配置快照**。verify 通过后，adapter 从同一份已校验的 `config.json` 读取该 run 的
  配置，并把 `config` 引用随 submission 持久化。重启和重放使用首次 admission 的引用，不读取当前
  active。
- **echo**。只记录和回显。内置 adapter 的能力声明与运行模式一致，生产启用 `verify` 的验证门槛见
  §3.6。

## 3. 逐项设计

### 3.1 (1) submission 增量字段与 Actor 物化身份

| 候选 | 取舍 | 结论 |
| --- | --- | --- |
| A. submission 增加可选 `tenantId`、`agentId` | 控制面天然知道身份，shared/dedicated 统一，随 submission 恢复 | **采用**（Q6，[v2 §7.5](runtime-protocol-v2.md#75-submission-identity)） |
| B. 身份写进 ActorTemplate env 或镜像 | dedicated 多 Agent 共用 adapter 模板时静态值必错，换 binding 要重建模板 | 不采用 |

字段与信任边界如下。

- `tenantId` 为非空白字符串，≤128 字节，沿用 `control-plane/internal/store/registry.go:37-40`。
  `agentId` 是 UUID。`domain.Request.AgentID` 的类型是 `uuid.UUID`
  （`control-plane/internal/domain/domain.go:17`），API 通过 `uuid.Parse` 校验输入
  （`control-plane/internal/api/api.go:409`、`:789-796`），控制面发送其规范小写字符串。两者必须成对
  出现。runtime 按收到的字符串原样持久化，不做归一化。仅出现一个字段时返回 400，且不与 env 拼接。
  两者都缺省时回退旧的 env/none 行为。
- Dispatcher 只从已加载的 pinned binding 行派生 `tenantId`/`agentId`，并断言其与请求记录一致。
  不得从租户请求体、prompt 或 query 取这两个字段。Runtime 路由仅由 bearer token 保护
  （`runtime/src/server.ts:147-150`），因此控制面必须在发送前完成绑定校验。
- Runtime 只在新 `POST /submissions` 接收这两个字段。`/input`（包括 `kind:"message"`）不得携带
  或覆盖身份。重复 `requestId` 命中时直接返回原 submission，不比较、不覆盖。身份与 submission
  一起持久化后不可变，恢复和重放使用首次值。
- 不新增 `GET /submissions/:id` 身份回显。控制面持有权威值，保持 wire 最小。
- **升级路径**。P10 之前已持久化的 submission 没有身份字段。它们的恢复继续使用旧
  `VELA_TENANT_ID`/`VELA_AGENT_ID` 或 none 行为，绝不借用后续请求的身份。#184 之后工具键的来源改为
  每个 submission 持久化的身份，见 [recovery X1](runtime-recovery-semantics.md#x1-external-effects-and-idempotency) 与
  [#194](https://github.com/ai-hermes/vela/issues/194)。
- 完整请求身份与完整环境变量身份不同时，runtime 使用请求身份并告警一次。P10 后保留 env/none 兼容回退，见 Q6。
- 新增实测 capability `features.submissionIdentity`。控制面无法判断是否使用工具幂等键，因此对所有缺少该能力的
  dedicated Actor 告警，每个 Actor client 实例最多一次。准入继续兼容并沿用原有 env/none 行为，见 Q7。
- `manifest.json` 是 per revision 内容，contentKey 不含 `agentId`，同一租户两个 Agent 配置相同时会
  共享 manifest，因此它不能承载 Agent 身份，也不做身份交叉检查。身份唯一来源是 pinned binding
  派生的 submission 字段。
- shared 和 dedicated 两条路径都由控制面填入。Python SDK 在 `SubmitRequest`/`parse_submit_request`
  增加可选字段并传给 adapter。第三方 runtime 按 v2 §2 忽略未知字段，继续使用 env/none，不伪称
  支持 `submissionIdentity`。

### 3.2 (2) ConfigMap、Volume、Substrate 模板文件与 bundle 内容

| 候选 | 体积 | 延迟 | 隔离与可写性 | 结论 |
| --- | --- | --- | --- | --- |
| ConfigMap | 无原生支持 | 无 | Substrate v1.1.0 没有 ConfigMap volume | 不可用 |
| ActorTemplate 文件或 env | env 单值 ≤32 KiB、最多 32 项 | 低 | 无任意文件机制，内容进入模板元数据 | 不可用于 128 KiB 配置与 skills |
| `durable_dir` | 受镜像/卷限制 | 低 | Actor 可写，控制面无法提供只读权威副本 | 不采用 |
| `external` CSI volume | 由 CSI 决定 | 依赖 CSI | preview 能力，无只读 mount 字段，需额外供给机制 | 暂不采用 |
| `system_info` volume | 受平台投影限制 | 低 | 只允许 Actor metadata 与 trust bundle | 不可承载配置 |
| OCI image volume（多 revision） | config ≤128 KiB，skills 解包 ≤64 MiB、下载 ≤128 MiB | 首次拉取和换 `bundleDigest` 有冷启动成本，warm 节点可复用 layer | 只读、digest 固定，按租户隔离 layer/manifest/模板/缓存元数据 | **推荐** |

依据是 `control-plane/internal/ateapi/ateapipb/ateapi.proto:1934-1992`、`:1775-1782`、
  `:1879-1894`、`:2142-2175`、`:2242-2259` 与 `docs/agent-config-revisions.md:220-235`。
`ImageVolumeSource` 只读挂载且更换 image 会使 snapshot 失效，因此设计接受配置集合变化时冷启动。
每个 revision 一个 OCI layer，binding composite 只改 manifest 引用，避免切换时重新打包配置。
合成镜像发布前，控制面从同一租户的 bundle repository 确认 desired 集合的每个 revision layer 已可用，
按 config digest 排序引用这些 layer，并返回以 manifest digest 固定的镜像引用。

物化与安全规则如下。

- 控制面复用 `skills.Materializer` 拉取、校验和解包 skills，再把 `config.json`、`manifest.json`
  和已校验 skill 目录打成内容寻址的 revision layer。revision layer 与 binding composite manifest
  都按租户隔离。
- **bundle 禁放凭据和 egress rules**。不得包含 registry 密码、`credentialEnv` 值、控制面 token、
  本地缓存路径或 egress 规则。`credentialRef` 是非密钥引用名，必须保留在精确 `config.json` 中以
  维持 digest。解析后的凭据只存在于控制面。egress 规则继续由集群 profile / EgressPolicy 管理。
- **skills 许可**。只重新分发许可允许的 skill。不允许再分发时激活失败，不把内容打进 bundle。
- **skills registry 凭据**。内部 registry 由平台运维，repository/path 按租户隔离。写凭据只给控制面，
  拉取凭据只给 Substrate worker，worker 必须能访问 registry。见 Q5。Substrate 节点缓存按 diffID
  共享 layer，租户限定 envelope 使各租户的 diffID 不同，见 §2。
- **体积上限（Q9）**。除现有 config 与 skill 上限外，每 revision 解包后 ≤65 MiB（64 MiB skills
  加 1 MiB config/manifest/元数据），每 binding 最多 8 个 revision，且 composite 解包总量
  ≤512 MiB，含已挂载的平台价格层。达限语义见 §3.5。
- **C1**。Node 和 Python 的基础 ActorTemplate 各声明一个只读 config image volume
  `vela-config`，挂载到 `/run/vela/config`，并设置同路径的 `VELA_CONFIG_DIR`。创建模板时将
  `<CONFIG_PLACEHOLDER_IMAGE>@<CONFIG_PLACEHOLDER_IMAGE_DIGEST>` 替换为 worker 可拉取、
  平台发布的空 OCI 镜像及其 digest。Actor 创建时即具备卷和挂载，后续切换沿用原布局。
  占位镜像对应空的已挂载 revision 集合。echo 跳过读取，verify 下省略 `config` 的请求沿用普通
  准入语义。带配置 pin 的请求等所需 digest 真正挂载后才派发，v2 §7.3.2 的 409 规则照常适用。
- 派生模板保留 base 的容器、资源与 snapshot 配置，基础 runtime 模板显式设置
  `snapshotConfig.goldenSnapshotConfig.mode: GOLDEN_SNAPSHOT_MODE_DISABLED`
  （`runtime/deploy/substrate/README.md:241-243`）。启用 golden snapshot 会为每个集合创建 golden
  Actor，且该 Actor 没有 per-Actor egress policy，依赖 PostgreSQL 的 runtime 无法 ready。egress 继续
  由 profile/EgressPolicy 管理，不进入 bundle。

### 3.3 (3) 激活、派发写入与在途/新 run 边界

| 候选 | 取舍 | 结论 |
| --- | --- | --- |
| 租户 API admission 时固定 revision | 请求边界清晰，重复 `requestId` 保留首次配置。旧 queued 请求仍需保留 digest | **推荐** |
| 派发前读取当前 active | 切换快，但已返回 202 的请求会静默换配置 | 不采用 |
| 激活时立即修改 Actor | 延迟低，但会改变已 admitted/interrupted run，违反 v2 §7.3 的生效边界 | 不采用 |

**P1 是独立前置 PR**。Admission 在插入请求的事务内为已实测 verify 的目标 binding 保存
`request_config_pins`。Dispatcher/Actor client 按 v2 §7.3 发送 `config:{revisionId,digest}`，
重试沿用首次 admission 的 pin。P1 是 P4/P8 和 #176 验收项“下一个新 submission 使用新 digest”的前置条件。

激活与派发规则如下。

- **同步构建 revision layer，异步切换 binding（Q11）**。需要物化的 activation 在事务外同步构建并
  推送目标 revision layer，超时可配置，默认沿用现有 5 分钟预算。layer ready 后才把 revision 置为
  active。失败时保留原 active。无效 skill/凭据/许可复用 `400 {"error":"invalid skill artifact"}`
  或现有凭据错误。registry 网络故障或超时返回 `503 {"error":"config bundle materialization failed"}`，可重试。
- **admission pin（R5-5）**。租户 API 对已实测 verify 的 binding 的新 admission 与 active revision
  切换串行化，在同一逻辑步骤固定当时 active revision 的 `(revisionId,digest)`。激活前已返回 202 的请求保持旧 digest，激活后
  新 admission 固定新 digest。§6 会话链沿用下文的继承规则。若 Agent 没有 active revision，则不 pin、
  不发送 `config`、不因配置切换 fence、不构建空 bundle。
- **mounted 集合**。每个 verify binding 的 desired mount 集合包含目标 active digest、所有非终态
  请求的 digest（queued/dispatching/admitted，含 interrupted），以及 runtime 创建的非终态
  submission 的 digest。即使 Actor 冷启动，interrupted run 仍从持久化的 `config` 恢复。
- **runtime 创建的 submission（R4-7）**。若 v2 §6 的 `/input` 返回 `createdSubmissionId`，P0b
  规定新 submission 持久化继承 `/input` 寻址的 submission 的 `{revisionId,digest}`（含没有引用的情形），
  新 run 使用该引用指向的已物化配置，幂等重放沿用首次结果。wire 保持原有形状。控制面从同步和后台
  input receipt 记录的 `createdSubmissionId` 跟踪在途引用，见 `control-plane/internal/api/input.go:243-265`
  和 `control-plane/internal/worker/waits.go:698-715`。父 submission 进入终态也要保留子引用。
  会话链可持续保留旧 digest。多个长链可能占满 binding 的 revision 容量，达限策略见 Q9。
- **全量 dispatch fence**。只检查请求 digest ∈ `mounted_digests` 不足以阻止切换窗口。所有 verify
  binding 都需要一个持久化 switch fence 与 lease。切换 worker 在调用 `prepare-sleep` 前，先在同一
  DB 事务中取得租约、进入 `config_switching`/`switching` 状态并递增 `config_fence_epoch`。该 fence
  覆盖该 binding 上所有 `Submit`、wake（包括 reconciler 分组的 `Ready`）、`/input` 与 cancel 投递，
  对所有 digest 生效。常规投递或 wake 必须先领取同一 fence 下的 claim。drain 期间的 cancel 和
  结果未知的 Submit 重放只走下文规定的例外。
- **原子 dispatch claim 与竞态**。Dispatcher 在可能唤醒 Actor 之前，必须在同一 DB 事务中检查
  fence 与 `mounted_digests`，并为该请求写入 in-flight dispatch claim（携带 fence epoch 与过期时间）。
  若 claim 先提交，切换 worker 等待该临界区结束；若 fence 先提交，Dispatcher 延后派发。
  原子 DB 记录参考 `control-plane/internal/store/emergency.go:173-185`。
- **claim 的 TTL 与不确定投递**。TTL 必须覆盖整个临界区，从 `ResumeAggregate`、`Ready`、
  `RecoverAggregate` 到 `Submit`（含恢复后的重试）及写回 admission 结果。见
  `control-plane/internal/worker/dispatcher.go:163-219`、`:246-273`。操作预算必须落在有效 claim 内。
  切换 worker 等待在途 claim 结束并收敛投递结果，之后才调用 `prepare-sleep`。
  context 取消、超时或 claim 过期都无法证明 Submit 未送达。**结果未知的 Submit（R4-6）** 由
  reconciler 确认旧 worker 已停止发起 RPC 后，在 fence 内取得专用于该请求的新 claim，在同一
  pinned binding 以相同 `requestId` 和原始 payload 重发 `POST /submissions`。按 v2 §7.3 去重，
  已受理时取回原 submission，未受理时按原配置受理。记录结果后按 §3.4 drain，仍不确定则保留
  fence。晚到的原请求沿用同一 key，不能产生第二个 submission。
  有未收敛 claim 的 queued 请求保留级联取消意图，先收敛 admission，再走 admitted 取消路径
  （[等待与取消](control-plane-waits.md) §5.1）。
- **queued 新 digest 不阻塞切换**。配置切换使用独立 `ClaimAggregateConfigSwitching`，不使用拒绝任何
  queued 请求的 `ClaimAggregateSuspending`（`control-plane/queries/aggregate_bindings.sql:219-238`）。
  新 digest 请求可以保持 queued，等切换完成后派发。旧 digest 的非终态请求仍保留在 mounted 集合中。
- **失败清理**。切换失败必须恢复 Actor 到已知状态并释放 lease/fence，或保持 fence 交给 reconciler
  重试。不得在 Actor 状态未知时重新开放派发。具体状态机见 §3.5。

### 3.4 (4) dedicated/shared 休眠唤醒、active switch 与 Substrate 版本门槛

| 候选 | 取舍 | 结论 |
| --- | --- | --- |
| 删除并按新模板重建 Actor | 创建路径简单，但 UID 变化，binding/harness 状态失配 | 不采用 |
| 仅在 idle suspend 时更新模板 | 新 digest 请求 queued 后 `ClaimAggregateSuspending` 永远拒绝，形成 H1 死锁 | 不采用 |
| 专门 active switch：lease + fence → prepare-sleep → 同步 suspend → update → resume → probe | 保持 UID，允许 interrupted 继续，queued 新 digest 不阻塞切换。依赖 Substrate 支持更新 image volume 引用 | **采用，平台路线见 Q2** |

**dedicated active switch（H1）** 参考 `reconcileEgressRecord` 的 active 分支
（`control-plane/internal/provision/maintainer.go:546-623`）。流程如下。

1. Activation 已把新 revision 置为 active。Reconciler 为缺少 desired digest 的 binding 更新
   assignment。没有非终态请求的 suspended binding 只持久化 desired 集合，等实际 wake 再切换（R4-4）。
2. Worker 在 DB 事务中取得 aggregate lease，写入 `aggregate_bindings.state='config_switching'` 与
   `config_fence_epoch`，并持久化 switch phase。该 claim 允许 queued 请求，允许从 `active` 或
   `suspended` 进入，且必须与 idle suspend、resume、egress update 互斥。
3. **递增 drain（R4-1）**。旧 claim 排空后调用 `prepare-sleep`。遇到 `409 busy` 时记
   `actor_busy`，持有 lease/fence 重试。首次窗口用现有重试退避的初始值，后续窗口逐次加倍，
   每次以最早仍等待的新 digest 请求在 Q12 下的剩余预算为上限。暂无此类请求时使用初始窗口。
   持久化窗口和截止时间，接管时沿用。窗口到期仍 busy 时确认 Actor 仍 active，释放 lease/fence 后
   退避重试。drain 和退避均计入从请求创建起算的 10 分钟。预算耗尽时按 Q12 结算，
   再以仍在等待的请求计算预算。
   Fence 延后所有新 Submit 和 `/input`。drain 包含 fence 生效前已在 runtime 受理的 submission
   和已排队的 `followUp`（R5-5）。例如 Pi 的 admission 按会话串行，已受理的后续工作仍可依次进入
   running。见 `runtime/src/runtime.ts:919-949`、`:1230-1235` 和 v2 §6
   （`docs/runtime-protocol-v2.md:489-499`）。
   Running 可结束或进入 `interrupted`；只剩等待 pending 的 run 时 `prepare-sleep` 必须成功，
   无需等 fence 拦住的输入（v2 §4.7，`docs/runtime-protocol-v2.md:422-431`）。
   drain 入口开放时，cancel 和租户 live 读取通过同 epoch claim 访问已确认 awake 的 pinned Actor。
   worker 关闭入口并排空在途操作后，在调用 `prepare-sleep` 前暂存本轮工具历史。只有同一 epoch
   的 `prepare-sleep` 返回 200 才发布快照。收到 409 或其他失败时丢弃暂存结果。409 时重新开放 drain 入口。
4. **同步 suspend（R4-8）**。`prepare-sleep` 成功后以
   `SuspendOptions.mode = DURABILITY_MODE_SYNCHRONOUS` 调用 `SuspendActor`。现有 wrapper 不传
   options，P3a 扩展 wrapper 并读取 snapshot 状态与标识，见
   `control-plane/internal/ateapi/client.go:402-420` 和
   `control-plane/internal/ateapi/ateapipb/ateapi.proto:2511-2551`。校验 UID、`ACTOR_STATE_SUSPENDED`
   与当前 durable snapshot `COMPLETED`。已 suspended 时跳过 prepare/suspend，读取对应 snapshot；
   对已休眠 Actor 重发同步 suspend 也不会等待旧 snapshot 上传。
   `PENDING` 时在有界操作预算内复查同一 snapshot。超时、上传明确失败、报告 `FAILED` 或缺少
   可用 snapshot 时记录原因。若 Actor 已确认 suspended，结束本轮切换并按照下文走按需普通 resume
   （R5-6）。未确认 snapshot 已完成不得执行第 5 步；
   Actor 状态未知时保留 fence 交由 reconciler 核实。当前 vendored proto 的状态只有
   `UNSPECIFIED`、`PENDING`、`COMPLETED`（`control-plane/internal/ateapi/ateapipb/ateapi.proto:369-376`），
   失败信号也可能来自 RPC 错误。
5. Worker 调用 `UpdateActor` 指向只替换 config image volume `reference` 的派生模板。新 composite
   使用 §3.3 的 desired 集合。Substrate 版本与卷形状要求见下文。
6. `ResumeActor` 后校验 UID，再 `Probe` 校验 UID/harness 与 pinned binding 一致。成功后在同一 DB
   事务中提交 `mounted_digests`、composite `bundleDigest`、清除 switch fence/lease，并把 aggregate
   恢复为 active。queued 新 digest 请求随后可被 claim。
7. 旧 interrupted run 在 resume 后仍使用旧 digest，因为旧 revision layer 仍在 composite image 中。
   新 run 使用新 digest。此结果必须覆盖 restart、snapshot 失效后的冷启动和 suspend/wake。

**休眠唤醒先检查 assignment（R4-4）**。Activation 本身不为无非终态请求的 suspended binding
触发任何 Actor RPC。下一次有实际 wake 需求时，若 desired digest 尚未挂齐，admission 复用已有
binding 并入队，由切换 worker claim、确认 snapshot `COMPLETED`，再在同一 fence 下执行
`UpdateActor` → `ResumeActor` → probe，成功才更新 mounted 状态。已挂齐且无 fence 时可走普通 resume。

**快照未就绪时的 wake（R5-6、R6-9）**。本轮切换延期后，已有 mounted 集合能满足的工作（如旧 run 的
`/input` 或 cancel）可按原模板普通 resume，经 UID/harness 核验后继续。管理端显式 wake 也可用
该路径。普通 resume 成功后保持现有 mounted 集合，由切换 worker 按退避策略重新发起 active switch。
queued 请求会挡住 idle suspend（`control-plane/queries/aggregate_bindings.sql:202-215`），因此重试
使用允许 queued 的切换 claim。若 Actor 仍休眠，snapshot 变为 `COMPLETED` 后可重新检查。需要未挂载
digest 的新请求保持 queued 并按 Q12 结算，它们不触发旧模板唤醒。若普通 resume 也失败，按下文恢复。

Agent 通过 `call_agent` 调用另一 Agent 时，子请求的 pin 完全由目标 Agent 在该子请求准入时的 active revision 决定（如有）。

每个入口在任何 wake RPC 前都按 pinned binding 检查 assignment 和所需 digest。

| 入口 | assignment 决策 |
| --- | --- |
| 租户 admission，`control-plane/internal/api/api.go:523-545`、`control-plane/internal/provision/provision.go:474-503` | 既有 binding 复用并入队，实际唤醒由派发或切换 worker 发起。 |
| Dispatcher，`control-plane/internal/worker/dispatcher.go:163-219`、`:246-262` | 检查请求的 pin 覆盖，再决定普通 resume/recover、切换或延后。 |
| Waits 投递，`control-plane/internal/worker/waits.go:130-170` | 即时 HTTP 仍只投递给已醒 Actor；后台按目标 submission 的 digest 决定是否唤醒。 |
| Cancel，`control-plane/internal/api/cancel.go:77-102`、`control-plane/internal/worker/waits.go:1215-1245` | 同步与后台都按原 submission 的 binding 和 digest 判断，drain 内使用不唤醒的例外路径。 |
| 管理端 resume，`control-plane/internal/api/registry.go:297-329` | 从 suspended 唤醒也须检查 assignment；进行中的 `config_switching` 沿用管理端冲突响应。 |

其他后台路径复用同一检查。分组 reconciler 和 harvest 的 `Ready` 受 wake fence 限制；
egress 的 resume 由持 lease 的 worker 在既有 mounted 集合上执行。

**失败恢复与可重试** 如下。

- `prepare-sleep` 返回 409 busy 时按第 3 步 drain。其他暂时性错误只有在确认 Actor 仍 active 后，
  才释放 lease/fence 并指数退避。
- `UpdateActor` 报错后先核对 Actor 引用的模板。确认旧模板仍生效时，resume/probe 后恢复 active。
  结果未知或恢复失败时保留 `config_switching`，交给 reconciler 继续恢复，期间禁止派发。
- `UpdateActor` 成功但 `ResumeActor`/probe 失败时，持久化 phase 为已更新，保持 fence 并重试 resume
  /probe。不得回滚到旧模板后再假装切换成功。
- lease 过期后另一个 worker 可以接管。每一步 Actor RPC（包括恢复）前都重新核验 binding、lease owner
  与 epoch，写回也以 `lease_owner` 和 `config_fence_epoch` 为条件。失去 lease 或 epoch 后立即停止，
  由新 owner 核对任何已发 RPC 的结果。
- 永久性错误（UID/harness 漂移、base template 失效、平台拒绝 volume 变更）把 assignment 标为
  `blocked`/`stale`，不再热循环重试。请求保持 queued 或按 Q12 有界失败，operator 可见原因。

**Substrate v1.1.0 不支持切换，Q2 已决定走上游路线**。v1.1.0 的 `UpdateActor` 要求 suspended，
并要求新旧模板的 volumes 与 volume mounts 完全相同；改 image 引用会返回 `FailedPrecondition`。
见 [substrate@v1.1.0 actor.go:348-420](https://github.com/agent-substrate/substrate/blob/98439b14ecc47f0dbf8937dd3e67965fd1e6040b/cmd/ateapi/internal/controlapi/actor.go#L348-L420)。

- **所需能力**。在 `SUSPENDED` Actor 上，`UpdateActor` 只允许替换已有 config image volume 的
  `reference`。模板的其余字段保持不变，包括 mounts、卷名和类型、durable volumes 和 snapshot
  位置，且 Actor UID 保持不变。禁止删除旧模板后借 `errActorTemplateNotFound` 跳过卷检查。
- **首次挂载（C1）**。新 dedicated Actor 用 §3.2 的占位卷模板创建，再 resume/probe。
  只有 probe 实测 `configRevision: "verify"` 才进入 P3c2 的换卷路径，仅替换配置卷的
  `reference`。写 gate 前核对 Substrate 返回的实际 Actor 模板和运行时容器的配置卷及挂载路径，
  并确认版本通过 Q2 门控。其他 probe 结果走 echo 路径。已有 gate 在更新的观测确认不具备资格时失效。
  shared opt-in 同样先检查兼容卷，再取得实测结果。base 漂移需要改变其它字段时，assignment
  保持 `stale` 并暴露原因。
- **旧 Actor（C2）**。缺少兼容配置卷或 mount 的旧 dedicated/shared Actor 保持 echo，不写
  binding gate，不做在线升级或删除重建。Reconciler 将其视为不具备配置切换资格，跳过重试。
  Dedicated planner 用 Substrate 元数据复核已有 verify gate，无需唤醒 Actor。确认实际模板不兼容时，
  在同一事务中撤销被观测的 gate、标记 assignment 为 blocked 并保留 mounted 集合。
  Actor 或模板读取失败时保留观测，沿用计划重试退避。
  兼容结果按 binding、Actor UID、gate 观测与 aggregate epoch 在进程内复用。
  `CONTROL_CONFIG_TEMPLATE_RECHECK_INTERVAL` 设置最长复用时间，默认 `1m`，支持 Go duration 格式。
  gate 或 epoch 变化时重新检查，写回继续核对数据库中的 gate 和 lease。
  [C1/C2 维护者决定](https://github.com/ai-hermes/vela/issues/176#issuecomment-8281642927)
- **同步 suspend**。切换遵循第 4 步的 snapshot 门槛，实测同步 suspend 耗时 0.1–0.4 s。
  配置镜像变化接受冷启动，已完成的 durable snapshot 保留 `/data`。
- **异常 resume 恢复触发（R5-7）**。若 `ResumeActor` 返回异常或 probe 连续失败，在现有操作预算内
  读取同 UID Actor。只有确认状态为 `ACTOR_STATE_CRASHED` 且平台确认原 worker 已不存在，才进入
  Revert 流程。原 worker 身份取自 suspend 前记录或平台失败诊断，`SUSPENDED` 和 `CRASHED` 的
  Actor 可能已清除 assignment。仅网络超时、容量不足或 harness 不匹配时
  沿用相应失败处理。见 `control-plane/internal/ateapi/client.go:423-441` 和
  `control-plane/internal/ateapi/ateapipb/ateapi.proto:1125-1152`。执行方为
  admission 的 `resumeClaimed`、Dispatcher 的 `ResumeAggregate` / `RecoverAggregate`、egress
  maintainer 或配置切换 worker。调用方中断则由 reconciler 接管。现有同步入口见
  `control-plane/internal/provision/provision.go:670-735`、`:741-795`、`:813-877` 和
  `control-plane/internal/provision/maintainer.go:582-599`。整个恢复使用该 binding 的 aggregate
  lease（shared 用 assignment lease）。已有 owner 沿用 lease。active 上的 `RecoverAggregate`
  在同一事务领取 lease、推进 epoch、进入 `config_switching` 并登记 `switch_kind='recover'`，
  使普通派发与 idle suspend 无法交错。若由在途 dispatch claim 发起，该 claim 随同进入恢复临界区，
  只等待其他在途操作。恢复完成后经 probe 和条件写回才开放派发。
  校验 epoch 后，以当前 Actor 的 UID/version 填入 `RevertActorRequest.Options`，回到上一个
  `COMPLETED` durable snapshot，再 resume 一次。guard 拒绝时重新读取身份与状态，交回正常
  失败恢复。Revert 成功时审计工作区回滚并记录 snapshot 标识。resume/probe 成功后持同一 lease，
  按下文的状态存储位置核对与通知。
  见 `control-plane/internal/ateapi/ateapipb/ateapi.proto:53-59`、`:2591-2626` 和
  `control-plane/internal/worker/reconciler.go:217-236`。没有可恢复的 `COMPLETED` snapshot 或再次
  resume 失败时，走现有失败恢复。此机制独立于 Q2，支持带 guard 的 `RevertActor` 的部署均可启用，
  包括 v1.1.0；能力未知的版本关闭自动 Revert。idle/egress suspend 仍用异步默认值。
  正常唤醒遵循 v2 §4.7 的 pendingInputs 恢复语义。见 [Substrate v1.1.0 Revert 实现](https://github.com/agent-substrate/substrate/blob/v1.1.0/cmd/ateapi/internal/controlapi/workflow_revert.go#L52-L86)。
- **卷替换版本门控（R7-7）**。上游合入前，启用此能力的 Vela 只能用
  [`warjiang/substrate@feat/repoint-image-volume`](https://github.com/warjiang/substrate/tree/feat/repoint-image-volume)
  的 `v1.2.0-imgvol.1` 镜像。上游合入后，仅放行确认包含该能力的发布版本。v1.1.0 和未知版本
  关闭该能力。P1–P3 可基于 fork 开工。见 [Q2 平台实测](https://github.com/ai-hermes/vela/pull/195#issuecomment-8225647767)。

**运行时状态位置（R6-1，方案 A）**。控制面部署或 profile 按实际 runtime 声明 `runtimeStateLocation`
为 `snapshot` 或 `external`，缺省为 `snapshot`，以 binding 的部署配置为准。
OpenAI Agents 的文件状态放在 Actor 快照内，使用 `snapshot`。pi-durable 的实际 profile 声明
`external`，持久状态在外部 PostgreSQL，若恢复时仍连接同一存储，Revert 只回滚工作区。
声明是控制面配置，不新增 runtime wire 字段或 capability。
见[部署契约](../control-plane/deploy/kubernetes/README.md#runtime-state-location-and-revert-176)、
`docs/dedicated-actors.md:70-77`、`docs/runtime-recovery-semantics.md:10-22`。

- `external`：租户只收到“工作区已回滚”的通知。wait、子 submission 和原请求仍在已验证的 binding
  上通过 GET 核对。全程不发 POST，不套用下文的消息丢失、重开 wait 或补偿 cancel；独立的 GET
  404 走既有丢失核对，不归因为快照回滚。
- `snapshot`：按下文执行回滚补偿。正常重启及 sleep/wake 仍按 v2 §4.1、§4.7 恢复；原收据、
  终态和控制面已导入的产物继续遵循 v2 §4.2、§6、§7.2 及租户契约。

**回滚纪元与恢复顺序（R6-2、R7-6）**。文件存储的 submission 计数器随快照回退，数值 ID 可以复用。控制面按
`(binding, revert_epoch, submission_id)` 保存运行时引用。确认 Revert 成功后在同一恢复 lease 下
持久化推进一次纪元，保留恢复 fence。控制面仍可接受 admission 并保持 `queued`。先结合快照边界用 GET
核对旧纪元中所有待核对的引用，完成前控制面对该 binding 的 runtime 禁止任何 POST，包括 `/submissions`、
`/input` 和 cancel。先前已标记丢失的引用继续只读控制面记录。GET 遇到传输错误或结果不明时，
保留 fence 并重试核对。
全部核对完成后，先执行适用的补偿 cancel，再开放常规派发。存续的原对象恢复代理；丢失的原引用只返回
控制面失败记录。新对象即使复用了相同数值，也只登记在新纪元。旧收据保留原 ID 和原绑定引用。
见 `runtime/src/adapters/openai-agents/store.ts:242-254`。

**核对窗口（R6-3、R7-4）**。扫描 pinned binding 时以确认 runtime 受理或投递成功的时间为准。
复用 `request_waits.accepted_at`、receipt 的 `accepted_at` 及后台 cancel 的 `cancel_accepted_at`。
P3c2 新 migration 给 `agent_requests` 增加可空 `admitted_at`，`MarkAdmitted` 以 `COALESCE`
记录首次受理。同步 cancel 拿到 runtime 成功结果时，以 `COALESCE(cancel_accepted_at, clock_timestamp())`
写入 015 已有的列；控制面终态短路无需记录送达时间。请求创建和 cancel intent 时间各自保留原含义。
终态以结算时间入选，子 submission 同时关联原 receipt 的受理时间。按 Substrate 捕获时间与 DB
时钟的已知偏差上限向前扩大窗口。历史记录的 `admitted_at` 或同步 cancel 的 `cancel_accepted_at`
缺省，以及捕获时间或偏差不可用时，全量核对相应记录。
投递中或结果未知的记录一律先 GET 核对，不能确认时保持待核对，禁止把时间或 POST 当成受理证据。
见 `control-plane/queries/waits.sql:53-64`、`:340-345`、
`control-plane/queries/input_receipts.sql:92-104`、`control-plane/queries/requests.sql:26-32`、
`control-plane/internal/api/cancel.go:46-55`、`:134-142`、`control-plane/migrations/015_cancel_retry.sql:6-10`。

**快照内状态的补偿**。持恢复 lease 完成全部旧引用的 GET 核对，再执行补偿并开放常规派发。

- **Targeted wait（R6-4）**。若恢复后的 `GET /submissions/:id` 确认同一 pending 再次处于未解决状态，将旧
  wait 标为因回滚丢失并作废，为该 pending 新建 wait，使用新的 waitID 和 `cpw:<newWaitID>`，
  等租户重新决定。旧 wait 与原收据保留关联，只保留幂等元数据，遵循 §11 的 payload 清除要求。
  原租户 key 仍按 receipt-first 返回原 `202`。新租户 key 只在 runtime 确认该 target 未解决且新
  wait 为 open 时可投递；target 仍已解决时换 key 仍返回 `409`。GET 返回 200 但没有该 pending
  时只作废旧 wait；submission 返回 404 时走下文父请求结算。新 migration 将 014 的
  `(request_uuid, pending_id)` 唯一性限定为非 `void` 的 `submission_input` wait；当前查找和 upsert
  使用同一谓词，旧 wait 仍通过 receipt 查到。记录审计，以及需重新决定时的租户通知。
  见 `docs/runtime-protocol-v2.md:274-283`、`:886-889`、`docs/api-contract.md:601-633`、
  `control-plane/internal/worker/waits.go:211-220`、`control-plane/migrations/014_request_waits.sql:47-48`。
- **无 target message**。snapshot 后已受理的 `cpi:<receipt>` 一律按丢失处理。原收据仍可原样重放，
  保留 `inputId` 及 `createdSubmissionId` 的原值或缺省。记录审计和租户通知，说明消息可能未生效，
  由租户决定是否用新 key 重发。无论 payload 是否仍存在，都禁止自动执行或用 `POST /input` 探测。
  若快照边界不可用、消息已确认受理且没有 `createdSubmissionId`，父 submission 的 GET 无法证明
  消息仍在快照内。保留原收据，按原 receipt 写入 `snapshot_rollback` 通知，告知租户消息可能丢失。
  其余引用完成 GET 核对及适用补偿后，恢复常规派发。
  见 `docs/runtime-protocol-v2.md:493-499`、`control-plane/internal/worker/waits.go:698-706`。
- **§6 子 submission（R6-6、R7-2）**。原 `createdSubmissionId` 经已验证 Actor 的 `GET` 确认 404 时，控制面记录
  `status=failed`、`failure.kind=unknown_submission`、`failure.reason=snapshot_rollback` 并审计。
  租户通过现有请求详情或 `request` SSE 帧的 `rollbackNotices[]` 读取
  `{receiptId, createdSubmissionId, reason:"snapshot_rollback"}`。失败明细保存在控制面表中，按原
  receipt 和回滚纪元找回，供审计和管理端查询。原收据重放与 v2 §6 的 runtime GET 沿用原语义。
- **原请求与 cancel（R6-6、R6-8、R7-3）**。已受理的父请求在已验证 Actor 上确认回滚丢失（404）时，
  沿用 `unknown_submission` 结算。结算持久化控制面生成的 `result.reason=snapshot_rollback`。
  P3c2 更新 presenter 的 `unknown_submission` 分支，将该原因呈现为 `failure.reason`。
  snapshot 后已结算的请求若仍存在，向 runtime 发 §3 cancel 并审计；已记录 `cancel_requested_at`
  且经 GET 核对仍可取消的请求重发 cancel。复活的终态 run 在 cancel 送达前仍可能执行工具或产生
  外部副作用，按 v2 §3.2、§11 的 at-least-once 处理。控制面保留原终态、final snapshot、结算及
  已导入产物，避免重复结算或发布。P3c2 将 `api-contract.md` §3 的 `unknown_submission` reason
  列更新为“缺省或 `snapshot_rollback`”（`docs/api-contract.md:196-208`）。
  见 `docs/runtime-protocol-v2.md:152-158`、`:632-634`、`:890-891`、
  `control-plane/internal/api/request.go:184-200`、`control-plane/internal/worker/reconciler.go:217-236`、
  `control-plane/internal/store/emergency.go:187-194`。

**租户回滚通知（R6-5、R7-5）**。两种状态位置都给 Revert 时该 binding 的全部非终态请求、以及
snapshot 捕获后已结算的请求写入工作区通知，后者按上述时钟偏差窗口判定。快照内状态再给受影响
的请求写入具体丢失通知。补偿和通知按本次 Revert、请求及适用的原 wait/receipt 身份去重。Request JSON 增量
增加可选的 `rollbackNotices[]`，每项只含适用的 `receiptId`、`waitId`、`createdSubmissionId` 和
`reason`，省略无关的 ID，审计也不保存 payload。`external` 只写 `workspace_rollback`，展示为
“工作区已回滚”。通知更新时持久化并推进 `updatedAt`。字段只出现在现有 `request` SSE 帧和
`GET /v1/requests/:id` 详情，SSE 沿用两种事件类型。流按既有规则在终态关闭，后来追加的通知可读 GET
详情。list items 和 callback payload 均省略该字段；追加通知不重发 `request.completed` 等 callback。
P3c2 补充租户契约的 Request JSON 和 SSE 小节。见 `docs/api-contract.md:110-135`、`:1081-1087`、`:1490-1510`。

**紧急终止与 egress（R5-2）**。P3c1 的 egress active 路径在 `prepare-sleep` 前事务内取得 aggregate
lease、递增 epoch、进入 `config_switching`，以新增的 `switch_kind='egress'` 区分配置切换。
现有 idle claim 只针对 active，常规派发由 aggregate fence 按状态判定。egress 走同一 fence 和在途
claim 排空，持 lease 到 resume/probe 和条件写回结束。见 `control-plane/queries/aggregate_bindings.sql:219-238`
和 `control-plane/internal/worker/aggregate_fence.go:41-76`。
已 suspended 的 egress 路径在同一 fence 下仅更新 egress，确认后回到 suspended。
既有 active 路径见 `control-plane/internal/provision/maintainer.go:546-623`。
Q16 允许符合现有触发条件的紧急终止抢占任意普通 aggregate lease。候选扫描和 claim 使用同一集合
`active`、`suspended`、`suspending`、`provisioning`、`deleting`、`config_switching`，都须有有效 pinned
binding/Actor UID。有效的普通 lease 不影响入选或 claim。没有绑定 UID 的首次 provisioning 由现有
紧急准入 fence 约束，不能按名称删除。
`failed`、`retired` 已无生命周期 lease；`emergency_failed` 走既有管理端恢复。`emergency_stopping`
由原紧急 owner 处理，lease 过期时才接管，避免重复发 DeleteActor。见
`control-plane/internal/store/emergency.go:215-224`、`:237-286`、
`control-plane/queries/aggregate_bindings.sql:85-108`、`:137-175`、
`control-plane/migrations/035_emergency_stop_recovery.sql:8-15`。

抢占时同一事务替换 owner、递增 `config_fence_epoch` 并进入 `emergency_stopping`。resume、recover、
egress、切换及其他被抢占的生命周期路径，每次 RPC 前用 `lease_owner`、未过期 lease、binding 和
epoch 做条件写重新验证；条件不匹配即停，后续写回也加同一组条件。

**shared Actor** 当前没有 suspend/resume/fence/lease 状态机，由运维按名称注册。P4a 需要显式 opt-in
（profile 或注册 flag），否则跳过物化并保持 `echo`。opt-in 后复用同一 assignment lease/fence，流程为
`prepare-sleep → 同步 SuspendActor → 确认 durable snapshot COMPLETED → UpdateActor → ResumeActor → probe`，
沿用相同的版本门控、drain 与恢复规则。v2 §4.7 的 `prepare-sleep` 在所有 run 都是
`interrupted` 时返回成功（`docs/runtime-protocol-v2.md:422-432`），所以只有 `running` 工作阻塞切换。
shared 的 fence 必须覆盖整个 binding，不能只检查 digest。

Admin 注册的 `configSwitchOptIn: true` 与 shared binding 在同一事务创建 assignment；
无 assignment 即未 opt-in。`switch_phase` 非空时整个 shared binding 被 fence，lease 过期后
fence 仍保留，直至新 owner 收敛并清除。常规 assignment lease 的更新不触发 fence。
派发领取 shared claim 时在同一事务中以 `FOR SHARE` 读取 assignment，和切换的 `FOR UPDATE`
互斥。fence 先取得时延后普通派发且不扣 attempts；claim 先取得时切换等待该 claim 收敛。
shared claim 的 `fence_epoch` 固定为 `-1`，未 opt-in 的 Dispatcher 继续走 echo 路径。

**派生模板追踪 base 漂移**。模板名由 `base template name+uid+version` 与 `bundleDigest` 的 hash 派生，
满足 DNS label 长度。assignment 保存 base name/uid/version 与派生模板名。Reconciler 定期
`GetActorTemplate(base)`，base 变化时把 assignment 标为 `stale`，重新派生并在 fence 下切换，避免
派生模板悄悄钉死旧 runtime image。

**持久性**。控制面 DB 持久化请求 pinned digest、bundle content key、assignment `mounted_digests`、
目标 digest、composite `bundleDigest`、switch phase、派生模板/base 版本、lease 与 fence epoch。
runtime 持久化 submission 的 `config` 引用。两者都不依赖进程内存或 snapshot 保留。registry 中的
不可变 revision layer 与 composite manifest 保留到无引用。控制面重启后由 reconciler 从 DB 收敛，
Actor 冷启动时按 `bundleDigest` 重新拉取同一 image，不能依赖旧 snapshot 或节点缓存。

### 3.5 (5) 物化/digest 失败、状态机与 reconciler 收敛

| 候选 | 取舍 | 结论 |
| --- | --- | --- |
| 复用 `agent_config_revisions.status` 或 `materialized_at` | 表少，但混淆审批生命周期和部署状态 | 不采用 |
| 新增内容寻址 bundle 与 Actor assignment 记录 | 可独立重试、按 binding 收敛、保留 revision API 语义 | **推荐** |

| 记录 | 状态 | 责任 |
| --- | --- | --- |
| `config_bundles` | `pending` → `building` → `ready`。可重试失败回 `pending`，永久失败 `failed`，镜像/格式丢失 `stale` | 以 `(tenant_id, configDigest, sorted skill digests, schemaVersion)` 为内容 key，保存 revision layer digest、composite manifest digest、大小、租约、重试时间、脱敏错误 |
| `actor_config_assignments` | `pending` → `applying` → `ready`。暂时失败 `retry_wait`，容量/平台/409/UID/harness/base 漂移 `blocked`/`stale`，binding 替换 `retired` | 按 `(binding_id, actor_uid)` 保存 `mounted_digests`、目标 digest、composite digest、switch phase、fence epoch、派生模板、base uid/version、lease |
| `aggregate_bindings` | 增加 `config_switching` 状态 | dedicated switch、egress 与 recover 共用的 fence 状态，`switch_kind` 区分用途，和 idle `suspending` 分离 |
| `agent_requests` | 保持现有状态机 | 增加 pinned `revisionId`/`configDigest` 与 in-flight dispatch claim 关联，供派发、fence 与 GC 使用 |

**`config_switching` 消费方（N1，采用方案 a）**。admission 可复用 binding 并入队，lease 到期后按
已持久化的类型和 phase 恢复。单独的状态让现有 idle suspend 继续按自己的候选条件、
admission 等待和到期恢复语义运行。以下路径以 `origin/main` 为准。

| 消费方 | `config_switching` 行为 |
| --- | --- |
| Dispatcher，`control-plane/internal/worker/aggregate_fence.go:69-75`、`control-plane/internal/worker/dispatcher.go:163-182`、`:394-424` | 走 `DeferDispatch`，保持 queued，不增加 `dispatch_attempts`，不走 `recordError`。 |
| Admission 与普通 resume，`control-plane/internal/provision/provision.go:474-503`、`:549-592`、`:782-795`、`control-plane/internal/store/aggregate.go:218-231` | `ClaimAggregateBinding` 与 `waitForClaim` 返回现有 `active_binding_id` 的 reuse，admission 立即入队，切换本身不导致 503。`ResumeAggregate` 及 `RecoverAggregate` 遇到 fence 返回可延后结果，不发 wake，见 `provision.go:834-839`。紧急停止的准入检查继续生效。 |
| 分组 reconciler，`control-plane/internal/worker/reconciler.go:171-199` | 跳过 interrupted run；有其他 run 的分组也延后会唤醒 Actor 的 `Ready`，直到 fence 释放。drain 只依赖 `prepare-sleep` 报告的运行状态。 |
| Tool history（R5-4），`control-plane/internal/api/tools.go` | drain 入口开放时以同 epoch claim 执行不唤醒的 live 读取，发送前复查 phase。入口关闭并排空后先暂存，再经同一 epoch 的 `prepare-sleep` 200 发布本轮 suspend snapshot。快照缺失、无效或 cursor 跨源时沿用现有响应；终态仍读取 final snapshot。 |
| Harvest（R4-5），`control-plane/internal/store/harvest.go:56-83`、`:100-126`、`control-plane/internal/worker/artifact_import.go:127-139` | 锁定 aggregate 后发现 `config_switching` 时返回可重试错误，保持 admitted 和现有 harvest 状态。fence 释放后重试结算或导入，保留 artifact 获取机会。 |
| `/input` 与 cancel，`control-plane/internal/worker/waits.go`、`control-plane/internal/api/cancel.go` | input 延后。cancel 仅在 §3.4 drain 入口开放时按同 epoch claim 投递，复用 `ReadyWithoutWake`。入口关闭后保留待投递 cancel 供重试，同步 cancel 沿用现有 503；终态短路保持原语义。 |
| 生命周期与管理面，`control-plane/queries/aggregate_bindings.sql:97-108`、`:219-238`、`:260-285`、`docs/api-contract.md:1244-1248`、`:1273-1298` | idle suspend、退役、重置、管理端 resume、identity/egress 调和均不得接管切换。管理端状态枚举及 resume 的既有 `409 aggregate is not suspended` 适用集合增量列出 `config_switching`。紧急终止按 §3.4 抢占。 |
| DB schema，`control-plane/migrations/034_emergency_stop_claim.sql:1-7`、`control-plane/migrations/035_emergency_stop_recovery.sql:8-15` | 新 migration 扩展由 034 引入、035 更新的 state CHECK，并给该状态增加 `switch_kind`。保留全部现有状态（含 `emergency_failed`）及紧急终止约束。历史 migration 不改。 |

收敛规则如下。

- Reconciler 复用现有生命周期循环（`control-plane/internal/worker/reconciler.go:83-131`），为 active
  revision 确保 revision layer ready，为每个 verify binding 确保 `mounted_digests` 覆盖目标和非终态
  请求 digest，并检查 base template 漂移。写操作使用租约和指数退避，单个失败不阻塞其他 Agent。
- `actor.Client.Submit` 目前把所有非 202 压成 `"actor admission returned %d"`
  （`control-plane/internal/actor/client.go:237-247`）。实现时必须保留 typed
  `409 {"error":"config mismatch"}`。收到 409 时把 assignment 标为 `stale`，重新核对 bundle 与挂载。
  内容一致则重挂载，不一致则重建，不得归档 revision 或降级为 `echo`。
- 配置镜像缺失/损坏时，`verify` runtime 按 v2 冻结错误返回 409 并记录原因。控制面限制重试次数，
  不把 `/readyz` 作为配置完整性探针。
- **cap 达限语义（Q9）**。单个 binding 容量不足时，Agent 级 activation 仍可成功。必须将该
  binding 标为 `blocked`/`capacity`，保留旧 mounted 集合并延期切换。新 digest 请求保持
  `queued`，按 Q12 有界等待。到期且确认未受理时以 `config_revision_unavailable` 结算。
  §6 会话链长期 pin 旧 digest 并触顶时沿用同一策略。必须保留所有未确认终态的引用，旧工作
  正常终态或经现有 cancel 流程结算后再重试切换。首版不开放运营覆盖。Revision 个数只计
  `revisions/`。
- **deadline 与 retention（Q10）**。`budget_deadline_at` 不能直接触发 digest 回收。请求或 runtime 创建的
  submission 仍为非终态时，其 digest 必须保留。当前自动到期取消只覆盖
  `origin='subagent'`（`control-plane/queries/subagents.sql:103-126`），其他请求需要显式 cancel 或
  正常终态。其他 origin 增加到期取消不在 #176 范围，单独追踪。
- **lazy shrink 与 GC（R4-7）**。复用 §3.3 的保留集合，包含 `createdSubmissionId` 对应的非终态
  submission。未确认终态时保留引用，包括仍待核对的 input receipt。Reconciler 只在一次已经必要的
  switch 或 idle suspend 时收缩 mounted 集合。GC 还要验证无 composite manifest 或派生模板引用。
  绝不为 GC 单独触发 suspend/update/resume。
  删除 digest 会改变 `bundleDigest` 并使 snapshot 失效，这正是不能独立触发 GC 的原因。
- 暂时性 registry/网络/容量失败保持请求 `queued`，按 Q12 计算最大等待年龄。永久 bundle `failed`
  时尽早把受影响的 queued 请求置为 `failed`，使用同一原因。**Q12 的租户映射（R6-7、R7-1）**沿用
  `failure.kind=actor_failed`，机器可读的 `failure.reason` 为 `config_revision_unavailable`，
  `lastError` 仍为可读的 `config revision unavailable`。P4c 在 `api-contract.md` §3 保留 #186
  的 `budget_unsupported` 提案行，新增独立的 Q12 `config_revision_unavailable` 行。仅在
  “其他 failed 行”的 reason 列写明“有 `result.reason` 时透传，否则缺省”。
  见 `docs/api-contract.md:196-208`、
  `control-plane/internal/api/request.go:184-200`。dedicated 首次 provision 失败仍沿用现有 503、不创建
  `agent_request` 的语义（`docs/dedicated-actors.md:188-192`）。
- 删除 ActorTemplate 会连带删除 golden actor/tag
  （`control-plane/internal/ateapi/ateapipb/ateapi.proto:303-307`），因此绝不删除 operator base
  template，只删除不再被引用的派生模板。

### 3.6 (6) 第三方忽略新字段、降级与 `echo` → `verify`

| Runtime 声明 | 控制面行为 | Runtime 行为 |
| --- | --- | --- |
| `configRevision` 缺失或 `false` | 不物化、不派生模板、不因配置切换 fence、不 pin、不发送 `config` | 忽略未知字段，不记录 `config` |
| `"echo"` | 新请求不 pin。历史 pin 可继续发送用于审计/回显。不构建 bundle、不派生模板、不因配置切换 fence | 持久化并回显，不读 mount，不比较 digest，不返回 409 |
| `"verify"` | 无 active revision 时不 pin、不发 `config`、不因配置切换 fence、不构建空 bundle。有 active 时先确保目标 digest 已挂载再派发 | dedup 后、insert 前校验 digest。不一致返回 409 |

- **capability gate（R5-3）**。上表针对配置物化及配置切换 fence，只有实测 `verify` 且通过 §3.4 的
  Substrate 版本门控时启用。无 active revision 时不 pin、不发送 `config`、不构建空 bundle。
  dedicated egress 与 recover 的生命周期 fence 适用于所有 dedicated binding，独立于
  `configRevision`，包括缺失、`false` 与 `echo`。
- **新请求 pin**。仅当目标 binding 的实测 gate 为 `verify` 时写入 `request_config_pins`。
  保留历史 pin，派发仍按 runtime 能力过滤这些引用，无需清理 migration。
  [准入 pin 决定](https://github.com/ai-hermes/vela/issues/176#issuecomment-8281066394)
- `VELA_CONFIG_DIR`（默认 `/run/vela/config`）、manifest schema、多 revision 目录、digest
  格式与路径映射、校验失败返回 409 及 `/readyz` 行为见
  [custom runtime 契约](custom-runtimes.md#actor-side-configuration-revisions)。
- `VELA_CONFIG_DIR` 让黑盒 TCK 能注入匹配和不匹配的配置夹具，不需要在镜像里硬编码挂载路径。
- **P9 可先于 P10**。旧 runtime 忽略未知顶层字段（`runtime/src/server.ts:397-414`、
  `sdk/python/vela_runtime_sdk/protocol.py:609`）。因此 #184 可先合入 P9（控制面发送身份），再由
  P10 adapter 持久化使用。旧 runtime 继续走 env/none，不声称支持 `submissionIdentity`。
- 第三方 runtime 对 `tenantId`/`agentId` 和配置目录保持 additive 兼容。未实现 `verify` 或
  `submissionIdentity` 时不得声明对应能力。
- 三个内置 adapter 默认声明 `echo`。将各自的 `VELA_*_CONFIG_REVISION` 设为 `verify` 时，
  `/capabilities` 声明 `verify`，与实际准入模式一致。生产部署启用和 v2 §8 矩阵更新须等 P8 实验室
  验证与 TCK 通过。重复 `requestId` 命中时直接返回原 submission，不读 mount 比较。
  [能力声明决定](https://github.com/ai-hermes/vela/issues/176#issuecomment-8281066394)
- **Pi 顺序**。`runtime/src/runtime.ts:938-948` 把 dedup lookup 和 `conversation.admit` 放在同一 commit
  内。P5 必须先新增或扩展独立的 dedup lookup，命中即返回。未命中才校验 digest，最后执行 insert。
  不能简单把 verify 放在现有 `conversation.admit` 之前，否则重复 `requestId` 会先被校验或改变幂等
  语义。OpenAI Agents 和 Python adapter 也遵循 dedup → verify → insert。

### 3.7 (7) #185、#186、#188 在该通道中的适用性

| Issue | 字段 | 通道与频率 | 推荐 |
| --- | --- | --- | --- |
| #185 工具策略 | `toolConfig` ≤16 KiB、`approvalConfig` ≤8 KiB | 随 revision 进入 bundle，低频 | admission 时冻结。`VELA_APPROVAL_TOOLS` 只做并集收紧。实测后声明 `toolPolicy` |
| #186 单次 run 预算 | [`config.runBudget`](run-budget.md#21-revision-与单次覆盖d1d2) | 基线随 revision 进入 bundle。每请求可下调上限 | 控制面按覆盖值计算派发额度。[D5 平台/共享版本化价格层](run-budget.md#323-物化通道) |
| #188 模型路由 | `modelParams` 中的模型别名 | 别名随 revision。租户路由表高频 | 别名放 bundle，由 AgentGateway/控制面解析为具体 provider/model。具体路由不随 submission 下发 |

- #185 的字段已在 revision schema 中（`docs/agent-config-revisions.md:70-91`、
  `control-plane/internal/domain/config.go:22-36`），随 `config.digest` 固定，回滚 revision 即回滚策略。
- #186 将预算基线放在 revision `config` 顶层的 `config.runBudget`。单次请求的覆盖值只下调上限，
  控制面据此计算派发额度，沿用已物化的 revision。子 Agent 用量计入父 run。
  [预算基线与单次覆盖 §2.1](run-budget.md#21-revision-与单次覆盖d1d2)
- D5 单价表只走方案 B，作为独立价格层挂载到 #176 bundle 的 `pricing/`，并计入 composite 容量。
  #176 挂载与换卷上线前，预算派发沿用 `budget_unsupported`。已 opt-in 的 shared binding 常驻
  最近 3 个已发布的价格版本。后代请求固定了更旧的版本时，才为该请求单独换卷，并记录仅因价格换卷
  的指标。物化从请求创建起最多等待 10 分钟，超时且确认未受理时结算为
  `failed` / `actor_failed` / `budget_unsupported`。实现与验收归 D5 卡 9–12。
  [D5 维护者决定](https://github.com/ai-hermes/vela/issues/186#issuecomment-8242741313)
- Q14 已批准别名方向。runtime 只从 bundle 读取别名，AgentGateway 或控制面解析具体 provider/model。
  路由表更新独立于 revision 物化。白名单执行位置等五项子决策见[模型路由提案](model-routing.md)。

### 3.8 (8) ≤500 行 PR 拆分与对应 TCK

先独立交付 #184，再交付 #176。P0a 合入后才做 P9/P10。P0b 是 P1–P8 的规格前置，Q2 是
P1–P3 的平台前置。Q2 的路线已决定，可基于 `v1.2.0-imgvol.1` fork 镜像开工；P3 交付时
默认关闭不支持版本的卷引用替换，P4 复用同一门控。

| 顺序 | PR | 内容 | 重点验证 |
| --- | --- | --- | --- |
| 1 | P0a（#184 spec） | v2 additive 说明、`custom-runtimes`、recovery X1、部署文档。`tenantId`/`agentId`、`submissionIdentity`、旧记录行为 | 规格评审，不改冻结语义 |
| 2 | P9（#184 control plane） | 从 pinned binding 派生身份并发送，断言与请求一致。旧 runtime 忽略未知字段 | shared/dedicated、重复请求、`/input` 不覆盖 |
| 3 | P10a/b/c（#184 runtime） | Pi、OpenAI Agents、Python SDK/LangGraph 分别持久化身份并用于工具键，按 adapter 拆 ≤500 行 | 重启/重放稳定、旧记录 env/none、两 dedicated Agent 共用模板 |
| 4 | P10d（#184 收尾） | `submissionIdentity` 能力翻转、TCK、文档与部署说明 | 能力实测、兼容降级 |
| 5 | P0b（#176 spec，规格已交付） | [v2 §7.3 增补](runtime-protocol-v2.md#731-actor-配置挂载176)、custom-runtime 与部署契约。覆盖 `VELA_CONFIG_DIR`、manifest、多 revision、digest/H2、§6 继承、`runtimeStateLocation` 与两类 Revert。为 #209 平台价格层预留 `pricing/`。Q8/Q9 已决定。 | 保留 §4.2/§6 的收据语义、§4.7 的正常 wake 及 §7.3 生效边界、去重和 409 |
| 6 | P1（前置接线） | 已实测 verify 的 binding 才为新请求 pin revision/digest。Dispatcher/Actor client 按能力发送 `config` | 新/旧请求边界、重复 `requestId` |
| 7 | P2a | revision OCI layer builder、tenant-qualified content key/layer envelope、manifest、体积与 cap 校验 | 字节/digest、路径校验、租户隔离、无凭据 |
| 8 | P2b | registry push、租户 path、同步 activation 超时/失败、不可变 layer 保存 | 4xx/503、原 active 保留、重试 |
| 9 | P3a | ate-api 模板/`UpdateActor` 封装、同步 suspend/快照核验及带 guard 的 `RevertActor` wrapper、派生模板命名、首次挂载、base 漂移检测和版本门控 | fork 只改 image reference、UID 不变、v1.1.0 关闭卷替换、不兼容 base 漂移 stale |
| 10 | P3b1 | dedicated 多 revision assignment schema/store、desired/mounted 集合计算、跟踪 `createdSubmissionId` 的继承引用 | 非终态请求和 runtime 创建的 submission 均保留、cap/deadline 判定 |
| 11 | P3b2 | dedicated reconciler 接入、base 漂移收敛、lazy shrink 规划 | 单 binding 收敛、无 GC 单独冷启动 |
| 12a | P3c1 | dispatch fence/claim 及结果未知重放、aggregate lease、`config_switching` / `switch_kind` migration 和消费方、紧急终止抢占、egress fence。更新 `api-contract.md` 的 drain tool history（`docs/api-contract.md:463-505`）、状态枚举与 `emergency_stopping` 可抢占 `config_switching`（`:1244-1248`），以及管理端 resume 409 集合（`:1283-1289`）。 | 派发延后不扣 attempts、admission 复用、cancel/分组 Ready、live 到 snapshot、抢占及 harvest 重试 |
| 12b | P3c2 | Dedicated switch、fallback 后退避重试、同步 suspend、递增 drain、有 guard 回滚与 §3.4 补偿。迁移和写入清单包含回滚纪元、非 void wait 唯一性、新 `admitted_at`、同步 cancel 复用 `cancel_accepted_at`。持久化控制面生成的回滚原因并更新 presenter。更新 `api-contract.md` 的 Request JSON、SSE 与 §3 失败原因；子 submission 明细供审计和管理端查询。 | 全部旧引用先 GET、旧纪元丢失 ID 不代理、原收据稳定、重开 targeted wait、终态后 GET 可读通知 |
| 13 | P4a | shared opt-in、assignment lease/fence 接入，复用 P3c1 fence/claim 原语 | 未 opt-in 不 fence、竞态、旧 digest 不越过 fence |
| 14 | P4b | shared switch flow `prepare-sleep`/同步 suspend/update/resume/probe 与失败恢复 | 只有 running 阻塞、interrupted 保留旧 digest、失败可重试 |
| 15 | P4c | Dispatcher typed 409、重试/退避、lazy GC、cap/deadline 队列处理。`api-contract.md` §3 保留 `budget_unsupported`，新增 Q12 的 `config_revision_unavailable` 和可读 `lastError`，其他 `actor_failed` 有 `result.reason` 时透传（`docs/api-contract.md:196-208`、`:1570-1577`）。 | 409 保留、无 GC 单独冷启动、预算与配置等待失败可区分 |
| 16 | P5/P6/P7 | Pi、OpenAI Agents、Python SDK/LangGraph 读取与校验，支持相应 §6 创建的 submission 继承。Pi 先独立 dedup lookup，再 verify，再 insert | 精确字节、409、重启恢复、echo 和 §6 重放 |
| 17 | P8 | 三个内置 adapter 升 `verify`、能力矩阵与 TCK | 全量 TCK、诚实声明 |

表中斜杠分隔的编号表示独立 PR。每个实现 PR 控制在 ≤500 changed lines。P3c1/P3c2 共同满足
active dedicated switch 的集成验收。超过行数时继续拆分，并保留对应的集成验收。

#### 规格条款 → 实现卡

P0b 按 [§5 决策表](#5-决策表)引用 Q1（H2）、Q2（平台门槛）、Q12（配置等待）、Q15（交付顺序）
和 Q16（紧急抢占）。下表列出各条款的实现及验收归属。

| 规格条款 | 实现卡 | 验收 |
| --- | --- | --- |
| §7.3.2 准入时固定 `config`，重发沿用原引用。缺能力或无 active 时省略引用 | P1 | 激活前后首次 pin、重复请求、无配置、echo 接线 |
| §7.3.1 revision 层、JCS 原始字节、manifest、skill 路径、租户隔离及 Q9 容量上限 | P2a | 复算两个向量，校验 skill 路径、layer 隔离和体积界限，检查无凭据 |
| §7.3.1 不可变 layer、registry 与 activation | P2b | 推送失败保留原 active，可重试 |
| §7.3.1 只读根目录与首次挂载，Q2 换卷门控、同步快照及 guarded Revert 封装 | P3a | 运行时 mount/env 一致，同 UID 换卷，门控策略与 guard |
| §7.3.3 非终态子引用与待核对 receipt 保留，计算多 revision 集合 | P3b1 | 父已终态仍保留子引用，未确认终态也保留 |
| 派生 template 漂移收敛与 lazy shrink | P3b2、P4c | 收缩不单独触发冷启动 |
| Q16、binding 级 fence 与投递 claim，结果未知按原 pin 与原 key 收敛 | P3c1、P4a | fence 延后不扣 attempts、同 key 单次受理、紧急抢占后旧 epoch 停止写入 |
| §7.3.2 dedicated 切换、旧挂载的正常 wake、`runtimeStateLocation` 与两类 Revert 补偿 | P3c2 | 同 UID、旧 run 保留原配置，外部状态仅通知，快照状态 GET 核对后补偿，原收据稳定 |
| §3.4 租户回滚通知 `rollbackNotices[]` | P3c2 补充 `docs/api-contract.md` 的 Request JSON 和 SSE | 请求详情和 `request` SSE 帧可选返回通知，终态后追加的通知可从详情读取 |
| Shared opt-in 的挂载前置、binding 级 fence、切换和失败恢复 | P4a、P4b | 未 opt-in 沿用 echo，允许 interrupted，恢复时保留旧层 |
| §7.3.2 typed `409`，Q9 达限策略、Q12 超时及对租户的失败映射 | P4c | 保留旧集合，配置等待与预算失败可区分，收敛结果未知的投递 |
| §7.3.2/§7.3.3 adapter 去重、digest 路径、精确字节、Q8 格式校验、恢复与子继承 | P5（Pi）、P6（OpenAI Agents）、P7（Python/LangGraph） | 查重先于读盘，`echo`/`verify`、`400`/`409`、重启、唤醒、§6 首次受理及重放 |
| §7.3.2 `verify` 能力实测后声明、能力矩阵及自定义 runtime 的 TCK 夹具 | P8 | 匹配与不匹配、dedup、恢复、readiness 及兼容退化 |
| §7.3.1 `pricing/` 预留 | D5 卡 9–12，复用 P2a、P3a、P3c1/P3c2、P4a/P4b 的 bundle 与切换契约 | 独立价格层、旧版本挂载、精确引用派发 |

验收用例如下。

- 新 `verify` admission 的 digest 一致时返回 202 并回显 `config`。格式错误时在读盘前返回
  `400 {"error":"invalid config"}`。格式合法但哈希不一致、目录或文件缺失、损坏或不可读时，
  返回 `409 {"error":"config mismatch"}`，`/readyz` 保持健康。同一 canonical 字节的不同
  revision 不报错。`echo` 接受并回显任意非空 digest 字符串。
- 重复 `requestId` 在配置切换后返回原 submission，不比较、不覆盖、不返回 409。Pi 的
  dedup → verify → insert 顺序可测，重复命中时不得先读 mount。
- **interrupted → activate 新 revision → suspend/wake**。旧 run 恢复旧 digest，新 run 使用新 digest。
  进程重启和 snapshot 失效后的冷启动也保持相同结果。
- **active dedicated switch 集成验收**。active Actor → activate 新 revision → 新请求完成。覆盖
  admission 复用、fence 延后不扣 attempts、递增 drain 与 Q12 截止、已受理的 Pi 会话队列及 followUp。
  验证 `prepare-sleep` 成功前 cancel 和不唤醒的 tool history 可用，之后用有效快照。等待在途
  resume/recover/Submit，结果不明时验证同 key Submit 只受理一次。
- **切换与恢复集成验收**。验证闲置 suspended Actor 延迟到 wake 才切换，`PENDING` 与上传失败时
  旧 digest 可独立唤醒、queued 时退避再做 active switch、Q12 区分 reason 与 lastError。
  `COMPLETED` 后更新时保留 UID 与 `/data`。覆盖 v1.1.0 的 guarded Revert、历史受理时间缺失、
  全部旧引用完成 GET 前无 POST、外部状态只通知工作区回滚、快照内状态保留原收据及 targeted wait
  三种 GET 结果。验证复用 ID 时丢失通知保留原 receipt，终态后 GET 可见通知。补偿重试时校验
  cancel 的幂等结果，并确认结算与 callback 记录不重复。
  覆盖紧急终止抢占合格生命周期状态、旧 epoch 停步及 harvest 重试。
- shared opt-in switch、只有 running 阻塞、interrupted 保留旧 digest、失败恢复。cap 达限 defer、
  非终态 deadline 不删 digest、lazy shrink 不触发单独冷启动。验证由 `/input` 创建的 submission
  继承目标 config、幂等重放返回同一 ID、目标先终态时子 digest 仍受保留。
- 租户隔离。两个租户相同字节产生不同 layer/diffID、registry path、模板与缓存元数据。bundle 不含
  凭据、`credentialEnv` 值或 egress rules。
- #184 新 submission 身份跨重启/重放稳定。`/input` 不覆盖。旧记录恢复走 env/none。两个 dedicated
  Agent 共用 base template 时生成不同工具键。P9 先于 P10 时旧 runtime 正常降级。
- 现有 `tck/test/fields.test.mjs:111-217` 的 verify 分支使用假 digest，需改成由夹具提供真实
  `config.json` 与 `sha256:<64hex>`。黑盒 TCK 无法检查 Substrate ActorTemplate、lease 或冷启动，需
  控制面集成测试和实验室用例补充。

## 4. 限制与未决事项

- **H2 已批准**。多 revision `verify` 校验请求引用的已挂载 digest。控制面将新准入 pin 到当时
  active 的 revision，旧 queued 请求保留原 pin。runtime 无法发现控制面错误 pin 到已挂载的旧 digest。
  P0b 记录该责任边界及已批准的解释。
- **Substrate 版本与模板限制**。v1.1.0 无法原地切换，Q2 已选定上游路线。fork 只支持替换既有卷的
  引用，首次挂载和 base 漂移的限制见 §3.4。上游合入前用已实测 fork 镜像进行实现与验证。
- **Additive 规格**。#184 由 P0a 交付。#176 由 P0b 交付，见
  [v2 §7.3 增补](runtime-protocol-v2.md#731-actor-配置挂载176)、
  [custom runtime 契约](custom-runtimes.md#actor-side-configuration-revisions)及部署契约。
- **#188 已批准别名方向（Q14）**。具体 provider/model 随 submission 下发与 v2 §7.3 冲突。
  bundle 只保存模型别名，由 AgentGateway 或控制面解析。剩余决策见[模型路由提案](model-routing.md)。
- **shared Actor 切换与派生模板已决定（Q3、Q4）**。当前 shared Actor 无切换状态机或 lease。
  opt-in 后复用 assignment lease，fence 覆盖整个 binding，并遵循 §3.4 的版本门控与恢复规则。
  未 opt-in 时保持 `echo`。
- **内部 registry 方案已决定（Q5、Q11）**。物化依赖平台内部 registry 支持控制面构建并推送 layer、
  worker 可达并拉取，以及按租户划分的仓库路径。节点缓存按 diffID 共享 layer，租户限定 envelope
  使各租户的 diffID 不同。skill 须允许再分发。
- **TCK 边界**。黑盒 TCK 只验证 runtime wire 行为，不能验证 Substrate 模板、lease、竞态 fence 或
  冷启动。这些由控制面集成测试与实验室测试覆盖。
- **本次未运行模块测试**。本 PR 仅改 Markdown，不触碰 Go、TypeScript 或 Python 代码。

## 5. 决策表

| 编号 | 议题 | 状态 | 决定或建议 |
| --- | --- | --- | --- |
| Q1 | 多 revision `verify` | 已决定 | 维护者批准将已挂载 revision 的精确字节哈希校验作为冻结 v2 §7.3 的解释。控制面负责按准入时的 active revision pin。见[维护者决定](https://github.com/ai-hermes/vela/pull/195#issuecomment-8225842766)。 |
| Q2 | Substrate 平台路线 | 已决定 | 走上游 image volume 引用替换路线。P1–P3 可基于 fork `v1.2.0-imgvol.1` 开工。版本门控、同步 snapshot 与所有 resume 的回滚恢复见 §3.4。见[维护者决定](https://github.com/ai-hermes/vela/pull/195#issuecomment-8225842766)。 |
| Q3 | shared Actor 切换 | 已决定 | 仅对 opt-in shared Actor 使用多 revision bundle，沿用 §3.4 的同步 suspend、版本门控、drain 与恢复规则。未 opt-in 时保持 `echo`。见[维护者决定](https://github.com/ai-hermes/vela/issues/176#issuecomment-8247051083)。 |
| Q4 | 派生模板 | 已决定 | 在 profile/注册 opt-in 下，控制面可克隆运维模板并创建派生模板。模板名由 base name/uid/version 和 `bundleDigest` 派生，reconciler 检测 base 漂移。未 opt-in 时保持 `echo`。见[维护者决定](https://github.com/ai-hermes/vela/issues/176#issuecomment-8247051083)。 |
| Q5 | 内部 registry | 已决定 | 采用平台拥有的 in-cluster registry，repository path 按租户隔离。控制面持有推送凭据，Substrate worker 持有拉取凭据。不允许再分发的 skill 在激活时失败。见[维护者决定](https://github.com/ai-hermes/vela/issues/176#issuecomment-8247051083)。 |
| Q6 | #184 身份规则 | 已决定 | 只从 pinned binding 派生。新 admission 仅提供一个字段时返回 400，不与 env 拼接。完整请求身份优先，与完整环境变量身份不同时告警一次。P10 后保留 env/none 兼容回退，弃用时点另议。 |
| Q7 | `submissionIdentity` 能力 | 已决定 | 控制面无法判断是否使用工具幂等键，因此所有缺能力的 dedicated Actor 都告警，每个 Actor client 实例最多一次。准入保持兼容并沿用 env/none。P10d 在身份持久化、重启恢复和 TCK 验证后才声明支持。 |
| Q8 | malformed digest 状态码 | 已决定 | `verify` 在配置文件访问前校验 `^sha256:[0-9a-f]{64}$`，格式错误返回 `400 {"error":"invalid config"}`。格式合法但目录缺失、不可读、文件损坏或哈希不一致返回 `409 {"error":"config mismatch"}`。`echo` 继续接受任意非空 digest 字符串。 |
| Q9 | cap 上限与达限语义 | 已决定 | 每 revision 解包 ≤65 MiB，每 binding ≤8 个 revision 且 composite 解包 ≤512 MiB，含已挂载的平台价格层。binding 达限时保留旧 mounted 集合并延期切换，Agent activation 仍可成功，新 digest 请求按 Q12 有界等待，到期且确认未受理时以 `config_revision_unavailable` 结算。§6 会话链长期 pin 旧 digest 并触顶时同样处理，保留未确认终态的引用。首版不开放运营覆盖。 |
| Q10 | deadline 与 retention | 已决定 | 所有非终态请求均保留其 digest。只有对应 origin 已实现到期取消且请求进入终态，才可依据 `budget_deadline_at` 释放其 digest 引用。其他 origin 增加到期取消不在 #176 范围，单独追踪。见[维护者决定](https://github.com/ai-hermes/vela/issues/176#issuecomment-8247051083)。 |
| Q11 | 同步 activation 与失败码 | 已决定 | 需要物化的 activation 同步构建并推送 revision layer，超时可配置，默认沿用现有 5 分钟预算。layer ready 后才置为 active。无效配置或许可失败返回 4xx，registry 网络故障或超时返回 `503 {"error":"config bundle materialization failed"}`。各 binding 的切换由 reconciler 异步收敛。见[维护者决定](https://github.com/ai-hermes/vela/issues/176#issuecomment-8247051083)。 |
| Q12 | 有界 queued 与错误原因 | 已决定 | 配置等待总上限为自请求创建起算的 10 分钟，计入 §3.4 的递增 drain 和退避。到期且确认未受理时按 §3.5 映射为 `failed` / `actor_failed`，reason 为 `config_revision_unavailable`，lastError 为 `config revision unavailable`。投递结果不明的请求先收敛 admission 结果。 |
| Q13 | echo 与无 active revision | 已决定 | `echo` 可回显历史 `config` 引用，新请求不 pin，不构建 bundle、不派生模板、不因配置切换 fence。无 active revision 时，所有 runtime 均沿用无配置引用行为，控制面不 pin、不发送 `config`、不因配置切换 fence、不构建空 bundle。见[物化决定](https://github.com/ai-hermes/vela/issues/176#issuecomment-8247051083)及[准入 pin 决定](https://github.com/ai-hermes/vela/issues/176#issuecomment-8281066394)。 |
| Q14 | #188 别名与剩余路由决策 | 部分决定 | bundle 的路由信息只包含模型别名，由 AgentGateway 或控制面解析为具体 provider/model，沿用 v2 §7.3。剩余五项子决策见[模型路由提案](model-routing.md)。见[维护者决定](https://github.com/ai-hermes/vela/issues/176#issuecomment-8247051083)。 |
| Q15 | 交付顺序与拆分 | 已决定 | 先交付 #184（P0a → P9 → P10），再交付 #176（P0b → P1–P8）。Q2 是 P1–P3 的平台前置。P0a/P0b 独立，每个实现 PR ≤500 行，P3c1/P3c2 保持同一 active dedicated switch 验收。 |
| Q16 | 紧急终止与 egress | 已决定 | 符合触发条件的紧急终止可抢占任意 aggregate lease，包括 config switch、egress 与 resume，并推进 epoch。P3c1 让 egress 使用带 fence 的 `config_switching`，以 `switch_kind` 区分。见 §3.4。 |
