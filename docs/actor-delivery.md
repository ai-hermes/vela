# Control-plane → Actor 配置与身份下发设计（#176 / #184）

状态：**设计草案（已按 PR #195 review 6546638363 与 6547741538 修订），待跨模型复审与人工拍板**。
本 PR 只改设计文档，不写代码，不修改 v1/v2 冻结条款，不扩展到 #177。

本文统一设计控制面 → Actor 的两条通道。

- **#184（优先独立交付）**。在 `POST /submissions` 上增量下发 `tenantId`、`agentId`，用于工具幂等键。
- **#176（在 #184 后交付）**。在 Actor 侧物化 `AgentConfigRevision`，并实现 `configRevision:"verify"`。

硬约束以 `docs/runtime-protocol-v2.md` §7.3 为准。配置规范化内容由控制面在 Actor 侧物化，不经协议传输。
runtime 能获知 digest 时必须校验，不一致返回 `409 {"error":"config mismatch"}`。重复 `requestId`
先去重，不比较也不覆盖配置。runtime 绝不调用控制面，能力只声明实测行为。

其中 **H2（多 revision `verify` 对 v2 §7.3 的解释）** 与 **Substrate v1.1.0 不能在 `UpdateActor`
中替换配置 image volume 的平台冲突** 均未获批准，见 §4 与 §5。在人工拍板前不得当作已批准方案实现。

## 0. 结论摘要

1. **按内容寻址的 revision 层 + 按 binding 组合**。每个 revision 是独立的只读 OCI layer，composite image 只引用目标 active digest 与全部非终态请求 digest 的 manifest。目录名为 `sha256-<64hex>`，wire 仍为 `sha256:<64hex>`，`contentKey` 包含 `tenant_id`。
2. **在途 run 固定 digest，先 pin 再派发**。admission 固定 `{revisionId,digest}`。当前 `actor.Client.Submit` 尚未发送 `config`，`agent_requests` 也未 pin，因此 P1 是独立前置 PR。
3. **切换必须全量 fence，且存在 Substrate 阻塞**。控制面新增 dedicated `config_switching` 状态、aggregate lease、all-dispatch fence 与 in-flight dispatch claim，queued 新 digest 不阻塞切换。Substrate v1.1.0 的 `UpdateActor` 拒绝改变 volumes，in-place 更新当前不可行，见 §3.4 与 §4。
4. **H2 是待批准的规范解释**。推荐多 revision `verify` 只校验“digest 指向已挂载 revision 且 `config.json` 精确字节哈希一致”。runtime 无法拒绝控制面错误 pin 到旧 digest 的新准入，旧 digest 新准入的安全责任落在控制面 pin。
5. **#184 只从 pinned binding 派生身份**。runtime 只在新 `POST /submissions` 接收并持久化。`/input`、`kind:"message"` 和重复请求均不覆盖。manifest 不承载身份，旧记录恢复走旧 env/none。
6. **先规格、先 #184**。P0a（#184 additive spec）→ P9/P10（#184）先合入，再 P0b（#176 spec，先解决 H2）→ P1 → P2–P8。每个实现 PR 控制在 ≤500 changed lines，超过则继续拆分。

## 1. 现状与硬约束

| 事实 | 依据 | 对设计的约束 |
| --- | --- | --- |
| v2 已冻结，只允许 additive。§7.3 只传 `{revisionId,digest}`，verify 不一致返回 409，重复 `requestId` 不比较。digest 格式为 `sha256:<64hex>` | `docs/runtime-protocol-v2.md:1-3`、`:114-123`、`:636-652`、`:887-889` | `tenantId`/`agentId` 和配置契约只能增量。verify 只比较 digest。多 revision 解释属 H2 待批准项 |
| runtime 不调用控制面，能力必须反映实测行为 | `docs/runtime-protocol-v2.md:68-73`、`:670-680`、`docs/custom-runtimes.md:25-34` | Actor 只读本地挂载。`verify`/`submissionIdentity` 只能在 TCK 通过后声明 |
| 当前 `actor.Client.Submit` 只发 `requestId/prompt/aggregateId`，`InsertRequest` 没有 revision/digest 参数 | `control-plane/internal/actor/client.go:221-222`、`control-plane/internal/store/store.go:253-260` | P1 必须先给请求 pin revision 并由 Dispatcher 发送 `config`，否则 echo 也未接线 |
| revision 权威内容是 JCS 字节，总量 ≤128 KiB。skills 在激活时拉取、校验，总解包 ≤64 MiB、下载 ≤128 MiB，并受 SSRF 限制 | `docs/agent-config-revisions.md:74-108`、`:146-241`、`control-plane/internal/domain/config.go:22-36`、`control-plane/internal/skills/materializer.go:34-40` | `config.json` 必须逐字节等于 `canonical_config`。每个 revision 与 binding 都需要数量与体积上限 |
| shared 每个 Agent 一个 Actor。dedicated 每个 `(tenant,agent,aggregate)` 一个 Actor。migration 011 允许新 binding 行但保持旧历史 | `docs/dedicated-actors.md:11-23`、`:137-168`、`control-plane/migrations/011_dedicated_phase3.sql:1-24` | 挂载状态按 `(binding_id, actor_uid)` 记录。shared 需要新增 opt-in 状态机 |
| `adapterTemplates` 按 adapter 选共享模板 | `control-plane/internal/actor/resolver.go:36-65`、`:253-269` | 同一 adapter 的 dedicated Agent 共用模板，静态 tenant/agent env 必然不可靠 |
| Substrate v1.1.0 无 ConfigMap、无 per-Actor env、无 `UpdateActorTemplate`。image volume 只读且 digest 固定，换 image 会使 snapshot 失效。`UpdateActor` 改指模板时实际实现拒绝任何 volume/mount 变化 | `control-plane/internal/ateapi/ateapipb/ateapi.proto:291-307`、`:1595-1599`、`:1794-1799`、`:1977-1987`、`:2471-2494`、[substrate@v1.1.0 actor.go:348-420](https://github.com/agent-substrate/substrate/blob/98439b14ecc47f0dbf8937dd3e67965fd1e6040b/cmd/ateapi/internal/controlapi/actor.go#L348-L420) | 配置只能通过模板级 OCI image volume 传递。in-place 换 image 当前被平台拒绝，P3c 阻塞，见 §3.4 与 §4 |
| 当前三个内置 adapter 都声明 `configRevision:"echo"`。Pi 的 dedup 在 `conversation.admit` 内。旧 runtime 忽略未知顶层字段。HTTP 路由只靠 runtime bearer token | `runtime/src/protocol.ts:101-117`、`runtime/src/runtime.ts:938-948`、`runtime/src/server.ts:147-150`、`:397-414`、`sdk/python/vela_runtime_sdk/protocol.py:609` | verify 必须在独立 dedup lookup 后、insert 前。P9 可先于 P10。身份字段的信任边界是控制面到 Actor |
| 当前工具幂等身份只来自 `VELA_TENANT_ID`/`VELA_AGENT_ID` | `runtime/src/tool-context.ts:26-55`、`sdk/python/vela_langgraph_adapter/tool_context.py:28-51`、`docs/runtime-recovery-semantics.md:137-164` | #184 要把身份随 submission 持久化，并保留旧记录 env/none 恢复语义 |
| `budget_deadline_at` 在创建请求时写入，但自动到期取消目前只覆盖 `origin='subagent'` | `control-plane/internal/store/store.go:253-260`、`control-plane/queries/subagents.sql:103-126` | 不能假设所有非终态请求会按 deadline 自动清理。digest 保留以请求状态为准 |

## 2. 统一通道与配置布局

```text
tenant API admission -> pin active revision (revisionId, digest) on agent_requests [P1]
  -> revision OCI layer + binding composite manifest
     contentKey = (tenant_id, configDigest, sorted skill digests, schemaVersion)
     composite = target active digest + all nonterminal request digests
  -> ActorTemplate image volume at ${VELA_CONFIG_DIR:-/run/vela/config}
  -> dispatcher POST /submissions with config:{revisionId,digest} and binding-derived identity
  -> runtime: requestId dedup -> verify digest only -> execute
```

挂载布局如下。`VELA_CONFIG_DIR` 是 P0b 定义的 additive 契约，默认 `/run/vela/config`。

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
  与该 revision 的 skills。binding 的 composite image 只组合目标 active digest 与所有非终态请求
  digest 的 layer manifest，不重新复制或打包配置。切换只更新 manifest，降低构建延迟。manifest 变化
  会改变 `bundleDigest` 并使 snapshot 失效，冷启动成本明确接受。
- **verify 规则（H2 待批准）**。runtime 只接受“digest 格式合法、`revisions/sha256-<64hex>` 已挂载、
  且该目录 `config.json` 的精确字节 SHA-256 等于 digest”的新 admission。它不比较 `revisionId`。
  目录缺失、不可读、文件损坏或哈希不一致时返回 `409 {"error":"config mismatch"}`，不把 `/readyz`
  置为失败，避免唤醒时 crash-loop。malformed digest 建议返回 400，见 Q8。
- **新 admission 的配置快照**。verify 通过后，adapter 从同一份已校验的 `config.json` 读取该 run 的
  配置，并把 `config` 引用随 submission 持久化。重启和重放使用首次 admission 的引用，不读取当前
  active。
- **echo**。只记录和回显。`verify` 必须先通过读取、比较、409、重复 `requestId`、重启和 TCK 全部
  实测，再在独立 PR 声明。

## 3. 逐项设计

### 3.1 (1) submission 增量字段与 Actor 物化身份

| 候选 | 取舍 | 结论 |
| --- | --- | --- |
| A. submission 增加可选 `tenantId`、`agentId` | 控制面天然知道身份，shared/dedicated 统一，随 submission 恢复。需要 additive 协议批准 | **推荐** |
| B. 身份写进 ActorTemplate env 或镜像 | dedicated 多 Agent 共用 adapter 模板时静态值必错，换 binding 要重建模板 | 不采用 |

字段与信任边界如下。

- `tenantId` 为非空白字符串，≤128 字节，沿用 `control-plane/internal/store/registry.go:37-40`。
  `agentId` 是 UUID。`domain.Request.AgentID` 的类型是 `uuid.UUID`
  （`control-plane/internal/domain/domain.go:17`），API 通过 `uuid.Parse` 校验输入
  （`control-plane/internal/api/api.go:408`、`:788-795`），控制面发送其规范小写字符串。两者必须成对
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
  每个 submission 持久化的身份，见 `docs/runtime-recovery-semantics.md:137-164` 与
  [#194](https://github.com/ai-hermes/vela/issues/194)。
- 请求身份与环境变量同时存在且不同时，推荐请求优先并告警一次。P10 后可弃用 env，见 Q6。
- 推荐新增实测 capability `features.submissionIdentity`。控制面可对使用工具幂等键的 dedicated
  Agent 要求该 capability，或先告警降级，见 Q7。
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
`:1879-1894`、`:2142-2175`、`:2242-2259` 与 `docs/agent-config-revisions.md:224-241`。
`ImageVolumeSource` 只读挂载且更换 image 会使 snapshot 失效，因此设计接受配置集合变化时冷启动。
每个 revision 一个 OCI layer，binding composite 只改 manifest 引用，避免切换时重新打包配置。

物化与安全规则如下。

- 控制面复用 `skills.Materializer` 拉取、校验和解包 skills，再把 `config.json`、`manifest.json`
  和已校验 skill 目录打成内容寻址的 revision layer。revision layer 与 binding composite manifest
  都按租户隔离。
- **bundle 禁放凭据和 egress rules**。不得包含 registry 密码、`credentialEnv` 值、控制面 token、
  本地缓存路径或 egress 规则。`credentialRef` 是非密钥引用名，必须保留在精确 `config.json` 中以
  维持 digest。解析后的凭据只存在于控制面。egress 规则继续由集群 profile / EgressPolicy 管理。
- **skills 许可**。只重新分发许可允许的 skill。不允许再分发时激活失败，不把内容打进 bundle。
- **skills registry 凭据**。内部 registry 由平台运维，repository/path 按租户隔离。写凭据只给控制面，
  拉取凭据只给 Substrate worker。节点缓存隔离和 worker 可达性列在 Q5。
- **体积上限**。除现有 config 与 skill 上限外，binding 级 mount 集合必须有上限。建议每 revision
  解包后 ≤65 MiB（64 MiB skills 加 1 MiB config/manifest/元数据），每 binding 最多 8 个 revision
  且 composite 解包总量 ≤512 MiB。达限语义见 Q9 与 §3.5。
- 一个 ActorTemplate 只新增一个 config volume/mount，避免触及 32 个 volume/mount 上限
  （`control-plane/internal/ateapi/ateapipb/ateapi.proto:1595-1599`、`:1794-1799`）。
- 派生模板复制 base 的容器、资源与 snapshot 配置，并显式设置
  `snapshotConfig.goldenSnapshotConfig.mode: GOLDEN_SNAPSHOT_MODE_DISABLED`，沿用当前 runtime 模板
  （`runtime/deploy/substrate/README.md:241-243`）。启用 golden snapshot 会为每个集合创建 golden
  Actor，且该 Actor 没有 per-Actor egress policy，依赖 PostgreSQL 的 runtime 无法 ready。egress 继续
  由 profile/EgressPolicy 管理，不进入 bundle。

### 3.3 (3) 激活、派发写入与在途/新 run 边界

| 候选 | 取舍 | 结论 |
| --- | --- | --- |
| 租户 API admission 时固定 revision | 请求边界清晰，重复 `requestId` 保留首次配置。旧 queued 请求仍需保留 digest | **推荐** |
| 派发前读取当前 active | 切换快，但已返回 202 的请求会静默换配置 | 不采用 |
| 激活时立即修改 Actor | 延迟低，但会改变已 admitted/interrupted run，违反 v2 §7.3 的生效边界 | 不采用 |

**P1 是独立前置 PR**。当前 `actor.Client.Submit` 只发送三个字段
（`control-plane/internal/actor/client.go:221-222`），`InsertRequest` 也没有 revision/digest
（`control-plane/internal/store/store.go:253-260`），因此 echo 路径尚未接线。P1 需要完成三件事。

1. 给 `agent_requests` 增加 pinned revision/digest（或等价引用），在 admission 事务内与请求插入
   一起写入。
2. 让 Dispatcher/Actor client 发送 v2 §7.3 的 `config:{revisionId,digest}`。
3. 保持重复 `requestId` 以首次 admission 为准，先覆盖 echo 行为。P1 是 P4/P8 和 #176 验收项
   “下一个新 submission 使用新 digest”的前置条件。

激活与派发规则如下。

- **同步构建 revision layer，异步切换 binding**。Activation 在事务外同步构建并推送目标 revision
  layer，设置超时预算。layer ready 后才把 revision 置为 active。失败时保留原 active。无效
  skill/凭据/许可复用 `400 {"error":"invalid skill artifact"}` 或现有凭据错误。registry 网络或超时
  返回 `503 {"error":"config bundle materialization failed"}`，可重试，见 Q11。
- **admission pin**。Admission 与 active revision 切换串行化，在同一逻辑步骤固定当时 active
  revision 的 `(revisionId,digest)` 到请求。激活前已返回 202 的请求保持旧 digest。激活后接受的请求
  固定新 digest。若 Agent 没有 active revision，则不 pin、不发送 `config`、不 fence、不构建空 bundle。
- **mounted 集合**。每个 verify binding 的 desired mount 集合由“目标 active digest + 该 binding 上
  所有非终态请求的 digest（queued/dispatching/admitted，含 interrupted）”组成。Actor 的 composite
  image 包含这些 revision layer。即使 snapshot 失效、Actor 冷启动，interrupted run 仍从持久化的
  `config` 引用恢复旧 digest，新 run 使用新 digest。
- **全量 dispatch fence**。只检查请求 digest ∈ `mounted_digests` 不足以阻止切换窗口。所有 verify
  binding 都需要一个持久化 switch fence 与 lease。切换 worker 在调用 `prepare-sleep` 前，先在同一
  DB 事务中取得租约、进入 `config_switching`/`switching` 状态并递增 `config_fence_epoch`。该 fence
  阻止该 binding 上所有 `Submit`、wake 和 `/input` 投递，不再按 digest 区分。
- **原子 dispatch claim 与竞态**。Dispatcher 在调用 runtime 前，必须在同一 DB 事务中检查 fence 与
  `mounted_digests`，并为该请求写入 in-flight dispatch claim（携带 fence epoch 与过期时间）。若
  claim 先提交，切换 worker 会看到它并等待其结束或取消。若切换 fence 先提交，Dispatcher 无法
  claim，只能延后。参考 `control-plane/internal/store/emergency.go:134-146` 的原子 DB dispatch 记录
  方式，替换当前仅在 `suspending` 时 defer 的检查
  （`control-plane/internal/worker/aggregate_fence.go:29-77`、`dispatcher.go:163-182`、`:246-279`）。
- **in-flight `runtime.Submit`**。切换 worker 不得在存在未结束 dispatch claim 时调用
  `prepare-sleep`。claim 的 TTL 必须大于 Actor HTTP timeout，worker 只在 claim 完成、失败或 HTTP
  context 已取消后继续。若 Submit 已创建 running run，`prepare-sleep` 会返回 409 busy，切换必须
  退避重试，不得 suspend 正在运行的 Actor。
- **queued 新 digest 不阻塞切换**。配置切换使用独立 `ClaimAggregateConfigSwitching`，不使用拒绝任何
  queued 请求的 `ClaimAggregateSuspending`（`control-plane/queries/aggregate_bindings.sql:219-238`）。
  新 digest 请求可以保持 queued，等切换完成后派发。旧 digest 的非终态请求仍保留在 mounted 集合中。
- **失败清理**。切换失败必须恢复 Actor 到已知状态并释放 lease/fence，或保持 fence 交给 reconciler
  重试。不得在 Actor 状态未知时重新开放派发。具体状态机见 §3.5。

### 3.4 (4) dedicated/shared 休眠唤醒、active switch 与 Substrate 阻塞

| 候选 | 取舍 | 结论 |
| --- | --- | --- |
| 删除并按新模板重建 Actor | 创建路径简单，但 UID 变化，binding/harness 状态失配 | 不采用 |
| 仅在 idle suspend 时更新模板 | 新 digest 请求 queued 后 `ClaimAggregateSuspending` 永远拒绝，形成 H1 死锁 | 不采用 |
| 专门 active switch：lease + fence → prepare-sleep → suspend → update → resume → probe | 保持 UID，允许 interrupted 继续，queued 新 digest 不阻塞切换。依赖 Substrate 支持更新 image volume | **推荐控制面设计，平台侧阻塞** |
| 动态只读 CSI/external volume 或重建 binding | 可能绕开 image volume 更新，但需平台能力或会改变 UID/需要并行双 Actor | 作为平台备选，待拍板 |

**dedicated active switch（H1）** 参考 `reconcileEgressRecord` 的 active 分支
（`control-plane/internal/provision/maintainer.go:520-623`），但补齐当前 egress 流程缺少的 aggregate
lease、all-dispatch fence 与 in-flight claim。流程如下。

1. Activation 已把新 revision 置为 active。Reconciler 发现 binding 的 `mounted_digests` 未覆盖目标
   digest 或非终态请求 digest 时，为该 binding 创建/推进 assignment。
2. Worker 在 DB 事务中取得 aggregate lease，写入 `aggregate_bindings.state='config_switching'` 与
   `config_fence_epoch`，并持久化 switch phase。该 claim 允许 queued 请求，只拒绝其他 lease 持有者。
   它必须与 idle suspend、resume、egress update 互斥。
3. Dispatcher 的新 claim 被 fence 阻止。Worker 等待已通过旧 fence 的 in-flight dispatch claim 结束。
   若 Submit 创建了 running run，`prepare-sleep` 返回 409，worker 记录 `actor_busy`，恢复 active 并
   释放 lease/fence，稍后重试。新 digest 的 queued 请求不参与 busy 判定。
4. `prepare-sleep` 成功后，worker 调用 `SuspendActor` 并校验 UID 与 `ACTOR_STATE_SUSPENDED`，与现有
   suspend 流程一致（`control-plane/internal/provision/provision.go:1080-1197`）。claim 必须允许从
   `active` 或 `suspended` 进入 `config_switching`。若 Actor 已经 suspended，则跳过 prepare/suspend，
   直接在 fence 下 update。
5. Worker 调用 `UpdateActor` 指向新的派生模板。模板必须包含目标 active digest 与全部非终态请求
   digest。**此步在 Substrate v1.1.0 上会被拒绝**，见下文。
6. `ResumeActor` 后校验 UID，再 `Probe` 校验 UID/harness 与 pinned binding 一致。成功后在同一 DB
   事务中提交 `mounted_digests`、composite `bundleDigest`、清除 switch fence/lease，并把 aggregate
   恢复为 active。queued 新 digest 请求随后可被 claim。
7. 旧 interrupted run 在 resume 后仍使用旧 digest，因为旧 revision layer 仍在 composite image 中。
   新 run 使用新 digest。此结果必须覆盖 restart、snapshot 失效后的冷启动和 suspend/wake。

**休眠唤醒先检查 assignment**。`EnsureAggregateBinding` 或 Dispatcher 遇到 suspended Actor 时，若
目标 digest 尚未挂载，不得直接 `ResumeActor` 走旧模板。必须先 claim config switch，在 fence 下
`UpdateActor` 再 `ResumeActor`/probe。只有 `mounted_digests` 已覆盖目标时，普通 resume 路径才可直接
唤醒。

**失败恢复与可重试** 如下。

- `prepare-sleep` 返回 409 busy 或暂时性 actor 错误时，恢复 active、释放 lease/fence 并指数退避。
- `SuspendActor` 成功但 `UpdateActor` 失败时，用旧模板 `ResumeActor` 并 probe，恢复 active，释放
  fence。若恢复失败，保持 `config_switching` 与 lease，交给 reconciler 继续恢复，期间禁止派发。
- `UpdateActor` 成功但 `ResumeActor`/probe 失败时，持久化 phase 为已更新，保持 fence 并重试 resume
  /probe。不得回滚到旧模板后再假装切换成功。
- lease 过期后另一个 worker 可以接管。所有提交都带 `lease_owner` 与 `config_fence_epoch` 条件，防止
  过期 worker 写回旧状态。
- 永久性错误（UID/harness 漂移、base template 失效、平台拒绝 volume 变更）把 assignment 标为
  `blocked`/`stale`，不再热循环重试。请求保持 queued 或按 Q12 有界失败，operator 可见原因。

**Substrate v1.1.0 平台阻塞**。`UpdateActor` 实际实现要求 Actor 处于 suspended，并要求新旧模板的
volumes 与已有容器的 volume mounts 完全相等（[actor.go:348-420](https://github.com/agent-substrate/substrate/blob/98439b14ecc47f0dbf8937dd3e67965fd1e6040b/cmd/ateapi/internal/controlapi/actor.go#L348-L420)）。
配置 OCI image volume 的 digest 改变即改变 volume，因此上述第 5 步会得到 `FailedPrecondition`。
当前不能把 in-place switch 写成已可行。待拍板方案包括以下三项。

- **上游 Substrate 支持 suspended Actor 原子替换只读 image volume**，保留 Actor UID，接受 snapshot
  失效并重新拉取。该方案最符合多 revision 与 interrupted run 语义。
- **平台提供可动态更新的只读 CSI/external config volume**。v1.1.0 中 `external` 仍是 preview，且没有
  只读 mount 字段，需要新的供给与隔离契约。
- **重建 Actor + 新 binding**。UID 会变化，必须额外处理旧 binding 上的非终态请求，不能直接满足在途
  run 固定 digest。当前不推荐。

**shared Actor** 当前没有 suspend/resume/fence/lease 状态机，由运维按名称注册。P4a 需要显式 opt-in
（profile 或注册 flag），否则跳过物化并保持 `echo`。opt-in 后复用同一 assignment lease/fence，流程为
`prepare-sleep → SuspendActor → UpdateActor → ResumeActor → probe`，参考
`control-plane/internal/provision/maintainer.go:520-623`。v2 §4.7 的 `prepare-sleep` 在所有 run 都是
`interrupted` 时返回成功（`docs/runtime-protocol-v2.md:422-432`），所以只有 `running` 工作阻塞切换。
shared 的 fence 必须覆盖整个 binding，不能只检查 digest。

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
| `aggregate_bindings` | 增加 `config_switching` 状态 | dedicated active switch 与 all-dispatch fence 的权威状态，和 idle `suspending` 分离 |
| `agent_requests` | 保持现有状态机 | 增加 pinned `revisionId`/`configDigest` 与 in-flight dispatch claim 关联，供派发、fence 与 GC 使用 |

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
- **cap 达限语义**。建议不因单个 binding 容量不足拒绝 Agent 级 activation，而是把该 binding 标为
  `blocked`/`capacity`，保留旧 mounted 集合，不执行不完整的 switch。新 digest 请求保持 queued，并按
  Q12 有界失败。Operator 可取消旧请求、调整上限或等待其终态。备选是 activation 直接返回 409/503，
  见 Q9。
- **deadline 与 retention**。`budget_deadline_at` 不能直接触发 digest 回收。请求仍为非终态时，其
  digest 必须保留。只有请求进入终态后才能从 desired 集合移除。当前自动到期取消只覆盖
  `origin='subagent'`（`control-plane/queries/subagents.sql:103-126`），其他请求需要显式 cancel 或
  正常终态。即使 deadline 已过，只要请求仍非终态，就不能 drop 其 digest。
- **lazy shrink**。请求终态后，旧 digest 可以留在 mounted 集合中，不立即触发切换。Reconciler 只在下
  一次已经必要的 switch（新 active digest、新非终态 digest）或 idle suspend 时，一并删除不再被目标
  revision、非终态请求或 composite manifest 引用的 digest。绝不为 GC 单独触发 suspend/update/resume。
  删除 digest 会改变 `bundleDigest` 并使 snapshot 失效，这正是不能独立触发 GC 的原因。
- 暂时性 registry/网络/容量失败保持请求 `queued`，但设最大等待年龄。永久 bundle `failed` 后让请求
  进入 `failed`，使用独立错误码，见 Q12。dedicated 首次 provision 失败仍沿用现有 503、不创建
  `agent_request` 的语义（`docs/dedicated-actors.md:188-192`）。
- GC 只删除不再被任何非终态请求、目标 revision、composite manifest 或派生模板引用的 layer/manifest。
  删除 ActorTemplate 会连带删除 golden actor/tag
  （`control-plane/internal/ateapi/ateapipb/ateapi.proto:303-307`），因此绝不删除 operator base
  template，只删除不再被引用的派生模板。

### 3.6 (6) 第三方忽略新字段、降级与 `echo` → `verify`

| Runtime 声明 | 控制面行为 | Runtime 行为 |
| --- | --- | --- |
| `configRevision` 缺失或 `false` | 不物化、不派生模板、不 fence、不 pin、不发送 `config` | 忽略未知字段，不记录 `config` |
| `"echo"` | 可 pin 并发送 `config` 引用用于审计/回显。不构建 bundle、不派生模板、不 fence | 持久化并回显，不读 mount，不比较 digest，不返回 409 |
| `"verify"` | 无 active revision 时不 pin、不发 `config`、不 fence、不构建空 bundle。有 active 时先确保目标 digest 已挂载再派发 | dedup 后、insert 前校验 digest。不一致返回 409 |

- **capability gate**。只有 runtime 真正读取 mount 的 `verify` 才构建派生模板并 fence binding。
  `echo` 不读 mount，因此不应因 echo 构建派生模板或 fence。控制面若未观测到实测 capability，按
  缺失/false 处理。无 active revision 时统一不 pin、不发送 `config`、不 fence、不构建空 bundle。
- P0b 的 custom-runtime 契约必须写明 `VELA_CONFIG_DIR`（默认 `/run/vela/config`）、manifest schema、
  多 revision 目录、digest 格式与路径映射、仅比较 digest、缺失/损坏返回 409、`/readyz` 不因配置
  缺失失败。
- `VELA_CONFIG_DIR` 让黑盒 TCK 能注入匹配和不匹配的配置夹具，不需要在镜像里硬编码挂载路径。
- **P9 可先于 P10**。旧 runtime 忽略未知顶层字段（`runtime/src/server.ts:397-414`、
  `sdk/python/vela_runtime_sdk/protocol.py:609`）。因此 #184 可先合入 P9（控制面发送身份），再由
  P10 adapter 持久化使用。旧 runtime 继续走 env/none，不声称支持 `submissionIdentity`。
- 第三方 runtime 对 `tenantId`/`agentId` 和配置目录保持 additive 兼容。未实现 `verify` 或
  `submissionIdentity` 时不得声明对应能力。
- `echo` → `verify` 只在读取、SHA-256、409、重复 `requestId`、重启/挂起恢复和 TCK 全部通过后翻转。
  `verify` 只比较 digest。重复 `requestId` 命中时直接返回原 submission，不读 mount 比较。
- **Pi 顺序**。`runtime/src/runtime.ts:938-948` 把 dedup lookup 和 `conversation.admit` 放在同一 commit
  内。P5 必须先新增或扩展独立的 dedup lookup，命中即返回。未命中才校验 digest，最后执行 insert。
  不能简单把 verify 放在现有 `conversation.admit` 之前，否则重复 `requestId` 会先被校验或改变幂等
  语义。OpenAI Agents 和 Python adapter 也遵循 dedup → verify → insert。

### 3.7 (7) #185、#186、#188 在该通道中的适用性

| Issue | 字段 | 通道与频率 | 推荐 |
| --- | --- | --- | --- |
| #185 工具策略 | `toolConfig` ≤16 KiB、`approvalConfig` ≤8 KiB | 随 revision 进入 bundle，低频 | admission 时冻结。`VELA_APPROVAL_TOOLS` 只做并集收紧。实测后声明 `toolPolicy` |
| #186 单次 run 预算 | `modelParams` ≤16 KiB | 基线随 bundle。每请求下调高频且小 | 基线放 bundle。每请求上限另设 additive 字段。单价表放平台/共享版本化层 |
| #188 模型路由 | `modelParams` 中的模型别名 | 别名随 revision。租户路由表高频 | 别名放 bundle，由 AgentGateway/控制面解析为具体 provider/model。具体路由不随 submission 下发 |

- #185 的字段已在 revision schema 中（`docs/agent-config-revisions.md:76-99`、
  `control-plane/internal/domain/config.go:22-36`），随 `config.digest` 固定，回滚 revision 即回滚策略。
- #186 的 revision 基线 `runBudget` 放 `modelParams`。每请求下调上限是小字段但高频，必须另设
  additive 字段并单独评审，不能随每次请求重建 bundle。子 Agent 用量计入父 run。单价表跨 Agent 共享，
  变化频繁，不应塞进每个 revision layer，放平台/共享版本化层。
- #188 的租户白名单与路由表留在控制面/AgentGateway。控制面在 admission 检查别名是否被租户允许。
  runtime 只读取中性别名，具体 provider/model 不经 submission 或 config wire 传输。这样不触发 v2
  §7.3 冲突，也避免高频路由变化导致 bundle 冷启动。剩余路由所有权、fallback 和观测决策见 Q14。

### 3.8 (8) ≤500 行 PR 拆分与对应 TCK

先独立交付 #184，再交付 #176。P0a 合入后才做 P9/P10。P0b 合入后才做 P1–P8。P0a/P0b 是未来
规格 PR，不修改本 PR 的冻结条款。

| 顺序 | PR | 内容 | 重点验证 |
| --- | --- | --- | --- |
| 1 | P0a（#184 spec） | v2 additive 说明、`custom-runtimes`、recovery X1、部署文档。`tenantId`/`agentId`、`submissionIdentity`、旧记录行为 | 规格评审，不改冻结语义 |
| 2 | P9（#184 control plane） | 从 pinned binding 派生身份并发送，断言与请求一致。旧 runtime 忽略未知字段 | shared/dedicated、重复请求、`/input` 不覆盖 |
| 3 | P10a/b/c（#184 runtime） | Pi、OpenAI Agents、Python SDK/LangGraph 分别持久化身份并用于工具键，按 adapter 拆 ≤500 行 | 重启/重放稳定、旧记录 env/none、两 dedicated Agent 共用模板 |
| 4 | P10d（#184 收尾） | `submissionIdentity` 能力翻转、TCK、文档与部署说明 | 能力实测、兼容降级 |
| 5 | P0b（#176 spec） | `VELA_CONFIG_DIR`、manifest、多 revision 目录、digest 格式/路径、`verify` = 已挂载 revision 且 `config.json` 哈希一致、H2 解释与替代方案、custom-runtime 契约 | 规格评审，H2 人工批准前不实现 |
| 6 | P1（前置接线） | `agent_requests` pin revision/digest。Dispatcher/Actor client 发送 `config`。先覆盖 echo | 新/旧请求边界、重复 `requestId` |
| 7 | P2a | revision OCI layer builder、tenant-qualified content key/layer envelope、manifest、体积与 cap 校验 | 字节/digest、路径校验、租户隔离、无凭据 |
| 8 | P2b | registry push、租户 path、同步 activation 超时/失败、不可变 layer 保存 | 4xx/503、原 active 保留、重试 |
| 9 | P3a | ate-api 模板/`UpdateActor` 封装、派生模板命名、base 漂移检测 | UID 不变、base 漂移 stale |
| 10 | P3b1 | dedicated 多 revision assignment schema/store、desired/mounted 集合计算 | 集合计算、非终态保留、cap/deadline 判定 |
| 11 | P3b2 | dedicated reconciler 接入、base 漂移收敛、lazy shrink 规划 | 单 binding 收敛、无 GC 单独冷启动 |
| 12 | P3c | generic all-dispatch fence/claim + active dedicated switch、aggregate lease、`config_switching`、失败恢复、集成验收 active Actor → activate → 新请求完成 | 竞态 fence、queued 新 digest 不阻塞、suspend/wake、restart。**受 Substrate 阻塞** |
| 13 | P4a | shared opt-in、assignment lease/fence 接入，复用 P3c fence/claim 原语 | 未 opt-in 不 fence、竞态、旧 digest 不越过 fence |
| 14 | P4b | shared switch flow `prepare-sleep`/suspend/update/resume/probe 与失败恢复 | 只有 running 阻塞、interrupted 保留旧 digest、失败可重试 |
| 15 | P4c | Dispatcher typed 409、重试/退避、lazy GC、cap/deadline 队列处理 | 409 保留、无 GC 单独冷启动、容量失败 |
| 16 | P5/P6/P7 | Pi、OpenAI Agents、Python SDK/LangGraph 读取与校验。Pi 先独立 dedup lookup，再 verify，再 insert | 精确字节、409、重启恢复、echo 保持 |
| 17 | P8 | 三个内置 adapter 升 `verify`、能力矩阵与 TCK | 全量 TCK、诚实声明 |

表中斜杠分隔的编号表示独立 PR。每个实现 PR 控制在 ≤500 changed lines。P3c 若 migration + fence +
switch flow + 集成测试超限，按“DB fence/claim 原语”和“switch 流程/恢复”拆成 P3c1/P3c2，两者共同
满足同一集成验收，不得把 active dedicated switch 留在未分配状态。P4a/P4b/P4c 同理继续拆。

TCK 至少覆盖以下行为。

- 新 admission digest 一致返回 202 并回显 `config`。不一致返回精确
  `409 {"error":"config mismatch"}`。同一 canonical 字节的不同 revision 不报错。malformed digest 的
  状态码按 Q8 拍板后覆盖。缺失/损坏/不可读配置目录返回 409 且 `/readyz` 保持健康。
- 重复 `requestId` 在配置切换后返回原 submission，不比较、不覆盖、不返回 409。Pi 的
  dedup → verify → insert 顺序可测，重复命中时不得先读 mount。
- **interrupted → activate 新 revision → suspend/wake**。旧 run 恢复旧 digest，新 run 使用新 digest。
  进程重启和 snapshot 失效后的冷启动也保持相同结果。
- **active dedicated switch 集成验收**。active Actor → activate 新 revision → 新请求完成。覆盖
  queued 新 digest 不阻塞切换、in-flight `runtime.Submit` 被等待、旧 queued 请求不越过 fence、
  失败恢复与重试。该验收依赖 Substrate 平台方案落地。
- shared opt-in switch、只有 running 阻塞、interrupted 保留旧 digest、失败恢复。cap 达限 defer、
  非终态 deadline 不删 digest、lazy shrink 不触发单独冷启动。
- 租户隔离。两个租户相同字节产生不同 layer/diffID、registry path、模板与缓存元数据。bundle 不含
  凭据、`credentialEnv` 值或 egress rules。
- #184 新 submission 身份跨重启/重放稳定。`/input` 不覆盖。旧记录恢复走 env/none。两个 dedicated
  Agent 共用 base template 时生成不同工具键。P9 先于 P10 时旧 runtime 正常降级。
- 现有 `tck/test/fields.test.mjs:111-217` 的 verify 分支使用假 digest，需改成由夹具提供真实
  `config.json` 与 `sha256:<64hex>`。黑盒 TCK 无法检查 Substrate ActorTemplate、lease 或冷启动，需
  控制面集成测试和实验室用例补充。

## 4. 限制与未决冲突

- **H2 未获批准**。多 revision `verify` 允许任意已挂载 digest。runtime 没有控制面状态或 admission
  epoch，无法区分旧 queued 请求与被控制面错误 pin 到旧 digest 的新准入。替代方案包括严格单当前
  revision、带 active pointer/epoch 的区分，以及本设计的信任控制面 pin。P0b 必须把此解释、信任
  代价与旧 digest 新准入语义列为人工拍板项。
- **Substrate v1.1.0 平台阻塞**。`UpdateActor` 拒绝改变模板 volumes/mounts，配置 image digest 变化
  无法 in-place 更新。P3c/P4b 在平台方案拍板前不能实现为可运行 switch。推荐上游支持 suspended
  Actor 替换只读 image volume，备选动态只读 volume 或重建 binding。
- **#184/#176 都需要 additive 规格 PR**。本 PR 不改 `docs/runtime-protocol-v2.md` 冻结条款，也不
  修改 `docs/custom-runtimes.md`。P0a/P0b 是后续独立规格 PR。
- **#188 的冲突按别名方案收敛**。具体 provider/model 随 submission 下发与 v2 §7.3 冲突，推荐保留
  别名并在 AgentGateway/控制面解析，剩余决策等待 Q14。
- **shared Actor 当前无状态机/lease**。必须 opt-in 并新增 fence/lease。未 opt-in 时保持 echo。
- **内部 registry 依赖**。配置 layer 构建、推送、worker 拉取、租户仓库隔离、节点缓存隔离和 skill
  许可需要基础设施与运营拍板。
- **TCK 边界**。黑盒 TCK 只验证 runtime wire 行为，不能验证 Substrate 模板、lease、竞态 fence 或
  冷启动。这些由控制面集成测试与实验室测试覆盖。
- **本次未运行模块测试**。本 PR 仅改 Markdown，不触碰 Go、TypeScript 或 Python 代码。

## 5. 待拍板 Q&A

1. **H2 多 revision `verify` 语义（未批准）**。是否接受 `verify` 等于“digest 指向已挂载 revision 且 `config.json` 精确字节哈希一致”，允许控制面把新准入 pin 到旧 digest，安全责任交给控制面？替代方案是严格单当前 revision、active pointer + admission epoch，或额外 signed 字段。推荐多 revision 加严格控制面 pin，但必须人工批准后才能写入 P0b 并实现。
2. **Substrate active switch 平台方案（阻塞）**。是否推动 Substrate 支持 suspended Actor 原子替换只读 image volume 并保留 UID，并接受 snapshot 失效？若否，选择动态只读 CSI volume 还是重建 Actor/binding，并明确旧非终态请求处理。
3. **shared Actor 切换**。是否批准多 revision bundle + `prepare-sleep`/`SuspendActor`/`UpdateActor`/`ResumeActor`/probe，只有 running 阻塞，且仅 opt-in shared？
4. **派生模板**。是否允许控制面在 profile/注册 opt-in 下克隆运维模板并派生新模板，未 opt-in 时保持 echo？派生模板按 base name/uid/version + `bundleDigest` 命名并由 reconciler 检测漂移。
5. **内部 registry**。是否采用平台拥有的 in-cluster registry、按租户 repository path、控制面写凭据/worker 拉取凭据分离，并让不允许再分发的 skill 在激活时直接失败？
6. **#184 身份规则**。是否确认只从 pinned binding 派生、请求优先并告警一次、仅一个字段时 400 且不与 env 拼接、P10 后弃用 env？
7. **`submissionIdentity` 能力**。是否新增实测 capability，并让控制面对 dedicated Agent 的工具幂等要求该 capability，或先告警降级？
8. **malformed digest 状态码**。建议 `verify` 对不匹配 `^sha256:[0-9a-f]{64}$` 的 digest 在任何文件访问前返回 `400 {"error":"invalid config"}`。格式合法但目录缺失、不可读、文件损坏或哈希不一致返回 `409 {"error":"config mismatch"}`。`echo` 是否继续容忍旧的任意非空字符串以保持兼容？
9. **cap 默认值与达限语义**。是否批准每 revision ≤65 MiB、每 binding ≤8 revisions 且 ≤512 MiB，并采用“单个 binding 达限时 defer switch、Agent activation 仍可成功、新请求有界等待”而不是拒绝 activation？是否允许运营覆盖上限？
10. **deadline 与 retention**。是否确认所有非终态请求都保留其 digest，`budget_deadline_at` 只有在对应 origin 已实现到期取消并进入终态后才能释放？是否为其他 origin 增加到期取消？
11. **同步 activation 与失败码**。是否确认 activation 同步构建并推送 revision layer、设可配置超时（建议沿用现有 5 分钟预算）、layer ready 后才 active？无效/许可失败用 4xx，registry 网络/超时用 `503 {"error":"config bundle materialization failed"}`？每个 binding 的实际 switch 由 reconciler 异步收敛。
12. **有界 queued 与错误码**。暂时性失败或 cap 阻塞时，请求保持 queued 到有界最大年龄（建议默认 10 分钟）。超时后转终态 failed 并使用独立错误码（建议 `config revision unavailable`）。请拍板数值与错误码。
13. **echo 与无 active revision**。是否确认 `echo` 可以 pin 并回显 `config` 引用，但不构建 bundle、不派生模板、不 fence？无 active revision 时所有 runtime 都不 pin、不发送 `config`、不 fence、不构建空 bundle？
14. **#188 别名与剩余路由决策**。是否确认只把模型别名放入 bundle，由 AgentGateway/控制面解析，不修改 v2 §7.3？请拍板租户路由表所有权、fallback 策略、别名白名单执行位置、实际 provider/model 的事件与用量观测，以及是否永久不需要 submission 级路由字段。
15. **交付顺序与拆分**。是否确认 #184 先（P0a → P9 → P10），再 #176（P0b → P1 → P2–P8），并将 P0a/P0b 拆成两个独立规格 PR？是否确认每个实现 PR ≤500 行，P3c 超限时拆为 P3c1/P3c2 但保持同一 active dedicated switch 验收？
