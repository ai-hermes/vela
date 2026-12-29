# Control-plane → Actor 配置与身份下发设计（#176 / #184）

状态：**设计草案（已按 PR #195 review 6546638363 修订），待跨模型复审与人工拍板**。
本 PR 只改设计文档，不写代码，不修改 v1/v2 冻结条款，不扩展到 #177。

本文统一设计控制面 → Actor 的两条通道。

- **#184（优先独立交付）**：在 `POST /submissions` 上增量下发 `tenantId`、`agentId`，用于工具幂等键。
- **#176（在 #184 后交付）**：在 Actor 侧物化 `AgentConfigRevision`，并实现 `configRevision:"verify"`。

硬约束以 `docs/runtime-protocol-v2.md` §7.3 为准。配置内容由控制面在 Actor 侧物化，不经协议传输；
runtime 能获知 digest 时必须校验，不一致返回 `409 {"error":"config mismatch"}`；重复 `requestId`
先去重，不比较也不覆盖配置。runtime 绝不调用控制面，能力只声明实测行为。

## 0. 结论摘要

1. **配置按内容寻址，并按 Actor 保留多 revision**。一个 OCI image volume 挂载
   `${VELA_CONFIG_DIR:-/run/vela/config}/revisions/<configDigest>/`，保留绑定上所有非终态请求的
   digest 加目标 active digest。配置切换不再改变已 admitted 或 interrupted run 的配置。
2. **请求在租户 API admission 固定 digest**。控制面把 `{revisionId,digest}` 固定到
   `agent_requests`，Dispatcher 再发送给 runtime。当前控制面尚未发送 `config`，也尚未 pin，
   因此先拆独立前置 PR（P1）。
3. **共享 Actor 采用 opt-in 切换**。新增 shared config fence/lease，复用 dedicated egress 的
   `prepare-sleep → SuspendActor → UpdateActor → ResumeActor → probe` 流程；多 revision 已覆盖
   interrupted run，所以只有 `running` 工作阻塞切换。
4. **#184 只从 pinned binding 派生身份**。控制面不得从租户请求体取身份；runtime 只在新
   `POST /submissions` 接收并持久化，`/input`、`kind:"message"` 和重复请求均不覆盖；旧记录恢复
   继续走旧 env/none 行为。
5. **先规格、先 #184**。P0a（#184 additive spec）→ P9/P10（#184 控制面与 runtime）先合入；
   再 P0b（配置契约 spec）→ P1 → P2–P8（#176）。每个实现 PR 控制在 ≤500 changed lines。

## 1. 现状与硬约束

| 事实 | 依据 | 对设计的约束 |
| --- | --- | --- |
| v2 已冻结，只允许 additive；§7.3 只传 `{revisionId,digest}`，verify 不一致返回 409，重复 `requestId` 不比较 | `docs/runtime-protocol-v2.md:1-3`、`:114-123`、`:636-652`、`:887-889` | `tenantId`/`agentId` 和配置契约只能增量；verify 只比较 digest |
| runtime 不调用控制面，能力必须反映实测行为 | `docs/runtime-protocol-v2.md:68-73`、`:670-680`、`docs/custom-runtimes.md:25-34` | Actor 只读本地挂载；`verify`/`submissionIdentity` 只能在 TCK 通过后声明 |
| 当前 `actor.Client.Submit` 只发 `requestId/prompt/aggregateId`，`InsertRequest` 没有 revision/digest 参数 | `control-plane/internal/actor/client.go:221-222`、`control-plane/internal/store/store.go:253-260` | P1 必须先给请求 pin revision 并由 Dispatcher 发送 `config`，否则 echo 也未接线 |
| revision 权威内容是 JCS 字节，总量 ≤128 KiB；skills 在激活时拉取、校验并受大小/SSRF 限制 | `docs/agent-config-revisions.md:72-108`、`:144-241`、`control-plane/internal/domain/config.go:22-36` | 配置镜像中的 `config.json` 必须逐字节等于 `canonical_config` |
| shared 每个 Agent 一个 Actor；dedicated 每个 `(tenant,agent,aggregate)` 一个 Actor；migration 011 允许新 binding 行但保持旧历史 | `docs/dedicated-actors.md:11-23`、`:137-168`、`control-plane/migrations/011_dedicated_phase3.sql:1-24` | 挂载状态按 `(binding_id, actor_uid)` 记录；shared 需要新增状态机 |
| `adapterTemplates` 按 adapter 选共享模板 | `control-plane/internal/actor/resolver.go:36-65`、`:253-269` | 同一 adapter 的 dedicated Agent 共用模板，静态 tenant/agent env 必然不可靠 |
| Substrate v1.1.0 无 ConfigMap、无 per-Actor env、无 `UpdateActorTemplate`；image volume 只读且 digest 固定，换 image 会使 snapshot 失效；模板最多 32 volume/mount | `control-plane/internal/ateapi/ateapipb/ateapi.proto:24-45`、`:291-307`、`:1595-1599`、`:1794-1799`、`:1879-1894`、`:1934-1992`、`:2471-2494` | 配置通过模板级 OCI image volume 传递；每次集合变化可能冷启动 |
| 当前三个内置 adapter 都声明 `configRevision:"echo"`；Pi 的 dedup 与 `conversation.admit` 在同一事务；HTTP 路由只靠 runtime bearer token | `runtime/src/protocol.ts:101-117`、`runtime/src/runtime.ts:910-953`、`runtime/src/server.ts:147-150` | verify 必须在 dedup 后、insert 前；身份字段的信任边界是控制面到 Actor |
| 当前工具幂等身份只来自 `VELA_TENANT_ID`/`VELA_AGENT_ID` | `runtime/src/tool-context.ts:26-55`、`sdk/python/vela_langgraph_adapter/tool_context.py:28-51`、`docs/runtime-recovery-semantics.md:137-164` | #184 要把身份随 submission 持久化，并保留旧记录 env/none 恢复语义 |

## 2. 统一通道与配置布局

```text
tenant API admission
  -> pin active revision (revisionId, digest) on agent_requests                 [P1]
  -> config bundle builder:
       contentKey = H(configDigest, sorted skill digests, schemaVersion)
       multi-revision image = target active digest
                            + all nonterminal request digests on binding
  -> ActorTemplate image volume at ${VELA_CONFIG_DIR:-/run/vela/config}
  -> dispatcher POST /submissions
       {requestId, prompt, aggregateId, config:{revisionId,digest},
        tenantId, agentId}                 // identity derived from pinned binding
  -> runtime: requestId dedup -> verify digest only -> execute
```

挂载布局如下，`VELA_CONFIG_DIR` 是 P0b 定义的 additive 契约，默认 `/run/vela/config`。

```text
${VELA_CONFIG_DIR:-/run/vela/config}/
  revisions/<configDigest>/
    config.json
    manifest.json
    skills/
      <skill-name>/
        ...
```

`manifest.json` 的最小形状如下。`revisionId` 不作为 key，也不参与 verify 比较。

```json
{
  "schemaVersion": 1,
  "configDigest": "sha256:...",
  "skills": [
    {
      "name": "skill-name",
      "image": "registry.example/ns/skill@sha256:...",
      "digest": "sha256:...",
      "path": "skills/skill-name"
    }
  ]
}
```

- `config.digest` 是 v2 §7.3 定义的配置对象 JCS 字节 SHA-256，只覆盖 `config.json`。
- `contentKey` 由 `configDigest`、排序后的 skill digest 集合和 manifest/schema 版本共同决定；
  同一内容可复用，相同 `configDigest` 若对应不同 skill 内容必须 fail-closed。
- `bundleDigest` 是整个多 revision OCI image 的 digest，固定到 ActorTemplate，不进入 v2 wire。
  挂载集合变化会改变 `bundleDigest` 并使 snapshot 失效，这是冷启动的预期成本。
- **tenant 安全边界**：内容寻址只用于复用字节，内部 registry repository/path、ActorTemplate、
  挂载目录和缓存元数据都按租户隔离；不得因 digest 相同把一个租户的 bundle 挂到另一个租户。
- 多 revision 会随绑定上不同非终态 digest 数增加 image 体积和首次拉取延迟；GC 在 run 终态后
  回收旧 digest，长 pending 会延长保留时间。
- **verify 只比较 digest**。runtime 用 `submission.config.digest` 定位目录，对 `config.json` 的
  精确字节计算 SHA-256 并比较。不比较 `revisionId`，也不因两个 revision 字节相同而误报 409
  或冷启动。`revisionId` 只用于审计和回显；若未来要求它一致，属于额外收紧，需单独拍板。
- runtime 在启动、恢复或重新挂载后读取 manifest 以确认 schema 与 skill 索引；`verify` 必须对
  `config.json` 精确字节重新计算 SHA-256，不能只信任 manifest 声明的 digest。目录缺失、文件损坏或
  不可读时记录原因，带 `config` 的新 admission 返回 `409 {"error":"config mismatch"}`，不把
  `/readyz` 置为失败，避免唤醒时 crash-loop（Q7）。没有 `config` 字段时不做 digest 比较。
- 新 admission 通过校验后，adapter 从同一份已校验的 `config.json` 读取该 run 的配置，并把
  `config` 引用随 submission 持久化。重启和重放使用首次 admission 的引用，不读取当前 active。
- `echo` 只记录和回显。`verify` 必须先通过读取、比较、409、重复 `requestId`、重启和 TCK 全部
  实测，再在独立 PR 声明。

## 3. 逐项设计

### 3.1 (1) submission 增量字段与 Actor 物化身份

| 候选 | 取舍 | 结论 |
| --- | --- | --- |
| A. submission 增加可选 `tenantId`、`agentId` | 控制面天然知道身份，shared/dedicated 统一，随 submission 恢复。需要 additive 协议批准 | **推荐** |
| B. 身份写进 ActorTemplate env 或镜像 | dedicated 多 Agent 共用 adapter 模板时静态值必错；换 binding 要重建模板 | 不采用 |
| C. 身份单独放进 `manifest.json` 或 `identity.json` | 不改变 `config.json` 的 digest，技术上可行；但没有 active revision 时缺失，且不随 submission 走 | 仅作候选交叉检查 |

字段与信任边界如下。

- `tenantId` 为非空白字符串，≤128 字节（沿用 `control-plane/internal/store/registry.go:37-40`）；
  `agentId` 为规范小写 UUID（`control-plane/internal/domain/domain.go:14-18`）。两者必须成对出现，
  runtime 按收到的字符串原样持久化，不做归一化。推荐仅出现一个字段时返回 400，且不与 env
  拼接；两者都缺省时回退旧的 env/none 行为。
- Dispatcher 只从已加载的 pinned binding 行派生 `tenantId`/`agentId`，并断言其与请求记录一致；
  不得从租户请求体、prompt 或 query 取这两个字段。Runtime 路由仅由 bearer token 保护
  （`runtime/src/server.ts:147-150`），因此控制面必须在发送前完成绑定校验。
- Runtime 只在新 `POST /submissions` 接收这两个字段。`/input`（包括 `kind:"message"`）不得携带
  或覆盖身份；重复 `requestId` 命中时直接返回原 submission，不比较、不覆盖。身份与 submission
  一起持久化后不可变，恢复和重放使用首次值。
- 不新增 `GET /submissions/:id` 身份回显；控制面持有权威值，保持 wire 最小。
- **升级路径**：P10 之前已持久化的 submission 没有身份字段。它们的恢复必须继续使用旧
  `VELA_TENANT_ID`/`VELA_AGENT_ID` 或 none 行为，绝不能借用后续请求的身份。#184 之后工具键的
  来源改为每个 submission 持久化的身份，见 `docs/runtime-recovery-semantics.md:137-164` 与
  [#194](https://github.com/ai-hermes/vela/issues/194)。
- 请求身份与环境变量同时存在且不同时，推荐请求优先并告警一次；P10 后可弃用 env（Q4）。
- 推荐新增实测 capability `features.submissionIdentity`。控制面可对使用工具幂等键的 dedicated
  Agent 要求该 capability，或先告警降级（Q5）。
- `manifest.json` 可携带 tenant/agent 作为**候选交叉检查**；它不能替代 submission 字段，也不能
  作为唯一来源。若启用，只在 manifest 和 submission 同时存在且不一致时返回 409（Q6）。
- shared 和 dedicated 两条路径都由控制面填入。Python SDK 在 `SubmitRequest`/`parse_submit_request`
  增加可选字段并传给 adapter；第三方 runtime 按 v2 §2 忽略未知字段，继续使用 env/none，不伪称
  支持 `submissionIdentity`。

### 3.2 (2) ConfigMap、Volume、Substrate 模板文件与 bundle 内容

| 候选 | 体积 | 延迟 | 隔离与可写性 | 结论 |
| --- | --- | --- | --- | --- |
| ConfigMap | 无原生支持 | 无 | Substrate v1.1.0 没有 ConfigMap volume | 不可用 |
| ActorTemplate 文件或 env | env 单值 ≤32 KiB、最多 32 项 | 低 | 无任意文件机制，内容进入模板元数据 | 不可用于 128 KiB 配置与 skills |
| `durable_dir` | 受镜像/卷限制 | 低 | Actor 可写，控制面无法提供只读权威副本 | 不采用 |
| `external` CSI volume | 由 CSI 决定 | 依赖 CSI | preview 能力，无只读 mount 字段，需额外供给机制 | 暂不采用 |
| `system_info` volume | 受平台投影限制 | 低 | 只允许 Actor metadata 与 trust bundle | 不可承载配置 |
| OCI image volume（多 revision） | config ≤128 KiB，skills 解包 ≤64 MiB、下载 ≤128 MiB | 首次拉取和换 `bundleDigest` 有冷启动成本 | 只读、digest 固定，内容寻址但租户模板/元数据隔离 | **推荐** |

依据是 `control-plane/internal/ateapi/ateapipb/ateapi.proto:1934-1992`、`:1775-1782`、
`:1879-1894`、`:2142-2175`、`:2242-2259` 与 `docs/agent-config-revisions.md:224-241`。
`ImageVolumeSource` 只读挂载且更换 image 会使 snapshot 失效，因此设计接受配置集合变化时冷启动。

物化与安全规则如下。

- 控制面复用 `skills.Materializer` 拉取、校验和解包 skills，再把 `config.json`、`manifest.json`
  和已校验 skill 目录打成内容寻址的内部镜像。skill 层按内容复用，config 层独立。
- **bundle 禁放凭据和 egress rules**。不得包含 registry 密码、`credentialEnv` 值、控制面 token、
  本地缓存路径或 egress 规则。`credentialRef` 是非密钥引用名，必须保留在精确 `config.json` 中
  以维持 digest；解析后的凭据只存在于控制面。egress 规则继续由集群 profile / EgressPolicy 管理。
- **skills 许可**：只重新分发许可允许的 skill；不允许再分发时激活失败，不把内容打进 bundle。
- 内部 registry 由平台运维，repository/path 按租户隔离。写凭据只给控制面，拉取凭据只给
  Substrate worker；节点缓存隔离和 worker 可达性列在 Q3。
- 一个 ActorTemplate 只新增一个 config volume/mount，避免触及 32 个 volume/mount 上限
  （`control-plane/internal/ateapi/ateapipb/ateapi.proto:1595-1599`、`:1794-1799`）。
- 派生模板复制 base 的容器、资源与 snapshot 配置，并显式设置
  `snapshotConfig.goldenSnapshotConfig.mode: GOLDEN_SNAPSHOT_MODE_DISABLED`，沿用当前 runtime 模板
  （`runtime/deploy/substrate/README.md:241-243`）。启用 golden snapshot 会为每个集合创建
  golden Actor，且该 Actor 没有 per-Actor egress policy，依赖 PostgreSQL 的 runtime 无法 ready。
  egress 继续由 profile/EgressPolicy 管理，不进入 bundle。

### 3.3 (3) 激活、派发写入与在途/新 run 边界

| 候选 | 取舍 | 结论 |
| --- | --- | --- |
| 租户 API admission 时固定 revision | 请求边界清晰，重复 `requestId` 保留首次配置；旧 queued 请求仍需保留 digest | **推荐** |
| 派发前读取当前 active | 切换快，但已返回 202 的请求会静默换配置 | 不采用 |
| 激活时立即修改 Actor | 延迟低，但会改变已 admitted/interrupted run，违反 v2 §7.3 的生效边界 | 不采用 |

**P1 是独立前置 PR**。当前 `actor.Client.Submit` 只发送三个字段
（`control-plane/internal/actor/client.go:221-222`），`InsertRequest` 也没有 revision/digest
（`control-plane/internal/store/store.go:253-260`），因此 echo 路径尚未接线。P1 需要：

1. 给 `agent_requests` 增加 pinned revision/digest（或等价引用），在 admission 事务内与请求
   插入一起写入；
2. 让 Dispatcher/Actor client 发送 v2 §7.3 的 `config:{revisionId,digest}`；
3. 保持重复 `requestId` 以首次 admission 为准，先覆盖 echo 行为。P1 是 P4/P8 和 #176 验收项
   “下一个新 submission 使用新 digest”的前置条件。

激活与派发规则如下。

- Activation 在事务外同步构建并推送目标 bundle，设置超时预算；bundle ready 后才把 revision
  置为 active。失败时保留原 active。无效 skill/凭据/许可复用
  `400 {"error":"invalid skill artifact"}` 或现有凭据错误；registry 网络或超时返回
  `503 {"error":"config bundle materialization failed"}`，可重试（Q8）。
- Admission 在同一逻辑步骤固定当时 active revision 的 `(revisionId,digest)` 到请求。激活前
  已返回 202 的请求保持旧 digest；激活后接受的请求固定新 digest。
- Dispatcher 只在 assignment 的 `mounted_digests` 包含该请求 digest 时调用 runtime；不包含则
  延后，不把旧挂载当成新配置派发。控制面 admission 可以先返回 202 并排队；runtime 的
  `POST /submissions` 只在 digest 已挂载后调用，因此 runtime admission 时目录必然可见。
- **在途 run 固定 digest**。每个 binding 的 desired mount 集合由“目标 active digest + 该
  binding 上所有非终态请求的 digest（queued/dispatching/admitted，含 interrupted）”组成。
  Actor 的 OCI image 一次性包含这些目录，因此切 image 后即使 snapshot 失效、Actor 冷启动，
  interrupted run 仍从持久化的 `config` 引用恢复旧 digest，新 run 使用新 digest。
- **竞态 fence 与回收**：admission 在 binding 锁内 pin digest；desired mount 集合变化时递增
  `config_epoch`。切换 worker 取得 lease 后读取 desired 集合和 epoch，构建/更新/恢复 Actor，
  仅当 epoch 未变时提交 `mounted_digests`，否则由 reconciler 重算。Dispatcher 再做一次
  digest ∈ mounted 的 fence。GC 只在同一把锁内确认没有非终态请求、目标 revision 或派生模板引用
  后移除 digest。shared binding 当前没有这套状态机，P4 必须新增 opt-in fence/lease；dedicated
  复用 aggregate lease。

### 3.4 (4) dedicated/shared 休眠唤醒与派生模板

| 候选 | 取舍 | 结论 |
| --- | --- | --- |
| 删除并按新模板重建 Actor | 创建路径简单，但 UID 变化，binding/harness 状态失配 | 不采用 |
| 运行中直接 `UpdateActor` | 不需要 suspend，但变更在下次 resume 生效，当前进程仍读旧卷 | 不采用 |
| suspend 后 `UpdateActor`，再 `ResumeActor` | 保持 UID，变更在 resume 生效；多 revision 允许 interrupted 继续 | **推荐** |

- **dedicated**：现有 `aggregate_bindings` 已有 state/lease，`ClaimAggregateSuspending` 明确允许
  `admitted` 且 `runtime_state='interrupted'` 的请求
  （`control-plane/queries/aggregate_bindings.sql:219-238`）。在 suspend 时更新模板、resume 后
  校验 UID/harness 与 binding 一致（`control-plane/internal/provision/provision.go:670-736`）。
  若 Actor 已处于 suspended，reconciler 在 `ResumeActor` 前先 `UpdateActor` 指向覆盖目标 digest
  和全部非终态请求 digest 的派生模板，唤醒后的新 run 使用新 digest；同一 binding 的旧
  interrupted run 因旧 digest 仍在多 revision image 中而继续有效。
- **shared**：当前没有 suspend/resume/fence/lease 状态机，shared binding 由运维按名称注册。
  P4 需要显式 opt-in（profile 或注册 flag），否则跳过物化并保持 `echo`。opt-in 后新增 shared
  config fence/lease，参考 dedicated egress 更新流程
  （`control-plane/internal/provision/maintainer.go:520-623`）：`prepare-sleep` → `SuspendActor`
  → `UpdateActor` → `ResumeActor` → probe。v2 §4.7 的 `prepare-sleep` 在所有 run 都是
  `interrupted` 时返回成功（`docs/runtime-protocol-v2.md:694`），所以只有 `running` 工作阻塞
  切换；不采用每次 run 创建 Actor，也不等待 Substrate 可变只读卷（Q1/Q2）。
- **派生模板追踪 base 漂移**：模板名由 `base template name+uid+version` 与 `bundleDigest` 的
  hash 派生（满足 DNS label 长度）。assignment 保存 base name/uid/version 与派生模板名。
  Reconciler 定期 `GetActorTemplate(base)`，base 变化时把 assignment 标为 `stale`，重新派生并
  在 fence 下切换，避免派生模板悄悄钉死旧 runtime image。
- **持久性**：控制面 DB 持久化请求 pinned digest、bundle content key、assignment
  `mounted_digests`、bundle `bundleDigest`、派生模板/base 版本和 lease；runtime 持久化
  submission 的 `config` 引用。两者都不依赖进程内存或 snapshot 保留。registry 中的不可变 bundle
  保留到无引用；控制面重启后由 reconciler 从 DB 收敛，Actor 冷启动时按 `bundleDigest` 重新拉取
  同一 image，不能依赖旧 snapshot 或节点缓存。

### 3.5 (5) 物化/digest 失败、状态机与 reconciler 收敛

| 候选 | 取舍 | 结论 |
| --- | --- | --- |
| 复用 `agent_config_revisions.status` 或 `materialized_at` | 表少，但混淆审批生命周期和部署状态 | 不采用 |
| 新增内容寻址 bundle 与 Actor assignment 记录 | 可独立重试、按 binding 收敛、保留 revision API 语义 | **推荐** |

| 记录 | 状态 | 责任 |
| --- | --- | --- |
| `config_bundles` | `pending` → `building` → `ready`；可重试失败回 `pending`，永久失败 `failed`，镜像/格式丢失 `stale` | 以 `(configDigest, sorted skill digests, schemaVersion)` 为内容 key，保存 `bundleDigest`、构建版本、租约、重试时间、脱敏错误 |
| `actor_config_assignments` | `pending` → `applying` → `ready`；409/UID/harness 漂移/base 漂移 `stale`，binding 替换 `retired` | 按 `(binding_id, actor_uid)` 保存 `mounted_digests`、目标 digest、派生模板、base uid/version、lease/fence |
| `agent_requests` | 保持现有状态机 | 增加 pinned `revisionId`/`configDigest`，供派发、fence 与 GC 使用 |

收敛规则如下。

- Reconciler 复用现有生命周期循环（`control-plane/internal/worker/reconciler.go:83-131`），为
  active revision 确保 bundle ready，为每个 binding 确保 `mounted_digests` 覆盖目标和非终态
  请求 digest，并检查 base template 漂移。写操作使用租约和指数退避，单个失败不阻塞其他 Agent。
- `actor.Client.Submit` 目前把所有非 202 压成 `"actor admission returned %d"`
  （`control-plane/internal/actor/client.go:237-247`）。实现时必须保留 typed
  `409 {"error":"config mismatch"}`。收到 409 时把 assignment 标为 `stale`，重新核对 bundle
  与挂载；内容一致则重挂载，不一致则重建，不得归档 revision 或降级为 `echo`。
- 配置镜像缺失/损坏时，`verify` runtime 按 v2 冻结错误返回 409 并记录原因；控制面限制重试
  次数，不把 `/readyz` 作为配置完整性探针。
- 暂时性 registry/网络/容量失败保持请求 `queued`，但设最大等待年龄；永久 bundle `failed`
  后让请求进入 `failed`，使用独立错误码（Q9）。dedicated 首次 provision 失败仍沿用现有 503、
  不创建 `agent_request` 的语义（`docs/dedicated-actors.md:188-192`）。
- GC 保留被任何非终态请求、目标 revision 或派生模板引用的 bundle/digest；删除 ActorTemplate
  会连带删除 golden actor/tag（`control-plane/internal/ateapi/ateapipb/ateapi.proto:303-307`），
  因此绝不删除 operator base template，只删除不再被引用的派生模板。

### 3.6 (6) 第三方忽略新字段、降级与 `echo` → `verify`

| Runtime 声明 | 控制面行为 | Runtime 行为 |
| --- | --- | --- |
| `configRevision` 缺失或 `false` | 可不物化、可不发 `config` | 忽略未知字段，不记录 `config` |
| `"echo"` | 发送 pin 后的 `config` 引用，可记录审计 | 持久化并回显，不比较 digest，不返回 409 |
| `"verify"` | 先确保目标 digest 已挂载再派发 | dedup 后、insert 前校验 digest；不一致返回 409 |

- P0b 的 custom-runtime 契约必须写明 `VELA_CONFIG_DIR`（默认 `/run/vela/config`）、manifest
  schema、多 revision 目录、仅比较 digest、缺失/损坏返回 409、`/readyz` 不因配置缺失失败。
- `VELA_CONFIG_DIR` 让黑盒 TCK 能注入匹配和不匹配的配置夹具，不需要在镜像里硬编码挂载路径。
- 第三方 runtime 对 `tenantId`/`agentId` 和配置目录保持 additive 兼容；未实现 `verify` 或
  `submissionIdentity` 时不得声明对应能力。
- `echo` → `verify` 只在读取、SHA-256、409、重复 `requestId`、重启/挂起恢复和 TCK 全部通过后
  翻转。`verify` 只比较 digest；重复 `requestId` 命中时直接返回原 submission，不读挂载比较。
- **Pi 顺序**：`runtime/src/runtime.ts:910-953` 把 dedup lookup 和 `conversation.admit` 放在同一 commit。
  实现必须先查 dedup，命中即返回；未命中才校验 digest，再执行 insert，三者保持同一事务边界。
  OpenAI Agents 和 Python adapter 也遵循 dedup → verify → insert。

### 3.7 (7) #185、#186、#188 在该通道中的适用性

| Issue | 字段 | 通道与频率 | 推荐 |
| --- | --- | --- | --- |
| #185 工具策略 | `toolConfig` ≤16 KiB、`approvalConfig` ≤8 KiB | 随 revision 进入 bundle，低频 | admission 时冻结；`VELA_APPROVAL_TOOLS` 只做并集收紧；实测后声明 `toolPolicy` |
| #186 单次 run 预算 | `modelParams` ≤16 KiB | 基线随 bundle；每请求下调高频且小 | 基线放 bundle；每请求上限另设 additive 字段；单价表放平台/共享版本化层 |
| #188 模型路由 | `modelParams` 中的模型别名 | 别名随 revision；租户路由表高频 | 别名放 bundle，由 AgentGateway/控制面解析为具体 provider/model；不把具体路由随 submission 下发，不触发 v2 §7.3 冲突（Q11） |

- #185 的字段已在 revision schema 中（`docs/agent-config-revisions.md:77-108`、
  `control-plane/internal/domain/config.go:22-36`），随 `config.digest` 固定，回滚 revision 即回滚策略。
- #186 的 revision 基线 `runBudget` 放 `modelParams`；每请求下调上限是小字段但高频，必须另设
  additive 字段并单独评审。子 Agent 用量计入父 run；单价表跨 Agent 共享，放平台/共享版本化层。
- #188 的租户白名单与路由表留在控制面/AgentGateway，控制面在 admission 检查别名是否被租户允许。
  runtime 只读取中性别名，具体 provider/model 不经 submission 或 config wire 传输。

### 3.8 (8) ≤500 行 PR 拆分与对应 TCK

先独立交付 #184，再交付 #176。P0a 合入后才做 P9/P10；P0b 合入后才做 P1–P8。P0a/P0b 是
未来的规格 PR，不修改本 PR 的冻结条款。

| 顺序 | PR | 内容 | 重点验证 |
| --- | --- | --- | --- |
| 1 | P0a（#184 spec） | v2 additive 说明、`custom-runtimes`、recovery X1、部署文档；`tenantId`/`agentId`、`submissionIdentity`、旧记录行为 | 规格评审，不改冻结语义 |
| 2 | P9（#184 control plane） | 从 pinned binding 派生身份并发送；断言与请求一致 | shared/dedicated、重复请求、`/input` 不覆盖 |
| 3 | P10a/b/c（#184 runtime） | Pi、OpenAI Agents、Python SDK/LangGraph 分别持久化身份并用于工具键；按 adapter 拆 ≤500 行 | 重启/重放稳定、旧记录 env/none、两 dedicated Agent 共用模板 |
| 4 | P10d（#184 收尾） | `submissionIdentity` 能力翻转、TCK、文档与部署说明 | 能力实测、兼容降级 |
| 5 | P0b（#176 spec） | `VELA_CONFIG_DIR`、manifest、多 revision 目录、digest-only verify、custom-runtime 契约 | 规格评审 |
| 6 | P1（前置接线） | `agent_requests` pin revision/digest；Dispatcher/Actor client 发送 `config`；先覆盖 echo | 新/旧请求边界、重复 `requestId` |
| 7 | P2a/P2b | 内容寻址 schema/builder/manifest；registry push、GC、同步激活超时与失败 | 字节/digest、skills 许可、无凭据、重试 |
| 8 | P3a/P3b | ate-api 模板/`UpdateActor` 封装、派生模板与 base 漂移；dedicated 多 revision assignment/reconciler | UID 不变、base 漂移 stale、冷启动 |
| 9 | P4a/P4b | shared opt-in fence/lease/切换；Dispatcher typed 409、重试、GC | 竞态 fence、只有 running 阻塞、interrupted 保留旧 digest |
| 10 | P5/P6/P7 | Pi、OpenAI Agents、Python SDK/LangGraph 读取与校验；Pi 先 dedup 再 verify 再 insert | 精确字节、409、重启恢复、echo 保持 |
| 11 | P8 | 三个内置 adapter 升 `verify`、能力矩阵与 TCK | 全量 TCK、诚实声明 |

表中斜杠分隔的编号表示独立 PR；任何实现 PR 超过 500 changed lines 时继续按 adapter 或模块拆分。

TCK 至少覆盖以下行为。

- 新 admission digest 一致返回 202 并回显 `config`；不一致返回精确
  `409 {"error":"config mismatch"}`；同一 canonical 字节的不同 revision 不报错。
- 重复 `requestId` 在配置切换后返回原 submission，不比较、不覆盖、不返回 409。
- **interrupted → activate 新 revision → suspend/wake**：旧 run 恢复旧 digest，新 run 使用新
  digest；进程重启和 snapshot 失效后的冷启动也保持相同结果。
- 缺失/损坏/不可读配置目录返回 409 且 `/readyz` 保持健康；Pi 的 dedup、verify、insert 顺序可测。
- #184 新 submission 身份跨重启/重放稳定；`/input` 不覆盖；旧记录恢复走 env/none；两个
  dedicated Agent 共用 base template 时生成不同工具键。
- 现有 `tck/test/fields.test.mjs:111-217` 的 verify 分支使用假 digest，需改成由夹具提供真实
  `config.json` 与 digest。黑盒 TCK 无法检查 Substrate ActorTemplate、lease 或冷启动，需控制面
  集成测试和实验室用例补充。

## 4. 限制与未决冲突

- **#184/#176 都需要 additive 规格 PR**。本 PR 不改 `docs/runtime-protocol-v2.md` 冻结条款，也不
  修改 `docs/custom-runtimes.md`；P0a/P0b 是后续独立规格 PR。
- **#188 的冲突按别名方案收敛**。具体 provider/model 随 submission 下发与 v2 §7.3 冲突，推荐
  保留别名并在 AgentGateway/控制面解析，等待 Q11 确认。
- **Substrate v1.1.0 限制**。无 ConfigMap、无 per-Actor env、无 `UpdateActorTemplate`，image
  volume 变更会使 snapshot 失效，模板最多 32 个 volume/mount，派生模板需显式关闭 golden snapshot。
- **shared Actor 当前无状态机/lease**。必须 opt-in 并新增 fence/lease；未 opt-in 时保持 echo。
- **内部 registry 依赖**。配置镜像构建、推送、worker 拉取、租户仓库隔离、节点缓存隔离和 skill
  许可需要基础设施与运营拍板。
- **TCK 边界**。黑盒 TCK 只验证 runtime wire 行为，不能验证 Substrate 模板、lease、竞态 fence
  或冷启动；这些由控制面集成测试与实验室测试覆盖。
- **本次未运行模块测试**。本 PR 仅改 Markdown，不触碰 Go、TypeScript 或 Python 代码。

## 5. 待拍板 Q&A

1. shared Actor 切换采用多 revision bundle + `prepare-sleep`/`SuspendActor`/`UpdateActor`/
   `ResumeActor`/probe，只有 `running` 阻塞，是否批准？是否只允许 opt-in shared？
2. 是否允许控制面在 profile/注册 opt-in 下克隆运维模板并派生新模板？未 opt-in 时保持 `echo`，
   派生模板按 base name/uid/version + `bundleDigest` 命名并由 reconciler 检测漂移。
3. 内部 registry 是否采用平台拥有的 in-cluster registry、按租户 repository path、控制面写凭据/
   worker 拉取凭据分离？不允许再分发的 skill 是否在激活时直接失败？
4. #184 身份来源冲突与半对字段时，是否确认请求优先并告警一次、仅一个字段时 400 且不与 env
   拼接，P10 后弃用 env？
5. 是否新增实测 `features.submissionIdentity`，并让控制面对 dedicated Agent 的工具幂等要求该
   capability，或先告警降级？
6. manifest 中的 tenant/agent 是否启用为候选交叉检查？若启用，是否只在 manifest 与 submission
   同时存在且不一致时返回 409？
7. 配置镜像缺失/损坏时是否固定返回 `409 {"error":"config mismatch"}`、记录原因且不失败
   `/readyz`，由控制面限制重试？
8. Activation 是否同步构建并推送、设可配置超时、bundle ready 后才 active？无效/许可失败用 4xx，
   registry 网络/超时用 503，是否确认？
9. 暂时性失败是否保持 `queued` 到有界最大年龄，永久 bundle `failed` 后转 `failed` 并使用独立
   错误码？最大年龄和错误码待定。
10. 是否允许 `echo` runtime 激活 revision，并在后续提供只读的 verified-delivery 标记？
11. #188 是否确认只把模型别名放入 bundle，由 AgentGateway/控制面解析，不修改 v2 §7.3？
12. 是否确认交付顺序为 #184 先（P0a → P9 → P10），再 #176（P0b → P1 → P2–P8），并将 P0a/P0b
    拆成两个独立规格 PR？
