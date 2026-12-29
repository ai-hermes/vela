# Control-plane → Actor 配置与身份下发设计（#176 / #184）

状态为 **设计草案，待跨模型 review 与人工拍板**。本 PR 只新增设计文档，不写代码，不修订
v1/v2 冻结条款，不扩展到 #177。

本文统一设计两条控制面到 Actor 的下发路径。

- #176 覆盖 `AgentConfigRevision` 的规范化配置、skills 与 `configRevision:"verify"`。
- #184 覆盖用于工具幂等键的 tenant/agent 身份下发。

规范优先级以 `docs/runtime-protocol-v2.md` §7.3 为准。配置内容由控制面在 Actor 侧物化，
不经协议传输。runtime 能获知已物化 digest 时必须校验，不一致返回
`409 {"error":"config mismatch"}`。重复 `requestId` 先返回原 submission，不比较也不覆盖配置。
runtime 不调用控制面，能力只声明已实测行为。

## 0. 结论摘要

推荐方案由两部分组成。

1. **Actor 侧内容物化**。控制面把某个 revision 的精确 JCS 规范化字节、manifest 和已校验
   skills 打成不可变配置镜像，通过 Substrate 的 digest 固定只读 OCI image volume 挂载到
   `/run/vela/config`。配置内容不进入 wire。
2. **submission 小字段**。控制面在 `POST /submissions` 继续携带 v2 §7.3 的
   `config:{revisionId,digest}`，并按 #184 增量携带可选 `tenantId`、`agentId`。runtime 以
   请求字段作为新 admission 的身份，持久化到 submission，恢复和重放使用首次 admission 的值。

关键边界如下。

- 控制面在租户 API 准入时把当时的 active revision 固定到请求。激活只影响之后的新请求，
  已 admitted、queued 或 interrupted 的请求保持原 revision。
- Dispatcher 只在该 revision 的配置镜像和 Actor 挂载都就绪后调用 `POST /submissions`。
- 共享 Actor 切换需要排空旧 revision 的工作，再走 `prepare-sleep` → `suspend` →
  `UpdateActor` → `resume` → probe。专用 Actor 在休眠唤醒或空闲切换时更新模板。
- 配置物化状态和 Actor 挂载状态使用独立记录，不污染 revision 的
  `draft|pending_approval|active|rejected|archived` 生命周期。
- runtime 的 `configRevision` 保持 `echo`，直到读取、校验、重启和 TCK 全部实测通过后，
  在独立 PR 升为 `verify`。

需要报告的规范冲突来自 #188。该 issue 提出把控制面解析出的具体 provider/model 路由随
submission 下发。
v2 §7.3 明确模型参数属于配置内容，由控制面在 Actor 侧物化，不经协议传输
（`docs/runtime-protocol-v2.md:644-645`）。本设计不替 #188 选择解释，相关问题列在 §5 Q10。

## 1. 现状与硬约束

| 事实 | 依据 | 对设计的约束 |
| --- | --- | --- |
| v2 已冻结，只允许 additive 变更，未知字段由消费方忽略 | `docs/runtime-protocol-v2.md:1-3`、`:114-123` | `tenantId`/`agentId` 只能作为可选新增字段，旧 runtime 必须能继续工作 |
| §7.3 只传 `{revisionId,digest}`，内容在 Actor 侧物化 | `docs/runtime-protocol-v2.md:636-652` | 不能新增上传配置内容的 endpoint 或 wire 字段 |
| digest 不一致返回 `409 {"error":"config mismatch"}`，重复 `requestId` 不比较 | `docs/runtime-protocol-v2.md:646-652`、`:887-889` | runtime 校验必须先于新 admission，重复 `requestId` 去重必须先于校验 |
| 能力必须反映实测行为 | `docs/runtime-protocol-v2.md:670-680`、`docs/custom-runtimes.md:28-30` | `verify` 只能在读取、比较、409、重启用例全部通过后声明 |
| runtime 不调用控制面，凭据属于 Vela | `docs/runtime-protocol-v2.md:68-73`、`docs/custom-runtimes.md:25-34` | Actor 只读本地挂载，不能回调控制面，也不能拿到 registry 或控制面凭据 |
| revision 的权威内容是 JCS 规范化字节，总量 ≤128 KiB | `docs/agent-config-revisions.md:72-108`、`control-plane/internal/domain/config.go:22-36`、`:735-826` | 配置镜像里的 `config.json` 必须逐字节等于 `canonical_config` |
| skills 在激活时拉取、校验并受大小与 SSRF 限制 | `docs/agent-config-revisions.md:144-241` | 控制面复用现有 `skills.Materializer`，Actor 不直接拉 skill |
| shared 每个 Agent 一个 Actor，dedicated 每个 `(tenant,agent,aggregate)` 一个 Actor | `docs/dedicated-actors.md:11-23`、`:84-130` | 两类 Actor 的挂载切换策略不同 |
| dedicated binding 不可变，generation 变更产生新 binding 与新 UID | `docs/dedicated-actors.md:137-168`、`control-plane/migrations/011_dedicated_phase3.sql:1-24` | 挂载状态必须按 `(binding_id, actor_uid)` 记录，不能只按 Actor 名 |
| `adapterTemplates` 按 adapter 选一个共享模板 | `control-plane/internal/actor/resolver.go:36-65`、`:253-269` | 同一 adapter 下多个 dedicated Agent 共用模板，静态 tenant/agent env 必然不可靠 |
| Substrate v1.1.0 无 ConfigMap，无 Actor 级 env 覆盖，无 `UpdateActorTemplate` | `control-plane/internal/ateapi/ateapipb/ateapi.proto:24-45`、`:291-307`、`:1879-1894`、`:2471-2494` | 配置只能通过模板级 volume 或新建模板传递 |
| Substrate 的 image volume 只读、必须 digest 固定，换镜像会使 snapshot 失效 | `control-plane/internal/ateapi/ateapipb/ateapi.proto:1934-1992` | image volume 是当前唯一可承载任意只读内容的通道，切换可能冷启动 |
| 当前三个内置 adapter 都声明 `configRevision:"echo"`，只持久化不校验 | `runtime/src/protocol.ts:101-117`、`runtime/src/runtime.ts:910-953`、`runtime/src/adapters/openai-agents/adapter.ts:2485-2529`、`sdk/python/vela_langgraph_adapter/adapter.py:404-455` | 需要新增读取与校验实现，不能提前改能力 |
| 当前工具幂等身份只来自 `VELA_TENANT_ID`/`VELA_AGENT_ID` | `runtime/src/tool-context.ts:26-55`、`sdk/python/vela_langgraph_adapter/tool_context.py:28-51`、`docs/runtime-recovery-semantics.md:137-164` | #184 需要把请求身份持久化到 submission，并保留 env 兜底 |

## 2. 统一通道

```text
tenant API admission
  -> pin active revision (revisionId, digest) to agent_request
  -> config bundle builder
       canonical config.json + manifest.json + verified skills
       -> internal registry image digest
  -> ActorTemplate image volume mounted read-only at /run/vela/config
  -> dispatcher POST /submissions
       {requestId, prompt, aggregateId, config:{revisionId,digest},
        tenantId, agentId}
  -> runtime: requestId dedup -> verify config.json SHA-256 -> execute
```

### 2.1 配置镜像布局

```text
/run/vela/config/
  config.json
  manifest.json
  skills/
    <skill-name>/
      ...
```

`manifest.json` 至少包含以下字段。

```json
{
  "schemaVersion": 1,
  "revisionId": "rev_01H...",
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

两个 digest 必须明确区分。

- `config.digest` 是 v2 §7.3 定义的配置对象 JCS 字节 SHA-256，只覆盖 `config.json`。
- `bundleDigest` 是 OCI image digest，由控制面保存并固定到 ActorTemplate，覆盖
  `config.json`、`manifest.json` 与全部 skills 内容。它不进入 v2 wire。

Runtime 在 `verify` 模式下读取 `/run/vela/config/config.json` 的精确字节，计算 SHA-256，
与 manifest 的 `configDigest` 比较，并在每次新 admission 与 submission 的 `config.digest`
比较；同时确认 manifest 的 `revisionId` 与 submission 的 `config.revisionId` 一致。
Runtime 在启动、恢复或重新挂载后解析 manifest 并缓存本地 digest，读取或校验失败时不得
把它当作已验证配置或静默降级为 `echo`；携带 `config` 的新 admission 必须按 Q6 fail-closed。
新 admission 通过校验后，adapter 从同一份已校验的 `config.json` 取得该 run 的配置；重复
`requestId` 命中时直接返回原 submission，不读取当前挂载做比较。
镜像里不得出现控制面凭据、registry 密码、本地缓存路径或控制面 token。

## 3. 逐项设计

### 3.1 (1) submission 增量字段与 Actor 物化身份

| 候选 | 取舍 | 结论 |
| --- | --- | --- |
| A. submission 增加可选 `tenantId`、`agentId` | 控制面天然知道请求身份，shared 与 dedicated 统一，恢复时随 submission 持久化。协议需要一次 additive 变更 | **推荐** |
| B. 身份写进 ActorTemplate env 或配置镜像 | 不需要协议变更，但 dedicated 多 Agent 共用 adapter 模板时无法给出正确静态值，且换 binding 要重建模板 | 不采用 |
| C. 仅把身份放进配置镜像 | 身份不属于 revision 内容，会让 `config.digest` 随 binding 变化，也不能解决无 active revision 的场景 | 不采用 |

推荐行为如下。

- 字段定义为可选的 `tenantId`（非空字符串，≤128 字节，沿用租户 ID 的现有边界）和
  `agentId`（规范小写 UUID）。两者必须成对出现；runtime 按收到的字符串原样持久化，不做
  大小写、空白或别名归一化。控制面现有租户边界见
  `control-plane/internal/store/registry.go:38-40`，Agent ID 类型见
  `control-plane/internal/domain/domain.go:14-18`。
- 控制面在 shared 和 dedicated 两条路径都从已认证请求及 pinned binding 填入 `tenantId`、
  `agentId`，始终成对出现。现有 `domain.Request` 已持有这两个字段
  （`control-plane/internal/domain/domain.go:14-29`）。
- Runtime 对新 admission 优先使用请求里的身份，并把它与 submission 一起持久化。重启、
  崩溃恢复和重放读取首次持久化值，不从进程环境重新取。
- 请求字段缺失时回退到 `VELA_TENANT_ID`、`VELA_AGENT_ID`，保持旧部署兼容。请求只出现一个
  字段时不与 env 拼接，忽略请求身份并回退到完整的 env 对，记录一次告警。
- 请求身份与环境变量同时存在且不同，推荐请求优先并记录一次告警。该选择避免 operator 误配
  静态模板导致所有工具键错误，也不引入 v2 尚未定义的新 409。是否改为 fail-closed 列在 Q4。
- 重复 `requestId` 先按 runtime 现有去重返回原 submission，不比较、不覆盖身份和配置。
  控制面重复请求沿用现有 `(tenant, agent, requestId)` 去重与 prompt/aggregate conflict 语义，
  保留首次 pinned 身份和 revision。
- 不新增 `GET /submissions/:id` 身份回显。控制面已经持有权威值，保持 wire 最小。

shared 与 dedicated 的差异如下。

- shared 每个 Agent 一个 Actor，静态 env 在 operator 正确配置时可以工作，但代码不强制身份
  与 Actor 一致。控制面仍下发请求身份，用来消除配置漂移，并统一测试路径。
- dedicated 的 base template 由 `adapterTemplates[harnessAdapter]` 选择，同一 adapter 下
  所有租户和 Agent 共用模板（`control-plane/internal/actor/resolver.go:43-64`）。
  `CreateActorRequest` 没有 per-Actor env override
  （`control-plane/internal/ateapi/ateapipb/ateapi.proto:2471-2477`），因此请求级
  身份是唯一不依赖模板重建的通用方案。

Python SDK 与第三方 runtime 的落点如下。

- Python SDK 在 `SubmitRequest` 增加可选身份字段，`parse_submit_request` 解析后由
  `RuntimeServer` 传给 adapter。现有 SDK 已忽略未知顶层字段
  （`sdk/python/vela_runtime_sdk/protocol.py:590-615`），旧 SDK 对接新控制面不会因新增字段
  报错。
- LangGraph、Pi 和 OpenAI Agents 在创建 submission 记录时保存身份。工具上下文优先取该
  submission 的身份，env 只作缺省值。
- 第三方 runtime 可以不实现这两个字段。按 v2 §2 忽略未知字段后，它继续使用 env 或省略
  工具键，不应伪称支持。是否需要新增 capability 见 Q5。

### 3.2 (2) ConfigMap、Volume 与 Substrate 模板文件

| 候选 | 体积 | 延迟 | 隔离与可写性 | 结论 |
| --- | --- | --- | --- | --- |
| ConfigMap | 无原生支持 | 无 | Substrate v1.1.0 没有 ConfigMap volume | 不可用 |
| ActorTemplate 文件或 env | env 单值 ≤32 KiB、最多 32 项 | 低 | 无任意文件机制，内容进入模板元数据 | 不可用于 128 KiB 配置与 skills |
| `durable_dir` | 受镜像/卷限制 | 低 | Actor 可写，控制面无法提供只读权威副本 | 不采用 |
| `external` CSI volume | 由 CSI 决定 | 依赖 CSI | preview 能力，无只读 mount 字段，需额外供给机制 | 暂不采用 |
| `system_info` volume | 受平台投影限制 | 低 | 只允许 Actor metadata 与 trust bundle | 不可承载配置 |
| OCI image volume | config ≤128 KiB，skills 解包 ≤64 MiB、下载 ≤128 MiB | 首次拉取和换 digest 有冷启动成本 | 只读、digest 固定、按 ActorTemplate 隔离 | **推荐** |

依据是 `control-plane/internal/ateapi/ateapipb/ateapi.proto:1934-1992`、`:2142-2175`、
`:2242-2259` 与
`docs/agent-config-revisions.md:224-241`。`ImageVolumeSource` 明确说明只读挂载和更换
image 会使 snapshot 失效，因此本方案接受配置切换时可能冷启动。

物化与 skills 凭据处理如下。

- 控制面复用现有 `skills.Materializer` 拉取、校验和解包 skills。私有 registry 的
  `credentialRef` 仅是非密钥引用名，解析后的 registry 凭据只在控制面使用；`config.json`
  必须保留原始 `credentialRef` 字段以维持 digest，但凭据值、控制面 token 和缓存路径不进入
  配置镜像、ActorTemplate、日志或 Actor 环境。
- 控制面把已校验的 skill 目录、`config.json` 和 `manifest.json` 打成内部镜像并推送到
  内部 registry。skill 层按内容复用，config 层单独成层，prompt/instructions 变化时不重推
  全部 skills。
- 配置镜像按 `(tenant, agent, revision)` 构建一次，可被该 revision 的多个 dedicated
  Actor 复用。shared Actor 只挂载当前 assignment 的镜像。
- Actor 只读访问 `/run/vela/config`。runtime 不向 registry 发起拉取，也不向控制面请求
  skill 或配置。
- ActorTemplate 最多 32 个 volume 与 32 个 mount
  （`control-plane/internal/ateapi/ateapipb/ateapi.proto:1595-1599`、`:1794-1799`）。
  base template 需要预留一个 volume/mount。已经达到上限的模板需要人工调整。
- 派生模板复制 base 的容器、资源、snapshot 与 egress 配置，只追加或替换 config volume；
  显式设置 `snapshotConfig.goldenSnapshotConfig.mode: DISABLED`，沿用当前 runtime 模板
  （`runtime/deploy/substrate/README.md:241-243`）。启用 golden snapshot 会为每个 revision
  额外创建 golden Actor，且该 Actor 没有 per-Actor egress policy，依赖 PostgreSQL 的 runtime
  无法完成 readiness。因此换 digest 的首次 resume 需要接受冷启动和镜像拉取延迟。

内部 registry 的归属、Substrate worker 拉取权限、租户仓库隔离和节点镜像缓存隔离未在
Substrate v1.1.0 的 ActorTemplate 中定义，列在 Q3。

### 3.3 (3) 激活与派发写入，区分在途和新 run

推荐把“内容就绪”和“Actor 挂载就绪”分开，并把配置边界固定在控制面 admission。

| 候选 | 取舍 | 结论 |
| --- | --- | --- |
| 租户 API admission 时固定 revision | 请求边界清晰，重复 `requestId` 自然保留首次配置。旧 revision 的 queued 请求需先排空，可能延迟切换 | **推荐** |
| 派发前读取当前 active | 切换更快，队列中请求自动用新配置。激活前已返回 202 的请求会静默改变配置，shared Actor 混合队列更难处理 | 不采用 |
| 激活时立即修改 Actor | 延迟最低。会改变已 admitted 或 interrupted 的 run，违反 v2 §7.3 的生效边界 | 不采用 |

1. **Activation**。沿用当前语义，控制面在激活事务前拉取并校验 skills
   （`control-plane/internal/api/revisions.go:360-379`、`docs/agent-config-revisions.md:148-162`），
   再构建并推送配置镜像。镜像就绪后才把 revision 置为 `active`。失败时保留原 active
   revision，不创建新的不可用 active。
2. **Admission**。租户 `POST /v1/agents/:agentId/requests` 在同一逻辑步骤中固定当时的
   active revision `(revisionId,digest,bundleDigest)` 到 `agent_requests`。控制面当前在
   `store.CreateRequest*` 内完成幂等与插入（`control-plane/internal/store/store.go:193-295`、
   `:302-425`），新字段应在这里原子写入。
3. **Dispatch**。Dispatcher 只读取请求上已固定的 revision，不重新读取当前 active。只有
   配置镜像 `ready` 且对应 Actor assignment `ready` 时才调用 `runtime.Submit`
   （当前调用点 `control-plane/internal/worker/dispatcher.go:246-273`）。
4. **Duplicate**。重复 `requestId` 直接返回首次请求，不重新固定 revision。即使 active
   已变化，也不比较或覆盖配置。

这一定义让“新 run”有明确边界。租户 API 在激活前接受并返回 `202` 的请求属于旧 revision，
激活后接受的请求属于新 revision。Runtime 已经 admitted 的 submission，包括 `interrupted`
等待审批或事件的 run，保持首次 admission 的配置，不能因为 Actor 后续换模板而改变。

shared Actor 的切换流程如下。

- 先继续派发当前 Actor 上 pinned 到旧 revision 的 queued 请求，并等待旧 revision 的
  nonterminal submission 全部结束。`prepare-sleep` 在存在 `interrupted` pending 时仍可能
  返回 200（`docs/runtime-protocol-v2.md:694`），所以不能只靠 `prepare-sleep` 判断旧 run
  已排空。
- 无旧 revision 的 queued、admitted 或 pending 工作后，阻止新 revision 派发，调用
  `POST /prepare-sleep`，再调用 `SuspendActor`。
- 创建指向新配置镜像的新不可变 ActorTemplate，用 `UpdateActor` 重指向 Actor，再
  `ResumeActor`。Substrate 说明 Actor UID 保持不变，新模板在下次 resume 生效
  （`control-plane/internal/ateapi/ateapipb/ateapi.proto:626-640`、
  `runtime/deploy/substrate/README.md:343-356`）。
- `ResumeActor` 后 probe UID 与 harness，再允许新 revision 的请求派发。

Actor 重指向派生模板后，后续运维 base template 的更新不会自动传播，需要显式重新派生和切换。
该流程会等待长 pending 的旧 run，因此 shared Actor 的配置激活可能长时间无法完成切换。
这是可用性限制，替代方案列在 Q1。

dedicated Actor 不需要等待同一 Agent 的其他 aggregate，切换范围更窄。它可以在下一次
resume 前更新模板，或在不影响该 aggregate 的 in-flight run 时排空后 suspend/update/resume。

当前 dedicated 首个请求先 `EnsureAggregateBinding` 再创建 `agent_request`
（`control-plane/internal/api/api.go:522-575`）。实现时需要在 provision 前解析一次 active
revision，并把这个 revision 同时传给 provisioner 和请求插入，避免激活竞态导致 Actor 与
请求固定到不同 revision。

### 3.4 (4) dedicated 休眠唤醒如何取得新 revision

| 候选 | 取舍 | 结论 |
| --- | --- | --- |
| 删除并按新模板重建 Actor | 创建路径简单。Actor UID 变化，binding 与 harness 状态失配 | 不采用 |
| 在运行中的 Actor 上直接 `UpdateActor` | 不需要 suspend。Substrate 说明变更在下次 resume 生效，当前进程仍读旧卷 | 不采用 |
| suspend 后 `UpdateActor`，再 `ResumeActor` | 保持 UID，变更在 resume 生效。image 变更可能冷启动 | **推荐** |

1. 新请求到达时，控制面先固定其 revision，并检查 aggregate 当前 binding 的 assignment。
   同一 aggregate 有旧 revision 的 queued 请求时先服务旧请求，再切换新 revision。
2. 若 Actor 已 suspend 且 assignment 的 `bundleDigest` 等于目标 revision，直接
   `ResumeActor`、校验 UID/harness、派发。
3. 若 Actor 已 suspend 且 bundle 不同，创建或复用指向目标配置镜像的新 ActorTemplate，
   在 Actor 仍为 `SUSPENDED` 时调用 `UpdateActor`，再 `ResumeActor`。`UpdateActor` 需要
   metadata version 与 UID 前置条件
   （`control-plane/internal/ateapi/ateapipb/ateapi.proto:2479-2494`）。
4. 若 Actor 仍为 active 且没有该 aggregate 的 nonterminal 工作，先 `prepare-sleep` 和
   `SuspendActor`，再执行第 3 步。存在工作时不改模板，旧 revision 请求完成，新 revision
   请求等待。
5. `ResumeActor` 后校验返回 UID 与 binding 的 `actor_uid` 一致，probe 的 UID/harness 与
   binding 一致，再标记 assignment `ready`。这与现有 resume 路径一致
   （`control-plane/internal/provision/provision.go:670-736`）。
6. Actor 丢失、UID 漂移或 generation reset 时，旧 binding 失效并创建新 binding。新 Actor
   直接用目标 revision 的模板创建，不复用旧 UID 或旧 assignment
   （`docs/dedicated-actors.md:276-317`）。

换 image volume 会使 snapshot 失效，首次唤醒可能冷启动并拉取配置镜像。相同
`bundleDigest` 不重建模板，保留 warm snapshot。配置是否生效必须用真实 submission 的
`verify` 结果和工具幂等键验证，不能只看 `/readyz`。

实现需要给 `provision.AteAPI` 与 `internal/ateapi.Client` 增加 `GetActorTemplate`、
`CreateActorTemplate` 与 `UpdateActor`。当前接口没有这些方法
（`control-plane/internal/provision/provision.go:37-47`）。

### 3.5 (5) 物化与 digest 失败、状态机和 reconciler 收敛

| 候选 | 取舍 | 结论 |
| --- | --- | --- |
| 复用 `agent_config_revisions.status` 或 `materialized_at` | 表更少。会把 revision 审批/生命周期与部署状态混在一起，无法表示每个 Actor 的挂载状态 | 不采用 |
| 新增 bundle 记录和 assignment 记录 | schema 与 reconciler 更多。可独立重试、按 Actor 收敛、保留 revision API 语义 | **推荐** |

`agent_config_revisions.status` 已有固定 API 生命周期，`materialized_at` 表示 skill
拉取校验，语义不同（`control-plane/migrations/018_agent_config_revisions.sql:14-51`）。

| 记录 | 状态 | 责任 |
| --- | --- | --- |
| `config_bundles` | `pending` → `building` → `ready`。可重试失败回到 `pending`，永久失败为 `failed`，格式升级或镜像丢失为 `stale` | 保存 revision、`configDigest`、`bundleDigest`、构建版本、租约、重试时间和脱敏错误 |
| `actor_config_assignments` | `pending` → `applying` → `ready`。UID/harness 漂移或 runtime 返回 mismatch 时为 `stale`，binding 替换为 `retired` | 按 `(binding_id, actor_uid)` 保存当前 revision、`bundleDigest`、模板名、租约和错误 |
| `agent_requests` | 保持现有状态机 | 新增 pinned revision、digest 与 bundle 引用，供 dispatch 和 GC 使用 |

初始配置镜像在 activation 事务前构建并校验。Reconciler 处理 active revision 后续的镜像
丢失、格式升级、永久失败重试和 Actor assignment 收敛，不改变首次激活的同步语义。

收敛规则如下。

- Reconciler 复用现有生命周期循环（`control-plane/internal/worker/reconciler.go:83-131`），
  为每个 Agent 的 active revision 确保 bundle ready，为每个 binding 确保 desired
  assignment ready。所有写操作使用租约和指数退避，单个失败不阻塞其他 Agent。
- Dispatcher 在 bundle 或 assignment 未 ready 时不调用 runtime，只延后请求。现有
  `recordError` 对所有 admission 错误统一重试并在上限后 failed
  （`control-plane/internal/worker/dispatcher.go:394-436`），需要新增独立的配置错误分类。
- `actor.Client.Submit` 当前把所有非 202 压成 `"actor admission returned %d"`
  （`control-plane/internal/actor/client.go:221-247`）。实现时必须解析并保留
  `409 {"error":"config mismatch"}` 为 typed error。
- Runtime 返回 `config mismatch` 时，控制面把 assignment 标记 `stale`，触发重新校验或
  重建 bundle；若 bundle 内容与记录一致则只重新挂载，再重试请求。不得归档 revision，
  不得降级为 `echo`，不得把请求直接标记成功。
- 配置镜像缺失或损坏时，`verify` runtime 必须 fail-closed。推荐仍返回
  `409 {"error":"config mismatch"}`，因为这是 v2 已冻结的确定性错误，避免执行未知配置。
  是否允许其他状态码列在 Q6。
- 已有 `agent_request` 的派发阶段，暂时性 registry、网络或容量失败保持请求 queued，并由
  reconciler 重试。dedicated 首次 provision 失败继续沿用现有 503、不创建 `agent_request`
  的语义（`docs/dedicated-actors.md:188-192`）。永久性错误（例如不可恢复的 skill 缺失、
  bundle 校验失败）在 bundle 进入 `failed` 后让等待中的请求失败，并暴露明确错误。具体
  策略列在 Q8。
- GC 保留被任何 nonterminal 请求或当前 assignment 引用的 bundle，以及仍被 Actor 引用的
  派生模板。删除 ActorTemplate 会连带删除其 golden actor 与 tag
  （`control-plane/internal/ateapi/ateapipb/ateapi.proto:303-307`），因此不得删除 operator
  的 base template。

### 3.6 (6) 第三方忽略新字段、降级与 `echo` → `verify`

| Runtime 声明 | 控制面行为 | Runtime 行为 |
| --- | --- | --- |
| `configRevision` 缺失或 `false` | 可不物化、可不发 `config`。不得把能力当作已验证 | 忽略未知字段，不记录 `config` |
| `"echo"` | 发送 `config` 引用，可记录审计。不要求 digest 校验 | 持久化并回显 `config`，不比较 digest，不返回 mismatch |
| `"verify"` | 必须先保证配置镜像和 assignment ready 再派发 | 新 admission 读取并校验 digest，不一致返回 409。重复 `requestId` 先返回原 submission |

实现规则如下。

- 第三方 runtime 对未知的 `tenantId`、`agentId` 和其他 additive 字段必须继续工作。v2 §2
  已规定消费方忽略未知字段（`docs/runtime-protocol-v2.md:118-123`）。
- 内置 adapter 当前都声明 `"echo"`。在读取 `config.json`、计算 SHA-256、处理
  `409 {"error":"config mismatch"}`、重复 `requestId` 和重启恢复全部通过 TCK 前，保持
  `"echo"`。
- 能力翻转放在独立 PR，并同步更新能力矩阵和 TCK 基线。不得把路线图声明为 `verify`。
- 自定义 runtime 使用同一挂载约定 `/run/vela/config`。若它只能读取 digest 而不校验，
  只能声明 `"echo"`。若它声明 `"verify"`，就必须执行校验。
- `tenantId`/`agentId` 不增加隐式能力假设。是否新增 `submissionIdentity` 一类 capability
  取决于控制面是否需要据此分支，列在 Q5。

### 3.7 (7) #185、#186、#188 在该通道中的适用性

| Issue | 字段 | 适用通道 | 体积与频率 | 推荐 |
| --- | --- | --- | --- | --- |
| #185 工具策略 | `toolConfig` ≤16 KiB、`approvalConfig` ≤8 KiB | 随 revision 进入配置镜像，不新增 wire 字段 | 很小，仅在 revision 激活时变化 | Runtime 在 admission 时读取并冻结该 run 的有效策略，`VELA_APPROVAL_TOOLS` 只做并集收紧。实测后再声明 `toolPolicy` |
| #186 单次 run 预算 | `modelParams` ≤16 KiB | revision 基线随配置镜像。每请求下调需要单独 additive 字段 | 基线低频，每请求下调高频但字段很小 | 基线放 bundle。每请求上限单独设计，不能把完整 `modelParams` 放入 submission。单价表放平台或共享版本化层，不复制进每个 revision |
| #188 模型路由 | `modelParams` 中的模型别名 | 别名可随配置镜像 | 别名随 revision，租户路由表变化频繁 | 保留别名在 bundle，租户白名单和路由表留在控制面/AgentGateway。具体 provider/model 随 submission 下发与 v2 §7.3 冲突，见 Q10 |

#185 的 `toolConfig` 与 `approvalConfig` 已经是 revision schema 的一部分
（`docs/agent-config-revisions.md:76-83`）。它们随 `config.digest` 固定，回滚 revision
自然回滚策略，不需要在 submission 增加第二套工具配置。

#186 的 revision 级 `runBudget` 可以放在 `modelParams`。每请求降低上限是请求约束，
必须使用独立字段并经过 additive 协议评审。成本单价表通常大于单个
revision 的 `modelParams` 上限，且会跨 Agent 共享，适合版本化平台数据。

#188 的租户路由表和模型白名单属于动态控制面数据。控制面可以在准入时检查 revision
请求的别名是否被租户允许。具体 provider/model 的选择放在 AgentGateway，runtime 只需
看到中性别名和 bundle。这样不需要把租户路由表复制到每个配置镜像，也不触发 v2 §7.3
冲突。

### 3.8 (8) ≤500 行 PR 拆分与对应 TCK

每个 PR 控制在 ≤500 changed lines。预计超出时继续按 adapter 或控制面模块拆分。

| PR | 内容 | 重点验证 |
| --- | --- | --- |
| P1 | 本文档与 `agent-config-revisions.md` 链接 | Markdown diff、引用核对 |
| P2 | 控制面 `config_bundles`、bundle builder、内部 registry、manifest、GC | JCS 字节一致、digest 一致、skills 层复用、凭据不落盘、大小限制、失败重试 |
| P3 | dedicated 模板派生、`GetActorTemplate`/`CreateActorTemplate`/`UpdateActor`、assignment | 创建与休眠唤醒使用新 bundle、UID 不变、相同 digest 不重建、冷启动可接受 |
| P4 | shared Actor 排空 fence、typed `config mismatch`、reconciler 收敛 | 旧 run 不受影响、409 触发 stale、重试不归档 revision、并发租约 |
| P5 | Node runtime 读取与校验核心、Pi adapter | 精确字节 SHA-256、409 body、重复 `requestId`、重启恢复、`echo` 保持 |
| P6 | OpenAI Agents adapter 读取与校验 | 同上，含 pending/restart 路径 |
| P7 | Python SDK 与 LangGraph adapter 读取与校验 | 同上，含文件 store 重启与 `RuntimeServer` 透传 |
| P8 | 三个内置 adapter 能力升 `verify` + TCK 更新 | TCK 全量、能力矩阵、诚实声明 |
| P9 | #184 控制面填充 `tenantId`/`agentId` | shared/dedicated、重复 `requestId`、既有 payload conflict 语义不变 |
| P10 | #184 runtime 持久化身份并用于工具键 | 两个 dedicated Agent 共用模板、重启重放键稳定、env 兜底与冲突告警 |

TCK 需要覆盖以下行为。

- 新 admission 的 `config.digest` 与本地配置镜像一致时返回 202，并按原样回显 `config`。
- 新 admission 不一致时返回 409，且错误体精确为 `{"error":"config mismatch"}`。
- 配置切换后重复 `requestId` 返回原 submission，不比较新 `config`，不返回 409。
- 已 admitted 的 run 在配置切换后继续使用首次配置。
- 配置镜像缺失、损坏或无法读取时的 fail-closed 行为。
- 第三方 runtime 忽略未知 additive 字段，且不会错误声明 `verify`。
- #184 身份跨进程重启和重放保持稳定。两个 dedicated Agent 共用 base template 时生成不同
  的租户/Agent 作用域工具键。

现有 `tck/test/fields.test.mjs:111-217` 已包含 echo、重复 `requestId` 和 verify mismatch
骨架，但 verify 分支使用假 digest，且只检查错误状态。实现时需要由测试夹具提供真实的
`config.json` 字节与 digest，或由控制面集成测试提供匹配/不匹配两套挂载。黑盒 TCK 无法
检查 Substrate ActorTemplate 或 `UpdateActor`，这些由控制面集成测试和实验室用例覆盖。

## 4. 限制与未决冲突

- **#188 与 v2 §7.3 冲突**。具体 provider/model 路由随 submission 下发属于配置内容传输，
  与 `docs/runtime-protocol-v2.md:644-645` 不符。本设计不实现该路径，等待 Q10 拍板。
- **#184 需要 additive 协议批准**。v2 已冻结，当前正文没有 `tenantId`/`agentId` 字段。
  实现前需要单独更新 v2 的 additive 说明和 TCK，本文不修改冻结条款。
- **Substrate v1.1.0 限制**。无 ConfigMap、无 per-Actor env、无 `UpdateActorTemplate`，
  image volume 变更会使 snapshot 失效，模板最多 32 个 volume/mount。
- **shared Actor 可用性**。长 pending 或持续旧 revision 流量会延迟新 revision 生效。
- **内部 registry 依赖**。配置镜像构建、推送、worker 拉取和缓存隔离是新增基础设施依赖。
- **TCK 边界**。黑盒 TCK 只验证 runtime wire 行为，不能验证控制面物化或 Substrate 模板
  更新，需要控制面集成测试和实验室测试补充。
- **本次未运行模块测试**。本 PR 仅改 Markdown，不触碰 Go、TypeScript 或 Python 代码。

## 5. 待拍板 Q&A

1. shared Actor 的在线切换采用静默排空后的
   `prepare-sleep`/`SuspendActor`/`UpdateActor`/`ResumeActor`，还是等待 Substrate 提供
   可变只读卷，或为每次 run 创建 Actor？
2. 控制面是否可以克隆运维创建的 shared ActorTemplate、派生新模板并更新 Actor 指针，还是
   shared Actor 必须显式注册为 Vela 托管模板？
3. 内部配置镜像 registry 由谁拥有和运维，如何保证 Substrate worker 可达、租户仓库隔离、
   节点镜像缓存隔离，以及 skill 二次分发许可？
4. #184 的请求身份与环境变量冲突时，采用请求优先并告警，还是 fail-closed，并在协议中
   定义错误？
5. #184 是否需要新增 additive capability（例如 `submissionIdentity`），还是仅靠可选字段
   与未知字段忽略规则？
6. `verify` runtime 在配置镜像缺失或损坏时，返回 `409 {"error":"config mismatch"}`，还是
   需要另定状态码与错误？
7. Activation 是在配置镜像就绪后才提交 active，还是允许 active 后异步物化，新请求在派发
   前等待？
8. 物化或挂载反复失败时，请求持续 queued，还是在区分永久错误后转为 failed？
9. Revision activation 是否要求 runtime 声明 `configRevision:"verify"`，还是允许 `echo`
   环境下激活？
10. #188 将具体 provider/model 路由随 submission 下发，与 v2 §7.3 冲突。应保留别名并在
    AgentGateway/控制面解析，还是明确批准一次 additive 协议变更？
11. #176 与 #184 的首个控制面实现 PR 是否合并，还是按 P9/P10 分开？
