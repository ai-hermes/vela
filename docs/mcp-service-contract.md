# 外部 MCP 服务接入 Vela

本文记录通过 Substrate egress 接入 pi-durable MCP bridge 的身份、隔离和传输契约，以及 Memory MCP 迁出后的 lab e2e 切换清单。Actor 调用外部 MCP 服务，服务自行反查 Actor binding。Runtime 保持 v2 §4 的控制面调用边界。 [Runtime 协议 v2](runtime-protocol-v2.md) · [Admin actor-binding lookup](api-contract.md#new-admin-actor-binding-lookup-batch-54b)

## 一、身份与作用域

### 1.1 从 Actor 到 MCP 服务

- 在 Actor 模板为 `VELA_MCP_SERVERS` 配置 `[{ "name": "memory", "url": "https://<host>/mcp" }]`。bridge 使用 MCP Streamable HTTP，依次发送 `initialize`、`notifications/initialized`、`tools/list`，随后以 `tools/call` 执行工具。每次 POST 都带 `Authorization: Bearer vela-placeholder`。
- 为 MCP 服务的精确主机名和端口配置 `https` egress 规则。网关用 `effects.replaceHeaders` 将已有的 `Authorization` 头换成 `Bearer <Actor JWT>`。规则以 `actorJwt.audiences` 指定服务 audience，Memory MCP 用 `vela-memory`。真实 Actor JWT 与反查凭证只在服务侧可信链路中传递。 [bridge](../runtime/src/mcp.ts) · [lab egress 规则](../samples/e2e/egress-rules.json)
- 服务应先验证唯一的 Bearer 凭证，再处理 MCP 请求。用预配置 issuer 的 OIDC discovery 和 JWKS 验签，受信算法由服务限定。Substrate 签发 ES256，Memory MCP verifier 支持 ES256 和 RS256。校验精确 `iss`、服务 `aud`、必需的 `exp` 和存在时的 `nbf`。按签名密钥轮换刷新 JWKS。
- 校验 `sub=actor/<atespace>/<name>` 和 `actor.ate.dev={atespace, actorName, actorUID}`，要求 atespace、name 一致且 UID 存在。单独执行 Vela atespace allowlist，例如 lab 的 `vela-runtime`，因为其他 atespace 也可让网关签发相同 audience。Actor 内其他进程可经同一 egress 规则以该 Actor 身份调用服务，租户和 Agent 权限必须由服务端绑定校验给出。 [参考设计 §3](reference-samples.md)
- Memory MCP 清单用 `MEMORY_OIDC_ISSUER`、`MEMORY_OIDC_AUDIENCE` 和 `MEMORY_ALLOWED_ATESPACES` 配置上述校验，lab 中分别为 `https://idp.ate-system.svc`、`vela-memory` 和 `vela-runtime`。 [Memory MCP 清单](https://github.com/ai-hermes/vela-apps/blob/dc218805e410cbf0fc256d0ec82325d6d27e8297/apps/memory-mcp/deploy/kubernetes.yaml)

### 1.2 反查 Actor binding

- 仅以验签通过的 `atespace`、`actorName`、`actorUID` 调用 `GET /admin/v1/actor-bindings/lookup?atespace=<label>&name=<actor-name>&uid=<uuid>`，在服务端使用独立保管的控制面 admin bearer。三个参数均必填，分别为 DNS-1123 label、去掉首尾空白后最多 200 字节的 Actor 名称和 UUID。外部身份源若承担同一职责，也必须核验这三个坐标、同等的绑定生命周期和归属，并通过受信链路返回结果。
- 用反查成功返回的 `tenantId`、`agentId` 和 `isolation` 作为授权上下文。shared 返回 Agent 级绑定，省略 `aggregateId`、`generation`。dedicated 由绑定给出 `aggregateId`，`generation` 表示该 Actor 是此 aggregate 的 active binding。要求当前代的集成应以该标记确认 dedicated binding 仍活跃。Memory MCP 样例按反查是否成功与合法的 `aggregateId` 授权，未把 `generation` 用作额外准入条件或数据分区键。
- 当前控制面上，坐标失配、Agent 已禁用、dedicated aggregate 正在删除或已退役，反查均返回 `404`。授权缓存只允许成功且已验证的反查，最长 60 秒。样例在 JWT 验证之后用 `(name, uid)` 命中正缓存，`MEMORY_BINDING_CACHE_TTL` 默认 30 秒。跨身份域使用缓存时须保证完整 Actor 坐标与可信来源隔离。绑定状态变更可在正缓存到期前延迟生效，要求实时撤销的服务应逐请求反查或在撤销时主动失效缓存。 [控制面查询](../control-plane/queries/registry.sql) · [退役测试](../control-plane/integration/actor_lookup_test.go)

### 1.3 请求头、MCP 会话与记忆分区

bridge 在 `tools/call` 将 conversation 映射到提交的 `aggregateId`，再写入 `X-Vela-Aggregate`。映射缺失时直接产生工具错误。启动时的 MCP 握手和 `tools/list` 没有 aggregate 请求头，仍执行 Actor 鉴权。以下校验在执行分区工具前生效。 [bridge](../runtime/src/mcp.ts) · [conversation 映射](../runtime/src/runtime.ts)

| Actor 隔离 | aggregate 的来源与校验 |
| --- | --- |
| `shared` | 要求恰好一个 `X-Vela-Aggregate` 值，匹配 `^[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?$`。空值、重复头、逗号合并值或非法 label 均返回 `400`，无默认分区回退。它是同一 Agent 内经 bridge 的逻辑分区。同一 Actor 内的进程能自填该头，要求 aggregate 级硬隔离时使用 dedicated。 |
| `dedicated` | 使用反查所得、通过同样 DNS-1123 校验的 `aggregateId`。忽略所有 `X-Vela-Aggregate` 值。reset 换代后用新 Actor UID 重新反查，同一 aggregate 继续访问原分区。 |

- 租户和 Agent 只能来自可信 binding。模型参数、来路不明的身份头或 MCP session ID 均不能赋予身份或改变作用域。bridge 回传协商后的 `MCP-Protocol-Version`，也会回传服务返回的 `Mcp-Session-Id`。服务仍须逐请求绑定经认证的 Actor，并逐次校验工具的 aggregate，避免一个 bridge 会话为多个 aggregate 服务时混用状态。Memory MCP 不签发 MCP session ID。
- Memory MCP 以 `(tenant, agent, aggregate)` 隔离记忆。`collection` 为作用域内的子命名空间（非空 UTF-8，最多 64 字节），没有独立授权含义。工具读取、修改、删除都受作用域约束，越界不披露数据是否存在。PostgreSQL 实现对 `memory_mcp.memory_entries` 启用并强制 RLS，通过事务本地 `memory.tenant`、`memory.agent`、`memory.aggregate` 核对读取与写入，运行角色须受 RLS 约束。管理接口凭证与 Actor JWT、控制面 admin bearer 分开。日志和工具结果应隐藏凭证，审计记录不得包含记忆内容。 [Memory MCP 存储与管理接口](https://github.com/ai-hermes/vela-apps/blob/dc218805e410cbf0fc256d0ec82325d6d27e8297/apps/memory-mcp/README.md)
- 当工具上下文有稳定幂等键时，bridge 同时发送 `Idempotency-Key` 和 `tools/call.params._meta["io.github.ai-hermes.vela/idempotencyKey"]`。接入方要能解析带该元数据的调用。只有服务在已授权作用域内实际去重时，才可依赖该键约束重试副作用。Memory MCP `0.1.1` 接受并忽略该 `_meta`；`remember` 工具在 `params.arguments.idempotencyKey` 接受自己的幂等参数。兼容性核查见 §3.3。 [运行时恢复语义 X1](runtime-recovery-semantics.md#x1-external-effects-and-idempotency)

## 二、拒绝语义与证书轮换

### 2.1 Fail-closed

先验证传输与身份，再解析作用域和执行工具。任何未通过校验的请求均停止在工具分派之前，在业务侧无读取、写入、删除或外部调用副作用。失败时不得使用匿名身份、调用方自报身份、默认 aggregate、已过期的 binding 缓存或跳过证书校验继续执行。以下为 Memory MCP 与 Vela lab 接入的可观察行为。

| 条件 | 拒绝或失败信号 |
| --- | --- |
| 缺失、重复或格式非法的 Bearer 凭证，或者 JWT 验签、claims、audience、atespace 校验失败 | MCP HTTP `401`，JSON-RPC `-32001`。所需 JWKS 已成功获取但仍无匹配签名密钥时同样拒绝。 |
| 反查无 binding、UID 失配、Agent 已禁用或 dedicated aggregate 删除中／已退役 | 控制面反查 `404`，MCP 对 Actor 返回 `401`、`-32001`，避免泄露绑定状态差异。 |
| shared 分区工具的 `X-Vela-Aggregate` 缺失、重复或不合法 | MCP HTTP `400`、`-32602`。 |
| 请求所需的 OIDC discovery／JWKS 获取失败，或者 binding 缓存未命中且控制面反查不可用、返回非 `200`／`404` 或响应无效 | MCP HTTP `503`、`-32001`。HTTPS 上游的 CA 校验或已要求的 mTLS 握手失败属于相应依赖不可用。仍有效的正缓存可命中，过期后禁止用旧绑定兜底。 |
| Actor 到网关的 TLS 握手失败，或者直接连接服务时服务端证书／部署要求的客户端证书校验失败 | 连接在 HTTP 前失败，客户端得到 TLS 或网络错误，此时无 MCP HTTP 状态码。 |
| 网关无法通过 TLS 校验连接 MCP 服务，如回源 CA 被移除 | lab Envoy 在回源链路拒绝，Actor 观察到网关 HTTP `503`，请求未到 MCP handler。服务不可达同样会令 bridge 产生工具错误。 |

bridge 对传输失败、非 2xx 或无效响应产生有界的工具错误。`VELA_MCP_TIMEOUT_MS` 默认 5000，上限 60000，响应上限 256 KiB。HTTP `404` 可能触发 MCP 会话重新握手并重试一次，因此身份拒绝按上表映射为 `401`，不可用为 `503`。故障时请求须能收敛到终态，且外部调用不得阻塞 `prepare-sleep`。 [bridge](../runtime/src/mcp.ts) · [Memory MCP handler](https://github.com/ai-hermes/vela-apps/blob/dc218805e410cbf0fc256d0ec82325d6d27e8297/apps/memory-mcp/internal/mcp/server.go)

### 2.2 TLS 信任链与轮换

| 链路 | 信任材料与更新方 |
| --- | --- |
| Actor → Substrate egress 网关 | Actor 模板投影 `egress-mitm.ate.dev` 与 `system-roots.ate.dev`，用 `NODE_EXTRA_CA_CERTS` 指向 `/run/ate/egress-trust-bundle/trust-bundle.pem`。 |
| 网关 → MCP HTTPS 服务 | 服务证书的 SAN 匹配 egress 主机名。Envoy 用 ClusterTrustBundle 投影生成的 `/run/egress-upstream-ca/ca-bundle.crt` 验证回源。保留系统根证书，私有 CA 以 signer `vela.dev/egress-upstream`、label `vela.dev/egress-upstream: "true"` 纳入投影。配置 `sds-egress-upstream-validation.yaml` 的 `trusted_ca` 和 `watched_directory` 后，Envoy 热加载 bundle。初次安装 SDS 配置需要重启一次。 |
| MCP 服务 → OIDC／JWKS、控制面或其他可信身份源 | 服务在 HTTPS 上验证依赖端证书。Memory MCP 用 `SSL_CERT_FILE` 指向 `memory-mcp-ca` 内的 `issuer-ca.crt` 以信任私有 IdP CA。现有 lab 清单中的 `MEMORY_CONTROL_PLANE_URL` 使用集群内 HTTP，外部部署跨信任边界发送 admin bearer 时应使用经校验的 HTTPS。若部署要求 mTLS，在 TLS 层验证两端证书。 |

平滑换根时，先让验证方同时信任新旧 CA，再切换对应的服务端证书或 mTLS 客户端证书。用新连接确认新信任链生效并排空旧连接后，移除旧根。轮换时用重新校验的证书和信任材料原子替换 TLS 配置，或逐实例滚动重启、等待就绪并保留健康副本。Memory MCP `0.1.1` 通过 `MEMORY_TLS_CERT`、`MEMORY_TLS_KEY` 在启动时加载服务证书，服务进程的证书／出站根更新应以滚动重启生效。JWKS 签名密钥刷新由 verifier 负责。 [Substrate CA 部署说明](../runtime/deploy/substrate/egress-upstream-ca/README.md) · [Memory MCP 启动逻辑](https://github.com/ai-hermes/vela-apps/blob/dc218805e410cbf0fc256d0ec82325d6d27e8297/apps/memory-mcp/cmd/memory-mcp/main.go)

lab 的 `ca-hot-reload` 要求 `--apply` 和 `--sample-ca-pem`。从真实 Actor 探测 `https://memory-mcp.vela-runtime.svc.cluster.local/healthz`，按样例 CA 加入、删除、再加入的顺序观测 `200 → 503 → 200`。每轮等投影 bundle 更新和 SDS 收敛，滚动重启上游 `memory-mcp` 并等就绪以迫使 Envoy 新建回源 TLS 连接，全程无需重启 Envoy。该步骤验收 Envoy 的回源 CA 热加载和恢复，探针聚焦回源链路。 [lab CA 验收](../samples/e2e/README.md#11-ca-hot-reload)

## 三、Memory MCP 迁出与 lab e2e 切换

### 3.1 切换清单

以下改动用于 [Vela #179](https://github.com/ai-hermes/vela/issues/179)。开始删除前须确认 vela-apps 阶段 1 的发布与 lab 前置验证通过，核查快照见第四节。

状态（2027-01-01）：已完成。仓库侧切换（下表全部条目）已合入，默认镜像升级为修复 §3.3 的 `0.1.1`。lab 全量回归用 `0.1.1` 通过 §3.2 全部验收，`run-lab-e2e.sh` 退出码为 0。 [VELA-139 lab 回归](https://multica.spotty.com.cn/vela/issues/VELA-139)

| 文件 | 切换动作 |
| --- | --- |
| `samples/memory-mcp/**` | 删除整个独立 Go 模块及其 Dockerfile、测试和本地部署清单。应用维护与独立 CI 已迁到 vela-apps 的 `apps/memory-mcp/`。 |
| `.github/workflows/ci.yml` | 移除 `changes.outputs.samples_memory_mcp`、paths-filter 的 `samples_memory_mcp` 项、`SAMPLES_MEMORY_MCP` 和 scope step 输出该值的分支，以及 `samples-memory-mcp` 整个 job。保留 `samples_obo_proxy` 和 `samples-obo-proxy`。 |
| `samples/e2e/memory-mcp/deploy.yaml`（拟新增） | vendor 固定版本清单。记录来源 `ai-hermes/vela-apps:apps/memory-mcp/deploy/kubernetes.yaml`、完整提交 `dc218805e410cbf0fc256d0ec82325d6d27e8297`、版本 `0.1.0`、对应镜像 digest 及本地改动。与 Vela 当前 lab manifest 比对，固定镜像的同时保留 Service、端口、探针、ConfigMap、Secret 和 NetworkPolicy 接线。 |
| `samples/e2e/run-lab-e2e.sh` | `MEMORY_MANIFEST` 目前是指向 `samples/memory-mcp/deploy/kubernetes.yaml` 的内部路径变量，改指 vendored 文件。`MEMORY_IMAGE` 仍支持环境覆盖，默认用发布的 digest。同步更新 `step_samples_apply` 的 `apply_rendered` 源镜像匹配值，使其等于 vendored 清单中的 `image:`。确认 `--self-test` 仍能读到清单，镜像覆盖在渲染结果中实际生效。 |
| `samples/e2e/README.md` | 把构建与推送示例改为引用 vela-apps 发布和镜像同步流程。更新开头、§1 的镜像坐标、§3 数据库所有权、§4 的配置清单链接、验收入口及回滚说明。 |
| `samples/e2e/postgres.yaml` | 将 `memory_mcp` 标明为外部服务自管 schema。保留 `samples-postgres` 的 Deployment、Service、`samples-postgres-secret`、`samples-postgres-data` 和数据库 `samples`，供 `obo-proxy` 的 `OBO_DATABASE_URL` 使用（schema `obo`）。 |
| 根 `README.md`（当前第 30 行）、`docs/reference-samples.md`、`docs/reference-samples-memory-mcp.md` | 更新样例入口及总览 §7 的 `5.4c` 实现表项。Memory MCP 旧设计页改作跳转，指向 vela-apps 的应用与设计说明，Vela 平台契约链接到本文。同步修正仍链接旧设计页 §7 的 lab 验收引用。 |
| `samples/obo-proxy/README.md` | 更新镜像章节中「与 memory-mcp 共用 `vela-samples` 命名惯例」的文字，OBO 的镜像坐标继续用 `ghcr.io/ai-hermes/vela-samples/obo-proxy:0.1.0`。 |

在固定提交处比对，vela-apps 清单与当前 Vela 清单只有 `image:` 坐标不同。切换后的默认镜像可使用以下不可变引用，并确认镜像代理保留同一 digest。 [固定版本清单](https://github.com/ai-hermes/vela-apps/blob/dc218805e410cbf0fc256d0ec82325d6d27e8297/apps/memory-mcp/deploy/kubernetes.yaml)

```text
ghcr.io/ai-hermes/vela-apps/memory-mcp@sha256:c37519a83cb91ab7e808f735c0b8bae9829a09e6cb88f07fe4b320977dd7085a
```

`IMAGE_REGISTRY`／`IMAGE_PREFIX` 通过 `scripts/image_refs.py` 将 GHCR 坐标改写到镜像代理，同时保留 `vela-apps/memory-mcp` 和 tag 或 digest。仍使用旧代理仓库名的 lab 应传实际可拉取的完整 `MEMORY_IMAGE`，并校验内容 digest。 [镜像改写](../scripts/image_refs.py)

### 3.2 lab 的接线与验收

- 保留 `memory-mcp` 工作负载与 Service（`vela-runtime`，HTTPS `443 → 8443`）、`memory-mcp-config`、`memory-mcp-secrets`、`memory-mcp-tls` 和 `memory-mcp-ca`。Secret 的 `admin-token`、`control-plane-admin-token`、`database-url` 分别绑定 `MEMORY_ADMIN_TOKEN`、`MEMORY_CONTROL_PLANE_ADMIN_TOKEN`、`MEMORY_DATABASE_URL`。保持 `MEMORY_HOST`、`egress-rules.json` 的目标主机和 `VELA_MCP_SERVERS` 指向同一 Service。保持 `/healthz`、`/readyz`、`/admin/v1/usage?tenant=…`、`/admin/v1/purge` 与既有工具名，供健康、清理、作用域及读写验证使用。
- lab 的 Memory MCP 可以继续和 OBO 指向同一 PostgreSQL 实例。外部服务负责其 `memory_mcp` schema 与迁移，切换镜像无须清库。保留 `samples-apply` 的数据库部署，保留 OBO 专用的 `cp-tls-proxy/`（`control-plane-tls`）、`fake-upstream/`、token exchange 规则和相关 CA。显式 `--cleanup` 仍是整套 lab 样例的 teardown，会删除共享数据库的 Deployment 和 Service，切换单个镜像无需执行它。
- 用同一参数在切换前后运行 `samples/e2e/run-lab-e2e.sh --dry-run`，对照步骤的名称、顺序及 shared／dedicated 分支。预期差异为镜像引用、清单路径与对应的渲染命令。`--self-test` 检查清单等本地输入。dry-run 只用于比对计划。
- 用新镜像在真实 lab 执行 `memory-health`、`memory-admin-purge`、`memory-actor-request`、`memory-suspend`、`memory-isolation`、`memory-fail-closed`、`ca-hot-reload` 和 `aggregate-context`。保留 OBO 验收。对照 `--evidence-file`、工具历史和 admin usage，确认读写、休眠恢复、分区隔离、服务缩容时的工具错误与终态、CA 的 `200/503/200`。控制面反查不可达的验证应让正缓存过期或使用未缓存的 binding。保留 #179 要求的 CI 通过记录。 [lab runbook](../samples/e2e/README.md)

### 3.3 bridge `_meta` 兼容性

当前 Vela bridge 在幂等键可用时会注入 `params._meta`。Memory MCP `0.1.0` 对 `tools/call.params` 严格解码，结构仅含 `name` 和 `arguments`，带 bridge 的 `_meta` 和 `Idempotency-Key` 时返回 HTTP `400`、JSON-RPC `-32602`（`invalid params`）。lab 回归在 `0.1.0` 上复现了该问题：`memory-actor-request`、`memory-suspend`、`memory-isolation` 和 `aggregate-context` 失败。

`0.1.1` 已修复：`_meta` 为 JSON object 时接受并忽略，不用于去重；非 object 的 `_meta` 和其他未知字段仍返回 `-32602`。用 `0.1.1` 重跑 lab 后上述步骤全部通过。`memory-fail-closed` 在服务缩容后才出现工具错误，确认为独立通过。 [bridge](../runtime/src/mcp.ts) · [`0.1.1` handler](https://github.com/ai-hermes/vela-apps/blob/dc218805e410cbf0fc256d0ec82325d6d27e8297/apps/memory-mcp/internal/mcp/server.go) · [vela-apps #38](https://github.com/ai-hermes/vela-apps/issues/38) · [#39](https://github.com/ai-hermes/vela-apps/pull/39)

## 四、迁出前置条件快照

截至 2026-12-31，vela-apps #35 仍为 Open，阶段 1 的 #36 已于 2026-12-29 合并。对应 main CI 通过，`0.1.0` 版本发布和 digest 记录步骤成功。上述 digest 来自 #35 的发布回执。GHCR 包版本 API 在本次只读核查中返回 `403`（本机 gh 身份缺 `read:packages`）。 [vela-apps #35](https://github.com/ai-hermes/vela-apps/issues/35) · [#36](https://github.com/ai-hermes/vela-apps/pull/36) · [发布 CI](https://github.com/ai-hermes/vela-apps/actions/runs/52527182645) · [发布回执](https://github.com/ai-hermes/vela-apps/issues/35#issuecomment-8187406079)

2026-12-29 的 lab 回执确认通过镜像代理拉取该镜像、digest 一致、`memory-health` 通过（health、ready 和 admin usage）。回执仍列 `memory-fail-closed` 待完成，需接好 Actor MCP bridge、egress HTTPS 规则和 Envoy SDS CA。当前可确认镜像发布、lab 拉取和健康检查就绪。迁出前置验收仍缺 `memory-fail-closed` 的通过证据，新镜像和当前 runtime 的正常工具调用以及 CA 轮换需在切换验收中实测。 [vela-apps #35 lab 回执](https://github.com/ai-hermes/vela-apps/issues/35#issuecomment-8194042610) · [Vela #179 lab 回执](https://github.com/ai-hermes/vela/issues/179#issuecomment-8194043654)
