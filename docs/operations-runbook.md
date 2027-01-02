# Vela 生产运维手册（TLS / 监控 / 备份 / 轮换 / Registry GC）

适用范围：`vela-control-plane` 命名空间（kind-substrate lab context
`kind-substrate`，生产同构）。本文档只描述操作步骤和清单位置，不包含任何
密钥、证书或集群状态。所有命令默认由主 agent / 运维在服务器上执行；
备份与 secrets 目录位于 `/root/workspace/vela-deploy/`（secrets 目录权限
应为 700、文件 600；不要把证书、私钥、token、dump 文件提交到 git）。

相关清单与脚本：

| 文件 | 用途 |
| --- | --- |
| `control-plane/deploy/kubernetes/control-plane.yaml` | 控制面（含 postgres/redis StatefulSet 与收紧后的 9090 NetworkPolicy） |
| `control-plane/deploy/kubernetes/gateway.yaml` | nginx TLS 网关（无 Ingress Controller 时使用） |
| `control-plane/deploy/kubernetes/ingress.yaml` | 可选 Ingress（有 ingress-nginx 时使用） |
| `control-plane/deploy/kubernetes/monitoring.yaml` | 专用 Prometheus + 告警规则 + `vela-monitoring` |
| `control-plane/deploy/monitoring/grafana-dashboard.json` | Grafana dashboard（Import 即可用） |
| `control-plane/deploy/scripts/deploy-all.sh` | 一键幂等部署（preflight → migrate → control-plane → console → gateway/TLS → monitoring；支持 `--dry-run`） |
| `control-plane/deploy/Makefile` | 常用部署/备份/恢复演练/轮换/GC make 目标（`make -f control-plane/deploy/Makefile help`） |
| `control-plane/deploy/scripts/gen-self-signed-cert.sh` | 生成自签证书（不 apply） |
| `control-plane/deploy/scripts/backup-postgres.sh` | PostgreSQL custom-format 备份 |
| `control-plane/deploy/scripts/restore-postgres.sh` | 恢复演练（`--drill`）/ 受控生产恢复（`--live --yes`） |
| `control-plane/deploy/scripts/gc-registry.sh` | 本地 registry tag 清理（默认 dry-run） |
| `control-plane/deploy/scripts/rotate-admin-token.sh` | admin token 轮换 |

---

## 0. Lab 环境前置条件（vela-01，2026-12-23 实测）

- **主机/内核**：Debian 12，root；内核 **6.12.95**（`bookworm-backports`）。
  Substrate v1.1.0 需要 Linux >= 6.7（或 6.6.23+）以支持 overlayfs
  `lowerdir+`；6.1 在 Actor rootfs compose 阶段会 `invalid argument`。先
  `uname -r` 检查；升级内核时注意 DKMS/第三方模块可能需要重建。
- **工具/registry**：Docker（`docker.io`）、kind **v0.32.0**、kubectl；
  `kubectl-ate` 由 Substrate v1.1.0 源码构建
  （`go build -mod=vendor -o /usr/local/bin/kubectl-ate ./cmd/kubectl-ate`）；
  本地 registry 为容器 `kind-registry`（`registry:3`，`127.0.0.1:5001`），
  接入 `kind` 网络，并有 `local-registry-hosting` ConfigMap。
- **kind 集群** `substrate` / context `kind-substrate`：启用 feature gates
  `ClusterTrustBundle`、`ClusterTrustBundleProjection`、
  `PodCertificateRequest` 与 runtimeConfig
  `certificates.k8s.io/v1beta1: "true"`；`disableDefaultCNI: true`、
  `podSubnet: 10.244.0.0/16`、`serviceSubnet: 10.96.0.0/12`；extraMounts 把宿主机
  `/var/lib/ate` 挂到节点 `/var/lib/ate`（Actor rootfs/overlayfs 需在真实 ext4
  上）；Calico v3.31.0 VXLAN（补丁 `CALICO_IPV4POOL_CIDR=10.244.0.0/16`、
  `CALICO_IPV4POOL_IPIP=Never`、`CALICO_IPV4POOL_VXLAN=Always`）。节点 containerd
  配置 `/etc/containerd/certs.d/localhost:5001/hosts.toml` ->
  `http://kind-registry:5000`，`/etc/containerd/certs.d/docker.io/hosts.toml`
  配 mirror，添加 `config_path = "/etc/containerd/certs.d"`。Docker Hub 可能
  无法直连，ghcr 镜像用 `skopeo copy --override-os linux --override-arch amd64
  --dest-tls-verify=false` 镜像（必要时经 SSH 隧道到 `127.0.0.1:5001`）。
- **Substrate v1.1.0**：预构建镜像 mirror 在
  `localhost:5001/agent-substrate/substrate/*:v1.1.0`；部署命令（注意
  `--kind-cluster-name substrate` 不是默认 `kind`，`--rollout-timeout` 不是
  camelCase）：
  ```bash
  go run -mod=vendor ./cmd/ate-setup deploy ate-system \
    --kind --kind-cluster-name substrate --context kind-substrate \
    --credential-provider='{"name":"k8s.io"}' \
    --image-repo localhost:5001/agent-substrate/substrate --image-tag v1.1.0 \
    --sandbox-classes=gvisor --rollout-timeout 5m \
    --ingress-allowed-spiffe-ids=spiffe://cluster.local/ns/vela-control-plane/sa/vela-control-plane
  ```
  gVisor 资产正常从
  `gs://gvisor/releases/release/20261207.3/x86_64/gvisor.tar.zstd` 下载；GCS
  慢/不可达时预置内容寻址缓存
  `/var/lib/ate/sandbox-asset-cache/entries/<sha256("sha256:<asset-sha>")>/data`
  （解压后的 release + `meta.json`），确认 worker Ready。
- **部署顺序**：先 runtime（`vela-runtime` namespace/atespace + AccessPolicy、
  runtime `pg-tls`/`pg-auth`、`postgres.yaml`、WorkerPool 的 `workerImage` 使用
  kind 节点可达的本地 registry 路径、ActorTemplates、一次性 Job 跑 runtime schema
  migration：`node /app/dist/migrate.js`（等同 `npm run migrate`）+ `VELA_DATABASE_URL`、
  `VELA_PG_DIRECT_TLS=1`、`VELA_PG_CA_PEM`、`VELA_SCHEMA=vela`。升级 Pi-durable runtime 时也必须
  先用新版镜像重新运行迁移，再启动 Actor。缺少迁移 `002` 时 Actor 无法就绪，`/readyz` 返回 503。
  迁移完成后创建 `runtime-1`、
  egress policy、resume 并确认 `ACTOR_STATE_RUNNING`），再 control-plane（迁移会
  探测该 Actor，缺少时报 `actor health returned 404`）。
- **kubectl-ate**：`--context kind-substrate --token-file /root/.ate/token`；
  admin 命令需要 `api.ate-system.svc` audience token（不是默认 audience）：
  `umask 077; kubectl -n ate-system create token ate-client --duration 8760h
  --audience api.ate-system.svc > /root/.ate/token`。生产不要使用共享
  `ate-client` token，改用个人 token。
- **AgentGateway/模型**：`VELA_MODEL_PROVIDER=agentgateway`、
  `VELA_MODEL_ID=deepseek-v4.1-flash`（实测）；`gpt-6-astra` 目前上游返回 400
  `reasoning effort minimal`（runtime 把 thinking off 映射为 minimal）。
  `AGENTGATEWAY_API_KEY` 是密钥；ActorTemplate v1.1.0 的 `EnvVar` 只支持字面量
  `value`（没有 `secretKeyRef`），应放在 600 文件/Secret 中并小心以字面量注入，
  绝不打印或记日志。egress policy 含精确 SNI
  `agentgateway-aii.datarangers-onpremise.volces.com`（443）与 runtime PG SNI
  `pg-direct-tls.vela-runtime.svc.cluster.local`（5432）。
- **密钥与重启**：本地 secrets/证书位于仓库外（`/root/workspace/vela-deploy/`、
  `/root/.ate/token` 等；目录 700、文件 600），不要提交或打印任何值。主机
  重启后 kind 集群不会自动恢复：需按同样配置重建集群 + CNI + registry 接线、
  必要时重新预置 `/var/lib/ate/sandbox-asset-cache`、恢复本地 secrets，并按顺序
  重新部署 Substrate/runtime/control-plane（仓库中没有自动恢复脚本）。
- **镜像与 rollout**：仓库 manifest 使用上游/ghcr 规范镜像引用，部署时通过
  `--image-registry`/`--image-prefix`（env `IMAGE_REGISTRY`/`IMAGE_PREFIX`）统一
  改写到你自己的镜像仓库/前缀（见 §1.1）；Studio 按
  [Studio 部署指南](https://github.com/ai-hermes/vela-apps/blob/main/studio/deploy/kubernetes/README.md) 单独部署。
  无 HPA：控制面副本数固定（api=2、relay=1、dispatcher=2、reconciler=1），
  以 `rollout status` 等待滚动，API 有 `/healthz`/`/readyz` 探针；WorkerPool
  容量按需手工扩 `replicas`。详细步骤见
  `control-plane/deploy/kubernetes/README.md` 与
  `runtime/deploy/substrate/README.md`。

---

## 1. 拓扑与部署顺序

```text
                  TLS (vela-tls)            HTTP :80 → pod :8080  HTTP :8080
client / LB ──► Service gateway:443 ──► Service console:80 ──► Service control-plane:8080
                (gateway pod,             (console pod,          (control-plane-api pods)
                 app: gateway)             app: console)
                                                               workers (dispatcher/reconciler/relay)
                                                                  metrics :9090
                                                                       ▲
                                          Prometheus (vela-monitoring) ─┘
                                          scrape api/workers :9090 (pod SD)
```

与 console 的契约（由 console 清单/并行分支提供，本分支不修改）：

- Console Deployment/Service 名 `console`，namespace `vela-control-plane`，
  Service port `80`（`targetPort: http`），Pod label `app: console`。console Pod
  以非 root uid/gid 101 运行（`readOnlyRootFilesystem: true` + `/tmp` emptyDir），
  在容器端口 8080 监听。
- console nginx 已负责把 `/api/` 代理到 control-plane API；gateway 只需要把
  所有请求转发到 `http://console.vela-control-plane.svc.cluster.local:80`
  （Service 80 → Pod 8080）；`gateway.yaml` 的 `allow-gateway` 出站
  NetworkPolicy 已同步放行 console Pod 端口 8080。
- console 清单自带 NetworkPolicy：ingress 8080（Pod 端口）仅允许来自同一
  namespace 内 Pod label `app: gateway`。因此 gateway Deployment 必须带
  `app: gateway` label；如果使用 Ingress，必须指向 `gateway:443` 而不是直连
  console（`ingress.yaml` 已按此配置）。

部署顺序（首次部署/重建）：

1. **Secret 前置**：`control-plane-secrets`、`pg-tls` 已存在（见
   `control-plane/deploy/kubernetes/README.md`）；生成本地 registry 镜像
   （见 §1.1）。
2. **Control plane**：apply `control-plane.yaml`，等待
   `statefulset/postgres`、`statefulset/redis` 就绪（稳定 Pod `postgres-0`/
   `redis-0`，PVC 由 `volumeClaimTemplates` 生成 `data-postgres-0`/
   `data-redis-0`），再执行迁移 Job
   `control-plane/deploy/kubernetes/migrate.yaml`（schema **v21**；manifest 中
   Job 名当前仍为 `control-plane-migrate-v12`），确认 `control-plane-*` 就绪。
   迁移前需 runtime 侧已就绪且 `runtime-1` 为 `ACTOR_STATE_RUNNING`（见 §0，
   否则报 `actor health returned 404`）。旧版 `Deployment postgres|redis` +
   独立 PVC `postgres-data`/`redis-data` 的迁移见 §1.3。
3. **Console**：apply console 清单（Deployment/Service console + 其
   NetworkPolicy + 镜像，由 console 分支/主 agent 提供），确认
   `kubectl -n vela-control-plane get svc console` 存在且 `console` pod
   Ready（镜像非 root、容器端口 8080，Service 仍为 80；构建使用
   `npm ci --ignore-scripts`）。**先于 gateway**：gateway 的 nginx 在启动时解析
   `console.vela-control-plane.svc.cluster.local`，Service 不存在会
   CrashLoop（console 就绪后会自动恢复，但按序部署更干净）。
4. **TLS 证书与 gateway**：用 `gen-self-signed-cert.sh` 生成 `vela-tls`
   Secret 并 apply `gateway.yaml`；如集群有 ingress-nginx，再按需 apply
   `ingress.yaml`（详见 §2）。
5. **Monitoring**：apply `monitoring.yaml`（创建 `vela-monitoring` 命名空间、
   RBAC、Prometheus、Service、NetworkPolicy、告警规则）；重新 apply
   `control-plane.yaml`（或至少其 NetworkPolicy）确保 9090 已收紧为仅允许
   `vela-monitoring` 访问。
6. 按 §2–§7 做健康检查与演练。

以上顺序已由 `control-plane/deploy/scripts/deploy-all.sh` 一键串联（幂等），
生产/lab 部署优先使用脚本，详见 §1.2。

### 1.1 镜像准备（第三方规范镜像 + 可配置 registry/前缀）

- 仓库 manifest 直接使用上游/ghcr 规范镜像引用，保留精确 digest：
  - `postgres:18-alpine@sha256:b6a16ed0eb96e2c362811f7eeb951eac8b459e7b40be4149ea5444aa7c65569b`
  - `redis:7-alpine@sha256:ca0acbb137c1dc3339c8b147a58fd6f42775d4599327b50e7b116c23de501af2`
  - `nginx:1.27-alpine`
  - `prometheus:v3.15.1@sha256:d445d1806b38f85b5c394a1b87f94113fde0473b45245922c2e8b1bd41fa68ae`
  - `python:3.12-alpine`（samples）
  - `ghcr.io/ai-hermes/vela-{control-plane,console,runtime}`（CI 默认）
- 部署时可用 `--image-registry` / `--image-prefix`（env `IMAGE_REGISTRY` /
  `IMAGE_PREFIX`）统一改写：例如 registry
  `registry.example.com` + prefix `/container` 会生成
  `registry.example.com/container/<repo>`。规则：无 registry
  的第三方引用加前缀；`ghcr.io/ai-hermes/<rest>` 改写为
  `<registry>/<prefix>/<rest>`；已带其他 registry（或目标 registry）的显式引用
  原样保留，因此 `--control-plane-image` 等可传完整镜像引用。
- Vela 镜像由 CI 构建推 ghcr；如需固定 tag/digest，可通过
  `--control-plane-image` / `--console-image`（或 `CP_IMAGE`/`CONSOLE_IMAGE`）
  传入完整引用；runtime 镜像用于 ActorTemplate 与 runtime 迁移 Job；Studio 按
  [Studio 部署指南](https://github.com/ai-hermes/vela-apps/blob/main/studio/deploy/kubernetes/README.md) 单独部署。若从其他主机 mirror，可用
  `skopeo copy --override-os linux --override-arch amd64 --dest-tls-verify=false`。
  console 镜像由 `.github/workflows/ci.yml` 的 OCI images matrix 构建，
  推送 `sha-*`/分支/`latest` tag。
- 手工 `kubectl apply` 的 manifest（runtime/samples）可用同一规则渲染：
  ```bash
  IMAGE_REGISTRY=registry.example.com IMAGE_PREFIX=/container \
    python3 scripts/image_refs.py runtime/deploy/substrate/postgres.yaml | \
    kubectl --context kind-substrate -n vela-runtime apply -f -
  ```
- `deploy-all.sh` 通过 `--image-registry`/`--image-prefix` 改写 manifest 中的
  规范镜像；也支持 `--control-plane-image` / `--console-image` /
  `--gateway-image` / `--prometheus-image`（或同名环境变量）传完整显式引用。

### 1.2 一键部署脚本与 Makefile

脚本位于 `control-plane/deploy/scripts/deploy-all.sh`（`--help` 查看完整参数），
支持从任意当前目录运行；CLI 参数优先于环境变量，其次默认值。

```bash
# 查看用法 / 仅打印计划（不访问、不修改集群）
control-plane/deploy/scripts/deploy-all.sh --help
control-plane/deploy/scripts/deploy-all.sh --dry-run \
  --image-registry registry.example.com \
  --image-prefix /container

# 全量幂等部署（preflight → migrate → control-plane → console → gateway/TLS → monitoring）
control-plane/deploy/scripts/deploy-all.sh \
  --context kind-substrate --namespace vela-control-plane \
  --image-registry registry.example.com \
  --image-prefix /container \
  --timeout 180s
```

常用参数/环境变量：

- `--context`（默认 `kind-substrate`，env `KUBE_CONTEXT`）、`--namespace`
  （默认 `vela-control-plane`，env `VELA_NAMESPACE`）。
- `--image-registry`（env `IMAGE_REGISTRY`，例如
  `registry.example.com`）、`--image-prefix`（env
  `IMAGE_PREFIX`，例如 `/container`）：把 manifest 中的规范第三方/ghcr 镜像
  改写为该仓库/前缀。
- `--control-plane-image`（env `CONTROL_PLANE_IMAGE`）：默认取
  `control-plane.yaml` 中的 control-plane 镜像并按 registry/prefix 改写；
  `--skip-control-plane` 同时跳过迁移 Job 和 control-plane 四个 Deployment。
- `--console-image`（env `CONSOLE_IMAGE`，默认 `ghcr.io/ai-hermes/vela-console:main`）、
  `--gateway-image`（env `GATEWAY_IMAGE`，默认 `nginx:1.27-alpine`）、
  `--prometheus-image`（env `PROMETHEUS_IMAGE`，默认
  `prometheus:v3.15.1@sha256:d445d180...`）。
- `--skip-control-plane`、`--skip-migrate`、`--skip-console`、`--skip-gateway`、
  `--skip-monitoring`：按组件跳过（可重复幂等重跑单个组件）。
- `--tls-cert-dir`（默认 `/root/workspace/vela-deploy/secrets/tls`）、
  `--no-self-signed-tls`：Secret `vela-tls` 已存在则复用；不存在时使用目录中已有的
  `tls.crt`/`tls.key`，否则默认调用 `gen-self-signed-cert.sh` 生成并创建 Secret；
  加 `--no-self-signed-tls` 时证书缺失直接失败，不自签。
- `--dry-run`：只打印高层步骤与将要执行的命令，不调用 kubectl 修改集群，也不要求
  集群可达（用于本地验证）。

部署顺序与安全语义：

1. **Preflight**：检查 `kubectl`、context 可达、namespace；如部署 control-plane，
   检查 Secret `control-plane-secrets`、`pg-tls` 和 ConfigMap
   `control-plane-routing` 存在（缺失直接报错并提示按
   `control-plane/deploy/kubernetes/README.md` 初始化）；若仍存在旧版
   `deployment/postgres|redis` 或没有对应 StatefulSet 的旧 PVC
   `postgres-data`/`redis-data`，直接拒绝并提示按 §1.3/README 迁移，避免与
   StatefulSet 重复调度或从空 PVC 启动。
2. **Control-plane base**：apply `control-plane.yaml` 中安全的基础资源（Namespace、
   ServiceAccount、StatefulSet `postgres`/`redis` 及其 `volumeClaimTemplates`、
   `control-plane-config`、Service、NetworkPolicy），并等待
   `statefulset/postgres`、`statefulset/redis` rollout 后再迁移；**过滤掉
   `control-plane-routing` ConfigMap、所有 Secret 以及 control-plane 应用
   Deployment**，不会覆盖线上 routing profiles/bootstrap，也不会触碰
   `control-plane-secrets`/`pg-tls`。
3. **Migration Job**：删除旧 Job 后从 `migrate.yaml` 渲染（镜像替换为
   `--control-plane-image`）并 apply `control-plane-migrate-v12`（当前 manifest
   中的 Job 名，schema v21），等待完成并打印日志；失败/超时会带日志尾部并
   退出非 0。**先迁移再滚动应用 Deployment**。
4. **Control-plane rollout**：从 `control-plane.yaml` 渲染四个应用 Deployment
   （镜像替换为 `--control-plane-image`）并 `set image` + `rollout status`。
5. **Console**：渲染并 apply `console/deploy/kubernetes/console.yaml`（仅
   Deployment/Service/NetworkPolicy），替换 console 镜像后等待 rollout。
6. **Gateway/TLS**：确保 `vela-tls`（复用/已有证书/自签）后渲染并 apply
   `gateway.yaml`（替换 gateway 镜像），等待 rollout。
7. **Monitoring**：渲染并 apply `monitoring.yaml`（包含 `vela-monitoring` namespace；
   替换 Prometheus 镜像），等待 `deployment/prometheus` rollout。
8. 打印 rollout 状态/当前镜像（Deployment 与 StatefulSet）/pod 列表与下一步验证提示。

Makefile（同样可从任意目录用 `-f control-plane/deploy/Makefile` 调用，
建议 `cd control-plane/deploy` 后直接 `make <target>`）：

```bash
make -f control-plane/deploy/Makefile help

# 全量部署（deploy-all.sh 的参数透传）
make -f control-plane/deploy/Makefile deploy \
  IMAGE_REGISTRY=registry.example.com IMAGE_PREFIX=/container
make -f control-plane/deploy/Makefile deploy-control-plane \
  IMAGE_REGISTRY=registry.example.com IMAGE_PREFIX=/container
make -f control-plane/deploy/Makefile deploy-console
make -f control-plane/deploy/Makefile deploy-ops   # gateway/TLS + monitoring

# 先预演（额外参数透传）
make -f control-plane/deploy/Makefile deploy EXTRA_ARGS=--dry-run
```

其它常用目标（详见 `make -f control-plane/deploy/Makefile help`）：
`backup`（§4.1）、`restore-drill`（§4.2，取 `BACKUP_DIR` 最新备份）、
`rotate-admin-token`（§5.2，等价于 `rotate-admin-token.sh --apply`）、
`gc-registry`（默认 dry-run，`APPLY=1` 才 `--apply`，详见 §6）。

> 注意：脚本不会覆盖 `control-plane-secrets`、`pg-tls`、`vela-tls`（仅缺失时创建）
> 和现有 `control-plane-routing`；`control-plane-config` 仍按仓库模板 apply
> （metrics/rate limit 等 env 来自模板）。不要直接对线上集群整文件
> `kubectl apply -f control-plane.yaml`，否则会用模板 profiles/bootstrap 覆盖线上
> routing 数据；如需修改 Profiles/bootstrap 请单独编辑/apply `control-plane-routing`。

### 1.3 PostgreSQL / Redis StatefulSet 拓扑与旧 Deployment 迁移

`control-plane.yaml` 中 PostgreSQL 与 Redis 为单副本 StatefulSet：

| 工作负载 | Pod | 自动生成的 PVC | 大小/访问模式 | Service |
| --- | --- | --- | --- | --- |
| `statefulset/postgres` | `postgres-0` | `data-postgres-0` | 5Gi RWO | `svc/postgres:5432`（不变） |
| `statefulset/redis` | `redis-0` | `data-redis-0` | 2Gi RWO | `svc/redis:6379`（不变） |

- Service 名称/端口/selector 与 NetworkPolicy 的 `app: postgres`/`app: redis`
  选择器均未变，应用连接串无需修改；StatefulSet `serviceName` 指向 headless
  Service `postgres-headless`/`redis-headless`（用于 Pod DNS），并显式设置
  `persistentVolumeClaimRetentionPolicy: {whenDeleted: Retain, whenScaled: Retain}`
  避免删除/缩容 StatefulSet 时误删数据卷。
- `updateStrategy: RollingUpdate`：单副本 RWO 下控制器会先终止旧 Pod 再创建
  新 Pod（不会同时起两个写同一卷的 Pod），因此替换期间有短暂不可用；PVC
  `data-postgres-0`/`data-redis-0` 保留并重新挂载，数据不丢失。升级镜像前先按
  §4.1 备份 PostgreSQL；`serviceName`、`selector`、`podManagementPolicy`、
  `volumeClaimTemplates` 为 StatefulSet 不可变字段，若需修改需
  `kubectl delete statefulset <name> --cascade=orphan` 后重新 apply（保留 PVC），
  详见 `control-plane/deploy/kubernetes/README.md`。
- 验证命令：

  ```bash
  kubectl --context kind-substrate -n vela-control-plane get statefulset,pvc,pod
  kubectl --context kind-substrate -n vela-control-plane rollout status statefulset/postgres
  kubectl --context kind-substrate -n vela-control-plane rollout status statefulset/redis
  ```

旧 lab 安装使用 `Deployment postgres|redis` + 独立 PVC `postgres-data`/
`redis-data`。StatefulSet 的 `volumeClaimTemplates` 不能引用已有 PVC（新 Pod
会创建空的 `data-postgres-0`/`data-redis-0`），且旧 Deployment 与新 StatefulSet
selector 标签相同，不能并存。迁移步骤（详细命令见
`control-plane/deploy/kubernetes/README.md` 对应章节）：

1. `backup-postgres.sh` 备份并用 `restore-postgres.sh --drill` 校验；Redis 如需
   保留 AOF/streams，先从旧 `redis-data` 卷复制 `/data`（否则空卷重建后由 PG
   outbox 重新投递）。
2. 将四个 control-plane Deployment 缩容到 0 并等待 Pod 退出。
3. 删除旧 `deployment/postgres|redis` 以及（备份校验通过后）旧 PVC
   `postgres-data`/`redis-data`；删除前确认存储类回收策略，必要时先导出数据。
4. 运行 `deploy-all.sh` 创建 StatefulSet 并通过迁移 Job；随后再次缩容应用，
   用 `restore-postgres.sh --live <dump> --yes` 恢复备份（脚本按
   `app=postgres` 选中稳定 Pod `postgres-0`），恢复应用副本数并按需重跑迁移。
5. 验证 `statefulset,pvc,pod` 及 `vela.schema_migrations` 版本。

> 新装环境无需迁移：首次启动时 StatefulSet 会自动创建 `data-postgres-0` /
> `data-redis-0`。`deploy-all.sh` 的 preflight 会拒绝未迁移的旧 Deployment/
> 独立 PVC，防止静默从空卷启动。

---

## 2. TLS 网关与证书

### 2.1 生成自签证书并创建 Secret

在服务器上（`/root/workspace/vela-deploy/secrets/tls` 为默认输出目录）：

```bash
cd <vela-repo-root>   # 仓库根目录
control-plane/deploy/scripts/gen-self-signed-cert.sh
# 可选参数: [OUT_DIR] --days 365 --force
```

脚本行为：

- `umask 077`，目录 700；生成 `tls.key`（600，RSA 2048）和 `tls.crt`
  （644，CN=`vela.local`）。
- SAN：`vela.local`、`localhost`、`gateway`、
  `gateway.vela-control-plane.svc`、
  `gateway.vela-control-plane.svc.cluster.local`、
  `*.vela-control-plane.svc.cluster.local`、`IP:127.0.0.1`（最后一项便于
  `curl --cacert ... https://127.0.0.1:8443` 做 port-forward 验证）。
- **不会自动 apply**；脚本打印建议的 Secret 创建命令。按提示执行：

```bash
kubectl --context kind-substrate -n vela-control-plane \
  create secret tls vela-tls \
  --cert=/root/workspace/vela-deploy/secrets/tls/tls.crt \
  --key=/root/workspace/vela-deploy/secrets/tls/tls.key \
  --dry-run=client -o yaml | kubectl --context kind-substrate apply -f -

kubectl --context kind-substrate apply -f control-plane/deploy/kubernetes/gateway.yaml
kubectl --context kind-substrate -n vela-control-plane rollout status deploy/gateway
```

注意：

- Secret 类型为 `kubernetes.io/tls`，key 为 `tls.crt` / `tls.key`；gateway
  以 `defaultMode: 0440` + pod `fsGroup: 101` 只读挂载到 `/etc/nginx/tls`。
- nginx 以非 root uid/gid 101 运行（`readOnlyRootFilesystem: true`，
  `/tmp` 为 emptyDir），用的是官方 `nginx:1.27-alpine` 镜像但通过
  `command: ["nginx", "-g", "daemon off;"]` 跳过 entrypoint 脚本，配置来自
  ConfigMap `gateway-nginx` 挂载为 `/etc/nginx/nginx.conf`。
- 网关把 `X-Forwarded-Proto: https` 固定传给 console（console nginx 再传给
  control-plane），因此 `CONTROL_SESSION_COOKIE_SECURE=auto` 会自动给会话
  cookie 加 `Secure`。

### 2.2 网关验证（port-forward）

终端 A：

```bash
kubectl --context kind-substrate -n vela-control-plane port-forward svc/gateway 8443:443
```

终端 B（使用生成的证书作为 CA，证书 SAN 含 127.0.0.1）：

```bash
CERT=/root/workspace/vela-deploy/secrets/tls/tls.crt

# 1) 健康检查（TLS 握手 + nginx 存活）
curl -sS --cacert "$CERT" -D - https://127.0.0.1:8443/healthz
# 期望: HTTP/2 200 / HTTP/1.1 200，body "ok"

# 2) 会话端点（未登录也应返回 JSON，而不是 502/404）
curl -sS --cacert "$CERT" -D - https://127.0.0.1:8443/api/auth/session
# 期望: 200 {"tenant":null,"admin":null}（或已登录时为对象）
```

验证 `X-Forwarded-Proto: https` 与 `Secure` cookie（不要让真实 key/token
进入 shell history 或日志，用环境变量）：

```bash
# 使用 tenant API key 登录（示例；key 通过安全渠道注入环境变量）
curl -sS --cacert "$CERT" -c /tmp/vela-cookies.txt -D /tmp/vela-login.headers \
  -H 'Content-Type: application/json' \
  -d "{\"apiKey\":\"${VELA_API_KEY}\"}" \
  https://127.0.0.1:8443/api/auth/tenant/login
grep -i '^set-cookie:' /tmp/vela-login.headers
# 期望看到 vela_tenant_session=...; Path=/; HttpOnly; SameSite=Lax; Secure

# 清理本机临时 cookie/header 文件
rm -f /tmp/vela-cookies.txt /tmp/vela-login.headers
```

如果 cookie 没有 `Secure`：检查 gateway 是否被访问到（gateway 配置固定了
`proxy_set_header X-Forwarded-Proto https;`）、console nginx 是否覆盖了该
header、或是否误把 `CONTROL_SESSION_COOKIE_SECURE` 设为 `false`。

补充检查：

```bash
# 证书链、有效期、SAN
openssl x509 -in "$CERT" -noout -dates -ext subjectAltName
# 网关 pod / 日志
kubectl --context kind-substrate -n vela-control-plane get pods -l app=gateway
kubectl --context kind-substrate -n vela-control-plane logs deploy/gateway --tail=50
# 网关到 console 的连通性（NetworkPolicy 允许 gateway → console Pod:8080；Service 仍为 80）
```

### 2.3 证书轮换

自签（lab）：

```bash
control-plane/deploy/scripts/gen-self-signed-cert.sh --days 825 --force
kubectl --context kind-substrate -n vela-control-plane \
  create secret tls vela-tls \
  --cert=/root/workspace/vela-deploy/secrets/tls/tls.crt \
  --key=/root/workspace/vela-deploy/secrets/tls/tls.key \
  --dry-run=client -o yaml | kubectl --context kind-substrate apply -f -
kubectl --context kind-substrate -n vela-control-plane rollout restart deployment/gateway
kubectl --context kind-substrate -n vela-control-plane rollout status deployment/gateway
```

nginx 只在启动/重载时读取证书文件，**Secret 更新后必须重启 gateway**
（或 `nginx -s reload`，但非 root/只读 rootfs 下直接 rollout restart 最稳妥）。
轮换后重做 §2.2 验证。

生产环境：

- 使用真实证书/内部 CA；`vela-tls` Secret 建议由 cert-manager
  （`Certificate` + `ClusterIssuer`）或内部签发流程管理，SAN 覆盖真实域名
  （如 `vela.example.com`）。cert-manager 会自动更新 Secret 内容，但同样需要
  触发 gateway 重启/重载（可用 reloader sidecar/controller 或在证书续期时
  `kubectl rollout restart deployment/gateway`）。
- 有 ingress-nginx 时使用 `ingress.yaml`：Ingress 用 `vela-tls` 终止浏览器
  TLS，并通过 `backend-protocol: HTTPS` 转发到 `gateway:443`（仍保留 console
  NetworkPolicy 的 `app: gateway` 约束）。把示例 host `vela.example.com`
  改为真实域名；生产建议把 `proxy-ssl-verify` 改为 `"on"` 并要求 gateway
  后端证书可信（或改为启用 ssl-passthrough 的直通方案，见 ingress.yaml
  注释）。`gateway.yaml` 与 `ingress.yaml` 的取舍：无 Ingress Controller 用
  `gateway.yaml` + 端口转发/NodePort/LB；有 ingress-nginx 时保留 gateway
  Deployment/Service 并叠加 `ingress.yaml`。

---

## 3. 监控与告警

### 3.1 部署

```bash
kubectl --context kind-substrate apply -f control-plane/deploy/kubernetes/control-plane.yaml
kubectl --context kind-substrate apply -f control-plane/deploy/kubernetes/monitoring.yaml
kubectl --context kind-substrate -n vela-monitoring rollout status deploy/prometheus
kubectl --context kind-substrate -n vela-monitoring get pods,pvc,svc
```

说明：

- Prometheus 位于独立 namespace `vela-monitoring`（ServiceAccount
  `prometheus` + ClusterRole/ClusterRoleBinding 仅 `pods/services/endpoints`
  的 get/list/watch，用于 pod SD）。
- 配置：`vela-api` 与 `vela-workers` 都用 pod SD（namespace
  `vela-control-plane`，label `app=vela-control-plane`，port 9090）抓取：
  `vela-api` 选 `component=api`，`vela-workers` 选
  `component in dispatcher|reconciler|relay`；API 主端口 8080 在启用专用
  metrics listener 后对 `/metrics` 返回 404，因此也必须抓 9090。另抓
  Prometheus 自身。
- 数据保存在 PVC `prometheus-data`（5Gi，集群默认 local-path），保留 15d；
  Pod 以 uid 65534（nobody）+ `fsGroup: 65534` 运行，只读根文件系统，
  `/prometheus` 与 `/tmp` 可写。
- 告警规则在 ConfigMap `vela-alert-rules`（`/etc/prometheus/rules/vela-alerts.yml`），
  修改 ConfigMap 后需 `kubectl -n vela-monitoring rollout restart deploy/prometheus`。

NetworkPolicy 收紧：

- `vela-control-plane` 中 `allow-api` / `allow-dispatcher` / `allow-reconciler`
  / `allow-relay` 的 **9090** ingress 已从 `0.0.0.0/0` 改为仅允许来自
  `kubernetes.io/metadata.name: vela-monitoring` 的 Pod；8080 API ingress
  保持开放（由 console/gateway 及内部访问）。
- `vela-monitoring` 自带 `default-deny` + `allow-dns` +
  `allow-prometheus-ingress`（9090，lab 允许 0.0.0.0/0 便于 port-forward/UI，
  生产应限制来源）+ `allow-prometheus-egress`（DNS + 到 `vela-control-plane`
  中 `app=vela-control-plane` 的 9090 + 自身 9090；API 的 8080 不抓取）。
- 如果监控 UI 打不开或 target down，先确认 `control-plane.yaml` 的 netpol
  更新已 apply（`kubectl -n vela-control-plane get networkpolicy allow-api -o yaml`
  应看到 `vela-monitoring` namespaceSelector）。

### 3.2 访问与验证

```bash
# 终端 A
kubectl --context kind-substrate -n vela-monitoring port-forward svc/prometheus 9090:9090
```

终端 B：

```bash
# 就绪/健康
curl -sS http://127.0.0.1:9090/-/ready
curl -sS http://127.0.0.1:9090/-/healthy

# targets：vela-api 应为 up；vela-workers 应有 dispatcher/reconciler/relay 的 pod target 且 up
curl -sS 'http://127.0.0.1:9090/api/v1/targets?state=active' | python3 -m json.tool | less

# 规则与告警状态：应出现 group "vela" 及 16 条规则
curl -sS http://127.0.0.1:9090/api/v1/rules | python3 -m json.tool | less
curl -sS http://127.0.0.1:9090/api/v1/alerts | python3 -m json.tool | less
```

Graph UI：`http://127.0.0.1:9090/graph`。快速验证指标存在：

```bash
curl -sS 'http://127.0.0.1:9090/api/v1/label/__name__/values' |
  python3 -c 'import json,sys; ns=json.load(sys.stdin)["data"]; print([n for n in ns if n.startswith("vela_")])'
```

如果 `vela-workers` 没有 target：确认 worker Deployment 的 Pod 带
`app: vela-control-plane` + `component: dispatcher|reconciler|relay` 且容器端口
9090（`control-plane-config` 的 `CONTROL_METRICS_LISTEN_ADDR=0.0.0.0:9090`），
确认 `vela-monitoring` 的 ClusterRole 绑定到了 `vela-monitoring/prometheus`，
并检查 Prometheus 日志。

### 3.3 告警列表

告警组 `vela`（全部带 `severity` 与 `summary`/`description`）：

| 告警 | 条件（PromQL 概要） | 严重级别 | 含义/首要排查 |
| --- | --- | --- | --- |
| `VelaProvisionCapacityExhausted` | `increase(vela_provision_total{outcome="capacity"}[10m]) > 0` | critical | dedicated actor 容量不足（ate-api `ResourceExhausted`），请求 503；扩容 WorkerPool |
| `VelaProvisionQuotaExceeded` | `increase(...{outcome="quota"}[10m]) > 0` | warning | 达到 per-agent aggregate 配额；调 `CONTROL_DEDICATED_MAX_AGGREGATES_PER_AGENT` 或清理 |
| `VelaProvisionFailures` | `rate(...{outcome=~"failed\|timeout"}[5m]) > 0.01` for 5m | warning | provisioning 失败/超时；查 AccessPolicy、ate-api、日志 `aggregate.provision` |
| `VelaProvisionDurationHigh` | provisioning P95 > 30s for 5m | warning | provisioning 延迟高；查 WorkerPool/ate-api 延迟 |
| `VelaActorLost` | `increase(vela_aggregate_lost_total[10m]) > 0` | warning | Actor 丢失/UID 漂移（`not_found`/`uid_drift`）；见 §7 |
| `VelaAggregateResumeFailed` | `increase(vela_aggregate_resume_total{outcome=~"failed\|capacity"}[10m]) > 0` | warning | resume 失败/容量不足 |
| `VelaAggregateSuspendFailed` | `increase(vela_aggregate_suspend_total{outcome="failed"}[10m]) > 0` | warning | idle suspend 失败（busy 不计入） |
| `VelaEgressUpdateFailed` | `increase(vela_aggregate_egress_update_total{outcome="failed"}[10m]) > 0` | warning | egress 模板漂移更新失败（busy 不计入） |
| `VelaAggregateDeleteFailed` | `increase(vela_aggregate_delete_total{outcome="failed"}[10m]) > 0` | warning | 自动删除失败，aggregate 留在 `deleting` 等 reconciler 补偿 |
| `VelaAggregateResetFailed` | `increase(vela_aggregate_reset_total{outcome="failed"}[10m]) > 0` | warning | 手动 reset 失败 |
| `VelaDispatchFailures` | `sum by (reason)(increase(vela_dispatch_failures_total[10m])) > 0` | warning | dispatcher 派发失败（resolve/ready/admission/resume/other） |
| `VelaDispatchDeferred` | `sum by (reason)(increase(vela_dispatch_deferred_total[10m])) > 0` | info | 失败后进入 backoff 重试；持续出现需排查 |
| `VelaCallbackOutboxPendingGrowth` | `sum(vela_callback_outbox_pending) > 100` 且 30m 增长 > 20%（for 15m） | warning | 回调 outbox 待投递积压持续增长；见 §7 回调投递与死信处置 |
| `VelaCallbackDeadDeliveries` | `increase(vela_callback_dead_total[15m]) > 5` | warning | 15m 内进入死信的回调超过 5 条；按 `lastError` 与 endpoint 状态排查后从 API/Console 重投 |
| `VelaHTTP5xxRate` | 5xx 比例 > 5%（5m，for 5m） | critical | API 5xx 比例过高 |
| `VelaTargetDown` | `up{job=~"vela-api\|vela-workers"} == 0` for 2m | critical | Prometheus 抓不到 API/worker target |

验证规则已加载且无语法错误：`/api/v1/rules` 中 group `vela` 下应可见上述
16 条规则（`health: ok`）。若想本地校验配置/规则，可在有 promtool 的环境执行
`promtool check config /etc/prometheus/prometheus.yml` 与
`promtool check rules /etc/prometheus/rules/vela-alerts.yml`（容器内或本地均可；
本仓库清单已通过 YAML 语法检查与 PromQL 人工核对）。

### 3.4 Grafana dashboard

- 文件：`control-plane/deploy/monitoring/grafana-dashboard.json`（合法 JSON，
  含 `__inputs`/`templating` datasource `${DS_PROMETHEUS}`）。
- 导入：Grafana → Dashboards → Import → 上传该 JSON（或粘贴内容）→ 选择
  Prometheus 数据源（若集群内有 Grafana，数据源 URL 可指向
  `http://prometheus.vela-monitoring.svc.cluster.local:9090`）→ Import。
- 覆盖面板：API 请求率按 route/status、5xx 比例、延迟 P95/P99、活跃 SSE 连接、
  dispatch attempts/failures/deferred、provision outcomes 与 duration 分位数、
  aggregate suspend/resume/egress/lost/delete/reset、submitted/terminal 请求、
  provisioning reclaimed/retry、Go goroutines/memory。
- 指标名与 `docs/observability.md` 一致（`vela_http_requests_total`、
  `vela_http_request_duration_seconds_bucket`、`vela_sse_connections_active`、
  `vela_dispatch_*`、`vela_provision_*`、`vela_aggregate_*` 等）。

### 3.5 回调投递指标

`reconciler` 进程内的回调投递器暴露以下低基数指标（`docs/callbacks.md` §7）：

| 指标 | 类型 / 标签 | 含义 |
| --- | --- | --- |
| `vela_callback_deliveries_total{event,outcome}` | counter；`event`=`request.completed\|request.failed\|request.waiting`，`outcome`=`delivered\|retry\|dead` | 每次投递结果计数（成功、进入重试、进入死信） |
| `vela_callback_delivery_duration_seconds` | histogram | 单次投递耗时（含网络等待，不含排队等待） |
| `vela_callback_outbox_pending` | gauge | 当前 `pending`/`delivering` 行数（每轮投递后刷新） |
| `vela_callback_dead_total` | counter | 进入 `dead` 的累计次数（重投成功后再次死信会再次累加） |

`last_error` 只记录低基数代码：`timeout`、`network`、`blocked`、`http_status`、
`secret_unavailable`、`endpoint_disabled`、`endpoint_deleted`、`gone`；不会记录
响应体、payload、endpoint URL 或 secret。`dead` 行保留 30 天、`delivered` 行保留
7 天，由 reconciler 清理任务周期删除；过期前可在 API/Console 查看或重投。

---

## 4. PostgreSQL 备份与恢复演练

### 4.1 备份

```bash
control-plane/deploy/scripts/backup-postgres.sh
# 常用参数: --context kind-substrate --namespace vela-control-plane \
#   --deploy postgres --dir /root/workspace/vela-deploy/backup --keep 7
# 支持 --dry-run（只打印计划，不访问集群）
# 或使用 Makefile 目标（BACKUP_DIR 可覆盖）：
#   make -f control-plane/deploy/Makefile backup
```

脚本行为与验证点：

- 在 `app=postgres` 的 Running pod（容器 `postgres`）内执行
  `pg_dump -U vela -d vela -Fc -Z 6 --no-owner`，保留授权和撤权。stdout 直接
  重定向到宿主机文件（二进制安全）；先写临时文件，成功后才改名为
  `vela-<UTC timestamp>.dump`。
- 校验文件非空，并在 pod 内用 `pg_restore --list` 验证归档可读；失败会清理
  半成品并退出非 0。
- 文件权限 `600`（`umask 077`），输出路径、字节数、人类可读大小、sha256。
- 保留最近 `--keep`（默认 7）份 `vela-*.dump`，按文件名 UTC 时间戳排序后
  清理更旧的备份。
- 前置条件：kubectl 可访问目标 context、postgres pod Running（StatefulSet
  稳定 Pod `postgres-0`，脚本通过 `app=postgres` label 选中，无需修改参数）、
  pod 内有 `pg_dump`/`pg_restore`；不修改线上数据库。

建议在服务器用 cron/systemd timer 定期执行（示例，按实际路径调整）：

```cron
0 3 * * * <vela-repo-root>/control-plane/deploy/scripts/backup-postgres.sh >> /var/log/vela-backup.log 2>&1
```

### 4.2 恢复演练（`--drill`，不触碰线上库）

```bash
# 取最新备份文件
DUMP=$(ls -1t /root/workspace/vela-deploy/backup/vela-*.dump | head -1)
control-plane/deploy/scripts/restore-postgres.sh --drill "$DUMP"
# 或使用 Makefile 目标（自动取 BACKUP_DIR 中最新的 vela-*.dump）：
#   make -f control-plane/deploy/Makefile restore-drill
```

脚本行为：

1. 在目标集群预先创建归档使用的迁移和运行角色。脚本在创建临时库之前检查
   `vela` schema 所有者以及对象授权、默认授权和行级策略引用的角色。缺少角色时
   列出名称并退出；
2. 在 postgres pod 内创建临时库 `vela_restore_drill_<UTC 时间戳>`（owner `vela`）。
   脚本以归档中的 `vela` schema 所有者执行 `pg_restore --no-owner --role=...`，
   保留对象授权和撤权；
3. 执行 sanity 查询并打印：
   - `SELECT COALESCE(max(version),0) FROM vela.schema_migrations;`
     （应与归档的 schema 版本一致）；
   - 对已拆分数据库角色的归档，校验 `vela_control_runtime` 有 `vela` schema
     的 `USAGE` 权限，并要求目标集群已创建 `vela_control_app` 登录角色。脚本在
     临时库上给该登录角色显式授予数据库级 `CONNECT`；
   - `vela.agents`、`vela.agent_requests` 计数；
   - 可选 `vela.tenants`、`vela.aggregate_bindings`、`vela.console_sessions`
     计数（旧 schema 不存在时显示 `n/a`）；
4. 成功或失败都会在退出时尝试 `DROP DATABASE` 清理临时库（失败会打印
   WARN 要求手工删除）；
5. **绝不连接/修改线上 `vela` 库**。

演练通过标准：退出码 0；schema 版本符合预期；agents/requests 计数与备份
时刻相符（或可解释）；再次查询确认无残留临时库：

```bash
kubectl --context kind-substrate -n vela-control-plane exec -c postgres pod/postgres-0 -- \
  psql -U vela -d postgres -Atc \
  "SELECT datname FROM pg_database WHERE datname LIKE 'vela_restore%';"
# 期望输出为空
```

### 4.3 生产恢复（`--live`，危险操作）

只有在确认数据损坏/需要回滚且已完成以下准备时才使用：

1. 先做一次全新备份（`backup-postgres.sh`）；
2. 选择维护窗口，停止控制面写入：
   ```bash
   kubectl --context kind-substrate -n vela-control-plane scale deployment \
     control-plane-api control-plane-relay control-plane-dispatcher control-plane-reconciler --replicas=0
   kubectl --context kind-substrate -n vela-control-plane wait --for=delete pod \
     -l app=vela-control-plane --timeout=120s
   ```
3. 确认恢复命令（不带 `--yes` 时脚本只打印警告和步骤并退出 1，不会修改数据）：
   ```bash
   control-plane/deploy/scripts/restore-postgres.sh --live "$DUMP"
   ```
4. 正式执行：
   ```bash
   control-plane/deploy/scripts/restore-postgres.sh --live "$DUMP" --yes
   ```

脚本的安全设计：

- 若控制面 Deployment 仍有 replicas 或仍有 Running 的 control-plane pod，脚本
  拒绝执行（退出 2）；确实确认无写入时可显式 `--allow-running`（不推荐）。
- 创建 staging 库前执行与演练相同的角色预检。若 `vela_control_app` 已配置，
  在切换前显式授予 `CONNECT`，授权随 staging 库重命名生效。归档不包含数据库级
  ACL，部署如限制了 `PUBLIC` 的访问，请在恢复后、重启应用前重应用该限制。
- 不直接在线上库上恢复：先创建 staging 库
  `vela_restore_live_<时间戳>` 恢复并做 sanity 检查；通过后终止旧库连接，
  将旧 `vela` 重命名为 `vela_pre_restore_<时间戳>` 作为回滚备份，再把 staging
  库重命名为 `vela`。若第二次重命名失败会尝试把旧库改回 `vela`。
- 旧库保留不自动删除：验证新库正常后手工删除：
  ```bash
  kubectl --context kind-substrate -n vela-control-plane exec -c postgres pod/postgres-0 -- \
    psql -U vela -d postgres -c 'DROP DATABASE "vela_pre_restore_<时间戳>";'
  ```
- 恢复后按脚本提示把 4 个 Deployment 恢复到原副本数（lab：api=2、relay=1、
  dispatcher=2、reconciler=1）；如果 dump 的 schema 版本低于当前二进制要求，
  先运行迁移 Job（`migrate.yaml`）再启动 Deployment；最后验证
  `rollout status`、`/readyz`、`/healthz` 和关键 API。

生产注意事项：`--live` 是破坏性操作；不要在未验证 dump 可读（先跑 `--drill`）
的情况下执行；操作期间不要有租户请求；保留旧库直到新库验证通过并完成一次
新备份。

---

## 5. 密钥与证书轮换

### 5.1 Tenant API key

- **签发**（admin 权限；明文只返回一次，绝不记录日志）：
  ```bash
  # 注意：不要在命令行/历史里暴露 ADMIN_TOKEN；通过环境变量传入
  curl -sS -H "Authorization: Bearer ${ADMIN_TOKEN}" \
    -H 'Content-Type: application/json' -X POST \
    "$BASE/admin/v1/tenants/vela/api-keys"
  ```
  或在 Console Admin 页面签发。
- 客户端切换到新 key 后，**吊销旧 key**：
  ```bash
  curl -sS -H "Authorization: Bearer ${ADMIN_TOKEN}" -X DELETE \
    "$BASE/admin/v1/tenants/vela/api-keys/<keyId>"
  ```
- 效果：旧 key 立即 401；绑定该 key 的 console tenant session 在同一事务中
  被 revoke（立即失效）；审计事件 `api_key.issue` / `api_key.revoke`
  （`audit=true`、`audit_result`、`tenant_id`、`key_id`）。
- Console 中也可通过 Admin 页面完成签发/吊销；轮换后提示用户重新登录。

### 5.2 Admin token

```bash
# 1) 预演：只打印新 token 长度与 sha256 指纹，不修改集群、不打印明文
control-plane/deploy/scripts/rotate-admin-token.sh

# 2) 正式轮换（更新 Secret control-plane-secrets 的 admin-token，滚动重启 control-plane-api）
control-plane/deploy/scripts/rotate-admin-token.sh --apply
# 或使用 Makefile 目标（等价于 --apply，可加 EXTRA_ARGS=--print/--verify）：
#   make -f control-plane/deploy/Makefile rotate-admin-token
# 需要把新明文记录给操作员时额外加 --print（只打印一次）；可选 --verify 做 /readyz 校验

# 3) 需要时从 Secret 取回明文（注意终端/历史安全）：
kubectl --context kind-substrate -n vela-control-plane get secret control-plane-secrets \
  -o jsonpath='{.data.admin-token}' | base64 -d; echo
```

影响与注意：

- 新 token 为 64 位 hex（`openssl rand -hex 32`，≥32 字符）；
- patch payload 通过 stdin 传给 kubectl（不出现在进程参数中）；默认不打印明文，
  不写临时文件/日志；
- **旧 admin 浏览器会话立即失效**：admin session 绑定
  `sha256(CONTROL_ADMIN_TOKEN)`（`vela.console_sessions`）；
- 旧 bearer admin token 在新 Pod rollout 完成后失效（滚动期间旧 Pod 可能仍
  接受旧 token，属正常过渡）；
- `control-plane-relay` / `dispatcher` / `reconciler` **不需要** admin token，
  无需重启；
- Console 管理员需要用新 token 重新登录；
- 建议低峰期执行并观察 `kubectl -n vela-control-plane rollout status deploy/control-plane-api`
  与 API 日志/审计（`session.login_denied`、`auth.denied`）。

### 5.3 Pod identity（projected certificate）

- control-plane API/dispatcher/reconciler 通过 projected volume 获取
  PodCertificate（`/run/podidentity.podcert.ate.dev/credential-bundle.pem`）与
  Service DNS 信任 bundle（`/run/servicedns.podcert.ate.dev/trust-bundle.pem`）；
  kubelet 在证书到期前自动轮换 projected 凭证，无需手工轮换。
- control-plane 在每次握手时重新读取证书/CA（`CONTROL_ACTOR_CLIENT_CERT`、
  `CONTROL_ACTOR_SERVER_CA`），因此自动轮换不需要重启 Pod。
- 验证：
  - `kubectl --context kind-substrate -n vela-control-plane get deploy control-plane-api -o yaml`
    确认 projected volumes 与 signerName（`podidentity.podcert.ate.dev/identity`、
    `servicedns.podcert.ate.dev/identity`）正常；
  - 观察 `kubectl -n vela-control-plane get podcertificaterequests`（如可读）或
    pod events；确认控制面调用 ate-api/router 成功（provision/resume 成功、
    无 TLS/mTLS 连接错误）；
  - 若控制面 Pod 报证书/身份错误，检查 kubelet 与 signer 控制器状态、Pod 是否
    被重新创建；不要手工拷贝私钥。
- control-plane 镜像为 scratch（无 shell），排查优先看 Pod spec/events 与
  control-plane JSON 日志，不要假设可 `kubectl exec` 进入容器。

### 5.4 TLS 证书

见 §2.3：自签用 `gen-self-signed-cert.sh --force` + 重建 `vela-tls` Secret +
`rollout restart deployment/gateway`；生产用 cert-manager/真实证书，更新后同样
需要重启/重载 gateway，并重新执行 §2.2 验证。不要把证书/私钥提交到 git。

---

## 6. 本地 Registry tag 清理与 blob GC

脚本：`control-plane/deploy/scripts/gc-registry.sh`（默认 `--registry
http://localhost:5001`，默认 repo `vela/vela-control-plane`、
`vela/vela-runtime` 与 `vela/vela-console`；依赖 bash + curl + python3，无需
jq）。

### 6.1 清理规则

- 默认 **dry-run**，只有显式 `--apply` 才发送 `DELETE`。
- 必须提供 `--keep <repo:tag>`（可多次）或 `--keep-latest`；
  - `--keep-latest` 明确规则：每个 repo 保留 `latest`（若存在）**以及**镜像
    config blob 中 `created` 时间戳最新的那个 tag；
  - 也支持混用 `--keep-latest` 与 `--keep`。
- 通过 `GET /v2/<repo>/tags/list` 列 tag；对每个 tag 用 `HEAD`（回退 `GET`）
  manifest 获取 `Docker-Content-Digest`；删除用
  `DELETE /v2/<repo>/manifests/<digest>`。
- **共享 digest 保护**：多个 tag 指向同一 manifest digest 时，只要其中任一
  tag 被保留，整个 digest（及所有同 digest tag）都保留，避免误删保留 tag 的
  镜像。
- **防止清空仓库**：如果某个 repo 没有任何匹配到的保留 tag，脚本会跳过该 repo
  并警告（不会删除其全部 tag）；没有任何保留规则时直接拒绝执行。
- 删除失败或 HTTP 非 2xx 会记录并以非 0 退出。

### 6.2 使用示例

```bash
# 1) 预演：按显式 tag 保留（默认覆盖三个 repo，含 console）
control-plane/deploy/scripts/gc-registry.sh \
  --keep vela/vela-control-plane:sha-abc1234 \
  --keep vela/vela-runtime:sha-def5678 \
  --keep vela/vela-console:sha-console1234 \
  --dry-run

# 2) 预演：每个 repo 保留 latest + 最新创建时间的 tag
control-plane/deploy/scripts/gc-registry.sh --keep-latest --dry-run

# 3) 确认输出后正式删除
control-plane/deploy/scripts/gc-registry.sh --keep-latest --apply

# 4) 只处理指定 repo / 指定 registry
control-plane/deploy/scripts/gc-registry.sh \
  --registry http://localhost:5001 \
  --repo vela/vela-control-plane \
  --keep vela/vela-control-plane:latest --apply
```

建议：清理前记录当前部署使用的镜像 tag/digest（至少保留当前可用版本和上一个
已知可用版本），避免回滚时目标 tag 已被删除。删除 manifest 是即时的，但
**不会释放 blob 磁盘空间**。

### 6.3 Blob GC（手工，脚本不自动执行）

manifest/tag 删除只移除引用；blob 回收需在 **registry 容器内**运行
`bin/registry garbage-collect`。先确认容器名与配置路径（脚本末尾也会打印）：

```bash
# 1) 找到 registry 容器与镜像
docker ps --format '{{.Names}}\t{{.Image}}' | grep -i registry

# 2) dry-run 查看将回收的 blobs
docker exec <registry-container> bin/registry garbage-collect --dry-run /etc/docker/registry/config.yml

# 3) 正式回收（最稳妥：先停 registry 或以 read-only 模式运行；按实际部署调整）
docker exec <registry-container> bin/registry garbage-collect /etc/docker/registry/config.yml

# 4) 可选（distribution >= 2.7）：同时删除 untagged manifests
docker exec <registry-container> bin/registry garbage-collect --delete-untagged /etc/docker/registry/config.yml
```

执行前用 `docker inspect <registry-container>` 确认配置文件路径与 volume，
必要时先备份 registry 数据目录；GC 期间避免并发 push/删除。

### 6.4 脚本回归测试（本地伪造 registry，无需集群）

`gc-registry.sh` 的回归测试会在 `127.0.0.1` 临时端口启动 Python 标准库伪造的
registry HTTP 服务（覆盖 `/v2/_catalog`、`tags/list`、manifest HEAD/GET/DELETE、
config blob），不会访问真实 registry 或集群：

```bash
bash control-plane/deploy/scripts/tests/gc-registry-test.sh
```

覆盖：默认三个 repo（含 `vela/vela-console`）dry-run 不发送 DELETE、`--apply`
仅删除未保留 digest 且保护共享 digest、无匹配保留 tag 的 repo 跳过不删空、
`--keep-latest`（按 config `created` 取最新 tag + `latest`）、显式 `--repo`
只处理指定 repo、`--help` 列出默认 repo。测试结束会清理临时目录与后台进程。

---

## 7. 常见故障处置

先看对应指标/告警，再看审计 JSON 日志（所有控制面组件 stdout 输出 JSON，
含 `audit=true`、`audit_event`、`audit_result`）：

```bash
kubectl --context kind-substrate -n vela-control-plane logs \
  deploy/control-plane-api --tail=200 | \
  python3 -c 'import sys,json
for l in sys.stdin:
    try: d=json.loads(l)
    except: continue
    if d.get("audit"): print(d)' | less
# 或 kubectl logs ... | jq 'select(.audit == true and .audit_event == "aggregate.capacity_exhausted")'
# 注意：日志中绝不包含 token/key/密码/cookie；不要打印/粘贴敏感行。
```

### 7.1 回调投递与死信处置

适用告警：`VelaCallbackOutboxPendingGrowth`（outbox pending 持续增长）、
`VelaCallbackDeadDeliveries`（dead 速率异常）。先看指标与审计日志，再决定是否
修复 endpoint 或重投；回调失败不会改变请求终态，但接收方可能收不到通知。

安全与签名要点：

- 投递 secret 用 Policy Hook 的密钥环加密存储（
  `CONTROL_POLICY_SECRET_KEY[_PREVIOUS/_VERSION]`），API/Console/日志永不返回
  明文 secret、密文或 payload；查询投递记录时也只返回安全字段（无 payload、
  无 endpoint URL）。
- 缺少/错误密钥时已有 endpoint 的投递以 `last_error=secret_unavailable` 失败并
  按退避重试，最终进死信；修复密钥配置（必要时滚动重启 API/worker）后重投。
- 轮换 secret 用 admin `PATCH /admin/v1/tenants/:tenantId/callback-endpoints/:id`
  传新的 `secret`（不传则保留）。接收方校验 `X-Vela-Signature:
  v1=<hex(HMAC-SHA256(secret, timestamp + "." + rawBody))>`，拒绝
  `|now - X-Vela-Timestamp| > 300s`；投递至少一次，可能重复/乱序，必须以
  `X-Vela-Delivery-Id` 幂等（重投保持同一 delivery id）并以
  `occurredAt`/`GET /v1/requests/:id` 为准。
- 出站只允许 https，建连时做 IP 校验（`blocked` 表示被 netguard 拦截）；内网
  endpoint 需加入 `CONTROL_CALLBACK_ALLOWLIST`，不要为排障关闭校验或记录原始
  payload。日志只含 tenant/request/delivery/event/lastError 等低基数标识。

排查与重投：

```bash
# 1) 看指标（通过 Prometheus port-forward 后；或直接 kubectl port-forward 9090）
curl -sS 'http://127.0.0.1:9090/api/v1/query' \
  --data-urlencode 'query=sum(vela_callback_outbox_pending)'
curl -sS 'http://127.0.0.1:9090/api/v1/query' \
  --data-urlencode 'query=sum by (event,outcome) (increase(vela_callback_deliveries_total[15m]))'
curl -sS 'http://127.0.0.1:9090/api/v1/query' \
  --data-urlencode 'query=sum(increase(vela_callback_dead_total[15m]))'

# 2) 租户 API 查看投递/死信（tenant key 或用 Console 会话；分页支持 status/event/requestId/endpointId）
curl -sS -H "Authorization: Bearer $TENANT_API_KEY" \
  "https://<vela-host>/v1/callback-deliveries?status=dead&limit=50"
curl -sS -H "Authorization: Bearer $TENANT_API_KEY" \
  "https://<vela-host>/v1/callback-deliveries?requestId=<request-uuid>"

# 3) admin API 查看指定租户（admin token 或 admin 会话）
curl -sS -H "Authorization: Bearer $ADMIN_TOKEN" \
  "https://<vela-host>/admin/v1/tenants/<tenantId>/callback-deliveries?status=dead&limit=50"

# 4) 修复原因后重投单条 dead 记录（保持同一 delivery id；仅 dead 可重投）
curl -sS -X POST -H "Authorization: Bearer $TENANT_API_KEY" \
  "https://<vela-host>/v1/callback-deliveries/<delivery-id>/redrive"
curl -sS -X POST -H "Authorization: Bearer $ADMIN_TOKEN" \
  "https://<vela-host>/admin/v1/tenants/<tenantId>/callback-deliveries/<delivery-id>/redrive"
```

Console 操作：请求详情页显示该请求的回调投递记录；左侧「回调死信」页可按
status/event/requestId/endpointId 过滤、分页浏览并对 `dead` 记录确认后重投。
Console 写操作走 cookie 会话并自动附带 `X-CSRF-Token`；只登录 admin 时可在
「回调死信」页输入 `tenantId` 走 admin API。

常见错误与处置：

- **`last_error=http_status` / `gone`**：接收方返回非 2xx 或 410 Gone（410 立即
  死信）。确认接收方健康/URL 后重投；410 需先让接收方恢复接收或登记新 endpoint。
- **`last_error=blocked` / `timeout` / `network`**：检查 DNS/TLS/网络连通性、
  `CONTROL_CALLBACK_ALLOWLIST` 与 `CONTROL_CALLBACK_PER_ENDPOINT_CONCURRENCY`；
  确认 receiver 可达且未重定向（3xx 视为失败），再重投。
- **`last_error=secret_unavailable`**：修复
  `CONTROL_POLICY_SECRET_KEY[_PREVIOUS/_VERSION]` 并确认 API/worker 已加载；
  已有 endpoint 重投前可先 `POST .../callback-endpoints/:id/test` 验证签名。
- **重投返回 `409 callback delivery is not dead`**：记录已处于
  `pending/delivering/delivered`（可能被其他操作重投或正在重试），刷新列表确认
  即可；并发重投只有一个请求成功。
- **重投返回 `409 callback endpoint is disabled`**：admin `PATCH` 将 endpoint
  `enabled` 设为 `true` 后再重投。
- **重投返回 `409 callback endpoint is deleted`**：endpoint 删除时
  `callback_deliveries.endpoint_id` 已被置空（`ON DELETE SET NULL`），该
  delivery 不能直接重投；需要重新登记 endpoint 并让后续请求/事件产生新投递，
  旧 dead 行按 30 天保留期清理。
- **重投返回 `404`**：确认 delivery id 与租户匹配（跨租户/不存在统一 404）。
- **审计**：成功/失败都会记录 `callback.redrive`（`tenant_id`、`actor`、
  `delivery_id`、`request_id`，失败时附 `reason`/`error`）；审计与日志不包含
  payload、secret、endpoint URL 或响应体。

| 故障 | 指标 / 告警 | 审计日志 / 日志字段 | 处理步骤 |
| --- | --- | --- | --- |
| **Capacity exhausted**（dedicated actor 容量不足） | 告警 `VelaProvisionCapacityExhausted`；指标 `vela_provision_total{outcome="capacity"}`；API 返回 `503 {"error":"dedicated actor provisioning is unavailable"}`（不写 request 行，可幂等重试） | `audit_event=aggregate.capacity_exhausted`，`audit_result=failure`，字段 `tenant_id`/`agent_id`/`aggregate_id`/`actor_name`/`reason`；另有结构化 `capacity_exhausted` 日志 | 确认 WorkerPool 容量与 Worker 数量：`kubectl --context kind-substrate -n vela-runtime get workerpool runtime -o wide`；按需扩容 `kubectl --context kind-substrate -n vela-runtime patch workerpool runtime --type=merge -p '{"spec":{"replicas":<目标数>}}'`（一个 1000m worker 约对应 1 个 Actor）；确认 worker 就绪后客户端重试同一 `requestId`；检查是否接近容量上限或存在大量活跃 aggregate |
| **Quota exceeded**（per-agent aggregate 上限） | 告警 `VelaProvisionQuotaExceeded`；`vela_provision_total{outcome="quota"}`；503 `reason=quota_exceeded` | `audit_event=aggregate.quota_exceeded`，`audit_result=denied`，字段 `max_aggregates_per_agent`/`reason` | 确认该租户/Agent 的 aggregate 数量是否合理；可通过 admin API retire/reset 空闲 aggregate（`POST /admin/v1/tenants/:tenantId/agents/:agentId/aggregate-bindings/:aggregateId/retire|reset`）；或提高 `control-plane-config` 的 `CONTROL_DEDICATED_MAX_AGGREGATES_PER_AGENT` 后滚动重启 API/reconciler（注意 env 来自 ConfigMap，需重启 Pod） |
| **Actor lost / UID drift** | 告警 `VelaActorLost`；`vela_aggregate_lost_total{reason="not_found"|"uid_drift"}`；旧 binding 的 queued/admitted 请求失败（reason `actor_lost` / `actor_uid_drift`） | `audit_event=aggregate.actor_lost` / `aggregate.uid_drift`，`audit_result=failure`，字段 `tenant_id`/`agent_id`/`aggregate_id`/`actor_name`/`binding_id`/`reason` | 确认 ate-api 中 Actor 是否存在/UID 是否变化（`kubectl-ate ... get actor <name> -a vela-runtime`）；reconciler 已把 binding 标 failed，后续自动重试会用**同名**重建 Actor（复用 pi-durable harness 状态）并生成新 binding；若 Actor 被外部重建/删除导致 UID 变化，按既有流程等待重建并让客户端重试；如 harness 状态脏需要干净 harness，使用 admin `reset`（generation+1、新 actor 名）而非手工删库；反复发生需排查 WorkerPool/ate-api 稳定性 |
| **Dispatch failures / deferred** | 告警 `VelaDispatchFailures`/`VelaDispatchDeferred`；`vela_dispatch_failures_total{reason}`、`vela_dispatch_deferred_total{reason}`（`resolve`/`ready`/`admission`/`resume`/`other`）；请求 `lastError` 最终 `dispatch failed after N attempts...` | dispatcher 日志（含 tenant/request/binding 相关错误摘要，不含 payload）；API 审计可能见 agent/auth 错误 | 按 reason 排查：`resolve` 查绑定/路由/profile；`ready`/`admission` 查 Actor 健康与 ate-api 可达性（`kubectl -n ate-system get pods`、`kubectl-ate get actor`）；`resume` 查 suspended aggregate 与容量；`other` 查 DB/持久化。检查 Redis 流与 dispatcher 日志；必要时重启异常 dispatcher Pod；等待 backoff 自动重试，超过 `CONTROL_DISPATCH_MAX_ATTEMPTS` 的请求需客户端重新发起 |
| **回调 outbox 积压 / 死信增长** | 告警 `VelaCallbackOutboxPendingGrowth`、`VelaCallbackDeadDeliveries`；`vela_callback_outbox_pending`、`vela_callback_deliveries_total{event,outcome}`、`vela_callback_dead_total` | `callback.redrive`（tenant/actor_kind/actor/delivery/request）；reconciler 日志含 tenant/request/delivery/event 与低基数 `last_error`（无 payload/secret/URL） | 按 §7.1 查看 pending/dead 列表与 `lastError`：先修复 endpoint 状态/密钥/接收方与网络，再通过租户或 admin API/Console 重投 dead；`409 endpoint disabled/deleted` 或 `not dead` 按 §7.1 处理；不要把 payload 或 secret 打进日志/工单 |
| **Target down（监控抓取失败）** | 告警 `VelaTargetDown`；`up{job=~"vela-api|vela-workers"} == 0` | Prometheus 日志；Pod 状态/事件 | 检查 target pod 是否 Running/Ready、`/metrics` 是否可访问（`kubectl port-forward` 或 job 配置）；确认 `CONTROL_METRICS_ENABLED` 非 false、`CONTROL_METRICS_LISTEN_ADDR=0.0.0.0:9090`、容器端口 9090；确认 `control-plane.yaml` 的 9090 NetworkPolicy 已改为允许 `vela-monitoring`（apply 最新清单）；确认 Prometheus ClusterRole 可 list/watch pods、ServiceAccount 绑定正确；`vela-api`/`vela-workers` 都是 pod SD，检查 pod label 与 9090 容器端口（不是 Service 静态 target） |
| **HTTP 5xx 比例高** | 告警 `VelaHTTP5xxRate`；`vela_http_requests_total{status=~"5.."}` / 总请求 | API 日志（JSON）、审计 `auth.denied`（401 不计入 5xx）；503 多来自 provisioning capacity/quota | 检查 control-plane-api Pod 状态、PostgreSQL/Redis 连接、`/readyz`；看 4xx/5xx 按 route 分布（Grafana/`/metrics`）；若集中在 provisioning，按 capacity/quota 处理；确认不是配置/迁移版本不匹配 |
| **Suspend / Egress / Delete / Reset 失败** | `VelaAggregateSuspendFailed`、`VelaEgressUpdateFailed`、`VelaAggregateDeleteFailed`、`VelaAggregateResetFailed`；对应 `vela_aggregate_*_total{outcome="failed"}`（busy 是正常跳过，不告警） | `audit_event=aggregate.suspend` / `aggregate.egress_update` / `aggregate.delete` / `aggregate.reset`，`audit_result=success|busy|failed`，带 `error` 摘要 | `suspend/egress` 失败下轮 reconciler 会重试；`delete` 失败会保持 `deleting` 由下一 tick 补偿（查 ate-api 可达性与 `DeleteActor` 错误）；`reset` 失败检查 409（有 in-flight 请求）或 ate-api。确认 ate-api `PermissionDenied` 时检查 `vela-runtime` atespace 的 AccessPolicy 是否仍授予 control-plane Pod identity `editor` |
| **Emergency stop 持续失败** | `vela_emergency_stop_total{outcome="failed"}`；建议告警 `increase(vela_emergency_stop_total{outcome="failed"}[10m]) > 0` | `aggregate.emergency_stop`（`audit_result=failure`，带 `binding_id`/`error`；进入 `emergency_failed` 时带 `state:"emergency_failed"`）；admin 恢复另见 `aggregate.emergency_stop`（`retry`）或 `aggregate.reset`（`forced:true`） | 查看 admin aggregate binding 的 `state=emergency_failed` 与 `lastError`，确认 ate-api/Cluster profile 故障后，用 `emergency-recovery` 选择 `retry` 或 `force_reset`；`force_reset` 会立即恢复准入并在后台继续清理旧 Actor，不要手工改库 |
| **Emergency force-reset 旧 Actor 待清理** | `vela_emergency_orphan_actors > 0`；`vela_aggregate_reset_total{outcome="failed"}`；`force_reset` 成功/失败均计入该 reset counter | `aggregate.reset`（`forced:true`，带 `actor_uid`/`cluster_id`/`atespace`、`actor_stopped:false`、`orphan_tracked:true`）；后台重试为 `aggregate.emergency_stop`（`action:"orphan_cleanup"`，带 `binding_id`/`actor_uid`/`error`） | 先用 `emergency-recovery` 响应确认 `actorStopped:false`、`orphanTracked:true`，再检查 `vela_emergency_orphan_actors` 与上述审计定位字段；确认 worker 正在运行、Cluster profile 和 ate-api 可达，并用 `kubectl-ate ... get actor <name> -a <atespace>` 核对旧 UID 是否仍在。worker 会以租约和封顶退避持续按旧 UID 重试，确认旧 UID 消失后才移除清理记录；同名但 UID 不同的新 Actor 会保留。不要手工删除表行或直接改库 |
| **TLS / Secure cookie / 网关 502/404** | `VelaHTTP5xxRate` 不适用；直接 curl/port-forward 验证 | gateway/console nginx 日志 | 检查 `vela-tls` Secret 存在且类型/keys 正确、gateway Pod Ready、gateway 能解析并连接 console（console Service 存在、label `app: console`、Service 80 → Pod 8080、console NetworkPolicy 允许 `app: gateway` 8080）；确认访问的是 HTTPS，`X-Forwarded-Proto: https` 到达 control-plane；证书过期用 §2.3 轮换；确认 console 的 `/api/` 代理正常 |
| **监控端口被 NetworkPolicy 拦截 / 打开过宽** | 抓取失败 / 安全审计 | netpol YAML | 重新 apply `control-plane.yaml` 确认 `allow-api` 保留 8080 来自 0.0.0.0/0、9090 仅来自 `vela-monitoring`；workers 的 9090 仅来自 `vela-monitoring`；如需在 lab 之外访问 Prometheus UI 请用 port-forward 或限制 `allow-prometheus-ingress` 来源 |
| **备份/恢复失败** | 脚本非 0 退出；`pg_restore` 报错 | 脚本输出 | 备份失败检查 postgres Pod/磁盘空间、`pg_dump` 权限与 pod 内工具；恢复演练失败检查 dump 是否完整（sha256/大小/`pg_restore --list`）、临时库是否残留并手工 `DROP DATABASE IF EXISTS "vela_restore_drill_..."`；`--live` 被拒绝时按提示先将 control-plane Deployments 缩到 0 并等待 Pod 退出；恢复后如需回滚，把保留的 `vela_pre_restore_*` 改名回 `vela`（确认无连接） |
| **Admin token 轮换后无法登录/会话失效** | API 401/审计 `session.login_denied` / `auth.denied` | `session.login_denied`、`auth.denied`（只含 method/route/status） | 确认使用 Secret 中最新 `admin-token`（旧 admin session 立即失效是预期行为）；确认 `control-plane-api` rollout 完成（旧 Pod 可能短暂接受旧 token）；console 需重新登录；不要复用旧 token；若 Secret patch 未生效检查 RBAC 与 `kubectl get secret` |
| **Registry GC 后镜像拉取失败** | Pod `ImagePullBackOff` / registry 404 | `kubectl describe pod`、registry 日志 | 检查是否删掉了当前部署引用的 tag/digest；`gc-registry.sh --dry-run` 时确认保留规则覆盖当前/上一个版本；用 `skopeo`/CI 重新镜像丢失版本；blob GC 只能在确认 manifest 删除后手工执行，且先 dry-run，GC 期间避免并发 push；`--delete-untagged` 需额外谨慎 |

### 7.2 紧急终止开关 (#175)

租户状态存于 PostgreSQL `vela.tenants`，全局状态存于单行表
`vela.global_kill_switch`。两者独立生效。API 和 reconciler 重启后继续读取同一状态。
新请求在 PostgreSQL 提交时受开关保护，已提交请求由 reconciler 中的取消 worker 分批处理。

1. 使用管理员身份，带上事故单编号或简短原因。`reason` 会进入审计日志。
   - 租户暂停用 `POST /admin/v1/tenants/{tenantId}/suspend`，请求体为 `{"reason":"INC-123"}`。
   - 全局暂停用 `POST /admin/v1/kill-switch`，请求体为 `{"enabled":true,"reason":"INC-123"}`。
2. 核对返回的 `suspendedAt` 和 `affectedRequests`，并检查 API 审计日志里的
   `tenant.suspend` 或 `global.suspend`。用请求列表或 SSE 查看终态，等待中的请求在存储层
   显示为 `admitted`。新请求收到 `503` 和 `scope`；管理员可继续查询。
3. `CONTROL_EMERGENCY_STOP_GRACE` 默认 30 秒，可设为 `0` 秒。在仍然暂停的范围内，
   reconciler 可为宽限期后仍有在途工作、提交未确认或取消未确认的 dedicated Actor
   持久化停止声明。绑定进入 `emergency_stopping` 后，worker 在数据库事务外按绑定的
   Actor UID 删除。删除确认后结算旧绑定上的请求、轮换 generation，并记录
   `aggregate.emergency_stop`。RPC 失败或 worker 中断后，其他 worker 可在租约到期时接手；
   旧 UID 已不存在也可完成结算。共享 Actor 只进行协作取消，运行中的外部调用可能继续
   直到自身返回。
   如果 `DeleteActor` 持续失败，失败次数达到 `CONTROL_EMERGENCY_STOP_MAX_FAILURES`
   （默认 `5`）或从首次失败起经过 `CONTROL_EMERGENCY_STOP_FAILURE_TIMEOUT`
   （默认 `10m`），以先到者为准，绑定会从 `emergency_stopping` 转为
   `emergency_failed`。两个配置项由 `config.Load` 在启动时校验（包括 api-only 模式），
   必须为正数，非法配置会使进程启动失败；合法值会注入 worker。进入
   `emergency_failed` 的失败审计带 `state:"emergency_failed"`。
   `emergency_failed` 继续 fence 当前 generation，但停止自动重试，并递增
   `vela_emergency_stop_total{outcome="failed"}`；成功结算递增同指标的
   `outcome="success"`。建议为该失败计数配置
   `increase(vela_emergency_stop_total{outcome="failed"}[10m]) > 0` 告警。
4. 处置结束后，用 `POST /admin/v1/tenants/{tenantId}/resume` 和 `{"reason":"INC-123 recovered"}`
   恢复租户，或用 `POST /admin/v1/kill-switch` 和 `{"enabled":false,"reason":"INC-123 recovered"}`
   清除全局开关。旧请求的协作取消会继续。范围内的开关全部清除后，worker 停止领取新的
   删除任务，已持久化的停止声明继续结算。相关 aggregate 在此期间可能返回 `503`，可用
   管理接口查看 `emergency_stopping` 状态，并检查 `aggregate.emergency_stop` 审计；
   其余 aggregate 恢复准入。相关 aggregate 结算后，由首个新请求创建下一代 Actor。

#### 7.2.1 `emergency_failed` 恢复

`emergency_failed` 不会自动恢复，且现有 `retire`/`reset` 对该紧急 fence 状态仍返回
`409`。管理员通过新增的恢复接口处理，不需要手工改数据库：

```http
POST /admin/v1/tenants/{tenantId}/agents/{agentId}/aggregate-bindings/{aggregateId}/emergency-recovery
Authorization: Bearer <admin-token>
Content-Type: application/json

{"action":"retry","reason":"INC-123 ate-api recovered"}
```

- `retry` 仅接受 `emergency_failed`：清空失败计数并回到 `emergency_stopping`，
  让 worker 立即重新尝试按原 UID 删除。
- 若需要立即解除准入阻塞，使用 `{"action":"force_reset","reason":"INC-123"}`。
  它允许从 `emergency_failed` 或租约已过期的 `emergency_stopping` 执行，不等待
  `DeleteActor` 成功，而是在同一事务内轮换 generation、清空 active binding、把旧 binding
  上的未完成请求结算为 `aggregate_reset`、持久化待清理旧 Actor（binding、cluster、
  atespace、name、UID）并置为 `retired`。响应中的 `actorStopped:false` 和
  `orphanTracked:true` 表示旧 Actor **尚未确认停止**，但清理任务已持久化。之后首个
  新请求会立即创建新一代 Actor；旧 Actor 可能仍留在 Substrate，但旧 generation 已无法
  再被路由，worker 会继续在事务外以租约和封顶指数退避按旧 UID 调用
  `DeleteActorWithUID`，直到确认旧 UID 不存在（删除成功/NotFound，或查询到同名新 UID）。
  同名但 UID 不同的替换 Actor 不会被删除。`emergency_stopping` 租约仍有效时返回 `409`，
  避免接管正在执行的删除；`force_reset` 成功和失败（含 409）都会递增
  `vela_aggregate_reset_total{outcome}`。
- `force_reset` 审计沿用 `aggregate.reset` 格式并带 `forced:true`、管理员 principal、
  reason、`actor_uid`、`cluster_id`、`atespace`、`actor_stopped`、`orphan_tracked`、
  前后 actor 名称、generation 和 `affected_requests`；`retry` 审计沿用
  `aggregate.emergency_stop` 格式并带 `action:"retry"`。后台清理尝试同样审计为
  `aggregate.emergency_stop`，带 `action:"orphan_cleanup"`、`binding_id`、`actor_uid`、
  `cluster_id`、`atespace`、`attempt` 和 `error`。

验证 `force_reset` 清理状态：

1. 检查恢复响应：`actorStopped` 应为 `false`，`orphanTracked` 应为 `true`。
2. 检查 `aggregate.reset` 的 `forced:true` 审计，记录 `actor_uid`、`cluster_id` 和
   `atespace`；随后观察 `aggregate.emergency_stop` 的 `orphan_cleanup` 审计是否持续失败或
   转为成功。
3. 检查 `vela_emergency_orphan_actors`：`force_reset` 后增加，worker 确认旧 UID 消失后
   归零；长时间不归零时结合 `error`、`retry_after` 和 ate-api 状态排查。
4. 在 Substrate 中用 `kubectl-ate ... get actor <actor_name> -a <atespace>` 核对目标 Actor：
   旧 UID 应最终消失；若同名 Actor 已被不同 UID 替换，则该替换 Actor 应保留。
5. 不通过手工 SQL 删除清理行或修改 binding；如 worker 持续失败，先恢复 Cluster profile、
   ate-api 与 worker 健康状态，再等待持久化清理任务自动收敛。

记录收敛耗时使用本次操作的 `suspendedAt` 与最后一个受影响请求的终态 `updatedAt` 相减。

| 环境 | 场景 | 收敛耗时 |
| --- | --- | --- |
| 2026-12-29 本地集成，临时 PostgreSQL 17.12、Redis 8.12.2、Actor 替身，`-race` 连续 5 次 | queued 和 waiting 请求协作取消 | 34.1–306.0 ms |
| 同一集成环境 | dedicated Actor 未结束，或提交结果未确认，测试宽限期 1 秒 | 1.025–1.075 s |
| 2026-12-29 停止声明修订后，本地临时 PostgreSQL 17.9、Redis 7.2.14、Actor 替身，`-race` 连续 5 次 | queued 和 waiting 请求协作取消 | 29.0–56.3 ms |
| 同一修订后集成环境 | dedicated Actor 未结束，或提交结果未确认，测试宽限期 1 秒 | 1.028–1.095 s |
| `vela-01` lab，实际 Substrate | 实际 Actor 停止和请求收敛 | 未测量 |

## 8. Skill 再分发许可存量迁移（#249 B3）

B3 在 `vela.ready_skill_license_basis` 中保存 ready 层的许可依据，`basis_source` 区分
`historical_approval`（切换前按部署记录和 #275 审批证据一次性导入的历史审批）与
`policy_decision`（切换后由成功授权的发布或激活写入的当前策略决定）。后台 reconciler
只对命中该表的既有引用走 ready 快路；缺少记录时仍按当前策略校验。新激活、新租户、
丢失层后的重建都不能复用历史例外。回填不得用 `created_at` 推断许可。

### 8.1 在用 ready 层盘点（启用前执行）
1. 保持 `CONTROL_CONFIG_BUNDLE_SKILL_LICENSE_ENFORCEMENT_ENABLED=false`，确认已应用 migration
   061，列出 active/in-flight 引用的 ready 层（与后台保留 pin 规则一致）：
```sql
WITH in_use AS (
    SELECT r.tenant_id, r.agent_id, r.revision_id, r.digest AS config_digest
    FROM vela.agent_config_revisions r
    WHERE r.status = 'active'
    UNION
    SELECT rev.tenant_id, rev.agent_id, rev.revision_id, rev.digest
    FROM vela.agent_requests q
    JOIN vela.request_config_pins pin ON pin.request_id = q.id
    JOIN vela.agent_config_revisions rev ON rev.id = pin.config_revision_id
    WHERE q.status IN ('queued', 'dispatching', 'admitted')
       OR (q.status = 'failed' AND (q.last_error = 'cancel_unconfirmed'
           OR (q.dedicated_dispatch_started AND q.actor_submission_id IS NULL)
           OR (q.last_error = 'wait_delivery_failed' AND q.cancel_reason = 'wait_delivery_failed'
               AND q.cancel_attempts > 0 AND q.cancel_accepted_at IS NULL)))
)
SELECT u.tenant_id, u.agent_id, u.revision_id, u.config_digest, b.content_key, b.manifest_digest
FROM in_use u
JOIN vela.config_bundles b
  ON b.tenant_id = u.tenant_id AND b.config_digest = u.config_digest AND b.schema_version = 1
WHERE b.status = 'ready'
ORDER BY 1, 2, 3;
```
2. 盘点 active/draft/pending_approval revision 与 skill 引用，与
   `CONTROL_CONFIG_BUNDLE_APPROVED_SKILLS` 中的 #275 无注解精确审批条目比对，形成待重新标注/
   重新发布清单：
```sql
SELECT tenant_id, agent_id, revision_id, status, digest, config->'skills' AS skills
FROM vela.agent_config_revisions
WHERE status IN ('active', 'draft', 'pending_approval')
ORDER BY tenant_id, agent_id, revision_id;
```
3. 逐条核对审批证据（完整 OCI 引用与选中 leaf digest、租户范围、授权依据、责任人）；证据不足的
   行不导入，先完成重新标注。

### 8.2 受控回填与启用步骤
1. 将 8.1 结果与审批证据逐行复核后，在单事务中以显式值导入历史依据（`ON CONFLICT DO NOTHING`
   幂等）。只导入 `config_bundles.status='ready'` 且 `manifest_digest` 与盘点一致的行，禁止用
   `created_at` 推断：
```sql
BEGIN;
INSERT INTO vela.ready_skill_license_basis
    (tenant_id, agent_id, revision_id, config_digest, content_key, manifest_digest, basis_source)
VALUES
    ('<tenant>', '<agent_uuid>'::uuid, '<revision_id>', 'sha256:<64hex>',
     '<content_key>', 'sha256:<64hex>', 'historical_approval');
COMMIT;
```
2. 验证回填：
```sql
SELECT basis_source, count(*) FROM vela.ready_skill_license_basis GROUP BY 1;
SELECT basis.tenant_id, basis.agent_id, basis.revision_id
FROM vela.ready_skill_license_basis basis
LEFT JOIN vela.config_bundles b
  ON b.tenant_id = basis.tenant_id AND b.config_digest = basis.config_digest
 AND b.content_key = basis.content_key AND b.manifest_digest = basis.manifest_digest
WHERE b.status IS DISTINCT FROM 'ready';
```
确认第二条查询为空；重新执行 8.1 并对 `ready_skill_license_basis` 做 LEFT JOIN，确认每条在用
ready 引用有且仅有一条依据记录。
3. 全部副本升级到带 B3 的版本且回填验证通过后，再在所有发布者上启用
   `CONTROL_CONFIG_BUNDLE_SKILL_LICENSE_ENFORCEMENT_ENABLED=true`（滚动升级期间先完成全部副本
   切换）。此后成功授权的发布/激活写入 `policy_decision` 记录。
4. 发布方为旧包追加 OCI 注解（`org.opencontainers.image.licenses` 与
   `io.vela.skill.redistributable:"true"`），校验 `LICENSE`/`NOTICE` 与归属信息，以新 OCI digest
   创建新 revision（config digest 随之变化），按正常审批和激活切换；迁移完成后删除对应
   `historical_approval` 条目。短期无法更新的包保留经核对的精确审批条目，换仓库或 digest 重新
   审批，旧 digest 按既有保留规则退出挂载。

### 8.3 撤销信任来源（行为变更 vs #381）
启用后，已授权发布/激活写入的 `policy_decision`/`historical_approval` 依据会让存量 ready 层
继续被后台服务；仅从 `CONTROL_CONFIG_BUNDLE_TRUSTED_SKILL_REPOSITORIES` 或
`CONTROL_CONFIG_BUNDLE_APPROVED_SKILLS` 移除条目不会停止已挂载的层（#381 每次 reconcile 都重查，
B3 不再）。撤销一个 `registry/repository` 时，必须在移除配置的同时删除匹配的许可依据记录：
```sql
BEGIN;
DELETE FROM vela.ready_skill_license_basis b
USING vela.agent_config_revisions r
WHERE r.tenant_id = b.tenant_id AND r.agent_id = b.agent_id
  AND r.revision_id = b.revision_id
  AND EXISTS (
    SELECT 1 FROM jsonb_array_elements(r.config->'skills') s
    WHERE split_part(s->>'image', '@', 1) = '<removed registry/repository>'
  );
COMMIT;
```
删除后该引用的 ready 层不再走快路，下次发布/激活按当前策略重新校验（`config_bundle_skill_license_test.go`
的 ready 快路删除步骤即本节的撤销操作）。
