# Control-plane 可观测性：Metrics 与 Audit Log

Control-plane 在现有 HTTP API 和结构化日志（`slog` JSON）之上提供：

1. **Prometheus metrics**：`GET /metrics`，Prometheus text exposition format。
2. **审计日志**：输出到 `stdout` 的 JSON 日志行，统一 `audit=true` / `audit_event` / `audit_result` 字段约定。

两者都不新增数据库表、不新增日志后端，也不包含 tenant / agent / request 等高基数标签或任何密钥材料。

---

## 1. Metrics

### 1.1 端点与暴露面

- 路径：`GET /metrics`
- 鉴权：与 `/healthz`、`/readyz` 同级，**不需要** tenant API Key 或 admin token。
- 暴露面：
  - API 进程（`CONTROL_MODE=api|all`）：**未配置** `CONTROL_METRICS_LISTEN_ADDR` 时，复用现有 HTTP listener（`CONTROL_LISTEN_ADDR`，默认 `127.0.0.1:8080`）的 `/metrics`。
  - **所有进程**（含 `dispatcher`、`reconciler`、`relay` 等 worker-only 部署）：设置 `CONTROL_METRICS_LISTEN_ADDR`（如 `0.0.0.0:9090`）后会额外启动独立 metrics listener 暴露同一份本进程 registry。此时**唯一** metrics 面是 9090：API listener 的 `/metrics` 返回 `404`，避免刮取到与 9090 不一致的按进程视图。worker 指标（dispatch、suspend/resume、egress、terminal 等）只在对应进程的 9090 中出现，必须分别抓取。
  - 部署清单（`control-plane/deploy/kubernetes/control-plane.yaml`）默认在 `control-plane-config` 设置 `CONTROL_METRICS_LISTEN_ADDR=0.0.0.0:9090`，各 Deployment 暴露 `metrics` 容器端口 9090，NetworkPolicy 允许 9090 入站；生产环境应把 9090 入站限制到监控系统（当前示例为方便 scrape 允许集群内访问，**不要把 `/metrics` 暴露到公网**）。
- 内容：自定义独立 `prometheus.Registry`，不污染 Go 全局 default registry；包含 Go runtime / process collectors（`go_*`、`process_*`）和所有 `vela_*` 指标。
- 开关：`CONTROL_METRICS_ENABLED`（默认 `true`）。设置为 `false`（或 `0`、`f` 等 Go bool 值）时 `GET /metrics` 返回 `404`，且不启动独立 metrics listener；其余 API 不受影响。

Scrape 示例：

```yaml
scrape_configs:
  # 每个组件（api/dispatcher/reconciler/relay）都从自己的 9090 抓取；
  # 配置了独立 listener 后 API 8080 的 /metrics 为 404。
  - job_name: vela-control-plane-workers
    metrics_path: /metrics
    scrape_interval: 15s
    kubernetes_sd_configs:
      - role: pod
    relabel_configs:
      - source_labels: [__meta_kubernetes_namespace]
        regex: vela-control-plane
        action: keep
      - source_labels: [__meta_kubernetes_pod_label_app]
        regex: vela-control-plane
        action: keep
      - source_labels: [__meta_kubernetes_pod_container_port_number]
        regex: "9090"
        action: keep
```

### 1.2 低基数约定

- HTTP 指标使用 gin 路由模板 `c.FullPath()` 作为 `route` label，例如 `/v1/requests/:id`、`/admin/v1/tenants/:tenantId/agents/:agentId`；未匹配路由统一为 `unmatched`。UUID、tenant ID、agent ID、request ID **不会**进入 label。
- HTTP `method` 归一化为标准方法（`GET`/`POST`/...），其它值统一为 `OTHER`。
- `isolation_policy` 仅 `shared` / `dedicated`；其它枚举之外的取值会归一化成 `other`，避免动态值导致时间线爆炸。
- 所有 `outcome` / `reason` label 都是固定小集合。
- 不包含 `tenant_id`、`agent_id`、`aggregate_id`、`request_id`、`binding_id` 等标识。

### 1.3 指标目录

#### HTTP 与请求

| 指标 | 类型 | Labels | 含义 / 触发点 |
| --- | --- | --- | --- |
| `vela_http_requests_total` | counter | `method`, `route`, `status` | API 所有 HTTP 请求计数，在 Router 全局 middleware 中记录（含 `/metrics` 本身）；`route` 为模板或 `unmatched`。 |
| `vela_http_request_duration_seconds` | histogram | `method`, `route` | HTTP 请求耗时（秒），buckets：`0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10`。 |
| `vela_requests_submitted_total` | counter | `isolation_policy` | API 成功创建新请求（`created=true`）时计数；`shared` 或 `dedicated`。幂等重放不重复计数。 |
| `vela_requests_terminal_total` | counter | `status` | reconciler 成功把请求标记为终态时计数；`completed` 或 `failed`。 |
| `vela_sse_connections_active` | gauge | — | 当前活跃的 SSE progress 连接数；进入 `GET /v1/requests/:id/events` 时 `inc`，所有返回路径通过 `defer` 执行 `dec`。 |

#### Dispatcher

| 指标 | 类型 | Labels | 含义 / 触发点 |
| --- | --- | --- | --- |
| `vela_dispatch_attempts_total` | counter | — | dispatcher 实际尝试处理一个可派发 queued 请求（通过 backoff 检查后）的次数。 |
| `vela_dispatch_failures_total` | counter | `reason` | dispatcher 派发失败次数。`reason`：`resolve`（绑定/路由解析）、`ready`（Actor readiness）、`admission`（Actor 提交）、`resume`（dedicated resume）、`other`（如持久化 admission 失败）。 |
| `vela_dispatch_deferred_total` | counter | `reason` | 失败后仍会按 backoff 重试（尚未达到最大尝试次数）的 deferred 次数；`reason` 同上。 |

#### Dedicated provisioning 与生命周期

| 指标 | 类型 | Labels | 含义 / 触发点 |
| --- | --- | --- | --- |
| `vela_provision_total` | counter | `outcome` | dedicated actor provisioning 结果。`outcome`：`success`、`failed`、`quota`（达到 per-agent aggregate 上限）、`capacity`（ate-api 容量不足）、`timeout`（等待/租约超时）。复用已 active 的 aggregate 不计入。 |
| `vela_provision_duration_seconds` | histogram | — | 端到端 provisioning 耗时（秒），从 `EnsureAggregateBinding` 入口到完成/失败；buckets 同 HTTP histogram。 |
| `vela_aggregate_resume_total` | counter | `outcome` | suspended aggregate resume 结果：`success`、`failed`、`capacity`。 |
| `vela_aggregate_suspend_total` | counter | `outcome` | idle suspend 结果：`success`、`busy`（Actor 仍有工作，`prepare-sleep` 返回 busy）、`failed`。 |
| `vela_aggregate_egress_update_total` | counter | `outcome` | egress policy 漂移更新结果：`success`、`busy`、`failed`。 |
| `vela_provisioning_reclaimed_total` | counter | — | maintainer 回收过期 provisioning lease 的 aggregate 数量累计。 |
| `vela_failed_retry_total` | counter | `outcome` | 失败 aggregate 自动重试结果：`success`、`failed`、`skipped`（保留值，当前实现主要产生 `success`/`failed`）。 |
| `vela_aggregate_delete_total` | counter | `outcome` | 自动删除（`CONTROL_AGGREGATE_DELETE_AFTER`）结果：`success`（DeleteActor 成功）、`not_found`（DeleteActor 返回 NotFound 但按成功退休）、`failed`（DeleteActor/状态更新失败，保留 `deleting` 下轮补偿）。手动 retire 不计入本指标（仅审计 `aggregate.retire`）。 |
| `vela_aggregate_reset_total` | counter | `outcome` | 手动 reset（`POST .../reset`）及 `emergency-recovery` 的 `force_reset` 结果：`success`、`failed`。普通 `reset` 的 404/409 前置校验拒绝不计入；`force_reset` 的失败（含 409 lease/state 冲突）计入 `failed`。 |
| `vela_aggregate_lost_total` | counter | `reason` | identify 对账检测到 dedicated Actor 丢失或 UID 漂移并标记 failed 的次数：`not_found`、`uid_drift`。 |
| `vela_emergency_stop_total` | counter | `outcome` | 紧急停止结果：`success`（按 UID 删除确认并完成旧 binding 结算）、`failed`（DeleteActor 持续失败达到次数或时间阈值，进入 `emergency_failed`）。 |
| `vela_emergency_orphan_actors` | gauge | — | 当前等待确认删除的 `force_reset` 旧 Actor 数量，来源于 `vela.emergency_orphan_actors` 表的持久化行数。`force_reset` 在同一事务中增加，确认旧 UID 已消失后删除。只有运行 worker 的进程才会每轮通过 `COUNT(*)` 刷新，纯 API pod 的值为 0。告警和面板应跨 pod 用 `max()` 聚合，避免 `sum()` 重复计数或单个 pod 漏报。 |
| `vela_audit_outbox_pending` | gauge | — | 审计消费者观察到的待追加记录数。 |
| `vela_audit_outbox_oldest_age_seconds` | gauge | — | 最老待追加记录的年龄（秒），队列为空时为 0。 |
| `vela_audit_store_privileged_runtime` | gauge | — | 审计开启时，启动自检发现数据库角色为超级用户、拥有审计事件表或链头表，或具有任一表的插入、更新、删除、清空权限时为 1，并记录一次告警。 |

> 指标数值可通过 `curl -s http://127.0.0.1:8080/metrics | grep '^vela_'`（未配置独立 listener）或 `curl -s http://127.0.0.1:9090/metrics | grep '^vela_'`（配置 `CONTROL_METRICS_LISTEN_ADDR` 后 8080 返回 404）快速检查。

### 1.4 告警与 PromQL 示例

容量 / 配额：

```promql
# 最近 10 分钟出现 any dedicated actor 容量不足
sum(increase(vela_provision_total{outcome="capacity"}[10m])) > 0

# 最近 10 分钟出现 aggregate 配额拒绝
sum(increase(vela_provision_total{outcome="quota"}[10m])) > 0

# provisioning 失败 / 超时率
sum(rate(vela_provision_total{outcome=~"failed|timeout"}[5m]))
```

生命周期与 dispatcher：

```promql
# suspend 失败（排除 busy 属于正常跳过）
sum(increase(vela_aggregate_suspend_total{outcome="failed"}[10m])) > 0

# egress 更新失败
sum(increase(vela_aggregate_egress_update_total{outcome="failed"}[10m])) > 0

# dedicated Actor 丢失或 UID 漂移（会触发同名重建 + 旧 binding 请求失败）
sum by (reason) (increase(vela_aggregate_lost_total[10m])) > 0

# 自动删除失败（Aggregate 留在 deleting，等待 reconciler 补偿重试）
sum(increase(vela_aggregate_delete_total{outcome="failed"}[10m])) > 0

# 紧急停止持续失败，aggregate 进入 emergency_failed
sum(increase(vela_emergency_stop_total{outcome="failed"}[10m])) > 0

# force_reset 后仍有旧 Actor 待确认删除（持续不归零需要告警）
# 只有运行 worker 的进程刷新此值。告警和面板用 max() 跨 pod 聚合，避免求和或只看单个 pod。
max(vela_emergency_orphan_actors) > 0

# 手动 reset / force_reset 失败
sum(increase(vela_aggregate_reset_total{outcome="failed"}[10m])) > 0

# dispatcher 失败按原因分解
sum by (reason) (rate(vela_dispatch_failures_total[5m]))

# dispatcher 持续 deferred 重试
sum(rate(vela_dispatch_deferred_total[5m])) > 0

# 活跃 SSE 连接数（排查长连接泄漏）
vela_sse_connections_active

# provisioning 延迟 P95
histogram_quantile(0.95,
  sum(rate(vela_provision_duration_seconds_bucket[10m])) by (le)) > 30

# HTTP 5xx 比例
sum(rate(vela_http_requests_total{status=~"5.."}[5m]))
  / sum(rate(vela_http_requests_total[5m])) > 0.05
```

---

## 2. Audit Log

### 2.1 输出与字段约定

审计日志通过各组件已有 `*slog.Logger`（API、Dispatcher、Reconciler、Provisioner、Maintainer）写出；在 `cmd/control-plane` 中为 `stdout` 的 JSON handler。调用方未配置 logger 时回退到 `slog.Default()`。

统一 envelope：

| 字段 | 类型 | 说明 |
| --- | --- | --- |
| `msg` | string | 固定 `"audit"`。 |
| `level` | string | `success` 为 `INFO`；`failure` / `denied` 为 `WARN`。 |
| `audit` | bool | 固定 `true`，用于过滤审计行。 |
| `audit_event` | string | 事件名，见下表。 |
| `audit_result` | string | 结果。通用取值：`success`、`failure`、`denied`；`aggregate.suspend` / `aggregate.egress_update` 按生命周期结果使用 `success` / `busy` / `failed`。 |
| 其它 attrs | any | 透传业务字段，例如 `tenant_id`、`agent_id`、`aggregate_id`、`actor_name`、`actor_uid`、`binding_id`、`key_id`、`isolation_policy`、`egress_template_hash`、`error`、`method`、`route`、`status`、`count`、`retry_count`。 |

`audit` / `audit_event` / `audit_result` 为保留字段，helper 会忽略调用方传入的同名覆盖值。

### 2.2 事件目录

#### API 管理端变更与鉴权拒绝

| `audit_event` | 触发点 | 主要字段 | `audit_result` |
| --- | --- | --- | --- |
| `tenant.create` | `POST /admin/v1/tenants` | `tenant_id`, `error?` | `success` / `failure` |
| `api_key.issue` | `POST /admin/v1/tenants/:tenantId/api-keys` | `tenant_id`, `key_id?`, `error?` | `success` / `failure` |
| `api_key.revoke` | `DELETE /admin/v1/tenants/:tenantId/api-keys/:keyId` | `tenant_id`, `key_id?`, `error?` | `success` / `failure` |
| `agent.register` | `POST /admin/v1/tenants/:tenantId/agents` | `tenant_id`, `agent_id?`, `actor_name`, `isolation_policy`, `error?` | `success` / `failure` |
| `agent.enable` | `PATCH .../agents/:agentId` 且 `enabled=true` | `tenant_id`, `agent_id`, `error?` | `success` / `failure` |
| `agent.disable` | `PATCH .../agents/:agentId` 且 `enabled=false` | `tenant_id`, `agent_id`, `error?` | `success` / `failure` |
| `auth.denied` | tenant / admin 鉴权返回 401（含 admin token 被当作 tenant key 使用的路径） | `method`, `route`（路由模板或 `unmatched`）, `status` | `denied` |

#### Dedicated actor 生命周期与配额/容量

| `audit_event` | 触发点 | 主要字段 | `audit_result` |
| --- | --- | --- | --- |
| `aggregate.provision` | `Provisioner.EnsureAggregateBinding` 实际 provisioning 成功/失败 | `tenant_id`, `agent_id`, `aggregate_id`, `actor_name?`, `binding_id?`, `actor_uid?`, `error?` | `success` / `failure` |
| `aggregate.resume` | suspended aggregate resume（claim resume / force recover） | `tenant_id`, `agent_id`, `aggregate_id`, `actor_name`, `binding_id`, `error?` | `success` / `failure` |
| `aggregate.suspend` | `Maintainer.SuspendIdle` | `tenant_id`, `agent_id`, `aggregate_id`, `actor_name`, `binding_id?`, `error?` | `success` / `busy` / `failed` |
| `aggregate.egress_update` | `Maintainer.ReconcileEgress` / `reconcileEgressRecord` | `tenant_id`, `agent_id`, `aggregate_id`, `actor_name`, `binding_id?`, `egress_template_hash?`, `error?` | `success` / `busy` / `failed` |
| `aggregate.retry` | `Maintainer.RetryFailed` 自动重试 | `tenant_id`, `agent_id`, `aggregate_id`, `actor_name?`, `retry_count`, `error?` | `success` / `failure` |
| `provisioning.reclaim` | `Maintainer.ReclaimExpiredProvisioning` 回收到期 lease | `count`, `reason` | `success` |
| `aggregate.quota_exceeded` | per-agent aggregate 配额拒绝 | `tenant_id`, `agent_id`, `aggregate_id`, `actor_name`, `max_aggregates_per_agent`, `reason`, `error?` | `denied` |
| `aggregate.capacity_exhausted` | ate-api 返回容量不足 | `tenant_id`, `agent_id`, `aggregate_id`, `actor_name`, `reason`, `error?` | `failure` |
| `aggregate.actor_lost` | `Maintainer.ReconcileIdentity` 检测到 `GetActor` NotFound，aggregate 标记 failed 且旧 binding 未完成请求失败（reason `actor_lost`） | `tenant_id`, `agent_id`, `aggregate_id`, `actor_name`, `binding_id`, `reason`（`not_found`）, `error?` | `failure` |
| `aggregate.uid_drift` | `Maintainer.ReconcileIdentity` 检测到 Actor UID 与绑定不符，aggregate 标记 failed 且旧 binding 未完成请求失败（reason `actor_uid_drift`） | `tenant_id`, `agent_id`, `aggregate_id`, `actor_name`, `binding_id`, `reason`（`uid_drift`）, `error?` | `failure` |
| `aggregate.delete` | `Maintainer.DeleteIdle` 自动删除空闲 suspended aggregate 的 Actor | `tenant_id`, `agent_id`, `aggregate_id`, `actor_name`, `binding_id`, `outcome`（`success`/`not_found`/`failed`）, `error?` | `success` / `failure` |
| `aggregate.emergency_stop` | 紧急停止 worker 删除/结算、`force_reset` orphan 后台清理，以及 admin `emergency-recovery` 的 `retry` | `tenant_id`, `agent_id`, `aggregate_id`, `binding_id`, `actor_name?`, `actor_uid?`, `cluster_id?`, `atespace?`, `affected_requests?`, `state?`, `action?`（`retry` / `orphan_cleanup`）, `attempt?`, `retry_after?`, `actor?`, `reason?`, `error?` | `success` / `failure` |
| `aggregate.retire` | `POST .../aggregate-bindings/:aggregateId/retire`（含幂等重放） | `tenant_id`, `agent_id`, `aggregate_id`, `actor_name`, `outcome?`, `idempotent?`, `error?` | `success` / `failure` |
| `aggregate.reset` | `POST .../aggregate-bindings/:aggregateId/reset`，以及 `emergency-recovery` 的 `force_reset` | `tenant_id`, `agent_id`, `aggregate_id`, `actor_name`（新名称）, `previous_actor_name`, `actor_uid?`, `cluster_id?`, `atespace?`, `generation`, `forced?`, `actor_stopped?`, `orphan_tracked?`, `actor?`, `reason?`, `affected_requests?`, `outcome?`, `error?` | `success` / `failure` |

> `aggregate.actor_lost` / `aggregate.uid_drift` / `aggregate.delete` 的字段与 Prometheus 指标互补：指标只保留固定小集合 label，审计日志保留 tenant/agent/aggregate/actor/binding 标识。手动 retire 不计入 `vela_aggregate_delete_total`，仅记录 `aggregate.retire`。
>
> 并行开发的控制台会话鉴权使用相同 envelope，事件名为 `session.login`、`session.login_denied`、`session.logout`、`csrf.rejected`；字段约定同上（`audit=true`、`audit_event`、`audit_result`）。

### 2.3 示例日志行

```json
{"time":"2026-01-02T10:00:00.000Z","level":"INFO","msg":"audit","audit":true,"audit_event":"agent.register","audit_result":"success","tenant_id":"acme","agent_id":"00000000-0000-4000-8000-000000000001","actor_name":"agent-a","isolation_policy":"dedicated"}
{"time":"2026-01-02T10:00:01.000Z","level":"INFO","msg":"audit","audit":true,"audit_event":"aggregate.provision","audit_result":"success","tenant_id":"acme","agent_id":"00000000-0000-4000-8000-000000000001","aggregate_id":"default","actor_name":"actor-xxxx","binding_id":"00000000-0000-4000-8000-000000000002","actor_uid":"uid-xxxx"}
{"time":"2026-01-02T10:00:02.000Z","level":"WARN","msg":"audit","audit":true,"audit_event":"aggregate.quota_exceeded","audit_result":"denied","tenant_id":"acme","agent_id":"00000000-0000-4000-8000-000000000001","aggregate_id":"agg-b","actor_name":"actor-yyyy","max_aggregates_per_agent":20,"reason":"quota_exceeded","error":"dedicated actor aggregate quota exceeded"}
```

### 2.4 日志查询建议

```bash
# 仅看审计事件
jq 'select(.audit == true)' control-plane.log

# 过滤特定事件/结果
jq 'select(.audit == true and .audit_event == "aggregate.quota_exceeded")' control-plane.log
jq 'select(.audit == true and .audit_result == "failure")' control-plane.log

# 按事件聚合计数
jq -r 'select(.audit == true) | .audit_event' control-plane.log | sort | uniq -c

# 只看某个 tenant 的 dedicated 生命周期
jq 'select(.audit == true and .tenant_id == "acme" and (.audit_event | startswith("aggregate.")))' control-plane.log
```

### 2.5 脱敏红线

审计日志与普通日志**绝不记录**：

- `Authorization` header、`Bearer` token、cookie、session id
- tenant API key / `apiKey` / `adminToken` / 任何签发返回的密钥明文
- 用户 prompt 或 request payload 全文
- 客户端证书、私钥、credential bundle、env secret
- request body 原文

错误摘要通过 `audit.Error(err)` 处理：压缩为单行并截断到最多 512 个 rune。调用方只传安全标识符和错误摘要；`auth.denied` 仅记录 `method`、路由模板和 `status`，不记录 header/token。

---

## 3. 配置项

| 环境变量 | 默认值 | 说明 |
| --- | --- | --- |
| `CONTROL_METRICS_ENABLED` | `true` | 是否暴露 `GET /metrics`。`false` 时该路径返回 `404`；不影响内部指标采集或其它 API。 |
| `CONTROL_METRICS_LISTEN_ADDR` | 空（禁用） | 非空时（如 `0.0.0.0:9090`）为每个 control-plane 进程启动独立 `/metrics` listener；此时 API listener（8080）的 `/metrics` 返回 `404`，存在唯一的 metrics 面。Kubernetes 部署清单设为 `0.0.0.0:9090` 以采集 api/dispatcher/reconciler/relay 各进程指标。 |
| `CONTROL_AUTH_RATE_LIMIT_RPS` | `5` | `/auth/*`（登录/session/logout）按客户端 IP 的令牌桶速率；`0` 禁用，负数或非整数启动失败。与 `/v1`、`/admin` 的 tenant/admin 桶相互独立。 |
| `CONTROL_AUTH_RATE_LIMIT_BURST` | `10` | 登录限流桶容量；`0` 时默认 `max(1, rps*2)`，负数或非整数启动失败。超限返回 `429` + `Retry-After` + `X-RateLimit-*`。 |
| `CONTROL_ACTOR_RESPONSE_MAX_BYTES` | `8388608`（8MiB） | Actor `/submissions/:id` 响应体的最大字节数；必须为正整数，超限返回明确的 `actor response exceeds N bytes` 错误而非静默截断。 |
| `CONTROL_DB_MAX_CONNS` | `16` | 每个 control-plane 进程的 pgx 连接池大小；必须为正整数。进程还会各开 1 条 listener 连接，总连接数约 `进程数×(值+1)`，需与 PostgreSQL `max_connections` 对齐。 |
| `CONTROL_AGGREGATE_DELETE_AFTER` | `0`（禁用） | 自动删除空闲 suspended aggregate 的阈值（如 `24h`）；`0`/`0s` 禁用。必须是非负 duration，负值启动失败。reconciler 只删除 Substrate Actor 并置 `retired`，不删除外部 PG 的 pi-durable harness 数据。 |
| `CONTROL_EMERGENCY_STOP_GRACE` | `30s` | 紧急停止对在途/未确认 dedicated Actor 的宽限期；`0` 表示立即 eligible，必须是非负 duration。 |
| `CONTROL_EMERGENCY_STOP_MAX_FAILURES` | `5` | 连续 `DeleteActor` 失败达到此次数时，将 binding 转为 `emergency_failed`；`config.Load` 在启动时（包括 api 模式）校验为正整数并注入 worker。 |
| `CONTROL_EMERGENCY_STOP_FAILURE_TIMEOUT` | `10m` | 从首次 `DeleteActor` 失败起经过该时长后，即使未达到次数阈值也转为 `emergency_failed`；`config.Load` 在启动时（包括 api 模式）校验为正 duration 并注入 worker。 |
