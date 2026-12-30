# 租户配额（D1 设计）

状态：**设计稿，决策已拍板（Q23，2026-12-26），待实现**。

本文定义控制面按租户限制并发请求数、每分钟请求数和每日 token 用量的机制：配置方式、计数口径、拦截点、
子调用处理、租户与 admin API。**只涉及控制面与租户 API**；runtime 协议不变，仅 v2 §4.5 子调用错误码
增加一个 additive 取值（§6）。

## 1. 目标与非目标

目标：

- 防止单个租户（含其子调用树）占满集群的 Actor 与模型额度。
- 平台给出推荐默认值，运维可全局调整，也可按租户覆盖。
- 多副本下计数一致：所有判定在 PostgreSQL 事务内完成，不依赖单副本内存。

非目标：

- 计费、成本分摊、按模型区分单价。
- 在模型运行中硬截断 token（冻结协议无 per-request token cap，与 Q19 残留限制相同，§5.3）。
- 取代现有 `CONTROL_RATE_LIMIT_RPS`：那是各副本内存中的 HTTP 防刷限流，继续保留，语义不同。
- 存储容量配额（artifact 字节数等）。

## 2. 维度与口径

| 维度 | 键 | 口径 | 超限时 |
| --- | --- | --- | --- |
| 并发 | `concurrent` | 租户下 `status IN ('queued','admitted')` 且**不在等待**的请求数；「等待」= `status='admitted' AND runtime_state='interrupted'`（与 Q9 / 休眠空闲谓词同一定义）（Q23-1） | 拒绝新请求 |
| 每分钟请求数 | `rpm` | 租户在 DB 时钟 `[now()-60s, now())` 内新建的请求数（`agent_requests.created_at`），含子请求 | 拒绝新请求 |
| 每日 token | `daily_tokens` | 租户在当前 **UTC 自然日**内已入账的 token（Q23-2），口径与 Q19 调用树预算相同：`usage[]` 各条 `inputTokens + outputTokens`，负值忽略 | 拒绝新请求；在途请求继续（Q23-3） |

说明：

- 等待中的请求不占并发名额：父请求等子请求时自身处于 `interrupted`，子请求因此能拿到名额，避免父子互相
  卡死；长期等待人工审批的请求也不会长期占位。
- 等待中的请求被唤醒继续执行（审批通过、子结果注回）**不重新判定配额**，不阻塞已提交的人工决策；因此
  并发计数可能短暂超过上限，这是有意的。
- 子请求（`origin='subagent'`）计入全部三个维度（2026-12-26 已定）。
- `0` 表示该维度不限制。

## 3. 配置

全局默认值（`internal/config`，启动时校验为非负整数，事务内不读 env）：

| 环境变量 | 推荐默认 | 说明 |
| --- | --- | --- |
| `CONTROL_TENANT_QUOTA_MAX_CONCURRENT` | `16` | `0` = 不限 |
| `CONTROL_TENANT_QUOTA_RPM` | `60` | `0` = 不限 |
| `CONTROL_TENANT_QUOTA_DAILY_TOKENS` | `10000000` | `0` = 不限 |

按租户覆盖存新表 `vela.tenant_quotas`（迁移 024，编号随合入顺序顺延）：

```sql
CREATE TABLE vela.tenant_quotas (
    tenant_id      text PRIMARY KEY REFERENCES vela.tenants (id) ON DELETE CASCADE,
    max_concurrent integer NULL CHECK (max_concurrent IS NULL OR max_concurrent >= 0),
    rpm            integer NULL CHECK (rpm IS NULL OR rpm >= 0),
    daily_tokens   bigint  NULL CHECK (daily_tokens IS NULL OR daily_tokens >= 0),
    updated_by     text NOT NULL,
    updated_at     timestamptz NOT NULL DEFAULT clock_timestamp()
);
```

列为 `NULL` 表示使用全局默认；生效值 = `COALESCE(覆盖值, 全局默认)`。

token 账本：

```sql
CREATE TABLE vela.tenant_token_usage (
    tenant_id   text NOT NULL REFERENCES vela.tenants (id) ON DELETE CASCADE,
    day         date NOT NULL,          -- UTC 自然日，取 DB 时钟
    used_tokens bigint NOT NULL DEFAULT 0 CHECK (used_tokens >= 0),
    PRIMARY KEY (tenant_id, day)
);
ALTER TABLE vela.agent_requests
    ADD COLUMN quota_charged_tokens bigint NOT NULL DEFAULT 0;
```

另需索引：`agent_requests (tenant_id, created_at)` 与部分索引
`agent_requests (tenant_id) WHERE status IN ('queued','admitted')`。账本保留 90 天，由既有清理循环删除。

## 4. 拦截点

### 4.1 租户提交 `POST /v1/requests`

在现有创建事务内、写入请求之前：

1. 幂等重放（同 `(tenant, agent, requestId)` 已存在）直接返回已有请求，**不消耗也不判定配额**。
2. 取事务级 advisory 锁 `pg_advisory_xact_lock(<由租户 id 派生的键>)`，串行化同租户的配额判定。不锁
   `tenants` 行：行级 `FOR UPDATE` 会与所有引用该租户的外键插入（`FOR KEY SHARE`）冲突。该锁只有配额判定
   使用，持锁期间只做计数读取与本请求插入，不会与其他路径形成锁环。
3. 依次判定 `concurrent`、`rpm`、`daily_tokens`，任一超限即回滚并返回：

```http
HTTP/1.1 429 Too Many Requests
Retry-After: <seconds>

{"error":"quota exceeded","quota":"concurrent"}
```

`quota` ∈ `concurrent | rpm | daily_tokens`（additive 字段，错误包络其余不变）。`Retry-After`：
`rpm` = 窗口内最早一条请求滑出窗口的剩余秒数（向上取整，≥1）；`daily_tokens` = 距下一个 UTC 零点的秒数；
`concurrent` = 固定 `5`（无法预知名额何时释放）。

同租户提交被该锁串行化。这是有意的取舍：判定只涉及两次索引计数和一次主键读取，开销小；配额关闭
（三维度生效值都为 `0`）时跳过该租户准入排他锁。

每次准入在读取覆盖值前还会获取共享事务 advisory 锁 `tenant-quota-transition:<tenant-id>`，覆盖值更新则获取
同名排他锁。因此不限额的提交彼此仍可并发，但管理员启用或调整限额会等待已经读到旧配置的在途准入完成，
后续准入不会漏掉这些在途请求。该共享锁是 §4.1 准入排他锁之外的配置转换协调，不改变上述全 `0` 快路径。
可能派生子调用的观测采用同样的配置转换与准入锁顺序。

dedicated 请求在同步 provision Actor/binding 前执行一次不加锁的配额预检，已经超限时直接返回上述 `429`，
避免为不会准入的请求创建 dedicated Actor。自然键重放仍先返回已有请求；事务内的权威配额判定保持不变。

### 4.2 子调用派发

在 Q19 子调用派发事务内，**目标解析之后、调用树预算预留之前**，按 §4.1 第 2–3 步判定子请求所属租户
（与父请求同租户）。超限时不创建子请求，wait 直接解决为
`/input kind:"error"`（`code:"quota_exceeded"`，`message` 写明维度），父 Agent 自行处理（Q23-4）；
父请求的其他 pending 不受影响。与 Q19-④「目标不可用则保持 `open` 重试」不同，配额超限**不重试**。

### 4.3 不受配额约束的操作

`/input`（审批、澄清、事件投递）、取消、SSE、查询、等待中请求恢复执行。

## 5. token 入账

### 5.1 入账时机

复用 Q19 的观测路径：reconciler 每次从 `GET /submissions/:id`（v2 §7.1 `usage[]`）或终态结果拿到某请求的
累计用量 `total` 时，在同一事务内：

```sql
delta = GREATEST(total - agent_requests.quota_charged_tokens, 0)
UPDATE agent_requests SET quota_charged_tokens = quota_charged_tokens + delta …;
INSERT INTO tenant_token_usage (tenant_id, day, used_tokens)
VALUES ($tenant, (now() AT TIME ZONE 'UTC')::date, delta)
ON CONFLICT (tenant_id, day) DO UPDATE SET used_tokens = tenant_token_usage.used_tokens + EXCLUDED.used_tokens;
```

增量记在**观测发生时**的 UTC 日，跨零点运行的请求会把用量分摊到两天，不回溯。每个请求（根或子）只按
自身 `usage[]` 入账（v2 §7.1：submission 用量不含子调用），因此调用树总量 = 各节点之和，无重复计数。

### 5.2 与调用树预算的关系

Q19 调用树预算（`CONTROL_SUBAGENT_MAX_TOKENS`）限制单棵树，本文限制整个租户的日用量，两者独立判定，
同时生效。

[#186 run 级预算提案](run-budget.md)拟在每次发出 LLM 请求前检查当前 run 及其子树的额度。
日配额仍按实际观测到的各 submission 用量在 UTC 日入账，仍只在新请求准入时判定。
模型调用预留、子树额度和续批都不会扣减、退款或重置日配额。

### 5.3 残留限制

- 内置 adapter 的 `runUsage` 目前只有 `"final"`，运行中的请求在终态前不入账；日额度只在新请求进入时判定，
  因此并发的长请求可使当日用量超出上限，超出部分照常记账（Q23-3：不取消在途请求）。
- 未声明 `runUsage` 的 runtime 不入账。

## 6. 规范修订（随实现 PR 一并提交）

- `docs/api-contract.md`：`POST /v1/requests` 增加 `429` + `quota` 字段 + `Retry-After`；新增 §7 的接口。
- `docs/runtime-protocol-v2.md` §4.5：控制面子调用错误码增加 `quota_exceeded`（additive；runtime 对
  `code` 只透传，不需要改 adapter）。`api-contract.md` 子调用错误码列表同步。

## 7. API

admin（admin token / admin session，写操作需 CSRF，审计 `tenant_quota.update`）：

- `GET /admin/v1/tenants/:id/quota`
- `PUT /admin/v1/tenants/:id/quota`，严格 JSON，三个字段均可选，值为非负整数或 `null`（`null` = 恢复全局
  默认）；未出现的字段不变。

```json
{
  "effective": { "maxConcurrent": 16, "rpm": 60, "dailyTokens": 10000000 },
  "overrides": { "maxConcurrent": null, "rpm": 120, "dailyTokens": null },
  "usage": { "concurrent": 3, "rpm": 7, "dailyTokens": 1520033, "day": "2026-12-26" }
}
```

租户：`GET /v1/quota` 返回本租户的 `effective` 与 `usage`（不含 `overrides`）。Console 在租户详情页展示
并允许 admin 编辑（随 D1c）。

## 8. 可观测

- 指标：`vela_tenant_quota_rejections_total{quota,origin}`（`origin` = `tenant` | `subagent`）、
  `vela_tenant_tokens_used_total`（不带租户标签，避免高基数；按租户查询走 API）。
- 拒绝不写审计（量大）；覆盖值变更写审计。

## 9. 实现拆分（每个 PR ≤ 500 行）

| 子项 | 内容 |
| --- | --- |
| D1a | 迁移 024、配置项、admin `GET/PUT quota`、租户 `GET /v1/quota`、api-contract |
| D1b | 提交路径与子调用派发路径的判定（advisory 锁、`429`、`quota_exceeded`）、v2 §4.5 修订、集成测试（多副本并发提交不超额） |
| D1c | token 入账（观测增量、UTC 日账本、清理）、指标、Console 展示 |

## 10. 决策（Q23，2026-12-26 人工拍板）

| # | 问题 | 结论 |
| --- | --- | --- |
| Q23-0 | 配置形态与范围 | 维度为并发 / 每分钟请求数 / 每日 token；推荐默认值 + 按租户覆盖；超限 `429`；子调用计入（2026-12-26） |
| Q23-1 | 并发计哪些请求 | 不计等待中（`interrupted`）的请求 |
| Q23-2 | token 周期 | UTC 自然日 |
| Q23-3 | token 超限时在途请求 | 只拦新请求，在途请求继续 |
| Q23-4 | 子调用触发配额 | 立即以 `error code:"quota_exceeded"` 注回父 Agent，不重试 |
