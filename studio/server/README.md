# Vela Studio 后端（BFF）

Node 24 + TypeScript + PostgreSQL（`pg` 连接池）。零框架，只用 Node 内置模块 + `pg`。

- 自己的资源：`/studio/*`（也接受 `/api/studio/*`；旧路径 `/console`、`/api/console` 作为兼容别名继续可用）—— 定时任务、产物、技能、提问模板
- `/api/v1/*`：**非 OIDC** 原样透传（cookie / CSRF / SSE 都按流转发，不缓冲）；**OIDC** 由 BFF 拥有的路由接管，按用户归属隔离（不做 open proxy），见 [vela-v1](../server/routes/vela-v1.ts)
- 前端通过 Vite 代理同源访问：`^/api/studio` → 本服务，`/api` → Vela

## 运行

```bash
npm run server          # node server/index.ts，默认 http://127.0.0.1:8787

DATABASE_URL=postgresql://vela:local-vela-only@127.0.0.1:55440/vela \
STUDIO_DB_SCHEMA=studio \
VELA_CONTROL_URL=http://127.0.0.1:8080 \
VELA_TENANT_KEY=acp_xxx \
npm run server
```

| 环境变量 | 默认 | 说明 |
| --- | --- | --- |
| `PORT` / `HOST` | `8787` / `127.0.0.1` | 监听地址 |
| `DATABASE_URL` | `postgresql://vela:local-vela-only@127.0.0.1:55440/vela` | PostgreSQL |
| `STUDIO_DB_SCHEMA` | `studio` | 独立 schema，不碰控制面的 `vela.*` |
| `VELA_CONTROL_URL` | `http://127.0.0.1:8080` | 控制面地址 |
| `VELA_TENANT_KEY` | — | 服务端 tenant key：调度器自动触发时提交请求用 |
| `VELA_TENANT_ID` | — | 非 OIDC 单租户：会话 tenantId 必须匹配此值，否则 403 |
| `VELA_PROXY_MAX_BYTES` | `1048576` | 透传 `/api/*` 的请求体上限；超限返回 413 |
| `STUDIO_REQUIRE_AUTH` | `false` | `true` 时读接口也要求 tenant 会话 |
| `STUDIO_ALLOW_ANON_WRITES` | `false` | `true` 时允许未登录写（仅本地调试） |
| `STUDIO_SCHEDULER` | on | `off` 关闭进程内调度器 |
| `STUDIO_STATIC_DIR` | — | 静态 SPA 目录（如镜像内 `/app/dist`）；不设置则不做静态托管 |
| `STUDIO_CONFIG_FILE` | — | 配置 bundle：单个 JSON 文件的**绝对路径** |
| `STUDIO_CONFIG_FILES` | — | 配置 bundle：逗号分隔的多个 JSON 文件绝对路径，按顺序合并 |

启动时自动执行迁移（`server/migrations/*.sql`，记录在 `<schema>.schema_migrations`，用 `pg_advisory_xact_lock` 串行化），
不执行业务数据播种；测试夹具仅在测试环境显式加载。

## 静态 SPA 托管

设置 `STUDIO_STATIC_DIR`（例如镜像里的 `/app/dist`）后，BFF 会同时托管 Vite 产物，一个进程即可对外提供页面与 API：

- `/`、`/index.html` 与无扩展名的前端路由 → 回落 `index.html`（SPA fallback）；
- `/assets/*`、带内容 hash 的文件 → `Cache-Control: public, max-age=31536000, immutable`；
- 其余静态文件与 `index.html` → `Cache-Control: no-cache`；
- 只处理 `GET`/`HEAD`，其它方法返回 `405`；
- **不接管** `/api/*`、`/healthz`、`/studio/*`、`/console/*`（含 `/api` 别名）——这些路由/鉴权语义不变；
- 路径解码后拒绝 `..`、反斜杠与 NUL，并校验结果仍在静态目录内；带扩展名但不存在的资源返回 `404`，不会误返回 HTML。

未设置 `STUDIO_STATIC_DIR` 时静态托管完全不介入，行为与之前一致。`STUDIO_STATIC_DIR` 缺少 `index.html` 时启动直接失败（避免配错后页面静默 404）。

## 配置 bundle（第三方配置）

集群里可以把 OIDC/Dex、tenant、控制面地址等写进一份挂载的 ConfigMap/Secret JSON，而不是堆一堆 env。

- `STUDIO_CONFIG_FILE`：单个 JSON 文件的绝对路径；
- `STUDIO_CONFIG_FILES`：逗号分隔的多个 JSON 文件绝对路径，按列表顺序合并；
- 两者同时设置时，先读 `STUDIO_CONFIG_FILE`，再按顺序读 `STUDIO_CONFIG_FILES`，**后读的覆盖先读的**。

文件内容必须是**扁平 JSON 对象**：key 为 env 名，value 为 string / number / boolean（number/boolean 会转成字符串写入 env）。非法 JSON、非对象、嵌套/数组/`null` value、非法 key、相对路径或文件不可读都会让启动**以清晰错误失败**。

```json
{
  "STUDIO_OIDC_ISSUER": "https://dex.example.com",
  "STUDIO_OIDC_CLIENT_ID": "vela-studio",
  "STUDIO_OIDC_CLIENT_SECRET": "...",
  "STUDIO_PUBLIC_URL": "https://studio.example.com",
  "STUDIO_VELA_TENANT_ID": "tenant-a",
  "VELA_TENANT_KEY": "acp_...",
  "VELA_CONTROL_URL": "http://control-plane.vela.svc:8080",
  "STUDIO_DB_SCHEMA": "studio"
}
```

**优先级：进程已有的显式 env > bundle 文件**。bundle 只补缺省（`env[key] === undefined` 时才写入），不会覆盖已显式设置的 env，方便用 `-e` / Pod `env` 临时覆盖个别字段。

- 只设置了 `STUDIO_CONFIG_FILE(S)` 才生效，否则完全不介入；
- 日志只报告读了几个文件、写入/跳过几个变量，**不打印任何 value**（尤其 `VELA_TENANT_KEY`、OIDC secret），异常信息也不回显内容；
- k8s 建议把非敏感项放 ConfigMap、敏感项放 Secret，挂载成文件后用 `STUDIO_CONFIG_FILES` 指向对应路径（详见 [Studio README](../README.md#配置-bundle第三方配置)）。

## 数据模型

| 表 | 说明 |
| --- | --- |
| `aggregate_ownership` | OIDC 会话归属：`aggregate_id` 唯一，`owner_subject` = OIDC subject；非 OIDC 不写这张表 |
| `scheduled_tasks` | 定时任务：cron、prompt、agent、aggregateId、状态、最近运行、`owner_subject` |
| `scheduled_runs` | 运行记录：状态 `queued/success/failed/skipped`、摘要、关联的 Vela request id；`scheduled_minute`（UTC 分钟）+ `(task_id, scheduled_minute)` 部分唯一约束用于调度去重（手动触发为 NULL） |
| `artifacts` | 产物：`manual`（手工）或 `vela`（从控制面已完成回答同步），`(source, source_id)` 唯一、`owner_subject` |
| `skills` | 技能：标签 jsonb、安装量、官方/精选/自建标记、`owner_subject`（NULL = 共享目录） |
| `prompt_templates` | 提问模板：分类、使用次数、收藏/自建标记、`owner_subject`（NULL = 共享目录） |

## API

所有响应都是 JSON；错误为 `{"error": "..."}`，状态码遵循控制面风格（400/401/404/405/413/500）。
请求体是**严格 JSON**：未知字段直接 400。

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| GET | `/healthz` | `{status, schema, vela:{base, reachable}}` |
| GET | `/studio/scheduled/templates` | 模板卡（静态种子） |
| GET | `/studio/scheduled/tasks?q=&agentId=&status=` | 任务列表（含 `cronLabel`、`nextRunAt`） |
| POST | `/studio/scheduled/tasks` | 创建（校验 cron 与 aggregateId） |
| GET/PATCH/DELETE | `/studio/scheduled/tasks/:id` | 详情（含最近 20 条运行）/ 更新 / 删除 |
| POST | `/studio/scheduled/tasks/:id/run` | 立即运行：写 run 记录并提交到 Vela |
| GET | `/studio/scheduled/runs?taskId=&limit=` | 运行记录 |
| GET | `/studio/artifacts?tab=&kind=&agentId=&q=&sort=` | `tab=all/favorites/archived` |
| POST | `/studio/artifacts` | 手工创建 |
| POST | `/studio/artifacts/sync` | 从 Vela 拉取 `completed` 且有 `answer` 的请求生成产物（幂等） |
| PATCH/DELETE | `/studio/artifacts/:id` | 收藏 / 归档 / 改名 / 删除 |
| GET | `/studio/skills?tab=&category=&q=&limit=&cursor=` | 分页（`nextCursor` 为 base64url 偏移） |
| GET | `/studio/skills/recommended`、`/studio/skills/categories` | 推荐位、分类 |
| POST/PATCH/DELETE | `/studio/skills`、`/studio/skills/:id` | 自建技能与维护 |
| POST | `/studio/skills/:id/install` | 安装量 +1 |
| GET | `/studio/templates?tab=&q=` | 提问模板 |
| POST/PATCH/DELETE | `/studio/templates`、`/studio/templates/:id` | 维护 |
| POST | `/studio/templates/:id/use` | 使用次数 +1 |

## 鉴权

- 本服务**不存任何凭据**：用浏览器 cookie 调 Vela `GET /auth/session` 解析当前 tenant（结果缓存 5s）。
  - 该调用始终用 **Cookie**（`authMode: 'cookie'`）：`/auth/session` 只认 Cookie，不认 `Authorization: Bearer`。即使配置了 `VELA_TENANT_KEY` 也不会被 key 抢走，避免非 OIDC 会话永远解析失败。
- 默认：读接口公开，**写接口要求 tenant 会话**（401）。`STUDIO_REQUIRE_AUTH=true` 可让读接口也要求会话。
- **非 OIDC = 单租户**：配置 `VELA_TENANT_ID` 后，会话 tenantId 必须等于该值，否则 403。表结构不含 `tenant_id`（桥接只有一个租户，选定方案是单租户锁定而非分表）。
- **OIDC = 每用户隔离（Studio 侧）**：控制面仍是共享租户（唯一服务端 key）。BFF 用 `aggregate_ownership` 记每个 OIDC subject 拥有的 `aggregate_id`，所有 `/v1/*` 操作先校验归属；`scheduled_tasks` / `artifacts` / `skills` / `prompt_templates` 以 `owner_subject` 隔离用户自建数据（`NULL` 为共享目录，OIDC 下只读）。跨用户或未归属一律 404（不泄漏存在性）。
- **非 OIDC 写请求 CSRF**：POST/PUT/PATCH/DELETE 必须带 `X-CSRF-Token`，并与控制面会话的 `csrfToken` 常量时间比较；缺失或不匹配 403。OIDC 模式由 `oidc.assertWrite` 校验。
- **代理体积上限**：`proxyToVela` 转发 `/api/*` 的请求体上限默认 1 MiB（`VELA_PROXY_MAX_BYTES`），超限 413。
- 代浏览器调 Vela 写接口时，BFF 带上会话里的 `csrfToken`（或请求头里的 `X-CSRF-Token`）。

## 定时任务

- `server/cron.ts`：5 字段 cron（分 时 日 月 周），支持通配、步长、区间、列表；日/周同时限制时取并集。
- `server/scheduler.ts`：每 30s 扫描一次，cron 命中且**本分钟还没跑过**的任务触发一次。
  - 调度去重靠 `scheduled_runs (task_id, scheduled_minute)` 部分唯一约束 + `ON CONFLICT DO NOTHING`：多副本/并发同一分钟只有一个能插入并提交。
  - cron 命中判定与分钟槽位都按 **UTC**（`getUTC*` / `setUTC*`），容器时区不影响调度。
- 触发 = 写 `scheduled_runs` + `POST {vela}/v1/agents/:id/requests {prompt, aggregateId, requestId}`：
  - 手动触发：用调用者的 cookie + CSRF（不需要服务端 key）
  - 调度器触发：用 `VELA_TENANT_KEY`
  - 两者都没有：记为 `skipped`（不假装成功）

## 测试

```bash
STUDIO_TEST_DATABASE_URL=postgresql://vela:local-vela-only@127.0.0.1:55440/vela npm test
```

后端用例在临时 schema（`studio_test_*`）里跑，结束时 `DROP SCHEMA ... CASCADE`；没配 `STUDIO_TEST_DATABASE_URL` 时自动跳过。
Vela 用打桩 `fetchImpl`，不依赖真实控制面。

## 扩展

- 加表/改表：在 `server/migrations/` 新增 `00N_xxx.sql`（只增不改），重启自动应用。
- OIDC 会话归属：新会话由 BFF 生成 `chat-<hex>` 并 `claimAggregate` 原子登记；沿用已归属的 aggregateId 才放行。升级前已存在的 OIDC 会话没有归属记录，迁移后对既无归属也无人认领的旧会话不再可见/可继续（不向任意用户暴露旧全局数据），需要时可手动播种 `aggregate_ownership`。
- 加资源：`server/routes/` 新增模块，在 `server/app.ts` 的 `switch` 里挂上即可。
- 多租户隔离：目前资源是全局的；需要隔离时给各表加 `tenant_id` 并在 `RouteContext.tenant` 上过滤。
- 生产部署：本服务与前端同源（或由网关把 `/api/studio` 路由过来），控制面走内网；单镜像（BFF + 静态 SPA）用 `STUDIO_STATIC_DIR` 指定 `dist/`，见 `studio/Dockerfile`。
