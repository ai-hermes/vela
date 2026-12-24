# Vela Studio

OIDC / Dex login setup and local startup: [deploy/dex/README.md](deploy/dex/README.md). In OIDC mode all `/api/*` traffic must pass through the Studio BFF; conversations and user-created Studio resources are **isolated per OIDC user** (see [安全与租户隔离](#安全与租户隔离)). Without OIDC the BFF is a **single-tenant bridge** to the control plane.

Vela 的官方参考实现（reference implementation），展示如何在 Vela 上构建一个**多用户**终端 Agent 应用：对话、定时任务、产物、本地技能/提问模板与真实工具记录。一套界面同时接 Vela 控制面与本仓库 BFF。

- **前端**：Vite 6 + React 19 + TypeScript + Tailwind v4 + **shadcn/ui（Radix 原语）** + zustand + react-router 7
- **后端（BFF）**：`server/`，Node 24 + TypeScript + **PostgreSQL（`pg`）**，见 [`server/README.md`](server/README.md)
- **数据**：对话 / 智能体 / 请求 / 工具历史 / 产物走 **Vela 控制面**（产物走 5.3 presigned artifacts）；定时任务 / 本地技能目录 / 提问模板走 **本仓库后端**；服务不可用时显示连接错误

参考实现里已经落地的多用户与真实能力：OIDC 登录下的会话/请求/产物/本地资源按用户隔离（S1）、真实取消（S2）、HITL pending inputs 审批与澄清（S3）、定时任务运行状态同步（S4）、真实产物与工具记录而不是假数据（S5）。

## 运行

```bash
cd studio
npm install

npm run server       # 后端 http://127.0.0.1:8787（PostgreSQL + 自动迁移）
npm run dev          # 前端 http://localhost:5174（/api/studio → 后端，/api → Vela 控制面）
npm run build        # tsc --noEmit && vite build
npm test             # 前端纯函数 + 后端 API + 静态/配置；后端用例需要 STUDIO_TEST_DATABASE_URL
```

## 单镜像运行（BFF + SPA）

`studio/Dockerfile` 是一个多阶段镜像：build 阶段 `npm ci` + `vite build` 产出 `dist/`，runtime 阶段只带 `node_modules`（prune 掉 devDeps）、`server/`（含 `server/migrations/**`）、`dist/` 与 `package.json`，以非 root 的 `node` 用户启动。

```bash
docker build -t vela-studio studio
docker run --rm -p 8787:8787 \
  -e DATABASE_URL=postgresql://vela:local-vela-only@host:5432/vela \
  -e VELA_CONTROL_URL=http://control-plane:8080 \
  vela-studio
```

镜像默认 `STUDIO_STATIC_DIR=/app/dist`、`PORT=8787`、`HOST=0.0.0.0`、`STUDIO_DB_SCHEMA=studio`，`CMD ["node","server/index.ts"]`。BFF 同时托管 SPA：`/api/*`、`/healthz`、`/studio/*`、`/console/*` 保持原路由，其余路径回落 `index.html`（`/assets/*` 长缓存、HTML `no-cache`）。不设置 `STUDIO_STATIC_DIR` 时行为与之前一致。

## 配置 bundle（第三方配置）

operator 可以把 OIDC/Dex、tenant、控制面地址等写进挂载的配置文件（ConfigMap/Secret），不用散装几十个 env：

```json
{
  "STUDIO_OIDC_ISSUER": "https://dex.example.com",
  "STUDIO_OIDC_CLIENT_ID": "vela-studio",
  "STUDIO_OIDC_CLIENT_SECRET": "...",
  "STUDIO_OIDC_ALLOWED_EMAILS": "ops@example.com",
  "STUDIO_PUBLIC_URL": "https://studio.example.com",
  "STUDIO_VELA_TENANT_ID": "tenant-a",
  "VELA_TENANT_KEY": "acp_...",
  "VELA_CONTROL_URL": "http://control-plane.vela.svc:8080",
  "STUDIO_DB_SCHEMA": "studio"
}
```

- `STUDIO_CONFIG_FILE`：单个 JSON 文件的绝对路径；`STUDIO_CONFIG_FILES`：逗号分隔的多个绝对路径，按顺序合并（后读覆盖先读）。
- 文件是**扁平 JSON 对象**：key 为 env 名，value 为 string/number/boolean；非法 JSON、嵌套/数组/`null` value、相对路径会在启动时以清晰错误失败。
- **优先级：进程已有的显式 env > bundle 文件**——bundle 只补缺省，不会覆盖已显式设置的 env。
- 日志与异常**不打印任何 value**（`VELA_TENANT_KEY`、OIDC secret 不会进日志）。

k8s 挂载建议：非敏感项放 ConfigMap，密钥/tenant key 放 Secret，分别 mount 成文件后用 `STUDIO_CONFIG_FILES` 指过去，例如 `/etc/vela/studio/config.json,/etc/vela/studio/secret.json`（secret 文件放后面以覆盖同名项）。路径必须是绝对路径，文件只读挂载即可。


## 数据源

| 页面 | 数据来源 | 后端不可用时 |
| --- | --- | --- |
| 新对话 / 会话 / 工具记录 | Vela 控制面（`/v1/agents`、`/v1/requests`、SSE、`/v1/requests/:id/tools`） | 登录提示或连接错误 |
| 产物中心 | **仅展示通过 Studio 上传的** Vela 控制面 5.3 presigned artifacts（BFF 代调 intent / presigned PUT / list / download-url / presigned GET / delete）；运行时产物按决策 L 暂不接入 | 空态或连接错误 |
| 定时任务 | 本仓库后端（PostgreSQL） | 空态或连接错误 |
| 本地技能目录 / 提问模板 | 本仓库后端（PostgreSQL，**本地提示词目录，不会安装到 Agent 运行时**） | 空态或连接错误 |

- 启动时探测 `GET /api/studio/healthz`；不可用时显示连接错误，不提供数据回退。
- 对话侧：左下角用户区 →「数据源与账号」→ tenant API key 登录（cookie 会话 + 内存 CSRF，不写本地存储）。

## 页面

| 路由 | 内容 |
| --- | --- |
| `/` | 新对话：Hero + 输入卡（旋转描边）+ 场景胶囊 + 模板区 |
| `/session/:id` | 会话：思考推理 / 工具调用 / SQL / 表格 / 图表 / Markdown 答案 / 输入卡 / **工具记录**（真实 `/tools` 历史） |
| `/scheduled` | 定时任务：模板卡 + 任务列表/运行记录 + 卡片/列表视图 + 立即运行 / 暂停 / 删除 |
| `/artifacts` | 产物中心：**仅 Studio 上传的**真实 5.3 产物上传 / 列表 / 详情 / 下载 / 删除（状态、媒体类型、大小、digest、URI）；运行时产物未接入（决策 L） |
| `/skills` | 本地技能目录：明确标注为 Studio 本地提示词目录（非 Actor 工具/技能）+ 分类/搜索/创建/删除 |

## 目录

```
server/                     # BFF：app.ts 路由、static.ts 静态 SPA、config.ts 配置 bundle、
                            # db.ts 连接池+迁移、vela.ts 透传、
                            # routes/*、cron.ts、scheduler.ts、migrations/*.sql
src/
  api/                      # client.ts / sse.ts / sse-parser.ts（Vela）/ studio.ts（BFF）
  index.css                 # 设计 token + 外壳/组件类
  components/
    ui/                     # shadcn/ui：button / input / badge / card / avatar / skeleton /
                            #           tabs / dropdown-menu / tooltip / select / dialog（Radix）
    shell/                  # AppShell / Sidebar / AgentSelector / HistoryList / UserFooter /
                            # AppHeader / AccountDialog
    chat/                   # PromptComposer / Hero / SceneChips / TemplateSection /
                            # MessageList / blocks / Markdown / markdown-parser
    common/                 # PageContainer / PageHeader / EmptyState / UnderlineTabs
  stores/                   # ui.ts / chat.ts / auth.ts / studio.ts（BFF 数据）
  pages/                    # 5 个页面
test/                       # markdown / sse-parser / vela / cron / server（BFF API）
```

## 接入 Vela 的映射（对话侧）

| Vela Studio | Vela 控制面 |
| --- | --- |
| 智能体选择 | `GET /v1/agents` |
| **会话 = aggregateId**（同 aggregate 的请求共享上下文，多轮对话复用同一个） | `POST /v1/agents/:agentId/requests {prompt, aggregateId, requestId}` |
| 流式过程块（思考 / 工具 / 生成中答案） | `GET /v1/requests/:id/events` 的 `event: progress`（**全量快照**，整块替换） |
| 终态答案 / 失败 | 终态 `event: request` 的 `answer.text` / `failure`（progress 不重放，以终态为准） |
| 侧栏历史会话 | `GET /v1/requests?limit=100` 按 `aggregateId` 聚合 |
| 会话详情（多轮） | `GET /v1/requests?aggregateId=<id>&limit=100`，oldest-first 还原 |
| 请求工具历史（工具记录面板） | `GET /v1/requests/:id/tools`（OIDC 模式经 BFF 归属校验） |
| 产物（产物中心） | `POST /v1/artifacts`（intent）→ presigned `PUT`；`GET /v1/artifacts`；`GET /v1/artifacts/:id`；`GET /v1/artifacts/:id/download-url` → presigned `GET`；`DELETE /v1/artifacts/:id` |
| 账号 | `POST /auth/tenant/login`、`GET /auth/session`、`POST /auth/logout`（OIDC 走 `/api/auth/oidc/*`） |

后端接口见 [`server/README.md`](server/README.md)（定时任务 CRUD + 立即运行、真实产物 5.3 代理、本地技能分页/CRUD、提问模板维护）。

## 界面规范

**版式**：侧栏 280px（折叠 60px，320ms 过渡）、灰底 `#F9F9F9` + 白卡 `r=20`、50px header（pill 32px / r=12 / 0.5px 内描边）、首页列 800px、聊天列 848px、列表页列 max 1600px、item 36px / r=8 / hover `#F2F2F2` / active 白底 + `0 1px 2px rgba(0,0,0,.06)`。

**Token**：品牌色 `#3772ff`、文字 `#0c0d0e / #42464e / #737a87`、描边 `#dde2e9 / #e3e5eb`、填充 `#f8f9fb`、圆角体系（8 / 12 / 16 / 20）、阴影与动效曲线，全部集中在 `src/index.css` 顶部。

**交互**：⌘J 新对话并聚焦输入框、侧栏折叠、输入卡旋转描边（生成中 4s、空闲 10s）+ 模糊辉光、发送按钮 hover 渐变互换、模板 hover「使用模板」+ 点击填充、tabs 墨条滑动、下拉/悬浮提示、产物行选中 + 右侧栏拖拽调宽、技能分页加载骨架屏、消息复制/点踩、回到底部、停止生成。

## 验证记录

- **控制面联调**：cookie 登录 → agents → 提交（带 CSRF 成功、缺 CSRF 403）→ SSE `event: request` → 详情 → 按 aggregateId 列表；刷新恢复会话；退出回落空态或连接错误。
- **后端 + PostgreSQL**：模板创建/使用/收藏/删除、定时任务创建/暂停/恢复/删除、「立即运行」经 BFF 用 cookie+CSRF 提交到控制面并拿到 request id、所有本地技能/模板与运行记录都持久化。
- **真实产物 5.3（stub 控制面测试）**：上传走 `POST /v1/artifacts` intent + presigned `PUT`（相对 URL 解析到控制面 base，presigned 请求不带任何 tenant 凭据/CSRF）；列表/详情/下载/删除；OIDC 下 `artifact_ownership` 归属过滤与跨用户 404（未映射的旧产物 fail closed），非 OIDC 仍为 tenant 级可见。未在本地起真实控制面做端到端联调，控制面行为以 `docs/artifacts.md` 契约测试桩模拟。
- **工具记录**：`GET /v1/requests/:id/tools` 经 BFF 归属校验，按能力 `features.toolCallHistory` 做 unsupported 状态，空态/错误/分页均有区分。

## 安全与租户隔离

- **非 OIDC = 单租户模式**（桥接控制面）：可配置 `VELA_TENANT_ID` 锁定唯一租户，登录会话的 `tenantId` 必须与其一致，否则写请求 403。选定方案是「单租户锁定」而不是给每张表加 `tenant_id`——非 OIDC 桥接本来只有一个租户。
- **OIDC = 多用户隔离（仅 Studio 侧）**：控制面仍是共享租户（唯一服务端 `VELA_TENANT_KEY`），Studio 在 BFF 里按 OIDC subject 记归属。`/api/v1/*` 不再原样透传（禁止 open proxy），只暴露 BFF 拥有的路由；会话（aggregateId）、请求详情/events/cancel/input/tools 都先校验归属，跨用户或未归属一律 404（不泄漏存在性）。
  - **产物归属（控制面 5.3）**：控制面产物只按 tenant 隔离，Studio 在 `artifact_ownership` 表记录 `artifact_id -> owner_subject`；OIDC 列表只返回当前用户映射的产物，详情/下载/删除先校验映射再调控制面，跨用户或未映射一律 404。新建产物在 intent 成功后立刻登记归属（上传失败留下的 pending 也归属创建者，可删除）；删除成功后释放映射。既存/历史 tenant 产物没有映射时在 OIDC 下**不可见（fail closed）**，不会自动分给任意用户；需要时由运维显式播种映射。
  - 定时任务、自建本地技能/模板用 `owner_subject` 隔离；本地共享技能/模板目录（`owner_subject IS NULL`）是 Studio 本地提示词资源，OIDC 下只读。非 OIDC 单租户桥接不写归属表，行为不变（产物保持 tenant 级可见）。详见 [server/README.md](server/README.md)。
- **CSRF**：非 OIDC 写请求（POST/PUT/PATCH/DELETE）必须带 `X-CSRF-Token`，并与控制面会话返回的 `csrfToken` 常量时间比较；缺失或不匹配 403。OIDC 模式由 `oidc.assertWrite` 校验（含 Origin）。
- **`VELA_TENANT_KEY` 与 Cookie 语义**：`resolveTenant` 调控制面 `GET /auth/session` 时必须用浏览器 Cookie（该接口只认 Cookie，不认 `Bearer`）。即使配了 `VELA_TENANT_KEY`，会话解析也强制走 Cookie，否则会出现「配了 key 后非 OIDC 会话永远解析失败、写操作全 401」。其它服务端调用（调度器自动触发）默认仍优先用 key；产物 5.3 元数据/删除在非 OIDC 下沿用浏览器 cookie+CSRF（有 key 时可用 key），OIDC 统一用服务端 key，而 presigned PUT/GET 永远不附加任何 tenant 凭据或 CSRF。
- **Session 限流与正缓存**：Studio BFF 为每个浏览器请求服务端解析会话，所有浏览器共享 Studio Pod 的出口 IP，因此控制面把 `GET /auth/session` 与登录分桶：登录/退出用 `CONTROL_AUTH_RATE_LIMIT_*`，会话用独立且更大的 `CONTROL_AUTH_SESSION_RATE_LIMIT_*`（默认 `50`/`100`，`RPS=0` 禁用），避免会话高频把登录桶打满。BFF 端只**正缓存**成功解析到的 tenant（5s）；`429`/`5xx`/网络异常/无 tenant **不写缓存**，直接返回 null，下一次请求立即重试，不把一次限流或抖动放大成整段 401。
- **代理体积上限**：`proxyToVela` 转发 `/api/*` 时对请求体设上限（默认 1 MiB，`VELA_PROXY_MAX_BYTES` 可调），超限返回 413。
- **调度去重 / UTC / 补跑**：`scheduled_runs` 有 `(task_id, scheduled_minute)` 部分唯一约束，调度器插入时 `ON CONFLICT DO NOTHING` 抢占执行权，多副本或并发同一分钟只会触发一次；cron 命中判定与分钟槽位都按 **UTC** 计算。分钟标记 `lastMinute` 只在本分钟任务**查询+触发都成功结束之后**才更新：PG 瞬断或触发异常时保持旧值，同一分钟的下一次 tick 会补跑（已抢到的任务靠唯一约束不会重复提交），避免同分钟永久漏跑。

## 未做 / 限制

- 未做暗色模式。
- 图表用内联 SVG 折线；SQL 高亮为自写正则；输入框是 `<textarea>`（无 `@` 唤起技能菜单）。
- 未接入 i18n 与前端监控。
- 控制面侧限制：progress 是快照且不重放（刷新后只剩终态答案）；列表接口只给 200 字 `promptPreview`；admin 接口（租户/API key/aggregate bindings）尚未接入页面。
- 后端资源隔离方案见上文「安全与租户隔离」：非 OIDC 保持单租户全局；OIDC 按 `owner_subject` 隔离用户自建资源，本地共享技能/模板目录在 OIDC 下只读。
- **产物限制**：Studio 产物中心**只展示通过 Studio 上传的**控制面 5.3 产物（创建/上传/列表/详情/下载/删除）；运行时产物（runtime artifacts）按决策 L 暂不接入，不在本 PR/本版本范围内。不支持收藏/归档/类型/来源会话等本地扩展字段，也没有把回答包装成产物。旧的 Studio 本地 `artifacts` 表（含历史手工/同步行）不再被 API 或页面读取，数据不会被自动删除，但不是控制面 5.3 产物，不会展示；需要真实产物请重新上传。
- **技能 / 模板定位**：Studio 没有 Actor 技能安装 API，本地技能目录与提问模板只是 Studio PostgreSQL 里的提示词/说明目录，不会注入 Agent 运行时；页面上已明确标注，旧的“安装量/推荐/官方/精选/NEW”假计数与只读假按钮已移除。
- **工具记录**：依赖控制面 `GET /v1/requests/:id/tools` 与运行时 `capabilities.features.toolCallHistory`；运行时未声明或 Actor 不可用时显示 unsupported/错误态，不伪造空记录。

## 数据规则

生产代码只访问 Vela 控制面和 Studio BFF。未登录、空数据、网络错误分别显示对应状态。启动仅执行数据库迁移，不插入业务数据。测试数据仅位于 `test/fixtures/`，不会被前端或服务端入口导入。已经存在数据库中的示例记录不会自动删除，需要单独核对后清理。
