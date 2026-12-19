# Vela Studio

Vela 的通用 Agent 工作台：对话、定时任务、产物、技能与提问模板，一套界面同时接 Vela 控制面与本仓库后端。

- **前端**：Vite 6 + React 19 + TypeScript + Tailwind v4 + **shadcn/ui（Radix 原语）** + zustand + react-router 7
- **后端（BFF）**：`server/`，Node 24 + TypeScript + **PostgreSQL（`pg`）**，见 [`server/README.md`](server/README.md)
- **数据**：对话 / 智能体 / 请求走 **Vela 控制面**；定时任务 / 产物 / 技能 / 提问模板走 **本仓库后端**；后端不可用时自动回落演示数据

## 运行

```bash
cd studio
npm install

npm run server       # 后端 http://127.0.0.1:8787（PostgreSQL + 自动迁移 + 播种）
npm run dev          # 前端 http://localhost:5174（/api/studio → 后端，/api → Vela 控制面）
npm run build        # tsc --noEmit && vite build
npm test             # 35 个用例（前端纯函数 + 后端 API）；后端用例需要 STUDIO_TEST_DATABASE_URL
```

没有控制面时：`npm run server:fake`（假控制面 8090）+ `VELA_CONTROL_URL=http://127.0.0.1:8090 npm run server`。

## 数据源

| 页面 | 数据来源 | 后端不可用时 |
| --- | --- | --- |
| 新对话 / 会话 | Vela 控制面（`/v1/agents`、`/v1/requests`、SSE） | 演示数据 + mock 流式 |
| 定时任务 / 产物中心 / 技能市场 | 本仓库后端（PostgreSQL） | 演示数据 |
| 提问模板 | 本仓库后端 | 演示数据 |

- 启动时探测 `GET /api/studio/healthz`；不可用就整页回落演示数据，交互照常可用。
- 对话侧：左下角用户区 →「数据源与账号」→ tenant API key 登录（cookie 会话 + 内存 CSRF，不写本地存储）。
- `VITE_DATA_SOURCE=auto|vela|mock` 控制对话数据源（默认 `auto`：有 tenant 会话就走 Vela）。

## 页面

| 路由 | 内容 |
| --- | --- |
| `/` | 新对话：Hero + 输入卡（旋转描边）+ 场景胶囊 + 模板区 |
| `/session/:id` | 会话：思考推理 / 工具调用 / SQL / 表格 / 图表 / Markdown 答案 / 输入卡 |
| `/scheduled` | 定时任务：模板卡 + 任务列表/运行记录 + 卡片/列表视图 + 立即运行 / 暂停 / 删除 |
| `/artifacts` | 产物中心：筛选 + 表格 + 右侧可拖拽详情栏 + 从 Vela 同步 |
| `/skills` | 技能市场：推荐位 + tabs + 分类 chips + 分页加载 + 创建技能 |

## 目录

```
server/                     # BFF：app.ts 路由、db.ts 连接池+迁移、vela.ts 透传、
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
  data/                     # types.ts / mock.ts / stream.ts / vela.ts（Vela 适配层）
  stores/                   # ui.ts / chat.ts / auth.ts / studio.ts（BFF 数据）
  pages/                    # 5 个页面
scripts/fake-vela.mjs       # 联调用假控制面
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
| 账号 | `POST /auth/tenant/login`、`/auth/admin/login`、`GET /auth/session`、`POST /auth/logout` |

后端接口见 [`server/README.md`](server/README.md)（定时任务 CRUD + 立即运行、产物同步、技能分页、模板维护）。

## 界面规范

**版式**：侧栏 280px（折叠 60px，320ms 过渡）、灰底 `#F9F9F9` + 白卡 `r=20`、50px header（pill 32px / r=12 / 0.5px 内描边）、首页列 800px、聊天列 848px、列表页列 max 1600px、item 36px / r=8 / hover `#F2F2F2` / active 白底 + `0 1px 2px rgba(0,0,0,.06)`。

**Token**：品牌色 `#3772ff`、文字 `#0c0d0e / #42464e / #737a87`、描边 `#dde2e9 / #e3e5eb`、填充 `#f8f9fb`、圆角体系（8 / 12 / 16 / 20）、阴影与动效曲线，全部集中在 `src/index.css` 顶部。

**交互**：⌘J 新对话并聚焦输入框、侧栏折叠、输入卡旋转描边（生成中 4s、空闲 10s）+ 模糊辉光、发送按钮 hover 渐变互换、模板 hover「使用模板」+ 点击填充、tabs 墨条滑动、下拉/悬浮提示、产物行选中 + 右侧栏拖拽调宽、技能分页加载骨架屏、消息复制/点踩、回到底部、停止生成。

## 验证记录

- `npm run build`（含 `tsc --noEmit`，覆盖 `src` + `server` + `test`）通过；`npm test` 35/35 通过。
- **控制面联调**：cookie 登录 → agents → 提交（带 CSRF 成功、缺 CSRF 403）→ SSE `event: request` → 详情 → 按 aggregateId 列表；刷新恢复会话；退出回落演示数据。
- **后端 + PostgreSQL**：模板创建/使用计数、定时任务创建/暂停/恢复、「立即运行」经 BFF 用 cookie+CSRF 提交到控制面并拿到 request id、产物收藏与同步、技能创建与安装量 +1，刷新后全部持久化。
- **假控制面**：progress 快照 → 思考/工具块、终态 `answer` 覆盖、同会话多轮、刷新还原。

## 未做 / 限制

- 未做暗色模式。
- 图表用内联 SVG 折线；SQL 高亮为自写正则；输入框是 `<textarea>`（无 `@` 唤起技能菜单）。
- 未接入 i18n 与前端监控。
- 控制面侧限制：progress 是快照且不重放（刷新后只剩终态答案）；列表接口只给 200 字 `promptPreview`；admin 接口（租户/API key/aggregate bindings）尚未接入页面。
- 后端资源目前是**全局**的（没有按 tenant 隔离）；扩展方式见 `server/README.md`。
