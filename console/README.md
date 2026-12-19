# Vela Console

Vela 的 Web 控制台（Vite + React + TypeScript + Tailwind CSS + shadcn/ui 风格组件 + Zustand）。

## 本地开发

需要 Node 24.10+。

```bash
cd console
npm install
npm run dev
```

开发服务器默认监听 `http://localhost:5173`，并将 `/api` 代理到本地 control-plane
`http://127.0.0.1:8080`（rewrite 去掉 `/api` 前缀，例如 `/api/v1/agents` →
`http://127.0.0.1:8080/v1/agents`）。代理会转发同源 cookie，并对 SSE 请求禁用压缩/缓冲。

先按仓库根 README 启动 control-plane（默认监听 127.0.0.1:8080），再打开控制台。

## 会话与鉴权

浏览器不再把任何 token 写入 `sessionStorage` / `localStorage`，而是使用 control-plane
下发的服务端会话 cookie：

- **Tenant 登录**：在顶部栏、未登录页面提示卡片（Playground / Requests / Agents）输入
  tenant API key，前端调用 `POST /api/auth/tenant/login`。成功后 control-plane 下发
  `vela_tenant_session`（`HttpOnly`、`Path=/`、`SameSite=Lax`，`Secure` 由服务端配置/TLS
  决定），响应里的 `csrfToken` 只保存在内存中。
- **Admin 登录**：在 `/admin` 页面输入 admin token，调用 `POST /api/auth/admin/login`，
  下发独立的 `vela_admin_session` cookie。tenant 与 admin 会话互相隔离，可同时登录；
  登出按钮分别位于顶部栏与 `/admin` 页面。
- **CSRF**：cookie 会话下的写请求（POST / PATCH / DELETE）由 `apiFetch` 自动附加
  `X-CSRF-Token`（tenant 接口用 tenant 会话的 token，admin 接口用 admin 会话的 token）；
  GET 与 SSE 不需要 CSRF。
- **刷新保持登录**：应用启动时调用 `GET /api/auth/session` 恢复 `{tenant, admin}` 会话状态；
  401 时会清空对应会话并让页面提示重新登录。
- **登出**：顶部栏支持退出 Tenant / 退出 Admin / 全部退出，调用 `POST /api/auth/logout`
  撤销服务端会话并清除 cookie。
- **开发代理**：Vite `/api` 代理同源转发 cookie；`CONTROL_SESSION_COOKIE_SECURE=auto`
  在本地 http 下不加 `Secure`。生产需 HTTPS（或在反向代理传
  `X-Forwarded-Proto: https`，或显式设置 `CONTROL_SESSION_COOKIE_SECURE=true`）。

## 页面

- `/` **Playground**：选择 Agent → 输入 prompt、可选 aggregateId（DNS-1123 label，留空为
  `default`）→ 提交请求 → 通过 SSE（fetch + ReadableStream，携带同源 cookie 与
  `Last-Event-ID`）跟进到终态，失败时回退轮询；SSE 期间按 `event: progress` 完整快照展示
  实时进度（排队、思考过程、生成中文本、工具调用输出），终态后以 `answer` 为准。展示
  `answer.text` / provider / model，或 `failure.kind` / `failure.reason` / `lastError`。不解析 raw `result`。
- `/requests`：`GET /v1/requests?limit=&status=&aggregateId=&cursor=` 分页表格，支持
  上一页/下一页；后端接口未部署时优雅展示错误。点击 id 进入请求详情。
- `/requests/:id`：`GET /v1/requests/:id` 请求详情页（含完整 prompt 与复制按钮、answer、
  failure、lastError，原始 result 仅折叠诊断显示），支持刷新与返回列表；404/错误单独提示。
- `/agents`：`GET /v1/agents` 列表，展示 `isolationPolicy` 列（`shared` / `dedicated`；缺失时按
  `shared` 处理）；登录 admin 会话后可通过行内按钮启用/禁用
  （`PATCH /admin/v1/tenants/:tenantId/agents/:agentId`）。
  - `dedicated` Agent 会为每个 aggregate 懒创建独立 Actor（首次请求时创建），行内提供
    「查看 aggregates」入口展开 aggregate bindings 面板
    （`GET /admin/v1/tenants/:tenantId/agents/:agentId/aggregate-bindings`，需 admin 会话）。
  - 面板展示 aggregateId / state（Badge 区分 active、provisioning、suspended、failed、
    deleting/retired）/ actorName / actorUid / bindingId / lastActivityAt / lastError /
    updatedAt；支持刷新与关闭。未登录 admin 时提示且不发请求；空状态提示「暂无
    aggregate binding（首个请求时懒创建）」；401 提示管理员会话无效或未授权，404 提示
    Agent 不存在或不属于该租户。切换 Agent、刷新 Agent 列表或关闭面板会清理旧数据与错误。
  - `shared` Agent 不显示 aggregate bindings 入口。
- `/admin`：admin 登录/登出 → 租户列表/创建（`POST /admin/v1/tenants`）、API key 列表/签发
  （`POST .../api-keys`，明文 key 仅展示一次且不持久化）/撤销（`DELETE .../api-keys/:keyId`），
  401/404 友好提示。

## 脚本

```bash
npm run dev        # 开发服务器（含 /api 代理）
npm run build      # tsc --noEmit && vite build
npm run typecheck  # tsc --noEmit
npm test           # node:test 运行 SSE、aggregate bindings、会话与 CSRF 单测
```

## 目录

```
src/
  api/          types.ts（契约类型）、client.ts（fetch 封装）、sse.ts（SSE 解析器）
  stores/       auth（服务端会话状态）、agents、playground（Zustand）
  components/   Layout、StatusBadge、TokenRequired、ui/（button/input/textarea/card/badge/select/table/label）
  pages/        PlaygroundPage、RequestsPage、RequestDetailPage、AgentsPage、AdminPage
test/           sse.test.ts、aggregate-bindings.test.ts、auth-session.test.ts
```
