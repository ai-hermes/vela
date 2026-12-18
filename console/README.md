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
`http://127.0.0.1:8080/v1/agents`）。代理会转发 `Authorization` 头，并对 SSE 请求禁用压缩/缓冲。

先按仓库根 README 启动 control-plane（默认监听 127.0.0.1:8080），再打开控制台。

## Token 与鉴权

- **Tenant token**：在页面右上角输入 tenant API key 并保存，仅存于
  `sessionStorage`（key：`vela.tenantToken`），关闭标签页即清除；不会写入
  `localStorage` 或仓库。
- **Admin token**：在 `/admin` 页面输入，同样仅存于 `sessionStorage`
  （key：`vela.adminToken`）。浏览器里保存 admin token 只是本地开发便利，生产需要
  真正的会话或 BFF。

## 页面

- `/` **Playground**：选择 Agent → 输入 prompt、可选 aggregateId（DNS-1123 label，留空为
  `default`）→ 提交请求 → 通过 SSE（fetch + ReadableStream，支持 `Authorization` 与
  `Last-Event-ID`）跟进到终态，失败时回退轮询；SSE 期间按 `event: progress` 完整快照展示
  实时进度（排队、思考过程、生成中文本、工具调用输出），终态后以 `answer` 为准。展示
  `answer.text` / provider / model，或 `failure.kind` / `failure.reason` / `lastError`。不解析 raw `result`。
- `/requests`：`GET /v1/requests?limit=&status=&aggregateId=&cursor=` 分页表格，支持
  上一页/下一页；后端接口未部署时优雅展示错误。
- `/agents`：`GET /v1/agents` 列表。
- `/admin`：admin token → `GET /admin/v1/tenants` 与
  `GET /admin/v1/tenants/:tenantId/api-keys`，401/404 友好提示。

## 脚本

```bash
npm run dev        # 开发服务器（含 /api 代理）
npm run build      # tsc --noEmit && vite build
npm run typecheck  # tsc --noEmit
npm test           # node:test 运行 SSE 解析器单测
```

## 目录

```
src/
  api/          types.ts（契约类型）、client.ts（fetch 封装）、sse.ts（SSE 解析器）
  stores/       auth（sessionStorage token）、agents、playground（Zustand）
  components/   Layout、StatusBadge、TokenRequired、ui/（button/input/textarea/card/badge/select/table/label）
  pages/        PlaygroundPage、RequestsPage、AgentsPage、AdminPage
test/           sse.test.ts
```
