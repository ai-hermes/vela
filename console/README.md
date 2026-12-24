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
  页面下方「工具调用」区块通过 `GET /v1/requests/:id/tools` 展示工具调用历史（详见下节）。
  请求处于 `waiting: true` 时详情与列表都会显示「等待输入」徽标。

### 请求详情页 · 待处理输入 / 审批卡片

详情接口返回 `pendingInputs` 时，页面在详情顶部**始终**渲染待处理卡片（与
`features.approvals` 是否存在无关）；但只有能力接口 `GET /v1/requests/:id/capabilities`
返回 `features.approvals === "live+decisions"` 时才启用决策操作：

- **能力判定（规范澄清）**：`features.approvals === "live"` 只表示实时 pending 可见性，
  **不**启用决策按钮；`"live+decisions"` 才启用 approve / reject / 改参（以及 clarification
  的 message）。其他非 `"live+decisions"` 值、能力缺失或能力接口失败一律 fail-closed。
- 未启用决策操作时，所有卡片（包括 `tool_approval` / `clarification`）均以只读方式渲染并
  显示明确的只读提示，不提供任何操作控件或消息发送；`subagent_call` 的子请求链接仍然保留。
- `tool_approval`（仅 `live+decisions`）：展示工具名/摘要/有界 pretty JSON 参数；支持批准、
  拒绝（可选原因）和「修改参数后批准」JSON 文本域（仅接受 JSON 对象，与原始参数等价时不发送
  `arguments`，非法 JSON 在本地拦截并提示）；展示 `deadlineAt` 时间戳/剩余倒计时与
  `lastRejection` 警告。参数编辑器内容有效且与原参数不同时显示修改状态提示，主按钮文案变为
  「批准并应用修改」；未修改时仍为「批准」。
- `clarification`（仅 `live+decisions`）：展示澄清内容、参数与截止时间，提供文本输入并发送
  `kind:"message"`（`target` 为 pending id，payload `{text}`）。
- `subagent_call` / `event` / `custom` 与未知类型：始终只读展示摘要/参数/类型，不提供审批
  操作；`subagent_call` 有 `childRequestId` 时链接到子请求详情；子请求详情显示
  `parentRequestId` 链接。
- 提交调用 `POST /v1/requests/:id/input`（cookie 会话自动带 `X-CSRF-Token`），每次动作使用
  `crypto` 随机幂等键，同一动作重试复用同一键，载荷变化后轮换；响应可包含 `requestId`、
  `inputId`、`waitId`、`accepted`、`delivery`；202 含 `delivery:"queued"` 时提示排队投递。
  提交中禁用所有操作；成功与 409/404 冲突后自动刷新详情，409 清晰提示待处理项可能已解决/
  过期；400/403/413/网络错误非破坏性展示。
- **等待时轮询**：请求非终态且 `waiting: true` 或 `pendingInputs` 非空时，详情页每 2 秒
  静默轮询一次（避免与上一次轮询重叠，不显示全页 loading、瞬时错误保留旧快照）；请求终态、
  不再等待或组件卸载时清除定时器。

### 请求详情页 · 工具调用面板

请求详情页的 `ToolCallsPanel` 通过 `GET /v1/requests/:id/tools?limit=&cursor=` 读取
Runtime Protocol v1 的中立 `ToolCallRecord` 历史。与 Playground 的实时 `progress` 面板
（SSE 快照，会随页面刷新丢失）不同，这里是已持久化的历史，**刷新后仍在**；两者并存、
互不替换，也不会互相去重。

- **加载/鉴权**：使用 tenant cookie 会话（`auth: 'tenant'`，无 `Authorization` 头），
  首次加载默认 `limit=50`（服务端范围 1..200）。
- **状态**：loading、空态（`暂无工具调用记录`）、错误态。401/403 提示会话失效需重新
  登录；404 表示请求不存在（可能已删除）；503 表示 Actor 未就绪、已重建或工具历史丢失
  （请求本身仍存在）；其它状态显示 HTTP 码与服务端信息。未 dispatch 的请求返回 200 空
  数组，走空态而非错误。
- **折叠卡片**：标题为 `name` + `kind` 徽标（`model`/`nested`）+ `status` 徽标（`done`
  绿色、`error` 红色、`running` 灰色、`blocked`/`interrupted`/`waiting` 琥珀色、未知
  状态降级为 outline）+ `durationMs` + `isError`；`nested` 调用额外显示 `parentCallId`。
  展开后分区展示：
  - **参数**：`arguments` JSON pretty + 复制；
  - **输出**：`output` 中 `type:text` 的分片拼接为等宽文本（可复制、最大高度内滚动）；
    `image`/其它类型仅给出占位提示（不渲染二进制）；`truncated` 时显示截断提示与
    `originalBytes`；无法解析为文本时回退展示原始 JSON；
  - **details**：JSON pretty + 复制；含 `fullOutputPath` 时单独展示并提示这是 Actor
    本地易失文件（Actor 重建后可能失效）；
  - **diagnostics**：`severity`/`code`/`message` 列表；
  - **structuredOutput / usage / adapter**：有值时折叠 JSON 展示（`adapter` 仅作诊断）。
- **分页**：`nextCursor` 非空时显示「加载更多」，追加下一页并按 `callId` 去重合并（重复
  `callId` 保留首次出现位置、后到的已定义字段覆盖）；「刷新」重新拉取第一页并清空已加载
  内容。复制使用 `navigator.clipboard`，失败时按钮显示「复制失败」。
- `/agents`：`GET /v1/agents` 列表，展示 `isolationPolicy` 列（`shared` / `dedicated`；缺失时按
  `shared` 处理）；登录 admin 会话后可通过行内按钮启用/禁用
  （`PATCH /admin/v1/tenants/:tenantId/agents/:agentId`）。
  - `dedicated` Agent 会为每个 aggregate 懒创建独立 Actor（首次请求时创建），行内提供
    「查看 aggregates」入口展开 aggregate bindings 面板
    （`GET /admin/v1/tenants/:tenantId/agents/:agentId/aggregate-bindings`，需 admin 会话）。
  - 面板展示 aggregateId / state（Badge 区分 active、provisioning、suspended、failed、
    deleting/retired）/ generation / actorName / actorUid / bindingId / lastActivityAt /
    lastError / updatedAt；支持刷新与关闭。未登录 admin 时提示且不发请求；空状态提示「暂无
    aggregate binding（首个请求时懒创建）」；401 提示管理员会话无效或未授权，404 提示
    Agent 不存在或不属于该租户。切换 Agent、刷新 Agent 列表或关闭面板会清理旧数据与错误。
  - 每行按 state 提供生命周期操作（admin 会话 + 自动 `X-CSRF-Token`，操作前 `window.confirm`
    说明后果，操作中 loading/禁用，成功后刷新该 Agent 的 bindings 与 Agent 列表）：
    `active` → Suspend / Retire / Reset；`suspended` → Resume / Retire / Reset；
    `failed` → Retire / Reset；`retired` → Reset；`provisioning` / `deleting` 操作禁用并提示
    状态。409（in-flight / not active / not suspended / actor busy / 状态并发变化）、404、
    503、401 均映射为友好中文提示。
  - `shared` Agent 不显示 aggregate bindings 入口。
- `/admin`：admin 登录/登出 → 租户列表/创建（`POST /admin/v1/tenants`）、API key 列表/签发
  （`POST .../api-keys`，明文 key 仅展示一次且不持久化）/撤销（`DELETE .../api-keys/:keyId`），
  以及「注册 Agent」表单（tenantId 可从已加载租户选择/输入，字段 name、clusterId 默认
  `substrate`、atespace 默认 `vela-runtime`、actorName、credentialRef 默认 `vela`、
  isDefault、isolationPolicy 选择 `shared`/`dedicated`；`POST /admin/v1/tenants/:tenantId/agents`，
  成功展示 agent id 与 binding 信息并按需刷新 agents store），401/400/409/503 友好提示。

## 浏览器端到端测试（Playwright）

`e2e/` 下的 Playwright 用例可针对本地 `npm run dev` + 本地 control-plane，或已部署的
console/gateway 环境运行。默认只读：只有显式开启 `E2E_ALLOW_MUTATIONS=1` 才执行
Reset/Retire、签发/撤销 API key 等变更类操作；只有 `E2E_RUN_LLM=1` 才真正提交 LLM prompt。

```bash
cd console
npm install
npx playwright install chromium   # 首次需要下载浏览器
npm run test:e2e:list             # 只列出用例（不启动浏览器）
E2E_BASE_URL=http://127.0.0.1:5173 \
E2E_TENANT_KEY=... \
E2E_ADMIN_TOKEN=... \
npm run test:e2e
```

环境变量：

| 变量 | 说明 |
| --- | --- |
| `E2E_BASE_URL` | 目标地址，默认 `http://127.0.0.1:5173`（本地 Vite dev）；部署环境填 gateway/console 的 HTTPS 地址 |
| `E2E_TENANT_KEY` | tenant API key（登录/会话恢复/Playground 用例需要，缺失时 `test.skip`） |
| `E2E_ADMIN_TOKEN` | admin token（Admin/Agents bindings 用例需要，缺失时 `test.skip`） |
| `E2E_AGENT_ID` | 可选，指定 dedicated Agent；缺省选择页面中第一个 dedicated Agent |
| `E2E_AGGREGATE_ID` | 可选，变更类用例（`E2E_ALLOW_MUTATIONS=1`）要操作的 aggregateId |
| `E2E_ALLOW_MUTATIONS` | 设为 `1` 时才执行 Reset/Retire 与 API key 签发/撤销 |
| `E2E_RUN_LLM` | 设为 `1` 时才运行 Playground 真实提交并等待 SSE 终态 |

用例覆盖：tenant 登录/刷新 cookie 会话恢复/登出/错误 key 401 提示；admin 登录、租户与
API key 列表、注册 Agent 表单校验（允许变更时签发并撤销 API key）；Agents 页 dedicated
bindings 展开与字段展示（允许变更时对指定 aggregate 执行 Reset/Retire 并验证刷新）；
Playground 表单校验与真实的 SSE 终态等待。e2e 不包含在 `npm test` 中。

## 生产构建与 Kubernetes 部署

- `Dockerfile`：多阶段构建。`node:24-alpine` 执行 `npm ci --ignore-scripts && npm run build`
  （依赖无需 install-time lifecycle script，禁用脚本可避免安装期任意代码执行），运行阶段使用
  `nginx:1.27-alpine`，静态产物以 uid/gid 101 拷贝到 `/usr/share/nginx/html`。容器以非 root
  `USER 101:101` 运行、监听非特权端口 8080，`EXPOSE 8080`，HEALTHCHECK 请求
  `http://127.0.0.1:8080/healthz`；跳过镜像默认 `/docker-entrypoint.sh`（其脚本假设 root 与
  可写 rootfs），`ENTRYPOINT []` + `CMD ["nginx", "-g", "daemon off;"]`。
- `nginx.main.conf`：替换镜像默认 `/etc/nginx/nginx.conf`：无 `user` 指令，`pid /tmp/nginx.pid`，
  日志到 stdout/stderr，include `conf.d/*.conf`，支持非 root + 只读根文件系统。
- `nginx.conf`：监听 8080（IPv4/IPv6）；所有 nginx temp path 指向 `/tmp`（`client_body_temp_path`、
  `proxy_temp_path`、`fastcgi_temp_path`、`uwsgi_temp_path`、`scgi_temp_path`）；`/healthz` 返回
  200（k8s readiness/liveness）；SPA fallback 到 `/index.html`；带指纹的 `/assets/` 长缓存；
  `/api/` 反代到 `http://control-plane.vela-control-plane.svc.cluster.local:8080/`（去掉 `/api`
  前缀），保留 `Authorization`/`Cookie`/`X-CSRF-Token`/`X-Request-Id`，转发
  `X-Forwarded-Proto`（上游有则保留，否则用 `$scheme`）与 `X-Forwarded-For`；SSE 路径关闭
  `proxy_buffering`/`proxy_request_buffering`/`proxy_cache`/`gzip`，设置
  `proxy_http_version 1.1`、`Connection ""`、`proxy_read_timeout 3600s` 与
  `proxy_send_timeout 3600s`，`client_max_body_size 1m`；静态响应附带
  `X-Content-Type-Options nosniff`、`X-Frame-Options DENY`、`Referrer-Policy no-referrer`。
- `deploy/kubernetes/console.yaml`：namespace `vela-control-plane` 内的 Deployment `console`
  （label `app: console`，1 replica，占位镜像 `ghcr.io/ai-hermes/vela-console:main`，
  containerPort `http`/8080，`/healthz` probes，resources）；Pod/容器 `securityContext` 为
  `runAsNonRoot: true`、`runAsUser/runAsGroup/fsGroup: 101`、`allowPrivilegeEscalation: false`、
  `capabilities.drop: [ALL]`、`readOnlyRootFilesystem: true`，`/tmp` 挂 emptyDir，
  `automountServiceAccountToken: false`，并以 `command: ["nginx", "-g", "daemon off;"]`
  跳过 entrypoint。Service `console` 保持 port 80 → `targetPort: http`（8080）；NetworkPolicy
  `allow-console` ingress 8080（Pod 端口）仅允许同 namespace 的 `app: gateway`（TLS 网关）；
  egress 仅允许 DNS 与到 `app: vela-control-plane, component: api` pod 的 8080。
  namespace 由 control-plane 清单创建，本文件不重建。
- 部署契约：TLS 由 gateway 终止，gateway 仍转发到 `console` Service 的 80 端口（Service 再
  指向 Pod 8080）；`gateway.yaml` 的 `allow-gateway` 出站 NetworkPolicy 已同步放行 console Pod
  端口 8080（不是 80）。gateway 携带 `X-Forwarded-Proto: https`（nginx 会保留并转给
  control-plane），从而保证 `vela_tenant_session` / `vela_admin_session` cookie 在
  `CONTROL_SESSION_COOKIE_SECURE=auto` 下带 `Secure`。
- CI 镜像：`.github/workflows/ci.yml` 的 `images` matrix 包含 `console`
  （`dockerfile: console/Dockerfile`，context `console`），推送 `ghcr.io/<owner>/vela-console`：
  PR 只 build 不 push，`main` / 手动触发推送 `sha-*`、`main`、`latest` tag 并把 digest
  输出到 job summary。
- 服务器 lab 部署：将 ghcr 镜像 mirror 到本地 registry 后，用一键脚本部署（见仓库
  `docs/operations-runbook.md` §1.2 与 `control-plane/deploy/kubernetes/README.md`）：

```bash
control-plane/deploy/scripts/deploy-all.sh \
  --control-plane-image localhost:5001/vela/vela-control-plane:ghcr-<sha> \
  --console-image localhost:5001/vela/vela-console:ghcr-<sha>
# 或只更新 console（跳过 control-plane/migrate/gateway/monitoring）：
control-plane/deploy/scripts/deploy-all.sh --skip-control-plane \
  --skip-gateway --skip-monitoring \
  --console-image localhost:5001/vela/vela-console:ghcr-<sha>
# 仅预演：加 --dry-run
```

  若手工部署，构建/推送后替换 manifest 中的占位镜像 digest（脚本会渲染并覆盖该镜像）：

```bash
docker build -t localhost:5001/vela/vela-console:dev console/
docker push localhost:5001/vela/vela-console:dev
# 将 console/deploy/kubernetes/console.yaml 中的 image 替换为推送后的 digest 后 apply
kubectl apply -f console/deploy/kubernetes/console.yaml
```

## 脚本

```bash
npm run dev             # 开发服务器（含 /api 代理）
npm run build           # tsc --noEmit && vite build
npm run typecheck       # tsc --noEmit
npm test                # node:test 运行 SSE、aggregate bindings、tool calls、pending inputs、会话与 CSRF 单测
npm run test:e2e        # Playwright 端到端测试（需环境变量与浏览器）
npm run test:e2e:list   # 列出 Playwright 用例
```

## 目录

```
src/
  api/          types.ts（契约类型）、client.ts（fetch 封装）、sse.ts（SSE 解析器）
  stores/       auth（服务端会话状态）、agents、playground（Zustand）
  components/   Layout、StatusBadge、TokenRequired、ToolCallsPanel、ui/（button/input/textarea/card/badge/select/table/label）
  lib/          utils、aggregateBindings、toolCalls（工具历史纯函数）、pendingInputs（审批/输入逻辑）
  pages/        PlaygroundPage、RequestsPage、RequestDetailPage、AgentsPage、AdminPage
test/           sse.test.ts、aggregate-bindings.test.ts、tool-calls.test.ts、pending-inputs.test.ts、auth-session.test.ts
e2e/            Playwright 端到端用例与 helpers
deploy/kubernetes/console.yaml  Console Deployment/Service/NetworkPolicy
Dockerfile, nginx.conf, nginx.main.conf  生产镜像（非 root/8080）与 nginx 配置
```
