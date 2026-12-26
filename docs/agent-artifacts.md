# Agent 产出文件（D3 设计）

状态：**决策已拍板（Q25，2026-12-26）；D3a/D3b 已实现（三个内置 adapter），D3c 待实现**。

本文定义 Agent 在运行中显式发布文件，以及控制面在请求收尾时把文件导入 5.3 artifact 存储
（`docs/artifacts.md`）、通过租户 API 提供下载的完整链路。本文同时解除 v2 §7.2「已拍板 L」对
`GET /submissions/:id` 暴露 `artifacts` 的暂缓：来源语义定为**仅本 submission 用 `publish_artifact`
发布的文件**（Q25-1）。

## 1. 目标与非目标

目标：

- Agent 生成的报告、图表、代码包等文件可由租户下载，Actor 休眠、回收或重置后仍可下载。
- 只有 Agent **显式发布**的文件才算产出；不扫描 workspace，不从模型文本中解析引用。
- 子请求的产出以控制面 ref 注回父 Agent，父 Agent 可再传给其他子调用。
- 字段形状与 v2 §7.2 `ArtifactRef` 一致；与 A2A `Artifact`（parts + `name` + `mediaType`）可直接映射。

非目标：

- runtime 调用控制面上传（违反架构约束：runtime 不调用控制面）。
- 流式 / 分块产出（A2A `append`/`lastChunk`）、版本化同名产出。
- 让父 Agent 读取子请求产出的**内容**：runtime 没有输入 artifact 内容通道（Q19-③ 限制保留），父 Agent
  只拿到 ref 与元数据。
- 在线预览 / 编辑（Studio 集成 open-artifacts 另列待办，依赖本设计）。

## 2. 总体流程

```mermaid
sequenceDiagram
  participant M as 模型
  participant R as runtime
  participant C as 控制面
  participant S as artifact 存储
  M->>R: publish_artifact(path)
  R->>R: guardPath 校验、复制到私有目录、算 sha256
  R-->>M: {artifactId, name, size, digest}
  Note over R: submission 终态
  C->>R: GET /submissions/:id（artifacts[]）
  C->>R: GET /submissions/:id/artifacts/:artifactId/content
  C->>S: Stage（校验大小与 digest）
  C->>C: 写 artifacts 行（source=agent, request_id, expires_at）
  C->>C: SettleRequest（producedArtifacts、回调）
```

导入是请求收尾（`docs/request-harvest.md` §2）的第二个步骤，在工具调用快照之后、结算之前。

## 3. runtime：`publish_artifact` 工具

三个内置 adapter（`pi-durable`、`openai-agents`、Python LangGraph）都提供同名工具：

```jsonc
// 参数
{ "path": "reports/q4.pdf",          // 必填，相对 workspace 根
  "name": "q4.pdf",                  // 可选，默认取 basename；≤255 字节，不含 / 与控制字符
  "mediaType": "application/pdf" }  // 可选，默认按扩展名推断，失败为 application/octet-stream
// 返回
{ "artifactId": "art_01J…", "name": "q4.pdf", "mediaType": "application/pdf",
  "size": 182044, "digest": "sha256:…" }
```

规则：

- 路径经 `workspace-boundary.ts` 既有的 `guardPath` 校验（只调用，不修改该基线文件；Python adapter 使用
  等价的现有边界检查）。只接受普通文件；符号链接解析后仍须在 workspace 内。
- 发布时把文件**复制**到 runtime 私有目录（不在 workspace 内，模型工具不可写，与 workspace 位于同一持久卷，
  随 Actor 休眠保留），同时计算 `size` 与 `sha256`。之后 workspace 中的原文件被修改或删除不影响已发布的内容。
  默认目录是 workspace 根的同级 `.vela-artifacts`；只有当 workspace 根是持久卷的子目录时，它才在同一卷上。
  若持久卷直接挂载在 workspace 根，必须显式设置 `VELA_ARTIFACT_DIR` 到该卷上、workspace 根之外的目录。
- 限制：单文件 ≤ `VELA_ARTIFACT_MAX_BYTES`（默认 64 MiB，与控制面 `CONTROL_ARTIFACT_MAX_BYTES` 默认值一致）；
  每个 submission ≤ 64 个（v2 §7.2 列表上限）、合计 ≤ `VELA_ARTIFACT_MAX_TOTAL_BYTES`（默认 256 MiB）。
  超限时工具返回错误，不中断运行。
- 同一 submission 内重复发布同一 `name` 产生两个独立产出，不覆盖。
- 发布记录（`artifactId`、元数据、私有文件位置）随 adapter 的持久状态保存（pi：session 持久文档
  `vela.artifacts`，按 submission id 键控；openai-agents：`store.ts`；LangGraph：checkpoint 外的 adapter
  存储），crash 恢复与 replay 不产生重复记录。
- `artifactId` 由 runtime 生成，submission 内唯一，`[A-Za-z0-9_-]{1,64}`。
- D3b 的 OpenAI Agents 与 Python LangGraph 使用相同的 submission + tool call 身份去重。OpenAI 把记录
  保存在 `SessionStore` 的 artifact metadata 中，LangGraph 保存在 `StateStore` 的 `artifacts` namespace，
  两者均不写入框架 run checkpoint。进程重启后的内容读取与 replay 不重复由各自 TCK 组 8 覆盖。

## 4. runtime 协议（v2，additive）

### 4.1 `GET /submissions/:id` 的 `artifacts`

声明 `features.artifacts: true` 的 runtime 在 `GET` 返回本 submission 已发布的产出，按发布顺序：

```jsonc
"artifacts": [
  { "uri": "vela-runtime-artifact:art_01J…", "name": "q4.pdf",
    "mediaType": "application/pdf", "size": 182044, "digest": "sha256:…" }
]
```

- 形状与上限沿用 §7.2；`uri` 使用 runtime 本地 scheme `vela-runtime-artifact:<artifactId>`，只在该 runtime
  内有意义，`size` 与 `digest` 必填。
- **只含本 submission 发布的产出**（Q25-1）：经 `/input kind:"result"` 注回的子结果 ref 不汇总进来。
- 运行中即可出现（发布后立即可见），终态后保持不变。

### 4.2 新端点：`GET /submissions/:id/artifacts/:artifactId/content`

- 认证与其他 runtime 端点相同；仅在 `features.artifacts: true` 时存在。
- `200`：响应体为文件原始字节，`Content-Type` = 发布时的 `mediaType`，`Content-Length` = `size`，
  `X-Content-Type-Options: nosniff`，并带 `Digest`/`Repr-Digest`（sha256）。
- `404`：submission 或 `artifactId` 未知。文件只能按 `artifactId` 读取，不接受路径。
- 私有文件的生命周期与 submission 记录绑定（Q25 规范耦合）：submission 记录被 runtime 清理时，必须一并
  删除该 submission 的私有文件（与 `/tools` 历史的保留期一致）。当前 runtime 没有 submission 记录清理
  路径，因此 D3a/D3b 不删除这些文件，也不实现 runtime TTL；实现 submission 清理时必须同时删除其 blob
  （adapter 通过幂等的 submission 级清理接口完成）。
  控制面 D3c 的 artifact TTL 只作用于导入控制面存储后的副本，不删除 runtime 私有文件（§5.3）。

### 4.3 修订「已拍板 L」

v2 §7.2 的「`GET` 暴露暂缓」改为指向本节：`GET` 只暴露本 submission 发布的产出，`features.artifacts`
声明 `true` 的前提是同时实现 §4.2。「模型自由文本不得被当作 Artifact 引用」保留。

## 5. 控制面导入

### 5.1 收尾步骤

对终态 `GET` 返回的每个 runtime 产出（最多 64 个），按顺序：

1. 跳过已导入的（唯一键 `(request_id, runtime_artifact_id)`，收尾重试幂等）；
2. 流式读取 §4.2，写入 `blobstore.Stage`；超过声明 `size`、超过 `CONTROL_ARTIFACT_MAX_BYTES`、实际 sha256
   与 `digest` 不符则丢弃，记为失败项；读取走独立的流式客户端，不受 `CONTROL_ACTOR_RESPONSE_MAX_BYTES`
   （8 MiB，JSON 响应上限）约束；
3. 写 `artifacts` 行：`state='uploaded'`、`source='agent'`、`request_id`、`runtime_artifact_id`、
   `expires_at = now() + CONTROL_AGENT_ARTIFACT_TTL`、`created_by = 'request:<request_id>'`。`name`/`media_type`
   按 5.3 对上传 metadata 的同一套规则校验，不合规的取值置空（下载时回退为安全文件名与
   `application/octet-stream`），不因此丢弃文件。

导入受收尾总时限（`CONTROL_HARVEST_TIMEOUT`）约束；不足以导入全部文件时，已导入的保留，其余记为失败项。
收尾结果 `harvest.artifacts` ∈ `none`（无产出）| `complete` | `partial` | `unavailable`（runtime 不支持
或不可达）。

### 5.2 迁移（026，编号随合入顺序顺延）

```sql
ALTER TABLE vela.artifacts
    ADD COLUMN source text NOT NULL DEFAULT 'upload' CHECK (source IN ('upload', 'agent')),
    ADD COLUMN request_id uuid NULL REFERENCES vela.agent_requests (id) ON DELETE SET NULL,
    ADD COLUMN runtime_artifact_id text NULL,
    ADD COLUMN expires_at timestamptz NULL,
    ADD CONSTRAINT artifacts_agent_shape CHECK (
      (source = 'upload' AND request_id IS NULL AND runtime_artifact_id IS NULL)
      OR (source = 'agent' AND runtime_artifact_id IS NOT NULL AND expires_at IS NOT NULL));
CREATE UNIQUE INDEX artifacts_request_runtime_id
    ON vela.artifacts (request_id, runtime_artifact_id) WHERE source = 'agent';
CREATE INDEX artifacts_agent_expiry
    ON vela.artifacts (expires_at) WHERE source = 'agent' AND state = 'uploaded';
```

请求行被删除时 `request_id` 置空，产出按自身 TTL 继续存在。

### 5.3 留存（Q25-2）

`CONTROL_AGENT_ARTIFACT_TTL` 默认 `720h`（30 天），`0` 表示不过期。既有维护循环增加一步：
`source='agent' AND state='uploaded' AND expires_at <= now()` → `deleting` → 复用现有删除重试 → `deleted`。
租户上传的 artifact（`source='upload'`）的生命周期不变。租户也可提前 `DELETE /v1/artifacts/:id`。
该 TTL 只作用于控制面导入后的 artifact 副本，不删除 runtime 私有文件；runtime 私有文件随 submission
记录清理（§4.2），当前 runtime 尚无该清理路径。

## 6. 租户 API（additive）

- Request 对象新增 `producedArtifacts`：已导入产出的列表，每项为 5.3 的 `{artifact, ref}` 形状（`ref.uri` 为
  `vela-artifact://…`）。现有 `artifacts` 字段语义不变（父请求经 `call_agent` 传给本请求的输入 ref），
  二者不可混用。
- 下载、metadata、删除沿用 `/v1/artifacts/:id`、`/download-url`、`DELETE`；列表
  `GET /v1/artifacts` 增加可选过滤 `source=agent|upload` 与 `requestId=<uuid>`。
- 过期后 `GET /v1/artifacts/:id` 与下载返回 `410 {"error":"artifact has expired"}`（与 5.3 一致）。
- SSE 终态事件携带 `producedArtifacts`；回调 `request.completed` 载荷同样携带（以结算时快照为准）。

## 7. 子调用

子请求结算时，若有导入成功的产出，注回父 wait 的 `result.artifacts` = 这些产出的控制面 `ref`（最多 64 条，
按发布顺序），替代 Q19 目前「结果 artifacts 总是省略」的状态。父 Agent 可把这些 ref 原样放入下一次
`call_agent` 的 `arguments.artifacts`。导入失败的产出不注回。

## 8. TCK

group 8（保留字段）增加用例，以 `features.artifacts` 门控：

- 未声明时 `GET` 不含 `artifacts`、§4.2 端点 `404`（保持现有断言）；
- 声明时：`publish_artifact` 后 `GET` 出现对应条目；§4.2 返回内容的 `size`/sha256 与条目一致；越界路径、
  符号链接逃逸、目录、超限被拒绝；源文件发布后被修改，读取内容不变；crash/replay 后不重复。

## 9. 规范修订（随实现 PR 一并提交）

- `docs/runtime-protocol-v2.md` §7.2：§4.1–4.3 的内容，`publish_artifact` 工具约定写入 adapter 约定一节。
- `docs/api-contract.md`：`producedArtifacts`、列表过滤、回调载荷。
- `docs/artifacts.md`：范围说明增加 Agent 产出来源、`source`/`expires_at`、过期清理。
- `docs/control-plane-waits.md`：子调用结果 artifacts 的说明（约第 373–379 行）改为 §7。

## 10. 实现拆分（每个 PR ≤ 500 行）

| 子项 | 内容 |
| --- | --- |
| D3a | v2 §7.2 修订 + runtime 共用部分（私有存储、`GET` 暴露、§4.2 端点）+ `pi-durable` 工具 + TCK |
| D3b | `openai-agents` 与 Python LangGraph 的 `publish_artifact` |
| D3c | 迁移 026、收尾导入步骤、TTL 清理、`producedArtifacts`、列表过滤（依赖 D2a 收尾框架） |
| D3d | 子调用结果注回、回调 / SSE 载荷、Console 请求详情展示与下载 |

## 11. 决策（Q25，2026-12-26 人工拍板）

| # | 问题 | 结论 |
| --- | --- | --- |
| Q25-0 | 方案 | 要做：adapter 提供 `publish_artifact`，runtime 只报告引用并提供读取端点，控制面收尾时拉取导入 5.3 存储；字段与 A2A 对齐（2026-12-26） |
| Q25-1 | runtime `GET` 的 `artifacts` 来源 | 只含本 submission 用 `publish_artifact` 发布的文件，不汇总子结果 |
| Q25-2 | 留存 | Agent 产出默认保留 30 天，可配置 |
