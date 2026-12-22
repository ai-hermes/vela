# Runtime adapter：LangGraph（Python）→ Runtime Protocol v1/v2

状态：**已实现并通过 v2 TCK（含挂起态休眠/唤醒用例组 5）**（2026-12-22）。

实现位于 `sdk/python/vela_langgraph_adapter/`，入口 `sdk/python/examples/langgraph_server.py`；
复用 `sdk/python/vela_runtime_sdk/` 的 HTTP/SSE envelope（`RuntimeServer`）与 `HarnessAdapter` seam，
没有第二套 HTTP 栈。单元测试位于 `sdk/python/tests/test_langgraph_adapter.py`（本地 mock
OpenAI-compatible Chat Completions server，无外网）。

依赖（钉死版本，见 `sdk/python/pyproject.toml` 的 `langgraph` extra 与
`sdk/python/requirements-langgraph.txt`）：

| 包 | 版本 |
| --- | --- |
| `langgraph` | `1.3.5` |
| `langgraph-checkpoint` | `4.4.1` |
| `langchain-core` | `1.9.6` |
| `langchain-openai` | `1.8.11` |

## 1. 配置 / 启动

| 环境变量 | 含义 |
| --- | --- |
| `VELA_API_TOKEN` | 必填，≥16 字符；bearer 鉴权 |
| `VELA_HOST` / `VELA_PORT`（或 `PORT`） | 监听地址/端口，默认 `127.0.0.1:8787`；`VELA_PORT=0` 为临时端口 |
| `VELA_HARNESS_ID` | health `harnessId`（默认 `langgraph`）；`/capabilities.harness` 固定为协议标签 `langgraph` |
| `VELA_WORKSPACE_ROOT` | 工具工作目录（`read`/`write`/`edit` 严格限制在其中） |
| `VELA_STATE_DIR` | 持久状态目录；设置后使用 `FileStateStore` 并声明 `durableResume:true`，未设置时使用内存 store（`durableResume:false`） |
| `VELA_LLM_BASE_URL` / `VELA_LLM_API_KEY` / `VELA_LLM_MODEL` | OpenAI-compatible Chat Completions 端点（`base_url` 如 `http://127.0.0.1:PORT/v1`） |
| `VELA_APPROVAL_TOOLS` | 逗号分隔的需审批本地工具（如 `bash,write`）；仅 `VELA_DURABLE_PENDING=1` 时可挂起审批，关闭时 fail-closed |
| `VELA_DURABLE_PENDING` | 默认关闭；`1|true|yes|on` 开启 pending/approval 能力与 `/input`；`0|false|no|off` 保持关闭；未识别值报错 |

启动后 stdout 打印一行 JSON：

```json
{"event":"listening","host":"127.0.0.1","port":8787,"address":{"host":"127.0.0.1","port":8787},"harness":"langgraph","harnessId":"langgraph"}
```

TCK 通过该行发现临时端口，并用 `SIGTERM` 优雅停止（`RuntimeServer.stop()` → `adapter.close()`）。

## 2. 图与工具映射

- **一次 submission = 一个 LangGraph thread**（`thread_id = str(submissionId)`）。`StateGraph` 两个节点：
  `agent`（绑定工具的 `ChatOpenAI`，OpenAI-compatible `/chat/completions`，非流式）与 `tools`
  （执行本地工具或经 `interrupt()` 挂起）。条件边：有 `tool_calls` → `tools`，否则终态。
- **状态**：`messages`（`add_messages`）、`answer`、`usage`（按 model 聚合 `inputTokens`/`outputTokens`/
  `requests`，终态 `GET` 的 §7.1 `usage[]`）。
- **本地工具**：`bash`、`read`、`write`、`edit`。
  - `read`/`write`/`edit` 解析路径（含符号链接）后必须位于 `VELA_WORKSPACE_ROOT` 内；
  - `bash` 使用白名单环境（不继承 `VELA_*`/API key 等宿主密钥）、默认 120s / 上限 600s 超时，
    超时杀进程组；
  - 不提供内核级沙箱；真正的隔离边界仍是 Actor/容器（与 `docs/runtime-adapter-openai-agents.md` 同结论）。
- **中立 park 工具**（仅在 `VELA_DURABLE_PENDING=1` 时注册/声明）：
  - `call_agent` 与 `wait_for_event` 名称/参数 schema 严格按 v2 §4.5/§4.6 固定；
  - `call_agent` 的 `artifacts` 宽容校验（额外字段丢弃规范化），非法 bounds 以工具错误返回
    （含 `invalid_artifacts` / `Validation failed`）且不登记 pending；
  - pending `arguments` 超过 §4.1 上限（`subagent_call` 64 KiB，其它 8 KiB）直接以
    `arguments_too_large` 工具错误交还模型，不登记/不暴露 pending。
- **审批**：`VELA_APPROVAL_TOOLS` 中的工具调用在 `tools` 节点登记 `tool_approval` pending 并调用
  `interrupt()`；全部 pending 决策齐后适配器以 `Command(resume={callId: decision})` 恢复同一节点，
  `interrupt()` 返回决策映射，再执行/拒绝。`approve` 带 `arguments` 时以覆盖参数执行，工具记录
  `ToolCallRecord.arguments` 记**实际执行参数**（模型历史仍保留原始参数，同 Q2 语义）；
  `reject`/`error`（含 `code:"expired"`）不执行工具，以 error 结果返回模型，run 继续。
- **并行 pending**：同一轮多个 pending 工具调用一次登记多条 pending；部分解决时保持
  `state:"interrupted"` + 剩余 `pendingInputs`，不恢复图；全部解决才恢复（与 TCK 组 4 一致）。
- **工具记录**：每次工具 settle 写一条 v1/v2 `ToolCallRecord`（`callId`/`name`/`kind:"model"`/
  `parentCallId:null`/`status`/`isError`/`error`/`arguments`/`output`/`startedAt`/`endedAt`/
  `durationMs`/`adapter{harness:"langgraph",ref}`），经 `bound_tool_record()` 限量后存入 SDK
  `StateStore` 的 `tools` namespace，`/tools` 使用 `paginate_tool_records` 稳定分页，跨重启保留。
- **progress**：全量快照（`state`/`text`/`thinking:""`/`tools`/`pendingInputs`/`seq`/`updatedAt`），
  状态变化时递增 `seq` 并通知 SSE；终态/重连按 envelope 约定关流或回放。

## 3. 挂起 / 持久化 / 重启

- **checkpointer**：`StateStoreCheckpointSaver`（继承 LangGraph `InMemorySaver`）在每次
  `put`/`put_writes` 后把 LangGraph 序列化 checkpoint（typed bytes 经 base64）写入 SDK
  `StateStore` 的 `langgraph_checkpoints` namespace，新进程 `open()` 时重新载入；因此
  `interrupt()` checkpoint、pending 决策恢复所需状态跨进程重启存活。
- **pending 登记**：适配器自己的 checkpoint（SDK `StateStore` `checkpoints` namespace）保存
  `pending[]`（`id:"pi_<callId>"`、`kind`、`callId`、`name`、`arguments`、`summary`、`createdAt`、
  `expiresAt:null`、`decision`）与 `/input` 收据 `receipts{idempotencyKey}`。
- **`GET /submissions/:id`**：非终态返回 `state` 与权威未解决 `pendingInputs[]`；终态不返回
  `state`/`pendingInputs`。`GET` 永不暴露 `artifacts`（决策 L）。
- **`/input`**：校验顺序为收据（同 key 同 digest 原样 202，同 key 不同 digest 409）→ 目标存在
  （404）→ kind 匹配（400）→ 已解决/已关闭（409）。支持 `approve`/`reject`/`result`/`error`；
  `message`/`custom` 未声明/未实现，返回 400/501（不伪造 `inputInjection`）。收据保留到 submission
  回收，终态后旧 key 重放仍 202，新 key 对已解决 target 409。
- **prepare-sleep / wake**：有执行中的 run → 409；全部 in-flight run 为纯 `interrupted` pending 时
  → 200 `sleeping`；`wake`/`readyz` 回到 `ready`。休眠后进程重启，`/wake` 后 `GET` 返回逐字段一致
  的 `pendingInputs`，`/input` 经 `Command(resume=...)` 恢复并完成；`pending` 清理后再次
  `prepare-sleep` 成功。
- **cancel**：协作式；进行中 submission 立即落终态 `status:"unanswered"` + `reason:"aborted"`
  （202 `cancel.state:"aborted"`），重复/并发/终态后 cancel 幂等（`settled` 200），并让
  `prepare-sleep` 成功；worker 在模型返回后检查取消标记并丢弃结果，不覆盖终态。关停（`close()`）
  对正在执行的 run 落 `reason:"shutdown"`，但不终结纯 pending/interrupted 状态。
- **重启恢复**：`open()` 扫描非终态 submission：有未解决 pending 的恢复为 `interrupted`（同 id/
  kind/arguments/createdAt）；全部已决策但尚未恢复的重新调度 resume；无 pending 的在途 run 无法
  从模型调用中间恢复，诚实降级为 `unanswered` + `reason:"shutdown"`。

## 4. 实测 capabilities

默认（未设置 `VELA_DURABLE_PENDING`，`VELA_STATE_DIR` 设置时）：

```json
{
  "protocolVersion": "2",
  "harness": "langgraph",
  "features": {
    "toolCallArguments": "live+history",
    "toolCallDetails": "live+history",
    "toolCallOutput": "live+history",
    "nestedToolCalls": false,
    "toolCallHistory": true,
    "toolCallPagination": true,
    "toolCallFullOutput": "none",
    "thinking": false,
    "images": false,
    "usage": true,
    "cancel": "cooperative",
    "suspend": true,
    "durableResume": true,
    "runUsage": "final",
    "configRevision": "echo"
  }
}
```

`VELA_DURABLE_PENDING=1|true|yes|on` 时追加：

```json
{
  "approvals": "live+decisions",
  "subagentCalls": true,
  "eventWaits": true
}
```

**不声明**（诚实缺席）：`inputInjection`、`artifacts`、`handoff`、`agentIdentity`；`nestedToolCalls:false`、
`thinking:false`、`images:false`、`toolCallFullOutput:"none"`、`configRevision:"echo"`（无 `"verify"`）、
`runUsage:"final"`（无 live usage）。未设置 `VELA_STATE_DIR`（内存 store）时 `durableResume:false`。

## 5. 验证

```sh
cd sdk/python
python3 -m compileall -q vela_runtime_sdk vela_langgraph_adapter
python3 -m unittest discover -s tests -v

# 安装可选依赖（本地可用 venv）后：
python3 -m pip install -r requirements-langgraph.txt

# 从仓库根运行 LangGraph TCK：
TCK_ADAPTERS=langgraph TCK_PYTHON=python3 \
  node --test --test-concurrency=1 tck/test/*.test.mjs
```

实测结果（2026-12-22，Python 3.14.5 + Node 24.10.0，pins 如上）：

- Python 单元测试：`Ran 73 tests ... OK`（含 8 个 LangGraph 测试；未安装可选依赖时这些测试
  `skipUnless` 跳过，其余 65 个 SDK 测试保持通过）。
- LangGraph 全量 TCK：`tests 42`，`pass 39`，`fail 0`，`skipped 3`：
  - 组 8 `config verify mismatch on new admission` 跳过（`configRevision:"echo"`，verify 分支不适用）；
  - 组 7 handoff/agentIdentity 跳过（诚实缺席，TCK 校验缺席后跳过）；
  - 组 6 message input 跳过（诚实不声明 `inputInjection`；其"未声明且明确拒绝"子用例通过）。
  - 组 1/2/3/4/5/8/9 及组 6 的拒绝子用例均实际执行并通过，含组 5 跨进程休眠/唤醒与 pending 恢复。

## 6. 冻结决定与限制

- **冻结决定**：冻结条件 (1) 两个内置 adapter 既有 TCK 通过；(2) 首个非 TS adapter（本 LangGraph
  adapter）通过同一 TCK 含组 5，均已满足。2026-12-22 将 `docs/runtime-protocol-v2.md` 状态改为
  **「v2 已冻结」**；此后只允许 additive 变更。
- **未实现/不声明**：`inputInjection`（不伪造 busy steer/followUp 队列语义；无 target 的
  `message` 在 envelope 层返回 501，带 target 的 `message` 进入 adapter 做 target/kind 校验后
  返回 400/404，与 TS runtime 行为对齐）、`artifacts`/`handoff`/`agentIdentity`、nested
  `agent.asTool`、live usage、`configRevision:"verify"`、`toolCallFullOutput` 下载端点、thinking 流。
- **Q2 改参语义**：审批改参执行并记录实际参数，但模型对话历史保留原始调用参数（与
  `docs/runtime-durable-pending.md` Q2 一致）。
- **持久化假设**：`VELA_STATE_DIR` 需位于持久卷；`FileStateStore` 的锁只在进程内，不支持多进程
  同时写同一状态目录（多进程需未来 PG 后端，`StateStore` 为迁移点）。
- **崩溃窗口**：checkpoint 写盘前崩溃可能重复执行工具（at-least-once，不承诺 exactly-once）；
  模型调用中崩溃的在途 run 不尝试重放，降级 `unanswered` + `reason:"shutdown"`。
- **安全边界**：`bash` 仍运行未受限 shell，环境白名单只移除直接密钥泄漏；真正隔离依赖
  Substrate Actor/容器。
