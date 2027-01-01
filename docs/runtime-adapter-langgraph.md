# Runtime adapter：LangGraph（Python）→ Runtime Protocol v1/v2

状态：**已实现并通过 v2 TCK（含挂起态休眠/唤醒用例组 5 与 D3b artifact 发布用例）**（2026-12-26）。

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
| `VELA_ARTIFACT_DIR` | 私有 artifact 根目录，默认 workspace 同级 `.vela-artifacts`，不得与 workspace 重叠 |
| `VELA_ARTIFACT_MAX_BYTES` / `VELA_ARTIFACT_MAX_TOTAL_BYTES` | 单文件与单 submission 总字节上限，默认 64 MiB / 256 MiB |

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
- **本地工具**：`bash`、`read`、`write`、`edit`、`publish_artifact`。
  - `read`/`write`/`edit` 解析路径（含符号链接）后必须位于 `VELA_WORKSPACE_ROOT` 内；`write`/`edit`
    通过 `dirfd` 逐级 `O_NOFOLLOW` 打开父目录与目标文件（`edit` 在同一只读/写 fd 上原地改写），
    拒绝符号链接逃逸与检查后的替换竞态；本地工具参数按 schema 严格校验未知字段（`edit` 只接受
    `path`/`oldText`/`newText`，不接受 `old_string`/`new_string` 等未声明别名）；
  - `bash` 使用与 TS `runtime/src/safe-env.ts` 一致的白名单环境（`PATH`/`HOME`/locale/`TMPDIR`/
    `TMP`/`TEMP`/`TERM`/`COLORTERM`/`PAGER`/`EDITOR`/`VISUAL`/颜色变量等，不继承 `VELA_*`/API key）；
    超时默认 120s、上限 600s，正小数向上取整（`ceil`）并钳制到 `[1, 600]` 秒，缺失/非正/非有限值
    回落默认 120s；超时、cancel、shutdown/close 都会杀整个进程组，运行中的 `bash` 不再阻塞取消；
  - **输出有界**：所有本地工具与决策结果输出上限 24 KiB UTF-8（匹配 v1 `MAX_TOOL_OUTPUT_BYTES`），
    截断时输出以 `[truncated: N bytes total]` 标记开头，`ToolCallRecord.truncated=true`、
    `originalBytes=N`；`read` 最多读取上限+1 字节、`bash` 增量读取并对 stdout/stderr 各自保留有界
    **尾部**，合并时保证两个流都保留尾部预算（stdout 不会挤掉 stderr），不会把无界输出留在内存、
    checkpoint 或模型上下文；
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
  cancel/shutdown 中断正在执行的工具（含运行中 `bash`）时也会落终态记录（`status:"aborted"`、
  `isError:true`、error 标明 cancelled/shutdown），不会遗留 `status:"running"` 记录。
- **progress**：全量快照（`state`/`text`/`thinking:""`/`tools`/`pendingInputs`/`seq`/`updatedAt`），
  状态变化时递增 `seq` 并通知 SSE；终态/重连按 envelope 约定关流或回放。

### 2.1 Artifact 发布（D3b，v2 §7.2）

`publish_artifact` 始终注册，独立于 `VELA_DURABLE_PENDING`。路径复用 `_resolve_workspace_path` 与现有
`dirfd + O_NOFOLLOW` 边界检查，只接受 workspace 内的相对路径和普通文件。发布通过流式复制写入
`VELA_ARTIFACT_DIR` 下的 `<submissionId>/<artifactId>`，同时计算实际字节数与 SHA-256。复制完成后，
workspace 源文件的修改或删除不影响已发布内容。

Metadata 保存在 `StateStore` 的 `artifacts` namespace，不写入 LangGraph checkpoint。`submissionId + callId`
生成稳定 invocation key 与 artifact ID，重放不会增加 metadata 或 tool history 记录。复制使用临时文件和原子 rename，
崩溃遗留的临时文件会在后续提交或 replay 时清理。重复 `name` 使用不同 tool call 时仍生成独立 artifact。
`name` 省略时仍默认使用源文件 basename；显式空字符串或 `null` 返回 `invalid_name`，不会静默回退到默认值。

`GET /submissions/:id` 只返回当前 submission 的发布记录，子调用结果引用不聚合。SDK envelope 在
`features.artifacts:true` 时提供 §7.2.3 content 路由，并返回实测 size/digest 与 `nosniff`。
`cleanup_artifacts(submission_id)` 幂等删除已发布记录的私有文件并保留 metadata；空目录会删除，
意外/未发布文件保留。E1 自动保留期按终态 `updatedAt` 起算，默认 7 天，
`VELA_ARTIFACT_RETENTION_DAYS=0` 禁用；启动与每小时清理不调用控制面，并保留 checkpoint、
submission、工具历史和 workspace 文件。已清理内容的 content 路由返回 `404`，`GET` 仍返回原
`artifacts[]`。`MemoryStateStore` 下 metadata 仅存在于当前进程，
跨进程恢复与 replay 验证使用 `VELA_STATE_DIR` + `FileStateStore`。

### 2.2 静态工具策略（#185）

内部 `VELA_LANGGRAPH_CONFIG_REVISION=verify` 准入通过 `resolve_tool_policy` 解析已验证
`config.json` 的 `toolConfig`/`approvalConfig`，把 `allowed` 映射与 `approvals` 列表随
submission 持久化。恢复、重启及 `/input` 产生的独立 submission 使用自己的快照或继承规则；
之后删除配置目录、切换 revision 或修改 `VELA_APPROVAL_TOOLS` 不改变已准入 run。`echo`、缺省
配置或没有配置块时保持既有工具与 `VELA_APPROVAL_TOOLS` 行为；未知字段忽略，非法或历史遗留的
已知规则按 fail-closed 将 `allowed` 置空。空 `allow` 与缺省 `allow` 区分，`deny` 优先，匹配同时
接受 canonical `mcp:<server>/<tool>`、本地/注册名与 provider 别名；审批集为
`approvalConfig.tools` 与准入时 `VELA_APPROVAL_TOOLS` 的并集。

- **清单**：`build_agent_graph` 在 `llm.bind_tools(...)` 前按固定策略过滤
  `build_tool_definitions` 的工具，本地工具与 MCP 使用同一 `allowed` 映射。
- **执行**：`tools_node` 在构造 `interrupt()` 和执行前拒绝被排除工具，含强行调用；返回原
  `tool_call_id` 的 `ToolMessage`，内容为 JSON `tool_denied`，工具历史记录空参数对象、
  `diagnostics` 与 revision 引用，不执行实现。需要审批的工具仍登记 `tool_approval` pending；
  `VELA_DURABLE_PENDING` 关闭或审批能力不可用时以 `approval_required` fail-closed 拒绝。
- **能力与验证**：不声明 `features.toolPolicy`（待 P8 实测后声明），`configRevision` 默认仍为
  `echo`。`sdk/python/tests/test_tool_policy.py` 覆盖 MCP 别名/冲突拒绝、清单过滤与强行调用
  `tool_denied`、审批并集跨重启及删除配置目录、空/非法/缺省策略与缺审批能力、协议工具先审批
  再恢复。

## 3. 挂起 / 持久化 / 重启

- **配置引用**。内部测试可设置 `VELA_LANGGRAPH_CONFIG_REVISION=verify`。新准入在查重后校验
  `VELA_CONFIG_DIR`（默认 `/run/vela/config`）中的精确配置字节，再校验价格快照。以上步骤与
  requestId 索引预留和 submission 写入都在同一 store 锁内。配置引用和已校验字节写入同一
  submission 记录。执行和恢复均从该快照读取，将非空 `instructions` 和
  `prompt` 依次作为系统消息。默认模式 `echo` 仅记录和回显引用，`/capabilities` 声明
  `configRevision:"echo"`。§7.3.3 的 follow-up 子 submission 继承由 Python SDK 参考适配器覆盖。
- **checkpointer**：`StateStoreCheckpointSaver`（继承 LangGraph `InMemorySaver`）在每次
  `put`/`put_writes` 后把 LangGraph 序列化 checkpoint（typed bytes 经 base64）按 **thread 独立 key**
  写入 SDK `StateStore` 的 `langgraph_checkpoints` namespace（每次只重写受影响 thread，O(thread state)，
  不再全量重写所有 thread），并把每个 thread 修剪为最新 `MAX_CHECKPOINTS_PER_THREAD=32` 个 checkpoint
  及它们引用的 writes/blobs；新进程 `open()` 时重新载入最新状态；因此 `interrupt()` checkpoint、
  pending 决策恢复所需状态跨进程重启存活且存储有界。`delete_thread` 会同步删除持久 key 以及
  内存中的 storage/writes/blobs/transcripts/residual index 条目，不会在重启后复活已删除 thread。
- **pending 登记**：适配器自己的 checkpoint（SDK `StateStore` `checkpoints` namespace）保存
  `pending[]`（`id:"pi_<callId>"`、`kind`、`callId`、`name`、`arguments`、`summary`、`createdAt`、
  `expiresAt:null`、`decision`）与 `/input` 收据 `receipts{idempotencyKey}`。
- **`GET /submissions/:id`**：非终态返回 `state` 与权威未解决 `pendingInputs[]`；终态不返回
  `state`/`pendingInputs`。D3b 后 `GET` 始终返回 `artifacts[]`，且只含本 submission 显式发布的文件。
- **`/input`**：校验顺序为收据（同 key 同 digest 原样 202，同 key 不同 digest 409）→ `message`
  终态拒绝（409）→ 目标存在（404）→ kind 匹配（400）→ 已解决/已关闭（409）。支持
  `approve`/`reject`/`result`/`error`；`message`/`custom` 未声明/未实现。本 adapter 不声明
  `inputInjection`：按冻结 envelope 的 TS 对齐语义，**无 `target`** 的 `kind:"message"` 在 envelope
  层直接 `501 not supported`；**带 `target`** 的 message 仍进入 adapter 做 target/kind 校验
  （未知 target 404、非 clarification target 400、终态 submission 409），找到 clarification 也因未
  实现 message 解决返回 400（不伪造 `inputInjection`）；直接调用 `adapter.input` 对带/不带 target
  的 message 同样按校验顺序拒绝（404/400/409）。收据保留到 submission 回收，终态后旧 key 重放仍
  202，新 key 对已解决 target 409。
- **prepare-sleep / wake**：有执行中的 run → 409；全部 in-flight run 为纯 `interrupted` pending 时
  → 200 `sleeping`；`wake`/`readyz` 回到 `ready`。等待 interrupt checkpoint 落盘时按轮询释放 adapter
  锁（不在持锁状态下等待最长 2s），因此 cancel/status/input 不会被阻塞。休眠后进程重启，`/wake` 后
  `GET` 返回逐字段一致的 `pendingInputs`，`/input` 经 `Command(resume=...)` 恢复并完成；`pending`
  清理后再次 `prepare-sleep` 成功。
- **cancel**：协作式；进行中 submission 立即落终态 `status:"unanswered"` + `reason:"aborted"`
  （202 `cancel.state:"aborted"`），重复/并发/终态后 cancel 幂等（`settled` 200），并让
  `prepare-sleep` 成功；worker 在模型返回/子进程被杀后检查取消标记并丢弃结果，不覆盖终态。运行中的
  `bash` 通过 `cancel_event` 轮询及时杀进程组，cancel 无需等待 600s 超时。关停（`close()`）对正在执行
  的 run 落 `reason:"shutdown"`，同样中断运行中的 `bash` 并为运行中工具落终态记录，但不终结
  纯 pending/interrupted 状态。`close()` 对全部 worker 使用有界总等待（3 秒）而非逐个长等，超时
  不阻塞进程退出；worker 的未预期异常记录 `类型 + 有界脱敏摘要`（不记录 token/payload）。
- **早到决策竞态**：`tools` 节点登记 pending 后、`interrupt()` 抛 `GraphInterrupt` 前若决策已全部
  到达，`except GraphInterrupt` 会检查未解决 pending；为空时立即 `ready_to_resume` 并调度 resume，
  不会卡在等待态。
- **重启恢复**：`open()` 扫描非终态 submission：有未解决 pending 的恢复为 `interrupted`（同 id/
  kind/arguments/createdAt）；全部已决策但尚未恢复的重新调度 resume；无 pending 的在途 run 无法
  从模型调用中间恢复，诚实降级为 `unanswered` + `reason:"shutdown"`。

## 4. 实测 capabilities

默认（未设置 `VELA_DURABLE_PENDING`；**设置 `VELA_STATE_DIR` 使用文件 store 时**如下；未设置
`VELA_STATE_DIR` 时使用内存 store，`durableResume:false`）：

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
    "configRevision": "echo",
    "artifacts": true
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

**不声明**（诚实缺席）：`inputInjection`、`handoff`、`agentIdentity`；`nestedToolCalls:false`、
`thinking:false`、`images:false`、`toolCallFullOutput:"none"`、`configRevision:"echo"`（无 `"verify"`）、
`runUsage:"final"`（无 live usage）。`durableResume` 仅在设置 `VELA_STATE_DIR`（非内存 store）时为
`true`；未设置 `VELA_STATE_DIR` 时为 `false`。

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

实测结果（2026-12-22 评审修复后，Python 3.14.5 + Node 24.10.0，pins 如上）：

- Python 单元测试（安装可选依赖的 venv）：`Ran 92 tests ... OK`；未安装可选依赖时同一套
  `Ran 92 tests ... OK (skipped=22)`（22 个 LangGraph 用例 `skipUnless` 跳过，其余 70 个 SDK 用例通过）。
- LangGraph 全量 TCK：`tests 45`，`pass 42`，`fail 0`，`skipped 3`。**该 42 pass 配置由 TCK 为
  LangGraph 子进程注入以下环境**（`tck/lib/runtime-process.mjs`）：临时 `VELA_STATE_DIR` /
  `VELA_WORKSPACE_ROOT`、mock `VELA_LLM_BASE_URL`/`VELA_LLM_MODEL=mock-model`/`VELA_LLM_API_KEY`、
  唯一 `VELA_HARNESS_ID`/`VELA_API_TOKEN`、`VELA_HOST=127.0.0.1`、`VELA_PORT=0`；其中组
  3/4/5/6/8 额外设置 `VELA_DURABLE_PENDING=1`，组 3/5 另加 `VELA_APPROVAL_TOOLS=bash`（组 1/2/9
  默认关闭）。**挂起态休眠/唤醒（组 5）因此是在 `VELA_DURABLE_PENDING=1` + `VELA_APPROVAL_TOOLS=bash`
  + 文件 `VELA_STATE_DIR` 下实际执行的**；默认关闭时仅运行其 running→`prepare-sleep` 409 子用例。
  - 组 8 `config verify mismatch on new admission` 跳过（`configRevision:"echo"`，verify 分支不适用）；
  - 组 7 handoff/agentIdentity 跳过（诚实缺席，TCK 校验缺席后跳过）；
  - 组 6 message input 跳过（诚实不声明 `inputInjection`；其"未声明且明确拒绝"子用例通过）。
  - 组 1/2/3/4/5/8/9 及组 6 的拒绝子用例均实际执行并通过，含组 5 跨进程休眠/唤醒与 pending 恢复。
  - 组 6 的 `clarification` pending 在所有三个 adapter 中都不由内置工具产生，TCK 只做黑盒
    target/kind 校验（未知 target 404、非 clarification target 400），clarification 解决路径仅在
    SDK 单元测试覆盖，详见 `tck/README.md`。

## 6. 冻结决定与限制

- **冻结决定**：冻结条件 (1) 两个内置 adapter 既有 TCK 通过；(2) 首个非 TS adapter（本 LangGraph
  adapter）通过同一 TCK 含组 5，均已满足。2026-12-22 将 `docs/runtime-protocol-v2.md` 状态改为
  **「v2 已冻结」**；此后只允许 additive 变更。
- **未实现/不声明**：`inputInjection`（不伪造 busy steer/followUp 队列语义；未声明时 envelope 仅对
  **无 target** 的 `kind:"message"` 返回 501，**带 target** 的 message 进入 adapter 做 target/kind
  校验后返回 404/400/409，与冻结的 TS envelope 行为对齐；adapter 直接调用也按同样顺序拒绝
  message）、`handoff`/`agentIdentity`、nested
  `agent.asTool`、live usage、`configRevision:"verify"`、`toolCallFullOutput` 下载端点、thinking 流。
- **clarification 限制**：三个 adapter（pi-durable / openai-agents / langgraph）均不提供会生成
  `clarification` pending 的协议工具；组 6 只做 validation-only 覆盖（见 `tck/README.md`）。
- **Q2 改参语义**：审批改参执行并记录实际参数，但模型对话历史保留原始调用参数（与
  `docs/runtime-durable-pending.md` Q2 一致）。
- **持久化假设**：`VELA_STATE_DIR` 需位于持久卷；`FileStateStore` 的锁只在进程内，不支持多进程
  同时写同一状态目录（多进程需未来 PG 后端，`StateStore` 为迁移点）。
- **崩溃窗口**：checkpoint 写盘前崩溃可能重复执行工具（at-least-once，不承诺 exactly-once）；
  模型调用中崩溃的在途 run 不尝试重放，降级 `unanswered` + `reason:"shutdown"`。
- **安全边界**：`bash` 仍运行未受限 shell，环境白名单只移除直接密钥泄漏；真正隔离依赖
  Substrate Actor/容器。
