# AgentConfigRevision（批次 4.7 实现）

状态：**已实现**（2026-12-22，按 #87 / Q18 / v2 决策 O 对齐）。对应迁移
`018_agent_config_revisions.sql`、`docs/runtime-protocol-v2.md` §4.5 / §7.3 / §11（决策 H、J、O）、
`docs/control-plane-waits.md` §5.5 / §10 Q18、`docs/api-contract.md` §4。

本文定义 Agent 配置版本（`AgentConfigRevision`）、子调用别名表（H2）、只读 OCI Skill
拉取/校验原语，以及它们与现有租户契约、等待状态机的边界。**不修改** runtime wire 协议，也不改变
`/v1/requests` 的任何既有字段/状态语义；runtime `configRevision` 保持 `"echo"`。

后续 Actor 侧配置物化与 `configRevision:"verify"` 的设计草案见
[`actor-delivery.md`](actor-delivery.md)。该草案要求 #184 先以独立 additive P0a spec PR
定义 `tenantId`/`agentId` 与 `submissionIdentity`；#176 再以 P0b spec PR 定义 custom-runtime
契约、manifest 与 `VELA_CONFIG_DIR`，并以独立前置 PR 在请求上固定 revision、由控制面发送
`config`。本文 §4.1 继续记录当前已实现范围，该链接不修改 v1/v2 冻结协议。

工具策略的 runtime 执行与 `tool.call` Policy Hook 设计见 [`tool-policy.md`](tool-policy.md)。

## 1. 数据模型（迁移 018）

### 1.1 `vela.agent_config_revisions`

| 列 | 类型/约束 | 说明 |
| --- | --- | --- |
| `id` | `uuid PK` | 内部行标识 |
| `tenant_id`, `agent_id` | 复合 FK → `vela.agents(tenant_id, id)` | 租户/Agent 隔离 |
| `revision_id` | text，`[A-Za-z0-9][A-Za-z0-9._-]{0,127}`，且 `<> 'active'` | API/运营方提供或生成；保留 `active` 避免与活跃查询路由冲突；`(tenant_id, agent_id, revision_id)` 唯一 |
| `digest` | `sha256:<64hex>` | 规范化 `config` 的 SHA-256 |
| `status` | `draft` \| `pending_approval` \| `active` \| `rejected` \| `archived` | 生命周期状态 |
| `config` | jsonb object，`octet_length(config::text) <= 256 KiB` | canonical 字节的 jsonb 镜像，仅用于校验/查询；触发器保证与 `canonical_config` 一致 |
| `canonical_config` | bytea，1..256 KiB | **权威存储**：RFC 8785 (JCS) 规范化后的精确 UTF-8 字节；API 返回这份字节 |
| `created_by` | text (1–200) | admin 主体：`admin-token:<sha256 前缀>`（Bearer）或 `admin-session:<session uuid>`（Cookie 会话） |
| `created_at`, `updated_at` | timestamptz | |
| `activated_at` | timestamptz NULL | `active` 时必填（CHECK） |
| `rejected_reason`, `rejected_at` | text ≤1024 / timestamptz NULL | 拒绝原因与时间 |
| `archived_at` | timestamptz NULL | 归档时间 |
| `materialized_at` | timestamptz NULL | 最近一次成功拉取/校验时间 |
| `materialized_skills` | jsonb array NULL | 无密钥、**无本地路径**的校验元数据 `[{name,image,digest}]` |

不变式与保护：

- 部分唯一索引 `agent_config_revisions_active_uq (tenant_id, agent_id) WHERE status = 'active'`：
  每个 Agent 至多一个 `active` revision。
- 触发器 `protect_agent_config_revision`（BEFORE INSERT/UPDATE/DELETE）：
  - 插入时校验 `config` jsonb 与 `canonical_config` 字节一致；
  - `tenant_id/agent_id/revision_id/digest/config/canonical_config/created_by` 不可变；
  - **DELETE 一律拒绝**（API 也不提供 DELETE 端点），revision 只能归档；
  - 状态机只允许：`draft` → `pending_approval` | `active` | `rejected` | `archived`；
    `pending_approval` → `active` | `rejected` | `archived`；`active` → `archived`；
    `rejected` → `archived`（数据库层与 store 双重校验）。
- 配置内容只能通过创建新 revision 修改；旧 revision 的字节与别名永久保留。

### 1.2 `vela.agent_config_aliases`（决策 H / O / Q18）

| 列 | 说明 |
| --- | --- |
| `tenant_id`, `agent_id`, `revision_id` | 复合 FK → `agent_config_revisions(tenant_id, agent_id, revision_id)` |
| `alias` | 小写字母/数字/`-`，首尾字母数字，1–64 字符（与 v2 §4.5 目标引用 `maxLength: 64` 对齐） |
| `target_agent_id` | 复合 FK → `agents(tenant_id, id)`；`CHECK (target_agent_id <> agent_id)` |

主键 `(tenant_id, agent_id, revision_id, alias)`；目标 Agent 必须存在且属于同一租户，禁止自指向。
别名随 revision 声明，触发器禁止 UPDATE/DELETE，不提供独立别名修改/删除端点；换目标或回滚通过发布
新 revision（配置内 `subagents`）完成。不存在「租户内 Agent 名称 + 静态白名单」过渡写法（决策 O）。

解析只查询 `(tenant_id, agent_id)` 当前 `active` revision 的别名行：

```go
ResolveSubagentAlias(ctx, tenantID, agentID, alias) (uuid.UUID, error)
```

- 没有 `active` revision → `domain.ErrNoActiveConfigRevision`（"agent has no active config revision"）；
- 有 `active` revision 但别名不存在 → `domain.ErrAliasNotFound`（含别名）；
- 非法别名格式 → `domain.ErrInvalidAlias`；
- 不实现 5.1 子调用派发/环检测/预算；不读取非 active revision 的别名。

## 2. 配置 schema 与 RFC 8785 规范化

`config` 是 JSON object（拒绝未知顶层字段、重复 JSON key、非法 UTF-8 和未配对 surrogate）：

```jsonc
{
  "prompt": "…",                    // 可选，≤64 KiB
  "instructions": "…",              // 可选，≤64 KiB
  "modelParams": { },               // 可选，JSON object ≤16 KiB
  "toolConfig": {                   // 可选，JSON object ≤16 KiB
    "allow": ["read", "mcp:memory/*"],
    "deny": ["mcp:memory/delete"]
  },
  "approvalConfig": {               // 可选，JSON object ≤8 KiB
    "tools": ["mcp:memory/write"]
  },
  "metadata": { },                  // 可选，JSON object ≤4 KiB
  "skills": [                       // 可选，≤16 项
    {
      "image": "registry.example/ns/skill@sha256:<64hex>", // 必填，digest 必须固定
      "name": "skill-name",         // 可选，DNS-1123 label；缺省取 repository 末段并规范化；同一 revision 内唯一
      "credentialRef": "registry-cred" // 可选，非密钥引用名（≤128）
    }
  ],
  "subagents": {                    // 可选，≤64 项；alias -> 同租户 Agent UUID
    "analyst": "<agent-uuid>"
  }
}
```

- 总量 ≤128 KiB（规范化后 UTF-8 字节数；DB 以 256 KiB 硬上限兜底）。
- `skills[].image` 必须是 `<registry>/<repository>@sha256:<64hex>`；仅 tag、缺 digest、大写 digest、
  `..`/非法 repository 段均拒绝。
- `subagents` 的 alias 为 1–64 字符小写字母/数字/`-`（首尾字母数字）；target 为 UUID、同租户存在且
  不等于自身；JSON 重复 key 直接拒绝。
- **规范化/摘要（RFC 8785 JCS）**：对象 key 按 **UTF-16 code unit** 排序；数字按 ECMAScript
  `Number::toString()`（IEEE-754 double，`-0` → `0`，`1.50` → `1.5`，指数使用 `e+21`/`e-7` 形式）；
  字符串仅做最小 JSON 转义（`\" \\ \b \f \n \r \t` 与 `\u00xx` 小写十六进制，不转义 `/`、非 ASCII、
  `<>&`、U+2028/2029）；无空白。`digest = "sha256:" + hex(sha256(canonical UTF-8 bytes))`。
- **精确字节返回**：控制面把 canonical 字节存入 `canonical_config`，读取/响应从该列返回
  `config`（`json.RawMessage`），不依赖 PostgreSQL jsonb 的 key/数字重写。客户端对返回的 `config`
  原始字节复算 `sha256` 必然等于 `digest`；同一规范化字节跨 DB 往返保持稳定。

### 2.1 工具和审批策略

`toolConfig` 和 `approvalConfig` 均可省略或设为 `{}`。各自的大小上限按规范化后的 UTF-8
字节数计算，包含未知字段。未知字段随 canonical `config` 保存并回读，runtime 忽略它们。下表中
已知字段的属性名区分大小写。创建 revision 时校验其内容，已有 revision 按原有流程读取和激活。

| 字段 | 取值 | 缺省或空数组 |
| --- | --- | --- |
| `toolConfig.allow` | 工具名或 MCP 服务通配符 | 缺省表示完整平台基线。`[]` 表示不允许任何工具 |
| `toolConfig.deny` | 工具名或 MCP 服务通配符 | 缺省或 `[]` 表示不额外拒绝工具 |
| `approvalConfig.tools` | 精确工具名 | 缺省或 `[]` 表示不额外要求审批 |

- 每个列表接受 0–64 个字符串，每个名称或通配符占 1–128 ASCII 字节。拒绝 `null`、
  非数组字段值、非字符串项和列表内的重复项。名称和匹配区分大小写。
- 内置工具名匹配 `[A-Za-z0-9][A-Za-z0-9_-]*`，例如 `read` 或 `call_agent`。MCP 工具写作
  `mcp:<server>/<tool>`，其中 `server` 为 1–63 字符的 DNS-1123 label（小写字母、数字、连字符，
  首尾为字母或数字），`tool` 使用与内置工具名相同的语法。
- 仅 `allow` 和 `deny` 支持 `mcp:<server>/*`，匹配该服务的所有工具。相同字符串同时出现在
  `allow` 与 `deny` 时拒绝创建。通配符和精确名称覆盖同一工具时允许保存，执行时 `deny` 优先。
- 后续执行语义只允许收紧平台策略，有效集合为 `平台基线 ∩ allow − deny`，`approvalConfig.tools`
  与 `VELA_APPROVAL_TOOLS` 取并集。该环境变量在过渡期继续生效，计划在迁移到 revision 策略后废弃。
  控制面负责创建校验与规范化，并在 `configRevision:"verify"` 路径把 revision 精确字节作为准入
  快照下发；策略执行由各 adapter 完成。

#### 2.1.1 运行时应用（#185）

- 策略随 revision `config` 的精确字节进入 `configRevision:"verify"` 准入快照，并在提交时固定；
  执行、恢复、正常 wake 和 `/input` 创建的独立 submission 使用自己的快照或继承规则，之后删除
  配置、切换 revision 或修改 `VELA_APPROVAL_TOOLS` 不改变已准入 run。回滚 revision 只影响之后
  的新 submission。`echo`、缺省 `config` 或没有已验证快照的旧 submission 保持原有工具行为及
  `VELA_APPROVAL_TOOLS`。
- 有效工具集为 `平台基线 ∩ allow − deny`，`deny` 优先。被拒绝的工具从模型清单移除；模型强行
  调用时以原 call ID 返回结构化 `tool_denied` 工具错误，不执行实现，工具历史记录空参数对象和
  受控诊断。`approvalConfig.tools ∪ VELA_APPROVAL_TOOLS` 命中时要求审批，缺少可用审批能力时以
  `approval_required` fail-closed 拒绝。旧 revision 中按当前规则不合法的已知字段在 verify 路径
  按 fail-closed 禁用该 submission 的工具；未知字段继续保留并参与 digest，runtime 忽略它们。
- 三个 adapter 的实现与测试：

| Adapter | 实现与验证 |
| --- | --- |
| Pi durable | `runtime/src/adapters/pi-durable/tool-policy.ts`、`tool-policy-extension.ts` 在 run 配置边界固定策略，过滤 Agent 工具清单与 `beforeTool` 闸门，拒绝/缺审批以 `tool_denied`/`approval_required` 落工具历史；`runtime/test/pi-tool-policy.test.ts` |
| OpenAI Agents | `runtime/src/adapters/openai-agents/tool-policy.ts` 在准入固定策略，`adapter.ts` 按 Agent 过滤工具并在强行调用边界输出 `tool_denied`；`runtime/test/openai-tool-policy.test.ts`；详见 [`runtime-adapter-openai-agents.md`](runtime-adapter-openai-agents.md#013-静态工具策略185) |
| LangGraph | `sdk/python/vela_langgraph_adapter/tool_policy.py` 对准入字节解析并与 dispatch registry 求交，`graph.py` 过滤 `bind_tools` 并在 `tools_node` 拒绝；`sdk/python/tests/test_tool_policy.py`；详见 [`runtime-adapter-langgraph.md`](runtime-adapter-langgraph.md#22-静态工具策略185) |

设计决定与跨 adapter 的工具身份、别名及 fail-closed 规则见
[`tool-policy.md`](tool-policy.md)。`features.toolPolicy` 待 P8 实测后声明；此前各 adapter 仍按
内部开关使用 verify 路径，默认能力声明保持 `configRevision:"echo"`。

### 2.2 运行时应用语义

本节定义 VELA-68 的运行时应用规则和验收要求，由后续实现 PR 接入三个 adapter。
准入、去重、恢复和输入继承以 v2 §7.3 为准。[Runtime v2 §7.3](runtime-protocol-v2.md#73-config配置版本引用) ·
[#250 维护者决定](https://github.com/ai-hermes/vela/pull/250#issuecomment-8257710051)

#### 2.2.1 文本映射与缺省

| 输入 | 用途 | 应用位置 |
| --- | --- | --- |
| revision `instructions` | Agent 的行为指令 | revision 系统文本的第一段 |
| revision `prompt` | Agent 的固定任务上下文 | revision 系统文本的第二段，与 `instructions` 同一消息角色 |
| 请求 `prompt` | 本次用户任务 | 沿用每个 adapter 的用户输入入口，作为本次新增的用户消息 |

revision 文本按 `[instructions, prompt]` 取非空字符串，用两个 LF（`\n\n`）拼成一个系统段。
缺省与空串等价，只有一项时直接使用原值，两项都缺省或为空时使用 adapter 原有默认行为。
保留非空字符串的首尾空白，纯空白字符串也按原值保留。字符串类型继续按 §2 校验。

两种 revision 字段都参与拼接，顺序固定，字段之间没有覆盖关系。系统段使用 SDK 的系统指令入口，
请求 `prompt` 保持用户消息角色和已有校验规则。请求文本与 revision 文本都按原值传入各自入口，
请求侧的 `prompt` 字段无法覆盖 revision 字段。段内顺序是输入契约，冲突时的模型输出由模型决定。

| Adapter | revision 系统段的 SDK 入口 | 请求 `prompt` 的 SDK 入口 | 新规则对现有行为的调整 |
| --- | --- | --- | --- |
| OpenAI Agents | 保留根 Agent 的部署指令（含默认值），有 revision 段时用 `\n\n` 追加到根 `Agent.instructions`。显式 handoff demo 的目标 Agent 继续使用自身指令。 | 在历史之后追加一个 user item，传给 `Runner.run`。恢复走原 `RunState`。 | 按新规则准入的 submission 开始应用已保存的 revision 文本。 |
| Pi | 将整个 revision 段放入现有 `vela-config` system prompt section。 | Pi submission 的用户消息。 | 当前顺序是 `prompt → instructions`，统一后调换顺序。 |
| LangGraph | 将整个 revision 段放入一个 `SystemMessage`，置于模型调用的消息历史之前。 | 在 graph 初始输入中创建一个 `HumanMessage`。 | 当前按 `instructions → prompt` 分两条系统消息，统一后合为一条。 |

系统指令在该 run 的模型调用中生效。继续沿用现有对话历史、工具和 handoff 边界。
revision 文本的拼接发生在组装模型输入时，持久化的请求 `prompt` 与 canonical `config` 字节保持原值。

#### 2.2.2 快照、恢复与升级

- `verify` 新准入从 v2 §7.3.2 已通过校验的原始字节取值，并在受理时同时保存引用和字节。
  执行、进程重启后的恢复、正常 wake 和继续处理 pending input 都从这次准入的持久化记录取值。
  重复 `requestId` 返回首次准入结果。OpenAI Agents 在开始新 run 和用 SDK 恢复 `RunState`
  时都使用该 run 的根 Agent 指令，恢复时沿用 checkpoint 中已记录的用户输入。
- 仅有 echo 引用的记录继续回显原引用，执行使用 adapter 原有默认行为。没有引用的记录
  继续使用原有默认行为，且回显省略 `config`。两种路径都不读配置挂载。
- `steer` 和 targeted input 沿用当前 run 的快照。由 `/input` 创建的独立 submission 按
  §7.3.3 继承引用，并在自己的准入时获取对应快照。跨 Agent 的 `call_agent` 由控制面固定目标
  Agent 自己的 revision。[Runtime v2 §7.3.3](runtime-protocol-v2.md#733-输入创建的-submission) ·
  [#176 维护者决定](https://github.com/ai-hermes/vela/issues/176#issuecomment-8248166959)
- `verify` 准入记录必须固定应用规则的版本，执行和恢复使用首次准入时的版本。
  实现上线前已受理且仍可恢复的快照记录沿用各 adapter 的旧规则。Pi 继续按 `prompt → instructions`
  拼接，LangGraph 继续按 `instructions → prompt` 生成独立系统消息，OpenAI Agents 继续使用
  根 Agent 的部署指令。以新规则受理的 run 在后续恢复中也继续使用该规则。

#### 2.2.3 模型参数与 #188

`modelParams` 仍按 §2 的 JSON object 保存，键名区分大小写。本轮实现只对齐文本，
继续使用部署层现有模型和采样默认值。下列参数留待后续工作启用。

| 键 | 预留用途 | 生效条件 |
| --- | --- | --- |
| `model` | 预留给 #188 的模型别名，例如 `"fast"`。别名键名（`model` 或 `alias`）和合法值由 #188 确定。 | #188 启用后，由 AgentGateway 或控制面解析别名。沿用 #188 的租户许可和缺省路由决策。 |
| `temperature` | 有限 JSON number，范围 `[0, 2]`，`0` 为显式值。 | adapter 与所用模型组合经验证支持该键和该值时，将它映射到该 run 的 SDK 采样设置，覆盖该设置的现有默认值。首次准入固定生效设置，恢复沿用。 |

缺省或 `{}` 时使用现有默认值。未知键、当前不支持的键以及已知采样键的无效值
（例如 `null`、`"0.5"` 或 `-1`）原样保存，执行时忽略并使用相应默认值。这些字段不会新增
admission `409`，v2 §7.3.2 的配置校验和错误语义继续适用。采样键支持情况按实测维护，
供机器消费的能力若有需要再以独立的 additive 特性声明已验证支持的键。现有
`features.configRevision` 只表达回显或 digest 校验，文本对齐阶段也不声明尚未实现的参数能力。

按 #176 已批准的边界，bundle 中的路由信息只包含模型别名，具体 provider/model
由 AgentGateway 或控制面解析。别名预留阶段沿用部署选模，`modelParams.model` 的旧值不直接用于 SDK 选模。
启用 #188 前由其方案处理旧 revision 的键名和取值兼容。路由表版本、白名单、fallback、
实际模型的可观测性以及是否新增路由字段由 #188 决定。v2 `config` 继续承载引用。
[#176 维护者决定](https://github.com/ai-hermes/vela/issues/176#issuecomment-8247051083) ·
[模型路由提案](model-routing.md)

#### 2.2.4 维护者决定与备选

| 决策 | 已确认规则 | 备选与取舍 |
| --- | --- | --- |
| 文本角色与顺序 | 同一系统段内按 `instructions → prompt` 用两个 LF 拼接，请求 `prompt` 保持独立用户消息。 | `prompt → instructions` 保留 Pi 的顺序。将 revision `prompt` 用作用户输入前缀可区分角色，但会改变两种既有系统输入的语义以及会话历史。 |
| 缺省和空串 | 缺省与空串都省略，其他字符串原样保留。两项都省略时沿用 adapter 默认行为。 | 把显式空串作为清除默认指令的信号会改变已有空串配置的行为，并需要定义哪些默认指令可清除。 |
| 参数范围与发布顺序 | 本轮对齐文本，预留 #188 别名和 `temperature`。参数支持随各 SDK 和模型组合的验证启用。 | 同轮交付 `temperature`，需同步覆盖参数对模型调用、缺省以及恢复的验证。 |
| 未知或不支持的参数 | 保存原值，执行时回退默认值，能力按实测声明，沿用现有准入错误语义。 | 严格模式可在版本创建或绑定时校验。若希望对有效快照中尚未支持的参数返回 admission `409`，需要另行评审协议门控和错误语义，现有 `config mismatch` 不表达这类失败。 |
| 升级时的非终态快照 | 按首次准入固定应用规则，旧记录按原有规则恢复。 | 切换前排空旧语义的在途 run 可免去兼容分支，但 pending run 可能延长切换时间。 |

#### 2.2.5 验收向量

下表假定 adapter 使用新规则和已校验的快照。系统段指追加到 adapter 系统入口的 revision 部分。

| revision `instructions` | revision `prompt` | 请求 `prompt` | revision 系统段 | 新增用户消息 |
| --- | --- | --- | --- | --- |
| `"规则"` | `"上下文"` | `"任务"` | `"规则\n\n上下文"` | `"任务"` |
| `"规则"` | 缺省 | `"任务"` | `"规则"` | `"任务"` |
| `""` | `"上下文"` | `"任务"` | `"上下文"` | `"任务"` |
| 缺省 | `""` | `"任务"` | 无 | `"任务"` |
| 缺省 | 缺省 | `"任务"` | 无 | `"任务"` |
| `" "` | 缺省 | `"任务"` | `" "` | `"任务"` |

三个 adapter 分别断言实际 SDK 输入中的角色、原文、顺序和缺省。OpenAI Agents 在新 run 准入后替换
或移除挂载，分别验证进程重启及正常 wake 后的模型输入仍由同一份快照生成。旧 echo-only 记录和
无引用记录验证恢复时的模型输入和 `config` 回显。验证升级前后受理的 `verify` 记录分别按各自的
首次准入规则恢复。

## 3. 生命周期、审批主体与事务

| 动作 | 允许的前置状态 | 结果 |
| --- | --- | --- |
| Create | Agent 存在 | `draft`；`requireApproval:true` 时为 `pending_approval` |
| Activate | `draft` / `pending_approval` | 当前 `active`（若有）在同一事务内 → `archived`；目标 → `active` 并写 `activated_at` |
| Reject | `draft` / `pending_approval` | → `rejected`，写 `rejected_reason`/`rejected_at` |
| Archive | 任意非 `archived` 状态 | → `archived`，写 `archived_at`；若原为 `active` 则该 Agent 暂无 active |

- 只允许 admin `activate` / `reject` / `archive`（admin token 或 admin cookie + `X-CSRF-Token`）。
- Activate/Reject/Archive 都在事务内先锁 `agents` 行（按 `(tenant_id, agent_id)` 串行化），再锁
  revision 行；配合部分唯一索引保证并发激活不会产生两个 active。非法迁移返回 `409`。
- **审批主体（Q18 / 决策 O）**：`created_by` 记录创建者 admin 主体；bearer 与 cookie 主体都由
  底层 admin 凭据的 SHA-256 指纹派生（`admin-token:<hash-prefix>`），不放原始 token 或会话 UUID。
  - 激活必须能确定 admin 主体（主体为空/未知 → `403 {"error":"admin principal is unavailable"}`）；
  - `pending_approval` 的批准者必须与 `created_by` **不同**；本人激活返回
    `403 {"error":"pending approval requires a different admin principal"}`；
    API 与 store 双重 fail-closed 检查。
  - 同一 admin token 派生出的 bearer 请求与任意数量 cookie 会话（或重新登录的会话）都视为同一主体，
    不能批准自己创建的 `pending_approval`；只有真正不同的 admin 凭据（不同指纹）才是不同主体。
  - `draft`（创建时未要求审批）允许任意 admin（含创建者）直接激活；`requireApproval:true` 已直接进入
    `pending_approval`，不能绕过为 draft。
  - `reject` / `archive` 仅要求 admin 身份；创建者可撤回自己的 `pending_approval`。
- 激活时若目标 revision 声明了 `skills`，**在事务外**先完成只读拉取与校验，再进入激活事务；失败
  不改变 revision 状态、不影响现有 active revision（可重试）。详见 §4。

### 3.1 `pending_approval` 与等待状态机（Q18 推迟）

4.7 **不创建** `vela.request_waits` 的 `config_revision` wait 行，也不注册处理器；本批审批仅由 admin
直接 `activate` / `reject`。`internal/worker/waits.go` 中 `config_revision` 仍是既有
`UnsupportedResolutionHandler` 占位。后续批次可复用 `request_waits(subject_type='config_revision',
subject_ref=revision_id)` 与处理器调用本文的激活/拒绝逻辑；本任务不实现该投递路径。Agent 级 wait TTL
覆盖也随后续 revision schema 扩展，本批不加。

## 4. OCI Skill 只读拉取与校验（`internal/skills`）

### 4.1 何时拉取、失败行为与范围

- **Create revision 不联网**：只校验 image 引用语法/digest 固定、字段边界与别名；不访问 registry。
- **Activate 时拉取**：若配置声明 `skills`，API 在激活事务前调用 `skills.Materializer.Materialize`
  逐个拉取/校验/解包到控制面内部只读缓存；成功后仅把 `materialized_at` 与无路径的校验元数据随激活
  原子写入 revision。
- **本批范围（Q18 / 决策 O）**：只拉取并校验 digest，**不向 Actor 分发/挂载**，不创建 runtime 配置；
  本地缓存路径与根目录不出现在 API 响应、Schema、DB 元数据、文档或日志中；
  内部缓存目录名仅含 tenant hash、agent UUID 与 digest。`.staging-*` 临时目录失败即删，并定期清理过期
  残留（默认 1 小时）。
- 失败映射：
  - 引用/归档/大小/digest 校验失败、凭据不可用、registry 目标被禁止 → `400 {"error":"invalid skill artifact"}`
    （缺失/不可用凭据为 `400 {"error":"skill credential is unavailable"}`）；
  - registry 网络/非 200/IO/超时失败 → `503 {"error":"skill materialization failed"}`；
  - revision 保持原状态（通常 `draft`），现有 active revision 不变；已成功物化的不可变目录可被后续
    重试复用（幂等，不联网），但复用前仍会解析并校验 `credentialRef` 及其绑定的 registry host。
- 未配置 `Skills` materializer 时激活含 skills 的 revision → `503 {"error":"skill materialization is unavailable"}`。
- **Skill 再分发许可（#249 B.2/B.3，开关默认关闭）**：`CONTROL_CONFIG_BUNDLE_SKILL_LICENSE_ENFORCEMENT_ENABLED` 默认 `false`；启用前按运维手册 §8 完成存量 ready 层盘点与回填（`vela.ready_skill_license_basis` 区分 `historical_approval` 与 `policy_decision`），后台仅对命中该表的既有引用走 ready 快路。开启后激活（含 `echo`/publisher feature off 的只读校验）与后台重建共用 publisher 授权入口：校验选中 leaf manifest 的 `org.opencontainers.image.licenses`（代码白名单 `MIT`/`Apache-2.0`/`BSD-2-Clause`/`BSD-3-Clause`）与 `io.vela.skill.redistributable:"true"`，来源精确匹配 `CONTROL_CONFIG_BUNDLE_TRUSTED_SKILL_REPOSITORIES`；`CONTROL_CONFIG_BUNDLE_APPROVED_SKILLS` 仅在两项注解均缺失时放行精确 `image@digest`。
- 策略拒绝返回 `400 {"error":"invalid skill artifact"}`，registry 网络/超时返回 `503 {"error":"config bundle materialization failed"}`；不构建、不推送、不切换 active，已有解包缓存与 `ready` 快路均不可绕过，`echo`/feature-off 不发布 bundle。

### 4.2 registry v2 拉取流程与出站安全

1. `GET {registry}/v2/{repository}/manifests/{digest}`，`Accept` 同时声明 OCI index / OCI manifest /
   Docker manifest list / Docker v2 manifest；响应体上限 1 MiB。校验 manifest 字节 sha256 等于引用
   固定 digest。若返回 index/list，选择 `linux/amd64`（否则首个可用）子 manifest，校验 descriptor
   `digest`、`size > 0` 与大小，再按 digest 拉取并校验子 manifest（深度 ≤2）。
2. manifest 必须 `schemaVersion == 2`，`layers` 非空且 ≤64；每个 layer 必须提供 `digest=sha256:<64hex>`
   且 `size > 0`（缺失/0 拒绝），`size <= MaxBlobBytes`。
3. 逐个 `GET /v2/{repository}/blobs/{layerDigest}`：读取上限默认 32 MiB，校验实际长度严格等于 manifest
   声明 size 并校验 blob sha256 等于 layer digest。
4. 解包 layer（按魔数识别 gzip，`Multistream(false)` 且单流有界读取；否则按裸 tar）到临时目录：
   只接受普通文件与目录；拒绝绝对路径、`..` 路径段、反斜杠/NUL、symlink/hardlink/设备/FIFO、重复路径、
   保留 marker 名与非法 `.` 文件；`entries`（**包含 `.` 目录条目**）总数、单文件字节、解包总字节、
   总下载字节和上下文取消均强制设限（见 4.4）。
5. 最终权限：文件 `0444`、目录 `0555`；写入 `.vela-skill.json` marker（仅含 digest/image）；
   原子 `rename` 到 `<root>/<tenantHash>/<agentId>/<digestHex>`。已存在且 marker digest 匹配则
   直接复用（不联网、不改写）；不匹配/非目录/符号链接报错。
6. **路径隔离**：根目录来自 `CONTROL_SKILL_CACHE_DIR`（默认 `/var/lib/vela/skills`）；tenant 目录名为
   `sha256(tenant_id)` 十六进制；agentId 为 UUID；目标目录名为 digest 十六进制；所有目标路径用
   `filepath.Rel` 校验包含关系；文件系统错误不把本地绝对路径带回 API/日志。
7. **只读/不写回**：只发 GET；不向 registry 上传/写入；不跟随符号链接。

### 4.3 出站 SSRF / allowlist / 重定向

- `CONTROL_SKILL_REGISTRY_ALLOWLIST`（逗号分隔）可限制 registry、token realm 与重定向目标：
  - 条目 `host[:port]`：仅允许 HTTPS，匹配该 host（可带端口）；显式匹配允许内网/回环地址用于受控内部/
    测试 registry；
  - 条目 `http://host[:port]`：显式允许该精确 origin 的明文 HTTP（仅用于显式 allowlist 的测试/内部
    registry）；生产默认强制 HTTPS；
  - 选择 `http://` allowlist 条目时，引用中的同一 host 也使用 HTTP；否则默认 `https://<registry>`。
  - 未配置 allowlist 时允许任意 **公网 HTTPS** host，但私网/回环仍被连接层拒绝。
- **连接层 SSRF 防护**：自定义 `net.Dialer.Control` 在真正连接前检查解析后的 IP，拒绝 loopback、
  RFC1918/ULA 私网、link-local、unspecified、multicast、broadcast、0.0.0.0/8、CGNAT `100.64.0.0/10`、
  `198.18.0.0/15`、`240.0.0.0/4`，以及 IPv4-mapped / NAT64 `64:ff9b::/96` / 6to4 `2002::/16` 中嵌入
  上述禁用 IPv4 的地址；检查与连接使用同一解析结果（DNS rebinding safe）。显式 allowlist 匹配的
  host:port 才可访问私有/回环地址，但 **始终拒绝** link-local（含 `169.254.169.254` 元数据）、
  unspecified、multicast 与 broadcast 地址。
- **不继承代理环境变量**：HTTP Transport 固定 `Proxy: nil`，且禁用透明压缩解包。
- **重定向**：手动跟随最多 10 跳（301/302/303/307/308）；每一跳重新校验 scheme、allowlist 与 SSRF
  （redirect 目标不在 allowlist/非 http(s) → `ErrSkillRegistryForbidden`）；跨 origin 重定向**丢弃**
  `Authorization`，避免 GHCR/Docker Hub/ECR 307→CDN 时泄露凭据。
- **注册表规范化**：`docker.io` / `index.docker.io` 映射为 `registry-1.docker.io`；Docker Hub 单段
  repository（如 `docker.io/alpine`）等价规范化（以及拉取路径）为 `library/alpine`。
- **认证（registry v2）**：
  - 支持 `WWW-Authenticate: Bearer realm/service/scope` token 流程：匿名或私有凭据（token 端点用
    HTTP Basic）；解析 JSON `token`/`access_token`，按 scope 缓存在本次拉取内存中；首次 401 后重试。
    token realm 除通过 SSRF/allowlist 校验外，还必须与 registry 同 origin、是已知 realm（如 Docker Hub
    的 `auth.docker.io`），或显式在 registry allowlist 中；其他跨 host realm 直接拒绝且不发送 Basic 凭据。
  - 支持私有 Basic auth（仅发送到凭据绑定的 registry origin；或 401 Basic challenge 后重试一次）；
    空凭据被清理为匿名，**绝不发送** `Basic Og==`。
  - `credentialRef` 经 `Materializer.Credentials` 或 `ResolveCredential` 解析；也可通过
    `CONTROL_SKILL_CREDENTIALS_FILE`（JSON 文件）或 `CONTROL_SKILL_CREDENTIALS`（内联 JSON）配置
    `{"ref":{"host":"registry.example.com","username","password","token"}}`，由 `main.go` 接入；两者
    不能同时设置。`host` 必填，为 registry host[:port] 或显式 origin（`http(s)://host[:port]`）；
    凭据只发送到与该 host/origin 匹配的 registry（`docker.io`/`index.docker.io` 与
    `registry-1.docker.io` 视为同一 host），host 缺失或不匹配时 `credentialRef` 被拒绝
    （`ErrSkillCredentialUnavailable`，含已缓存 artifact 的复用路径）。跨 origin 重定向丢弃凭据，
    绝不把凭据发往其他 host/redirect。凭据/解析后的 secret 不写入 DB、不进入响应/错误/审计日志；
    `credentialRef` 只是非密钥引用名。

### 4.4 资源上限（防解压/下载炸弹）

默认值（可通过 Materializer 字段覆盖）：

| 限制 | 默认 | 作用域 |
| --- | --- | --- |
| `MaxManifestBytes` | 1 MiB | 单次 manifest/index 响应 |
| `MaxBlobBytes` | 32 MiB | 单个 layer blob |
| `MaxEntryBytes` | 16 MiB | 单条 tar 文件条目 |
| `MaxExtractedBytes` | 64 MiB | 一次 `Materialize` 跨全部 layer/skill 的解包文件总字节 |
| `MaxEntries` | 4096 | 一次 `Materialize` 跨全部 layer/skill 的条目总数（含 `.`） |
| `MaxTotalDownloadBytes` | 128 MiB | 一次 `Materialize` 跨全部 skill 的 manifest+blob 下载总量 |

- 超限统一返回 `ErrSkillSizeLimit`（API 映射 `400 invalid skill artifact`）；gzip 解压流另由有界
  reader 限制（防解压炸弹，恰好等于上限不误判，超出一字节即拒绝），且 `tar` 流读取与文件复制循环
  检查 `ctx` 取消。总下载预算同时约束单次响应读取上限（不只是请求前估算）。
- HTTP 客户端将建连/TLS/响应头超时（10s/10s/20s）与整体请求上限分开：默认整体上限 5 分钟（测试可注入
  `HTTPClient.Timeout`），并由 request context 取消约束，避免慢速但受限的 blob 读取被 30s 误杀。

## 5. API 与审计

完整字段/状态码见 `docs/api-contract.md` §4「New: admin config revisions」与 OpenAPI。
端点（admin token 或 admin cookie + `X-CSRF-Token`）：

```
POST   /admin/v1/tenants/:tenantId/agents/:agentId/config-revisions
GET    /admin/v1/tenants/:tenantId/agents/:agentId/config-revisions      (limit/cursor 分页)
GET    /admin/v1/tenants/:tenantId/agents/:agentId/config-revisions/active
GET    /admin/v1/tenants/:tenantId/agents/:agentId/config-revisions/:revisionId
GET    /admin/v1/tenants/:tenantId/agents/:agentId/config-revisions/:revisionId/aliases
POST   /admin/v1/tenants/:tenantId/agents/:agentId/config-revisions/:revisionId/activate
POST   /admin/v1/tenants/:tenantId/agents/:agentId/config-revisions/:revisionId/reject
POST   /admin/v1/tenants/:tenantId/agents/:agentId/config-revisions/:revisionId/archive
```

租户只读 active 查询（additive，不改变 `/v1/requests`）：

```
GET /v1/agents/:agentId/config-revisions/active   (tenant API key / tenant session)
```

- 列表按 `createdAt DESC, id DESC` keyset 分页：`limit` 1..100（默认 20）、`cursor` 不透明；返回
  `{"revisions":[...],"nextCursor": null|string}`；非法 query 返回 `400 {"error":"invalid query"}`。
  列表别名通过 `ANY($revision_ids)` 一次批查，不做 N+1。
- `ConfigRevision`：`tenantId`、`agentId`、`revisionId`、`digest`、`status`、canonical `config`、`createdBy`、
  `createdAt`、`updatedAt`、可选 `activatedAt`、`rejectedReason`、`rejectedAt`、`archivedAt`、
  `materializedAt`、`materializedSkills`（仅元数据，无本地路径）、`aliases`；不包含任何本地路径字段。
- 租户响应省略 `materializedAt` / `materializedSkills`（避免暴露控制面细节），保留 `config`、`digest`、
  `status`、`aliases` 等。
- 跨租户/未知 Agent 或 revision 一律 `404`；非法 revisionId（含保留值 `active`）/config/alias/skill
  引用 `400`；审批主体不满足或不可确定 `403`；重复 revisionId、非法状态迁移、并发冲突 `409`；
  存储/依赖不可用或存储配置解码失败 `503`。
- 审计（`audit.Log`，仅安全标识，绝不落 config 原文/凭据/本地路径）：`config_revision.create`、
  `config_revision.activate`、`config_revision.reject`、`config_revision.archive`，结果
  `success`/`failure`；字段含 `tenant_id`、`agent_id`、`revision_id`、`digest`、`status`、
  `created_by`、`materialized_skills` 数量或 `reason_length`，失败含截断 `error`。
- 与 `docs/runtime-protocol-v2.md` §7.3：本任务提供 active revision 查询与 digest；控制面/runtime
  后续可在 admission 时引用 `{revisionId,digest}`，但本任务**不修改** `/v1/requests` 请求体或响应
  （保持现有契约与 `"echo"` 能力行为）。
