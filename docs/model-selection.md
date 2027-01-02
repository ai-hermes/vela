# 按请求选择模型（#397 设计提案）

状态：**提案（docs only，stage 1）**，尚未实现。对应
[#397](https://github.com/ai-hermes/vela/issues/397)。所有实现子任务以
[固定接口契约](https://github.com/ai-hermes/vela/issues/397#issuecomment-8297269446) 为准。
#188 的模型别名与租户路由继续暂缓，其已记录的 8 项决定保留；决定 8（不新增 wire 字段）
待 #188 恢复时重新评估。本文只定义具体 `provider`/`id` 的按请求选择，不引入别名解析、
路由表或 fallback。

## 1. 目标与非目标

**目标：** 最终用户为每条消息/每个请求选择一个模型（ChatGPT 式）；同一 `aggregateId`
会话的跨轮可以使用不同模型；管理员通过 Agent 配置版本限定允许集合与默认模型；控制面
在准入时校验并保存选择，派发时只向声明了能力的 runtime 透传；显式选择或运行时不支持时
显式失败，绝不静默换用其他模型。

**非目标：** #188 的别名/租户路由/fallback 与预算候选；Personal Agent 的下拉入口（后续）；
不改变未携带 `model` 的既有请求行为；不改变 v1/v2 既有字段、状态或错误语义。

## 2. 已确认决策（维护者 @warjiang）

1. **粒度：** 每条消息/每个请求。一个会话可以在不同轮次使用不同模型。
2. **允许集合：** 管理员在 Agent 配置版本的 `modelParams.allowedModels` 中列出允许的模型；
   用户只能在其中选择。
3. **默认：** 配置版本设置了 `modelParams.defaultModel` 时使用它，否则使用 runtime 部署
   环境默认模型。
4. **UI：** 先做 Studio；Personal Agent 后续。
5. **#188：** 继续暂缓；其 8 项已记录决定保留，决定 8（不新增 wire 字段）以后重新评估。
6. **Runtime v2 wire 变更已批准：** submission 增加可选 `model`，并增加
   `features.modelSelection` 能力声明。未声明该能力的 runtime 不得收到 `model`。

## 3. 模型引用

统一使用具体模型引用 `ModelRef`：

```json
{"provider": "agentgateway", "id": "gpt-6-astra"}
```

- `provider` 与 `id` 均为字符串，去除首尾空白后非空，各自 UTF-8 编码不超过 128 字节。
- 对象只允许 `provider`、`id` 两个字段；缺字段、额外字段、非字符串值或空白字符串均非法。
- 按原始字符串精确匹配、区分大小写，不做别名展开、大小写折叠或通配。

租户 API 中形状非法返回 `400 {"error":"invalid model"}`；配置版本中形状非法返回
`400 {"error":"invalid modelParams: <reason>"}`。

## 4. 配置版本中的 `modelParams`

`config.modelParams` 仍是开放 JSON object，保留未知键、16 KiB 上限与既有 JCS 摘要规则；
新增两个已知键：

| 键 | 取值 | 语义 |
| --- | --- | --- |
| `allowedModels` | 可选数组，1–32 个 `ModelRef`，无重复项 | 允许用户显式选择的完整集合。 |
| `defaultModel` | 可选 `ModelRef` | 未显式指定模型且 runtime 声明能力时使用的默认模型。设置时 `allowedModels` 必须存在且包含它。 |

- 新 revision 在创建时校验字段形状、条目数量、去重以及 `defaultModel` 与 `allowedModels`
  的包含关系；失败返回 `400 {"error":"invalid modelParams: <reason>"}`，不创建 revision。
  校验只发生在创建时；既有 revision 继续按既有规则可读、可激活，未知键继续保存并参与
  digest、由 runtime 忽略。
- `allowedModels` 与 `defaultModel` 都缺省时，该 Agent 的模型选择功能关闭，保持当前行为。
- `modelParams.model` 继续保留给 #188 的别名，语义不变；本文的新键不与它混用。

## 5. 租户 API

### 5.1 模型目录

```http
GET /v1/agents/:agentId/models
```

使用租户 key 或租户会话（GET 无需 CSRF），返回 active revision 的模型选择信息：

```json
{
  "selectable": true,
  "models": [{"provider": "agentgateway", "id": "gpt-6-astra"}],
  "default": {"provider": "agentgateway", "id": "gpt-6-astra"}
}
```

- `models` 为 active revision 的 `allowedModels`；`default` 为 active revision 的
  `defaultModel`，未设置时为 `null`。
- `selectable` 为 `allowedModels` 非空且该 Agent 的 runtime 声明
  `features.modelSelection: true`；runtime 尚未探测时按 `false` 处理。
- `selectable` 为 `false` 时固定返回 `{"selectable":false,"models":[],"default":null}`。
- 没有 active revision 或两个键都缺省时返回不可选择状态。未知或跨租户 Agent 返回 `404`。

### 5.2 提交请求

`POST /v1/agents/:agentId/requests` 在既有字段之外接受可选顶层 `"model": ModelRef`。

- 形状非法返回 `400 {"error":"invalid model"}`，不创建请求行。
- 显式 `model` 不在 active revision 的 `allowedModels` 中返回
  `400 {"error":"model not allowed"}`，不创建请求行。
- 显式 `model` 时，Agent runtime 未声明 `features.modelSelection: true`（含尚未探测）返回
  `400 {"error":"model selection not supported"}`，不创建请求行。
- 省略 `model` 时，有效模型为 `defaultModel`（若设置且 runtime 声明能力），否则为 `none`
  （runtime 环境默认模型）。
- 显式 `model` 参与请求幂等指纹；同 `requestId` 配不同模型沿用既有 `409` mismatch 行为。
- 请求对象增加 `"model": ModelRef|null`，表示实际发送给 runtime 的有效模型（`null` 表示
  runtime 默认）。该值持久化在新的迁移列中，准入后不可变。

## 6. 数据流

1. **目录：** Studio 调用 `GET /v1/agents/:agentId/models`，读取 active revision 的
   `allowedModels`/`defaultModel` 并探测 runtime 能力，得到可选项、默认值和 `selectable`。
2. **提交：** 调用方可选携带 `model`。控制面按既有幂等规则先处理自然键重放，再按 §5.2
   校验形状、允许集合与 runtime 能力；失败返回对应 `400`，不创建请求行。
3. **准入与存储：** 通过校验后，控制面把有效模型（显式 `model`，或能力已声明时的
   `defaultModel`，否则 `null`）与请求身份、revision 固定一起写入请求行。
4. **派发：** 仅当请求行有效模型非空且 runtime 声明 `features.modelSelection: true` 时，
   `POST /submissions` 携带 `model: ModelRef`；runtime 未声明能力时控制面不发送该字段。
   请求行模型为 `null` 时也不发送，runtime 使用环境默认模型。
5. **Runtime：** 声明能力的 runtime 校验 `model` 形状与本地可用性（gateway 列表与凭据），
   随 submission 持久化，并在该 submission 的模型调用中使用。不可用返回
   `400 {"error":"model not available"}`，不回退到其他模型。
6. **结果：** 声明能力的 runtime 在 `GET /submissions/:id` 返回
   `"model": ModelRef`（实际使用的有效模型）；既有 `answer.provider` / `answer.model`
   必须与该值一致。

## 7. 持久会话内的按轮语义

`aggregateId` 表示一个持久会话，同一会话的每个请求是一轮。模型选择是**轮次级**的：

- 每轮独立解析有效模型，不默认继承上一轮显式选择的模型。上一轮选了 A，下一轮省略
  `model` 时，下一轮使用 runtime 默认模型，而不是 A。
- 声明 `features.modelSelection: true` 的 runtime 必须允许同一会话内逐轮切换模型：本轮
  `model` 只作用于该 submission，替换当前“会话固定其模型”的行为。会话级持久化模型不再
  阻止后续 submission 使用其他模型。
- 固定模型与 submission 一起持久化；派发重试、进程重启、挂起态休眠/唤醒、`/input`
  恢复都使用首次准入的模型，不随当前 revision 或环境默认模型改变。
- **`/input`：** `steer` 与带 `target` 的输入继续作用于原 submission，沿用其模型；
  `/input kind:"message"` 创建独立 submission 时继承目标 submission 的 `model`（含缺省），
  `/input` 本身不接受模型覆盖字段。
- **子调用：** `call_agent` 创建的子请求不继承父 submission 的模型，使用子 Agent 自己的
  默认解析；本提案不修改 `call_agent` 参数 schema。

## 8. 失败模式

| 条件 | 行为 |
| --- | --- |
| `ModelRef` 形状非法 | 租户提交返回 `400 {"error":"invalid model"}`；revision 创建返回 `400 {"error":"invalid modelParams: <reason>"}`。 |
| 显式 `model` 不在 active revision 的 `allowedModels` | `400 {"error":"model not allowed"}`，不创建请求行。 |
| 显式 `model` 但 runtime 未声明 `features.modelSelection`（含未探测） | `400 {"error":"model selection not supported"}`，不创建请求行。 |
| 省略 `model`，`defaultModel` 已设置但 runtime 未声明能力 | 有效模型为 `none`，按 runtime 环境默认模型执行。 |
| Runtime 收到形状非法的 `model` | `400 {"error":"invalid model"}`，不创建 submission；重复 `requestId` 先重放原结果。 |
| 固定模型不在 runtime 可用模型（gateway 列表/凭据缺失） | `400 {"error":"model not available"}`，不回退到环境默认或其他模型。 |
| 幂等重放 | 先按 `requestId` 命中既有请求/submission，返回原结果，不校验或比较模型；同键不同模型在租户 API 返回 `409`。 |

## 9. 与 #188 的关系

- #188 的模型别名、租户路由表、fallback 与预算候选继续暂缓，其 8 项已记录决定保持不变；
  其中决定 8（不新增 submission wire 字段）待 #188 恢复时结合本提案重新评估。
- 本提案的 `model` 是具体 `provider`/`id`，不是 #188 的别名；`modelParams.model` 仍为
  #188 别名预留，不与 `allowedModels` / `defaultModel` 混用。
- 未来 #188 若启用，应在本文的按请求选择之上再定义别名/路由解析，且不得改变已固定模型
  的 submission 语义；若需要新的 wire 字段或扩展 `model` 语义，必须按 v2 加法规则另行评审。
