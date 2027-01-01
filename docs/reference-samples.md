# Reference Samples（批次 5.4 设计稿）

状态：**设计稿，决策已拍板（Q21，2026-12-24；Q22 修订，2026-12-24），待实现**。本文与两个子设计
（`docs/reference-samples-memory-mcp.md`（已迁到 vela-apps，现为跳转页）、`docs/reference-samples-credential-obo-proxy.md`）一起
定义批次 5.4 的两个参考样例：**Memory MCP** 与 **Credential/OBO Proxy**。

本文不修改已冻结的 wire 契约（`docs/runtime-protocol.md` v1、`docs/runtime-protocol-v2.md` v2、
`docs/api-contract.md` 租户 v2）。实现需要的平台改动列在 §7，均为增量。

## 1. 是什么 / 不是什么

参考样例是给 Vela 集成方复制、裁剪的外置服务，演示如何借助 Substrate egress 网关的**凭证注入**
把外部服务接到 Actor 上，并把安全模型写清楚。

| | 核心 Vela | 参考样例（本批） |
| --- | --- | --- |
| 归属 | `runtime/`、`control-plane/`、冻结契约 | `samples/` 下独立部署的服务 |
| 接入 Actor | runtime 通用 MCP bridge（Q21-3） | Memory 以 MCP server 暴露工具 |
| 身份 | Substrate 网关注入的 Actor JWT（Q22-1） | OIDC 验签 + 控制面 admin 反查（Q22-2） |
| egress | profile `egressRules` 支持 `https` 规则 + `effects.replaceHeaders`（Q21-2 / Q22） | — |
| 配置 | 样例阶段用 env / 部署配置（Q21-6） | — |

**明确不是**：不在租户 API 引入终端用户身份；不新增 `features.*` 能力位（MCP 工具对协议而言是普通
工具，照常出现在 `ToolCallRecord`）；Vela 不自建令牌签发。

## 2. 架构不变量

1. **Runtime 从不调用控制面**。样例服务调用控制面 admin 反查接口，不是 runtime。
2. **凭证不进 Actor**：Actor 只发占位请求头，网关替换为真实凭证；Actor JWT 与上游 access token 都
   不出现在 Actor 文件系统、env、prompt、工具结果、日志或快照中。
3. **egress 是精确主机名 allowlist**，禁止通配、禁止扩大端口（`dedicated-actors.md` §6）。
4. **capabilities 诚实**：不新增能力位；MCP bridge 未配置时 runtime 行为与现在完全一致。
5. **模型传参不是身份**：`tenant/agent/aggregate` 只来自 Actor JWT → 控制面反查，或 runtime 的提交
   上下文。
6. **fail-closed**：服务不可达、JWT 无效、反查失败、越权一律返回 error，不降级放行。
7. **不钉住休眠**：外部调用同步、有界超时（默认 5s，上限 60s），超时即返回 error，不阻塞
   `prepare-sleep`。

## 3. 身份：网关注入 Actor JWT + 控制面反查（Q22-1、Q22-2）

Substrate ateapi 原生能力（`ateapipb/ateapi.proto` `HttpsRule`、`CredentialHeader`、`ActorJwtSource`；
ate.dev egress credential injection 指南）：

- EgressPolicy 的 `https` 规则让网关对该主机名做 TLS 拦截；`effects.replaceHeaders` 中的
  `CredentialHeader{header, prefix, actorJwt{audiences, expirationSeconds}}` 让网关在转发时把占位头
  替换为网关现签的 Actor JWT。请求不带该头则不修改。
- Actor JWT：ES256，`iss` = 集群 `ACTOR_JWT_ISSUER`（实验室为 `https://idp.ate-system.svc`，已实测
  OIDC discovery 与 JWKS 可达），`sub=actor/<atespace>/<name>`，`aud` 由规则指定，私有 claim
  `actor.ate.dev={atespace, actorName, actorUID}`。网关在剩余寿命 1/3 时换新，`jti` 不代表单次请求。

样例服务的验证顺序：

1. OIDC discovery 拉 JWKS 验签；校验 `iss`、`exp/nbf`、`aud`（Memory 为 `vela-memory`，OBO 为
   `vela-obo`）。
2. **atespace allowlist**：任意 atespace 都能让网关签发任意 audience，`aud` 不能区分来源；服务必须
   只接受配置的 Vela atespace（如 `vela-runtime`）。
3. 以 `(atespace, actorName, actorUID)` 调控制面新增 admin 接口
   `GET /admin/v1/actor-bindings/lookup?atespace=&name=&uid=`（admin bearer），得到
   `{tenantId, agentId, isolation, aggregateId?, generation?}`；uid 不匹配或无绑定返回 404 → 服务 401。
   结果按 `(name, uid)` 缓存，TTL ≤ 60s。

**诚实边界**：
- 网关对 Actor 内任何进程发往该主机名的请求都会注入 JWT，模型驱动的 bash 也能以本 Actor 身份调用
  样例服务；影响面是**该 Actor 自己的作用域**，且凭证本身不可读、不可带出 Actor。
- `shared` 隔离下一个 Actor 服务一个 Agent 的多个 aggregate，反查只到 `agent` 维度；aggregate 由
  bridge 按提交上下文写入 `X-Vela-Aggregate`，同 Actor 内的 bash 可伪造。需要 aggregate 级硬隔离应
  使用 `dedicated`（反查带 `aggregateId`，服务端忽略请求头）。
- dedicated reset 产生新 generation 的新 Actor，反查仍映射到同一 aggregate，记忆不丢。

## 4. runtime 改动

- **MCP bridge（Q21-3）**：`runtime/` 增加通用 MCP client（Streamable HTTP）。配置（样例阶段 env）
  `VELA_MCP_SERVERS` = JSON 数组 `[{ "name": "memory", "url": "https://memory.<domain>/mcp" }]`，启动时
  严格校验（https、名称 DNS-1123、≤8 个），构造阶段不连网。工具名 `mcp_<server>_<tool>`，`ready()`
  时 `tools/list` 一次并缓存。每次调用带占位头 `Authorization: Bearer vela-placeholder` 与
  `X-Vela-Aggregate`。纳入 `tool-audit`、可被 `VELA_APPROVAL_TOOLS` 列为需审批，结果 ≤256 KiB。
- **信任网关 CA**：TLS 拦截要求 Actor 信任网关 MITM CA。runtime ActorTemplate 增加 `systemInfo`
  卷 `dataSources.trustBundle.names=[egress-mitm.ate.dev, system-roots.ate.dev]`（挂载为
  `/run/ate/egress-trust-bundle/trust-bundle.pem`），env `NODE_EXTRA_CA_CERTS` 指向该文件。这是部署
  模板变更（`runtime/deploy/substrate/README.md`），不改代码。

## 5. 控制面改动与 egress

- **`https` 规则**：`actor.EgressRule` 现只支持 `TlsPassthrough`，`ateapi.protoEgressRules` 拒绝其它
  类型。增加 `Https{hostnames, ports, effects.replaceHeaders[]}`（JSON 名与 proto 一致），支持 `actorJwt` 与
  `tokenExchange`（字段按 proto 原样映射）；profile 校验拒绝未知字段；
  `credentialUri` 本批不开放（凭证提供方按 atespace 授权，不能做租户隔离）。
- **影响面（Q21-2）**：profile `egressRules` 是整个集群共享的；追加规则会让所有 active Actor 按
  `egress_template_hash` 漂移流程 suspend → update → resume 一次。部署时选低峰窗口。
- **admin 反查接口**：见 §3，只读、admin 鉴权、限流，写进 `docs/api-contract.md` admin 部分。

## 6. 本地与实验室跑法

- **本地**：样例服务 `go run`，用测试 ES256 key 起假 OIDC issuer 签 JWT，`curl` 打接口；bridge 用单元
  测试 + 假 MCP server。
- **实验室**：部署服务 → 模板加 trustBundle → profile 追加 `https` 规则（触发漂移）→ runtime 配
  `VELA_MCP_SERVERS` → 用租户 API 提真实请求验证通路、隔离与失效。

**5.4a PoC 结论（2026-12-24，实验室 Substrate v1.1.0）**：

| 前提 | 结果 |
| --- | --- |
| 网关对集群内样例服务注入 `actorJwt` | 成立。`https` 与 `http` 规则的 `effects.replaceHeaders` 都会把占位头换成 Actor JWT；claims 与 §3 一致，用 IdP JWKS 验签通过，篡改后验签失败 |
| 网关回源 TLS 信任样例服务证书 | 默认不成立：回源只信任 envoy 镜像内置的系统根证书，私有 CA 签发的样例服务返回 503；EgressPolicy 没有按规则配置 CA 的字段。按 Q22-4 给 Substrate 部署打补丁后成立（见下） |
| `tokenExchange` 失败时 fail-closed | 成立。端点返回 `400 invalid_target` 时网关回 403，token 端点 TLS 校验失败时回 503，上游都收不到请求；成功时上游只收到换来的 token |

**Substrate 部署补丁（Q22-4）**，由 `runtime/deploy/substrate/` 提供清单与 README：

1. **回源 CA**：以 signer `vela.dev/egress-upstream` 创建 ClusterTrustBundle，用 label
   `vela.dev/egress-upstream=true` 标记，其中一份是系统根证书，每个私有 CA 再各建一份。对
   `atenet-egress` 的 envoy 容器增加 projected 卷，用 `clusterTrustBundle{signerName, labelSelector}`
   合并后挂到 `/run/egress-upstream-ca/ca-bundle.crt`，再把 configmap 中
   `sds-egress-upstream-validation.yaml` 的 `trusted_ca` 指向该文件。bundle 必须包含系统根证书，
   否则所有公网回源都会失败。增删 CA 由文件 SDS 热加载，不需要重启（已实测）。
2. **token 端点 CA**：obo-proxy 如果使用私有 CA，需要创建 ClusterTrustBundle `atenet-token-exchange-ca`
   （Substrate 预留的可选卷）。ext-proc 只在启动时读取它，所以创建或轮换后要重启 `atenet-egress`。
3. 这两项都会修改 Substrate 自身的部署，升级 Substrate 时需要重新应用补丁。

另外实测：`kubectl-ate proxy actor` 在实验室因 router 证书校验失败不可用，PoC 改为让 Actor 自行发起探测。

实验跑法与 `egressRules` 片段、幂等脚本、假 OBO 上游与 runbook 见
`samples/e2e/`（`README.md`、`run-lab-e2e.sh`、`egress-rules.json`）。

## 7. 实现拆分（每个 PR ≤ 500 行）

| 子项 | 内容 |
| --- | --- |
| 5.4a | 控制面 `EgressRule.Https` + `replaceHeaders` 映射与校验；runtime 模板 trustBundle 与 Substrate 部署补丁（Q22-4）清单及文档；PoC 已完成（§6） |
| 5.4b | 控制面 admin `actor-bindings/lookup`；runtime MCP bridge（pi-durable）；单元测试 |
| 5.4c | Memory MCP（已迁到 [vela-apps `apps/memory-mcp`](https://github.com/ai-hermes/vela-apps/tree/main/apps/memory-mcp)，#179）：JWT 验签 + 反查、remember / recall / search / forget、admin 清除、TTL、部署清单；lab 清单 vendored 于 `samples/e2e/memory-mcp/deploy.yaml` |
| 5.4d | `samples/obo-proxy`：RFC 8693 token 端点、provider 注册、client credentials、审计、部署清单 |
| 5.4e | 实验室 e2e 脚本与 runbook；`egressRules` 片段 |

## 8. 决策

| # | 问题 | 结论 |
| --- | --- | --- |
| Q21-1 | 令牌签发与粒度 | **被 Q22-1 取代**（Substrate Volume 无 Secret 类型、Actor 无法单独注入文件，不可行） |
| Q21-2 | 修改集群级 `egressRules` | 允许追加样例相关主机名，接受全集群漂移代价；规则类型由 `tlsPassthrough` 扩展为 `https` |
| Q21-3 | 工具接入方式 | runtime 增加通用 MCP bridge 扩展点；不 fork adapter |
| Q21-4 | OBO 授权粒度 | 只做租户级 client credentials；不做终端用户级授权 |
| Q21-5 | `obo.exchange` | 删除给模型的 exchange 工具；token 只进网关注入的请求头（Q22-3） |
| Q21-6 | 配置路径 | 样例阶段用 env / 部署配置；对齐 v2 §7.3 留作后续 |
| Q21-7 | Memory forget 与 TTL | 模型可 forget + admin 清除；默认 TTL 30 天；recall 结果标注为不可信数据 |
| Q22-1 | 样例服务身份 | 网关注入 Actor JWT，服务 OIDC 验签 + atespace allowlist；Vela 不签令牌 |
| Q22-2 | Actor → tenant/agent/aggregate | 控制面新增 admin 只读反查接口，由样例服务调用 |
| Q22-3 | OBO 形态 | 代理改为 RFC 8693 token exchange 端点，网关 `tokenExchange` 注入上游 token |
| Q22-4 | 网关回源私有 CA | 修改 Substrate 部署：envoy 回源 `trusted_ca` 改为由 ClusterTrustBundle 合并出的 bundle（系统根证书 + 私有 CA）；token 端点 CA 使用 `atenet-token-exchange-ca`（§6） |
