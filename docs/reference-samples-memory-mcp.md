# Reference sample：Memory MCP（已迁出）

Memory MCP 的应用代码、设计说明、独立 CI 和镜像发布已迁到
[ai-hermes/vela-apps](https://github.com/ai-hermes/vela-apps) 的 `apps/memory-mcp/`（[#179](https://github.com/ai-hermes/vela/issues/179)）。

- 应用与设计说明（原本页 §1–§8，含 §7 实验室验收）：
  [vela-apps `apps/memory-mcp/docs/reference-samples-memory-mcp.md`](https://github.com/ai-hermes/vela-apps/blob/main/apps/memory-mcp/docs/reference-samples-memory-mcp.md)
  · [README](https://github.com/ai-hermes/vela-apps/blob/main/apps/memory-mcp/README.md)
- Vela 平台侧契约（MCP bridge、身份反查、egress 与 CA、迁出清单）：[`docs/mcp-service-contract.md`](mcp-service-contract.md)
- lab e2e 使用的固定版本清单：[`samples/e2e/memory-mcp/deploy.yaml`](../samples/e2e/memory-mcp/deploy.yaml)，runbook 见
  [`samples/e2e/README.md`](../samples/e2e/README.md)
