# Vela

[![CI](https://github.com/ai-hermes/vela/actions/workflows/ci.yml/badge.svg)](https://github.com/ai-hermes/vela/actions/workflows/ci.yml)

Enterprise-grade, high-availability managed Agent runtime: durable execution on
`pi-durable`, Substrate Actors, and a Gin control plane.

New to Vela? Start with the getting-started guide
([English](docs/getting-started.md) / [中文](docs/getting-started.zh-CN.md)): it walks
from preparing an Actor to integrating an application through the tenant API.

## Repository layout

| Directory | Description |
|---|---|
| [`control-plane/`](control-plane/README.md) | Gin BFF / control plane (Go): tenant authentication, Agent registry and routing, PostgreSQL outbox, Redis Streams dispatch and reconciliation |
| [`runtime/`](runtime/README.md) | Agent runtime (TypeScript): `pi-durable` Harness + `pg-storage` inside a Substrate Actor, shared external PostgreSQL, calling AgentGateway through `pi-ai` |
| [`console/`](console/README.md) | Platform operator console (Vite + React): operating and debugging the control plane for the platform team |
| [`sdk/python/`](sdk/python/README.md) | Python SDK for building Vela Runtime Protocol v1/v2 adapters (standard library only) |

`console/` is the platform operator and debugging frontend. The end-user Agent workspace,
[Studio](https://github.com/ai-hermes/vela-apps/tree/main/studio), is maintained in
[vela-apps](https://github.com/ai-hermes/vela-apps) and connects to the same control-plane API.
Detailed docs and deployment manifests for the core modules live in their respective directories.

## Reference samples

Design docs for the two batch 5.4 reference samples (external services, not core
platform guarantees): [overview](docs/reference-samples.md),
[Memory MCP](docs/reference-samples-memory-mcp.md) (moved to
[ai-hermes/vela-apps](https://github.com/ai-hermes/vela-apps); platform contract in
[docs/mcp-service-contract.md](docs/mcp-service-contract.md)),
[Credential/OBO Proxy](docs/reference-samples-credential-obo-proxy.md).

## Local quick start

Runtime (requires Node 24.10+ and Docker Compose):

```bash
cd runtime
npm ci --ignore-scripts
npm run pg:up
npm run build
npm run migrate
VELA_API_TOKEN=local-demo-token-change-me VELA_HARNESS_ID=demo-agent npm start
```

Control plane:

```bash
cd control-plane
go test ./...
docker compose up -d --wait
```

## License

Vela is licensed under the [Apache License, Version 2.0](LICENSE). See [NOTICE](NOTICE).
