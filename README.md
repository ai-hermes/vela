# Vela

[![CI](https://github.com/ai-hermes/vela/actions/workflows/ci.yml/badge.svg)](https://github.com/ai-hermes/vela/actions/workflows/ci.yml)

Enterprise-grade, high-availability managed Agent runtime: durable execution on
`pi-durable`, Substrate Actors, and a Gin control plane.

## Repository layout

| Directory | Description |
|---|---|
| [`control-plane/`](control-plane/README.md) | Gin BFF / control plane (Go): tenant authentication, Agent registry and routing, PostgreSQL outbox, Redis Streams dispatch and reconciliation |
| [`runtime/`](runtime/README.md) | Agent runtime (TypeScript): `pi-durable` Harness + `pg-storage` inside a Substrate Actor, shared external PostgreSQL, calling AgentGateway through `pi-ai` |

Both modules build and deploy independently. Detailed docs, verification
records, and deployment manifests live in each directory (`README.md`,
`SUBSTRATE.md`, `VERIFICATION.md`, and `deploy/`).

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
