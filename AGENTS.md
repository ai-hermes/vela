# AGENTS.md

Guidance for coding agents (and humans) working in this repository.

## Layout

| Path | What | Language |
| --- | --- | --- |
| `control-plane/` | Tenant API, registry, actor lifecycle (PG + Redis Streams + Substrate mTLS) | Go 1.23 |
| `runtime/` | Runtime HTTP envelope + `HarnessAdapter` implementations (`pi-durable`, `openai-agents`) | TypeScript (Node 24) |
| `sdk/python/` | Python runtime SDK + LangGraph `HarnessAdapter` (optional pinned LangGraph deps) | Python 3.10+ |
| `console/` | Operator console | TypeScript / Vite |
| `studio/` | Official reference implementation of a multi-user end-user Agent app on Vela (how to build an app on the control plane: OIDC, BFF ownership, real artifacts/tools) | TypeScript / Vite |
| `docs/` | Contracts and design docs | Markdown |

## Source of truth

- **Specs win over code and over your own judgement.** Runtime wire contract: `docs/runtime-protocol.md`
  (v1, frozen) and `docs/runtime-protocol-v2.md` (v2 RC). Tenant API: `docs/api-contract.md`.
- If a task conflicts with a spec, or the spec is ambiguous, **stop and report the conflict** in your
  PR / reply instead of picking an interpretation.
- Architecture invariants (do not violate):
  - The runtime never calls the control plane. Sub-agent calls, HITL and event waits are expressed as
    `pendingInputs` and resumed via `POST /submissions/:id/input` (v2 §4).
  - v1 endpoints, fields, status codes and semantics are frozen. v2 changes are additive only.
  - Capabilities declare **measured** behaviour, not roadmap. Unimplemented = `false` / absent.

## Validation commands

Run the commands for every module you touched before declaring a task done.

**runtime** (tests need PostgreSQL; `npm run pg:up` starts one via Docker Compose):

```sh
cd runtime
npm ci --ignore-scripts
npm run build && npm run typecheck
npm run migrate          # once per fresh database
npm test                 # builds first (pretest), then tsx --test
```

**control-plane**:

```sh
cd control-plane
test -z "$(gofmt -l .)" || gofmt -l .
go build ./... && go vet ./...
go test -race -count=1 ./...
go test -race -count=1 -tags=integration ./integration   # needs PostgreSQL + Redis
```

**sdk/python** (standard-library SDK + optional LangGraph adapter):

```sh
cd sdk/python
python3 -m compileall -q vela_runtime_sdk vela_langgraph_adapter
python3 -m unittest discover -s tests -v

# LangGraph adapter tests/TCK need the pinned optional deps (use a venv):
python3 -m venv .venv && . .venv/bin/activate
python3 -m pip install -r requirements-langgraph.txt
python3 -m unittest discover -s tests -v
cd ../..
TCK_ADAPTERS=langgraph TCK_PYTHON=<venv-python> node --test --test-concurrency=1 tck/test/*.test.mjs
```

**console** / **studio**:

```sh
cd console && npm ci && npm run build && npm run typecheck && npm test
cd studio  && npm ci && npm run typecheck && npm run build && npm test
```

CI (`.github/workflows/ci.yml`) runs exactly these; keep them green. Jobs are scoped by changed paths:
only modules with non-Markdown changes run (`tck/` counts as runtime); Markdown-only changes run nothing;
editing `ci.yml` or a manual run runs everything.

## Do not touch without explicit instruction

- Sandbox / security baselines: `runtime/src/safe-env.ts`, `runtime/src/bash-limits.ts`,
  `runtime/src/workspace-boundary.ts`, auth, rate limiting, `TrustedProxies`, CSRF, egress policy.
- Existing DB migrations (`control-plane/migrations/`, `studio/server/migrations/`, runtime
  `src/migrate.ts`): add new ones instead of editing old ones.
- `control-plane/deploy/`, cluster configuration, kubeconfig, credentials of any kind.
- Files outside the scope your task lists.

## Change conventions

- Keep PRs small and single-purpose (aim for ≤ 500 changed lines). No drive-by refactors.
- Add focused tests for behaviour you add or fix; do not weaken or delete existing assertions to make
  tests pass.
- Go: `gofmt`; errors wrapped with context. TypeScript: strict mode, ESM (`.js` import suffixes).
- Comments only where intent is non-obvious.
- Git commits: do **not** add `Co-authored-by` trailers.
- In the PR description list which spec sections (e.g. "v2 §3.1") are implemented and which are not.
