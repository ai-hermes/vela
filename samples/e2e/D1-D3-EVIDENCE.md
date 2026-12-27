# D1-D3 lab evidence

A single `--apply` run on December 27, 2026 (UTC) passed all 12 steps and
exited `0`. Run `20261227-035410-d6a1aaeb` used `vela-01`, context
`kind-substrate`, cluster profile `d1-d3-lab`, and operator-supplied revision `268e071`.
The lab runner matched the script in commit `3a49d7e0cbbc4e36fe125c27acae849330160453`
(SHA-256 `0bccc3c8a74600dbf4969e1394435bddccd6fcbac7f8d7dc3749ad945ba68dbc`).
The callback receiver source and manifest also matched the branch. See the
[sanitized evidence JSON](D1-D3-EVIDENCE.json) for request IDs and measurements.
Its historical `runtimeCommit` field records the supplied revision. The run
captured no image digests to corroborate that revision.

LangGraph ran with `LANGGRAPH_LAB=1`, using the lab-only Substrate identity
launcher and shared Actor `e2e-probe-langgraph-artifacts` on template
`d1-d3-langgraph-artifacts-268e071`. The stock example registration gap is
tracked in [issue #159](https://github.com/ai-hermes/vela/issues/159).

## Runner summary

```text
==> --- summary ---
  preflight              PASS
  bootstrap              PASS
  quota-429              PASS
  quota-child            PASS
  quota-ledger           PASS
  snapshot               PASS
  callback-receiver      PASS
  artifacts-pi           PASS
  artifacts-openai       PASS
  artifacts-langgraph    PASS
  callback-sse           PASS
  artifact-child         PASS
==> all selected steps passed
```

## External lab wrapper output

The lab wrapper captured the runner's exit status and reported its own
post-run restoration checks.

```text
Lab restoration verified=1 workerpool=3 baseline=ACTOR_STATE_RUNNING probe=ACTOR_STATE_SUSPENDED
Runner exit=0
```

Post-run checks found nine run-owned bindings in `retired`, three ready
WorkerPool replicas, and all fixture probes back in `ACTOR_STATE_SUSPENDED`.
The lab wrapper verified that `runtime-1` remained running on its original pod
and that the control-plane configuration matched its pre-run state. The
pre-existing callback TLS Secret remained, and the run-owned receiver resources
were removed.
