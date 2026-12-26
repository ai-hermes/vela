# D1-D3 lab evidence

Validated on `vela-01` with context `kind-substrate`, cluster profile
`d1-d3-lab`, and tenant `vela-e2e`. The runs used selected steps rather than one
all-in-one invocation. Runtime commit was `268e071`.

| Runtime image | Digest |
| --- | --- |
| `localhost:5001/vela/vela-runtime` (pi-durable and openai-agents) | `sha256:89cc06cae30e0f73591c3390076d5e2f3935cd633ad44e11c3ae148cca91a8c3` |
| `localhost:5001/vela/vela-runtime-langgraph` | `sha256:b429db567e6cc709b05681564564392b371e3bff57981062fad57c12c01c9e1c` |

LangGraph used immutable clone template `d1-d3-langgraph-artifacts-268e071`
and shared Actor `e2e-probe-langgraph-artifacts`. Its lab-only Python launcher
wraps `sdk/python/vela_langgraph_adapter` and adds Substrate identity from the
mounted system info. This is evidence for that launcher plus the adapter. The
stock `examples/langgraph_server.py` does not expose the identity required by
`actor.Client.Inspect`.

## Passing checks

| Check | Observed evidence |
| --- | --- |
| RPM 429, Retry-After, idempotent replay | Second submit returned `429` with `quota:"rpm"` and `Retry-After: 60`. Replay returned the original request with `created:false`. |
| Child quota rejection | Parent request `65fd5f5a-b8aa-4e00-9be7-5fcdfb36d835` contained `call_agent` error text with `quota_exceeded`. No child request was created. |
| Token ledger | Ledger increased by exactly 266 tokens, equal to reported `usage[]`. Tenant/admin views agreed, and the daily limit returned `429` with `quota:"daily_tokens"` and a valid Retry-After. |
| Sleeping Actor snapshot | Request `6c073392-d6e7-4d78-81eb-bb90d819ea83` served identical `source:"snapshot"` tool pages before and after aggregate suspension. The binding stayed `suspended`. |
| Callback receiver | Signed HTTPS `/test` returned `ok:true`. The `request.completed` delivery was `delivered`. |
| pi-durable artifact | Request `942406a1-350d-4bf2-8d97-f427d512a173`, artifact `8084c252-0c1d-4900-ae12-fb016fa9b153`. Import, filters, metadata, download size, SHA-256, and Content-Type passed. |
| openai-agents artifact | Request `0d5ded6d-be2a-41e7-992e-315a7487253f`, artifact `4b72e24c-6dbe-4974-8f3a-09bcfa43b4f5`. The same assertions passed. |
| LangGraph artifact | Request `c11bfb0d-f991-4a67-9bea-e90f23e1d346`, artifact `79c3cba1-5c01-44e2-a029-b90becea1c7e`. The same assertions passed. |
| Callback and SSE payloads | Both terminal payloads for request `942406a1-350d-4bf2-8d97-f427d512a173` carried the same `vela-artifact://` ref as the request detail. |
| Child artifact injection | Parent `034254c5-4035-4cbf-af05-2fdd427cb029` contained child request `90efc79b-93aa-4185-adb2-8508b8acbdc1`'s artifact ref in its `call_agent` result. The parent's own `producedArtifacts` remained empty. |

The first LangGraph attempt (`61efb5bb-89c6-4df8-9e58-f718cb3da0dd`) failed
with `OpenAIConnectionError` because the new fixture Actor had no egress policy.
Creating the existing two baseline rules for PostgreSQL and the Agent Gateway
on that Actor resolved the failure, and the passing request above was then run. No
template or control-plane setting was changed by the runner.

## Local validation

```sh
bash -n samples/e2e/run-d1-d3-e2e.sh
samples/e2e/run-d1-d3-e2e.sh --self-test
samples/e2e/run-d1-d3-e2e.sh --dry-run  # exit 5, no lab mutation
```
