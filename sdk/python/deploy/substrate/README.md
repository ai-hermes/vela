# Run the stock LangGraph example as a Substrate Actor

Use Substrate v1.1.0 or later and an existing Vela control plane with a
Substrate cluster profile and an Actor credential reference. The
[Substrate setup guide](../../../../runtime/deploy/substrate/README.md) covers
the WorkerPool, atespace permissions, and authenticated ingress. This guide
registers a **shared** Agent through the normal admin API. Use one Actor per
shared Agent.

## Build and publish

From the repository root, set `LANGGRAPH_IMAGE` to a tagged repository in a
registry your Workers can pull from and choose the Linux platform of the
WorkerPool. Record the pushed OCI digest from the build metadata.

```sh
docker buildx build --platform linux/amd64 --push \
  --metadata-file /tmp/vela-langgraph-build.json \
  -f sdk/python/deploy/substrate/Dockerfile -t "$LANGGRAPH_IMAGE" sdk/python
jq -er '."containerimage.digest"' /tmp/vela-langgraph-build.json
```

The image runs `sdk/python/examples/langgraph_server.py` under UID/GID 10001
and installs hash-verified Linux Python 3.12 wheels for amd64 and arm64.
To refresh the lock, resolve `requirements-langgraph.txt` in a clean
environment on the pinned base image and freeze the resolved versions. For
each supported architecture, run `pip install --dry-run --ignore-installed
--no-deps --only-binary=:all: --report report.json -r <pinned-versions>` on
that image. Attach the SHA-256 hashes from each report's
`download_info.archive_info.hashes` to the corresponding pins, then build the
image on both platforms.

The image provides writable
workspace and artifact directories under `/var/lib/vela`. For file-backed
checkpoints across process restarts, configure `VELA_STATE_DIR` on storage
that the Actor can write and that survives those restarts.

### Publish the config placeholder image

The LangGraph and Node ActorTemplates use the same config placeholder image.
From the repository root, set `CONFIG_PLACEHOLDER_IMAGE` to the registry host
and repository path, without a tag or digest. Authenticate Docker to push
there and ensure the workers can pull from that repository. Set
`CONFIG_PLACEHOLDER_PLATFORM` to the WorkerPool's Linux platform, such as
`linux/amd64`.

```sh
metadata=$(mktemp)
docker buildx build --platform "$CONFIG_PLACEHOLDER_PLATFORM" --provenance=false \
  --build-arg SOURCE_DATE_EPOCH=0 --output type=image,push=true,oci-mediatypes=true \
  --metadata-file "$metadata" -t "$CONFIG_PLACEHOLDER_IMAGE:empty" - \
  < runtime/deploy/substrate/Dockerfile.config-placeholder &&
  CONFIG_PLACEHOLDER_IMAGE_DIGEST=$(jq -er '."containerimage.digest"' "$metadata") &&
  printf '%s@%s\n' "$CONFIG_PLACEHOLDER_IMAGE" "$CONFIG_PLACEHOLDER_IMAGE_DIGEST" &&
  rm -f "$metadata"
```

The image contains an empty `revisions/` directory, so the
`/run/vela/config` mount initially has no revisions.

## Start a pre-provisioned Actor

Copy [`actor-template.json`](actor-template.json) to an operator-only file
outside the checkout with mode `0600`. In that copy, set the atespace and
WorkerPool selector to match your installation, give the template a unique
name, and set the `image` to the repository with the pushed `@sha256:…` digest.
Replace `<CONFIG_PLACEHOLDER_IMAGE>@<CONFIG_PLACEHOLDER_IMAGE_DIGEST>` in the
`vela-config` volume's `image.reference` with the reference printed above.
Later config switches reuse the `/run/vela/config` mount.
Set `VELA_API_TOKEN` to the runtime bearer token (at least 16 characters)
resolved by the control plane's `credentialRef`. Set `VELA_LLM_BASE_URL` to
your OpenAI-compatible HTTPS API base URL, for example
`https://model.example.com/v1`, along with `VELA_LLM_MODEL` and
`VELA_LLM_API_KEY`. Substrate v1.1.0 stores template environment values as
literals. Keep the rendered file and the template contents private.

For the environment fallback, set `VELA_TENANT_ID` and `VELA_AGENT_ID` in the
template serving only that tenant and Agent. When registering a new Agent,
use the UUID returned by registration to render the identity-configured
template and repoint the same Actor before sending tool traffic if it has the
same volume layout. Legacy Actors without a compatible config volume remain on
their original templates in echo mode.

If multiple dedicated Agents use the same adapter template, omit both
`VELA_TENANT_ID` and `VELA_AGENT_ID`. LangGraph uses the identity persisted
at first admission when the control plane sends `tenantId` and `agentId`,
including after a restart. With no stored pair, LangGraph uses the
environment fallback. If either variable is missing or blank, the startup
event `tool_idempotency_disabled` applies to that fallback path.
With file storage (`VELA_STATE_DIR`), LangGraph advertises
`features.submissionIdentity: true`. In-memory storage reports `false`. See
[v2 §7.5](../../../../docs/runtime-protocol-v2.md#75-submission-identity).

The template projects `atespace`, `actor-name`, and `actor-uid` into `/run/ate`.
`VELA_HARNESS_PREFIX` combines with the atespace and Actor name to form the
runtime's harness ID. Set a cluster-specific prefix if you run multiple
clusters.
Actor mode accepts Substrate's headerless `GET /readyz` wakeup probe. The
control plane observes identity through authenticated `GET /health?controlPlane=1`
and checks the `langgraph` label through authenticated `GET /capabilities`.
Use Substrate's restricted Actor ingress for this listener.

Prepare a model egress policy with an exact hostname and port before the first
resume. For public-CA HTTPS passthrough, replace `model.example.com` in the
example below with the hostname from `VELA_LLM_BASE_URL`. The trust bundle
mounted by the template also supports gateway-terminated HTTPS when the
operator configures that egress rule and its upstream trust. The Actor uses
its local filesystem for workspace and artifacts. It needs only model egress
and receives no control-plane credentials.

```sh
ate() { kubectl-ate --context "$KUBE_CONTEXT" --token-file "$ATE_TOKEN_FILE" "$@"; }

ate create actor-template -f "$PRIVATE_ACTOR_TEMPLATE"
ate create actor "$ACTOR_NAME" -a "$ATESPACE" --template "$ACTOR_TEMPLATE_NAME"
ate create egress-policy "$ACTOR_NAME" -a "$ATESPACE" -f - <<'JSON'
{"rules":[{"tlsPassthrough":{"hostnames":["model.example.com"],"ports":{"numbers":[443]}}}]}
JSON
ate resume actor "$ACTOR_NAME" -a "$ATESPACE"
ate get actor "$ACTOR_NAME" -a "$ATESPACE"  # wait for ACTOR_STATE_RUNNING
```

## Register the Agent

Set `BASE` to your control-plane URL, `TENANT_ID` to an existing tenant,
`CLUSTER_ID` to the profile for this Actor, and `CREDENTIAL_REF` to the
credential reference matching the runtime token. Supply `ADMIN_TOKEN`
privately.

```sh
jq -cn --arg actor "$ACTOR_NAME" --arg cluster "$CLUSTER_ID" \
  --arg space "$ATESPACE" --arg cred "$CREDENTIAL_REF" '
    {name:$actor,actorName:$actor,clusterId:$cluster,atespace:$space,
     credentialRef:$cred,isolationPolicy:"shared",harnessAdapter:"langgraph"}' |
  curl --fail-with-body -sS -X POST "$BASE/admin/v1/tenants/$TENANT_ID/agents" \
    -H "Authorization: Bearer $ADMIN_TOKEN" -H 'Content-Type: application/json' --data-binary @-
```

Expect HTTP `201` with `agent.harnessAdapter: "langgraph"` and
`binding.actorUid` matching the Substrate Actor UID. Registration binds that
UID. Use a fresh Actor name for a fresh Agent, or update the template of the
existing Actor to keep its binding.

The [D1–D3 lab runner](../../../../samples/e2e/D1-D3-RUNBOOK.md) can perform
this registration and verify a tenant artifact download.
