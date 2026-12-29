#!/usr/bin/env bash
set -euo pipefail

metadata="$(mktemp -d)"
container=""
cleanup() {
  local status=$?
  if [[ -n "$container" ]]; then
    if ((status != 0)); then docker logs "$container"; fi
    docker rm -f "$container" >/dev/null
  fi
  rm -rf "$metadata"
}
trap cleanup EXIT

chmod 755 "$metadata"
printf '%s\n' smoke-space >"$metadata/atespace"
printf '%s\n' smoke-actor >"$metadata/actor-name"
printf '%s\n' smoke-uid >"$metadata/actor-uid"
chmod 644 "$metadata"/*
container="$(docker run --detach --network none \
  --mount "type=bind,src=$metadata,dst=/run/ate,readonly" \
  -e VELA_ACTOR_METADATA_DIR=/run/ate \
  -e VELA_HARNESS_PREFIX=smoke \
  -e VELA_API_TOKEN=langgraph-ci-smoke-token \
  -e VELA_TENANT_ID=smoke \
  -e VELA_AGENT_ID=langgraph-smoke \
  -e VELA_LLM_BASE_URL=http://127.0.0.1:9000/v1 \
  -e VELA_LLM_MODEL=smoke-model \
  -e VELA_LLM_API_KEY=smoke-key "$1")"

docker exec -i "$container" python3 - <<'PY'
import json
import os
import time
from urllib.error import URLError
from urllib.request import Request, urlopen

base = "http://127.0.0.1:8787"
for _ in range(60):
    try:
        with urlopen(base + "/readyz", timeout=2) as response:
            ready = json.load(response)
        break
    except URLError:
        time.sleep(0.5)
else:
    raise RuntimeError("LangGraph Actor did not become ready")

assert ready["state"] == "ready", ready
assert ready["harnessId"] == "smoke:smoke-space/smoke-actor", ready
assert ready["identity"] == {"atespace": "smoke-space", "name": "smoke-actor", "uid": "smoke-uid"}, ready
request = Request(base + "/capabilities", headers={"Authorization": "Bearer " + os.environ["VELA_API_TOKEN"]})
with urlopen(request, timeout=2) as response:
    capabilities = json.load(response)
assert capabilities["harness"] == "langgraph" and capabilities["features"]["artifacts"], capabilities
assert os.getuid() == os.getgid() == 10001
PY
