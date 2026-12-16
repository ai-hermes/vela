#!/usr/bin/env python3
"""Real, non-production registry acceptance on kind-substrate.

Requires the three Vela Actors to exist. Creates test registry records/requests;
revokes temporary tenant keys before exiting. Prints only non-secret evidence.
"""
import base64
import contextlib
import http.client
import json
import subprocess
import time
import urllib.error
import urllib.request
import uuid

K = ["kubectl", "--context", "kind-substrate", "-n", "vela-control-plane"]
ATE = ["/root/workspace/substrate-b5c09f0-r1/bin/kubectl-ate", "--context", "kind-substrate"]
BASE = "http://127.0.0.1:18089"


def command(args, payload=None):
    result = subprocess.run(args, input=payload, stdout=subprocess.PIPE, stderr=subprocess.PIPE, timeout=60)
    if result.returncode:
        raise RuntimeError("command failed: " + " ".join(args[:3]))
    return result.stdout


def api(method, path, token, body=None, expected=(200,)):
    raw = None if body is None else json.dumps(body).encode()
    request = urllib.request.Request(BASE + path, data=raw, method=method,
                                     headers={"Authorization": "Bearer " + token, "Content-Type": "application/json"})
    try:
        response = urllib.request.urlopen(request, timeout=40)
    except urllib.error.HTTPError as error:
        response = error
    with response:
        content = response.read()
        if response.status not in expected:
            raise RuntimeError(f"{method} {path}: HTTP {response.status}, expected {expected}")
        return json.loads(content) if content else None


@contextlib.contextmanager
def forwards():
    processes = []
    try:
        for namespace, service, port, target in [
            ("vela-control-plane", "control-plane", 18089, 8080),
            ("ate-system", "atenet-router", 18090, 8081),
        ]:
            p = subprocess.Popen(["kubectl", "--context", "kind-substrate", "-n", namespace,
                                  "port-forward", "service/" + service, f"{port}:{target}", "--address=127.0.0.1"],
                                 stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
            processes.append(p)
        deadline = time.monotonic() + 20
        while time.monotonic() < deadline:
            if any(p.poll() is not None for p in processes):
                raise RuntimeError("test port-forward failed; ports may already be in use")
            try:
                with urllib.request.urlopen(BASE + "/healthz", timeout=1) as res:
                    if res.status == 200:
                        break
            except OSError:
                time.sleep(0.2)
        else:
            raise RuntimeError("test API forward did not become ready")
        yield
    finally:
        for p in processes:
            p.terminate()
        for p in processes:
            p.wait(timeout=10)


def actor_api(name, method, path, token):
    conn = http.client.HTTPConnection("127.0.0.1", 18090, timeout=30)
    conn.set_tunnel(name, 8787, headers={"ate-target-actor": "vela-runtime/" + name})
    try:
        conn.request(method, path, body=b"{}" if method == "POST" else None,
                     headers={"Authorization": "Bearer " + token, "Content-Type": "application/json"})
        res = conn.getresponse()
        raw = res.read()
        if res.status != 200:
            raise RuntimeError("Actor lifecycle call failed: HTTP " + str(res.status))
        return json.loads(raw)
    finally:
        conn.close()


def actor_state(name):
    # Use table output; do not dump full runtime configuration.
    text = command(ATE + ["get", "actors", name, "-a", "vela-runtime"]).decode()
    for state in ("SUSPENDED", "RUNNING", "RESUMING", "SUSPENDING"):
        if "ACTOR_STATE_" + state in text:
            return state
    return "UNKNOWN"


def done(token, request_id):
    deadline = time.monotonic() + 70
    while time.monotonic() < deadline:
        result = api("GET", "/v1/requests/" + request_id, token)["request"]
        if result["status"] == "completed":
            return result
        if result["status"] == "failed":
            raise RuntimeError("Actor execution failed")
        time.sleep(0.3)
    raise RuntimeError(f"request {request_id} did not complete; last status={result['status']}")


def answer(request):
    return "".join(item["text"] for message in request["result"]["answerEntry"]["model"]
                   for item in message["content"] if item["type"] == "text")


def registered(admin, tenant, name):
    path = "/admin/v1/tenants/" + tenant + "/agents"
    for item in api("GET", path, admin)["agents"]:
        if item["agent"]["name"] == name:
            assert item["binding"]["actorName"] == name
            return item
    return api("POST", path, admin, {
        "name": name, "clusterId": "substrate", "atespace": "vela-runtime",
        "actorName": name, "credentialRef": "vela", "isDefault": False,
    }, (201,))


def main():
    values = json.loads(command(K + ["get", "secret", "control-plane-secrets", "-o", "json"]))["data"]
    admin, vela, actor_token = [base64.b64decode(values[key]).decode() for key in ("admin-token", "api-token", "actor-token")]
    evidence = {"cluster": "kind-substrate", "requests": []}
    with forwards():
        # Confirm all preexisting Vela request IDs remain accessible through old API.
        ids = command(K + ["exec", "deploy/postgres", "--", "psql", "-U", "vela", "-d", "vela", "-Atc",
                           "SELECT id FROM vela.agent_requests WHERE tenant_id='vela' ORDER BY created_at LIMIT 10"]).decode().split()
        for old_id in ids:
            api("GET", "/v1/requests/" + old_id, vela)
        evidence["legacyRequestsReadable"] = len(ids)
        api("POST", "/admin/v1/tenants", admin, {"id": "routing-validation"}, (201, 409))
        key = api("POST", "/admin/v1/tenants/routing-validation/api-keys", admin, expected=(201,))
        request_key = "registry-" + uuid.uuid4().hex
        try:
            a = registered(admin, "vela", "runtime-1")
            b = registered(admin, "vela", "runtime-routing-2")
            c = registered(admin, "routing-validation", "runtime-routing-3")
            for item, token, prompt in ((a, vela, "alpha"), (b, vela, "你好🙂"), (c, key["key"], "separate-tenant")):
                agent_id = item["agent"]["id"]
                path = "/v1/agents/" + agent_id + "/requests"
                payload = {"requestId": request_key, "prompt": prompt}
                created = api("POST", path, token, payload, (202,))
                result = done(token, created["request"]["id"])
                assert result["agentId"] == agent_id
                assert result["harnessId"] == item["binding"]["harnessId"]
                assert answer(result) == "length=" + str(len(prompt))
                retry = api("POST", path, token, payload, (202,))
                assert not retry["created"] and retry["request"]["id"] == result["id"]
                api("POST", path, token, {"requestId": request_key, "prompt": "changed"}, (409,))
                evidence["requests"].append({"agent": item["agent"]["name"], "tenant": item["agent"]["tenantId"],
                                             "id": result["id"], "submissionId": result["actorSubmissionId"], "answer": answer(result)})
                if token == vela:
                    api("GET", "/v1/requests/" + result["id"], key["key"], expected=(404,))
                    api("GET", "/v1/requests/" + result["id"] + "/events", key["key"], expected=(404,))
                    api("POST", path, key["key"], {"prompt": "forbidden"}, (404,))
            api("GET", "/admin/v1/tenants/vela/agents", key["key"], expected=(401,))
            api("GET", "/v1/agents", admin, expected=(401,))
            api("POST", "/v1/requests", key["key"], {"prompt": "no default"}, (409,))
            old_style = api("POST", "/v1/requests", vela, {"requestId": request_key + "-legacy", "prompt": "legacy"}, (202,))
            assert old_style["request"]["agentId"] == a["agent"]["id"]
            old_done = done(vela, old_style["request"]["id"])
            with urllib.request.urlopen(urllib.request.Request(BASE + "/v1/requests/" + old_done["id"] + "/events",
                                                               headers={"Authorization": "Bearer " + vela}), timeout=10) as response:
                assert b'"status":"completed"' in response.read()
            evidence["legacyPostAndSSE"] = True
            admin_agent = "/admin/v1/tenants/vela/agents/" + b["agent"]["id"]
            api("PATCH", admin_agent, admin, {"enabled": False})
            try:
                api("POST", "/v1/agents/" + b["agent"]["id"] + "/requests", vela, {"prompt": "blocked"}, (409,))
                retry = api("POST", "/v1/agents/" + b["agent"]["id"] + "/requests", vela,
                            {"requestId": request_key, "prompt": "你好🙂"}, (202,))
                assert not retry["created"]
            finally:
                api("PATCH", admin_agent, admin, {"enabled": True})
            evidence["tenantIsolationAndIdempotency"] = True
            evidence["disabledAgentRejectsNewButAllowsRetry"] = True
            before = actor_api("runtime-routing-2", "GET", "/readyz", actor_token)
            actor_api("runtime-routing-2", "POST", "/prepare-sleep", actor_token)
            command(ATE + ["suspend", "actor", "runtime-routing-2", "-a", "vela-runtime"])
            deadline = time.monotonic() + 45
            while actor_state("runtime-routing-2") != "SUSPENDED":
                if time.monotonic() > deadline:
                    raise RuntimeError("test Actor did not suspend")
                time.sleep(0.5)
            # Exercise the other tenant while B remains suspended.
            other = api("POST", "/v1/agents/" + c["agent"]["id"] + "/requests", key["key"],
                        {"requestId": request_key + "-other", "prompt": "still-working"}, (202,))
            done(key["key"], other["request"]["id"])
            assert actor_state("runtime-routing-2") == "SUSPENDED"
            wake = api("POST", "/v1/agents/" + b["agent"]["id"] + "/requests", vela,
                       {"requestId": request_key + "-wake", "prompt": "wake"}, (202,))
            wake_done = done(vela, wake["request"]["id"])
            after = actor_api("runtime-routing-2", "GET", "/readyz", actor_token)
            assert after["identity"]["uid"] == before["identity"]["uid"]
            assert after["epoch"] > before["epoch"]
            assert answer(wake_done) == "length=4"
            evidence["suspendResume"] = {"actor": "runtime-routing-2", "beforeEpoch": before["epoch"],
                                        "afterEpoch": after["epoch"], "requestId": wake_done["id"],
                                        "otherTenantUnaffected": True}
        finally:
            api("DELETE", "/admin/v1/tenants/routing-validation/api-keys/" + key["id"], admin, expected=(204,))
        api("GET", "/v1/agents", key["key"], expected=(401,))
        evidence["temporaryTenantKeyRevoked"] = True
        pending = command(K + ["exec", "deploy/redis", "--", "redis-cli", "--raw", "XPENDING", "vela:requests", "vela-dispatchers"]).decode().splitlines()
        assert pending and pending[0] == "0"
        evidence["redisPending"] = 0
        latest = json.loads(command(K + ["exec", "deploy/redis", "--", "redis-cli", "--json",
                                         "XREVRANGE", "vela:requests", "+", "-", "COUNT", "1"]))
        assert len(latest) == 1
        fields = latest[0][1][::2]
        assert set(fields) == {"outbox_id", "aggregate_id", "event_type"}
        evidence["redisLocatorOnly"] = True
    print(json.dumps(evidence, indent=2, ensure_ascii=False))


if __name__ == "__main__":
    main()
