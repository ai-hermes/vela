import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { execFileSync } from "node:child_process";
import { setTimeout as delay } from "node:timers/promises";

// Run after npm run migrate and docker build -t vela-runtime:stage1 .
// Creates only a test-owned, automatically removed container; uses the Vela PG.
const name = `vela-runtime-smoke-${randomUUID()}`;
const token = randomUUID();
const docker = (...args) => execFileSync("docker", args, { encoding: "utf8", timeout: 30000 }).trim();
let container;
try {
  container = docker("run", "-d", "--rm", "--name", name,
    "--network", "vela-runtime_default",
    "-p", "127.0.0.1::8787",
    "-e", "VELA_DATABASE_URL=postgresql://vela:local-vela-only@pg:5432/vela",
    "-e", "VELA_SCHEMA=vela",
    "-e", `VELA_API_TOKEN=${token}`,
    "-e", "VELA_HARNESS_ID=container-smoke",
    "-e", "VELA_TENANT_ID=smoke",
    "-e", "VELA_AGENT_ID=container-smoke",
    "vela-runtime:stage1");
  const port = docker("port", container, "8787/tcp").split(":").at(-1);
  const base = `http://127.0.0.1:${port}`;
  const request = async (path, data) => {
    const res = await fetch(base + path, {
      method: data === undefined ? "GET" : "POST",
      headers: { authorization: `Bearer ${token}`, "content-type": "application/json" },
      body: data === undefined ? undefined : JSON.stringify(data),
      signal: AbortSignal.timeout(3000),
    });
    assert.ok(res.ok, `HTTP ${res.status}`);
    return res.json();
  };
  let ready = false;
  for (let n = 0; n < 100; n++) {
    try { await request("/health"); ready = true; break; }
    catch { await delay(100); }
  }
  assert.ok(ready, "Container did not become ready");
  const submitted = await request("/submissions", { requestId: randomUUID(), prompt: "image" });
  let settled;
  for (let n = 0; n < 100; n++) {
    const result = await request(`/submissions/${submitted.submissionId}`);
    if (result.status === "done") { settled = result; break; }
    assert.notEqual(result.status, "unanswered");
    await delay(100);
  }
  assert.ok(settled, "Submission did not complete");
  assert.equal(settled.answerEntry.model[0].content[0].text, "length=5");
  assert.equal(docker("exec", container, "id", "-u"), "1000");
  console.log("PASS: OCI image → isolated PG → model → tool → answer; uid=1000");
} finally {
  if (container) docker("stop", "--time", "10", container);
}
