/**
 * VELA-214 — full-verify TCK switch (`TCK_CONFIG_REVISION_VERIFY=1`).
 *
 * The switch is a single explicit opt-in for a full `configRevision:"verify"`
 * run: it maps each spawned built-in adapter to its own `VELA_*_CONFIG_REVISION`
 * variable (never ambient host variables, which stay stripped) and is inherited
 * by child-process restarts. The default run, per-target `env` overrides that
 * explicitly request `echo`, and external targets keep their original behaviour.
 *
 * The suite normally runs without the switch (CI stays on echo). This file
 * toggles the switch itself, so both the opted-in and the default behaviour are
 * covered in the same run.
 */
import assert from "node:assert/strict";
import { createServer } from "node:http";
import test from "node:test";
import { assertCapabilities } from "../lib/checks.mjs";
import { createConfigMount } from "../lib/config-mount.mjs";
import { newAggregate, unique } from "../lib/flow.mjs";
import { CONFIG_REVISION_ENV, configuredTargets, startRuntime } from "../lib/runtime-process.mjs";

const SWITCH = "TCK_CONFIG_REVISION_VERIFY";

/** Set/delete process.env for one test and restore it afterwards. */
function envOverride() {
  const saved = new Map();
  return {
    set(key, value) {
      saved.set(key, [process.env[key], Object.hasOwn(process.env, key)]);
      process.env[key] = value;
    },
    delete(key) {
      saved.set(key, [process.env[key], Object.hasOwn(process.env, key)]);
      delete process.env[key];
    },
    restore() {
      for (const [key, [value, had]] of saved) {
        if (had) process.env[key] = value;
        else delete process.env[key];
      }
    },
  };
}

async function capabilities(runtime) {
  const response = await runtime.client.raw("GET", "/capabilities");
  assert.equal(response.status, 200, response.text);
  return assertCapabilities(response.body, runtime.harness).features;
}

function submission(extra = {}) {
  return {
    requestId: unique("config-switch"),
    aggregateId: newAggregate("configswitch"),
    prompt: "Reply with ok",
    ...extra,
  };
}

/** A minimal external runtime: /health and /capabilities only. */
async function fakeExternalTarget(t) {
  const server = createServer((req, res) => {
    res.setHeader("content-type", "application/json");
    const path = new URL(req.url ?? "/", "http://localhost").pathname;
    if (path === "/health") {
      res.end(JSON.stringify({ state: "ready", harnessId: "external-vela-tck" }));
    } else if (path === "/capabilities") {
      res.end(JSON.stringify({
        protocolVersion: "2",
        harness: "external",
        features: { configRevision: "echo" },
      }));
    } else {
      res.statusCode = 404;
      res.end(JSON.stringify({ error: "not found" }));
    }
  });
  await new Promise((resolve) => server.listen(0, "127.0.0.1", resolve));
  t.after(() => new Promise((resolve) => server.close(resolve)));
  const { port } = server.address();
  return `http://127.0.0.1:${port}`;
}

for (const adapter of configuredTargets()) {
  test(`TCK_CONFIG_REVISION_VERIFY opts ${adapter} into verify and survives restart`, { timeout: 120000 }, async (t) => {
    const env = envOverride();
    t.after(() => env.restore());
    env.set(SWITCH, "1");

    const mount = await createConfigMount(t);
    const revision = await mount.write("rev_switch");
    const runtime = await startRuntime(adapter, { env: { VELA_CONFIG_DIR: mount.dir } });
    t.after(() => runtime.stop());

    assert.equal((await capabilities(runtime)).configRevision, "verify", `${SWITCH}=1 must advertise verify`);

    const accepted = await runtime.client.submit(submission({ config: revision.ref }));
    assert.equal(accepted.status, 202, accepted.text);
    await runtime.client.waitForTerminal(accepted.body.submissionId);

    const missing = await runtime.client.submit(submission({
      config: { revisionId: "rev_absent", digest: `sha256:${"0".repeat(64)}` },
    }));
    assert.equal(missing.status, 409, `verify must reject an unmounted digest: ${missing.text}`);
    assert.deepEqual(missing.body, { error: "config mismatch" });

    // The switch is part of the spawned env, so a fresh child process keeps verifying.
    await runtime.restart();
    assert.equal((await capabilities(runtime)).configRevision, "verify", "restart must keep verify");
    const again = await runtime.client.submit(submission({ config: revision.ref }));
    assert.equal(again.status, 202, again.text);
    await runtime.client.waitForTerminal(again.body.submissionId);
  });

  test(`per-target echo override wins over TCK_CONFIG_REVISION_VERIFY for ${adapter}`, { timeout: 120000 }, async (t) => {
    const env = envOverride();
    t.after(() => env.restore());
    env.set(SWITCH, "1");

    const runtime = await startRuntime(adapter, { env: { [CONFIG_REVISION_ENV[adapter]]: "echo" } });
    t.after(() => runtime.stop());

    assert.equal((await capabilities(runtime)).configRevision, "echo", "explicit echo override must win");

    // Echo semantics: an opaque digest is recorded and echoed without a mount.
    const opaque = { revisionId: "rev_opaque", digest: `opaque-${unique("echo")}` };
    const admitted = await runtime.client.submit(submission({ config: opaque }));
    assert.equal(admitted.status, 202, admitted.text);
    const id = admitted.body.submissionId;
    const record = await runtime.client.waitForTerminal(id);
    assert.deepEqual(record.config, opaque, "echo mode must return the exact config");
  });

  test(`${adapter} default run (no switch) keeps echo`, { timeout: 120000 }, async (t) => {
    const env = envOverride();
    t.after(() => env.restore());
    env.delete(SWITCH);

    const runtime = await startRuntime(adapter);
    t.after(() => runtime.stop());
    assert.equal((await capabilities(runtime)).configRevision, "echo", "default run must stay echo");
  });

  test(`external target keeps echo regardless of TCK_CONFIG_REVISION_VERIFY (${adapter})`, { timeout: 60000 }, async (t) => {
    const env = envOverride();
    t.after(() => env.restore());
    env.set(SWITCH, "1");
    env.set("TCK_TARGET_URL", await fakeExternalTarget(t));
    env.set("TCK_TARGET_TOKEN", "external-token");

    const runtime = await startRuntime(adapter);
    t.after(() => runtime.stop());
    assert.equal(runtime.external, true, "switch must not turn an external target into a spawned one");
    const response = await runtime.client.raw("GET", "/capabilities");
    assert.equal(response.status, 200, response.text);
    assert.equal(response.body.features.configRevision, "echo", "external target env must stay untouched");
  });
}
