import assert from "node:assert/strict";
import { chmod, mkdir, open, writeFile } from "node:fs/promises";
import { constants } from "node:fs";
import { join } from "node:path";
import { test } from "node:test";
import { assertCapabilities } from "../lib/checks.mjs";
import { configDigest, createConfigMount } from "../lib/config-mount.mjs";
import { newAggregate, unique } from "../lib/flow.mjs";
import { configuredTargets, startRuntime } from "../lib/runtime-process.mjs";

// The bundled adapters opt in to verify for this test.
const VERIFY_ENV = {
  "pi-durable": "VELA_PI_CONFIG_REVISION",
  "openai-agents": "VELA_OPENAI_CONFIG_REVISION",
  langgraph: "VELA_LANGGRAPH_CONFIG_REVISION",
};

function submission(config) {
  return {
    requestId: unique("config-unreadable"),
    aggregateId: newAggregate("configunreadable"),
    prompt: "Reply with ok",
    ...(config === undefined ? {} : { config }),
  };
}

async function assertAccepted(client, request) {
  const admitted = await client.submit(request);
  assert.equal(admitted.status, 202, `${request.config?.digest ?? "no config"}: ${admitted.text}`);
  assert.equal(admitted.body.requestId, request.requestId);
  const id = admitted.body.submissionId;
  assert.ok(Number.isSafeInteger(id) && id > 0, admitted.text);
  const record = await client.status(id);
  assert.equal(record.status, 200, record.text);
  assert.deepEqual(record.body.config, request.config);
  return id;
}

async function assertConfigError(client, request, status, error) {
  const rejected = await client.submit(request);
  assert.equal(rejected.status, status, `${request.config.digest}: ${rejected.text}`);
  assert.deepEqual(rejected.body, { error });
  const readiness = await client.raw("GET", "/readyz");
  assert.equal(readiness.status, 200, readiness.text);
  assert.equal(readiness.body.state, "ready", readiness.text);
}

/**
 * Make `configPath` mode 000 and prove the file is genuinely unreadable to this
 * user before returning true. Running as root (or with DAC overrides) bypasses
 * permission bits, so the caller must not claim an EACCES trigger that did not
 * actually happen — the runtime child shares our uid, so the probe is the truth.
 */
async function proveUnreadable(configPath) {
  await chmod(configPath, 0o000);
  try {
    const handle = await open(configPath, constants.O_RDONLY);
    await handle.close();
  } catch (error) {
    assert.ok(["EACCES", "EPERM"].includes(error?.code), `unexpected open error: ${error?.code}`);
    return true;
  }
  return false;
}

/** Materialize a §7.3.1 revision under an arbitrary config directory. */
async function writeRevision(configDir, revisionId, bytes) {
  const digest = configDigest(bytes);
  const revisionDir = join(configDir, "revisions", digest.replace(":", "-"));
  await mkdir(revisionDir, { recursive: true });
  await writeFile(join(revisionDir, "config.json"), bytes);
  await writeFile(join(revisionDir, "manifest.json"), JSON.stringify({
    schemaVersion: 1,
    configDigest: digest,
    skills: [],
  }));
  return { ref: { revisionId, digest }, revisionDir, configPath: join(revisionDir, "config.json") };
}

for (const adapter of configuredTargets()) {
  test(`config unreadable file and missing config dir reject admissions but keep /readyz ready [${adapter}]`, { timeout: 180000 }, async (t) => {
    const mount = await createConfigMount(t);
    const verifyEnv = VERIFY_ENV[adapter];
    const runtime = await startRuntime(adapter, {
      env: {
        VELA_CONFIG_DIR: mount.dir,
        ...(verifyEnv ? { [verifyEnv]: "verify" } : {}),
      },
    });
    const { client } = runtime;

    try {
      const caps = await client.raw("GET", "/capabilities");
      assert.equal(caps.status, 200, caps.text);
      const { features } = assertCapabilities(caps.body, runtime.harness);
      if (!runtime.external && verifyEnv) {
        assert.equal(features.configRevision, "verify", `${verifyEnv}=verify must be advertised`);
      } else if (features.configRevision !== "verify") {
        t.skip("runtime does not advertise configRevision: verify");
        return;
      }

      await t.test("a genuinely unreadable config file returns 409 and /readyz stays ready; fixing permissions admits a retry", async (sub) => {
        if (runtime.external) {
          sub.skip("requires write access to the runtime's fixture mount");
          return;
        }
        const original = await mount.write("rev_unreadable");
        const unreadable = await proveUnreadable(original.configPath);
        if (!unreadable) {
          sub.skip("chmod 000 did not make the file unreadable (running as root?); refusing to claim an EACCES trigger");
          return;
        }
        const request = submission(original.ref);
        await assertConfigError(client, request, 409, "config mismatch");

        // Fix the read condition; the same requestId (never admitted) is accepted.
        await chmod(original.configPath, 0o600);
        const id = await assertAccepted(client, request);
        await client.waitForTerminal(id);
      });

      await t.test("a config directory missing at startup keeps /readyz ready; admissions 409 until the revision is provisioned", async (sub) => {
        if (runtime.external) {
          sub.skip("requires a configurable VELA_CONFIG_DIR");
          return;
        }
        // Point the runtime at a directory that does not exist at startup.
        const missingDir = join(mount.dir, "not-provisioned");
        const second = await startRuntime(adapter, {
          env: {
            VELA_CONFIG_DIR: missingDir,
            ...(verifyEnv ? { [verifyEnv]: "verify" } : {}),
          },
        });
        try {
          const readiness = await second.client.raw("GET", "/readyz");
          assert.equal(readiness.status, 200, readiness.text);
          assert.equal(readiness.body.state, "ready", readiness.text);

          const bytes = Buffer.from('{"prompt":"provisioned later"}');
          const digest = configDigest(bytes);
          const request = submission({ revisionId: "rev_late", digest });
          await assertConfigError(second.client, request, 409, "config mismatch");

          await writeRevision(missingDir, "rev_late", bytes);
          const id = await assertAccepted(second.client, request);
          await second.client.waitForTerminal(id);
        } finally {
          await second.stop();
        }
      });
    } finally {
      await runtime.stop();
    }
  });
}
