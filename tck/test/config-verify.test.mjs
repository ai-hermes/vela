import assert from "node:assert/strict";
import { appendFile, readFile, rm, writeFile } from "node:fs/promises";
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
const EMPTY_CONFIG_DIGEST = "sha256:44136fa355b3678a1146ad16f7e8649e94fb4fc21fe77e8310c060f61caaff8a";

function submission(config) {
  return {
    requestId: unique("config-verify"),
    aggregateId: newAggregate("configverify"),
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

test("config mount uses §7.3.1 layout, RFC 8785 bytes and a matching manifest", async (t) => {
  const mount = await createConfigMount(t);
  const empty = await mount.write("rev_empty");
  assert.equal(empty.ref.digest, EMPTY_CONFIG_DIGEST);
  const config = await mount.write("rev_unicode", {
    prompt: "你好",
    metadata: { 2: true, 10: [1e-7, "值"] },
  });
  const bytes = Buffer.from('{"metadata":{"10":[1e-7,"值"],"2":true},"prompt":"你好"}');
  const digest = configDigest(bytes);
  const dir = join(mount.dir, "revisions", `sha256-${digest.slice(7)}`);
  assert.deepEqual(await readFile(join(dir, "config.json")), bytes);
  assert.deepEqual(config.ref, { revisionId: "rev_unicode", digest });
  assert.deepEqual(JSON.parse(await readFile(join(dir, "manifest.json"), "utf8")), {
    schemaVersion: 1,
    configDigest: digest,
    skills: [],
  });
});

for (const adapter of configuredTargets()) {
  test(`config verify admissions [${adapter}]`, { timeout: 120000 }, async (t) => {
    const mount = await createConfigMount(t);
    const verifyEnv = VERIFY_ENV[adapter];
    const runtime = await startRuntime(adapter, {
      env: {
        VELA_CONFIG_DIR: mount.dir,
        VELA_DURABLE_PENDING: "1",
        ...(verifyEnv ? { [verifyEnv]: "verify" } : {}),
      },
    });
    const { client, mock } = runtime;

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

      if (!runtime.external) {
        await t.test("verify without a config reference accepts an empty placeholder mount", async () => {
          const id = await assertAccepted(client, submission());
          await client.waitForTerminal(id);
        });
      }
      const original = await mount.write("rev_tck");

      await t.test("new admissions echo the digest under independent revision IDs", async () => {
        const firstId = await assertAccepted(client, submission(original.ref));
        const secondId = await assertAccepted(client, submission({
          ...original.ref, revisionId: "rev_same_bytes",
        }));
        assert.notEqual(secondId, firstId);
        await client.waitForTerminal(firstId);
        await client.waitForTerminal(secondId);
      });

      await t.test("malformed digests return 400 and leave requestId available", async () => {
        const request = submission(original.ref);
        for (const digest of [
          original.ref.digest.slice(0, -1),
          `sha256:${original.ref.digest.slice(7).toUpperCase()}`,
          original.ref.digest + "\n",
          original.ref.digest.slice(7),
        ]) {
          await assertConfigError(
            client, { ...request, config: { ...original.ref, digest } }, 400, "invalid config",
          );
        }
        await client.waitForTerminal(await assertAccepted(client, request));
      });

      await t.test("a valid digest for an absent revision returns 409", async () => {
        const request = submission(original.ref);
        const absent = {
          revisionId: "rev_absent",
          digest: configDigest(JSON.stringify({ prompt: unique("absent-revision") })),
        };
        await assertConfigError(client, { ...request, config: absent }, 409, "config mismatch");
        await client.waitForTerminal(await assertAccepted(client, request));
      });

      await t.test("corrupt JSON and byte differences return 409", async (sub) => {
        if (runtime.external) {
          sub.skip("requires write access to the runtime's fixture mount");
          return;
        }
        const corrupt = await mount.writeBytes("rev_corrupt", '{"prompt":');
        await assertConfigError(client, submission(corrupt.ref), 409, "config mismatch");

        const bytes = await readFile(original.configPath);
        try {
          // The parsed value stays the same, but the SHA-256 of the file changes.
          await appendFile(original.configPath, "\n");
          await assertConfigError(client, submission(original.ref), 409, "config mismatch");
        } finally {
          await writeFile(original.configPath, bytes);
        }
      });

      await t.test("followUp submissions inherit the addressed submission's config", async (sub) => {
        if (!["followUp", "steer+followUp"].includes(features.inputInjection)) {
          sub.skip("runtime does not advertise followUp input");
          return;
        }
        if (runtime.external) {
          sub.skip("requires a scripted model to hold the addressed submission in flight");
          return;
        }
        for (const config of [original.ref, undefined]) {
          const firstCall = mock.calls.length + 1;
          const response = Promise.withResolvers();
          mock.setScript([() => response.promise, { text: "followUp done" }]);
          let targetId;
          let childId;
          try {
            targetId = await assertAccepted(client, submission(config));
            await mock.waitForCalls(firstCall);
            const accepted = await client.raw("POST", `/submissions/${targetId}/input`, {
              body: {
                idempotencyKey: unique("config-followup"),
                kind: "message",
                payload: { text: "Follow up", mode: "followUp" },
              },
            });
            assert.equal(accepted.status, 202, accepted.text);
            assert.equal(accepted.body.submissionId, targetId);
            assert.equal(accepted.body.accepted, true);
            childId = accepted.body.createdSubmissionId;
            assert.ok(Number.isSafeInteger(childId) && childId > 0 && childId !== targetId, accepted.text);
          } finally {
            response.resolve({ text: "target done" });
          }
          await client.waitForTerminal(targetId);
          const child = await client.waitForTerminal(childId);
          assert.deepEqual(child.config, config);
          assert.equal(Object.hasOwn(child, "config"), config !== undefined);
        }
      });

      await t.test("duplicate requestId survives a mount switch and old revision removal", async (sub) => {
        if (runtime.external) {
          sub.skip("requires write access to the runtime's fixture mount");
          return;
        }
        const request = submission(original.ref);
        const id = await assertAccepted(client, request);
        await client.waitForTerminal(id);
        const replacement = await mount.write("rev_replacement", { prompt: "配置已切换" });
        await client.waitForTerminal(await assertAccepted(client, submission(replacement.ref)));
        await rm(original.revisionDir, { recursive: true });
        await assertConfigError(client, submission(original.ref), 409, "config mismatch");

        for (const config of [original.ref, replacement.ref]) {
          const replay = await client.submit({ ...request, config });
          assert.equal(replay.status, 202, replay.text);
          assert.equal(replay.body.submissionId, id);
        }
        const retained = await client.status(id);
        assert.equal(retained.status, 200, retained.text);
        assert.deepEqual(retained.body.config, original.ref);
      });
    } finally {
      await runtime.stop();
    }
  });
}
