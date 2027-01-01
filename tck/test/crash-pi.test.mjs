import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { readFile, readdir } from "node:fs/promises";
import { createRequire } from "node:module";
import { basename, join } from "node:path";
import test from "node:test";
import { setTimeout as delay } from "node:timers/promises";
import { callId, contents, crashEnvironment, filename } from "../fixtures/crash-pi.mjs";
import { assertAnswerContains } from "../lib/checks.mjs";
import { createCrashProbe } from "../lib/crash.mjs";
import { newAggregate, toolMessagesText, unique } from "../lib/flow.mjs";
import { configuredTargets, DEFAULT_DATABASE_URL, startRuntime } from "../lib/runtime-process.mjs";

const skip = process.env.TCK_TARGET_URL?.trim() ? "requires a local runtime"
  : !configuredTargets().includes("pi-durable") && "Pi target not selected";
const toolCall = { id: callId, name: "write", arguments: { path: filename, content: contents } };
const answer = "observed the original tool result slot";
const rejectReason = "change already visible";

const cases = [
  { cut: "model", atKill: [1, 0, 0], afterRestart: [3, 1, 1] },
  { cut: "tool", atKill: [1, 1, 0], afterRestart: [2, 2, 1], decision: "approve" },
  { cut: "mutation", atKill: [1, 1, 1], afterRestart: [2, 1, 1], decision: "reject" },
  { cut: "committed", atKill: [1, 1, 1], afterRestart: [2, 1, 1] },
];

function assertCounts(probe, [model, tool, mutation], phase) {
  assert.deepEqual(probe.counts(), { model, tool, mutation }, phase);
}

async function waitForLeaseExpiry(db, runtime) {
  const deadline = Date.now() + 35000;
  while (Date.now() < deadline) {
    const { rows: [lease] } = await db.query(
      `SELECT expires_at <= clock_timestamp() AS expired FROM "${runtime.schema}".durable_leases WHERE harness_id = $1`,
      [runtime.harnessId],
    );
    assert.ok(lease, "killed Pi process held a durable lease");
    if (lease.expired) return;
    await delay(250);
  }
  assert.fail("Pi writer lease did not expire after SIGKILL");
}

for (const { cut, atKill, afterRestart, decision } of cases) {
  test(`Pi SIGKILL at ${cut} and restart in place`, { skip, timeout: 90000 }, async (t) => {
    const require = createRequire(new URL("../../runtime/package.json", import.meta.url));
    const { Pool } = require("pg");
    const databaseUrl = process.env.TCK_DATABASE_URL?.trim() || DEFAULT_DATABASE_URL;
    const db = new Pool({ connectionString: databaseUrl, connectionTimeoutMillis: 5000, statement_timeout: 5000 });
    // Always own this schema so cleanup never drops a caller-provided TCK_SCHEMA.
    const schema = `tck_crash_${randomUUID().replaceAll("-", "")}`;
    const probe = await createCrashProbe(cut);
    let runtime;
    t.after(async () => {
      try {
        await runtime?.stop();
      } finally {
        try {
          await probe.close();
          await db.query(`DROP SCHEMA IF EXISTS "${schema}" CASCADE`);
        } finally {
          await db.end();
        }
      }
    });

    runtime = await startRuntime("pi-durable", {
      schema,
      databaseUrl,
      env: { ...crashEnvironment(probe), VELA_TOOL_AUDIT_ENABLED: "1" },
      script: probe.model((call) => {
        if (!toolMessagesText(call)) return { toolCalls: [toolCall] };
        return { text: answer };
      }),
    });
    const submitted = await runtime.client.submit({
      requestId: unique("crash"), aggregateId: newAggregate("crash"), prompt: "Write the test marker.",
    });
    assert.equal(submitted.status, 202, submitted.text);
    const { submissionId } = submitted.body;
    const epoch = runtime.health.epoch;
    const killedChild = runtime.child;
    await probe.killAtCut(runtime).catch((error) => {
      throw new Error(`${error.message}\n${runtime.stderr()}`, { cause: error });
    });
    assertCounts(probe, atKill, "independent counts at crash");

    const executions = async () => (await db.query(
      `SELECT call_id, conversation_id, submission_id, settled_at, outcome, recovery_attempts
       FROM "${schema}".tool_executions WHERE harness_id = $1`,
      [runtime.harnessId],
    )).rows;
    const rowsAtKill = await executions();
    assert.deepEqual(rowsAtKill.map((row) => row.call_id), cut === "model" ? [] : [callId]);
    if (cut !== "model") {
      const [row] = rowsAtKill;
      assert.equal(row.submission_id, String(submissionId));
      assert.equal(row.recovery_attempts, 0);
      if (cut === "committed") {
        assert.ok(row.settled_at);
        assert.equal(row.outcome.kind, "returned");
        assert.match(row.outcome.result.output[0].text, /Successfully wrote to /);
      } else {
        assert.equal(row.settled_at, null);
        assert.equal(row.outcome, null);
      }
    }
    const markers = (await readdir(runtime.workspaceRoot, { recursive: true })).filter((path) => basename(path) === filename);
    assert.deepEqual(markers, atKill[2] ? [join(rowsAtKill[0].conversation_id, filename)] : []);
    if (atKill[2]) assert.equal(await readFile(join(runtime.workspaceRoot, markers[0]), "utf8"), contents);

    await waitForLeaseExpiry(db, runtime);
    await runtime.restart();
    assert.notEqual(runtime.child, killedChild);
    assert.ok(runtime.health.epoch > epoch);
    const { client } = runtime;
    const journalPath = `/submissions/${submissionId}/tool-audit`;
    const auditPage = async () => {
      const response = await client.raw("GET", journalPath);
      assert.equal(response.status, 200, response.text);
      return response.body;
    };
    if (decision) {
      const { pendingInputs } = await client.waitForPending(submissionId);
      assert.deepEqual(pendingInputs.map(({ id, kind, callId }) => ({ id, kind, callId })), [
        { id: `tr_${callId}`, kind: "tool_recovery", callId },
      ]);
      assertCounts(probe, atKill, "waiting for recovery decision before any replay");
      const parked = await auditPage();
      assert.deepEqual([parked.events, parked.highWatermark, parked.finalSeq], [[], "0", null]);
      const response = await client.raw("POST", `/submissions/${submissionId}/input`, {
        body: {
          idempotencyKey: unique(decision), target: pendingInputs[0].id, kind: decision,
          payload: decision === "reject" ? { reason: rejectReason } : {},
        },
      });
      assert.equal(response.status, 202, response.text);
      assert.equal(response.body.accepted, true);
    }

    const done = await client.waitForTerminal(submissionId);
    assert.equal(done.submissionId, submissionId);
    assert.equal(done.status, "done", JSON.stringify(done));
    assertAnswerContains(done, answer);
    const settled = await auditPage();
    assert.equal(settled.finalSeq, "1");
    assert.deepEqual(settled.events.map(({ seq, name, result }) => [seq, name, result]),
      [["1", "write", decision === "reject" ? "failure" : "success"]]);
    const result = runtime.mock.calls.at(-1).body.messages.filter((message) => message.role === "tool");
    assert.deepEqual(result.map((message) => message.tool_call_id), [callId]);
    assert.match(toolMessagesText({ body: { messages: result } }),
      decision === "reject" ? /rejected: change already visible/ : /Successfully wrote to .*crash-marker\.txt/);
    const rows = await executions();
    assert.deepEqual(rows.map((row) => row.call_id), [callId]);
    assert.ok(rows[0].settled_at);
    assert.equal(rows[0].recovery_attempts, decision === "approve" ? 1 : 0);
    assert.equal(await readFile(join(runtime.workspaceRoot, rows[0].conversation_id, filename), "utf8"), contents);
    assertCounts(probe, afterRestart, "independent counts across both processes");
  });
}
