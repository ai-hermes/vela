/** Runtime Protocol v2 §12. Drive the same HTTP checks against the reference and live targets. */
import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { once } from "node:events";
import { writeFile } from "node:fs/promises";
import { join } from "node:path";
import { test } from "node:test";
import { setTimeout as delay } from "node:timers/promises";
import { assertAnswerContains, assertErrorResponse, toolOutputText } from "../lib/checks.mjs";
import { fetchTools, newAggregate, toolMessagesText, unique } from "../lib/flow.mjs";
import { configuredTargets, startRuntime } from "../lib/runtime-process.mjs";
import { startAuditReference } from "../lib/tool-audit-helper.mjs";

const PARK = { VELA_DURABLE_PENDING: "1", VELA_APPROVAL_TOOLS: "bash" };
const ACK_MISMATCH = "tool audit journal mismatch";
const HIGH_WATERMARK = "tool audit sequence exceeds high watermark";
const UNKNOWN_ID = 999999999;
const auditPath = (id) => `/submissions/${id}/tool-audit`;
const get = (client, id, query = "", options) => client.raw("GET", auditPath(id) + query, options);
const ack = (client, id, journalId, through, options) =>
  client.raw("POST", `${auditPath(id)}/ack`, { body: { journalId, through }, ...options });
const state = (client, action) => client.raw("POST", `/${action}`, { body: {} });
const turn = (name, id, args) => ({ toolCalls: [{ id: `call_audit_${id}`, name, arguments: args }] });
const bash = (id, command = "printf '%s-%s' vela audit") => turn("bash", id, { command });
const ANSWER = { text: "tool audit fixture complete" };

function body(response, status = 200) {
  assert.equal(response.status, status, response.text);
  return response.body;
}

function count(value) {
  assert.equal(typeof value, "string");
  assert.match(value, /^(0|[1-9]\d*)$/);
  assert.ok(BigInt(value) <= 9223372036854775807n, `int64 overflow: ${value}`);
  return BigInt(value);
}

async function page(client, id, query) {
  const result = body(await get(client, id, query));
  assert.match(result.journalId, /^[a-f\d]{8}(?:-[a-f\d]{4}){3}-[a-f\d]{12}$/i);
  for (const key of ["highWatermark", "writeFailures", "capacity", "retained", "droppedCount"]) count(result[key]);
  assert.ok(count(result.retained) <= count(result.capacity));
  if (result.finalSeq !== null) assert.equal(result.finalSeq, result.highWatermark);
  if (result.droppedSinceSeq === null) assert.equal(result.droppedCount, "0");
  else assert.ok(count(result.droppedSinceSeq) > 0n && count(result.droppedCount) > 0n);
  assert.ok(Array.isArray(result.events));
  return result;
}

async function untilPage(client, id, predicate, query) {
  const deadline = Date.now() + 10000;
  let last;
  do {
    const response = await get(client, id, query);
    if (response.status !== 503) {
      last = body(response);
      if (predicate(last)) return last;
    }
    await delay(40);
  } while (Date.now() < deadline);
  assert.fail(`journal did not reach expected state: ${JSON.stringify(last)}`);
}

async function submit(client) {
  const { submissionId } = body(await client.submit({
    requestId: unique("audit"), aggregateId: newAggregate("audit"), prompt: "Reply with exactly: ok",
  }), 202);
  assert.ok(Number.isSafeInteger(submissionId) && submissionId > 0);
  return submissionId;
}

function eventMatches(events, seq, tool) {
  assert.equal(events.length, 1, `expected one journal event at sequence ${seq}`);
  assert.ok(tool, `missing v1 tool record for sequence ${seq}`);
  const [event] = events;
  const result = { blocked: "denied", done: tool.isError ? "failure" : "success" }[tool.status] ?? "failure";
  assert.ok(["done", "blocked", "error", "aborted", "interrupted", "unavailable"].includes(tool.status));
  assert.ok(event.endedAt === null || Number.isSafeInteger(event.endedAt));
  assert.match(event.callId, /^call_[a-f0-9]{64}$/);
  assert.notEqual(event.callId, tool.callId);
  assert.deepEqual(event, { seq, callId: event.callId, name: tool.name, endedAt: tool.endedAt, status: tool.status, result });
}

async function authAndValidation(client, id, journalId) {
  for (const options of [{ auth: false }, { auth: false, headers: { authorization: "Bearer wrong" } }]) {
    assertErrorResponse(await get(client, id, "", options), 401, "journal GET auth");
    assertErrorResponse(await ack(client, id, journalId, "0", options), 401, "journal ACK auth");
  }
  assertErrorResponse(await get(client, UNKNOWN_ID), 404, "unknown journal GET submission");
  assertErrorResponse(await ack(client, UNKNOWN_ID, journalId, "0"), 404, "unknown journal ACK submission");
  for (const query of ["?after=-1", "?after=9223372036854775808", "?limit=0", "?limit=201"]) {
    assertErrorResponse(await get(client, id, query), 400, query);
  }
  for (const input of [{ journalId }, { journalId, through: 0 }, { journalId, through: "0", extra: true }]) {
    const response = await client.raw("POST", `${auditPath(id)}/ack`, { body: input });
    assertErrorResponse(response, 400, "strict journal ACK body");
  }
}

async function pagination({ client, mock }) {
  mock.setScript([bash("first"), bash("second", "exit 7"), ANSWER]);
  const id = await submit(client);
  assert.equal((await client.waitForTerminal(id)).status, "done");
  await untilPage(client, id, (value) => value.finalSeq !== null);
  const first = await page(client, id, "?limit=1");
  const second = await page(client, id, "?after=1&limit=1");
  const tools = await fetchTools(client, id);
  assert.equal(first.finalSeq, "2");
  assert.equal(first.droppedSinceSeq, null);
  eventMatches(first.events, "1", tools.find((tool) => tool.callId === "call_audit_first" && tool.name === "bash"));
  eventMatches(second.events, "2", tools.find((tool) => tool.callId === "call_audit_second" && tool.name === "bash"));
  assert.equal(first.events[0].result, "success");
  assert.equal(second.events[0].result, "failure");
  assert.notEqual(first.events[0].callId, second.events[0].callId);
  assert.equal(second.journalId, first.journalId);
  assert.equal(second.finalSeq, first.finalSeq);
  assert.deepEqual(await page(client, id, "?after=0&limit=1"), first);
  const { journalId } = first;
  await authAndValidation(client, id, journalId);
  const exceeds = { error: HIGH_WATERMARK, journalId, highWatermark: "2" };
  assert.deepEqual(body(await get(client, id, "?after=3"), 409), exceeds);
  assert.deepEqual(body(await ack(client, id, journalId, "3"), 409), exceeds);
  assert.deepEqual(body(await ack(client, id, randomUUID(), "1"), 409), { error: ACK_MISMATCH, journalId });
  mock.setScript([ANSWER]);
  const otherId = await submit(client);
  await client.waitForTerminal(otherId);
  const other = await page(client, otherId);
  assert.notEqual(other.journalId, journalId);
  assert.deepEqual(body(await ack(client, otherId, journalId, "0"), 409), {
    error: ACK_MISMATCH, journalId: other.journalId,
  });
  for (const through of ["1", "1", "0"]) {
    assert.deepEqual(body(await ack(client, id, journalId, through)), { ackedThrough: "1" });
  }
  assert.deepEqual(body(await get(client, id, "?after=0"), 409), { error: "tool audit cursor was compacted" });
  const remaining = await page(client, id, "?after=1&limit=1");
  assert.deepEqual(remaining.events, second.events);
  assert.equal(remaining.finalSeq, "2");
  assert.equal(remaining.journalId, journalId);
}

async function park({ client, mock, workspaceRoot }) {
  await writeFile(join(workspaceRoot, "audit.txt"), "vela-audit");
  const firstTurn = Promise.withResolvers();
  const nextTurn = Promise.withResolvers();
  mock.setScript([() => firstTurn.promise, () => nextTurn.promise, ANSWER]);
  const id = await submit(client);
  try {
    await mock.waitForCalls(1);
    const empty = await page(client, id);
    assert.deepEqual([empty.highWatermark, empty.events, empty.finalSeq], ["0", [], null]);
    assertErrorResponse(await state(client, "prepare-sleep"), 409, "runtime running");
    firstTurn.resolve(turn("read", "read", { path: "audit.txt" }));
    await mock.waitForCalls(2);
    await untilPage(client, id, (value) => value.highWatermark === "1" && count(value.writeFailures) >= 1n);
    const settled = await page(client, id);
    assert.equal(settled.finalSeq, null);
    eventMatches(settled.events, "1", (await fetchTools(client, id)).find((tool) => tool.name === "read"));
    nextTurn.resolve(bash("approval"));
    const parked = await client.waitForPending(id);
    assert.ok(["queued", "placed"].includes(parked.status));
    assert.equal(parked.state, "interrupted");
    assert.equal(parked.pendingInputs[0].kind, "tool_approval");
    assert.equal(parked.pendingInputs[0].callId, "call_audit_approval");
    assert.deepEqual(await page(client, id), settled, "parked tool must not allocate a sequence");
    assert.equal(body(await state(client, "prepare-sleep")).state, "sleeping");
    return { id, pending: parked.pendingInputs[0], settled };
  } finally {
    firstTurn.resolve(ANSWER);
    nextTurn.resolve(ANSWER);
  }
}

async function approve(client, id, pending) {
  body(await client.raw("POST", `/submissions/${id}/input`, {
    body: { idempotencyKey: unique("audit-approve"), kind: "approve", target: pending.id, payload: {} },
  }), 202);
}

async function sleepAndRetry(runtime) {
  const { id, pending, settled } = await park(runtime);
  assert.equal(settled.writeFailures, "1", "injected write failed once and was retried");
  await runtime.restart();
  const { client } = runtime;
  assert.equal(body(await state(client, "wake")).state, "ready");
  assert.deepEqual((await client.waitForPending(id)).pendingInputs, [pending]);
  assert.deepEqual(await page(client, id, "?after=0"), settled);
  assert.deepEqual(body(await ack(client, id, settled.journalId, "1")), { ackedThrough: "1" });
  await approve(client, id, pending);
  assert.equal((await client.waitForTerminal(id)).status, "done");
  await untilPage(client, id, (value) => value.finalSeq !== null, "?after=1");
  const final = await page(client, id, "?after=1");
  assert.equal(final.journalId, settled.journalId);
  assert.equal(final.finalSeq, "2", "recovery must not reappend the acknowledged tool");
  assert.ok(count(final.writeFailures) >= count(settled.writeFailures));
  eventMatches(final.events, "2", (await fetchTools(client, id)).find((tool) => tool.name === "bash"));
}

async function capacity({ client, mock }) {
  const secondTurn = Promise.withResolvers();
  const thirdTurn = Promise.withResolvers();
  mock.setScript([bash("cap1"), () => secondTurn.promise, () => thirdTurn.promise, ANSWER]);
  const id = await submit(client);
  try {
    await untilPage(client, id, (value) => value.highWatermark === "1");
    const first = await page(client, id);
    assert.deepEqual([first.capacity, first.retained, first.events[0]?.seq], ["1", "1", "1"]);
    secondTurn.resolve(bash("cap2"));
    await untilPage(client, id, (value) => value.highWatermark === "2");
    const gap = await page(client, id, "?after=1&limit=1");
    assert.deepEqual([gap.events, gap.droppedSinceSeq, gap.droppedCount], [[], "2", "1"]);
    assert.deepEqual((await page(client, id, "?limit=1")).droppedSinceSeq, "2");
    assert.equal(gap.writeFailures, first.writeFailures);
    assert.equal(gap.journalId, first.journalId);
    assert.deepEqual(body(await ack(client, id, first.journalId, "2")), { ackedThrough: "2" });
    thirdTurn.resolve(bash("cap3"));
    assert.equal((await client.waitForTerminal(id)).status, "done");
    await untilPage(client, id, (value) => value.finalSeq !== null, "?after=2");
    const tail = await page(client, id, "?after=2");
    assert.deepEqual([tail.events.length, tail.finalSeq, tail.droppedCount, tail.journalId], [1, "3", "0", first.journalId]);
    const tools = await fetchTools(client, id);
    assert.equal(tools.find((tool) => tool.callId === "call_audit_cap2")?.status, "done");
    eventMatches(tail.events, "3", tools.find((tool) => tool.callId === "call_audit_cap3"));
    assert.deepEqual(body(await get(client, id, "?after=0"), 409), { error: "tool audit cursor was compacted" });
  } finally {
    secondTurn.resolve(ANSWER);
    thirdTurn.resolve(ANSWER);
  }
}

async function crashBeforeFlush(start) {
  const leaseMs = 1500;
  const runtime = await start({
    env: { ...PARK, VELA_LEASE_MS: String(leaseMs), VELA_TEST_AUDIT_FAULT: "fail_next_write" },
  });
  try {
    const { id, settled, pending } = await park(runtime);
    assert.equal(settled.writeFailures, "1");
    await runtime.restart({ env: { VELA_TEST_AUDIT_FAULT: "crash_before_failure_flush" } });
    runtime.mock.setScript([ANSWER]);
    body(await state(runtime.client, "wake"));
    const exited = once(runtime.child, "exit", { signal: AbortSignal.timeout(15000) });
    const input = approve(runtime.client, id, pending).catch((error) => {
      // The process may exit before the admitted input's HTTP response is sent.
      if (error.cause?.cause?.code !== "UND_ERR_SOCKET") throw error;
    });
    const [[code, signal]] = await Promise.all([exited, input]);
    assert.ok(signal || (code !== null && code !== 0), "fault must terminate the process");
    if (runtime.adapter === "pi-durable") await delay(leaseMs);
    await runtime.restart({ env: { VELA_TEST_AUDIT_FAULT: undefined } });
    runtime.mock.setScript([ANSWER]);
    body(await state(runtime.client, "wake"));
    const after = await page(runtime.client, id, "?limit=1");
    assert.equal(after.journalId, settled.journalId);
    assert.equal(after.writeFailures, settled.writeFailures, "only the durable failure count survives");
    assert.deepEqual(after.events, settled.events);
  } finally {
    await runtime.stop();
  }
}

async function compatibility({ client, mock, external }, features) {
  mock.setScript([bash("compat"), ANSWER]);
  const id = await submit(client);
  const done = await client.waitForTerminal(id);
  assert.equal(done.status, "done");
  const stream = await client.stream(id);
  assert.equal(stream.status, 200, stream.raw);
  assert.match(stream.contentType, /text\/event-stream/);
  assert.equal(stream.ended, true);
  assert.ok(stream.events.some((event) => event.event === "progress" && event.data.submissionId === id));
  const tools = await fetchTools(client, id);
  if (!external) {
    assertAnswerContains(done, ANSWER.text, "v1 tool submission answer");
    assert.match(toolMessagesText(mock.calls.at(-1)), /vela-audit/);
    if (features.toolCallHistory) {
      const tool = tools.find((entry) => entry.callId === "call_audit_compat");
      assert.equal(tool?.status, "done");
      if (["history", "live+history"].includes(features.toolCallOutput)) {
        assert.match(toolOutputText(tool), /vela-audit/);
      }
    }
  }
  if (features.cancel) {
    assert.deepEqual(body(await state(client, `submissions/${id}/cancel`)), {
      submissionId: id, cancel: { state: "settled" },
    });
  }
  return id;
}

async function withRuntime(start, env, run) {
  const runtime = await start({ env });
  try {
    assert.equal(body(await runtime.client.raw("GET", "/capabilities")).features.toolAuditJournal, true);
    await run(runtime);
  } finally {
    await runtime.stop();
  }
}

async function journalScenarios(t, start) {
  await t.test("pages, safe projection, auth and conflicts", () => withRuntime(start, {}, pagination));
  await t.test("approval park, process restart, replay and failed write retry", () =>
    withRuntime(start, { ...PARK, VELA_TEST_AUDIT_FAULT: "fail_next_write" }, sleepAndRetry));
  await t.test("capacity gap, ACK reclamation and compacted cursor", () =>
    withRuntime(start, { VELA_TEST_AUDIT_JOURNAL_CAP: "1" }, capacity));
  await t.test("crash before failure count flush", () => crashBeforeFlush(start));
}

test("tool audit journal — HTTP reference self-check", { timeout: 120000 }, async (t) => {
  await journalScenarios(t, startAuditReference);
  await t.test("permanent journal gap after readable prefix", () => withRuntime(startAuditReference, {}, async (runtime) => {
    const { client, mock } = runtime;
    mock.setScript([bash("gap"), ANSWER]);
    const id = await submit(client);
    await client.waitForTerminal(id);
    runtime.markGap(id);
    const prefix = await page(client, id);
    assert.equal(prefix.events.length, 1);
    assert.deepEqual(body(await get(client, id, "?after=1"), 409), {
      error: "tool audit journal gap", journalId: prefix.journalId, writeFailures: prefix.writeFailures,
    });
  }));
});

for (const adapter of configuredTargets()) {
  test(`TCK tool audit journal — ${adapter}`, { timeout: 180000 }, async (t) => {
    const start = (options = {}) => startRuntime(adapter, {
      ...options,
      env: { ...options.env, VELA_TOOL_AUDIT_ENABLED: "1" },
    });
    const runtime = await start();
    let supported;
    try {
      const { client, external } = runtime;
      const { features } = body(await client.raw("GET", "/capabilities"));
      assert.ok([undefined, false, true].includes(features.toolAuditJournal));
      let id;
      await t.test("v1 tools, SSE and advertised cancel stay usable", async () => {
        id = await compatibility(runtime, features);
      });
      supported = features.toolAuditJournal === true;
      if (!external && ["pi-durable", "openai-agents"].includes(adapter)) {
        assert.equal(supported, true, "enabled built-in runtime must advertise the journal");
      }
      if (!supported) {
        await t.test("§12 tool audit endpoints", { skip: "target does not advertise toolAuditJournal" }, () => {});
      } else if (external) {
        await t.test("§12 auth and validation", async () => {
          const { journalId } = await page(client, id);
          await authAndValidation(client, id, journalId);
        });
        await t.test("§12 scripted journal scenarios", { skip: "requires local model and process control" }, () => {});
      }
    } finally {
      await runtime.stop();
    }
    if (supported && !runtime.external) await journalScenarios(t, start);
  });
}
