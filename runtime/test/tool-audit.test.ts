import assert from "node:assert/strict";
import { test } from "node:test";
import {
  applyIndexEntry,
  boundDiagnostics,
  boundProtocolJson,
  boundToolCallRecord,
  decodeToolCursor,
  deriveCallIdentity,
  encodeToolCursor,
  MAX_DIAGNOSTICS,
  MAX_INDEX_ENTRIES,
  MAX_RECORD_BYTES,
  paginateByStartedAt,
  type ToolCallIndexEntry,
} from "../src/tool-audit.js";
import type { ToolCallRecord } from "../src/protocol.js";
import { fallbackRecord } from "../src/runtime.js";

function record(overrides: Partial<ToolCallRecord> = {}): ToolCallRecord {
  return {
    callId: "call-1",
    name: "bash",
    kind: "model",
    parentCallId: null,
    status: "done",
    isError: false,
    error: null,
    arguments: {},
    output: [],
    diagnostics: [],
    startedAt: 1_700_000_000_000,
    endedAt: 1_700_000_000_010,
    durationMs: 10,
    truncated: false,
    ...overrides,
  };
}

function bytes(value: unknown): number {
  return Buffer.byteLength(JSON.stringify(value), "utf8");
}

test("boundToolCallRecord: per-field and total budgets, originalBytes, single-line error", () => {
  const big = "x".repeat(120_000);
  const bounded = boundToolCallRecord(record({
    arguments: { command: big },
    output: [{ type: "text", text: big }],
    details: { fullOutputPath: "/tmp/spill", blob: big },
    error: "first line\nsecond line\n\nthird line",
    diagnostics: Array.from({ length: MAX_DIAGNOSTICS + 10 }, (_, index) => ({
      severity: "error" as const,
      message: `${index}: `.padEnd(64, "m"),
    })),
  }));

  assert.equal(bounded.truncated, true);
  assert.ok(typeof bounded.originalBytes === "number" && bounded.originalBytes > MAX_RECORD_BYTES);
  assert.ok(bytes(bounded.arguments) <= 8 * 1024 + 64, "arguments budget");
  assert.ok(bytes(bounded.output) <= 24 * 1024 + 64, "output budget");
  assert.ok(bytes(bounded.details ?? null) <= 24 * 1024 + 64, "details budget");
  assert.ok(bytes(bounded) <= MAX_RECORD_BYTES, `total budget: ${bytes(bounded)}`);
  assert.equal(bounded.error, "first line second line third line");
  assert.ok((bounded.error ?? "").length <= 512);
  assert.equal((bounded.error ?? "").includes("\n"), false);
  assert.ok(bounded.diagnostics.length <= MAX_DIAGNOSTICS);
});

test("boundToolCallRecord: a small record is untouched", () => {
  const input = record({ arguments: { command: "ls" }, output: [{ type: "text", text: "ok" }], details: { exitCode: 0 } });
  const bounded = boundToolCallRecord(input);
  assert.equal(bounded.truncated, false);
  assert.equal(bounded.originalBytes, undefined);
  assert.deepEqual(bounded.arguments, { command: "ls" });
  assert.deepEqual(bounded.output, [{ type: "text", text: "ok" }]);
});

test("boundProtocolJson keeps valid JSON within the byte budget", () => {
  const value = { a: "y".repeat(1000), b: [1, 2, 3], c: { d: "z".repeat(1000) } };
  const bounded = boundProtocolJson(value, 64);
  assert.ok(bounded.bytes <= 64);
  assert.equal(bounded.truncated, true);
  // Must still round-trip through JSON (i.e. a valid JSON value).
  assert.deepEqual(JSON.parse(JSON.stringify(bounded.value)), bounded.value);
  const small = boundProtocolJson({ ok: true }, 64);
  assert.equal(small.truncated, false);
});

test("boundDiagnostics normalizes and caps", () => {
  const bounded = boundDiagnostics([
    { severity: "warn", message: "truncated", code: "truncated" },
    { severity: "nope", message: "dropped" } as never,
    ...Array.from({ length: MAX_DIAGNOSTICS + 5 }, () => ({ severity: "info" as const, message: "x" })),
  ]);
  assert.deepEqual(bounded.diagnostics[0], { severity: "warn", message: "truncated", code: "truncated" });
  // A diagnostic without a valid severity is dropped.
  assert.equal(bounded.diagnostics.some((diagnostic) => diagnostic.message === "dropped"), false);
  assert.ok(bounded.diagnostics.length <= MAX_DIAGNOSTICS);
  assert.equal(bounded.truncated, true);
});

test("deriveCallIdentity derives nested kind and parent from the call id", () => {
  assert.deepEqual(deriveCallIdentity("call_abc"), { kind: "model", parentCallId: null });
  assert.deepEqual(deriveCallIdentity("call_abc/1"), { kind: "nested", parentCallId: "call_abc" });
  assert.deepEqual(deriveCallIdentity("call_abc/k/2"), { kind: "nested", parentCallId: "call_abc/k" });
  // A trailing slash is not a nested call id.
  assert.deepEqual(deriveCallIdentity("call_abc/"), { kind: "model", parentCallId: null });
});

function entry(taskId: string, startedAt: number | null, overrides: Partial<ToolCallIndexEntry> = {}): ToolCallIndexEntry {
  return {
    taskId,
    callId: `call-${taskId}`,
    name: "bash",
    kind: "model",
    parentCallId: null,
    submissionIds: [1],
    runTaskId: 1,
    status: "done",
    startedAt,
    ...overrides,
  };
}

test("paginateByStartedAt: ordering, cursor stability and nextCursor", () => {
  const entries = [entry("5", 50), entry("1", 10), entry("3", 30), entry("9", null), entry("2", 20)];
  const page1 = paginateByStartedAt(entries, 2, undefined);
  assert.deepEqual(page1.page.map((item) => item.taskId), ["1", "2"]);
  assert.notEqual(page1.nextCursor, null);

  const page2 = paginateByStartedAt(entries, 2, page1.nextCursor ?? undefined);
  assert.deepEqual(page2.page.map((item) => item.taskId), ["3", "5"]);
  assert.notEqual(page2.nextCursor, null);

  const page3 = paginateByStartedAt(entries, 2, page2.nextCursor ?? undefined);
  assert.deepEqual(page3.page.map((item) => item.taskId), ["9"]);
  assert.equal(page3.nextCursor, null);

  // A row appended after the cursor is picked up; a row inserted before it never repeats.
  const withNew = paginateByStartedAt([...entries, entry("7", 700)], 2, page2.nextCursor ?? undefined);
  assert.deepEqual(withNew.page.map((item) => item.taskId), ["7", "9"]);
});

test("tool cursor round-trips and rejects garbage", () => {
  const cursor = encodeToolCursor({ startedAt: 1234, taskId: "99" });
  assert.deepEqual(decodeToolCursor(cursor), { startedAt: 1234, taskId: "99" });
  assert.equal(decodeToolCursor("not-base64-json"), undefined);
  const nullStart = encodeToolCursor({ startedAt: null, taskId: "1" });
  assert.deepEqual(decodeToolCursor(nullStart), { startedAt: null, taskId: "1" });
});

test("fallbackRecord derives an ordered record from a tool-result entry", () => {
  const message = {
    toolCallId: "call_abc",
    toolName: "bash",
    content: [{ type: "text", text: "hi" }, { type: "text", text: "<harness>...</harness>" }],
    details: { fullOutputPath: "/tmp/spill" },
    usage: { input: 0, output: 0 },
    isError: false,
    durationMs: 7,
    timestamp: 1_700_000_000_100,
  };
  const record = fallbackRecord(message, { command: "echo hi" }, {
    diagnostics: [{ severity: "info", message: "full output spilled", code: "full_output" }],
  });
  assert.equal(record.kind, "model");
  assert.equal(record.parentCallId, null);
  assert.equal(record.arguments.command, "echo hi");
  assert.equal(record.status, "done");
  assert.equal(record.isError, false);
  assert.deepEqual(record.details, { fullOutputPath: "/tmp/spill" });
  assert.equal(record.startedAt, 1_700_000_000_093);
  assert.equal(record.endedAt, 1_700_000_000_100);
  assert.equal(record.durationMs, 7);
  assert.equal(record.truncated, false);
  assert.deepEqual(record.diagnostics, [{ severity: "info", message: "full output spilled", code: "full_output" }]);

  const nested = fallbackRecord(
    { ...message, toolCallId: "call_abc/2", toolName: "read", isError: true, content: [] },
    undefined,
    { diagnostics: [{ severity: "error", message: "EACCES" }] },
  );
  assert.equal(nested.kind, "nested");
  assert.equal(nested.parentCallId, "call_abc");
  assert.equal(nested.status, "error");
  assert.equal(nested.isError, true);
  assert.equal(nested.error, "EACCES");
  assert.deepEqual(nested.arguments, {});
  assert.equal(nested.output.length, 0);
});

test("applyIndexEntry upserts by task id and retires the oldest detail documents", () => {
  const calls: ToolCallIndexEntry[] = [];
  const retired = applyIndexEntry(calls, entry("1", 1));
  assert.deepEqual(retired, []);

  // Upsert the same task: no growth.
  applyIndexEntry(calls, entry("1", 1, { status: "error" }));
  assert.equal(calls.length, 1);
  assert.equal(calls[0].status, "error");

  for (let index = 2; index <= MAX_INDEX_ENTRIES + 3; index++) {
    calls.push(entry(String(index), index));
  }
  const overflow = calls.findIndex((call) => call.taskId === String(MAX_INDEX_ENTRIES + 3));
  assert.ok(overflow >= 0);
  const retiredIds = applyIndexEntry(calls, { ...calls[overflow], status: "done" });
  assert.ok(calls.length <= MAX_INDEX_ENTRIES);
  assert.ok(retiredIds.length >= 3);
  assert.ok(retiredIds.includes("1"));
});
