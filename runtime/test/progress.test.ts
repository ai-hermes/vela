import assert from "node:assert/strict";
import { test } from "node:test";
import type { LiveState } from "@earendil-works/pi-durable";
import { progressSnapshot, type ElapsedTracker } from "../src/runtime.js";

const now = Date.UTC(2026, 11, 19, 0, 0, 0);

function liveState(overrides: Record<string, unknown>): LiveState {
  return overrides as unknown as LiveState;
}

const TOOL_FIELDS = [
  "callId", "name", "status", "output", "droppedBytes", "droppedLines", "elapsedMs",
  "arguments", "details", "diagnostics",
];

test("progressSnapshot: additive arguments/details/diagnostics and filtering", () => {
  const elapsed: ElapsedTracker = new Map();
  const live = liveState({
    run: { inputs: [139], taskId: 1, turns: 1 },
    generation: {
      attempt: 1,
      message: {
        role: "assistant",
        content: [
          { type: "thinking", thinking: "The user asks " },
          { type: "text", text: "gVisor " },
          { type: "toolCall", id: "call-1", name: "bash", arguments: { command: "ls" } },
          { type: "toolCall", id: "no-slot", name: "bash", arguments: { command: "hidden" } },
          { type: "thinking", thinking: "..." },
          { type: "text", text: "是" },
        ],
      },
    },
    tools: [
      {
        callId: "call-1", name: "bash", status: "running",
        output: "partial output...", droppedBytes: 0, droppedLines: 2,
        details: { fullOutputPath: "/tmp/out" },
        diagnostics: [{ severity: "warn", message: "output truncated", code: "truncated" }],
        taskId: 7, entry: 8,
      },
      {
        callId: "call-2", name: "read", status: "done",
        output: "", details: { truncation: { droppedLines: 1 } },
      },
      {
        callId: "call-3", name: "pending_tool", status: "pending",
      },
    ],
    nestedTools: [{ callId: "call-1/nested", name: "nested-secret", status: "running" }],
    runFailure: { inputs: [], reason: "model_error" },
  });

  const snap = progressSnapshot(live, 139, 3, elapsed, now);
  assert.deepEqual(
    { ...snap, tools: snap.tools.map((tool) => ({ ...tool })) },
    {
      seq: 3,
      submissionId: 139,
      state: "running",
      thinking: "The user asks ...",
      text: "gVisor 是",
      tools: [
        {
          callId: "call-1", name: "bash", status: "running",
          output: "partial output...", droppedBytes: 0, droppedLines: 2, elapsedMs: 0,
          arguments: { command: "ls" },
          details: { fullOutputPath: "/tmp/out" },
          diagnostics: [{ severity: "warn", message: "output truncated", code: "truncated" }],
        },
        {
          callId: "call-2", name: "read", status: "done",
          details: { truncation: { droppedLines: 1 } },
        },
        { callId: "call-3", name: "pending_tool", status: "pending", elapsedMs: 0 },
      ],
      updatedAt: "2026-12-19T00:00:00.000Z",
    },
  );
  // The additive fields are the only new ones; nothing about the harness leaks.
  const serialized = JSON.stringify(snap);
  for (const forbidden of ["nestedTools", "nested-secret", "taskId", "entry", "no-slot", "hidden"]) {
    assert.equal(serialized.includes(forbidden), false, `snapshot leaked ${forbidden}`);
  }
  for (const tool of snap.tools) {
    for (const key of Object.keys(tool)) {
      if (tool[key as keyof typeof tool] === undefined) continue;
      assert.ok(TOOL_FIELDS.includes(key), `unexpected tool field ${key}`);
    }
  }
});

test("progressSnapshot: elapsedMs tracks first observation and completion per callId", () => {
  const elapsed: ElapsedTracker = new Map();
  const at = (ms: number, status: "running" | "done") => liveState({
    run: { inputs: [7], taskId: 1, turns: 1 },
    tools: [
      { callId: "call-1", name: "echo", status, output: status === "done" ? "" : "working" },
      { callId: "call-2", name: "already_done", status: "done" },
    ],
  });

  const first = progressSnapshot(at(0, "running"), 7, 1, elapsed, now);
  assert.equal(first.tools[0].elapsedMs, 0);
  assert.equal("elapsedMs" in first.tools[1], false);

  const done = progressSnapshot(at(0, "done"), 7, 2, elapsed, now + 812);
  assert.equal(done.tools[0].status, "done");
  assert.equal(done.tools[0].elapsedMs, 812);
  assert.equal("output" in done.tools[0], false);
  assert.equal("elapsedMs" in done.tools[1], false);

  const later = progressSnapshot(at(0, "done"), 7, 3, elapsed, now + 5000);
  assert.equal(later.tools[0].elapsedMs, 812);
});

test("progressSnapshot: waiting submissions expose no generation or tools", () => {
  const elapsed: ElapsedTracker = new Map();
  const busyWithAnother = liveState({
    run: { inputs: [100], taskId: 1, turns: 1 },
    generation: { attempt: 1, message: { content: [{ type: "text", text: "other run" }] } },
    tools: [{ callId: "call-1", name: "echo", status: "running" }],
    nestedTools: [{ callId: "call-1/x", name: "nested", status: "running" }],
  });
  const waiting = progressSnapshot(busyWithAnother, 139, 1, elapsed, now);
  assert.deepEqual(waiting, {
    seq: 1, submissionId: 139, state: "waiting", thinking: "", text: "", tools: [],
    updatedAt: "2026-12-19T00:00:00.000Z",
  });
  assert.equal(elapsed.size, 0);

  const idle = progressSnapshot(liveState({}), 139, 2, elapsed, now);
  assert.equal(idle.state, "waiting");
  assert.deepEqual(idle.tools, []);
  assert.equal(idle.thinking, "");
  assert.equal(idle.text, "");
});
