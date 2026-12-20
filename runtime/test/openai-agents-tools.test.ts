import assert from "node:assert/strict";
import { mkdtemp, readFile, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test } from "node:test";
import { RunContext } from "@openai/agents";
import { LOCAL_TOOL_NAMES, createLocalTools } from "../src/adapters/openai-agents/tools.js";
import type { CapturedToolCall } from "../src/adapters/openai-agents/types.js";

interface Captured {
  calls: CapturedToolCall[];
}

function buildTools(cwd: string): { tools: ReturnType<typeof createLocalTools>; captured: Captured } {
  const captured: Captured = { calls: [] };
  const tools = createLocalTools({ cwd, sink: { settle: (call) => void captured.calls.push(call) } });
  return { tools, captured };
}

function toolByName(tools: ReturnType<typeof createLocalTools>, name: string) {
  const found = tools.find((tool) => tool.name === name);
  assert.ok(found, `tool ${name} is registered`);
  return found!;
}

const details = (callId: string, name: string, args: unknown) =>
  ({
    toolCall: { type: "function_call", callId, name, arguments: JSON.stringify(args) },
  }) as never;

test("the four coding tools are registered", () => {
  const { tools } = buildTools(process.cwd());
  assert.deepEqual(tools.map((tool) => tool.name).sort(), [...LOCAL_TOOL_NAMES].sort());
});

test("bash reports output/exitCode and non-zero exit is an error", async () => {
  const cwd = await mkdtemp(join(tmpdir(), "vela-oa-tools-"));
  try {
    const { tools, captured } = buildTools(cwd);
    const bash = toolByName(tools, "bash");
    const ctx = new RunContext();

    const ok = await bash.invoke(ctx, JSON.stringify({ command: "echo hello" }), details("call-ok", "bash", { command: "echo hello" }));
    assert.match(ok, /hello/);
    assert.equal(captured.calls[0]!.isError, false);
    assert.equal(captured.calls[0]!.status, "done");
    assert.equal((captured.calls[0]!.details as { exitCode: number }).exitCode, 0);
    assert.equal(captured.calls[0]!.arguments.command, "echo hello");

    const failed = await bash.invoke(ctx, JSON.stringify({ command: "exit 3" }), details("call-bad", "bash", { command: "exit 3" }));
    assert.equal(failed, "");
    const bad = captured.calls[1]!;
    assert.equal(bad.isError, true);
    assert.equal(bad.status, "error");
    assert.equal((bad.details as { exitCode: number }).exitCode, 3);
    assert.match(bad.error ?? "", /code 3/);
  } finally {
    await rm(cwd, { recursive: true, force: true });
  }
});

test("write, read, and edit round-trip through the working directory", async () => {
  const cwd = await mkdtemp(join(tmpdir(), "vela-oa-tools-"));
  try {
    const { tools, captured } = buildTools(cwd);
    const ctx = new RunContext();
    const write = toolByName(tools, "write");
    const read = toolByName(tools, "read");
    const edit = toolByName(tools, "edit");

    const writeResult = await write.invoke(ctx, JSON.stringify({ path: "src/a.txt", content: "line1\nline2\n" }), details("w1", "write", { path: "src/a.txt" }));
    assert.match(writeResult, /Successfully wrote/);
    assert.equal(await readFile(join(cwd, "src/a.txt"), "utf8"), "line1\nline2\n");

    const readResult = await read.invoke(ctx, JSON.stringify({ path: "src/a.txt" }), details("r1", "read", { path: "src/a.txt" }));
    assert.match(readResult, /line1/);

    const limited = await read.invoke(ctx, JSON.stringify({ path: "src/a.txt", offset: 2, limit: 1 }), details("r2", "read", { path: "src/a.txt" }));
    assert.match(limited, /^line2/);

    const editResult = await edit.invoke(ctx, JSON.stringify({ path: "src/a.txt", edits: [{ oldText: "line2", newText: "CHANGED" }] }), details("e1", "edit", { path: "src/a.txt" }));
    assert.match(editResult, /Successfully replaced/);
    assert.equal(await readFile(join(cwd, "src/a.txt"), "utf8"), "line1\nCHANGED\n");
    assert.equal(captured.calls.at(-1)!.name, "edit");
    assert.equal(captured.calls.at(-1)!.isError, false);
  } finally {
    await rm(cwd, { recursive: true, force: true });
  }
});

test("edit rejects a non-unique or missing oldText as an error", async () => {
  const cwd = await mkdtemp(join(tmpdir(), "vela-oa-tools-"));
  try {
    const { tools, captured } = buildTools(cwd);
    const ctx = new RunContext();
    const write = toolByName(tools, "write");
    const edit = toolByName(tools, "edit");
    await write.invoke(ctx, JSON.stringify({ path: "dup.txt", content: "x\nx\n" }), details("w", "write", { path: "dup.txt" }));

    await edit.invoke(ctx, JSON.stringify({ path: "dup.txt", edits: [{ oldText: "x", newText: "y" }] }), details("e1", "edit", { path: "dup.txt" }));
    const unique = captured.calls.at(-1)!;
    assert.equal(unique.isError, true);
    assert.match(unique.error ?? "", /not unique/);

    await edit.invoke(ctx, JSON.stringify({ path: "dup.txt", edits: [{ oldText: "zzz", newText: "y" }] }), details("e2", "edit", { path: "dup.txt" }));
    const missing = captured.calls.at(-1)!;
    assert.equal(missing.isError, true);
    assert.match(missing.error ?? "", /not found/);
  } finally {
    await rm(cwd, { recursive: true, force: true });
  }
});
