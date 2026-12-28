import assert from "node:assert/strict";
import { ChildProcess, spawnSync, type ChildProcessWithoutNullStreams } from "node:child_process";
import { getEventListeners } from "node:events";
import { mkdir, mkdtemp, readFile, rm, symlink, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { PassThrough } from "node:stream";
import { test } from "node:test";
import { setTimeout as delay } from "node:timers/promises";
import { RunContext } from "@openai/agents";
import { LOCAL_TOOL_NAMES, createLocalTools, runShell } from "../src/adapters/openai-agents/tools.js";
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

test("read/write/edit refuse relative and absolute paths outside the workspace", async () => {
  const parent = await mkdtemp(join(tmpdir(), "vela-oa-boundary-"));
  const cwd = join(parent, "workspace");
  try {
    await mkdir(cwd, { recursive: true });
    await writeFile(join(parent, "secret.txt"), "outside", "utf8");
    const { tools, captured } = buildTools(cwd);
    const ctx = new RunContext();

    await toolByName(tools, "read").invoke(
      ctx,
      JSON.stringify({ path: "../secret.txt" }),
      details("r-escape", "read", { path: "../secret.txt" }),
    );
    assert.equal(captured.calls.at(-1)!.isError, true);
    assert.match(captured.calls.at(-1)!.error ?? "", /outside the conversation workspace/);

    await toolByName(tools, "read").invoke(
      ctx,
      JSON.stringify({ path: join(parent, "secret.txt") }),
      details("r-abs", "read", { path: join(parent, "secret.txt") }),
    );
    assert.equal(captured.calls.at(-1)!.isError, true);
    assert.match(captured.calls.at(-1)!.error ?? "", /outside the conversation workspace/);

    const write = toolByName(tools, "write");
    await write.invoke(
      ctx,
      JSON.stringify({ path: "../escaped.txt", content: "nope" }),
      details("w-escape", "write", { path: "../escaped.txt" }),
    );
    assert.equal(captured.calls.at(-1)!.isError, true);
    await assert.rejects(() => readFile(join(parent, "escaped.txt"), "utf8"), /ENOENT/);

    const edit = toolByName(tools, "edit");
    await edit.invoke(
      ctx,
      JSON.stringify({ path: "../../etc/hosts", edits: [{ oldText: "a", newText: "b" }] }),
      details("e-escape", "edit", { path: "../../etc/hosts" }),
    );
    assert.equal(captured.calls.at(-1)!.isError, true);
  } finally {
    await rm(parent, { recursive: true, force: true });
  }
});

test("read refuses a symlink inside the workspace that points outside", async () => {
  const root = await mkdtemp(join(tmpdir(), "vela-oa-symlink-"));
  const outside = await mkdtemp(join(tmpdir(), "vela-oa-symlink-out-"));
  try {
    await writeFile(join(outside, "target.txt"), "secret", "utf8");
    await symlink(join(outside, "target.txt"), join(root, "link.txt"));
    const { tools, captured } = buildTools(root);
    const ctx = new RunContext();
    await toolByName(tools, "read").invoke(
      ctx,
      JSON.stringify({ path: "link.txt" }),
      details("r-link", "read", { path: "link.txt" }),
    );
    assert.equal(captured.calls.at(-1)!.isError, true);
    assert.match(captured.calls.at(-1)!.error ?? "", /outside the conversation workspace/);
  } finally {
    await rm(root, { recursive: true, force: true });
    await rm(outside, { recursive: true, force: true });
  }
});

test("bash does not inherit host credentials through the environment", async () => {
  const cwd = await mkdtemp(join(tmpdir(), "vela-oa-env-"));
  const previous = new Map<string, string | undefined>();
  const secrets: Record<string, string> = {
    VELA_API_TOKEN: "api-token-leak",
    VELA_LLM_API_KEY: "llm-key-leak",
    VELA_DATABASE_URL: "postgres://leak",
    VELA_PG_CA_PEM: "ca-leak",
  };
  for (const [key, value] of Object.entries(secrets)) {
    previous.set(key, process.env[key]);
    process.env[key] = value;
  }
  try {
    const { tools } = buildTools(cwd);
    const ctx = new RunContext();
    const bash = toolByName(tools, "bash");
    const command = `printf 't=%s db=%s pem=%s key=%s' "$VELA_API_TOKEN" "$VELA_DATABASE_URL" "$VELA_PG_CA_PEM" "$VELA_LLM_API_KEY"`;
    let output = "";
    try {
      output = await bash.invoke(ctx, JSON.stringify({ command }), details("env", "bash", { command }));
    } catch (error) {
      output = String(error);
    }
    assert.doesNotMatch(output, /leak/, `credentials leaked to bash: ${output}`);
    assert.match(output, /t= db= pem= key=/);
  } finally {
    for (const [key, value] of previous) {
      if (value === undefined) delete process.env[key];
      else process.env[key] = value;
    }
    await rm(cwd, { recursive: true, force: true });
  }
});

test("bash enforces an explicit timeout and kills the command", async () => {
  const cwd = await mkdtemp(join(tmpdir(), "vela-oa-timeout-"));
  try {
    const { tools, captured } = buildTools(cwd);
    const ctx = new RunContext();
    const bash = toolByName(tools, "bash");
    await bash.invoke(ctx, JSON.stringify({ command: "sleep 5", timeout: 0.2 }), details("to", "bash", { command: "sleep 5" }));
    const call = captured.calls.at(-1)!;
    assert.equal(call.isError, true, "a timed-out command is an error result");
    assert.match(call.error ?? "", /timed out after 0.2 seconds/);
  } finally {
    await rm(cwd, { recursive: true, force: true });
  }
});

test("bash stops a background child holding stdio after a successful exit", {
  skip: process.platform === "win32",
  timeout: 10_000,
}, async () => {
  const outcome = await runShell('sleep 30 & printf "%s\\n" "$!"', {
    cwd: process.cwd(), timeoutMs: 5_000, shell: "/bin/bash", env: process.env,
  });
  const pid = Number(outcome.stdout.trim());
  assert.ok(Number.isSafeInteger(pid) && pid > 1, `invalid background PID: ${outcome.stdout}`);
  try {
    assert.equal(outcome.exitCode, 0);
    assert.equal(outcome.stoppedBy, undefined);
    const deadline = performance.now() + 1_000;
    do {
      const result = spawnSync("ps", ["-o", "stat=", "-p", String(pid)], { encoding: "utf8" });
      assert.ifError(result.error);
      assert.ok(result.status === 0 || result.status === 1, result.stderr);
      const state = result.stdout.trim();
      // An orphan may remain as a zombie until PID 1 reaps it.
      if (state === "" || state.startsWith("Z")) return;
      await delay(25);
    } while (performance.now() < deadline);
    assert.fail(`background process ${pid} is still running after bash returned`);
  } catch (error) {
    try { process.kill(pid, "SIGKILL"); } catch { /* already stopped */ }
    throw error;
  }
});

function syntheticShell(timeoutMs: number) {
  const stdin = new PassThrough();
  const stdout = new PassThrough();
  const stderr = new PassThrough();
  const stdio: ChildProcessWithoutNullStreams["stdio"] = [stdin, stdout, stderr, undefined, undefined];
  const child = Object.assign(new ChildProcess(), { stdin, stdout, stderr, stdio });
  const controller = new AbortController();
  const result = runShell("fixture", { cwd: process.cwd(), timeoutMs, shell: "/bin/bash", env: {} },
    controller.signal, () => child);
  return { child, controller, result };
}

function assertShellListenersReleased(child: ChildProcess, signal: AbortSignal): void {
  for (const event of ["exit", "close", "error"]) assert.equal(child.listenerCount(event), 0, event);
  assert.equal(child.stdout!.listenerCount("data"), 0);
  assert.equal(child.stderr!.listenerCount("data"), 0);
  assert.equal(getEventListeners(signal, "abort").length, 0);
}

for (const trigger of ["exit", "abort", "timeout", "buffer"] as const) {
  test(`bash bounds the drain of synthetic open stdio after ${trigger}`, { timeout: 5000 }, async (t) => {
    t.mock.timers.enable({ apis: ["setTimeout"] });
    const { child, controller, result } = syntheticShell(trigger === "timeout" ? 100 : 10_000);
    const unref = t.mock.method(child, "unref");
    let settled = false;
    void result.then(() => { settled = true; });
    child.stdout.write("captured");
    switch (trigger) {
      case "exit":
        child.emit("exit", 7, null);
        break;
      case "abort":
        controller.abort();
        // An exit during the drain must not restart the grace period.
        t.mock.timers.tick(100);
        child.emit("exit", null, "SIGKILL");
        break;
      case "timeout":
        t.mock.timers.tick(100);
        break;
      case "buffer":
        child.stdout.write(Buffer.alloc(16 * 1024 * 1024 + 1, "a"));
        child.emit("exit", 0, null);
        break;
    }
    child.stderr.write("during drain");
    t.mock.timers.tick(trigger === "abort" ? 399 : 499);
    await Promise.resolve();
    assert.equal(settled, false);
    assert.equal(child.stdout.destroyed, false);
    assert.equal(child.stderr.destroyed, false);

    t.mock.timers.tick(1);
    const outcome = await result;
    assert.equal(outcome.exitCode, trigger === "exit" ? 7 : 1);
    assert.equal(outcome.stoppedBy, trigger === "exit" ? undefined : trigger);
    assert.equal(outcome.stderr, "during drain");
    assert.equal(outcome.stdout.startsWith("captured"), true);
    assert.equal(outcome.stdout.length, trigger === "buffer" ? 16 * 1024 * 1024 : "captured".length);
    assert.equal(child.stdin.destroyed, true);
    assert.equal(child.stdout.destroyed, true);
    assert.equal(child.stderr.destroyed, true);
    assert.equal(unref.mock.callCount(), 1);
    assertShellListenersReleased(child, controller.signal);
  });
}

test("bash prefers normal close during grace and cancels the fallback timer", async (t) => {
  t.mock.timers.enable({ apis: ["setTimeout"] });
  const { child, controller, result } = syntheticShell(10_000);
  const unref = t.mock.method(child, "unref");
  child.emit("exit", 0, null);
  t.mock.timers.tick(100);
  child.stdout.end("last output");
  child.stderr.end();
  child.emit("close", 0, null);
  assert.deepEqual(await result, { stdout: "last output", stderr: "", exitCode: 0, stoppedBy: undefined });
  assertShellListenersReleased(child, controller.signal);
  t.mock.timers.tick(10_000);
  t.mock.timers.tick(500);
  assert.equal(unref.mock.callCount(), 0);
});

test("bash handles failed spawn close without an exit event", async () => {
  const { child, controller, result } = syntheticShell(10_000);
  child.emit("error", new Error("synthetic spawn failure"));
  child.emit("close", -2, null);
  assert.deepEqual(await result, { stdout: "", stderr: "", exitCode: 1, stoppedBy: undefined });
  assertShellListenersReleased(child, controller.signal);
});
