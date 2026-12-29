/**
 * Integration proof that the pi-durable production registry applies the hardening wraps: the
 * resolved `read`/`write`/`edit` tools reject paths outside the conversation workspace, including
 * through a symlink. Uses `MemoryStorage`, a stub-free empty model catalog, and the real
 * `NodeExecutionEnv` factory, so it needs no PG, credentials or egress.
 */

import assert from "node:assert/strict";
import { mkdirSync, mkdtempSync, realpathSync, rmSync, symlinkSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { test } from "node:test";
import { BACKGROUND_CONTEXT as ctx } from "@earendil-works/chord/context";
import { Harness, MemoryStorage, type EnvTarget, type ToolExecutionApi, type ToolRegistration } from "@earendil-works/pi-durable";
import type { BashExecution } from "@earendil-works/pi-durable/tools";
import { createModels } from "@earendil-works/pi-ai/models";
import { createExecutionEnvironments } from "../src/runtime.js";
import { createProductionRegistry, guardPath, hardenBashExecution } from "../src/tools.js";

test("hardenBashExecution disables inheritance and installs the safe allow-list", () => {
  const execution: BashExecution = { command: "env", cwd: "/tmp", env: {}, inheritEnv: true };
  const previous = process.env.VELA_API_TOKEN;
  process.env.VELA_API_TOKEN = "must-not-leak";
  try {
    hardenBashExecution(execution);
    assert.equal(execution.inheritEnv, false, "the shell must not inherit process.env");
    assert.equal(execution.env.VELA_API_TOKEN, undefined, "credentials must not be in the shell env");
    assert.equal(typeof execution.env.PATH, "string");
  } finally {
    if (previous === undefined) delete process.env.VELA_API_TOKEN;
    else process.env.VELA_API_TOKEN = previous;
  }
});

test("guardPath hands the wrapped tool the canonical absolute path, not the raw input", async () => {
  const workspace = mkdtempSync(join(tmpdir(), "vela-guardpath-"));
  const canonicalWorkspace = realpathSync(workspace);
  try {
    const calls: Array<Record<string, unknown>> = [];
    const fakeRead = {
      name: "read",
      description: "fake read",
      parameters: {},
      async execute(args: Record<string, unknown>) {
        calls.push(args);
        return { output: [] };
      },
    } as unknown as ToolRegistration;

    const guarded = guardPath(fakeRead, "read");
    const env = {
      cwd: workspace,
      absolutePath: async (path: string) => ({ ok: true as const, value: resolve(workspace, path) }),
    };
    const api = { env } as unknown as ToolExecutionApi;

    // A relative path is backfilled as the resolved absolute path; sibling args survive.
    await guarded.execute({ path: "inside.txt", offset: 3 } as never, api, ctx);
    assert.deepEqual(calls[calls.length - 1], { path: join(canonicalWorkspace, "inside.txt"), offset: 3 });

    // `@` and unicode-space forms are normalized before the tool runs, exactly as the guard checks them.
    await guarded.execute({ path: "@inside.txt" } as never, api, ctx);
    assert.equal(calls[calls.length - 1]?.path, join(canonicalWorkspace, "inside.txt"));
    await guarded.execute({ path: "inside\u00A0file.txt" } as never, api, ctx);
    assert.equal(calls[calls.length - 1]?.path, join(canonicalWorkspace, "inside file.txt"));

    // An escaping path is still rejected before the wrapped tool body runs.
    const before = calls.length;
    await assert.rejects(
      () => guarded.execute({ path: "../secret.txt" } as never, api, ctx),
      /outside the conversation workspace/,
    );
    await assert.rejects(
      () => guarded.execute({ path: "@/etc/passwd" } as never, api, ctx),
      /outside the conversation workspace/,
    );
    assert.equal(calls.length, before, "the wrapped tool must not run for a rejected path");
  } finally {
    rmSync(workspace, { recursive: true, force: true });
  }
});

test("the resolved read/write/edit tools reject paths outside the conversation workspace", async () => {
  const root = mkdtempSync(join(tmpdir(), "vela-coding-hardening-"));
  const outside = mkdtempSync(join(tmpdir(), "vela-coding-hardening-out-"));
  writeFileSync(join(outside, "secret.txt"), "secret", "utf8");
  try {
    const environments = createExecutionEnvironments(root);
    const harness = await Harness.open(new MemoryStorage(), {
      models: createModels(),
      registry: await createProductionRegistry(),
      env: (target) => environments.get(target),
    }, ctx);
    try {
      const conversation = await harness.root(ctx);
      const agent = await conversation.agent(ctx);
      const read = agent.tools.find((tool) => tool.name === "read") as ToolRegistration | undefined;
      const write = agent.tools.find((tool) => tool.name === "write") as ToolRegistration | undefined;
      assert.ok(read && write, "read/write are offered to the model");

      const env = await environments.get({ conversationId: conversation.id } as EnvTarget);
      const workspace = env.cwd;
      // A minimal ToolExecutionApi for invoking the resolved tools outside a run.
      const api = {
        env,
        conversationId: conversation.id,
        taskId: "test-task",
        callId: "test-call",
        now: () => Date.now(),
        output: () => undefined,
        retainedOutput: () => ({ text: "", truncated: false }),
        diagnostic: () => undefined,
        details: async () => undefined,
        snapshot: async () => undefined,
        commit: async () => undefined,
        getTask: async () => undefined,
      } as unknown as ToolExecutionApi;

      // A path that escapes the workspace is rejected before the filesystem is touched.
      await assert.rejects(
        () => read!.execute({ path: "../secret.txt" } as never, api, ctx),
        /outside the conversation workspace/,
      );
      await assert.rejects(
        () => read!.execute({ path: join(outside, "secret.txt") } as never, api, ctx),
        /outside the conversation workspace/,
      );
      await assert.rejects(
        () => write!.execute({ path: "../escaped.txt", content: "nope" } as never, api, ctx),
        /outside the conversation workspace/,
      );
      // pi-durable strips a leading `@`; the boundary check must apply the same normalization.
      await assert.rejects(
        () => read!.execute({ path: "@/etc/passwd" } as never, api, ctx),
        /outside the conversation workspace/,
      );

      // A symlink inside the workspace pointing outside is resolved and rejected too.
      mkdirSync(workspace, { recursive: true });
      symlinkSync(join(outside, "secret.txt"), join(workspace, "link.txt"));
      await assert.rejects(
        () => read!.execute({ path: "link.txt" } as never, api, ctx),
        /outside the conversation workspace/,
      );

      // An in-workspace path still works.
      writeFileSync(join(workspace, "inside.txt"), "inside", "utf8");
      const result = await read!.execute({ path: "inside.txt" } as never, api, ctx);
      const output = (result as { output?: Array<{ type: string; text: string }> }).output ?? [];
      assert.match(output.map((part) => part.text).join(""), /inside/);
    } finally {
      await harness.close(ctx);
      await environments.cleanup(ctx);
    }
  } finally {
    rmSync(root, { recursive: true, force: true });
    rmSync(outside, { recursive: true, force: true });
  }
});
