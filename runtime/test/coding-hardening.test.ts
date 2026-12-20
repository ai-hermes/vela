/**
 * Integration proof that the pi-durable production registry applies the hardening wraps: the
 * resolved `read`/`write`/`edit` tools reject paths outside the conversation workspace, including
 * through a symlink. Uses `MemoryStorage`, a stub-free empty model catalog, and the real
 * `NodeExecutionEnv` factory, so it needs no PG, credentials or egress.
 */

import assert from "node:assert/strict";
import { mkdirSync, mkdtempSync, rmSync, symlinkSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test } from "node:test";
import { BACKGROUND_CONTEXT as ctx } from "@earendil-works/chord/context";
import { Harness, MemoryStorage, type EnvTarget, type ToolExecutionApi, type ToolRegistration } from "@earendil-works/pi-durable";
import type { BashExecution } from "@earendil-works/pi-durable/tools";
import { createModels } from "@earendil-works/pi-ai/models";
import { createExecutionEnvironments } from "../src/runtime.js";
import { createProductionRegistry, hardenBashExecution } from "../src/tools.js";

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
      // A minimal ToolExecutionApi: the guard and the outer audit wrap only need these members.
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
