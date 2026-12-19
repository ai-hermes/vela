import assert from "node:assert/strict";
import { mkdtempSync, realpathSync, rmSync, statSync } from "node:fs";
import { homedir } from "node:os";
import { join } from "node:path";
import { tmpdir } from "node:os";
import { afterEach, test } from "node:test";
import { BACKGROUND_CONTEXT as ctx } from "@earendil-works/chord/context";
import type { ConversationId, EnvTarget } from "@earendil-works/pi-durable";
import { workspaceRoot } from "../src/config.js";
import { createExecutionEnvironments } from "../src/runtime.js";

const original = process.env.VELA_WORKSPACE_ROOT;

afterEach(() => {
  if (original === undefined) delete process.env.VELA_WORKSPACE_ROOT;
  else process.env.VELA_WORKSPACE_ROOT = original;
});

/** The Harness only reads `conversationId`; the other fields are not needed by the factory. */
function target(conversationId: number): EnvTarget {
  return { conversationId: conversationId as unknown as ConversationId } as unknown as EnvTarget;
}

test("workspaceRoot defaults to $HOME/workspace and honors VELA_WORKSPACE_ROOT", () => {
  delete process.env.VELA_WORKSPACE_ROOT;
  assert.equal(workspaceRoot(), join(homedir(), "workspace"));

  process.env.VELA_WORKSPACE_ROOT = "/srv/vela/workspaces";
  assert.equal(workspaceRoot(), "/srv/vela/workspaces");

  // Blank values fall back to the default instead of resolving to the process cwd.
  process.env.VELA_WORKSPACE_ROOT = "   ";
  assert.equal(workspaceRoot(), join(homedir(), "workspace"));
});

test("execution environments create and cache one directory per conversation", async () => {
  const root = mkdtempSync(join(tmpdir(), "vela-workspace-test-"));
  try {
    const factory = createExecutionEnvironments(root);

    const one = await factory.get(target(11));
    assert.equal(one.cwd, join(root, "11"));
    assert.ok(statSync(one.cwd).isDirectory(), "conversation directory should exist");
    assert.ok(statSync(root).isDirectory(), "workspace root should exist");

    // Same conversation reuses the same instance and cwd.
    const oneAgain = await factory.get(target(11));
    assert.equal(oneAgain, one);

    // A different conversation gets its own directory.
    const two = await factory.get(target(22));
    assert.notEqual(two, one);
    assert.equal(two.cwd, join(root, "22"));
    assert.notEqual(two.cwd, one.cwd);

    // The environment really runs commands in that directory with the inherited env.
    let stdout = "";
    const result = await one.exec(
      [process.execPath, "-e", "process.stdout.write(process.cwd())"],
      { onOutput: (text) => { stdout += text; } },
      ctx,
    );
    assert.ok(result.ok, "exec should succeed");
    assert.equal(stdout, realpathSync(one.cwd));

    await factory.cleanup(ctx);
    // Cached instances are dropped, so a later call recreates one.
    const recreated = await factory.get(target(11));
    assert.notEqual(recreated, one);
  } finally {
    rmSync(root, { recursive: true, force: true });
  }
});
