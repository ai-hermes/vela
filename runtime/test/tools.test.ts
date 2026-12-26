import assert from "node:assert/strict";
import { test } from "node:test";
import { CODEMODE_TOOL_NAME } from "@earendil-works/pi-durable/codemode";
import { TOOL_SEARCH_TOOL_NAME } from "@earendil-works/pi-durable/tool-search";
import type { Registry } from "@earendil-works/pi-durable";
import { createDeterministicRegistry } from "../src/deterministic.js";
import { createProductionRegistry } from "../src/tools.js";

/** Installed tool names, in install order. Names may repeat across extensions. */
function toolNames(registry: Registry): string[] {
  return registry.snapshot().tools().map(({ tool }) => tool.name);
}

test("production registry installs the full pi tool set and no text_length", async () => {
  const registry = await createProductionRegistry();
  const names = new Set(toolNames(registry));
  for (const expected of ["read", "write", "edit", "bash", TOOL_SEARCH_TOOL_NAME, CODEMODE_TOOL_NAME]) {
    assert.ok(names.has(expected), `production registry is missing ${expected}`);
  }
  assert.equal(names.has("text_length"), false, "text_length must not be part of production");
  assert.equal(names.has("powershell"), false, "Linux Actors have no pwsh; powershell must not be installed");
  // The constants the implementation uses come from the package, so a rename cannot silently drift.
  assert.equal(CODEMODE_TOOL_NAME, "codemode");
  assert.equal(TOOL_SEARCH_TOOL_NAME, "tool_search");
});

test("deterministic registry installs echo and publish_artifact but no production coding tools", () => {
  const registry = createDeterministicRegistry(undefined, () => {});
  assert.deepEqual(toolNames(registry), ["echo", "publish_artifact"]);
  for (const forbidden of ["read", "write", "edit", "bash", CODEMODE_TOOL_NAME, TOOL_SEARCH_TOOL_NAME, "text_length"]) {
    assert.equal(toolNames(registry).includes(forbidden), false, `deterministic registry must not install ${forbidden}`);
  }
});

test("production builds are independent registries", async () => {
  const a = await createProductionRegistry();
  const b = await createProductionRegistry();
  assert.notEqual(a, b);
  assert.equal(a.snapshot().tools().length, b.snapshot().tools().length);
});
