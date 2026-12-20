import assert from "node:assert/strict";
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test } from "node:test";
import type { AgentInputItem } from "@openai/agents";
import { FileSession } from "../src/adapters/openai-agents/session.js";

const userItem = (text: string): AgentInputItem =>
  ({ type: "message", role: "user", content: [{ type: "input_text", text }] }) as unknown as AgentInputItem;
const assistantItem = (text: string): AgentInputItem =>
  ({ type: "message", role: "assistant", content: [{ type: "output_text", text }] }) as unknown as AgentInputItem;

test("FileSession persists items and a fresh instance reads them back", async () => {
  const root = await mkdtemp(join(tmpdir(), "vela-oa-session-"));
  try {
    const file = join(root, "session.jsonl");
    const session = new FileSession(file, "conv-1");
    assert.equal(await session.getSessionId(), "conv-1");
    assert.deepEqual(await session.getItems(), []);

    await session.addItems([userItem("hello"), assistantItem("hi")]);
    assert.equal(await session.size(), 2);

    const reopened = new FileSession(file, "conv-1");
    const items = await reopened.getItems();
    assert.equal(items.length, 2);
    assert.equal(items[0]!.type, "message");
  } finally {
    await rm(root, { recursive: true, force: true });
  }
});

test("FileSession honors the limit and popItem/clearSession", async () => {
  const root = await mkdtemp(join(tmpdir(), "vela-oa-session-"));
  try {
    const session = new FileSession(join(root, "session.jsonl"), "c");
    await session.addItems([userItem("a"), userItem("b"), userItem("c")]);
    const lastTwo = await session.getItems(2);
    assert.equal(lastTwo.length, 2);
    assert.match(JSON.stringify(lastTwo[1]), /"c"/);

    const popped = await session.popItem();
    assert.match(JSON.stringify(popped), /"c"/);
    assert.equal(await session.size(), 2);

    await session.clearSession();
    assert.equal(await session.size(), 0);
  } finally {
    await rm(root, { recursive: true, force: true });
  }
});

test("FileSession reports corruption instead of silently dropping it", async () => {
  const root = await mkdtemp(join(tmpdir(), "vela-oa-session-"));
  try {
    const file = join(root, "session.jsonl");
    await writeFile(file, "{ this is not json }\n", "utf8");
    const session = new FileSession(file, "c");
    await assert.rejects(() => session.getItems(), /session\.jsonl.*corrupt/);
  } finally {
    await rm(root, { recursive: true, force: true });
  }
});
