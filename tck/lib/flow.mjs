/**
 * Small black-box helpers shared by the pending TCK groups (approval / subagent / suspend).
 * Nothing here imports runtime or adapter code.
 */
import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { assertToolPage } from "./checks.mjs";

export function unique(prefix) {
  return `${prefix}-${randomUUID()}`;
}

export function newAggregate(prefix = "agg") {
  return `${prefix}-${randomUUID().slice(0, 8)}`;
}

/** Extract text from OpenAI-compatible message content arrays/strings. */
function contentText(value) {
  if (typeof value === "string") return value;
  if (Array.isArray(value)) return value.map(contentText).join("");
  if (value && typeof value === "object") {
    if (typeof value.text === "string") return value.text;
    if (typeof value.content === "string") return value.content;
    if (Array.isArray(value.content)) return contentText(value.content);
  }
  return "";
}

/** Whole model request messages (JSON) — useful to assert the model saw a result/reason. */
export function messagesText(call) {
  return JSON.stringify(call?.body?.messages ?? []);
}

/** Text of tool-result messages only (excludes assistant tool-call arguments). */
export function toolMessagesText(call) {
  const messages = Array.isArray(call?.body?.messages) ? call.body.messages : [];
  const parts = [];
  for (const message of messages) {
    if (!message || typeof message !== "object") continue;
    const role = message.role ?? message.type;
    if (role === "tool" || role === "tool_result" || role === "function") {
      parts.push(contentText(message.content));
      if (typeof message.output === "string") parts.push(message.output);
      if (typeof message.text === "string") parts.push(message.text);
    }
  }
  return parts.join("\n");
}

/** Names of the tools offered to the model in one mock Chat Completions request. */
export function offeredToolNames(call) {
  const tools = Array.isArray(call?.body?.tools) ? call.body.tools : [];
  return tools
    .map((tool) => tool?.function?.name ?? tool?.name)
    .filter((name) => typeof name === "string");
}

/** Concatenated system prompt text from one mock model request (for summary/leak checks). */
export function systemPromptText(call) {
  const messages = Array.isArray(call?.body?.messages) ? call.body.messages : [];
  const parts = [];
  for (const message of messages) {
    if (!message || typeof message !== "object") continue;
    const role = message.role ?? message.type;
    if (role === "system" || role === "developer") parts.push(contentText(message.content));
  }
  return parts.join("\n");
}

export async function fetchTools(client, submissionId) {
  const response = await client.tools(submissionId, { limit: 50 });
  assert.equal(response.status, 200, response.text);
  assertToolPage(response.body, "tools page");
  return response.body.tools;
}

export function hasPendingInputs(record) {
  return Array.isArray(record?.pendingInputs) && record.pendingInputs.length > 0;
}
