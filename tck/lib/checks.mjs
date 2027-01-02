/**
 * Protocol shape assertions shared by the TCK case groups.
 *
 * Validators accept both v1 producers (`protocolVersion: "1"`) and the additive v2
 * producer (`protocolVersion: "2"`): unknown capability keys are ignored, optional
 * v2 keys are validated only when present, and `cancel` may be a boolean or one of
 * the v2 enum values. This keeps the TCK green while v2 features land incrementally.
 */
import assert from "node:assert/strict";

const V1_ENUM_VALUES = new Set(["live", "history", "live+history", "path-only", "none"]);
const V1_CHANNEL_FEATURES = [
  "toolCallArguments",
  "toolCallDetails",
  "toolCallOutput",
  "toolCallFullOutput",
];
const V1_BOOLEAN_FEATURES = [
  "nestedToolCalls",
  "toolCallHistory",
  "toolCallPagination",
  "images",
  "usage",
  "suspend",
  "durableResume",
];
const V1_FEATURE_KEYS = [
  ...V1_CHANNEL_FEATURES,
  "nestedToolCalls",
  "toolCallHistory",
  "toolCallPagination",
  "thinking",
  "images",
  "usage",
  "cancel",
  "suspend",
  "durableResume",
];
const TOOL_KINDS = new Set(["model", "nested", "handoff"]);
const TOOL_STATUSES = new Set([
  "pending",
  "running",
  "sleeping",
  "waiting",
  "done",
  "error",
  "blocked",
  "interrupted",
  "aborted",
  "unavailable",
]);

const OPTIONAL_V2_FEATURES = {
  approvals: (value) => value === false || value === "live" || value === "live+decisions",
  subagentCalls: (value) => typeof value === "boolean",
  eventWaits: (value) => typeof value === "boolean",
  inputInjection: (value) =>
    value === false || value === "steer" || value === "followUp" || value === "steer+followUp",
  handoff: (value) =>
    value === false || value === "live" || value === "history" || value === "live+history",
  agentIdentity: (value) =>
    value === false || value === "live" || value === "history" || value === "live+history",
  runUsage: (value) => value === false || value === "final" || value === "live+final",
  artifacts: (value) => typeof value === "boolean",
  configRevision: (value) => value === false || value === "echo" || value === "verify",
  submissionIdentity: (value) => typeof value === "boolean",
  modelSelection: (value) => typeof value === "boolean",
};

function isPlainObject(value) {
  return value !== null && typeof value === "object" && !Array.isArray(value);
}

export function assertCapabilities(caps, expectedHarness) {
  assert.ok(isPlainObject(caps), `capabilities must be a JSON object, got ${JSON.stringify(caps)}`);
  assert.ok(
    ["1", "2"].includes(caps.protocolVersion),
    `protocolVersion must be "1" or "2", got ${JSON.stringify(caps.protocolVersion)}`,
  );
  assert.equal(typeof caps.harness, "string", "capabilities.harness must be a string");
  assert.equal(caps.harness, expectedHarness, "capabilities.harness must match the adapter label");
  assert.ok(isPlainObject(caps.features), "capabilities.features must be an object");
  const features = caps.features;

  for (const key of V1_FEATURE_KEYS) {
    assert.ok(Object.hasOwn(features, key), `capabilities.features.${key} is required by v1`);
  }
  for (const key of V1_CHANNEL_FEATURES) {
    assert.ok(
      typeof features[key] === "string" && V1_ENUM_VALUES.has(features[key]),
      `capabilities.features.${key} must be a v1 enum string, got ${JSON.stringify(features[key])}`,
    );
  }
  for (const key of V1_BOOLEAN_FEATURES) {
    assert.equal(typeof features[key], "boolean", `capabilities.features.${key} must be a boolean`);
  }
  assert.ok(
    typeof features.thinking === "boolean" ||
      (typeof features.thinking === "string" && V1_ENUM_VALUES.has(features.thinking)),
    `capabilities.features.thinking must be boolean or a v1 enum string, got ${JSON.stringify(features.thinking)}`,
  );
  assert.ok(
    typeof features.cancel === "boolean" ||
      features.cancel === "cooperative" ||
      features.cancel === "abort",
    `capabilities.features.cancel must be boolean or "cooperative"/"abort", got ${JSON.stringify(features.cancel)}`,
  );
  for (const [key, isValid] of Object.entries(OPTIONAL_V2_FEATURES)) {
    if (Object.hasOwn(features, key)) {
      assert.ok(
        isValid(features[key]),
        `capabilities.features.${key} has invalid value ${JSON.stringify(features[key])}`,
      );
    }
  }
  return caps;
}

export function assertErrorResponse(response, allowedStatuses, label) {
  const allowed = Array.isArray(allowedStatuses) ? allowedStatuses : [allowedStatuses];
  assert.ok(
    allowed.includes(response.status),
    `${label}: expected status ${allowed.join("/")}, got ${response.status}: ${response.text.slice(0, 500)}`,
  );
  assert.ok(
    isPlainObject(response.body),
    `${label}: error body must be a JSON object, got ${response.text.slice(0, 500)}`,
  );
  assert.equal(typeof response.body.error, "string", `${label}: error body must have a string "error"`);
  assert.ok(response.body.error.length > 0, `${label}: "error" must be non-empty`);
}

/** Validate one §5 neutral agent identity (`id`/`name` non-empty, summary ≤512 chars). */
export function assertAgentIdentity(agent, label = "agent") {
  assert.ok(isPlainObject(agent), `${label}: must be an object`);
  assert.ok(typeof agent.id === "string" && agent.id.length > 0, `${label}: id must be a non-empty string`);
  assert.ok(typeof agent.name === "string" && agent.name.length > 0, `${label}: name must be a non-empty string`);
  if (agent.handoffFrom !== undefined && agent.handoffFrom !== null) {
    assert.ok(
      typeof agent.handoffFrom === "string" && agent.handoffFrom.length > 0,
      `${label}: handoffFrom must be a non-empty string or null`,
    );
  }
  if (agent.instructionsSummary !== undefined && agent.instructionsSummary !== null) {
    assert.equal(
      typeof agent.instructionsSummary,
      "string",
      `${label}: instructionsSummary must be a string or null`,
    );
    assert.ok(
      [...agent.instructionsSummary].length <= 512,
      `${label}: instructionsSummary is bounded to 512 characters`,
    );
  }
  return agent;
}

export function assertToolRecord(record, label = "tool record") {
  assert.ok(isPlainObject(record), `${label}: must be an object`);
  assert.ok(typeof record.callId === "string" && record.callId.length > 0, `${label}: callId`);
  assert.ok(typeof record.name === "string" && record.name.length > 0, `${label}: name`);
  assert.ok(TOOL_KINDS.has(record.kind), `${label}: kind ${JSON.stringify(record.kind)}`);
  assert.ok(
    record.parentCallId === null || typeof record.parentCallId === "string",
    `${label}: parentCallId must be string or null`,
  );
  assert.ok(TOOL_STATUSES.has(record.status), `${label}: status ${JSON.stringify(record.status)}`);
  assert.equal(typeof record.isError, "boolean", `${label}: isError`);
  assert.ok(record.error === null || typeof record.error === "string", `${label}: error`);
  if (typeof record.error === "string") assert.ok(record.error.length <= 512, `${label}: error is bounded`);
  assert.ok(isPlainObject(record.arguments), `${label}: arguments must be an object`);
  assert.ok(Array.isArray(record.output), `${label}: output must be an array`);
  assert.ok(Array.isArray(record.diagnostics), `${label}: diagnostics must be an array`);
  assert.equal(typeof record.startedAt, "number", `${label}: startedAt`);
  assert.ok(
    record.endedAt === null || typeof record.endedAt === "number",
    `${label}: endedAt must be number or null`,
  );
  assert.ok(
    record.durationMs === null || typeof record.durationMs === "number",
    `${label}: durationMs must be number or null`,
  );
  assert.equal(typeof record.truncated, "boolean", `${label}: truncated`);
  if (record.adapter !== undefined) {
    assert.ok(isPlainObject(record.adapter), `${label}: adapter must be an object`);
    assert.equal(typeof record.adapter.harness, "string", `${label}: adapter.harness`);
  }
  if (record.agent !== undefined) {
    assertAgentIdentity(record.agent, `${label}.agent`);
  }
}


const PENDING_KINDS = new Set(["tool_approval", "clarification", "subagent_call", "event", "custom"]);

/** Validate one §4.1 pendingInputs entry (additive v2 shape). */
export function assertPendingInput(pending, label = "pending input") {
  assert.ok(isPlainObject(pending), `${label}: must be an object`);
  assert.ok(typeof pending.id === "string" && pending.id.length > 0, `${label}: id`);
  assert.ok(
    PENDING_KINDS.has(pending.kind),
    `${label}: kind ${JSON.stringify(pending.kind)}`,
  );
  assert.ok(
    pending.callId === null || typeof pending.callId === "string",
    `${label}: callId must be string or null`,
  );
  assert.ok(typeof pending.name === "string" && pending.name.length > 0, `${label}: name`);
  assert.ok(isPlainObject(pending.arguments), `${label}: arguments must be an object`);
  if (pending.summary !== undefined && pending.summary !== null) {
    assert.equal(typeof pending.summary, "string", `${label}: summary must be string or null`);
    assert.ok([...pending.summary].length <= 512, `${label}: summary is bounded`);
  }
  assert.equal(typeof pending.createdAt, "number", `${label}: createdAt`);
  assert.ok(
    pending.expiresAt === null || typeof pending.expiresAt === "number",
    `${label}: expiresAt must be number or null`,
  );
}

export function assertPendingInputs(list, label = "pendingInputs") {
  assert.ok(Array.isArray(list), `${label} must be an array`);
  for (const [index, pending] of list.entries()) {
    assertPendingInput(pending, `${label}[${index}]`);
  }
}

/** Join the text parts of a retained ToolCallRecord's neutral output. */
export function toolOutputText(record) {
  if (!isPlainObject(record) || !Array.isArray(record.output)) return "";
  return record.output
    .map((part) => (isPlainObject(part) && part.type === "text" && typeof part.text === "string" ? part.text : ""))
    .join("");
}

export function assertToolPage(page, label = "tools page") {
  assert.ok(isPlainObject(page), `${label}: must be a JSON object`);
  assert.ok(Array.isArray(page.tools), `${label}: tools must be an array`);
  assert.ok(
    page.nextCursor === null || (typeof page.nextCursor === "string" && page.nextCursor.length > 0),
    `${label}: nextCursor must be a non-empty string or null`,
  );
  for (const [index, record] of page.tools.entries()) {
    assertToolRecord(record, `${label} tools[${index}]`);
  }
}

function collectText(value, parts) {
  if (typeof value === "string") {
    parts.push(value);
  } else if (Array.isArray(value)) {
    for (const item of value) collectText(item, parts);
  } else if (isPlainObject(value)) {
    if (typeof value.text === "string") parts.push(value.text);
    for (const [key, nested] of Object.entries(value)) {
      if (key !== "text") collectText(nested, parts);
    }
  }
}

/**
 * Extract answer text from the neutral `answer` field when present, or from the
 * control-plane `answerEntry` shape both current adapters expose. Never inspects
 * harness-specific fields other than these answer carriers.
 */
export function extractAnswerText(record) {
  const parts = [];
  if (isPlainObject(record)) {
    if (record.answer !== undefined) collectText(record.answer, parts);
    if (record.answerEntry !== undefined) collectText(record.answerEntry, parts);
  }
  return parts.join("");
}

export function assertAnswerContains(record, expected, label = "submission") {
  const text = extractAnswerText(record);
  assert.ok(
    text.includes(expected),
    `${label}: expected answer to contain ${JSON.stringify(expected)}, got ${JSON.stringify(text).slice(0, 500)}`,
  );
}

const RUN_USAGE_KEYS = new Set([
  "model",
  "inputTokens",
  "outputTokens",
  "cachedInputTokens",
  "reasoningTokens",
  "requests",
]);
const ARTIFACT_KEYS = new Set(["uri", "mediaType", "name", "size", "digest"]);

/** Validate one §7.1 `usage[]` entry. */
export function assertRunUsageEntry(entry, label = "usage entry") {
  assert.ok(isPlainObject(entry), `${label}: must be an object`);
  for (const key of Object.keys(entry)) {
    assert.ok(RUN_USAGE_KEYS.has(key), `${label}: unknown field ${JSON.stringify(key)}`);
  }
  assert.ok(typeof entry.model === "string" && entry.model.length > 0, `${label}: model`);
  for (const key of ["inputTokens", "outputTokens"]) {
    assert.ok(
      typeof entry[key] === "number" && Number.isFinite(entry[key]) && entry[key] >= 0,
      `${label}: ${key} must be a non-negative number`,
    );
  }
  for (const key of ["cachedInputTokens", "reasoningTokens", "requests"]) {
    if (Object.hasOwn(entry, key)) {
      assert.ok(
        typeof entry[key] === "number" && Number.isFinite(entry[key]) && entry[key] >= 0,
        `${label}: ${key} must be a non-negative number when present`,
      );
    }
  }
  // Optional counters are optional; when reported they may legitimately be 0
  // (e.g. a model with no cached/reasoning tokens), so only type/range matter.
}

export function assertRunUsage(list, label = "usage") {
  assert.ok(Array.isArray(list) && list.length > 0, `${label} must be a non-empty array`);
  for (const [index, entry] of list.entries()) {
    assertRunUsageEntry(entry, `${label}[${index}]`);
  }
}

/** Validate one §7.2 `ArtifactRef` entry. */
export function assertArtifactRef(entry, label = "artifact") {
  assert.ok(isPlainObject(entry), `${label}: must be an object`);
  for (const key of Object.keys(entry)) {
    assert.ok(ARTIFACT_KEYS.has(key), `${label}: unknown field ${JSON.stringify(key)}`);
  }
  assert.ok(typeof entry.uri === "string" && entry.uri.length > 0, `${label}: uri`);
  for (const key of ["mediaType", "name", "digest"]) {
    if (entry[key] !== undefined) {
      assert.equal(typeof entry[key], "string", `${label}: ${key} must be a string`);
    }
  }
  if (entry.size !== undefined) {
    assert.ok(
      typeof entry.size === "number" && Number.isFinite(entry.size) && entry.size >= 0,
      `${label}: size must be a non-negative number`,
    );
  }
}

export function assertArtifacts(list, label = "artifacts") {
  assert.ok(Array.isArray(list), `${label} must be an array`);
  assert.ok(list.length <= 64, `${label} must contain at most 64 items`);
  for (const [index, entry] of list.entries()) {
    assertArtifactRef(entry, `${label}[${index}]`);
  }
}
