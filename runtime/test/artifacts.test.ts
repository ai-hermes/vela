import assert from "node:assert/strict";
import { test } from "node:test";
import {
  callAgentArtifactsError,
  extractResultArtifacts,
  mergeArtifacts,
  projectArtifactsForResponse,
  renderResultOutputText,
  validateArtifacts,
  validateResultInputArtifacts,
  validatedArtifacts,
} from "../src/artifacts.js";
import { ARTIFACT_REF_MAX_BYTES, ARTIFACTS_MAX_ITEMS } from "../src/protocol.js";
import { frameworkSubmissionView } from "../src/adapters/openai-agents/framework-adapter.js";

test("artifact validator accepts refs and normalizes allowed fields only", () => {
  const refs = [
    { uri: "s3://bucket/report.pdf" },
    {
      uri: "https://example.test/a.bin",
      mediaType: "application/octet-stream",
      name: "a.bin",
      size: 0,
      digest: "sha256:abc",
    },
  ];
  const result = validateArtifacts(refs);
  assert.equal(result.error, undefined);
  assert.deepEqual(result.artifacts, refs);
  assert.deepEqual(validateArtifacts([]), { artifacts: [] });
});

test("artifact validator enforces list count bounds (64 accepted, 65 rejected)", () => {
  const atLimit = Array.from({ length: ARTIFACTS_MAX_ITEMS }, (_, index) => ({
    uri: `s3://bucket/${index}`,
  }));
  assert.equal(validateArtifacts(atLimit).error, undefined);
  const over = [...atLimit, { uri: "s3://bucket/over" }];
  const result = validateArtifacts(over, "payload.artifacts");
  assert.ok(result.error?.startsWith("payload.artifacts"));
  assert.match(result.error ?? "", /at most 64 items/);
});

test("artifact validator enforces per-item 2 KiB serialized UTF-8 bytes (not characters)", () => {
  const overhead = Buffer.byteLength(JSON.stringify({ uri: "" }), "utf8");
  const exactUri = "a".repeat(ARTIFACT_REF_MAX_BYTES - overhead);
  assert.equal(Buffer.byteLength(JSON.stringify({ uri: exactUri }), "utf8"), ARTIFACT_REF_MAX_BYTES);
  assert.equal(validateArtifacts([{ uri: exactUri }]).error, undefined);

  const overUri = `${exactUri}a`;
  assert.match(validateArtifacts([{ uri: overUri }]).error ?? "", /exceeds 2048 bytes/);

  // 600 four-byte emoji = 2400 UTF-8 bytes but only 1200 UTF-16 code units.
  const emojiUri = "😀".repeat(600);
  assert.ok(emojiUri.length < ARTIFACT_REF_MAX_BYTES);
  assert.ok(Buffer.byteLength(emojiUri, "utf8") > ARTIFACT_REF_MAX_BYTES);
  assert.match(validateArtifacts([{ uri: emojiUri }]).error ?? "", /exceeds 2048 bytes/);

  // A long digest can also push an otherwise short uri over the limit.
  const withDigest = { uri: "s3://b/x", digest: `sha256:${"f".repeat(2100)}` };
  assert.match(validateArtifacts([withDigest]).error ?? "", /exceeds 2048 bytes/);
});

test("artifact validator rejects wrong shapes, required uri and unknown fields", () => {
  const cases: Array<[string, unknown, RegExp]> = [
    ["not array", {}, /must be an array/],
    ["null item", [null], /\[0\] must be an object/],
    ["array item", [[]], /\[0\] must be an object/],
    ["missing uri", [{}], /\.uri must be a non-empty string/],
    ["empty uri", [{ uri: "" }], /\.uri must be a non-empty string/],
    ["numeric uri", [{ uri: 5 }], /\.uri must be a non-empty string/],
    ["unknown field", [{ uri: "s3://b/x", extra: 1 }], /Unknown .*\[0\] field: extra/],
    ["mediaType type", [{ uri: "s3://b/x", mediaType: 1 }], /\.mediaType must be a string/],
    ["name type", [{ uri: "s3://b/x", name: false }], /\.name must be a string/],
    ["digest type", [{ uri: "s3://b/x", digest: {} }], /\.digest must be a string/],
    ["size negative", [{ uri: "s3://b/x", size: -1 }], /\.size must be a non-negative number/],
    ["size string", [{ uri: "s3://b/x", size: "1" }], /\.size must be a non-negative number/],
    ["size NaN", [{ uri: "s3://b/x", size: Number.NaN }], /\.size must be a non-negative number/],
  ];
  for (const [label, value, pattern] of cases) {
    const result = validateArtifacts(value, "payload.artifacts");
    assert.ok(result.error, label);
    assert.match(result.error ?? "", pattern, label);
    assert.ok(result.error?.includes("payload.artifacts"), label);
  }
});

test("artifact helpers validate result input, call_agent args, rendering and projection", () => {
  assert.deepEqual(validateResultInputArtifacts({ output: "x" }), {});
  assert.match(validateResultInputArtifacts({ output: "x", artifacts: [{ uri: "" }] }).error ?? "", /payload\.artifacts/);

  assert.equal(callAgentArtifactsError({ agent: "a", prompt: "p" }), undefined);
  assert.equal(callAgentArtifactsError({ agent: "a", prompt: "p", artifacts: [{ uri: "s3://b/x" }] }), undefined);
  assert.match(callAgentArtifactsError({ artifacts: [{ uri: "" }] }) ?? "", /artifacts\[0\]\.uri/);
  assert.match(callAgentArtifactsError({ artifacts: "nope" }) ?? "", /artifacts must be an array/);

  const artifact = { uri: "s3://b/x", name: "x" };
  const rendered = renderResultOutputText("result text", [artifact]);
  assert.match(rendered, /result text/);
  assert.match(rendered, /s3:\/\/b\/x/);
  assert.equal(renderResultOutputText("plain"), "plain");

  assert.deepEqual(extractResultArtifacts({ output: "x", artifacts: [artifact] }), [artifact]);
  assert.deepEqual(
    extractResultArtifacts(JSON.stringify({ output: "x", artifacts: [artifact] })),
    [artifact],
  );
  assert.equal(extractResultArtifacts({ output: "x" }), undefined);
  assert.equal(extractResultArtifacts("not-json"), undefined);
  assert.equal(extractResultArtifacts({ artifacts: [{ uri: "" }] }), undefined);

  assert.equal(validatedArtifacts([]), undefined);
  assert.equal(validatedArtifacts([{ uri: "" }]), undefined);
  assert.deepEqual(validatedArtifacts([artifact]), [artifact]);

  assert.deepEqual(
    projectArtifactsForResponse({ submissionId: 1, artifacts: [artifact] }, true),
    { submissionId: 1, artifacts: [artifact] },
  );
  assert.deepEqual(
    projectArtifactsForResponse({ submissionId: 1, artifacts: [artifact] }, false),
    { submissionId: 1 },
  );
  assert.deepEqual(
    projectArtifactsForResponse({ submissionId: 1, artifacts: [{ uri: "" }] }, true),
    { submissionId: 1 },
  );
  assert.deepEqual(
    projectArtifactsForResponse({ submissionId: 1, artifacts: [] }, true),
    { submissionId: 1 },
  );
});

test("frameworkSubmissionView exposes validated artifacts when present", () => {
  const base = {
    submissionId: 7,
    requestId: "r",
    conversationId: "default",
    aggregateId: "default",
    prompt: "p",
    type: "input" as const,
    status: "done" as const,
    answer: "ok",
    error: null,
    model: "m",
    api: "chat_completions" as const,
    createdAt: 1,
    updatedAt: 2,
  };
  const artifact = { uri: "s3://b/x", name: "x" };
  assert.deepEqual(frameworkSubmissionView({ ...base, artifacts: [artifact] } as never).artifacts, [artifact]);
  assert.equal("artifacts" in frameworkSubmissionView(base as never), false);
  assert.equal(
    "artifacts" in frameworkSubmissionView({ ...base, artifacts: [{ uri: "" }] } as never),
    false,
  );
});

test("mergeArtifacts preserves arrival order, dedupes identical refs and caps at 64", () => {
  const a = { uri: "s3://b/a", name: "a" };
  const b = { uri: "s3://b/b", mediaType: "text/plain" };
  const c = { uri: "s3://b/c", size: 3 };
  assert.deepEqual(mergeArtifacts([a, b], [b, c, a]), [a, b, c]);
  assert.deepEqual(mergeArtifacts(undefined, [a, a, b]), [a, b]);
  assert.deepEqual(mergeArtifacts([{ uri: "" }], [a]), [a]);

  const first = Array.from({ length: 40 }, (_, index) => ({ uri: `s3://b/first-${index}` }));
  const second = Array.from({ length: 40 }, (_, index) => ({ uri: `s3://b/second-${index}` }));
  const merged = mergeArtifacts(first, [...first, ...second]);
  assert.equal(merged.length, ARTIFACTS_MAX_ITEMS);
  assert.deepEqual(merged, [...first, ...second.slice(0, 24)]);
});
