import assert from "node:assert/strict";
import { test } from "node:test";
import {
  normalizeCallAgentArguments,
  renderResultOutputText,
  validateArtifacts,
  validatePublishedArtifacts,
  validateResultInputArtifacts,
} from "../src/artifacts.js";
import { ARTIFACT_REF_MAX_BYTES, ARTIFACTS_MAX_ITEMS } from "../src/protocol.js";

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

test("result input artifacts remain strictly validated", () => {
  assert.deepEqual(validateResultInputArtifacts({ output: "x" }), {});
  assert.match(validateResultInputArtifacts({ output: "x", artifacts: [{ uri: "" }] }).error ?? "", /payload\.artifacts/);
  assert.match(
    validateResultInputArtifacts({ output: "x", artifacts: [{ uri: "s3://b/x", extra: true }] }).error ?? "",
    /Unknown payload\.artifacts\[0\] field: extra/,
  );
});

test("published artifact refs require measured size/digest and the runtime uri scheme", () => {
  const good = [{
    uri: "vela-runtime-artifact:art_abc",
    name: "report.txt",
    mediaType: "text/plain",
    size: 12,
    digest: `sha256:${"a".repeat(64)}`,
  }];
  assert.deepEqual(validatePublishedArtifacts(good), { artifacts: good });
  assert.deepEqual(validatePublishedArtifacts([]), { artifacts: [] });

  const bad: Array<[unknown, RegExp]> = [
    [[{ uri: "vela-runtime-artifact:art_abc" }], /size must be/],
    [[{ uri: "vela-runtime-artifact:art_abc", size: 1, digest: "sha256:abc" }], /digest must be/],
    [[{ uri: "s3://bucket/report.pdf", size: 1, digest: `sha256:${"a".repeat(64)}` }], /uri must use/],
    [[{ uri: "vela-runtime-artifact:../x", size: 1, digest: `sha256:${"a".repeat(64)}` }], /uri must use/],
  ];
  for (const [value, pattern] of bad) {
    assert.match(validatePublishedArtifacts(value).error ?? "", pattern);
  }
});

test("call_agent artifacts are normalized and extra item fields are dropped", () => {
  assert.deepEqual(normalizeCallAgentArguments({ agent: "a", prompt: "p" }), {});
  const artifact = { uri: "s3://b/x", mediaType: "text/plain", name: "x" };
  assert.deepEqual(
    normalizeCallAgentArguments({ agent: "a", prompt: "p", artifacts: [artifact] }),
    { normalizedArguments: { agent: "a", prompt: "p", artifacts: [artifact] } },
  );
  assert.deepEqual(
    normalizeCallAgentArguments({
      agent: "a",
      prompt: "p",
      artifacts: [{ ...artifact, extra: "dropped", nested: { ignored: true } }],
    }),
    { normalizedArguments: { agent: "a", prompt: "p", artifacts: [artifact] } },
  );
  // Extra fields are dropped before the serialized-size bound is checked.
  assert.deepEqual(
    normalizeCallAgentArguments({
      agent: "a",
      prompt: "p",
      artifacts: [{ uri: "s3://b/x", extra: "x".repeat(4096) }],
    }),
    { normalizedArguments: { agent: "a", prompt: "p", artifacts: [{ uri: "s3://b/x" }] } },
  );
  assert.match(
    normalizeCallAgentArguments({ artifacts: [{ uri: "" }] }).error ?? "",
    /artifacts\[0\]\.uri/,
  );
  // Optional known fields with unexpected types are normalized away, not treated as failures.
  assert.deepEqual(
    normalizeCallAgentArguments({
      agent: "a",
      prompt: "p",
      artifacts: [{ uri: "s3://b/x", mediaType: 5, name: false, size: -1, digest: {} }],
    }),
    { normalizedArguments: { agent: "a", prompt: "p", artifacts: [{ uri: "s3://b/x" }] } },
  );
  assert.match(normalizeCallAgentArguments({ artifacts: "nope" }).error ?? "", /artifacts must be an array/);
  assert.match(
    normalizeCallAgentArguments({ artifacts: [{ uri: `s3://b/${"a".repeat(2200)}` }] }).error ?? "",
    /exceeds 2048 bytes/,
  );
  assert.match(
    normalizeCallAgentArguments({
      artifacts: Array.from({ length: 65 }, (_, index) => ({ uri: `s3://b/${index}` })),
    }).error ?? "",
    /at most 64 items/,
  );
});

test("renderResultOutputText preserves result output and artifact refs", () => {
  const artifact = { uri: "s3://b/x", name: "x" };
  const rendered = renderResultOutputText("result text", [artifact]);
  assert.match(rendered, /result text/);
  assert.match(rendered, /s3:\/\/b\/x/);
  assert.equal(renderResultOutputText("plain"), "plain");
});
