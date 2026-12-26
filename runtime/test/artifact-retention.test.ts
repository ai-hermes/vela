import assert from "node:assert/strict";
import { test } from "node:test";
import { artifactExpired, artifactRetentionDays } from "../src/artifact-retention.js";

test("artifact retention defaults, disabled configuration and terminal age", () => {
  assert.equal(artifactRetentionDays({}), 7);
  assert.equal(artifactRetentionDays({ VELA_ARTIFACT_RETENTION_DAYS: "0" }), 0);
  assert.equal(artifactRetentionDays({ VELA_ARTIFACT_RETENTION_DAYS: "2" }), 2);
  assert.equal(artifactRetentionDays({ VELA_ARTIFACT_RETENTION_DAYS: " 2 " }), 2);
  for (const raw of ["-1", "+7", "1e2", "0x10", "1.5", "garbage"]) {
    assert.throws(() => artifactRetentionDays({ VELA_ARTIFACT_RETENTION_DAYS: raw }));
  }
  for (const status of ["done", "error", "unanswered"]) {
    assert.equal(artifactExpired(status, 100, 100 + 7 * 86400000, 7), true);
    assert.equal(artifactExpired(status, 100, 99 + 7 * 86400000, 7), false);
    assert.equal(artifactExpired(status, 100, 100 + 7 * 86400000, 0), false);
  }
  for (const status of ["queued", "placed", "running", "interrupted", "pending"]) {
    assert.equal(artifactExpired(status, 100, 100 + 7 * 86400000, 7), false);
  }
  assert.equal(artifactExpired("done", NaN, Date.now(), 7), false);
});
