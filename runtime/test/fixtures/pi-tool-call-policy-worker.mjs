import assert from "node:assert/strict";
import { setTimeout as delay } from "node:timers/promises";
import { LOCAL_DATABASE } from "../../dist/config.js";
import { AgentRuntime } from "../../dist/runtime.js";

const [schema, harnessId, configVerificationDir, digest] = process.argv.slice(2);
const runtime = new AgentRuntime({
  schema, harnessId,
  connection: { connectionString: LOCAL_DATABASE },
  leaseDurationMs: 2000,
  durablePending: true,
  approvalTools: ["bash"],
  toolCallPolicyAdmission: true,
  configVerificationDir,
});
await runtime.open();
const config = { revisionId: "pinned", digest };
const submit = (policy) => runtime.submit("hook-parent", "parent", undefined, config, {}, undefined, policy);
await assert.rejects(submit({ selectors: ["bash"], generation: 1 }), { status: 400 });
const receipt = await submit({ selectors: ["bash", "read"] });
assert.deepEqual(await submit({ matchAll: false }), receipt);
for (;;) {
  const record = await runtime.query(receipt.submissionId);
  if (record.state === "interrupted" && record.pendingInputs?.length) {
    process.send({ receipt, pending: record.pendingInputs[0] });
    break;
  }
  await delay(50);
}
