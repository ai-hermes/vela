/**
 * TCK case group 7 — handoff / agent identity (`docs/runtime-protocol-v2.md` §5/§10.3),
 * run black-box against both adapters and capability-gated on `features.handoff` /
 * `features.agentIdentity`.
 *
 * - When `handoff` is advertised (built-in `openai-agents` declares `"live+history"`): script the
 *   mock model through the offered `transfer_to_*` tools (root tool → handoff 1 → handoff 2 →
 *   target tool → answer), then verify retained `kind:"handoff"` records, `agent` identity on
 *   handoff and subsequent tool records, the `parentCallId` chain, live progress snapshots,
 *   pagination passthrough, bounded `instructionsSummary` (not full instructions), and that the
 *   records survive a process restart.
 * - When only `agentIdentity` is advertised: verify `agent` on tool records/progress.
 * - When absent/false (built-in `pi-durable`): verify honest absence and skip explicitly.
 */
import assert from "node:assert/strict";
import { test } from "node:test";
import { configuredTargets, startRuntime } from "../lib/runtime-process.mjs";
import {
  assertAgentIdentity,
  assertAnswerContains,
  assertCapabilities,
  assertToolPage,
} from "../lib/checks.mjs";
import {
  fetchTools,
  newAggregate,
  offeredToolNames,
  systemPromptText,
  unique,
} from "../lib/flow.mjs";

const SUBTEST_OPTIONS = { timeout: 35000 };
const NON_HANDOFF_TOOLS = new Set([
  "read",
  "write",
  "edit",
  "bash",
  "call_agent",
  "wait_for_event",
  "publish_artifact",
]);

/** Handoff tools are identified by the offered set, not by a framework-specific name prefix. */
function offeredHandoffTools(names, exclude = "") {
  return names.filter((name) => name !== exclude && !NON_HANDOFF_TOOLS.has(name));
}

function advertises(value) {
  return value === true || value === "live" || value === "history" || value === "live+history";
}

function advertisesLive(value) {
  return value === "live" || value === "live+history" || value === true;
}

async function runGroup7(t, adapter) {
  // Decision M: the demo multi-agent topology is explicitly enabled for group 7.
  const runtime = await startRuntime(adapter, { env: { VELA_HANDOFF_DEMO: "1" } });
  const { client, mock } = runtime;
  const expectedHarness = runtime.harness ?? adapter;
  const sub = (name, fn) => t.test(name, SUBTEST_OPTIONS, fn);

  try {
    const capsResponse = await client.raw("GET", "/capabilities");
    assert.equal(capsResponse.status, 200, capsResponse.text);
    const capabilities = assertCapabilities(capsResponse.body, expectedHarness);
    const features = capabilities.features;
    const handoffEnabled = advertises(features.handoff);
    const agentIdentityEnabled = advertises(features.agentIdentity);

    if (!handoffEnabled && !agentIdentityEnabled) {
      assert.ok(
        features.handoff === undefined || features.handoff === false,
        `unsupported handoff must be false/absent, got ${JSON.stringify(features.handoff)}`,
      );
      assert.ok(
        features.agentIdentity === undefined || features.agentIdentity === false,
        `unsupported agentIdentity must be false/absent, got ${JSON.stringify(features.agentIdentity)}`,
      );
      t.skip("adapter advertises neither handoff nor agentIdentity (honest absence verified)");
      return;
    }

    if (!handoffEnabled) {
      await sub("agentIdentity is exposed on tool records and progress", async (subT) => {
        if (runtime.external) {
          subT.skip("external target owns its model; scripted tool probe is unavailable");
          return;
        }
        assert.ok(agentIdentityEnabled, "expected agentIdentity to be advertised");
        const marker = unique("agent-only");
        const callId = `call_agent_only_${marker}`;
        mock.setScript([
          { toolCalls: [{ id: callId, name: "bash", arguments: { command: `echo ${marker}` } }], delayMs: 80 },
          { text: `agent-only-answer-${marker}` },
        ]);
        const submitted = await client.submit({
          requestId: unique("agent-only"),
          aggregateId: newAggregate("agent"),
          prompt: "run one tool for agent identity",
        });
        assert.equal(submitted.status, 202, submitted.text);
        const id = submitted.body?.submissionId;
        const streamPromise = client.stream(id, { timeoutMs: 20000 });
        const done = await client.waitForTerminal(id, { timeoutMs: 25000 });
        const stream = await streamPromise;
        assert.equal(done.status, "done", JSON.stringify(done).slice(0, 500));
        assertAnswerContains(done, `agent-only-answer-${marker}`, "agent identity answer");
        const tools = await fetchTools(client, id);
        const record = tools.find((entry) => entry.callId === callId);
        assert.ok(record, "tool record must be retained");
        assertAgentIdentity(record.agent, "tool record agent");
        const progressTools = stream.events.flatMap((event) => event.data?.tools ?? []);
        const live = progressTools.find((tool) => tool.callId === callId);
        assert.ok(live, "tool must appear in progress");
        assertAgentIdentity(live.agent, "progress tool agent");
        if (advertisesLive(features.agentIdentity)) {
          assert.equal(live.agent.id, record.agent.id, "live and history agent identity must agree");
        }
      });
      return;
    }

    await sub("handoff records, agent identity, parent chain, live progress and restart", async (subT) => {
      if (runtime.external) {
        subT.skip("external target owns its model; scripted multi-agent handoff is unavailable");
        return;
      }
      const marker = unique("handoff");
      const rootCallId = `call_root_${marker}`;
      const handoff1Id = `call_handoff_1_${marker}`;
      const handoff2Id = `call_handoff_2_${marker}`;
      const targetCallId = `call_target_${marker}`;
      let step = 0;
      let handoff1Name = "";
      let usedSecondHandoff = false;

      mock.setScript((call) => {
        step += 1;
        const names = offeredToolNames(call);
        if (step === 1) {
          return {
            toolCalls: [{ id: rootCallId, name: "bash", arguments: { command: `echo root-${marker}` } }],
            delayMs: 90,
          };
        }
        if (step === 2) {
          const candidates = offeredHandoffTools(names);
          handoff1Name = candidates[0] ?? "";
          assert.ok(
            handoff1Name,
            `adapter advertises handoff but offered no handoff tool: ${names.join(",")}`,
          );
          return {
            toolCalls: [{ id: handoff1Id, name: handoff1Name, arguments: {} }],
            delayMs: 120,
          };
        }
        if (step === 3) {
          const second = offeredHandoffTools(names, handoff1Name)[0];
          if (second) {
            usedSecondHandoff = true;
            return {
              toolCalls: [{ id: handoff2Id, name: second, arguments: {} }],
              delayMs: 120,
            };
          }
          return {
            toolCalls: [{ id: targetCallId, name: "bash", arguments: { command: `echo target-${marker}` } }],
            delayMs: 90,
          };
        }
        if (step === 4) {
          if (usedSecondHandoff) {
            return {
              toolCalls: [{ id: targetCallId, name: "bash", arguments: { command: `echo target-${marker}` } }],
              delayMs: 90,
            };
          }
          return { text: `handoff-answer-${marker}` };
        }
        return { text: `handoff-answer-${marker}` };
      });

      const submitted = await client.submit({
        requestId: unique("handoff"),
        aggregateId: newAggregate("handoff"),
        prompt: "run a multi-agent handoff",
      });
      assert.equal(submitted.status, 202, submitted.text);
      const id = submitted.body?.submissionId;
      assert.ok(Number.isSafeInteger(id) && id > 0, submitted.text);

      const streamPromise = client.stream(id, { timeoutMs: 25000 });
      const done = await client.waitForTerminal(id, { timeoutMs: 30000 });
      const stream = await streamPromise;
      assert.equal(done.status, "done", JSON.stringify(done).slice(0, 500));
      assertAnswerContains(done, `handoff-answer-${marker}`, "handoff answer");

      const pageResponse = await client.tools(id, { limit: 50 });
      assert.equal(pageResponse.status, 200, pageResponse.text);
      assertToolPage(pageResponse.body, "handoff tools page");
      const tools = pageResponse.body.tools;

      const rootRecord = tools.find((record) => record.callId === rootCallId);
      assert.ok(rootRecord, "root tool record must be retained");
      assert.equal(rootRecord.kind, "model");
      assert.equal(rootRecord.parentCallId, null);
      assertAgentIdentity(rootRecord.agent, "root tool agent");

      const handoffs = tools.filter((record) => record.kind === "handoff");
      assert.ok(handoffs.length >= 1, "expected at least one kind:handoff record");
      const first = handoffs[0];
      assert.equal(first.callId, handoff1Id);
      assert.equal(first.name, handoff1Name);
      assert.equal(first.parentCallId, null, "first handoff parentCallId must be null");
      assert.equal(first.status, "done");
      assert.equal(first.isError, false);
      assertAgentIdentity(first.agent, "first handoff agent");
      assert.ok(typeof first.agent.handoffFrom === "string" && first.agent.handoffFrom.length > 0,
        "first handoff must name its source agent");
      assert.notEqual(first.agent.id, first.agent.handoffFrom, "handoff target must differ from source");
      assert.notEqual(first.agent.id, rootRecord.agent.id, "handoff target differs from root agent");
      assert.ok(
        typeof first.agent.instructionsSummary === "string" && first.agent.instructionsSummary.length > 0,
        "handoff agent must expose a bounded instructionsSummary",
      );
      // The target agent's full system prompt was sent to the model on the next request; the
      // summary must be bounded (≤512) and never equal to the full instructions text.
      const fullInstructions = systemPromptText(mock.calls[2]);
      if (fullInstructions.length > 0) {
        assert.notEqual(
          first.agent.instructionsSummary,
          fullInstructions,
          "instructionsSummary must not leak the full instructions text",
        );
      }

      let lastHandoff = first;
      if (usedSecondHandoff) {
        assert.ok(handoffs.length >= 2, "expected two chained handoff records");
        const second = handoffs[1];
        assert.equal(second.callId, handoff2Id);
        assert.equal(second.kind, "handoff");
        assert.equal(second.parentCallId, handoff1Id, "chained handoff parentCallId must be the previous handoff callId");
        assert.equal(second.agent.handoffFrom, first.agent.id, "chained handoff source must be the previous target agent");
        assert.notEqual(second.agent.id, first.agent.id, "chained handoff must reach a different agent");
        lastHandoff = second;
      }

      const targetRecord = tools.find((record) => record.callId === targetCallId);
      assert.ok(targetRecord, "tool run by the handed-off agent must be retained");
      assert.equal(targetRecord.kind, "model");
      assert.equal(
        targetRecord.parentCallId,
        null,
        "decision M: non-nested tools produced after handoff keep parentCallId null",
      );
      assertAgentIdentity(targetRecord.agent, "target tool agent");
      assert.equal(targetRecord.agent.id, lastHandoff.agent.id, "tool must carry the producing agent identity");
      assert.equal(targetRecord.agent.handoffFrom, lastHandoff.agent.handoffFrom);

      // Live progress must carry handoff kind + agent identity and the target tool's agent.
      const progressTools = stream.events.flatMap((event) => event.data?.tools ?? []);
      const liveHandoff = progressTools.find((tool) => tool.callId === handoff1Id);
      assert.ok(liveHandoff, "handoff must appear in live progress");
      assert.equal(liveHandoff.kind, "handoff");
      assertAgentIdentity(liveHandoff.agent, "live handoff agent");
      assert.equal(liveHandoff.agent.id, first.agent.id);
      const liveTargetTool = progressTools.find((tool) => tool.callId === targetCallId);
      assert.ok(liveTargetTool, "handed-off tool must appear in live progress");
      assert.equal(liveTargetTool.kind, "model");
      assertAgentIdentity(liveTargetTool.agent, "live target tool agent");
      assert.equal(liveTargetTool.agent.id, targetRecord.agent.id);
      assert.equal(liveTargetTool.parentCallId, null);

      // Pagination passes handoff records and agent identity through unchanged.
      if (features.toolCallPagination === true) {
        const collected = [];
        let cursor;
        for (let guard = 0; guard < 20; guard += 1) {
          const page = await client.tools(id, cursor === undefined ? { limit: 1 } : { limit: 1, cursor });
          assert.equal(page.status, 200, page.text);
          assertToolPage(page.body, "handoff paginated page");
          collected.push(...page.body.tools);
          cursor = page.body.nextCursor;
          if (cursor === null) break;
        }
        assert.deepEqual(collected, tools, "paginated handoff history must match the full page");
      }

      // Persisted handoff records and agent fields survive a process restart.
      await runtime.restart();
      const restarted = await runtime.client.tools(id, { limit: 50 });
      assert.equal(restarted.status, 200, restarted.text);
      assertToolPage(restarted.body, "restarted handoff tools page");
      assert.deepEqual(restarted.body.tools, tools, "handoff records and agent fields must survive restart");
    });
  } finally {
    await runtime.stop();
  }
}

for (const adapter of configuredTargets()) {
  test(`TCK group 7 handoff/agentIdentity — ${adapter}`, { timeout: 180000 }, async (t) => {
    await runGroup7(t, adapter);
  });
}
