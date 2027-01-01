import type { Context } from "@earendil-works/chord/context";
import {
  defineDocFamily, defineExtension, GenerationTask, hook, LiveDoc, ToolTask,
  type Harness, type Registry, type SubmissionId, type TaskId, type ToolExecutionResult,
} from "@earendil-works/pi-durable";
import { KeyedLock } from "../openai-agents/store.js";
import type { ToolAuditJournal, ToolAuditSettlement } from "../../tool-audit-journal.js";
import { AUDITED_TOOLS, ToolCallDoc } from "../../tool-audit.js";

type Settlement = ToolAuditSettlement & { taskId: number };

const PendingSettlements = defineDocFamily<{ calls: Settlement[] }, null>({
  kind: "vela.tool-audit-pending",
  version: 1,
  scope: "session",
  family: true,
  initial: () => ({ calls: [] }),
  checkpointWhen: () => true,
});

function settlementStatus(result: ToolExecutionResult): ToolAuditSettlement["status"] {
  if (!result.isError) return "done";
  const codes = new Set(result.diagnostics?.map(({ code }) => code));
  if (codes.has("interrupted")) return "interrupted";
  if (codes.has("tool_unavailable")) return "unavailable";
  if (codes.has("aborted") || codes.has("abandoned")) return "aborted";
  if (codes.has("blocked") || codes.has("tool_denied") || codes.has("approval_required")) return "blocked";
  return "error";
}

export class PiToolAuditSource {
  private readonly lock = new KeyedLock();

  constructor(private readonly journal: ToolAuditJournal) {}

  install(registry: Registry, harness: () => Harness | undefined): void {
    const names = new Set<string>(AUDITED_TOOLS);
    const audited = new Set(registry.snapshot().tools().map(({ tool }) => tool.name).filter((name) => names.has(name)));
    const extension = defineExtension({
      name: "vela.tool-audit-source",
      hooks: [
        hook(ToolTask, {
          afterTool: async (call, result, api, context) => {
            const h = harness();
            if (!h || !audited.has(call.name)) return undefined;
            const live = await api.snapshot(LiveDoc, api.conversationId, context);
            const ids = live?.run?.inputs ?? [];
            if (!ids.length) return undefined;
            const retained = await api.snapshot(ToolCallDoc, api.conversationId, String(api.taskId), context);
            const endedAt = retained?.record.endedAt;
            const settlement: Settlement = {
              taskId: Number(api.taskId), name: call.name, status: settlementStatus(result),
              isError: result.isError === true, endedAt: typeof endedAt === "number" ? endedAt : api.now(),
            };
            await h.commit(async (tx) => {
              for (const id of ids) {
                const pending = await tx.doc(PendingSettlements, String(id), null);
                pending.calls = [...pending.calls.filter((item) => item.taskId !== settlement.taskId), settlement];
              }
            }, context);
            return undefined;
          },
        }),
        hook(GenerationTask, {
          afterTools: async (_assistant, _results, api, context) => {
            const h = harness();
            if (!h) return undefined;
            const live = await api.snapshot(LiveDoc, api.conversationId, context);
            for (const id of live?.run?.inputs ?? []) {
              try { await this.sync(h, id, context); }
              catch {
                console.warn(JSON.stringify({ event: "tool-audit-replay-pending", submissionId: id }));
              }
            }
            return undefined;
          },
        }),
      ],
    });
    registry.install(extension);
  }

  async sync(h: Harness, submissionId: number, context: Context): Promise<void> {
    const key = String(submissionId);
    await this.lock.run(key, async () => {
      const submission = await h.submission(submissionId as SubmissionId, context);
      if (!submission) return;
      const { status } = await submission.status(context);
      const calls = (await h.snapshot(PendingSettlements, key, context))?.calls ?? [];
      const replayed = new Set<number>();
      for (const call of calls) {
        const task = await h.getTask(call.taskId as TaskId, context);
        // afterTool runs before the native task commit. A recoverable attempt can
        // replace its pending record, so only a committed task can consume a sequence.
        if (task?.state.status !== "terminal") continue;
        const outcome = task.state.outcome;
        const settled = outcome.result !== undefined ? call : {
          ...call, status: outcome.status === "aborted" ? "aborted" as const : "interrupted" as const,
          isError: true, endedAt: null,
        };
        await this.journal.replay(submissionId, String(call.taskId), settled, true);
        replayed.add(call.taskId);
      }
      if (replayed.size > 0) {
        await h.commit(async (tx) => {
          const pending = await tx.doc(PendingSettlements, key, null);
          pending.calls = pending.calls.filter((call) => !replayed.has(call.taskId));
        }, context);
      }
      if ((status === "done" || status === "unanswered") && calls.length === replayed.size) {
        await this.journal.finalize(submissionId);
      }
    });
  }
}
