/**
 * v2 §7.6 per-submission model persistence and pi-durable's conversation-model handoff.
 *
 * pi-durable resolves a conversation's model from `pi.agent` when a run prepares, while the wire
 * contract fixes the model per submission. The runtime therefore stores each submission's
 * effective model in {@link SubmissionModelDoc}, remembers the conversation's deployment default
 * in {@link ConversationModelDefaultDoc} (so an explicit model never becomes the next submission's
 * default), and sets `pi.agent.model` to the active submission's model in the same commit that
 * starts its run. When another submission is already queued behind an answered run, the
 * `afterRun` hook starts {@link SetNextModelTask} to switch `pi.agent.model` to the next queued
 * submission's persisted model before pi-durable places it.
 */

import {
  configure, defineDocFamily, defineExtension, defineTask, GenerationTask, hook, hookTask, InboxDoc,
  type ConversationId, type HookApi, type InboxState, type Registry, type Tx,
} from "@earendil-works/pi-durable";
import type { Context } from "@earendil-works/chord/context";
import type { ModelRef } from "../../protocol.js";
import { toPiModelRef } from "../../llm.js";

export type StoredSubmissionModel = { model?: ModelRef };
export type StoredConversationModelDefault = { model?: ModelRef };

/** One effective model per submission, written in the admission commit. */
export const SubmissionModelDoc = defineDocFamily<StoredSubmissionModel, StoredSubmissionModel>({
  kind: "vela.submission-model",
  version: 1,
  scope: "session",
  family: true,
  initial: (model) => model,
  checkpointWhen: () => true,
});

/**
 * The model a submission without an explicit `model` uses in this conversation. Kept separately
 * from `pi.agent.model`, which is switched per run to honor explicit per-submission choices.
 */
export const ConversationModelDefaultDoc = defineDocFamily<StoredConversationModelDefault, StoredConversationModelDefault>({
  kind: "vela.conversation-model-default",
  version: 1,
  scope: "session",
  family: true,
  initial: (model) => model,
  checkpointWhen: () => true,
});

/** First queued user input at the next final boundary (steers/follow-ups are placed in inbox order). */
export function firstQueuedUserItem(items: InboxState["items"]) {
  return items.find((item) => item.mode === "steer" || item.mode === "followUp");
}

export async function configureConversationModel(
  tx: Tx,
  conversationId: ConversationId,
  model: ModelRef,
): Promise<void> {
  await configure(tx, conversationId, { model: toPiModelRef(model) });
}

/** Durable switch of `pi.agent.model` to the next queued submission's model. */
export const SetNextModelTask = defineTask<
  { model: ModelRef },
  { phase: "set" },
  null
>({
  name: "vela.set-next-run-model",
  version: 1,
  initial: () => ({ phase: "set" }),
  phases: {
    set: async (task, runtime, context) => {
      await runtime.commit(async (tx) => {
        await configureConversationModel(tx, runtime.conversationId, task.input.model);
        return { status: "terminal", outcome: { status: "completed", result: null } };
      }, context);
    },
  },
  abort: (_task, runtime, context) =>
    runtime.commit(() => ({ status: "terminal", outcome: { status: "aborted" } }), context),
});

async function nextQueuedModel(api: HookApi, context: Context): Promise<ModelRef | undefined> {
  const inbox = await api.snapshot(InboxDoc, api.conversationId, context);
  const next = firstQueuedUserItem(inbox?.items ?? []);
  if (next === undefined) return undefined;
  const doc = await api.snapshot(SubmissionModelDoc, String(next.id), context);
  return doc?.model;
}

export const submissionModelExtension = defineExtension({
  name: "vela.submission-model",
  tasks: [SetNextModelTask],
  hooks: [
    hook(GenerationTask, {
      async afterRun(_run, api, context) {
        const model = await nextQueuedModel(api, context);
        if (model === undefined) return undefined;
        return { tasks: [hookTask(SetNextModelTask, { model })] };
      },
    }),
  ],
});

/** Install the model-switch hook only when the runtime actually exposes more than one model. */
export function installSubmissionModelExtension(registry: Registry, multiModel: boolean): void {
  if (multiModel) registry.install(submissionModelExtension);
}
