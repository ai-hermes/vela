import { defineDocFamily, type Harness } from "@earendil-works/pi-durable";
import type { Context } from "@earendil-works/chord/context";

/** Age-based cleanup of private artifact bytes, never submission/artifact metadata. */

export const DEFAULT_ARTIFACT_RETENTION_DAYS = 7;
const DAY_MS = 24 * 60 * 60 * 1000;
const SWEEP_INTERVAL_MS = 60 * 60 * 1000;

export function artifactRetentionDays(env: NodeJS.ProcessEnv = process.env): number {
  const raw = env.VELA_ARTIFACT_RETENTION_DAYS;
  const trimmed = raw?.trim();
  if (trimmed === undefined || trimmed === "") return DEFAULT_ARTIFACT_RETENTION_DAYS;
  if (!/^[0-9]+$/.test(trimmed)) {
    throw new Error("VELA_ARTIFACT_RETENTION_DAYS must be a non-negative integer number of days");
  }
  const value = Number(trimmed);
  if (!Number.isSafeInteger(value) || value < 0) {
    throw new Error("VELA_ARTIFACT_RETENTION_DAYS must be a non-negative integer number of days");
  }
  return value;
}

export function artifactExpired(
  status: string, terminalAt: number, now: number, retentionDays: number,
): boolean {
  if (!Number.isSafeInteger(retentionDays) || retentionDays <= 0) return false;
  if (!["done", "error", "unanswered"].includes(status)) return false;
  return Number.isSafeInteger(terminalAt) && terminalAt >= 0
    && now - terminalAt >= retentionDays * DAY_MS;
}

/** pi-durable has no finish time: persist the first confirmed terminal observation. */
const ArtifactRetentionDoc = defineDocFamily<{ terminalAt: number }, number>({
  kind: "vela.artifact-retention", version: 1, scope: "session", family: true,
  initial: (terminalAt) => ({ terminalAt }), checkpointWhen: () => true,
});

export async function artifactTerminalAt(h: Harness, id: number, context: Context): Promise<number> {
  return artifactTerminalObservedAt(h, id, Date.now(), context);
}

/** Record `observedAt` only when this submission has no durable terminal timestamp yet. */
export async function artifactTerminalObservedAt(
  h: Harness, id: number, observedAt: number, context: Context,
): Promise<number> {
  const stored = await h.snapshot(ArtifactRetentionDoc, String(id), context);
  if (stored) return stored.terminalAt;
  return h.commit(async (tx) => (
    await tx.doc(ArtifactRetentionDoc, String(id), observedAt)
  ).terminalAt, context);
}

/** Best-effort sweep on startup and hourly, without overlapping work. */
export function scheduleArtifactRetention(
  sweep: (signal: AbortSignal) => Promise<void>,
  report: (error: unknown) => void,
): () => void {
  const stop = new AbortController();
  let running = false;
  const run = async () => {
    if (running || stop.signal.aborted) return;
    running = true;
    try { await sweep(stop.signal); }
    catch (error) { if (!stop.signal.aborted) report(error); }
    finally { running = false; }
  };
  const timer = setInterval(() => { void run(); }, SWEEP_INTERVAL_MS);
  timer.unref();
  void run();
  return () => {
    stop.abort();
    clearInterval(timer);
  };
}
