/**
 * Local durable directory persistence for the OpenAI adapter (Phase 2).
 *
 * Layout (state root = `VELA_STATE_DIR` or `$HOME/.vela-state`; workspace root = `VELA_WORKSPACE_ROOT`
 * or `$HOME/workspace`). Metadata lives **outside** the agent workspace so a file tool confined to
 * `<workspaceRoot>/<conversationId>` cannot reach it, not even through a relative hop:
 *
 *   <workspace>/<conversationId>/                       tool working directory (cwd for the agent)
 *   <state>/openai-agents/conversations.json            aggregateId -> conversationId
 *   <state>/openai-agents/submissions-index.json        submissionId -> conversationId (+ nextId)
 *   <state>/openai-agents/<conversationId>/session.jsonl        conversation history
 *   <state>/openai-agents/<conversationId>/submissions.json     every admitted submission
 *   <state>/openai-agents/<conversationId>/tools.jsonl          one retained tool record per line
 *   <state>/openai-agents/<conversationId>/runs/<id>.checkpoint.json  RunState + pending + receipts
 *   <state>/openai-agents/<conversationId>/runs/<id>.tool-executions.json  write-ahead tool records
 *
 * Every write is a temp-file + `fsync` + `rename` (durable on the same filesystem) under a per-path
 * async mutex, so a reader never sees a half-written file and concurrent appends do not interleave.
 *
 * Fault tolerance: a JSONL file whose final line was truncated by a crash (no trailing newline and
 * unparseable) is recovered by dropping the partial tail and rewriting the surviving records;
 * a *complete* corrupt line still throws with its path/line instead of being silently dropped.
 * These are the {@link FileWorkspaceStore} / {@link FileSessionStore} implementations of the
 * transport-neutral {@link WorkspaceStore} / {@link SessionStore} interfaces in `storage.js`, which
 * is the seam a future PostgreSQL backend implements (see the design doc §0.9).
 */

import { mkdir, open, readFile, rename, unlink, type FileHandle } from "node:fs/promises";
import { dirname, join } from "node:path";
import {
  ARTIFACT_ID_PATTERN,
  validateArtifactName,
  validateMediaType,
} from "../../artifact-store.js";
import type { RunUsage, ToolCallRecord } from "../../protocol.js";
import type { RunCheckpoint } from "./pending.js";
import type {
  SessionStore as SessionStorePort,
  StoredArtifact,
  StoredToolAuditSettlement,
  ToolExecutionRecord,
  ToolExecutionStart,
  WorkspaceStore as WorkspaceStorePort,
} from "./storage.js";
import type { CapturedToolCall, SubmissionRecord } from "./types.js";

/** Per-path async mutex. `run` serializes overlapping calls for the same key. */
export class KeyedLock {
  private readonly tails = new Map<string, Promise<unknown>>();

  run<T>(key: string, fn: () => Promise<T>): Promise<T> {
    const previous = this.tails.get(key) ?? Promise.resolve();
    const next = previous.then(fn, fn);
    // Keep the chain alive but never let a rejection poison the lock.
    const guard = next.then(
      () => undefined,
      () => undefined,
    );
    this.tails.set(key, guard);
    void guard.finally(() => {
      if (this.tails.get(key) === guard) this.tails.delete(key);
    });
    return next;
  }
}

// Shared across store instances so concurrent read-modify-write / CAS operations in one process
// serialize on the same file path even though the adapter constructs a store per call.
const sharedFileLock = new KeyedLock();

async function ensureDir(path: string): Promise<void> {
  await mkdir(path, { recursive: true });
}

/** Best-effort directory fsync so a `rename` survives a power loss. Unsupported on some platforms. */
async function fsyncDir(path: string): Promise<void> {
  let handle: FileHandle | undefined;
  try {
    handle = await open(path, "r");
    await handle.sync();
  } catch {
    /* directory fsync is a durability nicety, never a hard failure */
  } finally {
    await handle?.close().catch(() => undefined);
  }
}

/**
 * Atomically replace `path` with `content`: write a sibling temp file, `fsync` it, `rename` over the
 * target, then best-effort `fsync` the directory. A concurrent reader either sees the old or the new
 * file, never a partial one.
 */
export async function atomicWrite(path: string, content: string): Promise<void> {
  await ensureDir(dirname(path));
  const temp = `${path}.${process.pid}.${Math.random().toString(36).slice(2)}.tmp`;
  let handle: FileHandle | undefined;
  try {
    handle = await open(temp, "w");
    await handle.writeFile(content, "utf8");
    await handle.sync();
    await handle.close();
    handle = undefined;
    await rename(temp, path);
    await fsyncDir(dirname(path));
  } catch (error) {
    await handle?.close().catch(() => undefined);
    await unlink(temp).catch(() => undefined);
    throw error;
  }
}

async function readIfExists(path: string): Promise<string | undefined> {
  try {
    return await readFile(path, "utf8");
  } catch (error) {
    if ((error as NodeJS.ErrnoException).code === "ENOENT") return undefined;
    throw error;
  }
}

/** Parse JSON, throwing a path-qualified error instead of returning a default. */
export function parseJson<T>(path: string, text: string): T {
  try {
    return JSON.parse(text) as T;
  } catch (error) {
    throw new Error(`${path} is corrupt: ${(error as Error).message}`);
  }
}

export async function readJsonFile<T>(path: string): Promise<T | undefined> {
  const text = await readIfExists(path);
  if (text === undefined || text.trim() === "") return undefined;
  return parseJson<T>(path, text);
}

export async function writeJsonFile(path: string, value: unknown): Promise<void> {
  await atomicWrite(path, `${JSON.stringify(value)}\n`);
}

/** Read a JSONL file; each non-empty line is parsed and must be valid JSON. */
export async function readJsonl<T>(path: string): Promise<T[]> {
  const text = await readIfExists(path);
  if (text === undefined || text === "") return [];
  const out: T[] = [];
  const lines = text.split("\n");
  for (let index = 0; index < lines.length; index += 1) {
    const line = lines[index]!.trim();
    if (line === "") continue;
    try {
      out.push(JSON.parse(line) as T);
    } catch (error) {
      throw new Error(`${path}:${index + 1} is corrupt: ${(error as Error).message}`);
    }
  }
  return out;
}

export interface JsonlReadResult<T> {
  records: T[];
  /** True when the file ended in a partial (unparseable) line with no trailing newline. */
  truncatedTail: boolean;
}

/**
 * Read a JSONL file, tolerating a crash-truncated final line. A partial tail (missing trailing
 * newline and unparseable) is dropped, and with `heal: true` the file is atomically rewritten with
 * only the surviving records. A complete but corrupt line still throws.
 */
export async function readJsonlTolerant<T>(
  path: string,
  options: { heal?: boolean } = {},
): Promise<JsonlReadResult<T>> {
  const text = await readIfExists(path);
  if (text === undefined || text === "") return { records: [], truncatedTail: false };
  const endsWithNewline = text.endsWith("\n");
  const lines = text.split("\n");
  const records: T[] = [];
  let truncatedTail = false;
  for (let index = 0; index < lines.length; index += 1) {
    const line = lines[index]!.trim();
    if (line === "") continue;
    try {
      records.push(JSON.parse(line) as T);
    } catch (error) {
      const isLastSegment = index === lines.length - 1;
      if (isLastSegment && !endsWithNewline) {
        truncatedTail = true;
        break;
      }
      throw new Error(`${path}:${index + 1} is corrupt: ${(error as Error).message}`);
    }
  }
  if (truncatedTail && options.heal) await atomicWrite(path, serializeJsonl(records));
  return { records, truncatedTail };
}

export function serializeJsonl(values: readonly unknown[]): string {
  return values.map((value) => JSON.stringify(value)).join("\n") + (values.length > 0 ? "\n" : "");
}

// ---------------------------------------------------------------------------------------------
// Aggregate -> conversation mapping
// ---------------------------------------------------------------------------------------------

const AGGREGATE_ID_PATTERN = /^[a-z0-9]([-a-z0-9]{0,61}[a-z0-9])?$/;

/** Filesystem-safe aggregate id, same shape the pi adapter enforces. */
export function isValidAggregateId(value: unknown): value is string {
  return typeof value === "string" && AGGREGATE_ID_PATTERN.test(value);
}

/** Global submission index: a monotonically increasing id plus its conversation. */
export interface SubmissionIndex {
  nextId: number;
  entries: Record<string, string>;
}

export class FileWorkspaceStore implements WorkspaceStorePort {
  private readonly lock = sharedFileLock;

  constructor(private readonly adapterRoot: string) {}

  get conversationsFile(): string {
    return join(this.adapterRoot, "conversations.json");
  }

  get submissionsIndexFile(): string {
    return join(this.adapterRoot, "submissions-index.json");
  }

  /** Resolve (and create on first use) the conversation id for an aggregate id. */
  async resolveConversation(aggregateId: string, conversationId: string): Promise<void> {
    await this.lock.run(this.conversationsFile, async () => {
      const map = (await readJsonFile<Record<string, string>>(this.conversationsFile)) ?? {};
      if (map[aggregateId] === conversationId) return;
      map[aggregateId] = conversationId;
      await writeJsonFile(this.conversationsFile, map);
    });
  }

  async conversationFor(aggregateId: string): Promise<string | undefined> {
    const map = await readJsonFile<Record<string, string>>(this.conversationsFile);
    return map?.[aggregateId];
  }

  /** Allocate a globally unique submission id and bind it to its conversation. */
  async allocateSubmission(conversationId: string): Promise<number> {
    return this.lock.run(this.submissionsIndexFile, async () => {
      const index = (await readJsonFile<SubmissionIndex>(this.submissionsIndexFile)) ?? {
        nextId: 1,
        entries: {},
      };
      const id = Number.isSafeInteger(index.nextId) && index.nextId > 0 ? index.nextId : 1;
      index.nextId = id + 1;
      index.entries[String(id)] = conversationId;
      await writeJsonFile(this.submissionsIndexFile, index);
      return id;
    });
  }

  async conversationOfSubmission(submissionId: number): Promise<string | undefined> {
    const index = await readJsonFile<SubmissionIndex>(this.submissionsIndexFile);
    return index?.entries?.[String(submissionId)];
  }

  async listSubmissionRefs(): Promise<Array<{ submissionId: number; conversationId: string }>> {
    const index = await readJsonFile<SubmissionIndex>(this.submissionsIndexFile);
    return Object.entries(index?.entries ?? {})
      .map(([id, conversationId]) => ({ submissionId: Number(id), conversationId }))
      .filter((entry) => Number.isSafeInteger(entry.submissionId))
      .sort((a, b) => a.submissionId - b.submissionId);
  }
}

// ---------------------------------------------------------------------------------------------
// Per-conversation persistence
// ---------------------------------------------------------------------------------------------

export interface StoredToolCall {
  submissionId: number;
  record: ToolCallRecord;
}


export class FileSessionStore implements SessionStorePort {
  private readonly lock = sharedFileLock;
  readonly stateDir: string;
  readonly sessionFile: string;
  readonly submissionsFile: string;
  readonly toolsFile: string;
  readonly runsDir: string;
  readonly artifactsDir: string;

  constructor(
    readonly workspaceRoot: string,
    readonly stateRoot: string,
    readonly conversationId: string,
  ) {
    this.stateDir = join(stateRoot, "openai-agents", conversationId);
    this.sessionFile = join(this.stateDir, "session.jsonl");
    this.submissionsFile = join(this.stateDir, "submissions.json");
    this.toolsFile = join(this.stateDir, "tools.jsonl");
    this.runsDir = join(this.stateDir, "runs");
    this.artifactsDir = join(this.stateDir, "artifacts");
  }

  /** The agent's working directory for this conversation. */
  get cwd(): string {
    return join(this.workspaceRoot, this.conversationId);
  }

  async ensure(): Promise<void> {
    await ensureDir(this.cwd);
    await ensureDir(this.stateDir);
  }

  async readSubmissions(): Promise<SubmissionRecord[]> {
    await this.ensure();
    const records = (await readJsonFile<SubmissionRecord[]>(this.submissionsFile)) ?? [];
    return records.map(normalizeStoredSubmission);
  }

  async upsertSubmission(record: SubmissionRecord): Promise<void> {
    await this.updateSubmission(record);
  }

  async updateSubmission(
    record: SubmissionRecord,
    options: { onlyIfActive?: boolean; allowInterrupted?: boolean } = {},
  ): Promise<boolean> {
    await this.ensure();
    return this.lock.run(this.submissionsFile, async () => {
      const records = (await readJsonFile<SubmissionRecord[]>(this.submissionsFile)) ?? [];
      const at = records.findIndex((entry) => entry.submissionId === record.submissionId);
      if (options.onlyIfActive && at >= 0) {
        const status = records[at]!.status;
        const active =
          status === "running" || (options.allowInterrupted === true && status === "interrupted");
        if (!active) return false;
      }
      if (at >= 0) records[at] = record;
      else records.push(record);
      records.sort((a, b) => a.submissionId - b.submissionId);
      await writeJsonFile(this.submissionsFile, records);
      return true;
    });
  }

  async findByRequestId(requestId: string): Promise<SubmissionRecord | undefined> {
    // Admission deduplication must not create directories before validation.
    const records = await readJsonFile<SubmissionRecord[]>(this.submissionsFile);
    const record = records?.find((entry) => entry.requestId === requestId);
    return record === undefined ? undefined : normalizeStoredSubmission(record);
  }

  async findBySubmissionId(submissionId: number): Promise<SubmissionRecord | undefined> {
    const records = await this.readSubmissions();
    return records.find((entry) => entry.submissionId === submissionId);
  }

  async appendToolRecord(submissionId: number, record: ToolCallRecord): Promise<void> {
    await this.ensure();
    await this.lock.run(this.toolsFile, async () => {
      const { records } = await readJsonlTolerant<StoredToolCall>(this.toolsFile, { heal: true });
      records.push({ submissionId, record });
      await atomicWrite(this.toolsFile, serializeJsonl(records));
    });
  }

  async readToolRecords(submissionId: number): Promise<ToolCallRecord[]> {
    const { records } = await readJsonlTolerant<StoredToolCall>(this.toolsFile, { heal: true });
    return records.filter((entry) => entry.submissionId === submissionId).map((entry) => entry.record);
  }

  private toolExecutionsFile(submissionId: number): string {
    return join(this.runsDir, `${submissionId}.tool-executions.json`);
  }

  async readToolExecutions(submissionId: number): Promise<ToolExecutionRecord[]> {
    return (await readJsonFile<ToolExecutionRecord[]>(this.toolExecutionsFile(submissionId))) ?? [];
  }

  private toolAuditSettlementsFile(submissionId: number): string {
    return join(this.runsDir, `${submissionId}.tool-audit-settlements.json`);
  }

  async readToolAuditSettlements(submissionId: number): Promise<StoredToolAuditSettlement[]> {
    return (await readJsonFile<StoredToolAuditSettlement[]>(this.toolAuditSettlementsFile(submissionId))) ?? [];
  }

  async saveToolAuditSettlement(submissionId: number, settlement: StoredToolAuditSettlement): Promise<void> {
    const path = this.toolAuditSettlementsFile(submissionId);
    await this.lock.run(path, async () => {
      const records = await this.readToolAuditSettlements(submissionId);
      if (!records.some(({ identity }) => identity === settlement.identity)) {
        await writeJsonFile(path, [...records, settlement]);
      }
    });
  }

  async startToolExecution(
    submissionId: number,
    start: ToolExecutionStart,
    metadataFor: Parameters<SessionStorePort["startToolExecution"]>[2],
    hasRetainedResult = false,
  ): Promise<ToolExecutionRecord | undefined> {
    const path = this.toolExecutionsFile(submissionId);
    return this.lock.run(path, async () => {
      const records = await this.readToolExecutions(submissionId);
      const { callId, agentName, name, originalArgumentsDigest } = start;
      const group = records.filter((record) => record.callId === callId);
      const prior = group.find((record) => record.agentName === agentName
        && record.name === name && record.originalArgumentsDigest === originalArgumentsDigest);
      if (hasRetainedResult && group.length === 0) {
        return undefined;
      }
      if (prior) return prior;
      const occupied = new Set(records.map((record) => record.callIdentity));
      let callIdentity = callId;
      for (let suffix = 2; occupied.has(callIdentity); suffix++) {
        callIdentity = `${callId}#${suffix}`;
      }
      const started = { ...start, ...metadataFor(callIdentity), callIdentity, status: "started" } as const;
      await writeJsonFile(path, [...records, started]);
      return started;
    });
  }

  async updateStartedExecution(submissionId: number, before: ToolExecutionRecord, after: ToolExecutionRecord): Promise<boolean> {
    const path = this.toolExecutionsFile(submissionId);
    return this.lock.run(path, async () => {
      const records = await this.readToolExecutions(submissionId);
      const index = records.findIndex((entry) => entry.callIdentity === before.callIdentity);
      const current = records[index];
      if (current?.status !== "started" || current.recoveryAttempts !== before.recoveryAttempts
        || current.automaticReruns !== before.automaticReruns) return false;
      records[index] = after;
      await writeJsonFile(path, records);
      return true;
    });
  }

  async settleToolExecution(
    submissionId: number,
    callIdentity: string,
    result: CapturedToolCall & { status: "done" | "error" },
  ): Promise<void> {
    const path = this.toolExecutionsFile(submissionId);
    await this.lock.run(path, async () => {
      const records = await this.readToolExecutions(submissionId);
      const index = records.findIndex((record) => record.callIdentity === callIdentity);
      const prior = records[index];
      if (!prior) throw new Error(`Tool execution ${callIdentity} has no started record`);
      if (prior.status !== "started") return;
      records[index] = { ...prior, status: result.status, result };
      await writeJsonFile(path, records);
    });
  }

  private artifactFile(submissionId: number): string {
    return join(this.artifactsDir, `${submissionId}.json`);
  }

  async readArtifacts(submissionId: number): Promise<StoredArtifact[]> {
    const stored = await readJsonFile<unknown>(this.artifactFile(submissionId));
    if (!Array.isArray(stored)) return [];
    return stored.filter((value): value is StoredArtifact => {
      if (typeof value !== "object" || value === null || Array.isArray(value)) return false;
      const item = value as Record<string, unknown>;
      if (typeof item.artifactId !== "string" || !ARTIFACT_ID_PATTERN.test(item.artifactId)
        || typeof item.invocationKey !== "string" || typeof item.size !== "number"
        || !Number.isSafeInteger(item.size) || item.size < 0
        || typeof item.digest !== "string" || !/^sha256:[0-9a-f]{64}$/.test(item.digest)
        || typeof item.file !== "string" || item.file !== `${submissionId}/${item.artifactId}`
        || !item.invocationKey.startsWith(`${submissionId}:`)
        || typeof item.createdAt !== "number"
        || !Number.isSafeInteger(item.createdAt) || item.createdAt < 0) return false;
      try {
        validateArtifactName(item.name);
        validateMediaType(item.mediaType);
        return true;
      } catch {
        return false;
      }
    });
  }

  async appendArtifact(submissionId: number, artifact: StoredArtifact): Promise<StoredArtifact> {
    await this.ensure();
    return this.lock.run(this.artifactFile(submissionId), async () => {
      const records = await this.readArtifacts(submissionId);
      const replay = records.find((entry) => entry.invocationKey === artifact.invocationKey);
      if (replay !== undefined) return replay;
      if (records.some((entry) => entry.artifactId === artifact.artifactId)) {
        throw new Error(`artifact id collision for submission ${submissionId}`);
      }
      await writeJsonFile(this.artifactFile(submissionId), [...records, artifact]);
      return artifact;
    });
  }

  async deleteArtifacts(submissionId: number): Promise<void> {
    await unlink(this.artifactFile(submissionId)).catch((error) => {
      if ((error as NodeJS.ErrnoException).code !== "ENOENT") throw error;
    });
  }

  private checkpointFile(submissionId: number): string {
    return join(this.runsDir, `${submissionId}.checkpoint.json`);
  }

  async writeCheckpoint(submissionId: number, checkpoint: RunCheckpoint): Promise<void> {
    await this.lock.run(this.checkpointFile(submissionId), async () => {
      await writeJsonFile(this.checkpointFile(submissionId), checkpoint);
    });
  }

  async readCheckpoint(submissionId: number): Promise<RunCheckpoint | undefined> {
    return readJsonFile<RunCheckpoint>(this.checkpointFile(submissionId));
  }

  /**
   * Compare-and-swap is serialized by an in-process lock only. It is sufficient for the single
   * runtime process per Actor model; multi-process writers require a real database transaction
   * (a future PG `SessionStore`) or an OS-level lock.
   */
  async compareAndSwapCheckpoint(
    submissionId: number,
    expectedVersion: number,
    checkpoint: RunCheckpoint,
  ): Promise<boolean> {
    const path = this.checkpointFile(submissionId);
    return this.lock.run(path, async () => {
      const existing = await readJsonFile<RunCheckpoint>(path);
      const currentVersion = existing?.version ?? 0;
      if (currentVersion !== expectedVersion) return false;
      await writeJsonFile(path, checkpoint);
      return true;
    });
  }

  async writeRunState(submissionId: number, serialized: string): Promise<void> {
    await ensureDir(this.runsDir);
    await atomicWrite(join(this.runsDir, `${submissionId}.state.json`), serialized);
  }

  async readRunState(submissionId: number): Promise<string | undefined> {
    return readIfExists(join(this.runsDir, `${submissionId}.state.json`));
  }
}

/** Legacy names kept so existing wiring/tests import the concrete file backend unchanged. */
export { FileWorkspaceStore as WorkspaceStore, FileSessionStore as ConversationStore };

/**
 * Read-time compatibility for pre-v2 `usage` records persisted by earlier builds:
 * they stored a single opaque object `{requests,inputTokens,outputTokens,totalTokens}`.
 * Convert those to the v2 `RunUsage[]` shape (or drop an unrecognised object)
 * so old state never leaks a non-array `usage` on the wire.
 */
export function normalizeStoredSubmission(record: SubmissionRecord): SubmissionRecord {
  const raw = record.usage as unknown;
  if (raw === undefined || raw === null || Array.isArray(raw)) return record;
  if (typeof raw !== "object") {
    const { usage: _drop, ...rest } = record;
    return rest;
  }
  const legacy = raw as Record<string, unknown>;
  const input = legacy.inputTokens;
  const output = legacy.outputTokens;
  if (typeof input !== "number" || !Number.isFinite(input)
    || typeof output !== "number" || !Number.isFinite(output)) {
    const { usage: _drop, ...rest } = record;
    return rest;
  }
  const usage: RunUsage = {
    model: typeof legacy.model === "string" && legacy.model.trim() !== ""
      ? legacy.model
      : record.model,
    inputTokens: input,
    outputTokens: output,
  };
  if (typeof legacy.cachedInputTokens === "number" && Number.isFinite(legacy.cachedInputTokens)
    && legacy.cachedInputTokens > 0) {
    usage.cachedInputTokens = legacy.cachedInputTokens;
  }
  if (typeof legacy.reasoningTokens === "number" && Number.isFinite(legacy.reasoningTokens)
    && legacy.reasoningTokens > 0) {
    usage.reasoningTokens = legacy.reasoningTokens;
  }
  if (typeof legacy.requests === "number" && Number.isFinite(legacy.requests)) {
    usage.requests = legacy.requests;
  }
  return { ...record, usage: [usage] };
}
