/**
 * Local durable directory persistence for the OpenAI adapter (stage 1 of decision E①).
 *
 * Layout (root = `VELA_WORKSPACE_ROOT` or `$HOME/workspace`):
 *
 *   <root>/<conversationId>/                     tool working directory (cwd for the agent)
 *   <root>/<conversationId>/.openai-agents/
 *     session.jsonl                              SDK conversation memory (one item per line)
 *     submissions.json                           every admitted submission
 *     tools.jsonl                                one retained tool record per line
 *     runs/<submissionId>.state.json             serialized RunState (best-effort, not resumed)
 *   <root>/.openai-agents/conversations.json     aggregateId -> conversationId
 *
 * Every write is a temp-file + `rename` (atomic on the same filesystem) under a per-path async
 * mutex, so a reader never sees a half-written file and concurrent appends do not interleave.
 * A corrupt file throws with its path instead of being silently dropped.
 */

import { mkdir, readFile, rename, unlink, writeFile } from "node:fs/promises";
import { dirname, join } from "node:path";
import type { ToolCallRecord } from "../../protocol.js";
import type { SubmissionRecord } from "./types.js";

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

async function ensureDir(path: string): Promise<void> {
  await mkdir(path, { recursive: true });
}

export async function atomicWrite(path: string, content: string): Promise<void> {
  await ensureDir(dirname(path));
  const temp = `${path}.${process.pid}.${Math.random().toString(36).slice(2)}.tmp`;
  try {
    await writeFile(temp, content, "utf8");
    await rename(temp, path);
  } catch (error) {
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

export class WorkspaceStore {
  private readonly lock = new KeyedLock();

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
}

// ---------------------------------------------------------------------------------------------
// Per-conversation persistence
// ---------------------------------------------------------------------------------------------

export interface StoredToolCall {
  submissionId: number;
  record: ToolCallRecord;
}

export class ConversationStore {
  private readonly lock = new KeyedLock();
  readonly stateDir: string;
  readonly sessionFile: string;
  readonly submissionsFile: string;
  readonly toolsFile: string;
  readonly runsDir: string;

  constructor(
    readonly workspaceRoot: string,
    readonly conversationId: string,
  ) {
    this.stateDir = join(workspaceRoot, conversationId, ".openai-agents");
    this.sessionFile = join(this.stateDir, "session.jsonl");
    this.submissionsFile = join(this.stateDir, "submissions.json");
    this.toolsFile = join(this.stateDir, "tools.jsonl");
    this.runsDir = join(this.stateDir, "runs");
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
    return (await readJsonFile<SubmissionRecord[]>(this.submissionsFile)) ?? [];
  }

  async upsertSubmission(record: SubmissionRecord): Promise<void> {
    await this.ensure();
    await this.lock.run(this.submissionsFile, async () => {
      const records = (await readJsonFile<SubmissionRecord[]>(this.submissionsFile)) ?? [];
      const at = records.findIndex((entry) => entry.submissionId === record.submissionId);
      if (at >= 0) records[at] = record;
      else records.push(record);
      records.sort((a, b) => a.submissionId - b.submissionId);
      await writeJsonFile(this.submissionsFile, records);
    });
  }

  async findByRequestId(requestId: string): Promise<SubmissionRecord | undefined> {
    const records = await this.readSubmissions();
    return records.find((entry) => entry.requestId === requestId);
  }

  async findBySubmissionId(submissionId: number): Promise<SubmissionRecord | undefined> {
    const records = await this.readSubmissions();
    return records.find((entry) => entry.submissionId === submissionId);
  }

  async appendToolRecord(submissionId: number, record: ToolCallRecord): Promise<void> {
    await this.ensure();
    await this.lock.run(this.toolsFile, async () => {
      const records = await readJsonl<StoredToolCall>(this.toolsFile);
      records.push({ submissionId, record });
      await atomicWrite(this.toolsFile, serializeJsonl(records));
    });
  }

  async readToolRecords(submissionId: number): Promise<ToolCallRecord[]> {
    const records = await readJsonl<StoredToolCall>(this.toolsFile);
    return records.filter((entry) => entry.submissionId === submissionId).map((entry) => entry.record);
  }

  async writeRunState(submissionId: number, serialized: string): Promise<void> {
    await ensureDir(this.runsDir);
    await atomicWrite(join(this.runsDir, `${submissionId}.state.json`), serialized);
  }

  async readRunState(submissionId: number): Promise<string | undefined> {
    return readIfExists(join(this.runsDir, `${submissionId}.state.json`));
  }
}
