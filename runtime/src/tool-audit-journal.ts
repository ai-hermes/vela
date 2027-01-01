import { createHash, randomUUID } from "node:crypto";
import { readFile } from "node:fs/promises";
import { resolve } from "node:path";
import type { PgDriver, PgSchema } from "pi-durable-pg";
import { atomicWrite, KeyedLock } from "./adapters/openai-agents/store.js";
import { HttpError } from "./harness/adapter.js";
import type { ToolCallRecord, ToolCallStatus } from "./protocol.js";
import { AUDITED_TOOLS } from "./tool-audit.js";

const INT64_MAX = (1n << 63n) - 1n;
const DEFAULT_CAPACITY = 1024;
const auditedNames = new Set<string>(AUDITED_TOOLS);
export const JOURNAL_ID = /^[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12}$/i;
export function parseAuditSequence(value: unknown): bigint | undefined {
  if (typeof value !== "string" || !/^\d{1,19}$/.test(value)) return undefined;
  const sequence = BigInt(value);
  return sequence <= INT64_MAX ? sequence : undefined;
}

const outcomes = {
  done: "success", blocked: "denied", error: "failure", aborted: "failure",
  interrupted: "failure", unavailable: "failure",
} as const;
type FinalStatus = keyof typeof outcomes;
export type ToolAuditSettlement = Pick<ToolCallRecord, "name" | "status" | "isError" | "endedAt">;
type Event = {
  seq: string;
  callId: string;
  name: string;
  endedAt: number | null;
  status: FinalStatus;
  result: "success" | "failure" | "denied";
};
type Slot = Event | { seq: string; through: string };
type State = {
  journalId: string;
  highWatermark: string;
  finalSeq: string | null;
  ackedThrough: string;
  writeFailures: string;
  capacity: number;
  settled: string[];
  slots: Slot[];
};

export class ToolAuditConflict extends HttpError {
  constructor(message: string, readonly metadata: Record<string, string> = {}) {
    super(409, message);
  }
}
function journalGap(state?: Partial<State>): ToolAuditConflict {
  const metadata: Record<string, string> = {};
  if (typeof state?.journalId === "string" && JOURNAL_ID.test(state.journalId)) metadata.journalId = state.journalId;
  const failures = parseAuditSequence(state?.writeFailures);
  if (failures !== undefined) metadata.writeFailures = String(failures);
  return new ToolAuditConflict("tool audit journal gap", metadata);
}
function decodeState(value: unknown): State {
  const state = value as State | undefined;
  if (!state || typeof state.journalId !== "string" || !JOURNAL_ID.test(state.journalId)
    || parseAuditSequence(state.highWatermark) === undefined || parseAuditSequence(state.ackedThrough) === undefined
    || BigInt(state.ackedThrough) > BigInt(state.highWatermark)
    || parseAuditSequence(state.writeFailures) === undefined || !Number.isSafeInteger(state.capacity) || state.capacity < 1
    || (state.finalSeq !== null && state.finalSeq !== state.highWatermark)
    || !Array.isArray(state.settled) || !Array.isArray(state.slots)) throw journalGap(state);
  return state;
}

interface Store {
  read(id: number): Promise<State | undefined>;
  update(id: number, change: (state: State | undefined) => State): Promise<State>;
}

export function memoryToolAuditStore(): Store {
  const states = new Map<number, State>();
  return {
    async read(id) { return states.get(id); },
    async update(id, change) {
      const state = change(states.get(id));
      states.set(id, state);
      return state;
    },
  };
}

const fileLock = new KeyedLock(); // Like the adapter store, one actor process owns the file tree.
const hash = (value: string) => createHash("sha256").update(value).digest("hex");
export function fileToolAuditStore(root: string, harnessId: string): Store {
  const path = (id: number) => resolve(root, "tool-audit", hash(harnessId), `${id}.json`);
  async function read(id: number) {
    let text: string;
    try { text = await readFile(path(id), "utf8"); }
    catch (error) {
      if ((error as NodeJS.ErrnoException).code === "ENOENT") return undefined;
      throw error;
    }
    let value: unknown;
    try { value = JSON.parse(text); }
    catch { throw journalGap(); }
    return decodeState(value);
  }
  return {
    read,
    update: (id, change) => fileLock.run(path(id), async () => {
      const before = await read(id);
      const after = change(before);
      if (after !== before) await atomicWrite(path(id), JSON.stringify(after));
      return after;
    }),
  };
}

export function toolAuditTable(schema: PgSchema): string {
  return `${schema.quotedSchema}.tool_audit_journals`;
}
export function postgresToolAuditStore(driver: PgDriver, schema: PgSchema, harnessId: string): Store {
  const table = toolAuditTable(schema);
  async function read(id: number, executor = driver.reader) {
    const { rows } = await executor.query<{ state: unknown }>(
      `SELECT state FROM ${table} WHERE harness_id = $1 AND submission_id = $2`, [harnessId, id]);
    return rows.length ? decodeState(rows[0].state) : undefined;
  }
  return {
    read,
    update: (id, change) => driver.writeTransaction(async (tx) => {
      await tx.query("SELECT pg_advisory_xact_lock(hashtextextended($1, 0))", [JSON.stringify([table, harnessId, id])]);
      const before = await read(id, tx);
      const after = change(before);
      if (after !== before) {
        await tx.query(`INSERT INTO ${table} (harness_id, submission_id, state) VALUES ($1, $2, $3)
          ON CONFLICT (harness_id, submission_id) DO UPDATE SET state = EXCLUDED.state`, [harnessId, id, after]);
      }
      return after;
    }),
  };
}

function finalStatus(status: ToolCallStatus, irrevocable: boolean): status is FinalStatus {
  if (status === "interrupted" || status === "unavailable") return irrevocable;
  return Object.hasOwn(outcomes, status);
}
function retained(state: State): number {
  return state.slots.filter((slot) => slot && typeof slot === "object" && "callId" in slot).length;
}
function checkTail(state: State, cursor: bigint): void {
  if (cursor > BigInt(state.highWatermark)) {
    throw new ToolAuditConflict("tool audit sequence exceeds high watermark", {
      journalId: state.journalId, highWatermark: state.highWatermark,
    });
  }
}

// Yield only the readable prefix, clipping the first gap when the cursor falls inside it.
function* prefix(state: State, after: bigint) {
  let next = after + 1n;
  const tail = BigInt(state.highWatermark);
  for (const [index, slot] of state.slots.entries()) {
    if (!slot || typeof slot !== "object") return;
    const start = parseAuditSequence(slot.seq);
    const end = "through" in slot ? parseAuditSequence(slot.through) : start;
    if (start === undefined || end === undefined || end < start || end > tail || start > next) return;
    if (end < next) continue;
    if (!("through" in slot) && (!/^call_[a-f0-9]{64}$/.test(slot.callId) || !auditedNames.has(slot.name)
      || !finalStatus(slot.status, true) || (slot.endedAt !== null && !Number.isSafeInteger(slot.endedAt))
      || (slot.result !== outcomes[slot.status] && !(slot.status === "done" && slot.result === "failure")))) return;
    yield { slot, start: next, end, index };
    next = end + 1n;
  }
}

export class ToolAuditJournal {
  private readonly writes = new KeyedLock();
  private readonly failures = new Map<number, bigint>();
  private readonly capacity: number;
  private fault: string | undefined;

  // Only fixture callers pass their environment. Production readers use the persisted capacity.
  constructor(private readonly store: Store, fixture?: NodeJS.ProcessEnv) {
    this.fault = fixture?.VELA_TEST_AUDIT_FAULT;
    if (this.fault !== undefined && !["fail_next_write", "crash_before_failure_flush"].includes(this.fault)) {
      throw new Error("Invalid VELA_TEST_AUDIT_FAULT");
    }
    const cap = fixture?.VELA_TEST_AUDIT_JOURNAL_CAP;
    if (cap !== undefined && cap !== "1") throw new Error("Invalid VELA_TEST_AUDIT_JOURNAL_CAP");
    this.capacity = cap === "1" ? 1 : DEFAULT_CAPACITY;
  }

  private update(id: number, change: (state: State) => State) {
    return this.store.update(id, (state) => change(state ?? {
      journalId: randomUUID(), highWatermark: "0", finalSeq: null, ackedThrough: "0",
      writeFailures: "0", capacity: this.capacity, settled: [], slots: [],
    }));
  }

  private async snapshot(id: number) {
    return await this.store.read(id) ?? await this.update(id, (state) => state);
  }

  /** Replay a durable settlement with the same identity. A rejection leaves it eligible for retry. */
  async settle(id: number, identity: string, tool: ToolAuditSettlement,
    irrevocable = false): Promise<void> {
    const { name, status, isError } = tool;
    const endedAt = Number.isSafeInteger(tool.endedAt) ? tool.endedAt : null;
    if (!auditedNames.has(name) || !finalStatus(status, irrevocable)) return;
    if (!identity) throw new Error("Tool settlement requires a stable identity");
    const callId = `call_${hash(identity)}`;
    await this.writes.run(String(id), async () => {
      let crash = false;
      try {
        await this.update(id, (state) => {
          if (state.settled.includes(callId)) return state;
          if (state.finalSeq !== null) throw new Error("Tool audit journal is finalized");
          if (this.fault) {
            crash = this.fault === "crash_before_failure_flush";
            this.fault = undefined;
            throw new Error("Injected tool audit write failure");
          }
          const seq = String(BigInt(state.highWatermark) + 1n);
          if (parseAuditSequence(seq) === undefined) throw new Error("Tool audit sequence exhausted");
          const slots = [...state.slots];
          const last = slots.at(-1);
          if (retained(state) < state.capacity) {
            slots.push({ seq, callId, name, endedAt, status, result: status === "done" && isError ? "failure" : outcomes[status] });
          } else if (last && "through" in last) {
            slots[slots.length - 1] = { ...last, through: seq };
          } else {
            slots.push({ seq, through: seq });
          }
          return { ...state, highWatermark: seq, settled: [...state.settled, callId], slots };
        });
      } catch (error) {
        if (crash) process.exit(1);
        this.failures.set(id, (this.failures.get(id) ?? 0n) + 1n);
        throw error;
      } finally {
        await this.flushFailures(id);
      }
    });
  }

  async replay(id: number, identity: string, tool: ToolAuditSettlement, irrevocable: boolean): Promise<void> {
    try {
      await this.settle(id, identity, tool, irrevocable);
    } catch {
      // The adapter retains the durable settlement if storage is still unavailable.
      await this.settle(id, identity, tool, irrevocable);
    }
  }

  private async flushFailures(id: number) {
    const pending = this.failures.get(id);
    if (pending === undefined) return;
    try {
      await this.update(id, (state) => {
        const total = BigInt(state.writeFailures) + pending;
        return { ...state, writeFailures: String(total < INT64_MAX ? total : INT64_MAX) };
      });
      this.failures.delete(id);
    } catch {
      console.error(JSON.stringify({ event: "tool-audit-failure-flush-failed", submissionId: id }));
    }
  }

  /** Call once the submission is terminal and all of its durable settlements have been replayed. */
  async finalize(id: number): Promise<void> {
    await this.writes.run(String(id), async () => {
      await this.update(id, (state) => state.finalSeq === null ? { ...state, finalSeq: state.highWatermark } : state);
      await this.flushFailures(id);
    });
  }

  async page(id: number, after: bigint, limit: number) {
    const state = await this.snapshot(id);
    checkTail(state, after);
    if (after < BigInt(state.ackedThrough)) throw new ToolAuditConflict("tool audit cursor was compacted");
    const events: Event[] = [];
    let droppedSinceSeq: string | null = null;
    let droppedCount = "0";
    for (const { slot, start, end } of prefix(state, after)) {
      if ("through" in slot) {
        droppedSinceSeq = String(start);
        droppedCount = String(end - start + 1n);
        break;
      }
      if (events.length === limit) break;
      const { seq, callId, name, endedAt, status, result } = slot;
      events.push({ seq, callId, name, endedAt, status, result });
    }
    if (!events.length && droppedSinceSeq === null && after < BigInt(state.highWatermark)) throw journalGap(state);
    return {
      journalId: state.journalId, events, highWatermark: state.highWatermark, finalSeq: state.finalSeq,
      writeFailures: state.writeFailures, capacity: String(state.capacity), retained: String(retained(state)),
      droppedSinceSeq, droppedCount,
    };
  }

  async ack(id: number, journalId: string, through: bigint) {
    await this.snapshot(id);
    const state = await this.update(id, (state) => {
      if (journalId !== state.journalId) {
        throw new ToolAuditConflict("tool audit journal mismatch", { journalId: state.journalId });
      }
      checkTail(state, through);
      const confirmed = BigInt(state.ackedThrough);
      if (through <= confirmed) return state;
      for (const { slot, end, index } of prefix(state, confirmed)) {
        if (end < through) continue;
        const slots = state.slots.slice(index + 1);
        if (end > through) slots.unshift({ ...slot, seq: String(through + 1n) });
        return { ...state, ackedThrough: String(through), slots };
      }
      throw journalGap(state);
    });
    return { ackedThrough: state.ackedThrough };
  }
}
