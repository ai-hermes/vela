/**
 * A local, file-backed conversation-history store.
 *
 * Phase 2 no longer passes this object to the SDK as a `Session`. Reason (evidence in the design
 * doc §0.9): a `RunState` produced by a **session-bound** run cannot be restored — the SDK rejects it
 * with `Serialized output guardrail session transaction authority cannot be resumed safely` — so a
 * session-bound adapter could never honour `wake`. Instead the adapter reads the accumulated input
 * items, passes them to `Runner.run` as explicit input, and persists `RunState.history` after the
 * run. The storage shape is unchanged (`<stateRoot>/openai-agents/<conversationId>/session.jsonl`,
 * one `AgentInputItem` per line, outside the agent workspace) and it still implements the SDK `Session` interface so it remains a
 * drop-in history store and keeps the Phase 1 tests meaningful.
 *
 * Decision C① still holds: the adapter never uses a hosted OpenAI session.
 *
 * Writes are read-modify-write under a per-file lock with `fsync` + atomic rename. A crash-truncated
 * final line is dropped and the file healed; a complete corrupt line throws.
 */

import type { AgentInputItem, Session } from "@openai/agents";
import { KeyedLock, atomicWrite, readJsonlTolerant, serializeJsonl } from "./store.js";

export class FileSession implements Session {
  private readonly lock = new KeyedLock();

  constructor(
    private readonly sessionFile: string,
    private readonly sessionId: string,
  ) {}

  async getSessionId(): Promise<string> {
    return this.sessionId;
  }

  async getItems(limit?: number): Promise<AgentInputItem[]> {
    const items = await this.read();
    if (limit === undefined || limit >= items.length) return items;
    return items.slice(items.length - Math.max(0, limit));
  }

  async addItems(items: AgentInputItem[]): Promise<void> {
    if (items.length === 0) return;
    await this.lock.run(this.sessionFile, async () => {
      const existing = await this.readUnlocked();
      await this.writeUnlocked([...existing, ...items]);
    });
  }

  /**
   * Replace the whole history with `items`. Used after a run (and after a resumed run) to persist
   * `RunState.history` in one atomic write, so the stored history always matches what the next run
   * will be given as input.
   */
  async replaceAll(items: AgentInputItem[]): Promise<void> {
    await this.lock.run(this.sessionFile, async () => {
      await this.writeUnlocked([...items]);
    });
  }

  async popItem(): Promise<AgentInputItem | undefined> {
    return this.lock.run(this.sessionFile, async () => {
      const existing = await this.readUnlocked();
      const item = existing.pop();
      if (item !== undefined) await this.writeUnlocked(existing);
      return item;
    });
  }

  async clearSession(): Promise<void> {
    await this.lock.run(this.sessionFile, async () => {
      await this.writeUnlocked([]);
    });
  }

  /** Number of persisted items; used by tests and diagnostics. */
  async size(): Promise<number> {
    return (await this.read()).length;
  }

  private async read(): Promise<AgentInputItem[]> {
    return this.lock.run(this.sessionFile, () => this.readUnlocked());
  }

  private async readUnlocked(): Promise<AgentInputItem[]> {
    const { records } = await readJsonlTolerant<AgentInputItem>(this.sessionFile, { heal: true });
    return records;
  }

  private async writeUnlocked(items: AgentInputItem[]): Promise<void> {
    await atomicWrite(this.sessionFile, serializeJsonl(items));
  }
}

/** Factory used by the adapter; keeps the file location in one place. */
export function createFileSession(sessionFile: string, sessionId: string): FileSession {
  return new FileSession(sessionFile, sessionId);
}
