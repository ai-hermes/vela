/**
 * A local, file-backed SDK `Session`.
 *
 * Decision C①: the adapter never uses a hosted OpenAI session. Conversation memory lives in
 * `<conversationDir>/.openai-agents/session.jsonl` (one `AgentInputItem` per line) and survives a
 * process restart, so a new adapter instance reads the same history back. Writes are
 * read-modify-write under a per-file lock with an atomic rename; a corrupt line throws rather than
 * being dropped.
 *
 * Only the required `Session` methods are implemented (the optional run-context / transaction /
 * compaction hooks are intentionally absent).
 */

import type { AgentInputItem, Session } from "@openai/agents";
import { KeyedLock, atomicWrite, readJsonl, serializeJsonl } from "./store.js";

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
    return readJsonl<AgentInputItem>(this.sessionFile);
  }

  private async writeUnlocked(items: AgentInputItem[]): Promise<void> {
    await atomicWrite(this.sessionFile, serializeJsonl(items));
  }
}

/** Factory used by the adapter; keeps the file location in one place. */
export function createFileSession(sessionFile: string, sessionId: string): FileSession {
  return new FileSession(sessionFile, sessionId);
}
