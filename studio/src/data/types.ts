import type { PendingInput } from '../api/types.ts';

/** Server-backed view models used by Studio. */

export interface Agent {
  id: string;
  name: string;
  description: string;
  avatarText: string;
  accent: string;
  /** Vela 接入后：Agent 是否启用 */
  enabled?: boolean;
  isDefault?: boolean;
  /** 隔离策略：shared / dedicated（控制面返回） */
  isolationPolicy?: 'shared' | 'dedicated';
}

export interface ThinkingStep {
  id: string;
  title: string;
  detail?: string;
  done: boolean;
}

export type Block =
  | { type: 'thinking'; id: string; title: string; steps: ThinkingStep[] }
  | { type: 'recall'; id: string; summary: string; items: { label: string; count: number }[]; datasets: string[] }
  | { type: 'sql'; id: string; label: string; code: string; done: boolean }
  | { type: 'table'; id: string; label: string; columns: string[]; rows: string[][]; total?: string }
  | { type: 'chart'; id: string; title: string; unit: string; points: { x: string; y: number }[] }
  | { type: 'answer'; id: string; markdown: string; done: boolean }
  | { type: 'disclaimer'; id: string; text: string; actionLabel?: string }
  /* ---- 以下为接入 Vela 后由 progress / 终态映射出来的块 ---- */
  | { type: 'reasoning'; id: string; text: string; done: boolean }
  | {
      type: 'tools';
      id: string;
      tools: {
        callId: string;
        name: string;
        status: string;
        output?: string;
        elapsedMs?: number;
        droppedBytes?: number;
        droppedLines?: number;
      }[];
    }
  | { type: 'failure'; id: string; kind: string; reason?: string; lastError?: string }
  | { type: 'notice'; id: string; text: string; tone: 'info' | 'warning' }
  | {
      type: 'pendingInputs';
      id: string;
      requestId: string;
      agentId?: string;
      aggregateId?: string;
      inputs: PendingInput[];
      waiting: boolean;
    };

export interface UserMessage {
  id: string;
  role: 'user';
  createdAt: string;
  text: string;
}

export interface AssistantMessage {
  id: string;
  role: 'assistant';
  createdAt: string;
  status: 'streaming' | 'done' | 'error';
  blocks: Block[];
  /** Vela request id backing this assistant turn (used to refresh/cancel it). */
  requestId?: string;
  /** 会话超时等分割线，渲染在消息之后 */
  expiredNote?: string;
}

export type Message = UserMessage | AssistantMessage;

export interface Session {
  id: string;
  agentId: string;
  title: string;
  updatedAt: string;
  status: 'idle' | 'running' | 'failed';
  messages: Message[];
  /** Vela：会话 = 一个 aggregateId（同 aggregate 的请求共享上下文） */
  aggregateId?: string;
  /** 历史列表里的请求尚未加载完整对话 */
  hydrated?: boolean;
}

export interface PromptTemplate {
  id: string;
  title: string;
  summary: string;
  category: string;
  uses: number;
  author: string;
  favorited: boolean;
  mine: boolean;
  featured: boolean;
}

export interface ScheduledTemplate {
  id: string;
  title: string;
  description: string;
  cover: 'report' | 'brief' | 'sync' | 'chat';
}

export interface ScheduledTask {
  id: string;
  name: string;
  agent: string;
  cron: string;
  lastRun: string;
  status: 'success' | 'failed' | 'running' | 'paused';
  nextRun: string;
}

export interface RunRecord {
  id: string;
  taskName: string;
  startedAt: string;
  duration: string;
  status: 'success' | 'failed' | 'running';
  summary: string;
}

export interface Artifact {
  id: string;
  name: string;
  kind: 'table' | 'chart' | 'report' | 'file';
  session: string;
  updatedAt: string;
  favorite: boolean;
  archived: boolean;
  size: string;
}

export interface Skill {
  id: string;
  name: string;
  description: string;
  tags: string[];
  installs: string;
  official: boolean;
  featured: boolean;
  mine: boolean;
  isNew?: boolean;
  verified?: boolean;
  icon: string;
}
