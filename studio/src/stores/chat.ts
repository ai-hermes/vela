import { create } from 'zustand';
import { ApiError, getRequest, listAgents, listRequests, submitRequest } from '@/api/client';
import { streamRequestEvents } from '@/api/sse';
import {
  isTerminalStatus,
  type ProgressSnapshot,
  type ProgressTool,
  type VelaRequest,
} from '@/api/types';
import { AGENTS, INITIAL_SESSIONS } from '@/data/mock';
import { mockStream, type StreamEvent } from '@/data/stream';
import {
  agentFromVela,
  formatTimestamp,
  mergeTools,
  pendingBlocks,
  groupSessions,
  newAggregateId,
  newRequestId,
  progressBlocks,
  sessionFromRequests,
  sessionStatus,
  terminalBlocks,
} from '@/data/vela';
import type { Agent, AssistantMessage, Block, Message, Session } from '@/data/types';
import { useAuthStore } from './auth';
import { useUiStore } from './ui';

export type DataSourceMode = 'mock' | 'vela';

interface ChatState {
  mode: DataSourceMode;
  ready: boolean;
  agents: Agent[];
  sessions: Session[];
  streamingSessionId: string | null;
  loadingSessionId: string | null;
  error: string | null;

  init: () => Promise<void>;
  setMode: (mode: DataSourceMode) => Promise<void>;
  refreshHistory: () => Promise<void>;
  loadSession: (sessionId: string) => Promise<void>;
  startSession: (prompt: string, agentId: string) => Promise<string>;
  sendInSession: (sessionId: string, prompt: string) => Promise<void>;
  removeSession: (sessionId: string) => void;
  abort: () => void;
}

let controller: AbortController | null = null;
const activeStreams = new Map<string, AbortController>();
const loadingSessions = new Set<string>();

function uid(prefix: string): string {
  return `${prefix}-${Math.random().toString(36).slice(2, 9)}`;
}

function nowLabel(): string {
  const d = new Date();
  const pad = (n: number) => String(n).padStart(2, '0');
  return `${pad(d.getMonth() + 1)}-${pad(d.getDate())} ${pad(d.getHours())}:${pad(d.getMinutes())}`;
}

function patchSession(
  sessions: Session[],
  sessionId: string,
  patch: (session: Session) => Session,
): Session[] {
  return sessions.map((session) => (session.id === sessionId ? patch(session) : session));
}

function patchAssistant(
  sessions: Session[],
  sessionId: string,
  messageId: string,
  patch: (message: AssistantMessage) => AssistantMessage,
): Session[] {
  return patchSession(sessions, sessionId, (session) => ({
    ...session,
    messages: session.messages.map((message) =>
      message.id === messageId && message.role === 'assistant' ? patch(message) : message,
    ),
  }));
}

function upsertSession(sessions: Session[], next: Session): Session[] {
  const exists = sessions.some((session) => session.id === next.id);
  if (!exists) return [next, ...sessions];
  return sessions.map((session) => (session.id === next.id ? next : session));
}

function errorText(error: unknown): string {
  if (error instanceof ApiError) return `${error.message}（HTTP ${error.status}）`;
  if (error instanceof Error) return error.message;
  return String(error);
}

export const useChatStore = create<ChatState>((set, get) => {
  /* ------------------------------ mock 流式 ------------------------------ */

  const runMock = (sessionId: string, messageId: string, prompt: string) => {
    controller?.abort();
    controller = new AbortController();
    const signal = controller.signal;
    set({ streamingSessionId: sessionId, error: null });

    const onEvent = (event: StreamEvent) => {
      set((state) => ({
        sessions: patchAssistant(state.sessions, sessionId, messageId, (message) => {
          switch (event.type) {
            case 'block':
              return { ...message, blocks: [...message.blocks, event.block] };
            case 'step':
              return {
                ...message,
                blocks: message.blocks.map((block) =>
                  block.id === event.blockId && block.type === 'thinking'
                    ? { ...block, steps: [...block.steps, event.step] }
                    : block,
                ),
              };
            case 'step-done':
              return {
                ...message,
                blocks: message.blocks.map((block) =>
                  block.id === event.blockId && block.type === 'thinking'
                    ? {
                        ...block,
                        steps: block.steps.map((step) =>
                          step.id === event.stepId ? { ...step, done: true } : step,
                        ),
                      }
                    : block,
                ),
              };
            case 'delta':
              return {
                ...message,
                blocks: message.blocks.map((block) => {
                  if (block.id !== event.blockId) return block;
                  if (block.type === 'sql') return { ...block, code: block.code + event.delta };
                  if (block.type === 'answer') {
                    return { ...block, markdown: block.markdown + event.delta };
                  }
                  return block;
                }),
              };
            case 'block-done':
              return {
                ...message,
                blocks: message.blocks.map((block) =>
                  block.id === event.blockId && (block.type === 'sql' || block.type === 'answer')
                    ? { ...block, done: true }
                    : block,
                ),
              };
            case 'done':
              return { ...message, status: 'done' };
            default:
              return message;
          }
        }),
      }));
    };

    void mockStream(prompt, onEvent, signal)
      .catch(() => {
        set((state) => ({
          sessions: patchAssistant(state.sessions, sessionId, messageId, (message) => ({
            ...message,
            status: 'done',
          })),
        }));
      })
      .finally(() => {
        set((state) => ({
          streamingSessionId:
            state.streamingSessionId === sessionId ? null : state.streamingSessionId,
          sessions: patchSession(state.sessions, sessionId, (session) => ({
            ...session,
            status: 'idle',
            updatedAt: nowLabel(),
          })),
        }));
      });
  };

  /* ------------------------------ Vela 流式 ------------------------------ */

  const streamHandlers = (sessionId: string, messageId: string) => {
    let lastBlocks: Block[] = [];
    const applyBlocks = (blocks: Block[], status: AssistantMessage['status']) => {
      lastBlocks = blocks;
      set((state) => ({
        sessions: patchAssistant(state.sessions, sessionId, messageId, (message) => ({
          ...message,
          blocks,
          status,
        })),
      }));
    };
    const finish = (request: VelaRequest) => {
      applyBlocks(terminalBlocks(request, lastBlocks), 'done');
      set((state) => ({
        sessions: patchSession(state.sessions, sessionId, (session) => ({
          ...session,
          status: sessionStatus(request.status),
          updatedAt: formatTimestamp(request.updatedAt) || nowLabel(),
        })),
      }));
    };
    return {
      applyBlocks,
      finish,
      lastBlocks: () => lastBlocks,
      setLast: (blocks: Block[]) => {
        lastBlocks = blocks;
      },
    };
  };

  const handleStreamError = (
    sessionId: string,
    messageId: string,
    error: unknown,
    lastBlocks: Block[],
  ) => {
    const { applyBlocks } = streamHandlers(sessionId, messageId);
    if (error instanceof DOMException && error.name === 'AbortError') {
      applyBlocks([...lastBlocks, { type: 'notice', id: 'disconnected', text: '已停止接收更新，后台任务继续执行；刷新会话可恢复。', tone: 'info' }], 'done');
      return;
    }
    const message = errorText(error);
    applyBlocks(
      [...lastBlocks, { type: 'notice', id: 'connection-error', text: `无法接收更新：${message}。这不代表后台任务失败，刷新会话可恢复。`, tone: 'warning' }],
      'error',
    );
    set({ error: message });
  };

  const clearStreaming = (sessionId: string) => {
    set((state) => ({
      streamingSessionId: state.streamingSessionId === sessionId ? null : state.streamingSessionId,
    }));
  };


  const runVela = async (
    sessionId: string,
    messageId: string,
    agentId: string,
    aggregateId: string,
    prompt: string,
  ) => {
    controller?.abort();
    controller = new AbortController();
    const signal = controller.signal;
    set({ streamingSessionId: sessionId, error: null });

    const { applyBlocks, finish, lastBlocks: getLast } = streamHandlers(sessionId, messageId);

    try {
      const { request } = await submitRequest(agentId, {
        prompt,
        aggregateId,
        requestId: newRequestId(),
      });

      if (isTerminalStatus(request.status)) {
        finish(request);
        return;
      }

      applyBlocks(pendingBlocks(request), 'streaming');
      await followRequest(sessionId, messageId, request.id, signal);
    } catch (error) {
      handleStreamError(sessionId, messageId, error, getLast());
    } finally {
      clearStreaming(sessionId);
    }
  };

  /** 跟随一条已存在请求的 SSE（提交后、以及刷新历史时续订都用它） */
  const followRequest = async (
    sessionId: string,
    messageId: string,
    requestId: string,
    signal: AbortSignal,
  ) => {
    if (activeStreams.has(requestId)) return;
    const subscription = new AbortController();
    activeStreams.set(requestId, subscription);
    const streamSignal = AbortSignal.any([signal, subscription.signal]);
    const { applyBlocks, finish, lastBlocks: getLast, setLast } = streamHandlers(sessionId, messageId);
    let terminal = false;
    let lastEventId: string | undefined;
    let seenTools: ProgressTool[] = [];
    try {
      while (!streamSignal.aborted && !terminal) {
      await streamRequestEvents({
        requestId,
        signal: streamSignal,
        lastEventId,
        onProgress: (progress: ProgressSnapshot) => {
          seenTools = mergeTools(seenTools, progress.tools);
          applyBlocks(progressBlocks({ ...progress, tools: seenTools }), 'streaming');
        },
        onEvent: (next: VelaRequest, eventId?: string) => {
          if (eventId) lastEventId = eventId;
          if (isTerminalStatus(next.status)) {
            terminal = true;
            finish(next);
            return;
          }
          if (next.lastError) {
            const kept = getLast().filter((block) => block.type !== 'notice');
            setLast(kept);
            applyBlocks(
              [...kept, { type: 'notice', id: 'notice-retry', text: next.lastError, tone: 'warning' }],
              'streaming',
            );
          }
        },
      }).catch((error: unknown) => {
        if (streamSignal.aborted || (error instanceof ApiError && [401, 403, 404].includes(error.status))) throw error;
        // Transport failure is not an Actor failure. Reconcile with authoritative request state.
      });
      if (terminal || streamSignal.aborted) break;
      const current = await getRequest(requestId).then((response) => response.request).catch((error: unknown) => {
        if (error instanceof ApiError && [401, 403, 404].includes(error.status)) throw error;
        return null;
      });
      if (current && isTerminalStatus(current.status)) {
        terminal = true;
        finish(current);
        break;
      }
      applyBlocks([
        ...getLast().filter((block) => block.type !== 'notice'),
        { type: 'notice', id: 'connection', text: '连接中断，正在重新连接；服务端任务仍在执行。', tone: 'info' },
      ], 'streaming');
      await new Promise<void>((resolve, reject) => {
        const onAbort = () => { clearTimeout(timer); reject(new DOMException('Aborted', 'AbortError')); };
        const timer = setTimeout(() => { streamSignal.removeEventListener('abort', onAbort); resolve(); }, 1000);
        streamSignal.addEventListener('abort', onAbort, { once: true });
      });
      }
    } catch (error) {
      handleStreamError(sessionId, messageId, error, getLast());
    } finally {
      activeStreams.delete(requestId);
      clearStreaming(sessionId);
    }
  };

  /* ------------------------------ 公共 ------------------------------ */

  const appendTurn = (sessionId: string, prompt: string) => {
    const userMessage: Message = {
      id: uid('m'),
      role: 'user',
      createdAt: nowLabel(),
      text: prompt,
    };
    const assistantMessage: AssistantMessage = {
      id: uid('m'),
      role: 'assistant',
      createdAt: nowLabel(),
      status: 'streaming',
      blocks: [],
    };
    set((state) => ({
      sessions: patchSession(state.sessions, sessionId, (session) => ({
        ...session,
        updatedAt: nowLabel(),
        status: 'running',
        messages: [...session.messages, userMessage, assistantMessage],
      })),
    }));
    return assistantMessage.id;
  };

  const ensureAgent = (agents: Agent[]) => {
    const ui = useUiStore.getState();
    if (agents.some((agent) => agent.id === ui.agentId)) return;
    const preferred = agents.find((agent) => agent.isDefault && agent.enabled !== false) ?? agents[0];
    if (preferred) ui.setAgentId(preferred.id);
  };

  const loadVela = async () => {
    const [{ agents }, { items }] = await Promise.all([
      listAgents(),
      listRequests({ limit: 100 }),
    ]);
    const mapped = agents.map(agentFromVela);
    set((state) => ({ agents: mapped, sessions: groupSessions(items).map((session) => {
      const loaded = state.sessions.find((item) => item.id === session.id && item.hydrated);
      return loaded ?? session;
    }), ready: true, error: null }));
    ensureAgent(mapped);
  };

  return {
    mode: 'mock',
    ready: false,
    agents: AGENTS,
    sessions: INITIAL_SESSIONS,
    streamingSessionId: null,
    loadingSessionId: null,
    error: null,

    init: async () => {
      const env = import.meta.env.VITE_DATA_SOURCE ?? 'auto';
      await useAuthStore.getState().refreshSession();
      const auth = useAuthStore.getState();
      // A failed session lookup must never replace a real conversation with demo data.
      if (env !== 'mock' && !auth.backendReachable) {
        set({ mode: 'vela', ready: true, error: '无法确认登录状态，请检查连接后刷新。未切换到演示数据。' });
        return;
      }
      const wantVela = env === 'vela' || (env === 'auto' && !!auth.tenantSession);
      await get().setMode(wantVela ? 'vela' : 'mock');
    },

    setMode: async (mode) => {
      controller?.abort();
      for (const subscription of activeStreams.values()) subscription.abort();
      if (mode === 'mock') {
        set({
          mode: 'mock',
          ready: true,
          agents: AGENTS,
          sessions: INITIAL_SESSIONS,
          streamingSessionId: null,
          error: null,
        });
        ensureAgent(AGENTS);
        return;
      }

      set({ mode: 'vela', ready: false, error: null, sessions: [], streamingSessionId: null });
      try {
        await loadVela();
      } catch (error) {
        // 不静默回落演示数据：保留 Vela 模式并提示错误，用户可在「数据源与账号」里重试或手动切回。
        set({ mode: 'vela', ready: true, error: `无法接入 Vela：${errorText(error)}` });
      }
    },

    refreshHistory: async () => {
      if (get().mode !== 'vela') return;
      try {
        const { items } = await listRequests({ limit: 100 });
        const grouped = groupSessions(items);
        set((state) => {
          const local = new Map(state.sessions.map((session) => [session.id, session]));
          const merged = grouped.map((session) => {
            const existing = local.get(session.id);
            // 保留已加载完整对话 / 正在流式的本地会话
            if (existing && (existing.hydrated || state.streamingSessionId === session.id)) {
              return { ...session, messages: existing.messages, hydrated: existing.hydrated };
            }
            return session;
          });
          const known = new Set(grouped.map((session) => session.id));
          const extra = state.sessions.filter(
            (session) => !known.has(session.id) && state.streamingSessionId === session.id,
          );
          return { sessions: [...extra, ...merged] };
        });
      } catch (error) {
        set({ error: errorText(error) });
      }
    },

    loadSession: async (sessionId) => {
      if (get().mode !== 'vela') return;
      const existing = get().sessions.find((session) => session.id === sessionId);
      if (existing?.hydrated || loadingSessions.has(sessionId)) return;
      loadingSessions.add(sessionId);
      set({ loadingSessionId: sessionId });
      try {
        const { items } = await listRequests({ aggregateId: sessionId, limit: 100 });
        const session = sessionFromRequests(sessionId, items);
        if (session) {
          set((state) => ({ sessions: upsertSession(state.sessions, session) }));
          // 还没结束的请求：续订 SSE，刷新页面也能接着看
          for (const item of items) {
            if (isTerminalStatus(item.status)) continue;
            set({ streamingSessionId: sessionId });
            void followRequest(sessionId, `a-${item.id}`, item.id, new AbortController().signal);
          }
        }
      } catch (error) {
        set({ error: errorText(error) });
      } finally {
        loadingSessions.delete(sessionId);
        set({ loadingSessionId: null });
      }
    },

    startSession: async (prompt, agentId) => {
      if (get().mode === 'mock') {
        const id = uid('s');
        const session: Session = {
          id,
          agentId,
          title: prompt.trim().slice(0, 28) || '新对话',
          updatedAt: nowLabel(),
          status: 'running',
          messages: [],
          hydrated: true,
        };
        set((state) => ({ sessions: [session, ...state.sessions] }));
        const messageId = appendTurn(id, prompt);
        runMock(id, messageId, prompt);
        return id;
      }

      const aggregateId = newAggregateId();
      const session: Session = {
        id: aggregateId,
        aggregateId,
        agentId,
        title: prompt.trim().slice(0, 28) || '新对话',
        updatedAt: nowLabel(),
        status: 'running',
        messages: [],
        hydrated: true,
      };
      set((state) => ({ sessions: [session, ...state.sessions] }));
      const messageId = appendTurn(aggregateId, prompt);
      void runVela(aggregateId, messageId, agentId, aggregateId, prompt);
      return aggregateId;
    },

    sendInSession: async (sessionId, prompt) => {
      const session = get().sessions.find((item) => item.id === sessionId);
      if (!session) return;
      const messageId = appendTurn(sessionId, prompt);
      if (get().mode === 'mock') {
        runMock(sessionId, messageId, prompt);
        return;
      }
      void runVela(
        sessionId,
        messageId,
        session.agentId,
        session.aggregateId ?? sessionId,
        prompt,
      );
    },

    removeSession: (sessionId) => {
      set((state) => ({ sessions: state.sessions.filter((session) => session.id !== sessionId) }));
    },

    abort: () => {
      for (const subscription of activeStreams.values()) subscription.abort();
      controller?.abort();
      controller = null;
    },
  };
});
