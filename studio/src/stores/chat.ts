import { create } from 'zustand';
import {
  ApiError,
  cancelRequest,
  getRequest,
  getRequestCapabilities,
  listAgents,
  listRequests,
  submitRequest,
} from '../api/client.ts';
import { streamRequestEvents } from '../api/sse.ts';
import {
  isTerminalStatus,
  type CancelState,
  type ProgressSnapshot,
  type ProgressTool,
  type VelaRequest,
} from '../api/types.ts';
import {
  agentFromVela,
  formatTimestamp,
  mergeTools,
  pendingBlocks,
  groupSessions,
  newAggregateId,
  newRequestId,
  progressBlocks,
  requestSnapshotBlocks,
  sessionFromRequests,
  sessionStatus,
  terminalBlocks,
} from '../data/vela.ts';
import type { Agent, AssistantMessage, Block, Message, Session } from '../data/types.ts';
import { isCancelSupported } from '../data/capabilities.ts';
import { useAuthStore } from './auth.ts';
import { useUiStore } from './ui.ts';

export type DataSourceMode = 'vela';

export interface StopSessionOutcome {
  /** 是否找到了活动请求并触发/保持取消流程 */
  requested: boolean;
  /** 同一请求已有取消在途，未重复发起 */
  pending?: boolean;
  state?: CancelState;
  error?: string;
  cancelledRequestIds: string[];
}

interface ChatState {
  mode: DataSourceMode;
  ready: boolean;
  agents: Agent[];
  sessions: Session[];
  streamingSessionId: string | null;
  loadingSessionId: string | null;
  error: string | null;
  /** requestId → capabilities.features.cancel supported; missing = unknown (fail closed). */
  requestCancelSupport: Record<string, boolean>;

  init: () => Promise<void>;
  setMode: (mode: DataSourceMode) => Promise<void>;
  refreshHistory: () => Promise<void>;
  loadSession: (sessionId: string) => Promise<void>;
  startSession: (prompt: string, agentId: string) => Promise<string>;
  sendInSession: (sessionId: string, prompt: string) => Promise<void>;
  removeSession: (sessionId: string) => void;
  /** 停止按钮：调用真实控制面 cancel，并中止本地 SSE */
  stopSession: (sessionId: string, reason?: string) => Promise<StopSessionOutcome>;
  /** 拉取请求详情并更新对应会话消息（待处理输入提交后刷新） */
  refreshRequest: (requestId: string) => Promise<void>;
  /** 标记 queued 投递，持续轮询直到终态/等待状态明确 */
  markAwaitingQueuedDelivery: (requestId: string) => void;
  /** 停止该会话的后台取消状态轮询（切换会话/离开页面时清理） */
  stopSessionPolling: (sessionId: string) => void;
  /** 仅中止本地流（退出登录/切换数据源等清理用） */
  abort: () => void;
}

let controller: AbortController | null = null;
const activeStreams = new Map<string, AbortController>();
const activeTargets = new Map<string, { sessionId: string; messageId: string }>();
const cancelAttempted = new Set<string>();
const suppressAbortNotice = new Set<string>();
const awaitingQueuedDelivery = new Set<string>();
const pollTimers = new Map<string, ReturnType<typeof setInterval>>();
const pollInFlight = new Set<string>();
const loadingSessions = new Set<string>();
const POLL_INTERVAL_MS = 2000;

/** Bounded fast backoff for observing the terminal state after an async 202 cancel. */
export const CANCEL_POLL_DELAYS_MS = [500, 1000, 2000, 4000, 5000];
/**
 * After the fast cancel window (~12.5s), cooperative cancels may still be running
 * (e.g. a tool call). Fall back to the regular poll cadence until a terminal
 * snapshot arrives or polling is cleaned up (terminal / session switch / abort),
 * rather than abandoning the request in a stale "waiting final state" UI.
 */
export const CANCEL_SETTLE_POLL_INTERVAL_MS = POLL_INTERVAL_MS;

export function cancelPollDelayMs(attempt: number): number | null {
  if (!Number.isInteger(attempt) || attempt < 0 || attempt >= CANCEL_POLL_DELAYS_MS.length) {
    return null;
  }
  return CANCEL_POLL_DELAYS_MS[attempt]!;
}

interface CancelPollEntry {
  sessionId: string;
  messageId: string;
  attempts: number;
  timer: ReturnType<typeof setTimeout> | null;
}

const cancelPolls = new Map<string, CancelPollEntry>();
const capabilityControllers = new Map<string, AbortController>();
const capabilityLoaded = new Set<string>();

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

const CANCEL_NOTICE_IDS = new Set(['cancel-pending', 'cancel-accepted', 'cancel-error']);
type NoticeBlock = Extract<Block, { type: 'notice' }>;

export const useChatStore = create<ChatState>((set, get) => {
  /* ------------------------------ 轮询/同步 ------------------------------ */

  const stopPolling = (requestId: string) => {
    const timer = pollTimers.get(requestId);
    if (timer !== undefined) {
      clearInterval(timer);
      pollTimers.delete(requestId);
    }
  };

  const stopCancelPolling = (requestId: string) => {
    const entry = cancelPolls.get(requestId);
    if (!entry) return;
    if (entry.timer !== null) clearTimeout(entry.timer);
    cancelPolls.delete(requestId);
  };

  const clearPolling = () => {
    for (const requestId of [...pollTimers.keys()]) stopPolling(requestId);
    for (const requestId of [...cancelPolls.keys()]) stopCancelPolling(requestId);
    awaitingQueuedDelivery.clear();
    pollInFlight.clear();
  };

  const startPolling = (requestId: string) => {
    if (pollTimers.has(requestId)) return;
    const timer = setInterval(() => {
      void pollOnce(requestId);
    }, POLL_INTERVAL_MS);
    timer.unref?.();
    pollTimers.set(requestId, timer);
  };

  const applyRequestSnapshot = (requestId: string, request: VelaRequest) => {
    const terminal = isTerminalStatus(request.status);
    // While an async 202 cancel is being observed, non-terminal snapshots must
    // keep the "cancel accepted / waiting final state" presentation. Flipping
    // back to streaming would show a generating state with no live stream and
    // a stop button whose cancel was already placed.
    const cancelling = !terminal && cancelPolls.has(requestId);
    set((state) => ({
      sessions: state.sessions.map((session) => {
        let matched = false;
        const messages = session.messages.map((message) => {
          if (message.role !== 'assistant' || message.requestId !== requestId) return message;
          matched = true;
          const previous = terminal
            ? message.blocks.filter(
                (block) => !(block.type === 'notice' && CANCEL_NOTICE_IDS.has(block.id)),
              )
            : message.blocks;
          return {
            ...message,
            blocks: requestSnapshotBlocks(request, previous),
            status: terminal || cancelling ? ('done' as const) : ('streaming' as const),
          };
        });
        if (!matched) return session;
        if (!terminal) return { ...session, messages };
        return {
          ...session,
          messages,
          status: sessionStatus(request.status),
          updatedAt: formatTimestamp(request.updatedAt) || session.updatedAt,
        };
      }),
    }));

    if (terminal) {
      awaitingQueuedDelivery.delete(requestId);
      stopPolling(requestId);
      stopCancelPolling(requestId);
    } else if (cancelPolls.has(requestId)) {
      // The cancel follow-up poll (fast backoff, then regular cadence) owns the schedule.
      stopPolling(requestId);
    } else if (
      request.waiting === true ||
      (Array.isArray(request.pendingInputs) && request.pendingInputs.length > 0) ||
      awaitingQueuedDelivery.has(requestId)
    ) {
      startPolling(requestId);
    } else {
      stopPolling(requestId);
    }
  };

  const pollOnce = async (requestId: string) => {
    if (pollInFlight.has(requestId)) return;
    pollInFlight.add(requestId);
    try {
      const { request } = await getRequest(requestId);
      applyRequestSnapshot(requestId, request);
      if (isTerminalStatus(request.status)) {
        awaitingQueuedDelivery.delete(requestId);
        stopPolling(requestId);
      } else if (request.waiting === true || (Array.isArray(request.pendingInputs) && request.pendingInputs.length > 0)) {
        // 等待状态已明确：继续轮询直到终态；queued delivery 标记可清除。
        awaitingQueuedDelivery.delete(requestId);
        startPolling(requestId);
      } else if (!awaitingQueuedDelivery.has(requestId)) {
        stopPolling(requestId);
      }
    } catch (error) {
      if (error instanceof ApiError && [401, 403, 404].includes(error.status)) {
        awaitingQueuedDelivery.delete(requestId);
        stopPolling(requestId);
      }
    } finally {
      pollInFlight.delete(requestId);
    }
  };

  const replaceCancelNotice = (
    sessionId: string,
    messageId: string,
    notice: NoticeBlock,
    options: { status?: AssistantMessage['status']; sessionStatus?: Session['status'] } = {},
  ) => {
    set((state) => {
      const patched = patchAssistant(state.sessions, sessionId, messageId, (message) => {
        const kept = message.blocks.filter(
          (block) => !(block.type === 'notice' && CANCEL_NOTICE_IDS.has(block.id)),
        );
        return {
          ...message,
          blocks: [...kept, notice],
          ...(options.status ? { status: options.status } : {}),
        };
      });
      return {
        sessions: options.sessionStatus
          ? patchSession(patched, sessionId, (session) => ({
              ...session,
              status: options.sessionStatus!,
            }))
          : patched,
      };
    });
  };

  const markSessionIdle = (sessionId: string) => {
    set((state) => ({
      sessions: patchSession(state.sessions, sessionId, (session) =>
        session.status === 'running' ? { ...session, status: 'idle' } : session,
      ),
    }));
  };

  const messageHasTerminalBlock = (sessionId: string, messageId: string): boolean => {
    const session = get().sessions.find((item) => item.id === sessionId);
    const message = session?.messages.find((item) => item.id === messageId);
    if (!message || message.role !== 'assistant') return false;
    return message.blocks.some(
      (block) => block.type === 'failure' || (block.type === 'answer' && block.done),
    );
  };

  const finishMessageWithRequest = (sessionId: string, messageId: string, request: VelaRequest) => {
    stopCancelPolling(request.id);
    clearStreaming(sessionId);
    set((state) => ({
      sessions: patchSession(state.sessions, sessionId, (session) => ({
        ...session,
        status: sessionStatus(request.status),
        updatedAt: formatTimestamp(request.updatedAt) || nowLabel(),
        messages: session.messages.map((message) => {
          if (message.id !== messageId || message.role !== 'assistant') return message;
          const previous = message.blocks.filter(
            (block) => !(block.type === 'notice' && CANCEL_NOTICE_IDS.has(block.id)),
          );
          return {
            ...message,
            requestId: request.id,
            blocks: terminalBlocks(request, previous),
            status: 'done',
          };
        }),
      })),
    }));
  };

  const loadCancelCapability = (requestId: string) => {
    if (capabilityLoaded.has(requestId)) return;
    capabilityLoaded.add(requestId);
    const controller = new AbortController();
    capabilityControllers.set(requestId, controller);
    void getRequestCapabilities(requestId, controller.signal)
      .then((response) => {
        if (controller.signal.aborted) return;
        const supported = isCancelSupported(response.capabilities);
        set((state) => ({
          requestCancelSupport: { ...state.requestCancelSupport, [requestId]: supported },
        }));
      })
      .catch(() => {
        if (controller.signal.aborted) return;
        set((state) => ({
          requestCancelSupport: { ...state.requestCancelSupport, [requestId]: false },
        }));
      })
      .finally(() => {
        if (capabilityControllers.get(requestId) === controller) {
          capabilityControllers.delete(requestId);
        }
      });
  };

  const runCancelPoll = async (requestId: string, entry: CancelPollEntry) => {
    if (cancelPolls.get(requestId) !== entry) return;
    entry.timer = null;
    const attemptIndex = entry.attempts;
    entry.attempts += 1;
    try {
      const { request } = await getRequest(requestId);
      if (cancelPolls.get(requestId) !== entry) return;
      if (isTerminalStatus(request.status)) {
        stopCancelPolling(requestId);
        awaitingQueuedDelivery.delete(requestId);
        stopPolling(requestId);
        finishMessageWithRequest(entry.sessionId, entry.messageId, request);
        return;
      }
      applyRequestSnapshot(requestId, request);
    } catch (error) {
      if (cancelPolls.get(requestId) !== entry) return;
      if (error instanceof ApiError && [401, 403, 404].includes(error.status)) {
        stopCancelPolling(requestId);
        return;
      }
    }
    if (cancelPolls.get(requestId) !== entry) return;
    // Fast backoff for the first bounded window, then regular polling cadence.
    // Keeping the entry alive also keeps applyRequestSnapshot from regressing
    // the cancelled UI back to streaming until a terminal snapshot lands.
    const delay = cancelPollDelayMs(attemptIndex) ?? CANCEL_SETTLE_POLL_INTERVAL_MS;
    entry.timer = setTimeout(() => {
      void runCancelPoll(requestId, entry);
    }, delay);
    entry.timer.unref?.();
  };

  const startCancelPolling = (requestId: string, sessionId: string, messageId: string) => {
    stopCancelPolling(requestId);
    const entry: CancelPollEntry = { sessionId, messageId, attempts: 0, timer: null };
    cancelPolls.set(requestId, entry);
    void runCancelPoll(requestId, entry);
  };

  const stopCancelPollingForSession = (sessionId: string) => {
    for (const [requestId, entry] of [...cancelPolls.entries()]) {
      if (entry.sessionId === sessionId) stopCancelPolling(requestId);
    }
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
      awaitingQueuedDelivery.delete(request.id);
      stopPolling(request.id);
      stopCancelPolling(request.id);
      const previous = lastBlocks.filter(
        (block) => !(block.type === 'notice' && CANCEL_NOTICE_IDS.has(block.id)),
      );
      applyBlocks(terminalBlocks(request, previous), 'done');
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

  const attachRequestId = (sessionId: string, messageId: string, requestId: string) => {
    set((state) => ({
      sessions: patchAssistant(state.sessions, sessionId, messageId, (message) =>
        message.requestId === requestId ? message : { ...message, requestId },
      ),
    }));
  };

  const runVela = async (
    sessionId: string,
    messageId: string,
    agentId: string,
    aggregateId: string,
    prompt: string,
    preResolvedRequest?: VelaRequest,
  ) => {
    controller?.abort();
    controller = new AbortController();
    const signal = controller.signal;
    set({ streamingSessionId: sessionId, error: null });

    const { applyBlocks, finish, lastBlocks: getLast } = streamHandlers(sessionId, messageId);

    try {
      // OIDC 新会话：BFF 已分配 aggregateId（先在 startSession 里提交拿到 request），这里不再重复提交。
      const { request } = preResolvedRequest
        ? { request: preResolvedRequest }
        : await submitRequest(agentId, {
            prompt,
            aggregateId,
            requestId: newRequestId(),
          });

      attachRequestId(sessionId, messageId, request.id);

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
    activeTargets.set(requestId, { sessionId, messageId });
    loadCancelCapability(requestId);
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
          const previous = getLast();
          const hadPending = previous.some(
            (block) =>
              block.type === 'pendingInputs' ||
              (block.type === 'notice' && block.id === 'notice-waiting-input'),
          );
          const hasPending =
            next.waiting === true ||
            (Array.isArray(next.pendingInputs) && next.pendingInputs.length > 0);
          if (hasPending || hadPending) {
            const blocks = requestSnapshotBlocks(next, previous);
            setLast(blocks);
            applyBlocks(blocks, 'streaming');
          }
          if (next.lastError) {
            const kept = getLast().filter(
              (block) => !(block.type === 'notice' && block.id === 'notice-retry'),
            );
            const withRetry: Block[] = [
              ...kept,
              { type: 'notice', id: 'notice-retry', text: next.lastError, tone: 'warning' },
            ];
            setLast(withRetry);
            applyBlocks(withRetry, 'streaming');
          }
          if (hasPending) startPolling(requestId);
          else if (hadPending && !awaitingQueuedDelivery.has(requestId)) stopPolling(requestId);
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
      if (current) {
        const blocks = requestSnapshotBlocks(current, getLast());
        setLast(blocks);
        applyBlocks(blocks, 'streaming');
        if (current.waiting || (Array.isArray(current.pendingInputs) && current.pendingInputs.length > 0)) {
          startPolling(requestId);
        }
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
      if (error instanceof DOMException && error.name === 'AbortError' && suppressAbortNotice.has(requestId)) {
        // stopSession 已接管停止提示；不要覆盖为「后台任务继续执行」。
      } else {
        handleStreamError(sessionId, messageId, error, getLast());
      }
    } finally {
      activeStreams.delete(requestId);
      activeTargets.delete(requestId);
      cancelAttempted.delete(requestId);
      suppressAbortNotice.delete(requestId);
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
    mode: 'vela',
    ready: false,
    agents: [],
    sessions: [],
    streamingSessionId: null,
    loadingSessionId: null,
    error: null,
    requestCancelSupport: {},

    init: async () => {
      await useAuthStore.getState().refreshSession();
      const auth = useAuthStore.getState();
      if (!auth.backendReachable || !auth.tenantSession) {
        set({ ready: true, agents: [], sessions: [], error: auth.backendReachable
          ? '请先在「数据源与账号」登录。'
          : '无法连接 Vela 控制面，请检查连接后重试。' });
        return;
      }
      await get().setMode('vela');
    },

    setMode: async () => {
      controller?.abort();
      for (const subscription of activeStreams.values()) subscription.abort();
      for (const capabilityController of capabilityControllers.values()) capabilityController.abort();
      capabilityControllers.clear();
      capabilityLoaded.clear();
      activeTargets.clear();
      cancelAttempted.clear();
      suppressAbortNotice.clear();
      clearPolling();
      set({
        mode: 'vela',
        ready: false,
        error: null,
        agents: [],
        sessions: [],
        streamingSessionId: null,
        requestCancelSupport: {},
      });
      try { await loadVela(); }
      catch (error) { set({ ready: true, error: `无法接入 Vela：${errorText(error)}` }); }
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
            if (item.waiting || (Array.isArray(item.pendingInputs) && item.pendingInputs.length > 0)) {
              startPolling(item.id);
            }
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
      const oidc = useAuthStore.getState().oidc;

      // OIDC：aggregateId 由 BFF 分配并登记归属，提交先拿到 request 再建会话。
      if (oidc) {
        let request: VelaRequest;
        try {
          request = (await submitRequest(agentId, { prompt, requestId: newRequestId() })).request;
        } catch (error) {
          set({ error: errorText(error) });
          throw error;
        }
        const aggregateId = request.aggregateId || request.id;
        const session: Session = {
          id: aggregateId,
          aggregateId,
          agentId,
          title: prompt.trim().slice(0, 28) || '新对话',
          updatedAt: nowLabel(),
          status: isTerminalStatus(request.status) ? 'idle' : 'running',
          messages: [],
          hydrated: true,
        };
        set((state) => ({ sessions: [session, ...state.sessions] }));
        const messageId = appendTurn(aggregateId, prompt);
        void runVela(aggregateId, messageId, agentId, aggregateId, prompt, request);
        return aggregateId;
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
      void runVela(
        sessionId,
        messageId,
        session.agentId,
        session.aggregateId ?? sessionId,
        prompt,
      );
    },

    removeSession: (sessionId) => {
      stopCancelPollingForSession(sessionId);
      set((state) => ({ sessions: state.sessions.filter((session) => session.id !== sessionId) }));
    },

    stopSession: async (sessionId, reason) => {
      const targets = [...activeTargets.entries()]
        .filter(([, target]) => target.sessionId === sessionId)
        .map(([requestId, target]) => ({ requestId, ...target }));

      if (targets.length === 0) {
        // 提交尚未拿到 request id（或流已结束）：只中止本地等待。
        if (get().streamingSessionId === sessionId) {
          controller?.abort();
          controller = null;
        }
        return { requested: false, cancelledRequestIds: [] };
      }

      const support = get().requestCancelSupport;
      const supported = targets.filter((target) => support[target.requestId] === true);
      if (supported.length === 0) {
        // Capabilities unknown/missing/unsupported: fail closed, never call cancel.
        return {
          requested: false,
          error: '当前运行时未声明 cancel 能力，无法取消请求',
          cancelledRequestIds: [],
        };
      }

      const attempts = supported.filter((target) => !cancelAttempted.has(target.requestId));
      if (attempts.length === 0) {
        return { requested: true, pending: true, cancelledRequestIds: [] };
      }

      for (const target of attempts) {
        cancelAttempted.add(target.requestId);
        replaceCancelNotice(target.sessionId, target.messageId, {
          type: 'notice',
          id: 'cancel-pending',
          text: '正在请求取消…',
          tone: 'info',
        });
      }

      let firstError: string | undefined;
      let cancelState: CancelState | undefined;
      await Promise.all(
        attempts.map(async (target) => {
          const stopStream = () => {
            const stream = activeStreams.get(target.requestId);
            if (!stream) return;
            suppressAbortNotice.add(target.requestId);
            stream.abort();
          };
          try {
            const response = await cancelRequest(target.requestId, reason);
            if (response.cancel?.state) cancelState = cancelState ?? response.cancel.state;
            const request = response.request;
            if (request && isTerminalStatus(request.status)) {
              stopStream();
              finishMessageWithRequest(target.sessionId, target.messageId, request);
              awaitingQueuedDelivery.delete(target.requestId);
              stopPolling(target.requestId);
              stopCancelPolling(target.requestId);
              return;
            }
            if (response.cancel?.state === 'settled') {
              stopStream();
              clearStreaming(target.sessionId);
              let settledRequest: VelaRequest | undefined = request;
              if (!settledRequest || !isTerminalStatus(settledRequest.status)) {
                // 控制面短路的 settled 响应可能只带 cancel；拉一次详情拿到终态结果。
                settledRequest = await getRequest(target.requestId)
                  .then((detail) => detail.request)
                  .catch(() => settledRequest);
              }
              if (settledRequest && isTerminalStatus(settledRequest.status)) {
                finishMessageWithRequest(target.sessionId, target.messageId, settledRequest);
              } else if (!messageHasTerminalBlock(target.sessionId, target.messageId)) {
                replaceCancelNotice(
                  target.sessionId,
                  target.messageId,
                  {
                    type: 'notice',
                    id: 'cancel-accepted',
                    text: '请求已处于终态（settled）。',
                    tone: 'info',
                  },
                  { status: 'done', sessionStatus: 'idle' },
                );
              }
              awaitingQueuedDelivery.delete(target.requestId);
              stopPolling(target.requestId);
              stopCancelPolling(target.requestId);
              return;
            }
            // 202 accepted (aborted / already_placed): cooperative cancel, observe terminal state.
            stopStream();
            // Drop the local generating/stop-button state immediately; the cancel
            // poll keeps observing the server until a terminal snapshot arrives.
            clearStreaming(target.sessionId);
            if (!messageHasTerminalBlock(target.sessionId, target.messageId)) {
              const text =
                response.cancel?.state === 'already_placed'
                  ? '取消已登记（already_placed），后台正在协作停止；正在等待最终状态…'
                  : '已请求取消（aborted），后台正在协作停止；正在等待最终状态…';
              replaceCancelNotice(
                target.sessionId,
                target.messageId,
                {
                  type: 'notice',
                  id: 'cancel-accepted',
                  text,
                  tone: 'info',
                },
                { status: 'done' },
              );
            }
            markSessionIdle(target.sessionId);
            awaitingQueuedDelivery.delete(target.requestId);
            stopPolling(target.requestId);
            startCancelPolling(target.requestId, target.sessionId, target.messageId);
          } catch (error) {
            // Cancel failed: keep the SSE stream alive and allow retry; never present as done/cancelled.
            cancelAttempted.delete(target.requestId);
            const message = errorText(error);
            firstError = firstError ?? message;
            if (!messageHasTerminalBlock(target.sessionId, target.messageId)) {
              replaceCancelNotice(target.sessionId, target.messageId, {
                type: 'notice',
                id: 'cancel-error',
                text: `取消失败：${message}。任务仍在继续执行，已保留当前更新连接；可重试或刷新会话。`,
                tone: 'warning',
              });
            }
          }
        }),
      );

      return {
        requested: true,
        state: cancelState,
        error: firstError,
        cancelledRequestIds: attempts.map((target) => target.requestId),
      };
    },

    refreshRequest: async (requestId) => {
      const { request } = await getRequest(requestId);
      applyRequestSnapshot(requestId, request);
    },

    markAwaitingQueuedDelivery: (requestId) => {
      awaitingQueuedDelivery.add(requestId);
      startPolling(requestId);
    },

    stopSessionPolling: (sessionId) => {
      stopCancelPollingForSession(sessionId);
    },

    abort: () => {
      for (const subscription of activeStreams.values()) subscription.abort();
      for (const capabilityController of capabilityControllers.values()) capabilityController.abort();
      capabilityControllers.clear();
      capabilityLoaded.clear();
      controller?.abort();
      controller = null;
      clearPolling();
      set({ requestCancelSupport: {} });
    },
  };
});
