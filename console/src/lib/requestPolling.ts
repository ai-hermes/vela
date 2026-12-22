import { isTerminalStatus, type Request } from '../api/types.ts';

/** Lightweight detail-page poll interval while a request is waiting for input. */
export const REQUEST_POLL_INTERVAL_MS = 2000;

export interface ShouldPollRequestOptions {
  /**
   * True after a tenant decision/message returned `delivery:"queued"`. The API
   * only exposes open waits in `pendingInputs`, so a queued decision (wait is
   * resolved/delivering) is invisible; keep polling while the request is
   * non-terminal so a later async rejection/reopen (and its `lastRejection`)
   * or terminal state is observed.
   */
  awaitingQueuedDelivery?: boolean;
}

/**
 * Poll while a non-terminal request advertises a wait, carries open pending
 * inputs, or has an outstanding queued decision. Terminal requests and
 * ordinary running requests do not poll.
 */
export function shouldPollRequest(
  request: Pick<Request, 'status' | 'waiting' | 'pendingInputs'> | null | undefined,
  options: ShouldPollRequestOptions = {},
): boolean {
  if (!request) return false;
  if (isTerminalStatus(request.status)) return false;
  if (options.awaitingQueuedDelivery === true) return true;
  if (request.waiting === true) return true;
  return Array.isArray(request.pendingInputs) && request.pendingInputs.length > 0;
}

export interface RequestLoadToken {
  id: string;
  seq: number;
}

export interface RequestLoadGuard {
  /** Mark the active route/request id; invalidates tokens from another id immediately. */
  setActiveId(id: string): void;
  /** Start a new load for `id`; only the latest load sequence may apply its result. */
  next(id: string): RequestLoadToken;
  /** True only for the active request id and the latest load sequence. */
  isCurrent(token: RequestLoadToken): boolean;
  /** True while `id` is still the active route/request id. */
  isActive(id: string): boolean;
}

/**
 * Guards async detail loads/polls against navigation and out-of-order
 * responses: an older refresh or late poll must not overwrite a newer snapshot
 * or another request's page.
 */
export function createRequestLoadGuard(): RequestLoadGuard {
  let activeId = '';
  let seq = 0;
  return {
    setActiveId(id) {
      activeId = id;
    },
    next(id) {
      activeId = id;
      seq += 1;
      return { id, seq };
    },
    isCurrent(token) {
      return token.id === activeId && token.seq === seq;
    },
    isActive(id) {
      return id === activeId;
    },
  };
}

export interface PollTimers {
  setInterval: (callback: () => void, intervalMs: number) => unknown;
  clearInterval: (handle: unknown) => void;
}

export interface PollControllerOptions {
  intervalMs?: number;
  isActive: () => boolean;
  poll: () => Promise<void> | void;
  timers?: PollTimers;
}

export interface PollController {
  start(): void;
  stop(): void;
  isRunning(): boolean;
}

const defaultTimers: PollTimers = {
  setInterval: (callback, intervalMs) => globalThis.setInterval(callback, intervalMs),
  clearInterval: (handle) => globalThis.clearInterval(handle as ReturnType<typeof setInterval>),
};

/**
 * Interval poller that skips ticks while a previous poll is still in flight and
 * clears its timer when stopped/inactive. Deterministic with injected timers.
 */
export function createPollController(options: PollControllerOptions): PollController {
  const intervalMs = options.intervalMs ?? REQUEST_POLL_INTERVAL_MS;
  const timers = options.timers ?? defaultTimers;
  let handle: unknown = null;
  let stopped = false;
  let inFlight = false;

  const stop = () => {
    if (handle !== null) {
      timers.clearInterval(handle);
      handle = null;
    }
    stopped = true;
  };

  const tick = () => {
    if (stopped || !options.isActive()) {
      stop();
      return;
    }
    if (inFlight) return;
    inFlight = true;
    void Promise.resolve()
      .then(() => options.poll())
      .catch(() => {
        // Polling is best-effort; the page keeps its last good snapshot.
      })
      .finally(() => {
        inFlight = false;
      });
  };

  const start = () => {
    if (handle !== null) return;
    stopped = false;
    handle = timers.setInterval(tick, intervalMs);
  };

  return {
    start,
    stop,
    isRunning: () => handle !== null && !stopped,
  };
}
