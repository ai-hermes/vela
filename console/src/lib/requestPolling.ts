import { isTerminalStatus, type Request } from '../api/types.ts';

/** Lightweight detail-page poll interval while a request is waiting for input. */
export const REQUEST_POLL_INTERVAL_MS = 2000;

/**
 * Poll only while a non-terminal request advertises a wait or carries open
 * pending inputs. Terminal requests and ordinary running requests do not poll.
 */
export function shouldPollRequest(
  request: Pick<Request, 'status' | 'waiting' | 'pendingInputs'> | null | undefined,
): boolean {
  if (!request) return false;
  if (isTerminalStatus(request.status)) return false;
  if (request.waiting === true) return true;
  return Array.isArray(request.pendingInputs) && request.pendingInputs.length > 0;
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
