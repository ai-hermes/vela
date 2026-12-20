/**
 * Bounds for the `bash` tools of both adapters.
 *
 * Previously a model that omitted `timeout` could run a command that never returns. That pinned the
 * `pi-durable` tool task (and, for the OpenAI adapter, the whole run), so `prepare-sleep` stayed
 * `409` forever and the Actor could never park. Both adapters now apply a default and a hard cap.
 *
 * A timeout kills the command's process (which the timeout result reports as an error); it is not a
 * per-run wall clock, so a deliberately slow but progressing command still finishes.
 */

/** Applied when the model omits `timeout` or supplies a non-positive/non-finite value. */
export const DEFAULT_BASH_TIMEOUT_SECONDS = 120;

/** Hard ceiling; a larger requested timeout is clamped to this value. */
export const MAX_BASH_TIMEOUT_SECONDS = 600;

/**
 * Normalize a model-supplied `timeout` (seconds) to `[1, MAX]`. Missing, negative, zero, `NaN`, or
 * non-numeric values fall back to {@link DEFAULT_BASH_TIMEOUT_SECONDS}; values above the cap are
 * clamped to {@link MAX_BASH_TIMEOUT_SECONDS}.
 */
export function normalizeBashTimeoutSeconds(raw: unknown): number {
  const value = typeof raw === "number" ? raw : Number(raw);
  if (!Number.isFinite(value) || value <= 0) return DEFAULT_BASH_TIMEOUT_SECONDS;
  return Math.min(value, MAX_BASH_TIMEOUT_SECONDS);
}
