/**
 * Environment allow-list for shell subprocesses started by an agent.
 *
 * Both adapters (`pi-durable` via `NodeExecutionEnv`, and the OpenAI Agents adapter via its `bash`
 * tool) previously handed the whole host `process.env` to the shell. An agent could then read
 * `VELA_API_TOKEN`, `VELA_LLM_API_KEY`, `VELA_DATABASE_URL`, `VELA_PG_CA_PEM`, or any other
 * deployment secret with a single `env` / `printenv`. This module replaces that inheritance with a
 * small, explicit allow-list of benign system variables; credentials and DSNs are never included.
 *
 * This is a *credential* boundary, not a filesystem sandbox: a command can still read absolute
 * paths, `/proc/<pid>/environ` of processes it can access, and any file it has OS permission to
 * read. It only removes the trivial `env`-based leak. See `docs/runtime-adapter-openai-agents.md`
 * for the honest scope.
 */

/**
 * Benign system variables a child shell legitimately needs. Nothing from the Vela/Vela-adjacent
 * deployment vocabulary is here; callers may add non-secret configuration explicitly through
 * {@link sanitizedShellEnv}'s `extra` argument.
 */
export const SAFE_SHELL_ENV_KEYS = [
  "PATH",
  "HOME",
  "LANG",
  "LC_ALL",
  "LC_CTYPE",
  "LC_MESSAGES",
  "LC_NUMERIC",
  "LC_TIME",
  "TZ",
  "TERM",
  "COLORTERM",
  "USER",
  "LOGNAME",
  "SHELL",
  "TMPDIR",
  "TMP",
  "TEMP",
  "NODE_ENV",
  "PAGER",
  "EDITOR",
  "VISUAL",
  "NO_COLOR",
  "FORCE_COLOR",
  "CLICOLOR",
  "CLICOLOR_FORCE",
] as const;

export type SafeShellEnvKey = (typeof SAFE_SHELL_ENV_KEYS)[number];

/**
 * Build the environment for a shell subprocess.
 *
 * Only {@link SAFE_SHELL_ENV_KEYS} that are set on the host are kept. `extra` (values from an
 * explicit, non-secret allow-list) is merged last and may add keys outside the base set; this is the
 * documented way to let a child know a benign value such as `VELA_WORKSPACE_ROOT` without exposing
 * the whole process environment. An `undefined` extra value is ignored.
 */
export function sanitizedShellEnv(
  extra: Record<string, string | undefined> = {},
): Record<string, string> {
  const env: Record<string, string> = {};
  for (const key of SAFE_SHELL_ENV_KEYS) {
    const value = process.env[key];
    if (value !== undefined) env[key] = value;
  }
  for (const [key, value] of Object.entries(extra)) {
    if (value !== undefined) env[key] = value;
  }
  return env;
}
