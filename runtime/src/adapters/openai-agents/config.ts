/**
 * Vela env -> OpenAI Agents SDK provider mapping, plus the tracing policy.
 *
 * Data residency (decision C①): the adapter never uses a hosted OpenAI session and never exports
 * traces. {@link applyTracingPolicy} installs an empty processor list and disables the global
 * tracing provider, so `@openai/agents` cannot ship LLM/tool payloads to OpenAI Traces.
 *
 * Only `VELA_LLM_*` credentials are read. Ambient `OPENAI_API_KEY` / `OPENAI_BASE_URL` are
 * deliberately ignored so a misconfigured Actor fails loudly instead of silently talking to the
 * public API.
 */

import { homedir } from "node:os";
import { join } from "node:path";
import { setTraceProcessors, setTracingDisabled } from "@openai/agents";
import { AGENTGATEWAY_PROVIDER, agentGatewayModels } from "../../agentgateway.js";
import type { OpenAIAdapterApi, OpenAIAdapterOptions } from "./types.js";
import { OPENAI_HARNESS } from "./types.js";

/** Raised when required configuration is missing or contradictory. */
export class ConfigError extends Error {
  constructor(message: string) {
    super(message);
    this.name = "ConfigError";
  }
}

export interface ResolvedConfig {
  baseURL: string;
  apiKey: string;
  model: string;
  /** Provider label used in wire `ModelRef`s (`VELA_LLM_PROVIDER`, default `openai-compatible`). */
  provider: string;
  /** Model ids this runtime can serve (`VELA_LLM_MODEL`, `VELA_LLM_AVAILABLE_MODELS`, test extra). */
  availableModels: string[];
  api: OpenAIAdapterApi;
  workspaceRoot: string;
  /** Root that holds durable adapter metadata, separate from the agent's workspace (see `VELA_STATE_DIR`). */
  stateRoot: string;
  /** Root that holds global adapter metadata (`conversations.json`, `submissions-index.json`). */
  adapterRoot: string;
  harnessId: string;
  instructions: string;
  /** `VELA_APPROVAL_TOOLS`: comma-separated local tools that require approval. */
  approvalTools: string[];
  /** Durable-pending switch (`VELA_DURABLE_PENDING`; defaults to off, explicit enable supported). */
  durablePending: boolean;
  /** Explicit opt-in for the fixed multi-agent handoff demo topology (`VELA_HANDOFF_DEMO`). */
  handoffDemo: boolean;
}

/** Legacy aliases accepted for `VELA_LLM_API`, matching `runtime/src/llm.ts`. */
const API_ALIASES: Record<string, OpenAIAdapterApi> = {
  responses: "responses",
  "openai-responses": "responses",
  chat_completions: "chat_completions",
  "chat-completions": "chat_completions",
  "openai-completions": "chat_completions",
  completions: "chat_completions",
};

export const DEFAULT_INSTRUCTIONS =
  "You are a coding agent operating in a sandboxed workspace. Use the provided tools " +
  "(read, write, edit, bash) to inspect and modify files, then answer the user.";

function trimmed(value: string | undefined): string | undefined {
  const result = value?.trim();
  return result ? result : undefined;
}

/** Normalize and validate an API selector. */
export function parseApi(value: string | undefined, field = "VELA_LLM_API"): OpenAIAdapterApi {
  const raw = trimmed(value)?.toLowerCase();
  if (raw === undefined) return "responses";
  const api = API_ALIASES[raw];
  if (!api) {
    throw new ConfigError(
      `${field} must be "responses" or "chat_completions" (got ${JSON.stringify(value)})`,
    );
  }
  return api;
}

function resolveWorkspaceRoot(explicit: string | undefined, env: NodeJS.ProcessEnv): string {
  const root = trimmed(explicit) ?? trimmed(env.VELA_WORKSPACE_ROOT) ?? join(homedir(), "workspace");
  return root;
}

/**
 * Root for durable adapter metadata: sessions, submissions, retained tool records and `RunState`
 * checkpoints. Deliberately **not** under `workspaceRoot`: the agent's `bash` can reach absolute
 * paths and its file tools are confined to `<workspaceRoot>/<conversationId>`, so metadata must not
 * be a relative hop away. Point `VELA_STATE_DIR` at a durable volume (and the Substrate Actor
 * template does) so a suspend/resume keeps the state.
 */
export function resolveStateRoot(explicit: string | undefined, env: NodeJS.ProcessEnv): string {
  return trimmed(explicit) ?? trimmed(env.VELA_STATE_DIR) ?? join(homedir(), ".vela-state");
}

/** Parse a comma-separated approval-tool list (`VELA_APPROVAL_TOOLS=bash,write`). */
export function parseApprovalTools(explicit: readonly string[] | undefined, env: NodeJS.ProcessEnv): string[] {
  const raw = explicit === undefined ? env.VELA_APPROVAL_TOOLS : explicit.join(",");
  if (raw === undefined) return [];
  const seen = new Set<string>();
  const out: string[] = [];
  for (const part of raw.split(",")) {
    const name = part.trim();
    if (name === "" || seen.has(name)) continue;
    seen.add(name);
    out.push(name);
  }
  return out;
}

function parseModelIds(explicit: readonly string[] | undefined, env: NodeJS.ProcessEnv): string[] {
  const raw = explicit === undefined
    ? (env.VELA_LLM_AVAILABLE_MODELS ?? "")
    : explicit.join(",");
  const seen = new Set<string>();
  const out: string[] = [];
  for (const part of raw.split(",")) {
    const id = part.trim();
    if (id === "" || seen.has(id)) continue;
    seen.add(id);
    out.push(id);
  }
  return out;
}

function parseBoolean(raw: string | undefined, field = "VELA_DURABLE_PENDING"): boolean | undefined {
  if (raw === undefined) return undefined;
  const value = raw.trim().toLowerCase();
  if (value === "") return undefined;
  if (["1", "true", "yes", "on"].includes(value)) return true;
  if (["0", "false", "no", "off"].includes(value)) return false;
  throw new ConfigError(
    `${field} must be 1/true/yes/on or 0/false/no/off (got ${JSON.stringify(raw)})`,
  );
}

/** Durable-pending switch; defaults to off until the control-plane wait orchestration lands. */
export function resolveDurablePending(
  explicit: boolean | undefined,
  env: NodeJS.ProcessEnv,
): boolean {
  if (explicit !== undefined) return explicit;
  return parseBoolean(env.VELA_DURABLE_PENDING) ?? false;
}

/** Explicit handoff demo switch; default off keeps the configured single-agent instructions. */
export function resolveHandoffDemo(
  explicit: boolean | undefined,
  env: NodeJS.ProcessEnv,
): boolean {
  if (explicit !== undefined) return explicit;
  return parseBoolean(env.VELA_HANDOFF_DEMO, "VELA_HANDOFF_DEMO") ?? false;
}

/**
 * Map options + Vela env to a concrete configuration. Explicit options win over env.
 * Throws {@link ConfigError} on anything missing so a misconfigured Actor fails at `open()`,
 * not at the first model call.
 */
export function resolveConfig(
  options: OpenAIAdapterOptions = {},
  env: NodeJS.ProcessEnv = process.env,
): ResolvedConfig {
  const baseURL = trimmed(options.baseURL) ?? trimmed(env.VELA_LLM_BASE_URL);
  if (baseURL === undefined) {
    throw new ConfigError(
      "VELA_LLM_BASE_URL is required: point it at an OpenAI-compatible endpoint (AgentGateway or a lab base URL)",
    );
  }
  let url: URL;
  try {
    url = new URL(baseURL);
  } catch {
    throw new ConfigError("VELA_LLM_BASE_URL must be an absolute http(s) URL");
  }
  if (url.protocol !== "http:" && url.protocol !== "https:") {
    throw new ConfigError("VELA_LLM_BASE_URL must be an absolute http(s) URL");
  }

  const apiKey = trimmed(options.apiKey) ?? trimmed(env.VELA_LLM_API_KEY);
  if (apiKey === undefined) {
    throw new ConfigError("VELA_LLM_API_KEY is required when an OpenAI-compatible endpoint is selected");
  }

  const model = trimmed(options.model) ?? trimmed(env.VELA_LLM_MODEL);
  if (model === undefined) {
    throw new ConfigError("VELA_LLM_MODEL is required when an OpenAI-compatible endpoint is selected");
  }

  const provider = trimmed(options.provider) ?? trimmed(env.VELA_LLM_PROVIDER) ?? "openai-compatible";
  const available = new Set<string>([model, ...parseModelIds(options.availableModels, env)]);
  const extra = trimmed(env.VELA_TEST_LLM_EXTRA_MODEL_ID);
  if (extra !== undefined) available.add(extra);
  if (provider === AGENTGATEWAY_PROVIDER) {
    for (const entry of agentGatewayModels) available.add(entry.id);
  }

  const api = options.api ?? parseApi(env.VELA_LLM_API);
  const workspaceRoot = resolveWorkspaceRoot(options.workspaceRoot, env);
  const stateRoot = resolveStateRoot(options.stateRoot, env);
  const harnessId = trimmed(options.harnessId) ?? trimmed(env.VELA_HARNESS_ID) ?? OPENAI_HARNESS;
  const instructions = trimmed(options.instructions) ?? DEFAULT_INSTRUCTIONS;
  const approvalTools = parseApprovalTools(options.approvalTools, env);
  const durablePending = resolveDurablePending(options.durablePending, env);
  const handoffDemo = resolveHandoffDemo(options.handoffDemo, env);

  return {
    baseURL,
    apiKey,
    model,
    provider,
    availableModels: [...available],
    api,
    workspaceRoot,
    stateRoot,
    adapterRoot: join(stateRoot, "openai-agents"),
    harnessId,
    instructions,
    approvalTools,
    durablePending,
    handoffDemo,
  };
}

/**
 * Disable the SDK's tracing exporter process-wide. Idempotent. The run config additionally sets
 * `tracingDisabled: true` / `traceIncludeSensitiveData: false`; this covers any code path that
 * would otherwise fall back to the default batch exporter.
 */
export function applyTracingPolicy(): void {
  setTraceProcessors([]);
  setTracingDisabled(true);
}
