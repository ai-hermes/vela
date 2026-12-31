import { createRegistry, defineExtension, wrapTool, type Extension, type Registry, type ToolRegistration, type Wrap } from "@earendil-works/pi-durable";
import { createCodemodeExtension } from "@earendil-works/pi-durable/codemode";
import { getOrThrow, type ExecutionEnv } from "@earendil-works/pi-durable/env";
import { createNodePiImages } from "@earendil-works/pi-durable/images/pi-images/node";
import { createToolSearchExtension } from "@earendil-works/pi-durable/tool-search";
import { createBashTool, createEditTool, createReadTool, createWriteTool, type BashExecution, type ReadToolOptions } from "@earendil-works/pi-durable/tools";
import { CodemodeSandbox } from "@earendil-works/pi-codemode";
import { DEFAULT_BASH_TIMEOUT_SECONDS, MAX_BASH_TIMEOUT_SECONDS, normalizeBashTimeoutSeconds } from "./bash-limits.js";
import { withPiToolContext, type PiToolScope } from "./adapters/pi-durable/tool-context.js";
import { expireCodemodePendingOnTimeout, PendingCodemodeSandbox } from "./adapters/pi-durable/codemode-pending.js";
import { createArtifactPublishExtension } from "./artifact-publish.js";
import { sanitizedShellEnv } from "./safe-env.js";
import { createToolAuditExtension } from "./tool-audit.js";
import { createPendingExtension } from "./pending.js";
import { normalizeToolPathInput } from "./tool-path.js";
import { canonicalizeExtensionToolSchemas } from "./tool-schema.js";
import { assertWithinWorkspace } from "./workspace-boundary.js";

/**
 * Hard budget for one `codemode` script. QuickJS runs synchronously in a worker thread; without a
 * deadline and a memory ceiling a runaway script could pin the worker (and the Actor) indefinitely.
 */
export const CODEMODE_TIMEOUT_MS = 60_000;
export const CODEMODE_MEMORY_LIMIT_BYTES = 256 * 1024 * 1024;

/**
 * Force the whitelisted shell environment even though the `bash` tool asks the environment to
 * inherit it. `NodeExecutionEnv` merges `process.env` into every shell call that leaves
 * `inheritEnv` on, so a whitelist passed only to the environment constructor would be defeated by
 * `env`/`printenv`; this hook turns inheritance off and supplies the allow-list directly.
 *
 * Exported for tests; the production registry installs it as the `bash` tool's `prepare`.
 */
export function hardenBashExecution(execution: BashExecution): void {
  execution.env = sanitizedShellEnv();
  execution.inheritEnv = false;
}

/**
 * Keep `read`/`write`/`edit` inside the conversation workspace, including through symlinks.
 *
 * The tool gets the same absolute path that was checked, not the model's raw input: the guard
 * normalizes `@`/unicode-space forms and resolves relative paths, and the base pi-durable tools
 * would otherwise resolve the raw args a second time. Passing the checked path keeps check and
 * execution identical even if a concurrent process swaps a symlink or a future pi-durable release
 * changes its resolution.
 *
 * Exported for tests.
 */
export function guardPath<T extends ToolRegistration>(tool: T, name: string): T {
  return {
    ...tool,
    async execute(args: any, api: any, context: any) {
      const path = (args as { path?: unknown }).path;
      if (typeof path !== "string" || path === "") {
        throw new Error(`The ${name} tool requires a non-empty "path"`);
      }
      const env = (api as { env?: ExecutionEnv }).env;
      if (!env) throw new Error(`The ${name} tool requires an execution environment`);
      const resolved = getOrThrow(await env.absolutePath(normalizeToolPathInput(path), context));
      const checked = await assertWithinWorkspace(env.cwd, resolved);
      const next = { ...(args as Record<string, unknown>), path: checked };
      return tool.execute(next, api, context);
    },
  } as unknown as T;
}

/** Apply the default/maximum bash timeout the model omits or gets wrong. */
function guardBashTimeout<T extends ToolRegistration>(tool: T): T {
  return {
    ...tool,
    description: `${tool.description} A timeout is always enforced (default ${DEFAULT_BASH_TIMEOUT_SECONDS}s, maximum ${MAX_BASH_TIMEOUT_SECONDS}s).`,
    async execute(args: any, api: any, context: any) {
      const raw = (args as { timeout?: unknown }).timeout;
      const normalized = normalizeBashTimeoutSeconds(raw);
      return tool.execute({ ...(args as object), timeout: normalized }, api, context);
    },
  } as unknown as T;
}

/**
 * The `coding-tools` extension, recreated from the pi-durable factories instead of
 * `createCodingTools()` so the `bash` tool can install {@link hardenBashExecution}. The tool
 * surface (names, schemas, descriptions) is otherwise identical.
 */
function hardenedCodingTools(options: ReadToolOptions): Extension {
  return defineExtension({
    name: "coding-tools",
    tools: [
      createReadTool(options),
      createWriteTool(),
      createEditTool(),
      createBashTool({ prepare: hardenBashExecution }),
    ],
  });
}

/**
 * The hardening extension: path boundaries on `read`/`write`/`edit` and a default/ceiling timeout on
 * `bash`. It is installed after `coding-tools`, so its wraps compose over the real tools.
 */
export function codingHardeningExtension(): Extension {
  const wraps: Wrap[] = [
    wrapTool(createReadTool(), (tool) => guardPath(tool, "read")),
    wrapTool(createWriteTool(), (tool) => guardPath(tool, "write")),
    wrapTool(createEditTool(), (tool) => guardPath(tool, "edit")),
    wrapTool(createBashTool(), (tool) => guardBashTimeout(tool)),
  ];
  return defineExtension({ name: "vela.coding-hardening", wraps });
}

/**
 * The production registry: the full pi-durable coding tool set plus tool search and code mode.
 *
 * - `read` / `write` / `edit` / `bash` from `createCodingTools`, with images prepared by
 *   `createNodePiImages` so `read` can downscale and re-encode image files. If the image
 *   processor cannot initialize we log a warning and fall back to coding tools without it
 *   (images pass through untouched) rather than failing to open the Harness.
 * - `tool_search` so deferred / future MCP tools can be discovered lazily.
 * - `codemode` for scripts over the conversation's tools, with the budget above.
 * - `vela.coding-hardening`: `read`/`write`/`edit` are confined to the conversation workspace and
 *   `bash` cannot leak host credentials through `env` and always has a timeout.
 * - `vela.mcp` (when configured): the generic MCP bridge's loaded tools, wrapped by the audit
 *   extension so they appear in `ToolCallRecord`.
 *
 * Deliberately absent: `createPowerShellTool()` (Linux Actors have no `pwsh`). The deterministic
 * `echo` tool is NOT part of this registry.
 *
 * Building is async (image processor, sandbox initialization, and — when configured — the MCP
 * `tools/list` load) and should happen once per runtime, not once per conversation.
 */
export interface ProductionRegistryOptions {
  /** Tool names configured in `VELA_APPROVAL_TOOLS` (approval gate policy). */
  approvalTools?: readonly string[];
  /** Unified `VELA_DURABLE_PENDING` switch (default false): park tools + approval gate. */
  durablePending?: boolean;
  /** Loaded MCP bridge (empty when `VELA_MCP_SERVERS` is unset). */
  mcp?: { extension: Extension; toolNames: string[] };
  toolScope?: PiToolScope;
}

export async function createProductionRegistry(options: ProductionRegistryOptions = {}): Promise<Registry> {
  const registry = createRegistry();

  let images;
  try {
    images = await createNodePiImages({ worker: true });
  } catch (error) {
    console.warn(JSON.stringify({
      event: "pi-images-unavailable",
      message: error instanceof Error ? error.message : String(error),
    }));
  }
  const install = (extension: Extension) =>
    registry.install(withPiToolContext(canonicalizeExtensionToolSchemas(extension), options.toolScope));

  install(hardenedCodingTools(images ? { images } : {}));

  install(createToolSearchExtension());

  const Sandbox = options.durablePending ? PendingCodemodeSandbox : CodemodeSandbox;
  const codemode = createCodemodeExtension({
    sandbox: new Sandbox({
      timeoutMs: CODEMODE_TIMEOUT_MS,
      memoryLimitBytes: CODEMODE_MEMORY_LIMIT_BYTES,
    }),
    models: true,
  });
  install(options.durablePending ? expireCodemodePendingOnTimeout(codemode) : codemode);

  install(codingHardeningExtension());

  // Install the MCP bridge before the audit extension so its tools are wrapped.
  const mcpToolNames = options.mcp?.toolNames ?? [];
  if (options.mcp && mcpToolNames.length > 0) {
    install(options.mcp.extension);
  }

  // Agent artifact publishing (D3a §3). Installed before the audit extension so publishes are
  // retained in tool history, and before pending so its wraps stay outermost.
  install(createArtifactPublishExtension());

  // Installed after the audit extension: its hooks see tool calls without wrapping the audit.
  install(createPendingExtension({
    approvalTools: options.approvalTools ?? [],
    durablePending: options.durablePending === true,
  }));

  // Installed last, so its wraps are the outermost layer over the built-in
  // tools and the loaded MCP tools.
  install(createToolAuditExtension(mcpToolNames));

  return registry;
}
