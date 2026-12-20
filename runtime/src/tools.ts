import { createRegistry, type Registry } from "@earendil-works/pi-durable";
import { createCodemodeExtension } from "@earendil-works/pi-durable/codemode";
import { createNodePiImages } from "@earendil-works/pi-durable/images/pi-images/node";
import { createToolSearchExtension } from "@earendil-works/pi-durable/tool-search";
import { createCodingTools } from "@earendil-works/pi-durable/tools";
import { CodemodeSandbox } from "@earendil-works/pi-codemode";
import { createToolAuditExtension } from "./tool-audit.js";

/**
 * Hard budget for one `codemode` script. QuickJS runs synchronously in a worker thread; without a
 * deadline and a memory ceiling a runaway script could pin the worker (and the Actor) indefinitely.
 */
export const CODEMODE_TIMEOUT_MS = 60_000;
export const CODEMODE_MEMORY_LIMIT_BYTES = 256 * 1024 * 1024;

/**
 * The production registry: the full pi-durable coding tool set plus tool search and code mode.
 *
 * - `read` / `write` / `edit` / `bash` from `createCodingTools`, with images prepared by
 *   `createNodePiImages` so `read` can downscale and re-encode image files. If the image
 *   processor cannot initialize we log a warning and fall back to coding tools without it
 *   (images pass through untouched) rather than failing to open the Harness.
 * - `tool_search` so deferred / future MCP tools can be discovered lazily.
 * - `codemode` for scripts over the conversation's tools, with the budget above.
 *
 * Deliberately absent: `createPowerShellTool()` (Linux Actors have no `pwsh`) and any MCP bridge
 * (pi-durable ships none). The deterministic `echo` tool is NOT part of this registry.
 *
 * Building is async (image processor and sandbox initialization) and should happen once per
 * runtime, not once per conversation.
 */
export async function createProductionRegistry(): Promise<Registry> {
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
  registry.install(createCodingTools(images ? { images } : undefined));

  registry.install(createToolSearchExtension());

  registry.install(createCodemodeExtension({
    sandbox: new CodemodeSandbox({
      timeoutMs: CODEMODE_TIMEOUT_MS,
      memoryLimitBytes: CODEMODE_MEMORY_LIMIT_BYTES,
    }),
    models: true,
  }));

  // Installed last, so its wraps are the outermost layer over the built-in tools.
  registry.install(createToolAuditExtension());

  return registry;
}
