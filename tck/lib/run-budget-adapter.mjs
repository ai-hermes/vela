import { mkdir, mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";

/** Test-mode fixture for the built-in adapters behind VELA_TEST_RUN_BUDGET=1. */
export async function startRunBudgetAdapterFixture({ t, adapter, mock, startRuntime }) {
  const root = await mkdtemp(join(tmpdir(), "vela-tck-run-budget-"));
  const events = [];
  let lastStderr = "";
  let runtime;

  const syncLogs = () => {
    if (!runtime) return;
    const raw = runtime.stderr();
    let fresh = raw;
    if (lastStderr && raw.startsWith(lastStderr)) fresh = raw.slice(lastStderr.length);
    else if (raw === lastStderr) fresh = "";
    lastStderr = raw;
    for (const line of fresh.split("\n")) {
      const trimmed = line.trim();
      if (!trimmed) continue;
      let parsed;
      try {
        parsed = JSON.parse(trimmed);
      } catch {
        const at = trimmed.indexOf("{");
        if (at < 0) continue;
        try { parsed = JSON.parse(trimmed.slice(at)); } catch { continue; }
      }
      if (parsed && typeof parsed.event === "string") events.push(parsed);
    }
  };

  const baseEnv = {
    VELA_CONFIG_DIR: root,
    VELA_TEST_RUN_BUDGET: "1",
    VELA_RUN_BUDGET_PRICING: "1",
    VELA_DURABLE_PENDING: "1",
    VELA_LLM_PROVIDER: "tck",
    VELA_LLM_MODEL: "mock-model",
    VELA_LLM_BASE_URL: mock.url,
    VELA_LLM_MAX_TOKENS: "64",
    VELA_TEST_RUN_BUDGET_MAX_OUTPUT_TOKENS: "64",
  };
  runtime = await startRuntime(adapter, { env: baseEnv });
  const profile = {
    provider: "tck",
    model: "mock-model",
    capField: adapter === "openai-agents" ? "max_tokens" : "max_completion_tokens",
    defaultCap: 64,
  };

  const target = {
    adapter,
    runtime,
    mock,
    profile,
    root,
    get client() { return runtime.client; },
    get workspaceRoot() { return runtime.workspaceRoot; },
    async restart(options = {}) {
      syncLogs();
      lastStderr = "";
      await runtime.restart(options);
      return target;
    },
    async retry() {},
    async route(enabled) {
      syncLogs();
      lastStderr = "";
      await runtime.restart({
        env: { VELA_TEST_RUN_BUDGET_UNENFORCEABLE: enabled ? undefined : "1" },
      });
    },
    async install(table) {
      const path = join(root, "pricing", table.ref.version, table.ref.digest.replace(":", "-"), "table.json");
      await mkdir(dirname(path), { recursive: true });
      await writeFile(path, table.bytes);
      return async () => { await rm(path, { force: true }); };
    },
    async warnings() {
      syncLogs();
      return events.filter((event) => event.event === "run_budget_pricing_unavailable");
    },
    async metric() {
      syncLogs();
      return events.filter((event) => event.event === "vela_run_budget_exhausted_total").length;
    },
    async stop() {
      syncLogs();
      try { await runtime.stop(); } finally { await rm(root, { recursive: true, force: true }); }
    },
  };
  t.after(() => target.stop());
  return target;
}
