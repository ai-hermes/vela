import { createServer } from "node:http";
import { once } from "node:events";
import { createClient } from "./client.mjs";
import { configDigest } from "./config-mount.mjs";

const profile = { provider: "tck", model: "mock-model", capField: "max_tokens", defaultCap: 64 };
export const prompt = "汉🙂";
export const answer = "budget fixture answer";
const tools = [{ type: "function", function: { name: "bash", parameters: { type: "object" } } }];
const usage = { prompt_tokens: 8, completion_tokens: 4, total_tokens: 12,
  prompt_tokens_details: { cached_tokens: 3 }, completion_tokens_details: { reasoning_tokens: 2 } };
function canonical(value) {
  if (Array.isArray(value)) return `[${value.map(canonical).join(",")}]`;
  if (value && typeof value === "object") {
    return `{${Object.keys(value).sort().map((key) => `${JSON.stringify(key)}:${canonical(value[key])}`).join(",")}}`;
  }
  return JSON.stringify(value);
}

export function inputBound({ messages, tools = [] }) {
  return [...messages, ...tools].reduce((sum, item) => sum + Buffer.byteLength(canonical(item)),
    4 * messages.length + (tools.length ? 2 : 0));
}

export function pricing(version, rate, route) {
  const providers = rate === 0 ? {} : { [route.provider]: { [route.model]: {
    inputNanoUsdPerMillion: 2_000_000 * rate, cachedInputNanoUsdPerMillion: 500_000 * rate,
    outputNanoUsdPerMillion: 3_500_000 * rate,
  } } };
  const bytes = canonical({ schemaVersion: 1, providers });
  return { ref: { version, digest: configDigest(bytes) }, bytes };
}
async function listen(handler) {
  const server = createServer(async (req, res) => {
    try {
      let bytes = "";
      for await (const chunk of req) bytes += chunk;
      await handler(req, res, bytes ? JSON.parse(bytes) : undefined, (status, body) =>
        res.writeHead(status, { "content-type": "application/json" }).end(JSON.stringify(body)));
    } catch (error) {
      res.destroy(error);
    }
  });
  await once(server.listen(0, "127.0.0.1"), "listening");
  return { url: `http://127.0.0.1:${server.address().port}`,
    close: () => { server.closeAllConnections(); return new Promise((done) => server.close(done)); } };
}

// Scripted Chat Completions peer. Each captured entry is the actual request body.
export async function provider(t) {
  const calls = [];
  let script = [];
  const peer = await listen(async (req, res, body, send) => {
    if (req.url !== "/v1/chat/completions") return send(404, {});
    calls.push(body);
    const step = script.shift();
    if (!step) return send(500, { error: "unexpected model call" });
    const turn = typeof step === "function" ? await step(body) : step;
    if (turn.disconnect) return res.destroy();
    const message = { role: "assistant", ...(turn.toolCalls ? { tool_calls: turn.toolCalls.map((tool, index) => ({
      ...tool, ...(body.stream ? { index } : {}),
    })) } : { content: answer }) };
    const finish = turn.finish ?? (turn.toolCalls ? "tool_calls" : "stop");
    const base = { id: "chatcmpl-budget", model: body.model, created: 1 };
    const counts = turn.usage ?? usage;
    if (!body.stream) return send(200, { ...base, object: "chat.completion", usage: counts,
      choices: [{ index: 0, message, finish_reason: finish }] });
    res.writeHead(200, { "content-type": "text/event-stream" });
    for (const [delta, reason, reported] of [[message, null], [{}, finish, counts]]) {
      res.write(`data: ${JSON.stringify({ ...base, object: "chat.completion.chunk", usage: reported,
        choices: [{ index: 0, delta, finish_reason: reason }] })}\n\n`);
    }
    res.end("data: [DONE]\n\n");
  });
  t.after(peer.close);
  return { url: peer.url + "/v1", calls, setScript: (steps) => { script = [...steps]; } };
}

// Independent HTTP reference for exercising the assertions before adapters advertise the feature.
export async function reference(t, mock) {
  const runs = new Map(), requests = new Map(), prices = new Map(), warnings = [];
  let url, close, sleeping = false, enforce = true, exhausted = 0;
  const finish = (run, reason) => Object.assign(run.view, reason
    ? { status: "unanswered", reason, pendingInputs: [] } : { status: "done", answer });
  async function turn(run) {
    const { budget, rate, view } = run;
    const body = { model: profile.model, messages: run.messages, tools };
    const input = Buffer.byteLength(JSON.stringify(tools[0])) + 2 +
      run.messages.reduce((sum, item) => sum + 4 + Buffer.byteLength(JSON.stringify(item)), 0);
    const reserved = run.reserved ?? 0;
    const available = (budget?.maxTokens ?? Infinity) - run.tokens - reserved - run.children;
    const costCap = rate && budget?.maxCostNanoUsd !== undefined
      ? Math.floor(((budget.maxCostNanoUsd - run.cost) / rate - 2 * input) / 3.5) : Infinity;
    const cap = Math.min(profile.defaultCap, available - input, costCap);
    const min = budget?.minOutputTokens ?? 1;
    if (budget && (!enforce || (!rate && budget.maxTokens === undefined))) return finish(run, "unavailable");
    if (cap < min) {
      if (!run.counted) exhausted++;
      const minimum = run.tokens + run.children + reserved + input + min;
      if (!run.counted && budget.onExhausted === "pending" && minimum <= budget.ceiling.maxTokens) {
        view.pendingInputs = [{ id: `budget-${exhausted}`, kind: "budget", arguments: {
          current: { maxTokens: budget.maxTokens }, ceiling: budget.ceiling, minimum: { maxTokens: minimum },
        } }];
      } else finish(run, "budget_exhausted");
      run.counted = true;
      return;
    }
    if (budget && !rate && !view.usage) warnings.push({ event: "run_budget_pricing_unavailable",
      provider: profile.provider, model: profile.model });
    body.max_tokens = cap;
    const response = await fetch(mock.url + "/chat/completions", { method: "POST", body: JSON.stringify(body) })
      .catch(() => null);
    if (!response) { run.reserved = input + cap; return; }
    const { choices: [choice], usage: counts } = await response.json();
    const { prompt_tokens: usedIn, completion_tokens: usedOut } = counts;
    const cached = counts.prompt_tokens_details?.cached_tokens ?? 0;
    run.tokens += usedIn + usedOut;
    run.cost += Math.ceil(rate * (2 * (usedIn - cached) + 0.5 * cached + 3.5 * usedOut));
    view.usage = [{ model: profile.model, inputTokens: (view.usage?.[0].inputTokens ?? 0) + usedIn,
      outputTokens: (view.usage?.[0].outputTokens ?? 0) + usedOut }];
    if (choice.finish_reason === "length" && cap < profile.defaultCap) {
      exhausted++;
      return finish(run, "budget_exhausted");
    }
    if (!choice.message.tool_calls) return finish(run);
    run.messages.push(choice.message);
    if (choice.message.tool_calls[0].function.name === "call_agent") {
      view.pendingInputs = choice.message.tool_calls.map((call, i) => ({ id: `child-${i}`, kind: "subagent_call",
        callId: call.id, ...(budget ? { budgetReservation: { maxTokens: Math.floor((budget.maxTokens - run.tokens) /
          (budget.maxParallel + 1)) } } : {}) }));
      return;
    }
    run.messages.push({ role: "tool", tool_call_id: choice.message.tool_calls[0].id, content: "ok" });
    return turn(run);
  }
  const advance = (run) => { run.turn = turn(run).catch((error) => finish(run, String(error))); };
  const restart = async () => {
    if (close) await close();
    ({ url, close } = await listen((req, res, body, send) => {
      if (req.url === "/capabilities") return send(200, { features: {
        runBudget: "fail+pending", runUsage: "final", suspend: true, subagentCalls: true } });
      if (req.url === "/prepare-sleep") { sleeping = true; return send(200, { state: "sleeping" }); }
      if (req.url === "/wake") { sleeping = false; return send(200, { state: "ready" }); }
      if (req.url === "/readyz") return send(sleeping ? 503 : 200, {});
      if (req.method === "POST" && req.url === "/submissions") {
        const replay = requests.get(body.requestId);
        if (replay) return send(202, replay);
        const budget = body.runBudget;
        if (budget && !prices.has(canonical(budget.pricing))) return send(400, { error: "budget pricing snapshot unavailable" });
        const submissionId = runs.size + 1, receipt = { submissionId };
        const run = { budget, rate: prices.get(canonical(budget?.pricing)) ?? 0, tokens: 0, cost: 0, children: 0,
          messages: [{ role: "user", content: body.prompt }], view: { status: "placed", pendingInputs: [] },
          receipts: new Map(), resolved: new Set() };
        requests.set(body.requestId, receipt);
        runs.set(submissionId, run);
        advance(run);
        return send(202, receipt);
      }
      const [, id, action] = req.url.match(/^\/submissions\/(\d+)(?:\/(\w+))?$/) ?? [];
      const run = runs.get(Number(id));
      if (!run) return send(404, {});
      const { view } = run;
      const state = () => view.pendingInputs.length ? "interrupted" : "running";
      if (action === "stream") {
        res.writeHead(200, { "content-type": "text/event-stream" });
        const frame = () => {
          const snapshot = { submissionId: Number(id), state: state(),
            pendingInputs: view.pendingInputs, reason: view.reason };
          res.write(`event: progress\ndata: ${JSON.stringify(snapshot)}\n\n`);
          if (view.status !== "placed") res.end();
        };
        const timer = setInterval(frame, 25);
        res.once("close", () => clearInterval(timer));
        return frame();
      }
      if (!action) return send(200, { ...view, ...(view.status === "placed" ? { state: state() } : { budgetCharge: {
        costCoverageIncomplete: !run.rate, chargedTokens: run.tokens + (run.reserved ?? 0),
        ...(run.rate ? { chargedCostNanoUsd: run.cost } : {}),
      } }) });
      const { idempotencyKey, target, kind, payload } = body;
      const saved = run.receipts.get(idempotencyKey);
      if (saved) return canonical(body) === saved.body ? send(202, saved.receipt) : send(409, {});
      if (run.resolved.has(target)) return send(409, {});
      const pending = view.pendingInputs.find(({ id }) => id === target);
      if (!pending) return send(404, {});
      const isBudget = pending.kind === "budget";
      if (!(isBudget ? ["approve", "reject", "error"] : ["result", "error"]).includes(kind)) return send(400, {});
      if (kind === "approve") {
        const limit = payload.arguments?.maxTokens;
        if (!(limit >= pending.arguments.minimum.maxTokens && limit <= run.budget.ceiling.maxTokens)) return send(400, {});
        run.budget.maxTokens = limit;
        run.counted = false;
      }
      run.resolved.add(target);
      view.pendingInputs = view.pendingInputs.filter(({ id }) => id !== target);
      const receipt = { submissionId: Number(id), inputId: idempotencyKey, accepted: true };
      run.receipts.set(idempotencyKey, { body: canonical(body), receipt });
      if (!isBudget) {
        run.children += payload.budgetSettlement?.chargedTokens ?? 0;
        run.messages.push({ role: "tool", tool_call_id: pending.callId, content: "child result" });
      }
      if (!view.pendingInputs.length) advance(run);
      send(202, receipt);
    }));
  };
  await restart();
  t.after(() => close());
  return { get client() { return createClient({ baseUrl: url, token: "reference" }); },
    mock, profile, restart, route: async (enabled) => { enforce = enabled; }, retry: async (id) => { const run = runs.get(id); await run.turn; advance(run); },
    metric: async () => exhausted, warnings: async () => warnings.slice(),
    install: async (table) => {
      const rate = JSON.parse(table.bytes).providers[profile.provider]?.[profile.model].inputNanoUsdPerMillion ?? 0;
      prices.set(canonical(table.ref), rate / 2_000_000);
      return () => prices.delete(canonical(table.ref));
    },
  };
}
