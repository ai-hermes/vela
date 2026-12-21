/**
 * Scripted OpenAI-compatible Chat Completions mock for the Vela protocol TCK.
 *
 * Both adapters can be pointed at this server: pi-durable uses
 * `VELA_LLM_BASE_URL=<mock>/v1` + `VELA_LLM_API=openai-completions`, and openai-agents
 * uses the same base URL with `VELA_LLM_API=chat_completions`. Requests are answered
 * from a per-server script: an array of turns consumed in order, a responder function,
 * or a single turn object. A turn can return text, tool calls, usage and an optional
 * delay (used to keep a run in flight while observing progress).
 */
import { createServer } from "node:http";

const DEFAULT_USAGE = { prompt_tokens: 10, completion_tokens: 5, total_tokens: 15 };

function argString(value) {
  return typeof value === "string" ? value : JSON.stringify(value ?? {});
}

export function createMockModelServer(initialScript = null) {
  let script = initialScript;
  const calls = [];
  const waiters = [];
  const timers = new Set();

  const handle = async (req, res, raw) => {
    res.on("error", () => {});
    const path = new URL(req.url ?? "/", "http://localhost").pathname;
    if (req.method !== "POST" || !path.endsWith("/chat/completions")) {
      res.writeHead(404, { "content-type": "application/json" });
      res.end(JSON.stringify({ error: { message: "not found" } }));
      return;
    }
    let body = {};
    try {
      body = JSON.parse(raw || "{}");
    } catch {
      body = {};
    }
    const index = calls.length + 1;
    const stream = body.stream === true;
    const call = { index, stream, body, path };
    calls.push(call);
    for (const waiter of [...waiters]) {
      if (calls.length >= waiter.count) {
        waiters.splice(waiters.indexOf(waiter), 1);
        clearTimeout(waiter.timer);
        waiter.resolve();
      }
    }

    let turn;
    if (typeof script === "function") turn = await script(call);
    else if (Array.isArray(script)) turn = script.length > 0 ? script.shift() : {};
    else if (script && typeof script === "object") turn = script;
    else turn = {};
    if (typeof turn === "function") turn = await turn(call);
    turn = turn ?? {};

    if (turn.delayMs) {
      await new Promise((resolve) => {
        const timer = setTimeout(() => {
          timers.delete(timer);
          resolve();
        }, turn.delayMs);
        timers.add(timer);
      });
    }
    if (res.destroyed || res.writableEnded) return;

    const usage = turn.usage ?? DEFAULT_USAGE;
    const toolCalls = turn.toolCalls ?? [];
    const base = {
      id: `chatcmpl-${index}`,
      object: "chat.completion.chunk",
      created: index,
      model: "mock-model",
    };

    if (stream) {
      res.writeHead(200, {
        "content-type": "text/event-stream",
        "cache-control": "no-cache",
        connection: "keep-alive",
      });
      const send = (payload) => {
        if (!res.destroyed) res.write(`data: ${JSON.stringify(payload)}\n\n`);
      };
      if (toolCalls.length > 0) {
        send({
          ...base,
          choices: [
            {
              index: 0,
              delta: {
                role: "assistant",
                tool_calls: toolCalls.map((toolCall, position) => ({
                  index: position,
                  id: toolCall.id ?? `call_${index}_${position}`,
                  type: "function",
                  function: {
                    name: toolCall.name,
                    arguments: argString(toolCall.arguments),
                  },
                })),
              },
              finish_reason: null,
            },
          ],
        });
        send({ ...base, choices: [{ index: 0, delta: {}, finish_reason: "tool_calls" }], usage });
      } else {
        const text = turn.text ?? "";
        send({ ...base, choices: [{ index: 0, delta: { role: "assistant", content: "" }, finish_reason: null }] });
        const middle = Math.max(1, Math.ceil(text.length / 2));
        for (const piece of [text.slice(0, middle), text.slice(middle)]) {
          if (piece === "") continue;
          send({ ...base, choices: [{ index: 0, delta: { content: piece }, finish_reason: null }] });
        }
        send({ ...base, choices: [{ index: 0, delta: {}, finish_reason: "stop" }], usage });
      }
      if (!res.destroyed) {
        res.write("data: [DONE]\n\n");
        res.end();
      }
      return;
    }

    const message =
      toolCalls.length > 0
        ? {
            role: "assistant",
            content: turn.text ?? null,
            tool_calls: toolCalls.map((toolCall, position) => ({
              id: toolCall.id ?? `call_${index}_${position}`,
              type: "function",
              function: {
                name: toolCall.name,
                arguments: argString(toolCall.arguments),
              },
            })),
          }
        : { role: "assistant", content: turn.text ?? "" };
    res.writeHead(200, { "content-type": "application/json" });
    res.end(
      JSON.stringify({
        id: `chatcmpl-${index}`,
        object: "chat.completion",
        created: index,
        model: "mock-model",
        choices: [
          {
            index: 0,
            finish_reason: toolCalls.length > 0 ? "tool_calls" : "stop",
            message,
          },
        ],
        usage,
      }),
    );
  };

  const server = createServer((req, res) => {
    let raw = "";
    req.setEncoding("utf8");
    req.on("error", () => {});
    req.on("data", (chunk) => {
      raw += chunk;
    });
    req.on("end", () => {
      void handle(req, res, raw).catch((error) => {
        if (!res.headersSent) res.writeHead(500, { "content-type": "application/json" });
        if (!res.writableEnded) {
          res.end(JSON.stringify({ error: { message: String(error?.message ?? error) } }));
        }
      });
    });
  });

  return new Promise((resolve, reject) => {
    server.once("error", reject);
    server.listen(0, "127.0.0.1", () => {
      server.removeListener("error", reject);
      const address = server.address();
      const url = `http://127.0.0.1:${address.port}/v1`;
      resolve({
        url,
        calls,
        setScript(next) {
          script = next;
        },
        clearCalls() {
          calls.length = 0;
        },
        waitForCalls(count, timeoutMs = 10000) {
          if (calls.length >= count) return Promise.resolve();
          return new Promise((resolveWait, rejectWait) => {
            const waiter = { count, resolve: resolveWait, reject: rejectWait, timer: null };
            waiter.timer = setTimeout(() => {
              const at = waiters.indexOf(waiter);
              if (at >= 0) waiters.splice(at, 1);
              rejectWait(new Error(`only ${calls.length} of ${count} model calls arrived within ${timeoutMs}ms`));
            }, timeoutMs);
            waiters.push(waiter);
          });
        },
        close() {
          for (const timer of timers) clearTimeout(timer);
          timers.clear();
          for (const waiter of waiters.splice(0)) {
            clearTimeout(waiter.timer);
            waiter.reject(new Error("mock model server closed"));
          }
          return new Promise((done) => {
            server.close(() => done());
            server.closeAllConnections?.();
          });
        },
      });
    });
  });
}
