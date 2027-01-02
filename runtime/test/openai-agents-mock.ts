/**
 * A minimal local OpenAI **Chat Completions** mock for the OpenAI Agents adapter tests.
 *
 * The adapter defaults to the Responses API; mocking the Responses streaming protocol is
 * substantially more involved, so the HTTP-level end-to-end tests in this directory exercise the
 * SDK's Chat Completions model (`VELA_LLM_API=chat_completions`), which is the documented
 * downgrade. The adapter<->protocol mapping under test is identical for both surfaces.
 *
 * The server answers `POST /v1/chat/completions` with either a streamed SSE body (when the request
 * sets `stream: true`) or a JSON body. A responder decides each turn's text/tool calls.
 */

import { createServer, type Server } from "node:http";
import type { AddressInfo } from "node:net";

export interface MockToolCall {
  id?: string;
  name: string;
  arguments: Record<string, unknown> | string;
}

export interface ModelTurn {
  text?: string;
  badRequest?: string;
  disconnect?: boolean;
  toolCalls?: MockToolCall[];
  usage?: {
    prompt_tokens: number;
    completion_tokens: number;
    total_tokens: number;
    prompt_tokens_details?: { cached_tokens?: number };
    completion_tokens_details?: { reasoning_tokens?: number };
  };
  /** Delay before responding; used to keep a run in flight for busy/sleep tests. */
  delayMs?: number;
}

export interface MockModelCall {
  index: number;
  stream: boolean;
  body: Record<string, unknown>;
}

export type MockResponder = (call: MockModelCall) => ModelTurn | Promise<ModelTurn>;

export interface MockModelServer {
  url: string;
  calls: MockModelCall[];
  close(): Promise<void>;
  /** Resolves once `count` model calls have been received. */
  waitForCalls(count: number, timeoutMs?: number): Promise<void>;
}

const DEFAULT_USAGE = { prompt_tokens: 10, completion_tokens: 5, total_tokens: 15 };

function toArgumentString(value: Record<string, unknown> | string): string {
  return typeof value === "string" ? value : JSON.stringify(value);
}

function chunkBase(index: number): Record<string, unknown> {
  return { id: `chatcmpl-${index}`, object: "chat.completion.chunk", created: index, model: "mock-model" };
}

export function createMockModelServer(responder: MockResponder): Promise<MockModelServer> {
  const calls: MockModelCall[] = [];
  const waiters: Array<{ count: number; resolve: () => void }> = [];
  const server: Server = createServer((req, res) => {
    let raw = "";
    req.on("data", (chunk) => (raw += chunk));
    req.on("end", () => {
      void handle(req.url ?? "/", raw, res);
    });
  });

  const handle = async (url: string, raw: string, res: import("node:http").ServerResponse): Promise<void> => {
    if (!url.endsWith("/chat/completions")) {
      res.writeHead(404, { "content-type": "application/json" });
      res.end(JSON.stringify({ error: { message: "not found" } }));
      return;
    }
    let body: Record<string, unknown> = {};
    try {
      body = JSON.parse(raw || "{}") as Record<string, unknown>;
    } catch {
      body = {};
    }
    const index = calls.length + 1;
    const stream = body.stream === true;
    const call: MockModelCall = { index, stream, body };
    calls.push(call);
    for (const waiter of [...waiters]) {
      if (calls.length >= waiter.count) {
        waiters.splice(waiters.indexOf(waiter), 1);
        waiter.resolve();
      }
    }
    const turn = await responder(call);
    if (turn.delayMs !== undefined) await new Promise((resolve) => setTimeout(resolve, turn.delayMs));
    if (turn.disconnect) {
      res.destroy();
      return;
    }
    if (turn.badRequest) {
      res.writeHead(400, { "content-type": "application/json" });
      res.end(JSON.stringify({ error: { message: turn.badRequest } }));
      return;
    }
    const usage = turn.usage ?? DEFAULT_USAGE;
    if (stream) {
      res.writeHead(200, { "content-type": "text/event-stream", "cache-control": "no-cache", connection: "keep-alive" });
      const send = (payload: unknown) => res.write(`data: ${JSON.stringify(payload)}\n\n`);
      const base = chunkBase(index);
      const toolCalls = turn.toolCalls ?? [];
      if (toolCalls.length > 0) {
        send({
          ...base,
          choices: [
            {
              index: 0,
              delta: {
                role: "assistant",
                tool_calls: toolCalls.map((call, position) => ({
                  index: position,
                  id: call.id,
                  type: "function",
                  function: { name: call.name, arguments: toArgumentString(call.arguments) },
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
      res.write("data: [DONE]\n\n");
      res.end();
      return;
    }

    const toolCalls = turn.toolCalls ?? [];
    const message =
      toolCalls.length > 0
        ? {
            role: "assistant",
            content: turn.text ?? null,
            tool_calls: toolCalls.map((call) => ({
              id: call.id,
              type: "function",
              function: { name: call.name, arguments: toArgumentString(call.arguments) },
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
        choices: [{ index: 0, finish_reason: toolCalls.length > 0 ? "tool_calls" : "stop", message }],
        usage,
      }),
    );
  };

  return new Promise((resolve) => {
    server.listen(0, "127.0.0.1", () => {
      const address = server.address() as AddressInfo;
      resolve({
        url: `http://127.0.0.1:${address.port}/v1`,
        calls,
        close: () =>
          new Promise<void>((done) => {
            server.close(() => done());
          }),
        waitForCalls(count, timeoutMs = 10000) {
          if (calls.length >= count) return Promise.resolve();
          return new Promise<void>((done, reject) => {
            const timer = setTimeout(() => reject(new Error(`only ${calls.length} of ${count} model calls arrived`)), timeoutMs);
            waiters.push({
              count,
              resolve: () => {
                clearTimeout(timer);
                done();
              },
            });
          });
        },
      });
    });
  });
}
