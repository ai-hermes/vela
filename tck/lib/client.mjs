/**
 * Minimal black-box HTTP/SSE client for the Vela runtime protocol.
 *
 * The TCK acts as the control plane: it sends bearer-authenticated JSON requests,
 * collects SSE progress frames, polls submissions to a terminal state and pages
 * through retained tool history. It never imports runtime or adapter source code.
 */
import { setTimeout as delay } from "node:timers/promises";

export function createClient({ baseUrl, token }) {
  const authHeader = `Bearer ${token}`;

  async function raw(method, path, options = {}) {
    const {
      body,
      rawBody,
      headers = {},
      auth = true,
      timeoutMs = 15000,
    } = options;
    const requestHeaders = { ...headers };
    if (auth) requestHeaders.authorization = authHeader;
    let payload;
    if (rawBody !== undefined) {
      payload = rawBody;
    } else if (body !== undefined) {
      payload = JSON.stringify(body);
      if (requestHeaders["content-type"] === undefined) {
        requestHeaders["content-type"] = "application/json";
      }
    }
    let response;
    try {
      response = await fetch(baseUrl + path, {
        method,
        headers: requestHeaders,
        body: payload,
        signal: AbortSignal.timeout(timeoutMs),
      });
    } catch (error) {
      throw new Error(`${method} ${path} failed: ${error?.message ?? error}`, { cause: error });
    }
    const text = await response.text();
    let parsed;
    let parseError;
    if (text.length > 0) {
      try {
        parsed = JSON.parse(text);
      } catch (error) {
        parseError = error;
      }
    }
    return {
      status: response.status,
      headers: response.headers,
      text,
      body: parsed,
      parseError,
    };
  }

  function submit(payload, options = {}) {
    return raw("POST", "/submissions", { ...options, body: payload });
  }

  function status(id, options = {}) {
    return raw("GET", `/submissions/${id}`, options);
  }

  function toolsPath(id, { limit, cursor } = {}) {
    const params = new URLSearchParams();
    if (limit !== undefined) params.set("limit", String(limit));
    if (cursor !== undefined) params.set("cursor", String(cursor));
    const query = params.toString();
    return `/submissions/${id}/tools${query ? `?${query}` : ""}`;
  }

  function tools(id, options = {}) {
    return raw("GET", toolsPath(id, options));
  }

  async function waitForTerminal(id, { timeoutMs = 20000, intervalMs = 40 } = {}) {
    const deadline = Date.now() + timeoutMs;
    let last;
    while (Date.now() < deadline) {
      const response = await status(id, { timeoutMs: Math.min(5000, timeoutMs) });
      if (response.status !== 200) {
        throw new Error(`GET /submissions/${id} returned ${response.status}: ${response.text.slice(0, 500)}`);
      }
      last = response.body;
      const current = last?.status;
      if (current === "done" || current === "unanswered") return last;
      if (current !== "queued" && current !== "placed") {
        throw new Error(`GET /submissions/${id} returned unexpected status ${JSON.stringify(current)}: ${response.text.slice(0, 500)}`);
      }
      await delay(intervalMs);
    }
    throw new Error(`submission ${id} did not settle within ${timeoutMs}ms; last=${JSON.stringify(last)?.slice(0, 500)}`);
  }

  async function waitForRecord(id, predicate, { timeoutMs = 15000, intervalMs = 40, label = "condition" } = {}) {
    const deadline = Date.now() + timeoutMs;
    let last;
    while (Date.now() < deadline) {
      const response = await status(id, { timeoutMs: Math.min(5000, timeoutMs) });
      if (response.status !== 200) {
        throw new Error(`GET /submissions/${id} returned ${response.status}: ${response.text.slice(0, 500)}`);
      }
      last = response.body;
      if (predicate(last)) return last;
      await delay(intervalMs);
    }
    throw new Error(
      `submission ${id} did not reach ${label} within ${timeoutMs}ms; last=${JSON.stringify(last)?.slice(0, 500)}`,
    );
  }

  function waitForPending(id, { count = 1, timeoutMs = 15000, intervalMs = 40 } = {}) {
    return waitForRecord(
      id,
      (record) => Array.isArray(record?.pendingInputs) && record.pendingInputs.length >= count,
      { timeoutMs, intervalMs, label: `>=${count} pending input(s)` },
    );
  }

  async function waitForProgress(id, predicate, { timeoutMs = 15000 } = {}) {
    const controller = new AbortController();
    const timer = setTimeout(() => controller.abort(new Error("progress timeout")), timeoutMs);
    let response;
    try {
      response = await fetch(`${baseUrl}/submissions/${id}/stream`, {
        headers: { authorization: authHeader, accept: "text/event-stream" },
        signal: controller.signal,
      });
      if (!response.ok || !response.body) {
        const text = await response.text().catch(() => "");
        throw new Error(`GET /submissions/${id}/stream returned ${response.status}: ${text.slice(0, 500)}`);
      }
      const reader = response.body.getReader();
      const decoder = new TextDecoder();
      let buffer = "";
      const parseBlock = (block) => {
        if (!block.trim()) return undefined;
        let event = "message";
        const dataLines = [];
        for (const line of block.split(/\r?\n/)) {
          if (line.startsWith(":")) continue;
          const colon = line.indexOf(":");
          const field = colon === -1 ? line : line.slice(0, colon);
          let value = colon === -1 ? "" : line.slice(colon + 1);
          if (value.startsWith(" ")) value = value.slice(1);
          if (field === "event") event = value;
          else if (field === "data") dataLines.push(value);
        }
        if (event !== "progress") return undefined;
        try {
          return JSON.parse(dataLines.join("\n"));
        } catch {
          return undefined;
        }
      };
      try {
        while (true) {
          const { done, value } = await reader.read();
          if (done) break;
          buffer += decoder.decode(value, { stream: true });
          let match;
          while ((match = /\r?\n\r?\n/.exec(buffer)) !== null) {
            const snapshot = parseBlock(buffer.slice(0, match.index));
            buffer = buffer.slice(match.index + match[0].length);
            if (snapshot && predicate(snapshot)) {
              controller.abort();
              await reader.cancel().catch(() => {});
              return snapshot;
            }
          }
        }
        const tail = buffer + decoder.decode();
        if (tail.trim()) {
          const snapshot = parseBlock(tail);
          if (snapshot && predicate(snapshot)) return snapshot;
        }
      } finally {
        await reader.cancel().catch(() => {});
      }
      throw new Error(`progress stream for submission ${id} ended before a matching snapshot`);
    } catch (error) {
      if (controller.signal.aborted && !(error?.message ?? "").includes("ended before")) {
        throw new Error(`no matching progress snapshot for submission ${id} within ${timeoutMs}ms`);
      }
      throw error;
    } finally {
      clearTimeout(timer);
    }
  }

  async function stream(id, { timeoutMs = 15000, headers = {} } = {}) {
    const controller = new AbortController();
    const timer = setTimeout(() => controller.abort(new Error("sse timeout")), timeoutMs);
    const events = [];
    let statusCode = 0;
    let contentType = "";
    let rawText = "";
    let ended = false;
    try {
      const response = await fetch(`${baseUrl}/submissions/${id}/stream`, {
        headers: {
          authorization: authHeader,
          accept: "text/event-stream",
          ...headers,
        },
        signal: controller.signal,
      });
      statusCode = response.status;
      contentType = response.headers.get("content-type") ?? "";
      if (!response.ok || !response.body) {
        rawText = await response.text().catch(() => "");
        let body;
        try {
          body = JSON.parse(rawText);
        } catch {
          body = undefined;
        }
        return { status: statusCode, contentType, events, ended: false, raw: rawText, body };
      }
      const reader = response.body.getReader();
      const decoder = new TextDecoder();
      let buffer = "";
      const flush = (block) => {
        if (!block.trim()) return;
        let event = "message";
        const dataLines = [];
        for (const line of block.split(/\r?\n/)) {
          if (line.startsWith(":")) continue;
          const colon = line.indexOf(":");
          const field = colon === -1 ? line : line.slice(0, colon);
          let value = colon === -1 ? "" : line.slice(colon + 1);
          if (value.startsWith(" ")) value = value.slice(1);
          if (field === "event") event = value;
          else if (field === "data") dataLines.push(value);
        }
        const rawData = dataLines.join("\n");
        let data = rawData;
        try {
          data = JSON.parse(rawData);
        } catch {
          // Leave non-JSON data as a string for diagnostics.
        }
        events.push({ event, data, rawData });
      };
      while (true) {
        const { done, value } = await reader.read();
        if (done) {
          ended = true;
          break;
        }
        const chunk = decoder.decode(value, { stream: true });
        rawText += chunk;
        buffer += chunk;
        let match;
        while ((match = /\r?\n\r?\n/.exec(buffer)) !== null) {
          flush(buffer.slice(0, match.index));
          buffer = buffer.slice(match.index + match[0].length);
        }
      }
      const tail = buffer + decoder.decode();
      if (tail.trim()) flush(tail);
      return { status: statusCode, contentType, events, ended, raw: rawText };
    } catch (error) {
      if (controller.signal.aborted) {
        throw new Error(
          `SSE /submissions/${id}/stream timed out after ${timeoutMs}ms; received ${events.length} events; raw=${rawText.slice(0, 500)}`,
        );
      }
      throw error;
    } finally {
      clearTimeout(timer);
    }
  }

  return {
    baseUrl,
    token,
    raw,
    submit,
    status,
    waitForTerminal,
    waitForRecord,
    waitForPending,
    waitForProgress,
    stream,
    tools,
  };
}
