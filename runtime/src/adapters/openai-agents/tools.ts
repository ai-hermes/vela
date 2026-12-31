/**
 * Local coding tools for the OpenAI adapter: `read`, `write`, `edit`, `bash`.
 *
 * The schemas and descriptions mirror the pi-durable coding tools closely enough that a model
 * trained/prompted against either behaves the same. Every call is timed and captured through a
 * {@link ToolCallSink} so it can be retained as a Runtime Protocol v1 `ToolCallRecord`; the sink
 * is the authoritative source of arguments/details/timing/isError, not the SDK stream events.
 *
 * Deliberately absent (and declared unsupported in capabilities): `codemode`, `tool_search`,
 * image reading, and hosted OpenAI tools. `read` returns text only.
 */

import { spawn, type ChildProcess, type ChildProcessWithoutNullStreams, type SpawnOptionsWithoutStdio } from "node:child_process";
import { addAbortListener } from "node:events";
import { mkdir, readFile, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { dirname, isAbsolute, join, resolve } from "node:path";
import type { Readable } from "node:stream";
import { tool, type FunctionTool } from "@openai/agents";
import type { ProtocolJson, ProtocolObject, ToolCallContent, ToolCallRecord } from "../../protocol.js";
import { DEFAULT_BASH_TIMEOUT_SECONDS, MAX_BASH_TIMEOUT_SECONDS, normalizeBashTimeoutSeconds } from "../../bash-limits.js";
import { sanitizedShellEnv } from "../../safe-env.js";
import { assertWithinWorkspace } from "../../workspace-boundary.js";
import { z } from "zod";
import type { CapturedToolCall, ToolCallSink } from "./types.js";

export const READ_MAX_LINES = 2000;
export const READ_MAX_BYTES = 50 * 1024;
export const BASH_MAX_LINES = 2000;
export const BASH_MAX_BYTES = 50 * 1024;
export { DEFAULT_BASH_TIMEOUT_SECONDS, MAX_BASH_TIMEOUT_SECONDS };
const EXEC_MAX_BUFFER = 16 * 1024 * 1024;
const STDIO_DRAIN_MS = 500;

/** The environment a `bash` child gets when the caller passes none: the shared whitelist, never `process.env`. */
export function defaultShellEnv(): Record<string, string> {
  return sanitizedShellEnv();
}

export interface CreateLocalToolsOptions {
  /** Working directory every relative path resolves against. */
  cwd: string;
  sink: ToolCallSink;
  now?: () => number;
  /** Overrides for the shell environment. Defaults to the shared safe allow-list, never `process.env`. */
  env?: NodeJS.ProcessEnv;
  shellPath?: string;
  /**
   * Retained records from a previous attempt, keyed by `callId`. When a resumed `RunState`
   * re-dispatches a tool call that already settled, the stored output is returned instead of
   * re-executing the body, so a crash cannot duplicate a tool side effect. Call IDs that are absent
   * (or still `running`) execute normally.
   */
  replay?: ReadonlyMap<string, ToolCallRecord>;
  /** Tool names configured with the boolean constant `needsApproval: true`. */
  approvalTools?: ReadonlySet<string>;
}

/** True when a retained record is a settled result we can safely reuse. */
function isSettled(record: ToolCallRecord | undefined): record is ToolCallRecord {
  return record !== undefined && (record.status === "done" || record.status === "error");
}

/** The model-visible text of a retained output (text parts joined). */
export function outputText(parts: readonly ToolCallContent[]): string {
  let text = "";
  for (const part of parts) {
    if (part.type === "text") text += part.text;
  }
  return text;
}

interface ToolOutcome {
  output: string;
  details?: ProtocolJson;
  structuredOutput?: ProtocolJson;
  isError?: boolean;
  error?: string | null;
  status?: "aborted";
}

function utf8Bytes(text: string): number {
  return Buffer.byteLength(text, "utf8");
}

/** Keep the first `maxBytes` bytes without splitting a surrogate pair. */
function headByBytes(text: string, maxBytes: number): { text: string; truncated: boolean } {
  if (utf8Bytes(text) <= maxBytes) return { text, truncated: false };
  let low = 0;
  let high = text.length;
  while (low < high) {
    const mid = Math.floor((low + high + 1) / 2);
    if (utf8Bytes(text.slice(0, mid)) <= maxBytes) low = mid;
    else high = mid - 1;
  }
  if (low > 0 && low < text.length) {
    const code = text.charCodeAt(low - 1);
    if (code >= 0xd800 && code <= 0xdbff) low -= 1;
  }
  return { text: text.slice(0, low), truncated: true };
}

/** Keep the last `maxBytes` bytes. */
function tailByBytes(text: string, maxBytes: number): { text: string; truncated: boolean } {
  if (utf8Bytes(text) <= maxBytes) return { text, truncated: false };
  let low = 0;
  let high = text.length;
  while (low < high) {
    const mid = Math.floor((low + high + 1) / 2);
    if (utf8Bytes(text.slice(text.length - mid)) <= maxBytes) low = mid;
    else high = mid - 1;
  }
  let start = text.length - low;
  if (start > 0 && start < text.length) {
    const code = text.charCodeAt(start);
    if (code >= 0xdc00 && code <= 0xdfff) start += 1; // do not start on a low surrogate
  }
  return { text: text.slice(start), truncated: true };
}

function truncateHead(text: string): { text: string; truncated: boolean } {
  const lines = text.split("\n");
  let truncated = false;
  let selected = lines;
  if (lines.length > READ_MAX_LINES) {
    selected = lines.slice(0, READ_MAX_LINES);
    truncated = true;
  }
  const joined = selected.join("\n");
  const bounded = headByBytes(joined, READ_MAX_BYTES);
  return { text: bounded.text, truncated: truncated || bounded.truncated };
}

function truncateTail(text: string): { text: string; truncated: boolean } {
  const lines = text.split("\n");
  let truncated = false;
  let selected = lines;
  if (lines.length > BASH_MAX_LINES) {
    selected = lines.slice(lines.length - BASH_MAX_LINES);
    truncated = true;
  }
  const joined = selected.join("\n");
  const bounded = tailByBytes(joined, BASH_MAX_BYTES);
  return { text: bounded.text, truncated: truncated || bounded.truncated };
}

async function spillFullOutput(callId: string, text: string): Promise<string | undefined> {
  if (text === "") return undefined;
  const safe = callId.replace(/[^a-zA-Z0-9._-]+/g, "_");
  const dir = join(tmpdir(), "vela-openai-agents-output");
  await mkdir(dir, { recursive: true });
  const path = join(dir, `${safe}.log`);
  await writeFile(path, text, "utf8");
  return path;
}

/**
 * Resolve a tool path and confine it to the conversation workspace. Symlinks (including dangling
 * ones) are resolved before the containment check, so a link planted in the workspace cannot
 * redirect a read/write/edit outside it. Returns the canonical absolute path that was checked.
 */
async function resolvePath(cwd: string, path: string): Promise<string> {
  const absolute = isAbsolute(path) ? path : resolve(cwd, path);
  return assertWithinWorkspace(cwd, absolute);
}

function messageOf(error: unknown): string {
  if (error instanceof Error) return error.message;
  return typeof error === "string" ? error : JSON.stringify(error);
}

interface ExecOutcome {
  stdout: string;
  stderr: string;
  exitCode: number;
  stoppedBy?: "timeout" | "abort" | "buffer";
}

/**
 * Signal the shell's process group so descendants that inherit its stdio also stop.
 */
function killProcessGroup(child: ChildProcess): void {
  const pid = child.pid;
  if (pid === undefined) return;
  if (process.platform !== "win32") {
    try {
      process.kill(-pid, "SIGKILL");
      return;
    } catch {
      // Fall through to a direct kill (for example when the child already exited).
    }
  }
  try { child.kill("SIGKILL"); } catch { /* already gone */ }
}

type SpawnShell = (command: string, options: SpawnOptionsWithoutStdio) => ChildProcessWithoutNullStreams;

/** @internal The spawn override allows tests to hold stdio open independently of process exit. */
export function runShell(
  command: string,
  options: { cwd: string; timeoutMs: number; shell: string; env: NodeJS.ProcessEnv },
  signal?: AbortSignal,
  spawnShell: SpawnShell = spawn,
): Promise<ExecOutcome> {
  if (signal?.aborted) {
    return Promise.resolve({ stdout: "", stderr: "", exitCode: 1, stoppedBy: "abort" });
  }
  return new Promise((resolvePromise) => {
    // exec() does not forward detached. Spawn the shell directly to own its process group.
    const child = spawnShell(command, {
      cwd: options.cwd,
      shell: options.shell,
      env: options.env,
      detached: process.platform !== "win32",
    });
    let stoppedBy: ExecOutcome["stoppedBy"];
    let exitCode: number | null = null;
    let drain: ReturnType<typeof setTimeout> | undefined;
    const startDrain = () => {
      // Inherited pipes can remain open after exit or SIGKILL. Give ordinary stdio time to close.
      drain ??= setTimeout(() => {
        // After a normal exit, same-group background jobs can still hold the pipes open.
        if (stoppedBy === undefined) killProcessGroup(child);
        finish(exitCode);
        child.stdin.destroy();
        child.stdout.destroy();
        child.stderr.destroy();
        child.unref();
      }, STDIO_DRAIN_MS);
    };
    const stop = (reason: NonNullable<ExecOutcome["stoppedBy"]>) => {
      if (stoppedBy !== undefined) return;
      stoppedBy = reason;
      startDrain();
      killProcessGroup(child);
    };
    const collect = (stream: Readable) => {
      const chunks: Buffer[] = [];
      let remaining = EXEC_MAX_BUFFER;
      const onData = (chunk: Buffer) => {
        if (remaining > 0) chunks.push(chunk.subarray(0, remaining));
        if (chunk.length > remaining) stop("buffer");
        remaining = Math.max(0, remaining - chunk.length);
      };
      stream.on("data", onData);
      return { chunks, dispose: () => stream.off("data", onData) };
    };
    const stdout = collect(child.stdout);
    const stderr = collect(child.stderr);
    const timeout = setTimeout(() => stop("timeout"), options.timeoutMs);
    const abort = signal && addAbortListener(signal, () => stop("abort"));
    const onExit = (code: number | null) => {
      exitCode = code;
      startDrain();
    };
    const onError = () => { /* Failed spawns also emit close with a negative exit code. */ };
    const finish = (code: number | null) => {
      clearTimeout(timeout);
      clearTimeout(drain);
      abort?.[Symbol.dispose]();
      child.off("exit", onExit);
      child.off("error", onError);
      child.off("close", finish);
      stdout.dispose();
      stderr.dispose();
      resolvePromise({
        stdout: Buffer.concat(stdout.chunks).toString("utf8"),
        stderr: Buffer.concat(stderr.chunks).toString("utf8"),
        exitCode: stoppedBy === "buffer" || code === null || code < 0 ? 1 : code,
        stoppedBy,
      });
    };
    child.once("exit", onExit);
    child.on("error", onError);
    child.once("close", finish);
  });
}

/**
 * Build the local tool set. A fresh set is created per run because each tool closes over the run's
 * sink; the schemas and behavior are stateless.
 */
export function createLocalTools(options: CreateLocalToolsOptions): FunctionTool<any, any, any>[] {
  const now = options.now ?? (() => Date.now());
  const shell = options.shellPath ?? process.env.SHELL ?? "/bin/bash";
  const env = options.env ?? defaultShellEnv();

  /** Run one tool body and report the settled call to the sink exactly once. */
  const wrap = async (
    name: string,
    details: Parameters<FunctionTool["invoke"]>[2],
    args: ProtocolObject,
    run: (callId: string) => Promise<ToolOutcome>,
  ): Promise<string> => {
    const call = details?.toolCall;
    if (!call || typeof call.callId !== "string" || call.callId === "") {
      return `invalid_tool_call_id: ${name} requires the SDK tool call ID`;
    }
    const { callId } = call;
    // Replay guard: a resumed run must never repeat a tool call that already produced a record.
    const prior = options.replay?.get(callId);
    if (isSettled(prior)) return outputText(prior.output);
    const execution = await options.sink.start?.(call, args);
    if (execution?.result) return outputText(execution.result.output);
    const callIdentity = execution?.callIdentity ?? callId;
    const startedAt = execution?.startedAt ?? now();
    details?.signal?.throwIfAborted();
    let outcome: ToolOutcome;
    try {
      const body = () => run(callIdentity);
      outcome = await (execution?.run(body) ?? body());
    } catch (error) {
      outcome = { output: `Error: ${messageOf(error)}`, isError: true, error: messageOf(error) };
    }
    const endedAt = now();
    const isError = outcome.isError === true;
    const captured: CapturedToolCall = {
      callId,
      name,
      arguments: args,
      status: outcome.status ?? (isError ? "error" : "done"),
      isError,
      error: outcome.error ?? (isError ? outcome.output : null),
      output: outcome.output === "" ? [] : [{ type: "text", text: outcome.output }],
      ...(outcome.details === undefined ? {} : { details: outcome.details }),
      ...(outcome.structuredOutput === undefined ? {} : { structuredOutput: outcome.structuredOutput }),
      startedAt,
      endedAt,
      durationMs: Math.max(0, endedAt - startedAt),
    };
    await options.sink.settle(captured, callIdentity);
    return outcome.output;
  };

  const approvalFor = (name: string): { needsApproval?: true } =>
    options.approvalTools?.has(name) ? { needsApproval: true } : {};

  const readTool = tool({
    name: "read",
    ...approvalFor("read"),
    description:
      `Read the contents of a text file. Output is truncated to ${READ_MAX_LINES} lines or ` +
      `${READ_MAX_BYTES / 1024}KB (whichever is hit first). Use offset/limit for large files.`,
    parameters: z.object({
      path: z.string().describe("Path to the file to read (relative or absolute)"),
      offset: z.number().int().optional().describe("Line number to start reading from (1-indexed)"),
      limit: z.number().int().optional().describe("Maximum number of lines to read"),
    }),
    async execute({ path, offset, limit }, _context, details) {
      const args: ProtocolObject = {
        path,
        ...(offset === undefined ? {} : { offset }),
        ...(limit === undefined ? {} : { limit }),
      };
      return wrap("read", details, args, async () => {
        const absolute = await resolvePath(options.cwd, path);
        const content = await readFile(absolute, "utf8");
        const allLines = content.split("\n");
        const start = offset === undefined ? 0 : Math.max(0, offset - 1);
        const selected = limit === undefined ? allLines.slice(start) : allLines.slice(start, start + limit);
        const joined = selected.join("\n");
        const bounded = headByBytes(joined, READ_MAX_BYTES);
        const truncated = bounded.truncated || (limit !== undefined && start + limit < allLines.length);
        const detailsJson: ProtocolJson = {
          ...(truncated ? { truncation: { truncated: true, totalLines: allLines.length } } : {}),
        };
        const note = truncated
          ? `\n\n[truncated: showing ${selected.length} of ${allLines.length} lines; continue with offset]`
          : "";
        return { output: bounded.text + note, details: detailsJson, structuredOutput: bounded.text };
      });
    },
  });

  const writeTool = tool({
    name: "write",
    ...approvalFor("write"),
    description:
      "Write content to a file. Creates the file if it doesn't exist, overwrites if it does. " +
      "Automatically creates parent directories.",
    parameters: z.object({
      path: z.string().describe("Path to the file to write (relative or absolute)"),
      content: z.string().describe("Content to write to the file"),
    }),
    async execute({ path, content }, _context, details) {
      return wrap("write", details, { path, content }, async () => {
        const absolute = await resolvePath(options.cwd, path);
        await mkdir(dirname(absolute), { recursive: true });
        await writeFile(absolute, content, "utf8");
        return { output: `Successfully wrote to ${path}`, structuredOutput: { path, bytes: utf8Bytes(content) } };
      });
    },
  });

  const editTool = tool({
    name: "edit",
    ...approvalFor("edit"),
    description:
      "Edit a single file using exact text replacement. Every edits[].oldText must match a unique, " +
      "non-overlapping region of the original file. If two changes affect the same block or nearby " +
      "lines, merge them into one edit instead of emitting overlapping edits. Do not include large " +
      "unchanged regions just to connect distant changes.",
    parameters: z.object({
      path: z.string().describe("Path to the file to edit (relative or absolute)"),
      edits: z
        .array(
          z.object({
            oldText: z.string().describe("Exact text for one targeted replacement"),
            newText: z.string().describe("Replacement text for this targeted edit"),
          }),
        )
        .describe("One or more targeted replacements, matched against the original file"),
    }),
    async execute({ path, edits }, _context, details) {
      const args: ProtocolObject = {
        path,
        edits: edits.map((edit) => ({ oldText: edit.oldText, newText: edit.newText })),
      };
      return wrap("edit", details, args, async () => {
        if (edits.length === 0) throw new Error("edits must contain at least one replacement");
        const absolute = await resolvePath(options.cwd, path);
        const original = await readFile(absolute, "utf8");
        interface Range {
          start: number;
          end: number;
          replacement: string;
        }
        const ranges: Range[] = [];
        for (const edit of edits) {
          const first = original.indexOf(edit.oldText);
          if (first === -1) throw new Error(`oldText not found in ${path}`);
          if (original.indexOf(edit.oldText, first + 1) !== -1) {
            throw new Error(`oldText is not unique in ${path}; include more surrounding text`);
          }
          ranges.push({ start: first, end: first + edit.oldText.length, replacement: edit.newText });
        }
        ranges.sort((a, b) => a.start - b.start);
        for (let index = 1; index < ranges.length; index += 1) {
          if (ranges[index]!.start < ranges[index - 1]!.end) {
            throw new Error(`edits overlap in ${path}; merge them into one edit`);
          }
        }
        let updated = original;
        for (const range of [...ranges].reverse()) {
          updated = updated.slice(0, range.start) + range.replacement + updated.slice(range.end);
        }
        await writeFile(absolute, updated, "utf8");
        return {
          output: `Successfully replaced ${edits.length} block(s) in ${path}.`,
          details: { edits: edits.length } as ProtocolJson,
        };
      });
    },
  });

  const bashTool = tool({
    name: "bash",
    ...approvalFor("bash"),
    description:
      `Execute a bash command in the current working directory. Returns combined stdout and stderr. ` +
      `Output is truncated to last ${BASH_MAX_LINES} lines or ${BASH_MAX_BYTES / 1024}KB (whichever is ` +
      `hit first). If truncated, full output is saved to a temp file. Optionally provide a timeout ` +
      `in seconds.`,
    parameters: z.object({
      command: z.string().describe("Bash command to execute"),
      timeout: z
        .number()
        .optional()
        .describe(
          `Timeout in seconds (optional; defaults to ${DEFAULT_BASH_TIMEOUT_SECONDS}, capped at ${MAX_BASH_TIMEOUT_SECONDS})`,
        ),
    }),
    async execute({ command, timeout }, _context, details) {
      const args: ProtocolObject = { command, ...(timeout === undefined ? {} : { timeout }) };
      return wrap("bash", details, args, async (callId) => {
        // A missing, zero, negative, or non-finite timeout uses the default; a value above the cap
        // is clamped. The command is killed on timeout and the error result reports it.
        const timeoutSeconds = normalizeBashTimeoutSeconds(timeout);
        const outcome = await runShell(command, {
          cwd: options.cwd,
          timeoutMs: timeoutSeconds * 1000,
          shell,
          env,
        }, details?.signal);
        if (outcome.stoppedBy === "abort") {
          return { output: "aborted", status: "aborted", isError: true };
        }
        const combined = outcome.stderr === "" ? outcome.stdout : `${outcome.stdout}${outcome.stdout && !outcome.stdout.endsWith("\n") ? "\n" : ""}${outcome.stderr}`;
        const retained = truncateTail(combined);
        const fullOutputPath = retained.truncated ? await spillFullOutput(callId, combined) : undefined;
        const structuredOutput: ProtocolJson = {
          output: retained.text,
          truncated: retained.truncated,
          ...(fullOutputPath === undefined ? {} : { fullOutputPath }),
          exitCode: outcome.exitCode,
        };
        if (outcome.stoppedBy === "timeout") {
          return {
            output: `Command timed out after ${timeoutSeconds} seconds`,
            details: structuredOutput,
            structuredOutput,
            isError: true,
            error: `Command timed out after ${timeoutSeconds} seconds`,
          };
        }
        if (outcome.exitCode !== 0) {
          return {
            output: retained.text,
            details: structuredOutput,
            structuredOutput,
            isError: true,
            error: `Command exited with code ${outcome.exitCode}`,
          };
        }
        return { output: retained.text, details: structuredOutput, structuredOutput };
      });
    },
  });

  return [readTool, writeTool, editTool, bashTool];
}

/** Names this adapter implements. Anything else is unsupported (no codemode/tool_search). */
export const LOCAL_TOOL_NAMES = ["read", "write", "edit", "bash"] as const;
export type LocalToolName = (typeof LOCAL_TOOL_NAMES)[number];

/** Convert tool output to the protocol's `ToolCallContent[]`; exposed for tests. */
export function toContent(text: string): ToolCallContent[] {
  return text === "" ? [] : [{ type: "text", text }];
}
