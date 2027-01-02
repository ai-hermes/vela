/**
 * The reference `pi-durable` adapter: wraps the existing `AgentRuntime` (which owns pi-durable's
 * Harness, storage pool, conversation mapping, progress feed and retained tool history) behind the
 * neutral {@link HarnessAdapter} seam. All harness-neutral shape decisions live here; the HTTP
 * envelope in `server.ts` never imports a pi-durable type.
 */

import { randomUUID } from "node:crypto";
import { databaseConfig, schemaName } from "../../config.js";
import type { Hold } from "../../deterministic.js";
import {
  buildCapabilities, PROTOCOL_HARNESS,
  type CancelRequest, type InputRequest, type ProtocolCapabilities, type ToolCallPage,
} from "../../protocol.js";
import { parseApprovalTools, parseDurablePending } from "../../pending.js";
import {
  parseMcpServersConfig,
  parseMcpTimeoutMs,
} from "../../mcp.js";
import { AgentRuntime, HttpError as RuntimeHttpError, type ProgressFeed } from "../../runtime.js";
import { ArtifactStore } from "../../artifact-store.js";
import { artifactRetentionDays } from "../../artifact-retention.js";
import {
  AdapterBusyError,
  AdapterNotFoundError,
  HttpError,
  type AdapterCancelResult,
  type AdapterArtifactContent,
  type AdapterFactoryOptions,
  type AdapterHealth,
  type AdapterSubmission,
  type AdapterSubmitRequest,
  type HarnessAdapter,
} from "../../harness/adapter.js";

function readHold(env: NodeJS.ProcessEnv): Hold {
  const hold = env.VELA_TEST_HOLD;
  if (hold && !["model", "tool"].includes(hold)) throw new Error("Invalid VELA_TEST_HOLD");
  return hold as Hold;
}

function readLeaseMs(env: NodeJS.ProcessEnv): number {
  const leaseMs = Number(env.VELA_LEASE_MS ?? 30000);
  if (!Number.isSafeInteger(leaseMs) || leaseMs < 100 || leaseMs > 3600000) {
    throw new Error("VELA_LEASE_MS must be an integer between 100 and 3600000");
  }
  return leaseMs;
}

/** Translate a pi-durable `HttpError` into the neutral adapter error the envelope understands. */
function translate(error: unknown): never {
  if (error instanceof RuntimeHttpError) {
    if (error.status === 404) throw new AdapterNotFoundError(error.message);
    if (error.status === 409) throw new AdapterBusyError(error.message);
    throw new HttpError(error.status, error.message);
  }
  throw error;
}

export class PiDurableHarnessAdapter implements HarnessAdapter {
  readonly harnessId: string;
  readonly deferToolCallPolicyValidation = true;
  readonly input?: (submissionId: number, request: InputRequest) => Promise<{ inputId: string }>;
  private readonly runtime: AgentRuntime;
  private readonly toolAuditEnabled: boolean;
  private readonly configMode: "echo" | "verify";

  constructor(options: AdapterFactoryOptions) {
    const env = options.env ?? process.env;
    this.harnessId = options.harnessId;
    this.toolAuditEnabled = options.toolAudit !== undefined;
    const durablePending = parseDurablePending(env.VELA_DURABLE_PENDING);
    const mcpServers = parseMcpServersConfig(env);
    const retentionDays = artifactRetentionDays(env);
    const configMode = env.VELA_PI_CONFIG_REVISION ?? "echo";
    if (configMode !== "echo" && configMode !== "verify") {
      throw new Error('VELA_PI_CONFIG_REVISION must be "echo" or "verify"');
    }
    this.configMode = configMode;
    const testHookAdmission = env.VELA_TEST_TOOL_CALL_POLICY === "1" && durablePending && configMode === "verify";
    const configDir = env.VELA_CONFIG_DIR || "/run/vela/config";
    this.runtime = new AgentRuntime({
      connection: options.connection ?? databaseConfig(),
      schema: schemaName(),
      harnessId: options.harnessId,
      toolIdentity: { tenantId: env.VELA_TENANT_ID, agentId: env.VELA_AGENT_ID },
      hold: readHold(env),
      leaseDurationMs: readLeaseMs(env),
      approvalTools: parseApprovalTools(env.VELA_APPROVAL_TOOLS),
      durablePending,
      toolCallPolicyAdmission: testHookAdmission,
      mcpServers,
      // Timeout is only meaningful (and only validated) when MCP is configured.
      mcpTimeoutMs: mcpServers === undefined ? undefined : parseMcpTimeoutMs(env),
      event: (event, toolContext) => console.log(JSON.stringify({
        event,
        ...(env.VELA_TEST_HOLD === undefined ? {} : toolContext),
      })),
      artifactRetentionDays: retentionDays,
      configVerificationDir: configMode === "verify" ? configDir : undefined,
      runBudgetPricing: env.VELA_RUN_BUDGET_PRICING === "1" || env.VELA_TEST_RUN_BUDGET === "1"
        ? { configDir } : undefined,
      runBudgetTestMode: env.VELA_TEST_RUN_BUDGET === "1",
      runBudgetUnenforceable: env.VELA_TEST_RUN_BUDGET_UNENFORCEABLE === "1",
      toolAudit: options.toolAudit,
    });
    if (durablePending) {
      this.input = async (submissionId, request) => {
        try { return await this.runtime.input(submissionId, request); }
        catch (error) { translate(error); }
      };
    }
  }

  capabilities(): ProtocolCapabilities {
    const capabilities = buildCapabilities(PROTOCOL_HARNESS, {
      durablePending: this.input !== undefined,
      artifacts: true,
      modelSelection: true,
    });
    capabilities.features.configRevision = this.configMode;
    if (this.toolAuditEnabled) capabilities.features.toolAuditJournal = true;
    return capabilities;
  }

  async syncToolAudit(submissionId: number): Promise<void> {
    try { await this.runtime.syncToolAudit(submissionId); }
    catch (error) { translate(error); }
  }

  async open(): Promise<AdapterHealth> {
    try { return await this.runtime.open(); }
    catch (error) { translate(error); }
  }

  async close(): Promise<void> {
    await this.runtime.close();
  }

  health(): AdapterHealth {
    return this.runtime.health();
  }

  async ready(): Promise<void> {
    // `open` validates the model/env selection and is idempotent once ready.
    try { await this.runtime.open(); }
    catch (error) { translate(error); }
  }

  async submit(input: AdapterSubmitRequest): Promise<AdapterSubmission> {
    return this.submitWithRawConfig(input, input.config);
  }

  async submitWithRawConfig(input: AdapterSubmitRequest, config: unknown): Promise<AdapterSubmission> {
    try {
      const result = await this.runtime.submit(
        input.requestId ?? randomUUID(),
        input.prompt,
        input.aggregateId,
        config,
        { tenantId: input.tenantId, agentId: input.agentId },
        input.runBudget,
        input.toolCallPolicy,
        input.model,
      );
      // Durable admission only; the envelope answers `202` with the submission id.
      return { submissionId: result.submissionId, status: "placed" };
    } catch (error) { translate(error); }
  }

  async status(submissionId: number): Promise<AdapterSubmission | undefined> {
    try {
      const record = await this.runtime.query(submissionId);
      // Keep the durable record's wire fields (including `answerEntry`); add the neutral
      // `submissionId`. The control plane ignores fields it does not know.
      return {
        submissionId,
        ...(record as unknown as Record<string, unknown>),
      } as unknown as AdapterSubmission;
    } catch (error) {
      if (error instanceof RuntimeHttpError && error.status === 404) return undefined;
      translate(error);
    }
  }

  async progress(
    submissionId: number,
    signal: AbortSignal,
    emit: (snapshot: unknown) => void,
  ): Promise<void> {
    let feed: ProgressFeed;
    try {
      // Resolve the submission before any frame is emitted: an unknown id throws here, so the
      // envelope can still answer `404` as JSON instead of a half-open SSE stream.
      feed = await this.runtime.openProgress(submissionId);
    } catch (error) { translate(error); }

    await new Promise<void>((resolve) => {
      let finished = false;
      const finish = () => {
        if (finished) return;
        finished = true;
        resolve();
      };
      const abort = () => { void feed.stop().then(finish, finish); };
      if (signal.aborted) { abort(); return; }
      signal.addEventListener("abort", abort, { once: true });
      feed.start({ onSnapshot: emit, onEnd: finish });
    });
  }

  async toolCalls(
    submissionId: number,
    options: { limit: number; cursor?: string },
  ): Promise<ToolCallPage> {
    try {
      return await this.runtime.listToolCalls(submissionId, options.limit, options.cursor);
    } catch (error) { translate(error); }
  }

  /** v2 §4.2: stream one artifact published by this submission, or undefined when unknown. */
  async artifactContent(
    submissionId: number,
    artifactId: string,
  ): Promise<AdapterArtifactContent | undefined> {
    try {
      const record = await this.runtime.artifactContent(submissionId, artifactId);
      if (!record) return undefined;
      const opened = await new ArtifactStore().open(record.file);
      if (!opened) return undefined;
      if (opened.size !== record.size) {
        opened.stream.destroy();
        throw new HttpError(503, "Artifact content is unavailable");
      }
      return {
        mediaType: record.mediaType,
        size: record.size,
        digest: record.digest,
        stream: opened.stream,
      };
    } catch (error) { translate(error); }
  }

  async cancel(submissionId: number, options?: CancelRequest): Promise<AdapterCancelResult> {
    try {
      return { state: await this.runtime.cancel(submissionId, options) };
    } catch (error) { translate(error); }
  }

  async prepareSleep(): Promise<void> {
    try { await this.runtime.prepareSleep(); }
    catch (error) { translate(error); }
  }

  async wake(): Promise<void> {
    try { await this.runtime.open(); }
    catch (error) { translate(error); }
  }
}

/** Construct the reference adapter; used by `createAdapterFromEnv`. */
export function createPiDurableHarnessAdapter(options: AdapterFactoryOptions): PiDurableHarnessAdapter {
  return new PiDurableHarnessAdapter(options);
}
