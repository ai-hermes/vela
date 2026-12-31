import type { Context } from "@earendil-works/chord/context";
import { copyJson, type JsonValue } from "@earendil-works/chord/json";
import { NestedCallDoc, type ConversationId, type EntryId, type Harness, type TaskId, type ToolDiagnostic, type ToolExecutionApi, type ToolExecutionResult, type ToolRegistration } from "@earendil-works/pi-durable";
import { PostgresStorageLeaseLostError, type PgDriver, type PgExecutor, type PgSchema, type PostgresStorage } from "pi-durable-pg";
import { currentToolContext, deriveToolContext, withStoredToolContext, withToolContext, type ToolInvocation } from "../../tool-context.js";
import { errorResult, toolRecoveryDecision } from "../../pending.js";

function isJsonObject(value: JsonValue | undefined): value is Record<string, JsonValue> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

type RecoveryPolicy = "idempotent" | "retryable" | "requiresManualResolution";
type Invocation = ToolInvocation & { submissionId?: number; firstEntryId?: number; durablePending?: boolean };
type RecoveryRegistration = ToolRegistration & {
  recoveryPolicy?: RecoveryPolicy;
  verifiedIdempotencyKeyDelivery?: true;
};
type ExecutionId = Pick<ToolExecutionApi, "conversationId" | "taskId">;
type ReportedResult = {
  retainedOutput: ReturnType<ToolExecutionApi["retainedOutput"]>;
  details?: JsonValue;
  diagnostics: ToolDiagnostic[];
};
type ToolOutcome = ReportedResult & (
  | { kind: "returned"; result: ToolExecutionResult }
  | { kind: "threw"; message: string }
);

interface ToolExecutionRecord {
  call_id: string;
  call_identity: string | null;
  submission_id: string | null;
  name: string;
  policy: RecoveryPolicy;
  arguments: JsonValue;
  idempotency_key: string | null;
  recovery_attempts: number;
  started_at: Date;
  settled_at: Date | null;
  outcome: ToolOutcome | null;
}

export function toolExecutionsTable(schema: PgSchema): string {
  return `${schema.quotedSchema}.tool_executions`;
}

const idempotentTools = new Set(["read", "tool_search", "codemode", "publish_artifact"]);
const parkTools = new Set(["call_agent", "wait_for_event"]);
const policies: readonly RecoveryPolicy[] = ["idempotent", "retryable", "requiresManualResolution"];

export function recoveryPolicy(tool: RecoveryRegistration): RecoveryPolicy | "exempt" {
  const declared = tool.recoveryPolicy;
  if (declared !== undefined && (!policies.includes(declared)
    || (declared === "retryable" && tool.verifiedIdempotencyKeyDelivery !== true)
    || parkTools.has(tool.name))) {
    throw new Error(`Invalid recoveryPolicy for tool ${tool.name}`);
  }
  if (parkTools.has(tool.name)) return "exempt";
  return declared ?? (idempotentTools.has(tool.name) ? "idempotent" : "requiresManualResolution");
}

function toolErrorMessage(error: unknown): string {
  if (error instanceof Error) return error.message;
  try { return String(error); }
  catch { return Object.prototype.toString.call(error); }
}

export class PiToolExecutions {
  constructor(
    private readonly driver: PgDriver,
    private readonly schema: PgSchema,
    private readonly lease: Pick<PostgresStorage, "harnessId" | "ownerId" | "fencingToken">,
  ) {}

  private key({ conversationId, taskId }: ExecutionId) {
    return [this.lease.harnessId, conversationId, taskId];
  }

  async read(id: ExecutionId): Promise<ToolExecutionRecord | undefined> {
    const { rows } = await this.driver.reader.query<ToolExecutionRecord>(`
      SELECT call_id, call_identity, submission_id, name, policy, arguments, idempotency_key,
        recovery_attempts, started_at, settled_at, outcome
      FROM ${toolExecutionsTable(this.schema)}
      WHERE harness_id = $1 AND conversation_id = $2 AND task_id = $3 AND abandoned_at IS NULL`, this.key(id));
    return rows[0];
  }

  private async write<T>(change: (tx: PgExecutor) => Promise<T>): Promise<T> {
    const { harnessId, ownerId, fencingToken } = this.lease;
    if (ownerId === undefined || fencingToken === undefined) throw new Error("Missing Pi tool execution writer lease");

    return this.driver.writeTransaction(async (tx) => {
      const { rows } = await tx.query(`SELECT 1 FROM ${this.schema.tables.durableLeases}
        WHERE harness_id = $1 AND owner_id = $2 AND fencing_token = $3 AND expires_at > clock_timestamp()
        FOR SHARE`, [harnessId, ownerId, fencingToken]);
      if (rows.length === 0) throw new PostgresStorageLeaseLostError(this.schema.schemaName, harnessId, fencingToken);
      return change(tx);
    });
  }

  private start(name: string, policy: RecoveryPolicy, api: ToolExecutionApi, args: unknown, invocation?: Invocation) {
    const table = toolExecutionsTable(this.schema);
    const submissionId = invocation?.submissionId ?? null;
    return this.write(async (tx) => {
      let callIdentity = api.callId;
      if (submissionId !== null) {
        // Serialize the whole submission because generated candidates can collide with other raw IDs.
        await tx.query("SELECT pg_advisory_xact_lock(hashtextextended($1, 0))", [
          JSON.stringify([table, this.lease.harnessId, submissionId]),
        ]);
        // Legacy rows lack a submission ID. Pi mints entry and task IDs from the same increasing
        // storage sequence. Its tool tasks are created after the run's first entry, and only one
        // run is live in a conversation. Reserve their raw IDs without changing their stored keys.
        const { rows } = await tx.query<{ call_identity: string }>(`SELECT COALESCE(call_identity, call_id) AS call_identity FROM ${table}
          WHERE harness_id = $1 AND submission_id = $2
          UNION ALL
          SELECT call_id FROM ${table} WHERE harness_id = $1 AND submission_id IS NULL
            AND call_identity IS NULL AND conversation_id = $3 AND task_id > $4`,
        [this.lease.harnessId, submissionId, api.conversationId, invocation?.firstEntryId ?? null]);
        const used = new Set(rows.map((row) => row.call_identity));
        for (let suffix = 2; used.has(callIdentity); suffix += 1) callIdentity = `${api.callId}#${suffix}`;
      }
      const key = invocation
        ? deriveToolContext({ ...invocation, callId: callIdentity })?.idempotencyKey
        : currentToolContext()?.idempotencyKey;
      await tx.query(`INSERT INTO ${table}
        (harness_id, conversation_id, task_id, call_id, name, policy, arguments, idempotency_key, submission_id, call_identity)
        VALUES ($1, $2, $3, $4, $5, $6, $7::jsonb, $8, $9, $10)`, [
        ...this.key(api), api.callId, name, policy, JSON.stringify(args), key ?? null, submissionId, callIdentity,
      ]);
      return key;
    });
  }

  private approveRecovery(id: ExecutionId): Promise<boolean> {
    return this.write(async (tx) => {
      const { rows } = await tx.query(`UPDATE ${toolExecutionsTable(this.schema)} SET recovery_attempts = 1
        WHERE harness_id = $1 AND conversation_id = $2 AND task_id = $3
          AND recovery_attempts = 0 AND settled_at IS NULL RETURNING 1`, this.key(id));
      return rows.length === 1;
    });
  }

  private async saveOutcome(id: ExecutionId, outcome: ToolOutcome): Promise<void> {
    await this.write((tx) => tx.query(`UPDATE ${toolExecutionsTable(this.schema)}
      SET outcome = $4::jsonb, settled_at = clock_timestamp()
      WHERE harness_id = $1 AND conversation_id = $2 AND task_id = $3
        AND settled_at IS NULL AND abandoned_at IS NULL`, [...this.key(id), JSON.stringify(outcome)]));
  }

  private async settle(id: ExecutionId, outcome: ToolOutcome): Promise<void> {
    try {
      await this.saveOutcome(id, outcome);
    } catch (error) {
      if (error instanceof PostgresStorageLeaseLostError) throw error;
      // Let Pi commit the original outcome even if the Vela write fails.
      console.warn(JSON.stringify({
        event: "tool_execution_settle_failed",
        harnessId: this.lease.harnessId,
        conversationId: id.conversationId,
        taskId: id.taskId,
      }));
    }
  }

  async repair(harness: Harness, storage: Pick<PostgresStorage, "task" | "entry">, context: Context): Promise<void> {
    const { harnessId } = this.lease;
    const table = toolExecutionsTable(this.schema);
    const { rows } = await this.write(async (tx) => {
      await tx.query(`UPDATE ${table} e SET abandoned_at = clock_timestamp()
        WHERE e.harness_id = $1 AND e.abandoned_at IS NULL
          AND NOT EXISTS (SELECT 1 FROM ${this.schema.tables.tasks} t
            WHERE t.harness_id = e.harness_id AND t.conversation_id = e.conversation_id
              AND t.id = e.task_id AND t.kind = 'pi.tool')`, [harnessId]);
      return tx.query<{ conversation_id: string; task_id: string }>(`SELECT conversation_id, task_id FROM ${table}
        WHERE harness_id = $1 AND settled_at IS NULL AND abandoned_at IS NULL`, [harnessId]);
    });
    for (const row of rows) {
      const conversationId = Number(row.conversation_id) as ConversationId;
      const taskId = Number(row.task_id) as TaskId;
      const task = await storage.task(taskId, context);
      const receipt = task?.state.outcome?.result;
      if (!task || !isJsonObject(receipt)) continue;
      let result: ToolExecutionResult;
      if (receipt.kind === "nested") {
        const input = task.input;
        if (!task.owner || !isJsonObject(input) || typeof input.key !== "string") continue;
        const state = await harness.snapshot(NestedCallDoc, task.owner, input.key, context);
        if (!state?.result || state.taskId !== taskId) continue;
        const { structuredOutput, isError, details, diagnostics, usage } = state.result;
        result = { structuredOutput, isError, details, diagnostics: [...diagnostics], usage };
      } else {
        if (typeof receipt.entryId !== "number") continue;
        const stored = await storage.entry(conversationId, receipt.entryId as EntryId, context);
        const message = stored?.entry.model?.[0];
        if (stored?.entry.kind !== "pi.tool-result" || stored.entry.byTaskId !== taskId || message?.role !== "toolResult") continue;
        const data = stored.entry.data;
        const diagnostics = isJsonObject(data) && Array.isArray(data.diagnostics) ? data.diagnostics as ToolDiagnostic[] : [];
        result = {
          output: message.content, isError: message.isError, usage: message.usage, diagnostics,
          details: message.details === undefined ? undefined : copyJson(message.details, { omitUndefinedProperties: true }),
        };
      }
      await this.saveOutcome({ conversationId, taskId }, {
        kind: "returned", result, diagnostics: [], retainedOutput: { text: "", truncated: false },
      });
    }
  }

  async execute(tool: ToolRegistration, args: unknown, api: ToolExecutionApi, context: Context, invocation?: Invocation) {
    const policy = recoveryPolicy(tool);
    if (policy === "exempt") return withToolContext(invocation ?? {}, () => tool.execute(args, api, context));

    context.abortSignal?.throwIfAborted();
    const record = await this.read(api);
    if (!record) {
      const key = await this.start(tool.name, policy, api, args, invocation);
      return this.runBody(tool, args, key, api, context);
    }
    if (record.outcome) {
      const { outcome } = record;
      for (const diagnostic of outcome.diagnostics) api.diagnostic(diagnostic);
      if (outcome.details !== undefined) await api.details(outcome.details, context);
      if (outcome.retainedOutput.text) api.output(outcome.retainedOutput.text);
      if (outcome.kind === "threw") throw new Error(outcome.message);
      return outcome.result;
    }

    const interrupted = () => errorResult("interrupted", `Tool ${record.name} may not have started or may have partially run`);
    const finish = async (result: ToolExecutionResult) => {
      await this.settle(api, { kind: "returned", result, retainedOutput: api.retainedOutput(), diagnostics: [] });
      return result;
    };
    if (record.recovery_attempts !== 0) return finish(interrupted());
    const effective = policies[Math.max(policies.indexOf(record.policy), policies.indexOf(policy))];
    if (effective === "requiresManualResolution" || (effective === "retryable" && !record.idempotency_key)) {
      if (!invocation?.durablePending || !record.submission_id || !record.call_identity) return finish(interrupted());
      const decision = await toolRecoveryDecision({
        callId: record.call_id, callIdentity: record.call_identity, name: record.name,
        arguments: record.arguments, submissionId: Number(record.submission_id),
      }, api, context);
      if (decision !== "approve") return decision.kind === undefined ? finish(decision) : decision;
      if (!await this.approveRecovery(api)) return interrupted();
    }
    return this.runBody(tool, record.arguments, record.idempotency_key, api, context);
  }

  private async runBody(tool: ToolRegistration, args: unknown, key: string | null | undefined,
    api: ToolExecutionApi, context: Context) {
    context.abortSignal?.throwIfAborted();

    const diagnostics: ToolDiagnostic[] = [];
    let details: JsonValue | undefined;
    const wrappedApi: ToolExecutionApi = {
      ...api,
      get models() { return api.models; },
      diagnostic(diagnostic) {
        api.diagnostic(diagnostic);
        diagnostics.push({ ...diagnostic });
      },
      details(value, ctx) {
        details = copyJson(value, { omitUndefinedProperties: true });
        return api.details(value, ctx);
      },
    };
    const reported = () => ({ retainedOutput: api.retainedOutput(), details, diagnostics });

    let returned: Awaited<ReturnType<ToolRegistration["execute"]>>;
    try {
      returned = await withStoredToolContext(
        key ? { callId: api.callId, idempotencyKey: key } : undefined,
        () => tool.execute(args, wrappedApi, context),
      );
    } catch (error) {
      if (!context.abortSignal?.aborted) {
        await this.settle(api, { kind: "threw", message: toolErrorMessage(error), ...reported() });
      }
      throw error;
    }
    if (returned.kind === undefined && !context.abortSignal?.aborted) {
      await this.settle(api, { kind: "returned", result: returned, ...reported() });
    }
    return returned;
  }
}
