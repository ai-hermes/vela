import type { Context } from "@earendil-works/chord/context";
import { copyJson, type JsonValue } from "@earendil-works/chord/json";
import type { ToolDiagnostic, ToolExecutionApi, ToolExecutionResult, ToolRegistration } from "@earendil-works/pi-durable";
import { PostgresStorageLeaseLostError, type PgDriver, type PgExecutor, type PgSchema, type PostgresStorage } from "pi-durable-pg";
import { currentToolContext } from "../../tool-context.js";

type RecoveryPolicy = "idempotent" | "retryable" | "requiresManualResolution";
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

const idempotentTools = new Set(["read", "tool_search", "codemode", "publish_artifact", "echo"]);
const parkTools = new Set(["call_agent", "wait_for_event"]);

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
      SELECT call_id, name, policy, arguments, idempotency_key, recovery_attempts, started_at, settled_at, outcome
      FROM ${toolExecutionsTable(this.schema)}
      WHERE harness_id = $1 AND conversation_id = $2 AND task_id = $3`, this.key(id));
    return rows[0];
  }

  private async write(change: (tx: PgExecutor) => Promise<unknown>): Promise<void> {
    const { harnessId, ownerId, fencingToken } = this.lease;
    if (ownerId === undefined || fencingToken === undefined) throw new Error("Missing Pi tool execution writer lease");

    await this.driver.writeTransaction(async (tx) => {
      const { rows } = await tx.query(`SELECT 1 FROM ${this.schema.tables.durableLeases}
        WHERE harness_id = $1 AND owner_id = $2 AND fencing_token = $3 AND expires_at > clock_timestamp()
        FOR SHARE`, [harnessId, ownerId, fencingToken]);
      if (rows.length === 0) throw new PostgresStorageLeaseLostError(this.schema.schemaName, harnessId, fencingToken);
      await change(tx);
    });
  }

  private start(name: string, api: ToolExecutionApi, args: unknown): Promise<void> {
    const policy = idempotentTools.has(name) ? "idempotent" : "requiresManualResolution";
    return this.write((tx) => tx.query(`INSERT INTO ${toolExecutionsTable(this.schema)}
      (harness_id, conversation_id, task_id, call_id, name, policy, arguments, idempotency_key)
      VALUES ($1, $2, $3, $4, $5, $6, $7::jsonb, $8)
      ON CONFLICT (harness_id, conversation_id, task_id) DO NOTHING`, [
      ...this.key(api), api.callId, name, policy, JSON.stringify(args), currentToolContext()?.idempotencyKey ?? null,
    ]));
  }

  private async settle(id: ExecutionId, outcome: ToolOutcome): Promise<void> {
    try {
      await this.write((tx) => tx.query(`UPDATE ${toolExecutionsTable(this.schema)}
        SET outcome = $4::jsonb, settled_at = clock_timestamp()
        WHERE harness_id = $1 AND conversation_id = $2 AND task_id = $3 AND settled_at IS NULL`, [
        ...this.key(id), JSON.stringify(outcome),
      ]));
    } catch (error) {
      if (error instanceof PostgresStorageLeaseLostError) throw error;
      // Pi can commit the original outcome. The startup sweep can repair this record from it.
      console.warn(JSON.stringify({
        event: "tool_execution_settle_failed",
        harnessId: this.lease.harnessId,
        conversationId: id.conversationId,
        taskId: id.taskId,
      }));
    }
  }

  async execute(tool: ToolRegistration, args: unknown, api: ToolExecutionApi, context: Context) {
    if (parkTools.has(tool.name)) return tool.execute(args, api, context);

    context.abortSignal?.throwIfAborted();
    await this.start(tool.name, api, args);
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
      returned = await tool.execute(args, wrappedApi, context);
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
