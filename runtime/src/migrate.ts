import { applyPgMigrations, createNodePgDriver, createPgSchema, type PgDriver, type PgSchema } from "pi-durable-pg";
import { toolExecutionsTable } from "./adapters/pi-durable/tool-executions.js";
import { databaseConfig, schemaName } from "./config.js";
import { toolAuditTable } from "./tool-audit-journal.js";

// Vela 002 shares durable_schema with the vendored pi-durable-pg migrations. Check for version collisions when upgrading that package.
const TOOL_EXECUTIONS_MIGRATION = 2;
const TOOL_CALL_IDENTITY_MIGRATION = 3;
const TOOL_ABANDONED_MIGRATION = 4;

export async function assertRuntimeMigrations(driver: PgDriver, schema: PgSchema): Promise<void> {
  const required = [TOOL_EXECUTIONS_MIGRATION, TOOL_CALL_IDENTITY_MIGRATION, TOOL_ABANDONED_MIGRATION];
  const { rows } = await driver.reader.query<{ version: number }>(
    `SELECT version FROM ${schema.tables.durableSchema} WHERE version = ANY($1::integer[])`, [required]);
  const missing = required.find((version) => !rows.some((row) => row.version === version));
  if (missing !== undefined) {
    const version = String(missing).padStart(3, "0");
    throw new Error(`Runtime schema ${schema.schemaName} is missing migration ${version}. Run npm run migrate with the new runtime version.`);
  }
}

export async function applyRuntimeMigrations(driver: PgDriver, schemaName: string): Promise<void> {
  const schema = createPgSchema({ schema: schemaName });
  await applyPgMigrations(driver, schema);

  // 002: Pi-durable tool execution records. 001 is managed by pi-durable-pg.
  await driver.writeTransaction(async (tx) => {
    await tx.query("SELECT pg_advisory_xact_lock($1::int, $2::int)", schema.migrationLockKey);
    const existing = await tx.query(`SELECT 1 FROM ${schema.tables.durableSchema} WHERE version = $1`, [TOOL_EXECUTIONS_MIGRATION]);
    if (existing.rows.length !== 0) return;

    await tx.query(`CREATE TABLE ${toolExecutionsTable(schema)} (
      harness_id TEXT NOT NULL,
      conversation_id BIGINT NOT NULL,
      task_id BIGINT NOT NULL,
      call_id TEXT NOT NULL,
      name TEXT NOT NULL,
      policy TEXT NOT NULL CHECK (policy IN ('idempotent', 'retryable', 'requiresManualResolution')),
      arguments JSONB NOT NULL,
      idempotency_key TEXT,
      recovery_attempts INTEGER NOT NULL DEFAULT 0 CHECK (recovery_attempts IN (0, 1)),
      started_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
      settled_at TIMESTAMPTZ,
      outcome JSONB,
      PRIMARY KEY (harness_id, conversation_id, task_id),
      CHECK ((settled_at IS NULL) = (outcome IS NULL))
    )`);
    await tx.query(`INSERT INTO ${schema.tables.durableSchema} (version) VALUES ($1)`, [TOOL_EXECUTIONS_MIGRATION]);
  });

  // 003: Submission-scoped identity for newly started tool invocations.
  await driver.writeTransaction(async (tx) => {
    await tx.query("SELECT pg_advisory_xact_lock($1::int, $2::int)", schema.migrationLockKey);
    const existing = await tx.query(`SELECT 1 FROM ${schema.tables.durableSchema} WHERE version = $1`, [TOOL_CALL_IDENTITY_MIGRATION]);
    if (existing.rows.length !== 0) return;
    await tx.query(`ALTER TABLE ${toolExecutionsTable(schema)} ADD COLUMN submission_id BIGINT,
      ADD COLUMN call_identity TEXT,
      ADD UNIQUE (harness_id, submission_id, call_identity)`);
    await tx.query(`INSERT INTO ${schema.tables.durableSchema} (version) VALUES ($1)`, [TOOL_CALL_IDENTITY_MIGRATION]);
  });

  // 004: Keep pruned execution records for inspection without treating them as live.
  await driver.writeTransaction(async (tx) => {
    await tx.query("SELECT pg_advisory_xact_lock($1::int, $2::int)", schema.migrationLockKey);
    const existing = await tx.query(`SELECT 1 FROM ${schema.tables.durableSchema} WHERE version = $1`, [TOOL_ABANDONED_MIGRATION]);
    if (existing.rows.length !== 0) return;
    await tx.query(`ALTER TABLE ${toolExecutionsTable(schema)} ADD COLUMN abandoned_at TIMESTAMPTZ`);
    await tx.query(`INSERT INTO ${schema.tables.durableSchema} (version) VALUES ($1)`, [TOOL_ABANDONED_MIGRATION]);
  });
  // The independent journal schema has no dependency on the shared pi-durable version ledger.
  await driver.writeTransaction(async (tx) => {
    await tx.query("SELECT pg_advisory_xact_lock($1::int, $2::int)", schema.migrationLockKey);
    await tx.query(`CREATE TABLE IF NOT EXISTS ${toolAuditTable(schema)} (
      harness_id TEXT NOT NULL,
      submission_id BIGINT NOT NULL,
      state JSONB NOT NULL,
      PRIMARY KEY (harness_id, submission_id)
    )`);
  });
}

if (import.meta.main) {
  const driver = await createNodePgDriver(databaseConfig());
  try {
    const schema = schemaName();
    await applyRuntimeMigrations(driver, schema);
    console.log(JSON.stringify({ event: "migrated", schema }));
  } finally {
    await driver.close();
  }
}
