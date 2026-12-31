import { applyPgMigrations, createNodePgDriver, createPgSchema, type PgDriver } from "pi-durable-pg";
import { toolExecutionsTable } from "./adapters/pi-durable/tool-executions.js";
import { databaseConfig, schemaName } from "./config.js";

export async function applyRuntimeMigrations(driver: PgDriver, schemaName: string): Promise<void> {
  const schema = createPgSchema({ schema: schemaName });
  await applyPgMigrations(driver, schema);

  // 002: Pi-durable tool execution records. 001 is managed by pi-durable-pg.
  const version = 2;
  await driver.writeTransaction(async (tx) => {
    await tx.query("SELECT pg_advisory_xact_lock($1::int, $2::int)", schema.migrationLockKey);
    const existing = await tx.query(`SELECT 1 FROM ${schema.tables.durableSchema} WHERE version = $1`, [version]);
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
    await tx.query(`INSERT INTO ${schema.tables.durableSchema} (version) VALUES ($1)`, [version]);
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
