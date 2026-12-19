import { readFileSync } from "node:fs";
import { homedir } from "node:os";
import { join } from "node:path";
import type { PoolConfig } from "pg";

export const LOCAL_DATABASE =
  "postgresql://vela:local-vela-only@127.0.0.1:55439/vela";

/**
 * Root directory that holds one workspace directory per conversation. `VELA_WORKSPACE_ROOT`
 * overrides it (the Substrate Actor template points it at a mounted, durable volume); the
 * default is `$HOME/workspace`.
 */
export function workspaceRoot(): string {
  return process.env.VELA_WORKSPACE_ROOT?.trim() || join(homedir(), "workspace");
}

export function databaseConfig(): PoolConfig {
  // Deliberately never use ambient DATABASE_URL (possibly a business database).
  const connectionString = process.env.VELA_DATABASE_URL ?? LOCAL_DATABASE;
  const config: PoolConfig = {
    connectionString,
    max: 4,
    connectionTimeoutMillis: 5000,
    idleTimeoutMillis: 10000,
    statement_timeout: 10000,
    application_name: "vela-runtime",
  };
  if (process.env.VELA_PG_DIRECT_TLS === "1") {
    const url = new URL(connectionString);
    if ([...url.searchParams.keys()].some((key) => key.startsWith("ssl"))) {
      throw new Error(
        "Configure TLS through VELA_PG_CA_FILE or VELA_PG_CA_PEM, not URL ssl parameters",
      );
    }
    const caFile = process.env.VELA_PG_CA_FILE;
    const caPem = process.env.VELA_PG_CA_PEM;
    if (caFile && caPem) {
      throw new Error(
        "Set only one of VELA_PG_CA_FILE or VELA_PG_CA_PEM, not both",
      );
    }
    if (!caFile && !caPem) {
      throw new Error(
        "VELA_PG_CA_FILE or VELA_PG_CA_PEM is required when VELA_PG_DIRECT_TLS=1",
      );
    }
    // Accept a single-line env value where newlines are escaped as \n.
    const ca = caFile
      ? readFileSync(caFile, "utf8")
      : caPem!.replace(/\\n/g, "\n");
    // node-postgres implements this option; @types/pg does not yet declare it.
    Object.assign(config, {
      sslnegotiation: "direct",
      ssl: { rejectUnauthorized: true, ca },
    });
  }
  return config;
}

export function schemaName(): string {
  return process.env.VELA_SCHEMA ?? "vela";
}
