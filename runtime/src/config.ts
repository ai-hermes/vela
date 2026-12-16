import { readFileSync } from "node:fs";
import type { PoolConfig } from "pg";

export const LOCAL_DATABASE =
  "postgresql://vela:local-vela-only@127.0.0.1:55439/vela";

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
      throw new Error("Configure TLS through VELA_PG_CA_FILE, not URL ssl parameters");
    }
    if (!process.env.VELA_PG_CA_FILE) throw new Error("VELA_PG_CA_FILE is required");
    // node-postgres implements this option; @types/pg does not yet declare it.
    Object.assign(config, {
      sslnegotiation: "direct",
      ssl: { rejectUnauthorized: true, ca: readFileSync(process.env.VELA_PG_CA_FILE, "utf8") },
    });
  }
  return config;
}

export function schemaName(): string {
  return process.env.VELA_SCHEMA ?? "vela";
}
