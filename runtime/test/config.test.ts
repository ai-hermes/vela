import assert from "node:assert/strict";
import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterEach, test } from "node:test";
import { databaseConfig, schemaName } from "../src/config.js";

const CONFIG_ENV = [
  "VELA_DATABASE_URL",
  "VELA_PG_DIRECT_TLS",
  "VELA_PG_CA_FILE",
  "VELA_PG_CA_PEM",
  "VELA_SCHEMA",
] as const;

const original: Record<string, string | undefined> = Object.fromEntries(
  CONFIG_ENV.map((name) => [name, process.env[name]]),
);

afterEach(() => {
  for (const name of CONFIG_ENV) set(name, original[name]);
});

function set(name: string, value: string | undefined) {
  if (value === undefined) delete process.env[name];
  else process.env[name] = value;
}

function clearConfigEnv() {
  for (const name of CONFIG_ENV) delete process.env[name];
}

const PEM = "-----BEGIN CERTIFICATE-----\nMIIBtest\n-----END CERTIFICATE-----\n";

test("without direct TLS the config has no ssl field", () => {
  clearConfigEnv();
  const config = databaseConfig();
  assert.equal("ssl" in config, false);
  assert.equal("sslnegotiation" in config, false);
});

test("direct TLS reads the CA from VELA_PG_CA_FILE", () => {
  clearConfigEnv();
  const dir = mkdtempSync(join(tmpdir(), "vela-config-test-"));
  try {
    const file = join(dir, "pg-ca.crt");
    writeFileSync(file, PEM, "utf8");
    set("VELA_PG_DIRECT_TLS", "1");
    set("VELA_PG_CA_FILE", file);
    const config = databaseConfig() as Record<string, unknown>;
    assert.equal(config.sslnegotiation, "direct");
    assert.deepEqual(config.ssl, { rejectUnauthorized: true, ca: PEM });
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
});

test("direct TLS reads multi-line and escaped newline PEM from VELA_PG_CA_PEM", () => {
  clearConfigEnv();
  set("VELA_PG_DIRECT_TLS", "1");
  set("VELA_PG_CA_PEM", PEM);
  let config = databaseConfig() as Record<string, unknown>;
  assert.equal(config.sslnegotiation, "direct");
  assert.deepEqual(config.ssl, { rejectUnauthorized: true, ca: PEM });

  set("VELA_PG_CA_PEM", PEM.replace(/\n/g, "\\n"));
  config = databaseConfig() as Record<string, unknown>;
  assert.deepEqual(config.ssl, { rejectUnauthorized: true, ca: PEM });
});

test("direct TLS rejects both CA sources", () => {
  clearConfigEnv();
  set("VELA_PG_DIRECT_TLS", "1");
  set("VELA_PG_CA_FILE", "/tmp/pg-ca.crt");
  set("VELA_PG_CA_PEM", PEM);
  assert.throws(databaseConfig, /only one/);
});

test("direct TLS rejects a missing CA source", () => {
  clearConfigEnv();
  set("VELA_PG_DIRECT_TLS", "1");
  assert.throws(databaseConfig, /VELA_PG_CA_FILE or VELA_PG_CA_PEM/);
});

test("direct TLS rejects ssl parameters in the database URL", () => {
  clearConfigEnv();
  set("VELA_PG_DIRECT_TLS", "1");
  set("VELA_PG_CA_PEM", PEM);
  set(
    "VELA_DATABASE_URL",
    "postgresql://vela:local-vela-only@127.0.0.1:55439/vela?sslmode=require",
  );
  assert.throws(databaseConfig, /VELA_PG_CA_FILE or VELA_PG_CA_PEM/);
});

test("schemaName defaults to vela and honors VELA_SCHEMA", () => {
  clearConfigEnv();
  assert.equal(schemaName(), "vela");
  set("VELA_SCHEMA", "custom_schema");
  assert.equal(schemaName(), "custom_schema");
});
