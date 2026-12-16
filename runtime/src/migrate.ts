import { applyPgMigrations, createNodePgDriver, createPgSchema } from "pi-durable-pg";
import { databaseConfig, schemaName } from "./config.js";

const driver = await createNodePgDriver(databaseConfig());
try {
  await applyPgMigrations(driver, createPgSchema({ schema: schemaName() }));
  console.log(JSON.stringify({ event: "migrated", schema: schemaName() }));
} finally {
  await driver.close();
}
