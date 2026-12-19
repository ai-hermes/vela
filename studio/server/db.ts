import { readdir, readFile } from 'node:fs/promises';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';
import pg from 'pg';
import type { Pool as PgPool, PoolClient } from 'pg';

// pg 是 CommonJS 包，ESM 下用默认导出再解构
const { Pool } = pg;

/**
 * PostgreSQL 持久层：连接池 + 独立 schema + 版本化迁移。
 * - 所有表都在自己的 schema（默认 studio）里，不污染控制面的 vela.*
 * - 迁移文件按文件名顺序执行，记录在 <schema>.schema_migrations
 */

export interface DbOptions {
  connectionString: string;
  /** 独立 schema，默认 studio */
  schema?: string;
  migrationsDir?: string;
  max?: number;
}

export interface Db {
  pool: PgPool;
  schema: string;
  query<T = Record<string, unknown>>(text: string, params?: unknown[]): Promise<T[]>;
  one<T = Record<string, unknown>>(text: string, params?: unknown[]): Promise<T | null>;
  transaction<T>(fn: (client: PoolClient) => Promise<T>): Promise<T>;
  close(): Promise<void>;
}

const SCHEMA_PATTERN = /^[a-z_][a-z0-9_]*$/;
const MIGRATION_LOCK_KEY = 8_146_271_019_283;

export async function openDb(options: DbOptions): Promise<Db> {
  const schema = options.schema ?? 'studio';
  if (!SCHEMA_PATTERN.test(schema)) throw new Error(`invalid schema name: ${schema}`);

  const pool = new Pool({
    connectionString: options.connectionString,
    max: options.max ?? 10,
  });
  pool.on('connect', (client) => {
    void client.query(`SET search_path TO ${schema}, public`);
  });

  const db: Db = {
    pool,
    schema,
    query: async <T = Record<string, unknown>>(text: string, params: unknown[] = []) => {
      const result = await pool.query(text, params);
      return result.rows as T[];
    },
    one: async <T = Record<string, unknown>>(text: string, params: unknown[] = []) => {
      const result = await pool.query(text, params);
      return (result.rows[0] ?? null) as T | null;
    },
    transaction: async <T>(fn: (client: PoolClient) => Promise<T>): Promise<T> => {
      const client = await pool.connect();
      try {
        await client.query('BEGIN');
        const value = await fn(client);
        await client.query('COMMIT');
        return value;
      } catch (error) {
        await client.query('ROLLBACK');
        throw error;
      } finally {
        client.release();
      }
    },
    close: () => pool.end(),
  };

  await migrate(db, options.migrationsDir ?? fileURLToPath(new URL('./migrations', import.meta.url)));
  return db;
}

async function migrate(db: Db, dir: string): Promise<void> {
  const client = await db.pool.connect();
  try {
    await client.query(`CREATE SCHEMA IF NOT EXISTS ${db.schema}`);
    await client.query('BEGIN');
    // 多个实例同时启动时串行执行迁移
    await client.query('SELECT pg_advisory_xact_lock($1)', [MIGRATION_LOCK_KEY]);
    await client.query(
      `CREATE TABLE IF NOT EXISTS ${db.schema}.schema_migrations (
         version text PRIMARY KEY,
         applied_at timestamptz NOT NULL DEFAULT now()
       )`,
    );
    const applied = new Set(
      (await client.query<{ version: string }>(`SELECT version FROM ${db.schema}.schema_migrations`)).rows.map(
        (row: { version: string }) => row.version,
      ),
    );

    const files = (await readdir(dir)).filter((file) => file.endsWith('.sql')).sort();
    for (const file of files) {
      const version = file.replace(/\.sql$/, '');
      if (applied.has(version)) continue;
      const sql = await readFile(join(dir, file), 'utf8');
      await client.query(sql);
      await client.query(`INSERT INTO ${db.schema}.schema_migrations (version) VALUES ($1)`, [
        version,
      ]);
    }
    await client.query('COMMIT');
  } catch (error) {
    await client.query('ROLLBACK');
    throw error;
  } finally {
    client.release();
  }
}

export function nowIso(): string {
  return new Date().toISOString();
}
