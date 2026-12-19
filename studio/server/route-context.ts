import type { IncomingMessage, ServerResponse } from 'node:http';
import type { Db } from './db.ts';
import type { Tenant, VelaContext } from './vela.ts';

export interface RouteContext {
  db: Db;
  vela: VelaContext;
  /** 通过浏览器 cookie 解析出的 tenant（未登录为 null） */
  tenant: Tenant | null;
  cookie?: string;
  csrfToken?: string;
  now: () => Date;
}

export type RouteHandler = (
  ctx: RouteContext,
  req: IncomingMessage,
  res: ServerResponse,
  url: URL,
  rest: string[],
) => Promise<void>;

export function iso(value: Date | string | null | undefined): string | null {
  if (value === null || value === undefined) return null;
  return value instanceof Date ? value.toISOString() : new Date(value).toISOString();
}

export function num(value: string | number | null | undefined): number {
  if (value === null || value === undefined) return 0;
  return typeof value === 'number' ? value : Number(value);
}

export function formatInstalls(count: number): string {
  if (count >= 1_000_000) return `${(count / 1_000_000).toFixed(1)}M`;
  if (count >= 1_000) return `${(count / 1_000).toFixed(1)}k`;
  return String(count);
}

const AGGREGATE_ID_PATTERN = /^[a-z0-9]([-a-z0-9]{0,61}[a-z0-9])?$/;

export function assertAggregateId(value: string): string {
  if (!AGGREGATE_ID_PATTERN.test(value)) {
    throw new Error('invalid aggregateId');
  }
  return value;
}
