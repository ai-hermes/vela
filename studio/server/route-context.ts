import type { IncomingMessage, ServerResponse } from 'node:http';
import type { Db } from './db.ts';
import type { Tenant, VelaContext } from './vela.ts';
import { HttpError } from './http.ts';

export interface RouteContext {
  db: Db;
  vela: VelaContext;
  /** 通过浏览器 cookie 解析出的 tenant（未登录为 null） */
  tenant: Tenant | null;
  cookie?: string;
  csrfToken?: string;
  /** OIDC 模式下的用户 subject；非 OIDC 为 undefined（不带用户归属，保持单租户语义） */
  ownerSubject?: string;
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

/**
 * 资源归属校验：非 OIDC（ctx.ownerSubject 为空）不做隔离，返回 true；
 * OIDC 模式下，资源的 owner_subject 必须等于当前用户，否则视为不存在。
 */
export function isOwnedBy(ctx: RouteContext, owner: string | null | undefined): boolean {
  if (!ctx.ownerSubject) return true;
  return owner === ctx.ownerSubject;
}

/** OIDC 下资源不归属当前用户时统一抛 404（不泄漏存在性）。 */
export function assertOwned(ctx: RouteContext, owner: string | null | undefined): void {
  if (!isOwnedBy(ctx, owner)) throw new HttpError(404, 'not found');
}
