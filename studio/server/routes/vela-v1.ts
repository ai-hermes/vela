import type { IncomingMessage, ServerResponse } from 'node:http';
import { HttpError, idParam, pick, readJson, requireString, sendJson } from '../http.ts';
import { claimAggregate, newAggregateId, ownedAggregateIds, ownsAggregate } from '../ownership.ts';
import { assertAggregateId } from '../route-context.ts';
import type { Db } from '../db.ts';
import { velaKeyJson, velaStream, type VelaCallResult, type VelaContext } from '../vela.ts';

/**
 * OIDC 模式下的 Vela `/v1/*` BFF 路由。
 *
 * 不再把 `/api/v1/*` 原样透传：浏览器拿到的只有「它能安全看到的操作」，
 * 所有调用都以服务端 tenant key 打到控制面，并在调用前校验请求归属的 aggregateId。
 * 未识别的 `/v1/*` 一律 404，不做 open proxy。
 */

export interface VelaV1Context {
  db: Db;
  vela: VelaContext;
  now: () => Date;
  /** OIDC 用户 subject（服务端会话解析得到，不信任客户端传入）。 */
  ownerSubject: string;
}

const REQUEST_FIELDS = ['prompt', 'aggregateId', 'requestId'] as const;

interface VelaRequestDetail {
  request?: {
    id: string;
    aggregateId: string;
    agentId: string;
    status: string;
    [key: string]: unknown;
  };
}

interface VelaRequestPage {
  items: Array<Record<string, unknown>>;
  nextCursor: string | null;
}

/**
 * BFF 自己的分页游标。Vela 的 `cursor` 是不透明值（只能原样回传，不能解析/构造），
 * 而归属过滤可能在中途凑满结果，导致页尾的未消费条目被永久跳过。因此 BFF 把
 * “Vela 游标 + 该页已消费的原始条目数”编码进自己的游标：续传时重新拉取同一页，
 * 跳过已返回的 offset，再继续过滤。Vela 按 keyset 稳定分页，同一游标重新拉取不会
 * 因新增行而漂移，所以这个 offset 是稳定的。
 */
interface OwnerCursor {
  v: string | null;
  s: number;
}

/** Vela 列表单页大小固定为契约上限，保证续传页与首次拉取的页边界一致。 */
const VELA_PAGE_SIZE = 100;
/** 单次请求最多扫描的 Vela 页数，防止稀疏页下无限循环；扫完用游标续传。 */
const MAX_PAGES = 20;

function encodeOwnerCursor(cursor: OwnerCursor): string {
  return Buffer.from(JSON.stringify(cursor), 'utf8').toString('base64url');
}

function decodeOwnerCursor(raw: string): OwnerCursor {
  if (raw === '') throw new HttpError(400, 'invalid cursor');
  let text: string;
  try {
    text = Buffer.from(raw, 'base64url').toString('utf8');
  } catch {
    throw new HttpError(400, 'invalid cursor');
  }
  if (Buffer.from(text, 'utf8').toString('base64url') !== raw) {
    throw new HttpError(400, 'invalid cursor');
  }
  let parsed: unknown;
  try {
    parsed = JSON.parse(text);
  } catch {
    throw new HttpError(400, 'invalid cursor');
  }
  if (typeof parsed !== 'object' || parsed === null) throw new HttpError(400, 'invalid cursor');
  const { v, s } = parsed as Record<string, unknown>;
  if ((v !== null && typeof v !== 'string') || typeof s !== 'number' || !Number.isInteger(s) || s < 0) {
    throw new HttpError(400, 'invalid cursor');
  }
  return { v, s };
}

/** 拉取请求详情，并校验其 aggregateId 归属。不归属或不存在都返回 404（不泄漏存在性）。 */
async function ownedRequest(
  ctx: VelaV1Context,
  requestId: string,
): Promise<VelaRequestDetail> {
  const detail = await velaKeyJson<VelaRequestDetail>(ctx.vela, {
    path: `/v1/requests/${encodeURIComponent(requestId)}`,
  });
  if (!detail.ok) {
    // 跨租户/不存在统一 404；控制面其它错误（限流/5xx）按 502 透出，不泄漏归属。
    throw new HttpError(detail.status === 404 ? 404 : 502, detail.status === 404 ? 'not found' : (detail.error ?? 'vela request failed'));
  }
  const aggregateId = detail.data?.request?.aggregateId;
  if (!aggregateId || !(await ownsAggregate(ctx.db, ctx.ownerSubject, aggregateId))) {
    throw new HttpError(404, 'not found');
  }
  return detail.data!;
}

/** 把控制面请求级操作的错误状态透出；未知 5xx 统一 502，保留 501/503 语义。 */
function forwardedStatus(status: number): number {
  if (status >= 400 && status < 500) return status;
  if (status === 501 || status === 503) return status;
  return 502;
}

/** 校验 aggregateId 格式，并在 OIDC 下要求其属于当前用户。 */
async function requireOwnedAggregate(
  ctx: VelaV1Context,
  aggregateId: string,
): Promise<boolean> {
  try {
    assertAggregateId(aggregateId);
  } catch {
    throw new HttpError(400, 'invalid aggregateId');
  }
  if (!(await ownsAggregate(ctx.db, ctx.ownerSubject, aggregateId))) {
    // 未归属或属于他人，统一 404；既不泄漏存在性，也绝不允许用户认领他人会话。
    throw new HttpError(404, 'not found');
  }
  return true;
}

export async function velaV1Routes(
  ctx: VelaV1Context,
  req: IncomingMessage,
  res: ServerResponse,
  url: URL,
  rest: string[],
): Promise<boolean> {
  const method = (req.method ?? 'GET').toUpperCase();
  const [resource, rawId, action] = rest;

  /* ---- agents（租户级共享目录，不含用户数据） ---- */
  if (resource === 'agents' && !rawId) {
    if (method !== 'GET') throw new HttpError(405, 'method not allowed');
    const result = await velaKeyJson<{ agents: unknown[] }>(ctx.vela, { path: '/v1/agents' });
    if (!result.ok) throw new HttpError(result.status === 404 ? 404 : 502, result.error ?? 'vela request failed');
    sendJson(res, 200, { agents: result.data?.agents ?? [] });
    return true;
  }
  if (resource === 'agents' && rawId && !action) {
    if (method !== 'GET') throw new HttpError(405, 'method not allowed');
    const agentId = idParam(rawId);
    const result = await velaKeyJson<{ agent: unknown }>(ctx.vela, {
      path: `/v1/agents/${encodeURIComponent(agentId)}`,
    });
    if (!result.ok) throw new HttpError(result.status === 404 ? 404 : 502, result.error ?? 'vela request failed');
    sendJson(res, 200, { agent: result.data?.agent ?? null });
    return true;
  }

  /* ---- 提交请求（归属在这里建立或校验） ---- */
  if (resource === 'agents' && rawId && action === 'requests') {
    if (method !== 'POST') throw new HttpError(405, 'method not allowed');
    const agentId = idParam(rawId);
    const body = pick<{ prompt: string; aggregateId?: string; requestId?: string }>(
      await readJson(req),
      REQUEST_FIELDS,
    );
    const prompt = requireString(body.prompt, 'prompt', 64 * 1024);

    let aggregateId = '';
    if (body.aggregateId !== undefined) {
      aggregateId = body.aggregateId;
      await requireOwnedAggregate(ctx, aggregateId);
    } else {
      // 新会话：BFF 生成并原子登记归属，再提交给控制面。
      for (let attempt = 0; attempt < 5; attempt += 1) {
        aggregateId = newAggregateId();
        if (await claimAggregate(ctx.db, ctx.ownerSubject, {
          aggregateId,
          agentId,
          title: prompt.trim().slice(0, 200),
          requestId: body.requestId,
        })) break;
        if (attempt === 4) throw new HttpError(409, 'could not allocate aggregateId');
      }
    }

    const result = await velaKeyJson<{ request: { id: string; aggregateId: string; status: string }; created: boolean }>(
      ctx.vela,
      {
        method: 'POST',
        path: `/v1/agents/${encodeURIComponent(agentId)}/requests`,
        body: {
          prompt,
          aggregateId,
          ...(body.requestId !== undefined ? { requestId: body.requestId } : {}),
        },
      },
    );
    if (!result.ok) {
      // 控制面的 4xx/5xx 原样透出（idempotency conflict 409、invalid 400 等）。
      throw new HttpError(result.status === 401 || result.status === 403 || result.status === 404 ? result.status : 502, result.error ?? 'vela request failed');
    }
    sendJson(res, result.status, result.data);
    return true;
  }

  /* ---- 请求列表（只返回当前用户拥有的 aggregateId） ---- */
  if (resource === 'requests' && !rawId) {
    if (method !== 'GET') throw new HttpError(405, 'method not allowed');
    const aggregateFilter = url.searchParams.get('aggregateId');
    const limit = Math.min(Math.max(Number(url.searchParams.get('limit') ?? 20) || 20, 1), 100);
    const agentId = url.searchParams.get('agentId');
    const status = url.searchParams.get('status');

    if (aggregateFilter) {
      await requireOwnedAggregate(ctx, aggregateFilter);
      const result = await velaKeyJson<{ items: unknown[]; nextCursor: string | null }>(ctx.vela, {
        path: '/v1/requests',
        query: { aggregateId: aggregateFilter, agentId: agentId ?? undefined, status: status ?? undefined, limit },
      });
      if (!result.ok) throw new HttpError(result.status === 404 ? 404 : 502, result.error ?? 'vela request failed');
      sendJson(res, 200, result.data ?? { items: [], nextCursor: null });
      return true;
    }

    // 无 aggregateId 过滤：按 Vela 游标稳定分页 + 页内偏移，按归属过滤直到凑满 limit。
    const owned = await ownedAggregateIds(ctx.db, ctx.ownerSubject);
    const collected: unknown[] = [];
    const initial = url.searchParams.get('cursor')
      ? decodeOwnerCursor(url.searchParams.get('cursor')!)
      : { v: null, s: 0 };
    let velaCursor: string | undefined = initial.v ?? undefined;
    let resumeSkip = initial.s;
    let finished = false;
    let next: OwnerCursor | null = null;

    for (let page = 0; page < MAX_PAGES && !finished && next === null; page += 1) {
      const result: VelaCallResult<VelaRequestPage> = await velaKeyJson(ctx.vela, {
        path: '/v1/requests',
        query: {
          agentId: agentId ?? undefined,
          status: status ?? undefined,
          limit: VELA_PAGE_SIZE,
          cursor: velaCursor,
        },
      });
      if (!result.ok) throw new HttpError(result.status === 404 ? 404 : 502, result.error ?? 'vela request failed');
      const items = result.data?.items ?? [];
      const velaNext = result.data?.nextCursor ?? null;

      // 续传上一次没消费完的页：跳过已返回的原始条目（含未归属条目），不重不漏。
      let rawIndex = resumeSkip;
      resumeSkip = 0;
      for (; rawIndex < items.length; rawIndex += 1) {
        const item = items[rawIndex];
        const aggregateId = item.aggregateId;
        if (typeof aggregateId === 'string' && owned.has(aggregateId)) {
          collected.push(item);
          if (collected.length >= limit) {
            const consumed = rawIndex + 1;
            if (consumed < items.length) {
              next = { v: velaCursor ?? null, s: consumed };
            } else if (velaNext !== null) {
              next = { v: velaNext, s: 0 };
            } else {
              finished = true;
            }
            break;
          }
        }
      }
      if (next !== null || finished) break;
      if (velaNext === null) {
        finished = true;
        break;
      }
      velaCursor = velaNext;
    }
    if (next === null && !finished) {
      // 扫描页数到达上限仍未凑满：用当前进度续传，绝不假装列表已结束或跳过条目。
      next = { v: velaCursor ?? null, s: 0 };
    }
    sendJson(res, 200, { items: collected, nextCursor: next ? encodeOwnerCursor(next) : null });
    return true;
  }

  /* ---- 单条请求的操作（都先校验归属） ---- */
  if (resource === 'requests' && rawId) {
    const requestId = idParam(rawId);

    if (action === 'events') {
      if (method !== 'GET') throw new HttpError(405, 'method not allowed');
      await ownedRequest(ctx, requestId);
      const lastEventId =
        typeof req.headers['last-event-id'] === 'string' ? req.headers['last-event-id'] : undefined;
      await velaStream(ctx.vela, res, `/v1/requests/${encodeURIComponent(requestId)}/events`, {
        lastEventId,
      });
      return true;
    }

    if (action === 'cancel') {
      if (method !== 'POST') throw new HttpError(405, 'method not allowed');
      await ownedRequest(ctx, requestId);
      const body = pick<{ reason?: string }>(await readJson(req), ['reason']);
      const payload: Record<string, unknown> = {};
      if (body.reason !== undefined) payload.reason = body.reason;
      const result = await velaKeyJson(ctx.vela, {
        method: 'POST',
        path: `/v1/requests/${encodeURIComponent(requestId)}/cancel`,
        body: payload,
      });
      if (!result.ok) throw new HttpError(forwardedStatus(result.status), result.error ?? 'vela request failed');
      sendJson(res, result.status, result.data);
      return true;
    }

    if (action === 'capabilities') {
      if (method !== 'GET') throw new HttpError(405, 'method not allowed');
      await ownedRequest(ctx, requestId);
      const result = await velaKeyJson(ctx.vela, {
        path: `/v1/requests/${encodeURIComponent(requestId)}/capabilities`,
      });
      if (!result.ok) throw new HttpError(forwardedStatus(result.status), result.error ?? 'vela request failed');
      sendJson(res, 200, result.data);
      return true;
    }

    if (action === 'input') {
      if (method !== 'POST') throw new HttpError(405, 'method not allowed');
      await ownedRequest(ctx, requestId);
      const body = pick<{ idempotencyKey?: string; target?: string; kind?: string; payload?: unknown }>(
        await readJson(req),
        ['idempotencyKey', 'target', 'kind', 'payload'],
      );
      const result = await velaKeyJson(ctx.vela, {
        method: 'POST',
        path: `/v1/requests/${encodeURIComponent(requestId)}/input`,
        body: {
          ...(body.idempotencyKey !== undefined ? { idempotencyKey: body.idempotencyKey } : {}),
          ...(body.target !== undefined ? { target: body.target } : {}),
          ...(body.kind !== undefined ? { kind: body.kind } : {}),
          ...(body.payload !== undefined ? { payload: body.payload } : {}),
        },
      });
      if (!result.ok) throw new HttpError(forwardedStatus(result.status), result.error ?? 'vela request failed');
      sendJson(res, result.status, result.data);
      return true;
    }

    if (action === 'tools') {
      if (method !== 'GET') throw new HttpError(405, 'method not allowed');
      await ownedRequest(ctx, requestId);
      const limit = Math.min(Math.max(Number(url.searchParams.get('limit') ?? 50) || 50, 1), 200);
      const cursor = url.searchParams.get('cursor') ?? undefined;
      const result = await velaKeyJson<{ tools: unknown[]; nextCursor: string | null }>(ctx.vela, {
        path: `/v1/requests/${encodeURIComponent(requestId)}/tools`,
        query: { limit, cursor },
      });
      if (!result.ok) throw new HttpError(forwardedStatus(result.status), result.error ?? 'vela request failed');
      sendJson(res, 200, result.data ?? { tools: [], nextCursor: null });
      return true;
    }

    if (!action) {
      if (method !== 'GET') throw new HttpError(405, 'method not allowed');
      const detail = await ownedRequest(ctx, requestId);
      sendJson(res, 200, detail);
      return true;
    }
  }

  return false;
}