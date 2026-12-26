import type { IncomingMessage, ServerResponse } from 'node:http';
import { HttpError, idParam, pick, readJson, requireString, sendJson } from '../http.ts';
import { claimAggregate, newAggregateId, ownedAggregateIds, ownsAggregate } from '../ownership.ts';
import { assertAggregateId } from '../route-context.ts';
import type { Db } from '../db.ts';
import { velaJson, velaKeyJson, velaStream, type VelaCallResult, type VelaContext } from '../vela.ts';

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
  request: {
    id: string;
    aggregateId: string;
    agentId: string;
    status: string;
    producedArtifacts?: Array<{ artifact: { id: string; state: string }; ref: { uri: string } }>;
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
 * 「Vela 页锚点 + 最后一个已返回条目的 keyset 位置」编码进自己的游标：
 *
 * - `v` 是续传时重新拉取的 Vela 页锚点（null = 从最新一条开始）；
 * - `id` + `t`（createdAt）一起构成最后一个已返回给该用户的请求的 keyset 位置（marker）。
 *
 * 续传时从 `v` 重新拉取，按 keyset 跳过「marker 及之前」的所有条目，再继续归属过滤。
 * 这样不再用数值偏移定位：无论 marker 之前有新条目插入（首次页 `v=null` 重扫时新条目
 * 会排在 marker 前面），还是有条目的 status 变化从过滤结果里消失，marker 之前的内容
 * 都不靠「个数」来跳过，因此既不重复也不会漏。
 *
 * 注意：请求 id 是随机 UUID（v4），只在 createdAt 相同时作为 `created_at DESC, id DESC`
 * 的 tie-break 参与比较；所以 marker 必须同时记录 createdAt，不能只记 id。
 */
interface OwnerCursor {
  v: string | null;
  id: string | null;
  t: string | null;
}

interface RequestKeyset {
  id: string;
  t: string;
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
  if (typeof parsed !== 'object' || parsed === null || Array.isArray(parsed)) {
    throw new HttpError(400, 'invalid cursor');
  }
  // 只接受 {v, id, t} 三种字段；其它（含旧版 offset 字段）视为无法识别的游标。
  if (Object.keys(parsed).some((key) => key !== 'v' && key !== 'id' && key !== 't')) {
    throw new HttpError(400, 'invalid cursor');
  }
  const { v, id, t } = parsed as Record<string, unknown>;
  if ((v !== null && typeof v !== 'string') || (id !== null && typeof id !== 'string') || (t !== null && typeof t !== 'string')) {
    throw new HttpError(400, 'invalid cursor');
  }
  if (v === '' || id === '' || t === '') throw new HttpError(400, 'invalid cursor');
  // marker 必须成对：要么同时给出 id + t，要么同时为空（页锚点续传、无 marker）。
  if ((id === null) !== (t === null)) throw new HttpError(400, 'invalid cursor');
  return { v, id, t };
}

/** 从条目读取 keyset 位置；缺少 id 或 createdAt 时返回 null。 */
function requestKeyset(item: Record<string, unknown>): RequestKeyset | null {
  const id = item.id;
  const t = item.createdAt;
  if (typeof id !== 'string' || id === '' || typeof t !== 'string' || t === '') return null;
  return { id, t };
}

/** 把 RFC3339 UTC（`Z`）时间归一化为固定宽度字符串，支持精确到纳秒的字典序比较。 */
function sortableTimestamp(t: string): string | null {
  const match = /^(\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2})(?:\.(\d{1,9}))?Z$/.exec(t);
  if (!match) return null;
  const fraction = (match[2] ?? '').padEnd(9, '0');
  return `${match[1]}.${fraction}Z`;
}

/**
 * Vela 列表固定按 `created_at DESC, id DESC` 排序。返回 true 当且仅当 `item` 严格排在
 * `marker` 之后（更旧），也就是续传时不再需要跳过的位置。
 */
function strictlyOlder(item: RequestKeyset, marker: RequestKeyset): boolean {
  const itemTs = sortableTimestamp(item.t);
  const markerTs = sortableTimestamp(marker.t);
  if (itemTs !== null && markerTs !== null) {
    if (itemTs !== markerTs) return itemTs < markerTs;
  } else {
    // 非 UTC 时间（正常不会出现）退化为毫秒比较，避免字符串比较的精度陷阱。
    const itemMs = Date.parse(item.t);
    const markerMs = Date.parse(marker.t);
    if (!Number.isNaN(itemMs) && !Number.isNaN(markerMs) && itemMs !== markerMs) {
      return itemMs < markerMs;
    }
  }
  // createdAt 相同：`id DESC`，id 更小 = 排得更靠后（更旧）。
  return item.id < marker.id;
}

/** 拉取请求详情，并校验其 aggregateId 归属。不归属或不存在都返回 404（不泄漏存在性）。 */
export async function ownedRequest(
  ctx: { db: Db; vela: VelaContext; ownerSubject?: string; cookie?: string },
  requestId: string,
): Promise<VelaRequestDetail> {
  const detail = await velaJson<VelaRequestDetail>(ctx.vela, {
    path: `/v1/requests/${encodeURIComponent(requestId)}`,
    ...(ctx.ownerSubject ? { authMode: 'key' as const } : { cookie: ctx.cookie }),
  });
  if (!detail.ok) {
    // 跨租户/不存在统一 404；控制面其它错误（限流/5xx）按 502 透出，不泄漏归属。
    throw new HttpError(detail.status === 404 ? 404 : 502, detail.status === 404 ? 'not found' : (detail.error ?? 'vela request failed'));
  }
  const aggregateId = detail.data?.request?.aggregateId;
  if (!aggregateId || (ctx.ownerSubject && !(await ownsAggregate(ctx.db, ctx.ownerSubject, aggregateId)))) {
    throw new HttpError(404, 'not found');
  }
  return detail.data!;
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

  /* ---- 租户配额（只读；服务端 key 调用，不暴露 overrides） ---- */
  if (resource === 'quota' && !rawId) {
    if (method !== 'GET') throw new HttpError(405, 'method not allowed');
    const result = await velaKeyJson<Record<string, unknown>>(ctx.vela, { path: '/v1/quota' });
    if (!result.ok) throw new HttpError(result.status === 404 ? 404 : 502, result.error ?? 'vela quota failed');
    sendJson(res, 200, result.data ?? {}); return true;
  }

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

    // 无 aggregateId 过滤：按 Vela keyset（createdAt, id）稳定分页，用「最后一个已返回
    // 条目的 keyset 位置」做续传 marker，页内按归属过滤直到凑满 limit。
    const owned = await ownedAggregateIds(ctx.db, ctx.ownerSubject);
    const collected: unknown[] = [];
    const rawCursor = url.searchParams.get('cursor');
    const initial: OwnerCursor = rawCursor ? decodeOwnerCursor(rawCursor) : { v: null, id: null, t: null };
    let anchor: string | null = initial.v;
    // 续传时先跳过「marker 及之前」的所有条目；marker 为空表示从 anchor 直接继续。
    let marker: RequestKeyset | null =
      initial.id !== null && initial.t !== null ? { id: initial.id, t: initial.t } : null;
    let finished = false;
    let next: OwnerCursor | null = null;

    for (let page = 0; page < MAX_PAGES && !finished && next === null; page += 1) {
      const result: VelaCallResult<VelaRequestPage> = await velaKeyJson(ctx.vela, {
        path: '/v1/requests',
        query: {
          agentId: agentId ?? undefined,
          status: status ?? undefined,
          limit: VELA_PAGE_SIZE,
          cursor: anchor ?? undefined,
        },
      });
      if (!result.ok) throw new HttpError(result.status === 404 ? 404 : 502, result.error ?? 'vela request failed');
      const items = result.data?.items ?? [];
      const velaNext = result.data?.nextCursor ?? null;

      for (const item of items) {
        if (marker !== null) {
          const keyset = requestKeyset(item);
          // 没有 keyset 的条目无法与 marker 比较；保守地继续跳过（真实 Vela 总有 id/createdAt）。
          if (keyset === null || !strictlyOlder(keyset, marker)) continue;
          marker = null;
        }
        const aggregateId = item.aggregateId;
        if (typeof aggregateId === 'string' && owned.has(aggregateId)) {
          collected.push(item);
          if (collected.length >= limit) {
            const keyset = requestKeyset(item);
            if (keyset === null) {
              // 防御：真实 Vela 条目必带 id/createdAt；缺失时宁可提前结束也不产出会重扫的游标。
              finished = true;
            } else {
              // 记录「最后一个已返回条目」为下一游标的 marker；页锚点仍是当前这一页。
              next = { v: anchor, id: keyset.id, t: keyset.t };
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
      anchor = velaNext;
    }
    if (next === null && !finished) {
      // 扫描页数达到上限仍未凑满：anchor 已推进到下一个未消费页，用页锚点直接续传，
      // 绝不假装列表已结束或跳过条目。
      next = { v: anchor, id: null, t: null };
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
      if (!result.ok) throw new HttpError(result.status >= 400 && result.status < 500 ? result.status : 502, result.error ?? 'vela request failed');
      sendJson(res, result.status, result.data);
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
      if (!result.ok) throw new HttpError(result.status >= 400 && result.status < 500 ? result.status : 502, result.error ?? 'vela request failed');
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
      if (!result.ok) throw new HttpError(result.status >= 400 && result.status < 500 ? result.status : 502, result.error ?? 'vela request failed');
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
