import type { IncomingMessage, ServerResponse } from 'node:http';
import { randomUUID } from 'node:crypto';
import {
  HttpError,
  idParam,
  optionalBool,
  optionalString,
  pick,
  readJson,
  requireString,
  sendJson,
  sendNoContent,
} from '../http.ts';
import { relayVelaDownload, velaJson } from '../vela.ts';
import { assertOwned, iso, type RouteContext } from '../route-context.ts';
import { ownedAggregateIds } from '../ownership.ts';
import { ownedRequest } from './vela-v1.ts';

interface ArtifactRow {
  id: string;
  name: string;
  kind: string;
  session: string;
  agent_id: string | null;
  size: string;
  favorite: boolean;
  archived: boolean;
  source: string;
  source_id: string | null;
  owner_subject: string | null;
  created_at: Date | string;
  updated_at: Date | string;
}

interface VelaRequestItem {
  id: string;
  agentId: string;
  aggregateId?: string;
  promptPreview: string;
  status: string;
  answer?: { text: string };
}

async function downloadProducedArtifact(
  ctx: RouteContext,
  req: IncomingMessage,
  res: ServerResponse,
  rest: string[],
): Promise<void> {
  const [, rawRequestId, rawArtifactId, action] = rest;
  if (action !== 'download' || !rawRequestId || !rawArtifactId) throw new HttpError(404, 'not found');
  if ((req.method ?? 'GET').toUpperCase() !== 'GET') throw new HttpError(405, 'method not allowed');

  const requestId = idParam(rawRequestId);
  const artifactId = idParam(rawArtifactId);
  const request = (await ownedRequest(ctx, requestId)).request;
  const item = request.producedArtifacts?.find((entry) => entry?.artifact?.id === artifactId);
  if (!item) throw new HttpError(404, 'not found');
  if (item.artifact.state !== 'uploaded') throw new HttpError(409, 'artifact is not uploaded');

  const intent = await velaJson<{ download?: { url?: string } }>(ctx.vela, {
    path: `/v1/artifacts/${encodeURIComponent(artifactId)}/download-url`,
    ...(ctx.ownerSubject ? { authMode: 'key' as const } : { cookie: ctx.cookie }),
  });
  if (!intent.ok) {
    throw new HttpError(
      intent.status >= 400 && intent.status < 500 ? intent.status : 502,
      intent.error ?? 'artifact download failed',
    );
  }
  const path = intent.data?.download?.url;
  if (typeof path !== 'string' || !/^\/v1\/artifacts\/download\/[A-Za-z0-9._-]+$/.test(path) || path.includes('..')) {
    throw new HttpError(502, 'invalid artifact download URL');
  }
  await relayVelaDownload(ctx.vela, res, path);
}

const KINDS = ['table', 'chart', 'report', 'file'] as const;
const ARTIFACT_FIELDS = ['name', 'kind', 'session', 'agentId', 'size', 'favorite', 'archived'] as const;

function artifactDto(row: ArtifactRow) {
  return {
    id: row.id,
    name: row.name,
    kind: row.kind,
    session: row.session,
    agentId: row.agent_id,
    size: row.size,
    favorite: row.favorite,
    archived: row.archived,
    source: row.source,
    sourceId: row.source_id,
    createdAt: iso(row.created_at),
    updatedAt: iso(row.updated_at),
  };
}

export async function artifactRoutes(
  ctx: RouteContext,
  req: IncomingMessage,
  res: ServerResponse,
  url: URL,
  rest: string[],
): Promise<void> {
  if (rest[0] === 'produced') {
    await downloadProducedArtifact(ctx, req, res, rest);
    return;
  }

  const [rawId, action] = rest;

  /* ---- 集合 ---- */
  if (!rawId) {
    if (req.method === 'GET') {
      const tab = url.searchParams.get('tab') ?? 'all';
      const kind = url.searchParams.get('kind');
      const agentId = url.searchParams.get('agentId');
      const q = url.searchParams.get('q')?.trim();
      const sort = url.searchParams.get('sort') === 'asc' ? 'ASC' : 'DESC';
      const limit = Math.min(Math.max(Number(url.searchParams.get('limit') ?? 100) || 100, 1), 200);
      const offset = Math.max(Number(url.searchParams.get('offset') ?? 0) || 0, 0);

      const where: string[] = [];
      const params: unknown[] = [];
      if (tab === 'favorites') where.push('favorite = true AND archived = false');
      else if (tab === 'archived') where.push('archived = true');
      else where.push('archived = false');

      if (kind && kind !== 'all') {
        params.push(kind);
        where.push(`kind = $${params.length}`);
      }
      if (agentId && agentId !== 'all') {
        params.push(agentId);
        where.push(`agent_id = $${params.length}`);
      }
      if (q) {
        params.push(`%${q}%`);
        where.push(`name ILIKE $${params.length}`);
      }
      if (ctx.ownerSubject) {
        params.push(ctx.ownerSubject);
        where.push(`owner_subject = $${params.length}`);
      }

      const total = Number(
        (await ctx.db.one<{ n: number }>(`SELECT count(*)::int AS n FROM artifacts WHERE ${where.join(' AND ')}`, params))?.n ?? 0,
      );
      const rows = await ctx.db.query<ArtifactRow>(
        `SELECT * FROM artifacts WHERE ${where.join(' AND ')} ORDER BY updated_at ${sort}
         LIMIT $${params.length + 1} OFFSET $${params.length + 2}`,
        [...params, limit, offset],
      );
      sendJson(res, 200, { items: rows.map(artifactDto), total, limit, offset });
      return;
    }

    if (req.method === 'POST') {
      const body = pick<{
        name: string;
        kind: string;
        session?: string;
        agentId?: string;
        size?: string;
      }>(await readJson(req), ARTIFACT_FIELDS);
      const name = requireString(body.name, 'name', 200);
      const kind = requireString(body.kind, 'kind', 20);
      if (!KINDS.includes(kind as (typeof KINDS)[number])) throw new HttpError(400, 'invalid kind');

      const row = await ctx.db.one<ArtifactRow>(
        `INSERT INTO artifacts (id, name, kind, session, agent_id, size, source, owner_subject)
         VALUES ($1, $2, $3, $4, $5, $6, 'manual', $7) RETURNING *`,
        [
          `art-${randomUUID().slice(0, 8)}`,
          name,
          kind,
          optionalString(body.session, 'session', 200) ?? '',
          optionalString(body.agentId, 'agentId', 200) ?? null,
          optionalString(body.size, 'size', 40) ?? '',
          ctx.ownerSubject ?? null,
        ],
      );
      sendJson(res, 201, { artifact: artifactDto(row!) });
      return;
    }

    throw new HttpError(405, 'method not allowed');
  }

  /* ---- 从 Vela 同步已完成回答 ---- */
  if (rawId === 'sync' && !action) {
    if (req.method !== 'POST') throw new HttpError(405, 'method not allowed');
    const body = pick<{ limit?: number }>(await readJson(req), ['limit']);
    const limit = Math.min(Math.max(Number(body.limit ?? 50) || 50, 1), 100);

    const result = await velaJson<{ items: VelaRequestItem[] }>(ctx.vela, {
      path: '/v1/requests',
      query: { status: 'completed', limit },
      cookie: ctx.cookie,
      csrfToken: ctx.csrfToken,
    });
    if (!result.ok) {
      throw new HttpError(result.status === 401 ? 401 : 502, result.error ?? 'vela request failed');
    }

    // OIDC 模式：只同步当前用户拥有的会话（同步用的是服务端 key，会看到整个租户，必须过滤）。
    let owned: Set<string> | null = null;
    if (ctx.ownerSubject) owned = await ownedAggregateIds(ctx.db, ctx.ownerSubject);

    let created = 0;
    let updated = 0;
    for (const item of result.data?.items ?? []) {
      if (owned && (item.aggregateId === undefined || !owned.has(item.aggregateId))) continue;
      if (!item.answer) continue;
      const name = `回答 · ${(item.promptPreview || '未命名').slice(0, 24)}`;
      const size = `${item.answer.text.length} 字符`;
      const row = await ctx.db.one<{ inserted: boolean }>(
        `INSERT INTO artifacts (id, name, kind, session, agent_id, size, source, source_id, owner_subject)
         VALUES ($1, $2, 'report', $3, $4, $5, 'vela', $6, $7)
         ON CONFLICT (source, source_id) WHERE source_id IS NOT NULL
         DO UPDATE SET name = EXCLUDED.name, session = EXCLUDED.session, size = EXCLUDED.size, updated_at = now()
         RETURNING (xmax = 0) AS inserted`,
        [
          `art-${randomUUID().slice(0, 8)}`,
          name,
          item.promptPreview ?? '',
          item.agentId ?? null,
          size,
          item.id,
          ctx.ownerSubject ?? null,
        ],
      );
      if (row?.inserted) created += 1;
      else updated += 1;
    }

    sendJson(res, 200, { created, updated });
    return;
  }

  /* ---- 单个产物 ---- */
  const id = idParam(rawId);

  if (req.method === 'GET') {
    const row = await ctx.db.one<ArtifactRow>('SELECT * FROM artifacts WHERE id = $1', [id]);
    if (!row) throw new HttpError(404, 'not found');
    assertOwned(ctx, row.owner_subject);
    sendJson(res, 200, { artifact: artifactDto(row) });
    return;
  }

  if (req.method === 'PATCH') {
    const existing = await ctx.db.one<ArtifactRow>('SELECT owner_subject FROM artifacts WHERE id = $1', [id]);
    if (!existing) throw new HttpError(404, 'not found');
    assertOwned(ctx, existing.owner_subject);
    const body = pick<{ name?: string; favorite?: boolean; archived?: boolean; session?: string; size?: string }>(
      await readJson(req),
      ARTIFACT_FIELDS,
    );
    const sets: string[] = [];
    const params: unknown[] = [];
    const push = (column: string, value: unknown) => {
      params.push(value);
      sets.push(`${column} = $${params.length}`);
    };
    if (body.name !== undefined) push('name', requireString(body.name, 'name', 200));
    if (body.session !== undefined) push('session', optionalString(body.session, 'session', 200) ?? '');
    if (body.size !== undefined) push('size', optionalString(body.size, 'size', 40) ?? '');
    const favorite = optionalBool(body.favorite, 'favorite');
    if (favorite !== undefined) push('favorite', favorite);
    const archived = optionalBool(body.archived, 'archived');
    if (archived !== undefined) push('archived', archived);
    if (sets.length === 0) throw new HttpError(400, 'no fields to update');

    params.push(id);
    const row = await ctx.db.one<ArtifactRow>(
      `UPDATE artifacts SET ${sets.join(', ')}, updated_at = now() WHERE id = $${params.length} RETURNING *`,
      params,
    );
    if (!row) throw new HttpError(404, 'not found');
    sendJson(res, 200, { artifact: artifactDto(row) });
    return;
  }

  if (req.method === 'DELETE') {
    const existing = await ctx.db.one<ArtifactRow>('SELECT owner_subject FROM artifacts WHERE id = $1', [id]);
    if (!existing) throw new HttpError(404, 'not found');
    assertOwned(ctx, existing.owner_subject);
    const deleted = await ctx.db.one<{ id: string }>('DELETE FROM artifacts WHERE id = $1 RETURNING id', [id]);
    if (!deleted) throw new HttpError(404, 'not found');
    sendNoContent(res);
    return;
  }

  throw new HttpError(405, 'method not allowed');
}
