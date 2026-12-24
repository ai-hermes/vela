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
import { assertOwned, formatInstalls, iso, num, type RouteContext } from '../route-context.ts';

interface SkillRow {
  id: string;
  name: string;
  description: string;
  tags: string[] | string;
  icon: string;
  installs: string | number;
  official: boolean;
  featured: boolean;
  mine: boolean;
  is_new: boolean;
  verified: boolean;
  owner_subject: string | null;
  created_at: Date | string;
  updated_at: Date | string;
}

const SKILL_FIELDS = ['name', 'description', 'tags', 'icon', 'featured'] as const;

function parseTags(value: string[] | string): string[] {
  if (Array.isArray(value)) return value;
  try {
    const parsed = JSON.parse(value) as unknown;
    return Array.isArray(parsed) ? parsed.map(String) : [];
  } catch {
    return [];
  }
}

function skillDto(row: SkillRow, oidcOwner?: string) {
  const installs = num(row.installs);
  return {
    id: row.id,
    name: row.name,
    description: row.description,
    tags: parseTags(row.tags),
    icon: row.icon,
    installs,
    installsLabel: formatInstalls(installs),
    official: row.official,
    featured: row.featured,
    // OIDC：mine 由归属推导（共享目录不是“我的”）；非 OIDC 沿用存量字段。
    mine: oidcOwner ? row.owner_subject === oidcOwner : row.mine,
    isNew: row.is_new,
    verified: row.verified,
    createdAt: iso(row.created_at),
    updatedAt: iso(row.updated_at),
  };
}

function decodeCursor(cursor: string | null): number {
  if (!cursor) return 0;
  try {
    const offset = Number(Buffer.from(cursor, 'base64url').toString('utf8'));
    return Number.isInteger(offset) && offset >= 0 ? offset : 0;
  } catch {
    return 0;
  }
}

function encodeCursor(offset: number): string {
  return Buffer.from(String(offset), 'utf8').toString('base64url');
}

export async function skillRoutes(
  ctx: RouteContext,
  req: IncomingMessage,
  res: ServerResponse,
  url: URL,
  rest: string[],
): Promise<void> {
  const [rawId, action] = rest;

  if (rawId === 'recommended' && !action) {
    if (req.method !== 'GET') throw new HttpError(405, 'method not allowed');
    const rows = ctx.ownerSubject
      ? await ctx.db.query<SkillRow>(
          'SELECT * FROM skills WHERE featured = true AND (owner_subject IS NULL OR owner_subject = $1) ORDER BY installs DESC LIMIT 5',
          [ctx.ownerSubject],
        )
      : await ctx.db.query<SkillRow>(
          'SELECT * FROM skills WHERE featured = true ORDER BY installs DESC LIMIT 5',
        );
    sendJson(res, 200, { items: rows.map((row) => skillDto(row, ctx.ownerSubject)) });
    return;
  }

  if (rawId === 'categories' && !action) {
    if (req.method !== 'GET') throw new HttpError(405, 'method not allowed');
    const rows = ctx.ownerSubject
      ? await ctx.db.query<{ tag: string }>(
          `SELECT DISTINCT jsonb_array_elements_text(tags) AS tag FROM skills
           WHERE owner_subject IS NULL OR owner_subject = $1 ORDER BY tag`,
          [ctx.ownerSubject],
        )
      : await ctx.db.query<{ tag: string }>(
          `SELECT DISTINCT jsonb_array_elements_text(tags) AS tag FROM skills ORDER BY tag`,
        );
    const seen = new Set<string>();
    const items: string[] = [];
    for (const row of rows) {
      if (!seen.has(row.tag)) {
        seen.add(row.tag);
        items.push(row.tag);
      }
    }
    sendJson(res, 200, { items });
    return;
  }

  /* ---- 集合 ---- */
  if (!rawId) {
    if (req.method === 'GET') {
      const tab = url.searchParams.get('tab') ?? 'all';
      const category = url.searchParams.get('category');
      const q = url.searchParams.get('q')?.trim();
      const limit = Math.min(Math.max(Number(url.searchParams.get('limit') ?? 20) || 20, 1), 100);
      const offset = decodeCursor(url.searchParams.get('cursor'));

      const where: string[] = [];
      const params: unknown[] = [];
      if (ctx.ownerSubject) {
        if (tab === 'mine') {
          params.push(ctx.ownerSubject);
          where.push(`owner_subject = $${params.length}`);
        } else {
          // 共享目录 + 自己的技能；他人的 user-created 技能不可见。
          params.push(ctx.ownerSubject);
          where.push(`(owner_subject IS NULL OR owner_subject = $${params.length})`);
        }
        if (tab === 'official') where.push('official = true');
        else if (tab === 'featured') where.push('featured = true');
      } else {
        if (tab === 'official') where.push('official = true');
        else if (tab === 'featured') where.push('featured = true');
        else if (tab === 'mine') where.push('mine = true');
      }

      if (category && category !== '所有场景') {
        params.push(JSON.stringify([category]));
        where.push(`tags @> $${params.length}::jsonb`);
      }
      if (q) {
        params.push(`%${q}%`);
        where.push(`(name ILIKE $${params.length} OR description ILIKE $${params.length})`);
      }
      const whereSql = where.length ? `WHERE ${where.join(' AND ')}` : '';

      const total = Number(
        (await ctx.db.one<{ n: number }>(`SELECT count(*)::int AS n FROM skills ${whereSql}`, params))?.n ?? 0,
      );
      const rows = await ctx.db.query<SkillRow>(
        `SELECT * FROM skills ${whereSql} ORDER BY installs DESC, created_at DESC LIMIT $${params.length + 1} OFFSET $${params.length + 2}`,
        [...params, limit, offset],
      );
      const nextOffset = offset + rows.length;
      sendJson(res, 200, {
        items: rows.map((row) => skillDto(row, ctx.ownerSubject)),
        total,
        nextCursor: nextOffset < total ? encodeCursor(nextOffset) : null,
      });
      return;
    }

    if (req.method === 'POST') {
      const body = pick<{
        name: string;
        description: string;
        tags?: string[];
        icon?: string;
        featured?: boolean;
      }>(await readJson(req), SKILL_FIELDS);
      const name = requireString(body.name, 'name', 80);
      const description = requireString(body.description, 'description', 2000);
      if (body.tags !== undefined && !Array.isArray(body.tags)) {
        throw new HttpError(400, 'tags must be an array of strings');
      }
      const tags = (body.tags ?? []).map((tag) => String(tag).slice(0, 40)).slice(0, 8);

      const row = await ctx.db.one<SkillRow>(
        `INSERT INTO skills (id, name, description, tags, icon, official, featured, mine, is_new, owner_subject)
         VALUES ($1, $2, $3, $4::jsonb, $5, false, $6, true, true, $7) RETURNING *`,
        [
          `sk-${randomUUID().slice(0, 8)}`,
          name,
          description,
          JSON.stringify(tags),
          optionalString(body.icon, 'icon', 40) ?? 'sparkles',
          optionalBool(body.featured, 'featured') ?? false,
          ctx.ownerSubject ?? null,
        ],
      );
      sendJson(res, 201, { skill: skillDto(row!, ctx.ownerSubject) });
      return;
    }

    throw new HttpError(405, 'method not allowed');
  }

  /* ---- 单个技能 ---- */
  const id = idParam(rawId);

  if (action === 'install') {
    if (req.method !== 'POST') throw new HttpError(405, 'method not allowed');
    throw new HttpError(501, 'Runtime skill installation is not implemented');
  }

  if (action) throw new HttpError(404, 'not found');

  if (req.method === 'GET') {
    const row = await ctx.db.one<SkillRow>('SELECT * FROM skills WHERE id = $1', [id]);
    if (!row) throw new HttpError(404, 'not found');
    // OIDC 下共享目录可读；他人私有技能不可见。
    if (ctx.ownerSubject && row.owner_subject !== null && row.owner_subject !== ctx.ownerSubject) {
      throw new HttpError(404, 'not found');
    }
    sendJson(res, 200, { skill: skillDto(row, ctx.ownerSubject) });
    return;
  }

  if (req.method === 'PATCH') {
    const existing = await ctx.db.one<SkillRow>('SELECT * FROM skills WHERE id = $1', [id]);
    if (!existing) throw new HttpError(404, 'not found');
    // OIDC：共享目录（官方/精选）只读；他人私有技能不可写也不可读。
    if (ctx.ownerSubject) {
      if (existing.owner_subject === null) throw new HttpError(403, 'shared catalog is read-only');
      assertOwned(ctx, existing.owner_subject);
    }
    const body = pick<{
      name?: string;
      description?: string;
      tags?: string[];
      icon?: string;
      featured?: boolean;
    }>(await readJson(req), SKILL_FIELDS);

    const sets: string[] = [];
    const params: unknown[] = [];
    const push = (column: string, value: unknown) => {
      params.push(value);
      sets.push(`${column} = $${params.length}`);
    };
    if (body.name !== undefined) push('name', requireString(body.name, 'name', 80));
    if (body.description !== undefined) {
      push('description', requireString(body.description, 'description', 2000));
    }
    if (body.icon !== undefined) push('icon', optionalString(body.icon, 'icon', 40) ?? 'sparkles');
    if (body.tags !== undefined) {
      if (!Array.isArray(body.tags)) throw new HttpError(400, 'tags must be an array of strings');
      push('tags', JSON.stringify(body.tags.map((tag) => String(tag).slice(0, 40)).slice(0, 8)));
    }
    const featured = optionalBool(body.featured, 'featured');
    if (featured !== undefined) push('featured', featured);
    if (sets.length === 0) throw new HttpError(400, 'no fields to update');

    params.push(id);
    const row = await ctx.db.one<SkillRow>(
      `UPDATE skills SET ${sets.join(', ')}, updated_at = now() WHERE id = $${params.length} RETURNING *`,
      params,
    );
    if (!row) throw new HttpError(404, 'not found');
    sendJson(res, 200, { skill: skillDto(row, ctx.ownerSubject) });
    return;
  }

  if (req.method === 'DELETE') {
    const existing = await ctx.db.one<SkillRow>('SELECT owner_subject FROM skills WHERE id = $1', [id]);
    if (!existing) throw new HttpError(404, 'not found');
    if (ctx.ownerSubject) {
      if (existing.owner_subject === null) throw new HttpError(403, 'shared catalog is read-only');
      assertOwned(ctx, existing.owner_subject);
    }
    const deleted = await ctx.db.one<{ id: string }>('DELETE FROM skills WHERE id = $1 RETURNING id', [id]);
    if (!deleted) throw new HttpError(404, 'not found');
    sendNoContent(res);
    return;
  }

  throw new HttpError(405, 'method not allowed');
}
