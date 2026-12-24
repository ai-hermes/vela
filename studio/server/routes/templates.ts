import type { IncomingMessage, ServerResponse } from 'node:http';
import { randomUUID } from 'node:crypto';
import {
  HttpError,
  idParam,
  optionalBool,
  pick,
  readJson,
  requireString,
  sendJson,
  sendNoContent,
} from '../http.ts';
import { assertOwned, iso, num, type RouteContext } from '../route-context.ts';

interface TemplateRow {
  id: string;
  title: string;
  summary: string;
  category: string;
  uses: string | number;
  author: string;
  favorited: boolean;
  mine: boolean;
  featured: boolean;
  owner_subject: string | null;
  created_at: Date | string;
  updated_at: Date | string;
}

const TEMPLATE_FIELDS = ['title', 'summary', 'category', 'favorited', 'featured'] as const;

function templateDto(row: TemplateRow, oidcOwner?: string) {
  return {
    id: row.id,
    title: row.title,
    summary: row.summary,
    category: row.category,
    uses: num(row.uses),
    author: row.author,
    favorited: row.favorited,
    // OIDC：mine 由归属推导；非 OIDC 沿用存量字段。
    mine: oidcOwner ? row.owner_subject === oidcOwner : row.mine,
    featured: row.featured,
    createdAt: iso(row.created_at),
    updatedAt: iso(row.updated_at),
  };
}

export async function templateRoutes(
  ctx: RouteContext,
  req: IncomingMessage,
  res: ServerResponse,
  url: URL,
  rest: string[],
): Promise<void> {
  const [rawId, action] = rest;

  /* ---- 集合 ---- */
  if (!rawId) {
    if (req.method === 'GET') {
      const tab = url.searchParams.get('tab') ?? 'all';
      const q = url.searchParams.get('q')?.trim();
      const where: string[] = [];
      const params: unknown[] = [];
      if (ctx.ownerSubject) {
        if (tab === 'mine') {
          params.push(ctx.ownerSubject);
          where.push(`owner_subject = $${params.length}`);
        } else {
          params.push(ctx.ownerSubject);
          where.push(`(owner_subject IS NULL OR owner_subject = $${params.length})`);
        }
        if (tab === 'featured') where.push('featured = true');
        else if (tab === 'favorited') where.push('favorited = true');
      } else {
        if (tab === 'featured') where.push('featured = true');
        else if (tab === 'favorited') where.push('favorited = true');
        else if (tab === 'mine') where.push('mine = true');
      }
      if (q) {
        params.push(`%${q}%`);
        where.push(`(title ILIKE $${params.length} OR summary ILIKE $${params.length})`);
      }
      const rows = await ctx.db.query<TemplateRow>(
        `SELECT * FROM prompt_templates ${where.length ? `WHERE ${where.join(' AND ')}` : ''}
         ORDER BY featured DESC, uses DESC, created_at DESC`,
        params,
      );
      sendJson(res, 200, { items: rows.map((row) => templateDto(row, ctx.ownerSubject)) });
      return;
    }

    if (req.method === 'POST') {
      const body = pick<{ title: string; summary: string; category: string }>(
        await readJson(req),
        TEMPLATE_FIELDS,
      );
      const row = await ctx.db.one<TemplateRow>(
        `INSERT INTO prompt_templates (id, title, summary, category, author, mine, owner_subject)
         VALUES ($1, $2, $3, $4, '我', true, $5) RETURNING *`,
        [
          `tpl-${randomUUID().slice(0, 8)}`,
          requireString(body.title, 'title', 120),
          requireString(body.summary, 'summary', 2000),
          requireString(body.category, 'category', 40),
          ctx.ownerSubject ?? null,
        ],
      );
      sendJson(res, 201, { template: templateDto(row!, ctx.ownerSubject) });
      return;
    }

    throw new HttpError(405, 'method not allowed');
  }

  /* ---- 单个模板 ---- */
  const id = idParam(rawId);

  if (action === 'use') {
    if (req.method !== 'POST') throw new HttpError(405, 'method not allowed');
    const existing = await ctx.db.one<TemplateRow>('SELECT * FROM prompt_templates WHERE id = $1', [id]);
    if (!existing) throw new HttpError(404, 'not found');
    // OIDC：共享目录可计数引用；他人的私有模板不可见。
    if (ctx.ownerSubject && existing.owner_subject !== null && existing.owner_subject !== ctx.ownerSubject) {
      throw new HttpError(404, 'not found');
    }
    const row = await ctx.db.one<TemplateRow>(
      'UPDATE prompt_templates SET uses = uses + 1, updated_at = now() WHERE id = $1 RETURNING *',
      [id],
    );
    if (!row) throw new HttpError(404, 'not found');
    sendJson(res, 200, { template: templateDto(row, ctx.ownerSubject) });
    return;
  }

  if (action) throw new HttpError(404, 'not found');

  if (req.method === 'GET') {
    const row = await ctx.db.one<TemplateRow>('SELECT * FROM prompt_templates WHERE id = $1', [id]);
    if (!row) throw new HttpError(404, 'not found');
    if (ctx.ownerSubject && row.owner_subject !== null && row.owner_subject !== ctx.ownerSubject) {
      throw new HttpError(404, 'not found');
    }
    sendJson(res, 200, { template: templateDto(row, ctx.ownerSubject) });
    return;
  }

  if (req.method === 'PATCH') {
    const existing = await ctx.db.one<TemplateRow>('SELECT * FROM prompt_templates WHERE id = $1', [id]);
    if (!existing) throw new HttpError(404, 'not found');
    if (ctx.ownerSubject) {
      if (existing.owner_subject === null) throw new HttpError(403, 'shared catalog is read-only');
      assertOwned(ctx, existing.owner_subject);
    }
    const body = pick<{
      title?: string;
      summary?: string;
      category?: string;
      favorited?: boolean;
      featured?: boolean;
    }>(await readJson(req), TEMPLATE_FIELDS);

    const sets: string[] = [];
    const params: unknown[] = [];
    const push = (column: string, value: unknown) => {
      params.push(value);
      sets.push(`${column} = $${params.length}`);
    };
    if (body.title !== undefined) push('title', requireString(body.title, 'title', 120));
    if (body.summary !== undefined) push('summary', requireString(body.summary, 'summary', 2000));
    if (body.category !== undefined) push('category', requireString(body.category, 'category', 40));
    const favorited = optionalBool(body.favorited, 'favorited');
    if (favorited !== undefined) push('favorited', favorited);
    const featured = optionalBool(body.featured, 'featured');
    if (featured !== undefined) push('featured', featured);
    if (sets.length === 0) throw new HttpError(400, 'no fields to update');

    params.push(id);
    const row = await ctx.db.one<TemplateRow>(
      `UPDATE prompt_templates SET ${sets.join(', ')}, updated_at = now() WHERE id = $${params.length} RETURNING *`,
      params,
    );
    if (!row) throw new HttpError(404, 'not found');
    sendJson(res, 200, { template: templateDto(row, ctx.ownerSubject) });
    return;
  }

  if (req.method === 'DELETE') {
    const existing = await ctx.db.one<TemplateRow>('SELECT owner_subject FROM prompt_templates WHERE id = $1', [id]);
    if (!existing) throw new HttpError(404, 'not found');
    if (ctx.ownerSubject) {
      if (existing.owner_subject === null) throw new HttpError(403, 'shared catalog is read-only');
      assertOwned(ctx, existing.owner_subject);
    }
    const deleted = await ctx.db.one<{ id: string }>(
      'DELETE FROM prompt_templates WHERE id = $1 RETURNING id',
      [id],
    );
    if (!deleted) throw new HttpError(404, 'not found');
    sendNoContent(res);
    return;
  }

  throw new HttpError(405, 'method not allowed');
}
