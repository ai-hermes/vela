import type { IncomingMessage, ServerResponse } from 'node:http';
import { HttpError, idParam, readRawBody, sendJson, sendNoContent } from '../http.ts';
import { relayUpstream, velaJson, velaKeyJson, type VelaCallOptions, type VelaCallResult, type VelaContext } from '../vela.ts';
import { claimArtifact, ownedArtifactIds, ownsArtifact, releaseArtifact } from '../ownership.ts';
import { iso, type RouteContext } from '../route-context.ts';

/**
 * 产物中心：对接控制面 5.3 presigned artifacts（docs/artifacts.md）。
 *
 * 控制面产物只按 tenant 隔离，Studio 不保存产物字节（上传/下载都走控制面的
 * presigned URL）。OIDC 模式下 Studio 额外用 artifact_ownership 记录每个
 * 控制面 artifact id 属于哪个用户，列表/详情/下载/删除都先校验归属；
 * 没有映射的既存产物不会暴露给任意用户（fail closed）。非 OIDC 单租户保持
 * tenant 级可见。
 */

interface ControlArtifact {
  id: string;
  tenantId?: string;
  name?: string;
  mediaType?: string;
  size?: number | null;
  digest?: string;
  uri?: string;
  state?: string;
  createdAt?: string;
  updatedAt?: string;
  uploadExpiresAt?: string;
  uploadedAt?: string;
  deletedAt?: string;
}

interface ControlArtifactView {
  artifact?: ControlArtifact;
  ref?: Record<string, unknown>;
}

interface UploadIntent {
  artifact?: ControlArtifact;
  ref?: Record<string, unknown>;
  upload?: { url?: string; method?: string; expiresAt?: string };
}

interface ListResponse {
  items?: ControlArtifactView[];
  nextCursor?: string | null;
}

const DEFAULT_ARTIFACT_MAX_BYTES = 64 * 1024 * 1024;
const OWNED_LIST_PAGE_SIZE = 100;
const OWNED_LIST_MAX_PAGES = 20;

function artifactMaxBytes(): number {
  const configured = Number(process.env.STUDIO_ARTIFACT_MAX_BYTES ?? '');
  return Number.isFinite(configured) && configured > 0 ? configured : DEFAULT_ARTIFACT_MAX_BYTES;
}

function forwardedStatus(status: number): number {
  if (status >= 400 && status < 500) return status;
  if (status === 501 || status === 503) return status;
  return 502;
}

async function callControl<T>(
  ctx: RouteContext,
  options: Omit<VelaCallOptions, 'authMode' | 'cookie' | 'csrfToken'>,
): Promise<VelaCallResult<T>> {
  try {
    if (ctx.ownerSubject) {
      return await velaKeyJson<T>(ctx.vela, options);
    }
    return await velaJson<T>(ctx.vela, {
      ...options,
      cookie: ctx.cookie,
      csrfToken: ctx.csrfToken,
    });
  } catch {
    return { status: 502, ok: false, error: 'vela request failed' };
  }
}

function throwControlError(result: VelaCallResult<unknown>, fallback = 'vela request failed'): never {
  throw new HttpError(forwardedStatus(result.status), result.error ?? fallback);
}

function artifactDto(artifact: ControlArtifact) {
  return {
    id: artifact.id,
    name: artifact.name ?? null,
    mediaType: artifact.mediaType ?? null,
    size: typeof artifact.size === 'number' ? artifact.size : null,
    digest: artifact.digest ?? null,
    uri: artifact.uri ?? null,
    state: artifact.state ?? null,
    createdAt: iso(artifact.createdAt),
    updatedAt: iso(artifact.updatedAt),
    uploadExpiresAt: iso(artifact.uploadExpiresAt),
    uploadedAt: iso(artifact.uploadedAt),
  };
}

function requireArtifact(view: ControlArtifactView | undefined, message: string): ControlArtifact {
  const artifact = view?.artifact;
  if (!artifact || typeof artifact.id !== 'string' || artifact.id === '') {
    throw new HttpError(502, message);
  }
  return artifact;
}

function resolveControlUrl(base: string, value: string): string {
  let resolved: URL;
  try {
    resolved = new URL(value, `${base.replace(/\/+$/, '')}/`);
  } catch {
    throw new HttpError(502, 'invalid control-plane URL');
  }
  if (resolved.protocol !== 'http:' && resolved.protocol !== 'https:') {
    throw new HttpError(502, 'invalid control-plane URL');
  }
  return resolved.href;
}

function mergeHeaders(headers: Record<string, string>): Headers {
  const out = new Headers();
  for (const [key, value] of Object.entries(headers)) {
    if (value) out.set(key, value);
  }
  return out;
}

async function createIntent(
  ctx: RouteContext,
  body: Record<string, unknown>,
): Promise<UploadIntent> {
  const result = await callControl<UploadIntent>(ctx, {
    method: 'POST',
    path: '/v1/artifacts',
    body,
  });
  if (!result.ok) throwControlError(result);
  return result.data ?? {};
}

async function putPresigned(ctx: VelaContext, url: string, body: Buffer, mediaType: string | undefined): Promise<ControlArtifactView> {
  // Presigned URL 自带能力签名：不带 tenant Authorization / Cookie / CSRF。
  let response: Response;
  try {
    response = await ctx.fetchImpl(url, {
      method: 'PUT',
      headers: mergeHeaders({ 'Content-Type': mediaType || 'application/octet-stream' }),
      body: new Uint8Array(body),
    });
  } catch {
    throw new HttpError(502, 'vela request failed');
  }
  const text = await response.text();
  let data: unknown;
  if (text) {
    try {
      data = JSON.parse(text);
    } catch {
      data = undefined;
    }
  }
  if (!response.ok) {
    const message =
      data && typeof data === 'object' && 'error' in data && typeof (data as { error: unknown }).error === 'string'
        ? (data as { error: string }).error
        : text || `HTTP ${response.status}`;
    throw new HttpError(forwardedStatus(response.status), message);
  }
  if (!data || typeof data !== 'object') throw new HttpError(502, 'invalid artifact upload response');
  const artifact = requireArtifact(data as ControlArtifactView, 'invalid artifact upload response');
  return { artifact, ref: (data as ControlArtifactView).ref };
}

async function ensureOwned(ctx: RouteContext, artifactId: string): Promise<void> {
  if (!ctx.ownerSubject) return;
  if (!(await ownsArtifact(ctx.db, ctx.ownerSubject, artifactId))) {
    throw new HttpError(404, 'not found');
  }
}

interface OwnedCursor {
  cursor: string | null;
  skip: number;
}

function encodeOwnedCursor(cursor: string | null, skip: number): string {
  return Buffer.from(JSON.stringify({ v: 1, c: cursor, s: skip }), 'utf8').toString('base64url');
}

function decodeOwnedCursor(raw: string | null): OwnedCursor {
  if (!raw) return { cursor: null, skip: 0 };
  try {
    const parsed = JSON.parse(Buffer.from(raw, 'base64url').toString('utf8')) as {
      v?: unknown;
      c?: unknown;
      s?: unknown;
    };
    if (
      parsed.v !== 1 ||
      (parsed.c !== null && typeof parsed.c !== 'string') ||
      typeof parsed.s !== 'number' ||
      !Number.isInteger(parsed.s) ||
      parsed.s < 0
    ) {
      throw new Error('invalid cursor');
    }
    return { cursor: parsed.c, skip: parsed.s };
  } catch {
    throw new HttpError(400, 'invalid query');
  }
}

/**
 * OIDC：控制面列表是 tenant 级的，必须按 Studio 归属过滤。
 * 使用复合游标（控制面 cursor + 页内偏移），并逐页扫描直到凑满 limit 或翻到头。
 */
async function listOwnedArtifacts(
  ctx: RouteContext,
  ownerSubject: string,
  limit: number,
  rawCursor: string | null,
): Promise<{ items: ReturnType<typeof artifactDto>[]; nextCursor: string | null }> {
  const owned = await ownedArtifactIds(ctx.db, ownerSubject);
  const initial = decodeOwnedCursor(rawCursor);
  let cpCursor = initial.cursor;
  let skip = initial.skip;
  const collected: ReturnType<typeof artifactDto>[] = [];

  for (let page = 0; page < OWNED_LIST_MAX_PAGES; page += 1) {
    const pageCursor = cpCursor;
    const result = await callControl<ListResponse>(ctx, {
      path: '/v1/artifacts',
      query: { limit: OWNED_LIST_PAGE_SIZE, cursor: cpCursor ?? undefined },
    });
    if (!result.ok) throwControlError(result);
    const items = result.data?.items ?? [];
    const nextCpCursor = result.data?.nextCursor ?? null;

    let index = skip;
    for (; index < items.length; index += 1) {
      const view = items[index];
      const artifact = view?.artifact;
      if (!artifact || typeof artifact.id !== 'string') continue;
      if (!owned.has(artifact.id)) continue;
      if (collected.length >= limit) {
        return { items: collected, nextCursor: encodeOwnedCursor(pageCursor, index) };
      }
      collected.push(artifactDto(artifact));
    }

    if (!nextCpCursor) {
      return { items: collected, nextCursor: null };
    }
    if (collected.length >= limit) {
      return { items: collected, nextCursor: encodeOwnedCursor(nextCpCursor, 0) };
    }
    cpCursor = nextCpCursor;
    skip = 0;
    if (page === OWNED_LIST_MAX_PAGES - 1) {
      return { items: collected, nextCursor: encodeOwnedCursor(nextCpCursor, 0) };
    }
  }
  return { items: collected, nextCursor: null };
}

export async function artifactRoutes(
  ctx: RouteContext,
  req: IncomingMessage,
  res: ServerResponse,
  url: URL,
  rest: string[],
): Promise<void> {
  const [rawId, action] = rest;

  /* ---- 集合：列表 / 上传（创建 intent + presigned PUT） ---- */
  if (!rawId) {
    if (req.method === 'GET') {
      const limitRaw = url.searchParams.get('limit');
      let limit = 20;
      if (limitRaw !== null) {
        const parsed = Number(limitRaw);
        if (!Number.isInteger(parsed) || parsed < 1 || parsed > 100) {
          throw new HttpError(400, 'invalid query');
        }
        limit = parsed;
      }
      const cursor = url.searchParams.get('cursor');
      if (ctx.ownerSubject) {
        const page = await listOwnedArtifacts(ctx, ctx.ownerSubject, limit, cursor);
        sendJson(res, 200, page);
        return;
      }
      const result = await callControl<ListResponse>(ctx, {
        path: '/v1/artifacts',
        query: { limit, cursor: cursor ?? undefined },
      });
      if (!result.ok) throwControlError(result);
      const items = (result.data?.items ?? []).map((view) =>
        artifactDto(requireArtifact(view, 'invalid artifact response')),
      );
      sendJson(res, 200, { items, nextCursor: result.data?.nextCursor ?? null });
      return;
    }

    if (req.method === 'POST') {
      const body = await readRawBody(req, artifactMaxBytes());
      if (body.length === 0) throw new HttpError(400, 'artifact is empty');

      const nameRaw = url.searchParams.get('name');
      const mediaTypeRaw = url.searchParams.get('mediaType');
      const digestRaw = url.searchParams.get('digest');
      const intentBody: Record<string, unknown> = {};
      if (nameRaw !== null) {
        const name = nameRaw.trim();
        if (!name) throw new HttpError(400, 'name is required');
        if (name.length > 255) throw new HttpError(400, 'name is too long');
        intentBody.name = name;
      }
      if (mediaTypeRaw !== null) {
        if (!mediaTypeRaw.trim()) throw new HttpError(400, 'mediaType is required');
        intentBody.mediaType = mediaTypeRaw;
      }
      if (digestRaw !== null) {
        if (!digestRaw.trim()) throw new HttpError(400, 'digest is required');
        intentBody.digest = digestRaw;
      }

      const intent = await createIntent(ctx, intentBody);
      const artifact = requireArtifact(intent, 'invalid artifact upload intent');
      const uploadUrl = intent.upload?.url;
      if (typeof uploadUrl !== 'string' || uploadUrl === '') {
        throw new HttpError(502, 'invalid artifact upload intent');
      }
      if (intent.upload?.method !== undefined && intent.upload.method.toUpperCase() !== 'PUT') {
        throw new HttpError(502, 'invalid artifact upload intent');
      }

      if (ctx.ownerSubject) {
        let claimed = false;
        try {
          claimed = await claimArtifact(ctx.db, ctx.ownerSubject, artifact.id);
        } catch {
          throw new HttpError(500, 'could not record artifact ownership');
        }
        if (!claimed) throw new HttpError(409, 'artifact ownership conflict');
      }

      const uploaded = await putPresigned(
        ctx.vela,
        resolveControlUrl(ctx.vela.base, uploadUrl),
        body,
        typeof intentBody.mediaType === 'string' ? intentBody.mediaType : undefined,
      );
      const finalArtifact = requireArtifact(uploaded, 'invalid artifact upload response');
      sendJson(res, 201, { artifact: artifactDto(finalArtifact), ref: uploaded.ref ?? intent.ref ?? null });
      return;
    }

    throw new HttpError(405, 'method not allowed');
  }

  /* ---- 单个产物 ---- */
  if (rawId === 'sync' && !action) throw new HttpError(404, 'not found');
  const id = idParam(rawId);

  if (action === 'download') {
    if (req.method !== 'GET' && req.method !== 'HEAD') throw new HttpError(405, 'method not allowed');
    await ensureOwned(ctx, id);
    const intent = await callControl<ControlArtifactView & {
      download?: { url?: string; method?: string; expiresAt?: string };
    }>(ctx, { path: `/v1/artifacts/${encodeURIComponent(id)}/download-url` });
    if (!intent.ok) throwControlError(intent);
    const downloadUrl = intent.data?.download?.url;
    if (typeof downloadUrl !== 'string' || downloadUrl === '') {
      throw new HttpError(502, 'invalid artifact download intent');
    }
    const target = resolveControlUrl(ctx.vela.base, downloadUrl);

    let upstream: Response;
    try {
      // Presigned GET 同样不带任何 tenant 凭据/CSRF。
      upstream = await ctx.vela.fetchImpl(target, {
        method: req.method === 'HEAD' ? 'HEAD' : 'GET',
        headers: mergeHeaders({ Accept: '*/*' }),
      });
    } catch {
      throw new HttpError(502, 'vela request failed');
    }
    if (!upstream.ok) {
      const text = await upstream.text();
      let data: unknown;
      try {
        data = text ? JSON.parse(text) : undefined;
      } catch {
        data = undefined;
      }
      const message =
        data && typeof data === 'object' && 'error' in data && typeof (data as { error: unknown }).error === 'string'
          ? (data as { error: string }).error
          : text || `HTTP ${upstream.status}`;
      throw new HttpError(forwardedStatus(upstream.status), message);
    }
    await relayUpstream(res, upstream);
    return;
  }

  if (action) throw new HttpError(404, 'not found');

  if (req.method === 'GET') {
    await ensureOwned(ctx, id);
    const result = await callControl<ControlArtifactView>(ctx, {
      path: `/v1/artifacts/${encodeURIComponent(id)}`,
    });
    if (!result.ok) throwControlError(result);
    const artifact = requireArtifact(result.data, 'invalid artifact response');
    sendJson(res, 200, { artifact: artifactDto(artifact), ref: result.data?.ref ?? null });
    return;
  }

  if (req.method === 'DELETE') {
    await ensureOwned(ctx, id);
    const result = await callControl(ctx, {
      method: 'DELETE',
      path: `/v1/artifacts/${encodeURIComponent(id)}`,
    });
    if (!result.ok) throwControlError(result);
    if (ctx.ownerSubject) {
      await releaseArtifact(ctx.db, ctx.ownerSubject, id);
    }
    sendNoContent(res);
    return;
  }

  throw new HttpError(405, 'method not allowed');
}
