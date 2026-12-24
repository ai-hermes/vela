/**
 * Vela Studio 后端（BFF）的类型化客户端：/api/studio/*
 * 所有数据由后端返回；连接错误由页面显式展示。
 */

import { getCSRFToken } from './client.ts';

const BASE = '/api/studio';
const WRITE_METHODS = new Set(['POST', 'PUT', 'PATCH', 'DELETE']);

function csrfHeaders(method: string): Record<string, string> {
  if (!WRITE_METHODS.has(method.toUpperCase())) return {};
  const token = getCSRFToken('tenant');
  return token ? { 'X-CSRF-Token': token } : {};
}

export type TaskStatus = 'paused' | 'running' | 'success' | 'failed';

export interface ScheduledTaskDto {
  id: string;
  name: string;
  agentId: string;
  agent: string;
  cron: string;
  cronLabel: string;
  prompt: string;
  aggregateId: string;
  enabled: boolean;
  status: TaskStatus;
  lastRunAt: string | null;
  nextRunAt: string | null;
  createdAt: string | null;
  updatedAt: string | null;
}

export interface RunDto {
  id: string;
  taskId: string;
  taskName: string;
  startedAt: string | null;
  finishedAt: string | null;
  status: 'queued' | 'success' | 'failed' | 'skipped';
  summary: string;
  requestId: string | null;
  aggregateId: string | null;
}

export interface ScheduledTemplateDto {
  id: string;
  title: string;
  description: string;
  cover: 'report' | 'brief' | 'sync' | 'chat';
}

export type ArtifactState = 'pending' | 'uploaded' | 'expired' | string;

export interface ArtifactDto {
  id: string;
  name: string | null;
  mediaType: string | null;
  size: number | null;
  digest: string | null;
  uri: string | null;
  state: ArtifactState | null;
  createdAt: string | null;
  updatedAt: string | null;
  uploadExpiresAt: string | null;
  uploadedAt: string | null;
}

export interface ArtifactListResponse {
  items: ArtifactDto[];
  nextCursor: string | null;
}

export interface SkillDto {
  id: string;
  name: string;
  description: string;
  tags: string[];
  icon: string;
  mine: boolean;
  createdAt: string | null;
  updatedAt: string | null;
}

export interface TemplateDto {
  id: string;
  title: string;
  summary: string;
  category: string;
  uses: number;
  author: string;
  favorited: boolean;
  mine: boolean;
  createdAt: string | null;
  updatedAt: string | null;
}

export interface ConsoleHealth {
  status: string;
  schema: string;
  vela: { base: string; reachable: boolean };
}

export interface SkillListResponse {
  items: SkillDto[];
  total: number;
  nextCursor: string | null;
}

export class StudioApiError extends Error {
  readonly status: number;

  constructor(status: number, message: string) {
    super(message);
    this.name = 'StudioApiError';
    this.status = status;
  }
}

async function call<T>(path: string, init: RequestInit = {}): Promise<T> {
  const method = (init.method ?? 'GET').toUpperCase();
  const headers = new Headers(init.headers);
  headers.set('Accept', 'application/json');
  if (init.body !== undefined) headers.set('Content-Type', 'application/json');
  for (const [key, value] of Object.entries(csrfHeaders(method))) headers.set(key, value);

  const response = await fetch(`${BASE}${path}`, {
    ...init,
    headers,
    cache: 'no-store',
    credentials: 'include',
  });

  if (response.status === 204) return undefined as T;

  const text = await response.text();
  let payload: unknown;
  if (text) {
    try {
      payload = JSON.parse(text);
    } catch {
      payload = undefined;
    }
  }

  if (!response.ok) {
    const message =
      payload && typeof payload === 'object' && 'error' in payload && typeof payload.error === 'string'
        ? payload.error
        : text || `HTTP ${response.status}`;
    throw new StudioApiError(response.status, message);
  }
  return payload as T;
}

function query(params: Record<string, string | number | boolean | undefined | null>): string {
  const search = new URLSearchParams();
  for (const [key, value] of Object.entries(params)) {
    if (value === undefined || value === null || value === '') continue;
    search.set(key, String(value));
  }
  const qs = search.toString();
  return qs ? `?${qs}` : '';
}

const json = (body: unknown): RequestInit => ({ method: 'POST', body: JSON.stringify(body) });
const patch = (body: unknown): RequestInit => ({ method: 'PATCH', body: JSON.stringify(body) });

function parseErrorPayload(text: string, payload: unknown, status: number): string {
  if (
    payload &&
    typeof payload === 'object' &&
    'error' in payload &&
    typeof (payload as { error?: unknown }).error === 'string'
  ) {
    return (payload as { error: string }).error;
  }
  return text || `HTTP ${status}`;
}

async function uploadArtifact(file: File): Promise<{ artifact: ArtifactDto; ref: unknown }> {
  const params = new URLSearchParams();
  const name = file.name || 'artifact';
  params.set('name', name);
  if (file.type) params.set('mediaType', file.type);
  const response = await fetch(`${BASE}/artifacts?${params.toString()}`, {
    method: 'POST',
    headers: { Accept: 'application/json', ...csrfHeaders('POST') },
    body: file,
    cache: 'no-store',
    credentials: 'include',
  });
  const text = await response.text();
  let payload: unknown;
  if (text) {
    try {
      payload = JSON.parse(text);
    } catch {
      payload = undefined;
    }
  }
  if (!response.ok) throw new StudioApiError(response.status, parseErrorPayload(text, payload, response.status));
  return payload as { artifact: ArtifactDto; ref: unknown };
}

function filenameFromDisposition(value: string | null): string | null {
  if (!value) return null;
  const utf8 = /filename\*=UTF-8''([^;]+)/i.exec(value);
  if (utf8?.[1]) {
    try {
      return decodeURIComponent(utf8[1].trim());
    } catch {
      return utf8[1].trim();
    }
  }
  const plain = /filename="([^"]+)"/i.exec(value);
  return plain?.[1] ?? null;
}

async function downloadArtifact(id: string): Promise<{ blob: Blob; filename: string | null }> {
  const response = await fetch(`${BASE}/artifacts/${encodeURIComponent(id)}/download`, {
    headers: { Accept: '*/*' },
    cache: 'no-store',
    credentials: 'include',
  });
  if (!response.ok) {
    const text = await response.text();
    let payload: unknown;
    if (text) {
      try {
        payload = JSON.parse(text);
      } catch {
        payload = undefined;
      }
    }
    throw new StudioApiError(response.status, parseErrorPayload(text, payload, response.status));
  }
  return {
    blob: await response.blob(),
    filename: filenameFromDisposition(response.headers.get('content-disposition')),
  };
}

export const studioApi = {
  health: () => call<ConsoleHealth>('/healthz'),

  /* 定时任务 */
  scheduledTemplates: () => call<{ items: ScheduledTemplateDto[] }>('/scheduled/templates'),
  tasks: (params: { q?: string; agentId?: string; status?: string } = {}) =>
    call<{ items: ScheduledTaskDto[] }>(`/scheduled/tasks${query(params)}`),
  task: (id: string) => call<{ task: ScheduledTaskDto; runs: RunDto[] }>(`/scheduled/tasks/${id}`),
  createTask: (body: {
    name: string;
    agentId: string;
    agentName?: string;
    cron: string;
    prompt: string;
  }) => call<{ task: ScheduledTaskDto }>('/scheduled/tasks', json(body)),
  patchTask: (id: string, body: Record<string, unknown>) =>
    call<{ task: ScheduledTaskDto }>(`/scheduled/tasks/${id}`, patch(body)),
  deleteTask: (id: string) => call<void>(`/scheduled/tasks/${id}`, { method: 'DELETE' }),
  runTask: (id: string) =>
    call<{ run: RunDto; request: { id: string; status: string } | null; error: string | null }>(
      `/scheduled/tasks/${id}/run`,
      { method: 'POST' },
    ),
  runs: (taskId?: string) =>
    call<{ items: RunDto[] }>(`/scheduled/runs${query({ taskId })}`),

  /* 产物（控制面 5.3 presigned artifacts，经 BFF 代理） */
  artifacts: (params: { limit?: number; cursor?: string } = {}) =>
    call<ArtifactListResponse>(`/artifacts${query(params)}`),
  artifact: (id: string) =>
    call<{ artifact: ArtifactDto; ref: unknown }>(`/artifacts/${encodeURIComponent(id)}`),
  uploadArtifact: (file: File) => uploadArtifact(file),
  downloadArtifact: (id: string) => downloadArtifact(id),
  deleteArtifact: (id: string) => call<void>(`/artifacts/${encodeURIComponent(id)}`, { method: 'DELETE' }),

  /* 本地技能目录 */
  skills: (params: { tab?: string; category?: string; q?: string; limit?: number; cursor?: string } = {}) =>
    call<SkillListResponse>(`/skills${query(params)}`),
  skillCategories: () => call<{ items: string[] }>('/skills/categories'),
  createSkill: (body: { name: string; description: string; tags?: string[]; icon?: string }) =>
    call<{ skill: SkillDto }>('/skills', json(body)),
  patchSkill: (id: string, body: Record<string, unknown>) =>
    call<{ skill: SkillDto }>(`/skills/${encodeURIComponent(id)}`, patch(body)),
  deleteSkill: (id: string) => call<void>(`/skills/${encodeURIComponent(id)}`, { method: 'DELETE' }),

  /* 提问模板 */
  templates: (params: { tab?: string; q?: string } = {}) =>
    call<{ items: TemplateDto[] }>(`/templates${query(params)}`),
  createTemplate: (body: { title: string; summary: string; category: string }) =>
    call<{ template: TemplateDto }>('/templates', json(body)),
  patchTemplate: (id: string, body: Record<string, unknown>) =>
    call<{ template: TemplateDto }>(`/templates/${id}`, patch(body)),
  deleteTemplate: (id: string) => call<void>(`/templates/${id}`, { method: 'DELETE' }),
  useTemplate: (id: string) => call<{ template: TemplateDto }>(`/templates/${id}/use`, { method: 'POST' }),
};
