/**
 * Vela Studio 后端（BFF）的类型化客户端：/api/studio/*
 * 后端不可用时前端自动回落到演示数据，所以这里所有调用都允许失败。
 */

const BASE = '/api/studio';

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

export interface ArtifactDto {
  id: string;
  name: string;
  kind: 'table' | 'chart' | 'report' | 'file';
  session: string;
  agentId: string | null;
  size: string;
  favorite: boolean;
  archived: boolean;
  source: 'manual' | 'vela';
  sourceId: string | null;
  createdAt: string | null;
  updatedAt: string | null;
}

export interface SkillDto {
  id: string;
  name: string;
  description: string;
  tags: string[];
  icon: string;
  installs: number;
  installsLabel: string;
  official: boolean;
  featured: boolean;
  mine: boolean;
  isNew: boolean;
  verified: boolean;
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
  featured: boolean;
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
  const headers = new Headers(init.headers);
  headers.set('Accept', 'application/json');
  if (init.body !== undefined) headers.set('Content-Type', 'application/json');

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

  /* 产物 */
  artifacts: (params: { tab?: string; kind?: string; agentId?: string; q?: string; sort?: string; limit?: number; offset?: number } = {}) =>
    call<{ items: ArtifactDto[]; total: number; limit: number; offset: number }>(`/artifacts${query(params)}`),
  createArtifact: (body: { name: string; kind: ArtifactDto['kind']; session?: string; size?: string }) =>
    call<{ artifact: ArtifactDto }>('/artifacts', json(body)),
  patchArtifact: (id: string, body: Record<string, unknown>) =>
    call<{ artifact: ArtifactDto }>(`/artifacts/${id}`, patch(body)),
  deleteArtifact: (id: string) => call<void>(`/artifacts/${id}`, { method: 'DELETE' }),
  syncArtifacts: (limit = 50) => call<{ created: number; updated: number }>('/artifacts/sync', json({ limit })),

  /* 技能 */
  skills: (params: { tab?: string; category?: string; q?: string; limit?: number; cursor?: string } = {}) =>
    call<SkillListResponse>(`/skills${query(params)}`),
  recommendedSkills: () => call<{ items: SkillDto[] }>('/skills/recommended'),
  skillCategories: () => call<{ items: string[] }>('/skills/categories'),
  createSkill: (body: { name: string; description: string; tags?: string[]; icon?: string }) =>
    call<{ skill: SkillDto }>('/skills', json(body)),
  patchSkill: (id: string, body: Record<string, unknown>) =>
    call<{ skill: SkillDto }>(`/skills/${id}`, patch(body)),
  deleteSkill: (id: string) => call<void>(`/skills/${id}`, { method: 'DELETE' }),
  installSkill: (id: string) => call<{ skill: SkillDto }>(`/skills/${id}/install`, { method: 'POST' }),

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
