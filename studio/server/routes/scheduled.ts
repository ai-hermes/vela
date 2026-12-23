import type { IncomingMessage, ServerResponse } from 'node:http';
import { randomUUID } from 'node:crypto';
import {
  HttpError,
  idParam,
  optionalString,
  pick,
  readJson,
  requireString,
  sendJson,
  sendNoContent,
} from '../http.ts';
import { describeCron, isValidCron, nextRun } from '../cron.ts';
import { getRun, getTask, reconcileRunStatuses, triggerRun, type RunRow, type TaskRow } from '../runs.ts';
import { claimAggregate, ownsAggregate } from '../ownership.ts';
import { assertAggregateId, isOwnedBy, iso, type RouteContext } from '../route-context.ts';

const TASK_FIELDS = ['name', 'agentId', 'agentName', 'cron', 'prompt', 'aggregateId', 'status'] as const;

function taskDto(row: TaskRow, now: Date) {
  const status =
    row.status === 'paused'
      ? 'paused'
      : row.last_run_status === 'failed'
        ? 'failed'
        : row.last_run_status === 'queued'
          ? 'running'
          : 'success';

  let nextRunAt: string | null = null;
  if (row.status === 'active') {
    try {
      nextRunAt = nextRun(row.cron, now)?.toISOString() ?? null;
    } catch {
      nextRunAt = null;
    }
  }

  return {
    id: row.id,
    name: row.name,
    agentId: row.agent_id,
    agent: row.agent_name,
    cron: row.cron,
    cronLabel: safeDescribe(row.cron),
    prompt: row.prompt,
    aggregateId: row.aggregate_id,
    enabled: row.status === 'active',
    status,
    lastRunAt: iso(row.last_run_at),
    nextRunAt,
    createdAt: iso(row.created_at),
    updatedAt: iso(row.updated_at),
  };
}

function safeDescribe(cron: string): string {
  try {
    return describeCron(cron);
  } catch {
    return cron;
  }
}

function runDto(row: RunRow) {
  return {
    id: row.id,
    taskId: row.task_id,
    taskName: row.task_name,
    startedAt: iso(row.started_at),
    finishedAt: iso(row.finished_at),
    status: row.status,
    summary: row.summary,
    requestId: row.request_id,
    aggregateId: row.aggregate_id,
  };
}

export async function scheduledRoutes(
  ctx: RouteContext,
  req: IncomingMessage,
  res: ServerResponse,
  url: URL,
  rest: string[],
): Promise<void> {
  const [head, rawId, action] = rest;

  if (head === 'templates' && !rawId) {
    if (req.method !== 'GET') throw new HttpError(405, 'method not allowed');
    sendJson(res, 200, { items: [] });
    return;
  }

  if (head === 'runs' && !rawId) {
    if (req.method !== 'GET') throw new HttpError(405, 'method not allowed');
    const taskId = url.searchParams.get('taskId');
    const limit = Math.min(Math.max(Number(url.searchParams.get('limit') ?? 50) || 50, 1), 200);
    // 读取前有界同步 queued run 的 Vela 状态（手动/调度触发的 run 都受益）。
    try {
      await reconcileRunStatuses(ctx.vela, ctx.db, {
        limit: 10,
        taskId: taskId ?? undefined,
        ownerSubject: ctx.ownerSubject,
        cookie: ctx.cookie,
        csrfToken: ctx.csrfToken,
      });
    } catch (error) {
      console.error('[scheduled] reconcile runs', error);
    }
    const params: unknown[] = [];
    const where: string[] = [];
    // OIDC 模式：运行记录继承所属任务的主人（跨用户不可见）。
    // ownerSubject 恒为第一个占位参数（$1），JOIN 里不能用命名参数。
    const ownerJoin = ctx.ownerSubject
      ? 'JOIN scheduled_tasks t ON t.id = scheduled_runs.task_id AND t.owner_subject = $1'
      : '';
    if (ctx.ownerSubject) params.push(ctx.ownerSubject);
    if (taskId) {
      params.push(taskId);
      where.push(`scheduled_runs.task_id = $${params.length}`);
    }
    params.push(limit);
    const rows = await ctx.db.query<RunRow>(
      `SELECT scheduled_runs.id, scheduled_runs.task_id, scheduled_runs.task_name, scheduled_runs.started_at,
              scheduled_runs.finished_at, scheduled_runs.status, scheduled_runs.summary, scheduled_runs.request_id,
              scheduled_runs.aggregate_id
       FROM scheduled_runs ${ownerJoin}
       ${where.length ? `WHERE ${where.join(' AND ')}` : ''}
       ORDER BY scheduled_runs.started_at DESC LIMIT $${params.length}`,
      params,
    );
    sendJson(res, 200, { items: rows.map(runDto) });
    return;
  }

  if (head !== 'tasks') throw new HttpError(404, 'not found');

  /* ---- 集合 ---- */
  if (!rawId) {
    if (req.method === 'GET') {
      const q = url.searchParams.get('q')?.trim();
      const agentId = url.searchParams.get('agentId');
      const status = url.searchParams.get('status');
      const where: string[] = [];
      const params: unknown[] = [];
      if (q) {
        params.push(`%${q}%`);
        where.push(`name ILIKE $${params.length}`);
      }
      if (agentId) {
        params.push(agentId);
        where.push(`agent_id = $${params.length}`);
      }
      if (status === 'active' || status === 'paused') {
        params.push(status);
        where.push(`status = $${params.length}`);
      }
      if (ctx.ownerSubject) {
        params.push(ctx.ownerSubject);
        where.push(`owner_subject = $${params.length}`);
      }
      const rows = await ctx.db.query<TaskRow>(
        `SELECT * FROM scheduled_tasks ${where.length ? `WHERE ${where.join(' AND ')}` : ''}
         ORDER BY created_at DESC`,
        params,
      );
      const now = ctx.now();
      sendJson(res, 200, { items: rows.map((row) => taskDto(row, now)) });
      return;
    }

    if (req.method === 'POST') {
      const body = pick<{
        name: string;
        agentId: string;
        agentName?: string;
        cron: string;
        prompt: string;
        aggregateId?: string;
      }>(await readJson(req), TASK_FIELDS);
      const name = requireString(body.name, 'name', 120);
      const agentId = requireString(body.agentId, 'agentId', 200);
      const cron = requireString(body.cron, 'cron', 120);
      const prompt = requireString(body.prompt, 'prompt', 64 * 1024);
      if (!isValidCron(cron)) throw new HttpError(400, 'invalid cron');
      const id = `task-${randomUUID().slice(0, 8)}`;
      let aggregateId: string;
      if (body.aggregateId !== undefined) {
        // 显式指定：OIDC 下必须属于当前用户（跨用户/未归属统一 404，不泄漏存在性，也绝不认领）。
        try {
          aggregateId = assertAggregateId(body.aggregateId);
        } catch {
          throw new HttpError(400, 'invalid aggregateId');
        }
        if (ctx.ownerSubject && !(await ownsAggregate(ctx.db, ctx.ownerSubject, aggregateId))) {
          throw new HttpError(404, 'not found');
        }
      } else {
        // 默认生成：OIDC 下原子登记归属，任务 owner 才能看到自己任务的运行结果。
        aggregateId = assertAggregateId(`scheduled-${id}`);
        if (
          ctx.ownerSubject &&
          !(await claimAggregate(ctx.db, ctx.ownerSubject, { aggregateId, agentId, title: name }))
        ) {
          throw new HttpError(409, 'could not allocate aggregateId');
        }
      }
      const row = await ctx.db.one<TaskRow>(
        `INSERT INTO scheduled_tasks (id, name, agent_id, agent_name, cron, prompt, aggregate_id, status, owner_subject)
         VALUES ($1, $2, $3, $4, $5, $6, $7, 'active', $8)
         RETURNING *`,
        [id, name, agentId, optionalString(body.agentName, 'agentName', 120) ?? '', cron, prompt, aggregateId, ctx.ownerSubject ?? null],
      );
      sendJson(res, 201, { task: taskDto(row!, ctx.now()) });
      return;
    }

    throw new HttpError(405, 'method not allowed');
  }

  /* ---- 单个任务 ---- */
  const id = idParam(rawId);
  const task = await getTask(ctx.db, id);
  if (!task) throw new HttpError(404, 'not found');
  if (!isOwnedBy(ctx, (task as TaskRow & { owner_subject?: string | null }).owner_subject)) {
    throw new HttpError(404, 'not found');
  }

  if (action === 'run') {
    if (req.method !== 'POST') throw new HttpError(405, 'method not allowed');
    const result = await triggerRun(ctx.vela, ctx.db, task, {
      cookie: ctx.cookie,
      csrfToken: ctx.csrfToken,
    });
    if (!result.run) throw new HttpError(409, 'run already claimed');
    sendJson(res, 202, { run: runDto(result.run), request: result.request ?? null, error: result.error ?? null });
    return;
  }

  if (action) throw new HttpError(404, 'not found');

  if (req.method === 'GET') {
    try {
      await reconcileRunStatuses(ctx.vela, ctx.db, {
        limit: 10,
        taskId: id,
        cookie: ctx.cookie,
        csrfToken: ctx.csrfToken,
      });
    } catch (error) {
      console.error('[scheduled] reconcile task runs', error);
    }
    const runs = await ctx.db.query<RunRow>(
      `SELECT id, task_id, task_name, started_at, finished_at, status, summary, request_id, aggregate_id
       FROM scheduled_runs WHERE task_id = $1 ORDER BY started_at DESC LIMIT 20`,
      [id],
    );
    sendJson(res, 200, { task: taskDto(task, ctx.now()), runs: runs.map(runDto) });
    return;
  }

  if (req.method === 'PATCH') {
    const body = pick<{
      name?: string;
      agentId?: string;
      agentName?: string;
      cron?: string;
      prompt?: string;
      aggregateId?: string;
      status?: string;
    }>(await readJson(req), TASK_FIELDS);

    const sets: string[] = [];
    const params: unknown[] = [];
    const push = (column: string, value: unknown) => {
      params.push(value);
      sets.push(`${column} = $${params.length}`);
    };

    if (body.name !== undefined) push('name', requireString(body.name, 'name', 120));
    if (body.agentId !== undefined) push('agent_id', requireString(body.agentId, 'agentId', 200));
    if (body.agentName !== undefined) push('agent_name', optionalString(body.agentName, 'agentName', 120) ?? '');
    if (body.prompt !== undefined) push('prompt', requireString(body.prompt, 'prompt', 64 * 1024));
    if (body.cron !== undefined) {
      const cron = requireString(body.cron, 'cron', 120);
      if (!isValidCron(cron)) throw new HttpError(400, 'invalid cron');
      push('cron', cron);
    }
    if (body.aggregateId !== undefined) {
      let aggregateId: string;
      try {
        aggregateId = assertAggregateId(body.aggregateId);
      } catch {
        throw new HttpError(400, 'invalid aggregateId');
      }
      // OIDC 下变更后的 aggregateId 也必须属于当前用户；不许认领他人会话或绕过 owner 校验。
      if (ctx.ownerSubject && !(await ownsAggregate(ctx.db, ctx.ownerSubject, aggregateId))) {
        throw new HttpError(404, 'not found');
      }
      push('aggregate_id', aggregateId);
    }
    if (body.status !== undefined) {
      if (body.status !== 'active' && body.status !== 'paused') {
        throw new HttpError(400, 'status must be active or paused');
      }
      push('status', body.status);
    }
    if (sets.length === 0) throw new HttpError(400, 'no fields to update');

    params.push(id);
    const row = await ctx.db.one<TaskRow>(
      `UPDATE scheduled_tasks SET ${sets.join(', ')}, updated_at = now() WHERE id = $${params.length} RETURNING *`,
      params,
    );
    if (!row) throw new HttpError(404, 'not found');
    sendJson(res, 200, { task: taskDto(row, ctx.now()) });
    return;
  }

  if (req.method === 'DELETE') {
    await ctx.db.query('DELETE FROM scheduled_tasks WHERE id = $1', [id]);
    sendNoContent(res);
    return;
  }

  throw new HttpError(405, 'method not allowed');
}

// 供测试断言使用
export const __internal = { getRun };
