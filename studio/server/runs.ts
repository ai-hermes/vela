import { randomUUID } from 'node:crypto';
import type { Db } from './db.ts';
import { velaJson, type VelaContext } from './vela.ts';

export interface TaskRow {
  id: string;
  name: string;
  agent_id: string;
  agent_name: string;
  cron: string;
  prompt: string;
  aggregate_id: string;
  status: string;
  last_run_at: Date | string | null;
  last_run_status: string | null;
  created_at: Date | string;
  updated_at: Date | string;
  owner_subject?: string | null;
}

export interface RunRow {
  id: string;
  task_id: string;
  task_name: string;
  started_at: Date | string;
  finished_at: Date | string | null;
  status: string;
  summary: string;
  request_id: string | null;
  aggregate_id: string | null;
}

export interface TriggerOptions {
  /** 浏览器 cookie（有会话时用它提交，避免依赖服务端 key） */
  cookie?: string;
  csrfToken?: string;
  /** 触发时刻（调度器注入自己的时钟，便于测试与去重） */
  now?: Date;
  /**
   * 调度触发的分钟槽（UTC，实际到分钟）。写入 `scheduled_runs.scheduled_minute`，
   * 靠 `(task_id, scheduled_minute)` 唯一约束抢占执行权；并发/多副本下只有一个能插入。
   */
  scheduledMinute?: Date;
}

export interface VelaRequestRef {
  id: string;
  status: string;
}

const RUN_COLUMNS = `id, task_id, task_name, started_at, finished_at, status, summary, request_id, aggregate_id`;

export interface TriggerResult {
  /** false 表示同分钟已有其他副本抢到执行权（唯一约束冲突），本次不提交 */
  claimed: boolean;
  run: RunRow | null;
  request?: VelaRequestRef;
  error?: string;
}

/** 把时刻对齐到 UTC 分钟（去重槽位） */
export function utcMinuteStart(date: Date): Date {
  return new Date(
    Date.UTC(
      date.getUTCFullYear(),
      date.getUTCMonth(),
      date.getUTCDate(),
      date.getUTCHours(),
      date.getUTCMinutes(),
    ),
  );
}

/**
 * 触发一次运行：写 run 记录，并尽量把 prompt 提交给 Vela 控制面。
 * 没有可用凭据时记为 skipped（不假装成功）。
 * 带 `scheduledMinute` 时用 `ON CONFLICT DO NOTHING` 抢占，返回 `claimed: false` 表示同分钟已执行。
 */
export async function triggerRun(
  ctx: VelaContext,
  db: Db,
  task: TaskRow,
  options: TriggerOptions = {},
): Promise<TriggerResult> {
  const runId = randomUUID();
  const startedAt = options.now ?? new Date();
  const scheduledMinute = options.scheduledMinute ? utcMinuteStart(options.scheduledMinute) : null;

  const inserted = await db.one<{ id: string }>(
    `INSERT INTO scheduled_runs (id, task_id, task_name, started_at, status, summary, aggregate_id, scheduled_minute)
     VALUES ($1, $2, $3, $4, 'queued', '', $5, $6)
     ON CONFLICT (task_id, scheduled_minute) WHERE scheduled_minute IS NOT NULL DO NOTHING
     RETURNING id`,
    [runId, task.id, task.name, startedAt.toISOString(), task.aggregate_id, scheduledMinute],
  );
  if (!inserted) return { claimed: false, run: null };

  const finish = async (status: string, summary: string, requestId: string | null) => {
    await db.transaction(async (client) => {
      await client.query(
        `UPDATE scheduled_runs SET status = $1, summary = $2, request_id = $3, finished_at = now() WHERE id = $4`,
        [status, summary, requestId, runId],
      );
      await client.query(
        `UPDATE scheduled_tasks SET last_run_at = $1, last_run_status = $2, updated_at = now() WHERE id = $3`,
        [startedAt.toISOString(), status, task.id],
      );
    });
  };

  if (!ctx.key && !options.cookie) {
    await finish('skipped', '未配置 VELA_TENANT_KEY，且请求没有 tenant 会话，未提交', null);
    return { claimed: true, run: (await getRun(db, runId))!, error: 'no credentials' };
  }

  try {
    const result = await velaJson<{ request: VelaRequestRef; created: boolean }>(ctx, {
      method: 'POST',
      path: `/v1/agents/${encodeURIComponent(task.agent_id)}/requests`,
      cookie: options.cookie,
      csrfToken: options.csrfToken,
      body: {
        prompt: task.prompt,
        aggregateId: task.aggregate_id,
        requestId: `run-${runId}`,
      },
    });

    if (!result.ok || !result.data?.request) {
      const message = result.error ?? `HTTP ${result.status}`;
      await finish('failed', `提交失败：${message}`, null);
      return { claimed: true, run: (await getRun(db, runId))!, error: message };
    }

    await finish(
      'queued',
      `已提交到 Vela（request ${result.data.request.id.slice(0, 8)}）`,
      result.data.request.id,
    );
    return { claimed: true, run: (await getRun(db, runId))!, request: result.data.request };
  } catch (error) {
    const message = error instanceof Error ? error.message : String(error);
    await finish('failed', `提交异常：${message}`, null);
    return { claimed: true, run: (await getRun(db, runId))!, error: message };
  }
}

export async function getRun(db: Db, id: string): Promise<RunRow | null> {
  return db.one<RunRow>(`SELECT ${RUN_COLUMNS} FROM scheduled_runs WHERE id = $1`, [id]);
}

export async function getTask(db: Db, id: string): Promise<TaskRow | null> {
  return db.one<TaskRow>('SELECT * FROM scheduled_tasks WHERE id = $1', [id]);
}
