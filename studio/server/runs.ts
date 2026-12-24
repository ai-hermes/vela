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

export interface ReconcileRunsOptions {
  /** 单次最多检查多少条 queued run（有界） */
  limit?: number;
  taskId?: string;
  /** OIDC 模式：只同步属于该用户的 run */
  ownerSubject?: string;
  /** 非 OIDC 无服务端 key 时，用浏览器 cookie 读取控制面 */
  cookie?: string;
  csrfToken?: string;
}

export interface ReconcileRunsResult {
  checked: number;
  updated: number;
}

interface VelaRequestStatus {
  id?: string;
  status?: string;
  answer?: { text?: string };
  failure?: { kind?: string; reason?: string };
  lastError?: string;
}

export interface RunStatusUpdate {
  status: 'success' | 'failed' | 'skipped';
  summary: string;
}

function truncateSummary(value: string, max = 200): string {
  const normalized = value.replace(/\s+/g, ' ').trim();
  if (normalized.length <= max) return normalized;
  return `${normalized.slice(0, max)}…`;
}

/** 控制面请求终态 → 本地 run 状态与摘要；非终态返回 null（保持 queued）。 */
export function mapVelaRequestToRun(request: VelaRequestStatus): RunStatusUpdate | null {
  if (request.status === 'completed') {
    const text = typeof request.answer?.text === 'string' ? request.answer.text.trim() : '';
    return {
      status: 'success',
      summary: text ? `完成：${truncateSummary(text)}` : '已完成（无文本回答）',
    };
  }
  if (request.status === 'failed') {
    const kind = typeof request.failure?.kind === 'string' ? request.failure.kind : '';
    const reason = typeof request.failure?.reason === 'string' ? request.failure.reason : '';
    const lastError = typeof request.lastError === 'string' ? request.lastError.trim() : '';
    const detail = [kind, reason, lastError].filter(Boolean).join(' · ');
    return {
      status: 'failed',
      summary: detail ? `失败：${truncateSummary(detail)}` : '执行失败',
    };
  }
  if (request.status === 'skipped') {
    return { status: 'skipped', summary: '请求已跳过' };
  }
  return null;
}

/**
 * 轮询控制面请求状态，把 queued 的 scheduled_runs 回写为终态。
 * - 只选择 `status='queued' AND request_id IS NOT NULL` 的 run（有界批次）；
 * - 按 reconciled_at（最久未检查优先，NULL 最先）轮转，避免旧 waiting/404 占满批次；
 * - 每次检查（含非终态/错误）都刷新 reconciled_at，404 直接记为 failed；
 * - UPDATE 带 `status='queued'` 条件，避免覆盖已经终态的行；
 * - 只有该 run 是任务最近一次运行时才更新 task.last_run_status。
 */
export async function reconcileRunStatuses(
  vela: VelaContext,
  db: Db,
  options: ReconcileRunsOptions = {},
): Promise<ReconcileRunsResult> {
  const limit = Math.min(Math.max(Math.trunc(options.limit ?? 20) || 20, 1), 50);
  const params: unknown[] = [];
  const where: string[] = ["scheduled_runs.status = 'queued'", 'scheduled_runs.request_id IS NOT NULL'];
  let ownerJoin = '';
  if (options.ownerSubject) {
    params.push(options.ownerSubject);
    ownerJoin = `JOIN scheduled_tasks t ON t.id = scheduled_runs.task_id AND t.owner_subject = $${params.length}`;
  }
  if (options.taskId) {
    params.push(options.taskId);
    where.push(`scheduled_runs.task_id = $${params.length}`);
  }
  params.push(limit);

  const rows = await db.query<{
    id: string;
    task_id: string;
    request_id: string;
    started_at: Date | string;
  }>(
    `SELECT scheduled_runs.id, scheduled_runs.task_id, scheduled_runs.request_id, scheduled_runs.started_at
     FROM scheduled_runs ${ownerJoin}
     WHERE ${where.join(' AND ')}
     ORDER BY scheduled_runs.reconciled_at ASC NULLS FIRST, scheduled_runs.started_at ASC
     LIMIT $${params.length}`,
    params,
  );

  let updated = 0;
  await Promise.all(
    rows.map(async (row) => {
      let next: RunStatusUpdate | null = null;
      try {
        const result = await velaJson<{ request?: VelaRequestStatus }>(vela, {
          path: `/v1/requests/${encodeURIComponent(row.request_id)}`,
          cookie: options.cookie,
          csrfToken: options.csrfToken,
        });
        if (!result.ok) {
          if (result.status === 404) {
            next = {
              status: 'failed',
              summary: '失败：控制面未找到请求（404）',
            };
          }
        } else if (result.data?.request) {
          next = mapVelaRequestToRun(result.data.request);
        }
      } catch {
        // 控制面/网络异常不阻塞调度器；刷新 reconciled_at 让下一轮轮到其它 run。
      }

      try {
        if (next) {
          const changed = await db.transaction(async (client) => {
            const updatedRow = await client.query(
              `UPDATE scheduled_runs
               SET status = $1, summary = $2, finished_at = now(), reconciled_at = clock_timestamp()
               WHERE id = $3 AND status = 'queued'
               RETURNING id, task_id, started_at`,
              [next!.status, next!.summary, row.id],
            );
            const applied = (updatedRow.rows[0] ?? null) as
              | { id: string; task_id: string; started_at: Date | string }
              | null;
            if (!applied) return false;
            await client.query(
              `UPDATE scheduled_tasks
               SET last_run_status = $1, updated_at = now()
               WHERE id = $2 AND (last_run_at IS NULL OR last_run_at <= $3)`,
              [next!.status, applied.task_id, applied.started_at],
            );
            return true;
          });
          if (changed) updated += 1;
          return;
        }
        await db.query(
          `UPDATE scheduled_runs SET reconciled_at = clock_timestamp() WHERE id = $1 AND status = 'queued'`,
          [row.id],
        );
      } catch {
        // 数据库瞬时异常不阻塞其它 run；下一轮继续重试。
      }
    }),
  );

  return { checked: rows.length, updated };
}

export async function getRun(db: Db, id: string): Promise<RunRow | null> {
  return db.one<RunRow>(`SELECT ${RUN_COLUMNS} FROM scheduled_runs WHERE id = $1`, [id]);
}

export async function getTask(db: Db, id: string): Promise<TaskRow | null> {
  return db.one<TaskRow>('SELECT * FROM scheduled_tasks WHERE id = $1', [id]);
}
