import { cronMatches, parseCron } from './cron.ts';
import { triggerRun, type TaskRow } from './runs.ts';
import type { Db } from './db.ts';
import type { VelaContext } from './vela.ts';

export interface SchedulerOptions {
  intervalMs?: number;
  now?: () => Date;
}

export interface Scheduler {
  stop: () => void;
  /** 手动触发一轮（测试用） */
  tick: () => Promise<void>;
}

/**
 * 进程内调度器：每 30s 检查一次，cron 命中且本分钟还没跑过的任务会触发一次运行。
 * 触发只提交 prompt 给 Vela（需要 VELA_TENANT_KEY），不做任何「假装成功」。
 */
export function startScheduler(db: Db, vela: VelaContext, options: SchedulerOptions = {}): Scheduler {
  const intervalMs = options.intervalMs ?? 30_000;
  const now = options.now ?? (() => new Date());
  let lastMinute = '';
  let running = false;

  const tick = async (): Promise<void> => {
    if (running) return;
    running = true;
    try {
      const current = now();
      const minuteKey = [
        current.getFullYear(),
        current.getMonth(),
        current.getDate(),
        current.getHours(),
        current.getMinutes(),
      ].join('-');
      if (minuteKey === lastMinute) return;
      lastMinute = minuteKey;

      const tasks = await db.query<TaskRow>("SELECT * FROM scheduled_tasks WHERE status = 'active'");
      const minuteStart = new Date(current);
      minuteStart.setSeconds(0, 0);

      for (const task of tasks) {
        let matches = false;
        try {
          matches = cronMatches(parseCron(task.cron), current);
        } catch {
          matches = false;
        }
        if (!matches) continue;

        const existing = await db.one<{ id: string }>(
          'SELECT id FROM scheduled_runs WHERE task_id = $1 AND started_at >= $2 LIMIT 1',
          [task.id, minuteStart.toISOString()],
        );
        if (existing) continue;

        await triggerRun(vela, db, task, { now: current });
      }
    } catch (error) {
      console.error('[scheduler]', error);
    } finally {
      running = false;
    }
  };

  const timer = setInterval(() => {
    void tick();
  }, intervalMs);
  timer.unref?.();

  return {
    stop: () => clearInterval(timer),
    tick,
  };
}
