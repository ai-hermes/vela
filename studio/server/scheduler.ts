import { cronMatches, parseCron } from './cron.ts';
import { reconcileRunStatuses, triggerRun, utcMinuteStart, type TaskRow } from './runs.ts';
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
      // 每个 tick 都做一轮有界的 queued run 状态回写（即使本分钟已触发过任务）。
      try {
        await reconcileRunStatuses(vela, db, { limit: 20 });
      } catch (error) {
        console.error('[scheduler] reconcile', error);
      }

      const current = now();
      // 统一按 UTC 计算分钟槽位：容器时区不同也不会漂移。
      const minuteStart = utcMinuteStart(current);
      const minuteKey = minuteStart.toISOString();
      if (minuteKey === lastMinute) return;

      const tasks = await db.query<TaskRow>("SELECT * FROM scheduled_tasks WHERE status = 'active'");

      for (const task of tasks) {
        let matches = false;
        try {
          matches = cronMatches(parseCron(task.cron), current);
        } catch {
          matches = false;
        }
        if (!matches) continue;

        // 靠 (task_id, scheduled_minute) 唯一约束抢占：多副本/并发时只有一个提交。
        await triggerRun(vela, db, task, { now: current, scheduledMinute: minuteStart });
      }

      // 查询与触发都成功结束才标记本分钟已处理；查询/触发抛错时保持 lastMinute 不变，
      // 同一分钟的下一次 tick 会补跑（已抢到的任务靠唯一约束不会重复提交）。
      lastMinute = minuteKey;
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
