-- 003_scheduled_runs_dedupe：调度去重槽位。
-- scheduled_minute 是该次调度对应的 UTC 分钟（手动触发为 NULL）。
-- 部分唯一索引让多副本/并发进程用 ON CONFLICT DO NOTHING 抢占执行权：
-- 同一 task 同一分钟最多只有一条 run。

ALTER TABLE scheduled_runs ADD COLUMN IF NOT EXISTS scheduled_minute timestamptz;

CREATE UNIQUE INDEX IF NOT EXISTS scheduled_runs_minute_idx
  ON scheduled_runs (task_id, scheduled_minute)
  WHERE scheduled_minute IS NOT NULL;
