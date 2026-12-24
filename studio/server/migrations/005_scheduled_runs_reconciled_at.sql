-- 005_scheduled_runs_reconciled_at：queued run 状态回写的轮转标记。
-- reconciled_at 记录最近一次向控制面查询该 run 状态的时间（含等待中、错误或 404）。
-- 有界批次按 reconciled_at（NULLS FIRST）再按 started_at 取最久未检查的 run，
-- 避免旧的 waiting / 404 run 永远占住批次，饿死新排队的 run。
ALTER TABLE scheduled_runs ADD COLUMN IF NOT EXISTS reconciled_at timestamptz;

CREATE INDEX IF NOT EXISTS scheduled_runs_reconcile_idx
  ON scheduled_runs (reconciled_at ASC NULLS FIRST, started_at ASC)
  WHERE status = 'queued' AND request_id IS NOT NULL;
