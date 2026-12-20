-- 001_init：Vela Studio 后端（BFF）的初始表结构。
-- 依赖迁移执行时已设置的 search_path（<schema>, public）。

CREATE TABLE IF NOT EXISTS scheduled_tasks (
  id            text PRIMARY KEY,
  name          text NOT NULL,
  agent_id      text NOT NULL,
  agent_name    text NOT NULL DEFAULT '',
  cron          text NOT NULL,
  prompt        text NOT NULL,
  aggregate_id  text NOT NULL,
  status        text NOT NULL DEFAULT 'active' CHECK (status IN ('active', 'paused')),
  last_run_at   timestamptz,
  last_run_status text,
  created_at    timestamptz NOT NULL DEFAULT now(),
  updated_at    timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS scheduled_tasks_status_idx ON scheduled_tasks (status);

CREATE TABLE IF NOT EXISTS scheduled_runs (
  id            text PRIMARY KEY,
  task_id       text NOT NULL REFERENCES scheduled_tasks (id) ON DELETE CASCADE,
  task_name     text NOT NULL,
  started_at    timestamptz NOT NULL DEFAULT now(),
  finished_at   timestamptz,
  status        text NOT NULL CHECK (status IN ('queued', 'success', 'failed', 'skipped')),
  summary       text NOT NULL DEFAULT '',
  request_id    text,
  aggregate_id  text
);
CREATE INDEX IF NOT EXISTS scheduled_runs_task_idx ON scheduled_runs (task_id, started_at DESC);
CREATE INDEX IF NOT EXISTS scheduled_runs_started_idx ON scheduled_runs (started_at DESC);

CREATE TABLE IF NOT EXISTS artifacts (
  id            text PRIMARY KEY,
  name          text NOT NULL,
  kind          text NOT NULL CHECK (kind IN ('table', 'chart', 'report', 'file')),
  session       text NOT NULL DEFAULT '',
  agent_id      text,
  size          text NOT NULL DEFAULT '',
  favorite      boolean NOT NULL DEFAULT false,
  archived      boolean NOT NULL DEFAULT false,
  source        text NOT NULL DEFAULT 'manual' CHECK (source IN ('manual', 'vela')),
  source_id     text,
  created_at    timestamptz NOT NULL DEFAULT now(),
  updated_at    timestamptz NOT NULL DEFAULT now()
);
CREATE UNIQUE INDEX IF NOT EXISTS artifacts_source_idx
  ON artifacts (source, source_id) WHERE source_id IS NOT NULL;
CREATE INDEX IF NOT EXISTS artifacts_updated_idx ON artifacts (updated_at DESC);

CREATE TABLE IF NOT EXISTS skills (
  id            text PRIMARY KEY,
  name          text NOT NULL,
  description   text NOT NULL,
  tags          jsonb NOT NULL DEFAULT '[]'::jsonb,
  icon          text NOT NULL DEFAULT 'sparkles',
  installs      bigint NOT NULL DEFAULT 0,
  official      boolean NOT NULL DEFAULT false,
  featured      boolean NOT NULL DEFAULT false,
  mine          boolean NOT NULL DEFAULT false,
  is_new        boolean NOT NULL DEFAULT false,
  verified      boolean NOT NULL DEFAULT false,
  created_at    timestamptz NOT NULL DEFAULT now(),
  updated_at    timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS skills_installs_idx ON skills (installs DESC);

CREATE TABLE IF NOT EXISTS prompt_templates (
  id            text PRIMARY KEY,
  title         text NOT NULL,
  summary       text NOT NULL,
  category      text NOT NULL,
  uses          bigint NOT NULL DEFAULT 0,
  author        text NOT NULL DEFAULT 'Vela',
  favorited     boolean NOT NULL DEFAULT false,
  mine          boolean NOT NULL DEFAULT false,
  featured      boolean NOT NULL DEFAULT false,
  created_at    timestamptz NOT NULL DEFAULT now(),
  updated_at    timestamptz NOT NULL DEFAULT now()
);
