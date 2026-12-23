-- 004_request_ownership：OIDC 多用户隔离（仅 Studio，控制面仍是共享租户）。
--
-- 会话归属：OIDC 模式下每个 aggregateId 属于唯一用户（OIDC subject）。
-- 非 OIDC 单租户桥接不写这张表，行为保持不变。
CREATE TABLE IF NOT EXISTS aggregate_ownership (
  aggregate_id  text PRIMARY KEY,
  owner_subject text NOT NULL,
  agent_id      text,
  title         text NOT NULL DEFAULT '',
  request_id    text,
  created_at    timestamptz NOT NULL DEFAULT now(),
  updated_at    timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS aggregate_ownership_owner_idx
  ON aggregate_ownership (owner_subject, updated_at DESC);

-- 每用户资源：给用户自建资源加 owner_subject（可空）。
-- NULL 表示“非 OIDC 全局数据 / 共享目录”，OIDC 模式下按下面的取数规则隔离。
ALTER TABLE scheduled_tasks ADD COLUMN IF NOT EXISTS owner_subject text;
ALTER TABLE artifacts ADD COLUMN IF NOT EXISTS owner_subject text;
ALTER TABLE skills ADD COLUMN IF NOT EXISTS owner_subject text;
ALTER TABLE prompt_templates ADD COLUMN IF NOT EXISTS owner_subject text;

CREATE INDEX IF NOT EXISTS scheduled_tasks_owner_idx ON scheduled_tasks (owner_subject);
CREATE INDEX IF NOT EXISTS artifacts_owner_idx ON artifacts (owner_subject);
CREATE INDEX IF NOT EXISTS skills_owner_idx ON skills (owner_subject);
CREATE INDEX IF NOT EXISTS prompt_templates_owner_idx ON prompt_templates (owner_subject);