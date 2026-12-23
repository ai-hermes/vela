-- 005_artifact_ownership：OIDC 模式下把控制面 5.3 产物映射到 Studio 用户。
--
-- 控制面产物只按 tenant 隔离；Studio 用这张表记录「哪个 OIDC 用户拥有哪个
-- control-plane artifact id」。非 OIDC 单租户桥接不写这张表（保持 tenant 级
-- 可见）。没有映射的既存/历史产物在 OIDC 下不可见（fail closed），不会自动
-- 归属给任意用户；需要时可由运维显式播种映射。
CREATE TABLE IF NOT EXISTS artifact_ownership (
  artifact_id   text PRIMARY KEY,
  owner_subject text NOT NULL,
  created_at    timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS artifact_ownership_owner_idx
  ON artifact_ownership (owner_subject, created_at DESC);
