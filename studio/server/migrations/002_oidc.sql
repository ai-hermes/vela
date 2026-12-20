-- Studio browser authentication. No provider tokens are persisted.
CREATE TABLE IF NOT EXISTS oidc_login_flows (
  state text PRIMARY KEY,
  binding_hash text NOT NULL,
  verifier text NOT NULL,
  nonce text NOT NULL,
  expires_at timestamptz NOT NULL
);
CREATE TABLE IF NOT EXISTS oidc_sessions (
  token_hash text PRIMARY KEY,
  subject text NOT NULL,
  issuer text NOT NULL,
  display_name text NOT NULL,
  email text,
  tenant_id text NOT NULL,
  csrf_token text NOT NULL,
  expires_at timestamptz NOT NULL,
  created_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS oidc_sessions_expiry_idx ON oidc_sessions(expires_at);
CREATE INDEX IF NOT EXISTS oidc_flows_expiry_idx ON oidc_login_flows(expires_at);
