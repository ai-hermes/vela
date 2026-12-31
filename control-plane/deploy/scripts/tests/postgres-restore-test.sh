#!/usr/bin/env bash
# Backup/restore round trip with PostgreSQL and a kubectl shim limited to the test container.
set -euo pipefail

SCRIPTS="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
work="$(mktemp -d)"
export TEST_PG=""
trap 'if [[ -n "$TEST_PG" ]]; then docker stop "$TEST_PG" >/dev/null; fi; rm -r "$work"' EXIT
TEST_PG="$(docker run --rm -d -e POSTGRES_USER=vela -e POSTGRES_HOST_AUTH_METHOD=trust \
  "${VELA_TEST_POSTGRES_IMAGE:-postgres:17-bookworm}")"
for attempt in {1..30}; do
  if docker exec "$TEST_PG" pg_isready -q -h 127.0.0.1 -U vela; then break; fi
  sleep 1
done

cat > "$work/kubectl" <<'SH'
#!/usr/bin/env bash
set -eu
shift 4 # --context CTX -n NS
case "$1" in
  get)
    if [[ "$*" == *"app=postgres"* ]]; then echo postgres-0; fi
    ;;
  exec)
    shift
    stdin=0
    if [[ "$1" == "-i" ]]; then stdin=1; fi
    while [[ "$1" != "--" ]]; do shift; done
    shift
    if (( stdin )); then exec docker exec -i "$TEST_PG" "$@"; fi
    exec docker exec "$TEST_PG" "$@"
    ;;
  *) exit 99 ;;
esac
SH
chmod +x "$work/kubectl"
export PATH="$work:$PATH"

psql_test() {
  docker exec -i "$TEST_PG" psql -XqAt -v ON_ERROR_STOP=1 -U vela -d vela "$@"
}
psql_test <<'SQL'
CREATE ROLE vela_control_migrate LOGIN;
CREATE ROLE vela_control_runtime NOLOGIN;
CREATE ROLE "ops TO ""auditors""" NOLOGIN;
CREATE ROLE policy_readers NOLOGIN;
GRANT CREATE ON DATABASE vela TO vela_control_migrate;
SET ROLE vela_control_migrate;
CREATE SCHEMA vela;
CREATE TABLE vela.schema_migrations (version integer);
INSERT INTO vela.schema_migrations VALUES (40);
CREATE TABLE vela.agents (id integer);
CREATE TABLE vela.agent_requests (id integer);
CREATE POLICY request_reader ON vela.agent_requests TO vela_control_runtime, policy_readers USING (true);
GRANT USAGE ON SCHEMA vela TO vela_control_runtime;
GRANT SELECT, INSERT ON vela.agents TO vela_control_runtime;
ALTER DEFAULT PRIVILEGES IN SCHEMA vela GRANT SELECT ON TABLES TO vela_control_runtime;
ALTER DEFAULT PRIVILEGES IN SCHEMA vela GRANT SELECT ON TABLES TO "ops TO ""auditors""";
CREATE FUNCTION vela.claim_audit_event() RETURNS integer LANGUAGE sql SECURITY DEFINER AS 'SELECT 1';
REVOKE EXECUTE ON FUNCTION vela.claim_audit_event() FROM PUBLIC;
GRANT EXECUTE ON FUNCTION vela.claim_audit_event() TO vela_control_runtime;
SQL

docker exec "$TEST_PG" pg_dump -U vela -d vela -Fc --no-privileges > "$work/legacy.dump"
bash "$SCRIPTS/restore-postgres.sh" --drill "$work/legacy.dump"

psql_test <<'SQL'
CREATE ROLE vela_control_app LOGIN IN ROLE vela_control_runtime;
GRANT CONNECT ON DATABASE vela TO vela_control_app;
REVOKE CONNECT ON DATABASE vela FROM PUBLIC;
SQL
psql_test -c "UPDATE vela.schema_migrations SET version = 41;"
docker exec "$TEST_PG" pg_dump -U vela -d vela -Fc --no-privileges > "$work/without-acls.dump"
if bash "$SCRIPTS/restore-postgres.sh" --live "$work/without-acls.dump" --yes >"$work/rejected.log" 2>&1; then
  echo "ACL-less restore unexpectedly succeeded" >&2
  exit 1
fi
grep -q "restored schema lacks USAGE" "$work/rejected.log" || { cat "$work/rejected.log" >&2; exit 1; }
[[ "$(psql_test -c "SELECT count(*) FROM pg_database WHERE datname LIKE 'vela_pre_restore_%';")" == 0 ]]

bash "$SCRIPTS/backup-postgres.sh" --dir "$work/backups"
archives=("$work"/backups/*.dump)

psql_test <<'SQL'
ALTER ROLE vela_control_migrate RENAME TO saved_migrate;
ALTER ROLE vela_control_runtime RENAME TO saved_runtime;
ALTER ROLE "ops TO ""auditors""" RENAME TO saved_auditors;
ALTER ROLE policy_readers RENAME TO saved_policy_readers;
SQL
if bash "$SCRIPTS/restore-postgres.sh" --live "${archives[0]}" --yes >"$work/missing-roles.log" 2>&1; then
  echo "Restore with missing archive roles unexpectedly succeeded" >&2
  exit 1
fi
grep -Fxq "ERROR: required archive roles missing from target PostgreSQL cluster:" "$work/missing-roles.log"
while IFS= read -r role; do
  grep -Fxq "$role" "$work/missing-roles.log" || { cat "$work/missing-roles.log" >&2; exit 1; }
done <<'ROLES'
vela_control_migrate
vela_control_runtime
ops TO "auditors"
policy_readers
ROLES
if grep -q "live restore: staging archive" "$work/missing-roles.log"; then
  cat "$work/missing-roles.log" >&2
  exit 1
fi
psql_test <<'SQL'
ALTER ROLE saved_migrate RENAME TO vela_control_migrate;
ALTER ROLE saved_runtime RENAME TO vela_control_runtime;
ALTER ROLE saved_auditors RENAME TO "ops TO ""auditors""";
ALTER ROLE saved_policy_readers RENAME TO policy_readers;
ALTER ROLE vela_control_app RENAME TO saved_app;
SQL
if bash "$SCRIPTS/restore-postgres.sh" --live "${archives[0]}" --yes >"$work/missing-app.log" 2>&1; then
  echo "v41 restore with missing application login unexpectedly succeeded" >&2
  exit 1
fi
grep -q "requires the login role vela_control_app" "$work/missing-app.log" \
  || { cat "$work/missing-app.log" >&2; exit 1; }
[[ "$(psql_test -c "SELECT count(*) FROM pg_database WHERE datname ~ '^vela_(pre_restore|restore)_';")" == 0 ]]
psql_test -c "ALTER ROLE saved_app RENAME TO vela_control_app;"

bash "$SCRIPTS/restore-postgres.sh" --drill "${archives[0]}"
bash "$SCRIPTS/restore-postgres.sh" --live "${archives[0]}" --yes
[[ "$(psql_test -c "SELECT count(*) FROM pg_database d, aclexplode(d.datacl) acl
                    WHERE d.datname = 'vela' AND acl.grantee = 'vela_control_app'::regrole
                      AND acl.privilege_type = 'CONNECT';")" == 1 ]]
[[ "$(psql_test -c "SELECT pg_get_userbyid(proowner) FROM pg_proc WHERE oid = 'vela.claim_audit_event()'::regprocedure;")" == vela_control_migrate ]]
[[ "$(psql_test -c "SELECT has_function_privilege('public', 'vela.claim_audit_event()', 'EXECUTE');")" == f ]]
psql_test <<'SQL'
SET ROLE vela_control_migrate;
CREATE TABLE vela.after_restore (id integer);
SET ROLE vela_control_app;
INSERT INTO vela.agents VALUES (1);
SELECT * FROM vela.agents;
SELECT * FROM vela.after_restore;
SELECT vela.claim_audit_event();
SQL
echo "PASS: role preflight, restored CONNECT, grants, revokes, migration ownership, and default privileges"
