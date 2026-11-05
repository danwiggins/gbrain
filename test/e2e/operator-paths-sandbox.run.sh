#!/usr/bin/env bash
# Root-owner sandbox for test/e2e/operator-paths-sandbox.test.ts (default) and
# test/e2e/rebuild-resume-sandbox.test.ts / guard-lock-order-sandbox.test.ts. Never a remote database.
#
#   test/e2e/operator-paths-sandbox.run.sh <transcript-dir> [test-file]
#
# One disposable pgvector PostgreSQL 16 on an internal docker network, PgBouncer in
# TRANSACTION mode on :6543 in its network namespace (the production pooler shape),
# and a Bun 1.3.14 container (uid 0, private tmpfs /etc/gbrain) that runs the suite
# from a read-only mount of this checkout. Every URL is 127.0.0.1.
set -euo pipefail
OUT=${1:?transcript dir}; mkdir -p "$OUT"; OUT=$(cd "$OUT" && pwd)
SRC=$(cd "$(dirname "$0")/../.." && pwd)
SUITE=${2:-test/e2e/operator-paths-sandbox.test.ts}
case "$SUITE" in test/e2e/operator-paths-sandbox.test.ts|test/e2e/rebuild-resume-sandbox.test.ts|test/e2e/guard-lock-order-sandbox.test.ts) ;; *) echo "unknown suite: $SUITE" >&2; exit 2 ;; esac
PG=gbrain-opaths-pg; BOUNCER=gbrain-opaths-bouncer; NET=gbrain-opaths-net
PGIMG=${PGIMG:-pgvector/pgvector@sha256:ccc6e83d6e35e931dc7c5def2022729d5a6c370318d099181995567ff1fb4d6b}
BOUNCERIMG=${BOUNCERIMG:-edoburu/pgbouncer@sha256:4c1ca296ef525f108f5d3552cc337c0c09587cf8dae7f0067fd93349e47dc1cd}
# Bun 1.3.14 + git (oven/bun@sha256:e10577f0... plus `apt-get install git`): the rebuild's driver
# identity is a git checkout, so the checkout and its common git dir are mounted at their own paths.
BUNIMG=${BUNIMG:-gbrain-opaths-bun-git:1.3.14}
GITDIR=$(cd "$(git -C "$SRC" rev-parse --git-common-dir)" && pwd)
PW=opaths-throwaway-$(od -An -N6 -tx1 /dev/urandom | tr -d ' \n')
cleanup() { docker rm -f $PG $BOUNCER >/dev/null 2>&1 || true; docker network rm $NET >/dev/null 2>&1 || true; }
trap cleanup EXIT; cleanup
exec > >(tee "$OUT/run.txt") 2>&1
echo "== $(date -u +%FT%TZ) head=$(git -C "$SRC" rev-parse HEAD) dirty=$(git -C "$SRC" status --porcelain | wc -l | tr -d ' ') suite=$SUITE"
docker network create --internal $NET >/dev/null
docker run -d --name $PG --network $NET -e POSTGRES_PASSWORD="$PW" -e POSTGRES_DB=brain "$PGIMG" >/dev/null
until docker exec $PG pg_isready -q -h 127.0.0.1; do sleep 1; done; sleep 2
docker exec $PG psql -qU postgres -d brain -c 'CREATE EXTENSION IF NOT EXISTS vector'
docker run -d --name $BOUNCER --network container:$PG -e DATABASE_URL="postgres://postgres:$PW@127.0.0.1:5432/brain" \
  -e POOL_MODE=transaction -e LISTEN_PORT=6543 -e AUTH_TYPE=scram-sha-256 -e MAX_CLIENT_CONN=200 \
  -e IGNORE_STARTUP_PARAMETERS=extra_float_digits,statement_timeout,idle_in_transaction_session_timeout "$BOUNCERIMG" >/dev/null
sleep 2
rc=0; docker run --rm --network container:$PG --tmpfs /etc/gbrain:mode=0755,uid=0,gid=0 -v "$SRC:$SRC:ro" -v "$GITDIR:$GITDIR:ro" -v "$OUT:/transcripts" -w "$SRC" \
  -e GIT_OPTIONAL_LOCKS=0 -e GIT_CONFIG_COUNT=1 -e GIT_CONFIG_KEY_0=safe.directory -e GIT_CONFIG_VALUE_0='*' \
  -e GBRAIN_TEST_OPERATOR_PATHS_SANDBOX=1 -e GBRAIN_TEST_PROTECTED_PG_URL="postgresql://postgres:$PW@127.0.0.1:6543/brain" \
  -e GBRAIN_HOME=/var/lib/gbrain-e2e -e GBRAIN_TEST_TRANSCRIPT_DIR=/transcripts -e GBRAIN_SELF_UPGRADE_MODE=off \
  -e GBRAIN_TEST_SUITE="$SUITE" "$BUNIMG" sh -c 'mkdir -p /var/lib/gbrain-e2e && bun test --timeout 300000 "$GBRAIN_TEST_SUITE"' || rc=$?
echo "== pooler: $(docker exec $BOUNCER sh -c 'grep -i pool_mode /etc/pgbouncer/pgbouncer.ini' 2>/dev/null || echo 'pool_mode=transaction (env)')"
echo "OPERATOR-PATHS-E2E rc=$rc"
exit $rc
