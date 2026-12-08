#!/usr/bin/env bash
# Run from the repository root. Never read a caller's DATABASE_URL.
set -euo pipefail
unset DATABASE_URL TASK53_TEST_POSTGRES_URL
umask 077
image=postgres:17-alpine@sha256:f9cf3e1f0066f0eb0c48707d864f0ac5941e9ff454a072077d97a4d278d07d73
tmp=$(mktemp -d)
network=
container=
child=
cleanup() {
    if [[ -n $child ]]; then kill "$child" 2>/dev/null || :; wait "$child" 2>/dev/null || :; fi
    if [[ -n $container ]]; then docker rm -fv "$container" >/dev/null; fi
    if [[ -n $network ]]; then docker network rm "$network" >/dev/null; fi
    rm -rf "$tmp"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

cargo build --manifest-path packages/mayhem-server/Cargo.toml --locked -p mayhem-core -p mayhem-migrations
cargo test --manifest-path packages/mayhem-server/Cargo.toml --locked -p mayhem-core --test runtime storage_parity:: -- --test-threads=1
bin=$(cargo metadata --manifest-path packages/mayhem-server/Cargo.toml --locked --format-version 1 --no-deps | python3 -c 'import sys,json;print(json.load(sys.stdin)["target_directory"]+"/debug")')
network=$(docker network create "mayhem-parity-$(python3 -c 'import uuid;print(uuid.uuid4().hex)')")
nonce=$(python3 -c 'import secrets;print(secrets.token_hex(24))')
export POSTGRES_PASSWORD=$nonce
container=$(docker run -d --network "$network" -p 127.0.0.1::5432 \
    --tmpfs /var/lib/postgresql/data -e POSTGRES_USER=task53 -e POSTGRES_DB=task53 \
    -e POSTGRES_PASSWORD "$image")
unset POSTGRES_PASSWORD
port=$(docker port "$container" 5432/tcp)
[[ $port == 127.0.0.1:* ]]
export TASK53_TEST_POSTGRES_URL="postgresql://task53:$nonce@$port/task53"
psql=(docker exec "$container" psql -X -v ON_ERROR_STOP=1 -U task53 -d task53)
for ((i=0;i<100;i++)); do
    if docker exec "$container" pg_isready -h 127.0.0.1 -U task53 >/dev/null; then break; fi
    sleep 0.2
done
"${psql[@]}" -Atc 'SHOW server_version'
"${psql[@]}" -c 'CREATE DATABASE task53_startup'
url="${TASK53_TEST_POSTGRES_URL%/*}/task53_startup"
export MAYHEM_CREDENTIALS_FILE="$tmp/credentials.json" MAYHEM_BIND=127.0.0.1:0
printf '{"credentials":[{"token":"%s","principal":"fixture","grants":[]}]}' "$nonce" >"$MAYHEM_CREDENTIALS_FILE"
check_broker_rejection() {
    # Bound startup even if an implementation incorrectly falls back to SQLite.
    python3 - "$bin/mayhem-core" "$1" "$2" <<'PY'
import os, subprocess, sys
env = dict(os.environ)
if sys.argv[2] != "<unset>":
    env["DATABASE_URL"] = sys.argv[2]
p = subprocess.run([sys.argv[1]], env=env, capture_output=True, timeout=8)
assert p.returncode != 0 and sys.argv[3].encode() in p.stderr, "unexpected startup result"
PY
}
check_broker_rejection '<unset>' 'DATABASE_URL is required'
check_broker_rejection 'unsupported://unused' 'could not open the configured Broker database'
check_broker_rejection "$url" 'apply Broker database migrations before startup'
DATABASE_URL="$url" "$bin/mayhem-migrations" up
DATABASE_URL="$url" "$bin/mayhem-core" 2>"$tmp/core.log" &
child=$!
ready=false
for ((i=0;i<100;i++)); do
    addr=$(awk '/^MAYHEM_LISTENING /{print $2;exit}' "$tmp/core.log")
    if [[ $addr == 127.0.0.1:* ]] && curl --noproxy '*' -fsS --max-time 1 "http://$addr/ready" >/dev/null 2>&1; then ready=true; break; fi
    kill -0 "$child" || break
    sleep 0.1
done
[[ $ready == true ]] || { echo "PostgreSQL Core readiness failed" >&2; exit 1; }
kill -TERM "$child"; wait "$child"; child=
printf '%s\n' 'Core: rejected missing/unsupported/unmigrated configuration; migrated PostgreSQL /ready OK'
cargo test --manifest-path packages/mayhem-server/Cargo.toml --locked -p mayhem-core --test runtime storage_parity:: -- --ignored --test-threads=1
