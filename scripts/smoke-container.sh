#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."

project=$(python3 -c 'import secrets; print("mayhem-ci-" + secrets.token_hex(12))')
export COMPOSE_PROJECT_NAME="$project"
export MAYHEM_PUBLISH_HOST=127.0.0.1
export MAYHEM_PORT=0
state=$(mktemp -d "$PWD/.mayhem-ci.XXXXXXXX")
export MAYHEM_LOCAL_DIR="$state"
compose=(docker compose --env-file "$state/compose.env" -f Compose.yaml)

cleanup() {
    if [[ -f "$state/compose.env" ]]; then
        "${compose[@]}" down --remove-orphans
    fi
    if [[ "${MAYHEM_IMAGE:-}" == "$project-core:local" ]]; then
        docker image rm "$MAYHEM_IMAGE" >/dev/null || true
    fi
    rm -rf "$state"
}
trap cleanup EXIT

if [[ -n "${MAYHEM_IMAGE:-}" ]]; then
    docker image inspect "$MAYHEM_IMAGE" >/dev/null
else
    export MAYHEM_IMAGE="$project-core:local"
    docker build -f ContainerFile -t "$MAYHEM_IMAGE" .
fi
python3 scripts/init-local-compose.py
for boot in first restart; do
    "${compose[@]}" up -d --no-build --pull never --wait --wait-timeout 60 core
    address=$("${compose[@]}" port core 3000)
    [[ "$address" == 127.0.0.1:* ]]
    for endpoint in health ready; do
        curl -fsS "http://$address/$endpoint"
    done
    "${compose[@]}" down
    python3 - "$state/data/mayhem.db" "$boot" <<'PY'
import sqlite3
import sys

with sqlite3.connect(f"file:{sys.argv[1]}?mode=rw", uri=True) as db:
    if sys.argv[2] == "first":
        db.execute("UPDATE workspace SET display_name = 'CI' WHERE workspace_key = 'local'")
    row = db.execute("SELECT display_name FROM workspace WHERE workspace_key = 'local'").fetchone()
    if row != ("CI",):
        raise SystemExit("Workspace did not persist across Core restarts")
PY
done

if [[ -n "${1:-}" ]]; then
    docker save -o "$1" "$MAYHEM_IMAGE"
fi
