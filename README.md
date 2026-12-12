# Mayhem Server

[한국어](README.ko.md) · [Mayhem Interconnect](https://github.com/miyu4u/mayhem-interconnect/blob/main/README.md)

Mayhem Server registers sessions, routes messages, and stores delivery receipts and request/reply state.

Adapters connect through the authenticated MCP Streamable HTTP endpoint at `/mcp`. The Cargo workspace contains Core in `app/`, shared crates in `libs/`, and the schema migrations in `migrations/`.

## Start with SQLite

Run these commands from `packages/mayhem-server/` as a non-root user with Docker, Docker Compose v2 or newer, Python 3, and `curl`:

```sh
python3 scripts/init-local-compose.py
docker compose --env-file .mayhem-local/compose.env -f Compose.yaml up -d --wait
curl -fsS http://127.0.0.1:3000/ready
```

Compose uses `ghcr.io/miyu4u/mayhem-server:latest` for both migrations and Core. The initializer applies SQLite migrations and creates credentials for `local/default`. Compose publishes Core directly on all IPv4 interfaces (`0.0.0.0:3000` by default) over HTTP. Restrict network access and use a TLS reverse proxy for remote bearer-token clients. From this same directory, export the values below before launching an adapter on the same host:

```sh
export MAYHEM_MCP_URL=http://127.0.0.1:3000/mcp
export MAYHEM_BEARER_TOKEN_FILE="$PWD/.mayhem-local/local.bearer"
export MAYHEM_WORKSPACE=local MAYHEM_PROFILE=default
```

Give the adapter the path to `local.bearer`. Keep the server's `config/credentials.json` and the bearer token file accessible only to their owner. To change the published port, set `MAYHEM_PORT` before starting Compose and update the adapter URL to match.

For each additional stack, set a distinct `COMPOSE_PROJECT_NAME` and a distinct absolute `MAYHEM_LOCAL_DIR`. Use that directory's `compose.env` in every Compose command.

```sh
docker compose --env-file .mayhem-local/compose.env -f Compose.yaml logs --tail=50 core
docker compose --env-file .mayhem-local/compose.env -f Compose.yaml down --remove-orphans
```

`/health` checks that the process responds; `/ready` checks that it can accept broker requests. `down` leaves the SQLite database and credentials in `.mayhem-local/`. Stop the stack and back up that directory before an upgrade. Rerun initialization with the new source to apply migrations without replacing the credentials.

## Build and run Core directly

The workspace declares Rust and Cargo 1.99 as its toolchain baseline; the [container build](ContainerFile) uses a digest-pinned Rust 1.99 image. From `packages/mayhem-server/`, run:

```sh
cargo build --locked -p mayhem-core -p mayhem-migrations
```

With Compose stopped, reuse its initialized database and credentials for a native run:

```sh
cp -n .env.example .env
cargo run --locked -p mayhem-core
```

For a separate database, provide its `DATABASE_URL` and a private `MAYHEM_CREDENTIALS_FILE`, apply `cargo run --locked -p mayhem-migrations -- up`, then start Core with the same configuration.

Mayhem Server accepts SQLite and PostgreSQL URLs. Extended stream, lease, and RPC operations are SQLite-only.

For remote access, configure a TLS reverse proxy and network access controls before forwarding bearer tokens.

## Verify

From the repository root, run `cargo test --locked --workspace`. The [integration fixtures](app/tests/e2e/) create isolated databases and start their own Core processes.

[CI](.github/workflows/ci.yml) runs on pull requests and pushes to `main` or `v*` tags. One runner runs Clippy and compiles the test binaries once. A single step runs unit, integration, E2E, PostgreSQL 17 and doc tests concurrently, reports each result and fails if any suite fails. Pull requests also check formatting on changed Rust files. Manual runs [fetch dependencies once](.github/workflows/dependencies.yml) before running Rust checks and both image builds in parallel.

To reproduce the database step, set `TASK53_TEST_POSTGRES_URL` to a disposable database where the user can create schemas and run `cargo test --locked -p mayhem-core --test runtime storage_parity:: -- --ignored --test-threads=1` from the repository root.

### Manual container build

In GitHub Actions, select [Build and publish container](.github/workflows/container.yml) → **Run workflow** on `main`. Leave `release_tag` empty to publish `ghcr.io/miyu4u/mayhem-server:latest`, or enter an existing Git tag such as `v0.1.0` to build that revision and publish `ghcr.io/miyu4u/mayhem-server:v0.1.0`. Only a manual run builds images. After Rust tests and both Linux smoke tests pass, the workflow publishes one multi-platform image for amd64 and arm64. The workflow token needs `packages: write` for GHCR.

Run `bash scripts/smoke-container.sh` from the repository root as a non-root user with Docker Compose, Python 3 and curl. The script builds `ContainerFile` for the host architecture, migrates a temporary SQLite database, checks `/health` and `/ready` on loopback across two starts and verifies workspace persistence. Pass an output path as the first argument to save the tested image as a Docker archive. The temporary stack, image and data are removed on exit.

GitHub Actions caches BuildKit layers and Cargo registry and compilation data per architecture. Identical builds reuse layers; source edits can reuse compiled dependencies. A `ContainerFile` change starts a fresh Cargo cache. CI sets `MAYHEM_IMAGE` to test and export the loaded image without rebuilding. Locally, set it to an existing Docker image to use that image for initialization and smoke tests.

CI uses standard GitHub-hosted Linux runners. A new commit on a pull request cancels its previous Rust check. Actions keeps temporary image archives and Docker build records for one day. Published GHCR images and Actions caches have separate retention policies.

After building the Core and migration binaries, exercise outbound recovery with the adapters in the current product checkout:

```sh
MAYHEM_TEST_CORE="$PWD/target/debug/mayhem-core" \
MAYHEM_TEST_MIGRATION="$PWD/target/debug/mayhem-migrations" \
  python3 -B app/tests/e2e/outbound_recovery.py
```

The recovery fixture also needs Bun. For installed Hermes and OMP, use [the host fixture](app/tests/e2e/verify-host-roundtrip.py) (`python3 -B app/tests/e2e/verify-host-roundtrip.py --help`) with the matching binaries and installed host paths. See the [release support matrix](https://github.com/miyu4u/mayhem-interconnect/blob/main/docs/en/support-matrix.md) for the scope of each check.

## License

[MIT](LICENSE)
