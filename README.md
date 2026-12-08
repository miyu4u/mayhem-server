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

The initializer builds the image, applies SQLite migrations, and creates credentials for `local/default`. Compose publishes Core directly on all IPv4 interfaces (`0.0.0.0:3000` by default) over HTTP. Restrict network access and use a TLS reverse proxy for remote bearer-token clients. From this same directory, export the values below before launching an adapter on the same host:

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

From `packages/mayhem-server/`, run `cargo test --locked --workspace`. The [integration fixtures](app/tests/e2e/) create isolated databases and start their own Core processes.

After building the Core and migration binaries, exercise outbound recovery with the adapters in the current product checkout:

```sh
MAYHEM_TEST_CORE="$PWD/target/debug/mayhem-core" \
MAYHEM_TEST_MIGRATION="$PWD/target/debug/mayhem-migrations" \
  python3 -B app/tests/e2e/outbound_recovery.py
```

The recovery fixture also needs Bun. For installed Hermes and OMP, use [the host fixture](app/tests/e2e/verify-host-roundtrip.py) (`python3 -B app/tests/e2e/verify-host-roundtrip.py --help`) with the matching binaries and installed host paths. See the [release support matrix](https://github.com/miyu4u/mayhem-interconnect/blob/main/docs/en/support-matrix.md) for the scope of each check.

## License

[MIT](LICENSE)
