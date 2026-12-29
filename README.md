# Arcstream

Streaming customer data pipeline on Kascada, Koral and FlareDB.

The event producer writes events to Kascada. Five Koral SQL jobs process them into identity, session and profile topics. FlareDB loads the events, sessions and profiles tables. The query API serves GraphQL queries and WebSocket subscriptions from FlareDB and the topic streams. The dashboard renders the analytics UI.

## Run locally

Requires Docker with the Compose plugin, curl, and `linux/amd64` container support.

Memory requirement: the per-service `mem_limit` values in the Compose files add up to about 9.6 GB, so give Docker about 10 GB. With lower limits the same stack loaded 123 million events within 4 GB.

```bash
curl -fsSL https://raw.githubusercontent.com/jasadams/arcstream/main/deploy/install.sh | bash
```

The installer creates `arcstream/`, downloads the Compose files, SQL jobs and configuration, starts the pinned images, and waits for all services and live data. The dashboard and API gateway listen on [http://localhost:3000](http://localhost:3000); `/graphql` and `/graphql/ws` are served from the same origin. Existing Arcstream data volumes are refused; reset them with `down -v` so the stack starts on fresh volumes.

```bash
cd arcstream
docker compose --env-file .env -f docker-compose.yml -f docker-compose.koral.yml logs -f
docker compose --env-file .env -f docker-compose.yml -f docker-compose.koral.yml down
docker compose --env-file .env -f docker-compose.yml -f docker-compose.koral.yml down -v
```

## Pipeline

```
raw-events
  -> identity.sql -> identity-capture
  -> unified.sql  -> unified-events
  -> merges.sql   -> identity-merges
  -> sessions.sql -> session-events
  -> profiles.sql -> profile-updates

unified-events, session-events, profile-updates -> FlareDB
```

All stream processing and analytics are SQL. Koral job SQL lives in `deploy/koral/*.sql`; FlareDB table definitions and indexes live in `deploy/koral/flaredb-tables/`. `deploy/docker-compose.koral.yml` runs the five Koral jobs against `deploy/docker-compose.yml`; FlareDB ingests the output topics and the query API reads FlareDB tables and subscribes to topic updates. The event producer writes `raw-events` with explicit lz4; the Koral-written topics use zstd.

## Project layout

```
deploy/           Compose stack, installer, SQL jobs and FlareDB tables
event-producer/   Synthetic event generator and history backfill
query-api/        GraphQL API, topic subscriptions and FlareDB queries
dashboard/        Leptos server-rendered/WASM UI
docker/           Container builds for the application services
scripts/          Development build helper and tests
```

The application services are written in Rust. Engine images are pinned by digest in `deploy/.env`.

## Tests

```bash
python3 -m unittest scripts.tests.test_install -v
cargo test --manifest-path query-api/Cargo.toml
cargo test --manifest-path event-producer/Cargo.toml
```

## License

MIT
