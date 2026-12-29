# Project instructions

Read `CLAUDE.md`, `DESIGN.md` for anything visual, and `.claude/build-test.md`.

## The current stack

Arcstream is a real-time Customer Data Platform reference application with a live dashboard.

| Part | What it is | Where |
| --- | --- | --- |
| Event producer | Rust, simulated multi-tenant traffic | `event-producer/` |
| Topics | [Kascada](https://github.com/jasadams/kascada), Kafka-compatible | |
| Stream jobs | [Koral](https://github.com/jasadams/koral) SQL: identity, unified, merges, sessions, profiles | `deploy/koral/*.sql` |
| Analytics | FlareDB, loading three topics | `deploy/koral/flaredb-tables/` |
| Query API | Rust GraphQL with WebSocket subscriptions | `query-api/` |
| Dashboard | Rust, Leptos SSR and WASM | `dashboard/` |

The flow, the topics each job reads and writes and the delivery guarantee (at-least-once) are
in [`deploy/koral/README.md`](deploy/koral/README.md).

The architecture page shows the job SQL from `deploy/koral`, included at build time, and a
live sample of each topic from the query API's `topicRecords` subscription. A change to a job or
topic changes the page: update `dashboard/src/components/pipeline/model.rs` (its tests check the
links against the SQL), the table columns in `dashboard/src/components/pipeline/records.rs` when a
record's fields change and, for a topic, `Topic` in `query-api/src/streaming/topic_feed.rs`, all in
the same change.

## Running and testing

`deploy/install.sh` starts the stack locally from the Compose files, and
`deploy/docker-compose.koral.yml` overlays the five Koral jobs on `deploy/docker-compose.yml`.
`deploy/koral/README.md` documents the jobs, the crash test and the query API environment
variables. `CLAUDE.md` lists the project conventions.
