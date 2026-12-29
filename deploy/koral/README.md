# Arcstream on Kascada and Koral

The same pipeline as the Flink stack, without Java: [Kascada](https://github.com/jasadams/kascada)
in place of Redpanda and [Koral](https://github.com/jasadams/koral) SQL jobs in place of the
Flink jobs. `docker-compose.koral.yml` overlays `docker-compose.yml`.

| Job | Reads | Writes |
| --- | --- | --- |
| [identity.sql](identity.sql) | raw-events | identity-capture (each event with its canonical user) |
| [unified.sql](unified.sql) | identity-capture | unified-events |
| [merges.sql](merges.sql) | identity-capture | identity-merges |
| [sessions.sql](sessions.sql) | unified-events | session-events (sessions closed after 30 minutes without an event, in event time) |
| [profiles.sql](profiles.sql) | unified-events | profile-updates (the 22 published profile fields, with `create` the first time and `update` after) |

FlareDB ingests unified-events, session-events and profile-updates (its tables:
[flaredb-tables](flaredb-tables)); the query API's live subscriptions read unified-events and
profile-updates.

## Run it

Build the Kascada and Koral images from their repositories (they are not published yet):

```bash
(cd ../kascada && docker build -t kascada:main .)
(cd ../koral && docker build -t koral:main .)
```

Then, from `deploy/`:

```bash
docker compose -f docker-compose.yml -f docker-compose.koral.yml up -d --build
```

`--build` builds the query API, the dashboard and the event producer from this checkout: the released query API
predates the 22-field profile, the released dashboard asks for fields the current query API no longer has,
and the released event producer does not print the final line the crash test counts. The dashboard's Dockerfile builds an x86_64 musl binary, so it
builds and runs as `linux/amd64` (emulated on Apple silicon, so the first build is slow). Set
`KASCADA_IMAGE` and `KORAL_IMAGE` to use other image names. Each Koral job runs in its own
container with its checkpoints on its own volume; a job whose input topic does not exist yet
waits for it.

The FlareDB image keeps its tables in an Iceberg catalog under `/data`: a `flaredb-data` volume
written by the October image (used by the Flink stack) does not carry over, so start this stack
with fresh volumes (`down -v`) if it shared them. A job's checkpoints are tied to its SQL, so
also use fresh volumes after changing a job's SQL.

## Crash test

```bash
koral/kill-test.sh <compose project>   # about 55 minutes
python3 koral/verify.py <compose project>
```

`kill-test.sh` runs against the running stack while the event producer writes. It SIGKILLs and
restarts the profile job, then the identity and unified jobs, then the sessions and merges jobs
(with sessions open), then the broker. It then keeps the producer writing for `SETTLE` seconds
(default 2400) so event time passes the 30-minute session gap and sessions close, runs
`koral/subscription-check.mjs`, stops the producer and waits `DRAIN` seconds (default 120).

`subscription-check.mjs` (Node 22 or newer) subscribes to the query API's `profileUpdates` and `liveEvents` over
`graphql-transport-ws` at `ws://localhost:8080/graphql/ws` and succeeds when both have delivered; it needs the producer running.

`verify.py` (`KORAL_IMAGE` and `FLAREDB_URL` name the Koral image and FlareDB) checks:

1. Every raw event's `event_id` is in unified-events and every unified event has a raw event.
2. The last profile per user in profile-updates equals the last profile of a fresh,
   uninterrupted, bounded run of `profiles.sql` over the same unified-events, on every field
   except the ones that depend on how far event time has advanced (`events_1d/7d/30d/90d`,
   `avg_session_duration_sec`, `action`); the users are the same.
3. Every session in session-events equals the session with the same tenant, session id and
   start time in a fresh, uninterrupted, bounded run of `sessions.sql`, on every field, and at
   least one session has closed. The reference closes every session at the end of its input, so
   only sessions the live job has closed are compared. Repeated sessions are counted.
4. Through FlareDB's SQL endpoint: its `events` table has exactly the event_ids of
   unified-events (repeats included), its `sessions` table has exactly the records of
   session-events, and its `profiles` table has, for every user, the last profile in
   profile-updates (all 22 fields).

`verify.py` also checks that every reference session whose end time plus the 30-minute gap is
at or before the sessions job's watermark (latest unified event time minus 5 seconds) is in
session-events, and that raw-events holds every event the broker acknowledged: the event
producer prints `final: sent=N acknowledged=A send_errors=E` when it is stopped (SIGTERM from
`docker compose stop`, or Ctrl-C), `acknowledged` counts only sends the broker acknowledged,
and `verify.py` requires at least the sum of `A` over the producer's runs as distinct event_ids
in raw-events. A run without its final line fails the check. `subscription-check.mjs`
requires both `profileUpdates` and `liveEvents` to deliver.

This stack run does not exercise identity merges: the producer rarely makes one in a short run
(see `identity-merges` staying empty). Koral's `tests/it/identity.rs` checks an earlier, longer
form of the identity SQL against a Flink oracle and across a restart, and its `tests/it/kafka.rs`
runs the merges SQL on a few sample rows.

The current identity, sessions and profiles SQL were checked for crash recovery, each job on its
own. Each was killed with `kill -9` four times partway through about 127,000 events, restarted on
the same state, and compared with an uninterrupted run on the same input (for sessions and
profiles, that of an uninterrupted identity run). No event was lost, the last published copy of
every event carried IDs that correspond one to one with the uninterrupted run, the final sessions
were identical, and the final profiles matched in every field but `action` (whether the record
created or updated the profile), which was not compared.

Delivery is at-least-once: after a crash some events reach unified-events twice, and profiles
count them twice (Koral KOR-54). FlareDB's `events` table keeps those duplicate events too (it
has no primary key to drop them by), so its counts after a crash include the repeats, as the
profiles do; sessions may likewise be published more than once.

New IDs are random, so replaying identity after a crash can give a device or user first seen
since the last checkpoint a different new ID. Events already published keep the abandoned ID, so
the jobs that read them, and FlareDB, can hold an entry under it (not tested: each job was checked
on its own). The longer identity SQL behaves the same way.
