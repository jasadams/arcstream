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

`--build` builds the query API from this checkout: the released image predates the 22-field
profile. Set `KASCADA_IMAGE` and `KORAL_IMAGE` to use other image names. Each Koral job runs in
its own container with its checkpoints on its own volume; a job whose input topic does not
exist yet waits for it.

The FlareDB image keeps its tables in an Iceberg catalog under `/data`: a `flaredb-data` volume
written by the October image (used by the Flink stack) does not carry over, so start this stack
with fresh volumes (`down -v`) if it shared them.

## Crash test

```bash
koral/kill-test.sh <compose project>   # SIGKILLs the profile job, identity and unified jobs, then the broker
python3 koral/verify.py <compose project>
```

`verify.py` checks that every raw event reached unified-events and that every profile equals a
fresh, uninterrupted run of `profiles.sql` over the same input. Delivery is at-least-once: after
a crash some events reach unified-events twice, and profiles count them twice (Koral KOR-54).
