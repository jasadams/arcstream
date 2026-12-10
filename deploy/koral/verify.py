#!/usr/bin/env python3
"""Check the Kascada + Koral stack's outputs after koral/kill-test.sh (KOR-45: "a broker
or job kill and restart loses no data"). Run from deploy/ with the event producer stopped:

    python3 koral/verify.py arcstream-koral

Environment: KORAL_IMAGE (default koral:main), FLAREDB_URL (default http://localhost:8099).

1. Raw events -> unified-events: every raw event_id reaches unified-events, and every
   unified event has a raw event. Repeats (at-least-once, after a crash) are counted and
   allowed; losses are not.
2. Profiles: the last profile published per user in profile-updates equals the last profile
   of a fresh, uninterrupted, bounded run of profiles.sql over the same unified-events, on
   every field that does not depend on how far event time has advanced (events_1d/7d/30d/90d,
   avg_session_duration_sec, action), and the users are the same.
3. Sessions: every session in session-events equals the session with the same tenant,
   session id and start time in a fresh, uninterrupted, bounded run of sessions.sql over the
   same unified-events, on every field. Only sessions the live job has closed are compared
   (the reference closes every session at the end of its input). Repeated sessions
   (after a crash) are counted and allowed. At least one closed session is required.
4. FlareDB, through its SQL endpoint: the events table holds exactly the unified-events
   event_ids (duplicates included: FlareDB keeps duplicate events); the sessions table holds
   exactly the session-events records (as a multiset, on every column it has); the profiles
   table holds, for every user, the last profile in profile-updates (all 22 fields).

The live-subscription check is separate: koral/subscription-check.mjs (kill-test.sh runs it).
"""
import collections
import datetime
import json
import os
import pathlib
import subprocess
import sys
import tempfile
import urllib.request
import uuid

PROJECT = sys.argv[1] if len(sys.argv) > 1 else "arcstream-koral"
NETWORK = f"{PROJECT}_default"
KCAT = "edenhill/kcat:1.7.1"
KORAL_IMAGE = os.environ.get("KORAL_IMAGE", "koral:main")
FLAREDB_URL = os.environ.get("FLAREDB_URL", "http://localhost:8099")
TIME_DEPENDENT = {"events_1d", "events_7d", "events_30d", "events_90d", "avg_session_duration_sec", "action"}


def read(topic):
    """Every record value of `topic`, parsed."""
    out = subprocess.run(
        ["docker", "run", "--rm", "--platform", "linux/amd64", "--network", NETWORK, KCAT,
         "-b", "kascada:9092", "-t", topic, "-C", "-o", "beginning", "-e", "-q"],
        capture_output=True, text=True, check=True,
    ).stdout
    return [json.loads(line) for line in out.splitlines() if line.strip()]


def latest(profiles):
    """The last profile published for each (tenant, user)."""
    last = {}
    for p in profiles:
        last[(p["tenant_id"], p["canonical_id"])] = p
    return last


def reference(sql_file, topic_name):
    """Run deploy/koral/<sql_file> afresh, bounded to the input there is now, publishing into
    a topic of its own instead of `topic_name`; return what it published."""
    topic = f"reference-{sql_file.split('.')[0]}-{uuid.uuid4().hex[:8]}"
    sql = (pathlib.Path(__file__).parent / sql_file).read_text()
    for needle, replacement in (
        ("'scan.startup.mode' = 'earliest-offset'", "'scan.startup.mode' = 'earliest-offset', 'scan.bounded.mode' = 'latest-offset'"),
        (f"'topic' = '{topic_name}'", f"'topic' = '{topic}'"),
    ):
        assert needle in sql, f"{sql_file} has no {needle}"
        sql = sql.replace(needle, replacement)
    with tempfile.TemporaryDirectory() as directory:
        job = pathlib.Path(directory) / "job.sql"
        job.write_text(sql)
        subprocess.run(
            ["docker", "run", "--rm", "--network", NETWORK, "-v", f"{job}:/job/job.sql:ro",
             "--tmpfs", "/state", KORAL_IMAGE],
            check=True, capture_output=True,
        )
    return read(topic)


def flaredb(sql):
    """Rows of a FlareDB SQL query, as dicts."""
    request = urllib.request.Request(
        f"{FLAREDB_URL}/query/sql", json.dumps({"sql": sql}).encode(), {"content-type": "application/json"})
    with urllib.request.urlopen(request) as response:
        table = json.load(response)["result_table"]
    names = table["data_schema"]["column_names"]
    return [dict(zip(names, row)) for row in table["rows"]]


def millis(timestamp):
    """Milliseconds since the epoch of a FlareDB timestamp such as '2026-12-10 20:36:21.240'."""
    moment = datetime.datetime.strptime(timestamp, "%Y-%m-%d %H:%M:%S.%f").replace(tzinfo=datetime.timezone.utc)
    return round(moment.timestamp() * 1000)


def main():
    failures = []

    raw = read("raw-events")
    unified = read("unified-events")
    raw_ids = [e["event_id"] for e in raw]
    unified_ids = [e["event_id"] for e in unified]
    missing = set(raw_ids) - set(unified_ids)
    unexpected = set(unified_ids) - set(raw_ids)
    print(f"raw events: {len(raw_ids)} ({len(set(raw_ids))} distinct)")
    print(f"unified events: {len(unified_ids)} ({len(set(unified_ids))} distinct, "
          f"{len(unified_ids) - len(set(unified_ids))} repeats)")
    if missing:
        failures.append(f"{len(missing)} raw events never reached unified-events, e.g. {sorted(missing)[:3]}")
    if unexpected:
        failures.append(f"{len(unexpected)} unified events have no raw event, e.g. {sorted(unexpected)[:3]}")

    profile_records = read("profile-updates")
    live = latest(profile_records)
    reference_latest = latest(reference("profiles.sql", "profile-updates"))
    print(f"profiles: live {len(live)}, reference {len(reference_latest)}")
    if live.keys() != reference_latest.keys():
        failures.append(f"profiles differ in users: live only {len(live.keys() - reference_latest.keys())}, "
                        f"reference only {len(reference_latest.keys() - live.keys())}")
    differing = []
    for key in live.keys() & reference_latest.keys():
        fields = {f for f in reference_latest[key] if f not in TIME_DEPENDENT and live[key].get(f) != reference_latest[key][f]}
        if fields:
            differing.append((key, sorted(fields)))
    if differing:
        key, fields = differing[0]
        failures.append(f"{len(differing)} profiles differ from the reference, e.g. {key} in {fields}: "
                        f"live {[live[key][f] for f in fields]}, reference {[reference_latest[key][f] for f in fields]}")

    # Sessions: every live (closed) session equals the reference session with the same key.
    session_records = read("session-events")
    session_key = lambda r: (r["tenant_id"], r["session_id"], r["start_time"])
    reference_sessions = {}
    for r in reference("sessions.sql", "session-events"):
        reference_sessions[session_key(r)] = r
    live_sessions = collections.Counter(session_key(r) for r in session_records)
    print(f"sessions: live {len(session_records)} records ({len(live_sessions)} distinct, "
          f"{len(session_records) - len(live_sessions)} repeats), reference {len(reference_sessions)}")
    if not session_records:
        failures.append("session-events is empty: no session has closed")
    unknown = [session_key(r) for r in session_records if session_key(r) not in reference_sessions]
    if unknown:
        failures.append(f"{len(unknown)} live sessions are not in the reference, e.g. {unknown[0]}")
    unequal = [r for r in session_records if session_key(r) in reference_sessions and r != reference_sessions[session_key(r)]]
    if unequal:
        r = unequal[0]
        failures.append(f"{len(unequal)} live sessions differ from the reference, e.g. {session_key(r)}: "
                        f"live {r}, reference {reference_sessions[session_key(r)]}")

    # FlareDB: the tables equal their topics.
    flare_events = collections.Counter(row["event_id"] for row in flaredb("SELECT event_id FROM events"))
    topic_events = collections.Counter(unified_ids)
    print(f"flaredb events: {sum(flare_events.values())} rows ({len(flare_events)} distinct); "
          f"unified-events {len(unified_ids)} ({len(topic_events)} distinct)")
    if flare_events != topic_events:
        failures.append(f"FlareDB events differ from unified-events: "
                        f"{sum((topic_events - flare_events).values())} missing, "
                        f"{sum((flare_events - topic_events).values())} extra")

    session_columns = ["session_id", "canonical_id", "tenant_id", "start_time", "end_time",
                       "duration_sec", "event_count", "device_type", "browser", "country"]
    flare_sessions = collections.Counter(
        tuple(millis(row[c]) if c.endswith("_time") else row[c] for c in session_columns)
        for row in flaredb(f"SELECT {', '.join(session_columns)} FROM sessions"))
    topic_sessions = collections.Counter(
        tuple(millis(r[c]) if c.endswith("_time") else r[c] for c in session_columns) for r in session_records)
    print(f"flaredb sessions: {sum(flare_sessions.values())} rows; session-events {len(session_records)}")
    if flare_sessions != topic_sessions:
        failures.append(f"FlareDB sessions differ from session-events: "
                        f"{sum((topic_sessions - flare_sessions).values())} missing, "
                        f"{sum((flare_sessions - topic_sessions).values())} extra")

    flare_profiles = {(row["tenant_id"], row["canonical_id"]): row for row in flaredb("SELECT * FROM profiles")}
    print(f"flaredb profiles: {len(flare_profiles)} rows; profile-updates users {len(live)}")
    if flare_profiles.keys() != live.keys():
        failures.append(f"FlareDB profiles differ in users: FlareDB only {len(flare_profiles.keys() - live.keys())}, "
                        f"topic only {len(live.keys() - flare_profiles.keys())}")
    unequal = []
    for key in flare_profiles.keys() & live.keys():
        row = {k: (millis(v) if k in ("first_seen", "last_seen") else v) for k, v in flare_profiles[key].items()}
        fields = sorted(f for f in live[key] if row.get(f) != live[key][f])
        if fields:
            unequal.append((key, fields, [row.get(f) for f in fields], [live[key][f] for f in fields]))
    if unequal:
        key, fields, flare_values, topic_values = unequal[0]
        failures.append(f"{len(unequal)} FlareDB profiles differ from profile-updates, e.g. {key} in {fields}: "
                        f"FlareDB {flare_values}, topic {topic_values}")

    if failures:
        print("FAILED")
        for f in failures:
            print(" -", f)
        sys.exit(1)
    print("OK: no raw event lost; every profile and every closed session equals the uninterrupted "
          "reference; FlareDB's events, sessions and profiles equal their topics")


if __name__ == "__main__":
    main()
