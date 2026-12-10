#!/usr/bin/env python3
"""Check the Kascada + Koral stack's outputs after koral/kill-test.sh (KOR-45: "a broker
or job kill and restart loses no data"). Run from deploy/ with the event producer stopped:

    python3 koral/verify.py arcstream-koral

Environment: KORAL_IMAGE (default koral:main), FLAREDB_URL (default http://localhost:8099).

0. Raw events the broker acknowledged: raw-events holds at least the producer's acknowledged
   total, taken from its logs (see acknowledged_lower_bound).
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
   Sessions the live job must have closed are also required: once the producer has stopped
   and the jobs have drained, the job's watermark is the latest event time in unified-events
   minus the watermark delay in sessions.sql, so every reference session whose end time plus
   the session gap is at or before that watermark has closed and must be in session-events.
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
import re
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


def sessions_sql_timing():
    """The session gap and the watermark delay, from sessions.sql itself."""
    sql = (pathlib.Path(__file__).parent / "sessions.sql").read_text()
    gap = re.search(r"SESSION\(INTERVAL '(\d+) minutes'\)", sql)
    delay = re.search(r"WATERMARK FOR event_ts AS event_ts - INTERVAL '(\d+) seconds'", sql)
    assert gap and delay, "sessions.sql has no session gap or watermark delay"
    return datetime.timedelta(minutes=int(gap[1])), datetime.timedelta(seconds=int(delay[1]))


def event_datetime(text):
    return datetime.datetime.strptime(text, "%Y-%m-%d %H:%M:%S.%f")


def unclosed_sessions(reference_sessions, unified_event_times, closed_keys, gap, delay):
    """Reference sessions that the live sessions job must have closed but did not.

    Rule: after the producer has stopped and the jobs have drained, the live job's watermark
    is the latest event time in unified-events minus `delay` (the WATERMARK in sessions.sql).
    A session closes once the watermark reaches its end time plus `gap` (the SESSION gap in
    sessions.sql), so every reference session with end time + gap <= watermark must be in
    session-events. `reference_sessions` maps a session key to its record."""
    watermark = max(event_datetime(t) for t in unified_event_times) - delay
    return [key for key, r in reference_sessions.items()
            if event_datetime(r["end_time"]) + gap <= watermark and key not in closed_keys]


SEND_ERROR = "Kafka send error"
REPORT = re.compile(r"users=\d+ .*\bsessions=\d+ events=(\d+) rate=")


def acknowledged_lower_bound(log_text):
    """A lower bound on the events the broker acknowledged, from the event producer's logs.

    How the producer counts (event-producer/src/main.rs, the real-time send loop): each event
    is sent with `producer.send(..).await`, which returns once the broker acknowledged it or
    the send failed; `total_events` is incremented either way, and a failure logs
    "Kafka send error". `total_events` is printed as `events=N` only every 10 seconds, and
    nothing is printed when the producer is stopped, so the events sent after the last report
    are not in the logs. `total_events` restarts at 0 when the producer restarts, so each run
    segment (the counter going down) contributes its last reported value.

    So the exact acknowledged count is not in the logs; this returns
    sum(last reported events per segment) - (every send error logged), which never exceeds
    it: errors logged after a report are subtracted although their events are not in that
    report. Returns (bound, segments, reported, errors)."""
    segments, last, errors = 0, None, 0
    reported = 0
    for line in log_text.splitlines():
        if SEND_ERROR in line:
            errors += 1
        match = REPORT.search(line)
        if match:
            events = int(match[1])
            if last is None or events < last:
                reported += last or 0
                segments += 1
            last = events
    reported += last or 0
    return max(reported - errors, 0), segments, reported, errors


def producer_logs():
    """The event producer's logs (stdout and stderr, every run of its container)."""
    container = subprocess.run(
        ["docker", "ps", "-aq", "--filter", f"label=com.docker.compose.project={PROJECT}",
         "--filter", "label=com.docker.compose.service=event-producer"],
        capture_output=True, text=True, check=True).stdout.split()
    assert len(container) == 1, f"expected one event-producer container, found {container}"
    out = subprocess.run(["docker", "logs", container[0]], capture_output=True, text=True, check=True)
    return out.stdout + out.stderr


def main():
    failures = []

    raw = read("raw-events")
    unified = read("unified-events")
    raw_ids = [e["event_id"] for e in raw]
    unified_ids = [e["event_id"] for e in unified]
    bound, segments, reported, errors = acknowledged_lower_bound(producer_logs())
    print(f"producer: {segments} run segment(s), {reported} events reported, {errors} send errors, "
          f"at least {bound} acknowledged; raw-events holds {len(raw_ids)}")
    if len(raw_ids) < bound:
        failures.append(f"raw-events holds {len(raw_ids)} events, fewer than the {bound} the producer "
                        f"had acknowledged: the broker lost {bound - len(raw_ids)} or more")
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
    gap, delay = sessions_sql_timing()
    unclosed = unclosed_sessions(reference_sessions, [e["event_time"] for e in unified],
                                 set(live_sessions), gap, delay)
    print(f"sessions the live job must have closed but did not: {len(unclosed)}")
    if unclosed:
        failures.append(f"{len(unclosed)} sessions that ended more than {gap} before the watermark are "
                        f"not in session-events, e.g. {unclosed[0]}")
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
