#!/usr/bin/env python3
"""Check the Kascada + Koral stack's outputs after koral/kill-test.sh (KOR-45: "a broker
or job kill and restart loses no data"). Run from deploy/:

    python3 koral/verify.py arcstream-koral

1. Every raw event reaches unified-events (at-least-once: repeats are counted and allowed,
   losses are not).
2. The live profiles equal those of a fresh, uninterrupted run of the same SQL over the
   same unified-events: the last profile published per user, compared on every field that
   does not depend on how far event time has advanced (the 1/7/30/90-day counts and the
   closed-session average change as time passes, and the reference run reads to the end
   of time).
"""
import json
import pathlib
import subprocess
import sys
import uuid

PROJECT = sys.argv[1] if len(sys.argv) > 1 else "arcstream-koral"
NETWORK = f"{PROJECT}_default"
KCAT = "edenhill/kcat:1.7.1"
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


def reference_profiles():
    """Run deploy/koral/profiles.sql afresh, bounded to the input there is now, into a
    topic of its own, and return what it published."""
    topic = f"reference-profiles-{uuid.uuid4().hex[:8]}"
    sql = (pathlib.Path(__file__).parent / "profiles.sql").read_text()
    sql = sql.replace("'scan.startup.mode' = 'earliest-offset'",
                      "'scan.startup.mode' = 'earliest-offset', 'scan.bounded.mode' = 'latest-offset'")
    sql = sql.replace("'topic' = 'profile-updates'", f"'topic' = '{topic}'")
    job = pathlib.Path("/tmp") / f"{topic}.sql"
    job.write_text(sql)
    subprocess.run(
        ["docker", "run", "--rm", "--network", NETWORK, "-v", f"{job}:/job/job.sql:ro",
         "--tmpfs", "/state", "koral:main"],
        check=True, capture_output=True,
    )
    job.unlink()
    return read(topic)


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

    live = latest(read("profile-updates"))
    reference = latest(reference_profiles())
    print(f"profiles: live {len(live)}, reference {len(reference)}")
    if live.keys() != reference.keys():
        failures.append(f"profiles differ in users: live only {len(live.keys() - reference.keys())}, "
                        f"reference only {len(reference.keys() - live.keys())}")
    differing = []
    for key in live.keys() & reference.keys():
        fields = {f for f in reference[key] if f not in TIME_DEPENDENT and live[key].get(f) != reference[key][f]}
        if fields:
            differing.append((key, sorted(fields)))
    if differing:
        key, fields = differing[0]
        failures.append(f"{len(differing)} profiles differ from the reference, e.g. {key} in {fields}: "
                        f"live {[live[key][f] for f in fields]}, reference {[reference[key][f] for f in fields]}")

    if failures:
        print("FAILED")
        for f in failures:
            print(" -", f)
        sys.exit(1)
    print("OK: no raw event lost; every profile equals the uninterrupted reference")


if __name__ == "__main__":
    main()
