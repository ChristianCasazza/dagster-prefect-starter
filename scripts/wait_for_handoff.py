"""Wait until Prefect has started a briefing run for one day, then print it.

    python scripts/wait_for_handoff.py --day 2026-12-03 --since 2026-12-15T10:00:00Z
        [--url http://127.0.0.1:47231/api] [--timeout 120]

`make handoff-demo` calls it after switching the sensor on and building the
day. It asks the Prefect API every 5 seconds for a flow run that was created
after --since with that day as its parameter. The sensor ticks every 30
seconds, so the run usually shows up within a minute. It then waits until the run
has settled (Completed, Paused for approval, or Failed). Standard library only.
Exit 0 when the run is found, 1 when the wait ran out, 3 when Prefect did not
answer.
"""

import argparse
import json
import sys
import time
import urllib.error
import urllib.request

# State types that mean "not settled yet". Types, not names: one type has several
# names (a PENDING run can be called Pending or Submitting).
STILL_GOING = {"SCHEDULED", "PENDING", "RUNNING"}  # wait for Completed, Paused or Failed

NOT_FOUND = """
No briefing run for {day} appeared within {timeout} seconds. Check, in order:
  1. Is the flow being served?        make prefect-serve   (in its own terminal)
  2. Was Dagster started with make?   make dev             (it tells Dagster where Prefect is)
  3. What did the sensor's tick say?  make check           (or the UI: Automation, temperatures_to_prefect)
"""


def recent_runs(url: str) -> list[dict]:
    body = json.dumps({"limit": 50, "sort": "START_TIME_DESC"}).encode()
    request = urllib.request.Request(
        url.rstrip("/") + "/flow_runs/filter", body, {"Content-Type": "application/json"}
    )
    with urllib.request.urlopen(request, timeout=10) as response:
        return json.loads(response.read())


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--url", default="http://127.0.0.1:47231/api")
    parser.add_argument("--day", required=True)
    parser.add_argument("--since", required=True, help="UTC time, like 2026-12-15T10:00:00Z")
    parser.add_argument("--timeout", type=int, default=120)
    args = parser.parse_args(argv)

    since = args.since.rstrip("Z")  # timestamps in one format compare as text
    print(f"Waiting up to {args.timeout} s for Prefect to start a briefing for {args.day} ...")
    deadline = time.time() + args.timeout
    while True:
        try:
            runs = recent_runs(args.url)
        except (urllib.error.URLError, OSError) as error:
            print(f"Prefect did not answer at {args.url}: {error}")
            print("Start it first: make prefect-server (in its own terminal).")
            return 3
        for run in runs:
            started_by_handoff = run["created"][:19] >= since[:19]
            if started_by_handoff and run["parameters"].get("day") == args.day:
                if run["state_type"] in STILL_GOING and time.time() < deadline:
                    break  # found, but not settled yet: look again in 5 seconds
                print(
                    f"Handed off: flow run '{run['name']}' for {args.day} is {run['state_name']}."
                )
                if run["state_name"] == "Paused":
                    print(f"It waits for approval: make prefect-approve RUN={run['id']}")
                else:
                    print("See its progress: make prefect-runs")
                return 0
        if time.time() >= deadline:
            print(NOT_FOUND.format(day=args.day, timeout=args.timeout))
            return 1
        time.sleep(5)


if __name__ == "__main__":
    sys.exit(main())
