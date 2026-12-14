"""Start or stop a sensor through a Dagster webserver's GraphQL API, as the
UI's toggle does. Works against `make dev` and the container stack.

    python deploy/sensor.py --url http://127.0.0.1:43117 start temperatures_to_prefect

Standard library only. Exit 0 when the sensor ends in the requested state.
"""

import argparse
import json
import sys
import urllib.request

MUTATIONS = {
    "start": "mutation($s: SensorSelector!) { startSensor(sensorSelector: $s) { __typename "
    "... on Sensor { sensorState { status } } ... on PythonError { message } } }",
    "stop": "mutation($s: SensorSelector!) { stopSensor(sensorSelector: $s) { __typename "
    "... on StopSensorMutationResult { instigationState { status } } "
    "... on PythonError { message } } }",
}


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--url", default="http://127.0.0.1:43117", help="webserver base URL")
    parser.add_argument("--location", default="dagster_builder")
    parser.add_argument("action", choices=sorted(MUTATIONS))
    parser.add_argument("sensor")
    args = parser.parse_args(argv)
    selector = {
        "repositoryLocationName": args.location,
        "repositoryName": "__repository__",  # the name dg and Definitions give the repository
        "sensorName": args.sensor,
    }
    body = json.dumps({"query": MUTATIONS[args.action], "variables": {"s": selector}}).encode()
    request = urllib.request.Request(
        args.url.rstrip("/") + "/graphql", body, {"Content-Type": "application/json"}
    )
    with urllib.request.urlopen(request, timeout=30) as response:
        result = next(iter(json.load(response)["data"].values()))
    state = result.get("sensorState") or result.get("instigationState") or {}
    print(f"{args.sensor}: {state.get('status') or result.get('message', result)}")
    return 0 if state.get("status") == ("RUNNING" if args.action == "start" else "STOPPED") else 1


if __name__ == "__main__":
    sys.exit(main())
