"""Start or stop a sensor through a Dagster webserver's GraphQL API, as the
UI's toggle does. Works against `make dev` and any other Dagster webserver.

    python scripts/sensor.py --url http://127.0.0.1:3000 start temperatures_to_prefect

Standard library only. Exit 0 when the sensor ends in the requested state.
"""

import argparse
import json
import sys
import urllib.request

START = (
    "mutation($s: SensorSelector!) { startSensor(sensorSelector: $s) { __typename "
    "... on Sensor { sensorState { status } } ... on PythonError { message } } }"
)
# stopSensor takes the id of the sensor's stored state, not a selector (1.13.31),
# so stopping first asks for that id.
STATE = (
    "query($s: SensorSelector!) { sensorOrError(sensorSelector: $s) { __typename "
    "... on Sensor { sensorState { id selectorId } } ... on PythonError { message } } }"
)
STOP = (
    "mutation($id: String!, $sel: String!) { stopSensor(id: $id, jobSelectorId: $sel) { "
    "__typename ... on StopSensorMutationResult { instigationState { status } } "
    "... on PythonError { message } } }"
)


def graphql(url: str, query: str, variables: dict) -> dict:
    """One GraphQL call; returns the value of its single top-level field."""
    body = json.dumps({"query": query, "variables": variables}).encode()
    request = urllib.request.Request(
        url.rstrip("/") + "/graphql", body, {"Content-Type": "application/json"}
    )
    with urllib.request.urlopen(request, timeout=30) as response:
        return next(iter(json.load(response)["data"].values()))


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--url", default="http://127.0.0.1:3000", help="webserver base URL")
    parser.add_argument("--location", default="dagster_prefect_starter")
    parser.add_argument("action", choices=["start", "stop"])
    parser.add_argument("sensor")
    args = parser.parse_args(argv)
    selector = {
        "repositoryLocationName": args.location,
        "repositoryName": "__repository__",  # the name dg and Definitions give the repository
        "sensorName": args.sensor,
    }
    if args.action == "start":
        result = graphql(args.url, START, {"s": selector})
    else:
        result = graphql(args.url, STATE, {"s": selector})
        if state := result.get("sensorState"):
            result = graphql(args.url, STOP, {"id": state["id"], "sel": state["selectorId"]})
    state = result.get("sensorState") or result.get("instigationState") or {}
    print(f"{args.sensor}: {state.get('status') or result.get('message', result)}")
    return 0 if state.get("status") == ("RUNNING" if args.action == "start" else "STOPPED") else 1


if __name__ == "__main__":
    sys.exit(main())
