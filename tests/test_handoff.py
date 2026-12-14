"""The Dagster side of the Prefect handoff, with no Prefect installed: the
sensor posts to a tiny local HTTP server that records what it receives."""

import json
import os
import threading
import time
from http.server import BaseHTTPRequestHandler, HTTPServer

import dagster as dg
import pytest
import yaml

from starter.defs.handoff import temperatures_to_prefect
from starter.shared import HANDOFF_EVENT, HANDOFF_RESOURCE, PROJECT_ROOT


@pytest.fixture
def prefect_api(monkeypatch):
    """A fake Prefect API: records POST bodies; answers the two direct-run calls."""
    received = []

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            self._answer({"id": "dep-1"})

        def do_POST(self):
            body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            received.append((self.path, body))
            self._answer(None if self.path.endswith("/events") else {"name": "brave-run"})

        def _answer(self, payload):
            data = json.dumps(payload).encode() if payload else b""
            self.send_response(200 if payload else 204)
            self.end_headers()
            self.wfile.write(data)

        def log_message(self, *args):
            pass

    server = HTTPServer(("127.0.0.1", 0), Handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    monkeypatch.setenv("PREFECT_API_URL", f"http://127.0.0.1:{server.server_port}/api")
    monkeypatch.delenv("HANDOFF_DEPLOYMENT", raising=False)
    yield received
    server.shutdown()


@pytest.fixture
def env(tmp_path, monkeypatch):
    """A persistent test instance, the code location writing into tmp_path."""
    monkeypatch.setenv("DATA_ROOT", str(tmp_path))
    monkeypatch.delenv("PREFECT_API_URL", raising=False)
    from starter.definitions import defs as load_defs

    defs = load_defs()
    with dg.instance_for_test() as instance:
        job = defs.resolve_job_def("temperatures_daily")

        def materialize(day):
            assert job.execute_in_process(partition_key=day, instance=instance).success

        def tick(cursor, started=None):  # started: when the sensor was switched on
            context = dg.build_sensor_context(
                instance=instance, cursor=cursor, definitions=defs, last_sensor_start_time=started
            )
            data = temperatures_to_prefect.evaluate_tick(context)
            return data.skip_message, data.cursor

        yield materialize, tick


def test_first_tick_does_not_replay_history(env, prefect_api):
    materialize, tick = env
    materialize("2026-12-02")  # before the sensor was started
    started = time.time()
    materialize("2026-12-03")  # after the start, before the first tick
    message, cursor = tick(None, started)
    assert message == "Handed off to Prefect: 2026-12-03."
    assert [body[0]["payload"]["day"] for _, body in prefect_api] == ["2026-12-03"]
    assert tick(cursor)[0] == "Handed off to Prefect: nothing new."


def test_hands_off_each_checked_day_once_and_again_after_a_rerun(env, prefect_api):
    materialize, tick = env
    _, cursor = tick(None)
    materialize("2026-12-03")
    materialize("2026-12-04")  # two days between ticks: both are handed off
    message, cursor = tick(cursor)
    assert message == "Handed off to Prefect: 2026-12-03, 2026-12-04."
    assert [body[0]["payload"]["day"] for _, body in prefect_api] == ["2026-12-03", "2026-12-04"]
    path, body = prefect_api[0]
    assert path == "/api/events" and body[0]["event"] == HANDOFF_EVENT

    assert tick(cursor)[0] == "Handed off to Prefect: nothing new."
    materialize("2026-12-03")  # a re-run is new data: handed off again, new event id
    message, cursor = tick(cursor)
    assert message == "Handed off to Prefect: 2026-12-03."
    assert prefect_api[2][1][0]["id"] != prefect_api[0][1][0]["id"]


def test_not_configured_skips_and_keeps_the_day(env, prefect_api, monkeypatch):
    materialize, tick = env
    _, cursor = tick(None)
    materialize("2026-12-05")
    url = os.environ["PREFECT_API_URL"]
    monkeypatch.delenv("PREFECT_API_URL")
    message, cursor = tick(cursor)
    assert message.startswith("Prefect not configured: PREFECT_API_URL is not set")
    assert prefect_api == []
    monkeypatch.setenv("PREFECT_API_URL", url)  # configured later: the waiting day goes out
    assert tick(cursor)[0] == "Handed off to Prefect: 2026-12-05."


def test_direct_deployment_run_alternative(env, prefect_api, monkeypatch):
    materialize, tick = env
    _, cursor = tick(None)
    monkeypatch.setenv("HANDOFF_DEPLOYMENT", "daily-temperature-briefing/served")
    materialize("2026-12-06")
    tick(cursor)
    path, body = prefect_api[0]
    assert path == "/api/deployments/dep-1/create_flow_run"
    assert body["parameters"] == {"day": "2026-12-06"} and body["idempotency_key"]


def test_sensor_ships_stopped():
    assert temperatures_to_prefect.default_status == dg.DefaultSensorStatus.STOPPED


def test_prefect_yaml_trigger_listens_for_this_event():
    """prefect.yaml repeats the event name (YAML cannot import it): keep them equal."""
    config = yaml.safe_load((PROJECT_ROOT / "prefect.yaml").read_text())
    (trigger,) = config["deployments"][0]["triggers"]
    assert trigger["expect"] == [HANDOFF_EVENT]
    assert trigger["match"] == {"prefect.resource.id": HANDOFF_RESOURCE}
    assert trigger["parameters"] == {"day": "{{ event.payload.day }}"}
