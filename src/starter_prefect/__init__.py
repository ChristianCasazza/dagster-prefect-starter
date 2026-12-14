"""Prefect flows downstream of the Dagster pipeline (optional: ``uv sync --group prefect``).

Dagster owns the data: it builds and checks the curated tables. These flows
own actions on that data. They only read Dagster's Parquet files (through
``starter.shared``) and write their own outputs under ``ACTIONS_ROOT``.

* ``briefing.py``: the daily temperature briefing flow and its tasks;
* ``serve.py``: serve it with an event trigger, the one-process way to run it.

``prefect.yaml`` at the repository root deploys the same flow to a work pool.
"""
