"""What Dagster and Prefect agree on, with no orchestrator imports.

Dagster writes the curated tables; the Prefect flows in ``starter_prefect``
read them. Both find the files through these functions, and both use the
same name for the handoff event, so neither side hard-codes the other's
layout. Importing this module imports neither Dagster nor Prefect.
"""

import hashlib
import json
import os
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[2]

# The custom event the Dagster sensor sends when a day of `temperatures` is
# published (see `publish` below); Prefect deployments trigger on it.
HANDOFF_EVENT = "dagster.temperatures.day_ready"
HANDOFF_RESOURCE = "dagster.asset.temperatures"


def data_root() -> Path:
    """Root of Dagster's outputs: ``$DATA_ROOT``, default ``<repo>/data``."""
    return Path(os.environ.get("DATA_ROOT", str(PROJECT_ROOT / "data")))


def table_path(data_dir: str | Path, asset: str, partition: str | None = None) -> Path:
    """``<data_dir>/warehouse/<asset>.parquet``, or one file per partition
    under ``<data_dir>/warehouse/<asset>/``."""
    base = Path(data_dir) / "warehouse"
    if partition is None:
        return base / f"{asset}.parquet"
    return base / asset / f"{partition}.parquet"


def actions_root() -> Path:
    """Where the Prefect flows write (briefings, outbox): ``$ACTIONS_ROOT``,
    default ``<data root>/actions``. Never inside ``warehouse/``."""
    return Path(os.environ.get("ACTIONS_ROOT", str(data_root() / "actions")))


# --- Published records: the contract between Dagster and its consumers -----
# Dagster writes one small JSON record per day AFTER that day's check passed.
# It holds a fingerprint (SHA-256) of the exact Parquet file that was checked.
# A consumer reads a day only through `read_published`, which refuses a day
# with no record, and a file that changed since it was checked.


class NotPublished(Exception):
    """The day has no published record, or its file changed since the record."""


def published_path(data_dir: str | Path, asset: str, partition: str) -> Path:
    """``<data_dir>/published/<asset>/<partition>.json``."""
    return Path(data_dir) / "published" / asset / f"{partition}.json"


def publish(data_dir: str | Path, asset: str, partition: str, **details) -> dict:
    """Write the record for one partition's file and return it. Written to a
    temporary name and renamed, so a reader never sees half a record."""
    data = table_path(data_dir, asset, partition).read_bytes()
    record = {
        "asset": asset,
        "partition": partition,
        "sha256": hashlib.sha256(data).hexdigest(),
        **details,
    }
    path = published_path(data_dir, asset, partition)
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix(".json.tmp")
    temporary.write_text(json.dumps(record, indent=2) + "\n")
    temporary.replace(path)
    return record


def read_published(data_dir: str | Path, asset: str, partition: str) -> tuple[bytes, dict]:
    """The bytes of a published file and its record. The bytes returned are
    the bytes that were fingerprinted here, so the caller parses exactly what
    was verified."""
    record_path = published_path(data_dir, asset, partition)
    file_path = table_path(data_dir, asset, partition)
    if not record_path.exists() or not file_path.exists():
        raise NotPublished(
            f"{asset} {partition} is not published: no record at {record_path}. "
            f"Dagster writes it after the day's check passes "
            f"(make backfill DAYS={partition})."
        )
    record = json.loads(record_path.read_text())
    data = file_path.read_bytes()
    if hashlib.sha256(data).hexdigest() != record["sha256"]:
        raise NotPublished(
            f"{asset} {partition}: {file_path} changed after it was published "
            f"(Dagster run {record.get('dagster_run_id', 'unknown')}). The newer file "
            f"has not passed its check; look at the latest Dagster run for that day."
        )
    return data, record
