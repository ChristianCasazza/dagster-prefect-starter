"""The published record: what lets a consumer trust a day of temperatures.

Dagster writes it only after the day's key check passed, in the same run.
``read_published`` is the one way a consumer (the Prefect flow) reads a day.
No Prefect needed here.
"""

import shutil
from pathlib import Path

import dagster as dg
import pytest

from starter.defs.clean.temperatures import temperatures, temperatures_date_city_is_a_key
from starter.defs.landing.temperatures import temperatures_landing
from starter.defs.serving.temperatures_published import temperatures_published
from starter.io_manager import ParquetIOManager
from starter.resources import LocalStorage
from starter.shared import NotPublished, published_path, read_published

SEEDS = Path(__file__).resolve().parents[1] / "seeds"
DAY = "2026-12-04"


@pytest.fixture
def project(tmp_path):
    """The temperatures chain over a private copy of the seeds."""
    seeds, data = tmp_path / "seeds", tmp_path / "data"
    shutil.copytree(SEEDS, seeds)
    storage = LocalStorage(data_dir=str(data), seeds_dir=str(seeds))
    chain = [temperatures_landing, temperatures, temperatures_published]
    defs = dg.Definitions(
        assets=chain,
        asset_checks=[temperatures_date_city_is_a_key],
        jobs=[
            dg.define_asset_job("daily", selection=chain),
            dg.define_asset_job("publish_alone", selection=[temperatures_published]),
        ],
        resources={"storage": storage, "io_manager": ParquetIOManager(storage=storage)},
    )
    with dg.instance_for_test() as instance:

        def run(job="daily"):
            return defs.resolve_job_def(job).execute_in_process(
                partition_key=DAY, instance=instance, raise_on_error=False
            )

        def add_duplicate_row():
            with (seeds / "temperatures.csv").open("a") as f:
                f.write(f"{DAY},Berlin,9.9,9.9\n")

        yield data, run, add_duplicate_row


def test_a_checked_day_is_published(project):
    data, run, _ = project
    assert run().success
    _, record = read_published(data, "temperatures", DAY)
    assert record["rows"] == 4 and record["partition"] == DAY and record["dagster_run_id"]


def test_a_day_that_fails_its_check_is_not_published(project):
    data, run, add_duplicate_row = project
    add_duplicate_row()
    result = run()
    assert not result.success
    # The blocking check failed, so the publishing step never ran ...
    assert [e.step_key for e in result.all_events if e.is_step_failure] == [
        "temperatures_temperatures_date_city_is_a_key"
    ]
    # ... the bad file is on disk, but there is no record, so nobody may read it.
    assert (data / "warehouse" / "temperatures" / f"{DAY}.parquet").exists()
    assert not published_path(data, "temperatures", DAY).exists()
    with pytest.raises(NotPublished, match="is not published"):
        read_published(data, "temperatures", DAY)


def test_a_bad_rerun_of_a_published_day_is_refused(project):
    """The old record stays, but its fingerprint no longer matches the file."""
    data, run, add_duplicate_row = project
    assert run().success
    add_duplicate_row()
    assert not run().success
    assert published_path(data, "temperatures", DAY).exists()
    with pytest.raises(NotPublished, match="changed after it was published"):
        read_published(data, "temperatures", DAY)


def test_publishing_alone_is_refused(project):
    """Without the check in the same run, nothing proves the file is good."""
    data, run, _ = project
    assert run().success
    published_path(data, "temperatures", DAY).unlink()
    result = run("publish_alone")
    assert not result.success
    message = result.failure_data_for_node("temperatures_published").error.message
    assert "the key check did not pass in this run" in message
    assert not published_path(data, "temperatures", DAY).exists()
