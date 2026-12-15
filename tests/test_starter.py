"""Load the code location and run it end to end into a temporary directory.

Offline: every input is a file under ``seeds/``.
"""

import logging
import shutil
from datetime import UTC, datetime
from pathlib import Path

import dagster as dg
import polars as pl
import pytest

from starter.defs.automation import failed_runs_to_file
from starter.defs.clean.countries import countries
from starter.defs.landing.seeds import seed_landing
from starter.defs.landing.temperatures import LandingConfig, temperatures_landing
from starter.io_manager import ParquetIOManager
from starter.resources import LocalStorage

SEEDS = Path(__file__).resolve().parents[1] / "seeds"


@pytest.fixture(scope="module")
def data_root(tmp_path_factory) -> Path:
    root = tmp_path_factory.mktemp("data")
    mp = pytest.MonkeyPatch()
    mp.setenv("DATA_ROOT", str(root))  # read by defs/resources.py at load
    yield root
    mp.undo()


@pytest.fixture(scope="module")
def defs(data_root) -> dg.Definitions:
    from starter.definitions import defs

    return defs()


def test_definitions_load(defs):
    graph = defs.resolve_asset_graph()
    keys = {k.to_user_string() for k in graph.get_all_asset_keys()}
    assert keys == {
        "countries_landing",
        "cities_landing",
        "countries",
        "cities",
        "capital_cities",
        "cities_by_continent",
        "temperatures_landing",
        "temperatures",
        "temperatures_published",
    }
    checks = {k.name for k in graph.asset_check_keys}
    assert checks == {
        "countries_iso3_is_a_key",
        "cities_keys_not_null",
        "temperatures_date_city_is_a_key",
    }
    for name in ("daily_refresh_schedule", "temperatures_daily_schedule"):
        assert defs.resolve_schedule_def(name).default_status == dg.DefaultScheduleStatus.STOPPED
    for name in ("serving_automation_sensor", "failed_runs_to_file"):
        assert defs.resolve_sensor_def(name).default_status == dg.DefaultSensorStatus.STOPPED


def test_specs_built_from_one_template(defs):
    graph = defs.resolve_asset_graph()
    landing = graph.get(dg.AssetKey("cities_landing"))
    assert landing.group_name == "landing"
    assert landing.tags["cadence"] == "daily"
    assert landing.metadata["source"] == "seeds/cities.csv"
    schema = graph.get(dg.AssetKey("countries")).metadata["dagster/column_schema"]
    assert [c.name for c in schema.columns] == ["iso3", "country_name", "continent", "capital"]


def test_daily_job_end_to_end(defs, data_root):
    job = defs.resolve_job_def("daily_refresh")
    result = job.execute_in_process(instance=dg.DagsterInstance.ephemeral())
    assert result.success
    checks = result.get_asset_check_evaluations()
    assert len(checks) == 2 and all(c.passed for c in checks)

    capitals = pl.read_parquet(data_root / "warehouse" / "capital_cities.parquet")
    assert capitals.height == 14
    assert capitals["latitude"].null_count() == 0
    cities = pl.read_parquet(data_root / "warehouse" / "cities.parquet")
    assert cities.filter(~pl.col("has_location"))["city"].to_list() == ["Lagos"]


def test_every_partition(defs, data_root):
    job = defs.resolve_implicit_global_asset_job_def()
    instance = dg.DagsterInstance.ephemeral()
    total = 0
    for key in defs.resolve_assets_def("cities_by_continent").partitions_def.get_partition_keys():
        result = job.execute_in_process(
            asset_selection=[dg.AssetKey("cities_by_continent")],
            partition_key=key,
            instance=instance,
        )
        assert result.success
        part = pl.read_parquet(data_root / "warehouse" / "cities_by_continent" / f"{key}.parquet")
        assert part.height > 0, key
        total += part.height
    assert total == 17


def test_daily_partitions_backfill(defs, data_root):
    """One run per day, as `make backfill` does: one file per day, key check per run."""
    job = defs.resolve_job_def("temperatures_daily")
    instance = dg.DagsterInstance.ephemeral()
    days = job.partitions_def.get_partition_keys()
    assert days[0] == "2026-12-01" and days[-1] == "2026-12-07"
    for day in days:
        result = job.execute_in_process(partition_key=day, instance=instance)
        assert result.success
        assert all(c.passed for c in result.get_asset_check_evaluations())
        part = pl.read_parquet(data_root / "warehouse" / "temperatures" / f"{day}.parquet")
        assert part.height == 4 and part["date"].unique().cast(pl.Utf8).to_list() == [day]


def test_schedule_requests_the_latest_day(defs):
    schedule = defs.resolve_schedule_def("temperatures_daily_schedule")
    tick = datetime(2026, 12, 5, 7, tzinfo=UTC)
    with dg.instance_for_test() as instance:
        context = dg.build_schedule_context(instance=instance, scheduled_execution_time=tick)
        requests = schedule.evaluate_tick(context).run_requests
    assert [r.partition_key for r in requests] == ["2026-12-04"]


def test_guard_compares_a_partition_with_itself(tmp_path):
    """A small day after a large one passes; the same day shrinking fails."""
    seeds = tmp_path / "seeds"
    shutil.copytree(SEEDS, seeds)
    rows = (seeds / "temperatures.csv").read_text().splitlines()
    day1 = [r for r in rows if r.startswith("2026-12-01")]
    day2 = [r for r in rows if r.startswith("2026-12-02")][:1]  # one city only
    (seeds / "temperatures.csv").write_text("\n".join([rows[0], *day1, *day2]) + "\n")
    storage = LocalStorage(data_dir=str(tmp_path / "data"), seeds_dir=str(seeds))
    job = dg.Definitions(
        assets=[temperatures_landing],
        jobs=[dg.define_asset_job("landing", selection=[temperatures_landing])],
        resources={"storage": storage, "io_manager": ParquetIOManager(storage=storage)},
    ).resolve_job_def("landing")
    instance = dg.DagsterInstance.ephemeral()
    assert job.execute_in_process(partition_key="2026-12-01", instance=instance).success
    assert job.execute_in_process(partition_key="2026-12-02", instance=instance).success

    (seeds / "temperatures.csv").write_text("\n".join([rows[0], day1[0]]) + "\n")
    result = job.execute_in_process(
        partition_key="2026-12-01", instance=instance, raise_on_error=False
    )
    assert not result.success
    failure = result.failure_data_for_node("temperatures_landing")
    assert "temperatures_landing [2026-12-01]: 1 rows, down from 4" in failure.error.message
    assert retries(result) == 0  # a refusal is not retried, despite the retry policy


def test_guard_first_run_is_info_temporary_instance_is_warning(tmp_path):
    """No history on a persistent instance is a first run (INFO); on a
    temporary instance it will never have history (WARNING)."""
    storage = LocalStorage(data_dir=str(tmp_path / "data"), seeds_dir=str(SEEDS))
    job = dg.Definitions(
        assets=[temperatures_landing],
        jobs=[dg.define_asset_job("landing", selection=[temperatures_landing])],
        resources={"storage": storage, "io_manager": ParquetIOManager(storage=storage)},
    ).resolve_job_def("landing")

    def guard_lines(instance) -> dict[str, int]:
        run = job.execute_in_process(partition_key="2026-12-01", instance=instance)
        return {
            entry.user_message: entry.level
            for entry in instance.all_logs(run.run_id)
            if "shrink check skipped" in entry.user_message
        }

    with dg.instance_for_test() as persistent:  # sets DAGSTER_HOME
        lines = guard_lines(persistent)
        assert list(lines.values()) == [logging.INFO], lines
        assert "first run" in next(iter(lines))
    lines = guard_lines(dg.DagsterInstance.ephemeral())
    assert list(lines.values()) == [logging.WARNING], lines
    assert "temporary" in next(iter(lines))


def test_write_guard_refuses_a_large_shrink(tmp_path):
    """The same assets, with resources pointing at a copy of the seeds:
    swapping resources is how you test an asset in isolation."""
    seeds = tmp_path / "seeds"
    shutil.copytree(SEEDS, seeds)
    storage = LocalStorage(data_dir=str(tmp_path / "data"), seeds_dir=str(seeds))
    defs = dg.Definitions(
        assets=[seed_landing, countries],
        resources={"storage": storage, "io_manager": ParquetIOManager(storage=storage)},
    )
    job = defs.resolve_implicit_global_asset_job_def()
    selection = [dg.AssetKey("countries_landing"), dg.AssetKey("countries")]
    instance = dg.DagsterInstance.ephemeral()
    assert job.execute_in_process(asset_selection=selection, instance=instance).success

    lines = (seeds / "countries.csv").read_text().splitlines()
    (seeds / "countries.csv").write_text("\n".join(lines[:3]) + "\n")  # 14 rows -> 2
    result = job.execute_in_process(
        asset_selection=selection, instance=instance, raise_on_error=False
    )
    assert not result.success
    failure = result.failure_data_for_node("seed_landing")
    assert "countries_landing: 2 rows, down from 14" in failure.error.message
    assert pl.read_parquet(storage.table_path("countries_landing")).height == 14  # kept


def landing_job(storage: LocalStorage) -> dg.JobDefinition:
    """temperatures_landing alone, with the given storage."""
    return dg.Definitions(
        assets=[temperatures_landing],
        jobs=[dg.define_asset_job("landing", selection=[temperatures_landing])],
        resources={"storage": storage, "io_manager": ParquetIOManager(storage=storage)},
    ).resolve_job_def("landing")


def retries(result) -> int:
    return sum(e.event_type_value == "STEP_UP_FOR_RETRY" for e in result.all_events)


class FlakyStorage(LocalStorage):
    """Its first read fails, as a file share or an API sometimes does."""

    def read_seed(self, filename: str) -> pl.DataFrame:
        READS.append(filename)
        if len(READS) == 1:
            raise OSError("simulated: the file share did not answer")
        return super().read_seed(filename)


READS: list[str] = []


def test_a_transient_read_failure_is_retried(tmp_path):
    """The retry policy runs the step again in the same run; the second read works."""
    storage = FlakyStorage(data_dir=str(tmp_path / "data"), seeds_dir=str(SEEDS))
    result = landing_job(storage).execute_in_process(
        partition_key="2026-12-01", instance=dg.DagsterInstance.ephemeral()
    )
    assert result.success
    assert len(READS) == 2 and retries(result) == 1
    assert pl.read_parquet(storage.table_path("temperatures_landing", "2026-12-01")).height == 4


def test_run_config_picks_the_file_for_one_run(tmp_path):
    """Default config lands the usual seed; a run can name another file."""
    seeds = tmp_path / "seeds"
    shutil.copytree(SEEDS, seeds)
    text = (seeds / "temperatures.csv").read_text()
    (seeds / "temperatures_resent.csv").write_text(text + "2026-12-01,Oslo,-4.0,1.0\n")
    storage = LocalStorage(data_dir=str(tmp_path / "data"), seeds_dir=str(seeds))
    job, instance = landing_job(storage), dg.DagsterInstance.ephemeral()
    output = storage.table_path("temperatures_landing", "2026-12-01")

    assert job.execute_in_process(partition_key="2026-12-01", instance=instance).success
    assert pl.read_parquet(output).height == 4
    config = dg.RunConfig(
        {"temperatures_landing": LandingConfig(seed_file="temperatures_resent.csv")}
    )
    assert job.execute_in_process(
        partition_key="2026-12-01", instance=instance, run_config=config
    ).success
    assert pl.read_parquet(output).height == 5


def test_failed_run_sensor_writes_one_line(defs, tmp_path):
    """A failed run, handed to the sensor with Dagster's test helper."""
    instance = dg.DagsterInstance.ephemeral()
    published = defs.resolve_implicit_global_asset_job_def()
    result = published.execute_in_process(  # refuses: no key check ran in this run
        asset_selection=[dg.AssetKey("temperatures_published")],
        partition_key="2026-12-03",
        instance=instance,
        raise_on_error=False,
    )
    assert not result.success
    storage = LocalStorage(data_dir=str(tmp_path), seeds_dir=str(SEEDS))
    context = dg.build_run_status_sensor_context(
        sensor_name="failed_runs_to_file",
        dagster_event=result.get_run_failure_event(),
        dagster_instance=instance,
        dagster_run=result.dagster_run,
        resources={"storage": storage},
    ).for_run_failure()
    failed_runs_to_file(context)
    lines = (tmp_path / "alerts" / "failed_runs.log").read_text().splitlines()
    assert len(lines) == 1
    assert f"[2026-12-03] run {result.run_id}: Execution of run" in lines[0]
