"""Load the code location and run it end to end into a temporary directory.

Offline: every input is a file under ``seeds/``.
"""

import shutil
from pathlib import Path

import dagster as dg
import polars as pl
import pytest

from starter.defs.clean.countries import countries
from starter.defs.landing.seeds import seed_landing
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
    }
    checks = {k.name for k in graph.asset_check_keys}
    assert checks == {"countries_iso3_is_a_key", "cities_keys_not_null"}
    schedule = defs.resolve_schedule_def("daily_refresh_schedule")
    assert schedule.default_status == dg.DefaultScheduleStatus.STOPPED
    sensor = defs.resolve_sensor_def("serving_automation_sensor")
    assert sensor.default_status == dg.DefaultSensorStatus.STOPPED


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
