"""Project conventions, checked on the loaded definitions.

Dagster accepts a few mistakes silently: a misspelled key in ``deps=[...]``
becomes a stray external asset in group ``default``, and a missing
``io_manager`` resource falls back to pickling outputs into the instance's
storage. These tests turn such slips into failures.
"""

import dagster as dg
import pytest

from starter.definitions import defs as load_defs
from starter.io_manager import ParquetIOManager

LAYERS = {"landing", "clean", "serving"}


@pytest.fixture(scope="module")
def defs() -> dg.Definitions:
    return load_defs()


@pytest.fixture(scope="module")
def assets(defs) -> dict:
    graph = defs.resolve_asset_graph()
    return {key.to_user_string(): graph.get(key) for key in graph.get_all_asset_keys()}


def test_every_asset_is_in_a_layer(assets):
    """A typo in deps=[...] shows up here as {'<typo>': 'default'}."""
    assert {name: a.group_name for name, a in assets.items() if a.group_name not in LAYERS} == {}


def test_every_asset_has_a_description(assets):
    assert [name for name, a in assets.items() if not a.description] == []


def test_every_clean_table_has_a_key_check(defs, assets):
    checked = {
        c.asset_key.to_user_string()
        for c in defs.resolve_asset_graph().asset_check_keys
        if "key" in c.name
    }
    clean = {name for name, a in assets.items() if a.group_name == "clean"}
    assert clean - checked == set()


def test_default_io_manager_writes_parquet(defs):
    assert isinstance(defs.resources.get("io_manager"), ParquetIOManager)
