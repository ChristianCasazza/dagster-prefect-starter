"""Landing: copy each seed CSV in as it is, every column as text.

One ``@multi_asset`` produces both landing tables, one ``AssetSpec`` each.
The specs are built from a single template to show the three ways to reuse
a spec (each returns a new spec; an ``AssetSpec`` is immutable):

* ``replace_attributes`` overwrites the attributes you pass;
* ``merge_attributes`` adds to metadata, tags, kinds, owners and deps;
* ``dg.map_asset_specs`` applies a function to every spec in a list.

The specs are built inside a function: a spec left at module scope under
``defs/`` would be registered as an asset of its own. Each table passes the
write guard before it is yielded, so a seed that shrank keeps the old file.
"""

import dagster as dg

from starter.guards import guard_row_count
from starter.resources import LocalStorage

SEEDS = {
    "countries_landing": ("countries.csv", "seeds/countries.csv as written."),
    "cities_landing": ("cities.csv", "seeds/cities.csv as written."),
}


def _landing_specs() -> list[dg.AssetSpec]:
    template = dg.AssetSpec(
        "landing_template",
        group_name="landing",
        kinds={"csv", "polars"},
        tags={"cadence": "daily"},
        # Without an IO manager key a spec-based multi_asset output carries
        # no value (Dagster type Nothing): only MaterializeResult is allowed.
    ).with_io_manager_key("io_manager")
    specs = [
        template.replace_attributes(key=key, description=description)
        for key, (_, description) in SEEDS.items()
    ]
    return list(
        dg.map_asset_specs(
            lambda spec: spec.merge_attributes(
                metadata={"source": f"seeds/{SEEDS[spec.key.path[-1]][0]}"}
            ),
            specs,
        )
    )


@dg.multi_asset(specs=_landing_specs(), can_subset=True)
def seed_landing(context: dg.AssetExecutionContext, storage: LocalStorage):
    # can_subset=True: a run may select one landing table; produce only those.
    for key in context.selected_asset_keys:
        name = key.to_user_string()
        frame = storage.read_seed(SEEDS[name][0])
        guard_row_count(context, frame, key=key)  # several keys here, so name the one
        yield dg.Output(frame, output_name=name)
