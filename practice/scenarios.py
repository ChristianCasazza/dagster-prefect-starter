"""The lab's scenarios, one ``Scenario`` each. See practice/README.md.

``edits`` are ``(file, old, new)`` replacements applied to the copy (``old``
must occur exactly once, or the lab refuses to start), or small functions
that take the copy's root and raise ``EditDoesNotApply`` when the tree is
not what they expect. ``tests/test_practice_lab.py`` applies every scenario
to a copy of the current tree, so a change to the project that breaks a
scenario fails the tests instead of rotting silently.

Log lines quoted below are real output of dagster 1.13.31 and, in the
scenarios marked ``prefect=True``, prefect 3.9.8 on this project
(timestamps, run ids and local paths trimmed).
"""

from dataclasses import dataclass
from pathlib import Path


class EditDoesNotApply(Exception):
    """The repository changed and a scenario's edit no longer matches it."""


@dataclass(frozen=True)
class Scenario:
    title: str
    symptom: str  # what the customer writes
    reproduce: list[str]  # commands, run inside the copy
    edits: list  # (file, old, new) or a function(tree)
    hints: list[str]  # from vague to specific
    solution: str  # root cause, evidence, fix, lesson
    dagster_home: bool = True  # write DAGSTER_HOME into the copy's .env
    # Needs the optional Prefect group (the copy's make targets install it).
    # Such scenarios may have no edit: the break is in how things are run.
    prefect: bool = False
    # What the scenario is about. Shown by `solve` only: in the list it would
    # give the answer away.
    area: str = ""


def shrink_countries_seed(tree: Path) -> None:
    """Keep the header and the first two countries of seeds/countries.csv."""
    path = tree / "seeds" / "countries.csv"
    lines = path.read_text().splitlines()
    if lines[0] != "iso3,country_name,continent,capital" or len(lines) != 15:
        raise EditDoesNotApply("seeds/countries.csv: expected a header and 14 rows")
    path.write_text("\n".join(lines[:3]) + "\n")


def add_resent_temperatures(tree: Path) -> None:
    """seeds/temperatures_resent.csv: the seed plus a second Berlin reading
    for 2026-12-03, as a source might re-send a day with a correction."""
    seed = tree / "seeds" / "temperatures.csv"
    text = seed.read_text()
    if "2026-12-03,Berlin," not in text or not text.endswith("\n"):
        raise EditDoesNotApply("seeds/temperatures.csv: expected a Berlin row for 2026-12-03")
    (tree / "seeds" / "temperatures_resent.csv").write_text(text + "2026-12-03,Berlin,0.6,5.1\n")


# The Prefect scenarios run three long-lived commands, one per terminal, in the
# copy (whose .env sets DEV_PORT=47252 and LOCAL_PREFECT_PORT=47251).
PREFECT_UP = [
    "make prefect-server                        # terminal 1: Prefect API and UI",
    "make prefect-serve                         # terminal 2: the served briefing flow",
    "make dev-handoff                           # terminal 3: Dagster, sensor configured",
]


SCENARIOS = [
    Scenario(
        title="The code location does not load",
        area="imports, code location",
        symptom="""
            Hi, after this morning's deploy the Dagster UI shows our code location
            in red and nothing can be launched. Nobody touched Dagster, we only
            merged a small refactor of the cities module. The error box says
            "ModuleNotFoundError". Can you tell us what is wrong?
        """,
        reproduce=["make check-defs"],
        edits=[
            (
                "src/starter/defs/clean/cities.py",
                "from starter.guards import guard_row_count",
                "from starter.guard import guard_row_count",
            )
        ],
        hints=[
            "A code location that does not load is an import problem until proven otherwise.",
            "`make check-defs` imports the code the way the code server does. Read the last frame of the stack trace.",
            "Look at the import lines of src/starter/defs/clean/cities.py and the file names in src/starter/.",
        ],
        solution="""
            Root cause: src/starter/defs/clean/cities.py imports `starter.guard`; the
            module is `starter.guards`.

            Evidence: `make check-defs` fails with
              ERROR - Validation failed for code location dagster_builder:
              ModuleNotFoundError: No module named 'starter.guard'
            and the last frame of the trace is
              from starter.guard import guard_row_count

            Fix: `from starter.guards import guard_row_count`; `make check-defs`
            then prints "All definitions loaded successfully."

            Lesson: every module under defs/ is imported when the location loads, so
            one bad import takes down the whole location, not just one asset. The
            UI's error is the same traceback the code server logged; read the last
            frame. Run `make check-defs` in CI so this never reaches a deploy.
        """,
    ),
    Scenario(
        title="A stray asset appears in group 'default'",
        area="`deps=`, convention tests",
        symptom="""
            We noticed a new asset called "citys" in the asset graph, in a group
            called "default", with no description and a materialize button that
            does nothing useful. capital_cities now points at it instead of at
            cities. `dg check defs` is green. Where did it come from?
        """,
        reproduce=[
            "make check-defs",
            "uv run dg list defs | grep -E 'citys|capital_cities'",
            "make test",
        ],
        edits=[
            (
                "src/starter/defs/serving/capital_cities.py",
                'deps=["countries", "cities"],',
                'deps=["countries", "citys"],',
            )
        ],
        hints=[
            "An asset nobody defined usually comes from a key that is referenced but not defined.",
            "Where can a key be referenced by name rather than by a Python object?",
            "Look at deps=[...] in src/starter/defs/serving/capital_cities.py, then run `make test`.",
        ],
        solution="""
            Root cause: a typo in `deps=["countries", "citys"]` in capital_cities.py.
            A key in deps= that no asset defines becomes an external asset; it
            loads fine, lands in group "default", and capital_cities loses its
            dependency on cities (so it may run before cities in the same job).

            Evidence: `dg list defs` shows `capital_cities ... citys` and a `citys`
            asset in group `default`; `make check-defs` passes. `make test` fails:
              E       AssertionError: assert {'citys': 'default'} == {}
              FAILED tests/test_conventions.py::test_every_asset_is_in_a_layer
            (also test_every_asset_has_a_description and test_definitions_load).

            Fix: `deps=["countries", "cities"]`; `make test` passes again.

            Lesson: Dagster accepts any key in deps=; only a convention test (or
            reading the graph) catches the typo. Keep tests/test_conventions.py.
        """,
    ),
    Scenario(
        title="The deploy fails at load after a tidy-up",
        area="resource keys",
        symptom="""
            Our deploy failed at the "load definitions" step after someone tidied up
            src/starter/defs/resources.py ("the io manager already has the storage,
            so it does not need its own key"). The message mentions 'storage' and
            'seed_landing'. Is the tidy-up wrong?
        """,
        reproduce=["make check-defs"],
        edits=[
            (
                "src/starter/defs/resources.py",
                'resources={"storage": storage, "io_manager": ParquetIOManager(storage=storage)}',
                'resources={"io_manager": ParquetIOManager(storage=storage)}',
            )
        ],
        hints=[
            "Which assets take a parameter named `storage`?",
            "A resource nested inside another resource is not registered under its own key.",
            "Compare the keys in defs/resources.py with the parameters of seed_landing.",
        ],
        solution="""
            Root cause: the `storage` key was removed from the Definitions'
            resources. The IO manager still holds a LocalStorage, but assets that
            declare `storage: LocalStorage` (seed_landing, temperatures_landing,
            capital_cities) ask for the key `storage`, which no longer exists.

            Evidence: `make check-defs` fails with
              dagster._core.errors.DagsterInvalidDefinitionError: resource with key
              'storage' required by op 'seed_landing' was not provided. Please
              provide a ResourceDefinition to key 'storage', or change the required
              key to one of the following keys which points to an
              ResourceDefinition: ['io_manager']

            Fix: register it again:
              resources={"storage": storage, "io_manager": ParquetIOManager(storage=storage)}

            Lesson: resources are matched by key (the parameter name). Nesting a
            resource in another does not make it available to assets. A missing
            resource fails at load time, which is the good case: it never runs.
        """,
    ),
    Scenario(
        title="Runs succeed but the Parquet files never appear",
        area="IO manager",
        symptom="""
            Since yesterday's change to defs/resources.py the landing and clean
            steps of daily_refresh are green, but capital_cities fails, and
            data/warehouse/ does not exist at all. Where is Dagster putting our
            data?
        """,
        reproduce=[
            "make check-defs",
            "uv run dg launch --job daily_refresh",
            "ls data data/warehouse; ls data/dagster_home/storage",
        ],
        edits=[
            (
                "src/starter/defs/resources.py",
                'resources={"storage": storage, "io_manager": ParquetIOManager(storage=storage)}',
                'resources={"storage": storage}',
            )
        ],
        hints=[
            "The steps that succeed return DataFrames. Something stores them; what, and where?",
            "What does Dagster use when no resource is registered under the key `io_manager`?",
            "Look inside data/dagster_home/storage/, and run `make test`.",
        ],
        solution="""
            Root cause: the `io_manager` key is no longer registered, so Dagster
            falls back to its default IO manager, which pickles every output into
            the instance's storage directory. Nothing writes Parquet any more;
            capital_cities, which reads countries.parquet itself with DuckDB, fails.

            Evidence: `make check-defs` passes. The launch fails at capital_cities:
              _duckdb.IOException: IO Error: No files found that match the pattern
              ".../data/warehouse/countries.parquet"
              RUN_FAILURE - Execution of run for "daily_refresh" failed. Steps
              failed: ['capital_cities'].
            `ls data` shows no warehouse/, and data/dagster_home/storage/ contains
            countries, cities, countries_landing, cities_landing (pickles).
            `make test` fails test_default_io_manager_writes_parquet.

            Fix: register the IO manager again:
              resources={"storage": storage, "io_manager": ParquetIOManager(storage=storage)}

            Lesson: a missing `io_manager` is not an error in Dagster; it silently
            changes where data goes. Test that the default IO manager is yours.
        """,
    ),
    Scenario(
        title="Every day of the backfill writes 0 rows",
        area="partition keys",
        symptom="""
            We changed our daily partitions to the compact key format (20261203)
            because that is what our upstream API uses. Now every day of the
            temperatures backfill fails with "refusing to write 0 rows", and
            launching the day the way we used to says the partition does not
            exist. The CSV clearly has data for those days.
        """,
        reproduce=[
            "make check-defs",
            "make backfill DAYS=20261203",
            "uv run dg launch --job temperatures_daily --partition 2026-12-03",
            "head -3 seeds/temperatures.csv",
        ],
        edits=[
            (
                "src/starter/defs/landing/temperatures.py",
                'DAYS = dg.DailyPartitionsDefinition(start_date="2026-12-01", end_date="2026-12-08")',
                'DAYS = dg.DailyPartitionsDefinition(start_date="20261201", end_date="20261208", fmt="%Y%m%d")',
            )
        ],
        hints=[
            "The guard says 0 rows. What does the landing asset filter on?",
            "Print context.partition_key next to a value of the `date` column of the seed.",
            'A partition key is a string; with fmt="%Y%m%d" it is 20261203, and the seed says 2026-12-03.',
        ],
        solution="""
            Root cause: DAYS now uses fmt="%Y%m%d", so partition keys are
            "20261203", but temperatures_landing filters the seed with
            `pl.col("date") == context.partition_key`, and the seed's dates are
            "2026-12-03". No row matches; the write guard refuses the empty frame.

            Evidence:
              dagster._core.definitions.events.Failure: temperatures_landing
              [20261203]: refusing to write 0 rows
            and the old key no longer exists:
              dagster._core.errors.DagsterUnknownPartitionError: Could not find a
              partition with key `2026-12-03`.

            Fix: keep the default format (start_date="2026-12-01",
            end_date="2026-12-08", no fmt), or convert in the asset with
            context.partition_time_window.start.strftime("%Y-%m-%d"). Changing the
            key format of an asset with history also orphans every existing
            partition (different keys), so it is a migration, not a tweak.

            Lesson: partition keys are strings compared exactly. The guard turned a
            silent empty result into a loud failure.
        """,
    ),
    Scenario(
        title="The first day of a backfill fails in the key check",
        area="checks on partitioned assets",
        symptom="""
            New environment, first backfill of temperatures: day 2026-12-03 lands
            and cleans fine, then the key check step fails with a FileNotFoundError
            for 2026-12-01.parquet. Why is the check of the 3rd reading the 1st?
        """,
        reproduce=["make backfill DAYS=2026-12-03"],
        edits=[
            (
                "src/starter/defs/clean/temperatures.py",
                "    asset=temperatures,\n    partitions_def=DAYS,\n    blocking=True,",
                "    asset=temperatures,\n    blocking=True,",
            )
        ],
        hints=[
            "The failing step is the check, not the asset. What does the check load?",
            "A check on a partitioned asset: which partitions does it load by default?",
            "Compare the @asset_check decorator in clean/temperatures.py with the docs (src/starter/README.md, 'Time partitions').",
        ],
        solution="""
            Root cause: the @asset_check on the partitioned `temperatures` asset lost
            `partitions_def=DAYS`. An unpartitioned check that takes a partitioned
            asset as input loads every partition, including days never built.

            Evidence: landing and clean succeed for 2026-12-03, then
              dagster._core.errors.DagsterExecutionLoadInputError: Error occurred
              while loading input "temperatures" of step
              "temperatures_temperatures_date_city_is_a_key"
              FileNotFoundError: No such file or directory (os error 2):
              .../data/warehouse/temperatures/2026-12-01.parquet
              RUN_FAILURE - ... Steps failed: ['temperatures_temperatures_date_city_is_a_key'].

            Fix: `partitions_def=DAYS` on the check again; the run then checks only
            its own day.

            Lesson: a check on a partitioned asset takes the same partitions_def.
            Once every day exists, the broken check "works" but reads the whole
            history on every run, which is slow and checks the wrong thing.
        """,
    ),
    Scenario(
        title="The daily job failed: is anything already written?",
        area="blocking checks vs guards",
        symptom="""
            daily_refresh failed this morning with "1 blocking asset check failed".
            Our dashboard reads capital_cities and countries. Did bad data reach
            them, and which ones? We need to tell our users.
        """,
        reproduce=[
            "make materialize",
            "ls data/warehouse",
            "make query SQL=\"SELECT iso3, count(*) n FROM 'data/warehouse/countries.parquet' GROUP BY 1 HAVING n > 1\"",
        ],
        edits=[
            (
                "seeds/countries.csv",
                "DEU,Germany,Europe,Berlin\n",
                "DEU,Germany,Europe,Berlin\ndeu,Germany ,Europe,Berlin\n",
            )
        ],
        hints=[
            "Which check failed, on which asset? It is in the error.",
            "Does a check run before or after its asset's output is stored?",
            "Query countries.parquet for duplicate iso3, then look for capital_cities.parquet.",
        ],
        solution="""
            Root cause: the seed gained a second Germany row with a lowercase code
            ("deu,Germany ,Europe,Berlin"); the clean step upper-cases and strips,
            so iso3 DEU appears twice and the blocking key check fails.

            Evidence:
              dagster._core.errors.DagsterAssetCheckFailedError: 1 blocking asset
              check failed with ERROR severity:
              countries: countries_iso3_is_a_key
              capital_cities - Dependencies for step capital_cities failed:
              ['countries_countries_iso3_is_a_key']. Not executing.
            countries.parquet IS written (the query shows DEU with n = 2);
            capital_cities was skipped, so it keeps its previous file (in this
            fresh copy it has none).

            Fix: remove the duplicate from the source (or dedupe in the clean step,
            if two rows for one country is expected), re-run daily_refresh.
            Reply: countries has a duplicate DEU since this run; capital_cities is
            unchanged and still yesterday's.

            Lesson: a check runs after the write. blocking=True protects what is
            downstream, not the checked asset. What must never be written belongs
            in a guard before the return (as guard_row_count does).
        """,
    ),
    Scenario(
        title="The write guard did not stop a shrinking table",
        area="instance history, `DAGSTER_HOME`",
        symptom="""
            Our countries table went from 14 rows yesterday to 2 rows today, and
            the run was green. Isn't the write guard supposed to refuse a table
            that shrinks by more than half? We run `uv run dg launch` from our
            scheduler script. (Run the commands below in a fresh terminal where
            DAGSTER_HOME is not exported.)
        """,
        reproduce=[
            "uv run dg launch --assets countries_landing,countries",
            "make query SQL=\"SELECT count(*) FROM 'data/warehouse/countries.parquet'\"",
            "cat .env",
        ],
        edits=[shrink_countries_seed],
        hints=[
            "Read the WARNING lines of the launch, not just the result.",
            "Where does the guard get yesterday's row count from?",
            "Which Dagster instance does `uv run dg launch` use when DAGSTER_HOME is not set?",
        ],
        solution="""
            Root cause: DAGSTER_HOME is not set (the copy's .env is empty, as if
            `make install` had never been run), so every `dg launch` uses a
            temporary instance that is deleted when it exits. The guard compares
            with the last materialization in the instance; there is none, so it
            only refuses an empty result. The seed shrank to 2 countries.

            Evidence: the launch logs
              WARNING - ... countries_landing: shrink check skipped: this Dagster
              instance is temporary (DAGSTER_HOME is not set), so it has no
              earlier row count to compare with
            and the query returns 2.

            Fix: persist the instance: put DAGSTER_HOME=<absolute path to
            data/dagster_home> in .env (what `make install` does), restore the seed
            (cp ../../../seeds/countries.csv seeds/), launch once to record 14 rows
            (now an INFO line: `countries_landing: no earlier row count yet (first
            run), shrink check skipped`), then shrink it again (head -3
            ../../../seeds/countries.csv > seeds/countries.csv) and launch: now
              dagster._core.definitions.events.Failure: countries_landing: 2 rows,
              down from 14; more than 50% smaller than the last run
            and countries.parquet keeps its 14 rows.

            Lesson: anything that compares with "last time" needs persistent
            history. A warning that a safety check was skipped is a finding, not
            noise. (Dagster's own `instance.is_ephemeral` is False here: the CLI's
            temporary instance lives in a temporary folder, so the guard also
            looks at DAGSTER_HOME.)
        """,
        dagster_home=False,
    ),
    Scenario(
        title="The schedule runs every morning, but nothing updates",
        area="job selections, schedules",
        symptom="""
            We turned daily_refresh_schedule on last week. The Runs page shows a
            daily_refresh run every morning, all green, but data/warehouse/ is
            empty in our new environment and the run pages show no steps at all.
        """,
        reproduce=[
            "make check-defs",
            "uv run dg launch --job daily_refresh",
            "ls data",
            "make test",
        ],
        edits=[
            (
                "src/starter/defs/automation.py",
                'selection=dg.AssetSelection.tag("cadence", "daily"),',
                'selection=dg.AssetSelection.tag("cadence", "Daily"),',
            )
        ],
        hints=[
            "A green run with no steps: what is in the job?",
            "How does daily_refresh choose its assets? Compare that with the assets' tags.",
            "Tag values are compared exactly, including case.",
        ],
        solution="""
            Root cause: the job selects AssetSelection.tag("cadence", "Daily"); the
            assets are tagged "daily". The selection matches nothing, the job has
            no steps, and an empty run succeeds.

            Evidence: `make check-defs` passes; `dg launch --job daily_refresh`
            exits 0 and prints nothing; no data/warehouse/ is created; the run is
            SUCCESS with no step events. `make test` fails:
              FAILED tests/test_starter.py::test_daily_job_end_to_end - assert (0 == 2)
            (no check evaluations, because no assets ran).

            Fix: selection=dg.AssetSelection.tag("cadence", "daily").

            Lesson: two common reasons a schedule "does nothing": it is STOPPED
            (schedules here ship STOPPED; no ticks at all, see `make deploy-check`),
            or it fires a job whose selection matches nothing (green, empty runs).
            Check the job's asset list in the UI, not just the run status.
        """,
    ),
    Scenario(
        title="Load is fine, every run fails on config",
        area="`dg.EnvVar`, run environment",
        symptom="""
            We made the warehouse location configurable for our new server: the
            storage resource now reads WAREHOUSE_DIR. The deploy check passed, but
            every run fails immediately with an error about an environment
            variable. It works on the developer's laptop.
        """,
        reproduce=["make check-defs", "uv run dg launch --job daily_refresh"],
        edits=[
            (
                "src/starter/defs/resources.py",
                "data_dir=str(data_root())",
                'data_dir=dg.EnvVar("WAREHOUSE_DIR")',
            )
        ],
        hints=[
            "Why can the definitions load while every run fails?",
            "When is dg.EnvVar resolved: at load time or when a run starts?",
            "Which process runs the run, and what is in its environment? Compare with the laptop's .env.",
        ],
        solution="""
            Root cause: LocalStorage.data_dir is dg.EnvVar("WAREHOUSE_DIR"), and
            WAREHOUSE_DIR is not set where the run executes. EnvVar is resolved when
            a run starts, not when the definitions load, so `dg check defs` passes.

            Evidence:
              dagster._core.errors.DagsterInvalidConfigError: Error in config for
              job daily_refresh
              Error 1: Post processing at path root:resources:storage:config:data_dir
              of original value {'env': 'WAREHOUSE_DIR'} failed:
              dagster._config.errors.PostProcessingError: You have attempted to
              fetch the environment variable "WAREHOUSE_DIR" which is not set.

            Fix: set it where runs execute: `echo WAREHOUSE_DIR=$PWD/data >> .env`
            here (the dg CLI reads .env); in deploy/, the usercode container's
            `environment:`; in systemd, the EnvironmentFile; in Kubernetes, the
            user deployment's env. Then the run succeeds.

            Lesson: "loads" is not "runs". List the variables each process needs
            and check them at deploy time; the developer's .env is not the server's.
        """,
    ),
    Scenario(
        title="Materializing one landing table is refused",
        area="`can_subset`",
        symptom="""
            Since a refactor of seeds.py, clicking Materialize on cities_landing
            (with cities) fails before anything runs, with an error about selecting
            "only assets [cities_landing]". The full daily job still works.
        """,
        reproduce=[
            "uv run dg launch --assets cities_landing,cities",
            "uv run dg launch --job daily_refresh",
        ],
        edits=[
            (
                "src/starter/defs/landing/seeds.py",
                "@dg.multi_asset(specs=_landing_specs(), can_subset=True)",
                "@dg.multi_asset(specs=_landing_specs())",
            )
        ],
        hints=[
            "cities_landing is not its own @asset. What produces it?",
            "Can a run select some of the outputs of a multi_asset?",
            "Look at the @dg.multi_asset decorator in defs/landing/seeds.py.",
        ],
        solution="""
            Root cause: `can_subset=True` was dropped from the seed_landing
            multi_asset. Without it, a run must materialize all of its keys
            (countries_landing and cities_landing) together.

            Evidence:
              dagster._core.errors.DagsterInvalidSubsetError: When building job, the
              AssetsDefinition 'seed_landing' contains asset keys
              [AssetKey(['cities_landing']), AssetKey(['countries_landing'])] and
              check keys [], but attempted to select only assets
              [AssetKey(['cities_landing'])] and checks []. This AssetsDefinition
              does not support subsetting.
            The daily job works because it selects both keys.

            Fix: `@dg.multi_asset(specs=_landing_specs(), can_subset=True)`; the
            function already produces only context.selected_asset_keys.

            Lesson: with can_subset=True the function must honour the selection
            (it does here); without it, the multi_asset is all-or-nothing.
        """,
    ),
    Scenario(
        title="The daily job fails in cities_by_continent",
        area="partitioned assets in jobs",
        symptom="""
            We wanted cities_by_continent refreshed every day too, so we gave it the
            cadence=daily tag like the other tables. `dg check defs` is green, but
            this morning's daily_refresh failed in cities_by_continent with
            "Cannot access partition_key for a non-partitioned run".
        """,
        reproduce=["make check-defs", "uv run dg launch --job daily_refresh", "make test"],
        edits=[
            (
                "src/starter/defs/serving/cities_by_continent.py",
                "    partitions_def=CONTINENTS,\n",
                '    partitions_def=CONTINENTS,\n    tags={"cadence": "daily"},\n',
            )
        ],
        hints=[
            "Which assets does daily_refresh select now?",
            "What is different about cities_by_continent compared with the others in the job?",
            "A run of an unpartitioned job has no partition key; this asset reads context.partition_key.",
        ],
        solution="""
            Root cause: cities_by_continent is partitioned (one partition per
            continent) and now carries cadence=daily, so the unpartitioned
            daily_refresh job selects it. Its runs have no partition key, and the
            asset reads context.partition_key.

            Evidence: `make check-defs` passes; the run fails:
              dagster._core.errors.DagsterInvariantViolationError: Cannot access
              partition_key for a non-partitioned run
              RUN_FAILURE - ... Steps failed: ['cities_by_continent'].
            `make test` fails test_daily_job_end_to_end.

            Fix: remove the tag. Refresh the partitions with their own job and
            schedule: define_asset_job("cities_by_continent_job",
            selection=AssetSelection.assets("cities_by_continent")) plus a schedule
            that yields one RunRequest per continent (or launch them all:
            `make materialize` does).

            Lesson: a job holds one partitions definition. Mixing partitioned and
            unpartitioned assets loads fine and fails at run time.
        """,
    ),
    # --- Prefect downstream of Dagster (the optional prefect group) --------
    Scenario(
        title="Dagster finished, but no briefing was ever made",
        area="the handoff sensor's status",
        symptom="""
            Our Dagster run for 2026-12-03 is green and the Parquet file is there,
            but Prefect never ran the briefing: no flow run at all, nothing in the
            outbox. The Prefect server and the served flow are up, and they worked
            in the demo last week.
        """,
        reproduce=[
            *PREFECT_UP,
            "make backfill DAYS=2026-12-03",
            "make prefect-runs",
            "make deploy-check CHECK_URL=http://127.0.0.1:47252",
        ],
        edits=[],
        hints=[
            "Which side is silent: did Dagster send anything, did Prefect receive anything?",
            "Who sends the event? Look at that thing's status, not at the run.",
            "make deploy-check lists the sensors with their status and tick counts.",
        ],
        solution="""
            Root cause: the handoff sensor temperatures_to_prefect is STOPPED. It
            ships stopped, like every sensor here, and nobody switched it on in this
            deployment, so no event is ever sent. Prefect did nothing wrong.

            Evidence: `make prefect-runs` says "No flow runs found.", and
            `make prefect-check` shows `handoff events in the last 24h: 0`.
            `make deploy-check`:
              sensor   temperatures_to_prefect          STOPPED ticks 0, failed 0

            Fix: `make handoff-on` (or the toggle under Automation in the UI). Then
            the next day published is handed off within about 30 seconds. The day
            already built is NOT handed off: on its first tick the sensor starts
            after what was published when it was switched on (it does not replay
            history; `make prefect-runs` still says "No flow runs found." a minute
            later). Run that day by hand, `make prefect-run DAY=2026-12-03` (it is
            published, so the flow accepts it), or build it again
            (`make backfill DAYS=2026-12-03`): that run publishes the day again,
            and the sensor hands off every new publication. Either way the run
            was Completed, and `make prefect-check` then shows
              handoff events in the last 24h: 1
              flow runs in the last 24h: Completed 1
            (after the rebuild).

            Lesson: "no run" has two halves. Count the events Prefect received
            (prefect-check) before debugging Prefect; zero events means the sender.
        """,
        prefect=True,
    ),
    Scenario(
        title="Prefect receives the event, but no flow run starts",
        area="event triggers",
        symptom="""
            After a small refactor of serve.py, the briefing stopped running. The
            Dagster sensor says "Handed off to Prefect: 2026-12-03" and the Prefect
            event feed shows our dagster.temperatures.day_ready events, so the
            handoff works. But no flow run is created, and there is no error
            anywhere.
        """,
        reproduce=[
            *PREFECT_UP,
            "make handoff-on",
            "make backfill DAYS=2026-12-03",
            "make prefect-check",
        ],
        edits=[
            (
                "src/starter_prefect/serve.py",
                'match={"prefect.resource.id": HANDOFF_RESOURCE},',
                'match={"prefect.resource.id": "dagster.asset.temperature"},',
            )
        ],
        hints=[
            "An event and a trigger meet on two things: the event name and the resource.",
            "Open the event in the Prefect UI (Events) and compare it with the "
            "deployment's trigger (Automations).",
            "Read the `match=` of the trigger in src/starter_prefect/serve.py.",
        ],
        solution="""
            Root cause: the trigger's `match` names the resource
            "dagster.asset.temperature"; the event's resource is
            "dagster.asset.temperatures" (starter.shared.HANDOFF_RESOURCE). A
            trigger that matches nothing is not an error: it simply never fires.

            Evidence: `make prefect-check`:
              handoff events in the last 24h: 1
              flow runs in the last 24h: none
              PROBLEM 1 handoff event(s) but 0 run(s) of
              daily-temperature-briefing/served: does its trigger match the event?
            The event's resource in the UI is dagster.asset.temperatures; the
            automation's trigger says
              "match": {"prefect.resource.id": "dagster.asset.temperature"}

            Fix: `match={"prefect.resource.id": HANDOFF_RESOURCE}` (one constant
            for both sides), restart `make prefect-serve` (serve re-creates the
            trigger), then `make prefect-run DAY=2026-12-03` for the missed day:
            the event that already came is not replayed.

            Lesson: a deployment trigger is an automation; when events arrive but
            no runs follow, compare the trigger's expect/match with one real event.
            Pausing the deployment would NOT have caused this: in Prefect 3.9.8 a
            paused deployment stops its schedules, and its triggers still run it.
        """,
        prefect=True,
    ),
    Scenario(
        title="Every briefing run sits in Late",
        area="work pools and workers",
        symptom="""
            We moved the briefing from the served flow to the work pool
            (`make prefect-deploy`, then `make prefect-worker`, which a colleague
            tidied up in the Makefile). Every run the handoff creates goes
            Scheduled, then Late, and stays there. The worker is up and says
            "started".
        """,
        reproduce=[
            "make prefect-server                        # terminal 1",
            "make dev-handoff                           # terminal 2",
            "make prefect-deploy",
            "make prefect-worker                        # terminal 3",
            "make handoff-on",
            "make backfill DAYS=2026-12-03",
            "make prefect-check DEPLOYMENT=worker",
        ],
        edits=[("Makefile", "worker start --pool briefings\n", "worker start --pool briefing\n")],
        hints=[
            "Late means: the start time passed and nothing took the run.",
            "A worker takes runs from one work pool. Which pool is the run in, "
            "and which one is the worker on?",
            "Read the worker's first lines, and `prefect work-pool ls`.",
        ],
        solution="""
            Root cause: the worker polls the pool "briefing"; the deployment (from
            prefect.yaml) is in "briefings". A worker started on a pool that does
            not exist creates it, so nothing fails; it just never sees these runs.
            (The other way round fails loudly: `prefect deploy` refuses a
            deployment whose work pool does not exist.)

            Evidence, the worker's first lines:
              Work pool 'briefing' does not exist and no worker type was provided.
              Starting a process worker...
            `make prefect-check DEPLOYMENT=worker`:
              PROBLEM deployment daily-temperature-briefing/worker is NOT_READY: no
              served process or worker has polled it since ever
              PROBLEM no ONLINE worker in pool briefings
              PROBLEM run Late for 22s: ... [2026-12-03]: nothing is picking it up
            and `prefect work-pool ls` lists both briefing and briefings.

            Fix: `--pool briefings` in the Makefile, restart the worker. It picks
            up the Late run (a Late run can still go to Pending) and it completes.
            Delete the stray pool in the UI.

            Lesson: Late is never the flow's fault: nothing took the run. Check
            the deployment's pool, the workers on it, or the served process.
        """,
        prefect=True,
    ),
    Scenario(
        title="The flow ran, but the Prefect UI shows nothing",
        area="`PREFECT_API_URL`, the temporary server",
        symptom="""
            I added a quick way to run the briefing by hand, straight from my
            shell: `uv run --group prefect python src/starter_prefect/briefing.py`.
            It prints the flow's logs, ends with "Finished in state Completed()",
            and the briefing file is written, but the run is not in the Prefect UI
            on port 47251. Where did it go?
            (In the copy, `--env-file shell.env` stands in for your shell: it keeps
            Prefect's files out of your home directory and turns telemetry off.)
        """,
        reproduce=[
            "make prefect-server                        # terminal 1",
            "make backfill DAYS=2026-12-03",
            "uv run --env-file shell.env --group prefect python src/starter_prefect/briefing.py",
            "make prefect-runs",
        ],
        edits=[
            (
                "src/starter_prefect/briefing.py",
                "    return deliver(briefing, fail_first_delivery)\n",
                "    return deliver(briefing, fail_first_delivery)\n\n\n"
                'if __name__ == "__main__":\n'
                '    temperature_briefing("2026-12-03", require_approval=False)\n',
            )
        ],
        hints=[
            "Read the first and last lines the run prints, around the flow's own logs.",
            "Which API did this process talk to? What tells a Prefect client where its server is?",
            "Compare the command with the Makefile's PREFECT variable.",
        ],
        solution="""
            Root cause: PREFECT_API_URL is not set for this command. A Prefect 3
            client without it starts a temporary server of its own (the default
            profile turns server.ephemeral on), runs the flow against it, and stops
            it on exit. The run was recorded in that server's database: the SQLite
            file under PREFECT_HOME, ~/.prefect/prefect.db by default, not the
            database of the server on port 47251.

            Evidence, the output around the flow's logs:
              INFO | prefect - Starting temporary server on http://127.0.0.1:8586
              INFO | Flow run 'granite-caiman' - Finished in state Completed()
              INFO | prefect - Stopping temporary server on http://127.0.0.1:8586
            and `make prefect-runs` says "No flow runs found."

            Fix: give every Prefect command the API URL:
              export PREFECT_API_URL=http://127.0.0.1:47251/api
              uv run --env-file shell.env --group prefect python src/starter_prefect/briefing.py
            (no "temporary server" line; the run is in `make prefect-runs`). The
            Makefile's prefect-* targets set it; so should anything that runs flows.

            Lesson: "it ran but the UI is empty" is almost always a missing or
            wrong API URL, and the "temporary server" line says so. With the same
            PREFECT_HOME as the real server the temporary server writes into the
            same SQLite file, and the run does show up: one more reason to set
            the URL instead of relying on where files happen to be.
        """,
        prefect=True,
    ),
    Scenario(
        title="The run is green, but nothing was delivered",
        area="final state, unawaited futures",
        symptom="""
            To make the briefing faster we made delivery fire-and-forget (and
            dropped the retries, "the outbox never fails"). Today's run for
            2026-12-03 is Completed, green in the UI, but the outbox is empty. In
            the run's graph the `deliver` task is red.
        """,
        reproduce=[
            *PREFECT_UP,
            "make backfill DAYS=2026-12-03",
            'make prefect-run DAY=2026-12-03 PARAMS="-p fail_first_delivery=true"',
            "ls data/actions/outbox",
        ],
        edits=[
            (
                "src/starter_prefect/briefing.py",
                "@task(retries=2, retry_delay_seconds=2)\n",
                "@task\n",
            ),
            (
                "src/starter_prefect/briefing.py",
                "    return deliver(briefing, fail_first_delivery)\n",
                "    deliver.submit(briefing, fail_first_delivery)  # do not wait for it\n"
                "    return briefing\n",
            ),
        ],
        hints=[
            "Where does a Prefect flow run's final state come from?",
            "What happens to a task's failure when nothing waits on its future?",
            "Look at the last lines of the flow function.",
        ],
        solution="""
            Root cause: the flow's final state comes from what the function returns
            or raises. `deliver.submit(...)` returns a future that nothing resolves;
            the task fails (the first attempt fails and there are no retries left),
            but the failure never reaches the flow, which returns the briefing path
            and is Completed.

            Evidence, in the served process's log:
              ERROR | Task run 'deliver-a08' - Finished in state Failed('Task run
              encountered an exception ConnectionError: simulated: the outbox did
              not answer on the first attempt')
              INFO  | Flow run 'splendid-cuscus' - Finished in state Completed()
            and `make prefect-check`:
              PROBLEM task deliver-a08 Failed inside flow run splendid-cuscus,
              which is Completed (an unawaited future?)

            Fix: return (or `.result()`) the future: `return deliver(briefing,
            fail_first_delivery)` as before, and keep the retries on the task that
            talks to the outside world.

            Lesson: Prefect fails a flow for an exception that propagates, or for
            a failed state it returns. A submitted future nobody waits on, or a
            task called with return_state=True, fails quietly. Dagster has no
            equivalent trap: a failed op fails its run.
        """,
        prefect=True,
    ),
    Scenario(
        title="The briefing refuses a day: not published",
        area="who builds and publishes the data",
        symptom="""
            I ran the briefing by hand for 2026-12-07 from the Prefect UI ("Run",
            day 2026-12-07). It failed at once with NotPublished. Is Prefect
            reading the wrong folder?
        """,
        reproduce=[
            *PREFECT_UP,
            "make prefect-run DAY=2026-12-07",
            "ls data/published/temperatures data/warehouse/temperatures",
        ],
        edits=[],
        hints=[
            "Read the whole error message, not just the exception name.",
            "Who writes data/published/temperatures/<day>.json, and when?",
            "Has Dagster built and checked that day in this copy?",
        ],
        solution="""
            Root cause: nothing is wrong with Prefect. Dagster has not published
            temperatures for 2026-12-07 in this deployment. The flow reads a day
            only through starter.shared.read_published, which needs the record
            Dagster writes after the day's key check passed. It never builds data.

            Evidence, the flow run's error (served process log, path trimmed):
              NotPublished: temperatures 2026-12-07 is not published: no record at
              .../data/published/temperatures/2026-12-07.json. Dagster writes it
              after the day's check passes (make backfill DAYS=2026-12-07).
            and `ls` finds neither data/published/temperatures nor
            data/warehouse/temperatures.

            Fix: `make handoff-on`, then `make backfill DAYS=2026-12-07` in
            Dagster. That run lands, cleans, checks and publishes the day:
              check  temperatures_date_city_is_a_key  passed
              table  temperatures_published           4 rows
            and the sensor hands the published day off, so the briefing starts by
            itself (`2026-12-07: 4 rows, published by Dagster run f1f9e395-...`).
            Berlin had frost that day, so the run then pauses for approval:
            `make prefect-approve RUN=<id>`. Running it by hand again also works
            now. `make prefect-check` keeps listing the failed run for the rest
            of the window.

            Lesson: the flow reads only days Dagster has published, and a day is
            published only after its check passed in the same run. That holds
            however the flow is started: by the event, by hand, or by a Prefect
            schedule. The flow fails loudly instead of briefing on nothing.
        """,
        prefect=True,
    ),
    Scenario(
        title="A briefing run hangs and never finishes",
        area="pausing for approval",
        symptom="""
            The briefing for 2026-12-01 has been "running" for an hour. Its served
            process is alive and the logs stopped after "Pausing flow". Should we
            restart the served process? 2026-12-03 went through fine in seconds.
        """,
        reproduce=[
            *PREFECT_UP,
            "make handoff-on",
            "make backfill DAYS=2026-12-01",
            "make prefect-check",
        ],
        edits=[],
        hints=[
            "What is the run's state, exactly? Not the process's.",
            "What is different about 2026-12-01's data?",
            "Read the flow: what does it do when a reading is flagged?",
        ],
        solution="""
            Root cause: not a hang. Berlin had frost on 2026-12-01, so the flow
            flagged it and paused for a person's approval (`pause_flow_run` with a
            form). The run is Paused, not Running; the process waits for an answer.

            Evidence, the served process's log:
              INFO | Flow run 'shaggy-foxhound' - Unusual readings: frost: minimum -1.2 C is below 0.0 C
              INFO | Flow run 'shaggy-foxhound' - Pausing flow, execution will continue when this flow run is resumed.
            `make prefect-check`:
              WARNING run Paused, waiting for approval: shaggy-foxhound [2026-12-01] (1db83cd7)
            Restarting the served process instead ended the run:
              ERROR | Flow run 'shaggy-foxhound' - Crash detected! Execution was aborted by a termination signal.

            Fix: answer it. In the UI, the run's page has a Resume button with the
            form (approve, note); or `make prefect-approve RUN=<id> NOTE="..."`
            (APPROVE=false rejects it: the run ends Cancelled, nothing is
            delivered). Do not restart the served process: that kills the waiting
            run (it ends Crashed). Unanswered, the pause times out after an hour
            (APPROVAL_TIMEOUT_S) and Prefect fails the run (pause_flow_run's
            docstring in 3.9.8; not waited out here).

            Lesson: Prefect can stop a run to ask a person, which Dagster cannot.
            Check the state name before treating a quiet run as stuck.
        """,
        prefect=True,
    ),
    Scenario(
        title="The handoff sensor is on, but says Prefect is not configured",
        area="the code server's environment",
        symptom="""
            We switched the handoff sensor on and materialized 2026-12-03. Every
            tick of temperatures_to_prefect is "Skipped" with "Prefect not
            configured", although the Prefect server is running and the URL is in
            our notes.
        """,
        reproduce=[
            "make prefect-server                        # terminal 1",
            "make prefect-serve                         # terminal 2",
            "make dev                                   # terminal 3",
            "make handoff-on",
            "make backfill DAYS=2026-12-03",
            "make deploy-check CHECK_URL=http://127.0.0.1:47252",
        ],
        edits=[],
        hints=[
            "The sensor runs in a Dagster process. Which one, and with which environment?",
            "What is the difference between `make dev` and `make dev-handoff`?",
            "The skip message names the variable.",
        ],
        solution="""
            Root cause: PREFECT_API_URL is not set in the process that evaluates
            the sensor (the code server `make dev` starts). The sensor reads it on
            every tick and skips without it, by design, so the code location keeps
            loading where Prefect is not set up.

            Evidence: the sensor's ticks in the UI (Automation, the sensor, Ticks):
              Prefect not configured: PREFECT_API_URL is not set where this code
              location runs. Nothing handed off; new days wait until it is set.
            `make deploy-check` shows the sensor RUNNING with ticks and none failed.

            Fix: run Dagster with the variable: `make dev-handoff` (or
            PREFECT_API_URL=http://127.0.0.1:47251/api in .env; in deploy/, the
            usercode container's environment, which compose.prefect.yaml sets).
            Days skipped meanwhile were not consumed: 2026-12-03 is handed off on
            the next tick after the restart.

            Lesson: a sensor runs in the code server, so it sees the code server's
            environment, not your shell's or the daemon's.
        """,
        prefect=True,
    ),
    Scenario(
        title="The briefing refuses a day that was fine yesterday",
        area="a re-run whose check failed; the published record",
        symptom="""
            Yesterday the briefing for 2026-12-03 went out fine. This morning our
            source re-sent that day, Dagster re-ran it, and when we ran the
            briefing again it failed with "changed after it was published". The
            Parquet file for the day is right there, newer than ever. Did
            something corrupt it?
        """,
        reproduce=[
            "make prefect-server                        # terminal 1",
            "make prefect-serve                         # terminal 2",
            "make backfill DAYS=2026-12-03              # yesterday: built and published",
            "make prefect-run DAY=2026-12-03",
            "cp seeds/temperatures_resent.csv seeds/temperatures.csv   # the re-send",
            "make backfill DAYS=2026-12-03              # this morning",
            "make prefect-run DAY=2026-12-03",
        ],
        edits=[add_resent_temperatures],
        hints=[
            "Did this morning's Dagster run succeed? Read all of its summary.",
            "What does the flow compare before it reads a day?",
            "Open data/published/temperatures/2026-12-03.json: which run wrote it?",
        ],
        solution="""
            Root cause: nothing is corrupt; the safeguard worked. The re-sent seed
            has Berlin twice for 2026-12-03. This morning's run wrote the new
            temperatures/2026-12-03.parquet (5 rows), then the blocking key check
            failed, so temperatures_published did not run. The published record
            is still yesterday's, with yesterday's fingerprint. The flow compares
            the file with that fingerprint and refuses a file no check has passed.

            Evidence: this morning's `make backfill` fails (summary trimmed):
              FAILURE  temperatures_daily [2026-12-03]  (run 347ba93f)
                table  temperatures_landing             5 rows
                table  temperatures                     5 rows
                check  temperatures_date_city_is_a_key  FAILED
            with no temperatures_published line. The record still names
            yesterday's run ("dagster_run_id": "94499e22-..."). The flow run
            (served process log, path trimmed):
              Finished in state Failed('Flow run encountered an exception:
              NotPublished: temperatures 2026-12-03:
              .../data/warehouse/temperatures/2026-12-03.parquet changed after it
              was published (Dagster run 94499e22-1313-4b06-a637-aea3d8f0362f).
              The newer file has not passed its check; look at the latest Dagster
              run for that day.')

            Fix: fix the source (or dedupe in the clean step if two readings a day
            are expected), here `cp ../../../seeds/temperatures.csv seeds/`, and
            run the day again: `make backfill DAYS=2026-12-03` passes the check,
            publishes the new file, and `make prefect-run DAY=2026-12-03`
            completes. Yesterday's file is gone: the record shows that the file
            changed, it cannot bring the old one back.

            Lesson: a blocking check stops what is downstream inside Dagster, but
            the checked file is already replaced. The published record carries
            the check's verdict to readers outside Dagster: Prefect reads only
            days Dagster has published, and a day is published only after its
            check passed in the same run.
        """,
        prefect=True,
    ),
]
