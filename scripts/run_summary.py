"""Print what the most recent Dagster run did: `dg launch` itself prints nothing.

Reads the run and its event log from the local instance ($DAGSTER_HOME) and
prints one line per materialized table (with its row count), one per check,
and the first line of any step failure. The Makefile calls it after each
launch; `make runs` lists the recent runs.

    uv run python scripts/run_summary.py            # the latest run
    uv run python scripts/run_summary.py --job temperatures_daily --partition 2026-12-03
    uv run python scripts/run_summary.py --list 10  # the last ten, one line each
"""

import sys

import dagster as dg


def headline(run: dg.DagsterRun) -> str:
    partition = run.tags.get("dagster/partition")
    target = run.job_name + (f" [{partition}]" if partition else "")
    return f"{run.status.value:<8} {target}  (run {run.run_id[:8]})"


def summarize(instance: dg.DagsterInstance, run: dg.DagsterRun) -> None:
    print(headline(run))
    for entry in instance.all_logs(run.run_id):
        event = entry.dagster_event
        if event is None:
            continue
        kind = event.event_type_value
        if kind == "ASSET_MATERIALIZATION":
            mat = event.event_specific_data.materialization
            rows = mat.metadata.get("dagster/row_count")
            detail = f"{rows.value} rows" if rows is not None else "written"
            print(f"  table  {mat.asset_key.to_user_string():<32} {detail}")
        elif kind == "ASSET_CHECK_EVALUATION":
            check = event.event_specific_data
            verdict = "passed" if check.passed else "FAILED"
            print(f"  check  {check.check_name:<32} {verdict}")
        elif kind == "STEP_FAILURE":
            error = event.event_specific_data.error
            cause = error.cause or error
            first_line = cause.message.strip().splitlines()[0] if cause and cause.message else ""
            print(f"  FAILED {event.step_key}: {first_line}")


def main() -> None:
    args = sys.argv[1:]
    with dg.DagsterInstance.get() as instance:
        if args[:1] == ["--list"]:
            limit = int(args[1]) if len(args) > 1 else 10
            for run in instance.get_runs(limit=limit):
                print(headline(run))
            return
        job = args[args.index("--job") + 1] if "--job" in args else None
        partition = args[args.index("--partition") + 1] if "--partition" in args else None
        tags = {"dagster/partition": partition} if partition else None
        runs = instance.get_runs(filters=dg.RunsFilter(job_name=job, tags=tags), limit=1)
        if not runs:
            print("No matching run in this Dagster instance yet.")
            return
        summarize(instance, runs[0])


if __name__ == "__main__":
    main()
