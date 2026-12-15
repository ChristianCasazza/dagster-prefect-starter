# Answer: DAGSTER_HOME is not set, so every start uses a throwaway instance

## Diagnosis

Run history, materializations, schedule and sensor state live in the Dagster
*instance*, the folder named by `DAGSTER_HOME`. Their `.env` is the example
file with the `DAGSTER_HOME` line still commented out (`make install` would
have appended a real one; they copied the file by hand). Without it,
`dg dev` creates a temporary instance inside the project and deletes it on
exit, so each restart starts empty. The Parquet files survive because they
are written under `data/warehouse/`, outside the instance.

Not a retention setting, and not the upgrade. The nightly `dg launch` has
the same problem: it too runs on a temporary instance, its runs are never
visible in the UI, and the write guard has no previous row count to compare
with, which is what the WARNING says.

## The evidence line

Each start announces it, with a different folder each time:

```
2026-12-15 00:23:38 -0500 - dagster - INFO - Using temporary directory /srv/project/.tmp_dagster_home_ptbfzc8z for storage. This will be removed when dagster dev exits.
2026-12-15 00:28:09 -0500 - dagster - INFO - Using temporary directory /srv/project/.tmp_dagster_home_67uqw_hy for storage. This will be removed when dagster dev exits.
```

and the cron run:

```
2026-12-15 00:28:27 -0500 - dagster - WARNING - temperatures_daily - 0774ed9f-fb86-4fcb-891c-de9ab3ab5542 - temperatures_landing - temperatures_landing [2026-12-03]: shrink check skipped: this Dagster instance is temporary (DAGSTER_HOME is not set), so it has no earlier row count to compare with
```

## Fix

Give the instance a permanent, absolute home and use it everywhere:
`make install` appends `DAGSTER_HOME=<repo>/data/dagster_home` to `.env`, or
add that line by hand (absolute path; create the folder). Dagster's CLI reads
`.env` from the current directory, so the cron job must `cd` into the
project first, or export `DAGSTER_HOME` itself. After the next restart the
startup log no longer mentions a temporary directory.

The history already lost is gone: the temporary folders were deleted on exit.

## If the evidence had not been enough

Ask for: the first lines `dg dev` prints, `echo $DAGSTER_HOME` in the shell
or service that starts it, the working directory of the cron job, and whether
a `dagster.yaml` exists in the folder they think is the instance.
