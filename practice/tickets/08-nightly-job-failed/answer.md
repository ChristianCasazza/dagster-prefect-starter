# Answer: not enough information yet; here is what to ask

## What the evidence does show

One step failed: `temperatures_landing`. Everything after it was skipped,
not broken: "Not executing" means Dagster never ran `temperatures`, the key
check or `temperatures_published`, because their input was missing. So the
day was not published, and nothing downstream (the Prefect briefing) will
read it.

```
2026-12-15 00:09:35 -0500 - dagster - ERROR - temperatures_daily - 5497c0a6-4a20-4d8f-b7b6-4eded296a18a - 3099352 - temperatures_landing - STEP_FAILURE - Execution of step "temperatures_landing" failed.
```

## What it does not show

*Why* the step failed. Grepping for `ERROR` keeps the first line of each
event and drops the error text and traceback printed under it, which is the
only part that names the cause. From these lines alone it could be the source
file missing or unreadable, a write-guard refusal (0 rows, or a large
shrink), a config value passed at launch, or the disk. Guessing between them
wastes a round trip; ask.

The run id is in every line (`5497c0a6-...`), which is the most useful thing
they sent.

## What to ask the customer

1. The full error of the failed step: the run's page in the UI, click
   `temperatures_landing`, or the lines printed under `STEP_FAILURE` in the
   log (not only the first line). Lines starting `Exceeded max_retries`,
   `refusing to write`, `rows, down from`, or an exception name are what we
   need.
2. Which day (partition) the run was for, and how it was started: schedule,
   backfill, UI launchpad (with config?), or `dg launch`.
3. Whether the source file for that day is present and readable where the
   code server runs, and whether anything changed in the delivery (a new file
   name, a shorter file).
4. If they can, `make deploy-check` (or `deploy/check.py` against their
   webserver) for the last 24 hours, to see if other runs failed the same way.

Do not ask them to "re-run and see": if this is a write-guard refusal, a
re-run fails the same way, and if the file was late, a re-run may hide the
cause.
