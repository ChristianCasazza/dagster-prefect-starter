# Daily temperatures schedule never fired

Hi,

We moved the starter project onto a small VM last week. The UI works fine
and I switched on `temperatures_daily_schedule` in the UI on Thursday. It
says RUNNING, but there has not been a single run from it since: the runs
page only shows the runs we launched by hand.

I think it is the time zone. The VM is on US Eastern and the schedule is
07:00 UTC, so maybe Dagster computes the next tick in local time and it keeps
landing in the past? We also see a wall of warnings about the code location
name on startup, which I assume is related.

The service is started with:

    uv run dagster-webserver -m starter.definitions -h 127.0.0.1 -p 47292

Attached: the start of the webserver log, `dagster schedule list`, our
process list, and the output of `scripts/check.py` against the VM.

Can you tell us which setting to change so the schedule respects UTC?

Thanks,
The data platform team
