# Briefing runs never start since the Prefect upgrade

Hi,

After we upgraded to Prefect 3.9.8 the briefing runs no longer start. The
run is created (by the Dagster event, or by hand with `make prefect-run
DEPLOYMENT=worker`), the UI shows it as Late, and the CLI says SCHEDULED, so
even Prefect cannot agree with itself. Nothing ever picks it up.

The worker is definitely running and healthy, its log is attached (it says
started!). We have not touched `prefect.yaml`. The worker runs as a service
on the same box; we reinstalled that service during the upgrade.

Could the upgrade have changed how workers poll? Do we need to recreate the
deployment?

Attached: worker log, `prefect work-pool ls`, `prefect flow-run ls`,
`prefect deployment inspect daily-temperature-briefing/worker`, and the
output of `make prefect-check`.

Thanks for any pointers.
