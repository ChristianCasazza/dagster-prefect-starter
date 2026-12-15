# All our run history is gone every morning

Hello,

Since we upgraded Dagster last week, the Runs page is empty every morning.
Yesterday afternoon it showed the day's runs; this morning: "No runs". Same
for asset materializations, the assets all say "Never materialized" even
though the Parquet files are in data/warehouse/ with yesterday's date.

We restart `dg dev` each morning from a tmux session (the box reboots at
night for patching). Is there a retention setting that changed in the
upgrade? Our `.env` is attached; we copied it from the example in the repo,
so it should be the defaults.

Also possibly related: our nightly `dg launch` (cron) logs a WARNING about a
"shrink check" that I don't understand. The run itself succeeds.

To show it, I started `dg dev` this morning, stopped it, and started it
again: the history was gone after the restart. Attached: the startup lines of
both starts, the cron job's log, and our `.env`.

Regards,
Analytics engineering
