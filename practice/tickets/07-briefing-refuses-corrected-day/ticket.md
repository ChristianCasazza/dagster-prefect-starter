# Your fingerprint check rejects a day that passed its check

Hi,

Our provider corrected one reading for 5 December (Tokyo's maximum). I
re-landed just that day, without re-running the whole job:

    uv run dg launch --assets temperatures_landing,temperatures --partition 2026-12-05

It succeeded and the key check **passed** (summary attached). But the
briefing for the 5th now fails with "changed after it was published".

I believe the fingerprint is flaky: Parquet files are not byte-for-byte
reproducible (compression, row group layout, timestamps in the footer), so
any rewrite of a perfectly good file trips it. Can we switch the check off,
or compare row counts instead of a hash?

Attached: the run summary, `make runs`, the briefing's log, the published
record for the day and an `ls -l` of the two files.

Regards,
Reporting team
