# Briefing for 1 December is stuck, probably a deadlock

Hello,

The briefing run for 2026-12-01 stopped making progress. The served process
is alive (CPU near zero) and the log simply stops after "Pausing flow". The
run for the 3rd went through in seconds.

We recently added cities, and `assess_city` is mapped over every city with
the default thread pool, so we suspect the mapped tasks deadlock when there
are more of them. Before I restart the served process: is there a setting for
the thread pool size, or should we switch to a different task runner?

Attached: the served process's log, `make prefect-runs`, and `make
prefect-check` (I ran them right after the log stopped).

Urgent-ish: the briefings go to the operations team every morning.
