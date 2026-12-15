# Answer: the run is paused, waiting for a person to approve it

## Diagnosis

Not a deadlock, and not stuck. 1 December has a frost reading for Berlin, so
the flow flagged it and called `pause_flow_run`: the run is in the state
Paused and the served process waits, on purpose, until someone answers the
approval form. 3 December has nothing to flag, which is why it went straight
through.

The mapped tasks are not involved: every `assess_city` task run finished
before the pause, as the log shows.

## The evidence line

```
00:32:52.919 | INFO    | Flow run 'stoic-seal' - Pausing flow, execution will continue when this flow run is resumed.
```

right after the reason:

```
00:32:52.918 | INFO    | Flow run 'stoic-seal' - Unusual readings: frost: minimum -1.2 C is below 0.0 C
```

and the state, from the check:

```
WARNING run Paused, waiting for approval: stoic-seal [2026-12-01] (f061ea4d)
```

## Fix

Answer it: the run's page in the Prefect UI has a Resume button with the
form (approve, note), or `make prefect-approve RUN=<id> NOTE="..."`
(`APPROVE=false` rejects it: the run ends Cancelled and nothing is
delivered). Do **not** restart the served process: that kills the waiting
run (it ends Crashed). Unanswered, the pause times out after an hour and
the run fails.

If a person should not be in the loop for this, run it with
`require_approval=false`, or change the rule; but then frost days go out
unreviewed.

## If the evidence had not been enough

Ask for: the run's state as Prefect shows it (Paused, Running, Late and
Pending are four different problems), the last ten lines of the served
process's log, and the day's readings. "The process is alive and quiet" is
true of a paused run and of a hung one; the state tells them apart.
