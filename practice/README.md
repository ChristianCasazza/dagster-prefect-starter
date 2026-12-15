# The break-it lab

Twelve small Dagster problems to diagnose, and nine about the Prefect
handoff downstream of Dagster, each on a broken **copy** of this
project. You get what a customer would send you, a way to see what they saw,
hints if you need them, and the answer when you are done. Your real tree is
never touched.

```bash
make lab                           # list them (or: uv run python practice/lab.py list)
make lab ARGS="start 4"            # copy to practice/.work/4/, break it, show the report
make lab ARGS="hint 4"             # one more hint each time you ask
make lab ARGS="solve 4"            # root cause, evidence, fix, lesson, and the area it was about
make lab ARGS="reset 4"            # delete practice/.work/4/
```

`start` prints the customer's message and the commands that show the
symptom. Run them in a new terminal, inside `practice/.work/<n>/`: the copy
has its own `.venv` (the first `uv run` takes a few seconds), its own
`data/` and its own Dagster instance (its `.env` sets `DAGSTER_HOME` to
`practice/.work/<n>/data/dagster_home`, except in scenario 8, where the
missing instance is the point). `make dev` works in a copy too, on a port
that is not already in use: `make dev DEV_PORT=43150`. Fix the copy as you like;
`reset` and `start` again to retry. `practice/.work/` is gitignored.

| # | Scenario |
|---|---|
| 1 | The code location does not load |
| 2 | A stray asset appears in group 'default' |
| 3 | The release fails at load after a tidy-up |
| 4 | Runs succeed but the Parquet files never appear |
| 5 | Every day of the backfill writes 0 rows |
| 6 | The first day of a backfill fails in the key check |
| 7 | The daily job failed: is anything already written? |
| 8 | The write guard did not stop a shrinking table |
| 9 | The schedule runs every morning, but nothing updates |
| 10 | Load is fine, every run fails on config |
| 11 | Materializing one landing table is refused |
| 12 | The daily job fails in cities_by_continent |

Scenarios 13 to 21 need Prefect (marked `[Prefect]` by `make lab`).
The copy's make targets install the optional `prefect` group into the copy's
own `.venv`; without Prefect, the lab and its test work as before.

| # | Scenario |
|---|---|
| 13 | Dagster finished, but no briefing was ever made |
| 14 | Prefect receives the event, but no flow run starts |
| 15 | Every briefing run sits in Late |
| 16 | The flow ran, but the Prefect UI shows nothing |
| 17 | The run is green, but nothing was delivered |
| 18 | The briefing refuses a day: not published |
| 19 | A briefing run hangs and never finishes |
| 20 | The handoff sensor is on, but says Prefect is not configured |
| 21 | The briefing refuses a day that was fine yesterday |

**Running a Prefect scenario.** Each one runs a Prefect server, usually the
served flow and Dagster, in up to three terminals inside the copy (`start` lists
them). The copy's `.env` puts them on their own ports (Dagster's UI on
`127.0.0.1:47252`, Prefect's on `127.0.0.1:47251`), clear of `make dev` on
3000 and of your own `make prefect-server` on 47231. Run one Prefect
scenario at a time, and stop its three commands (Ctrl-C) before `reset`.
Prefect keeps its database in the copy's `data/`; `shell.env` stands in for
a shell without the Makefile's settings (scenario 16) without touching
`~/.prefect`. The two checks are `make prefect-check` and `make check`
(in a copy, both read the copy's ports from its `.env`).

## A method for each attempt

1. **Read the symptom twice.** Write down what was observed (exact error
   text, which step, since when) separately from what the customer thinks
   caused it. Customers are often right about *when* and wrong about *why*.
2. **Write down two hypotheses** before running anything. Two, so that your
   first test has to tell them apart.
3. **Pick the cheapest test that separates them**: reading one file,
   `make check-defs` (does it load?), `uv run dg list defs` (what is
   defined?), one `dg launch`, `make test`. Loading is cheaper than running;
   running one asset is cheaper than running a job.
4. **Find the evidence**: the one log line or file that proves the cause.
   If you cannot point at it, you have a guess, not a diagnosis.
5. **Write the reply you would send**: cause, evidence, fix, and anything
   the customer must do about data already written. Then run `solve` and
   compare. Note what you missed, not just whether you were right.
6. **Apply the fix in the copy** and run the reproduce commands again.

Useful everywhere: read the last frame of a traceback first; read WARNING
lines even when the run is green; `make check-defs` passing says the code
*loads*, nothing about whether it *runs*.

## Support tickets: diagnose by reading only

`practice/tickets/` holds eight tickets as a customer would send them:
partial information, their own theory (often wrong), something irrelevant
that looks important, and the files they attached. Nothing to run: read,
decide, and write the reply. `make tickets` lists them.

Each folder has `ticket.md` (the message), the attachments (logs, config,
command output), `reply.md` (a heading only: write your reply there) and
`answer.md` (the diagnosis, the evidence line that proves it, the fix, and
what to ask the customer when the evidence is not enough). Read
`answer.md` only after writing `reply.md`. One ticket has no answer in its
evidence at all: the right reply is the questions to ask.

The attachments are real output: every problem was reproduced on a scratch
copy of this project (dagster 1.13.31, prefect 3.9.8, uv) and the output
saved, then trimmed (`[...]` marks lines, or the end of a line, cut out)
and its paths replaced with `/srv/project`. `tests/test_tickets.py` checks that each folder is complete
and that each `answer.md` quotes at least one line that really appears in
its attachments.

## How it is built

- `lab.py`: the command line (standard library only).
- `scenarios.py`: one `Scenario` per problem: title, area (printed by
  `solve` only: in the list it would give the answer away), symptom, reproduce
  commands, the edit as `(file, old, new)` replacements (or a small function),
  hints, solution. An edit whose `old` text is not found exactly once makes
  `start` fail loudly instead of producing a scenario that does not break
  anything.
- `tests/test_practice_lab.py` applies every scenario to a copy of the
  current tree, so `make test` fails when a change to the project breaks a
  scenario. Update its text in `scenarios.py` when that happens.

Every scenario was run end to end when it was written: `start`, the
reproduce commands (the key line in each solution is the real output of
dagster 1.13.31, and of prefect 3.9.8 in 13 to 21, trimmed of paths and
timestamps), the documented fix, and the passing command afterwards.
Scenarios 13, 18 and 21 were run again after the flow started reading only
published days (`temperatures_published`), 8 after the guard's log level
changed, 12 to confirm it loads and then fails, and 13 and 20 when the
health check became `make check`; the others quote output those changes
did not touch. A Prefect scenario may have no edit (what breaks is
how things are run); the test then checks only its text.
