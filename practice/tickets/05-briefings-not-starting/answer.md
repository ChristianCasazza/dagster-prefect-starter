# Answer: the worker polls a different work pool

## Diagnosis

A worker only picks up runs from the pool it was started on. The deployment
sends its runs to the pool `briefings`; the reinstalled worker service was
started with `--pool briefings-dev`. That pool did not exist, so the worker
created it and has been polling an empty pool ever since. Nobody polls
`briefings`, so every run waits until Prefect marks it Late.

The upgrade did not change polling. Late and SCHEDULED are not a
disagreement either: Late is the *name* of a state whose *type* is
SCHEDULED (a scheduled run whose start time has passed). The UI shows the
name, `prefect flow-run ls` the type.

## The evidence line

The worker says which pool it is on, in its first line:

```
Work pool 'briefings-dev' does not exist and no worker type was provided.
```

while the deployment is on another one:

```
    'work_pool_name': 'briefings',
```

and the check confirms nobody is on it:

```
PROBLEM no ONLINE worker in pool briefings
```

## Fix

Start the worker on the deployment's pool: `prefect worker start --pool
briefings` (in this repository: `make prefect-worker`), and fix the service
definition. The waiting Late runs start as soon as the worker polls. Delete
the accidental pool afterwards (`prefect work-pool delete briefings-dev`) so
the mistake cannot repeat silently.

## If the evidence had not been enough

Ask for: the worker's full start command or service file, `prefect
work-pool ls`, and the deployment's `work_pool_name`. Also confirm the worker
and the deployment talk to the same server (`PREFECT_API_URL` in both): a
worker on another server looks exactly the same from here.
