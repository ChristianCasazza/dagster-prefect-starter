"""Run the briefing flow the simplest way: ``flow.serve()``.

    PREFECT_API_URL=http://127.0.0.1:47231/api python -m starter_prefect.serve
    (or: make prefect-serve)

``serve`` registers a *deployment* (Dagster: a code location's job made
runnable by the server) and then stays in the foreground: it polls the API
and starts each run of that deployment as a subprocess of itself. No work
pool, no worker. Stop the process and nothing runs.

The deployment has no schedule. It has a *trigger*: when the Prefect API
receives the Dagster sensor's event, it creates a run with ``day`` taken
from the event's payload (a template, rendered by the server).
"""

from prefect.events import DeploymentEventTrigger

from starter.shared import HANDOFF_EVENT, HANDOFF_RESOURCE
from starter_prefect.briefing import temperature_briefing

ON_DAGSTER_HANDOFF = DeploymentEventTrigger(
    name="served-briefing-on-dagster-handoff",
    expect={HANDOFF_EVENT},
    match={"prefect.resource.id": HANDOFF_RESOURCE},
    parameters={"day": "{{ event.payload.day }}"},
)

if __name__ == "__main__":
    temperature_briefing.serve(name="served", triggers=[ON_DAGSTER_HANDOFF])
