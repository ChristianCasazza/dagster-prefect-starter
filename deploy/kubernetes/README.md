# This project on Kubernetes (official Dagster Helm chart)

> **Validated by docs and schema only, not run on a cluster.** `values.yaml`
> was checked against the packaged chart `dagster-1.13.31.tgz` from
> `https://dagster-io.github.io/helm` (digest matching the repository index):
> merged over the chart's `values.yaml` and validated with its
> `values.schema.json` (parent chart and the `dagster-user-deployments`
> subchart: 0 errors), plus a check that every key exists in the chart's
> defaults. `helm template` was **not** run (no `helm` on the machine where
> this was written), and no cluster was used. Run `helm template` yourself
> before the first install (below).

The same image as the compose stack (`deploy/Dockerfile`) runs here as the
code server. Webserver and daemon use Dagster's own image, tagged with the
chart version (1.13.31, the same as the `dagster` pin). The image includes
`dagster-k8s` (the `deploy` dependency group), which a run pod needs to load
an instance configured with the K8s run launcher, as the Dagster docs require.

## Install

```bash
# 1. Build and push the image to a registry the cluster can pull from.
make deploy-build
podman tag localhost/dagster_builder_deploy:latest registry.example.com/dagster-builder:0.1.0
podman push registry.example.com/dagster-builder:0.1.0      # or docker tag/push
#    ...and set image.repository / image.tag in values.yaml to match.

# 2. Render first, read what it will create, then install.
helm repo add dagster https://dagster-io.github.io/helm
helm repo update
helm template dagster dagster/dagster --version 1.13.31 -n dagster \
  -f deploy/kubernetes/values.yaml > /tmp/dagster-rendered.yaml
helm upgrade --install dagster dagster/dagster --version 1.13.31 \
  --namespace dagster --create-namespace -f deploy/kubernetes/values.yaml

# 3. Open the UI.
kubectl -n dagster port-forward svc/dagster-dagster-webserver 43117:80
```

Pin `--version`: without it, `helm upgrade` takes the newest chart, whose
webserver/daemon image may be newer than the `dagster` inside your image.

## What appears

`kubectl -n dagster get pods`:

| Pod (prefix) | What it does | Compose equivalent |
|---|---|---|
| `dagster-dagster-webserver-...` | UI + GraphQL; loads code over gRPC from the user-code Service | `webserver` |
| `dagster-daemon-...` | schedules, sensors, run queue, run monitoring | `daemon` |
| `dagster-dagster-user-deployments-dagster-builder-...` | the code server (`dagster api grpc -m starter.definitions`) on port 3030 | `usercode` |
| `dagster-postgresql-0` | Postgres (bitnami subchart, StatefulSet) | `postgres` |
| `dagster-run-<run id>-...` | one per run, created by a Job, gone after the TTL | (none: runs ran inside `usercode`) |

Also created: a ConfigMap with `dagster.yaml` (the instance), a ConfigMap
with `workspace.yaml` (one gRPC entry per user deployment), a Secret with the
Postgres password, Services for the webserver and each code server, RBAC so
the daemon may create Jobs, and the PVC from `extraManifests`. (A Job that
migrates the database schema on upgrades appears only with `migrate.enabled: true`.)

## How a run becomes a pod

1. Webserver (or a schedule/sensor in the daemon) submits the run: it is
   written to Postgres as QUEUED.
2. The daemon's run coordinator dequeues it and calls the **K8sRunLauncher**.
3. The launcher creates a Kubernetes **Job** `dagster-run-<run id>` whose pod
   uses the code location's image (`DAGSTER_CURRENT_IMAGE`, set by the chart)
   and runs `dagster api execute_run`. With `includeConfigInLaunchedRuns`,
   the code server's env and volumes (here `DATA_ROOT` and the PVC) are
   copied into that pod.
4. The run pod executes the steps (multiprocess, inside that one pod), writes
   events to Postgres and the Parquet files to the PVC, and exits.
5. The daemon's run monitoring notices a pod that died without reporting
   (the K8s launcher can check run workers, unlike the default launcher used
   by the compose stack) and marks the run failed.

## Triage sequence

Always in this order: what exists, what Kubernetes thinks of it, what the
process printed, what happened around it.

```bash
kubectl -n dagster get pods,jobs                     # status column, restarts
kubectl -n dagster describe pod <pod>                # Events at the bottom; Last State
kubectl -n dagster logs <pod> [--previous]           # --previous: the crashed attempt
kubectl -n dagster get events --sort-by=.lastTimestamp | tail -30
```

For a run: the run id is in the UI; `kubectl -n dagster get jobs | grep <first 8 chars>`.

| Symptom in `get pods` | What `describe` / events say | Usual cause | Fix |
|---|---|---|---|
| `ImagePullBackOff` / `ErrImagePull` | `Failed to pull image ... not found` or `unauthorized` | wrong `image.repository`/`tag`, image never pushed, private registry without `imagePullSecrets` | push the tag; fix values; add `imagePullSecrets` |
| `CrashLoopBackOff` (user code) | `Back-off restarting failed container` | the code does not import (missing package, syntax error, unset env var read at import) | `kubectl logs <pod> --previous` shows the traceback; same as compose break-it 4 |
| `CrashLoopBackOff` (webserver/daemon) | | cannot reach Postgres (wrong secret/host) | logs show `password authentication failed` or `could not translate host name` |
| `Pending` | `0/3 nodes are available: insufficient memory` or `pod has unbound immediate PersistentVolumeClaims` | requests larger than any node; PVC without a matching storage class / RWO volume on another node | lower requests or add nodes; fix the storage class |
| `OOMKilled` (Last State, exit code 137) | `Reason: OOMKilled` | the run pod hit `limits.memory` | raise `runLauncher...resources.limits.memory` (all runs) or set it per job with the `dagster-k8s/config` tag |
| Run stays QUEUED | | daemon pod not running, or `max_concurrent_runs` reached | `get pods` for the daemon; `make deploy-check CHECK_URL=...` |

`deploy/check.py` works here too, through the port-forward:
`make deploy-check CHECK_URL=http://127.0.0.1:43117`.

## Notes

- The location shows as `dagster-builder` (the deployment name; Kubernetes
  names cannot contain `_`), not `dagster_builder` as in the compose stack.
  The code server then logs a harmless warning that this differs from
  `code_location_name` in `pyproject.toml`.
- Secrets: put the Postgres password and any API keys in Kubernetes Secrets
  (`envSecrets` on the deployment), not in `values.yaml`. Only the user-code
  deployment and its run pods need application secrets; the webserver and
  daemon need only the Postgres secret.
