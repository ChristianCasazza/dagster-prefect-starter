# One image for every Dagster container in deploy/compose.yaml: the code
# server (user code), the webserver and the daemon. Build context: the
# repository root (`make deploy-build`). The root .dockerignore keeps .env,
# .venv and data/ out of the image.
#
# Dependencies come from uv.lock (--frozen fails if pyproject.toml and the
# lockfile disagree): the project, plus the `deploy` group (dagster-postgres,
# dagster-webserver). No dev tools (pytest, ruff, dg) in the image.

FROM docker.io/library/python:3.13-slim-bookworm

# uv itself, pinned. (Installed with pip rather than copied from the uv image
# so the build needs only docker.io and PyPI.)
RUN pip install --no-cache-dir uv==0.9.18

ENV UV_COMPILE_BYTECODE=1 \
    UV_LINK_MODE=copy \
    UV_PYTHON_DOWNLOADS=never \
    PYTHONUNBUFFERED=1

# A non-root user owns the app, the instance directory and the data volume.
# /opt/dagster/actions: the Prefect flows' outputs (compose.prefect.yaml).
RUN useradd --create-home --uid 10001 dagster \
    && mkdir -p /opt/dagster/app /opt/dagster/dagster_home /opt/dagster/data /opt/dagster/actions \
    && chown -R dagster:dagster /opt/dagster
USER dagster
WORKDIR /opt/dagster/app

# Dependencies first (cached until pyproject.toml or uv.lock change), then
# the code. `uv sync` installs the project itself in editable mode, so the
# code keeps reading seeds/ next to src/, as on a laptop.
# EXTRA_GROUPS: empty for the Dagster image; "--group prefect" builds the
# Prefect image of compose.prefect.yaml from the same file and lockfile.
ARG EXTRA_GROUPS=""
COPY --chown=dagster:dagster pyproject.toml uv.lock README.md LICENSE ./
RUN uv sync --frozen --no-dev --group deploy $EXTRA_GROUPS --no-install-project
COPY --chown=dagster:dagster src ./src
COPY --chown=dagster:dagster seeds ./seeds
RUN uv sync --frozen --no-dev --group deploy $EXTRA_GROUPS

# The instance (dagster.yaml) and the workspace (workspace.yaml) are baked
# in: change them, then `make deploy-up` rebuilds.
COPY --chown=dagster:dagster deploy/dagster.yaml deploy/workspace.yaml /opt/dagster/dagster_home/

ENV PATH="/opt/dagster/app/.venv/bin:$PATH" \
    DAGSTER_HOME=/opt/dagster/dagster_home \
    DATA_ROOT=/opt/dagster/data

# Default command: the code server. compose.yaml overrides it for the
# webserver and the daemon.
EXPOSE 4000
CMD ["dagster", "code-server", "start", "-h", "0.0.0.0", "-p", "4000", \
     "-m", "starter.definitions", "--location-name", "dagster_builder"]
