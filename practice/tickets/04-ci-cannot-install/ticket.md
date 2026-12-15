# CI cannot install after the Dagster upgrade

Hello,

We upgraded to dagster 1.13.31 for a bug fix and since then `uv lock` fails
in CI and on laptops (output attached). It talks about Python 3.15 and
PyPy, which we do not use anywhere: we are on CPython 3.13.

Is 1.13.31 broken for 3.15, and should we set `requires-python = "<3.15"`
as the hint says? Or is it our package proxy? Some colleagues think the proxy
is still serving an old index.

Our `pyproject.toml` is attached.

Best,
Platform team
