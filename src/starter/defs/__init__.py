"""Loaded automatically by ``load_from_defs_folder``. One folder per layer:

* ``landing/``: seed files copied in as they are (every column text);
* ``clean/``: one module per dataset, typed and checked;
* ``serving/``: tables people query, derived with SQL or Polars;
* ``automation.py``: the job, schedule and sensor;
* ``resources.py``: the resources every asset can ask for.

Everything at module scope here is registered, so keep helpers and
intermediate values inside functions or in modules outside ``defs/``.
"""
