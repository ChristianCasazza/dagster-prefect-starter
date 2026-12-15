import dagster as dg
import polars as pl

from starter.guards import guard_row_count
from starter.resources import LocalStorage

DAYS = dg.DailyPartitionsDefinition(start_date="2026-12-01", end_date="2026-12-08")
