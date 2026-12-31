# Databricks notebook source
# MAGIC %md
# MAGIC # 00 — Enterprise Configuration & Package Bootstrap (DE Professional)
# MAGIC Shared configuration for the **50M-Ready Property & Auto Catastrophe Early-Warning Platform** on **Databricks Free Edition**.
# MAGIC - Supports **multi-environment isolation** (`env_prefix = ""` or `"dev_"` / `"prod_"`) inside a single Free Edition `workspace` catalog.
# MAGIC - Default `num_policies = 5000` (runs in seconds on Free Edition; distributed `spark.range()` scales directly to `50000000` with zero driver memory pressure).
# MAGIC - Loads modular domain logic from `src/cat_warning` (Workspace Git folder or installed `.whl`).

# COMMAND ----------

import os
import sys

# Ensure `src/cat_warning` is importable whether run interactively from Workspace folders or via wheel task
for candidate in [
    os.path.abspath("../src"),
    os.path.abspath("./src"),
]:
    if os.path.isdir(candidate) and candidate not in sys.path:
        sys.path.insert(0, candidate)

from cat_warning.domain import (  # noqa: E402
    H3_RESOLUTION,
    US_METRO_HUBS,
    build_alert_message_sql_expr,
    classify_noaa_peril,
    get_replay_storm_alerts,
)

DEFAULT_CATALOG = "workspace"
DEFAULT_NUM_POLICIES = 5000  # Set to 50000000 on dedicated Serverless/Standard clusters
LANDING_VOLUME = "landing_zone"


def resolve_schemas(env_prefix: str = "") -> tuple[str, str, str]:
    prefix = f"{env_prefix.strip('_')}_" if env_prefix.strip("_") else ""
    return (
        f"{prefix}cat_bronze",
        f"{prefix}cat_silver",
        f"{prefix}cat_gold",
    )


def get_volume_path(catalog: str = DEFAULT_CATALOG, bronze_schema: str = "cat_bronze") -> str:
    return f"/Volumes/{catalog}/{bronze_schema}/{LANDING_VOLUME}"
