# Databricks notebook source
# MAGIC %md
# MAGIC # 04 — Fine-Grained Unity Catalog Governance: Native Row Filters & Dynamic Column Masks
# MAGIC **Data Engineer Professional Patterns Implemented:**
# MAGIC 1. **Native Dynamic Column Masks (`ALTER COLUMN ... SET MASK`):** Masks `holder_email` and `holder_phone` directly on `policyholder_alerts` and `policy_storm_exposures` using scalar Unity Catalog SQL UDFs (`is_account_group_member`) that remain 100% compatible with incremental Delta `MERGE INTO`.
# MAGIC 2. **Native Row-Level Security (`SET ROW FILTER`):** Binds `regional_adjuster_row_filter` directly to `carrier_tiv_at_risk` so regional field adjusters (`tx_field_adjusters`, `fl_field_adjusters`) see only their assigned state while national catastrophe directors see all states.
# MAGIC 3. **Least-Privilege Schema Isolation (`GRANT`):** Grants `SELECT` only on `cat_gold` tables while keeping raw `cat_bronze` and `cat_silver` (including `quarantine_records` and `policies_scd2`) restricted.

# COMMAND ----------

# MAGIC %run ./00_config

# COMMAND ----------

dbutils.widgets.text("catalog", DEFAULT_CATALOG, "Unity Catalog")
dbutils.widgets.text("env_prefix", "", "Env Prefix (e.g. dev / prod)")

catalog = dbutils.widgets.get("catalog") or DEFAULT_CATALOG
env_prefix = dbutils.widgets.get("env_prefix") or ""
BRONZE_SCHEMA, SILVER_SCHEMA, GOLD_SCHEMA = resolve_schemas(env_prefix)

# 1. Register Scalar Unity Catalog SQL Masking & Row-Filter Functions
# Note: Keeping UDFs purely scalar (no nested subqueries) ensures Delta MERGE INTO remains supported on masked tables.
spark.sql(f"""
CREATE OR REPLACE FUNCTION {catalog}.{GOLD_SCHEMA}.mask_email_fn(email STRING)
RETURNS STRING
RETURN CASE
  WHEN is_account_group_member('claims_dispatch_svc') THEN email
  WHEN email IS NULL THEN NULL
  ELSE CONCAT(LEFT(email, 3), '***@***')
END
""")

spark.sql(f"""
CREATE OR REPLACE FUNCTION {catalog}.{GOLD_SCHEMA}.mask_phone_fn(phone STRING)
RETURNS STRING
RETURN CASE
  WHEN is_account_group_member('claims_dispatch_svc') THEN phone
  WHEN phone IS NULL THEN NULL
  ELSE CONCAT('***-***-', RIGHT(phone, 4))
END
""")

spark.sql(f"""
CREATE OR REPLACE FUNCTION {catalog}.{GOLD_SCHEMA}.regional_adjuster_row_filter(row_state STRING)
RETURNS BOOLEAN
RETURN CASE
  WHEN is_account_group_member('tx_field_adjusters') THEN row_state = 'TX'
  WHEN is_account_group_member('fl_field_adjusters') THEN row_state = 'FL'
  ELSE TRUE
END
""")

# COMMAND ----------

# 2. Attach Dynamic Column Masks & Row-Level Security Directly to Base Gold Tables
for tbl in ["policyholder_alerts", "policy_storm_exposures"]:
    spark.sql(f"""
    ALTER TABLE {catalog}.{GOLD_SCHEMA}.{tbl}
    ALTER COLUMN holder_email SET MASK {catalog}.{GOLD_SCHEMA}.mask_email_fn
    """)
    spark.sql(f"""
    ALTER TABLE {catalog}.{GOLD_SCHEMA}.{tbl}
    ALTER COLUMN holder_phone SET MASK {catalog}.{GOLD_SCHEMA}.mask_phone_fn
    """)

spark.sql(f"""
ALTER TABLE {catalog}.{GOLD_SCHEMA}.carrier_tiv_at_risk
SET ROW FILTER {catalog}.{GOLD_SCHEMA}.regional_adjuster_row_filter ON (state)
""")

# COMMAND ----------

# 3. Enforce Least-Privilege Object Grants on Gold Schema
spark.sql(f"GRANT USE CATALOG ON CATALOG {catalog} TO `account users`")
spark.sql(f"GRANT USE SCHEMA ON SCHEMA {catalog}.{GOLD_SCHEMA} TO `account users`")
spark.sql(f"GRANT EXECUTE ON SCHEMA {catalog}.{GOLD_SCHEMA} TO `account users`")
for gold_tbl in [
    "carrier_tiv_at_risk",
    "policyholder_alerts",
    "policy_storm_exposures",
    "pipeline_observability_runs",
]:
    spark.sql(f"GRANT SELECT ON TABLE {catalog}.{GOLD_SCHEMA}.{gold_tbl} TO `account users`")

print(f"Applied Row Filters, Dynamic Column Masks, and Least-Privilege Grants on `{catalog}.{GOLD_SCHEMA}`.")

# Verify Dynamic Column Masking live on the base table!
display(
    spark.sql(f"""
    SELECT policy_id, alert_id, holder_email, holder_phone, peril, severity, channel, alert_message
    FROM {catalog}.{GOLD_SCHEMA}.policyholder_alerts
    LIMIT 10
    """)
)
