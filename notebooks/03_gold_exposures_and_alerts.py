# Databricks notebook source
# MAGIC %md
# MAGIC # 03 — Gold Layer: Two-Stage Spatial Join, Delta Change Data Feed (CDF) & Pipeline Observability
# MAGIC **Data Engineer Professional Patterns Implemented:**
# MAGIC 1. **Two-Stage Point-in-Polygon Verification (`H3` + `ST_Contains`):** Uses Liquid-Clustered `h3_cell_id` equi-join as the fast candidate filter; auto-admits interior hexagons (`is_core_cell = true`) and evaluates exact `st_contains(st_geomfromwkb(chip_wkb, 4326), st_point(lon, lat, 4326))` *only* on border hexagons (`is_core_cell = false`).
# MAGIC 2. **Delta Change Data Feed (`delta.enableChangeDataFeed = true`):** Incrementally streams only newly inserted alert rows via `table_changes()` into `alert_dispatch_outbox` using a persisted Delta version checkpoint.
# MAGIC 3. **Self-Contained Pipeline Observability (`pipeline_observability_runs`):** Records SLA runtime, SCD2 version counts, quarantined rows, pruned border false-positives, TIV at risk, and CDF alert volume (Free Edition's self-hosted equivalent to `system.lakeflow`).

# COMMAND ----------

# MAGIC %run ./00_config

# COMMAND ----------

import time
import uuid

run_start = time.time()
run_id = f"RUN-{uuid.uuid4().hex[:10].upper()}"

dbutils.widgets.text("catalog", DEFAULT_CATALOG, "Unity Catalog")
dbutils.widgets.text("env_prefix", "", "Env Prefix (e.g. dev / prod)")

catalog = dbutils.widgets.get("catalog") or DEFAULT_CATALOG
env_prefix = dbutils.widgets.get("env_prefix") or ""
BRONZE_SCHEMA, SILVER_SCHEMA, GOLD_SCHEMA = resolve_schemas(env_prefix)

alert_msg_expr = build_alert_message_sql_expr()

# 1. Create Liquid Clustered Gold Tables (with Change Data Feed enabled on policyholder_alerts)
spark.sql(f"""
CREATE TABLE IF NOT EXISTS {catalog}.{GOLD_SCHEMA}.policy_storm_exposures (
  exposure_key STRING,
  policy_id STRING,
  holder_name STRING,
  holder_email STRING,
  holder_phone STRING,
  policy_type STRING,
  asset_detail STRING,
  metro STRING,
  state STRING,
  county STRING,
  city STRING,
  zip_code STRING,
  latitude DOUBLE,
  longitude DOUBLE,
  h3_cell_id BIGINT,
  h3_cell_hex STRING,
  is_core_cell BOOLEAN,
  insured_value DOUBLE,
  deductible DOUBLE,
  alert_id STRING,
  peril STRING,
  event_type STRING,
  severity STRING,
  urgency STRING,
  hail_inches DOUBLE,
  wind_gust_mph DOUBLE,
  headline STRING,
  effective_utc TIMESTAMP,
  expires_utc TIMESTAMP,
  expected_net_claim_usd DOUBLE,
  _evaluated_at TIMESTAMP
) USING DELTA
CLUSTER BY (state, peril, h3_cell_id)
""")

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {catalog}.{GOLD_SCHEMA}.carrier_tiv_at_risk (
  alert_id STRING,
  peril STRING,
  severity STRING,
  state STRING,
  metro STRING,
  county STRING,
  policies_at_risk BIGINT,
  home_policies_at_risk BIGINT,
  auto_policies_at_risk BIGINT,
  total_insured_value_at_risk_usd DOUBLE,
  projected_net_loss_usd DOUBLE,
  recommended_mobile_adjusters INT,
  storm_effective_utc TIMESTAMP,
  storm_expires_utc TIMESTAMP,
  _refreshed_at TIMESTAMP
) USING DELTA
CLUSTER BY (state, peril)
""")

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {catalog}.{GOLD_SCHEMA}.policyholder_alerts (
  notification_key STRING,
  policy_id STRING,
  alert_id STRING,
  holder_name STRING,
  holder_email STRING,
  holder_phone STRING,
  policy_type STRING,
  city STRING,
  state STRING,
  peril STRING,
  severity STRING,
  channel STRING,
  alert_message STRING,
  dispatch_status STRING,
  created_at TIMESTAMP
) USING DELTA
CLUSTER BY (state, peril)
TBLPROPERTIES (delta.enableChangeDataFeed = true)
""")

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {catalog}.{GOLD_SCHEMA}.cdf_dispatch_checkpoint (
  consumer_name STRING,
  last_processed_version BIGINT,
  updated_at TIMESTAMP
) USING DELTA
""")

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {catalog}.{GOLD_SCHEMA}.alert_dispatch_outbox (
  notification_key STRING,
  policy_id STRING,
  alert_id STRING,
  channel STRING,
  state STRING,
  peril STRING,
  alert_message STRING,
  cdf_commit_version BIGINT,
  cdf_commit_timestamp TIMESTAMP,
  dispatched_at TIMESTAMP
) USING DELTA
CLUSTER BY (state, peril)
""")

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {catalog}.{GOLD_SCHEMA}.pipeline_observability_runs (
  run_id STRING,
  env_prefix STRING,
  active_scd2_policies BIGINT,
  historical_scd2_versions BIGINT,
  quarantined_records BIGINT,
  h3_candidate_matches BIGINT,
  border_false_positives_pruned BIGINT,
  verified_exposed_policies BIGINT,
  total_tiv_at_risk_usd DOUBLE,
  cdf_new_alerts_emitted BIGINT,
  duration_seconds DOUBLE,
  logged_at TIMESTAMP
) USING DELTA
""")

# COMMAND ----------

# 2. Two-Stage Spatial Join: Coarse H3 Integer Equi-Join + Exact Border WKB ST_Contains Verification
spatial_stats = spark.sql(f"""
SELECT
  COUNT(*) AS h3_candidates,
  SUM(CASE WHEN s.is_core_cell = false
            AND NOT st_contains(st_geomfromwkb(s.chip_wkb, 4326), st_point(p.longitude, p.latitude, 4326))
           THEN 1 ELSE 0 END) AS border_pruned
FROM {catalog}.{SILVER_SCHEMA}.policies_scd2 p
INNER JOIN {catalog}.{SILVER_SCHEMA}.storm_polygons_h3 s
  ON p.h3_cell_id = s.h3_cell_id
WHERE p.is_current = true
  AND p.policy_status = 'ACTIVE'
""").collect()[0]

h3_candidates = int(spatial_stats["h3_candidates"] or 0)
border_pruned = int(spatial_stats["border_pruned"] or 0)
print(f"Two-Stage Spatial Filter -> H3 Candidates: {h3_candidates:,} | Border False-Positives Pruned: {border_pruned:,}")

spark.sql(f"""
MERGE INTO {catalog}.{GOLD_SCHEMA}.policy_storm_exposures AS target
USING (
  WITH verified_matches AS (
    SELECT
      CONCAT(p.policy_id, '::', s.alert_id) AS exposure_key,
      p.policy_id,
      p.holder_name,
      p.holder_email,
      p.holder_phone,
      p.policy_type,
      p.asset_detail,
      p.metro,
      p.state,
      p.county,
      p.city,
      p.zip_code,
      p.latitude,
      p.longitude,
      p.h3_cell_id,
      p.h3_cell_hex,
      s.is_core_cell,
      p.insured_value,
      p.deductible,
      s.alert_id,
      s.peril,
      s.event_type,
      s.severity,
      s.urgency,
      s.hail_inches,
      s.wind_gust_mph,
      s.headline,
      s.effective_utc,
      s.expires_utc,
      ROUND(
        GREATEST(
          0.0,
          (p.insured_value * p.base_vulnerability_factor *
            CASE WHEN s.severity = 'Extreme' THEN 1.35 WHEN s.severity = 'Severe' THEN 1.0 ELSE 0.6 END)
          - p.deductible
        ),
        2
      ) AS expected_net_claim_usd,
      ROW_NUMBER() OVER (PARTITION BY p.policy_id, s.alert_id ORDER BY s.expires_utc DESC) AS rn
    FROM {catalog}.{SILVER_SCHEMA}.policies_scd2 p
    INNER JOIN {catalog}.{SILVER_SCHEMA}.storm_polygons_h3 s
      ON p.h3_cell_id = s.h3_cell_id
    WHERE p.is_current = true
      AND p.policy_status = 'ACTIVE'
      AND p.insured_value > 0
      AND p.deductible >= 0
      AND p.deductible < p.insured_value
      AND s.expires_utc > s.effective_utc
      -- Stage 2 Exact Geometry Predicate: evaluated ONLY for non-core boundary hexagons!
      AND (
        s.is_core_cell = true
        OR st_contains(st_geomfromwkb(s.chip_wkb, 4326), st_point(p.longitude, p.latitude, 4326))
      )
  )
  SELECT * EXCEPT (rn), current_timestamp() AS _evaluated_at
  FROM verified_matches
  WHERE rn = 1
) AS src
ON target.exposure_key = src.exposure_key
WHEN MATCHED THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *
""")

# Run incremental Liquid Clustering optimization on exposure table
spark.sql(f"OPTIMIZE {catalog}.{GOLD_SCHEMA}.policy_storm_exposures")

# COMMAND ----------

# 3. Refresh Carrier Executive Summary: Total Insured Value (TIV) at Risk & Mobile Adjuster Dispatch
spark.sql(f"""
CREATE OR REPLACE TABLE {catalog}.{GOLD_SCHEMA}.carrier_tiv_at_risk
CLUSTER BY (state, peril)
AS
SELECT
  alert_id,
  peril,
  severity,
  state,
  metro,
  county,
  COUNT(DISTINCT policy_id) AS policies_at_risk,
  SUM(CASE WHEN policy_type = 'Homeowners' THEN 1 ELSE 0 END) AS home_policies_at_risk,
  SUM(CASE WHEN policy_type = 'Personal Auto' THEN 1 ELSE 0 END) AS auto_policies_at_risk,
  ROUND(SUM(insured_value), 2) AS total_insured_value_at_risk_usd,
  ROUND(SUM(expected_net_claim_usd), 2) AS projected_net_loss_usd,
  GREATEST(1, CAST(CEIL(COUNT(DISTINCT CASE WHEN expected_net_claim_usd > 0 THEN policy_id END) / 45.0) AS INT))
    AS recommended_mobile_adjusters,
  MIN(effective_utc) AS storm_effective_utc,
  MAX(expires_utc) AS storm_expires_utc,
  current_timestamp() AS _refreshed_at
FROM {catalog}.{GOLD_SCHEMA}.policy_storm_exposures
GROUP BY alert_id, peril, severity, state, metro, county
""")

# COMMAND ----------

# 4. Idempotent Policyholder Alerts MERGE + Incremental Delta Change Data Feed (CDF) Outbox Consumer
ckpt_rows = spark.sql(f"""
SELECT last_processed_version
FROM {catalog}.{GOLD_SCHEMA}.cdf_dispatch_checkpoint
WHERE consumer_name = 'sms_email_outbox_dispatcher'
""").collect()

pre_merge_version = int(
    spark.sql(f"DESCRIBE HISTORY {catalog}.{GOLD_SCHEMA}.policyholder_alerts LIMIT 1").collect()[0]["version"]
)
start_cdf_version = int(ckpt_rows[0]["last_processed_version"]) + 1 if ckpt_rows else pre_merge_version + 1

spark.sql(f"""
MERGE INTO {catalog}.{GOLD_SCHEMA}.policyholder_alerts AS target
USING (
  SELECT
    exposure_key AS notification_key,
    policy_id,
    alert_id,
    holder_name,
    holder_email,
    holder_phone,
    policy_type,
    city,
    state,
    peril,
    severity,
    CASE WHEN urgency = 'Immediate' THEN 'SMS+EMAIL' ELSE 'EMAIL' END AS channel,
    {alert_msg_expr} AS alert_message,
    'READY_FOR_DISPATCH' AS dispatch_status,
    current_timestamp() AS created_at
  FROM {catalog}.{GOLD_SCHEMA}.policy_storm_exposures
) AS src
ON target.notification_key = src.notification_key
WHEN NOT MATCHED THEN INSERT *
""")

post_merge_version = int(
    spark.sql(f"DESCRIBE HISTORY {catalog}.{GOLD_SCHEMA}.policyholder_alerts LIMIT 1").collect()[0]["version"]
)

cdf_emitted = 0
if post_merge_version >= start_cdf_version:
    df_cdf_inserts = spark.sql(f"""
    SELECT
      notification_key,
      policy_id,
      alert_id,
      channel,
      state,
      peril,
      alert_message,
      _commit_version AS cdf_commit_version,
      _commit_timestamp AS cdf_commit_timestamp,
      current_timestamp() AS dispatched_at
    FROM table_changes('{catalog}.{GOLD_SCHEMA}.policyholder_alerts', {start_cdf_version}, {post_merge_version})
    WHERE _change_type = 'insert'
    """)
    cdf_emitted = df_cdf_inserts.count()
    if cdf_emitted > 0:
        df_cdf_inserts.write.format("delta").mode("append").saveAsTable(
            f"{catalog}.{GOLD_SCHEMA}.alert_dispatch_outbox"
        )

    spark.sql(f"""
    MERGE INTO {catalog}.{GOLD_SCHEMA}.cdf_dispatch_checkpoint AS t
    USING (
      SELECT
        'sms_email_outbox_dispatcher' AS consumer_name,
        CAST({post_merge_version} AS BIGINT) AS last_processed_version,
        current_timestamp() AS updated_at
    ) AS s
    ON t.consumer_name = s.consumer_name
    WHEN MATCHED THEN UPDATE SET *
    WHEN NOT MATCHED THEN INSERT *
    """)

print(f"CDF Consumer (`table_changes` v{start_cdf_version}..v{post_merge_version}) emitted {cdf_emitted:,} new alerts.")

# COMMAND ----------

# 5. Record Pipeline Observability Run Metrics
active_scd2 = spark.sql(f"SELECT COUNT(*) FROM {catalog}.{SILVER_SCHEMA}.policies_scd2 WHERE is_current = true").collect()[0][0]
hist_scd2 = spark.sql(f"SELECT COUNT(*) FROM {catalog}.{SILVER_SCHEMA}.policies_scd2 WHERE is_current = false").collect()[0][0]
quarantined_cnt = spark.table(f"{catalog}.{SILVER_SCHEMA}.quarantine_records").count()
gold_summary = spark.sql(f"""
SELECT
  COUNT(DISTINCT policy_id) AS exposed_policies,
  COALESCE(ROUND(SUM(insured_value), 2), 0.0) AS total_tiv
FROM {catalog}.{GOLD_SCHEMA}.policy_storm_exposures
""").collect()[0]

duration_sec = round(time.time() - run_start, 2)

spark.sql(f"""
INSERT INTO {catalog}.{GOLD_SCHEMA}.pipeline_observability_runs
VALUES (
  '{run_id}',
  '{env_prefix or "default"}',
  {int(active_scd2)},
  {int(hist_scd2)},
  {int(quarantined_cnt)},
  {h3_candidates},
  {border_pruned},
  {int(gold_summary['exposed_policies'])},
  {float(gold_summary['total_tiv'])},
  {int(cdf_emitted)},
  {duration_sec},
  current_timestamp()
)
""")

display(spark.table(f"{catalog}.{GOLD_SCHEMA}.pipeline_observability_runs").orderBy(F.col("logged_at").desc()))
