# Databricks notebook source
# MAGIC %md
# MAGIC # 02 — Silver Layer: Dead-Letter Quarantine, SCD Type 2 Policies & Two-Stage H3 Tessellation
# MAGIC **Data Engineer Professional Patterns Implemented:**
# MAGIC 1. **Dead-Letter Quarantine (`quarantine_records`):** Captures corrupt `_rescued_data`, invalid GPS/financial invariants, inverted storm windows, and unparseable GeoJSON polygons without halting streaming jobs.
# MAGIC 2. **Atomic SCD Type 2 Policy History (`policies_scd2`):** Single-pass Delta `MERGE INTO` tracking historical address/coverage versions (`effective_from`, `effective_to`, `is_current`) for `INSERT`, `UPDATE`, and `DELETE` CDC events.
# MAGIC 3. **Stateful Watermarked Streaming + `h3_try_tessellateaswkb`:** Deduplicates storm bulletins using `withWatermark("effective_ts", "2 hours")` and decomposes polygons into `(h3_cell_id, is_core_cell, chip_wkb)` chips.
# MAGIC 4. **Liquid Clustering (`CLUSTER BY`):** Co-locates 50M-scale policies and storm chips by `h3_cell_id` for maximum Delta file skipping.

# COMMAND ----------

# MAGIC %run ./00_config

# COMMAND ----------

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

dbutils.widgets.text("catalog", DEFAULT_CATALOG, "Unity Catalog")
dbutils.widgets.text("env_prefix", "", "Env Prefix (e.g. dev / prod)")

catalog = dbutils.widgets.get("catalog") or DEFAULT_CATALOG
env_prefix = dbutils.widgets.get("env_prefix") or ""
BRONZE_SCHEMA, SILVER_SCHEMA, GOLD_SCHEMA = resolve_schemas(env_prefix)
volume_path = get_volume_path(catalog, BRONZE_SCHEMA)

for ckpt in ["_checkpoints/silver_policies_scd2", "_checkpoints/silver_weather_h3"]:
    dbutils.fs.mkdirs(f"{volume_path}/{ckpt}")

# 1. Create Liquid Clustered Silver & Quarantine Tables
spark.sql(f"""
CREATE TABLE IF NOT EXISTS {catalog}.{SILVER_SCHEMA}.quarantine_records (
  dataset_name STRING,
  record_id STRING,
  failed_rule STRING,
  raw_payload STRING,
  source_file STRING,
  quarantined_at TIMESTAMP
) USING DELTA
CLUSTER BY (dataset_name, quarantined_at)
""")

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {catalog}.{SILVER_SCHEMA}.policies_scd2 (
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
  insured_value DOUBLE,
  deductible DOUBLE,
  h3_cell_id BIGINT,
  h3_cell_hex STRING,
  base_vulnerability_factor DOUBLE,
  policy_status STRING,
  record_hash STRING,
  effective_from TIMESTAMP,
  effective_to TIMESTAMP,
  is_current BOOLEAN,
  _updated_at TIMESTAMP
) USING DELTA
CLUSTER BY (h3_cell_id, state)
""")

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {catalog}.{SILVER_SCHEMA}.storm_polygons_h3 (
  alert_id STRING,
  h3_cell_id BIGINT,
  h3_cell_hex STRING,
  is_core_cell BOOLEAN,
  chip_wkb BINARY,
  source STRING,
  event_type STRING,
  peril STRING,
  severity STRING,
  urgency STRING,
  hail_inches DOUBLE,
  wind_gust_mph DOUBLE,
  headline STRING,
  area_desc STRING,
  effective_utc TIMESTAMP,
  expires_utc TIMESTAMP,
  _processed_at TIMESTAMP
) USING DELTA
CLUSTER BY (h3_cell_id)
""")

# COMMAND ----------

# 2. Incremental Streaming CDC -> Quarantine + Atomic SCD Type 2 Policy Dimension
def process_policy_cdc_microbatch(batch_df: DataFrame, batch_id: int) -> None:
    if batch_df.isEmpty():
        return
    batch_df.createOrReplaceTempView("_incoming_policy_cdc")

    # Route invalid CDC rows to Dead-Letter Quarantine
    spark.sql(f"""
    INSERT INTO {catalog}.{SILVER_SCHEMA}.quarantine_records
    SELECT
      'raw_policy_cdc' AS dataset_name,
      COALESCE(policy_id, 'UNKNOWN') AS record_id,
      CASE
        WHEN _rescued_data IS NOT NULL THEN 'MALFORMED_JSON_RESCUED_DATA'
        WHEN policy_id IS NULL THEN 'NULL_PRIMARY_KEY'
        WHEN latitude NOT BETWEEN -90.0 AND 90.0 OR longitude NOT BETWEEN -180.0 AND 180.0 THEN 'INVALID_WGS84_COORDINATES'
        WHEN insured_value <= 0 OR deductible < 0 OR deductible >= insured_value THEN 'INVALID_FINANCIAL_COVERAGE_BOUNDS'
        ELSE 'UNKNOWN_DQ_VIOLATION'
      END AS failed_rule,
      to_json(struct(*)) AS raw_payload,
      _source_file AS source_file,
      current_timestamp() AS quarantined_at
    FROM _incoming_policy_cdc
    WHERE _rescued_data IS NOT NULL
       OR policy_id IS NULL
       OR latitude NOT BETWEEN -90.0 AND 90.0
       OR longitude NOT BETWEEN -180.0 AND 180.0
       OR insured_value <= 0
       OR deductible < 0
       OR deductible >= insured_value
    """)

    # Deduplicate valid CDC events per policy_id (latest sequence_num wins) & compute H3 + record_hash
    spark.sql(f"""
    CREATE OR REPLACE TEMP VIEW _deduped_valid_policy_cdc AS
    WITH ranked AS (
      SELECT
        policy_id,
        holder_name,
        holder_email,
        holder_phone,
        policy_type,
        asset_detail,
        metro,
        state,
        county,
        city,
        zip_code,
        CAST(latitude AS DOUBLE) AS latitude,
        CAST(longitude AS DOUBLE) AS longitude,
        CAST(insured_value AS DOUBLE) AS insured_value,
        CAST(deductible AS DOUBLE) AS deductible,
        cdc_op,
        sequence_num,
        COALESCE(to_timestamp(event_ts), current_timestamp()) AS event_ts,
        ROW_NUMBER() OVER (PARTITION BY policy_id ORDER BY sequence_num DESC, _ingested_at DESC) AS rn
      FROM _incoming_policy_cdc
      WHERE _rescued_data IS NULL
        AND policy_id IS NOT NULL
        AND latitude BETWEEN -90.0 AND 90.0
        AND longitude BETWEEN -180.0 AND 180.0
        AND insured_value > 0
        AND deductible >= 0
        AND deductible < insured_value
    )
    SELECT
      *,
      h3_longlatash3(longitude, latitude, {H3_RESOLUTION}) AS h3_cell_id,
      h3_longlatash3string(longitude, latitude, {H3_RESOLUTION}) AS h3_cell_hex,
      CASE
        WHEN policy_type = 'Personal Auto' AND asset_detail LIKE '%Garage%' THEN 0.03
        WHEN policy_type = 'Personal Auto' AND asset_detail LIKE '%Carport%' THEN 0.09
        WHEN policy_type = 'Personal Auto' THEN 0.22
        WHEN policy_type = 'Homeowners' AND asset_detail LIKE '%12yr%' THEN 0.14
        WHEN policy_type = 'Homeowners' AND asset_detail LIKE '%Metal%' THEN 0.04
        ELSE 0.08
      END AS base_vulnerability_factor,
      sha2(concat_ws('||', policy_type, asset_detail, CAST(latitude AS STRING),
                     CAST(longitude AS STRING), CAST(insured_value AS STRING),
                     CAST(deductible AS STRING)), 256) AS record_hash
    FROM ranked
    WHERE rn = 1
    """)

    # Single-pass Atomic SCD Type 2 MERGE (closes changed/deleted active versions & inserts new current versions)
    spark.sql(f"""
    MERGE INTO {catalog}.{SILVER_SCHEMA}.policies_scd2 AS target
    USING (
      SELECT src.policy_id AS merge_key, src.*
      FROM _deduped_valid_policy_cdc src
      UNION ALL
      SELECT CAST(NULL AS STRING) AS merge_key, src.*
      FROM _deduped_valid_policy_cdc src
      INNER JOIN {catalog}.{SILVER_SCHEMA}.policies_scd2 cur
        ON cur.policy_id = src.policy_id AND cur.is_current = true
      WHERE src.cdc_op IN ('I', 'U')
        AND cur.record_hash <> src.record_hash
    ) AS staged
    ON target.policy_id = staged.merge_key AND target.is_current = true
    WHEN MATCHED AND staged.cdc_op = 'D' THEN
      UPDATE SET
        target.is_current = false,
        target.policy_status = 'CANCELLED',
        target.effective_to = staged.event_ts,
        target._updated_at = current_timestamp()
    WHEN MATCHED AND target.record_hash <> staged.record_hash THEN
      UPDATE SET
        target.is_current = false,
        target.effective_to = staged.event_ts,
        target._updated_at = current_timestamp()
    WHEN NOT MATCHED AND staged.cdc_op IN ('I', 'U') THEN
      INSERT (
        policy_id, holder_name, holder_email, holder_phone, policy_type, asset_detail,
        metro, state, county, city, zip_code, latitude, longitude, insured_value, deductible,
        h3_cell_id, h3_cell_hex, base_vulnerability_factor, policy_status, record_hash,
        effective_from, effective_to, is_current, _updated_at
      )
      VALUES (
        staged.policy_id, staged.holder_name, staged.holder_email, staged.holder_phone,
        staged.policy_type, staged.asset_detail, staged.metro, staged.state, staged.county,
        staged.city, staged.zip_code, staged.latitude, staged.longitude, staged.insured_value,
        staged.deductible, staged.h3_cell_id, staged.h3_cell_hex, staged.base_vulnerability_factor,
        'ACTIVE', staged.record_hash, staged.event_ts, TIMESTAMP '9999-12-31 23:59:59',
        true, current_timestamp()
      )
    """)


q_scd2 = (
    spark.readStream
    .table(f"{catalog}.{BRONZE_SCHEMA}.raw_policy_cdc")
    .writeStream
    .foreachBatch(process_policy_cdc_microbatch)
    .option("checkpointLocation", f"{volume_path}/_checkpoints/silver_policies_scd2")
    .trigger(availableNow=True)
    .start()
)
q_scd2.awaitTermination()

# COMMAND ----------

# 3. Stateful Watermarked Storm Stream -> Quarantine + H3 Core/Border Chip Tessellation
def process_weather_microbatch(batch_df: DataFrame, batch_id: int) -> None:
    if batch_df.isEmpty():
        return
    batch_df.createOrReplaceTempView("_incoming_weather_alerts")

    # Quarantine malformed GeoJSON or inverted expiry windows
    spark.sql(f"""
    INSERT INTO {catalog}.{SILVER_SCHEMA}.quarantine_records
    SELECT
      'raw_weather_alerts' AS dataset_name,
      COALESCE(alert_id, 'UNKNOWN') AS record_id,
      CASE
        WHEN _rescued_data IS NOT NULL THEN 'MALFORMED_JSON_RESCUED_DATA'
        WHEN alert_id IS NULL OR geometry_geojson IS NULL THEN 'MISSING_ALERT_ID_OR_GEOMETRY'
        WHEN expires_ts <= effective_ts THEN 'INVERTED_ALERT_TIME_WINDOW'
        WHEN h3_try_tessellateaswkb(geometry_geojson, {H3_RESOLUTION}) IS NULL THEN 'INVALID_GEOJSON_TESSELLATION'
        ELSE 'UNKNOWN_DQ_VIOLATION'
      END AS failed_rule,
      to_json(struct(*)) AS raw_payload,
      _source_file AS source_file,
      current_timestamp() AS quarantined_at
    FROM _incoming_weather_alerts
    WHERE _rescued_data IS NOT NULL
       OR alert_id IS NULL
       OR geometry_geojson IS NULL
       OR expires_ts <= effective_ts
       OR h3_try_tessellateaswkb(geometry_geojson, {H3_RESOLUTION}) IS NULL
    """)

    # Tessellate valid polygons into core + boundary WKB chips and MERGE idempotently
    spark.sql(f"""
    MERGE INTO {catalog}.{SILVER_SCHEMA}.storm_polygons_h3 AS target
    USING (
      WITH deduped AS (
        SELECT
          *,
          ROW_NUMBER() OVER (PARTITION BY alert_id ORDER BY _ingested_at DESC) AS rn
        FROM _incoming_weather_alerts
        WHERE _rescued_data IS NULL
          AND alert_id IS NOT NULL
          AND geometry_geojson IS NOT NULL
          AND expires_ts > effective_ts
          AND h3_try_tessellateaswkb(geometry_geojson, {H3_RESOLUTION}) IS NOT NULL
      ),
      exploded AS (
        SELECT
          alert_id,
          source,
          event_type,
          peril,
          severity,
          urgency,
          CAST(COALESCE(hail_inches, 0.0) AS DOUBLE) AS hail_inches,
          CAST(COALESCE(wind_gust_mph, 0.0) AS DOUBLE) AS wind_gust_mph,
          headline,
          area_desc,
          effective_ts AS effective_utc,
          expires_ts AS expires_utc,
          EXPLODE(h3_try_tessellateaswkb(geometry_geojson, {H3_RESOLUTION})) AS tess
        FROM deduped
        WHERE rn = 1
      )
      SELECT
        alert_id,
        tess.cellid AS h3_cell_id,
        h3_h3tostring(tess.cellid) AS h3_cell_hex,
        tess.core AS is_core_cell,
        tess.chip AS chip_wkb,
        source,
        event_type,
        peril,
        severity,
        urgency,
        hail_inches,
        wind_gust_mph,
        headline,
        area_desc,
        effective_utc,
        expires_utc,
        current_timestamp() AS _processed_at
      FROM exploded
    ) AS src
    ON target.alert_id = src.alert_id AND target.h3_cell_id = src.h3_cell_id
    WHEN MATCHED THEN UPDATE SET *
    WHEN NOT MATCHED THEN INSERT *
    """)


q_weather_silver = (
    spark.readStream
    .table(f"{catalog}.{BRONZE_SCHEMA}.raw_weather_alerts")
    .withColumn("effective_ts", F.coalesce(F.to_timestamp("effective_utc"), F.current_timestamp()))
    .withColumn("expires_ts", F.to_timestamp("expires_utc"))
    .withWatermark("effective_ts", "2 hours")
    .dropDuplicatesWithinWatermark(["alert_id"])
    .writeStream
    .foreachBatch(process_weather_microbatch)
    .option("checkpointLocation", f"{volume_path}/_checkpoints/silver_weather_h3")
    .trigger(availableNow=True)
    .start()
)
q_weather_silver.awaitTermination()

print("Active SCD2 policies:", spark.sql(f"SELECT COUNT(*) FROM {catalog}.{SILVER_SCHEMA}.policies_scd2 WHERE is_current = true").collect()[0][0])
print("Historical/Expired SCD2 versions:", spark.sql(f"SELECT COUNT(*) FROM {catalog}.{SILVER_SCHEMA}.policies_scd2 WHERE is_current = false").collect()[0][0])
print("Quarantined bad records:", spark.table(f"{catalog}.{SILVER_SCHEMA}.quarantine_records").count())
print("Tessellated storm H3 chips:", spark.table(f"{catalog}.{SILVER_SCHEMA}.storm_polygons_h3").count())
