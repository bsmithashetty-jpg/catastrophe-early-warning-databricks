# Databricks notebook source
# MAGIC %md
# MAGIC # 01 — Distributed CDC Seed & Dual Auto Loader Bronze Ingestion (50M-Ready)
# MAGIC **Data Engineer Professional Patterns Implemented:**
# MAGIC 1. **Zero-Driver-Bottleneck Generation (`spark.range`):** Generates `5,000` policies by default (and scales linearly to `50,000,000` by changing the `num_policies` widget—zero Python loops on the driver).
# MAGIC 2. **Change Data Capture (CDC) Feed:** Emits realistic `INSERT`, `UPDATE` (garaging/coverage edits), `DELETE` (cancellations), and deliberate corrupt DQ probes into Unity Catalog Volumes.
# MAGIC 3. **Dual Auto Loader (`cloudFiles`) Streams:** Incrementally ingests both `policy_cdc` and `weather_alerts` with `rescuedDataColumn = "_rescued_data"`, `schemaEvolutionMode = "addNewColumns"`, and `trigger(availableNow=True)` to preserve Free Edition serverless quota.

# COMMAND ----------

# MAGIC %run ./00_config

# COMMAND ----------

import json
import urllib.request
from datetime import datetime, timezone
from pyspark.sql import functions as F

dbutils.widgets.text("catalog", DEFAULT_CATALOG, "Unity Catalog")
dbutils.widgets.text("env_prefix", "", "Env Prefix (e.g. dev / prod)")
dbutils.widgets.text("num_policies", str(DEFAULT_NUM_POLICIES), "Portfolio Size (5000 -> 50000000)")

catalog = dbutils.widgets.get("catalog") or DEFAULT_CATALOG
env_prefix = dbutils.widgets.get("env_prefix") or ""
num_policies = int(dbutils.widgets.get("num_policies") or DEFAULT_NUM_POLICIES)

BRONZE_SCHEMA, SILVER_SCHEMA, GOLD_SCHEMA = resolve_schemas(env_prefix)
volume_path = get_volume_path(catalog, BRONZE_SCHEMA)

# 1. Provision Unity Catalog Schemas & Managed Landing Volume Directories
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog}.{BRONZE_SCHEMA}")
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog}.{SILVER_SCHEMA}")
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog}.{GOLD_SCHEMA}")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {catalog}.{BRONZE_SCHEMA}.{LANDING_VOLUME}")

for sub in [
    "policy_cdc",
    "weather_alerts",
    "_checkpoints/policy_cdc",
    "_checkpoints/weather_alerts",
    "_schemas/policy_cdc",
    "_schemas/weather_alerts",
]:
    dbutils.fs.mkdirs(f"{volume_path}/{sub}")

print(f"Initialized `{catalog}` ({BRONZE_SCHEMA}, {SILVER_SCHEMA}, {GOLD_SCHEMA}) | Portfolio target: {num_policies:,}")

# COMMAND ----------

# 2. Distributed Spark-Native Policy CDC Generator (Scales from 5,000 to 50,000,000 rows without driver OOM)
hubs_json = json.dumps(US_METRO_HUBS)
existing_cdc_files = dbutils.fs.ls(f"{volume_path}/policy_cdc")

# Broadcast tiny 12-row metro lookup array as Spark literal structs
hub_structs = F.array(*[
    F.struct(
        F.lit(h["metro"]).alias("metro"),
        F.lit(h["state"]).alias("state"),
        F.lit(h["county"]).alias("county"),
        F.lit(h["city"]).alias("city"),
        F.lit(h["zip"]).alias("zip_code"),
        F.lit(float(h["lat"])).alias("base_lat"),
        F.lit(float(h["lon"])).alias("base_lon"),
    )
    for h in US_METRO_HUBS
])

home_assets = F.array(
    F.lit("Asphalt Shingle (12yr)"),
    F.lit("Architectural Shingle (4yr)"),
    F.lit("Metal Roof"),
    F.lit("Clay Tile"),
)
auto_assets = F.array(
    F.lit("2024 Ford F-150 (Driveway)"),
    F.lit("2023 Toyota RAV4 (Open Lot)"),
    F.lit("2025 Honda CR-V (Carport)"),
    F.lit("2022 Tesla Model Y (Garage)"),
)

batch_id = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")

if len(existing_cdc_files) == 0:
    # Initial Bootstrap Snapshot: Distributed `spark.range(1, num_policies + 1)` (op = 'I', sequence_num = 1)
    num_partitions = max(4, min(200, num_policies // 250_000 + 4))
    df_init = (
        spark.range(1, num_policies + 1, 1, num_partitions)
        .withColumn("hub", F.element_at(hub_structs, (F.col("id") % F.lit(len(US_METRO_HUBS)) + 1).cast("int")))
        .withColumn("is_home", (F.pmod(F.hash(F.col("id")), F.lit(10)) < 6))
        .select(
            F.format_string("POL-%08d", F.col("id")).alias("policy_id"),
            F.format_string("Policyholder_%08d", F.col("id")).alias("holder_name"),
            F.format_string("holder%08d@example-insured.com", F.col("id")).alias("holder_email"),
            F.concat(
                F.lit("+1-555-"),
                F.format_string("%03d", F.lit(200) + F.pmod(F.col("id"), F.lit(799))),
                F.lit("-"),
                F.format_string("%04d", F.lit(1000) + F.pmod(F.col("id") * 37, F.lit(8999))),
            ).alias("holder_phone"),
            F.when(F.col("is_home"), F.lit("Homeowners")).otherwise(F.lit("Personal Auto")).alias("policy_type"),
            F.when(
                F.col("is_home"),
                F.element_at(home_assets, (F.pmod(F.col("id"), F.lit(4)) + 1).cast("int")),
            ).otherwise(
                F.element_at(auto_assets, (F.pmod(F.col("id"), F.lit(4)) + 1).cast("int")),
            ).alias("asset_detail"),
            F.col("hub.metro").alias("metro"),
            F.col("hub.state").alias("state"),
            F.col("hub.county").alias("county"),
            F.col("hub.city").alias("city"),
            F.col("hub.zip_code").alias("zip_code"),
            F.round(F.col("hub.base_lat") + (F.rand(42) - 0.5) * 0.28, 6).alias("latitude"),
            F.round(F.col("hub.base_lon") + (F.rand(99) - 0.5) * 0.28, 6).alias("longitude"),
            F.when(
                F.col("is_home"),
                F.round(F.lit(220000.0) + F.rand(7) * 730000.0, -2),
            ).otherwise(
                F.round(F.lit(18000.0) + F.rand(13) * 67000.0, -2),
            ).alias("insured_value"),
            F.when(F.col("is_home"), F.lit(2500.0)).otherwise(F.lit(500.0)).alias("deductible"),
            F.lit("I").alias("cdc_op"),
            F.lit(1).cast("bigint").alias("sequence_num"),
            F.current_timestamp().alias("event_ts"),
        )
    )
    df_init.write.mode("append").json(f"{volume_path}/policy_cdc/batch_{batch_id}_init")
    print(f"Wrote distributed initial CDC snapshot ({num_policies:,} INSERTs) to Volume.")

# Always emit a lightweight incremental CDC delta batch (Updates, Deletes + 2 corrupt DQ quarantine probes)
cdc_sample_count = min(25, max(5, num_policies // 200))
seq_base = int(datetime.now(timezone.utc).timestamp())
df_delta_cdc = (
    spark.range(1, cdc_sample_count + 1)
    .withColumn("hub", F.element_at(hub_structs, (F.col("id") % F.lit(len(US_METRO_HUBS)) + 1).cast("int")))
    .select(
        F.format_string("POL-%08d", F.col("id")).alias("policy_id"),
        F.format_string("Policyholder_%08d", F.col("id")).alias("holder_name"),
        F.format_string("holder%08d@example-insured.com", F.col("id")).alias("holder_email"),
        F.lit("+1-555-800-9999").alias("holder_phone"),
        F.when(F.col("id") % 2 == 0, F.lit("Personal Auto")).otherwise(F.lit("Homeowners")).alias("policy_type"),
        # Simulate policyholders moving vehicles into garages or upgrading roofs (SCD Type 2 history trigger!)
        F.when(F.col("id") % 2 == 0, F.lit("2024 Ford F-150 (Garage)"))
         .otherwise(F.lit("Metal Roof")).alias("asset_detail"),
        F.col("hub.metro").alias("metro"),
        F.col("hub.state").alias("state"),
        F.col("hub.county").alias("county"),
        F.col("hub.city").alias("city"),
        F.col("hub.zip_code").alias("zip_code"),
        # Inject 1 out-of-range latitude (id == 1 -> lat 199.9) to prove Dead-Letter Quarantine works!
        F.when(F.col("id") == 1, F.lit(199.9)).otherwise(F.col("hub.base_lat")).alias("latitude"),
        F.col("hub.base_lon").alias("longitude"),
        # Inject 1 invalid negative insured_value (id == 2 -> -5000.0) for Quarantine testing
        F.when(F.col("id") == 2, F.lit(-5000.0)).otherwise(F.lit(425000.0)).alias("insured_value"),
        F.lit(1000.0).alias("deductible"),
        # id == 3 simulates a policy cancellation ('D'), rest are coverage/garaging updates ('U')
        F.when(F.col("id") == 3, F.lit("D")).otherwise(F.lit("U")).alias("cdc_op"),
        F.lit(seq_base).cast("bigint").alias("sequence_num"),
        F.current_timestamp().alias("event_ts"),
    )
)
df_delta_cdc.write.mode("append").json(f"{volume_path}/policy_cdc/batch_{batch_id}_cdc")
print(f"Wrote incremental CDC micro-batch ({cdc_sample_count} U/D/DQ-probe events) to Volume.")

# COMMAND ----------

# 3. Land Severe Weather GeoJSON Polygons (Live NOAA/NWS with Replay + Corrupt GeoJSON Quarantine Probe)
records = []
now_iso = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")

try:
    req = urllib.request.Request(
        "https://api.weather.gov/alerts/active?status=actual&message_type=alert",
        headers={"User-Agent": "InsuranceCatEarlyWarningPro/2.0", "Accept": "application/geo+json"},
    )
    with urllib.request.urlopen(req, timeout=6) as resp:
        payload = json.loads(resp.read().decode("utf-8"))
        for feat in payload.get("features", []):
            geom = feat.get("geometry")
            props = feat.get("properties", {})
            if geom and geom.get("type") in ("Polygon", "MultiPolygon"):
                event_name = props.get("event", "Severe Weather")
                if any(k in event_name for k in ("Hail", "Thunderstorm", "Tornado", "Flood", "Hurricane", "Wind", "Storm")):
                    peril = classify_noaa_peril(event_name)
                    records.append({
                        "alert_id": str(props.get("id", ""))[-36:],
                        "source": "NOAA_NWS_LIVE",
                        "event_type": event_name,
                        "peril": peril,
                        "severity": props.get("severity") or "Severe",
                        "urgency": props.get("urgency") or "Immediate",
                        "hail_inches": 1.5 if peril == "Hail" else 0.0,
                        "wind_gust_mph": 75.0 if peril in ("Hail", "Severe Wind") else 105.0 if peril in ("Tornado", "Hurricane") else 40.0,
                        "headline": props.get("headline") or event_name,
                        "area_desc": props.get("areaDesc") or "US Region",
                        "effective_utc": props.get("effective") or now_iso,
                        "expires_utc": props.get("expires") or now_iso,
                        "geometry_geojson": json.dumps(geom),
                    })
except Exception as exc:
    print(f"Direct NOAA egress blocked in Free Edition sandbox ({exc}); using storm replay + quarantine probe.")

if not records:
    records = get_replay_storm_alerts(include_corrupt_record=True)

landing_weather_file = f"{volume_path}/weather_alerts/alerts_{batch_id}.json"
dbutils.fs.put(landing_weather_file, "\n".join(json.dumps(r) for r in records), overwrite=True)
print(f"Landed {len(records)} weather polygon records to {landing_weather_file}")

# COMMAND ----------

# 4. Dual Auto Loader (cloudFiles) Incremental Streams -> Liquid Clustered Bronze Delta Tables
spark.sql(f"""
CREATE TABLE IF NOT EXISTS {catalog}.{BRONZE_SCHEMA}.raw_policy_cdc (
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
  cdc_op STRING,
  sequence_num BIGINT,
  event_ts STRING,
  _rescued_data STRING,
  _source_file STRING,
  _ingested_at TIMESTAMP
) USING DELTA
CLUSTER BY (state, policy_id)
""")

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {catalog}.{BRONZE_SCHEMA}.raw_weather_alerts (
  alert_id STRING,
  source STRING,
  event_type STRING,
  peril STRING,
  severity STRING,
  urgency STRING,
  hail_inches DOUBLE,
  wind_gust_mph DOUBLE,
  headline STRING,
  area_desc STRING,
  effective_utc STRING,
  expires_utc STRING,
  geometry_geojson STRING,
  _rescued_data STRING,
  _source_file STRING,
  _ingested_at TIMESTAMP
) USING DELTA
CLUSTER BY (alert_id)
""")

q_policies = (
    spark.readStream
    .format("cloudFiles")
    .option("cloudFiles.format", "json")
    .option("cloudFiles.schemaLocation", f"{volume_path}/_schemas/policy_cdc")
    .option("cloudFiles.schemaEvolutionMode", "addNewColumns")
    .option("cloudFiles.rescuedDataColumn", "_rescued_data")
    .option("cloudFiles.inferColumnTypes", "true")
    .load(f"{volume_path}/policy_cdc")
    .withColumn("_source_file", F.col("_metadata.file_path"))
    .withColumn("_ingested_at", F.current_timestamp())
    .writeStream
    .format("delta")
    .option("checkpointLocation", f"{volume_path}/_checkpoints/policy_cdc")
    .option("mergeSchema", "true")
    .trigger(availableNow=True)
    .toTable(f"{catalog}.{BRONZE_SCHEMA}.raw_policy_cdc")
)
q_policies.awaitTermination()

q_weather = (
    spark.readStream
    .format("cloudFiles")
    .option("cloudFiles.format", "json")
    .option("cloudFiles.schemaLocation", f"{volume_path}/_schemas/weather_alerts")
    .option("cloudFiles.schemaEvolutionMode", "addNewColumns")
    .option("cloudFiles.rescuedDataColumn", "_rescued_data")
    .option("cloudFiles.inferColumnTypes", "true")
    .load(f"{volume_path}/weather_alerts")
    .withColumn("_source_file", F.col("_metadata.file_path"))
    .withColumn("_ingested_at", F.current_timestamp())
    .writeStream
    .format("delta")
    .option("checkpointLocation", f"{volume_path}/_checkpoints/weather_alerts")
    .option("mergeSchema", "true")
    .trigger(availableNow=True)
    .toTable(f"{catalog}.{BRONZE_SCHEMA}.raw_weather_alerts")
)
q_weather.awaitTermination()

print("Bronze CDC rows:", spark.table(f"{catalog}.{BRONZE_SCHEMA}.raw_policy_cdc").count())
print("Bronze Weather rows:", spark.table(f"{catalog}.{BRONZE_SCHEMA}.raw_weather_alerts").count())
