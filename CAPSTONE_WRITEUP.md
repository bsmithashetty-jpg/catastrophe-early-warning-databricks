# Capstone Write-Up: Property & Auto Catastrophe Early-Warning Lakehouse Pipeline

**Environment:** Databricks Free Edition (Serverless Compute & Unity Catalog — configured at 5,000 policies for quota safety, architected for 50M+ policies)  
**Use Case:** Spatially matching severe weather storm polygons (NOAA/NWS & Open-Meteo: hail, flash flood, tornado, hurricane) against insured home and auto locations to warn policyholders ahead of impact and quantify Total Insured Value (TIV) at risk for mobile claims adjuster pre-positioning.

---

## 1. Pipeline Map (Raw Source Data to Governed Gold Tables)

1. **Ingestion:** Distributed policy Change Data Capture (`INSERT`/`UPDATE`/`DELETE`) batches and NOAA/NWS storm polygon NDJSON files land in Unity Catalog Volume `/Volumes/workspace/cat_bronze/landing_zone/` and stream incrementally via dual **Auto Loader (`cloudFiles`)** pipelines with `_rescued_data` capture. *(Built-in storm replay runs natively inside Free Edition; external live polling via `scripts/fetch_live_weather.py` bridges Free Edition's serverless outbound domain allowlist.)*
2. **Bronze:** Raw CDC policy events and weather alerts are appended unaltered with `_source_file` and `_ingested_at` lineage into **Liquid-Clustered Delta Lake** tables (`workspace.cat_bronze.raw_policy_cdc`, `raw_weather_alerts`).
3. **Silver:** Streaming `foreachBatch` pipelines route malformed records to a Dead-Letter Quarantine table (`workspace.cat_silver.quarantine_records`), maintain historical **SCD Type 2** policy versions (`policies_scd2`), deduplicate storm bulletins using a 2-hour watermark, and decompose polygons into Resolution-7 core and boundary WKB chips via **`h3_try_tessellateaswkb`** (`storm_polygons_h3`).
4. **Gold:** A **Two-Stage Spatial Join** (`h3_cell_id` equi-join + exact `st_contains` verification on boundary WKB chips) populates `workspace.cat_gold.policy_storm_exposures`, `carrier_tiv_at_risk` (TIV at risk and mobile adjuster counts for AI/BI Dashboards), `policyholder_alerts` (with **Delta Change Data Feed** streaming new inserts via `table_changes()` into `alert_dispatch_outbox`), and `pipeline_observability_runs`. *(External Twilio/SendGrid SMS webhook delivery from `alert_dispatch_outbox` is **design-only** due to Free Edition outbound network limits.)*
5. **Governance:** **Unity Catalog** enforces schema isolation, least-privilege `GRANT` permissions, native **Dynamic Column Masks (`SET MASK`)** on policyholder phone/email columns, and **Row-Level Security (`SET ROW FILTER`)** by state on `carrier_tiv_at_risk`.
6. **Scheduling:** **Databricks Workflows (Lakeflow Jobs)** orchestrates the 4-task DAG (packaged via multi-environment **Databricks Asset Bundles** in `databricks.yml`) using a **File Arrival trigger** on the landing volume.

---

## 2. Databricks Feature Mapping

| Stage | Databricks Feature | Why This Feature Fits the Stage |
| :--- | :--- | :--- |
| **1. Ingestion** | **Auto Loader (`cloudFiles`) & Unity Catalog Volumes** | Auto Loader incrementally ingests newly landed CDC and weather JSON files with checkpointing, `addNewColumns` schema evolution, and `_rescued_data` capture without rescanning historical files. |
| **2. Bronze** | **Delta Lake Tables with Liquid Clustering (`CLUSTER BY`)** | Delta Lake guarantees ACID appends and immutable raw auditability while Liquid Clustering co-locates records on disk without rigid partition skew at 50M-policy scale. |
| **3. Silver** | **Medallion Silver Delta (`MERGE` SCD2), Watermarks & H3 Tessellation** | Atomic Delta `MERGE` preserves SCD Type 2 coverage history while `h3_try_tessellateaswkb` decomposes storm polygons into integer-indexed core and boundary WKB chips. |
| **4. Gold** | **Medallion Gold Delta, `ST_Contains`, Change Data Feed & AI/BI** | Combining H3 pre-filtering with exact `st_contains` on border chips eliminates false-positive alerts, while Delta Change Data Feed (`table_changes`) streams only new alerts downstream. |
| **5. Governance** | **Unity Catalog (`GRANT`, `SET ROW FILTER`, `SET MASK`)** | Unity Catalog enforces column-level PII masking and regional state row filtering directly on base Gold tables alongside automated column-level data lineage. |
| **6. Scheduling** | **Databricks Workflows & Databricks Asset Bundles (DABs)** | Workflows manages retries, sequential task dependencies, and event-driven File Arrival triggers across `dev` and `prod` bundle targets on serverless compute. |

---

## 3. Data Quality and Governance Note

* **Access Control on Gold Tables (Unity Catalog):** Assets are isolated in catalog `workspace` across `cat_bronze`, `cat_silver`, and `cat_gold`. Analysts receive read-only access strictly on Gold tables via `GRANT USE CATALOG ON CATALOG workspace`, `GRANT USE SCHEMA ON SCHEMA workspace.cat_gold`, and `GRANT SELECT ON TABLE workspace.cat_gold.carrier_tiv_at_risk` / `policyholder_alerts` to `account users` *(multi-team SCIM groups like `tx_field_adjusters` and `claims_dispatch_svc` are **design-only** principals in single-user Free Edition)*. Native **Dynamic Column Masks** (`ALTER COLUMN holder_phone SET MASK mask_phone_fn`) redact PII in place (`***-***-XXXX`), and **Row-Level Security** (`SET ROW FILTER regional_adjuster_row_filter ON (state)`) restricts regional adjusters to their assigned state.
* **Silver-to-Gold Data Quality & Quarantine Checks:** Invalid upstream records (`_rescued_data IS NOT NULL`, out-of-bounds WGS84 coordinates, `insured_value <= 0`, `deductible >= insured_value`, inverted storm timestamps, or `h3_try_tessellateaswkb(...) IS NULL`) are routed to `workspace.cat_silver.quarantine_records` with failure reason codes. Between Silver and Gold, active SCD2 records (`is_current = true`) undergo **two-stage spatial verification**—pruning border false positives via `st_contains(st_geomfromwkb(chip_wkb, 4326), st_point(longitude, latitude, 4326))`—followed by composite-key deduplication on `(policy_id, alert_id)` so TIV at risk is never inflated and policyholders never receive duplicate alerts.

---

## 4. Scheduling Note

The pipeline runs as a **Databricks Workflows** job (`[free_edition] Catastrophe Early-Warning Lakehouse (DE Pro)` in `databricks.yml`) with `max_concurrent_runs: 1` and task-level retries on serverless compute:
* **Task Order (Sequential 4-Task DAG):**  
  `1. ingest_cdc_and_weather_bronze` $\rightarrow$ `2. silver_scd2_quarantine_and_h3_tessellation` $\rightarrow$ `3. gold_twostage_spatial_cdf_and_observability` $\rightarrow$ `4. unity_catalog_row_filters_and_column_masks`
* **Trigger Configuration:** Uses a **File Arrival trigger** watching `/Volumes/workspace/cat_bronze/landing_zone/weather_alerts/` (`wait_after_last_change_seconds: 30`, `min_time_between_triggers_seconds: 900`) so urgent storm bulletins trigger exposure scoring within seconds while burning zero Free Edition compute quota during calm weather.

---

## 5. Next Steps (30-Day Learning Plan & Certification Path)

1. **Days 1–10 — Scale Benchmarking & Liquid Clustering File-Skipping Analysis:** Benchmark the distributed `spark.range()` generator at 2M–5M policies and inspect the SQL Warehouse Query Profile to quantify Parquet file pruning percentages on `CLUSTER BY (h3_cell_id, state)`.
2. **Days 11–20 — Lakeflow Declarative Pipelines Comparison:** Implement a parallel branch using Lakeflow `APPLY CHANGES INTO` (declarative SCD Type 2) to compare operational overhead and recovery semantics against custom `foreachBatch` + `MERGE INTO`.
3. **Days 21–30 — Attribute-Based Access Control (ABAC) & System Table Auditing:** Practice catalog-wide governed-tag ABAC policies and `system.lakeflow` / `system.access.audit` SLA queries in a 14-day Enterprise trial environment.
* **Target Certification Path — Databricks Certified Data Engineer Professional:** Because this pipeline directly implements stateful Structured Streaming with watermarks, SCD Type 2 CDC merges, Delta Change Data Feed (`table_changes`), Liquid Clustering performance optimization, Unity Catalog Row Filters/Column Masks, and Python wheel CI/CD with Databricks Asset Bundles, pursuing the *Databricks Certified Data Engineer Professional* credential is the natural next milestone to validate production-scale lakehouse architecture mastery.
