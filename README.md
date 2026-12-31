# Property & Auto Catastrophe Early-Warning Platform (Databricks DE Professional)

Enterprise-grade, **50-Million-Policy-Ready** Medallion Lakehouse built to run out-of-the-box on **Databricks Free Edition** (`num_policies = 5000` default to stay well within Free Edition daily serverless quotas, scaling to `50,000,000` via a single parameter).

## Data Engineer Professional Architecture Highlights

| Domain | Enterprise Pattern Implemented | File / Location |
| :--- | :--- | :--- |
| **50M-Scale Distributed Generation** | Zero-driver-memory `spark.range()` CDC generator (`INSERT`, `UPDATE`, `DELETE` + DQ fault injection) | `notebooks/01_bronze_ingestion.py` |
| **Incremental Ingestion** | Dual **Auto Loader (`cloudFiles`)** streams with `_rescued_data`, `addNewColumns`, and `availableNow=True` | `notebooks/01_bronze_ingestion.py` |
| **SCD Type 2 History** | Single-pass atomic Delta `MERGE INTO` tracking historical policy versions (`effective_from`, `effective_to`, `is_current`) | `notebooks/02_silver_h3_geospatial.py` |
| **Dead-Letter Quarantine** | Non-blocking routing of malformed JSON, invalid coordinates/financials, and corrupt GeoJSON into `quarantine_records` | `notebooks/02_silver_h3_geospatial.py` |
| **Stateful Watermarking** | `withWatermark("effective_ts", "2 hours")` + `dropDuplicatesWithinWatermark(["alert_id"])` | `notebooks/02_silver_h3_geospatial.py` |
| **Two-Stage Spatial Join** | `h3_try_tessellateaswkb` (`core` vs `chip` WKB) + `st_contains(..., st_point(..., 4326))` evaluated *only* on border cells | `notebooks/02_silver_h3_geospatial.py`, `notebooks/03_gold_exposures_and_alerts.py` |
| **Storage Optimization** | **Liquid Clustering (`CLUSTER BY`)** on `h3_cell_id`, `state`, and `peril` + incremental `OPTIMIZE` | All Bronze / Silver / Gold tables |
| **Delta Change Data Feed** | `delta.enableChangeDataFeed = true` + checkpointed `table_changes()` consumer populating `alert_dispatch_outbox` | `notebooks/03_gold_exposures_and_alerts.py` |
| **Observability** | `pipeline_observability_runs` tracking runtime, SCD2 counts, quarantined rows, pruned border false-positives & CDF volume | `notebooks/03_gold_exposures_and_alerts.py` |
| **Fine-Grained UC Security** | Native Unity Catalog **Dynamic Column Masks (`SET MASK`)** and **Row-Level Security (`SET ROW FILTER`)** | `notebooks/04_governance_and_security.py` |
| **Packaging & CI/CD** | Installable `cat_warning` Python `.whl`, `unittest`/`pytest` suite, GitHub Actions CI, and multi-target DABs (`dev`/`prod`) | `pyproject.toml`, `src/cat_warning/`, `tests/`, `databricks.yml` |

## Repository Structure

```text
catastrophe-early-warning-databricks/
├── CAPSTONE_WRITEUP.md                     # 2-page Capstone Write-Up (Markdown)
├── CAPSTONE_WRITEUP.pdf                    # 2-page formatted Capstone Write-Up (PDF)
├── databricks.yml                          # Multi-env (free_edition / dev / prod) Asset Bundle + wheel build
├── pyproject.toml                          # Python wheel build config for src/cat_warning
├── .github/workflows/ci.yml                # Automated unit tests, syntax checks & wheel build
├── src/cat_warning/
│   ├── __init__.py
│   └── domain.py                           # Pure testable domain rules, loss math & GeoJSON builders
├── tests/
│   └── test_domain.py                      # Unit test suite for domain rules & DQ invariants
├── notebooks/
│   ├── 00_config.py                        # Multi-env schema resolver & package bootstrap
│   ├── 01_bronze_ingestion.py              # Distributed spark.range() CDC seed + Dual Auto Loader
│   ├── 02_silver_h3_geospatial.py          # Quarantine, Atomic SCD Type 2, Watermark & H3 WKB chips
│   ├── 03_gold_exposures_and_alerts.py     # 2-Stage H3 + ST_Contains join, CDF outbox & Observability
│   └── 04_governance_and_security.py       # Native Unity Catalog SET ROW FILTER, SET MASK & GRANTs
├── sql/
│   └── aibi_dashboard_queries.sql          # Ready-to-paste SQL datasets for Databricks AI/BI Dashboards
└── scripts/
    └── fetch_live_weather.py               # Optional external live NOAA/NWS + Open-Meteo collector
```

## Running in Databricks Free Edition (5 Minutes)

1. Import this repository into **Databricks Free Edition** (via **Workspace → Create → Git folder** or upload folders directly).
2. Run `notebooks/01_bronze_ingestion.py` on **Serverless** compute (keep default widget `num_policies = 5000`; scales up to `50000000` on enterprise workspaces).
3. Run `notebooks/02_silver_h3_geospatial.py` to populate `policies_scd2`, `storm_polygons_h3`, and inspect caught fault-injection rows in `quarantine_records`.
4. Run `notebooks/03_gold_exposures_and_alerts.py` to execute the Two-Stage `H3` + `ST_Contains` spatial join, stream newly inserted alerts via Delta Change Data Feed (`table_changes`), and inspect `pipeline_observability_runs`.
5. Run `notebooks/04_governance_and_security.py` to bind Dynamic Column Masks (`***-***-XXXX`) and Row-Level Security filters directly onto `workspace.cat_gold` tables.
6. Open **Dashboards → Create AI/BI Dashboard** and paste the 4 datasets from `sql/aibi_dashboard_queries.sql`.
