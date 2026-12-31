-- ============================================================================
-- Databricks AI/BI Dashboard SQL Datasets (Serverless 2X-Small SQL Warehouse)
-- Schema default: workspace.cat_gold (use dev_cat_gold / prod_cat_gold per target)
-- ============================================================================

-- DATASET 1: Carrier Executive KPIs & Mobile Claims Adjuster Pre-Positioning
SELECT
  peril,
  severity,
  state,
  metro,
  county,
  policies_at_risk,
  home_policies_at_risk,
  auto_policies_at_risk,
  total_insured_value_at_risk_usd,
  projected_net_loss_usd,
  recommended_mobile_adjusters,
  storm_effective_utc,
  storm_expires_utc
FROM workspace.cat_gold.carrier_tiv_at_risk
ORDER BY total_insured_value_at_risk_usd DESC;

-- DATASET 2: Two-Stage Verified Property & Auto Exposure Map (Point / H3 Layer)
SELECT
  policy_id,
  policy_type,
  asset_detail,
  peril,
  severity,
  city,
  state,
  latitude,
  longitude,
  h3_cell_hex,
  is_core_cell,
  insured_value,
  expected_net_claim_usd
FROM workspace.cat_gold.policy_storm_exposures;

-- DATASET 3: Pipeline SLA, Spatial Pruning & Quarantine Observability Monitor
SELECT
  run_id,
  env_prefix,
  active_scd2_policies,
  historical_scd2_versions,
  quarantined_records,
  h3_candidate_matches,
  border_false_positives_pruned,
  verified_exposed_policies,
  total_tiv_at_risk_usd,
  cdf_new_alerts_emitted,
  duration_seconds,
  logged_at
FROM workspace.cat_gold.pipeline_observability_runs
ORDER BY logged_at DESC;

-- DATASET 4: Quarantine Audit Breakdown (Dead-Letter Root-Cause Monitor)
SELECT
  dataset_name,
  failed_rule,
  COUNT(*) AS quarantined_count,
  MAX(quarantined_at) AS latest_occurrence
FROM workspace.cat_silver.quarantine_records
GROUP BY dataset_name, failed_rule
ORDER BY quarantined_count DESC;
