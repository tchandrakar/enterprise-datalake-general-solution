# gold-use-cases

## Use-case philosophy

Silver in this POC is the fully-denormalized truth layer — one wide row per natural business entity (provider, payment event) with all attributes pre-joined and conformed, optimized for "I want every fact about this NPI" lookups. Gold flips the optimization axis: it is **purpose-built per consumer**, pre-aggregated, and shaped for a *specific* read pattern rather than a general one. Where Silver answers "what is true about entity X?", Gold answers "what is the analyst's KPI?", "what feature vector does the ML model need?", or "what does the ops UI render in 50ms?". Gold tables in this POC are intentionally narrower in scope, heavier on aggregation/windowing, often partitioned by the consumer's filter dimension (year, state, specialty), and most are MoR so streaming incrementals from Silver can land continuously via `MERGE INTO`. A few — like the wide provider-360 mart — are CoW because they are rebuilt as snapshots and queried by dashboards that benefit from compact, immutable files.

## Recommended Gold tables (5)

### gold.provider_360
- **Value proposition:** One wide row per NPI combining identity, location, specialty, MIPS quality signals, lifetime payment totals, and group affiliation — the canonical "single pane of glass" record for any provider-facing consumer.
- **Consumer persona:** Internal ops lookup service (control-plane UI provider search), analyst BI dashboards, downstream microservices needing a denormalized provider read model.
- **Grain:** One row per NPI (active providers only; deactivated providers carried with `is_active=false`).
- **Source Silver tables:** `silver.provider_master` (NPPES + DAC merged denorm), `silver.provider_payment_facts` (Open Payments rolled by NPI).
- **Partition spec:** `PARTITIONED BY (primary_specialty_bucket, state_code)` — analysts filter by specialty + state >90% of the time.
- **Write mode:** MoR — providers update continuously as NPPES weekly deltas and Open Payments republishes flow through.
- **Refresh cadence:** Continuous streaming (foreachBatch MERGE every Silver micro-batch, target latency < 5 min).
- **DDL:**
```sql
CREATE TABLE gold.provider_360 (
  npi               STRING,
  entity_type       STRING,              -- 'INDIVIDUAL' / 'ORGANIZATION'
  legal_name        STRING,
  display_name      STRING,
  credential        STRING,
  gender            STRING,
  primary_specialty STRING,
  primary_specialty_bucket STRING,       -- coarse bucket for partition pruning
  secondary_specialties ARRAY<STRING>,
  taxonomy_codes    ARRAY<STRING>,
  primary_taxonomy  STRING,
  license_states    ARRAY<STRING>,
  practice_address_line1 STRING,
  practice_city     STRING,
  state_code        STRING,
  zip5              STRING,
  county_fips       STRING,
  phone             STRING,
  group_pac_id      STRING,
  group_name        STRING,
  group_size        INT,
  hospital_affiliations ARRAY<STRING>,
  medical_school    STRING,
  graduation_year   INT,
  years_in_practice INT,
  telehealth_flag   BOOLEAN,
  is_sole_proprietor BOOLEAN,
  enumeration_date  DATE,
  last_update_date  DATE,
  is_active         BOOLEAN,
  -- Lifetime payment rollups
  lifetime_payment_amount_usd DECIMAL(18,2),
  lifetime_payment_count      BIGINT,
  lifetime_distinct_manufacturers INT,
  last_payment_date DATE,
  -- Provenance
  _gold_updated_ts  TIMESTAMP,
  _silver_snapshot_id BIGINT
)
USING iceberg
PARTITIONED BY (primary_specialty_bucket, state_code)
TBLPROPERTIES (
  'write.delete.mode'='merge-on-read',
  'write.update.mode'='merge-on-read',
  'write.merge.mode'='merge-on-read',
  'format-version'='2'
);
```
- **Top consumer query:**
```sql
-- Provider search by specialty + state for control-plane UI
SELECT npi, display_name, primary_specialty, practice_city, state_code,
       group_name, lifetime_payment_amount_usd
FROM gold.provider_360
WHERE primary_specialty_bucket = 'CARDIOLOGY'
  AND state_code = 'TX'
  AND is_active = TRUE
ORDER BY lifetime_payment_amount_usd DESC
LIMIT 100;
```
- **Streaming MERGE body:**
```sql
-- Inside foreachBatch on streaming read of silver.provider_master
MERGE INTO gold.provider_360 t
USING (
  SELECT pm.npi, pm.entity_type, pm.legal_name, pm.display_name, pm.credential,
         pm.gender, pm.primary_specialty,
         specialty_bucket(pm.primary_specialty) AS primary_specialty_bucket,
         pm.secondary_specialties, pm.taxonomy_codes, pm.primary_taxonomy,
         pm.license_states, pm.practice_address_line1, pm.practice_city,
         pm.state_code, pm.zip5, zip_to_county_fips(pm.zip5) AS county_fips,
         pm.phone, pm.group_pac_id, pm.group_name, pm.group_size,
         pm.hospital_affiliations, pm.medical_school, pm.graduation_year,
         year(current_date()) - pm.graduation_year AS years_in_practice,
         pm.telehealth_flag, pm.is_sole_proprietor,
         pm.enumeration_date, pm.last_update_date,
         (pm.deactivation_date IS NULL) AS is_active,
         COALESCE(pf.lifetime_payment_amount_usd, 0)        AS lifetime_payment_amount_usd,
         COALESCE(pf.lifetime_payment_count, 0)             AS lifetime_payment_count,
         COALESCE(pf.lifetime_distinct_manufacturers, 0)    AS lifetime_distinct_manufacturers,
         pf.last_payment_date,
         current_timestamp() AS _gold_updated_ts,
         pm._silver_snapshot_id
  FROM silver_provider_master_batch pm
  LEFT JOIN silver.provider_payment_facts pf USING (npi)
) s
ON t.npi = s.npi
WHEN MATCHED THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *;
```
- **Estimated row count:** ~9.5 M (one per active NPI in NPPES).

---

### gold.payment_summary_by_provider_year
- **Value proposition:** Pre-aggregated Open Payments dollars and counts per NPI × program year × nature-of-payment — the bedrock fact mart for "how much pharma money does this provider take, of what kind, and how is the trend?"
- **Consumer persona:** Analyst BI (Tableau / Highcharts), exec dashboards, journalists / compliance reviewers, anomaly-detection ML feature pipeline.
- **Grain:** One row per `(npi, program_year, nature_of_payment)`.
- **Source Silver tables:** `silver.open_payments_general` (denormalized payment events with conformed NPI + manufacturer).
- **Partition spec:** `PARTITIONED BY (program_year, bucket(64, npi))` — almost all queries pin a year; bucket on NPI keeps per-provider drill-downs fast.
- **Write mode:** MoR.
- **Refresh cadence:** Continuous streaming; aggregations re-materialize per micro-batch using stateful aggregation keyed on `(npi, program_year, nature_of_payment)`.
- **DDL:**
```sql
CREATE TABLE gold.payment_summary_by_provider_year (
  npi                       STRING,
  program_year              INT,
  nature_of_payment         STRING,
  total_amount_usd          DECIMAL(18,2),
  payment_count             BIGINT,
  distinct_manufacturer_count INT,
  distinct_product_count    INT,
  first_payment_date        DATE,
  last_payment_date         DATE,
  largest_single_payment_usd DECIMAL(18,2),
  travel_payment_amount_usd DECIMAL(18,2),
  food_payment_amount_usd   DECIMAL(18,2),
  pct_of_provider_year_total DECIMAL(6,3),  -- this nature / total all natures for npi+year
  _gold_updated_ts          TIMESTAMP
)
USING iceberg
PARTITIONED BY (program_year, bucket(64, npi))
TBLPROPERTIES (
  'write.delete.mode'='merge-on-read',
  'write.update.mode'='merge-on-read',
  'write.merge.mode'='merge-on-read',
  'format-version'='2'
);
```
- **Top consumer query:**
```sql
-- Top 50 cardiologists by 2024 consulting fees in Texas
SELECT s.npi, p.display_name, p.practice_city, s.total_amount_usd, s.payment_count
FROM gold.payment_summary_by_provider_year s
JOIN gold.provider_360 p ON p.npi = s.npi
WHERE s.program_year = 2024
  AND s.nature_of_payment = 'Consulting Fee'
  AND p.state_code = 'TX'
  AND p.primary_specialty_bucket = 'CARDIOLOGY'
ORDER BY s.total_amount_usd DESC
LIMIT 50;
```
- **Streaming MERGE body:**
```sql
-- foreachBatch on incremental silver.open_payments_general snapshot stream
MERGE INTO gold.payment_summary_by_provider_year t
USING (
  SELECT npi, program_year, nature_of_payment,
         SUM(total_amount_of_payment_usd)                 AS total_amount_usd,
         COUNT(*)                                          AS payment_count,
         COUNT(DISTINCT manufacturer_id)                   AS distinct_manufacturer_count,
         COUNT(DISTINCT product_name_canonical)            AS distinct_product_count,
         MIN(date_of_payment)                              AS first_payment_date,
         MAX(date_of_payment)                              AS last_payment_date,
         MAX(total_amount_of_payment_usd)                  AS largest_single_payment_usd,
         SUM(CASE WHEN nature_of_payment LIKE '%Travel%'   THEN total_amount_of_payment_usd ELSE 0 END) AS travel_payment_amount_usd,
         SUM(CASE WHEN nature_of_payment LIKE '%Food%'     THEN total_amount_of_payment_usd ELSE 0 END) AS food_payment_amount_usd,
         CAST(NULL AS DECIMAL(6,3))                        AS pct_of_provider_year_total, -- recomputed post-merge
         current_timestamp()                               AS _gold_updated_ts
  FROM silver_open_payments_batch
  WHERE npi IS NOT NULL
  GROUP BY npi, program_year, nature_of_payment
) s
ON t.npi = s.npi AND t.program_year = s.program_year AND t.nature_of_payment = s.nature_of_payment
WHEN MATCHED THEN UPDATE SET
  total_amount_usd            = t.total_amount_usd + s.total_amount_usd,
  payment_count               = t.payment_count + s.payment_count,
  distinct_manufacturer_count = GREATEST(t.distinct_manufacturer_count, s.distinct_manufacturer_count),
  distinct_product_count      = GREATEST(t.distinct_product_count, s.distinct_product_count),
  first_payment_date          = LEAST(t.first_payment_date, s.first_payment_date),
  last_payment_date           = GREATEST(t.last_payment_date, s.last_payment_date),
  largest_single_payment_usd  = GREATEST(t.largest_single_payment_usd, s.largest_single_payment_usd),
  travel_payment_amount_usd   = t.travel_payment_amount_usd + s.travel_payment_amount_usd,
  food_payment_amount_usd     = t.food_payment_amount_usd + s.food_payment_amount_usd,
  _gold_updated_ts            = s._gold_updated_ts
WHEN NOT MATCHED THEN INSERT *;

-- second pass: recompute pct_of_provider_year_total per (npi, program_year)
```
- **Estimated row count:** ~15 nature buckets × ~600k unique paid NPIs × ~5 years of Open Payments history once we backfill ≈ **~45–60 M rows**; for PY2024-only POC ≈ **~9 M rows**.

---

### gold.provider_density_by_county_specialty
- **Value proposition:** Provider supply density at county × specialty grain — supports "where are the shortages?" workforce analytics, network adequacy scoring, and payer market-entry decisions.
- **Consumer persona:** Health-policy analysts, network adequacy team, exec geographic dashboard, ML feature for "underserved area" classification.
- **Grain:** One row per `(county_fips, primary_specialty_bucket)`.
- **Source Silver tables:** `silver.provider_master` (NPPES+DAC denorm, only active providers with valid practice location).
- **Partition spec:** `PARTITIONED BY (state_code)` — geographic queries almost always pivot by state first.
- **Write mode:** MoR.
- **Refresh cadence:** Micro-batch every 15 min (density numbers are not sub-minute-sensitive; lower refresh frequency reduces small-file churn).
- **DDL:**
```sql
CREATE TABLE gold.provider_density_by_county_specialty (
  state_code                STRING,
  county_fips               STRING,
  county_name               STRING,
  primary_specialty_bucket  STRING,
  provider_count            INT,
  individual_provider_count INT,
  organization_count        INT,
  group_count               INT,
  telehealth_provider_count INT,
  median_years_in_practice  INT,
  pct_accepting_assignment  DECIMAL(5,2),
  population_2020           BIGINT,           -- joined static dim
  providers_per_100k        DECIMAL(10,2),
  rank_within_state         INT,              -- dense_rank by providers_per_100k
  _gold_updated_ts          TIMESTAMP
)
USING iceberg
PARTITIONED BY (state_code)
TBLPROPERTIES (
  'write.delete.mode'='merge-on-read',
  'write.update.mode'='merge-on-read',
  'write.merge.mode'='merge-on-read',
  'format-version'='2'
);
```
- **Top consumer query:**
```sql
-- Find counties with worst psychiatry coverage in California
SELECT county_name, provider_count, providers_per_100k, rank_within_state
FROM gold.provider_density_by_county_specialty
WHERE state_code = 'CA'
  AND primary_specialty_bucket = 'PSYCHIATRY'
ORDER BY providers_per_100k ASC
LIMIT 20;
```
- **Streaming MERGE body:**
```sql
-- foreachBatch on silver.provider_master incremental stream
MERGE INTO gold.provider_density_by_county_specialty t
USING (
  SELECT pm.state_code, pm.county_fips, dim.county_name,
         specialty_bucket(pm.primary_specialty) AS primary_specialty_bucket,
         COUNT(*)                                              AS provider_count,
         SUM(CASE WHEN pm.entity_type='INDIVIDUAL'  THEN 1 ELSE 0 END) AS individual_provider_count,
         SUM(CASE WHEN pm.entity_type='ORGANIZATION' THEN 1 ELSE 0 END) AS organization_count,
         COUNT(DISTINCT pm.group_pac_id)                       AS group_count,
         SUM(CASE WHEN pm.telehealth_flag THEN 1 ELSE 0 END)   AS telehealth_provider_count,
         CAST(percentile_approx(year(current_date()) - pm.graduation_year, 0.5) AS INT) AS median_years_in_practice,
         100 * AVG(CASE WHEN pm.assignment_indicator='Y' THEN 1.0 ELSE 0.0 END) AS pct_accepting_assignment,
         dim.population_2020,
         100000.0 * COUNT(*) / NULLIF(dim.population_2020, 0)  AS providers_per_100k,
         current_timestamp()                                   AS _gold_updated_ts
  FROM silver_provider_master_batch pm
  JOIN ref.county_dim dim ON dim.county_fips = pm.county_fips
  WHERE pm.is_active AND pm.county_fips IS NOT NULL
  GROUP BY pm.state_code, pm.county_fips, dim.county_name,
           specialty_bucket(pm.primary_specialty), dim.population_2020
) s
ON  t.state_code = s.state_code
AND t.county_fips = s.county_fips
AND t.primary_specialty_bucket = s.primary_specialty_bucket
WHEN MATCHED THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *;

-- post-merge: recompute rank_within_state with window function
```
- **Estimated row count:** ~3,143 US counties × ~50 specialty buckets ≈ **~150k rows max**, sparse in practice ≈ **~80k rows**.

---

### gold.payment_velocity_timeseries
- **Value proposition:** Daily payment dollar/count timeseries pivoted by manufacturer × recipient specialty — fuels trend dashboards and anomaly-detection ML (sudden spikes flag potential disclosure events, M&A, or off-label pushes).
- **Consumer persona:** Highcharts time-series widgets in the control-plane UI, data scientists training payment-anomaly models, market-intelligence analysts.
- **Grain:** One row per `(payment_date, manufacturer_id, recipient_primary_specialty_bucket)`.
- **Source Silver tables:** `silver.open_payments_general`.
- **Partition spec:** `PARTITIONED BY (months(payment_date))` — Iceberg hidden partitioning on month gives clean time-range pruning without a manual partition column.
- **Write mode:** MoR.
- **Refresh cadence:** Continuous streaming; each Silver micro-batch upserts daily buckets it touches.
- **DDL:**
```sql
CREATE TABLE gold.payment_velocity_timeseries (
  payment_date                          DATE,
  manufacturer_id                       STRING,
  manufacturer_name                     STRING,
  recipient_primary_specialty_bucket    STRING,
  total_amount_usd                      DECIMAL(18,2),
  payment_count                         BIGINT,
  distinct_recipient_count              INT,
  avg_payment_usd                       DECIMAL(18,2),
  rolling_7d_amount_usd                 DECIMAL(18,2),
  rolling_30d_amount_usd                DECIMAL(18,2),
  zscore_vs_90d_baseline                DECIMAL(8,3),
  _gold_updated_ts                      TIMESTAMP
)
USING iceberg
PARTITIONED BY (months(payment_date))
TBLPROPERTIES (
  'write.delete.mode'='merge-on-read',
  'write.update.mode'='merge-on-read',
  'write.merge.mode'='merge-on-read',
  'format-version'='2'
);
```
- **Top consumer query:**
```sql
-- Anomaly hunt: days where any manufacturer x specialty cell is >3 sigma above baseline
SELECT payment_date, manufacturer_name, recipient_primary_specialty_bucket,
       total_amount_usd, zscore_vs_90d_baseline
FROM gold.payment_velocity_timeseries
WHERE payment_date BETWEEN DATE '2024-01-01' AND DATE '2024-12-31'
  AND zscore_vs_90d_baseline > 3.0
ORDER BY zscore_vs_90d_baseline DESC
LIMIT 200;
```
- **Streaming MERGE body:**
```sql
-- foreachBatch on silver.open_payments_general
MERGE INTO gold.payment_velocity_timeseries t
USING (
  SELECT op.date_of_payment AS payment_date,
         op.manufacturer_id,
         op.manufacturer_name,
         specialty_bucket(op.recipient_primary_specialty) AS recipient_primary_specialty_bucket,
         SUM(op.total_amount_of_payment_usd)               AS total_amount_usd,
         COUNT(*)                                          AS payment_count,
         COUNT(DISTINCT op.npi)                            AS distinct_recipient_count,
         AVG(op.total_amount_of_payment_usd)               AS avg_payment_usd,
         current_timestamp()                               AS _gold_updated_ts
  FROM silver_open_payments_batch op
  WHERE op.date_of_payment IS NOT NULL
  GROUP BY op.date_of_payment, op.manufacturer_id, op.manufacturer_name,
           specialty_bucket(op.recipient_primary_specialty)
) s
ON  t.payment_date = s.payment_date
AND t.manufacturer_id = s.manufacturer_id
AND t.recipient_primary_specialty_bucket = s.recipient_primary_specialty_bucket
WHEN MATCHED THEN UPDATE SET
  total_amount_usd         = t.total_amount_usd + s.total_amount_usd,
  payment_count            = t.payment_count + s.payment_count,
  distinct_recipient_count = GREATEST(t.distinct_recipient_count, s.distinct_recipient_count),
  avg_payment_usd          = (t.total_amount_usd + s.total_amount_usd)
                             / (t.payment_count + s.payment_count),
  _gold_updated_ts         = s._gold_updated_ts
WHEN NOT MATCHED THEN INSERT *;

-- second pass: rolling windows + zscore computed by a separate windowed batch job
-- (Structured Streaming doesn't do unbounded windowed updates on Iceberg cleanly,
--  so a 5-min micro-batch CTAS step recomputes the rolling/z-score columns)
```
- **Estimated row count:** ~365 days × ~1.5k active manufacturers × ~50 specialty buckets, *sparse* ≈ **~5–8 M rows/year**.

---

### gold.provider_ml_features
- **Value proposition:** ML feature store — a dense feature vector per NPI with engineered features (payment intensity, specialty diversity, peer-relative metrics, tenure, geo signals) ready for downstream models (e.g., fraud risk scoring, provider matching, churn prediction).
- **Consumer persona:** Data scientists, ML training pipelines, online inference services.
- **Grain:** One row per NPI, one feature vector per day (point-in-time snapshot for training reproducibility).
- **Source Silver tables:** `silver.provider_master`, `silver.open_payments_general`, `silver.provider_payment_facts`; references `gold.payment_summary_by_provider_year`, `gold.provider_density_by_county_specialty` for peer-relative features.
- **Partition spec:** `PARTITIONED BY (snapshot_date)` — point-in-time correctness for ML training requires explicit date partitions.
- **Write mode:** CoW. Each snapshot date is immutable once written; this is what ML pipelines expect (no upserts that change a historical training row).
- **Refresh cadence:** Daily micro-batch at 02:00 UTC (after NPPES weekly delta and Open Payments republishes have landed in Silver and Gold).
- **DDL:**
```sql
CREATE TABLE gold.provider_ml_features (
  snapshot_date                         DATE,
  npi                                   STRING,
  -- identity / demographic
  entity_type                           STRING,
  gender                                STRING,
  years_in_practice                     INT,
  primary_specialty_bucket              STRING,
  num_secondary_specialties             INT,
  num_taxonomies                        INT,
  num_license_states                    INT,
  telehealth_flag                       BOOLEAN,
  is_sole_proprietor                    BOOLEAN,
  -- geo
  state_code                            STRING,
  county_fips                           STRING,
  county_providers_per_100k_same_specialty DECIMAL(10,2),
  is_rural                              BOOLEAN,
  -- payment intensity
  ttm_payment_amount_usd                DECIMAL(18,2),
  ttm_payment_count                     BIGINT,
  ttm_distinct_manufacturers            INT,
  ttm_distinct_products                 INT,
  ttm_max_single_payment_usd            DECIMAL(18,2),
  ttm_pct_food_beverage                 DECIMAL(6,3),
  ttm_pct_consulting                    DECIMAL(6,3),
  ttm_pct_speaker                       DECIMAL(6,3),
  ttm_pct_travel                        DECIMAL(6,3),
  -- peer-relative
  zscore_payment_vs_specialty_peers     DECIMAL(8,3),
  zscore_payment_vs_county_peers        DECIMAL(8,3),
  percentile_payment_within_specialty   DECIMAL(5,2),
  -- trend
  payment_growth_yoy_pct                DECIMAL(8,3),
  months_since_last_payment             INT,
  -- group/affiliation
  group_size                            INT,
  num_hospital_affiliations             INT,
  -- target-ready (left null in inference)
  _gold_updated_ts                      TIMESTAMP
)
USING iceberg
PARTITIONED BY (snapshot_date)
TBLPROPERTIES (
  'write.delete.mode'='copy-on-write',
  'write.update.mode'='copy-on-write',
  'write.merge.mode'='copy-on-write',
  'format-version'='2'
);
```
- **Top consumer query:**
```sql
-- Pull a training set: all providers on 2024-12-01 with TTM payments > $5k
SELECT *
FROM gold.provider_ml_features
WHERE snapshot_date = DATE '2024-12-01'
  AND ttm_payment_amount_usd > 5000;
```
- **Streaming MERGE body:** Built as a daily CTAS rather than a streaming MERGE — see the streaming-vs-backfill section below for why. The driver SQL:
```sql
-- Daily 02:00 UTC job, run as a non-streaming Spark batch:
INSERT INTO gold.provider_ml_features
SELECT
  DATE '${snapshot_date}' AS snapshot_date,
  p.npi, p.entity_type, p.gender, p.years_in_practice,
  p.primary_specialty_bucket,
  cardinality(p.secondary_specialties) AS num_secondary_specialties,
  cardinality(p.taxonomy_codes)        AS num_taxonomies,
  cardinality(p.license_states)        AS num_license_states,
  p.telehealth_flag, p.is_sole_proprietor,
  p.state_code, p.county_fips,
  d.providers_per_100k AS county_providers_per_100k_same_specialty,
  ref.is_rural,
  -- TTM windows from Silver fact table (point-in-time as of snapshot_date)
  ttm.payment_amount_usd, ttm.payment_count, ttm.distinct_manufacturers,
  ttm.distinct_products, ttm.max_single_payment_usd,
  ttm.pct_food_beverage, ttm.pct_consulting, ttm.pct_speaker, ttm.pct_travel,
  peer.zscore_specialty, peer.zscore_county, peer.percentile_specialty,
  trend.growth_yoy_pct, trend.months_since_last_payment,
  p.group_size, cardinality(p.hospital_affiliations) AS num_hospital_affiliations,
  current_timestamp() AS _gold_updated_ts
FROM gold.provider_360 p
LEFT JOIN gold.provider_density_by_county_specialty d
  ON d.county_fips = p.county_fips AND d.primary_specialty_bucket = p.primary_specialty_bucket
LEFT JOIN ( /* TTM aggregation as-of snapshot_date over silver.open_payments_general */ ) ttm USING (npi)
LEFT JOIN ( /* peer z-score windowed CTE */ ) peer USING (npi)
LEFT JOIN ( /* yoy + recency CTE */ ) trend USING (npi)
LEFT JOIN ref.county_dim_extras ref ON ref.county_fips = p.county_fips
WHERE p.is_active;
```
- **Estimated row count:** ~9.5 M active NPIs × 1 row per daily snapshot. POC: 30–90 daily snapshots → **~300–900 M rows**, manageable with snapshot_date partition pruning. Long term we'd retain weekly snapshots and prune.

---

## My top 5 recommendations

The five I'd lock in for this POC and why:

1. **gold.provider_360** — Mandatory. Demonstrates the wide-row operational lookup pattern and directly powers UI capability #3 (data browse) and provider search. Highest perceived value to non-technical stakeholders.
2. **gold.payment_summary_by_provider_year** — The single highest-impact analytic mart on Open Payments. Drives the most natural BI demo ("top paid cardiologists in TX"), shows MoR streaming aggregation, and clean joins back to provider_360.
3. **gold.provider_density_by_county_specialty** — Brings in geographic + reference data (county dim), exercises a different aggregation grain, and produces visually striking "shortage map" demos for execs. Validates joining streaming Silver against static reference dims.
4. **gold.payment_velocity_timeseries** — Time-series mart that justifies streaming over batch. The rolling-window/z-score story shows why we picked Iceberg + Structured Streaming, and pairs naturally with Highcharts widgets already in the UI stack.
5. **gold.provider_ml_features** — Critical to prove Gold is more than BI. A point-in-time, partitioned, CoW snapshot table is the textbook ML feature store pattern and shows the lakehouse supports the data-scientist persona — not just analysts. It also implicitly tests cross-Gold joins (uses 360 + density + payment summaries).

These five span every Gold persona (ops lookup, analyst BI, exec dashboard, ML), every write mode (MoR + CoW), every partition strategy (specialty/state, year+bucket, state, months(), date), and three of the four Silver tables we'd realistically build. Together they make the POC story tight: *one* wide identity mart, *one* aggregated payment mart per provider, *one* geographic mart, *one* time-series mart, *one* ML feature store.

## Optional stretch tables

- **gold.provider_collaboration_graph** — Edges between NPIs that share a Group PAC ID, hospital CCN, or co-occur on shared payment records. Materialized as `(npi_a, npi_b, edge_type, weight)`; powers graph-feature ML (node2vec, community detection) and "providers like this one" recommendations.
- **gold.payment_anomaly_candidates** — Stateful streaming sink for the velocity z-score table that emits one row per `(npi, manufacturer_id, anomaly_date)` flagged above a configurable threshold, with feature columns ready for a downstream reviewer queue. Demonstrates Gold-driven operational workflows, not just dashboards.
- **gold.specialty_quality_payment_rollup** — Joins MIPS / quality measure outputs (from DAC) with Open Payments at specialty grain to study correlation between payments and quality scores. Requires Silver to fully ingest the DAC quality fields; punt to a later phase since DAC PQRS measures column is sparse.

## Backfill vs streaming

| Gold table | Streaming-incremental sufficient? | Periodic full rebuild needed? | Why |
|---|---|---|---|
| `gold.provider_360` | Yes — pure upsert by NPI from streaming Silver. | Optional quarterly compaction + history-expire to control small files; no semantic rebuild needed. | Every input change is idempotent on the NPI key; MoR MERGE absorbs all NPPES weekly deltas and Open Payments republishes cleanly. |
| `gold.payment_summary_by_provider_year` | Yes for the *additive* sums/counts; **no** for distinct-counts and pct_of_provider_year_total. | Yes — nightly micro-rebuild of the `distinct_*` and `pct_*` columns per touched `(npi, program_year)`. | Streaming MERGE can sum/count incrementally, but DISTINCT(manufacturer) and percentage-of-total require re-scanning the full bucket. Plus: Open Payments republishes restated data each year — we need a full rebuild per affected program_year when a republish lands (detect via dataset_version). |
| `gold.provider_density_by_county_specialty` | Mostly yes (rebuild affected `(state, county, specialty)` cells on every Silver provider change). | Yes — weekly full rebuild to handle population_2020 dim updates and to recompute `rank_within_state` window. | Window-ranked columns can't be incremented; rank_within_state must be recomputed after every Silver micro-batch via a second pass restricted to touched states. A weekly fully restated build catches drift. |
| `gold.payment_velocity_timeseries` | Aggregates yes; **rolling 7d/30d and z-score: no**. | Yes — separate 5-min micro-batch recomputes rolling and z-score columns over the trailing 120 days. | Spark Structured Streaming doesn't support unbounded windowed updates against Iceberg with the semantics we want; the cleanest pattern is two stages: (a) streaming MERGE for daily aggregates, (b) windowed batch job recomputing rolling + z-score over a fixed lookback. |
| `gold.provider_ml_features` | **No** — explicit daily snapshot semantics. | Yes — full daily snapshot CTAS at 02:00 UTC. | Point-in-time correctness for ML training requires immutable snapshots per day. Streaming MERGE would mutate historical rows and break model reproducibility. CoW + `PARTITIONED BY (snapshot_date)` is the correct pattern. |

Concretely: three of five (`provider_360`, `payment_summary_by_provider_year`, `payment_velocity_timeseries`) are *primarily* streaming with a secondary periodic rebuild pass for non-additive columns; `provider_density` is streaming-driven but needs a weekly full rebuild because of the rank window; `provider_ml_features` is intentionally batch-snapshot-only. This split is honest about Iceberg Structured Streaming's strengths (idempotent MERGE on identity keys, additive aggregates) and where it needs help (windowed analytics, point-in-time snapshots).