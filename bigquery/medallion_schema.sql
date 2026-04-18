-- =============================================================================
-- BigQuery DDL: Enterprise Data Lakehouse — GCP Medallion Architecture
-- Three datasets: lakehouse_bronze, lakehouse_silver, lakehouse_gold
-- =============================================================================

-- ─────────────────────────────────────────────────────────────────────────────
-- 0. Datasets
-- ─────────────────────────────────────────────────────────────────────────────

CREATE SCHEMA IF NOT EXISTS `@project.lakehouse_bronze`
OPTIONS (description = "Bronze layer — raw ingested data, all columns STRING");

CREATE SCHEMA IF NOT EXISTS `@project.lakehouse_silver`
OPTIONS (description = "Silver layer — typed, deduplicated, validated data");

CREATE SCHEMA IF NOT EXISTS `@project.lakehouse_gold`
OPTIONS (description = "Gold layer — star-schema facts and dims for analytics");


-- =============================================================================
-- BRONZE LAYER
-- All columns STRING to absorb upstream schema drift.
-- =============================================================================

CREATE OR REPLACE TABLE `@project.lakehouse_bronze.claims`
(
  claim_id         STRING,
  patient_id       STRING,
  provider_id      STRING,
  facility_id      STRING,
  service_date     STRING,
  procedure_code   STRING,
  diagnosis_code   STRING,
  billed_amount    STRING,
  allowed_amount   STRING,
  paid_amount      STRING,
  claim_status     STRING,
  payer_id         STRING,
  insurance_type   STRING,
  _ingested_at     TIMESTAMP,
  _source          STRING,
  _partition_date  DATE
)
PARTITION BY _partition_date
OPTIONS (
  description             = "Raw claims data ingested from Claims API",
  partition_expiration_days = 90
);


CREATE OR REPLACE TABLE `@project.lakehouse_bronze.formulary`
(
  drug_id            STRING,
  ndc_code           STRING,
  drug_name          STRING,
  generic_name       STRING,
  drug_class         STRING,
  formulary_tier     STRING,
  prior_auth_required STRING,
  quantity_limit     STRING,
  step_therapy       STRING,
  effective_date     STRING,
  _ingested_at       TIMESTAMP,
  _source            STRING,
  _partition_date    DATE
)
PARTITION BY _partition_date
OPTIONS (
  description             = "Raw formulary / drug reference data",
  partition_expiration_days = 180
);


CREATE OR REPLACE TABLE `@project.lakehouse_bronze.providers`
(
  provider_npi     STRING,
  provider_id      STRING,
  provider_name    STRING,
  specialty        STRING,
  address_line1    STRING,
  city             STRING,
  state            STRING,
  zip_code         STRING,
  phone            STRING,
  license_state    STRING,
  license_number   STRING,
  active_flag      STRING,
  _ingested_at     TIMESTAMP,
  _source_blob     STRING,
  _partition_date  DATE
)
PARTITION BY _partition_date
OPTIONS (description = "Provider NPI registry — flat file ingestion");


-- =============================================================================
-- SILVER LAYER
-- Typed, cleaned, deduplicated. Partition + cluster for query efficiency.
-- =============================================================================

CREATE OR REPLACE TABLE `@project.lakehouse_silver.claims`
(
  claim_id         STRING  NOT NULL,
  patient_id       STRING,
  provider_id      STRING,
  facility_id      STRING,
  service_date     DATE,
  procedure_code   STRING,
  diagnosis_code   STRING,
  billed_amount    FLOAT64,
  allowed_amount   FLOAT64,
  paid_amount      FLOAT64,
  claim_status     STRING,
  payer_id         STRING,
  insurance_type   STRING,
  _source          STRING,
  _partition_date  DATE,
  _silver_ts       TIMESTAMP
)
PARTITION BY _partition_date
CLUSTER BY claim_status, insurance_type, facility_id
OPTIONS (
  description             = "Silver claims — typed, validated, clustered",
  partition_expiration_days = 365
);


CREATE OR REPLACE TABLE `@project.lakehouse_silver.formulary`
(
  drug_id             STRING,
  ndc_code            STRING  NOT NULL,
  drug_name           STRING,
  generic_name        STRING,
  drug_class          STRING,
  formulary_tier      INT64,
  prior_auth_required BOOL,
  quantity_limit      INT64,
  step_therapy        BOOL,
  effective_date      DATE,
  _source             STRING,
  _silver_ts          TIMESTAMP
)
OPTIONS (description = "Silver formulary — typed drug reference");


CREATE OR REPLACE TABLE `@project.lakehouse_silver.providers`
(
  provider_npi    STRING  NOT NULL,
  provider_id     STRING,
  provider_name   STRING,
  specialty       STRING,
  city            STRING,
  state           STRING,
  zip_code        STRING,
  active_flag     BOOL,
  _silver_ts      TIMESTAMP
)
OPTIONS (description = "Silver provider dimension — deduped NPI registry");


-- =============================================================================
-- GOLD LAYER
-- Star schema: fact tables + dimension tables for Looker Studio / self-service.
-- =============================================================================

-- ── Fact: claims ──────────────────────────────────────────────────────────────

CREATE OR REPLACE TABLE `@project.lakehouse_gold.fact_claims`
(
  claim_id               STRING  NOT NULL,
  patient_id             STRING,
  provider_id            STRING,
  facility_id            STRING,
  service_date           DATE,
  procedure_code         STRING,
  diagnosis_code         STRING,
  billed_amount          FLOAT64,
  allowed_amount         FLOAT64,
  paid_amount            FLOAT64,
  discount_pct           FLOAT64,   -- (billed - allowed) / billed * 100
  paid_vs_allowed_ratio  FLOAT64,   -- paid / allowed
  claim_status           STRING,
  payer_id               STRING,
  insurance_type         STRING,
  _partition_date        DATE,
  _gold_ts               TIMESTAMP
)
PARTITION BY _partition_date
CLUSTER BY insurance_type, procedure_code, facility_id
OPTIONS (
  description             = "Gold fact_claims — enriched with cost KPIs",
  partition_expiration_days = 730
);


-- ── Dimension: drug ───────────────────────────────────────────────────────────

CREATE OR REPLACE TABLE `@project.lakehouse_gold.dim_drug`
(
  ndc_code             STRING  NOT NULL,
  drug_id              STRING,
  drug_name            STRING,
  generic_name         STRING,
  drug_class           STRING,
  formulary_tier       INT64,
  prior_auth_required  BOOL,
  quantity_limit       INT64,
  step_therapy         BOOL,
  effective_date       DATE,
  is_generic           BOOL,
  _gold_ts             TIMESTAMP
)
OPTIONS (description = "Gold dim_drug — formulary reference with is_generic flag");


-- ── Dimension: provider ───────────────────────────────────────────────────────

CREATE OR REPLACE TABLE `@project.lakehouse_gold.dim_provider`
(
  provider_npi    STRING  NOT NULL,
  provider_id     STRING,
  provider_name   STRING,
  specialty       STRING,
  city            STRING,
  state           STRING,
  zip_code        STRING,
  active_flag     BOOL,
  _gold_ts        TIMESTAMP
)
OPTIONS (description = "Gold dim_provider — active providers with specialty");


-- =============================================================================
-- GOLD AGGREGATES — pre-computed for Looker Studio performance
-- =============================================================================

-- ── Gold aggregate: cost per member per month by insurance type ───────────────

CREATE OR REPLACE TABLE `@project.lakehouse_gold.agg_cost_per_member_monthly`
(
  year_month       STRING  NOT NULL,   -- YYYY-MM
  insurance_type   STRING,
  member_count     INT64,
  total_billed     FLOAT64,
  total_allowed    FLOAT64,
  total_paid       FLOAT64,
  cost_per_member  FLOAT64,
  avg_discount_pct FLOAT64,
  claim_count      INT64,
  _gold_ts         TIMESTAMP
)
PARTITION BY DATE(PARSE_DATE('%Y-%m', year_month))
OPTIONS (description = "Monthly cost-per-member aggregation for finance reporting");

-- Populate the aggregate (scheduled query or Airflow DAG step):
-- INSERT INTO `@project.lakehouse_gold.agg_cost_per_member_monthly`
-- SELECT
--   FORMAT_DATE('%Y-%m', service_date)          AS year_month,
--   insurance_type,
--   COUNT(DISTINCT patient_id)                  AS member_count,
--   ROUND(SUM(billed_amount), 2)                AS total_billed,
--   ROUND(SUM(allowed_amount), 2)               AS total_allowed,
--   ROUND(SUM(paid_amount), 2)                  AS total_paid,
--   ROUND(SUM(paid_amount) / NULLIF(COUNT(DISTINCT patient_id), 0), 2) AS cost_per_member,
--   ROUND(AVG(discount_pct), 2)                 AS avg_discount_pct,
--   COUNT(*)                                    AS claim_count,
--   CURRENT_TIMESTAMP()                         AS _gold_ts
-- FROM `@project.lakehouse_gold.fact_claims`
-- WHERE _partition_date = @process_date
-- GROUP BY year_month, insurance_type;


-- ── Gold aggregate: formulary adherence by drug class ─────────────────────────

CREATE OR REPLACE TABLE `@project.lakehouse_gold.agg_formulary_adherence`
(
  report_date         DATE    NOT NULL,
  drug_class          STRING,
  formulary_tier      INT64,
  claim_count         INT64,
  prior_auth_claims   INT64,
  step_therapy_claims INT64,
  total_paid          FLOAT64,
  avg_paid_per_claim  FLOAT64,
  _gold_ts            TIMESTAMP
)
PARTITION BY report_date
OPTIONS (description = "Daily formulary adherence — joins fact_claims with dim_drug");


-- =============================================================================
-- ANALYTICS EXAMPLES (for Looker Studio data sources)
-- =============================================================================

-- Example A: Top 10 procedure codes by total billed amount this month
-- SELECT
--   procedure_code,
--   COUNT(*)                      AS claim_count,
--   ROUND(SUM(billed_amount), 0)  AS total_billed,
--   ROUND(SUM(paid_amount), 0)    AS total_paid,
--   ROUND(AVG(discount_pct), 1)   AS avg_discount_pct
-- FROM `@project.lakehouse_gold.fact_claims`
-- WHERE _partition_date BETWEEN DATE_TRUNC(CURRENT_DATE(), MONTH) AND CURRENT_DATE()
-- GROUP BY procedure_code
-- ORDER BY total_billed DESC
-- LIMIT 10;

-- Example B: Prior-auth burden by drug class
-- SELECT
--   d.drug_class,
--   d.formulary_tier,
--   COUNT(*)                                        AS prescription_claims,
--   COUNTIF(d.prior_auth_required)                  AS prior_auth_required_count,
--   ROUND(AVG(f.paid_amount), 2)                    AS avg_paid_amount,
--   ROUND(COUNTIF(d.prior_auth_required) / COUNT(*) * 100, 1) AS prior_auth_rate_pct
-- FROM `@project.lakehouse_gold.fact_claims` f
-- LEFT JOIN `@project.lakehouse_gold.dim_drug` d
--   ON f.procedure_code = d.ndc_code
-- WHERE f._partition_date >= DATE_SUB(CURRENT_DATE(), INTERVAL 30 DAY)
-- GROUP BY d.drug_class, d.formulary_tier
-- ORDER BY prior_auth_rate_pct DESC;
