# Enterprise Data Lakehouse — GCP Medallion Architecture

End-to-end data lakehouse on GCP implementing Bronze / Silver / Gold Medallion Architecture.
Ingests 100k+ rows daily from REST APIs and flat files via Dataflow ETL into BigQuery,
with HIPAA-compliant IAM, Data Catalog governance tagging, and a Cloud Run transform service.

## Architecture

```
┌─────────────────────────────────────────────────────────────────────────┐
│  INGESTION (Bronze Layer)                                               │
│                                                                         │
│  REST APIs ──────────────────────────────────────────────────────────►  │
│  (Claims, Formulary)        api_ingestion.py                           │
│                                    │                                   │
│  CMS NPI flat files ──────────────►│  GCS Bronze Bucket                │
│  (CSV / PSV / NDJSON)     flat_file_ingestion.py                       │
│                             (Cloud Function trigger)                   │
└─────────────────────────────────┬───────────────────────────────────────┘
                                  │ Dataflow ETL
                                  ▼
┌─────────────────────────────────────────────────────────────────────────┐
│  SILVER LAYER                                                           │
│  - Typed columns (STRING → DATE, FLOAT64, BOOL, etc.)                  │
│  - Deduplication + ICD-10 / NDC normalisation                          │
│  - DQ validation (reject rate < 2%)                                    │
│  BigQuery: lakehouse_silver.{claims, formulary, providers}              │
│  Clustered by: status, insurance_type, facility                        │
└─────────────────────────────────┬───────────────────────────────────────┘
                                  │ Dataflow Gold stage
                                  ▼
┌─────────────────────────────────────────────────────────────────────────┐
│  GOLD LAYER — Star Schema                                               │
│  fact_claims    — with discount_pct, paid_vs_allowed_ratio KPIs         │
│  dim_drug       — formulary reference with is_generic flag              │
│  dim_provider   — NPI registry (active providers)                      │
│  agg_*          — pre-computed monthly cost, adherence aggregates       │
│  Partitioned by service_date, clustered by insurance_type + procedure  │
└─────────────────────────────────┬───────────────────────────────────────┘
                                  │
                       ┌──────────┴──────────┐
                       ▼                     ▼
               Looker Studio           Self-service SQL
               Dashboards              (BigQuery console)
```

## Medallion Layer Summary

| Layer | Dataset | Tables | Retention | Row Typing |
|-------|---------|--------|-----------|------------|
| Bronze | `lakehouse_bronze` | claims, formulary, providers | 90 days | All STRING |
| Silver | `lakehouse_silver` | claims, formulary, providers | 365 days | Typed + validated |
| Gold | `lakehouse_gold` | fact_claims, dim_drug, dim_provider, agg_* | 730 days | Enriched + KPIs |

## IAM — Least-Privilege Architecture

| Service Account | Permissions |
|----------------|-------------|
| `sa-bronze-ingest` | Write Bronze GCS + BQ only |
| `sa-silver-transform` | Read Bronze BQ → Write Silver GCS + BQ |
| `sa-gold-serve` | Read Silver BQ → Write Gold GCS + BQ |
| `sa-analyst-readonly` | Read Gold BQ only (for Looker Studio) |

No JSON key files — all identities use GKE Workload Identity Federation.

## Quick Start

```bash
# Install dependencies
cd project2_gcp_lakehouse
pip install -r requirements.txt

# Create BigQuery schemas
sed 's/@project/YOUR_PROJECT/g' bigquery/medallion_schema.sql \
  | bq query --nouse_legacy_sql

# Set up IAM
python iam/iam_setup.py --project YOUR_PROJECT --env staging

# Run Bronze API ingestion
export GCP_PROJECT_ID=your-project
python -m ingestion.api_ingestion --date 2025-04-18

# Run full ETL pipeline locally (DirectRunner)
python dataflow/etl_pipeline.py \
  --runner DirectRunner \
  --process_date 2025-04-18

# Apply Data Catalog governance tags
python governance/data_catalog.py --project YOUR_PROJECT --env production
```

## Cloud Run Transform Service

The transform service exposes REST endpoints to trigger ETL jobs:

```bash
# Health check
curl https://transform-service-xxxx-ue.a.run.app/health

# Run full pipeline
curl -X POST https://transform-service-xxxx-ue.a.run.app/transform/full-pipeline \
  -H "Authorization: Bearer $(gcloud auth print-identity-token)" \
  -H "Content-Type: application/json" \
  -d '{"process_date": "2025-04-18"}'

# Check job status
curl https://transform-service-xxxx-ue.a.run.app/status/full-2025-04-18-20250418120000 \
  -H "Authorization: Bearer $(gcloud auth print-identity-token)"
```

## CI/CD

Push to `main` → Cloud Build:
1. Lint (ruff) + unit tests (pytest, 70% coverage minimum)
2. Build & push Cloud Run image to Artifact Registry
3. Apply BigQuery DDL (idempotent schema migrations)
4. Deploy Cloud Run transform service (zero-downtime)
5. Deploy Cloud Function (bronze file trigger)
6. Apply Data Catalog governance tags
7. Smoke test across all three BigQuery layers

## Project Structure

```
project2_gcp_lakehouse/
├── config/config.py                         # Centralised config
├── ingestion/
│   ├── api_ingestion.py                     # Paginated REST API → Bronze
│   └── flat_file_ingestion.py               # CSV/NDJSON/PSV → Bronze
├── dataflow/
│   └── etl_pipeline.py                      # Beam ETL: Bronze→Silver→Gold
├── bigquery/
│   └── medallion_schema.sql                 # DDL for all three layers
├── cloud_functions/
│   └── transform_function/
│       ├── main.py                          # GCS trigger → flat file ingest
│       └── requirements.txt
├── cloud_run/
│   └── transform_service/
│       ├── main.py                          # FastAPI ETL orchestrator
│       ├── Dockerfile
│       └── requirements.txt
├── iam/
│   └── iam_setup.py                         # Least-privilege SA setup
├── governance/
│   └── data_catalog.py                      # Data Catalog tagging
├── cicd/
│   └── cloudbuild.yaml                      # Cloud Build CI/CD
└── requirements.txt
```
