"""
Central configuration for the Enterprise Data Lakehouse — GCP Medallion Architecture.
All values read from environment variables for clean multi-environment deploys.
"""

import os


class LakehouseConfig:
    # GCP project & region
    PROJECT_ID: str = os.environ.get("GCP_PROJECT_ID", "cvs-health-data-eng")
    REGION: str     = os.environ.get("GCP_REGION", "us-east1")

    # GCS buckets (one per medal layer)
    GCS_BUCKET_BRONZE: str = os.environ.get("GCS_BUCKET_BRONZE", "cvs-lakehouse-bronze")
    GCS_BUCKET_SILVER: str = os.environ.get("GCS_BUCKET_SILVER", "cvs-lakehouse-silver")
    GCS_BUCKET_GOLD:   str = os.environ.get("GCS_BUCKET_GOLD",   "cvs-lakehouse-gold")

    # BigQuery datasets
    BQ_DATASET_BRONZE: str = os.environ.get("BQ_DATASET_BRONZE", "lakehouse_bronze")
    BQ_DATASET_SILVER: str = os.environ.get("BQ_DATASET_SILVER", "lakehouse_silver")
    BQ_DATASET_GOLD:   str = os.environ.get("BQ_DATASET_GOLD",   "lakehouse_gold")

    # Dataflow
    DATAFLOW_TEMP_LOCATION:    str = os.environ.get(
        "DATAFLOW_TEMP_LOCATION", "gs://cvs-health-dataflow-temp/tmp"
    )
    DATAFLOW_STAGING_LOCATION: str = os.environ.get(
        "DATAFLOW_STAGING_LOCATION", "gs://cvs-health-dataflow-temp/staging"
    )

    # External API sources
    CLAIMS_API_BASE_URL:   str = os.environ.get("CLAIMS_API_BASE_URL",   "https://claims-api.internal")
    FORMULARY_API_BASE_URL: str = os.environ.get("FORMULARY_API_BASE_URL", "https://formulary-api.internal")
    API_PAGE_SIZE: int = int(os.environ.get("API_PAGE_SIZE", "1000"))
    API_MAX_PAGES: int = int(os.environ.get("API_MAX_PAGES", "200"))

    # IAM service accounts
    SA_BRONZE_INGEST: str  = os.environ.get("SA_BRONZE_INGEST", "sa-bronze-ingest@cvs-health-data-eng.iam.gserviceaccount.com")
    SA_SILVER_TRANSFORM: str = os.environ.get("SA_SILVER_TRANSFORM", "sa-silver-transform@cvs-health-data-eng.iam.gserviceaccount.com")
    SA_GOLD_SERVE: str     = os.environ.get("SA_GOLD_SERVE", "sa-gold-serve@cvs-health-data-eng.iam.gserviceaccount.com")

    # Cloud Run / Cloud Functions
    CLOUD_RUN_SERVICE_URL: str = os.environ.get("CLOUD_RUN_SERVICE_URL", "https://transform-service-xxxx-ue.a.run.app")

    # Batch size for Dataflow workers
    BATCH_SIZE: int = int(os.environ.get("BATCH_SIZE", "10_000"))


config = LakehouseConfig()
