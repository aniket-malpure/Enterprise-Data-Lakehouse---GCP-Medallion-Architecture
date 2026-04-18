"""
Bronze Layer — REST API Ingestion
===================================
Ingests data from paginated REST APIs (healthcare claims, formulary) into
the Bronze GCS bucket as Newline-Delimited JSON (NDJSON) with a watermark
partition prefix, then loads each file into BigQuery Bronze tables.

This module runs as a batch job (Cloud Run Job or triggered by Cloud Scheduler).
It is intentionally thin and idempotent: re-running for the same date
overwrites the same GCS objects.

Sources ingested here:
  - /claims     → claims_api_base_url/v1/claims?page=N&page_size=1000
  - /formulary  → formulary_api_base_url/v1/drugs?page=N&page_size=1000
"""

from __future__ import annotations

import json
import logging
import os
import time
from datetime import date, datetime, timezone
from pathlib import PurePosixPath
from typing import Any, Generator, Iterator

import requests
from google.cloud import bigquery, storage
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

from config.config import config

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s - %(message)s",
)
logger = logging.getLogger("bronze.api_ingestion")


# ---------------------------------------------------------------------------
# HTTP client with retry / back-off
# ---------------------------------------------------------------------------

def _build_session() -> requests.Session:
    session = requests.Session()
    retry = Retry(
        total=5,
        backoff_factor=2,
        status_forcelist={429, 500, 502, 503, 504},
        allowed_methods={"GET"},
    )
    adapter = HTTPAdapter(max_retries=retry)
    session.mount("https://", adapter)
    session.mount("http://", adapter)
    return session


_SESSION = _build_session()


def _get_api_token() -> str:
    """Retrieve bearer token from Secret Manager (stub)."""
    # In production: google.cloud.secretmanager.SecretManagerServiceClient
    return os.environ.get("API_BEARER_TOKEN", "dummy-token")


# ---------------------------------------------------------------------------
# Paginated API fetcher
# ---------------------------------------------------------------------------

def _fetch_pages(
    base_url: str,
    endpoint: str,
    extra_params: dict[str, Any] | None = None,
) -> Generator[list[dict], None, None]:
    """
    Yields pages (lists of records) from a paginated REST API.
    Stops when the response returns fewer rows than page_size or
    when max_pages is reached.
    """
    token   = _get_api_token()
    headers = {"Authorization": f"Bearer {token}", "Accept": "application/json"}
    params  = {"page_size": config.API_PAGE_SIZE, **(extra_params or {})}

    for page in range(1, config.API_MAX_PAGES + 1):
        params["page"] = page
        url = f"{base_url}{endpoint}"

        try:
            resp = _SESSION.get(url, headers=headers, params=params, timeout=30)
            resp.raise_for_status()
        except requests.RequestException as exc:
            logger.error("API request failed — url=%s page=%d error=%s", url, page, exc)
            raise

        body = resp.json()
        records: list[dict] = body.get("data", body) if isinstance(body, dict) else body

        if not records:
            logger.info("Empty page at page=%d — stopping.", page)
            break

        logger.debug("Fetched %d records from page %d", len(records), page)
        yield records

        if len(records) < config.API_PAGE_SIZE:
            logger.info("Last page reached at page=%d (%d records).", page, len(records))
            break

        time.sleep(0.1)   # polite rate limiting


# ---------------------------------------------------------------------------
# GCS writer
# ---------------------------------------------------------------------------

def _gcs_partition_prefix(source_name: str, ingest_date: date) -> str:
    """
    Returns a Hive-style partition path:
        source=claims/year=2025/month=04/day=18/
    """
    return (
        f"source={source_name}/"
        f"year={ingest_date.year}/"
        f"month={ingest_date.month:02d}/"
        f"day={ingest_date.day:02d}/"
    )


def _write_to_gcs(
    records: list[dict[str, Any]],
    bucket_name: str,
    blob_path: str,
) -> str:
    """Serialises records as NDJSON and uploads to GCS. Returns gs:// URI."""
    client = storage.Client(project=config.PROJECT_ID)
    bucket = client.bucket(bucket_name)
    blob   = bucket.blob(blob_path)

    ndjson = "\n".join(json.dumps(r, default=str) for r in records)
    blob.upload_from_string(ndjson, content_type="application/x-ndjson")

    uri = f"gs://{bucket_name}/{blob_path}"
    logger.info("Written %d records → %s", len(records), uri)
    return uri


# ---------------------------------------------------------------------------
# BigQuery loader
# ---------------------------------------------------------------------------

def _load_gcs_to_bq(
    gcs_uri_pattern: str,
    dataset: str,
    table: str,
    schema: list[bigquery.SchemaField],
    write_disposition: str = "WRITE_TRUNCATE",
) -> bigquery.LoadJob:
    """Loads an NDJSON GCS URI pattern into a BigQuery table."""
    bq_client = bigquery.Client(project=config.PROJECT_ID)
    table_ref = f"{config.PROJECT_ID}.{dataset}.{table}"

    job_config = bigquery.LoadJobConfig(
        source_format=bigquery.SourceFormat.NEWLINE_DELIMITED_JSON,
        schema=schema,
        write_disposition=write_disposition,
        autodetect=False,
        ignore_unknown_values=True,
        max_bad_records=100,
    )

    job = bq_client.load_table_from_uri(
        gcs_uri_pattern,
        table_ref,
        job_config=job_config,
    )
    job.result()   # Wait for completion
    logger.info(
        "BQ load complete → %s | rows=%d errors=%d",
        table_ref,
        job.output_rows,
        len(job.errors or []),
    )
    return job


# ---------------------------------------------------------------------------
# BQ Schemas (Bronze = raw, minimal typing — preserve source fidelity)
# ---------------------------------------------------------------------------

CLAIMS_BRONZE_SCHEMA = [
    bigquery.SchemaField("claim_id",          "STRING"),
    bigquery.SchemaField("patient_id",         "STRING"),
    bigquery.SchemaField("provider_id",        "STRING"),
    bigquery.SchemaField("facility_id",        "STRING"),
    bigquery.SchemaField("service_date",       "STRING"),   # kept as STRING in Bronze
    bigquery.SchemaField("procedure_code",     "STRING"),
    bigquery.SchemaField("diagnosis_code",     "STRING"),
    bigquery.SchemaField("billed_amount",      "STRING"),
    bigquery.SchemaField("allowed_amount",     "STRING"),
    bigquery.SchemaField("paid_amount",        "STRING"),
    bigquery.SchemaField("claim_status",       "STRING"),
    bigquery.SchemaField("payer_id",           "STRING"),
    bigquery.SchemaField("insurance_type",     "STRING"),
    bigquery.SchemaField("_ingested_at",       "TIMESTAMP"),
    bigquery.SchemaField("_source",            "STRING"),
    bigquery.SchemaField("_partition_date",    "DATE"),
]

FORMULARY_BRONZE_SCHEMA = [
    bigquery.SchemaField("drug_id",            "STRING"),
    bigquery.SchemaField("ndc_code",           "STRING"),
    bigquery.SchemaField("drug_name",          "STRING"),
    bigquery.SchemaField("generic_name",       "STRING"),
    bigquery.SchemaField("drug_class",         "STRING"),
    bigquery.SchemaField("formulary_tier",     "STRING"),
    bigquery.SchemaField("prior_auth_required","STRING"),
    bigquery.SchemaField("quantity_limit",     "STRING"),
    bigquery.SchemaField("step_therapy",       "STRING"),
    bigquery.SchemaField("effective_date",     "STRING"),
    bigquery.SchemaField("_ingested_at",       "TIMESTAMP"),
    bigquery.SchemaField("_source",            "STRING"),
    bigquery.SchemaField("_partition_date",    "DATE"),
]


# ---------------------------------------------------------------------------
# Ingestion orchestrator
# ---------------------------------------------------------------------------

class BronzeApiIngestion:

    def __init__(self, ingest_date: date | None = None) -> None:
        self.ingest_date = ingest_date or date.today()
        self.ingested_at = datetime.now(timezone.utc).isoformat()

    def _add_metadata(self, record: dict, source: str) -> dict:
        return {
            **record,
            "_ingested_at":    self.ingested_at,
            "_source":         source,
            "_partition_date": self.ingest_date.isoformat(),
        }

    def ingest_claims(self) -> None:
        logger.info("Ingesting claims → date=%s", self.ingest_date)
        prefix = _gcs_partition_prefix("claims", self.ingest_date)
        all_records: list[dict] = []

        for page_records in _fetch_pages(
            config.CLAIMS_API_BASE_URL,
            "/v1/claims",
            extra_params={"service_date": self.ingest_date.isoformat()},
        ):
            enriched = [self._add_metadata(r, "claims_api") for r in page_records]
            all_records.extend(enriched)

        if not all_records:
            logger.warning("No claims records for %s", self.ingest_date)
            return

        blob_path = f"{prefix}claims_{self.ingest_date}.ndjson"
        gcs_uri = _write_to_gcs(all_records, config.GCS_BUCKET_BRONZE, blob_path)

        _load_gcs_to_bq(
            gcs_uri_pattern=gcs_uri,
            dataset=config.BQ_DATASET_BRONZE,
            table="claims",
            schema=CLAIMS_BRONZE_SCHEMA,
            write_disposition="WRITE_TRUNCATE",
        )
        logger.info("Claims ingestion complete: %d records", len(all_records))

    def ingest_formulary(self) -> None:
        logger.info("Ingesting formulary → date=%s", self.ingest_date)
        prefix = _gcs_partition_prefix("formulary", self.ingest_date)
        all_records: list[dict] = []

        for page_records in _fetch_pages(
            config.FORMULARY_API_BASE_URL,
            "/v1/drugs",
        ):
            enriched = [self._add_metadata(r, "formulary_api") for r in page_records]
            all_records.extend(enriched)

        if not all_records:
            logger.warning("No formulary records for %s", self.ingest_date)
            return

        blob_path = f"{prefix}formulary_{self.ingest_date}.ndjson"
        gcs_uri = _write_to_gcs(all_records, config.GCS_BUCKET_BRONZE, blob_path)

        _load_gcs_to_bq(
            gcs_uri_pattern=gcs_uri,
            dataset=config.BQ_DATASET_BRONZE,
            table="formulary",
            schema=FORMULARY_BRONZE_SCHEMA,
            write_disposition="WRITE_TRUNCATE",
        )
        logger.info("Formulary ingestion complete: %d records", len(all_records))

    def run(self) -> None:
        logger.info("Starting Bronze API ingestion for %s", self.ingest_date)
        self.ingest_claims()
        self.ingest_formulary()
        logger.info("Bronze API ingestion finished for %s", self.ingest_date)


if __name__ == "__main__":
    import argparse
    parser = argparse.ArgumentParser()
    parser.add_argument("--date", default=None, help="YYYY-MM-DD (default: today)")
    args = parser.parse_args()
    ingest_date = date.fromisoformat(args.date) if args.date else None
    BronzeApiIngestion(ingest_date=ingest_date).run()
