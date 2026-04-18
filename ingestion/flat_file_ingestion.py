"""
Bronze Layer — Flat File Ingestion
====================================
Watches a GCS "landing zone" bucket for new files dropped by upstream systems
(CSV exports, HL7 flat files, FHIR NDJSON bundles) and ingests them into
Bronze BigQuery tables with full audit metadata.

Triggered by:
  - Cloud Storage Pub/Sub notification → Cloud Function (see cloud_functions/)
  - Manual batch run: python ingestion/flat_file_ingestion.py --prefix landing/

Supported file formats:
  - CSV (auto-detect delimiter and headers)
  - NDJSON / JSON Lines
  - Pipe-delimited flat files (provider roster, NPI registry)
"""

from __future__ import annotations

import csv
import io
import json
import logging
import re
from datetime import datetime, timezone
from pathlib import PurePosixPath
from typing import Any, Iterator

from google.cloud import bigquery, storage

from config.config import config

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s - %(message)s",
)
logger = logging.getLogger("bronze.flat_file_ingestion")


# ---------------------------------------------------------------------------
# File format detection
# ---------------------------------------------------------------------------

def _detect_format(blob_name: str) -> str:
    name_lower = blob_name.lower()
    if name_lower.endswith(".ndjson") or name_lower.endswith(".jsonl"):
        return "ndjson"
    if name_lower.endswith(".json"):
        return "json"
    if name_lower.endswith(".csv"):
        return "csv"
    if name_lower.endswith(".psv") or name_lower.endswith(".txt"):
        return "psv"
    return "unknown"


def _infer_table_name(blob_name: str) -> str:
    """Infer BigQuery table name from blob path convention:
       landing/providers/npi_registry_2025.csv → providers
    """
    parts = PurePosixPath(blob_name).parts
    # convention: landing/{table_name}/{filename}
    if len(parts) >= 2:
        return re.sub(r"[^a-z0-9_]", "_", parts[-2].lower())
    # fallback: strip extension from filename
    return re.sub(r"[^a-z0-9_]", "_", PurePosixPath(blob_name).stem.lower())


# ---------------------------------------------------------------------------
# Parsers
# ---------------------------------------------------------------------------

def _parse_csv(content: bytes, delimiter: str = ",") -> list[dict[str, str]]:
    text = content.decode("utf-8-sig", errors="replace")
    reader = csv.DictReader(io.StringIO(text), delimiter=delimiter)
    return [dict(row) for row in reader]


def _parse_ndjson(content: bytes) -> list[dict]:
    records = []
    for line in content.decode("utf-8").splitlines():
        line = line.strip()
        if line:
            try:
                records.append(json.loads(line))
            except json.JSONDecodeError as exc:
                logger.warning("Skipping malformed NDJSON line: %s", exc)
    return records


def _parse_json_array(content: bytes) -> list[dict]:
    data = json.loads(content.decode("utf-8"))
    if isinstance(data, list):
        return data
    if isinstance(data, dict):
        # FHIR Bundle: extract entry[*].resource
        if data.get("resourceType") == "Bundle":
            return [entry.get("resource", entry) for entry in data.get("entry", [])]
        return [data]
    return []


def _flatten_record(record: Any, prefix: str = "", max_depth: int = 3) -> dict[str, Any]:
    """
    Recursively flattens nested dicts up to max_depth into dot-notation keys.
    Nested arrays are serialised to JSON strings (Bronze preserves raw fidelity).
    """
    if max_depth == 0 or not isinstance(record, dict):
        return {prefix.rstrip("."): json.dumps(record, default=str)}

    flat: dict[str, Any] = {}
    for k, v in record.items():
        key = f"{prefix}{k}" if prefix else k
        if isinstance(v, dict):
            flat.update(_flatten_record(v, f"{key}.", max_depth - 1))
        elif isinstance(v, list):
            flat[key] = json.dumps(v, default=str)
        else:
            flat[key] = v
    return flat


def _sanitise_column_name(name: str) -> str:
    """BigQuery column names: lowercase, alphanumeric + underscore, max 300 chars."""
    clean = re.sub(r"[^a-z0-9_]", "_", name.lower().strip())
    clean = re.sub(r"_+", "_", clean).strip("_")
    return clean[:300] or "col"


# ---------------------------------------------------------------------------
# Schema builder (Bronze = STRING everything for resilience)
# ---------------------------------------------------------------------------

def _build_bq_schema(records: list[dict]) -> list[bigquery.SchemaField]:
    """
    Derives a BigQuery schema from the first 100 records.
    All columns are typed as STRING in Bronze to avoid load failures
    due to upstream type inconsistencies.
    """
    keys: set[str] = set()
    for record in records[:100]:
        keys.update(_flatten_record(record).keys())

    fields = [
        bigquery.SchemaField(_sanitise_column_name(k), "STRING", mode="NULLABLE")
        for k in sorted(keys)
    ]
    # Always include audit columns
    audit_fields = [
        bigquery.SchemaField("_ingested_at",    "TIMESTAMP"),
        bigquery.SchemaField("_source_blob",    "STRING"),
        bigquery.SchemaField("_partition_date", "DATE"),
    ]
    return fields + audit_fields


# ---------------------------------------------------------------------------
# Ingestion orchestrator
# ---------------------------------------------------------------------------

class FlatFileIngestion:

    def __init__(self) -> None:
        self.gcs    = storage.Client(project=config.PROJECT_ID)
        self.bq     = bigquery.Client(project=config.PROJECT_ID)
        self.now    = datetime.now(timezone.utc)

    def _add_metadata(self, record: dict, blob_name: str) -> dict:
        flat = _flatten_record(record)
        return {
            **{_sanitise_column_name(k): str(v) if v is not None else None
               for k, v in flat.items()},
            "_ingested_at":    self.now.isoformat(),
            "_source_blob":    blob_name,
            "_partition_date": self.now.date().isoformat(),
        }

    def _parse_blob(self, blob: storage.Blob) -> list[dict]:
        content = blob.download_as_bytes()
        fmt = _detect_format(blob.name)
        logger.info("Parsing blob=%s format=%s size=%d bytes", blob.name, fmt, len(content))

        if fmt == "ndjson":
            records = _parse_ndjson(content)
        elif fmt == "json":
            records = _parse_json_array(content)
        elif fmt == "psv":
            records = _parse_csv(content, delimiter="|")
        else:   # csv and unknown
            records = _parse_csv(content)

        return records

    def _load_to_bq(self, records: list[dict], table_name: str) -> None:
        table_ref = f"{config.PROJECT_ID}.{config.BQ_DATASET_BRONZE}.{table_name}"
        schema    = _build_bq_schema(records)

        # Ensure table exists (create if not)
        try:
            self.bq.get_table(table_ref)
        except Exception:
            table = bigquery.Table(table_ref, schema=schema)
            table.time_partitioning = bigquery.TimePartitioning(
                type_=bigquery.TimePartitioningType.DAY,
                field="_partition_date",
                expiration_ms=180 * 24 * 60 * 60 * 1000,   # 180 days
            )
            self.bq.create_table(table)
            logger.info("Created BQ table: %s", table_ref)

        errors = self.bq.insert_rows_json(table_ref, records)
        if errors:
            logger.error("BQ insert errors for %s: %s", table_ref, errors[:5])
        else:
            logger.info("Inserted %d rows → %s", len(records), table_ref)

    def process_blob(self, bucket_name: str, blob_name: str) -> int:
        """Process a single GCS blob. Returns number of rows ingested."""
        bucket = self.gcs.bucket(bucket_name)
        blob   = bucket.blob(blob_name)

        if not blob.exists():
            logger.error("Blob not found: gs://%s/%s", bucket_name, blob_name)
            return 0

        raw_records  = self._parse_blob(blob)
        if not raw_records:
            logger.warning("No records parsed from %s", blob_name)
            return 0

        enriched = [self._add_metadata(r, blob_name) for r in raw_records]
        table_name = _infer_table_name(blob_name)
        self._load_to_bq(enriched, table_name)

        # Move blob to processed/ prefix to avoid double-ingestion
        processed_name = blob_name.replace("landing/", "processed/", 1)
        processed_blob = bucket.blob(processed_name)
        bucket.copy_blob(blob, bucket, processed_name)
        blob.delete()
        logger.info("Moved %s → %s", blob_name, processed_name)

        return len(enriched)

    def process_prefix(self, bucket_name: str, prefix: str = "landing/") -> int:
        """Batch-process all blobs under a GCS prefix."""
        bucket = self.gcs.bucket(bucket_name)
        blobs  = list(bucket.list_blobs(prefix=prefix))
        logger.info("Found %d blobs under gs://%s/%s", len(blobs), bucket_name, prefix)

        total = 0
        for blob in blobs:
            if blob.name.endswith("/"):   # skip directory markers
                continue
            try:
                total += self.process_blob(bucket_name, blob.name)
            except Exception as exc:
                logger.exception("Failed to process blob %s: %s", blob.name, exc)

        logger.info("Batch ingestion complete: %d total rows", total)
        return total


# ---------------------------------------------------------------------------
# Entry point
# ---------------------------------------------------------------------------

if __name__ == "__main__":
    import argparse

    parser = argparse.ArgumentParser()
    parser.add_argument("--bucket", default=config.GCS_BUCKET_BRONZE)
    parser.add_argument("--prefix", default="landing/")
    parser.add_argument("--blob",   default=None, help="Process a single blob by name")
    args = parser.parse_args()

    ingestion = FlatFileIngestion()
    if args.blob:
        rows = ingestion.process_blob(args.bucket, args.blob)
        logger.info("Processed single blob: %d rows", rows)
    else:
        rows = ingestion.process_prefix(args.bucket, args.prefix)
        logger.info("Processed prefix %s: %d rows total", args.prefix, rows)
