"""
Cloud Function: Bronze Flat-File Trigger
=========================================
Triggered by a Cloud Storage Pub/Sub notification whenever a new file
lands in the Bronze landing zone bucket.

Trigger:
  gs://cvs-lakehouse-bronze/landing/** → Pub/Sub → this Cloud Function

The function calls the FlatFileIngestion module to parse and load the
file into the appropriate BigQuery Bronze table.

Deploy:
    gcloud functions deploy bronze-file-trigger \
        --gen2 \
        --runtime=python311 \
        --region=us-east1 \
        --source=cloud_functions/transform_function \
        --entry-point=handle_gcs_event \
        --trigger-topic=bronze-landing-notifications \
        --service-account=sa-bronze-ingest@PROJECT.iam.gserviceaccount.com \
        --set-env-vars GCP_PROJECT_ID=PROJECT \
        --memory=512MB \
        --timeout=540s \
        --max-instances=20
"""

from __future__ import annotations

import base64
import json
import logging
import os
import sys

import functions_framework
from cloudevents.http import CloudEvent

# Add project root to path so shared modules are importable
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.dirname(__file__))))

from ingestion.flat_file_ingestion import FlatFileIngestion
from config.config import config

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s - %(message)s",
)
logger = logging.getLogger("cloud-function.bronze-trigger")


# ---------------------------------------------------------------------------
# Entry point — CloudEvent (Gen2 functions)
# ---------------------------------------------------------------------------

@functions_framework.cloud_event
def handle_gcs_event(cloud_event: CloudEvent) -> None:
    """
    Handles a GCS object finalisation event.
    Extracts bucket and blob name, then calls flat file ingestion.
    """
    data = cloud_event.data

    bucket_name: str = data.get("bucket", "")
    blob_name: str   = data.get("name", "")

    if not bucket_name or not blob_name:
        logger.error("Missing bucket or name in event data: %s", data)
        return

    # Only process files under the landing/ prefix
    if not blob_name.startswith("landing/"):
        logger.info("Skipping non-landing blob: %s", blob_name)
        return

    # Skip directory markers
    if blob_name.endswith("/"):
        return

    logger.info("Processing GCS event: gs://%s/%s", bucket_name, blob_name)

    try:
        ingestion = FlatFileIngestion()
        rows = ingestion.process_blob(bucket_name, blob_name)
        logger.info(
            "Ingestion complete: gs://%s/%s → %d rows",
            bucket_name, blob_name, rows,
        )
    except Exception as exc:
        logger.exception(
            "Ingestion failed for gs://%s/%s: %s",
            bucket_name, blob_name, exc,
        )
        # Re-raise so Cloud Functions marks the invocation as failed
        # and Pub/Sub retries up to the subscription's ack deadline
        raise


# ---------------------------------------------------------------------------
# Entry point — Pub/Sub message (Gen1 / compatibility)
# ---------------------------------------------------------------------------

def handle_pubsub(event: dict, context) -> None:
    """
    Alternative entry point for Pub/Sub-triggered invocations.
    Decodes the Pub/Sub message payload to extract GCS object metadata.
    """
    pubsub_message = event.get("data", "")
    if pubsub_message:
        decoded = base64.b64decode(pubsub_message).decode("utf-8")
        data    = json.loads(decoded)
    else:
        logger.error("Empty Pub/Sub message")
        return

    bucket_name = data.get("bucket", "")
    blob_name   = data.get("name", "")

    if not bucket_name or not blob_name:
        logger.error("Could not extract bucket/name from Pub/Sub payload: %s", data)
        return

    if not blob_name.startswith("landing/"):
        return

    ingestion = FlatFileIngestion()
    rows = ingestion.process_blob(bucket_name, blob_name)
    logger.info("Pub/Sub trigger processed %d rows from gs://%s/%s", rows, bucket_name, blob_name)


# ---------------------------------------------------------------------------
# Health check endpoint (for Cloud Functions ping probes)
# ---------------------------------------------------------------------------

@functions_framework.http
def health(request) -> tuple[str, int]:
    return "OK", 200
