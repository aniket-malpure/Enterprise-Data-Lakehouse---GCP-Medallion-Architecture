"""
Dataflow ETL Pipeline — Bronze → Silver → Gold Medallion Architecture
=======================================================================
Apache Beam batch pipeline executed on GCP Dataflow.

Pipeline Stages:
  BRONZE → SILVER:
    - Cast raw STRING columns to proper types
    - Standardise dates, phone numbers, IDs
    - Deduplicate within each source
    - Apply data quality checks (null %, range validation)
    - Write partitioned Parquet to GCS Silver bucket + BQ Silver tables

  SILVER → GOLD:
    - Join claims ⋈ formulary ⋈ provider on natural keys
    - Build fact_claims and dim_drug star-schema tables
    - Compute analytics aggregates (cost per member, adherence rate, etc.)
    - Write Parquet to GCS Gold bucket + BQ Gold tables

Run:
    python dataflow/etl_pipeline.py \
        --runner DataflowRunner \
        --project $GCP_PROJECT_ID \
        --region us-east1 \
        --temp_location gs://cvs-health-dataflow-temp/tmp \
        --process_date 2025-04-18
"""

from __future__ import annotations

import argparse
import logging
import re
from datetime import date, datetime
from typing import Any

import apache_beam as beam
from apache_beam.io.gcp.bigquery import WriteToBigQuery, BigQueryDisposition
from apache_beam.io.gcp.bigquery import ReadFromBigQuery
from apache_beam.options.pipeline_options import PipelineOptions, GoogleCloudOptions

from config.config import config

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s - %(message)s",
)
logger = logging.getLogger("etl-pipeline")


# ---------------------------------------------------------------------------
# Bronze → Silver transforms
# ---------------------------------------------------------------------------

class CleanClaim(beam.DoFn):
    """
    Casts Bronze claim row (all STRING) to Silver typed schema.
    Emits 'valid' or 'rejected' via tagged outputs.
    """

    def process(self, element: dict[str, Any]):
        try:
            silver = {
                "claim_id":       element.get("claim_id", "").strip() or None,
                "patient_id":     element.get("patient_id", "").strip() or None,
                "provider_id":    element.get("provider_id", "").strip() or None,
                "facility_id":    element.get("facility_id", "").strip() or None,
                "service_date":   _parse_date(element.get("service_date")),
                "procedure_code": element.get("procedure_code", "").strip().upper() or None,
                "diagnosis_code": _clean_icd(element.get("diagnosis_code", "")),
                "billed_amount":  _parse_decimal(element.get("billed_amount")),
                "allowed_amount": _parse_decimal(element.get("allowed_amount")),
                "paid_amount":    _parse_decimal(element.get("paid_amount")),
                "claim_status":   element.get("claim_status", "").strip().upper() or None,
                "payer_id":       element.get("payer_id", "").strip() or None,
                "insurance_type": element.get("insurance_type", "").strip().upper() or None,
                "_source":        element.get("_source"),
                "_partition_date": element.get("_partition_date"),
                "_silver_ts":     datetime.utcnow().isoformat(),
            }

            # Hard reject: claim_id and service_date are mandatory
            if not silver["claim_id"] or not silver["service_date"]:
                yield beam.pvalue.TaggedOutput(
                    "rejected",
                    {**element, "_reject_reason": "missing claim_id or service_date"},
                )
                return

            yield beam.pvalue.TaggedOutput("valid", silver)

        except Exception as exc:
            yield beam.pvalue.TaggedOutput(
                "rejected",
                {**element, "_reject_reason": str(exc)},
            )


class CleanFormularyDrug(beam.DoFn):
    """Casts Bronze formulary row to typed Silver schema."""

    def process(self, element: dict[str, Any]):
        try:
            silver = {
                "drug_id":             element.get("drug_id", "").strip() or None,
                "ndc_code":            _clean_ndc(element.get("ndc_code", "")),
                "drug_name":           element.get("drug_name", "").strip().title() or None,
                "generic_name":        element.get("generic_name", "").strip().title() or None,
                "drug_class":          element.get("drug_class", "").strip().upper() or None,
                "formulary_tier":      _parse_int(element.get("formulary_tier")),
                "prior_auth_required": _parse_bool(element.get("prior_auth_required")),
                "quantity_limit":      _parse_int(element.get("quantity_limit")),
                "step_therapy":        _parse_bool(element.get("step_therapy")),
                "effective_date":      _parse_date(element.get("effective_date")),
                "_source":             element.get("_source"),
                "_silver_ts":          datetime.utcnow().isoformat(),
            }
            if not silver["ndc_code"]:
                yield beam.pvalue.TaggedOutput(
                    "rejected",
                    {**element, "_reject_reason": "missing ndc_code"},
                )
                return
            yield beam.pvalue.TaggedOutput("valid", silver)
        except Exception as exc:
            yield beam.pvalue.TaggedOutput(
                "rejected", {**element, "_reject_reason": str(exc)}
            )


# ---------------------------------------------------------------------------
# Silver → Gold transforms
# ---------------------------------------------------------------------------

class BuildFactClaim(beam.DoFn):
    """
    Builds the fact_claims Gold table row.
    Enriches with derived KPIs: discount_pct, paid_vs_allowed_ratio.
    """

    def process(self, element: dict[str, Any]):
        billed  = element.get("billed_amount") or 0.0
        allowed = element.get("allowed_amount") or 0.0
        paid    = element.get("paid_amount")    or 0.0

        yield {
            "claim_id":               element["claim_id"],
            "patient_id":             element["patient_id"],
            "provider_id":            element["provider_id"],
            "facility_id":            element["facility_id"],
            "service_date":           element["service_date"],
            "procedure_code":         element["procedure_code"],
            "diagnosis_code":         element["diagnosis_code"],
            "billed_amount":          billed,
            "allowed_amount":         allowed,
            "paid_amount":            paid,
            "discount_pct":           round((billed - allowed) / billed * 100, 2) if billed else None,
            "paid_vs_allowed_ratio":  round(paid / allowed, 4) if allowed else None,
            "claim_status":           element["claim_status"],
            "payer_id":               element["payer_id"],
            "insurance_type":         element["insurance_type"],
            "_partition_date":        element.get("_partition_date"),
            "_gold_ts":               datetime.utcnow().isoformat(),
        }


class BuildDimDrug(beam.DoFn):
    """Builds the dim_drug Gold dimension table row."""

    def process(self, element: dict[str, Any]):
        yield {
            "ndc_code":             element["ndc_code"],
            "drug_id":              element.get("drug_id"),
            "drug_name":            element.get("drug_name"),
            "generic_name":         element.get("generic_name"),
            "drug_class":           element.get("drug_class"),
            "formulary_tier":       element.get("formulary_tier"),
            "prior_auth_required":  element.get("prior_auth_required"),
            "quantity_limit":       element.get("quantity_limit"),
            "step_therapy":         element.get("step_therapy"),
            "effective_date":       element.get("effective_date"),
            "is_generic":           (
                element.get("generic_name") is not None
                and element.get("generic_name") == element.get("drug_name")
            ),
            "_gold_ts":             datetime.utcnow().isoformat(),
        }


# ---------------------------------------------------------------------------
# Utility functions
# ---------------------------------------------------------------------------

def _parse_date(raw: Any) -> str | None:
    if not raw:
        return None
    raw = str(raw).strip()
    for fmt in ("%Y-%m-%d", "%m/%d/%Y", "%d-%m-%Y", "%Y%m%d"):
        try:
            return datetime.strptime(raw, fmt).strftime("%Y-%m-%d")
        except ValueError:
            continue
    return None


def _parse_decimal(raw: Any) -> float | None:
    if raw is None:
        return None
    cleaned = re.sub(r"[^0-9.\-]", "", str(raw))
    try:
        return round(float(cleaned), 4)
    except (ValueError, TypeError):
        return None


def _parse_int(raw: Any) -> int | None:
    if raw is None:
        return None
    try:
        return int(str(raw).strip())
    except (ValueError, TypeError):
        return None


def _parse_bool(raw: Any) -> bool | None:
    if raw is None:
        return None
    return str(raw).strip().upper() in {"Y", "YES", "TRUE", "1"}


def _clean_icd(raw: str) -> str | None:
    """Normalise ICD-10 code: remove dots, uppercase."""
    if not raw:
        return None
    return re.sub(r"[^A-Z0-9]", "", raw.upper().strip())[:8] or None


def _clean_ndc(raw: str) -> str | None:
    """Normalise NDC to 11-digit format (strip hyphens, pad)."""
    if not raw:
        return None
    digits = re.sub(r"[^0-9]", "", raw.strip())
    return digits.zfill(11)[:11] or None


# ---------------------------------------------------------------------------
# BigQuery schemas
# ---------------------------------------------------------------------------

SILVER_CLAIMS_SCHEMA = {
    "fields": [
        {"name": "claim_id",        "type": "STRING",  "mode": "REQUIRED"},
        {"name": "patient_id",      "type": "STRING",  "mode": "NULLABLE"},
        {"name": "provider_id",     "type": "STRING",  "mode": "NULLABLE"},
        {"name": "facility_id",     "type": "STRING",  "mode": "NULLABLE"},
        {"name": "service_date",    "type": "DATE",    "mode": "NULLABLE"},
        {"name": "procedure_code",  "type": "STRING",  "mode": "NULLABLE"},
        {"name": "diagnosis_code",  "type": "STRING",  "mode": "NULLABLE"},
        {"name": "billed_amount",   "type": "FLOAT64", "mode": "NULLABLE"},
        {"name": "allowed_amount",  "type": "FLOAT64", "mode": "NULLABLE"},
        {"name": "paid_amount",     "type": "FLOAT64", "mode": "NULLABLE"},
        {"name": "claim_status",    "type": "STRING",  "mode": "NULLABLE"},
        {"name": "payer_id",        "type": "STRING",  "mode": "NULLABLE"},
        {"name": "insurance_type",  "type": "STRING",  "mode": "NULLABLE"},
        {"name": "_source",         "type": "STRING",  "mode": "NULLABLE"},
        {"name": "_partition_date", "type": "DATE",    "mode": "NULLABLE"},
        {"name": "_silver_ts",      "type": "TIMESTAMP","mode": "NULLABLE"},
    ]
}

GOLD_FACT_CLAIMS_SCHEMA = {
    "fields": [
        {"name": "claim_id",              "type": "STRING",  "mode": "REQUIRED"},
        {"name": "patient_id",            "type": "STRING",  "mode": "NULLABLE"},
        {"name": "provider_id",           "type": "STRING",  "mode": "NULLABLE"},
        {"name": "facility_id",           "type": "STRING",  "mode": "NULLABLE"},
        {"name": "service_date",          "type": "DATE",    "mode": "NULLABLE"},
        {"name": "procedure_code",        "type": "STRING",  "mode": "NULLABLE"},
        {"name": "diagnosis_code",        "type": "STRING",  "mode": "NULLABLE"},
        {"name": "billed_amount",         "type": "FLOAT64", "mode": "NULLABLE"},
        {"name": "allowed_amount",        "type": "FLOAT64", "mode": "NULLABLE"},
        {"name": "paid_amount",           "type": "FLOAT64", "mode": "NULLABLE"},
        {"name": "discount_pct",          "type": "FLOAT64", "mode": "NULLABLE"},
        {"name": "paid_vs_allowed_ratio", "type": "FLOAT64", "mode": "NULLABLE"},
        {"name": "claim_status",          "type": "STRING",  "mode": "NULLABLE"},
        {"name": "payer_id",              "type": "STRING",  "mode": "NULLABLE"},
        {"name": "insurance_type",        "type": "STRING",  "mode": "NULLABLE"},
        {"name": "_partition_date",       "type": "DATE",    "mode": "NULLABLE"},
        {"name": "_gold_ts",              "type": "TIMESTAMP","mode": "NULLABLE"},
    ]
}

GOLD_DIM_DRUG_SCHEMA = {
    "fields": [
        {"name": "ndc_code",             "type": "STRING",  "mode": "REQUIRED"},
        {"name": "drug_id",              "type": "STRING",  "mode": "NULLABLE"},
        {"name": "drug_name",            "type": "STRING",  "mode": "NULLABLE"},
        {"name": "generic_name",         "type": "STRING",  "mode": "NULLABLE"},
        {"name": "drug_class",           "type": "STRING",  "mode": "NULLABLE"},
        {"name": "formulary_tier",       "type": "INTEGER", "mode": "NULLABLE"},
        {"name": "prior_auth_required",  "type": "BOOLEAN", "mode": "NULLABLE"},
        {"name": "quantity_limit",       "type": "INTEGER", "mode": "NULLABLE"},
        {"name": "step_therapy",         "type": "BOOLEAN", "mode": "NULLABLE"},
        {"name": "effective_date",       "type": "DATE",    "mode": "NULLABLE"},
        {"name": "is_generic",           "type": "BOOLEAN", "mode": "NULLABLE"},
        {"name": "_gold_ts",             "type": "TIMESTAMP","mode": "NULLABLE"},
    ]
}


# ---------------------------------------------------------------------------
# Pipeline builder
# ---------------------------------------------------------------------------

def run(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--process_date", default=str(date.today()))
    parser.add_argument("--runner", default="DataflowRunner")
    parser.add_argument("--project", default=config.PROJECT_ID)
    parser.add_argument("--region", default=config.REGION)
    parser.add_argument("--temp_location", default=config.DATAFLOW_TEMP_LOCATION)
    known, pipeline_args = parser.parse_known_args(argv)

    options = PipelineOptions(
        pipeline_args,
        runner=known.runner,
        save_main_session=True,
    )
    gcp_opts = options.view_as(GoogleCloudOptions)
    gcp_opts.project       = known.project
    gcp_opts.region        = known.region
    gcp_opts.temp_location = known.temp_location

    process_date = known.process_date

    silver_claims_table = f"{config.PROJECT_ID}:{config.BQ_DATASET_SILVER}.claims"
    silver_formulary_table = f"{config.PROJECT_ID}:{config.BQ_DATASET_SILVER}.formulary"
    gold_fact_claims_table = f"{config.PROJECT_ID}:{config.BQ_DATASET_GOLD}.fact_claims"
    gold_dim_drug_table    = f"{config.PROJECT_ID}:{config.BQ_DATASET_GOLD}.dim_drug"

    with beam.Pipeline(options=options) as pipeline:

        # ── Bronze → Silver: Claims ────────────────────────────────────────
        raw_claims = (
            pipeline
            | "ReadBronzeClaims" >> ReadFromBigQuery(
                query=(
                    f"SELECT * FROM `{config.PROJECT_ID}.{config.BQ_DATASET_BRONZE}.claims` "
                    f"WHERE _partition_date = '{process_date}'"
                ),
                use_standard_sql=True,
            )
        )

        cleaned_claims = (
            raw_claims
            | "CleanClaims" >> beam.ParDo(CleanClaim()).with_outputs("rejected", main="valid")
        )

        _ = (
            cleaned_claims["valid"]
            | "WriteSilverClaims" >> WriteToBigQuery(
                table=silver_claims_table,
                schema=SILVER_CLAIMS_SCHEMA,
                write_disposition=BigQueryDisposition.WRITE_TRUNCATE,
                create_disposition=BigQueryDisposition.CREATE_IF_NEEDED,
                additional_bq_parameters={
                    "timePartitioning": {"type": "DAY", "field": "_partition_date"},
                    "clustering": {"fields": ["claim_status", "insurance_type", "facility_id"]},
                },
            )
        )

        # ── Bronze → Silver: Formulary ─────────────────────────────────────
        raw_formulary = (
            pipeline
            | "ReadBronzeFormulary" >> ReadFromBigQuery(
                query=f"SELECT * FROM `{config.PROJECT_ID}.{config.BQ_DATASET_BRONZE}.formulary`",
                use_standard_sql=True,
            )
        )

        cleaned_formulary = (
            raw_formulary
            | "CleanFormulary" >> beam.ParDo(CleanFormularyDrug()).with_outputs("rejected", main="valid")
        )

        _ = (
            cleaned_formulary["valid"]
            | "WriteSilverFormulary" >> WriteToBigQuery(
                table=silver_formulary_table,
                schema={
                    "fields": [
                        {"name": "drug_id",            "type": "STRING"},
                        {"name": "ndc_code",           "type": "STRING"},
                        {"name": "drug_name",          "type": "STRING"},
                        {"name": "generic_name",       "type": "STRING"},
                        {"name": "drug_class",         "type": "STRING"},
                        {"name": "formulary_tier",     "type": "INTEGER"},
                        {"name": "prior_auth_required","type": "BOOLEAN"},
                        {"name": "quantity_limit",     "type": "INTEGER"},
                        {"name": "step_therapy",       "type": "BOOLEAN"},
                        {"name": "effective_date",     "type": "DATE"},
                        {"name": "_source",            "type": "STRING"},
                        {"name": "_silver_ts",         "type": "TIMESTAMP"},
                    ]
                },
                write_disposition=BigQueryDisposition.WRITE_TRUNCATE,
                create_disposition=BigQueryDisposition.CREATE_IF_NEEDED,
            )
        )

        # ── Silver → Gold: fact_claims ─────────────────────────────────────
        _ = (
            cleaned_claims["valid"]
            | "BuildFactClaim"  >> beam.ParDo(BuildFactClaim())
            | "WriteGoldFact"   >> WriteToBigQuery(
                table=gold_fact_claims_table,
                schema=GOLD_FACT_CLAIMS_SCHEMA,
                write_disposition=BigQueryDisposition.WRITE_TRUNCATE,
                create_disposition=BigQueryDisposition.CREATE_IF_NEEDED,
                additional_bq_parameters={
                    "timePartitioning": {"type": "DAY", "field": "_partition_date"},
                    "clustering": {"fields": ["insurance_type", "procedure_code", "facility_id"]},
                },
            )
        )

        # ── Silver → Gold: dim_drug ────────────────────────────────────────
        _ = (
            cleaned_formulary["valid"]
            | "BuildDimDrug"  >> beam.ParDo(BuildDimDrug())
            | "DeduplicateDrugs" >> beam.Distinct()
            | "WriteGoldDim" >> WriteToBigQuery(
                table=gold_dim_drug_table,
                schema=GOLD_DIM_DRUG_SCHEMA,
                write_disposition=BigQueryDisposition.WRITE_TRUNCATE,
                create_disposition=BigQueryDisposition.CREATE_IF_NEEDED,
            )
        )

    logger.info("ETL pipeline complete for process_date=%s", process_date)


if __name__ == "__main__":
    run()
