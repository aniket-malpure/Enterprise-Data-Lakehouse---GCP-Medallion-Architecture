"""
Data Governance — GCP Data Catalog Tagging
===========================================
Tags all BigQuery tables across Bronze / Silver / Gold layers with:
  - Data classification (PHI, PII, Public, Internal)
  - Owner, team, SLA tier
  - Medallion layer and pipeline version
  - HIPAA data elements present (yes/no)
  - Data lineage (source system → current layer)

This script is run as part of the CI/CD pipeline after schema migrations
and also on a weekly schedule to catch drift.

Run:
    python governance/data_catalog.py \
        --project cvs-health-data-eng \
        --env production
"""

from __future__ import annotations

import argparse
import logging
from dataclasses import dataclass, field
from typing import Any

from google.cloud import datacatalog_v1
from google.cloud.datacatalog_v1 import types as catalog_types

from config.config import config

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
logger = logging.getLogger("data-catalog")


# ---------------------------------------------------------------------------
# Tag template definitions
# ---------------------------------------------------------------------------

LAKEHOUSE_TAG_TEMPLATE_ID = "lakehouse_governance_v1"


def _ensure_tag_template(
    client: datacatalog_v1.DataCatalogClient,
    project: str,
    location: str = "us-central1",
) -> str:
    """Create the lakehouse governance tag template if it doesn't exist."""
    template_name = (
        f"projects/{project}/locations/{location}"
        f"/tagTemplates/{LAKEHOUSE_TAG_TEMPLATE_ID}"
    )

    try:
        client.get_tag_template(name=template_name)
        logger.info("Tag template already exists: %s", template_name)
        return template_name
    except Exception:
        pass   # Create it

    template = catalog_types.TagTemplate(
        display_name="Lakehouse Governance Tags v1",
        fields={
            "medallion_layer": catalog_types.TagTemplateField(
                display_name="Medallion Layer",
                type_=catalog_types.FieldType(
                    enum_type=catalog_types.FieldType.EnumType(
                        allowed_values=[
                            catalog_types.FieldType.EnumType.EnumValue(display_name="BRONZE"),
                            catalog_types.FieldType.EnumType.EnumValue(display_name="SILVER"),
                            catalog_types.FieldType.EnumType.EnumValue(display_name="GOLD"),
                        ]
                    )
                ),
                is_required=True,
            ),
            "data_classification": catalog_types.TagTemplateField(
                display_name="Data Classification",
                type_=catalog_types.FieldType(
                    enum_type=catalog_types.FieldType.EnumType(
                        allowed_values=[
                            catalog_types.FieldType.EnumType.EnumValue(display_name="PHI"),
                            catalog_types.FieldType.EnumType.EnumValue(display_name="PII"),
                            catalog_types.FieldType.EnumType.EnumValue(display_name="INTERNAL"),
                            catalog_types.FieldType.EnumType.EnumValue(display_name="PUBLIC"),
                        ]
                    )
                ),
                is_required=True,
            ),
            "contains_hipaa_elements": catalog_types.TagTemplateField(
                display_name="Contains HIPAA Elements",
                type_=catalog_types.FieldType(
                    primitive_type=catalog_types.FieldType.PrimitiveType.BOOL
                ),
            ),
            "source_system": catalog_types.TagTemplateField(
                display_name="Source System",
                type_=catalog_types.FieldType(
                    primitive_type=catalog_types.FieldType.PrimitiveType.STRING
                ),
            ),
            "owning_team": catalog_types.TagTemplateField(
                display_name="Owning Team",
                type_=catalog_types.FieldType(
                    primitive_type=catalog_types.FieldType.PrimitiveType.STRING
                ),
            ),
            "sla_tier": catalog_types.TagTemplateField(
                display_name="SLA Tier",
                type_=catalog_types.FieldType(
                    enum_type=catalog_types.FieldType.EnumType(
                        allowed_values=[
                            catalog_types.FieldType.EnumType.EnumValue(display_name="TIER_1"),
                            catalog_types.FieldType.EnumType.EnumValue(display_name="TIER_2"),
                            catalog_types.FieldType.EnumType.EnumValue(display_name="TIER_3"),
                        ]
                    )
                ),
            ),
            "pipeline_version": catalog_types.TagTemplateField(
                display_name="Pipeline Version",
                type_=catalog_types.FieldType(
                    primitive_type=catalog_types.FieldType.PrimitiveType.STRING
                ),
            ),
            "refresh_schedule": catalog_types.TagTemplateField(
                display_name="Refresh Schedule",
                type_=catalog_types.FieldType(
                    primitive_type=catalog_types.FieldType.PrimitiveType.STRING
                ),
            ),
            "data_lineage": catalog_types.TagTemplateField(
                display_name="Data Lineage",
                type_=catalog_types.FieldType(
                    primitive_type=catalog_types.FieldType.PrimitiveType.STRING
                ),
            ),
        },
    )

    parent = f"projects/{project}/locations/{location}"
    created = client.create_tag_template(
        parent=parent,
        tag_template_id=LAKEHOUSE_TAG_TEMPLATE_ID,
        tag_template=template,
    )
    logger.info("Created tag template: %s", created.name)
    return created.name


# ---------------------------------------------------------------------------
# Table metadata registry
# ---------------------------------------------------------------------------

@dataclass
class TableTagSpec:
    dataset: str
    table: str
    medallion_layer: str
    data_classification: str
    contains_hipaa: bool
    source_system: str
    owning_team: str       = "data-engineering"
    sla_tier: str          = "TIER_1"
    pipeline_version: str  = "1.0.0"
    refresh_schedule: str  = "daily @ 02:00 UTC"
    data_lineage: str      = ""


def _get_table_registry(env_suffix: str) -> list[TableTagSpec]:
    ds = env_suffix   # "" for prod, "-staging" for staging

    return [
        # ── Bronze ────────────────────────────────────────────────────────
        TableTagSpec(
            dataset=f"lakehouse_bronze{ds}", table="claims",
            medallion_layer="BRONZE", data_classification="PHI",
            contains_hipaa=True,
            source_system="Claims REST API (internal)",
            data_lineage="Claims REST API → Bronze GCS → BigQuery Bronze.claims",
        ),
        TableTagSpec(
            dataset=f"lakehouse_bronze{ds}", table="formulary",
            medallion_layer="BRONZE", data_classification="INTERNAL",
            contains_hipaa=False,
            source_system="Formulary REST API (internal)",
            data_lineage="Formulary REST API → Bronze GCS → BigQuery Bronze.formulary",
        ),
        TableTagSpec(
            dataset=f"lakehouse_bronze{ds}", table="providers",
            medallion_layer="BRONZE", data_classification="PII",
            contains_hipaa=True,
            source_system="NPI Registry flat file (CMS)",
            sla_tier="TIER_2",
            data_lineage="CMS NPI flat file → GCS landing zone → BigQuery Bronze.providers",
        ),

        # ── Silver ────────────────────────────────────────────────────────
        TableTagSpec(
            dataset=f"lakehouse_silver{ds}", table="claims",
            medallion_layer="SILVER", data_classification="PHI",
            contains_hipaa=True,
            source_system="Bronze.claims (via Dataflow ETL)",
            data_lineage="Bronze.claims → Dataflow CleanClaim → Silver.claims",
        ),
        TableTagSpec(
            dataset=f"lakehouse_silver{ds}", table="formulary",
            medallion_layer="SILVER", data_classification="INTERNAL",
            contains_hipaa=False,
            source_system="Bronze.formulary (via Dataflow ETL)",
            data_lineage="Bronze.formulary → Dataflow CleanFormularyDrug → Silver.formulary",
        ),
        TableTagSpec(
            dataset=f"lakehouse_silver{ds}", table="providers",
            medallion_layer="SILVER", data_classification="PII",
            contains_hipaa=True,
            source_system="Bronze.providers (via Dataflow ETL)",
            data_lineage="Bronze.providers → Dataflow → Silver.providers",
        ),

        # ── Gold ──────────────────────────────────────────────────────────
        TableTagSpec(
            dataset=f"lakehouse_gold{ds}", table="fact_claims",
            medallion_layer="GOLD", data_classification="PHI",
            contains_hipaa=True,
            source_system="Silver.claims (via Dataflow Gold stage)",
            data_lineage="Silver.claims → Dataflow BuildFactClaim → Gold.fact_claims",
        ),
        TableTagSpec(
            dataset=f"lakehouse_gold{ds}", table="dim_drug",
            medallion_layer="GOLD", data_classification="INTERNAL",
            contains_hipaa=False,
            source_system="Silver.formulary (via Dataflow Gold stage)",
            sla_tier="TIER_2",
            data_lineage="Silver.formulary → Dataflow BuildDimDrug → Gold.dim_drug",
        ),
        TableTagSpec(
            dataset=f"lakehouse_gold{ds}", table="dim_provider",
            medallion_layer="GOLD", data_classification="PII",
            contains_hipaa=True,
            source_system="Silver.providers (via Dataflow Gold stage)",
            data_lineage="Silver.providers → Dataflow → Gold.dim_provider",
        ),
        TableTagSpec(
            dataset=f"lakehouse_gold{ds}", table="agg_cost_per_member_monthly",
            medallion_layer="GOLD", data_classification="INTERNAL",
            contains_hipaa=False,
            source_system="Gold.fact_claims (aggregated)",
            sla_tier="TIER_2",
            refresh_schedule="daily @ 04:00 UTC",
            data_lineage="Gold.fact_claims → scheduled query → agg_cost_per_member_monthly",
        ),
    ]


# ---------------------------------------------------------------------------
# Tagging orchestrator
# ---------------------------------------------------------------------------

def _lookup_entry(
    client: datacatalog_v1.DataCatalogClient,
    project: str,
    dataset: str,
    table: str,
) -> str | None:
    """Look up the Data Catalog entry for a BigQuery table."""
    resource = (
        f"//bigquery.googleapis.com/projects/{project}"
        f"/datasets/{dataset}/tables/{table}"
    )
    try:
        entry = client.lookup_entry(
            request=catalog_types.LookupEntryRequest(linked_resource=resource)
        )
        return entry.name
    except Exception as exc:
        logger.warning("Could not look up entry for %s.%s: %s", dataset, table, exc)
        return None


def _apply_tag(
    client: datacatalog_v1.DataCatalogClient,
    entry_name: str,
    template_name: str,
    spec: TableTagSpec,
) -> None:
    """Create or update a governance tag on a Data Catalog entry."""
    tag = catalog_types.Tag(
        template=template_name,
        fields={
            "medallion_layer": catalog_types.TagField(
                enum_value=catalog_types.TagField.EnumValue(display_name=spec.medallion_layer)
            ),
            "data_classification": catalog_types.TagField(
                enum_value=catalog_types.TagField.EnumValue(display_name=spec.data_classification)
            ),
            "contains_hipaa_elements": catalog_types.TagField(bool_value=spec.contains_hipaa),
            "source_system":     catalog_types.TagField(string_value=spec.source_system),
            "owning_team":       catalog_types.TagField(string_value=spec.owning_team),
            "sla_tier":          catalog_types.TagField(
                enum_value=catalog_types.TagField.EnumValue(display_name=spec.sla_tier)
            ),
            "pipeline_version":  catalog_types.TagField(string_value=spec.pipeline_version),
            "refresh_schedule":  catalog_types.TagField(string_value=spec.refresh_schedule),
            "data_lineage":      catalog_types.TagField(string_value=spec.data_lineage),
        },
    )

    # List existing tags to find if one already exists for this template
    existing_tags = list(client.list_tags(parent=entry_name))
    existing = next(
        (t for t in existing_tags if LAKEHOUSE_TAG_TEMPLATE_ID in t.template),
        None,
    )

    if existing:
        tag.name = existing.name
        updated = client.update_tag(tag=tag)
        logger.info("Updated tag on %s.%s", spec.dataset, spec.table)
    else:
        created = client.create_tag(parent=entry_name, tag=tag)
        logger.info("Created tag on %s.%s", spec.dataset, spec.table)


def run_governance_tagging(project: str, env: str) -> None:
    client       = datacatalog_v1.DataCatalogClient()
    env_suffix   = "" if env == "production" else f"-{env}"
    template_name = _ensure_tag_template(client, project)
    registry     = _get_table_registry(env_suffix)

    tagged, skipped = 0, 0
    for spec in registry:
        entry_name = _lookup_entry(client, project, spec.dataset, spec.table)
        if not entry_name:
            logger.warning("Skipping %s.%s — entry not found", spec.dataset, spec.table)
            skipped += 1
            continue

        _apply_tag(client, entry_name, template_name, spec)
        tagged += 1

    logger.info(
        "Governance tagging complete: %d tagged, %d skipped (project=%s env=%s)",
        tagged, skipped, project, env,
    )


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--project", required=True)
    parser.add_argument("--env", default="production", choices=["staging", "production"])
    args = parser.parse_args()
    run_governance_tagging(args.project, args.env)
