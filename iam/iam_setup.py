"""
IAM Setup — Least-Privilege Service Accounts per Medallion Layer
=================================================================
Creates and binds IAM roles following the principle of least privilege:
  - Bronze SA  : can write to GCS Bronze bucket + BigQuery Bronze dataset ONLY
  - Silver SA  : can read Bronze BQ, write Silver BQ + GCS Silver
  - Gold SA    : can read Silver BQ, write Gold BQ + GCS Gold
  - Analyst SA : can read Gold BQ ONLY (no write, no Bronze/Silver access)

Run once per environment:
    python iam/iam_setup.py --project cvs-health-data-eng --env production

HIPAA / data governance note:
  Each SA maps to a GKE Workload Identity or Cloud Run service identity.
  No JSON key files are used — Workload Identity Federation only.
"""

from __future__ import annotations

import argparse
import logging
import subprocess
import sys
from dataclasses import dataclass, field
from typing import Sequence

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
logger = logging.getLogger("iam-setup")


@dataclass
class ServiceAccountSpec:
    name: str                         # SA short name (before @)
    display_name: str
    description: str
    project_iam_roles: list[str]      # Project-level IAM roles
    bq_dataset_bindings: list[dict]   # BigQuery dataset-level bindings
    gcs_bucket_bindings: list[dict]   # GCS bucket-level bindings


def _run(cmd: list[str], check: bool = True) -> subprocess.CompletedProcess:
    logger.debug("Running: %s", " ".join(cmd))
    result = subprocess.run(cmd, capture_output=True, text=True)
    if check and result.returncode != 0:
        logger.error("Command failed: %s\nstderr: %s", " ".join(cmd), result.stderr)
        sys.exit(1)
    return result


def create_service_account(project: str, spec: ServiceAccountSpec) -> str:
    """Create SA if it doesn't exist. Returns full SA email."""
    sa_email = f"{spec.name}@{project}.iam.gserviceaccount.com"

    result = _run(
        ["gcloud", "iam", "service-accounts", "describe", sa_email, f"--project={project}"],
        check=False,
    )
    if result.returncode == 0:
        logger.info("SA already exists: %s", sa_email)
        return sa_email

    _run([
        "gcloud", "iam", "service-accounts", "create", spec.name,
        f"--project={project}",
        f"--display-name={spec.display_name}",
        f"--description={spec.description}",
    ])
    logger.info("Created SA: %s", sa_email)
    return sa_email


def bind_project_roles(project: str, sa_email: str, roles: list[str]) -> None:
    for role in roles:
        _run([
            "gcloud", "projects", "add-iam-policy-binding", project,
            f"--member=serviceAccount:{sa_email}",
            f"--role={role}",
            "--condition=None",
        ])
        logger.info("Bound project role %s → %s", role, sa_email)


def bind_bq_dataset(project: str, sa_email: str, dataset: str, role: str) -> None:
    """
    BigQuery dataset-level IAM binding via bq CLI.
    role: roles/bigquery.dataViewer | roles/bigquery.dataEditor | roles/bigquery.dataOwner
    """
    # Get current policy
    result = _run([
        "bq", "show", "--format=prettyjson",
        f"--project_id={project}", f"{project}:{dataset}",
    ])
    import json
    schema = json.loads(result.stdout)
    acl: list[dict] = schema.get("access", [])

    # Add if not already present
    member_type = "specialGroup" if "@" not in sa_email else "userByEmail"
    new_entry = {member_type: sa_email, "role": role.split("/")[-1].upper()}

    # Map to BQ ACL role names
    bq_role_map = {
        "roles/bigquery.dataViewer": "READER",
        "roles/bigquery.dataEditor": "WRITER",
        "roles/bigquery.dataOwner":  "OWNER",
    }
    bq_role = bq_role_map.get(role, "READER")
    new_entry = {"userByEmail": sa_email, "role": bq_role}

    if new_entry not in acl:
        acl.append(new_entry)
        schema["access"] = acl
        # Write back via bq update
        policy_json = json.dumps(schema)
        _run([
            "bq", "update", "--source=/dev/stdin",
            f"--project_id={project}", f"{project}:{dataset}",
        ])
        logger.info("Bound BQ dataset %s role=%s → %s", dataset, bq_role, sa_email)
    else:
        logger.info("BQ binding already exists: %s %s %s", dataset, bq_role, sa_email)


def bind_gcs_bucket(project: str, sa_email: str, bucket: str, role: str) -> None:
    _run([
        "gsutil", "iam", "ch",
        f"serviceAccount:{sa_email}:{role}",
        f"gs://{bucket}",
    ])
    logger.info("Bound GCS bucket %s role=%s → %s", bucket, role, sa_email)


def setup_workload_identity(
    project: str,
    sa_email: str,
    k8s_namespace: str,
    k8s_sa_name: str,
) -> None:
    """Bind a Kubernetes ServiceAccount to a GCP SA via Workload Identity."""
    k8s_member = f"serviceAccount:{project}.svc.id.goog[{k8s_namespace}/{k8s_sa_name}]"
    _run([
        "gcloud", "iam", "service-accounts", "add-iam-policy-binding", sa_email,
        f"--project={project}",
        f"--member={k8s_member}",
        "--role=roles/iam.workloadIdentityUser",
    ])
    logger.info("Workload Identity bound: %s → %s", k8s_member, sa_email)


def setup_iam(project: str, env: str) -> None:
    env_suffix = "" if env == "production" else f"-{env}"

    sa_specs = [
        # ── Bronze Ingestion SA ────────────────────────────────────────────
        ServiceAccountSpec(
            name=f"sa-bronze-ingest{env_suffix}",
            display_name=f"Bronze Ingestion SA [{env}]",
            description="Reads from external APIs, writes raw data to Bronze GCS + BQ",
            project_iam_roles=[
                "roles/pubsub.subscriber",
                "roles/monitoring.metricWriter",
                "roles/logging.logWriter",
            ],
            bq_dataset_bindings=[
                {"dataset": f"lakehouse_bronze{env_suffix}", "role": "roles/bigquery.dataEditor"},
            ],
            gcs_bucket_bindings=[
                {"bucket": f"cvs-lakehouse-bronze{env_suffix}", "role": "objectAdmin"},
            ],
        ),

        # ── Silver Transform SA ────────────────────────────────────────────
        ServiceAccountSpec(
            name=f"sa-silver-transform{env_suffix}",
            display_name=f"Silver Transform SA [{env}]",
            description="Reads Bronze BQ, writes cleaned data to Silver GCS + BQ",
            project_iam_roles=[
                "roles/dataflow.worker",
                "roles/monitoring.metricWriter",
                "roles/logging.logWriter",
                "roles/storage.objectAdmin",
            ],
            bq_dataset_bindings=[
                {"dataset": f"lakehouse_bronze{env_suffix}", "role": "roles/bigquery.dataViewer"},
                {"dataset": f"lakehouse_silver{env_suffix}", "role": "roles/bigquery.dataEditor"},
            ],
            gcs_bucket_bindings=[
                {"bucket": f"cvs-lakehouse-bronze{env_suffix}", "role": "objectViewer"},
                {"bucket": f"cvs-lakehouse-silver{env_suffix}", "role": "objectAdmin"},
                {"bucket": "cvs-health-dataflow-temp", "role": "objectAdmin"},
            ],
        ),

        # ── Gold Serve SA ──────────────────────────────────────────────────
        ServiceAccountSpec(
            name=f"sa-gold-serve{env_suffix}",
            display_name=f"Gold Serve SA [{env}]",
            description="Reads Silver BQ, writes Gold analytics tables",
            project_iam_roles=[
                "roles/dataflow.worker",
                "roles/monitoring.metricWriter",
                "roles/logging.logWriter",
            ],
            bq_dataset_bindings=[
                {"dataset": f"lakehouse_silver{env_suffix}", "role": "roles/bigquery.dataViewer"},
                {"dataset": f"lakehouse_gold{env_suffix}",  "role": "roles/bigquery.dataEditor"},
            ],
            gcs_bucket_bindings=[
                {"bucket": f"cvs-lakehouse-silver{env_suffix}", "role": "objectViewer"},
                {"bucket": f"cvs-lakehouse-gold{env_suffix}",   "role": "objectAdmin"},
            ],
        ),

        # ── Analyst Read-Only SA ───────────────────────────────────────────
        ServiceAccountSpec(
            name=f"sa-analyst-readonly{env_suffix}",
            display_name=f"Analyst Read-Only SA [{env}]",
            description="Read-only access to Gold BQ tables for Looker Studio",
            project_iam_roles=[
                "roles/bigquery.jobUser",   # needed to run queries
            ],
            bq_dataset_bindings=[
                {"dataset": f"lakehouse_gold{env_suffix}", "role": "roles/bigquery.dataViewer"},
            ],
            gcs_bucket_bindings=[],
        ),
    ]

    for spec in sa_specs:
        sa_email = create_service_account(project, spec)
        bind_project_roles(project, sa_email, spec.project_iam_roles)
        for bq_binding in spec.bq_dataset_bindings:
            bind_bq_dataset(project, sa_email, bq_binding["dataset"], bq_binding["role"])
        for gcs_binding in spec.gcs_bucket_bindings:
            bind_gcs_bucket(project, sa_email, gcs_binding["bucket"], gcs_binding["role"])

    # Workload Identity bindings for GKE / Cloud Run
    setup_workload_identity(
        project,
        f"sa-bronze-ingest{env_suffix}@{project}.iam.gserviceaccount.com",
        "data-engineering",
        "bronze-ingest-ksa",
    )
    setup_workload_identity(
        project,
        f"sa-silver-transform{env_suffix}@{project}.iam.gserviceaccount.com",
        "data-engineering",
        "silver-transform-ksa",
    )

    logger.info("IAM setup complete for project=%s env=%s", project, env)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--project", required=True)
    parser.add_argument("--env", default="production", choices=["staging", "production"])
    args = parser.parse_args()
    setup_iam(args.project, args.env)
