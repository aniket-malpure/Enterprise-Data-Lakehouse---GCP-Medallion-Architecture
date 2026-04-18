"""
Cloud Run Service: Bronze → Silver → Gold Transform Service
============================================================
A FastAPI service that accepts HTTP POST requests to trigger ETL jobs.
Deployed on Cloud Run with the Silver Transform SA identity (Workload Identity).

This service is called by:
  - Cloud Scheduler  (daily scheduled runs)
  - Airflow DAG      (orchestrated pipeline runs)
  - CI/CD smoke test (post-deploy validation)

Endpoints:
  POST /transform/bronze-to-silver   - Run Bronze → Silver Dataflow job
  POST /transform/silver-to-gold     - Run Silver → Gold Dataflow job
  POST /transform/full-pipeline      - Run both stages end-to-end
  GET  /health                       - Health check
  GET  /status/{job_id}              - Poll Dataflow job status

Deploy:
    gcloud run deploy transform-service \
        --image us-east1-docker.pkg.dev/PROJECT/lakehouse/transform-service:latest \
        --region us-east1 \
        --service-account sa-silver-transform@PROJECT.iam.gserviceaccount.com \
        --no-allow-unauthenticated \
        --memory 1Gi \
        --timeout 3600 \
        --max-instances 5
"""

from __future__ import annotations

import logging
import os
import subprocess
import sys
from datetime import date, datetime, timezone
from typing import Any

from fastapi import FastAPI, HTTPException, BackgroundTasks
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field

sys.path.insert(0, "/app")

from config.config import config

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s - %(message)s",
)
logger = logging.getLogger("transform-service")


# ---------------------------------------------------------------------------
# App
# ---------------------------------------------------------------------------

app = FastAPI(
    title="Lakehouse Transform Service",
    description="Triggers Dataflow ETL jobs for Bronze→Silver→Gold medallion pipeline",
    version="1.0.0",
)


# ---------------------------------------------------------------------------
# Request / Response models
# ---------------------------------------------------------------------------

class TransformRequest(BaseModel):
    process_date: str = Field(
        default_factory=lambda: str(date.today()),
        description="Date to process in YYYY-MM-DD format",
        pattern=r"^\d{4}-\d{2}-\d{2}$",
    )
    runner: str = Field(
        default="DataflowRunner",
        description="Apache Beam runner: DataflowRunner or DirectRunner",
    )
    dry_run: bool = Field(
        default=False,
        description="If true, validates config but does not launch jobs",
    )


class JobStatusResponse(BaseModel):
    job_id:       str
    status:       str
    process_date: str
    started_at:   str
    message:      str = ""


# ---------------------------------------------------------------------------
# Job tracker (in-memory; in production use Firestore or Redis)
# ---------------------------------------------------------------------------

_jobs: dict[str, dict[str, Any]] = {}


def _make_job_id(stage: str, process_date: str) -> str:
    ts = datetime.now(timezone.utc).strftime("%Y%m%d%H%M%S")
    return f"{stage}-{process_date}-{ts}"


def _update_job(job_id: str, status: str, message: str = "") -> None:
    if job_id in _jobs:
        _jobs[job_id]["status"]  = status
        _jobs[job_id]["message"] = message
        logger.info("Job %s → %s  %s", job_id, status, message)


# ---------------------------------------------------------------------------
# Dataflow launcher
# ---------------------------------------------------------------------------

def _launch_dataflow_etl(
    job_id: str,
    process_date: str,
    runner: str,
) -> None:
    """Launches the ETL pipeline as a subprocess. Updates job tracker on completion."""
    _update_job(job_id, "RUNNING")

    cmd = [
        sys.executable, "-m", "dataflow.etl_pipeline",
        f"--process_date={process_date}",
        f"--runner={runner}",
        f"--project={config.PROJECT_ID}",
        f"--region={config.REGION}",
        f"--temp_location={config.DATAFLOW_TEMP_LOCATION}",
        f"--staging_location={config.DATAFLOW_STAGING_LOCATION}",
    ]

    try:
        result = subprocess.run(
            cmd,
            capture_output=True,
            text=True,
            timeout=3600,   # 1-hour timeout
        )
        if result.returncode == 0:
            _update_job(job_id, "SUCCEEDED", result.stdout[-500:])
        else:
            _update_job(job_id, "FAILED", result.stderr[-500:])
            logger.error("Dataflow job failed:\n%s", result.stderr)
    except subprocess.TimeoutExpired:
        _update_job(job_id, "TIMEOUT", "Job exceeded 3600s timeout")
        logger.error("Job %s timed out", job_id)
    except Exception as exc:
        _update_job(job_id, "ERROR", str(exc))
        logger.exception("Unexpected error in job %s", job_id)


def _launch_api_ingestion(
    job_id: str,
    process_date: str,
) -> None:
    """Launches Bronze API ingestion as a subprocess."""
    _update_job(job_id, "RUNNING")

    cmd = [
        sys.executable, "-m", "ingestion.api_ingestion",
        f"--date={process_date}",
    ]
    try:
        result = subprocess.run(cmd, capture_output=True, text=True, timeout=1800)
        if result.returncode == 0:
            _update_job(job_id, "SUCCEEDED")
        else:
            _update_job(job_id, "FAILED", result.stderr[-500:])
    except Exception as exc:
        _update_job(job_id, "ERROR", str(exc))


# ---------------------------------------------------------------------------
# Routes
# ---------------------------------------------------------------------------

@app.get("/health")
def health_check() -> dict:
    return {
        "status": "healthy",
        "service": "transform-service",
        "timestamp": datetime.now(timezone.utc).isoformat(),
    }


@app.post("/transform/ingest-bronze", response_model=JobStatusResponse)
async def ingest_bronze(
    request: TransformRequest,
    background_tasks: BackgroundTasks,
) -> JobStatusResponse:
    """Trigger Bronze API + flat-file ingestion for the given date."""
    job_id = _make_job_id("bronze-ingest", request.process_date)
    _jobs[job_id] = {
        "job_id":       job_id,
        "status":       "QUEUED",
        "process_date": request.process_date,
        "started_at":   datetime.now(timezone.utc).isoformat(),
        "message":      "",
    }

    if request.dry_run:
        _update_job(job_id, "DRY_RUN", "Dry run — no job launched")
    else:
        background_tasks.add_task(
            _launch_api_ingestion,
            job_id,
            request.process_date,
        )

    return JobStatusResponse(**_jobs[job_id])


@app.post("/transform/bronze-to-silver", response_model=JobStatusResponse)
async def bronze_to_silver(
    request: TransformRequest,
    background_tasks: BackgroundTasks,
) -> JobStatusResponse:
    """Launch Dataflow Bronze → Silver ETL for the given date."""
    job_id = _make_job_id("b2s", request.process_date)
    _jobs[job_id] = {
        "job_id":       job_id,
        "status":       "QUEUED",
        "process_date": request.process_date,
        "started_at":   datetime.now(timezone.utc).isoformat(),
        "message":      "",
    }

    if request.dry_run:
        _update_job(job_id, "DRY_RUN", "Dry run — no job launched")
    else:
        background_tasks.add_task(
            _launch_dataflow_etl,
            job_id,
            request.process_date,
            request.runner,
        )

    return JobStatusResponse(**_jobs[job_id])


@app.post("/transform/silver-to-gold", response_model=JobStatusResponse)
async def silver_to_gold(
    request: TransformRequest,
    background_tasks: BackgroundTasks,
) -> JobStatusResponse:
    """Launch Dataflow Silver → Gold transformation for the given date."""
    job_id = _make_job_id("s2g", request.process_date)
    _jobs[job_id] = {
        "job_id":       job_id,
        "status":       "QUEUED",
        "process_date": request.process_date,
        "started_at":   datetime.now(timezone.utc).isoformat(),
        "message":      "",
    }

    if not request.dry_run:
        background_tasks.add_task(
            _launch_dataflow_etl,
            job_id,
            request.process_date,
            request.runner,
        )
    else:
        _update_job(job_id, "DRY_RUN")

    return JobStatusResponse(**_jobs[job_id])


@app.post("/transform/full-pipeline", response_model=JobStatusResponse)
async def full_pipeline(
    request: TransformRequest,
    background_tasks: BackgroundTasks,
) -> JobStatusResponse:
    """
    Run the complete daily pipeline:
      1. Bronze API ingestion
      2. Bronze → Silver (Dataflow)
      3. Silver → Gold (Dataflow)
    Steps run sequentially in a single background task.
    """
    job_id = _make_job_id("full", request.process_date)
    _jobs[job_id] = {
        "job_id":       job_id,
        "status":       "QUEUED",
        "process_date": request.process_date,
        "started_at":   datetime.now(timezone.utc).isoformat(),
        "message":      "",
    }

    if not request.dry_run:
        async def _sequential_pipeline():
            _launch_api_ingestion(job_id + "-ingest", request.process_date)
            _launch_dataflow_etl(job_id, request.process_date, request.runner)

        background_tasks.add_task(_sequential_pipeline)
    else:
        _update_job(job_id, "DRY_RUN")

    return JobStatusResponse(**_jobs[job_id])


@app.get("/status/{job_id}", response_model=JobStatusResponse)
def get_job_status(job_id: str) -> JobStatusResponse:
    """Poll the status of a previously submitted job."""
    job = _jobs.get(job_id)
    if not job:
        raise HTTPException(status_code=404, detail=f"Job {job_id} not found")
    return JobStatusResponse(**job)


@app.get("/jobs")
def list_jobs(limit: int = 20) -> list[dict]:
    """List the most recent N jobs."""
    sorted_jobs = sorted(
        _jobs.values(),
        key=lambda j: j.get("started_at", ""),
        reverse=True,
    )
    return sorted_jobs[:limit]


# ---------------------------------------------------------------------------
# Entry point
# ---------------------------------------------------------------------------

if __name__ == "__main__":
    import uvicorn
    uvicorn.run(
        "main:app",
        host="0.0.0.0",
        port=int(os.environ.get("PORT", "8080")),
        log_level="info",
    )
