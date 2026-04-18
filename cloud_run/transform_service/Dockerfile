FROM python:3.11-slim

LABEL maintainer="data-engineering@cvshealth.com"
LABEL description="Lakehouse Transform Service — Bronze/Silver/Gold ETL orchestrator"

# Security: non-root user
RUN groupadd -r appuser && useradd -r -g appuser appuser

WORKDIR /app

# Install dependencies first for layer cache efficiency
COPY cloud_run/transform_service/requirements.txt requirements.txt
RUN pip install --no-cache-dir -r requirements.txt

# Copy application code
COPY config/        config/
COPY ingestion/     ingestion/
COPY dataflow/      dataflow/
COPY governance/    governance/
COPY cloud_run/transform_service/main.py  main.py

RUN chown -R appuser:appuser /app
USER appuser

# Cloud Run injects PORT env variable
ENV PORT=8080
EXPOSE 8080

CMD ["python", "main.py"]
