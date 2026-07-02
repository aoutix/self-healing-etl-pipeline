# ─────────────────────────────────────────────
# Stage 1 – dependency builder
# ─────────────────────────────────────────────
FROM python:3.12-slim AS builder

WORKDIR /build

# System deps for psycopg2
RUN apt-get update && apt-get install -y --no-install-recommends \
        gcc \
        libpq-dev \
    && rm -rf /var/lib/apt/lists/*

COPY requirements.txt .
RUN pip install --upgrade pip \
 && pip install --prefix=/install --no-cache-dir -r requirements.txt


# ─────────────────────────────────────────────
# Stage 2 – runtime image
# ─────────────────────────────────────────────
FROM python:3.12-slim AS runtime

LABEL org.opencontainers.image.title="Self-Healing ETL Pipeline"
LABEL org.opencontainers.image.description="LangGraph + Instructor guardrailed ETL"
LABEL org.opencontainers.image.source="https://github.com/your-org/etl-pipeline"

# Runtime system dep (libpq for psycopg2)
RUN apt-get update && apt-get install -y --no-install-recommends \
        libpq5 \
    && rm -rf /var/lib/apt/lists/*

# Copy installed packages from builder
COPY --from=builder /install /usr/local

# Non-root user for security
RUN useradd --create-home --shell /bin/bash etluser
WORKDIR /app
USER etluser

# Application source
COPY --chown=etluser:etluser src/ /app/src/

# PYTHONPATH so `from transform import ...` works without packaging
ENV PYTHONPATH=/app/src \
    PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1

# Default entry point – can be overridden in the K8s Job command
ENTRYPOINT ["python", "/app/src/main.py"]
CMD []
