# ─── Build stage ─────────────────────────────────────────────────────────────
FROM python:3.11-slim AS builder

WORKDIR /build

# Only copy dependency file first for layer caching
COPY requirements.txt .
RUN pip install --no-cache-dir --prefix=/install -r requirements.txt


# ─── Runtime stage ────────────────────────────────────────────────────────────
FROM python:3.11-slim

# Metadata
LABEL org.opencontainers.image.title="AC-DAG Observability Engine"
LABEL org.opencontainers.image.description="Chaos-resilient SRE context engine"
LABEL org.opencontainers.image.version="1.0.0"

WORKDIR /app

# Copy installed packages from builder (keeps image thin)
COPY --from=builder /install /usr/local

# Copy source
COPY . .

# Non-root user for security
RUN adduser --disabled-password --gecos "" acdag
USER acdag

# Default command runs the benchmark suite
CMD ["python", "benchmark.py"]

# Docker healthcheck — uses the lightweight probe in ingest.py
HEALTHCHECK --interval=30s --timeout=5s --start-period=5s --retries=3 \
    CMD python -c "from engine import ContextEngine; from ingest import healthcheck; print(healthcheck(ContextEngine()))"

# Expose nothing — pure batch/library service (no HTTP server in MVP)
