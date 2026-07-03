# ============================================================================
# Dockerfile.bootstrap
#
# One-Time Bootstrap Container
#
# Responsibilities
#   - Verify PostgreSQL Connection
#   - Create Schema
#   - Create Tables
#   - Create Indexes
#   - Generate Products
#   - Insert Products
#   - Load Product Cache
#
# After completion the container exits successfully.
# ============================================================================

FROM python:3.12-slim

# -----------------------------------------------------------------------------
# Environment Variables
# -----------------------------------------------------------------------------

ENV PYTHONDONTWRITEBYTECODE=1
ENV PYTHONUNBUFFERED=1
ENV PYTHONPATH=/app

# -----------------------------------------------------------------------------
# Working Directory
# -----------------------------------------------------------------------------

WORKDIR /app

# -----------------------------------------------------------------------------
# System Dependencies
# -----------------------------------------------------------------------------

RUN apt-get update && apt-get install -y \
    gcc \
    libpq-dev \
    && rm -rf /var/lib/apt/lists/*

# -----------------------------------------------------------------------------
# Python Dependencies
# -----------------------------------------------------------------------------

COPY requirements.txt .

RUN pip install --no-cache-dir -r requirements.txt

# -----------------------------------------------------------------------------
# Copy Project
# -----------------------------------------------------------------------------

COPY . .

# -----------------------------------------------------------------------------
# Bootstrap Entry Point
# -----------------------------------------------------------------------------

CMD ["python", "Master_orchestrator/master_orchestrator.py"]