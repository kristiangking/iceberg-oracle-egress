# ============================================================================
# Iceberg → Oracle Egress — ECS Fargate Container
# ============================================================================
# Multi-stage build:
#   builder  — installs Python deps
#   runtime  — lean final image, non-root user

# ---- builder ----------------------------------------------------------------
FROM python:3.12-slim AS builder

WORKDIR /build

# System deps needed to compile some Python packages (e.g. pyarrow wheels
# are pre-built, but cryptography/cffi may need gcc)
RUN apt-get update && apt-get install -y --no-install-recommends \
        gcc \
        libffi-dev \
    && rm -rf /var/lib/apt/lists/*

COPY requirements.txt .
RUN pip install --upgrade pip \
 && pip install --no-cache-dir --prefix=/install -r requirements.txt


# ---- runtime ----------------------------------------------------------------
FROM python:3.12-slim AS runtime

# python-oracledb operates in "thin" mode by default — no Oracle Instant Client
# required.  If your DBA requires thick mode (e.g. for wallet-based auth or
# specific Oracle features), install Oracle Instant Client here:
#
#   RUN apt-get update && apt-get install -y --no-install-recommends libaio1 \
#    && curl -Lo /tmp/ic.zip https://download.oracle.com/otn_software/linux/instantclient/...
#    && unzip /tmp/ic.zip -d /opt/oracle ...
#   ENV LD_LIBRARY_PATH=/opt/oracle/instantclient_21_x
#   RUN python -c "import oracledb; oracledb.init_oracle_client(lib_dir='/opt/oracle/...')"

WORKDIR /app

# Copy installed packages from builder
COPY --from=builder /install /usr/local

# Copy application source
COPY src/ ./src/

# Non-root user — required by many security policies and ECS best practices
RUN useradd --create-home --shell /bin/bash appuser
USER appuser

# ---- Runtime environment variables -----------------------------------------
# These are mandatory at run time; pass them via ECS Task Definition environment
# or AWS Secrets Manager injected env vars:
#
#   CONFIG_S3_URI           s3://my-bucket/configs/customer_orders.yaml
#   AWS_REGION              us-east-1   (optional — falls back to instance metadata)
#
# Do NOT bake secrets into the image.

# Emit Python logs unbuffered so CloudWatch Logs sees them immediately
ENV PYTHONUNBUFFERED=1
ENV PYTHONDONTWRITEBYTECODE=1

# ---- Entrypoint -------------------------------------------------------------
ENTRYPOINT ["python", "-m", "src.main"]
