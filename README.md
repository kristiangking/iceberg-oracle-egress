# Iceberg → Oracle Egress Pattern

A generic, YAML-driven pipeline that reads data from an Apache Iceberg table (via AWS Glue Data Catalog) and writes it to an Oracle DB target. Designed to run as an ECS Fargate task on a schedule.

## Features

- **YAML-configured** — one config file per pipeline, stored in S3
- **Three write modes** — upsert (MERGE), append (INSERT), replace (TRUNCATE + INSERT)
- **Three extraction modes** — full table, incremental snapshot, incremental column watermark
- **Checkpoint-based resume** — a failed run picks up from the last committed batch
- **Cross-account IAM** — ECS task role assumes a reader role in the source account
- **Streaming at scale** — Arrow batch reader + chunked Oracle writes; never loads the full dataset into memory
- **CloudWatch metrics** — rows read/written/failed, duration, run success/failure

---

## Project structure

```
.
├── src/
│   ├── main.py          # Entrypoint — orchestrates the full pipeline run
│   ├── config.py        # Pydantic config model; loads YAML from S3
│   ├── auth.py          # STS AssumeRole; Secrets Manager credential fetch
│   ├── reader.py        # PyIceberg Glue catalog reader; yields Arrow batches
│   ├── writer.py        # Oracle writer (MERGE / INSERT); per-batch commit
│   ├── checkpoint.py    # S3-backed mid-run checkpoint (resume-on-failure)
│   ├── watermark.py     # S3-backed last-success watermark (incremental extraction)
│   └── metrics.py       # CloudWatch custom metrics
├── example_config.yaml  # Annotated configuration template
├── Dockerfile
└── requirements.txt
```

---

## Prerequisites

| Requirement | Notes |
|---|---|
| Python 3.12+ | Matches the Docker base image |
| PyIceberg >= 0.8.0 | Required for incremental snapshot scan (`from_snapshot_id`) |
| Oracle DB | Target; credentials stored in AWS Secrets Manager |
| AWS Glue Data Catalog | Source metadata; table must use Iceberg format |
| S3 bucket (config) | Stores pipeline YAML config files |
| S3 bucket (checkpoints) | Stores checkpoints and watermarks (can be same bucket) |

---

## Configuration

Each pipeline is defined by a YAML file stored in S3. Set the `CONFIG_S3_URI` environment variable on the ECS task to point to it.

```
s3://my-config-bucket/pipelines/customer_orders.yaml
```

### Full config reference

```yaml
version: "1.0"
description: "Human-readable description (optional)"

source:
  aws_account_id: "123456789012"        # Source AWS account
  region: "us-east-1"                   # Source region
  assume_role_arn: "arn:aws:iam::123456789012:role/DataLakeReaderRole"
  glue_catalog_id: "123456789012"       # Defaults to aws_account_id if omitted
  database: "domain_products_db"
  table: "customer_orders"
  columns: []                           # Empty = all columns
  partition_filter: null                # e.g. "dt >= '2024-01-01'"

  # Incremental extraction mode
  # full      — read entire table every run (default)
  # snapshot  — read only files added since last successful snapshot
  # column    — filter by incremental_column > last_value
  incremental_mode: "snapshot"
  incremental_column: null              # Required when mode = "column"

trigger:
  type: "schedule"
  schedule:
    cron: "0 2 * * *"                  # Informational; schedule lives in EventBridge

target:
  oracle_secret_arn: "arn:aws:secretsmanager:..."
  # Secret JSON must contain: host, port, service_name, username, password
  schema: "REPORTING"
  table: "CUSTOMER_ORDERS"
  write_mode: "upsert"                  # upsert | append | replace
  merge_keys:                           # Required for upsert
    - "order_id"
  column_mapping: {}                    # source_col: target_col (empty = identity)

execution:
  chunk_size: 100000                    # Rows per Arrow batch / Oracle executemany
  max_retries: 3
  retry_backoff_seconds: 30
  checkpoint_s3_prefix: "s3://my-bucket/checkpoints"
  # Required for incremental modes and checkpoint-based resume.
  # Watermark (last_success.json) and checkpoint (in_progress.json) are
  # both written under: {prefix}/{database}/{table}/

observability:
  log_level: "INFO"                     # DEBUG | INFO | WARNING | ERROR
  cloudwatch_log_group: "/ecs/iceberg-oracle-egress"
  emit_metrics: true
  metrics_namespace: "IcebergOracleEgress"
```

### Oracle Secrets Manager secret format

```json
{
  "host": "oracle.example.com",
  "port": "1521",
  "service_name": "ORCL",
  "username": "REPORTING_USER",
  "password": "..."
}
```

---

## IAM requirements

### ECS task role (consumer account)

```json
{
  "Effect": "Allow",
  "Action": ["sts:AssumeRole"],
  "Resource": "arn:aws:iam::SOURCE_ACCOUNT_ID:role/DataLakeReaderRole"
}
```

Also needs:
- `s3:GetObject` on the config S3 bucket
- `s3:GetObject`, `s3:PutObject` on the checkpoint S3 prefix
- `secretsmanager:GetSecretValue` on the Oracle secret ARN
- `cloudwatch:PutMetricData` for metrics
- `logs:CreateLogGroup`, `logs:PutLogEvents` for CloudWatch Logs

### DataLakeReaderRole (source account)

Trust policy must allow the ECS task role to assume it. Permissions needed:

```json
{
  "Effect": "Allow",
  "Action": [
    "glue:GetTable",
    "glue:GetDatabase",
    "glue:GetPartitions",
    "s3:GetObject",
    "s3:ListBucket"
  ],
  "Resource": [
    "arn:aws:glue:REGION:SOURCE_ACCOUNT:catalog",
    "arn:aws:glue:REGION:SOURCE_ACCOUNT:database/DATABASE_NAME",
    "arn:aws:glue:REGION:SOURCE_ACCOUNT:table/DATABASE_NAME/TABLE_NAME",
    "arn:aws:s3:::DATA_LAKE_BUCKET",
    "arn:aws:s3:::DATA_LAKE_BUCKET/*"
  ]
}
```

---

## Build and deploy

### Build the Docker image

```bash
docker build -t iceberg-oracle-egress:latest .
```

### Push to ECR

```bash
aws ecr get-login-password | docker login --username AWS --password-stdin ACCOUNT.dkr.ecr.REGION.amazonaws.com
docker tag iceberg-oracle-egress:latest ACCOUNT.dkr.ecr.REGION.amazonaws.com/iceberg-oracle-egress:latest
docker push ACCOUNT.dkr.ecr.REGION.amazonaws.com/iceberg-oracle-egress:latest
```

### ECS task definition (key settings)

```json
{
  "family": "iceberg-oracle-egress",
  "cpu": "2048",
  "memory": "8192",
  "requiresCompatibilities": ["FARGATE"],
  "networkMode": "awsvpc",
  "containerDefinitions": [{
    "name": "pipeline",
    "image": "ACCOUNT.dkr.ecr.REGION.amazonaws.com/iceberg-oracle-egress:latest",
    "environment": [
      { "name": "CONFIG_S3_URI", "value": "s3://my-bucket/pipelines/customer_orders.yaml" }
    ],
    "logConfiguration": {
      "logDriver": "awslogs",
      "options": {
        "awslogs-group": "/ecs/iceberg-oracle-egress",
        "awslogs-region": "us-east-1",
        "awslogs-stream-prefix": "ecs"
      }
    }
  }]
}
```

### EventBridge rule (schedule trigger)

Create one rule per pipeline config. Pass `CONFIG_S3_URI` as an ECS task override or bake it into the task definition.

---

## Run locally (for testing)

```bash
pip install -r requirements.txt

export CONFIG_S3_URI=s3://my-bucket/pipelines/customer_orders.yaml
export AWS_PROFILE=my-dev-profile
export AWS_REGION=us-east-1

python -m src.main
```

---

## Incremental extraction modes

| Mode | How it works | Best for |
|---|---|---|
| `full` | Reads entire table every run | Small tables; tables with deletes |
| `snapshot` | Iceberg incremental append scan — only files added since last successful snapshot | Append-only or insert-heavy tables |
| `column` | Filter: `incremental_column > last_watermark_value` | Tables with a reliable `updated_at` column; captures updates |

On the **first run** of any incremental mode, no watermark exists so the full table is loaded. The watermark is saved on clean completion.

---

## Failure recovery

When `checkpoint_s3_prefix` is set, the pipeline writes a checkpoint to S3 after every committed batch. If the ECS task is interrupted mid-run, the next execution resumes from the last committed batch using the same pinned Iceberg snapshot — guaranteeing identical batch ordering.

**S3 file layout:**
```
{checkpoint_s3_prefix}/
  {database}/
    {table}/
      in_progress.json   ← written during a run; cleared on success
      last_success.json  ← written on success; drives next incremental scan
```

---

## Known limitations (pre-production)

The following items are known gaps to address before production use at scale. See the design document for full details.

- STS credentials expire after 1 hour — credential refresh not yet implemented
- Oracle MERGE via DUAL is row-by-row — staging table (GTT) approach needed for performance
- Append mode has at-least-once delivery — duplicate rows possible if checkpoint write fails after Oracle commit
- Column watermark uses strict `>` — rows with identical boundary values can be missed
- No concurrent run protection — two simultaneous ECS tasks can conflict
- Oracle connection not refreshed on drop — long runs can fail on connection timeout
