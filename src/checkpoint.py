"""
checkpoint.py
-------------
S3-backed checkpoint for pipeline resume-on-failure.

A checkpoint file is written to S3 after every successfully committed batch.
On restart, the pipeline reads the checkpoint and:
  1. Pins the Iceberg scan to the same snapshot — guaranteeing identical batch
     boundaries and ordering as the original run.
  2. Skips the write step for any batch index already committed.
  3. For replace-mode runs, skips the TRUNCATE because it already happened.

Checkpoint S3 key pattern:
  {checkpoint_s3_prefix}/{database}/{table}/in_progress.json

  e.g. s3://my-bucket/checkpoints/domain_products_db/customer_orders/in_progress.json

The file is deleted on clean pipeline completion. If it exists when a new run
starts, the run treats itself as a resumption of the previous failed attempt.

NOTE: Skipped batches still incur an Iceberg / S3 read — PyIceberg doesn't
expose a file-level skip API. The benefit is avoiding redundant Oracle MERGE
operations and guaranteeing no data is double-written in append mode.
"""

from __future__ import annotations

import json
import logging
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from typing import Optional

import boto3
from botocore.exceptions import ClientError

logger = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# Data model
# ---------------------------------------------------------------------------

@dataclass
class Checkpoint:
    pipeline: str                           # "{database}.{table}"
    iceberg_snapshot_id: int                # to_snapshot_id — the pinned end of this run's scan
    from_snapshot_id: Optional[int]         # start of incremental scan range (None = full load)
    last_committed_batch_index: int         # highest batch index written + committed
    rows_written: int                       # cumulative rows committed so far
    truncated: bool                         # True once TRUNCATE has been executed (replace mode)
    started_at: str                         # ISO-8601 UTC timestamp of run start
    updated_at: str                         # ISO-8601 UTC timestamp of last checkpoint write

    def to_json(self) -> str:
        return json.dumps(asdict(self), indent=2)

    @classmethod
    def from_json(cls, raw: str) -> "Checkpoint":
        return cls(**json.loads(raw))


# ---------------------------------------------------------------------------
# S3 helpers
# ---------------------------------------------------------------------------

def _checkpoint_key(s3_prefix: str, database: str, table: str) -> tuple[str, str]:
    """Return (bucket, key) for the checkpoint file."""
    prefix = s3_prefix.rstrip("/")
    if not prefix.startswith("s3://"):
        raise ValueError(f"checkpoint_s3_prefix must be an s3:// URI, got: {prefix!r}")
    without_scheme = prefix[5:]
    bucket, _, key_prefix = without_scheme.partition("/")
    key = f"{key_prefix}/{database}/{table}/in_progress.json".lstrip("/")
    return bucket, key


# ---------------------------------------------------------------------------
# Public API
# ---------------------------------------------------------------------------

def load_checkpoint(
    s3_prefix: str,
    database: str,
    table: str,
) -> Optional[Checkpoint]:
    """
    Load an existing checkpoint from S3, or return None if none exists.

    A missing object is treated as "no checkpoint" (clean start).
    Any other S3 error is re-raised.
    """
    bucket, key = _checkpoint_key(s3_prefix, database, table)
    s3 = boto3.client("s3")
    try:
        response = s3.get_object(Bucket=bucket, Key=key)
        raw = response["Body"].read().decode("utf-8")
        cp = Checkpoint.from_json(raw)
        logger.info(
            "Resuming from checkpoint: pipeline=%s  from_snapshot=%s  to_snapshot=%d  "
            "last_committed_batch=%d  rows_written=%d  started_at=%s",
            cp.pipeline,
            cp.from_snapshot_id,
            cp.iceberg_snapshot_id,
            cp.last_committed_batch_index,
            cp.rows_written,
            cp.started_at,
        )
        return cp
    except ClientError as exc:
        if exc.response["Error"]["Code"] in ("NoSuchKey", "404"):
            logger.info("No checkpoint found — starting fresh run.")
            return None
        raise


def save_checkpoint(
    s3_prefix: str,
    database: str,
    table: str,
    *,
    pipeline: str,
    iceberg_snapshot_id: int,
    from_snapshot_id: Optional[int],
    last_committed_batch_index: int,
    rows_written: int,
    truncated: bool,
    started_at: str,
) -> None:
    """Write (or overwrite) the checkpoint file in S3."""
    bucket, key = _checkpoint_key(s3_prefix, database, table)
    cp = Checkpoint(
        pipeline=pipeline,
        iceberg_snapshot_id=iceberg_snapshot_id,
        from_snapshot_id=from_snapshot_id,
        last_committed_batch_index=last_committed_batch_index,
        rows_written=rows_written,
        truncated=truncated,
        started_at=started_at,
        updated_at=datetime.now(timezone.utc).isoformat(),
    )
    s3 = boto3.client("s3")
    s3.put_object(
        Bucket=bucket,
        Key=key,
        Body=cp.to_json().encode("utf-8"),
        ContentType="application/json",
    )
    logger.debug(
        "Checkpoint saved: batch=%d  rows=%d  key=s3://%s/%s",
        last_committed_batch_index,
        rows_written,
        bucket,
        key,
    )


def clear_checkpoint(s3_prefix: str, database: str, table: str) -> None:
    """
    Delete the checkpoint file after a successful run.

    A missing object is silently ignored — idempotent.
    """
    bucket, key = _checkpoint_key(s3_prefix, database, table)
    s3 = boto3.client("s3")
    try:
        s3.delete_object(Bucket=bucket, Key=key)
        logger.info("Checkpoint cleared: s3://%s/%s", bucket, key)
    except ClientError as exc:
        if exc.response["Error"]["Code"] in ("NoSuchKey", "404"):
            return
        raise
