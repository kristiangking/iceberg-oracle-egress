"""
watermark.py
------------
S3-backed watermark recording the state of the last *successful* pipeline run.

This is distinct from the in-progress checkpoint (checkpoint.py):
  - checkpoint  : written during a run; cleared on success; drives mid-run resume
  - watermark   : written on success; persists across runs; drives incremental extraction

S3 key pattern (same prefix as checkpoints, different filename):
  {checkpoint_s3_prefix}/{database}/{table}/last_success.json

Watermark contents vary by incremental mode:

  snapshot mode
  -------------
  {
    "pipeline": "domain_products_db.customer_orders",
    "mode": "snapshot",
    "last_snapshot_id": 8473628194756,
    "last_column_value": null,
    "completed_at": "2026-06-08T02:04:31Z"
  }

  The next run passes last_snapshot_id as from_snapshot_id to PyIceberg's
  incremental scan, reading only the data files added since that snapshot.

  column mode
  -----------
  {
    "pipeline": "domain_products_db.customer_orders",
    "mode": "column",
    "last_snapshot_id": 8473628194756,
    "last_column_value": "2026-06-07T23:59:59.999000",
    "completed_at": "2026-06-08T02:04:31Z"
  }

  The next run applies the filter: {incremental_column} > '{last_column_value}'
  last_snapshot_id is stored for reference / audit but not used for filtering.

  full mode
  ---------
  No watermark is written — every run reads the full table.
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

_WATERMARK_FILENAME = "last_success.json"


# ---------------------------------------------------------------------------
# Data model
# ---------------------------------------------------------------------------

@dataclass
class Watermark:
    pipeline: str
    mode: str                               # "snapshot" | "column"
    last_snapshot_id: int                   # snapshot at end of last successful run
    last_column_value: Optional[str]        # max column value (column mode only)
    completed_at: str                       # ISO-8601 UTC timestamp

    def to_json(self) -> str:
        return json.dumps(asdict(self), indent=2)

    @classmethod
    def from_json(cls, raw: str) -> "Watermark":
        return cls(**json.loads(raw))


# ---------------------------------------------------------------------------
# S3 helpers
# ---------------------------------------------------------------------------

def _watermark_key(s3_prefix: str, database: str, table: str) -> tuple[str, str]:
    prefix = s3_prefix.rstrip("/")
    if not prefix.startswith("s3://"):
        raise ValueError(f"checkpoint_s3_prefix must be an s3:// URI, got: {prefix!r}")
    without_scheme = prefix[5:]
    bucket, _, key_prefix = without_scheme.partition("/")
    key = f"{key_prefix}/{database}/{table}/{_WATERMARK_FILENAME}".lstrip("/")
    return bucket, key


# ---------------------------------------------------------------------------
# Public API
# ---------------------------------------------------------------------------

def load_watermark(
    s3_prefix: str,
    database: str,
    table: str,
) -> Optional[Watermark]:
    """
    Load the last-success watermark from S3, or return None if this is the
    first run (no watermark exists yet).
    """
    bucket, key = _watermark_key(s3_prefix, database, table)
    s3 = boto3.client("s3")
    try:
        response = s3.get_object(Bucket=bucket, Key=key)
        raw = response["Body"].read().decode("utf-8")
        wm = Watermark.from_json(raw)
        logger.info(
            "Loaded watermark: pipeline=%s  mode=%s  last_snapshot_id=%s  "
            "last_column_value=%s  completed_at=%s",
            wm.pipeline,
            wm.mode,
            wm.last_snapshot_id,
            wm.last_column_value,
            wm.completed_at,
        )
        return wm
    except ClientError as exc:
        if exc.response["Error"]["Code"] in ("NoSuchKey", "404"):
            logger.info(
                "No watermark found for %s.%s — will perform a full load on first run.",
                database,
                table,
            )
            return None
        raise


def save_watermark(
    s3_prefix: str,
    database: str,
    table: str,
    *,
    pipeline: str,
    mode: str,
    last_snapshot_id: int,
    last_column_value: Optional[str] = None,
) -> None:
    """Write (or overwrite) the watermark after a successful run."""
    bucket, key = _watermark_key(s3_prefix, database, table)
    wm = Watermark(
        pipeline=pipeline,
        mode=mode,
        last_snapshot_id=last_snapshot_id,
        last_column_value=last_column_value,
        completed_at=datetime.now(timezone.utc).isoformat(),
    )
    s3 = boto3.client("s3")
    s3.put_object(
        Bucket=bucket,
        Key=key,
        Body=wm.to_json().encode("utf-8"),
        ContentType="application/json",
    )
    logger.info(
        "Watermark saved: snapshot_id=%d  column_value=%s  key=s3://%s/%s",
        last_snapshot_id,
        last_column_value,
        bucket,
        key,
    )
