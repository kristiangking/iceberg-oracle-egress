"""
metrics.py
----------
Emits custom CloudWatch metrics for each pipeline run.

Metrics published (all under the configured namespace):
  - rows_read          : total rows read from Iceberg
  - rows_written       : total rows successfully written to Oracle
  - rows_failed        : rows that could not be written (error batches)
  - duration_seconds   : wall-clock time for the full pipeline run
  - run_success        : 1 = success, 0 = failure (useful for alarms)
"""

from __future__ import annotations

import logging
import time
from contextlib import contextmanager
from dataclasses import dataclass, field
from typing import Generator, Optional

import boto3

logger = logging.getLogger(__name__)


@dataclass
class RunMetrics:
    rows_read: int = 0
    rows_written: int = 0
    rows_failed: int = 0
    duration_seconds: float = 0.0
    success: bool = False
    pipeline_name: str = "unknown"    # set to config source.database.table


@contextmanager
def timed_run(metrics: RunMetrics) -> Generator[None, None, None]:
    """Context manager that records wall-clock duration into a RunMetrics instance."""
    start = time.monotonic()
    try:
        yield
        metrics.success = True
    finally:
        metrics.duration_seconds = time.monotonic() - start


def emit_metrics(
    metrics: RunMetrics,
    namespace: str,
    region: str,
    enabled: bool = True,
) -> None:
    """
    Publish RunMetrics to CloudWatch as custom metrics.

    Args:
        metrics:   Populated RunMetrics from a completed run.
        namespace: CloudWatch metrics namespace (e.g. "IcebergOracleEgress").
        region:    AWS region for CloudWatch.
        enabled:   No-op if False — lets callers respect observability.emit_metrics.
    """
    if not enabled:
        logger.debug("CloudWatch metrics disabled — skipping emit.")
        return

    client = boto3.client("cloudwatch", region_name=region)

    dimensions = [{"Name": "Pipeline", "Value": metrics.pipeline_name}]

    metric_data = [
        {
            "MetricName": "rows_read",
            "Value": float(metrics.rows_read),
            "Unit": "Count",
            "Dimensions": dimensions,
        },
        {
            "MetricName": "rows_written",
            "Value": float(metrics.rows_written),
            "Unit": "Count",
            "Dimensions": dimensions,
        },
        {
            "MetricName": "rows_failed",
            "Value": float(metrics.rows_failed),
            "Unit": "Count",
            "Dimensions": dimensions,
        },
        {
            "MetricName": "duration_seconds",
            "Value": metrics.duration_seconds,
            "Unit": "Seconds",
            "Dimensions": dimensions,
        },
        {
            "MetricName": "run_success",
            "Value": 1.0 if metrics.success else 0.0,
            "Unit": "Count",
            "Dimensions": dimensions,
        },
    ]

    try:
        client.put_metric_data(Namespace=namespace, MetricData=metric_data)
        logger.info(
            "Published CloudWatch metrics to namespace=%s  pipeline=%s",
            namespace,
            metrics.pipeline_name,
        )
    except Exception as exc:
        # Metric emission failure must never kill the pipeline.
        logger.warning("Failed to emit CloudWatch metrics: %s", exc)
