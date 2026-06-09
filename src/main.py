"""
main.py
-------
Pipeline entrypoint.

Full execution flow
-------------------

  Fresh run, snapshot mode:
    1. Load config from S3.
    2. Load watermark → last_snapshot_id (or None on first-ever run).
    3. Assume cross-account IAM role.
    4. Get current snapshot_id (= to_snapshot_id).
    5. Write initial checkpoint (batch=-1, from_snapshot=last_snapshot_id).
    6. Scan Iceberg from last_snapshot_id → current snapshot (delta only).
    7. Per batch: write → Oracle commit → update checkpoint.
    8. On success: save new watermark (last_snapshot=current), clear checkpoint.

  Fresh run, column mode:
    Same as snapshot but uses last_column_value from watermark as a row filter
    instead of a snapshot range. Tracks running max across batches; saves new
    max as watermark on success.

  Fresh run, full mode:
    No watermark read/write. Full table scan every run.

  Resumed run (checkpoint found, any mode):
    Reads from_snapshot_id and to_snapshot_id from checkpoint to reconstruct
    the exact same scan range. Skips batches already committed.

Environment variables:
  CONFIG_S3_URI   (required) — s3://bucket/path/to/config.yaml
"""

from __future__ import annotations

import logging
import os
import sys
import time
from datetime import datetime, timezone

import structlog

from .auth import assume_role
from .checkpoint import Checkpoint, clear_checkpoint, load_checkpoint, save_checkpoint
from .config import load_config_from_s3
from .metrics import RunMetrics, emit_metrics, timed_run
from .reader import IncrementalTracker, get_current_snapshot_id, read_table_batches
from .watermark import load_watermark, save_watermark
from .writer import OracleWriter


# ---------------------------------------------------------------------------
# Logging setup
# ---------------------------------------------------------------------------

def _configure_logging(log_level: str) -> None:
    logging.basicConfig(
        stream=sys.stdout,
        level=getattr(logging, log_level, logging.INFO),
        format="%(message)s",
    )
    structlog.configure(
        processors=[
            structlog.stdlib.filter_by_level,
            structlog.stdlib.add_logger_name,
            structlog.stdlib.add_log_level,
            structlog.processors.TimeStamper(fmt="iso"),
            structlog.processors.StackInfoRenderer(),
            structlog.processors.format_exc_info,
            structlog.processors.JSONRenderer(),
        ],
        wrapper_class=structlog.stdlib.BoundLogger,
        context_class=dict,
        logger_factory=structlog.stdlib.LoggerFactory(),
    )


# ---------------------------------------------------------------------------
# Retry helper
# ---------------------------------------------------------------------------

def _with_retries(fn, max_retries: int, backoff_seconds: int):
    last_exc: Exception | None = None
    for attempt in range(1, max_retries + 2):
        try:
            return fn()
        except Exception as exc:
            last_exc = exc
            if attempt <= max_retries:
                logging.warning(
                    "Attempt %d/%d failed: %s — retrying in %ds",
                    attempt, max_retries + 1, exc, backoff_seconds,
                )
                time.sleep(backoff_seconds)
            else:
                logging.error("All %d attempts exhausted.", max_retries + 1)
    raise last_exc  # type: ignore[misc]


# ---------------------------------------------------------------------------
# Checkpoint helpers
# ---------------------------------------------------------------------------

def _checkpoint_enabled(config) -> bool:
    return bool(config.execution.checkpoint_s3_prefix)


def _save(config, *, pipeline, snapshot_id, from_snapshot_id, batch_index,
          rows_written, truncated, started_at) -> None:
    save_checkpoint(
        config.execution.checkpoint_s3_prefix,
        config.source.database,
        config.source.table,
        pipeline=pipeline,
        iceberg_snapshot_id=snapshot_id,
        from_snapshot_id=from_snapshot_id,
        last_committed_batch_index=batch_index,
        rows_written=rows_written,
        truncated=truncated,
        started_at=started_at,
    )


# ---------------------------------------------------------------------------
# Core pipeline
# ---------------------------------------------------------------------------

def run_pipeline() -> RunMetrics:
    # --- Config ---
    config = load_config_from_s3()
    _configure_logging(config.observability.log_level)

    logger = logging.getLogger(__name__)
    pipeline_name = f"{config.source.database}.{config.source.table}"
    incremental_mode = config.source.incremental_mode

    logger.info(
        "Starting pipeline: %s  mode=%s  (config version %s)",
        config.description or pipeline_name,
        incremental_mode,
        config.version,
    )

    metrics = RunMetrics(pipeline_name=pipeline_name)

    with timed_run(metrics):

        # --- Load checkpoint (resume path) ---
        existing_checkpoint: Checkpoint | None = None
        if _checkpoint_enabled(config):
            existing_checkpoint = load_checkpoint(
                config.execution.checkpoint_s3_prefix,  # type: ignore[arg-type]
                config.source.database,
                config.source.table,
            )

        # --- Auth ---
        creds = _with_retries(
            lambda: assume_role(
                role_arn=config.source.assume_role_arn,
                region=config.source.region,
            ),
            max_retries=config.execution.max_retries,
            backoff_seconds=config.execution.retry_backoff_seconds,
        )

        # --- Determine scan range and resume position ---
        if existing_checkpoint:
            # ── Resumed run ──
            snapshot_id = existing_checkpoint.iceberg_snapshot_id
            from_snapshot_id = existing_checkpoint.from_snapshot_id
            resume_from_batch = existing_checkpoint.last_committed_batch_index + 1
            already_truncated = existing_checkpoint.truncated
            started_at = existing_checkpoint.started_at
            metrics.rows_written = existing_checkpoint.rows_written

            # Recover last_column_value for column mode from the watermark
            # (checkpoint doesn't store it; watermark is the source of truth)
            last_column_value: str | None = None
            if incremental_mode == "column" and _checkpoint_enabled(config):
                wm = load_watermark(
                    config.execution.checkpoint_s3_prefix,  # type: ignore[arg-type]
                    config.source.database,
                    config.source.table,
                )
                last_column_value = wm.last_column_value if wm else None

            logger.info(
                "Resuming: batch=%d  to_snapshot=%d  from_snapshot=%s",
                resume_from_batch, snapshot_id, from_snapshot_id,
            )

        else:
            # ── Fresh run ──
            resume_from_batch = 0
            already_truncated = False
            started_at = datetime.now(timezone.utc).isoformat()
            from_snapshot_id = None
            last_column_value = None

            # Load watermark to determine what was processed last time
            if incremental_mode != "full" and _checkpoint_enabled(config):
                wm = load_watermark(
                    config.execution.checkpoint_s3_prefix,  # type: ignore[arg-type]
                    config.source.database,
                    config.source.table,
                )
                if wm:
                    if incremental_mode == "snapshot":
                        from_snapshot_id = wm.last_snapshot_id
                        logger.info(
                            "Incremental snapshot scan: files added since snapshot %d",
                            from_snapshot_id,
                        )
                    elif incremental_mode == "column":
                        last_column_value = wm.last_column_value
                        logger.info(
                            "Incremental column scan: %s > '%s'",
                            config.source.incremental_column,
                            last_column_value,
                        )
                else:
                    logger.info(
                        "No watermark found — performing full load for first incremental run."
                    )

            # Pin the to_snapshot_id before writing anything
            snapshot_id = _with_retries(
                lambda: get_current_snapshot_id(config.source, creds),
                max_retries=config.execution.max_retries,
                backoff_seconds=config.execution.retry_backoff_seconds,
            )

            # Write initial checkpoint (nothing committed yet)
            if _checkpoint_enabled(config):
                _save(
                    config,
                    pipeline=pipeline_name,
                    snapshot_id=snapshot_id,
                    from_snapshot_id=from_snapshot_id,
                    batch_index=-1,
                    rows_written=0,
                    truncated=False,
                    started_at=started_at,
                )

        # --- Stream read → write ---
        # IncrementalTracker accumulates the max column value across all batches;
        # for snapshot/full modes it is a no-op.
        tracker = IncrementalTracker(
            column=config.source.incremental_column or "",
            seed_value=last_column_value,
        )

        with OracleWriter(config.target, already_truncated=already_truncated) as writer:
            batch_gen = read_table_batches(
                source=config.source,
                creds=creds,
                chunk_size=config.execution.chunk_size,
                snapshot_id=snapshot_id,
                from_snapshot_id=from_snapshot_id,
                last_column_value=last_column_value,
            )

            for batch_index, (batch, batch_tracker) in enumerate(batch_gen):
                metrics.rows_read += batch.num_rows

                # Update the shared tracker with values from this batch
                tracker = batch_tracker

                # Skip already-committed batches on a resumed run
                if batch_index < resume_from_batch:
                    logger.debug(
                        "Skipping batch %d — already committed in prior run.", batch_index
                    )
                    continue

                def _write(b=batch):
                    return writer.write_batch(b)

                try:
                    written = _with_retries(
                        _write,
                        max_retries=config.execution.max_retries,
                        backoff_seconds=config.execution.retry_backoff_seconds,
                    )
                except Exception as exc:
                    metrics.rows_failed += batch.num_rows
                    logger.error("Batch %d failed after retries: %s", batch_index, exc)
                    raise

                metrics.rows_written += written

                # Persist checkpoint after every successful commit
                if _checkpoint_enabled(config):
                    _save(
                        config,
                        pipeline=pipeline_name,
                        snapshot_id=snapshot_id,
                        from_snapshot_id=from_snapshot_id,
                        batch_index=batch_index,
                        rows_written=metrics.rows_written,
                        truncated=writer.truncated,
                        started_at=started_at,
                    )

        # --- On success: save watermark, clear checkpoint ---
        if incremental_mode != "full" and _checkpoint_enabled(config):
            save_watermark(
                config.execution.checkpoint_s3_prefix,  # type: ignore[arg-type]
                config.source.database,
                config.source.table,
                pipeline=pipeline_name,
                mode=incremental_mode,
                last_snapshot_id=snapshot_id,
                last_column_value=tracker.new_watermark,
            )

        if _checkpoint_enabled(config):
            clear_checkpoint(
                config.execution.checkpoint_s3_prefix,  # type: ignore[arg-type]
                config.source.database,
                config.source.table,
            )

    logger.info(
        "Pipeline complete. rows_read=%d  rows_written=%d  rows_failed=%d  duration=%.1fs",
        metrics.rows_read,
        metrics.rows_written,
        metrics.rows_failed,
        metrics.duration_seconds,
    )

    emit_metrics(
        metrics=metrics,
        namespace=config.observability.metrics_namespace,
        region=config.source.region,
        enabled=config.observability.emit_metrics,
    )

    return metrics


# ---------------------------------------------------------------------------
# Entrypoint
# ---------------------------------------------------------------------------

def main() -> None:
    try:
        metrics = run_pipeline()
        sys.exit(0 if metrics.success else 1)
    except Exception as exc:
        logging.getLogger(__name__).exception("Unhandled exception in pipeline: %s", exc)
        sys.exit(1)


if __name__ == "__main__":
    main()
