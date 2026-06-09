"""
reader.py
---------
Reads an Iceberg table via the Glue Data Catalog and yields PyArrow RecordBatches.

Supports three extraction modes (set via source.incremental_mode in config):

  full
    Reads the entire table at the current (or pinned) snapshot.
    Safe for any table; used on first run of snapshot/column modes too.

  snapshot
    Incremental append scan: reads only data files added between
    from_snapshot_id (exclusive) and snapshot_id (inclusive).
    Requires PyIceberg >= 0.8.0.
    NOTE: captures INSERT and APPEND operations only. Row-level UPDATEs and
    DELETEs written via Iceberg merge-on-read are NOT reflected in the delta.
    Use "full" or "column" mode if the source table uses row-level mutations.

  column
    Applies the filter: {incremental_column} > '{last_column_value}'
    Captures updates (rows with a bumped timestamp) but not hard deletes.
    Also tracks the running max value of incremental_column across batches
    so the caller can persist a new watermark on success.
"""

from __future__ import annotations

import logging
from typing import Generator, List, Optional

import pyarrow as pa
import pyarrow.compute as pc
from pyiceberg.catalog import load_catalog
from pyiceberg.expressions import AlwaysTrue

from .auth import AssumedRoleCredentials
from .config import SourceConfig

logger = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# Catalog
# ---------------------------------------------------------------------------

def build_glue_catalog(creds: AssumedRoleCredentials, catalog_id: str, region: str):
    """Construct a PyIceberg GlueCatalog using assumed-role credentials."""
    catalog = load_catalog(
        "glue",
        **{
            "type": "glue",
            "glue.region": region,
            "glue.account-id": catalog_id,
            "glue.access-key-id": creds.access_key_id,
            "glue.secret-access-key": creds.secret_access_key,
            "glue.session-token": creds.session_token,
            "s3.access-key-id": creds.access_key_id,
            "s3.secret-access-key": creds.secret_access_key,
            "s3.session-token": creds.session_token,
            "s3.region": region,
        },
    )
    logger.info("Connected to Glue catalog %s in region %s", catalog_id, region)
    return catalog


# ---------------------------------------------------------------------------
# Snapshot helpers
# ---------------------------------------------------------------------------

def get_current_snapshot_id(
    source: SourceConfig,
    creds: AssumedRoleCredentials,
) -> int:
    """
    Return the snapshot_id of the current (latest) snapshot for the configured table.

    Called at the start of a fresh run to pin the scan endpoint before any writes
    begin, so new commits to the source table during a long run don't shift
    batch boundaries.

    Raises:
        ValueError: if the table has no snapshots (empty / never written to).
    """
    catalog = build_glue_catalog(
        creds,
        catalog_id=source.glue_catalog_id,  # type: ignore[arg-type]
        region=source.region,
    )
    table = catalog.load_table(f"{source.database}.{source.table}")
    snapshot = table.current_snapshot()
    if snapshot is None:
        raise ValueError(
            f"Table {source.database}.{source.table} has no current snapshot — "
            "it may be empty or have never been written to."
        )
    logger.info(
        "Pinned Iceberg snapshot: %s.%s  snapshot_id=%d",
        source.database,
        source.table,
        snapshot.snapshot_id,
    )
    return snapshot.snapshot_id


# ---------------------------------------------------------------------------
# Batch reader
# ---------------------------------------------------------------------------

class IncrementalTracker:
    """
    Tracks the running maximum of a column across batches for column-mode watermarking.

    Values are compared as strings, which works correctly for ISO-8601 timestamps
    and integer IDs stored as strings. For other types, subclass and override compare().
    """

    def __init__(self, column: str, seed_value: Optional[str] = None) -> None:
        self.column = column
        self.max_value: Optional[str] = seed_value

    def update(self, batch: pa.RecordBatch) -> None:
        """Update the running max from a new batch."""
        if self.column not in batch.schema.names:
            logger.warning(
                "incremental_column %r not found in batch schema %s — "
                "watermark will not advance.",
                self.column,
                batch.schema.names,
            )
            return
        col = batch.column(self.column)
        col_strings = col.cast(pa.string())
        batch_max = pc.max(col_strings).as_py()
        if batch_max is not None:
            if self.max_value is None or batch_max > self.max_value:
                self.max_value = batch_max

    @property
    def new_watermark(self) -> Optional[str]:
        return self.max_value


def read_table_batches(
    source: SourceConfig,
    creds: AssumedRoleCredentials,
    chunk_size: int = 100_000,
    snapshot_id: Optional[int] = None,
    from_snapshot_id: Optional[int] = None,
    last_column_value: Optional[str] = None,
) -> Generator[tuple[pa.RecordBatch, IncrementalTracker], None, None]:
    """
    Yield (RecordBatch, tracker) tuples from the configured Iceberg table.

    Args:
        source:             Validated SourceConfig.
        creds:              Assumed-role credentials for Glue + S3 access.
        chunk_size:         Target number of rows per yielded batch.
        snapshot_id:        Pin the scan to this snapshot (to_snapshot_id).
                            Defaults to the current snapshot.
        from_snapshot_id:   Start of incremental scan range (exclusive).
                            Used in snapshot mode. None = full table scan.
        last_column_value:  Previous high-watermark value for column mode.
                            Adds a filter {incremental_column} > '{last_column_value}'.
                            None = no column filter (reads all rows).

    Yields:
        (RecordBatch, IncrementalTracker) — the tracker accumulates the running
        max of incremental_column across all yielded batches; inspect
        tracker.new_watermark after the loop for the value to persist.
    """
    catalog = build_glue_catalog(
        creds,
        catalog_id=source.glue_catalog_id,  # type: ignore[arg-type]
        region=source.region,
    )

    table = catalog.load_table(f"{source.database}.{source.table}")
    effective_snapshot_id = snapshot_id or (
        table.current_snapshot().snapshot_id if table.current_snapshot() else None
    )
    logger.info(
        "Loaded Iceberg table: %s.%s  mode=%s  from_snapshot=%s  to_snapshot=%s",
        source.database,
        source.table,
        source.incremental_mode,
        from_snapshot_id,
        effective_snapshot_id,
    )

    # --- Build row filter ---
    row_filter = _build_row_filter(
        static_filter=source.partition_filter,
        incremental_mode=source.incremental_mode,
        incremental_column=source.incremental_column,
        last_column_value=last_column_value,
    )

    # --- Build scan kwargs ---
    scan_kwargs: dict = {
        "row_filter": row_filter,
        "selected_fields": tuple(source.columns) if source.columns else ("*",),
        "case_sensitive": False,
    }

    if source.incremental_mode == "snapshot" and from_snapshot_id is not None:
        # Incremental append scan — only data files added since from_snapshot_id.
        # Requires PyIceberg >= 0.8.0.
        # from_snapshot_id is exclusive; snapshot_id (to) is inclusive.
        scan_kwargs["from_snapshot_id"] = from_snapshot_id
        if snapshot_id is not None:
            scan_kwargs["to_snapshot_id"] = snapshot_id
        logger.info(
            "Snapshot incremental scan: files added in snapshots (%d, %d]",
            from_snapshot_id,
            snapshot_id or -1,
        )
    elif snapshot_id is not None:
        # Point-in-time scan — full table as of this snapshot.
        scan_kwargs["snapshot_id"] = snapshot_id

    scan = table.scan(**scan_kwargs)

    # --- Incremental column tracker ---
    tracker = IncrementalTracker(
        column=source.incremental_column or "",
        seed_value=last_column_value,
    )

    total_rows = 0
    batch_count = 0

    for batch in scan.to_arrow_batch_reader(batch_size=chunk_size):
        total_rows += batch.num_rows
        batch_count += 1
        logger.debug(
            "Yielding batch %d: %d rows (cumulative: %d)",
            batch_count,
            batch.num_rows,
            total_rows,
        )
        if source.incremental_mode == "column" and source.incremental_column:
            tracker.update(batch)
        yield batch, tracker

    logger.info(
        "Read complete: %d rows in %d batches from %s.%s",
        total_rows,
        batch_count,
        source.database,
        source.table,
    )


# ---------------------------------------------------------------------------
# Filter builders
# ---------------------------------------------------------------------------

def _build_row_filter(
    static_filter: Optional[str],
    incremental_mode: str,
    incremental_column: Optional[str],
    last_column_value: Optional[str],
):
    """
    Combine a static partition filter with any incremental column filter.

    Returns a PyIceberg BooleanExpression (or AlwaysTrue if no filters apply).
    """
    from pyiceberg.expressions import And, GreaterThan

    expressions = []

    if static_filter:
        try:
            from pyiceberg.expressions.parser import parse_filter_expression  # type: ignore[import]
            expressions.append(parse_filter_expression(static_filter))
        except ImportError:
            logger.warning(
                "parse_filter_expression not available; using raw string filter: %r",
                static_filter,
            )
            # Older PyIceberg: pass the string directly — scan() will handle it
            return static_filter  # type: ignore[return-value]

    if incremental_mode == "column" and incremental_column and last_column_value is not None:
        expressions.append(GreaterThan(incremental_column, last_column_value))
        logger.info(
            "Column filter applied: %s > '%s'", incremental_column, last_column_value
        )

    if not expressions:
        return AlwaysTrue()
    if len(expressions) == 1:
        return expressions[0]
    return And(*expressions)
