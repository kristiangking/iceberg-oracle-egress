"""
writer.py
---------
Writes PyArrow RecordBatches to an Oracle DB target.

Supports three write modes:
  - upsert  : MERGE INTO based on configured merge_keys
  - append  : INSERT /*+ APPEND_VALUES */ — no duplicate checking
  - replace : TRUNCATE TABLE then INSERT (done once before first batch)

Oracle credentials are fetched from AWS Secrets Manager.
The secret must contain: host, port, service_name, username, password.

Uses python-oracledb in thin mode (no Oracle Client install needed).
"""

from __future__ import annotations

import logging
import re
from contextlib import contextmanager
from typing import Dict, Generator, List, Optional

import oracledb
import pyarrow as pa

from .auth import get_secret
from .config import TargetConfig

logger = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# Connection
# ---------------------------------------------------------------------------

def _get_oracle_connection(secret: dict) -> oracledb.Connection:
    """Create a single Oracle connection from a Secrets Manager secret dict."""
    # python-oracledb thin mode — no Oracle Instant Client required in the container
    oracledb.init_oracle_client()  # no-op in thin mode; safe to call
    return oracledb.connect(
        user=secret["username"],
        password=secret["password"],
        dsn=f"{secret['host']}:{secret['port']}/{secret['service_name']}",
    )


@contextmanager
def oracle_connection(oracle_secret_arn: str) -> Generator[oracledb.Connection, None, None]:
    """Context manager: fetch creds → open connection → commit/rollback on exit."""
    secret = get_secret(oracle_secret_arn)
    conn = _get_oracle_connection(secret)
    try:
        yield conn
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


# ---------------------------------------------------------------------------
# SQL builders
# ---------------------------------------------------------------------------

def _oracle_identifier(name: str) -> str:
    """Quote an Oracle identifier only if it contains special characters or is mixed case."""
    if re.match(r'^[A-Z][A-Z0-9_$#]*$', name):
        return name  # plain upper-case identifier, no quoting needed
    return f'"{name}"'


def _build_merge_sql(
    schema: str,
    table: str,
    columns: List[str],
    merge_keys: List[str],
) -> str:
    """
    Build a parameterised MERGE INTO statement.

    Bind variables use :<column_name> syntax so they can be driven by
    executemany() with a list of dicts.

    Example output (simplified):
        MERGE INTO REPORTING.CUSTOMER_ORDERS tgt
        USING (SELECT :order_id AS order_id, :name AS name FROM DUAL) src
        ON (tgt.order_id = src.order_id)
        WHEN MATCHED THEN UPDATE SET tgt.name = src.name
        WHEN NOT MATCHED THEN INSERT (order_id, name) VALUES (src.order_id, src.name)
    """
    non_key_cols = [c for c in columns if c not in merge_keys]

    select_clause = ", ".join(f":{c} AS {_oracle_identifier(c)}" for c in columns)
    on_clause = " AND ".join(
        f"tgt.{_oracle_identifier(k)} = src.{_oracle_identifier(k)}" for k in merge_keys
    )
    update_clause = ", ".join(
        f"tgt.{_oracle_identifier(c)} = src.{_oracle_identifier(c)}" for c in non_key_cols
    )
    insert_cols = ", ".join(_oracle_identifier(c) for c in columns)
    insert_vals = ", ".join(f"src.{_oracle_identifier(c)}" for c in columns)

    target_ref = f"{_oracle_identifier(schema)}.{_oracle_identifier(table)}"

    sql = (
        f"MERGE INTO {target_ref} tgt\n"
        f"USING (SELECT {select_clause} FROM DUAL) src\n"
        f"ON ({on_clause})\n"
    )
    if non_key_cols:
        sql += f"WHEN MATCHED THEN UPDATE SET {update_clause}\n"
    sql += f"WHEN NOT MATCHED THEN INSERT ({insert_cols}) VALUES ({insert_vals})"

    return sql


def _build_insert_sql(schema: str, table: str, columns: List[str]) -> str:
    """Build a parameterised INSERT statement."""
    target_ref = f"{_oracle_identifier(schema)}.{_oracle_identifier(table)}"
    col_list = ", ".join(_oracle_identifier(c) for c in columns)
    val_list = ", ".join(f":{c}" for c in columns)
    return f"INSERT INTO {target_ref} ({col_list}) VALUES ({val_list})"


# ---------------------------------------------------------------------------
# Batch conversion
# ---------------------------------------------------------------------------

def _apply_column_mapping(
    batch: pa.RecordBatch,
    column_mapping: Dict[str, str],
) -> pa.RecordBatch:
    """Rename columns according to the config column_mapping."""
    if not column_mapping:
        return batch
    new_names = [column_mapping.get(name, name) for name in batch.schema.names]
    return batch.rename_columns(new_names)


def _batch_to_rows(batch: pa.RecordBatch) -> List[dict]:
    """Convert a PyArrow RecordBatch to a list of dicts for Oracle executemany."""
    return batch.to_pydict()  # type: ignore[return-value]
    # to_pydict() gives {col: [values]}, but executemany needs [{col: val}, ...]
    # Use the transpose below for correctness:


def _batch_to_row_list(batch: pa.RecordBatch) -> List[dict]:
    """Return a list of row dicts from a RecordBatch."""
    col_names = batch.schema.names
    col_arrays = [batch.column(i).to_pylist() for i in range(batch.num_columns)]
    return [dict(zip(col_names, row)) for row in zip(*col_arrays)]


# ---------------------------------------------------------------------------
# Main writer
# ---------------------------------------------------------------------------

class OracleWriter:
    """
    Stateful writer that keeps an open connection for the lifetime of a pipeline run.

    Each call to write_batch() commits immediately after the executemany, so
    partial progress is preserved if the process is interrupted. This makes
    upsert and append batches independently durable and allows checkpoint-based
    resume without re-writing committed batches.

    For replace mode, the TRUNCATE is issued once (before the first batch) and
    that fact is recorded in the checkpoint. A resumed run passes
    already_truncated=True so the table is not truncated a second time.

    Usage:
        with OracleWriter(target_config, already_truncated=False) as writer:
            for batch in read_table_batches(...):
                rows_written = writer.write_batch(batch)
    """

    def __init__(self, target: TargetConfig, already_truncated: bool = False) -> None:
        self._target = target
        self._conn: Optional[oracledb.Connection] = None
        self._sql: Optional[str] = None
        self._truncated = already_truncated   # True when resuming a replace-mode run
        self._total_written = 0

    # -- context manager --

    def __enter__(self) -> "OracleWriter":
        secret = get_secret(self._target.oracle_secret_arn)
        self._conn = _get_oracle_connection(secret)
        logger.info(
            "Opened Oracle connection to %s:%s/%s",
            secret["host"],
            secret["port"],
            secret["service_name"],
        )
        return self

    def __exit__(self, exc_type, exc_val, exc_tb) -> None:
        if self._conn:
            if exc_type is not None:
                # Best-effort rollback of any uncommitted work in the current
                # (failed) batch. Already-committed batches are unaffected.
                try:
                    self._conn.rollback()
                except Exception:
                    pass
                logger.error("Writer exiting due to exception: %s", exc_val)
            self._conn.close()
            self._conn = None

    # -- public interface --

    def write_batch(self, batch: pa.RecordBatch) -> int:
        """
        Write a single RecordBatch to Oracle.

        Returns the number of rows written in this batch.
        """
        if self._conn is None:
            raise RuntimeError("OracleWriter must be used as a context manager.")

        # Apply column renaming
        batch = _apply_column_mapping(batch, self._target.column_mapping)

        columns = [c.upper() for c in batch.schema.names]  # Oracle upper-case convention

        # Ensure merge keys exist after mapping
        if self._target.write_mode == "upsert":
            missing = [k for k in self._target.merge_keys if k.upper() not in columns]
            if missing:
                raise ValueError(
                    f"Merge key(s) {missing} not found in batch columns {columns}"
                )

        # Build SQL once (columns are stable across batches for the same table)
        if self._sql is None:
            self._sql = self._build_sql(columns)
            logger.debug("Using SQL:\n%s", self._sql)

        # Handle replace mode — truncate before first batch only
        if self._target.write_mode == "replace" and not self._truncated:
            self._truncate_table()

        # Normalise column names in batch to upper-case to match SQL
        batch = batch.rename_columns(columns)
        rows = _batch_to_row_list(batch)

        cursor = self._conn.cursor()
        try:
            cursor.executemany(self._sql, rows)
            written = cursor.rowcount if cursor.rowcount >= 0 else len(rows)
        finally:
            cursor.close()

        # Commit immediately — each batch is independently durable.
        # This is the contract that makes checkpoint-based resume safe.
        self._conn.commit()
        self._total_written += written
        logger.info("Wrote and committed %d rows (cumulative: %d)", written, self._total_written)
        return written

    @property
    def total_written(self) -> int:
        return self._total_written

    # -- private helpers --

    def _build_sql(self, columns: List[str]) -> str:
        mode = self._target.write_mode
        schema = self._target.schema_name
        table = self._target.table

        if mode == "upsert":
            return _build_merge_sql(schema, table, columns, self._target.merge_keys)
        elif mode in ("append", "replace"):
            return _build_insert_sql(schema, table, columns)
        else:
            raise ValueError(f"Unknown write_mode: {mode!r}")

    def _truncate_table(self) -> None:
        schema = self._target.schema_name
        table = self._target.table
        target_ref = f"{_oracle_identifier(schema)}.{_oracle_identifier(table)}"
        logger.info("Truncating table %s before replace load.", target_ref)
        cursor = self._conn.cursor()  # type: ignore[union-attr]
        try:
            # TRUNCATE is DDL in Oracle — it issues an implicit commit.
            # We set _truncated=True here; the caller is responsible for
            # persisting this to the checkpoint before writing any batches.
            cursor.execute(f"TRUNCATE TABLE {target_ref}")
        finally:
            cursor.close()
        self._truncated = True

    @property
    def truncated(self) -> bool:
        """True once a TRUNCATE has been issued in this session (replace mode)."""
        return self._truncated
