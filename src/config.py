"""
config.py
---------
Loads and validates the pipeline YAML configuration from S3.

The S3 path is supplied via the environment variable CONFIG_S3_URI, e.g.:
    s3://my-config-bucket/pipelines/customer_orders.yaml
"""

from __future__ import annotations

import os
from typing import Dict, List, Literal, Optional

import boto3
import yaml
from pydantic import BaseModel, Field, field_validator, model_validator


# ---------------------------------------------------------------------------
# Sub-models
# ---------------------------------------------------------------------------

class SourceConfig(BaseModel):
    aws_account_id: str
    region: str
    assume_role_arn: str
    glue_catalog_id: Optional[str] = None          # defaults to aws_account_id
    database: str
    table: str
    columns: List[str] = Field(default_factory=list)
    partition_filter: Optional[str] = None

    # Incremental extraction mode.
    #
    #   full     — read the entire table every run (default, safe for any table)
    #   snapshot — use Iceberg's incremental append scan between the last successful
    #              snapshot and the current one. Reads only data files added since
    #              the last run. Requires PyIceberg >= 0.8.0. Does NOT capture
    #              row-level updates or deletes; use "full" or "column" for those.
    #   column   — apply a filter {incremental_column} > {last_value} where
    #              last_value is the max observed in the previous run. Requires
    #              a reliable, monotonically increasing column (e.g. updated_at).
    #              Captures updates but not hard deletes.
    #
    # For snapshot and column modes, checkpoint_s3_prefix must also be set in
    # the execution section (the watermark file is stored in the same S3 prefix).
    incremental_mode: Literal["full", "snapshot", "column"] = "full"

    # Required when incremental_mode = "column". The name of the source column
    # used as the high-watermark (must be comparable as a string, e.g. ISO-8601).
    incremental_column: Optional[str] = None

    @model_validator(mode="after")
    def default_catalog_id(self) -> "SourceConfig":
        if self.glue_catalog_id is None:
            self.glue_catalog_id = self.aws_account_id
        return self

    @model_validator(mode="after")
    def validate_incremental(self) -> "SourceConfig":
        if self.incremental_mode == "column" and not self.incremental_column:
            raise ValueError(
                "source.incremental_column is required when incremental_mode = 'column'"
            )
        return self


class ScheduleConfig(BaseModel):
    cron: str


class TriggerConfig(BaseModel):
    type: Literal["schedule"] = "schedule"
    schedule: Optional[ScheduleConfig] = None

    @model_validator(mode="after")
    def validate_schedule_present(self) -> "TriggerConfig":
        if self.type == "schedule" and self.schedule is None:
            raise ValueError("trigger.schedule is required when trigger.type = 'schedule'")
        return self


class TargetConfig(BaseModel):
    oracle_secret_arn: str
    schema_name: str = Field(alias="schema")
    table: str
    write_mode: Literal["upsert", "append", "replace"] = "upsert"
    merge_keys: List[str] = Field(default_factory=list)
    column_mapping: Dict[str, str] = Field(default_factory=dict)

    model_config = {"populate_by_name": True}

    @model_validator(mode="after")
    def validate_merge_keys(self) -> "TargetConfig":
        if self.write_mode == "upsert" and not self.merge_keys:
            raise ValueError("target.merge_keys must be specified when write_mode = 'upsert'")
        return self

    @field_validator("schema_name", "table", mode="before")
    @classmethod
    def upper_case(cls, v: str) -> str:
        """Oracle identifiers are upper-cased by convention."""
        return v.upper()


class ExecutionConfig(BaseModel):
    chunk_size: int = 100_000
    max_retries: int = 3
    retry_backoff_seconds: int = 30
    # Optional: S3 prefix for checkpoint files (e.g. "s3://my-bucket/checkpoints").
    # If omitted, checkpointing is disabled and a failed run must restart from batch 0.
    checkpoint_s3_prefix: Optional[str] = None


class ObservabilityConfig(BaseModel):
    log_level: Literal["DEBUG", "INFO", "WARNING", "ERROR"] = "INFO"
    cloudwatch_log_group: str = "/ecs/iceberg-oracle-egress"
    emit_metrics: bool = True
    metrics_namespace: str = "IcebergOracleEgress"


# ---------------------------------------------------------------------------
# Root model
# ---------------------------------------------------------------------------

class PipelineConfig(BaseModel):
    version: str = "1.0"
    description: Optional[str] = None
    source: SourceConfig
    trigger: TriggerConfig
    target: TargetConfig
    execution: ExecutionConfig = Field(default_factory=ExecutionConfig)
    observability: ObservabilityConfig = Field(default_factory=ObservabilityConfig)


# ---------------------------------------------------------------------------
# Loader
# ---------------------------------------------------------------------------

def load_config_from_s3(s3_uri: Optional[str] = None) -> PipelineConfig:
    """
    Fetch the YAML config file from S3 and return a validated PipelineConfig.

    Args:
        s3_uri: s3://bucket/key  — defaults to the CONFIG_S3_URI env var.

    Raises:
        ValueError: if CONFIG_S3_URI is not set and no uri is provided.
        pydantic.ValidationError: if the YAML doesn't match the schema.
    """
    uri = s3_uri or os.environ.get("CONFIG_S3_URI")
    if not uri:
        raise ValueError(
            "Config S3 URI not provided. "
            "Set the CONFIG_S3_URI environment variable or pass it explicitly."
        )

    bucket, key = _parse_s3_uri(uri)

    s3 = boto3.client("s3")
    response = s3.get_object(Bucket=bucket, Key=key)
    raw = yaml.safe_load(response["Body"].read())

    return PipelineConfig.model_validate(raw)


def _parse_s3_uri(uri: str) -> tuple[str, str]:
    """Parse s3://bucket/key/path into (bucket, key)."""
    if not uri.startswith("s3://"):
        raise ValueError(f"Invalid S3 URI: {uri!r}. Must start with 's3://'.")
    without_scheme = uri[5:]
    bucket, _, key = without_scheme.partition("/")
    if not bucket or not key:
        raise ValueError(f"Invalid S3 URI: {uri!r}. Expected s3://bucket/key.")
    return bucket, key
