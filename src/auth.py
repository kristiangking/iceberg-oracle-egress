"""
auth.py
-------
Cross-account IAM helpers.

The ECS task execution role assumes a reader role in the source AWS account
using STS AssumeRole. The resulting temporary credentials are used by both
boto3 (for Secrets Manager, S3, CloudWatch) and PyIceberg (for Glue + S3).
"""

from __future__ import annotations

import logging
from dataclasses import dataclass
from typing import Optional

import boto3
from botocore.credentials import RefreshableCredentials
from botocore.session import get_session

logger = logging.getLogger(__name__)


@dataclass
class AssumedRoleCredentials:
    """Temporary STS credentials plus a configured boto3 Session."""
    access_key_id: str
    secret_access_key: str
    session_token: str
    region: str
    session: boto3.Session

    def as_dict(self) -> dict:
        """Return raw credential dict — used to inject into PyIceberg catalog props."""
        return {
            "aws_access_key_id": self.access_key_id,
            "aws_secret_access_key": self.secret_access_key,
            "aws_session_token": self.session_token,
            "region_name": self.region,
        }


def assume_role(
    role_arn: str,
    region: str,
    session_name: str = "IcebergOracleEgress",
    duration_seconds: int = 3600,
    external_id: Optional[str] = None,
) -> AssumedRoleCredentials:
    """
    Assume an IAM role and return temporary credentials.

    Args:
        role_arn:         Full ARN of the role to assume in the source account.
        region:           AWS region for the returned boto3 session.
        session_name:     STS role session name (shows in CloudTrail).
        duration_seconds: Token lifetime — max 3600 s unless role allows longer.
        external_id:      Optional external ID for third-party role trust policies.

    Returns:
        AssumedRoleCredentials with a fully configured boto3.Session.
    """
    sts = boto3.client("sts", region_name=region)

    kwargs: dict = {
        "RoleArn": role_arn,
        "RoleSessionName": session_name,
        "DurationSeconds": duration_seconds,
    }
    if external_id:
        kwargs["ExternalId"] = external_id

    logger.info("Assuming role: %s (session=%s)", role_arn, session_name)
    response = sts.assume_role(**kwargs)
    creds = response["Credentials"]

    session = boto3.Session(
        aws_access_key_id=creds["AccessKeyId"],
        aws_secret_access_key=creds["SecretAccessKey"],
        aws_session_token=creds["SessionToken"],
        region_name=region,
    )

    logger.info(
        "Successfully assumed role. Credentials expire at %s",
        creds["Expiration"].isoformat(),
    )

    return AssumedRoleCredentials(
        access_key_id=creds["AccessKeyId"],
        secret_access_key=creds["SecretAccessKey"],
        session_token=creds["SessionToken"],
        region=region,
        session=session,
    )


def get_secret(secret_arn: str, session: Optional[boto3.Session] = None) -> dict:
    """
    Retrieve a Secrets Manager secret and return its parsed JSON value.

    Args:
        secret_arn: Full ARN of the secret.
        session:    boto3 Session to use. Defaults to the ambient session
                    (i.e. the ECS task role) — appropriate for secrets that
                    live in the *target* account.

    Returns:
        Parsed JSON dict from the secret value.
    """
    import json

    client = (session or boto3).client("secretsmanager")  # type: ignore[attr-defined]
    response = client.get_secret_value(SecretId=secret_arn)

    secret_string = response.get("SecretString")
    if not secret_string:
        raise ValueError(f"Secret {secret_arn!r} has no SecretString (binary secrets not supported).")

    return json.loads(secret_string)
