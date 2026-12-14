# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Build the platform's DAO for a table: DynamoDB on AWS, PostgreSQL on-prem."""

from __future__ import annotations

from typing import TYPE_CHECKING

from coa_common.dao.base import DatastoreDAO
from coa_common.platform import is_onprem

if TYPE_CHECKING:
    from botocore.config import Config


def build_dao(table_name: str, *, region: str | None = None, config: Config | None = None) -> DatastoreDAO:
    """Return the DAO for *table_name* on the configured platform.

    Args:
        table_name: The table name as configured for the service.
        region: AWS region; required on AWS, ignored on-prem.
        config: Optional botocore client configuration for DynamoDB; ignored on-prem.

    Raises:
        ValueError: If *region* is missing on AWS, or on-prem has no schema for *table_name*.
    """
    if is_onprem():
        from coa_common.dao.postgres import PostgresDAO

        return PostgresDAO(table_name)
    if region is None:
        raise ValueError("region is required for the DynamoDB DAO")
    from coa_common.dao.dynamodb import DynamoDBDAO

    return DynamoDBDAO(table_name, region=region, config=config)
