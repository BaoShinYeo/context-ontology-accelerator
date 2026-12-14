# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Workflow type names: each Temporal workflow is registered under its state machine's name."""

from coa_common.workflow_starter import (
    DB_SCAN_PIPELINE,
    DOC_DELETION_PIPELINE,
    DOC_INGESTION_PIPELINE,
    DOC_RUN_CLEANUP_PIPELINE,
    NAMESPACE_DELETION_PIPELINE,
)

SCHEDULED_RESCAN_WORKFLOW = "sources-scheduled-rescan"

__all__ = [
    "DB_SCAN_PIPELINE",
    "DOC_DELETION_PIPELINE",
    "DOC_INGESTION_PIPELINE",
    "DOC_RUN_CLEANUP_PIPELINE",
    "NAMESPACE_DELETION_PIPELINE",
    "SCHEDULED_RESCAN_WORKFLOW",
]
