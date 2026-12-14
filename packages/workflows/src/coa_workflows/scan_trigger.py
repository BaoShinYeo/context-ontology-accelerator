# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""On-prem port of the scan trigger Lambda (``packages/sources/database/trigger``).

That bundle ships without ``coa_common``, so it cannot use the workflow
starter. This handler builds the same execution input and starts the
``sources-db-scan-pipeline`` workflow instead of a Step Functions execution.
"""

from __future__ import annotations

import json
from typing import Any

import structlog
from coa_common.workflow_starter import DB_SCAN_PIPELINE, WorkflowAlreadyStartedError, get_workflow_starter

logger = structlog.get_logger(__name__)

_REQUIRED_FIELDS = ("datasourceId", "scanJobId", "namespaceId", "scanType")


def execution_input(body: dict[str, Any]) -> dict[str, Any]:
    """The state machine input for one scan message (same shape as the Lambda builds)."""
    result: dict[str, Any] = {k: body[k] for k in _REQUIRED_FIELDS}
    for passthrough in ("scanJobPK", "scanJobSK", "runId"):
        if passthrough in body:
            result[passthrough] = body[passthrough]
    if "sourceId" in body:
        result["sourceId"] = body["sourceId"]
    else:
        datasource_id = str(body["datasourceId"])
        if datasource_id.startswith("DS#") and len(datasource_id) > len("DS#"):
            result["sourceId"] = datasource_id[len("DS#") :]
    result["isRescan"] = "true" if body.get("isRescan") else "false"
    result["hadOpenRescan"] = "true" if body.get("hadOpenRescan") else "false"
    result["namespaceLanguage"] = str(body.get("namespaceLanguage") or "")
    return result


def execution_name(scan_job_id: str) -> str:
    """The execution name the Lambda derives from the scan job ID."""
    return scan_job_id.replace("#", "-").replace("SCAN-", "")[:80]


def handler(event: dict[str, Any], context: object) -> None:
    """Start one scan workflow per SQS-shaped record; malformed records are dropped."""
    starter = get_workflow_starter(DB_SCAN_PIPELINE)
    for record in event["Records"]:
        message_id = record.get("messageId", "unknown")
        try:
            body = json.loads(record["body"])
            missing = [f for f in _REQUIRED_FIELDS if f not in body]
            if missing:
                logger.error("scan_message_malformed", missing=missing, message_id=message_id)
                continue
            name = execution_name(body["scanJobId"])
            logger.info("scan_execution_starting", datasource_id=body["datasourceId"], execution_name=name)
            starter.start(name, execution_input(body))
        except (json.JSONDecodeError, KeyError) as exc:
            logger.error("scan_message_malformed", message_id=message_id, error=str(exc))
        except WorkflowAlreadyStartedError:
            logger.info("scan_execution_already_exists", message_id=message_id)
