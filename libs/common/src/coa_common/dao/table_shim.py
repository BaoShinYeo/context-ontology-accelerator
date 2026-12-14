# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""A boto3 ``dynamodb.Table`` look-alike over :class:`PostgresDAO` (``COA_PLATFORM=onprem``).

Several modules talk to DynamoDB through ``boto3.resource("dynamodb").Table(name)``
rather than the DAO. :func:`onprem_dynamodb_resource` returns, on-prem, an object whose
``Table(name)`` is a :class:`PostgresTable`
answering the same high-level calls (plain Python values, ``Key``/``Attr``
condition objects or expression strings), so those modules run unchanged.

Covered: ``get_item``, ``put_item``, ``update_item``, ``delete_item``,
``query``, ``scan`` and ``batch_writer``. Differences from DynamoDB: ``Limit``
counts matching items (not items read) and ``ProjectionExpression`` keeps
top-level attributes only.
"""

from __future__ import annotations

from collections.abc import Iterator, Mapping
from contextlib import contextmanager
from typing import Any

from boto3.dynamodb.conditions import ConditionBase, ConditionExpressionBuilder
from botocore.exceptions import ClientError

from coa_common.dao.base import QueryParams
from coa_common.platform import is_onprem


def _render(
    builder: ConditionExpressionBuilder, condition: str | ConditionBase | None, *, is_key: bool = False
) -> tuple[str | None, dict[str, str], dict[str, Any]]:
    if condition is None or isinstance(condition, str):
        return condition or None, {}, {}
    built = builder.build_expression(condition, is_key_condition=is_key)
    return built.condition_expression, built.attribute_name_placeholders, built.attribute_value_placeholders


def _project(item: dict[str, Any], projection: str | None, names: Mapping[str, str] | None) -> dict[str, Any]:
    if not projection:
        return item
    keep = set()
    for token in projection.split(","):
        top = token.strip().split(".")[0].split("[")[0]
        keep.add((names or {}).get(top, top))
    return {k: v for k, v in item.items() if k in keep}


class PostgresTable:
    """The subset of ``boto3.resources.factory.dynamodb.Table`` the services use."""

    def __init__(self, name: str) -> None:
        """Bind to the PostgreSQL table configured as ``name``."""
        from coa_common.dao.postgres import PostgresDAO

        self.name = name
        self.table_name = name
        self._dao = PostgresDAO(name)

    def get_item(
        self,
        *,
        Key: dict[str, Any],  # noqa: N803 - boto3 parameter names
        ProjectionExpression: str | None = None,  # noqa: N803
        ExpressionAttributeNames: dict[str, str] | None = None,  # noqa: N803
        ConsistentRead: bool = False,  # noqa: N803
        **_: Any,
    ) -> dict[str, Any]:
        """``GetItem``: ``{"Item": ...}``, or ``{}`` when absent."""
        item = self._dao.get(Key, consistent_read=ConsistentRead)
        return {"Item": _project(item, ProjectionExpression, ExpressionAttributeNames)} if item else {}

    def put_item(
        self,
        *,
        Item: dict[str, Any],  # noqa: N803
        ConditionExpression: str | ConditionBase | None = None,  # noqa: N803
        ExpressionAttributeNames: dict[str, str] | None = None,  # noqa: N803
        ExpressionAttributeValues: dict[str, Any] | None = None,  # noqa: N803
        **_: Any,
    ) -> dict[str, Any]:
        """``PutItem`` with an optional condition."""
        if ConditionExpression is None or isinstance(ConditionExpression, ConditionBase):
            self._dao.put(dict(Item), condition=ConditionExpression, auto_timestamp=False)
            return {}
        entry: dict[str, Any] = {"TableName": self.name, "Item": dict(Item), "ConditionExpression": ConditionExpression}
        if ExpressionAttributeNames:
            entry["ExpressionAttributeNames"] = ExpressionAttributeNames
        if ExpressionAttributeValues:
            entry["ExpressionAttributeValues"] = ExpressionAttributeValues
        self._transact_single({"Put": entry}, "PutItem")
        return {}

    def update_item(
        self,
        *,
        Key: dict[str, Any],  # noqa: N803
        UpdateExpression: str,  # noqa: N803
        ConditionExpression: str | ConditionBase | None = None,  # noqa: N803
        ExpressionAttributeNames: dict[str, str] | None = None,  # noqa: N803
        ExpressionAttributeValues: dict[str, Any] | None = None,  # noqa: N803
        ReturnValues: str = "NONE",  # noqa: N803
        **_: Any,
    ) -> dict[str, Any]:
        """``UpdateItem``; ``ReturnValues`` other than ``NONE`` returns the whole new item."""
        names = dict(ExpressionAttributeNames or {})
        values = dict(ExpressionAttributeValues or {})
        condition, extra_names, extra_values = _render(ConditionExpressionBuilder(), ConditionExpression)
        names.update(extra_names)
        values.update(extra_values)
        item = self._dao._update_item(dict(Key), UpdateExpression, names, values, condition, "UpdateItem")
        return {"Attributes": item} if ReturnValues != "NONE" else {}

    def delete_item(
        self,
        *,
        Key: dict[str, Any],  # noqa: N803
        ConditionExpression: str | ConditionBase | None = None,  # noqa: N803
        ExpressionAttributeNames: dict[str, str] | None = None,  # noqa: N803
        ExpressionAttributeValues: dict[str, Any] | None = None,  # noqa: N803
        **_: Any,
    ) -> dict[str, Any]:
        """``DeleteItem`` with an optional condition."""
        if ConditionExpression is None:
            self._dao.delete(dict(Key))
            return {}
        condition, names, values = _render(ConditionExpressionBuilder(), ConditionExpression)
        entry: dict[str, Any] = {"TableName": self.name, "Key": dict(Key), "ConditionExpression": condition}
        names.update(ExpressionAttributeNames or {})
        values.update(ExpressionAttributeValues or {})
        if names:
            entry["ExpressionAttributeNames"] = names
        if values:
            entry["ExpressionAttributeValues"] = values
        self._transact_single({"Delete": entry}, "DeleteItem")
        return {}

    def _transact_single(self, entry: dict[str, Any], operation: str) -> None:
        try:
            self._dao.transact_write([entry])
        except ClientError as exc:
            if exc.response.get("Error", {}).get("Code") == "TransactionCanceledException":
                raise ClientError(
                    {"Error": {"Code": "ConditionalCheckFailedException", "Message": "The conditional request failed"}},
                    operation,
                ) from exc
            raise

    def query(
        self,
        *,
        KeyConditionExpression: str | ConditionBase,  # noqa: N803
        IndexName: str | None = None,  # noqa: N803
        FilterExpression: str | ConditionBase | None = None,  # noqa: N803
        ExpressionAttributeNames: dict[str, str] | None = None,  # noqa: N803
        ExpressionAttributeValues: dict[str, Any] | None = None,  # noqa: N803
        Limit: int | None = None,  # noqa: N803
        ExclusiveStartKey: dict[str, Any] | None = None,  # noqa: N803
        ScanIndexForward: bool = True,  # noqa: N803
        ProjectionExpression: str | None = None,  # noqa: N803
        Select: str | None = None,  # noqa: N803
        ConsistentRead: bool = False,  # noqa: N803
        **_: Any,
    ) -> dict[str, Any]:
        """``Query`` with optional filter, pagination and projection."""
        builder = ConditionExpressionBuilder()
        key_condition, key_names, key_values = _render(builder, KeyConditionExpression, is_key=True)
        filter_condition, filter_names, filter_values = _render(builder, FilterExpression)
        names = {**(ExpressionAttributeNames or {}), **key_names}
        values = {**(ExpressionAttributeValues or {}), **key_values}
        page = self._dao.query_filtered(
            QueryParams(
                key_condition=key_condition or "",
                expression_values=values,
                expression_names=names or None,
                index_name=IndexName,
                limit=Limit,
                exclusive_start_key=ExclusiveStartKey,
                scan_forward=ScanIndexForward,
                consistent_read=ConsistentRead,
            ),
            filter_expression=filter_condition,
            filter_names=filter_names,
            filter_values=filter_values,
        )
        return self._page(page.items, page.last_evaluated_key, ProjectionExpression, names, Select)

    def scan(
        self,
        *,
        FilterExpression: str | ConditionBase | None = None,  # noqa: N803
        ExpressionAttributeNames: dict[str, str] | None = None,  # noqa: N803
        ExpressionAttributeValues: dict[str, Any] | None = None,  # noqa: N803
        Limit: int | None = None,  # noqa: N803
        ExclusiveStartKey: dict[str, Any] | None = None,  # noqa: N803
        ProjectionExpression: str | None = None,  # noqa: N803
        Select: str | None = None,  # noqa: N803
        **_: Any,
    ) -> dict[str, Any]:
        """``Scan`` with optional filter, pagination and projection."""
        condition, extra_names, extra_values = _render(ConditionExpressionBuilder(), FilterExpression)
        names = {**(ExpressionAttributeNames or {}), **extra_names}
        page = self._dao.scan(
            filter_expression=condition,
            expression_values={**(ExpressionAttributeValues or {}), **extra_values},
            expression_names=names or None,
            limit=Limit,
            exclusive_start_key=ExclusiveStartKey,
        )
        return self._page(page.items, page.last_evaluated_key, ProjectionExpression, names, Select)

    @staticmethod
    def _page(
        items: list[dict[str, Any]],
        last_key: dict[str, Any] | None,
        projection: str | None,
        names: Mapping[str, str],
        select: str | None,
    ) -> dict[str, Any]:
        response: dict[str, Any] = {"Count": len(items), "ScannedCount": len(items)}
        if select != "COUNT":
            response["Items"] = [_project(item, projection, names) for item in items]
        if last_key:
            response["LastEvaluatedKey"] = last_key
        return response

    @contextmanager
    def batch_writer(self, overwrite_by_pkeys: list[str] | None = None) -> Iterator[_BatchWriter]:
        """``batch_writer()``: puts and deletes applied as they are made."""
        yield _BatchWriter(self)


class _BatchWriter:
    def __init__(self, table: PostgresTable) -> None:
        self._table = table

    def put_item(self, Item: dict[str, Any]) -> None:  # noqa: N803
        self._table.put_item(Item=Item)

    def delete_item(self, Key: dict[str, Any]) -> None:  # noqa: N803
        self._table.delete_item(Key=Key)


class _PostgresResource:
    def Table(self, name: str) -> PostgresTable:  # noqa: N802 - boto3 method name
        return PostgresTable(name)


def onprem_dynamodb_resource() -> Any | None:
    """The PostgreSQL look-alike of ``boto3.resource("dynamodb")`` on-prem, None on AWS.

    Call sites keep their boto3 call for AWS: ``onprem_dynamodb_resource() or boto3.resource(...)``.
    """
    return _PostgresResource() if is_onprem() else None
