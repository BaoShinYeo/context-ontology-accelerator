# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Parity of the on-prem HTTP adapter with API Gateway's REST Lambda proxy integration."""

from __future__ import annotations

import asyncio
import base64
import json
from pathlib import Path
from typing import Any

import pytest
from coa_common.http_lambda_adapter import (
    AdapterConfig,
    Route,
    RouteTable,
    authorizer_context,
    build_app,
    dispatch,
    proxy_result_to_http,
    service_routes,
)

pytestmark = pytest.mark.unit

RECORDED = json.loads((Path(__file__).parents[1] / "data" / "apigw_rest_proxy_event.json").read_text())
# Added by API Gateway / CloudFront in front of the integration, not by the client.
GATEWAY_HEADERS = {"x-amzn-trace-id", "x-forwarded-for", "x-forwarded-port", "x-forwarded-proto"}
# Differ per request or per deployment.
VOLATILE_CONTEXT = {
    "requestId",
    "extendedRequestId",
    "requestTime",
    "requestTimeEpoch",
    "resourceId",
    "accountId",
    "apiId",
    "stage",
    "path",
}
AUTHORIZER_POLICY = {
    "principalId": "ada@example.test",
    "policyDocument": {
        "Version": "2012-10-17",
        "Statement": [{"Action": "execute-api:Invoke", "Effect": "Allow", "Resource": "arn:aws:execute-api:onprem:*"}],
    },
    "context": {
        "userId": "ada@example.test",
        "sub": "6f1c-sub",
        "email": "ada@example.test",
        "groups": "stewards,analysts",
        "groupsJson": '["stewards","analysts"]',
        "globalRoles": "",
        "tokenType": "JWT",
    },
}


def _client_headers() -> list[tuple[str, str]]:
    return [
        (name.lower(), value)
        for name, values in RECORDED["multiValueHeaders"].items()
        if name.lower() not in GATEWAY_HEADERS
        for value in values
    ]


def _replay(handler: Any, authorizer: Any = None, **overrides: Any) -> Any:
    table = RouteTable([Route(RECORDED["resource"], RECORDED["httpMethod"], handler)])
    request = {
        "method": RECORDED["httpMethod"],
        "raw_path": RECORDED["path"],
        "path": RECORDED["path"].replace("%2F", "/"),
        "raw_query": "dryRun=true&column=a&column=b+c&empty=",
        "headers": _client_headers(),
        "body": RECORDED["body"].encode(),
        "source_ip": "198.51.100.7",
        "authorizer": authorizer,
    } | overrides
    return dispatch(table, **request)


def _lower_keys(mapping: dict[str, Any] | None) -> dict[str, Any]:
    return {k.lower(): v for k, v in (mapping or {}).items() if k.lower() not in GATEWAY_HEADERS}


def _capture() -> tuple[list[dict[str, Any]], Any]:
    seen: list[dict[str, Any]] = []

    def handler(event: dict[str, Any], context: Any) -> dict[str, Any]:
        seen.append(event)
        assert context.get_remaining_time_in_millis() > 0
        return {"statusCode": 200, "headers": {"Content-Type": "application/json"}, "body": "{}"}

    return seen, handler


def test_event_matches_recorded_api_gateway_event() -> None:
    seen, handler = _capture()
    result = _replay(handler, authorizer=lambda event, ctx: AUTHORIZER_POLICY)
    assert result.status == 200
    (event,) = seen

    assert set(event) == set(RECORDED)
    for key in ("resource", "path", "httpMethod", "pathParameters", "stageVariables", "body", "isBase64Encoded"):
        assert event[key] == RECORDED[key], key
    for key in ("queryStringParameters", "multiValueQueryStringParameters"):
        assert event[key] == RECORDED[key], key
    assert _lower_keys(event["headers"]) == _lower_keys(RECORDED["headers"])
    assert _lower_keys(event["multiValueHeaders"]) == _lower_keys(RECORDED["multiValueHeaders"])

    context, recorded_context = event["requestContext"], RECORDED["requestContext"]
    assert set(context) == set(recorded_context)
    for key in set(recorded_context) - VOLATILE_CONTEXT - {"authorizer"}:
        assert context[key] == recorded_context[key], key
    assert context["path"] == f"/onprem{RECORDED['path']}"

    authorizer, recorded_authorizer = context["authorizer"], recorded_context["authorizer"]
    assert set(authorizer) == set(recorded_authorizer)
    assert {k: v for k, v in authorizer.items() if k != "integrationLatency"} == {
        k: v for k, v in recorded_authorizer.items() if k != "integrationLatency"
    }
    assert isinstance(authorizer["integrationLatency"], int)


def test_authorizer_receives_the_request_authorizer_event() -> None:
    received: list[dict[str, Any]] = []

    def authorizer(event: dict[str, Any], ctx: Any) -> dict[str, Any]:
        received.append(event)
        return AUTHORIZER_POLICY

    _replay(_capture()[1], authorizer=authorizer)
    (event,) = received
    assert event["type"] == "REQUEST"
    assert event["resource"] == RECORDED["resource"]
    assert event["httpMethod"] == "PATCH"
    assert event["pathParameters"] == RECORDED["pathParameters"]
    assert event["headers"]["authorization"] == RECORDED["headers"]["authorization"]
    assert event["methodArn"].endswith(f"/onprem/PATCH{RECORDED['path']}")
    assert "authorizer" not in event["requestContext"]


def test_missing_authorization_is_401_without_calling_the_authorizer() -> None:
    def authorizer(event: dict[str, Any], ctx: Any) -> dict[str, Any]:
        raise AssertionError("not called")

    headers = [h for h in _client_headers() if h[0] != "authorization"]
    result = _replay(_capture()[1], authorizer=authorizer, headers=headers)
    assert (result.status, json.loads(result.body)) == (401, {"message": "Unauthorized"})


def test_deny_policy_is_403_and_the_handler_does_not_run() -> None:
    seen, handler = _capture()
    deny = AUTHORIZER_POLICY | {
        "policyDocument": {"Statement": [{"Action": "execute-api:Invoke", "Effect": "Deny", "Resource": "*"}]}
    }
    result = _replay(handler, authorizer=lambda e, c: deny)
    assert result.status == 403
    assert "explicit deny" in json.loads(result.body)["Message"]
    assert seen == []


def test_authorizer_error_is_500() -> None:
    def authorizer(event: dict[str, Any], ctx: Any) -> dict[str, Any]:
        raise RuntimeError("boom")

    assert _replay(_capture()[1], authorizer=authorizer).status == 500


def test_unknown_route_and_method_are_missing_authentication_token() -> None:
    _, handler = _capture()
    assert _replay(handler, raw_path="/nope", path="/nope").status == 403
    result = _replay(handler, method="DELETE")
    assert json.loads(result.body) == {"message": "Missing Authentication Token"}


def test_health_is_answered_without_a_route() -> None:
    table = RouteTable([])
    result = dispatch(
        table,
        method="GET",
        raw_path="/health",
        path="/health",
        raw_query="",
        headers=[],
        body=b"",
        source_ip="",
        authorizer=None,
    )
    assert (result.status, json.loads(result.body)) == (200, {"status": "ok"})


def test_literal_segment_wins_over_parameter() -> None:
    table = RouteTable(
        [
            Route("/namespaces/{namespaceId}/rules/{ruleId}", "GET", lambda e, c: {}),
            Route("/namespaces/{namespaceId}/rules/import", "GET", lambda e, c: {}),
        ]
    )
    resolved = table.resolve("/namespaces/n/rules/import")
    assert resolved is not None
    assert resolved[0] == "/namespaces/{namespaceId}/rules/import"
    assert resolved[1] == {"namespaceId": "n"}


def test_duplicate_route_is_rejected() -> None:
    with pytest.raises(ValueError, match="duplicate"):
        RouteTable([Route("/a", "GET", "m.h"), Route("/a", "get", "m.h")])


def test_binary_body_is_base64_encoded() -> None:
    seen, handler = _capture()
    _replay(handler, body=b"\xff\xfe\x00")
    assert seen[0]["isBase64Encoded"] is True
    assert base64.b64decode(seen[0]["body"]) == b"\xff\xfe\x00"


def test_no_query_no_body_are_null() -> None:
    seen, handler = _capture()
    _replay(handler, raw_query="", body=b"")
    assert seen[0]["queryStringParameters"] is None
    assert seen[0]["multiValueQueryStringParameters"] is None
    assert seen[0]["body"] is None


def test_handler_reference_is_imported_lazily() -> None:
    table = RouteTable([Route("/x", "GET", "json.dumps")])
    route = next(iter(table))
    assert table.handler_for(route) is json.dumps


def test_unauthorized_route_skips_the_authorizer() -> None:
    seen, handler = _capture()
    table = RouteTable([Route("/namespaces", "OPTIONS", handler, authorized=False)])
    result = dispatch(
        table,
        method="OPTIONS",
        raw_path="/namespaces",
        path="/namespaces",
        raw_query="",
        headers=[],
        body=b"",
        source_ip="",
        authorizer=lambda e, c: (_ for _ in ()).throw(AssertionError("not called")),
    )
    assert result.status == 200
    assert "authorizer" not in seen[0]["requestContext"]


def test_service_routes_reads_the_routes_file(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    routes_file = tmp_path / "routes.json"
    routes_file.write_text(
        json.dumps(
            [
                {"path": "/a", "method": "GET", "service": "s1", "handler": "m.h", "authorized": True},
                {"path": "/a", "method": "OPTIONS", "service": "s1", "handler": "m.h", "authorized": False},
                {"path": "/b", "method": "GET", "service": "s2", "handler": "m.h"},
            ]
        )
    )
    monkeypatch.setenv("COA_ROUTES_FILE", str(routes_file))
    routes = service_routes("s1")
    assert [(r.resource, r.method, r.authorized) for r in routes] == [("/a", "GET", True), ("/a", "OPTIONS", False)]
    with pytest.raises(ValueError, match="no routes"):
        service_routes("missing")


def test_handler_exception_is_502() -> None:
    def handler(event: dict[str, Any], context: Any) -> dict[str, Any]:
        raise RuntimeError("boom")

    assert _replay(handler).status == 502


def test_proxy_result_conversion() -> None:
    result = proxy_result_to_http(
        {
            "statusCode": 201,
            "headers": {"Content-Type": "application/octet-stream", "Set-Cookie": "a=1"},
            "multiValueHeaders": {"Set-Cookie": ["a=1", "b=2"]},
            "body": base64.b64encode(b"\x00\x01").decode(),
            "isBase64Encoded": True,
        }
    )
    assert result.status == 201
    assert result.body == b"\x00\x01"
    assert sorted(result.headers) == [
        ("Content-Type", "application/octet-stream"),
        ("Set-Cookie", "a=1"),
        ("Set-Cookie", "b=2"),
    ]


@pytest.mark.parametrize("bad", [None, {"body": "x"}, {"statusCode": "200"}, {"statusCode": 200, "body": {"a": 1}}])
def test_malformed_proxy_result_is_502(bad: Any) -> None:
    assert proxy_result_to_http(bad).status == 502


def test_authorizer_context_stringifies_values() -> None:
    context = authorizer_context(
        {"principalId": "p", "context": {"n": 3, "b": True, "none": None}}, integration_latency_ms=7
    )
    assert context == {"n": "3", "b": "true", "principalId": "p", "integrationLatency": 7}


def test_starlette_app_round_trip() -> None:
    import httpx

    seen: list[dict[str, Any]] = []

    def handler(event: dict[str, Any], context: Any) -> dict[str, Any]:
        seen.append(event)
        return {
            "statusCode": 202,
            "headers": {"Content-Type": "application/json", "X-Coa": "1"},
            "body": json.dumps({"ns": event["pathParameters"]["namespaceId"]}),
        }

    app = build_app(
        [Route("/namespaces/{namespaceId}/sources/{sourceId}", "POST", handler)],
        config=AdapterConfig(stage="test"),
    )

    async def call() -> httpx.Response:
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://svc") as client:
            return await client.post("/namespaces/ns%201/sources/a%2Fb?x=1&x=2", content=b'{"k": "v"}')

    response = asyncio.run(call())
    assert response.status_code == 202
    assert response.json() == {"ns": "ns%201"}
    assert response.headers["x-coa"] == "1"
    event = seen[0]
    assert event["pathParameters"] == {"namespaceId": "ns%201", "sourceId": "a%2Fb"}
    assert event["multiValueQueryStringParameters"] == {"x": ["1", "2"]}
    assert event["body"] == '{"k": "v"}'
    assert event["requestContext"]["stage"] == "test"
    assert "authorizer" not in event["requestContext"]
