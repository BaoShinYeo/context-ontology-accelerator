# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""On-prem data layer: the Context Manager and the schema backend are plain HTTP services."""

from __future__ import annotations

import importlib.util
import io
import json
from types import ModuleType
from typing import Any
from unittest.mock import MagicMock, patch
from urllib.error import HTTPError, URLError

import pytest

pytestmark = pytest.mark.unit

NAMESPACE = "22222222-2222-4222-8222-222222222222"
ONPREM_ENV = {
    "COA_PLATFORM": "onprem",
    "COA_SERVE_URL": "http://coa-serve.coa.svc:8080/",
    "COA_ONTOLOGY_ENGINE_URL": "http://coa-ontology.coa.svc:8000",
    "ALLOWED_ORIGIN": "https://app.example.com",
}


def _load(env: dict[str, str]) -> ModuleType:
    """A fresh copy of the handler module imported under ``env`` (it reads env at import)."""
    spec = importlib.util.find_spec("coa_data_layer.handler")
    assert spec is not None and spec.origin is not None
    fresh = importlib.util.spec_from_file_location("coa_data_layer_handler_onprem", spec.origin)
    assert fresh is not None and fresh.loader is not None
    module = importlib.util.module_from_spec(fresh)
    with patch.dict("os.environ", env, clear=False):
        fresh.loader.exec_module(module)
    return module


@pytest.fixture()
def onprem(monkeypatch: pytest.MonkeyPatch) -> ModuleType:
    monkeypatch.delenv("AGENTCORE_RUNTIME_ARN", raising=False)
    monkeypatch.delenv("ONTOLOGY_PROXY_LAMBDA_ARN", raising=False)
    return _load(ONPREM_ENV)


def _response(body: bytes, status: int = 200) -> MagicMock:
    resp = MagicMock()
    resp.status = status
    resp.read.return_value = body
    resp.read1.side_effect = [body, b""]
    resp.__enter__.return_value = resp
    return resp


def _schema_event() -> dict[str, Any]:
    return {
        "httpMethod": "GET",
        "resource": "/namespaces/{namespaceId}/schema",
        "pathParameters": {"namespaceId": NAMESPACE},
        "queryStringParameters": None,
        "headers": {"authorization": "Bearer caller-token"},
        "requestContext": {"authorizer": {"principalId": "ada@example.test"}},
    }


def test_no_agentcore_runtime_arn_is_needed(onprem: ModuleType) -> None:
    assert onprem.INVOKE_URL == "http://coa-serve.coa.svc:8080/invocations"
    assert onprem.RUNTIME_ARN == ""


def test_aws_still_requires_the_runtime_arn(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("AGENTCORE_RUNTIME_ARN", raising=False)
    monkeypatch.delenv("COA_PLATFORM", raising=False)
    with pytest.raises(KeyError, match="AGENTCORE_RUNTIME_ARN"):
        _load({})


def test_context_manager_is_posted_to_serve_url(onprem: ModuleType) -> None:
    seen: list[Any] = []

    def urlopen(req: Any, timeout: float) -> MagicMock:
        seen.append(req)
        return _response(b'data: {"answer": "42"}\n\n')

    with patch.object(onprem.urllib_request, "urlopen", side_effect=urlopen):
        assert onprem._invoke_context_manager({"action": "query"}, "caller-token") == {"answer": "42"}
    (req,) = seen
    assert req.full_url == "http://coa-serve.coa.svc:8080/invocations"
    assert req.get_header("Authorization") == "Bearer caller-token"
    assert not any(h.lower().startswith("x-amzn-bedrock-agentcore") for h in req.headers)


def test_describe_schema_goes_over_http(onprem: ModuleType) -> None:
    seen: list[Any] = []
    body = json.dumps({"classes": [{"iri": "ex:Order"}], "ontologyVersion": "3", "internal": "x"}).encode()

    def urlopen(req: Any, timeout: float) -> MagicMock:
        seen.append(req)
        return _response(body)

    event = _schema_event() | {"queryStringParameters": {"limit": "5"}}
    with (
        patch.object(onprem.urllib_request, "urlopen", side_effect=urlopen),
        patch.object(onprem, "_get_lambda_client", side_effect=AssertionError("no Lambda on-prem")),
    ):
        result = onprem.handler(event, None)
    assert result["statusCode"] == 200, result
    assert json.loads(result["body"]) == {"classes": [{"iri": "ex:Order"}], "ontologyVersion": "3"}
    (req,) = seen
    assert req.full_url.startswith(f"http://coa-ontology.coa.svc:8000/namespaces/{NAMESPACE}/schema")
    assert req.get_method() == "GET"
    assert req.get_header("Authorization") == "Bearer caller-token"


def test_describe_schema_backend_error_status_is_passed_on(onprem: ModuleType) -> None:
    error = HTTPError("u", 403, "Forbidden", {}, io.BytesIO(b'{"message": "denied"}'))  # type: ignore[arg-type]
    with patch.object(onprem.urllib_request, "urlopen", side_effect=error):
        result = onprem.handler(_schema_event(), None)
    assert result["statusCode"] == 403
    assert json.loads(result["body"])["message"] == "denied"


def test_describe_schema_unreachable_backend_is_502(onprem: ModuleType) -> None:
    with patch.object(onprem.urllib_request, "urlopen", side_effect=URLError("refused")):
        result = onprem.handler(_schema_event(), None)
    assert result["statusCode"] == 502
    assert "schema backend" in json.loads(result["body"])["message"]


def test_describe_schema_without_ontology_url_is_501(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("COA_ONTOLOGY_ENGINE_URL", raising=False)
    module = _load({k: v for k, v in ONPREM_ENV.items() if k != "COA_ONTOLOGY_ENGINE_URL"})
    result = module.handler(_schema_event(), None)
    assert result["statusCode"] == 501
