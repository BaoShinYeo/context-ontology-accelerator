# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""scripts/onprem/gen_routes.py: the on-prem route table derives from the API Gateway's inputs."""

from __future__ import annotations

import importlib.util
import json
import sys
from pathlib import Path
from types import ModuleType

import pytest

pytestmark = pytest.mark.unit

_ROOT = Path(__file__).resolve().parents[2]
_SCRIPT = _ROOT / "scripts" / "onprem" / "gen_routes.py"


def _load() -> ModuleType:
    spec = importlib.util.spec_from_file_location("gen_routes", _SCRIPT)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules["gen_routes"] = module
    spec.loader.exec_module(module)
    return module


gen = _load()

_TS = """
export function apiSsmPathHandlers(prefix: string) {
  const handlers: Record<string, string> = {
    "/namespaces": `/${prefix}/namespace/api-fn-arn`,
    "/namespaces/{namespaceId}/query": `/${prefix}/data-layer/api-fn-arn`,
  };
}
"""
_STACK = """
    const namespaceApiFn: lambda.Function = new lambda.Function(this, "NamespaceApiFn", {
      functionName: this.prefixed("namespace-api"),
      handler: "coa_control_plane.namespace.namespace_api_handler.handler",
    });
    this.apiFn = new lambda.Function(this, "DataLayerApiFn", {
      runtime: lambda.Runtime.PYTHON_3_12,
      handler: "coa_data_layer.handler.handler",
    });
    new ssm.StringParameter(this, "A", {
      parameterName: `${ssmPrefix}/namespace/api-fn-arn`,
      stringValue: namespaceApiFn.functionArn,
    });
    new ssm.StringParameter(this, "B", {
      parameterName: `${ssmPrefix}/data-layer/api-fn-arn`,
      stringValue: this.apiFn.functionArn,
    });
"""
_CP_SPEC = {
    "paths": {
        "/health": {"get": {}},
        "/namespaces": {"get": {}, "post": {}, "options": {"security": []}},
    }
}
_DL_SPEC = {"paths": {"/namespaces/{namespaceId}/query": {"post": {}}}}
_SERVICES = {"coa_control_plane": "control-plane", "coa_data_layer": "data-layer"}


def test_build_routes_from_the_inputs() -> None:
    routes = gen.build_routes(
        gen.merged_operations([_CP_SPEC, _DL_SPEC]),
        gen.path_handler_keys(_TS),
        gen.lambda_handlers([_STACK]),
        _SERVICES,
    )
    namespace_api = "coa_control_plane.namespace.namespace_api_handler.handler"
    assert routes == [
        {
            "path": "/namespaces",
            "method": "GET",
            "service": "control-plane",
            "handler": namespace_api,
            "authorized": True,
        },
        {
            "path": "/namespaces",
            "method": "OPTIONS",
            "service": "control-plane",
            "handler": namespace_api,
            "authorized": False,
        },
        {
            "path": "/namespaces",
            "method": "POST",
            "service": "control-plane",
            "handler": namespace_api,
            "authorized": True,
        },
        {
            "path": "/namespaces/{namespaceId}/query",
            "method": "POST",
            "service": "data-layer",
            "handler": "coa_data_layer.handler.handler",
            "authorized": True,
        },
    ]


def test_same_operation_in_two_specs_is_an_error() -> None:
    with pytest.raises(gen.RouteError, match="more than one spec"):
        gen.merged_operations([_CP_SPEC, {"paths": {"/namespaces": {"get": {}}}}])


def test_handler_path_missing_from_the_spec_is_an_error() -> None:
    with pytest.raises(gen.RouteError, match="not in the OpenAPI spec"):
        gen.build_routes(gen.merged_operations([_CP_SPEC]), gen.path_handler_keys(_TS), {}, _SERVICES)


def test_unpublished_lambda_is_an_error() -> None:
    with pytest.raises(gen.RouteError, match="no Lambda is published"):
        gen.build_routes(gen.merged_operations([_CP_SPEC, _DL_SPEC]), gen.path_handler_keys(_TS), {}, _SERVICES)


def test_repository_inputs_resolve_every_handler() -> None:
    path_keys = gen.path_handler_keys((_ROOT / gen.API_ROUTES_TS).read_text())
    handlers = gen.lambda_handlers(p.read_text() for p in sorted((_ROOT / gen.STACKS_DIR).glob("*.ts")))
    services = gen.package_services(_ROOT)
    assert set(path_keys.values()) <= set(handlers)
    resolved = {services[handlers[key].split(".", 1)[0]] for key in path_keys.values()}
    assert {"control-plane", "sources", "metric-service", "data-layer"} <= resolved


def test_committed_routes_cover_every_api_routes_path() -> None:
    committed = json.loads((_ROOT / gen.OUTPUT).read_text())
    path_keys = gen.path_handler_keys((_ROOT / gen.API_ROUTES_TS).read_text())
    assert {r["path"] for r in committed} == set(path_keys)


@pytest.mark.skipif(
    not (_ROOT / gen.OPENAPI_DIR / gen.SPECS[0]).exists(), reason="smithy-generated/ not built in this checkout"
)
def test_committed_routes_are_current() -> None:
    assert gen.main(["--root", str(_ROOT), "--check"]) == 0
