# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Serve API Gateway Lambda proxy handlers over plain HTTP (on-prem profile).

On AWS, API Gateway (REST, ``aws_proxy`` integration) turns each request into a
proxy event, runs the custom REQUEST authorizer first and copies its policy
context into ``requestContext.authorizer``. On-prem there is no API Gateway, so
:func:`build_app` does the same in-process: it matches the request against the
route templates, calls the authorizer with the event API Gateway would send it,
builds the proxy event, runs the handler and turns its proxy result back into
an HTTP response.

The conversion functions are plain Python (no web framework) so they can be
checked against recorded API Gateway events; Starlette is imported only when
an app is built (the ``onprem`` extra of ``coa-common``).
"""

from __future__ import annotations

import base64
import fnmatch
import importlib
import json
import os
import re
import time
import uuid
from collections.abc import Callable, Iterable, Iterator, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import TYPE_CHECKING, Any
from urllib.parse import parse_qsl

import structlog

if TYPE_CHECKING:
    from starlette.applications import Starlette
    from starlette.requests import Request
    from starlette.responses import Response

logger = structlog.get_logger(__name__)

LambdaHandler = Callable[[dict[str, Any], Any], dict[str, Any]]
AuthorizerHandler = Callable[[dict[str, Any], Any], dict[str, Any]]

DEFAULT_STAGE = "onprem"
DEFAULT_API_ID = "onprem"
EXECUTE_API_ACTION = "execute-api:Invoke"
HEALTH_PATH = "/health"
ROUTES_FILE_ENV = "COA_ROUTES_FILE"
HANDLER_TIMEOUT_ENV = "COA_HANDLER_TIMEOUT_S"
ROUTES_FILE = Path("deploy/generated/routes.json")
# API Gateway's integration timeout for the REST proxy integrations.
DEFAULT_TIMEOUT_S = 29.0

# API Gateway's own gateway responses, reproduced byte-for-byte in shape.
_MISSING_AUTH_TOKEN = {"message": "Missing Authentication Token"}
_UNAUTHORIZED = {"message": "Unauthorized"}
_EXPLICIT_DENY = {"Message": "User is not authorized to access this resource with an explicit deny"}
_INTERNAL_ERROR = {"message": "Internal server error"}

_PARAM = re.compile(r"^\{(?P<name>[A-Za-z0-9_]+)(?P<greedy>\+)?\}$")


@dataclass(frozen=True)
class Route:
    """One API Gateway resource + method and the Lambda handler that serves it.

    ``handler`` is a callable or a ``"module.attr"`` reference, imported on first
    use so a service imports only the handlers it actually serves (several read
    required environment at import time). ``authorized=False`` routes (the CORS
    preflights) skip the authorizer, as their ``security: []`` does on AWS.
    """

    resource: str
    method: str
    handler: LambdaHandler | str
    authorized: bool = True
    _pattern: re.Pattern[str] = field(init=False, repr=False, compare=False)
    specificity: tuple[int, ...] = field(init=False, repr=False, compare=False)

    def __post_init__(self) -> None:
        """Compile the resource template into a matcher over the raw (percent-encoded) path."""
        parts: list[str] = []
        specificity: list[int] = []
        for segment in self.resource.strip("/").split("/") if self.resource != "/" else []:
            param = _PARAM.match(segment)
            if param is None:
                parts.append(re.escape(segment))
                specificity.append(0)
            elif param["greedy"]:
                parts.append(f"(?P<{param['name']}>.+)")
                specificity.append(2)
            else:
                parts.append(f"(?P<{param['name']}>[^/]+)")
                specificity.append(1)
        object.__setattr__(self, "_pattern", re.compile("^/" + "/".join(parts) + "/?$"))
        object.__setattr__(self, "specificity", tuple(specificity))
        object.__setattr__(self, "method", self.method.upper())

    def match(self, raw_path: str) -> dict[str, str] | None:
        """Path parameters when ``raw_path`` matches this resource, else ``None``."""
        found = self._pattern.match(raw_path)
        return None if found is None else found.groupdict()


class RouteTable:
    """Resolve a request path the way API Gateway picks a resource: literal segments win over parameters."""

    def __init__(self, routes: Iterable[Route]) -> None:
        """Index the routes; a duplicate resource + method is a configuration error."""
        self._routes = list(routes)
        seen: set[tuple[str, str]] = set()
        for route in self._routes:
            key = (route.resource, route.method)
            if key in seen:
                raise ValueError(f"duplicate route {route.method} {route.resource}")
            seen.add(key)
        self._handlers: dict[tuple[str, str], LambdaHandler] = {}

    def __iter__(self) -> Iterator[Route]:
        """Iterate the routes."""
        return iter(self._routes)

    def resolve(self, raw_path: str) -> tuple[str, dict[str, str], dict[str, Route]] | None:
        """``(resource, pathParameters, routes by method)`` for the best matching resource, or ``None``."""
        best: tuple[tuple[int, ...], str, dict[str, str]] | None = None
        for route in self._routes:
            params = route.match(raw_path)
            if params is not None and (best is None or route.specificity < best[0]):
                best = (route.specificity, route.resource, params)
        if best is None:
            return None
        _, resource, params = best
        return resource, params, {r.method: r for r in self._routes if r.resource == resource}

    def handler_for(self, route: Route) -> LambdaHandler:
        """The route's handler, importing a ``"module.attr"`` reference once."""
        if callable(route.handler):
            return route.handler
        key = (route.resource, route.method)
        cached = self._handlers.get(key)
        if cached is None:
            cached = import_handler(route.handler)
            self._handlers[key] = cached
        return cached


def find_routes_file(start: Iterable[Path] = ()) -> Path:
    """``COA_ROUTES_FILE``, else the nearest ``deploy/generated/routes.json`` above ``start`` or the cwd."""
    configured = os.environ.get(ROUTES_FILE_ENV)
    if configured:
        return Path(configured)
    for base in [*start, Path.cwd()]:
        for directory in [base, *base.resolve().parents]:
            candidate = directory / ROUTES_FILE
            if candidate.is_file():
                return candidate
    raise FileNotFoundError(f"{ROUTES_FILE} not found; set {ROUTES_FILE_ENV}")


def service_routes(service: str, routes_file: Path | None = None) -> list[Route]:
    """The routes ``scripts/onprem/gen_routes.py`` assigned to ``service`` (a ``packages/`` directory name)."""
    path = routes_file or find_routes_file([Path(__file__).parent])
    entries = json.loads(path.read_text())
    routes = [
        Route(e["path"], e["method"], e["handler"], authorized=bool(e.get("authorized", True)))
        for e in entries
        if e["service"] == service
    ]
    if not routes:
        raise ValueError(f"{path} has no routes for service {service!r}")
    return routes


def import_handler(ref: str) -> LambdaHandler:
    """Import ``"package.module.attr"`` (the Lambda ``handler`` setting format)."""
    module_name, _, attr = ref.rpartition(".")
    if not module_name:
        raise ValueError(f"handler reference {ref!r} is not module.attr")
    handler: LambdaHandler = getattr(importlib.import_module(module_name), attr)
    return handler


def _grouped(items: Sequence[tuple[str, str]]) -> tuple[dict[str, str] | None, dict[str, list[str]] | None]:
    """API Gateway's single-value (last wins) and multi-value views of repeated keys; ``None`` when empty."""
    if not items:
        return None, None
    multi: dict[str, list[str]] = {}
    for key, value in items:
        multi.setdefault(key, []).append(value)
    return {k: v[-1] for k, v in multi.items()}, multi


def _encode_body(body: bytes) -> tuple[str | None, bool]:
    if not body:
        return None, False
    try:
        return body.decode("utf-8"), False
    except UnicodeDecodeError:
        return base64.b64encode(body).decode("ascii"), True


def parse_query(raw_query: str) -> list[tuple[str, str]]:
    """Decoded query pairs in request order (API Gateway decodes values before the handler sees them)."""
    return parse_qsl(raw_query, keep_blank_values=True)


def build_request_context(
    *,
    method: str,
    resource: str,
    path: str,
    headers: Mapping[str, str] | None,
    source_ip: str,
    request_id: str,
    request_time_epoch_ms: int,
    stage: str = DEFAULT_STAGE,
    api_id: str = DEFAULT_API_ID,
    authorizer: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    """``requestContext`` as API Gateway REST fills it for a proxy integration."""
    lowered = {k.lower(): v for k, v in (headers or {}).items()}
    host = lowered.get("host", "")
    requested = datetime.fromtimestamp(request_time_epoch_ms / 1000, tz=UTC)
    context: dict[str, Any] = {
        "resourceId": resource,
        "resourcePath": resource,
        "httpMethod": method,
        "extendedRequestId": request_id,
        "requestTime": requested.strftime("%d/%b/%Y:%H:%M:%S +0000"),
        "path": f"/{stage}{path}",
        "accountId": "",
        "protocol": "HTTP/1.1",
        "stage": stage,
        "domainPrefix": host.split(".", 1)[0],
        "requestTimeEpoch": request_time_epoch_ms,
        "requestId": request_id,
        "identity": {
            "cognitoIdentityPoolId": None,
            "accountId": None,
            "cognitoIdentityId": None,
            "caller": None,
            "sourceIp": source_ip,
            "principalOrgId": None,
            "accessKey": None,
            "cognitoAuthenticationType": None,
            "cognitoAuthenticationProvider": None,
            "userArn": None,
            "userAgent": lowered.get("user-agent"),
            "user": None,
        },
        "domainName": host,
        "apiId": api_id,
    }
    if authorizer is not None:
        context["authorizer"] = dict(authorizer)
    return context


def build_proxy_event(
    *,
    method: str,
    resource: str,
    path: str,
    path_params: Mapping[str, str],
    query: Sequence[tuple[str, str]],
    headers: Sequence[tuple[str, str]],
    body: bytes,
    source_ip: str,
    request_id: str,
    request_time_epoch_ms: int,
    stage: str = DEFAULT_STAGE,
    api_id: str = DEFAULT_API_ID,
    authorizer: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    """The REST API Lambda proxy event (payload 1.0) API Gateway sends for this request.

    ``path`` and ``path_params`` stay percent-encoded, as API Gateway passes them
    (handlers decode them); query values arrive decoded.
    """
    single_headers, multi_headers = _grouped(headers)
    single_query, multi_query = _grouped(query)
    encoded_body, is_base64 = _encode_body(body)
    return {
        "resource": resource,
        "path": path,
        "httpMethod": method,
        "headers": single_headers,
        "multiValueHeaders": multi_headers,
        "queryStringParameters": single_query,
        "multiValueQueryStringParameters": multi_query,
        "pathParameters": dict(path_params) or None,
        "stageVariables": None,
        "requestContext": build_request_context(
            method=method,
            resource=resource,
            path=path,
            headers=single_headers,
            source_ip=source_ip,
            request_id=request_id,
            request_time_epoch_ms=request_time_epoch_ms,
            stage=stage,
            api_id=api_id,
            authorizer=authorizer,
        ),
        "body": encoded_body,
        "isBase64Encoded": is_base64,
    }


def method_arn(*, api_id: str, stage: str, method: str, path: str) -> str:
    """The ``methodArn`` API Gateway passes a REQUEST authorizer."""
    return f"arn:aws:execute-api:onprem:000000000000:{api_id}/{stage}/{method}{path}"


def build_authorizer_event(proxy_event: Mapping[str, Any], *, method_arn_value: str) -> dict[str, Any]:
    """The REQUEST authorizer event API Gateway sends before the integration runs."""
    request_context = {k: v for k, v in proxy_event["requestContext"].items() if k != "authorizer"}
    return {
        "type": "REQUEST",
        "methodArn": method_arn_value,
        "resource": proxy_event["resource"],
        "path": proxy_event["path"],
        "httpMethod": proxy_event["httpMethod"],
        "headers": proxy_event["headers"],
        "multiValueHeaders": proxy_event["multiValueHeaders"],
        "queryStringParameters": proxy_event["queryStringParameters"],
        "multiValueQueryStringParameters": proxy_event["multiValueQueryStringParameters"],
        "pathParameters": proxy_event["pathParameters"],
        "stageVariables": None,
        "requestContext": request_context,
    }


def _policy_allows(policy: Mapping[str, Any], arn: str) -> bool:
    """Whether the authorizer's policy document allows ``execute-api:Invoke`` on ``arn`` (an explicit Deny wins)."""
    statements = (policy.get("policyDocument") or {}).get("Statement") or []
    allowed = False
    for statement in statements if isinstance(statements, list) else [statements]:
        actions = statement.get("Action")
        resources = statement.get("Resource")
        action_list = actions if isinstance(actions, list) else [actions]
        resource_list = resources if isinstance(resources, list) else [resources]
        if not any(a in (EXECUTE_API_ACTION, "execute-api:*", "*") for a in action_list):
            continue
        if not any(isinstance(r, str) and fnmatch.fnmatchcase(arn, r) for r in resource_list):
            continue
        if statement.get("Effect") == "Deny":
            return False
        if statement.get("Effect") == "Allow":
            allowed = True
    return allowed


def authorizer_context(policy: Mapping[str, Any], *, integration_latency_ms: int) -> dict[str, Any]:
    """``requestContext.authorizer`` as API Gateway builds it from a Lambda authorizer's result.

    The policy ``context`` keys are copied flat, stringified (API Gateway turns
    numbers and booleans into strings), next to ``principalId`` and the
    authorizer's ``integrationLatency`` in milliseconds.
    """
    context: dict[str, Any] = {}
    for key, value in (policy.get("context") or {}).items():
        if value is None:
            continue
        context[key] = str(value).lower() if isinstance(value, bool) else str(value)
    context["principalId"] = policy.get("principalId", "")
    context["integrationLatency"] = integration_latency_ms
    return context


@dataclass(frozen=True)
class HttpResult:
    """An HTTP response decoded from a Lambda proxy result."""

    status: int
    headers: list[tuple[str, str]]
    body: bytes


def _json_result(status: int, payload: Mapping[str, Any]) -> HttpResult:
    return HttpResult(status, [("Content-Type", "application/json")], json.dumps(payload).encode())


def proxy_result_to_http(result: Any) -> HttpResult:
    """Decode a Lambda proxy result; a malformed one is a 502, as API Gateway answers it."""
    if not isinstance(result, Mapping) or not isinstance(result.get("statusCode"), int):
        logger.error("malformed_lambda_proxy_result", result_type=type(result).__name__)
        return _json_result(502, _INTERNAL_ERROR)
    body = result.get("body")
    if body is None:
        raw = b""
    elif not isinstance(body, str):
        logger.error("malformed_lambda_proxy_body", body_type=type(body).__name__)
        return _json_result(502, _INTERNAL_ERROR)
    elif result.get("isBase64Encoded"):
        raw = base64.b64decode(body)
    else:
        raw = body.encode("utf-8")
    headers: list[tuple[str, str]] = []
    multi = {str(k): [str(v) for v in vs] for k, vs in (result.get("multiValueHeaders") or {}).items()}
    for key, values in multi.items():
        headers.extend((key, v) for v in values)
    for key, value in (result.get("headers") or {}).items():
        if str(value) not in multi.get(str(key), []):
            headers.append((str(key), str(value)))
    return HttpResult(int(result["statusCode"]), headers, raw)


class _LambdaContext:
    """The parts of the Lambda context object the handlers read."""

    def __init__(self, *, request_id: str, function_name: str, timeout_s: float) -> None:
        self.aws_request_id = request_id
        self.function_name = function_name
        self.function_version = "$LATEST"
        self.invoked_function_arn = f"arn:aws:lambda:onprem:000000000000:function:{function_name}"
        self.memory_limit_in_mb = 0
        self._deadline = time.monotonic() + timeout_s

    def get_remaining_time_in_millis(self) -> int:
        return max(0, int((self._deadline - time.monotonic()) * 1000))


@dataclass(frozen=True)
class AdapterConfig:
    """Per-app settings: gateway stage/API id labels and the integration timeout."""

    stage: str = DEFAULT_STAGE
    api_id: str = DEFAULT_API_ID
    timeout_s: float = DEFAULT_TIMEOUT_S
    function_name: str = "onprem"


def dispatch(
    table: RouteTable,
    *,
    method: str,
    raw_path: str,
    path: str,
    raw_query: str,
    headers: Sequence[tuple[str, str]],
    body: bytes,
    source_ip: str,
    authorizer: AuthorizerHandler | None,
    config: AdapterConfig | None = None,
) -> HttpResult:
    """Run one request through the gateway steps: route, authorize, invoke, convert. Blocking."""
    config = config or AdapterConfig()
    method = method.upper()
    if method == "GET" and path == HEALTH_PATH:
        return _json_result(200, {"status": "ok"})
    resolved = table.resolve(raw_path)
    if resolved is None or method not in resolved[2]:
        return _json_result(403, _MISSING_AUTH_TOKEN)
    resource, path_params, by_method = resolved
    route = by_method[method]
    request_id = str(uuid.uuid4())
    event = build_proxy_event(
        method=method,
        resource=resource,
        path=raw_path,
        path_params=path_params,
        query=parse_query(raw_query),
        headers=headers,
        body=body,
        source_ip=source_ip,
        request_id=request_id,
        request_time_epoch_ms=int(time.time() * 1000),
        stage=config.stage,
        api_id=config.api_id,
    )
    log = logger.bind(request_id=request_id, method=method, resource=resource)
    if authorizer is not None and route.authorized:
        if not any(k.lower() == "authorization" and v for k, v in headers):
            return _json_result(401, _UNAUTHORIZED)
        arn = method_arn(api_id=config.api_id, stage=config.stage, method=method, path=raw_path)
        started = time.monotonic()
        try:
            policy = authorizer(build_authorizer_event(event, method_arn_value=arn), None)
        except Exception:
            log.exception("authorizer_failed")
            return _json_result(500, {"message": None})
        latency_ms = int((time.monotonic() - started) * 1000)
        if not isinstance(policy, Mapping) or not _policy_allows(policy, arn):
            return _json_result(403, _EXPLICIT_DENY)
        event["requestContext"]["authorizer"] = authorizer_context(policy, integration_latency_ms=latency_ms)
    context = _LambdaContext(request_id=request_id, function_name=config.function_name, timeout_s=config.timeout_s)
    try:
        result = table.handler_for(route)(event, context)
    except Exception:
        log.exception("lambda_handler_failed")
        return _json_result(502, _INTERNAL_ERROR)
    return proxy_result_to_http(result)


def build_app(
    routes: Iterable[Route],
    *,
    authorizer: AuthorizerHandler | None = None,
    config: AdapterConfig | None = None,
) -> Starlette:
    """A Starlette app serving ``routes`` through :func:`dispatch` (handlers run on the thread pool)."""
    from starlette.applications import Starlette
    from starlette.concurrency import run_in_threadpool
    from starlette.responses import Response
    from starlette.routing import Route as StarletteRoute

    table = RouteTable(routes)

    async def endpoint(request: Request) -> Response:
        scope = request.scope
        raw_path = scope.get("raw_path", b"").decode("latin-1").split("?", 1)[0] or scope["path"]
        body = await request.body()
        result = await run_in_threadpool(
            dispatch,
            table,
            method=request.method,
            raw_path=raw_path,
            path=scope["path"],
            raw_query=scope.get("query_string", b"").decode("latin-1"),
            headers=[(k.decode("latin-1"), v.decode("latin-1")) for k, v in scope["headers"]],
            body=body,
            source_ip=request.client.host if request.client else "",
            authorizer=authorizer,
            config=config,
        )
        response = Response(content=result.body, status_code=result.status)
        headers = [(k.lower().encode("latin-1"), v.encode("latin-1")) for k, v in result.headers]
        response.raw_headers = [h for h in headers if h[0] != b"content-length"] + [
            (b"content-length", str(len(result.body)).encode())
        ]
        return response

    methods = ["GET", "HEAD", "POST", "PUT", "PATCH", "DELETE", "OPTIONS"]
    return Starlette(routes=[StarletteRoute("/{path:path}", endpoint, methods=methods)])


def build_service_app(service: str, *, routes_file: Path | None = None) -> Starlette:
    """The on-prem app of one Lambda-only service: its generated routes behind the OIDC authorizer.

    ``COA_HANDLER_TIMEOUT_S`` overrides the integration timeout the handlers see.
    """
    from coa_common.http_authorizer import onprem_api_authorizer

    timeout_s = float(os.environ.get(HANDLER_TIMEOUT_ENV) or DEFAULT_TIMEOUT_S)
    return build_app(
        service_routes(service, routes_file),
        authorizer=onprem_api_authorizer(),
        config=AdapterConfig(function_name=service, timeout_s=timeout_s),
    )
