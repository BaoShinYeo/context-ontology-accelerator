#!/usr/bin/env python3
# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Write deploy/generated/routes.json: every API route the on-prem HTTP services serve.

Derived from the same inputs the AWS API Gateway is built from, so the two
cannot drift:

- the Smithy OpenAPI specs (control-plane + data-layer, merged per method, as
  ``ApiStack`` merges them) give the paths and methods;
- ``infra/lib/api-routes.ts`` (``apiSsmPathHandlers``) maps each path to the SSM
  parameter naming its Lambda;
- the service stacks under ``infra/lib/stacks/services`` publish that parameter
  from a ``lambda.Function`` whose ``handler`` is the Python entry point;
- the package under ``packages/*/src`` holding that module is the service.

Each entry is ``{"path", "method", "service", "handler", "authorized"}``. Paths the spec
defines without a handler (API Gateway's 501 stub, and ``/health``) are left
out; a handler path missing from the spec is an error, as in ``ApiStack``.

Usage::

    python scripts/onprem/gen_routes.py            # write
    python scripts/onprem/gen_routes.py --check    # exit 1 when the file is stale
"""

from __future__ import annotations

import argparse
import json
import re
import sys
from collections.abc import Iterable, Mapping
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[2]
OPENAPI_DIR = Path("smithy-generated/openapi/openapi")
SPECS = ("ControlPlaneService.openapi.json", "DataLayerService.openapi.json")
API_ROUTES_TS = Path("infra/lib/api-routes.ts")
STACKS_DIR = Path("infra/lib/stacks/services")
OUTPUT = Path("deploy/generated/routes.json")
HTTP_METHODS = ("get", "put", "post", "delete", "options", "head", "patch")

_ROUTE_ENTRY = re.compile(r'"(?P<path>/[^"]*)":\s*`/\$\{prefix\}/(?P<key>[\w/-]+)-fn-arn`')
_SSM_PARAM = re.compile(
    r"parameterName:\s*`\$\{ssmPrefix\}/(?P<key>[\w/-]+)-fn-arn`,\s*stringValue:\s*(?P<var>[\w.]+)\.functionArn"
)


class RouteError(ValueError):
    """The inputs disagree (a path, handler or package that cannot be resolved)."""


def merged_operations(specs: Iterable[Mapping[str, Any]]) -> dict[str, dict[str, bool]]:
    """Path -> {HTTP method: authorized} across the specs; the same path + method twice is an error.

    An operation is authorized unless it declares ``security: []`` (the CORS
    preflights), which API Gateway serves without calling the authorizer.
    """
    operations: dict[str, dict[str, bool]] = {}
    for spec in specs:
        for path, item in (spec.get("paths") or {}).items():
            methods = operations.setdefault(path, {})
            for method in HTTP_METHODS:
                if method not in item:
                    continue
                if method.upper() in methods:
                    raise RouteError(f"{method.upper()} {path} is defined by more than one spec")
                methods[method.upper()] = item[method].get("security") != []
    return operations


def path_handler_keys(api_routes_ts: str) -> dict[str, str]:
    """``apiSsmPathHandlers`` as path -> SSM key (``namespace/grants-api`` for ``.../grants-api-fn-arn``)."""
    found = {m["path"]: m["key"] for m in _ROUTE_ENTRY.finditer(api_routes_ts)}
    if not found:
        raise RouteError(f"no path handlers found in {API_ROUTES_TS}")
    return found


def lambda_handlers(stack_sources: Iterable[str]) -> dict[str, str]:
    """SSM key -> Python handler of the ``lambda.Function`` whose ARN the stacks publish under it."""
    handlers: dict[str, str] = {}
    for source in stack_sources:
        for param in _SSM_PARAM.finditer(source):
            name = re.escape(param["var"].removeprefix("this."))
            definition = re.search(
                rf"(?:\bthis\.|\bconst\s+){name}\b[^=;]*=\s*new\s+[\w.]+\((?:(?!new\s+[\w.]+\().)*?"
                r'handler:\s*"(?P<handler>[\w.]+)"',
                source,
                re.S,
            )
            if definition is None:
                raise RouteError(f"no handler found for the Lambda published as {param['key']}-fn-arn")
            handlers[param["key"]] = definition["handler"]
    return handlers


def package_services(root: Path) -> dict[str, str]:
    """Top-level Python module -> package directory name (the service)."""
    services: dict[str, str] = {}
    for src in sorted(root.glob("packages/*/src")):
        for module in src.iterdir():
            if module.is_dir() and (module / "__init__.py").exists():
                services[module.name] = src.parent.name
    return services


def build_routes(
    operations: Mapping[str, Mapping[str, bool]],
    path_keys: Mapping[str, str],
    handlers: Mapping[str, str],
    services: Mapping[str, str],
) -> list[dict[str, Any]]:
    """The route entries, sorted by path then method."""
    missing = sorted(p for p in path_keys if p not in operations)
    if missing:
        raise RouteError(f"handler paths are not in the OpenAPI spec: {', '.join(missing)}")
    routes: list[dict[str, Any]] = []
    for path in sorted(path_keys):
        key = path_keys[path]
        handler = handlers.get(key)
        if handler is None:
            raise RouteError(f"no Lambda is published as {key}-fn-arn (path {path})")
        service = services.get(handler.split(".", 1)[0])
        if service is None:
            raise RouteError(f"no package under packages/ provides {handler}")
        routes.extend(
            {"path": path, "method": method, "service": service, "handler": handler, "authorized": authorized}
            for method, authorized in sorted(operations[path].items())
        )
    return routes


def generate(root: Path = ROOT) -> list[dict[str, Any]]:
    """Read the inputs under ``root`` and return the route entries."""
    spec_dir = root / OPENAPI_DIR
    missing = [name for name in SPECS if not (spec_dir / name).exists()]
    if missing:
        raise RouteError(f"missing {', '.join(missing)} in {spec_dir}; run scripts/smithy-generate.sh")
    return build_routes(
        merged_operations(json.loads((spec_dir / name).read_text()) for name in SPECS),
        path_handler_keys((root / API_ROUTES_TS).read_text()),
        lambda_handlers(p.read_text() for p in sorted((root / STACKS_DIR).glob("*.ts"))),
        package_services(root),
    )


def render(routes: list[dict[str, Any]]) -> str:
    """The routes.json text."""
    return json.dumps(routes, indent=2) + "\n"


def main(argv: list[str] | None = None) -> int:
    """Write (or ``--check``) deploy/generated/routes.json."""
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0] if __doc__ else None)
    parser.add_argument("--root", type=Path, default=ROOT)
    parser.add_argument("--check", action="store_true", help="fail when the committed file is stale")
    args = parser.parse_args(argv)
    try:
        routes = generate(args.root)
    except RouteError as exc:
        print(f"gen_routes: {exc}", file=sys.stderr)
        return 2
    text = render(routes)
    output = args.root / OUTPUT
    if args.check:
        if not output.exists() or output.read_text() != text:
            print(f"gen_routes: {OUTPUT} is stale; run scripts/onprem/gen_routes.py", file=sys.stderr)
            return 1
        return 0
    output.parent.mkdir(parents=True, exist_ok=True)
    output.write_text(text)
    print(f"wrote {OUTPUT} ({len(routes)} routes)")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
