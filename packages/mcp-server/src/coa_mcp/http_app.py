# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""On-prem HTTP entry point for the MCP server: ``uvicorn coa_mcp.http_app:app``.

The streamable-HTTP MCP app behind :class:`JwtVerificationMiddleware`, which
takes the place of the AgentCore Runtime inbound JWT authorizer. The tools still
verify the token themselves (``auth/claims.py``).
"""

from __future__ import annotations

from coa_common.http_authorizer import JwtVerificationMiddleware

from .server import mcp

app = JwtVerificationMiddleware(mcp.streamable_http_app())
