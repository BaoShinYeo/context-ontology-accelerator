# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Basic-auth SPARQL 1.1 executor for a self-hosted store (``COA_PLATFORM=onprem``).

The on-prem counterpart of :class:`NeptuneExecutor`: the same re-checked guarded text and whole-request deadline,
posted to ``COA_SPARQL_QUERY_URL`` without Neptune's queryTimeout and joinOrder hints. Any other engine would read
those as triple patterns that match nothing. The deadline is enforced on the client side only, so the store should
carry its own query timeout (Fuseki: ``arq:queryTimeout`` in the dataset context).
"""

from __future__ import annotations

import os
from collections.abc import Mapping
from dataclasses import dataclass
from urllib.parse import urlencode

from coa_common.sparql_endpoint import SparqlEndpointConfig, SparqlEndpointConfigError

from coa_metric_graph.neptune_executor import (
    DEFAULT_ROW_CAP,
    ROW_CAP_ENV,
    Http,
    NeptuneConfigError,
    failure,
    parsed_row_cap,
    urllib_post,
)
from coa_metric_graph.remote_engine import GuardedQuery, recheck


@dataclass(frozen=True)
class SparqlEndpointExecutor:
    """Sends a guarded SELECT to one SPARQL 1.1 endpoint and returns the SPARQL 1.1 JSON results document."""

    config: SparqlEndpointConfig
    row_cap: int = DEFAULT_ROW_CAP
    http: Http = urllib_post

    def __post_init__(self) -> None:
        """Validate the row cap."""
        parsed_row_cap(str(self.row_cap))

    @classmethod
    def from_env(cls, environ: Mapping[str, str] | None = None) -> SparqlEndpointExecutor:
        """The executor the ``COA_SPARQL_*`` environment configures."""
        env = os.environ if environ is None else environ
        try:
            config = SparqlEndpointConfig.from_env(env)
        except SparqlEndpointConfigError as error:
            raise NeptuneConfigError(str(error)) from None
        return cls(config=config, row_cap=parsed_row_cap(env.get(ROW_CAP_ENV)))

    def select(self, query: GuardedQuery, timeout_seconds: float) -> bytes:
        """One POST of the re-checked guarded text, bounded by the deadline."""
        body = urlencode({"query": recheck(query)}).encode("ascii")
        headers = {
            "Content-Type": "application/x-www-form-urlencoded",
            "Accept": "application/sparql-results+json",
            **self.config.auth_headers(),
        }
        response = self.http(self.config.query_url, body, headers, timeout_seconds)
        if response.status != 200:
            raise failure(response)
        return response.body
