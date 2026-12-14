# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""The on-prem SPARQL endpoint contract (``COA_PLATFORM=onprem``).

A self-hosted SPARQL 1.1 store (Apache Jena Fuseki by default) replaces the
platform's Neptune DB catalog cluster. Fuseki serves query, update and the Graph
Store Protocol on separate URLs and authenticates with HTTP basic auth, so each
URL is configured on its own:

  COA_SPARQL_QUERY_URL     SPARQL 1.1 query endpoint (``…/<dataset>/query``)
  COA_SPARQL_UPDATE_URL    SPARQL 1.1 update endpoint (``…/<dataset>/update``)
  COA_SPARQL_GSP_URL       Graph Store Protocol endpoint (``…/<dataset>/data``)
  COA_SPARQL_USERNAME      basic-auth user (optional)
  COA_SPARQL_PASSWORD      basic-auth password

Stdlib only, so every package can read the contract without an HTTP dependency.
"""

from __future__ import annotations

import base64
import os
import re
from collections.abc import Mapping
from dataclasses import dataclass, field
from urllib.parse import quote

QUERY_URL_ENV = "COA_SPARQL_QUERY_URL"
UPDATE_URL_ENV = "COA_SPARQL_UPDATE_URL"
GSP_URL_ENV = "COA_SPARQL_GSP_URL"
USERNAME_ENV = "COA_SPARQL_USERNAME"
PASSWORD_ENV = "COA_SPARQL_PASSWORD"

NEPTUNE_QUERY_HINTS = "http://aws.amazon.com/neptune/vocab/v01/QueryHints#"


class SparqlEndpointConfigError(ValueError):
    """The on-prem SPARQL endpoint is not configured for the requested operation."""


@dataclass(frozen=True)
class SparqlEndpointConfig:
    """Where and as whom to reach the on-prem SPARQL store."""

    query_url: str
    update_url: str = ""
    gsp_url: str = ""
    username: str = ""
    password: str = field(default="", repr=False)

    @classmethod
    def from_env(cls, environ: Mapping[str, str] | None = None) -> SparqlEndpointConfig:
        """Read the ``COA_SPARQL_*`` variables.

        Raises:
            SparqlEndpointConfigError: If ``COA_SPARQL_QUERY_URL`` is unset, or a username
                is set without a password.
        """
        env = os.environ if environ is None else environ
        query_url = env.get(QUERY_URL_ENV, "").strip()
        if not query_url:
            raise SparqlEndpointConfigError(f"{QUERY_URL_ENV} is not set")
        username = env.get(USERNAME_ENV, "").strip()
        password = env.get(PASSWORD_ENV, "")
        if username and not password:
            raise SparqlEndpointConfigError(f"{PASSWORD_ENV} is required when {USERNAME_ENV} is set")
        return cls(
            query_url=query_url,
            update_url=env.get(UPDATE_URL_ENV, "").strip(),
            gsp_url=env.get(GSP_URL_ENV, "").strip(),
            username=username,
            password=password,
        )

    def require_update_url(self) -> str:
        """The update URL, or raise when updates were not configured."""
        if not self.update_url:
            raise SparqlEndpointConfigError(f"{UPDATE_URL_ENV} is not set")
        return self.update_url

    def gsp_graph_url(self, graph_uri: str) -> str:
        """The Graph Store Protocol URL of one named graph; ``"default"`` addresses the default graph."""
        if not self.gsp_url:
            raise SparqlEndpointConfigError(f"{GSP_URL_ENV} is not set")
        sep = "&" if "?" in self.gsp_url else "?"
        if graph_uri == "default":
            return f"{self.gsp_url}{sep}default"
        return f"{self.gsp_url}{sep}graph={quote(graph_uri, safe='')}"

    def auth_headers(self) -> dict[str, str]:
        """The basic-auth ``Authorization`` header, or none without a username."""
        if not self.username:
            return {}
        token = base64.b64encode(f"{self.username}:{self.password}".encode()).decode("ascii")
        return {"Authorization": f"Basic {token}"}


_PREFIX_DECL = re.compile(
    r"PREFIX\s+([A-Za-z][\w.-]*)?\s*:\s*<" + re.escape(NEPTUNE_QUERY_HINTS) + r">\s*",
    re.IGNORECASE,
)
_HINT_OBJECT = r'(?:\d+|"[^"\\\n]*")'


def strip_neptune_query_hints(sparql: str) -> str:
    """Remove the Neptune query-hint triples and their prefix declarations.

    Neptune reads ``hint:Query hint:queryTimeout 8000 .`` (and ``joinOrder``) as an
    instruction; every other SPARQL 1.1 engine reads it as a triple pattern that matches
    nothing, which empties the whole result. The guards that add these hints refuse any
    query that names the hint vocabulary itself, so only their own hints match here.
    """
    names = {m.group(1) or "" for m in _PREFIX_DECL.finditer(sparql)}
    text = _PREFIX_DECL.sub("", sparql)
    terms = [f"<{re.escape(NEPTUNE_QUERY_HINTS)}{{local}}>"]
    terms += [f"(?<![\\w.\\-:]){re.escape(name)}:{{local}}" for name in sorted(names)]
    subject = "|".join(t.format(local="Query") for t in terms)
    predicate = "|".join(t.format(local=r"[A-Za-z]+") for t in terms)
    hint = re.compile(rf"(?:{subject})\s+(?:{predicate})\s+{_HINT_OBJECT}\s*\.?")
    return hint.sub(" ", text)
