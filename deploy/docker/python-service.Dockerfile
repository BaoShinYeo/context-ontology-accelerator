# syntax=docker/dockerfile:1.7
# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0
#
# One image recipe for every COA Python service on the on-prem profile.
# Build context is the repo root; python-service.Dockerfile.dockerignore (next
# to this file) replaces the root .dockerignore for this build.
#
#   docker build -f deploy/docker/python-service.Dockerfile \
#     --build-arg PACKAGE=coa-control-plane \
#     --build-arg APP_MODULE=coa_control_plane.http_app:app \
#     -t coa-control-plane:dev .
#
# PACKAGE is the uv workspace member (pyproject `name`); its locked dependency
# closure from uv.lock, with the UV_EXTRAS extras (default `onprem`), is installed
# non-editable into /opt/venv, so every member built here must declare them. APP_MODULE is
# the default `uvicorn` target; workers override the command in the chart.
# Behind a TLS-intercepting proxy pass its CA bundle as a build secret:
#   --secret id=extra_ca,src=/path/to/proxy-ca.pem

ARG PYTHON_IMAGE=docker.io/library/python:3.12-slim-bookworm
ARG UV_IMAGE=ghcr.io/astral-sh/uv:0.13.4

FROM ${UV_IMAGE} AS uv

FROM ${PYTHON_IMAGE} AS build
ARG PACKAGE
ARG APP_MODULE=""
# Space-separated extras of PACKAGE to install.
ARG UV_EXTRAS="onprem"
RUN test -n "${PACKAGE}" || { echo "build arg PACKAGE is required" >&2; exit 1; }
COPY --from=uv /uv /usr/local/bin/uv
ENV UV_LINK_MODE=copy \
    UV_COMPILE_BYTECODE=1 \
    UV_PYTHON_DOWNLOADS=never \
    UV_PYTHON=/usr/local/bin/python3.12 \
    UV_PROJECT_ENVIRONMENT=/opt/venv
WORKDIR /src
COPY . .
RUN --mount=type=cache,target=/root/.cache/uv \
    --mount=type=secret,id=extra_ca,required=false \
    if [ -s /run/secrets/extra_ca ]; then \
      cat /etc/ssl/certs/ca-certificates.crt /run/secrets/extra_ca > /tmp/ca.pem; \
      export SSL_CERT_FILE=/tmp/ca.pem; \
    fi; \
    uv sync --frozen --no-dev --no-editable --package "${PACKAGE}" $(for e in ${UV_EXTRAS}; do printf -- '--extra %s ' "$e"; done) && \
    if [ -n "${APP_MODULE}" ] && ! /opt/venv/bin/python -c "import uvicorn" 2>/dev/null; then \
      echo "WARNING: ${PACKAGE} does not depend on uvicorn; installing it outside uv.lock" >&2; \
      uv pip install --python /opt/venv/bin/python "uvicorn>=0.32"; \
    fi

FROM ${PYTHON_IMAGE}
ARG PACKAGE
ARG APP_MODULE=""
ARG PORT=8080
# Space-separated Debian packages the service needs at runtime
# (e.g. default-jre-headless for the ontology-engine reasoner).
ARG EXTRA_APT_PACKAGES=""
RUN set -eu; \
    if [ -n "${EXTRA_APT_PACKAGES}" ]; then \
      apt-get update; \
      apt-get install -y --no-install-recommends ${EXTRA_APT_PACKAGES}; \
      rm -rf /var/lib/apt/lists/*; \
    fi; \
    groupadd --gid 10001 app; \
    useradd --uid 10001 --gid app --no-create-home --shell /usr/sbin/nologin app
COPY --from=build /opt/venv /opt/venv
# API route table the http_app entry points serve (scripts/onprem/gen_routes.py).
COPY deploy/generated/routes.json /app/deploy/generated/routes.json
ENV PATH=/opt/venv/bin:${PATH} \
    PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    COA_PLATFORM=onprem \
    COA_ROUTES_FILE=/app/deploy/generated/routes.json \
    APP_MODULE=${APP_MODULE} \
    PORT=${PORT}
LABEL org.opencontainers.image.title="${PACKAGE}" \
      org.opencontainers.image.licenses="Apache-2.0"
WORKDIR /app
USER 10001:10001
EXPOSE ${PORT}
CMD ["sh", "-c", "test -n \"$APP_MODULE\" || { echo 'APP_MODULE is not set; pass a command' >&2; exit 64; }; exec uvicorn \"$APP_MODULE\" --host 0.0.0.0 --port \"$PORT\""]
