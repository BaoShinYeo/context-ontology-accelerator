# syntax=docker/dockerfile:1.7
# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0
#
# COA web app for the on-prem profile: the Vite build served by unprivileged
# nginx on :8080. runtime-config.json is written from RUNTIME_* env vars at
# container start (keys mirror buildRuntimeConfig in
# infra/lib/stacks/foundation/web-stack.ts), so one image serves any cluster.
#
#   docker build -f deploy/docker/web-app.Dockerfile -t coa-web-app:dev .
#
# Needs smithy-generated/*-typescript-client (scripts/smithy-generate.sh).
# Behind a TLS-intercepting proxy: --secret id=extra_ca,src=/path/to/proxy-ca.pem

ARG NODE_IMAGE=docker.io/library/node:22-bookworm-slim
ARG NGINX_IMAGE=docker.io/nginxinc/nginx-unprivileged:1.29-alpine
ARG PNPM_VERSION=10.34.5

FROM ${NODE_IMAGE} AS build
ARG PNPM_VERSION
WORKDIR /src
COPY . .
RUN --mount=type=cache,target=/root/.local/share/pnpm/store \
    --mount=type=secret,id=extra_ca,required=false \
    if [ -s /run/secrets/extra_ca ]; then export NODE_EXTRA_CA_CERTS=/run/secrets/extra_ca; fi; \
    npm install -g "pnpm@${PNPM_VERSION}" && \
    pnpm install --frozen-lockfile --filter "coa-web-app..." && \
    pnpm --filter "coa-web-app..." run build

FROM ${NGINX_IMAGE}
USER root
RUN rm -rf /usr/share/nginx/html/* && \
    chown -R 101:101 /usr/share/nginx/html
COPY deploy/docker/web-app/nginx.conf /etc/nginx/conf.d/default.conf
COPY --chmod=0755 deploy/docker/web-app/40-coa-runtime-config.sh /docker-entrypoint.d/40-coa-runtime-config.sh
COPY --from=build --chown=101:101 /src/packages/web-app/dist/ /usr/share/nginx/html/
LABEL org.opencontainers.image.title="coa-web-app" \
      org.opencontainers.image.licenses="Apache-2.0"
USER 101
EXPOSE 8080
