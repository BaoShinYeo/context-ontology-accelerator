#!/usr/bin/env bash
# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0
#
# Build the COA images for the on-prem profile (deploy/helm/coa).
#
#   scripts/onprem/build-images.sh                 # every image, tag "dev"
#   IMAGES="coa-control-plane coa-web-app" scripts/onprem/build-images.sh
#   TAG=0.4.0 REGISTRY=registry.example.internal/coa PUSH=1 scripts/onprem/build-images.sh
#   K3D_CLUSTER=coa-dev scripts/onprem/build-images.sh   # also import into k3d
#
# Env:
#   TAG             image tag (default: dev)
#   REGISTRY        prefix for image names, e.g. registry.example.internal/coa
#   PLATFORM        docker --platform (default: the host's)
#   PUSH=1          push after building (needs REGISTRY)
#   IMAGES          space-separated subset of the names below
#   EXTRA_CA_CERT   PEM bundle of a TLS-intercepting proxy, passed as a build secret
#   K3D_CLUSTER     import the built images into this k3d cluster
#   WORKFLOWS_PACKAGE  uv package for the worker/consumer image (default: coa-workflows)
#   SMITHY_GENERATED_FROM  copy smithy-generated/ from another checkout when missing
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "$0")/../.." && pwd)"
cd "$REPO_ROOT"

TAG="${TAG:-dev}"
REGISTRY="${REGISTRY:-}"
PUSH="${PUSH:-0}"
WORKFLOWS_PACKAGE="${WORKFLOWS_PACKAGE:-coa-workflows}"

ALL_IMAGES="coa-context-manager coa-control-plane coa-sources coa-metric-service coa-data-layer
coa-ontology-engine coa-workflows coa-vkg coa-web-app coa-enrichment coa-doc-preprocessing coa-kg-build"
IMAGES="${IMAGES:-$ALL_IMAGES}"

log() { printf '\033[1;34m[build-images]\033[0m %s\n' "$*"; }
warn() { printf '\033[1;33m[build-images]\033[0m %s\n' "$*" >&2; }
die() { printf '\033[1;31m[build-images]\033[0m %s\n' "$*" >&2; exit 1; }

command -v docker >/dev/null || die "docker is required"
docker buildx version >/dev/null 2>&1 || die "docker buildx (BuildKit) is required"

# The ontology-engine, control-plane, metric-service and sources members and
# the web app's API clients are generated from the Smithy models.
ensure_smithy() {
  [[ -d smithy-generated/control-plane-python-server ]] && return 0
  if [[ -n "${SMITHY_GENERATED_FROM:-}" ]]; then
    log "copying smithy-generated/ from $SMITHY_GENERATED_FROM"
    rsync -a --exclude node_modules "$SMITHY_GENERATED_FROM/" smithy-generated/
  else
    log "smithy-generated/ missing; running scripts/smithy-generate.sh (needs Java 17 + pnpm)"
    ./scripts/smithy-generate.sh
  fi
}

# name -> "kind|dockerfile|context|build-args..."
recipe() {
  local py="python|deploy/docker/python-service.Dockerfile|."
  case "$1" in
    coa-context-manager) echo "$py|PACKAGE=coa-mcp" ;;  # serve + MCP in one image
    coa-control-plane)   echo "$py|PACKAGE=coa-control-plane|APP_MODULE=coa_control_plane.http_app:app" ;;
    coa-sources)         echo "$py|PACKAGE=coa-sources|APP_MODULE=coa_sources.http_app:app|UV_EXTRAS=onprem-api" ;;
    coa-metric-service)  echo "$py|PACKAGE=coa-metrics|APP_MODULE=coa_metrics.http_app:app" ;;
    coa-data-layer)      echo "$py|PACKAGE=coa-data-layer|APP_MODULE=coa_data_layer.http_app:app" ;;
    coa-ontology-engine) echo "$py|PACKAGE=coa-ontology|APP_MODULE=coa_ontology.main:app|PORT=8001|EXTRA_APT_PACKAGES=default-jre-headless" ;;
    coa-workflows)       echo "$py|PACKAGE=$WORKFLOWS_PACKAGE" ;;
    coa-vkg)             echo "docker|packages/vkg/Dockerfile|packages/vkg" ;;
    coa-web-app)         echo "docker|deploy/docker/web-app.Dockerfile|." ;;
    coa-enrichment)      echo "docker|packages/sources/database/enrichment/Dockerfile|.|COA_EXTRAS=onprem" ;;
    coa-doc-preprocessing) echo "docker|packages/sources/documents/preprocessing/Dockerfile|.|COA_EXTRAS=onprem" ;;
    coa-kg-build)        echo "docker|packages/sources/documents/kg-build/Dockerfile|.|COA_EXTRAS=onprem" ;;
    *) return 1 ;;
  esac
}

in_uv_lock() { grep -q "^name = \"$1\"$" uv.lock; }

ensure_smithy

built=()
for name in $IMAGES; do
  spec="$(recipe "$name")" || die "unknown image '$name' (known: ${ALL_IMAGES//$'\n'/ })"
  IFS='|' read -r -a parts <<<"$spec"
  kind="${parts[0]}" dockerfile="${parts[1]}" context="${parts[2]}"
  ref="${REGISTRY:+${REGISTRY%/}/}$name:$TAG"

  args=(build -f "$dockerfile" -t "$ref" --label "org.opencontainers.image.version=$TAG")
  [[ -n "${PLATFORM:-}" ]] && args+=(--platform "$PLATFORM")
  [[ -n "${EXTRA_CA_CERT:-}" ]] && args+=(--secret "id=extra_ca,src=$EXTRA_CA_CERT")
  for ((i = 3; i < ${#parts[@]}; i++)); do
    args+=(--build-arg "${parts[$i]}")
    if [[ "$kind" == python && "${parts[$i]}" == PACKAGE=* ]] && ! in_uv_lock "${parts[$i]#PACKAGE=}"; then
      warn "skipping $name: uv package '${parts[$i]#PACKAGE=}' is not in uv.lock yet"
      continue 2
    fi
  done

  log "building $ref ($dockerfile)"
  DOCKER_BUILDKIT=1 docker "${args[@]}" "$context"
  built+=("$ref")
  if [[ "$PUSH" == 1 ]]; then
    [[ -n "$REGISTRY" ]] || die "PUSH=1 needs REGISTRY"
    docker push "$ref"
  fi
done

if [[ -n "${K3D_CLUSTER:-}" && ${#built[@]} -gt 0 ]]; then
  log "importing ${#built[@]} image(s) into k3d cluster $K3D_CLUSTER"
  k3d image import -c "$K3D_CLUSTER" "${built[@]}"
fi

log "built: ${built[*]:-none}"
