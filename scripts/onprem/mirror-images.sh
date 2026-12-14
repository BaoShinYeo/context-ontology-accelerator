#!/usr/bin/env bash
# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0
#
# Mirror every image the on-prem charts reference into a private registry
# (air-gapped or proxied installs).
#
#   TARGET_REGISTRY=registry.example.internal/coa scripts/onprem/mirror-images.sh
#   scripts/onprem/mirror-images.sh --list        # print the image list only
#
# Images are collected from `helm template` of the coa-foundation chart (when
# present) and the coa chart, plus EXTRA_IMAGES. Third-party images keep their
# repository path under TARGET_REGISTRY (docker.io/library/postgres:17 ->
# $TARGET_REGISTRY/library/postgres:17). COA images (no registry host) are
# pushed from the local Docker daemon, so build them first.
#
# Env:
#   TARGET_REGISTRY   destination prefix (required unless --list)
#   COA_TAG           COA image tag (default: the coa chart's appVersion)
#   FOUNDATION_VALUES / COA_VALUES  extra -f files for helm template
#   EXTRA_IMAGES      additional space-separated image refs
# Uses crane, then skopeo, then docker pull/tag/push, whichever is installed.
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "$0")/../.." && pwd)"
cd "$REPO_ROOT"

LIST_ONLY=0
[[ "${1:-}" == "--list" ]] && LIST_ONLY=1

log() { printf '\033[1;34m[mirror-images]\033[0m %s\n' "$*" >&2; }
die() { printf '\033[1;31m[mirror-images]\033[0m %s\n' "$*" >&2; exit 1; }

command -v helm >/dev/null || die "helm is required"

render_foundation() {
  local chart=deploy/helm/coa-foundation args=()
  [[ -f "$chart/Chart.yaml" ]] || return 0
  if [[ ! -d "$chart/charts" ]]; then
    log "building coa-foundation dependencies"
    helm dependency build "$chart" >&2
  fi
  [[ -n "${FOUNDATION_VALUES:-}" ]] && args+=(-f "$FOUNDATION_VALUES")
  helm template mirror "$chart" ${args[@]+"${args[@]}"}
}

render_coa() {
  local args=()
  [[ -n "${COA_VALUES:-}" ]] && args+=(-f "$COA_VALUES")
  [[ -n "${COA_TAG:-}" ]] && args+=(--set "global.imageTag=$COA_TAG")
  helm template mirror deploy/helm/coa ${args[@]+"${args[@]}"}
}

# Job template ConfigMaps embed their image: lines too, so one sed catches all.
collect() {
  { render_foundation; render_coa; } \
    | sed -nE 's/^[[:space:]]*-?[[:space:]]*image:[[:space:]]*"?([^"[:space:]]+)"?.*/\1/p'
  for i in ${EXTRA_IMAGES:-}; do echo "$i"; done
}

IMAGES="$(collect | sort -u)"
[[ -n "$IMAGES" ]] || die "no images found"

if [[ "$LIST_ONLY" == 1 ]]; then
  echo "$IMAGES"
  exit 0
fi

: "${TARGET_REGISTRY:?TARGET_REGISTRY is required, e.g. registry.example.internal/coa}"
TARGET_REGISTRY="${TARGET_REGISTRY%/}"

# Strip the source registry host (first path segment containing '.' or ':' or
# equal to localhost); bare Docker Hub names get library/.
target_ref() {
  local ref="$1" first="${1%%/*}"
  if [[ "$ref" != */* ]]; then
    echo "$TARGET_REGISTRY/$ref"
  elif [[ "$first" == *.* || "$first" == *:* || "$first" == localhost ]]; then
    echo "$TARGET_REGISTRY/${ref#*/}"
  else
    echo "$TARGET_REGISTRY/$ref"
  fi
}

is_coa_image() { [[ "$1" == coa-* ]]; }

copy() { # src dst
  if is_coa_image "$1"; then
    docker tag "$1" "$2" && docker push "$2"
  elif command -v crane >/dev/null; then
    crane copy "$1" "$2"
  elif command -v skopeo >/dev/null; then
    skopeo copy --all "docker://$1" "docker://$2"
  else
    docker pull "$1" && docker tag "$1" "$2" && docker push "$2"
  fi
}

failed=0
while read -r img; do
  [[ -n "$img" ]] || continue
  dst="$(target_ref "$img")"
  log "$img -> $dst"
  copy "$img" "$dst" || { log "FAILED: $img"; failed=$((failed + 1)); }
done <<<"$IMAGES"

log "done ($failed failure(s)). Install the coa chart with --set global.imageRegistry=$TARGET_REGISTRY"
log "and point global.toolImages.* and the foundation chart's image values at $TARGET_REGISTRY."
exit $((failed > 0))
