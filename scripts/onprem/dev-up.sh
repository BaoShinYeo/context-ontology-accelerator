#!/usr/bin/env bash
# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0
#
# Local on-prem dev loop on k3d:
#   1. create the k3d cluster (deploy/k3d/cluster.yaml) unless it exists
#   2. install deploy/helm/coa-foundation with its dev values, when present
#   3. build the COA images and import them into the cluster
#   4. install deploy/helm/coa with values-dev.yaml
#
# Env:
#   CLUSTER          k3d cluster name (default: coa-dev)
#   HTTP_PORT / HTTPS_PORT  host ports for the cluster load balancer (8080 / 8443)
#   NAMESPACE        namespace for both releases (default: coa)
#   SKIP_FOUNDATION=1 / SKIP_BUILD=1 / SKIP_APP=1   skip a step
#   IMAGES           subset of images to build (see build-images.sh)
#   EXTRA_CA_CERT    proxy CA bundle (Zscaler etc.): trusted by image builds and
#                    by the k3s nodes' image pulls (applied at cluster creation)
#   COA_VALUES       extra values file for the app chart
#   HELM_TIMEOUT     helm --timeout (default: 20m)
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "$0")/../.." && pwd)"
cd "$REPO_ROOT"

CLUSTER="${CLUSTER:-coa-dev}"
NAMESPACE="${NAMESPACE:-coa}"
HTTP_PORT="${HTTP_PORT:-8080}"
HTTPS_PORT="${HTTPS_PORT:-8443}"
HELM_TIMEOUT="${HELM_TIMEOUT:-20m}"
FOUNDATION_CHART=deploy/helm/coa-foundation
APP_CHART=deploy/helm/coa

log() { printf '\033[1;34m[dev-up]\033[0m %s\n' "$*"; }
die() { printf '\033[1;31m[dev-up]\033[0m %s\n' "$*" >&2; exit 1; }

for tool in docker k3d helm kubectl; do
  command -v "$tool" >/dev/null || die "$tool is required (brew install $tool)"
done
docker info >/dev/null 2>&1 || die "docker daemon is not running"

# 1. Cluster
if grep -q "\"name\":\"$CLUSTER\"" <<<"$(k3d cluster list -o json)"; then
  log "k3d cluster $CLUSTER exists"
  k3d cluster start "$CLUSTER" >/dev/null 2>&1 || true
else
  log "creating k3d cluster $CLUSTER (http :$HTTP_PORT, https :$HTTPS_PORT)"
  cfg="$(mktemp)"
  trap 'rm -f "$cfg"' EXIT
  sed -e "s/- port: 8080:80/- port: $HTTP_PORT:80/" -e "s/- port: 8443:443/- port: $HTTPS_PORT:443/" \
    deploy/k3d/cluster.yaml >"$cfg"
  ca_args=()
  # containerd in the k3s nodes reads every file in /etc/ssl/certs, so this is
  # enough for image pulls through a TLS-intercepting proxy.
  if [[ -n "${EXTRA_CA_CERT:-}" ]]; then
    ca_args=(--volume "$(cd "$(dirname "$EXTRA_CA_CERT")" && pwd)/$(basename "$EXTRA_CA_CERT"):/etc/ssl/certs/coa-extra-ca.pem@all")
  fi
  k3d cluster create "$CLUSTER" --config "$cfg" ${ca_args[@]+"${ca_args[@]}"}
fi
kubectl config use-context "k3d-$CLUSTER" >/dev/null
kubectl create namespace "$NAMESPACE" --dry-run=client -o yaml | kubectl apply -f - >/dev/null

# 2. Foundation (built on a separate branch; optional here)
if [[ "${SKIP_FOUNDATION:-0}" != 1 && -f "$FOUNDATION_CHART/Chart.yaml" ]]; then
  log "installing coa-foundation"
  helm dependency build "$FOUNDATION_CHART" >/dev/null
  fvals=()
  for f in "$FOUNDATION_CHART/values-dev.yaml" "$FOUNDATION_CHART/values-k3d.yaml"; do
    [[ -f "$f" ]] && fvals+=(-f "$f")
  done
  helm upgrade --install coa-foundation "$FOUNDATION_CHART" -n "$NAMESPACE" \
    ${fvals[@]+"${fvals[@]}"} --wait --timeout "$HELM_TIMEOUT"
elif [[ "${SKIP_FOUNDATION:-0}" != 1 ]]; then
  log "no $FOUNDATION_CHART yet; installing the app chart without its dependencies"
fi

# 3. Images
if [[ "${SKIP_BUILD:-0}" != 1 ]]; then
  TAG=dev K3D_CLUSTER="$CLUSTER" ./scripts/onprem/build-images.sh
fi

# 4. App
if [[ "${SKIP_APP:-0}" != 1 ]]; then
  ./scripts/onprem/sync-chart-files.sh
  avals=(-f "$APP_CHART/values-dev.yaml" --set "routing.publicPort=$HTTP_PORT")
  [[ -n "${COA_VALUES:-}" ]] && avals+=(-f "$COA_VALUES")
  wait_flag=(--wait)
  # Without the foundation the hooks would wait on services that do not exist,
  # and the Gateway API CRDs (from Envoy Gateway) are missing.
  if [[ ! -f "$FOUNDATION_CHART/Chart.yaml" ]]; then
    avals+=(--set migrations.enabled=false --set bootstrap.enabled=false --set routing.mode=none)
    wait_flag=()
  fi
  log "installing coa"
  helm upgrade --install coa "$APP_CHART" -n "$NAMESPACE" "${avals[@]}" \
    ${wait_flag[@]+"${wait_flag[@]}"} --timeout "$HELM_TIMEOUT"
fi

log "done. Web app: http://coa.localhost:$HTTP_PORT  API: http://api.coa.localhost:$HTTP_PORT"
log "kubectl -n $NAMESPACE get pods"
