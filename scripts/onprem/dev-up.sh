#!/usr/bin/env bash
# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0
#
# Local on-prem dev loop on k3d:
#   1. create the k3d cluster (deploy/k3d/cluster.yaml) unless it exists
#   2. install deploy/helm/coa-foundation (two passes on first install: the
#      operators must be running before their custom resources are applied)
#   3. build the COA images and import them into the cluster
#   4. install deploy/helm/coa
#
# Env:
#   CLUSTER          k3d cluster name (default: coa-dev)
#   HTTP_PORT / HTTPS_PORT  host ports for the cluster load balancer (8080 / 8443)
#   NAMESPACE        namespace for both releases (default: coa)
#   PROFILE          dev (default) or minimal: minimal uses both charts'
#                    values-minimal.yaml, one k3d node, and builds the app
#                    Secret from the foundation's generated credentials
#   K3D_AGENTS       k3d agent nodes (default: 2; 0 with PROFILE=minimal)
#   FLANNEL_BACKEND  k3s flannel backend (default: vxlan). Use host-gw where the
#                    kernel has no vxlan support ("failed to create vxlan device")
#   SKIP_FOUNDATION=1 / SKIP_BUILD=1 / SKIP_APP=1   skip a step
#   IMAGES           subset of images to build (see build-images.sh)
#   EXTRA_CA_CERT    proxy CA bundle (Zscaler etc.): trusted by image builds and
#                    by the k3s nodes' image pulls (applied at cluster creation)
#   COA_VALUES       extra values file for the app chart
#   FOUNDATION_VALUES  extra values file for the foundation chart
#   HELM_TIMEOUT     helm --timeout (default: 20m)
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "$0")/../.." && pwd)"
cd "$REPO_ROOT"

CLUSTER="${CLUSTER:-coa-dev}"
NAMESPACE="${NAMESPACE:-coa}"
HTTP_PORT="${HTTP_PORT:-8080}"
HTTPS_PORT="${HTTPS_PORT:-8443}"
HELM_TIMEOUT="${HELM_TIMEOUT:-20m}"
PROFILE="${PROFILE:-dev}"
FOUNDATION_CHART=deploy/helm/coa-foundation
APP_CHART=deploy/helm/coa

log() { printf '\033[1;34m[dev-up]\033[0m %s\n' "$*"; }
die() { printf '\033[1;31m[dev-up]\033[0m %s\n' "$*" >&2; exit 1; }

case "$PROFILE" in
  dev) K3D_AGENTS="${K3D_AGENTS:-2}" ;;
  minimal) K3D_AGENTS="${K3D_AGENTS:-0}" ;;
  *) die "PROFILE must be dev or minimal, got '$PROFILE'" ;;
esac

for tool in docker k3d helm kubectl; do
  command -v "$tool" >/dev/null || die "$tool is required (brew install $tool)"
done
docker info >/dev/null 2>&1 || die "docker daemon is not running"

# 1. Cluster
if grep -q "\"name\":\"$CLUSTER\"" <<<"$(k3d cluster list -o json)"; then
  log "k3d cluster $CLUSTER exists"
  k3d cluster start "$CLUSTER" >/dev/null 2>&1 || true
else
  log "creating k3d cluster $CLUSTER (http :$HTTP_PORT, https :$HTTPS_PORT, $K3D_AGENTS agent(s))"
  cfg="$(mktemp)"
  trap 'rm -f "$cfg"' EXIT
  sed -e "s/- port: 8080:80/- port: $HTTP_PORT:80/" -e "s/- port: 8443:443/- port: $HTTPS_PORT:443/" \
    -e "s/^agents: .*/agents: $K3D_AGENTS/" deploy/k3d/cluster.yaml >"$cfg"
  ca_args=()
  # containerd in the k3s nodes reads every file in /etc/ssl/certs, so this is
  # enough for image pulls through a TLS-intercepting proxy.
  if [[ -n "${EXTRA_CA_CERT:-}" ]]; then
    ca_args=(--volume "$(cd "$(dirname "$EXTRA_CA_CERT")" && pwd)/$(basename "$EXTRA_CA_CERT"):/etc/ssl/certs/coa-extra-ca.pem@all")
  fi
  if [[ -n "${FLANNEL_BACKEND:-}" ]]; then
    ca_args+=(--k3s-arg "--flannel-backend=$FLANNEL_BACKEND@server:*")
  fi
  k3d cluster create "$CLUSTER" --config "$cfg" ${ca_args[@]+"${ca_args[@]}"}
fi
kubectl config use-context "k3d-$CLUSTER" >/dev/null
kubectl create namespace "$NAMESPACE" --dry-run=client -o yaml | kubectl apply -f - >/dev/null

# 2. Foundation
if [[ "${SKIP_FOUNDATION:-0}" != 1 ]]; then
  log "building coa-foundation chart dependencies"
  # `helm dependency build` needs every https repository registered.
  i=0
  for repo in $(grep -oE 'repository: https://[^ ]+' "$FOUNDATION_CHART/Chart.yaml" | awk '{print $2}' | sort -u); do
    i=$((i + 1))
    helm repo add "coa-dep-$i" "$repo" --force-update >/dev/null
  done
  helm dependency build "$FOUNDATION_CHART" >/dev/null
  fvals=()
  for f in "$FOUNDATION_CHART/values-dev.yaml" "$FOUNDATION_CHART/values-k3d.yaml"; do
    [[ -f "$f" ]] && fvals+=(-f "$f")
  done
  [[ "$PROFILE" == minimal ]] && fvals+=(-f "$FOUNDATION_CHART/values-minimal.yaml")
  [[ -n "${FOUNDATION_VALUES:-}" ]] && fvals+=(-f "$FOUNDATION_VALUES")
  if ! helm status coa-foundation -n "$NAMESPACE" >/dev/null 2>&1; then
    log "installing coa-foundation, pass 1 of 2 (operators, no custom resources)"
    # No --wait: Temporal, Keycloak and LiteLLM need the Postgres cluster pass 2 creates.
    helm install coa-foundation "$FOUNDATION_CHART" -n "$NAMESPACE" \
      ${fvals[@]+"${fvals[@]}"} --set customResources.enabled=false --timeout "$HELM_TIMEOUT"
    for op in coa-cnpg rabbitmq-cluster-operator; do
      kubectl -n "$NAMESPACE" rollout status "deployment/$op" --timeout="$HELM_TIMEOUT"
    done
  fi
  log "installing coa-foundation (custom resources)"
  helm upgrade coa-foundation "$FOUNDATION_CHART" -n "$NAMESPACE" \
    ${fvals[@]+"${fvals[@]}"} --wait --timeout "$HELM_TIMEOUT"
fi

# 3. Images
if [[ "${SKIP_BUILD:-0}" != 1 ]]; then
  TAG=dev K3D_CLUSTER="$CLUSTER" ./scripts/onprem/build-images.sh
fi

# 4. App
if [[ "${SKIP_APP:-0}" != 1 ]]; then
  ./scripts/onprem/sync-chart-files.sh
  if [[ "$PROFILE" == minimal ]]; then
    ./scripts/onprem/app-secret-from-foundation.sh "$NAMESPACE"
    avals=(-f "$APP_CHART/values-minimal.yaml")
  else
    avals=(-f "$APP_CHART/values-dev.yaml")
  fi
  avals+=(--set "routing.publicPort=$HTTP_PORT")
  [[ -n "${COA_VALUES:-}" ]] && avals+=(-f "$COA_VALUES")
  log "installing coa"
  helm upgrade --install coa "$APP_CHART" -n "$NAMESPACE" "${avals[@]}" --wait --timeout "$HELM_TIMEOUT"
  # Keycloak imports the realm ConfigMap the app chart just created on start.
  if kubectl -n "$NAMESPACE" get statefulset coa-keycloak >/dev/null 2>&1; then
    log "restarting Keycloak to import the realm"
    kubectl -n "$NAMESPACE" rollout restart statefulset coa-keycloak >/dev/null
    kubectl -n "$NAMESPACE" rollout status statefulset coa-keycloak --timeout=10m
  fi
fi

log "done. Web app: http://coa.localhost:$HTTP_PORT  API: http://api.coa.localhost:$HTTP_PORT"
log "kubectl -n $NAMESPACE get pods"
