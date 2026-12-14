#!/usr/bin/env bash
# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0
#
# Tear down the local k3d dev cluster created by dev-up.sh (all data is lost).
#   KEEP_CLUSTER=1  uninstall the releases but keep the cluster
set -euo pipefail

CLUSTER="${CLUSTER:-coa-dev}"
NAMESPACE="${NAMESPACE:-coa}"

log() { printf '\033[1;34m[dev-down]\033[0m %s\n' "$*"; }

if ! grep -q "\"name\":\"$CLUSTER\"" <<<"$(k3d cluster list -o json 2>/dev/null)"; then
  log "k3d cluster $CLUSTER does not exist"
  exit 0
fi

if [[ "${KEEP_CLUSTER:-0}" == 1 ]]; then
  kubectl config use-context "k3d-$CLUSTER" >/dev/null
  for release in coa coa-foundation; do
    helm uninstall "$release" -n "$NAMESPACE" --wait 2>/dev/null && log "uninstalled $release" || true
  done
  exit 0
fi

log "deleting k3d cluster $CLUSTER"
k3d cluster delete "$CLUSTER"
