#!/usr/bin/env bash
# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0
#
# Copy the SQL migrations (deploy/sql/*.sql) and the generated API routes
# (deploy/generated/routes.json) into the app chart, which cannot read files
# outside its own directory. Run before `helm install/upgrade/package`.
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "$0")/../.." && pwd)"
DEST="$REPO_ROOT/deploy/helm/coa/files/generated"

rm -rf "$DEST/sql" "$DEST/routes.json"
mkdir -p "$DEST/sql"

shopt -s nullglob
sql=("$REPO_ROOT"/deploy/sql/*.sql)
if ((${#sql[@]})); then
  cp "${sql[@]}" "$DEST/sql/"
fi
echo "sync-chart-files: ${#sql[@]} SQL migration(s)"

if [[ -f "$REPO_ROOT/deploy/generated/routes.json" ]]; then
  cp "$REPO_ROOT/deploy/generated/routes.json" "$DEST/routes.json"
  echo "sync-chart-files: routes.json copied"
else
  echo "sync-chart-files: no deploy/generated/routes.json (API host gets no routes)"
fi
