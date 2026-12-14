#!/usr/bin/env bash
# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0
#
# End-to-end smoke test of an on-prem install (PROFILE=minimal dev-up.sh):
#   1. log in through Keycloak (password grant, dev realm user)
#   2. create (or reuse) a namespace
#   3. seed a demo PostgreSQL database in the cluster and register it as a source
#   4. run a query through the serve API
#   5. upload a small document and wait for its Temporal ingestion workflow
#
# Env:
#   GW            gateway base URL (default http://127.0.0.1:8080; hosts are sent
#                 as Host headers, so a `kubectl port-forward` to the Envoy
#                 service works too)
#   NAMESPACE     Kubernetes namespace of both releases (default coa)
#   COA_NS_NAME   COA namespace to create/reuse (default demo)
#   ADMIN_USER / ADMIN_PASSWORD   realm user (default admin@coa.local / coa-dev-password)
#   WAIT_S        seconds to wait for the ingestion workflow (default 1800)
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "$0")/../.." && pwd)"
GW="${GW:-http://127.0.0.1:8080}"
NAMESPACE="${NAMESPACE:-coa}"
COA_NS_NAME="${COA_NS_NAME:-demo}"
ADMIN_USER="${ADMIN_USER:-admin@coa.local}"
ADMIN_PASSWORD="${ADMIN_PASSWORD:-coa-dev-password}"
WAIT_S="${WAIT_S:-1800}"

log() { printf '\033[1;34m[smoke]\033[0m %s\n' "$*"; }
ok() { printf '\033[1;32m[smoke] PASS\033[0m %s\n' "$*"; }
die() { printf '\033[1;31m[smoke] FAIL\033[0m %s\n' "$*" >&2; exit 1; }
json() { python3 -c "import sys, json; d = json.load(sys.stdin); print(eval(sys.argv[1], {}, {'d': d}))" "$1"; }

api() { # method path [body]
  curl -sS -X "$1" -H "Host: api.coa.localhost" -H "Authorization: Bearer $TOKEN" \
    -H "Content-Type: application/json" "$GW$2" ${3:+-d "$3"}
}

# 1. Login
log "logging in as $ADMIN_USER"
TOKEN="$(curl -sS -H "Host: keycloak.coa.localhost" "$GW/realms/coa/protocol/openid-connect/token" \
  -d grant_type=password -d client_id=coa -d "username=$ADMIN_USER" -d "password=$ADMIN_PASSWORD" -d scope=openid \
  | json "d['access_token']")" || die "Keycloak login"
ok "Keycloak login (token for $(printf '%s' "$TOKEN" | cut -d. -f2 | base64 -d 2>/dev/null | json "d['email']" 2>/dev/null || echo "$ADMIN_USER"))"

# 2. Namespace
NS_ID="$(api GET /namespaces | json "next((n['namespaceId'] for n in d.get('namespaces') or d.get('items', []) if n['name'] == '$COA_NS_NAME'), '')")"
if [[ -z "$NS_ID" ]]; then
  NS_ID="$(api POST /namespaces "{\"name\":\"$COA_NS_NAME\",\"displayName\":\"Demo\",\"owner\":\"$ADMIN_USER\"}" \
    | json "d['namespace']['namespaceId']")" || die "create namespace"
fi
ok "namespace $COA_NS_NAME = $NS_ID"

# 3. Demo database + source
kubectl -n "$NAMESPACE" apply -f "$REPO_ROOT/deploy/k3d/demo-db.yaml" >/dev/null
kubectl -n "$NAMESPACE" rollout status deploy/coa-demo-db --timeout=5m >/dev/null
kubectl -n "$NAMESPACE" exec coa-openbao-0 -- sh -c "export BAO_ADDR=http://127.0.0.1:8200 BAO_TOKEN=root;
  bao secrets list | grep -q '^coa/' || bao secrets enable -path=coa kv-v2 >/dev/null;
  bao kv put -mount=coa demo-db username=coa_reader password=demo-reader-password >/dev/null &&
  bao kv metadata put -mount=coa -custom-metadata=coa:namespace=$NS_ID demo-db >/dev/null"
# A new source per run: deleting one goes through the deletion pipeline, not ported yet.
SRC_NAME="Demo sales DB $(date +%H%M%S)"
SRC_ID="$(api POST "/namespaces/$NS_ID/sources" '{"sourceType":"DATABASE","databaseSource":{"name":"'"$SRC_NAME"'",
  "jdbcConfiguration":{"engine":"POSTGRESQL","host":"coa-demo-db.'"$NAMESPACE"'.svc","port":5432,"databaseName":"demo",
  "schemaFilter":"sales","credentialSecretArn":"arn:aws:secretsmanager:us-east-1:000000000000:secret:demo-db"}}}' \
  | json "d['sourceId']")" || die "register source"
ok "database source registered: $SRC_ID"
log "waiting for the scan workflow"
for _ in $(seq 1 60); do
  src_status="$(api GET "/namespaces/$NS_ID/sources/$SRC_ID" | json "d.get('status') or d.get('source', {}).get('status')")"
  case "$src_status" in REGISTERED|SCANNING*|ENRICHING) sleep 10 ;; *) break ;; esac
done
[[ "$src_status" == SCAN_FAILED ]] && die "database scan failed (see the coa-worker logs)"
ok "database scan workflow finished: $src_status"

# 4. Query through serve
log "querying serve"
answer="$(curl -sS -m 600 -X POST -H "Host: coa.localhost" -H "Authorization: Bearer $TOKEN" -H "Content-Type: application/json" \
  "$GW/serve/invocations" -d "{\"query\":\"How many orders are there?\",\"namespace\":\"$NS_ID\"}")"
printf '%s\n' "$answer" | head -c 1200; echo
grep -q '"statusCode": 5' <<<"$answer" && die "serve query returned a server error"
ok "serve query answered"

# 5. Document ingestion through Temporal
log "uploading a document"
upload="$(api POST "/namespaces/$NS_ID/sources/upload-urls" '{"files":[{"filename":"orders-policy.txt","contentType":"text/plain"}]}')"
UPLOAD_ID="$(json "d['uploadId']" <<<"$upload")"
URL="$(json "d['uploadUrls'][0]['uploadUrl']" <<<"$upload")"
doc='Order policy. Orders above 5000 USD need approval by the finance team. Shipped orders cannot be cancelled. Acme Pte Ltd is our largest customer in Singapore.'
kubectl -n "$NAMESPACE" run "smoke-upload-$RANDOM" --rm -i --restart=Never --image=docker.io/curlimages/curl:8.17.0 --quiet -- \
  curl -sf -X PUT -H "Content-Type: text/plain" --data-binary "$doc" "$URL" || die "document upload"
DOC_ID="$(api POST "/namespaces/$NS_ID/sources" "{\"sourceType\":\"DOCUMENTS\",\"documentSource\":{\"name\":\"Order policy $RANDOM\",\"uploadId\":\"$UPLOAD_ID\"}}" \
  | json "d['sourceId']")" || die "create document source"
ok "document source $DOC_ID created"

log "waiting for the ingestion workflow (up to ${WAIT_S}s)"
deadline=$((SECONDS + WAIT_S))
while ((SECONDS < deadline)); do
  wf="$(kubectl -n "$NAMESPACE" exec deploy/coa-temporal-admintools -- temporal workflow list --namespace coa \
    --query "WorkflowType='sources-doc-ingestion-pipeline' AND WorkflowId STARTS_WITH 'ingest-$DOC_ID'" -o json 2>/dev/null || true)"
  status="$(json "d[0]['status'] if d else ''" <<<"${wf:-[]}" 2>/dev/null || true)"
  [[ -n "$status" ]] && log "workflow status: $status"
  case "$status" in
    *COMPLETED*) ok "doc ingestion workflow completed"; break ;;
    *FAILED*|*TERMINATED*|*CANCELED*|*TIMED_OUT*) die "doc ingestion workflow ended $status" ;;
  esac
  sleep 20
done
((SECONDS < deadline)) || die "doc ingestion workflow did not finish in ${WAIT_S}s"
log "source status: $(api GET "/namespaces/$NS_ID/sources/$DOC_ID" | json "d.get('status') or d.get('source', {}).get('status')")"
