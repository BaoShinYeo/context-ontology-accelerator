#!/usr/bin/env bash
# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0
#
# Build the app chart's Secret (default name: coa-app) from the credentials the
# coa-foundation chart and its operators generated, so the two releases agree
# without hard-coded passwords. Re-run after rotating any of them.
#
#   scripts/onprem/app-secret-from-foundation.sh [namespace] [secret-name]
#
# Expects both releases in one namespace and OpenBao in dev mode (root token
# "root"), as in the values-minimal.yaml profiles.
set -euo pipefail

NS="${1:-coa}"
NAME="${2:-coa-app}"
OPENBAO_TOKEN="${OPENBAO_TOKEN:-root}"

get() { # secret key
  kubectl -n "$NS" get secret "$1" -o "jsonpath={.data.$2}" | base64 -d
}
urlencode() { python3 -c 'import sys, urllib.parse; print(urllib.parse.quote(sys.argv[1], safe=""))' "$1"; }

for s in coa-pg-coa coa-object-store coa-rabbitmq-default-user coa-litellm-masterkey coa-fuseki-admin coa-neo4j-auth; do
  until kubectl -n "$NS" get secret "$s" >/dev/null 2>&1; do echo "waiting for secret $s"; sleep 5; done
done

pg_pw="$(get coa-pg-coa password)"
mq_user="$(get coa-rabbitmq-default-user username)"
mq_pw="$(get coa-rabbitmq-default-user password)"
neo4j_auth="$(get coa-neo4j-auth NEO4J_AUTH)"

kubectl -n "$NS" create secret generic "$NAME" --dry-run=client -o yaml \
  --from-literal=COA_PG_DSN="postgresql://coa:$(urlencode "$pg_pw")@coa-pg-rw.$NS.svc:5432/coa" \
  --from-literal=COA_PGVECTOR_PASSWORD="$pg_pw" \
  --from-literal=AWS_ACCESS_KEY_ID="$(get coa-object-store AWS_ACCESS_KEY_ID)" \
  --from-literal=AWS_SECRET_ACCESS_KEY="$(get coa-object-store AWS_SECRET_ACCESS_KEY)" \
  --from-literal=COA_AMQP_URL="amqp://$(urlencode "$mq_user"):$(urlencode "$mq_pw")@coa-rabbitmq.$NS.svc:5672/" \
  --from-literal=RABBITMQ_USERNAME="$mq_user" \
  --from-literal=RABBITMQ_PASSWORD="$mq_pw" \
  --from-literal=COA_LLM_API_KEY="$(get coa-litellm-masterkey masterkey)" \
  --from-literal=COA_SPARQL_PASSWORD="$(get coa-fuseki-admin ADMIN_PASSWORD)" \
  --from-literal=COA_CYPHER_PASSWORD="${neo4j_auth#neo4j/}" \
  --from-literal=COA_OPENBAO_TOKEN="$OPENBAO_TOKEN" \
  --from-literal=OPENBAO_TOKEN="$OPENBAO_TOKEN" \
  | kubectl apply -f - >/dev/null
echo "secret $NS/$NAME written"
