#!/bin/sh
# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0
#
# Write runtime-config.json from RUNTIME_* env vars (run by the nginx image
# entrypoint before nginx starts). Keys mirror buildRuntimeConfig in
# infra/lib/stacks/foundation/web-stack.ts: empty optional values are omitted
# and evaluatePanel is emitted only when "true".
set -eu

out="${RUNTIME_CONFIG_PATH:-/usr/share/nginx/html/runtime-config.json}"

: "${RUNTIME_AUTHORITY:?RUNTIME_AUTHORITY (OIDC issuer URL) is required}"
: "${RUNTIME_CLIENT_ID:?RUNTIME_CLIENT_ID is required}"

json_str() { printf '"%s"' "$(printf '%s' "$1" | sed -e 's/\\/\\\\/g' -e 's/"/\\"/g' | tr -d '\n\r\t')"; }

body=""
field() { # key value [required]
  if [ -n "$2" ] || [ "${3:-}" = required ]; then
    body="${body:+$body,
}  \"$1\": $(json_str "$2")"
  fi
}

field region "${RUNTIME_REGION:-us-east-1}" required
field stage "${RUNTIME_STAGE:-dev}" required
field authority "$RUNTIME_AUTHORITY" required
field clientId "$RUNTIME_CLIENT_ID" required
field groupClaim "${RUNTIME_GROUP_CLAIM:-}"
field scope "${RUNTIME_SCOPE:-}"
field apiEndpoint "${RUNTIME_API_ENDPOINT:-}"
field serveRuntimeArn "${RUNTIME_SERVE_RUNTIME_ARN:-}"
field mcpRuntimeArn "${RUNTIME_MCP_RUNTIME_ARN:-}"
field version "${RUNTIME_VERSION:-}"
if [ "${RUNTIME_EVALUATE_PANEL:-false}" = true ]; then
  body="$body,
  \"evaluatePanel\": true"
fi

printf '{\n%s\n}\n' "$body" > "$out"
echo "40-coa-runtime-config: wrote $out"
