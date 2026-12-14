# Deploying On-Prem (Kubernetes + Helm)

This guide deploys Context Ontology Accelerator (COA) onto your own
Kubernetes cluster with open-source components only: no AWS account, no
managed cloud services. It is the on-prem counterpart of
[Deploying Context Ontology Accelerator](deploying.md), which covers the AWS
profile.

The on-prem profile has two Helm charts:

| Chart | Path | Contents |
|-------|------|----------|
| `coa-foundation` | `deploy/helm/coa-foundation` | Third-party services: PostgreSQL, S3-compatible object storage, OpenSearch, a graph store, OpenBao, Keycloak, Temporal, RabbitMQ, LiteLLM, Trino, OPA, OpenMetadata, gateway/ingress and observability |
| `coa` | `deploy/helm/coa` | The COA services, workers, batch Job templates, migrations, bootstrap, routing, NetworkPolicies and the Keycloak realm |

Every COA service reads `COA_PLATFORM=onprem` and picks the self-hosted
backend for each provider (object storage, secrets, queues, workflows,
search, graph, LLMs, policy and catalog) instead of the AWS one.

## Prerequisites

| Requirement | Version | Purpose |
|-------------|---------|---------|
| Kubernetes | 1.29+ | Target cluster (any CNCF-conformant distribution: k3s, RKE2, OpenShift, kubeadm, EKS Anywhere, ...) |
| Helm | 3.14+ | Installs both charts |
| kubectl | matching the cluster | Operations |
| A default StorageClass | — | Volumes for PostgreSQL, object storage, OpenSearch, the graph store, RabbitMQ, Temporal |
| A NetworkPolicy-enforcing CNI | — | Calico, Cilium, or k3s's built-in controller; the chart ships default-deny policies |
| Gateway API CRDs + controller, or an Ingress controller | Gateway API v1.1+ | Envoy Gateway and ingress-nginx come with `coa-foundation`; any implementation that supports `RegularExpression` path matches works |
| Container registry | — | Holds the COA images (and mirrored third-party images in air-gapped sites) |
| Docker with BuildKit (buildx) | 24+ | Builds the COA images |
| External Secrets Operator | 0.10+ (`external-secrets.io/v1`) | Optional: syncs the application Secret from OpenBao |
| GPU nodes | — | Optional: local models (Ollama, vLLM) behind LiteLLM |

For the local k3d dev loop you also need `k3d` 5.x (`brew install k3d`).

Building the images also needs the Smithy-generated clients
(`scripts/smithy-generate.sh`, which needs Java 17-24 and pnpm), exactly as
the AWS profile does.

## Sizing

Requests below are for COA plus `coa-foundation`, single-tenant, excluding
local model serving.

| Profile | Nodes | vCPU (total) | Memory (total) | Persistent storage | Notes |
|---------|-------|--------------|----------------|--------------------|-------|
| Dev (k3d on a laptop) | 1 server + 2 agents (containers) | 6 | 16 GiB | 40 GiB | `values-dev.yaml`: one replica each, no HPA/PDB |
| Small (pilot, < 50 users) | 3 workers | 24 | 96 GiB | 500 GiB SSD | Defaults: 2 replicas of every API, HPA on |
| Production (HA) | 3 control-plane + 6+ workers across 3 zones | 64+ | 256+ GiB | 2+ TiB SSD, plus backup target | 3-node OpenSearch, PostgreSQL with 2 replicas, 3-node RabbitMQ and Temporal |

Notes:

- OpenSearch and the graph store dominate memory; give OpenSearch nodes
  at least 8 GiB each and size its disk at roughly 3x the raw vector volume
  (1024-dim float vectors are 4 KiB each before replicas).
- Document preprocessing and KG-build Jobs request 2 vCPU / 4 GiB each; the
  worker runs as many as the cluster can schedule, so leave headroom or put
  them on a dedicated node pool (`jobTemplates.<name>.nodeSelector`).
- Local LLMs: a 7-8B chat model needs one 24 GiB GPU; a 70B model needs
  2-4 80 GiB GPUs. Embedding models run on CPU acceptably for small corpora.

## Components and licenses

All components are OSI-licensed. The COA images themselves are Apache-2.0.

| Component | Role in COA | License |
|-----------|-------------|---------|
| COA services (context-manager, MCP server, ontology-engine, VKG, control-plane, sources, metric-service, data-layer, workflows, web app) | The application | Apache-2.0 |
| PostgreSQL via CloudNativePG | Metadata store (replaces DynamoDB), TTL reaping, cache-invalidation notifications | PostgreSQL License / Apache-2.0 |
| SeaweedFS | S3-compatible object storage (ontology artifacts, source data, metric imports) | Apache-2.0 |
| OpenSearch (+ Dashboards) | Vector and lexical search (replaces OpenSearch Serverless) | Apache-2.0 |
| Neo4j Community | Cypher property graph for the document knowledge graph | GPL-3.0 |
| SPARQL store (for example Apache Jena Fuseki) | RDF ontology store (replaces Neptune SPARQL) | Apache-2.0 |
| Ontop | Virtual knowledge graph (SPARQL to SQL), in the VKG image | Apache-2.0 |
| OpenBao | Secrets and per-source credentials (replaces Secrets Manager) | MPL-2.0 |
| Keycloak | OIDC identity provider and broker (replaces Cognito) | Apache-2.0 |
| Temporal | Workflow orchestration (replaces Step Functions) | MIT |
| RabbitMQ (cluster operator) | Work queues with dead-letter queues (replaces SQS) | MPL-2.0 |
| LiteLLM | OpenAI-compatible model gateway and guardrail hooks (replaces Bedrock) | MIT (open-source core) |
| Ollama / vLLM | Optional local model serving | MIT / Apache-2.0 |
| Trino | Federated SQL over registered sources (replaces Athena) | Apache-2.0 |
| Open Policy Agent | Policy decision point alongside Cedar | Apache-2.0 |
| OpenMetadata | Data catalog (replaces Glue Data Catalog / DataZone) | Apache-2.0 |
| Envoy Gateway / ingress-nginx | North-south routing | Apache-2.0 |
| External Secrets Operator | Optional OpenBao to Kubernetes Secret sync | Apache-2.0 |
| OpenTelemetry Collector, Prometheus | Telemetry pipeline and metrics | Apache-2.0 |
| Grafana, Loki, Tempo | Dashboards, logs, traces | AGPL-3.0 |
| nginx (unprivileged image) | Serves the web app | BSD-2-Clause |

Neo4j Community (GPL-3.0) and the Grafana stack (AGPL-3.0) are copyleft; they
run as separate services that COA talks to over the network, and COA does
not link or redistribute them. Review them against your organization's
policy, or swap them via the foundation values.

## Install

### 1. Build (and mirror) the images

```bash
# Smithy-generated clients, needed by several images
./scripts/smithy-generate.sh

# Build every COA image and push it to your registry
TAG=0.4.0 REGISTRY=registry.example.internal/coa PUSH=1 \
  ./scripts/onprem/build-images.sh
```

The script builds twelve images: `coa-context-manager` (serve and MCP),
`coa-control-plane`, `coa-sources`, `coa-metric-service`, `coa-data-layer`,
`coa-ontology-engine`, `coa-workflows` (worker, consumers and
cache-invalidation listener), `coa-vkg`, `coa-web-app`, and the batch images
`coa-enrichment`, `coa-doc-preprocessing` and `coa-kg-build`. Set `IMAGES` to
build a subset. Behind a TLS-intercepting proxy, pass its CA bundle with
`EXTRA_CA_CERT=/path/to/ca.pem`.

For air-gapped clusters, copy every image both charts reference (COA and
third-party) into the internal registry:

```bash
./scripts/onprem/mirror-images.sh --list                 # review first
TARGET_REGISTRY=registry.example.internal/coa ./scripts/onprem/mirror-images.sh
```

### 2. Install the foundation

```bash
kubectl create namespace coa
helm dependency build deploy/helm/coa-foundation
helm upgrade --install coa-foundation deploy/helm/coa-foundation -n coa \
  -f my-foundation-values.yaml --wait --timeout 30m
```

The app chart's endpoint defaults assume the release name `coa-foundation`
in the same namespace. Installing it elsewhere is fine: set
`foundation.namespace`, or override individual values under `env`.

### 3. Provide the application Secret

COA reads its credentials from one Secret (default name `coa-app`; set
`secrets.existingSecret` to use another). Each key is the env var name:

| Key | Required | Example |
|-----|----------|---------|
| `COA_PG_DSN` | yes | `postgresql://coa:...@coa-pg-rw.coa.svc:5432/coa` |
| `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY` | yes | Object-storage (SeaweedFS) S3 credentials |
| `COA_AMQP_URL` | yes | `amqp://coa:...@coa-rabbitmq.coa.svc:5672/` |
| `COA_OPENSEARCH_PASSWORD` | yes | OpenSearch password for `COA_OPENSEARCH_USERNAME` |
| `COA_LLM_API_KEY` | no | LiteLLM virtual key |
| `COA_SPARQL_PASSWORD`, `COA_CYPHER_PASSWORD` | no | Graph store passwords |
| `COA_OPENMETADATA_TOKEN` | no | OpenMetadata bot JWT |
| `OPENBAO_TOKEN` | no | Lets the bootstrap Job configure OpenBao; omit to skip that step |
| `RABBITMQ_USERNAME`, `RABBITMQ_PASSWORD` | no | Management API user for the bootstrap Job; defaults to the user in `COA_AMQP_URL` |

Either create it yourself:

```bash
kubectl -n coa create secret generic coa-app \
  --from-literal=COA_PG_DSN='postgresql://...' \
  --from-literal=AWS_ACCESS_KEY_ID=... --from-literal=AWS_SECRET_ACCESS_KEY=... \
  --from-literal=COA_AMQP_URL='amqp://...' --from-literal=COA_OPENSEARCH_PASSWORD=...
```

or sync it from OpenBao with the External Secrets Operator: store the keys
as properties of the KV entry `coa/app` and set
`secrets.externalSecrets.enabled=true`. The chart creates a `SecretStore`
that authenticates with OpenBao's Kubernetes auth method (role
`COA_OPENBAO_K8S_ROLE`, default `coa`). On a first install that role must
already exist (the ESO sync runs before the bootstrap Job that maintains it):

```bash
bao auth enable kubernetes
bao write auth/kubernetes/config kubernetes_host=https://kubernetes.default.svc
bao policy write coa - <<'EOF'
path "coa/*" { capabilities = ["create","read","update","delete","list"] }
EOF
bao write auth/kubernetes/role/coa bound_service_account_names='*' \
  bound_service_account_namespaces=coa policies=coa ttl=1h
```

`secrets.create=true` renders a Secret from `secrets.values`; use it for dev
only.

### 4. Configure and install the app chart

Create a values file with at least your hostnames, registry and issuer:

```yaml
global:
  imageRegistry: registry.example.internal/coa
  imageTag: "0.4.0"
  environment: prod
routing:
  scheme: https
  publicPort: ""
  host: coa.example.com
  apiHost: api.coa.example.com
  gateway:
    parentRefs:
      - { name: coa-gateway, namespace: coa, sectionName: https }
env:
  COA_OIDC_ISSUER: https://login.example.com/realms/coa
  COA_S3_PUBLIC_ENDPOINT_URL: https://s3.coa.example.com
```

Then copy the SQL migrations and generated routes into the chart and install:

```bash
./scripts/onprem/sync-chart-files.sh
helm upgrade --install coa deploy/helm/coa -n coa -f my-coa-values.yaml \
  --wait --timeout 20m
```

What happens, in order:

1. **pre-install/pre-upgrade:** the application Secret (in `secrets.create`
   or ESO mode) and the SQL ConfigMap are created, then the `coa-migrate` Job
   applies `deploy/sql/*.sql` in lexical order. Each file runs once, in its
   own transaction, and is recorded in `coa_schema_migrations`.
2. The services, workers and consumers roll out.
3. **post-install/post-upgrade:** the `coa-bootstrap` Job idempotently creates
   the buckets, the OpenSearch vector index template and default index, the
   OpenBao KV mount, policy and Kubernetes auth role, the Temporal namespace,
   and the RabbitMQ quorum queues with their dead-letter queues.

Check it:

```bash
kubectl -n coa get pods -l app.kubernetes.io/instance=coa
kubectl -n coa logs job/coa-bootstrap --all-containers   # while it runs
```

### 5. Routing

`routing.mode` selects how traffic reaches COA:

- `gateway` (default): Gateway API `HTTPRoute`s attached to
  `routing.gateway.parentRefs`. The web host (`routing.host`) routes `/mcp`
  to the MCP server, `/serve` to context-manager and everything else to the
  web app. The API host (`routing.apiHost`) gets one exact or regular
  expression match per entry in `deploy/generated/routes.json`, with the HTTP
  method, so two services can share a path with different methods.
- `ingress`: `Ingress` objects for ingress-nginx (regex paths via
  `nginx.ingress.kubernetes.io/use-regex`). Ingress cannot match on method;
  a path served by two services goes to one of them, so prefer `gateway`.
- `none`: bring your own routing.

Map `routes.json` service names to chart components with
`routing.serviceAliases`; an unknown service fails the render.

### Local dev loop (k3d)

```bash
make onprem-dev-up        # cluster + foundation + images + app chart
make onprem-dev-down      # delete the cluster
make onprem-images        # rebuild images only
make onprem-lint          # helm lint/template, kubeconform, shellcheck
```

`scripts/onprem/dev-up.sh` creates the `coa-dev` cluster from
`deploy/k3d/cluster.yaml` (Traefik disabled, host ports 8080 and 8443 to
the cluster load balancer), installs `coa-foundation` with its dev values,
builds and imports the images, and installs the app chart with
`values-dev.yaml`. Steps can be skipped with `SKIP_FOUNDATION=1`,
`SKIP_BUILD=1` or `SKIP_APP=1`. If 8080 is taken, set `HTTP_PORT` (and
`HTTPS_PORT`); the chart's public URLs follow it. Behind a TLS-intercepting
proxy, set `EXTRA_CA_CERT` to its CA bundle before the cluster is first
created: the image builds and the k3s nodes' image pulls then trust it.
Browse to `http://coa.localhost:8080` and sign in as `admin@coa.local`
(password `coa-dev-password`).

## Environment variable reference

Every COA service, worker and batch Job receives the same contract from one
chart helper. Non-secret values come from `values.yaml` `env` (rendered with
`tpl`, so they can reference other values); secrets come from the
application Secret.

| Variable | Source | Default | Purpose |
|----------|--------|---------|---------|
| `COA_PLATFORM` | env | `onprem` | Selects the self-hosted provider for every backend |
| `COA_COMPONENT` | chart | component name | Identifies the workload in logs and telemetry |
| `COA_CONFIG_FILE` | env | `/etc/coa/config.json` | Mounted ConfigMap with the non-secret settings below |
| `COA_PG_DSN` | Secret | — | PostgreSQL connection URI (metadata, TTL, notifications) |
| `AWS_ENDPOINT_URL_S3` | env | SeaweedFS S3 service | In-cluster S3 endpoint for boto3 and the AWS CLI |
| `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY` | Secret | — | S3 credentials |
| `AWS_REGION` | env | `us-east-1` | Region string the S3 client signs with |
| `COA_S3_PUBLIC_ENDPOINT_URL` | env | `s3.` + `routing.host` (scheme and port from `routing`) | Endpoint used in presigned URLs handed to browsers |
| `COA_S3_ADDRESSING_STYLE` | env | `path` | `path` or `virtual` bucket addressing |
| `COA_OPENBAO_ADDR` | env | OpenBao service | Secrets backend address |
| `COA_OPENBAO_K8S_ROLE` | env | `coa` | Kubernetes auth role the pods log in with |
| `COA_OPENBAO_MOUNT` | env | `coa` | KV v2 mount for COA secrets (source credentials and so on) |
| `COA_AMQP_URL` | Secret | — | RabbitMQ connection URL |
| `COA_OPENSEARCH_AUTH` | env | `basic` | OpenSearch auth mode |
| `COA_OPENSEARCH_USERNAME` | env | `admin` | OpenSearch user |
| `COA_OPENSEARCH_PASSWORD` | Secret | — | OpenSearch password |
| `COA_OPENSEARCH_VERIFY_CERTS` | env | `false` | Verify the OpenSearch TLS certificate |
| `COA_LLM_BASE_URL` | env | LiteLLM `/v1` | OpenAI-compatible endpoint for chat and embeddings |
| `COA_LLM_API_KEY` | Secret | — | LiteLLM key |
| `COA_LLM_MODEL` | env | `coa-chat` | Main reasoning model alias |
| `COA_LLM_FAST_MODEL` | env | `coa-fast` | Low-latency model alias (routing, matching) |
| `COA_EMBED_MODEL` | env | `coa-embed` | Embedding model alias |
| `COA_EMBED_DIMENSIONS` | env | `1024` | Embedding width; must match the index mapping |
| `COA_GUARDRAIL_MODE` | env | `llm` | `llm` (LiteLLM guardrail hooks) or `off` |
| `COA_SPARQL_QUERY_URL`, `COA_SPARQL_UPDATE_URL`, `COA_SPARQL_GSP_URL` | env | Fuseki `coa` dataset | SPARQL 1.1 query, update and Graph Store Protocol endpoints |
| `COA_SPARQL_USERNAME` / `COA_SPARQL_PASSWORD` | env / Secret | `admin` / — | SPARQL store credentials |
| `COA_CYPHER_URI` | env | `bolt://...neo4j:7687` | Cypher (Bolt) endpoint |
| `COA_CYPHER_USERNAME` / `COA_CYPHER_PASSWORD` | env / Secret | `neo4j` / — | Cypher credentials |
| `COA_TRINO_HOST`, `COA_TRINO_PORT`, `COA_TRINO_USER`, `COA_TRINO_HTTP_SCHEME` | env | Trino service, `8080`, `coa`, `http` | Federated SQL engine |
| `COA_OPA_URL` | env | OPA service | Policy decision point |
| `COA_TEMPORAL_ADDRESS` | env | Temporal frontend `:7233` | Workflow service |
| `COA_TEMPORAL_NAMESPACE` | env | `coa` | Temporal namespace (created by bootstrap) |
| `COA_TEMPORAL_TASK_QUEUE` | env | `coa-main` | Task queue the worker polls |
| `COA_OPENMETADATA_URL` / `COA_OPENMETADATA_TOKEN` | env / Secret | OpenMetadata `/api` / — | Data catalog |
| `COA_OIDC_ISSUER` | env | Keycloak realm URL | Token issuer; must equal the tokens' `iss` claim |
| `COA_OIDC_AUDIENCE` | env | `coa` | Required `aud` claim |
| `COA_SERVE_URL` | env | context-manager service | Internal URL of serve |
| `COA_ONTOLOGY_ENGINE_URL` | env | ontology-engine service | Internal URL of the ontology engine |

Component-specific variables: context-manager and MCP get `SCL_MCP_MODE`
(and MCP `SCL_MCP_HOST`); each VKG instance gets `NAMESPACE`,
`ONTOLOGY_BUCKET`, `ONTOLOGY_PREFIX` and `ONTOP_JAVA_ARGS`; the web app gets
only `RUNTIME_*` variables, written to `runtime-config.json` at start
(`region`, `stage`, `authority`, `clientId`, `groupClaim`, `scope`,
`apiEndpoint`, `serveRuntimeArn`, `mcpRuntimeArn`, `version`,
`evaluatePanel`, as on AWS).

### Config file (`COA_CONFIG_FILE`)

The JSON file carries the non-secret settings the AWS profile passes as
per-service env vars, under the same names: the `SCL_*` settings
(`SCL_PROJECT_NAME`, `SCL_ENVIRONMENT`, `SCL_LOG_LEVEL`,
`SCL_S3_BUCKET_PREFIX`, `SCL_OPENSEARCH_ENDPOINT`, `SCL_SPARQL_ENDPOINT`, ...),
bucket names (`ONTOLOGY_BUCKET`, `SOURCES_DATA_BUCKET`, `OSI_BUCKET_NAME`, ...),
the vector index prefix (`OSS_INDEX_PREFIX` and its aliases), queue names,
`GROUP_CLAIM_NAME`, `CLAIMS_MAPPINGS`, `ALLOWED_ORIGIN` and the tuning knobs
(`MAX_FILE_SIZE_MB`, `BUILD_NUM_WORKERS`, ...). Add or override keys under
`config` in your values file.

Resource names follow the AWS profile's `{resourcePrefix}-{environment}-{name}`
pattern without the account suffix, so `global.resourcePrefix=coa` and
`global.environment=dev` give buckets such as `coa-dev-ontology-artifacts` and
queues such as `coa-dev-sources-db-scan-queue`.

## Identity setup

Keycloak replaces Cognito. The app chart renders a realm import ConfigMap
(`coa-keycloak-realm`) that mirrors the AWS identity stack:

- Realm `coa` with realm roles `platform-admin` and `platform-viewer`.
- Groups from `keycloak.realm.claimsMappings` (by default `Admin` with
  `platform-admin` and `Viewer` with `platform-viewer`). COA maps the
  `groups` claim to roles through `CLAIMS_MAPPINGS`, the same way the AWS
  profile's `claimsMappings` do. Namespace-level roles (owner, maintainer,
  data steward, data analyst) are granted in COA itself, as on AWS; see
  [Role & Permission Management](role-permission-management.md).
- Client `coa`: public, authorization code with PKCE (S256), redirect URIs
  `<web origin>/authenticate/*` and `<web origin>/*`.
- Client `coa-mcp`: public PKCE client for IDE integrations, redirect
  `http://localhost:9876/oauth/callback`, 24-hour access tokens.
- Both clients emit `groups` (group names, not paths), `roles` and an
  audience mapper adding `COA_OIDC_AUDIENCE`.

Mount the ConfigMap into Keycloak and start it with `--import-realm` (with
the keycloakx chart: `extraVolumes` / `extraVolumeMounts` at
`/opt/keycloak/data/import`, `command: [..., start, --import-realm]`). The
ConfigMap must be in Keycloak's namespace; install both charts in one
namespace or copy it. Import only creates the realm when it does not exist;
later changes go through the Keycloak admin console or its API.

To use your corporate directory, add it to the realm as an identity
provider (SAML 2.0 or OIDC brokering) or a user federation (LDAP / Active
Directory), and map its groups onto the `Admin`/`Viewer` groups or onto new
groups listed in `claimsMappings`. Set `COA_OIDC_ISSUER` to the realm's
public URL (`https://<keycloak-host>/realms/coa`); it must match the `iss`
claim exactly, scheme and port included. For the dev profile,
`keycloak.realm.initialAdmin` seeds `admin@coa.local` in the `Admin` group.
See also [Authentication Setup](authentication-setup.md) for how COA
consumes the claims.

## Models via LiteLLM

COA talks to one OpenAI-compatible endpoint, LiteLLM, and refers to models
by alias: `COA_LLM_MODEL` (default `coa-chat`), `COA_LLM_FAST_MODEL`
(`coa-fast`) and `COA_EMBED_MODEL` (`coa-embed`). Map the aliases to real
models in the LiteLLM config of `coa-foundation`:

```yaml
model_list:
  - model_name: coa-chat
    litellm_params:
      model: hosted_vllm/meta-llama/Llama-3.3-70B-Instruct
      api_base: http://vllm.models.svc:8000/v1
  - model_name: coa-fast
    litellm_params:
      model: ollama_chat/qwen3:8b
      api_base: http://coa-foundation-ollama.coa.svc:11434
  - model_name: coa-embed
    litellm_params:
      model: ollama/bge-m3          # 1024 dimensions
      api_base: http://coa-foundation-ollama.coa.svc:11434
```

Any provider LiteLLM supports works the same way (Azure OpenAI, an internal
OpenAI-compatible gateway, Anthropic, ...), so switching models never needs
a COA change. Guidelines:

- The chat model must support tool calling and follow JSON schemas; models
  that do not cause the ontology and NL-to-SQL steps to fail validation.
- `COA_EMBED_DIMENSIONS` must equal the embedding model's output width.
- With `COA_GUARDRAIL_MODE=llm`, COA relies on LiteLLM guardrail hooks
  (configured in LiteLLM) in place of Bedrock Guardrails. `off` disables
  them; set `config.ALLOW_NO_GUARDRAIL=true` only in dev.
- Create a LiteLLM virtual key for COA and store it as `COA_LLM_API_KEY`;
  budgets and rate limits then apply per key.

## Re-embedding

Vector indices are named `<OSS_INDEX_PREFIX>` (default namespace) and
`<OSS_INDEX_PREFIX>-<namespace>`, and a k-NN field's dimension cannot change
once an index exists. Changing the embedding model, even to one of the same
width, therefore means rebuilding the vectors. To cut over without downtime:

1. Add the new model alias to LiteLLM (for example `coa-embed-v2`).
2. In your values, set a new index prefix and the new model:

    ```yaml
    env:
      COA_EMBED_MODEL: coa-embed-v2
      COA_EMBED_DIMENSIONS: "1536"
    config:
      OSS_INDEX: coa-prod-vector-store-v2
      OSS_ONTOLOGY_INDEX: coa-prod-vector-store-v2
      OSS_INDEX_PREFIX: coa-prod-vector-store-v2
    ```

3. `helm upgrade`. The bootstrap Job creates the index template and default
   index for the new prefix; services start writing and reading the new
   indices.
4. Re-populate each namespace: re-publish its live ontology version (which
   re-indexes ontology embeddings), re-run document ingestion for document
   sources and re-sync metrics. Search returns partial results for a
   namespace until its rebuild finishes.
5. Delete the old indices: `DELETE /coa-prod-vector-store` and
   `DELETE /coa-prod-vector-store-*` on OpenSearch.

To change only the model behind an alias without touching dimensions, the
same procedure applies: old and new vectors are not comparable.

## Operations

- **Upgrades:** `helm upgrade` re-runs migrations (only new files) and the
  bootstrap Job. Both hook Jobs are deleted on success; failed runs stay for
  inspection (`kubectl logs job/coa-migrate`).
- **TTL reaping:** the `coa-ttl-reaper` CronJob runs `SELECT coa_reap_expired();`
  every five minutes (`ttlReaper.schedule`), replacing DynamoDB TTL.
- **Scaling:** the APIs, serve, MCP, ontology-engine, worker and consumers
  have HPAs on CPU; consumer groups (`consumers.groups`) are separate
  Deployments, so a busy queue group scales on its own.
- **Batch Jobs:** the worker launches enrichment, document preprocessing and
  KG-build Jobs from the `coa-job-<name>` template ConfigMaps, using its own
  RBAC Role (jobs, pods, pods/log and those ConfigMaps only).
- **Network:** every COA pod starts default-deny for ingress; COA pods may
  call each other and the gateway namespace may reach routed services. Set
  `networkPolicy.egress.restrict=true` to also confine egress to DNS, the
  namespace, the foundation namespace, the Kubernetes API and
  `networkPolicy.egress.extraCidrs` (for example an external LLM provider).
- **Backups:** back up PostgreSQL (CloudNativePG scheduled backups to object
  storage), the object-storage buckets, OpenSearch (snapshot repository),
  the graph stores, OpenBao (raft snapshots) and Keycloak's database.
  Vectors can be rebuilt (see Re-embedding); the rest cannot.

## Limitations

The on-prem profile covers the core scan, model, serve and workflow-agent
flows. These AWS-profile features are not available:

- **No Databricks SQL warehouse federation.** The Databricks connector is an
  Athena federation connector; there is no Athena on-prem.
  [Databricks SQL Warehouse Sources](databricks-sources.md) apply to the AWS
  profile only. Reach Databricks through a Trino catalog instead where your
  Trino version supports it.
- **No cross-account sources.** [Cross-Account Data Sources](cross-account-sources.md)
  rely on IAM role assumption between AWS accounts. On-prem, every source is
  reached with credentials stored in OpenBao.
- **DataZone calls are no-ops.** SageMaker Unified Studio / DataZone project
  provisioning, asset publishing and subscription grants do nothing; the
  catalog of record is OpenMetadata, and access is governed by COA's own
  Cedar policies.
- **No custom Athena connectors.** [Custom Connector Sources](custom-connector-sources.md)
  are Athena federation Lambdas; add a Trino connector instead.
- **No Bedrock-specific features.** Bedrock Guardrails, batch inference and
  AgentCore runtime/memory are replaced by LiteLLM guardrail hooks, online
  inference and in-cluster services; batch-inference cost savings do not
  apply.
- **No Glue event-driven rescans.** Rescans run on schedule or on demand.
