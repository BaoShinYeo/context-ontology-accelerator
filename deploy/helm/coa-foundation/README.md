# coa-foundation

Umbrella Helm chart for the third-party services behind the Context Ontology
Accelerator's on-prem profile. Everything here is OSI-licensed. No MinIO,
HashiCorp Vault, FalkorDB, Memgraph or Bitnami images are used.

This chart covers infrastructure only. COA application charts are separate and
reach these services through the fixed service names listed below.

## Layout

| Path | Purpose |
| --- | --- |
| `Chart.yaml` / `Chart.lock` | Pinned upstream dependencies, each gated by `<name>.enabled` |
| `values.yaml` | Dev / small-footprint defaults (single replicas, small PVCs) |
| `values-prod.yaml` | HA overrides, layered on top of `values.yaml` |
| `templates/` | Resources this chart owns: CNPG `Cluster`/`Database`, Apache AGE cluster, `RabbitmqCluster`, Fuseki, vLLM/TEI, Trino OPA policy, Gateway/Ingress routes, generated Secrets |
| `subcharts/rabbitmq-cluster-operator` | Vendored upstream operator manifest (no non-Bitnami chart exists) |

## Dependencies and licenses

| Component | Chart (repo) | Chart version | App version | Chart license | Software license | Switch |
| --- | --- | --- | --- | --- | --- | --- |
| PostgreSQL operator | `cloudnative-pg` (cloudnative-pg.github.io/charts) | 0.30.0 | 1.31.0 | Apache-2.0 | Apache-2.0 (PostgreSQL: PostgreSQL License) | `cnpg.enabled` |
| Object store | `seaweedfs` (seaweedfs.github.io/seaweedfs/helm) | 4.57.0 | 4.57 | Apache-2.0 | Apache-2.0 | `seaweedfs.enabled` / `objectStore.provider` |
| Search | `opensearch` (opensearch-project.github.io/helm-charts) | 3.11.0 | 3.10.1 | Apache-2.0 | Apache-2.0 | `opensearch.enabled` |
| Search UI | `opensearch-dashboards` (same repo) | 3.10.0 | 3.10.0 | Apache-2.0 | Apache-2.0 | `opensearch-dashboards.enabled` |
| Property graph | `neo4j` (helm.neo4j.com/neo4j) | 2026.11.0 | 2026.11.0 Community | Apache-2.0 | GPL-3.0 (Community Edition) | `neo4j.enabled` |
| Secrets | `openbao` (openbao.github.io/openbao-helm) | 0.30.8 | 2.7.3 | MPL-2.0 | MPL-2.0 | `openbao.enabled` |
| Identity | `keycloakx` (codecentric.github.io/helm-charts) | 7.4.0 | 26.8.1 | Apache-2.0 | Apache-2.0 | `keycloak.enabled` |
| Workflows | `temporal` (go.temporal.io/helm-charts) | 1.9.0 | 1.32.3 | MIT | MIT | `temporal.enabled` |
| Messaging operator | `rabbitmq-cluster-operator` (vendored, `subcharts/`) | 2.23.3 | 2.23.3 | MPL-2.0 | MPL-2.0 (RabbitMQ: MPL-2.0) | `rabbitmq-cluster-operator.enabled`, `rabbitmq.enabled` |
| AI gateway | `litellm-helm` (oci://ghcr.io/berriai) | 1.110.4 | 1.110.4 | MIT | MIT (the `enterprise/` features are separately licensed and not enabled) | `litellm.enabled` |
| Local models | `ollama` (helm.otwld.com) | 1.97.0 | 0.40.22 | MIT | MIT | `ollama.enabled` |
| Federated SQL | `trino` (trinodb.github.io/charts) | 1.45.0 | 484 | Apache-2.0 | Apache-2.0 | `trino.enabled` |
| Policy engine | `opa-kube-mgmt` (open-policy-agent.github.io/kube-mgmt/charts) | 11.0.14 | OPA 1.19.0 | Apache-2.0 | Apache-2.0 | `opa.enabled` |
| Metadata catalog | `openmetadata` (helm.open-metadata.org) | 2.1.1 | 2.1.1 | Apache-2.0 | Apache-2.0 | `openmetadata.enabled` |
| Gateway (default) | `gateway-helm` (oci://docker.io/envoyproxy) | 1.10.1 | 1.10.1 | Apache-2.0 | Apache-2.0 | `envoy-gateway.enabled` |
| Ingress (alternative) | `ingress-nginx` (kubernetes.github.io/ingress-nginx) | 4.15.1 | 1.15.1 | Apache-2.0 | Apache-2.0 | `ingress-nginx.enabled` |
| Telemetry pipeline | `opentelemetry-collector` (open-telemetry.github.io/opentelemetry-helm-charts) | 0.184.3 | contrib 0.166.0 | Apache-2.0 | Apache-2.0 | `otel-collector.enabled` |
| Metrics | `kube-prometheus-stack` (prometheus-community.github.io/helm-charts) | 96.2.1 | operator 0.95.2 | Apache-2.0 | Apache-2.0 | `kube-prometheus-stack.enabled` |
| Logs | `loki` (grafana-community.github.io/helm-charts) | 22.0.1 | 3.7.11 | Apache-2.0 | AGPL-3.0 | `loki.enabled` |
| Traces | `tempo` (grafana-community.github.io/helm-charts) | 3.2.2 | 3.1.2 | Apache-2.0 | AGPL-3.0 | `tempo.enabled` |
| Dashboards | `grafana` (grafana-community.github.io/helm-charts) | 15.0.0 | 13.4.0 | Apache-2.0 | AGPL-3.0 | `grafana.enabled` |

Components templated in this chart, because there is no maintained upstream chart or a chart would be overkill:

| Component | Image (default) | Software license | Switch |
| --- | --- | --- | --- |
| Apache Jena Fuseki (StatefulSet) | `secoresearch/fuseki:6.3.0` (Jena 6.3.0) | Apache-2.0 | `fuseki.enabled` |
| Apache AGE (CNPG `Cluster`) | `apache/age:release_PG18_1.8.0` | Apache-2.0 | `age.enabled` |
| Shared PostgreSQL (CNPG `Cluster` + `Database`) | `ghcr.io/cloudnative-pg/postgresql:17.6` | PostgreSQL License | `postgres.enabled` |
| RabbitMQ (`RabbitmqCluster`) | operator default (official `rabbitmq`) | MPL-2.0 | `rabbitmq.enabled` |
| vLLM (Deployment, GPU) | `vllm/vllm-openai:v0.11.0` | Apache-2.0 | `vllm.enabled` |
| Text Embeddings Inference (Deployment, GPU) | `ghcr.io/huggingface/text-embeddings-inference:1.8` | Apache-2.0 | `tei.enabled` |

Notes:

- The `litellm-helm` package bundles Bitnami `postgresql` and `redis` subcharts. Both are disabled (`db.deployStandalone=false`, `redis.enabled=false`), so no Bitnami images are rendered. LiteLLM uses the shared CNPG cluster.
- kube-prometheus-stack pulls in its usual Apache-2.0 subcharts (kube-state-metrics, node-exporter, CRDs). Its bundled Grafana is turned off in favor of the standalone `grafana` dependency.
- The Grafana charts moved from `grafana.github.io` to `grafana-community.github.io`, which is why that repository is used here.
- ingress-nginx stopped receiving upstream maintenance in March 2026. Envoy Gateway is the default, and ingress-nginx is kept only as an opt-in fallback.

## Install

The CNPG and RabbitMQ operators register `failurePolicy: Fail` admission
webhooks. Their custom resources can't be created in the same apply that starts
the operators, so the first install takes two passes:

```bash
cd deploy/helm/coa-foundation
helm dependency build

# Pass 1: operators, CRDs and stateless services. Database-backed apps retry until pass 2.
helm upgrade --install coa-foundation . -n coa --create-namespace \
  -f values.yaml [-f values-prod.yaml] --set customResources.enabled=false

kubectl -n coa rollout status deploy/coa-cnpg deploy/rabbitmq-cluster-operator

# Pass 2 and every later upgrade: adds the Postgres/AGE/RabbitMQ clusters.
helm upgrade --install coa-foundation . -n coa -f values.yaml [-f values-prod.yaml]
```

Temporal schema and namespace jobs run as plain Jobs (`useHelmHooks: false`).
That way they keep retrying until Postgres is up, instead of blocking the Helm
release.

Install one release per namespace. Resource names are fixed (`coa-*`) so that
services can reach each other without templated hostnames. The RabbitMQ operator
and Envoy Gateway also create cluster-scoped objects, so install them once per
cluster.

## Service endpoints

| Service | In-cluster address |
| --- | --- |
| PostgreSQL (rw / ro) | `coa-pg-rw:5432` / `coa-pg-ro:5432` |
| Apache AGE | `coa-age-rw:5432` (db `graph`, credentials in Secret `coa-age-app`) |
| S3 | ConfigMap `coa-object-store` (`S3_ENDPOINT`, `S3_REGION`, `S3_BUCKETS`) + Secret `coa-object-store` |
| OpenBao | `http://coa-openbao:8200` |
| Keycloak | `http://coa-keycloak-http:80` |
| OpenSearch | `http://coa-opensearch-master:9200` |
| Fuseki | `http://coa-fuseki:3030` (dataset `/ds`) |
| Neo4j | `bolt://coa-neo4j:7687` |
| Temporal | `coa-temporal-frontend:7233`, UI `coa-temporal-web:8080` |
| RabbitMQ | `amqp://coa-rabbitmq:5672` (credentials in Secret `coa-rabbitmq-default-user`) |
| LiteLLM | `http://coa-litellm:4000` |
| Ollama / vLLM / TEI | `coa-ollama:11434` / `coa-vllm:8000` / `coa-tei:8080` |
| Trino | `http://coa-trino:8080` |
| OPA | `http://coa-opa:8181` |
| OpenMetadata | `http://coa-openmetadata:8585` |
| OTLP | `coa-otel-collector:4317` (gRPC) / `:4318` (HTTP) |
| Prometheus / Loki / Tempo / Grafana | `coa-kps-prometheus:9090` / `coa-loki:3100` / `coa-tempo:3200` / `coa-grafana:80` |

External hostnames are `<subdomain>.<ingress.domain>` for each enabled entry in
`ingress.routes`. They are served by Envoy Gateway (`coa-gateway`) or by
ingress-nginx.

## Generated credentials

On first install the chart generates the Secrets below. They keep their values
on upgrade (looked up from the cluster) and are annotated
`helm.sh/resource-policy: keep`:
`coa-pg-<role>` (one per `postgres.roles` entry), `coa-keycloak-admin`,
`coa-neo4j-auth`, `coa-fuseki-admin`, `coa-openmetadata` (Fernet key), and
`coa-object-store` / `coa-seaweedfs-s3-config` (S3 keys).

## Common switches

- **External Ceph RGW instead of SeaweedFS:** set `objectStore.provider=external`, `objectStore.external.endpoint`, `objectStore.external.existingSecret` (with `AWS_ACCESS_KEY_ID`/`AWS_SECRET_ACCESS_KEY`), and `seaweedfs.enabled=false`. Then repoint the Loki/Tempo S3 endpoints in `values-prod.yaml`.
- **Apache AGE instead of, or alongside, Neo4j:** set `age.enabled=true` and optionally `neo4j.enabled=false`. AGE runs as its own CNPG cluster with `shared_preload_libraries=age`, and the extension is created at bootstrap. The upstream `apache/age` image is Debian-based, which is why `postgresUID/GID` is set to 999.
- **GPU model serving:** set `vllm.enabled=true` and/or `tei.enabled=true`. Each requests `nvidia.com/gpu` (needs the NVIDIA device plugin). Add the models to `litellm.proxy_config.model_list`.
- **Laptops:** set `ollama.enabled=true`. The default LiteLLM model `local-chat` points at it.
- **Ingress:** Envoy Gateway is the default. To use ingress-nginx instead, set `envoy-gateway.enabled=false,ingress-nginx.enabled=true`.

## Production notes and known limits

- **OpenBao:** after install, run `bao operator init` on `coa-openbao-0` and unseal each pod (or configure auto-unseal through a transit/KMS seal).
- **OpenSearch** runs with the security plugin disabled in both profiles. For production, enable it with real TLS certificates and then switch OpenMetadata and Dashboards to `https` with credentials.
- **Single-instance by design:** Neo4j Community (no clustering in the GPL edition), Fuseki (TDB2 is single-writer), and Tempo (single-binary chart; switch to `tempo-distributed` to scale out).
- **Backups:** `postgres.backup` / `age.backup` are passed through to CNPG. Point them at the `cnpg-backups` bucket via the barman-cloud plugin.
- **Trino:** the OPA policy (`templates/trino-opa-policy.yaml`) grants `trinoPolicy.admins` full access and gives everyone read-only operations. Replace it with `trinoPolicy.rego` before exposing Trino.
- **OpenMetadata** runs ingestion as Kubernetes Jobs (`pipelineServiceClientConfig.type: k8s`), so no Airflow is needed. Its JWT signing keys are the image defaults, so rotate them for production.

## Validation

```bash
helm dependency build
helm lint . -f values.yaml
helm lint . -f values.yaml -f values-prod.yaml
helm template coa . -n coa -f values.yaml > /dev/null
helm template coa . -n coa -f values.yaml -f values-prod.yaml > /dev/null
```

`helm lint` reports subchart `fail` calls only as INFO, so always run `helm template` too.

To update a dependency, bump its version in `Chart.yaml`, run `helm dependency update`, re-run the validation above, and update the table in this README.
