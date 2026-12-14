---
name: On-prem open-source stack
overview: Make the Context Ontology Accelerator deployable on-prem on Kubernetes by adding config-selectable open-source backends alongside the existing AWS ones. AWS-managed services are replaced with self-hosted OSS equivalents behind existing or new abstraction seams, and a LiteLLM gateway handles models. The first deliverable is a Lavish review page of this plan for your annotations.
todos:
  - id: lavish-review
    content: Build .lavish/onprem-migration-plan.html (mapping, Mermaid architecture, risk register, phases, decision inputs) and run the lavish-axi review loop
    status: pending
  - id: platform-seam
    content: Add COA_PLATFORM setting and provider factories (DAO, S3, secrets, config, message bus) in libs/common
    status: pending
  - id: helm-foundation
    content: Create Helm charts for the OSS foundation services and a k3d/kind dev cluster
    status: pending
  - id: postgres-dao
    content: Implement PostgresDAO + DynamoDB-expression translator; port dynamo_store.py, idempotency.py, outbox for Streams
    status: pending
  - id: compute-adapters
    content: HTTP adapter for Lambda-only packages; ingress routes generated from Smithy OpenAPI; authorizer middleware
    status: pending
  - id: temporal-pipelines
    content: Port 5 Step Functions + schedules to Temporal workflows; Fargate tasks to K8s Jobs; SQS/EventBridge to RabbitMQ
    status: pending
  - id: ai-gateway
    content: OpenAICompatLLMClient, LiteLLM embeddings, Strands LiteLLMModel, guardrails, OCR, re-embed job, eval harness
    status: pending
  - id: graph-stores
    content: FusekiGraphStore + property-graph store, graphrag config, replace Neptune-specific calls and loader
    status: pending
  - id: data-platform
    content: TrinoQueryExecutor, catalog, OPA/Ranger access control, OpenMetadata MetadataStoreClient, connector migration
    status: pending
  - id: package-docs
    content: Umbrella Helm chart, air-gapped image mirroring, on-prem deploy guide, testcontainers integration + e2e tests
    status: pending
isProject: false
---

# On-prem, open-source deployment for the Context Ontology Accelerator (COA)

## Decisions (confirmed)
- **Pluggable backends.** AWS stays a supported profile. A new `onprem` profile is selected by config, for example `COA_PLATFORM=aws|onprem` read by `SCLConfig` in [libs/common/src/coa_common/config.py](libs/common/src/coa_common/config.py).
- **Kubernetes + Helm** is the on-prem runtime. CDK in [infra/](infra/) stays for AWS. New Helm charts go under `deploy/helm/`.
- **LiteLLM gateway** (OpenAI-compatible) for chat and embeddings. It can point at self-hosted vLLM or TEI models, or at an approved external API.

## Current footprint (from repo scan)
- About 40 Lambdas behind API Gateway, 5 Step Functions, about 18 SQS queues, EventBridge and Scheduler, 3 Fargate batch task types plus the ontology-engine service, dynamic per-namespace VKG services, and 2 AgentCore runtimes.
- **Data:** 9–10 DynamoDB tables (GSIs, TTL, transactions, conditional writes, Streams on Roles and RRM), S3 with heavy presigned-URL use, and Neptune DB and Neptune Analytics for both SPARQL (about 570 files) and openCypher (about 48 files). OpenSearch Serverless holds vectors.
- **Data platform:** Athena plus Java federation Lambdas in [connectors/](connectors/), Glue, Lake Formation, and DataZone/SMUS.
- **AI:** Bedrock (Claude Sonnet and Haiku, Cohere embed v4, Titan v2), a Bedrock Guardrail, Textract, AgentCore Memory, and Strands `BedrockModel`.
- **Already portable:** Cedar runs locally via `cedarpy`, the web app uses `oidc-client-ts`, the identity provider already supports OIDC (`IdpType.OIDC` in [infra/lib/types.ts](infra/lib/types.ts)), and FastAPI runs ontology-engine, context-manager and mcp-server.

## Target architecture

```mermaid
flowchart LR
  user[Browser and MCP clients] --> ingress[EnvoyGateway_or_NGINX_Ingress]
  ingress --> webapp[web-app nginx static]
  ingress --> apis[COA API services FastAPI]
  ingress --> serve[context-manager and mcp-server]
  keycloak[Keycloak OIDC] -.JWT.-> ingress
  apis --> pg[(PostgreSQL)]
  apis --> obj[(S3-compatible object store)]
  apis --> temporal[Temporal workflows and schedules]
  temporal --> jobs[K8s Jobs: enrichment, preprocess, kg-build]
  apis --> mq[RabbitMQ]
  serve --> litellm[LiteLLM gateway]
  litellm --> vllm[vLLM / TEI models]
  serve --> fuseki[(Jena Fuseki SPARQL)]
  serve --> pgraph[(Property graph: Neo4j CE or Apache AGE)]
  serve --> os[(OpenSearch k-NN)]
  serve --> vkg[Ontop VKG]
  serve --> trino[Trino federation]
  trino --> srcdbs[(Customer databases)]
  apis --> catalog[OpenMetadata]
  apis --> bao[OpenBao secrets]
  allsvc[All services] --> otel[OTel to Prometheus, Loki, Tempo, Grafana]
```

## AWS-to-OSS mapping
- **Compute.** Lambda handlers become FastAPI apps through one shared adapter that converts an HTTP request into the existing API Gateway event shape, so handler code is unchanged. AgentCore Runtime becomes K8s Deployments, Fargate RunTask becomes K8s Jobs, and Cloud Map becomes K8s Service DNS.
- **Edge.** API Gateway and the authorizer Lambda become Envoy Gateway or NGINX Ingress, with authorizer logic moved into shared FastAPI middleware. WAF becomes Coraza/ModSecurity, and CloudFront plus S3 becomes an nginx container serving the web-app build and `runtime-config.json`.
- **Identity.** Cognito becomes Keycloak through the existing OIDC path.
- **Orchestration.** The 5 Step Functions become Temporal workflows (MIT license), and EventBridge Scheduler becomes Temporal Schedules. SQS and EventBridge events become RabbitMQ with dead-letter queues.
- **DynamoDB becomes PostgreSQL.** Each table gets a JSONB column, GSIs become indexes, TTL becomes a reaper CronJob, transactions and conditional writes become native SQL, and Streams become an outbox table plus LISTEN/NOTIFY for cache invalidation.
- **S3 becomes a self-hosted S3-compatible store:** Ceph RGW if one already exists, otherwise SeaweedFS (Apache 2.0). Only the `endpoint_url` changes; presigned URLs keep working.
- **SSM becomes ConfigMaps plus env vars. Secrets Manager and KMS become OpenBao** (MPL 2.0; HashiCorp Vault is now BSL-licensed). Namespace binding moves from secret tags to `custom_metadata`.
- **Neptune SPARQL becomes Apache Jena Fuseki** (TDB2). Neptune openCypher and Neptune Analytics vectors become Neo4j Community (GPLv3) or Apache AGE, with vectors in OpenSearch.
- **OpenSearch Serverless becomes self-managed OpenSearch.** SigV4 auth is replaced with basic auth or mTLS.
- **Bedrock becomes LiteLLM, with models served by vLLM and TEI**, for example BGE-M3 embeddings. The Bedrock Guardrail becomes LiteLLM guardrail hooks backed by LLM Guard or NeMo Guardrails.
- **Textract becomes Tesseract or PaddleOCR via `unstructured`**, which is already a dependency.
- **AgentCore Memory becomes a PostgreSQL session store.**
- **Athena and the federation connectors become Trino.** Glue becomes Trino dynamic catalogs plus an Iceberg REST catalog (Apache Polaris) where lakehouse tables are needed.
- **Lake Formation becomes Trino access control through the Open Policy Agent (OPA) plugin or Apache Ranger.**
- **DataZone/SMUS becomes OpenMetadata,** implemented behind the existing `MetadataStoreClient` interface.
- **CloudWatch and X-Ray become OpenTelemetry, Prometheus, Alertmanager, Loki, Tempo and Grafana. ECR becomes Harbor.**
- **STS cross-account roles are not applicable on-prem.** Cross-account source features are disabled in the `onprem` profile.

## Code seams to build on or add
- **DAO:** add `PostgresDAO(DatastoreDAO)` next to [libs/common/src/coa_common/dao/dynamodb.py](libs/common/src/coa_common/dao/dynamodb.py), plus a factory keyed on the platform setting. Also port the modules that bypass the DAO: [packages/ontology-engine/src/coa_ontology/dynamo_store.py](packages/ontology-engine/src/coa_ontology/dynamo_store.py), [libs/common/src/coa_common/idempotency.py](libs/common/src/coa_common/idempotency.py) and `run_visibility.py`.
- **Object store:** route all clients through `get_s3_client` in [libs/common/src/coa_common/s3.py](libs/common/src/coa_common/s3.py), with endpoint and credentials taken from config.
- **New platform modules:** a `SecretsProvider` (Secrets Manager or OpenBao), a `ConfigProvider` (SSM or env), and a `MessageBus` (SQS/EventBridge or RabbitMQ) in `libs/common`.
- **LLM:** add an `OpenAICompatLLMClient` implementing the `LLMClient` protocol in [packages/context-manager/src/coa_serve/clients/base.py](packages/context-manager/src/coa_serve/clients/base.py), selected in [factory.py](packages/context-manager/src/coa_serve/clients/factory.py). Add a LiteLLM backend in [libs/common/src/coa_common/embeddings.py](libs/common/src/coa_common/embeddings.py). Switch Strands to `LiteLLMModel` in [coa-ai/workflow-agents/src/coa_workflow_agents/agents/model.py](coa-ai/workflow-agents/src/coa_workflow_agents/agents/model.py).
- **Graph and vector stores:** add `FusekiGraphStore` and a property-graph store in [packages/ontology-engine/src/coa_ontology/stores/factory.py](packages/ontology-engine/src/coa_ontology/stores/factory.py) as a new `onprem` backend. Make the OpenSearch client in [libs/common/src/coa_common/opensearch/client.py](libs/common/src/coa_common/opensearch/client.py) work without AWS auth.
- **SQL federation:** add a `TrinoQueryExecutor` next to [packages/context-manager/src/coa_serve/clients/athena.py](packages/context-manager/src/coa_serve/clients/athena.py). The direct-JDBC [source_db.py](packages/context-manager/src/coa_serve/clients/source_db.py) only needs its secrets lookup swapped.

## Issues and complexity (risk register)
1. **High: the DynamoDB expression dialect leaks into the DAO API.** `QueryParams.key_condition` and `condition` are DynamoDB expression strings. Either write a translator for the subset actually used (preferred, so callers stay unchanged) or refactor callers to typed predicates. `dynamo_store.py` uses a single-table design that needs a dedicated schema.
2. **High: Lake Formation and DataZone have no drop-in OSS equivalent.** Per-namespace grants, the asset catalog and SMUS project flows (about 120 files) must be re-expressed in OPA/Ranger policies and OpenMetadata, which changes behavior and needs new tests.
3. **High: the Athena federation connectors.** The Java Lambda connectors (including Databricks pushdown and spill) don't run on Trino. Use Trino's built-in connectors (PostgreSQL, MySQL, SQL Server, Oracle, Redshift, Snowflake, Delta Lake). Databricks SQL warehouses lack an official Trino connector, so expect a custom plugin or JDBC-only support.
4. **High: Neptune splits into two engines.** SPARQL goes to Fuseki and openCypher to Neo4j CE or AGE. Neptune-specific calls (`neptune.algo.*`, `vectors.topK`, the bulk loader, IAM auth) need rewrites. Check that `graphrag-lexical-graph==3.21.0` supports the chosen graph and vector stores before committing; FalkorDB and Memgraph are not OSI-licensed.
5. **High: model quality and cost.** Prompts and features assume Claude, including `effort`, `thinking`, prompt caching and the content-filter stop reason. Open-weight models need a feature-mapping layer, prompt re-tuning and an evaluation harness. Changing embedding models means re-embedding every namespace (dimensions change), and self-hosting needs GPUs.
6. **Medium: Lambda-only packages.** control-plane, sources, metric-service and data-layer need the HTTP adapter. The routing map in [infra/lib/api-routes.ts](infra/lib/api-routes.ts) must be generated as ingress routes from the same Smithy OpenAPI source.
7. **Medium: Step Functions logic lives in CDK ASL** (Amazon States Language) in `sources-stack.ts` and `namespace-deletion-pipeline.ts`, including retries, run-fencing and conditional DynamoDB tasks. Porting it to Temporal is a rewrite, not a translation.
8. **Medium: license hygiene.** MinIO community is AGPL and now ships source only, HashiCorp Vault and Terraform are BSL, and Neo4j CE is GPLv3. Run every pick through [scripts/supply_chain/licenses.py](scripts/supply_chain/licenses.py).
9. **Medium: test surface.** Unit tests rely on moto. On-prem paths need testcontainers-based integration tests (Postgres, Fuseki, OpenSearch, Trino, RabbitMQ).
10. **Low: dev and CI tooling** (`securityagent` scan, AI PR review) stays AWS-only and out of scope.

## Phasing (each phase is shippable; the AWS profile keeps working throughout)
- **Phase 0: Review and seams.** Build the Lavish review page, add the `COA_PLATFORM` setting and the provider factories, and set up a local k3d/kind dev cluster.
- **Phase 1: Foundation Helm charts.** PostgreSQL (CloudNativePG), object store, OpenBao, Keycloak, OpenSearch, Fuseki, the property-graph store, Temporal, RabbitMQ, LiteLLM, Trino, OpenMetadata, and the observability stack.
- **Phase 2: Platform adapters in `libs/common`.** PostgresDAO plus expression translator, S3 endpoint, secrets, config, message bus, OpenSearch auth, and the outbox for cache invalidation.
- **Phase 3: Compute.** HTTP adapter for Lambda handlers, Temporal workflows for the 5 pipelines, K8s Jobs for batch tasks, Deployments in place of AgentCore, and the PostgreSQL session store.
- **Phase 4: AI.** LiteLLM LLM and embedding clients, Strands provider, guardrails, OCR, a re-embed job, and the evaluation harness.
- **Phase 5: Graph.** Fuseki and property-graph stores, graphrag configuration, and loader replacement.
- **Phase 6: Data platform.** Trino executor, catalog, OPA/Ranger access control, and OpenMetadata `MetadataStoreClient`. Deliver connectors in priority order.
- **Phase 7: Packaging and docs.** Per-service charts plus an umbrella chart, air-gapped image mirroring via Harbor, an on-prem deploy guide in [external-docs/content/](external-docs/content/), and end-to-end tests.
