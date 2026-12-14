# On-prem open-source profile: handover

Status as of 2026-12-14 18:56 (UTC+8). The integration branch `onprem/integration` runs end to end on a single k3d node; see [Integration and single-node run](#integration-and-single-node-run) first.

The goal is to deploy the Context Ontology Accelerator on-prem on Kubernetes using only open-source components, while keeping AWS as a supported profile. The full plan is in [PLAN.md](PLAN.md), and an interactive review page is in [onprem-migration-plan.html](onprem-migration-plan.html).

## How the work is organised

- `onprem/base` adds `libs/common/src/coa_common/platform.py`. `get_platform()` and `is_onprem()` read `COA_PLATFORM` (`aws` by default, or `onprem`). Unknown values raise instead of silently falling back to AWS.
- Each workstream is a branch cut from `onprem/base`. All of them are pushed to `origin`, which is `git@github.com:BaoShinYeo/context-ontology-accelerator.git` and currently redirects to `Bain/context-ontology-accelerator`.
- Every new backend is selected by `COA_PLATFORM`. With it unset, AWS behaviour is meant to be unchanged.
- Branches avoided shared files on purpose:
  - Nobody edited `coa_common/__init__.py` or `coa_serve/clients/factory.py`.
  - New dependencies are optional `onprem` extras, imported lazily.
  - `uv.lock` was not refreshed, except on `onprem/workflows`, which adds a workspace member.
- Umbrella PR [#1](https://github.com/Bain/context-ontology-accelerator/pull/1) (`onprem/base` into `main`) is open. No workstream PRs have been opened yet.
- Implementation stopped when the Cursor account hit its monthly usage limit. Commits prefixed `WIP:` were saved at that point. They are unverified and skipped the pre-commit hooks.

## Integration and single-node run

`onprem/integration` is `onprem/base` plus the nine workstream branches, merged in this order: platform-adapters, pg-dao, compute, workflows, ai-backends, graph-stores, data-platform, deploy, app-chart. `onprem/ai-backends-alt` was not merged. On top of the merges it has the integration work, the low-compute profile and the fixes the first real install needed. It is open as a PR into `onprem/base`.

### What works (verified on k3d, one node)

The smoke test (`scripts/onprem/smoke-test.sh`) passes:

| Step | Result |
|---|---|
| Keycloak login | Password grant on the imported `coa` realm. The token's `iss` is the public issuer, `aud` is `coa`, the `Admin` group maps to `platform-admin`. |
| Create a namespace | `POST /namespaces` through the gateway, the control-plane `http_app` and the in-process authorizer (Cedar, roles seeded by the bootstrap Job). |
| Register a Postgres source | `deploy/k3d/demo-db.yaml` seeds `sales.customers` / `sales.orders`. Credentials come from OpenBao (`arn:...:secret:demo-db` maps to KV path `demo-db`, bound by `custom_metadata`). The RabbitMQ consumer starts the `sources-db-scan-pipeline` Temporal workflow: discovery, Trino dynamic catalog, the `db-enrichment` Kubernetes Job. The source ends `PENDING_REVIEW`. |
| Query through serve | `POST /serve/invocations` runs the orchestrator: 768-dim query embedding from Ollama, tier routing, tier-3 agentic synthesis on `qwen2.5:1.5b` through LiteLLM. It answers, with no data (see Remaining). |
| Document ingestion | Presigned upload to SeaweedFS, document source, `sources-doc-ingestion-pipeline` workflow: preprocessing Job, kg-build Job (graphrag extraction through the gateway, lexical graph in Neo4j, chunk/topic vectors in pgvector). The workflow completes and the source is `COMPLETED`. |

Unit tests (`pytest --timeout=120`, `-n` where it helps): libs/common 4,196 passed; context-manager 18,532; sources 3,696; control-plane 1,094; ontology-engine 6,301; metric-service 6,144; mcp-server 650; data-layer 348; workflows 70; repo `tests/unit` 865 (with `COA_PUBLIC_MIRROR=1`). The live Postgres DAO and table-shim tests (11) pass against a real database with `COA_PG_TEST_DSN`. mypy (the pre-commit hook) on every changed file reports no errors that `onprem/base` does not already have.

### Integration work done here

- **Client factories:** `coa_serve/clients/factory.py` builds the graph (SPARQL/Fuseki), LLM (`OpenAICompatLLMClient`), federated SQL (`TrinoQueryExecutor`) and lexical store URIs (Neo4j, pgvector) by platform; `main.py` and `tier3/agentic/factory.py` use those builders. Redshift dispatch is off on onprem.
- **Entrypoints:** `coa_workflows.worker` (4 pipelines; namespace deletion logged as not hosted), `coa_workflows.consumer` (one thread per `--queue`, SQS-shaped events; metric-import and glue-event queues skipped with a log line), `coa_workflows.cache_invalidation` (LISTEN on the outbox NOTIFY, feeds the stream handler), `coa_workflows.starter` (`TemporalWorkflowStarter`; rescan schedules log and do nothing) and `coa_workflows.scan_trigger` (port of the standalone scan trigger).
- **Doc ingestion trigger** starts, stops and describes runs through the workflow starter and writes the run-fenced execution ID through the DAO; the DynamoDB admission semaphore is skipped on onprem.
- **DynamoDB bypasses:** `coa_common.dao.table_shim` is a boto3 `Table` look-alike over `PostgresDAO` (get/put/update/delete/query/scan/batch_writer, `Key`/`Attr` conditions). Every `boto3.resource("dynamodb")` site uses it on onprem.
- **Metadata store:** no-op `MetadataStoreClient` on onprem at every SMUS construction site (OpenMetadata client not implemented; a set `COA_OPENMETADATA_URL` logs a warning).
- **Authorization seed:** `coa_control_plane.authorization.seed` writes the built-in roles and claims-mapping grants (the AWS authnz custom resources); the bootstrap Job runs it.
- **uv.lock** regenerated for the merged `onprem` extras. Every imaged package has an `onprem` extra and the Dockerfile installs it; `coa-sources[onprem-api]` adds the control-plane authorizer for the API image and `[onprem-drivers]` the database drivers for discovery.
- **Chart reconciliation:** Job templates use the workflow task names (`db-enrichment`, `doc-preprocessing`, `kg-build`) and are mounted into the worker as `COA_TASK_JOB_TEMPLATE_<TASK>`, `backoffLimit: 0`, 8 h fallback deadline, Fargate-sized resources by default. The `config` keys are also injected as env vars (the services read table and queue names from `os.environ`). RabbitMQ bootstrap declares the message bus's own topology (classic queue + `<name>.dlq` via `coa.dlx`). An `ontology-api` component serves the ontology-engine routes through `api_proxy_handler`. `routes.json` is baked into the images. `/serve` and `/mcp` strip their prefix. SQL files apply in lexical order: `001_coa_schema.sql`, `010_sessions.sql`, `020_lexical_vectors.sql`.

### Fixes the first real install needed

- **coa-foundation:** CNPG `nameOverride: cloudnative-pg` (the operator exited, it could not find its Deployment); Fuseki runs as group 0 and gets a writable copy of the assembler; first-install pass 1 waits for the operators only.
- **coa:** `AWS_DEFAULT_REGION` (botocore ignores `AWS_REGION`); `WORKBENCH_BACKEND: onprem`; `COA_GUARDRAIL_MODE` takes `litellm|none`; serve's `OPENSEARCH_ENDPOINT` / `NEPTUNE_ENDPOINT` / `VKG_ENDPOINT`; `BUCKET_NAME`; optional OpenSearch password in the bootstrap; the MCP client's session limits within the realm's; the seeded admin has a first and last name (Keycloak 26).
- **Code:** `openai.Timeout` (openai 3.x rejects `httpx.Timeout`); the control-plane authorizer hunks lost in the pg-dao/compute merge; namespace creation skips the DataZone memberships and Athena workgroup; `COA_JDBC_TLS=disable` (onprem only) for in-cluster databases without TLS; kg-build extracts through `gateway_llama_index_llm()` and health-checks pgvector; batch-task Dockerfiles take `COA_EXTRAS=onprem`.
- **Tests:** the workflows suite no longer hangs (the doc-ingestion stop test runs on its own time-skipping server); the new on-prem test files carry the `unit` marker.

### Low-compute profile

`deploy/helm/coa-foundation/values-minimal.yaml` and `deploy/helm/coa/values-minimal.yaml` target one node with about 4 vCPU / 16 GB: single replicas, small requests, small PVCs, no PDB/HPA/spread constraints.

- **On:** CloudNativePG (database `coa` with `vector`), SeaweedFS, OpenBao dev mode (root token `root`, in memory), Keycloak (realm import), OpenSearch single node without security, Fuseki (`coa` dataset, `unionDefaultGraph`, 60 s query timeout), Neo4j Community, Temporal (4 history shards, no web UI), RabbitMQ, LiteLLM, Ollama on CPU (`qwen2.5:1.5b` for `coa-chat`/`coa-fast`, `nomic-embed-text` for `coa-embed`, `COA_EMBED_DIMENSIONS=768`), Trino coordinator-only with dynamic catalogs + OPA, Envoy Gateway.
- **Off:** OpenMetadata (metadata store is the no-op client), opensearch-dashboards, otel-collector, kube-prometheus-stack, Loki, Tempo, Grafana, vLLM, TEI, AGE, the MCP server.
- **Dev-only shortcuts:** LiteLLM master key `sk-coa-dev`, guardrails off, `COA_JDBC_TLS=disable`, `COA_S3_PUBLIC_ENDPOINT_URL` is the in-cluster SeaweedFS URL (browser uploads need that name to resolve, or upload from inside the cluster), one VKG instance for every namespace, Trino catalogs in memory (re-register sources after a Trino restart).
- `values.yaml` / `values-prod.yaml` keep their profiles; they only received the bug fixes listed above.

### Bring-up

```bash
make setup                                   # mise toolchain + uv sync
PROFILE=minimal ./scripts/onprem/dev-up.sh   # k3d (1 node), foundation (2 passes), images, app chart
GW=http://127.0.0.1:8080 ./scripts/onprem/smoke-test.sh
```

`dev-up.sh` with `PROFILE=minimal` creates a one-node cluster, registers the foundation chart's Helm repos, installs the foundation in two passes (operators first, then `customResources`), builds and imports the 12 images, writes the app Secret from the foundation's generated credentials (`scripts/onprem/app-secret-from-foundation.sh`), installs the app chart (migrations and bootstrap run as hooks) and restarts Keycloak to import the realm. No `EXTRA_CA_CERT` is needed without a TLS-intercepting proxy.

Environment notes from the cloud VM this was verified on:

- The kernel has no VXLAN support: use `FLANNEL_BACKEND=host-gw`.
- Legacy iptables had `FORWARD DROP`, which blocked container-to-container traffic: `sudo iptables-legacy -P FORWARD ACCEPT`.
- The kernel lacks the iptables `multiport` match, so k3s ServiceLB (hostPort) cannot start and nothing listens on `:8080`. Reach the gateway with `kubectl -n coa port-forward svc/envoy-coa-coa-gateway-<hash> 18080:80` and `GW=http://127.0.0.1:18080`. A normal Docker Desktop or Linux host does not need this.

### Resource usage

`kubectl top`, all workloads idle after the smoke test (one node, 8 vCPU / 47 GB VM):

| | CPU | Memory |
|---|---|---|
| Node (k3s, page cache included) | 828m | 12,580 Mi |
| Sum of pods in `coa` | 713m | 8,140 Mi |
| Ollama (models loaded) | 411m | 2,045 Mi |
| Trino coordinator | 18m | 899 Mi |
| OpenSearch | 15m | 833 Mi |
| LiteLLM | 12m | 725 Mi |
| Neo4j | 123m | 669 Mi |
| Keycloak | 2m | 668 Mi |
| context-manager (serve) | 7m | 395 Mi |
| Every other pod | under 215 Mi each | |

Requests: about 2.1 vCPU / 10.6 GiB in total (foundation 1.65 vCPU / 7.4 GiB, plus Postgres and RabbitMQ 0.15 vCPU / 0.6 GiB, app 0.3 vCPU / 2.6 GiB). Jobs and LLM calls add CPU while they run; the Neo4j chart refuses less than 500m / 2Gi.

### Remaining (found during the run)

- **Retrieval over ingested documents:** serve's tier-3 vector and chunk searches query OpenSearch indices, while kg-build writes chunks to pgvector, so document answers come back empty. The graphrag lexical retriever is off on onprem (it configures Bedrock models). Point serve's vector search at pgvector, or have kg-build write OpenSearch.
- **Catalog:** with the no-op metadata store, discovered tables are not kept anywhere, so enrichment, review and ontology generation see no tables, and serve has nothing to translate SQL against. An OpenMetadata client (or a small Postgres-backed store) is needed for the database path past `PENDING_REVIEW`.
- **Serve:** the router step errors (`routing.select`), and a SPARQL call returns an HTTP error while the namespace has no ontology; check once an ontology is published.
- **Still Step Functions:** source deletion and run-cleanup starts in `sources_handler`, and the namespace delete handler. The namespace-deletion workflow is not written. `ingestion_dlq`, `control-plane namespace cleanup` and ontology-engine's `api_proxy_handler` still use the low-level DynamoDB client.
- **VKG:** one instance per namespace is named `vkg-<namespace>` in the chart, but serve rewrites `://vkg.` to `://vkg-<namespace-id>.`; the minimal profile points every namespace at one instance.
- **Web app:** builds AgentCore invocation URLs from an ARN; not checked against `/serve` on onprem.
- **Not covered by the smoke test:** metric import (queue disabled), rescan schedules, MCP, Databricks/Snowflake sources (Snowflake driver left out of `onprem-drivers`).

## Status by workstream

| Branch | Plan phase | State | Commits |
|---|---|---|---|
| `onprem/platform-adapters` | 2 | Done | 5 |
| `onprem/pg-dao` | 2 | Core done, ports remaining | 4 |
| `onprem/compute` | 3 | Deliverables committed, end-to-end unverified | 4 |
| `onprem/workflows` | 3 | Partial (4 of 5 pipelines; run-cleanup is WIP) | 5 |
| `onprem/ai-backends` | 4 | Partial (gateway, LLM client, embedder) | 3 |
| `onprem/graph-stores` | 5 | Done (context-manager suite run pending) | 4 |
| `onprem/data-platform` | 6 | Partial | 3 |
| `onprem/deploy` | 1 | Done | 4 |
| `onprem/app-chart` | 7 | Deliverables committed, cluster run unverified | 4 |
| `onprem/ai-backends-alt` | reference only | Do not merge | 1 |

### onprem/platform-adapters: done

**Completed**
- `683d8bd` **Secrets:** a `SecretsProvider` with AWS Secrets Manager and OpenBao KV v2 backends. On onprem, the namespace binding is read from the secret's `custom_metadata`.
- `0e202ac` **Config:** a `ConfigProvider` with SSM and env/JSON-file backends. Parameter names map to env vars as `/coa/dev/x-y` → `COA_PARAM_COA_DEV_X_Y`; file values come from `COA_CONFIG_FILE`.
- `d8c612c` **Message bus:** a `MessageBus` with SQS/EventBridge and RabbitMQ backends. Queues are durable, each with a `<name>.dlq` behind a dead-letter exchange.
- `519e027` **S3:** honours `AWS_ENDPOINT_URL_S3`, uses path-style addressing, presigns against `COA_S3_PUBLIC_ENDPOINT_URL`, and skips STS.
- `8475974` **OpenSearch:** `COA_OPENSEARCH_AUTH=sigv4|basic|none`.
- **Call sites switched:** 3 secret reads, 4 config reads and 10 publishes.
- **Tests:** passed in `libs/common` (3,925), context-manager (18,423), sources (3,594) and ontology-engine (6,074).

**Remaining / gaps**
- The metric import queue (`import_osi`, `import_worker`, `import_dlq_handler`) is still SQS-only, because it relies on SQS message attributes.
- `publication.py`, which does batched EventBridge sends, has not been switched.
- AWS-only flows (federation, Databricks, Lake Formation and DataZone config reads) were skipped on purpose.

**Risks**
- On-prem credential references must still match the AWS secret ARN pattern. `arn:...:secret:NAME` maps to the OpenBao path `NAME`.
- RabbitMQ only preserves message-group ordering with a single consumer.
- On onprem, every call from `regional_s3_client` goes to the public endpoint, so that endpoint must be reachable from inside the cluster.

### onprem/pg-dao: core done

**Completed**
- `6a31e80` **Expression translator:** converts the DynamoDB expressions to SQL over a JSONB `item` column (`coa_common/dao/ddb_expr.py`).
- `a2bd962` **`PostgresDAO(DatastoreDAO)`:** uses psycopg 3 and `COA_PG_DSN`. Conditional failures raise botocore `ClientError` with `ConditionalCheckFailedException` or `TransactionCanceledException`.
- `4752b9c` **`build_dao()` factory:** chooses the backend by platform, and the direct `DynamoDBDAO(...)` construction sites now go through it.
- `ca82a82` **Schema:** `deploy/sql/001_coa_schema.sql` adds the tables, GSI indexes, an outbox with `NOTIFY coa_cache_invalidation`, and `coa_reap_expired()`.

**Remaining**
- Port the modules that bypass the DAO: `packages/ontology-engine/src/coa_ontology/dynamo_store.py` (single-table design with transactions), `coa_common/idempotency.py` and `coa_common/run_visibility.py`.
- Add a cache-invalidation LISTEN consumer, `coa_common/cache_invalidation_listener.py`, to replace DynamoDB Streams.
- Add integration tests against a real Postgres (Docker is available locally).
- Confirm the full unit-suite results; the last logs are in `/tmp/coa-full-*.log` on the dev machine.

### onprem/compute: deliverables committed

**Completed**
- `497a50f` **HTTP adapter:** `coa_common/http_lambda_adapter.py` turns HTTP requests into API Gateway events, so the Lambda handlers run unchanged.
- `8b01f96` **OIDC authorizer middleware:** reuses the existing authorizer. It reads `COA_OIDC_ISSUER` and `COA_OIDC_AUDIENCE`, plus `COA_OIDC_JWKS_URL` if set.
- `e623258` **HTTP apps:** an `http_app.py` for each Lambda-only package (control-plane, sources, metric-service, data-layer). Their routes come from the Smithy OpenAPI, and `scripts/onprem/gen_routes.py` writes `deploy/generated/routes.json`.
- `c9cbc70` **AgentCore replacement:** context-manager, mcp-server and data-layer run without AgentCore. A Postgres session memory (`coa_serve/pg_memory.py`, `deploy/sql/010_sessions.sql`) replaces AgentCore Memory. data-layer calls `COA_SERVE_URL` and `COA_ONTOLOGY_ENGINE_URL` over HTTP.

**Remaining**
- Confirm the final unit-suite results; the last run covered context-manager, mcp-server and data-layer.
- Reconcile the `http_app` module names and the `routes.json` format with `deploy/helm/coa` on `onprem/app-chart`.

### onprem/workflows: partial

**Completed**
- `4d1af53` **New package and first pipeline:** `packages/workflows` (`coa-workflows`), a Temporal runtime that keeps the Step Functions retry and catch behaviour, plus the `sources-db-scan-pipeline` workflow.
- `0c2c68d` **`sources-doc-ingestion-pipeline`:** status writes are run-fenced, and preprocessing and KG build run as Kubernetes Jobs.
- `e37d0aa` **`sources-doc-deletion-pipeline`.**
- `7c7c1fa` **WIP: `sources-doc-run-cleanup`.** Its unit tests hang, so run them with `--timeout=45` to find the hanging test.
- `49b4445` **WIP:** `uv.lock` updated for the new `packages/workflows` workspace member. The root `pyproject.toml` was edited to add it.

Already in place from `4d1af53`:
- `coa_common.workflow_starter`, with the `WorkflowStarter` protocol and the AWS starter. The Temporal starter isn't written yet.
- A pluggable Kubernetes Job launcher (`COA_CONTAINER_TASK_LAUNCHER`, plus `COA_TASK_*` settings for each task: `DB_ENRICHMENT`, `DOC_PREPROCESSING`, `KG_BUILD`).

**Remaining**
- **`namespace-deletion-pipeline`:** 5 steps, each retried every 5 s, 3 times, with backoff, plus a MarkFailed catch.
- **Worker entrypoint** `python -m coa_workflows.worker`, registering all workflows and activities.
- **`TemporalWorkflowStarter`:** the execution name becomes the workflow ID. Use "use existing" for a running duplicate and "reject" for a closed one, and map Temporal statuses onto the Step Functions ones.
- **Switch the call sites to `WorkflowStarter`:** `sources_handler`, `documents/trigger/index.py` and the namespace `delete_handler`. The standalone `packages/sources/database/trigger` bundle can't import `coa_common`, so it needs an on-prem port.
- **Temporal Schedules for rescans:**
  - Convert `rate()` to an interval, and AWS `cron()` to standard cron: drop the year field, change `?` to `*`, and shift numeric day-of-week down by one.
  - Branch the schedule functions in `database_routes.py`.
- **Consumer runner** `python -m coa_workflows.consumer --queue <name>` (repeatable). It wraps each message in an SQS-shaped event and uses `MessageBus.consume`. Disable the glue-event queue with a log line.

| Queue | Handler |
|---|---|
| sources-db-scan | port of `database/trigger` |
| sources-doc-ingestion | `coa_sources.documents.trigger.index` |
| sources-doc-ingestion DLQ | `coa_sources.documents.ingestion_dlq.index` |
| sources-graph-verify | `coa_sources.database.graph_verify.handler` |
| sources-bulk-review | `coa_sources.database.bulk_review.worker` |
| sources-delete | `coa_sources.api.source_deletion_worker` |
| metric-import | `coa_metrics.api.import_worker` |
| metric-import DLQ | `coa_metrics.api.import_dlq_handler` |

- **Cache-invalidation listener** (`python -m coa_workflows.cache_invalidation`, fed by pg-dao's outbox NOTIFY): the app chart expects this entrypoint, but no branch owns it.
- **Hanging test:** the run-cleanup tests pass on their own but time out in the full suite right after `test_stop_aborts_the_execution_stops_the_task_and_reaps`. The likely cause is that test's heartbeating fake activity outliving it and blocking the time-skipping server. Make the fake exit on cancellation, or give that test its own environment.

**Mismatches with `onprem/app-chart`:**
- Job template names (`enrichment` in the chart vs `db-enrichment` here).
- How templates are provided: the chart uses ConfigMaps with a `job.yaml` key, while this branch reads file paths from `COA_TASK_JOB_TEMPLATE_*`.
- `backoffLimit`: 2 in the chart vs 0 here.
- The chart's 6 h deadline is shorter than the 8 h preprocessing timeout.
- The chart gives Jobs less CPU and memory than the Fargate tasks they replace.

**Differences from Step Functions:**
- A Temporal `terminate` skips the reaper.
- Execution timeouts are enforced inside the workflow.
- There are no Lambda service-exception retries.
- Starting an execution name that's already running returns the existing run, even with a different input.

**How to test:** `UV_SYSTEM_CERTS=1 uv run pytest packages/workflows/tests/unit -q -k "not run_cleanup" --timeout=60`, then run `test_doc_run_cleanup_workflow.py` on its own. Always pass `--timeout`.

### onprem/ai-backends: early

**Completed**
- `78e2be2` **Gateway module:** `coa_common/llm_gateway.py`. It reads the `COA_LLM_*`, `COA_EMBED_*` and `COA_GUARDRAIL_MODE` settings, maps Bedrock model IDs to gateway names (Haiku-class to the fast model, the rest to the default model), and sorts LiteLLM errors into guardrail blocks and content filtering.
- `022f42f` **Serve client:** `OpenAICompatLLMClient` (`coa_serve/clients/openai_compat.py`), covering the whole `LLMClient` protocol, with 34 tests against a mocked transport.
  - `effort` and `thinking` become `reasoning_effort`, and `cache_*` settings are ignored.
  - A guardrail block makes `converse()` return a BLOCKED result and `converse_stream()` raise `GuardrailBlockedError`.
  - Also includes `ConverseShim` and `bedrock_runtime_client()`, so existing Bedrock Converse call sites can run unchanged through the gateway.
- `ba9dbeb` WIP **Embeddings:** on onprem, `BedrockEmbedder(...)` returns an `OpenAICompatEmbedder`, so every existing construction site routes to the gateway. A new `EmbeddingDimensionMismatchError`, with `ensure_vector_dimensions()`, refuses to write vectors of the wrong length and tells the operator to re-embed.
- **Last run:** 426 passed and 1 failed. The failure is a forkserver test that only breaks in the sandbox.

**Remaining**
- Return the shim from `coa_common/bedrock.py` (`make_bedrock_runtime_client`, `BedrockClient`) on onprem.
- Switch the direct `boto3.client("bedrock-runtime")` calls in ontology-engine (`grounding.py`, `inducer/services/llm.py`, `rigor_ontology.py`, `bridge/service.py`). `onprem/ai-backends-alt` (`32ac8ef`) already has these diffs; take them from there and don't merge that branch.
- Call the dimension guard in ontology-engine `stores/opensearch_vector.py` and metric-service `opensearch_client.embed_metrics`, and add tests for the gateway and embedder.
- **Strands:** use `strands.models.openai.OpenAIModel` (strands 1.48.0) in workflow-agents `model.py`.
- **OCR:** pytesseract in sources preprocessing, plus `tesseract-ocr poppler-utils` in that Dockerfile.
- `scripts/onprem/reembed.py`, `deploy/litellm/config.example.yaml` (use `drop_params: true`) and `scripts/onprem/llm_eval/`.
- **Still on Bedrock:** the serve lexical retriever (graphrag uses its own Bedrock LLM, so lexical retrieval reports unavailable on onprem) and `guardrail_screener.py` (ApplyGuardrail has no gateway equivalent, so disable it on onprem).

**Known issues**
- Guardrail blocks are detected by a heuristic: HTTP 400/403/422 with "guardrail" in the message.
- Embedding requests don't send a `dimensions` parameter and have no query/document prefixes, which can hurt retrieval with e5- or bge-style models.
- `openai` and `pytesseract` are installed only in this worktree's venv, so test with `uv run --no-sync`.

**factory.py wiring:** on onprem, build `OpenAICompatLLMClient()` instead of `BedrockLLMClient()` in `_build_default_clients`, and add `LLMClient` to the `.base` import.

### onprem/graph-stores: done (WIP-titled commits, full context-manager run pending)

**Completed**
- `4404b13` **Store choice:** Neo4j Community (GPL-3.0; Python driver Apache-2.0) for the graph, and PostgreSQL with pgvector for vectors.
  - `graphrag-lexical-graph==3.21.0` supports Neo4j `bolt`/`neo4j` URIs and PGVector `postgres://` URIs.
  - It has no FalkorDB, Memgraph or AGE support. Its OpenSearch store only works with AWS OpenSearch Serverless (`aoss://`, SigV4).
- `705faa6` **Fuseki backend:**
  - `coa_common/sparql_endpoint.py` holds the env config and strips Neptune query hints.
  - `SparqlEndpointClient` speaks SPARQL 1.1 query/update and the Graph Store Protocol, with basic auth.
  - `FusekiGraphStore`, context-manager `SparqlGraphClient`, and the metric-graph `SparqlEndpointExecutor` (selected by `deployed.configured_executor()` on onprem).
  - On onprem, `queryTimeout` hints are removed and Neptune's `/status` health check becomes `ASK {}`.
- `8074beb` and `71e06a7` (WIP-titled), **property graph and factory:**
  - `cypher_client.py` reads Neptune's `id(n)` as a `~id` property.
  - `na_store` sends openCypher to Neo4j. `neptune.algo.vectors.*` becomes an `embedding` node property, and `vectors.topK` becomes an exact filtered `vector.similarity.cosine` scan, which needs Neo4j 5.18 or later.
  - `Neo4jGraphStore` and `Neo4jVectorStore`.
  - `coa_common/onprem_lexical.py` registers graphrag factories for `onprem+bolt://`, `onprem+neo4j://` and `onprem+postgresql://`, taking credentials from env so the logged URIs carry no secrets.
  - `coa_serve/lexical/onprem.py` provides `onprem_graph_store_uri()`, `onprem_vector_store_uri()` and `portable_node_ids()`.
  - The sources kg_build uses the onprem URIs.
  - `stores/factory.py` adds an `onprem` backend (Fuseki + OpenSearch), auto-selected on onprem, and an `onprem_neo4j` backend. An explicit `WORKBENCH_BACKEND` still wins. One change on AWS too: a set-but-empty value now falls back to the default instead of raising.
- **Tests:**
  - Touched-file tests pass (104).
  - Live integration tests against Fuseki and Neo4j pass.
  - Last unit run: libs/common 3,910, ontology-engine 6,294 and sources 3,642 passed.
  - **The full context-manager suite hung for more than 2 hours and was stopped.** It hasn't been re-run.

**Remaining**
- Reword or squash the two WIP commits.
- Re-run the context-manager unit suite and find the hang: `cd packages/context-manager && uv run --frozen --no-sync pytest tests/unit -q -x --timeout=120`.
- Add an onprem path to `sources/kg_build/graph_cleanup.py`, which still builds Neptune and OpenSearch Serverless URIs.
- Add the Neo4j and pgvector drivers to `packages/sources/documents/kg-build/requirements.txt`.
- **Neptune still used by:**
  - metric-service `neptune_client.py`
  - customer RDF_SPARQL sources (`sparql_config` only knows `store="neptune"`, and graph_verify probes Neptune)
  - ontology-engine `inducer/unstructured/stores/na_lexical.py` and `ndb_lexical.py`
  - the studio console's Cypher query against the lexical graph

**Known issues**
- With the hints removed, there's no server-side query timeout on onprem. Set `arq:queryTimeout` on the Fuseki dataset.
- The Fuseki dataset needs `unionDefaultGraph true`, to match Neptune's default-graph behaviour.
- pgvector hasn't been tested against a live database. graphrag defaults to `sslmode=require`, so add `?sslmode=disable` for a server without TLS.
- **The CloudNativePG cluster in the foundation chart must have the pgvector extension. This hasn't been checked.**
- The `id(v)` rewrite can't use an index.
- `SparqlGraphClient` metrics are still labelled `"neptune"`.
- Two metric-graph tests error on macOS because of `/tmp` vs `/private/tmp`.

**New env vars:** `COA_PGVECTOR_URI`, `COA_PGVECTOR_USERNAME`, `COA_PGVECTOR_PASSWORD`, and optionally `COA_CYPHER_DATABASE`.

**factory.py wiring:**
- In `coa_serve/clients/factory.py`, use `SparqlGraphClient()` on onprem, otherwise `NeptuneGraphClient()`.
- In `build_lexical_retriever`, use `onprem_graph_store_uri()` and `onprem_vector_store_uri()` on onprem, and skip its early return when the Neptune or OpenSearch endpoint is unset.
- `tier3/agentic/factory.py` needs the same switch for `build_graph_tool` and `build_chunk_expansion_tool`.

**How to test:** unit tests with `uv run --frozen --no-sync pytest tests/unit -q -n 8` in each package, after `uv pip install "neo4j>=5.20" "psycopg2-binary>=2.9" "pgvector>=0.3"` into the worktree venv. Integration tests need `secoresearch/fuseki` and `neo4j:5-community` containers plus the `COA_SPARQL_*` and `COA_CYPHER_*` env vars; see the agent's commands in the branch history.

### onprem/data-platform: partial

**Completed**
- `f9e9f1b` **Trino executor:** `TrinoQueryExecutor` shares Athena's SQL safety checks through a `federated_sql` helper that was split out of `athena.py`.
- `e3b1517` **Source registration:** database sources are registered as Trino dynamic catalogs on onprem.
- `57386b3` **Access control:** Lake Formation grants are replaced by an OPA policy for Trino (`deploy/opa/trino/*.rego` plus tests), with a grants publisher in sources.

**Remaining**
- An `OpenMetadataClient(MetadataStoreClient)` to replace DataZone/SMUS, with onprem no-ops for DataZone-only flows.
- Point VKG (Ontop) execution at Trino through its JDBC driver.
- Confirm `opa test deploy/opa/trino` and the unit-suite results.
- Databricks SQL warehouse sources have no official Trino connector, so they must fail clearly on onprem.

### onprem/deploy: done

**Completed**
- `a0f5d96`, `bd10c77`, `c0cfeb9` and `3b39a70`: the `deploy/helm/coa-foundation/` umbrella chart, with 21 pinned open-source dependencies, dev values and HA `values-prod.yaml`.
- `helm dependency build`, `helm lint` and `helm template` pass for both profiles.
- The README lists each dependency's license.

**Gaps**
- First install takes two passes (`customResources.enabled=false`, then a normal upgrade), because the CloudNativePG and RabbitMQ operators reject their resources until they're running.
- OpenSearch security is off in both profiles.
- Neo4j Community, Fuseki and Tempo run as single instances.
- OpenBao needs a manual init and unseal.
- Grafana, Loki and Tempo are AGPL-3.0.
- The chart has never been installed on a real cluster.

### onprem/app-chart: deliverables committed

**Completed**
- `85ef6d5` **Application chart:** `deploy/helm/coa`.
- `8998ab0` **Images:** `deploy/docker` recipes plus `scripts/onprem/build-images.sh` and `mirror-images.sh`. Pass `EXTRA_CA_CERT` for the Zscaler proxy.
- `705ea07` **Local cluster:** the k3d dev loop (`deploy/k3d/cluster.yaml`, `scripts/onprem/dev-up.sh`, `dev-down.sh`) and Makefile targets `onprem-dev-up`, `onprem-dev-down`, `onprem-images` and `onprem-lint`.
- `2018fe2` **Docs:** `external-docs/content/deploying-onprem.md`, added to the docs navigation.

**Remaining**
- Confirm a full `dev-up` run on k3d. It was last run with `HTTP_PORT=28080 HTTPS_PORT=28443 EXTRA_CA_CERT=/tmp/zscaler.pem`, and the result was not confirmed.
- Reconcile the chart's assumptions with the other branches: entrypoint module names, `deploy/generated/routes.json`, `deploy/sql/*.sql` and env var names.
- Check whether a `coa-dev` k3d cluster is still running (`k3d cluster list`), and delete it if it isn't needed.

## Integration work not owned by any branch

Items 1–3 and 5 are done on `onprem/integration` (see above); item 4 stands.

1. Wire `packages/context-manager/src/coa_serve/clients/factory.py` for onprem: the LLM (`OpenAICompatLLMClient`), the graph (the SPARQL client), vectors (OpenSearch basic auth or pgvector), the query executor (`TrinoQueryExecutor`) and the lexical retriever URIs.
2. Refresh `uv.lock` once for all the new optional `onprem` extras (psycopg, hvac, pika, temporalio, kubernetes, trino, neo4j, openai, pytesseract), plus the new `packages/workflows` member.
3. Reconcile names across branches: env vars, `http_app` modules, worker and consumer commands, `routes.json`, and the `deploy/sql` file order (`001_coa_schema.sql`, `010_sessions.sql`).
4. Fix the 79 mypy errors that already exist on `onprem/base`. Until then the mypy pre-commit hook fails everywhere, which is why several commits used `SKIP=mypy` or `--no-verify`.
5. Run end-to-end on k3d: install the foundation chart, then the app chart, then a smoke test (create a namespace, register a Postgres source, run a query).

## Suggested merge order

1. `onprem/base` (the platform switch)
2. `onprem/platform-adapters`, then `onprem/pg-dao`
3. `onprem/compute`, then `onprem/workflows`
4. `onprem/ai-backends`, `onprem/graph-stores` and `onprem/data-platform`, in any order
5. `onprem/deploy`, then `onprem/app-chart`
6. An integration branch with the work above: `onprem/integration`, PR into `onprem/base`

Merge each workstream PR into `onprem/base` first, and open one umbrella PR from `onprem/base` to `main`.

## Developer environment (macOS)

- **Toolchain:** install with `brew install mise`, then run `mise trust && mise install` in the repo. That gives Python 3.12, Java 17, Node 22.23.4, pnpm 10.34.5 and Maven 3.9.16.
- **uv:** version 0.13.4 or later is required (`uv self update`).
- **Shell setup:** add to `~/.zshrc`:
  ```zsh
  eval "$(mise activate zsh)"
  export UV_SYSTEM_CERTS=1   # trust the macOS keychain (corporate Zscaler proxy)
  ```
- **Zscaler and Java:** Gradle and Java need the Zscaler root CA imported into the mise JDK truststore. Redo the import if mise reinstalls Java.
- **Setup:** run `make setup` (Smithy codegen, `pnpm install`, `uv sync --all-packages`). `smithy-generated/` is gitignored.
- **Worktrees:** each branch has its own worktree at `/Users/79200/Repo/coa-wt-*`. Symlink `smithy-generated` into a worktree before running `uv sync`.
- **Other tools installed:** helm, k3d, kubeconform, shellcheck and opa via Homebrew. Docker Desktop is required.
