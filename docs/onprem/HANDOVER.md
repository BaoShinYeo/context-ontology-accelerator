# On-prem open-source profile: handover

Status as of 2026-12-14 16:00 (UTC+8).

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
6. An integration branch with the work above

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
