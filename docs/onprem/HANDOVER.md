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
- No PRs have been opened yet.
- Implementation stopped when the Cursor account hit its monthly usage limit. Commits prefixed `WIP:` were saved at that point. They are unverified and skipped the pre-commit hooks.

## Status by workstream

| Branch | Plan phase | State | Commits |
|---|---|---|---|
| `onprem/platform-adapters` | 2 | Done | 5 |
| `onprem/pg-dao` | 2 | Core done, ports remaining | 4 |
| `onprem/compute` | 3 | Deliverables committed, end-to-end unverified | 4 |
| `onprem/workflows` | 3 | Partial (3 of 5 pipelines) | 5 |
| `onprem/ai-backends` | 4 | Early (LLM client only) | 2 |
| `onprem/graph-stores` | 5 | Partial | 3 |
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

**Remaining**
- Fix the hanging run-cleanup tests and finish that workflow.
- Implement `namespace-deletion-pipeline`.
- Add a `WorkflowStarter` abstraction (Step Functions on aws, Temporal on onprem) at the `start_execution` call sites.
- Replace the EventBridge Scheduler rescans with Temporal Schedules.
- Add the worker entrypoint `python -m coa_workflows.worker`.
- Add the consumer runner `python -m coa_workflows.consumer --queue <name>` for the SQS-triggered handlers. The glue-event rescan should be disabled on onprem.

### onprem/ai-backends: early

**Completed**
- `78e2be2` OpenAI-compatible gateway settings: `COA_LLM_BASE_URL`, `COA_LLM_API_KEY`, `COA_LLM_MODEL`, `COA_LLM_FAST_MODEL`, `COA_EMBED_MODEL`, `COA_EMBED_DIMENSIONS` and `COA_GUARDRAIL_MODE`.
- `022f42f` WIP: `OpenAICompatLLMClient` (`coa_serve/clients/openai_compat.py`), implementing `LLMClient` against LiteLLM, with mocked-transport tests. This is unverified, and an uncommitted `embeddings.py` edit was in progress when work stopped.

**Remaining**
- An embeddings backend in `coa_common/embeddings.py`, plus a guard against vector-dimension mismatches.
- Route `coa_common/bedrock.py` and the direct Bedrock call sites (sources, ontology-engine, serve lexical) through the gateway.
- The Strands OpenAI/LiteLLM model in `coa-ai/workflow-agents/.../agents/model.py`.
- OCR with tesseract instead of Textract in sources preprocessing.
- `scripts/onprem/reembed.py`, `deploy/litellm/config.example.yaml` and `scripts/onprem/llm_eval/`.
- `onprem/ai-backends-alt` (`32ac8ef`) holds an alternate gateway design for reference. Reuse parts of it, but don't merge it.

### onprem/graph-stores: partial

**Completed**
- `4404b13` **Store choice:** Neo4j Community for the graph and pgvector for vectors. `graphrag-lexical-graph==3.21.0` ships a Neo4j graph store but no Apache AGE store.
- `705faa6` **Fuseki backend:** a Jena Fuseki SPARQL backend for onprem, using `COA_SPARQL_QUERY_URL`, `COA_SPARQL_UPDATE_URL`, `COA_SPARQL_GSP_URL`, `COA_SPARQL_USERNAME` and `COA_SPARQL_PASSWORD`.
- `8074beb` **WIP: Neo4j:** a Neo4j property-graph store and Cypher client, plus the onprem lexical store URIs (`coa_serve/lexical/onprem.py`, `coa_common/onprem_lexical.py`). This is unverified, and an uncommitted `fuseki_graph.py` edit was in progress.

**Remaining**
- Finish and test the Neo4j store and the onprem selection in the ontology-engine stores factory.
- Replace the Neptune-specific calls (`neptune.algo.*`, `vectors.topK*`, query hints, the S3 bulk loader) and list them.
- Add integration tests against `secoresearch/fuseki` and `neo4j:5-community`, which are already pulled locally.
- pgvector needs the extension available in the CloudNativePG cluster. The foundation chart has not been checked for this.
- **Last unit run on this branch (2026-12-14 15:58):** libs/common 3,910 passed; ontology-engine 6,294 passed (3 skipped, 2 xfailed); sources 3,642 passed. **context-manager printed no result, which suggests a crash or a collection error.** Investigate with `cd packages/context-manager && uv run --no-sync pytest tests/unit -q -x`.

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
