-- Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
-- SPDX-License-Identifier: Apache-2.0
--
-- On-prem (COA_PLATFORM=onprem) datastore schema for PostgreSQL 13+.
--
-- One table per DynamoDB table defined in infra/lib/stacks. The whole item is
-- stored in `item`; pk, sk and ttl are generated from it, and every GSI is an
-- expression index on `item`. Table names, key attributes and index
-- expressions must stay in step with TABLE_SCHEMAS in
-- libs/common/src/coa_common/dao/postgres.py, whose queries reuse the exact
-- index expressions so the planner can match them.
--
-- Key columns use the "C" collation so ordering and begins_with ranges follow
-- DynamoDB's byte order. Safe to re-run.

BEGIN;

-- ── authnz-stack.ts ─────────────────────────────────────────────────────────

CREATE TABLE IF NOT EXISTS coa_roles (
    pk   text COLLATE "C" GENERATED ALWAYS AS (item ->> 'PK') STORED NOT NULL,
    sk   text COLLATE "C" GENERATED ALWAYS AS (item ->> 'SK') STORED NOT NULL,
    item jsonb NOT NULL,
    ttl  bigint,
    PRIMARY KEY (pk, sk)
);

CREATE TABLE IF NOT EXISTS coa_resource_role_mappings (
    pk   text COLLATE "C" GENERATED ALWAYS AS (item ->> 'PK') STORED NOT NULL,
    sk   text COLLATE "C" GENERATED ALWAYS AS (item ->> 'SK') STORED NOT NULL,
    item jsonb NOT NULL,
    ttl  bigint,
    PRIMARY KEY (pk, sk)
);
CREATE INDEX IF NOT EXISTS coa_resource_role_mappings_principal_index ON coa_resource_role_mappings
    (((item ->> 'principalKey') COLLATE "C"), ((item ->> 'resourceRoleKey') COLLATE "C"));
CREATE INDEX IF NOT EXISTS coa_resource_role_mappings_namespace_grants_index ON coa_resource_role_mappings
    (((item ->> 'namespaceKey') COLLATE "C"), ((item ->> 'principalRoleKey') COLLATE "C"));

CREATE TABLE IF NOT EXISTS coa_cache_invalidation (
    pk   text COLLATE "C" GENERATED ALWAYS AS (item ->> 'PK') STORED NOT NULL,
    sk   text COLLATE "C" GENERATED ALWAYS AS (item ->> 'SK') STORED NOT NULL,
    item jsonb NOT NULL,
    ttl  bigint,
    PRIMARY KEY (pk, sk)
);

CREATE TABLE IF NOT EXISTS coa_idempotency (
    pk   text COLLATE "C" GENERATED ALWAYS AS (item ->> 'PK') STORED NOT NULL,
    sk   text COLLATE "C",
    item jsonb NOT NULL,
    ttl  bigint GENERATED ALWAYS AS (
        CASE WHEN jsonb_typeof(item -> 'ttl') = 'number' THEN trunc((item ->> 'ttl')::numeric)::bigint END
    ) STORED,
    PRIMARY KEY (pk)
);
CREATE INDEX IF NOT EXISTS coa_idempotency_ttl ON coa_idempotency (ttl) WHERE ttl IS NOT NULL;

-- ── namespace-stack.ts ──────────────────────────────────────────────────────

CREATE TABLE IF NOT EXISTS coa_namespaces (
    pk   text COLLATE "C" GENERATED ALWAYS AS (item ->> 'PK') STORED NOT NULL,
    sk   text COLLATE "C" GENERATED ALWAYS AS (item ->> 'SK') STORED NOT NULL,
    item jsonb NOT NULL,
    ttl  bigint GENERATED ALWAYS AS (
        CASE WHEN jsonb_typeof(item -> 'ttl') = 'number' THEN trunc((item ->> 'ttl')::numeric)::bigint END
    ) STORED,
    PRIMARY KEY (pk, sk)
);
CREATE INDEX IF NOT EXISTS coa_namespaces_name_by_index ON coa_namespaces (((item ->> 'name') COLLATE "C"));
CREATE INDEX IF NOT EXISTS coa_namespaces_ttl ON coa_namespaces (ttl) WHERE ttl IS NOT NULL;

-- ── sources-stack.ts ────────────────────────────────────────────────────────

CREATE TABLE IF NOT EXISTS coa_sources (
    pk   text COLLATE "C" GENERATED ALWAYS AS (item ->> 'PK') STORED NOT NULL,
    sk   text COLLATE "C" GENERATED ALWAYS AS (item ->> 'SK') STORED NOT NULL,
    item jsonb NOT NULL,
    ttl  bigint,
    PRIMARY KEY (pk, sk)
);
CREATE INDEX IF NOT EXISTS coa_sources_by_namespace ON coa_sources
    (((item ->> 'namespaceId') COLLATE "C"), ((item ->> 'createdAt') COLLATE "C"));
CREATE INDEX IF NOT EXISTS coa_sources_by_source_type ON coa_sources
    (((item ->> 'namespaceId') COLLATE "C"), ((item ->> 'sourceTypeCreatedAt') COLLATE "C"));
CREATE INDEX IF NOT EXISTS coa_sources_by_name ON coa_sources
    (((item ->> 'namespaceId') COLLATE "C"), ((item ->> 'name') COLLATE "C"));

CREATE TABLE IF NOT EXISTS coa_source_scan_jobs (
    pk   text COLLATE "C" GENERATED ALWAYS AS (item ->> 'PK') STORED NOT NULL,
    sk   text COLLATE "C" GENERATED ALWAYS AS (item ->> 'SK') STORED NOT NULL,
    item jsonb NOT NULL,
    ttl  bigint,
    PRIMARY KEY (pk, sk)
);
CREATE INDEX IF NOT EXISTS coa_source_scan_jobs_by_namespace ON coa_source_scan_jobs
    (((item ->> 'namespaceId') COLLATE "C"));

-- ── ontology-stack.ts ───────────────────────────────────────────────────────

CREATE TABLE IF NOT EXISTS coa_ontology_engine (
    pk   text COLLATE "C" GENERATED ALWAYS AS (item ->> 'PK') STORED NOT NULL,
    sk   text COLLATE "C" GENERATED ALWAYS AS (item ->> 'SK') STORED NOT NULL,
    item jsonb NOT NULL,
    ttl  bigint,
    PRIMARY KEY (pk, sk)
);

-- ── metric-service-stack.ts ─────────────────────────────────────────────────

CREATE TABLE IF NOT EXISTS coa_metric_import_jobs (
    pk   text COLLATE "C" GENERATED ALWAYS AS (item ->> 'PK') STORED NOT NULL,
    sk   text COLLATE "C" GENERATED ALWAYS AS (item ->> 'SK') STORED NOT NULL,
    item jsonb NOT NULL,
    ttl  bigint GENERATED ALWAYS AS (
        CASE WHEN jsonb_typeof(item -> 'ttl') = 'number' THEN trunc((item ->> 'ttl')::numeric)::bigint END
    ) STORED,
    PRIMARY KEY (pk, sk)
);
CREATE INDEX IF NOT EXISTS coa_metric_import_jobs_ttl ON coa_metric_import_jobs (ttl) WHERE ttl IS NOT NULL;

-- ── serve-stack.ts ──────────────────────────────────────────────────────────

CREATE TABLE IF NOT EXISTS coa_session_metadata (
    pk   text COLLATE "C" GENERATED ALWAYS AS (item ->> 'userId') STORED NOT NULL,
    sk   text COLLATE "C" GENERATED ALWAYS AS (item ->> 'sessionId') STORED NOT NULL,
    item jsonb NOT NULL,
    ttl  bigint GENERATED ALWAYS AS (
        CASE WHEN jsonb_typeof(item -> 'ttl') = 'number' THEN trunc((item ->> 'ttl')::numeric)::bigint END
    ) STORED,
    PRIMARY KEY (pk, sk)
);
CREATE INDEX IF NOT EXISTS coa_session_metadata_last_active ON coa_session_metadata
    (((item ->> 'userId') COLLATE "C"), ((item ->> 'lastActiveAt') COLLATE "C"));
CREATE INDEX IF NOT EXISTS coa_session_metadata_ns_last_active ON coa_session_metadata
    (((item ->> 'userId') COLLATE "C"), ((item ->> 'nsLastActiveAt') COLLATE "C"));
CREATE INDEX IF NOT EXISTS coa_session_metadata_ttl ON coa_session_metadata (ttl) WHERE ttl IS NOT NULL;

-- ── Cache invalidation outbox ───────────────────────────────────────────────
-- Stands in for the DynamoDB streams on roles and resource-role-mappings. Each
-- committed change adds an outbox row and a NOTIFY carrying its id; a listener
-- that missed notifications catches up from rows with processed_at IS NULL.

CREATE TABLE IF NOT EXISTS coa_cache_invalidation_outbox (
    id           bigserial PRIMARY KEY,
    table_name   text NOT NULL,
    operation    text NOT NULL,
    pk           text NOT NULL,
    sk           text,
    old_item     jsonb,
    new_item     jsonb,
    created_at   timestamptz NOT NULL DEFAULT now(),
    processed_at timestamptz
);
CREATE INDEX IF NOT EXISTS coa_cache_invalidation_outbox_pending
    ON coa_cache_invalidation_outbox (id) WHERE processed_at IS NULL;

CREATE OR REPLACE FUNCTION coa_enqueue_cache_invalidation() RETURNS trigger
LANGUAGE plpgsql AS $$
DECLARE
    row_pk    text;
    row_sk    text;
    outbox_id bigint;
BEGIN
    IF TG_OP = 'UPDATE' AND OLD.item = NEW.item THEN
        RETURN NULL;
    END IF;
    IF TG_OP = 'DELETE' THEN
        row_pk := OLD.pk;
        row_sk := OLD.sk;
    ELSE
        row_pk := NEW.pk;
        row_sk := NEW.sk;
    END IF;
    INSERT INTO coa_cache_invalidation_outbox (table_name, operation, pk, sk, old_item, new_item)
    VALUES (
        TG_TABLE_NAME,
        TG_OP,
        row_pk,
        row_sk,
        CASE WHEN TG_OP <> 'INSERT' THEN OLD.item END,
        CASE WHEN TG_OP <> 'DELETE' THEN NEW.item END
    )
    RETURNING id INTO outbox_id;
    -- NOTIFY payloads are capped at 8000 bytes, so items travel in the outbox row only.
    PERFORM pg_notify(
        'coa_cache_invalidation',
        json_build_object('id', outbox_id, 'table', TG_TABLE_NAME, 'op', TG_OP, 'pk', row_pk, 'sk', row_sk)::text
    );
    RETURN NULL;
END;
$$;

DROP TRIGGER IF EXISTS coa_roles_cache_invalidation ON coa_roles;
CREATE TRIGGER coa_roles_cache_invalidation
    AFTER INSERT OR UPDATE OR DELETE ON coa_roles
    FOR EACH ROW EXECUTE FUNCTION coa_enqueue_cache_invalidation();

DROP TRIGGER IF EXISTS coa_resource_role_mappings_cache_invalidation ON coa_resource_role_mappings;
CREATE TRIGGER coa_resource_role_mappings_cache_invalidation
    AFTER INSERT OR UPDATE OR DELETE ON coa_resource_role_mappings
    FOR EACH ROW EXECUTE FUNCTION coa_enqueue_cache_invalidation();

-- ── TTL ─────────────────────────────────────────────────────────────────────
-- DynamoDB deletes expired items in the background; nothing does that here
-- unless a scheduler (pg_cron or a Kubernetes CronJob) calls coa_reap_expired().
-- Like DynamoDB, reads still return items that expired but are not yet reaped.

CREATE OR REPLACE FUNCTION coa_reap_expired(batch_size integer DEFAULT 10000) RETURNS bigint
LANGUAGE plpgsql AS $$
DECLARE
    now_epoch  bigint := extract(epoch FROM now())::bigint;
    table_name text;
    reaped     bigint;
    total      bigint := 0;
BEGIN
    FOREACH table_name IN ARRAY ARRAY['coa_idempotency', 'coa_namespaces', 'coa_metric_import_jobs', 'coa_session_metadata']
    LOOP
        EXECUTE format(
            'DELETE FROM %I WHERE ctid = ANY (ARRAY('
            'SELECT ctid FROM %I WHERE ttl IS NOT NULL AND ttl <= $1 LIMIT $2 FOR UPDATE SKIP LOCKED))',
            table_name, table_name
        ) USING now_epoch, batch_size;
        GET DIAGNOSTICS reaped = ROW_COUNT;
        total := total + reaped;
    END LOOP;
    RETURN total;
END;
$$;

COMMIT;
