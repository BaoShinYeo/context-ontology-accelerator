# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

package trino_test

import rego.v1

import data.trino

grants := {
	"tenant-a": {"src-1": {"catalog": "coadevds_aaa", "schemas": ["sales", "HR"]}},
	"tenant-b": {"src-2": {"catalog": "coadevds_bbb", "schemas": ["public"]}},
}

config := {"service_users": ["coa-svc"], "catalog_prefix": "coadevds_"}

req(user, operation, resource) := {
	"context": {"identity": {"user": user, "groups": []}},
	"action": {"operation": operation, "resource": resource},
}

table(catalog, schema, name) := {"table": {
	"catalogName": catalog,
	"schemaName": schema,
	"tableName": name,
	"columns": ["id"],
}}

allowed(doc) if {
	trino.allow with input as doc with data.coa.trino.grants as grants with data.coa.trino.config as config
}

batch(user, operation, resources) := result if {
	doc := {"context": {"identity": {"user": user}}, "action": {"operation": operation, "filterResources": resources}}
	result := trino.batch with input as doc with data.coa.trino.grants as grants with data.coa.trino.config as config
}

# ---- namespace sessions --------------------------------------------------------

test_namespace_reads_its_granted_schema if {
	allowed(req("coa-ns-tenant-a", "SelectFromColumns", table("coadevds_aaa", "sales", "orders")))
}

test_grant_matching_is_case_insensitive if {
	allowed(req("coa-ns-tenant-a", "SelectFromColumns", table("COADEVDS_AAA", "hr", "people")))
}

test_namespace_cannot_read_another_namespace_catalog if {
	not allowed(req("coa-ns-tenant-a", "SelectFromColumns", table("coadevds_bbb", "public", "t")))
}

test_namespace_cannot_read_an_ungranted_schema_in_its_catalog if {
	not allowed(req("coa-ns-tenant-a", "SelectFromColumns", table("coadevds_aaa", "finance", "t")))
}

test_namespace_cannot_read_system_or_information_schema if {
	not allowed(req("coa-ns-tenant-a", "SelectFromColumns", table("system", "runtime", "queries")))
	not allowed(req("coa-ns-tenant-a", "SelectFromColumns", table("coadevds_aaa", "information_schema", "tables")))
}

test_namespace_catalog_and_schema_visibility if {
	allowed(req("coa-ns-tenant-a", "AccessCatalog", {"catalog": {"name": "coadevds_aaa"}}))
	not allowed(req("coa-ns-tenant-a", "AccessCatalog", {"catalog": {"name": "coadevds_bbb"}}))
	allowed(req("coa-ns-tenant-a", "ShowSchemas", {"schema": {"catalogName": "coadevds_aaa", "schemaName": "sales"}}))
	not allowed(req("coa-ns-tenant-a", "ShowSchemas", {"schema": {"catalogName": "coadevds_aaa", "schemaName": "x"}}))
}

test_namespace_may_run_queries_and_set_only_the_time_limit if {
	allowed(req("coa-ns-tenant-a", "ExecuteQuery", {}))
	allowed(req("coa-ns-tenant-a", "SetSystemSessionProperty", {"systemSessionProperty": {"name": "query_max_run_time"}}))
	not allowed(req("coa-ns-tenant-a", "SetSystemSessionProperty", {"systemSessionProperty": {"name": "query_max_memory"}}))
}

test_namespace_cannot_write_or_manage_catalogs if {
	not allowed(req("coa-ns-tenant-a", "InsertIntoTable", table("coadevds_aaa", "sales", "orders")))
	not allowed(req("coa-ns-tenant-a", "DeleteFromTable", table("coadevds_aaa", "sales", "orders")))
	not allowed(req("coa-ns-tenant-a", "CreateCatalog", {"catalog": {"name": "coadevds_aaa"}}))
	not allowed(req("coa-ns-tenant-a", "DropCatalog", {"catalog": {"name": "coadevds_aaa"}}))
	not allowed(req("coa-ns-tenant-a", "ImpersonateUser", {"user": {"user": "coa-ns-tenant-b"}}))
}

test_unknown_namespace_and_unrelated_users_get_nothing if {
	not allowed(req("coa-ns-tenant-c", "SelectFromColumns", table("coadevds_aaa", "sales", "orders")))
	not allowed(req("coa-ns-", "ExecuteQuery", {}))
	not allowed(req("alice", "ExecuteQuery", {}))
	not allowed(req("alice", "SelectFromColumns", table("coadevds_aaa", "sales", "orders")))
}

test_revoked_grant_denies if {
	doc := req("coa-ns-tenant-a", "SelectFromColumns", table("coadevds_aaa", "sales", "orders"))
	not trino.allow with input as doc with data.coa.trino.grants as {"tenant-a": {}} with data.coa.trino.config as config
}

# ---- service principal ---------------------------------------------------------

test_service_user_manages_only_prefixed_catalogs if {
	allowed(req("coa-svc", "CreateCatalog", {"catalog": {"name": "coadevds_new"}}))
	allowed(req("coa-svc", "DropCatalog", {"catalog": {"name": "coadevds_new"}}))
	not allowed(req("coa-svc", "CreateCatalog", {"catalog": {"name": "hive"}}))
	not allowed(req("coa-svc", "DropCatalog", {"catalog": {"name": "system"}}))
}

test_service_user_impersonates_only_namespace_users if {
	allowed(req("coa-svc", "ImpersonateUser", {"user": {"user": "coa-ns-tenant-a"}}))
	not allowed(req("coa-svc", "ImpersonateUser", {"user": {"user": "admin"}}))
}

test_service_user_reads_owned_catalogs_only if {
	allowed(req("coa-svc", "SelectFromColumns", table("coadevds_aaa", "information_schema", "tables")))
	not allowed(req("coa-svc", "SelectFromColumns", table("hive", "default", "t")))
}

test_service_users_default_when_unconfigured if {
	trino.allow with input as req("coa", "ExecuteQuery", {}) with data.coa.trino.config as {}
	not trino.allow with input as req("coa-svc", "ExecuteQuery", {}) with data.coa.trino.config as {}
}

test_no_catalog_prefix_means_no_catalog_management if {
	doc := req("coa", "CreateCatalog", {"catalog": {"name": "anything"}})
	not trino.allow with input as doc with data.coa.trino.config as {}
}

# ---- batched filtering -----------------------------------------------------------

test_batch_filters_catalogs if {
	resources := [{"catalog": {"name": "coadevds_bbb"}}, {"catalog": {"name": "coadevds_aaa"}}, {"catalog": {"name": "system"}}]
	batch("coa-ns-tenant-a", "FilterCatalogs", resources) == {1}
}

test_batch_filters_tables if {
	resources := [table("coadevds_aaa", "sales", "orders"), table("coadevds_aaa", "finance", "ledger")]
	batch("coa-ns-tenant-a", "FilterTables", resources) == {0}
}

test_batch_filters_columns_per_table if {
	orders := {"table": {
		"catalogName": "coadevds_aaa",
		"schemaName": "sales",
		"tableName": "orders",
		"columns": ["id", "amount", "ts"],
	}}
	batch("coa-ns-tenant-a", "FilterColumns", [orders]) == {0, 1, 2}
	count(batch("coa-ns-tenant-b", "FilterColumns", [orders])) == 0
}
