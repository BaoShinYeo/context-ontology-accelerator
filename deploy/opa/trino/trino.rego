# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

# Trino access control for the on-prem profile: replaces the Lake Formation
# grants the AWS path issues in coa_sources (grant_consumer_select,
# grant_consumer_select_native, grant_iam_allowed_principals).
#
# LF grants the serve role DESCRIBE on each discovered schema of a source's
# catalog and SELECT/DESCRIBE on all its tables. Here the grant is per
# namespace: serve runs each query as the session user "coa-ns-<namespace>", and
# that user may read exactly the (catalog, schema) pairs published for the
# namespace's sources.
#
# Data (pushed by coa_sources.database.opa_grants):
#   data.coa.trino.grants[<namespace>][<source id>] = {"catalog": c, "schemas": [s, ...]}
# Config (deployment, e.g. a ConfigMap-mounted data file):
#   data.coa.trino.config.service_users  - principals that register catalogs and impersonate
#   data.coa.trino.config.catalog_prefix - the "{sanitizedPrefix}ds_" catalog-name window
#
# Trino: opa.policy.uri=.../v1/data/trino/allow, opa.policy.batched-uri=.../v1/data/trino/batch

package trino

import rego.v1

namespace_user_prefix := "coa-ns-"

default allow := false

user := input.context.identity.user

operation := input.action.operation

default service_users := {"coa"}

service_users := {u | some u in data.coa.trino.config.service_users} if data.coa.trino.config.service_users

default catalog_prefix := ""

catalog_prefix := data.coa.trino.config.catalog_prefix

is_service_user if user in service_users

# The namespace a session user stands for; undefined for any other user.
namespace := ns if {
	startswith(user, namespace_user_prefix)
	ns := substring(user, count(namespace_user_prefix), -1)
	ns != ""
}

# (catalog, schema) pairs granted to the session's namespace.
granted contains [lower(grant.catalog), lower(schema)] if {
	some grant in data.coa.trino.grants[namespace]
	some schema in grant.schemas
}

granted_catalogs contains catalog if some [catalog, _] in granted

owned_catalog(name) if {
	catalog_prefix != ""
	startswith(name, catalog_prefix)
}

# Session properties a namespace session may set (serve's per-query time limit).
namespace_session_properties := {"query_max_run_time"}

# ---- namespace sessions -------------------------------------------------------

allow if {
	namespace
	operation == "ExecuteQuery"
}

allow if {
	namespace
	operation == "SetSystemSessionProperty"
	input.action.resource.systemSessionProperty.name in namespace_session_properties
}

allow if {
	namespace
	operation in {"AccessCatalog", "FilterCatalogs"}
	lower(input.action.resource.catalog.name) in granted_catalogs
}

allow if {
	namespace
	operation in {"ShowSchemas", "FilterSchemas"}
	resource := input.action.resource.schema
	[lower(resource.catalogName), lower(resource.schemaName)] in granted
}

allow if {
	namespace
	operation in {"ShowTables"}
	resource := input.action.resource.schema
	[lower(resource.catalogName), lower(resource.schemaName)] in granted
}

allow if {
	namespace
	operation in {"SelectFromColumns", "FilterTables", "ShowColumns", "FilterColumns"}
	resource := input.action.resource.table
	[lower(resource.catalogName), lower(resource.schemaName)] in granted
}

# ---- service principal --------------------------------------------------------

allow if {
	is_service_user
	operation in {"ExecuteQuery", "FilterCatalogs", "ReadSystemInformation"}
}

allow if {
	is_service_user
	operation == "ImpersonateUser"
	startswith(input.action.resource.user.user, namespace_user_prefix)
}

allow if {
	is_service_user
	operation in {"CreateCatalog", "DropCatalog", "AccessCatalog"}
	owned_catalog(input.action.resource.catalog.name)
}

allow if {
	is_service_user
	operation in {"ShowSchemas", "FilterSchemas", "ShowTables"}
	owned_catalog(input.action.resource.schema.catalogName)
}

allow if {
	is_service_user
	operation in {"SelectFromColumns", "FilterTables", "ShowColumns", "FilterColumns"}
	owned_catalog(input.action.resource.table.catalogName)
}

# ---- batched filtering ----------------------------------------------------------

# Indices of input.action.filterResources the identity may see.
batch contains i if {
	operation != "FilterColumns"
	some i, resource in input.action.filterResources
	allow with input.action.resource as resource
}

# FilterColumns batches one table's columns; access is decided per table.
batch contains i if {
	operation == "FilterColumns"
	table := input.action.filterResources[0].table
	some i, _ in table.columns
	allow with input.action.resource as {"table": object.remove(table, ["columns"])}
}
