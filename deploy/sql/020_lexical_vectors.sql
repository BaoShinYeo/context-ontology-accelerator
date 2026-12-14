-- Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
-- SPDX-License-Identifier: Apache-2.0
--
-- graphrag-lexical-graph's pgvector store (COA_PGVECTOR_URI) creates its tables
-- in the `graphrag` schema but not the schema itself. The vector extension is
-- enabled on the database by the platform (CNPG Database `extensions`).
CREATE SCHEMA IF NOT EXISTS graphrag;
