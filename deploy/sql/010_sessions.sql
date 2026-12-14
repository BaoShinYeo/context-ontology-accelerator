-- Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
-- SPDX-License-Identifier: Apache-2.0

-- Conversation memory for the on-prem profile (COA_PLATFORM=onprem): the
-- context manager's Postgres stand-in for AgentCore Memory short-term events
-- (coa_serve.pg_memory). One row per event; an event holds the messages of one
-- add_turns call, in order, in the AgentCore payload shape:
--   [{"conversational": {"role": "USER", "content": {"text": "..."}}}, ...]

CREATE TABLE IF NOT EXISTS coa_session_events (
    seq        bigserial   PRIMARY KEY,
    event_id   text        NOT NULL UNIQUE,
    actor_id   text        NOT NULL,
    session_id text        NOT NULL,
    payload    jsonb       NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now()
);

-- Every read and delete is scoped to one (actor, session), newest event first.
CREATE INDEX IF NOT EXISTS coa_session_events_session_idx
    ON coa_session_events (actor_id, session_id, seq DESC);

-- For a retention job (AgentCore Memory expires events; nothing does here by itself).
CREATE INDEX IF NOT EXISTS coa_session_events_created_idx
    ON coa_session_events (created_at);
