-- Copyright 2026 ExtendDB contributors
-- SPDX-License-Identifier: Apache-2.0
--
-- Migration 14, deleted_table_streams, PostgreSQL catalog database. DeleteTable
-- keeps a deleted table's stream describable, listed and readable for the
-- retention window, as the service does. deleted_table_streams holds what the
-- table row held for the stream; the shards and records are in the data
-- database, which DeleteTable does not touch. A deployment with one database
-- keeps its shards in this stream_shards, so its key to tables goes: deleting
-- the table row would remove the shards and records. IF NOT EXISTS and IF
-- EXISTS make a second run change nothing.

CREATE TABLE IF NOT EXISTS deleted_table_streams (
    table_id TEXT PRIMARY KEY,
    account_id TEXT NOT NULL,
    table_name TEXT NOT NULL,
    stream_label TEXT NOT NULL,
    stream_specification JSONB,
    key_schema JSONB NOT NULL,
    deleted_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_deleted_table_streams_name
    ON deleted_table_streams (account_id, table_name);

ALTER TABLE stream_shards DROP CONSTRAINT IF EXISTS stream_shards_table_id_fkey;
