-- Copyright 2026 ExtendDB contributors
-- SPDX-License-Identifier: Apache-2.0
--
-- Migration 14, deleted_table_streams, Cassandra catalog keyspace. DeleteTable
-- keeps a deleted table's stream describable, listed and readable for the
-- retention window, as the service does. deleted_table_streams holds what the
-- tables row held for the stream, one row per deleted table, found by account
-- and table name, and by table id through the index for a shard's account.
-- DeleteTable writes the row with the stream records' TTL, so it expires with
-- the records. The shards and records stay in the account keyspace, where
-- DeleteTable never removed them. IF NOT EXISTS makes a second run change
-- nothing. The runner writes the catalog keyspace in front of each table.

CREATE TABLE IF NOT EXISTS deleted_table_streams (
    account_id text,
    table_name text,
    table_id text,
    stream_label text,
    stream_specification text,
    key_schema text,
    deleted_at timestamp,
    PRIMARY KEY ((account_id), table_name, table_id)
);

CREATE INDEX IF NOT EXISTS ON deleted_table_streams (table_id);
