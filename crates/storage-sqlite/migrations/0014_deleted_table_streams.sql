-- Copyright 2026 ExtendDB contributors
-- SPDX-License-Identifier: Apache-2.0
--
-- Migration 14, deleted_table_streams, SQLite. DeleteTable keeps a deleted
-- table's stream describable, listed and readable for the retention window,
-- as the service does. deleted_table_streams holds what the table row held
-- for the stream, and stream_shards is rebuilt without its key to tables, so
-- deleting the table row no longer deletes the shards and, through
-- stream_records' key to stream_shards, the records. The runner turns
-- foreign keys off around this body, so dropping the old stream_shards does
-- not cascade into stream_records. IF NOT EXISTS and IF EXISTS make a second
-- run change nothing but the copy, which keeps every row.

CREATE TABLE IF NOT EXISTS deleted_table_streams (
    table_id TEXT PRIMARY KEY,
    account_id TEXT NOT NULL,
    table_name TEXT NOT NULL,
    stream_label TEXT NOT NULL,
    stream_specification TEXT,
    key_schema TEXT NOT NULL,
    deleted_at TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_deleted_table_streams_name
    ON deleted_table_streams (account_id, table_name);

CREATE TABLE IF NOT EXISTS stream_shards_0014 (
    shard_id TEXT PRIMARY KEY,
    table_id TEXT NOT NULL,
    parent_shard_id TEXT,
    starting_sequence_number TEXT NOT NULL,
    ending_sequence_number TEXT,
    created_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ','now'))
);

INSERT OR IGNORE INTO stream_shards_0014
    (shard_id, table_id, parent_shard_id, starting_sequence_number,
     ending_sequence_number, created_at)
SELECT shard_id, table_id, parent_shard_id, starting_sequence_number,
       ending_sequence_number, created_at
FROM stream_shards;

DROP TABLE IF EXISTS stream_shards;

ALTER TABLE stream_shards_0014 RENAME TO stream_shards;

CREATE INDEX IF NOT EXISTS idx_stream_shards_table ON stream_shards (table_id);
