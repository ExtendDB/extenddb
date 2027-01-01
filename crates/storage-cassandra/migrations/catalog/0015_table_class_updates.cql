-- Copyright 2026 ExtendDB contributors
-- SPDX-License-Identifier: Apache-2.0
--
-- Migration 15, table_class_updates, Cassandra catalog keyspace: a
-- table_class_updates column on tables, holding the times of the table's
-- TableClass changes of the last 30 days (a JSON array of epoch seconds),
-- which UpdateTable counts (#2013). A row without a value has no recorded
-- change. ADD IF NOT EXISTS makes a second run change nothing.

ALTER TABLE tables ADD IF NOT EXISTS table_class_updates text;
