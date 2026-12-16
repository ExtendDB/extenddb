-- Copyright 2026 ExtendDB contributors
-- SPDX-License-Identifier: Apache-2.0
--
-- Migration 14, table_class_updates, PostgreSQL catalog database: a nullable
-- table_class_updates column on tables, holding the times of the table's
-- TableClass changes of the last 30 days (a JSON array of epoch seconds),
-- which UpdateTable counts (#2013). A row without a value has no recorded
-- change. IF NOT EXISTS makes a second run change nothing.

ALTER TABLE tables ADD COLUMN IF NOT EXISTS table_class_updates TEXT;
