-- Copyright 2026 ExtendDB contributors
-- SPDX-License-Identifier: Apache-2.0
--
-- Migration 17, login_attempts_by_source, Cassandra catalog keyspace:
-- replaces login_attempts with two tables that hold one row for each failed
-- login. login_attempts keys a row by its principal and its millisecond, so
-- two failures of one principal in the same millisecond were one row (#2089),
-- and it has no partition of a source address, so the count of an address's
-- failures read the whole table (#696). In both new tables a row is keyed by
-- its millisecond and a random attempt_id. login_attempts_by_principal is
-- partitioned by the principal and login_attempts_by_source by the source
-- address. A failure from a source is written to both, and a failure without
-- one to the first only. A primary key cannot be changed, so the tables are
-- new. The rows of login_attempts are dropped, not copied: the limiter counts
-- the failures of the last 15 minutes only. IF NOT EXISTS and IF EXISTS make
-- a second run change nothing. The runner writes the catalog keyspace in
-- front of each table.

CREATE TABLE IF NOT EXISTS login_attempts_by_principal (
    principal text,
    attempted_at timestamp,
    attempt_id uuid,
    source_ip text,
    PRIMARY KEY ((principal), attempted_at, attempt_id)
) WITH CLUSTERING ORDER BY (attempted_at DESC, attempt_id ASC);

CREATE TABLE IF NOT EXISTS login_attempts_by_source (
    source_ip text,
    attempted_at timestamp,
    attempt_id uuid,
    principal text,
    PRIMARY KEY ((source_ip), attempted_at, attempt_id)
) WITH CLUSTERING ORDER BY (attempted_at DESC, attempt_id ASC);

DROP TABLE IF EXISTS login_attempts;
