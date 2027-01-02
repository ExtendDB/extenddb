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
-- new. The rows of login_attempts are not copied: the limiter counts the
-- failures of the last 15 minutes only. TRUNCATE empties login_attempts and
-- keeps the table, which no release reads. A drop needs the DROP
-- permission, which init does not grant the application role under
-- CassandraAuthorizer, and migrate --yes and serve --migrate run as that
-- role. IF NOT EXISTS makes a second run of the creates change nothing. The
-- runner writes the catalog keyspace in front of each table.
--
-- The cleanup sweep reads the partition keys of each table, and that read
-- counts each tombstone younger than the table's gc_grace_seconds: one for
-- each failure a delete of its principal clears, two for each partition the
-- sweep empties. Past 100,000 (tombstone_failure_threshold) the read fails
-- and the sweep deletes nothing. 960 s, the age past which the server's
-- sweep deletes a failure, keeps the count to the tombstones of the last 16
-- minutes. A failure that comes back after that, on a replica that missed
-- its delete, is older than the 15 minutes the limiter counts, and the next
-- sweep deletes it.

CREATE TABLE IF NOT EXISTS login_attempts_by_principal (
    principal text,
    attempted_at timestamp,
    attempt_id uuid,
    source_ip text,
    PRIMARY KEY ((principal), attempted_at, attempt_id)
) WITH CLUSTERING ORDER BY (attempted_at DESC, attempt_id ASC)
  AND gc_grace_seconds = 960;

CREATE TABLE IF NOT EXISTS login_attempts_by_source (
    source_ip text,
    attempted_at timestamp,
    attempt_id uuid,
    principal text,
    PRIMARY KEY ((source_ip), attempted_at, attempt_id)
) WITH CLUSTERING ORDER BY (attempted_at DESC, attempt_id ASC)
  AND gc_grace_seconds = 960;

TRUNCATE login_attempts;
