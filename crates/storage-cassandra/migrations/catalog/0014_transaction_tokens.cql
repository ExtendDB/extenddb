-- Copyright 2026 ExtendDB contributors
-- SPDX-License-Identifier: Apache-2.0
--
-- Migration 14, transaction_tokens, Cassandra catalog keyspace: the
-- ClientRequestToken rows of TransactWriteItems, one partition per account
-- and token (#1718). idempotency_tokens_by_account keeps every token of an
-- account in one partition, where the lightweight transactions of different
-- tokens contend. state is IN_FLIGHT while the send of ledger entry txn_id
-- holds the token and COMMITTED once that transaction committed, and fingerprint
-- is the request's. The rows of idempotency_tokens_by_account stay where
-- they are and are read as committed tokens. IF NOT EXISTS makes a second
-- run change nothing. The runner writes the catalog keyspace in front of
-- the table.

CREATE TABLE IF NOT EXISTS transaction_tokens (
    account_id text,
    "token" text,
    state text,
    txn_id uuid,
    fingerprint text,
    created_at timestamp,
    PRIMARY KEY ((account_id, "token"))
);
