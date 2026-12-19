# Architecture Decision Records

ADRs record decisions that have been made. They are short, immutable once
accepted, and numbered sequentially.

## When to write an ADR

Write an ADR when you make a decision that:

- A future contributor would otherwise have to reverse-engineer from code
- Has tradeoffs that should be visible (rejected options, constraints)
- Affects more than one component or cuts across crates

ADRs are *records*, not proposals. If you are still soliciting input, write an
[RFC](../rfcs/README.md) instead.

## Process

1. Copy `0000-template.md` to `NNNN-short-title.md`, where `NNNN` is the next
   unused number.
2. Fill in Context, Options Considered, Decision, Rationale, Consequences.
3. Open a PR. Discussion happens inline.
4. On merge, the ADR is Accepted. Subsequent decisions that override it should
   create a new ADR and update the original's Status to "Superseded by ADR-NNNN".
   A decision that a later design document replaces in part updates its Status
   to "Superseded in part by [document]", and that document states which parts.

ADRs are never edited after acceptance except to update Status. To change a
decision, write a new ADR.

## Index

| # | Title | Status |
|---|-------|--------|
| [0001](0001-documentation-format.md) | Documentation format: Markdown over LaTeX | Accepted |
| [0002](0002-sql-injection-defense.md) | SQL injection defense | Accepted |
| [0003](0003-catalog-migration-mechanism.md) | Adopt sqlx::migrate for PostgreSQL catalog and data schema migrations | Superseded by [ADR-0023](0023-catalog-migrations.md) |
| [0004](0004-vector-search-exact-scan.md) | Vector search is an exact scan over one row per vector | Accepted |
| [0005](0005-index-build-lifecycle-ownership.md) | Index-build lifecycle stays in the backend until a second backend needs it | Accepted |
| [0006](0006-pgvector-storage-and-scoring.md) | Vector storage on PostgreSQL uses pgvector's type, and the engine decides what it cannot compute | Accepted |
| [0010](0010-cassandra-ttl-expiration-queue.md) | Cassandra: durable sharded expiration queue for TTL | Accepted |
| [0011](0011-cassandra-foreign-key-emulation.md) | Cassandra: foreign key constraint emulation | Accepted |
| [0012](0012-cassandra-transaction-atomicity-patterns.md) | Cassandra: transaction and atomicity patterns for IAM catalog | Accepted |
| [0013](0013-cassandra-keyspace-awareness.md) | Cassandra: dynamic keyspace construction | Accepted |
| [0014](0014-cassandra-upsert-semantics.md) | Cassandra: natural UPSERT semantics | Accepted |
| [0015](0015-cassandra-account-keyspace-provisioning.md) | Cassandra: account keyspace provisioning timing | Accepted |
| [0016](0016-cassandra-index-table-primary-key-structure.md) | Cassandra: index table primary-key structure | Accepted |
| [0017](0017-cassandra-transaction-implementation.md) | Cassandra: TransactWriteItems / TransactGetItems implementation | Draft |
| [0018](0018-cassandra-stream-implementation.md) | Cassandra: DynamoDB Streams implementation | Draft |
| [0019](0019-cassandra-logical-backup-restore.md) | Cassandra: logical backup and restore | Superseded in part by [the backup and restore design](../design/15-backup-restore.md) (section 10) |
| [0020](0020-cassandra-occ-update-item.md) | Cassandra: optimistic concurrency control for UpdateItem and PutItem | Accepted |
| [0021](0021-cassandra-lwt-delete-atomicity-gap.md) | Cassandra: LWT delete atomicity gap and required worker/saga pattern | Accepted |
| [0022](0022-trust-policy-deny-over-allow.md) | Role trust-policy evaluation follows IAM Deny-over-Allow order | Accepted |
| [0023](0023-catalog-migrations.md) | One list of catalog migrations for every backend, with a ledger in every store | Accepted |
| [0024](0024-read-options-parameter.md) | Read consistency reaches storage as a `ReadOptions` parameter | Accepted |
| [0026](0026-credential-crypto-on-aws-lc.md) | Credential cryptography uses AWS-LC through aws-lc-rs | Accepted |
| [0027](0027-cassandra-index-row-version-stamps.md) | Cassandra: index rows carry the base-row version as their write timestamp | Accepted |
| [0028](0028-backend-classified-client-error.md) | A backend-classified client error passes through the engine unchanged | Accepted |
| [0029](0029-crates-io-packaging.md) | The workspace crates go to crates.io together, at one version with exact pins | Accepted |
| [0031](0031-search-condition-grammar.md) | SearchVectors serves the extended search condition grammar from its own parser, behind a feature and a setting | Proposed |
| [0032](0032-u0000-on-postgresql-and-mongodb.md) | How the PostgreSQL and MongoDB backends store U+0000 | Accepted |
| [0033](0033-cassandra-large-write-batches.md) | Cassandra: a large item's write runs as several batches Cassandra accepts | Accepted |

---

## License

Copyright 2026 ExtendDB contributors. Licensed under the Apache License, Version 2.0.
See [LICENSE](../../LICENSE) for the full text.

This software is provided "as is" without warranty of any kind. ExtendDB is an open
source project maintained by AWS. It is not Amazon DynamoDB or an AWS service.
"DynamoDB" is a trademark of Amazon.com, Inc. or its affiliates.
