// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Direct storage-trait integration tests, ported from the original
//! extenddb-cassandra-plugin repository (its tests/rust suite). They exercise
//! the Cassandra engine's trait implementations directly against a live node
//! at the contact point in `EXTENDDB_TEST_CASSANDRA_CONTACT_POINT` (default
//! 127.0.0.1:9042) — no HTTP server in between — and skip themselves when no
//! Cassandra is reachable (see helpers::skip_without_cassandra).
//!
//! One binary, one module per area, sharing tests/common/mod.rs, which is the
//! in-tree descendant of the plug-in repo's helpers.rs.

#[path = "common/mod.rs"]
mod helpers;

#[path = "direct/access_keys.rs"]
mod access_keys;
#[path = "direct/accounts.rs"]
mod accounts;
#[path = "direct/admin_store.rs"]
mod admin_store;
#[path = "direct/authorization_store.rs"]
mod authorization_store;
#[path = "direct/backup_engine.rs"]
mod backup_engine;
#[path = "direct/cassandra_engine.rs"]
mod cassandra_engine;
#[path = "direct/concurrent_account_creation.rs"]
mod concurrent_account_creation;
#[path = "direct/consistency_levels.rs"]
mod consistency_levels;
#[path = "direct/consistency_shape.rs"]
mod consistency_shape;
#[path = "direct/delete_item.rs"]
mod delete_item;
#[path = "direct/deleting_window.rs"]
mod deleting_window;
#[path = "direct/groups.rs"]
mod groups;
#[path = "direct/gsi_worker_pass.rs"]
mod gsi_worker_pass;
#[path = "direct/iam_leftovers.rs"]
mod iam_leftovers;
#[path = "direct/index.rs"]
mod index;
#[path = "direct/index_delay_reads.rs"]
mod index_delay_reads;
#[path = "direct/index_propagation_setting.rs"]
mod index_propagation_setting;
#[path = "direct/keyspace_migrations.rs"]
mod keyspace_migrations;
#[cfg(feature = "test-hooks")]
#[path = "direct/large_item_claimed_clock.rs"]
mod large_item_claimed_clock;
#[cfg(feature = "test-hooks")]
#[path = "direct/large_item_claimed_skew.rs"]
mod large_item_claimed_skew;
#[cfg(feature = "test-hooks")]
#[path = "direct/large_item_delete_claim.rs"]
mod large_item_delete_claim;
#[cfg(feature = "test-hooks")]
#[path = "direct/large_item_delete_hold_insert.rs"]
mod large_item_delete_hold_insert;
#[cfg(feature = "test-hooks")]
#[path = "direct/large_item_delete_hold_lost.rs"]
mod large_item_delete_hold_lost;
#[cfg(feature = "test-hooks")]
#[path = "direct/large_item_delete_outcomes.rs"]
mod large_item_delete_outcomes;
#[path = "direct/large_item_deletes.rs"]
mod large_item_deletes;
#[cfg(feature = "test-hooks")]
#[path = "direct/large_item_dropped_split.rs"]
mod large_item_dropped_split;
#[cfg(feature = "test-hooks")]
#[path = "direct/large_item_fence_race.rs"]
mod large_item_fence_race;
#[cfg(feature = "test-hooks")]
#[path = "direct/large_item_pauses.rs"]
mod large_item_pauses;
#[path = "direct/large_item_restore.rs"]
mod large_item_restore;
#[cfg(feature = "test-hooks")]
#[path = "direct/large_item_split_faults.rs"]
mod large_item_split_faults;
#[path = "direct/large_item_support.rs"]
mod large_item_support;
#[path = "direct/large_item_writes.rs"]
mod large_item_writes;
#[path = "direct/metadata_engine.rs"]
mod metadata_engine;
#[path = "direct/metrics_store.rs"]
mod metrics_store;
#[path = "direct/policies.rs"]
mod policies;
#[path = "direct/pool_size.rs"]
mod pool_size;
#[path = "direct/put_get_item.rs"]
mod put_get_item;
#[path = "direct/query.rs"]
mod query;
#[path = "direct/query_rows_without_item.rs"]
mod query_rows_without_item;
#[path = "direct/restore_timing.rs"]
mod restore_timing;
#[path = "direct/restore_write.rs"]
mod restore_write;
#[path = "direct/restore_write_controls.rs"]
mod restore_write_controls;
#[path = "direct/roles.rs"]
mod roles;
#[path = "direct/scan.rs"]
mod scan;
#[path = "direct/scan_rows_without_item.rs"]
mod scan_rows_without_item;
#[path = "direct/scan_sort_key_types.rs"]
mod scan_sort_key_types;
#[path = "direct/secret_rows.rs"]
mod secret_rows;
#[path = "direct/settings_store.rs"]
mod settings_store;
#[path = "direct/snapshot_engine.rs"]
mod snapshot_engine;
#[path = "direct/stream_at_timestamp.rs"]
mod stream_at_timestamp;
#[path = "direct/stream_disable.rs"]
mod stream_disable;
#[path = "direct/stream_endings.rs"]
mod stream_endings;
#[path = "direct/stream_ownership.rs"]
mod stream_ownership;
#[path = "direct/stream_split_record_batch.rs"]
#[cfg(feature = "test-hooks")]
mod stream_split_record_batch;
#[path = "direct/stream_unstored_number.rs"]
#[cfg(feature = "test-hooks")]
mod stream_unstored_number;
#[path = "direct/streams.rs"]
mod streams;
#[path = "direct/table_engine.rs"]
mod table_engine;
#[path = "direct/transact_get_items.rs"]
mod transact_get_items;
#[cfg(feature = "test-hooks")]
#[path = "direct/transact_token_support.rs"]
mod transact_token_support;
#[cfg(feature = "test-hooks")]
#[path = "direct/transact_write_commit_window.rs"]
mod transact_write_commit_window;
#[path = "direct/transact_write_items.rs"]
mod transact_write_items;
#[cfg(feature = "test-hooks")]
#[path = "direct/transact_write_marked_reads.rs"]
mod transact_write_marked_reads;
#[cfg(feature = "test-hooks")]
#[path = "direct/transact_write_planted_rows.rs"]
mod transact_write_planted_rows;
#[cfg(feature = "test-hooks")]
#[path = "direct/transact_write_prepare_window.rs"]
mod transact_write_prepare_window;
#[path = "direct/transact_write_rollback_after_commit.rs"]
mod transact_write_rollback_after_commit;
#[path = "direct/transact_write_rollback_release.rs"]
mod transact_write_rollback_release;
#[path = "direct/transact_write_stream_batch_limit.rs"]
mod transact_write_stream_batch_limit;
#[path = "direct/transact_write_stream_images.rs"]
mod transact_write_stream_images;
#[path = "direct/transact_write_stream_records.rs"]
mod transact_write_stream_records;
#[path = "direct/transact_write_stream_sequence.rs"]
mod transact_write_stream_sequence;
#[path = "direct/transact_write_stream_size_sweep.rs"]
mod transact_write_stream_size_sweep;
#[path = "direct/transact_write_stream_tables.rs"]
mod transact_write_stream_tables;
#[cfg(feature = "test-hooks")]
#[path = "direct/transact_write_token_claim.rs"]
mod transact_write_token_claim;
#[cfg(feature = "test-hooks")]
#[path = "direct/transact_write_token_in_flight.rs"]
mod transact_write_token_in_flight;
#[cfg(feature = "test-hooks")]
#[path = "direct/transact_write_token_recovery.rs"]
mod transact_write_token_recovery;
#[cfg(feature = "test-hooks")]
#[path = "direct/transact_write_token_time.rs"]
mod transact_write_token_time;
#[cfg(feature = "test-hooks")]
#[path = "direct/transact_write_uncommitted_reads.rs"]
mod transact_write_uncommitted_reads;
#[path = "direct/transaction_ledger.rs"]
mod transaction_ledger;
#[cfg(feature = "test-hooks")]
#[path = "direct/transaction_recovery_recreated.rs"]
mod transaction_recovery_recreated;
#[path = "direct/transaction_recovery_tables.rs"]
mod transaction_recovery_tables;
#[cfg(feature = "test-hooks")]
#[path = "direct/update_item_retry.rs"]
mod update_item_retry;
#[path = "direct/users.rs"]
mod users;

// The login attempt records of the rate limiter.
#[path = "direct/login_attempts.rs"]
mod login_attempts;
