// SPDX-License-Identifier: Apache-2.0

//! Live MongoDB test of the 10 minutes a `TransactWriteItems` token stays in
//! use. The rows are the ones measured on the service in us-east-1 on
//! 2026-12-19, two runs of each. At 570 s after the first answer, the same
//! request replays and a request with other parameters is refused. At 610 s,
//! the next request with the token runs as a new one, whatever its
//! parameters, and the token then refuses the other parameters.
//!
//! Each row ages a token document by moving its `created_at` back, on
//! databases the migrations created, so that the data database has the
//! indexes of a served deployment. The test reads the replica set URI from
//! `EXTENDDB_TEST_MONGODB_URI` and is `#[ignore]`d, like the tests in the
//! parent module.

use bson::{Document, doc};
use extenddb_core::expression::{Expr, UpdateAction};
use extenddb_core::types::{Item, ReturnValuesOnConditionCheckFailure, TableKeyInfo};
use extenddb_storage::error::StorageError;
use extenddb_storage::migrations::MigrationId;
use extenddb_storage::{DataEngine, IdempotencyKey, TransactWriteOp};

use super::{finish, item_key, maps, n, path, scratch_engine, stored, table, with};
use crate::MongoEngine;
use crate::data::item_to_document;
use crate::migrations::{MongoTarget, migrate_through_for_tests};

const ACCOUNT: &str = "123456789012";

/// One row of `ROWS`.
type Row = (i64, [(&'static str, &'static str); 2], u32);

/// The measured rows: the age of the token when the late requests are sent,
/// in milliseconds, the late requests in order with their answers, and the
/// number of requests that ran. Each late request is named by its
/// fingerprint. The first request has the fingerprint `fp-1`. `ran` is a
/// request that runs as a new one. `replay` and `mismatch` are
/// `IdempotentReplay` and `IdempotentMismatch`, which write nothing.
const ROWS: [Row; 3] = [
    (570_000, [("fp-1", "replay"), ("fp-2", "mismatch")], 1),
    (610_000, [("fp-1", "ran"), ("fp-2", "mismatch")], 2),
    (610_000, [("fp-2", "ran"), ("fp-1", "mismatch")], 2),
];

/// An engine on databases that every migration ran in.
async fn migrated_engine() -> MongoEngine {
    let engine = scratch_engine().await;
    let target = MongoTarget::with_databases(
        super::uri(),
        engine.catalog_db.name(),
        engine.data_db.name(),
    );
    migrate_through_for_tests(&target, MigrationId::LATEST)
        .await
        .expect("migrate");
    engine
}

/// A `TransactWriteItems` of one member, `ADD c :v` with `:v` 1, with
/// `token` and the request fingerprint `fingerprint`.
async fn send(
    engine: &MongoEngine,
    key_info: &TableKeyInfo,
    key: &Item,
    token: &str,
    fingerprint: &str,
) -> Result<(), StorageError> {
    let actions = [UpdateAction::Add {
        path: path("c"),
        value: Expr::Placeholder(":v".to_owned()),
    }];
    let maps = maps(n("1"));
    let ops = [TransactWriteOp::Update {
        key_info,
        key,
        actions: &actions,
        condition: None,
        maps: &maps,
        return_values_on_ccf: ReturnValuesOnConditionCheckFailure::None,
        stream: None,
    }];
    let idempotency = IdempotencyKey {
        account_id: ACCOUNT,
        token,
        fingerprint,
    };
    engine
        .transact_write_items(&ops, Some(idempotency))
        .await
        .map(|_| ())
}

fn tokens(engine: &MongoEngine) -> mongodb::Collection<Document> {
    engine.data_db.collection::<Document>("idempotency_tokens")
}

/// The shortest TTL of the indexes of `idempotency_tokens`, in milliseconds:
/// the age from which the TTL monitor can delete a token document.
async fn ttl_ms(engine: &MongoEngine) -> i64 {
    use futures::TryStreamExt;
    let models: Vec<mongodb::IndexModel> = tokens(engine)
        .list_indexes()
        .await
        .expect("list the indexes")
        .try_collect()
        .await
        .expect("read the indexes");
    let shortest = models
        .into_iter()
        .filter_map(|m| m.options?.expire_after)
        .min()
        .expect("a TTL index");
    i64::try_from(shortest.as_millis()).expect("milliseconds")
}

/// Move the `created_at` of `token`'s document `age_ms` back from now.
async fn age(engine: &MongoEngine, token: &str, age_ms: i64) {
    let at = bson::DateTime::from_millis(bson::DateTime::now().timestamp_millis() - age_ms);
    let moved = tokens(engine)
        .update_one(
            doc! { "account_id": ACCOUNT, "token": token },
            doc! { "$set": { "created_at": at } },
        )
        .await
        .expect("age the token");
    assert_eq!(moved.matched_count, 1, "{token}");
}

/// The item holds `c` equal to the number of requests that ran.
async fn assert_ran(engine: &MongoEngine, key_info: &TableKeyInfo, key: &Item, runs: u32) {
    let want = with(key.clone(), "c", n(&runs.to_string()));
    let want = item_to_document(&want, &key_info.key_schema, &key_info.attribute_definitions)
        .expect("document");
    assert_eq!(stored(engine, key_info, key).await, want);
}

/// For each row, a first request runs, its token document is moved back to
/// the row's age, and the late requests answer as the service does at that
/// age. A token still in use at that age must also be younger than the TTL
/// of the collection, so that the TTL monitor cannot delete it.
#[tokio::test]
#[ignore = "needs a MongoDB replica set in EXTENDDB_TEST_MONGODB_URI"]
async fn live_a_token_answers_as_the_service_at_570_and_610_seconds() {
    let engine = migrated_engine().await;
    let ttl_ms = ttl_ms(&engine).await;
    for (row, (age_ms, late, runs)) in ROWS.into_iter().enumerate() {
        let key_info = table(&engine, &format!("token-window-{row}"), false);
        let key = item_key(false);
        let token = format!("token-window-{row}");
        send(&engine, &key_info, &key, &token, "fp-1")
            .await
            .expect("the first request");
        age(&engine, &token, age_ms).await;
        if late[0].1 != "ran" {
            assert!(
                age_ms < ttl_ms,
                "row {row}: a TTL of {ttl_ms} ms lets MongoDB delete a token in use at {age_ms} ms"
            );
        }
        for (fingerprint, want) in late {
            let got = match send(&engine, &key_info, &key, &token, fingerprint).await {
                Ok(()) => "ran",
                Err(StorageError::IdempotentReplay { .. }) => "replay",
                Err(StorageError::IdempotentMismatch) => "mismatch",
                Err(e) => panic!("row {row}, {fingerprint} at {age_ms} ms: {e:?}"),
            };
            assert_eq!(got, want, "row {row}, {fingerprint} at {age_ms} ms");
        }
        assert_ran(&engine, &key_info, &key, runs).await;
    }
    finish(engine).await;
}
