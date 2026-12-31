// SPDX-License-Identifier: Apache-2.0

//! The native UpdateItem upsert, which creates the item when it does not
//! exist yet.
//!
//! `update_item_impl` runs an unconditional single-attribute update on a
//! table without indexes as one `findAndModify` with `upsert: true`, filtered
//! on the key fields `pk` and `sk_*`. When no document matches, MongoDB builds
//! the inserted document from those filter fields and the update operators.
//! Without more, that document gets a generated ObjectId `_id` and an
//! `item_data` without the key attributes, while PutItem writes `_id` as the
//! key text and the whole item (`item_to_document`). Every later PutItem on
//! the key then fails on the immutable `_id` (issue #436).
//! [`MongoEngine::upsert_native_update`] adds a `$setOnInsert` with the `_id`
//! and the key attributes, so the created document is the one
//! `item_to_document` builds for PutItem, plus `_v` 1 from the update's
//! `$inc`.
//!
//! Two writers creating the same item at once each find no document and each
//! insert; the second insert fails with a duplicate-key error on `_id`. The
//! data collection also has a unique index on the key fields, and MongoDB
//! retries an upsert itself only when the error names an index whose fields
//! the filter matches by equality. The `_id` collision is reported first and
//! the filter does not name `_id`, so the server does not retry it and this
//! module does: the item now exists, so the next attempt updates it.
//!
//! The `$setOnInsert` names each key attribute as the path
//! `item_data.<attribute name>`, and MongoDB reads a dot in that path as a
//! step into a sub-document. A key attribute named `a.b` would be inserted as
//! `item_data: { a: { b: ... } }`, where PutItem stores the field `"a.b"`,
//! and the same path conflicts with an update of an attribute named `a`.
//! A key attribute name containing U+0000 or U+0001 has the same problem in
//! another form: `item_to_document` stores it escaped in a document marked
//! `names_escaped` (`crate::data::json_to_item_data`), and the path would
//! name the raw text. A table with a key attribute name that
//! `key_names_are_plain_paths` rejects therefore does not take the native
//! upsert; it takes the session path, which writes the document
//! `item_to_document` builds.

use bson::Document;
use extenddb_core::types::{Item, KeySchemaElement, TableKeyInfo};
use extenddb_storage::error::StorageError;
use extenddb_storage::util::needs_escape;
use mongodb::options::{FindOneAndUpdateOptions, ReturnDocument};

use super::{TRANSIENT_RETRY_ATTEMPTS, backoff_sleep};
use crate::MongoEngine;
use crate::data::key_fields::insert_only_key_fields;
use crate::data::stored::StoredDoc;

/// Whether `name` is usable as one field name in a MongoDB update path. A dot
/// would split it into nested fields and a leading `$` would read as an
/// operator or positional path. A name containing U+0000 or U+0001 is stored
/// escaped in a document marked `names_escaped`, so a path built from the raw
/// name would address a different field there (and BSON refuses U+0000 in a
/// field name).
pub(super) fn is_plain_path_name(name: &str) -> bool {
    !name.contains('.') && !name.starts_with('$') && !needs_escape(name)
}

/// Whether every key attribute of `key_schema` is a plain path name, so that
/// [`MongoEngine::upsert_native_update`] can write it as `item_data.<name>`.
pub(super) fn key_names_are_plain_paths(key_schema: &[KeySchemaElement]) -> bool {
    key_schema
        .iter()
        .all(|ks| is_plain_path_name(&ks.attribute_name))
}

/// Whether `e` is a duplicate-key error (E11000) as `findAndModify` reports
/// it: a command error, where `insert_one` reports a write error.
fn is_duplicate_key_command_error(e: &mongodb::error::Error) -> bool {
    matches!(*e.kind, mongodb::error::ErrorKind::Command(ref c) if c.code == 11000)
}

impl MongoEngine {
    /// Apply the native `update` (a `$set`/`$unset`/`$inc` operator document)
    /// to the item at `key_filter`, creating the item when it does not exist,
    /// and return the document after the update.
    ///
    /// `key` and `key_info` supply the `$setOnInsert` fields that make a
    /// created document match what PutItem writes. Attempts that lose the
    /// create race share the transient retry budget and back off between
    /// them; when every attempt loses, the error is the one
    /// `create_race_give_up` picks, as for a PutItem. No attempt wrote.
    pub(crate) async fn upsert_native_update(
        &self,
        coll: &mongodb::Collection<StoredDoc>,
        key_filter: &Document,
        mut update: Document,
        key: &Item,
        key_info: &TableKeyInfo,
    ) -> Result<Option<StoredDoc>, StorageError> {
        update.insert(
            "$setOnInsert",
            insert_only_key_fields(key, &key_info.key_schema, &key_info.attribute_definitions)?,
        );
        let opts = FindOneAndUpdateOptions::builder()
            .upsert(true)
            .return_document(ReturnDocument::After)
            .build();
        for attempt in 0..TRANSIENT_RETRY_ATTEMPTS {
            match coll
                .find_one_and_update(key_filter.clone(), update.clone())
                .with_options(opts.clone())
                .await
            {
                Ok(doc) => return Ok(doc),
                Err(e) if is_duplicate_key_command_error(&e) => backoff_sleep(attempt).await,
                Err(e) => return Err(StorageError::Internal(e.to_string())),
            }
        }
        let id = update
            .get_document("$setOnInsert")
            .ok()
            .and_then(|fields| fields.get("_id"))
            .cloned()
            .unwrap_or(bson::Bson::Null);
        Err(super::create_race::create_race_give_up(
            coll,
            &id,
            key_filter,
            "UpdateItem",
            TRANSIENT_RETRY_ATTEMPTS,
        )
        .await)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bson::doc;
    use extenddb_core::types::KeyType;

    fn command_error(code: i32) -> mongodb::error::Error {
        let command_error: mongodb::error::CommandError = bson::from_document(doc! {
            "code": code,
            "codeName": "SyntheticTestError",
            "errmsg": "synthetic command error",
        })
        .expect("static CommandError document deserializes");
        mongodb::error::ErrorKind::Command(command_error).into()
    }

    fn write_error(code: i32) -> mongodb::error::Error {
        let write_error: mongodb::error::WriteError = bson::from_document(doc! {
            "code": code,
            "codeName": "SyntheticTestError",
            "errmsg": "synthetic write error",
        })
        .expect("static WriteError document deserializes");
        mongodb::error::ErrorKind::Write(mongodb::error::WriteFailure::WriteError(write_error))
            .into()
    }

    #[test]
    fn only_the_command_form_of_e11000_is_a_lost_create_race() {
        assert!(is_duplicate_key_command_error(&command_error(11000)));
        assert!(!is_duplicate_key_command_error(&command_error(112)));
        assert!(!is_duplicate_key_command_error(&write_error(11000)));
    }

    fn schema(names: &[(&str, KeyType)]) -> Vec<KeySchemaElement> {
        names
            .iter()
            .map(|(name, key_type)| KeySchemaElement {
                attribute_name: (*name).to_owned(),
                key_type: *key_type,
            })
            .collect()
    }

    #[test]
    fn a_dot_or_a_leading_dollar_in_a_key_name_leaves_the_native_upsert() {
        let plain = [("pk", KeyType::Hash), ("sk", KeyType::Range)];
        assert!(key_names_are_plain_paths(&schema(&plain)));
        assert!(key_names_are_plain_paths(&schema(&[(
            "a$b",
            KeyType::Hash
        )])));

        for hash in ["a.b", "$k", ".", "pk."] {
            assert!(
                !key_names_are_plain_paths(&schema(&[(hash, KeyType::Hash)])),
                "hash key {hash:?}"
            );
        }
        for range in ["s.k", "$s"] {
            let keys = [("pk", KeyType::Hash), (range, KeyType::Range)];
            assert!(
                !key_names_are_plain_paths(&schema(&keys)),
                "range key {range:?}"
            );
        }
    }

    #[test]
    fn a_key_name_with_u0000_or_u0001_leaves_the_native_upsert() {
        // item_to_document stores these names escaped in a marked
        // document, so the `item_data.<name>` path of the upsert would name
        // another field there.
        assert!(key_names_are_plain_paths(&schema(&[(
            "a\u{2}b",
            KeyType::Hash
        )])));
        for name in ["a\u{0}b", "a\u{1}b", "\u{1}\u{2}"] {
            assert!(
                !key_names_are_plain_paths(&schema(&[(name, KeyType::Hash)])),
                "hash key {name:?}"
            );
            let keys = [("pk", KeyType::Hash), (name, KeyType::Range)];
            assert!(
                !key_names_are_plain_paths(&schema(&keys)),
                "range key {name:?}"
            );
        }
    }
}
