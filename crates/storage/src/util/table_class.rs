// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The limit on `TableClass` changes of a table.

use extenddb_core::types::UpdateTableInput;

use crate::error::StorageError;

/// The service's refusal of a `TableClass` on a table whose class changed
/// twice in the last 30 days (measured in us-east-1 on 2026-12-16).
const TABLE_CLASS_UPDATE_LIMIT: &str =
    "Subscriber limit exceeded: Updates to TableClass are limited to 2 times in 30 day(s).";

/// The changes of a table's class allowed in [`WINDOW_SECS`].
const UPDATES: usize = 2;

/// 30 days, in seconds.
const WINDOW_SECS: i64 = 30 * 24 * 60 * 60;

/// The `table_class_updates` value to store after an UpdateTable `input` on a
/// table whose class is `stored_class` (`None` is `STANDARD`) and whose
/// `table_class_updates` is `stored_updates`, at `now` (epoch seconds). The
/// value is a JSON array of the epoch seconds of the class changes of the
/// last 30 days. `None` when there is nothing to store: the request names no
/// `TableClass`, or names the class in force.
///
/// Amazon DynamoDB allows two changes of a table's class in 30 days. Then it
/// refuses every `TableClass`, the class in force included, and changes
/// nothing. A `TableClass` equal to the class in force is served and does not
/// count, and neither does the class a CreateTable names (measured in
/// us-east-1 on 2026-12-16).
///
/// # Errors
///
/// `LimitExceeded` with the service's text past the limit, and `Internal`
/// when `stored_updates` is not such an array.
pub fn table_class_updates(
    input: &UpdateTableInput,
    stored_class: Option<&str>,
    stored_updates: Option<&str>,
    now: i64,
) -> Result<Option<String>, StorageError> {
    let Some(class) = input.table_class.as_deref() else {
        return Ok(None);
    };
    let mut updates: Vec<i64> = stored_updates
        .map(serde_json::from_str)
        .transpose()
        .map_err(|e| StorageError::Internal(format!("table_class_updates: {e}")))?
        .unwrap_or_default();
    updates.retain(|at| now - at < WINDOW_SECS);
    if updates.len() >= UPDATES {
        return Err(StorageError::LimitExceeded(
            TABLE_CLASS_UPDATE_LIMIT.to_owned(),
        ));
    }
    if class == stored_class.unwrap_or("STANDARD") {
        return Ok(None);
    }
    updates.push(now);
    serde_json::to_string(&updates)
        .map(Some)
        .map_err(|e| StorageError::Internal(e.to_string()))
}

#[cfg(test)]
mod tests {
    use super::{TABLE_CLASS_UPDATE_LIMIT, WINDOW_SECS, table_class_updates};
    use crate::error::StorageError;

    const NOW: i64 = 1_797_000_000;
    const SIA: Option<&str> = Some("STANDARD_INFREQUENT_ACCESS");

    /// The class the request names, the stored class and changes, and the
    /// value to store, or `None` for the limit's refusal.
    #[test]
    fn two_changes_in_30_days_refuse_every_table_class() {
        let day = 24 * 60 * 60;
        let old = NOW - WINDOW_SECS;
        let recent = NOW - day;
        for (named, class, stored, expected) in [
            (None, None, Some("[1,2]".to_owned()), Some(None)),
            (Some("STANDARD"), None, None, Some(None)),
            (Some("STANDARD"), Some("STANDARD"), None, Some(None)),
            (SIA, SIA, Some(format!("[{recent}]")), Some(None)),
            (SIA, None, None, Some(Some(format!("[{NOW}]")))),
            (
                Some("STANDARD"),
                SIA,
                Some(format!("[{recent}]")),
                Some(Some(format!("[{recent},{NOW}]"))),
            ),
            (
                Some("STANDARD"),
                None,
                Some(format!("[{recent},{recent}]")),
                None,
            ),
            (SIA, None, Some(format!("[{recent},{recent}]")), None),
            (
                SIA,
                None,
                Some(format!("[{old},{old}]")),
                Some(Some(format!("[{NOW}]"))),
            ),
            (
                SIA,
                None,
                Some(format!("[{old},{recent}]")),
                Some(Some(format!("[{recent},{NOW}]"))),
            ),
            (None, None, Some("not json".to_owned()), Some(None)),
        ] {
            let mut body = serde_json::json!({"TableName": "t"});
            if let Some(named) = named {
                body["TableClass"] = named.into();
            }
            let input = serde_json::from_value(body).expect("input");
            let got = table_class_updates(&input, class, stored.as_deref(), NOW);
            match (got, expected) {
                (Ok(value), Some(expected)) => assert_eq!(value, expected, "{named:?} {stored:?}"),
                (Err(StorageError::LimitExceeded(msg)), None) => {
                    assert_eq!(msg, TABLE_CLASS_UPDATE_LIMIT);
                }
                (got, expected) => panic!("{named:?} {stored:?}: {got:?}, expected {expected:?}"),
            }
        }
    }

    #[test]
    fn a_stored_value_that_is_not_an_array_is_internal() {
        let input = serde_json::from_value(serde_json::json!({
            "TableName": "t",
            "TableClass": "STANDARD",
        }))
        .expect("input");
        let got = table_class_updates(&input, None, Some("{}"), NOW);
        assert!(matches!(got, Err(StorageError::Internal(_))), "{got:?}");
    }
}
