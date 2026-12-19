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

/// The classes a `TableClass` can name.
const CLASSES: [&str; 2] = ["STANDARD", "STANDARD_INFREQUENT_ACCESS"];

/// The refusal of a `TableClass` sent while a change of the class of table
/// `table_name` to `class` (`None` is `STANDARD`) applies, with the service's
/// text, which it gives ahead of the limit (measured in us-east-1 on
/// 2026-12-16).
#[must_use]
pub fn class_change_in_window(table_name: &str, class: Option<&str>) -> StorageError {
    StorageError::IndexesInUse(format!(
        "Attempt to change a resource which is still in use: Can't update table class when a \
         table class update is in progress. Table: {table_name} TableClassUpdateInProgress: {}",
        class.unwrap_or("STANDARD")
    ))
}

/// The `table_class_updates` value to store after an UpdateTable `input` on a
/// table whose class is `stored_class` (`None` is `STANDARD`) and whose
/// `table_class_updates` is `stored_updates`, at `now` (epoch seconds).
/// `updating` is `control_plane_delay_seconds` when the table is inside an
/// `UPDATING` window, and `None` otherwise. The value is a JSON array of the
/// epoch seconds of the class changes of the last 30 days. `None` when there
/// is nothing to store: the request names no `TableClass`, names the class in
/// force, or is not counted.
///
/// Amazon DynamoDB allows two changes of a table's class in 30 days. Then it
/// refuses every `TableClass`, the class in force included, and changes
/// nothing. A `TableClass` equal to the class in force is served and does not
/// count, and neither does the class a CreateTable names. It refuses a
/// `TableClass` beside another member, a class outside its set, and a
/// `TableClass` while another change applies, and none of these counts
/// (measured in us-east-1 on 2026-12-16). Here a `TableClass` beside another
/// member is served as before and is not counted. The engine refuses a class
/// outside the set before it calls the store, and this function does not
/// count one. Inside the window of a class change, the last change no older
/// than the window, a `TableClass` gets the service's refusal, ahead of the
/// limit. Inside a window that another change opened, it is counted and
/// limited as outside one (the service refuses it while the table's capacity
/// changes, #1091). A change dated after `now` counts from `now`, and a
/// refusal at the limit stores it so.
///
/// # Errors
///
/// The refusal, and the value to store before it is answered (`None`: store
/// nothing). `IndexesInUse` with the service's text inside the window of a
/// class change; `LimitExceeded` with the service's text past the limit, with
/// the changes to store when one of them was dated after `now`; `Internal`
/// when `stored_updates` is not such an array.
pub fn table_class_updates(
    input: &UpdateTableInput,
    stored_class: Option<&str>,
    stored_updates: Option<&str>,
    now: i64,
    updating: Option<f64>,
) -> Result<Option<String>, (StorageError, Option<String>)> {
    let Some(class) = input.table_class.as_deref() else {
        return Ok(None);
    };
    if !CLASSES.contains(&class) || !alone(input) {
        return Ok(None);
    }
    let to_json = |updates: &[i64]| {
        serde_json::to_string(updates).map_err(|e| (StorageError::Internal(e.to_string()), None))
    };
    let mut updates: Vec<i64> = stored_updates
        .map(serde_json::from_str)
        .transpose()
        .map_err(|e| {
            (
                StorageError::Internal(format!("table_class_updates: {e}")),
                None,
            )
        })?
        .unwrap_or_default();
    let ahead = updates.iter().any(|at| *at > now);
    for at in &mut updates {
        *at = (*at).min(now);
    }
    if let Some(delay) = updating {
        #[allow(clippy::cast_possible_truncation)]
        let window = delay.ceil() as i64;
        if updates.last().is_some_and(|at| now - at <= window) {
            return Err((
                class_change_in_window(&input.table_name, stored_class),
                None,
            ));
        }
    }
    updates.retain(|at| now - at < WINDOW_SECS);
    if updates.len() >= UPDATES {
        let store = if ahead {
            Some(to_json(&updates)?)
        } else {
            None
        };
        return Err((
            StorageError::LimitExceeded(TABLE_CLASS_UPDATE_LIMIT.to_owned()),
            store,
        ));
    }
    if class == stored_class.unwrap_or("STANDARD") {
        return Ok(None);
    }
    updates.push(now);
    to_json(&updates).map(Some)
}

/// Whether `input` names no member beside `TableName` and `TableClass`.
fn alone(input: &UpdateTableInput) -> bool {
    matches!(
        input,
        UpdateTableInput {
            table_name: _,
            table_class: _,
            billing_mode: None,
            table_throughput_mode: None,
            provisioned_throughput: None,
            deletion_protection_enabled: None,
            global_secondary_index_updates: None,
            attribute_definitions: None,
            stream_specification: None,
            on_demand_throughput: None,
            vector_index_updates: None,
            warm_throughput: None,
            sse_specification: None,
            replica_updates: None,
        }
    )
}

#[cfg(test)]
mod tests {
    use super::{TABLE_CLASS_UPDATE_LIMIT, WINDOW_SECS, table_class_updates};
    use crate::error::StorageError;
    use serde_json::json;

    const NOW: i64 = 1_797_000_000;
    const SIA: &str = "STANDARD_INFREQUENT_ACCESS";
    const IN_PROGRESS: &str = "Attempt to change a resource which is still in use: Can't update \
                               table class when a table class update is in progress. Table: t \
                               TableClassUpdateInProgress: ";

    /// The request's members beside `TableName`, the stored class, the
    /// stored changes, the `updating` argument, and the value to store or
    /// the refusal's text with the value stored before it.
    type Row<'a> = (
        serde_json::Value,
        Option<&'a str>,
        Option<String>,
        Option<f64>,
        Result<Option<String>, (String, Option<String>)>,
    );

    #[test]
    fn two_changes_in_30_days_refuse_every_table_class() {
        let day = 24 * 60 * 60;
        let old = NOW - WINDOW_SECS;
        let recent = NOW - day;
        let limit = Err((TABLE_CLASS_UPDATE_LIMIT.to_owned(), None));
        let in_progress = |class: &str| Err((format!("{IN_PROGRESS}{class}"), None));
        let rows: Vec<Row> = vec![
            (json!({}), None, Some("[1,2]".to_owned()), None, Ok(None)),
            (
                json!({"TableClass": "STANDARD"}),
                None,
                None,
                None,
                Ok(None),
            ),
            (
                json!({"TableClass": "STANDARD"}),
                Some("STANDARD"),
                None,
                None,
                Ok(None),
            ),
            (
                json!({"TableClass": SIA}),
                Some(SIA),
                Some(format!("[{recent}]")),
                None,
                Ok(None),
            ),
            (
                json!({"TableClass": SIA}),
                None,
                None,
                None,
                Ok(Some(format!("[{NOW}]"))),
            ),
            (
                json!({"TableClass": "STANDARD"}),
                Some(SIA),
                Some(format!("[{recent}]")),
                None,
                Ok(Some(format!("[{recent},{NOW}]"))),
            ),
            (
                json!({"TableClass": "STANDARD"}),
                None,
                Some(format!("[{recent},{recent}]")),
                None,
                limit.clone(),
            ),
            (
                json!({"TableClass": SIA}),
                None,
                Some(format!("[{recent},{recent}]")),
                None,
                limit.clone(),
            ),
            (
                json!({"TableClass": SIA}),
                None,
                Some(format!("[{old},{old}]")),
                None,
                Ok(Some(format!("[{NOW}]"))),
            ),
            (
                json!({"TableClass": SIA}),
                None,
                Some(format!("[{old},{recent}]")),
                None,
                Ok(Some(format!("[{recent},{NOW}]"))),
            ),
            (json!({}), None, Some("not json".to_owned()), None, Ok(None)),
            // A change dated after `now` counts from `now`.
            (
                json!({"TableClass": SIA}),
                None,
                Some(format!("[{}]", NOW + day)),
                None,
                Ok(Some(format!("[{NOW},{NOW}]"))),
            ),
            // A refusal at the limit stores the changes dated after `now` as
            // `now`, and only then.
            (
                json!({"TableClass": SIA}),
                None,
                Some(format!("[{},{}]", NOW + 40 * day, NOW + 40 * day)),
                None,
                Err((
                    TABLE_CLASS_UPDATE_LIMIT.to_owned(),
                    Some(format!("[{NOW},{NOW}]")),
                )),
            ),
            (
                json!({"TableClass": "STANDARD"}),
                None,
                Some(format!("[{old},{recent},{}]", NOW + 40 * day)),
                None,
                Err((
                    TABLE_CLASS_UPDATE_LIMIT.to_owned(),
                    Some(format!("[{recent},{NOW}]")),
                )),
            ),
            // Not counted: a class outside the set and another member beside
            // the class, past the limit as under it.
            (
                json!({"TableClass": "BOGUS"}),
                None,
                Some(format!("[{recent},{recent}]")),
                None,
                Ok(None),
            ),
            (
                json!({"TableClass": SIA, "DeletionProtectionEnabled": true}),
                None,
                Some(format!("[{recent},{recent}]")),
                None,
                Ok(None),
            ),
            (
                json!({"TableClass": SIA, "BillingMode": "PAY_PER_REQUEST"}),
                None,
                None,
                None,
                Ok(None),
            ),
            // Inside a window that a class change did not open (its last
            // change older than the window, also after the delay was lowered
            // inside it): counted and limited as outside one.
            (
                json!({"TableClass": SIA}),
                None,
                Some(format!("[{recent}]")),
                Some(0.05),
                Ok(Some(format!("[{recent},{NOW}]"))),
            ),
            (
                json!({"TableClass": SIA}),
                None,
                None,
                Some(0.05),
                Ok(Some(format!("[{NOW}]"))),
            ),
            (
                json!({"TableClass": SIA}),
                None,
                Some(format!("[{recent},{recent}]")),
                Some(0.05),
                limit.clone(),
            ),
            (
                json!({"TableClass": "STANDARD"}),
                Some(SIA),
                Some(format!("[{}]", NOW - 2)),
                Some(0.0),
                Ok(Some(format!("[{},{NOW}]", NOW - 2))),
            ),
            (
                json!({"TableClass": SIA}),
                None,
                Some(format!("[{recent},{}]", NOW - 2)),
                Some(0.0),
                limit.clone(),
            ),
            // Inside the window of a class change: refused ahead of the
            // limit, the class in force named, re-statements included.
            (
                json!({"TableClass": "STANDARD"}),
                Some(SIA),
                Some(format!("[{NOW}]")),
                Some(0.05),
                in_progress(SIA),
            ),
            (
                json!({"TableClass": SIA}),
                Some(SIA),
                Some(format!("[{}]", NOW - 1)),
                Some(0.05),
                in_progress(SIA),
            ),
            (
                json!({"TableClass": SIA}),
                None,
                Some(format!("[{recent},{}]", NOW - 3)),
                Some(2.5),
                in_progress("STANDARD"),
            ),
            (
                json!({"TableClass": SIA}),
                None,
                Some(format!("[{recent},{}]", NOW - 4)),
                Some(2.5),
                limit,
            ),
        ];
        for (members, class, stored, updating, expected) in rows {
            let mut body = members.clone();
            body["TableName"] = json!("t");
            let input = serde_json::from_value(body).expect("input");
            let got = table_class_updates(&input, class, stored.as_deref(), NOW, updating).map_err(
                |(e, store)| match e {
                    StorageError::LimitExceeded(msg) | StorageError::IndexesInUse(msg) => {
                        (msg, store)
                    }
                    other => panic!("{members} {stored:?}: {other:?}"),
                },
            );
            assert_eq!(got, expected, "{members} {class:?} {stored:?} {updating:?}");
        }
    }

    #[test]
    fn a_stored_value_that_is_not_an_array_is_internal() {
        let input = serde_json::from_value(json!({
            "TableName": "t",
            "TableClass": "STANDARD",
        }))
        .expect("input");
        let got = table_class_updates(&input, None, Some("{}"), NOW, None);
        assert!(
            matches!(got, Err((StorageError::Internal(_), None))),
            "{got:?}"
        );
    }
}
