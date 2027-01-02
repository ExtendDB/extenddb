// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The JSON type check of an `UpdateContinuousBackups` body.
//!
//! The service reads the body member by member, in the order the client
//! wrote it, and answers `SerializationException` at the first member of a
//! JSON type it cannot read, or at the second copy of a member it reads. This
//! comes before the `TableName` pattern, length and ARN checks, the
//! cross-account refusal, the specification checks and the table lookup
//! (measured on DynamoDB in us-east-1 on 29 Dec 2026, 129 bodies, two samples
//! each). A member the model does not name is skipped, a repeated one too, and
//! a null member reads as absent.

use extenddb_core::error::DynamoDbError;
use extenddb_core::serde_helpers::is_decimal_token;
use serde::Deserializer as _;
use serde::de::{IgnoredAny, MapAccess, Visitor};
use serde_json::value::RawValue;

/// The model's type of a member the check reads.
#[derive(Clone, Copy)]
enum Kind {
    String,
    Boolean,
    Integer,
    Structure,
}

/// The text the service answers for an object where a scalar goes.
const STRUCTURE_TEXT: &str = "Start of structure or map found where not expected";

/// The members of the request and of `PointInTimeRecoverySpecification`.
const REQUEST: [(&str, Kind); 2] = [
    ("TableName", Kind::String),
    ("PointInTimeRecoverySpecification", Kind::Structure),
];
const SPECIFICATION: [(&str, Kind); 2] = [
    ("PointInTimeRecoveryEnabled", Kind::Boolean),
    ("RecoveryPeriodInDays", Kind::Integer),
];

/// The service's `SerializationException` for the first member of `body` of
/// another JSON type than its model type, or for a repeated member, in the
/// order of the body. A body with a number the request parser rewrites
/// (`01`, `1.`, a lone `-`) is read as rewritten, with a `.` kept so the
/// number still reads as a decimal. A body that is not a JSON object, or that
/// does not parse either way, is left to the request checks that follow.
pub(crate) fn check(body: &[u8]) -> Result<(), DynamoDbError> {
    let read = read_object(body, &REQUEST).or_else(|| {
        crate::request_parse::rewrite_numbers(body, true)
            .and_then(|rewritten| read_object(&rewritten, &REQUEST))
    });
    match read {
        Some(Some(text)) => Err(DynamoDbError::SerializationException(text.to_owned())),
        _ => Ok(()),
    }
}

/// `Some(Some(text))` for a fault, `Some(None)` for an object with none, and
/// `None` for text that is not a JSON object.
fn read_object(
    text: &[u8],
    members: &'static [(&'static str, Kind)],
) -> Option<Option<&'static str>> {
    let mut de = serde_json::Deserializer::from_slice(text);
    de.disable_recursion_limit();
    let mut found = None;
    // The visitor stops at a fault with an error, since the parser refuses a
    // map left unread; `found` tells that stop from a parse fault.
    match (de.deserialize_map(Members(members, &mut found)), found) {
        (_, Some(text)) => Some(Some(text)),
        (Ok(()), None) => Some(None),
        (Err(_), None) => None,
    }
}

struct Members<'a>(
    &'static [(&'static str, Kind)],
    &'a mut Option<&'static str>,
);

impl<'de> Visitor<'de> for Members<'_> {
    type Value = ();

    fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("a map")
    }

    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
        let mut seen = [false; 2];
        while let Some(key) = map.next_key::<std::borrow::Cow<'de, str>>()? {
            let Some(index) = self.0.iter().position(|(name, _)| *name == key) else {
                map.next_value::<IgnoredAny>()?;
                continue;
            };
            let found = if std::mem::replace(&mut seen[index], true) {
                Some("Duplicate key found in payload")
            } else {
                fault(self.0[index].1, map.next_value::<&RawValue>()?.get())
            };
            if found.is_some() {
                *self.1 = found;
                return Err(serde::de::Error::custom("refused member"));
            }
        }
        Ok(())
    }
}

/// The service's text for `raw`, a JSON value, as a member of type `kind`.
fn fault(kind: Kind, raw: &str) -> Option<&'static str> {
    let number = |target| {
        Some(match (is_decimal_token(raw), target) {
            (true, "String") => "DECIMAL_VALUE cannot be converted to String",
            (false, "String") => "NUMBER_VALUE cannot be converted to String",
            (true, _) => "DECIMAL_VALUE cannot be converted to Boolean",
            (false, _) => "NUMBER_VALUE cannot be converted to Boolean",
        })
    };
    match (kind, raw.as_bytes().first()?) {
        (_, b'n') => None,
        // An array gets no message wherever it goes.
        (_, b'[') => Some(""),
        (Kind::Structure, b'{') => read_object(raw.as_bytes(), &SPECIFICATION).flatten(),
        (Kind::Structure, _) => Some("Unexpected field type"),
        (_, b'{') => Some(STRUCTURE_TEXT),
        (Kind::String, b'"')
        | (Kind::Boolean, b't' | b'f')
        | (Kind::Integer, b'-' | b'0'..=b'9') => None,
        (Kind::String, b't') => Some("TRUE_VALUE cannot be converted to String"),
        (Kind::String, b'f') => Some("FALSE_VALUE cannot be converted to String"),
        (Kind::String, _) => number("String"),
        // A string the service reads as a boolean is no fault (see
        // `extenddb_engine::query_key_values::reads_as_boolean`).
        (Kind::Boolean, b'"') => serde_json::from_str::<String>(raw)
            .is_ok_and(|text| !extenddb_engine::query_key_values::reads_as_boolean(&text))
            .then_some("Unexpected token received from parser"),
        (Kind::Boolean, _) => number("Boolean"),
        (Kind::Integer, b'"') => Some("STRING_VALUE cannot be converted to Integer"),
        (Kind::Integer, b't') => Some("TRUE_VALUE cannot be converted to Integer"),
        (Kind::Integer, _) => Some("FALSE_VALUE cannot be converted to Integer"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn answer(body: &str) -> Option<String> {
        match check(body.as_bytes()) {
            Ok(()) => None,
            Err(DynamoDbError::SerializationException(text)) => Some(text),
            Err(other) => panic!("{body}: {other:?}"),
        }
    }

    fn spec(member: &str, value: &str) -> String {
        format!(
            r#"{{"TableName":"bad name!","PointInTimeRecoverySpecification":{{"{member}":{value}}}}}"#
        )
    }

    #[test]
    fn each_member_of_another_json_type_gets_the_service_text() {
        // Each row measured on DynamoDB in us-east-1 on 29 Dec 2026, twice.
        let rows: Vec<(String, Option<&str>)> = vec![
            (
                r#"{"TableName":123}"#.into(),
                Some("NUMBER_VALUE cannot be converted to String"),
            ),
            (
                r#"{"TableName":-0}"#.into(),
                Some("NUMBER_VALUE cannot be converted to String"),
            ),
            (
                r#"{"TableName":1.5}"#.into(),
                Some("DECIMAL_VALUE cannot be converted to String"),
            ),
            (
                r#"{"TableName":1e2}"#.into(),
                Some("DECIMAL_VALUE cannot be converted to String"),
            ),
            (
                r#"{"TableName":true}"#.into(),
                Some("TRUE_VALUE cannot be converted to String"),
            ),
            (
                r#"{"TableName":false}"#.into(),
                Some("FALSE_VALUE cannot be converted to String"),
            ),
            (r#"{"TableName":{}}"#.into(), Some(STRUCTURE_TEXT)),
            (r#"{"TableName":["a"]}"#.into(), Some("")),
            (r#"{"TableName":null}"#.into(), None),
            (
                r#"{"TableName":"bad name!","PointInTimeRecoverySpecification":"x"}"#.into(),
                Some("Unexpected field type"),
            ),
            (
                r#"{"TableName":"bad name!","PointInTimeRecoverySpecification":1}"#.into(),
                Some("Unexpected field type"),
            ),
            (
                r#"{"TableName":"bad name!","PointInTimeRecoverySpecification":true}"#.into(),
                Some("Unexpected field type"),
            ),
            (
                r#"{"TableName":"bad name!","PointInTimeRecoverySpecification":[]}"#.into(),
                Some(""),
            ),
            (
                r#"{"TableName":"bad name!","PointInTimeRecoverySpecification":null}"#.into(),
                None,
            ),
            (
                r#"{"TableName":"bad name!","PointInTimeRecoverySpecification":{}}"#.into(),
                None,
            ),
            (
                spec("RecoveryPeriodInDays", r#""7""#),
                Some("STRING_VALUE cannot be converted to Integer"),
            ),
            (
                spec("RecoveryPeriodInDays", "true"),
                Some("TRUE_VALUE cannot be converted to Integer"),
            ),
            (
                spec("RecoveryPeriodInDays", "false"),
                Some("FALSE_VALUE cannot be converted to Integer"),
            ),
            (spec("RecoveryPeriodInDays", "[]"), Some("")),
            (spec("RecoveryPeriodInDays", "{}"), Some(STRUCTURE_TEXT)),
            (spec("RecoveryPeriodInDays", "7.5"), None),
            (spec("RecoveryPeriodInDays", "-0"), None),
            (spec("RecoveryPeriodInDays", "99999999999"), None),
            (spec("RecoveryPeriodInDays", "null"), None),
            (
                spec("PointInTimeRecoveryEnabled", "1"),
                Some("NUMBER_VALUE cannot be converted to Boolean"),
            ),
            (
                spec("PointInTimeRecoveryEnabled", "0"),
                Some("NUMBER_VALUE cannot be converted to Boolean"),
            ),
            (
                spec("PointInTimeRecoveryEnabled", "1.5"),
                Some("DECIMAL_VALUE cannot be converted to Boolean"),
            ),
            (spec("PointInTimeRecoveryEnabled", "[]"), Some("")),
            (
                spec("PointInTimeRecoveryEnabled", "{}"),
                Some(STRUCTURE_TEXT),
            ),
            (
                spec("PointInTimeRecoveryEnabled", r#""x""#),
                Some("Unexpected token received from parser"),
            ),
            (
                spec("PointInTimeRecoveryEnabled", r#""""#),
                Some("Unexpected token received from parser"),
            ),
            (spec("PointInTimeRecoveryEnabled", r#""TRUE""#), None),
            (spec("PointInTimeRecoveryEnabled", r#""1""#), None),
            (spec("Foo", r#""x""#), None),
            // Numbers the request parser rewrites.
            (
                r#"{"TableName":01}"#.into(),
                Some("NUMBER_VALUE cannot be converted to String"),
            ),
            (
                r#"{"TableName":-}"#.into(),
                Some("NUMBER_VALUE cannot be converted to String"),
            ),
            (
                r#"{"TableName":1.}"#.into(),
                Some("DECIMAL_VALUE cannot be converted to String"),
            ),
            (
                r#"{"TableName":00.5}"#.into(),
                Some("DECIMAL_VALUE cannot be converted to String"),
            ),
            (
                r#"{"TableName":-0.}"#.into(),
                Some("DECIMAL_VALUE cannot be converted to String"),
            ),
            (
                spec("PointInTimeRecoveryEnabled", "1."),
                Some("DECIMAL_VALUE cannot be converted to Boolean"),
            ),
            (
                r#"{"TableName":"bad name!","PointInTimeRecoverySpecification":{"RecoveryPeriodInDays":07,"PointInTimeRecoveryEnabled":1}}"#.into(),
                Some("NUMBER_VALUE cannot be converted to Boolean"),
            ),
            (
                r#"{"TableName":"bad name!","PointInTimeRecoverySpecification":{"RecoveryPeriodInDays":7.,"PointInTimeRecoveryEnabled":1}}"#.into(),
                Some("NUMBER_VALUE cannot be converted to Boolean"),
            ),
            (
                r#"{"Foo":01,"TableName":"bad name!","TableName":"x"}"#.into(),
                Some("Duplicate key found in payload"),
            ),
            (r#"{"Foo":01,"TableName":"x"}"#.into(), None),
        ];
        for (body, expected) in rows {
            assert_eq!(answer(&body).as_deref(), expected, "{body}");
        }
    }

    #[test]
    fn the_first_fault_in_written_order_answers() {
        let rows = [
            (
                r#"{"TableName":123,"PointInTimeRecoverySpecification":{"RecoveryPeriodInDays":"7"}}"#,
                "NUMBER_VALUE cannot be converted to String",
            ),
            (
                r#"{"PointInTimeRecoverySpecification":{"RecoveryPeriodInDays":"7"},"TableName":123}"#,
                "STRING_VALUE cannot be converted to Integer",
            ),
            (
                r#"{"TableName":"t","PointInTimeRecoverySpecification":{"PointInTimeRecoveryEnabled":1,"RecoveryPeriodInDays":"7"}}"#,
                "NUMBER_VALUE cannot be converted to Boolean",
            ),
            (
                r#"{"TableName":"t","PointInTimeRecoverySpecification":{"RecoveryPeriodInDays":"7","PointInTimeRecoveryEnabled":1}}"#,
                "STRING_VALUE cannot be converted to Integer",
            ),
            (
                r#"{"PointInTimeRecoverySpecification":"x","TableName":123}"#,
                "Unexpected field type",
            ),
        ];
        for (body, expected) in rows {
            assert_eq!(answer(body).as_deref(), Some(expected), "{body}");
        }
    }

    #[test]
    fn a_repeated_member_of_the_model_is_refused_where_it_repeats() {
        let rows = [
            (
                r#"{"TableName":"t","TableName":5}"#,
                Some("Duplicate key found in payload"),
            ),
            (
                r#"{"TableName":null,"TableName":"bad name!"}"#,
                Some("Duplicate key found in payload"),
            ),
            (
                r#"{"TableName":"t","PointInTimeRecoverySpecification":{"RecoveryPeriodInDays":7,"RecoveryPeriodInDays":"x"}}"#,
                Some("Duplicate key found in payload"),
            ),
            (
                r#"{"TableName":"t","PointInTimeRecoverySpecification":{"RecoveryPeriodInDays":"x","RecoveryPeriodInDays":7}}"#,
                Some("STRING_VALUE cannot be converted to Integer"),
            ),
            (
                r#"{"TableName":"t","PointInTimeRecoverySpecification":{},"PointInTimeRecoverySpecification":{}}"#,
                Some("Duplicate key found in payload"),
            ),
            (r#"{"TableName":"bad name!","Foo":1,"Foo":2}"#, None),
            (r#"{"TableName":"bad name!","Foo":{"a":1,"a":2}}"#, None),
            (
                r#"{"TableName":"t","PointInTimeRecoverySpecification":{"Bar":1,"Bar":1,"PointInTimeRecoveryEnabled":true}}"#,
                None,
            ),
        ];
        for (body, expected) in rows {
            assert_eq!(answer(body).as_deref(), expected, "{body}");
        }
    }
}
