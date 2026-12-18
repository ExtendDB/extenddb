// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Number checks for the keys, items and expression attribute values that the
//! `PutItem` item check and the `UpdateItem` value checks do not cover, with
//! the text each operation answers.
//!
//! Every operation here reads a number as [`validate_and_normalize_number`]
//! does, with a 64-bit exponent. Measured in us-east-1, every request twice
//! with the same answer both times: `GetItem`, `BatchGetItem`, `UpdateItem`
//! and `DeleteItem` on 2026-10-27, and `PutItem`, `BatchWriteItem`,
//! `TransactWriteItems` and `TransactGetItems` on 2026-11-11, where
//! `10E2147483647` and `1E2147483648` are a `Number overflow` on all four
//! paths. An empty value answers `The parameter cannot be converted to a
//! numeric value: `, with nothing after the colon, on every path here except
//! the keys and items of `BatchWriteItem`, which answer the message without
//! the colon (measured 2026-11-11 on the keys of `GetItem`, `BatchGetItem`,
//! `DeleteItem`, `UpdateItem`, `BatchWriteItem`, `TransactGetItems` and
//! `TransactWriteItems`, the items of `BatchWriteItem` and
//! `TransactWriteItems`, `Expected` values and `ExpressionAttributeValues`).
//! On 2026-10-27 the keys and items of `TransactGetItems` and
//! `TransactWriteItems` answered without the colon too.
//!
//! `ImportTable` reads the numbers of a row with a 32-bit exponent and scale
//! (measured 2026-11-03 and 2026-11-11; see [`import_row`] and
//! [`validate_number_i32_scale`]).
//!
//! `PutItem`, `UpdateItem` and `DeleteItem` start the message with
//! `1 validation error detected: `, and the other operations do not. A
//! number in `ExpressionAttributeValues`, or inside an `M`, `L` or `NS` value
//! there, answers the number message in the same form on each operation, with
//! no wrapper (measured 2026-11-11; on 2026-10-27 `TransactWriteItems`
//! answered `ExpressionAttributeValues contains invalid value: <message> for
//! key <placeholder>`). `TransactWriteItems` checks those values for every
//! `Update` and `ConditionCheck`, and for a `Put` or `Delete` only when the
//! action has a `ConditionExpression`, empty or not.
//!
//! When several placeholders in `ExpressionAttributeValues` are malformed, the
//! service named a different one on two sends of the same request, so these
//! checks visit placeholders in name order. The attributes of a key or an item
//! are visited in the order of the map.
//!
//! [`validate_and_normalize_number`]: super::validate_and_normalize_number

use std::borrow::Cow;
use std::collections::{BTreeSet, HashMap};

use super::{
    MAX_MAGNITUDE, MAX_SIGNIFICANT_DIGITS, MIN_MAGNITUDE, NUMBER_SET_DUPLICATES, NumberFault,
    is_long_zero, normalize_number,
};
use crate::error::DynamoDbError;
use crate::types::{
    AttributeValue, BatchWriteItemInput, DeleteItemInput, ExpectedAttributeValue, GetItemInput,
    Item, PutItemInput, TransactGetItem, TransactWriteItem, UpdateItemInput,
};

/// The prefix `PutItem`, `UpdateItem` and `DeleteItem` put on the message.
const SINGLE_WRITE_PREFIX: &str = "1 validation error detected: ";

/// The text an operation gives for an empty number.
#[derive(Clone, Copy)]
enum EmptyText {
    /// The message and a colon with nothing after it: keys of `GetItem`,
    /// `BatchGetItem`, `DeleteItem` and `UpdateItem`, keys and items of
    /// `TransactGetItems` and `TransactWriteItems`, `Expected` values and
    /// `ExpressionAttributeValues` (measured 2026-11-11; `TransactGetItems`
    /// and `TransactWriteItems` keys and items had no colon on 2026-10-27).
    WithColon,
    /// The message without the colon: keys and items of `BatchWriteItem`, an
    /// `NS` member included (measured 2026-10-27 and 2026-11-11). Also
    /// `BatchWriteItem`'s reading of a zero: see [`batch_write_zero`].
    BatchWrite,
}

/// Refuse a `GetItem` key holding a number the service cannot read.
///
/// # Errors
///
/// Returns `DynamoDbError::ValidationException` with the service's text.
pub fn get_item(input: &GetItemInput) -> Result<(), DynamoDbError> {
    item_numbers(EmptyText::WithColon, &input.key).map_err(bare)
}

/// Refuse one `BatchGetItem` table's keys when one holds a number the service
/// cannot read.
///
/// # Errors
///
/// Returns `DynamoDbError::ValidationException` with the service's text.
pub fn batch_get_keys(keys: &[Item]) -> Result<(), DynamoDbError> {
    keys.iter()
        .try_for_each(|key| item_numbers(EmptyText::WithColon, key))
        .map_err(bare)
}

/// Refuse a `DeleteItem` key holding a number the service cannot read.
///
/// # Errors
///
/// Returns `DynamoDbError::ValidationException` with the service's text.
pub fn delete_item_key(input: &DeleteItemInput) -> Result<(), DynamoDbError> {
    item_numbers(EmptyText::WithColon, &input.key).map_err(single_write)
}

/// Refuse `DeleteItem` `ExpressionAttributeValues` holding a value of 33
/// wrappers or more or a number the service cannot read, whether or not an
/// expression reads the value.
///
/// # Errors
///
/// Returns `DynamoDbError::ValidationException` with the service's text.
pub fn delete_item_values(input: &DeleteItemInput) -> Result<(), DynamoDbError> {
    values_nesting_then_numbers(input.expression_attribute_values.as_ref()).map_err(single_write)
}

/// Refuse an `UpdateItem` key holding a number the service cannot read.
///
/// # Errors
///
/// Returns `DynamoDbError::ValidationException` with the service's text.
pub fn update_item_key(input: &UpdateItemInput) -> Result<(), DynamoDbError> {
    item_numbers(EmptyText::WithColon, &input.key).map_err(single_write)
}

/// Refuse `PutItem` `ExpressionAttributeValues` holding a value of 33
/// wrappers or more or a number the service cannot read, whether or not an
/// expression reads the value.
///
/// # Errors
///
/// Returns `DynamoDbError::ValidationException` with the service's text.
pub fn put_item_values(input: &PutItemInput) -> Result<(), DynamoDbError> {
    values_nesting_then_numbers(input.expression_attribute_values.as_ref()).map_err(single_write)
}

/// Refuse `PutItem` or `DeleteItem` `ExpressionAttributeValues` holding a
/// value nested as deep as an item may not, whether or not an expression
/// reads the value. The handlers run this after a condition path into a key
/// attribute: beside such a path, a value of 32 wrappers answers the path
/// (measured 2026-12-14).
///
/// # Errors
///
/// Returns `DynamoDbError::ValidationException` with the service's text.
pub fn single_write_values_nesting<'a>(
    values: impl IntoIterator<Item = &'a AttributeValue>,
) -> Result<(), DynamoDbError> {
    crate::validation::validate_attribute_values_nesting_depth(values)
        .map_err(|err| single_write(message(err)))
}

/// Refuse a legacy `Expected` map of `PutItem`, `DeleteItem` or `UpdateItem`
/// holding a number the service cannot read in a `Value` or an
/// `AttributeValueList` member.
///
/// Measured 2026-11-11 (us-east-1, each request twice) on items that do not
/// exist: `abc` and `1E2147483648` in `Expected {a: {Value: N}}` answer a
/// `ValidationException` on `PutItem`, `DeleteItem` and `UpdateItem`, and in
/// `Expected {a: {ComparisonOperator: EQ, AttributeValueList: [N]}}` on
/// `PutItem`, with the prefix and the number message. An empty `N` in the
/// same places answers the prefix and `The parameter cannot be converted to a
/// numeric value: `, with nothing after the colon. `1E125` in the same
/// `PutItem` request answers `ConditionalCheckFailedException`, so the number
/// is read ahead of the condition. Attributes are visited in name order, and
/// a `Value` ahead of the list.
///
/// # Errors
///
/// Returns `DynamoDbError::ValidationException` with the service's text.
pub fn expected_values(
    expected: Option<&HashMap<String, ExpectedAttributeValue>>,
) -> Result<(), DynamoDbError> {
    let Some(expected) = expected else {
        return Ok(());
    };
    let mut names: Vec<&String> = expected.keys().collect();
    names.sort();
    for name in names {
        let entry = &expected[name];
        entry
            .value
            .iter()
            .chain(entry.attribute_value_list.iter().flatten())
            .try_for_each(|value| attribute_numbers(EmptyText::WithColon, value))
            .map_err(single_write)?;
    }
    Ok(())
}

/// Refuse the `AttributeValueList` of a legacy `ScanFilter`, `QueryFilter` or
/// `KeyConditions` entry holding a number the service cannot read, with no
/// prefix. An empty number answers with the colon, on its own and inside an
/// `NS`, `L` or `M`. Measured on a top-level value on 2026-10-24, and on
/// 2026-11-12 inside `NS`, `L`, `M` and an `M` in an `L`, in all three maps.
///
/// The rules check each number as `read` gives it, and a refusal names that
/// text. The engine passes its fold of the Unicode decimal digits of the Basic
/// Multilingual Plane to ASCII digits, as the service reads those digits
/// (#565). Measured on a table that does not exist, each body twice, in all
/// three maps: one U+FF11 answers `ResourceNotFoundException` (2026-11-24),
/// and so does one inside an `NS`, an `L` and an `M` (2026-11-25). Also on
/// 2026-11-25, `a` then U+FF11 answers the number message for `a1`, on its
/// own and inside an `L`. U+00E9, `1` then U+00E9, U+00B2, U+00BD, U+2160,
/// U+FF0D then `1`, `1` then U+FF0E then `5`, and U+1D7CF answer it for the
/// value as sent, and so does U+00E9 inside an `NS`, an `L` and an `M`.
///
/// # Errors
///
/// Returns `DynamoDbError::ValidationException` with the service's text.
pub fn condition_values(
    values: &[AttributeValue],
    read: fn(&str) -> Cow<'_, str>,
) -> Result<(), DynamoDbError> {
    let mut numbers = Vec::new();
    for value in values {
        collect_numbers(value, &mut numbers);
    }
    numbers
        .into_iter()
        .try_for_each(|n| number_text(EmptyText::WithColon, &read(n)))
        .map_err(bare)
}

/// Refuse a `PutItem` item holding a number the service cannot read or a
/// value nested too deep, ahead of the mixed-parameter check, the table lookup
/// and the key schema checks (measured 2026-10-27).
///
/// Numbers come before nesting depth, the order `validate_put_item` checks
/// them in and so the order `PutItem` answered before this early check. The
/// service reports whichever of the two comes first in the request body,
/// which `Item` does not keep, on the two rows measured that answered the
/// same on both sends; two other rows answered nesting on one send and the
/// number on the other.
///
/// The message carries no prefix, as `PutItem`'s item errors already ship
/// without one.
///
/// # Errors
///
/// Returns `DynamoDbError::ValidationException` with the item's text.
pub fn put_item_item(input: &PutItemInput) -> Result<(), DynamoDbError> {
    crate::validation::validate_item_numbers(&input.item)?;
    crate::validation::validate_item_nesting_depth(&input.item)
}

/// Refuse a `TransactGetItems` key holding a number the service cannot read,
/// with no prefix. An empty `N` answers with the colon (measured
/// 2026-11-11).
///
/// # Errors
///
/// Returns `DynamoDbError::ValidationException` with the service's text.
pub fn transact_get_item(item: &TransactGetItem) -> Result<(), DynamoDbError> {
    item_numbers(EmptyText::WithColon, &item.get.key).map_err(bare)
}

/// Refuse a `BatchWriteItem` request when a put item or a delete key holds a
/// value nested too deep or a number the service cannot read.
///
/// Within one write request the service reports a value nested too deep ahead
/// of a malformed number, and across requests the earlier request's fault
/// (measured 2026-10-27). Tables are visited in name order so that a request
/// answers the same way each time `RequestItems`, a map, is read. The
/// service's order for two tables was measured as neither body order nor
/// name order: with two tables each holding a different malformed value, it
/// named the same table's value for both body orders (2026-10-27, four sends
/// each).
///
/// # Errors
///
/// Returns `DynamoDbError::ValidationException` with the service's text.
pub fn batch_write_item(input: &BatchWriteItemInput) -> Result<(), DynamoDbError> {
    let mut table_names: Vec<&String> = input.request_items.keys().collect();
    table_names.sort();
    for table_name in table_names {
        for request in &input.request_items[table_name] {
            if let Some(put) = &request.put_request {
                crate::validation::validate_item_nesting_depth(&put.item)?;
                item_numbers(EmptyText::BatchWrite, &put.item).map_err(bare)?;
            }
            if let Some(delete) = &request.delete_request {
                item_numbers(EmptyText::BatchWrite, &delete.key).map_err(bare)?;
            }
        }
    }
    Ok(())
}

/// Refuse one `TransactWriteItems` action holding a number the service cannot
/// read: its `ExpressionAttributeValues` first, then its key or item. Both
/// answer the number message with no prefix and no wrapper, and an empty `N`
/// with the colon (measured 2026-11-11 on `Update`, `Put`, `Delete` and
/// `ConditionCheck` values, on a `Delete` key and on a `Put` item).
///
/// # Errors
///
/// Returns `DynamoDbError::ValidationException` with the service's text.
pub fn transact_write_item(item: &TransactWriteItem) -> Result<(), DynamoDbError> {
    let (values, key_or_item) = if let Some(put) = &item.put {
        let values = put.expression_attribute_values.as_ref();
        (
            values.filter(|_| put.condition_expression.is_some()),
            &put.item,
        )
    } else if let Some(delete) = &item.delete {
        let values = delete.expression_attribute_values.as_ref();
        (
            values.filter(|_| delete.condition_expression.is_some()),
            &delete.key,
        )
    } else if let Some(update) = &item.update {
        (update.expression_attribute_values.as_ref(), &update.key)
    } else if let Some(check) = &item.condition_check {
        (check.expression_attribute_values.as_ref(), &check.key)
    } else {
        return Ok(());
    };
    value_numbers(EmptyText::WithColon, values).map_err(bare)?;
    item_numbers(EmptyText::WithColon, key_or_item).map_err(bare)
}

/// Refuse `UpdateItem` `ExpressionAttributeValues` holding a number the
/// service cannot read, with the prefix and the number message. Placeholders
/// are visited in name order.
///
/// Measured 2026-11-11 (us-east-1, each request twice) with `SET n = :v`:
/// `abc` and `12e` answer `1 validation error detected: The parameter cannot
/// be converted to a numeric value: abc` (`12e` likewise), an empty `N` the
/// same message with nothing after the colon, and `1E126` and
/// `1E2147483648` the prefix and `Number overflow`. A number inside an `M`,
/// `L` or `NS` value answers the inner number's message in the same form. No
/// answer names the placeholder. A value of 33 wrappers or more comes first,
/// as on `PutItem` and `DeleteItem` (measured 2026-12-14).
///
/// # Errors
///
/// Returns `DynamoDbError::ValidationException` with the service's text.
pub fn update_item_values(input: &UpdateItemInput) -> Result<(), DynamoDbError> {
    values_nesting_then_numbers(input.expression_attribute_values.as_ref()).map_err(single_write)
}

/// Why `ImportTable` refuses a row holding a number the service cannot read.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ImportRowFault {
    /// A value that is not a number. The service refuses the row and does not
    /// process the rows after it ("Expected a valid numeric. Remainder of the
    /// file will not be processed.").
    Malformed,
    /// A number outside the supported range or with more than 38 digits, with
    /// its fault. The service refuses the row and imports the rows after it.
    OutOfRange(NumberFault),
}

/// Refuse an `ImportTable` row holding a number the service cannot read.
///
/// Measured 2026-11-03 (us-east-1), one import from S3 per value, each file a
/// row with a valid number, the row under test, and another valid row, and
/// measured again on 2026-11-11 for the exponents at the 32-bit and 64-bit
/// limits:
///
/// - The service reads a row's numbers with a 32-bit exponent and scale; see
///   [`validate_number_i32_scale`]. `BatchWriteItem` read them that way too
///   until November, and on 2026-11-11 read them as `PutItem` does while
///   `ImportTable` still read 32 bits. `abc`, ` 5`, an empty value, `12e`,
///   `1E2147483648`, `1E-2147483648` and `1E9223372036854775808` are not
///   numbers, and `1E2147483647` and `10E2147483647` are a `Number
///   underflow` (the last three of the not-a-number values and both
///   underflows measured on 2026-11-11, one file each).
/// - A row holding a value that is not a number stops the import of the
///   file: the row and the rows after it are not imported, and the row is
///   the last one counted as processed. This holds whatever else the row
///   holds: a number out of range ahead of it in the row, or no key.
/// - A row holding a number out of range, or with more than 38 digits, is
///   not imported and the rows after it are.
///
/// Either way the row counts as one error, and numbers in an `NS`, `L` or `M`
/// count as the row's numbers. A row with no key and the number `1E126` was
/// logged as `Number overflow`, and a row whose key has the wrong type and
/// the number `1E126` as the type mismatch; the caller checks numbers before
/// keys, so only the second row's log line differs.
///
/// One value is read differently from the service:
///
/// - The service reads a Unicode decimal digit as the digit (a row holding
///   `\u{ff15}` was imported with `5`). This check does not, as no other
///   number check does, so such a row ends the import of the file.
///
/// # Errors
///
/// Returns the row's [`ImportRowFault`]: `Malformed` when any value is not a
/// number, and otherwise the first number out of range, in the order of the
/// item's map.
pub fn import_row(item: &Item) -> Result<(), ImportRowFault> {
    let mut numbers = Vec::new();
    for value in item.values() {
        collect_numbers(value, &mut numbers);
    }
    let mut out_of_range = None;
    for n in numbers {
        match validate_number_i32_scale(n) {
            Ok(()) => {}
            Err(fault) if fault.is_not_a_number() => return Err(ImportRowFault::Malformed),
            Err(fault) => {
                out_of_range.get_or_insert(fault);
            }
        }
    }
    out_of_range.map_or(Ok(()), |fault| Err(ImportRowFault::OutOfRange(fault)))
}

/// Every number in `value`: an `N`, the members of an `NS`, and the numbers
/// nested in an `L` or `M`.
fn collect_numbers<'a>(value: &'a AttributeValue, numbers: &mut Vec<&'a str>) {
    match value {
        AttributeValue::N(n) => numbers.push(n),
        AttributeValue::NS(set) => numbers.extend(set.iter().map(String::as_str)),
        AttributeValue::L(list) => list.iter().for_each(|v| collect_numbers(v, numbers)),
        AttributeValue::M(map) => map.values().for_each(|v| collect_numbers(v, numbers)),
        _ => {}
    }
}

/// The first fault in an `ExpressionAttributeValues` map: a value of 33
/// wrappers or more (see `validate_expression_value_nesting_depth`), then a
/// number the service cannot read. Measured 2026-12-14 on `PutItem`,
/// `DeleteItem` and `UpdateItem`, each request twice: a value of 33 wrappers
/// answers the nesting ahead of a table that does not exist, the key checks,
/// a condition syntax error and a path into a key attribute, and a value of
/// 32 wrappers in a condition gets no nesting refusal. Beside a malformed
/// number, the service answered either fault (measured 2026-10-27 and
/// 2026-12-14).
fn values_nesting_then_numbers(
    values: Option<&HashMap<String, AttributeValue>>,
) -> Result<(), String> {
    let Some(values) = values else {
        return Ok(());
    };
    values
        .values()
        .try_for_each(crate::validation::validate_expression_value_nesting_depth)
        .map_err(message)?;
    value_numbers(EmptyText::WithColon, Some(values))
}

/// The first number in `item` the service cannot read, as its message.
fn item_numbers(empty: EmptyText, item: &Item) -> Result<(), String> {
    item.values()
        .try_for_each(|value| attribute_numbers(empty, value))
}

/// The first number in `values` the service cannot read, as its message.
/// Placeholders are visited in name order.
fn value_numbers(
    empty: EmptyText,
    values: Option<&HashMap<String, AttributeValue>>,
) -> Result<(), String> {
    let Some(values) = values else {
        return Ok(());
    };
    let mut keys: Vec<&String> = values.keys().collect();
    keys.sort();
    keys.into_iter()
        .try_for_each(|key| attribute_numbers(empty, &values[key]))
}

/// The first number inside `value` (an `N`, an `NS` member, or a value nested
/// in an `L` or `M`) the service cannot read, as its message.
fn attribute_numbers(empty: EmptyText, value: &AttributeValue) -> Result<(), String> {
    match value {
        AttributeValue::N(n) => number_text(empty, n),
        AttributeValue::NS(set) => {
            if matches!(empty, EmptyText::BatchWrite) {
                batch_write_zero_members(set)?;
            }
            set.iter().try_for_each(|n| number_text(empty, n))
        }
        AttributeValue::L(list) => list.iter().try_for_each(|v| attribute_numbers(empty, v)),
        AttributeValue::M(map) => map.values().try_for_each(|v| attribute_numbers(empty, v)),
        _ => Ok(()),
    }
}

/// Refuse a number set of `BatchWriteItem` that holds two zeros once the zeros
/// of 19 or more characters are read as `0` (see [`batch_write_zero`]):
/// `["0", "00000000000000E-131"]` (measured 2026-12-08: `Input collection
/// contains duplicates`, with no prefix and no member list). The deserializer
/// cannot refuse it, as `PutItem` refuses the long zero as out of range
/// instead. The text is [`NUMBER_SET_DUPLICATES`], as for the other
/// `BatchWriteItem` number sets with a repeated member.
fn batch_write_zero_members(set: &BTreeSet<String>) -> Result<(), String> {
    let zeros = set
        .iter()
        .filter(|n| is_long_zero(n) || normalize_number(n).is_ok_and(|n| n == "0"))
        .count();
    if zeros > 1 {
        return Err(NUMBER_SET_DUPLICATES.to_owned());
    }
    Ok(())
}

/// One number's text, as the message the service gives when it cannot read
/// it, with the operation's text for an empty value.
fn number_text(empty: EmptyText, n: &str) -> Result<(), String> {
    if matches!(empty, EmptyText::BatchWrite) {
        // A zero of 19 or more characters is stored as `0` (see
        // [`batch_write_zero`]), so it has no range to check.
        if is_long_zero(n) {
            return Ok(());
        }
        batch_write_zero(n)?;
    }
    match empty {
        EmptyText::WithColon if n.is_empty() => Err(format!("{}: ", NumberFault::Empty.text())),
        // `NumberFault::message` gives an empty value without the colon.
        _ => normalize_number(n)
            .map(drop)
            .map_err(|fault| fault.message(n)),
    }
}

/// `BatchWriteItem` reads a zero differently from `PutItem` in two ways
/// (measured 2026-12-07, us-east-1, each request twice). A zero of 19 or more
/// characters is stored as `0` whatever its exponent (see [`is_long_zero`]).
/// A shorter zero whose scale, the fraction digits less the exponent, does not
/// fit in 32 bits, with an exponent that does: `0E-2147483648`,
/// `0.0E-2147483647` and `0.0E-2147483648` answer `The parameter cannot be
/// converted to a numeric value: <v>`, where `PutItem` answers `Number
/// underflow`. An exponent past 32 bits goes to the number check here. The
/// service answers `The parameter cannot be converted to a numeric value:
/// <v>` for `0E-2147483649`, `0E2147483648` and `0E9223372036854775807` too
/// (measured 2026-12-08, us-east-1, each twice), where this check answers
/// `Number underflow` or `Number overflow`. #1628 tracks that difference.
///
/// # Errors
///
/// Returns the message for a zero whose scale does not fit in 32 bits.
fn batch_write_zero(n: &str) -> Result<(), String> {
    let unsigned = n.strip_prefix(['+', '-']).unwrap_or(n);
    let (mantissa, exponent) = match unsigned.split_once(['e', 'E']) {
        Some((mantissa, exponent)) => (mantissa, exponent.parse::<i64>().ok()),
        None => (unsigned, Some(0)),
    };
    let is_zero = mantissa.bytes().any(|b| b == b'0')
        && mantissa.bytes().all(|b| b == b'0' || b == b'.')
        && mantissa.bytes().filter(|&b| b == b'.').count() <= 1;
    let fraction_digits = mantissa.split_once('.').map_or(0, |(_, f)| f.len());
    let scale = exponent
        .filter(|e| i32::try_from(*e).is_ok())
        .map(|e| i128::from(i64::try_from(fraction_digits).unwrap_or(i64::MAX)) - i128::from(e))
        .filter(|scale| *scale > i128::from(i32::MAX));
    if is_zero && scale.is_some() {
        return Err(NumberFault::Malformed.message(n));
    }
    Ok(())
}

/// Store each zero of 19 or more characters in a `BatchWriteItem` put item or
/// delete key as `0`, as the service does (see [`batch_write_zero`]). Call it
/// after [`batch_write_item`] accepted the request.
pub fn batch_write_item_long_zeros(input: &mut BatchWriteItemInput) {
    for request in input.request_items.values_mut().flatten() {
        if let Some(put) = &mut request.put_request {
            put.item.values_mut().for_each(long_zeros_to_zero);
        }
        if let Some(delete) = &mut request.delete_request {
            delete.key.values_mut().for_each(long_zeros_to_zero);
        }
    }
}

/// `value` with every zero of 19 or more characters in it read as `0`.
fn long_zeros_to_zero(value: &mut AttributeValue) {
    match value {
        AttributeValue::N(n) if is_long_zero(n) => "0".clone_into(n),
        AttributeValue::NS(set) if set.iter().any(|n| is_long_zero(n)) => {
            *set = set
                .iter()
                .map(|n| {
                    if is_long_zero(n) {
                        "0".to_owned()
                    } else {
                        n.clone()
                    }
                })
                .collect();
        }
        AttributeValue::L(list) => list.iter_mut().for_each(long_zeros_to_zero),
        AttributeValue::M(map) => map.values_mut().for_each(long_zeros_to_zero),
        _ => {}
    }
}

/// Check `s` as the service reads a number in an `ImportTable` row, and
/// return the message for the first rule it breaks. These rules were measured
/// on `BatchWriteItem` on 2026-10-27 (us-east-1, every value twice), which
/// read numbers this way then, and the `ImportTable` rows measured on
/// 2026-11-03 follow them (see [`import_row`]). On 2026-11-11 `BatchWriteItem`
/// read numbers as `PutItem` does, and `ImportTable` still read them this way:
/// `1E2147483648`, `1E-2147483648` and `1E9223372036854775808` were not
/// numbers, and `1E2147483647` and `10E2147483647` a `Number underflow`.
///
/// 1. `s` is an optional sign, digits with at most one point and at least one
///    digit, and an optional exponent: `e` or `E`, an optional sign and
///    digits. The exponent must fit in a 32-bit integer, and so must the
///    scale, the number of fraction digits less the exponent. Otherwise the
///    value cannot be converted, as `1E2147483648`, `1E-2147483648` and
///    `1.5E-2147483648` cannot.
/// 2. The magnitude is the precision less the scale, where the precision is
///    the number of digits without the leading zeros (1 for a zero), computed
///    in 32-bit arithmetic that wraps. Above 126 is a `Number overflow`
///    (`1E126`) and below -129 a `Number underflow` (`1E-131`). The magnitude
///    of `1E2147483647` and `10E2147483647` wraps past the 32-bit maximum, so
///    each is an underflow.
/// 3. More than 38 digits, not counting leading and trailing zeros, is refused
///    after the magnitude: 39 ones answer the 38-digit message, and 39 ones
///    with the exponent 200 answer `Number overflow`.
///
/// The service applies these rules to a zero too (`0E126` is an overflow), and
/// [`validate_and_normalize_number`] range checks a zero as well, so a zero
/// out of range keeps its raw spelling and reaches this check.
///
/// Java's `new BigDecimal(s)` reads a number this way. It also reads any
/// Unicode decimal digit as a digit, and so does the service (`\u{ff15}` is
/// stored as `5` on every operation measured). This check refuses those, as
/// [`validate_and_normalize_number`] does.
///
/// [`validate_and_normalize_number`]: super::validate_and_normalize_number
fn validate_number_i32_scale(s: &str) -> Result<(), NumberFault> {
    if s.is_empty() {
        return Err(NumberFault::Empty);
    }
    let unsigned = s.strip_prefix(['+', '-']).unwrap_or(s);
    let (mantissa, exponent) = match unsigned.split_once(['e', 'E']) {
        Some((mantissa, exponent)) => (
            mantissa,
            exponent
                .parse::<i32>()
                .map_err(|_| NumberFault::Malformed)?,
        ),
        None => (unsigned, 0),
    };
    let (int_part, frac_part) = mantissa.split_once('.').unwrap_or((mantissa, ""));
    let digits_only = |part: &str| part.bytes().all(|b| b.is_ascii_digit());
    if (int_part.is_empty() && frac_part.is_empty())
        || !digits_only(int_part)
        || !digits_only(frac_part)
    {
        return Err(NumberFault::Malformed);
    }
    let scale = i64::try_from(frac_part.len())
        .ok()
        .and_then(|fraction_digits| i32::try_from(fraction_digits - i64::from(exponent)).ok())
        .ok_or(NumberFault::Malformed)?;

    let digits = format!("{int_part}{frac_part}");
    let unscaled = digits.trim_start_matches('0');
    let precision = i32::try_from(unscaled.len().max(1)).map_err(|_| NumberFault::Malformed)?;
    let magnitude = precision.wrapping_sub(scale);
    if i64::from(magnitude) > MAX_MAGNITUDE {
        return Err(NumberFault::Overflow);
    }
    if i64::from(magnitude) < MIN_MAGNITUDE {
        return Err(NumberFault::Underflow);
    }
    if unscaled.trim_end_matches('0').len() > MAX_SIGNIFICANT_DIGITS {
        return Err(NumberFault::TooManyDigits);
    }
    Ok(())
}

/// The text of a validation error.
fn message(err: DynamoDbError) -> String {
    match err {
        DynamoDbError::ValidationException(message) => message,
        other => other.to_string(),
    }
}

/// A message the operation reports as it is.
fn bare(message: String) -> DynamoDbError {
    DynamoDbError::ValidationException(message)
}

/// A message with the prefix `PutItem`, `UpdateItem` and `DeleteItem` use.
pub fn single_write(message: String) -> DynamoDbError {
    DynamoDbError::ValidationException(format!("{SINGLE_WRITE_PREFIX}{message}"))
}

#[cfg(test)]
mod tests;
