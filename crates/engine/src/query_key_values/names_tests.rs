// SPDX-License-Identifier: Apache-2.0

//! Tests for the place of the `ExpressionAttributeNames` checks among the
//! request-time `Query` checks.

use serde_json::{Map, Value, json};

use super::tests::{
    EMPTY, INVALID_KEY, INVALID_VALUE, LIMIT_ZERO, MIX, NULL, NUMERIC_BOB, RCC_BAD, SELECT_BAD,
    SEVERAL, body_with, message, one_error,
};
use super::{LIMIT_BELOW_ONE, validate_query_request_body};

/// Fail with every row whose answer differs from the expected one, not the
/// first.
fn assert_answers(rows: impl IntoIterator<Item = (Value, String)>) {
    let mut total = 0;
    let failures: Vec<String> = rows
        .into_iter()
        .filter_map(|(body, expected)| {
            total += 1;
            let answer = message(validate_query_request_body(&body));
            (answer.as_deref() != Some(expected.as_str()))
                .then(|| format!("{body}\n  expected: {expected}\n  answered: {answer:?}"))
        })
        .collect();
    assert!(
        failures.is_empty(),
        "{} of {total} rows failed:\n{}",
        failures.len(),
        failures.join("\n")
    );
}

/// `body` with `names` (JSON text, so the members keep the order written) as
/// its `ExpressionAttributeNames`, and `members` as in the rows below.
fn with_names(mut body: Value, names: &str, members: &Value) -> Value {
    body["ExpressionAttributeNames"] = serde_json::from_str(names).expect("names are JSON");
    for (member, value) in members.as_object().into_iter().flatten() {
        if member.starts_with(':') {
            body["ExpressionAttributeValues"][member] = value.clone();
        } else {
            body[member] = value.clone();
        }
    }
    body
}

#[test]
fn the_names_checks_take_the_service_order() {
    // Measured 2026-11-19, each body with the names map ahead of the other
    // members and after them, with the same answer in both orders. With
    // readable values, the names checks come after a Limit of 0, an invalid
    // ReturnConsumedCapacity and the mix, and ahead of an N value that is not
    // a number, a set with a duplicate member and an invalid Select. Beside a
    // value the service cannot read as one type, the key checks and the empty
    // map come after the reported-together Select, ReturnConsumedCapacity and
    // Limit step and the mix, and ahead of the value. An empty name comes
    // after the value, and is reported when no value has a fault of its own
    // (`{"S": "a", "X": "1"}` reads as an S). With KeyConditions and no
    // KeyConditionExpression, the names are checked though no expression
    // reads them.
    //
    // Each row holds: whether the key condition is KeyConditions (else `pk =
    // :p` with `:p = {"S": "x"}`), the names map, the members (those that
    // start with `:` go into ExpressionAttributeValues), and the answer.
    let (rcc, select, limit) = (
        one_error(RCC_BAD),
        one_error(SELECT_BAD),
        one_error(LIMIT_ZERO),
    );
    let value = |reason: &str, key: &str| format!("{INVALID_VALUE}{reason} for key {key}");
    let (empty_x, empty_v) = (value(EMPTY, ":x"), value(EMPTY, ":v"));
    let (several_v, null_x) = (value(SEVERAL, ":v"), value(NULL, ":x"));
    let empty_map = "ExpressionAttributeNames must not be empty";
    let empty_name =
        "ExpressionAttributeNames contains invalid value: Empty attribute name for key #a";
    let key_b = r#"ExpressionAttributeNames contains invalid key: Syntax error; key: "b""#;
    let set = |reason: &str| {
        format!("{INVALID_VALUE}One or more parameter values were invalid: {reason} for key :d")
    };
    let set_ns = format!("{INVALID_VALUE}Input collection contains duplicates for key :d");
    let set_ss = set("Input collection [a, a] contains duplicates.");
    let set_empty = set("An string set  may not be empty");
    let set_bs = set("Input collection [YQ==, YQ==]of type BS contains duplicates.");
    let rows = [
        json!([false, {"a": "b"}, {":n": {"N": "bob"}}, INVALID_KEY]),
        json!([false, {}, {":n": {"N": "bob"}}, empty_map]),
        json!([false, {"#a": ""}, {":n": {"N": "bob"}}, empty_name]),
        json!([false, {"a": "b"}, {":d": {"NS": ["1", "1"]}}, INVALID_KEY]),
        json!([false, {"a": "b"}, {"Select": "bad"}, INVALID_KEY]),
        json!([false, {"a": "b"}, {":n": {"N": "bob"}, "Limit": 0}, LIMIT_BELOW_ONE]),
        json!([false, {"a": "b"}, {":n": {"N": "bob"}, "ReturnConsumedCapacity": "bad"}, rcc]),
        json!([false, {"a": "b"}, {":n": {"N": "bob"}, "AttributesToGet": ["a"]}, MIX]),
        json!([false, {"#a": "a"}, {":n": {"N": "bob"}}, NUMERIC_BOB]),
        json!([false, {"a": "b"}, {":x": {"X": "1"}}, INVALID_KEY]),
        json!([false, {"a": "b"}, {":x": {}}, INVALID_KEY]),
        json!([false, {"a": "b"}, {":x": {"N": "1", "S": "x"}}, INVALID_KEY]),
        json!([false, {"a": "b"}, {":x": {"X": "1"}, "Limit": 0}, limit]),
        json!([false, {"a": "b"}, {":x": {"X": "1"}, "Select": "bad"}, select]),
        json!([false, {"a": "b"}, {":x": {"X": "1"}, "ReturnConsumedCapacity": "bad"}, rcc]),
        json!([false, {"a": "b"}, {":x": {"X": "1"}, "AttributesToGet": ["a"]}, MIX]),
        json!([false, {"#a": ""}, {":x": {"X": "1"}}, empty_x]),
        json!([false, {"#a": ""}, {":x": {}}, empty_x]),
        json!([false, {"#a": ""}, {":v": {"N": "1", "S": "x"}}, several_v]),
        json!([false, {"#a": ""}, {":x": null}, null_x]),
        json!([false, {"#a": ""}, {":v": {"S": null}}, empty_v]),
        json!([false, {"#a": "", "b": "c"}, {":x": {"X": "1"}}, key_b]),
        json!([false, {"#a": ""}, {":a": {"S": "a", "X": "1"}}, empty_name]),
        json!([false, {"#a": ""}, {":v": {"S": null, "N": "1"}}, empty_name]),
        json!([false, {"#a": null}, {":d": {"NS": ["1", "1"]}}, set_ns]),
        json!([false, {"#a": null}, {":d": {"SS": ["a", "a"]}}, set_ss]),
        json!([false, {"#a": null}, {":d": {"SS": []}}, set_empty]),
        json!([false, {"#a": null}, {":d": {"BS": ["YQ==", "YQ=="]}}, set_bs]),
        json!([true, {"a": "b"}, {}, INVALID_KEY]),
        json!([true, {"a": "b"}, {":v": {"S": "x"}}, INVALID_KEY]),
        json!([true, {"a": "b"}, {":v": {"N": "bob"}}, INVALID_KEY]),
        json!([true, {"#a": "a"}, {":v": {"N": "bob"}}, NUMERIC_BOB]),
    ];
    assert_answers(rows.iter().map(|row| {
        let body = if row[0] == true {
            json!({"TableName": "t", "KeyConditions": {
                "pk": {"ComparisonOperator": "EQ", "AttributeValueList": [{"S": "x"}]}}})
        } else {
            body_with(json!({":p": {"S": "x"}}), json!({}))
        };
        let names = row[1].to_string();
        (
            with_names(body, &names, &row[2]),
            row[3].as_str().expect("text").to_owned(),
        )
    }));
}

/// The service reads a null name as an empty name and reports it last, in the
/// order it uses beside a value it cannot read as one type (see
/// `unreadable_value_checks`). Each row holds the members besides a null name
/// `{"#a": null}`, with `:p` for the key condition, and the answer. Select,
/// ReturnConsumedCapacity and Limit are reported together, then the parameter
/// mix, the names keys, the values (numbers and sets in the wrapped form),
/// and the empty name (measured by the reviewers of #1617 on 2026-12-07 and
/// 2026-12-08: each of these bodies against the service).
#[test]
fn a_null_name_is_an_empty_name_reported_last() {
    let empty_name =
        "ExpressionAttributeNames contains invalid value: Empty attribute name for key #a";
    let two = format!("2 validation errors detected: {SELECT_BAD}; {RCC_BAD}",);
    let wrapped = format!("{INVALID_VALUE}{NUMERIC_BOB} for key :n");
    let set_ss = format!(
        "{INVALID_VALUE}One or more parameter values were invalid: Input collection [a, a] \
         contains duplicates. for key :d"
    );
    let rows = [
        (json!({}), empty_name.to_owned()),
        (json!({":n": {"N": "bob"}}), wrapped.clone()),
        (json!({"Select": "bad"}), one_error(SELECT_BAD)),
        (json!({"ReturnConsumedCapacity": "bad"}), one_error(RCC_BAD)),
        (
            json!({"Select": "bad", "ReturnConsumedCapacity": "bad"}),
            two,
        ),
        (json!({"Limit": 0}), one_error(LIMIT_ZERO)),
        (
            json!({":n": {"N": "bob"}, "Select": "bad"}),
            one_error(SELECT_BAD),
        ),
        (
            json!({":d": {"SS": ["a", "a"]}, "Select": "bad"}),
            one_error(SELECT_BAD),
        ),
        (json!({":d": {"SS": ["a", "a"]}}), set_ss),
        (
            json!({"AttributesToGet": ["a"], "Select": "bad"}),
            one_error(SELECT_BAD),
        ),
        (json!({":x": {"S": "a", "X": "1"}}), empty_name.to_owned()),
    ];
    assert_answers(rows.iter().map(|(members, expected)| {
        let body = body_with(json!({":p": {"S": "x"}}), json!({}));
        (
            with_names(body, r##"{"#a": null}"##, members),
            expected.clone(),
        )
    }));
}

#[test]
fn a_null_name_beside_an_invalid_key_answers_the_key() {
    let key_b = r#"ExpressionAttributeNames contains invalid key: Syntax error; key: "b""#;
    let key_long = "ExpressionAttributeNames contains invalid key: The expression attribute \
                    map contains a key that is too long; size of key: 301";
    let long = "k".repeat(300);
    let rows = [
        (r##"{"#a": null, "b": "x"}"##.to_owned(), key_b.to_owned()),
        (r##"{"b": "x", "#a": null}"##.to_owned(), key_b.to_owned()),
        (
            format!(r##"{{"#a": null, "#{long}": "x"}}"##),
            key_long.to_owned(),
        ),
        (
            format!(r##"{{"#{long}": "x", "#a": null}}"##),
            key_long.to_owned(),
        ),
        (
            r##"{"#a": null, "b": "x", "c": "y"}"##.to_owned(),
            key_b.to_owned(),
        ),
    ];
    assert_answers(rows.iter().map(|(names, expected)| {
        let body = body_with(json!({":p": {"S": "x"}}), json!({}));
        (with_names(body, names, &json!({})), expected.clone())
    }));
}

/// Beside a value the service cannot read as one type, a null name is an
/// empty name too (reviewer measurement on #1617, 2026-12-08).
#[test]
fn a_null_name_beside_an_unreadable_value_answers_the_empty_name() {
    let empty_name =
        "ExpressionAttributeNames contains invalid value: Empty attribute name for key #a";
    let rows = [(json!({":z": {"S": "a", "X": "1"}}), empty_name.to_owned())];
    assert_answers(rows.iter().map(|(members, expected)| {
        let body = body_with(json!({":p": {"S": "x"}}), json!({}));
        (
            with_names(body, r##"{"#a": null}"##, members),
            expected.clone(),
        )
    }));
}

/// An `ExclusiveStartKey` with an empty AttributeValue beside a null name
/// answers the starting key text, as `main` does since #1444 and as the
/// service does (the reviewers of #1617, 2026-12-08), in either member order; the check of a
/// body without a null name is unchanged. Beside a number fault in the values
/// the start key answers too (measured 2026-12-25, each body twice, used or
/// unused `:n`, on `Query` and `Scan`).
#[test]
fn a_null_name_beside_an_invalid_start_key_answers_the_start_key() {
    let empty = "The provided starting key is invalid: Supplied AttributeValue is empty, must \
                 contain exactly one of the supported datatypes";
    let empty_name =
        "ExpressionAttributeNames contains invalid value: Empty attribute name for key #a";
    let rows = [
        (
            r##"{"#a": null}"##,
            json!({"ExclusiveStartKey": {"pk": {}}}),
            empty.to_owned(),
        ),
        (
            r##"{"#a": null}"##,
            json!({"ExclusiveStartKey": {"pk": {"S": "x"}}}),
            empty_name.to_owned(),
        ),
        (
            r##"{"#a": null}"##,
            json!({":n": {"N": "bob"}, "ExclusiveStartKey": {"pk": {}}}),
            empty.to_owned(),
        ),
        (
            r##"{"#a": null}"##,
            json!({"Select": "bad", "ExclusiveStartKey": {"pk": {}}}),
            one_error(SELECT_BAD),
        ),
        (
            r##"{"#a": ""}"##,
            json!({"ExclusiveStartKey": {"pk": {}}}),
            empty_name.to_owned(),
        ),
    ];
    // Each row with the names written ahead of the other members and after them
    // (the order matters in the build with `serde_json/preserve_order`).
    assert_answers(rows.iter().flat_map(|(names, members, expected)| {
        let body = body_with(json!({":p": {"S": "x"}}), json!({}));
        let names_first = with_names(body.clone(), names, members);
        let mut names_last = with_names(body, "{}", members);
        names_last
            .as_object_mut()
            .expect("a body is an object")
            .remove("ExpressionAttributeNames");
        names_last["ExpressionAttributeNames"] = serde_json::from_str(names).expect("JSON");
        [
            (names_first, expected.clone()),
            (names_last, expected.clone()),
        ]
    }));
}

/// The placeholder named for several empty or null names, in both member
/// orders (and, in the MongoDB build, with `serde_json/preserve_order`, the
/// order written). Measured by the reviewers of #1617 on 2026-12-07 and
/// 2026-12-08.
#[test]
fn the_empty_name_reported_does_not_depend_on_the_member_order() {
    let pairs = [
        (("#a", "null"), ("#b", "null"), "#a"),
        (("#a", "null"), ("#b", r#""""#), "#a"),
        (("#a", r#""""#), ("#b", "null"), "#a"),
        (("#z", "null"), ("#a", "null"), "#a"),
        (("#c", "null"), ("#b", r#""""#), "#c"),
    ];
    let mut rows = Vec::new();
    for ((first, first_name), (second, second_name), named) in pairs {
        for names in [
            format!(r#"{{"{first}": {first_name}, "{second}": {second_name}}}"#),
            format!(r#"{{"{second}": {second_name}, "{first}": {first_name}}}"#),
        ] {
            let body = body_with(json!({":p": {"S": "x"}}), json!({}));
            let expected = format!(
                "ExpressionAttributeNames contains invalid value: Empty attribute name for \
                 key {named}"
            );
            rows.push((with_names(body, &names, &json!({})), expected));
        }
    }
    assert_answers(rows);
}

/// The bodies with several null names that the reviewers of #1617 sent to
/// DynamoDB (2026-12-09), each in both member orders: `{"#a": null, "#e":
/// null}` names `#a`, and a map of 7 names with `#a` and `#z` null names
/// `#z`, and `{"#b": null, "#d": null}` names `#d` (measured 2026-12-09,
/// 4 of 4 in both member orders). The five
/// other names of the map of 7 are made up, because the review does not give
/// them. `#a` and `#e` share a bucket of 4, so the service names the one
/// written first. A build without `serde_json/preserve_order` holds the names
/// sorted, so it names `#a` for `#e` written first; the expected name for
/// that pair is the first one the parsed map holds.
#[test]
fn the_empty_name_follows_the_order_of_the_service_map() {
    let seven = |names: [&str; 7]| {
        let members: Vec<String> = names
            .iter()
            .map(|name| match *name {
                "#a" | "#z" => format!(r#""{name}": null"#),
                other => format!(r#""{other}": "{}""#, &other[1..]),
            })
            .collect();
        format!("{{{}}}", members.join(", "))
    };
    let mut rows = Vec::new();
    for (names, named) in [
        (r##"{"#b": null, "#d": null}"##.to_owned(), Some("#d")),
        (r##"{"#d": null, "#b": null}"##.to_owned(), Some("#d")),
        (r##"{"#a": null, "#e": null}"##.to_owned(), None),
        (r##"{"#e": null, "#a": null}"##.to_owned(), None),
        (
            seven(["#a", "#b", "#c", "#d", "#e", "#f", "#z"]),
            Some("#z"),
        ),
        (
            seven(["#z", "#f", "#e", "#d", "#c", "#b", "#a"]),
            Some("#z"),
        ),
    ] {
        let parsed: Map<String, Value> = serde_json::from_str(&names).expect("names are JSON");
        let first = parsed.keys().next().expect("a name").clone();
        let named = named.map_or(first, str::to_owned);
        let body = body_with(json!({":p": {"S": "x"}}), json!({}));
        rows.push((
            with_names(body, &names, &json!({})),
            format!(
                "ExpressionAttributeNames contains invalid value: Empty attribute name for \
                 key {named}"
            ),
        ));
    }
    assert_answers(rows);
}

/// A body with no null name keeps the answer of the names check it had before
/// #1520, whatever the value beside it: the names checks of
/// `validate_names`, not the placeholder rule fitted to a null name. Beside
/// `{"S": "a", "X": "1"}` (a value the service cannot read as one type) the
/// answers must equal those of the same names beside a readable value. Both
/// member orders; the expected text is `validate_names`'s own answer, which
/// follows the map's iteration order.
#[test]
fn empty_names_without_a_null_keep_the_plain_check() {
    let mut rows = Vec::new();
    for (first, second) in [("#c", "#b"), ("#b", "#d"), ("#a", "#q"), ("#b", "#c")] {
        for names in [
            format!(r##"{{"{first}": "", "{second}": ""}}"##),
            format!(r##"{{"{second}": "", "{first}": ""}}"##),
        ] {
            let plain = with_names(
                body_with(json!({":p": {"S": "x"}}), json!({})),
                &names,
                &json!({}),
            );
            let expected = message(super::validate_names(&plain)).expect("an empty name");
            let beside = with_names(
                body_with(json!({":p": {"S": "x"}}), json!({})),
                &names,
                &json!({":z": {"S": "a", "X": "1"}}),
            );
            rows.push((plain, expected.clone()));
            rows.push((beside, expected));
        }
    }
    assert_answers(rows);
}

/// Beside a null name, the values the service can read are visited in the
/// order of a Java `HashMap` of the values, `:b` ahead of `:a` here (measured
/// by the reviewers of #1617: `:a` with a duplicate `NS` beside `:b` with
/// `{"N": "bob"}` names `:b`, 2026-12-08; `:a` with `{"N": "bob"}` beside `:b`
/// with `{"NS": ["1", "1"]}` names `:b`, 4 of 4 in both value orders,
/// 2026-12-09). Without a null name, the placeholder order stays.
#[test]
fn a_null_name_visits_the_readable_values_in_the_order_of_the_service_map() {
    let bob = format!("{INVALID_VALUE}{NUMERIC_BOB} for key :b");
    let ns_dup = format!("{INVALID_VALUE}{} for key :a", super::NUMBER_SET_DUPLICATES);
    let ns_dup_b = format!("{INVALID_VALUE}{} for key :b", super::NUMBER_SET_DUPLICATES);
    let rows = [
        (
            json!({":a": {"N": "bob"}, ":b": {"NS": ["1", "1"]}}),
            true,
            ns_dup_b.clone(),
        ),
        (
            json!({":b": {"NS": ["1", "1"]}, ":a": {"N": "bob"}}),
            true,
            ns_dup_b,
        ),
        (
            json!({":a": {"NS": ["1", "1"]}, ":b": {"N": "bob"}}),
            true,
            bob.clone(),
        ),
        (
            json!({":a": {"SS": []}, ":b": {"N": "bob"}}),
            true,
            bob.clone(),
        ),
        (
            json!({":a": {"BS": ["YQ==", "YQ=="]}, ":b": {"N": "bob"}}),
            true,
            bob.clone(),
        ),
        (
            json!({":a": {"NS": ["1", "1"]}, ":b": {"L": [{"N": "bob"}]}}),
            true,
            bob,
        ),
        (
            json!({":a": {"NS": ["1", "1"]}, ":b": {"N": "5"}}),
            true,
            ns_dup.clone(),
        ),
        (
            json!({":a": {"NS": ["1", "1"]}, ":b": {"N": "bob"}}),
            false,
            ns_dup,
        ),
    ];
    assert_answers(rows.iter().map(|(members, null_name, expected)| {
        let names = if *null_name {
            r##"{"#a": null}"##
        } else {
            "{}"
        };
        let mut body = with_names(
            body_with(json!({":p": {"S": "x"}}), json!({})),
            names,
            members,
        );
        if !null_name {
            body.as_object_mut()
                .expect("object")
                .remove("ExpressionAttributeNames");
            body["ExpressionAttributeValues"][":z"] = json!({"S": "a", "X": "1"});
        }
        (body, expected.clone())
    }));
}

/// A start key with an unknown type descriptor beside a null name answers the
/// starting key text, as `main` does since #1444 and as the service does
/// (LeeroyHannigan, 2026-12-09, 4 of 4 in both member orders). With an empty
/// string as the name, the empty name answers.
#[test]
fn a_null_name_beside_an_unknown_start_key_descriptor_answers_the_start_key() {
    let start = json!({"ExclusiveStartKey": {"pk": {"X": "1"}}});
    let null = with_names(
        body_with(json!({":p": {"S": "x"}}), json!({})),
        r##"{"#a": null}"##,
        &start,
    );
    assert_answers([(
        null,
        "The provided starting key is invalid: Supplied AttributeValue is empty, must contain \
         exactly one of the supported datatypes"
            .to_owned(),
    )]);
    let empty = with_names(
        body_with(json!({":p": {"S": "x"}}), json!({})),
        r##"{"#a": ""}"##,
        &start,
    );
    assert_answers([(
        empty,
        "ExpressionAttributeNames contains invalid value: Empty attribute name for key #a"
            .to_owned(),
    )]);
}

/// `Select` is reported ahead of the name key checks and the set checks beside a
/// null name, as on `main` (reviewer of #1617, comment 4854581110): `{"#a":
/// null}` with `Select: "bad"` beside `:d` `{"SS": ["a", "a"]}`, and beside a
/// key `b`, both member orders.
#[test]
fn a_null_name_beside_an_invalid_select_answers_the_select_ahead_of_a_set_or_a_key() {
    let select = one_error(SELECT_BAD);
    let rows = [
        (
            r##"{"#a": null}"##,
            json!({":d": {"SS": ["a", "a"]}, "Select": "bad"}),
        ),
        (r##"{"#a": null, "b": "x"}"##, json!({"Select": "bad"})),
        (r##"{"b": "x", "#a": null}"##, json!({"Select": "bad"})),
    ];
    assert_answers(rows.iter().map(|(names, members)| {
        let body = body_with(json!({":p": {"S": "x"}}), json!({}));
        (with_names(body, names, members), select.clone())
    }));
}

/// Beside a null name or a value the service cannot read, the table ARN comes
/// after the enums and `Limit` and ahead of a mix and the names keys, and a
/// names map in a request with no expression (`KeyConditions`) answers the
/// names text ahead of the keys and the values (measured 2026-12-25 in
/// us-east-1, each body twice).
#[test]
fn a_null_name_answers_the_table_arn_and_names_without_an_expression_in_the_service_order() {
    let arn = "arn:aws:dynamodb:us-east-1:111122223333:table/ab";
    let arn_text = format!(
        "1 validation error detected: Value '{arn}' at 'tableName' failed to satisfy \
         constraint: Table name of ARN must have length greater than or equal to 3"
    );
    let no_expression =
        "ExpressionAttributeNames can only be specified when using expressions".to_owned();
    let key_conditions =
        json!({"pk": {"ComparisonOperator": "EQ", "AttributeValueList": [{"S": "x"}]}});
    let legacy = || {
        let mut body = json!({"TableName": "t", "KeyConditions": key_conditions.clone()});
        body["ExpressionAttributeValues"] = json!({});
        body
    };
    let rows = [
        (
            body_with(
                json!({":p": {"S": "x"}}),
                json!({"TableName": arn, "AttributesToGet": ["a"]}),
            ),
            Some(r##"{"#a": null}"##),
            json!({}),
            arn_text.clone(),
        ),
        (
            body_with(json!({":p": {"S": "x"}}), json!({"TableName": arn})),
            Some(r##"{"#a": null, "#b-c": "x"}"##),
            json!({}),
            arn_text.clone(),
        ),
        (
            body_with(json!({":p": {"S": "x"}}), json!({"TableName": arn})),
            Some(r##"{"#a": null}"##),
            json!({"Select": "bad"}),
            one_error(SELECT_BAD),
        ),
        (
            body_with(json!({":p": {"S": "x"}}), json!({"TableName": arn})),
            Some(r##"{"#a": null}"##),
            json!({"Limit": 0}),
            one_error(LIMIT_ZERO),
        ),
        (
            body_with(
                json!({":p": {"S": "x"}, ":z": {"S": "a", "X": "1"}}),
                json!({"TableName": arn}),
            ),
            None,
            json!({}),
            arn_text.clone(),
        ),
        (
            legacy(),
            Some(r##"{"#a": null}"##),
            json!({}),
            no_expression.clone(),
        ),
        (
            legacy(),
            Some(r##"{"#a": null}"##),
            json!({":n": {"N": "bob"}}),
            no_expression.clone(),
        ),
        (
            legacy(),
            Some(r##"{"#a": null, "#b-c": "x"}"##),
            json!({}),
            no_expression.clone(),
        ),
        (
            legacy(),
            Some(r##"{"#a": null}"##),
            json!({"Select": "bad"}),
            one_error(SELECT_BAD),
        ),
    ];
    assert_answers(
        rows.into_iter()
            .map(|(mut body, names, members, expected)| {
                if body["ExpressionAttributeValues"] == json!({}) {
                    body.as_object_mut()
                        .expect("object")
                        .remove("ExpressionAttributeValues");
                }
                match names {
                    Some(names) => (with_names(body, names, &members), expected),
                    None => (body, expected),
                }
            }),
    );
}
