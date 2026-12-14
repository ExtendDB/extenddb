// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

use super::*;
use extenddb_core::partiql::parse;
use extenddb_core::types::{AttributeDefinition, KeySchemaElement, KeyType, ScalarAttributeType};

/// A pk(S)/sk(S) table.
fn composite_table() -> TableKeyInfo {
    let key = |name: &str, key_type| KeySchemaElement {
        attribute_name: name.to_owned(),
        key_type,
    };
    let string = |name: &str| AttributeDefinition {
        attribute_name: name.to_owned(),
        attribute_type: ScalarAttributeType::S,
    };
    TableKeyInfo {
        table_name: "t".to_owned(),
        key_schema: vec![key("pk", KeyType::Hash), key("sk", KeyType::Range)],
        attribute_definitions: vec![string("pk"), string("sk")],
        ..TableKeyInfo::default()
    }
}

/// The reason message a write member reports on the composite table.
fn member_message(sql: &str) -> Option<String> {
    let table = composite_table();
    let stmt = parse(sql).unwrap();
    let reason = match &stmt {
        Statement::Insert(insert) => insert_key_reason(insert, &table, &[]).unwrap(),
        Statement::Update(update) => key_reason(&stmt, &table, &[])
            .unwrap()
            .or_else(|| key_update_reason(update, &table)),
        Statement::Delete(_) => key_reason(&stmt, &table, &[]).unwrap(),
        Statement::Select(_) | Statement::Exists(_) => unreachable!("not a write"),
    };
    reason.map(|r| {
        assert_eq!(r.code, "ValidationError", "{sql}");
        r.message.unwrap()
    })
}

#[test]
fn a_member_without_the_full_key_does_not_match_the_schema() {
    for sql in [
        "UPDATE \"t\" SET a = 1 WHERE pk = 'k'",
        "UPDATE \"t\" SET a = 1 WHERE a = 2",
        "DELETE FROM \"t\" WHERE pk = 'k'",
        "UPDATE \"t\" SET a = 1 WHERE pk = 'k' AND sk = 1",
        "DELETE FROM \"t\" WHERE pk = 'k' AND sk = 1",
    ] {
        assert_eq!(
            member_message(sql).as_deref(),
            Some("The provided key element does not match the schema"),
            "{sql}"
        );
    }
}

#[test]
fn a_member_with_the_full_key_translates() {
    for sql in [
        "UPDATE \"t\" SET a = 1 WHERE pk = 'k' AND sk = 's'",
        "UPDATE \"t\" SET a = 1 WHERE pk = 'k' AND sk = 's' AND a = 2",
        "DELETE FROM \"t\" WHERE sk = 's' AND pk = 'k'",
        "INSERT INTO \"t\" VALUE {'pk': 'k', 'sk': 's', 'a': 1}",
    ] {
        assert_eq!(member_message(sql), None, "{sql}");
    }
}

#[test]
fn an_update_of_a_key_attribute_names_it() {
    for (sql, name) in [
        (
            "UPDATE \"t\" SET pk = 'z' WHERE pk = 'k' AND sk = 's'",
            "pk",
        ),
        ("UPDATE \"t\" REMOVE sk WHERE pk = 'k' AND sk = 's'", "sk"),
        (
            "UPDATE \"t\" SET a = 1, sk = 'z' WHERE pk = 'k' AND sk = 's'",
            "sk",
        ),
    ] {
        assert_eq!(
            member_message(sql),
            Some(format!(
                "One or more parameter values were invalid: Cannot update attribute \
                 {name}. This attribute is part of the key"
            )),
            "{sql}"
        );
    }
}

#[test]
fn an_insert_key_problem_takes_the_put_message() {
    for (sql, message) in [
        (
            "INSERT INTO \"t\" VALUE {'pk': 'k'}",
            "Missing the key sk in the item",
        ),
        (
            "INSERT INTO \"t\" VALUE {'sk': 's'}",
            "Missing the key pk in the item",
        ),
        (
            "INSERT INTO \"t\" VALUE {'pk': 'k', 'sk': 1}",
            "Type mismatch for key sk expected: S actual: N",
        ),
    ] {
        assert_eq!(
            member_message(sql),
            Some(format!(
                "One or more parameter values were invalid: {message}"
            )),
            "{sql}"
        );
    }
}

#[test]
fn too_few_parameters_name_the_member() {
    let stmt = parse("UPDATE \"t\" SET a = ? WHERE pk = ? AND sk = 's'").unwrap();
    assert_eq!(
        check_parameter_count(&stmt, 1, 2)
            .err()
            .map(|e| e.message().to_owned())
            .as_deref(),
        Some(
            "Validation failed in TransactStatements[2]: Number of parameters in request \
             and statement don't match."
        )
    );
    assert!(check_parameter_count(&stmt, 2, 2).is_ok());
    assert!(check_parameter_count(&stmt, 3, 2).is_ok());
    let quoted = parse("UPDATE \"t\" SET a = '?' WHERE pk = 'k'").unwrap();
    assert!(check_parameter_count(&quoted, 0, 0).is_ok());
}

/// The reason of an `UPDATE` that assigns a string to the vector
/// attribute takes the statement's words; a reason with another message
/// and the reason of another member keep theirs.
#[test]
fn a_vector_reason_takes_the_statement_words() {
    use extenddb_core::types::{Projection, ProjectionType, VectorIndexKeyInfo};
    let table = TableKeyInfo {
        vector_indexes: vec![VectorIndexKeyInfo {
            index_name: "vix".to_owned(),
            dimensions: 3,
            vector_attribute_name: "emb".to_owned(),
            search_schema: Vec::new(),
            projection: Projection {
                projection_type: ProjectionType::All,
                non_key_attributes: None,
            },
        }],
        ..composite_table()
    };
    let sql = "UPDATE \"t\" SET emb = ? WHERE pk = 'a' AND sk = 'b'";
    let Statement::Update(update) = parse(sql).unwrap() else {
        panic!("an UPDATE");
    };
    let body = json!({"Statement": sql, "Parameters": [{"S": "x"}]});
    let req = SingleRequest::from_body(&body).unwrap();
    let (classic, statement) = write::vector_value_refusal(&update, &req, &table).unwrap();
    let messages = [
        Some((classic.message().to_owned(), statement.message().to_owned())),
        Some((classic.message().to_owned(), statement.message().to_owned())),
        None,
    ];
    let mut reasons = vec![
        CancellationReason::validation_error(classic.message()),
        CancellationReason::validation_error("another"),
        CancellationReason::none(),
    ];
    reword_vector_reasons(&mut reasons, &messages);
    assert_eq!(
        reasons[0].message.as_deref(),
        Some(
            "One or more parameter values are not valid. One or more parameter values were \
             invalid . Invalid type for parameter emb, Expected: L, Actual: S. IndexName: vix"
        )
    );
    assert_eq!(reasons[1].message.as_deref(), Some("another"));
    assert_eq!(
        (reasons[2].code.as_str(), reasons[2].message.as_deref()),
        ("None", None)
    );
}
