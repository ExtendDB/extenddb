// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The table name part of a `TableName` ARN on `CreateBackup` and
//! `ListBackups`, and where its fault sits among the other members' faults.
//! Each expected text was measured on DynamoDB in us-east-1 on 25 Dec 2026,
//! each request twice with the same answer.

use super::*;

fn own_arn(name: &str) -> String {
    format!("arn:aws:dynamodb:{REGION}:{ACCOUNT}:table/{name}")
}

const SHORT: &str = "Table name of ARN must have length greater than or equal to 3";
const LONG: &str = "Table name of ARN must have length less than or equal to 255";
const PATTERN: &str = "Table name of ARN must satisfy regular expression pattern: [a-zA-Z0-9_.-]+";

fn expected(arn: &str, clause: &str) -> String {
    format!(
        "1 validation error detected: Value '{arn}' at 'tableName' failed to satisfy \
         constraint: {clause}"
    )
}

/// The table names of the measured rows and the clause each one gets.
fn rows() -> Vec<(String, &'static str)> {
    vec![
        (String::new(), SHORT),
        ("a".to_owned(), SHORT),
        ("ab".to_owned(), SHORT),
        ("a!".to_owned(), SHORT),
        ("\u{1f600}".to_owned(), SHORT),
        ("abc!".to_owned(), PATTERN),
        ("a:b".to_owned(), PATTERN),
        ("\u{e9}".repeat(3), PATTERN),
        ("\u{1f600}a".to_owned(), PATTERN),
        ("a".repeat(256), LONG),
        ("!".repeat(256), LONG),
        ("\u{1f600}".repeat(128), LONG),
    ]
}

#[tokio::test]
async fn a_bad_table_name_in_an_arn_gets_the_arn_clause_with_the_whole_arn() {
    let fake = Fake::default();
    for (name, clause) in rows() {
        let arn = own_arn(&name);
        let want = expected(&arn, clause);
        let body = json!({ "TableName": arn, "BackupName": "bk1546" });
        let got = validation_message(
            create_backup_table_name(&body, ACCOUNT, REGION, &limits()).unwrap_err(),
        );
        assert_eq!(got, want, "CreateBackup {name:?}");
        let got = validation_message(list(&fake, json!({ "TableName": arn })).await.unwrap_err());
        assert_eq!(got, want, "ListBackups {name:?}");
    }
    // 255 characters is inside the bound and the pattern.
    let name = "a".repeat(255);
    let body = json!({ "TableName": own_arn(&name) });
    assert_eq!(
        create_backup_table_name(&body, ACCOUNT, REGION, &limits()).unwrap(),
        name
    );
}

#[tokio::test]
async fn list_backups_answers_the_table_name_before_limit_and_backup_type() {
    let fake = Fake::default();
    let west = format!("arn:aws:dynamodb:us-west-2:{ACCOUNT}:table/Music");
    let other = "arn:aws:dynamodb:us-east-1:210987654321:table/Music";
    let cases = [
        (
            json!({ "TableName": own_arn(""), "Limit": 0 }),
            expected(&own_arn(""), SHORT),
        ),
        (
            json!({ "TableName": own_arn("abc!"), "Limit": 0 }),
            expected(&own_arn("abc!"), PATTERN),
        ),
        (
            json!({ "TableName": own_arn("a!"), "Limit": 101, "BackupType": "BAD" }),
            expected(&own_arn("a!"), SHORT),
        ),
        (
            json!({ "TableName": own_arn(""), "BackupType": "BAD" }),
            expected(&own_arn(""), SHORT),
        ),
        (
            json!({ "TableName": west, "Limit": 0 }),
            format!("1 validation error detected: Invalid AWS region in '{west}'"),
        ),
        (
            json!({ "TableName": "ab", "Limit": 0 }),
            "1 validation error detected: Value 'ab' at 'tableName' failed to satisfy \
             constraint: Member must have length greater than or equal to 3"
                .to_owned(),
        ),
        (
            json!({ "TableName": "ab", "BackupType": "BAD" }),
            "1 validation error detected: Value 'ab' at 'tableName' failed to satisfy \
             constraint: Member must have length greater than or equal to 3"
                .to_owned(),
        ),
    ];
    for (body, want) in cases {
        let got = validation_message(list(&fake, body.clone()).await.unwrap_err());
        assert_eq!(got, want, "{body}");
    }
    let err = list(&fake, json!({ "TableName": other, "Limit": 0 }))
        .await
        .unwrap_err();
    assert!(
        matches!(err, DynamoDbError::AccessDeniedException(ref m) if m == "Access is denied"),
        "{err:?}"
    );
    // A TableName of the wrong JSON type comes before the Limit range, and a
    // Limit of the wrong JSON type before a refused TableName.
    for body in [
        json!({ "TableName": 5, "Limit": 0 }),
        json!({ "TableName": "ab", "Limit": "x" }),
    ] {
        let err = list(&fake, body.clone()).await.unwrap_err();
        assert!(
            matches!(err, DynamoDbError::SerializationException(_)),
            "{body}: {err:?}"
        );
    }
    // A good name leaves the Limit clause.
    let got = validation_message(
        list(&fake, json!({ "TableName": own_arn("Music"), "Limit": 0 }))
            .await
            .unwrap_err(),
    );
    assert_eq!(
        got,
        "1 validation error detected: Value '0' at 'limit' failed to satisfy constraint: \
         Member must have value greater than or equal to 1"
    );
}
