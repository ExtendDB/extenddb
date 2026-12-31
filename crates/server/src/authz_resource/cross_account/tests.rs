// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Which resources name another account, and the answer for each.

use super::{
    MIXED_ACCOUNTS, OWNER_ONLY, OtherAccount, answer, find, principal_arn, refusal,
    resource_policy_denial,
};
use crate::authz_resource::validate_stream_arn_kind;
use extenddb_auth::AuthIdentity;
use extenddb_core::error::DynamoDbError;
use serde_json::json;

const R: &str = "us-east-1";
const A: &str = "444455556666";
const OTHER: &str = "111122223333";
const OWN: &str = "arn:aws:dynamodb:us-east-1:444455556666:table/t";
const FOREIGN: &str = "arn:aws:dynamodb:us-east-1:111122223333:table/t";
const STREAM: &str =
    "arn:aws:dynamodb:us-east-1:111122223333:table/t/stream/2026-10-20T16:17:40.188";
const BACKUP: &str =
    "arn:aws:dynamodb:us-east-1:111122223333:table/t/backup/01791976431438-73d8d5bc";

fn other(action: &str, resource: &str) -> Option<OtherAccount> {
    Some(OtherAccount::Resource {
        action: action.to_owned(),
        resource: resource.to_owned(),
        account: OTHER.to_owned(),
    })
}

#[test]
fn every_resource_arn_field_is_read() {
    for op in ["TagResource", "UntagResource", "ListTagsOfResource"] {
        assert_eq!(
            find(op, &json!({ "ResourceArn": FOREIGN }), A),
            other(op, FOREIGN)
        );
        assert_eq!(
            find(op, &json!({ "ResourceArn": STREAM }), A),
            other(op, STREAM)
        );
    }
    for op in ["DescribeStream", "GetShardIterator"] {
        assert_eq!(
            find(op, &json!({ "StreamArn": STREAM }), A),
            other(op, STREAM)
        );
    }
    // A shard iterator names its stream in its first segment, whatever
    // follows, when that segment is a well-formed stream ARN. On the service
    // the table names `T`, `TT`, `Ta$b` and `Ta b`, the label `x` and an
    // empty partition, service or account field are not, and `Tab` and a
    // made-up label are (measured 2026-12-17). An iterator with no `|`, a
    // first segment that is not a stream ARN, or one in the caller's account
    // names no stream here.
    let stream = STREAM.replace("table/t/", "table/Tab/");
    let made_up_label = stream.replace("40.188", "40.189");
    for (token, arn) in [
        (format!("{stream}|1"), &stream),
        (format!("{stream}|1|garbage"), &stream),
        (format!("{stream}|1|AAAA|x"), &stream),
        (format!("{made_up_label}|1|garbage"), &made_up_label),
    ] {
        assert_eq!(
            find("GetRecords", &json!({ "ShardIterator": token }), A),
            other("GetRecords", arn),
            "{token}"
        );
    }
    for token in [
        stream.clone(),
        format!("{FOREIGN}|1|AAAA"),
        format!("{}|1|AAAA", stream.replace(OTHER, A)),
        format!("{STREAM}|1|garbage"),
        format!("{}|1|garbage", STREAM.replace("table/t/", "table/TT/")),
        format!("{}|1|garbage", STREAM.replace("table/t/", "table/Ta$b/")),
        format!("{}|1|garbage", STREAM.replace("table/t/", "table/Ta b/")),
        format!("{}|1|garbage", stream.replace("arn:aws:", "arn::")),
        format!("{}|1|garbage", stream.replace(":dynamodb:", "::")),
        format!("{}|1|garbage", stream.replace(OTHER, "")),
        format!(
            "{}|1|garbage",
            stream.replace("2026-10-20T16:17:40.188", "x")
        ),
    ] {
        assert_eq!(
            find("GetRecords", &json!({ "ShardIterator": token }), A),
            None,
            "{token}"
        );
    }
    for op in ["DescribeBackup", "DeleteBackup", "RestoreTableFromBackup"] {
        let input = json!({ "BackupArn": format!("{BACKUP}\n"), "TargetTableName": "r" });
        assert_eq!(
            find(op, &input, A),
            other(op, BACKUP),
            "{op}: the stripped ARN"
        );
    }
    let input = json!({ "TableArn": FOREIGN, "S3Bucket": "b" });
    assert_eq!(
        find("ExportTableToPointInTime", &input, A),
        other("ExportTableToPointInTime", FOREIGN)
    );
    let input = json!({ "SourceTableArn": FOREIGN, "TargetTableName": "r" });
    assert_eq!(
        find("RestoreTableToPointInTime", &input, A),
        other("RestoreTableToPointInTime", FOREIGN)
    );
    for op in [
        "GetItem",
        "PutItem",
        "UpdateItem",
        "DeleteItem",
        "DescribeTable",
        "UpdateTable",
        "DeleteTable",
        "CreateTable",
        "DescribeTimeToLive",
        "UpdateTimeToLive",
        "DescribeContinuousBackups",
        "UpdateContinuousBackups",
        "CreateBackup",
        "ListBackups",
        "Query",
        "Scan",
    ] {
        assert_eq!(
            find(op, &json!({ "TableName": FOREIGN }), A),
            other(op, FOREIGN),
            "{op}"
        );
    }
}

/// An index query names the index under the table ARN as written (measured:
/// `.../table/<T>/index/<I>` in the denial).
#[test]
fn an_index_query_names_the_index_arn() {
    for op in ["Query", "Scan"] {
        let input = json!({ "TableName": FOREIGN, "IndexName": "gsi1" });
        assert_eq!(
            find(op, &input, A),
            other(op, &format!("{FOREIGN}/index/gsi1"))
        );
    }
}

/// SearchVectors in another account names the vector index ARN, as Query does,
/// and a request with no index names the table.
#[test]
fn a_cross_account_search_vectors_names_the_index_arn() {
    let input = json!({ "TableName": FOREIGN, "IndexName": "vidx" });
    assert_eq!(
        find("SearchVectors", &input, A),
        other("SearchVectors", &format!("{FOREIGN}/index/vidx"))
    );
    for input in [
        json!({ "TableName": FOREIGN }),
        json!({ "TableName": FOREIGN, "IndexName": "" }),
    ] {
        assert_eq!(
            find("SearchVectors", &input, A),
            other("SearchVectors", FOREIGN)
        );
    }
    // The denial for a known account names that resource.
    let p = "arn:aws:iam::444455556666:user/u";
    let index = format!("{FOREIGN}/index/vidx");
    let DynamoDbError::AccessDeniedException(m) =
        refusal("SearchVectors", "SearchVectors", &index, true, p)
    else {
        panic!("expected AccessDeniedException");
    };
    assert!(m.contains(&format!("on resource: {index} ")), "{m}");
}

/// The caller's own resources, bare names, ARNs that are not a table resource
/// and fields the service reads as a name are left to authorization.
#[test]
fn own_account_names_and_name_fields_are_not_refused() {
    for value in [
        OWN,
        "arn:aws-cn:dynamodb:us-west-2:444455556666:table/t",
        "t",
        "arn:aws:s3:::bucket",
        "arn:aws:dynamodb:us-east-1:111122223333:banana/x",
        "",
    ] {
        assert_eq!(
            find("GetItem", &json!({ "TableName": value }), A),
            None,
            "{value}"
        );
    }
    assert_eq!(
        find("ListStreams", &json!({ "TableName": FOREIGN }), A),
        None
    );
    let input = json!({ "SourceTableName": FOREIGN, "TargetTableName": "r" });
    assert_eq!(find("RestoreTableToPointInTime", &input, A), None);
    let input = json!({ "TableCreationParameters": { "TableName": FOREIGN } });
    assert_eq!(find("ImportTable", &input, A), None);
    assert_eq!(find("ListTables", &json!({}), A), None);
}

/// A tag operation's account is read from the ARN's fourth field whatever the
/// service and resource parts hold, so another account's shapes are refused
/// before any resource shape check (measured 2026-12-28, #1243); the caller's own
/// shapes, and a string with fewer than five fields, are not.
#[test]
fn a_tag_arn_is_read_for_its_account_first() {
    for arn in [
        "arn:aws:dynamodb:us-east-1:111122223333:table/t/",
        "arn:aws:dynamodb:us-east-1:111122223333:table/bad!name",
        "arn:aws:dynamodb:us-east-1:111122223333:banana/x",
        "arn:aws:dynamodb:us-east-1:111122223333:table/t/stream/",
        "arn:aws:s3:us-east-1:111122223333:x",
        "arn:aws:s3:::bucket",
        "arn:aws:dynamodb:us-east-1:abc:table/t",
    ] {
        let account = arn.split(':').nth(4).unwrap();
        for op in ["TagResource", "UntagResource", "ListTagsOfResource"] {
            assert_eq!(
                find(op, &json!({ "ResourceArn": arn }), A),
                Some(OtherAccount::Resource {
                    action: op.to_owned(),
                    resource: arn.to_owned(),
                    account: account.to_owned(),
                }),
                "{op} {arn}"
            );
        }
    }
    for arn in [
        OWN,
        "arn:aws:s3:us-east-1:444455556666:x",
        "arn:aws:dynamodb:us-east-1:444455556666:banana/x",
        "arn:aws:dynamodb:us-east-1:table/t",
        "t",
        "",
    ] {
        assert_eq!(
            find("TagResource", &json!({ "ResourceArn": arn }), A),
            None,
            "{arn}"
        );
    }
}

/// Tables in more than one account, the caller's bare name included, are
/// `Mixed` in either order (measured 2026-11-03); tables in one other account
/// name the first, with the action each item is authorized for.
#[test]
fn batch_and_transaction_tables_across_accounts_are_mixed() {
    let key = json!({ "pk": { "S": "a" } });
    let batch = json!({ "RequestItems": { "t": { "Keys": [key] }, FOREIGN: { "Keys": [key] } } });
    assert_eq!(find("BatchGetItem", &batch, A), Some(OtherAccount::Mixed));
    for items in [
        json!([{ "Get": { "TableName": OWN, "Key": key } }, { "Get": { "TableName": FOREIGN, "Key": key } }]),
        json!([{ "Get": { "TableName": FOREIGN, "Key": key } }, { "Get": { "TableName": "t", "Key": key } }]),
    ] {
        let input = json!({ "TransactItems": items });
        assert_eq!(
            find("TransactGetItems", &input, A),
            Some(OtherAccount::Mixed)
        );
    }
    let third = "arn:aws:dynamodb:us-east-1:777788889999:table/t";
    let batch = json!({ "RequestItems": { FOREIGN: [{ "PutRequest": { "Item": key } }], third: [{ "PutRequest": { "Item": key } }] } });
    assert_eq!(find("BatchWriteItem", &batch, A), Some(OtherAccount::Mixed));

    let batch = json!({ "RequestItems": { FOREIGN: [{ "PutRequest": { "Item": key } }] } });
    assert_eq!(
        find("BatchWriteItem", &batch, A),
        other("BatchWriteItem", FOREIGN)
    );
    let input = json!({ "TransactItems": [
        { "ConditionCheck": { "TableName": FOREIGN, "Key": key, "ConditionExpression": "attribute_exists(pk)" } },
        { "Put": { "TableName": FOREIGN, "Item": key } },
    ] });
    assert_eq!(
        find("TransactWriteItems", &input, A),
        other("ConditionCheckItem", FOREIGN)
    );
    let input = json!({ "TransactItems": [{ "Update": { "TableName": FOREIGN, "Key": key } }] });
    assert_eq!(
        find("TransactWriteItems", &input, A),
        other("UpdateItem", FOREIGN)
    );
    let batch = json!({ "RequestItems": { "t": { "Keys": [key] }, OWN: { "Keys": [key] } } });
    assert_eq!(find("BatchGetItem", &batch, A), None);
}

fn message(err: &DynamoDbError) -> (&'static str, String) {
    match err {
        DynamoDbError::AccessDeniedException(m) => ("AccessDeniedException", m.clone()),
        DynamoDbError::ValidationException(m) => ("ValidationException", m.clone()),
        other => panic!("unexpected {other:?}"),
    }
}

/// The answer for each operation family, for an account the catalog holds
/// and for one it does not (measured 2026-11-03, admin and no-policy caller).
#[test]
fn the_answer_depends_on_the_operation_and_the_account() {
    let p = "arn:aws:iam::444455556666:user/u";
    let long = |action: &str, resource: &str| {
        (
            "AccessDeniedException",
            format!(
                "User: {p} is not authorized to perform: dynamodb:{action} on resource: \
                 {resource} because no resource-based policy allows the dynamodb:{action} action"
            ),
        )
    };
    let access = ("AccessDeniedException", "Access is denied".to_owned());
    let caller = (
        "AccessDeniedException",
        "The caller is not authorized to access the specified resource.".to_owned(),
    );
    let owner = ("ValidationException", OWNER_ONLY.to_owned());
    for op in [
        "TagResource",
        "UntagResource",
        "ListTagsOfResource",
        "DescribeTable",
        "UpdateTable",
        "DeleteTable",
        "BatchWriteItem",
        "TransactGetItems",
        "TransactWriteItems",
        "DescribeStream",
        "GetShardIterator",
        "SearchVectors",
    ] {
        assert_eq!(
            message(&refusal(op, op, FOREIGN, true, p)),
            long(op, FOREIGN),
            "{op}"
        );
        assert_eq!(message(&refusal(op, op, FOREIGN, false, p)), access, "{op}");
    }
    for op in [
        "GetItem",
        "PutItem",
        "UpdateItem",
        "DeleteItem",
        "Query",
        "Scan",
        "BatchGetItem",
    ] {
        assert_eq!(
            message(&refusal(op, op, FOREIGN, true, p)),
            long(op, FOREIGN),
            "{op}"
        );
        assert_eq!(message(&refusal(op, op, FOREIGN, false, p)), caller, "{op}");
    }
    for op in [
        "CreateTable",
        "DescribeTimeToLive",
        "UpdateTimeToLive",
        "DescribeContinuousBackups",
        "UpdateContinuousBackups",
        "CreateBackup",
        "ListBackups",
        "DescribeBackup",
        "DeleteBackup",
        "RestoreTableFromBackup",
        "ExportTableToPointInTime",
    ] {
        assert_eq!(message(&refusal(op, op, FOREIGN, true, p)), owner, "{op}");
        assert_eq!(message(&refusal(op, op, FOREIGN, false, p)), access, "{op}");
    }
    for known in [true, false] {
        let err = refusal(
            "RestoreTableToPointInTime",
            "RestoreTableToPointInTime",
            FOREIGN,
            known,
            p,
        );
        assert_eq!(message(&err), owner);
    }
    // A transaction item names its own action.
    assert_eq!(
        message(&refusal(
            "TransactWriteItems",
            "ConditionCheckItem",
            FOREIGN,
            true,
            p
        )),
        long("ConditionCheckItem", FOREIGN)
    );
}

/// The stream ARN of a `GetRecords` iterator in an account the catalog holds
/// takes the shape check of a `StreamArn`: another partition, service or
/// region is `Invalid ShardIterator`, where `GetShardIterator` answers
/// `Invalid StreamArn`, and the canonical spelling gets the denial. In an
/// account the catalog does not hold each is "Access is denied". The
/// service's answers in an account that exists need a second account and are
/// not measured.
#[test]
fn a_getrecords_stream_arn_takes_the_stream_arn_shape_check() {
    let p = "arn:aws:iam::444455556666:user/u";
    let stream = STREAM.replace("table/t/", "table/Tab/");
    let input = |arn: &str| json!({ "ShardIterator": format!("{arn}|1|garbage") });
    for arn in [
        stream.replace("us-east-1", "us-west-2"),
        stream.replace("arn:aws:", "arn:aws-cn:"),
        stream.replace(":dynamodb:", ":DYNAMODB:"),
    ] {
        let known = answer("GetRecords", &input(&arn), "GetRecords", &arn, true, p, R);
        assert_eq!(
            message(&known),
            ("ValidationException", "Invalid ShardIterator".to_owned()),
            "{arn}"
        );
        let unknown = answer("GetRecords", &input(&arn), "GetRecords", &arn, false, p, R);
        assert_eq!(
            message(&unknown),
            ("AccessDeniedException", "Access is denied".to_owned()),
            "{arn}"
        );
    }
    let known = answer(
        "GetRecords",
        &input(&stream),
        "GetRecords",
        &stream,
        true,
        p,
        R,
    );
    assert_eq!(
        message(&known),
        (
            "AccessDeniedException",
            resource_policy_denial(p, "GetRecords", &stream)
        )
    );
}

/// An account the catalog holds gets the ARN shape checks before the refusal;
/// one it does not hold is refused first (measured 2026-11-03 with an index
/// ARN in `ResourceArn`). A `StreamArn` that is not a stream ARN is refused
/// before either answer, in every account (measured 2026-11-05 with a table,
/// index and backup ARN), by the step `authorize_request` runs before this
/// refusal.
#[test]
fn shape_checks_come_first_only_for_a_known_account() {
    let p = "arn:aws:iam::444455556666:user/u";
    let access = ("AccessDeniedException", "Access is denied".to_owned());
    let invalid = ("ValidationException", "Invalid StreamArn".to_owned());
    // A table ARN where a stream ARN belongs is "Invalid StreamArn" whether or
    // not the catalog holds the account: the kind step does not read the
    // account, and the shape check for an account the catalog holds gives the
    // same answer.
    let input = json!({ "StreamArn": FOREIGN });
    for op in ["DescribeStream", "GetShardIterator"] {
        let kind = validate_stream_arn_kind(op, &input)
            .expect_err("a table ARN in StreamArn is not a stream ARN");
        assert_eq!(message(&kind), invalid, "{op}");
        let known = answer(op, &input, op, FOREIGN, true, p, R);
        assert_eq!(message(&known), invalid, "{op}");
    }
    let index = format!("{FOREIGN}/index/gsi1");
    let input = json!({ "ResourceArn": index });
    let unknown = answer(
        "ListTagsOfResource",
        &input,
        "ListTagsOfResource",
        &index,
        false,
        p,
        R,
    );
    assert_eq!(message(&unknown), access);
    let (code, msg) = message(&answer(
        "ListTagsOfResource",
        &input,
        "ListTagsOfResource",
        &index,
        true,
        p,
        R,
    ));
    assert_eq!(code, "ValidationException");
    assert!(msg.contains("only table or stream is accepted"), "{msg}");
    // A well-formed stream ARN passes the shape check and gets the denial.
    let input = json!({ "StreamArn": STREAM });
    let known = answer(
        "DescribeStream",
        &input,
        "DescribeStream",
        STREAM,
        true,
        p,
        R,
    );
    assert_eq!(
        message(&known).1,
        resource_policy_denial(p, "DescribeStream", STREAM)
    );
}

/// A stream ARN in another account with another partition, service or region,
/// an empty region included, passes the `StreamArn` kind step and gets the
/// cross-account answer: on `StreamArn`, "Invalid StreamArn" when the catalog
/// holds the account and "Access is denied" when it does not; on a tag
/// operation's `ResourceArn`, the denial naming the ARN as written and "Access
/// is denied" (measured 2026-11-05, the same for an admin and a no-policy
/// caller). The empty region in a tag `ResourceArn` of an account the catalog
/// holds is the one cell left out (see the module docs).
#[test]
fn a_respelled_stream_arn_in_another_account_is_answered_as_measured() {
    let p = "arn:aws:iam::444455556666:user/u";
    let access = ("AccessDeniedException", "Access is denied".to_owned());
    let invalid = ("ValidationException", "Invalid StreamArn".to_owned());
    let empty_region = STREAM.replace("us-east-1", "");
    let respelled = [
        STREAM.replace("arn:aws:", "arn:aws-cn:"),
        STREAM.replace("arn:aws:", "arn:aws-us-gov:"),
        STREAM.replace(":dynamodb:", ":DynamoDB:"),
        STREAM.replace(":dynamodb:", ":DYNAMODB:"),
        STREAM.replace(":dynamodb:", ":s3:"),
        STREAM.replace("us-east-1", "us-west-2"),
        STREAM.replace("us-east-1", "US-EAST-1"),
    ];
    for arn in respelled.iter().chain([&empty_region]) {
        let input = json!({ "StreamArn": arn });
        for op in ["DescribeStream", "GetShardIterator"] {
            assert!(validate_stream_arn_kind(op, &input).is_ok(), "{op} {arn}");
            assert_eq!(find(op, &input, A), other(op, arn), "{op} {arn}");
            let known = answer(op, &input, op, arn, true, p, R);
            assert_eq!(message(&known), invalid, "{op} {arn}");
            let unknown = answer(op, &input, op, arn, false, p, R);
            assert_eq!(message(&unknown), access, "{op} {arn}");
        }
    }
    for op in ["TagResource", "UntagResource", "ListTagsOfResource"] {
        for arn in &respelled {
            let input = json!({ "ResourceArn": arn });
            assert_eq!(find(op, &input, A), other(op, arn), "{op} {arn}");
            let known = answer(op, &input, op, arn, true, p, R);
            assert_eq!(
                message(&known).1,
                resource_policy_denial(p, op, arn),
                "{op} {arn}"
            );
            let unknown = answer(op, &input, op, arn, false, p, R);
            assert_eq!(message(&unknown), access, "{op} {arn}");
        }
        let input = json!({ "ResourceArn": empty_region });
        let unknown = answer(op, &input, op, &empty_region, false, p, R);
        assert_eq!(message(&unknown), access, "{op} {empty_region}");
    }
}

/// In an account the catalog holds, a tag fault is answered after the ARN
/// shape and before the policy denial; in one it does not hold the refusal
/// comes first (measured 2026-12-31, #1243).
#[test]
fn a_tag_fault_in_a_known_account_comes_after_the_shape_before_the_denial() {
    let p = "arn:aws:iam::444455556666:user/u";
    let bad = "arn:aws:dynamodb:us-east-1:111122223333:table/bad!name";
    let backup = "arn:aws:dynamodb:us-east-1:111122223333:table/t/backup/01-ab";
    let tag = |k: &str| json!({ "ResourceArn": bad, "Tags": [{ "Key": k, "Value": "v" }] });
    for (op, input) in [
        ("TagResource", tag("")),
        ("TagResource", tag("a!b")),
        (
            "UntagResource",
            json!({ "ResourceArn": bad, "TagKeys": [""] }),
        ),
    ] {
        let e = answer(op, &input, op, bad, true, p, R);
        assert!(
            matches!(&e, DynamoDbError::ValidationException(m) if m.starts_with("The Tag Key provided is invalid")),
            "{op} {e:?}"
        );
        let e = answer(op, &input, op, bad, false, p, R);
        assert_eq!(
            message(&e),
            ("AccessDeniedException", "Access is denied".to_owned())
        );
    }
    let input = json!({ "ResourceArn": backup, "Tags": [{ "Key": "a!b", "Value": "v" }] });
    let e = answer("TagResource", &input, "TagResource", backup, true, p, R);
    assert!(
        matches!(&e, DynamoDbError::ValidationException(m) if m.contains("not a DynamoDB resource arn"))
    );
    let ok = json!({ "ResourceArn": bad, "Tags": [{ "Key": "k", "Value": "v" }] });
    let e = answer("TagResource", &ok, "TagResource", bad, true, p, R);
    assert_eq!(message(&e).1, resource_policy_denial(p, "TagResource", bad));
}

/// The service writes the apostrophe in "owner's" as U+2019, and the mixed
/// account message as measured.
#[test]
fn messages_are_the_service_text() {
    assert_eq!(
        OWNER_ONLY,
        "This action is only supported by accounts that match the resource owner\u{2019}s account."
    );
    assert_eq!(
        MIXED_ACCOUNTS,
        "Invalid request! All tables in the request must be from a single account."
    );
    assert_eq!(
        resource_policy_denial("P", "GetItem", FOREIGN),
        format!(
            "User: P is not authorized to perform: dynamodb:GetItem on resource: {FOREIGN} \
             because no resource-based policy allows the dynamodb:GetItem action"
        )
    );
}

/// A role session is named by its STS ARN, as the service names it.
#[test]
fn principal_is_named_as_the_service_names_it() {
    let user = AuthIdentity::User {
        account_id: A.to_owned(),
        user_name: "u".to_owned(),
    };
    assert_eq!(principal_arn(&user), "arn:aws:iam::444455556666:user/u");
    let role = AuthIdentity::RoleSession {
        account_id: A.to_owned(),
        role_name: "r".to_owned(),
        session_name: "s".to_owned(),
        access_key_id: "ASIAIOSFODNN7EXAMPLE".to_owned(),
    };
    assert_eq!(
        principal_arn(&role),
        "arn:aws:sts::444455556666:assumed-role/r/s"
    );
}
