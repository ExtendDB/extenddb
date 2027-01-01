# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""A value of the wrong JSON type in a GetItem, PutItem, UpdateItem or
DeleteItem comes before the table name checks.

DynamoDB reads the body before it checks the TableName, so a string or a
number in place of a map or a string, at the top level or in an attribute
value, and a B text that does not decode get SerializationException. That
answer comes ahead of a TableName that is absent, null, of a bad length or
outside the pattern, ahead of a table ARN of another account and ahead of
an IAM denial. A null attribute value, an unknown or second type descriptor,
an enum value outside its set, an unknown member, a BOOL, NULL, Exists or
ConsistentRead text that reads as a boolean, and a B text without its =
padding beside a TableName that is a string are no type fault: the name check
answers them. Measured in us-east-1 on 24 Dec 2026, each request twice. Only
the error type is checked for a SerializationException, whose text is
ExtendDB's own (#1012).
"""

from __future__ import annotations

import os
import uuid

import boto3
import pytest
from botocore.config import Config as BotoConfig

from management_helpers import ManagementClient
from raw_signed_request import client_post

KEY = {"pk": {"S": "a"}}
OTHER_ACCOUNT = "arn:aws:dynamodb:us-east-1:111122223333:table/ttt"
SHORT = ("1 validation error detected: Value 'ab' at 'tableName' failed to satisfy "
         "constraint: Member must have length greater than or equal to 3")
NULL_NAME = ("1 validation error detected: Value null at 'tableName' failed to satisfy "
             "constraint: Member must not be null")

# The names the service refuses, and the member each operation reads as items.
NAMES = ["ab", "a" * 256, "", "a" * 1025, "a*b"]
VALUES = {"GetItem": "Key", "PutItem": "Item", "UpdateItem": "Key", "DeleteItem": "Key"}

TYPE_FAULTS = [
    ("PutItem", {"Item": "x"}),
    ("PutItem", {"Item": {"pk": "a"}}),
    ("PutItem", {"Item": {"pk": {"S": 5}}}),
    ("PutItem", {"Item": {"pk": {"B": "!!"}}}),
    ("PutItem", {"Item": KEY, "ConditionExpression": 5}),
    ("PutItem", {"Item": KEY, "ReturnValues": 5}),
    ("PutItem", {"Item": KEY, "ExpressionAttributeValues": "x"}),
    ("PutItem", {"Item": KEY, "Expected": "x"}),
    ("PutItem", {"Item": "x", "ReturnValues": "BOGUS"}),
    ("PutItem", {"Item": KEY, "ConditionExpression": "#a = :v",
                 "ExpressionAttributeNames": {"#a": 5},
                 "ExpressionAttributeValues": {":v": {"S": "x"}}}),
    ("GetItem", {"Key": "x"}),
    ("GetItem", {"Key": KEY, "ConsistentRead": "x"}),
    ("GetItem", {"Key": KEY, "ProjectionExpression": 5}),
    ("DeleteItem", {"Key": "x"}),
    ("DeleteItem", {"Key": {"pk": "a"}}),
    ("DeleteItem", {"Key": KEY, "ConditionExpression": 5}),
    ("UpdateItem", {"Key": "x"}),
    ("UpdateItem", {"Key": KEY, "UpdateExpression": 5}),
]

TYPE_FAULTS += [
    ("PutItem", {"Item": {"pk": {"BOOL": "x"}}}),
    ("PutItem", {"Item": {"pk": {"BOOL": "on"}}}),
    ("GetItem", {"Key": {"pk": {"NS": [5]}}}),
    ("UpdateItem", {"Key": {"pk": {"NS": [5]}}}),
    ("UpdateItem", {"Key": {"pk": "a"}, "ReturnValues": "BOGUS"}),
    ("DeleteItem", {"Key": {"pk": {"SS": ["a", 5]}}}),
    ("DeleteItem", {"Key": {"a": {"S": "x", "N": "1"}, "pk": {"S": 5}}}),
    ("DeleteItem", {"Key": KEY, "Expected": {"a": {"Exists": "x"}}}),
]

NO_TYPE_FAULT = [
    ("PutItem", {"Item": {"pk": {"B": "YQ"}}}),
    ("PutItem", {"Item": {"pk": {"X": "1"}}}),
    ("PutItem", {"Item": {"pk": {"S": "a", "N": "1"}}}),
    ("PutItem", {"Item": {"pk": {}}}),
    ("PutItem", {"Item": {"pk": None}}),
    ("PutItem", {"Item": KEY, "ExpressionAttributeNames": {"a": "b"}}),
    ("PutItem", {"Item": KEY, "ConditionalOperator": "XOR"}),
    ("PutItem", {"Item": KEY, "Bogus": 5}),
    ("PutItem", {"Item": {"pk": {"BOOL": "true"}}}),
    ("PutItem", {"Item": {"pk": {"BOOL": "yes"}}}),
    ("PutItem", {"Item": {"pk": {"M": {"a": {"BOOL": "true"}}}}}),
    ("PutItem", {"Item": {"pk": {"L": [{"BOOL": "TRUE"}]}}}),
    ("PutItem", {"Item": {"pk": {"NULL": "true"}}}),
    ("PutItem", {"Item": {"pk": {"M": {"a": {"NULL": "false"}}}}}),
    ("PutItem", {"Item": KEY, "Expected": {"a": {"Exists": "true"}}}),
    ("PutItem", {"Item": KEY, "Expected": {"a": {"Value": {"BOOL": "TRUE"}}}}),
    ("PutItem", {"Item": KEY, "Expected": {"a": None}}),
    ("PutItem", {"Item": KEY, "Expected": {"a": {"Value": {"X": "1"}}}}),
    ("GetItem", {"Key": {"pk": {"BOOL": "true"}}}),
    ("GetItem", {"Key": {"pk": None}}),
    ("GetItem", {"Key": KEY, "ConsistentRead": "true"}),
    ("GetItem", {"Key": KEY, "ExpressionAttributeValues": {":a": "x"}}),
    ("GetItem", {"Key": KEY, "Expected": {"a": "x"}}),
    ("UpdateItem", {"Key": KEY, "ExpressionAttributeValues": {":v": {"BOOL": "no"}}}),
    ("UpdateItem", {"Key": KEY, "ExpressionAttributeValues": {":v": {"X": "1"}}}),
    ("UpdateItem", {"Key": KEY, "ExpressionAttributeValues": {":v": None}}),
    ("UpdateItem", {"Key": KEY, "AttributeUpdates": {"a": None}}),
    ("UpdateItem", {"Key": KEY, "AttributeUpdates": {"a": {"Value": {"X": "1"}}}}),
    ("UpdateItem", {"Key": KEY, "AttributeUpdates": {"a": {"Value": {"BOOL": "true"}}}}),
    ("UpdateItem", {"Key": {"pk": {"X": "1"}}}),
    ("UpdateItem", {"Key": KEY, "Expected": {"a": {"Exists": "yes"}}}),
    ("DeleteItem", {"Key": {"pk": {}}}),
    ("DeleteItem", {"Key": {"pk": {"NULL": "true"}}}),
    ("DeleteItem", {"Key": KEY, "Expected": {"a": {"Exists": "TRUE"}}}),
    ("DeleteItem", {"Key": KEY, "Expected": {"a": None}}),
]


def kind(client, operation: str, body: dict) -> str:
    status, doc = client_post(client, operation, body)
    assert status == 400, doc
    return doc.get("__type", "").split("#")[-1]


@pytest.mark.parametrize("name", NAMES, ids=["ab", "256", "empty", "1025", "pattern"])
@pytest.mark.parametrize("operation,members", TYPE_FAULTS)
def test_a_type_fault_comes_before_a_refused_name(dynamodb_client, operation, members, name):
    body = {"TableName": name, **members}
    assert kind(dynamodb_client, operation, body) == "SerializationException"


@pytest.mark.parametrize("operation", list(VALUES))
@pytest.mark.parametrize("table_name", ["absent", None, OTHER_ACCOUNT])
def test_a_type_fault_comes_before_a_missing_name_and_another_account(
        dynamodb_client, operation, table_name):
    body = {VALUES[operation]: "x"}
    if table_name != "absent":
        body["TableName"] = table_name
    assert kind(dynamodb_client, operation, body) == "SerializationException"


@pytest.mark.parametrize("operation,members", NO_TYPE_FAULT)
def test_other_faults_leave_the_name_first(dynamodb_client, operation, members):
    status, doc = client_post(dynamodb_client, operation, {"TableName": "ab", **members})
    assert status == 400, doc
    assert doc["message"] == SHORT


@pytest.mark.parametrize("operation", list(VALUES))
@pytest.mark.parametrize("table_name", ["absent", None])
def test_a_missing_name_comes_before_the_rest_of_the_body(
        dynamodb_client, operation, table_name):
    body = {VALUES[operation]: KEY, "ConsistentRead": "true", "Bogus": 5}
    if table_name is None:
        body["TableName"] = None
    status, doc = client_post(dynamodb_client, operation, body)
    assert status == 400, doc
    assert doc["message"] == NULL_NAME


@pytest.mark.parametrize("operation", list(VALUES))
def test_a_b_text_without_padding_is_a_type_fault_beside_a_missing_name(
        dynamodb_client, operation):
    body = {VALUES[operation]: {"pk": {"B": "YQ"}}}
    assert kind(dynamodb_client, operation, body) == "SerializationException"


@pytest.fixture(scope="module")
def denied_client():
    """A user allowed only dynamodb:ListTables, in a new account."""
    endpoint = os.environ.get("EXTENDDB_TEST_ENDPOINT", "").strip()
    admin_user = os.environ.get("EXTENDDB_ADMIN_USER", "").strip()
    admin_pass = os.environ.get("EXTENDDB_ADMIN_PASSWORD", "").strip()
    if not endpoint or not admin_user or not admin_pass:
        pytest.fail("MISCONFIGURED: these tests require EXTENDDB_TEST_ENDPOINT, "
                    "EXTENDDB_ADMIN_USER and EXTENDDB_ADMIN_PASSWORD.")
    mgmt = ManagementClient(endpoint, admin_user, admin_pass)
    account = f"{uuid.uuid4().int % 10**12:012d}"
    assert mgmt.create_account(account, f"type-fault-{account}").status_code == 201
    user = f"u{uuid.uuid4().hex[:10]}"
    assert mgmt.create_user(account, user, "TestPass123!").status_code == 201
    policy = {"Version": "2012-10-17", "Statement": [
        {"Effect": "Allow", "Action": "dynamodb:ListTables", "Resource": "*"}]}
    assert mgmt.put_user_policy(account, user, "p", policy).status_code == 204
    resp = mgmt.create_access_key(account, user)
    assert resp.status_code == 201, resp.text
    creds = resp.json()
    yield boto3.client(
        "dynamodb", endpoint_url=endpoint, aws_access_key_id=creds["access_key_id"],
        aws_secret_access_key=creds["secret_access_key"],
        region_name=os.environ.get("AWS_DEFAULT_REGION", "us-east-1"),
        config=BotoConfig(retries={"max_attempts": 0}), verify=False)
    mgmt.delete_account(account)


@pytest.mark.parametrize("operation", ["PutItem", "UpdateItem", "DeleteItem"])
def test_a_type_fault_comes_before_an_iam_denial(denied_client, operation):
    clean = {"TableName": "ttt", VALUES[operation]: KEY}
    assert kind(denied_client, operation, clean) == "AccessDeniedException"
    for members in ({VALUES[operation]: "x"}, {VALUES[operation]: {"pk": {"BOOL": "x"}}}):
        body = {"TableName": "ttt", **members}
        assert kind(denied_client, operation, body) == "SerializationException", members


@pytest.mark.parametrize("operation", list(VALUES))
def test_another_account_is_refused_after_a_type_fault(dynamodb_client, operation):
    clean = {"TableName": OTHER_ACCOUNT, VALUES[operation]: KEY}
    assert kind(dynamodb_client, operation, clean) == "AccessDeniedException"


def test_a_boolean_text_in_consistent_read_leaves_the_pattern_first(dynamodb_client):
    status, doc = client_post(dynamodb_client, "GetItem",
                              {"TableName": "a*b", "Key": KEY, "ConsistentRead": "true"})
    assert status == 400, doc
    assert doc["message"] == (
        "1 validation error detected: Value 'a*b' at 'tableName' failed to satisfy "
        "constraint: Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+")


# Values that make DynamoDB read the body in its older form, and two it reads
# in the newer form (measured in us-east-1 on 31 Dec 2026, each request twice).
OLDER_FORM = [{"BOOL": "true"}, None, {"B": "Y=Q="}, {"BS": ["Y=Q="]}, {"M": {"x": None}}]
NEWER_FORM = [{"B": "YQ"}, {"BOOL": False}]
BOGUS = ("Value 'BOGUS' at 'returnValues' failed to satisfy constraint: Member must "
         "satisfy enum value set: [ALL_NEW, UPDATED_OLD, ALL_OLD, NONE, UPDATED_NEW]")


def quoted(name: str, constraint: str) -> str:
    return f"Value '{name}' at 'tableName' failed to satisfy constraint: Member must {constraint}"


def older_answer(operation: str, name: str) -> str:
    if name:
        return "1 validation error detected: " + quoted(name, "have length less than or equal to 1024")
    if operation == "GetItem":
        return ("2 validation errors detected: "
                + quoted("", "have length greater than or equal to 3") + "; "
                + quoted("", "satisfy regular expression pattern: [a-zA-Z0-9_.-]+"))
    return "1 validation error detected: " + quoted("", "have length greater than or equal to 1")


@pytest.mark.parametrize("name", ["", "a" * 1025], ids=["empty", "1025"])
@pytest.mark.parametrize("value", OLDER_FORM + NEWER_FORM)
@pytest.mark.parametrize("operation", list(VALUES))
def test_a_body_of_the_older_form_quotes_the_name(dynamodb_client, operation, value, name):
    body = {"TableName": name, VALUES[operation]: {"pk": {"S": "a"}, "b": value}}
    status, doc = client_post(dynamodb_client, operation, body)
    assert status == 400, doc
    if value in OLDER_FORM:
        assert doc["message"] == older_answer(operation, name)
    else:
        bound = "less than or equal to 1024" if name else "greater than or equal to 1"
        assert doc["message"] == ("1 validation error detected: Value at 'TableName' failed "
                                  f"to satisfy constraint: Member must have length {bound}")


@pytest.mark.parametrize("name", ["ab", "a*b", "a" * 1024, None], ids=["ab", "pattern", "1024", "absent"])
@pytest.mark.parametrize("operation", ["PutItem", "UpdateItem", "DeleteItem"])
def test_a_body_of_the_older_form_lists_an_enum_fault_first(dynamodb_client, operation, name):
    body = {VALUES[operation]: {"pk": {"S": "a"}, "b": {"BOOL": "true"}}, "ReturnValues": "BOGUS"}
    if name is not None:
        body["TableName"] = name
    status, doc = client_post(dynamodb_client, operation, body)
    assert status == 400, doc
    if name is not None:
        assert doc["message"] == "1 validation error detected: " + BOGUS
    elif operation == "UpdateItem":
        assert doc["message"] == f"2 validation errors detected: {NULL_NAME[29:]}; {BOGUS}"
    else:
        assert doc["message"] == f"2 validation errors detected: {BOGUS}; {NULL_NAME[29:]}"


# Members the service reads in the newer form (measured in us-east-1 on 31 Dec 2026,
# each request twice): a null Value, and Exists or AttributeValueList in an
# AttributeUpdates entry. The empty name gets the bare 'TableName' clause, and
# UpdateItem gives the pattern clause alone beside a bad ReturnValues.
NEWER_FORM_ENTRIES = [
    ("PutItem", "Expected", {"Value": None}),
    ("DeleteItem", "Expected", {"Value": None}),
    ("UpdateItem", "AttributeUpdates", {"Value": None}),
    ("UpdateItem", "AttributeUpdates", {"Exists": "true"}),
    ("UpdateItem", "AttributeUpdates", {"AttributeValueList": [{"BOOL": "true"}]}),
]
PATTERN = ("Value 'a*b' at 'tableName' failed to satisfy constraint: Member must satisfy "
           "regular expression pattern: [a-zA-Z0-9_.-]+")


@pytest.mark.parametrize("operation,member,entry", NEWER_FORM_ENTRIES)
def test_an_entry_the_service_reads_in_the_newer_form(dynamodb_client, operation, member, entry):
    body = {"TableName": "", VALUES[operation]: KEY, member: {"a": entry}}
    status, doc = client_post(dynamodb_client, operation, body)
    assert status == 400, doc
    assert doc["message"] == ("1 validation error detected: Value at 'TableName' failed to "
                              "satisfy constraint: Member must have length greater than or equal to 1")
    if operation != "UpdateItem":
        return
    body = {"TableName": "a*b", VALUES[operation]: KEY, member: {"a": entry}, "ReturnValues": "BOGUS"}
    status, doc = client_post(dynamodb_client, operation, body)
    assert status == 400, doc
    assert doc["message"] == "1 validation error detected: " + PATTERN


@pytest.mark.parametrize("operation", ["PutItem", "UpdateItem", "DeleteItem"])
def test_an_iam_denial_stays_ahead_of_the_older_form(denied_client, operation):
    body = {"TableName": "ttt", VALUES[operation]: {"pk": {"S": "a"}, "b": {"BOOL": "true"}},
            "ReturnValues": "BOGUS"}
    assert kind(denied_client, operation, body) == "AccessDeniedException"
