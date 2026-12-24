# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""A tag key or value that is absent or null.

The service reads an absent or null ``Key`` or ``Value`` of a tag, and a null
entry of ``TagKeys``, as an invalid key or value named ``null``. It reports it
in the place of that key or value: tags in request order, the key of a tag
before its value, after the ARN account check and before a table segment
outside the pattern and the table lookup on TagResource and UntagResource, and
after a missing or bad TableName and before the rest of the
request on CreateTable. Every expected response in this file was measured
against DynamoDB in us-east-1 on 2026-12-24, each request twice.

The bodies are sent as written, since a client library leaves out a null
member.

REQ-TEST-001
"""

from __future__ import annotations

import uuid

import pytest

from conftest import scoped_table, wait_for_active
from raw_signed_request import client_post

KEY_NULL = "The Tag Key provided is invalid, Key: null"
VALUE_NULL = "The Tag Value provided is invalid, Value: null"
DEFINITION = {
    "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
    "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
    "BillingMode": "PAY_PER_REQUEST",
}


def refusal(status: int, answer: dict) -> tuple[int, str, str]:
    return status, answer.get("__type", "").split("#")[-1], answer.get("message", answer.get("Message", ""))


def validation(message: str) -> tuple[int, str, str]:
    return 400, "ValidationException", message


@pytest.fixture(scope="module")
def tag_table(dynamodb_client):
    with scoped_table(dynamodb_client) as name:
        yield dynamodb_client.describe_table(TableName=name)["Table"]["TableArn"]


TAG_CASES = [
    ("no-key", [{"Value": "v"}], KEY_NULL),
    ("null-key", [{"Key": None, "Value": "v"}], KEY_NULL),
    ("empty-tag", [{}], KEY_NULL),
    ("no-value", [{"Key": "k"}], VALUE_NULL),
    ("null-value", [{"Key": "k", "Value": None}], VALUE_NULL),
    ("no-key-bad-value", [{"Value": "v!"}], KEY_NULL),
    ("bad-key-null-value", [{"Key": "k!", "Value": None}], "The Tag Key provided is invalid, Key: k!"),
    ("prefix-no-value", [{"Key": "aws:x"}], "Tag Key cannot be prefixed with aws:, Key: aws:x"),
    ("long-key-no-value", [{"Key": "a" * 129}], "The Tag Key provided is invalid, Key: " + "a" * 129),
    ("bad-value-then-no-key", [{"Key": "ok", "Value": "v!"}, {"Value": "v"}],
     "The Tag Value provided is invalid, Value: v!"),
    ("no-key-then-bad-key", [{"Value": "v"}, {"Key": "k!", "Value": "v"}], KEY_NULL),
    ("no-value-then-bad-key", [{"Key": "a"}, {"Key": "k!", "Value": "v"}], VALUE_NULL),
    ("bad-key-then-no-value", [{"Key": "k!", "Value": "v"}, {"Key": "a"}],
     "The Tag Key provided is invalid, Key: k!"),
    ("two-no-value", [{"Key": "a"}, {"Key": "b"}], VALUE_NULL),
    ("empty-then-no-value", [{}, {"Key": "b"}], KEY_NULL),
    ("repeated-key-no-value", [{"Key": "a", "Value": "v"}, {"Key": "a"}], VALUE_NULL),
    ("long-s-prefix-no-value", [{"Key": "aw\u017f:x"}], VALUE_NULL),
    ("51-tags-last-no-value", [{"Key": f"m{i}", "Value": "v"} for i in range(50)] + [{"Key": "m50"}], VALUE_NULL),
]


class TestTagResource:
    @pytest.mark.parametrize("tags,expected", [c[1:] for c in TAG_CASES], ids=[c[0] for c in TAG_CASES])
    def test_refused_in_its_place(self, dynamodb_client, tag_table, tags, expected):
        got = refusal(*client_post(dynamodb_client, "TagResource", {"ResourceArn": tag_table, "Tags": tags}))
        assert got == validation(expected)

    def test_before_the_table_lookup(self, dynamodb_client, tag_table):
        absent = tag_table.replace(":table/", f":table/absent-{uuid.uuid4().hex[:8]}-")
        got = refusal(*client_post(dynamodb_client, "TagResource", {"ResourceArn": absent, "Tags": [{"Value": "v"}]}))
        assert got == validation(KEY_NULL)

    def test_after_the_account_check(self, dynamodb_client, tag_table):
        fields = tag_table.split(":")
        fields[4] = "123456789012" if fields[4] != "123456789012" else "222233334444"
        got = refusal(*client_post(dynamodb_client, "TagResource",
                                   {"ResourceArn": ":".join(fields), "Tags": [{"Value": "v"}]}))
        assert got == (400, "AccessDeniedException", "Access is denied")

    @pytest.mark.parametrize(
        "operation,members,expected",
        [
            ("TagResource", {"Tags": [{"Value": "v"}]}, KEY_NULL),
            ("TagResource", {"Tags": [{"Key": "k", "Value": None}]}, VALUE_NULL),
            ("UntagResource", {"TagKeys": [None]}, KEY_NULL),
        ],
        ids=["no-key", "null-value", "null-untag-key"],
    )
    def test_before_a_table_segment_outside_the_pattern(self, dynamodb_client, tag_table, operation, members,
                                                        expected):
        bad = tag_table.rsplit("/", 1)[0] + "/bad name!"
        got = refusal(*client_post(dynamodb_client, operation, {"ResourceArn": bad, **members}))
        assert got == validation(expected)

    def test_no_tag_is_written(self, dynamodb_client, tag_table):
        assert dynamodb_client.list_tags_of_resource(ResourceArn=tag_table)["Tags"] == []


UNTAG_CASES = [
    ("null-key", [None], KEY_NULL),
    ("key-then-null", ["ok", None], KEY_NULL),
    ("bad-key-then-null", ["k!", None], "The Tag Key provided is invalid, Key: k!"),
]


@pytest.mark.parametrize("keys,expected", [c[1:] for c in UNTAG_CASES], ids=[c[0] for c in UNTAG_CASES])
def test_untag_resource_null_key(dynamodb_client, tag_table, keys, expected):
    got = refusal(*client_post(dynamodb_client, "UntagResource", {"ResourceArn": tag_table, "TagKeys": keys}))
    assert got == validation(expected)


NO_VALUE = [{"Key": "k"}]
CREATE_CASES = [
    ("no-value", {"Tags": NO_VALUE}, VALUE_NULL),
    ("no-key", {"Tags": [{"Value": "v"}]}, KEY_NULL),
    ("null-key", {"Tags": [{"Key": None, "Value": "v"}]}, KEY_NULL),
    ("null-value", {"Tags": [{"Key": "k", "Value": None}]}, VALUE_NULL),
    ("before-a-missing-key-schema", {"Tags": NO_VALUE, "KeySchema": None}, VALUE_NULL),
    ("before-provisioned-without-throughput", {"Tags": NO_VALUE, "BillingMode": "PROVISIONED"}, VALUE_NULL),
    ("before-a-bad-billing-mode", {"Tags": NO_VALUE, "BillingMode": "BAD"}, VALUE_NULL),
    ("before-an-undefined-key", {"Tags": NO_VALUE, "KeySchema": [{"AttributeName": "zz", "KeyType": "HASH"}]},
     VALUE_NULL),
    ("before-a-bad-table-class", {"Tags": NO_VALUE, "TableClass": "BAD"}, VALUE_NULL),
    ("bad-key-then-no-value", {"Tags": [{"Key": "k!", "Value": "v"}, {"Key": "a"}], "KeySchema": None},
     "The Tag Key provided is invalid, Key: k!"),
    ("no-value-then-bad-key", {"Tags": [{"Key": "a"}, {"Key": "k!", "Value": "v"}], "KeySchema": None},
     VALUE_NULL),
    ("prefix-no-value", {"Tags": [{"Key": "aws:x"}], "KeySchema": None},
     "Tag Key cannot be prefixed with aws:, Key: aws:x"),
    ("after-a-short-table-name", {"Tags": NO_VALUE, "TableName": "ab"},
     "1 validation error detected: Value 'ab' at 'tableName' failed to satisfy constraint: "
     "Member must have length greater than or equal to 3"),
    ("after-a-missing-table-name", {"Tags": NO_VALUE, "TableName": None},
     "The parameter 'TableName' is required but was not present in the request"),
]


@pytest.mark.parametrize("members,expected", [c[1:] for c in CREATE_CASES], ids=[c[0] for c in CREATE_CASES])
def test_create_table(dynamodb_client, members, expected):
    name = f"extenddb-test-{uuid.uuid4().hex[:12]}"
    body = {"TableName": name, **DEFINITION, **members}
    body = {k: v for k, v in body.items() if v is not None}
    try:
        got = refusal(*client_post(dynamodb_client, "CreateTable", body))
        assert got == validation(expected)
        status, answer = client_post(dynamodb_client, "DescribeTable", {"TableName": name})
        assert refusal(status, answer)[1] == "ResourceNotFoundException", answer
    finally:
        status, _ = client_post(dynamodb_client, "DescribeTable", {"TableName": name})
        if status == 200:
            wait_for_active(dynamodb_client, name)
            dynamodb_client.delete_table(TableName=name)
