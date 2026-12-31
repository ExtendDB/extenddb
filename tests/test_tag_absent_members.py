# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""A tag key or value that is absent or null.

The service reads an absent or null ``Key`` or ``Value`` of a tag, and a null
entry of ``TagKeys``, as an invalid key or value named ``null``. It reports it
in the place of that key or value: tags in request order, the key of a tag
before its value, after the ARN account check and before a table segment
outside the pattern and the table lookup on TagResource and UntagResource, and
after a missing or bad TableName and before the rest of the
request on CreateTable. A member of the wrong JSON type anywhere in the body
is answered first, with SerializationException, and so is a null tag written
before the absent member. Every expected response in this file was measured
against DynamoDB in us-east-1 on 2026-12-24, each request twice, and the
malformed stream ARN rows and the stream clause lists on 2026-12-31.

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
    ("no-value-then-null-tag", [{"Key": "k"}, None], VALUE_NULL),
    ("repeated-key-then-no-value", [{"Key": "m0", "Value": "v"}, {"Key": "m0", "Value": "v"}, {"Key": "k"}],
     "Duplicate Tag Keys provided as input: Duplicate Tag Key found m0"),
    ("no-value-after-a-first-key", [{"Key": "m0"}, {"Key": "m0", "Value": "v"}], VALUE_NULL),
]

# On a stream ARN each absent or null member is one clause: tags by position,
# null tags counted, the value before the key, the first 10 listed.
STREAM_CASES = [
    ("no-value", [{"Key": "k"}], ["1.member.value"]),
    ("no-key", [{"Value": "v"}], ["1.member.key"]),
    ("second-null-value", [{"Key": "a", "Value": "v"}, {"Key": "k", "Value": None}], ["2.member.value"]),
    ("empty-tag", [{}], ["1.member.value", "1.member.key"]),
    ("two-empty-tags", [{}, {}], ["1.member.value", "1.member.key", "2.member.value", "2.member.key"]),
    ("no-value-then-no-key", [{"Value": "v"}, {"Key": "k"}], ["1.member.key", "2.member.value"]),
    ("null-tag-first", [None, {"Key": "k"}], ["2.member.value"]),
    ("null-tag-between", [{"Key": "k"}, None, {"Value": "v"}], ["1.member.value", "3.member.key"]),
    ("twelve-empty-tags", [{}] * 12, [f"{i}.member.{m}" for i in range(1, 6) for m in ("value", "key")]),
    ("repeated-key-then-no-value", [{"Key": "m0", "Value": "v"}, {"Key": "m0", "Value": "v"}, {"Key": "k"}],
     ["3.member.value"]),
]


def not_null(members: list[str]) -> str:
    clauses = "; ".join(
        f"Value null at 'tags.{m}' failed to satisfy constraint: Member must not be null" for m in members)
    count = f"{len(members)} validation error{'' if len(members) == 1 else 's'} detected"
    return f"{count}: {clauses}"


# A tag written as an array is not a tag: SerializationException.
ARRAY_TAGS = [
    ("array-null-value", [["k", None]]),
    ("array-null-key", [[None, "v"]]),
    ("array-after-an-object", [{"Key": "k"}, ["k2", "v"]]),
]


class TestTagResource:
    @pytest.mark.parametrize("tags", [c[1] for c in ARRAY_TAGS], ids=[c[0] for c in ARRAY_TAGS])
    def test_a_tag_written_as_an_array(self, dynamodb_client, tag_table, tags):
        got = refusal(*client_post(dynamodb_client, "TagResource", {"ResourceArn": tag_table, "Tags": tags}))
        assert got[:2] == (400, "SerializationException"), got

    @pytest.mark.parametrize("tags,members", [c[1:] for c in STREAM_CASES], ids=[c[0] for c in STREAM_CASES])
    def test_on_a_stream_arn(self, dynamodb_client, tag_table, tags, members):
        stream = f"{tag_table}/stream/2020-01-01T00:00:00.000"
        got = refusal(*client_post(dynamodb_client, "TagResource", {"ResourceArn": stream, "Tags": tags}))
        assert got == validation(not_null(members))

    @pytest.mark.parametrize("field,value", [(1, "aws-cn"), (2, "s3"), (3, "us-west-2")],
                             ids=["aws-cn", "s3-vendor", "other-region"])
    @pytest.mark.parametrize("tags,members", [([{"Key": "k"}], ["1.member.value"]),
                                              ([{}], ["1.member.value", "1.member.key"])],
                             ids=["no-value", "empty-tag"])
    def test_on_an_own_stream_arn_out_of_scope(self, dynamodb_client, tag_table, field, value, tags, members):
        parts = f"{tag_table}/stream/2020-01-01T00:00:00.000".split(":")
        parts[field] = value
        got = refusal(*client_post(dynamodb_client, "TagResource", {"ResourceArn": ":".join(parts), "Tags": tags}))
        assert got == validation(not_null(members))

    @pytest.mark.parametrize("stream", ["{t}/stream/2026\u0000", "{p}a!b/stream/2026-01-01T00:00:00.000"],
                             ids=["nul-label", "bad-table-segment"])
    def test_on_a_malformed_stream_arn(self, dynamodb_client, tag_table, stream):
        arn = stream.format(t=tag_table, p=tag_table.split("table/")[0] + "table/")
        got = refusal(*client_post(dynamodb_client, "TagResource", {"ResourceArn": arn, "Tags": [{"Key": "k"}]}))
        assert got == validation(
            "1 validation error detected: Value null at 'tags.1.member.value' failed to satisfy constraint: "
            "Member must not be null")

    def test_untag_on_a_stream_arn_keeps_the_key_text(self, dynamodb_client, tag_table):
        stream = f"{tag_table}/stream/2020-01-01T00:00:00.000"
        got = refusal(*client_post(dynamodb_client, "UntagResource", {"ResourceArn": stream, "TagKeys": [None]}))
        assert got == validation(KEY_NULL)

    @pytest.mark.parametrize("tags,expected", [c[1:] for c in TAG_CASES], ids=[c[0] for c in TAG_CASES])
    def test_refused_in_its_place(self, dynamodb_client, tag_table, tags, expected):
        got = refusal(*client_post(dynamodb_client, "TagResource", {"ResourceArn": tag_table, "Tags": tags}))
        assert got == validation(expected)
        assert dynamodb_client.list_tags_of_resource(ResourceArn=tag_table)["Tags"] == []

    @pytest.mark.parametrize(
        "operation,members",
        [
            ("TagResource", {"Tags": [{"Value": "v"}]}),
            ("TagResource", {"Tags": [{"Key": "k", "Value": None}]}),
            ("UntagResource", {"TagKeys": [None]}),
        ],
        ids=["no-key", "null-value", "null-untag-key"],
    )
    def test_after_an_empty_arn(self, dynamodb_client, operation, members):
        got = refusal(*client_post(dynamodb_client, operation, {"ResourceArn": "", **members}))
        assert got == validation("One or more parameter values were invalid: ARNs must start with 'arn:': ")

    @pytest.mark.parametrize(
        "operation,members",
        [
            ("TagResource", {"Tags": [{"Key": "k"}, {"Key": 5, "Value": "v"}]}),
            ("UntagResource", {"TagKeys": [None, 7]}),
        ],
        ids=["tag-key-number", "untag-key-number"],
    )
    def test_after_a_member_of_the_wrong_type(self, dynamodb_client, tag_table, operation, members):
        status, answer = client_post(dynamodb_client, operation, {"ResourceArn": tag_table, **members})
        assert refusal(status, answer)[:2] == (400, "SerializationException"), answer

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

    @pytest.mark.parametrize(
        "operation,members",
        [
            ("TagResource", {"Tags": [{"Value": "v"}]}),
            ("UntagResource", {"TagKeys": [None]}),
        ],
        ids=["no-key", "null-untag-key"],
    )
    def test_another_account_with_a_table_segment_outside_the_pattern(self, dynamodb_client, tag_table, operation,
                                                                      members):
        fields = (tag_table.rsplit("/", 1)[0] + "/bad name!").split(":")
        fields[4] = "123456789012" if fields[4] != "123456789012" else "222233334444"
        got = refusal(*client_post(dynamodb_client, operation, {"ResourceArn": ":".join(fields), **members}))
        assert got == (400, "AccessDeniedException", "Access is denied")


UNTAG_CASES = [
    ("null-key", [None], KEY_NULL),
    ("key-then-null", ["ok", None], KEY_NULL),
    ("bad-key-then-null", ["k!", None], "The Tag Key provided is invalid, Key: k!"),
    ("repeated-key-then-null", ["a", "a", None], "Duplicate Tag Keys provided as input: Duplicate Tag Key found, Key: a"),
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
    ("no-value-then-null-tag", {"Tags": [{"Key": "k"}, None]}, VALUE_NULL),
]


@pytest.mark.parametrize("members,expected", [c[1:] for c in CREATE_CASES], ids=[c[0] for c in CREATE_CASES])
def test_create_table(dynamodb_client, members, expected):
    assert create_table_refusal(dynamodb_client, {"TableName": "", **DEFINITION, **members}) == validation(expected)


# A member of the wrong JSON type written after the tags is answered first,
# with SerializationException; its text differs from the service's (#1012).
TYPE_FAULTS_AFTER_TAGS = [
    ("key-schema-string", {"KeySchema": "x"}),
    ("billing-mode-number", {"BillingMode": 5}),
    ("attribute-definitions-number", {"AttributeDefinitions": 7}),
    ("table-class-number", {"TableClass": 5}),
    ("warm-throughput-string", {"WarmThroughput": "x"}),
    ("gsi-string", {"GlobalSecondaryIndexes": "x"}),
    ("sse-enabled-number", {"SSESpecification": {"Enabled": 5}}),
    ("key-name-number", {"KeySchema": [{"AttributeName": 5, "KeyType": "HASH"}]}),
    ("sse-specification-number", {"SSESpecification": 5}),
    ("sse-specification-string", {"SSESpecification": "x"}),
    ("sse-specification-array", {"SSESpecification": []}),
    ("sse-specification-bool", {"SSESpecification": True}),
    ("sse-type-number", {"SSESpecification": {"Enabled": True, "SSEType": 5}}),
    ("kms-key-number", {"SSESpecification": {"Enabled": True, "KMSMasterKeyId": 5}}),
    ("resource-policy-number", {"ResourcePolicy": 5}),
    ("resource-policy-array", {"ResourcePolicy": []}),
    ("resource-policy-object", {"ResourcePolicy": {}}),
    ("resource-policy-bool", {"ResourcePolicy": True}),
    ("global-table-source-arn-number", {"GlobalTableSourceArn": 5}),
    ("billing-mode-object", {"BillingMode": {}}),
    ("table-throughput-mode-object", {"TableThroughputMode": {}}),
    ("provisioned-throughput-array", {"ProvisionedThroughput": []}),
    ("stream-specification-array", {"StreamSpecification": []}),
    ("on-demand-throughput-array", {"OnDemandThroughput": []}),
    ("warm-throughput-array", {"WarmThroughput": []}),
    ("gsi-on-demand-throughput-string",
     {"GlobalSecondaryIndexes": [{"IndexName": "i", "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
                                  "Projection": {"ProjectionType": "ALL"}, "OnDemandThroughput": "x"}]}),
]


@pytest.mark.parametrize("tags", [NO_VALUE, [{"Value": "v"}]], ids=["no-value", "no-key"])
@pytest.mark.parametrize("fault", [c[1] for c in TYPE_FAULTS_AFTER_TAGS], ids=[c[0] for c in TYPE_FAULTS_AFTER_TAGS])
def test_create_table_after_a_member_of_the_wrong_type(dynamodb_client, tags, fault):
    got = create_table_refusal(dynamodb_client, {"TableName": "", "Tags": tags, **DEFINITION, **fault})
    assert got[:2] == (400, "SerializationException"), got


def test_create_table_without_a_name_after_a_member_of_the_wrong_type(dynamodb_client):
    got = create_table_refusal(dynamodb_client, {"TableName": None, "Tags": NO_VALUE, **DEFINITION, "KeySchema": "x"})
    assert got[:2] == (400, "SerializationException"), got


def create_table_refusal(client, body: dict) -> tuple[int, str, str]:
    """The answer to a CreateTable of ``body`` in its member order. An empty
    TableName takes a new name and None leaves a member out. The test fails
    if the request leaves a table, and a table it leaves is deleted."""
    name = f"extenddb-test-{uuid.uuid4().hex[:12]}"
    body = {k: (name if k == "TableName" and v == "" else v) for k, v in body.items() if v is not None}
    try:
        got = refusal(*client_post(client, "CreateTable", body))
        status, answer = client_post(client, "DescribeTable", {"TableName": name})
        assert refusal(status, answer)[1] == "ResourceNotFoundException", answer
        return got
    finally:
        status, _ = client_post(client, "DescribeTable", {"TableName": name})
        if status == 200:
            wait_for_active(client, name)
            client.delete_table(TableName=name)
