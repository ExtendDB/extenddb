# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""A tag key named twice in one TagResource, UntagResource or CreateTable request.

The service refuses the request with ValidationException and stores nothing.
It walks the list in request order and checks each tag's key, then its value,
then whether an earlier entry has the same key, compared with case. So a fault
in an entry before the repeat is reported first, and the repeat is reported
ahead of any fault after it. The repeat comes after the ARN prefix, resource
kind and account checks, and ahead of the ARN region, the table lookup, a key
that reads ``aws:`` once U+017F is read as ``s``, and every CreateTable check
after the table name. Every expected response in this file was measured
against DynamoDB in us-east-1 on 2026-12-24, each request twice, and the
rows with a tag written as an array on 2026-12-31.

REQ-TEST-001
"""

from __future__ import annotations

import time
import uuid

import pytest
from botocore.exceptions import ClientError

from conftest import scoped_table
from raw_signed_request import client_post
from test_tag_validation import assert_create_table_refused, assert_error, assert_validation


def tags(*pairs: tuple[str, str]) -> list[dict]:
    return [{"Key": k, "Value": v} for k, v in pairs]


def tag_dup(key: str) -> str:
    return f"Duplicate Tag Keys provided as input: Duplicate Tag Key found {key}"


def untag_dup(key: str) -> str:
    return f"Duplicate Tag Keys provided as input: Duplicate Tag Key found, Key: {key}"


BAD_KEY = "The Tag Key provided is invalid, Key: k!"
PREFIX = "Tag Key cannot be prefixed with aws:, Key: aws:x"
DUP = tags(("d", "1"), ("d", "2"))
LONG_S = "aw\u017f:x"
KEPT = {"keep": "1"}
REPEAT_IN_51 = tags(*[(f"k{i}", f"v{i}") for i in range(50)]) + tags(("k0", "v0"))

TAG_ROWS = [
    ("one-key", DUP, tag_dup("d")),
    ("stored-key", tags(("keep", "2"), ("keep", "3")), tag_dup("keep")),
    ("two-keys", tags(("owner", "p"), ("env", "a"), ("owner", "s"), ("env", "b")), tag_dup("owner")),
    ("apart", tags(("env", "a"), ("owner", "p"), ("env", "b")), tag_dup("env")),
    ("same-value", tags(("env", "prod"), ("env", "prod")), tag_dup("env")),
    ("then-bad-key", DUP + tags(("k!", "x")), tag_dup("d")),
    ("after-bad-key", tags(("k!", "x")) + DUP, BAD_KEY),
    ("repeat-with-bad-value", tags(("d", "1"), ("d", "v!")), "The Tag Value provided is invalid, Value: v!"),
    ("then-bad-value", DUP + tags(("e", "v!")), tag_dup("d")),
    ("then-prefix", DUP + tags(("aws:x", "1")), tag_dup("d")),
    ("after-prefix", tags(("aws:x", "1")) + DUP, PREFIX),
    ("prefixed-key-twice", tags(("aws:x", "1"), ("aws:x", "2")), PREFIX),
    ("then-long-s", DUP + tags((LONG_S, "1")), tag_dup("d")),
    ("after-long-s", tags((LONG_S, "1")) + DUP, tag_dup("d")),
    ("in-51-entries", REPEAT_IN_51, tag_dup("k0")),
    ("over-length-key-twice", tags(("k" * 129, "a"), ("k" * 129, "b")), "The Tag Key provided is invalid, Key: " + "k" * 129),
    ("empty-key-twice", tags(("", "a"), ("", "b")), "The Tag Key provided is invalid, Key: "),
]

UNTAG_ROWS = [
    ("one-key", ["d", "d"], untag_dup("d")),
    ("stored-key", ["keep", "keep"], untag_dup("keep")),
    ("two-keys", ["a", "b", "a", "b"], untag_dup("a")),
    ("second-first", ["b", "a", "a", "b"], untag_dup("a")),
    ("then-bad-key", ["d", "d", "k!"], untag_dup("d")),
    ("after-bad-key", ["k!", "d", "d"], BAD_KEY),
    ("then-prefix", ["d", "d", "aws:x"], untag_dup("d")),
    ("after-prefix", ["aws:x", "d", "d"], PREFIX),
    ("long-s-twice", [LONG_S, LONG_S], untag_dup(LONG_S)),
    ("empty-key-twice", ["", ""], "The Tag Key provided is invalid, Key: "),
]

# Each CreateTable definition fault the repeat is reported ahead of.
CREATE_ROWS = [
    ("alone", {}),
    ("undefined-key-attribute", {"KeySchema": [{"AttributeName": "zz", "KeyType": "HASH"}]}),
    ("provisioned-without-throughput", {"BillingMode": "PROVISIONED"}),
    ("billing-mode-outside-its-set", {"BillingMode": "XX"}),
    ("table-class-outside-its-set", {"TableClass": "XX"}),
    ("no-key-schema", {"KeySchema": None}),
    ("sse-type-without-kms", {"SSESpecification": {"Enabled": True, "SSEType": "AES256"}}),
]

CREATE_TAG_ROWS = [
    ("two-keys", tags(("owner", "p"), ("env", "a"), ("owner", "s"), ("env", "b")), tag_dup("owner")),
    ("then-bad-key", DUP + tags(("k!", "x")), tag_dup("d")),
    ("after-bad-key", tags(("k!", "x")) + DUP, BAD_KEY),
    ("then-prefix", DUP + tags(("aws:x", "1")), tag_dup("d")),
    ("after-prefix", tags(("aws:x", "1")) + DUP, PREFIX),
    ("then-long-s", DUP + tags((LONG_S, "1")), tag_dup("d")),
    ("in-51-entries", REPEAT_IN_51, tag_dup("k0")),
]


@pytest.fixture(scope="module")
def dup_table(dynamodb_client):
    """A table with a stream and the one tag KEPT, which every refused
    request must leave as it is. The service applies a tag after TagResource
    returns, so the fixture polls until it is listed."""
    name = f"oracle-1238-wire-{uuid.uuid4().hex[:8]}"
    stream = {"StreamEnabled": True, "StreamViewType": "KEYS_ONLY"}
    with scoped_table(dynamodb_client, TableName=name, StreamSpecification=stream) as name:
        table = dynamodb_client.describe_table(TableName=name)["Table"]
        arn = table["TableArn"]
        dynamodb_client.tag_resource(ResourceArn=arn, Tags=tags(*KEPT.items()))
        deadline = time.monotonic() + 60
        while stored(dynamodb_client, arn) != KEPT and time.monotonic() < deadline:
            time.sleep(1)
        assert stored(dynamodb_client, arn) == KEPT
        yield {"name": name, "arn": arn, "stream": table["LatestStreamArn"]}


def stored(client, arn: str) -> dict[str, str]:
    return {t["Key"]: t["Value"] for t in client.list_tags_of_resource(ResourceArn=arn).get("Tags", [])}


@pytest.mark.parametrize(("tag_list", "expected"), [r[1:] for r in TAG_ROWS], ids=[r[0] for r in TAG_ROWS])
def test_tag_resource_refuses_a_repeated_key(dynamodb_client_no_validation, dup_table, tag_list, expected):
    client = dynamodb_client_no_validation
    assert_validation(lambda: client.tag_resource(ResourceArn=dup_table["arn"], Tags=tag_list), expected)
    assert stored(client, dup_table["arn"]) == KEPT


@pytest.mark.parametrize(("keys", "expected"), [r[1:] for r in UNTAG_ROWS], ids=[r[0] for r in UNTAG_ROWS])
def test_untag_resource_refuses_a_repeated_key(dynamodb_client_no_validation, dup_table, keys, expected):
    client = dynamodb_client_no_validation
    assert_validation(lambda: client.untag_resource(ResourceArn=dup_table["arn"], TagKeys=keys), expected)
    assert stored(client, dup_table["arn"]) == KEPT


def arn_with_field(arn: str, index: int, value: str) -> str:
    fields = arn.split(":", 5)
    fields[index] = value
    return ":".join(fields)


# The server's ARN gate checks the tags of a table segment outside the name
# pattern before it answers that segment, and the stream rows go through the
# stream lookup.
REPEAT_FIRST_ARNS = [
    ("absent-table", lambda t: t["arn"].rsplit("/", 1)[0] + "/oracle-1238-absent"),
    ("other-region", lambda t: arn_with_field(t["arn"], 3, "us-west-2" if t["arn"].split(":")[3] != "us-west-2" else "us-east-1")),
    ("short-table-segment", lambda t: t["arn"].rsplit("/", 1)[0] + "/ab"),
    ("bad-character-table-segment", lambda t: t["arn"].rsplit("/", 1)[0] + "/a!b"),
    ("latest-stream", lambda t: t["stream"]),
    ("absent-stream", lambda t: t["arn"] + "/stream/2020-01-01T00:00:00.000"),
]


@pytest.mark.parametrize("build", [r[1] for r in REPEAT_FIRST_ARNS], ids=[r[0] for r in REPEAT_FIRST_ARNS])
def test_the_repeat_comes_before_these_arn_checks(dynamodb_client_no_validation, dup_table, build):
    client = dynamodb_client_no_validation
    arn = build(dup_table)
    assert_validation(lambda: client.tag_resource(ResourceArn=arn, Tags=DUP), tag_dup("d"))
    assert_validation(lambda: client.untag_resource(ResourceArn=arn, TagKeys=["d", "d"]), untag_dup("d"))


@pytest.mark.parametrize(
    ("build", "code", "message"),
    [
        (lambda arn: arn_with_field(arn, 4, "111122223333"), "AccessDeniedException", lambda arn: "Access is denied"),
        (
            lambda arn: arn.replace(":table/", ":tablex/"),
            "ValidationException",
            lambda arn: f"One or more parameter values were invalid: Provided Arn is not a DynamoDB resource arn: {arn}",
        ),
    ],
    ids=["other-account", "not-a-table-arn"],
)
def test_these_arn_checks_come_before_the_repeat(dynamodb_client_no_validation, dup_table, build, code, message):
    client = dynamodb_client_no_validation
    arn = build(dup_table["arn"])
    assert_error(lambda: client.tag_resource(ResourceArn=arn, Tags=DUP), code, message(arn))
    assert_error(lambda: client.untag_resource(ResourceArn=arn, TagKeys=["d", "d"]), code, message(arn))


def test_keys_that_differ_in_case_or_space_are_distinct(dynamodb_client_no_validation):
    """The service applies tags after TagResource returns and refuses a
    DeleteTable while it does, so this test polls and uses its own table."""
    client = dynamodb_client_no_validation
    want = {"d": "1", "D": "2", "d ": "3"}
    with scoped_table(client, TableName=f"oracle-1238-case-{uuid.uuid4().hex[:8]}") as name:
        arn = client.describe_table(TableName=name)["Table"]["TableArn"]
        client.tag_resource(ResourceArn=arn, Tags=tags(*want.items()))
        deadline = time.monotonic() + 60
        while stored(client, arn) != want and time.monotonic() < deadline:
            time.sleep(1)
        assert stored(client, arn) == want
        while time.monotonic() < deadline + 60:
            try:
                client.delete_table(TableName=name)
                client.get_waiter("table_not_exists").wait(TableName=name)
                break
            except ClientError as e:
                if e.response["Error"]["Code"] != "ResourceInUseException":
                    raise
                time.sleep(2)


@pytest.mark.parametrize("definition", [r[1] for r in CREATE_ROWS], ids=[r[0] for r in CREATE_ROWS])
def test_create_table_refuses_a_repeated_key_first(dynamodb_client_no_validation, definition):
    assert_create_table_refused(dynamodb_client_no_validation, tag_dup("d"), Tags=DUP, **definition)


@pytest.mark.parametrize(("tag_list", "expected"), [r[1:] for r in CREATE_TAG_ROWS], ids=[r[0] for r in CREATE_TAG_ROWS])
def test_create_table_checks_tags_in_order(dynamodb_client_no_validation, tag_list, expected):
    assert_create_table_refused(dynamodb_client_no_validation, expected, Tags=tag_list)


def test_create_table_of_an_existing_name_refuses_the_repeat(dynamodb_client_no_validation, dup_table):
    client = dynamodb_client_no_validation
    assert_validation(
        lambda: client.create_table(
            TableName=dup_table["name"],
            AttributeDefinitions=[{"AttributeName": "pk", "AttributeType": "S"}],
            KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}],
            BillingMode="PAY_PER_REQUEST",
            Tags=DUP,
        ),
        tag_dup("d"),
    )


@pytest.mark.parametrize(
    ("params", "expected"),
    [
        ({"TableName": "ab"}, "1 validation error detected: Value 'ab' at 'tableName' failed to satisfy constraint: Member must have length greater than or equal to 3"),
        ({"TableName": None}, "The parameter 'TableName' is required but was not present in the request"),
    ],
    ids=["short-table-name", "no-table-name"],
)
def test_create_table_checks_the_table_name_before_the_repeat(dynamodb_client_no_validation, params, expected):
    request = {
        "TableName": "unused",
        "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
        "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
        "BillingMode": "PAY_PER_REQUEST",
        "Tags": DUP,
    }
    request.update(params)
    request = {k: v for k, v in request.items() if v is not None}
    assert_validation(lambda: dynamodb_client_no_validation.create_table(**request), expected)


M0 = {"Key": "m0", "Value": "v"}


@pytest.mark.parametrize(
    "tag_list",
    [[M0, M0, ["k", "v"]], [["m0", "v"], M0], [M0, ["m0", "v"]], [["k", "v"], M0, M0]],
    ids=["array-after-the-repeat", "array-first", "array-repeats-an-object", "array-before-the-repeat"],
)
def test_create_table_with_a_tag_written_as_an_array_refuses_the_repeat(dynamodb_client_no_validation, tag_list):
    # DynamoDB answers SerializationException for the array; the repeat is refused
    # either way, and no table is made.
    client = dynamodb_client_no_validation
    name = f"oracle-2831-array-{uuid.uuid4().hex[:8]}"
    status, answer = client_post(client, "CreateTable", {
        "TableName": name,
        "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
        "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
        "BillingMode": "PAY_PER_REQUEST",
        "Tags": tag_list,
    })
    assert status == 400, answer
    with pytest.raises(ClientError) as e:
        client.describe_table(TableName=name)
    assert e.value.response["Error"]["Code"] == "ResourceNotFoundException"
