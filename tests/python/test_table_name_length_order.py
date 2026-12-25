# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""A table name of a bad length beside another fault in GetItem and BatchGetItem.

DynamoDB answers the length of the name first: ahead of a number it cannot
read, the mix of expression and non-expression parameters, an
ExpressionAttributeNames fault and every ProjectionExpression fault, and in
BatchGetItem also ahead of a duplicate key, whichever table holds the other
fault. The name also comes ahead of a value fault found while the body is
read: an empty or invalid ExpressionAttributeNames entry, an AttributeValue
that is empty or has two types, and a NULL of false. A value of the wrong JSON
form (SerializationException, pinned in the engine unit test, since the SDK
encodes a B value itself) and the BatchGetItem key counts come ahead of the
name. Measured in us-east-1 on 2026-12-24, each request twice with the
same answer both times. Only the ARN rows need a table, to read the caller's
own ARN prefix: the service refuses each request before it looks a table up.

For BatchGetItem the service quotes its rendering of the whole RequestItems
map in ``Value '...'`` (#1118), so the sentence from ``at 'requestItems'`` on
is compared and the refused key must appear in the value.
"""

import pytest
from botocore.exceptions import ClientError

from helpers import assert_validation, unique_name, wait_for_active, wait_for_deleted

LEN1 = "Member must have length greater than or equal to 1"
LEN3 = "Member must have length greater than or equal to 3"
LEN255 = "Member must have length less than or equal to 255"
LEN1024 = "Member must have length less than or equal to 1024"
MAP_KEYS = (
    "Map keys must satisfy constraint: [Member must have length less than or equal to 255, "
    "Member must have length greater than or equal to 3, "
    "Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+]"
)
N256 = "n" * 256
KEY = {"pk": {"S": "a"}}
BAD_NUMBER = {"pk": {"N": "x"}}
NULL_FALSE = {"pk": {"NULL": False}}
TWO_TYPES = {"pk": {"S": "a", "N": "1"}}


def _one(value: str, clause: str) -> str:
    return f"1 validation error detected: Value '{value}' at 'tableName' failed to satisfy constraint: {clause}"


def _member(clause: str) -> str:
    return f"1 validation error detected: Value at 'TableName' failed to satisfy constraint: {clause}"


GET_ITEM_ROWS = [
    pytest.param({"TableName": "ab", "Key": KEY, "ProjectionExpression": "a,,b"},
                 _one("ab", LEN3), id="short-before-projection-syntax"),
    pytest.param({"TableName": "ab", "Key": BAD_NUMBER}, _one("ab", LEN3), id="short-before-number"),
    pytest.param({"TableName": "ab", "Key": KEY, "ExpressionAttributeNames": {"#a": "a"}},
                 _one("ab", LEN3), id="short-before-names-without-expression"),
    pytest.param({"TableName": "ab", "Key": KEY, "ProjectionExpression": "a", "AttributesToGet": ["a"]},
                 _one("ab", LEN3), id="short-before-expression-mix"),
    pytest.param({"TableName": "ab", "Key": KEY, "ProjectionExpression": "#x"},
                 _one("ab", LEN3), id="short-before-undefined-name"),
    pytest.param({"TableName": "ab", "Key": KEY, "ProjectionExpression": "a, a"},
                 _one("ab", LEN3), id="short-before-overlap"),
    pytest.param({"TableName": "ab", "Key": KEY, "ProjectionExpression": "a",
                  "ExpressionAttributeNames": {"#u": "u"}},
                 _one("ab", LEN3), id="short-before-unused-name"),
    pytest.param({"TableName": N256, "Key": KEY, "ProjectionExpression": "a,,b"},
                 _one(N256, LEN255), id="long-before-projection-syntax"),
    pytest.param({"TableName": N256, "Key": BAD_NUMBER}, _one(N256, LEN255), id="long-before-number"),
    pytest.param({"TableName": "", "Key": KEY, "ProjectionExpression": "a,,b"},
                 _member(LEN1), id="empty-before-projection-syntax"),
    pytest.param({"TableName": "a" * 1025, "Key": BAD_NUMBER}, _member(LEN1024), id="over-member-before-number"),
    pytest.param({"TableName": "ab", "Key": KEY, "ExpressionAttributeNames": {}},
                 _one("ab", LEN3), id="short-before-empty-names"),
    pytest.param({"TableName": "ab", "Key": KEY, "ProjectionExpression": "#a",
                  "ExpressionAttributeNames": {"#a": ""}},
                 _one("ab", LEN3), id="short-before-empty-name-value"),
    pytest.param({"TableName": "ab", "Key": KEY, "ProjectionExpression": "a",
                  "ExpressionAttributeNames": {"a": "x"}},
                 _one("ab", LEN3), id="short-before-invalid-name-key"),
    pytest.param({"TableName": "ab", "Key": TWO_TYPES}, _one("ab", LEN3), id="short-before-two-types"),
    pytest.param({"TableName": "ab", "Key": NULL_FALSE}, _one("ab", LEN3), id="short-before-null-false"),
    pytest.param({"TableName": "ab", "Key": {"pk": {}}}, _one("ab", LEN3), id="short-before-empty-value"),
    pytest.param({"TableName": N256, "Key": NULL_FALSE}, _one(N256, LEN255), id="long-before-null-false"),
]

BATCH_GET_ROWS = [
    pytest.param({"ab": {"Keys": [BAD_NUMBER]}}, "ab", id="short-before-number"),
    pytest.param({"ab": {"Keys": [KEY, KEY]}}, "ab", id="short-before-duplicate"),
    pytest.param({"ab": {"Keys": [KEY], "ProjectionExpression": "a,,b"}}, "ab", id="short-before-projection-syntax"),
    pytest.param({"ab": {"Keys": [KEY], "ProjectionExpression": "a", "AttributesToGet": ["a"]}},
                 "ab", id="short-before-expression-mix"),
    pytest.param({"ab": {"Keys": [KEY], "ExpressionAttributeNames": {"#a": "a"}}},
                 "ab", id="short-before-names-without-expression"),
    pytest.param({"ab": {"Keys": [KEY], "ProjectionExpression": "#x"}}, "ab", id="short-before-undefined-name"),
    pytest.param({"okname": {"Keys": [BAD_NUMBER]}, "ab": {"Keys": [KEY]}},
                 "ab", id="short-before-number-of-another-table"),
    pytest.param({"okname": {"Keys": [KEY, KEY]}, "ab": {"Keys": [KEY]}},
                 "ab", id="short-before-duplicate-of-another-table"),
    pytest.param({N256: {"Keys": [BAD_NUMBER]}}, N256, id="long-before-number"),
    pytest.param({"ab": {"Keys": [KEY], "ProjectionExpression": "a, a"}}, "ab", id="short-before-overlap"),
    pytest.param({"ab": {"Keys": [KEY], "ProjectionExpression": "a", "ExpressionAttributeNames": {"#u": "u"}}},
                 "ab", id="short-before-unused-name"),
    pytest.param({"okname": {"Keys": [KEY], "ProjectionExpression": "a"}, "ab": {"Keys": [KEY], "AttributesToGet": ["a"]}},
                 "ab", id="short-before-expression-mix-across-tables"),
    pytest.param({"okname": {"Keys": [KEY], "ProjectionExpression": "a,,b"}, "ab": {"Keys": [KEY]}},
                 "ab", id="short-before-projection-syntax-of-another-table"),
    pytest.param({"ab": {"Keys": [KEY], "ExpressionAttributeNames": {}}}, "ab", id="short-before-empty-names"),
    pytest.param({"ab": {"Keys": [KEY], "ProjectionExpression": "#a", "ExpressionAttributeNames": {"#a": ""}}},
                 "ab", id="short-before-empty-name-value"),
    pytest.param({"ab": {"Keys": [KEY], "ProjectionExpression": "a", "ExpressionAttributeNames": {"a": "x"}}},
                 "ab", id="short-before-invalid-name-key"),
    pytest.param({"ab": {"Keys": [TWO_TYPES]}}, "ab", id="short-before-two-types"),
    pytest.param({"ab": {"Keys": [NULL_FALSE]}}, "ab", id="short-before-null-false"),
    pytest.param({"okname": {"Keys": [NULL_FALSE]}, "ab": {"Keys": [KEY]}},
                 "ab", id="short-before-null-false-of-another-table"),
]

# The key counts come ahead of a short key, a value fault of the read included.
KEY_COUNT_ROWS = [
    pytest.param({"ab": {"Keys": [{"pk": {"S": str(i)}} for i in range(101)]}},
                 "ab", "Member must have length less than or equal to 100", id="101-keys"),
    pytest.param({"ab": {"Keys": [NULL_FALSE] + [{"pk": {"S": str(i)}} for i in range(101)]}},
                 "ab", "Member must have length less than or equal to 100", id="102-keys-with-null-false"),
    pytest.param({"ab": {"Keys": []}}, "ab", "Member must have length greater than or equal to 1", id="no-keys"),
    pytest.param({"ab": {"Keys": []}, "okname": {"Keys": [NULL_FALSE]}},
                 "ab", "Member must have length greater than or equal to 1", id="no-keys-beside-null-false"),
    pytest.param({"ab": {"Keys": [NULL_FALSE]}, "okname": {"Keys": []}},
                 "okname", "Member must have length greater than or equal to 1", id="null-false-beside-no-keys"),
]


@pytest.mark.parametrize("request_body,expected", GET_ITEM_ROWS)
def test_get_item_answers_the_name_length_first(raw_client, request_body, expected):
    with pytest.raises(ClientError) as exc:
        raw_client.get_item(**request_body)
    assert_validation(exc.value, expected)


@pytest.mark.parametrize("request_items,key", BATCH_GET_ROWS)
def test_batch_get_item_answers_the_key_length_first(raw_client, request_items, key):
    with pytest.raises(ClientError) as exc:
        raw_client.batch_get_item(RequestItems=request_items)
    resp = exc.value.response
    assert resp["ResponseMetadata"]["HTTPStatusCode"] == 400, resp
    assert resp["Error"]["Code"] == "ValidationException", resp["Error"]
    msg = resp["Error"]["Message"]
    head = "1 validation error detected: Value '"
    tail = f"' at 'requestItems' failed to satisfy constraint: {MAP_KEYS}"
    assert msg.startswith(head) and msg.endswith(tail), msg
    assert key in msg[len(head) : -len(tail)], msg


@pytest.mark.parametrize("request_items,table,clause", KEY_COUNT_ROWS)
def test_batch_get_item_answers_the_key_count_before_the_key_length(raw_client, request_items, table, clause):
    with pytest.raises(ClientError) as exc:
        raw_client.batch_get_item(RequestItems=request_items)
    assert_validation(
        exc.value,
        f"1 validation error detected: Value at 'RequestItems.{table}.member.Keys' failed to satisfy constraint: {clause}",
    )


class TestTableArn:
    """A table ARN of the caller's own account whose table name is `ab`."""

    ARN_LEN3 = "Table name of ARN must have length greater than or equal to 3"
    MAP_KEYS_ARN = (
        "Map keys must satisfy constraint: [Valid resource name or resource arn must be given. "
        "Valid resource arn format is "
        "'arn:<awsPartition>:<vendor>:<region>:<subscriber>:resourceType/resourceName', "
        "where Resource name must have length less than or equal to 255, "
        "Resource name must have length greater than or equal to 3, "
        "Resource name must satisfy regular expression pattern: [a-zA-Z0-9_.-]+]"
    )

    @pytest.fixture(scope="class")
    def arn_ab(self, raw_client):
        name = unique_name("len")
        raw_client.create_table(
            TableName=name,
            BillingMode="PAY_PER_REQUEST",
            KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}],
            AttributeDefinitions=[{"AttributeName": "pk", "AttributeType": "S"}],
        )
        wait_for_active(raw_client, name)
        real = raw_client.describe_table(TableName=name)["Table"]["TableArn"]
        yield real[: real.rindex("table/") + len("table/")] + "ab"
        try:
            raw_client.delete_table(TableName=name)
            wait_for_deleted(raw_client, name)
        except Exception:
            pass

    @pytest.mark.parametrize("fields", [
        pytest.param({"Key": KEY, "ProjectionExpression": "a", "AttributesToGet": ["a"]}, id="expression-mix"),
        pytest.param({"Key": KEY, "ExpressionAttributeNames": {"#a": "a"}}, id="names-without-expression"),
        pytest.param({"Key": BAD_NUMBER}, id="number"),
    ])
    def test_get_item_answers_the_arn_name_length_first(self, raw_client, arn_ab, fields):
        with pytest.raises(ClientError) as exc:
            raw_client.get_item(TableName=arn_ab, **fields)
        assert_validation(
            exc.value,
            f"1 validation error detected: Value '{arn_ab}' at 'tableName' "
            f"failed to satisfy constraint: {self.ARN_LEN3}",
        )

    def test_batch_get_item_answers_the_arn_key_length_first(self, raw_client, arn_ab):
        with pytest.raises(ClientError) as exc:
            raw_client.batch_get_item(RequestItems={arn_ab: {"Keys": [BAD_NUMBER]}})
        msg = exc.value.response["Error"]["Message"]
        assert exc.value.response["Error"]["Code"] == "ValidationException", msg
        assert msg.startswith("1 validation error detected: Value '"), msg
        assert msg.endswith(f"' at 'requestItems' failed to satisfy constraint: {self.MAP_KEYS_ARN}"), msg
        assert arn_ab in msg, msg
