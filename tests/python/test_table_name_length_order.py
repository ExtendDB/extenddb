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


PATTERN = "Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+"
LONG = "a" * 1025
ATG_CLAUSE = f"Value at 'AttributesToGet' failed to satisfy constraint: {LEN1}"
ATG_QUOTED = f"Value '[]' at 'attributesToGet' failed to satisfy constraint: {LEN1}"


def _list(*clauses: str) -> str:
    noun = "error" if len(clauses) == 1 else "errors"
    return f"{len(clauses)} validation {noun} detected: " + "; ".join(clauses)


def _quoted(value: str, location: str, clause: str) -> str:
    return f"Value '{value}' at '{location}' failed to satisfy constraint: {clause}"


def _member_at(location: str, clause: str) -> str:
    return f"Value at '{location}' failed to satisfy constraint: {clause}"


# An empty AttributesToGet, a name that is empty or over 1024 characters, and
# a value with no type or two types, measured in us-east-1 on 2026-12-30.
GET_ITEM_MEMBER_ROWS = [
    pytest.param({"TableName": "ab", "Key": KEY, "AttributesToGet": []}, _list(ATG_CLAUSE), id="empty-projection-short-name"),
    pytest.param({"TableName": "okname", "Key": KEY, "AttributesToGet": []}, _list(ATG_CLAUSE), id="empty-projection"),
    pytest.param({"TableName": "ab", "Key": KEY, "AttributesToGet": [], "ProjectionExpression": "a,,b"},
                 _list(ATG_CLAUSE), id="empty-projection-before-syntax"),
    pytest.param({"TableName": "", "Key": KEY, "AttributesToGet": []},
                 _list(ATG_CLAUSE, _member_at("TableName", LEN1)), id="empty-projection-empty-name"),
    pytest.param({"TableName": LONG, "Key": KEY, "AttributesToGet": []},
                 _list(ATG_CLAUSE, _member_at("TableName", LEN1024)), id="empty-projection-long-name"),
    pytest.param({"TableName": "ab", "Key": TWO_TYPES, "AttributesToGet": []},
                 _list(_quoted("ab", "tableName", LEN3), ATG_QUOTED), id="empty-projection-two-types"),
    pytest.param({"TableName": "okname", "Key": TWO_TYPES, "AttributesToGet": []},
                 _list(ATG_QUOTED), id="empty-projection-two-types-ok-name"),
    pytest.param({"TableName": "", "Key": {"pk": {}}},
                 _list(_quoted("", "tableName", LEN3), _quoted("", "tableName", PATTERN)), id="empty-name-empty-value"),
    pytest.param({"TableName": "", "Key": {"pk": {"M": {"a": {}}}}},
                 _list(_quoted("", "tableName", LEN3), _quoted("", "tableName", PATTERN)), id="empty-name-nested-empty-value"),
    pytest.param({"TableName": "", "Key": TWO_TYPES},
                 _list(_quoted("", "tableName", LEN3), _quoted("", "tableName", PATTERN)), id="empty-name-two-types"),
    pytest.param({"TableName": LONG, "Key": {"pk": {}}}, _list(_quoted(LONG, "tableName", LEN1024)),
                 id="long-name-empty-value"),
    pytest.param({"TableName": LONG, "Key": TWO_TYPES}, _list(_quoted(LONG, "tableName", LEN1024)),
                 id="long-name-two-types"),
    # A fault that quotes the phrase does not stop the name.
    pytest.param({"TableName": "ab", "Key": {"pk": {"SS": ["validation error detected"] * 2}}},
                 _one("ab", LEN3), id="short-before-quoting-duplicate-set"),
    pytest.param({"TableName": "ab", "Key": KEY, "ProjectionExpression": "#a",
                  "ExpressionAttributeNames": {"validation error detected": "x", "#a": "a"}},
                 _one("ab", LEN3), id="short-before-quoting-invalid-name-key"),
]

# A set that quotes the two-types sentence is no value of the older form, an
# empty AttributesToGet comes ahead of a ReturnConsumedCapacity fault, and a
# name the server's gate refuses keeps the AttributesToGet answer, measured in
# us-east-1 on 2026-12-31.
TWO_TYPES_TEXT = ("Supplied AttributeValue has more than one datatypes set, "
                  "must contain exactly one of the supported datatypes")
QUOTING_SET = {"pk": {"SS": [TWO_TYPES_TEXT] * 2}}
RCC_QUOTED = _quoted("BAD", "returnConsumedCapacity",
                     "Member must satisfy enum value set: [INDEXES, TOTAL, NONE]")
GET_ITEM_MEMBER_ROWS += [
    pytest.param({"TableName": "", "Key": QUOTING_SET}, _list(_member_at("TableName", LEN1)),
                 id="empty-name-quoting-set"),
    pytest.param({"TableName": "okname", "Key": QUOTING_SET, "AttributesToGet": []}, _list(ATG_CLAUSE),
                 id="empty-projection-quoting-set"),
    pytest.param({"TableName": "okname", "Key": KEY, "AttributesToGet": [], "ReturnConsumedCapacity": "BAD"},
                 _list(ATG_CLAUSE), id="empty-projection-before-consumed-capacity"),
    pytest.param({"TableName": "", "Key": {"pk": {}}, "AttributesToGet": [], "ReturnConsumedCapacity": "BAD"},
                 _list(_quoted("", "tableName", LEN3), _quoted("", "tableName", PATTERN), ATG_QUOTED, RCC_QUOTED),
                 id="empty-name-empty-value-empty-projection-consumed-capacity"),
    pytest.param({"TableName": "okname", "Key": TWO_TYPES, "AttributesToGet": [], "ReturnConsumedCapacity": "BAD"},
                 _list(ATG_QUOTED, RCC_QUOTED), id="two-types-empty-projection-consumed-capacity"),
    pytest.param({"TableName": "a b c", "Key": KEY, "AttributesToGet": []}, _list(ATG_CLAUSE),
                 id="pattern-name-empty-projection"),
    pytest.param({"TableName": "a b c", "Key": {"pk": {}}, "AttributesToGet": []},
                 _list(_quoted("a b c", "tableName", PATTERN), ATG_QUOTED), id="pattern-name-empty-value-empty-projection"),
    pytest.param({"Key": KEY, "AttributesToGet": []},
                 _list("Value null at 'tableName' failed to satisfy constraint: Member must not be null", ATG_QUOTED),
                 id="no-name-empty-projection"),
]


@pytest.mark.parametrize("request_body,expected", GET_ITEM_MEMBER_ROWS)
def test_get_item_lists_the_member_faults(raw_client, request_body, expected):
    with pytest.raises(ClientError) as exc:
        raw_client.get_item(**request_body)
    assert_validation(exc.value, expected)


def _batch_atg(table: str) -> str:
    return _member_at(f"RequestItems.{table}.member.AttributesToGet", LEN1)


EMPTY_KEY = _member_at("RequestItems.", LEN1)
BATCH_MEMBER_ROWS = [
    pytest.param({"ab": {"Keys": [KEY], "AttributesToGet": []}}, _list(_batch_atg("ab")), id="empty-projection-short-name"),
    pytest.param({"okname": {"Keys": [KEY], "AttributesToGet": []}}, _list(_batch_atg("okname")), id="empty-projection"),
    pytest.param({"": {"Keys": [KEY], "AttributesToGet": []}}, _list(EMPTY_KEY, _batch_atg("")), id="empty-projection-empty-key"),
    pytest.param({"okname": {"Keys": [NULL_FALSE], "AttributesToGet": []}}, _list(_batch_atg("okname")),
                 id="empty-projection-before-null-false"),
    pytest.param({"": {"Keys": [KEY]}}, _list(EMPTY_KEY), id="empty-key"),
    pytest.param({"": {"Keys": [NULL_FALSE]}}, _list(EMPTY_KEY), id="empty-key-before-null-false"),
    pytest.param({"": {"Keys": [KEY, KEY]}}, _list(EMPTY_KEY), id="empty-key-before-duplicate"),
    pytest.param({"": {"Keys": [KEY], "ProjectionExpression": "a,,b"}}, _list(EMPTY_KEY),
                 id="empty-key-before-projection-syntax"),
    pytest.param({"": {"Keys": [BAD_NUMBER]}}, _list(EMPTY_KEY), id="empty-key-before-number"),
    pytest.param({"okname": {"Keys": [{"pk": {"S": str(i)}} for i in range(101)], "AttributesToGet": []}},
                 _list(_batch_atg("okname"),
                       _member_at("RequestItems.okname.member.Keys", "Member must have length less than or equal to 100")),
                 id="empty-projection-then-key-count"),
    pytest.param({"": {"Keys": [NULL_FALSE] + [{"pk": {"S": str(i)}} for i in range(119)]}},
                 _list(EMPTY_KEY, _member_at("RequestItems..member.Keys", "Member must have length less than or equal to 100")),
                 id="empty-key-then-key-count"),
]


@pytest.mark.parametrize("request_items,expected", BATCH_MEMBER_ROWS)
def test_batch_get_item_lists_the_member_faults(raw_client, request_items, expected):
    with pytest.raises(ClientError) as exc:
        raw_client.batch_get_item(RequestItems=request_items)
    assert_validation(exc.value, expected)


MAP_KEYS_MEMBER = (
    "Map keys must satisfy constraint: [Member must have length less than or equal to 1024, "
    "Member must have length greater than or equal to 1]"
)
BATCH_QUOTED_ROWS = [
    pytest.param({"": {"Keys": [TWO_TYPES]}}, [MAP_KEYS_MEMBER], id="empty-key-two-types"),
    pytest.param({"": {"Keys": [{"pk": {}}]}}, [MAP_KEYS_MEMBER], id="empty-key-empty-value"),
    pytest.param({LONG: {"Keys": [TWO_TYPES]}}, [MAP_KEYS_MEMBER], id="long-key-two-types"),
    pytest.param({"": {"Keys": [TWO_TYPES], "AttributesToGet": []}},
                 [MAP_KEYS_MEMBER, "attributesToGet"], id="empty-key-empty-projection-two-types"),
    pytest.param({"ab": {"Keys": [TWO_TYPES], "AttributesToGet": []}}, ["attributesToGet"],
                 id="short-key-empty-projection-two-types"),
    # Measured in us-east-1 on 2026-12-31: the map-key clause comes once, and
    # an empty Keys gets the quoted form too.
    pytest.param({"": {"Keys": [{"pk": {}}]}, LONG: {"Keys": [{"pk": {}}]}}, [MAP_KEYS_MEMBER],
                 id="two-bad-keys-empty-value"),
    pytest.param({"": {"Keys": [TWO_TYPES]}, "other": {"Keys": []}}, [MAP_KEYS_MEMBER, "keys:other"],
                 id="empty-key-two-types-empty-keys"),
    pytest.param({"okname": {"Keys": [TWO_TYPES], "AttributesToGet": []}, "other": {"Keys": []}},
                 ["attributesToGet", "keys:other"], id="empty-projection-two-types-empty-keys"),
    pytest.param({"okname": {"Keys": [TWO_TYPES]}, "other": {"Keys": []}}, ["keys:other"],
                 id="two-types-empty-keys"),
    pytest.param({"": {"Keys": [{"pk": {"NULL": "true"}}]}}, [MAP_KEYS_MEMBER], id="empty-key-null-text"),
]


@pytest.mark.parametrize("request_items,parts", BATCH_QUOTED_ROWS)
def test_batch_get_item_quotes_the_member_faults_beside_a_value_fault(raw_client, request_items, parts):
    with pytest.raises(ClientError) as exc:
        raw_client.batch_get_item(RequestItems=request_items)
    msg = exc.value.response["Error"]["Message"]
    assert exc.value.response["Error"]["Code"] == "ValidationException", msg
    # The service quotes its rendering of the whole map, so only the clauses are compared.
    assert msg.count("validation error") == 1 and msg.startswith(f"{len(parts)} validation error"), msg
    for part in parts:
        if part.startswith("keys:"):
            assert (f"Value '[]' at 'requestItems.{part[5:]}.member.keys' failed to satisfy "
                    f"constraint: {LEN1}") in msg, msg
        elif part == "attributesToGet":
            table = next(iter(request_items))
            assert (f"Value '[]' at 'requestItems.{table}.member.attributesToGet' failed to satisfy "
                    f"constraint: {LEN1}") in msg, msg
        else:
            assert f"' at 'requestItems' failed to satisfy constraint: {part}" in msg, msg


def test_batch_get_item_answers_the_key_length_before_a_fault_past_the_total(raw_client):
    keys = [{"pk": {"S": str(i)}} for i in range(100)]
    with pytest.raises(ClientError) as exc:
        raw_client.batch_get_item(RequestItems={"ab": {"Keys": keys}, "cd": {"Keys": [NULL_FALSE] + keys[:20]}})
    msg = exc.value.response["Error"]["Message"]
    assert msg.startswith("1 validation error detected: Value '"), msg
    assert msg.endswith(f"' at 'requestItems' failed to satisfy constraint: {MAP_KEYS}"), msg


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
