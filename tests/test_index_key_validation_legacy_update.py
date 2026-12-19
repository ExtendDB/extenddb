"""An empty secondary-index key written through legacy AttributeUpdates.

Every expected code and message here was measured against live DynamoDB. A
PUT of an empty string or empty binary to a GSI or LSI key attribute is refused
with ValidationException in the PutItem wording, which names the index and the
key. The same value written by an UpdateExpression gets the update expression
wording instead (see test_index_key_validation_on_update.py).

The legacy case is reported on the request: on an item that exists and on one
that does not, ahead of an Expected condition that fails, whatever ReturnValues
asks for, and ahead of an ADD or DELETE that cannot be applied to the stored
item. A key attribute in AttributeUpdates, and an empty value of the wrong type
for the index key, are reported with their own messages. Nothing is written in
any refused case.

A statement over the item size limit is reported ahead of the empty key, with
a failing Expected or without one; a finished item over the limit is not.

Run with EXTENDDB_TEST_ENDPOINT unset to assert the same against the service.
"""

from __future__ import annotations

import pytest
from botocore.exceptions import ClientError

from conftest import scoped_table

EMPTY_ITEM_WORDING = (
    "One or more parameter values are not valid. A value specified for a secondary index "
    "key is not supported. The AttributeValue for a key attribute cannot contain an empty "
    "{kind} value. IndexName: {index}, IndexKey: {attr}"
)

SEED = {
    "v": {"N": "1"},
    "s": {"S": "str"},
    "gs": {"S": "g"},
    "gb": {"B": b"g"},
    "ls": {"S": "l"},
    "lb": {"B": b"l"},
}

# (attribute, empty value, index, kind)
EMPTY_KEYS = [
    ("gs", {"S": ""}, "gs-index", "string"),
    ("gb", {"B": b""}, "gb-index", "binary"),
    ("ls", {"S": ""}, "ls-index", "string"),
    ("lb", {"B": b""}, "lb-index", "binary"),
]


@pytest.fixture(scope="module")
def legacy_table(dynamodb_client):
    """A composite-key table with GSIs keyed by S, B and N attributes and LSIs keyed by S and B."""
    types = [("pk", "S"), ("sk", "S"), ("gs", "S"), ("gb", "B"), ("gn", "N"), ("ls", "S"), ("lb", "B")]
    with scoped_table(
        dynamodb_client,
        attribute_definitions=[{"AttributeName": n, "AttributeType": t} for n, t in types],
        key_schema=[
            {"AttributeName": "pk", "KeyType": "HASH"},
            {"AttributeName": "sk", "KeyType": "RANGE"},
        ],
        GlobalSecondaryIndexes=[
            {
                "IndexName": f"{a}-index",
                "KeySchema": [{"AttributeName": a, "KeyType": "HASH"}],
                "Projection": {"ProjectionType": "ALL"},
            }
            for a in ("gs", "gb", "gn")
        ],
        LocalSecondaryIndexes=[
            {
                "IndexName": f"{a}-index",
                "KeySchema": [
                    {"AttributeName": "pk", "KeyType": "HASH"},
                    {"AttributeName": a, "KeyType": "RANGE"},
                ],
                "Projection": {"ProjectionType": "ALL"},
            }
            for a in ("ls", "lb")
        ],
    ) as name:
        yield name


@pytest.fixture(scope="module")
def size_table(dynamodb_client):
    """A hash-key table with GSIs keyed by S and B attributes and no LSI, for items near the size limit."""
    with scoped_table(
        dynamodb_client,
        attribute_definitions=[
            {"AttributeName": "pk", "AttributeType": "S"},
            {"AttributeName": "gs", "AttributeType": "S"},
            {"AttributeName": "gb", "AttributeType": "B"},
        ],
        GlobalSecondaryIndexes=[
            {
                "IndexName": f"{a}-index",
                "KeySchema": [{"AttributeName": a, "KeyType": "HASH"}],
                "Projection": {"ProjectionType": "ALL"},
            }
            for a in ("gs", "gb")
        ],
    ) as name:
        yield name


def _key(sk: str) -> dict:
    return {"pk": {"S": "legacy"}, "sk": {"S": sk}}


def _seed(client, table: str, sk: str, item: dict | None = None) -> dict:
    key = _key(sk)
    client.put_item(TableName=table, Item={**key, **(SEED if item is None else item)})
    return key


def _item(client, table: str, key: dict) -> dict | None:
    return client.get_item(TableName=table, Key=key, ConsistentRead=True).get("Item")


def _put(value: dict) -> dict:
    return {"Action": "PUT", "Value": value}


def _refused(client, table: str, key: dict, **request) -> dict:
    before = _item(client, table, key)
    with pytest.raises(ClientError) as exc_info:
        client.update_item(TableName=table, Key=key, **request)
    assert _item(client, table, key) == before
    return exc_info.value.response["Error"]


@pytest.mark.parametrize("existing", [False, True], ids=["absent", "existing"])
@pytest.mark.parametrize("attr,value,index,kind", EMPTY_KEYS, ids=[k[0] for k in EMPTY_KEYS])
def test_a_put_of_an_empty_index_key_names_the_index_and_key(
    dynamodb_client, legacy_table, attr, value, index, kind, existing
):
    sk = f"put-{attr}-{existing}"
    key = _seed(dynamodb_client, legacy_table, sk) if existing else _key(sk)
    err = _refused(dynamodb_client, legacy_table, key, AttributeUpdates={attr: _put(value)})
    assert err["Code"] == "ValidationException"
    assert err["Message"] == EMPTY_ITEM_WORDING.format(kind=kind, index=index, attr=attr)


@pytest.mark.parametrize(
    "existing,expected",
    [
        (True, {"v": {"Value": {"N": "99"}}}),
        (True, {"pk": {"Exists": False}}),
        (True, {"v": {"ComparisonOperator": "NULL"}}),
        (False, {"v": {"Exists": True, "Value": {"N": "1"}}}),
        (False, {"pk": {"ComparisonOperator": "NOT_NULL"}}),
        (True, {"v": {"Value": {"N": "1"}}}),
    ],
    ids=["value-fails", "exists-false-fails", "null-fails", "absent-exists-fails", "absent-not-null-fails", "passes"],
)
def test_the_empty_key_is_reported_ahead_of_expected(dynamodb_client, legacy_table, existing, expected):
    sk = f"expected-{sorted(expected)[0]}-{existing}-{len(str(expected))}"
    key = _seed(dynamodb_client, legacy_table, sk, {"v": {"N": "1"}}) if existing else _key(sk)
    err = _refused(
        dynamodb_client, legacy_table, key, AttributeUpdates={"gs": _put({"S": ""})}, Expected=expected
    )
    assert err["Code"] == "ValidationException"
    assert err["Message"] == EMPTY_ITEM_WORDING.format(kind="string", index="gs-index", attr="gs")


def test_two_failing_expected_conditions_joined_by_or(dynamodb_client, legacy_table):
    key = _seed(dynamodb_client, legacy_table, "expected-or")
    err = _refused(
        dynamodb_client,
        legacy_table,
        key,
        AttributeUpdates={"lb": _put({"B": b""})},
        Expected={"v": {"Value": {"N": "9"}}, "s": {"Value": {"S": "no"}}},
        ConditionalOperator="OR",
    )
    assert err["Message"] == EMPTY_ITEM_WORDING.format(kind="binary", index="lb-index", attr="lb")


@pytest.mark.parametrize("return_values", ["ALL_NEW", "ALL_OLD", "UPDATED_NEW", "UPDATED_OLD"])
def test_return_values_do_not_change_the_answer(dynamodb_client, legacy_table, return_values):
    key = _seed(dynamodb_client, legacy_table, f"rv-{return_values}")
    err = _refused(
        dynamodb_client,
        legacy_table,
        key,
        AttributeUpdates={"gb": _put({"B": b""})},
        ReturnValues=return_values,
    )
    assert err["Message"] == EMPTY_ITEM_WORDING.format(kind="binary", index="gb-index", attr="gb")


@pytest.mark.parametrize(
    "other",
    [
        {"s": {"Action": "ADD", "Value": {"N": "1"}}},
        {"s": {"Action": "DELETE", "Value": {"SS": ["a"]}}},
    ],
    ids=["add-number-onto-string", "delete-set-from-string"],
)
def test_the_empty_key_is_reported_ahead_of_an_action_that_cannot_apply(dynamodb_client, legacy_table, other):
    key = _seed(dynamodb_client, legacy_table, f"apply-{other['s']['Action']}")
    err = _refused(dynamodb_client, legacy_table, key, AttributeUpdates={"gs": _put({"S": ""}), **other})
    assert err["Message"] == EMPTY_ITEM_WORDING.format(kind="string", index="gs-index", attr="gs")


def test_a_key_attribute_is_reported_ahead_of_the_empty_key(dynamodb_client, legacy_table):
    key = _seed(dynamodb_client, legacy_table, "key-attr")
    err = _refused(
        dynamodb_client, legacy_table, key, AttributeUpdates={"gs": _put({"S": ""}), "sk": _put({"S": "z"})}
    )
    assert err["Message"] == (
        "One or more parameter values were invalid: Cannot update attribute sk. This attribute is part of the key"
    )


@pytest.mark.parametrize(
    "attr,value,expected,actual,index",
    [
        ("gn", {"S": ""}, "N", "S", "gn-index"),
        ("gb", {"S": ""}, "B", "S", "gb-index"),
        ("gs", {"B": b""}, "S", "B", "gs-index"),
    ],
    ids=["string-on-number-key", "string-on-binary-key", "binary-on-string-key"],
)
def test_an_empty_value_of_the_wrong_type_is_a_type_mismatch(
    dynamodb_client, legacy_table, attr, value, expected, actual, index
):
    key = _seed(dynamodb_client, legacy_table, f"type-{attr}")
    err = _refused(dynamodb_client, legacy_table, key, AttributeUpdates={attr: _put(value)})
    assert err["Message"] == (
        f"One or more parameter values were invalid: Type mismatch for Index Key {attr} "
        f"Expected: {expected} Actual: {actual} IndexName: {index}"
    )


def test_an_empty_value_on_an_attribute_no_index_keys_is_written(dynamodb_client, legacy_table):
    key = _seed(dynamodb_client, legacy_table, "note")
    dynamodb_client.update_item(TableName=legacy_table, Key=key, AttributeUpdates={"note": _put({"S": ""})})
    assert _item(dynamodb_client, legacy_table, key)["note"] == {"S": ""}


SIZE_WORDING = "Item size to update has exceeded the maximum allowed size"
EMPTY_GSI_KEYS = [EMPTY_KEYS[0], EMPTY_KEYS[1]]


@pytest.mark.parametrize("expected", [None, {"v": {"Exists": True, "Value": {"N": "1"}}}], ids=["no-expected", "expected-fails"])
@pytest.mark.parametrize("attr,value,index,kind", EMPTY_GSI_KEYS, ids=[k[0] for k in EMPTY_GSI_KEYS])
def test_a_statement_over_the_size_limit_is_reported_ahead_of_the_empty_key(
    dynamodb_client, size_table, attr, value, index, kind, expected
):
    key = {"pk": {"S": f"size-{attr}-{expected is None}"}}
    request = {"AttributeUpdates": {attr: _put(value), "big": _put({"S": "x" * 409_600})}}
    if expected is not None:
        request["Expected"] = expected
    err = _refused(dynamodb_client, size_table, key, **request)
    assert err["Code"] == "ValidationException"
    assert err["Message"] == SIZE_WORDING


@pytest.mark.parametrize("attr,value,index,kind", EMPTY_GSI_KEYS, ids=[k[0] for k in EMPTY_GSI_KEYS])
def test_a_finished_item_over_the_size_limit_gets_the_empty_key(
    dynamodb_client, size_table, attr, value, index, kind
):
    key = {"pk": {"S": f"finished-{attr}"}}
    dynamodb_client.put_item(TableName=size_table, Item={**key, "v": {"N": "1"}, "blob": {"S": "z" * 300_000}})
    err = _refused(
        dynamodb_client, size_table, key, AttributeUpdates={attr: _put(value), "mid": _put({"S": "y" * 150_000})}
    )
    assert err["Code"] == "ValidationException"
    assert err["Message"] == EMPTY_ITEM_WORDING.format(kind=kind, index=index, attr=attr)
