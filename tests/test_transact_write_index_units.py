# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""TransactWriteItems reports the index units of a Put or Delete with no condition.

The service reports the units of each index a member writes whether or not the
member has a condition. A backend that reads the old item only when a condition
or a stream asks for it leaves the index units of a blind member out. Each row
sends the same writes twice, once with no condition and once with a condition
that always holds and names no key, and expects the same ConsumedCapacity.
"""

import pytest

from conftest import scoped_table

GSIS = [
    {
        "IndexName": f"by-{n}",
        "KeySchema": [{"AttributeName": n, "KeyType": "HASH"}],
        "Projection": {"ProjectionType": "ALL"},
    }
    for n in ("g1", "g2")
]
ALWAYS = {
    "ConditionExpression": "attribute_not_exists(zzz)",
}


@pytest.fixture(scope="module")
def table(dynamodb_client):
    with scoped_table(
        dynamodb_client,
        attribute_definitions=[
            {"AttributeName": "pk", "AttributeType": "S"},
            {"AttributeName": "g1", "AttributeType": "S"},
            {"AttributeName": "g2", "AttributeType": "S"},
        ],
        GlobalSecondaryIndexes=GSIS,
    ) as name:
        yield name


def _units(resp):
    return sorted(
        (
            c["TableName"],
            c["CapacityUnits"],
            c["Table"]["CapacityUnits"],
            tuple(
                sorted(
                    (k, v["CapacityUnits"])
                    for k, v in c.get("GlobalSecondaryIndexes", {}).items()
                )
            ),
        )
        for c in resp["ConsumedCapacity"]
    )


def _item(pk):
    return {"pk": {"S": pk}, "g1": {"S": "a" * 40}, "g2": {"S": "b" * 40}}


def _put(table, pk, extra):
    return {"Put": {"TableName": table, "Item": _item(pk), **extra}}


def _delete(table, pk, extra):
    return {"Delete": {"TableName": table, "Key": {"pk": {"S": pk}}, **extra}}


def _send(client, items):
    return client.transact_write_items(
        TransactItems=items, ReturnConsumedCapacity="INDEXES"
    )


def test_a_put_with_no_condition_reports_the_units_of_one_with_a_condition(
    dynamodb_client, table
):
    blind = _send(dynamodb_client, [_put(table, f"b{i}", {}) for i in range(2)])
    guarded = _send(dynamodb_client, [_put(table, f"c{i}", ALWAYS) for i in range(2)])
    assert _units(blind) == _units(guarded)
    assert _units(blind)[0][3], "the GSI units are reported"


def test_a_delete_with_no_condition_reports_the_units_of_one_with_a_condition(
    dynamodb_client, table
):
    for i in range(2):
        for p in ("d", "e"):
            dynamodb_client.put_item(TableName=table, Item=_item(f"{p}{i}"))
    blind = _send(dynamodb_client, [_delete(table, f"d{i}", {}) for i in range(2)])
    guarded = _send(
        dynamodb_client, [_delete(table, f"e{i}", ALWAYS) for i in range(2)]
    )
    assert _units(blind) == _units(guarded)
    assert _units(blind)[0][3], "the GSI units are reported"
