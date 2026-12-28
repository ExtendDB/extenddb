# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""CreateTable of a PAY_PER_REQUEST table whose GSI has a ProvisionedThroughput.

DynamoDB refuses it with ``ValidationException`` ``One or more parameter
values were invalid: ProvisionedThroughput should not be specified for index:
<name> when BillingMode is PAY_PER_REQUEST``. Every row was measured twice in
us-east-1 on 2026-12-28.

The ``FIRST`` rows pair that throughput with a fault the service reports
after it: the key schema shape of the same index, an undefined key of the
same index, a key named twice in the same index, a shape fault of a GSI
listed after it, a first GSI without throughput, and the stream
specification. The ``BEFORE`` rows pair it with a fault the service reports
first: an undefined table key, a fault of a local secondary index, and a
fault of a GSI listed before the one with throughput. Their texts are not
asserted where ExtendDB words them its own way.
"""

from __future__ import annotations

import pytest

from conftest import refused_create

PT = {"ReadCapacityUnits": 1, "WriteCapacityUnits": 1}
INVALID = "One or more parameter values were invalid: "


def specified(index):
    return f"{INVALID}ProvisionedThroughput should not be specified for index: {index} when BillingMode is PAY_PER_REQUEST"


def hash_(name):
    return {"AttributeName": name, "KeyType": "HASH"}


def range_(name):
    return {"AttributeName": name, "KeyType": "RANGE"}


def defs(*names):
    return [{"AttributeName": n, "AttributeType": "S"} for n in names]


def gsi(name, keys, pt=True, projection="KEYS_ONLY"):
    index = {"IndexName": name, "KeySchema": keys, "Projection": {"ProjectionType": projection}}
    if pt:
        index["ProvisionedThroughput"] = dict(PT)
    return index


def table(**over):
    """An on-demand table keyed on ``pk``; ``over`` replaces members."""
    body = {
        "KeySchema": [hash_("pk")],
        "AttributeDefinitions": defs("pk", "g", "h"),
        "BillingMode": "PAY_PER_REQUEST",
    }
    body.update(over)
    return body


def with_lsi(lsi_keys, projection="KEYS_ONLY", gsi_keys=None, attributes=("pk", "sk", "g", "l")):
    """``table`` keyed on ``pk`` and ``sk`` with LSI ``lsi1`` and GSI ``gsi1``
    on ``g``, which has throughput."""
    return table(
        KeySchema=[hash_("pk"), range_("sk")],
        AttributeDefinitions=defs(*attributes),
        LocalSecondaryIndexes=[
            {"IndexName": "lsi1", "KeySchema": lsi_keys, "Projection": {"ProjectionType": projection}}
        ],
        GlobalSecondaryIndexes=[gsi("gsi1", gsi_keys or [hash_("g")])],
    )


FIRST = [
    ("own_first_key_range", table(GlobalSecondaryIndexes=[gsi("gsi1", [range_("g")])]), "gsi1"),
    (
        "own_hash_after_range",
        table(GlobalSecondaryIndexes=[gsi("gsi1", [hash_("g"), range_("h"), hash_("pk")])]),
        "gsi1",
    ),
    (
        "own_five_hash",
        table(
            AttributeDefinitions=defs("pk", "a", "b", "c", "d", "e"),
            GlobalSecondaryIndexes=[gsi("gsi1", [hash_(x) for x in "abcde"])],
        ),
        "gsi1",
    ),
    (
        "own_five_range",
        table(
            AttributeDefinitions=defs("pk", "g", "a", "b", "c", "d", "e"),
            GlobalSecondaryIndexes=[gsi("gsi1", [hash_("g")] + [range_(x) for x in "abcde"])],
        ),
        "gsi1",
    ),
    ("own_undefined_range_only", table(AttributeDefinitions=defs("pk"), GlobalSecondaryIndexes=[gsi("gsi1", [range_("x")])]), "gsi1"),
    ("own_key_repeated", table(GlobalSecondaryIndexes=[gsi("gsi1", [hash_("g"), hash_("g")])]), "gsi1"),
    ("own_key_undefined", table(AttributeDefinitions=defs("pk"), GlobalSecondaryIndexes=[gsi("gsi1", [hash_("x")])]), "gsi1"),
    (
        "later_gsi_shape",
        table(GlobalSecondaryIndexes=[gsi("gsiA", [hash_("h")]), gsi("gsiB", [range_("g")], pt=False)]),
        "gsiA",
    ),
    (
        "second_gsi_range_first",
        table(GlobalSecondaryIndexes=[gsi("gsiA", [hash_("h")], pt=False), gsi("gsiB", [range_("g")])]),
        "gsiB",
    ),
    (
        "second_gsi_hash",
        table(GlobalSecondaryIndexes=[gsi("gsiA", [hash_("h")], pt=False), gsi("gsiB", [hash_("g")])]),
        "gsiB",
    ),
    (
        "second_gsi_repeated_key",
        table(GlobalSecondaryIndexes=[gsi("gsiA", [hash_("h")], pt=False), gsi("gsiB", [hash_("g"), hash_("g")])]),
        "gsiB",
    ),
    (
        "two_gsis_with_throughput",
        table(GlobalSecondaryIndexes=[gsi("gsiA", [hash_("h")]), gsi("gsiB", [hash_("g")])]),
        "gsiA",
    ),
    (
        "two_gsis_with_throughput_second_shape",
        table(GlobalSecondaryIndexes=[gsi("gsiA", [hash_("h")]), gsi("gsiB", [range_("g")])]),
        "gsiA",
    ),
    (
        "stream_without_view_type",
        table(StreamSpecification={"StreamEnabled": True}, GlobalSecondaryIndexes=[gsi("gsi1", [range_("g")])]),
        "gsi1",
    ),
]


@pytest.mark.parametrize("label,body,index", FIRST, ids=[r[0] for r in FIRST])
def test_an_on_demand_gsi_with_throughput_is_refused_first(
    dynamodb_client_no_validation, unique_table_name, label, body, index
):
    assert refused_create(dynamodb_client_no_validation, unique_table_name, **body) == specified(index)


INCLUDE_SENTENCE = f"{INVALID}ProjectionType is INCLUDE, but NonKeyAttributes is not specified"

BEFORE = [
    (
        "table_key_undefined",
        table(AttributeDefinitions=defs("g"), GlobalSecondaryIndexes=[gsi("gsi1", [hash_("g")])]),
        f"{INVALID}Some index key attributes are not defined in AttributeDefinitions. Keys: [pk], AttributeDefinitions: [g]",
    ),
    (
        "earlier_gsi_undefined",
        table(
            AttributeDefinitions=defs("pk", "h"),
            GlobalSecondaryIndexes=[gsi("gsiA", [hash_("x")], pt=False), gsi("gsiB", [hash_("h")])],
        ),
        f"{INVALID}Some index key attributes are not defined in AttributeDefinitions. Keys: [x], AttributeDefinitions: [h, pk]",
    ),
    (
        "earlier_gsi_repeated_name",
        table(GlobalSecondaryIndexes=[gsi("gsiA", [hash_("g"), hash_("g")], pt=False), gsi("gsiB", [hash_("h")])]),
        "The KeySchema contains multiple key attributes with the same name",
    ),
    (
        "earlier_gsi_projection",
        table(GlobalSecondaryIndexes=[gsi("gsiA", [hash_("g")], pt=False, projection="INCLUDE"), gsi("gsiB", [hash_("h")])]),
        INCLUDE_SENTENCE,
    ),
    ("earlier_gsi_shape", table(GlobalSecondaryIndexes=[gsi("gsiA", [range_("g")], pt=False), gsi("gsiB", [hash_("h")])]), None),
    ("lsi_one_element", with_lsi([hash_("pk")]), None),
    ("lsi_two_hash", with_lsi([hash_("pk"), hash_("l")]), None),
    ("lsi_two_hash_gsi_shape", with_lsi([hash_("pk"), hash_("l")], gsi_keys=[range_("g")]), None),
    ("lsi_other_hash", with_lsi([hash_("g"), range_("l")]), None),
    ("lsi_projection", with_lsi([hash_("pk"), range_("l")], "INCLUDE"), INCLUDE_SENTENCE),
    (
        "lsi_key_undefined",
        with_lsi([hash_("pk"), range_("x")], attributes=("pk", "sk", "g")),
        f"{INVALID}Some index key attributes are not defined in AttributeDefinitions. Keys: [x, pk], AttributeDefinitions: [sk, pk, g]",
    ),
    (
        "lsi_without_table_range_key",
        table(
            AttributeDefinitions=defs("pk", "g", "l"),
            LocalSecondaryIndexes=[
                {"IndexName": "lsi1", "KeySchema": [hash_("pk"), range_("l")], "Projection": {"ProjectionType": "KEYS_ONLY"}}
            ],
            GlobalSecondaryIndexes=[gsi("gsi1", [hash_("g")])],
        ),
        f"{INVALID}Table KeySchema does not have a range key, which is required when specifying a LocalSecondaryIndex",
    ),
]


@pytest.mark.parametrize("label,body,expected", BEFORE, ids=[r[0] for r in BEFORE])
def test_checks_the_service_makes_before_the_gsi_throughput(
    dynamodb_client_no_validation, unique_table_name, label, body, expected
):
    message = refused_create(dynamodb_client_no_validation, unique_table_name, **body)
    assert "should not be specified for index" not in message
    if expected is not None:
        assert message == expected


def test_an_lsi_shape_fault_comes_before_a_gsi_shape_fault(dynamodb_client_no_validation, unique_table_name):
    """ExtendDB and DynamoDB word it differently; both name the second element."""
    body = with_lsi([hash_("pk"), hash_("l")], gsi_keys=[range_("g")])
    message = refused_create(dynamodb_client_no_validation, unique_table_name, **body)
    assert "second KeySchemaElement is not a RANGE" in message
