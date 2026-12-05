# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""A key schema that names one attribute in two elements (#1509).

DynamoDB answers ``ValidationException`` ``The KeySchema contains multiple
key attributes with the same name``, with no ``One or more parameter values
were invalid:`` prefix, on CreateTable (table and GSI key schemas) and on an
UpdateTable GSI ``Create``. Rows measured twice each in us-east-1 on
2026-11-25. Two rows send an extra definition, measured by a reviewer on
2026-12-04. The CreateTable ``table`` row sends an unused ``x``: with
``[pk HASH, pk HASH]`` and only ``pk`` defined the service answers the
missing-definition sentence. The UpdateTable ``hash_range_on_one_of_three``
row sends ``pk``: with only ``a`` and ``b`` defined the service answers the
missing-definition sentence. In both cases ExtendDB answers the sentence
above.

A billing fault answers before the repeated-name rule, a key with no
definition and an unused definition (measured in us-east-1 on 2026-12-05,
2 of 2 each).
"""

from __future__ import annotations

import pytest
from botocore.exceptions import ClientError

SENTENCE = "The KeySchema contains multiple key attributes with the same name"


def hash_(name):
    return {"AttributeName": name, "KeyType": "HASH"}


def range_(name):
    return {"AttributeName": name, "KeyType": "RANGE"}


def defs(*names):
    return [{"AttributeName": n, "AttributeType": "S"} for n in names]


def gsi(keys):
    return {
        "IndexName": "gsi1509",
        "KeySchema": keys,
        "Projection": {"ProjectionType": "KEYS_ONLY"},
    }


def refused(call):
    with pytest.raises(ClientError) as ei:
        call()
    err = ei.value.response["Error"]
    assert err["Code"] == "ValidationException"
    return err["Message"]


CREATE_TABLE = [
    # The unused definition "x" matters: with only "pk" defined the service
    # answers "Invalid KeySchema: Some index key attribute have no
    # definition" instead (measured by a reviewer on 2026-12-04).
    ("table", [hash_("pk"), hash_("pk")], None, ["pk", "x"]),
    ("gsi_same", [hash_("pk")], [hash_("g"), hash_("g")], ["pk", "g"]),
    (
        "gsi_hash_twice_then_range",
        [hash_("pk")],
        [hash_("a"), hash_("b"), hash_("b"), range_("c")],
        ["pk", "a", "b", "c"],
    ),
    (
        "gsi_hash_and_range_on_one_of_three",
        [hash_("pk")],
        [hash_("a"), hash_("b"), range_("a")],
        ["pk", "a", "b"],
    ),
]


@pytest.mark.parametrize("label,table_keys,gsi_keys,names", CREATE_TABLE, ids=[r[0] for r in CREATE_TABLE])
def test_create_table_refuses_a_key_schema_naming_an_attribute_twice(
    dynamodb_client, unique_table_name, label, table_keys, gsi_keys, names
):
    kwargs = {
        "TableName": unique_table_name,
        "BillingMode": "PAY_PER_REQUEST",
        "AttributeDefinitions": defs(*names),
        "KeySchema": table_keys,
    }
    if gsi_keys is not None:
        kwargs["GlobalSecondaryIndexes"] = [gsi(gsi_keys)]
    assert refused(lambda: dynamodb_client.create_table(**kwargs)) == SENTENCE


UPDATE_TABLE = [
    ("g_twice_other_definitions", [hash_("g"), hash_("g")], ["x", "y"]),
    ("g_twice_same_definitions", [hash_("g"), hash_("g")], ["x", "x"]),
    # "pk" is defined too: with only "a" and "b" the service answers the
    # missing-definition sentence (measured by a reviewer on 2026-12-04).
    ("hash_range_on_one_of_three", [hash_("a"), hash_("b"), range_("a")], ["pk", "a", "b"]),
    ("three_definitions", [hash_("g"), hash_("h"), range_("g")], ["x", "y", "z"]),
]


@pytest.mark.parametrize("label,keys,names", UPDATE_TABLE, ids=[r[0] for r in UPDATE_TABLE])
def test_update_table_gsi_create_refuses_a_key_schema_naming_an_attribute_twice(
    dynamodb_client, create_and_cleanup_table, label, keys, names
):
    name = create_and_cleanup_table()["TableDescription"]["TableName"]
    message = refused(
        lambda: dynamodb_client.update_table(
            TableName=name,
            AttributeDefinitions=defs(*names),
            GlobalSecondaryIndexUpdates=[{"Create": gsi(keys)}],
        )
    )
    assert message == SENTENCE


BILLING = (
    "One or more parameter values were invalid: ProvisionedThroughput should "
    "not be specified for index: gsi1509 when BillingMode is PAY_PER_REQUEST"
)

BILLING_BESIDE = [
    ("repeated_name", [hash_("g"), hash_("g")], ["pk", "g"]),
    ("key_with_no_definition", [hash_("g")], ["pk"]),
    ("unused_definition", [hash_("g")], ["pk", "g", "extra"]),
]


@pytest.mark.parametrize("label,gsi_keys,names", BILLING_BESIDE, ids=[r[0] for r in BILLING_BESIDE])
def test_create_table_answers_a_gsi_billing_fault_first(
    dynamodb_client, unique_table_name, label, gsi_keys, names
):
    index = gsi(gsi_keys)
    index["ProvisionedThroughput"] = {"ReadCapacityUnits": 1, "WriteCapacityUnits": 1}
    assert (
        refused(
            lambda: dynamodb_client.create_table(
                TableName=unique_table_name,
                BillingMode="PAY_PER_REQUEST",
                AttributeDefinitions=defs(*names),
                KeySchema=[hash_("pk")],
                GlobalSecondaryIndexes=[index],
            )
        )
        == BILLING
    )
