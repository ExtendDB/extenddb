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

A reviewer measured these rows against the service on 2026-12-08 (2 of 2
each): the table's key definitions are checked before a GSI's repeated-name
rule and the other indexes' definitions after it; an LSI or a GSI that
repeats a name answers the rule before its own shape checks, index by index;
and a key schema that repeats a name with more elements than definitions
answers ``Invalid KeySchema: Some index key attribute have no definition``
(an UpdateTable Create with no ``AttributeDefinitions`` at all answers
``One or more parameter values were invalid: AttributeDefinitions is not
specified for index: <name>``).

The service lists the names in the ``Keys:`` sentence in a different order
from this server (#554 covers it). The rows that carry a
list beside a second key or definition are checked up to ``Keys: [``; the
row with one table key and one definition is exact.
"""

from __future__ import annotations

import pytest
from botocore.exceptions import ClientError

from conftest import wait_for_active

SENTENCE = "The KeySchema contains multiple key attributes with the same name"
COUNT = "Invalid KeySchema: Some index key attribute have no definition"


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
    answer = ei.value.response
    status = answer["ResponseMetadata"]["HTTPStatusCode"]
    assert (status, answer["Error"]["Code"]) == (400, "ValidationException")
    return answer["Error"]["Message"]


def refused_create(client, table_name, **kwargs):
    """CreateTable that must be refused; a regression that creates the table
    must not leave it behind (the test then fails on the missing error)."""
    try:
        return refused(lambda: client.create_table(TableName=table_name, **kwargs))
    finally:
        try:
            # A table is CREATING right after CreateTable, and DeleteTable
            # refuses a CREATING table.
            wait_for_active(client, table_name)
            client.delete_table(TableName=table_name)
        except ClientError:
            pass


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
        "BillingMode": "PAY_PER_REQUEST",
        "AttributeDefinitions": defs(*names),
        "KeySchema": table_keys,
    }
    if gsi_keys is not None:
        kwargs["GlobalSecondaryIndexes"] = [gsi(gsi_keys)]
    assert refused_create(dynamodb_client, unique_table_name, **kwargs) == SENTENCE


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
        refused_create(
            dynamodb_client,
            unique_table_name,
            BillingMode="PAY_PER_REQUEST",
            AttributeDefinitions=defs(*names),
            KeySchema=[hash_("pk")],
            GlobalSecondaryIndexes=[index],
        )
        == BILLING
    )


UNDEFINED = (
    "One or more parameter values were invalid: Some index key attributes are "
    "not defined in AttributeDefinitions. Keys: [{key}], AttributeDefinitions: [{names}]"
)


class Prefix(str):
    """An expected answer that is checked up to the end of this text."""


UNDEFINED_PREFIX = Prefix(UNDEFINED.split("{key}")[0])

# (label, table keys, GSIs, LSIs, definitions, expected message)
ORDER = [
    # The table's key definitions come before a GSI's repeated-name rule.
    (
        "table_key_undefined_g",
        [hash_("pk")],
        [("gsi1509", [hash_("g"), hash_("g")])],
        [],
        ["g"],
        UNDEFINED.format(key="pk", names="g"),
    ),
    (
        "table_key_undefined_g_x",
        [hash_("pk")],
        [("gsi1509", [hash_("g"), hash_("g")])],
        [],
        ["g", "x"],
        UNDEFINED_PREFIX,
    ),
    (
        "table_key_undefined_g_x_y",
        [hash_("pk")],
        [("gsi1509", [hash_("g"), hash_("g")])],
        [],
        ["g", "x", "y"],
        UNDEFINED_PREFIX,
    ),
    (
        "table_sort_key_undefined",
        [hash_("pk"), range_("sk")],
        [("gsi1509", [hash_("g"), hash_("g")])],
        [],
        ["pk", "g"],
        UNDEFINED_PREFIX,
    ),
    # Another index's definitions come after the rule.
    (
        "other_gsi_key_undefined",
        [hash_("pk")],
        [("gsi1509", [hash_("g"), hash_("g")]), ("gsi1509b", [hash_("h")])],
        [],
        ["pk", "g"],
        SENTENCE,
    ),
    # The table's key definitions come before an LSI's rule too.
    (
        "lsi_pk_twice_table_sort_key_undefined",
        [hash_("pk"), range_("sk")],
        [],
        [("lsi1509", [hash_("pk"), hash_("pk")])],
        ["pk", "x"],
        UNDEFINED_PREFIX,
    ),
    # An LSI that repeats a name answers the rule before its shape checks.
    (
        "lsi_pk_twice",
        [hash_("pk"), range_("sk")],
        [],
        [("lsi1509", [hash_("pk"), hash_("pk")])],
        ["pk", "sk"],
        SENTENCE,
    ),
    (
        "lsi_s_twice",
        [hash_("pk"), range_("sk")],
        [],
        [("lsi1509", [hash_("s"), hash_("s")])],
        ["pk", "sk", "s"],
        SENTENCE,
    ),
    # A GSI that repeats a name answers the rule before its own shape checks.
    (
        "gsi_range_twice",
        [hash_("pk")],
        [("gsi1509", [range_("g"), range_("g")])],
        [],
        ["pk", "g"],
        SENTENCE,
    ),
    (
        "gsi_range_hash_hash",
        [hash_("pk")],
        [("gsi1509", [range_("a"), hash_("b"), hash_("a")])],
        [],
        ["pk", "a", "b"],
        SENTENCE,
    ),
    (
        "gsi_hash_range_hash",
        [hash_("pk")],
        [("gsi1509", [hash_("a"), range_("b"), hash_("a")])],
        [],
        ["pk", "a", "b"],
        SENTENCE,
    ),
    (
        "gsi_five_hash_one_repeated",
        [hash_("pk")],
        [("gsi1509", [hash_("a"), hash_("b"), hash_("c"), hash_("d"), hash_("a")])],
        [],
        ["pk", "a", "b", "c", "d"],
        SENTENCE,
    ),
    # The order runs index by index.
    (
        "repeated_gsi_then_shape_fault_gsi",
        [hash_("pk")],
        [("gsi1509", [hash_("g"), hash_("g")]), ("gsi1509b", [range_("h")])],
        [],
        ["pk", "g", "h"],
        SENTENCE,
    ),
    (
        "shape_fault_gsi_then_repeated_gsi",
        [hash_("pk")],
        [("gsi1509", [range_("h")]), ("gsi1509b", [hash_("g"), hash_("g")])],
        [],
        ["pk", "g", "h"],
        "One or more parameter values were invalid: Index KeySchema: "
        "The first KeySchemaElement is not a HASH type",
    ),
    # More key elements than definitions.
    (
        "table_pk_twice_no_definitions",
        [hash_("pk"), hash_("pk")],
        [],
        [],
        [],
        COUNT,
    ),
    (
        "gsi_g_twice_only_pk_defined",
        [hash_("pk")],
        [("gsi1509", [hash_("g"), hash_("g")])],
        [],
        ["pk"],
        COUNT,
    ),
]


@pytest.mark.parametrize(
    "label,table_keys,gsis,lsis,names,expected", ORDER, ids=[r[0] for r in ORDER]
)
def test_create_table_answers_in_the_order_the_service_does(
    dynamodb_client, unique_table_name, label, table_keys, gsis, lsis, names, expected
):
    kwargs = {
        "BillingMode": "PAY_PER_REQUEST",
        "AttributeDefinitions": defs(*names),
        "KeySchema": table_keys,
    }
    if gsis:
        kwargs["GlobalSecondaryIndexes"] = [
            {**gsi(keys), "IndexName": name} for name, keys in gsis
        ]
    if lsis:
        kwargs["LocalSecondaryIndexes"] = [
            {**gsi(keys), "IndexName": name} for name, keys in lsis
        ]
    message = refused_create(dynamodb_client, unique_table_name, **kwargs)
    if isinstance(expected, Prefix):
        assert message.startswith(expected), message
    else:
        assert message == expected


UPDATE_COUNT = [
    ("g_defined", [{"AttributeName": "g", "AttributeType": "S"}]),
    ("no_definitions_listed", []),
]


@pytest.mark.parametrize("label,definitions", UPDATE_COUNT, ids=[r[0] for r in UPDATE_COUNT])
def test_update_table_gsi_create_with_too_few_definitions(
    dynamodb_client, create_and_cleanup_table, label, definitions
):
    name = create_and_cleanup_table()["TableDescription"]["TableName"]
    message = refused(
        lambda: dynamodb_client.update_table(
            TableName=name,
            AttributeDefinitions=definitions,
            GlobalSecondaryIndexUpdates=[{"Create": gsi([hash_("g"), hash_("g")])}],
        )
    )
    assert message == COUNT


def test_update_table_gsi_create_with_no_attribute_definitions(
    dynamodb_client, create_and_cleanup_table
):
    name = create_and_cleanup_table()["TableDescription"]["TableName"]
    message = refused(
        lambda: dynamodb_client.update_table(
            TableName=name,
            GlobalSecondaryIndexUpdates=[{"Create": gsi([hash_("g"), hash_("g")])}],
        )
    )
    assert message == (
        "One or more parameter values were invalid: "
        "AttributeDefinitions is not specified for index: gsi1509"
    )
