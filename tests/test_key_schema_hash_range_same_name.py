# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""CreateTable key schema rows of #1073.

A secondary index key schema whose HASH and RANGE elements name one
attribute, in either order, gets ``Both the Hash Key and the Range Key
element in the KeySchema have the same name``. A table key schema of two
HASH elements gets ``Invalid KeySchema: The second KeySchemaElement is not a
RANGE key type``. Every row is a ``ValidationException`` measured twice in
us-east-1 on 2026-12-24, with the same answer both times. The rows beside
another fault pin where the index rule runs among the checks that were
already there.
"""

from __future__ import annotations

import pytest

from conftest import refused_create

SAME_NAME = "Both the Hash Key and the Range Key element in the KeySchema have the same name"
SECOND = "Invalid KeySchema: The second KeySchemaElement is not a RANGE key type"
COUNT = "Invalid KeySchema: Some index key attribute have no definition"
UNDEFINED = "One or more parameter values were invalid: Some index key attributes are not defined in AttributeDefinitions. Keys: "
UNDEFINED_LSI_KEY = UNDEFINED + "[l, pk], AttributeDefinitions: "
INCLUDE = "One or more parameter values were invalid: ProjectionType is INCLUDE, but NonKeyAttributes is not specified"
NO_RANGE = (
    "One or more parameter values were invalid: Table KeySchema does not have a range key, "
    "which is required when specifying a LocalSecondaryIndex"
)


def ks(*pairs):
    return [{"AttributeName": n, "KeyType": t} for n, t in pairs]


def defs(*names):
    return [{"AttributeName": n, "AttributeType": "S"} for n in names]


def index(name, keys, **members):
    return {"IndexName": name, "KeySchema": keys, "Projection": {"ProjectionType": "ALL"}, **members}


PK = ks(("pk", "HASH"))
PK_SK = ks(("pk", "HASH"), ("sk", "RANGE"))
GG = ks(("g", "HASH"), ("g", "RANGE"))
PP = ks(("pk", "HASH"), ("pk", "RANGE"))
ONE = {"ReadCapacityUnits": 1, "WriteCapacityUnits": 1}
PROVISIONED = {"BillingMode": "PROVISIONED", "ProvisionedThroughput": ONE}

ROWS = [
    ("table_hash_hash", ks(("pk", "HASH"), ("sk", "HASH")), ["pk", "sk"], {}, SECOND),
    (
        "table_hash_hash_beside_same_name_gsi",
        ks(("pk", "HASH"), ("sk", "HASH")),
        ["pk", "sk", "g"],
        {"GlobalSecondaryIndexes": [index("idx", GG)]},
        SECOND,
    ),
    ("gsi", PK, ["pk", "g"], {"GlobalSecondaryIndexes": [index("idx", GG)]}, SAME_NAME),
    (
        "gsi_range_first",
        PK,
        ["pk", "g"],
        {"GlobalSecondaryIndexes": [index("idx", ks(("g", "RANGE"), ("g", "HASH")))]},
        SAME_NAME,
    ),
    ("gsi_name_not_defined", PK, ["pk", "x"], {"GlobalSecondaryIndexes": [index("idx", GG)]}, SAME_NAME),
    (
        "gsi_include_without_non_key_attributes",
        PK,
        ["pk", "g"],
        {"GlobalSecondaryIndexes": [index("idx", GG, Projection={"ProjectionType": "INCLUDE"})]},
        SAME_NAME,
    ),
    (
        "gsi_after_an_index_of_the_same_name",
        PK,
        ["pk", "g", "h"],
        {"GlobalSecondaryIndexes": [index("idx", ks(("h", "HASH"))), index("idx", GG)]},
        SAME_NAME,
    ),
    (
        "gsi_before_a_shape_fault",
        PK,
        ["pk", "g", "h"],
        {"GlobalSecondaryIndexes": [index("ix1", GG), index("ix2", ks(("h", "RANGE")))]},
        SAME_NAME,
    ),
    (
        "gsi_before_a_gsi_without_throughput",
        PK,
        ["pk", "g", "h"],
        {
            "GlobalSecondaryIndexes": [index("ix1", GG, ProvisionedThroughput=ONE), index("ix2", ks(("h", "HASH")))],
            **PROVISIONED,
        },
        SAME_NAME,
    ),
    ("lsi", PK_SK, ["pk", "sk"], {"LocalSecondaryIndexes": [index("idx", PP)]}, SAME_NAME),
    (
        "lsi_range_first",
        PK_SK,
        ["pk", "sk"],
        {"LocalSecondaryIndexes": [index("idx", ks(("pk", "RANGE"), ("pk", "HASH")))]},
        SAME_NAME,
    ),
    (
        "lsi_on_another_hash_key",
        PK_SK,
        ["pk", "sk", "l"],
        {"LocalSecondaryIndexes": [index("idx", ks(("l", "HASH"), ("l", "RANGE")))]},
        SAME_NAME,
    ),
    (
        "lsi_include_without_non_key_attributes",
        PK_SK,
        ["pk", "sk"],
        {"LocalSecondaryIndexes": [index("idx", PP, Projection={"ProjectionType": "INCLUDE"})]},
        SAME_NAME,
    ),
    (
        "lsi_named_as_a_gsi",
        PK_SK,
        ["pk", "sk", "h"],
        {
            "GlobalSecondaryIndexes": [index("idx", ks(("h", "HASH")))],
            "LocalSecondaryIndexes": [index("idx", PP)],
        },
        SAME_NAME,
    ),
    (
        "lsi_beside_a_gsi_without_throughput",
        PK_SK,
        ["pk", "sk", "h"],
        {
            "GlobalSecondaryIndexes": [index("ix1", ks(("h", "HASH")))],
            "LocalSecondaryIndexes": [index("lx1", PP)],
            **PROVISIONED,
        },
        SAME_NAME,
    ),
    # Faults the service answers ahead of the rule.
    ("gsi_one_definition", PK, ["pk"], {"GlobalSecondaryIndexes": [index("idx", GG)]}, COUNT),
    (
        "gsi_name_defined_twice",
        PK,
        ["pk", "g", "g"],
        {"GlobalSecondaryIndexes": [index("idx", GG)]},
        "Attribute Name is duplicated: g",
    ),
    (
        "gsi_without_throughput",
        PK,
        ["pk", "g"],
        {"GlobalSecondaryIndexes": [index("idx", GG)], **PROVISIONED},
        "One or more parameter values were invalid: ProvisionedThroughput is not specified for index: idx",
    ),
    (
        "gsi_with_throughput_on_demand",
        PK,
        ["pk", "g"],
        {"GlobalSecondaryIndexes": [index("idx", GG, ProvisionedThroughput=ONE)]},
        "One or more parameter values were invalid: ProvisionedThroughput should not be specified for "
        "index: idx when BillingMode is PAY_PER_REQUEST",
    ),
    (
        "gsi_after_a_gsi_without_throughput",
        PK,
        ["pk", "g", "h"],
        {
            "GlobalSecondaryIndexes": [index("ix1", ks(("h", "HASH"))), index("ix2", GG, ProvisionedThroughput=ONE)],
            **PROVISIONED,
        },
        "One or more parameter values were invalid: ProvisionedThroughput is not specified for index: ix1",
    ),
    ("lsi_on_a_table_without_range_key", PK, ["pk", "x"], {"LocalSecondaryIndexes": [index("idx", PP)]}, NO_RANGE),
    # The faults of the LSIs answer ahead of a GSI rule.
    (
        "gsi_beside_an_lsi_on_a_table_without_range_key",
        PK,
        ["pk", "g", "l"],
        {
            "GlobalSecondaryIndexes": [index("idx", GG)],
            "LocalSecondaryIndexes": [index("lsi", ks(("pk", "HASH"), ("l", "RANGE")))],
        },
        NO_RANGE,
    ),
    (
        "gsi_beside_an_lsi_with_an_undefined_key",
        PK_SK,
        ["pk", "sk", "g"],
        {
            "GlobalSecondaryIndexes": [index("idx", GG)],
            "LocalSecondaryIndexes": [index("lsi", ks(("pk", "HASH"), ("l", "RANGE")))],
        },
        UNDEFINED_LSI_KEY + "[sk, pk, g]",
    ),
    (
        "gsi_with_throughput_on_demand_beside_an_lsi_with_an_undefined_key",
        PK_SK,
        ["pk", "sk", "g"],
        {
            "GlobalSecondaryIndexes": [index("idx", GG, ProvisionedThroughput=ONE)],
            "LocalSecondaryIndexes": [index("lsi", ks(("pk", "HASH"), ("l", "RANGE")))],
        },
        UNDEFINED_LSI_KEY + "[sk, pk, g]",
    ),
    (
        "gsi_beside_an_lsi_include_without_non_key_attributes",
        PK_SK,
        ["pk", "sk", "g", "l"],
        {
            "GlobalSecondaryIndexes": [index("idx", GG)],
            "LocalSecondaryIndexes": [
                index("lsi", ks(("pk", "HASH"), ("l", "RANGE")), Projection={"ProjectionType": "INCLUDE"})
            ],
        },
        INCLUDE,
    ),
    (
        "gsi_beside_two_lsis_of_one_name",
        PK_SK,
        ["pk", "sk", "g", "l"],
        {
            "GlobalSecondaryIndexes": [index("idx", GG)],
            "LocalSecondaryIndexes": [
                index("lsi", ks(("pk", "HASH"), ("l", "RANGE"))),
                index("lsi", ks(("pk", "HASH"), ("sk", "RANGE"))),
            ],
        },
        "One or more parameter values were invalid: Duplicate index name: lsi",
    ),
    (
        "gsi_named_as_an_lsi",
        PK_SK,
        ["pk", "sk", "g", "l"],
        {
            "GlobalSecondaryIndexes": [index("idx", GG)],
            "LocalSecondaryIndexes": [index("idx", ks(("pk", "HASH"), ("l", "RANGE")))],
        },
        SAME_NAME,
    ),
    # An LSI rule answers ahead of every GSI fault.
    *[
        (
            f"lsi_rule_ahead_of_gsi_{label}",
            PK_SK,
            ["pk", "sk", "h", "x"],
            {"GlobalSecondaryIndexes": [index("ix1", gsi_keys)], "LocalSecondaryIndexes": [index("idx", PP)]},
            SAME_NAME,
        )
        for label, gsi_keys in [
            ("range_only", ks(("h", "RANGE"))),
            ("range_then_hash", ks(("h", "RANGE"), ("x", "HASH"))),
            ("hash_twice", ks(("h", "HASH"), ("h", "HASH"))),
            ("five_hash", ks(*[(n, "HASH") for n in "abcde"])),
        ]
    ],
    (
        "lsi_rule_ahead_of_gsi_range_only_provisioned",
        PK_SK,
        ["pk", "sk", "h"],
        {
            "GlobalSecondaryIndexes": [index("ix1", ks(("h", "RANGE")), ProvisionedThroughput=ONE)],
            "LocalSecondaryIndexes": [index("idx", PP)],
            **PROVISIONED,
        },
        SAME_NAME,
    ),
    # The GSI billing check reads the GSIs up to the one that answers.
    (
        "gsi_rule_before_a_later_gsi_throughput",
        PK,
        ["pk", "g", "h"],
        {"GlobalSecondaryIndexes": [index("ix1", GG), index("ix2", ks(("h", "HASH")), ProvisionedThroughput=ONE)]},
        SAME_NAME,
    ),
    (
        "gsi_rule_before_a_later_gsi_with_an_undefined_key",
        PK,
        ["pk", "g"],
        {"GlobalSecondaryIndexes": [index("ix1", GG), index("ix2", ks(("h", "HASH")))]},
        SAME_NAME,
    ),
    (
        "lsi_rule_before_two_lsis_of_one_name",
        PK_SK,
        ["pk", "sk", "l"],
        {"LocalSecondaryIndexes": [index("idx", PP), index("idx", ks(("pk", "HASH"), ("l", "RANGE")))]},
        SAME_NAME,
    ),
    # The projection of an earlier index answers ahead of a later rule.
    (
        "gsi_after_a_gsi_include_without_non_key_attributes",
        PK,
        ["pk", "g", "h"],
        {
            "GlobalSecondaryIndexes": [
                index("ix1", ks(("h", "HASH")), Projection={"ProjectionType": "INCLUDE"}),
                index("ix2", GG),
            ]
        },
        INCLUDE,
    ),
    (
        "lsi_after_an_lsi_include_without_non_key_attributes",
        PK_SK,
        ["pk", "sk", "l"],
        {
            "LocalSecondaryIndexes": [
                index("ix1", ks(("pk", "HASH"), ("l", "RANGE")), Projection={"ProjectionType": "INCLUDE"}),
                index("ix2", PP),
            ]
        },
        INCLUDE,
    ),
    # The table key definitions answer ahead of an LSI rule, and a later
    # LSI's undefined key answers after it.
    ("lsi_table_key_undefined", PK_SK, ["sk", "x"], {"LocalSecondaryIndexes": [index("idx", PP)]},
     UNDEFINED + "[sk, pk], AttributeDefinitions: [sk, x]"),
    (
        "lsi_before_an_lsi_with_an_undefined_key",
        PK_SK,
        ["pk", "sk"],
        {"LocalSecondaryIndexes": [index("ix1", PP), index("ix2", ks(("pk", "HASH"), ("l", "RANGE")))]},
        SAME_NAME,
    ),
    (
        "gsi_after_a_gsi_with_an_undefined_key",
        PK,
        ["pk", "x"],
        {"GlobalSecondaryIndexes": [index("ix1", ks(("h", "HASH"))), index("ix2", GG)]},
        "One or more parameter values were invalid: Some index key attributes are not defined in "
        "AttributeDefinitions. Keys: [h], AttributeDefinitions: [x, pk]",
    ),
    (
        "lsi_after_an_lsi_with_an_undefined_key",
        PK_SK,
        ["pk", "sk"],
        {"LocalSecondaryIndexes": [index("ix1", ks(("pk", "HASH"), ("l", "RANGE"))), index("ix2", PP)]},
        "One or more parameter values were invalid: Some index key attributes are not defined in "
        "AttributeDefinitions. Keys: [l, pk], AttributeDefinitions: [sk, pk]",
    ),
    (
        "lsi_on_another_hash_key_after_an_lsi_with_an_undefined_key",
        PK_SK,
        ["pk", "sk"],
        {
            "LocalSecondaryIndexes": [
                index("ix1", ks(("pk", "HASH"), ("l", "RANGE"))),
                index("ix2", ks(("m", "HASH"), ("m", "RANGE"))),
            ]
        },
        "One or more parameter values were invalid: Some index key attributes are not defined in "
        "AttributeDefinitions. Keys: [l, pk], AttributeDefinitions: [sk, pk]",
    ),
]


@pytest.mark.parametrize("label,keys,names,members,expected", ROWS, ids=[r[0] for r in ROWS])
def test_create_table_key_schema_answer(dynamodb_client, unique_table_name, label, keys, names, members, expected):
    kwargs = {"BillingMode": "PAY_PER_REQUEST", "KeySchema": keys, "AttributeDefinitions": defs(*names), **members}
    assert refused_create(dynamodb_client, unique_table_name, **kwargs) == expected


SIX_LSIS = [index("lx0", PP)] + [index(f"lx{n}", ks(("pk", "HASH"), (n, "RANGE"))) for n in "abcde"]
COUNT_ROWS = [
    ("first_of_six_lsis", PK_SK, ["pk", "sk", *"abcde"], {"LocalSecondaryIndexes": SIX_LSIS}),
    ("first_of_six_lsis_on_a_table_without_range_key", PK, ["pk", *"abcde"], {"LocalSecondaryIndexes": SIX_LSIS}),
    (
        "gsi_beside_six_lsis",
        PK_SK,
        ["pk", "sk", "g", *"abcdef"],
        {
            "GlobalSecondaryIndexes": [index("idx", GG)],
            "LocalSecondaryIndexes": [index(f"lx{n}", ks(("pk", "HASH"), (n, "RANGE"))) for n in "abcdef"],
        },
    ),
]


@pytest.mark.parametrize("label,keys,names,members", COUNT_ROWS, ids=[r[0] for r in COUNT_ROWS])
def test_the_lsi_count_answers_ahead_of_the_rule(dynamodb_client, unique_table_name, label, keys, names, members):
    """The service answers `Number of LocalSecondaryIndexes exceeds per-table
    limit of 5`. ExtendDB words the count its own way (#1041), so the row
    checks the fault, not the text."""
    kwargs = {"BillingMode": "PAY_PER_REQUEST", "KeySchema": keys, "AttributeDefinitions": defs(*names), **members}
    message = refused_create(dynamodb_client, unique_table_name, **kwargs)
    assert message.startswith("One or more parameter values were invalid: "), message
    assert "LocalSecondaryIndexes" in message and "limit of 5" in message, message


def test_create_table_table_key_undefined_beside_same_name_gsi(dynamodb_client, unique_table_name):
    message = refused_create(
        dynamodb_client,
        unique_table_name,
        BillingMode="PAY_PER_REQUEST",
        KeySchema=PK,
        AttributeDefinitions=defs("g", "x"),
        GlobalSecondaryIndexes=[index("idx", GG)],
    )
    assert message.startswith(
        "One or more parameter values were invalid: Some index key attributes are not defined in "
        "AttributeDefinitions. Keys: [pk], AttributeDefinitions: ["
    ), message
