# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""A CreateTable key attribute name of a bad length (#1922).

DynamoDB refuses a key attribute name that is empty or longer than 255
characters with one constraint clause per name, in this order: the key
schema of each global secondary index, the table's key schema, the
attribute definitions, then the key schema of each local secondary index.
The order the request writes the members in does not change it, and the
message lists at most 10 clauses. The length is counted in characters. A
table name of a bad length is answered alone, before these clauses. The
clauses come before the billing checks, a tag key that reads ``aws:`` once
U+017F is read as ``s``, a key with no definition and a third key schema
element. Measured in us-east-1 on 2026-12-15, each request twice.

Dual-target against Amazon DynamoDB and ExtendDB.
"""

from __future__ import annotations

import pytest
from botocore.exceptions import ClientError

LONG = "Member must have length less than or equal to 255"
SHORT = "Member must have length greater than or equal to 1"
K256 = "k" * 256
# Eleven names of 256 characters: "a" repeated, then "b", up to "k".
ELEVEN = [chr(ord("a") + n) * 256 for n in range(11)]


def key(name, key_type="HASH"):
    return {"AttributeName": name, "KeyType": key_type}


def defs(*names):
    return [{"AttributeName": n, "AttributeType": "S"} for n in names]


def index(name, *keys):
    return {"IndexName": name, "KeySchema": list(keys), "Projection": {"ProjectionType": "ALL"}}


def ks(n):
    return f"keySchema.{n}.member.attributeName"


def ad(n):
    return f"attributeDefinitions.{n}.member.attributeName"


def gsi(i, n):
    return f"globalSecondaryIndexes.{i}.member.{ks(n)}"


def lsi(i, n):
    return f"localSecondaryIndexes.{i}.member.{ks(n)}"


def refusal(*clauses):
    """DynamoDB's message for `(value, path, constraint)` clauses."""
    count = len(clauses)
    listed = "; ".join(
        f"Value '{value}' at '{path}' failed to satisfy constraint: {constraint}"
        for value, path, constraint in clauses
    )
    return f"{count} validation error{'' if count == 1 else 's'} detected: {listed}"


TABLE_256 = {"KeySchema": [key(K256)], "AttributeDefinitions": defs(K256)}
ON_TABLE_256 = refusal((K256, ks(1), LONG), (K256, ad(1), LONG))

ROWS = [
    pytest.param(TABLE_256, ON_TABLE_256, id="the_row_of_1922"),
    pytest.param(
        {"KeySchema": [key("k" * 2000)], "AttributeDefinitions": defs("k" * 2000)},
        refusal(("k" * 2000, ks(1), LONG), ("k" * 2000, ad(1), LONG)),
        id="2000_characters",
    ),
    pytest.param(
        {"AttributeDefinitions": defs(K256), "KeySchema": [key(K256)]},
        ON_TABLE_256,
        id="definitions_written_first",
    ),
    pytest.param(
        {"KeySchema": [key("pk")], "AttributeDefinitions": defs("pk", K256)},
        refusal((K256, ad(2), LONG)),
        id="a_definition_only",
    ),
    pytest.param(
        {"KeySchema": [key("pk"), key(K256, "RANGE")], "AttributeDefinitions": defs("pk", K256)},
        refusal((K256, ks(2), LONG), (K256, ad(2), LONG)),
        id="a_sort_key",
    ),
    pytest.param(
        {
            "KeySchema": [key("pk")],
            "AttributeDefinitions": defs("pk", K256),
            "GlobalSecondaryIndexes": [index("gsi1922", key(K256))],
        },
        refusal((K256, gsi(1, 1), LONG), (K256, ad(2), LONG)),
        id="a_gsi_key",
    ),
    pytest.param(
        {**TABLE_256, "GlobalSecondaryIndexes": [index("gsi1922", key(K256))]},
        refusal((K256, gsi(1, 1), LONG), (K256, ks(1), LONG), (K256, ad(1), LONG)),
        id="a_gsi_key_before_the_tables",
    ),
    pytest.param(
        {
            "KeySchema": [key("pk")],
            "AttributeDefinitions": defs("pk", ELEVEN[0], ELEVEN[1]),
            "GlobalSecondaryIndexes": [
                index("gsi1922a", key(ELEVEN[0])),
                index("gsi1922b", key(ELEVEN[1])),
            ],
        },
        refusal(
            (ELEVEN[0], gsi(1, 1), LONG),
            (ELEVEN[1], gsi(2, 1), LONG),
            (ELEVEN[0], ad(2), LONG),
            (ELEVEN[1], ad(3), LONG),
        ),
        id="two_gsis",
    ),
    pytest.param(
        {
            "KeySchema": [key("pk"), key("sk", "RANGE")],
            "AttributeDefinitions": defs("pk", "sk", K256),
            "LocalSecondaryIndexes": [index("lsi1922", key("pk"), key(K256, "RANGE"))],
        },
        refusal((K256, ad(3), LONG), (K256, lsi(1, 2), LONG)),
        id="an_lsi_key_after_the_definitions",
    ),
    pytest.param(
        {"KeySchema": [key(ELEVEN[0])], "AttributeDefinitions": defs(*ELEVEN)},
        refusal(
            (ELEVEN[0], ks(1), LONG),
            *((name, ad(n + 1), LONG) for n, name in enumerate(ELEVEN[:9])),
        ),
        id="the_first_10_of_12_clauses",
    ),
    pytest.param(
        {"KeySchema": [key("\u00e9" * 256)], "AttributeDefinitions": defs("\u00e9" * 256)},
        refusal(("\u00e9" * 256, ks(1), LONG), ("\u00e9" * 256, ad(1), LONG)),
        id="256_characters_of_two_bytes",
    ),
    pytest.param(
        {"KeySchema": [key("")], "AttributeDefinitions": defs("")},
        refusal(("", ks(1), SHORT), ("", ad(1), SHORT)),
        id="an_empty_name",
    ),
    pytest.param(
        {"KeySchema": [key(K256)], "AttributeDefinitions": defs("pk")},
        refusal((K256, ks(1), LONG)),
        id="before_a_key_with_no_definition",
    ),
    pytest.param(
        {
            "KeySchema": [key(K256), key("a", "RANGE"), key("b", "RANGE")],
            "AttributeDefinitions": defs(K256, "a", "b"),
        },
        ON_TABLE_256,
        id="before_a_third_key_schema_element",
    ),
    pytest.param(
        {**TABLE_256, "ProvisionedThroughput": {"ReadCapacityUnits": 1, "WriteCapacityUnits": 1}},
        ON_TABLE_256,
        id="before_throughput_on_an_on_demand_table",
    ),
    pytest.param(
        {"BillingMode": "PROVISIONED", **TABLE_256},
        ON_TABLE_256,
        id="before_a_provisioned_table_without_throughput",
    ),
    pytest.param(
        {**TABLE_256, "Tags": [{"Key": "aw\u017f:x", "Value": "v"}]},
        ON_TABLE_256,
        id="before_a_tag_key_that_reads_aws",
    ),
    pytest.param(
        {"TableName": "t" * 256, **TABLE_256},
        refusal(("t" * 256, "tableName", LONG)),
        id="after_a_table_name_too_long",
    ),
    pytest.param(
        {"TableName": "ab", **TABLE_256},
        refusal(("ab", "tableName", "Member must have length greater than or equal to 3")),
        id="after_a_table_name_too_short",
    ),
]


@pytest.mark.parametrize("members, message", ROWS)
def test_a_key_attribute_name_of_a_bad_length_is_refused(
    dynamodb_client_no_validation, unique_table_name, members, message
):
    request = {"TableName": unique_table_name, "BillingMode": "PAY_PER_REQUEST", **members}
    with pytest.raises(ClientError) as ei:
        dynamodb_client_no_validation.create_table(**request)
    answer = ei.value.response
    assert (
        answer["ResponseMetadata"]["HTTPStatusCode"],
        answer["Error"]["Code"],
        answer["Error"]["Message"],
    ) == (400, "ValidationException", message)


def test_a_key_attribute_name_of_255_characters_is_served(create_and_cleanup_table):
    name = "k" * 255
    created = create_and_cleanup_table(KeySchema=[key(name)], AttributeDefinitions=defs(name))
    table = created["TableDescription"]
    assert (table["KeySchema"], table["AttributeDefinitions"]) == ([key(name)], defs(name))
