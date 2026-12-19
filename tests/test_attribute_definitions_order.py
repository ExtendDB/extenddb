# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""A table's AttributeDefinitions are listed by AttributeName (#2009).

Measured on Amazon DynamoDB in us-east-1 on 15 Dec 2026, each request on two
tables. The CreateTable answer, each DescribeTable while the table was CREATING
and once it was ACTIVE, the UpdateTable answer that adds an index with two new
definitions, and each DescribeTable after it list the definitions sorted by
AttributeName, whatever order the request gave. The sort compares the names'
UTF-16 code units: U+1F600, which UTF-16 writes as the surrogate pair D83D
DE00, sorts before U+FF21, which UTF-8 byte order puts first. An upper-case
letter sorts before its lower-case form, and `_` sorts between the two cases.
"""

from __future__ import annotations

import pytest


def defs(*pairs: tuple[str, str]) -> list[dict]:
    return [{"AttributeName": name, "AttributeType": kind} for name, kind in pairs]


def keys(hash_name: str, range_name: str | None = None) -> list[dict]:
    schema = [{"AttributeName": hash_name, "KeyType": "HASH"}]
    if range_name is not None:
        schema.append({"AttributeName": range_name, "KeyType": "RANGE"})
    return schema


def gsi(name: str, hash_name: str, range_name: str | None = None) -> dict:
    return {
        "IndexName": name,
        "KeySchema": keys(hash_name, range_name),
        "Projection": {"ProjectionType": "KEYS_ONLY"},
    }


ISSUE = {"KeySchema": keys("zeta", "alpha"), "GlobalSecondaryIndexes": [gsi("byMid", "mid")]}
ISSUE_SENT = defs(("zeta", "S"), ("alpha", "N"), ("mid", "S"))
ISSUE_BY_NAME = defs(("alpha", "N"), ("mid", "S"), ("zeta", "S"))

# Punctuation, digits, both cases (b and B differ only in case), U+00E9,
# U+FF21 and U+1F600, sent in an order no candidate sort gives.
NAMES_SENT = ["\U0001f600", "b", "-a", "Z", "\u00e9", "0a", "a", "\uff21", "_a", "B", ".a", "z", "9a", "A"]
NAMES_BY_NAME = ["-a", ".a", "0a", "9a", "A", "B", "Z", "_a", "a", "b", "z", "\u00e9", "\U0001f600", "\uff21"]
NAMES = {
    "KeySchema": keys("z", "A"),
    "GlobalSecondaryIndexes": [
        gsi("idx1", "b", "B"),
        gsi("idx2", "a", "Z"),
        gsi("idx3", "_a", "-a"),
        gsi("idx4", ".a", "0a"),
        gsi("idx5", "9a", "\u00e9"),
        gsi("idx6", "\uff21", "\U0001f600"),
    ],
}

ROWS = [
    pytest.param(ISSUE_SENT, ISSUE, ISSUE_BY_NAME, id="zeta-alpha-mid"),
    pytest.param(defs(("mid", "S"), ("alpha", "N"), ("zeta", "S")), ISSUE, ISSUE_BY_NAME, id="mid-alpha-zeta"),
    pytest.param(
        defs(*((name, "S") for name in NAMES_SENT)),
        NAMES,
        defs(*((name, "S") for name in NAMES_BY_NAME)),
        id="utf16-code-unit-order",
    ),
]


@pytest.mark.parametrize(("definitions", "shape", "expected"), ROWS)
def test_create_and_describe_list_the_definitions_by_name(
    create_and_cleanup_table, dynamodb_client, unique_table_name, definitions, shape, expected
):
    created = create_and_cleanup_table(AttributeDefinitions=definitions, **shape)
    assert created["TableDescription"]["AttributeDefinitions"] == expected
    table = dynamodb_client.describe_table(TableName=unique_table_name)["Table"]
    assert table["AttributeDefinitions"] == expected


def test_update_table_lists_the_merged_definitions_by_name(
    create_and_cleanup_table, dynamodb_client, unique_table_name
):
    create_and_cleanup_table(AttributeDefinitions=ISSUE_SENT, **ISSUE)
    updated = dynamodb_client.update_table(
        TableName=unique_table_name,
        AttributeDefinitions=defs(("nu", "S"), ("beta", "S")),
        GlobalSecondaryIndexUpdates=[{"Create": gsi("byNuBeta", "nu", "beta")}],
    )
    expected = defs(("alpha", "N"), ("beta", "S"), ("mid", "S"), ("nu", "S"), ("zeta", "S"))
    assert updated["TableDescription"]["AttributeDefinitions"] == expected
    table = dynamodb_client.describe_table(TableName=unique_table_name)["Table"]
    assert table["AttributeDefinitions"] == expected
