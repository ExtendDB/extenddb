# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""A vector index projects at most 20 attributes.

DynamoDB counts the names of an index's ``NonKeyAttributes``, its vector
attribute and its ``INLINE_FILTER`` elements, each name once, and no ``HASH``
element. Over 20 it refuses CreateTable and an UpdateTable index ``Create``
with ``ValidationException`` and the count of the first index over the limit.
The rows that pair the count with another fault give the answer the service
reports first, and the UpdateTable rows with no index over the limit hold the
order of the rules around the count. Every row was measured twice in us-east-1
on 2026-12-15, and the two rows beside the budget of 100 projected attributes
on 2026-12-17.

Requests are raw JSON (a client library may not model VectorIndexes). A row
is skipped on a backend that refuses vector indexes before these checks.
"""

from __future__ import annotations

import pytest

import raw_signed_request
from search_vectors_wire import INDEX_NOT_SUPPORTED, expect_vectors, wait_active

INVALID = "One or more parameter values were invalid: "
PER_REQUEST = f"{INVALID}Vector indexes are only supported for PAY_PER_REQUEST tables"
PER_REQUEST_MODE = f"{INVALID}Tables with vector indexes must be in PAY_PER_REQUEST mode"
UNDEFINED_FILTER = f"{INVALID}One element in SearchSchema is not defined in attribute definitions"
PROVISIONED = {
    "BillingMode": "PROVISIONED",
    "ProvisionedThroughput": {"ReadCapacityUnits": 1, "WriteCapacityUnits": 1},
}


def over(count):
    return (
        f"{INVALID}Number of projected attributes for a vector index exceeds limit of 20, "
        f"number of projected attributes:{count}"
    )


def member(path, value, constraint):
    """The member constraint text for ``value`` (``None`` for a missing member) at ``path``."""
    shown = "null" if value is None else f"'{value}'"
    return f"1 validation error detected: Value {shown} at '{path}' failed to satisfy constraint: {constraint}"


AT_LEAST_ONE = "Member must have value greater than or equal to 1"
NOT_NULL = "Member must not be null"
SHORT_NAME = "Member must have length greater than or equal to 3"


def names(p, n):
    return [f"v{p}-{i}" for i in range(n)]


def vector(p, projected, schema=None, **extra):
    """Index ``vectors-<p>`` on ``emb<p>``. ``projected`` is a list of names or
    a count of names ``v<p>-0`` onwards."""
    if isinstance(projected, int):
        projected = names(p, projected)
    index = {
        "IndexName": f"vectors-{p}",
        "VectorAttribute": {"AttributeName": f"emb{p}"},
        "Dimensions": 4,
        "DistanceFunction": "COSINE",
        "Projection": {"ProjectionType": "INCLUDE", "NonKeyAttributes": projected},
        **extra,
    }
    if schema:
        index["SearchSchema"] = schema
    return index


def no_projection(p):
    index = vector(p, 1)
    del index["Projection"]
    return index


def with_projection(p, kind, projected=()):
    """Index ``vectors-<p>`` with ``ProjectionType`` ``kind`` and the names ``projected``."""
    shape = {"ProjectionType": kind}
    if projected:
        shape["NonKeyAttributes"] = list(projected)
    return vector(p, 0, Projection=shape)


def filter_(name):
    return {"AttributeName": name, "SearchSchemaElementType": "INLINE_FILTER"}


def hash_(name):
    return {"AttributeName": name, "SearchSchemaElementType": "HASH"}


def table(indexes, defs=(), **extra):
    return {
        "AttributeDefinitions": [{"AttributeName": n, "AttributeType": "S"} for n in ("pk", *defs)],
        "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
        "BillingMode": "PAY_PER_REQUEST",
        "VectorIndexes": indexes,
        **extra,
    }


def gsi(name, projection):
    return {
        "IndexName": name,
        "KeySchema": [{"AttributeName": "gsi", "KeyType": "HASH"}],
        "Projection": projection,
    }


FOUR_FILTERS = [filter_(f"f{i}") for i in range(4)]
FOUR_DEFS = tuple(f"f{i}" for i in range(4))
NINETEEN = tuple(f"f{i}" for i in range(19))
# UpdateTable: a first Create that counts 21, and a GSI Create beside it.
FIRST = {"Create": vector(0, 20)}
GSI_CREATE = {"Create": gsi("gsi1", {"ProjectionType": "KEYS_ONLY"})}
GSI_DEFS = [{"AttributeName": "gsi", "AttributeType": "S"}]
# Five GSIs that project 20 names each: 100, the budget of projected attributes
# across all indexes.
FIVE_GSIS = [
    gsi(f"idx{i}", {"ProjectionType": "INCLUDE", "NonKeyAttributes": [f"g{i}-{j}" for j in range(20)]})
    for i in range(5)
]
# The table an UpdateTable row goes to, created first under the row's name.
TABLE_FIRST = {
    "update_before_budget": {
        "AttributeDefinitions": [{"AttributeName": n, "AttributeType": "S"} for n in ("pk", "gsi")],
        "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
        "BillingMode": "PAY_PER_REQUEST",
        "GlobalSecondaryIndexes": FIVE_GSIS,
    },
}

# (label, operation, body without TableName, expected message or None if served)
ROWS = [
    ("one_index_20_names", "CreateTable", table([vector(0, 20)]), over(21)),
    ("five_indexes_20_names", "CreateTable", table([vector(p, 20) for p in range(5)]), over(21)),
    (
        "19_names_and_a_filter",
        "CreateTable",
        table([vector(0, 19, [filter_("tier")])], ("tier",)),
        over(21),
    ),
    (
        "first_index_over_is_named",
        "CreateTable",
        table([vector(0, 20), vector(1, 20, FOUR_FILTERS)], FOUR_DEFS),
        over(21),
    ),
    (
        "first_index_over_is_named_25",
        "CreateTable",
        table([vector(0, 20, FOUR_FILTERS), vector(1, 20)], FOUR_DEFS),
        over(25),
    ),
    ("table_key_projected", "CreateTable", table([vector(0, names(0, 19) + ["pk"])]), over(21)),
    # A PROVISIONED table's billing fault comes after the count: these indexes count 20.
    (
        "hash_element_not_counted",
        "CreateTable",
        table([vector(0, 19, [hash_("tenant")])], ("tenant",), **PROVISIONED),
        PER_REQUEST,
    ),
    (
        "projected_filter_counted_once",
        "CreateTable",
        table([vector(0, names(0, 18) + ["tier"], [filter_("tier")])], ("tier",), **PROVISIONED),
        PER_REQUEST,
    ),
    (
        "projected_vector_attribute_counted_once",
        "CreateTable",
        table([vector(0, names(0, 19) + ["emb0"])], **PROVISIONED),
        PER_REQUEST,
    ),
    # Faults the service reports before the count.
    (
        "index_name_first",
        "CreateTable",
        table([vector(0, 20, IndexName="ab")]),
        "1 validation error detected: Value 'ab' at 'vectorIndexes.1.member.indexName' failed "
        "to satisfy constraint: Member must have length greater than or equal to 3",
    ),
    (
        "dimensions_zero_first",
        "CreateTable",
        table([vector(0, 20, Dimensions=0)]),
        "1 validation error detected: Value '0' at 'vectorIndexes.1.member.dimensions' failed "
        "to satisfy constraint: Member must have value greater than or equal to 1",
    ),
    (
        "undefined_filter_attribute_first",
        "CreateTable",
        table([vector(0, 19, [filter_("tier")])]),
        UNDEFINED_FILTER,
    ),
    (
        "dimensions_above_4096_first",
        "CreateTable",
        table([vector(0, 20, Dimensions=4097)]),
        f"{INVALID}Number of dimensions must be between 1 and 4096 inclusive.",
    ),
    (
        "19_filters_first",
        "CreateTable",
        table([vector(0, 1, [filter_(n) for n in NINETEEN])], NINETEEN),
        f"{INVALID}Value '19' at 'SearchSchema' failed to satisfy constraint: Member must "
        "have INLINE_FILTER count less than or equal to 18",
    ),
    (
        "two_hash_elements_first",
        "CreateTable",
        table([vector(0, 20, [hash_("ta"), hash_("tb")])], ("ta", "tb")),
        f"{INVALID}Value '2' at 'SearchSchema' failed to satisfy constraint: Member must "
        "have HASH count less than or equal to 1",
    ),
    (
        "gsi_projection_first",
        "CreateTable",
        table(
            [vector(0, 20)],
            ("gsi",),
            GlobalSecondaryIndexes=[gsi("idx", {"ProjectionType": "INCLUDE"})],
        ),
        f"{INVALID}ProjectionType is INCLUDE, but NonKeyAttributes is not specified",
    ),
    (
        "gsi_throughput_first",
        "CreateTable",
        table(
            [vector(0, 20)],
            ("gsi",),
            GlobalSecondaryIndexes=[gsi("gsi1", {"ProjectionType": "KEYS_ONLY"})],
            **PROVISIONED,
        ),
        f"{INVALID}ProvisionedThroughput is not specified for index: gsi1",
    ),
    # The member constraints of a later index.
    (
        "second_index_dimensions_zero_first",
        "CreateTable",
        table([vector(0, 20), vector(1, 1, Dimensions=0)]),
        member("vectorIndexes.2.member.dimensions", "0", AT_LEAST_ONE),
    ),
    (
        "second_index_projection_missing_first",
        "CreateTable",
        table([vector(0, 20), no_projection(1)]),
        member("vectorIndexes.2.member.projection", None, NOT_NULL),
    ),
    (
        "second_index_name_first",
        "CreateTable",
        table([vector(0, 20), vector(1, 1, IndexName="vx")]),
        member("vectorIndexes.2.member.indexName", "vx", SHORT_NAME),
    ),
    (
        "second_index_member_before_first_index_shape",
        "CreateTable",
        table([vector(0, 1, Dimensions=4097), vector(1, 1, Dimensions=0)]),
        member("vectorIndexes.2.member.dimensions", "0", AT_LEAST_ONE),
    ),
    # Faults the service reports after the count.
    ("before_billing_mode", "CreateTable", table([vector(0, 20)], **PROVISIONED), over(21)),
    # Names that differ only by case count apart.
    (
        "case_sensitive_names",
        "CreateTable",
        table([vector(0, names(0, 19) + ["V0-0"])], **PROVISIONED),
        over(21),
    ),
    ("before_index_count", "CreateTable", table([vector(p, 20) for p in range(6)]), over(21)),
    (
        "before_conflicting_dimensions",
        "CreateTable",
        table(
            [
                vector(0, 20),
                {
                    "IndexName": "vectors-1",
                    "VectorAttribute": {"AttributeName": "emb0"},
                    "Dimensions": 8,
                    "DistanceFunction": "COSINE",
                    "Projection": {"ProjectionType": "KEYS_ONLY"},
                },
            ]
        ),
        over(21),
    ),
    (
        "before_stream_specification",
        "CreateTable",
        table([vector(0, 20)], StreamSpecification={"StreamEnabled": True}),
        over(21),
    ),
    (
        "before_budget",
        "CreateTable",
        table([vector(0, 20)], ("gsi",), GlobalSecondaryIndexes=FIVE_GSIS),
        over(21),
    ),
    (
        "before_warm_throughput",
        "CreateTable",
        table([vector(0, 20)], WarmThroughput={"ReadUnitsPerSecond": 1, "WriteUnitsPerSecond": 1}),
        over(21),
    ),
    (
        "before_second_index_dimensions",
        "CreateTable",
        table([vector(0, 20), vector(1, 1, Dimensions=4097)]),
        over(21),
    ),
    (
        "before_second_index_hash_elements",
        "CreateTable",
        table([vector(0, 20), vector(1, 1, [hash_("ta"), hash_("tb")])], ("ta", "tb")),
        over(21),
    ),
    # UpdateTable, on a table that does not exist: these checks come first.
    ("update_20_names", "UpdateTable", {"VectorIndexUpdates": [{"Create": vector(0, 20)}]}, over(21)),
    (
        "update_undefined_filter_attribute_first",
        "UpdateTable",
        {"VectorIndexUpdates": [{"Create": vector(0, 19, [filter_("tier")])}]},
        UNDEFINED_FILTER,
    ),
    (
        "update_defined_vector_attribute_first",
        "UpdateTable",
        {
            "AttributeDefinitions": [{"AttributeName": "emb0", "AttributeType": "S"}],
            "VectorIndexUpdates": [{"Create": vector(0, 20)}],
        },
        f"{INVALID}Conflicting attribute definition for 'emb0'. An attribute cannot be "
        "defined in AttributeDefinitions when used as a VectorAttribute.",
    ),
    (
        "update_before_one_action_rule",
        "UpdateTable",
        {"VectorIndexUpdates": [{"Create": vector(0, 20)}, {"Create": vector(1, 1)}]},
        over(21),
    ),
    (
        "update_second_create_before_one_action_rule",
        "UpdateTable",
        {"VectorIndexUpdates": [{"Create": vector(1, 1)}, {"Create": vector(0, 20)}]},
        over(21),
    ),
    (
        "update_second_create_dimensions_zero_first",
        "UpdateTable",
        {"VectorIndexUpdates": [FIRST, {"Create": vector(1, 1, Dimensions=0)}]},
        member("vectorIndexUpdates.2.member.create.dimensions", "0", AT_LEAST_ONE),
    ),
    (
        "update_second_create_projection_missing_first",
        "UpdateTable",
        {"VectorIndexUpdates": [FIRST, {"Create": no_projection(1)}]},
        member("vectorIndexUpdates.2.member.create.projection", None, NOT_NULL),
    ),
    (
        "update_second_create_name_first",
        "UpdateTable",
        {"VectorIndexUpdates": [FIRST, {"Create": vector(1, 1, IndexName="vx")}]},
        member("vectorIndexUpdates.2.member.create.indexName", "vx", SHORT_NAME),
    ),
    (
        "update_second_delete_name_first",
        "UpdateTable",
        {"VectorIndexUpdates": [FIRST, {"Delete": {"IndexName": "vx"}}]},
        member("vectorIndexUpdates.2.member.delete.indexName", "vx", SHORT_NAME),
    ),
    (
        "update_gsi_create_name_first",
        "UpdateTable",
        {
            "AttributeDefinitions": GSI_DEFS,
            "GlobalSecondaryIndexUpdates": [{"Create": gsi("ab", {"ProjectionType": "KEYS_ONLY"})}],
            "VectorIndexUpdates": [FIRST],
        },
        member("globalSecondaryIndexUpdates.1.member.create.indexName", "ab", SHORT_NAME),
    ),
    (
        "update_throughput_member_first",
        "UpdateTable",
        {
            "ProvisionedThroughput": {"ReadCapacityUnits": 0, "WriteCapacityUnits": 1},
            "VectorIndexUpdates": [FIRST],
        },
        member("provisionedThroughput.readCapacityUnits", "0", AT_LEAST_ONE),
    ),
    (
        "update_provisioned_without_throughput_first",
        "UpdateTable",
        {"BillingMode": "PROVISIONED", "VectorIndexUpdates": [FIRST]},
        f"{INVALID}ProvisionedThroughput must be specified when BillingMode is PROVISIONED",
    ),
    (
        "update_provisioned_switch_first",
        "UpdateTable",
        {**PROVISIONED, "VectorIndexUpdates": [FIRST]},
        PER_REQUEST_MODE,
    ),
    (
        "update_gsi_undefined_key_first",
        "UpdateTable",
        {"GlobalSecondaryIndexUpdates": [GSI_CREATE], "VectorIndexUpdates": [FIRST]},
        f"{INVALID}AttributeDefinitions is not specified for index: gsi1",
    ),
    (
        "update_gsi_index_named_twice_first",
        "UpdateTable",
        {
            "AttributeDefinitions": GSI_DEFS,
            "GlobalSecondaryIndexUpdates": [GSI_CREATE, {"Delete": {"IndexName": "gsi1"}}],
            "VectorIndexUpdates": [FIRST],
        },
        f"{INVALID}Only one global secondary index update per index is allowed simultaneously. "
        "Index: gsi1",
    ),
    (
        "update_projection_all_first",
        "UpdateTable",
        {"VectorIndexUpdates": [{"Create": with_projection(0, "ALL", names(0, 20))}]},
        f"{INVALID}ProjectionType is ALL, but NonKeyAttributes is specified",
    ),
    (
        "update_projection_keys_only_first",
        "UpdateTable",
        {"VectorIndexUpdates": [{"Create": with_projection(0, "KEYS_ONLY", names(0, 20))}]},
        f"{INVALID}ProjectionType is KEYS_ONLY, but NonKeyAttributes is specified",
    ),
    # UpdateTable: these come after the count.
    (
        "update_before_gsi_create",
        "UpdateTable",
        {
            "AttributeDefinitions": GSI_DEFS,
            "GlobalSecondaryIndexUpdates": [GSI_CREATE],
            "VectorIndexUpdates": [FIRST],
        },
        over(21),
    ),
    (
        "update_before_gsi_delete",
        "UpdateTable",
        {
            "GlobalSecondaryIndexUpdates": [{"Delete": {"IndexName": "gsi1"}}],
            "VectorIndexUpdates": [FIRST],
        },
        over(21),
    ),
    (
        "update_before_second_create_dimensions",
        "UpdateTable",
        {"VectorIndexUpdates": [FIRST, {"Create": vector(1, 1, Dimensions=4097)}]},
        over(21),
    ),
    (
        "update_before_stream_specification",
        "UpdateTable",
        {"StreamSpecification": {"StreamEnabled": True}, "VectorIndexUpdates": [FIRST]},
        over(21),
    ),
    # On a table whose GSIs project 100 names (TABLE_FIRST).
    ("update_before_budget", "UpdateTable", {"VectorIndexUpdates": [FIRST]}, over(21)),
    # UpdateTable with no index over the limit: the order of the rules around the count.
    (
        "update_projection_all",
        "UpdateTable",
        {"VectorIndexUpdates": [{"Create": with_projection(0, "ALL", ["v0-0"])}]},
        f"{INVALID}ProjectionType is ALL, but NonKeyAttributes is specified",
    ),
    (
        "update_projection_include_without_names",
        "UpdateTable",
        {"VectorIndexUpdates": [{"Create": with_projection(0, "INCLUDE")}]},
        f"{INVALID}ProjectionType is INCLUDE, but NonKeyAttributes is not specified",
    ),
    (
        "update_provisioned_before_dimensions",
        "UpdateTable",
        {
            "BillingMode": "PROVISIONED",
            "VectorIndexUpdates": [{"Create": vector(0, 1, Dimensions=4097)}],
        },
        f"{INVALID}ProvisionedThroughput must be specified when BillingMode is PROVISIONED",
    ),
    (
        "update_provisioned_switch_before_dimensions",
        "UpdateTable",
        {**PROVISIONED, "VectorIndexUpdates": [{"Create": vector(0, 1, Dimensions=4097)}]},
        PER_REQUEST_MODE,
    ),
    (
        "update_provisioned_switch_before_projection_type",
        "UpdateTable",
        {**PROVISIONED, "VectorIndexUpdates": [{"Create": with_projection(0, "ALL", ["v0-0"])}]},
        PER_REQUEST_MODE,
    ),
    (
        "update_provisioned_switch_beside_delete",
        "UpdateTable",
        {**PROVISIONED, "VectorIndexUpdates": [{"Delete": {"IndexName": "vectors-0"}}]},
        PER_REQUEST_MODE,
    ),
    (
        "update_gsi_undefined_key_before_provisioned_switch",
        "UpdateTable",
        {**PROVISIONED, "GlobalSecondaryIndexUpdates": [GSI_CREATE], "VectorIndexUpdates": [{"Create": vector(0, 1)}]},
        f"{INVALID}AttributeDefinitions is not specified for index: gsi1",
    ),
    (
        "update_gsi_create_name_before_dimensions",
        "UpdateTable",
        {
            "AttributeDefinitions": GSI_DEFS,
            "GlobalSecondaryIndexUpdates": [{"Create": gsi("ab", {"ProjectionType": "KEYS_ONLY"})}],
            "VectorIndexUpdates": [{"Create": vector(0, 1, Dimensions=4097)}],
        },
        member("globalSecondaryIndexUpdates.1.member.create.indexName", "ab", SHORT_NAME),
    ),
    (
        "update_second_member_before_first_shape",
        "UpdateTable",
        {
            "VectorIndexUpdates": [
                {"Create": vector(0, 1, Dimensions=4097)},
                {"Create": vector(1, 1, Dimensions=0)},
            ]
        },
        member("vectorIndexUpdates.2.member.create.dimensions", "0", AT_LEAST_ONE),
    ),
    # Four indexes of exactly 20: served.
    (
        "four_indexes_at_20",
        "CreateTable",
        table(
            [
                vector(0, 19),
                vector(1, 18, [filter_("tier")]),
                vector(2, 19, [hash_("tenant")]),
                vector(3, names(3, 18) + ["tier"], [filter_("tier")]),
            ],
            ("tier", "tenant"),
        ),
        None,
    ),
]


@pytest.fixture()
def name(dynamodb_client, unique_table_name):
    """A fresh table name. A table created under it is deleted afterwards."""
    yield unique_table_name
    status, _ = raw_signed_request.client_post(
        dynamodb_client, "DescribeTable", {"TableName": unique_table_name}
    )
    if status == 200:
        wait_active(unique_table_name)
        try:
            dynamodb_client.delete_table(TableName=unique_table_name)
        except dynamodb_client.exceptions.ResourceNotFoundException:
            pass


@pytest.mark.parametrize("label,operation,body,expected", ROWS, ids=[r[0] for r in ROWS])
def test_vector_index_projection_limit(dynamodb_client, name, label, operation, body, expected):
    if label in TABLE_FIRST:
        status, answer = raw_signed_request.client_post(
            dynamodb_client, "CreateTable", {"TableName": name, **TABLE_FIRST[label]}
        )
        assert status == 200, answer
        wait_active(name)
    status, answer = raw_signed_request.client_post(
        dynamodb_client, operation, {"TableName": name, **body}
    )
    message = answer.get("message", answer.get("Message"))
    if (status, message) == (400, INDEX_NOT_SUPPORTED) and expect_vectors() is not True:
        pytest.skip("the target backend does not support vector indexes")
    if expected is None:
        assert status == 200, answer
        assert len(answer["TableDescription"]["VectorIndexes"]) == 4, answer
    else:
        error = answer.get("__type", "").rsplit("#", 1)[-1]
        assert (status, error, message) == (400, "ValidationException", expected), answer
