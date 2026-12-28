# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""The CreateTable byte bound of a key attribute name beside the vector index
checks (#2270).

DynamoDB answers ``Attribute name size has exceeded the maximum size (in
utf-8 bytes) of 255`` for a long table, LSI or GSI key before an empty
``VectorIndexes`` list, and for a long table key before the count of
attribute definitions beside that list. A long index key or ``SearchSchema``
name answers before the count of projected attributes that the vector index
projections take over 100, conflicting dimensions, a defined vector attribute
and an unused definition. The ``SearchSchema`` elements are checked one after
the other, each for a definition and then for the bound. Each row was sent to
the service in us-east-1 on 2026-12-18, twice.

Dual-target against Amazon DynamoDB and ExtendDB.
"""

from __future__ import annotations

import pytest

from test_key_attribute_name_bytes import BYTES, E, INVALID, projected, raw_answer, rng, search, table, vector
from test_key_attribute_name_length import index, key

UNDEFINED = f"{INVALID}One element in SearchSchema is not defined in attribute definitions"


def include_19(i, *schema):
    """A vector index ``vi<i>`` on ``emb<i>`` projecting ``v<i>_0`` to ``v<i>_18``."""
    projection = {"ProjectionType": "INCLUDE", "NonKeyAttributes": [f"v{i}_{j}" for j in range(19)]}
    return vector(*schema, IndexName=f"vi{i}", VectorAttribute={"AttributeName": f"emb{i}"}, Projection=projection)


def gsi_two(name):
    return projected(index("gs1", key(name)), "INCLUDE", "g0", "g1")


def five(*schema):
    return [include_19(0, *schema)] + [include_19(i) for i in range(1, 5)]


ROWS = [
    # An empty VectorIndexes list answers after the bound.
    pytest.param(table(key(E), names=[E], VectorIndexes=[]), BYTES, id="a_long_table_key"),
    pytest.param(table(key(E), names=[E, "spare"], VectorIndexes=[]), BYTES, id="a_long_table_key_and_a_spare_definition"),
    pytest.param(
        table(key("pk"), names=["pk", E], GlobalSecondaryIndexes=[index("gs1", key(E))], VectorIndexes=[]),
        BYTES,
        id="a_long_gsi_key",
    ),
    pytest.param(
        table(key("pk"), rng("sk"), names=["pk", "sk", E], LocalSecondaryIndexes=[index("ls1", key("pk"), rng(E))], VectorIndexes=[]),
        BYTES,
        id="a_long_lsi_key",
    ),
    pytest.param(
        table(key("pk"), names=["pk", "g"], GlobalSecondaryIndexes=[index("gs1", key("g"))], VectorIndexes=[]),
        f"{INVALID}List of VectorIndexes is empty",
        id="an_empty_list_without_a_long_name",
    ),
    # The budget of projected attributes, 2 GSI names and 5 vector indexes of 20.
    pytest.param(
        table(key("pk"), names=["pk", E], GlobalSecondaryIndexes=[gsi_two(E)], VectorIndexes=five()),
        BYTES,
        id="the_budget_beside_a_long_gsi_key",
    ),
    pytest.param(
        table(key("pk"), names=["pk", "g", E], GlobalSecondaryIndexes=[gsi_two("g")], VectorIndexes=five(search(E))),
        BYTES,
        id="the_budget_beside_a_long_search_schema_name",
    ),
    pytest.param(
        table(key("pk"), names=["pk", "g"], GlobalSecondaryIndexes=[gsi_two("g")], VectorIndexes=five()),
        f"{INVALID}Number of projected attributes in all indexes exceeds limit of 100, number of projected attributes:102",
        id="the_budget_without_a_long_name",
    ),
    # The vector index checks after the loop over the indexes.
    pytest.param(
        table(key("pk"), names=["pk", E], VectorIndexes=[vector(search(E), IndexName="vi0"), vector(IndexName="vi1", Dimensions=8)]),
        BYTES,
        id="dimensions_that_a_later_index_contradicts",
    ),
    pytest.param(
        table(key("pk"), names=["pk", E], VectorIndexes=[vector(IndexName="vi0"), vector(search(E), IndexName="vi1", Dimensions=8)]),
        BYTES,
        id="dimensions_that_the_long_index_contradicts",
    ),
    pytest.param(
        table(key("pk"), names=["pk", E, "spare"], GlobalSecondaryIndexes=[index("gs1", key(E))], VectorIndexes=[vector()]),
        BYTES,
        id="an_unused_definition_beside_a_long_gsi_key",
    ),
    # The SearchSchema elements in turn.
    pytest.param(
        table(key("pk"), names=["pk", E], VectorIndexes=[vector(search(E), search("t", "INLINE_FILTER"))]),
        BYTES,
        id="an_undefined_element_after_the_long_one",
    ),
    pytest.param(
        table(key("pk"), names=["pk", "h", E], VectorIndexes=[vector(search("h"), search(E, "INLINE_FILTER"), search("t", "INLINE_FILTER"))]),
        BYTES,
        id="an_undefined_filter_after_a_long_filter",
    ),
    pytest.param(
        table(key("pk"), names=["pk", E], VectorIndexes=[vector(search("t"), search(E, "INLINE_FILTER"))]),
        UNDEFINED,
        id="an_undefined_element_before_the_long_one",
    ),
    pytest.param(
        table(
            key("pk"), names=["pk", E],
            VectorIndexes=[vector(search(E), IndexName="vi0"), vector(search("t"), IndexName="vi1", VectorAttribute={"AttributeName": "w"})],
        ),
        BYTES,
        id="an_undefined_element_in_a_later_index",
    ),
]


@pytest.mark.parametrize("members, message", ROWS)
def test_the_bound_beside_the_vector_index_checks(dynamodb_client_no_validation, unique_table_name, members, message):
    assert raw_answer(dynamodb_client_no_validation, unique_table_name, members) == (
        400, "ValidationException", message
    )
