# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""A CreateTable key attribute name of more than 255 UTF-8 bytes (#2270).

DynamoDB refuses a key attribute name of 255 characters or fewer and more
than 255 UTF-8 bytes with ``Attribute name size has exceeded the maximum size
(in utf-8 bytes) of 255``, in the key schema of the table, of a local or
global secondary index, and in a vector index ``SearchSchema``. A name of 255
bytes is served. A name of more than 255 characters gets the length clauses
instead.

The sentence comes after the member constraints (vector index ones and an
empty index key schema included), an attribute defined twice, the billing
checks, the shape of the table's key schema and a table key with no
definition. For a long table key it comes before every index check. For a
long index key it comes in that index's turn: the service takes the LSIs,
then the GSIs, then the vector indexes, each in request order. The faults of
the indexes before it, the count of LSIs and that index's key schema, key
definitions and throughput answer first, and so does a repeated name among
the indexes before it, each earlier index with its name before its
projection. That index's projection, an LSI hash key alone or one that
differs from the table's, every fault of a later index, the count of GSIs, a
name that the index or a later one repeats and the count of projected
attributes in all indexes answer after. It comes
before the stream specification, a vector attribute that is also defined, a
definition no key uses beside a vector index, and an existing table of the
same name. Each row was sent to the service in us-east-1 twice, on
2026-12-16, and on 2026-12-20 for a table key schema that names one long
attribute as HASH and RANGE, for the empty index key schemas beside an LSI
key or a second GSI, and for an empty GSI key schema beside a short name
defined twice.

Dual-target against Amazon DynamoDB and ExtendDB.
"""

from __future__ import annotations

import pytest
from botocore.exceptions import ClientError

import raw_signed_request
from conftest import _is_real_dynamodb, wait_for_active
from test_key_attribute_name_length import K256, LONG, ad, defs, gsi, index, key, ks, refusal
from test_key_schema_repeated_attribute import refused_create

BYTES = "Attribute name size has exceeded the maximum size (in utf-8 bytes) of 255"
INVALID = "One or more parameter values were invalid: "
E = "é" * 128  # 128 characters, 256 UTF-8 bytes
B255 = "é" * 127 + "a"  # 128 characters, 255 UTF-8 bytes
ONE = {"ReadCapacityUnits": 1, "WriteCapacityUnits": 1}


def rng(name):
    return key(name, "RANGE")


def table(*keys, names, **members):
    return {"KeySchema": list(keys), "AttributeDefinitions": defs(*names), **members}


def undefined(name, *definitions):
    return (
        f"{INVALID}Some index key attributes are not defined in AttributeDefinitions. "
        f"Keys: [{name}], AttributeDefinitions: [{', '.join(definitions)}]"
    )


def projected(idx, projection_type, *non_key):
    projection = {"ProjectionType": projection_type}
    if non_key:
        projection["NonKeyAttributes"] = list(non_key)
    return {**idx, "Projection": projection}


def provisioned(request):
    return {**request, "BillingMode": "PROVISIONED", "ProvisionedThroughput": ONE}


def include_20(idx, tag):
    """``idx`` projecting 20 non-key attributes, ``a<tag>_0`` to ``a<tag>_19``."""
    return projected(idx, "INCLUDE", *[f"a{tag}_{j}" for j in range(20)])


PK_SK = (key("pk"), rng("sk"))
DUP = f"{INVALID}Duplicate index name: ddd"


def keys_only(idx):
    return projected(idx, "KEYS_ONLY", "z")


def lsi(name, range_key):
    return index(name, key("pk"), rng(range_key))


LSI_NAMES = ["pk", "sk", E, "l1", "l2", "l3"]
EX = E + "x"  # 129 characters, 257 UTF-8 bytes
INCLUDE_NONE = f"{INVALID}ProjectionType is INCLUDE, but NonKeyAttributes is not specified"
KEYS_ONLY_WITH = f"{INVALID}ProjectionType is KEYS_ONLY, but NonKeyAttributes is specified"
ON_E = table(key(E), names=[E])
LSI_TABLE = {"names": ["pk", "sk", E]}

ROWS = [
    # The names the bound refuses.
    pytest.param(ON_E, BYTES, id="128_two_byte_characters"),
    pytest.param(table(key("\U0001f600" * 64), names=["\U0001f600" * 64]), BYTES, id="64_emoji"),
    pytest.param(table(key("\U0001f600" * 128), names=["\U0001f600" * 128]), BYTES, id="128_emoji"),
    pytest.param(table(key("€" * 86), names=["€" * 86]), BYTES, id="86_euro_signs"),
    pytest.param(table(key("é" * 200), names=["é" * 200]), BYTES, id="200_two_byte"),
    pytest.param(
        table(key("a" * 254 + "é"), names=["a" * 254 + "é"]), BYTES, id="255_characters"
    ),
    pytest.param(
        table(key("pk"), rng(E), names=["pk", E]), BYTES, id="a_sort_key"
    ),
    pytest.param(
        table(key("pk"), names=["pk", E], GlobalSecondaryIndexes=[index("gs1", key(E))]),
        BYTES,
        id="a_gsi_hash_key",
    ),
    pytest.param(
        table(key("pk"), names=["pk", "g", E], GlobalSecondaryIndexes=[index("gs1", key("g"), rng(E))]),
        BYTES,
        id="a_gsi_sort_key",
    ),
    pytest.param(
        table(
            key("pk"), rng("sk"), **LSI_TABLE,
            LocalSecondaryIndexes=[index("ls1", key("pk"), rng(E))],
        ),
        BYTES,
        id="an_lsi_sort_key",
    ),
    pytest.param(
        {"KeySchema": [key(E)], "AttributeDefinitions": [{"AttributeName": E, "AttributeType": "N"}]},
        BYTES,
        id="a_number_key",
    ),
    # Checks the service makes first.
    pytest.param(
        table(key(E), names=[E, K256]),
        refusal((K256, ad(2), LONG)),
        id="after_the_length_clauses",
    ),
    pytest.param(
        table(key(K256), names=[K256, E], GlobalSecondaryIndexes=[index("gs1", key(E))]),
        refusal((K256, ks(1), LONG), (K256, ad(1), LONG)),
        id="after_the_length_clauses_of_the_table_key",
    ),
    pytest.param(
        table(key(E), names=[E, K256], GlobalSecondaryIndexes=[index("gs1", key(K256))]),
        refusal((K256, gsi(1, 1), LONG), (K256, ad(2), LONG)),
        id="after_the_length_clauses_of_a_gsi_key",
    ),
    pytest.param(
        {"TableName": "ab", **ON_E},
        refusal(("ab", "tableName", "Member must have length greater than or equal to 3")),
        id="after_a_table_name_too_short",
    ),
    pytest.param(
        {"KeySchema": [key(E)], "AttributeDefinitions": [{"AttributeName": E, "AttributeType": "X"}]},
        refusal(("X", "attributeDefinitions.1.member.attributeType", "Member must satisfy enum value set: [B, N, S]")),
        id="after_an_attribute_type_outside_its_set",
    ),
    pytest.param(
        {**ON_E, "StreamSpecification": {"StreamEnabled": True, "StreamViewType": "FOO"}},
        refusal((
            "FOO",
            "streamSpecification.streamViewType",
            "Member must satisfy enum value set: [OLD_IMAGE, KEYS_ONLY, NEW_AND_OLD_IMAGES, NEW_IMAGE]",
        )),
        id="after_a_stream_view_type_outside_its_set",
    ),
    pytest.param(
        {**ON_E, "Tags": [{"Key": "k", "Value": "v" * 257}]},
        f"The Tag Value provided is invalid, Value: {'v' * 257}",
        id="after_a_tag_value_too_long",
    ),
    pytest.param(
        table(key("pk"), names=["pk", E], GlobalSecondaryIndexes=[index("ab", key(E))]),
        refusal(("ab", "globalSecondaryIndexes.1.member.indexName", "Member must have length greater than or equal to 3")),
        id="after_an_index_name_too_short",
    ),
    pytest.param(
        {**ON_E, "ProvisionedThroughput": ONE},
        f"{INVALID}Neither ReadCapacityUnits nor WriteCapacityUnits can be specified when BillingMode is PAY_PER_REQUEST",
        id="after_throughput_on_an_on_demand_table",
    ),
    pytest.param(
        table(key(E), rng(E), names=[E]),
        "Invalid KeySchema: Some index key attribute have no definition",
        id="after_a_key_schema_naming_it_twice",
    ),
    pytest.param(
        table(key(E), names=["pk"]),
        undefined(E, "pk"),
        id="after_its_own_missing_definition",
    ),
    pytest.param(
        table(key("pk"), names=["pk"], GlobalSecondaryIndexes=[index("gs1", key(E))]),
        undefined(E, "pk"),
        id="after_a_gsi_key_with_no_definition",
    ),
    pytest.param(
        table(key("pk"), names=["pk", E], LocalSecondaryIndexes=[index("ls1", key("pk"), rng(E))]),
        f"{INVALID}Table KeySchema does not have a range key, which is required when specifying a LocalSecondaryIndex",
        id="after_an_lsi_on_a_table_without_a_sort_key",
    ),
    pytest.param(
        {
            **table(key("pk"), names=["pk", E], GlobalSecondaryIndexes=[index("gs1", key(E))]),
            "BillingMode": "PROVISIONED",
            "ProvisionedThroughput": ONE,
        },
        f"{INVALID}ProvisionedThroughput is not specified for index: gs1",
        id="after_its_gsi_without_throughput",
    ),
    pytest.param(
        table(
            key("pk"), names=["pk", E],
            GlobalSecondaryIndexes=[{**index("gs1", key(E)), "ProvisionedThroughput": ONE}],
        ),
        f"{INVALID}ProvisionedThroughput should not be specified for index: gs1 when BillingMode is PAY_PER_REQUEST",
        id="after_its_gsi_with_throughput_on_an_on_demand_table",
    ),
    pytest.param(
        table(key(E), names=[E, E]),
        f"Attribute Name is duplicated: {E}",
        id="after_its_definition_repeated",
    ),
    pytest.param(
        table(key(E), rng("pk"), names=[E, "pk", "pk"]),
        "Attribute Name is duplicated: pk",
        id="after_another_definition_repeated",
    ),
    pytest.param(
        table(key(E), rng(E), names=[E, E]),
        "Both the Hash Key and the Range Key element in the KeySchema have the same name",
        id="after_its_hash_and_range_key_on_one_name_defined_twice",
    ),
    pytest.param(
        table(
            key("pk"), names=["pk", "g", E],
            GlobalSecondaryIndexes=[projected(index("gs1", key("g")), "INCLUDE"), index("gs2", key(E))],
        ),
        INCLUDE_NONE,
        id="after_the_projection_of_an_earlier_gsi",
    ),
    pytest.param(
        table(
            key("pk"), names=["pk", "g", E],
            GlobalSecondaryIndexes=[projected(index("gs1", key("g")), "KEYS_ONLY", "n"), index("gs2", key(E))],
        ),
        KEYS_ONLY_WITH,
        id="after_keys_only_with_non_key_attributes_in_an_earlier_gsi",
    ),
    pytest.param(
        table(
            key("pk"), rng("sk"), names=["pk", "sk", "lr", E],
            LocalSecondaryIndexes=[projected(index("ls1", key("pk"), rng("lr")), "INCLUDE")],
            GlobalSecondaryIndexes=[index("gs1", key(E))],
        ),
        INCLUDE_NONE,
        id="after_the_projection_of_an_lsi_before_a_gsi",
    ),
    pytest.param(
        table(
            key("pk"), rng("sk"), names=["pk", "sk", "lr", E],
            LocalSecondaryIndexes=[
                projected(index("ls1", key("pk"), rng("lr")), "INCLUDE"),
                index("ls2", key("pk"), rng(E)),
            ],
        ),
        INCLUDE_NONE,
        id="after_the_projection_of_an_earlier_lsi",
    ),
    pytest.param(
        provisioned(table(
            key("pk"), rng("sk"), names=["pk", "sk", "lr", E],
            LocalSecondaryIndexes=[projected(index("ls1", key("pk"), rng("lr")), "INCLUDE")],
            GlobalSecondaryIndexes=[index("gs1", key(E))],
        )),
        INCLUDE_NONE,
        id="after_the_projection_of_an_lsi_before_a_provisioned_gsi_without_throughput",
    ),
    pytest.param(
        provisioned(table(
            key("pk"), names=["pk", "g", E],
            GlobalSecondaryIndexes=[
                {**projected(index("gs1", key("g")), "INCLUDE"), "ProvisionedThroughput": ONE},
                index("gs2", key(E)),
            ],
        )),
        INCLUDE_NONE,
        id="after_the_projection_of_an_earlier_provisioned_gsi",
    ),
    # Checks the service makes after it.
    pytest.param(
        {**ON_E, "StreamSpecification": {"StreamEnabled": True}},
        BYTES,
        id="before_a_stream_without_a_view_type",
    ),
    pytest.param(
        table(key(E), names=[E, "x"], GlobalSecondaryIndexes=[index("gs1", key("u"))]),
        BYTES,
        id="before_a_gsi_key_with_no_definition",
    ),
    pytest.param(
        table(key(E), names=[E], GlobalSecondaryIndexes=[index("gs1", key("u"))]),
        BYTES,
        id="before_a_gsi_key_with_no_definition_and_fewer_definitions",
    ),
    pytest.param(
        table(key(E), names=[E, "g"], GlobalSecondaryIndexes=[index("gs1", key("g"), rng("g"))]),
        BYTES,
        id="before_a_gsi_naming_a_key_twice",
    ),
    pytest.param(
        table(key(E), names=[E], GlobalSecondaryIndexes=[index("gs1", key(E))]),
        BYTES,
        id="the_table_key_and_a_gsi_key",
    ),
    pytest.param(
        table(
            key(E), rng("sk"), names=[E, "sk"],
            LocalSecondaryIndexes=[index(f"ls{n}", key(E), rng("sk")) for n in range(6)],
        ),
        BYTES,
        id="before_six_lsis",
    ),
    pytest.param(
        table(
            key(E), rng("sk"), names=[E, "sk", "lr"],
            LocalSecondaryIndexes=[index("ls1", key(E), rng("lr")), index("ls1", key(E), rng("lr"))],
        ),
        BYTES,
        id="before_a_repeated_lsi_name",
    ),

    # A long table key answers before every index check other than a member
    # constraint.
    pytest.param(
        table(key(E), rng("sk"), names=[E, "sk"], LocalSecondaryIndexes=[]),
        BYTES,
        id="before_an_empty_lsi_list",
    ),
    pytest.param({**ON_E, "GlobalSecondaryIndexes": []}, BYTES, id="before_an_empty_gsi_list"),
    pytest.param(
        table(key(E), names=[E, "u"], GlobalSecondaryIndexes=[index("gs1", rng("u"))]),
        BYTES,
        id="before_a_gsi_whose_first_key_is_a_sort_key",
    ),
    pytest.param(
        table(key(E), names=[E, "g"], GlobalSecondaryIndexes=[{**index("gs1", key("g")), "ProvisionedThroughput": ONE}]),
        BYTES,
        id="before_a_gsi_with_throughput_on_an_on_demand_table",
    ),
    pytest.param(
        provisioned(table(key(E), names=[E, "g"], GlobalSecondaryIndexes=[index("gs1", key("g"))])),
        BYTES,
        id="before_a_provisioned_gsi_without_throughput",
    ),
    pytest.param(
        table(
            key(E), rng("sk"), names=[E, "sk", "u"],
            LocalSecondaryIndexes=[index("ls1", key("u"), rng("sk"))],
        ),
        BYTES,
        id="before_an_lsi_hash_key_that_differs",
    ),
    pytest.param(
        table(key(E), names=[E, "x"], GlobalSecondaryIndexes=[]),
        BYTES,
        id="before_an_unused_definition_beside_an_empty_gsi_list",
    ),
    pytest.param(
        table(key(E), rng("sk"), names=[E, "sk", "x"], LocalSecondaryIndexes=[]),
        BYTES,
        id="before_an_unused_definition_beside_an_empty_lsi_list",
    ),
    pytest.param(
        table(
            key(E), rng("sk"), names=[E, "sk", "u", "x"],
            LocalSecondaryIndexes=[index("ls1", key("u"), rng("sk"))],
        ),
        BYTES,
        id="before_an_unused_definition_beside_an_lsi",
    ),
    pytest.param(
        table(key(E), names=[E, "l"], LocalSecondaryIndexes=[index("ls1", key(E), rng("l"))]),
        BYTES,
        id="before_an_lsi_on_a_table_without_a_sort_key",
    ),
    pytest.param(
        table(key(E), rng("sk"), names=[E, "sk"], LocalSecondaryIndexes=[index("ls1", key(E))]),
        BYTES,
        id="before_an_lsi_without_a_sort_key",
    ),
    pytest.param(
        table(key(E), rng("sk"), names=[E, "sk", "lr"],
              LocalSecondaryIndexes=[projected(index("ls1", key(E), rng("lr")), "INCLUDE")]),
        BYTES,
        id="before_the_projection_of_an_lsi_of_a_long_table_key",
    ),
    pytest.param(
        table(key(E), names=[E, "g"],
              GlobalSecondaryIndexes=[projected(index("gs1", key("g")), "INCLUDE")]),
        BYTES,
        id="before_the_projection_of_a_gsi_of_a_long_table_key",
    ),
    # A long index key answers in that index's turn: the LSIs, then the GSIs,
    # each in request order. Before it: the faults of the indexes before it,
    # and that index's key schema, key definitions and throughput.
    pytest.param(
        provisioned(table(
            key("pk"), names=["pk", "g", E],
            GlobalSecondaryIndexes=[index("gs1", key("g")), {**index("gs2", key(E)), "ProvisionedThroughput": ONE}],
        )),
        f"{INVALID}ProvisionedThroughput is not specified for index: gs1",
        id="after_an_earlier_provisioned_gsi_without_throughput",
    ),
    pytest.param(
        table(key("pk"), names=["pk", E], LocalSecondaryIndexes=[], GlobalSecondaryIndexes=[index("gs1", key(E))]),
        f"{INVALID}List of LocalSecondaryIndexes is empty",
        id="after_an_empty_lsi_list_beside_a_long_gsi_key",
    ),
    pytest.param(
        table(
            key("pk"), names=["pk", "l", E],
            LocalSecondaryIndexes=[index("ls1", key("pk"), rng("l"))],
            GlobalSecondaryIndexes=[index("gs1", key(E))],
        ),
        f"{INVALID}Table KeySchema does not have a range key, which is required when specifying a LocalSecondaryIndex",
        id="after_an_lsi_on_a_table_without_a_sort_key_beside_a_long_gsi_key",
    ),
    # After it: that index's projection, an LSI hash key alone or that
    # differs from the table's, and every fault of a later index.
    pytest.param(
        table(
            key("pk"), names=["pk", "g", E],
            GlobalSecondaryIndexes=[index("gs1", key(E)), projected(index("gs2", key("g")), "INCLUDE")],
        ),
        BYTES,
        id="before_the_projection_of_a_later_gsi",
    ),
    pytest.param(
        table(key("pk"), names=["pk", E], GlobalSecondaryIndexes=[projected(index("gs1", key(E)), "INCLUDE")]),
        BYTES,
        id="before_the_projection_of_its_own_gsi",
    ),
    pytest.param(
        table(
            key("pk"), rng("sk"), **LSI_TABLE,
            LocalSecondaryIndexes=[projected(index("ls1", key("pk"), rng(E)), "INCLUDE")],
        ),
        BYTES,
        id="before_the_projection_of_its_own_lsi",
    ),
    pytest.param(
        table(
            key("pk"), rng("sk"), names=["pk", "sk", "g", E],
            LocalSecondaryIndexes=[index("ls1", key("pk"), rng(E))],
            GlobalSecondaryIndexes=[projected(index("gs1", key("g")), "INCLUDE")],
        ),
        BYTES,
        id="before_the_projection_of_a_gsi_after_a_long_lsi_key",
    ),
    pytest.param(
        table(
            key("pk"), rng("sk"), names=["pk", "sk", "g", E],
            GlobalSecondaryIndexes=[projected(index("gs1", key("g")), "INCLUDE")],
            LocalSecondaryIndexes=[index("ls1", key("pk"), rng(E))],
        ),
        BYTES,
        id="before_the_projection_of_a_gsi_listed_before_a_long_lsi_key",
    ),
    pytest.param(
        table(key("pk"), rng("sk"), **LSI_TABLE, LocalSecondaryIndexes=[index("ls1", key(E))]),
        BYTES,
        id="before_an_lsi_of_its_long_hash_key_alone",
    ),
    pytest.param(
        provisioned(table(
            key("pk"), names=["pk", "g", E],
            GlobalSecondaryIndexes=[{**index("gs1", key(E)), "ProvisionedThroughput": ONE}, index("gs2", key("g"))],
        )),
        BYTES,
        id="before_a_later_provisioned_gsi_without_throughput",
    ),
    pytest.param(
        provisioned(table(
            key("pk"), rng("sk"), names=["pk", "sk", "g", E],
            LocalSecondaryIndexes=[index("ls1", key("pk"), rng(E))],
            GlobalSecondaryIndexes=[index("gs1", key("g"))],
        )),
        BYTES,
        id="before_a_provisioned_gsi_without_throughput_after_a_long_lsi_key",
    ),
    pytest.param(
        table(
            key("pk"), rng("sk"), names=["pk", "sk", "u", E],
            LocalSecondaryIndexes=[index("ls1", key("pk"), rng(E)), index("ls2", key("u"), rng("sk"))],
        ),
        BYTES,
        id="before_a_later_lsi_hash_key_that_differs",
    ),
    pytest.param(
        table(
            key("pk"), names=["pk", "u", E],
            GlobalSecondaryIndexes=[index("gs1", key(E)), index("gs2", rng("u"))],
        ),
        BYTES,
        id="before_a_later_gsi_whose_first_key_is_a_sort_key",
    ),
    pytest.param(
        table(key("pk"), names=["pk", E], GlobalSecondaryIndexes=[index("gs1", key(E)), index("gs2", key("u"))]),
        BYTES,
        id="before_a_later_gsi_key_with_no_definition",
    ),
    pytest.param(
        table(key("pk"), names=["pk", E], GlobalSecondaryIndexes=[index("gs1", key("pk")), index("gs1", key(E))]),
        BYTES,
        id="before_a_repeated_gsi_name",
    ),
    pytest.param(
        table(key("pk"), names=["pk", E], GlobalSecondaryIndexes=[index(f"gs{n}", key(E)) for n in range(21)]),
        BYTES,
        id="before_twenty_one_gsis",
    ),
    pytest.param(
        table(
            key("pk"), names=["pk", E], StreamSpecification={"StreamEnabled": True},
            GlobalSecondaryIndexes=[index("gs1", key(E))],
        ),
        BYTES,
        id="before_a_stream_without_a_view_type_beside_a_long_gsi_key",
    ),
    pytest.param(
        table(
            key("pk"), names=["pk", E],
            GlobalSecondaryIndexes=[{**index("gs1", key(E)), "WarmThroughput": {"ReadUnitsPerSecond": 1, "WriteUnitsPerSecond": 1}}],
        ),
        BYTES,
        id="before_its_gsi_warm_throughput_below_the_minimum",
    ),
    # The count of projected attributes in all indexes, whichever index holds
    # the long name.
    pytest.param(
        table(
            key("pk"), names=["pk", "g", E],
            GlobalSecondaryIndexes=[include_20(index(f"gs{n}", key("g")), n) for n in range(6)] + [index("gs6", key(E))],
        ),
        BYTES,
        id="before_the_count_of_projected_attributes_and_a_long_seventh_gsi_key",
    ),
    pytest.param(
        table(
            *PK_SK, names=["pk", "sk", "g", E] + [f"l{n}" for n in range(1, 5)],
            LocalSecondaryIndexes=[include_20(index("ls0", key("pk"), rng(E)), 0)]
            + [include_20(index(f"ls{n}", key("pk"), rng(f"l{n}")), n) for n in range(1, 5)],
            GlobalSecondaryIndexes=[include_20(index("gs1", key("g")), 9)],
        ),
        BYTES,
        id="before_the_count_of_projected_attributes_and_a_long_lsi_key",
    ),
    pytest.param(
        table(
            *PK_SK, names=["pk", "sk", E] + [f"l{n}" for n in range(5)],
            LocalSecondaryIndexes=[include_20(index(f"ls{n}", key("pk"), rng(f"l{n}")), n) for n in range(5)],
            GlobalSecondaryIndexes=[include_20(index("gs1", key(E)), 9)],
        ),
        BYTES,
        id="before_the_count_of_projected_attributes_and_a_long_gsi_key_after_five_lsis",
    ),
    # An LSI hash key that differs from the table's, with the table's hash
    # key as the LSI's sort key.
    pytest.param(
        table(*PK_SK, names=["pk", "sk", E], LocalSecondaryIndexes=[index("ls1", key(E), rng("pk"))]),
        BYTES,
        id="before_an_lsi_hash_key_that_differs_and_the_table_hash_key_as_its_sort_key",
    ),
    pytest.param(
        table(
            *PK_SK, names=["pk", "sk", E, "ë" * 128],
            LocalSecondaryIndexes=[index("ls1", key(E), rng("pk"))],
            GlobalSecondaryIndexes=[index("gs1", key("ë" * 128))],
        ),
        BYTES,
        id="before_an_lsi_hash_key_that_differs_and_the_table_hash_key_as_its_sort_key_beside_a_long_gsi_key",
    ),
    pytest.param(
        table(
            *PK_SK, names=["pk", "sk", "x", E],
            LocalSecondaryIndexes=[index("ls1", key("pk"), rng(E)), index("ls2", key("x"), rng("pk"))],
        ),
        BYTES,
        id="before_a_later_lsi_hash_key_that_differs_and_the_table_hash_key_as_its_sort_key",
    ),
    # The LSIs take their turns before the GSIs.
    pytest.param(
        table(
            *PK_SK, names=["pk", "sk", E],
            LocalSecondaryIndexes=[index("ls1", key("pk"), rng(E))],
            GlobalSecondaryIndexes=[index("gs1", key(EX))],
        ),
        BYTES,
        id="before_a_gsi_whose_long_key_has_no_definition_after_a_long_lsi_key",
    ),
    # A repeated index name answers in the turn of the index that repeats it:
    # first when that turn comes before the turn of the long name, each
    # earlier index with its name before its projection; after when the
    # repeat is the index with the long name or a later one.
    pytest.param(
        table(*PK_SK, names=LSI_NAMES, LocalSecondaryIndexes=[lsi("ddd", "l1"), lsi("ddd", "l2")],
              GlobalSecondaryIndexes=[index("gs1", key(E))]),
        DUP,
        id="after_two_lsis_of_one_name_beside_a_long_gsi_key",
    ),
    pytest.param(
        table(*PK_SK, names=LSI_NAMES + ["g"], LocalSecondaryIndexes=[lsi("ddd", "l1"), lsi("ddd", "l2")],
              GlobalSecondaryIndexes=[index("gs1", key("g"), rng(E))]),
        DUP,
        id="after_two_lsis_of_one_name_beside_a_long_gsi_sort_key",
    ),
    pytest.param(
        provisioned(table(*PK_SK, names=LSI_NAMES, LocalSecondaryIndexes=[lsi("ddd", "l1"), lsi("ddd", "l2")],
                          GlobalSecondaryIndexes=[{**index("gs1", key(E)), "ProvisionedThroughput": ONE}])),
        DUP,
        id="after_two_lsis_of_one_name_beside_a_long_provisioned_gsi_key",
    ),
    pytest.param(
        table(*PK_SK, names=LSI_NAMES, LocalSecondaryIndexes=[lsi("aaa", "l1"), lsi("ddd", "l2"), lsi("ddd", "l3")],
              GlobalSecondaryIndexes=[index("gs1", key(E))]),
        DUP,
        id="after_a_repeated_name_among_three_lsis_beside_a_long_gsi_key",
    ),
    pytest.param(
        table(*PK_SK, names=LSI_NAMES, LocalSecondaryIndexes=[lsi("ddd", "l1"), lsi("ddd", "l2"), lsi("ls3", E)]),
        DUP,
        id="after_two_lsis_of_one_name_before_a_long_lsi_key",
    ),
    pytest.param(
        table(key("pk"), names=["pk", E, "g"],
              GlobalSecondaryIndexes=[index("ddd", key("g")), index("ddd", key("g")), index("gs3", key(E))]),
        DUP,
        id="after_two_gsis_of_one_name_before_a_long_gsi_key",
    ),
    pytest.param(
        table(*PK_SK, names=LSI_NAMES + ["g"], LocalSecondaryIndexes=[lsi("ddd", "l1")],
              GlobalSecondaryIndexes=[index("ddd", key("g")), index("gs2", key(E))]),
        DUP,
        id="after_an_lsi_and_a_gsi_of_one_name_before_a_long_gsi_key",
    ),
    pytest.param(
        table(key("pk"), names=["pk", "g", E], GlobalSecondaryIndexes=[
            index("ddd", key("g")), index("ddd", key("g")), keys_only(index("gg3", key("g"))), index("gg4", key(E))]),
        DUP,
        id="after_two_gsis_of_one_name_before_the_projection_of_a_later_earlier_gsi",
    ),
    pytest.param(
        table(*PK_SK, names=LSI_NAMES + ["g"], LocalSecondaryIndexes=[lsi("ddd", "l1"), lsi("ddd", "l2")],
              GlobalSecondaryIndexes=[projected(index("gg1", key("g")), "INCLUDE"), index("gg2", key(E))]),
        DUP,
        id="after_two_lsis_of_one_name_before_the_projection_of_an_earlier_gsi",
    ),
    pytest.param(
        table(key("pk"), names=["pk", "g", E], GlobalSecondaryIndexes=[
            index("ddd", key("g")), keys_only(index("ddd", key("g"))), index("gg4", key(E))]),
        DUP,
        id="after_a_gsi_named_like_an_earlier_gsi_before_its_own_projection",
    ),
    pytest.param(
        table(key("pk"), names=["pk", "g", E], GlobalSecondaryIndexes=[
            keys_only(index("gg0", key("g"))), index("ddd", key("g")), index("ddd", key("g")), index("gg4", key(E))]),
        KEYS_ONLY_WITH,
        id="after_the_projection_of_an_earlier_gsi_before_two_gsis_of_one_name",
    ),
    pytest.param(
        table(*PK_SK, names=LSI_NAMES, LocalSecondaryIndexes=[
            keys_only(lsi("ls0", "l1")), lsi("ddd", "l1"), lsi("ddd", "l2"), lsi("ls3", E)]),
        KEYS_ONLY_WITH,
        id="after_the_projection_of_an_earlier_lsi_before_two_lsis_of_one_name",
    ),
    pytest.param(
        table(key("pk"), names=["pk", E, "g"],
              GlobalSecondaryIndexes=[index("gs1", key(E)), index("ddd", key("g")), index("ddd", key("g"))]),
        BYTES,
        id="before_two_gsis_of_one_name_after_a_long_gsi_key",
    ),
    pytest.param(
        table(*PK_SK, names=LSI_NAMES, LocalSecondaryIndexes=[lsi("ddd", "l1"), lsi("ddd", E)]),
        BYTES,
        id="before_an_lsi_with_a_long_key_named_like_an_earlier_lsi",
    ),
    pytest.param(
        table(*PK_SK, names=LSI_NAMES, LocalSecondaryIndexes=[lsi("ls1", E), lsi("ddd", "l1"), lsi("ddd", "l2")]),
        BYTES,
        id="before_two_lsis_of_one_name_after_a_long_lsi_key",
    ),
    pytest.param(
        table(key("pk"), names=["pk", E, "g"], GlobalSecondaryIndexes=[index("ddd", key(E)), index("ddd", key("g"))]),
        BYTES,
        id="before_a_gsi_named_like_an_earlier_gsi_with_a_long_key",
    ),
    pytest.param(
        table(*PK_SK, names=LSI_NAMES + ["g"], LocalSecondaryIndexes=[lsi("ls1", E)],
              GlobalSecondaryIndexes=[index("ddd", key("g")), index("ddd", key("g"))]),
        BYTES,
        id="before_two_gsis_of_one_name_after_a_long_lsi_key",
    ),
    pytest.param(
        table(*PK_SK, names=LSI_NAMES + ["g"], LocalSecondaryIndexes=[lsi("ddd", E)],
              GlobalSecondaryIndexes=[index("ddd", key("g"))]),
        BYTES,
        id="before_a_gsi_named_like_an_lsi_with_a_long_key",
    ),
    pytest.param(
        table(*PK_SK, names=LSI_NAMES, LocalSecondaryIndexes=[lsi("ddd", "l1")],
              GlobalSecondaryIndexes=[index("ddd", key(E))]),
        BYTES,
        id="before_a_gsi_with_a_long_key_named_like_an_lsi",
    ),
]


@pytest.mark.parametrize("members, message", ROWS)
def test_a_key_attribute_name_of_more_than_255_bytes_is_refused(
    dynamodb_client_no_validation, unique_table_name, members, message
):
    request = {"BillingMode": "PAY_PER_REQUEST", **members}
    name = request.pop("TableName", unique_table_name)
    assert refused_create(dynamodb_client_no_validation, name, **request) == message


@pytest.mark.parametrize(
    "members",
    [
        pytest.param(table(key(E), names=[E]), id="table_key"),
        pytest.param(
            table(key("pk"), names=["pk", E], GlobalSecondaryIndexes=[index("gs1", key(E))]),
            id="gsi_key",
        ),
        pytest.param(
            table(key("pk"), rng("sk"), **LSI_TABLE, LocalSecondaryIndexes=[index("ls1", key("pk"), rng(E))]),
            id="lsi_key",
        ),
    ],
)
def test_the_bound_is_answered_before_an_existing_table(
    dynamodb_client_no_validation, create_and_cleanup_table, members
):
    name = create_and_cleanup_table()["TableDescription"]["TableName"]
    try:
        dynamodb_client_no_validation.create_table(TableName=name, BillingMode="PAY_PER_REQUEST", **members)
    except dynamodb_client_no_validation.exceptions.ClientError as err:
        error = err.response["Error"]
        assert (error["Code"], error["Message"]) == ("ValidationException", BYTES)
    else:
        pytest.fail("CreateTable on an existing table name was accepted")


def test_a_name_of_255_bytes_reaches_the_existing_table_check(
    dynamodb_client_no_validation, create_and_cleanup_table
):
    name = create_and_cleanup_table()["TableDescription"]["TableName"]
    with pytest.raises(dynamodb_client_no_validation.exceptions.ResourceInUseException):
        dynamodb_client_no_validation.create_table(
            TableName=name, BillingMode="PAY_PER_REQUEST", **table(key(B255), names=[B255])
        )


def test_a_key_attribute_name_of_255_bytes_is_served(create_and_cleanup_table):
    created = create_and_cleanup_table(KeySchema=[key(B255)], AttributeDefinitions=defs(B255))
    described = created["TableDescription"]
    assert (described["KeySchema"], described["AttributeDefinitions"]) == ([key(B255)], defs(B255))


def vector(*search, **over):
    index = {
        "IndexName": "vi1",
        "VectorAttribute": {"AttributeName": "v"},
        "Projection": {"ProjectionType": "ALL"},
        "Dimensions": 4,
        "DistanceFunction": "COSINE",
    }
    if search:
        index["SearchSchema"] = list(search)
    index.update(over)
    return {key: value for key, value in index.items() if value is not None}


def search(name, element_type="HASH"):
    return {"AttributeName": name, "SearchSchemaElementType": element_type}


def raw_answer(client, name, members):
    """CreateTable sent as raw JSON (a client library may not model
    VectorIndexes); a table created by mistake is deleted."""
    request = {"TableName": name, "BillingMode": "PAY_PER_REQUEST", **members}
    try:
        status, answer = raw_signed_request.client_post(client, "CreateTable", request)
        return status, answer.get("__type", "").rsplit("#", 1)[-1], answer.get("message", answer.get("Message"))
    finally:
        try:
            wait_for_active(client, name)
            client.delete_table(TableName=name)
        except ClientError:
            pass


DIMENSIONS_0 = refusal(("0", "vectorIndexes.1.member.dimensions", "Member must have value greater than or equal to 1"))

VECTOR_ROWS = [
    # Vector index member constraints, which the service answers first.
    pytest.param(
        table(key(E), names=[E], VectorIndexes=[vector(Dimensions=0)]),
        DIMENSIONS_0,
        id="after_a_vector_member_constraint_beside_a_long_table_key",
    ),
    pytest.param(
        table(
            key("pk"), names=["pk", E],
            GlobalSecondaryIndexes=[index("gs1", key(E))], VectorIndexes=[vector(Dimensions=0)],
        ),
        DIMENSIONS_0,
        id="after_a_vector_member_constraint_beside_a_long_gsi_key",
    ),
    pytest.param(
        table(
            key("pk"), rng("sk"), **LSI_TABLE,
            LocalSecondaryIndexes=[index("ls1", key("pk"), rng(E))], VectorIndexes=[vector(Dimensions=0)],
        ),
        DIMENSIONS_0,
        id="after_a_vector_member_constraint_beside_a_long_lsi_key",
    ),
    pytest.param(
        provisioned(table(
            key("pk"), names=["pk", E],
            GlobalSecondaryIndexes=[index("gs1", key(E))], VectorIndexes=[vector(Dimensions=0)],
        )),
        DIMENSIONS_0,
        id="after_a_vector_member_constraint_beside_a_provisioned_gsi_without_throughput",
    ),
    pytest.param(
        table(key(E), names=[E], VectorIndexes=[vector(Projection=None)]),
        "1 validation error detected: Value null at 'vectorIndexes.1.member.projection' "
        "failed to satisfy constraint: Member must not be null",
        id="after_a_vector_index_without_a_projection",
    ),
    pytest.param(
        table(key(E), names=[E], VectorIndexes=[vector(IndexName="ab")]),
        refusal(("ab", "vectorIndexes.1.member.indexName", "Member must have length greater than or equal to 3")),
        id="after_a_vector_index_name_too_short",
    ),
    pytest.param(
        table(key("pk"), names=["pk"], VectorIndexes=[vector(search(E))]),
        f"{INVALID}One element in SearchSchema is not defined in attribute definitions",
        id="after_its_search_schema_definition_missing",
    ),
    pytest.param(
        table(
            key("pk"), names=["pk", E, "g"],
            GlobalSecondaryIndexes=[projected(index("gs1", key("g")), "INCLUDE")],
            VectorIndexes=[vector(search(E))],
        ),
        INCLUDE_NONE,
        id="after_the_projection_of_a_gsi_before_a_search_schema",
    ),
    # A search schema element of either type is held to the bound.
    pytest.param(
        table(key("pk"), names=["pk", E], VectorIndexes=[vector(search(E))]),
        BYTES,
        id="a_search_schema_hash",
    ),
    pytest.param(
        table(key("pk"), names=["pk", E], VectorIndexes=[vector(search(E, "INLINE_FILTER"))]),
        BYTES,
        id="a_search_schema_inline_filter",
    ),
    pytest.param(
        provisioned(table(key("pk"), names=["pk", E], VectorIndexes=[vector(search(E))])),
        BYTES,
        id="a_search_schema_beside_a_provisioned_table",
    ),
    # A vector attribute in AttributeDefinitions, and a definition no key
    # schema or search schema uses, come after the bound.
    pytest.param(
        table(key(E), names=[E, "v"], VectorIndexes=[vector()]),
        BYTES,
        id="before_a_defined_vector_attribute_beside_a_long_table_key",
    ),
    pytest.param(
        table(
            key("pk"), names=["pk", E, "v"],
            GlobalSecondaryIndexes=[index("gs1", key(E))], VectorIndexes=[vector()],
        ),
        BYTES,
        id="before_a_defined_vector_attribute_beside_a_long_gsi_key",
    ),
    pytest.param(
        table(key("pk"), names=["pk", E, "v"], VectorIndexes=[vector(search(E))]),
        BYTES,
        id="before_a_defined_vector_attribute_beside_a_long_search_schema_name",
    ),
    pytest.param(
        table(key(E), names=[E, "t", "x"], VectorIndexes=[vector(search("t"))]),
        BYTES,
        id="before_an_unused_definition_beside_a_vector_index",
    ),
    pytest.param(
        table(key("pk"), names=["pk", E, "x"], VectorIndexes=[vector(search(E))]),
        BYTES,
        id="before_an_unused_definition_beside_a_long_search_schema_name",
    ),
    # The vector indexes take their turns after the GSIs: a repeated GSI name
    # and an earlier vector index answer first; a later vector index, the
    # index's own projection and the count of GSIs answer after.
    pytest.param(
        table(
            key("pk"), names=["pk", "g", E],
            GlobalSecondaryIndexes=[index("gs1", key("g")), index("gs1", key("g"))],
            VectorIndexes=[vector(search(E))],
        ),
        f"{INVALID}Duplicate index name: gs1",
        id="after_a_repeated_gsi_name_beside_a_long_search_schema_name",
    ),
    pytest.param(
        table(
            key("pk"), names=["pk", E],
            VectorIndexes=[
                vector(IndexName="vi0", VectorAttribute={"AttributeName": "w"}, Projection={"ProjectionType": "INCLUDE"}),
                vector(search(E)),
            ],
        ),
        INCLUDE_NONE,
        id="after_the_projection_of_an_earlier_vector_index",
    ),
    pytest.param(
        table(
            key("pk"), names=["pk", E],
            GlobalSecondaryIndexes=[index("gs1", key(E))], VectorIndexes=[vector(search("t"))],
        ),
        BYTES,
        id="before_a_search_schema_name_with_no_definition_after_a_long_gsi_key",
    ),
    pytest.param(
        table(
            key("pk"), names=["pk", E],
            VectorIndexes=[
                vector(search(E)),
                vector(IndexName="vi2", VectorAttribute={"AttributeName": "w"}, Projection={"ProjectionType": "INCLUDE"}),
            ],
        ),
        BYTES,
        id="before_the_projection_of_a_later_vector_index",
    ),
    pytest.param(
        table(key("pk"), names=["pk", E], VectorIndexes=[vector(search(E), Projection={"ProjectionType": "INCLUDE"})]),
        BYTES,
        id="before_the_projection_of_its_own_vector_index",
    ),
    pytest.param(
        table(
            key("pk"), names=["pk", "g", E],
            GlobalSecondaryIndexes=[index(f"gs{n}", key("g")) for n in range(21)],
            VectorIndexes=[vector(search(E))],
        ),
        BYTES,
        id="before_twenty_one_gsis_beside_a_long_search_schema_name",
    ),
    pytest.param(
        table(
            key("pk"), names=["pk", "g", E],
            GlobalSecondaryIndexes=[include_20(index(f"gs{n}", key("g")), n) for n in range(6)],
            VectorIndexes=[vector(search(E))],
        ),
        BYTES,
        id="before_the_count_of_projected_attributes_beside_a_long_search_schema_name",
    ),
    # A repeated GSI or LSI name answers first; a vector index named like
    # another index answers after.
    pytest.param(
        table(
            *PK_SK, names=["pk", "sk", "l", "g", E],
            LocalSecondaryIndexes=[index("dup", key("pk"), rng("l"))],
            GlobalSecondaryIndexes=[index("dup", key("g"))],
            VectorIndexes=[vector(search(E))],
        ),
        f"{INVALID}Duplicate index name: dup",
        id="after_an_lsi_and_a_gsi_of_one_name_beside_a_long_search_schema_name",
    ),
    pytest.param(
        table(
            *PK_SK, names=["pk", "sk", "l", E],
            LocalSecondaryIndexes=[index("idx", key("pk"), rng("l"))],
            VectorIndexes=[vector(search(E), IndexName="idx")],
        ),
        BYTES,
        id="before_a_vector_index_named_like_an_lsi",
    ),
    pytest.param(
        table(
            key("pk"), names=["pk", "g", E],
            GlobalSecondaryIndexes=[index("idx", key("g"))],
            VectorIndexes=[vector(search(E), IndexName="idx")],
        ),
        BYTES,
        id="before_a_vector_index_named_like_a_gsi",
    ),
    pytest.param(
        table(
            key("pk"), names=["pk", "t", E],
            VectorIndexes=[vector(search("t")), vector(search(E), VectorAttribute={"AttributeName": "w"})],
        ),
        BYTES,
        id="before_a_vector_index_named_like_an_earlier_vector_index",
    ),
    # The vector indexes are left to after an LSI's turn.
    pytest.param(
        table(
            *PK_SK, names=["pk", "sk", E],
            LocalSecondaryIndexes=[index("ls1", key("pk"), rng(E))],
            VectorIndexes=[vector(search("t"))],
        ),
        BYTES,
        id="before_a_search_schema_name_with_no_definition_after_a_long_lsi_key",
    ),
    pytest.param(
        table(*PK_SK, names=LSI_NAMES, LocalSecondaryIndexes=[lsi("ddd", "l1"), lsi("ddd", "l2")],
              VectorIndexes=[vector(search(E))]),
        DUP,
        id="after_two_lsis_of_one_name_beside_a_long_search_schema_name",
    ),
    pytest.param(
        table(key("pk"), names=["pk", E], VectorIndexes=[
            vector(IndexName="ddd"), vector(IndexName="ddd", VectorAttribute={"AttributeName": "w"}),
            vector(search(E), IndexName="vv3", VectorAttribute={"AttributeName": "y"})]),
        DUP,
        id="after_two_vector_indexes_of_one_name_before_a_long_search_schema_name",
    ),
    pytest.param(
        table(key("pk"), names=["pk", E, "g"], GlobalSecondaryIndexes=[index("ddd", key("g"))], VectorIndexes=[
            vector(IndexName="ddd"), vector(search(E), IndexName="vv2", VectorAttribute={"AttributeName": "w"})]),
        DUP,
        id="after_a_vector_index_named_like_a_gsi_before_a_long_search_schema_name",
    ),
    pytest.param(
        table(*PK_SK, names=LSI_NAMES, LocalSecondaryIndexes=[lsi("ddd", "l1")], VectorIndexes=[
            vector(IndexName="ddd"), vector(search(E), IndexName="vv2", VectorAttribute={"AttributeName": "w"})]),
        DUP,
        id="after_a_vector_index_named_like_an_lsi_before_a_long_search_schema_name",
    ),
    pytest.param(
        table(key("pk"), names=["pk", "g", E], GlobalSecondaryIndexes=[
            index("ddd", key("g")), index("ddd", key("g")), keys_only(index("gg3", key("g")))],
            VectorIndexes=[vector(search(E))]),
        DUP,
        id="after_two_gsis_of_one_name_before_a_gsi_projection_beside_a_long_search_schema_name",
    ),
    pytest.param(
        table(key("pk"), names=["pk", "g", E],
              GlobalSecondaryIndexes=[keys_only(index("gg0", key("g"))), index("ddd", key("g"))],
              VectorIndexes=[vector(IndexName="ddd"), vector(search(E), IndexName="vv2", VectorAttribute={"AttributeName": "w"})]),
        KEYS_ONLY_WITH,
        id="after_a_gsi_projection_before_a_vector_index_named_like_a_gsi",
    ),
    pytest.param(
        table(key("pk"), names=["pk", E], VectorIndexes=[
            vector(IndexName="vv0", Projection={"ProjectionType": "INCLUDE"}),
            vector(IndexName="ddd", VectorAttribute={"AttributeName": "w"}),
            vector(IndexName="ddd", VectorAttribute={"AttributeName": "y"}),
            vector(search(E), IndexName="vv3", VectorAttribute={"AttributeName": "x"})]),
        INCLUDE_NONE,
        id="after_a_vector_index_projection_before_two_vector_indexes_of_one_name",
    ),
    pytest.param(
        table(key("pk"), names=["pk", E], GlobalSecondaryIndexes=[index("gs1", key(E))],
              VectorIndexes=[vector(IndexName="ddd"), vector(IndexName="ddd", VectorAttribute={"AttributeName": "w"})]),
        BYTES,
        id="before_two_vector_indexes_of_one_name_after_a_long_gsi_key",
    ),
    pytest.param(
        table(*PK_SK, names=LSI_NAMES + ["g"], LocalSecondaryIndexes=[lsi("ls1", E)],
              GlobalSecondaryIndexes=[index("ddd", key("g"))], VectorIndexes=[vector(IndexName="ddd")]),
        BYTES,
        id="before_a_vector_index_named_like_a_gsi_after_a_long_lsi_key",
    ),
]


@pytest.mark.parametrize("members, message", VECTOR_ROWS)
def test_the_bound_beside_a_vector_index(dynamodb_client_no_validation, unique_table_name, members, message):
    assert raw_answer(dynamodb_client_no_validation, unique_table_name, members) == (
        400, "ValidationException", message
    )


@pytest.mark.parametrize(
    "element_type", [pytest.param("HASH", id="hash"), pytest.param("INLINE_FILTER", id="inline_filter")]
)
def test_a_search_schema_name_is_answered_before_an_existing_table(
    dynamodb_client_no_validation, create_and_cleanup_table, element_type
):
    name = create_and_cleanup_table()["TableDescription"]["TableName"]
    request = {"TableName": name, "BillingMode": "PAY_PER_REQUEST",
               **table(key("pk"), names=["pk", E], VectorIndexes=[vector(search(E, element_type))])}
    status, answer = raw_signed_request.client_post(dynamodb_client_no_validation, "CreateTable", request)
    assert (status, answer.get("message", answer.get("Message"))) == (400, BYTES), answer


# Without a long name, ExtendDB answers a name defined twice ahead of an
# empty GSI key schema, which the service answers first. The mark expects an
# AssertionError, so an answer of the byte sentence still fails.
SHORT_NAME_DEFINED_TWICE = pytest.mark.xfail(
    not _is_real_dynamodb(),
    raises=AssertionError,
    strict=True,
    reason="without a long name, ExtendDB answers a name defined twice ahead of an empty GSI key schema",
)

# Faults the service answers before the bound and a repeated definition,
# with a text ExtendDB words otherwise; the order alone is pinned here.
EARLIER = [
    pytest.param(
        table(key("pk"), rng("sk"), **LSI_TABLE, LocalSecondaryIndexes=[index("ls1", rng(E), key("pk"))]),
        id="an_lsi_whose_first_key_is_its_long_sort_key",
    ),
    pytest.param(
        table(
            key("pk"), rng("sk"), names=["pk", "sk", E, "l"],
            LocalSecondaryIndexes=[index("ls1", key("pk"), rng(E), rng("l"))],
        ),
        id="an_lsi_with_three_keys_one_long",
    ),
    pytest.param(
        table(key(E), names=[E], GlobalSecondaryIndexes=[index("gs1")]),
        id="an_empty_gsi_key_schema_beside_a_long_table_key",
    ),
    # A table key with no definition, before an LSI on a table without a sort
    # key (the service lists the definitions in another order).
    pytest.param(
        table(key(E), names=["x", "u", "h"], LocalSecondaryIndexes=[index("ls1", key("u"), rng("h"))]),
        id="a_table_key_with_no_definition_beside_an_lsi",
    ),
    # The member constraints on the length of a key schema, before a
    # repeated definition.
    pytest.param(
        table(key(E), rng("sk"), rng("x"), names=[E, E, "sk", "x"]),
        id="three_table_keys_and_a_repeated_definition",
    ),
    pytest.param(
        table(names=[E, E]),
        id="no_table_key_and_a_repeated_definition",
    ),
    pytest.param(
        table(key(E), names=[E, E], GlobalSecondaryIndexes=[index("gs1")]),
        id="an_empty_gsi_key_schema_and_a_repeated_definition",
    ),
    pytest.param(
        table(key("pk"), rng(E), names=["pk", E, E], LocalSecondaryIndexes=[index("ls1")]),
        id="an_empty_lsi_key_schema_and_a_repeated_definition",
    ),
    pytest.param(
        table(key("pk"), names=["pk", "pk"], GlobalSecondaryIndexes=[index("gs1")]),
        id="an_empty_gsi_key_schema_and_a_short_name_defined_twice",
        marks=SHORT_NAME_DEFINED_TWICE,
    ),
    # An empty GSI key schema, before the turn of a long LSI or GSI key.
    pytest.param(
        table(
            *PK_SK, names=["pk", "sk", E],
            LocalSecondaryIndexes=[index("ls1", key("pk"), rng(E))],
            GlobalSecondaryIndexes=[index("gsi1")],
        ),
        id="an_empty_gsi_key_schema_beside_a_long_lsi_key",
    ),
    pytest.param(
        table(key("pk"), names=["pk", E], GlobalSecondaryIndexes=[index("gs1", key(E)), index("gs2")]),
        id="an_empty_second_gsi_key_schema_beside_a_long_gsi_key",
    ),
    # The count of LSIs, before any index's turn; a key with no definition
    # in an earlier index or in the index itself, before the bound.
    pytest.param(
        table(
            key("pk"), rng("sk"), **LSI_TABLE,
            LocalSecondaryIndexes=[index(f"ls{n}", key("pk"), rng(E)) for n in range(6)],
        ),
        id="six_lsis_whose_first_key_is_long",
    ),
    pytest.param(
        table(key("pk"), rng("sk"), names=["pk", "sk"], LocalSecondaryIndexes=[index("ls1", key(E))]),
        id="an_lsi_of_its_long_hash_key_alone_with_no_definition",
    ),
    pytest.param(
        table(key("pk"), names=["pk", E], GlobalSecondaryIndexes=[index("gs1", key(E), rng("u"))]),
        id="a_gsi_sort_key_with_no_definition_beside_its_long_hash_key",
    ),
    pytest.param(
        table(
            key("pk"), rng("sk"), names=["pk", "sk", E],
            LocalSecondaryIndexes=[index("ls1", key("pk"), rng("u"))],
            GlobalSecondaryIndexes=[index("gs1", key(E))],
        ),
        id="an_lsi_key_with_no_definition_before_a_long_gsi_key",
    ),
    pytest.param(
        table(*PK_SK, names=["pk", "sk"], LocalSecondaryIndexes=[index("ls1", key(E), rng("pk"))]),
        id="an_lsi_long_hash_key_with_no_definition_and_the_table_hash_key_as_its_sort_key",
    ),
]


@pytest.mark.parametrize("members", EARLIER)
def test_an_earlier_fault_answers_before_the_bound(dynamodb_client_no_validation, unique_table_name, members):
    status, kind, text = raw_answer(dynamodb_client_no_validation, unique_table_name, members)
    assert (status, kind) == (400, "ValidationException"), text
    assert text != BYTES
    assert not text.startswith("Attribute Name is duplicated"), text
