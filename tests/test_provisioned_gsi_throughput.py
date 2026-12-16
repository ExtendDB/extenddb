# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""CreateTable of a PROVISIONED table whose GSI has no ProvisionedThroughput.

DynamoDB refuses it with ``ValidationException`` ``One or more parameter
values were invalid: ProvisionedThroughput is not specified for index:
<name>``, naming the first such index in request order, whether
``BillingMode`` is ``PROVISIONED`` or absent. Every row was measured twice in
us-east-1 on 2026-12-09, except the ``REPEAT_ORDER`` rows.

The ``FIRST`` rows pair the missing throughput with a fault the service
reports after it: a fault of the same index (key schema, undefined key,
repeated key, projection), an unused definition, a repeated index name, the
GSI count and the stream specification. The ``BEFORE`` rows pair it with a
fault the service reports first: a throughput below 1, a tag key prefixed
``aws:``, an index name, the table's undefined key, a fault of a local
secondary index, and a fault of a GSI listed before the one without
throughput.

The ``REPEAT_ORDER`` rows pair a key schema that names an attribute twice
with a GSI without throughput: the repeat in a GSI listed before it, in a GSI
listed after it, and in a local secondary index. They were measured twice each
in us-east-1 on 2026-12-10. In the two GSI rows, the GSI that repeats a name
has two HASH elements of one name, a valid GSI key shape, so those rows place
the repeat against the throughput sentence only. The LSI of the third row,
``[pk HASH, pk HASH]``, is not a valid LSI key schema either, because its
second element is not RANGE. That row also places the repeat before the LSI
key schema check. A GSI that repeats a name in a key schema that is
also malformed (``[g RANGE, g RANGE]``, ``[a HASH, b RANGE, a HASH]``) was
measured on 2026-12-13, twice each: the repeated-name sentence answers before
the shape checks and before the throughput sentence of a later GSI. Those
requests are recorded in ``crates/core/src/validation/gsi_throughput.rs``.
"""

from __future__ import annotations

import pytest
from botocore.exceptions import ClientError

import raw_signed_request
from conftest import REPEATED_NAME, refused_create

PT = {"ReadCapacityUnits": 1, "WriteCapacityUnits": 1}
INVALID = "One or more parameter values were invalid: "


def missing(index):
    return f"{INVALID}ProvisionedThroughput is not specified for index: {index}"


def hash_(name):
    return {"AttributeName": name, "KeyType": "HASH"}


def range_(name):
    return {"AttributeName": name, "KeyType": "RANGE"}


def defs(*names):
    return [{"AttributeName": n, "AttributeType": "S"} for n in names]


def gsi(name, keys=None, pt=None, projection=None, **extra):
    index = {
        "IndexName": name,
        "KeySchema": keys or [hash_("g")],
        "Projection": projection or {"ProjectionType": "KEYS_ONLY"},
        **extra,
    }
    if pt is not None:
        index["ProvisionedThroughput"] = pt
    return index


def lsi(name="lsi1", keys=None, projection=None):
    return {
        "IndexName": name,
        "KeySchema": keys or [hash_("pk"), range_("l")],
        "Projection": projection or {"ProjectionType": "KEYS_ONLY"},
    }


def table(**over):
    """A PROVISIONED table keyed on ``pk`` with GSI ``gsi1`` on ``g`` and no
    GSI throughput; a ``None`` value drops the member."""
    body = {
        "KeySchema": [hash_("pk")],
        "AttributeDefinitions": defs("pk", "g"),
        "BillingMode": "PROVISIONED",
        "ProvisionedThroughput": dict(PT),
        "GlobalSecondaryIndexes": [gsi("gsi1")],
    }
    for key, value in over.items():
        if value is None:
            body.pop(key, None)
        else:
            body[key] = value
    return body


def with_range(**over):
    """``table`` keyed on ``pk`` and ``sk``, for the LSI rows."""
    over.setdefault("AttributeDefinitions", defs("pk", "sk", "g", "l"))
    return table(KeySchema=[hash_("pk"), range_("sk")], **over)


FIRST = [
    ("one_gsi", table(), "gsi1"),
    ("billing_mode_absent", table(BillingMode=None), "gsi1"),
    (
        "two_gsis_without",
        table(
            AttributeDefinitions=defs("pk", "g", "h"),
            GlobalSecondaryIndexes=[gsi("gsi1"), gsi("gsi2", [hash_("h")])],
        ),
        "gsi1",
    ),
    (
        "second_gsi_without",
        table(
            AttributeDefinitions=defs("pk", "g", "h"),
            GlobalSecondaryIndexes=[gsi("gsi1", pt=dict(PT)), gsi("gsi2", [hash_("h")])],
        ),
        "gsi2",
    ),
    ("unused_definition", table(AttributeDefinitions=defs("pk", "g", "x")), "gsi1"),
    ("own_key_undefined", table(GlobalSecondaryIndexes=[gsi("gsi1", [hash_("q")])]), "gsi1"),
    (
        "own_range_undefined",
        table(GlobalSecondaryIndexes=[gsi("gsi1", [hash_("g"), range_("q")])]),
        "gsi1",
    ),
    ("own_key_range_only", table(GlobalSecondaryIndexes=[gsi("gsi1", [range_("g")])]), "gsi1"),
    (
        "own_key_repeated",
        table(GlobalSecondaryIndexes=[gsi("gsi1", [hash_("g"), hash_("g")])]),
        "gsi1",
    ),
    (
        "own_key_five_hash",
        table(
            AttributeDefinitions=defs("pk", "a", "b", "c", "d", "e"),
            GlobalSecondaryIndexes=[gsi("gsi1", [hash_(x) for x in "abcde"])],
        ),
        "gsi1",
    ),
    (
        "include_without_attributes",
        table(GlobalSecondaryIndexes=[gsi("gsi1", projection={"ProjectionType": "INCLUDE"})]),
        "gsi1",
    ),
    (
        "keys_only_with_attributes",
        table(
            GlobalSecondaryIndexes=[
                gsi("gsi1", projection={"ProjectionType": "KEYS_ONLY", "NonKeyAttributes": ["a"]})
            ]
        ),
        "gsi1",
    ),
    (
        "repeated_index_name",
        table(
            AttributeDefinitions=defs("pk", "g", "h"),
            GlobalSecondaryIndexes=[gsi("gsi1"), gsi("gsi1", [hash_("h")])],
        ),
        "gsi1",
    ),
    ("lsi_named_as_gsi", with_range(LocalSecondaryIndexes=[lsi("gsi1")]), "gsi1"),
    ("valid_lsi", with_range(LocalSecondaryIndexes=[lsi()]), "gsi1"),
    ("21_gsis", table(GlobalSecondaryIndexes=[gsi(f"gsi{i:02d}") for i in range(21)]), "gsi00"),
    ("stream_without_view_type", table(StreamSpecification={"StreamEnabled": True}), "gsi1"),
    (
        "warm_throughput",
        table(
            GlobalSecondaryIndexes=[
                gsi("gsi1", WarmThroughput={"ReadUnitsPerSecond": 12000, "WriteUnitsPerSecond": 4000})
            ]
        ),
        "gsi1",
    ),
    (
        "on_demand_throughput",
        table(
            GlobalSecondaryIndexes=[
                gsi("gsi1", OnDemandThroughput={"MaxReadRequestUnits": 5, "MaxWriteRequestUnits": 5})
            ]
        ),
        "gsi1",
    ),
]


@pytest.mark.parametrize("label,body,index", FIRST, ids=[r[0] for r in FIRST])
def test_a_provisioned_gsi_without_throughput_is_refused(
    dynamodb_client_no_validation, unique_table_name, label, body, index
):
    assert refused_create(dynamodb_client_no_validation, unique_table_name, **body) == missing(index)


INCLUDE = {"ProjectionType": "INCLUDE"}
INCLUDE_SENTENCE = f"{INVALID}ProjectionType is INCLUDE, but NonKeyAttributes is not specified"
# The service lists every undefined key (``Keys: [sk, pk]``) and ExtendDB the first.
UNDEFINED_PK = (f"{INVALID}Some index key attributes are not defined in AttributeDefinitions. Keys: [", "pk")


def at_least_one(path):
    return (
        f"1 validation error detected: Value '0' at '{path}.readCapacityUnits' failed to "
        "satisfy constraint: Member must have value greater than or equal to 1"
    )


# (label, body, expected sentence, or a prefix ending in "...", or a
# tuple of parts the sentence contains where the texts differ for another
# reason; a lowercase part may match the sentence lowercased without spaces).
BEFORE = [
    (
        "throughput_below_one_on_a_later_gsi",
        table(
            AttributeDefinitions=defs("pk", "g", "h"),
            GlobalSecondaryIndexes=[
                gsi("gsi1"),
                gsi("gsi2", [hash_("h")], pt={"ReadCapacityUnits": 0, "WriteCapacityUnits": 1}),
            ],
        ),
        at_least_one("globalSecondaryIndexes.2.member.provisionedThroughput"),
    ),
    (
        "table_throughput_below_one",
        table(ProvisionedThroughput={"ReadCapacityUnits": 0, "WriteCapacityUnits": 1}),
        at_least_one("provisionedThroughput"),
    ),
    ("aws_tag_key", table(Tags=[{"Key": "aws:x", "Value": "v"}]), "Tag Key cannot be prefixed with aws:, Key: aws:x"),
    (
        "invalid_name_on_a_later_gsi",
        table(
            AttributeDefinitions=defs("pk", "g", "h"),
            GlobalSecondaryIndexes=[gsi("gsi1"), gsi("g$2", [hash_("h")], pt=dict(PT))],
        ),
        "1 validation error detected: Value 'g$2' at 'globalSecondaryIndexes.2.member.indexName' "
        "failed to satisfy constraint: Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+",
    ),
    (
        "table_key_undefined",
        table(KeySchema=[hash_("zz")]),
        f"{INVALID}Some index key attributes are not defined in AttributeDefinitions. "
        "Keys: [zz], AttributeDefinitions: [pk, g]",
    ),
    (
        "lsi_on_a_table_without_range_key",
        table(AttributeDefinitions=defs("pk", "g", "l"), LocalSecondaryIndexes=[lsi()]),
        f"{INVALID}Table KeySchema does not have a range key, which is required when "
        "specifying a LocalSecondaryIndex",
    ),
    (
        "lsi_include_without_attributes",
        with_range(LocalSecondaryIndexes=[lsi(projection={"ProjectionType": "INCLUDE"})]),
        f"{INVALID}ProjectionType is INCLUDE, but NonKeyAttributes is not specified",
    ),
    (
        "lsi_key_undefined",
        with_range(AttributeDefinitions=defs("pk", "sk", "g"), LocalSecondaryIndexes=[lsi()]),
        f"{INVALID}Some index key attributes are not defined in AttributeDefinitions. Keys: [l...",
    ),
    (
        "lsi_hash_differs",
        with_range(LocalSecondaryIndexes=[lsi(keys=[hash_("g"), range_("l")])]),
        (INVALID, "KeySchema", "table"),
    ),
    (
        "six_lsis",
        with_range(LocalSecondaryIndexes=[lsi(f"lsi{i}") for i in range(6)]),
        (INVALID, "LocalSecondaryIndexes", "exceeds", "limit of 5"),
    ),
    (
        "earlier_gsi_key_undefined",
        table(
            AttributeDefinitions=defs("pk", "g", "h"),
            GlobalSecondaryIndexes=[gsi("gsi1", [hash_("q")], pt=dict(PT)), gsi("gsi2", [hash_("h")])],
        ),
        f"{INVALID}Some index key attributes are not defined in AttributeDefinitions. Keys: [q]...",
    ),
    (
        "earlier_gsi_key_range_only",
        table(
            AttributeDefinitions=defs("pk", "g", "h"),
            GlobalSecondaryIndexes=[gsi("gsi1", [range_("g")], pt=dict(PT)), gsi("gsi2", [hash_("h")])],
        ),
        ("The first KeySchemaElement is not a HASH",),
    ),
    (
        "later_gsi_key_schema_empty",
        table(
            AttributeDefinitions=defs("pk", "g"),
            GlobalSecondaryIndexes=[
                gsi("gsi1"),
                {"IndexName": "gsi2", "KeySchema": [], "Projection": {"ProjectionType": "KEYS_ONLY"},
                 "ProvisionedThroughput": dict(PT)},
            ],
        ),
        # The service names the member (globalSecondaryIndexes.2.member.keySchema)
        # and ExtendDB the index (gsi2), each in its own words.
        ("keyschema",),
    ),
] + [
    # Rows measured on 2026-12-09, twice each: the table's key definitions,
    # the local secondary indexes and each earlier GSI, in the service's order.
    (
        "earlier_gsi_projection",
        table(
            AttributeDefinitions=defs("pk", "g", "h"),
            GlobalSecondaryIndexes=[gsi("gsi1", pt=dict(PT), projection=INCLUDE), gsi("gsi2", [hash_("h")])],
        ),
        INCLUDE_SENTENCE,
    ),
    (
        "table_key_undefined_before_lsi_projection",
        with_range(AttributeDefinitions=defs("sk", "g", "l"), LocalSecondaryIndexes=[lsi(projection=INCLUDE)]),
        UNDEFINED_PK,
    ),
    (
        "table_key_undefined_before_lsi_hash_differs",
        with_range(AttributeDefinitions=defs("sk", "g", "l"), LocalSecondaryIndexes=[lsi(keys=[hash_("g"), range_("l")])]),
        UNDEFINED_PK,
    ),
    (
        "table_key_undefined_before_six_lsis",
        with_range(AttributeDefinitions=defs("sk", "g", "l"), LocalSecondaryIndexes=[lsi(f"lsi{i}") for i in range(6)]),
        UNDEFINED_PK,
    ),
    (
        "table_key_undefined_before_lsi_without_range",
        table(AttributeDefinitions=defs("g", "l"), LocalSecondaryIndexes=[lsi()]),
        UNDEFINED_PK,
    ),
    (
        "lsi_key_undefined_before_lsi_projection",
        with_range(AttributeDefinitions=defs("pk", "sk", "g"), LocalSecondaryIndexes=[lsi(projection=INCLUDE)]),
        f"{INVALID}Some index key attributes are not defined in AttributeDefinitions. Keys: [l...",
    ),
    (
        "six_lsis_before_lsi_key_undefined",
        with_range(AttributeDefinitions=defs("pk", "sk", "g"), LocalSecondaryIndexes=[lsi(f"lsi{i}") for i in range(6)]),
        (INVALID, "LocalSecondaryIndexes", "exceeds", "limit of 5"),
    ),
    (
        "lsi_projection_before_earlier_gsi_key_undefined",
        with_range(
            AttributeDefinitions=defs("pk", "sk", "h", "l"),
            GlobalSecondaryIndexes=[gsi("gsi1", [hash_("q")], pt=dict(PT)), gsi("gsi2", [hash_("h")])],
            LocalSecondaryIndexes=[lsi(projection=INCLUDE)],
        ),
        INCLUDE_SENTENCE,
    ),
    (
        "lsi_hash_differs_before_earlier_gsi_key_undefined",
        with_range(
            AttributeDefinitions=defs("pk", "sk", "h", "l", "g"),
            GlobalSecondaryIndexes=[gsi("gsi1", [hash_("q")], pt=dict(PT)), gsi("gsi2", [hash_("h")])],
            LocalSecondaryIndexes=[lsi(keys=[hash_("g"), range_("l")])],
        ),
        (INVALID, "KeySchema", "table"),
    ),
    (
        "lsi_projection_before_earlier_gsi_projection",
        with_range(
            AttributeDefinitions=defs("pk", "sk", "g", "h", "l"),
            GlobalSecondaryIndexes=[
                gsi("gsi1", pt=dict(PT), projection={"ProjectionType": "KEYS_ONLY", "NonKeyAttributes": ["a"]}),
                gsi("gsi2", [hash_("h")]),
            ],
            LocalSecondaryIndexes=[lsi(projection=INCLUDE)],
        ),
        INCLUDE_SENTENCE,
    ),
    (
        "earlier_gsi_key_undefined_before_its_projection",
        table(
            AttributeDefinitions=defs("pk", "h"),
            GlobalSecondaryIndexes=[gsi("gsi1", [hash_("q")], pt=dict(PT), projection=INCLUDE), gsi("gsi2", [hash_("h")])],
        ),
        f"{INVALID}Some index key attributes are not defined in AttributeDefinitions. Keys: [q]...",
    ),
    (
        "table_key_undefined_before_earlier_gsi_projection",
        table(
            AttributeDefinitions=defs("g", "h"),
            GlobalSecondaryIndexes=[gsi("gsi1", pt=dict(PT), projection=INCLUDE), gsi("gsi2", [hash_("h")])],
        ),
        f"{INVALID}Some index key attributes are not defined in AttributeDefinitions. Keys: [pk]...",
    ),
    (
        "first_gsi_projection_before_second_gsi_shape",
        table(
            AttributeDefinitions=defs("pk", "g", "h", "k"),
            GlobalSecondaryIndexes=[
                gsi("gsi0", [hash_("k")], pt=dict(PT), projection=INCLUDE),
                gsi("gsi1", [range_("g")], pt=dict(PT)),
                gsi("gsi2", [hash_("h")]),
            ],
        ),
        INCLUDE_SENTENCE,
    ),
    (
        "lsi_hash_differs_before_earlier_gsi_projection",
        with_range(
            AttributeDefinitions=defs("pk", "sk", "g", "h", "l"),
            GlobalSecondaryIndexes=[gsi("gsi1", pt=dict(PT), projection=INCLUDE), gsi("gsi2", [hash_("h")])],
            LocalSecondaryIndexes=[lsi(keys=[hash_("g"), range_("l")])],
        ),
        (INVALID, "KeySchema", "table"),
    ),
]


@pytest.mark.parametrize("label,body,expected", BEFORE, ids=[r[0] for r in BEFORE])
def test_checks_the_service_makes_before_the_gsi_throughput(
    dynamodb_client_no_validation, unique_table_name, label, body, expected
):
    message = refused_create(dynamodb_client_no_validation, unique_table_name, **body)
    assert "ProvisionedThroughput is not specified" not in message
    if isinstance(expected, tuple):
        folded = message.lower().replace(" ", "")
        for part in expected:
            assert part in message or part in folded, message
    elif expected.endswith("..."):
        assert message.startswith(expected[:-3]), message
    elif " " in expected:
        assert message == expected
    else:
        assert expected in message, message


# A key schema that names an attribute twice, against a GSI without throughput.
# The order was measured on DynamoDB in us-east-1 on 2026-12-10, twice each.
REPEAT_ORDER = [
    (
        "repeat_in_an_earlier_gsi",
        table(
            AttributeDefinitions=defs("pk", "g", "h"),
            GlobalSecondaryIndexes=[
                gsi("gsi1", [hash_("g"), hash_("g")], pt=dict(PT)),
                gsi("gsi2", [hash_("h")]),
            ],
        ),
        REPEATED_NAME,
    ),
    (
        "repeat_in_a_later_gsi",
        table(
            AttributeDefinitions=defs("pk", "g", "h"),
            GlobalSecondaryIndexes=[
                gsi("gsi1"),
                gsi("gsi2", [hash_("h"), hash_("h")], pt=dict(PT)),
            ],
        ),
        missing("gsi1"),
    ),
    (
        "repeat_in_an_lsi",
        table(
            KeySchema=[hash_("pk"), range_("h")],
            AttributeDefinitions=defs("pk", "g", "h"),
            LocalSecondaryIndexes=[lsi(keys=[hash_("pk"), hash_("pk")])],
        ),
        REPEATED_NAME,
    ),
]


@pytest.mark.parametrize("label,body,expected", REPEAT_ORDER, ids=[r[0] for r in REPEAT_ORDER])
def test_a_repeated_name_is_answered_by_its_place_in_the_order(
    dynamodb_client_no_validation, unique_table_name, label, body, expected
):
    assert refused_create(dynamodb_client_no_validation, unique_table_name, **body) == expected


def test_the_table_throughput_is_checked_first(dynamodb_client, unique_table_name):
    """The table's own missing throughput answers first. Its sentence is
    not asserted here: ExtendDB words it its own way."""
    message = refused_create(dynamodb_client, unique_table_name, **table(ProvisionedThroughput=None))
    assert "ProvisionedThroughput is not specified for index" not in message


def test_a_provisioned_gsi_with_throughput_is_created(dynamodb_client, unique_table_name):
    try:
        dynamodb_client.create_table(
            TableName=unique_table_name,
            **table(GlobalSecondaryIndexes=[gsi("gsi1", pt=dict(PT))]),
        )
        desc = dynamodb_client.describe_table(TableName=unique_table_name)["Table"]
        index = desc["GlobalSecondaryIndexes"][0]
        assert index["IndexName"] == "gsi1"
        assert index["ProvisionedThroughput"]["ReadCapacityUnits"] == 1
        assert index["ProvisionedThroughput"]["WriteCapacityUnits"] == 1
    finally:
        try:
            dynamodb_client.get_waiter("table_exists").wait(TableName=unique_table_name)
            dynamodb_client.delete_table(TableName=unique_table_name)
        except ClientError:
            pass


VECTOR = {
    "IndexName": "vidx",
    "Dimensions": 4,
    "DistanceFunction": "COSINE",
    "VectorAttribute": {"AttributeName": "emb"},
    "Projection": {"ProjectionType": "ALL"},
}


def vector(**over):
    index = dict(VECTOR)
    for key, value in over.items():
        if value is None:
            index.pop(key, None)
        else:
            index[key] = value
    return index


def member(path, constraint, value="'0'"):
    return (
        f"1 validation error detected: Value {value} at 'vectorIndexes.{path}' failed to "
        f"satisfy constraint: {constraint}"
    )


# Vector indexes beside a GSI without throughput, sent as raw JSON (a client
# library may not model VectorIndexes). Measured 2026-12-09, twice each: the
# member constraints of a vector index come first, its other rules after.
VECTOR_ROWS = [
    ("valid_index", [vector()], missing("gsi1")),
    ("vector_attribute_defined", [vector()], missing("gsi1")),
    (
        "dimensions_zero",
        [vector(Dimensions=0)],
        member("1.member.dimensions", "Member must have value greater than or equal to 1"),
    ),
    (
        "projection_absent",
        [vector(Projection=None)],
        member("1.member.projection", "Member must not be null", value="null"),
    ),
    (
        "name_too_short",
        [vector(IndexName="ab")],
        member("1.member.indexName", "Member must have length greater than or equal to 3", value="'ab'"),
    ),
    (
        "second_index_dimensions_zero",
        [vector(), vector(IndexName="vidx2", Dimensions=0)],
        member("2.member.dimensions", "Member must have value greater than or equal to 1"),
    ),
    # The service: "1 validation error detected: Value '' at
    # 'vectorIndexes.1.member.vectorAttribute.attributeName' failed to satisfy
    # constraint: Member must have length greater than or equal to 1".
    # ExtendDB words it its own way, so the row checks parts of both.
    ("vector_attribute_name_empty", [vector(VectorAttribute={"AttributeName": ""})], ("attributename",)),
    ("dimensions_above_4096", [vector(Dimensions=4097)], missing("gsi1")),
    ("six_indexes", [vector(IndexName=f"vi{i:02d}") for i in range(6)], missing("gsi1")),
    ("conflicting_dimensions", [vector(), vector(IndexName="vidx2", Dimensions=8)], missing("gsi1")),
]


@pytest.mark.parametrize("label,indexes,expected", VECTOR_ROWS, ids=[r[0] for r in VECTOR_ROWS])
def test_vector_index_rules_beside_a_gsi_without_throughput(
    dynamodb_client, unique_table_name, label, indexes, expected
):
    body = table(VectorIndexes=indexes)
    body["TableName"] = unique_table_name
    if label == "vector_attribute_defined":
        body["AttributeDefinitions"] = defs("pk", "g", "emb")
    try:
        status, answer = raw_signed_request.client_post(dynamodb_client, "CreateTable", body)
        assert status == 400, answer
        assert answer.get("__type", "").endswith("ValidationException"), answer
        message = answer.get("message", answer.get("Message"))
        if isinstance(expected, tuple):
            assert "ProvisionedThroughput is not specified" not in message, message
            folded = message.lower().replace(" ", "").replace(".", "")
            for part in expected:
                assert part in folded, message
        else:
            assert message == expected
    finally:
        try:
            dynamodb_client.delete_table(TableName=unique_table_name)
        except ClientError:
            pass
