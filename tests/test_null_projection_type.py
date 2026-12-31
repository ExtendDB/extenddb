# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""CreateTable, an UpdateTable index Create and an UpdateTable vector index
Create refuse a `ProjectionType` sent as null or left out with
`Unknown ProjectionType: null`.

Each row is DynamoDB's answer, measured in us-east-1 on 25 Dec 2026, each
request twice with the same answer. A member of the wrong JSON type answers
first. CreateTable answers the member faults, an undefined index key, and
the LSI count and range key first. It walks the LSIs, then the GSIs, then
the vector indexes, and for each index answers a repeated name, then the
projection. UpdateTable answers a switch to PROVISIONED without throughput
first, then walks the index Creates in order: the key schema rules of each
Create, then its projection. The rest of the request comes after, on a
table that does not exist too. No row creates a table or an index. Sent
signed by hand, so that a null member reaches the server.
"""

from __future__ import annotations

import uuid

import pytest

from conftest import wait_for_active
from search_vectors_wire import INDEX_NOT_SUPPORTED, expect_vectors
from test_backup_restore_fidelity import _cleanup, _error, _signed

UNKNOWN = "One or more parameter values were invalid: Unknown ProjectionType: null"
INVALID = "One or more parameter values were invalid: "
NULL = {"ProjectionType": None}
KEYS_ATTRS = {"ProjectionType": "KEYS_ONLY", "NonKeyAttributes": ["x"]}
ALL = {"ProjectionType": "ALL"}
SET = "failed to satisfy constraint: Member must satisfy enum value set: [ALL, INCLUDE, KEYS_ONLY]"
KEYS_ONLY_ATTRS = INVALID + "ProjectionType is KEYS_ONLY, but NonKeyAttributes is specified"


def gsi(projection: dict, name: str = "gsi1", key: str = "g") -> dict:
    return {"IndexName": name, "KeySchema": [{"AttributeName": key, "KeyType": "HASH"}],
            "Projection": projection}


def lsi(projection: dict, name: str = "lsi1", key: str = "l") -> dict:
    return {"IndexName": name,
            "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"},
                          {"AttributeName": key, "KeyType": "RANGE"}],
            "Projection": projection}


def vector(projection: dict, name: str = "by-emb", dimensions: int = 3) -> dict:
    return {"IndexName": name, "VectorAttribute": {"AttributeName": "emb"},
            "Dimensions": dimensions, "DistanceFunction": "COSINE", "Projection": projection}


DIMENSIONS_0 = (
    "1 validation error detected: Value '0' at 'vectorIndexes.1.member.dimensions' failed to "
    "satisfy constraint: Member must have value greater than or equal to 1"
)
UNDEFINED_ZZ = (
    "One or more parameter values were invalid: Some index key attributes are not defined in "
    "AttributeDefinitions. Keys: [{}], AttributeDefinitions: [sk, pk, l, g]"
)


THROUGHPUT = {"ProvisionedThroughput": {"ReadCapacityUnits": 1, "WriteCapacityUnits": 1}}
PROVISIONED = {"BillingMode": "PROVISIONED", **THROUGHPUT}
GSI_ON_G_TWICE = {"IndexName": "gsi2", "Projection": ALL,
                  "KeySchema": [{"AttributeName": "g", "KeyType": "HASH"},
                                {"AttributeName": "g", "KeyType": "RANGE"}]}


def two_lsis(first: dict) -> list:
    return [lsi(first), lsi(ALL, "lsi2", "zz")]


def create_table(**members) -> dict:
    defs = [{"AttributeName": n, "AttributeType": "S"} for n in ("pk", "sk", "g", "l")]
    return {"TableName": f"null-pt-{uuid.uuid4().hex[:10]}", "BillingMode": "PAY_PER_REQUEST",
            "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"},
                          {"AttributeName": "sk", "KeyType": "RANGE"}],
            "AttributeDefinitions": defs, **members}


def answer(operation: str, body: dict) -> tuple[int, tuple[str, str]]:
    resp = _signed(operation, body)
    return resp.status_code, _error(resp)


CREATE = [
    ("gsi-null", {"GlobalSecondaryIndexes": [gsi(NULL)]}, UNKNOWN),
    ("gsi-empty", {"GlobalSecondaryIndexes": [gsi({})]}, UNKNOWN),
    ("gsi-attributes-only", {"GlobalSecondaryIndexes": [gsi({"NonKeyAttributes": ["n"]})]}, UNKNOWN),
    ("lsi-null", {"LocalSecondaryIndexes": [lsi(NULL)]}, UNKNOWN),
    ("lsi-empty", {"LocalSecondaryIndexes": [lsi({})]}, UNKNOWN),
    ("lsi-attributes-only", {"LocalSecondaryIndexes": [lsi({"NonKeyAttributes": ["n"]})]}, UNKNOWN),
    ("second-gsi", {"GlobalSecondaryIndexes": [gsi(ALL), gsi({}, "gsi2")]}, UNKNOWN),
    (
        "undefined-index-key-first",
        {"GlobalSecondaryIndexes": [gsi({}, key="zz")]},
        INVALID + "Some index key attributes are not defined in AttributeDefinitions. "
        "Keys: [zz], AttributeDefinitions: [sk, pk, l, g]",
    ),
    (
        "billing-mode-first",
        {"BillingMode": "BOGUS", "GlobalSecondaryIndexes": [gsi(NULL)]},
        "1 validation error detected: Value 'BOGUS' at 'billingMode' failed to satisfy "
        "constraint: Member must satisfy enum value set: [PROVISIONED, PAY_PER_REQUEST]",
    ),
    (
        "gsi-throughput-first",
        {"BillingMode": "PROVISIONED",
         "ProvisionedThroughput": {"ReadCapacityUnits": 1, "WriteCapacityUnits": 1},
         "GlobalSecondaryIndexes": [gsi(NULL)]},
        INVALID + "ProvisionedThroughput is not specified for index: gsi1",
    ),
    (
        "before-a-repeated-name",
        {"GlobalSecondaryIndexes": [gsi(NULL), gsi(ALL)]},
        UNKNOWN,
    ),
    (
        "after-its-repeated-name",
        {"GlobalSecondaryIndexes": [gsi(NULL)], "LocalSecondaryIndexes": [lsi(ALL, "gsi1")]},
        INVALID + "Duplicate index name: gsi1",
    ),
    (
        "lsi-before-gsi",
        {"GlobalSecondaryIndexes": [gsi(KEYS_ATTRS)], "LocalSecondaryIndexes": [lsi({})]},
        UNKNOWN,
    ),
    (
        "lsi-projection-first",
        {"GlobalSecondaryIndexes": [gsi({})], "LocalSecondaryIndexes": [lsi(KEYS_ATTRS)]},
        KEYS_ONLY_ATTRS,
    ),
    (
        "earlier-gsi-projection-first",
        {"GlobalSecondaryIndexes": [gsi(KEYS_ATTRS), gsi({}, "gsi2")]},
        KEYS_ONLY_ATTRS,
    ),
    (
        "before-an-unused-definition",
        {"GlobalSecondaryIndexes": [gsi({})],
         "AttributeDefinitions": [{"AttributeName": n, "AttributeType": "S"}
                                  for n in ("pk", "sk", "g", "u")]},
        UNKNOWN,
    ),
    (
        "before-a-stream-without-a-view-type",
        {"StreamSpecification": {"StreamEnabled": True}, "GlobalSecondaryIndexes": [gsi(NULL)]},
        UNKNOWN,
    ),
    ("vector-null", {"VectorIndexes": [vector(NULL)]}, UNKNOWN),
    ("vector-empty", {"VectorIndexes": [vector({})]}, UNKNOWN),
    (
        "vector-after-its-member-constraints",
        {"VectorIndexes": [{**vector(NULL), "Dimensions": 0}]},
        "1 validation error detected: Value '0' at 'vectorIndexes.1.member.dimensions' failed to "
        "satisfy constraint: Member must have value greater than or equal to 1",
    ),
    ("vector-attributes-only", {"VectorIndexes": [vector({"NonKeyAttributes": ["note"]})]}, UNKNOWN),
    (
        "vector-after-a-repeated-name",
        {"VectorIndexes": [vector(NULL)], "GlobalSecondaryIndexes": [gsi(ALL, "by-emb")]},
        INVALID + "Duplicate index name: by-emb",
    ),
    (
        "vector-repeated-name",
        {"VectorIndexes": [vector(ALL), vector(ALL)]},
        INVALID + "Duplicate index name: by-emb",
    ),
    (
        "vector-named-like-a-gsi",
        {"VectorIndexes": [vector(ALL)], "GlobalSecondaryIndexes": [gsi(ALL, "by-emb")]},
        INVALID + "Duplicate index name: by-emb",
    ),
    (
        "vector-after-a-gsi-projection",
        {"VectorIndexes": [vector({})], "GlobalSecondaryIndexes": [gsi({"ProjectionType": "INCLUDE"})]},
        INVALID + "ProjectionType is INCLUDE, but NonKeyAttributes is not specified",
    ),
    (
        "vector-outside-the-set-between-sse-and-stream",
        {"GlobalSecondaryIndexes": [gsi({"ProjectionType": "x"})],
         "LocalSecondaryIndexes": [lsi({"ProjectionType": "y"})],
         "VectorIndexes": [vector({"ProjectionType": "z"})],
         "SSESpecification": {"Enabled": True, "SSEType": "BOGUS"},
         "StreamSpecification": {"StreamEnabled": True, "StreamViewType": "BOGUS"}},
        "5 validation errors detected: "
        + "; ".join([
            f"Value 'x' at 'globalSecondaryIndexes.1.member.projection.projectionType' {SET}",
            "Value 'BOGUS' at 'sSESpecification.sSEType' failed to satisfy constraint: Member "
            "must satisfy enum value set: [AES256, KMS]",
            f"Value 'z' at 'vectorIndexes.1.member.projection.projectionType' {SET}",
            "Value 'BOGUS' at 'streamSpecification.streamViewType' failed to satisfy constraint: "
            "Member must satisfy enum value set: [OLD_IMAGE, KEYS_ONLY, NEW_AND_OLD_IMAGES, "
            "NEW_IMAGE]",
            f"Value 'y' at 'localSecondaryIndexes.1.member.projection.projectionType' {SET}",
        ]),
    ),
    # Measured 2026-12-28: each index in turn, its key definitions, then its
    # projection, LSIs first; the vector member constraints before any null.
    ("before-a-later-undefined-key",
     {"GlobalSecondaryIndexes": [gsi(NULL), gsi(ALL, "gsi2", "zz")]}, UNKNOWN),
    ("lsi-before-a-gsi-undefined-key",
     {"LocalSecondaryIndexes": [lsi(NULL)], "GlobalSecondaryIndexes": [gsi(ALL, "gsi2", "zz")]},
     UNKNOWN),
    ("after-an-earlier-undefined-key",
     {"GlobalSecondaryIndexes": [gsi(ALL, "gsi1", "zz"), gsi(NULL, "gsi2")]},
     UNDEFINED_ZZ.format("zz")),
    ("after-an-lsi-undefined-key",
     {"GlobalSecondaryIndexes": [gsi(NULL)], "LocalSecondaryIndexes": [lsi(ALL, key="zz")]},
     UNDEFINED_ZZ.format("zz, pk")),
    ("before-a-later-lsi-undefined-key",
     {"LocalSecondaryIndexes": [lsi(NULL), lsi(ALL, "lsi2", "zz")]}, UNKNOWN),
    ("lsi-null-beside-an-empty-gsi-list",
     {"LocalSecondaryIndexes": [lsi(NULL)], "GlobalSecondaryIndexes": []}, UNKNOWN),
    ("lsi-empty-beside-an-empty-gsi-list",
     {"LocalSecondaryIndexes": [lsi({})], "GlobalSecondaryIndexes": []}, UNKNOWN),
    ("lsi-attributes-only-beside-an-empty-gsi-list",
     {"LocalSecondaryIndexes": [lsi({"NonKeyAttributes": ["n"]})], "GlobalSecondaryIndexes": []},
     UNKNOWN),
    ("lsi-null-after-vector-member-constraints",
     {"LocalSecondaryIndexes": [lsi(NULL)], "VectorIndexes": [vector(ALL, dimensions=0)]},
     DIMENSIONS_0),
    ("gsi-null-after-vector-member-constraints",
     {"GlobalSecondaryIndexes": [gsi(NULL)], "VectorIndexes": [vector(ALL, dimensions=0)]},
     DIMENSIONS_0),
    ("vector-null-after-its-dimensions-range",
     {"VectorIndexes": [vector(NULL, dimensions=100000)]},
     INVALID + "Number of dimensions must be between 1 and 4096 inclusive."),
    ("gsi-null-before-a-vector-dimensions-range",
     {"GlobalSecondaryIndexes": [gsi(NULL)], "VectorIndexes": [vector(ALL, dimensions=100000)]},
     UNKNOWN),
    ("null-with-a-null-attribute-name",
     {"GlobalSecondaryIndexes": [gsi({"ProjectionType": None, "NonKeyAttributes": [None]})]},
     UNKNOWN),
    # Measured 2026-12-31: beside an empty GSI list or a GSI with no
    # throughput, each LSI answers its key definitions, then its projection;
    # the LSI rules come before a null; a null answers before a GSI with no
    # throughput and before a HASH and RANGE on one name.
    ("lsi-null-before-a-later-lsi-undefined-key-beside-an-empty-gsi-list",
     {"LocalSecondaryIndexes": two_lsis(NULL), "GlobalSecondaryIndexes": []}, UNKNOWN),
    ("lsi-null-before-a-later-lsi-undefined-key-beside-a-gsi-without-throughput",
     {**PROVISIONED, "LocalSecondaryIndexes": two_lsis(NULL), "GlobalSecondaryIndexes": [gsi(ALL)]},
     UNKNOWN),
    ("lsi-projection-before-a-later-lsi-undefined-key-beside-an-empty-gsi-list",
     {"LocalSecondaryIndexes": two_lsis(KEYS_ATTRS), "GlobalSecondaryIndexes": []},
     KEYS_ONLY_ATTRS),
    ("lsi-projection-before-a-later-lsi-undefined-key-beside-a-gsi-without-throughput",
     {**PROVISIONED, "LocalSecondaryIndexes": two_lsis(KEYS_ATTRS),
      "GlobalSecondaryIndexes": [gsi(ALL)]},
     KEYS_ONLY_ATTRS),
    ("range-key-before-an-lsi-null",
     {"KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
      "AttributeDefinitions": [{"AttributeName": n, "AttributeType": "S"} for n in ("pk", "g", "l")],
      "LocalSecondaryIndexes": [lsi(NULL)], "GlobalSecondaryIndexes": [gsi(ALL, key="zz")]},
     INVALID + "Table KeySchema does not have a range key, which is required when specifying a "
     "LocalSecondaryIndex"),
    ("gsi-null-before-a-gsi-without-throughput",
     {**PROVISIONED, "GlobalSecondaryIndexes": [{**gsi(NULL), **THROUGHPUT}, gsi(ALL, "gsi2")]},
     UNKNOWN),
    ("lsi-null-before-a-gsi-without-throughput",
     {**PROVISIONED, "LocalSecondaryIndexes": [lsi(NULL)], "GlobalSecondaryIndexes": [gsi(ALL)]},
     UNKNOWN),
    ("lsi-null-before-a-gsi-hash-and-range-on-one-name",
     {"LocalSecondaryIndexes": [lsi(NULL)], "GlobalSecondaryIndexes": [GSI_ON_G_TWICE]}, UNKNOWN),
    ("gsi-null-before-a-gsi-hash-and-range-on-one-name",
     {"GlobalSecondaryIndexes": [gsi(NULL), GSI_ON_G_TWICE]}, UNKNOWN),
    ("gsi-null-beside-an-lsi-before-a-gsi-hash-and-range-on-one-name",
     {"LocalSecondaryIndexes": [lsi(ALL)], "GlobalSecondaryIndexes": [gsi(NULL), GSI_ON_G_TWICE]},
     UNKNOWN),
    ("lsi-null-before-an-lsi-hash-and-range-on-one-name",
     {"LocalSecondaryIndexes": [lsi(NULL), lsi(ALL, "lsi2", "pk")]}, UNKNOWN),
]


@pytest.mark.parametrize(("members", "message"), [r[1:] for r in CREATE], ids=[r[0] for r in CREATE])
def test_create_table(dynamodb_client, members, message):
    assert answer("CreateTable", create_table(**members)) == (400, ("ValidationException", message))


def test_the_lsi_count_answers_before_an_lsi_null(dynamodb_client):
    """Measured 2026-12-31: `Number of LocalSecondaryIndexes exceeds per-table
    limit of 5`. ExtendDB words the count its own way (#1041), so the row
    checks the fault, not the text."""
    members = {"LocalSecondaryIndexes": [lsi(NULL)] + [lsi(ALL, f"lsi{n}") for n in range(2, 7)],
               "GlobalSecondaryIndexes": [gsi(ALL, key="zz")]}
    status, (error, message) = answer("CreateTable", create_table(**members))
    assert (status, error) == (400, "ValidationException")
    assert message.startswith(INVALID), message
    assert "LocalSecondaryIndexes" in message and "limit of 5" in message, message


def index_create(projection: dict, key: str = "g", **extra) -> dict:
    return {"Create": {**gsi(projection, key=key), **extra}}


UPDATE = [
    ("null", [index_create(NULL)], {}, UNKNOWN),
    ("empty", [index_create({})], {}, UNKNOWN),
    ("attributes-only", [index_create({"NonKeyAttributes": ["n"]})], {}, UNKNOWN),
    ("beside-a-delete", [index_create(NULL), {"Delete": {"IndexName": "gsi9"}}], {}, UNKNOWN),
    ("two-creates", [index_create(NULL), {"Create": gsi(ALL, "gsi2")}], {}, UNKNOWN),
    ("before-a-stream", [index_create(NULL)],
     {"StreamSpecification": {"StreamEnabled": True, "StreamViewType": "KEYS_ONLY"}}, UNKNOWN),
    ("before-a-stream-without-a-view-type", [index_create(NULL)],
     {"StreamSpecification": {"StreamEnabled": True}}, UNKNOWN),
    ("before-a-disable-with-a-view-type", [index_create({})],
     {"StreamSpecification": {"StreamEnabled": False, "StreamViewType": "KEYS_ONLY"}}, UNKNOWN),
    ("before-a-later-undefined-index-key",
     [index_create(NULL), {"Create": gsi(ALL, "gsi2", key="zz")}], {}, UNKNOWN),
    (
        "after-an-earlier-undefined-index-key",
        [{"Create": gsi(ALL, "gsi2", key="zz")}, index_create(NULL)],
        {},
        INVALID + "Some index key attributes are not defined in AttributeDefinitions. "
        "Keys: [zz], AttributeDefinitions: [pk, g]",
    ),
    ("vector-create-null", [], {"VectorIndexUpdates": [{"Create": vector(NULL)}]}, UNKNOWN),
    ("vector-create-empty", [], {"VectorIndexUpdates": [{"Create": vector({})}]}, UNKNOWN),
    (
        "vector-create-outside-the-set",
        [],
        {"VectorIndexUpdates": [{"Create": vector({"ProjectionType": "x"})}]},
        "1 validation error detected: Value 'x' at "
        "'vectorIndexUpdates.1.member.create.projection.projectionType' failed to satisfy "
        "constraint: Member must satisfy enum value set: [ALL, INCLUDE, KEYS_ONLY]",
    ),
    (
        "undefined-index-key-first",
        [index_create(NULL, key="zz")],
        {},
        INVALID + "Some index key attributes are not defined in AttributeDefinitions. "
        "Keys: [zz], AttributeDefinitions: [pk, g]",
    ),
    (
        "provisioned-without-throughput-first",
        [index_create(NULL)],
        {"BillingMode": "PROVISIONED"},
        INVALID + "ProvisionedThroughput must be specified when BillingMode is PROVISIONED",
    ),
    # Measured 2026-12-28: a vector index Create answers its null after its
    # element rules and before the next element.
    ("vector-create-null-after-an-element-without-an-action", [],
     {"VectorIndexUpdates": [{"Update": {"IndexName": "x"}}, {"Create": vector(NULL)}]},
     INVALID + "One of VectorIndexUpdate.Create or VectorIndexUpdate.Delete must not be null"),
    ("vector-create-null-after-its-attribute-definitions", [],
     {"VectorIndexUpdates": [{"Create": {**vector(NULL), "VectorAttribute": {"AttributeName": "pk"}}}]},
     INVALID + "Conflicting attribute definition for 'pk'. An attribute cannot be defined in "
     "AttributeDefinitions when used as a VectorAttribute."),
    ("vector-create-null-before-a-later-element", [],
     {"VectorIndexUpdates": [{"Create": vector(NULL)}, {}]}, UNKNOWN),
    ("vector-create-null-after-its-dimensions", [],
     {"VectorIndexUpdates": [{"Create": vector(NULL, dimensions=0)}]},
     "1 validation error detected: Value '0' at 'vectorIndexUpdates.1.member.create.dimensions' "
     "failed to satisfy constraint: Member must have value greater than or equal to 1"),
]


@pytest.fixture(scope="module")
def existing_table(dynamodb_client):
    name = f"null-pt-{uuid.uuid4().hex[:10]}"
    try:
        dynamodb_client.create_table(
            TableName=name, BillingMode="PAY_PER_REQUEST",
            KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}],
            AttributeDefinitions=[{"AttributeName": "pk", "AttributeType": "S"}],
        )
        wait_for_active(dynamodb_client, name)
        yield name
    finally:
        _cleanup(dynamodb_client, None, name)


@pytest.mark.parametrize("exists", [False, True], ids=["missing-table", "existing-table"])
@pytest.mark.parametrize(("updates", "extra", "message"), [r[1:] for r in UPDATE],
                         ids=[r[0] for r in UPDATE])
def test_update_table_index_create(existing_table, exists, updates, extra, message):
    table = existing_table if exists else f"null-pt-missing-{uuid.uuid4().hex[:10]}"
    defs = [{"AttributeName": n, "AttributeType": "S"} for n in ("pk", "g")]
    body = {"TableName": table, "AttributeDefinitions": defs, **extra}
    if updates:
        body["GlobalSecondaryIndexUpdates"] = updates
    got = answer("UpdateTable", body)
    # A backend without vector indexes refuses a vector index change first.
    if (
        "VectorIndexUpdates" in extra
        and got == (400, ("ValidationException", INDEX_NOT_SUPPORTED))
        and expect_vectors() is not True
    ):
        pytest.skip("the target backend does not support vector indexes")
    assert got == (400, ("ValidationException", message))


@pytest.mark.parametrize(
    ("operation", "body"),
    [
        ("CreateTable", create_table(GlobalSecondaryIndexes=[gsi(NULL)],
                                     SSESpecification={"Enabled": 5})),
        ("CreateTable", create_table(LocalSecondaryIndexes=[lsi(NULL)],
                                     SSESpecification={"Enabled": 5})),
        ("CreateTable", create_table(GlobalSecondaryIndexes=[gsi({})], ResourcePolicy=5)),
        ("UpdateTable", {"TableName": "null-pt-missing-table",
                         "AttributeDefinitions": [{"AttributeName": "g", "AttributeType": "S"}],
                         "GlobalSecondaryIndexUpdates": [index_create(NULL)],
                         "SSESpecification": {"Enabled": 5}}),
    ],
    ids=["gsi-sse-enabled-number", "lsi-sse-enabled-number", "resource-policy-number",
         "update-sse-enabled-number"],
)
def test_a_member_of_the_wrong_type_comes_first(dynamodb_client, operation, body):
    """Measured 2026-12-25: SerializationException."""
    status, (error, _) = answer(operation, body)
    assert (status, error) == (400, "SerializationException")
