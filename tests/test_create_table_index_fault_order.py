# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""CreateTable with two index faults: which one DynamoDB answers.

The service checks the local secondary indexes (LSIs) before the global
secondary indexes (GSIs). For the LSIs it checks their count and a table
without a range key, then each LSI in turn: an undefined key, its key schema,
a name an earlier LSI has, and its projection. Then each GSI in turn: its
throughput on an on-demand table, an undefined key, its key schema, a name an
LSI or an earlier GSI has, and its projection. An empty GSI key schema, a
member constraint, comes before all of them. A PROVISIONED GSI without
throughput comes after the LSIs and the GSIs listed before it.

Every row was sent twice in us-east-1 on 2026-12-29 (the rows that pin the
answers this change moved, on 2026-12-31) on a table name that does not
exist, with the same answer both times. Each row is an on-demand table
keyed on ``pk`` HASH and ``sk`` RANGE with ``pk``, ``sk``, ``g``, ``h`` and
``l`` defined as S, unless the row says otherwise. Every index projects
KEYS_ONLY unless the row says otherwise.

The rows here are those whose answer has the same text in ExtendDB. The texts
of the index key schema shape faults and of the LSI count differ from the
service's (#1041), so the count rows check that the count is the fault
answered. Within one index the service answers an undefined key before the
key schema shape (#1493); those rows are not here.
"""

from __future__ import annotations

import pytest

from conftest import REPEATED_NAME, refused_create

INVALID = "One or more parameter values were invalid: "
INCLUDE = f"{INVALID}ProjectionType is INCLUDE, but NonKeyAttributes is not specified"
KEYS_ONLY = f"{INVALID}ProjectionType is KEYS_ONLY, but NonKeyAttributes is specified"
NO_RANGE = (
    f"{INVALID}Table KeySchema does not have a range key, which is required when "
    "specifying a LocalSecondaryIndex"
)
DUPLICATE = f"{INVALID}Duplicate index name: dup"
PT = {"ReadCapacityUnits": 1, "WriteCapacityUnits": 1}
TOO_FEW = "Invalid KeySchema: Some index key attribute have no definition"


def undefined(keys, defs="sk, h, pk, l, g"):
    return (
        f"{INVALID}Some index key attributes are not defined in AttributeDefinitions. "
        f"Keys: [{keys}], AttributeDefinitions: [{defs}]"
    )


def ks(*pairs):
    return [{"AttributeName": n, "KeyType": t} for n, t in pairs]


def ad(*names):
    return [{"AttributeName": n, "AttributeType": "S"} for n in names]


KO = {"ProjectionType": "KEYS_ONLY"}
INC = {"ProjectionType": "INCLUDE"}
KO_NKA = {"ProjectionType": "KEYS_ONLY", "NonKeyAttributes": ["z"]}
G_RANGE = ks(("g", "RANGE"))
LSI_TWO_HASH = ks(("pk", "HASH"), ("l", "HASH"))
LSI_UNDEFINED = ks(("pk", "HASH"), ("x", "RANGE"))


def lsi(name="lsi1", keys=None, proj=KO):
    keys = keys if keys is not None else ks(("pk", "HASH"), ("l", "RANGE"))
    return {"IndexName": name, "KeySchema": keys, "Projection": proj}


def gsi(name="gsi1", keys=None, proj=KO):
    keys = keys if keys is not None else ks(("g", "HASH"))
    return {"IndexName": name, "KeySchema": keys, "Projection": proj}


def gsi_pt(name="gsi1", keys=None, proj=KO):
    return dict(gsi(name, keys, proj), ProvisionedThroughput=PT)


def on_demand(name):
    return (
        f"{INVALID}ProvisionedThroughput should not be specified for index: {name} "
        "when BillingMode is PAY_PER_REQUEST"
    )


def provisioned(**members):
    return body(BillingMode="PROVISIONED", ProvisionedThroughput=PT, **members)


def body(**members):
    request = {
        "KeySchema": ks(("pk", "HASH"), ("sk", "RANGE")),
        "AttributeDefinitions": ad("pk", "sk", "g", "h", "l"),
        "BillingMode": "PAY_PER_REQUEST",
    }
    request.update(members)
    return request


FIVE_LSIS = [lsi(f"lsi{i}") for i in range(1, 6)]
LSI_TWO_PK = ks(("pk", "HASH"), ("pk", "HASH"))
VECTOR_DUP = {
    "IndexName": "dup",
    "VectorAttribute": {"AttributeName": "emb"},
    "Dimensions": 4,
    "DistanceFunction": "COSINE",
    "Projection": KO,
}

# (label, request, the service's answer)
ROWS = [
    (
        "table_without_range_before_lsi_repeated_name",
        body(
            KeySchema=ks(("pk", "HASH")),
            AttributeDefinitions=ad("pk", "g", "l"),
            LocalSecondaryIndexes=[lsi(keys=LSI_TWO_PK)],
        ),
        NO_RANGE,
    ),
    (
        "lsi_projection_before_undefined_gsi_repeated_name",
        body(
            LocalSecondaryIndexes=[lsi(proj=INC)],
            GlobalSecondaryIndexes=[gsi(keys=ks(("a0", "HASH"), ("a0", "HASH")))],
        ),
        INCLUDE,
    ),
    (
        "gsi_projection_before_vector_index_shared_name",
        body(GlobalSecondaryIndexes=[gsi("dup", proj=INC)], VectorIndexes=[VECTOR_DUP]),
        INCLUDE,
    ),
    (
        "lsi_projection_before_vector_index_shared_name",
        body(LocalSecondaryIndexes=[lsi("dup", proj=INC)], VectorIndexes=[VECTOR_DUP]),
        INCLUDE,
    ),
    (
        "table_key_definitions_before_gsi_on_demand_throughput",
        body(AttributeDefinitions=ad("sk", "g"), GlobalSecondaryIndexes=[gsi_pt()]),
        undefined("sk, pk", "sk, g"),
    ),
    (
        "table_key_definitions_before_gsi_on_demand_throughput_repeated_name",
        body(
            AttributeDefinitions=ad("sk", "g"),
            GlobalSecondaryIndexes=[gsi_pt(keys=ks(("g", "HASH"), ("g", "HASH")))],
        ),
        undefined("sk, pk", "sk, g"),
    ),
    (
        "lsi_projection_before_gsi_shape_provisioned",
        body(
            BillingMode="PROVISIONED",
            ProvisionedThroughput=PT,
            LocalSecondaryIndexes=[lsi(proj=INC)],
            GlobalSecondaryIndexes=[
                dict(gsi("gsi1", G_RANGE), ProvisionedThroughput=PT),
                dict(gsi("gsi2", ks(("h", "HASH"))), ProvisionedThroughput=PT),
            ],
        ),
        INCLUDE,
    ),
    (
        "lsi_repeated_name_before_gsi_shape",
        body(
            AttributeDefinitions=ad("pk", "sk", "g"),
            LocalSecondaryIndexes=[lsi(keys=ks(("pk", "HASH"), ("pk", "HASH")))],
            GlobalSecondaryIndexes=[gsi(keys=G_RANGE)],
        ),
        REPEATED_NAME,
    ),
    (
        "lsi_projection_before_gsi_shape",
        body(LocalSecondaryIndexes=[lsi(proj=INC)], GlobalSecondaryIndexes=[gsi(keys=G_RANGE)]),
        INCLUDE,
    ),
    (
        "lsi_undefined_key_before_gsi_shape",
        body(
            LocalSecondaryIndexes=[lsi(keys=LSI_UNDEFINED)],
            GlobalSecondaryIndexes=[gsi(keys=G_RANGE)],
        ),
        undefined("x, pk"),
    ),
    (
        "table_without_range_before_gsi_shape",
        body(
            KeySchema=ks(("pk", "HASH")),
            AttributeDefinitions=ad("pk", "g", "l"),
            LocalSecondaryIndexes=[lsi()],
            GlobalSecondaryIndexes=[gsi(keys=G_RANGE)],
        ),
        NO_RANGE,
    ),
    (
        "lsi_keys_only_with_attributes_before_gsi_shape",
        body(LocalSecondaryIndexes=[lsi(proj=KO_NKA)], GlobalSecondaryIndexes=[gsi(keys=G_RANGE)]),
        KEYS_ONLY,
    ),
    (
        "lsi_projection_before_gsi_undefined_key",
        body(
            LocalSecondaryIndexes=[lsi(proj=INC)],
            GlobalSecondaryIndexes=[gsi(keys=ks(("x", "HASH")))],
        ),
        INCLUDE,
    ),
    (
        "lsi_projection_before_gsi_projection",
        body(LocalSecondaryIndexes=[lsi(proj=INC)], GlobalSecondaryIndexes=[gsi(proj=KO_NKA)]),
        INCLUDE,
    ),
    (
        "lsi_projection_before_gsi_repeated_name",
        body(
            LocalSecondaryIndexes=[lsi(proj=INC)],
            GlobalSecondaryIndexes=[gsi(keys=ks(("g", "HASH"), ("g", "HASH")))],
        ),
        INCLUDE,
    ),
    (
        "lsi_duplicate_name_before_gsi_shape",
        body(
            LocalSecondaryIndexes=[lsi("dup"), lsi("dup")],
            GlobalSecondaryIndexes=[gsi(keys=G_RANGE)],
        ),
        DUPLICATE,
    ),
    (
        "lsi_projection_before_name_shared_with_gsi",
        body(LocalSecondaryIndexes=[lsi("dup", proj=INC)], GlobalSecondaryIndexes=[gsi("dup")]),
        INCLUDE,
    ),
    (
        "lsi_duplicate_name_before_its_projection",
        body(LocalSecondaryIndexes=[lsi("dup"), lsi("dup", proj=INC)]),
        DUPLICATE,
    ),
    (
        "gsi_duplicate_name_before_its_projection",
        body(GlobalSecondaryIndexes=[gsi("dup"), gsi("dup", proj=INC)]),
        DUPLICATE,
    ),
    (
        "gsi_projection_before_later_gsi_shape",
        body(GlobalSecondaryIndexes=[gsi("gsiA", proj=INC), gsi("gsiB", G_RANGE)]),
        INCLUDE,
    ),
    (
        "gsi_undefined_key_before_later_gsi_shape",
        body(GlobalSecondaryIndexes=[gsi("gsiA", ks(("x", "HASH"))), gsi("gsiB", G_RANGE)]),
        undefined("x"),
    ),
    (
        "gsi_projection_before_later_gsi_undefined_key",
        body(GlobalSecondaryIndexes=[gsi("gsiA", proj=KO_NKA), gsi("gsiB", ks(("x", "HASH")))]),
        KEYS_ONLY,
    ),
    (
        "gsi_include_before_later_gsi_undefined_key",
        body(GlobalSecondaryIndexes=[gsi("gsiA", proj=INC), gsi("gsiB", ks(("x", "HASH")))]),
        INCLUDE,
    ),
    (
        "lsi_projection_before_later_lsi_shape",
        body(LocalSecondaryIndexes=[lsi("lsiA", proj=INC), lsi("lsiB", LSI_TWO_HASH)]),
        INCLUDE,
    ),
    (
        "lsi_undefined_key_before_later_lsi_shape",
        body(LocalSecondaryIndexes=[lsi("lsiA", LSI_UNDEFINED), lsi("lsiB", LSI_TWO_HASH)]),
        undefined("x, pk"),
    ),
    (
        "lsi_projection_before_later_lsi_undefined_key",
        body(LocalSecondaryIndexes=[lsi("lsiA", proj=INC), lsi("lsiB", LSI_UNDEFINED)]),
        INCLUDE,
    ),
    (
        "lsi_projection_before_stream_specification",
        body(
            StreamSpecification={"StreamEnabled": True},
            LocalSecondaryIndexes=[lsi(proj=INC)],
            GlobalSecondaryIndexes=[gsi(keys=G_RANGE)],
        ),
        INCLUDE,
    ),
    (
        "table_without_range_before_lsi_shape",
        body(
            KeySchema=ks(("pk", "HASH")),
            AttributeDefinitions=ad("pk", "g", "l"),
            LocalSecondaryIndexes=[lsi(keys=LSI_TWO_HASH)],
        ),
        NO_RANGE,
    ),
    (
        "table_without_range_before_lsi_undefined_key",
        body(
            KeySchema=ks(("pk", "HASH")),
            AttributeDefinitions=ad("pk", "g", "l"),
            LocalSecondaryIndexes=[lsi(keys=LSI_UNDEFINED)],
        ),
        NO_RANGE,
    ),
    (
        "gsi_undefined_key_before_its_duplicate_name",
        body(GlobalSecondaryIndexes=[gsi("dup"), gsi("dup", ks(("x", "HASH")))]),
        undefined("x"),
    ),
    (
        "lsi_undefined_key_before_its_duplicate_name",
        body(LocalSecondaryIndexes=[lsi("dup"), lsi("dup", LSI_UNDEFINED)]),
        undefined("x, pk"),
    ),
    (
        "gsi_undefined_key_before_name_shared_with_lsi",
        body(
            LocalSecondaryIndexes=[lsi("dup")],
            GlobalSecondaryIndexes=[gsi("dup", ks(("x", "HASH")))],
        ),
        undefined("x"),
    ),
    (
        "name_shared_with_lsi_before_gsi_projection",
        body(LocalSecondaryIndexes=[lsi("dup")], GlobalSecondaryIndexes=[gsi("dup", proj=INC)]),
        DUPLICATE,
    ),
    (
        "gsi_repeated_name_before_its_duplicate_name",
        body(GlobalSecondaryIndexes=[gsi("dup"), gsi("dup", ks(("g", "HASH"), ("g", "HASH")))]),
        REPEATED_NAME,
    ),
    (
        "lsi_duplicate_name_before_gsi_projection",
        body(
            LocalSecondaryIndexes=[lsi("dup"), lsi("dup")],
            GlobalSecondaryIndexes=[gsi("gsiA", proj=INC)],
        ),
        DUPLICATE,
    ),
    (
        "multipart_gsi_repeated_name_after_lsi_projection",
        body(
            LocalSecondaryIndexes=[lsi(proj=INC)],
            GlobalSecondaryIndexes=[gsi(keys=ks(("g", "HASH"), ("h", "HASH"), ("g", "RANGE")))],
        ),
        INCLUDE,
    ),
    (
        "multipart_gsi_undefined_key_after_lsi_projection",
        body(
            AttributeDefinitions=ad("pk", "sk", "g", "l"),
            LocalSecondaryIndexes=[lsi(proj=INC)],
            GlobalSecondaryIndexes=[gsi(keys=ks(("g", "HASH"), ("h", "HASH")))],
        ),
        INCLUDE,
    ),
    (
        "gsi_too_few_definitions",
        body(
            KeySchema=ks(("pk", "HASH")),
            AttributeDefinitions=ad("pk"),
            GlobalSecondaryIndexes=[gsi(keys=ks(("pk", "HASH"), ("x", "RANGE")))],
        ),
        TOO_FEW,
    ),
    (
        "lsi_duplicate_name_before_empty_gsi_list",
        body(
            LocalSecondaryIndexes=[lsi("dup"), lsi("dup", proj=INC)],
            GlobalSecondaryIndexes=[],
        ),
        DUPLICATE,
    ),
    (
        "lsi_projection_before_later_lsi_shape_and_empty_gsi_list",
        body(
            LocalSecondaryIndexes=[lsi("lsiA", proj=INC), lsi("lsiB", LSI_TWO_HASH)],
            GlobalSecondaryIndexes=[],
        ),
        INCLUDE,
    ),
]

# A GSI with ProvisionedThroughput on an on-demand table. The service answers
# it at the start of that index: after the LSI faults and the faults of the
# GSIs listed before it, before the index's own key schema.
ON_DEMAND_ROWS = [
    (
        "after_lsi_projection",
        body(LocalSecondaryIndexes=[lsi(proj=INC)], GlobalSecondaryIndexes=[gsi_pt()]),
        INCLUDE,
    ),
    (
        "after_lsi_undefined_key",
        body(LocalSecondaryIndexes=[lsi(keys=LSI_UNDEFINED)], GlobalSecondaryIndexes=[gsi_pt()]),
        undefined("x, pk"),
    ),
    (
        "after_lsi_duplicate_name",
        body(LocalSecondaryIndexes=[lsi("dup"), lsi("dup")], GlobalSecondaryIndexes=[gsi_pt()]),
        DUPLICATE,
    ),
    (
        "after_table_without_range",
        body(
            KeySchema=ks(("pk", "HASH")),
            AttributeDefinitions=ad("pk", "g", "l"),
            LocalSecondaryIndexes=[lsi()],
            GlobalSecondaryIndexes=[gsi_pt()],
        ),
        NO_RANGE,
    ),
    (
        "after_earlier_gsi_projection",
        body(GlobalSecondaryIndexes=[gsi("gsiA", proj=INC), gsi_pt("gsiB")]),
        INCLUDE,
    ),
    (
        "before_its_key_schema",
        body(GlobalSecondaryIndexes=[gsi_pt(keys=G_RANGE)]),
        on_demand("gsi1"),
    ),
    (
        "before_its_undefined_key",
        body(GlobalSecondaryIndexes=[gsi_pt(keys=ks(("x", "HASH")))]),
        on_demand("gsi1"),
    ),
]

# A PROVISIONED table and a GSI without ProvisionedThroughput. The service
# answers a name that an earlier GSI shares with an LSI or with another
# earlier GSI first.
PROVISIONED_ROWS = [
    (
        "lsi_name_on_earlier_gsi",
        provisioned(
            LocalSecondaryIndexes=[lsi("dup")], GlobalSecondaryIndexes=[gsi_pt("dup"), gsi("gsiB")]
        ),
    ),
    (
        "lsi_name_on_earlier_gsi_with_include",
        provisioned(
            LocalSecondaryIndexes=[lsi("dup")],
            GlobalSecondaryIndexes=[gsi_pt("dup", proj=INC), gsi("gsiB")],
        ),
    ),
    (
        "two_earlier_gsis_share_a_name",
        provisioned(GlobalSecondaryIndexes=[gsi_pt("dup"), gsi_pt("dup"), gsi("gsiC")]),
    ),
    (
        "lsis_share_a_name",
        provisioned(LocalSecondaryIndexes=[lsi("dup"), lsi("dup")], GlobalSecondaryIndexes=[gsi()]),
    ),
]

# An empty GSI key schema, a member constraint, beside a fault the service
# answers after it. The service's text is `1 validation error detected: Value
# '[]' at 'globalSecondaryIndexes.<n>.member.keySchema' failed to satisfy
# constraint: Member must have length greater than or equal to 1`; ExtendDB's
# text differs (#1041).
EMPTY_KEY_SCHEMA_ROWS = [
    (
        "before_lsi_projection",
        body(LocalSecondaryIndexes=[lsi(proj=INC)], GlobalSecondaryIndexes=[gsi(keys=[])]),
    ),
    (
        "before_lsi_undefined_key",
        body(
            LocalSecondaryIndexes=[lsi(keys=LSI_UNDEFINED)], GlobalSecondaryIndexes=[gsi(keys=[])]
        ),
    ),
    (
        "before_table_without_range",
        body(
            KeySchema=ks(("pk", "HASH")),
            AttributeDefinitions=ad("pk", "g", "l"),
            LocalSecondaryIndexes=[lsi()],
            GlobalSecondaryIndexes=[gsi(keys=[])],
        ),
    ),
    (
        "before_lsi_duplicate_name",
        body(LocalSecondaryIndexes=[lsi("dup"), lsi("dup")], GlobalSecondaryIndexes=[gsi(keys=[])]),
    ),
    (
        "before_earlier_gsi_projection",
        body(GlobalSecondaryIndexes=[gsi("gsiA", proj=INC), gsi("gsiB", [])]),
    ),
    (
        "before_earlier_gsi_key_schema",
        body(GlobalSecondaryIndexes=[gsi("gsiA", G_RANGE), gsi("gsiB", [])]),
    ),
    (
        "before_earlier_gsi_on_demand_throughput",
        body(GlobalSecondaryIndexes=[gsi_pt("gsiA"), gsi("gsiB", [])]),
    ),
    (
        "before_lsi_projection_provisioned",
        provisioned(LocalSecondaryIndexes=[lsi(proj=INC)], GlobalSecondaryIndexes=[gsi(keys=[])]),
    ),
]

# Six LSIs, with another fault the service answers after the count. The
# service's text is `Number of LocalSecondaryIndexes exceeds per-table limit
# of 5`; ExtendDB's count text differs (#1041).
COUNT_ROWS = [
    (
        "before_last_lsi_repeated_name",
        body(LocalSecondaryIndexes=FIVE_LSIS + [lsi("lsi6", LSI_TWO_PK)]),
    ),
    (
        "before_gsi_on_demand_throughput",
        body(LocalSecondaryIndexes=[lsi("lsi0")] + FIVE_LSIS, GlobalSecondaryIndexes=[gsi_pt()]),
    ),
    (
        "before_gsi_shape",
        body(
            LocalSecondaryIndexes=[lsi("lsi0")] + FIVE_LSIS,
            GlobalSecondaryIndexes=[gsi(keys=G_RANGE)],
        ),
    ),
    (
        "before_gsi_projection",
        body(
            LocalSecondaryIndexes=[lsi("lsi0")] + FIVE_LSIS, GlobalSecondaryIndexes=[gsi(proj=INC)]
        ),
    ),
    ("before_first_lsi_shape", body(LocalSecondaryIndexes=[lsi("lsi0", LSI_TWO_HASH)] + FIVE_LSIS)),
    (
        "before_last_lsi_projection",
        body(LocalSecondaryIndexes=[lsi("lsi0")] + FIVE_LSIS[:4] + [lsi("lsi5", proj=INC)]),
    ),
    (
        "before_table_without_range",
        body(
            KeySchema=ks(("pk", "HASH")),
            AttributeDefinitions=ad("pk", "g", "l"),
            LocalSecondaryIndexes=[lsi("lsi0")] + FIVE_LSIS,
        ),
    ),
    (
        "before_first_lsi_undefined_key",
        body(LocalSecondaryIndexes=[lsi("lsi0", LSI_UNDEFINED)] + FIVE_LSIS),
    ),
    (
        "before_duplicate_name",
        body(LocalSecondaryIndexes=[lsi("dup")] + FIVE_LSIS[:4] + [lsi("dup")]),
    ),
]


@pytest.mark.parametrize("label,request_body,expected", ROWS, ids=[r[0] for r in ROWS])
def test_the_first_index_fault_is_answered(
    dynamodb_client_no_validation, unique_table_name, label, request_body, expected
):
    assert (
        refused_create(dynamodb_client_no_validation, unique_table_name, **request_body) == expected
    )


@pytest.mark.parametrize("label,request_body", COUNT_ROWS, ids=[r[0] for r in COUNT_ROWS])
def test_the_lsi_count_is_answered_first(
    dynamodb_client_no_validation, unique_table_name, label, request_body
):
    message = refused_create(dynamodb_client_no_validation, unique_table_name, **request_body)
    assert message.startswith(INVALID) and "LocalSecondaryIndexes" in message, message
    assert "limit of 5" in message, message


@pytest.mark.parametrize(
    "label,request_body,expected", ON_DEMAND_ROWS, ids=[r[0] for r in ON_DEMAND_ROWS]
)
def test_on_demand_gsi_throughput_is_answered_at_its_index(
    dynamodb_client_no_validation, unique_table_name, label, request_body, expected
):
    assert (
        refused_create(dynamodb_client_no_validation, unique_table_name, **request_body) == expected
    )


@pytest.mark.parametrize(
    "label,request_body", PROVISIONED_ROWS, ids=[r[0] for r in PROVISIONED_ROWS]
)
def test_a_shared_name_comes_before_missing_gsi_throughput(
    dynamodb_client_no_validation, unique_table_name, label, request_body
):
    assert (
        refused_create(dynamodb_client_no_validation, unique_table_name, **request_body)
        == DUPLICATE
    )


@pytest.mark.parametrize(
    "label,request_body", EMPTY_KEY_SCHEMA_ROWS, ids=[r[0] for r in EMPTY_KEY_SCHEMA_ROWS]
)
def test_an_empty_gsi_key_schema_is_answered_first(
    dynamodb_client_no_validation, unique_table_name, label, request_body
):
    message = refused_create(dynamodb_client_no_validation, unique_table_name, **request_body)
    assert (
        "member.keySchema" in message or "No defined key schema for index: gsi" in message
    ), message
