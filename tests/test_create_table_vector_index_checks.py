# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""CreateTable refusals for an empty ``VectorIndexes`` list, an unused
attribute definition, the budget of 100 projected attributes and the limit of
20 GSIs, in which the vector indexes count, and their order beside the other
CreateTable checks. UpdateTable refusals of an index Create over the budget,
on a table whose vector index counts, the refusals of a vector index Create
that come ahead of the budget, and a GSI Create past the limit of 20 GSIs.

Each row is a CreateTable or UpdateTable request that Amazon DynamoDB refused
in us-east-1 on 17 Dec 2026 (the rows unused-keys-in-a-tree and
unused-keys-in-a-kept-tree on 18 Dec 2026, the rows of the limit of 20 GSIs
on 19 Dec 2026, the rows of an index Update with only OnDemandThroughput on
20 Dec 2026), twice, with the same answer both times, except the four rows
of an index Update that carries nothing beside a Create, which got either
of two texts. The row billing-before-a-table-key has the shape of a vector
index Create on the key of a PROVISIONED table with no index, which
DynamoDB refused with the same text twice on 2 Jan 2027. No CreateTable row creates a table. One test creates a table of 15 GSIs and 5 vector indexes,
which DynamoDB accepted. The UpdateTable rows go to three tables at the
budget and three tables of 20 indexes, which keep their indexes. The budget
counts the ``NonKeyAttributes`` of each global and local
secondary index, and for each vector index that projects ``INCLUDE`` or
``KEYS_ONLY`` the names of its ``NonKeyAttributes``, its vector attribute
and its ``INLINE_FILTER`` elements, each name once. A vector index that
projects ``ALL`` adds nothing. The unused definition text lists both sets in
the order the service lists them.
"""

from __future__ import annotations

import pytest

from conftest import _is_real_dynamodb, configured_backend, scoped_table
from search_vectors_wire import message, post_vector_table, signed_post, table_name, wait_active

PREFIX = "One or more parameter values were invalid: "
EMPTY = PREFIX + "List of VectorIndexes is empty"
INCLUDE_EMPTY = PREFIX + "ProjectionType is INCLUDE, but NonKeyAttributes is not specified"
DIMENSIONS = PREFIX + "Number of dimensions must be between 1 and 4096 inclusive."
SEARCH_SCHEMA_UNDEFINED = PREFIX + "One element in SearchSchema is not defined in attribute definitions"
LSI_RANGE = (
    PREFIX + "Table KeySchema does not have a range key, which is required when specifying "
    "a LocalSecondaryIndex"
)
STREAM_VIEW = PREFIX + "Table is being created with a stream enabled, UpdateViewType is required"
BILLING = PREFIX + "Vector indexes are only supported for PAY_PER_REQUEST tables"


def unused(defs: str, keys: str) -> str:
    return (
        f"{PREFIX}Some AttributeDefinitions are not used. AttributeDefinitions: [{defs}], "
        f"keys used: [{keys}]"
    )


def budget(count: int) -> str:
    return (
        f"{PREFIX}Number of projected attributes in all indexes exceeds limit of 100, "
        f"number of projected attributes:{count}"
    )


def undefined_keys(keys: str, defs: str) -> str:
    return (
        f"{PREFIX}Some index key attributes are not defined in AttributeDefinitions. "
        f"Keys: [{keys}], AttributeDefinitions: [{defs}]"
    )


def same_dimensions(attr: str) -> str:
    return (
        f"{PREFIX}Conflicting attribute definition for '{attr}'. All VectorIndexes on the same "
        "vector attribute must use the same dimensions."
    )


def defined_vector_attribute(attr: str) -> str:
    return (
        f"{PREFIX}Conflicting attribute definition for '{attr}'. An attribute cannot be "
        "defined in AttributeDefinitions when used as a VectorAttribute."
    )


def ad(name: str, kind: str = "S") -> dict:
    return {"AttributeName": name, "AttributeType": kind}


def vi(name, attr, dims=4, proj=None, ss=None, df="COSINE") -> dict:
    index = {
        "IndexName": name,
        "VectorAttribute": {"AttributeName": attr},
        "Dimensions": dims,
        "DistanceFunction": df,
        "Projection": proj or {"ProjectionType": "KEYS_ONLY"},
    }
    if ss is not None:
        index["SearchSchema"] = [
            {"AttributeName": a, "SearchSchemaElementType": t} for a, t in ss
        ]
    return index


def inc(names: list[str]) -> dict:
    return {"ProjectionType": "INCLUDE", "NonKeyAttributes": names}


def gsi(name: str, key: str, proj: dict | None = None) -> dict:
    return {
        "IndexName": name,
        "KeySchema": [{"AttributeName": key, "KeyType": "HASH"}],
        "Projection": proj or {"ProjectionType": "KEYS_ONLY"},
    }


def lsi(key: str) -> dict:
    return {
        "IndexName": "lix",
        "KeySchema": [
            {"AttributeName": "pk", "KeyType": "HASH"},
            {"AttributeName": key, "KeyType": "RANGE"},
        ],
        "Projection": {"ProjectionType": "KEYS_ONLY"},
    }


def names(prefix: str, n: int) -> list[str]:
    return [f"{prefix}{i}" for i in range(n)]


def five(per: int = 19, first: dict | None = None) -> list[dict]:
    """``vectors-0`` to ``vectors-4`` on ``emb0`` to ``emb4``, each ``INCLUDE``
    with ``per`` names: each counts ``per`` + 1. ``first`` replaces index 0."""
    out = [vi(f"vectors-{p}", f"emb{p}", proj=inc(names(f"v{p}-", per))) for p in range(5)]
    if first is not None:
        out[0] = first
    return out


def body(defs: list[dict], **members) -> dict:
    return {
        "AttributeDefinitions": defs,
        "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
        "BillingMode": "PAY_PER_REQUEST",
        **members,
    }


PK = ad("pk")
SPARE = [PK, ad("spare")]
PK_SK = [{"AttributeName": "pk", "KeyType": "HASH"}, {"AttributeName": "sk", "KeyType": "RANGE"}]
ONE_VECTOR = [vi("idx.search", "emb")]
GSI_ONE_NAME = [gsi("idx", "gsi", inc(["g0"]))]
# 101 projected attributes: five vector indexes that count 20 each, and one name.
OVER = {"VectorIndexes": five(), "GlobalSecondaryIndexes": GSI_ONE_NAME}
STREAM_FAULT = {"StreamEnabled": True}
ONE = {"ReadCapacityUnits": 1, "WriteCapacityUnits": 1}
SIX_GSIS = [gsi(f"idx{i}", "gsi", inc(names(f"x{i}-", 17))) for i in range(6)]
GSIS_21 = [gsi(f"gix{i:02d}", "g") for i in range(21)]
TIER_FILTER = [("tier", "INLINE_FILTER")]
DIFFERENT_DIMENSIONS = [vi("vix0", "emb"), vi("vix1", "emb", dims=8)]
# Five GSIs that project 96 names (20, 20, 20, 20 and 16).
GSIS_96 = [gsi(f"idx{i}", "gsi", inc(names(f"g{i}-", n))) for i, n in enumerate([20, 20, 20, 20, 16])]
ALL = {"ProjectionType": "ALL"}
SIX_VECTORS = [vi(f"vix{i}", f"e{i}") for i in range(6)]
GSI_COUNT = PREFIX + "GlobalSecondaryIndex count exceeds the per-table limit of 20"
VECTOR_COUNT = PREFIX + "VectorIndex count exceeds the per-table limit of 5"


def gsis_and_vectors(gsis: int, vectors: int) -> dict:
    """``gsis`` GSIs on ``g`` and ``vectors`` vector indexes, each on its own attribute."""
    return body(
        [PK, ad("g")],
        GlobalSecondaryIndexes=[gsi(f"gix{i:02d}", "g") for i in range(gsis)],
        VectorIndexes=[vi(f"vix{i}", f"e{i}") for i in range(vectors)],
    )


TWELVE = [f"g{i:02d}" for i in range(1, 13)]
# Nine names in one bucket of 16, which split in 32; nine names in one bucket
# of 32, which split in 64.
NINE_16 = ["av", "af", "bw", "bg", "cx", "ch", "dy", "di", "ez"]
NINE_32 = ["aa", "bb", "cc", "dd", "ee", "ff", "gg", "hh", "ii"]


def gsis_on(keys: list[str], per: int = 1) -> list[dict]:
    """A GSI on each run of ``per`` keys: at most four HASH keys, then RANGE keys."""
    indexes = []
    for i in range(0, len(keys), per):
        index = gsi(f"gix{i // per:02d}", keys[i])
        index["KeySchema"] = [
            {"AttributeName": k, "KeyType": "HASH" if j < 4 else "RANGE"} for j, k in enumerate(keys[i:i + per])
        ]
        indexes.append(index)
    return indexes


# The keys used of a table with seven GSIs of eight keys or fewer, in the
# order they are added.
TREE_KEYS = (
    "pk,acb,aac,aab,aae,aad,aag,aaf,aai,aah,aak,aaj,aam,aal,aao,aan,aaq,aap,aas,aar,aau,aat,aaw,aav,acc,aay,ass,aax,"
    "aee,ahb,aww,aaz,bed,afb,aaa,afa,agg,adb,aqq,ada,amm,abb,akk,aba,aoo,abd,aii,abc,abf,bih,abe,bml,abh"
).split(",")
# The keys used of a table with seven GSIs of eight keys, in the order they
# are added.
KEPT_TREE_KEYS = (
    "pk,cye,uhf,ltp,klc,dax,ugf,gst,zzt,xtw,ykw,zvm,ynh,hpm,ogx,mpz,byp,gqr,xyf,acz,arz,ekl,yyr,ams,jbx,fke,dnu,mzr,"
    "lsg,ajy,blz,nbt,bsq,iyp,lgl,ant,jwm,emh,bne,bge,foi,eql,xyn,twc,wbr,wpy,lyu,ygj,umg,eup,hbe,kjq,nbu,kdy,bxo,gyr,"
    "bsi"
).split(",")

ROWS = [
    # An empty list, an unused definition and the budget.
    ("empty-list", body(SPARE, VectorIndexes=[]), EMPTY),
    (
        "unused-beside-search-schema-hash",
        body(
            [PK, ad("tenant"), ad("unused", "N")],
            VectorIndexes=[vi("idx.search", "emb", dims=8, ss=[("tenant", "HASH")])],
        ),
        unused("tenant, unused, pk", "pk, tenant"),
    ),
    (
        "unused-binary",
        body(
            [PK, ad("orphan", "B")],
            VectorIndexes=[
                vi("idx.search", "emb", dims=2, df="DOT_PRODUCT", proj={"ProjectionType": "ALL"})
            ],
        ),
        unused("orphan, pk", "pk"),
    ),
    ("budget-101", body([PK, ad("gsi")], **OVER), budget(101)),
    (
        "budget-102",
        body([PK, ad("gsi")], VectorIndexes=five(), GlobalSecondaryIndexes=[gsi("idx", "gsi", inc(["g0", "g1"]))]),
        budget(102),
    ),
    (
        "budget-inline-filter",
        body(
            [PK, ad("gsi"), ad("tier")],
            VectorIndexes=five(18, vi("vectors-0", "emb0", proj=inc(names("v0-", 18)), ss=TIER_FILTER)),
            GlobalSecondaryIndexes=[gsi("idx", "gsi", inc(names("g", 5)))],
        ),
        budget(101),
    ),
    # The order of the two lists of the unused definition text.
    ("unused-order-1", body([ad("orphan", "B"), PK], VectorIndexes=ONE_VECTOR), unused("orphan, pk", "pk")),
    ("unused-order-2", body([ad("a"), PK, ad("b")], VectorIndexes=ONE_VECTOR), unused("a, b, pk", "pk")),
    (
        "unused-order-range-key",
        body([PK, ad("sk"), ad("x")], VectorIndexes=ONE_VECTOR, KeySchema=PK_SK),
        unused("sk, x, pk", "sk, pk"),
    ),
    (
        "unused-gsi-hash-and-inline-filter",
        body(
            [PK, ad("g"), ad("tenant"), ad("tier"), ad("zz")],
            GlobalSecondaryIndexes=[gsi("gix", "g")],
            VectorIndexes=[vi("idx.search", "emb", ss=[("tenant", "HASH"), ("tier", "INLINE_FILTER")])],
        ),
        unused("zz, pk, tier, tenant, g", "tier, g, pk, tenant"),
    ),
    (
        "unused-order-4",
        body([ad("zeta"), PK, ad("alpha"), ad("mid")], VectorIndexes=ONE_VECTOR),
        unused("zeta, mid, pk, alpha", "pk"),
    ),
    (
        "unused-shared-bucket",
        body([PK, ad("sk"), ad("x"), ad("spare")], KeySchema=PK_SK, GlobalSecondaryIndexes=[gsi("gix", "x")]),
        unused("sk, x, pk, spare", "sk, x, pk"),
    ),
    # The keys used list an LSI key before a GSI key in one bucket: "Aa" and
    # "BB" have one Java hash, "q" and "a" share a bucket of 16.
    (
        "unused-lsi-key-before-gsi-key",
        body([PK, ad("sk"), ad("Aa"), ad("BB"), ad("spare")], KeySchema=PK_SK, LocalSecondaryIndexes=[lsi("Aa")],
             GlobalSecondaryIndexes=[gsi("gix", "BB")], VectorIndexes=[vi("vix", "emb")]),
        unused("sk, Aa, BB, pk, spare", "Aa, BB, sk, pk"),
    ),
    (
        "unused-lsi-key-before-gsi-key-shared-bucket",
        body([PK, ad("sk"), ad("a"), ad("q"), ad("spare")], KeySchema=PK_SK, LocalSecondaryIndexes=[lsi("q")],
             GlobalSecondaryIndexes=[gsi("gix", "a")], VectorIndexes=[vi("vix", "emb")]),
        unused("sk, a, q, pk, spare", "q, a, sk, pk"),
    ),
    # A table with a GSI or an LSI and no vector index gets the same text.
    (
        "unused-gsi-table",
        body([PK, ad("g"), ad("extra")], GlobalSecondaryIndexes=[gsi("gix", "g")]),
        unused("pk, g, extra", "g, pk"),
    ),
    (
        "unused-lsi-table",
        body([PK, ad("sk"), ad("l"), ad("extra")], KeySchema=PK_SK, LocalSecondaryIndexes=[lsi("l")]),
        unused("sk, pk, l, extra", "sk, pk, l"),
    ),
    # What the budget counts.
    (
        "budget-shared-vector-attribute",
        body(
            [PK, ad("gsi")],
            VectorIndexes=[vi(f"vectors-{p}", "emb", proj=inc(names(f"v{p}-", 19))) for p in range(5)],
            GlobalSecondaryIndexes=[gsi("idx", "gsi", inc(names("g", 6)))],
        ),
        budget(106),
    ),
    (
        "budget-no-hash-element",
        body(
            [PK, ad("gsi"), ad("tenant")],
            VectorIndexes=five(19, vi("vectors-0", "emb0", proj=inc(names("v0-", 19)), ss=[("tenant", "HASH")])),
            GlobalSecondaryIndexes=[gsi("idx", "gsi", inc(["g0", "g1"]))],
        ),
        budget(102),
    ),
    (
        "budget-name-once-per-index",
        body(
            [PK, ad("gsi"), ad("tier")],
            VectorIndexes=five(19, vi("vectors-0", "emb0", proj=inc(names("v0-", 18) + ["tier"]), ss=TIER_FILTER)),
            GlobalSecondaryIndexes=[gsi("idx", "gsi", inc(["g0", "g1"]))],
        ),
        budget(102),
    ),
    (
        "budget-table-key-name",
        body(
            [PK, ad("gsi")],
            VectorIndexes=five(19, vi("vectors-0", "emb0", proj=inc(names("v0-", 18) + ["pk"]))),
            GlobalSecondaryIndexes=[gsi("idx", "gsi", inc(["g0", "g1"]))],
        ),
        budget(102),
    ),
    # A vector index that projects ALL adds nothing: with 96 GSI names the
    # budget passes and the stream rule after it answers.
    (
        "budget-all-projection-adds-nothing",
        body([PK, ad("gsi")], GlobalSecondaryIndexes=GSIS_96, StreamSpecification=STREAM_FAULT,
             VectorIndexes=[vi(f"vectors-{p}", f"emb{p}", proj=ALL) for p in range(5)]),
        STREAM_VIEW,
    ),
    (
        "budget-all-projection-with-inline-filter",
        body([PK, ad("gsi"), ad("tier")], GlobalSecondaryIndexes=GSIS_96, StreamSpecification=STREAM_FAULT,
             VectorIndexes=[vi(f"vectors-{p}", f"emb{p}", proj=ALL, ss=TIER_FILTER) for p in range(5)]),
        STREAM_VIEW,
    ),
    # An empty list beside another fault.
    ("empty-beside-empty-gsis", body([PK], VectorIndexes=[], GlobalSecondaryIndexes=[]),
     PREFIX + "List of GlobalSecondaryIndexes is empty"),
    ("empty-beside-empty-lsis", body([PK], VectorIndexes=[], LocalSecondaryIndexes=[]),
     PREFIX + "List of LocalSecondaryIndexes is empty"),
    (
        "empty-beside-gsi-projection",
        body([PK, ad("g")], VectorIndexes=[], GlobalSecondaryIndexes=[gsi("gix", "g", {"ProjectionType": "INCLUDE"})]),
        INCLUDE_EMPTY,
    ),
    ("empty-beside-gsi-key", body([PK], VectorIndexes=[], GlobalSecondaryIndexes=[gsi("gix", "g")]),
     undefined_keys("g", "pk")),
    ("empty-beside-lsi", body([PK, ad("l")], VectorIndexes=[], LocalSecondaryIndexes=[lsi("l")]), LSI_RANGE),
    ("empty-beside-budget", body([PK, ad("gsi")], VectorIndexes=[], GlobalSecondaryIndexes=SIX_GSIS), EMPTY),
    ("empty-provisioned", body([PK], VectorIndexes=[], BillingMode="PROVISIONED", ProvisionedThroughput=ONE), EMPTY),
    ("empty-beside-stream", body([PK], VectorIndexes=[], StreamSpecification=STREAM_FAULT), EMPTY),
    ("empty-beside-table-key", body([ad("x")], VectorIndexes=[]), undefined_keys("pk", "x")),
    ("empty-beside-gsi-count", body([PK, ad("g")], VectorIndexes=[], GlobalSecondaryIndexes=GSIS_21), EMPTY),
    (
        "empty-beside-duplicate-name",
        body([PK, ad("g")], VectorIndexes=[], GlobalSecondaryIndexes=[gsi("gix", "g"), gsi("gix", "g")]),
        PREFIX + "Duplicate index name: gix",
    ),
    # An unused definition of a vector table beside another fault.
    (
        "unused-beside-gsi-projection",
        body([PK, ad("g"), ad("spare")], VectorIndexes=ONE_VECTOR,
             GlobalSecondaryIndexes=[gsi("gix", "g", {"ProjectionType": "INCLUDE"})]),
        INCLUDE_EMPTY,
    ),
    ("unused-beside-gsi-key", body(SPARE, VectorIndexes=ONE_VECTOR, GlobalSecondaryIndexes=[gsi("gix", "g")]),
     undefined_keys("g", "pk, spare")),
    ("unused-beside-search-schema", body(SPARE, VectorIndexes=[vi("idx.search", "emb", ss=TIER_FILTER)]),
     SEARCH_SCHEMA_UNDEFINED),
    ("unused-beside-vector-attribute", body([PK, ad("emb"), ad("spare")], VectorIndexes=ONE_VECTOR),
     defined_vector_attribute("emb")),
    ("unused-beside-budget", body([PK, ad("gsi"), ad("spare")], **OVER), budget(101)),
    (
        "unused-beside-billing",
        body(SPARE, VectorIndexes=ONE_VECTOR, BillingMode="PROVISIONED", ProvisionedThroughput=ONE),
        unused("pk, spare", "pk"),
    ),
    ("unused-beside-dimensions", body(SPARE, VectorIndexes=[vi("idx.search", "emb", dims=4097)]), DIMENSIONS),
    (
        "unused-beside-six-vector-indexes",
        body(SPARE, VectorIndexes=[vi(f"vix{i}", f"e{i}") for i in range(6)]),
        unused("pk, spare", "pk"),
    ),
    ("unused-beside-stream", body(SPARE, VectorIndexes=ONE_VECTOR, StreamSpecification=STREAM_FAULT),
     unused("pk, spare", "pk")),
    ("unused-beside-same-dimensions", body(SPARE, VectorIndexes=DIFFERENT_DIMENSIONS), same_dimensions("emb")),
    ("unused-beside-lsi", body([PK, ad("l"), ad("spare")], VectorIndexes=ONE_VECTOR, LocalSecondaryIndexes=[lsi("l")]),
     LSI_RANGE),
    ("unused-beside-table-key", body([ad("spare")], VectorIndexes=ONE_VECTOR), undefined_keys("pk", "spare")),
    (
        "unused-beside-gsi-count",
        body([PK, ad("g"), ad("spare")], VectorIndexes=ONE_VECTOR, GlobalSecondaryIndexes=GSIS_21),
        unused("pk, g, spare", "g, pk"),
    ),
    # The budget beside another fault.
    (
        "budget-beside-search-schema",
        body([PK, ad("gsi")], GlobalSecondaryIndexes=GSI_ONE_NAME,
             VectorIndexes=five(19, vi("vectors-0", "emb0", proj=inc(names("v0-", 19)), ss=[("tenant", "HASH")]))),
        SEARCH_SCHEMA_UNDEFINED,
    ),
    ("budget-beside-vector-attribute", body([PK, ad("gsi"), ad("emb0")], **OVER), defined_vector_attribute("emb0")),
    (
        "budget-beside-gsi-projection",
        body([PK, ad("gsi")], VectorIndexes=five(),
             GlobalSecondaryIndexes=GSI_ONE_NAME + [gsi("idx2", "gsi", {"ProjectionType": "INCLUDE"})]),
        INCLUDE_EMPTY,
    ),
    (
        "budget-beside-billing",
        body([PK, ad("gsi")], VectorIndexes=five(), BillingMode="PROVISIONED", ProvisionedThroughput=ONE,
             GlobalSecondaryIndexes=[dict(GSI_ONE_NAME[0], ProvisionedThroughput=ONE)]),
        budget(101),
    ),
    (
        "budget-beside-dimensions",
        body([PK, ad("gsi")], GlobalSecondaryIndexes=GSI_ONE_NAME,
             VectorIndexes=five()[:4] + [vi("vectors-4", "emb4", dims=4097, proj=inc(names("v4-", 19)))]),
        DIMENSIONS,
    ),
    (
        "budget-beside-six-vector-indexes",
        body([PK, ad("gsi")], GlobalSecondaryIndexes=GSI_ONE_NAME, VectorIndexes=five() + [vi("vectors-5", "emb5")]),
        budget(102),
    ),
    ("budget-beside-stream", body([PK, ad("gsi")], StreamSpecification=STREAM_FAULT, **OVER), budget(101)),
    (
        "budget-beside-same-dimensions",
        body([PK, ad("gsi")], GlobalSecondaryIndexes=GSI_ONE_NAME,
             VectorIndexes=five()[:4] + [vi("vectors-4", "emb0", dims=8, proj=inc(names("v4-", 19)))]),
        same_dimensions("emb0"),
    ),
    ("budget-beside-gsi-key", body([PK], **OVER), undefined_keys("gsi", "pk")),
    # Conflicting dimensions, a defined vector attribute and an undefined
    # SearchSchema attribute beside other faults.
    (
        "same-dimensions-beside-billing",
        body([PK], VectorIndexes=DIFFERENT_DIMENSIONS, BillingMode="PROVISIONED", ProvisionedThroughput=ONE),
        same_dimensions("emb"),
    ),
    (
        "same-dimensions-beside-six-vector-indexes",
        body([PK], VectorIndexes=DIFFERENT_DIMENSIONS + [vi(f"vix{i}", f"e{i}") for i in range(2, 6)]),
        same_dimensions("emb"),
    ),
    (
        "vector-attribute-beside-later-dimensions",
        body([PK, ad("emb0")], VectorIndexes=[vi("vectors-0", "emb0"), vi("vectors-1", "emb1", dims=4097)]),
        DIMENSIONS,
    ),
    ("vector-attribute-beside-dimensions", body([PK, ad("emb0")], VectorIndexes=[vi("vectors-0", "emb0", dims=4097)]),
     DIMENSIONS),
    ("vector-attribute-beside-same-dimensions", body([PK, ad("emb")], VectorIndexes=DIFFERENT_DIMENSIONS),
     same_dimensions("emb")),
    (
        "vector-attribute-beside-search-schema",
        body([PK, ad("emb0")], VectorIndexes=[vi("vectors-0", "emb0", ss=TIER_FILTER)]),
        SEARCH_SCHEMA_UNDEFINED,
    ),
    (
        "later-vector-attribute-beside-search-schema",
        body([PK, ad("emb1")], VectorIndexes=[vi("vectors-0", "emb0", ss=TIER_FILTER), vi("vectors-1", "emb1")]),
        SEARCH_SCHEMA_UNDEFINED,
    ),
    (
        "search-schema-beside-earlier-dimensions",
        body([PK], VectorIndexes=[vi("vectors-0", "emb0", dims=4097), vi("vectors-1", "emb1", ss=TIER_FILTER)]),
        DIMENSIONS,
    ),
    ("search-schema-beside-dimensions", body([PK], VectorIndexes=[vi("vectors-0", "emb0", dims=4097, ss=TIER_FILTER)]),
     DIMENSIONS),
    (
        "search-schema-beside-same-dimensions",
        body([PK], VectorIndexes=[vi("vectors-0", "emb0", ss=TIER_FILTER), vi("vectors-1", "emb0", dims=8)]),
        SEARCH_SCHEMA_UNDEFINED,
    ),
    (
        "search-schema-beside-gsi-key",
        body([PK], GlobalSecondaryIndexes=[gsi("gix", "g")], VectorIndexes=[vi("vectors-0", "emb0", ss=TIER_FILTER)]),
        undefined_keys("g", "pk"),
    ),
    (
        "search-schema-beside-gsi-projection",
        body([PK, ad("g")], GlobalSecondaryIndexes=[gsi("gix", "g", {"ProjectionType": "INCLUDE"})],
             VectorIndexes=[vi("vectors-0", "emb0", ss=TIER_FILTER)]),
        INCLUDE_EMPTY,
    ),
    (
        "search-schema-before-later-dimensions",
        body([PK], VectorIndexes=[vi("vectors-0", "emb0", ss=TIER_FILTER), vi("vectors-1", "emb1", dims=4097)]),
        SEARCH_SCHEMA_UNDEFINED,
    ),
    # After an unused definition: the stream rule, then the billing mode of
    # the vector indexes, then the GSI count, then the vector index count.
    ("stream-before-gsi-count", body([PK, ad("g")], GlobalSecondaryIndexes=GSIS_21, StreamSpecification=STREAM_FAULT),
     STREAM_VIEW),
    (
        "billing-before-gsi-count",
        body([PK, ad("g")], VectorIndexes=ONE_VECTOR, BillingMode="PROVISIONED", ProvisionedThroughput=ONE,
             GlobalSecondaryIndexes=[dict(g, ProvisionedThroughput=ONE) for g in GSIS_21]),
        BILLING,
    ),
    (
        "stream-before-billing",
        body([PK], VectorIndexes=ONE_VECTOR, BillingMode="PROVISIONED", ProvisionedThroughput=ONE,
             StreamSpecification=STREAM_FAULT),
        STREAM_VIEW,
    ),
    ("stream-before-six-vector-indexes", body([PK], VectorIndexes=SIX_VECTORS, StreamSpecification=STREAM_FAULT),
     STREAM_VIEW),
    (
        "billing-before-six-vector-indexes",
        body([PK], VectorIndexes=SIX_VECTORS, BillingMode="PROVISIONED", ProvisionedThroughput=ONE),
        BILLING,
    ),
    # The vector indexes count in the limit of 20 GSIs, which answers before
    # the limit of 5 vector indexes.
    ("gsi-count", body([PK, ad("g")], GlobalSecondaryIndexes=GSIS_21), GSI_COUNT),
    ("gsi-count-16-and-5-vector-indexes", gsis_and_vectors(16, 5), GSI_COUNT),
    ("gsi-count-20-and-5-vector-indexes", gsis_and_vectors(20, 5), GSI_COUNT),
    ("gsi-count-20-and-1-vector-index", gsis_and_vectors(20, 1), GSI_COUNT),
    ("gsi-count-before-six-vector-indexes", gsis_and_vectors(15, 6), GSI_COUNT),
    ("six-vector-indexes-beside-one-gsi", gsis_and_vectors(1, 6), VECTOR_COUNT),
    # The lists of the unused definition text: the keys used grow past 12 of
    # 16 buckets, a ninth name in one bucket of a table under 64 buckets
    # doubles it, the doubled table counts the names it holds before it takes
    # the next one, and the definitions start in a table sized for them.
    (
        "unused-twelve-gsi-keys",
        body([PK] + [ad(k) for k in TWELVE] + [ad("spare")], GlobalSecondaryIndexes=gsis_on(TWELVE)),
        unused("g11, g10, g02, g01, g12, g04, g03, g06, g05, g08, g07, g09, pk, spare",
               "g11, g10, g02, g01, g12, g04, g03, g06, g05, g08, g07, g09, pk"),
    ),
    (
        "unused-nine-keys-in-one-bucket",
        body([ad(k) for k in NINE_16] + [PK, ad("spare")], GlobalSecondaryIndexes=gsis_on(NINE_16)),
        unused("af, bg, ch, di, av, bw, cx, dy, ez, pk, spare", "af, bg, ch, di, av, bw, cx, dy, ez, pk"),
    ),
    (
        "unused-tenth-key-after-a-resize",
        body([ad(k) for k in NINE_16 + ["ej"]] + [PK, ad("spare")], GlobalSecondaryIndexes=gsis_on(NINE_16 + ["ej"])),
        unused("af, bg, ch, di, ej, av, bw, cx, dy, ez, pk, spare", "af, bg, ch, di, ej, av, bw, cx, dy, ez, pk"),
    ),
    (
        "unused-definitions-sized-up-front",
        body([ad(k) for k in NINE_32 + ["pk", "x1", "x2", "x3", "spare"]], GlobalSecondaryIndexes=gsis_on(NINE_32)),
        unused("bb, dd, ff, hh, spare, aa, cc, ee, gg, ii, x1, x2, pk, x3", "aa, bb, cc, dd, ee, ff, gg, hh, ii, pk"),
    ),
    # In a table of 64 buckets or more, nine names in one bucket make it a
    # tree, whose root comes first. The keys used reach 64 buckets at the
    # 25th name. Twelve names of bucket 0 follow: a tree at the ninth, then
    # three that join it later. The 49th name doubles the set to 128, which
    # splits the tree into a new tree of seven names and a list of five, and
    # two more names join the new tree. The definitions start at 128 buckets,
    # where the ninth name of bucket 0 makes a tree.
    (
        "unused-keys-in-a-tree",
        body([ad(k) for k in TREE_KEYS + ["spare"]], GlobalSecondaryIndexes=gsis_on(TREE_KEYS[1:], per=8)),
        unused(
            "ass, acc, aww, bed, agg, akk, aoo, bih, bml, acb, ahb, adb, ada, aee, aaa, aqq, amm, aii, aac, aab, aae, "
            "aad, aag, aaf, aai, aah, aak, aaj, aam, aal, aao, aan, aaq, aap, aas, aar, aau, aat, aaw, aav, aay, aax, "
            "aaz, afb, afa, spare, abb, aba, abd, abc, abf, abe, abh, pk",
            "ass, acc, aww, bed, bih, bml, agg, aoo, akk, acb, ahb, adb, ada, aqq, aee, aaa, aii, amm, aac, aab, aae, "
            "aad, aag, aaf, aai, aah, aak, aaj, aam, aal, aao, aan, aaq, aap, aas, aar, aau, aat, aaw, aav, aay, aax, "
            "aaz, afb, afa, abb, aba, abd, abc, abf, abe, abh, pk",
        ),
    ),
    # Thirteen names of bucket 1 of 64 come as names 25 to 46 and make a tree
    # at the ninth. When the 49th name doubles the set to 128, all thirteen go
    # to bucket 65, so the tree stays whole, and three later names join it.
    # The definitions start at 128 buckets, where the ninth name of bucket 65
    # makes a tree.
    (
        "unused-keys-in-a-kept-tree",
        body([ad(k) for k in KEPT_TREE_KEYS + ["spare"]], GlobalSecondaryIndexes=gsis_on(KEPT_TREE_KEYS[1:], per=8)),
        unused(
            "xyf, wbr, ekl, gst, lyu, xyn, ugf, bne, acz, dax, ygj, ogx, klc, ykw, dnu, hbe, cye, zvm, uhf, zzt, mpz, "
            "bsi, nbu, fke, jbx, lsg, nbt, twc, wpy, bsq, iyp, foi, gyr, jwm, kdy, emh, eql, eup, bge, ams, gqr, umg, "
            "lgl, yyr, bxo, spare, hpm, mzr, ant, arz, ltp, ajy, blz, ynh, kjq, byp, xtw, pk",
            "xyf, wbr, ekl, gst, lyu, xyn, ugf, bne, acz, dax, ygj, ogx, klc, ykw, dnu, hbe, cye, zvm, uhf, zzt, mpz, "
            "bsi, nbu, fke, jbx, lsg, nbt, twc, wpy, bsq, iyp, foi, gyr, jwm, kdy, emh, eql, eup, bge, ams, gqr, umg, "
            "lgl, yyr, bxo, hpm, mzr, ant, arz, ltp, ajy, blz, ynh, kjq, byp, xtw, pk",
        ),
    ),
]


@pytest.mark.parametrize(("request_body", "expected"), [r[1:] for r in ROWS], ids=[r[0] for r in ROWS])
def test_create_table_gets_the_answer_dynamodb_gives(request_body, expected):
    resp = signed_post("CreateTable", {"TableName": table_name(), **request_body})
    answer = (resp.status_code, resp.json().get("__type", "").rsplit("#", 1)[-1], message(resp))
    assert answer == (400, "ValidationException", expected), resp.text


# UpdateTable on a table at the budget of 100: four GSIs of 20 names and an
# INCLUDE vector index of 19 names, which counts 20. An index Create over the
# budget is refused, and the table keeps its indexes.
AT_THE_BUDGET = body(
    [PK, ad("gsi")],
    GlobalSecondaryIndexes=[gsi(f"idx{i}", "gsi", inc(names(f"g{i}-", 20))) for i in range(4)],
    VectorIndexes=[vi("vectors-0", "emb0", proj=inc(names("v0-", 19)))],
)
# Two more tables at the budget: a PROVISIONED one with five GSIs of 20
# names, and one with five vector indexes that count 20 each.
PROVISIONED_AT_THE_BUDGET = {
    **body(
        [PK, ad("gsi")],
        GlobalSecondaryIndexes=[
            {**gsi(f"idx{i}", "gsi", inc(names(f"g{i}-", 20))), "ProvisionedThroughput": ONE}
            for i in range(5)
        ],
    ),
    "BillingMode": "PROVISIONED",
    "ProvisionedThroughput": ONE,
}
FIVE_VECTORS_AT_THE_BUDGET = body([PK], VectorIndexes=five())
SIXTH_VECTOR_INDEX = "Subscriber limit exceeded: Number of vector secondary indexes exceeds per-table limit of 5"
REDEFINED = PREFIX + (
    "Attributes cannot be redefined. Please check that your attribute has the same type as "
    "previously defined. Existing schema: "
)
ON_EXTENDDB = not _is_real_dynamodb()
VALIDATION = "ValidationException"
THROUGHPUT_ON_DEMAND = (
    PREFIX + "Neither ReadCapacityUnits nor WriteCapacityUnits can be specified when BillingMode is PAY_PER_REQUEST"
)
IOPS = PREFIX + "You cannot create or delete index while updating table IOPS"
TWENTY_GSIS = [gsi(f"gix{i}", "gsi", inc(names(f"a{i}-", 5))) for i in range(20)]
# Tables of 20 indexes with vector indexes: 19 GSIs and a vector index that
# projects ALL, and 15 GSIs and 5 vector indexes.
NINETEEN_AND_ONE = body(
    [PK, ad("g")],
    GlobalSecondaryIndexes=[gsi(f"gix{i:02d}", "g") for i in range(19)],
    VectorIndexes=[vi("vix0", "e0", proj=ALL)],
)
FIFTEEN_AND_FIVE = gsis_and_vectors(15, 5)
NEW_GSI = {"AttributeDefinitions": [ad("u")], "GlobalSecondaryIndexUpdates": [{"Create": gsi("gixnew", "u")}]}
GSI_LIMIT = "Subscriber limit exceeded: Number of global secondary indexes exceeds per-table limit of 20"
BARE = {"Update": {"IndexName": "gix0"}}
BARE_TEXT = (
    PREFIX + "The only Updates for index: gix0 when TableThroughputMode is PAY_PER_REQUEST can be to "
    "OnDemandThroughput, WarmThroughput"
)
ON_DEMAND_UPDATE = {
    "Update": {"IndexName": "gix0", "OnDemandThroughput": {"MaxReadRequestUnits": 1000, "MaxWriteRequestUnits": 1000}}
}
NEW_GSI_OVER_THE_BUDGET = {"Create": gsi("gixnew", "u", inc(["n0"]))}
EITHER_ON_DYNAMODB = pytest.mark.skipif(
    not ON_EXTENDDB,
    reason="DynamoDB answered the four requests of an Update that carries nothing beside a GSI Create past the "
    "limit with the text of that Update in 23 of 28 sends and with the GSI limit text in 5 (19 and 20 Dec 2026)",
)
LOW_WARM = {"ReadUnitsPerSecond": 1, "WriteUnitsPerSecond": 1}
LOW_WARM_GSI = {"Create": {**gsi("gixnew", "u"), "WarmThroughput": LOW_WARM}}
LOW_WARM_TEXT = (
    PREFIX + "Requested ReadUnitsPerSecond for WarmThroughput for index gixnew is lower than initial throughput "
    "for OnDemand. See: https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/"
    "on-demand-capacity-mode.html#on-demand-capacity-mode-initial"
)
NO_DIMENSIONS_CHECK = pytest.mark.xfail(
    configured_backend() == "postgres",
    strict=True,
    reason="the PostgreSQL store does not check the dimensions of a vector attribute that an index uses (#2299)",
)
UPDATE_ROWS = [
    (
        "gsi-create-over-the-budget",
        "table_at_the_budget",
        {"AttributeDefinitions": [ad("gsi")], "GlobalSecondaryIndexUpdates": [{"Create": gsi("idx4", "gsi", inc(["g4-0"]))}]},
        VALIDATION,
        budget(101),
    ),
    ("keys-only-vector-create-over-the-budget", "table_at_the_budget",
     {"VectorIndexUpdates": [{"Create": vi("vectors-1", "emb1")}]}, VALIDATION, budget(101)),
    (
        "include-vector-create-over-the-budget",
        "table_at_the_budget",
        {"VectorIndexUpdates": [{"Create": vi("vectors-1", "emb1", proj=inc(["v1-0"]))}]},
        VALIDATION,
        budget(102),
    ),
    # A vector index Create over the budget that the table refuses for another
    # reason gets that refusal.
    ("billing-before-the-budget", "provisioned_at_the_budget",
     {"VectorIndexUpdates": [{"Create": vi("vectors-0", "emb0")}]}, VALIDATION, BILLING),
    ("billing-before-a-table-key", "provisioned_at_the_budget",
     {"VectorIndexUpdates": [{"Create": vi("vectors-1", "pk")}]}, VALIDATION, BILLING),
    ("sixth-vector-index-before-the-budget", "five_vectors_at_the_budget",
     {"VectorIndexUpdates": [{"Create": vi("vectors-5", "emb5")}]}, "LimitExceededException", SIXTH_VECTOR_INDEX),
    (
        "other-dimensions-before-the-budget",
        "table_at_the_budget",
        {"VectorIndexUpdates": [{"Create": vi("vectors-1", "emb0", dims=8)}]},
        VALIDATION,
        REDEFINED + "VectorIndexSchema:[VectorAttribute: key{emb0:L:4}] New schema: "
        "VectorIndexSchema:[VectorAttribute: key{emb0:L:8}]",
        NO_DIMENSIONS_CHECK,
    ),
    (
        "table-key-before-the-budget",
        "table_at_the_budget",
        {"VectorIndexUpdates": [{"Create": vi("vectors-1", "pk")}]},
        VALIDATION,
        REDEFINED + "Schema:[SchemaElement: key{pk:S:HASH}] New schema: "
        "VectorIndexSchema:[VectorAttribute: key{pk:L:4}]",
    ),
    (
        "taken-name-before-the-budget",
        "table_at_the_budget",
        {"VectorIndexUpdates": [{"Create": vi("vectors-0", "emb1")}]},
        VALIDATION,
        "Attempting to create an index which already exists",
    ),
    # ExtendDB answers the store's throughput rule ahead of the vector index
    # checks, where DynamoDB answers the IOPS sentence (#1742).
    (
        "throughput-beside-a-sixth-vector-index",
        "five_vectors_at_the_budget",
        {"ProvisionedThroughput": ONE, "VectorIndexUpdates": [{"Create": vi("vectors-5", "emb5")}]},
        VALIDATION,
        THROUGHPUT_ON_DEMAND if ON_EXTENDDB else IOPS,
    ),
    (
        "throughput-beside-a-table-key",
        "table_at_the_budget",
        {"ProvisionedThroughput": ONE, "VectorIndexUpdates": [{"Create": vi("vectors-1", "pk")}]},
        VALIDATION,
        THROUGHPUT_ON_DEMAND if ON_EXTENDDB else IOPS,
    ),
    # A table with 20 GSIs, which project 100 names: a GSI Create past the
    # limit of 20 GSIs, ahead of the budget, and the refusals that come before
    # the limit.
    ("gsi-create-past-the-gsi-limit", "twenty_gsis", NEW_GSI, "LimitExceededException", GSI_LIMIT),
    ("gsi-create-past-19-gsis-and-a-vector-index", "nineteen_and_one", NEW_GSI, "LimitExceededException", GSI_LIMIT),
    ("gsi-create-past-15-gsis-and-5-vector-indexes", "fifteen_and_five", NEW_GSI, "LimitExceededException",
     GSI_LIMIT),
    (
        "gsi-limit-before-the-budget",
        "twenty_gsis",
        {"AttributeDefinitions": [ad("u")], "GlobalSecondaryIndexUpdates": [{"Create": gsi("gixnew", "u", inc(["n0"]))}]},
        "LimitExceededException",
        GSI_LIMIT,
    ),
    (
        "taken-name-before-the-gsi-limit",
        "twenty_gsis",
        {"AttributeDefinitions": [ad("gsi")], "GlobalSecondaryIndexUpdates": [{"Create": gsi("gix0", "gsi")}]},
        VALIDATION,
        "Attempting to create an index which already exists",
    ),
    (
        "definitions-before-the-gsi-limit",
        "twenty_gsis",
        {"GlobalSecondaryIndexUpdates": NEW_GSI["GlobalSecondaryIndexUpdates"]},
        VALIDATION,
        PREFIX + "AttributeDefinitions is not specified for index: gixnew",
    ),
    # The WarmThroughput rules come before the limit, the budget and an index
    # Update that carries nothing.
    ("warm-throughput-before-the-gsi-limit", "twenty_gsis", {**NEW_GSI, "GlobalSecondaryIndexUpdates": [LOW_WARM_GSI]},
     VALIDATION, LOW_WARM_TEXT),
    (
        "warm-throughput-before-the-budget",
        "twenty_gsis",
        {**NEW_GSI, "GlobalSecondaryIndexUpdates": [{"Create": {**gsi("gixnew", "u", inc(["n0"])), "WarmThroughput": LOW_WARM}}]},
        VALIDATION,
        LOW_WARM_TEXT,
    ),
    (
        "warm-throughput-before-a-bare-update",
        "twenty_gsis",
        {**NEW_GSI, "GlobalSecondaryIndexUpdates": [{"Update": {"IndexName": "gix0"}}, LOW_WARM_GSI]},
        VALIDATION,
        LOW_WARM_TEXT,
    ),
    (
        "table-warm-throughput-before-a-bare-update",
        "twenty_gsis",
        {"WarmThroughput": LOW_WARM, "GlobalSecondaryIndexUpdates": [{"Update": {"IndexName": "gix0"}}]},
        VALIDATION,
        PREFIX + "Requested ReadUnitsPerSecond for WarmThroughput for table is lower than current WarmThroughput, "
        "decreasing WarmThroughput is not supported",
    ),
    (
        "index-warm-throughput-before-a-bare-update",
        "twenty_gsis",
        {"GlobalSecondaryIndexUpdates": [
            {"Update": {"IndexName": "gix0"}}, {"Update": {"IndexName": "gix1", "WarmThroughput": LOW_WARM}}]},
        VALIDATION,
        PREFIX + "Requested ReadUnitsPerSecond for WarmThroughput for index gix1 is lower than current WarmThroughput, "
        "decreasing WarmThroughput is not supported",
    ),
    # An index Update that carries nothing beside a GSI Create past the limit,
    # in either order: ExtendDB answers the Update's text. Main does so beside
    # the KEYS_ONLY Create and answers the budget text beside the Create over
    # the budget.
    ("bare-update-after-a-create-past-the-gsi-limit", "twenty_gsis",
     {**NEW_GSI, "GlobalSecondaryIndexUpdates": [{"Create": gsi("gixnew", "u")}, BARE]}, VALIDATION, BARE_TEXT,
     EITHER_ON_DYNAMODB),
    ("bare-update-before-a-create-past-the-gsi-limit", "twenty_gsis",
     {**NEW_GSI, "GlobalSecondaryIndexUpdates": [BARE, {"Create": gsi("gixnew", "u")}]}, VALIDATION, BARE_TEXT,
     EITHER_ON_DYNAMODB),
    ("bare-update-after-a-create-past-the-gsi-limit-and-the-budget", "twenty_gsis",
     {**NEW_GSI, "GlobalSecondaryIndexUpdates": [NEW_GSI_OVER_THE_BUDGET, BARE]}, VALIDATION, BARE_TEXT,
     EITHER_ON_DYNAMODB),
    ("bare-update-before-a-create-past-the-gsi-limit-and-the-budget", "twenty_gsis",
     {**NEW_GSI, "GlobalSecondaryIndexUpdates": [BARE, NEW_GSI_OVER_THE_BUDGET]}, VALIDATION, BARE_TEXT,
     EITHER_ON_DYNAMODB),
    # An index Update with only OnDemandThroughput beside a GSI Create past the
    # limit and the budget, in either order: the limit.
    ("on-demand-update-after-a-create-past-the-gsi-limit-and-the-budget", "twenty_gsis",
     {**NEW_GSI, "GlobalSecondaryIndexUpdates": [NEW_GSI_OVER_THE_BUDGET, ON_DEMAND_UPDATE]},
     "LimitExceededException", GSI_LIMIT),
    ("on-demand-update-before-a-create-past-the-gsi-limit-and-the-budget", "twenty_gsis",
     {**NEW_GSI, "GlobalSecondaryIndexUpdates": [ON_DEMAND_UPDATE, NEW_GSI_OVER_THE_BUDGET]},
     "LimitExceededException", GSI_LIMIT),
]


def _table_at(spec: dict, dynamodb_client):
    """A table of ``spec``, or a skip on a backend that refuses vector indexes.
    The table is deleted afterwards."""
    name = table_name()
    post_vector_table(name, spec)
    try:
        wait_active(name)
        yield name
    finally:
        wait_active(name)
        try:
            dynamodb_client.delete_table(TableName=name)
        except dynamodb_client.exceptions.ResourceNotFoundException:
            pass


@pytest.fixture(scope="module")
def table_at_the_budget(dynamodb_client):
    yield from _table_at(AT_THE_BUDGET, dynamodb_client)


@pytest.fixture(scope="module")
def five_vectors_at_the_budget(dynamodb_client):
    yield from _table_at(FIVE_VECTORS_AT_THE_BUDGET, dynamodb_client)


@pytest.fixture(scope="module")
def provisioned_at_the_budget(table_at_the_budget, dynamodb_client):
    """Skipped where ``table_at_the_budget`` is, since the row creates a
    vector index."""
    yield from _table_at(PROVISIONED_AT_THE_BUDGET, dynamodb_client)


@pytest.fixture(scope="module")
def twenty_gsis(dynamodb_client):
    with scoped_table(dynamodb_client, [PK, ad("gsi")], GlobalSecondaryIndexes=TWENTY_GSIS) as name:
        yield name


@pytest.fixture(scope="module")
def nineteen_and_one(dynamodb_client):
    yield from _table_at(NINETEEN_AND_ONE, dynamodb_client)


@pytest.fixture(scope="module")
def fifteen_and_five(dynamodb_client):
    yield from _table_at(FIFTEEN_AND_FIVE, dynamodb_client)


def test_create_table_accepts_twenty_indexes_with_vector_indexes(dynamodb_client):
    """CreateTable with 15 GSIs and 5 vector indexes, 20 indexes in all, is
    accepted (measured in us-east-1 on 19 Dec 2026)."""
    for name in _table_at(FIFTEEN_AND_FIVE, dynamodb_client):
        table = signed_post("DescribeTable", {"TableName": name}).json()["Table"]
        assert (len(table["GlobalSecondaryIndexes"]), len(table["VectorIndexes"])) == (15, 5)


@pytest.mark.parametrize(
    ("table", "members", "code", "expected"), [pytest.param(*r[1:5], marks=r[5:], id=r[0]) for r in UPDATE_ROWS]
)
def test_update_table_gets_the_answer_dynamodb_gives(request, table, members, code, expected):
    resp = signed_post("UpdateTable", {"TableName": request.getfixturevalue(table), **members})
    answer = (resp.status_code, resp.json().get("__type", "").rsplit("#", 1)[-1], message(resp))
    assert answer == (400, code, expected), resp.text
