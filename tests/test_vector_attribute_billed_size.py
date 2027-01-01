# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""Consumed capacity of reads and writes on a table with a vector index.

DynamoDB bills a read or a write of an item with each attribute that a vector
index covers sized as its name plus 4 bytes per dimension. The rows measure a
list of numbers and an S value stored before the index was created. The units
of a GSI or LSI copy count the stored size, and so does the 1 MB page of a
Scan or a PartiQL read. Measured in us-east-1 on 15 Dec 2026: each row went out twice
and got the same answer both times. A vector number here is ``0.1``, 18 digits
or 38 digits (2, 10 or 20 bytes stored), so the stored size of each item
crosses another 1 KB or 4 KB boundary than its billed size.

Requests are raw SigV4-signed JSON. The module skips when the target backend
does not support vector indexes.
"""

from __future__ import annotations

import pytest

from conftest import _is_real_dynamodb
from search_vectors_wire import (
    INDEX_NOT_SUPPORTED,
    expect_vectors,
    message,
    post_vector_table,
    signed_post,
    table_name,
    wait_active,
)

N38 = "12345678901234567890123456789012345678"
PK = {"AttributeName": "pk", "AttributeType": "S"}
HASH = [{"AttributeName": "pk", "KeyType": "HASH"}]


def index(name: str, attribute: str, dimensions: int, projection: str = "ALL") -> dict:
    return {
        "IndexName": name,
        "VectorAttribute": {"AttributeName": attribute},
        "Dimensions": dimensions,
        "DistanceFunction": "COSINE",
        "Projection": {"ProjectionType": projection},
    }


def vector(dimensions: int, number: str = N38) -> dict:
    return {"L": [{"N": number}] * dimensions}


def item(pk: str, pad: int, attribute: str = "embedding", dimensions: int = 3, **extra) -> dict:
    """An item with a vector of 38-digit numbers beside a padding string."""
    return {"pk": {"S": pk}, attribute: vector(dimensions), "pad": {"S": "p" * pad}, **extra}


# Billed sizes: the vector is its name plus 4 bytes per dimension.
A3 = item("a3", 993, g={"S": "g1"})  # 1,024 bytes, in the GSI
C3 = item("c3", 996)  # 1,024 bytes
D3 = item("d3", 997)  # 1,025 bytes
E3 = item("e3", 996)  # 1,024 bytes
A6 = item("a6", 984, "sixdimvec", 6)  # 1,024 bytes
B6 = item("b6", 985, "sixdimvec", 6)  # 1,025 bytes
R6 = item("r6", 4056, "sixdimvec", 6)  # 4,096 bytes
T6 = item("t6", 4057, "sixdimvec", 6)  # 4,097 bytes
U6 = item("u6", 4053, "sixdimvec", 6, g={"S": "g6"})  # 4,096 bytes, 4,201 stored
R4 = item("r4", 4062, sk={"S": "s"}, l={"S": "l1"})  # 4,096 bytes, 4,150 stored
U3 = item("u3", 2020)  # 2,048 bytes, 2,102 stored

# Each item is 86,036 bytes stored and 16,401 billed (4,096 dimensions, KEYS_ONLY).
PAGE_TABLE = {
    "AttributeDefinitions": [PK, {"AttributeName": "sk", "AttributeType": "S"}],
    "KeySchema": HASH + [{"AttributeName": "sk", "KeyType": "RANGE"}],
    "BillingMode": "PAY_PER_REQUEST",
    "VectorIndexes": [index("vix", "embedding", 4096, "KEYS_ONLY")],
}


def page_item(pk: str, sk: str) -> dict:
    return {"pk": {"S": pk}, "sk": {"S": sk}, "embedding": vector(4096, "0." + N38)}


TABLES = {
    # Between 4 KB and 8 KB billed: 3,086 and 11,276 bytes stored.
    "reads": {
        "AttributeDefinitions": [PK],
        "KeySchema": HASH,
        "BillingMode": "PAY_PER_REQUEST",
        "VectorIndexes": [index("vec-idx", "emb", 1024)],
    },
    "writes": {
        "AttributeDefinitions": [PK, {"AttributeName": "g", "AttributeType": "S"}],
        "KeySchema": HASH,
        "BillingMode": "PAY_PER_REQUEST",
        "GlobalSecondaryIndexes": [
            {
                "IndexName": "gsi",
                "KeySchema": [{"AttributeName": "g", "KeyType": "HASH"}],
                "Projection": {"ProjectionType": "ALL"},
            }
        ],
        # Two indexes cover embedding: it counts once.
        "VectorIndexes": [
            index("vix", "embedding", 3),
            index("vkeys", "embedding", 3, "KEYS_ONLY"),
            index("vdims", "sixdimvec", 6),
        ],
    },
    "lsi": {
        "AttributeDefinitions": [
            PK,
            {"AttributeName": "sk", "AttributeType": "S"},
            {"AttributeName": "l", "AttributeType": "S"},
        ],
        "KeySchema": HASH + [{"AttributeName": "sk", "KeyType": "RANGE"}],
        "BillingMode": "PAY_PER_REQUEST",
        "LocalSecondaryIndexes": [
            {
                "IndexName": name,
                "KeySchema": HASH + [{"AttributeName": "l", "KeyType": "RANGE"}],
                "Projection": {"ProjectionType": projection},
            }
            for name, projection in (("lsk", "KEYS_ONLY"), ("lsa", "ALL"))
        ],
        "VectorIndexes": [index("vix", "embedding", 3)],
    },
    # 16 items in one partition.
    "pages": PAGE_TABLE,
}
ITEMS = {
    "reads": [
        {"pk": {"S": "narrow"}, "emb": vector(1024, "0.1")},
        {"pk": {"S": "wide"}, "emb": vector(1024, "0.111111111111111111")},
    ],
    "writes": [R6, T6, U6],
    "lsi": [R4],
    "pages": [page_item("p1", f"{r:02d}") for r in range(1, 17)],
}


def drop(dynamodb_client, name: str) -> None:
    """Delete a table through the SDK client, if it exists."""
    if signed_post("DescribeTable", {"TableName": name}).status_code == 200:
        wait_active(name)
        try:
            dynamodb_client.delete_table(TableName=name)
        except dynamodb_client.exceptions.ResourceNotFoundException:
            pass


@pytest.fixture(scope="module")
def tables(dynamodb_client):
    """The tables of ``TABLES`` with the items of ``ITEMS``, by key."""
    names: dict[str, str] = {}
    try:
        for key, body in TABLES.items():
            names[key] = table_name()
            post_vector_table(names[key], body)
            wait_active(names[key])
            for one in ITEMS[key]:
                put = signed_post("PutItem", {"TableName": names[key], "Item": one})
                assert put.status_code == 200, put.text
        yield names
    finally:
        for name in names.values():
            drop(dynamodb_client, name)


def capacity(t: str, units: float, **arms) -> dict:
    return {"TableName": t, "CapacityUnits": units, **arms}


def get(pk: str, consistent: bool | None, granularity: str = "TOTAL"):
    def body(t: str) -> dict:
        out = {"TableName": t, "Key": {"pk": {"S": pk}}, "ReturnConsumedCapacity": granularity}
        if consistent is not None:
            out["ConsistentRead"] = consistent
        return out

    return body


def query(pk: str, consistent: bool | None):
    def body(t: str) -> dict:
        out = {
            "TableName": t,
            "KeyConditionExpression": "pk = :k",
            "ExpressionAttributeValues": {":k": {"S": pk}},
            "ReturnConsumedCapacity": "TOTAL",
        }
        if consistent is not None:
            out["ConsistentRead"] = consistent
        return out

    return body


def gsi_query(granularity: str):
    return lambda t: {
        "TableName": t,
        "IndexName": "gsi",
        "KeyConditionExpression": "g = :g",
        "ExpressionAttributeValues": {":g": {"S": "g6"}},
        "ReturnConsumedCapacity": granularity,
    }


def batch_get(pk: str):
    return lambda t: {
        "RequestItems": {t: {"Keys": [{"pk": {"S": pk}}], "ConsistentRead": True}},
        "ReturnConsumedCapacity": "TOTAL",
    }


def transact_get(pk: str):
    return lambda t: {
        "TransactItems": [{"Get": {"TableName": t, "Key": {"pk": {"S": pk}}}}],
        "ReturnConsumedCapacity": "TOTAL",
    }


def select(pk: str):
    return lambda t: {
        "Statement": f"SELECT * FROM \"{t}\" WHERE pk = '{pk}'",
        "ConsistentRead": True,
        "ReturnConsumedCapacity": "TOTAL",
    }


def put(one: dict, granularity: str = "TOTAL"):
    return lambda t: {"TableName": t, "Item": one, "ReturnConsumedCapacity": granularity}


def key_of(one: dict) -> dict:
    return {k: one[k] for k in ("pk", "sk") if k in one}


def absent(one: dict):
    """Before a row: the item is not stored."""
    return lambda t: signed_post("DeleteItem", {"TableName": t, "Key": key_of(one)})


def stored(one: dict):
    """Before a row: the item is stored."""
    return lambda t: signed_post("PutItem", {"TableName": t, "Item": one})


def steps(*befores):
    """Before a row: each of ``befores``, in order."""

    def run(t: str):
        for before in befores:
            resp = before(t)
            assert resp.status_code == 200, resp.text
        return resp

    return run


INSERT = (
    "INSERT INTO \"{t}\" VALUE {{'pk': '{k}', 'embedding': [{n}, {n}, {n}], 'pad': '{pad}'}}"
)


def insert(t: str, pk: str) -> dict:
    return {"Statement": INSERT.format(t=t, k=pk, n=N38, pad="p" * 996)}

# (id, table, operation, request, expected ConsumedCapacity, state before the request)
ROWS = [
    *[
        row
        for pk in ("narrow", "wide")
        for row in (
            (f"get-{pk}-consistent", "reads", "GetItem", get(pk, True),
             lambda t: capacity(t, 2.0), None),
            (f"get-{pk}-eventual", "reads", "GetItem", get(pk, None),
             lambda t: capacity(t, 1.0), None),
            (f"get-{pk}-indexes", "reads", "GetItem", get(pk, True, "INDEXES"),
             lambda t: capacity(t, 2.0, Table={"CapacityUnits": 2.0}), None),
            (f"query-{pk}-consistent", "reads", "Query", query(pk, True),
             lambda t: capacity(t, 2.0), None),
            (f"query-{pk}-eventual", "reads", "Query", query(pk, None),
             lambda t: capacity(t, 1.0), None),
            (f"batch-get-{pk}", "reads", "BatchGetItem", batch_get(pk),
             lambda t: [capacity(t, 2.0)], None),
            (f"transact-get-{pk}", "reads", "TransactGetItems", transact_get(pk),
             lambda t: [capacity(t, 4.0, ReadCapacityUnits=4.0)], None),
            (f"select-{pk}", "reads", "ExecuteStatement", select(pk),
             lambda t: capacity(t, 2.0), None),
        )
    ],
    ("get-4096-bytes", "writes", "GetItem", get("r6", True), lambda t: capacity(t, 1.0), None),
    ("get-4097-bytes", "writes", "GetItem", get("t6", True), lambda t: capacity(t, 2.0), None),
    # The GSI copy of u6 is read by its 4,201 stored bytes.
    ("gsi-query-total", "writes", "Query", gsi_query("TOTAL"), lambda t: capacity(t, 1.0), None),
    ("gsi-query-indexes", "writes", "Query", gsi_query("INDEXES"),
     lambda t: capacity(t, 1.0, Table={"CapacityUnits": 0.0},
                        GlobalSecondaryIndexes={"gsi": {"CapacityUnits": 1.0}}), None),
    # The GSI copy of a3 is written by its 1,078 stored bytes.
    ("put-with-gsi-indexes", "writes", "PutItem", put(A3, "INDEXES"),
     lambda t: capacity(t, 3.0, Table={"CapacityUnits": 1.0},
                        GlobalSecondaryIndexes={"gsi": {"CapacityUnits": 2.0}}), absent(A3)),
    ("put-1024-bytes-indexes", "writes", "PutItem", put(C3, "INDEXES"),
     lambda t: capacity(t, 1.0, Table={"CapacityUnits": 1.0}), absent(C3)),
    ("put-1025-bytes", "writes", "PutItem", put(D3), lambda t: capacity(t, 2.0), absent(D3)),
    # The replaced item is billed at 4 bytes per dimension too: 1,078 stored.
    ("put-1024-bytes-over-stored", "writes", "PutItem", put(C3),
     lambda t: capacity(t, 1.0), stored(C3)),
    ("put-six-dimensions-1024-bytes", "writes", "PutItem", put(A6),
     lambda t: capacity(t, 1.0), absent(A6)),
    ("put-six-dimensions-1025-bytes", "writes", "PutItem", put(B6),
     lambda t: capacity(t, 2.0), absent(B6)),
    ("update-1024-bytes", "writes", "UpdateItem",
     lambda t: {"TableName": t, "Key": key_of(C3), "UpdateExpression": "SET #p = :p",
                "ExpressionAttributeNames": {"#p": "pad"},
                "ExpressionAttributeValues": {":p": {"S": "q" * 996}},
                "ReturnConsumedCapacity": "TOTAL"},
     lambda t: capacity(t, 1.0), stored(C3)),
    # The vector is rewritten with numbers of 2 bytes and pad shortened:
    # u3 is billed 2,048 bytes before and 1,024 after.
    ("update-vector-and-pad", "writes", "UpdateItem",
     lambda t: {"TableName": t, "Key": key_of(U3), "UpdateExpression": "SET #e = :e, #p = :p",
                "ExpressionAttributeNames": {"#e": "embedding", "#p": "pad"},
                "ExpressionAttributeValues": {":e": vector(3, "0.1"), ":p": {"S": "q" * 996}},
                "ReturnConsumedCapacity": "TOTAL"},
     lambda t: capacity(t, 2.0), stored(U3)),
    ("delete-1024-bytes", "writes", "DeleteItem",
     lambda t: {"TableName": t, "Key": key_of(C3), "ReturnConsumedCapacity": "TOTAL"},
     lambda t: capacity(t, 1.0), stored(C3)),
    ("delete-1025-bytes", "writes", "DeleteItem",
     lambda t: {"TableName": t, "Key": key_of(D3), "ReturnConsumedCapacity": "TOTAL"},
     lambda t: capacity(t, 2.0), stored(D3)),
    ("batch-write-1024-bytes", "writes", "BatchWriteItem",
     lambda t: {"RequestItems": {t: [{"PutRequest": {"Item": C3}}]},
                "ReturnConsumedCapacity": "TOTAL"},
     lambda t: [capacity(t, 1.0)], absent(C3)),
    ("transact-write-1024-bytes", "writes", "TransactWriteItems",
     lambda t: {"TransactItems": [{"Put": {"TableName": t, "Item": C3}}],
                "ReturnConsumedCapacity": "TOTAL"},
     lambda t: [capacity(t, 2.0, WriteCapacityUnits=2.0)], absent(C3)),
    ("insert-1024-bytes", "writes", "ExecuteStatement",
     lambda t: {**insert(t, "c3"), "ReturnConsumedCapacity": "TOTAL"},
     lambda t: capacity(t, 1.0), absent(C3)),
    # The INSERT of c3 fails on the stored c3 and is billed 1 unit.
    ("batch-statement-failed-insert", "writes", "BatchExecuteStatement",
     lambda t: {"Statements": [insert(t, "e3"), insert(t, "c3")],
                "ReturnConsumedCapacity": "TOTAL"},
     lambda t: [capacity(t, 2.0)], steps(absent(E3), stored(C3))),
    # The LSI copies keep the stored size: lsa writes 5 units and reads 2.
    ("lsi-put-indexes", "lsi", "PutItem", put(R4, "INDEXES"),
     lambda t: capacity(t, 10.0, Table={"CapacityUnits": 4.0},
                        LocalSecondaryIndexes={"lsa": {"CapacityUnits": 5.0},
                                               "lsk": {"CapacityUnits": 1.0}}), absent(R4)),
    ("lsi-query-all-projection", "lsi", "Query",
     lambda t: {"TableName": t, "IndexName": "lsa", "KeyConditionExpression": "pk = :k",
                "ExpressionAttributeValues": {":k": R4["pk"]}, "ConsistentRead": True,
                "ReturnConsumedCapacity": "INDEXES"},
     lambda t: capacity(t, 2.0, Table={"CapacityUnits": 0.0},
                        LocalSecondaryIndexes={"lsa": {"CapacityUnits": 2.0}}), None),
    # pad is not in lsk, so the SELECT reads the item from the table.
    ("lsi-select-base-table-read", "lsi", "ExecuteStatement",
     lambda t: {"Statement": f"SELECT pk, \"pad\" FROM \"{t}\".\"lsk\" WHERE pk = 'r4'",
                "ConsistentRead": True, "ReturnConsumedCapacity": "INDEXES"},
     lambda t: capacity(t, 2.0, Table={"CapacityUnits": 1.0},
                        LocalSecondaryIndexes={"lsk": {"CapacityUnits": 1.0}}), None),
    # A Scan bills more on DynamoDB than the sizes of its items add up to, on
    # a table with no vector index too (#2298). These rows hold DynamoDB's
    # answer and ExtendDB's: the lsa copy of r4 is read by its 4,150 stored
    # bytes, and the Scan of pages ends by the stored size of its items,
    # after 12 items on DynamoDB and after 13 on ExtendDB (#3160).
    ("lsi-scan-all-projection", "lsi", "Scan",
     lambda t: {"TableName": t, "IndexName": "lsa", "ConsistentRead": True,
                "ReturnConsumedCapacity": "TOTAL"},
     lambda t: capacity(t, 5.0 if _is_real_dynamodb() else 2.0), None),
    ("scan-page-consistent", "pages", "Scan",
     lambda t: {"TableName": t, "ConsistentRead": True, "ReturnConsumedCapacity": "TOTAL"},
     lambda t: capacity(t, 50.0 if _is_real_dynamodb() else 53.0), None),
    ("scan-page-eventual", "pages", "Scan",
     lambda t: {"TableName": t, "ReturnConsumedCapacity": "TOTAL"},
     lambda t: capacity(t, 25.0 if _is_real_dynamodb() else 26.5), None),
]


@pytest.mark.parametrize(
    ("table", "operation", "request_body", "expected", "before"),
    [pytest.param(*row[1:], id=row[0]) for row in ROWS],
)
def test_vector_attribute_is_billed_at_four_bytes_per_dimension(
    tables, table, operation, request_body, expected, before
):
    t = tables[table]
    if before is not None:
        assert before(t).status_code == 200
    resp = signed_post(operation, request_body(t))
    assert resp.status_code == 200, resp.text
    answer = resp.json()["ConsumedCapacity"]
    # The vector arm is not compared: DynamoDB sends VectorWriteRequestUnits
    # in it beside VectorWriteRequestBytes, and ExtendDB sends only the bytes.
    if isinstance(answer, dict):
        answer.pop("VectorIndexes", None)
    assert answer == expected(t), resp.text[:2000]


@pytest.fixture(scope="module")
def page_table(dynamodb_client):
    """Partitions m1 to m4 with sort keys r1 to r4, each item 86,036 bytes
    stored and 16,401 bytes billed (4,096 dimensions, KEYS_ONLY)."""
    name = table_name()
    try:
        post_vector_table(name, PAGE_TABLE)
        wait_active(name)
        for m in range(1, 5):
            for r in range(1, 5):
                one = page_item(f"m{m}", f"r{r}")
                resp = signed_post("PutItem", {"TableName": name, "Item": one})
                assert resp.status_code == 200, resp.text
        yield name
    finally:
        drop(dynamodb_client, name)


def test_a_select_over_partitions_pages_by_stored_size_and_bills_the_vector(page_table):
    """The 1 MB page ends after 13 items by their stored size. Each partition
    read is billed as a Query: 3 x 8.5 units for four items and 2.5 for one."""
    resp = signed_post(
        "ExecuteStatement",
        {
            "Statement": f"SELECT * FROM \"{page_table}\" WHERE pk IN ['m1','m2','m3','m4']",
            "ReturnConsumedCapacity": "TOTAL",
        },
    )
    assert resp.status_code == 200, resp.text[:2000]
    body = resp.json()
    keys = [f"{i['pk']['S']}/{i['sk']['S']}" for i in body["Items"]]
    assert keys == [f"m{m}/r{r}" for m in range(1, 4) for r in range(1, 5)] + ["m4/r1"]
    assert "NextToken" in body
    assert body["ConsumedCapacity"] == capacity(page_table, 28.0)


S1 = {"pk": {"S": "s"}, "embedding": {"S": "e" * 2000}, "pad": {"S": "p" * 4069}}
S2 = {"pk": {"S": "s2"}, "embedding": {"S": "e" * 2000}, "pad": {"S": "p" * 4069}}
V3 = item("v3", 996)


@pytest.fixture()
def plain_table(dynamodb_client):
    """A table with no index, holding s and s2."""
    name = table_name()
    resp = signed_post(
        "CreateTable",
        {"TableName": name, "AttributeDefinitions": [PK], "KeySchema": HASH,
         "BillingMode": "PAY_PER_REQUEST"},
    )
    assert resp.status_code == 200, resp.text
    try:
        wait_active(name)
        for one in (S1, S2):
            assert signed_post("PutItem", {"TableName": name, "Item": one}).status_code == 200
        yield name
    finally:
        drop(dynamodb_client, name)


def test_an_index_added_later_bills_any_value_of_its_attribute_at_its_dimensions(plain_table):
    """Items s (6,084 bytes stored) and s2 hold an S of 2,000 bytes under the
    name the index covers. With the index, s is billed 4,096 bytes and s2
    4,097: the S counts 12 bytes. The vector item v3 writes 1 unit."""
    name = plain_table

    def units() -> list:
        reads = [signed_post("GetItem", get(pk, True)(name)) for pk in ("s", "s2")]
        assert absent(V3)(name).status_code == 200
        reads.append(signed_post("PutItem", put(V3)(name)))
        for resp in reads:
            assert resp.status_code == 200, resp.text
        return [resp.json()["ConsumedCapacity"]["CapacityUnits"] for resp in reads]

    assert units() == [2.0, 2.0, 2.0]
    added = signed_post(
        "UpdateTable",
        {"TableName": name, "VectorIndexUpdates": [{"Create": index("vix", "embedding", 3)}]},
    )
    if added.status_code == 400 and message(added) == INDEX_NOT_SUPPORTED:
        if expect_vectors() is True:
            pytest.fail("EXTENDDB_EXPECT_VECTORS=1 but the backend refuses vector indexes")
        pytest.skip("target backend does not support vector indexes")
    assert added.status_code == 200, added.text
    wait_active(name)
    assert units() == [1.0, 2.0, 1.0]
