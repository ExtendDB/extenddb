# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""The vector write charge of an item that a search schema does not take, and
of BatchWriteItem and TransactWriteItems.

A vector index with a ``SearchSchema`` HASH element holds only the items that
carry the vector attribute and the HASH attribute. Measured on Amazon DynamoDB
in us-east-1 on 16 Dec 2026, each request twice with the same answer, under
``ReturnConsumedCapacity`` ``INDEXES``:

- A write, update or delete of an item that lacks the HASH attribute before
  and after the write reports no ``VectorIndexes`` member, in BatchWriteItem
  and TransactWriteItems too.
- A write that adds the HASH attribute is charged the new image, and one that
  removes it the old image: 1,146 bytes, where the image without the HASH
  attribute has 1,138.
- An item with the HASH attribute and without the ``INLINE_FILTER``
  attribute is charged.

Measured on 17 Dec 2026 the same way:

- ExecuteStatement ``INSERT``, ``UPDATE`` and ``DELETE`` statements answer as
  PutItem, UpdateItem and DeleteItem do.
- On a table with the indexes ``keys`` (KEYS_ONLY, ``tenant`` HASH) and
  ``incl`` (INCLUDE of ``note``, ``region`` HASH), an index charges a write
  only when the write changes the entry that the index holds for the item.
  The charge counts only the attributes that the index projects: 1,024 bytes
  for an item with a 1,100-byte attribute that neither index projects.
- A BatchWriteItem, TransactWriteItems or ExecuteTransaction entry charges
  each item as a single-item write charges it, and reports the sum for each
  table and index. A ConditionCheck adds nothing. A BatchExecuteStatement
  INSERT reports no ``VectorIndexes`` member.
- Under ``ReturnConsumedCapacity`` ``TOTAL``, a TransactWriteItems entry has
  no ``VectorIndexes`` member. A row runs under ``INDEXES`` unless its request
  names another level.

The module skips when the target backend does not support vector indexes,
unless ``EXTENDDB_EXPECT_VECTORS=1``, which makes that a failure.
"""

from __future__ import annotations

import pytest

from search_vectors_wire import create_vector_table, table_name

V = {"L": [{"N": "1"}, {"N": "0"}, {"N": "0"}]}
V2 = {"L": [{"N": "0"}, {"N": "1"}, {"N": "0"}]}
T1 = {"S": "t1"}
R1 = {"S": "r1"}
# Over the 1,024-byte floor, so the charge tells the old image from the new one.
BLOB = {"S": "x" * 1100}


def _index(name: str, projection: dict, *schema: tuple[str, str]) -> dict:
    """A vector index on ``embedding``; ``schema`` holds (attribute, element type)."""
    return {
        "IndexName": name, "VectorAttribute": {"AttributeName": "embedding"},
        "Dimensions": 3, "DistanceFunction": "COSINE", "Projection": projection,
        "SearchSchema": [{"AttributeName": a, "SearchSchemaElementType": t} for a, t in schema],
    }


ALL = {"ProjectionType": "ALL"}
# The vector indexes of each table.
INDEXES = {
    "hash": [_index("schema", ALL, ("tenant", "HASH"))],
    "filter": [_index("filt", ALL, ("tenant", "HASH"), ("color", "INLINE_FILTER"))],
    "two": [
        _index("keys", {"ProjectionType": "KEYS_ONLY"}, ("tenant", "HASH")),
        _index("incl", {"ProjectionType": "INCLUDE", "NonKeyAttributes": ["note"]},
               ("region", "HASH")),
    ],
}


def charge(units: float, index: str | None = None, written: float | None = None,
           table: str = "<t>") -> dict:
    """The ConsumedCapacity of a single-item or batch write. ``<t>`` is the row's
    table and ``<f>`` the ``filter`` table."""
    capacity = {"TableName": table, "CapacityUnits": units, "Table": {"CapacityUnits": units}}
    if index is not None:
        capacity["VectorIndexes"] = {index: {"VectorWriteRequestBytes": written}}
    return capacity


def transact(units: float, index: str | None = None, written: float | None = None,
             table: str = "<t>") -> dict:
    """One table's ConsumedCapacity entry of a TransactWriteItems."""
    capacity = charge(units, index, written, table)
    capacity["WriteCapacityUnits"] = units
    capacity["Table"]["WriteCapacityUnits"] = units
    return capacity


TRANSACT = [transact(2.0)]


def key(pk: str) -> dict:
    return {"pk": {"S": pk}}


def outside(pk: str) -> dict:
    """An item with the vector and without the HASH attribute."""
    return {**key(pk), "embedding": V, "blob": BLOB}


def inside(pk: str) -> dict:
    return {**outside(pk), "tenant": T1}


def both(pk: str) -> dict:
    """An item in the ``keys`` and the ``incl`` index of the two-index table."""
    return {**inside(pk), "region": R1}


def member(pk: str) -> dict:
    """An item in the index of either table, charged the 1,024-byte floor."""
    return {**key(pk), "tenant": T1, "embedding": V}


# A PartiQL INSERT of ``member`` with the key the ``%`` operand names.
INSERT = "INSERT INTO \"<t>\" VALUE {'pk': '%s', 'tenant': 't1', 'embedding': [1, 0, 0]}"


# (id, table, item written first or None, operation, request, ConsumedCapacity)
ROWS = [
    ("put-no-hash", "hash", None, "put_item",
     {"TableName": "<t>", "Item": {**key("no-tenant-1"), "embedding": V}}, charge(1.0)),
    ("put-hash", "hash", None, "put_item",
     {"TableName": "<t>", "Item": {**key("with-tenant-1"), "tenant": T1, "embedding": V}},
     charge(1.0, "schema", 1024.0)),
    ("update-vector-no-hash", "hash", outside("upd-out-1"), "update_item",
     {"TableName": "<t>", "Key": key("upd-out-1"), "UpdateExpression": "SET embedding = :v",
      "ExpressionAttributeValues": {":v": V2}}, charge(2.0)),
    ("update-other-no-hash", "hash", outside("upd-oth-1"), "update_item",
     {"TableName": "<t>", "Key": key("upd-oth-1"), "UpdateExpression": "SET note = :n",
      "ExpressionAttributeValues": {":n": {"S": "n"}}}, charge(2.0)),
    ("delete-no-hash", "hash", outside("del-out-1"), "delete_item",
     {"TableName": "<t>", "Key": key("del-out-1")}, charge(2.0)),
    ("update-adds-hash", "hash", outside("upd-enter-1"), "update_item",
     {"TableName": "<t>", "Key": key("upd-enter-1"), "UpdateExpression": "SET tenant = :t",
      "ExpressionAttributeValues": {":t": T1}}, charge(2.0, "schema", 1146.0)),
    ("update-removes-hash", "hash", inside("upd-leave-1"), "update_item",
     {"TableName": "<t>", "Key": key("upd-leave-1"), "UpdateExpression": "REMOVE tenant"},
     charge(2.0, "schema", 1146.0)),
    ("put-hash-no-vector", "hash", None, "put_item",
     {"TableName": "<t>", "Item": {**key("hash-only-1"), "tenant": T1}}, charge(1.0)),
    ("put-adds-hash", "hash", outside("put-enter-1"), "put_item",
     {"TableName": "<t>", "Item": inside("put-enter-1")}, charge(2.0, "schema", 1146.0)),
    ("put-removes-hash", "hash", inside("put-leave-1"), "put_item",
     {"TableName": "<t>", "Item": outside("put-leave-1")}, charge(2.0, "schema", 1146.0)),
    ("batch-put-no-hash", "hash", None, "batch_write_item",
     {"RequestItems": {"<t>": [{"PutRequest": {"Item": {**key("bw-out-1"), "embedding": V}}}]}},
     [charge(1.0)]),
    ("batch-delete-no-hash", "hash", {**key("bw-del-1"), "embedding": V}, "batch_write_item",
     {"RequestItems": {"<t>": [{"DeleteRequest": {"Key": key("bw-del-1")}}]}}, [charge(1.0)]),
    ("transact-put-no-hash", "hash", None, "transact_write_items",
     {"TransactItems": [{"Put": {"TableName": "<t>", "Item": {**key("tw-out-1"), "embedding": V}}}]},
     TRANSACT),
    ("transact-update-no-hash", "hash", {**key("tw-upd-1"), "embedding": V}, "transact_write_items",
     {"TransactItems": [{"Update": {"TableName": "<t>", "Key": key("tw-upd-1"),
                                    "UpdateExpression": "SET embedding = :v",
                                    "ExpressionAttributeValues": {":v": V2}}}]}, TRANSACT),
    ("transact-delete-no-hash", "hash", {**key("tw-del-1"), "embedding": V}, "transact_write_items",
     {"TransactItems": [{"Delete": {"TableName": "<t>", "Key": key("tw-del-1")}}]}, TRANSACT),
    ("put-hash-no-filter", "filter", None, "put_item",
     {"TableName": "<t>", "Item": {**key("f-hash-1"), "tenant": T1, "embedding": V}},
     charge(1.0, "filt", 1024.0)),
    ("put-filter-no-hash", "filter", None, "put_item",
     {"TableName": "<t>", "Item": {**key("f-filter-1"), "color": {"S": "red"}, "embedding": V}},
     charge(1.0)),
    ("statement-insert-hash", "hash", None, "execute_statement",
     {"Statement": "INSERT INTO \"<t>\" VALUE "
                   "{'pk': 's-in-1', 'tenant': 't1', 'embedding': [1, 0, 0]}"},
     charge(1.0, "schema", 1024.0)),
    ("statement-insert-no-hash", "hash", None, "execute_statement",
     {"Statement": "INSERT INTO \"<t>\" VALUE {'pk': 's-out-1', 'embedding': [1, 0, 0]}"},
     charge(1.0)),
    ("statement-update-no-hash", "hash", outside("s-upd-1"), "execute_statement",
     {"Statement": "UPDATE \"<t>\" SET note = 'n' WHERE pk = 's-upd-1'"}, charge(2.0)),
    ("statement-delete-no-hash", "hash", outside("s-del-1"), "execute_statement",
     {"Statement": "DELETE FROM \"<t>\" WHERE pk = 's-del-1'"}, charge(2.0)),
    ("two-put-keys-only", "two", None, "put_item",
     {"TableName": "<t>", "Item": inside("k-put-1")}, charge(2.0, "keys", 1024.0)),
    ("two-update-included", "two", both("k-note-1"), "update_item",
     {"TableName": "<t>", "Key": key("k-note-1"), "UpdateExpression": "SET note = :n",
      "ExpressionAttributeValues": {":n": {"S": "n"}}}, charge(2.0, "incl", 1024.0)),
    ("two-update-not-projected", "two", both("k-extra-1"), "update_item",
     {"TableName": "<t>", "Key": key("k-extra-1"), "UpdateExpression": "SET extra1 = :n",
      "ExpressionAttributeValues": {":n": {"S": "n"}}}, charge(2.0)),
    ("batch-put-hash", "hash", None, "batch_write_item",
     {"RequestItems": {"<t>": [{"PutRequest": {"Item": member("bw-in-1")}}]}},
     [charge(1.0, "schema", 1024.0)]),
    # 1,024 + 1,143 + 1,024: the item with BLOB is charged over the floor.
    ("batch-puts-sum", "hash", None, "batch_write_item",
     {"RequestItems": {"<t>": [{"PutRequest": {"Item": member("bw-sum-a")}},
                               {"PutRequest": {"Item": inside("bw-sum-b")}},
                               {"PutRequest": {"Item": {**member("bw-sum-c"), "embedding": V2}}}]}},
     [charge(4.0, "schema", 3191.0)]),
    ("batch-two-tables", "hash", None, "batch_write_item",
     {"RequestItems": {"<t>": [{"PutRequest": {"Item": member("bw-two-a")}}],
                       "<f>": [{"PutRequest": {"Item": inside("bw-two-b")}}]}},
     [charge(1.0, "schema", 1024.0), charge(2.0, "filt", 1143.0, "<f>")]),
    ("batch-put-identical", "hash", member("bw-same-1"), "batch_write_item",
     {"RequestItems": {"<t>": [{"PutRequest": {"Item": member("bw-same-1")}}]}}, [charge(1.0)]),
    ("batch-delete-hash", "hash", member("bw-del-in-1"), "batch_write_item",
     {"RequestItems": {"<t>": [{"DeleteRequest": {"Key": key("bw-del-in-1")}}]}},
     [charge(1.0, "schema", 1024.0)]),
    ("transact-put-hash", "hash", None, "transact_write_items",
     {"TransactItems": [{"Put": {"TableName": "<t>", "Item": member("tw-in-1")}}]},
     [transact(2.0, "schema", 1024.0)]),
    ("transact-put-and-update", "hash", member("tw-pu-u"), "transact_write_items",
     {"TransactItems": [{"Put": {"TableName": "<t>", "Item": member("tw-pu-p")}},
                        {"Update": {"TableName": "<t>", "Key": key("tw-pu-u"),
                                    "UpdateExpression": "SET embedding = :v",
                                    "ExpressionAttributeValues": {":v": V2}}}]},
     [transact(4.0, "schema", 2048.0)]),
    ("transact-put-identical", "hash", member("tw-same-1"), "transact_write_items",
     {"TransactItems": [{"Put": {"TableName": "<t>", "Item": member("tw-same-1")}}]}, TRANSACT),
    ("transact-delete-hash", "hash", member("tw-del-in-1"), "transact_write_items",
     {"TransactItems": [{"Delete": {"TableName": "<t>", "Key": key("tw-del-in-1")}}]},
     [transact(2.0, "schema", 1024.0)]),
    ("transact-update-removes-hash", "hash", member("tw-leave-1"), "transact_write_items",
     {"TransactItems": [{"Update": {"TableName": "<t>", "Key": key("tw-leave-1"),
                                    "UpdateExpression": "REMOVE tenant"}}]},
     [transact(2.0, "schema", 1024.0)]),
    ("transact-check-and-put", "hash", member("tw-cc-1"), "transact_write_items",
     {"TransactItems": [{"ConditionCheck": {"TableName": "<t>", "Key": key("tw-cc-1"),
                                            "ConditionExpression": "attribute_exists(pk)"}},
                        {"Put": {"TableName": "<t>", "Item": member("tw-cc-p")}}]},
     [transact(4.0, "schema", 1024.0)]),
    ("transact-two-tables", "hash", None, "transact_write_items",
     {"TransactItems": [{"Put": {"TableName": "<t>", "Item": member("tw-two-a")}},
                        {"Put": {"TableName": "<f>", "Item": inside("tw-two-b")}}]},
     [transact(2.0, "schema", 1024.0), transact(4.0, "filt", 1143.0, "<f>")]),
    ("execute-transaction-insert-hash", "hash", None, "execute_transaction",
     {"TransactStatements": [{"Statement": INSERT % "et-in-1"}]}, [transact(2.0, "schema", 1024.0)]),
    ("batch-execute-insert-hash", "hash", None, "batch_execute_statement",
     {"Statements": [{"Statement": INSERT % "be-in-1"}]}, [charge(1.0)]),
    ("transact-put-hash-total", "hash", None, "transact_write_items",
     {"TransactItems": [{"Put": {"TableName": "<t>", "Item": member("tw-tot-1")}}],
      "ReturnConsumedCapacity": "TOTAL"},
     [{"TableName": "<t>", "CapacityUnits": 2.0, "WriteCapacityUnits": 2.0}]),
]


def _fill(value, names: dict):
    """``value`` with each placeholder of ``names``, in a key or a string,
    replaced by its table name."""
    if isinstance(value, dict):
        return {_fill(k, names): _fill(v, names) for k, v in value.items()}
    if isinstance(value, list):
        return [_fill(v, names) for v in value]
    if isinstance(value, str):
        for placeholder, name in names.items():
            value = value.replace(placeholder, name)
    return value


def _by_table(capacity):
    """A batch or transaction's entries in table name order: the tests do not
    depend on the order the service lists the tables in."""
    if isinstance(capacity, list):
        return sorted(capacity, key=lambda entry: entry["TableName"])
    return capacity


@pytest.fixture(scope="module")
def tables(dynamodb_client):
    """One table per entry of ``INDEXES``, with its ACTIVE vector indexes. The
    tables are deleted afterwards through the SDK client."""
    names = {}
    try:
        for kind, indexes in INDEXES.items():
            name = table_name()
            schema = [e["AttributeName"] for i in indexes for e in i["SearchSchema"]]
            create_vector_table(name, {
                "AttributeDefinitions": [
                    {"AttributeName": a, "AttributeType": "S"} for a in ["pk", *schema]
                ],
                "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
                "BillingMode": "PAY_PER_REQUEST",
                "VectorIndexes": indexes,
            })
            names[kind] = name
        yield names
    finally:
        for name in names.values():
            try:
                dynamodb_client.delete_table(TableName=name)
            except dynamodb_client.exceptions.ResourceNotFoundException:
                pass


@pytest.mark.parametrize(
    "table, setup, operation, request_shape, expected",
    [pytest.param(*row[1:], id=row[0]) for row in ROWS],
)
def test_vector_write_charge(dynamodb_client, tables, table, setup, operation, request_shape,
                             expected):
    names = {"<t>": tables[table], "<f>": tables["filter"]}
    if setup is not None:
        dynamodb_client.put_item(TableName=names["<t>"], Item=setup)
    response = getattr(dynamodb_client, operation)(
        **{"ReturnConsumedCapacity": "INDEXES", **_fill(request_shape, names)}
    )
    assert _by_table(response["ConsumedCapacity"]) == _by_table(_fill(expected, names))
