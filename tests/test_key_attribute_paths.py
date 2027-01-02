# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""A document path into a key attribute: a map member or a list element of a
key in a projection, a filter, a condition or an update.

The table ``T`` has ``pk`` (S) HASH and ``sk`` (S) RANGE, the local secondary
indexes ``lsi1`` (sort key ``lsi1sk``), ``lsi2`` (``lsi2sk``) and ``a-lsi``
(``la``), and the global secondary indexes ``gsi1`` (``lsi1sk``), ``gsi2``
(``lsi1sk``, ``lsi2sk``), ``z-gsi`` (``gz``) and ``b-gsi`` (``gb``). It holds
one item, ``pk`` ``key-paths``, ``sk`` ``1``, ``lsi1sk`` ``g``, ``lsi2sk``
``h`` and the map ``note`` ``{leaf: n}``. The table ``PLAIN`` has the same key
and no index. The table ``VEC`` has the same key, the global secondary index
``zz-gsi`` (``aaa``) and the vector index ``aa-vix`` on ``emb`` (4
dimensions), with ``Country`` (S) HASH and ``Price`` (N) INLINE_FILTER in its
search schema. Its rows skip on a backend without vector indexes. The table
``KO`` has the same key, the global secondary index ``kgi`` (``gk``, ``gs``)
and the local secondary index ``kli`` (``lk``), both ``KEYS_ONLY``. It holds
the item of ``T``'s key with ``gk`` ``g``, ``gs`` ``s``, ``lk`` ``l`` and
``note``, and the item ``pk`` ``b``, ``sk`` ``1`` with ``note`` alone.

Every answer in ROWS was measured against Amazon DynamoDB on 2026-12-12,
2026-12-13 or 2026-12-14 in us-east-1, each request twice with the same
answer both times.
DynamoDB refuses a path into a key of the table, or of the index a read goes
through, in a projection or a filter, and a path into a key of the table or
of any of its indexes in a condition or an update, naming the key. The key of
a vector index is the HASH attribute of its search schema. In a condition or
an update the table's key is named first, then the key of each index in index
name order; a projection or a filter names the first such path. A path inside
a function or arithmetic operand of an update is checked after the other
paths, against the index keys only, and the refusal names an ``IndexKey``.
Of two such paths into keys of different indexes, DynamoDB names the table's
partition key when a local index uses it, then a key of a local index, then a
key that only global or vector indexes have. Between two keys of one of these
kinds its choice depends on the table, and the file has no row of that kind.
A filter path into a key of the table or index a Query reads is refused with
another message and is not covered here. The rows that put another fault in
the same request show which one is reported. A value of
ExpressionAttributeValues 33 wrappers deep is refused ahead of the table
lookup and of every path.

A PartiQL statement, measured on 2026-12-15, refuses a path into a key of any
index with ``IndexKey: <name>``, and a path into a key of the table with
``Key: <name>``, the sort key first. In a SELECT, a WHERE path into a key of
the table or index read names ``Key <name>``, with no colon, and comes first.
Such a path after another attribute that a comparison, BETWEEN, IN,
begins_with or contains tests, as in ``pk = sk.leaf`` or ``note IN
[lsi1sk.leaf]``, names ``Key: <name>`` for a key of the table and
``IndexKey: <name>`` for a key of an index. A disjunct held back for the
filter refusal of a key gets that refusal on the page that visits it, also
when it holds a path into a key. The filter refusal of a key
compared with another attribute, an invalid NextToken and the refusals of an
index that does not project an attribute come before the refusals of the
projection and of the rest of the WHERE. In an UPDATE, a SET or REMOVE of a
path into a key of the table is a key update, and an index key value of the
wrong type comes before a target path into the key of another index, except
where DynamoDB checks that index first (#2280). Of two paths into keys of
different indexes DynamoDB names one in an order that the file does not
cover.

Dual-target against Amazon DynamoDB and extenddb.
"""

from __future__ import annotations

import os
from contextlib import ExitStack

import pytest
from botocore.exceptions import ClientError

from conftest import scoped_table
from search_vectors_wire import INDEX_NOT_SUPPORTED, expect_vectors, signed_post, wait_active

SCALAR = (
    "Key attributes must be scalars; list random access '[]' and map lookup '.' "
    "are not allowed: Key: "
)
INDEX_KEY = SCALAR.replace("Key: ", "IndexKey: ")
NOT_IN_ITEM = "The provided expression refers to an attribute that does not exist in the item"
VECTOR_SIZE = (
    "One or more parameter values were invalid. Invalid size for parameter emb, Expected: 4, "
    "Actual: 3 IndexName: aa-vix"
)
COUNTRY_TYPE = (
    "One or more parameter values were invalid. Attribute 'Country' type mismatch. Expected: S, "
    "Actual: N. IndexName: aa-vix"
)
MISMATCH = "The provided key element does not match the schema"
TYPE_MISMATCH = (
    "One or more parameter values were invalid: Type mismatch for Index Key "
    "lsi1sk Expected: S Actual: N IndexName: gsi1"
)

T = "{table}"
PLAIN = "{plain}"
VEC = "{vector}"
KO = "{keys_only}"
ABSENT = "{absent}"
# The fixture of each table placeholder; a row asks only for the tables it names.
TABLES = {T: "table", PLAIN: "plain_table", VEC: "vector_table", KO: "keys_only_table"}
KEY = {"pk": {"S": "key-paths"}, "sk": {"S": "1"}}
OTHER_KEY = {"pk": {"S": "key-paths"}, "sk": {"S": "2"}}
HASH_ONLY = {"pk": {"S": "key-paths"}}
ITEM = {
    **KEY,
    "lsi1sk": {"S": "g"},
    "lsi2sk": {"S": "h"},
    "note": {"M": {"leaf": {"S": "n"}}},
}
V = {":v": {"S": "x"}}
P = {":p": {"S": "key-paths"}}
G = {":g": {"S": "g"}}
N = {":n": {"N": "1"}}
L = {":l": {"L": [{"S": "x"}]}}
V3 = {":v3": {"L": [{"N": "0.5"}] * 3}}
NOT_FOUND = ("error", "ResourceNotFoundException", "Requested resource not found")
VECTOR_ITEM = {
    **KEY,
    "aaa": {"S": "a"},
    "Country": {"S": "c"},
    "Price": {"N": "1"},
    "emb": {"L": [{"N": "0.5"}] * 4},
    "note": {"M": {"leaf": {"S": "n"}}},
}
SHORT_VECTOR_ITEM = {**KEY, "emb": V3[":v3"]}


def deep(wrappers: int, kind: str = "L") -> dict:
    """`wrappers` lists, or maps, around a string leaf."""
    value = {"S": "leaf"}
    for _ in range(wrappers):
        value = {"L": [value]} if kind == "L" else {"M": {"a": value}}
    return value


D32 = {":d": deep(32)}
D33 = {":d": deep(33)}
M33 = {":d": deep(33, "M")}
NESTING = (
    "1 validation error detected: Nesting Levels have exceeded supported limits: "
    "Attributes in the item have nested levels beyond supported limit"
)
KEY_UPDATE = "One or more parameter values were invalid: Cannot update attribute pk. This attribute is part of the key"
PATH_OR_D = "attribute_exists(pk.leaf) OR note = :d"
TWO_OPERANDS = "SET n1 = if_not_exists({}.leaf, :v), n2 = if_not_exists({}.leaf, :v)"
GB_PATH_OR_D = "attribute_exists(gb[2]) OR note = :d"


def refused(key: str) -> tuple:
    return ("error", "ValidationException", SCALAR + key)


def index_refused(key: str) -> tuple:
    return ("error", "ValidationException", INDEX_KEY + key)


def error(message: str) -> tuple:
    return ("error", "ValidationException", message)


def cancelled(*reasons: str | None) -> tuple:
    return (
        "cancelled",
        [{"Code": "None"} if r is None else {"Code": "ValidationError", "Message": r} for r in reasons],
    )


def get(projection: str, key: dict = KEY, **extra) -> tuple:
    return ("get_item", {"TableName": T, "Key": key, "ProjectionExpression": projection, **extra})


def scan(**request) -> tuple:
    return ("scan", {"TableName": T, **request})


def query(**request) -> tuple:
    return ("query", {"TableName": T, **request})


def put(condition: str, item: dict = KEY, values: dict | None = None, table: str = T) -> tuple:
    request = {"TableName": table, "Item": item, "ConditionExpression": condition}
    if values:
        request["ExpressionAttributeValues"] = values
    return ("put_item", request)


def update(expression: str, condition: str | None = None, values: dict | None = V, key: dict = KEY,
           names: dict | None = None, table: str = T) -> tuple:
    request = {"TableName": table, "Key": key, "UpdateExpression": expression}
    if condition:
        request["ConditionExpression"] = condition
    if values:
        request["ExpressionAttributeValues"] = values
    if names:
        request["ExpressionAttributeNames"] = names
    return ("update_item", request)


def delete(condition: str, key: dict = KEY, values: dict = V, table: str = T) -> tuple:
    return ("delete_item", {"TableName": table, "Key": key, "ConditionExpression": condition,
                            "ExpressionAttributeValues": values})


def transact_update(*args, **kwargs) -> tuple:
    """The request of `update` as the one Update of a TransactWriteItems."""
    return transact_write(("Update", update(*args, **kwargs)[1]))


def transact_get(*gets: dict) -> tuple:
    return ("transact_get_items", {"TransactItems": [{"Get": {"TableName": T, **g}} for g in gets]})


def transact_write(*members: tuple) -> tuple:
    return ("transact_write_items", {"TransactItems": [{kind: {"TableName": T, **m}} for kind, m in members]})


QT = f'"{T}"'
W = "pk = 'key-paths' AND sk = '1'"
# The PartiQL refusal of a WHERE path into a key of the table or index read.
PARTIQL_KEY = SCALAR.replace("Key: ", "Key ")
FILTER_KEY = "Filter Expression can only contain non-primary key attributes: Primary key attribute: "
MISSING_ITEM_UPDATE = f"UPDATE {QT} SET note = 'y' WHERE pk = 'key-paths' AND sk = '2'"
GZ_TYPE = TYPE_MISMATCH.replace("lsi1sk", "gz").replace("gsi1", "z-gsi")
QKO = f'"{KO}"'
# The second item of KO, and the pages of a read of KO that holds back a
# disjunct on the filter refusal of sk and reads B_ITEM by its other disjunct.
B_ITEM = {"pk": {"S": "b"}, "sk": {"S": "1"}, "note": ITEM["note"]}
HELD_BACK = ("pages", [[B_ITEM], error(FILTER_KEY + "sk")])
NOT_PROJECTED = "One or more parameter values were invalid: Global secondary index kgi does not project "
NOT_FILTERED = "One or more parameter values were invalid: Secondary index {} does not project one or more filter attributes: "
# DynamoDB checks the index keys of an UPDATE one index at a time, in an order
# that #2280 describes. ExtendDB checks the type of an index key value before
# a target path into the key of another index.
INDEX_ORDER = pytest.mark.xfail(
    bool(os.environ.get("EXTENDDB_TEST_ENDPOINT", "").strip()),
    reason="#2280: the type of an index key value before a target path into another index key",
    raises=AssertionError,
    strict=True,
)


def statement(text: str) -> tuple:
    return ("execute_statement", {"Statement": text})


def batch(text: str) -> tuple:
    return ("batch_execute_statement", {"Statements": [{"Statement": text}]})


def batch_refused(message: str) -> tuple:
    return ("ok", {"Responses": [{"Error": {"Code": "ValidationError", "Message": message}, "TableName": T}]})


def transaction(*texts: str) -> tuple:
    return ("execute_transaction", {"TransactStatements": [{"Statement": t} for t in texts]})


PATH_CHECK = ("ConditionCheck", {"Key": OTHER_KEY, "ConditionExpression": "attribute_exists(pk.leaf)"})
BAD_UPDATE = ("Update", {"Key": KEY, "UpdateExpression": "SET lsi1sk = :n", "ExpressionAttributeValues": N})
BAD_PUT = ("Put", {"Item": {**KEY, "lsi1sk": {"N": "1"}}})


ROWS = [
    # A projection path into a key of the table, or of the index read.
    pytest.param(*get("pk.leaf"), refused("pk"), id="get-map-member-of-pk"),
    pytest.param(*get("pk[0]"), refused("pk"), id="get-list-element-of-pk"),
    pytest.param(*get("#alias.leaf", ExpressionAttributeNames={"#alias": "pk"}), refused("pk"), id="get-name-of-pk"),
    pytest.param(*get("sk.leaf"), refused("sk"), id="get-sk"),
    pytest.param(*get("sk.leaf, pk.leaf"), refused("sk"), id="get-first-path-named"),
    pytest.param("batch_get_item", {"RequestItems": {T: {"Keys": [KEY], "ProjectionExpression": "pk.leaf"}}},
                 refused("pk"), id="batch-get-pk"),
    pytest.param(*query(KeyConditionExpression="pk = :p", ExpressionAttributeValues=P, ProjectionExpression="sk.leaf"),
                 refused("sk"), id="query-projection-sk"),
    pytest.param(*query(IndexName="gsi1", KeyConditionExpression="lsi1sk = :g", ExpressionAttributeValues=G,
                        ProjectionExpression="lsi1sk.leaf"), refused("lsi1sk"), id="query-index-projection-index-key"),
    pytest.param(*query(IndexName="gsi1", KeyConditionExpression="lsi1sk = :g", ExpressionAttributeValues=G,
                        ProjectionExpression="pk.leaf"), refused("pk"), id="query-index-projection-table-key"),
    pytest.param(*scan(ProjectionExpression="pk.leaf"), refused("pk"), id="scan-projection-pk"),
    pytest.param(*scan(IndexName="gsi1", ProjectionExpression="lsi1sk.leaf"), refused("lsi1sk"),
                 id="scan-index-projection-index-key"),
    pytest.param(*scan(IndexName="gsi1", ProjectionExpression="pk.leaf"), refused("pk"),
                 id="scan-index-projection-table-key"),
    # A filter path into a key of the table, or of the index read.
    pytest.param(*scan(FilterExpression="sk.leaf = :v", ExpressionAttributeValues=V), refused("sk"), id="scan-filter-sk"),
    pytest.param(*scan(FilterExpression="size(sk.leaf) > :n", ExpressionAttributeValues=N), refused("sk"),
                 id="scan-filter-function-of-sk"),
    pytest.param(*scan(FilterExpression="sk.leaf = :v AND pk.leaf = :v", ExpressionAttributeValues=V), refused("sk"),
                 id="scan-filter-first-path-named"),
    pytest.param(*scan(IndexName="gsi1", FilterExpression="lsi1sk.leaf = :v", ExpressionAttributeValues=V),
                 refused("lsi1sk"), id="scan-index-filter-index-key"),
    pytest.param(*scan(IndexName="gsi1", FilterExpression="pk.leaf = :v", ExpressionAttributeValues=V),
                 refused("pk"), id="scan-index-filter-table-key"),
    pytest.param(*scan(IndexName="gsi1", FilterExpression="lsi1sk.leaf = :v AND pk.leaf = :v",
                       ExpressionAttributeValues=V), refused("lsi1sk"), id="scan-index-filter-first-path-named"),
    pytest.param(*scan(IndexName="lsi1", FilterExpression="lsi1sk.leaf = :v", ExpressionAttributeValues=V),
                 refused("lsi1sk"), id="scan-local-index-filter-index-key"),
    pytest.param(*scan(ProjectionExpression="pk.leaf", FilterExpression="sk.leaf = :v", ExpressionAttributeValues=V),
                 refused("pk"), id="scan-projection-before-filter"),
    pytest.param(*scan(ProjectionExpression="sk.leaf", FilterExpression="pk.leaf = :v", ExpressionAttributeValues=V),
                 refused("sk"), id="scan-projection-before-filter-other-way"),
    pytest.param(*query(IndexName="gsi1", KeyConditionExpression="lsi1sk = :g", FilterExpression="pk.leaf = :v",
                        ExpressionAttributeValues={**G, **V}), refused("pk"), id="query-index-filter-table-hash-key"),
    pytest.param(*query(IndexName="gsi1", KeyConditionExpression="lsi1sk = :g", FilterExpression="sk.leaf = :v",
                        ExpressionAttributeValues={**G, **V}), refused("sk"), id="query-index-filter-table-sort-key"),
    pytest.param(*query(IndexName="lsi1", KeyConditionExpression="pk = :p", FilterExpression="sk.leaf = :v",
                        ExpressionAttributeValues={**P, **V}), refused("sk"), id="query-local-index-filter-table-sort-key"),
    # A condition path into a key of the table or of any of its indexes.
    pytest.param(*put("attribute_exists(pk.leaf)"), refused("pk"), id="put-condition-pk"),
    pytest.param(*put("note = pk.leaf"), refused("pk"), id="put-condition-pk-as-operand"),
    pytest.param(*put("attribute_exists(gz.leaf)"), refused("gz"), id="put-condition-global-index-key"),
    pytest.param(*put("attribute_exists(lsi2sk.leaf) AND attribute_exists(pk.leaf)"), refused("pk"),
                 id="put-condition-table-key-first"),
    pytest.param(*put("attribute_exists(sk.leaf) AND attribute_exists(pk.leaf)"), refused("sk"),
                 id="put-condition-table-keys-in-order"),
    pytest.param(*put("attribute_exists(lsi2sk.leaf) AND attribute_exists(lsi1sk.leaf)"), refused("lsi1sk"),
                 id="put-condition-index-name-order"),
    pytest.param(*put("attribute_exists(gz.leaf) AND attribute_exists(la.leaf)"), refused("la"),
                 id="put-condition-local-index-name-first"),
    pytest.param(*put("attribute_exists(gz.leaf) AND attribute_exists(gb.leaf)"), refused("gb"),
                 id="put-condition-global-index-name-first"),
    pytest.param(*delete("lsi2sk.leaf = :v"), refused("lsi2sk"), id="delete-condition-index-key"),
    pytest.param(*update("SET note = :v", "sk[0] = :v"), refused("sk"), id="update-condition-sk"),
    # An update path into a key of an index.
    pytest.param(*update("SET lsi1sk.leaf = :v"), refused("lsi1sk"), id="update-set-index-key"),
    pytest.param(*update("SET lsi1sk[0] = :v"), refused("lsi1sk"), id="update-set-list-element-of-index-key"),
    pytest.param(*update("REMOVE lsi1sk.leaf", values=None), refused("lsi1sk"), id="update-remove-index-key"),
    pytest.param(*update("SET la.leaf = :v"), refused("la"), id="update-set-local-index-key"),
    pytest.param(*update("SET gb.leaf = :v"), refused("gb"), id="update-set-global-index-key"),
    pytest.param(*update("SET note = lsi1sk.leaf", values=None), refused("lsi1sk"), id="update-operand-index-key"),
    pytest.param(*update("SET note = pk.leaf", values=None), refused("pk"), id="update-operand-table-key"),
    pytest.param(*update("SET note = pk.leaf", "attribute_exists(nope)", values=None, table=PLAIN), refused("pk"),
                 id="update-operand-table-key-no-index"),
    pytest.param(*update("SET lsi1sk.leaf = :v, note = pk.leaf"), refused("pk"), id="update-table-key-first"),
    pytest.param(*update("SET lsi2sk.leaf = :v, lsi1sk.leaf = :v"), refused("lsi1sk"), id="update-index-name-order"),
    pytest.param(*update("SET lsi1sk.leaf = :v", "sk[0] = :v"), refused("sk"), id="update-condition-first"),
    pytest.param(*update("SET note = lsi1sk.leaf", "lsi2sk.leaf = :v"), refused("lsi2sk"),
                 id="update-condition-index-key-first"),
    pytest.param(*update("SET note = pk.leaf", "lsi1sk.leaf = :v"), refused("lsi1sk"),
                 id="update-condition-before-update-table-key"),
    # A path inside a function or arithmetic operand of an update: checked
    # against the index keys only, after the other paths, as an IndexKey.
    pytest.param(*update("SET note = if_not_exists(pk.leaf, :v)", table=PLAIN), ("ok", {}),
                 id="operand-pk-no-index"),
    pytest.param(*update("SET note = if_not_exists(sk.leaf, :v)", table=PLAIN), ("ok", {}),
                 id="operand-sk-no-index"),
    pytest.param(*update("SET note = sk.x + :n", values=N, table=PLAIN), error(NOT_IN_ITEM),
                 id="operand-sk-arithmetic-no-index"),
    pytest.param(*update("SET note = list_append(sk.x, :l)", values=L, table=PLAIN), error(NOT_IN_ITEM),
                 id="operand-sk-list-append-no-index"),
    pytest.param(*update("SET note = pk.x + :n", values=N, table=PLAIN), error(NOT_IN_ITEM),
                 id="operand-pk-arithmetic-no-index"),
    pytest.param(*transact_update("SET note = if_not_exists(pk.leaf, :v)", table=PLAIN), ("ok", {}),
                 id="transact-operand-pk-no-index"),
    pytest.param(*transact_update("SET note = pk.x + :n", values=N, table=PLAIN), cancelled(NOT_IN_ITEM),
                 id="transact-operand-pk-arithmetic-no-index"),
    pytest.param(*update("SET note = if_not_exists(sk.leaf, :v)"), ("ok", {}), id="operand-sk"),
    pytest.param(*update("SET note = sk.x + :n", values=N), error(NOT_IN_ITEM), id="operand-sk-arithmetic"),
    pytest.param(*update("SET note = if_not_exists(pk.leaf, :v)"), index_refused("pk"),
                 id="operand-pk-local-index-key"),
    pytest.param(*update("SET note = list_append(lsi1sk.leaf, :l)", values=L), index_refused("lsi1sk"),
                 id="operand-list-append-index-key"),
    pytest.param(*update("SET note = :n + lsi1sk.x", values=N), index_refused("lsi1sk"),
                 id="operand-arithmetic-index-key"),
    pytest.param(*update("SET note = gz.x + :n", values=N), index_refused("gz"), id="operand-global-index-key"),
    pytest.param(*transact_update("SET note = if_not_exists(pk.leaf, :v)"), cancelled(INDEX_KEY + "pk"),
                 id="transact-operand-pk-local-index-key"),
    pytest.param(*transact_update("SET note = list_append(lsi1sk.leaf, :l)", values=L),
                 cancelled(INDEX_KEY + "lsi1sk"), id="transact-operand-list-append-index-key"),
    pytest.param(*transact_update("SET note = :n + lsi1sk.x", values=N), cancelled(INDEX_KEY + "lsi1sk"),
                 id="transact-operand-arithmetic-index-key"),
    pytest.param(*transact_update("SET note = gz.x + :n", values=N), cancelled(INDEX_KEY + "gz"),
                 id="transact-operand-global-index-key"),
    pytest.param(*update("SET note = if_not_exists(pk.leaf, :v), lsi1sk.x = :v"), refused("lsi1sk"),
                 id="update-path-before-operand"),
    pytest.param(*update("SET note = if_not_exists(pk.leaf, :v) REMOVE gz.leaf"), refused("gz"),
                 id="update-remove-before-operand"),
    pytest.param(*update("SET note = if_not_exists(pk.leaf, :v)", "attribute_exists(sk.leaf)"), refused("sk"),
                 id="update-condition-before-operand"),
    pytest.param(*transact_update("SET note = if_not_exists(pk.leaf, :v)", "attribute_exists(sk.leaf)"),
                 cancelled(SCALAR + "sk"), id="transact-condition-before-operand"),
    # Two operand paths into keys of different indexes: the table's partition
    # key when a local index uses it, then a local index key, then a key that
    # only global or vector indexes have. `la` stands first in the text, and
    # `a-lsi` (`pk`, `la`) is the first index by name, so only the partition
    # key step names `pk` there.
    pytest.param(*update(TWO_OPERANDS.format("la", "pk")), index_refused("pk"),
                 id="operand-two-index-keys-table-key-first"),
    pytest.param(*transact_update(TWO_OPERANDS.format("la", "pk")), cancelled(INDEX_KEY + "pk"),
                 id="transact-operand-two-index-keys-table-key-first"),
    pytest.param(*update(TWO_OPERANDS.format("gb", "lsi1sk")), index_refused("lsi1sk"),
                 id="operand-two-index-keys-local-index-first"),
    pytest.param(*update(TWO_OPERANDS.format("lsi1sk", "gb")), index_refused("lsi1sk"),
                 id="operand-two-index-keys-local-index-first-other-order"),
    pytest.param(*transact_update(TWO_OPERANDS.format("gb", "lsi1sk")), cancelled(INDEX_KEY + "lsi1sk"),
                 id="transact-operand-two-index-keys-local-index-first"),
    # The HASH attribute of a vector index's search schema is an index key.
    pytest.param(*put("attribute_exists(Country.leaf)", item=VECTOR_ITEM, table=VEC), refused("Country"),
                 id="put-condition-vector-index-key"),
    pytest.param(*delete("Country.leaf = :v", table=VEC), refused("Country"), id="delete-condition-vector-index-key"),
    pytest.param(*transact_write(("ConditionCheck", {"TableName": VEC, "Key": KEY,
                                                     "ConditionExpression": "attribute_exists(Country.leaf)"})),
                 cancelled(SCALAR + "Country"), id="transact-condition-vector-index-key"),
    pytest.param(*update("REMOVE Country.leaf", values=None, table=VEC), refused("Country"),
                 id="update-remove-vector-index-key"),
    pytest.param(*put("attribute_exists(aaa.leaf) AND attribute_exists(Country.leaf)", item=VECTOR_ITEM, table=VEC),
                 refused("Country"), id="put-condition-vector-index-name-order"),
    pytest.param(*update("SET note = if_not_exists(Country.leaf, :v)", table=VEC), index_refused("Country"),
                 id="operand-vector-index-key"),
    pytest.param(*update("SET note = if_not_exists(pk.leaf, :v)", "attribute_exists(nope)", table=VEC),
                 ("error", "ConditionalCheckFailedException", "The conditional request failed"),
                 id="served-operand-pk-not-an-index-key"),
    pytest.param(*put("attribute_not_exists(Price.leaf)", item=VECTOR_ITEM, table=VEC), ("ok", {}),
                 id="served-put-condition-inline-filter"),
    pytest.param(*put("attribute_not_exists(emb.leaf)", item=VECTOR_ITEM, table=VEC), ("ok", {}),
                 id="served-put-condition-vector-attribute"),
    pytest.param("get_item", {"TableName": VEC, "Key": KEY, "ProjectionExpression": "Country.leaf",
                              "ConsistentRead": True}, ("ok", {"Item": {}}), id="served-get-vector-index-key"),
    pytest.param("search_vectors", {"TableName": VEC, "IndexName": "aa-vix", "SearchVector": VECTOR_ITEM["emb"]["L"],
                                    "TopK": 1, "SearchConditionExpression": "Country = :c",
                                    "ExpressionAttributeValues": {":c": {"S": "c"}},
                                    "ProjectionExpression": "Country.leaf"}, ("ok", {}),
                 id="served-search-vectors-projection-vector-index-key"),
    # Another fault of the same request.
    pytest.param(*get("pk.leaf, #missing"), error(
        "Invalid ProjectionExpression: An expression attribute name used in the document path is not defined; "
        "attribute name: #missing"), id="order-undefined-name"),
    pytest.param(*get("pk.leaf", ExpressionAttributeNames={"#u": "note"}), error(
        "Value provided in ExpressionAttributeNames unused in expressions: keys: {#u}"), id="order-unused-name"),
    pytest.param(*get("pk.leaf, name"), error(
        "Invalid ProjectionExpression: Attribute name is a reserved keyword; reserved keyword: name"),
        id="order-reserved-word"),
    pytest.param(*get("pk.leaf", key=HASH_ONLY), error(MISMATCH), id="order-get-key-first"),
    pytest.param("batch_get_item", {"RequestItems": {T: {"Keys": [HASH_ONLY], "ProjectionExpression": "pk.leaf"}}},
                 refused("pk"), id="order-batch-get-path-first"),
    pytest.param("batch_get_item", {"RequestItems": {T: {"Keys": [KEY], "ProjectionExpression": "pk.leaf"},
                                                     ABSENT: {"Keys": [KEY]}}},
                 NOT_FOUND, id="order-batch-get-missing-table-first"),
    pytest.param("batch_get_item", {"RequestItems": {T: {"Keys": [HASH_ONLY]}, ABSENT: {"Keys": [KEY]}}},
                 NOT_FOUND, id="order-batch-get-missing-table-before-key"),
    pytest.param(*scan(FilterExpression="sk.leaf = :v", ExpressionAttributeValues={**V, ":u": {"S": "u"}}), error(
        "Value provided in ExpressionAttributeValues unused in expressions: keys: {:u}"), id="order-unused-value"),
    pytest.param(*query(KeyConditionExpression="note = :v", ExpressionAttributeValues=V, ProjectionExpression="pk.leaf"),
                 error("Query condition missed key schema element: pk"), id="order-query-key-condition-first"),
    pytest.param(*query(KeyConditionExpression="pk = :n", ExpressionAttributeValues=N, ProjectionExpression="sk.leaf"),
                 error("One or more parameter values were invalid: Condition parameter type does not match schema type"),
                 id="order-query-key-value-type-first"),
    pytest.param(*query(KeyConditionExpression="pk = :p", ExpressionAttributeValues=P, ProjectionExpression="sk.leaf",
                        ExclusiveStartKey=HASH_ONLY), refused("sk"), id="order-query-path-before-start-key"),
    pytest.param(*query(KeyConditionExpression="pk = :p", ExpressionAttributeValues={":p": {"S": "x" * 2049}},
                        ProjectionExpression="sk.leaf"), refused("sk"), id="order-query-path-before-key-size"),
    pytest.param(*scan(ProjectionExpression="pk.leaf", ExclusiveStartKey=HASH_ONLY), refused("pk"),
                 id="order-scan-path-before-start-key"),
    pytest.param(*put("attribute_exists(pk.leaf)", item=HASH_ONLY), error(
        "One or more parameter values were invalid: Missing the key sk in the item"), id="order-put-key-first"),
    pytest.param(*put("attribute_exists(pk.leaf)", item={**KEY, "lsi1sk": {"N": "1"}}), error(TYPE_MISMATCH),
                 id="order-put-index-key-type-first"),
    pytest.param(*delete("lsi2sk.leaf = :v", key=HASH_ONLY), error(MISMATCH), id="order-delete-key-first"),
    pytest.param(*update("SET pk.leaf = :v", "sk[0] = :v"), error(KEY_UPDATE), id="order-update-key-attribute-first"),
    pytest.param(*update("SET lsi1sk = :n", "sk[0] = :v", values={**V, **N}), error(TYPE_MISMATCH),
                 id="order-update-index-key-type-first"),
    pytest.param(*update("SET lsi1sk.leaf = :v", "attribute_exists(#missing)"), error(
        "1 validation error detected: Invalid ConditionExpression: An expression attribute name used in the "
        "document path is not defined; attribute name: #missing"), id="order-update-undefined-name"),
    pytest.param(*put("attribute_exists(pk.leaf)", item=SHORT_VECTOR_ITEM, table=VEC), error(VECTOR_SIZE),
                 id="order-put-vector-size-first"),
    pytest.param(*put("attribute_exists(pk.leaf)", item={**KEY, "Country": {"N": "1"}}, table=VEC),
                 error(COUNTRY_TYPE), id="order-put-search-key-type-first"),
    pytest.param(*update("SET emb = :v3", "attribute_exists(pk.leaf)", values=V3, table=VEC), error(VECTOR_SIZE),
                 id="order-update-vector-size-first"),
    pytest.param(*update("SET Country = :n", "attribute_exists(pk.leaf)", values=N, table=VEC),
                 error(COUNTRY_TYPE), id="order-update-search-key-type-first"),
    # A value of 33 wrappers is refused ahead of the path and of the table
    # lookup. A value of 32 wrappers is not refused there: in a condition the
    # service serves it, and as an update value it refuses it after the path.
    pytest.param(*put(PATH_OR_D, values=D33), error(NESTING), id="order-put-value-nesting-before-path"),
    pytest.param(*put(PATH_OR_D, values=M33), error(NESTING), id="order-put-map-nesting-before-path"),
    pytest.param(*delete(GB_PATH_OR_D, values=D33), error(NESTING), id="order-delete-value-nesting-before-path"),
    pytest.param(*delete(GB_PATH_OR_D, values=M33), error(NESTING), id="order-delete-map-nesting-before-path"),
    pytest.param(*update("SET n2 = :v", PATH_OR_D, values={**V, **D33}), error(NESTING),
                 id="order-update-value-nesting-before-condition-path"),
    pytest.param(*update("SET lsi1sk.leaf = :d", values=D33), error(NESTING),
                 id="order-update-value-nesting-before-update-path"),
    pytest.param(*update("SET note = if_not_exists(lsi1sk.leaf, :d)", values=D33), error(NESTING),
                 id="order-update-value-nesting-before-operand-path"),
    pytest.param(*put("note = :d", values=D33, table=ABSENT), error(NESTING),
                 id="order-put-value-nesting-before-missing-table"),
    pytest.param(*update("SET pk = :v", "note = :d", values={**V, **D33}), error(NESTING),
                 id="order-update-value-nesting-before-key-attribute"),
    pytest.param(*put(PATH_OR_D, values=D32), refused("pk"), id="order-put-path-with-32-wrappers"),
    pytest.param(*delete(GB_PATH_OR_D, values=D32), refused("gb"), id="order-delete-path-with-32-wrappers"),
    pytest.param(*update("SET n2 = :v", PATH_OR_D, values={**V, **D32}), refused("pk"),
                 id="order-update-path-with-32-wrappers"),
    pytest.param(*update("SET n3 = :d, lsi1sk.leaf = :v", values={**V, **D32}), refused("lsi1sk"),
                 id="order-update-path-before-value-of-32-wrappers"),
    pytest.param(*put("note = :d", values=D32, table=ABSENT), NOT_FOUND, id="order-put-missing-table-with-32-wrappers"),
    pytest.param(*update("SET pk = :v", "note = :d", values={**V, **D32}), error(KEY_UPDATE),
                 id="order-update-key-attribute-with-32-wrappers"),
    # Transactions: a ValidationError reason on the item.
    pytest.param(*transact_get({"Key": KEY, "ProjectionExpression": "pk.leaf"}), cancelled(SCALAR + "pk"),
                 id="transact-get-pk"),
    pytest.param(*transact_get({"Key": OTHER_KEY, "ProjectionExpression": "note"},
                               {"Key": KEY, "ProjectionExpression": "pk.leaf"}), cancelled(None, SCALAR + "pk"),
                 id="transact-get-second-item"),
    pytest.param(*transact_get({"Key": HASH_ONLY, "ProjectionExpression": "pk.leaf"}), cancelled(MISMATCH),
                 id="transact-get-key-first"),
    pytest.param(*transact_write(("ConditionCheck", {"Key": KEY, "ConditionExpression": "attribute_exists(pk.leaf)"})),
                 cancelled(SCALAR + "pk"), id="transact-condition-check-pk"),
    pytest.param(*transact_write(("Update", {"Key": KEY, "UpdateExpression": "SET lsi1sk.leaf = :v",
                                             "ExpressionAttributeValues": V})),
                 cancelled(SCALAR + "lsi1sk"), id="transact-update-index-key"),
    pytest.param(*transact_write(("Put", {"Item": KEY, "ConditionExpression": "sk[0] = :v",
                                          "ExpressionAttributeValues": V})),
                 cancelled(SCALAR + "sk"), id="transact-put-condition-sk"),
    pytest.param(*transact_write(("Delete", {"Key": KEY, "ConditionExpression": "lsi2sk.leaf = :v",
                                             "ExpressionAttributeValues": V})),
                 cancelled(SCALAR + "lsi2sk"), id="transact-delete-condition-index-key"),
    pytest.param(*transact_write(("ConditionCheck", {"Key": OTHER_KEY, "ConditionExpression": "attribute_not_exists(note)"}),
                                 ("ConditionCheck", {"Key": KEY, "ConditionExpression": "attribute_exists(pk.leaf)"})),
                 cancelled(None, SCALAR + "pk"), id="transact-second-item"),
    pytest.param(*transact_write(("Put", {"Item": {**KEY, "lsi1sk": {"N": "1"}},
                                          "ConditionExpression": "attribute_exists(pk.leaf)"})),
                 cancelled(SCALAR + "pk"), id="transact-put-path-before-index-key-type"),
    pytest.param(*transact_write(("Update", {"Key": KEY, "UpdateExpression": "SET lsi1sk = :n",
                                             "ConditionExpression": "sk[0] = :v", "ExpressionAttributeValues": {**V, **N}})),
                 cancelled(TYPE_MISMATCH), id="transact-update-index-key-type-first"),
    pytest.param(*transact_write(("Update", {"Key": KEY, "UpdateExpression": "SET lsi1sk.leaf = :v",
                                             "ConditionExpression": "sk[0] = :v", "ExpressionAttributeValues": V})),
                 cancelled(SCALAR + "lsi1sk"), id="transact-update-before-condition"),
    pytest.param(*transact_write(("ConditionCheck", {"Key": HASH_ONLY, "ConditionExpression": "attribute_exists(pk.leaf)"})),
                 cancelled(MISMATCH), id="transact-key-first"),
    pytest.param(*transact_get({"Key": KEY, "ProjectionExpression": "pk.leaf"}, {"Key": KEY}),
                 cancelled(SCALAR + "pk", None), id="transact-get-path-before-repeated-item"),
    pytest.param(*transact_write(("ConditionCheck", {"Key": KEY, "ConditionExpression": "attribute_exists(pk.leaf)"}),
                                 ("ConditionCheck", {"Key": KEY, "ConditionExpression": "attribute_exists(note)"})),
                 cancelled(SCALAR + "pk", None), id="transact-path-before-repeated-item"),
    pytest.param(*transact_write(("ConditionCheck", {"Key": {"pk": {"S": ""}, "sk": {"S": "1"}},
                                                     "ConditionExpression": "attribute_exists(pk.leaf)"})),
                 cancelled(SCALAR + "pk"), id="transact-path-before-empty-key"),
    pytest.param(*transact_write(BAD_UPDATE, PATH_CHECK), cancelled(TYPE_MISMATCH, None),
                 id="transact-earlier-update-index-key-type-first"),
    pytest.param(*transact_write(PATH_CHECK, BAD_UPDATE), cancelled(SCALAR + "pk", None),
                 id="transact-path-before-later-update-index-key-type"),
    pytest.param(*transact_write(BAD_PUT, PATH_CHECK), cancelled(TYPE_MISMATCH, None),
                 id="transact-earlier-put-index-key-type-first"),
    pytest.param(*transact_write(PATH_CHECK, BAD_PUT), cancelled(SCALAR + "pk", None),
                 id="transact-path-before-later-put-index-key-type"),
    pytest.param(*transact_write(("Put", {"TableName": VEC, "Item": SHORT_VECTOR_ITEM}),
                                 ("ConditionCheck", {**PATH_CHECK[1], "TableName": VEC})),
                 cancelled(VECTOR_SIZE, None), id="transact-earlier-vector-size-first"),
    pytest.param(*transact_update("SET emb = :v3", "attribute_exists(pk.leaf)", values=V3, table=VEC),
                 cancelled(VECTOR_SIZE), id="transact-update-vector-size-first"),
    pytest.param(*transact_write(("Put", {"TableName": VEC, "Item": SHORT_VECTOR_ITEM,
                                          "ConditionExpression": "attribute_exists(pk.leaf)"})),
                 cancelled(SCALAR + "pk"), id="transact-put-path-before-own-vector-size"),
    # Served: a path into a key the request does not check.
    pytest.param(*get("lsi1sk.leaf", ConsistentRead=True), ("ok", {"Item": {}}), id="served-get-index-key"),
    pytest.param(*get("lsi2sk[1].leaf", ConsistentRead=True), ("ok", {"Item": {}}), id="served-get-index-key-list"),
    pytest.param(*get("gz.leaf", ConsistentRead=True), ("ok", {"Item": {}}), id="served-get-global-index-key"),
    pytest.param(*transact_get({"Key": KEY, "ProjectionExpression": "lsi1sk.leaf"}), ("ok", {"Responses": [{}]}),
                 id="served-transact-get-index-key"),
    pytest.param(*query(KeyConditionExpression="pk = :p", ProjectionExpression="lsi1sk.leaf",
                        ExpressionAttributeValues=P, ConsistentRead=True), ("ok", {"Items": [{}], "Count": 1}),
                 id="served-query-projection-index-key"),
    pytest.param(*query(KeyConditionExpression="pk = :p", FilterExpression="lsi1sk.leaf = :v",
                        ExpressionAttributeValues={**P, **V}), ("ok", {"Items": [], "Count": 0}),
                 id="served-query-filter-index-key"),
    pytest.param(*query(IndexName="gsi1", KeyConditionExpression="lsi1sk = :g", FilterExpression="lsi2sk.leaf = :v",
                        ExpressionAttributeValues={**G, **V}), ("ok", {"Items": [], "Count": 0}),
                 id="served-query-index-filter-other-index-key"),
    pytest.param(*scan(IndexName="lsi1", FilterExpression="lsi2sk.leaf = :v", ExpressionAttributeValues=V),
                 ("ok", {"Items": [], "Count": 0}), id="served-scan-index-filter-other-index-key"),
    pytest.param(*scan(IndexName="lsi1", ProjectionExpression="lsi2sk.leaf", ConsistentRead=True),
                 ("ok", {"Items": [{}], "Count": 1}), id="served-scan-index-projection-other-index-key"),
    pytest.param(*update("SET pk.leaf = :v"), error(KEY_UPDATE), id="table-key-update"),
    # A Query filter on a key that the Query reads gets another refusal (#489).
    pytest.param(*query(KeyConditionExpression="pk = :p", FilterExpression="sk.leaf = :v",
                        ExpressionAttributeValues={**P, **V}), ("other", SCALAR + "sk"),
                 id="query-filter-read-key-not-this-refusal"),
    pytest.param("execute_statement", {"Statement": f"SELECT * FROM \"{T}\".\"gsi1\" WHERE pk.leaf = 'x'"},
                 refused("pk"), id="partiql-select-index-table-key"),
    # PartiQL, measured on 2026-12-15. An UPDATE target or a SET value that
    # is a path into an index key, and a WHERE condition on such a path,
    # name an IndexKey. A SET value path into a key of the table names a Key.
    pytest.param(*statement(f"UPDATE {QT} SET lsi1sk.leaf = 'x' WHERE {W}"), index_refused("lsi1sk"),
                 id="partiql-update-set-index-key"),
    pytest.param(*statement(f"UPDATE {QT} REMOVE lsi1sk.leaf WHERE {W}"), index_refused("lsi1sk"),
                 id="partiql-update-remove-index-key"),
    pytest.param(*statement(f"UPDATE {QT} SET lsi2sk[0] = 'x' WHERE {W}"), index_refused("lsi2sk"),
                 id="partiql-update-set-index-key-element"),
    pytest.param(*statement(f"UPDATE {QT} SET note = lsi1sk.leaf WHERE {W}"), index_refused("lsi1sk"),
                 id="partiql-update-value-index-key"),
    pytest.param(*statement(f"UPDATE {QT} SET note = pk.leaf WHERE {W}"), refused("pk"),
                 id="partiql-update-value-table-key"),
    pytest.param(*statement(f"UPDATE {QT} SET note = sk.leaf WHERE {W}"), refused("sk"),
                 id="partiql-update-value-sort-key"),
    pytest.param(*statement(f"UPDATE {QT} SET note = 'x' WHERE {W} AND lsi1sk.leaf = 'x'"),
                 index_refused("lsi1sk"), id="partiql-update-where-index-key"),
    pytest.param(*statement(f"UPDATE {QT} SET note = 'x' WHERE {W} AND NOT lsi1sk.leaf = 'x'"),
                 index_refused("lsi1sk"), id="partiql-update-where-not-index-key"),
    pytest.param(*statement(f"UPDATE {QT} SET note = 'x' WHERE {W} AND note = lsi2sk.leaf"),
                 index_refused("lsi2sk"), id="partiql-update-where-path-index-key"),
    pytest.param(*statement(f"DELETE FROM {QT} WHERE {W} AND lsi2sk.leaf = 'x'"), index_refused("lsi2sk"),
                 id="partiql-delete-where-index-key"),
    # A SET or REMOVE of a path into a key of the table is a key update.
    pytest.param(*statement(f"UPDATE {QT} SET pk.leaf = 'x' WHERE {W}"), error(KEY_UPDATE),
                 id="partiql-update-set-table-key"),
    pytest.param(*statement(f"UPDATE {QT} SET sk.leaf = 'x' WHERE {W}"), error(KEY_UPDATE.replace("pk", "sk")),
                 id="partiql-update-set-sort-key"),
    pytest.param(*statement(f"UPDATE {QT} REMOVE pk.leaf WHERE {W}"), error(KEY_UPDATE),
                 id="partiql-update-remove-table-key"),
    pytest.param(*statement(f"UPDATE {QT} REMOVE sk[0] WHERE {W}"), error(KEY_UPDATE.replace("pk", "sk")),
                 id="partiql-update-remove-sort-key"),
    # The order of the UPDATE and DELETE refusals: a key update, an index
    # key value of the wrong type, a target, a SET value, a condition on a
    # table key, a condition on an index key. DynamoDB checks the index keys
    # one index at a time, so a target path into the key of an index it
    # checks first comes before the type (#2280). A value test of a path
    # into a table key in the WHERE comes first.
    pytest.param(*statement(f"UPDATE {QT} SET pk = 'y', lsi1sk.leaf = 'x' WHERE {W}"), error(KEY_UPDATE),
                 id="partiql-order-key-update-then-target"),
    pytest.param(*statement(f"UPDATE {QT} SET lsi1sk = 1, lsi2sk.leaf = 'x' WHERE {W}"),
                 index_refused("lsi2sk"), marks=INDEX_ORDER, id="partiql-order-target-then-index-key-type"),
    pytest.param(*statement(f"UPDATE {QT} SET lsi1sk = 1, gz.leaf = 'x' WHERE {W}"), error(TYPE_MISMATCH),
                 id="partiql-order-index-key-type-then-target"),
    pytest.param(*statement(f"UPDATE {QT} SET gz.leaf = 'x', lsi1sk = 1 WHERE {W}"), error(TYPE_MISMATCH),
                 id="partiql-order-index-key-type-after-target"),
    pytest.param(*statement(f"UPDATE {QT} SET lsi1sk = 1 REMOVE gz.leaf WHERE {W}"), error(TYPE_MISMATCH),
                 id="partiql-order-index-key-type-then-remove"),
    pytest.param(*statement(f"UPDATE {QT} SET lsi1sk = 1, gb.leaf = 'x' WHERE {W}"), error(TYPE_MISMATCH),
                 id="partiql-order-index-key-type-then-target-b-gsi"),
    pytest.param(*statement(f"UPDATE {QT} SET lsi1sk = 1, la.leaf = 'x' WHERE {W}"), error(TYPE_MISMATCH),
                 id="partiql-order-index-key-type-then-target-a-lsi"),
    pytest.param(*statement(f"UPDATE {QT} SET gz = 1, la.leaf = 'x' WHERE {W}"), error(GZ_TYPE),
                 id="partiql-order-z-gsi-key-type-then-target-a-lsi"),
    pytest.param(*statement(f"UPDATE {QT} SET gz = 1, gb.leaf = 'x' WHERE {W}"), error(GZ_TYPE),
                 id="partiql-order-z-gsi-key-type-then-target-b-gsi"),
    pytest.param(*statement(f"UPDATE {QT} SET lsi1sk = 1, note = lsi2sk.leaf WHERE {W}"), error(TYPE_MISMATCH),
                 id="partiql-order-index-key-type-then-value"),
    pytest.param(*statement(f"UPDATE {QT} SET lsi1sk = 1 WHERE {W} AND lsi2sk.leaf = 'x'"), error(TYPE_MISMATCH),
                 id="partiql-order-index-key-type-then-where"),
    pytest.param(*statement(f"UPDATE {QT} SET note = sk.leaf, lsi1sk.leaf = 'x' WHERE {W}"),
                 index_refused("lsi1sk"), id="partiql-order-target-then-value"),
    pytest.param(*statement(f"UPDATE {QT} SET lsi1sk.leaf = 'x' WHERE {W} AND lsi2sk.leaf = 'x'"),
                 index_refused("lsi1sk"), id="partiql-order-target-then-where"),
    pytest.param(*statement(f"UPDATE {QT} SET lsi1sk.leaf = 'x' WHERE {W} AND NOT pk.leaf = 'x'"),
                 index_refused("lsi1sk"), id="partiql-order-target-then-where-table-key"),
    pytest.param(*statement(f"UPDATE {QT} SET note = lsi1sk.leaf WHERE {W} AND lsi2sk.leaf = 'x'"),
                 index_refused("lsi1sk"), id="partiql-order-value-then-where"),
    pytest.param(*statement(f"UPDATE {QT} SET note = lsi2sk.leaf WHERE {W} AND NOT pk.leaf = 'x'"),
                 index_refused("lsi2sk"), id="partiql-order-value-then-where-table-key"),
    pytest.param(*statement(f"DELETE FROM {QT} WHERE {W} AND lsi2sk.leaf = 'x' AND NOT pk.leaf = 'x'"),
                 refused("pk"), id="partiql-delete-order-where-table-key-then-index-key"),
    pytest.param(*statement(f"UPDATE {QT} SET lsi2sk.leaf = 'x' WHERE {W} AND pk.leaf = 'x'"),
                 error(PARTIQL_KEY + "pk"), id="partiql-order-value-test-first"),
    # A SELECT WHERE path into a key of the table or index it reads names a
    # Key with no colon, anywhere in the WHERE; then the projection, then the
    # WHERE again for the other keys: a key of the table as a Key, the sort
    # key first, and a key of an index as an IndexKey.
    pytest.param(*statement(f"SELECT * FROM {QT}.\"gsi1\" WHERE lsi1sk.leaf = 'x'"), error(PARTIQL_KEY + "lsi1sk"),
                 id="partiql-select-index-scan-index-key"),
    pytest.param(*statement(f"SELECT * FROM {QT}.\"gsi1\" WHERE note = 'x' OR lsi1sk.leaf = 'x'"),
                 error(PARTIQL_KEY + "lsi1sk"), id="partiql-select-index-scan-or-index-key"),
    pytest.param(*statement(f"SELECT * FROM {QT}.\"gsi2\" WHERE lsi2sk.leaf = 'x'"), error(PARTIQL_KEY + "lsi2sk"),
                 id="partiql-select-index-scan-index-sort-key"),
    pytest.param(*statement(f"SELECT * FROM {QT}.\"lsi1\" WHERE lsi1sk.leaf = 'x'"), error(PARTIQL_KEY + "lsi1sk"),
                 id="partiql-select-local-index-scan-index-key"),
    pytest.param(*statement(f"SELECT * FROM {QT}.\"lsi1\" WHERE pk.leaf = 'x'"), error(PARTIQL_KEY + "pk"),
                 id="partiql-select-local-index-scan-partition-key"),
    pytest.param(*statement(f"SELECT * FROM {QT}.\"lsi1\" WHERE sk.leaf = 'x'"), refused("sk"),
                 id="partiql-select-local-index-scan-table-key"),
    pytest.param(*statement(f"SELECT * FROM {QT}.\"gsi1\" WHERE sk.leaf = 'x'"), refused("sk"),
                 id="partiql-select-index-scan-sort-key"),
    pytest.param(*statement(f"SELECT * FROM {QT}.\"gsi1\" WHERE lsi1sk = 'g' AND pk.leaf = 'x'"), refused("pk"),
                 id="partiql-select-index-query-table-key"),
    pytest.param(*statement(f"SELECT * FROM {QT} WHERE lsi1sk.leaf = 'x'"), index_refused("lsi1sk"),
                 id="partiql-select-scan-index-key"),
    pytest.param(*statement(f"SELECT * FROM {QT} WHERE pk = 'key-paths' AND lsi1sk.leaf = 'x'"),
                 index_refused("lsi1sk"), id="partiql-select-query-index-key"),
    pytest.param(*statement(f"SELECT * FROM {QT}.\"gsi1\" WHERE note = lsi2sk.leaf"), index_refused("lsi2sk"),
                 id="partiql-select-index-scan-path-other-index-key"),
    pytest.param(*statement(f"SELECT lsi1sk.leaf FROM {QT}.\"gsi1\""), index_refused("lsi1sk"),
                 id="partiql-projection-index-key"),
    pytest.param(*statement(f"SELECT lsi2sk.leaf FROM {QT}.\"gsi1\""), index_refused("lsi2sk"),
                 id="partiql-projection-other-index-key"),
    pytest.param(*statement(f"SELECT lsi1sk.leaf FROM {QT}"), index_refused("lsi1sk"),
                 id="partiql-projection-table-read-index-key"),
    pytest.param(*statement(f"SELECT lsi1sk.leaf FROM {QT} WHERE {W}"), index_refused("lsi1sk"),
                 id="partiql-projection-item-read-index-key"),
    pytest.param(*statement(f"SELECT pk.leaf FROM {QT} WHERE pk = 'key-paths'"), refused("pk"),
                 id="partiql-projection-table-key"),
    pytest.param(*statement(f"SELECT sk.leaf FROM {QT}"), refused("sk"), id="partiql-projection-sort-key"),
    pytest.param(*statement(f"SELECT sk[0] FROM {QT}"), refused("sk"), id="partiql-projection-sort-key-element"),
    pytest.param(*statement(f"SELECT pk.leaf FROM {QT}.\"gsi1\""), refused("pk"),
                 id="partiql-projection-index-read-table-key"),
    pytest.param(*statement(f"SELECT pk.leaf FROM {QT}.\"lsi1\""), refused("pk"),
                 id="partiql-projection-local-index-read-partition-key"),
    pytest.param(*statement(f"SELECT lsi1sk.leaf FROM {QT}.\"gsi1\" WHERE lsi1sk.leaf = 'x'"),
                 error(PARTIQL_KEY + "lsi1sk"), id="partiql-order-where-read-key-then-projection"),
    pytest.param(*statement(f"SELECT pk.leaf FROM {QT} WHERE sk.leaf = 'x'"), error(PARTIQL_KEY + "sk"),
                 id="partiql-order-where-table-key-then-projection"),
    pytest.param(*statement(f"SELECT sk.a, pk.b FROM {QT}"), refused("sk"), id="partiql-order-projection-sk-pk"),
    pytest.param(*statement(f"SELECT pk.b, sk.a FROM {QT}"), refused("sk"), id="partiql-order-projection-pk-sk"),
    pytest.param(*statement(f"SELECT lsi1sk.a, sk.b FROM {QT}"), refused("sk"),
                 id="partiql-order-projection-index-key-table-key"),
    pytest.param(*statement(f"SELECT lsi1sk.a, pk.b FROM {QT}.\"gsi1\""), refused("pk"),
                 id="partiql-order-projection-read-key-table-key"),
    pytest.param(*statement(f"SELECT pk.b, lsi1sk.a FROM {QT}.\"gsi1\""), refused("pk"),
                 id="partiql-order-projection-table-key-read-key"),
    pytest.param(*statement(f"SELECT pk.a FROM {QT}.\"gsi1\" WHERE lsi2sk.leaf = 'x'"), refused("pk"),
                 id="partiql-order-projection-table-key-then-where"),
    pytest.param(*statement(f"SELECT lsi2sk.a FROM {QT}.\"gsi1\" WHERE pk.leaf = 'x'"), index_refused("lsi2sk"),
                 id="partiql-order-projection-index-key-then-where"),
    pytest.param(*statement(f"SELECT * FROM {QT}.\"gsi1\" WHERE pk.leaf = 'x' AND sk.leaf = 'x'"), refused("sk"),
                 id="partiql-order-where-pk-sk"),
    pytest.param(*statement(f"SELECT * FROM {QT}.\"gsi1\" WHERE sk.leaf = 'x' AND pk.leaf = 'x'"), refused("sk"),
                 id="partiql-order-where-sk-pk"),
    pytest.param(*statement(f"SELECT * FROM {QT} WHERE lsi1sk.leaf = 'x' AND sk.leaf = 'x'"),
                 error(PARTIQL_KEY + "sk"), id="partiql-order-where-read-key-then-index-key"),
    pytest.param(*statement(f"SELECT * FROM {QT}.\"gsi1\" WHERE pk.leaf = 'x' AND lsi1sk.leaf = 'x'"),
                 error(PARTIQL_KEY + "lsi1sk"), id="partiql-order-where-read-key-then-table-key"),
    pytest.param(*statement(f"SELECT * FROM {QT}.\"gsi1\" WHERE lsi2sk.leaf = 'x' AND pk.leaf = 'x'"),
                 refused("pk"), id="partiql-order-where-table-key-then-index-key"),
    pytest.param(*statement(f"SELECT lsi1sk.a FROM {QT} WHERE pk = 1"),
                 error("Key attribute's data type should match its data type in table's schema: Key pk"),
                 id="partiql-order-key-type-then-projection"),
    pytest.param(*statement(f"SELECT * FROM {QT} WHERE pk = sk.leaf"), refused("sk"),
                 id="partiql-select-key-compared-with-sort-key-path"),
    pytest.param(*statement(f"SELECT * FROM {QT} WHERE pk = sk.leaf AND lsi1sk.leaf = 'x'"), refused("sk"),
                 id="partiql-order-key-compared-with-path-then-index-key"),
    pytest.param(*statement(f"SELECT * FROM {QT} WHERE pk = 'key-paths' AND NOT (sk.q = 1 AND note = 1) "
                            "AND lsi1sk.leaf = 'x'"),
                 error(FILTER_KEY + "sk"), id="partiql-order-filter-key-then-index-key"),
    pytest.param(*statement(f"SELECT lsi1sk.a FROM {QT} WHERE pk = 'key-paths' AND NOT (sk.q = 1 AND note = 1)"),
                 error(FILTER_KEY + "sk"), id="partiql-order-filter-key-under-not-then-projection"),
    pytest.param(*statement(f"SELECT lsi1sk.a FROM {QT} WHERE pk = 'key-paths' AND sk = note"),
                 error(FILTER_KEY + "sk"), id="partiql-order-filter-key-then-projection"),
    pytest.param(*statement(f"SELECT * FROM {QT} WHERE pk = 'key-paths' AND sk = lsi1sk.leaf"),
                 error(FILTER_KEY + "sk"), id="partiql-order-filter-key-then-where-index-key"),
    pytest.param("execute_statement", {"Statement": f"SELECT lsi1sk.a FROM {QT}", "NextToken": "bogus"},
                 error("Invalid NextToken"), id="partiql-order-next-token-then-projection"),
    pytest.param(*statement(f'SELECT Country.leaf FROM "{VEC}"'), index_refused("Country"),
                 id="partiql-projection-vector-index-key"),
    pytest.param(*statement(f"SELECT * FROM \"{VEC}\" WHERE Country.leaf = 'x'"), index_refused("Country"),
                 id="partiql-select-vector-index-key"),
    pytest.param(*statement(f"SELECT lsi1sk.a FROM {QT} ORDER BY note"),
                 error("Must have WHERE clause in the statement when using ORDER BY clause."),
                 id="partiql-order-order-by-then-projection"),
    pytest.param(*statement(f"SELECT pk.a FROM {QT} WHERE pk = 'key-paths' ORDER BY note"),
                 error("Attribute note in ORDER BY clause must be part of the primary key"),
                 id="partiql-order-order-by-term-then-projection"),
    # BatchExecuteStatement and ExecuteTransaction members.
    pytest.param(*batch(f"UPDATE {QT} SET lsi1sk.leaf = 'x' WHERE {W}"), batch_refused(INDEX_KEY + "lsi1sk"),
                 id="partiql-batch-update-set-index-key"),
    pytest.param(*batch(f"UPDATE {QT} SET note = 'x' WHERE {W} AND lsi1sk.leaf = 'x'"),
                 batch_refused(INDEX_KEY + "lsi1sk"), id="partiql-batch-update-where-index-key"),
    pytest.param(*batch(f"DELETE FROM {QT} WHERE {W} AND lsi2sk.leaf = 'x'"), batch_refused(INDEX_KEY + "lsi2sk"),
                 id="partiql-batch-delete-where-index-key"),
    pytest.param(*transaction(f"UPDATE {QT} SET lsi1sk.leaf = 'x' WHERE {W}"), cancelled(INDEX_KEY + "lsi1sk"),
                 id="partiql-transaction-update-set-index-key"),
    pytest.param(*transaction(f"UPDATE {QT} SET note = 'x' WHERE {W} AND lsi1sk.leaf = 'x'"),
                 cancelled(INDEX_KEY + "lsi1sk"), id="partiql-transaction-update-where-index-key"),
    pytest.param(*transaction(f"DELETE FROM {QT} WHERE {W} AND lsi2sk.leaf = 'x'"), cancelled(INDEX_KEY + "lsi2sk"),
                 id="partiql-transaction-delete-where-index-key"),
    pytest.param(*transaction(f"UPDATE {QT} SET note = lsi1sk.leaf WHERE {W}", MISSING_ITEM_UPDATE),
                 cancelled(INDEX_KEY + "lsi1sk", None), id="partiql-transaction-update-value-index-key"),
    pytest.param(*transaction(f"UPDATE {QT} SET lsi1sk = 1, lsi2sk.leaf = 'x' WHERE {W}", MISSING_ITEM_UPDATE),
                 cancelled(INDEX_KEY + "lsi2sk", None), marks=INDEX_ORDER,
                 id="partiql-transaction-order-target-then-index-key-type"),
    pytest.param(*transaction(f"UPDATE {QT} SET lsi1sk = 1, gz.leaf = 'x' WHERE {W}", MISSING_ITEM_UPDATE),
                 cancelled(TYPE_MISMATCH, None), id="partiql-transaction-order-index-key-type-then-target"),
    pytest.param(*transaction(f"UPDATE {QT} SET gz = 1, la.leaf = 'x' WHERE {W}", MISSING_ITEM_UPDATE),
                 cancelled(GZ_TYPE, None), id="partiql-transaction-order-z-gsi-key-type-then-target"),
    pytest.param(*batch(f"UPDATE {QT} SET lsi1sk = 1, gz.leaf = 'x' WHERE {W}"), batch_refused(TYPE_MISMATCH),
                 id="partiql-batch-order-index-key-type-then-target"),
    pytest.param(*batch(f"UPDATE {QT} SET gz = 1, gb.leaf = 'x' WHERE {W}"), batch_refused(GZ_TYPE),
                 id="partiql-batch-order-z-gsi-key-type-then-target"),
    pytest.param(*transaction(f"UPDATE {QT} SET note = sk.leaf, lsi1sk.leaf = 'x' WHERE {W}", MISSING_ITEM_UPDATE),
                 cancelled(INDEX_KEY + "lsi1sk", None), id="partiql-transaction-order-target-then-value"),
    pytest.param(*transaction(f"EXISTS(SELECT * FROM {QT} WHERE {W} AND lsi1sk.leaf = 'x')", MISSING_ITEM_UPDATE),
                 cancelled(INDEX_KEY + "lsi1sk", None), id="partiql-transaction-exists-index-key"),
    pytest.param(*transaction(f"EXISTS(SELECT * FROM {QT} WHERE {W} AND NOT lsi2sk.leaf = 'x')",
                              MISSING_ITEM_UPDATE),
                 cancelled(INDEX_KEY + "lsi2sk", None), id="partiql-transaction-exists-not-index-key"),
    pytest.param(*transaction(f"EXISTS(SELECT * FROM {QT} WHERE {W} AND lsi2sk.leaf = 'x' AND NOT pk.leaf = 'x')",
                              MISSING_ITEM_UPDATE),
                 cancelled(SCALAR + "pk", None), id="partiql-transaction-exists-table-key-then-index-key"),
    # A read of an index that projects its keys alone refuses an attribute
    # that it does not project before a path into a key, in the projection
    # and in the filter of a read by key. A scan of the index has only the
    # projection refusal, and so has a read whose key of the index is
    # compared with a path into a key of the table by an operator that makes
    # no key condition.
    pytest.param(*statement(f'SELECT lk.leaf FROM {QKO}."kgi"'), error(NOT_PROJECTED + "[lk]"),
                 id="partiql-keys-only-projection-then-projection-path"),
    pytest.param(*statement(f"SELECT * FROM {QKO}.\"kgi\" WHERE gk = 'g' AND lk.leaf = 'x'"),
                 error(NOT_FILTERED.format("kgi") + "[lk]"), id="partiql-keys-only-filter-then-where-path"),
    pytest.param(*statement(f"SELECT * FROM {QKO}.\"kli\" WHERE pk = 'key-paths' AND lk = 'l' AND gs.leaf = 'x'"),
                 error(NOT_FILTERED.format("kli") + "[gs]"), id="partiql-keys-only-local-filter-then-where-path"),
    pytest.param(*statement(f"SELECT note FROM {QKO}.\"kgi\" WHERE gk = 'g' AND pk.leaf = 'x'"),
                 error(NOT_PROJECTED + "[note]"), id="partiql-keys-only-projection-then-where-table-key"),
    pytest.param(*statement(f"SELECT note FROM {QKO}.\"kgi\" WHERE lk.leaf = 'x'"), error(NOT_PROJECTED + "[note]"),
                 id="partiql-keys-only-scan-projection-then-where-path"),
    pytest.param(*statement(f"SELECT note FROM {QKO}.\"kgi\" WHERE gk = 'g' AND gk < pk.x"),
                 error(NOT_PROJECTED + "[note]"), id="partiql-keys-only-projection-then-key-compared-with-path"),
    pytest.param(*statement(f"SELECT * FROM {QKO}.\"kgi\" WHERE lk.leaf = 'x'"), index_refused("lk"),
                 id="partiql-keys-only-scan-where-path"),
    pytest.param(*statement(f"SELECT * FROM {QKO}.\"kgi\" WHERE gk = 'g' OR lk.leaf = 'x'"), index_refused("lk"),
                 id="partiql-keys-only-or-scan-where-path"),
    pytest.param(*statement(f"SELECT * FROM {QKO}.\"kgi\" WHERE gk = 'g' AND gk < pk.x AND note = 1"), refused("pk"),
                 id="partiql-keys-only-key-compared-with-path-then-filter"),
    # A WHERE path into a key of the index read comes before the projection
    # refusal. A local index reads the projection from the table.
    pytest.param(*statement(f"SELECT note FROM {QKO}.\"kgi\" WHERE gk = 'g' AND gs.x = 1"),
                 error(PARTIQL_KEY + "gs"), id="partiql-keys-only-where-read-key-then-projection"),
    pytest.param(*statement(f"SELECT * FROM {QKO}.\"kli\" WHERE pk = lk.x"), index_refused("lk"),
                 id="partiql-keys-only-local-key-compared-with-index-key-path"),
    pytest.param(*statement(f"SELECT note FROM {QKO}.\"kli\" WHERE pk = lk.x"), index_refused("lk"),
                 id="partiql-keys-only-local-projection-key-compared-with-index-key-path"),
    # A read by key of an index whose key is compared with a path into a key
    # of the table gets the filter refusal of the index key when the
    # operator makes a key condition, and the refusal of the path otherwise.
    pytest.param(*statement(f"SELECT * FROM {QT}.\"gsi1\" WHERE lsi1sk = 'g' AND lsi1sk = sk.x"),
                 error(FILTER_KEY + "lsi1sk"), id="partiql-index-key-equal-to-table-key-path"),
    pytest.param(*statement(f"SELECT * FROM {QT}.\"gsi2\" WHERE lsi1sk = 'g' AND lsi2sk BETWEEN pk.a AND 'z'"),
                 error(FILTER_KEY + "lsi2sk"), id="partiql-index-sort-key-between-table-key-path"),
    pytest.param(*statement(f"SELECT * FROM {QT}.\"lsi1\" WHERE pk = 'key-paths' AND lsi1sk = sk.leaf"),
                 error(FILTER_KEY + "lsi1sk"), id="partiql-local-index-sort-key-equal-to-table-key-path"),
    pytest.param(*statement(f"SELECT * FROM {QT}.\"lsi1\" WHERE pk = 'key-paths' AND begins_with(lsi1sk, sk.a)"),
                 error(FILTER_KEY + "lsi1sk"), id="partiql-local-index-sort-key-begins-with-table-key-path"),
    pytest.param(*statement(f"SELECT * FROM {QT}.\"lsi1\" WHERE pk = 'key-paths' AND pk = sk.leaf"),
                 error(FILTER_KEY + "pk"), id="partiql-local-index-partition-key-equal-to-table-key-path"),
    pytest.param(*statement(f"SELECT * FROM {QT}.\"lsi1\" WHERE pk = 'key-paths' AND lsi1sk < sk.leaf"),
                 error(FILTER_KEY + "lsi1sk"), id="partiql-local-index-sort-key-below-table-key-path"),
    pytest.param(*statement(f"SELECT * FROM {QT}.\"lsi1\" WHERE pk = 'key-paths' AND lsi1sk > sk.leaf"),
                 error(FILTER_KEY + "lsi1sk"), id="partiql-local-index-sort-key-above-table-key-path"),
    pytest.param(*statement(f"SELECT * FROM {QT}.\"lsi1\" WHERE pk = 'key-paths' AND lsi1sk >= sk.leaf"),
                 error(FILTER_KEY + "lsi1sk"), id="partiql-local-index-sort-key-from-table-key-path"),
    pytest.param(*statement(f"SELECT * FROM {QT}.\"gsi1\" WHERE lsi1sk = 'g' AND lsi1sk BETWEEN sk.a AND 'z'"),
                 refused("sk"), id="partiql-index-partition-key-between-table-key-path"),
    # On a read of an index, an attribute compared with a path into a key of
    # the index names an IndexKey; in a read by key it gets the filter
    # refusal of the key. A path into the key on the left names a Key.
    pytest.param(*statement(f"SELECT * FROM {QT}.\"gsi1\" WHERE note = lsi1sk.leaf"), index_refused("lsi1sk"),
                 id="partiql-index-attribute-equal-to-index-key-path"),
    pytest.param(*statement(f"SELECT * FROM {QT}.\"gsi1\" WHERE gz = lsi1sk.leaf"), index_refused("lsi1sk"),
                 id="partiql-index-other-index-key-equal-to-index-key-path"),
    pytest.param(*statement(f"SELECT * FROM {QT}.\"gsi1\" WHERE pk = lsi1sk.leaf"), index_refused("lsi1sk"),
                 id="partiql-index-table-key-equal-to-index-key-path"),
    pytest.param(*statement(f"SELECT * FROM {QT}.\"gsi1\" WHERE note < lsi1sk.leaf"), index_refused("lsi1sk"),
                 id="partiql-index-attribute-below-index-key-path"),
    pytest.param(*statement(f"SELECT * FROM {QT}.\"lsi1\" WHERE pk = lsi1sk.leaf"), index_refused("lsi1sk"),
                 id="partiql-local-index-key-equal-to-index-key-path"),
    pytest.param(*statement(f"SELECT * FROM {QT}.\"gsi2\" WHERE lsi1sk = lsi2sk.leaf"), index_refused("lsi2sk"),
                 id="partiql-index-key-equal-to-index-sort-key-path"),
    pytest.param(*statement(f"SELECT * FROM {QT}.\"gsi1\" WHERE lsi1sk.leaf = note"), error(PARTIQL_KEY + "lsi1sk"),
                 id="partiql-index-key-path-equal-to-attribute"),
    pytest.param(*statement(f"SELECT * FROM {QT}.\"gsi1\" WHERE lsi1sk = 'g' AND note = lsi1sk.leaf"),
                 error(FILTER_KEY + "lsi1sk"), id="partiql-index-query-attribute-equal-to-index-key-path"),
    pytest.param(*statement(f"SELECT * FROM {QT} WHERE note = sk.leaf"), refused("sk"),
                 id="partiql-attribute-equal-to-sort-key-path"),
    pytest.param(*statement(f"SELECT * FROM {QT} WHERE pk = 'key-paths' AND note = sk.leaf"),
                 error(FILTER_KEY + "sk"), id="partiql-query-attribute-equal-to-sort-key-path"),
    # BETWEEN, IN, begins_with and contains that test another attribute, with
    # a path into a key after it, get the same refusals.
    pytest.param(*statement(f"SELECT * FROM {QT} WHERE note BETWEEN sk.leaf AND 'z'"), refused("sk"),
                 id="partiql-attribute-between-sort-key-path"),
    pytest.param(*statement(f"SELECT * FROM {QT} WHERE note IN [sk.leaf]"), refused("sk"),
                 id="partiql-attribute-in-sort-key-path"),
    pytest.param(*statement(f"SELECT * FROM {QT} WHERE begins_with(note, sk.leaf)"), refused("sk"),
                 id="partiql-attribute-begins-with-sort-key-path"),
    pytest.param(*statement(f"SELECT * FROM {QT} WHERE contains(note, sk.leaf)"), refused("sk"),
                 id="partiql-attribute-contains-sort-key-path"),
    pytest.param(*statement(f"SELECT * FROM {QT}.\"gsi1\" WHERE note BETWEEN lsi1sk.leaf AND 'z'"),
                 index_refused("lsi1sk"), id="partiql-index-attribute-between-index-key-path"),
    pytest.param(*statement(f"SELECT * FROM {QT}.\"gsi1\" WHERE note IN [lsi1sk.leaf]"), index_refused("lsi1sk"),
                 id="partiql-index-attribute-in-index-key-path"),
    pytest.param(*statement(f"SELECT * FROM {QT}.\"gsi1\" WHERE begins_with(note, lsi1sk.leaf)"),
                 index_refused("lsi1sk"), id="partiql-index-attribute-begins-with-index-key-path"),
    pytest.param(*statement(f"SELECT * FROM {QT}.\"gsi1\" WHERE contains(note, lsi1sk.leaf)"),
                 index_refused("lsi1sk"), id="partiql-index-attribute-contains-index-key-path"),
    pytest.param(*statement(f"SELECT * FROM {QT} WHERE pk = 'key-paths' AND note BETWEEN sk.leaf AND 'z'"),
                 error(FILTER_KEY + "sk"), id="partiql-query-attribute-between-sort-key-path"),
    pytest.param(*statement(f"SELECT * FROM {QT} WHERE pk = 'key-paths' AND note IN [sk.leaf]"),
                 error(FILTER_KEY + "sk"), id="partiql-query-attribute-in-sort-key-path"),
    pytest.param(*statement(f"SELECT * FROM {QT} WHERE pk = 'key-paths' AND begins_with(note, sk.leaf)"),
                 error(FILTER_KEY + "sk"), id="partiql-query-attribute-begins-with-sort-key-path"),
    pytest.param(*statement(f"SELECT * FROM {QT} WHERE pk = 'key-paths' AND contains(note, sk.leaf)"),
                 error(FILTER_KEY + "sk"), id="partiql-query-attribute-contains-sort-key-path"),
    pytest.param(*statement(f"SELECT * FROM {QT}.\"gsi1\" WHERE lsi1sk = 'g' AND note IN [lsi1sk.leaf]"),
                 error(FILTER_KEY + "lsi1sk"), id="partiql-index-query-attribute-in-index-key-path"),
    # Under a NOT, or compared with false, each gets the refusal it gets
    # without it (measured 2026-12-19), and so does a key attribute after
    # the attribute in a read by key.
    pytest.param(*statement(f"SELECT * FROM {QT}.\"gsi1\" WHERE NOT note = lsi1sk.leaf"), index_refused("lsi1sk"),
                 id="partiql-index-not-attribute-equal-to-index-key-path"),
    pytest.param(*statement(f"SELECT * FROM {QT}.\"gsi1\" WHERE NOT note IN [lsi1sk.leaf]"), index_refused("lsi1sk"),
                 id="partiql-index-not-attribute-in-index-key-path"),
    pytest.param(*statement(f"SELECT * FROM {QT}.\"gsi1\" WHERE NOT begins_with(note, lsi1sk.leaf)"),
                 index_refused("lsi1sk"), id="partiql-index-not-attribute-begins-with-index-key-path"),
    pytest.param(*statement(f"SELECT * FROM {QT}.\"gsi1\" WHERE NOT contains(note, lsi1sk.leaf)"),
                 index_refused("lsi1sk"), id="partiql-index-not-attribute-contains-index-key-path"),
    pytest.param(*statement(f"SELECT * FROM {QT}.\"gsi1\" WHERE NOT note BETWEEN lsi1sk.leaf AND 'z'"),
                 index_refused("lsi1sk"), id="partiql-index-not-attribute-between-index-key-path"),
    pytest.param(*statement(f"SELECT * FROM {QT}.\"gsi1\" WHERE note = 'a' OR NOT note = lsi1sk.leaf"),
                 index_refused("lsi1sk"), id="partiql-index-or-not-attribute-equal-to-index-key-path"),
    pytest.param(*statement(f"SELECT * FROM {QT}.\"lsi1\" WHERE NOT note = lsi1sk.leaf"), index_refused("lsi1sk"),
                 id="partiql-local-index-not-attribute-equal-to-index-key-path"),
    pytest.param(*statement(f"SELECT * FROM {QT}.\"gsi2\" WHERE NOT note = lsi1sk.leaf"), index_refused("lsi1sk"),
                 id="partiql-index-not-attribute-equal-to-index-partition-key-path"),
    pytest.param(*statement(f"SELECT * FROM {QT}.\"gsi2\" WHERE NOT note = lsi2sk.leaf"), index_refused("lsi2sk"),
                 id="partiql-index-not-attribute-equal-to-index-sort-key-path"),
    pytest.param(*statement(f"SELECT * FROM {QT}.\"z-gsi\" WHERE NOT note = gz.leaf"), index_refused("gz"),
                 id="partiql-other-index-not-attribute-equal-to-index-key-path"),
    pytest.param(*statement(f"SELECT * FROM {QT}.\"gsi1\" WHERE NOT lsi1sk.leaf = note"), error(PARTIQL_KEY + "lsi1sk"),
                 id="partiql-index-not-key-path-equal-to-attribute"),
    pytest.param(*statement(f"SELECT * FROM {QT}.\"gsi1\" WHERE lsi1sk = 'g' AND NOT note = lsi1sk.leaf"),
                 error(FILTER_KEY + "lsi1sk"), id="partiql-index-query-not-attribute-equal-to-index-key-path"),
    pytest.param(*statement(f"SELECT * FROM {QT}.\"lsi1\" WHERE pk = 'key-paths' AND NOT note = lsi1sk.leaf"),
                 error(FILTER_KEY + "lsi1sk"), id="partiql-local-index-query-not-attribute-equal-to-index-key-path"),
    pytest.param(*statement(f"SELECT * FROM {QT} WHERE NOT note = sk.leaf"), refused("sk"),
                 id="partiql-not-attribute-equal-to-sort-key-path"),
    pytest.param(*statement(f"SELECT * FROM {QT} WHERE NOT note <> sk.leaf"), refused("sk"),
                 id="partiql-not-attribute-other-than-sort-key-path"),
    pytest.param(*statement(f"SELECT * FROM {QT} WHERE NOT NOT note = sk.leaf"), refused("sk"),
                 id="partiql-not-not-attribute-equal-to-sort-key-path"),
    pytest.param(*statement(f"SELECT * FROM {QT} WHERE NOT note < sk.leaf"), refused("sk"),
                 id="partiql-not-attribute-below-sort-key-path"),
    pytest.param(*statement(f"SELECT * FROM {QT} WHERE NOT note >= sk.leaf"), refused("sk"),
                 id="partiql-not-attribute-from-sort-key-path"),
    pytest.param(*statement(f"SELECT * FROM {QT} WHERE NOT note BETWEEN sk.leaf AND 'z'"), refused("sk"),
                 id="partiql-not-attribute-between-sort-key-path"),
    pytest.param(*statement(f"SELECT * FROM {QT} WHERE NOT note IN [sk.leaf]"), refused("sk"),
                 id="partiql-not-attribute-in-sort-key-path"),
    pytest.param(*statement(f"SELECT * FROM {QT} WHERE NOT begins_with(note, sk.leaf)"), refused("sk"),
                 id="partiql-not-attribute-begins-with-sort-key-path"),
    pytest.param(*statement(f"SELECT * FROM {QT} WHERE NOT contains(note, sk.leaf)"), refused("sk"),
                 id="partiql-not-attribute-contains-sort-key-path"),
    pytest.param(*statement(f"SELECT * FROM {QT} WHERE (note = sk.leaf) = false"), refused("sk"),
                 id="partiql-attribute-equal-to-sort-key-path-is-false"),
    pytest.param(*statement(f"SELECT * FROM {QT} WHERE note = 'a' OR NOT note = sk.leaf"), refused("sk"),
                 id="partiql-or-not-attribute-equal-to-sort-key-path"),
    pytest.param(*statement(f"SELECT * FROM {QT} WHERE NOT note = pk.leaf"), refused("pk"),
                 id="partiql-not-attribute-equal-to-partition-key-path"),
    pytest.param(*statement(f"SELECT * FROM {QT} WHERE NOT sk.leaf = note"), error(PARTIQL_KEY + "sk"),
                 id="partiql-not-sort-key-path-equal-to-attribute"),
    pytest.param(*statement(f"SELECT * FROM {QT} WHERE pk = 'key-paths' AND NOT note = sk.leaf"),
                 error(FILTER_KEY + "sk"), id="partiql-query-not-attribute-equal-to-sort-key-path"),
    pytest.param(*statement(f"SELECT * FROM {QT} WHERE pk = 'key-paths' AND NOT note = sk"), error(FILTER_KEY + "sk"),
                 id="partiql-query-not-attribute-equal-to-sort-key"),
    pytest.param(*statement(f"SELECT * FROM {QT} WHERE pk = 'key-paths' AND NOT note IN [sk]"),
                 error(FILTER_KEY + "sk"), id="partiql-query-not-attribute-in-sort-key"),
    pytest.param(*statement(f"SELECT * FROM {QT} WHERE pk = 'key-paths' AND NOT contains(note, sk)"),
                 error(FILTER_KEY + "sk"), id="partiql-query-not-attribute-contains-sort-key"),
    pytest.param(*statement(f"SELECT * FROM {QT} WHERE pk = 'key-paths' AND (note = 'a' OR NOT note = sk)"),
                 error(FILTER_KEY + "sk"), id="partiql-query-or-not-attribute-equal-to-sort-key"),
    pytest.param(*statement(f"SELECT * FROM {QT}.\"gsi1\" WHERE lsi1sk = 'g' AND NOT note = lsi1sk"),
                 error(FILTER_KEY + "lsi1sk"), id="partiql-index-query-not-attribute-equal-to-index-key"),
    # In a read by key, an OR that holds a NOT over a comparison or function
    # of a key attribute gets the filter refusal of the key, also beside a
    # key or a path into a key after another attribute, in either order
    # (measured 2026-12-20).
    pytest.param(*statement(f"SELECT * FROM {QT} WHERE pk = 'key-paths' "
                            "AND (NOT note = sk.leaf OR NOT begins_with(sk, 'x'))"),
                 error(FILTER_KEY + "sk"), id="partiql-query-or-not-attribute-equal-to-sort-key-path-not-begins-with"),
    pytest.param(*statement(f"SELECT * FROM {QT} WHERE pk = 'key-paths' "
                            "AND (NOT begins_with(sk, 'x') OR NOT note = sk.leaf)"),
                 error(FILTER_KEY + "sk"), id="partiql-query-or-not-begins-with-not-attribute-equal-to-sort-key-path"),
    pytest.param(*statement(f"SELECT * FROM {QT} WHERE pk = 'key-paths' AND (NOT note = sk.leaf OR NOT sk = 'x')"),
                 error(FILTER_KEY + "sk"), id="partiql-query-or-not-attribute-equal-to-sort-key-path-not-sort-key"),
    pytest.param(*statement(f"SELECT * FROM {QT} WHERE pk = 'key-paths' AND (NOT sk = 'x' OR NOT note = sk.leaf)"),
                 error(FILTER_KEY + "sk"), id="partiql-query-or-not-sort-key-not-attribute-equal-to-sort-key-path"),
    pytest.param(*statement(f"SELECT * FROM {QT}.\"gsi1\" WHERE lsi1sk = 'g' "
                            "AND (NOT note = lsi1sk.leaf OR NOT begins_with(lsi1sk, 'x'))"),
                 error(FILTER_KEY + "lsi1sk"),
                 id="partiql-index-query-or-not-attribute-equal-to-index-key-path-not-begins-with"),
    pytest.param(*statement(f"SELECT * FROM {QT}.\"gsi1\" WHERE lsi1sk = 'g' "
                            "AND (NOT begins_with(lsi1sk, 'x') OR NOT note = lsi1sk.leaf)"),
                 error(FILTER_KEY + "lsi1sk"),
                 id="partiql-index-query-or-not-begins-with-not-attribute-equal-to-index-key-path"),
    pytest.param(*statement(f"SELECT * FROM {QT}.\"lsi1\" WHERE pk = 'key-paths' "
                            "AND (NOT note = lsi1sk.leaf OR NOT begins_with(lsi1sk, 'x'))"),
                 error(FILTER_KEY + "lsi1sk"),
                 id="partiql-local-index-query-or-not-attribute-equal-to-index-key-path-not-begins-with"),
    pytest.param(*statement(f"SELECT * FROM {QT} WHERE pk = 'key-paths' "
                            "AND (note = sk.leaf OR NOT begins_with(sk, 'x'))"),
                 error(FILTER_KEY + "sk"), id="partiql-query-or-attribute-equal-to-sort-key-path-not-begins-with"),
    pytest.param(*statement(f"SELECT * FROM {QT} WHERE pk = 'key-paths' "
                            "AND (NOT begins_with(sk, 'x') OR note = sk.leaf)"),
                 error(FILTER_KEY + "sk"), id="partiql-query-or-not-begins-with-attribute-equal-to-sort-key-path"),
    pytest.param(*statement(f"SELECT * FROM {QT} WHERE pk = 'key-paths' AND (NOT note = sk OR NOT begins_with(sk, 'x'))"),
                 error(FILTER_KEY + "sk"), id="partiql-query-or-not-attribute-equal-to-sort-key-not-begins-with"),
    pytest.param(*statement(f"SELECT * FROM {QT} WHERE pk = 'key-paths' AND (NOT begins_with(sk, 'x') OR NOT note = sk)"),
                 error(FILTER_KEY + "sk"), id="partiql-query-or-not-begins-with-not-attribute-equal-to-sort-key"),
    pytest.param(*statement(f"SELECT * FROM {QT} WHERE pk = 'key-paths' AND (NOT sk = 'x' OR note = sk)"),
                 error(FILTER_KEY + "sk"), id="partiql-query-or-not-sort-key-attribute-equal-to-sort-key"),
    pytest.param(*statement(f"SELECT * FROM {QT} WHERE pk = 'key-paths' AND (note = sk OR NOT sk = 'x')"),
                 error(FILTER_KEY + "sk"), id="partiql-query-or-attribute-equal-to-sort-key-not-sort-key"),
    pytest.param(*statement(f"SELECT * FROM {QT} WHERE pk = 'key-paths' AND (NOT begins_with(sk, 'x') OR note = 'a')"),
                 error(FILTER_KEY + "sk"), id="partiql-query-or-not-begins-with-attribute-equal-to-value"),
    pytest.param(*statement(f"SELECT * FROM {QT} WHERE pk = 'key-paths' AND (note = 'a' OR NOT sk = 'x')"),
                 error(FILTER_KEY + "sk"), id="partiql-query-or-attribute-equal-to-value-not-sort-key"),
    # The other refusals of a WHERE with such a comparison: an ORDER BY term,
    # a scan, every disjunct refused, keys compared with paths into keys, and
    # a read of an index with a path into a key of the table.
    pytest.param(*statement(f"SELECT * FROM {QT} WHERE note = sk.leaf ORDER BY note"),
                 error("Attribute note in ORDER BY clause must be part of the primary key"),
                 id="partiql-order-order-by-term-then-attribute-equal-to-key-path"),
    pytest.param(*statement(f"SELECT * FROM {QT} WHERE pk = 'key-paths' AND sk <> 'a' AND note = sk.leaf"),
                 refused("sk"), id="partiql-scan-attribute-equal-to-sort-key-path"),
    pytest.param(*statement(f"SELECT * FROM {QT} WHERE pk = 'key-paths' AND sk <> b "
                            "AND (note = sk.leaf OR NOT (sk = c AND n = 1))"),
                 refused("sk"), id="partiql-scan-or-attribute-equal-to-sort-key-path"),
    pytest.param(*statement(f"SELECT * FROM {QT} WHERE pk IN ['key-paths', 'b'] AND note = sk.leaf"),
                 error(FILTER_KEY + "sk"), id="partiql-disjuncts-attribute-equal-to-sort-key-path"),
    pytest.param(*statement(f"SELECT * FROM {QT} WHERE sk = pk.x AND pk = sk.y"), refused("sk"),
                 id="partiql-keys-compared-with-key-paths"),
    pytest.param(*statement(f"SELECT * FROM {QT}.\"gsi1\" WHERE sk.x = lsi1sk.leaf"), refused("sk"),
                 id="partiql-index-table-key-path-equal-to-index-key-path"),
    pytest.param(*statement(f"SELECT * FROM {QT}.\"gsi1\" WHERE lsi1sk = 'g' AND sk.x = lsi1sk.leaf"),
                 error(FILTER_KEY + "lsi1sk"), id="partiql-index-query-table-key-path-equal-to-index-key-path"),
    pytest.param(*statement(f"SELECT * FROM {QT}.\"gsi1\" WHERE lsi1sk = lsi1sk.leaf"), index_refused("lsi1sk"),
                 id="partiql-index-key-equal-to-its-own-path"),
    pytest.param(*statement(f"SELECT * FROM {QT}.\"lsi1\" WHERE pk = lsi1sk.leaf AND note = sk.x"), refused("sk"),
                 id="partiql-local-index-key-paths-table-key-first"),
    pytest.param(*statement(f"SELECT * FROM {QT}.\"gsi1\" WHERE lsi1sk = 'g' AND note = sk.leaf"), refused("sk"),
                 id="partiql-index-query-attribute-equal-to-table-key-path"),
    # A read by key of an index refuses a projection path before a WHERE path
    # into a key of the table.
    pytest.param(*statement(f"SELECT lsi2sk.leaf FROM {QT}.\"gsi1\" WHERE lsi1sk = 'g' AND sk.leaf = 'x'"),
                 index_refused("lsi2sk"), id="partiql-index-query-projection-then-where-sort-key"),
    pytest.param(*statement(f"SELECT gz.leaf FROM {QT}.\"gsi1\" WHERE lsi1sk = 'g' AND pk.leaf = 'x'"),
                 index_refused("gz"), id="partiql-index-query-projection-then-where-partition-key"),
    pytest.param(*statement(f"SELECT pk.leaf FROM {QT}.\"gsi1\" WHERE lsi1sk = 'g' AND sk.leaf = 'x'"),
                 refused("pk"), id="partiql-index-query-projection-table-key-then-where-sort-key"),
    pytest.param(*statement(f"SELECT lsi2sk.leaf FROM {QT}.\"lsi1\" WHERE pk = 'key-paths' AND sk.leaf = 'x'"),
                 index_refused("lsi2sk"), id="partiql-local-index-query-projection-then-where-sort-key"),
    pytest.param(*statement(f"SELECT gb.leaf FROM {QT}.\"gsi2\" WHERE lsi1sk = 'g' AND lsi2sk = 'h' AND sk.leaf = 'x'"),
                 index_refused("gb"), id="partiql-index-item-query-projection-then-where-sort-key"),
    pytest.param(*statement(f"SELECT lsi2sk.leaf FROM {QT}.\"gsi1\" WHERE lsi1sk = 'g' AND lsi1sk < sk.x"),
                 index_refused("lsi2sk"), id="partiql-index-query-projection-then-key-compared-with-path"),
    # A path into a key as the argument of a function.
    pytest.param(*statement(f"SELECT * FROM {QT} WHERE size(lsi1sk.leaf) > 1"), index_refused("lsi1sk"),
                 id="partiql-where-function-of-index-key-path"),
    # A disjunct held back for the filter refusal of a key gets it on the page
    # that visits it, after the page of the other disjunct, also when it holds
    # a path into a key.
    pytest.param(*statement(f"SELECT * FROM {QKO} WHERE (pk = 'key-paths' AND sk = pk.x) OR pk = 'b'"), HELD_BACK,
                 id="partiql-held-back-key-compared-with-table-key-path"),
    pytest.param(*statement(f"SELECT * FROM {QKO} WHERE (pk = 'key-paths' AND sk = lk.leaf) OR pk = 'b'"), HELD_BACK,
                 id="partiql-held-back-key-compared-with-index-key-path"),
    pytest.param(*statement(f"SELECT * FROM {QKO} WHERE (pk = 'key-paths' AND NOT (sk.q = 1 AND n = 1)) OR pk = 'b'"),
                 HELD_BACK, id="partiql-held-back-not-over-key-path"),
    pytest.param(*statement(f"SELECT * FROM {QKO} WHERE (pk = 'key-paths' AND sk = note) OR pk = 'b'"), HELD_BACK,
                 id="partiql-held-back-key-compared-with-attribute"),
    # A disjunct that is read keeps the check of its paths.
    pytest.param(*statement(f"SELECT * FROM {QKO} WHERE (pk = 'b' AND sk = note) "
                            "OR (pk = 'key-paths' AND note = lk.leaf)"),
                 index_refused("lk"), id="partiql-held-back-beside-read-index-key-path"),
]


def _fill(value, names: dict[str, str]):
    """`value` with each table placeholder of `names` replaced by its table
    name, and `ABSENT` by the name of a table that does not exist, in keys and
    inside strings."""
    if isinstance(value, dict):
        return {_fill(k, names): _fill(v, names) for k, v in value.items()}
    if isinstance(value, list):
        return [_fill(v, names) for v in value]
    if isinstance(value, str):
        value = value.replace(ABSENT, f"{names.get(T)}-absent")
        for placeholder, name in names.items():
            value = value.replace(placeholder, name)
    return value


def _keys(hash_key: str, range_key: str | None = None) -> list[dict]:
    out = [{"AttributeName": hash_key, "KeyType": "HASH"}]
    if range_key:
        out.append({"AttributeName": range_key, "KeyType": "RANGE"})
    return out


def _index(name: str, *key: str) -> dict:
    return {"IndexName": name, "KeySchema": _keys(*key), "Projection": {"ProjectionType": "ALL"}}


def _attributes(**types: str) -> list[dict]:
    return [{"AttributeName": a, "AttributeType": t} for a, t in types.items()]


@pytest.fixture(scope="module")
def plain_table(dynamodb_client):
    with scoped_table(dynamodb_client, attribute_definitions=_attributes(pk="S", sk="S"),
                      key_schema=_keys("pk", "sk")) as name:
        dynamodb_client.put_item(TableName=name, Item={**KEY, "note": ITEM["note"]})
        yield name


@pytest.fixture(scope="module")
def vector_table(dynamodb_client):
    with ExitStack() as stack:
        try:
            name = stack.enter_context(scoped_table(
                dynamodb_client,
                attribute_definitions=_attributes(pk="S", sk="S", aaa="S", Country="S", Price="N"),
                key_schema=_keys("pk", "sk"),
                GlobalSecondaryIndexes=[_index("zz-gsi", "aaa")],
                VectorIndexes=[{
                    "IndexName": "aa-vix", "Dimensions": 4, "DistanceFunction": "COSINE",
                    "VectorAttribute": {"AttributeName": "emb"},
                    "SearchSchema": [{"AttributeName": "Country", "SearchSchemaElementType": "HASH"},
                                     {"AttributeName": "Price", "SearchSchemaElementType": "INLINE_FILTER"}],
                    "Projection": {"ProjectionType": "ALL"},
                }],
            ))
        except ClientError as error:
            if error.response["Error"]["Message"] != INDEX_NOT_SUPPORTED or expect_vectors():
                raise
            pytest.skip("target backend does not support vector indexes")
        wait_active(name)
        dynamodb_client.put_item(TableName=name, Item=VECTOR_ITEM)
        yield name


@pytest.fixture(scope="module")
def keys_only_table(dynamodb_client):
    keys_only = {"Projection": {"ProjectionType": "KEYS_ONLY"}}
    with scoped_table(
        dynamodb_client,
        attribute_definitions=_attributes(**dict.fromkeys(("pk", "sk", "gk", "gs", "lk"), "S")),
        key_schema=_keys("pk", "sk"),
        LocalSecondaryIndexes=[{**_index("kli", "pk", "lk"), **keys_only}],
        GlobalSecondaryIndexes=[{**_index("kgi", "gk", "gs"), **keys_only}],
    ) as name:
        item = {**KEY, "gk": {"S": "g"}, "gs": {"S": "s"}, "lk": {"S": "l"}, "note": ITEM["note"]}
        for each in (item, B_ITEM):
            dynamodb_client.put_item(TableName=name, Item=each)
        yield name


@pytest.fixture(scope="module")
def table(dynamodb_client):
    with scoped_table(
        dynamodb_client,
        attribute_definitions=_attributes(**dict.fromkeys(("pk", "sk", "lsi1sk", "lsi2sk", "la", "gz", "gb"), "S")),
        key_schema=_keys("pk", "sk"),
        LocalSecondaryIndexes=[_index("lsi1", "pk", "lsi1sk"), _index("lsi2", "pk", "lsi2sk"),
                               _index("a-lsi", "pk", "la")],
        GlobalSecondaryIndexes=[_index("gsi1", "lsi1sk"), _index("gsi2", "lsi1sk", "lsi2sk"),
                                _index("z-gsi", "gz"), _index("b-gsi", "gb")],
    ) as name:
        dynamodb_client.put_item(TableName=name, Item=ITEM)
        yield name


@pytest.mark.parametrize("operation, request_shape, expected", ROWS)
def test_document_path_into_key_attribute(request, dynamodb_client, operation, request_shape, expected):
    text = repr(request_shape)
    names = {p: request.getfixturevalue(f) for p, f in TABLES.items() if p in text}
    request_shape = _fill(request_shape, names)
    expected = tuple(_fill(list(expected), names))
    # BatchGetItem reads its tables in hash map order, so each of its rows is
    # sent 20 times.
    for _ in range(20 if operation == "batch_get_item" else 1):
        _check(dynamodb_client, operation, request_shape, expected)


def _pages(dynamodb_client, request_shape: dict) -> list:
    """The Items of each page of a statement, up to three pages, and the
    error that ends them, in the form `error` gives."""
    pages, token = [], {}
    for _ in range(3):
        try:
            response = dynamodb_client.execute_statement(**request_shape, **token)
        except ClientError as raised:
            err = raised.response
            assert err["ResponseMetadata"]["HTTPStatusCode"] == 400
            return [*pages, ("error", err["Error"]["Code"], err["Error"]["Message"])]
        pages.append(response["Items"])
        if "NextToken" not in response:
            break
        token = {"NextToken": response["NextToken"]}
    return pages


def _check(dynamodb_client, operation: str, request_shape: dict, expected: tuple) -> None:
    kind = expected[0]
    if operation == "search_vectors":
        response = signed_post("SearchVectors", request_shape)
        assert (kind, response.status_code) == ("ok", 200), response.text
        return
    if kind == "ok":
        response = getattr(dynamodb_client, operation)(**request_shape)
        assert {k: response.get(k) for k in expected[1]} == expected[1]
        return
    if kind == "pages":
        assert _pages(dynamodb_client, request_shape) == expected[1]
        return
    if kind == "other":
        try:
            getattr(dynamodb_client, operation)(**request_shape)
        except ClientError as raised:
            assert raised.response["Error"]["Message"] != expected[1]
        return
    with pytest.raises(ClientError) as raised:
        getattr(dynamodb_client, operation)(**request_shape)
    err = raised.value.response
    assert err["ResponseMetadata"]["HTTPStatusCode"] == 400
    if kind == "error":
        assert (err["Error"]["Code"], err["Error"]["Message"]) == expected[1:]
        return
    codes = ", ".join(r["Code"] for r in expected[1])
    assert (err["Error"]["Code"], err["Error"]["Message"]) == (
        "TransactionCanceledException",
        f"Transaction cancelled, please refer cancellation reasons for specific reasons [{codes}]",
    )
    assert err["CancellationReasons"] == expected[1]
