# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""A document path into a key attribute: a map member or a list element of a
key in a projection, a filter, a condition or an update.

The table has ``pk`` (S) HASH and ``sk`` (S) RANGE, the local secondary
indexes ``lsi1`` (sort key ``lsi1sk``), ``lsi2`` (``lsi2sk``) and ``a-lsi``
(``la``), and the global secondary indexes ``gsi1`` (``lsi1sk``), ``gsi2``
(``lsi1sk``, ``lsi2sk``), ``z-gsi`` (``gz``) and ``b-gsi`` (``gb``). It holds
one item, ``pk`` ``key-paths``, ``sk`` ``1``, ``lsi1sk`` ``g``, ``lsi2sk``
``h`` and the map ``note`` ``{leaf: n}``.

Every answer in ROWS was measured against Amazon DynamoDB on 2026-12-12 in
us-east-1, each request twice with the same answer both times. DynamoDB
refuses a path into a key of the table, or of the index a read goes through,
in a projection or a filter, and a path into a key of the table or of any of
its indexes in a condition or an update, naming the key. In a condition or an
update the table's key is named first, then the key of each index in index
name order; a projection or a filter names the first such path. A filter path
into a key of the table or index a Query reads is refused with another
message and is not covered here. The rows that put another fault in the same
request show which one is reported.

Dual-target against Amazon DynamoDB and extenddb.
"""

from __future__ import annotations

import pytest
from botocore.exceptions import ClientError

from conftest import scoped_table

SCALAR = (
    "Key attributes must be scalars; list random access '[]' and map lookup '.' "
    "are not allowed: Key: "
)
MISMATCH = "The provided key element does not match the schema"
TYPE_MISMATCH = (
    "One or more parameter values were invalid: Type mismatch for Index Key "
    "lsi1sk Expected: S Actual: N IndexName: gsi1"
)

T = "{table}"
ABSENT = "{absent}"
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
NOT_FOUND = ("error", "ResourceNotFoundException", "Requested resource not found")


def refused(key: str) -> tuple:
    return ("error", "ValidationException", SCALAR + key)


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


def put(condition: str, item: dict = KEY, values: dict | None = None) -> tuple:
    request = {"TableName": T, "Item": item, "ConditionExpression": condition}
    if values:
        request["ExpressionAttributeValues"] = values
    return ("put_item", request)


def update(expression: str, condition: str | None = None, values: dict | None = V, key: dict = KEY,
           names: dict | None = None) -> tuple:
    request = {"TableName": T, "Key": key, "UpdateExpression": expression}
    if condition:
        request["ConditionExpression"] = condition
    if values:
        request["ExpressionAttributeValues"] = values
    if names:
        request["ExpressionAttributeNames"] = names
    return ("update_item", request)


def delete(condition: str, key: dict = KEY) -> tuple:
    return ("delete_item", {"TableName": T, "Key": key, "ConditionExpression": condition,
                            "ExpressionAttributeValues": V})


def transact_get(*gets: dict) -> tuple:
    return ("transact_get_items", {"TransactItems": [{"Get": {"TableName": T, **g}} for g in gets]})


def transact_write(*members: tuple) -> tuple:
    return ("transact_write_items", {"TransactItems": [{kind: {"TableName": T, **m}} for kind, m in members]})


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
    pytest.param(*update("SET lsi1sk.leaf = :v, note = pk.leaf"), refused("pk"), id="update-table-key-first"),
    pytest.param(*update("SET lsi2sk.leaf = :v, lsi1sk.leaf = :v"), refused("lsi1sk"), id="update-index-name-order"),
    pytest.param(*update("SET lsi1sk.leaf = :v", "sk[0] = :v"), refused("sk"), id="update-condition-first"),
    pytest.param(*update("SET note = lsi1sk.leaf", "lsi2sk.leaf = :v"), refused("lsi2sk"),
                 id="update-condition-index-key-first"),
    pytest.param(*update("SET note = pk.leaf", "lsi1sk.leaf = :v"), refused("lsi1sk"),
                 id="update-condition-before-update-table-key"),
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
    pytest.param(*update("SET pk.leaf = :v", "sk[0] = :v"), error(
        "One or more parameter values were invalid: Cannot update attribute pk. This attribute is part of the key"),
        id="order-update-key-attribute-first"),
    pytest.param(*update("SET lsi1sk = :n", "sk[0] = :v", values={**V, **N}), error(TYPE_MISMATCH),
                 id="order-update-index-key-type-first"),
    pytest.param(*update("SET lsi1sk.leaf = :v", "attribute_exists(#missing)"), error(
        "1 validation error detected: Invalid ConditionExpression: An expression attribute name used in the "
        "document path is not defined; attribute name: #missing"), id="order-update-undefined-name"),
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
    pytest.param(*update("SET pk.leaf = :v"), error(
        "One or more parameter values were invalid: Cannot update attribute pk. This attribute is part of the key"),
        id="table-key-update"),
]


def _fill(value, table: str):
    """`value` with every `T` replaced by the table name and every `ABSENT` by
    the name of a table that does not exist, keys included."""
    if isinstance(value, dict):
        return {_fill(k, table): _fill(v, table) for k, v in value.items()}
    if isinstance(value, list):
        return [_fill(v, table) for v in value]
    if isinstance(value, str):
        return {T: table, ABSENT: f"{table}-absent"}.get(value, value)
    return value


@pytest.fixture(scope="module")
def table(dynamodb_client):
    def keys(hash_key: str, range_key: str | None = None) -> list[dict]:
        out = [{"AttributeName": hash_key, "KeyType": "HASH"}]
        if range_key:
            out.append({"AttributeName": range_key, "KeyType": "RANGE"})
        return out

    def index(name: str, *key: str) -> dict:
        return {"IndexName": name, "KeySchema": keys(*key), "Projection": {"ProjectionType": "ALL"}}

    with scoped_table(
        dynamodb_client,
        attribute_definitions=[
            {"AttributeName": a, "AttributeType": "S"}
            for a in ("pk", "sk", "lsi1sk", "lsi2sk", "la", "gz", "gb")
        ],
        key_schema=keys("pk", "sk"),
        LocalSecondaryIndexes=[index("lsi1", "pk", "lsi1sk"), index("lsi2", "pk", "lsi2sk"),
                               index("a-lsi", "pk", "la")],
        GlobalSecondaryIndexes=[index("gsi1", "lsi1sk"), index("gsi2", "lsi1sk", "lsi2sk"),
                                index("z-gsi", "gz"), index("b-gsi", "gb")],
    ) as name:
        dynamodb_client.put_item(TableName=name, Item=ITEM)
        yield name


@pytest.mark.parametrize("operation, request_shape, expected", ROWS)
def test_document_path_into_key_attribute(dynamodb_client, table, operation, request_shape, expected):
    kind = expected[0]
    if kind == "ok":
        response = getattr(dynamodb_client, operation)(**_fill(request_shape, table))
        assert {k: response.get(k) for k in expected[1]} == expected[1]
        return
    with pytest.raises(ClientError) as raised:
        getattr(dynamodb_client, operation)(**_fill(request_shape, table))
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
