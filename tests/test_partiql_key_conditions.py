# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""Dual-target wire tests for the key conditions of a PartiQL WHERE clause.

The service reads a WHERE clause as an OR of disjuncts (an OR with a key
attribute on either side, and an IN on a key attribute, split it; AND
distributes over the split) and takes the disjuncts in order. A disjunct
reads by key when it holds one distinct equality of the partition key with a
value and no other predicate on the partition key, and on the sort key either
nothing or one distinct key condition and nothing else. The first disjunct
that is a scan ends the reading. What follows from that, pinned here:

  * a key value of the wrong type is refused only inside a disjunct read by
    key before the first scan, the sort key value before the partition key
    value, and before the overlap refusal;
  * a value on the left is the mirrored comparison, on every operation;
  * an UPDATE or DELETE naming a key attribute with two values is refused,
    and an EXISTS check doing so fails; a failed EXISTS check returns no
    item for ALL_OLD;
  * a begins_with key condition takes a prefix of the sort key's type;
  * the filter of a read by key may not compare a key attribute with another
    path or read a path into one (refused at once, ahead of the key type and
    overlap refusals, beside other disjuncts and when another makes a scan),
    and a NOT over an AND or an OR stays in that filter, as does an OR that
    tests a key attribute only under a NOT, while an IN with a path in its
    list makes a scan;
  * a path into a key attribute is refused wherever it is in the WHERE of a
    table read, in a scan too;
  * a key attribute compared with another attribute by an operator that
    would make no key condition with a value (`pk < a`, `sk <> a`) makes a
    scan, and a key attribute after another attribute (`a = sk`) stays in the
    filter without splitting an OR, unless the OR also holds another
    predicate on a key attribute outside a NOT, such as `pk < a` (measured
    2026-12-12);
  * the filter refusal names one key for the whole filter, whatever the
    term order: the sort key on a table or a local index, the partition key
    on a global index (measured 2026-12-13);
  * a read of one disjunct has its key value sizes checked, and a batch
    member whose key value is too long names its table;
  * a projected call through a missing index is refused before the index is
    looked up.

Dual-target: EXTENDDB_TEST_ENDPOINT selects an extenddb server; unset, the
tests run against the live service with the default credential chain. The
assertions are identical on both. Every expected value was measured on the
service (2026-11-02; the rows of an OR that tests a key attribute only under
a NOT from 2026-11-12 to 2026-11-19 and on 2026-12-20).
"""

from __future__ import annotations

import os
import time
import uuid

import pytest
from botocore.exceptions import ClientError

import partiql_gsi_table as gsi
from conftest import scoped_table

KEY_TYPE = "Key attribute's data type should match its data type in table's schema: Key {}"
OVERLAP = "Overlapping conditions with range keys are not supported in where clause"
FILTER_KEY = (
    "Filter Expression can only contain non-primary key attributes: Primary key attribute: {}"
)
SCALAR_KEY = (
    "Key attributes must be scalars; list random access '[]' and map lookup '.' are not "
    "allowed: Key {}"
)
MULTIPLE = (
    "Multiple conditions on same key {}. Only single item Update/Insert/Delete are supported"
)
HASH_SIZE = (
    "One or more parameter values were invalid: Size of hashkey has exceeded the maximum "
    "size limit of2048 bytes"
)
RANGE_SIZE = (
    "One or more parameter values were invalid: Aggregated size of all range keys has "
    "exceeded the size limit of 1024 bytes"
)
BEGINS_WITH_TYPE = (
    "Incorrect operand type for operator or function; operator or function: begins_with, "
    "operand type: {}"
)
BEGINS_WITH_NUMBER = BEGINS_WITH_TYPE.format("N")
SIZE_OPERANDS = (
    "Incorrect number of operands for operator or function; operator or function: size, "
    "number of operands: 2"
)
ATTRIBUTE_TYPE_NUMBER = (
    "Incorrect operand type for operator or function; operator or function: attribute_type, "
    "operand type: N"
)
TYPE_NAME_Q = (
    "Invalid attribute type name found; type: Q, valid types: {N,BS,L,B,NULL,M,S,SS,NS,BOOL}"
)
SIZE_OF_NUMBER = (
    "Incorrect operand type for operator or function; operator or function: size, "
    "operand type: N"
)
CANCELLED = "Transaction cancelled, please refer cancellation reasons for specific reasons"
TABLE_KEY_PATH = (
    "Key attributes must be scalars; list random access '[]' and map lookup '.' are not "
    "allowed: Key: {}"
)
# ExtendDB refuses an OR compared with true or false that reads a path into
# a key with the refusal of the path, or serves it, where the service names
# the key in the filter (#2169).
OR_COMPARED_WITH_BOOL = pytest.mark.xfail(
    bool(os.environ.get("EXTENDDB_TEST_ENDPOINT", "").strip()),
    reason="#2169: the refusal of a path into sk, or the items, not the filter refusal",
    raises=(AssertionError, pytest.fail.Exception),
    strict=True,
)
# ExtendDB serves an OR that holds an OR or an AND compared with true, with
# sk under a NOT or after another attribute in that inner condition. The
# service names sk in the filter. ExtendDB takes the comparison with true as
# one condition of the outer OR, and reads it as a predicate on the key
# (#2169).
TRUE_COMPARISON_IN_AN_OR = pytest.mark.xfail(
    bool(os.environ.get("EXTENDDB_TEST_ENDPOINT", "").strip()),
    reason="#2169: an OR or AND compared with true in an OR: the items, not the filter refusal",
    raises=pytest.fail.Exception,
    strict=True,
)
KEY_SCHEMA_MISMATCH = {
    "Code": "ValidationError",
    "Message": "The provided key element does not match the schema",
}


def _keyed_table(client, sort_type: str):
    return scoped_table(
        client,
        attribute_definitions=[
            {"AttributeName": "pk", "AttributeType": "S"},
            {"AttributeName": "sk", "AttributeType": sort_type},
        ],
        key_schema=[
            {"AttributeName": "pk", "KeyType": "HASH"},
            {"AttributeName": "sk", "KeyType": "RANGE"},
        ],
    )


@pytest.fixture(scope="module")
def htable(dynamodb_client):
    """A table keyed on a string pk, holding the items pk = 'a' and pk =
    'h'."""
    with scoped_table(dynamodb_client) as name:
        dynamodb_client.put_item(TableName=name, Item={"pk": {"S": "a"}, "a": {"N": "1"}})
        dynamodb_client.put_item(TableName=name, Item={"pk": {"S": "h"}, "b": {"S": "a"}})
        yield name


@pytest.fixture(scope="module")
def ctable(dynamodb_client):
    """A table keyed on string pk and sk, holding the item a/x."""
    with _keyed_table(dynamodb_client, "S") as name:
        dynamodb_client.put_item(
            TableName=name,
            Item={"pk": {"S": "a"}, "sk": {"S": "x"}, "a": {"S": "x"}},
        )
        yield name


@pytest.fixture(scope="module")
def ntable(dynamodb_client):
    """A table keyed on a string pk and a number sk, holding the item a/1."""
    with _keyed_table(dynamodb_client, "N") as name:
        dynamodb_client.put_item(TableName=name, Item={"pk": {"S": "a"}, "sk": {"N": "1"}})
        yield name


@pytest.fixture(scope="module")
def btable(dynamodb_client):
    """A table keyed on a string pk and a binary sk, holding the item a/x."""
    with _keyed_table(dynamodb_client, "B") as name:
        dynamodb_client.put_item(TableName=name, Item={"pk": {"S": "a"}, "sk": {"B": b"x"}})
        yield name


@pytest.fixture(scope="module")
def pqtable(dynamodb_client):
    """A table keyed on string pk and sk, holding p/r1, p/r2, p/r3 and q/r1,
    some with copies of key values in samepk and samesk."""
    items = [
        {"pk": "p", "sk": "r1", "a": "x", "b": "x", "samepk": "p", "samesk": "r1"},
        {"pk": "p", "sk": "r2", "a": "x", "b": "y", "samepk": "q", "samesk": "r1"},
        {"pk": "p", "sk": "r3", "a": "x"},
        {"pk": "q", "sk": "r1", "b": "x", "samepk": "q", "samesk": "r1"},
    ]
    with _keyed_table(dynamodb_client, "S") as name:
        for item in items:
            dynamodb_client.put_item(
                TableName=name, Item={k: {"S": v} for k, v in item.items()}
            )
        yield name


def _index_holds(client, table, index, count):
    """Wait, at most 60 s, for the index to hold `count` items."""
    for _ in range(120):
        if len(client.scan(TableName=table, IndexName=index)["Items"]) >= count:
            return
        time.sleep(0.5)
    raise AssertionError(f"index {index} of {table} holds fewer than {count} items")


@pytest.fixture(scope="module")
def gtable(dynamodb_client):
    """A table with an index keyed on a number g and a string gs, holding
    p1 (g 1, gs x, b 0, c x)."""
    with scoped_table(
        dynamodb_client,
        attribute_definitions=[
            {"AttributeName": "pk", "AttributeType": "S"},
            {"AttributeName": "g", "AttributeType": "N"},
            {"AttributeName": "gs", "AttributeType": "S"},
        ],
        GlobalSecondaryIndexes=[
            {
                "IndexName": "gix",
                "KeySchema": [
                    {"AttributeName": "g", "KeyType": "HASH"},
                    {"AttributeName": "gs", "KeyType": "RANGE"},
                ],
                "Projection": {"ProjectionType": "ALL"},
            }
        ],
    ) as name:
        dynamodb_client.put_item(
            TableName=name,
            Item={
                "pk": {"S": "p1"},
                "g": {"N": "1"},
                "gs": {"S": "x"},
                "b": {"N": "0"},
                "c": {"S": "x"},
            },
        )
        _index_holds(dynamodb_client, name, "gix", 1)
        yield name


@pytest.fixture(scope="module")
def ixtable(dynamodb_client):
    """A table keyed on string pk and sk, with a global index gix on gk and gs,
    a global index pgix on pk and gs and a local index lix on pk and lsk,
    holding p/r1, p/r2, p/r3 and q/r1."""
    names = ("pk", "sk", "gk", "gs", "lsk")
    items = [
        {"pk": "p", "sk": "r1", "gk": "g", "gs": "s1", "lsk": "l1", "samepk": "p",
         "samesk": "r1", "samegk": "g", "samegs": "s1", "samelsk": "l1", "a": "x", "b": "x"},
        {"pk": "p", "sk": "r2", "gk": "g", "gs": "s2", "lsk": "l2", "samepk": "q",
         "samesk": "r1", "samegk": "h", "samegs": "s1", "samelsk": "l1", "a": "x", "b": "y"},
        {"pk": "p", "sk": "r3", "gk": "g", "gs": "s3", "lsk": "l3", "a": "x"},
        {"pk": "q", "sk": "r1", "gk": "h", "gs": "s1", "lsk": "l1", "samepk": "q",
         "samesk": "r1", "samegk": "h", "samegs": "s1", "samelsk": "l1", "b": "x"},
    ]

    def keys(partition, sort):
        return [
            {"AttributeName": partition, "KeyType": "HASH"},
            {"AttributeName": sort, "KeyType": "RANGE"},
        ]

    with scoped_table(
        dynamodb_client,
        attribute_definitions=[{"AttributeName": n, "AttributeType": "S"} for n in names],
        key_schema=keys("pk", "sk"),
        GlobalSecondaryIndexes=[
            {"IndexName": "gix", "KeySchema": keys("gk", "gs"),
             "Projection": {"ProjectionType": "ALL"}},
            {"IndexName": "pgix", "KeySchema": keys("pk", "gs"),
             "Projection": {"ProjectionType": "ALL"}},
        ],
        LocalSecondaryIndexes=[
            {"IndexName": "lix", "KeySchema": keys("pk", "lsk"),
             "Projection": {"ProjectionType": "ALL"}}
        ],
    ) as name:
        for item in items:
            dynamodb_client.put_item(
                TableName=name, Item={k: {"S": v} for k, v in item.items()}
            )
        _index_holds(dynamodb_client, name, "gix", len(items))
        yield name


@pytest.fixture(scope="module")
def idtable(dynamodb_client):
    """A table keyed on string id and ts, holding i/t1, i/t2 and j/t1."""
    items = [
        {"id": "i", "ts": "t1", "sameid": "i", "samets": "t1", "a": "x", "b": "x"},
        {"id": "i", "ts": "t2", "sameid": "j", "samets": "t1", "a": "x", "b": "y"},
        {"id": "j", "ts": "t1", "sameid": "j", "samets": "t1", "b": "x"},
    ]
    with scoped_table(
        dynamodb_client,
        attribute_definitions=[
            {"AttributeName": "id", "AttributeType": "S"},
            {"AttributeName": "ts", "AttributeType": "S"},
        ],
        key_schema=[
            {"AttributeName": "id", "KeyType": "HASH"},
            {"AttributeName": "ts", "KeyType": "RANGE"},
        ],
    ) as name:
        for item in items:
            dynamodb_client.put_item(
                TableName=name, Item={k: {"S": v} for k, v in item.items()}
            )
        yield name


def _message(client, statement, **kwargs):
    with pytest.raises(ClientError) as e:
        client.execute_statement(Statement=statement, **kwargs)
    err = e.value.response["Error"]
    assert err["Code"] == "ValidationException", err
    return err["Message"]


def _items(client, statement, **kwargs):
    return client.execute_statement(Statement=statement, **kwargs)["Items"]


def _sort_keys(client, table, condition):
    items = _items(client, f'SELECT * FROM "{table}" WHERE {condition}')
    return sorted(i["sk"]["S"] for i in items)


def _target(request, table):
    """The quoted name of a fixture's table, or of its index for
    `<fixture>.<index>`."""
    fixture, _, index = table.partition(".")
    name = f'"{request.getfixturevalue(fixture)}"'
    return f'{name}."{index}"' if index else name


def _batch_entries(client, statement):
    return client.batch_execute_statement(Statements=[{"Statement": statement}])["Responses"]


# ---- which disjuncts have their key values checked ---------------------------


@pytest.mark.parametrize(
    ("condition", "rows"),
    [
        ("sk = 1", []),
        ("sk = 1 AND a = 1", []),
        ("sk IN [1, 2]", []),
        ("sk > 1", []),
        ("sk BETWEEN 1 AND 2", []),
        ("1 = sk", []),
        ("pk = 'a' OR sk = 1", ["x"]),
        ("sk = 1 OR pk = 1", []),
        ("a = 1 OR pk = 1", []),
        ("pk = 'a' OR a = 1 OR pk = 1", ["x"]),
        ("pk = 'a' AND sk = 'x' OR sk = 1", ["x"]),
        ("pk = 'a' AND a = 1 OR sk = 1", []),
        ("pk = 'a' AND (pk = 1 OR a = 1)", []),
        ("pk = 'a' AND sk = 1 AND pk = 1", []),
        ("pk = 1 AND pk = 'a' AND sk = 1", []),
        ("NOT (pk = 1 AND sk = 1)", ["x"]),
    ],
)
def test_a_value_outside_a_disjunct_read_by_key_is_not_checked(
    dynamodb_client, ctable, condition, rows
):
    assert _sort_keys(dynamodb_client, ctable, condition) == rows


@pytest.mark.parametrize(
    "condition",
    [
        "1 = pk",
        "1 = pk AND a = 1",
        "1 = pk OR a = 1",
        "1 = pk OR pk = 'a'",
        "pk = 'a' OR (a = 1 AND pk = 1)",
        "(a = 1 AND pk = 1) OR pk = 'a'",
        "pk = 'a' AND a = 1 OR pk = 1",
        "pk = 'a' OR pk = 1 OR a = 1",
    ],
)
def test_a_partition_key_value_of_the_wrong_type_in_a_keyed_disjunct(
    dynamodb_client, htable, condition
):
    statement = f'SELECT * FROM "{htable}" WHERE {condition}'
    assert _message(dynamodb_client, statement) == KEY_TYPE.format("pk")


@pytest.mark.parametrize(
    ("condition", "key"),
    [
        ("(pk = 1 AND sk = 'x') OR (pk = 'b' AND sk = 1)", "pk"),
        ("(pk = 'b' AND sk = 1) OR (pk = 1 AND sk = 'x')", "sk"),
        ("1 = pk AND sk = 'x'", "pk"),
        ("pk = 'a' AND sk = 'x' OR pk = 1", "pk"),
        ("pk = 'a' AND 1 = sk", "sk"),
        ("1 = sk AND pk = 'a'", "sk"),
        ("pk = 'a' AND 1 < sk", "sk"),
        ("'a' = pk AND 1 = sk", "sk"),
        ("pk IN [1, 'b'] AND sk = 1", "sk"),
        ("pk IN ['b', 1] AND sk = 1", "sk"),
        ("pk = 'a' AND pk = 'a' AND sk = 1", "sk"),
        ("pk = 'a' AND sk = 1 AND sk = 1", "sk"),
        ("pk = 'a' AND sk = 1 AND sk = a", "sk"),
        ("pk = 'a' AND (sk = 1 OR sk = 'y')", "sk"),
        ("pk = 'a' AND (sk = 'x' OR sk = 1)", "sk"),
        # Key values are checked before the overlap refusal.
        ("pk = 'a' AND (sk = 1 OR a = 1)", "sk"),
        ("pk = 'a' AND (a = 1 OR sk = 1)", "sk"),
    ],
)
def test_a_key_value_of_the_wrong_type_in_a_keyed_disjunct(
    dynamodb_client, ctable, condition, key
):
    statement = f'SELECT * FROM "{ctable}" WHERE {condition}'
    assert _message(dynamodb_client, statement) == KEY_TYPE.format(key)


def test_overlapping_disjuncts_of_the_right_type_are_refused(dynamodb_client, ctable):
    statement = f"SELECT * FROM \"{ctable}\" WHERE pk = 'a' AND (sk = 'x' OR a = 1)"
    assert _message(dynamodb_client, statement) == OVERLAP


@pytest.mark.parametrize(
    "template",
    [
        "SELECT * FROM \"{t}\" WHERE pk = 1 AND sk = 1",
        "SELECT * FROM \"{t}\" WHERE sk = 1 AND pk = 1",
        "SELECT * FROM \"{t}\" WHERE pk = 1 AND sk > 1",
        "SELECT * FROM \"{t}\" WHERE pk = 1 AND sk BETWEEN 1 AND 2",
        "SELECT * FROM \"{t}\" WHERE pk = 1 AND sk IN [1]",
        "SELECT * FROM \"{t}\" WHERE a = 1 AND pk = 1 AND sk = 1",
        "SELECT * FROM \"{t}\" WHERE 1 = pk AND 1 = sk",
        "UPDATE \"{t}\" SET q = 1 WHERE pk = 1 AND sk = 1",
        "UPDATE \"{t}\" SET q = 1 WHERE 1 = pk AND sk = 1",
        "DELETE FROM \"{t}\" WHERE sk = 1 AND pk = 1",
        "DELETE FROM \"{t}\" WHERE 'a' = pk AND 1 = sk",
    ],
)
def test_the_sort_key_value_is_checked_before_the_partition_key_value(
    dynamodb_client, ctable, template
):
    assert _message(dynamodb_client, template.format(t=ctable)) == KEY_TYPE.format("sk")


def test_parameters_of_the_wrong_type_name_the_sort_key(dynamodb_client, ctable):
    statement = f'SELECT * FROM "{ctable}" WHERE pk = ? AND sk = ?'
    params = [{"N": "1"}, {"N": "1"}]
    assert _message(dynamodb_client, statement, Parameters=params) == KEY_TYPE.format("sk")


def test_a_batch_read_names_the_sort_key(dynamodb_client, ctable):
    statement = f'SELECT * FROM "{ctable}" WHERE pk = 1 AND sk = 1'
    assert _batch_entries(dynamodb_client, statement) == [
        {"Error": {"Code": "ValidationError", "Message": KEY_TYPE.format("sk")}}
    ]


# ---- a sort key with more than one condition ---------------------------------


@pytest.mark.parametrize(
    "condition",
    [
        "pk = 'a' AND sk = 'x' AND sk = 1",
        "pk = 'a' AND sk < 1 AND sk > 0",
        "pk = 'a' AND sk > 'a' AND sk < 1",
        "pk = 'a' AND sk > 'a' AND sk = 1",
        "pk = 'a' AND begins_with(sk, 'x') AND sk = 1",
        "pk = 'a' AND sk = 1 AND NOT sk = 'y'",
        "pk = 'a' AND sk = 1 AND contains(sk, 'x')",
        "pk = 'a' AND sk = 1 AND attribute_exists(sk)",
        "pk = 'a' AND sk = 1 AND sk <> 'y'",
        "pk = 'a' AND sk = 1 AND sk IS NOT MISSING",
        "pk = 'a' AND (sk = 'x' OR a = 1) AND sk = 1",
    ],
)
def test_a_second_condition_on_the_sort_key_leaves_its_values_unchecked(
    dynamodb_client, ctable, condition
):
    assert _sort_keys(dynamodb_client, ctable, condition) == []


def test_two_begins_with_on_a_number_sort_key_run(dynamodb_client, ntable):
    statement = (
        f"SELECT * FROM \"{ntable}\" WHERE pk = 'a' AND begins_with(sk, 'x') "
        "AND begins_with(sk, 'y')"
    )
    assert _items(dynamodb_client, statement) == []


@pytest.mark.parametrize("condition", ["pk = 1 AND pk > 'a'", "pk = 1 AND NOT pk = 'a'"])
def test_a_second_condition_on_the_partition_key_leaves_its_value_unchecked(
    dynamodb_client, htable, condition
):
    assert _items(dynamodb_client, f'SELECT * FROM "{htable}" WHERE {condition}') == []


# ---- begins_with on the sort key ---------------------------------------------


@pytest.mark.parametrize(
    ("table", "condition"),
    [
        ("ntable", "pk = 'a' AND begins_with(sk, 'x')"),
        ("ntable", "pk = 1 AND begins_with(sk, 'x')"),
        ("ntable", "begins_with(sk, 'x') AND pk = 1"),
        ("ntable", "pk = 'a' AND begins_with(sk, 'x') AND a = 1"),
        ("ntable", "pk = 'a' AND (begins_with(sk, 'x') OR a = 1)"),
        ("ntable", "pk = 'a' AND begins_with(sk, 'x') OR pk = 'b'"),
        ("btable", "pk = 'a' AND begins_with(sk, 'x')"),
    ],
)
def test_a_string_prefix_on_a_number_or_binary_sort_key(
    dynamodb_client, request, table, condition
):
    name = request.getfixturevalue(table)
    statement = f'SELECT * FROM "{name}" WHERE {condition}'
    assert _message(dynamodb_client, statement) == KEY_TYPE.format("sk")


@pytest.mark.parametrize(
    ("table", "prefix", "message"),
    [
        ("ntable", {"S": "x"}, KEY_TYPE.format("sk")),
        ("ntable", {"B": b"x"}, KEY_TYPE.format("sk")),
        ("btable", {"S": "x"}, KEY_TYPE.format("sk")),
        ("ntable", {"N": "1"}, BEGINS_WITH_NUMBER),
        ("ctable", {"N": "1"}, BEGINS_WITH_NUMBER),
    ],
    ids=["number-string", "number-binary", "binary-string", "number-number", "string-number"],
)
def test_a_begins_with_parameter_of_another_type(
    dynamodb_client, request, table, prefix, message
):
    name = request.getfixturevalue(table)
    statement = f"SELECT * FROM \"{name}\" WHERE pk = 'a' AND begins_with(sk, ?)"
    assert _message(dynamodb_client, statement, Parameters=[prefix]) == message


def test_a_binary_prefix_on_a_binary_sort_key_reads(dynamodb_client, btable):
    statement = f"SELECT * FROM \"{btable}\" WHERE pk = 'a' AND begins_with(sk, ?)"
    items = _items(dynamodb_client, statement, Parameters=[{"B": b"x"}])
    assert items == [{"pk": {"S": "a"}, "sk": {"B": b"x"}}]


# ---- index keys --------------------------------------------------------------


def test_an_index_sort_key_alone_is_not_checked(dynamodb_client, gtable):
    assert _items(dynamodb_client, f'SELECT * FROM "{gtable}"."gix" WHERE gs = 1') == []


@pytest.mark.parametrize(
    ("condition", "key"), [("'x' = g", "g"), ("g = 'x'", "g"), ("g = 1 AND gs = 1", "gs")]
)
def test_an_index_key_value_of_the_wrong_type(dynamodb_client, gtable, condition, key):
    statement = f'SELECT * FROM "{gtable}"."gix" WHERE {condition}'
    assert _message(dynamodb_client, statement) == KEY_TYPE.format(key)


# ---- a value on the left -----------------------------------------------------


def test_a_value_on_the_left_reads_by_key(dynamodb_client, htable, ctable):
    assert _items(dynamodb_client, f"SELECT * FROM \"{htable}\" WHERE 'a' = pk") == [
        {"pk": {"S": "a"}, "a": {"N": "1"}}
    ]
    for statement in [
        f"SELECT * FROM \"{htable}\" WHERE 'a' = pk",
        f"SELECT * FROM \"{ctable}\" WHERE 'a' = pk AND 'x' = sk",
    ]:
        batch = _batch_entries(dynamodb_client, statement)
        assert [entry["Item"]["pk"] for entry in batch] == [{"S": "a"}]
        txn = dynamodb_client.execute_transaction(TransactStatements=[{"Statement": statement}])
        assert [entry["Item"]["pk"] for entry in txn["Responses"]] == [{"S": "a"}]


def test_a_value_on_the_left_updates_by_key(dynamodb_client, htable, ctable):
    dynamodb_client.put_item(TableName=htable, Item={"pk": {"S": "w1"}})
    statement = f"UPDATE \"{htable}\" SET q = 1 WHERE 'w1' = pk RETURNING ALL NEW *"
    assert _items(dynamodb_client, statement) == [{"pk": {"S": "w1"}, "q": {"N": "1"}}]
    dynamodb_client.put_item(TableName=htable, Item={"pk": {"S": "w2"}})
    dynamodb_client.execute_transaction(
        TransactStatements=[{"Statement": f"UPDATE \"{htable}\" SET q = 2 WHERE 'w2' = pk"}]
    )
    item = dynamodb_client.get_item(
        TableName=htable, Key={"pk": {"S": "w2"}}, ConsistentRead=True
    )["Item"]
    assert item == {"pk": {"S": "w2"}, "q": {"N": "2"}}
    statement = f"UPDATE \"{ctable}\" SET q = 1 WHERE 'a' = pk AND 'x' = sk"
    assert _items(dynamodb_client, statement) == []


@pytest.mark.parametrize(
    "template",
    ["UPDATE \"{t}\" SET q = 1 WHERE 1 = pk", "DELETE FROM \"{t}\" WHERE 1 = pk"],
    ids=["update", "delete"],
)
def test_a_write_value_on_the_left_of_the_wrong_type(dynamodb_client, htable, template):
    assert _message(dynamodb_client, template.format(t=htable)) == KEY_TYPE.format("pk")


@pytest.mark.parametrize(
    "template",
    [
        "UPDATE \"{t}\" SET q = 1 WHERE pk = 'a' AND 1 = pk",
        "DELETE FROM \"{t}\" WHERE pk = 'a' AND 1 = pk",
    ],
    ids=["update", "delete"],
)
def test_a_write_with_two_values_for_a_key(dynamodb_client, htable, template):
    assert _message(dynamodb_client, template.format(t=htable)) == MULTIPLE.format("pk")


def test_a_batch_read_with_a_value_of_the_wrong_type_on_the_left(dynamodb_client, htable):
    statement = f'SELECT * FROM "{htable}" WHERE 1 = pk'
    assert _batch_entries(dynamodb_client, statement) == [
        {"Error": {"Code": "ValidationError", "Message": KEY_TYPE.format("pk")}}
    ]


def test_a_transaction_read_with_a_value_of_the_wrong_type_on_the_left(dynamodb_client, htable):
    statement = f'SELECT * FROM "{htable}" WHERE 1 = pk'
    with pytest.raises(ClientError) as e:
        dynamodb_client.execute_transaction(TransactStatements=[{"Statement": statement}])
    response = e.value.response
    assert response["Error"] == {
        "Code": "TransactionCanceledException",
        "Message": f"{CANCELLED} [ValidationError]",
    }
    assert response["CancellationReasons"] == [KEY_SCHEMA_MISMATCH]


# ---- key attributes in the filter of a read by key ---------------------------


def _pairs(n):
    return " AND ".join(f"(NOT sk = 's{i}' OR x = {i})" for i in range(n))


@pytest.mark.parametrize(
    ("table", "condition", "message"),
    [
        ("ctable", "pk = 'a' AND sk = a", FILTER_KEY.format("sk")),
        ("ctable", "pk = 'a' AND a = sk", FILTER_KEY.format("sk")),
        ("ctable", "pk = 'a' AND sk = a AND a = 'x'", FILTER_KEY.format("sk")),
        ("ctable", "pk = 'a' AND sk = 'x' AND sk = a", FILTER_KEY.format("sk")),
        ("ctable", "pk = 'a' AND a = 'x' AND sk = a", FILTER_KEY.format("sk")),
        ("ctable", "pk = 'a' AND sk = pk", FILTER_KEY.format("sk")),
        ("ctable", "pk = 'a' AND pk = a", FILTER_KEY.format("pk")),
        ("ctable", "pk = 'a' AND sk = 'x' AND pk = a", FILTER_KEY.format("pk")),
        ("htable", "pk = 'a' AND pk = a", FILTER_KEY.format("pk")),
        ("htable", "pk = 'a' AND a = pk", FILTER_KEY.format("pk")),
        # Measured 2026-12-12. A key attribute compared with another attribute
        # by an operator of a key condition, or with a function of one.
        ("pqtable", "pk = 'p' AND sk > samesk", FILTER_KEY.format("sk")),
        ("pqtable", "pk = 'p' AND sk BETWEEN samesk AND 'z'", FILTER_KEY.format("sk")),
        ("pqtable", "pk = 'p' AND begins_with(sk, samesk)", FILTER_KEY.format("sk")),
        ("pqtable", "pk = 'p' AND sk <> size(a)", FILTER_KEY.format("sk")),
        ("pqtable", "pk = 'p' AND pk BETWEEN samepk AND size(a)", FILTER_KEY.format("pk")),
        # A key attribute after another attribute, alone or in an OR that it
        # does not split; naming both keys, the OR names the sort key.
        ("pqtable", "pk = 'p' AND samesk <> sk", FILTER_KEY.format("sk")),
        ("pqtable", "pk = 'p' AND samesk > pk", FILTER_KEY.format("pk")),
        ("pqtable", "pk = 'p' AND (a = b OR samesk = sk)", FILTER_KEY.format("sk")),
        ("pqtable", "pk = 'p' AND (samesk = sk OR a = b)", FILTER_KEY.format("sk")),
        ("pqtable", "pk = 'p' AND (a = b OR samepk = pk)", FILTER_KEY.format("pk")),
        ("pqtable", "pk = 'p' AND (samepk = pk OR samesk = sk)", FILTER_KEY.format("sk")),
        ("pqtable", "pk = 'p' AND (a = b OR (b = 'x' AND samesk = sk))", FILTER_KEY.format("sk")),
        ("pqtable", "pk = 'p' AND (a = b OR m.x = sk)", FILTER_KEY.format("sk")),
        ("pqtable", "pk = 'p' AND (a = b OR begins_with(samesk, sk))", FILTER_KEY.format("sk")),
        ("pqtable", "pk = 'p' AND (a = b OR samesk BETWEEN sk AND 'z')", FILTER_KEY.format("sk")),
        ("pqtable", "pk = 'p' AND (a = b OR samesk IN [sk])", FILTER_KEY.format("sk")),
        # Measured 2026-12-18: contains with the key attribute second.
        ("pqtable", "pk = 'p' AND contains(samesk, sk)", FILTER_KEY.format("sk")),
        ("pqtable", "pk = 'p' AND (a = b OR contains(samesk, sk))", FILTER_KEY.format("sk")),
        ("pqtable", "pk = 'p' AND contains(samesk, pk)", FILTER_KEY.format("pk")),
        ("pqtable", "pk = 'p' AND contains(a.b, sk)", FILTER_KEY.format("sk")),
        ("pqtable", "pk = 'p' AND sk = 'r1' AND contains(samesk, sk)", FILTER_KEY.format("sk")),
        ("pqtable", "pk = 'p' AND contains(size(a), sk)", FILTER_KEY.format("sk")),
        ("pqtable", "pk = 'p' AND contains(size(a), pk)", FILTER_KEY.format("pk")),
        ("pqtable", "pk = 'p' AND contains(size(samesk), sk)", FILTER_KEY.format("sk")),
        ("ixtable.gix", "gk = 'g' AND contains(size(a), gs)", FILTER_KEY.format("gs")),
        ("ixtable.gix", "gk = 'g' AND contains(pk, gs)", FILTER_KEY.format("gs")),
        ("ixtable.gix", "gk = 'g' AND contains(size(pk), gs)", FILTER_KEY.format("gs")),
        ("gtable.gix", "g = 1 AND (b = c OR a = gs)", FILTER_KEY.format("gs")),
        ("htable", "pk = 'a' AND (b = 'y' OR a = pk)", FILTER_KEY.format("pk")),
        # Such an OR that reads a path into a key gets the refusal of the path.
        ("gtable.gix", "g = 1 AND (gs.x = 's1' OR a = gs)", SCALAR_KEY.format("gs")),
        # Such an OR that also holds a key attribute under a NOT stays in the
        # filter, and a fault of the filter comes first.
        ("pqtable", "pk = 'p' AND (NOT begins_with(sk, 1) OR samesk = sk)", BEGINS_WITH_NUMBER),
        # Measured 2026-12-12 and 2026-12-18. A call refused for an operand
        # type comes ahead of a key attribute in the filter.
        ("pqtable", "pk = 'p' AND begins_with(a, 1) AND samesk = sk", BEGINS_WITH_NUMBER),
        ("pqtable", "pk = 'p' AND samesk = sk AND begins_with(a, 1)", BEGINS_WITH_NUMBER),
        ("pqtable", "pk = 'p' AND (begins_with(a, 1) OR samesk = sk)", BEGINS_WITH_NUMBER),
        ("pqtable", "pk = 'p' AND size(size(a)) = 1", SIZE_OF_NUMBER),
        ("pqtable", "pk = 'p' AND size(size(a)) = sk", SIZE_OF_NUMBER),
        ("pqtable", "pk = 'p' AND contains(size(size(a)), samesk)", SIZE_OF_NUMBER),
        ("pqtable", "pk = 'p' AND contains(size(size(a)), sk)", SIZE_OF_NUMBER),
        # Measured 2026-12-13. One key for the whole filter, whatever the term
        # order: the sort key on a table and a local index, the partition key
        # on a global index.
        ("ixtable", "pk = 'p' AND samepk = pk AND (a = b OR samesk = sk)", FILTER_KEY.format("sk")),
        ("ixtable", "pk = 'p' AND (a = b OR samepk = pk) AND samesk = sk", FILTER_KEY.format("sk")),
        (
            "ixtable",
            "pk = 'p' AND (a = b OR samepk = pk) AND (b = 'x' OR samesk = sk)",
            FILTER_KEY.format("sk"),
        ),
        ("ixtable", "pk = 'p' AND a BETWEEN pk AND sk", FILTER_KEY.format("sk")),
        ("ixtable", "pk = 'p' AND a IN [pk, sk]", FILTER_KEY.format("sk")),
        (
            "ixtable.lix",
            "pk = 'p' AND samepk = pk AND (a = b OR samelsk = lsk)",
            FILTER_KEY.format("lsk"),
        ),
        (
            "ixtable.lix",
            "pk = 'p' AND (a = b OR samepk = pk) AND samelsk = lsk",
            FILTER_KEY.format("lsk"),
        ),
        (
            "ixtable.lix",
            "pk = 'p' AND (a = b OR samepk = pk) AND (b = 'x' OR samelsk = lsk)",
            FILTER_KEY.format("lsk"),
        ),
        ("idtable", "id = 'i' AND sameid = id AND (a = b OR samets = ts)", FILTER_KEY.format("ts")),
        ("idtable", "id = 'i' AND (a = b OR sameid = id) AND samets = ts", FILTER_KEY.format("ts")),
        (
            "idtable",
            "id = 'i' AND (a = b OR sameid = id) AND (b = 'x' OR samets = ts)",
            FILTER_KEY.format("ts"),
        ),
        ("ixtable.gix", "gk = 'g' AND (samegk = gk OR samegs = gs)", FILTER_KEY.format("gk")),
        ("ixtable.gix", "gk = 'g' AND (samegs = gs OR samegk = gk)", FILTER_KEY.format("gk")),
        ("ixtable.gix", "gk = 'g' AND (a = b OR samegs IN [gk, gs])", FILTER_KEY.format("gk")),
        (
            "ixtable.gix",
            "gk = 'g' AND (a = b OR samegs BETWEEN gk AND gs)",
            FILTER_KEY.format("gk"),
        ),
        (
            "ixtable.gix",
            "gk = 'g' AND (a = b OR samegs = gs) AND samegk = gk",
            FILTER_KEY.format("gk"),
        ),
        ("ixtable", "pk = 'p' AND pk = samepk AND sk = samesk", FILTER_KEY.format("sk")),
        ("ixtable", "pk = 'p' AND samepk = pk AND begins_with(sk, samesk)", FILTER_KEY.format("sk")),
        ("ixtable", "pk = 'p' AND a = pk AND b = sk", FILTER_KEY.format("sk")),
        ("ixtable", "pk = 'p' AND a > pk AND b > sk", FILTER_KEY.format("sk")),
        ("ixtable", "pk = 'p' AND pk = sk", FILTER_KEY.format("sk")),
        ("ixtable", "pk = 'p' AND samepk = pk AND sk <> size(a)", FILTER_KEY.format("sk")),
        ("ixtable", "pk = 'p' AND b = sk AND a = pk", FILTER_KEY.format("sk")),
        ("ixtable.lix", "pk = 'p' AND samepk = pk AND samelsk = lsk", FILTER_KEY.format("lsk")),
        ("ixtable.gix", "gk = 'g' AND samegs = gs AND samegk = gk", FILTER_KEY.format("gk")),
        ("ixtable.gix", "gk = 'g' AND NOT (samegk = gk AND samegs = gs)", FILTER_KEY.format("gk")),
        # A global index keyed on the table's partition key names it too.
        ("ixtable.pgix", "pk = 'p' AND (samepk = pk OR samegs = gs)", FILTER_KEY.format("pk")),
        ("ixtable.pgix", "pk = 'p' AND (samegs = gs OR samepk = pk)", FILTER_KEY.format("pk")),
        ("ixtable.pgix", "pk = 'p' AND (a = b OR samegs = gs)", FILTER_KEY.format("gs")),
        ("ixtable.pgix", "pk = 'p' AND (a = b OR samepk = pk)", FILTER_KEY.format("pk")),
        # A key of the index compared with a path into a key of its table.
        ("ixtable.gix", "gk = 'g' AND gk < pk.x", TABLE_KEY_PATH.format("pk")),
        ("ixtable.gix", "gk = 'g' AND gs <> sk.x", TABLE_KEY_PATH.format("sk")),
        # Measured 2026-12-13. An OR compared with true or false names the key
        # in the filter; the same OR alone gets the refusal of the path.
        ("ixtable", "pk = 'p' AND (sk <> a OR sk.x = 1 OR a = sk)", SCALAR_KEY.format("sk")),
        *[
            pytest.param("ixtable", f"pk = 'p' AND {condition}", FILTER_KEY.format("sk"),
                         marks=OR_COMPARED_WITH_BOOL)
            for condition in (
                "(pk < a OR sk.x = 1 OR a = sk) = true",
                "(sk <> a OR sk.x = 1 OR a = sk) = true",
                "(sk <> a OR a = sk) = true",
                "(sk <> a OR sk.x = 1 OR a = sk) <> false",
                "(sk <> a OR sk.x = 1) = true",
            )
        ],
        ("ctable", "pk = 'a' AND sk.x = 1", SCALAR_KEY.format("sk")),
        ("ctable", "pk = 'a' AND sk[0] = 1", SCALAR_KEY.format("sk")),
        ("htable", "pk = 'a' AND pk.x = 1", SCALAR_KEY.format("pk")),
        # Under a NOT over an AND or an OR, a path into a key attribute gets
        # the filter refusal; naming both keys, it names the sort key.
        ("ctable", "pk = 'a' AND NOT (sk.q = 1 AND n = 1)", FILTER_KEY.format("sk")),
        ("ctable", "pk = 'a' AND NOT (sk.q = 1 AND pk = b)", FILTER_KEY.format("sk")),
        ("ctable", "pk = 'a' AND NOT (pk = b AND sk.q = 1)", FILTER_KEY.format("sk")),
        # An OR that tests a key attribute only under a NOT.
        ("ctable", f"pk = 'a' AND {_pairs(1)}", FILTER_KEY.format("sk")),
        ("ctable", f"pk = 'a' AND {_pairs(2)}", FILTER_KEY.format("sk")),
        ("ctable", f"pk = 'a' AND {_pairs(9)}", FILTER_KEY.format("sk")),
        ("ctable", "pk = 'a' AND (x = 0 OR NOT sk = 's0')", FILTER_KEY.format("sk")),
        ("ctable", "pk = 'a' AND (NOT sk > 's0' OR x = 0)", FILTER_KEY.format("sk")),
        ("ctable", "pk = 'a' AND (NOT begins_with(sk, 's') OR x = 0)", FILTER_KEY.format("sk")),
        ("ctable", "pk = 'a' AND (NOT sk = 's0' OR NOT sk = 's1')", FILTER_KEY.format("sk")),
        ("ctable", "pk = 'a' AND (NOT pk = 'b' OR x = 0)", FILTER_KEY.format("pk")),
        # Measured 2026-12-20. One key for the whole filter, as above, with
        # several such ORs, both keys in one, and beside a key after another
        # attribute.
        (
            "ixtable",
            "pk = 'p' AND (NOT pk = 'v' OR a = 'x') AND (NOT sk = 'w' OR a = 'x')",
            FILTER_KEY.format("sk"),
        ),
        (
            "ixtable",
            "pk = 'p' AND (NOT sk = 'w' OR a = 'x') AND (NOT pk = 'v' OR a = 'x')",
            FILTER_KEY.format("sk"),
        ),
        ("ixtable", "pk = 'p' AND (NOT pk = 'v' OR NOT sk = 'w')", FILTER_KEY.format("sk")),
        ("ixtable", "pk = 'p' AND (NOT sk = 'r1' OR a = sk)", FILTER_KEY.format("sk")),
        ("ixtable", "pk = 'p' AND (a = sk OR NOT sk = 'r1')", FILTER_KEY.format("sk")),
        (
            "ixtable",
            "pk = 'p' AND (a = 'y' OR NOT (sk = 'r1' AND a = 'x'))",
            FILTER_KEY.format("sk"),
        ),
        ("ixtable", "pk = 'p' AND (a = 'y' OR (NOT sk = 'r1') = true)", FILTER_KEY.format("sk")),
        # The same key in an OR or an AND compared with true.
        *[
            pytest.param("ixtable", f"pk = 'p' AND (a = 'y' OR {inner} = true)",
                         FILTER_KEY.format("sk"), marks=TRUE_COMPARISON_IN_AN_OR)
            for inner in (
                "(b = 'z' OR NOT sk = 'r1')",
                "(b = 'z' AND NOT sk = 'r1')",
                "(b = 'z' OR a = sk)",
            )
        ],
        (
            "ixtable",
            "pk = 'p' AND (NOT sk = 'r1' OR a = 'x') ORDER BY sk",
            FILTER_KEY.format("sk"),
        ),
        ("ixtable.lix", "pk = 'p' AND (NOT lsk = 'l1' OR a = 'x')", FILTER_KEY.format("lsk")),
        (
            "ixtable.lix",
            "pk = 'p' AND (NOT pk = 'v' OR a = 'x') AND (NOT lsk = 'w' OR a = 'x')",
            FILTER_KEY.format("lsk"),
        ),
        ("ixtable.gix", "gk = 'g' AND (NOT gs = 's1' OR a = 'x')", FILTER_KEY.format("gs")),
        ("ixtable.gix", "gk = 'g' AND (NOT gs = 's1' OR NOT gk = 'h')", FILTER_KEY.format("gk")),
        ("ixtable.gix", "gk = 'g' AND (NOT gk = 'h' OR NOT gs = 's1')", FILTER_KEY.format("gk")),
        ("ixtable.gix", "(NOT gs = 's1' OR NOT gk = 'h') AND gk = 'g'", FILTER_KEY.format("gk")),
        (
            "ixtable.gix",
            "gk = 'g' AND (NOT gs = 'w' OR a = 'x') AND (NOT gk = 'v' OR a = 'x')",
            FILTER_KEY.format("gk"),
        ),
        ("ixtable.pgix", "pk = 'p' AND (NOT gs = 's1' OR NOT pk = 'q')", FILTER_KEY.format("pk")),
        # With a path into the key, the refusal of the path.
        ("ixtable", "pk = 'p' AND (NOT sk = 'r1' OR sk.q = 1)", SCALAR_KEY.format("sk")),
        ("ixtable.lix", "pk = 'p' AND (NOT lsk = 'l1' OR lsk.q = 1)", SCALAR_KEY.format("lsk")),
        ("ixtable.gix", "gk = 'g' AND (NOT gs = 's1' OR gs.q = 1)", SCALAR_KEY.format("gs")),
    ],
)
def test_a_keyed_filter_naming_a_key_attribute_is_refused(
    dynamodb_client, request, table, condition, message
):
    target = _target(request, table)
    assert _message(dynamodb_client, f"SELECT * FROM {target} WHERE {condition}") == message


@pytest.mark.parametrize(
    ("condition", "rows"),
    [
        ("sk = a", ["x"]),
        ("pk = a", []),
        ("pk = 'a' AND size(sk) = 1", ["x"]),
        ("pk = 'a' AND attribute_exists(sk)", ["x"]),
        ("pk = 'a' AND sk IS NOT MISSING", ["x"]),
        ("pk = 'a' AND contains(sk, 'x')", ["x"]),
        ("pk = 'a' AND sk <> 'y'", ["x"]),
        ("pk = 'a' AND sk IN [a]", ["x"]),
    ],
)
def test_a_scan_filter_may_name_a_key_attribute(dynamodb_client, ctable, condition, rows):
    assert _sort_keys(dynamodb_client, ctable, condition) == rows


def _listed(first: str, prefix: str, count: int) -> str:
    """`[<first>, <prefix>1, ..., <prefix><count - 1>]`."""
    return "[" + ", ".join([f"'{first}'"] + [f"'{prefix}{i}'" for i in range(1, count)]) + "]"


# 11 ANDed ORs of one partition value: 2048 disjuncts, past the 1024 listed.
P_ORS = " AND ".join(["(pk = 'p' OR pk = 'p')"] * 11)
G_ORS = " AND ".join(["(gk = 'g' OR gk = 'g')"] * 11)


@pytest.mark.parametrize(
    ("table", "condition", "rows"),
    [
        # Measured 2026-12-12. A key attribute compared with another attribute
        # by an operator that would make no key condition with a value is a
        # predicate on the key, and the statement is a scan.
        ("pqtable", "pk = 'p' AND pk < samesk", ["p/r1", "p/r2"]),
        ("pqtable", "pk = 'p' AND pk <= samesk", ["p/r1", "p/r2"]),
        ("pqtable", "pk = 'p' AND pk <> samepk", ["p/r2", "p/r3"]),
        ("pqtable", "pk = 'p' AND pk BETWEEN samepk AND 'z'", ["p/r1"]),
        ("pqtable", "pk = 'p' AND pk BETWEEN 'a' AND samepk", ["p/r1", "p/r2"]),
        ("pqtable", "pk = 'p' AND begins_with(pk, samepk)", ["p/r1"]),
        ("pqtable", "pk = 'p' AND pk < sk", ["p/r1", "p/r2", "p/r3"]),
        ("pqtable", "pk = 'p' AND sk <> samesk", ["p/r2", "p/r3"]),
        ("pqtable", "pk = 'p' AND sk <> pk", ["p/r1", "p/r2", "p/r3"]),
        ("pqtable", "pk = 'p' AND sk <> m.x", ["p/r1", "p/r2", "p/r3"]),
        ("pqtable", "pk = 'p' AND (a = b OR pk < samesk)", ["p/r1", "p/r2"]),
        ("pqtable", "pk = 'p' AND (a = b OR sk <> samesk)", ["p/r1", "p/r2", "p/r3"]),
        ("pqtable", "pk = 'p' AND (a = b OR begins_with(pk, samepk))", ["p/r1"]),
        ("pqtable", "(pk = 'p' AND pk < samesk) OR pk = 'q'", ["p/r1", "p/r2", "q/r1"]),
        ("pqtable", "pk = 'q' OR (pk = 'p' AND sk <> samesk)", ["p/r2", "p/r3", "q/r1"]),
        # A read by key that left these predicates out would return p1 or h.
        ("gtable.gix", "g = 1 AND g < b", []),
        ("gtable.gix", "g = 1 AND gs <> c", []),
        ("htable", "pk = 'h' AND pk < b", []),
        ("htable", "pk = 'a' AND pk <> b", ["a"]),
        # Beside a key attribute the filter would refuse, inside or outside an
        # OR, and in either disjunct of a statement.
        ("pqtable", "pk = 'p' AND pk < samesk AND sk = samesk", ["p/r1"]),
        ("pqtable", "pk = 'p' AND sk = samesk AND pk < samesk", ["p/r1"]),
        ("pqtable", "pk = 'p' AND sk = 'r2' AND sk <> samesk", ["p/r2"]),
        ("pqtable", "pk = 'p' AND (samesk = sk OR pk < samesk)", ["p/r1", "p/r2"]),
        ("pqtable", "pk = 'p' AND (pk < samesk OR samesk = sk)", ["p/r1", "p/r2"]),
        ("pqtable", "pk = 'p' AND (a = b OR samesk = sk) AND pk < samesk", ["p/r1"]),
        ("pqtable", "pk = 'p' AND samesk = sk OR pk = 'q' AND pk < samesk", ["p/r1", "q/r1"]),
        (
            "pqtable",
            "pk = 'p' AND pk < samesk OR pk = 'q' AND samesk = sk",
            ["p/r1", "p/r2", "q/r1"],
        ),
        # Predicates on the sort key that are not comparisons stay scans.
        ("pqtable", "pk = 'p' AND NOT sk = samesk", ["p/r2", "p/r3"]),
        ("pqtable", "pk = 'p' AND contains(sk, samesk)", ["p/r1"]),
        ("pqtable", "pk = 'p' AND sk IN [samesk]", ["p/r1"]),
        # Measured 2026-12-18: with no key condition, contains with the key
        # attribute second filters the scan.
        ("pqtable", "contains(samesk, sk)", ["p/r1", "q/r1"]),
        # Measured 2026-12-13. More disjuncts than a read by key may have.
        (
            "ixtable",
            f"pk IN {_listed('p', 'p', 33)} AND sk IN {_listed('r1', 'r', 32)} AND sk <> a",
            ["p/r1", "p/r2", "p/r3"],
        ),
        ("ixtable", f"pk = 'p' AND sk = 'r1' AND sk <> a AND {P_ORS}", ["p/r1"]),
        ("ixtable.gix", f"gk = 'g' AND gk <> a AND {G_ORS}", ["p/r1", "p/r2", "p/r3"]),
        ("ixtable", f"pk IN {_listed('p', 'v', 60)} AND sk <> a", ["p/r1", "p/r2", "p/r3"]),
    ],
)
def test_a_key_attribute_compared_with_another_attribute_makes_a_scan(
    dynamodb_client, request, table, condition, rows
):
    items = _items(dynamodb_client, f"SELECT * FROM {_target(request, table)} WHERE {condition}")
    assert sorted("/".join(i[k]["S"] for k in ("pk", "sk") if k in i) for i in items) == rows


# Measured 2026-12-18. With a value first, contains with the key attribute
# second is a predicate on the key, and the statement is a scan.
@pytest.mark.parametrize(
    ("condition", "parameters"),
    [
        ("pk = 'p' AND contains('r1x', sk)", None),
        ("pk = 'p' AND contains(?, sk)", [{"S": "r1x"}]),
    ],
    ids=["literal", "parameter"],
)
def test_contains_with_a_value_first_and_a_key_second_makes_a_scan(
    dynamodb_client, pqtable, condition, parameters
):
    kwargs = {"Parameters": parameters} if parameters else {}
    items = _items(dynamodb_client, f'SELECT * FROM "{pqtable}" WHERE {condition}', **kwargs)
    assert [(i["pk"]["S"], i["sk"]["S"]) for i in items] == [("p", "r1")]


# Measured 2026-12-18. A write keyed on the full key reads contains with the
# key attribute second as a condition on the item.
@pytest.mark.parametrize(
    ("write", "samesk", "written", "stored"),
    [
        ("UPDATE {t} SET x = 1", "b", True, "1"),
        ("UPDATE {t} SET x = 1", "z", False, "0"),
        ("DELETE FROM {t}", "b", True, None),
        ("DELETE FROM {t}", "z", False, "0"),
    ],
    ids=["update", "update-false", "delete", "delete-false"],
)
def test_a_write_reads_contains_with_a_key_second_as_a_condition_on_the_item(
    dynamodb_client, ctable, write, samesk, written, stored
):
    pk = f"w-{uuid.uuid4().hex[:8]}"
    key = {"pk": {"S": pk}, "sk": {"S": "b"}}
    dynamodb_client.put_item(
        TableName=ctable, Item={**key, "x": {"N": "0"}, "samesk": {"S": samesk}}
    )
    where = f"WHERE pk = '{pk}' AND sk = 'b' AND contains(samesk, sk)"
    statement = write.format(t=f'"{ctable}"') + " " + where
    if written:
        assert _items(dynamodb_client, statement) == []
    else:
        with pytest.raises(ClientError) as e:
            dynamodb_client.execute_statement(Statement=statement)
        assert e.value.response["Error"] == {
            "Code": "ConditionalCheckFailedException",
            "Message": "The conditional request failed",
        }
    after = dynamodb_client.get_item(TableName=ctable, Key=key, ConsistentRead=True).get("Item")
    assert (after["x"]["N"] if after else None) == stored


@pytest.mark.parametrize(
    ("table", "condition"),
    [
        ("ctable", "pk = 'a' AND (sk = a OR a = 'x')"),
        # Measured 2026-12-12. A key attribute compared with another attribute
        # or a function splits an OR wherever it is; a key attribute after
        # another attribute leaves a disjunct of its own read by key.
        ("pqtable", "pk = 'p' AND (a = b OR sk = samesk)"),
        ("pqtable", "pk = 'p' AND (a = b OR size(a) = sk)"),
        ("pqtable", "pk = 'p' AND (sk = 'r1' OR samesk = sk)"),
        # Measured 2026-12-18: the same with contains.
        ("pqtable", "pk = 'p' AND (a = b OR contains(size(a), sk))"),
        ("pqtable", "pk = 'p' AND (contains(samesk, sk) OR sk = 'r1')"),
        # Measured 2026-12-13: 2048 disjuncts that read p/r1 by key.
        ("ixtable", f"pk = 'p' AND sk = 'r1' AND {P_ORS}"),
    ],
)
def test_overlapping_disjuncts_are_refused_before_the_filter(
    dynamodb_client, request, table, condition
):
    name = request.getfixturevalue(table)
    assert _message(dynamodb_client, f'SELECT * FROM "{name}" WHERE {condition}') == OVERLAP


@pytest.mark.parametrize(
    "condition",
    [
        "(pk = 'a' AND sk.x = 1) OR pk = 'b'",
        # Ahead of the overlap refusal.
        "(pk = 'a' AND sk.x = 1) OR (pk = 'a' AND sk = 'y')",
        "(pk = 'a' AND sk = 'y') OR (pk = 'a' AND sk.x = 1)",
        # Ahead of a key value of the wrong type in another disjunct.
        "(pk = 'a' AND sk.x = 1) OR pk = 1",
        "pk = 1 OR (pk = 'a' AND sk.x = 1)",
        # When a later disjunct makes the statement a scan.
        "(pk = 'a' AND sk.x = 1) OR x = 1",
    ],
    ids=[
        "beside-a-partition",
        "overlap",
        "overlap-reversed",
        "key-type",
        "key-type-reversed",
        "scan",
    ],
)
def test_a_path_into_a_key_attribute_in_one_disjunct_is_refused_at_once(
    dynamodb_client, ctable, condition
):
    statement = f'SELECT * FROM "{ctable}" WHERE {condition}'
    assert _message(dynamodb_client, statement) == SCALAR_KEY.format("sk")


@pytest.mark.parametrize(
    "condition",
    ["sk.x = 1", "x = 1 OR (pk = 'a' AND sk.x = 1)"],
    ids=["alone", "after-a-scan"],
)
def test_a_path_into_a_key_attribute_is_refused_anywhere_in_the_where(
    dynamodb_client, ctable, condition
):
    statement = f'SELECT * FROM "{ctable}" WHERE {condition}'
    assert _message(dynamodb_client, statement) == SCALAR_KEY.format("sk")


def test_an_exists_check_with_two_partition_values_names_the_item_of_the_first(
    dynamodb_client, ctable
):
    # Measured 2026-12-13.
    check = f"EXISTS(SELECT * FROM \"{ctable}\" WHERE pk = 'a' AND pk = 'b' AND sk = 'x')"
    update = f"UPDATE \"{ctable}\" SET q = 1 WHERE pk = 'a' AND sk = 'x'"
    with pytest.raises(ClientError) as e:
        dynamodb_client.execute_transaction(
            TransactStatements=[{"Statement": check}, {"Statement": update}]
        )
    assert e.value.response["Error"] == {
        "Code": "ValidationException",
        "Message": "Transaction request cannot include multiple operations on one item",
    }


def test_a_not_over_a_compound_condition_keeps_its_disjunct_read_by_key(
    dynamodb_client, ctable
):
    statement = (
        f"SELECT * FROM \"{ctable}\" WHERE pk = 'a' AND NOT (sk = 'x' AND a = 1) "
        "OR pk = 'a' AND sk = 'y'"
    )
    assert _message(dynamodb_client, statement) == OVERLAP


# Measured 2026-12-20. A fault that the compile of the filter finds comes
# ahead of the key refusals of the filter, and ahead of the checks of the
# keys, in a statement of several disjuncts too.
@pytest.mark.parametrize(
    ("table", "condition", "parameters", "message"),
    [
        ("ixtable", "pk = 'p' AND (NOT begins_with(sk, 1) OR a = 'x')", None, BEGINS_WITH_NUMBER),
        *[
            (
                "ixtable",
                "pk = 'p' AND (NOT begins_with(sk, ?) OR a = 'x')",
                [value],
                BEGINS_WITH_TYPE.format(code),
            )
            for value, code in [
                ({"N": "1"}, "N"),
                ({"BOOL": True}, "BOOL"),
                ({"M": {"k": {"S": "v"}}}, "M"),
            ]
        ],
        ("ixtable", "pk = 1 AND (NOT begins_with(sk, 1) OR a = 'x')", None, BEGINS_WITH_NUMBER),
        (
            "ixtable",
            "pk = 'p' AND (NOT begins_with(sk, 1) OR a = 'x') ORDER BY a",
            None,
            BEGINS_WITH_NUMBER,
        ),
        (
            "ixtable",
            "pk = 'p' AND (NOT begins_with(sk, 1) OR a = 'x') OR pk = 'p' AND sk = 'r1'",
            None,
            BEGINS_WITH_NUMBER,
        ),
        (
            "ixtable",
            f"pk IN {_listed('v0', 'v', 51)} AND (NOT begins_with(sk, 1) OR a = 'x')",
            None,
            BEGINS_WITH_NUMBER,
        ),
        (
            "ixtable",
            "(pk = 'p' AND (NOT begins_with(sk, 1) OR a = 'x')) OR pk = 'q'",
            None,
            BEGINS_WITH_NUMBER,
        ),
        ("ixtable", "pk = 'p' AND (NOT sk = 'r1' OR size(a, b) = 1)", None, SIZE_OPERANDS),
        ("ixtable", "pk = 1 AND (NOT sk = 'r1' OR size(a, b) = 1)", None, SIZE_OPERANDS),
        (
            "ixtable",
            f"pk = '{'z' * 2049}' AND (NOT sk = 'r1' OR size(a, b) = 1)",
            None,
            SIZE_OPERANDS,
        ),
        (
            "ixtable",
            "pk = 'q' OR (pk = 'p' AND (NOT sk = 'r1' OR size(a, b) = 1))",
            None,
            SIZE_OPERANDS,
        ),
        (
            "ixtable.lix",
            "pk = 'p' AND (NOT begins_with(lsk, 1) OR lsk.q = 1)",
            None,
            BEGINS_WITH_NUMBER,
        ),
        # The other key refusals of a filter.
        ("ixtable", "pk = 'p' AND sk = samesk AND begins_with(a, 1)", None, BEGINS_WITH_NUMBER),
        ("ixtable", "pk = 'p' AND sk = samesk AND size(a, b) = 1", None, SIZE_OPERANDS),
        ("ixtable", "pk = 'p' AND sk.q = 1 AND begins_with(a, 1)", None, BEGINS_WITH_NUMBER),
        ("ixtable", "pk = 'p' AND sk = samesk AND attribute_type(a, 'Q')", None, TYPE_NAME_Q),
        ("ixtable", "pk = 'p' AND sk.q = 1 AND attribute_type(a, 'Q')", None, TYPE_NAME_Q),
        (
            "ixtable",
            "pk = 'p' AND sk = samesk AND attribute_type(a, 1)",
            None,
            ATTRIBUTE_TYPE_NUMBER,
        ),
        # An OR with a key attribute under a NOT leaves its disjunct read by
        # key, which gets the checks of its keys first.
        ("ixtable", "pk = 1 AND (NOT sk = 'r1' OR a = 'x')", None, KEY_TYPE.format("pk")),
        (
            "ixtable",
            "pk = 'p' AND (NOT sk = 'r1' OR a = 'x') ORDER BY a",
            None,
            "Attribute a in ORDER BY clause must be part of the primary key",
        ),
        (
            "ixtable",
            "pk = 'p' AND (NOT sk = 'r1' OR a = 'x') OR pk = 'p' AND sk = 'r2'",
            None,
            OVERLAP,
        ),
        (
            "ixtable",
            f"pk IN {_listed('v0', 'v', 51)} AND (NOT sk = 'r1' OR a = 'x')",
            None,
            "Too many decomposed read operations for a given query.",
        ),
    ],
)
def test_the_refusals_ahead_of_the_key_refusals_of_a_filter(
    dynamodb_client, request, table, condition, parameters, message
):
    kwargs = {"Parameters": parameters} if parameters else {}
    statement = f"SELECT * FROM {_target(request, table)} WHERE {condition}"
    assert _message(dynamodb_client, statement, **kwargs) == message


@pytest.fixture(scope="module")
def otable(dynamodb_client):
    """A table keyed on string pk and sk, holding P/1, P/2, P/6 and P/x."""
    with _keyed_table(dynamodb_client, "S") as name:
        for sk in ["1", "2", "6", "x"]:
            dynamodb_client.put_item(TableName=name, Item={"pk": {"S": "P"}, "sk": {"S": sk}})
        yield name


@pytest.mark.parametrize(
    ("condition", "rows"),
    [
        # Measured 2026-11-12 (the statements run) and 2026-11-19 (these items
        # on this fixture).
        ("pk = 'P' AND NOT sk = '1' OR pk = 'P' AND sk = '2'", ["2", "6", "x"]),
        ("pk = 'P' AND sk <> '1' OR pk = 'P' AND sk = '2'", ["2", "6", "x"]),
        ("pk = 'P' AND NOT begins_with(sk, 'x') OR pk = 'P' AND sk = '2'", ["1", "2", "6"]),
        ("pk = 'P' AND NOT sk IN ['1', '3'] OR pk = 'P' AND sk = '2'", ["2", "6", "x"]),
        ("pk = 'P' AND NOT sk > '5' OR pk = 'P' AND sk = '2'", ["1", "2"]),
        ("pk = 'P' AND NOT (sk = '1') OR pk = 'P' AND sk = '2'", ["2", "6", "x"]),
        ("pk = 'P' OR pk = 'P' AND NOT sk = '1'", ["1", "2", "6", "x"]),
        # Measured 2026-12-20. Outside a NOT it splits the OR.
        ("pk = 'P' AND (sk <> '1' OR x = 0)", ["2", "6", "x"]),
    ],
)
def test_a_negated_sort_key_outside_an_or_kept_whole_runs(
    dynamodb_client, otable, condition, rows
):
    assert _sort_keys(dynamodb_client, otable, condition) == rows


@pytest.mark.parametrize(
    ("written", "condition", "extra"),
    [
        ("w3", "pk = 'a' AND pk = 'b' AND a = 1", {}),
        ("w4", "pk = 'a' AND pk = 'b'", {}),
        # Item 'a' exists, and the reason still holds no item.
        (
            "w5",
            "pk = 'a' AND pk = 'b' AND a = 1",
            {"ReturnValuesOnConditionCheckFailure": "ALL_OLD"},
        ),
    ],
    ids=["further-condition", "no-further-condition", "all-old"],
)
def test_an_exists_check_with_two_values_for_a_key_fails(
    dynamodb_client, htable, written, condition, extra
):
    dynamodb_client.put_item(TableName=htable, Item={"pk": {"S": written}})
    check = dict({"Statement": f'EXISTS(SELECT * FROM "{htable}" WHERE {condition})'}, **extra)
    update = f"UPDATE \"{htable}\" SET q = 3 WHERE pk = '{written}'"
    with pytest.raises(ClientError) as e:
        dynamodb_client.execute_transaction(TransactStatements=[check, {"Statement": update}])
    response = e.value.response
    assert response["Error"] == {
        "Code": "TransactionCanceledException",
        "Message": f"{CANCELLED} [ConditionalCheckFailed, None]",
    }
    assert response["CancellationReasons"] == [
        {"Code": "ConditionalCheckFailed", "Message": "The conditional request failed"},
        {"Code": "None"},
    ]
    item = dynamodb_client.get_item(
        TableName=htable, Key={"pk": {"S": written}}, ConsistentRead=True
    )["Item"]
    assert item == {"pk": {"S": written}}


@pytest.mark.parametrize(
    ("written", "condition"),
    [("w6", "pk = 'a' AND a = 2"), ("w7", "pk = 'a' AND pk = 'a' AND a = 2")],
    ids=["one-value", "one-value-twice"],
)
def test_a_failed_exists_check_returns_no_item_for_all_old(
    dynamodb_client, htable, written, condition
):
    dynamodb_client.put_item(TableName=htable, Item={"pk": {"S": written}})
    check = {
        "Statement": f'EXISTS(SELECT * FROM "{htable}" WHERE {condition})',
        "ReturnValuesOnConditionCheckFailure": "ALL_OLD",
    }
    update = f"UPDATE \"{htable}\" SET q = 3 WHERE pk = '{written}'"
    with pytest.raises(ClientError) as e:
        dynamodb_client.execute_transaction(TransactStatements=[check, {"Statement": update}])
    response = e.value.response
    assert response["Error"] == {
        "Code": "TransactionCanceledException",
        "Message": f"{CANCELLED} [ConditionalCheckFailed, None]",
    }
    # Item 'a' exists, and the reason holds no item.
    assert response["CancellationReasons"] == [
        {"Code": "ConditionalCheckFailed", "Message": "The conditional request failed"},
        {"Code": "None"},
    ]
    item = dynamodb_client.get_item(
        TableName=htable, Key={"pk": {"S": written}}, ConsistentRead=True
    )["Item"]
    assert item == {"pk": {"S": written}}


# ---- key value sizes ---------------------------------------------------------

BIG_HASH = "a" * 2049
BIG_RANGE = "a" * 1025


@pytest.mark.parametrize(
    "condition",
    [f"pk = '{BIG_HASH}'", f"pk = '{chr(0xE9) * 1025}'"],
    ids=["ascii", "two-byte"],
)
def test_a_partition_key_value_past_2048_bytes(dynamodb_client, htable, condition):
    statement = f'SELECT * FROM "{htable}" WHERE {condition}'
    assert _message(dynamodb_client, statement) == HASH_SIZE


def test_a_partition_key_parameter_past_2048_bytes(dynamodb_client, htable):
    statement = f'SELECT * FROM "{htable}" WHERE pk = ?'
    assert _message(dynamodb_client, statement, Parameters=[{"S": BIG_HASH}]) == HASH_SIZE


@pytest.mark.parametrize(
    ("condition", "message"),
    [
        (f"pk = 'a' AND sk = '{BIG_RANGE}'", RANGE_SIZE),
        (f"pk = 'a' AND sk > '{BIG_RANGE}'", RANGE_SIZE),
        (f"pk = 'a' AND sk BETWEEN 'a' AND '{BIG_RANGE}'", RANGE_SIZE),
        (f"pk = 'a' AND begins_with(sk, '{BIG_RANGE}')", RANGE_SIZE),
        (f"pk = '{BIG_HASH}' AND sk = '{BIG_RANGE}'", HASH_SIZE),
        (f"pk = '{BIG_HASH}'", HASH_SIZE),
    ],
    ids=["equal", "greater", "between", "begins-with", "both", "partition"],
)
def test_a_sort_key_value_past_1024_bytes(dynamodb_client, ctable, condition, message):
    statement = f'SELECT * FROM "{ctable}" WHERE {condition}'
    assert _message(dynamodb_client, statement) == message


@pytest.mark.parametrize(
    ("table", "condition"),
    [
        ("htable", f"pk = '{'a' * 2048}'"),
        ("ctable", f"pk = 'a' AND sk = '{'a' * 1024}'"),
        ("ctable", f"sk = '{BIG_RANGE}'"),
    ],
    ids=["hash-limit", "range-limit", "scan"],
)
def test_key_values_at_the_limit_or_outside_a_key_read_run(
    dynamodb_client, request, table, condition
):
    name = request.getfixturevalue(table)
    assert _items(dynamodb_client, f'SELECT * FROM "{name}" WHERE {condition}') == []


def test_a_long_value_in_a_scan_condition_on_the_partition_key_runs(dynamodb_client, htable):
    items = _items(dynamodb_client, f"SELECT * FROM \"{htable}\" WHERE pk > '{BIG_HASH}'")
    assert all(i["pk"]["S"] > BIG_HASH for i in items)


@pytest.mark.parametrize(
    "condition",
    [f"pk IN ['a', '{BIG_HASH}']", f"pk = 'a' OR pk = '{BIG_HASH}'"],
    ids=["in", "or"],
)
def test_several_disjuncts_return_the_other_items_before_the_size_check(
    dynamodb_client, htable, condition
):
    response = dynamodb_client.execute_statement(
        Statement=f'SELECT * FROM "{htable}" WHERE {condition}'
    )
    assert [i["pk"] for i in response["Items"]] == [{"S": "a"}]
    assert "NextToken" in response


BIG_Z = "z" * 2049


# Measured 2026-12-20. A key attribute in the filter of a disjunct is refused
# ahead of its key value sizes: at once, and on the page that visits it.
@pytest.mark.parametrize(
    "condition",
    [
        f"pk = '{BIG_Z}' AND (NOT sk = 'r1' OR a = 'x')",
        f"pk = 'p' AND sk = '{'z' * 1025}' AND (NOT sk = 'r1' OR a = 'x')",
        f"pk = '{BIG_Z}' AND sk = samesk",
        f"pk = 'p' AND sk = '{'z' * 1025}' AND samesk = sk",
        f"(pk = '{BIG_Z}' AND sk = samesk) OR (pk = '{'y' * 2049}' AND sk = samesk)",
    ],
    ids=["hash-negated-key", "range-negated-key", "hash", "range", "every-disjunct"],
)
def test_a_key_attribute_in_the_filter_comes_before_the_key_sizes(
    dynamodb_client, ixtable, condition
):
    statement = f'SELECT * FROM "{ixtable}" WHERE {condition}'
    assert _message(dynamodb_client, statement) == FILTER_KEY.format("sk")


@pytest.mark.parametrize(
    "condition",
    [
        f"(pk = '{BIG_Z}' AND sk = samesk) OR pk = 'q'",
        f"(pk = '{BIG_Z}' AND (NOT sk = 'r1' OR a = 'x')) OR pk = 'q'",
    ],
    ids=["key-and-path", "negated-key"],
)
def test_a_disjunct_past_the_size_limit_held_back_gets_the_filter_refusal(
    dynamodb_client, ixtable, condition
):
    statement = f'SELECT * FROM "{ixtable}" WHERE {condition}'
    first = dynamodb_client.execute_statement(Statement=statement)
    assert [(i["pk"]["S"], i["sk"]["S"]) for i in first["Items"]] == [("q", "r1")]
    later = _message(dynamodb_client, statement, NextToken=first["NextToken"])
    assert later == FILTER_KEY.format("sk")


@pytest.mark.parametrize(
    "template",
    [
        "SELECT * FROM \"{t}\" WHERE pk = '{v}'",
        "UPDATE \"{t}\" SET q = 1 WHERE pk = '{v}'",
        "DELETE FROM \"{t}\" WHERE pk = '{v}'",
        "INSERT INTO \"{t}\" VALUE {{'pk': '{v}'}}",
    ],
    ids=["select", "update", "delete", "insert"],
)
def test_a_batch_key_value_past_its_size_limit_names_the_table(
    dynamodb_client, htable, template
):
    statement = template.format(t=htable, v=BIG_HASH)
    assert _batch_entries(dynamodb_client, statement) == [
        {"Error": {"Code": "ValidationError", "Message": HASH_SIZE}, "TableName": htable}
    ]


# ---- a projected call through a missing index --------------------------------


@pytest.mark.parametrize(
    ("statement", "position"),
    [
        ("SELECT COUNT(*) FROM \"{t}\".\"nope\"", "1:8:5"),
        ("SELECT COUNT(*) FROM \"{t}\".\"nope\" WHERE pk = 'a'", "1:8:5"),
        ("SELECT COUNT(*) FROM \"{t}\".\"nope\" WHERE pk = 1e126", "1:8:5"),
        ("SELECT a, COUNT(*) FROM \"{t}\".\"nope\"", "1:11:5"),
        ("SELECT size(a) FROM \"{t}\".\"nope\"", "1:8:4"),
        ("SELECT COUNT(a) FROM \"{t}\".\"nope\"", "1:8:5"),
        ("SELECT count(*) FROM \"{t}\".\"nope\"", "1:8:5"),
        ("SELECT\nCOUNT(*) FROM \"{t}\".\"nope\"", "2:1:5"),
    ],
)
def test_a_projected_call_is_refused_before_the_index_lookup(
    dynamodb_client, htable, statement, position
):
    message = _message(dynamodb_client, statement.format(t=htable))
    assert message == f"Unexpected path component at {position}"


# ---- a path into a key attribute in the WHERE of a write ---------------------
#
# Measured 2026-11-05. A condition that tests a path into a key attribute
# against values (a comparison either way round, BETWEEN, IN, begins_with,
# contains, attribute_type, an IS type test, one of these compared with a
# boolean) is refused naming the key, in statement order with the refusal
# of two values for one key, ahead of the full key and the key type. Any
# other condition with a path into a key attribute (OR, NOT, a function of
# the path, IS MISSING, the path compared with a path) is refused later,
# after the key type and the SET of a key attribute, with "Key:" before the
# name, which is the sort key when a path into it is among the conditions.

KEY_PATH_CONDITION = (
    "Key attributes must be scalars; list random access '[]' and map lookup '.' are not "
    "allowed: Key: {}"
)
FULL_KEY = "Where clause does not contain a mandatory equality on all key attributes"
KEY_UPDATE = (
    "One or more parameter values were invalid: Cannot update attribute pk. This attribute "
    "is part of the key"
)


def _write_item(client, table):
    """The partition key of a fresh item k/b with x = 0."""
    pk = f"w-{uuid.uuid4().hex[:8]}"
    client.put_item(
        TableName=table, Item={"pk": {"S": pk}, "sk": {"S": "b"}, "x": {"N": "0"}}
    )
    return pk


def _stored_x(client, table, pk):
    item = client.get_item(
        TableName=table, Key={"pk": {"S": pk}, "sk": {"S": "b"}}, ConsistentRead=True
    )["Item"]
    return item["x"]["N"]


@pytest.mark.parametrize(
    ("template", "key"),
    [
        ("DELETE FROM {t} WHERE pk = '{k}' AND sk = 'b' AND pk.c = 1", "pk"),
        ("UPDATE {t} SET x = 1 WHERE pk = '{k}' AND sk = 'b' AND sk[0] = 'z'", "sk"),
        ("UPDATE {t} SET x = 1 WHERE pk = '{k}' AND sk = 'b' AND 1 = pk.c", "pk"),
        ("UPDATE {t} SET x = 1 WHERE pk = '{k}' AND sk = 'b' AND pk.c <> 1", "pk"),
        ("UPDATE {t} SET x = 1 WHERE pk = '{k}' AND sk = 'b' AND pk.c BETWEEN 1 AND 2", "pk"),
        ("UPDATE {t} SET x = 1 WHERE pk = '{k}' AND sk = 'b' AND pk.c IN [1]", "pk"),
        ("UPDATE {t} SET x = 1 WHERE pk = '{k}' AND sk = 'b' AND begins_with(pk.c, 'x')", "pk"),
        ("UPDATE {t} SET x = 1 WHERE pk = '{k}' AND sk = 'b' AND contains(pk.c, 'x')", "pk"),
        ("UPDATE {t} SET x = 1 WHERE pk = '{k}' AND sk = 'b' AND pk.c IS NULL", "pk"),
        ("UPDATE {t} SET x = 1 WHERE pk = '{k}' AND sk = 'b' AND pk.c = 1 = false", "pk"),
        ("UPDATE {t} SET x = 1 WHERE pk = '{k}' AND sk = 'b' AND (pk.c = 1)", "pk"),
        ("UPDATE {t} SET x = 1 WHERE pk = '{k}' AND sk = 'b' AND pk['c'] = 1", "pk"),
        ("UPDATE {t} SET x = 1 WHERE pk = '{k}' AND pk.c = 1", "pk"),
        ("UPDATE {t} SET x = 1 WHERE pk = 1 AND sk = 'b' AND pk.c = 1", "pk"),
        ("UPDATE {t} SET x = 1 WHERE pk = '{k}' AND sk = 1 AND sk.c = 1", "sk"),
        ("UPDATE {t} SET x = 1 WHERE pk = '{k}' AND sk = 'b' AND sk.c = 1 AND pk.d = 1", "sk"),
        ("UPDATE {t} SET x = 1 WHERE pk = '{k}' AND sk = 'b' AND NOT pk.c = 1 AND sk.d = 1", "sk"),
        ("UPDATE {t} SET x = 1 WHERE pk = '{k}' AND sk = 'b' AND pk.c = 1 AND pk = 'zz'", "pk"),
    ],
    ids=[
        "delete-map-lookup",
        "update-list-index",
        "value-on-the-left",
        "not-equal",
        "between",
        "in",
        "begins-with",
        "contains",
        "is-null",
        "compared-with-false",
        "in-parentheses",
        "subscript",
        "ahead-of-the-full-key",
        "ahead-of-the-key-type",
        "ahead-of-the-sort-key-type",
        "first-in-statement-order",
        "ahead-of-a-later-refusal",
        "ahead-of-a-later-second-value",
    ],
)
def test_a_write_refuses_a_path_into_a_key_tested_against_values(
    dynamodb_client, ctable, template, key
):
    pk = _write_item(dynamodb_client, ctable)
    statement = template.format(t=f'"{ctable}"', k=pk)
    assert _message(dynamodb_client, statement) == SCALAR_KEY.format(key)
    assert _stored_x(dynamodb_client, ctable, pk) == "0"


def test_a_second_value_for_a_key_ahead_of_a_path_into_one(dynamodb_client, ctable):
    pk = _write_item(dynamodb_client, ctable)
    statement = (
        f"UPDATE \"{ctable}\" SET x = 1 WHERE pk = '{pk}' AND pk = 'zz' AND sk = 'b' "
        "AND sk.c = 1"
    )
    assert _message(dynamodb_client, statement) == MULTIPLE.format("pk")
    assert _stored_x(dynamodb_client, ctable, pk) == "0"


@pytest.mark.parametrize(
    ("template", "key"),
    [
        ("UPDATE {t} SET x = 1 WHERE pk = '{k}' AND sk = 'b' AND (a = 1 OR pk.c = 1)", "pk"),
        ("UPDATE {t} SET x = 1 WHERE pk = '{k}' AND sk = 'b' AND NOT pk.c = 1", "pk"),
        ("UPDATE {t} SET x = 1 WHERE pk = '{k}' AND sk = 'b' AND attribute_exists(pk.c)", "pk"),
        ("UPDATE {t} SET x = 1 WHERE pk = '{k}' AND sk = 'b' AND size(sk.c) > 1", "sk"),
        ("UPDATE {t} SET x = 1 WHERE pk = '{k}' AND sk = 'b' AND pk.c IS MISSING", "pk"),
        ("UPDATE {t} SET x = 1 WHERE pk = '{k}' AND sk = 'b' AND pk.c IS NOT NULL", "pk"),
        ("UPDATE {t} SET x = 1 WHERE pk = '{k}' AND sk = 'b' AND pk.c NOT IN [1]", "pk"),
        ("UPDATE {t} SET x = 1 WHERE pk = '{k}' AND sk = 'b' AND pk.c IN [a]", "pk"),
        ("UPDATE {t} SET x = 1 WHERE pk = '{k}' AND sk = 'b' AND pk.c = a", "pk"),
        ("DELETE FROM {t} WHERE pk = '{k}' AND sk = 'b' AND NOT pk.c = 1", "pk"),
        (
            "UPDATE {t} SET x = 1 WHERE pk = '{k}' AND sk = 'b' AND NOT pk.c = 1 AND NOT sk.d = 1",
            "sk",
        ),
        ("UPDATE {t} SET x = 1 WHERE pk = '{k}' AND sk = 'b' AND pk.c = sk.d", "sk"),
        ("UPDATE {t} SET x = 1 WHERE pk = '{k}' AND sk = 'b' AND (pk.c = 1 OR sk = 'b')", "pk"),
    ],
    ids=[
        "or",
        "not",
        "attribute-exists",
        "size",
        "is-missing",
        "is-not-null",
        "not-in",
        "in-with-a-path",
        "compared-with-a-path",
        "delete",
        "the-sort-key-anywhere",
        "the-sort-key-in-one-condition",
        "a-bare-sort-key",
    ],
)
def test_a_write_refuses_a_path_into_a_key_in_its_condition(
    dynamodb_client, ctable, template, key
):
    pk = _write_item(dynamodb_client, ctable)
    statement = template.format(t=f'"{ctable}"', k=pk)
    assert _message(dynamodb_client, statement) == KEY_PATH_CONDITION.format(key)
    assert _stored_x(dynamodb_client, ctable, pk) == "0"


@pytest.mark.parametrize(
    ("template", "message"),
    [
        ("UPDATE {t} SET x = 1 WHERE pk = '{k}' AND NOT pk.c = 1", FULL_KEY),
        ("UPDATE {t} SET x = 1 WHERE pk = 1 AND sk = 'b' AND NOT pk.c = 1", KEY_TYPE.format("pk")),
        ("UPDATE {t} SET pk = 'z' WHERE pk = '{k}' AND sk = 'b' AND NOT pk.c = 1", KEY_UPDATE),
        (
            "UPDATE {t} SET x = 1 WHERE pk = '{k}' AND sk = 'b' AND NOT pk.c = 1 AND sk = 'zz'",
            MULTIPLE.format("sk"),
        ),
    ],
    ids=["full-key", "key-type", "set-of-a-key", "second-value"],
)
def test_the_refusals_ahead_of_a_path_into_a_key_in_a_condition(
    dynamodb_client, ctable, template, message
):
    pk = _write_item(dynamodb_client, ctable)
    statement = template.format(t=f'"{ctable}"', k=pk)
    assert _message(dynamodb_client, statement) == message
    assert _stored_x(dynamodb_client, ctable, pk) == "0"


@pytest.mark.parametrize(
    "template",
    [
        "DELETE FROM {t} WHERE pk = '{k}' AND sk = 'b' AND NOT pk.c = 1",
        "UPDATE {t} SET x = 1 WHERE pk = '{k}' AND sk = 'b' AND NOT pk.c = 1",
    ],
    ids=["delete", "update"],
)
def test_a_path_into_a_key_in_a_condition_is_refused_for_a_missing_item(
    dynamodb_client, ctable, template
):
    statement = template.format(t=f'"{ctable}"', k=f"w-absent-{uuid.uuid4().hex[:8]}")
    assert _message(dynamodb_client, statement) == KEY_PATH_CONDITION.format("pk")


def test_a_batch_names_the_table_only_for_a_path_in_the_condition(dynamodb_client, ctable):
    first = _write_item(dynamodb_client, ctable)
    second = _write_item(dynamodb_client, ctable)
    t = f'"{ctable}"'
    responses = dynamodb_client.batch_execute_statement(
        Statements=[
            {"Statement": f"UPDATE {t} SET x = 1 WHERE pk = '{first}' AND sk = 'b' AND pk.c = 1"},
            {
                "Statement": (
                    f"UPDATE {t} SET x = 1 WHERE pk = '{second}' AND sk = 'b' AND NOT pk.c = 1"
                )
            },
        ]
    )["Responses"]
    assert responses == [
        {"Error": {"Code": "ValidationError", "Message": SCALAR_KEY.format("pk")}},
        {
            "Error": {"Code": "ValidationError", "Message": KEY_PATH_CONDITION.format("pk")},
            "TableName": ctable,
        },
    ]
    assert _stored_x(dynamodb_client, ctable, first) == "0"
    assert _stored_x(dynamodb_client, ctable, second) == "0"


# Measured 2026-11-05. In a batch, a write that tests a path into a key
# attribute against values counts neither as a write nor in the check for
# two statements on one item. A write with a path into a key attribute among
# its other conditions counts as a write, and not in that check.

MIXED = "Read and write requests together in the same batch is not supported."


def test_a_batch_leaves_a_path_into_a_key_tested_against_values_out_of_its_checks(
    dynamodb_client, ctable
):
    first = _write_item(dynamodb_client, ctable)
    second = _write_item(dynamodb_client, ctable)
    t = f'"{ctable}"'
    read = {"Statement": f"SELECT x FROM {t} WHERE pk = '{first}' AND sk = 'b'"}
    refused = {
        "Statement": f"UPDATE {t} SET x = 1 WHERE pk = '{second}' AND sk = 'b' AND pk.c = 1"
    }
    again = {"Statement": f"UPDATE {t} SET x = 2 WHERE pk = '{second}' AND sk = 'b'"}
    refusal = {"Error": {"Code": "ValidationError", "Message": SCALAR_KEY.format("pk")}}
    responses = dynamodb_client.batch_execute_statement(Statements=[read, refused])["Responses"]
    assert responses == [{"TableName": ctable, "Item": {"x": {"N": "0"}}}, refusal]
    responses = dynamodb_client.batch_execute_statement(Statements=[refused, again])["Responses"]
    assert responses == [refusal, {"TableName": ctable}]
    assert _stored_x(dynamodb_client, ctable, second) == "2"


@pytest.mark.parametrize(
    "template",
    [
        "UPDATE {t} SET x = 1 WHERE pk = '{k}' AND sk = 'b' AND NOT pk.c = 1",
        "DELETE FROM {t} WHERE pk = '{k}' AND sk = 'b' AND NOT pk.c = 1",
    ],
    ids=["update", "delete"],
)
def test_a_batch_counts_a_path_into_a_key_in_a_condition_as_a_write_of_no_item(
    dynamodb_client, ctable, template
):
    first = _write_item(dynamodb_client, ctable)
    second = _write_item(dynamodb_client, ctable)
    t = f'"{ctable}"'
    read = {"Statement": f"SELECT * FROM {t} WHERE pk = '{first}' AND sk = 'b'"}
    refused = {"Statement": template.format(t=t, k=second)}
    with pytest.raises(ClientError) as e:
        dynamodb_client.batch_execute_statement(Statements=[read, refused])
    assert e.value.response["Error"] == {"Code": "ValidationException", "Message": MIXED}
    again = {"Statement": f"UPDATE {t} SET x = 2 WHERE pk = '{second}' AND sk = 'b'"}
    refusal = {
        "Error": {"Code": "ValidationError", "Message": KEY_PATH_CONDITION.format("pk")},
        "TableName": ctable,
    }
    for statements, answers in (
        ([refused, again], [refusal, {"TableName": ctable}]),
        ([again, refused], [{"TableName": ctable}, refusal]),
    ):
        responses = dynamodb_client.batch_execute_statement(Statements=statements)["Responses"]
        assert responses == answers
    assert _stored_x(dynamodb_client, ctable, second) == "2"


@pytest.mark.parametrize(
    ("template", "reason"),
    [
        ("UPDATE {t} SET x = 1 WHERE pk = '{k}' AND sk = 'b' AND pk.c = 1", KEY_SCHEMA_MISMATCH),
        ("DELETE FROM {t} WHERE pk = '{k}' AND sk = 'b' AND sk[0] = 'z'", KEY_SCHEMA_MISMATCH),
        (
            "UPDATE {t} SET x = 1 WHERE pk = '{k}' AND sk = 'b' AND NOT pk.c = 1",
            {"Code": "ValidationError", "Message": KEY_PATH_CONDITION.format("pk")},
        ),
    ],
    ids=["update-tested-against-a-value", "delete-tested-against-a-value", "in-the-condition"],
)
def test_a_transaction_write_with_a_path_into_a_key_is_cancelled(
    dynamodb_client, ctable, template, reason
):
    pk = _write_item(dynamodb_client, ctable)
    statement = template.format(t=f'"{ctable}"', k=pk)
    with pytest.raises(ClientError) as e:
        dynamodb_client.execute_transaction(TransactStatements=[{"Statement": statement}])
    response = e.value.response
    assert response["Error"] == {
        "Code": "TransactionCanceledException",
        "Message": f"{CANCELLED} [ValidationError]",
    }
    assert response["CancellationReasons"] == [reason]
    assert _stored_x(dynamodb_client, ctable, pk) == "0"


def test_an_exists_check_with_a_path_into_a_key(dynamodb_client, ctable):
    pk = _write_item(dynamodb_client, ctable)
    t = f'"{ctable}"'
    update = {"Statement": f"UPDATE {t} SET x = 1 WHERE pk = '{pk}' AND sk = 'b'"}
    against_a_value = {
        "Statement": f"EXISTS(SELECT * FROM {t} WHERE pk = '{pk}' AND sk = 'b' AND pk.c = 1)"
    }
    assert _transaction_message(dynamodb_client, [update, against_a_value]) == (
        "Validation failed in TransactStatements[1]: " + SCALAR_KEY.format("pk")
    )
    in_the_condition = {
        "Statement": f"EXISTS(SELECT * FROM {t} WHERE pk = '{pk}' AND sk = 'b' AND NOT pk.c = 1)"
    }
    with pytest.raises(ClientError) as e:
        dynamodb_client.execute_transaction(TransactStatements=[update, in_the_condition])
    response = e.value.response
    assert response["Error"]["Message"] == f"{CANCELLED} [None, ValidationError]"
    assert response["CancellationReasons"] == [
        {"Code": "None"},
        {"Code": "ValidationError", "Message": KEY_PATH_CONDITION.format("pk")},
    ]
    assert _stored_x(dynamodb_client, ctable, pk) == "0"


def _transaction_message(client, statements):
    with pytest.raises(ClientError) as e:
        client.execute_transaction(TransactStatements=statements)
    err = e.value.response["Error"]
    assert err["Code"] == "ValidationException", err
    return err["Message"]


# ---- a path into a key attribute beside the refusals of an UPDATE ------------
#
# Measured 2026-11-05 on a table with the index gsi on the string attributes
# g and gs. An UPDATE whose WHERE reads a path into a key attribute among its
# other conditions is first refused as its UpdateItem request is: for a SET
# or REMOVE of a key attribute, then for a value of the wrong type given to an
# index key, whether or not the item exists. An index key given the value of
# another attribute is checked on the written item, so the path into the key
# is refused first. In ExecuteTransaction a member has the first of these as
# its reason, and each member has its own reason.

INDEX_KEY_TYPE = (
    "One or more parameter values were invalid: Type mismatch for Index Key {} Expected: S "
    "Actual: N IndexName: gsi"
)
UPDATE_OF_A_KEY = (
    "One or more parameter values were invalid: Cannot update attribute {}. This attribute "
    "is part of the key"
)
_IN_THE_CONDITION = " AND NOT pk.c = 1"


@pytest.fixture(scope="module")
def itable(dynamodb_client):
    """A table keyed on string pk and sk, with the index gsi on string g and gs."""
    with gsi.gsi_table(dynamodb_client, "extenddb-test-keypath-gsi") as name:
        yield name


@pytest.mark.parametrize(
    ("template", "parameters", "message"),
    [
        (
            "UPDATE {t} SET g = 1 WHERE pk = '{k}' AND sk = 'b'" + _IN_THE_CONDITION,
            None,
            INDEX_KEY_TYPE.format("g"),
        ),
        (
            "UPDATE {t} SET g = 1 WHERE pk = '{k}' AND sk = 'b' AND NOT sk.c = 1",
            None,
            INDEX_KEY_TYPE.format("g"),
        ),
        (
            "UPDATE {t} SET gs = 1 WHERE pk = '{k}' AND sk = 'b'" + _IN_THE_CONDITION,
            None,
            INDEX_KEY_TYPE.format("gs"),
        ),
        (
            "UPDATE {t} SET g = ? WHERE pk = '{k}' AND sk = 'b'" + _IN_THE_CONDITION,
            [{"N": "1"}],
            INDEX_KEY_TYPE.format("g"),
        ),
        (
            "UPDATE {t} SET g = 1 WHERE pk = '{n}' AND sk = 'b'" + _IN_THE_CONDITION,
            None,
            INDEX_KEY_TYPE.format("g"),
        ),
        (
            "UPDATE {t} SET g = 1 WHERE pk = '{k}' AND sk = 'b'" + _IN_THE_CONDITION
            + " RETURNING ALL NEW *",
            None,
            INDEX_KEY_TYPE.format("g"),
        ),
        (
            "UPDATE {t} SET pk = 'z' WHERE pk = '{k}' AND sk = 'b'" + _IN_THE_CONDITION,
            None,
            UPDATE_OF_A_KEY.format("pk"),
        ),
        (
            "UPDATE {t} REMOVE sk WHERE pk = '{k}' AND sk = 'b'" + _IN_THE_CONDITION,
            None,
            UPDATE_OF_A_KEY.format("sk"),
        ),
        (
            "UPDATE {t} SET g = 1, pk = 'z' WHERE pk = '{k}' AND sk = 'b'" + _IN_THE_CONDITION,
            None,
            UPDATE_OF_A_KEY.format("pk"),
        ),
        (
            "UPDATE {t} SET g = 1 WHERE pk = '{k}' AND sk = 'b'",
            None,
            INDEX_KEY_TYPE.format("g"),
        ),
        (
            "UPDATE {t} SET g = 'v' WHERE pk = '{k}' AND sk = 'b'" + _IN_THE_CONDITION,
            None,
            KEY_PATH_CONDITION.format("pk"),
        ),
        (
            "UPDATE {t} SET g = a WHERE pk = '{k}' AND sk = 'b'" + _IN_THE_CONDITION,
            None,
            KEY_PATH_CONDITION.format("pk"),
        ),
        (
            "UPDATE {t} SET x = 1 WHERE pk = '{k}' AND sk = 'b'" + _IN_THE_CONDITION,
            None,
            KEY_PATH_CONDITION.format("pk"),
        ),
        (
            "UPDATE {t} SET g = 1 WHERE pk = '{k}' AND sk = 'b' AND pk.c = 1",
            None,
            SCALAR_KEY.format("pk"),
        ),
    ],
    ids=[
        "index-key-type",
        "index-key-type-and-a-path-into-the-sort-key",
        "index-sort-key-type",
        "index-key-type-from-a-parameter",
        "index-key-type-on-a-missing-item",
        "index-key-type-with-returning",
        "set-of-a-key",
        "remove-of-the-sort-key",
        "set-of-a-key-ahead-of-an-index-key-type",
        "index-key-type-alone",
        "index-key-of-the-right-type",
        "index-key-from-another-attribute",
        "a-path-into-a-key-alone",
        "a-path-into-a-key-tested-against-a-value",
    ],
)
def test_the_update_refusals_ahead_of_a_path_into_a_key(
    dynamodb_client, itable, template, parameters, message
):
    pk = gsi.put(dynamodb_client, itable, f"kp-{uuid.uuid4().hex[:6]}")
    absent = f"{pk}-absent"
    statement = template.format(t=f'"{itable}"', k=pk, n=absent)
    kwargs = {"Parameters": parameters} if parameters else {}
    assert _message(dynamodb_client, statement, **kwargs) == message
    assert gsi.get(dynamodb_client, itable, pk) == gsi.item(pk)
    assert gsi.get(dynamodb_client, itable, absent) is None


def _validation_error(message):
    return {"Code": "ValidationError", "Message": message}


_SET_INDEX_KEY = "UPDATE {t} SET g = 1 WHERE pk = '{k}' AND sk = 'b'"
_SET_INDEX_KEY_IN_THE_CONDITION = _SET_INDEX_KEY + _IN_THE_CONDITION
_INTO_A_KEY = "UPDATE {t} SET x = 1 WHERE pk = '{j}' AND sk = 'b'" + _IN_THE_CONDITION
_INDEX_REASON = _validation_error(INDEX_KEY_TYPE.format("g"))
_INTO_A_KEY_REASON = _validation_error(KEY_PATH_CONDITION.format("pk"))


@pytest.mark.parametrize(
    ("templates", "reasons"),
    [
        ([_SET_INDEX_KEY_IN_THE_CONDITION], [_INDEX_REASON]),
        ([_SET_INDEX_KEY_IN_THE_CONDITION.replace("{k}", "{n}")], [_INDEX_REASON]),
        (
            ["UPDATE {t} SET pk = 'z' WHERE pk = '{k}' AND sk = 'b'" + _IN_THE_CONDITION],
            [_validation_error(UPDATE_OF_A_KEY.format("pk"))],
        ),
        (
            ["UPDATE {t} SET g = 1, pk = 'z' WHERE pk = '{k}' AND sk = 'b'" + _IN_THE_CONDITION],
            [_validation_error(UPDATE_OF_A_KEY.format("pk"))],
        ),
        (
            ["UPDATE {t} SET g = a WHERE pk = '{k}' AND sk = 'b'" + _IN_THE_CONDITION],
            [_INTO_A_KEY_REASON],
        ),
        ([_SET_INDEX_KEY], [_INDEX_REASON]),
        ([_INTO_A_KEY], [_INTO_A_KEY_REASON]),
        ([_SET_INDEX_KEY, _INTO_A_KEY], [_INDEX_REASON, _INTO_A_KEY_REASON]),
        ([_INTO_A_KEY, _SET_INDEX_KEY], [_INTO_A_KEY_REASON, _INDEX_REASON]),
        (
            ["UPDATE {t} SET x = 2 WHERE pk = '{j}' AND sk = 'b'",
             _SET_INDEX_KEY_IN_THE_CONDITION],
            [{"Code": "None"}, _INDEX_REASON],
        ),
        (
            [_SET_INDEX_KEY_IN_THE_CONDITION,
             _SET_INDEX_KEY_IN_THE_CONDITION.replace("{k}", "{j}")],
            [_INDEX_REASON, _INDEX_REASON],
        ),
        (
            [_SET_INDEX_KEY,
             "DELETE FROM {t} WHERE pk = '{j}' AND sk = 'b'" + _IN_THE_CONDITION],
            [_INDEX_REASON, _INTO_A_KEY_REASON],
        ),
        (
            [_SET_INDEX_KEY,
             "EXISTS(SELECT * FROM {t} WHERE pk = '{j}' AND sk = 'b'" + _IN_THE_CONDITION + ")"],
            [_INDEX_REASON, _INTO_A_KEY_REASON],
        ),
        (
            ["INSERT INTO {t} VALUE {{'pk': '{n}', 'sk': 'b', 'g': 1}}", _INTO_A_KEY],
            [_INDEX_REASON, _INTO_A_KEY_REASON],
        ),
    ],
    ids=[
        "index-key-type",
        "index-key-type-on-a-missing-item",
        "set-of-a-key",
        "set-of-a-key-ahead-of-an-index-key-type",
        "index-key-from-another-attribute",
        "index-key-type-alone",
        "a-path-into-a-key-alone",
        "index-key-type-then-a-path-into-a-key",
        "a-path-into-a-key-then-index-key-type",
        "update-then-index-key-type",
        "index-key-type-in-two-members",
        "index-key-type-then-a-delete",
        "index-key-type-then-an-exists-check",
        "insert-index-key-type-then-a-path-into-a-key",
    ],
)
def test_a_transaction_member_has_the_update_refusal_ahead_of_a_path_into_a_key(
    dynamodb_client, itable, templates, reasons
):
    run = uuid.uuid4().hex[:6]
    first = gsi.put(dynamodb_client, itable, f"kpt-{run}-k")
    second = gsi.put(dynamodb_client, itable, f"kpt-{run}-j")
    absent = f"{first}-absent"
    statements = [
        {"Statement": t.format(t=f'"{itable}"', k=first, j=second, n=absent)} for t in templates
    ]
    with pytest.raises(ClientError) as e:
        dynamodb_client.execute_transaction(TransactStatements=statements)
    response = e.value.response
    codes = ", ".join(reason["Code"] for reason in reasons)
    assert response["Error"] == {
        "Code": "TransactionCanceledException",
        "Message": f"{CANCELLED} [{codes}]",
    }
    assert response["CancellationReasons"] == reasons
    assert gsi.get(dynamodb_client, itable, first) == gsi.item(first)
    assert gsi.get(dynamodb_client, itable, second) == gsi.item(second)
    assert gsi.get(dynamodb_client, itable, absent) is None
