# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""Batch operations: BatchGetItem, BatchWriteItem.

Covers single-table and cross-table batches, error paths, limits,
unprocessed items, and composite key tables.
"""

from __future__ import annotations

import json
import re

import pytest
from botocore import xform_name
from botocore.exceptions import ClientError

from helpers import unique_name

# The clause of a BatchGetItem count outside its bound: the keys of a table,
# or the tables of RequestItems. Each test gives the path and the bound. In
# every answer measured on 2026-11-20, DynamoDB listed the table count clause
# first when it was over the limit, then the table clauses in an order that
# changed from one send to the next, at most MAX_CLAUSES in all. BatchGetItem
# kept that form on 2026-11-25 and 2026-12-02.
CLAUSE = "Value at '{}' failed to satisfy constraint: Member must have length {}"
MAX_CLAUSES = 10

# DynamoDB refuses a BatchWriteItem outside its counts in at most two clauses
# at 'requestItems', each quoting the whole request map: COUNT_25 for more
# than 25 tables, then MAP_VALUE for the tables with no request or more than
# 25 (measured 2026-11-25, 2026-11-27, 2026-11-30 and 2026-12-02). It prints
# each request with its fields or, on some sends, as object hashes, and it
# lists the tables in an order of its own. Against DynamoDB the test checks
# the text outside the quoted maps byte for byte and that each map names
# every table. ExtendDB lists the tables in name order and prints each
# request as the word WriteRequest.
COUNT_25 = "Member must have length less than or equal to 25"
MAP_VALUE = (
    "Map value must satisfy constraint: [Member must have length less than or "
    "equal to 25, Member must have length greater than or equal to 1]"
)


def _assert_clauses(message: str, clauses: list[str], count: str | None = None) -> None:
    """The message lists `count` first when given, then clauses of `clauses` in
    any order, each once, MAX_CLAUSES in all at most."""
    n = min(len(clauses) + (count is not None), MAX_CLAUSES)
    head, _, rest = message.partition(": ")
    assert head == f"{n} validation error{'s' if n > 1 else ''} detected", message
    listed = rest.split("; ")
    assert len(listed) == n, message
    if count is not None:
        assert listed.pop(0) == count, message
    assert len(set(listed)) == len(listed) and set(listed) <= set(clauses), message


def _assert_quoted(message: str, names, constraints: list[str]) -> None:
    """DynamoDB's message lists one clause for each of `constraints`, in order,
    each quoting the whole request map, which names each of `names`."""
    n = len(constraints)
    head = f"{n} validation error{'s' if n > 1 else ''} detected: "
    pattern = "; ".join(
        r"Value '\{((?:(?!' at ).)*)\}' at 'requestItems' failed to satisfy constraint: "
        + re.escape(c)
        for c in constraints
    )
    match = re.fullmatch(re.escape(head) + pattern, message, re.DOTALL)
    assert match, message
    assert all(f"{name}=" in quoted for quoted in match.groups() for name in names), message


def _assert_write_refusal(
    message: str, request_items: dict, constraints: list[str], is_extenddb: bool
) -> None:
    """The message refuses `request_items` with one clause for each of
    `constraints`, in order, each quoting the whole request map."""
    if not is_extenddb:
        _assert_quoted(message, request_items, constraints)
        return
    n = len(constraints)
    quoted = ", ".join(
        f"{name}=[{', '.join(['WriteRequest'] * len(reqs))}]"
        for name, reqs in sorted(request_items.items())
    )
    assert message == f"{n} validation error{'s' if n > 1 else ''} detected: " + "; ".join(
        f"Value '{{{quoted}}}' at 'requestItems' failed to satisfy constraint: {c}"
        for c in constraints
    )


def _puts(n: int) -> list[dict]:
    return [{"PutRequest": {"Item": {"pk": {"S": f"k{i}"}}}} for i in range(n)]


def _counts(n: int, empty: range | set[int], big: int | None = None, over: int = 101) -> list[int]:
    """n counts of one, except none at the indexes of `empty` and `over` at `big`."""
    return [0 if i in empty else over if i == big else 1 for i in range(n)]


def _writes(n: int, empty: range | set[int], big: int | None = None) -> list[tuple]:
    """n tables of one put, except none at `empty` and 26 at `big`."""
    return [("tbl", _puts(c)) for c in _counts(n, empty, big, 26)]


def _raw_batch(client, operation: str, request_items: dict):
    """`operation` with `request_items` sent as written. botocore cannot
    serialize a table value of another JSON type, so the request's JSON is put
    in place before the request is signed."""
    payload = json.dumps({"RequestItems": request_items}).encode()

    def swap(params, **_kwargs):
        params["body"] = payload

    event = f"before-call.dynamodb.{operation}"
    client.meta.events.register(event, swap, unique_id="batch-raw-body")
    try:
        return getattr(client, xform_name(operation))(RequestItems={})
    finally:
        client.meta.events.unregister(event, unique_id="batch-raw-body")


NESTED_PUT = {
    "PutRequest": {
        "Item": {
            "pk": {"S": "nested"},
            "doc": {"M": {"inner": {"L": [{"S": "a"}, {"NULL": True}]}}},
        }
    }
}
DELETES = [{"DeleteRequest": {"Key": {"pk": {"S": f"d{i}"}}}} for i in range(26)]


class TestBatchWriteItem:
    """BatchWriteItem API tests."""

    def test_batch_write_puts(self, table_factory, dynamodb_client):
        """Put multiple items in a single batch."""
        name = table_factory()
        dynamodb_client.batch_write_item(
            RequestItems={
                name: [
                    {"PutRequest": {"Item": {"pk": {"S": f"k{i}"}, "v": {"N": str(i)}}}}
                    for i in range(5)
                ]
            }
        )
        for i in range(5):
            resp = dynamodb_client.get_item(TableName=name, Key={"pk": {"S": f"k{i}"}})
            assert resp["Item"]["v"]["N"] == str(i)

    def test_batch_write_deletes(self, table_factory, dynamodb_client):
        """Delete multiple items in a single batch."""
        name = table_factory()
        for i in range(3):
            dynamodb_client.put_item(
                TableName=name, Item={"pk": {"S": f"k{i}"}, "v": {"S": "x"}}
            )
        dynamodb_client.batch_write_item(
            RequestItems={
                name: [
                    {"DeleteRequest": {"Key": {"pk": {"S": f"k{i}"}}}} for i in range(3)
                ]
            }
        )
        for i in range(3):
            resp = dynamodb_client.get_item(TableName=name, Key={"pk": {"S": f"k{i}"}})
            assert "Item" not in resp

    def test_batch_write_mixed(self, table_factory, dynamodb_client):
        """Mix puts and deletes in a single batch."""
        name = table_factory()
        dynamodb_client.put_item(
            TableName=name, Item={"pk": {"S": "del1"}, "v": {"S": "old"}}
        )
        dynamodb_client.batch_write_item(
            RequestItems={
                name: [
                    {"PutRequest": {"Item": {"pk": {"S": "put1"}, "v": {"S": "new"}}}},
                    {"DeleteRequest": {"Key": {"pk": {"S": "del1"}}}},
                ]
            }
        )
        resp = dynamodb_client.get_item(TableName=name, Key={"pk": {"S": "put1"}})
        assert resp["Item"]["v"]["S"] == "new"
        resp = dynamodb_client.get_item(TableName=name, Key={"pk": {"S": "del1"}})
        assert "Item" not in resp

    def test_batch_write_cross_table(self, table_factory, dynamodb_client):
        """Write to multiple tables in a single batch."""
        t1 = table_factory()
        t2 = table_factory()
        dynamodb_client.batch_write_item(
            RequestItems={
                t1: [{"PutRequest": {"Item": {"pk": {"S": "a"}, "v": {"S": "1"}}}}],
                t2: [{"PutRequest": {"Item": {"pk": {"S": "b"}, "v": {"S": "2"}}}}],
            }
        )
        r1 = dynamodb_client.get_item(TableName=t1, Key={"pk": {"S": "a"}})
        r2 = dynamodb_client.get_item(TableName=t2, Key={"pk": {"S": "b"}})
        assert r1["Item"]["v"]["S"] == "1"
        assert r2["Item"]["v"]["S"] == "2"

    def test_batch_write_empty_request(self, dynamodb_client):
        """Empty RequestItems is rejected."""
        with pytest.raises(ClientError) as exc:
            dynamodb_client.batch_write_item(RequestItems={})
        assert exc.value.response["Error"]["Code"] == "ValidationException"

    @pytest.mark.parametrize(
        ("tables", "constraints"),
        [
            pytest.param(
                [("tbl", _puts(25) + [NESTED_PUT])], [MAP_VALUE], id="25_puts_and_a_nested_26th"
            ),
            pytest.param([("tbl", DELETES)], [MAP_VALUE], id="26_deletes"),
            pytest.param(
                [("tbl", _puts(26)), ("tbl", _puts(26))], [MAP_VALUE], id="two_tables_of_26"
            ),
            pytest.param([("tbl", _puts(1)), ("tbl", _puts(26))], [MAP_VALUE], id="1_and_26"),
            pytest.param([("tbl.dot", _puts(26))], [MAP_VALUE], id="a_dot_in_the_table_name"),
            pytest.param([("tbl", _puts(1)), ("tbl", [])], [MAP_VALUE], id="1_and_none"),
            pytest.param([("tbl", _puts(26)), ("tbl", [])], [MAP_VALUE], id="26_and_none"),
            pytest.param(
                [("tbl", _puts(20)), ("tbl", _puts(10)), ("tbl", [])],
                [MAP_VALUE],
                id="20_10_and_none",
            ),
            pytest.param([("tbl", _puts(1))] * 26, [COUNT_25], id="26_tables"),
            pytest.param(_writes(26, {13}), [COUNT_25, MAP_VALUE], id="26_tables_1_none"),
            pytest.param(_writes(30, {13}), [COUNT_25, MAP_VALUE], id="30_tables_1_none"),
            pytest.param(
                _writes(26, range(1, 10)), [COUNT_25, MAP_VALUE], id="26_tables_9_none"
            ),
            pytest.param(
                _writes(26, range(1, 11)), [COUNT_25, MAP_VALUE], id="26_tables_10_none"
            ),
            pytest.param(
                _writes(26, {5}, 9), [COUNT_25, MAP_VALUE], id="26_tables_1_none_1_of_26"
            ),
        ],
    )
    def test_batch_write_too_many_items(
        self, table_factory, raw_client, is_extenddb, tables, constraints
    ):
        """A table with more than 25 requests or none, or more than 25 tables,
        is rejected. The refusal quotes the request map in the table count
        clause when there are more than 25 tables, then in one clause for the
        tables with too many requests or none."""
        # A row of more than 25 tables names tables that do not exist, as measured.
        over = len(tables) > 25
        names = [
            unique_name(prefix) if over else table_factory(unique_name(prefix))
            for prefix, _ in tables
        ]
        request_items = {name: reqs for name, (_, reqs) in zip(names, tables)}
        with pytest.raises(ClientError) as exc:
            raw_client.batch_write_item(RequestItems=request_items)
        error = exc.value.response["Error"]
        assert error["Code"] == "ValidationException"
        _assert_write_refusal(error["Message"], request_items, constraints, is_extenddb)

    def test_batch_write_unprocessed_empty(self, table_factory, dynamodb_client):
        """Small batch returns empty UnprocessedItems."""
        name = table_factory()
        resp = dynamodb_client.batch_write_item(
            RequestItems={
                name: [
                    {"PutRequest": {"Item": {"pk": {"S": "k1"}, "v": {"S": "v1"}}}}
                ]
            }
        )
        assert resp.get("UnprocessedItems", {}) == {}

    def test_batch_write_composite_key(self, table_factory, dynamodb_client):
        """Batch write to a hash+range table."""
        name = table_factory(range_key="sk")
        dynamodb_client.batch_write_item(
            RequestItems={
                name: [
                    {
                        "PutRequest": {
                            "Item": {
                                "pk": {"S": "p1"},
                                "sk": {"S": f"s{i}"},
                                "v": {"N": str(i)},
                            }
                        }
                    }
                    for i in range(3)
                ]
            }
        )
        for i in range(3):
            resp = dynamodb_client.get_item(
                TableName=name, Key={"pk": {"S": "p1"}, "sk": {"S": f"s{i}"}}
            )
            assert resp["Item"]["v"]["N"] == str(i)


class TestBatchGetItem:
    """BatchGetItem API tests."""

    def test_batch_get_single_table(self, table_factory, dynamodb_client):
        """Get multiple items from a single table."""
        name = table_factory()
        for i in range(5):
            dynamodb_client.put_item(
                TableName=name, Item={"pk": {"S": f"k{i}"}, "v": {"N": str(i)}}
            )
        resp = dynamodb_client.batch_get_item(
            RequestItems={
                name: {"Keys": [{"pk": {"S": f"k{i}"}} for i in range(5)]}
            }
        )
        items = resp["Responses"][name]
        assert len(items) == 5
        pks = {item["pk"]["S"] for item in items}
        assert pks == {f"k{i}" for i in range(5)}

    def test_batch_get_cross_table(self, table_factory, dynamodb_client):
        """Get items from multiple tables in a single batch."""
        t1 = table_factory()
        t2 = table_factory()
        dynamodb_client.put_item(TableName=t1, Item={"pk": {"S": "a"}, "v": {"S": "1"}})
        dynamodb_client.put_item(TableName=t2, Item={"pk": {"S": "b"}, "v": {"S": "2"}})
        resp = dynamodb_client.batch_get_item(
            RequestItems={
                t1: {"Keys": [{"pk": {"S": "a"}}]},
                t2: {"Keys": [{"pk": {"S": "b"}}]},
            }
        )
        assert len(resp["Responses"][t1]) == 1
        assert len(resp["Responses"][t2]) == 1

    def test_batch_get_missing_items(self, table_factory, dynamodb_client):
        """Missing items are silently omitted from results."""
        name = table_factory()
        dynamodb_client.put_item(TableName=name, Item={"pk": {"S": "exists"}})
        resp = dynamodb_client.batch_get_item(
            RequestItems={
                name: {"Keys": [{"pk": {"S": "exists"}}, {"pk": {"S": "missing"}}]}
            }
        )
        items = resp["Responses"][name]
        assert len(items) == 1
        assert items[0]["pk"]["S"] == "exists"

    def test_batch_get_composite_key(self, table_factory, dynamodb_client):
        """Batch get from a hash+range table."""
        name = table_factory(range_key="sk")
        for i in range(3):
            dynamodb_client.put_item(
                TableName=name,
                Item={"pk": {"S": "p1"}, "sk": {"S": f"s{i}"}, "v": {"N": str(i)}},
            )
        resp = dynamodb_client.batch_get_item(
            RequestItems={
                name: {
                    "Keys": [
                        {"pk": {"S": "p1"}, "sk": {"S": f"s{i}"}} for i in range(3)
                    ]
                }
            }
        )
        assert len(resp["Responses"][name]) == 3

    def test_batch_get_with_projection(self, table_factory, dynamodb_client):
        """Batch get with ProjectionExpression."""
        name = table_factory()
        dynamodb_client.put_item(
            TableName=name, Item={"pk": {"S": "k1"}, "a": {"S": "1"}, "b": {"S": "2"}}
        )
        resp = dynamodb_client.batch_get_item(
            RequestItems={
                name: {
                    "Keys": [{"pk": {"S": "k1"}}],
                    "ProjectionExpression": "pk, a",
                }
            }
        )
        item = resp["Responses"][name][0]
        assert "a" in item
        assert "b" not in item

    def test_batch_get_empty_request(self, dynamodb_client):
        """Empty RequestItems is rejected."""
        with pytest.raises(ClientError) as exc:
            dynamodb_client.batch_get_item(RequestItems={})
        assert exc.value.response["Error"]["Code"] == "ValidationException"

    @pytest.mark.parametrize(
        ("counts", "named"),
        [
            pytest.param([101], [0], id="101"),
            pytest.param([101, 101], [0, 1], id="101_and_101"),
            pytest.param([101, 0], [0, 1], id="101_and_none"),
            pytest.param([60, 41, 0], [2], id="60_41_and_none"),
            pytest.param(_counts(101, {50}), [50], id="101_tables_1_none"),
            pytest.param(_counts(101, range(1, 10)), range(1, 10), id="101_tables_9_none"),
            pytest.param(_counts(101, range(1, 11)), range(1, 11), id="101_tables_10_none"),
            pytest.param(_counts(101, {5}, 9), [5, 9], id="101_tables_1_none_1_of_101"),
        ],
    )
    def test_batch_get_too_many_keys(self, table_factory, raw_client, counts, named):
        """A table with more than 100 keys or none, or more than 100 tables, is
        rejected. The refusal names the table count when it is over 100, then
        each such table at its member path."""
        # A row of more than 100 tables names tables that do not exist, as measured.
        over = len(counts) > 100
        names = [unique_name() if over else table_factory() for _ in counts]
        with pytest.raises(ClientError) as exc:
            raw_client.batch_get_item(
                RequestItems={
                    name: {"Keys": [{"pk": {"S": f"k{i}"}} for i in range(n)]}
                    for name, n in zip(names, counts)
                }
            )
        error = exc.value.response["Error"]
        assert error["Code"] == "ValidationException"
        clauses = [
            CLAUSE.format(
                f"RequestItems.{names[i]}.member.Keys",
                "less than or equal to 100" if counts[i] else "greater than or equal to 1",
            )
            for i in named
        ]
        _assert_clauses(
            error["Message"],
            clauses,
            CLAUSE.format("RequestItems", "less than or equal to 100") if over else None,
        )

    def test_batch_get_unprocessed_empty(self, table_factory, dynamodb_client):
        """Small batch returns empty UnprocessedKeys."""
        name = table_factory()
        dynamodb_client.put_item(TableName=name, Item={"pk": {"S": "k1"}})
        resp = dynamodb_client.batch_get_item(
            RequestItems={name: {"Keys": [{"pk": {"S": "k1"}}]}}
        )
        assert resp.get("UnprocessedKeys", {}) == {}


def _read(consistent: str) -> dict:
    """A BatchGetItem table value of one key, with the ConsistentRead string `consistent`."""
    return {"Keys": [{"pk": {"S": "k0"}}], "ConsistentRead": consistent}


def _put_x(value) -> list[dict]:
    """A BatchWriteItem table value of one put, whose attribute x is `value`."""
    return [{"PutRequest": {"Item": {"pk": {"S": "k0"}, "x": value}}}]


SE = "SerializationException"
VE = "ValidationException"


def _beside_empty(e) -> list[tuple]:
    """(id, odd, code) for the empty write request `e` at table 5 beside
    another value. DynamoDB answered the first 25 with a SerializationException
    and the last 5 with the table count clause, for `[]` and `[None]` (measured
    2026-12-19 and 2026-12-20)."""
    put = _puts(1)[0]
    return [
        ("then_null", {5: [e, None]}, SE),
        ("after_null", {5: [None, e]}, SE),
        ("put_then_null", {5: [e, put, None]}, SE),
        ("put_pk_null", {5: [e, {"PutRequest": {"Item": {"pk": None}}}]}, SE),
        ("null_table", {5: [e], 7: None}, SE),
        ("null_table_ahead", {3: None, 5: [e]}, SE),
        ("null_request", {5: [e], 7: [None]}, SE),
        ("null_item", {5: [e], 7: [{"PutRequest": {"Item": None}}]}, SE),
        ("null_attribute", {5: [e], 7: [{"PutRequest": {"Item": {"pk": None}}}]}, SE),
        ("null_s", {5: [e], 7: [{"PutRequest": {"Item": {"pk": {"S": None}}}}]}, SE),
        (
            "null_attribute_named_null",
            {5: [e], 7: [{"PutRequest": {"Item": {"pk": {"S": "a"}, "NULL": None}}}]},
            SE,
        ),
        ("null_l_element", {5: [e], 7: _put_x({"L": [None]})}, SE),
        ("null_m_value", {5: [e], 7: _put_x({"M": {"a": None}})}, SE),
        ("null_ss_member", {5: [e], 7: _put_x({"SS": [None]})}, SE),
        ("null_key", {5: [e], 7: [{"DeleteRequest": {"Key": None}}]}, SE),
        ("null_key_attribute", {5: [e], 7: [{"DeleteRequest": {"Key": {"pk": None}}}]}, SE),
        ("unknown_member", {5: [e], 7: _put_x({"X": "a"})}, SE),
        ("two_members", {5: [e], 7: _put_x({"S": "a", "N": "1"})}, SE),
        ("no_member", {5: [e], 7: _put_x({})}, SE),
        ("bool_text", {5: [e], 7: _put_x({"BOOL": "true"})}, SE),
        ("empty_put", {5: [e], 7: [{"PutRequest": {}}]}, SE),
        ("empty_delete", {5: [e], 7: [{"DeleteRequest": {}}]}, SE),
        ("null_m", {5: [e], 7: _put_x({"M": None})}, SE),
        ("unknown_null_member", {5: [e], 7: _put_x({"S": "a", "X": None})}, SE),
        ("null_null", {5: [e], 7: _put_x({"NULL": None})}, SE),
        ("null_put_request", {5: [e], 7: [{"PutRequest": None}]}, VE),
        ("null_delete_request", {5: [e], 7: [{"DeleteRequest": None}]}, VE),
        (
            "put_unknown_null",
            {5: [e], 7: [{"PutRequest": {"Item": {"pk": {"S": "k0"}}, "X": None}}]},
            VE,
        ),
        (
            "put_and_delete",
            {5: [e], 7: [{**put, "DeleteRequest": {"Key": {"pk": {"S": "k0"}}}}]},
            VE,
        ),
        ("null_false", {5: [e], 7: _put_x({"NULL": False})}, VE),
    ]


# A batch over its table count, with the value of one table, or two, given in
# `odd` and one request or key in every other table. DynamoDB answered a
# SerializationException for a number in place of a table's value, a write
# request or `Keys`, and for a map in place of a write list. It answered the
# table count clause for a write request that is an empty map (measured
# 2026-11-20). For a ConsistentRead string that it reads as a boolean it
# answered the table count clause: "false" on 2026-11-21, "TRUE" and "1" on
# 2026-11-25 and 2026-12-02. It answered "x" with a SerializationException
# (2026-11-21 and 2026-12-02). In these table count clauses it quoted the whole
# request map at 'requestItems', for BatchGetItem too (2026-11-21, 2026-11-25
# and 2026-12-02). Since 2026-12-18 it sends the BatchWriteItem clause at
# 'RequestItems' with no quoted map when no attribute value holds a fault
# (#2535). The test checks the error type and the constraint of the clause,
# not the quoted map. DynamoDB answered a SerializationException for a value
# of another JSON type beside a boolean string, a null or an attribute value
# fault in another table, in either order, and for an array in place of a
# BatchGetItem table value or a PutRequest, and the table count clause for an
# attribute value {"S": null}, {"BOOL": "true"} or {} alone (measured
# 2026-12-02). It answered a SerializationException for a string with a phrase
# of a ValidationException text, such as "may not be empty", where a boolean
# goes, and for a number at the second element of a list (measured
# 2026-12-19). It reads an empty array or an array of one or two nulls in
# place of a write request as a request with no members, and answers the table
# count clause. It answers a SerializationException for an array of three
# nulls or an array that holds a value other than null there, for an empty
# array or an array of nulls in place of a key, for an empty array in place of
# an attribute value, and for a value of another type at each other member
# that the rows from write_table_phrase on hold (measured 2026-12-19). It
# answers a SerializationException when such a write request is beside a null
# list element or map value, a PutRequest or DeleteRequest without its Item or
# Key, an attribute value that does not hold one member it names with a value
# other than null, or a string where a boolean goes. Beside a null or unknown
# member of the request, a write request, a PutRequest or a DeleteRequest,
# other than a null Item or Key, it answers the table count clause (the rows
# of _beside_empty, measured 2026-12-19 and 2026-12-20).
# The table names are random, so the order of the two values by name changes
# from run to run.
@pytest.mark.parametrize(
    ("operation", "tables", "odd", "code"),
    [
        pytest.param("BatchWriteItem", 26, {5: 1}, "SerializationException", id="write_number"),
        pytest.param(
            "BatchWriteItem", 26, {5: 1, 9: []}, "SerializationException", id="write_number_none"
        ),
        pytest.param("BatchWriteItem", 26, {5: {}}, "SerializationException", id="write_map"),
        pytest.param(
            "BatchWriteItem", 26, {5: [1]}, "SerializationException", id="write_number_list"
        ),
        pytest.param("BatchGetItem", 101, {5: 1}, "SerializationException", id="get_number"),
        pytest.param(
            "BatchGetItem", 101, {5: {"Keys": 1}}, "SerializationException", id="get_number_keys"
        ),
        pytest.param(
            "BatchWriteItem", 26, {5: [{}]}, "ValidationException", id="write_empty_request"
        ),
        pytest.param(
            "BatchGetItem", 101, {5: _read("TRUE")}, "ValidationException", id="get_read_TRUE"
        ),
        pytest.param("BatchGetItem", 101, {5: _read("1")}, "ValidationException", id="get_read_1"),
        pytest.param(
            "BatchGetItem", 101, {5: _read("false")}, "ValidationException", id="get_read_false"
        ),
        pytest.param(
            "BatchGetItem", 101, {5: _read("x")}, "SerializationException", id="get_read_x"
        ),
        pytest.param(
            "BatchGetItem", 101, {5: {"Keys": 1, "ConsistentRead": "true"}}, SE, id="get_keys_read"
        ),
        pytest.param("BatchGetItem", 101, {0: _read("true"), 5: 1}, SE, id="get_read_number"),
        pytest.param("BatchGetItem", 101, {0: 1, 5: _read("true")}, SE, id="get_number_read"),
        pytest.param("BatchGetItem", 101, {0: {"Keys": None}, 5: 1}, SE, id="get_null_number"),
        pytest.param("BatchGetItem", 101, {0: 1, 5: {"Keys": None}}, SE, id="get_number_null"),
        pytest.param(
            "BatchWriteItem", 26, {0: _put_x({"S": None}), 5: 1}, SE, id="write_null_number"
        ),
        pytest.param(
            "BatchWriteItem", 26, {0: 1, 5: _put_x({"S": None})}, SE, id="write_number_null"
        ),
        pytest.param(
            "BatchWriteItem", 26, {0: _put_x({"BOOL": "true"}), 5: 1}, SE, id="write_bool_number"
        ),
        pytest.param(
            "BatchWriteItem", 26, {0: 1, 5: _put_x({"BOOL": "true"})}, SE, id="write_number_bool"
        ),
        pytest.param("BatchWriteItem", 26, {0: _put_x({}), 5: 1}, SE, id="write_empty_number"),
        pytest.param("BatchWriteItem", 26, {0: 1, 5: _put_x({})}, SE, id="write_number_empty"),
        pytest.param(
            "BatchWriteItem", 26, {0: [{"PutRequest": {}}], 5: 1}, SE, id="write_no_item_number"
        ),
        pytest.param("BatchGetItem", 101, {5: []}, SE, id="get_array"),
        pytest.param("BatchWriteItem", 26, {5: [[]]}, VE, id="write_array_request"),
        pytest.param("BatchWriteItem", 26, {5: [{"PutRequest": []}]}, SE, id="write_array_put"),
        pytest.param("BatchWriteItem", 26, {5: _put_x({"S": 1})}, SE, id="write_s_number"),
        pytest.param("BatchWriteItem", 26, {5: _put_x({"S": None})}, VE, id="write_s_null"),
        pytest.param("BatchWriteItem", 26, {5: _put_x({"BOOL": "true"})}, VE, id="write_bool"),
        pytest.param("BatchWriteItem", 26, {5: _put_x({})}, VE, id="write_empty_value"),
        pytest.param("BatchGetItem", 101, {5: _read("may not be empty")}, SE, id="get_read_phrase"),
        pytest.param(
            "BatchWriteItem",
            26,
            {5: _put_x({"BOOL": "parameter values were invalid"})},
            SE,
            id="write_bool_phrase",
        ),
        pytest.param(
            "BatchGetItem", 101, {5: {"Keys": [{"pk": {"S": "k0"}}, 1]}}, SE, id="get_second_key"
        ),
        pytest.param("BatchWriteItem", 26, {5: [*_puts(1), 1]}, SE, id="write_second_request"),
        pytest.param(
            "BatchWriteItem", 26, {5: [*_puts(1), []]}, VE, id="write_second_array_request"
        ),
        pytest.param("BatchWriteItem", 26, {5: [[1]]}, SE, id="write_number_array_request"),
        pytest.param("BatchWriteItem", 26, {5: [[{}]]}, SE, id="write_map_array_request"),
        pytest.param("BatchWriteItem", 26, {5: [[None]]}, VE, id="write_null_array_request"),
        pytest.param(
            "BatchWriteItem", 26, {5: [[None, None]]}, VE, id="write_two_null_array_request"
        ),
        pytest.param(
            "BatchWriteItem", 26, {5: [[None], *_puts(1)]}, VE, id="write_null_array_request_put"
        ),
        pytest.param(
            "BatchWriteItem",
            26,
            {5: [[None, None, None]]},
            SE,
            id="write_three_null_array_request",
        ),
        pytest.param(
            "BatchWriteItem", 26, {5: [[None, {}]]}, SE, id="write_null_map_array_request"
        ),
        pytest.param(
            "BatchWriteItem", 26, {5: [[{}, None]]}, SE, id="write_map_null_array_request"
        ),
        pytest.param(
            "BatchWriteItem", 26, {5: [[None, []]]}, SE, id="write_null_empty_array_request"
        ),
        pytest.param(
            "BatchWriteItem", 26, {5: [[[None]]]}, SE, id="write_nested_null_array_request"
        ),
        pytest.param(
            "BatchWriteItem", 26, {5: [*_puts(1), [None]]}, VE, id="write_second_null_array_request"
        ),
        *[
            pytest.param(
                "BatchWriteItem", 26, {i: [[None]]}, VE, id=f"write_null_array_request_{i}"
            )
            for i in (0, 13, 25)
        ],
        pytest.param(
            "BatchWriteItem", 26, {5: [[None] * 4]}, SE, id="write_four_null_array_request"
        ),
        pytest.param(
            "BatchWriteItem", 26, {5: [[None, 1]]}, SE, id="write_null_number_array_request"
        ),
        pytest.param(
            "BatchWriteItem", 26, {5: [[None, "a"]]}, SE, id="write_null_string_array_request"
        ),
        pytest.param(
            "BatchWriteItem", 26, {5: [[None, *_puts(1)]]}, SE, id="write_null_put_array_request"
        ),
        pytest.param(
            "BatchWriteItem", 26, {5: [[None, None]], 7: None}, SE, id="write_two_null_null_table"
        ),
        pytest.param(
            "BatchWriteItem",
            26,
            {5: [[None, None]], 7: [{"PutRequest": None}]},
            VE,
            id="write_two_null_null_put_request",
        ),
        pytest.param(
            "BatchWriteItem",
            26,
            {5: [[None, None]], 7: [{"DeleteRequest": None}]},
            VE,
            id="write_two_null_null_delete_request",
        ),
        pytest.param(
            "BatchWriteItem",
            26,
            {5: [[None, None]], 7: [{"PutRequest": {}}]},
            SE,
            id="write_two_null_empty_put",
        ),
        pytest.param(
            "BatchWriteItem", 26, {5: [[None], [None]]}, VE, id="write_two_null_array_requests"
        ),
        pytest.param(
            "BatchWriteItem", 26, {5: [[None]], 7: [[None]]}, VE, id="write_null_array_two_tables"
        ),
        pytest.param(
            "BatchWriteItem",
            26,
            {5: [[None]], 7: _put_x({"M": {"a": {"S": "b", "X": None}}})},
            SE,
            id="write_null_array_nested_unknown_null",
        ),
        *[
            pytest.param("BatchWriteItem", 26, odd, code, id=f"write_{name}_request_{place}")
            for name, e in (("array", []), ("null_array", [None]))
            for place, odd, code in _beside_empty(e)
        ],
        pytest.param("BatchGetItem", 101, {5: {"Keys": [[]]}}, SE, id="get_array_key"),
        pytest.param("BatchGetItem", 101, {5: {"Keys": [[None]]}}, SE, id="get_null_array_key"),
        pytest.param("BatchWriteItem", 26, {5: _put_x({"L": [[]]})}, SE, id="write_l_array"),
        pytest.param("BatchWriteItem", 26, {5: "may not be empty"}, SE, id="write_table_phrase"),
        pytest.param(
            "BatchWriteItem",
            26,
            {5: [{"DeleteRequest": {"Key": {"pk": {"S": 1}}}}]},
            SE,
            id="write_delete_key_s_number",
        ),
        pytest.param("BatchWriteItem", 26, {5: _put_x({"N": 1})}, SE, id="write_n_number"),
        pytest.param("BatchWriteItem", 26, {5: _put_x({"B": 1})}, SE, id="write_b_number"),
        pytest.param("BatchWriteItem", 26, {5: _put_x({"SS": ["a", 1]})}, SE, id="write_ss_second"),
        pytest.param("BatchWriteItem", 26, {5: _put_x({"NS": ["1", 1]})}, SE, id="write_ns_second"),
        pytest.param(
            "BatchWriteItem", 26, {5: _put_x({"BS": ["YQ==", 1]})}, SE, id="write_bs_second"
        ),
        pytest.param(
            "BatchWriteItem", 26, {5: _put_x({"M": {"a": {"S": 1}}})}, SE, id="write_m_s_number"
        ),
        pytest.param(
            "BatchWriteItem",
            26,
            {5: _put_x({"L": [{"S": "a"}, {"S": 1}]})},
            SE,
            id="write_l_second_s_number",
        ),
        pytest.param("BatchWriteItem", 26, {5: _put_x({"NULL": 1})}, SE, id="write_null_number"),
        pytest.param(
            "BatchGetItem", 101, {5: {"Keys": [{"pk": {"S": 1}}]}}, SE, id="get_key_s_number"
        ),
        pytest.param(
            "BatchGetItem",
            101,
            {5: {"Keys": [{"pk": {"S": "k0"}}], "ProjectionExpression": 1}},
            SE,
            id="get_projection_number",
        ),
        pytest.param(
            "BatchGetItem",
            101,
            {5: {"Keys": [{"pk": {"S": "k0"}}], "ExpressionAttributeNames": {"#a": 1}}},
            SE,
            id="get_names_value_number",
        ),
        pytest.param(
            "BatchGetItem",
            101,
            {5: {"Keys": [{"pk": {"S": "k0"}}], "AttributesToGet": ["a", 1]}},
            SE,
            id="get_attributes_second",
        ),
    ],
)
def test_batch_type_fault_over_the_table_count(raw_client, operation, tables, odd, code):
    """A table value of another JSON type is refused before the table count. A
    ConsistentRead string that DynamoDB reads as a boolean, and an empty array or
    an array of one or two nulls in place of a write request, get the table count
    clause, apart from the values of _beside_empty that DynamoDB refuses beside
    such an array."""
    normal = _puts(1) if operation == "BatchWriteItem" else {"Keys": [{"pk": {"S": "k0"}}]}
    # The tables do not exist, as measured.
    request_items = {unique_name(): odd.get(i, normal) for i in range(tables)}
    with pytest.raises(ClientError) as exc:
        _raw_batch(raw_client, operation, request_items)
    error = exc.value.response["Error"]
    assert error["Code"] == code
    if code == "ValidationException":
        # The table count clause, with or without the quoted request map (#2535).
        limit = 25 if operation == "BatchWriteItem" else 100
        message = error["Message"]
        assert message.startswith("1 validation error detected: Value "), message
        assert message.endswith(f"Member must have length less than or equal to {limit}"), message


# BatchGetItem table values by the suffix of each table name, within the table
# count. DynamoDB refused each value with no Keys or a null Keys at its member
# path, in one message, at most MAX_CLAUSES of them. Beside such a value, it
# named a table with an empty Keys list at a path of the same form. It left
# out the count of the keys of all tables, an empty ExpressionAttributeNames
# and an empty key value of another table (measured 2026-12-07), and a key
# value of type NULL in another table (measured 2027-01-02). It listed
# the same names in the same order on each send, and that order was not
# always the name order (measured 2026-11-25, 2026-12-02 and 2026-12-07), so
# the test checks the clauses in any order against DynamoDB. ExtendDB lists
# them in name order. DynamoDB answered a SerializationException when another
# member of such a value is of another JSON type (measured 2026-11-20 and
# 2026-11-21), and for a B text of another table that it does not decode
# (measured 2027-01-02).
NULL_KEYS = (
    "Value null at 'requestItems.{}.member.keys' failed to satisfy constraint: "
    "Member must not be null"
)
EMPTY_KEYS = (
    "Value '[]' at 'requestItems.{}.member.keys' failed to satisfy constraint: "
    "Member must have length greater than or equal to 1"
)
GET_KEYS = {"Keys": [{"pk": {"S": "k0"}}]}


def _get_keys(start: int, stop: int) -> dict:
    return {"Keys": [{"pk": {"S": f"k{i}"}} for i in range(start, stop)]}


@pytest.mark.parametrize(
    ("values", "named"),
    [
        pytest.param({"000": GET_KEYS, "001": {}}, ["001"], id="second_no_keys"),
        pytest.param({"000": GET_KEYS, "001": {"Keys": None}}, ["001"], id="second_null"),
        pytest.param({"000": {}}, ["000"], id="one_no_keys"),
        pytest.param({"000": {"ProjectionExpression": "pk"}}, ["000"], id="projection_only"),
        pytest.param({"000": {}, "001": {}}, ["000", "001"], id="two_no_keys"),
        pytest.param(
            {"000": {}, "001": GET_KEYS, "002": {"Keys": None}}, ["000", "002"], id="first_third"
        ),
        pytest.param({"002": {}, "000": {}, "001": GET_KEYS}, ["000", "002"], id="name_order"),
        pytest.param({"zz": {}, "a": {}, "mmm": {}}, ["a", "mmm", "zz"], id="letter_order"),
        pytest.param(
            {f"{i:03}": {} for i in range(11)}, [f"{i:03}" for i in range(11)], id="eleven"
        ),
        pytest.param(
            {"a": _get_keys(0, 60), "b": _get_keys(60, 110), "c": {}}, ["c"],
            id="beside_too_many_keys",
        ),
        pytest.param({"a": {}, "b": {"Keys": []}}, ["a", "b"], id="beside_empty_keys"),
        pytest.param(
            {"a": {}, "b": {**GET_KEYS, "ExpressionAttributeNames": {}}}, ["a"],
            id="beside_empty_names",
        ),
        pytest.param({"a": {}, "b": {"Keys": [{"pk": {"S": ""}}]}}, ["a"], id="beside_empty_value"),
        pytest.param(
            {"a": {}, "b": {"Keys": [{"pk": {"NULL": True}}]}}, ["a"], id="beside_null_key"
        ),
        pytest.param({"a": {}, "b": {"Keys": [{"pk": {"B": "!"}}]}}, None, id="beside_b_text"),
        pytest.param({"000": {"Keys": None, "ConsistentRead": "x"}}, None, id="string_read"),
        pytest.param(
            {"000": {"Keys": None, "ProjectionExpression": 5}}, None, id="number_projection"
        ),
    ],
)
def test_batch_get_table_without_keys(raw_client, is_extenddb, values, named):
    """A table value with no Keys list is refused at its member path."""
    prefix = unique_name()
    # The tables do not exist, as measured.
    with pytest.raises(ClientError) as exc:
        _raw_batch(raw_client, "BatchGetItem", {f"{prefix}-{s}": v for s, v in values.items()})
    error = exc.value.response["Error"]
    if named is None:
        assert error["Code"] == "SerializationException"
        return
    assert error["Code"] == "ValidationException"
    clauses = [
        (EMPTY_KEYS if values[s].get("Keys") == [] else NULL_KEYS).format(f"{prefix}-{s}")
        for s in sorted(named)
    ]
    _assert_clauses(error["Message"], clauses)
    if is_extenddb:
        listed = clauses[:MAX_CLAUSES]
        n = len(listed)
        assert error["Message"] == (
            f"{n} validation error{'s' if n > 1 else ''} detected: " + "; ".join(listed)
        )
