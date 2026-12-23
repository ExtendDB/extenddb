# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""Item size at the 409,600-byte limit: number byte costs, the UpdateItem
limits, the transacted Update rule, and the empty-binary index key refusal on
UpdateItem.

Every figure here was measured against Amazon DynamoDB in us-east-1 by an
accept/refuse pair either side of the limit: an item of exactly N bytes is
accepted and one of N+1 is refused, so the pair measures a single attribute's
cost to the byte with two requests. The number costs and the transacted Update
rule were measured on 2026-10-19, the UpdateItem limits on 2026-12-09,
2026-12-10 and 2026-12-12.

Numbers: ``1 + ceil(integer significant digits / 2) + ceil(fraction significant
digits / 2)``, plus one for a sign. The two halves round up separately, so
``1.5`` costs 3 where ``15`` costs 2 and ``3.14159`` costs 5 where ``123456``
costs 4.

A standalone UpdateItem is held to two limits of 409,600 bytes. The first is the
finished item, with the key and the attributes the update leaves alone. The
second is the statement: for each SET or ADD clause, each distinct attribute name
in its target path, plus each value placeholder the clause uses, at its item
size, once for each use. A name repeated in one path counts once. An alias counts
as the name it stands for and a list index counts nothing. The key, a path operand and the value read through it, a placeholder
name, a REMOVE or DELETE clause and a use of a value in the condition count
nothing, and no clause, function or operator adds a charge of its own. The
legacy AttributeUpdates form is sized the same way: a PUT or an ADD counts the
attribute name and the value given. A transacted Update that leaves a finished
item of 409,600 bytes is stored, and one byte more cancels the transaction. The
service also holds a transacted Update to the statement limit and refuses a
breach before the transaction runs (measured 2026-12-10 and 2026-12-23). Both
update paths word the refusal "Item size to update has exceeded the maximum
allowed size".

Dual-target against Amazon DynamoDB and extenddb.
"""

from __future__ import annotations

import os

import pytest
from botocore.exceptions import ClientError

from conftest import scoped_table

# The UpdateItem size limits and the empty-binary index-key refusal are
# enforced by the PostgreSQL and SQLite storage layers. The Cassandra layer
# sizes every update on the finished item against a fixed 409,600 bytes and the
# MongoDB layer applies no item-size limit on updates, both documented in
# docs/differences-from-dynamodb.md, so the update-specific classes below are
# skipped on those two backends. Number sizing lives in shared core and is
# asserted on every backend. When the backend is unset (a run against live
# DynamoDB through conf-run/live), every class runs.
on_default_backends_only = pytest.mark.skipif(
    os.environ.get("EXTENDDB_TEST_BACKEND", "") in {"mongodb", "cassandra"},
    reason="UpdateItem is sized on the finished item (Cassandra) or unbounded (MongoDB); "
    "see docs/differences-from-dynamodb.md",
)

MAX = 409_600
PUT_WORDING = "Item size has exceeded the maximum allowed size"
UPDATE_WORDING = "Item size to update has exceeded the maximum allowed size"


@pytest.fixture(scope="class")
def table(dynamodb_client):
    with scoped_table(dynamodb_client) as name:
        yield name


@pytest.fixture(scope="class")
def named_key_table(dynamodb_client):
    with scoped_table(
        dynamodb_client,
        attribute_definitions=[{"AttributeName": "partitionKeyName", "AttributeType": "S"}],
        key_schema=[{"AttributeName": "partitionKeyName", "KeyType": "HASH"}],
    ) as name:
        yield name


@pytest.fixture(scope="class")
def composite_key_table(dynamodb_client):
    with scoped_table(
        dynamodb_client,
        attribute_definitions=[
            {"AttributeName": "pk", "AttributeType": "S"},
            {"AttributeName": "sk", "AttributeType": "S"},
        ],
        key_schema=[
            {"AttributeName": "pk", "KeyType": "HASH"},
            {"AttributeName": "sk", "KeyType": "RANGE"},
        ],
    ) as name:
        yield name


@pytest.fixture(scope="class")
def gsi_table(dynamodb_client):
    with scoped_table(
        dynamodb_client,
        attribute_definitions=[
            {"AttributeName": "pk", "AttributeType": "S"},
            {"AttributeName": "bidx", "AttributeType": "B"},
        ],
        GlobalSecondaryIndexes=[
            {
                "IndexName": "by-bidx",
                "KeySchema": [{"AttributeName": "bidx", "KeyType": "HASH"}],
                "Projection": {"ProjectionType": "KEYS_ONLY"},
            }
        ],
    ) as name:
        yield name


def _err(exc_info) -> dict:
    return exc_info.value.response["Error"]


class TestNumberByteCost:
    """A number's byte cost, measured by the accept/refuse pair at the limit."""

    # (literal, bytes) measured on the service.
    CASES = [
        ("0", 1), ("1", 2), ("15", 2), ("100", 2), ("1E125", 2), ("0.15", 2),
        ("1.5", 3), ("1.2", 3), ("1.200", 3), ("1010", 3), ("-42", 3),
        ("1.234", 4), ("100.5", 4), ("123456", 4), ("3.14159", 5),
    ]

    @pytest.mark.parametrize(("literal", "cost"), CASES)
    def test_number_costs_measured_bytes(self, dynamodb_client, table, literal, cost):
        pk = "n-" + literal.replace(".", "_").replace("-", "m")
        # pk(2) + pk value + n(1) + cost + p(1) + pad == MAX
        pad = MAX - (2 + len(pk) + 1 + cost + 1)
        dynamodb_client.put_item(
            TableName=table,
            Item={"pk": {"S": pk}, "n": {"N": literal}, "p": {"S": "x" * pad}},
        )
        with pytest.raises(ClientError) as exc_info:
            dynamodb_client.put_item(
                TableName=table,
                Item={"pk": {"S": pk}, "n": {"N": literal}, "p": {"S": "x" * (pad + 1)}},
            )
        assert _err(exc_info)["Code"] == "ValidationException"
        assert _err(exc_info)["Message"] == PUT_WORDING


X = {"S": "x"}
W1000 = {"S": "w" * 1000}
N38 = "12345678901234567890123456789012345678"
M10, K10, N100 = "m" * 10, "k" * 10, "n" * 100
# The table each row's key belongs to, by the key's attribute names.
TABLE_FOR_KEY = {
    ("pk",): "table",
    ("partitionKeyName",): "named_key_table",
    ("pk", "sk"): "composite_key_table",
}


def _s(n: int) -> dict:
    return {"S": "x" * n}


def _pk(value: str) -> dict:
    return {"pk": {"S": value}}


def _update(expression: str, values: dict, names: dict | None = None) -> dict:
    args = {"UpdateExpression": expression, "ExpressionAttributeValues": values}
    if names:
        args["ExpressionAttributeNames"] = names
    return args


def _arithmetic(op: str, x: int, y: int, largest: int) -> tuple:
    """SET v = :v, n = :x <op> :y at an eight-character key, on no item."""
    word = "plus" if op == "+" else "mins"
    key = _pk(f"{word}{x:02d}{y:02d}")
    return (
        f"{word}_{x}_{y}", key, None, largest,
        lambda n: _update(
            f"SET v = :v, n = :x {op} :y",
            {":v": _s(n), ":x": {"N": str(x)}, ":y": {"N": str(y)}},
        ),
    )


def _plus_paths(key_chars: int, name_chars: int, largest: int, aliased: bool = False) -> tuple:
    """SET v = :v, g = p + q at a key of key_chars characters, with p and q
    named by name_chars letters each. The item holds g, p and q as 0."""
    p, q = "p" * name_chars, "q" * name_chars
    key = _pk((("a" if aliased else "g") + str(name_chars) + "k" * key_chars)[:key_chars])
    seed = {"g": {"N": "0"}, p: {"N": "0"}, q: {"N": "0"}}
    if aliased:
        def build(n):
            return _update("SET v = :v, g = #p + #q", {":v": _s(n)}, {"#p": p, "#q": q})
    else:
        def build(n):
            return _update(f"SET v = :v, g = {p} + {q}", {":v": _s(n)})
    name = f"plus_paths_key_{key_chars}_names_{name_chars}" + ("_aliased" if aliased else "")
    return (name, key, seed, largest, build)


def _if_not_exists_c(name: str, seed: dict, largest: int, value, more: str = "",
                     values: dict | None = None, names: dict | None = None) -> tuple:
    """SET c = if_not_exists(c, :v) on an item that holds c, so c keeps its
    stored value, followed by `more`. `value` builds :v from the size."""
    return (
        name, _pk(name[:40]), {"c": X, **seed}, largest,
        lambda n: _update(
            "SET c = if_not_exists(c, :v)" + more, {":v": value(n), **(values or {})}, names,
        ),
    )


@on_default_backends_only
class TestUpdateItemSizeLimits:
    """The largest value an UpdateItem stores; one byte more is refused.

    Each row is (name, key, item before the update or None, largest value,
    builder). The builder returns the UpdateItem arguments for a value of the
    given size. The item is written with PutItem before each attempt. The
    service stores the largest value and refuses one byte more with
    ValidationException and the update wording.
    """

    ROWS = [
        # The finished item limit. Each row leaves a finished item of exactly
        # 409,600 bytes, key included.
        ("set_at_a_one_character_key", _pk("K"), None, 409_596,
         lambda n: _update("SET b = :pad", {":pad": _s(n)})),
        ("set_at_a_partitionKeyName_key", {"partitionKeyName": {"S": "v"}}, None, 409_582,
         lambda n: _update("SET b = :pad", {":pad": _s(n)})),
        ("set_at_a_pk_and_sk_key", {"pk": {"S": "S"}, "sk": {"S": "a"}}, None, 409_593,
         lambda n: _update("SET b = :pad", {":pad": _s(n)})),
        ("set_a_list_element", _pk("D"), {"d": {"L": [X]}}, 409_592,
         lambda n: _update("SET d[0] = :pad", {":pad": _s(n)})),
        ("replace_at_a_two_character_key", _pk("1U"), {"v": {"S": "start"}}, 409_595,
         lambda n: _update("SET v = :v", {":v": _s(n)})),
        ("replace_at_a_six_character_key", _pk("12345U"), {"v": {"S": "start"}}, 409_591,
         lambda n: _update("SET v = :v", {":v": _s(n)})),
        ("untouched_attribute", _pk("u01"), {"u": {"S": "u" * 100}}, 409_493,
         lambda n: _update("SET b = :pad", {":pad": _s(n)})),
        _arithmetic("+", 49, 49, 409_586),
        _arithmetic("+", 99, 1, 409_586),
        _arithmetic("+", 1, 1, 409_586),
        _arithmetic("+", 99, 99, 409_585),
        _arithmetic("-", 99, 1, 409_586),
        _arithmetic("-", 50, 49, 409_586),
        _plus_paths(3, 1, 409_588),
        _plus_paths(3, 10, 409_570),
        _plus_paths(3, 25, 409_540),
        _plus_paths(8, 1, 409_583),
        _plus_paths(8, 10, 409_565),
        _plus_paths(8, 25, 409_535),
        _plus_paths(19, 1, 409_572),
        _plus_paths(19, 10, 409_554),
        _plus_paths(19, 25, 409_524),
        _plus_paths(40, 10, 409_533),
        _plus_paths(8, 25, 409_535, aliased=True),
        ("set_two_attributes", _pk("e01"), None, 409_592,
         lambda n: _update("SET b = :pad, e = :one", {":pad": _s(n), ":one": {"S": "z"}})),
        ("if_not_exists_on_no_item", _pk("e02"), None, 409_594,
         lambda n: _update("SET b = if_not_exists(b, :pad)", {":pad": _s(n)})),
        ("set_and_remove", _pk("e03"), {"w": {"S": "present"}}, 409_594,
         lambda n: _update("SET b = :pad REMOVE w", {":pad": _s(n)})),
        ("set_and_add_a_number", _pk("e04"), {"n": {"N": "0"}}, 409_591,
         lambda n: _update("SET b = :pad ADD n :one", {":pad": _s(n), ":one": {"N": "1"}})),
        ("set_and_increment", _pk("e05"), {"n": {"N": "0"}}, 409_591,
         lambda n: _update("SET b = :pad, n = n + :one", {":pad": _s(n), ":one": {"N": "1"}})),
        ("set_and_add_to_a_set", _pk("e06"), {"s": {"SS": ["a"]}}, 409_582,
         lambda n: _update("SET b = :pad ADD s :more",
                           {":pad": _s(n), ":more": {"SS": ["bcdefghijk"]}})),
        ("set_and_if_not_exists_on_a_held_attribute", _pk("e07"), {"f": {"S": "z"}}, 409_592,
         lambda n: _update("SET b = :pad, f = if_not_exists(f, :one)",
                           {":pad": _s(n), ":one": {"S": "z"}})),
        ("set_and_list_append", _pk("e08"), {"l": {"L": [{"S": "z"}]}}, 409_586,
         lambda n: _update("SET b = :pad, l = list_append(l, :more)",
                           {":pad": _s(n), ":more": {"L": [{"S": "z"}]}})),
        ("set_and_set_a_map_entry", _pk("e09"), {"m": {"M": {"x": {"S": "z"}}}}, 409_587,
         lambda n: _update("SET b = :pad, m.x = :one", {":pad": _s(n), ":one": {"S": "z"}})),
        ("set_bool_and_null", _pk("e10"), None, 409_590,
         lambda n: _update("SET b = :pad, t = :true, u = :null",
                           {":pad": _s(n), ":true": {"BOOL": True}, ":null": {"NULL": True}})),
        ("list_append_a_large_element", _pk("e11"), {"l": {"L": [{"S": "z"}]}}, 409_588,
         lambda n: _update("SET l = list_append(l, :pad)", {":pad": {"L": [_s(n)]}})),
        # The statement limit. The item holds each target, so if_not_exists
        # keeps the stored value and the finished item stays small.
        _if_not_exists_c("if_not_exists_on_a_held_attribute", {}, 409_599, _s),
        ("if_not_exists_ten_letter_name", _pk("s02"), {"cccccccccc": X}, 409_590,
         lambda n: _update("SET cccccccccc = if_not_exists(cccccccccc, :v)", {":v": _s(n)})),
        ("if_not_exists_through_a_ten_letter_alias", _pk("s03"), {"c": X}, 409_599,
         lambda n: _update("SET #nnnnnnnnnn = if_not_exists(#nnnnnnnnnn, :v)", {":v": _s(n)},
                           {"#nnnnnnnnnn": "c"})),
        ("if_not_exists_other_path_at_a_100_character_key", _pk("K" * 100),
         {"c": X, "zzzzzzzzzz": X}, 409_599,
         lambda n: _update("SET c = if_not_exists(zzzzzzzzzz, :vvvvvvvvvv)",
                           {":vvvvvvvvvv": _s(n)})),
        ("one_value_used_twice", _pk("s05"), {"c": X, "d": X}, 204_799,
         lambda n: _update("SET c = if_not_exists(c, :v), d = if_not_exists(d, :v)",
                           {":v": _s(n)})),
        _if_not_exists_c("and_if_not_exists_of_a_number", {"d": X}, 409_596, _s,
                         ", d = if_not_exists(d, :one)", {":one": {"N": "1"}}),
        ("ten_letter_map_name", _pk("s07"), {"mmmmmmmmmm": {"M": {"x": X}}}, 409_589,
         lambda n: _update("SET mmmmmmmmmm.x = if_not_exists(mmmmmmmmmm.x, :v)", {":v": _s(n)})),
        ("ten_letter_entry_name", _pk("s08"), {"m": {"M": {"xxxxxxxxxx": X}}}, 409_589,
         lambda n: _update("SET m.xxxxxxxxxx = if_not_exists(m.xxxxxxxxxx, :v)", {":v": _s(n)})),
        ("three_level_path", _pk("s09"), {"m": {"M": {"y": {"M": {"x": X}}}}}, 409_597,
         lambda n: _update("SET m.y.x = if_not_exists(m.y.x, :v)", {":v": _s(n)})),
        ("path_through_ten_letter_aliases", _pk("s10"), {"m": {"M": {"x": X}}}, 409_598,
         lambda n: _update(
             "SET #aaaaaaaaaa.#bbbbbbbbbb = if_not_exists(#aaaaaaaaaa.#bbbbbbbbbb, :v)",
             {":v": _s(n)}, {"#aaaaaaaaaa": "m", "#bbbbbbbbbb": "x"})),
        ("list_index", _pk("s11"), {"l": {"L": [X, X, X, X]}}, 409_599,
         lambda n: _update("SET l[3] = if_not_exists(l[3], :v)", {":v": _s(n)})),
        ("map_entry_then_list_index", _pk("s12"), {"m": {"M": {"l": {"L": [X]}}}}, 409_598,
         lambda n: _update("SET m.l[0] = if_not_exists(m.l[0], :v)", {":v": _s(n)})),
        _if_not_exists_c("and_set_a_map_entry", {"m": {"M": {"x": W1000}}}, 408_597, _s,
                         ", m.x = :w", {":w": W1000}),
        _if_not_exists_c("and_set_a_list_element", {"l": {"L": [X, X, X, W1000]}}, 408_598, _s,
                         ", l[3] = :w", {":w": W1000}),
        _if_not_exists_c("list_value", {}, 409_595, lambda n: {"L": [_s(n)]}),
        _if_not_exists_c("map_value", {}, 409_594, lambda n: {"M": {"k": _s(n)}}),
        _if_not_exists_c("binary_value", {}, 409_599, lambda n: {"B": b"x" * n}),
        _if_not_exists_c("string_set_value", {}, 409_599, lambda n: {"SS": ["x" * n]}),
        _if_not_exists_c("and_a_bool", {"d": X}, 409_597, _s,
                         ", d = if_not_exists(d, :t)", {":t": {"BOOL": True}}),
        _if_not_exists_c("and_a_null", {"d": X}, 409_597, _s,
                         ", d = if_not_exists(d, :t)", {":t": {"NULL": True}}),
        _if_not_exists_c("and_add_38_digits_by_plus", {"n": {"N": "0"}}, 409_578, _s,
                         ", n = n + :n", {":n": {"N": N38}}),
        _if_not_exists_c("and_add_zero_by_plus", {"n": {"N": N38}}, 409_597, _s,
                         ", n = n + :n", {":n": {"N": "0"}}),
        _if_not_exists_c("and_list_append_of_a_path", {"l": {"L": [X]}}, 408_594, _s,
                         ", l = list_append(l, :big)", {":big": {"L": [W1000]}}),
        _if_not_exists_c("and_list_append_of_two_values", {"l": {"L": [X]}}, 408_090, _s,
                         ", l = list_append(:big, :half)",
                         {":big": {"L": [W1000]}, ":half": {"L": [{"S": "h" * 500}]}}),
        _if_not_exists_c("and_copy_a_path", {"d": W1000, "e": W1000}, 409_598, _s, ", d = e"),
        _if_not_exists_c("and_add_38_digits", {"n": {"N": "0"}}, 409_578, _s,
                         " ADD n :n", {":n": {"N": N38}}),
        _if_not_exists_c("and_add_zero", {"n": {"N": N38}}, 409_597, _s,
                         " ADD n :n", {":n": {"N": "0"}}),
        _if_not_exists_c("and_add_through_a_ten_letter_alias", {"n": {"N": "0"}}, 409_578, _s,
                         " ADD #nnnnnnnnnn :n", {":n": {"N": N38}}, {"#nnnnnnnnnn": "n"}),
        _if_not_exists_c("and_add_a_set_already_held", {"s": {"SS": ["w" * 1000]}}, 408_598, _s,
                         " ADD s :e", {":e": {"SS": ["w" * 1000]}}),
        _if_not_exists_c("and_add_to_a_large_set", {"s": {"SS": ["w" * 1000]}}, 409_588, _s,
                         " ADD s :e", {":e": {"SS": ["bcdefghijk"]}}),
        _if_not_exists_c("and_remove", {"w": W1000}, 409_599, _s, " REMOVE w"),
        _if_not_exists_c("and_remove_an_absent_ten_letter_name", {}, 409_599, _s,
                         " REMOVE wwwwwwwwww"),
        _if_not_exists_c("and_delete_from_a_set", {"s": {"SS": ["a"]}}, 409_599, _s,
                         " DELETE s :e", {":e": {"SS": ["w" * 1000]}}),
        _if_not_exists_c("and_delete_from_a_set_that_holds_it", {"s": {"SS": ["a", "w" * 1000]}},
                         409_599, _s, " DELETE s :e", {":e": {"SS": ["w" * 1000]}}),
        ("two_paths_through_one_map", _pk("s35"), {"m": {"M": {"a": X, "b": X}}}, 409_595,
         lambda n: _update("SET m.a = if_not_exists(m.a, :v), m.b = if_not_exists(m.b, :w)",
                           {":v": _s(n), ":w": {"S": "z"}})),
        # A name repeated in one target path counts once, through a list index
        # and through an alias as well.
        ("repeated_name_in_one_path", _pk("s37"), {M10: {"M": {M10: X}}}, 409_590,
         lambda n: _update(f"SET {M10}.{M10} = if_not_exists({M10}.{M10}, :v)", {":v": _s(n)})),
        ("repeated_name_around_another", _pk("s38"), {M10: {"M": {"k": {"M": {M10: X}}}}},
         409_589,
         lambda n: _update(f"SET {M10}.k.{M10} = if_not_exists({M10}.k.{M10}, :v)",
                           {":v": _s(n)})),
        ("repeated_name_through_a_list_index", _pk("s39"), {M10: {"L": [{"M": {M10: X}}]}},
         409_590,
         lambda n: _update(f"SET {M10}[0].{M10} = if_not_exists({M10}[0].{M10}, :v)",
                           {":v": _s(n)})),
        ("repeated_100_byte_alias", _pk("s40"), {N100: {"M": {N100: X}}}, 409_500,
         lambda n: _update("SET #n.#n = if_not_exists(#n.#n, :v)", {":v": _s(n)},
                           {"#n": N100})),
        ("alias_and_name_for_one_name", _pk("s41"), {K10: {"M": {K10: X}}}, 409_590,
         lambda n: _update(f"SET #n.{K10} = if_not_exists(#n.{K10}, :v)", {":v": _s(n)},
                           {"#n": K10})),
        # The use of :v in the condition counts nothing.
        ("value_in_update_and_condition", _pk("s36"), {"c": X}, 409_599,
         lambda n: {**_update("SET c = if_not_exists(c, :v)", {":v": _s(n)}),
                    "ConditionExpression": "c <> :v"}),
        # AttributeUpdates answers to the same statement limit: the ADD counts
        # the number given, and the finished n is 0.
        ("attribute_updates_put_and_add", _pk("N"), {"n": {"N": "-" + N38}}, 409_578,
         lambda n: {"AttributeUpdates": {
             "b": {"Action": "PUT", "Value": _s(n)},
             "n": {"Action": "ADD", "Value": {"N": N38}},
         }}),
        ("attribute_updates_put_a_map_and_add", _pk("AM"), {"n": {"N": "-" + N38}}, 409_573,
         lambda n: {"AttributeUpdates": {
             "b": {"Action": "PUT", "Value": {"M": {"k": _s(n)}}},
             "n": {"Action": "ADD", "Value": {"N": N38}},
         }}),
        # A DELETE without a value removes s. The finished item binds.
        ("attribute_updates_put_and_delete_without_a_value", _pk("k"),
         {"s": {"SS": ["a", "b"]}}, 409_596,
         lambda n: {"AttributeUpdates": {
             "p": {"Action": "PUT", "Value": _s(n)},
             "s": {"Action": "DELETE"},
         }}),
        ("attribute_updates_put_and_delete_from_a_set", _pk("AD"),
         {"s": {"SS": ["a", "w" * 1000]}}, 409_593,
         lambda n: {"AttributeUpdates": {
             "b": {"Action": "PUT", "Value": _s(n)},
             "s": {"Action": "DELETE", "Value": {"SS": ["w" * 1000]}},
         }}),
    ]

    @pytest.mark.parametrize(
        ("key", "seed", "largest", "build"),
        [pytest.param(*row[1:], id=row[0]) for row in ROWS],
    )
    def test_largest_value_is_stored_and_one_byte_more_is_refused(
        self, request, dynamodb_client, key, seed, largest, build,
    ):
        table = request.getfixturevalue(TABLE_FOR_KEY[tuple(key)])
        for n in (largest, largest + 1):
            dynamodb_client.delete_item(TableName=table, Key=key)
            if seed:
                dynamodb_client.put_item(TableName=table, Item={**key, **seed})
            if n == largest:
                dynamodb_client.update_item(TableName=table, Key=key, **build(n))
                continue
            with pytest.raises(ClientError) as exc_info:
                dynamodb_client.update_item(TableName=table, Key=key, **build(n))
            err = _err(exc_info)
            assert (err["Code"], err["Message"]) == ("ValidationException", UPDATE_WORDING)


@on_default_backends_only
class TestTransactedUpdateSizeRule:
    """A transacted Update is sized on the finished item and cancels with the update wording."""

    def _txn(self, client, table, finished):
        pad = finished - (2 + 1 + 1)
        client.transact_write_items(TransactItems=[{
            "Update": {
                "TableName": table, "Key": {"pk": {"S": "t"}},
                "UpdateExpression": "SET p = :v",
                "ExpressionAttributeValues": {":v": {"S": "x" * pad}},
            }
        }])

    def test_exactly_the_limit_is_stored(self, dynamodb_client, table):
        dynamodb_client.delete_item(TableName=table, Key={"pk": {"S": "t"}})
        self._txn(dynamodb_client, table, MAX)
        got = dynamodb_client.get_item(TableName=table, Key={"pk": {"S": "t"}}, ConsistentRead=True)
        assert len(got["Item"]["p"]["S"]) == MAX - 4

    def test_one_byte_over_cancels_with_the_update_wording(self, dynamodb_client, table):
        dynamodb_client.delete_item(TableName=table, Key={"pk": {"S": "t"}})
        with pytest.raises(ClientError) as exc_info:
            self._txn(dynamodb_client, table, MAX + 1)
        resp = exc_info.value.response
        assert resp["Error"]["Code"] == "TransactionCanceledException"
        reasons = resp["CancellationReasons"]
        assert reasons[0]["Code"] == "ValidationError"
        assert reasons[0]["Message"] == UPDATE_WORDING


def _txn_update(key, expr, size, **extra):
    return {"Update": {
        "Key": {"pk": key}, "UpdateExpression": expr,
        "ExpressionAttributeValues": {":v": {"S": "x" * size}}, **extra,
    }}


class TestTransactedUpdateStatementRule:
    """A transacted Update whose statement exceeds the limit is refused before the transaction opens."""

    def _refused(self, client, table, *items):
        for item in items:
            for op in item.values():
                op.setdefault("TableName", table)
        with pytest.raises(ClientError) as exc_info:
            client.transact_write_items(TransactItems=list(items))
        return exc_info.value.response

    def _assert_update_wording(self, client, table, *items):
        err = self._refused(client, table, *items)["Error"]
        assert (err["Code"], err["Message"]) == ("ValidationException", UPDATE_WORDING)

    def _run(self, client, table, *items):
        for item in items:
            for op in item.values():
                op.setdefault("TableName", table)
        client.transact_write_items(TransactItems=list(items))

    @pytest.fixture(autouse=True)
    def _items(self, dynamodb_client, table):
        for k in ("u1", "u2"):
            dynamodb_client.put_item(TableName=table, Item={"pk": {"S": k}, "c": {"S": "x"}, "cccccccccc": {"S": "x"}})

    @pytest.mark.parametrize("expr,size", [
        ("SET c = if_not_exists(c, :v)", MAX),
        ("SET body = :v", MAX),
        ("SET cccccccccc = if_not_exists(cccccccccc, :v)", MAX - 9),
    ])
    def test_statement_over_the_limit_is_refused(self, dynamodb_client, table, expr, size):
        self._assert_update_wording(dynamodb_client, table, _txn_update({"S": "u1"}, expr, size))
        got = dynamodb_client.get_item(TableName=table, Key={"pk": {"S": "u1"}}, ConsistentRead=True)
        assert got["Item"]["c"] == {"S": "x"}

    @on_default_backends_only
    @pytest.mark.parametrize("expr,size", [
        ("SET c = if_not_exists(c, :v)", MAX - 1),
        ("SET cccccccccc = if_not_exists(cccccccccc, :v)", MAX - 10),
    ])
    def test_statement_at_the_limit_runs(self, dynamodb_client, table, expr, size):
        self._run(dynamodb_client, table, _txn_update({"S": "u1"}, expr, size))

    @on_default_backends_only
    def test_the_limit_holds_for_each_update_not_the_sum(self, dynamodb_client, table):
        self._run(
            dynamodb_client, table,
            _txn_update({"S": "u1"}, "SET c = if_not_exists(c, :v)", 205_800),
            _txn_update({"S": "u2"}, "SET c = if_not_exists(c, :v)", 205_800),
        )

    def test_it_comes_ahead_of_a_failing_condition_check_listed_first(self, dynamodb_client, table):
        self._assert_update_wording(
            dynamodb_client, table,
            {"ConditionCheck": {"Key": {"pk": {"S": "nope"}}, "ConditionExpression": "attribute_exists(pk)"}},
            _txn_update({"S": "u1"}, "SET c = if_not_exists(c, :v)", MAX),
        )

    def test_it_comes_ahead_of_a_failing_condition_of_its_own_item(self, dynamodb_client, table):
        self._assert_update_wording(
            dynamodb_client, table,
            _txn_update({"S": "u1"}, "SET big = :v", MAX, ConditionExpression="c = :e",
                    ExpressionAttributeValues={":v": {"S": "x" * MAX}, ":e": {"S": "z"}}),
        )

    def test_it_comes_ahead_of_the_duplicate_check(self, dynamodb_client, table):
        self._assert_update_wording(
            dynamodb_client, table,
            _txn_update({"S": "u1"}, "SET c = if_not_exists(c, :v)", MAX),
            {"ConditionCheck": {"Key": {"pk": {"S": "u1"}}, "ConditionExpression": "attribute_exists(pk)"}},
        )

    def test_it_comes_ahead_of_a_later_key_fault(self, dynamodb_client, table):
        self._assert_update_wording(
            dynamodb_client, table,
            _txn_update({"S": "u1"}, "SET c = if_not_exists(c, :v)", MAX),
            {"Delete": {"Key": {"pk": {"N": "5"}}}},
        )

    def test_it_comes_ahead_of_a_key_attribute_in_its_own_txn_update(self, dynamodb_client, table):
        self._assert_update_wording(dynamodb_client, table, _txn_update({"S": "u1"}, "SET pk = :v", MAX))

    def test_an_earlier_key_fault_comes_first(self, dynamodb_client, table):
        err = self._refused(
            dynamodb_client, table,
            {"Delete": {"Key": {"pk": {"N": "5"}}}},
            _txn_update({"S": "u1"}, "SET c = if_not_exists(c, :v)", MAX),
        )
        assert err["Error"]["Code"] == "TransactionCanceledException"
        assert [r["Code"] for r in err["CancellationReasons"]] == ["ValidationError", "None"]

    def test_the_same_items_own_key_fault_comes_first(self, dynamodb_client, table):
        err = self._refused(dynamodb_client, table, _txn_update({"N": "5"}, "SET c = :v", MAX))
        assert err["Error"]["Code"] == "TransactionCanceledException"
        assert [r["Code"] for r in err["CancellationReasons"]] == ["ValidationError"]


@on_default_backends_only
class TestEmptyBinaryIndexKeyOnUpdate:
    """UpdateItem setting a GSI key to an empty binary is refused with the update-form message."""

    def test_update_refuses_empty_binary_index_key(self, dynamodb_client, gsi_table):
        dynamodb_client.put_item(TableName=gsi_table, Item={"pk": {"S": "eb"}, "v": {"S": "1"}})
        with pytest.raises(ClientError) as exc_info:
            dynamodb_client.update_item(
                TableName=gsi_table, Key={"pk": {"S": "eb"}},
                UpdateExpression="SET bidx = :b",
                ExpressionAttributeValues={":b": {"B": b""}},
            )
        assert _err(exc_info)["Code"] == "ValidationException"
        assert _err(exc_info)["Message"] == (
            "One or more parameter values are not valid. The update expression attempted to "
            "update a secondary index key to a value that is not supported. The AttributeValue "
            "for a key attribute cannot contain an empty binary value."
        )
        got = dynamodb_client.get_item(TableName=gsi_table, Key={"pk": {"S": "eb"}}, ConsistentRead=True)
        assert "bidx" not in got["Item"]
