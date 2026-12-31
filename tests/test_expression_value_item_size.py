# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""Item size refusal of one ExpressionAttributeValues value.

A value of type M or L is sized as an item without its own 3 byte container
and without the byte each of its own members adds: the names of an M plus the
sizes of the members, where a nested M or L has 3 bytes and 1 byte for each of
its members. Over 409,600 bytes the request is refused with a top-level
ValidationException that names the placeholder. A top-level S, B or set is not
checked. The refusal comes after the expressions, the unused placeholders, the
table lookup and the key checks, and ahead of every condition result.

Measured on Amazon DynamoDB (us-east-1, 2026-12-24 and 2026-12-25), each request
twice with the same answer. Dual-target against Amazon DynamoDB and extenddb.
"""

from __future__ import annotations

import pytest
from botocore.exceptions import ClientError

from conftest import scoped_table

LIMIT = 409_600
KEY_COND = "attribute_exists(pk) OR held = :a"


def _refused(key: str = ":a") -> tuple[str, str]:
    return (
        "ValidationException",
        "ExpressionAttributeValues contains invalid value: Item size has "
        f"exceeded the maximum allowed size for key {key}",
    )


def _s(n: int) -> dict:
    return {"S": "x" * n}


def _map(n: int) -> dict:
    return {"M": {"x": _s(n)}}


def _list(n: int) -> dict:
    return {"L": [_s(n)]}


def _nested_list(n: int) -> dict:
    return {"L": [{"L": [_s(n)]}]}


def _set_in_map(n: int) -> dict:
    return {"M": {"x": {"SS": ["y" * n]}}}


def _binary_list(n: int) -> dict:
    return {"L": [{"B": b"x" * n}]}


def _depth3_list(n: int) -> dict:
    return {"L": [{"L": [{"L": [_s(n)]}]}]}


def _nested_map(n: int) -> dict:
    return {"M": {"x": {"M": {"y": _s(n)}}}}


@pytest.fixture(scope="class")
def table(dynamodb_client):
    with scoped_table(
        dynamodb_client,
        attribute_definitions=[
            {"AttributeName": "pk", "AttributeType": "S"},
            {"AttributeName": "gk", "AttributeType": "S"},
        ],
        key_schema=[{"AttributeName": "pk", "KeyType": "HASH"}],
        GlobalSecondaryIndexes=[
            {
                "IndexName": "gix",
                "KeySchema": [{"AttributeName": "gk", "KeyType": "HASH"}],
                "Projection": {"ProjectionType": "KEYS_ONLY"},
            }
        ],
    ) as name:
        dynamodb_client.put_item(
            TableName=name, Item={"pk": {"S": "k"}, "held": {"S": "small"}}
        )
        yield name


def _answer(client, op: str, **kwargs):
    try:
        getattr(client, op)(**kwargs)
    except ClientError as e:
        return e.response["Error"]["Code"], e.response["Error"]["Message"]
    return None


def _cond(client, table, value, cond=KEY_COND, key="k"):
    return _answer(
        client,
        "update_item",
        TableName=table,
        Key={"pk": {"S": key}},
        ConditionExpression=cond,
        ExpressionAttributeValues={":a": value},
    )


class TestBoundary:
    # (shape, last string length served): one more byte is refused.
    SHAPES = [
        (_list, LIMIT),
        (_map, LIMIT - 1),
        (_nested_list, LIMIT - 4),
        (_set_in_map, LIMIT - 1),
        (_binary_list, LIMIT),
        (_depth3_list, LIMIT - 8),
        (_nested_map, LIMIT - 6),
    ]

    @pytest.mark.parametrize("shape,last_ok", SHAPES)
    def test_last_size_served_and_first_refused(self, dynamodb_client, table, shape, last_ok):
        assert _cond(dynamodb_client, table, shape(last_ok)) is None
        assert _cond(dynamodb_client, table, shape(last_ok + 1)) == _refused()

    def test_top_level_string_is_not_checked(self, dynamodb_client, table):
        assert _cond(dynamodb_client, table, _s(LIMIT + 20_000)) is None

    def test_value_a_member_of_the_list_adds_its_size(self, dynamodb_client, table):
        value = {"L": [_s(LIMIT - 2), {"N": "1"}]}
        assert _cond(dynamodb_client, table, value) is None
        value["L"][0] = _s(LIMIT - 1)
        assert _cond(dynamodb_client, table, value) == _refused()


class TestOperations:
    BIG = _map(LIMIT)

    def test_update_item_condition(self, dynamodb_client, table):
        assert _cond(dynamodb_client, table, self.BIG) == _refused()

    def test_update_item_set_names_the_placeholder_not_the_update(self, dynamodb_client, table):
        got = _answer(
            dynamodb_client,
            "update_item",
            TableName=table,
            Key={"pk": {"S": "k"}},
            UpdateExpression="SET c = :v",
            ExpressionAttributeValues={":v": self.BIG},
        )
        assert got == _refused(":v")

    def test_put_item_condition(self, dynamodb_client, table):
        got = _answer(
            dynamodb_client,
            "put_item",
            TableName=table,
            Item={"pk": {"S": "n"}},
            ConditionExpression="attribute_not_exists(pk) OR held = :a",
            ExpressionAttributeValues={":a": self.BIG},
        )
        assert got == _refused()

    def test_delete_item_condition(self, dynamodb_client, table):
        got = _answer(
            dynamodb_client,
            "delete_item",
            TableName=table,
            Key={"pk": {"S": "none"}},
            ConditionExpression="held = :a",
            ExpressionAttributeValues={":a": self.BIG},
        )
        assert got == _refused()

    def test_query_filter(self, dynamodb_client, table):
        got = _answer(
            dynamodb_client,
            "query",
            TableName=table,
            KeyConditionExpression="pk = :p",
            FilterExpression="held = :a",
            ExpressionAttributeValues={":p": {"S": "k"}, ":a": self.BIG},
        )
        assert got == _refused()

    def test_scan_filter(self, dynamodb_client, table):
        got = _answer(
            dynamodb_client,
            "scan",
            TableName=table,
            FilterExpression="held = :a",
            ExpressionAttributeValues={":a": self.BIG},
        )
        assert got == _refused()

    @pytest.mark.parametrize("member", ["update", "put", "delete", "check"])
    def test_transact_write_members(self, dynamodb_client, table, member):
        base = {"TableName": table, "ExpressionAttributeValues": {":a": self.BIG}}
        item = {
            "update": {
                "Update": {
                    **base,
                    "Key": {"pk": {"S": "k"}},
                    "UpdateExpression": "SET c = :a",
                }
            },
            "put": {
                "Put": {
                    **base,
                    "Item": {"pk": {"S": "n"}},
                    "ConditionExpression": "attribute_not_exists(pk) OR held = :a",
                }
            },
            "delete": {
                "Delete": {
                    **base,
                    "Key": {"pk": {"S": "none"}},
                    "ConditionExpression": "held = :a",
                }
            },
            "check": {
                "ConditionCheck": {
                    **base,
                    "Key": {"pk": {"S": "k"}},
                    "ConditionExpression": KEY_COND,
                }
            },
        }[member]
        got = _answer(dynamodb_client, "transact_write_items", TransactItems=[item])
        assert got == _refused()


class TestOrder:
    BIG = _map(LIMIT)

    def test_condition_result_comes_after(self, dynamodb_client, table):
        assert _cond(dynamodb_client, table, self.BIG, cond="held = :a") == _refused()

    def test_missing_table_comes_first(self, dynamodb_client, table):
        got = _cond(dynamodb_client, table + "-absent", self.BIG)
        assert got[0] == "ResourceNotFoundException"

    def test_key_schema_comes_first(self, dynamodb_client, table):
        got = _answer(
            dynamodb_client,
            "update_item",
            TableName=table,
            Key={"zz": {"S": "k"}},
            ConditionExpression=KEY_COND,
            ExpressionAttributeValues={":a": self.BIG},
        )
        assert got == (
            "ValidationException",
            "The provided key element does not match the schema",
        )

    def test_syntax_error_and_unused_value_come_first(self, dynamodb_client, table):
        got = _cond(dynamodb_client, table, self.BIG, cond="attribute_exists(")
        assert got[1].startswith("1 validation error detected: Invalid ConditionExpression")
        got = _answer(
            dynamodb_client,
            "update_item",
            TableName=table,
            Key={"pk": {"S": "k"}},
            ConditionExpression=KEY_COND,
            ExpressionAttributeValues={":a": self.BIG, ":b": {"S": "u"}},
        )
        assert got == (
            "ValidationException",
            "1 validation error detected: Value provided in "
            "ExpressionAttributeValues unused in expressions: keys: {:b}",
        )

    def test_transact_item_checks_its_size_ahead_of_its_key(self, dynamodb_client, table):
        bad_key_big = {
            "ConditionCheck": {
                "TableName": table,
                "Key": {"zz": {"S": "k"}},
                "ConditionExpression": KEY_COND,
                "ExpressionAttributeValues": {":a": self.BIG},
            }
        }
        got = _answer(dynamodb_client, "transact_write_items", TransactItems=[bad_key_big])
        assert got == _refused()

    def test_transact_earlier_key_fault_comes_first(self, dynamodb_client, table):
        bad_key = {
            "ConditionCheck": {
                "TableName": table,
                "Key": {"zz": {"S": "k"}},
                "ConditionExpression": "attribute_exists(pk)",
            }
        }
        big = {
            "ConditionCheck": {
                "TableName": table,
                "Key": {"pk": {"S": "k"}},
                "ConditionExpression": KEY_COND,
                "ExpressionAttributeValues": {":a": self.BIG},
            }
        }
        got = _answer(dynamodb_client, "transact_write_items", TransactItems=[bad_key, big])
        assert got[0] == "TransactionCanceledException"
        assert got[1].endswith("[ValidationError, None]")
        got = _answer(dynamodb_client, "transact_write_items", TransactItems=[big, bad_key])
        assert got == _refused()


def _put(client, table, item, values=None, cond="attribute_not_exists(pk) OR held = :a"):
    kwargs = {"TableName": table, "Item": item}
    if values is not None:
        kwargs["ConditionExpression"] = cond
        kwargs["ExpressionAttributeValues"] = values
    return _answer(client, "put_item", **kwargs)


BAD_KEY = (
    "ValidationException",
    "The provided key element does not match the schema",
)
ITEM_SIZE = ("ValidationException", "Item size has exceeded the maximum allowed size")
NOT_FOUND = "ResourceNotFoundException"
COUNT_WITH_PROJECTION = (
    "ValidationException",
    "1 validation error detected: Cannot specify the ProjectionExpression when "
    "choosing to get only the Count",
)
BIG = _map(LIMIT)
OVER_ITEM = {"pk": {"S": "n"}, "c": _s(409_700)}


class TestSingleItemWriteOrder:
    def test_put_item_missing_table_comes_first(self, dynamodb_client, table):
        got = _put(dynamodb_client, table + "-absent", {"pk": {"S": "n"}}, {":a": BIG})
        assert got[0] == NOT_FOUND

    def test_put_item_missing_key_comes_first(self, dynamodb_client, table):
        got = _put(dynamodb_client, table, {"zz": {"S": "n"}}, {":a": BIG})
        assert got == (
            "ValidationException",
            "One or more parameter values were invalid: Missing the key pk in the item",
        )

    def test_put_item_key_size_comes_first(self, dynamodb_client, table):
        got = _put(dynamodb_client, table, {"pk": _s(2049)}, {":a": BIG})
        assert got[1].startswith("One or more parameter values were invalid: Size of hashkey")

    def test_put_item_key_size_comes_ahead_of_its_item_size(self, dynamodb_client, table):
        item = {"pk": _s(2049), "c": _s(409_700)}
        got = _put(dynamodb_client, table, item, {":a": {"S": "u"}})
        assert got[1].startswith("One or more parameter values were invalid: Size of hashkey")

    def test_put_item_value_comes_ahead_of_its_item_size(self, dynamodb_client, table):
        assert _put(dynamodb_client, table, OVER_ITEM, {":a": {"S": "u"}}) == ITEM_SIZE
        assert _put(dynamodb_client, table, OVER_ITEM, {":a": BIG}) == _refused()

    def test_put_item_value_comes_ahead_of_a_wrong_index_key_type(self, dynamodb_client, table):
        item = {"pk": {"S": "n"}, "gk": {"N": "1"}}
        assert _put(dynamodb_client, table, item, {":a": BIG}) == _refused()

    def test_delete_item_missing_table_comes_first(self, dynamodb_client, table):
        got = _answer(
            dynamodb_client,
            "delete_item",
            TableName=table + "-absent",
            Key={"pk": {"S": "k"}},
            ConditionExpression="held = :a",
            ExpressionAttributeValues={":a": BIG},
        )
        assert got[0] == NOT_FOUND

    @pytest.mark.parametrize("key", [{"zz": {"S": "k"}}, {"pk": {"N": "1"}}])
    def test_delete_item_key_schema_comes_first(self, dynamodb_client, table, key):
        got = _answer(
            dynamodb_client,
            "delete_item",
            TableName=table,
            Key=key,
            ConditionExpression="held = :a",
            ExpressionAttributeValues={":a": BIG},
        )
        assert got == BAD_KEY

    def test_delete_item_key_size_comes_first(self, dynamodb_client, table):
        got = _answer(
            dynamodb_client,
            "delete_item",
            TableName=table,
            Key={"pk": _s(2049)},
            ConditionExpression="held = :a",
            ExpressionAttributeValues={":a": BIG},
        )
        assert got[1].startswith("One or more parameter values were invalid: Size of hashkey")


class TestReadOrder:
    def _query(self, client, table, **kwargs):
        args = {
            "TableName": table,
            "KeyConditionExpression": "pk = :p",
            "FilterExpression": "held = :a",
            "ExpressionAttributeValues": {":p": {"S": "k"}, ":a": BIG},
        }
        args.update(kwargs)
        return _answer(client, "query", **args)

    def _scan(self, client, table, **kwargs):
        args = {
            "TableName": table,
            "FilterExpression": "held = :a",
            "ExpressionAttributeValues": {":a": BIG},
        }
        args.update(kwargs)
        return _answer(client, "scan", **args)

    def test_query_missing_table_and_index_come_first(self, dynamodb_client, table):
        assert self._query(dynamodb_client, table + "-absent")[0] == NOT_FOUND
        got = self._query(dynamodb_client, table, IndexName="nope")
        assert got == (
            "ValidationException",
            "The table does not have the specified index: nope",
        )

    def test_query_select_fault_comes_first(self, dynamodb_client, table):
        got = self._query(dynamodb_client, table, Select="COUNT", ProjectionExpression="held")
        assert got == COUNT_WITH_PROJECTION

    def test_query_absent_key_condition_comes_first(self, dynamodb_client, table):
        got = _answer(
            dynamodb_client,
            "query",
            TableName=table,
            FilterExpression="held = :a",
            ExpressionAttributeValues={":a": BIG},
        )
        assert got == (
            "ValidationException",
            "Either the KeyConditions or KeyConditionExpression parameter must be "
            "specified in the request.",
        )

    def test_query_value_comes_ahead_of_consistent_read_on_a_gsi(self, dynamodb_client, table):
        got = self._query(
            dynamodb_client,
            table,
            IndexName="gix",
            KeyConditionExpression="gk = :p",
            ConsistentRead=True,
        )
        assert got == _refused()

    def test_query_select_fault_comes_ahead_of_consistent_read(self, dynamodb_client, table):
        got = self._query(
            dynamodb_client,
            table,
            IndexName="gix",
            KeyConditionExpression="gk = :p",
            ConsistentRead=True,
            Select="ALL_PROJECTED_ATTRIBUTES",
            ProjectionExpression="held",
        )
        assert "Cannot specify the ProjectionExpression" in got[1]

    @pytest.mark.parametrize(
        "kwargs",
        [
            {"KeyConditionExpression": "pk > :p"},
            {"ExclusiveStartKey": {"zz": {"S": "a"}}},
            {"IndexName": "gix", "KeyConditionExpression": "gk = :p", "Select": "ALL_ATTRIBUTES"},
        ],
    )
    def test_query_value_comes_ahead_of_key_condition_and_start_key_faults(
        self, dynamodb_client, table, kwargs
    ):
        assert self._query(dynamodb_client, table, **kwargs) == _refused()

    def test_scan_missing_table_and_index_come_first(self, dynamodb_client, table):
        assert self._scan(dynamodb_client, table + "-absent")[0] == NOT_FOUND
        got = self._scan(dynamodb_client, table, IndexName="nope")
        assert got == (
            "ValidationException",
            "The table does not have the specified index: nope",
        )

    def test_scan_select_fault_comes_first(self, dynamodb_client, table):
        got = self._scan(
            dynamodb_client,
            table,
            IndexName="gix",
            ConsistentRead=True,
            Select="COUNT",
            ProjectionExpression="held",
        )
        assert got == COUNT_WITH_PROJECTION

    def test_scan_value_comes_ahead_of_consistent_read_and_start_key(self, dynamodb_client, table):
        got = self._scan(dynamodb_client, table, IndexName="gix", ConsistentRead=True)
        assert got == _refused()
        got = self._scan(dynamodb_client, table, ExclusiveStartKey={"zz": {"S": "a"}})
        assert got == _refused()


class TestTransactItemOrder:
    K = {"pk": {"S": "k"}}
    COND = "attribute_not_exists(pk) OR held = :a"

    def _tx(self, client, *items):
        return _answer(client, "transact_write_items", TransactItems=list(items))

    def _put(self, table, item, values=None):
        body = {"TableName": table, "Item": item}
        if values is not None:
            body["ConditionExpression"] = self.COND
            body["ExpressionAttributeValues"] = values
        return {"Put": body}

    def _check(self, table, values=None, cond="attribute_exists(pk) OR held = :a"):
        body = {"TableName": table, "Key": self.K, "ConditionExpression": cond}
        if values is not None:
            body["ExpressionAttributeValues"] = values
        return {"ConditionCheck": body}

    def test_put_and_delete_without_a_condition_have_no_check(self, dynamodb_client, table):
        put = {
            "Put": {
                "TableName": table,
                "Item": {"pk": {"S": "n9"}},
                "ExpressionAttributeValues": {":a": BIG},
            }
        }
        assert self._tx(dynamodb_client, put) is None
        delete = {
            "Delete": {
                "TableName": table,
                "Key": {"pk": {"S": "n9"}},
                "ExpressionAttributeValues": {":a": BIG},
            }
        }
        assert self._tx(dynamodb_client, delete) is None

    def test_a_later_missing_table_comes_first(self, dynamodb_client, table):
        got = self._tx(
            dynamodb_client,
            self._check(table, {":a": BIG}),
            self._check(table + "-absent", None, "attribute_exists(pk)"),
        )
        assert got[0] == NOT_FOUND

    def test_a_later_syntax_error_comes_first(self, dynamodb_client, table):
        got = self._tx(
            dynamodb_client,
            self._put(table, {"pk": {"S": "n1"}}, {":a": BIG}),
            self._check(table, None, "attribute_exists("),
        )
        assert got[1].startswith("Invalid ConditionExpression: Syntax error")

    def test_an_earlier_index_key_fault_comes_ahead_of_a_later_value(self, dynamodb_client, table):
        # The first transaction on a new table answers the later item's fault
        # instead, and every later send the cancellation, so the first answer
        # is not checked (measured 2026-12-31 on five new tables).
        bad_index_key = self._put(table, {"pk": {"S": "n1"}, "gk": {"N": "1"}})
        empty_index_key = self._put(table, {"pk": {"S": "n1"}, "gk": {"S": ""}})
        self._tx(dynamodb_client, bad_index_key, self._check(table, {":a": BIG}))
        for later in (self._check(table, {":a": BIG}), self._put(table, OVER_ITEM)):
            got = self._tx(dynamodb_client, bad_index_key, later)
            assert got[0] == "TransactionCanceledException"
            assert got[1].endswith("[ValidationError, None]")
            got = self._tx(dynamodb_client, empty_index_key, later)
            assert "A value specified for a secondary index key" in got[1]

    def test_an_items_own_index_key_fault_comes_after_its_value(self, dynamodb_client, table):
        item = self._put(table, {"pk": {"S": "n1"}, "gk": {"N": "1"}}, {":a": BIG})
        assert self._tx(dynamodb_client, item) == _refused()

    def test_a_puts_value_comes_ahead_of_its_item_size(self, dynamodb_client, table):
        got = self._tx(dynamodb_client, self._put(table, OVER_ITEM, {":a": {"S": "u"}}))
        assert got == ITEM_SIZE
        assert self._tx(dynamodb_client, self._put(table, OVER_ITEM, {":a": BIG})) == _refused()

    def test_items_are_checked_in_order(self, dynamodb_client, table):
        small = {"pk": {"S": "n1"}}
        put_over = self._put(table, OVER_ITEM)
        got = self._tx(dynamodb_client, put_over, self._check(table, {":a": BIG}))
        assert got == ITEM_SIZE
        got = self._tx(dynamodb_client, self._put(table, small, {":a": BIG}), put_over)
        assert got == _refused()
        assert self._tx(dynamodb_client, self._check(table, {":a": BIG}), put_over) == _refused()

    def test_a_missing_table_comes_ahead_of_an_item_size(self, dynamodb_client, table):
        got = self._tx(
            dynamodb_client,
            self._put(table, OVER_ITEM),
            self._check(table + "-absent", None, "attribute_exists(pk)"),
        )
        assert got[0] == NOT_FOUND

    def test_a_put_over_the_item_size_is_left_out_of_the_request_total(
        self, dynamodb_client, table
    ):
        def puts(n, size):
            return [self._put(table, {"pk": {"S": f"t{i}"}, "c": _s(size)}) for i in range(n)]

        over = self._put(table, OVER_ITEM)
        assert self._tx(dynamodb_client, *puts(10, 400_000), over) == ITEM_SIZE
        assert self._tx(dynamodb_client, over, *puts(10, 400_000)) == ITEM_SIZE
        got = self._tx(dynamodb_client, *puts(11, 390_000), over)
        assert got[0] == "ValidationException" and "4" in got[1] and "MB" in got[1]

    def test_an_item_size_comes_ahead_of_its_key_faults(self, dynamodb_client, table):
        for item in ({"pk": {"N": "1"}}, {"pk": _s(2049)}, {"pk": {"S": "n"}, "gk": {"N": "1"}}):
            put = self._put(table, {**item, "c": _s(409_700)}, {":a": {"S": "u"}})
            assert self._tx(dynamodb_client, put) == ITEM_SIZE


class TestPartiqlInsertOrder:
    def test_the_item_size_comes_ahead_of_the_key_size(self, dynamodb_client, table):
        statement = f'INSERT INTO "{table}" VALUE {{\'pk\': ?, \'c\': ?}}'
        params = [_s(2049), _s(409_700)]
        got = _answer(dynamodb_client, "execute_statement", Statement=statement, Parameters=params)
        assert got == ITEM_SIZE
        resp = dynamodb_client.batch_execute_statement(
            Statements=[{"Statement": statement, "Parameters": params}]
        )
        assert resp["Responses"][0]["Error"]["Message"] == ITEM_SIZE[1]


class TestPlaceholderLength:
    def test_a_long_placeholder_is_named_in_full(self, dynamodb_client, table):
        name = ":" + "p" * 100
        kwargs = {
            "TableName": table,
            "Key": {"pk": {"S": "k"}},
            "ConditionExpression": f"attribute_exists(pk) OR held = {name}",
        }
        got = _answer(
            dynamodb_client, "update_item", ExpressionAttributeValues={name: _list(LIMIT)}, **kwargs
        )
        assert got is None
        got = _answer(
            dynamodb_client,
            "update_item",
            ExpressionAttributeValues={name: _list(LIMIT + 1)},
            **kwargs,
        )
        assert got == _refused(name)
