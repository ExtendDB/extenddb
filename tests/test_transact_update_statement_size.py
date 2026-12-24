# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""The statement limit of an Update inside TransactWriteItems.

The service sizes a transacted Update by its statement, as it sizes UpdateItem
(see tests/test_item_size_at_limit.py): for each SET or ADD clause, the names in
its target path plus each value placeholder it uses. Past 409,600 bytes it
refuses the whole call with a top-level ValidationException, "Item size to
update has exceeded the maximum allowed size", before the transaction opens.
The key pass checks the items in order. The refusal comes after the same
item's key schema fault and after an earlier item's key or index key fault,
and ahead of that item's empty key value, a failing condition, the duplicate
check and every later item. The 4 MB request total comes first.

Every expectation was measured on the service (us-east-1, 2026-12-10,
2026-12-23), each request sent twice.

Dual-target against Amazon DynamoDB and extenddb.
"""

from __future__ import annotations

import os

import pytest
from botocore.exceptions import ClientError

from conftest import scoped_table

# The at-limit cases need the PostgreSQL or SQLite storage layer, which size the
# finished item as the service does. The Cassandra layer sizes it against a
# fixed 409,600 bytes and the MongoDB layer applies no limit on updates (see
# docs/differences-from-dynamodb.md).
on_default_backends_only = pytest.mark.skipif(
    os.environ.get("EXTENDDB_TEST_BACKEND", "") in {"mongodb", "cassandra"},
    reason="UpdateItem is sized on the finished item (Cassandra) or unbounded (MongoDB); "
    "see docs/differences-from-dynamodb.md",
)

MAX = 409_600
UPDATE_WORDING = "Item size to update has exceeded the maximum allowed size"
OVERSIZED = "SET c = if_not_exists(c, :v)"


@pytest.fixture(scope="module")
def table(dynamodb_client):
    """A table keyed on a string pk, with a GSI keyed on a string gk."""
    with scoped_table(
        dynamodb_client,
        attribute_definitions=[
            {"AttributeName": "pk", "AttributeType": "S"},
            {"AttributeName": "gk", "AttributeType": "S"},
        ],
        GlobalSecondaryIndexes=[{
            "IndexName": "gidx",
            "KeySchema": [{"AttributeName": "gk", "KeyType": "HASH"}],
            "Projection": {"ProjectionType": "ALL"},
        }],
    ) as name:
        yield name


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

    def test_it_comes_ahead_of_the_same_items_empty_key(self, dynamodb_client, table):
        self._assert_update_wording(dynamodb_client, table, _txn_update({"S": ""}, OVERSIZED, MAX))

    @pytest.mark.parametrize("first", [True, False], ids=["update-first", "update-last"])
    def test_the_4_mb_request_total_comes_first(self, dynamodb_client, table, first):
        puts = [{"Put": {"Item": {"pk": {"S": f"p{i}"}, "b": {"S": "x" * 390_000}}}} for i in range(11)]
        big = _txn_update({"S": "u1"}, OVERSIZED, MAX)
        err = self._refused(dynamodb_client, table, *([big] + puts if first else puts + [big]))["Error"]
        # The service words it "Transaction payload size cannot exceed 4MB.
        # Payload Size: N"; ExtendDB has its own wording (#2031).
        assert err["Code"] == "ValidationException"
        assert err["Message"] != UPDATE_WORDING

    @pytest.mark.parametrize("earlier", [
        {"Put": {"Item": {"pk": {"S": "u3"}, "gk": {"N": "1"}}}},
        {"Update": {"Key": {"pk": {"S": "u2"}}, "UpdateExpression": "SET gk = :g",
                    "ExpressionAttributeValues": {":g": {"N": "1"}}}},
    ], ids=["put", "update"])
    def test_an_earlier_index_key_type_fault_comes_first(self, dynamodb_client, table, earlier):
        err = self._refused(dynamodb_client, table, earlier, _txn_update({"S": "u1"}, OVERSIZED, MAX))
        assert err["Error"]["Code"] == "TransactionCanceledException"
        reasons = err["CancellationReasons"]
        assert [r["Code"] for r in reasons] == ["ValidationError", "None"]
        assert reasons[0]["Message"].startswith("One or more parameter values were invalid: Type mismatch for Index Key")

    def test_it_comes_ahead_of_its_own_index_key_type_fault(self, dynamodb_client, table):
        self._assert_update_wording(
            dynamodb_client, table,
            _txn_update({"S": "u1"}, OVERSIZED + ", gk = :g", MAX,
                        ExpressionAttributeValues={":v": {"S": "x" * MAX}, ":g": {"N": "1"}}),
        )

    def test_it_comes_ahead_of_a_later_index_key_type_fault(self, dynamodb_client, table):
        self._assert_update_wording(
            dynamodb_client, table,
            _txn_update({"S": "u1"}, OVERSIZED, MAX),
            {"Put": {"Item": {"pk": {"S": "u3"}, "gk": {"N": "1"}}}},
        )
