# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""Operator cap on the ConditionExpression of a TransactWriteItems member.

Amazon DynamoDB refuses a member condition with more than 300 operators
before the transaction runs, with ``Invalid ConditionExpression: The
expression contains too many operators; operator count: <n>`` and no
``1 validation error detected: `` prefix, as it counts a PutItem condition.
An undefined value in the condition comes before the count. The count comes
before the member's UpdateExpression, its unused values, the condition size,
a later member's faults and every table lookup.

Every expected text was measured against Amazon DynamoDB in us-east-1 on
2026-11-19, 2026-12-15 or 2026-12-24, each request twice with the same
answer.

Dual-target against Amazon DynamoDB and extenddb.
"""

from __future__ import annotations

from expression_fault_helpers import NAMES, VALUES, _error, _validation, chain, table  # noqa: F401

TOO_MANY = "Invalid ConditionExpression: The expression contains too many operators; operator count: "
ABSENT = {"pk": {"S": "absent"}, "sk": {"S": "absent"}}


def _member(kind, table_name, condition, **extra):
    body = {
        "TableName": table_name,
        "ConditionExpression": condition,
        "ExpressionAttributeNames": NAMES,
        "ExpressionAttributeValues": VALUES,
    }
    body["Item" if kind == "Put" else "Key"] = ABSENT
    body.update(extra)
    return {kind: body}


def _undefined(table_name):
    # A condition whose :v no ExpressionAttributeValues defines.
    return {
        "ConditionCheck": {
            "TableName": table_name,
            "Key": {"pk": {"S": "em-twc-a"}, "sk": {"S": "b"}},
            "ConditionExpression": "sk = :v",
        }
    }


def _transact(client, *members):
    return lambda: client.transact_write_items(TransactItems=list(members))


class TestTransactWriteOperatorCount:
    def test_each_member_kind_is_counted(self, dynamodb_client, table):
        cond = chain("#v = :v", 151)
        for kind, extra in (
            ("Put", {}),
            ("Delete", {}),
            ("ConditionCheck", {}),
            ("Update", {"UpdateExpression": "SET notes = :d"}),
        ):
            msg = _validation(_transact(dynamodb_client, _member(kind, table, cond, **extra)))
            assert msg == f"{TOO_MANY}301", kind

    def test_counts_as_put_item_counts(self, dynamodb_client, table):
        for expr, count in (
            (chain("#v = :v", 200), 399),
            (chain("#v = :v", 300), 599),
            (chain("size(#v) = :n", 101), 302),
        ):
            values = {":n": {"N": "1"}} if ":n" in expr else VALUES
            member = _member("Put", table, expr, ExpressionAttributeValues=values)
            assert _validation(_transact(dynamodb_client, member)) == f"{TOO_MANY}{count}"

    def test_the_cap_is_evaluated(self, dynamodb_client, table):
        # 300 operators: the service runs the transaction.
        member = _member("ConditionCheck", table, "NOT (" + chain("#v = :v", 150) + ")")
        dynamodb_client.transact_write_items(TransactItems=[member])
        code, msg = _error(_transact(dynamodb_client, _member("Put", table, chain("#v = :v", 150))))
        assert code == "TransactionCanceledException", msg

    def test_an_undefined_value_beats_the_count(self, dynamodb_client, table):
        for expr in (
            chain("#v = :v", 150) + " OR #v = :zz",
            "#v = :zz OR " + chain("#v = :v", 150),
        ):
            msg = _validation(_transact(dynamodb_client, _member("Put", table, expr)))
            assert msg == (
                "Invalid ConditionExpression: An expression attribute value used in "
                "expression is not defined; attribute value: :zz"
            ), expr

    def test_the_count_beats_the_member_update_and_unused_faults(self, dynamodb_client, table):
        cond = chain("#v = :v", 151)
        for extra in (
            {"UpdateExpression": "SET notes = :d"},
            {"UpdateExpression": "SET a ="},
        ):
            member = _member("Update", table, cond, **extra)
            assert _validation(_transact(dynamodb_client, member)) == f"{TOO_MANY}301", extra
        unused = _member("Put", table, cond, ExpressionAttributeValues={**VALUES, ":u": {"S": "u"}})
        assert _validation(_transact(dynamodb_client, unused)) == f"{TOO_MANY}301"

    def test_the_count_beats_the_condition_size(self, dynamodb_client, table):
        values = {":a": {"S": "x" * 1048576}, ":b": {"S": "y"}}
        cond = "held = :a OR " + chain("held = :b", 150)
        member = {
            "ConditionCheck": {
                "TableName": table,
                "Key": ABSENT,
                "ConditionExpression": cond,
                "ExpressionAttributeValues": values,
            }
        }
        assert _validation(_transact(dynamodb_client, member)) == f"{TOO_MANY}301"

    def test_the_count_beats_a_missing_table_and_later_members(
        self, dynamodb_client, table, unique_table_name
    ):
        cond = chain("#v = :v", 151)
        missing = unique_table_name
        put = _member("Put", missing, cond, Item={"pk": {"S": "absent"}})
        assert _validation(_transact(dynamodb_client, put)) == f"{TOO_MANY}301"
        later_missing = {
            "ConditionCheck": {
                "TableName": missing,
                "Key": {"pk": {"S": "x"}},
                "ConditionExpression": "attribute_exists(pk)",
            }
        }
        undefined = _undefined(table)
        for second in (later_missing, undefined):
            msg = _validation(_transact(dynamodb_client, _member("ConditionCheck", table, cond), second))
            assert msg == f"{TOO_MANY}301"

    def test_an_earlier_member_fault_beats_the_count(self, dynamodb_client, table):
        first = _undefined(table)
        msg = _validation(
            _transact(dynamodb_client, first, _member("ConditionCheck", table, chain("#v = :v", 151)))
        )
        assert msg == (
            "Invalid ConditionExpression: An expression attribute value used in "
            "expression is not defined; attribute value: :v"
        )

    def test_a_later_member_over_the_cap_is_refused(self, dynamodb_client, table):
        first = {
            "ConditionCheck": {
                "TableName": table,
                "Key": {"pk": {"S": "p1"}, "sk": {"S": "s1"}},
                "ConditionExpression": "attribute_exists(pk)",
            }
        }
        msg = _validation(
            _transact(dynamodb_client, first, _member("ConditionCheck", table, chain("#v = :v", 151)))
        )
        assert msg == f"{TOO_MANY}301"
