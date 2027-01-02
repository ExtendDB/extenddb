# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""Expression size-limit validation.

Amazon DynamoDB caps each expression string at 4096 bytes, measured on the
raw expression text (before #name / :value substitution). Over the limit it
returns ``Invalid <Param>: Expression size has exceeded the maximum allowed
size;``.

A captured quirk: the `` expression size: <N>`` suffix (N = raw byte length)
depends on the operation, not only on the expression. A Scan FilterExpression
and a ConditionExpression inside TransactWriteItems carry it; a Query
FilterExpression, a ConditionExpression on PutItem, UpdateItem, or DeleteItem,
ProjectionExpression, UpdateExpression, and KeyConditionExpression do not.
PutItem, UpdateItem, and DeleteItem also wrap the message in
``1 validation error detected: ``.

Messages captured directly from Amazon DynamoDB (us-east-1, re-measured
2026-10-14). Dual-target against Amazon DynamoDB and extenddb.
"""

from __future__ import annotations

import pytest
from botocore.exceptions import ClientError

from conftest import scoped_table

MAX = 4096
PREFIX = "Expression size has exceeded the maximum allowed size;"


@pytest.fixture(scope="class")
def hash_table(dynamodb_client):
    """Hash-only table for the class, deleted on teardown."""
    with scoped_table(dynamodb_client) as name:
        dynamodb_client.put_item(
            TableName=name,
            Item={"pk": {"S": "k1"}, "foo": {"S": "a"}},
        )
        yield name


def _name_of_len(total: int) -> str:
    """A single valid attribute-name path of exactly ``total`` bytes."""
    return "a" + "z" * (total - 1)


# A request's ExpressionAttributeValues may hold 2 MiB, sized as an item whose
# attribute names are the placeholders (``:a`` is 2 bytes). A condition or
# filter may hold 1 MiB: its text plus, once per use, each name and value it
# holds. A PartiQL statement's parameters have neither limit. Measured on
# Amazon DynamoDB (us-east-1, 2026-12-13), each request twice.
VALUES_MAX = 2 * 1024 * 1024
RESOLVED_MAX = 1024 * 1024
BIG = VALUES_MAX + 1
COND = "attribute_exists(pk) OR foo = :a"
N = RESOLVED_MAX - len(COND)
ENVELOPE = "1 validation error detected: "
VALUES_TOO_LARGE = "ExpressionAttributeValues exceeds max size"
VALUES_REFUSED = ("ValidationException", ENVELOPE + VALUES_TOO_LARGE)
VALUES_REFUSED_BARE = ("ValidationException", VALUES_TOO_LARGE)
CONDITION_REFUSED = ("ValidationException", f"{ENVELOPE}Invalid ConditionExpression: {PREFIX}")
# A number the service cannot read in the values comes ahead of their size.
NUMBER_COND = "foo = :big OR foo = :n"
NOT_A_NUMBER = "The parameter cannot be converted to a numeric value: abc"
NUMBER_REFUSED = ("ValidationException", ENVELOPE + NOT_A_NUMBER)
NUMBER_REFUSED_BARE = ("ValidationException", NOT_A_NUMBER)
# The operator count comes ahead of the size of a condition or filter with its
# values (measured 2026-12-15).
OPERATORS_301 = "foo = :a" + " OR foo = :b" * 150
TOO_MANY_OPERATORS = "The expression contains too many operators; operator count: 301"


def _s(length: int, char: str = "x") -> dict:
    return {"S": char * length}


def _number_values() -> dict:
    return {":big": _s(BIG), ":n": {"N": "abc"}}


def _operator_values() -> dict:
    return {":a": _s(RESOLVED_MAX), ":b": _s(1)}


def _update(cond, values, names=None):
    """UpdateItem of k1 with a condition and no update."""

    def build(table):
        kwargs = {
            "TableName": table,
            "Key": {"pk": {"S": "k1"}},
            "ConditionExpression": cond,
            "ExpressionAttributeValues": values(),
        }
        if names:
            kwargs["ExpressionAttributeNames"] = names
        return "update_item", kwargs

    return build


def _put(values, cond=None):
    def build(table):
        kwargs = {
            "TableName": table,
            "Item": {"pk": {"S": "sz-new"}},
            "ExpressionAttributeValues": values(),
        }
        if cond is not None:
            kwargs["ConditionExpression"] = cond
        return "put_item", kwargs

    return build


def _delete(cond, values):
    def build(table):
        return "delete_item", {
            "TableName": table,
            "Key": {"pk": {"S": "k1"}},
            "ConditionExpression": cond,
            "ExpressionAttributeValues": values(),
        }

    return build


def _query(filt, values):
    def build(table):
        return "query", {
            "TableName": table,
            "KeyConditionExpression": "pk = :p",
            "FilterExpression": filt,
            "ExpressionAttributeValues": {":p": {"S": "k1"}, **values()},
        }

    return build


def _scan(filt, values):
    def build(table):
        return "scan", {
            "TableName": table,
            "FilterExpression": filt,
            "ExpressionAttributeValues": values(),
        }

    return build


def _transact(member, body):
    def build(table):
        return "transact_write_items", {"TransactItems": [{member: {"TableName": table, **body()}}]}

    return build


def _statement(text, parameter):
    def build(table):
        return "execute_statement", {
            "Statement": text.format(table=table),
            "Parameters": [parameter()],
        }

    return build


SUBSTITUTED_ROWS = {
    "condition-at-bound": (_update(COND, lambda: {":a": _s(N)}), None),
    "condition-past-bound": (_update(COND, lambda: {":a": _s(N + 1)}), CONDITION_REFUSED),
    "condition-set-members": (
        _update(COND, lambda: {":a": {"SS": ["x" * 524_271, "y" * (N + 1 - 524_271)]}}),
        CONDITION_REFUSED,
    ),
    "condition-value-read-twice": (
        _update(COND + " OR foo = :a", lambda: {":a": _s(600_000)}),
        CONDITION_REFUSED,
    ),
    "condition-name-at-bound": (
        _update("attribute_exists(pk) OR #f = :a", lambda: {":a": _s(N - 2)}, {"#f": "foo"}),
        None,
    ),
    "condition-name-past-bound": (
        _update("attribute_exists(pk) OR #f = :a", lambda: {":a": _s(N - 1)}, {"#f": "foo"}),
        CONDITION_REFUSED,
    ),
    # A name counts at each use (measured 2026-12-15: a name of 65,535 bytes
    # used 15 times passes, used 17 times is refused).
    "condition-name-used-15-times": (
        _update(" OR ".join(["#f = :a"] * 15), lambda: {":a": _s(1)}, {"#f": "f" * 65_535}),
        ("ConditionalCheckFailedException", "The conditional request failed"),
    ),
    "condition-name-used-17-times": (
        _update(" OR ".join(["#f = :a"] * 17), lambda: {":a": _s(1)}, {"#f": "f" * 65_535}),
        CONDITION_REFUSED,
    ),
    "values-at-bound": (_update(COND, lambda: {":a": _s(VALUES_MAX - 2)}), CONDITION_REFUSED),
    "values-past-bound": (_update(COND, lambda: {":a": _s(VALUES_MAX - 1)}), VALUES_REFUSED),
    "values-long-placeholder": (
        _update("attribute_exists(pk) OR foo = :abcd", lambda: {":abcd": _s(VALUES_MAX - 4)}),
        VALUES_REFUSED,
    ),
    "values-map": (
        _update(COND, lambda: {":a": {"M": {"x": _s(VALUES_MAX - 6)}}}),
        VALUES_REFUSED,
    ),
    "values-before-empty-condition": (_update("", lambda: {":big": _s(BIG)}), VALUES_REFUSED),
    # PutItem and DeleteItem too (measured 2026-12-15).
    "put-values-before-empty-condition": (_put(lambda: {":big": _s(BIG)}, ""), VALUES_REFUSED),
    "delete-values-before-empty-condition": (
        _delete("", lambda: {":big": _s(BIG)}),
        VALUES_REFUSED,
    ),
    # Query and Scan size the values ahead of an empty filter or key condition
    # too (measured 2026-12-15).
    "query-values-before-empty-filter": (
        _query("", lambda: {":big": _s(BIG)}),
        VALUES_REFUSED_BARE,
    ),
    "scan-values-before-empty-filter": (_scan("", lambda: {":big": _s(BIG)}), VALUES_REFUSED_BARE),
    "query-values-before-empty-key-condition": (
        lambda table: (
            "query",
            {
                "TableName": table,
                "KeyConditionExpression": "",
                "ExpressionAttributeValues": {":big": _s(BIG)},
            },
        ),
        VALUES_REFUSED_BARE,
    ),
    "values-number-first": (_update(NUMBER_COND, _number_values), NUMBER_REFUSED),
    "values-number-overflow": (
        _update("attribute_exists(pk) OR foo = :n", lambda: {":n": {"N": "1e999999999999999"}}),
        (
            "ValidationException",
            ENVELOPE + "Number overflow. Attempting to store a number with magnitude larger "
            "than supported range",
        ),
    ),
    "put-values-number-first": (_put(_number_values, NUMBER_COND), NUMBER_REFUSED),
    "delete-values-number-first": (_delete(NUMBER_COND, _number_values), NUMBER_REFUSED),
    "query-values-number-first": (_query(NUMBER_COND, _number_values), NUMBER_REFUSED_BARE),
    "transact-values-number-first": (
        _transact(
            "ConditionCheck",
            lambda: {
                "Key": {"pk": {"S": "k1"}},
                "ConditionExpression": NUMBER_COND,
                "ExpressionAttributeValues": _number_values(),
            },
        ),
        NUMBER_REFUSED_BARE,
    ),
    "put-values-no-condition": (_put(lambda: {":big": _s(BIG)}), VALUES_REFUSED),
    "delete-values": (_delete("foo = :big", lambda: {":big": _s(BIG)}), VALUES_REFUSED),
    "query-values": (_query("foo = :big", lambda: {":big": _s(BIG)}), VALUES_REFUSED_BARE),
    "scan-values": (_scan("foo = :big", lambda: {":big": _s(BIG)}), VALUES_REFUSED_BARE),
    "transact-values": (
        _transact(
            "ConditionCheck",
            lambda: {
                "Key": {"pk": {"S": "k1"}},
                "ConditionExpression": "foo = :big",
                "ExpressionAttributeValues": {":big": _s(BIG)},
            },
        ),
        VALUES_REFUSED_BARE,
    ),
    "transact-put-values-no-expression": (
        _transact(
            "Put",
            lambda: {"Item": {"pk": {"S": "sz-put"}}, "ExpressionAttributeValues": {":big": _s(BIG)}},
        ),
        None,
    ),
    # An Update member with no condition gets the values check (measured
    # 2026-12-15).
    "transact-update-values-no-condition": (
        _transact(
            "Update",
            lambda: {
                "Key": {"pk": {"S": "k1"}},
                "UpdateExpression": "SET bar = :big",
                "ExpressionAttributeValues": {":big": _s(BIG)},
            },
        ),
        VALUES_REFUSED_BARE,
    ),
    "query-filter-past-bound": (
        _query("foo = :a", lambda: {":a": _s(RESOLVED_MAX - 7)}),
        ("ValidationException", f"Invalid FilterExpression: {PREFIX}"),
    ),
    "scan-filter-at-bound": (_scan("foo = :a", lambda: {":a": _s(RESOLVED_MAX - 8)}), None),
    "scan-filter-past-bound": (
        _scan("foo = :a", lambda: {":a": _s(RESOLVED_MAX - 7)}),
        ("ValidationException", f"Invalid FilterExpression: {PREFIX}"),
    ),
    "transact-condition-past-bound": (
        _transact(
            "ConditionCheck",
            lambda: {
                "Key": {"pk": {"S": "k1"}},
                "ConditionExpression": COND,
                "ExpressionAttributeValues": {":a": _s(N + 1)},
            },
        ),
        ("ValidationException", f"Invalid ConditionExpression: {PREFIX}"),
    ),
    "condition-undefined-value-first": (
        _update("foo = :a OR foo = :zz", lambda: {":a": _s(RESOLVED_MAX)}),
        (
            "ValidationException",
            ENVELOPE + "Invalid ConditionExpression: An expression attribute value used in "
            "expression is not defined; attribute value: :zz",
        ),
    ),
    "put-operator-count-first": (
        _put(_operator_values, OPERATORS_301),
        ("ValidationException", f"{ENVELOPE}Invalid ConditionExpression: {TOO_MANY_OPERATORS}"),
    ),
    "query-operator-count-first": (
        _query(OPERATORS_301, _operator_values),
        ("ValidationException", f"Invalid FilterExpression: {TOO_MANY_OPERATORS}"),
    ),
    "scan-operator-count-first": (
        _scan(OPERATORS_301, _operator_values),
        ("ValidationException", f"Invalid FilterExpression: {TOO_MANY_OPERATORS}"),
    ),
    "partiql-select-parameter": (
        _statement("SELECT * FROM \"{table}\" WHERE pk = 'k1' AND foo = ?", lambda: _s(BIG)),
        None,
    ),
    "partiql-update-parameter": (
        _statement(
            "UPDATE \"{table}\" SET bar = 'x' WHERE pk = 'k1' AND foo = ?",
            lambda: _s(1_048_600),
        ),
        ("ConditionalCheckFailedException", "The conditional request failed"),
    ),
}


class TestExpressionSizeLimit:
    """Each expression string is capped at 4096 raw bytes."""

    def test_projection_over_limit(self, dynamodb_client, hash_table):
        with pytest.raises(ClientError) as exc_info:
            dynamodb_client.get_item(
                TableName=hash_table,
                Key={"pk": {"S": "k1"}},
                ProjectionExpression=_name_of_len(MAX + 1),
            )
        err = exc_info.value.response["Error"]
        assert err["Code"] == "ValidationException"
        # Projection has no "expression size: N" suffix.
        assert err["Message"] == f"Invalid ProjectionExpression: {PREFIX}"

    def test_projection_at_limit_ok(self, dynamodb_client, hash_table):
        # Exactly 4096 bytes is accepted (resolves to a missing attribute).
        resp = dynamodb_client.get_item(
            TableName=hash_table,
            Key={"pk": {"S": "k1"}},
            ProjectionExpression=_name_of_len(MAX),
        )
        assert resp.get("Item", {}) == {}

    def test_filter_over_limit_has_size_suffix(self, dynamodb_client, hash_table):
        path = _name_of_len(MAX + 1)
        expr = f"{path} = :v"
        with pytest.raises(ClientError) as exc_info:
            dynamodb_client.scan(
                TableName=hash_table,
                FilterExpression=expr,
                ExpressionAttributeValues={":v": {"S": "x"}},
            )
        err = exc_info.value.response["Error"]
        assert err["Code"] == "ValidationException"
        # Filter appends the raw byte length.
        assert err["Message"] == (
            f"Invalid FilterExpression: {PREFIX} expression size: {len(expr)}"
        )

    def test_put_condition_over_limit_no_suffix_with_prefix(self, dynamodb_client, hash_table):
        path = _name_of_len(MAX + 1)
        expr = f"attribute_not_exists({path})"
        with pytest.raises(ClientError) as exc_info:
            dynamodb_client.put_item(
                TableName=hash_table,
                Item={"pk": {"S": "sztest"}},
                ConditionExpression=expr,
            )
        err = exc_info.value.response["Error"]
        assert err["Code"] == "ValidationException"
        assert err["Message"] == (
            f"1 validation error detected: Invalid ConditionExpression: {PREFIX}"
        )

    def test_transact_condition_over_limit_has_size_suffix(self, dynamodb_client, hash_table):
        path = _name_of_len(MAX + 1)
        expr = f"attribute_not_exists({path})"
        with pytest.raises(ClientError) as exc_info:
            dynamodb_client.transact_write_items(
                TransactItems=[
                    {
                        "ConditionCheck": {
                            "TableName": hash_table,
                            "Key": {"pk": {"S": "k1"}},
                            "ConditionExpression": expr,
                        }
                    }
                ]
            )
        err = exc_info.value.response["Error"]
        assert err["Code"] == "ValidationException"
        assert err["Message"] == (
            f"Invalid ConditionExpression: {PREFIX} expression size: {len(expr)}"
        )

    def test_key_condition_over_limit_no_suffix(self, dynamodb_client, hash_table):
        path = _name_of_len(MAX + 1)
        expr = f"pk = :p AND {path} = :q"
        with pytest.raises(ClientError) as exc_info:
            dynamodb_client.query(
                TableName=hash_table,
                KeyConditionExpression=expr,
                ExpressionAttributeValues={":p": {"S": "k1"}, ":q": {"S": "x"}},
            )
        err = exc_info.value.response["Error"]
        assert err["Code"] == "ValidationException"
        assert err["Message"] == f"Invalid KeyConditionExpression: {PREFIX}"

    def test_update_over_limit_no_suffix(self, dynamodb_client, hash_table):
        path = _name_of_len(MAX + 1)
        expr = f"SET {path} = :v"
        with pytest.raises(ClientError) as exc_info:
            dynamodb_client.update_item(
                TableName=hash_table,
                Key={"pk": {"S": "k1"}},
                UpdateExpression=expr,
                ExpressionAttributeValues={":v": {"S": "x"}},
            )
        err = exc_info.value.response["Error"]
        assert err["Code"] == "ValidationException"
        assert err["Message"] == (
            f"1 validation error detected: Invalid UpdateExpression: {PREFIX}"
        )

    @pytest.mark.parametrize(
        "build,expected", list(SUBSTITUTED_ROWS.values()), ids=list(SUBSTITUTED_ROWS)
    )
    def test_values_and_resolved_condition_size(
        self, dynamodb_client, hash_table, build, expected
    ):
        operation, kwargs = build(hash_table)
        call = getattr(dynamodb_client, operation)
        if expected is None:
            call(**kwargs)
            return
        with pytest.raises(ClientError) as exc_info:
            call(**kwargs)
        err = exc_info.value.response["Error"]
        assert (err["Code"], err["Message"]) == expected

    def test_size_measured_on_raw_text_not_substituted(self, dynamodb_client, hash_table):
        # 686 short #aN placeholders => raw ~4005 bytes (under limit) even though
        # the substituted form would be larger. Must be accepted.
        names = {f"#a{i}": f"attribute{i}" for i in range(686)}
        proj = ",".join(names.keys())
        assert len(proj) <= MAX
        resp = dynamodb_client.get_item(
            TableName=hash_table,
            Key={"pk": {"S": "k1"}},
            ProjectionExpression=proj,
            ExpressionAttributeNames=names,
        )
        assert resp.get("Item", {}) == {}
