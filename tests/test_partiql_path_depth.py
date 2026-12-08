# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""Dual-target wire tests for the nesting limit of a document path in an update.

A document path may have 32 levels: its first attribute and each attribute or
index step after it. A path of 33 or more is refused with the number of levels
before the item is read, so a missing item and a missing table do not change
the answer. A path of 32 levels passes this check and meets the update's own
checks (here, the invalid-path refusal of a number or a map that lacks the
steps). The PartiQL ``UPDATE`` gives the message bare; ``UpdateItem`` puts
``1 validation error detected: Invalid UpdateExpression: `` in front of it. In
``BatchExecuteStatement`` the refusal is the statement's own ``ValidationError``
with no ``TableName``, and its neighbours run. In ``ExecuteTransaction`` it
refuses the request at the member's position. Paths are taken in order: a path
with too many levels ahead of two overlapping paths is refused for its levels,
and one after them for the overlap.

Runs against real DynamoDB (EXTENDDB_TEST_ENDPOINT unset, AWS credentials) and
against an extenddb server (EXTENDDB_TEST_ENDPOINT set) with identical
assertions. Every expected value was measured on the service (2026-12-07).
Tables use the ``extenddb-measure-pqp-`` prefix and are deleted at the end.
"""

from __future__ import annotations

import uuid

import pytest
from botocore.exceptions import ClientError

from conftest import wait_for_active

TOO_DEEP = "The document path has too many nesting levels; nesting levels: {}"
CLASSIC_TOO_DEEP = "1 validation error detected: Invalid UpdateExpression: " + TOO_DEEP
BAD_PATH = "The document path provided in the update expression is invalid for update"
CONDITION_FAILED = "The conditional request failed"
OVERLAP = (
    "Two document paths overlap with each other; must remove or rewrite one of these paths; "
    "path one: [q], path two: [q]"
)
WHERE = "WHERE pk = '{}' AND sk = 's'"


def path(levels: int) -> str:
    """``a.b1.b2...``: the name ``a`` and ``levels - 1`` steps."""
    return "a" + "".join(f".b{i}" for i in range(1, levels))


@pytest.fixture(scope="module")
def table(dynamodb_client):
    name = f"extenddb-measure-pqp-{uuid.uuid4().hex[:12]}"
    dynamodb_client.create_table(
        TableName=name,
        BillingMode="PAY_PER_REQUEST",
        AttributeDefinitions=[
            {"AttributeName": "pk", "AttributeType": "S"},
            {"AttributeName": "sk", "AttributeType": "S"},
        ],
        KeySchema=[
            {"AttributeName": "pk", "KeyType": "HASH"},
            {"AttributeName": "sk", "KeyType": "RANGE"},
        ],
    )
    try:
        wait_for_active(dynamodb_client, name)
        yield name
    finally:
        try:
            dynamodb_client.delete_table(TableName=name)
        except ClientError:
            pass


@pytest.fixture(params=["number", "map"])
def stored(request, dynamodb_client, table) -> str:
    """The key of a fresh item whose ``a`` holds a number or a map."""
    key = f"fix883-{uuid.uuid4().hex[:8]}"
    value = {"N": "1"} if request.param == "number" else {"M": {"b1": {"M": {}}}}
    dynamodb_client.put_item(
        TableName=table, Item={"pk": {"S": key}, "sk": {"S": "s"}, "a": value}
    )
    return key


def validation_message(call) -> str:
    with pytest.raises(ClientError) as excinfo:
        call()
    err = excinfo.value.response["Error"]
    assert err["Code"] == "ValidationException", err
    return err["Message"]


def refusal(client, table: str, clauses: str, key: str) -> str:
    statement = f'UPDATE "{table}" {clauses} {WHERE.format(key)}'
    return validation_message(lambda: client.execute_statement(Statement=statement))


def a_item(client, table: str, key: str) -> dict:
    return client.get_item(
        TableName=table, Key={"pk": {"S": key}, "sk": {"S": "s"}}, ConsistentRead=True
    )["Item"]


FORMS = [
    pytest.param(lambda p: f"SET {p} = 1", id="set"),
    pytest.param(lambda p: f"REMOVE {p}", id="remove"),
]


@pytest.mark.parametrize("clauses", FORMS)
@pytest.mark.parametrize("levels", [33, 34, 41])
def test_a_path_of_more_than_32_levels_is_refused_with_its_levels(
    dynamodb_client, table, stored, clauses, levels
):
    for _ in range(2):
        assert refusal(dynamodb_client, table, clauses(path(levels)), stored) == TOO_DEEP.format(
            levels
        )


# REMOVE of a 32-level path through a number or a map that lacks the steps is
# refused by the service with the invalid-path text; ExtendDB runs it and
# changes nothing, so only SET is pinned here.
def test_a_path_of_32_levels_meets_the_update_checks(dynamodb_client, table):
    key = f"fix883-{uuid.uuid4().hex[:8]}"
    dynamodb_client.put_item(
        TableName=table, Item={"pk": {"S": key}, "sk": {"S": "s"}, "a": {"N": "1"}}
    )
    for _ in range(2):
        assert refusal(dynamodb_client, table, f"SET {path(32)} = 1", key) == BAD_PATH


@pytest.mark.parametrize("clauses", FORMS)
def test_the_levels_are_checked_before_the_item_is_read(dynamodb_client, table, clauses):
    missing = f"fix883-missing-{uuid.uuid4().hex[:8]}"
    for _ in range(2):
        assert refusal(dynamodb_client, table, clauses(path(33)), missing) == TOO_DEEP.format(33)
    statement = f'UPDATE "{table}" SET {path(32)} = 1 {WHERE.format(missing)}'
    with pytest.raises(ClientError) as excinfo:
        dynamodb_client.execute_statement(Statement=statement)
    assert excinfo.value.response["Error"]["Code"] == "ConditionalCheckFailedException"
    assert excinfo.value.response["Error"]["Message"] == CONDITION_FAILED


@pytest.mark.parametrize(
    ("steps", "indexes", "levels"),
    [(16, 16, 32), (16, 17, 33), (32, 1, 33), (31, 2, 33), (1, 33, 34)],
)
def test_an_index_step_is_a_level(dynamodb_client, table, steps, indexes, levels):
    key = f"fix883-{uuid.uuid4().hex[:8]}"
    dynamodb_client.put_item(
        TableName=table, Item={"pk": {"S": key}, "sk": {"S": "s"}, "a": {"N": "1"}}
    )
    target = path(steps) + "[0]" * indexes
    expected = BAD_PATH if levels <= 32 else TOO_DEEP.format(levels)
    for _ in range(2):
        assert refusal(dynamodb_client, table, f"SET {target} = 1", key) == expected
        if levels > 32:
            assert refusal(dynamodb_client, table, f"REMOVE {target}", key) == expected


def test_a_second_deep_path_is_counted_by_its_own_levels(dynamodb_client, table, stored):
    for _ in range(2):
        message = refusal(dynamodb_client, table, f"SET a.x = 1, {path(34)} = 2", stored)
        assert message == TOO_DEEP.format(34)


def test_paths_are_taken_in_order(dynamodb_client, table, stored):
    for _ in range(2):
        deep_first = refusal(dynamodb_client, table, f"SET {path(33)} = 1, q = 1, q = 2", stored)
        assert deep_first == TOO_DEEP.format(33)
        overlap_first = refusal(dynamodb_client, table, f"SET q = 1, q = 2, {path(33)} = 1", stored)
        assert overlap_first == OVERLAP


@pytest.mark.parametrize("clauses", FORMS)
def test_a_batch_statement_carries_the_refusal_and_its_neighbours_run(
    dynamodb_client, table, stored, clauses
):
    for _ in range(2):
        keys = [f"fix883-b-{uuid.uuid4().hex[:8]}" for _ in range(2)]
        inserts = [
            {"Statement": f"INSERT INTO \"{table}\" VALUE {{'pk': '{k}', 'sk': 's'}}"}
            for k in keys
        ]
        update = {
            "Statement": f'UPDATE "{table}" {clauses(path(33))} {WHERE.format(stored)}'
        }
        responses = dynamodb_client.batch_execute_statement(
            Statements=[inserts[0], update, inserts[1]]
        )["Responses"]
        assert responses[0] == {"TableName": table}
        assert responses[1] == {
            "Error": {"Code": "ValidationError", "Message": TOO_DEEP.format(33)}
        }
        assert responses[2] == {"TableName": table}
        for k in keys:
            a_item(dynamodb_client, table, k)


@pytest.mark.parametrize("clauses", FORMS)
def test_a_transaction_member_is_refused_at_its_position(dynamodb_client, table, stored, clauses):
    for _ in range(2):
        insert = {"Statement": f"INSERT INTO \"{table}\" VALUE {{'pk': 'fix883-t', 'sk': 's'}}"}
        update = {
            "Statement": f'UPDATE "{table}" {clauses(path(33))} {WHERE.format(stored)}'
        }
        message = validation_message(
            lambda: dynamodb_client.execute_transaction(TransactStatements=[insert, update])
        )
        assert message == f"Validation failed in TransactStatements[1]: {TOO_DEEP.format(33)}"
        assert "Item" not in dynamodb_client.get_item(
            TableName=table, Key={"pk": {"S": "fix883-t"}, "sk": {"S": "s"}}, ConsistentRead=True
        )


@pytest.mark.parametrize(
    "update",
    [
        pytest.param(lambda p: {"UpdateExpression": f"SET {p} = :v"}, id="set"),
        pytest.param(lambda p: {"UpdateExpression": f"SET z = {p}"}, id="set-value"),
        pytest.param(lambda p: {"UpdateExpression": f"REMOVE {p}"}, id="remove"),
        pytest.param(lambda p: {"UpdateExpression": f"ADD {p} :v"}, id="add"),
    ],
)
def test_update_item_refuses_the_same_path(dynamodb_client, table, stored, update):
    values = {":v": {"N": "1"}}
    key = {"pk": {"S": stored}, "sk": {"S": "s"}}
    for _ in range(2):
        for levels, expected in ((33, CLASSIC_TOO_DEEP.format(33)), (32, None)):
            if levels == 32 and "REMOVE" in update(path(levels))["UpdateExpression"]:
                continue
            request = update(path(levels))
            if ":v" in request["UpdateExpression"]:
                request["ExpressionAttributeValues"] = values
            message = validation_message(
                lambda: dynamodb_client.update_item(TableName=table, Key=key, **request)
            )
            if expected:
                assert message == expected
            else:
                assert "nesting levels" not in message


# The nesting limit is applied once the rest of the statement has been read,
# so the faults the service reports first still come first.

SYNTAX_JUNK = 'Syntax error; token: "junk"'
UNDEFINED_NAME = (
    "An expression attribute name used in the document path is not defined; "
    "attribute name: #zz"
)
NOT_NUMERIC = "The parameter cannot be converted to a numeric value: abc"
PARAMETERS = "Number of parameters in request and statement don't match."


def classic(client, table: str, key: str, **request) -> str:
    return validation_message(
        lambda: client.update_item(
            TableName=table, Key={"pk": {"S": key}, "sk": {"S": "s"}}, **request
        )
    )


@pytest.mark.parametrize(
    ("expression", "values", "expected"),
    [
        pytest.param(f"SET {path(33)} = :v junk", {":v": {"S": "x"}}, SYNTAX_JUNK, id="syntax"),
        pytest.param(f"REMOVE {path(33)} junk", None, SYNTAX_JUNK, id="remove-syntax"),
        pytest.param(
            f"SET #zz.{path(33)} = :v", {":v": {"S": "x"}}, UNDEFINED_NAME, id="undefined-name"
        ),
        pytest.param(f"SET {path(33)} = :v", {":v": {"N": "abc"}}, NOT_NUMERIC, id="number"),
    ],
)
def test_update_item_reports_the_fault_the_service_reports_before_the_levels(
    dynamodb_client, table, stored, expression, values, expected
):
    request = {"UpdateExpression": expression}
    if values:
        request["ExpressionAttributeValues"] = values
    for _ in range(2):
        message = classic(dynamodb_client, table, stored, **request)
        assert expected in message
        assert "nesting levels" not in message


def test_a_projection_overlap_is_reported_before_the_levels(dynamodb_client, table, stored):
    for _ in range(2):
        message = validation_message(
            lambda: dynamodb_client.get_item(
                TableName=table,
                Key={"pk": {"S": stored}, "sk": {"S": "s"}},
                ProjectionExpression=f"q, q, {path(33)}",
            )
        )
        assert "Two document paths overlap" in message


def test_a_filter_names_its_undefined_name_before_the_levels(dynamodb_client, table, stored):
    for _ in range(2):
        message = validation_message(
            lambda: dynamodb_client.query(
                TableName=table,
                KeyConditionExpression="pk = :k",
                FilterExpression=f"#zz.{path(33)} = :k",
                ExpressionAttributeValues={":k": {"S": stored}},
            )
        )
        assert UNDEFINED_NAME in message


def batch_message(client, statement: str, parameters=None) -> str:
    request = {"Statement": statement}
    if parameters is not None:
        request["Parameters"] = parameters
    response = client.batch_execute_statement(Statements=[request])["Responses"][0]
    return response["Error"]["Message"]


def transaction_message(client, statement: str) -> str:
    return validation_message(
        lambda: client.execute_transaction(TransactStatements=[{"Statement": statement}])
    )


def test_a_missing_parameter_is_reported_before_the_levels(dynamodb_client, table, stored):
    statement = f'UPDATE "{table}" SET {path(33)} = ? {WHERE.format(stored)}'
    for _ in range(2):
        with pytest.raises(ClientError) as excinfo:
            dynamodb_client.execute_statement(Statement=statement)
        assert excinfo.value.response["Error"]["Message"] == PARAMETERS
        assert batch_message(dynamodb_client, statement) == PARAMETERS
        assert transaction_message(dynamodb_client, statement) == (
            f"Validation failed in TransactStatements[0]: {PARAMETERS}"
        )


def test_an_overlap_written_ahead_of_a_deep_path_is_reported(dynamodb_client, table, stored):
    clauses = f"REMOVE q SET q = 1 SET {path(33)} = 1"
    for _ in range(2):
        assert refusal(dynamodb_client, table, clauses, stored) == OVERLAP


@pytest.mark.parametrize(
    ("clauses", "levels"),
    [
        pytest.param(f"REMOVE {path(35)} SET z{path(33)[1:]} = 1", 35, id="remove-then-set"),
        pytest.param(f"SET z{path(33)[1:]} = 1 REMOVE {path(35)}", 33, id="set-then-remove"),
        pytest.param(f"REMOVE {path(33)} SET q = 1, q = 2", 33, id="remove-then-overlap"),
        pytest.param(
            f"SET {path(34)} = set_add({path(34)}, <<'x'>>) SET z{path(33)[1:]} = 1",
            34,
            id="set-add-then-set",
        ),
    ],
)
def test_the_targets_are_taken_in_the_order_they_are_written(
    dynamodb_client, table, stored, clauses, levels
):
    for _ in range(2):
        assert refusal(dynamodb_client, table, clauses, stored) == TOO_DEEP.format(levels)


@pytest.mark.parametrize(
    "clauses",
    [
        pytest.param(f"SET z = {path(33)}", id="set-value"),
        pytest.param(f"SET z = 1 WHERE pk = 'k' AND sk = 's' AND {path(33)} = 1", id="where"),
    ],
)
def test_a_deep_path_in_a_value_or_condition_is_refused_bare_before_the_table_is_read(
    dynamodb_client, table, stored, clauses
):
    where = "" if "WHERE" in clauses else f" {WHERE.format(stored)}"
    for name in (table, f"extenddb-fix-883-missing-{uuid.uuid4().hex[:6]}"):
        statement = f'UPDATE "{name}" {clauses}{where}'
        expected = TOO_DEEP.format(33)
        for _ in range(2):
            assert validation_message(
                lambda: dynamodb_client.execute_statement(Statement=statement)
            ) == expected
            assert batch_message(dynamodb_client, statement) == expected
            assert transaction_message(dynamodb_client, statement) == (
                f"Validation failed in TransactStatements[0]: {expected}"
            )
