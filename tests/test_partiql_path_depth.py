# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

# Which cases ran on the service: LJMart11 ran the 94 cases of 936e29de against
# us-east-1 (9 Dec) and all passed. The rows added since have not run there: the
# key condition names, index-step and text-order rows, the transaction order, the
# condition numbers and the SELECT/DELETE WHERE rows. Their texts come from
# PR 597's 12 Nov measurement and the 9 Dec review.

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
and one after them for the overlap. In ``UpdateItem`` and in a condition, filter
or projection expression each path is counted once its ``#name`` elements
resolve, in written order and ahead of every value, function, operand, section
and overlap check, so a path with too many levels is refused for its levels
whatever else the expression holds; only the syntax and an undefined name in
that path, or one ahead of it, come first.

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
MISSING_ATTRIBUTE = "The provided expression refers to an attribute that does not exist in the item"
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
        request = update(path(33))
        if ":v" in request["UpdateExpression"]:
            request["ExpressionAttributeValues"] = values
        message = validation_message(
            lambda: dynamodb_client.update_item(TableName=table, Key=key, **request)
        )
        assert message == CLASSIC_TOO_DEEP.format(33)


# A path of 32 levels meets the update's own checks: the invalid-path text for
# a SET target, and the missing-attribute text for a path in a SET value
# (measured 2026-12-07). REMOVE and ADD at 32 levels are not pinned.
@pytest.mark.parametrize(
    ("expression", "expected"),
    [
        pytest.param(f"SET {path(32)} = :v", BAD_PATH, id="set"),
        pytest.param(f"SET z = {path(32)}", MISSING_ATTRIBUTE, id="set-value"),
    ],
)
def test_update_item_meets_its_own_checks_at_32_levels(
    dynamodb_client, table, stored, expression, expected
):
    request = {"UpdateExpression": expression}
    if ":v" in expression:
        request["ExpressionAttributeValues"] = {":v": {"N": "1"}}
    for _ in range(2):
        assert classic(dynamodb_client, table, stored, **request) == expected


# A path is counted once its names resolve, so the syntax, an undefined name in
# the path and the numbers of the values come first.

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


DEEP = path(33)
CONDITION_TOO_DEEP = "1 validation error detected: Invalid ConditionExpression: " + TOO_DEEP


def test_update_item_counts_a_path_ahead_of_every_other_check(dynamodb_client, table, stored):
    values = {":v": {"S": "x"}}
    for expression, request in [
        (f"SET {DEEP} = :zz", {}),
        (f"SET q = :v, q = :v, {DEEP} = :v", {}),
        (f"SET q = :v, q.r = :v, {DEEP} = :v", {}),
        (f"REMOVE q, q, {DEEP}", {}),
        (f"SET {DEEP} = :v SET b = :v", {}),
        (f"SET {DEEP} = nosuchfn(:v)", {}),
        (f"SET {DEEP} = list_append(list_append(:v, :v), :v)", {}),
        (f"SET {DEEP} = :v + :v", {}),
        (f"SET {DEEP} = :v, #n = :v", {"ExpressionAttributeNames": {"#n": "n"}}),
        (f"SET {DEEP} = :v, #zz = :v", {}),
    ]:
        for _ in range(2):
            message = classic(
                dynamodb_client,
                table,
                stored,
                UpdateExpression=expression,
                ExpressionAttributeValues=values,
                **request,
            )
            assert message == CLASSIC_TOO_DEEP.format(33), expression


def test_update_item_counts_name_steps_as_levels(dynamodb_client, table, stored):
    steps = "#n" + ".#n" * 32
    for _ in range(2):
        message = classic(
            dynamodb_client,
            table,
            stored,
            UpdateExpression=f"SET {steps} = :zz",
            ExpressionAttributeNames={"#n": "n"},
        )
        assert message == CLASSIC_TOO_DEEP.format(33)
        message = classic(
            dynamodb_client,
            table,
            stored,
            UpdateExpression=f"SET {steps}.#n = :v",
            ExpressionAttributeNames={"#n": "n"},
            ExpressionAttributeValues={":v": {"S": "x"}},
        )
        assert message == CLASSIC_TOO_DEEP.format(34)


@pytest.mark.parametrize(
    "condition",
    [
        f"{DEEP} = :zz",
        f"nosuch({DEEP})",
        f"attribute_exists({DEEP}, :v)",
        f"begins_with({DEEP}, :n)",
        f"{DEEP} = :v AND #zz = :v",
    ],
)
def test_a_condition_counts_a_path_ahead_of_every_other_check(
    dynamodb_client, table, stored, condition
):
    for _ in range(2):
        message = classic(
            dynamodb_client,
            table,
            stored,
            UpdateExpression="SET z = :v",
            ConditionExpression=condition,
            ExpressionAttributeValues={":v": {"S": "x"}, ":n": {"N": "1"}},
        )
        assert message == CONDITION_TOO_DEEP.format(33)


@pytest.mark.parametrize("later", ["#zz = :v", "a = :zz"])
def test_a_filter_counts_a_path_ahead_of_a_later_name_or_value(
    dynamodb_client, table, stored, later
):
    for _ in range(2):
        message = validation_message(
            lambda: dynamodb_client.query(
                TableName=table,
                KeyConditionExpression="pk = :k",
                FilterExpression=f"{DEEP} = :k AND {later}",
                ExpressionAttributeValues={":k": {"S": stored}, ":v": {"S": "x"}},
            )
        )
        assert message == "Invalid FilterExpression: " + TOO_DEEP.format(33)


def test_a_projection_counts_a_path_ahead_of_a_later_name(dynamodb_client, table, stored):
    for _ in range(2):
        message = validation_message(
            lambda: dynamodb_client.get_item(
                TableName=table,
                Key={"pk": {"S": stored}, "sk": {"S": "s"}},
                ProjectionExpression=f"{DEEP}, #zz",
            )
        )
        assert message == "Invalid ProjectionExpression: " + TOO_DEEP.format(33)


def test_a_key_condition_path_of_more_than_32_levels_is_refused_with_its_levels(
    dynamodb_client, table, stored
):
    for _ in range(2):
        message = validation_message(
            lambda: dynamodb_client.query(
                TableName=table,
                KeyConditionExpression=f"pk = :k AND {DEEP} = :k",
                ExpressionAttributeValues={":k": {"S": stored}},
            )
        )
        assert message == "Invalid KeyConditionExpression: " + TOO_DEEP.format(33)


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


def test_a_select_or_delete_where_of_more_than_32_levels_is_refused_with_its_levels(
    dynamodb_client, table, stored
):
    # Measured once each on us-east-1 by LJMart11 (PR 1657 review, 9 Dec).
    where = f"WHERE pk = '{stored}' AND sk = 's' AND {path(33)} = 1"
    for statement in (f'SELECT * FROM "{table}" {where}', f'DELETE FROM "{table}" {where}'):
        assert validation_message(
            lambda: dynamodb_client.execute_statement(Statement=statement)
        ) == TOO_DEEP.format(33)
    assert a_item(dynamodb_client, table, stored)


@pytest.mark.parametrize(
    "expression",
    [
        pytest.param(f"pk = :k AND #zz.{path(33)} = :k", id="name-in-deep-path"),
        pytest.param(f"#zz = :k AND {path(33)} = :k", id="name-ahead-of-deep-path"),
    ],
)
def test_a_key_condition_reads_its_names_before_counting_levels(
    dynamodb_client, table, stored, expression
):
    # Order from the 9 Dec review of PR 1657 (PR 597 measured it on 12 Nov); not run by this author.
    message = validation_message(
        lambda: dynamodb_client.query(
            TableName=table,
            KeyConditionExpression=expression,
            ExpressionAttributeValues={":k": {"S": stored}},
        )
    )
    assert "#zz" in message and "nesting levels" not in message


@pytest.mark.parametrize(
    "expression",
    [
        pytest.param(f"{path(33)} = :s AND pk = :nope", id="value-after-deep-path"),
        pytest.param(f"{path(33)} = :s AND #zz = :p", id="name-after-deep-path"),
        pytest.param(f"pk = :p AND {path(33)} = :nope", id="value-in-deep-clause"),
        pytest.param(
            f"pk = :p AND begins_with({path(33)}, :nope)", id="value-in-deep-begins-with"
        ),
    ],
)
def test_a_key_condition_counts_a_path_in_text_order(
    dynamodb_client, table, stored, expression
):
    # PR 597's rows (measured 12 Nov, re-run by LeeroyHannigan 9 Dec); not run by this author.
    message = validation_message(
        lambda: dynamodb_client.query(
            TableName=table,
            KeyConditionExpression=expression,
            ExpressionAttributeValues={":s": {"S": stored}, ":p": {"S": stored}},
        )
    )
    assert message == "Invalid KeyConditionExpression: " + TOO_DEEP.format(33)


def test_a_key_condition_counts_index_steps(dynamodb_client, table, stored):
    indexed = "a" + "".join(f"[{i}]" for i in range(1, 33))
    message = validation_message(
        lambda: dynamodb_client.query(
            TableName=table,
            KeyConditionExpression=f"pk = :k AND {indexed} = :k",
            ExpressionAttributeValues={":k": {"S": stored}},
        )
    )
    assert message == "Invalid KeyConditionExpression: " + TOO_DEEP.format(33)


def test_a_transaction_update_reports_its_condition_before_a_deep_update_path(
    dynamodb_client, table, stored
):
    # Order from the 9 Dec review of PR 1657 (PR 597 measured it on 12 Nov); not run by this author.
    message = validation_message(
        lambda: dynamodb_client.transact_write_items(
            TransactItems=[
                {
                    "Update": {
                        "TableName": table,
                        "Key": {"pk": {"S": stored}, "sk": {"S": "s"}},
                        "UpdateExpression": f"SET {path(33)} = :v",
                        "ConditionExpression": "#zz = :v",
                        "ExpressionAttributeValues": {":v": {"S": "x"}},
                    }
                }
            ]
        )
    )
    assert "#zz" in message and "nesting levels" not in message


def test_a_condition_reads_the_numbers_before_counting_levels(dynamodb_client, table, stored):
    # Main's answer, as the 9 Dec review of PR 1657 reports it; not run against the service.
    message = validation_message(
        lambda: dynamodb_client.update_item(
            TableName=table,
            Key={"pk": {"S": stored}, "sk": {"S": "s"}},
            ConditionExpression=f"{path(33)} = :v",
            ExpressionAttributeValues={":v": {"N": "abc"}},
        )
    )
    assert "abc" in message and "nesting levels" not in message
