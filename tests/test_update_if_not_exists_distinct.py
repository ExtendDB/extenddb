# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""Dual-target wire tests for an ``if_not_exists`` whose first operand is a
document path repeated in its second operand.

The service resolves each ``#name`` and refuses the update with
ValidationException before it reads or writes an item, at any depth of a SET
value. UpdateItem gets ``1 validation error detected: Invalid
UpdateExpression:``, TransactWriteItems ``Invalid UpdateExpression:`` and
writes none of its items, and PartiQL gets the bare text (BatchExecuteStatement
as a per-statement ValidationError, ExecuteTransaction after ``Validation
failed in TransactStatements[0]:``). The operand count and a reserved word
come first, and a ConditionExpression fault comes before the update fault.
``list_append`` has no such rule, and neither do paths that differ.

A PartiQL UPDATE gets the refusal before the table lookup and the checks of
the WHERE key. It comes after the checks of the WHERE condition, of the SET
literals and calls, of overlapping paths and of the parameter count. Between
the repeat and an operand type of ``+``, ``-`` or ``list_append``, or the
operator count, the one written first is reported.

Runs against real DynamoDB (EXTENDDB_TEST_ENDPOINT unset, AWS credentials) and
against an extenddb server (EXTENDDB_TEST_ENDPOINT set) with identical
assertions. The expected values were measured on the service in us-east-1 on
2026-12-24 and 2026-12-31, each request twice.
"""

from __future__ import annotations

import pytest
from botocore.exceptions import ClientError

from conftest import _is_real_dynamodb, scoped_table

ITEM = {
    "pk": {"S": "k1"},
    "b": {"N": "1"},
    "s": {"S": "x"},
    "l": {"L": [{"N": "1"}, {"N": "2"}]},
    "m": {"M": {"child": {"L": [{"N": "3"}]}, "x": {"N": "1"}}},
}
KEY = {"pk": {"S": "k1"}}
OTHER = {"pk": {"S": "k2"}}

TEXT = (
    "The first operand must be distinct from the remaining operands for this "
    "operator or function; operator: {operator}, first operand: {path}"
)
UPDATE = "Invalid UpdateExpression: "
WRITE = "1 validation error detected: " + UPDATE
V = {":v": {"N": "1"}}
UNDEFINED = (
    WRITE + "An expression attribute value used in expression is not defined; "
    "attribute value: :u"
)


def repeat(path: str = "[b]", prefix: str = WRITE, operator: str = "if_not_exists") -> str:
    return prefix + TEXT.format(operator=operator, path=path)


def update(expr: str, **params) -> dict:
    return {"UpdateExpression": expr, **params}


REFUSED = [
    (update("SET b = if_not_exists(b, b)"), repeat()),
    (update("SET c = if_not_exists(l[0], l[0])"), repeat("[l, [0]]")),
    (update("SET c = if_not_exists(m.x, m.x)"), repeat("[m, x]")),
    (
        update("SET c = if_not_exists(m.x, #m.x)", ExpressionAttributeNames={"#m": "m"}),
        repeat("[m, x]"),
    ),
    (
        update(
            "SET c = if_not_exists(m.#x, #m.x)",
            ExpressionAttributeNames={"#x": "x", "#m": "m"},
        ),
        repeat("[m, x]"),
    ),
    (
        update(
            "SET c = if_not_exists(#a, #b)",
            ExpressionAttributeNames={"#a": "b", "#b": "b"},
        ),
        repeat(),
    ),
    (update("SET c = if_not_exists(x, if_not_exists(b, b))"), repeat()),
    (update("SET c = :v + if_not_exists(b, b)", ExpressionAttributeValues=V), repeat()),
    (update("SET c = if_not_exists(b, b) + :v", ExpressionAttributeValues=V), repeat()),
    (
        update(
            "SET c = list_append(if_not_exists(b, b), :l)",
            ExpressionAttributeValues={":l": {"L": []}},
        ),
        repeat(),
    ),
    (
        update(
            "SET c = if_not_exists(b, :v), d = if_not_exists(b, b)",
            ExpressionAttributeValues=V,
        ),
        repeat(),
    ),
    (
        update("SET c = if_not_exists(b, b), d = :u", ExpressionAttributeValues=V),
        repeat(),
    ),
    (
        update("SET d = :u, c = if_not_exists(b, b)", ExpressionAttributeValues=V),
        UNDEFINED,
    ),
    (update("SET c = if_not_exists(b, :u)", ExpressionAttributeValues=V), UNDEFINED),
    (
        update("SET c = if_not_exists(b, b, b)"),
        WRITE + "Incorrect number of operands for operator or function; operator "
        "or function: if_not_exists, number of operands: 3",
    ),
    (
        update("SET c = if_not_exists(name, name)"),
        WRITE + "Attribute name is a reserved keyword; reserved keyword: name",
    ),
    (
        update("SET c = if_not_exists(b, b)", ConditionExpression="s = s"),
        repeat("[s]", "1 validation error detected: Invalid ConditionExpression: ", "="),
    ),
]


@pytest.fixture(scope="module")
def shared_table(dynamodb_client):
    with scoped_table(dynamodb_client) as name:
        yield name


@pytest.fixture()
def table(dynamodb_client, shared_table):
    dynamodb_client.put_item(TableName=shared_table, Item=ITEM)
    dynamodb_client.delete_item(TableName=shared_table, Key=OTHER)
    return shared_table


def _stored(client, table: str, key: dict) -> dict | None:
    return client.get_item(TableName=table, Key=key, ConsistentRead=True).get("Item")


def _refusal(call) -> str:
    with pytest.raises(ClientError) as exc:
        call()
    response = exc.value.response
    assert response["ResponseMetadata"]["HTTPStatusCode"] == 400
    assert response["Error"]["Code"] == "ValidationException"
    return response["Error"]["Message"]


@pytest.mark.parametrize(("params", "message"), REFUSED)
def test_update_item_refuses_a_repeated_first_operand(
    dynamodb_client, table, params, message
):
    for key in (KEY, {"pk": {"S": "k9"}}):
        got = _refusal(
            lambda: dynamodb_client.update_item(TableName=table, Key=key, **params)
        )
        assert got == message
    assert _stored(dynamodb_client, table, KEY) == ITEM


@pytest.mark.parametrize(
    ("expr", "stored"),
    [
        ("SET c = list_append(m.child, m.child)", {"L": [{"N": "3"}, {"N": "3"}]}),
        ("SET c = if_not_exists(l[0], l[1])", {"N": "1"}),
        ("SET c = if_not_exists(m, m.x)", ITEM["m"]),
        ("SET c = if_not_exists(zz, b)", {"N": "1"}),
        ("SET c = if_not_exists(m.x, m.child)", {"N": "1"}),
        ("SET c = if_not_exists(b, if_not_exists(b, :v))", {"N": "1"}),
    ],
)
def test_distinct_paths_and_list_append_are_served(dynamodb_client, table, expr, stored):
    values = {"ExpressionAttributeValues": V} if ":v" in expr else {}
    dynamodb_client.update_item(TableName=table, Key=KEY, UpdateExpression=expr, **values)
    assert _stored(dynamodb_client, table, KEY) == {**ITEM, "c": stored}


def test_transact_write_items_refuses_and_writes_nothing(dynamodb_client, table):
    got = _refusal(
        lambda: dynamodb_client.transact_write_items(
            TransactItems=[
                {"Put": {"TableName": table, "Item": OTHER}},
                {
                    "Update": {
                        "TableName": table,
                        "Key": KEY,
                        "UpdateExpression": "SET c = if_not_exists(b, b)",
                    }
                },
            ]
        )
    )
    assert got == repeat(prefix=UPDATE)
    assert _stored(dynamodb_client, table, OTHER) is None
    assert _stored(dynamodb_client, table, KEY) == ITEM


def _partiql_answers(client, statement: str, params: list | None = None) -> list[str]:
    """The refusal of ``statement`` in ExecuteStatement, BatchExecuteStatement
    and ExecuteTransaction, the last without its member prefix."""
    extra = {} if params is None else {"Parameters": params}
    single = _refusal(lambda: client.execute_statement(Statement=statement, **extra))
    batch = client.batch_execute_statement(Statements=[{"Statement": statement, **extra}])
    [response] = batch["Responses"]
    assert response["Error"]["Code"] == "ValidationError"
    member = _refusal(
        lambda: client.execute_transaction(
            TransactStatements=[{"Statement": statement, **extra}]
        )
    )
    prefix = "Validation failed in TransactStatements[0]: "
    assert member.startswith(prefix)
    return [single, response["Error"]["Message"], member[len(prefix) :]]


@pytest.mark.parametrize(
    ("set_clause", "path"),
    [
        ("c = if_not_exists(b, b)", "[b]"),
        ('c = if_not_exists("b", b)', "[b]"),
        ("c = IF_NOT_EXISTS(b, b)", "[b]"),
        ("c = if_not_exists(m.x, m.x)", "[m, x]"),
        ("c = if_not_exists(m['x'], m.x)", "[m, x]"),
        ("c = if_not_exists(m.x, m['x'])", "[m, x]"),
        ("c = if_not_exists(l[0], l[0])", "[l, [0]]"),
        ("c = if_not_exists(x, if_not_exists(b, b))", "[b]"),
        ("c = list_append(if_not_exists(b, b), [1])", "[b]"),
        ("c = if_not_exists(b, b) - 1", "[b]"),
    ],
)
def test_partiql_update_refuses_a_repeated_first_operand(
    dynamodb_client, table, set_clause, path
):
    statement = f"UPDATE \"{table}\" SET {set_clause} WHERE pk = 'k1'"
    assert _partiql_answers(dynamodb_client, statement) == [repeat(path, prefix="")] * 3
    assert _stored(dynamodb_client, table, KEY) == ITEM


@pytest.mark.parametrize(
    "where",
    ["pk = 'k1'", "b = 1", "pk = 'k1' AND pk = 'k2'", "pk = 'k1' RETURNING ALL NEW *"],
)
@pytest.mark.parametrize("missing", [False, True], ids=["table", "missing-table"])
def test_partiql_refuses_the_repeat_before_the_table_and_key_checks(
    dynamodb_client, table, where, missing
):
    target = f"{table}-missing" if missing else table
    statement = f"UPDATE \"{target}\" SET c = if_not_exists(b, b) WHERE {where}"
    assert _partiql_answers(dynamodb_client, statement) == [repeat(prefix="")] * 3
    assert _stored(dynamodb_client, table, KEY) == ITEM


OPERAND_TYPE = "Incorrect operand type for operator or function; operator or function: {}"
NOT_ALLOWED = "The function is not allowed in an update expression; function: size"
OVERLAP = (
    "Two document paths overlap with each other; must remove or rewrite one of "
    "these paths; path one: [c], path two: [c]"
)
OVERFLOW = (
    "Number overflow. Attempting to store a number with magnitude larger than "
    "supported range under root"
)


def _lookup_first(request, missing: bool, message: str | None) -> None:
    """ExtendDB checks a SET operand type after the table lookup (#2212)."""
    if missing and message and message.startswith(OPERAND_TYPE.format("")) and "<," not in message:
        if not _is_real_dynamodb():
            request.applymarker(
                pytest.mark.xfail(
                    raises=AssertionError,
                    strict=True,
                    reason="a SET operand type is checked after the table lookup (#2212)",
                )
            )


MANY = ", ".join(f"x{i} = b + 1" for i in range(301))
ORDER = [
    ("d = 'x' + 1, c = if_not_exists(b, b)", "", OPERAND_TYPE.format("+, operand type: S")),
    ("d = 'x' - 1, c = if_not_exists(b, b)", "", OPERAND_TYPE.format("-, operand type: S")),
    ("d = true + 1, c = if_not_exists(b, b)", "", OPERAND_TYPE.format("+, operand type: BOOL")),
    (
        "d = list_append('x', [1]), c = if_not_exists(b, b)",
        "",
        OPERAND_TYPE.format("list_append, operand type: S"),
    ),
    ("c = if_not_exists(b, b), d = 'x' + 1", "", None),
    ("c = if_not_exists(b, b), d = list_append('x', [1])", "", None),
    ("c = if_not_exists(b, b) + 'x'", "", None),
    ("c = 'x' + if_not_exists(b, b)", "", None),
    ("d = s + 1, c = if_not_exists(b, b)", "", None),
    ("c = 1, c = if_not_exists(b, b)", "", OVERLAP),
    ("c = if_not_exists(b, b), c = 1", "", OVERLAP),
    ("c = if_not_exists(b, b)", " AND s = s", repeat("[s]", prefix="", operator="=")),
    ("c = if_not_exists(b, b)", " AND b < true", OPERAND_TYPE.format("<, operand type: BOOL")),
    ("a = size(m), c = if_not_exists(b, b)", "", NOT_ALLOWED),
    ("c = if_not_exists(b, b), a = size(m)", "", NOT_ALLOWED),
    ("c = if_not_exists(b, b), e = <<>>", "", "Empty bags are not supported"),
    ("c = if_not_exists(b, b), d = 1e126", "", OVERFLOW),
    (
        "c = if_not_exists(b, b), d = ?",
        "",
        "Number of parameters in request and statement don't match.",
    ),
    (f"c = if_not_exists(b, b), {MANY}", "", None),
    (
        f"{MANY}, c = if_not_exists(b, b)",
        "",
        "The expression contains too many operators; operator count: 301",
    ),
]


@pytest.mark.parametrize(
    ("set_clause", "condition", "message"), ORDER, ids=[str(i) for i in range(len(ORDER))]
)
@pytest.mark.parametrize("missing", [False, True], ids=["table", "missing-table"])
def test_partiql_reports_the_repeat_in_the_service_order(
    request, dynamodb_client, table, set_clause, condition, message, missing
):
    _lookup_first(request, missing, message)
    target = f"{table}-missing" if missing else table
    statement = f"UPDATE \"{target}\" SET {set_clause} WHERE pk = 'k1'{condition}"
    got = _partiql_answers(dynamodb_client, statement)
    assert got == [message or repeat(prefix="")] * 3
    assert _stored(dynamodb_client, table, KEY) == ITEM


@pytest.mark.parametrize(
    ("set_clause", "message"),
    [
        ("d = ? + 1, c = if_not_exists(b, b)", OPERAND_TYPE.format("+, operand type: S")),
        ("c = if_not_exists(b, b), d = ? + 1", None),
    ],
)
@pytest.mark.parametrize("missing", [False, True], ids=["table", "missing-table"])
def test_partiql_reads_a_bound_parameter_in_written_order(
    request, dynamodb_client, table, set_clause, message, missing
):
    _lookup_first(request, missing, message)
    target = f"{table}-missing" if missing else table
    statement = f"UPDATE \"{target}\" SET {set_clause} WHERE pk = 'k1'"
    got = _partiql_answers(dynamodb_client, statement, [{"S": "x"}])
    assert got == [message or repeat(prefix="")] * 3
    assert _stored(dynamodb_client, table, KEY) == ITEM
