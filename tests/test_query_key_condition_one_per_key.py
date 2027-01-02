# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""A KeyConditionExpression carries one condition per key attribute.

Amazon DynamoDB refuses a key condition that names the same key attribute
twice, on the partition key and on the sort key alike, whatever the operators
are:

    ValidationException: Invalid KeyConditionExpression: KeyConditionExpressions
    must only contain one condition per key

Every row below is a request and the answer the service gave it in us-east-1,
on the date in its class's docstring. The 2026-10-24, 2026-10-31 and 2027-01-02
rows ran on a table with pk (S) HASH and sk (S) RANGE, and the 2026-11-11 rows from 09:43Z
to 12:44Z on such a table with a KEYS_ONLY global secondary index on g (S). The
2026-11-10 rows and J2 ran on a table keyed on pk (S) alone. Where the
service's text differs from extenddb's by wording alone (syntax errors), the
row compares the prefix.

Dual-target against Amazon DynamoDB and extenddb.
"""

from __future__ import annotations

import pytest
from botocore.exceptions import ClientError

from conftest import scoped_table

ONE_PER_KEY = (
    "Invalid KeyConditionExpression: "
    "KeyConditionExpressions must only contain one condition per key"
)
NESTED = (
    "Invalid KeyConditionExpression: "
    "KeyConditionExpressions cannot have conditions on nested attributes"
)
REDUNDANT_PARENS = "Invalid KeyConditionExpression: The expression has redundant parentheses;"
THREE_CONDITIONS = (
    "The number of query conditions (3) exceeds the number of key attributes defined in the "
    "schema (2)"
)
BEGINS_WITH_N = (
    "Invalid KeyConditionExpression: Incorrect operand type for operator or "
    "function; operator or function: begins_with, operand type: N"
)
NOT_KEY_FIRST = (
    "Invalid condition in KeyConditionExpression: "
    "begins_with operator must have the key attribute as its first operand"
)
FILTER_BEGINS_WITH_N = (
    "Invalid FilterExpression: Incorrect operand type for operator or "
    "function; operator or function: begins_with, operand type: N"
)
FILTER_RESERVED_NAME = (
    "Invalid FilterExpression: Attribute name is a reserved keyword; reserved keyword: name"
)
LIMIT_ZERO = (
    "1 validation error detected: Value at 'Limit' failed to satisfy constraint: "
    "Member must have value greater than or equal to 1"
)
# A prefix match: the service words its syntax errors differently from extenddb.
KCE_PREFIX = "Invalid KeyConditionExpression: "
FILTER_PREFIX = "Invalid FilterExpression: "

A = {"S": "alice"}
B = {"S": "bob"}
C = {"S": "carol"}
N1 = {"N": "1"}
VALUES = {"a": A, "b": B, "c": C, "n": N1, "z": {"S": "zed"}, "v": A, "w": B, "extra": B}
GSI = "g-keys"
HASH = "hash-table"  # stands for the hash_table fixture in a row's TableName
MISSING_TABLE = "extenddb-test-484-no-such-table"
NOT_FOUND = ("ResourceNotFoundException", "Requested resource not found")
LEGACY_PK = {"pk": {"ComparisonOperator": "EQ", "AttributeValueList": [A]}}
LEGACY_NO_VALUE = {"pk": {"ComparisonOperator": "EQ", "AttributeValueList": []}}
EQ_ARGUMENTS = (
    "One or more parameter values were invalid: "
    "Invalid number of argument(s) for the EQ ComparisonOperator"
)
UNUSED_U = "Value provided in ExpressionAttributeValues unused in expressions: keys: {:u}"
SIZE_OF = (
    "Invalid KeyConditionExpression: Incorrect operand type for operator or "
    "function; operator or function: size, operand type: {}"
)
NESTED_OPERATION = (
    "Invalid KeyConditionExpression: KeyConditionExpressions cannot contain nested operations"
)
SIZE_NOT_THIS_WAY = (
    "Invalid KeyConditionExpression: The function is not allowed to be used this way in an "
    "expression; function: size"
)


def _undefined(reference: str, expression: str = "KeyConditionExpression") -> str:
    """The service's message for an undefined `#name` or `:value`."""
    if reference.startswith("#"):
        return (
            f"Invalid {expression}: An expression attribute name used in the "
            f"document path is not defined; attribute name: {reference}"
        )
    return (
        f"Invalid {expression}: An expression attribute value used in "
        f"expression is not defined; attribute value: {reference}"
    )


def _mixing(non_expression: str, *expression: str) -> str:
    return (
        "Can not use both expression and non-expression parameters in the same "
        f"request: Non-expression parameters: {{{non_expression}}} Expression "
        f"parameters: {{{', '.join(expression)}}}"
    )


def _q(kce: str | None = None, values=None, names: dict | None = None, **kwargs) -> dict:
    """A Query's parameters. `values` names the entries of VALUES to define,
    as "a b n", or is the ExpressionAttributeValues dict itself."""
    request = dict(kwargs)
    if kce is not None:
        request["KeyConditionExpression"] = kce
    if isinstance(values, str):
        values = {f":{k}": VALUES[k] for k in values.split()}
    if values:
        request["ExpressionAttributeValues"] = values
    if names:
        request["ExpressionAttributeNames"] = names
    return request


def _refused(client, table: str, request: dict, want) -> None:
    """Send the Query against `table` and compare the ValidationException's
    text with `want`, or its prefix when `want` is one. A (code, text) pair
    names another error. With KCE_PREFIX the text must also not contain
    "operator"."""
    request = {"TableName": table, **request}
    code, want = want if isinstance(want, tuple) else ("ValidationException", want)
    with pytest.raises(ClientError) as exc_info:
        client.query(**request)
    err = exc_info.value.response["Error"]
    assert err["Code"] == code, err
    if want in (KCE_PREFIX, FILTER_PREFIX):
        assert err["Message"].startswith(want), err["Message"]
        if want == KCE_PREFIX:
            assert "operator" not in err["Message"], err["Message"]
    else:
        assert err["Message"] == want


@pytest.fixture(scope="class")
def range_table(dynamodb_client):
    """pk (S) HASH, sk (S) RANGE, holding alice/bob and alice/carol, with a
    KEYS_ONLY global secondary index on g (S)."""
    with scoped_table(
        dynamodb_client,
        attribute_definitions=[
            {"AttributeName": "pk", "AttributeType": "S"},
            {"AttributeName": "sk", "AttributeType": "S"},
            {"AttributeName": "g", "AttributeType": "S"},
        ],
        key_schema=[
            {"AttributeName": "pk", "KeyType": "HASH"},
            {"AttributeName": "sk", "KeyType": "RANGE"},
        ],
        GlobalSecondaryIndexes=[
            {
                "IndexName": GSI,
                "KeySchema": [{"AttributeName": "g", "KeyType": "HASH"}],
                "Projection": {"ProjectionType": "KEYS_ONLY"},
            }
        ],
    ) as name:
        for sk in ("bob", "carol"):
            dynamodb_client.put_item(TableName=name, Item={"pk": {"S": "alice"}, "sk": {"S": sk}})
        yield name


@pytest.fixture(scope="class")
def hash_table(dynamodb_client):
    """pk (S) HASH and no sort key."""
    with scoped_table(dynamodb_client) as name:
        yield name


class TestOneConditionPerKey:
    """The duplicate shapes of 2026-10-24 except the reserved word row, J1 and
    J2 (2026-11-11), the parenthesized groups (2027-01-02), the shapes that
    keep their own error, and the distinct conditions that are served."""

    ROWS = [
        ("pk = :a AND pk = :b", _q("pk = :a AND pk = :b", "a b"), ONE_PER_KEY),
        ("pk = :a AND pk = :a", _q("pk = :a AND pk = :a", "a"), ONE_PER_KEY),
        ("pk twice, sk", _q("pk = :a AND pk = :b AND sk = :c", "a b c"), ONE_PER_KEY),
        ("pk = :a AND pk > :b", _q("pk = :a AND pk > :b", "a b"), ONE_PER_KEY),
        ("pk > :b AND pk = :a", _q("pk > :b AND pk = :a", "a b"), ONE_PER_KEY),
        (":a = pk AND pk = :b", _q(":a = pk AND pk = :b", "a b"), ONE_PER_KEY),
        ("(pk = :a) AND (pk = :b)", _q("(pk = :a) AND (pk = :b)", "a b"), ONE_PER_KEY),
        ("sk = :b AND sk = :c", _q("pk = :a AND sk = :b AND sk = :c", "a b c"), ONE_PER_KEY),
        ("sk = :b AND sk = :b", _q("pk = :a AND sk = :b AND sk = :b", "a b"), ONE_PER_KEY),
        ("BETWEEN and =", _q("pk = :a AND sk BETWEEN :b AND :c AND sk = :b", "a b c"), ONE_PER_KEY),
        (
            "BETWEEN and begins_with",
            _q("pk = :a AND sk BETWEEN :b AND :c AND begins_with(sk, :b)", "a b c"),
            ONE_PER_KEY,
        ),
        (
            "begins_with and =",
            _q("pk = :a AND begins_with(sk, :b) AND sk = :c", "a b c"),
            ONE_PER_KEY,
        ),
        ("> and <", _q("pk = :a AND sk > :b AND sk < :c", "a b c"), ONE_PER_KEY),
        (
            "begins_with twice",
            _q("pk = :a AND begins_with(sk, :b) AND begins_with(sk, :c)", "a b c"),
            ONE_PER_KEY,
        ),
        (
            "pk twice, sk twice",
            _q("pk = :a AND pk = :b AND sk = :b AND sk = :c", "a b c"),
            ONE_PER_KEY,
        ),
        # No partition key condition: the duplicate comes ahead of the missing key.
        ("sk twice, no pk", _q("sk = :b AND sk = :c", "b c"), ONE_PER_KEY),
        ("#p = :a AND pk = :b", _q("#p = :a AND pk = :b", "a b", {"#p": "pk"}), ONE_PER_KEY),
        ("#p and #q", _q("#p = :a AND #q = :b", "a b", {"#p": "pk", "#q": "pk"}), ONE_PER_KEY),
        ("#s and sk", _q("pk = :a AND #s = :b AND sk = :c", "a b c", {"#s": "sk"}), ONE_PER_KEY),
        ("J1 non-key attribute twice", _q("pk = :a AND zz = :b AND zz = :c", "a b c"), ONE_PER_KEY),
        ("J2 hash-only table", _q("pk = :a AND pk = :b", "a b", TableName=HASH), ONE_PER_KEY),
        # The clauses of a parenthesized group, and of a group inside one.
        ("group after pk", _q("pk = :a AND (sk = :b AND sk = :c)", "a b c"), ONE_PER_KEY),
        ("group first", _q("(sk = :b AND sk = :c) AND pk = :a", "a b c"), ONE_PER_KEY),
        ("group in a group", _q("pk = :a AND (sk = :b AND (sk = :c))", "a b c"), ONE_PER_KEY),
        ("pk and sk group, sk", _q("(pk = :a AND sk = :b) AND sk = :c", "a b c"), ONE_PER_KEY),
        ("pk, pk and sk group", _q("pk = :a AND (pk = :b AND sk = :c)", "a b c"), ONE_PER_KEY),
        (
            "BETWEEN and = in a group",
            _q("pk = :a AND (sk BETWEEN :b AND :c AND sk = :b)", "a b c"),
            ONE_PER_KEY,
        ),
        (
            "begins_with and = in a group",
            _q("pk = :a AND (begins_with(sk, :b) AND sk = :c)", "a b c"),
            ONE_PER_KEY,
        ),
        ("sk and zz group", _q("pk = :a AND (sk = :b AND zz = :c)", "a b c"), THREE_CONDITIONS),
        ("nested path first", _q("pk = :a AND pk.foo = :b", "a b"), NESTED),
        ("redundant parentheses first", _q("((pk = :a)) AND (pk = :b)", "a b"), REDUNDANT_PARENS),
        ("undefined #u first", _q("#u = :a AND #u = :b", "a b"), _undefined("#u")),
    ]

    @pytest.mark.parametrize("row", ROWS, ids=[r[0] for r in ROWS])
    def test_refused(self, dynamodb_client, range_table, hash_table, row):
        _, request, want = row
        if request.get("TableName") == HASH:
            request = {**request, "TableName": hash_table}
        _refused(dynamodb_client, range_table, request, want)

    @pytest.mark.parametrize(
        ("kce", "values", "count"),
        [
            ("pk = :a", "a", 2),
            ("pk = :a AND sk = :b", "a b", 1),
            ("sk = :b AND pk = :a", "a b", 1),
            ("pk = :a AND sk BETWEEN :b AND :c", "a b c", 2),
        ],
    )
    def test_distinct_key_conditions_still_served(
        self, dynamodb_client, range_table, kce, values, count
    ):
        got = dynamodb_client.query(TableName=range_table, **_q(kce, values))
        assert got["Count"] == count


class TestDuplicateCheckOrder:
    """The duplicate against undefined references, the key value type check
    and an unused value (2026-10-31)."""

    ROWS = [
        ("#u in clause 1", _q("#u = :a AND sk = :b AND sk = :c", "a b c"), _undefined("#u")),
        ("#u in clause 3", _q("pk = :a AND pk = :b AND #u = :c", "a b c"), _undefined("#u")),
        ("#u twice, >", _q("#u = :a AND #u > :b", "a b"), _undefined("#u")),
        ("no values", _q("pk = :a AND pk = :b"), _undefined(":a")),
        # A number on the S key: the duplicate comes ahead of the type check.
        ("#p and pk, :n", _q("#p = :a AND pk = :n", "a n", {"#p": "pk"}), ONE_PER_KEY),
        (
            "#s and sk, :n",
            _q("pk = :a AND #s = :b AND sk = :n", "a b n", {"#s": "sk"}),
            ONE_PER_KEY,
        ),
        ("unused :z", _q("pk = :a AND pk = :b", "a b z"), ONE_PER_KEY),
    ]

    @pytest.mark.parametrize("row", ROWS, ids=[r[0] for r in ROWS])
    def test_refused(self, dynamodb_client, range_table, row):
        _, request, want = row
        _refused(dynamodb_client, range_table, request, want)


class TestDuplicateAheadOfRequestChecks:
    """The duplicate against the FilterExpression (A), the table, index,
    ConsistentRead and Select checks (B) and parameter mixing (E8, E9),
    measured 2026-11-11T09:43Z and 11:23Z."""

    DUP = "pk = :a AND pk = :b"
    ROWS = [
        ("A1", _q(DUP, "a b", FilterExpression="#q = :a"), _undefined("#q", "FilterExpression")),
        ("A2", _q(DUP, "a b", FilterExpression="foo = :zz"), _undefined(":zz", "FilterExpression")),
        ("A3", _q(DUP, "a b n", FilterExpression="begins_with(foo, :n)"), FILTER_BEGINS_WITH_N),
        ("A4", _q(DUP, "a b", FilterExpression="name = :a"), FILTER_RESERVED_NAME),
        ("A5", _q(DUP, "a b", FilterExpression="zz = = :a"), FILTER_PREFIX),
        ("B1", _q(DUP, "a b", TableName=MISSING_TABLE), ONE_PER_KEY),
        ("B2", _q(DUP, "a b", IndexName="nope"), ONE_PER_KEY),
        ("B3", _q("g = :a AND g = :b", "a b", IndexName=GSI, ConsistentRead=True), ONE_PER_KEY),
        ("B4", _q(DUP, "a b", Select="BOGUS"), ONE_PER_KEY),
        ("B5", _q("g = :a AND g = :b", "a b", IndexName=GSI, Select="ALL_ATTRIBUTES"), ONE_PER_KEY),
        (
            "E8",
            _q(DUP, "a b", ConditionalOperator="AND"),
            _mixing("ConditionalOperator", "KeyConditionExpression"),
        ),
        (
            "E9",
            _q(DUP, "a b", KeyConditions=LEGACY_PK),
            _mixing("KeyConditions", "KeyConditionExpression"),
        ),
    ]

    @pytest.mark.parametrize("row", ROWS, ids=[r[0] for r in ROWS])
    def test_refused(self, dynamodb_client, range_table, row):
        _, request, want = row
        _refused(dynamodb_client, range_table, request, want)


class TestReferenceAndOperatorOrder:
    """The first undefined reference in the order the expression is written
    (C, 2026-11-11, and the 2026-11-10 rows on a table keyed on pk alone),
    `<>`, `contains` and `begins_with` with and without a duplicate (D, E,
    2026-11-11), and a `:value` or a `size` call as the first operand of
    `begins_with` (F, 2026-12-18, also on a table that does not exist)."""

    N_FIRST = "pk = :a AND begins_with(:n, sk)"
    S_FIRST = "pk = :a AND begins_with(:b, sk)"
    ROWS = [
        ("C1", _q("pk = :q AND #u = :c"), _undefined(":q")),
        ("C2", _q("sk = :b AND pk = :a"), _undefined(":b")),
        ("C3", _q("pk = :a AND sk = :missing", "a extra"), _undefined(":missing")),
        ("C4", _q("pk = :a AND pk = :b AND #u = :c"), _undefined(":a")),
        ("C5", _q("pk = :q AND pk = :b AND #u = :c", "b c"), _undefined(":q")),
        ("C6", _q("#u = :a AND #u = :b"), _undefined("#u")),
        ("C7", _q("pk = :b AND pk = :a"), _undefined(":b")),
        # 2026-11-10: each request also carries an unused name or value.
        ("10 Nov unused :w", _q("pk = :v", {":w": A}), _undefined(":v")),
        ("10 Nov #k, unused :w", _q("#k = :v", "v w"), _undefined("#k")),
        ("10 Nov #k, unused #j", _q("#k = :v", "v", {"#j": "pk"}), _undefined("#k")),
        ("10 Nov unused #j and :w", _q("pk = :v", {":w": A}, {"#j": "pk"}), _undefined(":v")),
        ("10 Nov #k, only :w", _q("#k = :v", {":w": A}), _undefined("#k")),
        ("D1", _q("pk = :a AND pk <> :b", "a b"), ONE_PER_KEY),
        ("D2", _q("pk = :a AND contains(pk, :b)", "a b"), ONE_PER_KEY),
        ("D3", _q("pk = :a AND begins_with(sk, :n) AND sk = :b", "a b n"), BEGINS_WITH_N),
        ("E11", _q("pk = :a AND sk <> :b AND sk = :c", "a b c"), ONE_PER_KEY),
        ("E12", _q("pk = :a AND contains(sk, :b) AND sk = :c", "a b c"), ONE_PER_KEY),
        ("E1", _q("pk = :a AND begins_with(sk, :n)", "a n"), BEGINS_WITH_N),
        ("E2", _q("pk = :a AND sk <> :b AND #u = :c", "a b c"), _undefined("#u")),
        ("E3", _q("pk = :a AND contains(sk, :b) AND #u = :c", "a b c"), _undefined("#u")),
        # The service answers a syntax error; the prefix match also checks that
        # the operator is not what is reported.
        ("E10", _q("pk = :a AND sk <> :b AND", "a b"), KCE_PREFIX),
        # The type of the first operand, after an undefined value written
        # before it and ahead of an unused value, on an index too. A string or
        # a binary value is refused after every undefined value.
        ("F1", _q(N_FIRST, "a n", TableName=MISSING_TABLE), BEGINS_WITH_N),
        ("F2", _q(N_FIRST, "a n"), BEGINS_WITH_N),
        (
            "F3",
            _q("pk = :a AND begins_with(size(sk), :b)", "a b", TableName=MISSING_TABLE),
            BEGINS_WITH_N,
        ),
        ("F4", _q(N_FIRST, "a n z", TableName=MISSING_TABLE), BEGINS_WITH_N),
        ("F5", _q(N_FIRST, "a"), _undefined(":n")),
        ("F6", _q("pk = :q AND begins_with(:n, sk)", "n"), _undefined(":q")),
        ("F7", _q(N_FIRST, "a n", IndexName=GSI), BEGINS_WITH_N),
        ("F8", _q(N_FIRST, "a n", TableName=MISSING_TABLE, IndexName=GSI), BEGINS_WITH_N),
        ("F9", _q(S_FIRST, "a b"), NOT_KEY_FIRST),
        (
            "F10",
            _q("pk = :a AND begins_with(:x, sk)", {":a": A, ":x": {"B": b"ab"}},
               TableName=MISSING_TABLE),
            NOT_KEY_FIRST,
        ),
        ("F11", _q(S_FIRST, "a b z", TableName=MISSING_TABLE), NOT_KEY_FIRST),
        ("F12", _q("begins_with(:b, sk) AND pk = :q", "b"), _undefined(":q")),
        ("F13", _q("pk = :q AND begins_with(:b, sk)", "b"), _undefined(":q")),
        # A value as the second operand too, a second condition on sk, and a
        # nested path as the second operand.
        ("F14", _q("pk = :a AND begins_with(:b, :c)", "a b c"), NOT_KEY_FIRST),
        ("F15", _q("pk = :a AND begins_with(:b, :n)", "a b n"), BEGINS_WITH_N),
        ("F16", _q("pk = :a AND sk = :c AND begins_with(:b, sk)", "a b c"), NOT_KEY_FIRST),
        ("F17", _q("pk = :a AND begins_with(:b, sk.x)", "a b"), NOT_KEY_FIRST),
        # The call is refused at its place among the clauses, and ahead of `<>`
        # and `contains` wherever they are written. `size()` of an S value as
        # the first operand is a number. The service names `size` for an N, a
        # BOOL and a NULL value.
        ("F18", _q("pk <> :a AND begins_with(:b, sk)", "a b"), NOT_KEY_FIRST),
        ("F19", _q("begins_with(:b, sk) AND pk <> :a", "a b"), NOT_KEY_FIRST),
        ("F20", _q("contains(pk, :a) AND begins_with(:b, sk)", "a b"), NOT_KEY_FIRST),
        ("F21", _q("begins_with(:b, sk) AND contains(pk, :a)", "a b"), NOT_KEY_FIRST),
        ("F22", _q("pk = :a AND pk = :c AND begins_with(:b, sk)", "a b c"), ONE_PER_KEY),
        ("F23", _q("pk = :a AND begins_with(:b, sk) AND pk = :c", "a b c"), NOT_KEY_FIRST),
        ("F24", _q("begins_with(:b, sk) AND pk = :a AND pk = :c", "a b c"), NOT_KEY_FIRST),
        ("F25", _q("begins_with(:b, sk) AND pk.x = :a", "a b"), NOT_KEY_FIRST),
        ("F26", _q("pk = :a AND begins_with(size(:v), :w)", "a v w"), BEGINS_WITH_N),
        ("F27", _q("pk = :a AND pk = :c AND begins_with(:b, sk) AND pk.x = :a", "a b c"), ONE_PER_KEY),
        (
            "F28",
            _q("pk = :a AND begins_with(size(:n), :b)", "a n b"),
            SIZE_OF.format("N"),
        ),
        (
            "F29",
            _q("pk = :a AND begins_with(size(:x), :b)", {":a": A, ":x": {"BOOL": True}, ":b": B}),
            SIZE_OF.format("BOOL"),
        ),
        (
            "F30",
            _q("pk = :a AND begins_with(size(:x), :b)", {":a": A, ":x": {"NULL": True}, ":b": B}),
            SIZE_OF.format("NULL"),
        ),
        # A size() call of another size() call (measured 2026-12-18, #1209).
        ("F38", _q("pk = :a AND begins_with(size(size(sk)), :b)", "a b"), SIZE_OF.format("N")),
        ("F39", _q("pk = :a AND begins_with(size(size(:z)), :b)", "a z b"), SIZE_OF.format("N")),
        ("F40", _q("pk = :a AND begins_with(size(size(:n)), :b)", "a n b"), SIZE_OF.format("N")),
        # `#name` references in and beside the call, and the S first operand
        # on the index and ahead of an unused name.
        ("F31", _q("pk = :a AND begins_with(:b, #u)", "a b"), _undefined("#u")),
        ("F32", _q("#u = :a AND begins_with(:n, sk)", "a n"), _undefined("#u")),
        (
            "F33",
            _q("#p = :a AND pk = :c AND begins_with(:b, sk)", "a b c", {"#p": "pk"}),
            ONE_PER_KEY,
        ),
        ("F34", _q("pk = :a AND begins_with(size(#s), :b)", "a b", {"#s": "sk"}), BEGINS_WITH_N),
        ("F35", _q("pk = :a AND begins_with(:b, #s)", "a b", {"#s": "sk"}), NOT_KEY_FIRST),
        ("F36", _q(S_FIRST, "a b", IndexName=GSI), NOT_KEY_FIRST),
        ("F37", _q(S_FIRST, "a b", {"#j": "pk"}), NOT_KEY_FIRST),
    ]

    @pytest.mark.parametrize("row", ROWS, ids=[r[0] for r in ROWS])
    def test_refused(self, dynamodb_client, range_table, row):
        _, request, want = row
        _refused(dynamodb_client, range_table, request, want)


class TestSizeClause:
    """A clause that is a `size()` call or starts with one, on a table keyed on
    pk alone and, in S25, on a table that does not exist (2026-12-19). The
    service runs the checks of a condition first, over the whole expression
    and each node after its operands: undefined values, function names and
    positions, operand counts, the operand types of `size`, `begins_with` and
    `<`, and a repeated first operand. A key condition with none of these
    faults gets the nested operation text (S6, S7) or, for NOT, the operator
    refusal (S39). `:q` is never defined."""

    VALUES = {
        ":a": {"S": "k1"},
        ":b": N1,
        ":c": {"S": "k2"},
        ":hi": {"N": "9"},
        ":lo": N1,
        ":n": N1,
        ":s": {"S": "x"},
        ":u": {"S": "unused"},
        ":x": {"BOOL": True},
        ":z": {"NULL": True},
    }
    CHAIN = " OR ".join(["pk = :a"] * 151)
    ROWS = [
        ("S1", HASH, "pk = :a AND size(:n) = :b", "a n b", SIZE_OF.format("N")),
        ("S2", HASH, "size(:n) = :b OR " + CHAIN, "a n b", SIZE_OF.format("N")),
        (
            "S3",
            HASH,
            "size(:s) = :b OR " + CHAIN,
            "a s b",
            KCE_PREFIX + "The expression contains too many operators; operator count: 304",
        ),
        ("S4", HASH, "pk = :a AND size(:x) = :b", "a x b", SIZE_OF.format("BOOL")),
        ("S5", HASH, "pk = :a AND size(:z) = :b", "a z b", SIZE_OF.format("NULL")),
        ("S6", HASH, "pk = :a AND size(:s) = :b", "a s b", NESTED_OPERATION),
        ("S7", HASH, "pk = :a AND size(sk) = :b", "a b", NESTED_OPERATION),
        ("S8", HASH, "pk = :a AND size(size(sk)) = :b", "a b", SIZE_OF.format("N")),
        ("S9", HASH, "size(:n) = :b AND pk = :a", "a n b", SIZE_OF.format("N")),
        ("S10", HASH, "pk = :a AND (size(:n) = :b)", "a n b", SIZE_OF.format("N")),
        ("S12", HASH, "pk = :a AND size(:n) BETWEEN :b AND :b", "a n b", SIZE_OF.format("N")),
        ("S15", HASH, "zz = :a AND size(:n) = :b", "a n b", SIZE_OF.format("N")),
        ("S17", HASH, "pk = :q AND size(:n) = :b", "n b", _undefined(":q")),
        ("S18", HASH, "size(:n) = :b AND pk = :q", "n b", SIZE_OF.format("N")),
        ("S19", HASH, "pk = :a AND size(:n) = :q", "a n", SIZE_OF.format("N")),
        ("S20", HASH, "pk = :a OR size(:n) = :b", "a n b", SIZE_OF.format("N")),
        ("S21", HASH, "pk.x = :a AND size(:n) = :b", "a n b", SIZE_OF.format("N")),
        ("S22", HASH, "pk = :a AND pk = :c AND size(:n) = :b", "a c n b", SIZE_OF.format("N")),
        ("S23", HASH, "attribute_exists(pk) AND size(:n) = :b", "n b", SIZE_OF.format("N")),
        ("S24", HASH, "begins_with(pk, :n) AND size(:x) = :b", "n x b", BEGINS_WITH_N),
        ("S25", MISSING_TABLE, "pk = :a AND size(:n) = :b", "a n b", SIZE_OF.format("N")),
        ("S26", HASH, "pk = :a AND size(:n) = :b", "a n b u", SIZE_OF.format("N")),
        ("S27", HASH, "pk = :q AND size(sk) = :b", "b", _undefined(":q")),
        ("S28", HASH, "size(sk) = :b AND pk = :q", "b", _undefined(":q")),
        (
            "S29",
            HASH,
            "pk = :a AND size(sk) < :x",
            "a x",
            KCE_PREFIX + "Incorrect operand type for operator or function; operator or function: <, "
            "operand type: BOOL",
        ),
        (
            "S30",
            HASH,
            "pk = :a AND size(sk) = :b AND foo(sk)",
            "a b",
            KCE_PREFIX + "Invalid function name; function: foo",
        ),
        (
            "S31",
            HASH,
            "pk = :a AND size(sk, sk) = :b",
            "a b",
            KCE_PREFIX + "Incorrect number of operands for operator or function; operator or "
            "function: size, number of operands: 2",
        ),
        (
            "S32",
            HASH,
            "pk = :a AND size(sk) = :b AND sk = sk",
            "a b",
            KCE_PREFIX + "The first operand must be distinct from the remaining operands for this "
            "operator or function; operator: =, first operand: [sk]",
        ),
        ("S33", HASH, "pk = :a AND size(sk)", "a", SIZE_NOT_THIS_WAY),
        ("S34", HASH, "pk = :a AND size(:n) IN (:b)", "a n b", SIZE_OF.format("N")),
        ("S35", HASH, "pk = :a AND NOT size(:n) = :b", "a n b", SIZE_OF.format("N")),
        ("S37", HASH, "pk = :a AND size(:n)", "a n", SIZE_NOT_THIS_WAY),
        ("S38", HASH, "size(:n) = :b", "n b", SIZE_OF.format("N")),
        (
            "S39",
            HASH,
            "pk = :a AND NOT size(sk) = :b",
            "a b",
            KCE_PREFIX + "Invalid operator used in KeyConditionExpression",
        ),
        # The other checks of a condition, and a row of #2458.
        (
            "H19",
            HASH,
            "pk = :a AND size(sk) BETWEEN :hi AND :lo",
            "a hi lo",
            KCE_PREFIX + "The BETWEEN operator requires upper bound to be greater than or equal "
            "to lower bound; lower bound operand: AttributeValue: {N:9}, upper bound operand: "
            "AttributeValue: {N:1}",
        ),
        (
            "H20",
            HASH,
            "pk = :a AND size(sk) BETWEEN :s AND :b",
            "a s b",
            KCE_PREFIX + "The BETWEEN operator requires same data type for lower and upper "
            "bounds; lower bound operand: AttributeValue: {S:x}, upper bound operand: "
            "AttributeValue: {N:1}",
        ),
        (
            "H21",
            HASH,
            "pk = :a AND size(sk) = :b AND if_not_exists(sk, :b) = :b",
            "a b",
            KCE_PREFIX + "The function is not allowed in a condition expression; function: "
            "if_not_exists",
        ),
        (
            "H23",
            HASH,
            "pk = :a AND size(sk) = :b AND attribute_exists(:a)",
            "a b",
            KCE_PREFIX + "Operator or function requires a document path; operator or "
            "function: attribute_exists",
        ),
        (
            "H24",
            HASH,
            "pk = :a AND size(sk) = :b AND attribute_type(sk, :s)",
            "a b s",
            KCE_PREFIX + "Invalid attribute type name found; type: x, valid types: "
            "{S,SS,N,NS,B,BS,BOOL,NULL,L,M}",
        ),
        (
            "H25",
            HASH,
            "pk = :a AND size(sk) BETWEEN :x AND :b",
            "a x b",
            KCE_PREFIX + "Incorrect operand type for operator or function; operator or "
            "function: BETWEEN, operand type: BOOL",
        ),
        ("H27", HASH, "pk = :a AND size(sk) = :b AND #u = :a", "a b", _undefined("#u")),
        ("H29", HASH, "begins_with(sk, :n) AND size(pk) = :a", "n a", BEGINS_WITH_N),
    ]

    @pytest.mark.parametrize("row", ROWS, ids=[r[0] for r in ROWS])
    def test_refused(self, dynamodb_client, hash_table, row):
        _, table, kce, defined, want = row
        values = {f":{k}": self.VALUES[f":{k}"] for k in defined.split()}
        _refused(dynamodb_client, hash_table if table == HASH else table, _q(kce, values), want)


class TestQueryCheckOrder:
    """The order of a Query's checks without a duplicate (2026-11-11T12:42Z to
    12:44Z): parameters, then the FilterExpression, then the
    KeyConditionExpression, then Select, the table, the index and
    ConsistentRead. F3 is an undefined filter value on a partition with no
    items. R10 and R11 (2026-11-23T16:58Z) have no equality on the partition
    key: the service reads the key condition's shape after the table. W5
    (2026-11-24T22:04Z) has no equality on the HASH attribute of the KEYS_ONLY
    index: the service refuses it ahead of the Select index check. A3
    (2026-11-25T04:41Z) has no clause on that attribute, and the missed key
    schema element also comes ahead of the Select index check. On a missing
    table, an unused name or value and a ProjectionExpression fault answer
    ahead of that shape (N2, N4, N5), and the legacy KeyConditions and
    QueryFilter value checks, a contains clause (N6 to N8) and an unused value
    (N9) answer ahead of an invalid Select (N2 to N8 2026-12-08T07:26Z, N9
    06:23Z)."""

    Q = "#q = :a"
    CO = {"ConditionalOperator": "AND"}
    UNDEFINED_Q = _undefined("#q", "FilterExpression")
    MIXING = _mixing("ConditionalOperator", "KeyConditionExpression")
    ROWS = [
        ("F1", _q("pk = :a AND sk = :missing", "a", FilterExpression=Q), UNDEFINED_Q),
        ("F1b", _q("pk = :a AND sk = :missing", "a", FilterExpression="zz = = :a"), FILTER_PREFIX),
        ("F1c", _q("pk = :a AND #s = :b", "a b", FilterExpression=Q), UNDEFINED_Q),
        (
            "F1d",
            _q("pk = :a AND #s = :b", "a b", FilterExpression="foo = :zz"),
            _undefined(":zz", "FilterExpression"),
        ),
        (
            "F1e",
            _q("pk = :a AND sk = :missing", "a", FilterExpression="foo = :a"),
            _undefined(":missing"),
        ),
        ("F1f", _q("pk = :a AND begins_with(sk, :n)", "a n", FilterExpression=Q), UNDEFINED_Q),
        ("F1g", _q("pk = :a AND", "a", FilterExpression=Q), UNDEFINED_Q),
        ("F2a", _q("pk = :a", "a", TableName=MISSING_TABLE, **CO), MIXING),
        ("F2b", _q("pk = :a", "a", IndexName="nope", **CO), MIXING),
        ("F2c", _q("pk = :a", "a", Select="BOGUS", **CO), MIXING),
        ("F2d", _q("g = :a", "a", IndexName=GSI, ConsistentRead=True, **CO), MIXING),
        ("H1", _q("pk = :a", "a", TableName=MISSING_TABLE, FilterExpression=Q), UNDEFINED_Q),
        ("H2", _q("pk = :a", "a", IndexName="nope", FilterExpression=Q), UNDEFINED_Q),
        ("H3", _q("pk = :a", "a", Select="BOGUS", FilterExpression=Q), UNDEFINED_Q),
        (
            "H4",
            _q("g = :a", "a", IndexName=GSI, ConsistentRead=True, FilterExpression=Q),
            UNDEFINED_Q,
        ),
        (
            "H5",
            _q("pk = :a", "a", FilterExpression=Q, **CO),
            _mixing("ConditionalOperator", "FilterExpression", "KeyConditionExpression"),
        ),
        (
            "F3",
            _q("pk = :a", {":a": {"S": "p484-empty"}}, FilterExpression="foo = :zz"),
            _undefined(":zz", "FilterExpression"),
        ),
        ("R10", _q("pk > :a", "a", TableName=MISSING_TABLE), NOT_FOUND),
        ("R11", _q("pk > :a AND sk > :b", "a b", TableName=MISSING_TABLE), NOT_FOUND),
        (
            "W5",
            _q("g > :a", "a", IndexName=GSI, Select="ALL_ATTRIBUTES"),
            "Query key condition not supported",
        ),
        (
            "A3",
            _q("sk > :a", "a", IndexName=GSI, Select="ALL_ATTRIBUTES"),
            "Query condition missed key schema element: g",
        ),
        ("N2", _q("pk > :a", {":a": A, ":u": B}, TableName=MISSING_TABLE), UNUSED_U),
        (
            "N4",
            _q("pk > :a", "a", TableName=MISSING_TABLE, ProjectionExpression="#n"),
            _undefined("#n", "ProjectionExpression"),
        ),
        (
            "N5",
            _q("pk > :a", "a", {"#u": "x"}, TableName=MISSING_TABLE),
            "Value provided in ExpressionAttributeNames unused in expressions: keys: {#u}",
        ),
        (
            "N6",
            _q(None, TableName=MISSING_TABLE, KeyConditions=LEGACY_NO_VALUE, Select="BOGUS"),
            EQ_ARGUMENTS,
        ),
        (
            "N7",
            _q(
                None,
                TableName=MISSING_TABLE,
                KeyConditions=LEGACY_PK,
                QueryFilter={"foo": LEGACY_NO_VALUE["pk"]},
                Select="BOGUS",
            ),
            EQ_ARGUMENTS,
        ),
        (
            "N8",
            _q("pk = :a AND contains(sk, :b)", "a b", TableName=MISSING_TABLE, Select="BOGUS"),
            "Invalid KeyConditionExpression: Invalid operator used in KeyConditionExpression",
        ),
        (
            "N9",
            _q("pk = :v", {":v": A, ":u": B}, TableName=MISSING_TABLE, Select="BOGUS"),
            UNUSED_U,
        ),
    ]

    @pytest.mark.parametrize("row", ROWS, ids=[r[0] for r in ROWS])
    def test_refused(self, dynamodb_client, range_table, row):
        _, request, want = row
        _refused(dynamodb_client, range_table, request, want)


class TestLimitAndParameterChecksFirst:
    """Limit 0 ahead of every other fault (L), begins_with on the partition
    key (P1) and the parameter checks ahead of a missing table (M), measured
    2026-11-11T13:26Z. The SDK refuses Limit 0 before it sends the request, so
    the L rows use the client with its checks off."""

    ROWS = [
        ("L1", _q("pk = :a", "a", Limit=0), LIMIT_ZERO),
        ("L2", _q("pk = :a AND", "a", Limit=0), LIMIT_ZERO),
        ("L3", _q("pk = :a AND pk = :b", "a b", Limit=0), LIMIT_ZERO),
        ("L4", _q("pk = :a", "a", FilterExpression="#q = :a", Limit=0), LIMIT_ZERO),
        ("L5", _q("pk = :a", "a", ConditionalOperator="AND", Limit=0), LIMIT_ZERO),
        ("L6", _q("pk = :a", "a", TableName=MISSING_TABLE, Limit=0), LIMIT_ZERO),
        ("L7", _q("pk = :a", "a", Select="BOGUS", Limit=0), LIMIT_ZERO),
        ("P1", _q("begins_with(pk, :n)", "n"), BEGINS_WITH_N),
        (
            "M1",
            _q(None, "a", TableName=MISSING_TABLE, KeyConditions=LEGACY_PK),
            "ExpressionAttributeValues can only be specified when using expressions",
        ),
        (
            "M2",
            _q("", TableName=MISSING_TABLE),
            "Invalid KeyConditionExpression: The expression can not be empty;",
        ),
        (
            "M3",
            _q(None, TableName=MISSING_TABLE, KeyConditions=LEGACY_PK, ConditionalOperator="AND"),
            "ConditionalOperator cannot be used without Filter or Expected",
        ),
    ]

    @pytest.mark.parametrize("row", ROWS, ids=[r[0] for r in ROWS])
    def test_refused(self, dynamodb_client, dynamodb_client_no_validation, range_table, row):
        _, request, want = row
        client = dynamodb_client_no_validation if "Limit" in request else dynamodb_client
        _refused(client, range_table, request, want)
