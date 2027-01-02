# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""Dual-target wire tests for a PartiQL BETWEEN whose bounds are two values of
two types, or whose lower bound is above its upper bound.

The service refuses such bounds before it looks up the table, with the other
checks of the statement: in SELECT, UPDATE and DELETE, in each request kind,
inside OR and NOT, after a condition function that it does not refuse, and on
a table that does not exist. Among the faults of the WHERE condition it
reports the one written first: an operand an ordering operator refuses, a
repeated first operand or a begins_with operand of the wrong type written
before the bounds comes first, and the bounds come first when they are written
before it. A number the item number rules refuse comes first wherever it is
written. A size call among the operands of a BETWEEN comes ahead of their
types. The projection list of a SELECT comes ahead of a refused call and of an
operand that an ordering operator refuses. A set_add whose first argument is
not the assignment target comes after a syntax error and the faults of the
condition, and before a later SET value's own fault, including one that stops
the parse, and the checks of a later set_add or set_delete.

Dual-target: EXTENDDB_TEST_ENDPOINT selects an extenddb server; unset, the
tests run against the live service with the default credential chain. The
assertions are identical on both. Every expected value was measured on the
service in us-east-1 on 2026-12-16, each request twice.
"""

from __future__ import annotations

import pytest
from botocore.exceptions import ClientError

from conftest import scoped_table

ITEM = {"pk": {"S": "pq-between"}, "sk": {"S": "1"}, "y": {"N": "2"}, "z": {"S": "zz"}}
K = "pk='pq-between' AND sk='1'"

TYPES = (
    "The BETWEEN operator requires same data type for lower and upper bounds; "
    "lower bound operand: AttributeValue: {N:1}, upper bound operand: AttributeValue: {S:b}"
)
ORDER = (
    "The BETWEEN operator requires upper bound to be greater than or equal to lower bound; "
    "lower bound operand: AttributeValue: {N:9}, upper bound operand: AttributeValue: {N:1}"
)
REPEAT = (
    "The first operand must be distinct from the remaining operands for this operator or "
    "function; operator: =, first operand: [a]"
)
BOOL = "Incorrect operand type for operator or function; operator or function: >, operand type: BOOL"
BEGINS_WITH = (
    "Incorrect operand type for operator or function; operator or function: begins_with, "
    "operand type: N"
)
OVERFLOW = (
    "Number overflow. Attempting to store a number with magnitude larger than supported "
    "range under root"
)
DUPLICATES = (
    "One or more parameter values were invalid: Input collection [1, 1] contains duplicates! "
    "under root"
)
IN_OPERANDS = (
    "IN operator must have a left hand argument of type Variable Reference and right hand "
    "argument of type Seq with at least one member"
)
NO_RIGHT_SIDE = (
    "Statement wasn't well formed, can't be processed: Missing right-hand side expression of "
    "infix operator"
)
DOCUMENT_PATH = (
    "Operator or function requires a document path; operator or function: attribute_exists"
)
SET_ADD = "The first argument to SET_ADD must equal the assignment value at 1:{at}:7"
SET_DELETE = "The first argument to SET_DELETE must equal the assignment value at 1:{at}:10"
NEGATIVE_ZERO = "Negative zero decimal is not supported under key root at 1:{zero}:3"
RIGHT_PAREN = "Statement wasn't well formed, can't be processed: Expected RIGHT_PAREN"
KEYWORD = "Statement wasn't well formed, can't be processed: Unexpected keyword"
LEFT_OVER = "Statement wasn't well formed, can't be processed: Unexpected token after expression"
SIMPLE_PATH = "Statement wasn't well formed, can't be processed: Expected identifier for simple path"
DOUBLE_ANGLE = "Statement wasn't well formed, can't be processed: Expected RIGHT_DOUBLE_ANGLE_BRACKET"
SIZE_COUNT = (
    "Incorrect number of operands for operator or function; operator or function: size, "
    "number of operands: 2"
)
LESS_BOOL = "Incorrect operand type for operator or function; operator or function: <, operand type: BOOL"
SIZE_N = "Incorrect operand type for operator or function; operator or function: size, operand type: N"
BETWEEN_BOOL = (
    "Incorrect operand type for operator or function; operator or function: BETWEEN, "
    "operand type: BOOL"
)
ATTRIBUTE_TYPE_N = (
    "Incorrect operand type for operator or function; operator or function: attribute_type, "
    "operand type: N"
)
DUPLICATE = "Duplicate identifiers in select clause: a"
OVERLAP = (
    "Two document paths overlap with each other; must remove or rewrite one of these paths; "
    "path one: [m], path two: [m, k]"
)
N_1 = [{"N": "1"}]
MIXED = [{"N": "1"}, {"S": "b"}]
REVERSED = [{"N": "9"}, {"N": "1"}]
UPDATE_K1 = "UPDATE \"t\" SET z = 'z' WHERE pk = 'k1' AND score BETWEEN 9 AND 1"
SET_ADD_TWICE = f"UPDATE \"t\" SET x = set_add(z, <<'a'>>), w = set_add(w, 1) WHERE {K}"

# A syntax error after a set_add or set_delete whose first argument is not the
# assignment target comes first: (statement, message), in each request kind.
SYNTAX_AFTER_A_CALL = [
    (f"UPDATE \"t\" SET x = set_add(z, 1), y = (1 WHERE {K}", RIGHT_PAREN),
    (f"UPDATE \"t\" SET x = set_add(z, 1), y = WHERE {K}", KEYWORD),
    (f"UPDATE \"t\" SET x = set_add(z, 1), y = 1 1 WHERE {K}", LEFT_OVER),
    (f"UPDATE \"t\" SET x = set_delete(z, 1), y = (1 WHERE {K}", RIGHT_PAREN),
    (f"UPDATE \"t\" SET x = set_delete(z, 1), y = WHERE {K}", KEYWORD),
    (f"UPDATE \"t\" SET x = set_delete(z, 1), y = 1 1 WHERE {K}", LEFT_OVER),
    (f"UPDATE \"t\" SET x = set_add(z, 1) y = 1 WHERE {K}", LEFT_OVER),
    (f"UPDATE \"t\" SET x = set_add(z, 1), WHERE {K}", SIMPLE_PATH),
    (f"UPDATE \"t\" SET x = set_add(z, 1) FOO WHERE {K}", LEFT_OVER),
    (f"UPDATE \"t\" SET x = set_add(z, 1) REMOVE WHERE {K}", SIMPLE_PATH),
    (f"UPDATE \"t\" SET x = set_add(z, 1) REMOVE 1 WHERE {K}", SIMPLE_PATH),
    (f"UPDATE \"t\" SET x = set_add(z, 1), 1 = 2 WHERE {K}", SIMPLE_PATH),
    (f"UPDATE \"t\" SET x = set_add(z, 1), y = (1 1) WHERE {K}", RIGHT_PAREN),
    (f"UPDATE \"t\" SET x = set_add(z, 1), y = <<1 1>> WHERE {K}", DOUBLE_ANGLE),
    (f"UPDATE \"t\" SET x = set_add(z, 1), y = y + WHERE {K}", KEYWORD),
    (f"UPDATE \"t\" SET x = set_add(z, 1), y = NOT WHERE {K}", KEYWORD),
]

# SET values that the service reads after such a call. The call's refusal
# comes first, in each request kind: (statement, message). The list, map
# and bag forms, y - 1 - 1, y < 1, [a.b] and y NOT IN [1] also follow a
# set_delete.
READ_FORMS = [
    "[y + 1 + 1]", "[y + 1]", "[1 + 1]", "[1, y + 1 + 1]", "[(y + 1 + 1)]", "[y - 1 - 1]",
    "[[y + 1 + 1]]", "[size(z)]", "[count(*)]", "[count(*), 1]", "{'k': y + 1}",
    "{'k': y + 1 + 1}", "{'k': count(*)}", "<<1 + 1 + 1>>", "NOT y", "y || 'a'", "y * 2",
    "y / 2", "y % 2", "y = 1", "y[0 + 1]", "y - 1 - 1",
    "y < 1", "y <= 1", "y > 1", "y >= 1", "y <> 1", "y != 1", "y AND z", "y OR z", "y IN [1]",
    "y BETWEEN 1 AND 2", "y LIKE 'a'", "CASE WHEN y = 1 THEN 1 ELSE 2 END", "[y < 1]",
    "[y AND z]", "[NOT y]", "{'k': y < 1}", "[a.b]", "[a[0]]", "[a]",
    "y NOT IN [1]", "y NOT LIKE 'a'", "y NOT BETWEEN 1 AND 2", "y IS NULL", "y IS NOT MISSING",
]
READ_AFTER_A_CALL = [
    (f"UPDATE \"t\" SET x = set_add(z, 1), y = {form} WHERE {K}", SET_ADD) for form in READ_FORMS
] + [
    (f"UPDATE \"t\" SET x = set_delete(z, 1), y = {form} WHERE {K}", SET_DELETE)
    for form in READ_FORMS[:14] + ["y - 1 - 1", "y < 1", "[a.b]", "y NOT IN [1]"]
]

# (statement, parameters, message). "t" is a table keyed on pk (S) and sk (S)
# that holds ITEM, "n" one keyed on pk (S) and sk (N).
ROWS = [
    (f"UPDATE \"t\" SET a=1 WHERE {K} AND (y = 2 OR y BETWEEN 1 AND 'b')", None, TYPES),
    (f"UPDATE \"t\" SET a=1 WHERE {K} AND y BETWEEN 1 AND 'b' AND begins_with(z, 1)", None, TYPES),
    (f"UPDATE \"t\" SET x = set_add(z, 1) WHERE {K} AND y BETWEEN 1 AND 'b'", None, TYPES),
    ("SELECT * FROM \"n\" WHERE pk = 'a' AND sk BETWEEN 1 AND 'b'", None, TYPES),
    ("SELECT * FROM \"n\" WHERE pk = 'a' AND sk BETWEEN 9 AND 1", None, ORDER),
    ("SELECT * FROM \"t\" WHERE pk = 'pq-between' AND sk BETWEEN 1 AND 'b'", None, TYPES),
    ("SELECT * FROM \"t\" WHERE y BETWEEN 1 AND 'b'", None, TYPES),
    ("SELECT * FROM \"t\" WHERE score BETWEEN 9 AND 1", None, ORDER),
    (f"DELETE FROM \"t\" WHERE {K} AND y BETWEEN 1 AND 'b'", None, TYPES),
    (UPDATE_K1, None, ORDER),
    ("SELECT * FROM \"t\" WHERE score BETWEEN 9 AND 1 AND a = a", None, ORDER),
    ("SELECT * FROM \"t\" WHERE y BETWEEN 1 AND 'b' AND a = a", None, TYPES),
    (f"UPDATE \"t\" SET a=1 WHERE {K} AND score BETWEEN 9 AND 1 AND a = a", None, ORDER),
    ("SELECT * FROM \"t\" WHERE a = a AND score BETWEEN 9 AND 1", None, REPEAT),
    (f"DELETE FROM \"t\" WHERE {K} AND a = a AND score BETWEEN 9 AND 1", None, REPEAT),
    ("SELECT * FROM \"t\" WHERE y BETWEEN 1 AND 'b' AND x > true", None, TYPES),
    ("SELECT * FROM \"t\" WHERE x > true AND y BETWEEN 1 AND 'b'", None, BOOL),
    ("SELECT * FROM \"t\" WHERE score BETWEEN 9 AND 1 AND begins_with(z, 1)", None, ORDER),
    ("SELECT * FROM \"t\" WHERE y BETWEEN 1 AND 'b' AND c = 1e126", None, OVERFLOW),
    # After a condition function or a size call that is not refused.
    ("SELECT * FROM \"t\" WHERE begins_with(z, 'z') AND y BETWEEN 1 AND 'b'", None, TYPES),
    ("SELECT * FROM \"t\" WHERE begins_with(z, 'z') AND score BETWEEN 9 AND 1 AND a = a", None, ORDER),
    ("SELECT * FROM \"t\" WHERE size(z) = 2 AND score BETWEEN 9 AND 1 AND a = a", None, ORDER),
    ("SELECT * FROM \"t\" WHERE attribute_exists(z) AND score BETWEEN 9 AND 1 AND a = a", None, ORDER),
    ("SELECT * FROM \"t\" WHERE size(z) = 2 AND score BETWEEN 9 AND 1", None, ORDER),
    (f"DELETE FROM \"t\" WHERE {K} AND begins_with(z, 'z') AND y BETWEEN 9 AND 1 AND a = a", None, ORDER),
    ("SELECT * FROM \"t\" WHERE y BETWEEN ? AND ? OR size(z) = 1", MIXED, TYPES),
    # A call refused for an operand type, after and before an operand that an
    # ordering operator refuses, in a DELETE, and beside a key attribute in
    # the filter of a read by key (measured 2026-12-18).
    ("SELECT * FROM \"t\" WHERE b < true AND begins_with(z, 1)", None, LESS_BOOL),
    ("SELECT * FROM \"t\" WHERE begins_with(z, 1) AND b < true", None, BEGINS_WITH),
    ("DELETE FROM \"t\" WHERE pk = 'p' AND sk = 'r1' AND b = begins_with(a, 1)", None, BEGINS_WITH),
    ("SELECT * FROM \"t\" WHERE pk = 'p' AND begins_with(a, 1) AND samesk = sk", None, BEGINS_WITH),
    ("SELECT * FROM \"t\" WHERE pk = 'p' AND size(size(a)) = sk", None, SIZE_N),
    # A size call among the operands of a BETWEEN comes ahead of their types,
    # and a call refused for an operand type ahead of a repeat later in its
    # predicate. The projection list of a SELECT comes ahead of a refused call
    # and of an operand that an ordering operator refuses (measured
    # 2026-12-19).
    ("SELECT * FROM \"t\" WHERE [1] BETWEEN size(1) AND 2", None, SIZE_N),
    ("SELECT * FROM \"t\" WHERE y BETWEEN size(1) AND [1]", None, SIZE_N),
    ("SELECT * FROM \"t\" WHERE true BETWEEN 1 AND size(1)", None, SIZE_N),
    ("SELECT * FROM \"t\" WHERE c IN [begins_with(1, c), contains(a, a)]", None, BEGINS_WITH),
    ("SELECT * FROM \"t\" WHERE c IN [begins_with(?, c), contains(a, a)]", N_1, BEGINS_WITH),
    ("SELECT * FROM \"t\" WHERE c IN [begins_with(size(b), c), contains(a, a)]", None, BEGINS_WITH),
    ("SELECT * FROM \"t\" WHERE c IN [attribute_type(a, size(b)), contains(a, a)]", None, ATTRIBUTE_TYPE_N),
    ("SELECT a, a FROM \"t\" WHERE begins_with(a, 1)", None, DUPLICATE),
    ("SELECT a, a FROM \"t\" WHERE begins_with(a, ?)", N_1, DUPLICATE),
    ("SELECT a, a FROM \"t\" WHERE attribute_type(a, 'X')", None, DUPLICATE),
    ("SELECT m.k, m FROM \"t\" WHERE size(1) = 1", None, OVERLAP),
    ("SELECT a, a FROM \"t\" WHERE b < true", None, DUPLICATE),
    # Beside other parts of the statement.
    (f"UPDATE \"t\" SET a = 1e126 WHERE {K} AND y BETWEEN 9 AND 1", None, ORDER),
    (f"UPDATE \"t\" SET a = 1, a = 2 WHERE {K} AND y BETWEEN 9 AND 1", None, ORDER),
    (f"UPDATE \"t\" SET a = ? WHERE {K} AND y BETWEEN 9 AND 1", None, ORDER),
    ("SELECT * FROM \"t\" WHERE y IN (1, 2) AND y BETWEEN 9 AND 1", None, ORDER),
    ("SELECT * FROM \"t\" WHERE a.b[1] BETWEEN 9 AND 1", None, ORDER),
    ("SELECT * FROM \"t\" WHERE pk BETWEEN 9 AND 1", None, ORDER),
    ("SELECT * FROM \"t\" WHERE 9 BETWEEN 9 AND 1", None, ORDER),
    # A set_add whose first argument is not the assignment target.
    (f"UPDATE \"t\" SET x = set_add(z, 1) WHERE {K} AND score BETWEEN 9 AND 1", None, ORDER),
    (f"UPDATE \"t\" SET x = set_add(z, 1) WHERE {K} AND c = 1e126", None, OVERFLOW),
    (f"UPDATE \"t\" SET x = set_add(z, 1) WHERE {K} AND a = a", None, REPEAT),
    (f"UPDATE \"t\" SET x = set_add(z, 1) WHERE {K} AND x > true", None, BOOL),
    (f"UPDATE \"t\" SET x = set_add(z, 1) WHERE {K} AND c = <<1, 1>>", None, DUPLICATES),
    (f"UPDATE \"t\" SET x = set_add(z, <<'a'>>) WHERE {K} AND a IN 1", None, IN_OPERANDS),
    (f"UPDATE \"t\" SET x = set_add(z, <<'a'>>) WHERE {K} AND begins_with(z, 1)", None, BEGINS_WITH),
    (f"UPDATE \"t\" SET x = set_add(z, <<'a'>>) WHERE {K} AND", None, NO_RIGHT_SIDE),
    (f"UPDATE \"t\" SET x = set_add(z, 1), y = -0.0 WHERE {K}", None, SET_ADD),
    (f"UPDATE \"t\" SET x = set_add(z, 1), y = 1e126 WHERE {K}", None, SET_ADD),
    (f"UPDATE \"t\" SET x = set_add(z, <<'a'>>), w = set_add(v, <<'b'>>) WHERE {K}", None, SET_ADD),
    (SET_ADD_TWICE, None, SET_ADD),
    (f"UPDATE \"t\" SET x = set_add(z, <<'a'>>), w = set_delete(w, 'b') WHERE {K}", None, SET_ADD),
    (f"UPDATE \"t\" SET x = set_add(z, <<'a'>>), w = set_add(w, <<>>) WHERE {K}", None, SET_ADD),
    (f"UPDATE \"t\" SET x = set_add(z, <<'a'>>), w = set_add(w) WHERE {K}", None, SET_ADD),
    (f"UPDATE \"t\" SET x = set_add(z, 1), y = <<1, 1>> WHERE {K}", None, SET_ADD),
    (f"UPDATE \"t\" SET x = set_add(z, 1), y = <<1, 'a'>> WHERE {K}", None, SET_ADD),
    (f"UPDATE \"t\" SET x = set_add(z, 1), y = {{1: 2}} WHERE {K}", None, SET_ADD),
    (f"UPDATE \"t\" SET x = set_add(z, 1), y = a.* WHERE {K}", None, SET_ADD),
    (f"UPDATE \"t\" SET x = set_add(z, 1), w = set_add(w, <<1, 'a'>>) WHERE {K}", None, SET_ADD),
    (f"UPDATE \"t\" SET x = set_delete(z, <<'a'>>), y = <<1, 1>> WHERE {K}", None, SET_DELETE),
    (f"UPDATE \"t\" SET x = set_add(z, 1), y = count(*) WHERE {K}", None, SET_ADD),
    (f"UPDATE \"t\" SET x = set_add(z, 1), y = y + 1 + 1 WHERE {K}", None, SET_ADD),
    *[(statement, None, message) for statement, message in SYNTAX_AFTER_A_CALL],
    *[(statement, None, message) for statement, message in READ_AFTER_A_CALL],
    (f"UPDATE \"t\" SET y = -0.0, x = set_add(z, 1) WHERE {K}", None, NEGATIVE_ZERO),
    # NOT, OR and parameters.
    ("SELECT * FROM \"t\" WHERE NOT (y BETWEEN 1 AND 'b')", None, TYPES),
    ("SELECT * FROM \"t\" WHERE y NOT BETWEEN 9 AND 1", None, ORDER),
    (f"UPDATE \"t\" SET a=1 WHERE {K} AND y NOT BETWEEN 1 AND 'b'", None, TYPES),
    (f"DELETE FROM \"t\" WHERE {K} AND NOT (y BETWEEN 9 AND 1)", None, ORDER),
    (f"UPDATE \"t\" SET a=1 WHERE {K} AND (y = 2 OR y BETWEEN 9 AND 1)", None, ORDER),
    (f"DELETE FROM \"t\" WHERE {K} AND (y = 2 OR y BETWEEN 1 AND 'b')", None, TYPES),
    ("SELECT * FROM \"t\" WHERE y = 2 OR y BETWEEN 9 AND 1", None, ORDER),
    ("SELECT * FROM \"t\" WHERE y BETWEEN ? AND ?", MIXED, TYPES),
    ("SELECT * FROM \"t\" WHERE y BETWEEN ? AND ? AND a = a", REVERSED, ORDER),
    (f"UPDATE \"t\" SET x = set_add(z, 1) WHERE {K} AND y BETWEEN ? AND ?", MIXED, TYPES),
    (f"UPDATE \"t\" SET a=1 WHERE {K} AND (y = 2 OR y BETWEEN ? AND ?)", REVERSED, ORDER),
]

# Rows whose first fault is a call refused for an operand type, written before
# the bounds, on a table and on a name no table carries.
CALL_BEFORE_THE_BOUNDS = [
    (f"UPDATE \"t\" SET a=1 WHERE {K} AND begins_with(z, 1) AND y BETWEEN 1 AND 'b'", BEGINS_WITH),
    ("SELECT * FROM \"t\" WHERE begins_with(z, 1) AND score BETWEEN 9 AND 1", BEGINS_WITH),
    ("SELECT * FROM \"t\" WHERE begins_with(z, size(z)) AND y BETWEEN 9 AND 1", BEGINS_WITH),
    # Measured 2026-12-18 (#1209), on the name no table carries 2026-12-19.
    (f"UPDATE \"t\" SET a=1 WHERE {K} AND size(1) = 1 AND y BETWEEN 9 AND 1", SIZE_N),
]

# Rows whose first fault is a call written before the bounds or before a
# refused call, on a table. An extenddb server checks a call with the wrong
# number of operands or a BOOL operand once it has read the table (#1407,
# #1415).
AFTER_A_CALL = [
    ("SELECT * FROM \"t\" WHERE c < attribute_exists(x) AND y BETWEEN 1 AND 'b'", LESS_BOOL),
    ("SELECT * FROM \"t\" WHERE size(z, z) = 1 AND y BETWEEN 9 AND 1", SIZE_COUNT),
    ("SELECT * FROM \"t\" WHERE y BETWEEN 1 AND size(z, z) AND w BETWEEN 9 AND 1", SIZE_COUNT),
    ("SELECT * FROM \"t\" WHERE y IN (size(z, z), 2) AND w BETWEEN 9 AND 1", SIZE_COUNT),
    # Measured 2026-12-18.
    (
        "SELECT * FROM \"t\" WHERE y BETWEEN attribute_exists(z) AND 2 AND begins_with(z, 1)",
        BETWEEN_BOOL,
    ),
    # A call that BETWEEN takes, refused for an operand type, comes ahead of a
    # repeat later in the predicate (measured 2026-12-19).
    ("SELECT * FROM \"t\" WHERE x BETWEEN begins_with(1, c) AND contains(a, a)", BEGINS_WITH),
]

# Through BatchExecuteStatement: (statements, the answer of each). ITEM_READ
# stands for a read of ITEM by its key: the item on a table, and
# ResourceNotFound on a name no table carries.
ITEM_READ = "item"
BATCHES = [
    ([f"UPDATE \"t\" SET a=1 WHERE {K} AND (y = 2 OR y BETWEEN 1 AND 'b')"], [TYPES]),
    ([f"SELECT * FROM \"t\" WHERE {K} AND score BETWEEN 9 AND 1 AND a = a"], [ORDER]),
    ([f"UPDATE \"t\" SET x = set_add(z, 1) WHERE {K} AND y BETWEEN 1 AND 'b'"], [TYPES]),
    ([f"DELETE FROM \"t\" WHERE {K} AND y BETWEEN 1 AND 'b' AND begins_with(z, 1)"], [TYPES]),
    (["SELECT * FROM \"t\" WHERE begins_with(z, 'z') AND score BETWEEN 9 AND 1 AND a = a"], [ORDER]),
    ([UPDATE_K1], [ORDER]),
    ([SET_ADD_TWICE], [SET_ADD]),
    ([f"UPDATE \"t\" SET x = set_add(z, 1), y = <<1, 1>> WHERE {K}"], [SET_ADD]),
    ([f"UPDATE \"t\" SET x = set_add(z, 1), y = {{1: 2}} WHERE {K}"], [SET_ADD]),
    *[([statement], [message]) for statement, message in SYNTAX_AFTER_A_CALL],
    *[([statement], [message]) for statement, message in READ_AFTER_A_CALL],
    (["SELECT * FROM \"t\" WHERE y BETWEEN 9 AND 1", f"SELECT * FROM \"t\" WHERE {K}"], [ORDER, ITEM_READ]),
    # A call refused for an operand type (measured 2026-12-18), the projection
    # list before such a call, and such a call before a later repeat (measured
    # 2026-12-19).
    (["UPDATE \"t\" SET q = 1 WHERE pk = 'p' AND sk = 'r1' AND b = begins_with(a, 1)"], [BEGINS_WITH]),
    ([f"SELECT a, a FROM \"t\" WHERE {K} AND begins_with(z, 1)"], [DUPLICATE]),
    ([f"SELECT * FROM \"t\" WHERE {K} AND c IN [begins_with(1, c), contains(a, a)]"], [BEGINS_WITH]),
]

# Through ExecuteTransaction: (statements, the position of the refused one,
# its message). "m" is a name no table carries.
TRANSACTIONS = [
    ([f"UPDATE \"t\" SET a=1 WHERE {K} AND (y = 2 OR y BETWEEN 1 AND 'b')"], 0, TYPES),
    ([f"SELECT * FROM \"t\" WHERE {K} AND score BETWEEN 9 AND 1 AND a = a"], 0, ORDER),
    ([f"UPDATE \"t\" SET x = set_add(z, 1) WHERE {K} AND y BETWEEN 1 AND 'b'"], 0, TYPES),
    ([f"SELECT * FROM \"t\" WHERE {K} AND begins_with(z, 'z') AND score BETWEEN 9 AND 1 AND a = a"], 0, ORDER),
    ([UPDATE_K1], 0, ORDER),
    ([f"UPDATE \"t\" SET a = ? WHERE {K} AND y BETWEEN 9 AND 1"], 0, ORDER),
    ([SET_ADD_TWICE], 0, SET_ADD),
    ([f"UPDATE \"t\" SET x = set_add(z, 1), y = <<1, 1>> WHERE {K}"], 0, SET_ADD),
    ([f"UPDATE \"t\" SET x = set_add(z, 1), y = {{1: 2}} WHERE {K}"], 0, SET_ADD),
    *[([statement], 0, message) for statement, message in SYNTAX_AFTER_A_CALL],
    *[([statement], 0, message) for statement, message in READ_AFTER_A_CALL],
    ([f"UPDATE \"t\" SET x = set_add(z, <<'a'>>) WHERE {K} AND attribute_exists(1)"], 0, DOCUMENT_PATH),
    # Measured 2026-12-19.
    ([f"SELECT a, a FROM \"t\" WHERE {K} AND begins_with(1, c)"], 0, DUPLICATE),
    ([f"UPDATE \"t\" SET a=1 WHERE {K} AND c IN [begins_with(1, c), contains(a, a)]"], 0, BEGINS_WITH),
    (
        [
            f"EXISTS(SELECT * FROM \"t\" WHERE {K} AND y BETWEEN 9 AND 1)",
            "UPDATE \"t\" SET a = 1 WHERE pk='other' AND sk='1'",
        ],
        0,
        ORDER,
    ),
    (
        [
            "UPDATE \"m\" SET a = 1 WHERE pk='a' AND sk='1'",
            f"UPDATE \"t\" SET a = 1 WHERE {K} AND y BETWEEN 9 AND 1",
        ],
        1,
        ORDER,
    ),
]


@pytest.fixture(scope="module")
def tables(dynamodb_client):
    """The two tables of the rows, by the name the rows give them."""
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
    ) as t, scoped_table(
        dynamodb_client,
        attribute_definitions=[
            {"AttributeName": "pk", "AttributeType": "S"},
            {"AttributeName": "sk", "AttributeType": "N"},
        ],
        key_schema=[
            {"AttributeName": "pk", "KeyType": "HASH"},
            {"AttributeName": "sk", "KeyType": "RANGE"},
        ],
    ) as n:
        dynamodb_client.put_item(TableName=t, Item=ITEM)
        yield {"t": t, "n": n}


def _named(statement: str, tables: dict, absent: bool) -> str:
    for key, name in tables.items():
        statement = statement.replace(f'"{key}"', f'"{name}-absent"' if absent else f'"{name}"')
    return statement.replace('"m"', f'"{tables["t"]}-none"')


def _expected(message: str, statement: str) -> str:
    if "{at}" in message:
        call = "set_delete" if "SET_DELETE" in message else "set_add"
        return message.format(at=statement.index(call) + 1)
    if "{zero}" in message:
        return message.format(zero=statement.index("-0.0") + 2)
    return message


def _refusal(client, statement: str, parameters) -> str:
    kwargs = {"Statement": statement}
    if parameters is not None:
        kwargs["Parameters"] = parameters
    with pytest.raises(ClientError) as e:
        client.execute_statement(**kwargs)
    err = e.value.response["Error"]
    assert err["Code"] == "ValidationException", err
    return err["Message"]


@pytest.mark.parametrize("absent", [False, True], ids=["table", "absent-table"])
@pytest.mark.parametrize(("statement", "parameters", "message"), ROWS)
def test_the_first_fault_in_written_order_is_reported(
    dynamodb_client, tables, statement, parameters, message, absent
):
    statement = _named(statement, tables, absent)
    assert _refusal(dynamodb_client, statement, parameters) == _expected(message, statement)


@pytest.mark.parametrize("absent", [False, True], ids=["table", "absent-table"])
@pytest.mark.parametrize(("statement", "message"), CALL_BEFORE_THE_BOUNDS)
def test_a_refused_condition_function_written_before_the_bounds(
    dynamodb_client, tables, statement, message, absent
):
    statement = _named(statement, tables, absent)
    assert _refusal(dynamodb_client, statement, None) == message


@pytest.mark.parametrize(("statement", "message"), AFTER_A_CALL)
def test_a_condition_function_written_before_the_bounds(
    dynamodb_client, tables, statement, message
):
    statement = _named(statement, tables, False)
    assert _refusal(dynamodb_client, statement, None) == message


@pytest.mark.parametrize("absent", [False, True], ids=["table", "absent-table"])
@pytest.mark.parametrize(("statements", "messages"), BATCHES)
def test_a_batch_member_gets_a_validation_error(
    dynamodb_client, tables, statements, messages, absent
):
    statements = [_named(statement, tables, absent) for statement in statements]
    response = dynamodb_client.batch_execute_statement(
        Statements=[{"Statement": statement} for statement in statements]
    )
    expected = []
    for statement, message in zip(statements, messages):
        if message != ITEM_READ:
            error = {"Code": "ValidationError", "Message": _expected(message, statement)}
            expected.append({"Error": error})
        elif absent:
            error = {"Code": "ResourceNotFound", "Message": "Requested resource not found"}
            expected.append({"Error": error})
        else:
            expected.append({"TableName": tables["t"], "Item": ITEM})
    assert response["Responses"] == expected


@pytest.mark.parametrize("absent", [False, True], ids=["table", "absent-table"])
@pytest.mark.parametrize(("statements", "position", "message"), TRANSACTIONS)
def test_a_transaction_member_is_refused_by_position(
    dynamodb_client, tables, statements, position, message, absent
):
    statements = [_named(statement, tables, absent) for statement in statements]
    with pytest.raises(ClientError) as e:
        dynamodb_client.execute_transaction(
            TransactStatements=[{"Statement": statement} for statement in statements]
        )
    err = e.value.response["Error"]
    assert err["Code"] == "ValidationException", err
    refused = _expected(message, statements[position])
    assert err["Message"] == f"Validation failed in TransactStatements[{position}]: {refused}"
