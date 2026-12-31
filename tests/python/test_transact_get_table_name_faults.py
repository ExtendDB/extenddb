# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""TransactGetItems table name faults, every Get listed in one message.

Measured against the service in us-east-1 on 24 December 2026, each request
sent twice with the same answer both times. When a Get names a table outside
the pattern or by an ARN that the ARN rules refuse, the service lists every
Get's fault in request order: the pattern clause and then the length clause
of a bare name, and the fault of an ARN. Names of a bad length alone are
listed the same way. An empty name and a name over 1024 characters are listed
alone, ahead of every other fault, in the older form with the index counted
from 0, and only the first 10 of them. The name faults come ahead of the
projection and key checks and the single-account rule, and the count of
Gets comes ahead of them all. A value of another JSON type answers
SerializationException ahead of every name fault and the count, and a null
value does not (measured 30 and 31 December 2026).
"""

import json
import os

import pytest
from botocore.exceptions import ClientError

from helpers import assert_validation

PATTERN = "Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+"
SHORT = "Member must have length greater than or equal to 3"
LONG = "Member must have length less than or equal to 255"
ARN_SHORT = "Table name of ARN must have length greater than or equal to 3"
ARN_PATTERN = "Table name of ARN must satisfy regular expression pattern: [a-zA-Z0-9_.-]+"
KEY = {"pk": {"S": "a"}}
OVER = "Member must have length less than or equal to 1024"
EMPTY = "Member must have length greater than or equal to 1"
# The ARN faults are validation and need no table: an ARN of another account
# gets the same answers as one of the caller's account (measured 2026-12-24).
OTHER = f"arn:aws:dynamodb:{os.environ.get('AWS_DEFAULT_REGION', 'us-east-1')}:111122223333:table/"


def get(name, **extra):
    return {"Get": {"TableName": name, "Key": KEY, **extra}}


def at(value, n, constraint):
    return (
        f"Value '{value}' at 'transactItems.{n}.member.get.tableName' "
        f"failed to satisfy constraint: {constraint}"
    )


def member(n, constraint):
    return (
        f"Value at 'TransactItems.{n}.member.Get.TableName' "
        f"failed to satisfy constraint: {constraint}"
    )


def detected(*parts):
    count = len(parts)
    plural = "" if count == 1 else "s"
    return f"{count} validation error{plural} detected: " + "; ".join(parts)


def refused(raw_client, items):
    with pytest.raises(ClientError) as exc:
        raw_client.transact_get_items(TransactItems=items)
    return exc


@pytest.mark.parametrize(
    "names, parts",
    [
        (["ab", "bad name"], [at("ab", 1, SHORT), at("bad name", 2, PATTERN)]),
        (["bad name", "ab"], [at("bad name", 1, PATTERN), at("ab", 2, SHORT)]),
        (["bad name", "bad!two"], [at("bad name", 1, PATTERN), at("bad!two", 2, PATTERN)]),
        (["bad name", "n" * 256], [at("bad name", 1, PATTERN), at("n" * 256, 2, LONG)]),
        (["a*"], [at("a*", 1, PATTERN), at("a*", 1, SHORT)]),
        (["ab", "a*"], [at("ab", 1, SHORT), at("a*", 2, PATTERN), at("a*", 2, SHORT)]),
        (
            ["ab", "bad name", "x"],
            [at("ab", 1, SHORT), at("bad name", 2, PATTERN), at("x", 3, SHORT)],
        ),
        (["ab"], [at("ab", 1, SHORT)]),
        (["ab", "x"], [at("ab", 1, SHORT), at("x", 2, SHORT)]),
        (["n" * 256], [at("n" * 256, 1, LONG)]),
        ([f"bad name{i}" for i in range(11)], [at(f"bad name{i}", i + 1, PATTERN) for i in range(11)]),
    ],
)
def test_every_get_name_fault_is_listed(raw_client, names, parts):
    exc = refused(raw_client, [get(n) for n in names])
    assert_validation(exc.value, detected(*parts))


def test_arn_faults_are_listed_beside_the_name_faults(raw_client):
    rows = [
        (["bad name", OTHER + "ab"], [at("bad name", 1, PATTERN), at(OTHER + "ab", 2, ARN_SHORT)]),
        ([OTHER + "ab", "bad name"], [at(OTHER + "ab", 1, ARN_SHORT), at("bad name", 2, PATTERN)]),
        (["n" * 256, OTHER + "a*"], [at("n" * 256, 1, LONG), at(OTHER + "a*", 2, ARN_SHORT)]),
        ([OTHER + "a*", OTHER + "b!cd"], [at(OTHER + "a*", 1, ARN_SHORT), at(OTHER + "b!cd", 2, ARN_PATTERN)]),
        (["ab", OTHER + "ab"], [at("ab", 1, SHORT), at(OTHER + "ab", 2, ARN_SHORT)]),
    ]
    for names, parts in rows:
        exc = refused(raw_client, [get(n) for n in names])
        assert_validation(exc.value, detected(*parts))


@pytest.mark.parametrize(
    "names, parts",
    [
        (["", "ab"], [member(0, "Member must have length greater than or equal to 1")]),
        (["bad name", ""], [member(1, "Member must have length greater than or equal to 1")]),
        (["bad name", "a" * 1025], [member(1, "Member must have length less than or equal to 1024")]),
        (
            ["", "a" * 1025],
            [
                member(0, "Member must have length greater than or equal to 1"),
                member(1, "Member must have length less than or equal to 1024"),
            ],
        ),
        ([""] * 11, [member(i, "Member must have length greater than or equal to 1") for i in range(10)]),
        # A table ARN over 1024 characters takes the member bound too.
        ([OTHER + "a" * 1100], [member(0, OVER)]),
        (["bad name", OTHER + "a" * 1100], [member(1, OVER)]),
        (["ab", OTHER + "a" * 1100], [member(1, OVER)]),
        ([OTHER + "a" * 1100, ""], [member(0, OVER), member(1, EMPTY)]),
    ],
)
def test_member_bounds_are_answered_alone(raw_client, names, parts):
    exc = refused(raw_client, [get(n) for n in names])
    assert_validation(exc.value, detected(*parts))


@pytest.mark.parametrize(
    "extra",
    [{"ProjectionExpression": "#x"}, {"ProjectionExpression": "a.."}, {"Key": {"pk": {"N": "x"}}}],
)
def test_a_name_of_a_bad_length_comes_ahead_of_the_request_checks(raw_client, extra):
    exc = refused(raw_client, [get("ab", **extra)])
    assert_validation(exc.value, detected(at("ab", 1, SHORT)))


def test_the_count_of_gets_comes_first(raw_client):
    exc = refused(raw_client, [get("bad name")] * 101)
    message = exc.value.response["Error"]["Message"]
    assert message.startswith("1 validation error detected: "), message
    assert message.endswith("failed to satisfy constraint: Member must have length less than or equal to 100"), message


def refused_raw(raw_client, request_):
    """TransactGetItems with `request_` sent as written. botocore drops a null
    member, so the request's JSON is put in place before it is signed."""
    payload = json.dumps(request_).encode()

    def swap(params, **_kwargs):
        params["body"] = payload

    event = "before-call.dynamodb.TransactGetItems"
    raw_client.meta.events.register(event, swap, unique_id="transact-get-raw-body")
    try:
        return refused(raw_client, [])
    finally:
        raw_client.meta.events.unregister(event, unique_id="transact-get-raw-body")


NUMBER = "NUMBER_VALUE cannot be converted to String"


@pytest.mark.parametrize(
    "items, text",
    [
        ([get(""), get("bad name"), get(5)], NUMBER),
        ([get("a" * 1025), get("bad name"), get(5)], NUMBER),
        ([get("bad name"), get(5)], NUMBER),
        ([get("ab"), get(5)], NUMBER),
        ([get("ab", ProjectionExpression=5)], NUMBER),
        ([get("bad name"), {"Get": {"Key": KEY}}, get(5)], NUMBER),
        ([get("abc")] * 100 + [get(5)], NUMBER),
        ([get("bad name"), get(5.5)], "DECIMAL_VALUE cannot be converted to String"),
        ([get("bad name"), get(True)], "TRUE_VALUE cannot be converted to String"),
        ([get("bad name"), {"Get": {"TableName": "abc", "Key": "x"}}], "Unexpected field type"),
    ],
    ids=["empty", "over_1024", "pattern", "short", "projection", "missing_ahead", "count",
         "decimal", "true", "key"],
)
def test_a_value_of_another_json_type_comes_first(raw_client, items, text):
    # Measured 2026-12-30 and 2026-12-31.
    exc = refused_raw(raw_client, {"TransactItems": items})
    error = exc.value.response["Error"]
    assert (error["Code"], error["Message"]) == ("SerializationException", text)


@pytest.mark.parametrize(
    "value",
    [{"S": None}, {"N": None}, {"BOOL": None}, {"M": {"x": {"S": None}}}, {"SS": [None]}],
    ids=["s", "n", "bool", "nested", "set_member"],
)
def test_a_null_value_is_no_type_fault(raw_client, value):
    # Measured 2026-12-31.
    odd = {"Get": {"TableName": "abc", "Key": {"pk": value}}}
    for items, n in (([get("bad name"), odd], 1), ([odd, get("bad name")], 2)):
        exc = refused_raw(raw_client, {"TransactItems": items})
        assert_validation(exc.value, detected(at("bad name", n, PATTERN)))


@pytest.mark.parametrize(
    "names, parts",
    [
        (["ab", OTHER + "abc"], [at("ab", 1, SHORT)]),
        ([OTHER + "abc", "ab"], [at("ab", 2, SHORT)]),
        (["", OTHER + "abc"], [member(0, EMPTY)]),
        (["a" * 1025, OTHER + "abc"], [member(0, OVER)]),
    ],
    ids=["short", "short_after", "empty", "over_1024"],
)
def test_a_name_of_a_bad_length_comes_ahead_of_the_single_account_rule(raw_client, names, parts):
    # Measured 2026-12-30.
    exc = refused(raw_client, [get(n) for n in names])
    assert_validation(exc.value, detected(*parts))
