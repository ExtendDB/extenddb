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
projection and key checks, and the count of Gets comes ahead of them all.
"""

import pytest
from botocore.exceptions import ClientError

from helpers import assert_validation, unique_name, wait_for_active, wait_for_deleted

PATTERN = "Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+"
SHORT = "Member must have length greater than or equal to 3"
LONG = "Member must have length less than or equal to 255"
ARN_SHORT = "Table name of ARN must have length greater than or equal to 3"
ARN_PATTERN = "Table name of ARN must satisfy regular expression pattern: [a-zA-Z0-9_.-]+"
KEY = {"pk": {"S": "a"}}


@pytest.fixture(scope="module")
def own(raw_client):
    """The caller's table ARN prefix, `arn:...:table/`."""
    name = unique_name("tgi1120")
    raw_client.create_table(
        TableName=name,
        BillingMode="PAY_PER_REQUEST",
        KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}],
        AttributeDefinitions=[{"AttributeName": "pk", "AttributeType": "S"}],
    )
    wait_for_active(raw_client, name)
    arn = raw_client.describe_table(TableName=name)["Table"]["TableArn"]
    yield arn[: -len(name)]
    raw_client.delete_table(TableName=name)
    wait_for_deleted(raw_client, name)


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


def test_arn_faults_are_listed_beside_the_name_faults(raw_client, own):
    rows = [
        (["bad name", own + "ab"], [at("bad name", 1, PATTERN), at(own + "ab", 2, ARN_SHORT)]),
        ([own + "ab", "bad name"], [at(own + "ab", 1, ARN_SHORT), at("bad name", 2, PATTERN)]),
        (["n" * 256, own + "a*"], [at("n" * 256, 1, LONG), at(own + "a*", 2, ARN_SHORT)]),
        ([own + "a*", own + "b!cd"], [at(own + "a*", 1, ARN_SHORT), at(own + "b!cd", 2, ARN_PATTERN)]),
        (["ab", own + "ab"], [at("ab", 1, SHORT), at(own + "ab", 2, ARN_SHORT)]),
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
