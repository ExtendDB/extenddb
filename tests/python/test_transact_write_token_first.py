# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""TransactWriteItems checks the ClientRequestToken first.

Measured against the service in us-east-1 on 24 December 2026, each request
sent twice with the same answer both times, on a table that does not exist.
The service lists the token's length, the count of TransactItems and each
action's TableName that is empty or over 1024 characters in one message, at
most ten clauses, ahead of an invalid enum member, an action with two
operations and a name outside the pattern. Both transaction operations write
the count at `TransactItems` with no value.
"""

import os

import pytest
from botocore.exceptions import ClientError

from helpers import assert_validation

MISSING = "t1463-missing"
KEY = {"pk": {"S": "a"}}
T37 = "a" * 37
LONG = "Member must have length less than or equal to 1024"
EMPTY = "Member must have length greater than or equal to 1"
TOKEN_LONG = "Value at 'ClientRequestToken' failed to satisfy constraint: Member must have length less than or equal to 36"
TOKEN_EMPTY = "Value at 'ClientRequestToken' failed to satisfy constraint: Member must have length greater than or equal to 1"
ITEMS_EMPTY = "Value at 'TransactItems' failed to satisfy constraint: Member must have length greater than or equal to 1"
ITEMS_OVER = "Value at 'TransactItems' failed to satisfy constraint: Member must have length less than or equal to 100"


def put(name=MISSING):
    return {"Put": {"TableName": name, "Item": KEY}}


def delete(name=MISSING):
    return {"Delete": {"TableName": name, "Key": KEY}}


def member(n, op, constraint):
    return f"Value at 'TransactItems.{n}.member.{op}.TableName' failed to satisfy constraint: {constraint}"


def detected(*parts):
    count = len(parts)
    plural = "" if count == 1 else "s"
    return f"{count} validation error{plural} detected: " + "; ".join(parts)


def refused(raw_client, **request):
    with pytest.raises(ClientError) as exc:
        raw_client.transact_write_items(**request)
    return exc.value


@pytest.mark.parametrize(
    "request_, parts",
    [
        ({"TransactItems": [], "ClientRequestToken": ""}, [TOKEN_EMPTY, ITEMS_EMPTY]),
        ({"TransactItems": [], "ClientRequestToken": T37}, [TOKEN_LONG, ITEMS_EMPTY]),
        ({"TransactItems": [put()] * 101, "ClientRequestToken": T37}, [TOKEN_LONG, ITEMS_OVER]),
        ({"TransactItems": []}, [ITEMS_EMPTY]),
        ({"TransactItems": [put()] * 101}, [ITEMS_OVER]),
        ({"TransactItems": [], "ReturnConsumedCapacity": "BOGUS"}, [ITEMS_EMPTY]),
        ({"TransactItems": [], "ReturnConsumedCapacity": "BOGUS", "ClientRequestToken": T37}, [TOKEN_LONG, ITEMS_EMPTY]),
        ({"TransactItems": [put()], "ReturnConsumedCapacity": "BOGUS", "ClientRequestToken": T37}, [TOKEN_LONG]),
        ({"TransactItems": [put()], "ReturnConsumedCapacity": "BOGUS", "ClientRequestToken": ""}, [TOKEN_EMPTY]),
        ({"TransactItems": [put()], "ReturnItemCollectionMetrics": "BOGUS", "ClientRequestToken": T37}, [TOKEN_LONG]),
        ({"TransactItems": [{**put(), **delete()}], "ClientRequestToken": T37}, [TOKEN_LONG]),
        ({"TransactItems": [put("a*b")], "ClientRequestToken": T37}, [TOKEN_LONG]),
        ({"TransactItems": [put("ab")], "ClientRequestToken": T37}, [TOKEN_LONG]),
    ],
)
def test_the_token_and_the_count_come_first(raw_client, request_, parts):
    assert_validation(refused(raw_client, **request_), detected(*parts))


@pytest.mark.parametrize(
    "request_, parts",
    [
        ({"TransactItems": [put("a" * 1025)], "ClientRequestToken": T37}, [TOKEN_LONG, member(0, "Put", LONG)]),
        ({"TransactItems": [put("a" * 1025)], "ClientRequestToken": ""}, [TOKEN_EMPTY, member(0, "Put", LONG)]),
        ({"TransactItems": [put("")], "ClientRequestToken": T37}, [TOKEN_LONG, member(0, "Put", EMPTY)]),
        ({"TransactItems": [put("")]}, [member(0, "Put", EMPTY)]),
        ({"TransactItems": [put("a" * 1025)], "ReturnConsumedCapacity": "BOGUS"}, [member(0, "Put", LONG)]),
        (
            {"TransactItems": [put("a" * 1025), delete("b" * 1025)], "ClientRequestToken": T37},
            [TOKEN_LONG, member(0, "Put", LONG), member(1, "Delete", LONG)],
        ),
        (
            {"TransactItems": [{**put("a" * 1025), **delete("b" * 1025)}], "ClientRequestToken": T37},
            [TOKEN_LONG, member(0, "Delete", LONG), member(0, "Put", LONG)],
        ),
        (
            {
                "TransactItems": [
                    {"ConditionCheck": {"TableName": "c" * 1025, "Key": KEY, "ConditionExpression": "attribute_exists(pk)"}},
                    {"Update": {"TableName": "u" * 1025, "Key": KEY, "UpdateExpression": "SET a = :v",
                                "ExpressionAttributeValues": {":v": {"S": "x"}}}},
                ],
                "ClientRequestToken": "",
            },
            [TOKEN_EMPTY, member(0, "ConditionCheck", LONG), member(1, "Update", LONG)],
        ),
        (
            {"TransactItems": [put("a" * 1025)] * 12, "ClientRequestToken": T37},
            [TOKEN_LONG] + [member(i, "Put", LONG) for i in range(9)],
        ),
        (
            {"TransactItems": [put("a" * 1025)] * 101, "ClientRequestToken": T37},
            [TOKEN_LONG, ITEMS_OVER] + [member(i, "Put", LONG) for i in range(8)],
        ),
    ],
)
def test_names_of_the_member_bound_are_listed_beside_the_token(raw_client, request_, parts):
    assert_validation(refused(raw_client, **request_), detected(*parts))


def arn(n):
    region = os.environ.get("AWS_DEFAULT_REGION", "us-east-1")
    return f"arn:aws:dynamodb:{region}:123456789012:table/" + "a" * n


@pytest.mark.parametrize(
    "request_, parts",
    [
        ({"TransactItems": [put("a" * 1024)], "ClientRequestToken": T37}, [TOKEN_LONG]),
        ({"TransactItems": [put("\u00e9" * 1024)], "ClientRequestToken": T37}, [TOKEN_LONG]),
        ({"TransactItems": [put("\u00e9" * 1025)], "ClientRequestToken": T37}, [TOKEN_LONG, member(0, "Put", LONG)]),
        ({"TransactItems": [put(arn(978))], "ClientRequestToken": T37}, [TOKEN_LONG]),
        ({"TransactItems": [put(arn(979))], "ClientRequestToken": T37}, [TOKEN_LONG, member(0, "Put", LONG)]),
        ({"TransactItems": [put("arn:" + "a" * 1021)], "ClientRequestToken": T37}, [TOKEN_LONG, member(0, "Put", LONG)]),
        ({"TransactItems": [put(arn(1100))]}, [member(0, "Put", LONG)]),
        ({"TransactItems": [put("bad name"), put(arn(1100))]}, [member(1, "Put", LONG)]),
        ({"TransactItems": [put(""), put(arn(1100))]}, [member(0, "Put", EMPTY), member(1, "Put", LONG)]),
        ({"TransactItems": [{}], "ClientRequestToken": T37}, [TOKEN_LONG]),
        (
            {"TransactItems": [put("a" * 1025)] * 100},
            [member(i, "Put", LONG) for i in range(10)],
        ),
    ],
)
def test_the_member_bound_counts_code_points_and_takes_table_arns(raw_client, request_, parts):
    assert_validation(refused(raw_client, **request_), detected(*parts))


@pytest.mark.parametrize("token", ["a" * 36, "\U0001F600" * 19])
def test_a_token_of_36_code_points_passes(raw_client, token):
    exc = refused(raw_client, TransactItems=[put()], ClientRequestToken=token)
    assert exc.response["Error"]["Code"] == "ResourceNotFoundException", exc.response["Error"]


@pytest.mark.parametrize(
    "request_",
    [{"TransactItems": []}, {"TransactItems": [{"Get": {"TableName": MISSING, "Key": KEY}}] * 101}],
)
def test_transact_get_items_writes_the_count_at_transact_items(raw_client, request_):
    exc = refused_get(raw_client, **request_)
    count = len(request_["TransactItems"])
    assert_validation(exc, detected(ITEMS_EMPTY if count == 0 else ITEMS_OVER))


def refused_get(raw_client, **request):
    with pytest.raises(ClientError) as exc:
        raw_client.transact_get_items(**request)
    return exc.value
