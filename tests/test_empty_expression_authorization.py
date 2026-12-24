# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""An empty FilterExpression from a caller without Query or Scan permission.

ExtendDB answers a Query's request-time checks ahead of the IAM decision, so a
`Select` the service refuses is a `ValidationException` for every caller. A
Query with an empty FilterExpression and an invalid `Select` answers the empty
filter (the service reports it ahead of `Select`, measured 2026-12-09 with an
allowed caller), and this file pins that the answer stays a
`ValidationException` ahead of the IAM decision for a caller the policy
denies. When the request-time checks pass (a valid `Select`, or none), the
empty filter is answered after the IAM decision, and the denied caller gets
`AccessDeniedException`, as before this change. ExtendDB answers a Scan's
request-time checks ahead of the IAM decision too. They leave out `Select`
when the FilterExpression is empty. The handler then refuses the empty filter
after the IAM decision, so the denied caller gets `AccessDeniedException`,
with or without an invalid `Select`. The service's answer to a denied caller
was not measured.

ExtendDB only: the denied caller is a user created through the management API.
"""

from __future__ import annotations

import uuid

import pytest

from conftest import scoped_table
from denied_caller import answer, denied_caller
from raw_signed_request import client_post

V = {":v": {"S": "a"}}
FILTER = "Invalid FilterExpression: The expression can not be empty;"
SELECT = (
    "1 validation error detected: Value 'BOGUS' at 'select' failed to satisfy constraint: "
    "Member must satisfy enum value set: [SPECIFIC_ATTRIBUTES, COUNT, ALL_ATTRIBUTES, "
    "ALL_PROJECTED_ATTRIBUTES]"
)


@pytest.fixture(scope="module")
def denied_client():
    with denied_caller("empty-filter-") as client:
        yield client


@pytest.fixture(scope="module")
def table(dynamodb_client):
    with scoped_table(dynamodb_client) as name:
        yield name


@pytest.mark.parametrize("exists", [True, False], ids=["table", "missing-table"])
def test_an_empty_filter_beside_an_invalid_select_is_refused_before_authorization(
    denied_client, table, exists
):
    name = table if exists else f"extenddb-missing-{uuid.uuid4().hex[:12]}"
    query = {"TableName": name, "KeyConditionExpression": "pk = :v", "ExpressionAttributeValues": V}
    assert answer(lambda: denied_client.query(**query, FilterExpression="", Select="BOGUS")) == (
        "ValidationException", FILTER)
    assert answer(lambda: denied_client.query(**query, Select="BOGUS")) == (
        "ValidationException", SELECT)
    # A KeyConditions value number is checked ahead of the IAM decision; the
    # service reports the empty filter ahead of it (measured 2026-12-10).
    legacy = {"TableName": name, "FilterExpression": "", "KeyConditions": {
        "pk": {"ComparisonOperator": "EQ", "AttributeValueList": [{"N": "abc"}]}}}
    assert answer(lambda: denied_client.query(**legacy)) == ("ValidationException", FILTER)


# A Query the request checks pass: the empty filter is answered after the IAM
# decision, so the denied caller gets AccessDeniedException, as before this
# change. The last two carry a member the handler's deserializer refuses.
ANSWERED_AFTER_AUTHORIZATION = [
    ("select-all-attributes", {"Select": "ALL_ATTRIBUTES"}),
    ("select-count", {"Select": "COUNT"}),
    ("select-count-and-projection", {"Select": "COUNT", "ProjectionExpression": "a"}),
    ("select-and-unreadable-consistent-read", {"Select": "ALL_ATTRIBUTES", "ConsistentRead": "yes"}),
    ("select-and-unreadable-start-key", {"Select": "ALL_ATTRIBUTES", "ExclusiveStartKey": 5}),
    ("unreadable-consistent-read", {"ConsistentRead": "yes"}),
]


@pytest.mark.parametrize("exists", [True, False], ids=["table", "missing-table"])
@pytest.mark.parametrize(("extra",), [(r[1],) for r in ANSWERED_AFTER_AUTHORIZATION],
                         ids=[r[0] for r in ANSWERED_AFTER_AUTHORIZATION])
def test_an_empty_filter_the_request_checks_pass_is_answered_after_authorization(
    denied_client, table, exists, extra
):
    name = table if exists else f"extenddb-missing-{uuid.uuid4().hex[:12]}"
    body = {"TableName": name, "KeyConditionExpression": "pk = :v", "ExpressionAttributeValues": V,
            "FilterExpression": "", **extra}
    status, answer = client_post(denied_client, "Query", body)
    assert (status, answer.get("__type", "").split("#")[-1]) == (400, "AccessDeniedException"), answer


@pytest.mark.parametrize("exists", [True, False], ids=["table", "missing-table"])
def test_the_checks_after_authorization_answer_access_denied(denied_client, table, exists):
    name = table if exists else f"extenddb-missing-{uuid.uuid4().hex[:12]}"
    query = {"TableName": name, "KeyConditionExpression": "pk = :v", "ExpressionAttributeValues": V}
    for call in (
        lambda: denied_client.query(**query, FilterExpression=""),
        lambda: denied_client.scan(TableName=name, FilterExpression="", Select="BOGUS"),
        lambda: denied_client.scan(TableName=name, FilterExpression=""),
    ):
        assert answer(call)[0] == "AccessDeniedException"
