# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""The request condition keys a SearchVectors carries.

The service sets ``dynamodb:ReturnConsumedCapacity`` on a SearchVectors to the
request's ``ReturnConsumedCapacity``, and to ``NONE`` when the request omits
it. It sets no ``dynamodb:Select`` and no ``dynamodb:ReturnValues``, even on a
request that carries a ``Select`` or ``ReturnValues`` member, and no
``dynamodb:FullTableScan``, ``dynamodb:EnclosingOperation`` or
``dynamodb:LeadingKeys``. v1.1.0 left ``dynamodb:ReturnConsumedCapacity``
absent when the request omitted it, and copied the ``Select`` and
``ReturnValues`` members into their keys.

Every row was measured on DynamoDB in us-east-1 on 2026-12-04, 2026-12-08
or 2026-12-09, each request at least twice with the same answer, under a
session policy holding the statements of the row's policy. ``allow(...)``
is the only statement: an Allow gated on the condition shown. The
``deny(...)`` policies allow ``dynamodb:*`` and deny under the condition
shown. A statement names ``dynamodb:SearchVectors`` as its action, or
``dynamodb:*`` for a policy whose name ends in ``*``, as it was measured.

A refusal names the explicit deny for a ``deny(...)`` policy and the missing
Allow for an ``allow(...)`` policy, as the service's message does. ExtendDB's
principals are IAM users, so its message says "identity-based policy" where
the service's says "session policy".

REQ-TEST-001, REQ-AUTH-002
"""

from __future__ import annotations

import pytest

from test_authz_search_vectors_index import (  # noqa: F401 (the fixtures are used by name)
    _error_message,
    _error_type,
    _search,
    account_id,
    mgmt,
    principal,
    vector_table,
)

RCC = "dynamodb:ReturnConsumedCapacity"
SELECT = "dynamodb:Select"
RETURN_VALUES = "dynamodb:ReturnValues"
ALLOW_ALL = {"Effect": "Allow", "Action": "dynamodb:*", "Resource": "*"}
EXPLICIT_DENY = "with an explicit deny in an identity-based policy"
NO_ALLOW = "because no identity-based policy allows the dynamodb:SearchVectors action"


def _statement(effect: str, condition: dict, action: str = "dynamodb:SearchVectors") -> dict:
    return {"Effect": effect, "Action": action, "Resource": "*", "Condition": condition}


def _allow(operator: str, key: str, value: str, action: str = "dynamodb:SearchVectors") -> list:
    return [_statement("Allow", {operator: {key: value}}, action)]


def _deny(operator: str, key: str, value: str, action: str = "dynamodb:SearchVectors") -> list:
    return [ALLOW_ALL, _statement("Deny", {operator: {key: value}}, action)]


POLICIES = {
    "allow(rcc=NONE)": _allow("StringEquals", RCC, "NONE"),
    "allow(rcc=TOTAL)": _allow("StringEquals", RCC, "TOTAL"),
    "allow(rcc=INDEXES)": _allow("StringEquals", RCC, "INDEXES"),
    "allow(rcc IfExists TOTAL)": _allow("StringEqualsIfExists", RCC, "TOTAL"),
    "allow(rcc NotEquals NONE)": _allow("StringNotEquals", RCC, "NONE"),
    "allow(returnvalues IfExists NONE)": _allow("StringEqualsIfExists", RETURN_VALUES, "NONE"),
    "allow(rcc IfExists TOTAL)*": _allow("StringEqualsIfExists", RCC, "TOTAL", "dynamodb:*"),
    "allow(rcc ForAllValues TOTAL)*": _allow(
        "ForAllValues:StringEquals", RCC, "TOTAL", "dynamodb:*"
    ),
    "allow(rcc ForAnyValue NONE)*": _allow("ForAnyValue:StringEquals", RCC, "NONE", "dynamodb:*"),
    "allow(rcc Like N*)*": _allow("StringLike", RCC, "N*", "dynamodb:*"),
    "allow(null rcc false)*": _allow("Null", RCC, "false", "dynamodb:*"),
    "allow(null select false)*": _allow("Null", SELECT, "false", "dynamodb:*"),
    "allow(select=COUNT)*": _allow("StringEquals", SELECT, "COUNT", "dynamodb:*"),
    "allow(select IfExists ALL_ATTRIBUTES)*": _allow(
        "StringEqualsIfExists", SELECT, "ALL_ATTRIBUTES", "dynamodb:*"
    ),
    "allow(rcc IgnoreCase none)": _allow("StringEqualsIgnoreCase", RCC, "none"),
    "allow(rcc NotEqualsIfExists NONE)": _allow("StringNotEqualsIfExists", RCC, "NONE"),
    "allow(null rcc true)": _allow("Null", RCC, "true"),
    "deny(rcc=NONE)": _deny("StringEquals", RCC, "NONE"),
    "deny(rcc Like N*)": _deny("StringLike", RCC, "N*"),
    "deny(rcc ForAnyValue NONE)": _deny("ForAnyValue:StringEquals", RCC, "NONE"),
    "deny(null rcc false)": _deny("Null", RCC, "false"),
    "deny(rcc IfExists TOTAL)": _deny("StringEqualsIfExists", RCC, "TOTAL"),
    "deny(rcc ForAllValues TOTAL)": _deny("ForAllValues:StringEquals", RCC, "TOTAL"),
    "deny(rcc NotLike N*)": _deny("StringNotLike", RCC, "N*"),
    "allow(rcc NotEqualsIgnoreCase none)": _allow("StringNotEqualsIgnoreCase", RCC, "none"),
    "deny(rcc NotLikeIfExists N*)": _deny("StringNotLikeIfExists", RCC, "N*"),
    "allow(rcc ForAllValues NotEquals NONE)": _allow(
        "ForAllValues:StringNotEquals", RCC, "NONE"
    ),
    "allow(rcc ForAnyValue NotEquals TOTAL)": _allow(
        "ForAnyValue:StringNotEquals", RCC, "TOTAL"
    ),
    "allow(rcc LikeIfExists T*)": _allow("StringLikeIfExists", RCC, "T*"),
    "deny(rcc IgnoreCaseIfExists total)": _deny("StringEqualsIgnoreCaseIfExists", RCC, "total"),
    "deny(rcc ForAnyValue Like N*)": _deny("ForAnyValue:StringLike", RCC, "N*"),
    "allow(rcc ForAnyValue IfExists TOTAL)": _allow(
        "ForAnyValue:StringEqualsIfExists", RCC, "TOTAL"
    ),
    "deny(null rcc)": _deny("Null", RCC, "true"),
    "deny(null select)": _deny("Null", SELECT, "true"),
    "deny(null returnvalues)": _deny("Null", RETURN_VALUES, "true"),
    **{
        f"deny(null {key})": _deny("Null", f"dynamodb:{key}", "true")
        for key in ("FullTableScan", "EnclosingOperation", "LeadingKeys")
    },
    "deny(rcc NotEquals NONE)*": _deny("StringNotEquals", RCC, "NONE", "dynamodb:*"),
    "deny(rcc NotEqualsIfExists NONE)*": _deny(
        "StringNotEqualsIfExists", RCC, "NONE", "dynamodb:*"
    ),
    "deny(rcc IgnoreCase none)*": _deny("StringEqualsIgnoreCase", RCC, "none", "dynamodb:*"),
    "deny(null DynamoDB:returnConsumedCapacity)*": _deny(
        "Null", "DynamoDB:returnConsumedCapacity", "true", "dynamodb:*"
    ),
    "deny(returnvalues NotEquals NONE)*": _deny(
        "StringNotEquals", RETURN_VALUES, "NONE", "dynamodb:*"
    ),
}

NONE_ = {"ReturnConsumedCapacity": "NONE"}
TOTAL = {"ReturnConsumedCapacity": "TOTAL"}
INDEXES = {"ReturnConsumedCapacity": "INDEXES"}

# name: (policy, members added to the search, whether the search is granted)
ROWS = {
    "allow-none-grants-none": ("allow(rcc=NONE)", NONE_, True),
    "allow-none-refuses-total": ("allow(rcc=NONE)", TOTAL, False),
    "allow-none-grants-omitted": ("allow(rcc=NONE)", {}, True),
    "allow-total-grants-total": ("allow(rcc=TOTAL)", TOTAL, True),
    "allow-total-refuses-indexes": ("allow(rcc=TOTAL)", INDEXES, False),
    "allow-total-refuses-omitted": ("allow(rcc=TOTAL)", {}, False),
    "allow-indexes-grants-indexes": ("allow(rcc=INDEXES)", INDEXES, True),
    "allow-indexes-refuses-total": ("allow(rcc=INDEXES)", TOTAL, False),
    "allow-indexes-refuses-omitted": ("allow(rcc=INDEXES)", {}, False),
    "allow-ifexists-total-refuses-omitted": ("allow(rcc IfExists TOTAL)", {}, False),
    "allow-ifexists-total-grants-total": ("allow(rcc IfExists TOTAL)", TOTAL, True),
    "allow-notequals-none-refuses-omitted": ("allow(rcc NotEquals NONE)", {}, False),
    "allow-notequals-none-grants-total": ("allow(rcc NotEquals NONE)", TOTAL, True),
    "allow-ifexists-returnvalues-grants-a-returnvalues-member": (
        "allow(returnvalues IfExists NONE)",
        {"ReturnValues": "ALL_OLD"},
        True,
    ),
    "allow-all-ifexists-total-refuses-omitted": ("allow(rcc IfExists TOTAL)*", {}, False),
    "allow-all-ifexists-total-grants-total": ("allow(rcc IfExists TOTAL)*", TOTAL, True),
    "allow-forallvalues-total-refuses-omitted": ("allow(rcc ForAllValues TOTAL)*", {}, False),
    "allow-forallvalues-total-grants-total": ("allow(rcc ForAllValues TOTAL)*", TOTAL, True),
    "allow-foranyvalue-none-grants-omitted": ("allow(rcc ForAnyValue NONE)*", {}, True),
    "allow-like-n-grants-omitted": ("allow(rcc Like N*)*", {}, True),
    "allow-like-n-refuses-total": ("allow(rcc Like N*)*", TOTAL, False),
    "allow-null-rcc-false-grants-omitted": ("allow(null rcc false)*", {}, True),
    "allow-null-rcc-false-grants-none": ("allow(null rcc false)*", NONE_, True),
    "allow-null-select-false-refuses-omitted": ("allow(null select false)*", {}, False),
    "allow-null-select-false-refuses-a-select-member": (
        "allow(null select false)*",
        {"Select": "COUNT"},
        False,
    ),
    "allow-select-count-refuses-a-select-member": (
        "allow(select=COUNT)*",
        {"Select": "COUNT"},
        False,
    ),
    "allow-ifexists-select-grants-omitted": ("allow(select IfExists ALL_ATTRIBUTES)*", {}, True),
    "allow-ifexists-select-grants-a-select-member": (
        "allow(select IfExists ALL_ATTRIBUTES)*",
        {"Select": "COUNT"},
        True,
    ),
    "allow-ignorecase-none-grants-omitted": ("allow(rcc IgnoreCase none)", {}, True),
    "allow-notequalsifexists-none-refuses-omitted": (
        "allow(rcc NotEqualsIfExists NONE)",
        {},
        False,
    ),
    "allow-null-rcc-true-refuses-omitted": ("allow(null rcc true)", {}, False),
    "deny-like-n-refuses-omitted": ("deny(rcc Like N*)", {}, False),
    "deny-foranyvalue-none-refuses-omitted": ("deny(rcc ForAnyValue NONE)", {}, False),
    "deny-null-rcc-false-refuses-omitted": ("deny(null rcc false)", {}, False),
    "deny-ifexists-total-grants-omitted": ("deny(rcc IfExists TOTAL)", {}, True),
    "deny-forallvalues-total-grants-omitted": ("deny(rcc ForAllValues TOTAL)", {}, True),
    "deny-notlike-n-grants-omitted": ("deny(rcc NotLike N*)", {}, True),
    "allow-notequalsignorecase-none-refuses-omitted": (
        "allow(rcc NotEqualsIgnoreCase none)",
        {},
        False,
    ),
    "deny-notlikeifexists-n-grants-omitted": ("deny(rcc NotLikeIfExists N*)", {}, True),
    "allow-forallvalues-notequals-none-refuses-omitted": (
        "allow(rcc ForAllValues NotEquals NONE)",
        {},
        False,
    ),
    "allow-foranyvalue-notequals-total-grants-omitted": (
        "allow(rcc ForAnyValue NotEquals TOTAL)",
        {},
        True,
    ),
    "allow-likeifexists-t-refuses-omitted": ("allow(rcc LikeIfExists T*)", {}, False),
    "deny-ignorecaseifexists-total-grants-omitted": (
        "deny(rcc IgnoreCaseIfExists total)",
        {},
        True,
    ),
    "deny-foranyvalue-like-n-refuses-omitted": ("deny(rcc ForAnyValue Like N*)", {}, False),
    "allow-foranyvalue-ifexists-total-refuses-omitted": (
        "allow(rcc ForAnyValue IfExists TOTAL)",
        {},
        False,
    ),
    "deny-none-refuses-none": ("deny(rcc=NONE)", NONE_, False),
    "deny-none-refuses-omitted": ("deny(rcc=NONE)", {}, False),
    "deny-none-grants-total": ("deny(rcc=NONE)", TOTAL, True),
    "deny-notequals-none-grants-omitted": ("deny(rcc NotEquals NONE)*", {}, True),
    "deny-notequals-none-refuses-total": ("deny(rcc NotEquals NONE)*", TOTAL, False),
    "deny-notequalsifexists-none-grants-omitted": ("deny(rcc NotEqualsIfExists NONE)*", {}, True),
    "deny-notequalsifexists-none-grants-none": ("deny(rcc NotEqualsIfExists NONE)*", NONE_, True),
    "deny-notequalsifexists-none-refuses-total": (
        "deny(rcc NotEqualsIfExists NONE)*",
        TOTAL,
        False,
    ),
    "deny-ignorecase-none-refuses-omitted": ("deny(rcc IgnoreCase none)*", {}, False),
    "deny-ignorecase-none-grants-total": ("deny(rcc IgnoreCase none)*", TOTAL, True),
    "deny-notequals-returnvalues-refuses-omitted": ("deny(returnvalues NotEquals NONE)*", {}, False),
    "deny-notequals-returnvalues-refuses-a-returnvalues-member": (
        "deny(returnvalues NotEquals NONE)*",
        {"ReturnValues": "NONE"},
        False,
    ),
    "null-rcc-grants-none": ("deny(null rcc)", NONE_, True),
    "null-rcc-grants-total": ("deny(null rcc)", TOTAL, True),
    "null-rcc-grants-indexes": ("deny(null rcc)", INDEXES, True),
    "null-rcc-grants-omitted": ("deny(null rcc)", {}, True),
    "null-mixed-case-rcc-grants-omitted": ("deny(null DynamoDB:returnConsumedCapacity)*", {}, True),
    "null-mixed-case-rcc-grants-total": ("deny(null DynamoDB:returnConsumedCapacity)*", TOTAL, True),
    "null-select-refuses-omitted": ("deny(null select)", {}, False),
    "null-select-refuses-a-select-member": ("deny(null select)", {"Select": "COUNT"}, False),
    "null-returnvalues-refuses-omitted": ("deny(null returnvalues)", {}, False),
    "null-returnvalues-refuses-a-returnvalues-member": (
        "deny(null returnvalues)",
        {"ReturnValues": "ALL_OLD"},
        False,
    ),
    **{
        f"null-{key.lower()}-refuses-a-search": (f"deny(null {key})", {}, False)
        for key in ("FullTableScan", "EnclosingOperation", "LeadingKeys")
    },
}


@pytest.fixture(scope="module")
def principals(principal):
    return {
        name: principal({"Version": "2012-10-17", "Statement": statements})
        for name, statements in POLICIES.items()
    }


@pytest.mark.parametrize("row", list(ROWS))
def test_search_condition_keys(principals, vector_table, row):
    policy, members, granted = ROWS[row]
    resp = _search(principals[policy], vector_table["name"], **members)
    if granted:
        assert resp.status_code == 200, f"{row}: {resp.text}"
        assert len(resp.json()["SearchResults"]) == 1, f"{row}: {resp.text}"
        return
    assert resp.status_code == 400, f"{row}: {resp.text}"
    assert _error_type(resp) == "AccessDeniedException", f"{row}: {resp.text}"
    message = _error_message(resp)
    resource = f"{vector_table['table_arn']}/index/vidx"
    assert (
        f"is not authorized to perform: dynamodb:SearchVectors on resource: {resource} "
        in message
    ), f"{row}: {message}"
    reason = EXPLICIT_DENY if policy.startswith("deny") else NO_ALLOW
    assert message.endswith(reason), f"{row}: {message}"
