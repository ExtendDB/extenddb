# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""A SearchVectors body without a required member answers the member first.

The service names the missing member before it refuses a table or index name
and before it refuses a ``ReturnConsumedCapacity`` outside its set (review of
ExtendDB/extenddb#1568, issue #1461). The message ends with
`` at line L column N``, the position of the closing brace; ``TestPosition``
checks that suffix and the other tests compare the text up to it. The
requests name a table that does not exist, so no table is needed.

A row skips when the target backend answers that it does not support
SearchVectors. The missing member answers before that check, so every row
that expects a missing member runs on every backend.
"""

from __future__ import annotations

import json
import os
import uuid

import pytest
import requests
from botocore.auth import SigV4Auth
from botocore.awsrequest import AWSRequest
from botocore.credentials import Credentials

from management_helpers import ManagementClient
from search_vectors_wire import (
    ENDPOINT_VAR,
    REGION,
    SEARCH_NOT_SUPPORTED,
    message,
    signed_post,
)

VECTOR = [{"N": "1"}, {"N": "2"}, {"N": "3"}, {"N": "4"}]
ABSENT = "edbv-1461b-absent"


def body(**changes):
    """A complete body; a member set to ``None`` is left out."""
    base = {"TableName": ABSENT, "IndexName": "vix", "SearchVector": VECTOR, "TopK": 5}
    base.update(changes)
    return {k: v for k, v in base.items() if v is not None}


def rcc_first(request: dict) -> dict:
    """The same body with ReturnConsumedCapacity written first.

    A build with serde_json/preserve_order (the MongoDB crate turns it on)
    reads members in the order written, and one without it reads them sorted.
    With this member first both read it before any other member.
    """
    first = {"ReturnConsumedCapacity": request["ReturnConsumedCapacity"]}
    first.update({k: v for k, v in request.items() if k != "ReturnConsumedCapacity"})
    return first


def search(request: dict | bytes):
    resp = signed_post("SearchVectors", request)
    if resp.status_code == 400 and message(resp) == SEARCH_NOT_SUPPORTED:
        pytest.skip("target backend does not support SearchVectors")
    return resp


def names_missing(resp, member: str) -> None:
    assert resp.status_code == 400, resp.text
    assert resp.json()["__type"].endswith("ValidationException"), resp.text
    assert message(resp).startswith(f"missing field `{member}`"), resp.text


class TestTableAndIndexNameGate:
    """Fault 1: the name gate answers after a missing member."""

    @pytest.mark.parametrize("table", ["bad name!", "a\u0000bc"])
    def test_no_topk_with_a_bad_table_name(self, table):
        names_missing(search(body(TableName=table, TopK=None)), "TopK")

    def test_no_index_name_with_a_bad_table_name(self):
        resp = search(body(TableName="bad name!", IndexName=None))
        names_missing(resp, "IndexName")

    def test_a_bad_index_name_with_no_table_name(self):
        names_missing(search(body(IndexName="bad index!", TableName=None)), "TableName")

    def test_a_bad_index_name_with_no_topk(self):
        names_missing(search(body(IndexName="bad index!", TopK=None)), "TopK")

    def test_a_malformed_table_arn_with_no_topk(self):
        arn = "arn:aws:dynamodb:us-east-1:123456789012:table"
        names_missing(search(body(TableName=arn, TopK=None)), "TopK")

    def test_control_a_bad_table_name_with_every_member_is_a_name_error(self):
        resp = search(body(TableName="bad name!"))
        assert resp.status_code == 400, resp.text
        assert resp.json()["__type"].endswith("ValidationException"), resp.text
        assert "at 'tableName'" in message(resp), resp.text


class TestReturnConsumedCapacity:
    """Fault 2: a name outside the enum answers after a missing member."""

    @pytest.mark.parametrize("value", ["BAD", "total"])
    def test_no_topk_with_a_bad_value(self, value):
        resp = search(body(TopK=None, ReturnConsumedCapacity=value))
        names_missing(resp, "TopK")

    @pytest.mark.parametrize("missing", ["SearchVector", "TableName", "IndexName"])
    def test_other_missing_members_with_a_bad_value(self, missing):
        resp = search(body(**{missing: None}, ReturnConsumedCapacity="BAD"))
        names_missing(resp, missing)

    def test_control_a_bad_value_with_every_member_is_an_enum_error(self):
        resp = search(body(ReturnConsumedCapacity="BAD"))
        assert resp.status_code == 400, resp.text
        assert resp.json()["__type"].endswith("ValidationException"), resp.text
        assert "Value 'BAD' at 'returnConsumedCapacity'" in message(resp), resp.text

    def test_control_a_value_of_the_wrong_type_still_fails_the_read(self):
        resp = search(body(TopK=None, ReturnConsumedCapacity=5))
        assert resp.status_code == 400, resp.text
        assert resp.json()["__type"].endswith("SerializationException"), resp.text

    @pytest.mark.parametrize(
        "changes,expected",
        [
            ({}, "ResourceNotFoundException"),
            ({"TopK": None}, "missing field `TopK`"),
            ({"TableName": "bad name!", "TopK": None}, "missing field `TopK`"),
            ({"TopK": 0}, "Value at 'TopK'"),
            ({"TopK": 101}, "Provided TopK value '101'"),
        ],
        ids=["alone", "no_topk", "bad_table_no_topk", "top_k_of_zero", "top_k_101"],
    )
    def test_a_null_value_is_a_left_out_value(self, changes, expected):
        # The service reads null as a left-out member (measured in the
        # review of #1842: 8 of 8 shapes).
        request = body(**changes)
        request["ReturnConsumedCapacity"] = None
        resp = search(request)
        assert resp.status_code == 400, resp.text
        assert "SerializationException" not in resp.text, resp.text
        assert expected in resp.text, resp.text

    def test_control_a_left_out_value_is_not_a_fault(self):
        resp = search(body())
        assert "SerializationException" not in resp.text, resp.text
        assert "invalid type" not in resp.text, resp.text

    @pytest.mark.parametrize("first", [True, False])
    def test_control_a_bad_value_with_a_wrong_typed_top_k_answers_the_type(self, first):
        # The service answers the wrong-typed member, written first or last
        # (measured in the review of #1842).
        request = body(TopK="x", ReturnConsumedCapacity="BAD")
        resp = search(rcc_first(request) if first else request)
        assert resp.status_code == 400, resp.text
        assert resp.json()["__type"].endswith("SerializationException"), resp.text
        # The service names i32 and ExtendDB i64; that difference is #1690.
        assert 'invalid type: string "x", expected i' in message(resp), resp.text

    def test_control_a_bad_value_with_a_wrong_typed_table_name_answers_the_type(self):
        resp = search(body(TableName=5, ReturnConsumedCapacity="BAD"))
        assert resp.status_code == 400, resp.text
        assert resp.json()["__type"].endswith("SerializationException"), resp.text
        text = "invalid type: integer `5`, expected a string"
        assert text in message(resp), resp.text

    def test_control_a_bad_value_with_a_top_k_of_zero_answers_the_constraint(self):
        resp = search(body(TopK=0, ReturnConsumedCapacity="BAD"))
        assert resp.status_code == 400, resp.text
        assert resp.json()["__type"].endswith("ValidationException"), resp.text
        assert "Value at 'TopK'" in message(resp), resp.text
        assert "returnConsumedCapacity" not in message(resp), resp.text

    def test_a_bad_table_name_and_a_bad_value_with_no_topk(self):
        # All three faults at once: the missing member answers first.
        request = body(TableName="bad name!", TopK=None, ReturnConsumedCapacity="BAD")
        resp = search(request)
        names_missing(resp, "TopK")


T = '"TableName": "missing"'
I = '"IndexName": "vix"'
V = '"SearchVector": [{"N": "1"}, {"N": "1"}, {"N": "1"}, {"N": "1"}]'
K = '"TopK": 5'


class TestPosition:
    """The text ends with the line and byte column of the closing brace.

    Each row is the service's answer to the same bytes, measured on
    2026-12-24 in us-east-1, twice each.
    """

    @pytest.mark.parametrize(
        "text,expected",
        [
            ("{" + f"{T}, {I}, {V}" + "}", "missing field `TopK` at line 1 column 110"),
            ("{\n  " + f"{T},\n  {I},\n  {V}" + "\n}", "missing field `TopK` at line 5 column 1"),
            ("{\r\n  " + f"{T},\r\n  {I}" + "\r\n}", "missing field `SearchVector` at line 4 column 1"),
            ("{\t" + f"{T},\t{I},\t{V}" + "\t}", "missing field `TopK` at line 1 column 112"),
            ("  \n {" + f"{T}, {I}, {V}" + "}  \n", "missing field `TopK` at line 2 column 111"),
            ("{" + f"{T}, {V}, {K}" + "     }", "missing field `IndexName` at line 1 column 106"),
            ("{" + f'{T}, "IndexName": "v\u00e9\u00e9\u00e9\u4e2d", {V}' + "}", "missing field `TopK` at line 1 column 117"),
            ("{" + f"{T},\n{I}, {V}" + "}", "missing field `TopK` at line 2 column 85"),
            ("{" + f'{I}, {V}, {K}, "Foo": ' + '{"a": [1, 2]}' + "}", "missing field `TableName` at line 1 column 119"),
            ("{}", "missing field `IndexName` at line 1 column 2"),
            ("{\n}", "missing field `IndexName` at line 2 column 1"),
        ],
        ids=["one_line", "pretty", "crlf", "tabs", "outer_space", "space_before_brace", "multibyte", "second_line", "extra_member", "empty", "empty_two_lines"],
    )
    def test_the_answer_names_the_position(self, text, expected):
        resp = search(text.encode("utf-8"))
        assert resp.status_code == 400, resp.text
        assert resp.json()["__type"].endswith("ValidationException"), resp.text
        assert message(resp) == expected, resp.text


BAD_ELEMENT = [{"N": "abc"}, {"N": "1"}, {"N": "1"}, {"N": "1"}]
S_ELEMENT = [{"S": "x"}, {"N": "1"}, {"N": "1"}, {"N": "1"}]

UNUSED_VALUES = "Value provided in ExpressionAttributeValues unused in expressions"

# Faults the service checks after the ReturnConsumedCapacity enum error
# (measured in the review of #1842): each answers only when the enum is valid.
LATER_FAULTS = {
    "top_k_101": ({"TopK": 101}, "Provided TopK value '101'"),
    "n_not_a_number": ({"SearchVector": BAD_ELEMENT}, "Search vector contains invalid"),
    "s_element": ({"SearchVector": S_ELEMENT}, "Search vector contains invalid"),
    "bad_condition": ({"SearchConditionExpression": "a = = b"}, None),
    "unused_value": (
        {"SearchConditionExpression": "a = :v", "ExpressionAttributeValues": {":v": {"S": "x"}, ":w": {"S": "y"}}},
        UNUSED_VALUES,
    ),
    "unused_name": (
        {"SearchConditionExpression": "a = :v", "ExpressionAttributeValues": {":v": {"S": "x"}}, "ExpressionAttributeNames": {"#u": "u"}},
        "#u",
    ),
    "undefined_name": (
        {"SearchConditionExpression": "#n = :v", "ExpressionAttributeValues": {":v": {"S": "x"}}},
        "#n",
    ),
    "bad_projection": ({"ProjectionExpression": "a,,b"}, None),
}


class TestFaultsAfterTheEnum:
    """The enum error answers before these faults, written first or last."""

    @pytest.mark.parametrize("name", list(LATER_FAULTS))
    def test_control_the_fault_alone_answers_itself(self, name):
        changes, text = LATER_FAULTS[name]
        resp = search(body(**changes))
        assert resp.status_code == 400, resp.text
        assert resp.json()["__type"].endswith("ValidationException"), resp.text
        assert "returnConsumedCapacity" not in message(resp), resp.text
        assert "ResourceNotFound" not in resp.text, resp.text
        if text:
            assert text in message(resp), resp.text
        if name == "unused_value":
            # The extended grammar names the unused key; the equality-only
            # grammar answers the same message without it.
            assert message(resp) in (UNUSED_VALUES, f"{UNUSED_VALUES}: keys: {{:w}}"), resp.text

    @pytest.mark.parametrize("first", [True, False])
    @pytest.mark.parametrize("value", ["BAD", "total"])
    @pytest.mark.parametrize("name", list(LATER_FAULTS))
    def test_a_bad_value_beside_the_fault_answers_the_enum(self, name, value, first):
        changes, _ = LATER_FAULTS[name]
        request = body(**changes, ReturnConsumedCapacity=value)
        resp = search(rcc_first(request) if first else request)
        assert resp.status_code == 400, resp.text
        assert resp.json()["__type"].endswith("ValidationException"), resp.text
        assert f"Value '{value}' at 'returnConsumedCapacity'" in message(resp), resp.text

    @pytest.mark.parametrize(
        "changes",
        [{"IndexName": "ab"}, {"SearchVector": []}, {"TopK": -1}],
        ids=["short_index_name", "empty_vector", "top_k_below_1"],
    )
    def test_faults_before_the_enum_still_answer_first(self, changes):
        resp = search(body(**changes, ReturnConsumedCapacity="BAD"))
        assert resp.status_code == 400, resp.text
        assert "returnConsumedCapacity" not in message(resp), resp.text


class TestPrincipalWithNoPolicy:
    """The missing member answers before the policy decision as well.

    A user with no policy is refused every operation at authorization, so
    this row fails if the name gate or the check ran after that decision.
    """

    def test_no_topk_with_a_bad_table_name_and_no_policy(self):
        admin_user = os.environ.get("EXTENDDB_ADMIN_USER", "").strip()
        admin_pass = os.environ.get("EXTENDDB_ADMIN_PASSWORD", "").strip()
        if not (ENDPOINT_VAR and admin_user and admin_pass):
            pytest.skip("needs an ExtendDB endpoint and admin credentials")
        mgmt = ManagementClient(ENDPOINT_VAR, admin_user, admin_pass)
        account = f"{uuid.uuid4().int % 10**12:012d}"
        assert mgmt.create_account(account, f"mm1461-{account}").status_code == 201
        try:
            user = f"u{uuid.uuid4().hex[:10]}"
            assert mgmt.create_user(account, user, "TestPass123!").status_code == 201
            resp = mgmt.create_access_key(account, user)
            assert resp.status_code == 201, resp.text
            keys = resp.json()
            data = json.dumps(body(TableName="bad name!", TopK=None)).encode("utf-8")
            req = AWSRequest(
                method="POST",
                url=ENDPOINT_VAR,
                data=data,
                headers={
                    "X-Amz-Target": "DynamoDB_20120810.SearchVectors",
                    "Content-Type": "application/x-amz-json-1.0",
                },
            )
            creds = Credentials(keys["access_key_id"], keys["secret_access_key"])
            SigV4Auth(creds, "dynamodb", REGION).add_auth(req)
            resp = requests.post(
                ENDPOINT_VAR,
                data=data,
                headers=dict(req.headers),
                verify=not ENDPOINT_VAR.startswith("https://"),
                timeout=30,
            )
            if resp.status_code == 400 and message(resp) == SEARCH_NOT_SUPPORTED:
                pytest.skip("target backend does not support SearchVectors")
            names_missing(resp, "TopK")
        finally:
            mgmt.delete_account(account)
