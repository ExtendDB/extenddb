# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""A SearchVectors body without a required member answers the member first.

The service names the missing member before it refuses a table or index name
and before it refuses a ``ReturnConsumedCapacity`` outside its set (review of
ExtendDB/extenddb#1568, issue #1461). The service ends the message with
`` at line L column N``; ExtendDB does not, so these tests compare the text
up to that suffix. The requests name a table that does not exist, so no table
is needed.

The module skips when the target backend does not support SearchVectors.
"""

from __future__ import annotations

import pytest

from search_vectors_wire import SEARCH_NOT_SUPPORTED, message, signed_post

VECTOR = [{"N": "1"}, {"N": "2"}, {"N": "3"}, {"N": "4"}]
ABSENT = "edbv-1461b-absent"


def body(**changes):
    """A complete body; a member set to ``None`` is left out."""
    base = {"TableName": ABSENT, "IndexName": "vix", "SearchVector": VECTOR, "TopK": 5}
    base.update(changes)
    return {k: v for k, v in base.items() if v is not None}


def search(request: dict):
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
        names_missing(search(body(IndexName="x", TableName=None)), "TableName")

    def test_a_bad_index_name_with_no_topk(self):
        names_missing(search(body(IndexName="x", TopK=None)), "TopK")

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
