# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""CreateTable and UpdateTable requests with more than one member constraint fault.

DynamoDB answers a member of the wrong JSON type first, then a table name of a
bad length, then a missing TableName, and then lists every member constraint
fault of the body in one message (measured in us-east-1 on 2026-12-24, each
request twice with the same answer). The rows are shared with the engine's
unit test. A SerializationException row checks the type alone (#1012). Every
request is refused, so no table is created.
"""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from raw_signed_request import client_post

ROWS = json.loads(
    (Path(__file__).resolve().parents[1] / "crates/engine/testdata/table-member-faults.json").read_text()
)


@pytest.mark.parametrize("row", ROWS, ids=[row["row"] for row in ROWS])
def test_member_constraint_faults(dynamodb_client_no_validation, row):
    status, answer = client_post(dynamodb_client_no_validation, row["operation"], row["body"])
    assert status == 400, answer
    assert answer["__type"].split("#")[-1] == row["type"], answer
    if row["message"] is not None:
        assert (answer.get("message") or answer.get("Message")) == row["message"]
