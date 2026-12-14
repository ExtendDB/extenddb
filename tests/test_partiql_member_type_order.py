# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""The JSON type of an ExecuteStatement's Limit and NextToken, checked with the
Parameters in the order the request writes them (#1202).

Measured in us-east-1 on 2026-11-20: the service answers the first member of
the wrong type in the written order, and refuses a number NextToken. The
Parameters texts of the rows where Parameters is the later member belong to
#884 and are not asserted here.
"""

from __future__ import annotations

import json
import uuid

import pytest
from botocore.exceptions import ClientError

MISSING_TABLE = f"extenddb-test-{uuid.uuid4().hex[:12]}"
STATEMENT = f'SELECT * FROM "{MISSING_TABLE}"'


def _refusal(client, members: str):
    """The Code and Message of an ExecuteStatement whose JSON is the written
    `members` after a valid Statement."""
    payload = ('{"Statement": %s, %s}' % (json.dumps(STATEMENT), members)).encode()

    def swap(params, **_kwargs):
        params["body"] = payload

    event = "before-call.dynamodb.ExecuteStatement"
    client.meta.events.register(event, swap, unique_id="partiql-member-order")
    try:
        with pytest.raises(ClientError) as excinfo:
            client.execute_statement(Statement="x")
    finally:
        client.meta.events.unregister(event, unique_id="partiql-member-order")
    error = excinfo.value.response["Error"]
    return error["Code"], error["Message"]


@pytest.mark.parametrize(
    "members, message",
    [
        ('"Limit": "2", "Parameters": [1]', "STRING_VALUE cannot be converted to Integer"),
        (
            '"Limit": true, "Parameters": [{"S": 1}]',
            "TRUE_VALUE cannot be converted to Integer",
        ),
        (
            '"NextToken": 5, "Limit": "2"',
            "NUMBER_VALUE cannot be converted to String",
        ),
        ('"Limit": "2", "NextToken": 5', "STRING_VALUE cannot be converted to Integer"),
        ('"NextToken": 5', "NUMBER_VALUE cannot be converted to String"),
    ],
)
def test_the_first_member_of_the_wrong_type_is_answered(
    dynamodb_client_no_validation, members, message
):
    code, got = _refusal(dynamodb_client_no_validation, members)
    assert (code, got) == ("SerializationException", message)
