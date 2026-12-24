# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""The JSON type of an ExecuteStatement's members, checked in the order the
request writes them (#1202).

Measured in us-east-1 on 2026-11-20 (Limit with Parameters) and 2026-12-14
(every JSON type of NextToken, and Parameters): the service answers the first
member of the wrong type in the written order. On 2026-12-17 a reviewer
measured Statement and ReturnValuesOnConditionCheckFailure as 5, Statement as
{}, ReturnConsumedCapacity as true, and ConsistentRead as "x", 5, 1.5, 1e20,
-0.0, 1. and [], each ahead of a bad NextToken. A ConsistentRead string the
service reads as a boolean ("true", "no", "1", in any case) runs the
statement; the rows here see only that it ran, and the engine test
`a_consistent_read_string_reaches_the_read_as_its_boolean` pins which way
it is read. The rows for those members with any other value, and the
`-0` and big-integer rows for ConsistentRead, ReturnConsumedCapacity and
ReturnValuesOnConditionCheckFailure, take NextToken's texts by analogy and
are not measured: a service that answers differently makes them fail. The
Parameters element texts of the rows where Parameters is a list and the later
member belong to #884 and are not asserted here.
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
    `members` after a valid Statement, or the whole body when `members` starts
    with `{`."""
    if members.startswith("{"):
        payload = members.encode()
    else:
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
        ('"NextToken": true', "TRUE_VALUE cannot be converted to String"),
        ('"NextToken": false', "FALSE_VALUE cannot be converted to String"),
        ('"NextToken": true, "Limit": "2"', "TRUE_VALUE cannot be converted to String"),
        ('"NextToken": {}', "Start of structure or map found where not expected"),
        ('"NextToken": {"a": 1}', "Start of structure or map found where not expected"),
        ('"NextToken": []', ""),
        ('"NextToken": ["a"]', ""),
        ('"NextToken": 5.0', "DECIMAL_VALUE cannot be converted to String"),
        ('"NextToken": 5.5', "DECIMAL_VALUE cannot be converted to String"),
        ('"NextToken": -5.5', "DECIMAL_VALUE cannot be converted to String"),
        ('"NextToken": 5e0', "DECIMAL_VALUE cannot be converted to String"),
        ('"NextToken": 1e5', "DECIMAL_VALUE cannot be converted to String"),
        ('"NextToken": 1E2', "DECIMAL_VALUE cannot be converted to String"),
        ('"NextToken": 1e-5', "DECIMAL_VALUE cannot be converted to String"),
        ('"NextToken": -0', "NUMBER_VALUE cannot be converted to String"),
        ('"NextToken": -0.0', "DECIMAL_VALUE cannot be converted to String"),
        ('"NextToken": -0e0', "DECIMAL_VALUE cannot be converted to String"),
        ('"NextToken": -1e19', "DECIMAL_VALUE cannot be converted to String"),
        ('"NextToken": -1.5e19', "DECIMAL_VALUE cannot be converted to String"),
        ('"NextToken": 2e19', "DECIMAL_VALUE cannot be converted to String"),
        ('"NextToken": 18446744073709551616.5', "DECIMAL_VALUE cannot be converted to String"),
        ('"NextToken": 1e20', "DECIMAL_VALUE cannot be converted to String"),
        ('"NextToken": 18446744073709551616', "NUMBER_VALUE cannot be converted to String"),
        ('"NextToken": -9223372036854775809', "NUMBER_VALUE cannot be converted to String"),
        ('"NextToken": 100000000000000000000', "NUMBER_VALUE cannot be converted to String"),
        ('"Parameters": "x"', "Unexpected field type"),
        ('"Parameters": 5', "Unexpected field type"),
        ('"Parameters": true', "Unexpected field type"),
        ('"Parameters": {}', "Start of structure or map found where not expected"),
        ('"Parameters": "x", "Limit": "2"', "Unexpected field type"),
        ('"Parameters": {}, "Limit": "2"', "Start of structure or map found where not expected"),
        ('"Parameters": "x", "NextToken": 5', "Unexpected field type"),
        # A member written ahead of a bad NextToken is answered first (2026-12-17).
        ('{"Statement": 5, "NextToken": true}', "NUMBER_VALUE cannot be converted to String"),
        ('{"Statement": {}, "NextToken": true}', "Start of structure or map found where not expected"),
        ('{"Statement": [], "NextToken": true}', ""),
        ('{"Statement": 5.5, "NextToken": true}', "DECIMAL_VALUE cannot be converted to String"),
        ('{"ReturnConsumedCapacity": true, "NextToken": 5}', "TRUE_VALUE cannot be converted to String"),
        ('{"ReturnConsumedCapacity": 5, "NextToken": true}', "NUMBER_VALUE cannot be converted to String"),
        (
            '{"ReturnValuesOnConditionCheckFailure": 5, "NextToken": true}',
            "NUMBER_VALUE cannot be converted to String",
        ),
        ('{"Statement": -0, "NextToken": true}', "NUMBER_VALUE cannot be converted to String"),
        # By analogy with NextToken (not measured on these members).
        ('{"ReturnConsumedCapacity": -0, "NextToken": true}', "NUMBER_VALUE cannot be converted to String"),
        (
            '{"ReturnConsumedCapacity": 100000000000000000000, "NextToken": true}',
            "NUMBER_VALUE cannot be converted to String",
        ),
        (
            '{"ReturnValuesOnConditionCheckFailure": -0, "NextToken": true}',
            "NUMBER_VALUE cannot be converted to String",
        ),
        (
            '{"ReturnValuesOnConditionCheckFailure": 100000000000000000000, "NextToken": true}',
            "NUMBER_VALUE cannot be converted to String",
        ),
        ('{"ConsistentRead": -0, "NextToken": true}', "NUMBER_VALUE cannot be converted to Boolean"),
        (
            '{"ConsistentRead": 100000000000000000000, "NextToken": true}',
            "NUMBER_VALUE cannot be converted to Boolean",
        ),
        ('{"ConsistentRead": 5, "NextToken": true}', "NUMBER_VALUE cannot be converted to Boolean"),
        (
            '{"ConsistentRead": {}, "NextToken": 5}',
            "Start of structure or map found where not expected",
        ),
        ('{"ConsistentRead": "x", "NextToken": 5}', "Unexpected token received from parser"),
        ('{"ConsistentRead": "", "NextToken": 5}', "Unexpected token received from parser"),
        ('{"ConsistentRead": " true", "NextToken": 5}', "Unexpected token received from parser"),
        ('{"ConsistentRead": "null", "NextToken": 5}', "Unexpected token received from parser"),
        ('{"ConsistentRead": 1.5, "NextToken": true}', "DECIMAL_VALUE cannot be converted to Boolean"),
        ('{"ConsistentRead": 1e20, "NextToken": true}', "DECIMAL_VALUE cannot be converted to Boolean"),
        ('{"ConsistentRead": -0.0, "NextToken": true}', "DECIMAL_VALUE cannot be converted to Boolean"),
        ('{"ConsistentRead": [], "NextToken": true}', ""),
        # A string of digits ending in "." is a decimal token, though the body
        # only parses once the "." is dropped.
        ('"NextToken": 1.', "DECIMAL_VALUE cannot be converted to String"),
        ('{"ConsistentRead": 1., "NextToken": true}', "DECIMAL_VALUE cannot be converted to Boolean"),
        # By analogy with NextToken (not measured on these members).
        ('{"Statement": 1., "NextToken": true}', "DECIMAL_VALUE cannot be converted to String"),
        # A null or a boolean ConsistentRead, and a string the service reads as
        # a boolean, are no fault: the later bad NextToken is answered.
        ('{"ConsistentRead": null, "NextToken": 5}', "NUMBER_VALUE cannot be converted to String"),
        ('{"ConsistentRead": "tRuE", "NextToken": 5}', "NUMBER_VALUE cannot be converted to String"),
    ],
)
def test_the_first_member_of_the_wrong_type_is_answered(
    dynamodb_client_no_validation, members, message
):
    code, got = _refusal(dynamodb_client_no_validation, members)
    assert (code, got) == ("SerializationException", message)


@pytest.mark.parametrize(
    "value",
    ['true', 'false', '"true"', '"false"', '"TRUE"', '"True"', '"FALSE"', '"1"', '"0"',
     '"yes"', '"tRuE"', 'null'],
)
def test_a_consistent_read_the_service_reads_as_a_boolean_runs_the_statement(
    dynamodb_client_no_validation, value
):
    """The statement runs, so the missing table is what is answered (#1202,
    measured 2026-12-17: `"true"` and `"yes"` run on the service, as on main)."""
    code, _ = _refusal(dynamodb_client_no_validation, f'"ConsistentRead": {value}')
    assert code == "ResourceNotFoundException"
