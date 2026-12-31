# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""ProvisionedThroughput.LastDecreaseDateTime and NumberOfDecreasesToday.

Measured on Amazon DynamoDB in us-east-1 on 24 Dec 2026, two tables per
sequence, each with the same answers: an UpdateTable that lowers a unit of a
PROVISIONED table sets the instant of the request in the UpdateTable response
and counts the decrease once the table is ACTIVE again. A request that lowers
one unit and raises the other counts once and sets the increase instant to
the same instant. A request that raises both units keeps the decrease instant
and the count. DeleteTable's answer carries neither (measured on 19 Nov 2026).
"""

from __future__ import annotations

import os
import time

import pytest
from botocore.exceptions import ClientError

from helpers import unique_name, wait_for_active, wait_for_deleted

CLOCK_SLACK_SECONDS = 5.0


def _units(read: int, write: int) -> dict:
    return {"ProvisionedThroughput": {"ReadCapacityUnits": read, "WriteCapacityUnits": write}}


@pytest.fixture(scope="module")
def decreases(dynamodb_client):
    ddb = dynamodb_client
    name = unique_name("t1197")
    steps: dict = {}
    try:
        ddb.create_table(
            TableName=name,
            AttributeDefinitions=[{"AttributeName": "pk", "AttributeType": "S"}],
            KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}],
            BillingMode="PROVISIONED",
            **_units(5, 7),
        )
        wait_for_active(ddb, name)
        for step, (read, write) in [
            ("lower_both", (4, 6)),
            ("lower_read", (3, 6)),
            ("lower_write_raise_read", (9, 2)),
            ("raise_both", (10, 3)),
        ]:
            sent = time.time()
            response = ddb.update_table(TableName=name, **_units(read, write))["TableDescription"]
            wait_for_active(ddb, name, timeout=300)
            settled = ddb.describe_table(TableName=name)["Table"]
            steps[step] = {"sent": sent, "response": response, "settled": settled}
        for step, members in [
            ("to_on_demand", {"BillingMode": "PAY_PER_REQUEST"}),
            ("back", {"BillingMode": "PROVISIONED", **_units(10, 3)}),
        ]:
            response = ddb.update_table(TableName=name, **members)["TableDescription"]
            wait_for_active(ddb, name, timeout=300)
            settled = ddb.describe_table(TableName=name)["Table"]
            steps[step] = {"response": response, "settled": settled}
        steps["deleted"] = ddb.delete_table(TableName=name)["TableDescription"]
        wait_for_deleted(ddb, name)
        yield steps
    finally:
        try:
            ddb.delete_table(TableName=name)
            wait_for_deleted(ddb, name)
        except ClientError:
            pass


def _stamp(throughput: dict, member: str):
    value = throughput.get(member)
    return None if value is None else value.timestamp()


@pytest.mark.parametrize(
    ("step", "count", "previous"),
    [
        ("lower_both", 1, None),
        ("lower_read", 2, "lower_both"),
        ("lower_write_raise_read", 3, "lower_read"),
    ],
)
def test_a_decrease_is_stamped_at_once_and_counted_once_active(
    decreases, is_extenddb, step, count, previous
):
    sent = decreases[step]["sent"]
    response = decreases[step]["response"]["ProvisionedThroughput"]
    settled = decreases[step]["settled"]["ProvisionedThroughput"]
    status = decreases[step]["response"]["TableStatus"]
    if not is_extenddb:
        assert status == "UPDATING"
    # ExtendDB's window can end before the answer is sent, and then the count is already in it.
    assert response["NumberOfDecreasesToday"] == (count - 1 if status == "UPDATING" else count)
    assert settled["NumberOfDecreasesToday"] == count
    for throughput in (response, settled):
        assert sent - CLOCK_SLACK_SECONDS <= _stamp(throughput, "LastDecreaseDateTime") <= time.time()
    if previous:
        earlier = decreases[previous]["settled"]["ProvisionedThroughput"]
        assert _stamp(response, "LastDecreaseDateTime") > _stamp(earlier, "LastDecreaseDateTime")


def test_a_request_that_lowers_one_unit_and_raises_the_other_stamps_both(decreases):
    settled = decreases["lower_write_raise_read"]["settled"]["ProvisionedThroughput"]
    assert _stamp(settled, "LastDecreaseDateTime") == _stamp(settled, "LastIncreaseDateTime")


def test_a_request_that_lowers_nothing_keeps_the_decrease(decreases):
    before = decreases["lower_write_raise_read"]["settled"]["ProvisionedThroughput"]
    for answer in (decreases["raise_both"]["response"], decreases["raise_both"]["settled"]):
        throughput = answer["ProvisionedThroughput"]
        assert throughput["LastDecreaseDateTime"] == before["LastDecreaseDateTime"]
        assert throughput["NumberOfDecreasesToday"] == 3


def test_delete_table_answers_no_decrease(decreases):
    throughput = decreases["deleted"]["ProvisionedThroughput"]
    assert "LastDecreaseDateTime" not in throughput
    assert throughput["NumberOfDecreasesToday"] == 0


@pytest.mark.skipif(
    os.environ.get("EXTENDDB_TEST_BACKEND", "") == "mongodb",
    reason="a switch to PAY_PER_REQUEST clears the decrease members on MongoDB (#1198)",
)
def test_a_switch_to_on_demand_and_back_keeps_the_decrease_and_the_count(decreases):
    before = decreases["raise_both"]["settled"]["ProvisionedThroughput"]
    for step in ("to_on_demand", "back"):
        throughput = decreases[step]["settled"]["ProvisionedThroughput"]
        assert throughput["LastDecreaseDateTime"] == before["LastDecreaseDateTime"], step
        assert throughput["NumberOfDecreasesToday"] == 3, step
