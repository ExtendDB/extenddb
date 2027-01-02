# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""Tests for TableClass, SSESpecification, and OnDemandThroughput round-tripping."""

from __future__ import annotations

import time

import pytest
from conftest import _is_real_dynamodb, wait_for_active

SSE_KMS = {"Enabled": True, "SSEType": "KMS"}


def _settled_sse(client, table_name: str, timeout: float = 300.0) -> dict | None:
    """The table's SSEDescription once its Status is no longer UPDATING."""
    deadline = time.monotonic() + timeout
    while True:
        sse = client.describe_table(TableName=table_name)["Table"].get("SSEDescription")
        if sse is None or sse["Status"] != "UPDATING" or time.monotonic() > deadline:
            return sse
        time.sleep(2)


# One UpdateTable per row, in order, on a new on-demand table: a member the
# request leaves out keeps its ceiling. The expected value is the
# OnDemandThroughput of the response, whose TableStatus is ACTIVE.
# DescribeTable reports it without the members at -1 once it settles.
# Measured in us-east-1 on 13 and 14 Nov and 15 Dec 2026.
ON_DEMAND_UPDATES = [
    ({"MaxReadRequestUnits": 100}, {"MaxReadRequestUnits": 100}),
    ({"MaxWriteRequestUnits": 7}, {"MaxReadRequestUnits": 100, "MaxWriteRequestUnits": 7}),
    (
        {"MaxReadRequestUnits": 5, "MaxWriteRequestUnits": 9},
        {"MaxReadRequestUnits": 5, "MaxWriteRequestUnits": 9},
    ),
    ({"MaxReadRequestUnits": -1}, {"MaxReadRequestUnits": -1, "MaxWriteRequestUnits": 9}),
    ({"MaxReadRequestUnits": 1}, {"MaxReadRequestUnits": 1, "MaxWriteRequestUnits": 9}),
    (
        {"MaxReadRequestUnits": -1, "MaxWriteRequestUnits": -1},
        {"MaxReadRequestUnits": -1, "MaxWriteRequestUnits": -1},
    ),
    ({"MaxWriteRequestUnits": 40}, {"MaxWriteRequestUnits": 40}),
    (
        {"MaxReadRequestUnits": 5, "MaxWriteRequestUnits": -1},
        {"MaxReadRequestUnits": 5, "MaxWriteRequestUnits": -1},
    ),
    ({"MaxReadRequestUnits": 6}, {"MaxReadRequestUnits": 6}),
]

# A table loses its on-demand ceilings when it goes PROVISIONED, and a switch
# back to PAY_PER_REQUEST does not bring them back. Each case runs on its own
# table, because the service limits how often a table switches its billing
# mode. The expected value is the OnDemandThroughput of the DescribeTable once
# the table has settled after the request. Measured in us-east-1 on 15 Dec 2026.
CEILINGS = {"MaxReadRequestUnits": 100, "MaxWriteRequestUnits": 7}
TO_PROVISIONED = {
    "BillingMode": "PROVISIONED",
    "ProvisionedThroughput": {"ReadCapacityUnits": 1, "WriteCapacityUnits": 1},
}
BILLING_SWITCHES = {
    "back-with-one-member": [
        ({"OnDemandThroughput": CEILINGS}, CEILINGS),
        (TO_PROVISIONED, None),
        (
            {"BillingMode": "PAY_PER_REQUEST", "OnDemandThroughput": {"MaxWriteRequestUnits": 3}},
            {"MaxWriteRequestUnits": 3},
        ),
    ],
    "back-then-one-member": [
        ({"OnDemandThroughput": CEILINGS}, CEILINGS),
        (TO_PROVISIONED, None),
        ({"BillingMode": "PAY_PER_REQUEST"}, None),
        ({"OnDemandThroughput": {"MaxWriteRequestUnits": 3}}, {"MaxWriteRequestUnits": 3}),
    ],
}


def _settled_table(client, name: str, mode: str) -> dict:
    """The table once three DescribeTable reads in a row show it ACTIVE with
    billing mode `mode`. Right after a billing switch the service can still
    describe the table as it was before the switch."""
    interval = 10 if _is_real_dynamodb() else 0.05
    deadline = time.monotonic() + 600
    good = 0
    while time.monotonic() < deadline:
        table = client.describe_table(TableName=name)["Table"]
        billing = table.get("BillingModeSummary", {}).get("BillingMode", "PROVISIONED")
        good = good + 1 if (table["TableStatus"], billing) == ("ACTIVE", mode) else 0
        if good == 3:
            return table
        time.sleep(interval)
    raise TimeoutError(f"{name} did not settle as ACTIVE {mode}")


def _settled_ceilings(client, name: str) -> tuple:
    """TableStatus and OnDemandThroughput of DescribeTable once it reports no
    -1. The service reports a -1 that the request sets for up to 6 s after
    the UpdateTable (measured 2026-12-15). A local server never reports it."""
    deadline = time.monotonic() + (20 if _is_real_dynamodb() else 0)
    while True:
        table = client.describe_table(TableName=name)["Table"]
        ceilings = table.get("OnDemandThroughput")
        if -1 not in (ceilings or {}).values() or time.monotonic() >= deadline:
            return table["TableStatus"], ceilings
        time.sleep(1)


class TestTableClass:
    """TableClass field round-trips through CreateTable and UpdateTable."""

    def test_table_class_infrequent_access(self, create_and_cleanup_table, dynamodb_client):
        result = create_and_cleanup_table(
            TableClass="STANDARD_INFREQUENT_ACCESS",
        )
        desc = dynamodb_client.describe_table(
            TableName=result["TableDescription"]["TableName"]
        )
        assert desc["Table"]["TableClassSummary"]["TableClass"] == "STANDARD_INFREQUENT_ACCESS"

    def test_table_class_default_standard(self, create_and_cleanup_table, dynamodb_client):
        result = create_and_cleanup_table()
        desc = dynamodb_client.describe_table(
            TableName=result["TableDescription"]["TableName"]
        )
        # STANDARD may be omitted entirely or reported explicitly
        tc = desc["Table"].get("TableClassSummary", {}).get("TableClass", "STANDARD")
        assert tc == "STANDARD"

    def test_update_table_class(self, create_and_cleanup_table, dynamodb_client):
        result = create_and_cleanup_table()
        table_name = result["TableDescription"]["TableName"]
        dynamodb_client.update_table(
            TableName=table_name,
            TableClass="STANDARD_INFREQUENT_ACCESS",
        )
        wait_for_active(dynamodb_client, table_name)
        desc = dynamodb_client.describe_table(TableName=table_name)
        assert desc["Table"]["TableClassSummary"]["TableClass"] == "STANDARD_INFREQUENT_ACCESS"


class TestSSESpecification:
    """SSESpecification round-trips as SSEDescription in DescribeTable."""

    def test_sse_enabled_round_trips(self, create_and_cleanup_table, dynamodb_client):
        result = create_and_cleanup_table(
            SSESpecification={"Enabled": True},
        )
        desc = dynamodb_client.describe_table(
            TableName=result["TableDescription"]["TableName"]
        )
        sse = desc["Table"]["SSEDescription"]
        assert sse["Status"] == "ENABLED"
        assert sse["SSEType"] == "KMS"
        assert "arn:aws:kms:" in sse["KMSMasterKeyArn"]

    @pytest.mark.parametrize(
        ("created", "spec", "enabled"),
        [
            pytest.param(None, {"Enabled": True}, True, id="enabled"),
            pytest.param(None, {"SSEType": "KMS"}, True, id="kms-without-enabled"),
            pytest.param(SSE_KMS, SSE_KMS, True, id="kms-again"),
            pytest.param(SSE_KMS, {"Enabled": False}, False, id="disabled"),
            pytest.param(SSE_KMS, {}, False, id="kms-empty"),
            # ExtendDB's answer, not a service measurement: it reads the null
            # as absent, as for {}. DynamoDB's answer needs a table with KMS,
            # and none was created to measure it.
            pytest.param(SSE_KMS, {"Enabled": None}, False, id="kms-enabled-null",
                         marks=pytest.mark.skipif(_is_real_dynamodb(),
                                                  reason="extenddb_only: not measured")),
        ],
    )
    def test_update_table_records_sse(
        self, create_and_cleanup_table, dynamodb_client, dynamodb_client_no_validation,
        created, spec, enabled
    ):
        """Measured on 18 Nov 2026: DynamoDB accepts each request and reports
        UPDATING, then the new settings within a minute."""
        extra = {"SSESpecification": created} if created else {}
        table_name = create_and_cleanup_table(**extra)["TableDescription"]["TableName"]
        # The SDK refuses a null Enabled before it sends the request.
        dynamodb_client_no_validation.update_table(TableName=table_name, SSESpecification=spec)
        sse = _settled_sse(dynamodb_client, table_name)
        if enabled:
            assert sse["Status"] == "ENABLED", sse
            assert sse["SSEType"] == "KMS"
            assert sse["KMSMasterKeyArn"].startswith("arn:aws:kms:")
        else:
            assert sse is None


class TestOnDemandThroughput:
    """OnDemandThroughput round-trips through CreateTable and UpdateTable."""

    def test_on_demand_throughput_create(self, create_and_cleanup_table, dynamodb_client):
        result = create_and_cleanup_table(
            OnDemandThroughput={
                "MaxReadRequestUnits": 10,
                "MaxWriteRequestUnits": 5,
            },
        )
        desc = dynamodb_client.describe_table(
            TableName=result["TableDescription"]["TableName"]
        )
        odt = desc["Table"]["OnDemandThroughput"]
        assert odt["MaxReadRequestUnits"] == 10
        assert odt["MaxWriteRequestUnits"] == 5

    def test_update_on_demand_throughput(self, create_and_cleanup_table, dynamodb_client):
        result = create_and_cleanup_table(
            OnDemandThroughput={
                "MaxReadRequestUnits": 10,
                "MaxWriteRequestUnits": 5,
            },
        )
        table_name = result["TableDescription"]["TableName"]
        dynamodb_client.update_table(
            TableName=table_name,
            OnDemandThroughput={
                "MaxReadRequestUnits": 20,
                "MaxWriteRequestUnits": 15,
            },
        )
        wait_for_active(dynamodb_client, table_name)
        desc = dynamodb_client.describe_table(TableName=table_name)
        odt = desc["Table"]["OnDemandThroughput"]
        assert odt["MaxReadRequestUnits"] == 20
        assert odt["MaxWriteRequestUnits"] == 15

    def test_update_keeps_the_ceiling_the_request_leaves_out(
        self, create_and_cleanup_table, dynamodb_client
    ):
        name = create_and_cleanup_table()["TableDescription"]["TableName"]
        for sent, expected in ON_DEMAND_UPDATES:
            # The service answers UpdateTable calls sent back to back with
            # ThrottlingException (measured 2026-12-15).
            time.sleep(5 if _is_real_dynamodb() else 0)
            update = dynamodb_client.update_table(TableName=name, OnDemandThroughput=sent)
            desc = update["TableDescription"]
            got = (desc["TableStatus"], desc.get("OnDemandThroughput"))
            assert got == ("ACTIVE", expected), sent
            settled = {k: v for k, v in expected.items() if v != -1} or None
            assert _settled_ceilings(dynamodb_client, name) == ("ACTIVE", settled), sent

    @pytest.mark.parametrize("steps", BILLING_SWITCHES.values(), ids=BILLING_SWITCHES.keys())
    def test_a_table_that_goes_provisioned_loses_its_ceilings(
        self, create_and_cleanup_table, dynamodb_client, steps
    ):
        name = create_and_cleanup_table()["TableDescription"]["TableName"]
        mode = "PAY_PER_REQUEST"
        for request, expected in steps:
            dynamodb_client.update_table(TableName=name, **request)
            mode = request.get("BillingMode", mode)
            table = _settled_table(dynamodb_client, name, mode)
            assert table.get("OnDemandThroughput") == expected, request
