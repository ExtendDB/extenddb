# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""UpdateTable shapes around WarmThroughput measured in the review rounds of
2026-10-23: the GlobalSecondaryIndexUpdates element rules, the companions a
table-level WarmThroughput may and may not have, a GSI Create carrying
WarmThroughput, the empty request on CreateTable, and the defaults after
capacity and billing changes. Row labels refer to the service-r1, r2 and r3
runs. The file runs against ExtendDB and the service; only waits and the
pre-existing IndexStatus divergence are gated on `is_extenddb`.
"""

from __future__ import annotations

import threading
import time

import pytest
from botocore.exceptions import ClientError

from helpers import unique_name
from warm_throughput_helpers import (  # noqa: F401  (tables is a fixture)
    ATTRS,
    DECREASE,
    DELETION_PROTECTION_ONLY,
    EXTENDDB_WINDOW_SECONDS,
    GSI,
    ON_DEMAND_DEFAULTS,
    ON_DEMAND_MIN,
    ON_DEMAND_NEEDS_BILLING,
    ONLY_OPERATION,
    TABLE_CLASS_ONLY,
    _assert_opened,
    _create,
    _sentence,
    _update_table,
    _validation,
    _wait_all_active,
    _wait_warm_active,
    tables,
)

ONE_ACTION = (
    "One or more parameter values were invalid: Only one global secondary index action is "
    "allowed per GlobalSecondaryIndexUpdate object"
)
ONE_UPDATE_PER_INDEX = (
    "One or more parameter values were invalid: Only one global secondary index update per "
    "index is allowed simultaneously. Index: gsi"
)
ON_DEMAND_UPDATE_MEMBERS = (
    "One or more parameter values were invalid: The only Updates for index: gsi when "
    "TableThroughputMode is PAY_PER_REQUEST can be to OnDemandThroughput, WarmThroughput"
)
SSE_ONLY = (
    "One or more parameter values were invalid: Server-Side Encryption modification must be "
    "the only operation in the request"
)
DELETE_WITH_WARM = (
    "One or more parameter values were invalid: Delete global secondary index cannot be "
    "specified when updating WarmThroughput"
)
GSI_TWO = {
    "IndexName": "gsi-two",
    "KeySchema": [{"AttributeName": "G", "KeyType": "HASH"}],
    "Projection": {"ProjectionType": "KEYS_ONLY"},
}


def _on_demand_with_gsi(client, tables) -> str:
    name, _ = _create(client, tables, BillingMode="PAY_PER_REQUEST", GlobalSecondaryIndexes=[GSI])
    _wait_all_active(client, name)
    return name


class TestGsiUpdateElements:
    def test_an_element_with_two_actions_is_refused(self, dynamodb_client, tables):
        """Rows V1a and V1b: Update plus Create, and Create plus Delete (the Create
        keys on a defined attribute, so only the element rule can refuse it)."""
        name = _on_demand_with_gsi(dynamodb_client, tables)
        with pytest.raises(ClientError) as exc:
            dynamodb_client.update_table(
                TableName=name,
                AttributeDefinitions=ATTRS,
                GlobalSecondaryIndexUpdates=[{
                    "Update": {"IndexName": "gsi", "WarmThroughput": ON_DEMAND_DEFAULTS},
                    "Create": GSI_TWO,
                }],
            )
        _validation(exc, ONE_ACTION)
        with pytest.raises(ClientError) as exc:
            dynamodb_client.update_table(
                TableName=name,
                AttributeDefinitions=ATTRS,
                GlobalSecondaryIndexUpdates=[{"Create": GSI_TWO, "Delete": {"IndexName": "gsi"}}],
            )
        _validation(exc, ONE_ACTION)
        # T3b: Update plus Delete of the same index in one element answers the
        # per-index sentence.
        with pytest.raises(ClientError) as exc:
            dynamodb_client.update_table(
                TableName=name,
                GlobalSecondaryIndexUpdates=[{
                    "Update": {"IndexName": "gsi", "WarmThroughput": ON_DEMAND_DEFAULTS},
                    "Delete": {"IndexName": "gsi"},
                }],
            )
        _validation(exc, ONE_UPDATE_PER_INDEX)
        t = dynamodb_client.describe_table(TableName=name)["Table"]
        assert [g["IndexName"] for g in t["GlobalSecondaryIndexes"]] == ["gsi"]

    def test_two_elements_on_one_index_are_refused(self, dynamodb_client, tables):
        """Row V3c: Delete gsi and Update gsi WarmThroughput in two elements."""
        name = _on_demand_with_gsi(dynamodb_client, tables)
        with pytest.raises(ClientError) as exc:
            dynamodb_client.update_table(
                TableName=name,
                GlobalSecondaryIndexUpdates=[
                    {"Delete": {"IndexName": "gsi"}},
                    {"Update": {"IndexName": "gsi", "WarmThroughput": ON_DEMAND_DEFAULTS}},
                ],
            )
        _validation(exc, ONE_UPDATE_PER_INDEX)

    def test_an_update_without_warm_throughput_names_the_billing_mode(
        self, dynamodb_client, tables
    ):
        """Rows T3d and T3e: an Update carrying a ProvisionedThroughput, or nothing,
        on an on-demand table."""
        name = _on_demand_with_gsi(dynamodb_client, tables)
        for update in (
            {"IndexName": "gsi", "ProvisionedThroughput": {"ReadCapacityUnits": 5, "WriteCapacityUnits": 5}},
            {"IndexName": "gsi"},
        ):
            with pytest.raises(ClientError) as exc:
                dynamodb_client.update_table(
                    TableName=name, GlobalSecondaryIndexUpdates=[{"Update": update}]
                )
            _validation(exc, ON_DEMAND_UPDATE_MEMBERS)

    def test_an_update_of_a_provisioned_index_throughput_is_stored(self, dynamodb_client, tables):
        """An Update carrying ProvisionedThroughput on a PROVISIONED table changes the
        index's throughput: once the table and the index are ACTIVE, DescribeTable
        shows the new units."""
        name, _ = _create(
            dynamodb_client,
            tables,
            BillingMode="PROVISIONED",
            ProvisionedThroughput=PROVISIONED_5,
            GlobalSecondaryIndexes=[
                {**GSI, "ProvisionedThroughput": {"ReadCapacityUnits": 1, "WriteCapacityUnits": 1}}
            ],
        )
        _wait_all_active(dynamodb_client, name)
        dynamodb_client.update_table(
            TableName=name,
            GlobalSecondaryIndexUpdates=[{
                "Update": {
                    "IndexName": "gsi",
                    "ProvisionedThroughput": {"ReadCapacityUnits": 5, "WriteCapacityUnits": 7},
                }
            }],
        )
        t = _wait_all_active(dynamodb_client, name)
        pt = t["GlobalSecondaryIndexes"][0]["ProvisionedThroughput"]
        assert (pt["ReadCapacityUnits"], pt["WriteCapacityUnits"]) == (5, 7)

    def test_an_update_of_an_index_the_table_does_not_have_changes_nothing(
        self, dynamodb_client, tables
    ):
        """An Update of an index the table does not have answers
        ResourceNotFoundException, and the table's own ProvisionedThroughput in the
        same request is not applied."""
        name, _ = _create(
            dynamodb_client,
            tables,
            BillingMode="PROVISIONED",
            ProvisionedThroughput=PROVISIONED_5,
            GlobalSecondaryIndexes=[{**GSI, "ProvisionedThroughput": PROVISIONED_5}],
        )
        _wait_all_active(dynamodb_client, name)
        with pytest.raises(ClientError) as exc:
            dynamodb_client.update_table(
                TableName=name,
                ProvisionedThroughput={"ReadCapacityUnits": 10, "WriteCapacityUnits": 10},
                GlobalSecondaryIndexUpdates=[
                    {"Update": {"IndexName": "missing", "ProvisionedThroughput": PROVISIONED_5}}
                ],
            )
        assert exc.value.response["Error"]["Code"] == "ResourceNotFoundException"
        pt = dynamodb_client.describe_table(TableName=name)["Table"]["ProvisionedThroughput"]
        assert (pt["ReadCapacityUnits"], pt["WriteCapacityUnits"]) == (5, 5)

    @pytest.mark.parametrize(
        "throughput,expected",
        [
            ({"ReadCapacityUnits": 0, "WriteCapacityUnits": 5}, [("0", "readCapacityUnits", "ge1")]),
            ({"ReadCapacityUnits": 5, "WriteCapacityUnits": 0}, [("0", "writeCapacityUnits", "ge1")]),
            ({"ReadCapacityUnits": -1, "WriteCapacityUnits": 5}, [("-1", "readCapacityUnits", "ge1")]),
            ({"ReadCapacityUnits": 5}, [(None, "writeCapacityUnits", "null")]),
            ({}, [(None, "writeCapacityUnits", "null"), (None, "readCapacityUnits", "null")]),
        ],
    )
    def test_the_units_of_an_index_update_are_checked_before_the_table(
        self, raw_client, throughput, expected
    ):
        """Measured 2026-11-25 on a table name that does not exist, each twice: the
        member-path clauses, write units before read units, ahead of the
        ResourceNotFoundException the same request answers with valid units. The
        SDK's own checks are off, so the server answers."""
        path = "globalSecondaryIndexUpdates.1.member.update.provisionedThroughput."
        rules = {
            "ge1": "Member must have value greater than or equal to 1",
            "null": "Member must not be null",
        }
        clauses = []
        for value, unit, rule in expected:
            shown = "null" if value is None else f"'{value}'"
            clauses.append(
                f"Value {shown} at '{path}{unit}' failed to satisfy constraint: {rules[rule]}"
            )
        count = len(clauses)
        message = f"{count} validation error{'s' if count > 1 else ''} detected: " + "; ".join(clauses)
        with pytest.raises(ClientError) as exc:
            raw_client.update_table(
                TableName=unique_name("wt-absent"),
                GlobalSecondaryIndexUpdates=[
                    {"Update": {"IndexName": "gsi", "ProvisionedThroughput": throughput}}
                ],
            )
        _validation(exc, message)


INDEX_CHANGE_WITH_STREAM = (
    "One or more parameter values were invalid: You cannot create or delete index while "
    "changing stream status"
)
STREAM_ON = {"StreamEnabled": True, "StreamViewType": "NEW_IMAGE"}
PROVISIONED_5 = {"ReadCapacityUnits": 5, "WriteCapacityUnits": 5}


def _refused(client, expected: str, **kwargs) -> None:
    with pytest.raises(ClientError) as exc:
        client.update_table(**kwargs)
    _validation(exc, expected)


class TestWarmThroughputCompanions:
    """The companions a table-level WarmThroughput may not have (rows S1a to S1d,
    S9a, T4a to T4d, V2, V3a, V3b, V4). Every request here is refused, so one
    table serves all of them."""

    def test_sse_and_the_ordering_of_the_member_sentences(self, dynamodb_client, tables):
        name = _on_demand_with_gsi(dynamodb_client, tables)
        sse = {"Enabled": True}
        cases = [
            ({"SSESpecification": sse}, SSE_ONLY),
            # SSE outranks TableClass (S1a), DeletionProtection (S1b), Streams (S1c).
            ({"SSESpecification": sse, "TableClass": "STANDARD_INFREQUENT_ACCESS"}, SSE_ONLY),
            ({"SSESpecification": sse, "DeletionProtectionEnabled": False}, SSE_ONLY),
            ({"SSESpecification": sse, "StreamSpecification": STREAM_ON}, SSE_ONLY),
            # DeletionProtection outranks Streams (S1d).
            (
                {"DeletionProtectionEnabled": False, "StreamSpecification": STREAM_ON},
                DELETION_PROTECTION_ONLY,
            ),
            # V4: the triple answers the TableClass sentence.
            (
                {
                    "TableClass": "STANDARD_INFREQUENT_ACCESS",
                    "DeletionProtectionEnabled": False,
                    "StreamSpecification": STREAM_ON,
                },
                TABLE_CLASS_ONLY,
            ),
        ]
        for extra, expected in cases:
            _refused(dynamodb_client, expected, TableName=name, WarmThroughput=ON_DEMAND_DEFAULTS, **extra)

    def test_on_demand_throughput_with_and_without_billing_mode(self, dynamodb_client, tables):
        name = _on_demand_with_gsi(dynamodb_client, tables)
        odt = {"MaxReadRequestUnits": 100000}
        cases = [
            # T4a and T4d: the same sentence with and without BillingMode.
            ({"BillingMode": "PAY_PER_REQUEST", "OnDemandThroughput": odt}, ON_DEMAND_NEEDS_BILLING),
            ({"OnDemandThroughput": odt}, ON_DEMAND_NEEDS_BILLING),
            # T4b and T4c: TableClass and DeletionProtection outrank it.
            ({"TableClass": "STANDARD_INFREQUENT_ACCESS", "OnDemandThroughput": odt}, TABLE_CLASS_ONLY),
            ({"DeletionProtectionEnabled": False, "OnDemandThroughput": odt}, DELETION_PROTECTION_ONLY),
        ]
        for extra, expected in cases:
            _refused(dynamodb_client, expected, TableName=name, WarmThroughput=ON_DEMAND_DEFAULTS, **extra)

    def test_provisioned_throughput_alone_is_not_an_allowed_companion(self, dynamodb_client, tables):
        """Row V2."""
        name = _on_demand_with_gsi(dynamodb_client, tables)
        _refused(
            dynamodb_client,
            ONLY_OPERATION,
            TableName=name,
            WarmThroughput=ON_DEMAND_DEFAULTS,
            ProvisionedThroughput=PROVISIONED_5,
        )

    def test_index_delete_is_refused_and_the_index_stays(self, dynamodb_client, tables):
        """Rows S9a, V3a and V3b: Delete beside a table WarmThroughput; TableClass
        outranks it; with Streams the service names the stream change."""
        name = _on_demand_with_gsi(dynamodb_client, tables)
        delete = [{"Delete": {"IndexName": "gsi"}}]
        _refused(
            dynamodb_client, DELETE_WITH_WARM, TableName=name,
            WarmThroughput=ON_DEMAND_DEFAULTS, GlobalSecondaryIndexUpdates=delete,
        )
        _refused(
            dynamodb_client, TABLE_CLASS_ONLY, TableName=name,
            WarmThroughput=ON_DEMAND_DEFAULTS, GlobalSecondaryIndexUpdates=delete,
            TableClass="STANDARD_INFREQUENT_ACCESS",
        )
        _refused(
            dynamodb_client, INDEX_CHANGE_WITH_STREAM, TableName=name,
            WarmThroughput=ON_DEMAND_DEFAULTS, GlobalSecondaryIndexUpdates=delete,
            StreamSpecification=STREAM_ON,
        )
        t = _wait_all_active(dynamodb_client, name)
        assert [g["IndexName"] for g in t["GlobalSecondaryIndexes"]] == ["gsi"]
        assert t["GlobalSecondaryIndexes"][0]["WarmThroughput"] == {
            **ON_DEMAND_DEFAULTS, "Status": "ACTIVE"
        }

    def test_missing_table(self, dynamodb_client):
        """Rows S10, T5a, T5c: a bad value alone, and an index Update alone, are
        ResourceNotFoundException. Rows S10b, T5b, T5d: a companion is answered
        first. Only the code is compared for the not-found message."""
        missing = unique_name("wt-missing")
        for kwargs in (
            {"WarmThroughput": {"ReadUnitsPerSecond": 11999, "WriteUnitsPerSecond": 4000}},
            {"WarmThroughput": {"ReadUnitsPerSecond": 1}},
            {
                "GlobalSecondaryIndexUpdates": [
                    {"Update": {"IndexName": "gsi", "WarmThroughput": ON_DEMAND_DEFAULTS}}
                ]
            },
        ):
            with pytest.raises(ClientError) as exc:
                dynamodb_client.update_table(TableName=missing, **kwargs)
            assert exc.value.response["Error"]["Code"] == "ResourceNotFoundException"
        for extra, expected in (
            ({"TableClass": "STANDARD_INFREQUENT_ACCESS"}, TABLE_CLASS_ONLY),
            ({"StreamSpecification": STREAM_ON}, ONLY_OPERATION),
            ({"DeletionProtectionEnabled": False}, DELETION_PROTECTION_ONLY),
        ):
            _refused(
                dynamodb_client, expected, TableName=missing,
                WarmThroughput=ON_DEMAND_DEFAULTS, **extra,
            )


class TestWarmThroughputCreateShapes:
    def test_create_with_an_empty_warm_throughput_reports_no_member_while_creating(
        self, dynamodb_client, tables
    ):
        """Row T1: `WarmThroughput: {}` on CreateTable is accepted, the response
        while CREATING carries no member, and the defaults read once ACTIVE."""
        name, created = _create(
            dynamodb_client, tables, BillingMode="PAY_PER_REQUEST", WarmThroughput={}
        )
        if created["TableStatus"] == "CREATING":
            assert "WarmThroughput" not in created
        active = _wait_all_active(dynamodb_client, name)
        active = _wait_warm_active(dynamodb_client, name, timeout=900)
        assert active["WarmThroughput"] == {**ON_DEMAND_DEFAULTS, "Status": "ACTIVE"}

    def test_gsi_create_with_warm_throughput_in_update_table(
        self, dynamodb_client, tables, is_extenddb
    ):
        """Rows S8a and V5: a GSI created through GlobalSecondaryIndexUpdates with
        WarmThroughput reports the values as sent with Status UPDATING, then the
        same values ACTIVE. The service also reports the new index CREATING and the
        table UPDATING. ExtendDB reports the table ACTIVE. SQLite builds the index
        before UpdateTable answers and reports it ACTIVE. PostgreSQL, MongoDB and
        Cassandra build it in the background and report it CREATING until the build
        ends. So those two statuses are asserted on the service only."""
        name = _on_demand_with_gsi(dynamodb_client, tables)
        sent = {"ReadUnitsPerSecond": 30000, "WriteUnitsPerSecond": 8000}
        t, took = _update_table(
            dynamodb_client,
            TableName=name,
            AttributeDefinitions=ATTRS,
            GlobalSecondaryIndexUpdates=[{"Create": {**GSI_TWO, "WarmThroughput": sent}}],
        )
        by_name = {g["IndexName"]: g for g in t["GlobalSecondaryIndexes"]}
        _assert_opened(by_name["gsi-two"]["WarmThroughput"], sent, sent, is_extenddb, took)
        assert by_name["gsi"]["WarmThroughput"] == {**ON_DEMAND_DEFAULTS, "Status": "ACTIVE"}
        if not is_extenddb:
            assert t["TableStatus"] == "UPDATING"
            assert by_name["gsi-two"]["IndexStatus"] == "CREATING"
        described = dynamodb_client.describe_table(TableName=name)["Table"]
        new = {g["IndexName"]: g for g in described["GlobalSecondaryIndexes"]}["gsi-two"]
        if new["WarmThroughput"]["Status"] == "UPDATING":
            assert new["WarmThroughput"] == {**sent, "Status": "UPDATING"}
        _wait_all_active(dynamodb_client, name)
        settled = _wait_warm_active(dynamodb_client, name, timeout=900)
        by_name = {g["IndexName"]: g for g in settled["GlobalSecondaryIndexes"]}
        assert by_name["gsi-two"]["WarmThroughput"] == {**sent, "Status": "ACTIVE"}
        assert by_name["gsi"]["WarmThroughput"] == {**ON_DEMAND_DEFAULTS, "Status": "ACTIVE"}

    def test_gsi_create_below_the_minimum_names_the_index(self, dynamodb_client, tables):
        """Row S8b."""
        name = _on_demand_with_gsi(dynamodb_client, tables)
        _refused(
            dynamodb_client,
            _sentence("ReadUnitsPerSecond", "index gsi3", ON_DEMAND_MIN),
            TableName=name,
            AttributeDefinitions=ATTRS,
            GlobalSecondaryIndexUpdates=[{"Create": {
                **GSI_TWO,
                "IndexName": "gsi3",
                "WarmThroughput": {"ReadUnitsPerSecond": 11999, "WriteUnitsPerSecond": 4000},
            }}],
        )


def _units(read: int, write: int) -> dict:
    return {"ProvisionedThroughput": {"ReadCapacityUnits": read, "WriteCapacityUnits": write}}


def _active(read: int, write: int) -> dict:
    return {"ReadUnitsPerSecond": read, "WriteUnitsPerSecond": write, "Status": "ACTIVE"}


def _updating(read: int, write: int) -> dict:
    return {"ReadUnitsPerSecond": read, "WriteUnitsPerSecond": write, "Status": "UPDATING"}


def _warm(**sides: int) -> dict:
    return {"WarmThroughput": {f"{side}UnitsPerSecond": units for side, units in sides.items()}}


ON_DEMAND_ACTIVE = {**ON_DEMAND_DEFAULTS, "Status": "ACTIVE"}
# The answer to a switch to PAY_PER_REQUEST differs on ExtendDB (the on-demand
# values UPDATING), so it is not compared.
TO_ON_DEMAND = ({"BillingMode": "PAY_PER_REQUEST"}, None, [ON_DEMAND_ACTIVE])
WARM_5_7 = {"BillingMode": "PROVISIONED", **_units(5, 7), **_warm(Read=5, Write=7)}

# Measured in us-east-1 on 2026-12-16. Each side of a provisioned table's warm
# throughput rises with its units and stays when the units go down, and a
# switch from PAY_PER_REQUEST keeps the on-demand values. Until the table is
# ACTIVE the service reports the pair from before a capacity change with
# Status ACTIVE and checks a WarmThroughput request against it; a capacity
# change sent while a WarmThroughput change reads UPDATING is answered with
# that pair UPDATING. Each row: the CreateTable members, the WarmThroughput the
# table (then each index) reads once ACTIVE, and the UpdateTable steps. A step
# is its request, or its requests sent one after the other at once; the
# table's WarmThroughput in the last answer and in a DescribeTable sent right
# after (None: not compared); and what the table and its indexes read once
# they and every WarmThroughput are ACTIVE, or the refusal. Each chain ends on
# PAY_PER_REQUEST.
KEPT_WARM_THROUGHPUT = [
    pytest.param(
        {
            "BillingMode": "PROVISIONED",
            **_units(5, 7),
            "GlobalSecondaryIndexes": [{**GSI, **_units(3, 4)}],
        },
        [_active(5, 7), _active(3, 4)],
        [
            (_units(25, 30), _active(5, 7), [_active(25, 30), _active(3, 4)]),
            (_units(4, 6), _active(25, 30), [_active(25, 30), _active(3, 4)]),
            (_units(40, 2), _active(25, 30), [_active(40, 30), _active(3, 4)]),
            ({"BillingMode": "PAY_PER_REQUEST"}, None, [ON_DEMAND_ACTIVE, ON_DEMAND_ACTIVE]),
        ],
        id="raised-then-lowered",
    ),
    pytest.param(
        {"BillingMode": "PROVISIONED", **_units(5, 7)},
        [_active(5, 7)],
        [(_units(4, 6), _active(5, 7), [_active(5, 7)]), TO_ON_DEMAND],
        id="lowered",
    ),
    pytest.param(
        {"BillingMode": "PROVISIONED", **_units(5, 7), **_warm(Read=30, Write=35)},
        [_active(30, 35)],
        [
            (_units(40, 10), _active(30, 35), [_active(40, 35)]),
            (_units(4, 6), _active(40, 35), [_active(40, 35)]),
            (_warm(Read=35), None, _sentence("ReadUnitsPerSecond", "table", DECREASE)),
            TO_ON_DEMAND,
        ],
        id="created-with-warm-throughput",
    ),
    pytest.param(
        {"BillingMode": "PAY_PER_REQUEST"},
        [ON_DEMAND_ACTIVE],
        [
            ({"BillingMode": "PROVISIONED", **_units(5, 5)}, ON_DEMAND_ACTIVE, [ON_DEMAND_ACTIVE]),
            TO_ON_DEMAND,
        ],
        id="on-demand-to-provisioned",
    ),
    pytest.param(
        WARM_5_7,
        [_active(5, 7)],
        [
            ([_units(25, 30), _warm(Read=5)], _updating(5, 7), [_active(25, 30)]),
            ([_warm(Read=25, Write=30), _units(4, 6)], _updating(25, 30), [_active(25, 30)]),
            ([_warm(Read=25, Write=30), _units(30, 35)], _updating(25, 30), [_active(30, 35)]),
            TO_ON_DEMAND,
        ],
        id="warm-throughput-beside-a-capacity-change",
    ),
    pytest.param(
        WARM_5_7,
        [_active(5, 7)],
        [([_units(25, 30), _warm(Read=26)], _updating(5, 7), [_active(26, 30)]), TO_ON_DEMAND],
        id="warm-throughput-above-a-raise",
    ),
]


def _settled_warm(client, name: str) -> list[dict]:
    """The table's WarmThroughput, then each index's, once all are ACTIVE."""
    _wait_all_active(client, name)
    t = _wait_warm_active(client, name, timeout=900)
    return [t["WarmThroughput"]] + [g["WarmThroughput"] for g in t.get("GlobalSecondaryIndexes", [])]


class TestWarmThroughputAcrossBillingChanges:
    """The values a provisioned table reports around capacity and billing mode
    changes (rows S3, S7a to S7c, T7a to T7d). Statuses the service reports while
    the table is UPDATING for a capacity or billing change, and the previous
    values it answers with, are asserted on the service only: ExtendDB reports
    UPDATING for control_plane_delay_seconds only, and answers a switch to
    PAY_PER_REQUEST with the on-demand values."""

    def test_switch_to_on_demand_raises_a_low_warm_throughput(
        self, dynamodb_client, tables, is_extenddb
    ):
        """Rows T7a to T7d and S7c: a read-only record {100} on a provisioned 5/5
        table reads {100, 5}, follows a capacity change to {100, 10}, and reads
        {12000, 4000} once the table is on-demand; the on-demand values are then
        not a decrease."""
        name, _ = _create(
            dynamodb_client,
            tables,
            BillingMode="PROVISIONED",
            ProvisionedThroughput=PROVISIONED_5,
            WarmThroughput={"ReadUnitsPerSecond": 100},
        )
        _wait_all_active(dynamodb_client, name)
        active = _wait_warm_active(dynamodb_client, name, timeout=900)
        assert active["WarmThroughput"] == {
            "ReadUnitsPerSecond": 100, "WriteUnitsPerSecond": 5, "Status": "ACTIVE"
        }
        dynamodb_client.update_table(
            TableName=name,
            ProvisionedThroughput={"ReadCapacityUnits": 10, "WriteCapacityUnits": 10},
        )
        _wait_all_active(dynamodb_client, name)
        assert dynamodb_client.describe_table(TableName=name)["Table"]["WarmThroughput"] == {
            "ReadUnitsPerSecond": 100, "WriteUnitsPerSecond": 10, "Status": "ACTIVE"
        }
        resp = dynamodb_client.update_table(TableName=name, BillingMode="PAY_PER_REQUEST")
        if not is_extenddb:
            assert resp["TableDescription"]["WarmThroughput"] == {
                "ReadUnitsPerSecond": 100, "WriteUnitsPerSecond": 10, "Status": "ACTIVE"
            }
        _wait_all_active(dynamodb_client, name)
        active = _wait_warm_active(dynamodb_client, name, timeout=900)
        assert active["WarmThroughput"] == {**ON_DEMAND_DEFAULTS, "Status": "ACTIVE"}
        t, took = _update_table(dynamodb_client, TableName=name, WarmThroughput=ON_DEMAND_DEFAULTS)
        _assert_opened(
            t["WarmThroughput"], ON_DEMAND_DEFAULTS, ON_DEMAND_DEFAULTS, is_extenddb, took
        )

    def test_never_set_warm_throughput_across_capacity_and_billing_changes(
        self, dynamodb_client, tables, is_extenddb
    ):
        """Rows S3, S7a and S7b: a provisioned 5/5 table that never set warm
        throughput reads {5, 5}, then {10, 10} after a capacity change, then
        {12000, 4000} on-demand, and keeps {12000, 4000} after the switch back to
        provisioned."""
        name, _ = _create(
            dynamodb_client, tables, BillingMode="PROVISIONED", ProvisionedThroughput=PROVISIONED_5
        )
        _wait_all_active(dynamodb_client, name)
        active = _wait_warm_active(dynamodb_client, name, timeout=900)
        assert active["WarmThroughput"] == {
            "ReadUnitsPerSecond": 5, "WriteUnitsPerSecond": 5, "Status": "ACTIVE"
        }

        # S3: the service answers the capacity change with the old units.
        resp = dynamodb_client.update_table(
            TableName=name,
            ProvisionedThroughput={"ReadCapacityUnits": 10, "WriteCapacityUnits": 10},
        )
        if not is_extenddb:
            assert resp["TableDescription"]["WarmThroughput"] == {
                "ReadUnitsPerSecond": 5, "WriteUnitsPerSecond": 5, "Status": "ACTIVE"
            }
        _wait_all_active(dynamodb_client, name)
        assert dynamodb_client.describe_table(TableName=name)["Table"]["WarmThroughput"] == {
            "ReadUnitsPerSecond": 10, "WriteUnitsPerSecond": 10, "Status": "ACTIVE"
        }

        # S7a: on-demand.
        resp = dynamodb_client.update_table(TableName=name, BillingMode="PAY_PER_REQUEST")
        if not is_extenddb:
            assert resp["TableDescription"]["WarmThroughput"] == {
                "ReadUnitsPerSecond": 10, "WriteUnitsPerSecond": 10, "Status": "ACTIVE"
            }
        _wait_all_active(dynamodb_client, name)
        active = _wait_warm_active(dynamodb_client, name, timeout=900)
        assert active["WarmThroughput"] == {**ON_DEMAND_DEFAULTS, "Status": "ACTIVE"}

        # S7b: back to provisioned; the on-demand values stay.
        resp = dynamodb_client.update_table(
            TableName=name, BillingMode="PROVISIONED", ProvisionedThroughput=PROVISIONED_5
        )
        assert resp["TableDescription"]["WarmThroughput"] == {
            **ON_DEMAND_DEFAULTS, "Status": "ACTIVE"
        }
        _wait_all_active(dynamodb_client, name)
        active = _wait_warm_active(dynamodb_client, name, timeout=900)
        assert active["WarmThroughput"] == {**ON_DEMAND_DEFAULTS, "Status": "ACTIVE"}

    @pytest.mark.parametrize(("create", "created", "steps"), KEPT_WARM_THROUGHPUT)
    def test_a_capacity_change_keeps_the_highest_warm_throughput(
        self, dynamodb_client, tables, is_extenddb, create, created, steps
    ):
        """KEPT_WARM_THROUGHPUT: a lower capacity does not lower the warm
        throughput the table reports, and the answers during a change report the
        pair from before it. On ExtendDB a window lasts EXTENDDB_WINDOW_SECONDS:
        an answer is compared only when it came back sooner, and a later request
        of a step that arrived after the window may be refused as a decrease. A
        row that compared no answer is skipped after its settled values pass."""
        name, _ = _create(dynamodb_client, tables, **create)
        assert _settled_warm(dynamodb_client, name) == created

        def late(start: float) -> bool:
            return is_extenddb and time.monotonic() - start >= EXTENDDB_WINDOW_SECONDS

        compared = 0
        for requests, during, expected in steps:
            if isinstance(expected, str):
                _refused(dynamodb_client, expected, TableName=name, **requests)
                continue
            start, answer = time.monotonic(), None
            for request in requests if isinstance(requests, list) else [requests]:
                try:
                    answer = dynamodb_client.update_table(TableName=name, **request)
                except ClientError as exc:
                    if not late(start):
                        raise
                    _validation(
                        pytest.ExceptionInfo.from_exception(exc),
                        _sentence("ReadUnitsPerSecond", "table", DECREASE),
                    )
                    answer = None
            answered_late = late(start)
            described = dynamodb_client.describe_table(TableName=name)["Table"]
            if during is not None and not answered_late:
                assert answer["TableDescription"]["WarmThroughput"] == during, requests
                compared += 1
            if during is not None and not late(start):
                assert described["WarmThroughput"] == during, requests
                compared += 1
            assert _settled_warm(dynamodb_client, name) == expected, requests
        if not compared:
            pytest.skip(
                "no answer came back within EXTENDDB_WINDOW_SECONDS "
                f"({EXTENDDB_WINDOW_SECONDS} s): only the settled values were compared"
            )


class TestWarmThroughputConcurrentUpdates:
    def test_two_updates_that_set_different_sides_both_keep_their_side(
        self, dynamodb_client, tables, is_extenddb
    ):
        """Two UpdateTables sent together, one raising ReadUnitsPerSecond and one
        WriteUnitsPerSecond, both answer 200, and the settled value carries both
        sides, on the table and on a GSI, in each of ten rounds. ExtendDB only: an
        increase on the service is billed and settles after minutes. Each backend
        merges the request over the stored record; a merge that another request
        overtook is retried instead of writing over that request's side."""
        if not is_extenddb:
            pytest.skip("raises warm throughput twenty times; the service bills each increase")
        name, _ = _create(
            dynamodb_client,
            tables,
            BillingMode="PAY_PER_REQUEST",
            GlobalSecondaryIndexes=[GSI],
        )
        _wait_all_active(dynamodb_client, name)
        index = GSI["IndexName"]

        def on_table(member, value):
            return {"WarmThroughput": {member: value}}

        def on_index(member, value):
            return {
                "GlobalSecondaryIndexUpdates": [
                    {"Update": {"IndexName": index, "WarmThroughput": {member: value}}}
                ]
            }

        for shape, reported in (
            (on_table, lambda t: t["WarmThroughput"]),
            (on_index, lambda t: t["GlobalSecondaryIndexes"][0]["WarmThroughput"]),
        ):
            for i in range(1, 11):
                read, write = 12000 + 100 * i, 4000 + 100 * i
                barrier = threading.Barrier(2)
                errors = []

                def send(member, value, shape=shape, barrier=barrier, errors=errors):
                    barrier.wait()
                    try:
                        dynamodb_client.update_table(TableName=name, **shape(member, value))
                    except ClientError as e:
                        errors.append(e.response["Error"])

                senders = [
                    threading.Thread(target=send, args=("ReadUnitsPerSecond", read)),
                    threading.Thread(target=send, args=("WriteUnitsPerSecond", write)),
                ]
                for sender in senders:
                    sender.start()
                for sender in senders:
                    sender.join()
                assert errors == [], (shape.__name__, i, errors)
                settled = _wait_warm_active(dynamodb_client, name)
                assert reported(settled) == {
                    "ReadUnitsPerSecond": read,
                    "WriteUnitsPerSecond": write,
                    "Status": "ACTIVE",
                }, (shape.__name__, i)
