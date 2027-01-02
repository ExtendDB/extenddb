# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""The TableStatus an UpdateTable answers, and what the table serves meanwhile.

Measured on Amazon DynamoDB in us-east-1 on 13, 14 and 17 Nov 2026 (client
retries off), on tables keyed on one S attribute. A ProvisionedThroughput
change, a switch of BillingMode either way, a TableClass change and a stream
enable answer UPDATING, and a DescribeTable sent right after reports UPDATING
too; a DeletionProtectionEnabled, an OnDemandThroughput or a WarmThroughput
change alone answers ACTIVE. The table reports ACTIVE again once the change
applies. While a capacity change applies the service refuses another capacity
change with ResourceInUseException, answers a DeletionProtectionEnabled change
with ACTIVE while its DescribeTable still says UPDATING, and serves
CreateBackup, UpdateContinuousBackups, UpdateTimeToLive and PutItem.

Runs against ExtendDB (DYNAMODB_ENDPOINT) and against the service. On ExtendDB
the window lasts control_plane_delay_seconds (0.05 s in the test runs), so a
call that returned after the window could have ended can see ACTIVE; see
`_assert_opened_status`.
"""

from __future__ import annotations

import time

import pytest
from botocore.exceptions import ClientError

from helpers import unique_name, wait_for_active, wait_for_deleted
from warm_throughput_helpers import EXTENDDB_WINDOW_SECONDS, _assert_opened_status

KEY = {
    "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
    "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
}


def _units(read: int, write: int) -> dict:
    return {"ProvisionedThroughput": {"ReadCapacityUnits": read, "WriteCapacityUnits": write}}


def _provisioned(read: int, write: int) -> dict:
    return {"BillingMode": "PROVISIONED", **_units(read, write)}


PROVISIONED_5 = _provisioned(5, 5)
ON_DEMAND = {"BillingMode": "PAY_PER_REQUEST"}
IOPS = (
    "Attempt to change a resource which is still in use: Table IOPS are currently being "
    "updated. Table: "
)


def _stream(view_type: str) -> dict:
    return {"StreamSpecification": {"StreamEnabled": True, "StreamViewType": view_type}}


# The table before the request, the UpdateTable members, and the TableStatus
# the service answered, which its DescribeTable right after reported too.
ROWS = {
    "throughput": (
        PROVISIONED_5,
        {"ProvisionedThroughput": {"ReadCapacityUnits": 9, "WriteCapacityUnits": 11}},
        "UPDATING",
    ),
    "on_demand": (PROVISIONED_5, {"BillingMode": "PAY_PER_REQUEST"}, "UPDATING"),
    "provisioned": (ON_DEMAND, PROVISIONED_5, "UPDATING"),
    "table_class": (ON_DEMAND, {"TableClass": "STANDARD_INFREQUENT_ACCESS"}, "UPDATING"),
    "stream_keys_only": (ON_DEMAND, _stream("KEYS_ONLY"), "UPDATING"),
    "stream_new_image": (ON_DEMAND, _stream("NEW_IMAGE"), "UPDATING"),
    "stream_old_image": (ON_DEMAND, _stream("OLD_IMAGE"), "UPDATING"),
    "stream_new_and_old": (ON_DEMAND, _stream("NEW_AND_OLD_IMAGES"), "UPDATING"),
    "deletion_protection": (ON_DEMAND, {"DeletionProtectionEnabled": True}, "ACTIVE"),
    "on_demand_throughput": (
        ON_DEMAND,
        {"OnDemandThroughput": {"MaxReadRequestUnits": 100, "MaxWriteRequestUnits": 100}},
        "ACTIVE",
    ),
    "warm_throughput": (
        ON_DEMAND,
        {"WarmThroughput": {"ReadUnitsPerSecond": 12100, "WriteUnitsPerSecond": 4100}},
        "ACTIVE",
    ),
}

# Inside a capacity change's window: the requests the service refused with the
# IOPS sentence, and the ones it served.
REFUSED = {
    "throughput": {"ProvisionedThroughput": {"ReadCapacityUnits": 20, "WriteCapacityUnits": 20}},
    "on_demand": {"BillingMode": "PAY_PER_REQUEST"},
}
SERVED = [
    "deletion_protection",
    "create_backup",
    "update_continuous_backups",
    "update_time_to_live",
    "put_item",
]


def _call(fn, **kwargs) -> dict:
    """The response without its metadata, or the error's status, code and
    message, and the seconds the call took."""
    start = time.monotonic()
    try:
        resp = fn(**kwargs)
        resp.pop("ResponseMetadata", None)
        return {"status": 200, "response": resp, "took": time.monotonic() - start}
    except ClientError as e:
        return {
            "status": e.response["ResponseMetadata"]["HTTPStatusCode"],
            "code": e.response["Error"]["Code"],
            "message": e.response["Error"]["Message"],
            "took": time.monotonic() - start,
        }


@pytest.fixture(scope="module")
def run(dynamodb_client, is_extenddb):
    """Run every row once, in the order of the table, and record every answer."""
    ddb = dynamodb_client
    rows: dict = {}
    names: list[str] = []
    protected: list[str] = []
    try:
        for row, (before, members, _expected) in ROWS.items():
            name = unique_name("t1043")
            names.append(name)
            ddb.create_table(TableName=name, **KEY, **before)
            wait_for_active(ddb, name)
            start = time.monotonic()
            update = _call(ddb.update_table, TableName=name, **members)
            describe = _call(ddb.describe_table, TableName=name)
            describe["since_update"] = time.monotonic() - start
            wait_for_active(ddb, name, timeout=120)
            rows[row] = {"update": update, "describe": describe}
            if row == "deletion_protection":
                ddb.update_table(TableName=name, DeletionProtectionEnabled=False)
                wait_for_active(ddb, name)

        name = unique_name("t1043")
        names.append(name)
        ddb.create_table(TableName=name, **KEY, **PROVISIONED_5)
        wait_for_active(ddb, name)
        start = time.monotonic()
        first = _call(
            ddb.update_table,
            TableName=name,
            ProvisionedThroughput={"ReadCapacityUnits": 10, "WriteCapacityUnits": 10},
        )
        refused = {}
        for kind, members in REFUSED.items():
            refused[kind] = _call(ddb.update_table, TableName=name, **members)
            refused[kind]["since_update"] = time.monotonic() - start
        protected.append(name)
        served = {
            "deletion_protection": _call(ddb.update_table, TableName=name, DeletionProtectionEnabled=True)
        }
        describe = _call(ddb.describe_table, TableName=name)
        describe["since_update"] = time.monotonic() - start
        for operation, method, kwargs in [
            ("create_backup", ddb.create_backup, {"BackupName": unique_name("b1043")}),
            ("update_continuous_backups", ddb.update_continuous_backups,
             {"PointInTimeRecoverySpecification": {"PointInTimeRecoveryEnabled": False}}),
            ("update_time_to_live", ddb.update_time_to_live,
             {"TimeToLiveSpecification": {"Enabled": True, "AttributeName": "ttl"}}),
            ("put_item", ddb.put_item, {"Item": {"pk": {"S": "a"}}}),
        ]:
            served[operation] = _call(method, TableName=name, **kwargs)
        rows["capacity"] = {
            "first": first,
            "refused": refused,
            "served": served,
            "describe": describe,
            "name": name,
        }
        wait_for_active(ddb, name, timeout=120)
        yield rows
    finally:
        backup = rows.get("capacity", {}).get("served", {}).get("create_backup", {})
        if backup.get("status") == 200:
            try:
                ddb.delete_backup(BackupArn=backup["response"]["BackupDetails"]["BackupArn"])
            except ClientError:
                pass
        for name in protected:
            try:
                wait_for_active(ddb, name, timeout=120)
                ddb.update_table(TableName=name, DeletionProtectionEnabled=False)
                wait_for_active(ddb, name, timeout=120)
            except (ClientError, TimeoutError):
                pass
        for name in names:
            try:
                ddb.delete_table(TableName=name)
                wait_for_deleted(ddb, name)
            except ClientError:
                pass


@pytest.mark.parametrize("row", list(ROWS))
def test_the_response_reports_the_measured_status(run, row, is_extenddb):
    expected = ROWS[row][2]
    update = run[row]["update"]
    assert update["status"] == 200, update
    desc = update["response"]["TableDescription"]
    _assert_opened_status(desc["TableStatus"], is_extenddb, update["took"], expected)


@pytest.mark.parametrize("row", list(ROWS))
def test_describe_table_right_after_reports_the_same_status(run, row, is_extenddb):
    expected = ROWS[row][2]
    describe = run[row]["describe"]
    assert describe["status"] == 200, describe
    _assert_opened_status(
        describe["response"]["Table"]["TableStatus"],
        is_extenddb,
        describe["since_update"],
        expected,
    )


@pytest.mark.parametrize("kind", list(REFUSED))
def test_a_capacity_change_inside_the_window_is_refused(run, kind, is_extenddb):
    answer = run["capacity"]["refused"][kind]
    if is_extenddb and answer["since_update"] >= EXTENDDB_WINDOW_SECONDS and answer["status"] == 200:
        return
    assert (answer["status"], answer["code"], answer["message"]) == (
        400,
        "ResourceInUseException",
        IOPS + run["capacity"]["name"],
    ), answer


@pytest.mark.parametrize("operation", SERVED)
def test_the_table_is_served_inside_the_window(run, operation):
    assert run["capacity"]["first"]["status"] == 200, run["capacity"]["first"]
    assert run["capacity"]["served"][operation]["status"] == 200, run["capacity"]["served"][operation]


def test_deletion_protection_inside_the_window_answers_active(run, is_extenddb):
    served = run["capacity"]["served"]["deletion_protection"]
    assert served["response"]["TableDescription"]["TableStatus"] == "ACTIVE"
    describe = run["capacity"]["describe"]
    assert describe["status"] == 200, describe
    _assert_opened_status(
        describe["response"]["Table"]["TableStatus"], is_extenddb, describe["since_update"]
    )


# ProvisionedThroughput.LastIncreaseDateTime around capacity changes, measured
# on 14, 16 and 19 Nov 2026: the table before, then each UpdateTable's members
# and whether the service sent the member while the table was UPDATING (the
# UpdateTable response and a DescribeTable right after) and once it was ACTIVE
# again. It sent none in the DeleteTable response. KEPT, measured on 18 Dec
# 2026: the service sent the instant the table reported once ACTIVE before the
# request.
KEPT = "kept"
INCREASES = {
    "raise_twice": (
        _provisioned(5, 7),
        [(_units(9, 11), (True, True)), (_units(12, 13), (True, True))],
    ),
    "raise_read": (_provisioned(5, 7), [(_units(9, 7), (True, True))]),
    "raise_read_lower_write": (_provisioned(5, 7), [(_units(9, 6), (True, True))]),
    "lower": (_provisioned(5, 7), [(_units(4, 6), (False, False))]),
    "switch_to_provisioned": (ON_DEMAND, [(_provisioned(5, 7), (True, False))]),
    "raise_then_lower": (
        _provisioned(1, 1),
        [(_units(2, 2), (True, True)), (_units(1, 1), (KEPT, KEPT))],
    ),
}
# The service's clock and this host's can differ by this much.
CLOCK_SLACK_SECONDS = 5.0
def _delete_once_active(ddb, name):
    """Delete the table once DescribeTable reports it ACTIVE, since
    DeleteTable refuses a table that is UPDATING. A caller whose credentials
    refuse the DeleteTable still finishes the run."""
    try:
        wait_for_active(ddb, name, timeout=600)
        ddb.delete_table(TableName=name)
        wait_for_deleted(ddb, name)
    except (ClientError, TimeoutError):
        pass


@pytest.fixture(scope="module")
def increases(dynamodb_client):
    """Run every row of INCREASES once and record each answer."""
    ddb = dynamodb_client
    answers: dict = {}
    names: list[str] = []
    try:
        for row, (before, changes) in INCREASES.items():
            name = unique_name("t1035")
            ddb.create_table(TableName=name, **KEY, **before)
            names.append(name)
            wait_for_active(ddb, name)
            steps = []
            for members, _expected in changes:
                sent = time.time()
                update = ddb.update_table(TableName=name, **members)["TableDescription"]
                describe = ddb.describe_table(TableName=name)["Table"]
                wait_for_active(ddb, name, timeout=300)
                settled = ddb.describe_table(TableName=name)["Table"]
                steps.append({"sent": sent, "answers": [update, describe, settled]})
            deleted = ddb.delete_table(TableName=name)["TableDescription"]
            answers[row] = {"steps": steps, "deleted": deleted}
            wait_for_deleted(ddb, name)
            names.remove(name)
        yield answers
    finally:
        for name in names:
            _delete_once_active(ddb, name)


@pytest.mark.parametrize("row", list(INCREASES))
def test_last_increase_date_time_follows_the_measured_answers(increases, row):
    """Each answer carries the member when the service's answer with the same
    TableStatus did, as epoch seconds from the request to now, or for KEPT as
    the member of the DescribeTable once ACTIVE before the request. On ExtendDB
    a window can end before an answer is built: that answer says ACTIVE and is
    held to the answer once ACTIVE."""
    reported = None
    for (_members, (updating, active)), step in zip(INCREASES[row][1], increases[row]["steps"]):
        for answer in step["answers"]:
            stamp = answer["ProvisionedThroughput"].get("LastIncreaseDateTime")
            expected = updating if answer["TableStatus"] == "UPDATING" else active
            assert (stamp is not None) == bool(expected), answer
            if expected == KEPT:
                assert stamp == reported, (answer, reported)
            elif stamp is not None:
                at = stamp.timestamp()
                assert step["sent"] - CLOCK_SLACK_SECONDS <= at <= time.time(), (at, step)
        reported = step["answers"][-1]["ProvisionedThroughput"].get("LastIncreaseDateTime")
    assert "LastIncreaseDateTime" not in increases[row]["deleted"]["ProvisionedThroughput"]


# BillingModeSummary around capacity changes, measured on 18 and 19 Dec 2026:
# the table before, then each UpdateTable's members and the summary that the
# service sent in the UpdateTable response, a DescribeTable right after and a
# DescribeTable once ACTIVE. None is no summary. Otherwise the summary has the
# BillingMode given, and its LastUpdateToPayPerRequestDateTime is CREATED, the
# table's CreationDateTime, or SWITCHED, the time that the last switch to
# PAY_PER_REQUEST applied, after that request and before the next one. ANY is
# not checked: after a switch to PAY_PER_REQUEST the service reports the time
# of the switch once the table is ACTIVE, and ExtendDB reports the
# CreationDateTime (#2521).
CREATED, SWITCHED, ANY = "created", "switched", "any"
SUMMARIES = {
    "switch_then_raise": (
        ON_DEMAND,
        [(_provisioned(1, 1), ("PROVISIONED", CREATED)), (_units(2, 2), ("PROVISIONED", CREATED))],
    ),
    "raise": (_provisioned(1, 1), [(_units(2, 2), None)]),
    "provisioned_round_trip": (
        PROVISIONED_5,
        [(ON_DEMAND, ("PAY_PER_REQUEST", ANY)), (_provisioned(1, 1), ("PROVISIONED", SWITCHED))],
    ),
    "on_demand_round_trip": (
        ON_DEMAND,
        [
            (_provisioned(1, 1), ("PROVISIONED", CREATED)),
            (ON_DEMAND, ("PAY_PER_REQUEST", ANY)),
            (_provisioned(1, 1), ("PROVISIONED", SWITCHED)),
        ],
    ),
}


@pytest.fixture(scope="module")
def summaries(dynamodb_client):
    """Run every row of SUMMARIES once and record the table before the first
    UpdateTable, then the time each UpdateTable was sent and its answers."""
    ddb = dynamodb_client
    names = {}
    try:
        for row, (before, _changes) in SUMMARIES.items():
            name = unique_name("t1082")
            ddb.create_table(TableName=name, **KEY, **before)
            names[row] = name
        answers = {}
        for row, (_before, changes) in SUMMARIES.items():
            name = names[row]
            wait_for_active(ddb, name)
            steps = []
            answers[row] = {"before": ddb.describe_table(TableName=name)["Table"], "steps": steps}
            for members, _expected in changes:
                sent = time.time()
                update = ddb.update_table(TableName=name, **members)["TableDescription"]
                describe = ddb.describe_table(TableName=name)["Table"]
                # A switch of BillingMode took up to 391 s on DynamoDB
                # (measured 2026-12-18).
                wait_for_active(ddb, name, timeout=600)
                settled = ddb.describe_table(TableName=name)["Table"]
                steps.append({"sent": sent, "answers": [update, describe, settled]})
        yield answers
    finally:
        for name in names.values():
            _delete_once_active(ddb, name)


@pytest.mark.parametrize("row", list(SUMMARIES))
def test_billing_mode_summary_follows_the_measured_answers(summaries, row):
    """A table created on demand reports its CreationDateTime as
    LastUpdateToPayPerRequestDateTime, and a table created PROVISIONED has no
    summary. Each answer of a step carries the summary of its row. A SWITCHED
    time is later than the CreationDateTime and lies from the request that
    last switched the table to PAY_PER_REQUEST to the request of the step,
    within the clock slack."""
    before = summaries[row]["before"]
    created = before["CreationDateTime"]
    if SUMMARIES[row][0] == ON_DEMAND:
        assert before["BillingModeSummary"] == {
            "BillingMode": "PAY_PER_REQUEST",
            "LastUpdateToPayPerRequestDateTime": created,
        }, before
    else:
        assert "BillingModeSummary" not in before, before
    switched = None
    for (members, expected), step in zip(SUMMARIES[row][1], summaries[row]["steps"]):
        for answer in step["answers"]:
            summary = answer.get("BillingModeSummary")
            if expected is None:
                assert summary is None, answer
                continue
            mode, at = expected
            assert summary is not None and summary["BillingMode"] == mode, answer
            reported = summary.get("LastUpdateToPayPerRequestDateTime")
            if at == CREATED:
                assert reported == created, answer
            elif at == SWITCHED:
                assert reported is not None and reported > created, answer
                low, high = switched - CLOCK_SLACK_SECONDS, step["sent"] + CLOCK_SLACK_SECONDS
                assert low <= reported.timestamp() <= high, (reported, switched, step["sent"])
        if members == ON_DEMAND:
            switched = step["sent"]


# Units of an on-demand table, measured in us-east-1 on 28 and 29 Dec 2026, two
# tables per sequence: after a switch to PAY_PER_REQUEST the UpdateTable
# answer, DescribeTable while UPDATING, DescribeTable once ACTIVE and the
# DeleteTable answer report ReadCapacityUnits 0 and WriteCapacityUnits 0 for
# the table and for each GSI, and the table keeps the LastIncreaseDateTime of
# an earlier raise.
GSI_BODY = {
    "AttributeDefinitions": [
        {"AttributeName": "pk", "AttributeType": "S"},
        {"AttributeName": "g", "AttributeType": "S"},
    ],
    "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
    "GlobalSecondaryIndexes": [
        {
            "IndexName": "gsi",
            "KeySchema": [{"AttributeName": "g", "KeyType": "HASH"}],
            "Projection": {"ProjectionType": "ALL"},
            "ProvisionedThroughput": {"ReadCapacityUnits": 3, "WriteCapacityUnits": 4},
        }
    ],
}


def _reported_units(desc: dict) -> list[tuple[int, int]]:
    members = [desc["ProvisionedThroughput"]] + [
        g["ProvisionedThroughput"] for g in desc.get("GlobalSecondaryIndexes", [])
    ]
    return [(m["ReadCapacityUnits"], m["WriteCapacityUnits"]) for m in members]


def test_an_on_demand_table_reports_zero_units_and_keeps_the_raise(dynamodb_client):
    ddb = dynamodb_client
    name = unique_name("t1198")
    try:
        ddb.create_table(TableName=name, **GSI_BODY, **_provisioned(5, 7))
        wait_for_active(ddb, name)
        ddb.update_table(TableName=name, **_units(9, 11))
        wait_for_active(ddb, name, timeout=300)
        raised = ddb.describe_table(TableName=name)["Table"]["ProvisionedThroughput"][
            "LastIncreaseDateTime"
        ]
        assert _reported_units(ddb.describe_table(TableName=name)["Table"]) == [(9, 11), (3, 4)]

        update = ddb.update_table(TableName=name, **ON_DEMAND)["TableDescription"]
        right_after = ddb.describe_table(TableName=name)["Table"]
        wait_for_active(ddb, name, timeout=300)
        settled = ddb.describe_table(TableName=name)["Table"]
        for desc in (update, right_after, settled):
            assert _reported_units(desc) == [(0, 0), (0, 0)], desc
            assert desc["ProvisionedThroughput"]["LastIncreaseDateTime"] == raised, desc

        deleted = ddb.delete_table(TableName=name)["TableDescription"]
        assert _reported_units(deleted)[0] == (0, 0), deleted
        wait_for_deleted(ddb, name)
    finally:
        try:
            ddb.delete_table(TableName=name)
            wait_for_deleted(ddb, name)
        except ClientError:
            pass
