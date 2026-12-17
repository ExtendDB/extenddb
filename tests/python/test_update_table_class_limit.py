# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""The limit on the TableClass changes of a table.

Measured on Amazon DynamoDB in us-east-1 on 16 Dec 2026 (client retries off),
on PAY_PER_REQUEST tables keyed on one S attribute. The service allows two
TableClass changes of a table in 30 days. A TableClass equal to the class in
force is served and is not counted, and the class that CreateTable names is not
counted. After two changes the service refuses every TableClass, the class in
force included, with LimitExceededException, and the table keeps its class.
The service does not count the requests that it refuses for another reason.
These are a class outside its set, a TableClass beside another member, and a
TableClass sent while a class change applies. It refuses the last one ahead of
the limit.

Runs against ExtendDB (DYNAMODB_ENDPOINT) and against the service. The test
waits until each class change has applied before it sends the next request,
unless the row sends that request at once. On ExtendDB a class change applies
for control_plane_delay_seconds (0.05 s in the test runs). There a row is
skipped when its request sent at once was served after that time. ExtendDB
serves a class outside its set (#1052) and a TableClass beside another member
(#2348), and does not count them. On ExtendDB, a row with such a request
checks every other answer and reports an expected failure.
"""

from __future__ import annotations

import threading
import time

import pytest
from botocore.exceptions import ClientError

from helpers import make_dynamodb_client, unique_name, wait_for_active, wait_for_deleted
from warm_throughput_helpers import EXTENDDB_WINDOW_SECONDS

KEY = {
    "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
    "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
    "BillingMode": "PAY_PER_REQUEST",
}
STANDARD = "STANDARD"
IA = "STANDARD_INFREQUENT_ACCESS"
SERVED = (200, None, None)
LIMIT = (
    400,
    "LimitExceededException",
    "Subscriber limit exceeded: Updates to TableClass are limited to 2 times in 30 day(s).",
)
VALUE = (
    400,
    "ValidationException",
    "Invalid table-class parameter provided. Please try again with a valid table-class "
    "value: [STANDARD, STANDARD_INFREQUENT_ACCESS].",
)
ONLY = (
    400,
    "ValidationException",
    "One or more parameter values were invalid: TableClass modification must be the only "
    "operation in the request",
)
THROTTLED = (
    400,
    "ThrottlingException",
    "The rate of control plane requests made by this account is too high",
)


def in_progress(name: str, table_class: str) -> tuple:
    """The answer to a TableClass sent while a change to `table_class` applies."""
    return (
        400,
        "ResourceInUseException",
        "Attempt to change a resource which is still in use: Can't update table class when a "
        f"table class update is in progress. Table: {name} TableClassUpdateInProgress: "
        f"{table_class}",
    )


AT_ONCE = "at once"

# The TableClass that CreateTable names (None: none); each UpdateTable in the
# order sent, as its members beside TableName, the service's answer (a class
# name in place of an answer: in_progress of that class), and the issue of
# the gap when ExtendDB serves the request, or AT_ONCE when it is sent right
# after the request before it; and the class the table holds at the end.
ROWS = {
    "created_without_class": (
        None,
        [
            ({"TableClass": STANDARD}, SERVED),
            ({"TableClass": STANDARD}, SERVED),
            ({"TableClass": IA}, SERVED),
            ({"TableClass": STANDARD}, SERVED),
            ({"TableClass": STANDARD}, LIMIT),
            ({"TableClass": IA}, LIMIT),
        ],
        STANDARD,
    ),
    "created_infrequent_access": (
        IA,
        [
            ({"TableClass": STANDARD}, SERVED),
            ({"TableClass": IA}, SERVED),
            ({"TableClass": STANDARD}, LIMIT),
            ({"TableClass": IA}, LIMIT),
        ],
        IA,
    ),
    "class_outside_its_set": (
        None,
        [
            ({"TableClass": "BOGUS"}, VALUE, "#1052"),
            ({"TableClass": IA}, SERVED),
            ({"TableClass": STANDARD}, SERVED),
            ({"TableClass": IA}, LIMIT),
        ],
        STANDARD,
    ),
    "class_beside_deletion_protection": (
        None,
        [
            ({"TableClass": IA, "DeletionProtectionEnabled": True}, ONLY, "#2348"),
            ({"TableClass": STANDARD}, SERVED),
            ({"TableClass": IA}, SERVED),
        ],
        IA,
    ),
    "class_beside_billing_mode": (
        None,
        [
            ({"TableClass": IA, "BillingMode": "PAY_PER_REQUEST"}, ONLY, "#2348"),
            ({"TableClass": STANDARD}, SERVED),
            ({"TableClass": IA}, SERVED),
        ],
        IA,
    ),
    "class_while_a_class_change_applies": (
        None,
        [
            ({"TableClass": IA}, SERVED),
            ({"TableClass": STANDARD}, IA, AT_ONCE),
            ({"TableClass": STANDARD}, SERVED),
            ({"TableClass": IA}, LIMIT),
        ],
        STANDARD,
    ),
}

# Concurrent UpdateTable calls of a burst, and bursts on ExtendDB (one on the
# service, where a class change takes seconds to apply).
BURST = 10
EXTENDDB_BURSTS = 10


def _class(table: dict) -> str:
    return (table.get("TableClassSummary") or {}).get("TableClass", STANDARD)


def _wait_for_class(ddb, name: str, table_class: str, timeout: float = 300.0) -> None:
    """Wait until DescribeTable reports the table ACTIVE with `table_class`.
    The service applied each class change in 6 to 20 s."""
    deadline = time.monotonic() + timeout
    delay = 0.1
    while True:
        table = ddb.describe_table(TableName=name)["Table"]
        if table["TableStatus"] == "ACTIVE" and _class(table) == table_class:
            return
        if time.monotonic() > deadline:
            raise TimeoutError(f"{name}: {table['TableStatus']}, {_class(table)}")
        time.sleep(delay)
        delay = min(delay * 2, 2.0)


def _answer(ddb, **kwargs) -> tuple:
    try:
        ddb.update_table(**kwargs)
        return SERVED
    except ClientError as e:
        return (
            e.response["ResponseMetadata"]["HTTPStatusCode"],
            e.response["Error"]["Code"],
            e.response["Error"]["Message"],
        )


def _burst(endpoint_url, name: str) -> list:
    """The answers to BURST UpdateTable calls sent at one barrier, each on a
    client of its own: STANDARD_INFREQUENT_ACCESS from the even threads,
    STANDARD from the odd ones."""
    clients = [make_dynamodb_client(endpoint_url) for _ in range(BURST)]
    barrier = threading.Barrier(BURST)
    answers: list = [None] * BURST

    def send(i: int) -> None:
        barrier.wait(timeout=60)
        answers[i] = _answer(clients[i], TableName=name, TableClass=IA if i % 2 == 0 else STANDARD)

    threads = [threading.Thread(target=send, args=(i,)) for i in range(BURST)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    return answers


def _clean_up(ddb, names: list[str], protected: set[str]) -> None:
    """Delete every table, each one even when another one fails or times out."""
    for name in names:
        try:
            if name in protected:
                ddb.update_table(TableName=name, DeletionProtectionEnabled=False)
            ddb.delete_table(TableName=name)
            wait_for_deleted(ddb, name)
        except (ClientError, TimeoutError):
            pass


@pytest.fixture(scope="module")
def run(dynamodb_client, is_extenddb):
    """Send the requests of every row once, in order, and record each answer,
    the class each table holds at the end, and whether a request sent at once
    was served after ExtendDB's window could have ended."""
    ddb = dynamodb_client
    names = {row: unique_name("t2013") for row in ROWS}
    protected: set[str] = set()
    results: dict = {}
    try:
        for row, (created, _requests, _final) in ROWS.items():
            extra = {"TableClass": created} if created else {}
            ddb.create_table(TableName=names[row], **KEY, **extra)
        for row, (_created, requests, _final) in ROWS.items():
            name = names[row]
            wait_for_active(ddb, name, timeout=120)
            answers = []
            late = False
            applying = None
            sent = time.monotonic()
            for members, _expected, *flag in requests:
                if "DeletionProtectionEnabled" in members:
                    protected.add(name)
                if flag != [AT_ONCE]:
                    if applying:
                        _wait_for_class(ddb, name, applying)
                    sent = time.monotonic()
                answer = _answer(ddb, TableName=name, **members)
                answers.append(answer)
                if flag == [AT_ONCE] and answer == SERVED:
                    late = is_extenddb and time.monotonic() - sent >= EXTENDDB_WINDOW_SECONDS
                if answer == SERVED:
                    applying = members["TableClass"]
            if applying:
                _wait_for_class(ddb, name, applying)
            table = ddb.describe_table(TableName=name)["Table"]
            results[row] = {"name": name, "answers": answers, "class": _class(table), "late": late}
        yield results
    finally:
        _clean_up(ddb, list(names.values()), protected)


@pytest.mark.parametrize("row", list(ROWS))
def test_every_table_class_is_refused_after_two_changes(run, row, is_extenddb):
    _created, requests, final = ROWS[row]
    got = run[row]
    if got["late"]:
        pytest.skip("the request sent at once was served after the UPDATING window could end")
    gaps = []
    for (members, expected, *flag), answer in zip(requests, got["answers"], strict=True):
        if isinstance(expected, str):
            expected = in_progress(got["name"], expected)
        if is_extenddb and flag and flag[0] != AT_ONCE and answer != expected:
            gaps.append(flag[0])
            continue
        assert answer == expected, members
    assert got["class"] == final
    if gaps:
        pytest.xfail(f"ExtendDB serves a request that the service refuses ({', '.join(gaps)})")


@pytest.fixture(scope="module")
def bursts(dynamodb_client, endpoint_url, is_extenddb):
    """Per burst: a new table, created with no TableClass (even bursts) or
    with STANDARD_INFREQUENT_ACCESS (odd ones), BURST UpdateTable calls at
    one barrier (even threads STANDARD_INFREQUENT_ACCESS, odd STANDARD), then
    the class not in force, one at a time after each change applied, until a
    refusal. The class the table was created with, the answers of the burst,
    the class after it, the answers of the single requests, and the class at
    the end."""
    ddb = dynamodb_client
    names: list[str] = []
    trials = []
    try:
        for i in range(EXTENDDB_BURSTS if is_extenddb else 1):
            name = unique_name("t2013")
            names.append(name)
            created = IA if i % 2 else STANDARD
            ddb.create_table(TableName=name, **KEY, **({"TableClass": IA} if i % 2 else {}))
            wait_for_active(ddb, name, timeout=120)
            answers = _burst(endpoint_url, name)
            wait_for_active(ddb, name, timeout=300)
            after = _class(ddb.describe_table(TableName=name)["Table"])
            singles = []
            for _ in range(3):
                other = STANDARD if _class(ddb.describe_table(TableName=name)["Table"]) == IA else IA
                answer = _answer(ddb, TableName=name, TableClass=other)
                singles.append(answer)
                if answer != SERVED:
                    break
                _wait_for_class(ddb, name, other)
            table = ddb.describe_table(TableName=name)["Table"]
            trials.append(
                {
                    "name": name,
                    "created": created,
                    "burst": answers,
                    "after": after,
                    "singles": singles,
                    "class": _class(table),
                }
            )
        yield trials
    finally:
        _clean_up(ddb, names, set())


def test_a_burst_of_class_changes_counts_every_change_it_applies(bursts, is_extenddb):
    """Every change the burst applies is counted, so the single requests stop
    at the limit with the table back at the class it was created with after
    two changes. A request refused while a class change applies names the
    class being applied: the other class when the burst applied one change,
    and either class when it applied two."""
    for trial in bursts:
        created = trial["created"]
        other = STANDARD if created == IA else IA
        applied = {other} if trial["after"] == other else {other, created}
        allowed = {SERVED, LIMIT} | {in_progress(trial["name"], c) for c in applied}
        if not is_extenddb:
            allowed.add(THROTTLED)
        assert set(trial["burst"]) <= allowed, trial
        assert trial["singles"][-1] == LIMIT, trial
        assert trial["class"] == created, trial
