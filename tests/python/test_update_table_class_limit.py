# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""The limit on the TableClass changes of a table.

Measured on Amazon DynamoDB in us-east-1 on 16 Dec 2026 (client retries off),
on PAY_PER_REQUEST tables keyed on one S attribute. The service allows two
TableClass changes of a table in 30 days. A TableClass equal to the class in
force is served and is not counted, and the class that CreateTable names is not
counted. After two changes the service refuses every TableClass, the class in
force included, with LimitExceededException, and the table keeps its class.

Runs against ExtendDB (DYNAMODB_ENDPOINT) and against the service. Each request
is sent after the change before it applied: the service refuses a TableClass
while a class change applies.
"""

from __future__ import annotations

import time

import pytest
from botocore.exceptions import ClientError

from helpers import unique_name, wait_for_active, wait_for_deleted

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

# The TableClass that CreateTable names (None: none), the TableClass of each
# UpdateTable in the order sent with the service's answer, and the class the
# table holds at the end.
ROWS = {
    "created_without_class": (
        None,
        [
            (STANDARD, SERVED),
            (STANDARD, SERVED),
            (IA, SERVED),
            (STANDARD, SERVED),
            (STANDARD, LIMIT),
            (IA, LIMIT),
        ],
        STANDARD,
    ),
    "created_infrequent_access": (
        IA,
        [(STANDARD, SERVED), (IA, SERVED), (STANDARD, LIMIT), (IA, LIMIT)],
        IA,
    ),
}


def _class(table: dict) -> str:
    return (table.get("TableClassSummary") or {}).get("TableClass", STANDARD)


def _wait_for_class(ddb, name: str, table_class: str, timeout: float = 300.0) -> None:
    """Wait until DescribeTable reports the table ACTIVE with `table_class`.
    The service applied each class change in about 20 s."""
    deadline = time.monotonic() + timeout
    while True:
        table = ddb.describe_table(TableName=name)["Table"]
        if table["TableStatus"] == "ACTIVE" and _class(table) == table_class:
            return
        if time.monotonic() > deadline:
            raise TimeoutError(f"{name}: {table['TableStatus']}, {_class(table)}")
        time.sleep(2)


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


@pytest.fixture(scope="module")
def run(dynamodb_client):
    """Send the requests of every row once, in order, and record each answer
    and the class each table holds at the end."""
    ddb = dynamodb_client
    names = {row: unique_name("t2013") for row in ROWS}
    results: dict = {}
    try:
        for row, (created, _requests, _final) in ROWS.items():
            extra = {"TableClass": created} if created else {}
            ddb.create_table(TableName=names[row], **KEY, **extra)
        for row, (_created, requests, _final) in ROWS.items():
            name = names[row]
            wait_for_active(ddb, name, timeout=120)
            answers = []
            for table_class, _expected in requests:
                answer = _answer(ddb, TableName=name, TableClass=table_class)
                answers.append(answer)
                if answer == SERVED:
                    _wait_for_class(ddb, name, table_class)
            table = ddb.describe_table(TableName=name)["Table"]
            results[row] = {"answers": answers, "class": _class(table)}
        yield results
    finally:
        for name in names.values():
            try:
                ddb.delete_table(TableName=name)
                wait_for_deleted(ddb, name)
            except ClientError:
                pass


@pytest.mark.parametrize("row", list(ROWS))
def test_every_table_class_is_refused_after_two_changes(run, row):
    _created, requests, final = ROWS[row]
    assert run[row]["answers"] == [answer for _class, answer in requests]
    assert run[row]["class"] == final
