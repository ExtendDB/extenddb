# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""A GSI added by UpdateTable walks the two CREATING phases the service reports.

Measured against Amazon DynamoDB on 2026-10-26 (us-east-1, a 3000-item table,
two runs) with whole strings, both refusals ValidationException:

- CREATING, ``Backfilling: false``: Query and Scan on the index answer
  ``The table does not have the specified index: gsi_slow``
- CREATING, ``Backfilling: true``: both answer
  ``Cannot read from backfilling global secondary index: gsi_slow``
- ACTIVE: ``Backfilling`` is absent and both are served

Measured against the service on 2026-12-08 for PartiQL reads of the index:

- In each phase, ``SELECT COUNT(*)`` is refused with ``Unexpected path
  component at 1:8:5``, by ExecuteStatement and as its own statement in a
  BatchExecuteStatement, whose read of a base item returns the item.
- Once ``Backfilling`` is true, a SELECT with ``ConsistentRead`` gets the
  refusal of a strong read of a GSI, and a SELECT in a BatchExecuteStatement
  gets the refusal of a batch read without the full primary key, as on an
  ACTIVE index.
- Once ``Backfilling`` is true, the description of the index also lists
  WarmThroughput, which ExtendDB does not report there. The test reads
  IndexStatus and Backfilling from the description and compares no member
  set.

The other answers to a PartiQL read of a CREATING index are ExtendDB's,
derived from the same index lookup as Query and Scan: in the first phase the
PartiQL text for an index the table does not have, which carries no index
name, and in the second the backfilling sentence for ExecuteStatement. A
strong read in the first phase is not measured, so it has no row there. The
order of the refusals of a projected call and a strong read (ExecuteStatement
``SELECT COUNT(*)`` with ``ConsistentRead``) is ExtendDB's and not measured,
and the test sends no such request.

Once ``Backfilling`` is true, a SELECT of the index in a
BatchExecuteStatement counts as a read, by the rule for an ACTIVE index, so a
batch that also writes is refused as a whole. That answer is ExtendDB's and
not measured in the backfilling phase.

On the service the first phase lasted about 30 s and the second about 480 s.
ExtendDB builds a three-item index in milliseconds, so the test sets the
``gsi_creating_phase_delay_ms:<table>`` hold, which lengthens both phases, and
is therefore ExtendDB-only. Setting it needs the admin credentials that
``devtools/run-tests`` exports.
"""

from __future__ import annotations

import os
import threading
import time

import botocore.exceptions
import pytest
import requests

from helpers import make_dynamodb_client

GSI = "gsi_slow"
NOT_FOUND = f"The table does not have the specified index: {GSI}"
NOT_FOUND_STATEMENT = "The table does not have the specified index"
BATCH_KEY_REQUIRED = (
    "Select statements within BatchExecuteStatement must specify the primary key in the "
    "where clause."
)
BACKFILLING = f"Cannot read from backfilling global secondary index: {GSI}"
PROJECTED_CALL = "Unexpected path component at 1:8:5"
STRONG_READ = "Strongly consistent read is not supported on Global Secondary Indexes"
MIXED = "Read and write requests together in the same batch is not supported."
WRITE = "BatchExecuteStatement with a write"
HOLD_MS = 2000
ABSENT = "absent"


def _refused(message):
    return (400, "ValidationException", message)


def _batch_of(index_answer):
    """A BatchExecuteStatement answer: the statement on the index gets
    ``index_answer``, and the read of a base item gets the item."""
    return (200, [index_answer, ("ITEM", "p0")])


# The answer to each request in each state DescribeTable reports. A request
# with no row in a state is not measured in it.
EXPECTED = {
    ("CREATING", False): {
        "Query": _refused(NOT_FOUND),
        "Scan": _refused(NOT_FOUND),
        "ExecuteStatement": _refused(NOT_FOUND_STATEMENT),
        "ExecuteStatement COUNT(*)": _refused(PROJECTED_CALL),
        "BatchExecuteStatement": _batch_of(("ValidationError", NOT_FOUND_STATEMENT)),
        "BatchExecuteStatement COUNT(*)": _batch_of(("ValidationError", PROJECTED_CALL)),
    },
    ("CREATING", True): {
        "Query": _refused(BACKFILLING),
        "Scan": _refused(BACKFILLING),
        "ExecuteStatement": _refused(BACKFILLING),
        "ExecuteStatement COUNT(*)": _refused(PROJECTED_CALL),
        "ExecuteStatement ConsistentRead": _refused(STRONG_READ),
        "BatchExecuteStatement": _batch_of(("ValidationError", BATCH_KEY_REQUIRED)),
        "BatchExecuteStatement COUNT(*)": _batch_of(("ValidationError", PROJECTED_CALL)),
        WRITE: _refused(MIXED),
    },
    ("ACTIVE", ABSENT): {
        "Query": (200, 3),
        "Scan": (200, 3),
        "ExecuteStatement": (200, 3),
        "ExecuteStatement COUNT(*)": _refused(PROJECTED_CALL),
        "ExecuteStatement ConsistentRead": _refused(STRONG_READ),
        "BatchExecuteStatement": _batch_of(("ValidationError", BATCH_KEY_REQUIRED)),
        "BatchExecuteStatement COUNT(*)": _batch_of(("ValidationError", PROJECTED_CALL)),
        WRITE: _refused(MIXED),
    },
}

_extenddb_only = pytest.mark.skipif(
    os.environ.get("EXTENDDB_VALIDATION_MODE", "").lower() == "true",
    reason="extenddb_only: skipped in validation mode",
)


def _set_hold(endpoint: str, table: str, ms: int) -> None:
    password = os.environ.get("EXTENDDB_ADMIN_PASSWORD", "").strip()
    if not password:
        pytest.fail("EXTENDDB_ADMIN_PASSWORD is required to set the GSI phase hold")
    user = os.environ.get("EXTENDDB_ADMIN_USER", "admin")
    ca_cert = os.environ.get("EXTENDDB_CA_CERT", "")
    response = requests.put(
        f"{endpoint.rstrip('/')}/management/settings/gsi_creating_phase_delay_ms:{table}",
        auth=(user, password),
        json={"value": str(ms)},
        timeout=30,
        verify=ca_cert if ca_cert else False,
    )
    assert response.ok, f"setting the phase hold failed: {response.status_code} {response.text}"


def _answer(call, served, **kwargs):
    """``(status, served(response))`` for an answered call, ``(status, code,
    message)`` for a refused one."""
    try:
        response = call(**kwargs)
    except botocore.exceptions.ClientError as e:
        error = e.response["Error"]
        return (e.response["ResponseMetadata"]["HTTPStatusCode"], error["Code"], error["Message"])
    return (response["ResponseMetadata"]["HTTPStatusCode"], served(response))


def _count(response):
    return response["Count"] if "Count" in response else len(response["Items"])


def _statements(response):
    """Each statement's answer: ``(code, message)``, ``("ITEM", pk)``, or
    ``("OK",)`` for a statement that ran and returned no item."""
    return [
        (r["Error"]["Code"], r["Error"]["Message"]) if "Error" in r
        else ("ITEM", r["Item"]["pk"]["S"]) if "Item" in r
        else ("OK",)
        for r in response["Responses"]
    ]


def _answers(client, table: str, state):
    """The answer to each request of ``EXPECTED`` that names the index, in
    ``state``, the state DescribeTable reported before the reads."""
    index = f"\"{table}\".\"{GSI}\""
    read = f"SELECT * FROM {index} WHERE g = 'v'"
    count = f"SELECT COUNT(*) FROM {index}"
    item = {"Statement": f"SELECT * FROM \"{table}\" WHERE pk = 'p0'"}
    answers = {
        "Query": _answer(
            client.query,
            _count,
            TableName=table,
            IndexName=GSI,
            KeyConditionExpression="g = :v",
            ExpressionAttributeValues={":v": {"S": "v"}},
        ),
        "Scan": _answer(client.scan, _count, TableName=table, IndexName=GSI),
        "ExecuteStatement": _answer(client.execute_statement, _count, Statement=read),
        "ExecuteStatement COUNT(*)": _answer(client.execute_statement, _count, Statement=count),
        "ExecuteStatement ConsistentRead": _answer(
            client.execute_statement, _count, Statement=read, ConsistentRead=True
        ),
        "BatchExecuteStatement": _answer(
            client.batch_execute_statement, _statements, Statements=[{"Statement": read}, item]
        ),
        "BatchExecuteStatement COUNT(*)": _answer(
            client.batch_execute_statement, _statements, Statements=[{"Statement": count}, item]
        ),
    }
    # Only in a state whose row has it, so that the test writes no item
    # before the backfill starts: on SQLite such a write waits for the build,
    # and the loop can miss the second phase.
    if WRITE in EXPECTED.get(state, {}):
        write = {"Statement": f"INSERT INTO \"{table}\" VALUE {{'pk': 'w0'}}"}
        answers[WRITE] = _answer(
            client.batch_execute_statement, _statements, Statements=[{"Statement": read}, write]
        )
    return answers


def _gsi(client, table: str):
    gsis = client.describe_table(TableName=table)["Table"].get("GlobalSecondaryIndexes", [])
    return next((g for g in gsis if g["IndexName"] == GSI), None)


@_extenddb_only
def test_added_gsi_reports_backfilling_and_refuses_reads_by_phase(
    dynamodb_client, endpoint_url, table_factory
):
    if endpoint_url is None:
        pytest.skip("the phase hold is an ExtendDB setting")
    table = table_factory()
    for n in range(3):
        dynamodb_client.put_item(
            TableName=table, Item={"pk": {"S": f"p{n}"}, "g": {"S": "v"}}
        )
    _set_hold(endpoint_url, table, HOLD_MS)

    # UpdateTable answers only once the index is ACTIVE on some backends, so it
    # runs on its own client in a thread while this one watches the phases.
    failures: list[Exception] = []

    def add_gsi() -> None:
        try:
            make_dynamodb_client(endpoint_url).update_table(
                TableName=table,
                AttributeDefinitions=[{"AttributeName": "g", "AttributeType": "S"}],
                GlobalSecondaryIndexUpdates=[{"Create": {
                    "IndexName": GSI,
                    "KeySchema": [{"AttributeName": "g", "KeyType": "HASH"}],
                    "Projection": {"ProjectionType": "ALL"},
                }}],
            )
        except Exception as e:  # reported after the join
            failures.append(e)

    updater = threading.Thread(target=add_gsi)
    updater.start()
    try:
        # Phases seen, in order: 1 is Backfilling false, 2 is true, 3 is ACTIVE.
        # A reading counts only when DescribeTable agrees before and after the
        # reads, so a phase change between them is read again.
        seen: list[int] = []
        deadline = time.monotonic() + 120
        while seen[-1:] != [3]:
            assert time.monotonic() < deadline, f"no ACTIVE state; seen {seen}"
            before = _gsi(dynamodb_client, table)
            state = None if before is None else (
                before["IndexStatus"], before.get("Backfilling", ABSENT)
            )
            answers = _answers(dynamodb_client, table, state)
            after = _gsi(dynamodb_client, table)
            if before is None or before != after:
                time.sleep(0.05)
                continue
            if state not in EXPECTED:
                pytest.fail(f"a state the service does not report: {state}")
            expected = EXPECTED[state]
            assert {name: answers[name] for name in expected} == expected, state
            phase = list(EXPECTED).index(state) + 1
            if seen[-1:] != [phase]:
                assert not seen or seen[-1] < phase, f"phase {phase} after {seen}"
                seen.append(phase)
            time.sleep(0.05)
        assert seen == [1, 2, 3], seen
    finally:
        updater.join(timeout=120)
        _set_hold(endpoint_url, table, 0)
    assert not failures, failures
