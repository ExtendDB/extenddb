# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""TransactWriteItems and ExecuteTransaction sent concurrently with one
ClientRequestToken.

Measured against Amazon DynamoDB in us-east-1 on 2026-12-08, 2026-12-09
and 2026-12-10, client retries off, the sends released at one barrier, each
shape at least three rounds; each clause below gives its own date where it
comes from one of them:

- Eight sends of a transaction that commits (Puts or INSERTs and an `ADD c
  :one` or `SET c = c + 1` on a counter): one send answers 200 with
  WriteCapacityUnits, and the counter reads 1. Each other send answers 200
  with ReadCapacityUnits, a replay, or TransactionInProgressException with
  `Message` "Transaction from previous request is still in progress": all
  seven answered TransactionInProgressException in most rounds, and one or
  more replayed in others.
- Eight sends of a transaction that cancels (a ConditionCheck
  `attribute_exists(pk)` on a missing key, or an INSERT of an existing
  item): each send answers TransactionCanceledException or
  TransactionInProgressException, and nothing is written. The service also
  answered InternalServerError to 1 of 24 such sends at 8 (2026-12-08), 0
  of 48 (2026-12-09), 2 in 1 of 4 rounds and 0 in 20 other rounds
  (2026-12-10), and to 1 to 5 of 32 at 32 (0 to 6 of 32 per round, 22 of
  256 sends, on 2026-12-10), so the cancel tests accept at most two
  InternalServerError among the 8 answers.
- Eight sends of a committed token at once, 0.2 s and 1 s after the
  commit: 160 of 160 replayed (2026-12-10).
- A send of 99 Puts and `ADD c :one` in flight, and 7 sends of the same
  token with another ReturnConsumedCapacity 5 ms later: 133 of 140 answered
  IdempotentParameterMismatchException. In the one round where one of the
  7 won the token, the first send answered the mismatch and the other 6
  TransactionInProgressException (2026-12-10).
- A same-token send after a cancelled one, with the condition then true:
  200 with WriteCapacityUnits, and the items are written. The token of a
  cancelled transaction does not answer as a replay. (A send after the cancel
  with other parameters answers IdempotentParameterMismatchException, so both
  sends here carry the same ReturnConsumedCapacity.)

Measured again on 2026-12-10, with retries off and 8 sends per round:
413 of 448 losers of a committing transaction and 111 of 128 sends of a
cancelling one answered TransactionInProgressException, at or before the
winner's answer. A client with `max_attempts: 1` retries
TransactionInProgressException once, and each loser then replays, so the
client here sets `total_max_attempts`.

The tests run against both Amazon DynamoDB and ExtendDB.
"""

from __future__ import annotations

import os
import threading
import time
import uuid

import boto3
import pytest
from botocore.config import Config
from botocore.exceptions import ClientError

from conftest import HandshakeRetryClient, _is_real_dynamodb, configured_backend, scoped_table

SENDS = 8
PUTS = 20
IN_PROGRESS_MESSAGE = "Transaction from previous request is still in progress"
# The most InternalServerError answers the service gave to 8 sends of a
# cancelling transaction in one round.
MAX_SERVICE_ERRORS = 2
# Rounds of each concurrent shape. The service answered
# TransactionInProgressException to 413 of 448 losers of a committing
# transaction and 111 of 128 sends of a cancelling one (2026-12-10), so
# three rounds give it at least once.
ROUNDS = 3
# Backends whose second send waits for the first and never answers
# TransactionInProgressException (#1767): measured on 2026-12-10, 8 sends
# per round, 0 of 168 losers of committing transactions and 0 of 64 sends
# of a cancelling one on each.
WAITING_BACKENDS = {"sqlite", "mongodb"}


@pytest.fixture(scope="module")
def client(endpoint_url):
    kwargs: dict = {
        "service_name": "dynamodb",
        "region_name": os.environ.get("AWS_DEFAULT_REGION", "us-east-1"),
        "config": Config(
            retries={"total_max_attempts": 1, "mode": "standard"},
            max_pool_connections=SENDS * 2,
            read_timeout=120,
        ),
    }
    if endpoint_url:
        kwargs["endpoint_url"] = endpoint_url
        if endpoint_url.startswith("https://"):
            kwargs["verify"] = False
    return HandshakeRetryClient(boto3.client(**kwargs))


@pytest.fixture(scope="module")
def table(dynamodb_client):
    with scoped_table(dynamodb_client) as name:
        yield name


def _puts(table: str, prefix: str) -> list[dict]:
    return [
        {"Put": {"TableName": table, "Item": {"pk": {"S": f"{prefix}-{i:02d}"}}}}
        for i in range(PUTS)
    ]


def _failing_check(table: str, key: str) -> dict:
    return {
        "ConditionCheck": {
            "TableName": table,
            "Key": {"pk": {"S": key}},
            "ConditionExpression": "attribute_exists(pk)",
        }
    }


def _send_concurrently(client, items: list[dict], token: str) -> list[dict]:
    """Send `items` SENDS times at once with `token`; return each answer as
    {"capacity": ConsumedCapacity} or {"error": (code, message)}."""
    return _concurrently(
        lambda: client.transact_write_items(
            TransactItems=items, ClientRequestToken=token, ReturnConsumedCapacity="TOTAL"
        )
    )


def _execute_concurrently(client, statements: list[dict], token: str) -> list[dict]:
    """The same for an ExecuteTransaction of `statements`."""
    return _concurrently(
        lambda: client.execute_transaction(
            TransactStatements=statements,
            ClientRequestToken=token,
            ReturnConsumedCapacity="TOTAL",
        )
    )


def _concurrently(send) -> list[dict]:
    answers: list[dict] = []
    lock = threading.Lock()
    start = threading.Barrier(SENDS)

    def one() -> None:
        start.wait()
        try:
            resp = send()
            answer = {"capacity": resp["ConsumedCapacity"]}
        except ClientError as e:
            answer = {"error": (e.response["Error"]["Code"], e.response["Error"].get("Message"))}
        with lock:
            answers.append(answer)

    threads = [threading.Thread(target=one) for _ in range(SENDS)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    return answers


def _written(dynamodb_client, table: str, prefix: str) -> int:
    resp = dynamodb_client.batch_get_item(
        RequestItems={
            table: {
                "Keys": [{"pk": {"S": f"{prefix}-{i:02d}"}} for i in range(PUTS)],
                "ConsistentRead": True,
            }
        }
    )
    return len(resp["Responses"].get(table, []))


def _concurrent_sends_of_a_committing_transaction_apply_it_once_round(
    client, dynamodb_client, table
):
    prefix = uuid.uuid4().hex[:12]
    counter = f"{prefix}-counter"
    items = _puts(table, prefix) + [
        {
            "Update": {
                "TableName": table,
                "Key": {"pk": {"S": counter}},
                "UpdateExpression": "ADD c :one",
                "ExpressionAttributeValues": {":one": {"N": "1"}},
            }
        }
    ]
    answers = _send_concurrently(client, items, f"tok-{uuid.uuid4().hex}")

    _assert_committed_once(answers)
    got = dynamodb_client.get_item(
        TableName=table, Key={"pk": {"S": counter}}, ConsistentRead=True
    )
    assert got["Item"]["c"] == {"N": "1"}
    assert _written(dynamodb_client, table, prefix) == PUTS
    return answers


def _concurrent_sends_of_a_cancelling_transaction_write_nothing_round(
    client, dynamodb_client, table
):
    prefix = uuid.uuid4().hex[:12]
    items = _puts(table, prefix) + [_failing_check(table, f"{prefix}-missing")]
    answers = _send_concurrently(client, items, f"tok-{uuid.uuid4().hex}")

    _assert_cancelled(answers)
    assert _written(dynamodb_client, table, prefix) == 0
    return answers


def _assert_committed_once(answers: list[dict]) -> None:
    writes = [a for a in answers if "WriteCapacityUnits" in a.get("capacity", [{}])[0]]
    reads = [a for a in answers if "ReadCapacityUnits" in a.get("capacity", [{}])[0]]
    in_progress = [
        a
        for a in answers
        if a.get("error") == ("TransactionInProgressException", IN_PROGRESS_MESSAGE)
    ]
    assert len(writes) == 1, answers
    assert len(reads) + len(in_progress) == SENDS - 1, answers


def _assert_cancelled(answers: list[dict]) -> None:
    codes = []
    for a in answers:
        assert "error" in a, answers
        code, message = a["error"]
        assert code in (
            "TransactionCanceledException",
            "TransactionInProgressException",
            "InternalServerError",
        ), a
        if code == "TransactionInProgressException":
            assert message == IN_PROGRESS_MESSAGE
        codes.append(code)
    assert "TransactionCanceledException" in codes, answers
    assert codes.count("InternalServerError") <= MAX_SERVICE_ERRORS, answers


def _statements(table: str, prefix: str, last: dict) -> list[dict]:
    return [
        {
            "Statement": f'INSERT INTO "{table}" VALUE {{\'pk\': ?}}',
            "Parameters": [{"S": f"{prefix}-{i:02d}"}],
        }
        for i in range(10)
    ] + [last]


def _written_ten(dynamodb_client, table: str, prefix: str) -> int:
    resp = dynamodb_client.batch_get_item(
        RequestItems={
            table: {
                "Keys": [{"pk": {"S": f"{prefix}-{i:02d}"}} for i in range(10)],
                "ConsistentRead": True,
            }
        }
    )
    return len(resp["Responses"].get(table, []))


def _concurrent_execute_transactions_that_commit_apply_once_round(client, dynamodb_client, table):
    prefix = uuid.uuid4().hex[:12]
    counter = f"{prefix}-counter"
    dynamodb_client.put_item(TableName=table, Item={"pk": {"S": counter}, "c": {"N": "0"}})
    statements = _statements(
        table,
        prefix,
        {
            "Statement": f'UPDATE "{table}" SET c = c + 1 WHERE pk = ?',
            "Parameters": [{"S": counter}],
        },
    )
    answers = _execute_concurrently(client, statements, f"tok-{uuid.uuid4().hex}")

    _assert_committed_once(answers)
    got = dynamodb_client.get_item(
        TableName=table, Key={"pk": {"S": counter}}, ConsistentRead=True
    )
    assert got["Item"]["c"] == {"N": "1"}
    assert _written_ten(dynamodb_client, table, prefix) == 10
    return answers


def _concurrent_execute_transactions_that_cancel_write_nothing_round(
    client, dynamodb_client, table
):
    prefix = uuid.uuid4().hex[:12]
    existing = f"{prefix}-existing"
    dynamodb_client.put_item(TableName=table, Item={"pk": {"S": existing}})
    statements = _statements(
        table,
        prefix,
        {
            "Statement": f'INSERT INTO "{table}" VALUE {{\'pk\': ?}}',
            "Parameters": [{"S": existing}],
        },
    )
    answers = _execute_concurrently(client, statements, f"tok-{uuid.uuid4().hex}")

    _assert_cancelled(answers)
    assert _written_ten(dynamodb_client, table, prefix) == 0
    return answers


def test_a_send_after_a_cancel_runs_as_a_new_request(client, dynamodb_client, table):
    prefix = uuid.uuid4().hex[:12]
    gate = f"{prefix}-gate"
    items = _puts(table, prefix)[:5] + [_failing_check(table, gate)]
    token = f"tok-{uuid.uuid4().hex}"

    with pytest.raises(ClientError) as first:
        client.transact_write_items(
            TransactItems=items, ClientRequestToken=token, ReturnConsumedCapacity="TOTAL"
        )
    assert first.value.response["Error"]["Code"] == "TransactionCanceledException"
    dynamodb_client.put_item(TableName=table, Item={"pk": {"S": gate}})

    resp = client.transact_write_items(
        TransactItems=items, ClientRequestToken=token, ReturnConsumedCapacity="TOTAL"
    )
    assert "WriteCapacityUnits" in resp["ConsumedCapacity"][0]
    assert _written(dynamodb_client, table, prefix) == 5


def _together(sends) -> list[dict]:
    """Run each callable in `sends` at once; return each answer as in
    `_concurrently`, in the order of `sends`."""
    answers: list[dict] = [{} for _ in sends]
    start = threading.Barrier(len(sends))

    def one(i: int) -> None:
        start.wait()
        try:
            resp = sends[i]()
            answers[i] = {"capacity": resp["ConsumedCapacity"]}
        except ClientError as e:
            answers[i] = {"error": (e.response["Error"]["Code"], e.response["Error"].get("Message"))}

    threads = [threading.Thread(target=one, args=(i,)) for i in range(len(sends))]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    return answers


def _counter_update(table: str, counter: str) -> dict:
    return {
        "Update": {
            "TableName": table,
            "Key": {"pk": {"S": counter}},
            "UpdateExpression": "ADD c :one",
            "ExpressionAttributeValues": {":one": {"N": "1"}},
        }
    }


def test_concurrent_sends_of_a_committed_token_replay(client, dynamodb_client, table):
    prefix = uuid.uuid4().hex[:12]
    counter = f"{prefix}-counter"
    items = _puts(table, prefix) + [_counter_update(table, counter)]
    token = f"tok-{uuid.uuid4().hex}"
    first = client.transact_write_items(
        TransactItems=items, ClientRequestToken=token, ReturnConsumedCapacity="TOTAL"
    )
    assert "WriteCapacityUnits" in first["ConsumedCapacity"][0]
    time.sleep(0.2)

    answers = _send_concurrently(client, items, token)

    assert all("ReadCapacityUnits" in a.get("capacity", [{}])[0] for a in answers), answers
    got = dynamodb_client.get_item(
        TableName=table, Key={"pk": {"S": counter}}, ConsistentRead=True
    )
    assert got["Item"]["c"] == {"N": "1"}


def test_sends_with_other_parameters_during_a_send_answer_mismatch(
    client, dynamodb_client, table
):
    prefix = uuid.uuid4().hex[:12]
    counter = f"{prefix}-counter"
    items = [
        {"Put": {"TableName": table, "Item": {"pk": {"S": f"{prefix}-{i:02d}"}}}}
        for i in range(99)
    ] + [_counter_update(table, counter)]
    token = f"tok-{uuid.uuid4().hex}"

    def send(capacity: str, delay: float):
        def run():
            time.sleep(delay)
            return client.transact_write_items(
                TransactItems=items, ClientRequestToken=token, ReturnConsumedCapacity=capacity
            )

        return run

    kinds = ["TOTAL"] + ["INDEXES"] * 7
    answers = _together([send("TOTAL", 0)] + [send("INDEXES", 0.005)] * 7)

    winners = [
        i for i, a in enumerate(answers) if "WriteCapacityUnits" in a.get("capacity", [{}])[0]
    ]
    assert len(winners) == 1, answers
    for i, a in enumerate(answers):
        if i == winners[0]:
            continue
        if kinds[i] == kinds[winners[0]]:
            assert a.get("error") == ("TransactionInProgressException", IN_PROGRESS_MESSAGE) or (
                "ReadCapacityUnits" in a.get("capacity", [{}])[0]
            ), (i, answers)
        else:
            assert a.get("error", ("",))[0] == "IdempotentParameterMismatchException", (i, answers)
    got = dynamodb_client.get_item(
        TableName=table, Key={"pk": {"S": counter}}, ConsistentRead=True
    )
    assert got["Item"]["c"] == {"N": "1"}


def test_concurrent_sends_of_a_committing_transaction_apply_it_once(client, dynamodb_client, table):
    answers = []
    for _ in range(ROUNDS):
        answers += _concurrent_sends_of_a_committing_transaction_apply_it_once_round(client, dynamodb_client, table)
    _assert_in_progress_seen(answers)


def test_concurrent_sends_of_a_cancelling_transaction_write_nothing(client, dynamodb_client, table):
    answers = []
    for _ in range(ROUNDS):
        answers += _concurrent_sends_of_a_cancelling_transaction_write_nothing_round(client, dynamodb_client, table)
    _assert_in_progress_seen(answers)


def test_concurrent_execute_transactions_that_commit_apply_once(client, dynamodb_client, table):
    answers = []
    for _ in range(ROUNDS):
        answers += _concurrent_execute_transactions_that_commit_apply_once_round(client, dynamodb_client, table)
    _assert_in_progress_seen(answers)


def test_concurrent_execute_transactions_that_cancel_write_nothing(client, dynamodb_client, table):
    answers = []
    for _ in range(ROUNDS):
        answers += _concurrent_execute_transactions_that_cancel_write_nothing_round(client, dynamodb_client, table)
    _assert_in_progress_seen(answers)


def _assert_in_progress_seen(answers: list[dict]) -> None:
    """At least one send across the rounds answered
    TransactionInProgressException, except on a backend that waits
    (#1767)."""
    if not _is_real_dynamodb() and configured_backend() in WAITING_BACKENDS:
        return
    in_progress = [
        a
        for a in answers
        if a.get("error") == ("TransactionInProgressException", IN_PROGRESS_MESSAGE)
    ]
    assert in_progress, answers
