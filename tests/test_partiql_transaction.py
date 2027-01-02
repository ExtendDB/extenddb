# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""PartiQL ExecuteTransaction over the wire.

Dual-target: identical assertions run against real DynamoDB and against an
ExtendDB fix server (selected by EXTENDDB_TEST_ENDPOINT, see conftest). Every
expected response and error Code+Message was measured on the live service; the
records are in conf-run/partiql/char-batch-txn.md (Part 2).

A transaction is all reads or all writes, all-or-nothing. Reads behave like
TransactGetItems (Responses[i] = {Item}, no TableName); any write failure
cancels with a positional CancellationReasons list. ClientRequestToken gives
idempotency. The one shared composite pk(S)/sk(S) table is reused with distinct
keys per test for isolation.
"""

from __future__ import annotations

import json
import os
import uuid
from string import Template

import boto3
import pytest
from botocore.config import Config
from botocore.exceptions import ClientError

from conftest import wait_for_active
from partiql_gsi_table import get as _gget
from partiql_gsi_table import gsi_table, item, key, put


@pytest.fixture(scope="session")
def dynamodb_client(endpoint_url):
    """DynamoDB client honoring EXTENDDB_TEST_PROFILE for the live-service run."""
    region = os.environ.get("AWS_DEFAULT_REGION", "us-east-1")
    profile = os.environ.get("EXTENDDB_TEST_PROFILE") or None
    session = boto3.Session(profile_name=profile, region_name=region)
    kwargs: dict = {"service_name": "dynamodb"}
    if endpoint_url:
        kwargs["endpoint_url"] = endpoint_url
        if endpoint_url.startswith("https://"):
            kwargs["verify"] = False
            kwargs["config"] = Config(parameter_validation=True)
    return session.client(**kwargs)


@pytest.fixture(scope="module")
def ttable(dynamodb_client):
    """A composite pk(S)/sk(S) table, PAY_PER_REQUEST."""
    name = f"extenddb-measure-2c-txn-{uuid.uuid4().hex[:12]}"
    dynamodb_client.create_table(
        TableName=name,
        AttributeDefinitions=[
            {"AttributeName": "pk", "AttributeType": "S"},
            {"AttributeName": "sk", "AttributeType": "S"},
        ],
        KeySchema=[
            {"AttributeName": "pk", "KeyType": "HASH"},
            {"AttributeName": "sk", "KeyType": "RANGE"},
        ],
        BillingMode="PAY_PER_REQUEST",
    )
    wait_for_active(dynamodb_client, name)
    try:
        yield name
    finally:
        try:
            dynamodb_client.delete_table(TableName=name)
        except dynamodb_client.exceptions.ResourceNotFoundException:
            pass


def _txn(client, statements, **kwargs):
    return client.execute_transaction(TransactStatements=statements, **kwargs)


def _error(excinfo):
    err = excinfo.value.response["Error"]
    return err["Code"], err["Message"]


def _seed(client, table, pk, sk="s1", a=1):
    client.put_item(
        TableName=table,
        Item={"pk": {"S": pk}, "sk": {"S": sk}, "a": {"N": str(a)}},
    )


def _get(client, table, pk, sk="s1"):
    return client.get_item(
        TableName=table, Key={"pk": {"S": pk}, "sk": {"S": sk}}
    ).get("Item")


# --- T1 / T2 / T2b: success shapes ----------------------------------------


def test_all_writes_returns_empty_responses(dynamodb_client, ttable):
    _seed(dynamodb_client, ttable, "t1u", a=1)
    _seed(dynamodb_client, ttable, "t1d", a=1)
    resp = _txn(
        dynamodb_client,
        [
            {"Statement": f"INSERT INTO \"{ttable}\" VALUE {{'pk':'t1i','sk':'s1','a':1}}"},
            {"Statement": f"UPDATE \"{ttable}\" SET a=2 WHERE pk='t1u' AND sk='s1'"},
            {"Statement": f"DELETE FROM \"{ttable}\" WHERE pk='t1d' AND sk='s1'"},
        ],
    )
    assert resp["Responses"] == []
    assert _get(dynamodb_client, ttable, "t1i")["a"] == {"N": "1"}
    assert _get(dynamodb_client, ttable, "t1u")["a"] == {"N": "2"}
    assert _get(dynamodb_client, ttable, "t1d") is None


def test_all_reads_items_no_table_name(dynamodb_client, ttable):
    _seed(dynamodb_client, ttable, "t2a", a=99)
    _seed(dynamodb_client, ttable, "t2b", a=2)
    resp = _txn(
        dynamodb_client,
        [
            {"Statement": f"SELECT * FROM \"{ttable}\" WHERE pk='t2a' AND sk='s1'"},
            {"Statement": f"SELECT * FROM \"{ttable}\" WHERE pk='t2b' AND sk='s1'"},
        ],
    )
    assert resp["Responses"] == [
        {"Item": {"pk": {"S": "t2a"}, "sk": {"S": "s1"}, "a": {"N": "99"}}},
        {"Item": {"pk": {"S": "t2b"}, "sk": {"S": "s1"}, "a": {"N": "2"}}},
    ]


def test_read_absent_is_empty_object(dynamodb_client, ttable):
    resp = _txn(
        dynamodb_client,
        [{"Statement": f"SELECT * FROM \"{ttable}\" WHERE pk='ghost' AND sk='s1'"}],
    )
    assert resp["Responses"] == [{}]


# --- T2c: partial-key read (request-level) --------------------------------


def test_read_partial_key_rejects_whole_request(dynamodb_client, ttable):
    _seed(dynamodb_client, ttable, "t2c")
    with pytest.raises(ClientError) as excinfo:
        _txn(
            dynamodb_client,
            [{"Statement": f"SELECT * FROM \"{ttable}\" WHERE pk='t2c'"}],
        )
    code, message = _error(excinfo)
    assert code == "ValidationException"
    assert message == (
        "Validation failed in TransactStatements[0]: Select statements within "
        "ExecuteTransaction must specify the primary key in the where clause."
    )


# --- T3: read/write mix (request-level) -----------------------------------


def test_mixed_read_and_write_rejects(dynamodb_client, ttable):
    _seed(dynamodb_client, ttable, "t3")
    with pytest.raises(ClientError) as excinfo:
        _txn(
            dynamodb_client,
            [
                {"Statement": f"SELECT * FROM \"{ttable}\" WHERE pk='t3' AND sk='s1'"},
                {"Statement": f"UPDATE \"{ttable}\" SET a=1 WHERE pk='t3' AND sk='s1'"},
            ],
        )
    code, message = _error(excinfo)
    assert code == "ValidationException"
    assert message == (
        "ExecuteTransaction API does not support both read and write operations in the same request."
    )


# --- T4 / T4b: all-or-nothing via a failing condition ---------------------


def test_cancel_on_failed_condition_is_positional(dynamodb_client, ttable):
    _seed(dynamodb_client, ttable, "t4a", a=99)
    _seed(dynamodb_client, ttable, "t4b", a=2)
    with pytest.raises(ClientError) as excinfo:
        _txn(
            dynamodb_client,
            [
                {"Statement": f"UPDATE \"{ttable}\" SET a=5 WHERE pk='t4a' AND sk='s1'"},
                {
                    "Statement": f"UPDATE \"{ttable}\" SET a=5 WHERE pk='t4b' AND sk='s1' AND attribute_exists(zzz)"
                },
            ],
        )
    response = excinfo.value.response
    assert response["Error"]["Code"] == "TransactionCanceledException"
    assert response["Error"]["Message"] == (
        "Transaction cancelled, please refer cancellation reasons for specific reasons "
        "[None, ConditionalCheckFailed]"
    )
    assert response["CancellationReasons"] == [
        {"Code": "None"},
        {"Code": "ConditionalCheckFailed", "Message": "The conditional request failed"},
    ]
    # Nothing committed: the good UPDATE on t4a did not apply.
    assert _get(dynamodb_client, ttable, "t4a")["a"] == {"N": "99"}


# --- T4c: cancel via duplicate-key INSERT ---------------------------------


def test_cancel_on_duplicate_insert(dynamodb_client, ttable):
    _seed(dynamodb_client, ttable, "t4exist", a=1)
    with pytest.raises(ClientError) as excinfo:
        _txn(
            dynamodb_client,
            [
                {"Statement": f"INSERT INTO \"{ttable}\" VALUE {{'pk':'t4new','sk':'s1','a':1}}"},
                {"Statement": f"INSERT INTO \"{ttable}\" VALUE {{'pk':'t4exist','sk':'s1','a':2}}"},
            ],
        )
    response = excinfo.value.response
    assert response["Error"]["Code"] == "TransactionCanceledException"
    assert response["Error"]["Message"] == (
        "Transaction cancelled, please refer cancellation reasons for specific reasons "
        "[None, DuplicateItem]"
    )
    assert response["CancellationReasons"] == [
        {"Code": "None"},
        {"Code": "DuplicateItem", "Message": "Duplicate primary key exists in table"},
    ]
    # The good INSERT did not commit (all-or-nothing).
    assert _get(dynamodb_client, ttable, "t4new") is None


# --- T4d: ReturnValuesOnConditionCheckFailure on a cancelled statement -----


def test_cancel_returns_item_on_all_old(dynamodb_client, ttable):
    _seed(dynamodb_client, ttable, "t4d", a=2)
    with pytest.raises(ClientError) as excinfo:
        _txn(
            dynamodb_client,
            [
                {
                    "Statement": f"UPDATE \"{ttable}\" SET a=5 WHERE pk='t4d' AND sk='s1' AND a=12345",
                    "ReturnValuesOnConditionCheckFailure": "ALL_OLD",
                }
            ],
        )
    reasons = excinfo.value.response["CancellationReasons"]
    assert reasons == [
        {
            "Item": {"pk": {"S": "t4d"}, "sk": {"S": "s1"}, "a": {"N": "2"}},
            "Code": "ConditionalCheckFailed",
            "Message": "The conditional request failed",
        }
    ]


# --- T5: ClientRequestToken idempotency -----------------------------------


def test_idempotent_replay_and_mismatch(dynamodb_client, ttable):
    token = uuid.uuid4().hex
    statements = [
        {"Statement": f"INSERT INTO \"{ttable}\" VALUE {{'pk':'t5','sk':'s1','a':1}}"}
    ]
    first = _txn(dynamodb_client, statements, ClientRequestToken=token)
    assert first["Responses"] == []
    # Same token + same body: idempotent replay, no DuplicateItem though the key
    # now exists.
    replay = _txn(dynamodb_client, statements, ClientRequestToken=token)
    assert replay["Responses"] == []
    # Same token + different body: mismatch.
    with pytest.raises(ClientError) as excinfo:
        _txn(
            dynamodb_client,
            [{"Statement": f"INSERT INTO \"{ttable}\" VALUE {{'pk':'t5x','sk':'s1','a':9}}"}],
            ClientRequestToken=token,
        )
    code, message = _error(excinfo)
    assert code == "IdempotentParameterMismatchException"
    assert message == (
        "Specified idempotent token was used with different request parameters within the idempotency window"
    )


# A replay with the same token and statements is compared on
# ReturnConsumedCapacity too, an absent field being NONE (measured 2026-11-10,
# two sends each).

_IDEMPOTENT_MISMATCH = (
    "IdempotentParameterMismatchException",
    "Specified idempotent token was used with different request parameters within the idempotency window",
)


def _insert_one(table):
    pk = f"t5rcc-{uuid.uuid4().hex[:12]}"
    return [{"Statement": f"INSERT INTO \"{table}\" VALUE {{'pk':'{pk}','sk':'s1','a':1}}"}]


@pytest.mark.parametrize(
    ("first", "replay"),
    [
        pytest.param({"ReturnConsumedCapacity": "TOTAL"}, {}, id="total-then-absent"),
        pytest.param({}, {"ReturnConsumedCapacity": "TOTAL"}, id="absent-then-total"),
        pytest.param(
            {"ReturnConsumedCapacity": "TOTAL"},
            {"ReturnConsumedCapacity": "INDEXES"},
            id="total-then-indexes",
        ),
    ],
)
def test_idempotent_replay_with_another_return_consumed_capacity_is_a_mismatch(
    dynamodb_client, ttable, first, replay
):
    token = uuid.uuid4().hex
    statements = _insert_one(ttable)
    resp = _txn(dynamodb_client, statements, ClientRequestToken=token, **first)
    assert resp["Responses"] == []
    with pytest.raises(ClientError) as excinfo:
        _txn(dynamodb_client, statements, ClientRequestToken=token, **replay)
    assert _error(excinfo) == _IDEMPOTENT_MISMATCH


def test_idempotent_replay_without_return_consumed_capacity(dynamodb_client, ttable):
    token = uuid.uuid4().hex
    statements = _insert_one(ttable)
    for _ in range(2):
        resp = _txn(dynamodb_client, statements, ClientRequestToken=token)
        resp.pop("ResponseMetadata", None)
        assert resp == {"Responses": []}


# --- T6: conflicting keys (request-level) ---------------------------------


def test_conflicting_keys_reject(dynamodb_client, ttable):
    _seed(dynamodb_client, ttable, "t6")
    with pytest.raises(ClientError) as excinfo:
        _txn(
            dynamodb_client,
            [
                {"Statement": f"UPDATE \"{ttable}\" SET a=1 WHERE pk='t6' AND sk='s1'"},
                {"Statement": f"UPDATE \"{ttable}\" SET a=2 WHERE pk='t6' AND sk='s1'"},
            ],
        )
    code, message = _error(excinfo)
    assert code == "ValidationException"
    assert message == "Transaction request cannot include multiple operations on one item"


# --- T7: statement-count limit --------------------------------------------


def test_one_hundred_statements_ok(dynamodb_client, ttable):
    statements = [
        {"Statement": f"SELECT * FROM \"{ttable}\" WHERE pk='n{i}' AND sk='s1'"}
        for i in range(100)
    ]
    resp = _txn(dynamodb_client, statements)
    assert len(resp["Responses"]) == 100


def test_one_hundred_one_statements_rejected(dynamodb_client, ttable):
    statements = [
        {"Statement": f"SELECT * FROM \"{ttable}\" WHERE pk='n{i}' AND sk='s1'"}
        for i in range(101)
    ]
    with pytest.raises(ClientError) as excinfo:
        _txn(dynamodb_client, statements)
    code, message = _error(excinfo)
    assert code == "ValidationException"
    assert message.endswith("Member must have length less than or equal to 100")


# --- T8: capacity (a list, 2.0 RCU transactional read) --------------------


def test_transactional_read_capacity_is_two_rcu_list(dynamodb_client, ttable):
    _seed(dynamodb_client, ttable, "t8", a=1)
    resp = _txn(
        dynamodb_client,
        [{"Statement": f"SELECT * FROM \"{ttable}\" WHERE pk='t8' AND sk='s1'"}],
        ReturnConsumedCapacity="TOTAL",
    )
    assert resp["ConsumedCapacity"] == [
        {"TableName": ttable, "CapacityUnits": 2.0, "ReadCapacityUnits": 2.0}
    ]


# --- RETURNING inside a transaction (request-level) -----------------------
# A member with a RETURNING clause fails the whole request up front with a
# ValidationException naming its position, and no member applies (measured
# 2026-11-02).

_RETURNING_REFUSAL = "RETURNING clause is not supported in ExecuteTransaction."


@pytest.mark.parametrize("mode", ["ALL OLD", "MODIFIED OLD", "ALL NEW", "MODIFIED NEW"])
def test_update_returning_member_rejects_whole_request(dynamodb_client, ttable, mode):
    pk = "tr-" + mode.replace(" ", "-").lower()
    _seed(dynamodb_client, ttable, pk, a=1)
    with pytest.raises(ClientError) as excinfo:
        _txn(
            dynamodb_client,
            [
                {
                    "Statement": f"UPDATE \"{ttable}\" SET a=2 WHERE pk='{pk}' AND sk='s1' RETURNING {mode} *"
                }
            ],
        )
    code, message = _error(excinfo)
    assert code == "ValidationException"
    assert message == f"Validation failed in TransactStatements[0]: {_RETURNING_REFUSAL}"
    assert _get(dynamodb_client, ttable, pk)["a"] == {"N": "1"}


def test_returning_member_is_named_by_its_position(dynamodb_client, ttable):
    _seed(dynamodb_client, ttable, "tr-pos-a", a=1)
    _seed(dynamodb_client, ttable, "tr-pos-b", a=1)
    with pytest.raises(ClientError) as excinfo:
        _txn(
            dynamodb_client,
            [
                {"Statement": f"UPDATE \"{ttable}\" SET a=2 WHERE pk='tr-pos-a' AND sk='s1'"},
                {
                    "Statement": f"DELETE FROM \"{ttable}\" WHERE pk='tr-pos-b' AND sk='s1' RETURNING ALL OLD *"
                },
            ],
        )
    code, message = _error(excinfo)
    assert code == "ValidationException"
    assert message == f"Validation failed in TransactStatements[1]: {_RETURNING_REFUSAL}"
    # Nothing applied: neither the plain UPDATE nor the DELETE ran.
    assert _get(dynamodb_client, ttable, "tr-pos-a")["a"] == {"N": "1"}
    assert _get(dynamodb_client, ttable, "tr-pos-b") is not None


def test_returning_member_after_a_read_reports_the_returning_clause(dynamodb_client, ttable):
    _seed(dynamodb_client, ttable, "tr-mix-r", a=1)
    _seed(dynamodb_client, ttable, "tr-mix-w", a=1)
    with pytest.raises(ClientError) as excinfo:
        _txn(
            dynamodb_client,
            [
                {"Statement": f"SELECT * FROM \"{ttable}\" WHERE pk='tr-mix-r' AND sk='s1'"},
                {
                    "Statement": f"UPDATE \"{ttable}\" SET a=2 WHERE pk='tr-mix-w' AND sk='s1' RETURNING ALL NEW *"
                },
            ],
        )
    code, message = _error(excinfo)
    assert code == "ValidationException"
    assert message == f"Validation failed in TransactStatements[1]: {_RETURNING_REFUSAL}"


_MISSING_TABLE = "extenddb-measure-2c-no-such-table"
_NOT_FOUND_CANCEL = (
    "Transaction cancelled, please refer cancellation reasons for specific reasons [ResourceNotFound]"
)


@pytest.mark.parametrize(
    "returning",
    ["UPDATE-RETURNING ALL NEW *", "DELETE-RETURNING ALL OLD *", "DELETE-RETURNING MODIFIED OLD *"],
)
def test_returning_on_a_missing_table_is_a_not_found_cancellation(dynamodb_client, ttable, returning):
    verb, clause = returning.split("-")
    if verb == "UPDATE":
        statement = f"UPDATE \"{_MISSING_TABLE}\" SET a=2 WHERE pk='x' AND sk='s1' {clause}"
    else:
        statement = f"DELETE FROM \"{_MISSING_TABLE}\" WHERE pk='x' AND sk='s1' {clause}"
    with pytest.raises(ClientError) as excinfo:
        _txn(dynamodb_client, [{"Statement": statement}])
    code, message = _error(excinfo)
    assert code == "TransactionCanceledException"
    assert message == _NOT_FOUND_CANCEL
    reasons = excinfo.value.response["CancellationReasons"]
    assert [r["Code"] for r in reasons] == ["ResourceNotFound"]


def test_returning_on_an_existing_table_is_refused_beside_a_missing_one(dynamodb_client, ttable):
    returning = f"UPDATE \"{ttable}\" SET a=2 WHERE pk='tr-miss' AND sk='s1' RETURNING ALL NEW *"
    plain_missing = f"UPDATE \"{_MISSING_TABLE}\" SET a=2 WHERE pk='x' AND sk='s1'"
    returning_missing = returning.replace(ttable, _MISSING_TABLE)
    for statements, index in (
        ([returning, plain_missing], 0),
        ([plain_missing, returning], 1),
        ([returning_missing, returning], 1),
    ):
        with pytest.raises(ClientError) as excinfo:
            _txn(dynamodb_client, [{"Statement": s} for s in statements])
        code, message = _error(excinfo)
        assert code == "ValidationException"
        assert message == f"Validation failed in TransactStatements[{index}]: {_RETURNING_REFUSAL}"


def test_returning_on_a_missing_table_beside_a_read_reports_the_mixed_request(dynamodb_client, ttable):
    with pytest.raises(ClientError) as excinfo:
        _txn(
            dynamodb_client,
            [
                {"Statement": f"SELECT * FROM \"{ttable}\" WHERE pk='x' AND sk='s1'"},
                {
                    "Statement": f"UPDATE \"{_MISSING_TABLE}\" SET a=2 "
                    "WHERE pk='x' AND sk='s1' RETURNING ALL NEW *"
                },
            ],
        )
    code, message = _error(excinfo)
    assert code == "ValidationException"
    assert message == (
        "ExecuteTransaction API does not support both read and write operations in the same request."
    )


def test_delete_invalid_returning_clause_beside_a_missing_table(dynamodb_client, ttable):
    with pytest.raises(ClientError) as excinfo:
        _txn(
            dynamodb_client,
            [
                {"Statement": f"UPDATE \"{_MISSING_TABLE}\" SET a=2 WHERE pk='x' AND sk='s1'"},
                {
                    "Statement": f"DELETE FROM \"{ttable}\" WHERE pk='tr-miss2' AND sk='s1' "
                    "RETURNING MODIFIED OLD *"
                },
            ],
        )
    code, message = _error(excinfo)
    assert code == "ValidationException"
    assert message == (
        "Validation failed in TransactStatements[1]: Invalid returning clause: "
        "RETURNING MODIFIED OLD *. Only RETURNING ALL OLD * is allowed in DELETE statements."
    )


def test_delete_with_another_returning_clause_reports_the_invalid_clause(dynamodb_client, ttable):
    _seed(dynamodb_client, ttable, "tr-delmod", a=1)
    with pytest.raises(ClientError) as excinfo:
        _txn(
            dynamodb_client,
            [
                {
                    "Statement": f"DELETE FROM \"{ttable}\" WHERE pk='tr-delmod' AND sk='s1' RETURNING MODIFIED OLD *"
                }
            ],
        )
    code, message = _error(excinfo)
    assert code == "ValidationException"
    assert message == (
        "Validation failed in TransactStatements[0]: Invalid returning clause: "
        "RETURNING MODIFIED OLD *. Only RETURNING ALL OLD * is allowed in DELETE statements."
    )
    assert _get(dynamodb_client, ttable, "tr-delmod") is not None


# --- empty TransactStatements (request-level) -----------------------------


def test_empty_transact_statements_rejected(dynamodb_client_no_validation):
    with pytest.raises(ClientError) as excinfo:
        dynamodb_client_no_validation.execute_transaction(TransactStatements=[])
    code, message = _error(excinfo)
    assert code == "ValidationException"
    assert message == (
        "1 validation error detected: Value '[]' at 'transactStatements' failed to satisfy "
        "constraint: Member must have length greater than or equal to 1"
    )


# --- DELETE on a missing key with a non-key predicate -----------------------
# The predicate is a condition on an item that exists, so a member naming a
# missing key does not cancel the transaction, as the statement does not fail
# on its own.


def test_delete_missing_key_with_predicate_does_not_cancel(dynamodb_client, ttable):
    _seed(dynamodb_client, ttable, "tr-np-other", a=1)
    resp = _txn(
        dynamodb_client,
        [
            {"Statement": f"DELETE FROM \"{ttable}\" WHERE pk='tr-np-ghost' AND sk='s1' AND a = 1"},
            {"Statement": f"UPDATE \"{ttable}\" SET a=2 WHERE pk='tr-np-other' AND sk='s1'"},
        ],
    )
    assert resp["Responses"] == []
    assert _get(dynamodb_client, ttable, "tr-np-other")["a"] == {"N": "2"}


# --- request-stage refusals of a write member -------------------------------
# A statement that does not parse, or that has more placeholders than the
# request gives parameters, fails the whole request with a ValidationException
# naming its position (measured 2026-11-02).


def test_parse_error_names_its_member(dynamodb_client, ttable):
    with pytest.raises(ClientError) as excinfo:
        _txn(
            dynamodb_client,
            [
                {"Statement": f"UPDATE \"{ttable}\" SET a=1 WHERE pk='tp-parse' AND sk='s1'"},
                {"Statement": "UPDATE WHERE"},
            ],
        )
    code, message = _error(excinfo)
    assert code == "ValidationException"
    assert message == (
        "Validation failed in TransactStatements[1]: Statement wasn't well formed, can't be "
        "processed: Expected identifier for simple path"
    )


def test_parameter_count_mismatch_names_its_member(dynamodb_client, ttable):
    with pytest.raises(ClientError) as excinfo:
        _txn(
            dynamodb_client,
            [{"Statement": f"UPDATE \"{ttable}\" SET a=? WHERE pk='tp-count' AND sk='s1'"}],
        )
    code, message = _error(excinfo)
    assert code == "ValidationException"
    assert message == (
        "Validation failed in TransactStatements[0]: Number of parameters in request and "
        "statement don't match."
    )


# --- member-stage cancellations ----------------------------------------------
# Each member is translated against its table before anything runs. A member on
# a missing table, or one whose key does not match the table's schema, cancels
# the request with one reason per member, "None" for the others. Nothing runs:
# no condition is evaluated, no duplicate INSERT is found, and two members on
# one item are not refused (measured 2026-11-02).

_NONE = {"Code": "None"}
_NOT_FOUND = {"Code": "ResourceNotFound", "Message": "Requested resource not found"}
_KEY_MISMATCH = {
    "Code": "ValidationError",
    "Message": "The provided key element does not match the schema",
}


def _invalid(message):
    return {
        "Code": "ValidationError",
        "Message": f"One or more parameter values were invalid: {message}",
    }


def _statements(templates, table):
    """Fill $T (the shared table) and $M (a table that does not exist)."""
    return [
        {"Statement": Template(t).substitute(T=table, M=_MISSING_TABLE)} for t in templates
    ]


def _expect_cancellation(client, table, templates, reasons):
    with pytest.raises(ClientError) as excinfo:
        _txn(client, _statements(templates, table))
    response = excinfo.value.response
    codes = ", ".join(reason["Code"] for reason in reasons)
    assert response["Error"]["Code"] == "TransactionCanceledException"
    assert response["Error"]["Message"] == (
        f"Transaction cancelled, please refer cancellation reasons for specific reasons [{codes}]"
    )
    assert response["CancellationReasons"] == reasons


_ON_T = "UPDATE \"$T\" SET a=2 WHERE pk='tm-y' AND sk='s1'"
_ON_M = "UPDATE \"$M\" SET a=2 WHERE pk='tm-x' AND sk='s1'"
_PARTIAL = "UPDATE \"$T\" SET a=1 WHERE pk='tm-a'"
_SAME_KEY = "UPDATE \"$T\" SET a=1 WHERE pk='tm-b' AND sk='s1'"


@pytest.mark.parametrize(
    ("templates", "reasons"),
    [
        pytest.param([_ON_T, _ON_M], [_NONE, _NOT_FOUND], id="table-then-missing-table"),
        pytest.param([_ON_M, _ON_T], [_NOT_FOUND, _NONE], id="missing-table-then-table"),
        pytest.param([_ON_M], [_NOT_FOUND], id="update-on-missing-table"),
        pytest.param(
            ["INSERT INTO \"$M\" VALUE {'pk':'tm-a','sk':'b'}"],
            [_NOT_FOUND],
            id="insert-on-missing-table",
        ),
        pytest.param(
            ["DELETE FROM \"$M\" WHERE pk='tm-a' AND sk='b'"],
            [_NOT_FOUND],
            id="delete-on-missing-table",
        ),
        pytest.param([_PARTIAL, _ON_M], [_KEY_MISMATCH, _NOT_FOUND], id="partial-key-then-missing-table"),
        pytest.param([_ON_M, _PARTIAL], [_NOT_FOUND, _KEY_MISMATCH], id="missing-table-then-partial-key"),
        pytest.param(
            [_ON_M, "UPDATE \"$T\" SET a=1 WHERE pk='tm-a' AND sk=1"],
            [_NOT_FOUND, _KEY_MISMATCH],
            id="missing-table-then-key-of-the-wrong-type",
        ),
        pytest.param(
            [_SAME_KEY, _SAME_KEY, _ON_M],
            [_NONE, _NONE, _NOT_FOUND],
            id="one-item-twice-then-missing-table",
        ),
        pytest.param([_PARTIAL], [_KEY_MISMATCH], id="partial-key"),
        pytest.param(
            ["UPDATE \"$T\" SET a=1 WHERE pk='tm-a' AND sk=1"],
            [_KEY_MISMATCH],
            id="key-of-the-wrong-type",
        ),
        pytest.param(["UPDATE \"$T\" SET a=1 WHERE a=2"], [_KEY_MISMATCH], id="no-key-in-where"),
        pytest.param(
            ["DELETE FROM \"$T\" WHERE pk='tm-a'"], [_KEY_MISMATCH], id="delete-with-a-partial-key"
        ),
        pytest.param(
            ["UPDATE \"$T\" SET pk='tm-z' WHERE pk='tm-a' AND sk='s1'"],
            [_invalid("Cannot update attribute pk. This attribute is part of the key")],
            id="set-on-a-key-attribute",
        ),
        pytest.param(
            ["INSERT INTO \"$T\" VALUE {'pk':'tm-a'}"],
            [_invalid("Missing the key sk in the item")],
            id="insert-missing-the-sort-key",
        ),
        pytest.param(
            [_PARTIAL, _SAME_KEY, _SAME_KEY],
            [_KEY_MISMATCH, _NONE, _NONE],
            id="partial-key-then-one-item-twice",
        ),
    ],
)
def test_member_stage_failure_cancels_with_a_reason_per_member(
    dynamodb_client, ttable, templates, reasons
):
    _expect_cancellation(dynamodb_client, ttable, templates, reasons)


def test_member_stage_failure_skips_duplicate_insert_detection(dynamodb_client, ttable):
    _seed(dynamodb_client, ttable, "tm-dup", a=1)
    _expect_cancellation(
        dynamodb_client,
        ttable,
        ["INSERT INTO \"$T\" VALUE {'pk':'tm-dup','sk':'s1'}", _PARTIAL],
        [_NONE, _KEY_MISMATCH],
    )
    assert _get(dynamodb_client, ttable, "tm-dup") == {
        "pk": {"S": "tm-dup"},
        "sk": {"S": "s1"},
        "a": {"N": "1"},
    }


def test_member_stage_failure_skips_condition_evaluation(dynamodb_client, ttable):
    _seed(dynamodb_client, ttable, "tm-cond", a=1)
    _expect_cancellation(
        dynamodb_client,
        ttable,
        ["UPDATE \"$T\" SET a=5 WHERE pk='tm-cond' AND sk='s1' AND a=99", _PARTIAL],
        [_NONE, _KEY_MISMATCH],
    )
    assert _get(dynamodb_client, ttable, "tm-cond")["a"] == {"N": "1"}


def test_member_stage_failure_applies_nothing(dynamodb_client, ttable):
    _seed(dynamodb_client, ttable, "tm-keep", a=1)
    _seed(dynamodb_client, ttable, "tm-gone", a=1)
    _expect_cancellation(
        dynamodb_client,
        ttable,
        [
            "UPDATE \"$T\" SET a=2 WHERE pk='tm-keep' AND sk='s1'",
            "INSERT INTO \"$T\" VALUE {'pk':'tm-new','sk':'s1'}",
            "DELETE FROM \"$T\" WHERE pk='tm-gone' AND sk='s1'",
            _ON_M,
        ],
        [_NONE, _NONE, _NONE, _NOT_FOUND],
    )
    assert _get(dynamodb_client, ttable, "tm-keep")["a"] == {"N": "1"}
    assert _get(dynamodb_client, ttable, "tm-new") is None
    assert _get(dynamodb_client, ttable, "tm-gone") is not None


# --- key and parameter variants ---------------------------------------------
# The same rules applied to an INSERT key of the wrong type or a missing
# partition key, a DELETE key of the wrong type, a REMOVE of a key attribute,
# and a member with a partial key that also sets a key attribute.


@pytest.mark.parametrize(
    ("templates", "reasons"),
    [
        pytest.param(
            ["INSERT INTO \"$T\" VALUE {'pk':'tv-a','sk':1}"],
            [_invalid("Type mismatch for key sk expected: S actual: N")],
            id="insert-sort-key-of-the-wrong-type",
        ),
        pytest.param(
            ["INSERT INTO \"$T\" VALUE {'sk':'s1'}"],
            [_invalid("Missing the key pk in the item")],
            id="insert-missing-the-partition-key",
        ),
        pytest.param(
            ["INSERT INTO \"$T\" VALUE {'a':1}"],
            [_invalid("Missing the key pk in the item")],
            id="insert-missing-both-keys",
        ),
        pytest.param(
            ["DELETE FROM \"$T\" WHERE pk='tv-a' AND sk=1"],
            [_KEY_MISMATCH],
            id="delete-key-of-the-wrong-type",
        ),
        pytest.param(
            ["UPDATE \"$T\" REMOVE sk WHERE pk='tv-a' AND sk='s1'"],
            [_invalid("Cannot update attribute sk. This attribute is part of the key")],
            id="remove-a-key-attribute",
        ),
        pytest.param(
            ["UPDATE \"$T\" SET pk='tv-z' WHERE pk='tv-a'"],
            [_KEY_MISMATCH],
            id="set-a-key-attribute-with-a-partial-key",
        ),
    ],
)
def test_key_problem_variants_cancel_with_a_reason(dynamodb_client, ttable, templates, reasons):
    _expect_cancellation(dynamodb_client, ttable, templates, reasons)


@pytest.mark.parametrize(
    ("templates", "index"),
    [
        pytest.param(["UPDATE \"$M\" SET a=? WHERE pk='tv-x' AND sk='s1'"], 0, id="on-the-missing-table"),
        pytest.param(
            [_ON_M, "UPDATE \"$T\" SET a=? WHERE pk='tv-x' AND sk='s1'"],
            1,
            id="beside-the-missing-table",
        ),
    ],
)
def test_parameter_count_mismatch_beside_a_missing_table(dynamodb_client, ttable, templates, index):
    with pytest.raises(ClientError) as excinfo:
        _txn(dynamodb_client, _statements(templates, ttable))
    code, message = _error(excinfo)
    assert code == "ValidationException"
    assert message == (
        f"Validation failed in TransactStatements[{index}]: Number of parameters in request "
        "and statement don't match."
    )

# --- the table with a global secondary index ------------------------------


@pytest.fixture(scope="module")
def gtable(dynamodb_client):
    """The table with the index `gsi`, holding the items of the reads."""
    with gsi_table(dynamodb_client, "extenddb-measure-2c-txng") as name:
        put(dynamodb_client, name, "seed")
        put(dynamodb_client, name, "seed2", gs="2")
        put(dynamodb_client, name, "lst", l={"L": [{"N": "1"}, {"N": "2"}, {"N": "3"}]})
        yield name


def _sql(template, table, **names):
    """`template` with `{t}` as the quoted table and each other field as the
    key that name takes in this run."""
    return template.format(t=f'"{table}"', **{n: key(v) for n, v in names.items()})


def _members(table, templates, **names):
    return [{"Statement": _sql(t, table, **names)} for t in templates]


# --- the projection of a read member ------------------------------------------
# A read member honours its projection list, and the item keeps the shape of
# the paths, as a ProjectionExpression gives it. An item that has none of the
# paths is returned empty, and a missing item returns no item. A projection
# list that names an identifier twice, or whose paths overlap, is refused with
# the member's position before its table is read (measured 2026-11-05).


@pytest.mark.parametrize(
    "projection, name, expected",
    [
        ("a, m.k", "seed", {"Item": {"a": {"N": "1"}, "m": {"M": {"k": {"N": "1"}}}}}),
        (
            "m.k, m.\"my key\"",
            "seed",
            {"Item": {"m": {"M": {"k": {"N": "1"}, "my key": {"N": "1"}}}}},
        ),
        ("sk, pk", "seed", {"Item": {"pk": {"S": key("seed")}, "sk": {"S": "b"}}}),
        ("l[1], m.k", "lst", {"Item": {"l": {"L": [{"N": "2"}]}, "m": {"M": {"k": {"N": "1"}}}}}),
        ("nope", "seed", {"Item": {}}),
        ("m.nope, a", "seed", {"Item": {"a": {"N": "1"}}}),
        ("a.b", "seed", {"Item": {}}),
        ("l[7]", "lst", {"Item": {}}),
        ("a", "no-such-item", {}),
        ("m['k'], a", "seed", {"Item": {"a": {"N": "1"}, "m": {"M": {"k": {"N": "1"}}}}}),
    ],
    ids=[
        "path",
        "quoted-name",
        "key-attributes",
        "list-element",
        "absent-attribute",
        "absent-member",
        "path-into-a-number",
        "element-past-the-list",
        "missing-item",
        "member-in-brackets",
    ],
)
def test_a_read_member_honours_its_projection(dynamodb_client, gtable, projection, name, expected):
    resp = _txn(
        dynamodb_client,
        _members(gtable, [f"SELECT {projection} FROM {{t}} WHERE pk = '{{k}}' AND sk = 'b'"],
                 k=name),
    )
    assert resp["Responses"] == [expected]


def test_each_read_member_takes_its_own_projection(dynamodb_client, gtable):
    resp = _txn(
        dynamodb_client,
        _members(
            gtable,
            [
                "SELECT pk, a FROM {t} WHERE pk = '{s}' AND sk = 'b'",
                "SELECT * FROM {t} WHERE pk = '{s2}' AND sk = 'b'",
            ],
            s="seed",
            s2="seed2",
        ),
    )
    assert resp["Responses"] == [
        {"Item": {"pk": {"S": key("seed")}, "a": {"N": "1"}}},
        {"Item": item(key("seed2"), gs="2")},
    ]


def test_a_projection_does_not_change_the_read_units(dynamodb_client, gtable):
    resp = _txn(
        dynamodb_client,
        _members(gtable, ["SELECT a FROM {t} WHERE pk = '{s}' AND sk = 'b'"], s="seed"),
        ReturnConsumedCapacity="TOTAL",
    )
    assert resp["Responses"] == [{"Item": {"a": {"N": "1"}}}]
    assert resp["ConsumedCapacity"] == [
        {"TableName": gtable, "CapacityUnits": 2.0, "ReadCapacityUnits": 2.0}
    ]


_REPEATED = "Duplicate identifiers in select clause: a"


def _overlap(one, two):
    return (
        "Two document paths overlap with each other; must remove or rewrite one of these "
        f"paths; path one: {one}, path two: {two}"
    )


@pytest.mark.parametrize(
    "templates, index, message",
    [
        (["SELECT a, a FROM {t} WHERE pk = '{s}' AND sk = 'b'"], 0, _REPEATED),
        (["SELECT m.k, k FROM {t} WHERE pk = '{s}' AND sk = 'b'"], 0,
         "Duplicate identifiers in select clause: k"),
        (["SELECT a, \"a\" FROM {t} WHERE pk = '{s}' AND sk = 'b'"], 0, _REPEATED),
        (["SELECT m.k, m FROM {t} WHERE pk = '{s}' AND sk = 'b'"], 0, _overlap("[m]", "[m, k]")),
        (["SELECT m, m.k FROM {t} WHERE pk = '{s}' AND sk = 'b'"], 0, _overlap("[m, k]", "[m]")),
        (["SELECT l[1], l FROM {t} WHERE pk = '{l}' AND sk = 'b'"], 0,
         _overlap("[l]", "[l, [1]]")),
        (["SELECT a, a FROM nosuch_tbl WHERE pk = 'a' AND sk = 'b'"], 0, _REPEATED),
        (["SELECT a, a FROM {t} WHERE pk = '{s}'"], 0, _REPEATED),
        (["SELECT a, a FROM {t}.\"gsi\" WHERE g = 'a' AND gs = '1'"], 0, _REPEATED),
        (["SELECT m.k, m FROM nosuch_tbl WHERE pk = 'a' AND sk = 'b'"], 0,
         _overlap("[m]", "[m, k]")),
        (["SELECT * FROM {t} WHERE pk = '{s}' AND sk = 'b'",
          "SELECT a, a FROM {t} WHERE pk = '{s2}' AND sk = 'b'"], 1, _REPEATED),
        (["INSERT INTO {t} VALUE {{'pk':'{n}','sk':'b','a':1}}",
          "SELECT a, a FROM {t} WHERE pk = '{s2}' AND sk = 'b'"], 1, _REPEATED),
        (["SELECT a, a FROM {t} WHERE pk = '{s}' AND sk = 'b'", "SELECT * FROM"], 0, _REPEATED),
        (["SELECT m['k'], m.k FROM {t} WHERE pk = '{s}' AND sk = 'b'"], 0,
         "Duplicate identifiers in select clause: k"),
        (["SELECT m['k'], m FROM {t} WHERE pk = '{s}' AND sk = 'b'"], 0,
         _overlap("[m]", "[m, k]")),
    ],
    ids=[
        "repeated",
        "repeated-leaf",
        "repeated-quoted",
        "overlap",
        "overlap-reversed",
        "overlap-list",
        "ahead-of-a-missing-table",
        "ahead-of-a-partial-key",
        "ahead-of-an-index",
        "overlap-ahead-of-a-missing-table",
        "second-member",
        "ahead-of-the-mix",
        "ahead-of-a-later-syntax-error",
        "repeated-member-in-brackets",
        "overlap-member-in-brackets",
    ],
)
def test_a_projection_refusal_names_its_member(dynamodb_client, gtable, templates, index, message):
    with pytest.raises(ClientError) as excinfo:
        _txn(dynamodb_client, _members(gtable, templates, s="seed", s2="seed2", l="lst",
                                       n=f"tq-{uuid.uuid4().hex[:6]}"))
    assert _error(excinfo) == (
        "ValidationException",
        f"Validation failed in TransactStatements[{index}]: {message}",
    )


# --- which refusal a transaction with several faults reports -----------------
# The service checks each member in order and stops at the first member that
# fails: its statement, its parameters, its form against its table (an index
# read, a read without the full key, a key-only EXISTS, an EXISTS on an index
# ahead of a missing table, a RETURNING clause), then whether it is a read
# beside a write. A missing table and a key value of the wrong type cancel the
# request once every member passes (measured 2026-11-05). A refusal of a write
# member's SET value, WHERE condition or update expression names the member's
# position too, with no label of an expression, ahead of a later member and of
# a missing table of a member before it (measured 2026-12-18).

_MIXED = (
    "ExecuteTransaction API does not support both read and write operations in the same "
    "request."
)
_SEED_READ = "SELECT * FROM {t} WHERE pk = '{s}' AND sk = 'b'"
_SYNTAX = "SELECT * FROM"
_INDEX_READ = "SELECT * FROM {t}.\"gsi\" WHERE g = 'a' AND gs = '1'"
_PARTIAL_READ = "SELECT * FROM {t} WHERE pk = '{s}'"
_KEY_ONLY_EXISTS = "EXISTS(SELECT * FROM {t} WHERE pk = '{s}' AND sk = 'b')"
_MISSING_READ = "SELECT * FROM nosuch_tbl WHERE pk = 'a' AND sk = 'b'"
_INSERT = "INSERT INTO {t} VALUE {{'pk':'{n}','sk':'b','a':1}}"
_UNBOUND_INSERT = "INSERT INTO {t} VALUE {{'pk':'{n}','sk':?}}"
_RETURNING_UPDATE = "UPDATE {t} SET x = 1 WHERE pk = '{r}' AND sk = 'b' RETURNING ALL NEW *"


def _positional(index, message):
    return f"Validation failed in TransactStatements[{index}]: {message}"


_RETURNING = "RETURNING clause is not supported in ExecuteTransaction."
_INDEX = "Reads on indices are not supported within transactions."
_PARTIAL_KEY = (
    "Select statements within ExecuteTransaction must specify the primary key in the where "
    "clause."
)
_EXISTS_FORM = "EXISTS() must contain a single item read with additional condition"
_EXISTS_INDEX = "Operations on indices are not supported in transactions"
_UNBOUND = "Number of parameters in request and statement don't match."
_UNEXPECTED_TERM = "Statement wasn't well formed, can't be processed: Unexpected term"
_BLANK = "   "
_INTO_KEY_EXISTS = "EXISTS(SELECT * FROM {t} WHERE pk = '{s}' AND sk = 'b' AND pk.c = 1)"
_INTO_KEY = (
    "Key attributes must be scalars; list random access '[]' and map lookup '.' are not "
    "allowed: Key pk"
)
_OPERAND_TYPE = (
    "Incorrect operand type for operator or function; operator or function: {}, operand type: {}"
)
_ADD_A_LIST = "UPDATE {t} SET a = a + [1] WHERE pk = '{s}' AND sk = 'b'"
_APPEND_A_NUMBER = "UPDATE {t} SET l = list_append(l, 1) WHERE pk = '{s}' AND sk = 'b'"
_CALL_OPERAND = "UPDATE {t} SET x = 1 WHERE pk = '{s}' AND sk = 'b' AND b < attribute_exists(a)"
_MISSING_WRITE = "UPDATE nosuch_tbl SET x = 1 WHERE pk = 'a' AND sk = 'b'"
_APPEND_W = "UPDATE {t} SET l = list_append(l, 1) WHERE pk = 'w' AND sk = 'b'"
_ORDERING_W = "UPDATE {t} SET c = 1 WHERE pk = 'w' AND sk = 'b' AND b < attribute_exists(a)"
# A first member with a fault of its condition or update expression, and a
# later member with each of these faults: the first member's fault is
# reported (measured 2027-01-02, #2466).
_FIRST_FAULTS = [
    ("list-append", _APPEND_W, _OPERAND_TYPE.format("list_append", "N")),
    ("call-as-an-ordering-operand", _ORDERING_W, _OPERAND_TYPE.format("<", "BOOL")),
]
_XY = "WHERE pk = 'x' AND sk = 'y'"
_LATER_FAULTS = [
    ("between", f"UPDATE {{t}} SET q = 1 {_XY} AND a BETWEEN 2 AND 1"),
    ("in-101", f"UPDATE {{t}} SET q = 1 {_XY} AND a IN [" + ", ".join(map(str, range(101))) + "]"),
    ("or-301", f"UPDATE {{t}} SET q = 1 {_XY} AND ("
     + " OR ".join(f"a = {i}" for i in range(302)) + ")"),
    ("size-of-two", f"UPDATE {{t}} SET q = 1 {_XY} AND size(a, b) > 1"),
    ("attribute-type-number", f"UPDATE {{t}} SET q = 1 {_XY} AND attribute_type(a, 1)"),
    ("attribute-type-name", f"UPDATE {{t}} SET q = 1 {_XY} AND attribute_type(a, 'Q')"),
    ("unknown-function", f"UPDATE {{t}} SET q = 1 {_XY} AND nofn(a)"),
    ("set-add-of-a-number", f"UPDATE {{t}} SET ss = set_add(ss, 1) {_XY}"),
    ("set-twice", f"UPDATE {{t}} SET a = 1, a = 2 {_XY}"),
    ("set-size", f"UPDATE {{t}} SET a = size(b) {_XY}"),
    ("if-not-exists-of-a-literal", f"UPDATE {{t}} SET a = if_not_exists(1, 2) {_XY}"),
    ("is-int", f"UPDATE {{t}} SET q = 1 {_XY} AND a IS INT"),
    ("number-overflow", f"UPDATE {{t}} SET a = 1E+200 {_XY}"),
    ("begins-with-a-number-second", f"UPDATE {{t}} SET q = 1 {_XY} AND begins_with(s, 1)"),
    ("empty-bag", "INSERT INTO {t} VALUE {{'pk': 'x', 'sk': 'y', 'a': <<>>}}"),
    ("unbound-parameter", f"UPDATE {{t}} SET a = ? {_XY}"),
]


@pytest.mark.parametrize(
    "templates, message",
    [
        ([_SEED_READ, _INSERT, _SYNTAX], _MIXED),
        ([_RETURNING_UPDATE, _SYNTAX], _positional(0, _RETURNING)),
        ([_INDEX_READ, _INSERT], _positional(0, _INDEX)),
        ([_PARTIAL_READ, _MISSING_READ], _positional(0, _PARTIAL_KEY)),
        ([_KEY_ONLY_EXISTS, _SEED_READ], _positional(0, _EXISTS_FORM)),
        (["EXISTS(SELECT * FROM \"nosuch_tbl\".\"idx\" WHERE pk = 'a' AND x = 1)"],
         _positional(0, _EXISTS_INDEX)),
        ([_SEED_READ, _UNBOUND_INSERT], _positional(1, _UNBOUND)),
        ([_MISSING_READ, _PARTIAL_READ], _positional(1, _PARTIAL_KEY)),
        ([_MISSING_READ, _INDEX_READ], _positional(1, _INDEX)),
        ([_SEED_READ, _RETURNING_UPDATE], _positional(1, _RETURNING)),
        ([_INSERT, _INDEX_READ], _positional(1, _INDEX)),
        ([_INSERT, _PARTIAL_READ], _positional(1, _PARTIAL_KEY)),
        ([_SEED_READ, _KEY_ONLY_EXISTS], _positional(1, _EXISTS_FORM)),
        ([_SEED_READ,
          "EXISTS(SELECT * FROM {t}.\"gsi\" WHERE g = 'a' AND gs = '1' AND x = 0)"],
         _positional(1, _EXISTS_INDEX)),
        ([_SEED_READ, "UPDATE {t} SET a = ? WHERE pk = '{n}' AND sk = 'b'"],
         _positional(1, _UNBOUND)),
        ([_SEED_READ, _INDEX_READ, _INSERT], _positional(1, _INDEX)),
        ([_UNBOUND_INSERT, _RETURNING_UPDATE], _positional(0, _UNBOUND)),
        ([_KEY_ONLY_EXISTS, _UNBOUND_INSERT], _positional(0, _EXISTS_FORM)),
        (["INSERT INTO nosuch_tbl VALUE {{'pk':'a','sk':'b'}}", _RETURNING_UPDATE],
         _positional(1, _RETURNING)),
        (["UPDATE {t} SET x = 1 WHERE pk = '{n}'", _RETURNING_UPDATE],
         _positional(1, _RETURNING)),
        (["INSERT INTO nosuch_tbl VALUE {{'pk':'a','sk':'b'}}", _KEY_ONLY_EXISTS],
         _positional(1, _EXISTS_FORM)),
        (["SELECT * FROM {t} WHERE pk = '{s}' AND sk = 1", _PARTIAL_READ],
         _positional(1, _PARTIAL_KEY)),
        ([_MISSING_READ, _SYNTAX], _positional(1, _UNEXPECTED_TERM)),
        ([_SEED_READ, "INSERT INTO nosuch_tbl VALUE {{'pk':'a','sk':'b'}}"], _MIXED),
        ([_INSERT, _MISSING_READ], _MIXED),
        (["UPDATE nosuch_tbl SET x = 1 WHERE pk = 'a' AND sk = 'b' RETURNING ALL NEW *",
          _SEED_READ], _MIXED),
        ([_PARTIAL_READ, _BLANK], _positional(0, _PARTIAL_KEY)),
        ([_RETURNING_UPDATE, _BLANK], _positional(0, _RETURNING)),
        ([_SEED_READ, _INSERT, _BLANK], _MIXED),
        ([_INDEX_READ, _BLANK], _positional(0, _INDEX)),
        ([_INTO_KEY_EXISTS, _BLANK], _positional(0, _INTO_KEY)),
        ([_INTO_KEY_EXISTS, _SYNTAX], _positional(0, _INTO_KEY)),
        ([_RETURNING_UPDATE, "INSERT INTO {t} VALUE {{'pk':'{n}','sk':'b','x':-0.0}}"],
         _positional(0, _RETURNING)),
        (["UPDATE {t} SET x = 1 WHERE pk = '{r}' AND sk = 'b' AND pk.c = 1", _PARTIAL_READ],
         _positional(1, _PARTIAL_KEY)),
        ([_ADD_A_LIST], _positional(0, _OPERAND_TYPE.format("+", "L"))),
        ([_INSERT, "UPDATE {t} SET a = 'x' - a WHERE pk = '{s}' AND sk = 'b'"],
         _positional(1, _OPERAND_TYPE.format("-", "S"))),
        ([_MISSING_WRITE, _ADD_A_LIST], _positional(1, _OPERAND_TYPE.format("+", "L"))),
        ([_APPEND_A_NUMBER], _positional(0, _OPERAND_TYPE.format("list_append", "N"))),
        (["UPDATE {t} SET x = 1 WHERE pk = '{s}' AND sk = 'b' AND begins_with(1, a)"],
         _positional(0, _OPERAND_TYPE.format("begins_with", "N"))),
        ([_INSERT, _CALL_OPERAND], _positional(1, _OPERAND_TYPE.format("<", "BOOL"))),
        (["DELETE FROM {t} WHERE pk = '{r}' AND sk = 'b' AND b < attribute_exists(a)"],
         _positional(0, _OPERAND_TYPE.format("<", "BOOL"))),
        (["EXISTS(SELECT * FROM {t} WHERE pk = '{s}' AND sk = 'b' AND b < attribute_exists(a))",
          _INSERT], _positional(0, _OPERAND_TYPE.format("<", "BOOL"))),
        ([_MISSING_WRITE, _CALL_OPERAND], _positional(1, _OPERAND_TYPE.format("<", "BOOL"))),
        ([_CALL_OPERAND, "UPDATE {t} SET a = a + [1] WHERE pk = '{r}' AND sk = 'b'"],
         _positional(0, _OPERAND_TYPE.format("<", "BOOL"))),
        ([_APPEND_A_NUMBER, "UPDATE {t} SET a = a + [1] WHERE pk = '{r}' AND sk = 'b'"],
         _positional(0, _OPERAND_TYPE.format("list_append", "N"))),
        (["UPDATE {t} SET l = list_append(l, 1) WHERE pk = '{s}' AND sk = 'b' "
          "AND b < attribute_exists(a)"], _positional(0, _OPERAND_TYPE.format("<", "BOOL"))),
        # Measured 2026-12-18 (#1209).
        (["UPDATE {t} SET x = 1 WHERE pk = '{s}' AND sk = 'b' AND size(1) = 1"],
         _positional(0, _OPERAND_TYPE.format("size", "N"))),
        # Measured 2027-01-02 (#2464, #2466): a member's condition and update
        # expression come ahead of its own RETURNING clause, missing table,
        # key value of the wrong type and update of a key attribute, and
        # ahead of every check of a later member.
        (["UPDATE nosuch_tbl SET c = 1 WHERE pk = 'x' AND b < attribute_exists(a)"],
         _positional(0, _OPERAND_TYPE.format("<", "BOOL"))),
        (["UPDATE nosuch_tbl SET l = list_append(l, 1) WHERE pk = 'x'"],
         _positional(0, _OPERAND_TYPE.format("list_append", "N"))),
        (["UPDATE nosuch_tbl SET l = list_append(l, 1) WHERE pk = 'x' RETURNING ALL NEW *"],
         _positional(0, _OPERAND_TYPE.format("list_append", "N"))),
        (["DELETE FROM nosuch_tbl WHERE pk = 'x' AND b < attribute_exists(a)"],
         _positional(0, _OPERAND_TYPE.format("<", "BOOL"))),
        (["EXISTS(SELECT * FROM nosuch_tbl WHERE pk = 'x' AND b < attribute_exists(a))",
          "UPDATE nosuch_tbl SET a = 1 WHERE pk = 'y'"],
         _positional(0, _OPERAND_TYPE.format("<", "BOOL"))),
        (["UPDATE {t} SET c = 1 WHERE pk = 1 AND sk = 'b' AND b < attribute_exists(a)"],
         _positional(0, _OPERAND_TYPE.format("<", "BOOL"))),
        (["UPDATE {t} SET l = list_append(l, 1) WHERE pk = 1 AND sk = 'b'"],
         _positional(0, _OPERAND_TYPE.format("list_append", "N"))),
        (["UPDATE {t} REMOVE sk WHERE pk = 'w' AND sk = 'b' AND b < attribute_exists(a)"],
         _positional(0, _OPERAND_TYPE.format("<", "BOOL"))),
        (["UPDATE {t} SET pk = 'zz', l = list_append(l, 1) WHERE pk = 'w' AND sk = 'b'"],
         _positional(0, _OPERAND_TYPE.format("list_append", "N"))),
        (["UPDATE {t} SET a = 1 WHERE pk = 1 AND sk = 'b'",
          "UPDATE nosuch_tbl SET l = list_append(l, 1) WHERE pk = 'x'"],
         _positional(1, _OPERAND_TYPE.format("list_append", "N"))),
        ([_ADD_A_LIST,
          "UPDATE {t} SET s = 'beta' WHERE pk = 'k1' AND sk = 'b' AND begins_with(s, 1)"],
         _positional(0, _OPERAND_TYPE.format("+", "L"))),
        ([_APPEND_W, _RETURNING_UPDATE], _positional(0, _OPERAND_TYPE.format("list_append", "N"))),
        ([_APPEND_W, _SEED_READ], _positional(0, _OPERAND_TYPE.format("list_append", "N"))),
        ([_CALL_OPERAND, "EXISTS(SELECT * FROM {t}.\"gsi\" WHERE g = 'a' AND gs = '1' AND x = 0)"],
         _positional(0, _OPERAND_TYPE.format("<", "BOOL"))),
        ([_APPEND_W, _KEY_ONLY_EXISTS], _positional(0, _OPERAND_TYPE.format("list_append", "N"))),
        (["UPDATE {t} SET l = list_append(l, 1) WHERE pk = '{s}' AND sk = 'b' RETURNING ALL NEW *"],
         _positional(0, _OPERAND_TYPE.format("list_append", "N"))),
        ([_CALL_OPERAND + " RETURNING ALL NEW *"],
         _positional(0, _OPERAND_TYPE.format("<", "BOOL"))),
        # Measured 2026-12-19 (#2587).
        (["UPDATE nosuch_tbl SET q = 1 WHERE pk = 'p' AND x BETWEEN begins_with(1, c) "
          "AND contains(a, a)"], _positional(0, _OPERAND_TYPE.format("begins_with", "N"))),
        *[([first, later], _positional(0, message))
          for _, first, message in _FIRST_FAULTS for _, later in _LATER_FAULTS],
    ],
    ids=[
        "read-write-then-syntax",
        "returning-then-syntax",
        "index-read-then-write",
        "partial-key-then-missing-table",
        "key-only-exists-then-read",
        "exists-on-an-index-of-a-missing-table",
        "read-then-unbound-insert",
        "missing-table-then-partial-key",
        "missing-table-then-index-read",
        "read-then-returning",
        "write-then-index-read",
        "write-then-partial-key",
        "read-then-key-only-exists",
        "read-then-exists-on-an-index",
        "read-then-unbound-set",
        "read-then-index-read-then-write",
        "unbound-insert-then-returning",
        "key-only-exists-then-unbound-insert",
        "write-on-a-missing-table-then-returning",
        "partial-key-write-then-returning",
        "write-on-a-missing-table-then-key-only-exists",
        "key-type-then-partial-key",
        "missing-table-then-syntax",
        "read-then-write-on-a-missing-table",
        "write-then-read-of-a-missing-table",
        "returning-on-a-missing-table-then-read",
        "partial-key-then-blank",
        "returning-then-blank",
        "read-write-then-blank",
        "index-read-then-blank",
        "exists-into-a-key-then-blank",
        "exists-into-a-key-then-syntax",
        "returning-then-negative-zero",
        "write-into-a-key-then-partial-key",
        "arithmetic-on-a-list",
        "write-then-arithmetic-on-a-string",
        "missing-table-then-arithmetic",
        "list-append-of-a-number",
        "begins-with-a-number-first",
        "write-then-call-as-an-ordering-operand",
        "delete-with-a-call-as-an-ordering-operand",
        "exists-with-a-call-as-an-ordering-operand",
        "missing-table-then-call-as-an-ordering-operand",
        "call-as-an-ordering-operand-then-arithmetic",
        "list-append-then-arithmetic",
        "call-as-an-ordering-operand-then-list-append",
        "size-of-a-number",
        "call-as-an-ordering-operand-on-a-missing-table",
        "list-append-of-a-number-on-a-missing-table",
        "list-append-with-returning-on-a-missing-table",
        "delete-with-a-call-as-an-ordering-operand-on-a-missing-table",
        "exists-with-a-call-as-an-ordering-operand-on-a-missing-table",
        "call-as-an-ordering-operand-with-a-key-type",
        "list-append-with-a-key-type",
        "call-as-an-ordering-operand-with-a-key-removal",
        "list-append-with-a-key-update",
        "key-type-then-list-append-on-a-missing-table",
        "arithmetic-on-a-list-then-parse-refusal",
        "list-append-then-returning",
        "list-append-then-read",
        "call-as-an-ordering-operand-then-exists-on-an-index",
        "list-append-then-key-only-exists",
        "list-append-with-returning",
        "call-as-an-ordering-operand-with-returning",
        "refused-call-as-a-between-bound-on-a-missing-table",
        *[f"{name}-then-{fault}" for name, _, _ in _FIRST_FAULTS for fault, _ in _LATER_FAULTS],
    ],
)
def test_the_first_member_that_fails_is_reported(dynamodb_client, gtable, templates, message):
    run = uuid.uuid4().hex[:6]
    with pytest.raises(ClientError) as excinfo:
        _txn(dynamodb_client, _members(gtable, templates, s="seed", n=f"tq-{run}",
                                       r=f"tq-r-{run}"))
    assert _error(excinfo) == ("ValidationException", message)


_KEY_TYPE_READ = "SELECT * FROM {t} WHERE pk = '{s}' AND sk = 1"


@pytest.mark.parametrize(
    "templates, reasons",
    [
        ([_MISSING_READ, _KEY_TYPE_READ], [_NOT_FOUND, _KEY_MISMATCH]),
        ([_KEY_TYPE_READ, _MISSING_READ], [_KEY_MISMATCH, _NOT_FOUND]),
        ([_MISSING_READ, "SELECT * FROM nosuch_tbl2 WHERE pk = 'a' AND sk = 'b'", _SEED_READ],
         [_NOT_FOUND, _NOT_FOUND, _NONE]),
        (["SELECT * FROM \"nosuch_tbl\".\"idx\" WHERE pk = 'a'"], [_NOT_FOUND]),
    ],
    ids=["missing-table-then-key-type", "key-type-then-missing-table", "two-missing-tables",
         "index-read-of-a-missing-table"],
)
def test_a_read_cancellation_gives_every_member_its_reason(
    dynamodb_client, gtable, templates, reasons
):
    with pytest.raises(ClientError) as excinfo:
        _txn(dynamodb_client, _members(gtable, templates, s="seed"))
    err = excinfo.value.response
    assert err["Error"]["Code"] == "TransactionCanceledException"
    assert err["CancellationReasons"] == reasons


# --- an index key of the wrong type -----------------------------------------------
# A write member that gives an index key a value of the wrong type, in an
# UPDATE's SET or an INSERT's item, has that refusal as its reason, beside
# the reasons of the other members: each such member has it, a member on a
# missing table or without the full key has its own, and no condition is
# evaluated. A member without the full key has that reason instead. An empty
# value set on an index key by an UPDATE is no reason (measured 2026-11-05).

_INDEX_KEY = _invalid("Type mismatch for Index Key g Expected: S Actual: N IndexName: gsi")
_SET_INDEX_KEY = "UPDATE {t} SET g = 1 WHERE pk = '{k}' AND sk = 'b'"
_INSERT_INDEX_KEY = "INSERT INTO {t} VALUE {{'pk':'{n}','sk':'b','g':1}}"


@pytest.mark.parametrize(
    "templates, reasons",
    [
        ([_SET_INDEX_KEY], [_INDEX_KEY]),
        ([_INSERT_INDEX_KEY], [_INDEX_KEY]),
        ([_SET_INDEX_KEY, "UPDATE {t} SET g = 1 WHERE pk = '{j}' AND sk = 'b'"],
         [_INDEX_KEY, _INDEX_KEY]),
        ([_SET_INDEX_KEY, _INSERT_INDEX_KEY], [_INDEX_KEY, _INDEX_KEY]),
        ([_INSERT_INDEX_KEY, _SET_INDEX_KEY], [_INDEX_KEY, _INDEX_KEY]),
        ([_SET_INDEX_KEY, "UPDATE {t} SET x = 1 WHERE pk = '{j}'"], [_INDEX_KEY, _KEY_MISMATCH]),
        (["UPDATE {t} SET x = 1 WHERE pk = '{j}'", _SET_INDEX_KEY], [_KEY_MISMATCH, _INDEX_KEY]),
        ([_SET_INDEX_KEY, "UPDATE {t} SET pk = 'z' WHERE pk = '{j}' AND sk = 'b'"],
         [_INDEX_KEY, _invalid("Cannot update attribute pk. This attribute is part of the key")]),
        ([_SET_INDEX_KEY, "UPDATE {t} SET x = 1 WHERE pk = '{j}' AND sk = 'b' AND a = 99"],
         [_INDEX_KEY, _NONE]),
        ([_SET_INDEX_KEY, "UPDATE nosuch_tbl SET x = 1 WHERE pk = 'a' AND sk = 'b'"],
         [_INDEX_KEY, _NOT_FOUND]),
        (["UPDATE {t} SET g = 1 WHERE pk = '{k}'"], [_KEY_MISMATCH]),
        (["UPDATE {t} SET g = 1 WHERE pk = '{k}' AND sk = 1"], [_KEY_MISMATCH]),
        ([_SET_INDEX_KEY, "UPDATE {t} SET g = '' WHERE pk = '{j}' AND sk = 'b'"],
         [_INDEX_KEY, _NONE]),
    ],
    ids=[
        "update",
        "insert",
        "two-updates",
        "update-then-insert",
        "insert-then-update",
        "update-then-partial-key",
        "partial-key-then-update",
        "update-then-set-of-a-key",
        "update-then-failed-condition",
        "update-then-missing-table",
        "partial-key-in-the-member",
        "key-type-in-the-member",
        "update-then-empty-index-key",
    ],
)
def test_each_member_that_gives_an_index_key_the_wrong_type_has_the_reason(
    dynamodb_client, gtable, templates, reasons
):
    run = uuid.uuid4().hex[:6]
    first = put(dynamodb_client, gtable, f"ik-{run}-k")
    second = put(dynamodb_client, gtable, f"ik-{run}-j")
    absent = f"{first}-absent"
    statements = [
        {"Statement": t.format(t=f'"{gtable}"', k=first, j=second, n=absent)} for t in templates
    ]
    with pytest.raises(ClientError) as excinfo:
        _txn(dynamodb_client, statements)
    err = excinfo.value.response
    codes = ", ".join(reason["Code"] for reason in reasons)
    assert err["Error"] == {
        "Code": "TransactionCanceledException",
        "Message": (
            "Transaction cancelled, please refer cancellation reasons for specific reasons "
            f"[{codes}]"
        ),
    }
    assert err["CancellationReasons"] == reasons
    assert _gget(dynamodb_client, gtable, first) == item(first)
    assert _gget(dynamodb_client, gtable, second) == item(second)
    assert _gget(dynamodb_client, gtable, absent) is None


# --- ConsumedCapacity of an index ------------------------------------------------
# A write transaction charges each write to an index at the units an
# UpdateItem charges it, beside the doubled units of the table (measured
# 2026-11-05). The same numbers come from PartiQL and the classic operation.


def test_a_transaction_reports_its_index_units(dynamodb_client, gtable):
    put(dynamodb_client, gtable, "ct17")
    resp = _txn(
        dynamodb_client,
        _members(gtable, ["UPDATE {t} SET g = 'x' WHERE pk = '{k}' AND sk = 'b'"], k="ct17"),
        ReturnConsumedCapacity="INDEXES",
    )
    assert resp["ConsumedCapacity"] == [
        {
            "TableName": gtable,
            "CapacityUnits": 4.0,
            "WriteCapacityUnits": 4.0,
            "Table": {"CapacityUnits": 2.0, "WriteCapacityUnits": 2.0},
            "GlobalSecondaryIndexes": {"gsi": {"CapacityUnits": 2.0, "WriteCapacityUnits": 2.0}},
        }
    ]


def test_a_transaction_total_counts_its_index_units(dynamodb_client, gtable):
    put(dynamodb_client, gtable, "twr")
    put(dynamodb_client, gtable, "tws")
    resp = _txn(
        dynamodb_client,
        _members(
            gtable,
            [
                "UPDATE {t} SET a = 9 WHERE pk = '{r}' AND sk = 'b'",
                "UPDATE {t} SET a = 9 WHERE pk = '{s}' AND sk = 'b'",
            ],
            r="twr",
            s="tws",
        ),
        ReturnConsumedCapacity="TOTAL",
    )
    assert resp["ConsumedCapacity"] == [
        {"TableName": gtable, "CapacityUnits": 6.0, "WriteCapacityUnits": 6.0}
    ]


def test_transact_write_items_reports_its_index_units(dynamodb_client, gtable):
    pk = put(dynamodb_client, gtable, "ct18")
    resp = dynamodb_client.transact_write_items(
        TransactItems=[
            {
                "Update": {
                    "TableName": gtable,
                    "Key": {"pk": {"S": pk}, "sk": {"S": "b"}},
                    "UpdateExpression": "SET g = :g",
                    "ExpressionAttributeValues": {":g": {"S": "x"}},
                }
            }
        ],
        ReturnConsumedCapacity="INDEXES",
    )
    assert resp["ConsumedCapacity"] == [
        {
            "TableName": gtable,
            "CapacityUnits": 4.0,
            "WriteCapacityUnits": 4.0,
            "Table": {"CapacityUnits": 2.0, "WriteCapacityUnits": 2.0},
            "GlobalSecondaryIndexes": {"gsi": {"CapacityUnits": 2.0, "WriteCapacityUnits": 2.0}},
        }
    ]


def test_transact_write_items_total_counts_its_index_units(dynamodb_client, gtable):
    names = [put(dynamodb_client, gtable, "twi1"), put(dynamodb_client, gtable, "twi2")]
    resp = dynamodb_client.transact_write_items(
        TransactItems=[
            {
                "Update": {
                    "TableName": gtable,
                    "Key": {"pk": {"S": pk}, "sk": {"S": "b"}},
                    "UpdateExpression": "SET a = :a",
                    "ExpressionAttributeValues": {":a": {"N": "9"}},
                }
            }
            for pk in names
        ],
        ReturnConsumedCapacity="TOTAL",
    )
    assert resp["ConsumedCapacity"] == [
        {"TableName": gtable, "CapacityUnits": 6.0, "WriteCapacityUnits": 6.0}
    ]


def test_transact_write_items_members_that_write_no_index_entry_report_no_index_units(
    dynamodb_client, gtable
):
    """A Put of an item outside the sparse index, a ConditionCheck and a Delete
    of a missing item write nothing to `gsi`, so the total is the table's."""
    checked = put(dynamodb_client, gtable, "ct19")
    run = key("ct19-new")
    try:
        resp = dynamodb_client.transact_write_items(
            TransactItems=[
                {
                    "Put": {
                        "TableName": gtable,
                        "Item": {"pk": {"S": run}, "sk": {"S": "b"}, "a": {"N": "1"}},
                    }
                },
                {
                    "ConditionCheck": {
                        "TableName": gtable,
                        "Key": {"pk": {"S": checked}, "sk": {"S": "b"}},
                        "ConditionExpression": "attribute_exists(pk)",
                    }
                },
                {"Delete": {"TableName": gtable, "Key": {"pk": {"S": f"{run}-gone"}, "sk": {"S": "b"}}}},
            ],
            ReturnConsumedCapacity="INDEXES",
        )
        (capacity,) = resp["ConsumedCapacity"]
        assert "GlobalSecondaryIndexes" not in capacity
        assert capacity["CapacityUnits"] == capacity["Table"]["CapacityUnits"]
    finally:
        dynamodb_client.delete_item(TableName=gtable, Key={"pk": {"S": run}, "sk": {"S": "b"}})


# --- a member with a call an update cannot make ---------------------------------
# A SET value that calls a condition function or a function the service does
# not know fails the request with the member's position, at its place among
# the members: after the members before it pass their checks, ahead of a
# missing table of a member before it and of the mix of reads and writes
# (measured 2026-11-06).

_CALL_NOT_ALLOWED = "The function is not allowed in an update expression; function: size"
_CALL_SIZE = "UPDATE {t} SET a = size(m) WHERE pk = '{k}' AND sk = 'b'"
_CALL_UPPER = "UPDATE {t} SET a = upper(m) WHERE pk = '{k}' AND sk = 'b'"


def _upper_at(statement):
    return f"Unrecognized function: upper at 1:{statement.index('upper(') + 1}:5"


@pytest.mark.parametrize(
    "templates, index",
    [
        ([_CALL_SIZE], 0),
        ([_CALL_UPPER], 0),
        (["UPDATE {t} SET x = 1 WHERE pk = '{o}' AND sk = 'b'", _CALL_SIZE], 1),
        ([_CALL_UPPER, "UPDATE {t} SET x = 1 WHERE pk = '{o}' AND sk = 'b'"], 0),
        (["UPDATE \"nosuch_tbl_r3\" SET x = 1 WHERE pk = '{o}' AND sk = 'b'", _CALL_SIZE], 1),
        ([_SEED_READ, _CALL_UPPER], 1),
        ([_CALL_SIZE, _SEED_READ], 0),
        (["UPDATE \"nosuch_tbl_r3\" SET a = upper(m) WHERE pk = '{k}' AND sk = 'b'"], 0),
        (["UPDATE {t} SET a = size(m) WHERE pk = '{k}'"], 0),
    ],
)
def test_a_member_with_a_call_an_update_cannot_make_fails_the_request(
    dynamodb_client, gtable, templates, index
):
    names = {"k": f"tc-{uuid.uuid4().hex[:6]}", "o": f"tco-{uuid.uuid4().hex[:6]}", "s": "seed"}
    put(dynamodb_client, gtable, names["k"])
    put(dynamodb_client, gtable, names["o"])
    members = _members(gtable, templates, **names)
    refused = members[index]["Statement"]
    message = _upper_at(refused) if "upper(" in refused else _CALL_NOT_ALLOWED
    with pytest.raises(ClientError) as excinfo:
        _txn(dynamodb_client, members)
    assert _error(excinfo) == ("ValidationException", _positional(index, message))
    for name in ("k", "o"):
        assert _gget(dynamodb_client, gtable, key(names[name])) == item(key(names[name]))


def test_grouped_arithmetic_runs_in_a_transaction(dynamodb_client, gtable):
    name = f"tga-{uuid.uuid4().hex[:6]}"
    put(dynamodb_client, gtable, name)
    members = _members(gtable, ["UPDATE {t} SET a = (a + 1) + 1 WHERE pk = '{k}' AND sk = 'b'"], k=name)
    assert _txn(dynamodb_client, members)["Responses"] == []
    assert _gget(dynamodb_client, gtable, key(name))["a"] == {"N": "3"}


# --- a member with an empty bag or a parameter refused for its content ----------
# An empty bag and a number set two of whose members have one value fail the
# request with the member's position, at its place among the members. A
# parameter the service refuses for its content fails it without a position,
# when its member is reached (measured 2026-11-06).

_BAG_EMPTY = "Empty bags are not supported"
_NS_EQUAL = (
    "One or more parameter values were invalid: Input collection [1, 1.0] contains duplicates! "
    "under root"
)
_PARAMETER_SS_EMPTY = "One or more parameter values were invalid: An string set  may not be empty"


@pytest.fixture(scope="module")
def raw_client(endpoint_url):
    """A client that sends values botocore would refuse, as the service gets them."""
    region = os.environ.get("AWS_DEFAULT_REGION", "us-east-1")
    profile = os.environ.get("EXTENDDB_TEST_PROFILE") or None
    session = boto3.Session(profile_name=profile, region_name=region)
    kwargs: dict = {"service_name": "dynamodb", "config": Config(parameter_validation=False)}
    if endpoint_url:
        kwargs["endpoint_url"] = endpoint_url
        if endpoint_url.startswith("https://"):
            kwargs["verify"] = False
    return session.client(**kwargs)


@pytest.mark.parametrize(
    "templates, index, message",
    [
        (["INSERT INTO {t} VALUE {{'pk':'{n}','sk':'b','v':<<>>}}"], 0, _BAG_EMPTY),
        (["UPDATE {t} SET v = <<>> WHERE pk = '{k}' AND sk = 'b'"], 0, _BAG_EMPTY),
        (
            [
                "UPDATE {t} SET x = 1 WHERE pk = '{o}' AND sk = 'b'",
                "INSERT INTO {t} VALUE {{'pk':'{n}','sk':'b','v':<<>>}}",
            ],
            1,
            _BAG_EMPTY,
        ),
        (
            [
                "INSERT INTO \"nosuch_tbl_r3\" VALUE {{'pk':'{n}','sk':'b','x':1}}",
                "INSERT INTO {t} VALUE {{'pk':'{n}','sk':'b','v':<<>>}}",
            ],
            1,
            _BAG_EMPTY,
        ),
        (["INSERT INTO \"nosuch_tbl_r3\" VALUE {{'pk':'{n}','sk':'b','v':<<>>}}"], 0, _BAG_EMPTY),
        (
            [
                "EXISTS(SELECT * FROM {t} WHERE pk = '{k}' AND sk = 'b' AND v = <<>>)",
                "UPDATE {t} SET x = 1 WHERE pk = '{o}' AND sk = 'b'",
            ],
            0,
            _BAG_EMPTY,
        ),
        (["SELECT * FROM {t} WHERE pk = '{k}' AND sk = 'b' AND v = <<>>"], 0, _BAG_EMPTY),
        ([_SEED_READ, "INSERT INTO {t} VALUE {{'pk':'{n}','sk':'b','v':<<>>}}"], 1, _BAG_EMPTY),
        (["UPDATE {t} SET v = <<>> WHERE pk = '{k}'"], 0, _BAG_EMPTY),
        (["INSERT INTO {t} VALUE {{'pk':'{n}','sk':'b','v':<<1, 1.0>>}}"], 0, _NS_EQUAL),
    ],
)
def test_a_member_with_an_empty_bag_fails_the_request(
    dynamodb_client, gtable, templates, index, message
):
    names = {
        "k": f"tb-{uuid.uuid4().hex[:6]}",
        "o": f"tbo-{uuid.uuid4().hex[:6]}",
        "n": f"tbn-{uuid.uuid4().hex[:6]}",
        "s": "seed",
    }
    put(dynamodb_client, gtable, names["k"])
    put(dynamodb_client, gtable, names["o"])
    with pytest.raises(ClientError) as excinfo:
        _txn(dynamodb_client, _members(gtable, templates, **names))
    assert _error(excinfo) == ("ValidationException", _positional(index, message))
    for name in ("k", "o"):
        assert _gget(dynamodb_client, gtable, key(names[name])) == item(key(names[name]))
    assert _gget(dynamodb_client, gtable, key(names["n"])) is None


def test_a_parameter_refused_for_its_content_fails_the_request_without_a_position(
    raw_client, gtable
):
    names = {"k": f"tp-{uuid.uuid4().hex[:6]}", "o": f"tpo-{uuid.uuid4().hex[:6]}"}
    put(raw_client, gtable, names["k"])
    put(raw_client, gtable, names["o"])
    update = _sql("UPDATE {t} SET v = ? WHERE pk = '{k}' AND sk = 'b'", gtable, **names)
    other = _sql("UPDATE {t} SET x = 1 WHERE pk = '{o}' AND sk = 'b'", gtable, **names)
    empty = [{"SS": []}]
    # A fault of an earlier member's condition or update expression comes
    # first (measured 2027-01-02, #2466).
    append = {"Statement": _sql(_APPEND_W, gtable)}
    ordering = {"Statement": _sql(_ORDERING_W, gtable)}
    insert = _sql("INSERT INTO {t} VALUE {{'pk': 'x', 'sk': 'y', 'a': ?}}", gtable)
    nested = {"S": "leaf"}
    for _ in range(33):
        nested = {"M": {"n": nested}}
    add = _sql("UPDATE {t} SET a = a + ? WHERE pk = '{k}' AND sk = 'b'", gtable, **names)
    between = _sql(_LATER_FAULTS[0][1], gtable)
    append_first = _positional(0, _OPERAND_TYPE.format("list_append", "N"))
    ordering_first = _positional(0, _OPERAND_TYPE.format("<", "BOOL"))
    for members, message in [
        ([append, {"Statement": insert, "Parameters": empty}], append_first),
        ([ordering, {"Statement": insert, "Parameters": empty}], ordering_first),
        ([append, {"Statement": insert, "Parameters": [nested]}], append_first),
        ([ordering, {"Statement": insert, "Parameters": [nested]}], ordering_first),
        ([append, {"Statement": update, "Parameters": empty}], append_first),
        (
            [{"Statement": add, "Parameters": [{"S": "x"}]}, {"Statement": between}],
            _positional(0, _OPERAND_TYPE.format("+", "S")),
        ),
        ([{"Statement": update, "Parameters": empty}], _PARAMETER_SS_EMPTY),
        ([{"Statement": other}, {"Statement": update, "Parameters": empty}], _PARAMETER_SS_EMPTY),
        (
            [{"Statement": update, "Parameters": empty}, {"Statement": other + " AND"}],
            _PARAMETER_SS_EMPTY,
        ),
        (
            [{"Statement": other + " AND"}, {"Statement": update, "Parameters": empty}],
            _positional(
                0,
                "Statement wasn't well formed, can't be processed: Missing right-hand side "
                "expression of infix operator",
            ),
        ),
        (
            [{"Statement": update, "Parameters": [{"NULL": False}]}],
            "One or more parameter values were invalid: Null attribute value types must have the "
            "value of true",
        ),
        (
            [{"Statement": update, "Parameters": [{}]}],
            "Supplied AttributeValue is empty, must contain exactly one of the supported datatypes",
        ),
    ]:
        with pytest.raises(ClientError) as excinfo:
            _txn(raw_client, members)
        assert _error(excinfo) == ("ValidationException", message)
    for name in ("k", "o"):
        assert _gget(raw_client, gtable, key(names[name])) == item(key(names[name]))


# A null member of a set, a map or a list, and a value with no type, fail the
# request without a position, as the other refusals of a parameter's content
# do. A member the attribute value model does not name is ignored, and so is
# a member whose value is null. A value of the wrong JSON type in any member
# fails the request with a SerializationException, ahead of the checks of the
# request and of every member, a statement of only whitespace included
# (measured 2026-11-06). The service words that refusal as its JSON reader
# does, which ExtendDB does not, so only its code is compared.

_EMPTY_AV = "Supplied AttributeValue is empty, must contain exactly one of the supported datatypes"
_SS_NULL = (
    "One or more parameter values were invalid: An string set may not have a null string as a "
    "member"
)
_NULL_AV = "The supplied Item contains a null AttributeValue"


def _txn_raw(client, statements):
    """ExecuteTransaction with `statements` sent as they are written.
    botocore drops a null member, refuses a member the model does not name,
    and refuses a number where a binary goes, so the request's JSON is put in
    place before the request is signed."""
    payload = json.dumps({"TransactStatements": statements}).encode()

    def swap(params, **_kwargs):
        params["body"] = payload

    event = "before-call.dynamodb.ExecuteTransaction"
    client.meta.events.register(event, swap, unique_id="partiql-raw-body")
    try:
        return client.execute_transaction(TransactStatements=[{"Statement": "x"}])
    finally:
        client.meta.events.unregister(event, unique_id="partiql-raw-body")


def _deep_list(levels=33):
    value = {"L": [{"N": "1"}]}
    for _ in range(levels):
        value = {"L": [value]}
    return value


@pytest.mark.parametrize(
    "value, message",
    [
        ({"SS": ["a", None]}, _SS_NULL),
        ({"NS": ["1", None]}, "One or more parameter values were invalid: Numeric sets may not contain null"),
        (
            {"BS": ["AQ==", None]},
            "One or more parameter values were invalid: Binary sets may not contain null or empty "
            "values",
        ),
        ({"M": {"x": {"SS": ["a", None]}}}, _SS_NULL),
        ({"L": [{"SS": ["a", None]}]}, _SS_NULL),
        ({"X": "1"}, _EMPTY_AV),
        ({"X": None}, _EMPTY_AV),
        ({"s": "a"}, _EMPTY_AV),
        ({"S": None}, _EMPTY_AV),
        ({"M": {"x": {"X": "1"}}}, _EMPTY_AV),
        ({"L": [{"X": "1"}]}, _EMPTY_AV),
    ],
)
def test_a_null_member_or_a_value_with_no_type_fails_the_request_without_a_position(
    raw_client, gtable, value, message
):
    names = {"k": f"tn-{uuid.uuid4().hex[:6]}", "o": f"tno-{uuid.uuid4().hex[:6]}"}
    put(raw_client, gtable, names["k"])
    update = _sql("UPDATE {t} SET v = ? WHERE pk = '{k}' AND sk = 'b'", gtable, **names)
    other = _sql("UPDATE {t} SET x = 1 WHERE pk = '{o}' AND sk = 'b'", gtable, **names)
    for members in (
        [{"Statement": update, "Parameters": [value]}],
        [{"Statement": other}, {"Statement": update, "Parameters": [value]}],
    ):
        with pytest.raises(ClientError) as excinfo:
            _txn_raw(raw_client, members)
        assert _error(excinfo) == ("ValidationException", message)
    assert _gget(raw_client, gtable, key(names["k"])) == item(key(names["k"]))


@pytest.mark.parametrize(
    "params, message",
    [
        ([{"M": {"a": {"M": {"b": None}}}}], _NULL_AV + ": b is null"),
        ([{"L": [{"M": {"b": None}}]}], _NULL_AV + ": b is null"),
        ([{"M": {"a": {"L": [None]}}}], _NULL_AV),
        ([{"L": [{"L": [None]}]}], _NULL_AV),
        ([{"M": {"x": None, "y": {"SS": []}}}], _NULL_AV + ": x is null"),
        ([{"L": [None]}, {"SS": []}], _NULL_AV),
        ([{"SS": []}, {"L": [None]}], _PARAMETER_SS_EMPTY),
        ([{"L": [None, {"SS": []}]}], _NULL_AV),
        ([{"L": [{"SS": []}, None]}], _PARAMETER_SS_EMPTY),
        ([{"M": {"x": None}}, _deep_list()], _NULL_AV + ": x is null"),
        (
            [_deep_list(), {"M": {"x": None}}],
            "Nesting Levels have exceeded supported limits: Attributes in the item have nested "
            "levels beyond supported limit",
        ),
    ],
)
def test_a_null_member_of_a_map_or_a_list_is_refused_in_its_place(
    raw_client, gtable, params, message
):
    name = f"tl-{uuid.uuid4().hex[:6]}"
    put(raw_client, gtable, name)
    update = _sql("UPDATE {t} SET v = ?, w = ? WHERE pk = '{k}' AND sk = 'b'", gtable, k=name)
    padded = params + [{"N": "1"}] * (2 - len(params))
    with pytest.raises(ClientError) as excinfo:
        _txn_raw(raw_client, [{"Statement": update, "Parameters": padded}])
    assert _error(excinfo) == ("ValidationException", message)
    assert _gget(raw_client, gtable, key(name)) == item(key(name))


def test_a_member_the_model_does_not_name_is_ignored(raw_client, gtable):
    name = f"ti-{uuid.uuid4().hex[:6]}"
    put(raw_client, gtable, name)
    update = _sql("UPDATE {t} SET v = ? WHERE pk = '{k}' AND sk = 'b'", gtable, k=name)
    assert _txn_raw(raw_client, [{"Statement": update, "Parameters": [{"X": "1", "S": "a"}]}])[
        "Responses"
    ] == []
    assert _gget(raw_client, gtable, key(name))["v"] == {"S": "a"}
    update = _sql("UPDATE {t} SET v = ?, w = ? WHERE pk = '{k}' AND sk = 'b'", gtable, k=name)
    params = [{"M": {"x": {"S": "a", "N": None}}}, {"N": "1"}]
    assert _txn_raw(raw_client, [{"Statement": update, "Parameters": params}])["Responses"] == []
    assert _gget(raw_client, gtable, key(name))["v"] == {"M": {"x": {"S": "a"}}}


def _serialization_refusal(excinfo):
    """The code and the HTTP status of a refusal of the request's JSON."""
    resp = excinfo.value.response
    return resp["Error"]["Code"], resp["ResponseMetadata"]["HTTPStatusCode"]


@pytest.mark.parametrize(
    "value",
    [
        {"SS": [1]},
        {"NS": [1]},
        {"BS": [1]},
        {"M": {"x": {"SS": [1]}}},
        {"L": [{"NS": [1]}]},
        {"BOOL": "x"},
        {"S": 1},
        {"SS": "a"},
        {"B": "%%%"},
        "a",
    ],
)
def test_a_parameter_of_the_wrong_json_type_fails_the_request(raw_client, gtable, value):
    names = {"k": f"tt-{uuid.uuid4().hex[:6]}", "o": f"tto-{uuid.uuid4().hex[:6]}"}
    put(raw_client, gtable, names["k"])
    put(raw_client, gtable, names["o"])
    update = _sql("UPDATE {t} SET v = ? WHERE pk = '{k}' AND sk = 'b'", gtable, **names)
    other = _sql("UPDATE {t} SET x = 1 WHERE pk = '{o}' AND sk = 'b'", gtable, **names)
    for members in (
        [{"Statement": update, "Parameters": [value]}],
        [{"Statement": other}, {"Statement": update, "Parameters": [value]}],
    ):
        with pytest.raises(ClientError) as excinfo:
            _txn_raw(raw_client, members)
        assert _serialization_refusal(excinfo) == ("SerializationException", 400)
    for name in ("k", "o"):
        assert _gget(raw_client, gtable, key(names[name])) == item(key(names[name]))


@pytest.mark.parametrize(
    "params",
    [
        [{"BOOL": "x"}, {"SS": []}],
        [{"SS": []}, {"BOOL": "x"}],
        [{"N": "abc"}, {"BOOL": "x"}],
        [_deep_list(), {"BOOL": "x"}],
        [{"L": [{"SS": []}, {"BOOL": "x"}]}, {"N": "1"}],
        [{"SS": []}, {"NS": [1]}],
        [{"SS": []}, {"SS": [1]}],
    ],
)
def test_a_parameter_of_the_wrong_json_type_comes_ahead_of_the_others(raw_client, gtable, params):
    name = f"to-{uuid.uuid4().hex[:6]}"
    put(raw_client, gtable, name)
    update = _sql("UPDATE {t} SET v = ?, w = ? WHERE pk = '{k}' AND sk = 'b'", gtable, k=name)
    with pytest.raises(ClientError) as excinfo:
        _txn_raw(raw_client, [{"Statement": update, "Parameters": params}])
    assert _serialization_refusal(excinfo) == ("SerializationException", 400)
    assert _gget(raw_client, gtable, key(name)) == item(key(name))


def test_a_parameter_of_the_wrong_json_type_comes_ahead_of_the_request_and_its_members(
    raw_client, gtable
):
    name = f"tr-{uuid.uuid4().hex[:6]}"
    put(raw_client, gtable, name)
    update = _sql("UPDATE {t} SET v = ? WHERE pk = '{k}' AND sk = 'b'", gtable, k=name)
    other = _sql("UPDATE {t} SET x = 1 WHERE pk = '{k}' AND sk = 'b'", gtable, k=name)
    read = _sql("SELECT * FROM {t} WHERE pk = '{k}' AND sk = 'b' AND a = ?", gtable, k=name)
    bad = [{"BOOL": "x"}]
    reads = [
        {"Statement": _sql("SELECT * FROM {t} WHERE pk = '{r}' AND sk = 'b'", gtable, r=f"r{i}")}
        for i in range(100)
    ]
    cases = [
        [{"Statement": "  ", "Parameters": bad}],
        [{"Statement": other}, {"Statement": "  ", "Parameters": bad}],
        [{"Statement": update + " AND", "Parameters": bad}],
        reads + [{"Statement": read, "Parameters": bad}],
    ]
    inserted = []
    for first in (
        {"Statement": update, "Parameters": [{"SS": []}]},
        {"Statement": update + " AND"},
        {"Statement": "  "},
    ):
        two = f"trt-{uuid.uuid4().hex[:6]}"
        insert = _sql("INSERT INTO {t} VALUE {{'pk':'{n}','sk':'b'}}", gtable, n=two)
        cases.append([first, {"Statement": insert, "Parameters": bad}])
        inserted.append(two)
    two = f"trt-{uuid.uuid4().hex[:6]}"
    insert = _sql("INSERT INTO {t} VALUE {{'pk':'{n}','sk':'b'}}", gtable, n=two)
    cases.append([{"Statement": insert}, {"Statement": update, "Parameters": bad}])
    inserted.append(two)
    for members in cases:
        with pytest.raises(ClientError) as excinfo:
            _txn_raw(raw_client, members)
        assert _serialization_refusal(excinfo) == ("SerializationException", 400), members
    # A statement of only whitespace is refused ahead of the content of its
    # parameters.
    with pytest.raises(ClientError) as excinfo:
        _txn_raw(raw_client, [{"Statement": "  ", "Parameters": [{"SS": []}]}])
    assert _error(excinfo) == (
        "ValidationException",
        "ExecuteTransaction can not have empty statement.",
    )
    for two in inserted:
        assert _gget(raw_client, gtable, key(two)) is None
    assert _gget(raw_client, gtable, key(name)) == item(key(name))
