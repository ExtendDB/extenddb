# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""Phase 1 table operations tests — dual-target against real DynamoDB and extenddb.

Covers: CreateTable, DescribeTable, ListTables, DeleteTable, and key error paths.
REQ-TEST-001, REQ-TEST-002, REQ-TEST-003, REQ-TEST-004
"""

from __future__ import annotations

import contextlib
import json
import os
import time
import uuid
from decimal import Decimal

import pytest
from botocore.exceptions import ClientError
from conftest import (
    _is_real_dynamodb,
    config_value,
    configured_backend,
    wait_for_active,
    wait_for_deleted,
)
from raw_signed_request import client_post
class TestCreateTable:
    """CreateTable operation tests."""

    def test_create_simple_hash_table(self, create_and_cleanup_table, dynamodb_client, unique_table_name):
        result = create_and_cleanup_table(unique_table_name)
        desc = result["TableDescription"]
        assert desc["TableName"] == unique_table_name
        assert desc["TableStatus"] in ("ACTIVE", "CREATING")
        assert len(desc["KeySchema"]) == 1
        assert desc["KeySchema"][0]["KeyType"] == "HASH"
        assert desc["TableArn"].endswith(f"table/{unique_table_name}")

    def test_create_hash_range_table(self, create_and_cleanup_table, dynamodb_client, unique_table_name):
        result = create_and_cleanup_table(
            unique_table_name,
            AttributeDefinitions=[
                {"AttributeName": "pk", "AttributeType": "S"},
                {"AttributeName": "sk", "AttributeType": "N"},
            ],
            KeySchema=[
                {"AttributeName": "pk", "KeyType": "HASH"},
                {"AttributeName": "sk", "KeyType": "RANGE"},
            ],
        )
        desc = result["TableDescription"]
        assert len(desc["KeySchema"]) == 2
        assert desc["KeySchema"][1]["KeyType"] == "RANGE"

    def test_create_provisioned_table(self, create_and_cleanup_table, dynamodb_client, unique_table_name):
        result = create_and_cleanup_table(
            unique_table_name,
            BillingMode="PROVISIONED",
            ProvisionedThroughput={"ReadCapacityUnits": 5, "WriteCapacityUnits": 5},
        )
        desc = result["TableDescription"]
        pt = desc["ProvisionedThroughput"]
        assert pt["ReadCapacityUnits"] == 5
        assert pt["WriteCapacityUnits"] == 5

    def test_create_duplicate_table_fails(self, create_and_cleanup_table, dynamodb_client, unique_table_name):
        create_and_cleanup_table(unique_table_name)
        with pytest.raises(ClientError) as exc_info:
            create_and_cleanup_table(unique_table_name)
        assert exc_info.value.response["Error"]["Code"] == "ResourceInUseException"

    def test_create_table_name_too_short(self, dynamodb_client_no_validation):
        """Table name shorter than 3 chars is rejected by the service."""
        with pytest.raises(ClientError) as exc_info:
            dynamodb_client_no_validation.create_table(
                TableName="ab",
                AttributeDefinitions=[{"AttributeName": "pk", "AttributeType": "S"}],
                KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}],
                BillingMode="PAY_PER_REQUEST",
            )
        assert exc_info.value.response["Error"]["Code"] == "ValidationException"

    def test_create_table_invalid_characters(self, dynamodb_client):
        with pytest.raises(ClientError) as exc_info:
            dynamodb_client.create_table(
                TableName="invalid table!",
                AttributeDefinitions=[{"AttributeName": "pk", "AttributeType": "S"}],
                KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}],
                BillingMode="PAY_PER_REQUEST",
            )
        err = exc_info.value.response["Error"]
        assert err["Code"] == "ValidationException"
class TestDescribeTable:
    """DescribeTable operation tests."""

    def test_describe_existing_table(self, create_and_cleanup_table, dynamodb_client, unique_table_name):
        create_and_cleanup_table(unique_table_name)
        result = dynamodb_client.describe_table(TableName=unique_table_name)
        desc = result["Table"]
        assert desc["TableName"] == unique_table_name
        assert desc["TableStatus"] in ("ACTIVE", "CREATING")
        assert "TableArn" in desc
        assert "TableId" in desc
        assert "CreationDateTime" in desc
        assert "TableSizeBytes" in desc
        assert "ItemCount" in desc

    def test_describe_nonexistent_table(self, dynamodb_client):
        with pytest.raises(ClientError) as exc_info:
            dynamodb_client.describe_table(TableName="nonexistent-table-xyz-999")
        err = exc_info.value.response["Error"]
        assert err["Code"] == "ResourceNotFoundException"


# Date members as (operation, path in its response). DynamoDB sends each as
# epoch seconds with at most three decimal places, measured in us-east-1: the
# first five rows on 2026-11-14 and 2026-11-16 (each response body read as
# text), DescribeBackup on 2026-11-20 and 2026-12-14, and
# RestoreTableFromBackup on 2026-12-14.
DATE_MEMBERS = [
    ("CreateTable", ("TableDescription", "CreationDateTime")),
    ("DescribeTable", ("Table", "CreationDateTime")),
    ("DescribeTable", ("Table", "BillingModeSummary", "LastUpdateToPayPerRequestDateTime")),
    ("CreateBackup", ("BackupDetails", "BackupCreationDateTime")),
    ("UpdateTable", ("TableDescription", "CreationDateTime")),
    ("DescribeBackup", ("BackupDescription", "SourceTableDetails", "TableCreationDateTime")),
    ("RestoreTableFromBackup", ("TableDescription", "CreationDateTime")),
]


@pytest.fixture(scope="module")
def date_member_answers(dynamodb_client):
    """The answers DATE_MEMBERS reads, every number kept as sent: an on-demand
    table, its backup and a table restored from it, and a provisioned table
    raised from 5/7 to 9/11."""
    from test_backup_restore_fidelity import (
        _delete_backup_when_available,
        _drop,
        wait_for_backup_available,
    )
    from test_vector_index_query_scan import _signed_post

    def call(operation: str, **body) -> dict:
        deadline = time.monotonic() + 300
        resp = _signed_post(operation, body)
        # The service refuses a backup until backups are enabled for the table.
        while "ContinuousBackupsUnavailable" in resp.text and time.monotonic() < deadline:
            time.sleep(5)
            resp = _signed_post(operation, body)
        assert resp.status_code == 200, f"{operation} failed: {resp.text}"
        return json.loads(resp.text, parse_float=Decimal)

    key = {
        "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
        "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
    }
    on_demand, provisioned, restored = (f"extenddb-test-{uuid.uuid4().hex[:12]}" for _ in range(3))
    answers: dict = {}
    try:
        answers["CreateTable"] = call(
            "CreateTable", TableName=on_demand, BillingMode="PAY_PER_REQUEST", **key
        )
        wait_for_active(dynamodb_client, on_demand)
        answers["DescribeTable"] = call("DescribeTable", TableName=on_demand)
        answers["CreateBackup"] = call("CreateBackup", TableName=on_demand, BackupName="dates")
        arn = answers["CreateBackup"]["BackupDetails"]["BackupArn"]
        wait_for_backup_available(dynamodb_client, arn)
        answers["DescribeBackup"] = call("DescribeBackup", BackupArn=arn)
        answers["RestoreTableFromBackup"] = call(
            "RestoreTableFromBackup", TargetTableName=restored, BackupArn=arn
        )
        pt = {"ReadCapacityUnits": 5, "WriteCapacityUnits": 7}
        call("CreateTable", TableName=provisioned, ProvisionedThroughput=pt, **key)
        wait_for_active(dynamodb_client, provisioned)
        pt = {"ReadCapacityUnits": 9, "WriteCapacityUnits": 11}
        answers["UpdateTable"] = call("UpdateTable", TableName=provisioned, ProvisionedThroughput=pt)
        yield answers
    finally:
        # The restore holds the backup until its copy ends: the target goes first.
        with contextlib.suppress(ClientError, TimeoutError):
            _drop(dynamodb_client, restored)
        if "CreateBackup" in answers:
            arn = answers["CreateBackup"]["BackupDetails"]["BackupArn"]
            _delete_backup_when_available(dynamodb_client, arn)
        for name in (on_demand, provisioned):
            with contextlib.suppress(ClientError, TimeoutError):
                wait_for_active(dynamodb_client, name)
                dynamodb_client.delete_table(TableName=name)


@pytest.mark.parametrize(("operation", "path"), DATE_MEMBERS)
def test_date_member_has_at_most_three_decimal_places(date_member_answers, operation, path):
    value = date_member_answers[operation]
    for name in path:
        value = value[name]
    places = -Decimal(value).normalize().as_tuple().exponent
    assert places <= 3, f"{operation} {'.'.join(path)} is {value}"


class TestListTables:
    """ListTables operation tests."""

    def test_list_tables_returns_created_table(self, create_and_cleanup_table, dynamodb_client, unique_table_name):
        create_and_cleanup_table(unique_table_name)
        # Paginate through all tables — the default page size is 100 and
        # the test database may contain more tables than that.
        collected: list[str] = []
        kwargs: dict = {}
        while True:
            result = dynamodb_client.list_tables(**kwargs)
            collected.extend(result["TableNames"])
            if "LastEvaluatedTableName" not in result:
                break
            kwargs["ExclusiveStartTableName"] = result["LastEvaluatedTableName"]
        assert unique_table_name in collected

    def test_list_tables_with_limit(self, create_and_cleanup_table, dynamodb_client):
        result = dynamodb_client.list_tables(Limit=1)
        assert len(result["TableNames"]) <= 1

    def test_list_tables_pagination(self, create_and_cleanup_table, dynamodb_client):
        # Create 3 tables, paginate with limit=1
        names = []
        for _ in range(3):
            name = f"extenddb-test-page-{uuid.uuid4().hex[:8]}"
            create_and_cleanup_table(name)
            names.append(name)

        collected = []
        kwargs: dict = {"Limit": 1}
        while True:
            result = dynamodb_client.list_tables(**kwargs)
            collected.extend(result["TableNames"])
            if "LastEvaluatedTableName" not in result:
                break
            kwargs["ExclusiveStartTableName"] = result["LastEvaluatedTableName"]

        # All 3 created tables should appear in the full listing
        for name in names:
            assert name in collected
class TestDeleteTable:
    """DeleteTable operation tests."""

    def test_delete_existing_table(self, create_and_cleanup_table, dynamodb_client, unique_table_name):
        create_and_cleanup_table(unique_table_name)
        result = dynamodb_client.delete_table(TableName=unique_table_name)
        desc = result["TableDescription"]
        assert desc["TableName"] == unique_table_name
        assert desc["TableStatus"] in ("DELETING", "ACTIVE")

    def test_delete_nonexistent_table(self, dynamodb_client):
        with pytest.raises(ClientError) as exc_info:
            dynamodb_client.delete_table(TableName="nonexistent-table-xyz-999")
        err = exc_info.value.response["Error"]
        assert err["Code"] == "ResourceNotFoundException"

    def test_delete_protected_table(self, create_and_cleanup_table, dynamodb_client, unique_table_name):
        create_and_cleanup_table(
            unique_table_name,
            DeletionProtectionEnabled=True,
        )
        wait_for_active(dynamodb_client, unique_table_name)
        with pytest.raises(ClientError) as exc_info:
            dynamodb_client.delete_table(TableName=unique_table_name)
        err = exc_info.value.response["Error"]
        assert err["Code"] == "ValidationException"
        assert "deletion protection" in err["Message"].lower() or "protected" in err["Message"].lower()

        # Cleanup: disable protection so fixture can delete
        dynamodb_client.update_table(
            TableName=unique_table_name,
            DeletionProtectionEnabled=False,
        )

    def test_delete_of_a_deleting_table_is_refused(
        self, create_and_cleanup_table, dynamodb_client, unique_table_name
    ):
        """DeleteTable of a table that is already DELETING is refused with
        ResourceInUseException, as the service refuses it (measured 2026-10-25
        and 2026-10-30, empty tables and tables of 300 items, 0 to 3 s into
        the window, and 2026-11-30; the API reference says no error is
        returned), and leaves the table as it was.

        On ExtendDB the DELETING state is written into the catalog directly: on
        PostgreSQL a reader or writer holding the table leaves it there, and on
        SQLite a control_plane_delay_seconds of 1 or more, neither of which a
        test sharing the server can arrange without affecting other tests.
        MongoDB holds a table DELETING only during a DeleteTable, or after one
        that stopped part-way. Cassandra holds one only while the restore
        reconciler removes a failed restore target. The test does not apply
        to either.
        """
        create_and_cleanup_table(unique_table_name)
        if _is_real_dynamodb():
            dynamodb_client.delete_table(TableName=unique_table_name)
            _assert_deleting_refusal(dynamodb_client, unique_table_name)
            return
        backend = _deleting_catalog_backend()
        with _catalog_connection(backend) as catalog:
            _set_status(catalog, backend, unique_table_name, "DELETING")
            try:
                before = _status_row(catalog, backend, unique_table_name)
                _assert_deleting_refusal(dynamodb_client, unique_table_name)
                described = dynamodb_client.describe_table(TableName=unique_table_name)
                assert described["Table"]["TableStatus"] == "DELETING"
                assert _status_row(catalog, backend, unique_table_name) == before, (
                    "the second DeleteTable changed the table"
                )
            finally:
                # Back to ACTIVE, so the fixture's DeleteTable removes it.
                _set_status(catalog, backend, unique_table_name, "ACTIVE")

    # Members of a table's description that the service drops at the start of
    # the DELETING window, in DeleteTable's answer and in DescribeTable
    # (measured on DynamoDB 2026-11-23, on-demand and provisioned tables with
    # and without indexes, a stream, a table class, KMS encryption and an
    # on-demand throughput cap). boto3 hides TableThroughputModeSummary, so it
    # is not named here. No shape below has a vector index, so VectorIndexes is
    # listed for completeness; the core unit test covers its removal.
    DROPPED_WHILE_DELETING = (
        "AttributeDefinitions",
        "CreationDateTime",
        "GlobalSecondaryIndexes",
        "KeySchema",
        "LocalSecondaryIndexes",
        "VectorIndexes",
        "WarmThroughput",
    )
    KEPT_WHILE_DELETING = (
        "DeletionProtectionEnabled",
        "ItemCount",
        "ProvisionedThroughput",
        "TableArn",
        "TableId",
        "TableName",
        "TableSizeBytes",
        "TableStatus",
    )

    SHAPES = {
        "on_demand_with_indexes": (
            {
                "AttributeDefinitions": [
                    {"AttributeName": "pk", "AttributeType": "S"},
                    {"AttributeName": "sk", "AttributeType": "S"},
                    {"AttributeName": "g", "AttributeType": "S"},
                ],
                "KeySchema": [
                    {"AttributeName": "pk", "KeyType": "HASH"},
                    {"AttributeName": "sk", "KeyType": "RANGE"},
                ],
                "GlobalSecondaryIndexes": [
                    {
                        "IndexName": "gsi",
                        "KeySchema": [{"AttributeName": "g", "KeyType": "HASH"}],
                        "Projection": {"ProjectionType": "ALL"},
                    }
                ],
                "LocalSecondaryIndexes": [
                    {
                        "IndexName": "lsi",
                        "KeySchema": [
                            {"AttributeName": "pk", "KeyType": "HASH"},
                            {"AttributeName": "g", "KeyType": "RANGE"},
                        ],
                        "Projection": {"ProjectionType": "KEYS_ONLY"},
                    }
                ],
            },
            ("BillingModeSummary",),
        ),
        "provisioned_with_stream_and_class": (
            {
                "BillingMode": "PROVISIONED",
                "ProvisionedThroughput": {"ReadCapacityUnits": 3, "WriteCapacityUnits": 4},
                "StreamSpecification": {
                    "StreamEnabled": True,
                    "StreamViewType": "NEW_AND_OLD_IMAGES",
                },
                "TableClass": "STANDARD_INFREQUENT_ACCESS",
            },
            ("LatestStreamArn", "LatestStreamLabel", "StreamSpecification", "TableClassSummary"),
        ),
    }

    def _assert_deleting_shape(self, desc: dict, table_name: str, extra_kept: tuple) -> None:
        assert desc["TableStatus"] == "DELETING"
        assert desc["TableName"] == table_name
        present = sorted(m for m in self.DROPPED_WHILE_DELETING if m in desc)
        assert present == [], f"a DELETING description carries {present}"
        missing = [m for m in self.KEPT_WHILE_DELETING + extra_kept if m not in desc]
        assert missing == [], f"a DELETING description lacks {missing}"
        if "BillingModeSummary" not in extra_kept:
            assert "BillingModeSummary" not in desc

    @pytest.mark.parametrize("shape", sorted(SHAPES))
    def test_delete_table_answers_a_deleting_description(
        self, shape, create_and_cleanup_table, dynamodb_client, unique_table_name
    ):
        """DeleteTable answers with the DELETING description: no key schema,
        attribute definitions, creation time, warm throughput or indexes, and
        the other members the table has."""
        kwargs, extra_kept = self.SHAPES[shape]
        create_and_cleanup_table(unique_table_name, **kwargs)
        desc = dynamodb_client.delete_table(TableName=unique_table_name)["TableDescription"]
        self._assert_deleting_shape(desc, unique_table_name, extra_kept)
        wait_for_deleted(dynamodb_client, unique_table_name)

    def test_describe_table_while_deleting_omits_the_same_members(
        self, create_and_cleanup_table, dynamodb_client, unique_table_name
    ):
        """DescribeTable of a DELETING table carries the same members as
        DeleteTable's answer.

        On ExtendDB the DELETING state is written into the catalog directly
        (see test_delete_of_a_deleting_table_is_refused), so the
        test runs on PostgreSQL and SQLite only.
        """
        kwargs, extra_kept = self.SHAPES["on_demand_with_indexes"]
        create_and_cleanup_table(unique_table_name, **kwargs)
        if _is_real_dynamodb():
            dynamodb_client.delete_table(TableName=unique_table_name)
            described = dynamodb_client.describe_table(TableName=unique_table_name)
            self._assert_deleting_shape(described["Table"], unique_table_name, extra_kept)
            wait_for_deleted(dynamodb_client, unique_table_name)
            return
        backend = _deleting_catalog_backend()
        with _catalog_connection(backend) as catalog:
            _set_status(catalog, backend, unique_table_name, "DELETING")
            try:
                described = dynamodb_client.describe_table(TableName=unique_table_name)
                self._assert_deleting_shape(described["Table"], unique_table_name, extra_kept)
            finally:
                _set_status(catalog, backend, unique_table_name, "ACTIVE")

    @pytest.mark.parametrize("protected", [False, True], ids=["plain", "protected"])
    def test_delete_of_a_creating_table_is_refused(
        self, create_and_cleanup_table, dynamodb_client, unique_table_name, protected
    ):
        """DeleteTable of a table that CreateTable is still creating is
        ResourceInUseException with the service's text, before deletion
        protection is checked, and leaves the table CREATING (measured on
        DynamoDB on 2026-11-21, twice for each row).

        On ExtendDB the CREATING state is written into the catalog with its
        transition an hour away, on PostgreSQL and SQLite, as the DELETING test
        above does. MongoDB and Cassandra are covered by
        delete_table_refuses_a_table_that_create_table_is_creating in each
        backend's tests.
        """
        real = _is_real_dynamodb()
        create_and_cleanup_table(
            unique_table_name, wait=not real, DeletionProtectionEnabled=protected
        )
        try:
            with contextlib.nullcontext() if real else _held_creating(unique_table_name):
                with pytest.raises(ClientError) as exc_info:
                    dynamodb_client.delete_table(TableName=unique_table_name)
                status = dynamodb_client.describe_table(TableName=unique_table_name)
        finally:
            if protected:
                # So the fixture's DeleteTable removes it.
                wait_for_active(dynamodb_client, unique_table_name)
                dynamodb_client.update_table(
                    TableName=unique_table_name, DeletionProtectionEnabled=False
                )
        answer = exc_info.value.response
        assert (
            answer["ResponseMetadata"]["HTTPStatusCode"],
            answer["Error"]["Code"],
            answer["Error"]["Message"],
        ) == (
            400,
            "ResourceInUseException",
            "Attempt to change a resource which is still in use: Table is being created: "
            + unique_table_name,
        ), f"protected={protected}"
        assert status["Table"]["TableStatus"] == "CREATING", f"protected={protected}"


def _deleting_catalog_backend() -> str:
    """The backend under test, or a skip unless it is one whose catalog the
    DELETING tests can write (PostgreSQL or SQLite)."""
    backend = _catalog_backend()
    if backend not in ("postgres", "sqlite"):
        pytest.skip(f"backend {backend!r}: the test writes DELETING into a PostgreSQL or SQLite catalog")
    return backend


def _catalog_backend() -> str | None:
    """The backend of the running server, from its config."""
    backend = configured_backend() or (
        "postgres" if config_value("storage.postgres", "connection_string") else None
    )
    print(f"backend under test: {backend}")
    return backend


@contextlib.contextmanager
def _held_creating(table_name: str):
    """Hold the table CREATING in the catalog, on PostgreSQL and SQLite, and
    set it back to ACTIVE afterwards if it still exists."""
    backend = _catalog_backend()
    if backend not in ("postgres", "sqlite"):
        pytest.skip(f"backend {backend!r}: the test cannot set a table CREATING")
    with _catalog_connection(backend) as catalog:
        _set_status(catalog, backend, table_name, "CREATING")
        try:
            yield
        finally:
            if _status_row(catalog, backend, table_name):
                _set_status(catalog, backend, table_name, "ACTIVE")


@contextlib.contextmanager
def _catalog_connection(backend: str):
    """A DB-API connection on the running server's catalog, from its config."""
    if backend == "postgres":
        import psycopg2

        url = config_value("storage.postgres", "connection_string")
        assert url, "no [storage.postgres] connection_string in the server's config"
        conn = psycopg2.connect(url)
        conn.autocommit = True
    else:
        import sqlite3

        path = config_value("storage.sqlite", "path")
        assert path and ":memory:" not in path, (
            f"the SQLite catalog must be a file the test can open: {path!r}"
        )
        conn = sqlite3.connect(os.path.abspath(path), timeout=30, isolation_level=None)
    try:
        yield conn
    finally:
        conn.close()


def _placeholder(backend: str) -> str:
    return "%s" if backend == "postgres" else "?"


def _set_status(conn, backend: str, table_name: str, status: str) -> None:
    """Set the table's catalog status: CREATING or DELETING with its transition
    an hour away, as CreateTable and DeleteTable schedule one, or back to
    ACTIVE with none scheduled."""
    p = _placeholder(backend)
    if status in ("CREATING", "DELETING"):
        when = (
            "NOW() + INTERVAL '1 hour'"
            if backend == "postgres"
            else "strftime('%Y-%m-%dT%H:%M:%fZ', 'now', '+1 hour')"
        )
    else:
        when = "NULL"
    cur = conn.cursor()
    cur.execute(
        f"UPDATE tables SET table_status = {p}, status_transition_at = {when} "
        f"WHERE table_name = {p}",
        (status, table_name),
    )
    assert cur.rowcount == 1, f"{table_name} has one catalog row"


def _status_row(conn, backend: str, table_name: str):
    cur = conn.cursor()
    p = _placeholder(backend)
    cur.execute(
        f"SELECT table_status, CAST(status_transition_at AS TEXT) FROM tables "
        f"WHERE table_name = {p}",
        (table_name,),
    )
    return cur.fetchall()


def _assert_deleting_refusal(client, table_name: str) -> None:
    """A DeleteTable of the DELETING table gets the service's refusal."""
    with pytest.raises(ClientError) as exc_info:
        client.delete_table(TableName=table_name)
    err = exc_info.value.response
    assert err["ResponseMetadata"]["HTTPStatusCode"] == 400
    assert err["Error"]["Code"] == "ResourceInUseException"
    assert err["Error"]["Message"] == (
        "Attempt to change a resource which is still in use: "
        f"Table is being deleted: {table_name}"
    )


# ---------------------------------------------------------------------------
# CreateTable validation additions (covers commits since 6b98234dcf)
# ---------------------------------------------------------------------------


class TestCreateTableValidation:
    """CreateTable validation edge cases from recent fixes."""

    def test_create_table_duplicate_key_schema(self, dynamodb_client):
        """CreateTable with duplicate attribute in KeySchema is rejected."""
        with pytest.raises(ClientError) as exc_info:
            dynamodb_client.create_table(
                TableName=f"extenddb-test-{__import__('uuid').uuid4().hex[:8]}",
                AttributeDefinitions=[
                    {"AttributeName": "pk", "AttributeType": "S"},
                ],
                KeySchema=[
                    {"AttributeName": "pk", "KeyType": "HASH"},
                    {"AttributeName": "pk", "KeyType": "RANGE"},
                ],
                BillingMode="PAY_PER_REQUEST",
            )
        assert exc_info.value.response["Error"]["Code"] == "ValidationException"

    def test_create_table_three_key_schema_elements(self, dynamodb_client):
        """CreateTable with >2 KeySchema elements is rejected."""
        with pytest.raises(ClientError) as exc_info:
            dynamodb_client.create_table(
                TableName=f"extenddb-test-{__import__('uuid').uuid4().hex[:8]}",
                AttributeDefinitions=[
                    {"AttributeName": "pk", "AttributeType": "S"},
                    {"AttributeName": "sk", "AttributeType": "S"},
                    {"AttributeName": "extra", "AttributeType": "S"},
                ],
                KeySchema=[
                    {"AttributeName": "pk", "KeyType": "HASH"},
                    {"AttributeName": "sk", "KeyType": "RANGE"},
                    {"AttributeName": "extra", "KeyType": "RANGE"},
                ],
                BillingMode="PAY_PER_REQUEST",
            )
        assert exc_info.value.response["Error"]["Code"] == "ValidationException"

    def test_create_table_lsi_without_range_key(self, dynamodb_client):
        """CreateTable with LSI on a hash-only table is rejected."""
        with pytest.raises(ClientError) as exc_info:
            dynamodb_client.create_table(
                TableName=f"extenddb-test-{__import__('uuid').uuid4().hex[:8]}",
                AttributeDefinitions=[
                    {"AttributeName": "pk", "AttributeType": "S"},
                    {"AttributeName": "lsi_sk", "AttributeType": "N"},
                ],
                KeySchema=[
                    {"AttributeName": "pk", "KeyType": "HASH"},
                ],
                LocalSecondaryIndexes=[
                    {
                        "IndexName": "bad-lsi",
                        "KeySchema": [
                            {"AttributeName": "pk", "KeyType": "HASH"},
                            {"AttributeName": "lsi_sk", "KeyType": "RANGE"},
                        ],
                        "Projection": {"ProjectionType": "ALL"},
                    },
                ],
                BillingMode="PAY_PER_REQUEST",
            )
        assert exc_info.value.response["Error"]["Code"] == "ValidationException"

    def test_create_table_invalid_billing_mode(self, dynamodb_client):
        """CreateTable with invalid BillingMode string is rejected."""
        with pytest.raises(ClientError) as exc_info:
            dynamodb_client.create_table(
                TableName=f"extenddb-test-{__import__('uuid').uuid4().hex[:8]}",
                AttributeDefinitions=[
                    {"AttributeName": "pk", "AttributeType": "S"},
                ],
                KeySchema=[
                    {"AttributeName": "pk", "KeyType": "HASH"},
                ],
                BillingMode="INVALID_MODE",
            )
        assert exc_info.value.response["Error"]["Code"] == "ValidationException"


# CreateTable with an empty index list.
def _keys(*pairs):
    return [{"AttributeName": name, "KeyType": kind} for name, kind in pairs]


_GSI, _LSI = "GlobalSecondaryIndexes", "LocalSecondaryIndexes"
_ALL = {"ProjectionType": "ALL"}
_BY_LABEL = [{"IndexName": "by-label", "KeySchema": _keys(("label", "HASH")), "Projection": _ALL}]
_BY_STAMP = [{"IndexName": "by-stamp", "KeySchema": _keys(("pk", "HASH"), ("stamp", "RANGE")),
              "Projection": _ALL}]
_FOUR = ["pk", "sk", "label", "stamp"]
_TWO = ["pk", "sk"]
# Each row has the string definitions, the members added to an on-demand
# table keyed on pk and sk, and the member DynamoDB names. Measured in
# us-east-1 on 14 Nov 2026. The core tests hold the order against other
# faults.
EMPTY_INDEX_LIST_ROWS = [
    (_FOUR, {_GSI: []}, _GSI),
    (_FOUR, {_LSI: []}, _LSI),
    (_FOUR, {_GSI: [], _LSI: []}, _LSI),
    (_FOUR, {_GSI: [], _LSI: _BY_STAMP}, _GSI),
    (_FOUR, {_GSI: _BY_LABEL, _LSI: []}, _LSI),
    (_TWO, {_GSI: []}, _GSI),
]


class TestCreateTableEmptyIndexList:
    """CreateTable refuses an empty index list and creates no table."""

    @pytest.mark.parametrize("defs,members,named", EMPTY_INDEX_LIST_ROWS)
    def test_create_table_refuses_an_empty_index_list(
        self, dynamodb_client_no_validation, defs, members, named
    ):
        client = dynamodb_client_no_validation
        name = f"extenddb-test-{uuid.uuid4().hex[:8]}"

        def refusal(members):
            accepted = False
            try:
                with pytest.raises(ClientError) as exc_info:
                    client.create_table(**{
                        "TableName": name,
                        "BillingMode": "PAY_PER_REQUEST",
                        "KeySchema": _keys(("pk", "HASH"), ("sk", "RANGE")),
                        "AttributeDefinitions": [{"AttributeName": d, "AttributeType": "S"} for d in defs],
                        **members,
                    })
                    accepted = True
            finally:
                # A table the server created must not outlive a failed run.
                if accepted:
                    wait_for_active(client, name)
                    client.delete_table(TableName=name)
            with pytest.raises(ClientError) as described:
                client.describe_table(TableName=name)
            assert described.value.response["Error"]["Code"] == "ResourceNotFoundException"
            err = exc_info.value.response["Error"]
            return err["Code"], err["Message"]

        message = f"One or more parameter values were invalid: List of {named} is empty"
        assert refusal(members) == ("ValidationException", message)


# ---------------------------------------------------------------------------
# ListTables sort order
# ---------------------------------------------------------------------------


class TestListTablesOrder:
    """ListTables returns tables in alphabetical order."""

    def test_list_tables_alphabetical_order(self, create_and_cleanup_table, dynamodb_client):
        """Tables are returned in alphabetical (lexicographic) order."""
        # Create tables with names that sort in a known order.
        prefix = f"extenddb-order-{uuid.uuid4().hex[:4]}"
        names = [f"{prefix}-charlie", f"{prefix}-alpha", f"{prefix}-bravo"]
        for name in names:
            create_and_cleanup_table(name)

        # Collect all tables.
        collected: list[str] = []
        kwargs: dict = {}
        while True:
            result = dynamodb_client.list_tables(**kwargs)
            collected.extend(result["TableNames"])
            if "LastEvaluatedTableName" not in result:
                break
            kwargs["ExclusiveStartTableName"] = result["LastEvaluatedTableName"]

        # Filter to just our test tables.
        our_tables = [t for t in collected if t.startswith(prefix)]
        assert our_tables == sorted(our_tables)

    def test_list_tables_pages_in_byte_order_without_skipping(
        self, create_and_cleanup_table, dynamodb_client
    ):
        """Names are ordered by UTF-8 byte value and every name lands on one page.

        `a_z` sorts before `ab` in byte order (`_` is 0x5F, `b` is 0x62) but
        after it under a locale collation such as en_US.utf8, which ignores
        punctuation at the first level. A backend whose page filter and page
        order use different collations skips `ab`. Measured against the
        service 2026-09-16: order [a_z, ab], both returned, with Limit=1.
        """
        prefix = f"extenddb-order-{uuid.uuid4().hex[:4]}"
        names = [f"{prefix}-a_z", f"{prefix}-ab"]
        for name in names:
            create_and_cleanup_table(name)

        collected: list[str] = []
        kwargs: dict = {"Limit": 1}
        while True:
            result = dynamodb_client.list_tables(**kwargs)
            collected.extend(result["TableNames"])
            if "LastEvaluatedTableName" not in result:
                break
            kwargs["ExclusiveStartTableName"] = result["LastEvaluatedTableName"]

        our_tables = [t for t in collected if t.startswith(prefix)]
        assert our_tables == names
        assert collected == sorted(collected, key=lambda s: s.encode("utf-8"))


# ---------------------------------------------------------------------------
# UpdateTable validation
# ---------------------------------------------------------------------------


class TestUpdateTable:
    """UpdateTable validation edge cases from recent fixes."""

    def test_update_table_pay_per_request_with_throughput(
        self, create_and_cleanup_table, dynamodb_client, unique_table_name
    ):
        """UpdateTable with PAY_PER_REQUEST + ProvisionedThroughput is rejected."""
        create_and_cleanup_table(unique_table_name)
        with pytest.raises(ClientError) as exc_info:
            dynamodb_client.update_table(
                TableName=unique_table_name,
                BillingMode="PAY_PER_REQUEST",
                ProvisionedThroughput={"ReadCapacityUnits": 5, "WriteCapacityUnits": 5},
            )
        assert exc_info.value.response["Error"]["Code"] == "ValidationException"

    def test_update_table_zero_throughput(
        self, create_and_cleanup_table, dynamodb_client_no_validation, unique_table_name
    ):
        """UpdateTable with throughput=0 is rejected by the service."""
        create_and_cleanup_table(
            unique_table_name,
            BillingMode="PROVISIONED",
            ProvisionedThroughput={"ReadCapacityUnits": 5, "WriteCapacityUnits": 5},
        )
        with pytest.raises(ClientError) as exc_info:
            dynamodb_client_no_validation.update_table(
                TableName=unique_table_name,
                ProvisionedThroughput={"ReadCapacityUnits": 0, "WriteCapacityUnits": 5},
            )
        assert exc_info.value.response["Error"]["Code"] == "ValidationException"
        # The message names the member, path and value, as DynamoDB does. The
        # text is backend-independent (it comes from extenddb-core), so this
        # end-to-end assertion covers every backend the suite runs against.
        assert exc_info.value.response["Error"]["Message"] == (
            "1 validation error detected: Value '0' at "
            "'provisionedThroughput.readCapacityUnits' failed to satisfy constraint: "
            "Member must have value greater than or equal to 1"
        )

    def test_update_table_remove_nonexistent_gsi(
        self, create_and_cleanup_table, dynamodb_client, unique_table_name
    ):
        """UpdateTable trying to delete a GSI that doesn't exist is rejected."""
        create_and_cleanup_table(unique_table_name)
        with pytest.raises(ClientError) as exc_info:
            dynamodb_client.update_table(
                TableName=unique_table_name,
                GlobalSecondaryIndexUpdates=[
                    {"Delete": {"IndexName": "nonexistent-gsi"}},
                ],
            )
        err = exc_info.value.response["Error"]
        assert err["Code"] == "ValidationException" or err["Code"] == "ResourceNotFoundException"

    def test_update_table_billing_mode_switch(
        self, create_and_cleanup_table, dynamodb_client, unique_table_name
    ):
        """Switch from PROVISIONED to PAY_PER_REQUEST succeeds."""
        create_and_cleanup_table(
            unique_table_name,
            BillingMode="PROVISIONED",
            ProvisionedThroughput={"ReadCapacityUnits": 5, "WriteCapacityUnits": 5},
        )
        resp = dynamodb_client.update_table(
            TableName=unique_table_name,
            BillingMode="PAY_PER_REQUEST",
        )
        # Should succeed — the table transitions billing mode.
        assert resp["TableDescription"]["TableName"] == unique_table_name



def _index(name: str, *keys, projection: dict | None = None, **extra) -> dict:
    return {"IndexName": name, "KeySchema": _keys(*keys),
            "Projection": projection or {"ProjectionType": "KEYS_ONLY"}, **extra}


def _defined(*pairs) -> list:
    return [{"AttributeName": name, "AttributeType": kind} for name, kind in pairs]


_ONE_AND_ONE = {"ReadCapacityUnits": 1, "WriteCapacityUnits": 1}
_GSI1 = _index("gsi1", ("pk", "HASH"), ("gsiSk", "RANGE"))
# Each row: the members of a table keyed on pk and sk (on demand unless the
# row sets PROVISIONED), the GSI deleted, the GSIs of the UpdateTable answer
# with their IndexStatus, and its AttributeDefinitions. The service lists the
# definitions by name, and the GSIs in its own order, which is name order for
# the index names of these rows. The rows create both in name order, so the
# lists hold on every store. Measured in us-east-1 on 18 Dec 2026, each shape
# twice.
GSI_DELETE_ROWS = {
    "the-only-gsi": (
        {"AttributeDefinitions": _defined(("gsiSk", "S"), ("pk", "S"), ("sk", "S")),
         "KeySchema": _keys(("pk", "HASH"), ("sk", "RANGE")),
         "GlobalSecondaryIndexes": [_GSI1]},
        "gsi1",
        [("gsi1", "DELETING")],
        _defined(("pk", "S"), ("sk", "S")),
    ),
    "a-gsi-beside-an-lsi": (
        {"AttributeDefinitions": _defined(("gsiSk", "S"), ("lsiSk", "N"), ("pk", "S"), ("sk", "S")),
         "KeySchema": _keys(("pk", "HASH"), ("sk", "RANGE")),
         "LocalSecondaryIndexes": [_index("lsi1", ("pk", "HASH"), ("lsiSk", "RANGE"))],
         "GlobalSecondaryIndexes": [_GSI1]},
        "gsi1",
        [("gsi1", "DELETING")],
        _defined(("lsiSk", "N"), ("pk", "S"), ("sk", "S")),
    ),
    "one-of-two-gsis": (
        {"AttributeDefinitions": _defined(("onlyB", "S"), ("pk", "S"), ("shared", "S"), ("sk", "S")),
         "KeySchema": _keys(("pk", "HASH"), ("sk", "RANGE")),
         "GlobalSecondaryIndexes": [
             _index("gsiA", ("pk", "HASH"), ("shared", "RANGE")),
             _index("gsiB", ("onlyB", "HASH"), ("shared", "RANGE"),
                  projection={"ProjectionType": "INCLUDE", "NonKeyAttributes": ["extra"]}),
         ]},
        "gsiB",
        [("gsiA", "ACTIVE"), ("gsiB", "DELETING")],
        _defined(("pk", "S"), ("shared", "S"), ("sk", "S")),
    ),
    "the-middle-of-three-gsis": (
        {"AttributeDefinitions": _defined(
            ("aSk", "S"), ("bSk", "S"), ("cSk", "S"), ("pk", "S"), ("sk", "S")),
         "KeySchema": _keys(("pk", "HASH"), ("sk", "RANGE")),
         "GlobalSecondaryIndexes": [
             _index("gsiA", ("pk", "HASH"), ("aSk", "RANGE")),
             _index("gsiB", ("pk", "HASH"), ("bSk", "RANGE"), projection={"ProjectionType": "ALL"}),
             _index("gsiC", ("pk", "HASH"), ("cSk", "RANGE")),
         ]},
        "gsiB",
        [("gsiA", "ACTIVE"), ("gsiB", "DELETING"), ("gsiC", "ACTIVE")],
        _defined(("aSk", "S"), ("cSk", "S"), ("pk", "S"), ("sk", "S")),
    ),
    "the-only-gsi-of-a-provisioned-table": (
        {"AttributeDefinitions": _defined(("gsiSk", "S"), ("pk", "S"), ("sk", "S")),
         "KeySchema": _keys(("pk", "HASH"), ("sk", "RANGE")),
         "BillingMode": "PROVISIONED", "ProvisionedThroughput": _ONE_AND_ONE,
         "GlobalSecondaryIndexes": [dict(_GSI1, ProvisionedThroughput=_ONE_AND_ONE)]},
        "gsi1",
        [("gsi1", "DELETING")],
        _defined(("pk", "S"), ("sk", "S")),
    ),
}
# The members that the entry of a deleted GSI keeps from the index, beside
# IndexStatus DELETING and a ProvisionedThroughput of the index's two units
# with NumberOfDecreasesToday 0: no KeySchema, Projection or WarmThroughput.
# Measured with the rows above.
GSI_DELETING_MEMBERS = ("IndexArn", "IndexName", "IndexSizeBytes", "ItemCount")

_ZERO_UNITS = {"NumberOfDecreasesToday": 0, "ReadCapacityUnits": 0, "WriteCapacityUnits": 0}
# Each row: the members of a table keyed on pk and sk (on demand unless the
# row sets PROVISIONED), and the ProvisionedThroughput of each of its GSIs, by
# name, in the CreateTable answer and in DescribeTable. Measured in us-east-1
# on 18 Dec 2026, each shape twice: 0 and 0 on each GSI of an on-demand table,
# also beside an OnDemandThroughput, and the request's units on a
# provisioned one.
GSI_THROUGHPUT_ROWS = {
    "one-keys-only-gsi": (
        {"AttributeDefinitions": _defined(("gsiSk", "S"), ("pk", "S"), ("sk", "S")),
         "KeySchema": _keys(("pk", "HASH"), ("sk", "RANGE")),
         "GlobalSecondaryIndexes": [_GSI1]},
        {"gsi1": _ZERO_UNITS},
    ),
    "all-and-include-gsis": (
        {"AttributeDefinitions": _defined(("g", "S"), ("h", "S"), ("pk", "S"), ("sk", "S")),
         "KeySchema": _keys(("pk", "HASH"), ("sk", "RANGE")),
         "GlobalSecondaryIndexes": [
             _index("gsiAll", ("g", "HASH"), projection={"ProjectionType": "ALL"}),
             _index("gsiInclude", ("h", "HASH"), ("sk", "RANGE"),
                    projection={"ProjectionType": "INCLUDE", "NonKeyAttributes": ["extra"]}),
         ]},
        {"gsiAll": _ZERO_UNITS, "gsiInclude": _ZERO_UNITS},
    ),
    "a-gsi-with-on-demand-throughput": (
        {"AttributeDefinitions": _defined(("gsiSk", "S"), ("pk", "S"), ("sk", "S")),
         "KeySchema": _keys(("pk", "HASH"), ("sk", "RANGE")),
         "GlobalSecondaryIndexes": [dict(
             _GSI1, OnDemandThroughput={"MaxReadRequestUnits": 5, "MaxWriteRequestUnits": 6})]},
        {"gsi1": _ZERO_UNITS},
    ),
    "a-gsi-of-a-provisioned-table": (
        {"AttributeDefinitions": _defined(("gsiSk", "S"), ("pk", "S"), ("sk", "S")),
         "KeySchema": _keys(("pk", "HASH"), ("sk", "RANGE")),
         "BillingMode": "PROVISIONED", "ProvisionedThroughput": _ONE_AND_ONE,
         "GlobalSecondaryIndexes": [dict(
             _GSI1, ProvisionedThroughput={"ReadCapacityUnits": 2, "WriteCapacityUnits": 1})]},
        {"gsi1": {**_ZERO_UNITS, "ReadCapacityUnits": 2, "WriteCapacityUnits": 1}},
    ),
}


class TestCreateTableGsiThroughput:
    """The ProvisionedThroughput of each GSI of a new table."""

    @pytest.mark.parametrize("row", sorted(GSI_THROUGHPUT_ROWS))
    def test_each_gsi_lists_its_throughput(
        self, row, create_and_cleanup_table, dynamodb_client, unique_table_name
    ):
        """The CreateTable answer and DescribeTable list ProvisionedThroughput
        on each GSI, by name: the service may list the GSIs of DescribeTable in
        another order than the request."""
        members, expected = GSI_THROUGHPUT_ROWS[row]
        created = create_and_cleanup_table(unique_table_name, **members)["TableDescription"]
        described = dynamodb_client.describe_table(TableName=unique_table_name)["Table"]
        for answer, desc in (("CreateTable", created), ("DescribeTable", described)):
            listed = {g["IndexName"]: g.get("ProvisionedThroughput") for g in desc["GlobalSecondaryIndexes"]}
            assert listed == expected, answer


class TestUpdateTableGsiDeletion:
    """UpdateTable GSI deletion: the answer, and the refusal of a missing index."""

    def test_delete_nonexistent_gsi_returns_resource_not_found(
        self, dynamodb_client, create_and_cleanup_table
    ):
        """Deleting a non-existent GSI returns ResourceNotFoundException."""
        resp = create_and_cleanup_table()
        name = resp["TableDescription"]["TableName"]
        with pytest.raises(ClientError) as exc:
            dynamodb_client.update_table(
                TableName=name,
                GlobalSecondaryIndexUpdates=[
                    {"Delete": {"IndexName": "does_not_exist"}}
                ],
            )
        err = exc.value.response["Error"]
        assert err["Code"] == "ResourceNotFoundException"
        assert "Requested resource not found" in err["Message"]

    @pytest.mark.parametrize("row", sorted(GSI_DELETE_ROWS))
    def test_the_answer_lists_the_deleted_gsi_deleting(
        self, row, create_and_cleanup_table, dynamodb_client, unique_table_name
    ):
        """The UpdateTable answer lists the deleted GSI at DELETING in its
        place, with the members of GSI_DELETING_MEMBERS and the index's two
        units in ProvisionedThroughput, and the definitions without those
        only it used. The service also answers TableStatus
        UPDATING (#1081) and lists the index DELETING in DescribeTable for a
        few seconds, which no store reproduces; the table is checked once the
        index is gone."""
        members, index, statuses, definitions = GSI_DELETE_ROWS[row]
        create_and_cleanup_table(unique_table_name, **members)
        status, before = client_post(dynamodb_client, "DescribeTable", {"TableName": unique_table_name})
        assert status == 200, before
        status, answer = client_post(dynamodb_client, "UpdateTable", {
            "TableName": unique_table_name,
            "GlobalSecondaryIndexUpdates": [{"Delete": {"IndexName": index}}],
        })
        assert status == 200, answer
        desc, listed = answer["TableDescription"], before["Table"]["GlobalSecondaryIndexes"]
        gsis = desc["GlobalSecondaryIndexes"]
        assert [(g["IndexName"], g["IndexStatus"]) for g in gsis] == statuses
        old = next(g for g in listed if g["IndexName"] == index)
        units = {u: old["ProvisionedThroughput"][u] for u in ("ReadCapacityUnits", "WriteCapacityUnits")}
        assert gsis[[n for n, _ in statuses].index(index)] == {
            **{m: old[m] for m in GSI_DELETING_MEMBERS}, "IndexStatus": "DELETING",
            "ProvisionedThroughput": {**units, "NumberOfDecreasesToday": 0}}
        assert [g for g in gsis if g["IndexName"] != index] == [
            g for g in listed if g["IndexName"] != index]
        assert desc["AttributeDefinitions"] == definitions
        assert desc.get("LocalSecondaryIndexes") == before["Table"].get("LocalSecondaryIndexes")
        wait_for_active(dynamodb_client, unique_table_name)
        after = dynamodb_client.describe_table(TableName=unique_table_name)["Table"]
        kept = [n for n, _ in statuses if n != index]
        assert [g["IndexName"] for g in after.get("GlobalSecondaryIndexes", [])] == kept
        assert ("GlobalSecondaryIndexes" in after) == bool(kept)
        assert after["AttributeDefinitions"] == definitions
