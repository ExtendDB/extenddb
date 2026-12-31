# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0
"""Writes that give up on the create race, end to end on PostgreSQL.

Amazon DynamoDB has no create race that a client can produce, so these rows
come from its API reference: each put and delete of a BatchWriteItem is atomic
and the batch as a whole is not, and requests that fail on an internal
processing failure come back in ``UnprocessedItems``. ``ServiceUnavailable``
(HTTP 503) is an error the SDKs retry.

A BEFORE INSERT trigger on the table's data table drops every insert of a key
that holds ``lose``, so each insert of that key affects no row while the
re-read finds no row either: the shape of a winner that is created and deleted
again before each re-read. The write gives up after its fifth insert. The
table has a GSI, so an unconditional put takes the insert path the trigger can
make lose; without one it upserts, which the trigger turns into a silent
no-op. ``ConsumedCapacity`` is not compared.

Needs ``EXTENDDB_TEST_PG_ADMIN_CONNECTION_STRING`` (a base URL with no database
component) and the catalog database name (``EXTENDDB_TEST_PG_CATALOG_DB``,
default ``extenddb_catalog``). Against the service, without the connection
string, or on a backend other than PostgreSQL (``EXTENDDB_TEST_BACKEND``) the
tests skip; the storage-level tests in each backend crate carry the rows
there.
"""

from __future__ import annotations

import os

import pytest
from botocore.exceptions import ClientError
from helpers import unique_name, wait_for_active

PG_ADMIN = os.environ.get("EXTENDDB_TEST_PG_ADMIN_CONNECTION_STRING", "").rstrip("/")
CATALOG_DB = os.environ.get("EXTENDDB_TEST_PG_CATALOG_DB", "extenddb_catalog")
BACKEND = os.environ.get("EXTENDDB_TEST_BACKEND", "").strip()


def _data_db() -> str:
    import psycopg2

    with (
        psycopg2.connect(f"{PG_ADMIN}/{CATALOG_DB}") as catalog,
        catalog.cursor() as cur,
    ):
        cur.execute("SELECT value FROM settings WHERE key = 'data_database_name'")
        row = cur.fetchone()
    return row[0] if row else CATALOG_DB


@pytest.fixture
def losing_table(dynamodb_client, is_extenddb):
    """A table with a GSI whose inserts of a key that holds ``lose`` always lose."""
    if not is_extenddb:
        pytest.skip("the service has no create race a client can produce")
    if BACKEND and BACKEND != "postgres":
        pytest.skip(
            f"the race is forced through PostgreSQL only (EXTENDDB_TEST_BACKEND={BACKEND})"
        )
    if not PG_ADMIN:
        pytest.skip(
            "EXTENDDB_TEST_PG_ADMIN_CONNECTION_STRING is not set; cannot force the race"
        )
    import psycopg2

    name = unique_name("race")
    dynamodb_client.create_table(
        TableName=name,
        AttributeDefinitions=[
            {"AttributeName": "pk", "AttributeType": "S"},
            {"AttributeName": "g", "AttributeType": "S"},
        ],
        KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}],
        GlobalSecondaryIndexes=[
            {
                "IndexName": "gix",
                "KeySchema": [{"AttributeName": "g", "KeyType": "HASH"}],
                "Projection": {"ProjectionType": "ALL"},
            }
        ],
        BillingMode="PAY_PER_REQUEST",
    )
    conn = None
    function = None
    try:
        wait_for_active(dynamodb_client, name)
        table_id = dynamodb_client.describe_table(TableName=name)["Table"]["TableId"]
        conn = psycopg2.connect(f"{PG_ADMIN}/{_data_db()}")
        conn.autocommit = True
        function = f"lose_{table_id.replace('-', '_')}"
        with conn.cursor() as cur:
            cur.execute(
                f"CREATE FUNCTION {function}() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN "
                "IF position('lose' in NEW.pk) > 0 THEN RETURN NULL; END IF; RETURN NEW; END $$; "
                f'CREATE TRIGGER {function} BEFORE INSERT ON "_ddb_{table_id}" '
                f"FOR EACH ROW EXECUTE FUNCTION {function}()"
            )
        yield name
    finally:
        dynamodb_client.delete_table(TableName=name)
        if conn is not None:
            with conn.cursor() as cur:
                cur.execute(f"DROP FUNCTION IF EXISTS {function}() CASCADE")
            conn.close()


def _code(exc: ClientError) -> tuple[int, str]:
    return exc.response["ResponseMetadata"]["HTTPStatusCode"], exc.response["Error"][
        "Code"
    ]


def test_batch_leaves_the_lost_put_unprocessed_and_applies_the_other(
    dynamodb_client, losing_table
):
    put_a = {"PutRequest": {"Item": {"pk": {"S": "a"}}}}
    put_x = {"PutRequest": {"Item": {"pk": {"S": "lose-x"}}}}
    resp = dynamodb_client.batch_write_item(RequestItems={losing_table: [put_a, put_x]})
    assert resp["UnprocessedItems"] == {losing_table: [put_x]}
    item = dynamodb_client.get_item(
        TableName=losing_table, Key={"pk": {"S": "a"}}, ConsistentRead=True
    )
    assert item.get("Item") == {"pk": {"S": "a"}}


def test_batch_of_only_the_lost_put_answers_503(dynamodb_client, losing_table):
    with pytest.raises(ClientError) as exc:
        dynamodb_client.batch_write_item(
            RequestItems={
                losing_table: [{"PutRequest": {"Item": {"pk": {"S": "lose-x"}}}}]
            }
        )
    assert _code(exc.value) == (503, "ServiceUnavailable")


def test_put_item_answers_503(dynamodb_client, losing_table):
    with pytest.raises(ClientError) as exc:
        dynamodb_client.put_item(TableName=losing_table, Item={"pk": {"S": "lose-x"}})
    assert _code(exc.value) == (503, "ServiceUnavailable")


def test_update_item_answers_503(dynamodb_client, losing_table):
    with pytest.raises(ClientError) as exc:
        dynamodb_client.update_item(
            TableName=losing_table,
            Key={"pk": {"S": "lose-x"}},
            UpdateExpression="SET v = :v",
            ExpressionAttributeValues={":v": {"S": "new"}},
        )
    assert _code(exc.value) == (503, "ServiceUnavailable")


def test_execute_statement_insert_answers_503(dynamodb_client, losing_table):
    with pytest.raises(ClientError) as exc:
        dynamodb_client.execute_statement(
            Statement=f"INSERT INTO \"{losing_table}\" VALUE {{'pk': 'lose-x'}}"
        )
    assert _code(exc.value) == (503, "ServiceUnavailable")


def test_batch_execute_statement_gives_the_lost_insert_a_conflict_entry(
    dynamodb_client, losing_table
):
    resp = dynamodb_client.batch_execute_statement(
        Statements=[
            {"Statement": f"INSERT INTO \"{losing_table}\" VALUE {{'pk': 'lose-x'}}"},
            {"Statement": f"INSERT INTO \"{losing_table}\" VALUE {{'pk': 'b'}}"},
        ]
    )
    first, second = resp["Responses"]
    assert first["Error"]["Code"] == "TransactionConflict"
    assert first["Error"]["Message"] == "Transaction is ongoing for the item"
    assert "Error" not in second
    item = dynamodb_client.get_item(
        TableName=losing_table, Key={"pk": {"S": "b"}}, ConsistentRead=True
    )
    assert item.get("Item") == {"pk": {"S": "b"}}
