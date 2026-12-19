# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""The status a vector index or a GSI reports while it is created.

A vector index created with its table is CREATING while the table is.
Measured on Amazon DynamoDB in us-east-1 on 12 Dec 2026, on two tables created
with ``CREATE`` below. The CreateTable answer and every DescribeTable while the
table was CREATING (28 and 29 polls, 0.5 s apart) reported the index CREATING.
The first DescribeTable that reported the index ACTIVE, 16.2 s and 17.0 s after
the CreateTable call, reported the table ACTIVE too. No answer carried a
``Backfilling`` member. Right after that DescribeTable, SearchVectors answered
200 with no results, and PutItem answered 200 and wrote the item.

So a client that waits for the index to report ACTIVE sends its next request to
an ACTIVE table.

A vector index that UpdateTable adds has two CREATING phases. Measured on
Amazon DynamoDB in us-east-1 on 16 Dec 2026, on four tables, two of them
holding one item. The UpdateTable answer and each DescribeTable of the first 25
to 35 s reported the index with ``Backfilling`` false. SearchVectors answered
that the table does not have the index, and so did Query and Scan with the
index name (measured 17 Dec 2026). A PutItem, an UpdateItem that sets the
vector and a DeleteItem with ``ReturnConsumedCapacity`` INDEXES carried no
``VectorIndexes`` member (measured 16 and 17 Dec 2026), and neither did a
BatchWriteItem or a TransactWriteItems that puts a new item (measured 17 Dec
2026). After that, DescribeTable reported
``Backfilling`` true, and SearchVectors answered that it cannot search the
backfilling index. On 5 of 14 tables polled until ACTIVE, DescribeTable
reported ``Backfilling`` false again for about 1 to 2 s before ACTIVE (measured
17 Dec 2026). ExtendDB reports ``Backfilling`` true until ACTIVE.

On ExtendDB the first phase lasts ``control_plane_delay_seconds``. The module
holds it open with ``vector_allocation_phase_delay_ms``, so each reading of the
first phase is taken in it.

A GSI created with its table is CREATING while the table is, too. Measured on
Amazon DynamoDB in us-east-1 on 18 Dec 2026, on two tables of each shape of
``GSI_TABLES``, with DescribeTable every 1.5 s. The CreateTable answer and
every DescribeTable while the table was CREATING (9 to 11 a table) described
each GSI CREATING, with no ``Backfilling`` and no ``WarmThroughput``. The
first DescribeTable with the table ACTIVE, 15.2 to 18.2 s after the
CreateTable call, described each GSI ACTIVE with its ``WarmThroughput``. A
Query on the GSI right after the CreateTable answer got
``ResourceNotFoundException``. An UpdateTable with a GSI ``Create``, sent
after the Query, got ``ResourceInUseException`` (six tables, two of each
shape). An LSI has no ``IndexStatus``. On ExtendDB the
module holds the table CREATING for ``HELD_DELAY_S`` seconds.

While CreateTable creates a table, the service refuses an UpdateTable and a
second CreateTable of the name with ``ResourceInUseException`` ``Attempt to
change a resource which is still in use: Table is being created: <name>``.
Measured on Amazon DynamoDB in us-east-1 on 18 Dec 2026, on two tables with
one GSI, each request sent while DescribeTable read CREATING: an UpdateTable
that switches the table to PROVISIONED, one with a GSI ``Create``, one with
``DeletionProtectionEnabled`` false, and a CreateTable of the same name. Four
CreateTables of one new name sent at the same moment got one 200, and that
answer for each of the other three (measured on 19 Dec 2026, on two tables).
A CreateTable of the name gets that answer only in the first seconds: on
eight tables it got ``Table already exists: <name>`` from between about 1.3
and 3 s after the first CreateTable answered, the table still CREATING, and an
UpdateTable got ``Table is being created`` for the whole window (measured on
19 Dec 2026).

The vector index tests skip when the target backend does not support vector
indexes.
"""

from __future__ import annotations

import concurrent.futures
import contextlib
import threading
import time

import pytest

from conftest import _is_real_dynamodb, configured_backend
from search_vectors_wire import (
    ENDPOINT_VAR,
    get_setting,
    message,
    post_vector_table,
    put_setting,
    signed_post,
    table_name,
    wait_active,
)

CREATE = {
    "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
    "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
    "BillingMode": "PAY_PER_REQUEST",
    "VectorIndexes": [
        {
            "IndexName": "vix",
            "VectorAttribute": {"AttributeName": "embedding"},
            "Dimensions": 3,
            "DistanceFunction": "COSINE",
            "Projection": {"ProjectionType": "KEYS_ONLY"},
        }
    ],
}
ITEM = {"pk": {"S": "a"}, "embedding": {"L": [{"N": "1"}, {"N": "0"}, {"N": "0"}]}}
ADD = {"VectorIndexUpdates": [{"Create": CREATE["VectorIndexes"][0]}]}
SEARCH = {"IndexName": "vix", "SearchVector": ITEM["embedding"]["L"], "TopK": 3}
QUERY = {
    "IndexName": "vix",
    "KeyConditionExpression": "pk = :p",
    "ExpressionAttributeValues": {":p": ITEM["pk"]},
}
# The milliseconds the first phase is held open on ExtendDB. The first-phase
# readings took 1.1 to 1.2 s on a loaded host, so a stall of 3 s and a slower
# host still leave them inside the phase. The fixture checks that the phase
# has not ended after them.
HELD_MS = "8000"

# The service's answers in each phase of an index that UpdateTable adds: the
# index's status members, the status, code and message of a refused read, and
# the ConsumedCapacity of a PutItem of a new item (the entry of a BatchWriteItem
# of one is the same), and of a TransactWriteItems of one, without TableName.
NOT_FOUND = (400, "ValidationException", "The table does not have the specified index: vix")
INDEX = {
    "allocating": {"IndexStatus": "CREATING", "Backfilling": False},
    "backfilling": {"IndexStatus": "CREATING", "Backfilling": True},
}
SEARCH_ANSWER = {
    "allocating": NOT_FOUND,
    "backfilling": (400, "ValidationException", "Cannot search backfilling vector index: vix"),
}
READ_ANSWER = {"allocating": NOT_FOUND}
WRITE_ANSWER = {"allocating": {"CapacityUnits": 1.0, "Table": {"CapacityUnits": 1.0}}}
TRANSACT_UNITS = {"CapacityUnits": 2.0, "WriteCapacityUnits": 2.0}
TRANSACT_ANSWER = {"allocating": {**TRANSACT_UNITS, "Table": TRANSACT_UNITS}}
# Each row: a reading, the phase it is taken in, and the answers of its kind.
ROWS = {
    "update-table-answer": ("allocating", INDEX),
    "describe-table-allocating": ("allocating", INDEX),
    "search-vectors-allocating": ("allocating", SEARCH_ANSWER),
    "query-allocating": ("allocating", READ_ANSWER),
    "scan-allocating": ("allocating", READ_ANSWER),
    "put-item-allocating": ("allocating", WRITE_ANSWER),
    "update-item-allocating": ("allocating", WRITE_ANSWER),
    "delete-item-allocating": ("allocating", WRITE_ANSWER),
    "batch-write-item-allocating": ("allocating", WRITE_ANSWER),
    "transact-write-items-allocating": ("allocating", TRANSACT_ANSWER),
    "describe-table-backfilling": ("backfilling", INDEX),
    "search-vectors-backfilling": ("backfilling", SEARCH_ANSWER),
}


def index_follows_table(table: dict) -> None:
    """The index has no Backfilling member, and has the table's status."""
    for index in table["VectorIndexes"]:
        assert "Backfilling" not in index, table
        assert index["IndexStatus"] == table["TableStatus"], table


def index_phase(table: dict) -> dict:
    """The status members of the index ``vix`` in a table description."""
    index = next(vi for vi in table["VectorIndexes"] if vi["IndexName"] == "vix")
    return {key: index.get(key) for key in ("IndexStatus", "Backfilling")}


def described_phase(name: str) -> dict:
    resp = signed_post("DescribeTable", {"TableName": name})
    assert resp.status_code == 200, resp.text
    return index_phase(resp.json()["Table"])


def refusal(operation: str, name: str, body: dict) -> tuple:
    resp = signed_post(operation, {"TableName": name, **body})
    return resp.status_code, resp.json().get("__type", "").split("#")[-1], message(resp)


def write_capacity(name: str, operation: str, body: dict) -> dict:
    """The ConsumedCapacity of a write with INDEXES, without its TableName. The
    body of a BatchWriteItem or a TransactWriteItems names the table itself,
    and the answer holds one entry, for that table."""
    if operation not in ("BatchWriteItem", "TransactWriteItems"):
        body = {"TableName": name, **body}
    resp = signed_post(operation, {**body, "ReturnConsumedCapacity": "INDEXES"})
    assert resp.status_code == 200, resp.text
    capacity = resp.json()["ConsumedCapacity"]
    if isinstance(capacity, list):
        assert len(capacity) == 1, resp.text
        capacity = capacity[0]
    assert capacity.pop("TableName") == name, resp.text
    return capacity


def drop(dynamodb_client, name: str) -> None:
    """Delete the table ``name`` through the SDK client once it is ACTIVE, if it exists."""
    if signed_post("DescribeTable", {"TableName": name}).status_code == 200:
        wait_active(name)
        try:
            dynamodb_client.delete_table(TableName=name)
        except dynamodb_client.exceptions.ResourceNotFoundException:
            pass


@pytest.fixture()
def names(dynamodb_client):
    """The names of the tables a test creates. Each table is deleted afterwards."""
    made: list = []
    yield made
    for table in made:
        drop(dynamodb_client, table)


@pytest.fixture()
def name(names):
    """A fresh table name. The table is deleted afterwards through the SDK client."""
    names.append(table_name())
    return names[-1]


@pytest.fixture(scope="module")
def readings(dynamodb_client):
    """Add the index to a table holding ITEM, and take the reading of each row
    of ROWS once, with the seconds since the UpdateTable was sent."""
    table = table_name()
    base = {key: value for key, value in CREATE.items() if key != "VectorIndexes"}
    created = signed_post("CreateTable", {"TableName": table, **base})
    assert created.status_code == 200, created.text
    try:
        wait_active(table)
        put = signed_post("PutItem", {"TableName": table, "Item": ITEM})
        assert put.status_code == 200, put.text
        # The build reads the setting when the UpdateTable starts it.
        if ENDPOINT_VAR:
            put_setting("vector_allocation_phase_delay_ms", HELD_MS)
        try:
            start = time.monotonic()
            answer = post_vector_table(table, ADD, "UpdateTable").json()["TableDescription"]
        finally:
            if ENDPOINT_VAR:
                put_setting("vector_allocation_phase_delay_ms", "0")
        taken = {}

        def take(row: str, reading) -> None:
            taken[row] = (time.monotonic() - start, reading)

        take("update-table-answer", index_phase(answer))
        take("describe-table-allocating", described_phase(table))
        take("search-vectors-allocating", refusal("SearchVectors", table, SEARCH))
        take("query-allocating", refusal("Query", table, QUERY))
        take("scan-allocating", refusal("Scan", table, {"IndexName": "vix"}))
        written = {**ITEM, "pk": {"S": "w-1"}}
        take("put-item-allocating", write_capacity(table, "PutItem", {"Item": written}))
        new_vector = {"L": [{"N": "0"}, {"N": "1"}, {"N": "0"}]}
        set_vector = {
            "Key": {"pk": ITEM["pk"]},
            "UpdateExpression": "SET embedding = :v",
            "ExpressionAttributeValues": {":v": new_vector},
        }
        take("update-item-allocating", write_capacity(table, "UpdateItem", set_vector))
        removed = {"Key": {"pk": written["pk"]}}
        take("delete-item-allocating", write_capacity(table, "DeleteItem", removed))
        batched = {**ITEM, "pk": {"S": "w-2"}}
        batch = {"RequestItems": {table: [{"PutRequest": {"Item": batched}}]}}
        take("batch-write-item-allocating", write_capacity(table, "BatchWriteItem", batch))
        put_in_transaction = {"Put": {"TableName": table, "Item": {**ITEM, "pk": {"S": "w-3"}}}}
        transact = {"TransactItems": [put_in_transaction]}
        take("transact-write-items-allocating", write_capacity(table, "TransactWriteItems", transact))
        # Each reading of the first phase was taken in it.
        assert described_phase(table) == INDEX["allocating"], "the first phase ended"

        # The second phase, between two DescribeTables that report it, so the
        # requests between them are answered in it.
        deadline = time.monotonic() + (30.0 if ENDPOINT_VAR else 120.0)
        while (before := described_phase(table)) != INDEX["backfilling"]:
            assert before == INDEX["allocating"], f"no second phase was read: {before}"
            assert time.monotonic() < deadline, f"the index did not report Backfilling: {before}"
            time.sleep(0.05 if ENDPOINT_VAR else 5.0)
        searched = refusal("SearchVectors", table, SEARCH)
        after = described_phase(table)
        assert after == before, f"the second phase ended during the search: {after}"
        take("describe-table-backfilling", before)
        take("search-vectors-backfilling", searched)
        yield taken
    finally:
        # ExtendDB refuses DeleteTable while the index is CREATING, and DynamoDB
        # while it reports Backfilling true. wait_active gives up after 180 s
        # on ExtendDB and 1800 s on the service.
        drop(dynamodb_client, table)


def test_the_first_requests_after_the_index_reports_active_are_served(name):
    index_follows_table(post_vector_table(name, CREATE).json()["TableDescription"])
    wait_active(name, index_follows_table)

    search = signed_post(
        "SearchVectors",
        {"TableName": name, "IndexName": "vix", "SearchVector": ITEM["embedding"]["L"], "TopK": 1},
    )
    assert (search.status_code, search.json()) == (200, {"SearchResults": []}), search.text
    put = signed_post("PutItem", {"TableName": name, "Item": ITEM})
    assert (put.status_code, put.json()) == (200, {}), put.text
    get = signed_post(
        "GetItem", {"TableName": name, "Key": {"pk": ITEM["pk"]}, "ConsistentRead": True}
    )
    assert (get.status_code, get.json()) == (200, {"Item": ITEM}), get.text


@pytest.mark.parametrize("row", ROWS)
def test_each_phase_of_an_index_that_update_table_adds(readings, row):
    phase, answers = ROWS[row]
    elapsed, answer = readings[row]
    assert answer == answers[phase], (row, round(elapsed, 3), answer)


def _s(name: str) -> dict:
    return {"AttributeName": name, "AttributeType": "S"}


def _k(name: str, kind: str = "HASH") -> dict:
    return {"AttributeName": name, "KeyType": kind}


# The tables of the GSI rows, each created with its indexes.
GSI_TABLES = {
    "one-keys-only-gsi-on-demand": {
        "AttributeDefinitions": [_s("pk"), _s("g")],
        "KeySchema": [_k("pk")],
        "BillingMode": "PAY_PER_REQUEST",
        "GlobalSecondaryIndexes": [
            {"IndexName": "by-g", "KeySchema": [_k("g")], "Projection": {"ProjectionType": "KEYS_ONLY"}}
        ],
    },
    "all-and-include-gsis-provisioned": {
        "AttributeDefinitions": [_s("pk"), _s("g"), {"AttributeName": "h", "AttributeType": "N"}],
        "KeySchema": [_k("pk")],
        "BillingMode": "PROVISIONED",
        "ProvisionedThroughput": {"ReadCapacityUnits": 1, "WriteCapacityUnits": 1},
        "GlobalSecondaryIndexes": [
            {
                "IndexName": "by-g",
                "KeySchema": [_k("g")],
                "Projection": {"ProjectionType": "ALL"},
                "ProvisionedThroughput": {"ReadCapacityUnits": 1, "WriteCapacityUnits": 1},
            },
            {
                "IndexName": "by-h",
                "KeySchema": [_k("h"), _k("pk", "RANGE")],
                "Projection": {"ProjectionType": "INCLUDE", "NonKeyAttributes": ["a"]},
                "ProvisionedThroughput": {"ReadCapacityUnits": 2, "WriteCapacityUnits": 1},
            },
        ],
    },
    "gsi-beside-lsi-on-demand": {
        "AttributeDefinitions": [_s("pk"), _s("sk"), _s("g"), _s("l")],
        "KeySchema": [_k("pk"), _k("sk", "RANGE")],
        "BillingMode": "PAY_PER_REQUEST",
        "GlobalSecondaryIndexes": [
            {"IndexName": "by-g", "KeySchema": [_k("g")], "Projection": {"ProjectionType": "KEYS_ONLY"}}
        ],
        "LocalSecondaryIndexes": [
            {
                "IndexName": "by-l",
                "KeySchema": [_k("pk"), _k("l", "RANGE")],
                "Projection": {"ProjectionType": "KEYS_ONLY"},
            }
        ],
    },
}
GSI_QUERY = {
    "IndexName": "by-g",
    "KeyConditionExpression": "g = :g",
    "ExpressionAttributeValues": {":g": {"S": "x"}},
}
# The WarmThroughput of an ACTIVE GSI of an on-demand table.
ON_DEMAND_WARM = {"ReadUnitsPerSecond": 12000, "WriteUnitsPerSecond": 4000}
# The CREATING window on ExtendDB, in seconds. After a CreateTable, Cassandra's
# control-plane worker polls for 5 s plus the delay it reads then, which can be
# the value ``creating_held`` wrote back, so a longer window can last until the
# worker's next sweep, 60 s later.
HELD_DELAY_S = "5"
# The control_plane_delay_seconds an ExtendDB server uses when the setting was
# never written. The settings API has no delete, so ``creating_held`` writes
# this value back when it found the setting absent.
SERVER_DEFAULT_DELAY_S = "0.25"
GSI_MARKS = [
    pytest.mark.xfail(
        configured_backend() == "mongodb",
        strict=True,
        reason="MongoDB reports a GSI created with its table ACTIVE while the table is CREATING (#2471)",
    ),
]


def described_gsi(gsi: dict, table_arn: str, status: str) -> dict:
    """The service's description of the requested ``gsi`` at ``status``."""
    units = gsi.get("ProvisionedThroughput")
    described = {
        "IndexName": gsi["IndexName"],
        "KeySchema": gsi["KeySchema"],
        "Projection": gsi["Projection"],
        "IndexStatus": status,
        "ProvisionedThroughput": {
            "NumberOfDecreasesToday": 0,
            **(units or {"ReadCapacityUnits": 0, "WriteCapacityUnits": 0}),
        },
        "IndexSizeBytes": 0,
        "ItemCount": 0,
        "IndexArn": f"{table_arn}/index/{gsi['IndexName']}",
    }
    if status == "ACTIVE":
        warm = (
            {"ReadUnitsPerSecond": units["ReadCapacityUnits"], "WriteUnitsPerSecond": units["WriteCapacityUnits"]}
            if units
            else ON_DEMAND_WARM
        )
        described["WarmThroughput"] = {**warm, "Status": "ACTIVE"}
    return described


def described_indexes(body: dict, table_arn: str, status: str) -> dict:
    """The service's descriptions of the indexes of ``body``, the GSIs at ``status``."""
    lsis = {
        lsi["IndexName"]: {
            **lsi,
            "IndexSizeBytes": 0,
            "ItemCount": 0,
            "IndexArn": f"{table_arn}/index/{lsi['IndexName']}",
        }
        for lsi in body.get("LocalSecondaryIndexes", [])
    }
    gsis = {g["IndexName"]: described_gsi(g, table_arn, status) for g in body["GlobalSecondaryIndexes"]}
    return {"GSIs": gsis, "LSIs": lsis}


def indexes(table: dict) -> dict:
    """The GSIs and LSIs of a table description, by name."""
    return {
        "GSIs": {g["IndexName"]: g for g in table.get("GlobalSecondaryIndexes", [])},
        "LSIs": {i["IndexName"]: i for i in table.get("LocalSecondaryIndexes", [])},
    }


def being_created(name: str) -> tuple:
    """The service's refusal of a change to the table ``name`` while
    CreateTable creates it."""
    return (
        400,
        "ResourceInUseException",
        f"Attempt to change a resource which is still in use: Table is being created: {name}",
    )


def already_exists(name: str) -> tuple:
    """The service's refusal of a CreateTable of the name ``name``, which a
    table holds."""
    return (400, "ResourceInUseException", f"Table already exists: {name}")


@contextlib.contextmanager
def creating_held(delay: str = HELD_DELAY_S):
    """On ExtendDB, a CreateTable sent in the block leaves its table CREATING
    for ``delay`` seconds. The server reads the setting when it creates the
    table, so the block sets it back at its end: to the value it read, or to
    ``SERVER_DEFAULT_DELAY_S`` when the setting was never written."""
    if not ENDPOINT_VAR:
        yield
        return
    key = "control_plane_delay_seconds"
    before = get_setting(key)
    put_setting(key, delay)
    try:
        yield
    finally:
        put_setting(key, SERVER_DEFAULT_DELAY_S if before is None else before)


def held_creating(made: list, attempt) -> tuple:
    """Run ``attempt(name)`` on a fresh name, which ``made`` gets: it creates
    the table inside ``creating_held`` and sends its requests. Returns the
    name, what ``attempt`` returned, and the first DescribeTable after it,
    which read the table CREATING, so the requests were answered while the
    table was CREATING. Cassandra starts the window before CreateTable creates
    the tables, so a slow CreateTable can use it up: when that DescribeTable
    reads the table in another status (ACTIVE, or UPDATING after an UpdateTable
    that the table took once ACTIVE), the attempt runs once more on a fresh
    name."""
    for _ in range(2):
        made.append(table_name())
        answers = attempt(made[-1])
        described = signed_post("DescribeTable", {"TableName": made[-1]})
        assert described.status_code == 200, described.text
        table = described.json()["Table"]
        if table["TableStatus"] == "CREATING":
            return made[-1], answers, table
    raise AssertionError(f"the first DescribeTable after the requests read the table {table['TableStatus']} twice")


@pytest.mark.parametrize("shape", [pytest.param(shape, marks=GSI_MARKS) for shape in GSI_TABLES])
def test_a_gsi_created_with_its_table_has_the_status_of_the_table(names, shape):
    body = GSI_TABLES[shape]
    # A Query on the GSI and a GSI Create while the table is CREATING.
    added = {**body["GlobalSecondaryIndexes"][0], "IndexName": "by-u", "KeySchema": [_k("u")]}
    update = {
        "AttributeDefinitions": [*body["AttributeDefinitions"], _s("u")],
        "GlobalSecondaryIndexUpdates": [{"Create": added}],
    }

    def attempt(name: str) -> tuple:
        with creating_held():
            created = signed_post("CreateTable", {"TableName": name, **body})
        assert created.status_code == 200, created.text
        table = created.json()["TableDescription"]
        creating = described_indexes(body, table["TableArn"], "CREATING")
        assert (table["TableStatus"], indexes(table)) == ("CREATING", creating), table
        return creating, refusal("Query", name, GSI_QUERY), refusal("UpdateTable", name, update)

    name, (creating, query, updated), table = held_creating(names, attempt)
    assert query == (400, "ResourceNotFoundException", "Requested resource not found")
    assert updated == being_created(name)

    # Every DescribeTable while the table is CREATING, then the first one with
    # the table ACTIVE.
    deadline = time.monotonic() + (60.0 if ENDPOINT_VAR else 300.0)
    while table["TableStatus"] == "CREATING":
        assert indexes(table) == creating, table
        assert time.monotonic() < deadline, "the table stayed CREATING"
        time.sleep(0.05 if ENDPOINT_VAR else 1.0)
        described = signed_post("DescribeTable", {"TableName": name})
        assert described.status_code == 200, described.text
        table = described.json()["Table"]
    active = described_indexes(body, table["TableArn"], "ACTIVE")
    assert (table["TableStatus"], indexes(table)) == ("ACTIVE", active), table


# The table of the rows below. Each row: the seconds after the CreateTable
# answer at which it sends its request while the table is CREATING, the
# request, and the answer it gets. The GSI Create is a step of the test above.
CREATING_TABLE = GSI_TABLES["one-keys-only-gsi-on-demand"]
WHILE_CREATING = {
    "update-table-billing-mode": (
        0,
        "UpdateTable",
        {"BillingMode": "PROVISIONED", "ProvisionedThroughput": {"ReadCapacityUnits": 1, "WriteCapacityUnits": 1}},
        being_created,
    ),
    "update-table-deletion-protection": (0, "UpdateTable", {"DeletionProtectionEnabled": False}, being_created),
    "create-table-same-name": (0, "CreateTable", CREATING_TABLE, being_created),
    "create-table-same-name-3.5-s-later": (3.5, "CreateTable", CREATING_TABLE, already_exists),
}
# The CREATING window of these rows on ExtendDB, in seconds. The last row and
# the DescribeTable after it come 3.5 s after the CreateTable answer, and
# Cassandra sets the window's end before CreateTable creates the tables, which
# took up to 3.3 s on a loaded host. The block of ``creating_held`` is still
# open when Cassandra's worker reads the delay after the CreateTable, so the
# worker reads this one.
WHILE_CREATING_DELAY_S = "10"


@pytest.fixture(scope="module")
def while_creating(dynamodb_client):
    """Create a table and send the request of each row of WHILE_CREATING while
    the table is CREATING. Returns the table name and the answer of each row.
    The rows at 0 s go out when the CreateTable answers, or 1 s after it was
    sent when it has not answered by then: Cassandra's CreateTable can take
    2 s, and the bound of ``Table is being created`` counts from the table's
    CreationDateTime."""

    def attempt(name: str) -> dict:
        with creating_held(WHILE_CREATING_DELAY_S), concurrent.futures.ThreadPoolExecutor(1) as pool:
            sent = pool.submit(signed_post, "CreateTable", {"TableName": name, **CREATING_TABLE})
            concurrent.futures.wait([sent], timeout=1.0)
            answers = {row: refusal(op, name, body) for row, (at, op, body, _) in WHILE_CREATING.items() if not at}
            assert sent.result().status_code == 200, sent.result().text
            answered = time.monotonic()
            for row, (at, op, body, _) in WHILE_CREATING.items():
                if at:
                    time.sleep(max(0.0, answered + at - time.monotonic()))
                    answers[row] = refusal(op, name, body)
        return answers

    made: list = []
    try:
        name, answers, _ = held_creating(made, attempt)
        yield name, answers
    finally:
        for table in made:
            drop(dynamodb_client, table)


@pytest.mark.parametrize("row", WHILE_CREATING)
def test_a_table_that_create_table_is_creating_refuses_changes(while_creating, row):
    name, answers = while_creating
    assert answers[row] == WHILE_CREATING[row][3](name), row


# DynamoDB answered the other three with this refusal in 2 samples (19 Dec
# 2026, 00:31 UTC) and with ThrottlingException "The rate of control plane
# requests made by this account is too high" in 6 samples (01:14 to 01:56
# UTC), so the row runs on ExtendDB only.
@pytest.mark.skipif(_is_real_dynamodb(), reason="the service may throttle the other three")
def test_create_tables_of_one_name_sent_at_once(names):
    """Four CreateTables of one new name sent at the same moment: one creates
    the table, and each of the other three gets the refusal of a table that
    CreateTable is creating."""

    def attempt(name: str) -> list:
        barrier = threading.Barrier(4, timeout=30)

        def create(_) -> tuple:
            barrier.wait()
            return refusal("CreateTable", name, CREATING_TABLE)

        with creating_held(), concurrent.futures.ThreadPoolExecutor(4) as pool:
            return sorted(pool.map(create, range(4)))

    name, answers, _ = held_creating(names, attempt)
    assert answers == [(200, "", ""), *[being_created(name)] * 3]
