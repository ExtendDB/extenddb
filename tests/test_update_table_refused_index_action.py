# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""An UpdateTable that the service refuses for one of its index actions
changes nothing: the table changes sent beside the index action do not apply,
and neither does another index action of the same request.

Measured in us-east-1 on 2026-12-12 on a PAY_PER_REQUEST table keyed on pk,
with the GSIs GsiOne and GsiTwo on gsiPk and gsiSk: each request twice, the
same answer both times, and DescribeTable unchanged after each. The rows added
on 2026-12-13 were measured the same way, the pay-per-request row on a
PROVISIONED table of the same shape with 5 and 5 on the table and each GSI.
The rows of a Create of GsiOne added on 2026-12-18 were measured the same
way, the row with index throughput on the PROVISIONED table. The rows of a
Create whose key attribute the table defines with another type were measured
twice per request on 2026-12-20, on a table with a GSI on one key, and on
2027-01-01, on a table with a GSI on a partition key and a sort key: the
service answers the redefinition ahead of the taken name, and for a new name.
The row of a Create on the sort key of an LSI that a GSI holds as its
partition key was measured twice on 2027-01-02, on a PAY_PER_REQUEST table
keyed on pk and sk with two LSIs and four GSIs: the text has the key type of
the GSI. That row goes to a third table, keyed on pk and sk, with one LSI
and one GSI on that attribute. The last row runs on ExtendDB only.
"""

from __future__ import annotations

import pytest
from botocore.exceptions import ClientError
from conftest import _is_real_dynamodb, scoped_table, wait_for_active

GSI_KEYS = [
    {"AttributeName": "gsiPk", "KeyType": "HASH"},
    {"AttributeName": "gsiSk", "KeyType": "RANGE"},
]
GSI_DEFINITIONS = [
    {"AttributeName": name, "AttributeType": "S"} for name in ("pk", "gsiPk", "gsiSk")
]
FIVE_AND_FIVE = {"ReadCapacityUnits": 5, "WriteCapacityUnits": 5}
# The third table: keyed on pk and sk, with the LSI LsiOne on pk and lsiSk
# and the GSI GsiOnLsiSk on lsiSk, every attribute S.
LSI_SK_HASH = [{"AttributeName": "lsiSk", "KeyType": "HASH"}]
KEYS_ONLY = {"ProjectionType": "KEYS_ONLY"}
TABLE_WITH_AN_LSI = {
    "attribute_definitions": [
        {"AttributeName": name, "AttributeType": "S"} for name in ("pk", "sk", "lsiSk")
    ],
    "key_schema": [
        {"AttributeName": "pk", "KeyType": "HASH"},
        {"AttributeName": "sk", "KeyType": "RANGE"},
    ],
    "LocalSecondaryIndexes": [
        {
            "IndexName": "LsiOne",
            "KeySchema": [
                {"AttributeName": "pk", "KeyType": "HASH"},
                {"AttributeName": "lsiSk", "KeyType": "RANGE"},
            ],
            "Projection": KEYS_ONLY,
        }
    ],
    "GlobalSecondaryIndexes": [
        {"IndexName": "GsiOnLsiSk", "KeySchema": LSI_SK_HASH, "Projection": KEYS_ONLY}
    ],
}


def _create(name: str, **extra) -> dict:
    return {
        "Create": {
            "IndexName": name,
            "KeySchema": GSI_KEYS,
            "Projection": {"ProjectionType": "ALL"},
            **extra,
        }
    }


def _defined_as(name: str, attribute_type: str) -> list:
    """GSI_DEFINITIONS with `name` defined as `attribute_type`."""
    return [
        dict(d, AttributeType=attribute_type) if d["AttributeName"] == name else d
        for d in GSI_DEFINITIONS
    ]


def _redefined(old: str, new: str) -> str:
    """The service's text for a key attribute defined as `old` and created as
    `new` (name:type:key type), with its braces doubled for the format() of
    test_the_answer_is_the_services."""
    text = (
        "One or more parameter values were invalid: Attributes cannot be redefined. Please "
        "check that your attribute has the same type as previously defined. Existing schema: "
        f"Schema:[SchemaElement: key{{{old}}}] New schema: Schema:[SchemaElement: key{{{new}}}]"
    )
    return text.replace("{", "{{").replace("}", "}}")


DELETE_MISSING_INDEX = {"Delete": {"IndexName": "GsiMissing"}}
MISSING_INDEX = "Requested resource not found: Index GsiMissing for table {table}"
ONE_INDEX_ACTION = (
    "Subscriber limit exceeded: Only 1 online index can be created or deleted "
    "simultaneously per table"
)
ONE_INDEX_ACTION_OTHERWISE = "#1742: ExtendDB answers the refused action, not the limit"
INDEX_EXISTS = "Attempting to create an index which already exists"
ONLY_OPERATION_OTHERWISE = (
    "#2119: ExtendDB answers the missing index, not the only-operation sentence"
)

# Each row: the members, the service's code and message ({table} is the
# table's name), and what ExtendDB answers when it refuses with another text.
# Each row sets its own values (an unused definition, an on-demand limit, a
# new index name), so a value one row left in the table cannot hide the next
# row's.
REFUSED_INDEX_ACTIONS = {
    "on-demand-throughput": (
        {
            "OnDemandThroughput": {"MaxReadRequestUnits": 200, "MaxWriteRequestUnits": 200},
            "GlobalSecondaryIndexUpdates": [DELETE_MISSING_INDEX],
        },
        "ResourceNotFoundException",
        MISSING_INDEX,
        None,
    ),
    "attribute-definitions": (
        {
            "AttributeDefinitions": GSI_DEFINITIONS
            + [{"AttributeName": "unusedOne", "AttributeType": "S"}],
            "GlobalSecondaryIndexUpdates": [DELETE_MISSING_INDEX],
        },
        "ResourceNotFoundException",
        MISSING_INDEX,
        None,
    ),
    "attribute-definitions-with-a-create": (
        {
            "AttributeDefinitions": GSI_DEFINITIONS
            + [{"AttributeName": "unusedTwo", "AttributeType": "S"}],
            "GlobalSecondaryIndexUpdates": [_create("GsiOne")],
        },
        "ValidationException",
        INDEX_EXISTS,
        None,
    ),
    "create-of-an-existing-index": (
        {
            "AttributeDefinitions": GSI_DEFINITIONS,
            "GlobalSecondaryIndexUpdates": [_create("GsiOne")],
        },
        "ValidationException",
        INDEX_EXISTS,
        None,
    ),
    "create-of-an-existing-index-with-throughput": (
        {
            "AttributeDefinitions": GSI_DEFINITIONS,
            "GlobalSecondaryIndexUpdates": [
                _create("GsiOne", ProvisionedThroughput=FIVE_AND_FIVE)
            ],
        },
        "ValidationException",
        INDEX_EXISTS,
        None,
    ),
    "create-of-an-existing-index-redefining-its-partition-key": (
        {
            "AttributeDefinitions": _defined_as("gsiPk", "N"),
            "GlobalSecondaryIndexUpdates": [_create("GsiOne")],
        },
        "ValidationException",
        _redefined("gsiPk:S:HASH", "gsiPk:N:HASH"),
        None,
    ),
    "create-of-an-existing-index-redefining-its-sort-key": (
        {
            "AttributeDefinitions": _defined_as("gsiSk", "N"),
            "GlobalSecondaryIndexUpdates": [_create("GsiOne")],
        },
        "ValidationException",
        _redefined("gsiSk:S:RANGE", "gsiSk:N:RANGE"),
        None,
    ),
    "create-of-a-new-index-redefining-a-key": (
        {
            "AttributeDefinitions": _defined_as("gsiPk", "N"),
            "GlobalSecondaryIndexUpdates": [
                _create("GsiNewFour", KeySchema=[{"AttributeName": "gsiPk", "KeyType": "HASH"}])
            ],
        },
        "ValidationException",
        _redefined("gsiPk:S:HASH", "gsiPk:N:HASH"),
        None,
    ),
    # Before this change, ExtendDB built this index.
    "create-on-an-lsi-sort-key-that-a-gsi-holds-as-its-partition-key": (
        {
            "AttributeDefinitions": [{"AttributeName": "lsiSk", "AttributeType": "N"}],
            "GlobalSecondaryIndexUpdates": [
                _create("GsiNewFive", KeySchema=LSI_SK_HASH, Projection=KEYS_ONLY)
            ],
        },
        "ValidationException",
        _redefined("lsiSk:S:HASH", "lsiSk:N:HASH"),
        None,
    ),
    "billing-mode": (
        {
            "BillingMode": "PROVISIONED",
            "ProvisionedThroughput": FIVE_AND_FIVE,
            "GlobalSecondaryIndexUpdates": [DELETE_MISSING_INDEX],
        },
        "ValidationException",
        "One or more parameter values were invalid: "
        "You cannot create or delete index while updating table IOPS",
        "#1742: ExtendDB answers the missing index, not the IOPS sentence",
    ),
    "create-then-delete": (
        {
            "AttributeDefinitions": GSI_DEFINITIONS,
            "GlobalSecondaryIndexUpdates": [_create("GsiNewOne"), DELETE_MISSING_INDEX],
        },
        "LimitExceededException",
        ONE_INDEX_ACTION,
        ONE_INDEX_ACTION_OTHERWISE,
    ),
    "delete-then-create": (
        {
            "AttributeDefinitions": GSI_DEFINITIONS,
            "GlobalSecondaryIndexUpdates": [DELETE_MISSING_INDEX, _create("GsiNewTwo")],
        },
        "LimitExceededException",
        ONE_INDEX_ACTION,
        ONE_INDEX_ACTION_OTHERWISE,
    ),
    "create-then-create-of-an-existing-index": (
        {
            "AttributeDefinitions": GSI_DEFINITIONS,
            "GlobalSecondaryIndexUpdates": [_create("GsiNewThree"), _create("GsiOne")],
        },
        "LimitExceededException",
        ONE_INDEX_ACTION,
        ONE_INDEX_ACTION_OTHERWISE,
    ),
    "two-deletes-beside-on-demand-throughput": (
        {
            "OnDemandThroughput": {"MaxReadRequestUnits": 300, "MaxWriteRequestUnits": 300},
            "GlobalSecondaryIndexUpdates": [
                DELETE_MISSING_INDEX,
                {"Delete": {"IndexName": "GsiMissingTwo"}},
            ],
        },
        "LimitExceededException",
        ONE_INDEX_ACTION,
        ONE_INDEX_ACTION_OTHERWISE,
    ),
    "deletion-protection": (
        {
            "DeletionProtectionEnabled": True,
            "GlobalSecondaryIndexUpdates": [DELETE_MISSING_INDEX],
        },
        "ValidationException",
        "One or more parameter values were invalid: "
        "DeletionProtection modification must be the only operation in the request",
        ONLY_OPERATION_OTHERWISE,
    ),
    "table-class": (
        {
            "TableClass": "STANDARD_INFREQUENT_ACCESS",
            "GlobalSecondaryIndexUpdates": [DELETE_MISSING_INDEX],
        },
        "ValidationException",
        "One or more parameter values were invalid: "
        "TableClass modification must be the only operation in the request",
        ONLY_OPERATION_OTHERWISE,
    ),
    "pay-per-request-on-the-provisioned-table": (
        {
            "BillingMode": "PAY_PER_REQUEST",
            "GlobalSecondaryIndexUpdates": [DELETE_MISSING_INDEX],
        },
        "ResourceNotFoundException",
        MISSING_INDEX,
        None,
    ),
    # Only the code is asserted: the service's message for this row was not
    # measured. Where the fix is missing, the row deletes GsiTwo, so it stays
    # the last row of its table.
    "deletes-of-an-existing-and-a-missing-index": (
        {
            "OnDemandThroughput": {"MaxReadRequestUnits": 400, "MaxWriteRequestUnits": 400},
            "GlobalSecondaryIndexUpdates": [
                {"Delete": {"IndexName": "GsiTwo"}},
                DELETE_MISSING_INDEX,
            ],
        },
        "LimitExceededException",
        None,
        ONE_INDEX_ACTION_OTHERWISE,
    ),
}
ON_EXTENDDB = not _is_real_dynamodb()
# The rows sent to the PROVISIONED table and to the table with an LSI. The
# other rows go to the PAY_PER_REQUEST table.
ON_THE_PROVISIONED_TABLE = {
    "create-of-an-existing-index-with-throughput",
    "pay-per-request-on-the-provisioned-table",
}
ON_THE_TABLE_WITH_AN_LSI = {"create-on-an-lsi-sort-key-that-a-gsi-holds-as-its-partition-key"}
# The rows that send a Delete of an index the table has.
DELETES_AN_EXISTING_INDEX = {"deletes-of-an-existing-and-a-missing-index"}
EXTENDDB_ONLY = pytest.mark.skipif(
    _is_real_dynamodb(),
    reason="sends a Delete of an existing index, which this file does not send to the service",
)
# Members of a description that can change while the table does not: the
# service refreshes the item counts and the sizes about every six hours.
VOLATILE = {"ItemCount", "TableSizeBytes", "IndexSizeBytes"}


def _settled(value):
    """A description, or a member of one, without its VOLATILE members."""
    if isinstance(value, dict):
        return {k: _settled(v) for k, v in value.items() if k not in VOLATILE}
    if isinstance(value, list):
        return [_settled(v) for v in value]
    return value


def _marks(row: str, otherwise: str | None = None) -> list:
    """EXTENDDB_ONLY for a row that deletes an existing index, and a strict
    xfail on ExtendDB when ExtendDB answers `otherwise`."""
    marks = [EXTENDDB_ONLY] if row in DELETES_AN_EXISTING_INDEX else []
    if otherwise:
        marks.append(pytest.mark.xfail(ON_EXTENDDB, strict=True, reason=otherwise))
    return marks


@pytest.fixture(scope="module")
def answers(dynamodb_client):
    """Each row of REFUSED_INDEX_ACTIONS sent once, in order, to its table: the
    answer, and the table's description before and after. The rows of
    DELETES_AN_EXISTING_INDEX are sent to ExtendDB only."""
    gsis = [
        {"IndexName": name, "KeySchema": GSI_KEYS, "Projection": {"ProjectionType": "ALL"}}
        for name in ("GsiOne", "GsiTwo")
    ]
    with scoped_table(
        dynamodb_client, attribute_definitions=GSI_DEFINITIONS, GlobalSecondaryIndexes=gsis
    ) as on_demand, scoped_table(
        dynamodb_client,
        attribute_definitions=GSI_DEFINITIONS,
        BillingMode="PROVISIONED",
        ProvisionedThroughput=FIVE_AND_FIVE,
        GlobalSecondaryIndexes=[dict(gsi, ProvisionedThroughput=FIVE_AND_FIVE) for gsi in gsis],
    ) as provisioned, scoped_table(dynamodb_client, **TABLE_WITH_AN_LSI) as with_an_lsi:
        recorded = {}
        for row, (members, _code, _message, _otherwise) in REFUSED_INDEX_ACTIONS.items():
            if row in DELETES_AN_EXISTING_INDEX and not ON_EXTENDDB:
                continue
            table = on_demand
            if row in ON_THE_PROVISIONED_TABLE:
                table = provisioned
            elif row in ON_THE_TABLE_WITH_AN_LSI:
                table = with_an_lsi
            before = dynamodb_client.describe_table(TableName=table)["Table"]
            try:
                dynamodb_client.update_table(TableName=table, **members)
                answer = (200, None, None)
            except ClientError as e:
                answer = (
                    e.response["ResponseMetadata"]["HTTPStatusCode"],
                    e.response["Error"]["Code"],
                    e.response["Error"]["Message"],
                )
            wait_for_active(dynamodb_client, table)
            after = dynamodb_client.describe_table(TableName=table)["Table"]
            recorded[row] = (answer, _settled(before), _settled(after), table)
        yield recorded


@pytest.mark.parametrize(
    "row", [pytest.param(row, marks=_marks(row)) for row in REFUSED_INDEX_ACTIONS]
)
def test_the_refused_request_changes_nothing(answers, row):
    answer, before, after, _table = answers[row]
    assert answer[0] == 400, answer
    assert after == before


@pytest.mark.parametrize(
    "row",
    [
        pytest.param(row, marks=_marks(row, otherwise))
        for row, (_members, _code, _message, otherwise) in REFUSED_INDEX_ACTIONS.items()
    ],
)
def test_the_answer_is_the_services(answers, row):
    answer, _before, _after, table = answers[row]
    _members, code, message, _otherwise = REFUSED_INDEX_ACTIONS[row]
    assert answer[:2] == (400, code), answer
    if message is not None:
        assert answer[2] == message.format(table=table)
