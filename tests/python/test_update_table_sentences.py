# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""UpdateTable refusals whose sentence the service fixes.

Each row asserts the code and the whole message as DynamoDB returns them
(measured 2026-10-24, 2026-10-25, 2026-11-25 and 2026-12-07). The service
answers the rows of NEVER_CREATED_ROWS before it looks the table up, so they
go to a name no test creates. The other rows need a table.
"""

from __future__ import annotations

import pytest
from botocore.exceptions import ClientError

from helpers import wait_for_active

NEVER_CREATED = "never-created-by-g"

STREAM_VIEW_TYPE_REQUIRED = (
    "One or more parameter values were invalid: "
    "If stream is being enabled then UpdateViewType is required"
)
NO_DEFINITION = "Invalid KeySchema: Some index key attribute have no definition"
STREAM_NO_VIEW = {"StreamEnabled": True}
WARM = {"ReadUnitsPerSecond": 13000, "WriteUnitsPerSecond": 5000}
UNITS_5 = {"ReadCapacityUnits": 5, "WriteCapacityUnits": 5}


def _validation_message(exc_info) -> str:
    err = exc_info.value.response["Error"]
    assert err["Code"] == "ValidationException"
    assert exc_info.value.response["ResponseMetadata"]["HTTPStatusCode"] == 400
    return err["Message"]


def _gsi_create(name: str, keys: list[tuple[str, str]], projection: str) -> list[dict]:
    return [
        {
            "Create": {
                "IndexName": name,
                "KeySchema": [{"AttributeName": a, "KeyType": t} for a, t in keys],
                "Projection": {"ProjectionType": projection},
            }
        }
    ]


def _definitions(*names: str) -> list[dict]:
    return [{"AttributeName": n, "AttributeType": "S"} for n in names]


BY_G = _gsi_create("by-g", [("g", "HASH")], "ALL")
IDX1_G = _gsi_create("idx1", [("g", "HASH")], "KEYS_ONLY")


class TestStreamSpecification:
    """StreamEnabled without StreamViewType. The view type check comes before
    the already-enabled check."""

    @pytest.mark.parametrize(
        "table_spec",
        [
            pytest.param({}, id="never-streamed"),
            pytest.param(
                {
                    "StreamSpecification": {
                        "StreamEnabled": True,
                        "StreamViewType": "NEW_AND_OLD_IMAGES",
                    }
                },
                id="stream-enabled",
            ),
        ],
    )
    def test_the_view_type_is_required(self, table_factory, dynamodb_client, table_spec):
        name = table_factory(**table_spec)
        with pytest.raises(ClientError) as exc_info:
            dynamodb_client.update_table(TableName=name, StreamSpecification=STREAM_NO_VIEW)
        assert _validation_message(exc_info) == STREAM_VIEW_TYPE_REQUIRED


class TestIndexKeyAttributeUndefined:
    """A secondary index key attribute that AttributeDefinitions does not
    define. UpdateTable picks the sentence by the member's shape: absent names
    the index, fewer definitions than the index has keys has its own sentence,
    and otherwise the sentence lists every key of the index and every
    definition."""

    TABLE_ROWS = [
        pytest.param(
            {},
            "One or more parameter values were invalid: "
            "AttributeDefinitions is not specified for index: by-g",
            id="member-absent-names-the-index",
        ),
        pytest.param(
            {"AttributeDefinitions": _definitions("pk")},
            "One or more parameter values were invalid: "
            "Some index key attributes are not defined in AttributeDefinitions. "
            "Keys: [g], AttributeDefinitions: [pk]",
            id="member-lacking-the-key-lists-keys-and-definitions",
        ),
        pytest.param(
            {"AttributeDefinitions": []},
            NO_DEFINITION,
            id="member-empty",
        ),
    ]

    @pytest.mark.parametrize("members, expected", TABLE_ROWS)
    def test_update_table_on_a_table(self, table_factory, dynamodb_client, members, expected):
        name = table_factory()
        with pytest.raises(ClientError) as exc_info:
            dynamodb_client.update_table(
                TableName=name, GlobalSecondaryIndexUpdates=BY_G, **members
            )
        assert _validation_message(exc_info) == expected
        # The refusal left the table as it was.
        wait_for_active(dynamodb_client, name)
        desc = dynamodb_client.describe_table(TableName=name)["Table"]
        assert "GlobalSecondaryIndexes" not in desc


# Rows the service answers before it looks the table up: (operation, request
# members, message). The first seven pin which refusal a request with two or
# more defects gets: a defective index Create and the billing rules come before
# the view type, both the index Create and the view type come before the
# WarmThroughput rule, and the view type comes before the TableClass rule.
NEVER_CREATED_ROWS = [
    pytest.param(
        "update_table",
        {"StreamSpecification": STREAM_NO_VIEW, "GlobalSecondaryIndexUpdates": BY_G},
        "One or more parameter values were invalid: "
        "AttributeDefinitions is not specified for index: by-g",
        id="index-without-definitions-before-the-view-type",
    ),
    pytest.param(
        "update_table",
        {"StreamSpecification": STREAM_NO_VIEW, "BillingMode": "PROVISIONED"},
        "One or more parameter values were invalid: "
        "ProvisionedThroughput must be specified when BillingMode is PROVISIONED",
        id="missing-throughput-before-the-view-type",
    ),
    pytest.param(
        "update_table",
        {"StreamSpecification": STREAM_NO_VIEW, "WarmThroughput": WARM},
        STREAM_VIEW_TYPE_REQUIRED,
        id="view-type-before-warm-throughput",
    ),
    pytest.param(
        "update_table",
        {
            "StreamSpecification": STREAM_NO_VIEW,
            "WarmThroughput": WARM,
            "DeletionProtectionEnabled": True,
        },
        STREAM_VIEW_TYPE_REQUIRED,
        id="view-type-before-warm-throughput-with-deletion-protection",
    ),
    pytest.param(
        "update_table",
        {"StreamSpecification": STREAM_NO_VIEW, "TableClass": "STANDARD_INFREQUENT_ACCESS"},
        STREAM_VIEW_TYPE_REQUIRED,
        id="view-type-before-table-class",
    ),
    pytest.param(
        "update_table",
        {
            "StreamSpecification": STREAM_NO_VIEW,
            "WarmThroughput": WARM,
            "GlobalSecondaryIndexUpdates": IDX1_G,
        },
        "One or more parameter values were invalid: "
        "AttributeDefinitions is not specified for index: idx1",
        id="index-before-view-type-and-warm-throughput",
    ),
    pytest.param(
        "update_table",
        {
            "WarmThroughput": WARM,
            "BillingMode": "PAY_PER_REQUEST",
            "GlobalSecondaryIndexUpdates": IDX1_G,
        },
        "One or more parameter values were invalid: "
        "AttributeDefinitions is not specified for index: idx1",
        id="index-before-warm-throughput-with-billing-mode",
    ),
    pytest.param(
        "update_table",
        {
            "AttributeDefinitions": _definitions("g"),
            "GlobalSecondaryIndexUpdates": _gsi_create(
                "idx1", [("g", "HASH"), ("r", "RANGE")], "KEYS_ONLY"
            ),
        },
        NO_DEFINITION,
        id="update-table-fewer-definitions-than-keys",
    ),
    pytest.param(
        "update_table",
        {
            "AttributeDefinitions": _definitions("r", "pk"),
            "GlobalSecondaryIndexUpdates": _gsi_create(
                "idx1", [("r", "HASH"), ("g", "RANGE")], "KEYS_ONLY"
            ),
        },
        "One or more parameter values were invalid: "
        "Some index key attributes are not defined in AttributeDefinitions. "
        "Keys: [r, g], AttributeDefinitions: [r, pk]",
        id="update-table-lists-every-key-of-the-index",
    ),
    pytest.param(
        "create_table",
        {
            "AttributeDefinitions": _definitions("pk"),
            "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
            "BillingMode": "PAY_PER_REQUEST",
            "GlobalSecondaryIndexes": [
                {
                    "IndexName": "by-g",
                    "KeySchema": [{"AttributeName": "g", "KeyType": "HASH"}],
                    "Projection": {"ProjectionType": "ALL"},
                }
            ],
        },
        "One or more parameter values were invalid: "
        "Some index key attributes are not defined in AttributeDefinitions. "
        "Keys: [g], AttributeDefinitions: [pk]",
        id="create-table-lists-keys-and-definitions",
    ),
    # Measured 2026-12-29: under BillingMode PAY_PER_REQUEST an index Update
    # with ProvisionedThroughput, or with only WarmThroughput, is refused
    # before the table read, in element order.
    pytest.param(
        "update_table",
        {
            "BillingMode": "PAY_PER_REQUEST",
            "GlobalSecondaryIndexUpdates": [
                {"Update": {"IndexName": "gsi", "ProvisionedThroughput": UNITS_5}}
            ],
        },
        "One or more parameter values were invalid: ProvisionedThroughput cannot not be "
        "specified for index: gsi when BillingMode is PAY_PER_REQUEST",
        id="on-demand-index-throughput",
    ),
    pytest.param(
        "update_table",
        {
            "BillingMode": "PAY_PER_REQUEST",
            "GlobalSecondaryIndexUpdates": [
                {"Update": {"IndexName": "gsi1", "WarmThroughput": WARM}},
                {"Update": {"IndexName": "gsi2", "ProvisionedThroughput": UNITS_5}},
            ],
        },
        "One or more parameter values were invalid: "
        "WarmThroughput must be the only operation in the request for index: gsi1",
        id="on-demand-index-warm-throughput-first",
    ),
]


@pytest.mark.parametrize("operation, members, expected", NEVER_CREATED_ROWS)
def test_on_a_name_no_table_has(dynamodb_client, operation, members, expected):
    with pytest.raises(ClientError) as exc_info:
        getattr(dynamodb_client, operation)(TableName=NEVER_CREATED, **members)
    assert _validation_message(exc_info) == expected
