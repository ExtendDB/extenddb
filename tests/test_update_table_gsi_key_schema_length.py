# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""UpdateTable refuses an index Create whose key schema has more than 8 elements.

Measured against Amazon DynamoDB on 2026-12-09, twice per request, on a table
that does not exist and on an on-demand table: a request carrying
AttributeDefinitions and a Create of 9, 50 or 50,000 HASH elements answers
ValidationException "1 validation error detected: Value '[...]' at 'keySchema'
failed to satisfy constraint: Member must have length less than or equal to 8"
before the table is read, with a definition for every key or with an empty
list. A Create of four HASH and four RANGE defined elements reaches the table
lookup; five or more HASH elements answer their own sentence first.

The member rules of a later element (an index name, a Create throughput below
1, an empty Create key schema) answer before an earlier element's length, and
the length answers before the stream rules and the table WarmThroughput rule
(measured 2026-12-09, twice each, on a missing table).

The service renders the elements inside Value in two forms (the element's
fields on some requests, an object identity on others), so these tests check
the sentence around the list.
"""

from __future__ import annotations

import pytest
from botocore.exceptions import ClientError

PREFIX = "1 validation error detected: Value '["
SUFFIX = (
    "]' at 'keySchema' failed to satisfy constraint: "
    "Member must have length less than or equal to 8"
)


def _update(client, table_name: str, key_count: int, definitions: int):
    names = [f"a{i:07d}" for i in range(key_count)]
    return client.update_table(
        TableName=table_name,
        AttributeDefinitions=[
            {"AttributeName": n, "AttributeType": "S"} for n in names[:definitions]
        ],
        GlobalSecondaryIndexUpdates=[
            {
                "Create": {
                    "IndexName": "gix",
                    "KeySchema": [{"AttributeName": n, "KeyType": "HASH"} for n in names],
                    "Projection": {"ProjectionType": "ALL"},
                }
            }
        ],
    )


def _refusal(client, table_name: str, key_count: int, definitions: int) -> dict:
    with pytest.raises(ClientError) as exc:
        _update(client, table_name, key_count, definitions)
    return exc.value.response["Error"]


@pytest.mark.parametrize(
    ("key_count", "definitions"),
    [(9, 9), (9, 0), (50, 50), (50_000, 50_000)],
)
def test_a_long_key_schema_is_refused_before_a_missing_table_is_read(
    dynamodb_client_no_validation, unique_table_name, key_count, definitions
):
    err = _refusal(dynamodb_client_no_validation, unique_table_name, key_count, definitions)
    assert err["Code"] == "ValidationException", err
    assert err["Message"].startswith(PREFIX), err["Message"][:200]
    assert err["Message"].endswith(SUFFIX), err["Message"][-200:]


def test_a_long_key_schema_is_refused_on_a_table_and_nothing_is_created(
    dynamodb_client_no_validation, create_and_cleanup_table, unique_table_name
):
    create_and_cleanup_table(unique_table_name)
    err = _refusal(dynamodb_client_no_validation, unique_table_name, 9, 9)
    assert err["Code"] == "ValidationException", err
    assert err["Message"].startswith(PREFIX), err["Message"][:200]
    assert err["Message"].endswith(SUFFIX), err["Message"][-200:]
    table = dynamodb_client_no_validation.describe_table(TableName=unique_table_name)["Table"]
    assert "GlobalSecondaryIndexes" not in table, table.get("GlobalSecondaryIndexes")


def test_eight_defined_elements_reach_the_table_lookup(
    dynamodb_client_no_validation, unique_table_name
):
    """Four HASH and four RANGE elements, each defined, pass every key schema rule."""
    names = [f"a{i:07d}" for i in range(8)]
    with pytest.raises(ClientError) as exc:
        dynamodb_client_no_validation.update_table(
            TableName=unique_table_name,
            AttributeDefinitions=[{"AttributeName": n, "AttributeType": "S"} for n in names],
            GlobalSecondaryIndexUpdates=[
                {
                    "Create": {
                        "IndexName": "gix",
                        "KeySchema": [
                            {"AttributeName": n, "KeyType": "HASH" if i < 4 else "RANGE"}
                            for i, n in enumerate(names)
                        ],
                        "Projection": {"ProjectionType": "ALL"},
                    }
                }
            ],
        )
    assert exc.value.response["Error"]["Code"] == "ResourceNotFoundException", exc.value.response


def _len9_create(name="gix"):
    return {
        "Create": {
            "IndexName": name,
            "KeySchema": [{"AttributeName": f"a{i:07d}", "KeyType": "HASH"} for i in range(9)],
            "Projection": {"ProjectionType": "ALL"},
        }
    }


def _len9_definitions():
    return [{"AttributeName": f"a{i:07d}", "AttributeType": "S"} for i in range(9)]


def _one_key_create(name, key_schema=None, **extra):
    create = {
        "IndexName": name,
        "KeySchema": key_schema
        if key_schema is not None
        else [{"AttributeName": "a0000000", "KeyType": "HASH"}],
        "Projection": {"ProjectionType": "ALL"},
    }
    create.update(extra)
    return {"Create": create}


_LONG = "a" * 256
_NAME_ROWS = {
    "create_short": (_one_key_create("ab"), "2.member.create.indexName", "greater than or equal to 3"),
    "delete_short": ({"Delete": {"IndexName": "ab"}}, "2.member.delete.indexName", "greater than or equal to 3"),
    "update_short": (
        {"Update": {"IndexName": "ab", "WarmThroughput": {"ReadUnitsPerSecond": 12000}}},
        "2.member.update.indexName",
        "greater than or equal to 3",
    ),
    "create_long": (_one_key_create(_LONG), "2.member.create.indexName", "less than or equal to 255"),
    "delete_long": ({"Delete": {"IndexName": _LONG}}, "2.member.delete.indexName", "less than or equal to 255"),
    "create_pattern": (_one_key_create("g x!"), "2.member.create.indexName", "regular expression pattern"),
}


@pytest.mark.parametrize("row", sorted(_NAME_ROWS))
def test_a_later_elements_index_name_answers_before_the_length(
    dynamodb_client_no_validation, unique_table_name, row
):
    second, path, clause = _NAME_ROWS[row]
    with pytest.raises(ClientError) as exc:
        dynamodb_client_no_validation.update_table(
            TableName=unique_table_name,
            AttributeDefinitions=_len9_definitions(),
            GlobalSecondaryIndexUpdates=[_len9_create(), second],
        )
    err = exc.value.response["Error"]
    assert err["Code"] == "ValidationException", err
    assert f"at 'globalSecondaryIndexUpdates.{path}' failed to satisfy constraint" in err["Message"], err
    assert clause in err["Message"], err


@pytest.mark.parametrize(
    "second",
    [
        _one_key_create("g2x", ProvisionedThroughput={"ReadCapacityUnits": 0, "WriteCapacityUnits": 0}),
        _one_key_create("g2x", key_schema=[]),
    ],
    ids=["throughput_0", "empty_key_schema"],
)
def test_a_later_creates_throughput_and_empty_schema_answer_before_the_length(
    dynamodb_client_no_validation, unique_table_name, second
):
    with pytest.raises(ClientError) as exc:
        dynamodb_client_no_validation.update_table(
            TableName=unique_table_name,
            AttributeDefinitions=_len9_definitions(),
            GlobalSecondaryIndexUpdates=[_len9_create(), second],
        )
    err = exc.value.response["Error"]
    assert err["Code"] == "ValidationException", err
    assert "at 'keySchema'" not in err["Message"], err["Message"][:300]


@pytest.mark.parametrize(
    "extra",
    [
        {"StreamSpecification": {"StreamEnabled": True}},
        {"StreamSpecification": {"StreamEnabled": False, "StreamViewType": "KEYS_ONLY"}},
        {"BillingMode": "PAY_PER_REQUEST", "WarmThroughput": {"ReadUnitsPerSecond": 12000}},
    ],
    ids=["stream_enable_without_view", "stream_disable_with_view", "warm_with_billing_mode"],
)
def test_the_length_answers_before_the_stream_and_warm_throughput_rules(
    dynamodb_client_no_validation, unique_table_name, extra
):
    with pytest.raises(ClientError) as exc:
        dynamodb_client_no_validation.update_table(
            TableName=unique_table_name,
            AttributeDefinitions=_len9_definitions(),
            GlobalSecondaryIndexUpdates=[_len9_create()],
            **extra,
        )
    err = exc.value.response["Error"]
    assert err["Code"] == "ValidationException", err
    assert err["Message"].startswith(PREFIX), err["Message"][:200]
    assert err["Message"].endswith(SUFFIX), err["Message"][-200:]


_NOVIEW = {"StreamEnabled": True}
_DISVIEW = {"StreamEnabled": False, "StreamViewType": "KEYS_ONLY"}
_TP0 = {"ReadCapacityUnits": 0, "WriteCapacityUnits": 0}
_TP1 = {"ReadCapacityUnits": 1, "WriteCapacityUnits": 1}
_WARM = {"ReadUnitsPerSecond": 12000}

# Requests without an index update. The billing mode and table throughput rules
# answer before the stream rules, and the stream rules before the table
# WarmThroughput rule (measured 2026-12-09, twice each, on a missing table).
# The service and ExtendDB word some of these sentences differently, so each
# row pins which rule answers: a fragment the answering rule's sentence has in
# both, and a fragment only the other rule's sentence has.
_ORDER_ROWS = {
    "provisioned_without_throughput_then_stream_enable": (
        {"BillingMode": "PROVISIONED", "StreamSpecification": _NOVIEW},
        "ProvisionedThroughput must be specified",
        "ViewType",
    ),
    "provisioned_without_throughput_then_stream_disable": (
        {"BillingMode": "PROVISIONED", "StreamSpecification": _DISVIEW},
        "ProvisionedThroughput must be specified",
        "ViewType",
    ),
    "on_demand_with_throughput_then_stream_enable": (
        {"BillingMode": "PAY_PER_REQUEST", "ProvisionedThroughput": _TP1, "StreamSpecification": _NOVIEW},
        "when BillingMode is PAY_PER_REQUEST",
        "ViewType",
    ),
    "on_demand_with_throughput_then_stream_disable": (
        {"BillingMode": "PAY_PER_REQUEST", "ProvisionedThroughput": _TP1, "StreamSpecification": _DISVIEW},
        "when BillingMode is PAY_PER_REQUEST",
        "ViewType",
    ),
    "throughput_0_then_stream_enable": (
        {"ProvisionedThroughput": _TP0, "StreamSpecification": _NOVIEW},
        "at 'provisionedThroughput.",
        "ViewType",
    ),
    "throughput_0_then_stream_disable": (
        {"ProvisionedThroughput": _TP0, "StreamSpecification": _DISVIEW},
        "at 'provisionedThroughput.",
        "ViewType",
    ),
    "stream_enable_then_warm_throughput": (
        {"WarmThroughput": _WARM, "StreamSpecification": _NOVIEW},
        "ViewType",
        "WarmThroughput",
    ),
    "stream_disable_then_warm_throughput": (
        {"WarmThroughput": _WARM, "StreamSpecification": _DISVIEW},
        "If stream is being disabled, then UpdateViewType must not be specified",
        "WarmThroughput",
    ),
    "stream_disable_then_warm_throughput_with_billing_mode": (
        {"WarmThroughput": _WARM, "BillingMode": "PAY_PER_REQUEST", "StreamSpecification": _DISVIEW},
        "If stream is being disabled, then UpdateViewType must not be specified",
        "WarmThroughput",
    ),
}


@pytest.mark.parametrize("row", sorted(_ORDER_ROWS))
def test_billing_and_throughput_rules_answer_before_stream_rules_before_warm_throughput(
    dynamodb_client_no_validation, unique_table_name, row
):
    extra, answering, other = _ORDER_ROWS[row]
    with pytest.raises(ClientError) as exc:
        dynamodb_client_no_validation.update_table(TableName=unique_table_name, **extra)
    err = exc.value.response["Error"]
    assert err["Code"] == "ValidationException", err
    assert answering in err["Message"], err
    assert other not in err["Message"], err
