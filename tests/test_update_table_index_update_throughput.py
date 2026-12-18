# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""UpdateTable refuses an index Update's ProvisionedThroughput below 1 before
it reads the table.

Measured against Amazon DynamoDB in us-east-1 on 2026-12-17, twice per
request, on a table name that does not exist. Each figure below 1 gets the
clause "Value '<n>' at 'globalSecondaryIndexUpdates.<i>.member.update.
provisionedThroughput.<unit>' failed to satisfy constraint: Member must have
value greater than or equal to 1", writeCapacityUnits first. The clauses of
the table's provisionedThroughput, the index names and the Update
throughputs go into one message, in member order. They answer before the
billing mode rules, the table capacity bound, the element rules (two actions
in one element, two actions on one index, a Create key schema of 9
elements) and the table lookup. An Update at 1 and 1 reaches the lookup.

A missing Update figure answers "Value null at '...provisionedThroughput.<unit>'
failed to satisfy constraint: Member must not be null" in its place, write
first. A figure with a fraction is truncated toward zero (0.5 is 0, -1.5 is
-1, 1.9 reaches the lookup), and -1e20 is read as -2^63.
"""

from __future__ import annotations

import pytest
from botocore.exceptions import ClientError

AT_LEAST_ONE = "Member must have value greater than or equal to 1"
SHORT = "Member must have length greater than or equal to 3"


def _pt(read: int, write: int) -> dict:
    return {"ReadCapacityUnits": read, "WriteCapacityUnits": write}


def _update(name: str, read: int, write: int, **extra) -> dict:
    return {"Update": {"IndexName": name, "ProvisionedThroughput": _pt(read, write), **extra}}


def _clause(value: str, path: str, constraint: str) -> str:
    return f"Value '{value}' at '{path}' failed to satisfy constraint: {constraint}"


def _zero(prefix: str) -> list[str]:
    return [
        _clause("0", f"{prefix}.writeCapacityUnits", AT_LEAST_ONE),
        _clause("0", f"{prefix}.readCapacityUnits", AT_LEAST_ONE),
    ]


def _update_pt(position: int) -> str:
    return f"globalSecondaryIndexUpdates.{position}.member.update.provisionedThroughput"


def _detected(clauses: list[str]) -> str:
    n = len(clauses)
    return f"{n} validation error{'' if n == 1 else 's'} detected: " + "; ".join(clauses)


def _raw_update(throughput: dict) -> dict:
    return {"GlobalSecondaryIndexUpdates": [
        {"Update": {"IndexName": "g2x", "ProvisionedThroughput": throughput}}]}


def _null(position: int, unit: str) -> str:
    return (f"Value null at '{_update_pt(position)}.{unit}' failed to satisfy constraint: "
            "Member must not be null")


def _below(value: str, position: int, unit: str) -> str:
    return _clause(value, f"{_update_pt(position)}.{unit}", AT_LEAST_ONE)


def _refusal(client, **request) -> dict:
    with pytest.raises(ClientError) as exc:
        client.update_table(**request)
    return exc.value.response["Error"]


def _cases() -> list[tuple[str, dict, list[str]]]:
    keys9 = [f"k{i}" for i in range(9)]
    return [
        ("an Update at 0 and 0", {"GlobalSecondaryIndexUpdates": [_update("g2x", 0, 0)]},
         _zero(_update_pt(1))),
        ("an Update at -1 read and 0 write",
         {"GlobalSecondaryIndexUpdates": [_update("g2x", -1, 0)]},
         [_clause("0", f"{_update_pt(1)}.writeCapacityUnits", AT_LEAST_ONE),
          _clause("-1", f"{_update_pt(1)}.readCapacityUnits", AT_LEAST_ONE)]),
        ("a Create of 9 keys, then an Update at 0",
         {"AttributeDefinitions": [{"AttributeName": k, "AttributeType": "S"} for k in keys9],
          "GlobalSecondaryIndexUpdates": [
              {"Create": {"IndexName": "gix",
                          "KeySchema": [{"AttributeName": k, "KeyType": "HASH"} for k in keys9],
                          "Projection": {"ProjectionType": "ALL"}}},
              _update("g2x", 0, 0)]},
         _zero(_update_pt(2))),
        ("a short Update name and an Update at 0",
         {"GlobalSecondaryIndexUpdates": [_update("ab", 0, 0)]},
         [_clause("ab", "globalSecondaryIndexUpdates.1.member.update.indexName", SHORT),
          *_zero(_update_pt(1))]),
        ("an Update at 0, then a short Delete name",
         {"GlobalSecondaryIndexUpdates": [_update("g2x", 0, 0), {"Delete": {"IndexName": "ab"}}]},
         [*_zero(_update_pt(1)),
          _clause("ab", "globalSecondaryIndexUpdates.2.member.delete.indexName", SHORT)]),
        ("a table throughput of 0 and an Update at 0",
         {"ProvisionedThroughput": _pt(0, 0), "GlobalSecondaryIndexUpdates": [_update("g2x", 0, 0)]},
         [*_zero("provisionedThroughput"), *_zero(_update_pt(1))]),
        ("a table throughput above the maximum and an Update at 0",
         {"ProvisionedThroughput": _pt(100_000, 100_000),
          "GlobalSecondaryIndexUpdates": [_update("g2x", 0, 0)]},
         _zero(_update_pt(1))),
        ("BillingMode PROVISIONED without a table throughput and an Update at 0",
         {"BillingMode": "PROVISIONED", "GlobalSecondaryIndexUpdates": [_update("g2x", 0, 0)]},
         _zero(_update_pt(1))),
        ("BillingMode PAY_PER_REQUEST and an Update at 0",
         {"BillingMode": "PAY_PER_REQUEST", "GlobalSecondaryIndexUpdates": [_update("g2x", 0, 0)]},
         _zero(_update_pt(1))),
        ("an Update at 0 beside WarmThroughput",
         {"GlobalSecondaryIndexUpdates": [
             _update("g2x", 0, 0, WarmThroughput={"ReadUnitsPerSecond": 12000})]},
         _zero(_update_pt(1))),
        ("an Update at 0 and a Delete of the same index",
         {"GlobalSecondaryIndexUpdates": [_update("g2x", 0, 0), {"Delete": {"IndexName": "g2x"}}]},
         _zero(_update_pt(1))),
        ("six Updates at 0",
         {"GlobalSecondaryIndexUpdates": [_update(f"g{i}x", 0, 0) for i in range(6)]},
         [c for p in range(1, 6) for c in _zero(_update_pt(p))]),
        ("a table throughput of 0 beside BillingMode PAY_PER_REQUEST",
         {"BillingMode": "PAY_PER_REQUEST", "ProvisionedThroughput": _pt(0, 0)},
         _zero("provisionedThroughput")),
        ("an Update with only a read of 0",
         _raw_update({"ReadCapacityUnits": 0}),
         [_null(1, "writeCapacityUnits"), _below("0", 1, "readCapacityUnits")]),
        ("an Update with an empty throughput", _raw_update({}),
         [_null(1, "writeCapacityUnits"), _null(1, "readCapacityUnits")]),
        ("an Update with only a read of 5", _raw_update({"ReadCapacityUnits": 5}),
         [_null(1, "writeCapacityUnits")]),
        ("an Update with only a write of 0", _raw_update({"WriteCapacityUnits": 0}),
         [_below("0", 1, "writeCapacityUnits"), _null(1, "readCapacityUnits")]),
        ("an Update read of 0.5", _raw_update({"ReadCapacityUnits": 0.5, "WriteCapacityUnits": 5}),
         [_below("0", 1, "readCapacityUnits")]),
        ("an Update read of -1.5", _raw_update({"ReadCapacityUnits": -1.5, "WriteCapacityUnits": 5}),
         [_below("-1", 1, "readCapacityUnits")]),
        ("an Update read of -1e20", _raw_update({"ReadCapacityUnits": -1e20, "WriteCapacityUnits": 5}),
         [_below("-9223372036854775808", 1, "readCapacityUnits")]),
    ]


CASES = _cases()


@pytest.mark.parametrize(("what", "request_members", "clauses"), CASES, ids=[c[0] for c in CASES])
def test_the_member_clauses_answer_before_a_missing_table_is_read(
    dynamodb_client_no_validation, unique_table_name, what, request_members, clauses
):
    err = _refusal(dynamodb_client_no_validation, TableName=unique_table_name, **request_members)
    assert err["Code"] == "ValidationException", (what, err)
    assert err["Message"] == _detected(clauses), what


@pytest.mark.parametrize(("read", "write"), [(1, 1), (1.9, 5), (2.0, 5)])
def test_an_update_at_one_or_more_reaches_the_table_lookup(
    dynamodb_client_no_validation, unique_table_name, read, write
):
    err = _refusal(
        dynamodb_client_no_validation,
        TableName=unique_table_name,
        **_raw_update({"ReadCapacityUnits": read, "WriteCapacityUnits": write}),
    )
    assert err["Code"] == "ResourceNotFoundException", err


CREATE_BELOW_ONE = ("One or more parameter values were invalid: ReadCapacityUnits and "
                    "WriteCapacityUnits must both be greater than or equal to 1 for index: gix")
EMPTY_KEY_SCHEMA = ("One or more parameter values were invalid: KeySchema must not be empty "
                    "for GSI creation")


def _create(read: int | None = None, write: int | None = None, keys: int = 1) -> dict:
    create = {"IndexName": "gix",
              "KeySchema": [{"AttributeName": f"k{i}", "KeyType": "HASH"} for i in range(keys)],
              "Projection": {"ProjectionType": "ALL"}}
    if read is not None:
        create["ProvisionedThroughput"] = _pt(read, write)
    return {"Create": create}


def _with_create(*updates: dict) -> dict:
    return {"AttributeDefinitions": [{"AttributeName": "k0", "AttributeType": "S"}],
            "GlobalSecondaryIndexUpdates": list(updates)}


# A request whose index Create has a throughput below 1 or an empty key schema
# keeps ExtendDB's sentence for that Create, ahead of the Update and index name
# clauses above. DynamoDB lists the Create's clauses with the others in one
# message (measured 2026-12-18: 4, 3, 3 and 2 clauses for these rows); that
# difference is tracked in #2455.
CREATE_CASES = [
    ("a Create at 0 and 0, then an Update at 0",
     _with_create(_create(0, 0), _update("g2x", 0, 0)), CREATE_BELOW_ONE),
    ("a Create with an empty key schema, then an Update at 0",
     _with_create(_create(keys=0), _update("g2x", 0, 0)), EMPTY_KEY_SCHEMA),
    ("an Update at 0, then a Create at a read of 0",
     _with_create(_update("g2x", 0, 0), _create(0, 5)), CREATE_BELOW_ONE),
    ("a Create at a read of 0, then a short Delete name",
     _with_create(_create(0, 5), {"Delete": {"IndexName": "ab"}}), CREATE_BELOW_ONE),
]


@pytest.mark.parametrize(("what", "request_members", "message"), CREATE_CASES,
                         ids=[c[0] for c in CREATE_CASES])
def test_a_create_below_one_or_without_keys_keeps_its_sentence(
    dynamodb_client_no_validation, unique_table_name, what, request_members, message
):
    err = _refusal(dynamodb_client_no_validation, TableName=unique_table_name, **request_members)
    assert err["Code"] == "ValidationException", (what, err)
    assert err["Message"] == message, what
