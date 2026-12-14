# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""A Query, GetItem or SearchVectors with a fault in its body gets that fault
for every principal, whether or not the policy allows the request.

The service checks these bodies before the policy decision. #1191 records, in
us-east-1 on 2026-11-19, that a principal with no Allow for ``dynamodb:Query``
and two principals fenced by ``dynamodb:LeadingKeys`` to another partition key
value (``ForAnyValue:StringEquals``, and ``ForAllValues:StringEquals`` without
a ``Null`` guard) get the table owner's fault for an undefined key condition
value, an undefined filter name, a ``Limit`` of 0 and a name of another JSON
type, and on 2026-11-21 that a principal under a Deny of SearchVectors and
GetItem gets it for a name key that is not ``#`` and a name. The other rows
follow the same rule: on 2026-12-10 the owner's text of each was measured with
the owner's session on a table, on a table that does not exist and on a table
ARN in another account, each twice per run in at least one run. The service
refuses that ARN with ``AccessDeniedException`` for a body without a fault and
answers each ``FAULTS`` body with the owner's fault; it answers ``pk > :v``,
whose fault needs the key schema, with ``AccessDeniedException`` there.

``SERVICE_READS`` and ``UNCHANGED`` hold bodies with a member ExtendDB's
deserializer refuses. They keep the answers they had before this change
(``UNCHANGED`` takes them from a build of its base); several differ from the
service, which #1845 tracks.

The principals are users created through the extenddb management API, so this
file is skipped against the service.

Run:
  EXTENDDB_TEST_ENDPOINT=https://localhost:18443 \\
  EXTENDDB_ADMIN_USER=admin EXTENDDB_ADMIN_PASSWORD=<password> \\
  pytest tests/test_fault_before_denial.py -v
"""

from __future__ import annotations

import os
import uuid
from typing import Any

import boto3
import pytest
import requests
from botocore.config import Config as BotoConfig

from conftest import scoped_table
from raw_signed_request import client_post
from search_vectors_wire import SEARCH_NOT_SUPPORTED, expect_vectors

ALLOW_ALL = {
    "Version": "2012-10-17",
    "Statement": [{"Effect": "Allow", "Action": "dynamodb:*", "Resource": "*"}],
}
DENY = {
    "Version": "2012-10-17",
    "Statement": [
        {"Effect": "Allow", "Action": "dynamodb:*", "Resource": "*"},
        {
            "Effect": "Deny",
            "Action": ["dynamodb:Query", "dynamodb:GetItem", "dynamodb:SearchVectors"],
            "Resource": "*",
        },
    ],
}
FENCES = {
    "ForAnyValue fence": {"ForAnyValue:StringEquals": {"dynamodb:LeadingKeys": ["bob"]}},
    "ForAllValues fence": {"ForAllValues:StringEquals": {"dynamodb:LeadingKeys": ["bob"]}},
}

OWN = {":own": {"S": "alice"}}
OWN_B = {":own": {"S": "alice"}, ":b": {"S": "x"}}
KEY = {"pk": {"S": "alice"}, "sk": {"S": "x"}}

UNDEFINED_VALUE = (
    "Invalid KeyConditionExpression: An expression attribute value used in expression is "
    "not defined; attribute value: :missing"
)
UNDEFINED_FILTER_NAME = (
    "Invalid FilterExpression: An expression attribute name used in the document path is "
    "not defined; attribute name: #q"
)
LIMIT = (
    "1 validation error detected: Value at 'Limit' failed to satisfy constraint: "
    "Member must have value greater than or equal to 1"
)
BAD_KEY = 'ExpressionAttributeNames contains invalid key: Syntax error; key: "n"'
SELECT = (
    "1 validation error detected: Value 'BOGUS' at 'select' failed to satisfy constraint: "
    "Member must satisfy enum value set: [SPECIFIC_ATTRIBUTES, COUNT, ALL_ATTRIBUTES, "
    "ALL_PROJECTED_ATTRIBUTES]"
)
TOP_K = (
    "1 validation error detected: Value at 'TopK' failed to satisfy constraint: "
    "Member must have value greater than or equal to 1"
)
# The service's text for a name of another JSON type is
# "NUMBER_VALUE cannot be converted to String"; ExtendDB's differs (#1012), so
# these rows assert the type and that every principal gets the owner's text.
SERIALIZATION = ("SerializationException", None)
DUPLICATE = {"KeyConditionExpression": "pk = :own AND pk = :b", "ExpressionAttributeValues": OWN_B}
NO_KEY_CONDITION = (
    "Either the KeyConditions or KeyConditionExpression parameter must be specified in the "
    "request."
)
SPECIFIC = (
    "1 validation error detected: Must specify the AttributesToGet or ProjectionExpression "
    "when choosing to get SPECIFIC_ATTRIBUTES"
)
COUNT = (
    "1 validation error detected: Cannot specify the ProjectionExpression when choosing to get "
    "only the Count"
)
EQ_ALICE = {"AttributeValueList": [{"S": "alice"}], "ComparisonOperator": "EQ"}
PROJECTED = (
    "1 validation error detected: ALL_PROJECTED_ATTRIBUTES can be used only when Querying "
    "using an IndexName"
)


def _query(**members: Any) -> dict:
    return {"KeyConditionExpression": "pk = :own", "ExpressionAttributeValues": OWN, **members}


# Each row: the operation, the members beside TableName, and the measured
# (type, message) of the table owner's answer.
FAULTS = {
    "undefined key condition value": ("Query", {
        "KeyConditionExpression": "pk = :own AND sk = :missing", "ExpressionAttributeValues": OWN,
    }, ("ValidationException", UNDEFINED_VALUE)),
    "undefined key condition value on an index": ("Query", {
        "IndexName": "gsi1", "KeyConditionExpression": "pk = :own AND sk = :missing",
        "ExpressionAttributeValues": OWN,
    }, ("ValidationException", UNDEFINED_VALUE)),
    "undefined filter name": ("Query", _query(FilterExpression="#q = :own"),
                              ("ValidationException", UNDEFINED_FILTER_NAME)),
    "Limit of 0": ("Query", {
        "KeyConditionExpression": "pk = :own AND sk = :b", "ExpressionAttributeValues": OWN_B,
        "Limit": 0,
    }, ("ValidationException", LIMIT)),
    "name of another JSON type": ("Query", {
        "KeyConditionExpression": "pk = :own AND sk = :b", "ExpressionAttributeNames": {"#k": 5},
        "ExpressionAttributeValues": OWN_B,
    }, SERIALIZATION),
    "Limit of 0 ahead of an undefined value": ("Query", {
        "KeyConditionExpression": "pk = :own AND sk = :missing", "ExpressionAttributeValues": OWN,
        "Limit": 0,
    }, ("ValidationException", LIMIT)),
    "filter name ahead of an undefined key condition value": ("Query", {
        "KeyConditionExpression": "pk = :own AND sk = :missing", "FilterExpression": "#q = :own",
        "ExpressionAttributeValues": OWN,
    }, ("ValidationException", UNDEFINED_FILTER_NAME)),
    "name of another JSON type ahead of a Limit of 0": ("Query", {
        "KeyConditionExpression": "pk = :own AND sk = :b", "ExpressionAttributeNames": {"#k": 5},
        "ExpressionAttributeValues": OWN_B, "Limit": 0,
    }, SERIALIZATION),
    "name of another JSON type ahead of an undefined value": ("Query", {
        "KeyConditionExpression": "pk = :own AND sk = :missing",
        "ExpressionAttributeNames": {"#k": 5}, "ExpressionAttributeValues": OWN,
    }, SERIALIZATION),
    "name key without #": ("Query", _query(ExpressionAttributeNames={"n": "x"}),
                           ("ValidationException", BAD_KEY)),
    "unused value": ("Query", {
        "KeyConditionExpression": "pk = :own",
        "ExpressionAttributeValues": {**OWN, ":u": {"S": "x"}},
    }, ("ValidationException",
        "Value provided in ExpressionAttributeValues unused in expressions: keys: {:u}")),
    "invalid Select": ("Query", _query(Select="BOGUS"), ("ValidationException", SELECT)),
    "two conditions on the partition key": ("Query", {
        "KeyConditionExpression": "pk = :own AND pk = :b", "ExpressionAttributeValues": OWN_B,
    }, ("ValidationException", "Invalid KeyConditionExpression: KeyConditionExpressions must "
                               "only contain one condition per key")),
    "GetItem name key without #": ("GetItem", {
        "Key": KEY, "ProjectionExpression": "#n", "ExpressionAttributeNames": {"n": "a"},
    }, ("ValidationException", BAD_KEY)),
    "GetItem undefined projection name": ("GetItem", {"Key": KEY, "ProjectionExpression": "#n"}, (
        "ValidationException",
        "Invalid ProjectionExpression: An expression attribute name used in the document path "
        "is not defined; attribute name: #n")),
    "GetItem unused name": ("GetItem", {
        "Key": KEY, "ProjectionExpression": "a", "ExpressionAttributeNames": {"#u": "b"},
    }, ("ValidationException",
        "Value provided in ExpressionAttributeNames unused in expressions: keys: {#u}")),

    "no key condition": ("Query", {}, ("ValidationException", NO_KEY_CONDITION)),
    "no key condition ahead of a SPECIFIC_ATTRIBUTES Select": (
        "Query", {"Select": "SPECIFIC_ATTRIBUTES"}, ("ValidationException", NO_KEY_CONDITION)),
    "no key condition ahead of a missing index": (
        "Query", {"IndexName": "nosuch"}, ("ValidationException", NO_KEY_CONDITION)),
    "SPECIFIC_ATTRIBUTES without a projection": (
        "Query", _query(Select="SPECIFIC_ATTRIBUTES"), ("ValidationException", SPECIFIC)),
    "unused value ahead of a SPECIFIC_ATTRIBUTES Select": ("Query", {
        "KeyConditionExpression": "pk = :own", "Select": "SPECIFIC_ATTRIBUTES",
        "ExpressionAttributeValues": {**OWN, ":u": {"S": "x"}},
    }, ("ValidationException",
        "Value provided in ExpressionAttributeValues unused in expressions: keys: {:u}")),
    "COUNT with a projection": (
        "Query", _query(Select="COUNT", ProjectionExpression="a"), ("ValidationException", (
            "1 validation error detected: Cannot specify the ProjectionExpression when "
            "choosing to get only the Count"))),
    "ALL_PROJECTED_ATTRIBUTES without an index": (
        "Query", _query(Select="ALL_PROJECTED_ATTRIBUTES"), ("ValidationException", PROJECTED)),
    "ALL_PROJECTED_ATTRIBUTES ahead of the key condition shape": ("Query", {
        "KeyConditionExpression": "pk > :own", "ExpressionAttributeValues": OWN,
        "Select": "ALL_PROJECTED_ATTRIBUTES",
    }, ("ValidationException", PROJECTED)),
    "undefined projection name": ("Query", _query(ProjectionExpression="#p"), (
        "ValidationException",
        "Invalid ProjectionExpression: An expression attribute name used in the document path "
        "is not defined; attribute name: #p")),
    "empty key condition": ("Query", {
        "KeyConditionExpression": "", "ExpressionAttributeValues": OWN,
    }, ("ValidationException", "Invalid KeyConditionExpression: The expression can not be empty;")),
    "GetItem AttributesToGet with a ProjectionExpression": ("GetItem", {
        "Key": KEY, "AttributesToGet": ["a"], "ProjectionExpression": "b",
    }, ("ValidationException",
        "Can not use both expression and non-expression parameters in the same request: "
        "Non-expression parameters: {AttributesToGet} Expression parameters: "
        "{ProjectionExpression}")),
    "GetItem key number that does not parse": ("GetItem", {
        "Key": {"pk": {"N": "bob"}, "sk": {"S": "x"}},
    }, ("ValidationException", "The parameter cannot be converted to a numeric value: bob")),
    "key condition syntax error": ("Query", {
        "KeyConditionExpression": "pk = = :own", "ExpressionAttributeValues": OWN,
    }, ("ValidationException", None)),
    # The Select rules come ahead of the index lookup and the key schema
    # checks: measured 2026-12-10 on a table, a missing table and a table ARN
    # in another account, each twice per run in two runs.
    "SPECIFIC_ATTRIBUTES ahead of a missing index": (
        "Query", _query(Select="SPECIFIC_ATTRIBUTES", IndexName="nosuch"),
        ("ValidationException", SPECIFIC)),
    "COUNT with a projection ahead of a missing index": (
        "Query", _query(Select="COUNT", ProjectionExpression="a", IndexName="nosuch"),
        ("ValidationException", COUNT)),
    "SPECIFIC_ATTRIBUTES ahead of a legacy key condition on another attribute": ("Query", {
        "Select": "SPECIFIC_ATTRIBUTES", "KeyConditions": {"nokey": EQ_ALICE},
    }, ("ValidationException", SPECIFIC)),
    "SPECIFIC_ATTRIBUTES ahead of a legacy key condition beside the key": ("Query", {
        "Select": "SPECIFIC_ATTRIBUTES", "KeyConditions": {"pk": EQ_ALICE, "nokey": EQ_ALICE},
    }, ("ValidationException", SPECIFIC)),
    "SPECIFIC_ATTRIBUTES ahead of a key condition on another attribute": ("Query", {
        "Select": "SPECIFIC_ATTRIBUTES", "KeyConditionExpression": "nokey = :own",
        "ExpressionAttributeValues": OWN,
    }, ("ValidationException", SPECIFIC)),
    "GetItem invalid ReturnConsumedCapacity": ("GetItem", {
        "Key": KEY, "ReturnConsumedCapacity": "BOGUS",
    }, ("ValidationException",
        "1 validation error detected: Value 'BOGUS' at 'returnConsumedCapacity' failed to "
        "satisfy constraint: Member must satisfy enum value set: [INDEXES, TOTAL, NONE]")),
}

# Bodies the service reads and answers 200 to the owner on a table (measured
# 2026-12-10): it reads a string in ConsistentRead or ScanIndexForward as a
# boolean and a Limit that is not an integer as a number. ExtendDB's
# deserializer refuses them; that owner divergence is older than this file, so
# the owner rows are expected to fail. A denied principal gets
# AccessDeniedException for each, as before this change.
SERVICE_READS = {
    "GetItem ConsistentRead true": ("GetItem", {"Key": KEY, "ConsistentRead": "true"}),
    "GetItem ConsistentRead yes": ("GetItem", {"Key": KEY, "ConsistentRead": "yes"}),
    "Query ConsistentRead yes": ("Query", _query(ConsistentRead="yes")),
    "Query ScanIndexForward false": ("Query", _query(ScanIndexForward="false")),
    "Query Limit 5.0": ("Query", _query(Limit=5.0)),
    "Query Limit 1.5": ("Query", _query(Limit=1.5)),
}

# Bodies with a member ExtendDB's deserializer refuses for its JSON type (a
# string or a number in ConsistentRead, a null in ScanIndexForward, a Limit
# that is not an integer, a GetItem without a Key) get the checks the server
# made before the IAM decision before #1191, and nothing
# else, so every principal keeps the answer it got before: the owner's fault
# for those checks ("owner"), AccessDeniedException otherwise ("denied").
# These rows pin that answer, taken from a build of the base of this change;
# several differ from the service, which #1845 tracks.
SELECT_TEXT = (
    "1 validation error detected: Value 'BOGUS' at 'select' failed to satisfy constraint: "
    "Member must satisfy enum value set: [SPECIFIC_ATTRIBUTES, COUNT, ALL_ATTRIBUTES, "
    "ALL_PROJECTED_ATTRIBUTES]"
)
SERDE = ("SerializationException", None)
UNCHANGED = {
    "undefined value, invalid Select, ConsistentRead yes": ("Query", {
        "KeyConditionExpression": "pk = :own AND sk = :missing",
        "ExpressionAttributeValues": OWN, "Select": "BOGUS", "ConsistentRead": "yes",
    }, ("ValidationException", SELECT_TEXT), "owner"),
    "unused value, invalid Select, ScanIndexForward false": ("Query", {
        "KeyConditionExpression": "pk = :own", "ExpressionAttributeValues": {**OWN, ":u": {"S": "x"}},
        "Select": "BOGUS", "ScanIndexForward": "false",
    }, ("ValidationException", SELECT_TEXT), "owner"),
    "two conditions, invalid Select, ConsistentRead yes": (
        "Query", {**DUPLICATE, "Select": "BOGUS", "ConsistentRead": "yes"},
        ("ValidationException", SELECT_TEXT), "owner"),
    **{f"invalid Select, {name}": ("Query", _query(Select="BOGUS", **member),
                                   ("ValidationException", SELECT_TEXT), "owner")
       for name, member in {
           "ConsistentRead yes": {"ConsistentRead": "yes"},
           "ScanIndexForward false": {"ScanIndexForward": "false"},
           "Limit 5.0": {"Limit": 5.0}, "Limit 1.5": {"Limit": 1.5},
           "Limit 0.5": {"Limit": 0.5}, "Limit -1.5": {"Limit": -1.5},
       }.items()},
    **{f"two conditions, {name}": ("Query", {**DUPLICATE, **member}, SERDE, "owner")
       for name, member in {
           "ConsistentRead yes": {"ConsistentRead": "yes"},
           "ScanIndexForward false": {"ScanIndexForward": "false"},
           "Limit 5.0": {"Limit": 5.0},
       }.items()},
    "Limit of 0, ConsistentRead yes": ("Query", _query(ConsistentRead="yes", Limit=0), (
        "ValidationException",
        "1 validation error detected: Value at 'Limit' failed to satisfy constraint: "
        "Member must have value greater than or equal to 1"), "owner"),
    "S null value, ConsistentRead yes": ("Query", {
        "KeyConditionExpression": "pk = :own", "ConsistentRead": "yes",
        "ExpressionAttributeValues": {**OWN, ":x": {"S": None}},
    }, ("ValidationException",
        "ExpressionAttributeValues contains invalid value: Supplied AttributeValue is empty, "
        "must contain exactly one of the supported datatypes for key :x"), "owner"),
    "null value, ConsistentRead yes": ("Query", {
        "KeyConditionExpression": "pk = :own", "ConsistentRead": "yes",
        "ExpressionAttributeValues": {**OWN, ":x": None},
    }, ("ValidationException",
        "ExpressionAttributeValues contains invalid value: The supplied Item contains a null "
        "AttributeValue for key :x"), "owner"),
    "Query ConsistentRead on": ("Query", _query(ConsistentRead="on"), SERDE, "denied"),
    "Query ScanIndexForward x": ("Query", _query(ScanIndexForward="x"), SERDE, "denied"),
    "name of another JSON type, ConsistentRead yes": (
        "Query", _query(ExpressionAttributeNames={"#k": 5}, ConsistentRead="yes"), SERDE, "denied"),
    "GetItem ConsistentRead on": ("GetItem", {"Key": KEY, "ConsistentRead": "on"}, SERDE, "denied"),
    "GetItem ConsistentRead x": ("GetItem", {"Key": KEY, "ConsistentRead": "x"}, SERDE, "denied"),
    "GetItem name of another JSON type, ConsistentRead yes": ("GetItem", {
        "Key": KEY, "ProjectionExpression": "#n", "ExpressionAttributeNames": {"#n": 5},
        "ConsistentRead": "yes"}, SERDE, "denied"),
    "GetItem key S 5, ConsistentRead yes": ("GetItem", {
        "Key": {"pk": {"S": 5}, "sk": {"S": "x"}}, "ConsistentRead": "yes"}, SERDE, "denied"),
    "GetItem AttributesToGet string, ConsistentRead yes": ("GetItem", {
        "Key": KEY, "AttributesToGet": "a", "ConsistentRead": "yes"}, SERDE, "denied"),
    "GetItem sk S true, ConsistentRead yes": ("GetItem", {
        "Key": {"pk": {"S": "alice"}, "sk": {"S": True}}, "ConsistentRead": "yes"}, SERDE, "denied"),
    # A member of another JSON type, alone. The owner's answers on the
    # service, measured 2026-12-10 (each twice per run in two runs): a null
    # ConsistentRead, ScanIndexForward or ReturnConsumedCapacity is served
    # (200); a GetItem whose Key is null or absent answers "1 validation error
    # detected: Value null at 'key' failed to satisfy constraint: Member must
    # not be null"; each other row answers SerializationException. A table
    # ARN in another account gets that SerializationException, and
    # AccessDeniedException for the null and Key rows. #1845 tracks the
    # answers that differ.
    **{name: ("Query", _query(**member), SERDE, "denied") for name, member in {
        "ConsistentRead 1": {"ConsistentRead": 1},
        "ConsistentRead 0": {"ConsistentRead": 0},
        "ConsistentRead a list": {"ConsistentRead": [True]},
        "ScanIndexForward 1": {"ScanIndexForward": 1},
        "ScanIndexForward 0": {"ScanIndexForward": 0},
        "ScanIndexForward null": {"ScanIndexForward": None},
        "ReturnConsumedCapacity null": {"ReturnConsumedCapacity": None},
        "ReturnConsumedCapacity 1": {"ReturnConsumedCapacity": 1},
        "Limit string 5": {"Limit": "5"},
        "Limit true": {"Limit": True},
        "ExclusiveStartKey a string": {"ExclusiveStartKey": "x"},
        "Select 1": {"Select": 1},
        "IndexName a number": {"IndexName": 5},
        "FilterExpression a number": {"FilterExpression": 5},
        "ProjectionExpression a number": {"ProjectionExpression": 5},
    }.items()},
    # With no partition key value to read, a ForAllValues fence without a
    # Null guard allows the request on the table, as before this change, so
    # that principal gets the owner's answer there ("no key").
    "KeyConditionExpression a number": ("Query", {
        "KeyConditionExpression": 5, "ExpressionAttributeValues": OWN}, SERDE, "no key"),
    **{f"GetItem {name}": ("GetItem", members, SERDE, others) for name, (members, others) in {
        "ConsistentRead 1": ({"Key": KEY, "ConsistentRead": 1}, "denied"),
        "ConsistentRead 0": ({"Key": KEY, "ConsistentRead": 0}, "denied"),
        "ConsistentRead a list": ({"Key": KEY, "ConsistentRead": [True]}, "denied"),
        "ReturnConsumedCapacity null": ({"Key": KEY, "ReturnConsumedCapacity": None}, "denied"),
        "ReturnConsumedCapacity 1": ({"Key": KEY, "ReturnConsumedCapacity": 1}, "denied"),
        "ProjectionExpression a number": ({"Key": KEY, "ProjectionExpression": 5}, "denied"),
        "name of another JSON type": ({
            "Key": KEY, "ProjectionExpression": "#n", "ExpressionAttributeNames": {"#n": 5}},
            "denied"),
        "Key a string": ({"Key": "x"}, "no key"),
        "Key null": ({"Key": None}, "no key"),
        "no Key": ({}, "no key"),
    }.items()},
}

SEARCH = {"IndexName": "vidx", "SearchVector": [{"N": "0.1"}, {"N": "0.2"}], "TopK": 5,
          "ProjectionExpression": "#n", "ExpressionAttributeNames": {"n": "a"}}
SEARCH_FAULTS = {
    "SearchVectors name key without #": ("SearchVectors", SEARCH, ("ValidationException", BAD_KEY)),
    "SearchVectors TopK of 0 ahead of a name key without #": (
        "SearchVectors", {**SEARCH, "TopK": 0}, ("ValidationException", TOP_K)),
}

# Bodies without a fault the policy decides: the denied principals get
# AccessDeniedException. `pk > :own` is a fault of the key schema, which the
# service reports after the policy decision.
NO_FAULT = {
    "Query without a fault": ("Query", _query()),
    "Query whose key condition shape needs the key schema": (
        "Query", {"KeyConditionExpression": "pk > :own", "ExpressionAttributeValues": OWN}),
    "GetItem without a fault": ("GetItem", {"Key": KEY}),
}


def _answer(client: Any, operation: str, body: dict) -> tuple[int, str, str | None]:
    status, payload = client_post(client, operation, body)
    kind = payload.get("__type", "").rsplit("#", 1)[-1]
    return status, kind, payload.get("message", payload.get("Message"))


class TestFaultBeforeDenial:
    """extenddb only: the principals need users created through the management API."""

    @pytest.fixture(autouse=True)
    def setup(self):
        endpoint = os.environ.get("EXTENDDB_TEST_ENDPOINT", "").strip()
        admin_user = os.environ.get("EXTENDDB_ADMIN_USER", "").strip()
        admin_pass = os.environ.get("EXTENDDB_ADMIN_PASSWORD", "").strip()
        if not endpoint:
            pytest.skip("the principals need the extenddb management API")
        if not admin_user or not admin_pass:
            pytest.fail("MISCONFIGURED: EXTENDDB_ADMIN_USER and EXTENDDB_ADMIN_PASSWORD are required")
        from management_helpers import ManagementClient

        self.endpoint = endpoint
        self.region = os.environ.get("AWS_DEFAULT_REGION", "us-east-1")
        self.mgmt = ManagementClient(endpoint, admin_user, admin_pass)
        self.admin = (admin_user, admin_pass)
        self.account_id = f"{uuid.uuid4().int % 10**12:012d}"
        resp = self.mgmt.create_account(self.account_id, f"fbd-test-{self.account_id}")
        assert resp.status_code == 201, resp.text
        self._users: list[str] = []
        yield
        for u in self._users:
            try:
                self.mgmt.delete_user(self.account_id, u)
            except Exception:
                pass
        self.mgmt.delete_account(self.account_id)

    def _client(self, policy: dict | None) -> Any:
        name = f"fbd-{uuid.uuid4().hex[:8]}"
        resp = self.mgmt.create_user(self.account_id, name, "TestPass123!")
        assert resp.status_code == 201, resp.text
        self._users.append(name)
        resp = self.mgmt.create_access_key(self.account_id, name)
        assert resp.status_code == 201, resp.text
        creds = resp.json()
        if policy is not None:
            resp = self.mgmt.put_user_policy(self.account_id, name, "p", policy)
            assert resp.status_code == 204, resp.text
        return boto3.client(
            "dynamodb", endpoint_url=self.endpoint, region_name=self.region,
            aws_access_key_id=creds["access_key_id"],
            aws_secret_access_key=creds["secret_access_key"],
            verify=False,
            config=BotoConfig(retries={"max_attempts": 0}, parameter_validation=False))

    def _table(self, **extra: Any):
        return scoped_table(self._client(ALLOW_ALL), attribute_definitions=[
            {"AttributeName": "pk", "AttributeType": "S"},
            {"AttributeName": "sk", "AttributeType": "S"}],
            key_schema=[{"AttributeName": "pk", "KeyType": "HASH"},
                        {"AttributeName": "sk", "KeyType": "RANGE"}], **extra)

    def _principals(self, table: str) -> tuple[Any, dict[str, Any]]:
        arn = f"arn:aws:dynamodb:{self.region}:{self.account_id}:table/{table}"
        denied = {"no policy": self._client(None), "Deny": self._client(DENY)}
        for label, condition in FENCES.items():
            denied[label] = self._client({
                "Version": "2012-10-17",
                "Statement": [{
                    "Effect": "Allow", "Action": "dynamodb:*",
                    "Resource": [arn, arn + "/index/*"], "Condition": condition,
                }],
            })
        return self._client(ALLOW_ALL), denied

    @staticmethod
    def _owner_matches(failures: list[str], label: str, got: tuple, expected: tuple) -> None:
        status, kind, msg = got
        want_kind, want_msg = expected
        if status != 400 or kind != want_kind or (want_msg is not None and msg != want_msg):
            failures.append(f"{label} / owner: {status} {kind} {msg}")

    def _check_faults(self, owner: Any, denied: dict[str, Any], rows: dict, tables: dict) -> list:
        failures: list[str] = []
        for where, table in tables.items():
            for row, (operation, members, expected) in rows.items():
                body = {"TableName": table, **members}
                label = f"{row} ({where})"
                got = _answer(owner, operation, body)
                self._owner_matches(failures, label, got, expected)
                for name, client in denied.items():
                    answer = _answer(client, operation, body)
                    if answer != got:
                        failures.append(f"{label} / {name}: {answer}, owner got {got}")
        return failures

    def test_every_principal_gets_the_fault(self):
        with self._table() as table:
            owner, denied = self._principals(table)
            tables = {"table": table, "missing table": f"{table}-missing"}
            failures = self._check_faults(owner, denied, FAULTS, tables)
        assert not failures, "\n".join(failures)

    def test_a_body_without_a_fault_keeps_the_denial(self):
        """The controls: the policy is in force, and a denied principal gets the
        same denial on a table that exists and on one that does not."""
        failures: list[str] = []
        with self._table() as table:
            owner, denied = self._principals(table)
            for row, (operation, members) in NO_FAULT.items():
                status, kind, msg = _answer(owner, operation, {"TableName": table, **members})
                owner_kind = "ValidationException" if "shape" in row else ""
                if (status, kind) != ((400 if owner_kind else 200), owner_kind):
                    failures.append(f"{row} / owner: {status} {kind} {msg}")
                for name, client in denied.items():
                    for where in (table, f"{table}-missing"):
                        status, kind, msg = _answer(
                            client, operation, {"TableName": where, **members})
                        if (status, kind) != (400, "AccessDeniedException"):
                            failures.append(f"{row} ({where}) / {name}: {status} {kind} {msg}")
        assert not failures, "\n".join(failures)

    def test_a_body_with_a_member_the_deserializer_refuses_is_answered_as_before(self):
        failures: list[str] = []
        with self._table() as table:
            owner, denied = self._principals(table)
            for row, (operation, members, (kind, text), others) in UNCHANGED.items():
                for where in (table, f"{table}-missing"):
                    body = {"TableName": where, **members}
                    got = _answer(owner, operation, body)
                    if got[:2] != (400, kind) or text not in (None, got[2]):
                        failures.append(f"{row} ({where}) / owner: {got}")
                    for name, client in denied.items():
                        answer = _answer(client, operation, body)
                        want_denied = others == "denied" or (others == "no key" and not (
                            name == "ForAllValues fence" and where == table))
                        if (answer[1] == "AccessDeniedException") != want_denied or (
                                not want_denied and answer != got):
                            failures.append(f"{row} ({where}) / {name}: {answer}")
        assert not failures, "\n".join(failures)

    def test_a_body_the_service_reads_keeps_the_denial(self):
        failures: list[str] = []
        with self._table() as table:
            _, denied = self._principals(table)
            for row, (operation, members) in SERVICE_READS.items():
                for name, client in denied.items():
                    for where in (table, f"{table}-missing"):
                        status, kind, msg = _answer(
                            client, operation, {"TableName": where, **members})
                        if (status, kind) != (400, "AccessDeniedException"):
                            failures.append(f"{row} ({where}) / {name}: {status} {kind} {msg}")
        assert not failures, "\n".join(failures)

    @pytest.mark.xfail(strict=True, reason="ExtendDB refuses a member the service reads "
                       "(older than this change)")
    @pytest.mark.parametrize("row", list(SERVICE_READS))
    def test_the_owner_is_served_a_body_the_service_reads(self, row):
        operation, members = SERVICE_READS[row]
        with self._table() as table:
            owner = self._client(ALLOW_ALL)
            status, kind, msg = _answer(owner, operation, {"TableName": table, **members})
        assert status == 200, f"{row}: {status} {kind} {msg}"

    def test_a_throttled_table_keeps_the_faults_checked_before_the_decision(self):
        """The server refused an invalid Select and a second condition on one
        key attribute before the IAM decision before this change, so ahead of
        the throttle check, with or without a member the deserializer refuses.
        They stay ahead of it. The service's order of these checks against
        throttling is not measured."""
        owner = self._client(ALLOW_ALL)
        with scoped_table(owner, ProvisionedThroughput={
                "ReadCapacityUnits": 1, "WriteCapacityUnits": 1},
                BillingMode="PROVISIONED") as table:
            body = {"TableName": table, **_query()}
            for _ in range(400):
                if _answer(owner, "Query", body)[0] != 200:
                    break
            assert _answer(owner, "Query", body)[1] == "ProvisionedThroughputExceededException"
            rows = {
                "invalid Select": (_query(Select="BOGUS"), SELECT),
                "two conditions on the partition key": (DUPLICATE, (
                    "Invalid KeyConditionExpression: KeyConditionExpressions must only contain "
                    "one condition per key")),
                **{row: (members, expected[1])
                   for row, (operation, members, expected, _) in UNCHANGED.items()
                   if operation == "Query" and expected[0] == "ValidationException"},
            }
            failures = []
            for row, (members, text) in rows.items():
                got = _answer(owner, "Query", {"TableName": table, **members})
                if got[:2] != (400, "ValidationException") or text not in (None, got[2]):
                    failures.append(f"{row}: {got}")
        assert not failures, "\n".join(failures)

    def test_a_refused_request_is_in_the_latency_segments_as_before(self):
        """A fault the engine found after the decision before this change is in
        the latency segments of ``/metrics``, as an engine error is; one the
        server found before the decision (``Limit`` 0, an invalid ``Select``,
        two conditions on one key attribute, with or without a member the
        deserializer refuses) is not, as before."""
        owner = self._client(ALLOW_ALL)
        undefined = {"TableName": "fbd-missing", "KeyConditionExpression": "pk = :own AND sk = :m",
                     "ExpressionAttributeValues": OWN}
        get = {"TableName": "fbd-missing", "Key": KEY, "ReturnConsumedCapacity": "BOGUS"}
        before = {
            "Limit 0": {"TableName": "fbd-missing", **_query(Limit=0)},
            "invalid Select": {"TableName": "fbd-missing", **_query(Select="BOGUS")},
            "two conditions": {"TableName": "fbd-missing", **DUPLICATE},
            "ConsistentRead yes and invalid Select": {
                "TableName": "fbd-missing", **_query(ConsistentRead="yes", Select="BOGUS")},
        }

        def counts() -> dict:
            resp = requests.get(f"{self.endpoint}/metrics",
                                params={"account_id": self.account_id},
                                auth=self.admin, timeout=10, verify=False)
            assert resp.status_code == 200, resp.text[:200]
            return {op: sum(s["count"] for s in resp.json().get("segments", [])
                            if s["operation"] == op) for op in ("Query", "GetItem")}

        for _ in range(3):
            assert _answer(owner, "Query", undefined)[1] == "ValidationException"
            assert _answer(owner, "GetItem", get)[1] == "ValidationException"
        assert counts() == {"Query": 3, "GetItem": 3}
        for row, body in before.items():
            assert _answer(owner, "Query", body)[1] == "ValidationException", row
            assert counts() == {"Query": 3, "GetItem": 3}, row

    def test_the_select_rules_come_ahead_of_the_index_checks(self):
        """On a table with a global secondary index the Select rules come
        ahead of the ConsistentRead refusal for that index and of the key
        schema check of the index queried (measured 2026-12-10 on such a
        table, each twice per run in two runs)."""
        owner = self._client(ALLOW_ALL)
        index = {"IndexName": "gsi1", "KeySchema": [{"AttributeName": "gpk", "KeyType": "HASH"}],
                 "Projection": {"ProjectionType": "ALL"}}
        on_index = {"IndexName": "gsi1", "KeyConditionExpression": "gpk = :own",
                    "ExpressionAttributeValues": OWN}
        rows = {
            "SPECIFIC_ATTRIBUTES ahead of ConsistentRead on the index": (
                "Query", {**on_index, "Select": "SPECIFIC_ATTRIBUTES", "ConsistentRead": True},
                ("ValidationException", SPECIFIC)),
            "COUNT with a projection ahead of ConsistentRead on the index": (
                "Query", {**on_index, "Select": "COUNT", "ProjectionExpression": "a",
                          "ConsistentRead": True}, ("ValidationException", COUNT)),
            "SPECIFIC_ATTRIBUTES ahead of the index key schema": (
                "Query", _query(IndexName="gsi1", Select="SPECIFIC_ATTRIBUTES"),
                ("ValidationException", SPECIFIC)),
        }
        with scoped_table(owner, attribute_definitions=[
                {"AttributeName": "pk", "AttributeType": "S"},
                {"AttributeName": "gpk", "AttributeType": "S"}],
                GlobalSecondaryIndexes=[index]) as table:
            _, denied = self._principals(table)
            failures = self._check_faults(owner, denied, rows, {"table": table})
        assert not failures, "\n".join(failures)

    def test_search_vectors_fault_comes_before_the_denial(self):
        """The checks read no table, so a table that does not exist serves."""
        owner, denied = self._principals("sv-missing")
        probe = _answer(owner, "SearchVectors", {"TableName": "sv-missing", **SEARCH})
        if probe[2] == SEARCH_NOT_SUPPORTED:
            if expect_vectors():
                pytest.fail(f"EXTENDDB_EXPECT_VECTORS=1 but SearchVectors answered {probe}")
            pytest.skip("this backend does not support SearchVectors")
        failures = self._check_faults(owner, denied, SEARCH_FAULTS, {"missing table": "sv-missing"})
        assert not failures, "\n".join(failures)
