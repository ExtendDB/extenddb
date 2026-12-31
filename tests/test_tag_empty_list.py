# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""TagResource and UntagResource with no tags or no tag keys (#1237).

The service refuses a ``Tags`` or ``TagKeys`` list that is empty, absent or
null. On a table ARN all three get ``Atleast one Tag needs to be provided as
Input.`` (``Tag Key`` on UntagResource) after the ARN prefix, resource kind
and account checks, and before the IAM decision, a bad table segment, the
region and the table lookup. On a stream ARN the IAM decision comes first. An
empty list then gets the same text after the region check, and an absent or
null list gets ``Value null at 'tags'`` (``'tagKeys'``) ahead of the region
check. Every expected response here was measured against DynamoDB in
us-east-1 on 2026-12-24, each request twice with the same answer.

REQ-TEST-001
"""

from __future__ import annotations

import os
import uuid

import boto3
import botocore.config
import pytest

from conftest import _is_real_dynamodb, scoped_table, wait_for_active
from raw_signed_request import client_post

EMPTY = {
    "TagResource": "Atleast one Tag needs to be provided as Input.",
    "UntagResource": "Atleast one Tag Key needs to be provided as Input.",
}
NULL = {
    "TagResource": (
        "1 validation error detected: Value null at 'tags' failed to satisfy "
        "constraint: Member must not be null"
    ),
    "UntagResource": (
        "1 validation error detected: Value null at 'tagKeys' failed to satisfy "
        "constraint: Member must not be null"
    ),
}
MEMBER = {"TagResource": "Tags", "UntagResource": "TagKeys"}
LABEL = "2020-01-01T00:00:00.000"


def with_field(arn: str, index: int, value: str) -> str:
    fields = arn.split(":", 5)
    fields[index] = value
    return ":".join(fields)


@pytest.fixture(scope="module")
def table(dynamodb_client):
    with scoped_table(
        dynamodb_client,
        StreamSpecification={"StreamEnabled": True, "StreamViewType": "KEYS_ONLY"},
    ) as name:
        desc = dynamodb_client.describe_table(TableName=name)["Table"]
        arn = desc["TableArn"]
        region = arn.split(":")[3]
        account = arn.split(":")[4]
        yield {
            "arn": arn,
            "stream": desc["LatestStreamArn"],
            "name": name,
            "other_region": "eu-west-1" if region != "eu-west-1" else "us-west-2",
            "other_account": "111111111111" if account != "111111111111" else "222222222222",
        }


def body(operation: str, arn: str, form: str) -> dict:
    out = {"ResourceArn": arn}
    if form == "empty":
        out[MEMBER[operation]] = []
    elif form == "null":
        out[MEMBER[operation]] = None
    return out


def answer(client, operation: str, request: dict) -> tuple[int, str, str]:
    status, resp = client_post(client, operation, request)
    kind = resp.get("__type", "").rsplit("#", 1)[-1]
    return status, kind, resp.get("message") or resp.get("Message", "")


# (row, ARN builder, answer per list form: "empty" or "missing" for "EMPTY",
# "NULL", or an exact (type, message) pair)
TABLE_ARNS = [
    ("table", lambda t: t["arn"]),
    ("absent-table", lambda t: t["arn"].replace(t["name"], f"absent-{uuid.uuid4().hex[:8]}")),
    ("other-region-table", lambda t: with_field(t["arn"], 3, t["other_region"])),
    ("bad-table-segment", lambda t: t["arn"].replace(t["name"], "a!b")),
    ("long-table-arn", lambda t: t["arn"] + "x" * 1300),
    ("s3-service", lambda t: with_field(t["arn"], 2, "s3")),
    ("aws-cn-partition", lambda t: with_field(t["arn"], 1, "aws-cn")),
]
OPERATIONS = ["TagResource", "UntagResource"]
FORMS = ["empty", "absent", "null"]


@pytest.mark.parametrize("operation", OPERATIONS)
@pytest.mark.parametrize("form", FORMS)
@pytest.mark.parametrize("row,arn", TABLE_ARNS, ids=[r[0] for r in TABLE_ARNS])
def test_a_table_arn_with_no_tags_is_refused(
    dynamodb_client, table, operation, form, row, arn
):
    got = answer(dynamodb_client, operation, body(operation, arn(table), form))
    assert got == (400, "ValidationException", EMPTY[operation])


STREAM_ARNS = [
    ("stream", lambda t: t["stream"], "EMPTY", "NULL"),
    ("unknown-label", lambda t: f"{t['arn']}/stream/{LABEL}", "EMPTY", "NULL"),
    ("other-region-stream", lambda t: with_field(t["stream"], 3, t["other_region"]), "Invalid StreamArn", "NULL"),
    ("absent-table-stream", lambda t: t["arn"].replace(t["name"], f"absent-{uuid.uuid4().hex[:8]}")
     + f"/stream/{LABEL}", "EMPTY", "NULL"),
    ("bad-table-segment-stream", lambda t: t["arn"].replace(t["name"], "a!b") + f"/stream/{LABEL}",
     "Invalid StreamArn", "NULL"),
    ("nul-label-stream", lambda t: t["stream"] + "\u0000", "Invalid StreamArn", "NULL"),
]


@pytest.mark.parametrize("operation", OPERATIONS)
@pytest.mark.parametrize("form", FORMS)
@pytest.mark.parametrize("row,arn,empty,missing", STREAM_ARNS, ids=[r[0] for r in STREAM_ARNS])
def test_a_stream_arn_with_no_tags_is_refused(
    dynamodb_client, table, operation, form, row, arn, empty, missing
):
    expected = empty if form == "empty" else missing
    message = {"EMPTY": EMPTY, "NULL": NULL}.get(expected, {}).get(operation, expected)
    got = answer(dynamodb_client, operation, body(operation, arn(table), form))
    assert got == (400, "ValidationException", message)


EARLIER_ARN_CHECKS = [
    ("not-an-arn", lambda t: "foo", "ValidationException",
     "One or more parameter values were invalid: ARNs must start with 'arn:': foo"),
    ("index", lambda t: f"{t['arn']}/index/x", "ValidationException",
     "One or more parameter values were invalid: Invalid resource arn provided, only table "
     "or stream is accepted. Provided resource arn: {arn}"),
    ("other-account-table", lambda t: with_field(t["arn"], 4, t["other_account"]),
     "AccessDeniedException", "Access is denied"),
    ("other-account-stream", lambda t: with_field(t["stream"], 4, t["other_account"]),
     "AccessDeniedException", "Access is denied"),
]


@pytest.mark.parametrize("operation", OPERATIONS)
@pytest.mark.parametrize("form", FORMS)
@pytest.mark.parametrize("row,arn,kind,message", EARLIER_ARN_CHECKS, ids=[r[0] for r in EARLIER_ARN_CHECKS])
def test_an_earlier_arn_check_comes_first(
    dynamodb_client, table, operation, form, row, arn, kind, message
):
    value = arn(table)
    got = answer(dynamodb_client, operation, body(operation, value, form))
    assert got == (400, kind, message.format(arn=value))


# Another account's ARN with a bad table segment or label: the service denies
# access for every list form (measured 2026-12-27, each request twice). On a
# table ARN ExtendDB denies access too. On a stream ARN the gate's earlier
# answer stands until the account check comes first (#2817, #2866), so
# ExtendDB keeps `Invalid StreamArn`, never the empty-list or null-list text.
# `None` marks a row where ExtendDB gives the service's answer.
FOREIGN_BAD_ARNS = [
    ("table", lambda t: with_field(t["arn"], 4, t["other_account"]).replace(t["name"], "a!b"),
     None),
    ("stream-segment",
     lambda t: with_field(t["arn"], 4, t["other_account"]).replace(t["name"], "a!b") + f"/stream/{LABEL}",
     "Invalid StreamArn"),
    ("stream-nul-label", lambda t: with_field(t["stream"], 4, t["other_account"]) + "\u0000",
     "Invalid StreamArn"),
    ("stream-segment-other-region",
     lambda t: with_field(with_field(t["arn"], 4, t["other_account"]), 3, t["other_region"])
     .replace(t["name"], "a!b") + f"/stream/{LABEL}", "Invalid StreamArn"),
]


@pytest.mark.parametrize("operation", OPERATIONS)
@pytest.mark.parametrize("form", FORMS)
@pytest.mark.parametrize("row,arn,extenddb", FOREIGN_BAD_ARNS, ids=[r[0] for r in FOREIGN_BAD_ARNS])
def test_another_accounts_bad_arn_never_gets_the_empty_list_text(
    dynamodb_client, table, operation, form, row, arn, extenddb
):
    status, kind, message = answer(dynamodb_client, operation, body(operation, arn(table), form))
    assert status == 400
    if _is_real_dynamodb() or extenddb is None:
        assert (kind, message) == ("AccessDeniedException", "Access is denied")
    else:
        assert kind == "ValidationException"
        assert message.startswith(extenddb)


def test_a_just_deleted_table_reports_the_empty_list(dynamodb_client):
    name = f"extenddb-test-{uuid.uuid4().hex[:12]}"
    dynamodb_client.create_table(
        TableName=name, BillingMode="PAY_PER_REQUEST",
        AttributeDefinitions=[{"AttributeName": "pk", "AttributeType": "S"}],
        KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}],
        StreamSpecification={"StreamEnabled": True, "StreamViewType": "KEYS_ONLY"},
    )
    wait_for_active(dynamodb_client, name)
    desc = dynamodb_client.delete_table(TableName=name)["TableDescription"]
    for operation in OPERATIONS:
        for form in FORMS:
            got = answer(dynamodb_client, operation, body(operation, desc["TableArn"], form))
            assert got == (400, "ValidationException", EMPTY[operation]), form
            expected = EMPTY if form == "empty" else NULL
            got = answer(dynamodb_client, operation, body(operation, desc["LatestStreamArn"], form))
            assert got == (400, "ValidationException", expected[operation]), form


# Another JSON type is left to the request parse (the message texts are
# another issue).
@pytest.mark.parametrize(("operation", "value"), [("TagResource", {}), ("UntagResource", "k")])
@pytest.mark.parametrize("kind", ["arn", "stream"])
def test_a_list_of_another_json_type_is_a_serialization_error(
    dynamodb_client, table, operation, value, kind
):
    got = answer(dynamodb_client, operation, {"ResourceArn": table[kind], MEMBER[operation]: value})
    assert got[:2] == (400, "SerializationException")


# A caller with no policy: the service answers a table ARN's empty list before
# the IAM decision and a stream ARN's after it (measured 2026-12-24 with a role
# allowed only reads). ExtendDB only: the principal is made with the
# management API.


@pytest.fixture(scope="module")
def denied():
    if _is_real_dynamodb():
        pytest.skip("needs the ExtendDB management API")
    from management_helpers import ManagementClient

    endpoint = os.environ["EXTENDDB_TEST_ENDPOINT"]
    mgmt = ManagementClient(endpoint, os.environ["EXTENDDB_ADMIN_USER"],
                            os.environ["EXTENDDB_ADMIN_PASSWORD"])
    account = f"{uuid.uuid4().int % 10**12:012d}"
    assert mgmt.create_account(account, f"test-{account}").status_code == 201
    name = f"u-{uuid.uuid4().hex[:8]}"
    assert mgmt.create_user(account, name, "Pass123!").status_code == 201
    keys = mgmt.create_access_key(account, name).json()
    kwargs = {}
    if endpoint.startswith("https://"):
        kwargs["verify"] = os.environ.get("EXTENDDB_CA_CERT") or False
    client = boto3.client(
        "dynamodb", endpoint_url=endpoint, region_name=os.environ.get("AWS_DEFAULT_REGION", "us-east-1"),
        aws_access_key_id=keys["access_key_id"], aws_secret_access_key=keys["secret_access_key"],
        config=botocore.config.Config(parameter_validation=False, retries={"max_attempts": 0}),
        **kwargs,
    )
    yield client, account
    mgmt.delete_user(account, name)
    mgmt.delete_account(account)


@pytest.mark.parametrize("operation", OPERATIONS)
@pytest.mark.parametrize("form", FORMS)
def test_a_denied_caller_gets_the_table_arn_refusal(denied, operation, form):
    client, account = denied
    region = client.meta.region_name
    arn = f"arn:aws:dynamodb:{region}:{account}:table/t1237"
    for value in (arn, arn.replace("t1237", "a!b")):
        assert answer(client, operation, body(operation, value, form)) == (
            400, "ValidationException", EMPTY[operation])


@pytest.mark.parametrize("operation", OPERATIONS)
@pytest.mark.parametrize("form", FORMS)
def test_a_denied_caller_gets_the_policy_answer_on_a_stream_arn(denied, operation, form):
    client, account = denied
    region = client.meta.region_name
    arn = f"arn:aws:dynamodb:{region}:{account}:table/t1237/stream/{LABEL}"
    status, kind, _ = answer(client, operation, body(operation, arn, form))
    assert (status, kind) == (400, "AccessDeniedException")
