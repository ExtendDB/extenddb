# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""How CreateTable, UpdateTable and RestoreTableFromBackup read and bound a
capacity figure, as Amazon DynamoDB answered in us-east-1 in November and
December 2026.
The SDK cannot send these figures, so the bodies go out as raw signed JSON.
"""

from __future__ import annotations

import os
import re
import uuid

import boto3
import pytest

from conftest import wait_for_active
from raw_signed_request import signed_post

MAX = 9223372036854775807
GUIDE = (
    "Refer to the Amazon DynamoDB Developer Guide for current limits and how "
    "to request higher limits."
)
INVALID = "ValidationException"
LIMIT = "LimitExceededException"


def bounds(value: int, unit: str = "WriteCapacityUnits") -> str:
    return re.escape(f"Given value {value} for {unit} is out of bounds")


def minimum(value: int, path: str = "provisionedThroughput") -> str:
    """DynamoDB's text for the minimum of 1, for a write figure that it read
    as `value`, of the ProvisionedThroughput at `path`."""
    return re.escape(
        f"1 validation error detected: Value '{value}' at "
        f"'{path}.writeCapacityUnits' failed to satisfy "
        "constraint: Member must have value greater than or equal to 1"
    )


def index_name(action: str, name: str, constraint: str) -> str:
    """DynamoDB's text for the index name of the first index update."""
    return re.escape(
        f"1 validation error detected: Value '{name}' at "
        f"'globalSecondaryIndexUpdates.1.member.{action}.indexName' failed to "
        f"satisfy constraint: Member must {constraint}"
    )


SHORT = "have length greater than or equal to 3"


def index(*writes, read=5) -> dict:
    """Indexes `by-label`, `by-1`, ... created beside the table, at `read`
    read units and each of `writes`."""
    return {
        "AttributeDefinitions": [
            {"AttributeName": "pk", "AttributeType": "S"},
            {"AttributeName": "label", "AttributeType": "S"},
        ],
        "GlobalSecondaryIndexes": [{
            "IndexName": "by-label" if n == 0 else f"by-{n}",
            "KeySchema": [{"AttributeName": "label", "KeyType": "HASH"}],
            "Projection": {"ProjectionType": "ALL"},
            "ProvisionedThroughput": {"ReadCapacityUnits": read, "WriteCapacityUnits": write},
        } for n, write in enumerate(writes)],
    }


def index_update(update: dict) -> dict:
    return {"GlobalSecondaryIndexUpdates": [update]}


CREATE_AB = {
    "IndexName": "ab",
    "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
    "Projection": {"ProjectionType": "ALL"},
}

TWO_HASH_KEYS = {
    "KeySchema": [
        {"AttributeName": "pk", "KeyType": "HASH"},
        {"AttributeName": "sk", "KeyType": "HASH"},
    ],
    "AttributeDefinitions": [
        {"AttributeName": "pk", "AttributeType": "S"},
        {"AttributeName": "sk", "AttributeType": "S"},
    ],
}

PER_TABLE = re.escape(
    "The requested WriteCapacityUnits, 1000000000000, is above the per table "
    "maximum for the account in {region}. Per table maximum: {write_max}. "
    + GUIDE
)


def account(requested: int) -> str:
    return (
        re.escape(
            "This request would have caused the WriteCapacityUnits limit to be "
            "exceeded for the account in {region}. Current WriteCapacityUnits "
            "reserved by the account: "
        )
        + r"\d+"
        + re.escape(f". Limit: {{account_write_max}}. Requested: {requested}. " + GUIDE)
    )


ACCOUNT = account(1000000000006)


# Any index over the maximum; the service names any one of them.
PER_INDEX = (
    re.escape("The requested WriteCapacityUnits for index ")
    + r"by-[a-z0-9]+"
    + re.escape(
        f", {MAX}, is above the per index maximum for the account in {{region}}. "
        "Per table maximum: {write_max}. " + GUIDE
    )
)
# The figure the service names here is #2948.
ACCOUNT_READ = (
    re.escape(
        "This request would have caused the ReadCapacityUnits limit to be "
        "exceeded for the account in {region}. Current ReadCapacityUnits "
        "reserved by the account: "
    )
    + r"\d+\. Limit: \d+\. Requested: \d+\. "
    + re.escape(GUIDE)
)

# (operation, table read, table write, members, error, text pattern). The
# members are added to the body: an index created beside the table or a key
# schema on CreateTable, an index update on UpdateTable. UpdateTable goes to a
# table provisioned at 5 and 7, and RestoreTableFromBackup to a backup that
# does not exist. A row with no error creates the table.
ROWS = [
    ("UpdateTable", 5, MAX + 1, None, INVALID, bounds(MAX)),
    ("CreateTable", 5, MAX + 1, None, INVALID, bounds(MAX)),
    ("CreateTable", MAX + 1, 5, None, INVALID, bounds(MAX, "ReadCapacityUnits")),
    ("CreateTable", 10**12 + 1, 5, None, INVALID, bounds(10**12 + 1, "ReadCapacityUnits")),
    ("CreateTable", MAX + 1, 0, None, INVALID, minimum(0)),
    ("CreateTable", 5, -MAX - 2, None, INVALID, minimum(-MAX - 1)),
    ("CreateTable", 5, 5, index(10**12 + 1), LIMIT, ACCOUNT),
    ("UpdateTable", 5, 10**12, None, LIMIT, PER_TABLE),
    ("UpdateTable", 5, 10**12 + 1, None, INVALID, bounds(10**12 + 1)),
    ("CreateTable", 5, 5.5, None, None, None),
    ("RestoreTableFromBackup", 10**12 + 1, 5, None, "BackupNotFoundException",
     r"Backup not found: arn:\S+"),
    # Measured on 2026-11-25: with both figures out of bounds, the read units.
    ("UpdateTable", MAX + 1, MAX + 1, None, INVALID, bounds(MAX, "ReadCapacityUnits")),
    # Measured in December 2026 on a table that does not exist, so these checks
    # come before the table is read: an index name answers before the bound,
    # and the bound before an empty index update.
    ("UpdateTable", 5, 10**12 + 1, index_update({"Delete": {"IndexName": "ab"}}),
     INVALID, index_name("delete", "ab", SHORT)),
    ("UpdateTable", 5, 10**12 + 1, index_update({"Create": CREATE_AB}),
     INVALID, index_name("create", "ab", SHORT)),
    ("UpdateTable", 5, 10**12 + 1, index_update({"Update": {"IndexName": "ab"}}),
     INVALID, index_name("update", "ab", SHORT)),
    ("UpdateTable", 5, 10**12 + 1, index_update({"Delete": {"IndexName": "a$b"}}),
     INVALID, index_name("delete", "a$b", "satisfy regular expression pattern: [a-zA-Z0-9_.-]+")),
    ("UpdateTable", 5, 10**12 + 1, index_update({}), INVALID, bounds(10**12 + 1)),
    # Measured in December 2026: an index figure goes through the same reader, the
    # bound answers before CreateTable's key schema checks, and the minimum
    # before the bound on UpdateTable.
    ("CreateTable", 5, 5, index(0.5), INVALID,
     minimum(0, "globalSecondaryIndexes.1.member.provisionedThroughput")),
    ("CreateTable", 5, 10**12 + 1, TWO_HASH_KEYS, INVALID, bounds(10**12 + 1)),
    ("UpdateTable", MAX + 1, 0, None, INVALID, minimum(0)),
    # Measured on 2026-12-25: the sum of the account's units, the table's and
    # the indexes' wraps past MAX, so the account sentence names the wrapped
    # sum, or the account check passes and the per-index check answers.
    ("CreateTable", 5, 5, index(MAX), LIMIT, PER_INDEX),
    ("CreateTable", 5, 5, index(MAX, MAX, MAX), LIMIT, PER_INDEX),
    ("CreateTable", 5, 5, index(MAX, MAX, 80000), LIMIT, account(80003)),
    # Measured on 2026-12-29 and 2026-12-31: read units do not wrap.
    ("CreateTable", 5, 5, index(5, 5, 5, read=3200000000000000000), LIMIT, ACCOUNT_READ),
]


@pytest.fixture(scope="module")
def target(dynamodb_client):
    """Post a raw body to the target, and the account's write maxima."""
    endpoint = os.environ.get("EXTENDDB_TEST_ENDPOINT", "").strip()
    region = dynamodb_client.meta.region_name
    endpoint = endpoint or f"https://dynamodb.{region}.amazonaws.com/"
    creds = boto3.Session().get_credentials().get_frozen_credentials()

    def post(operation: str, body: dict):
        return signed_post(
            endpoint, creds.access_key, creds.secret_key, region, operation,
            body, creds.token,
        )

    limits = dynamodb_client.describe_limits()
    return (
        post, region, limits["TableMaxWriteCapacityUnits"],
        limits["AccountMaxWriteCapacityUnits"],
    )


@pytest.fixture(scope="module")
def provisioned_table(dynamodb_client):
    name = f"extenddb-test-{uuid.uuid4().hex[:12]}"
    dynamodb_client.create_table(
        TableName=name,
        KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}],
        AttributeDefinitions=[{"AttributeName": "pk", "AttributeType": "S"}],
        BillingMode="PROVISIONED",
        ProvisionedThroughput={"ReadCapacityUnits": 5, "WriteCapacityUnits": 7},
    )
    wait_for_active(dynamodb_client, name)
    yield name
    dynamodb_client.delete_table(TableName=name)


@pytest.mark.parametrize("operation,read,write,members,error,text", ROWS)
def test_capacity_figure(
    dynamodb_client, target, provisioned_table, operation, read, write,
    members, error, text,
):
    post, region, write_max, account_write_max = target
    throughput = {"ReadCapacityUnits": read, "WriteCapacityUnits": write}
    name = f"extenddb-test-{uuid.uuid4().hex[:12]}"
    if operation == "UpdateTable":
        body = {"TableName": provisioned_table, "ProvisionedThroughput": throughput}
    elif operation == "RestoreTableFromBackup":
        arn = dynamodb_client.describe_table(TableName=provisioned_table)["Table"]["TableArn"]
        body = {
            "TargetTableName": name,
            "BackupArn": f"{arn.rsplit('/', 1)[0]}/{name}/backup/01763424000000-1029abcd",
            "BillingModeOverride": "PROVISIONED",
            "ProvisionedThroughputOverride": throughput,
        }
    else:
        body = {
            "TableName": name,
            "BillingMode": "PROVISIONED",
            "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
            "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
            "ProvisionedThroughput": throughput,
        }
    body.update(members or {})
    resp = post(operation, body)
    if error is None:
        assert resp.status_code == 200, resp.text
        wait_for_active(dynamodb_client, name)
        dynamodb_client.delete_table(TableName=name)
        created = resp.json()["TableDescription"]["ProvisionedThroughput"]
        assert (created["ReadCapacityUnits"], created["WriteCapacityUnits"]) == (read, int(write))
        return
    assert resp.status_code == 400, resp.text
    answer = resp.json()
    assert answer["__type"].endswith("#" + error), answer
    message = answer.get("message", answer.get("Message", ""))
    pattern = (
        text.replace(r"\{region\}", re.escape(region))
        .replace(r"\{write_max\}", str(write_max))
        .replace(r"\{account_write_max\}", str(account_write_max))
    )
    assert re.fullmatch(pattern, message), message
    if operation == "UpdateTable":
        table = dynamodb_client.describe_table(TableName=provisioned_table)["Table"]
        assert table["TableStatus"] == "ACTIVE"
        throughput = table["ProvisionedThroughput"]
        assert (throughput["ReadCapacityUnits"], throughput["WriteCapacityUnits"]) == (5, 7)


def zero(unit: str = "write") -> str:
    """DynamoDB's text for the minimum of 1, for a figure it read as 0."""
    return re.escape(
        f"1 validation error detected: Value '0' at "
        f"'provisionedThroughput.{unit}CapacityUnits' failed to satisfy "
        "constraint: Member must have value greater than or equal to 1"
    )


Z400 = "1" + "0" * 400


def long_token(sign: str, zeros: int, length: int) -> str:
    """A token of `length` characters with integer part 0 and `zeros` zeros
    at the start of its fraction."""
    head = f"{sign}0.{'0' * zeros}1"
    return head + "0" * (length - len(head) - 4) + "e400"


def long_int(head: str, length: int) -> str:
    """A token of `length` characters, `head` padded with zeros, with the
    exponent 2147483647."""
    return head + "0" * (length - len(head) - 11) + "e2147483647"


# (read token, write token, error, text pattern) for UpdateTable on a table
# that does not exist, written as raw JSON because json.dumps cannot write a
# number past the float range. Measured in us-east-1 on 2026-12-25 and
# 2026-12-28, each request twice: past the float range the service reads the
# largest figure of the token's sign, or 0 once the value's exponent reaches
# 2147483647, and refuses a written exponent past 2147483647. Measured on
# 2026-12-29: a token over 100 characters with integer part 0 and 23 zeros or
# more at the start of its fraction reads as 0. Measured on 2026-12-30: a
# token over 100 characters, counted as sent, with a nonzero integer part
# reads 0 from 2147483648.
RAW_ROWS = [
    ("5", "1e400", INVALID, bounds(MAX)),
    ("5", "1E400", INVALID, bounds(MAX)),
    ("5", Z400, INVALID, bounds(MAX)),
    ("5", Z400 + ".5", INVALID, bounds(MAX)),
    ("5", "1.7976931348623158e308", INVALID, bounds(MAX)),
    ("5", "0.1e2147483647", INVALID, bounds(MAX)),
    ("5", "-1e400", INVALID, minimum(-MAX - 1)),
    ("5", "-" + Z400, INVALID, minimum(-MAX - 1)),
    ("5", "1e2147483647", INVALID, zero()),
    ("5", "10e2147483646", INVALID, zero()),
    ("10e2147483646", "5", INVALID, zero("read")),
    ("1e400", "1e400", INVALID, bounds(MAX, "ReadCapacityUnits")),
    ("5", long_token("", 23, 101), INVALID, zero()),
    ("5", long_token("-", 23, 101), INVALID, zero()),
    ("5", long_token("", 23, 100), INVALID, bounds(MAX)),
    ("5", long_token("", 22, 101), INVALID, bounds(MAX)),
    ("5", long_token("-", 23, 100), INVALID, minimum(-MAX - 1)),
    # Leading zeros count toward the length.
    ("5", long_token("-0", 23, 101), INVALID, zero()),
    ("5", long_token("0", 23, 100), INVALID, bounds(MAX)),
    # Over 100 characters a nonzero integer part reads 0 one exponent later.
    ("5", long_int("1.", 101), INVALID, bounds(MAX)),
    ("5", long_int("1.", 100), INVALID, zero()),
    ("5", long_int("01.", 101), INVALID, bounds(MAX)),
    # The service adds the message "Bad number format" (#2927).
    ("5", "1e2147483648", "SerializationException", r"(Bad number format)?"),
    ("5", "+1e400", "SerializationException", ""),
]


@pytest.mark.parametrize("read,write,error,text", RAW_ROWS)
def test_capacity_figure_past_the_float_range(target, read, write, error, text):
    post = target[0]
    body = (
        '{"TableName":"extenddb-test-missing-1564","ProvisionedThroughput":'
        f'{{"ReadCapacityUnits":{read},"WriteCapacityUnits":{write}}}}}'
    )
    resp = post("UpdateTable", body.encode())
    assert resp.status_code == 400, resp.text
    answer = resp.json()
    assert answer["__type"].endswith("#" + error), answer
    message = answer.get("message", answer.get("Message", ""))
    assert re.fullmatch(text, message), message


# Bodies that repeat a member name beside a figure past the float range, as
# (members after TableName). Measured in us-east-1 on 2026-12-29, each request
# twice: the service refuses each with "Duplicate key found in payload" (#1844).
PT = '"ProvisionedThroughput":{"ReadCapacityUnits":1e400,"WriteCapacityUnits":7}'
REPEATS = [
    '"ProvisionedThroughput":{"ReadCapacityUnits":1e400,"ReadCapacityUnits":6,"WriteCapacityUnits":7}',
    '"ProvisionedThroughput":{"ReadCapacityUnits":6,"ReadCapacityUnits":1e400,"WriteCapacityUnits":7}',
    '"ProvisionedThroughput":{"ReadCapacityUnits":1e400,"Read\\u0043apacityUnits":6,"WriteCapacityUnits":7}',
    PT + "," + PT.replace("1e400", "6"),
    PT + ',"StreamSpecification":{"StreamEnabled":false,"StreamEnabled":false}',
]


@pytest.mark.parametrize("members", REPEATS)
def test_a_repeated_member_beside_a_figure_past_the_float_range_is_refused(
    dynamodb_client, target, provisioned_table, members,
):
    post = target[0]
    resp = post("UpdateTable", f'{{"TableName":"{provisioned_table}",{members}}}'.encode())
    assert resp.status_code == 400, resp.text
    answer = resp.json()
    assert answer["__type"].endswith("#SerializationException"), answer
    message = answer.get("message", answer.get("Message", ""))
    assert re.fullmatch(r"(Duplicate key found in payload)?", message), message
    table = dynamodb_client.describe_table(TableName=provisioned_table)["Table"]
    throughput = table["ProvisionedThroughput"]
    assert (throughput["ReadCapacityUnits"], throughput["WriteCapacityUnits"]) == (5, 7)
