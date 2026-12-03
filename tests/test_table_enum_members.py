# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""CreateTable and UpdateTable refuse members outside their sets.

Measured against Amazon DynamoDB in us-east-1 on 13 and 14 Nov 2026, and
beside another such member or a member of the wrong JSON type on 17 and 18
Nov and 2 Dec 2026. The TableClass and SSESpecification rows were measured on
13, 14 and 18 Nov 2026. Each request went out twice with the same answer.

- The service answers ``ValidationException`` with the enum text, the member
  path and the set in its own order, at most ten faults.
- A member of the wrong JSON type answers ``SerializationException`` first,
  and so does a structure written as a JSON array or an enum written as an
  object.
  Its text there, such as "Unexpected field type", is not the text ExtendDB
  sends, so these rows check the exception only. The UpdateTable
  SSESpecification rows check the text too.
- A TableClass outside its set gets the service's own sentence. A member of
  the wrong JSON type and a table name of a bad length or a bad character
  answer ahead of it, on CreateTable and on UpdateTable.
  It answers ahead of every member fault.
- CreateTable refuses an SSEType outside its set and a KMSMasterKeyId of
  more than 2048 characters with the other member faults. After them it
  refuses an SSESpecification whose members do not go together.
  It reads an Enabled written as a string as the service's UpdateTable
  reads one, and records that boolean. No CreateTable with such a string
  was sent to the service, so those rows do not run against it.
- On a table created without an SSESpecification or with KMS, UpdateTable
  refuses the SSESpecification rows below with the sentences CreateTable
  uses. A specification without Enabled that names SSEType or
  KMSMasterKeyId is read as one with Enabled true, and a null Enabled counts
  as absent. An Enabled written as a string is read as a boolean: "true",
  "t", "yes", "y" and "1" in any ASCII case as true, and "false", "f",
  "no", "n" and "0" as false. Another string, and an Enabled of another
  JSON type, get SerializationException.
  Enabled false on a table created without an SSESpecification gets a
  sentence of its own, after the table lookup. The table keeps its
  SSEDescription.
- UpdateTable refuses before it looks up the table. After a refused
  CreateTable no table exists. After a refused UpdateTable the table has no
  stream, and the same UpdateTable with ``NEW_IMAGE`` enables one.

The bodies go out as written, through ``raw_signed_request.signed_post``,
because the SDK checks a member's JSON type before it sends a request.
"""

from __future__ import annotations

import os

import boto3
import pytest

from conftest import _is_real_dynamodb, wait_for_active, wait_for_deleted
from raw_signed_request import signed_post

REGION = os.environ.get("AWS_DEFAULT_REGION", "us-east-1")
SERIALIZATION = "SerializationException"
NOT_FOUND = "ResourceNotFoundException"
PROJECTION_SET = "[ALL, INCLUDE, KEYS_ONLY]"
VIEW_SET = "[OLD_IMAGE, KEYS_ONLY, NEW_AND_OLD_IMAGES, NEW_IMAGE]"
SSE_SET = "[AES256, KMS]"
SSE_TYPE = "sSESpecification.sSEType"
TABLE_CLASS = ("Invalid table-class parameter provided. Please try again with a valid "
               "table-class value: [STANDARD, STANDARD_INFREQUENT_ACCESS].")
ONE = "1 validation error detected: "


def _clause(value: str, path: str, constraint: str) -> str:
    return f"Value '{value}' at '{path}' failed to satisfy constraint: {constraint}"


def _refused(value: str, path: str, values: str) -> str:
    return ONE + _clause(value, path, f"Member must satisfy enum value set: {values}")


def _too_long(value: str, path: str, most: int) -> str:
    return ONE + _clause(value, path, f"Member must have length less than or equal to {most}")


def _both(first: str, second: str) -> str:
    """The faults of two texts with one fault each, in that order."""
    return f"2 validation errors detected: {first.removeprefix(ONE)}; {second.removeprefix(ONE)}"


def _invalid(reason: str) -> str:
    return f"One or more parameter values were invalid: {reason}"


def _projection(value: str, member: str) -> str:
    return _refused(value, f"{member}.projection.projectionType", PROJECTION_SET)


def _view(value: str) -> str:
    return _refused(value, "streamSpecification.streamViewType", VIEW_SET)


def _defs(*names: str) -> list:
    return [{"AttributeName": n, "AttributeType": "S"} for n in names]


def _index(name: str, attr: str, projection: str) -> dict:
    return {
        "IndexName": name,
        "KeySchema": [{"AttributeName": attr, "KeyType": "HASH"}],
        "Projection": {"ProjectionType": projection},
    }


def _stream(enabled: bool, view: str) -> dict:
    return {"StreamEnabled": enabled, "StreamViewType": view}


HASH = [{"AttributeName": "pk", "KeyType": "HASH"}]
TABLE = {"AttributeDefinitions": _defs("pk", "g"), "KeySchema": HASH,
         "BillingMode": "PAY_PER_REQUEST"}
BAD_GSI = [_index("gsi", "g", "EVERY_ATTRIBUTE")]
BAD_CREATE = [{"Create": _index("gsi", "g", "ALL_ATTRIBUTES")}]
LSI = {
    "IndexName": "lsi",
    "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"},
                  {"AttributeName": "l", "KeyType": "RANGE"}],
    "Projection": {"ProjectionType": "INCLUDES"},
}
GSI_FAULT = _projection("EVERY_ATTRIBUTE", "globalSecondaryIndexes.1.member")
CREATE_FAULT = _projection("ALL_ATTRIBUTES", "globalSecondaryIndexUpdates.1.member.create")

# (id, operation, body without TableName, the answer's message or SERIALIZATION).
# UpdateTable rows name a table that does not exist.
ROWS = [
    ("ct-gsi", "CreateTable", {**TABLE, "GlobalSecondaryIndexes": BAD_GSI}, GSI_FAULT),
    ("ct-second-gsi", "CreateTable",
     {**TABLE, "AttributeDefinitions": _defs("pk", "g", "l"),
      "GlobalSecondaryIndexes": [_index("gsi", "g", "ALL"),
                                 _index("gsi2", "l", "keys_only")]},
     _projection("keys_only", "globalSecondaryIndexes.2.member")),
    ("ct-lsi", "CreateTable",
     {**TABLE, "AttributeDefinitions": _defs("pk", "sk", "l"),
      "KeySchema": HASH + [{"AttributeName": "sk", "KeyType": "RANGE"}],
      "LocalSecondaryIndexes": [LSI]},
     _projection("INCLUDES", "localSecondaryIndexes.1.member")),
    ("ut-gsi-create", "UpdateTable",
     {"AttributeDefinitions": _defs("g"), "GlobalSecondaryIndexUpdates": BAD_CREATE},
     CREATE_FAULT),
    ("ct-stream-disabled", "CreateTable",
     {**TABLE, "StreamSpecification": _stream(False, "NEW_IMAGES")}, _view("NEW_IMAGES")),
    ("ct-stream-enabled", "CreateTable",
     {**TABLE, "StreamSpecification": _stream(True, "NEW_IMAGES")}, _view("NEW_IMAGES")),
    # Two members outside their sets (measured 17 Nov 2026). The service lists
    # the GSIs, then the stream view type, then the LSIs, and on UpdateTable
    # the Create entries, then the stream view type.
    ("ct-two-gsis", "CreateTable",
     {**TABLE, "AttributeDefinitions": _defs("pk", "g", "l"),
      "GlobalSecondaryIndexes": BAD_GSI + [_index("gsi2", "l", "keys_only")]},
     _both(GSI_FAULT, _projection("keys_only", "globalSecondaryIndexes.2.member"))),
    ("ct-gsi-stream", "CreateTable",
     {**TABLE, "GlobalSecondaryIndexes": BAD_GSI,
      "StreamSpecification": _stream(True, "NEW_IMAGES")},
     _both(GSI_FAULT, _view("NEW_IMAGES"))),
    ("ct-gsi-lsi", "CreateTable",
     {**TABLE, "AttributeDefinitions": _defs("pk", "sk", "g", "l"),
      "KeySchema": HASH + [{"AttributeName": "sk", "KeyType": "RANGE"}],
      "GlobalSecondaryIndexes": BAD_GSI, "LocalSecondaryIndexes": [LSI]},
     _both(GSI_FAULT, _projection("INCLUDES", "localSecondaryIndexes.1.member"))),
    ("ut-gsi-create-stream", "UpdateTable",
     {"AttributeDefinitions": _defs("g"), "GlobalSecondaryIndexUpdates": BAD_CREATE,
      "StreamSpecification": _stream(True, "NEW_IMAGES")},
     _both(CREATE_FAULT, _view("NEW_IMAGES"))),
    ("ut-two-gsi-creates", "UpdateTable",
     {"AttributeDefinitions": _defs("g", "l"),
      "GlobalSecondaryIndexUpdates": BAD_CREATE + [{"Create": _index("gsi2", "l", "keys_only")}]},
     _both(CREATE_FAULT,
           _projection("keys_only", "globalSecondaryIndexUpdates.2.member.create"))),
    # The stream view type comes ahead of the LSIs (measured 17 Nov 2026 in
    # bodies with four faults, and 30 Nov 2026 with these two).
    ("ct-lsi-stream", "CreateTable",
     {**TABLE, "AttributeDefinitions": _defs("pk", "sk", "l"),
      "KeySchema": HASH + [{"AttributeName": "sk", "KeyType": "RANGE"}],
      "LocalSecondaryIndexes": [{**LSI, "Projection": {"ProjectionType": "keys_only"}}],
      "StreamSpecification": _stream(True, "new_image")},
     _both(_view("new_image"), _projection("keys_only", "localSecondaryIndexes.1.member"))),
    # The service lists the first ten faults, and its count says 10 (measured
    # 2 Dec 2026 with twelve).
    ("ut-twelve-gsi-creates", "UpdateTable",
     {"AttributeDefinitions": _defs(*(f"g{i}" for i in range(1, 13))),
      "GlobalSecondaryIndexUpdates": [{"Create": _index(f"gsi{i}", f"g{i}", f"P{i}")}
                                      for i in range(1, 13)]},
     "10 validation errors detected: " + "; ".join(
         _projection(f"P{i}", f"globalSecondaryIndexUpdates.{i}.member.create").removeprefix(ONE)
         for i in range(1, 11))),
] + [
    (f"ut-stream-{view or 'empty'}", "UpdateTable",
     {"StreamSpecification": _stream(True, view)}, _view(view))
    for view in ("NEW_AND_OLD_IMAGE", "keys_only", "", "TOTAL")
] + [
    # A member of the wrong JSON type answers first.
    ("ct-defs", "CreateTable",
     {**TABLE, "AttributeDefinitions": "x", "GlobalSecondaryIndexes": BAD_GSI},
     SERIALIZATION),
    ("ct-tags", "CreateTable",
     {**TABLE, "GlobalSecondaryIndexes": BAD_GSI, "Tags": "x"}, SERIALIZATION),
    ("ut-defs", "UpdateTable",
     {"AttributeDefinitions": "x", "GlobalSecondaryIndexUpdates": BAD_CREATE},
     SERIALIZATION),
    # ReplicaUpdates holds objects (measured 25 Nov 2026). The service's text
    # here is "Unexpected value type in payload".
    ("ut-replica-update-string", "UpdateTable", {"ReplicaUpdates": ["x"]}, SERIALIZATION),
    ("ut-replica-updates", "UpdateTable",
     {"AttributeDefinitions": _defs("g"), "GlobalSecondaryIndexUpdates": BAD_CREATE,
      "ReplicaUpdates": "x"},
     SERIALIZATION),
] + [
    # Beside a refused value, a structure written as a JSON array and an enum
    # written as an object also answer first (measured 18 Nov 2026, and on
    # UpdateTable 2 Dec 2026).
    (f"{row_id}-beside-a-refused-value", op, members, SERIALIZATION)
    for row_id, op, members in [
        ("ct-tags-array", "CreateTable",
         {**TABLE, "GlobalSecondaryIndexes": BAD_GSI, "Tags": [["k", "v"]]}),
        ("ct-key-schema-array", "CreateTable",
         {**TABLE, "GlobalSecondaryIndexes": BAD_GSI, "KeySchema": [["pk", "HASH"]]}),
        ("ct-sse-array", "CreateTable",
         {**TABLE, "GlobalSecondaryIndexes": BAD_GSI, "SSESpecification": [True]}),
        ("ct-stream-array", "CreateTable",
         {**TABLE, "GlobalSecondaryIndexes": BAD_GSI,
          "StreamSpecification": [True, "NEW_IMAGE"]}),
        ("ct-throughput-array", "CreateTable",
         {**TABLE, "GlobalSecondaryIndexes": BAD_GSI, "ProvisionedThroughput": [5, 5]}),
        ("ct-projection-object", "CreateTable",
         {**TABLE, "AttributeDefinitions": _defs("pk", "g", "l"),
          "GlobalSecondaryIndexes": BAD_GSI + [
              {**_index("gsi2", "l", "ALL"), "Projection": {"ProjectionType": {"ALL": None}}}]}),
        ("ct-view-tags-array", "CreateTable",
         {**TABLE, "StreamSpecification": _stream(True, "NEW_IMAGES"), "Tags": [["k", "v"]]}),
        ("ut-throughput-array", "UpdateTable",
         {"AttributeDefinitions": _defs("g"), "GlobalSecondaryIndexUpdates": BAD_CREATE,
          "ProvisionedThroughput": [5, 5]}),
        ("ut-view-throughput-array", "UpdateTable",
         {"StreamSpecification": _stream(True, "x"), "ProvisionedThroughput": [1, 1]}),
        ("ut-defs-array", "UpdateTable",
         {"AttributeDefinitions": [["g", "S"]], "GlobalSecondaryIndexUpdates": BAD_CREATE}),
        ("ut-view-sse-array", "UpdateTable",
         {"StreamSpecification": _stream(True, "x"), "SSESpecification": [True]}),
        ("ut-view-billing-object", "UpdateTable",
         {"StreamSpecification": _stream(True, "x"), "BillingMode": {"PROVISIONED": None}}),
        ("ut-view-projection-object", "UpdateTable",
         {"StreamSpecification": _stream(True, "x"), "AttributeDefinitions": _defs("g"),
          "GlobalSecondaryIndexUpdates": [
              {"Create": {**_index("gsi", "g", "ALL"),
                          "Projection": {"ProjectionType": {"ALL": None}}}}]}),
    ]
]

# A TableClass or an SSESpecification the service refuses. PLAIN is the
# table keyed on pk alone. The rows with "name" in their id send their own
# TableName.
PLAIN = {**TABLE, "AttributeDefinitions": _defs("pk")}
SSE_BOGUS = _refused("BOGUS", SSE_TYPE, SSE_SET)
KEY_2049 = "k" * 2049
KEY_FAULT = _too_long(KEY_2049, "sSESpecification.kMSMasterKeyId", 2048)
NAME_256 = "t" * 256
KMS_REQUIRED = _invalid("SSEType KMS is required if KMSMasterKeyId is specified")


def _sse(**spec) -> dict:
    return {**PLAIN, "SSESpecification": spec}


ROWS += [
    ("ct-sse-aes256", "CreateTable", _sse(Enabled=True, SSEType="AES256"),
     _invalid("SSEType AES256 is not supported")),
    ("ct-sse-bogus", "CreateTable", _sse(Enabled=True, SSEType="BOGUS"), SSE_BOGUS),
    ("ct-sse-aes", "CreateTable", _sse(Enabled=True, SSEType="AES"),
     _refused("AES", SSE_TYPE, SSE_SET)),
    ("ct-sse-type-disabled", "CreateTable", _sse(Enabled=False, SSEType="KMS"),
     _invalid("SSEType can not be specified if Enabled is false")),
    ("ct-sse-key-without-type", "CreateTable",
     _sse(Enabled=True, KMSMasterKeyId="alias/no-such-key"), KMS_REQUIRED),
    ("ct-sse-key-disabled", "CreateTable",
     _sse(Enabled=False, KMSMasterKeyId="alias/no-such-key"),
     _invalid("KMSMasterKeyId can not be specified if Enabled is false")),
    ("ct-sse-key-2049", "CreateTable",
     _sse(Enabled=True, SSEType="KMS", KMSMasterKeyId=KEY_2049), KEY_FAULT),
    # The service lists the key's length ahead of the SSEType.
    ("ct-sse-bogus-key-2049", "CreateTable",
     _sse(Enabled=True, SSEType="BOGUS", KMSMasterKeyId=KEY_2049), _both(KEY_FAULT, SSE_BOGUS)),
    # The service counts the key's length in characters.
    ("ct-sse-key-2048", "CreateTable", _sse(Enabled=True, KMSMasterKeyId="k" * 2048),
     KMS_REQUIRED),
    ("ct-sse-key-1025-emoji", "CreateTable",
     _sse(Enabled=True, KMSMasterKeyId="\U0001F600" * 1025), KMS_REQUIRED),
    ("ct-sse-bogus-gsi", "CreateTable",
     {**TABLE, "GlobalSecondaryIndexes": BAD_GSI,
      "SSESpecification": {"Enabled": True, "SSEType": "BOGUS"}},
     _both(GSI_FAULT, SSE_BOGUS)),
    ("ct-sse-bogus-stream", "CreateTable",
     {**_sse(Enabled=True, SSEType="BOGUS"), "StreamSpecification": _stream(True, "NEW_IMAGES")},
     _both(SSE_BOGUS, _view("NEW_IMAGES"))),
    ("ct-sse-aes256-gsi", "CreateTable",
     {**TABLE, "GlobalSecondaryIndexes": BAD_GSI,
      "SSESpecification": {"Enabled": True, "SSEType": "AES256"}},
     GSI_FAULT),
    ("ct-table-class", "CreateTable", {**PLAIN, "TableClass": "STANDARD_IA"}, TABLE_CLASS),
    ("ct-table-class-billing", "CreateTable",
     {**PLAIN, "BillingMode": "ON_DEMAND", "TableClass": "PAY_PER_REQUEST"}, TABLE_CLASS),
    ("ct-table-class-gsi", "CreateTable",
     {**TABLE, "GlobalSecondaryIndexes": BAD_GSI, "TableClass": "BOGUS"}, TABLE_CLASS),
    ("ct-table-class-name", "CreateTable",
     {**PLAIN, "TableName": NAME_256, "TableClass": "BOGUS"},
     _too_long(NAME_256, "tableName", 255)),
    ("ct-table-class-tags", "CreateTable", {**PLAIN, "TableClass": "BOGUS", "Tags": "x"},
     SERIALIZATION),
    ("ut-table-class", "UpdateTable", {"TableClass": "STANDARD_IA"}, TABLE_CLASS),
    ("ut-table-class-billing", "UpdateTable",
     {"BillingMode": "ALSO_BOGUS", "TableClass": "BOGUS"}, TABLE_CLASS),
    ("ut-table-class-defs", "UpdateTable",
     {"TableClass": "BOGUS", "AttributeDefinitions": "x"}, SERIALIZATION),
    # UpdateTable checks the table name first too (measured 2 Dec 2026).
    ("ut-table-class-name", "UpdateTable", {"TableName": NAME_256, "TableClass": "BOGUS"},
     _too_long(NAME_256, "tableName", 255)),
    ("ut-table-class-short-name", "UpdateTable", {"TableName": "ab", "TableClass": "BOGUS"},
     ONE + _clause("ab", "tableName", "Member must have length greater than or equal to 3")),
    ("ut-table-class-name-chars", "UpdateTable",
     {"TableName": "tr04 bad!", "TableClass": "BOGUS"},
     ONE + _clause("tr04 bad!", "tableName",
                   "Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+")),
]

ROWS += [
    # An Enabled of "yes" reads as true, so the table lookup answers
    # (measured 2026-11-25).
    ("ut-sse-enabled-yes-kms", "UpdateTable",
     {"SSESpecification": {"Enabled": "yes", "SSEType": "KMS"}}, NOT_FOUND),
    # The SSE faults come ahead of the stream view type and the index faults,
    # also when the body sends the index first (measured 2026-11-25).
    ("ut-sse-bogus-stream-bogus", "UpdateTable",
     {"StreamSpecification": _stream(True, "BOGUS"),
      "SSESpecification": {"Enabled": True, "SSEType": "BOGUS"}},
     _both(SSE_BOGUS, _view("BOGUS"))),
    ("ut-gsi-bogus-sse-bogus", "UpdateTable",
     {"GlobalSecondaryIndexUpdates": [{"Create": _index("gsi1", "g", "BOGUS")}],
      "AttributeDefinitions": _defs("g"),
      "SSESpecification": {"Enabled": True, "SSEType": "BOGUS"}},
     _both(SSE_BOGUS, _projection("BOGUS", "globalSecondaryIndexUpdates.1.member.create"))),
]

# Measured on 2 Dec 2026 on a table that does not exist, each body twice. An
# Enabled written as a string reads as a boolean in any ASCII case, and
# another string is refused. A null member counts as absent, so a null
# Enabled beside an SSEType reads as Enabled true. An Enabled of another JSON
# type is refused. The service sends no message for a list.
AES256 = _invalid("SSEType AES256 is not supported")
TYPE_DISABLED = _invalid("SSEType can not be specified if Enabled is false")
UNEXPECTED_TOKEN = (SERIALIZATION, "Unexpected token received from parser")
NUMBER_TO_BOOLEAN = (SERIALIZATION, "NUMBER_VALUE cannot be converted to Boolean")
ROWS += [
    (f"ut-sse-enabled-{enabled or 'empty'}-{sse_type.lower()}", "UpdateTable",
     {"SSESpecification": {"Enabled": enabled, "SSEType": sse_type}}, expected)
    for enabled, sse_type, expected in [
        ("TRUE", "AES256", AES256), ("t", "AES256", AES256), ("1", "AES256", AES256),
        ("FALSE", "KMS", TYPE_DISABLED), ("False", "KMS", TYPE_DISABLED),
        ("no", "KMS", TYPE_DISABLED), ("f", "KMS", TYPE_DISABLED),
        ("0", "KMS", TYPE_DISABLED), ("N", "KMS", TYPE_DISABLED),
        ("", "KMS", UNEXPECTED_TOKEN), ("on", "KMS", UNEXPECTED_TOKEN),
        ("maybe", "KMS", UNEXPECTED_TOKEN),
    ]
] + [
    (f"ut-sse-{row_id}", "UpdateTable", {"SSESpecification": spec}, expected)
    for row_id, spec, expected in [
        ("enabled-null-kms", {"Enabled": None, "SSEType": "KMS"}, NOT_FOUND),
        ("enabled-null-aes256", {"Enabled": None, "SSEType": "AES256"}, AES256),
        ("enabled-number-kms", {"Enabled": 1, "SSEType": "KMS"}, NUMBER_TO_BOOLEAN),
        ("enabled-number", {"Enabled": 1}, NUMBER_TO_BOOLEAN),
        ("enabled-number-aes256", {"Enabled": 1, "SSEType": "AES256"}, NUMBER_TO_BOOLEAN),
        ("enabled-zero-kms", {"Enabled": 0, "SSEType": "KMS"}, NUMBER_TO_BOOLEAN),
        ("enabled-list-kms", {"Enabled": [True], "SSEType": "KMS"}, SERIALIZATION),
        ("enabled-object-kms", {"Enabled": {}, "SSEType": "KMS"},
         (SERIALIZATION, "Start of structure or map found where not expected")),
        ("disabled-type-null", {"Enabled": False, "SSEType": None}, NOT_FOUND),
        ("enabled-key-null", {"Enabled": True, "KMSMasterKeyId": None}, NOT_FOUND),
        ("disabled-key-null", {"Enabled": False, "KMSMasterKeyId": None}, NOT_FOUND),
        ("type-null", {"SSEType": None}, NOT_FOUND),
        ("key-null", {"KMSMasterKeyId": None}, NOT_FOUND),
        ("unknown-member", {"Foo": "x"}, NOT_FOUND),
    ]
]

# UpdateTable of an existing table keyed on pk alone, created without an
# SSESpecification or with KMS: (id, the table's SSESpecification, the
# request's, the answer's message). <account> is the table's account.
KMS = {"Enabled": True, "SSEType": "KMS"}
KEY_ARN = "arn:aws:kms:eu-west-1:<account>:key/11111111-2222-3333-4444-555555555555"
SSE_UPDATE_ROWS = [
    ("aes256", None, {"Enabled": True, "SSEType": "AES256"},
     _invalid("SSEType AES256 is not supported")),
    ("bogus", None, {"Enabled": True, "SSEType": "BOGUS"}, SSE_BOGUS),
    ("type-disabled", None, {"Enabled": False, "SSEType": "KMS"},
     _invalid("SSEType can not be specified if Enabled is false")),
    ("key-alias", None, {"Enabled": True, "KMSMasterKeyId": "alias/no-such-key"}, KMS_REQUIRED),
    ("key-id", None, {"Enabled": True, "KMSMasterKeyId": "11111111-2222-3333-4444-555555555555"},
     KMS_REQUIRED),
    ("key-arn", None, {"Enabled": True, "KMSMasterKeyId": KEY_ARN}, KMS_REQUIRED),
    ("bogus-key-2049", None, {"Enabled": True, "SSEType": "BOGUS", "KMSMasterKeyId": KEY_2049},
     _both(KEY_FAULT, SSE_BOGUS)),
    ("kms-aes256", KMS, {"Enabled": True, "SSEType": "AES256"},
     _invalid("SSEType AES256 is not supported")),
    ("kms-bogus", KMS, {"Enabled": True, "SSEType": "BOGUS"}, SSE_BOGUS),
    ("kms-aes256-without-enabled", KMS, {"SSEType": "AES256"},
     _invalid("SSEType AES256 is not supported")),
    ("kms-key-without-enabled", KMS, {"KMSMasterKeyId": "alias/no-such-key"}, KMS_REQUIRED),
    ("default-disabled", None, {"Enabled": False},
     _invalid("Table is already encrypted by default")),
    ("default-empty", None, {}, _invalid("Table is already encrypted by default")),
    # Measured on a table that does not exist on 2026-11-25. Each answer
    # comes before the table lookup.
    ("enabled-true-string", None, {"Enabled": "true", "SSEType": "AES256"},
     _invalid("SSEType AES256 is not supported")),
    ("enabled-yes-string", None, {"Enabled": "yes", "SSEType": "AES256"},
     _invalid("SSEType AES256 is not supported")),
    ("kms-enabled-false-string", KMS, {"Enabled": "false", "SSEType": "KMS"},
     _invalid("SSEType can not be specified if Enabled is false")),
    ("kms-specification-string", KMS, "x", (SERIALIZATION, "Unexpected field type")),
    ("sse-type-number", None, {"Enabled": True, "SSEType": 5},
     (SERIALIZATION, "NUMBER_VALUE cannot be converted to String")),
]

# KMS beside a stream change and a billing change, on a table created without
# an SSESpecification. A stream change beside ProvisionedThroughput answers its
# own sentence ahead of the SSESpecification one (measured 2026-11-18).
SSE_COMPANION_ROWS = [
    ("stream-billing", {"StreamSpecification": _stream(True, "NEW_IMAGE"),
                        "BillingMode": "PAY_PER_REQUEST"},
     _invalid("Server-Side Encryption modification must be the only operation in the request")),
    ("stream-throughput", {"StreamSpecification": _stream(True, "NEW_IMAGE"),
                           "BillingMode": "PROVISIONED",
                           "ProvisionedThroughput": {"ReadCapacityUnits": 5,
                                                     "WriteCapacityUnits": 5}},
     _invalid("You cannot modify stream status while updating table IOPS")),
]


@pytest.fixture(scope="module")
def post(endpoint_url):
    """Send a body as written to the target."""
    creds = boto3.Session().get_credentials().get_frozen_credentials()
    endpoint = endpoint_url or f"https://dynamodb.{REGION}.amazonaws.com"

    def _post(operation: str, body: dict):
        return signed_post(endpoint, creds.access_key, creds.secret_key, REGION,
                           operation, body, session_token=creds.token)

    return _post


def _assert_answer(resp, expected) -> None:
    """``expected`` is the text of a ValidationException, SERIALIZATION or
    NOT_FOUND for that exception with any text, or a pair of an exception and
    its text."""
    assert resp.status_code == 400, resp.text
    payload = resp.json()
    kind = payload.get("__type", "").rsplit("#", 1)[-1]
    if expected in (SERIALIZATION, NOT_FOUND):
        assert kind == expected, payload
        return
    if not isinstance(expected, tuple):
        expected = ("ValidationException", expected)
    assert kind == expected[0], payload
    assert payload.get("message", payload.get("Message")) == expected[1]


def _streams(endpoint_url, name: str) -> list:
    kwargs: dict = {"region_name": REGION}
    if endpoint_url:
        kwargs["endpoint_url"] = endpoint_url
        kwargs["verify"] = not endpoint_url.startswith("https://")
    return boto3.client("dynamodbstreams", **kwargs).list_streams(TableName=name)["Streams"]


@pytest.mark.parametrize(
    ("operation", "members", "expected"),
    [pytest.param(op, body, expected, id=row_id) for row_id, op, body, expected in ROWS],
)
def test_refused_request(dynamodb_client, unique_table_name, post, operation, members,
                         expected):
    resp = post(operation, {"TableName": unique_table_name, **members})
    if operation == "CreateTable" and resp.status_code == 200:
        dynamodb_client.delete_table(TableName=unique_table_name)
        wait_for_deleted(dynamodb_client, unique_table_name)
    _assert_answer(resp, expected)
    with pytest.raises(dynamodb_client.exceptions.ResourceNotFoundException):
        dynamodb_client.describe_table(TableName=unique_table_name)


@pytest.mark.parametrize(
    ("created", "spec", "expected"),
    [pytest.param(created, spec, expected, id=row_id)
     for row_id, created, spec, expected in SSE_UPDATE_ROWS],
)
def test_refused_sse_update_keeps_the_table(create_and_cleanup_table, dynamodb_client,
                                            unique_table_name, post, created, spec, expected):
    table = create_and_cleanup_table(**({"SSESpecification": created} if created else {}))
    account = table["TableDescription"]["TableArn"].split(":")[4]
    if isinstance(spec, dict):
        spec = {k: v.replace("<account>", account) if isinstance(v, str) else v
                for k, v in spec.items()}
    before = dynamodb_client.describe_table(TableName=unique_table_name)["Table"]
    resp = post("UpdateTable", {"TableName": unique_table_name, "SSESpecification": spec})
    _assert_answer(resp, expected)
    after = dynamodb_client.describe_table(TableName=unique_table_name)["Table"]
    assert after.get("SSEDescription") == before.get("SSEDescription"), after


@pytest.mark.parametrize(
    ("members", "expected"),
    [pytest.param(members, expected, id=row_id)
     for row_id, members, expected in SSE_COMPANION_ROWS],
)
def test_refused_sse_beside_a_stream_change(create_and_cleanup_table, dynamodb_client,
                                            unique_table_name, post, members, expected):
    create_and_cleanup_table()
    before = dynamodb_client.describe_table(TableName=unique_table_name)["Table"]
    resp = post("UpdateTable", {"TableName": unique_table_name, "SSESpecification": KMS,
                                **members})
    _assert_answer(resp, expected)
    after = dynamodb_client.describe_table(TableName=unique_table_name)["Table"]
    for key in ("SSEDescription", "StreamSpecification", "BillingModeSummary"):
        assert after.get(key) == before.get(key), after


def test_refused_update_leaves_existing_table_without_stream(
    create_and_cleanup_table, dynamodb_client, unique_table_name, post, endpoint_url
):
    create_and_cleanup_table()
    body = {"TableName": unique_table_name, "StreamSpecification": _stream(True, "NEW_IMAGES")}
    _assert_answer(post("UpdateTable", body), _view("NEW_IMAGES"))
    table = dynamodb_client.describe_table(TableName=unique_table_name)["Table"]
    assert "StreamSpecification" not in table, table
    assert "LatestStreamArn" not in table, table
    assert _streams(endpoint_url, unique_table_name) == []

    body["StreamSpecification"] = _stream(True, "NEW_IMAGE")
    resp = post("UpdateTable", body)
    assert resp.status_code == 200, resp.text
    wait_for_active(dynamodb_client, unique_table_name)
    arn = dynamodb_client.describe_table(TableName=unique_table_name)["Table"]["LatestStreamArn"]
    streams = _streams(endpoint_url, unique_table_name)
    assert [s["StreamArn"] for s in streams] == [arn], streams


# ExtendDB's answers, not the service's: DynamoDB's UpdateTable reads these
# strings as true and false (measured 2 and 3 Dec 2026), and no CreateTable
# with them was sent to it.
@pytest.mark.skipif(_is_real_dynamodb(), reason="extenddb_only: CreateTable not measured")
@pytest.mark.parametrize(
    ("spec", "expected"),
    [pytest.param({"Enabled": "TRUE", "SSEType": "KMS"}, ("ENABLED", "KMS"), id="true-kms"),
     pytest.param({"Enabled": "no"}, None, id="no")],
)
def test_sse_enabled_string_creates_the_table(dynamodb_client, unique_table_name, post, spec,
                                              expected):
    resp = post("CreateTable", {"TableName": unique_table_name, **PLAIN,
                                "SSESpecification": spec})
    assert resp.status_code == 200, resp.text
    try:
        wait_for_active(dynamodb_client, unique_table_name)
        table = dynamodb_client.describe_table(TableName=unique_table_name)["Table"]
    finally:
        dynamodb_client.delete_table(TableName=unique_table_name)
        wait_for_deleted(dynamodb_client, unique_table_name)
    for sse in (resp.json()["TableDescription"].get("SSEDescription"), table.get("SSEDescription")):
        assert (sse and (sse.get("Status"), sse.get("SSEType"))) == expected, sse
