# SPDX-License-Identifier: Apache-2.0

"""ImportTable refuses `TableCreationParameters` that CreateTable would refuse.

The service checks the parameters before it reads the source and creates
nothing. Each expected answer was measured in us-east-1 on 2026-12-04 or
2026-12-08 with an `S3BucketSource` naming a bucket that does not exist, each
request twice with the same answer. Here the source is a one-item file, which
the import must not reach.
"""

from __future__ import annotations

import json
import os
import uuid

import pytest

from management_helpers import ManagementClient
from raw_signed_request import signed_post
from test_import_export import discard, extenddb_request, import_source

PK_DEF = [{"AttributeName": "pk", "AttributeType": "S"}]
G_DEFS = PK_DEF + [{"AttributeName": "g", "AttributeType": "S"}]
PK_HASH = [{"AttributeName": "pk", "KeyType": "HASH"}]
THROUGHPUT = {"ReadCapacityUnits": 5, "WriteCapacityUnits": 5}
LENGTH = "TableName must be at least 3 characters long and at most 255 characters long"
INVALID = "One or more parameter values were invalid: "
UNKNOWN = INVALID + "Unknown ProjectionType: null"
PT_AT = "'tableCreationParameters.globalSecondaryIndexes.{}.member.projection.projectionType'"
PT_SET = (
    "failed to satisfy constraint: Member must satisfy enum value set: [ALL, INCLUDE, KEYS_ONLY]"
)


def gsi(name: str = "gsi1", **extra) -> dict:
    return {
        "IndexName": name,
        "KeySchema": [{"AttributeName": "g", "KeyType": "HASH"}],
        "Projection": {"ProjectionType": "ALL"},
        **extra,
    }


def parameters(name: str, **members) -> dict:
    params = {
        "TableName": name,
        "AttributeDefinitions": PK_DEF,
        "KeySchema": PK_HASH,
        "BillingMode": "PAY_PER_REQUEST",
        **members,
    }
    return {k: v for k, v in params.items() if v is not None}


# (id, TableName or None for a fresh valid name, other members, message)
MEASURED = [
    ("name-of-2", "ab", {}, LENGTH),
    ("empty-name", "", {}, LENGTH),
    ("name-of-256", "a" * 256, {}, LENGTH),
    # The length counts UTF-16 code units: 128 U+1F600 are 256 of them.
    ("name-of-128-emoji", "\U0001F600" * 128, {}, LENGTH),
    # The table name check before authorization answers this on main too.
    (
        "name-with-a-space",
        "bad name",
        {},
        "1 validation error detected: Value 'bad name' at "
        "'tableCreationParameters.tableName' failed to satisfy constraint: "
        "Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+",
    ),
    (
        "on-demand-table-throughput",
        None,
        {"ProvisionedThroughput": THROUGHPUT},
        INVALID + "Neither ReadCapacityUnits nor WriteCapacityUnits can be "
        "specified when BillingMode is PAY_PER_REQUEST",
    ),
    (
        "on-demand-index-throughput",
        None,
        {"AttributeDefinitions": G_DEFS,
         "GlobalSecondaryIndexes": [gsi(ProvisionedThroughput=THROUGHPUT)]},
        INVALID + "ProvisionedThroughput should not be specified for index: gsi1 "
        "when BillingMode is PAY_PER_REQUEST",
    ),
    (
        "index-name-of-2",
        None,
        {"AttributeDefinitions": G_DEFS, "GlobalSecondaryIndexes": [gsi("ab")]},
        "1 validation error detected: Value 'ab' at "
        "'tableCreationParameters.globalSecondaryIndexes.1.member.indexName' "
        "failed to satisfy constraint: Member must have length greater than or equal to 3",
    ),
    (
        "index-name-holding-at",
        None,
        {"AttributeDefinitions": G_DEFS, "GlobalSecondaryIndexes": [gsi("x' at 'y")]},
        "1 validation error detected: Value 'x' at 'y' at "
        "'tableCreationParameters.globalSecondaryIndexes.1.member.indexName' "
        "failed to satisfy constraint: Member must satisfy regular expression pattern: "
        "[a-zA-Z0-9_.-]+",
    ),
    (
        "index-name-holding-a-clause",
        None,
        {"AttributeDefinitions": G_DEFS,
         "GlobalSecondaryIndexes": [gsi("a' at 'b' failed to satisfy constraint: c")]},
        "1 validation error detected: Value 'a' at 'b' failed to satisfy constraint: c' at "
        "'tableCreationParameters.globalSecondaryIndexes.1.member.indexName' "
        "failed to satisfy constraint: Member must satisfy regular expression pattern: "
        "[a-zA-Z0-9_.-]+",
    ),
    (
        "index-name-holding-a-table-name-clause",
        None,
        {"AttributeDefinitions": G_DEFS, "GlobalSecondaryIndexes": [gsi(
            "x' at 'tableName' failed to satisfy constraint: "
            "Member must have length greater than or equal to 3")]},
        "1 validation error detected: Value 'x' at 'tableName' failed to satisfy constraint: "
        "Member must have length greater than or equal to 3' at "
        "'tableCreationParameters.globalSecondaryIndexes.1.member.indexName' "
        "failed to satisfy constraint: Member must satisfy regular expression pattern: "
        "[a-zA-Z0-9_.-]+",
    ),
    (
        "table-read-units-0",
        None,
        {"BillingMode": "PROVISIONED",
         "ProvisionedThroughput": {"ReadCapacityUnits": 0, "WriteCapacityUnits": 5}},
        "1 validation error detected: Value '0' at "
        "'tableCreationParameters.provisionedThroughput.readCapacityUnits' failed to "
        "satisfy constraint: Member must have value greater than or equal to 1",
    ),
    (
        "table-read-units-minus-3",
        None,
        {"BillingMode": "PROVISIONED",
         "ProvisionedThroughput": {"ReadCapacityUnits": -3, "WriteCapacityUnits": 5}},
        "1 validation error detected: Value '-3' at "
        "'tableCreationParameters.provisionedThroughput.readCapacityUnits' failed to "
        "satisfy constraint: Member must have value greater than or equal to 1",
    ),
    (
        "index-read-units-minus-3",
        None,
        {"AttributeDefinitions": G_DEFS, "BillingMode": "PROVISIONED",
         "ProvisionedThroughput": THROUGHPUT,
         "GlobalSecondaryIndexes": [gsi(ProvisionedThroughput={"ReadCapacityUnits": -3,
                                                               "WriteCapacityUnits": 5})]},
        "1 validation error detected: Value '-3' at "
        "'tableCreationParameters.globalSecondaryIndexes.1.member.provisionedThroughput."
        "readCapacityUnits' failed to satisfy constraint: Member must have value greater "
        "than or equal to 1",
    ),
    (
        "duplicate-index-name",
        None,
        {"AttributeDefinitions": G_DEFS, "GlobalSecondaryIndexes": [gsi(), gsi()]},
        INVALID + "Duplicate index name: gsi1",
    ),
    (
        "include-without-non-key-attributes",
        None,
        {"AttributeDefinitions": G_DEFS,
         "GlobalSecondaryIndexes": [gsi(Projection={"ProjectionType": "INCLUDE"})]},
        INVALID + "ProjectionType is INCLUDE, but NonKeyAttributes is not specified",
    ),
    (
        "index-key-not-defined",
        None,
        {"GlobalSecondaryIndexes": [gsi()]},
        INVALID + "Some index key attributes are not defined in AttributeDefinitions. "
        "Keys: [g], AttributeDefinitions: [pk]",
    ),
    (
        "table-key-not-defined",
        None,
        {"AttributeDefinitions": [{"AttributeName": "x", "AttributeType": "S"}]},
        INVALID + "Some index key attributes are not defined in AttributeDefinitions. "
        "Keys: [pk], AttributeDefinitions: [x]",
    ),
    # A ProjectionType outside its set names the member path, each GSI in
    # order, then the BillingMode (measured 2026-12-25).
    *[
        (
            f"projection-type-{tag}",
            None,
            {"AttributeDefinitions": G_DEFS,
             "GlobalSecondaryIndexes": [gsi(Projection={"ProjectionType": value})]},
            f"1 validation error detected: Value '{value}' at "
            f"{PT_AT.format(1)} {PT_SET}",
        )
        for tag, value in (("lower-case", "all"), ("empty", ""), ("every", "EVERY_ATTRIBUTE"))
    ],
    (
        "projection-types-of-two-indexes",
        None,
        {"AttributeDefinitions": G_DEFS,
         "GlobalSecondaryIndexes": [gsi(Projection={"ProjectionType": "x"}),
                                    gsi("gsi2", Projection={"ProjectionType": "y"})]},
        f"2 validation errors detected: Value 'x' at {PT_AT.format(1)} {PT_SET}; "
        f"Value 'y' at {PT_AT.format(2)} {PT_SET}",
    ),
    (
        "null-projection-type",
        None,
        {"AttributeDefinitions": G_DEFS, "GlobalSecondaryIndexes": [gsi(Projection={"ProjectionType": None})]},
        UNKNOWN,
    ),
    (
        "missing-projection-type",
        None,
        {"AttributeDefinitions": G_DEFS, "GlobalSecondaryIndexes": [gsi(Projection={})]},
        UNKNOWN,
    ),
    (
        "null-projection-type-after-billing-mode",
        None,
        {"AttributeDefinitions": G_DEFS, "BillingMode": "BOGUS",
         "GlobalSecondaryIndexes": [gsi(Projection={})]},
        "1 validation error detected: Value 'BOGUS' at 'tableCreationParameters.billingMode' "
        "failed to satisfy constraint: Member must satisfy enum value set: "
        "[PROVISIONED, PAY_PER_REQUEST]",
    ),
    (
        "null-projection-type-after-an-undefined-index-key",
        None,
        {"AttributeDefinitions": G_DEFS, "GlobalSecondaryIndexes": [gsi(
            KeySchema=[{"AttributeName": "zz", "KeyType": "HASH"}], Projection={})]},
        INVALID + "Some index key attributes are not defined in AttributeDefinitions. "
        "Keys: [zz], AttributeDefinitions: [pk, g]",
    ),
    (
        "null-projection-type-before-an-unused-definition",
        None,
        {"AttributeDefinitions": G_DEFS + [{"AttributeName": "u", "AttributeType": "S"}],
         "GlobalSecondaryIndexes": [gsi(Projection={})]},
        UNKNOWN,
    ),
    (
        "null-projection-type-before-a-repeated-name",
        None,
        {"AttributeDefinitions": G_DEFS,
         "GlobalSecondaryIndexes": [gsi(Projection={}), gsi()]},
        UNKNOWN,
    ),
    (
        "earlier-include-before-null-projection-type",
        None,
        {"AttributeDefinitions": G_DEFS,
         "GlobalSecondaryIndexes": [gsi(Projection={"ProjectionType": "INCLUDE"}),
                                    gsi("gsi2", Projection={})]},
        INVALID + "ProjectionType is INCLUDE, but NonKeyAttributes is not specified",
    ),
    (
        "projection-type-then-billing-mode",
        None,
        {"AttributeDefinitions": G_DEFS, "BillingMode": "BOGUS",
         "GlobalSecondaryIndexes": [gsi(Projection={"ProjectionType": "x"})]},
        f"2 validation errors detected: Value 'x' at {PT_AT.format(1)} {PT_SET}; "
        "Value 'BOGUS' at 'tableCreationParameters.billingMode' failed to satisfy "
        "constraint: Member must satisfy enum value set: [PROVISIONED, PAY_PER_REQUEST]",
    ),
]

# The service refuses these with ValidationException and creates nothing.
# CreateTable words these refusals differently from the service, and
# ImportTable gives CreateTable's answer, so the two are compared.
REFUSED = [
    ("provisioned-without-throughput", {"BillingMode": "PROVISIONED"}),
    ("no-billing-mode-without-throughput", {"BillingMode": None}),
    ("unused-attribute-definition", {"AttributeDefinitions": G_DEFS}),
    ("two-hash-keys", {"AttributeDefinitions": G_DEFS,
                       "KeySchema": PK_HASH + [{"AttributeName": "g", "KeyType": "HASH"}]}),
    ("range-key-only", {"KeySchema": [{"AttributeName": "pk", "KeyType": "RANGE"}]}),
    ("gsi-hash-and-range-on-one-name", {"AttributeDefinitions": G_DEFS, "GlobalSecondaryIndexes": [
        {**gsi(), "KeySchema": [{"AttributeName": "g", "KeyType": "HASH"},
                                {"AttributeName": "g", "KeyType": "RANGE"}]}]}),
]


def fresh_name() -> str:
    return f"extenddb-iv-test-{uuid.uuid4().hex[:8]}"


def answer(operation: str, body: dict) -> str:
    with pytest.raises(RuntimeError) as err:
        extenddb_request(operation, body)
    error_type, _, rest = str(err.value).partition(": ")
    return f"{error_type.rpartition('#')[2]}: {rest}"


def refusal(params: dict, path: str | None = None) -> str:
    """The ImportTable refusal of `params`, a source file or `path` given."""
    source = path or import_source(json.dumps({"Item": {"pk": {"S": "a"}}}) + "\n")
    try:
        return answer("ImportTable", {
            "FileSource": {"Path": source},
            "InputFormat": "DYNAMODB_JSON",
            "TableCreationParameters": params,
        })
    finally:
        if path is None:
            discard(source)


def assert_no_table(dynamodb_client, name: str) -> None:
    pages = dynamodb_client.get_paginator("list_tables").paginate()
    assert name not in [t for page in pages for t in page["TableNames"]]


@pytest.mark.parametrize(
    ("name", "members", "message"),
    [row[1:] for row in MEASURED],
    ids=[row[0] for row in MEASURED],
)
def test_import_refuses_what_create_table_refuses(dynamodb_client, name, members, message):
    name = fresh_name() if name is None else name
    assert refusal(parameters(name, **members)) == (
        f"ValidationException: {message} (HTTP 400)"
    )
    assert_no_table(dynamodb_client, name)


@pytest.mark.parametrize("members", [row[1] for row in REFUSED], ids=[row[0] for row in REFUSED])
def test_import_refuses_with_create_tables_wording(dynamodb_client, members):
    name = fresh_name()
    import_answer = refusal(parameters(name, **members))
    assert import_answer.startswith("ValidationException: ")
    assert import_answer == answer("CreateTable", parameters(name, **members))
    assert_no_table(dynamodb_client, name)


def test_a_name_of_three_code_units_and_two_characters_gets_the_model_clauses(dynamodb_client):
    """U+1F600 and `a` are 3 UTF-16 code units, so the length sentence does not
    apply, and 2 characters, so the model's length clause does. The service
    gave the two clauses in either order across two samples."""
    name = "\U0001F600a"
    at = f"Value '{name}' at 'tableCreationParameters.tableName' failed to satisfy constraint: "
    short = at + "Member must have length greater than or equal to 3"
    pattern = at + "Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+"
    assert refusal(parameters(name)) in {
        f"ValidationException: 2 validation errors detected: {a}; {b} (HTTP 400)"
        for a, b in ((short, pattern), (pattern, short))
    }
    assert_no_table(dynamodb_client, name)


def test_the_key_schema_length_clause_keeps_a_bare_location():
    """The service names `keySchema` here without `tableCreationParameters.`;
    the value it renders is its own object dump, so only the end is compared."""
    defs = [{"AttributeName": n, "AttributeType": "S"} for n in ("pk", "b", "c")]
    keys = PK_HASH + [{"AttributeName": n, "KeyType": "RANGE"} for n in ("b", "c")]
    message = refusal(parameters(fresh_name(), AttributeDefinitions=defs, KeySchema=keys))
    assert message.startswith("ValidationException: 1 validation error detected: Value '[")
    assert message.endswith(
        "]' at 'keySchema' failed to satisfy constraint: "
        "Member must have length less than or equal to 2 (HTTP 400)"
    )


@pytest.mark.parametrize("length", [3, 255])
def test_names_at_the_length_bounds_are_imported(dynamodb_client, length):
    name = (f"{uuid.uuid4().hex}" * 8)[:length]
    source = import_source(json.dumps({"Item": {"pk": {"S": "a"}}}) + "\n")
    try:
        result = extenddb_request("ImportTable", {
            "FileSource": {"Path": source},
            "InputFormat": "DYNAMODB_JSON",
            "TableCreationParameters": parameters(name),
        })
        assert result["ImportTableDescription"]["ImportStatus"] == "COMPLETED"
    finally:
        discard(source)
        dynamodb_client.delete_table(TableName=name)


def test_the_name_length_is_checked_before_authorization():
    """A caller with no ImportTable permission gets the length sentence, and
    the authorization refusal for a name of a good length, an `arn:` one too."""
    endpoint = os.environ["EXTENDDB_TEST_ENDPOINT"]
    region = os.environ.get("AWS_DEFAULT_REGION", "us-east-1")
    mgmt = ManagementClient(
        endpoint, os.environ["EXTENDDB_ADMIN_USER"], os.environ["EXTENDDB_ADMIN_PASSWORD"]
    )
    account = f"{uuid.uuid4().int % 10**12:012d}"
    assert mgmt.create_account(account, f"import-{account}").status_code == 201
    try:
        user = f"u{uuid.uuid4().hex[:10]}"
        assert mgmt.create_user(account, user, "TestPass123!").status_code == 201
        policy = {"Version": "2012-10-17", "Statement": [
            {"Effect": "Allow", "Action": "dynamodb:DescribeTable", "Resource": "*"}]}
        assert mgmt.put_user_policy(account, user, "p", policy).status_code == 204
        key = mgmt.create_access_key(account, user).json()
        body = {
            "FileSource": {"Path": "/nonexistent/path/data.json"},
            "InputFormat": "DYNAMODB_JSON",
        }
        cases = [
            ("ab", "ValidationException"),
            (fresh_name(), "AccessDenied"),
            ("arn:abc", "AccessDenied"),
        ]
        for name, expected in cases:
            resp = signed_post(
                endpoint, key["access_key_id"], key["secret_access_key"], region,
                "ImportTable", {**body, "TableCreationParameters": parameters(name)},
            )
            assert resp.status_code == 400, resp.text
            assert expected in resp.json()["__type"], resp.text
            if name == "ab":
                assert resp.json()["message"] == LENGTH
    finally:
        mgmt.delete_account(account)


def test_the_parameters_are_checked_before_the_source():
    assert refusal(parameters("ab"), path="/nonexistent/path/data.json") == (
        f"ValidationException: {LENGTH} (HTTP 400)"
    )


def test_a_bad_input_format_comes_after_the_parameters():
    """Measured 2026-12-25: the GSI clause, then `inputFormat`."""
    source = import_source(json.dumps({"Item": {"pk": {"S": "a"}}}) + "\n")
    params = parameters(fresh_name(), AttributeDefinitions=G_DEFS,
                        GlobalSecondaryIndexes=[gsi(Projection={"ProjectionType": "x"})])
    try:
        got = answer("ImportTable", {"FileSource": {"Path": source}, "InputFormat": "BOGUS",
                                     "TableCreationParameters": params})
    finally:
        discard(source)
    assert got == (
        f"ValidationException: 2 validation errors detected: Value 'x' at {PT_AT.format(1)} "
        f"{PT_SET}; Value 'BOGUS' at 'inputFormat' failed to satisfy constraint: Member must "
        "satisfy enum value set: [CSV, ION, DYNAMODB_JSON] (HTTP 400)"
    )


def test_every_enum_member_of_the_body_joins_the_message():
    """Measured 2026-12-25: the GSIs, then billingMode, sSEType, each
    attributeType and keyType, then inputCompressionType and inputFormat."""
    source = import_source(json.dumps({"Item": {"pk": {"S": "a"}}}) + "\n")
    params = parameters(
        fresh_name(),
        AttributeDefinitions=[{"AttributeName": "pk", "AttributeType": "Q"},
                              {"AttributeName": "g", "AttributeType": "S"}],
        KeySchema=[{"AttributeName": "pk", "KeyType": "BOGUS"}],
        BillingMode="BOGUS",
        SSESpecification={"Enabled": True, "SSEType": "BOGUS"},
        GlobalSecondaryIndexes=[gsi(Projection={"ProjectionType": "x"})],
    )
    try:
        got = answer("ImportTable", {"FileSource": {"Path": source}, "InputFormat": "BOGUS",
                                     "InputCompressionType": "BOGUS",
                                     "TableCreationParameters": params})
    finally:
        discard(source)
    at = "failed to satisfy constraint: Member must satisfy enum value set:"
    t = "tableCreationParameters"
    clauses = [
        f"Value 'x' at {PT_AT.format(1)} {PT_SET}",
        f"Value 'BOGUS' at '{t}.billingMode' {at} [PROVISIONED, PAY_PER_REQUEST]",
        f"Value 'BOGUS' at '{t}.sSESpecification.sSEType' {at} [AES256, KMS]",
        f"Value 'Q' at '{t}.attributeDefinitions.1.member.attributeType' {at} [B, N, S]",
        f"Value 'BOGUS' at '{t}.keySchema.1.member.keyType' {at} [HASH, RANGE]",
        f"Value 'BOGUS' at 'inputCompressionType' {at} [ZSTD, NONE, GZIP]",
        f"Value 'BOGUS' at 'inputFormat' {at} [CSV, ION, DYNAMODB_JSON]",
    ]
    assert got == f"ValidationException: 7 validation errors detected: {'; '.join(clauses)} (HTTP 400)"


@pytest.mark.parametrize(
    ("members", "extra"),
    [
        ({"GlobalSecondaryIndexes": [gsi(Projection={"ProjectionType": "x"})],
          "SSESpecification": {"Enabled": 5}}, {}),
        ({"BillingMode": "BOGUS", "GlobalSecondaryIndexes": [gsi()],
          "SSESpecification": {"Enabled": 5}}, {}),
        ({"GlobalSecondaryIndexes": [gsi(Projection={})], "SSESpecification": {"Enabled": 5}}, {}),
        ({"GlobalSecondaryIndexes": [gsi(Projection={"ProjectionType": "x"}), "zz"]}, {}),
        (None, {"InputFormat": "BOGUS", "TableCreationParameters": "x"}),
        *[({"GlobalSecondaryIndexes": [gsi(Projection={"ProjectionType": "x"})]},
           {"InputFormatOptions": options})
          for options in ("zz", 5, {"Csv": "x"}, {"Csv": {"Delimiter": 5}},
                          {"Csv": {"HeaderList": 5}})],
        ({"GlobalSecondaryIndexes": [gsi(Projection={"ProjectionType": "x"})]},
         {"FileSource": {"Path": 5}}),
    ],
    ids=["projection-type", "billing-mode", "null-projection-type", "index-string",
         "parameters-string", "options-string", "options-number", "options-csv-string",
         "options-delimiter-number", "options-header-list-number", "file-source-path-number"],
)
def test_a_member_of_the_wrong_type_comes_first(members, extra):
    """Measured 2026-12-25: SerializationException beside each record."""
    source = import_source(json.dumps({"Item": {"pk": {"S": "a"}}}) + "\n")
    body = {"FileSource": {"Path": source}, "InputFormat": "DYNAMODB_JSON"}
    if members is not None:
        body["TableCreationParameters"] = parameters(fresh_name(), AttributeDefinitions=G_DEFS,
                                                     **members)
    body.update(extra)
    try:
        got = answer("ImportTable", body)
    finally:
        discard(source)
    assert got.startswith("SerializationException: ")
