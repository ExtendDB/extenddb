# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""UpdateTable index Create throughput against the table's billing mode.

DynamoDB refuses a ``GlobalSecondaryIndexUpdates`` ``Create`` without
``ProvisionedThroughput`` on a PROVISIONED table with ``ValidationException``
``One or more parameter values were invalid: Both ReadCapacityUnits and
WriteCapacityUnits must be specified for index: <name>``, and one with
``ProvisionedThroughput`` on a PAY_PER_REQUEST table with ``... Neither
ReadCapacityUnits nor WriteCapacityUnits can be specified for index: <name>
when BillingMode is PAY_PER_REQUEST``. The table is not changed.

Every row was measured in us-east-1 on 2026-12-17, twice with the same answer,
on a PROVISIONED table (1 and 1) and a PAY_PER_REQUEST table, each keyed on
``pk`` and holding the GSI ``gexist`` keyed on ``g``. The requests carry no
``BillingMode``.

The ``FIRST`` rows pair the rule with a fault the service answers after it, or
with members that do not stand in for the missing throughput. The ``BEFORE``
rows pair it with a fault the service answers first, among them a table
member beside the ``Create`` (measured on 2026-12-19 on tables with no GSI,
twice each), which also answers ahead of a missing table. With two ``Create``
elements without throughput, the service names one of them, and not always
the same one for the same request, so no row pins that case. After each row
the tables get back exactly the index ``gexist``, so that a row which fails
by changing the indexes leaves the next row the same tables.

A request that carries ``BillingMode`` is checked against that mode before
the table is read: with ``PROVISIONED`` a ``Create`` without throughput gets
``... ProvisionedThroughput is not specified for index: <name>``, and with
``PAY_PER_REQUEST`` a ``Create`` with it gets ``... ProvisionedThroughput
should not be specified for index: <name> when BillingMode is
PAY_PER_REQUEST``, ahead of a table member. Otherwise the table member answers
(with ``PROVISIONED``, the table throughput the mode requires). The
``WITH_BILLING_MODE`` rows were measured on 2026-12-20 on a PROVISIONED table
(1 and 1) and a PAY_PER_REQUEST table with no GSI and on a table that does not
exist, twice each, with the same answers on all three; the
``BILLING_MODE_ORDER`` rows on the table that does not exist.

The tests below them pin the order against faults the service answers first:
a stream change beside the ``Create``, and a PROVISIONED table that is
CREATING or DELETING, each on a table of its own, and an index the shared
PAY_PER_REQUEST table has (measured on 2026-12-17, twice each). A CREATING or DELETING table
holds that status only as long as the server's control plane delay, so those
two tests skip when the table has left it by the time the request is answered.
"""

from __future__ import annotations

import time
import uuid

import pytest
from botocore.exceptions import ClientError

from conftest import refused, scoped_table, wait_for_active

PT = {"ReadCapacityUnits": 1, "WriteCapacityUnits": 1}
INVALID = "One or more parameter values were invalid: "
ODT = {"OnDemandThroughput": {"MaxReadRequestUnits": 10, "MaxWriteRequestUnits": 10}}
WARM = {"WarmThroughput": {"ReadUnitsPerSecond": 1, "WriteUnitsPerSecond": 1}}


def both(index):
    return f"{INVALID}Both ReadCapacityUnits and WriteCapacityUnits must be specified for index: {index}"


def neither(index):
    return (
        f"{INVALID}Neither ReadCapacityUnits nor WriteCapacityUnits can be specified "
        f"for index: {index} when BillingMode is PAY_PER_REQUEST"
    )


def defs(*names, kind="S"):
    return [{"AttributeName": n, "AttributeType": kind} for n in names]


def create(name, key="h", pt=None, extra=None, keys=None):
    action = {
        "IndexName": name,
        "KeySchema": keys or [{"AttributeName": key, "KeyType": "HASH"}],
        "Projection": {"ProjectionType": "KEYS_ONLY"},
    }
    if pt is not None:
        action["ProvisionedThroughput"] = pt
    action.update(extra or {})
    return {"Create": action}


def hashes(*names):
    return [{"AttributeName": n, "KeyType": "HASH"} for n in names]


EXISTING = {
    "IndexName": "gexist",
    "KeySchema": [{"AttributeName": "g", "KeyType": "HASH"}],
    "Projection": {"ProjectionType": "KEYS_ONLY"},
}


@pytest.fixture(scope="module")
def tables(dynamodb_client):
    base = {"AttributeDefinitions": defs("pk", "g")}
    with scoped_table(
        dynamodb_client,
        BillingMode="PROVISIONED",
        ProvisionedThroughput=PT,
        GlobalSecondaryIndexes=[dict(EXISTING, ProvisionedThroughput=PT)],
        **base,
    ) as prov, scoped_table(
        dynamodb_client, GlobalSecondaryIndexes=[EXISTING], **base
    ) as ppr:
        yield {"prov": prov, "ppr": ppr}


# (id, table, GlobalSecondaryIndexUpdates, AttributeDefinitions, message[,
# table members beside the update])
FIRST = [
    ("provisioned", "prov", [create("gsin")], defs("h"), both("gsin")),
    ("on-demand", "ppr", [create("gsin", pt=PT)], defs("h"), neither("gsin")),
    (
        "the second lacks it",
        "prov",
        [create("gsia", pt=PT), create("gsib", key="i")],
        defs("h", "i"),
        both("gsib"),
    ),
    (
        "the first lacks it",
        "prov",
        [create("gsia"), create("gsib", key="i", pt=PT)],
        defs("h", "i"),
        both("gsia"),
    ),
    (
        "beside OnDemandThroughput",
        "prov",
        [create("gsin", extra=ODT)],
        defs("h"),
        both("gsin"),
    ),
    (
        "beside WarmThroughput",
        "prov",
        [create("gsin", extra=WARM)],
        defs("h"),
        both("gsin"),
    ),
    (
        "three HASH keys",
        "prov",
        [create("gsin", keys=hashes("h", "i", "j"))],
        defs("h", "i", "j"),
        both("gsin"),
    ),
    ("an unused definition", "prov", [create("gsin")], defs("h", "z"), both("gsin")),
    (
        "the table key redefined, provisioned",
        "prov",
        [create("gsin")],
        defs("h") + defs("pk", kind="N"),
        both("gsin"),
    ),
    (
        "the table key redefined, on-demand",
        "ppr",
        [create("gsin", pt=PT)],
        defs("h") + defs("pk", kind="N"),
        neither("gsin"),
    ),
    ("an index the table has", "prov", [create("gexist")], defs("h"), both("gexist")),
    (
        "beside a Delete",
        "prov",
        [create("gsin"), {"Delete": {"IndexName": "gexist"}}],
        defs("h"),
        both("gsin"),
    ),
]

BEFORE = [
    (
        "an index name",
        "prov",
        [create("gsin"), create("ab", key="i")],
        defs("h", "i"),
        "1 validation error detected: Value 'ab' at "
        "'globalSecondaryIndexUpdates.2.member.create.indexName' failed to satisfy "
        "constraint: Member must have length greater than or equal to 3",
    ),
    (
        "one update per index",
        "ppr",
        [create("gsin", pt=PT), create("gsin", pt=PT)],
        defs("h"),
        f"{INVALID}Only one global secondary index update per index is allowed "
        "simultaneously. Index: gsin",
    ),
    (
        "no AttributeDefinitions, provisioned",
        "prov",
        [create("gsin")],
        None,
        f"{INVALID}AttributeDefinitions is not specified for index: gsin",
    ),
    (
        "no AttributeDefinitions, on-demand",
        "ppr",
        [create("gsin", pt=PT)],
        None,
        f"{INVALID}AttributeDefinitions is not specified for index: gsin",
    ),
    (
        "an undefined key, provisioned",
        "prov",
        [create("gsin", key="q")],
        defs("h"),
        f"{INVALID}Some index key attributes are not defined in AttributeDefinitions. "
        "Keys: [q], AttributeDefinitions: [h]",
    ),
    (
        "an undefined key, on-demand",
        "ppr",
        [create("gsin", key="q", pt=PT)],
        defs("h"),
        f"{INVALID}Some index key attributes are not defined in AttributeDefinitions. "
        "Keys: [q], AttributeDefinitions: [h]",
    ),
]

# A table member beside the Create answers its own sentence first, on both
# modes and with or without the Create's throughput (measured on 2026-12-19 on
# tables with no GSI, twice each). (id, table member)
COMPANIONS = [
    ("a table ProvisionedThroughput", {"ProvisionedThroughput": PT},
     f"{INVALID}You cannot create or delete index while updating table IOPS"),
    ("DeletionProtectionEnabled", {"DeletionProtectionEnabled": False},
     f"{INVALID}DeletionProtection modification must be the only operation in the request"),
    ("TableClass", {"TableClass": "STANDARD"},
     f"{INVALID}TableClass modification must be the only operation in the request"),
    ("SSESpecification", {"SSESpecification": {"Enabled": False}},
     f"{INVALID}Server-Side Encryption modification must be the only operation in the request"),
]
for _label, _member, _message in COMPANIONS:
    for _table, _pt in (("prov", None), ("prov", PT), ("ppr", None), ("ppr", PT)):
        _mode = "provisioned" if _table == "prov" else "on-demand"
        _with = "with" if _pt else "without"
        BEFORE.append(
            (
                f"{_label}, {_mode}, {_with} throughput",
                _table,
                [create("gsin", pt=_pt)],
                defs("h"),
                _message,
                _member,
            )
        )

TO_PROVISIONED = {"BillingMode": "PROVISIONED", "ProvisionedThroughput": PT}
TO_ON_DEMAND = {"BillingMode": "PAY_PER_REQUEST"}


def not_specified(index):
    return f"{INVALID}ProvisionedThroughput is not specified for index: {index}"


def not_on_demand(index):
    return (
        f"{INVALID}ProvisionedThroughput should not be specified for index: {index} "
        "when BillingMode is PAY_PER_REQUEST"
    )


# (id, GlobalSecondaryIndexUpdates, table members, message)
WITH_BILLING_MODE = [
    ("PROVISIONED, without throughput", [create("gsin")], TO_PROVISIONED, not_specified("gsin")),
    ("PROVISIONED, with throughput", [create("gsin", pt=PT)], TO_PROVISIONED, COMPANIONS[0][2]),
    ("PAY_PER_REQUEST, with throughput", [create("gsin", pt=PT)], TO_ON_DEMAND, not_on_demand("gsin")),
]
for _label, _member, _message in COMPANIONS[1:]:
    for _mode, _members, _pt, _expected in (
        ("PROVISIONED", TO_PROVISIONED, None, not_specified("gsin")),
        ("PROVISIONED", TO_PROVISIONED, PT, COMPANIONS[0][2]),
        ("PAY_PER_REQUEST", TO_ON_DEMAND, PT, not_on_demand("gsin")),
        ("PAY_PER_REQUEST", TO_ON_DEMAND, None, _message),
    ):
        _with = "with" if _pt else "without"
        WITH_BILLING_MODE.append(
            (f"{_mode}, {_label}, {_with} throughput", [create("gsin", pt=_pt)],
             {**_members, **_member}, _expected)
        )
for _id, _updates, _members, _message in WITH_BILLING_MODE:
    for _table in ("prov", "ppr"):
        _mode = "provisioned" if _table == "prov" else "on-demand"
        BEFORE.append((f"BillingMode {_id}, {_mode}", _table, _updates, defs("h"), _message, _members))

# (id, GlobalSecondaryIndexUpdates, AttributeDefinitions, table members, message)
BILLING_MODE_ORDER = [
    ("PROVISIONED, the first Create without throughput",
     [create("gsia", pt=PT), create("gsib", key="i")], defs("h", "i"), TO_PROVISIONED,
     not_specified("gsib")),
    ("PAY_PER_REQUEST, the first Create with throughput",
     [create("gsia"), create("gsib", key="i", pt=PT)], defs("h", "i"), TO_ON_DEMAND,
     not_on_demand("gsib")),
    ("PROVISIONED, ahead of an undefined key", [create("gsin", key="zz")], defs("h"),
     TO_PROVISIONED, not_specified("gsin")),
    ("PAY_PER_REQUEST, ahead of an undefined key", [create("gsin", key="zz", pt=PT)], defs("h"),
     TO_ON_DEMAND, not_on_demand("gsin")),
    ("PROVISIONED, after no AttributeDefinitions", [create("gsin")], None, TO_PROVISIONED,
     f"{INVALID}AttributeDefinitions is not specified for index: gsin"),
    ("PAY_PER_REQUEST, after no AttributeDefinitions", [create("gsin", pt=PT)], None,
     TO_ON_DEMAND, f"{INVALID}AttributeDefinitions is not specified for index: gsin"),
    ("PROVISIONED, after two actions in an element",
     [{"Create": create("gsin")["Create"], "Delete": {"IndexName": "other"}}], defs("h"),
     TO_PROVISIONED,
     f"{INVALID}Only one global secondary index action is allowed per "
     "GlobalSecondaryIndexUpdate object"),
    ("PAY_PER_REQUEST, ahead of an index Update with WarmThroughput and throughput",
     [create("gsin", pt=PT),
      {"Update": {"IndexName": "gsi2", "WarmThroughput": {"ReadUnitsPerSecond": 13000},
                  "ProvisionedThroughput": PT}}],
     defs("h"), TO_ON_DEMAND, not_on_demand("gsin")),
]
for _mode, _members, _pt, _expected in (
    ("PROVISIONED", TO_PROVISIONED, None, not_specified("gsin")),
    ("PAY_PER_REQUEST", TO_ON_DEMAND, PT, not_on_demand("gsin")),
):
    for _label, _extra in (
        ("a stream disable", {"StreamSpecification": {"StreamEnabled": False}}),
        ("a stream enable without a view type", {"StreamSpecification": {"StreamEnabled": True}}),
        ("a stream enable with a view type",
         {"StreamSpecification": {"StreamEnabled": True, "StreamViewType": "NEW_IMAGE"}}),
        ("a table WarmThroughput", {"WarmThroughput": {"ReadUnitsPerSecond": 13000}}),
    ):
        BILLING_MODE_ORDER.append(
            (f"{_mode}, ahead of {_label}", [create("gsin", pt=_pt)], defs("h"),
             {**_members, **_extra}, _expected)
        )


def table_name():
    return f"extenddb-test-{uuid.uuid4().hex[:12]}"


def reset(client, name):
    """Give ``name`` back exactly the index ``gexist``: delete any other index
    and create ``gexist`` again if a row deleted it, one change at a time."""
    for _ in range(60):
        wait_for_active(client, name)
        table = client.describe_table(TableName=name)["Table"]
        gsis = table.get("GlobalSecondaryIndexes", [])
        if any(g.get("IndexStatus", "ACTIVE") != "ACTIVE" for g in gsis):
            time.sleep(1)
            continue
        extra = [g["IndexName"] for g in gsis if g["IndexName"] != "gexist"]
        if extra:
            updates = [{"Delete": {"IndexName": extra[0]}}]
        elif not gsis:
            provisioned = table.get("BillingModeSummary", {}).get("BillingMode") != "PAY_PER_REQUEST"
            index = dict(EXISTING, ProvisionedThroughput=PT) if provisioned else EXISTING
            updates = [{"Create": index}]
        else:
            return
        client.update_table(
            TableName=name,
            AttributeDefinitions=defs("pk", "g"),
            GlobalSecondaryIndexUpdates=updates,
        )
    raise AssertionError(f"{name} did not get back to the index gexist")


def update(client, table, updates, definitions, members=None):
    request = {"TableName": table, "GlobalSecondaryIndexUpdates": updates, **(members or {})}
    if definitions is not None:
        request["AttributeDefinitions"] = definitions
    return client.update_table(**request)


@pytest.mark.parametrize(
    "table, updates, definitions, expected, members",
    [(row[1:] + ({},))[:5] for row in FIRST + BEFORE],
    ids=[row[0] for row in FIRST + BEFORE],
)
def test_refused_and_the_table_unchanged(
    dynamodb_client_no_validation, tables, table, updates, definitions, expected, members
):
    client = dynamodb_client_no_validation
    name = tables[table]
    try:
        assert refused(lambda: update(client, name, updates, definitions, members)) == expected
        wait_for_active(client, name)
        described = client.describe_table(TableName=name)["Table"]
        assert [g["IndexName"] for g in described["GlobalSecondaryIndexes"]] == ["gexist"]
    finally:
        reset(client, name)


def test_a_stream_change_answers_first(dynamodb_client_no_validation):
    client = dynamodb_client_no_validation
    with scoped_table(
        client,
        BillingMode="PROVISIONED",
        ProvisionedThroughput=PT,
        AttributeDefinitions=defs("pk"),
    ) as name:
        request = {
            "TableName": name,
            "GlobalSecondaryIndexUpdates": [create("gsin")],
            "AttributeDefinitions": defs("h"),
            "StreamSpecification": {"StreamEnabled": True, "StreamViewType": "KEYS_ONLY"},
        }
        assert refused(lambda: client.update_table(**request)) == (
            f"{INVALID}You cannot create or delete index while changing stream status"
        )
        wait_for_active(client, name)
        assert "GlobalSecondaryIndexes" not in client.describe_table(TableName=name)["Table"]


def test_an_index_the_on_demand_table_has_answers_first(dynamodb_client_no_validation, tables):
    client = dynamodb_client_no_validation
    name = tables["ppr"]
    try:
        message = refused(lambda: update(client, name, [create("gexist", pt=PT)], defs("h")))
        assert "already exists" in message, message
    finally:
        reset(client, name)


def answer(call):
    """The error code and message of ``call``, or ``None`` if it succeeds."""
    try:
        call()
    except ClientError as e:
        return e.response["Error"]["Code"], e.response["Error"]["Message"]
    return None


PROVISIONED = {
    "BillingMode": "PROVISIONED",
    "ProvisionedThroughput": PT,
    "AttributeDefinitions": defs("pk"),
    "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
}


def test_a_creating_table_answers_its_status_first(dynamodb_client_no_validation):
    client = dynamodb_client_no_validation
    name = table_name()
    client.create_table(TableName=name, **PROVISIONED)
    try:
        got = answer(lambda: update(client, name, [create("gsin")], defs("h")))
        if client.describe_table(TableName=name)["Table"]["TableStatus"] != "CREATING":
            pytest.skip("the table was ACTIVE before the request was answered")
        # The service's message differs ("Table is being created: <name>").
        assert got is not None and got[0] == "ResourceInUseException", got
    finally:
        wait_for_active(client, name)
        client.delete_table(TableName=name)


def test_a_deleting_table_answers_its_status_first(dynamodb_client_no_validation):
    client = dynamodb_client_no_validation
    name = table_name()
    client.create_table(TableName=name, **PROVISIONED)
    try:
        wait_for_active(client, name)
    except BaseException:
        client.delete_table(TableName=name)
        raise
    client.delete_table(TableName=name)
    got = answer(lambda: update(client, name, [create("gsin")], defs("h")))
    try:
        status = client.describe_table(TableName=name)["Table"]["TableStatus"]
    except client.exceptions.ResourceNotFoundException:
        status = None
    if status != "DELETING":
        pytest.skip("the table was gone before the request was answered")
    assert got == (
        "ResourceInUseException",
        f"Attempt to change a resource which is still in use: Table is being deleted: {name}",
    )


@pytest.mark.parametrize("throughput", [None, PT], ids=["without", "with"])
def test_a_missing_table_answers_first(dynamodb_client, unique_table_name, throughput):
    with pytest.raises(ClientError) as ei:
        update(dynamodb_client, unique_table_name, [create("gsin", pt=throughput)], defs("h"))
    assert ei.value.response["Error"]["Code"] == "ResourceNotFoundException"


@pytest.mark.parametrize("throughput", [None, PT], ids=["without", "with"])
@pytest.mark.parametrize(
    "member, expected", [row[1:] for row in COMPANIONS], ids=[row[0] for row in COMPANIONS]
)
def test_a_table_member_answers_ahead_of_a_missing_table(
    dynamodb_client_no_validation, unique_table_name, member, expected, throughput
):
    # Measured on 2026-12-19 on a table that does not exist, twice each.
    client = dynamodb_client_no_validation
    assert (
        refused(
            lambda: update(
                client, unique_table_name, [create("gsin", pt=throughput)], defs("h"), member
            )
        )
        == expected
    )


@pytest.mark.parametrize(
    "updates, members, expected",
    [row[1:] for row in WITH_BILLING_MODE],
    ids=[row[0] for row in WITH_BILLING_MODE],
)
def test_the_request_s_billing_mode_answers_ahead_of_a_missing_table(
    dynamodb_client_no_validation, unique_table_name, updates, members, expected
):
    # Measured on 2026-12-20 on a table that does not exist, twice each.
    client = dynamodb_client_no_validation
    got = refused(lambda: update(client, unique_table_name, updates, defs("h"), members))
    assert got == expected


@pytest.mark.parametrize(
    "updates, definitions, members, expected",
    [row[1:] for row in BILLING_MODE_ORDER],
    ids=[row[0] for row in BILLING_MODE_ORDER],
)
def test_the_request_s_billing_mode_against_the_other_rules(
    dynamodb_client_no_validation, unique_table_name, updates, definitions, members, expected
):
    # Measured on 2026-12-20 on a table that does not exist, twice each.
    client = dynamodb_client_no_validation
    got = refused(lambda: update(client, unique_table_name, updates, definitions, members))
    assert got == expected
