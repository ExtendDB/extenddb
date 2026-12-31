# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""A `TableName` ARN of another partition or region.

Measured against the service in us-east-1 on 24 December 2026, each request
sent twice with the same answer. A partition other than `aws`, then a region
other than the server's, is answered ahead of the table segment, the account
and the resource type. The control-plane operations answer `Invalid AWS
partition in '<arn>'` or `Invalid AWS region in '<arn>'`; an account that does
not exist is answered first there with `Access is denied`. The item operations and the
transaction members give `Invalid AWS partition` or `Invalid AWS region` in the
frame at the member's location, and the batch operations the map-key list. On
the item operations an empty region gets the `Valid ARN format is ...` frame
ahead of a bad partition or vendor. An empty partition gets that frame on every
operation, ahead of every other segment.
"""

import json

import pytest
from botocore import xform_name
from botocore.exceptions import ClientError

from helpers import unique_name, wait_for_active, wait_for_deleted

MAP_KEYS_ARN = (
    "Map keys must satisfy constraint: [Valid resource name or resource arn must be given. "
    "Valid resource arn format is "
    "'arn:<awsPartition>:<vendor>:<region>:<subscriber>:resourceType/resourceName', "
    "where Resource name must have length less than or equal to 255, "
    "Resource name must have length greater than or equal to 3, "
    "Resource name must satisfy regular expression pattern: [a-zA-Z0-9_.-]+]"
)
FRAME = (
    "Valid ARN format is "
    "'arn:<awsPartition>:<vendor>:<region>:<subscriber>:resourceType/resourceName', "
    "where Resource name must have length less than or equal to 255, "
    "Resource name must have length greater than or equal to 3, "
    "Resource name must satisfy regular expression pattern: [a-zA-Z0-9_.-]+"
)
KEY = {"pk": {"S": "a"}}


@pytest.fixture(scope="module")
def table(raw_client):
    name = unique_name("arnpr")
    raw_client.create_table(
        TableName=name,
        BillingMode="PAY_PER_REQUEST",
        KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}],
        AttributeDefinitions=[{"AttributeName": "pk", "AttributeType": "S"}],
    )
    wait_for_active(raw_client, name)
    arn = raw_client.describe_table(TableName=name)["Table"]["TableArn"]
    _, _, _, region, account, _ = arn.split(":", 5)
    # us-east-1 is the other region on any other server, so a check against a
    # fixed us-east-1 instead of the server's region fails here.
    other = "us-east-1" if region != "us-east-1" else "us-west-2"
    yield {"name": name, "region": region, "other": other, "account": account}
    try:
        raw_client.delete_table(TableName=name)
        wait_for_deleted(raw_client, name)
    except Exception:
        pass


def _cases(t):
    """(ARN, control-plane segment or None for the frame at tableName, item
    constraint)."""
    n, r, o, a = t["name"], t["region"], t["other"], t["account"]
    return [
        (f"arn:aws-cn:dynamodb:{r}:{a}:table/{n}", "AWS partition", "Invalid AWS partition"),
        (f"arn:foo:dynamodb:{r}:{a}:table/{n}", "AWS partition", "Invalid AWS partition"),
        (f"arn:AWS:dynamodb:{r}:{a}:table/{n}", "AWS partition", "Invalid AWS partition"),
        (f"arn:aws-cn:dynamodb:{o}:{a}:table/{n}", "AWS partition", "Invalid AWS partition"),
        (f"arn:aws-cn:dynamodb:{r}:{a}:table/ab", "AWS partition", "Invalid AWS partition"),
        (f"arn:aws-cn:dynamodb:{r}:{a}:table/", "AWS partition", "Invalid AWS partition"),
        (f"arn:aws-cn:dynamodb:{r}:{a}:backup/{n}", "AWS partition", "Invalid AWS partition"),
        (f"arn:aws-cn:s3:{r}:{a}:table/{n}", "AWS partition", "Invalid AWS partition"),
        (f"arn:aws:dynamodb:{o}:{a}:table/{n}", "AWS region", "Invalid AWS region"),
        (f"arn:aws:dynamodb:{r.upper()}:{a}:table/{n}", "AWS region", "Invalid AWS region"),
        (f"arn:aws:dynamodb:{o}:{a}:table/ab", "AWS region", "Invalid AWS region"),
        (f"arn:aws:dynamodb:{o}:{a}:table/a*b", "AWS region", "Invalid AWS region"),
        (f"arn:aws:dynamodb:{o}:{a}:table/" + "x" * 256, "AWS region", "Invalid AWS region"),
        (f"arn:aws:dynamodb:{o}:{a}:table/", "AWS region", "Invalid AWS region"),
        (f"arn:aws:dynamodb:{o}:{a}:backup/{n}", "AWS region", "Invalid AWS region"),
        (f"arn:aws:s3:{o}:{a}:table/{n}", "vendor code", "Invalid vendor code"),
        (f"arn:aws:dynamodb::{a}:table/{n}", "AWS region", FRAME),
        (f"arn:aws:dynamodb::{a}:table/ab", "AWS region", FRAME),
        (f"arn:aws-cn:dynamodb::{a}:table/{n}", "AWS partition", FRAME),
        (f"arn:aws:s3::{a}:table/{n}", "vendor code", FRAME),
        (f"arn:aws:dynamodb:us-ea\u0000st-1:{a}:table/{n}", "AWS region", "Invalid AWS region"),
        (f"arn:aws:dynamodb:xx-nowhere-9:{a}:table/{n}", "AWS region", "Invalid AWS region"),
        (f"arn:aws-cn:dynamodb::{a}:global-table/{n}", "AWS partition", FRAME),
        (f"arn:aws-cn:s3:{r}:{a}:bucket/x", "AWS partition", "Invalid AWS partition"),
        (f"arn:aws:s3:{r}:{a}:bucket/x", "vendor code", "Invalid vendor code"),
        (f"arn:aws-cn:dynamodb:{r}:{a}:table/{n}/index/i1", None, FRAME),
        (f"arn:aws:dynamodb:{o}:{a}:table/{n}/index/i1", None, FRAME),
        (f"arn::dynamodb:{o}:{a}:table/{n}", None, FRAME),
        (f"arn::dynamodb:{r}:{a}:table/{n}", None, FRAME),
        (f"arn::dynamodb::{a}:table/{n}", None, FRAME),
        (f"arn::dynamodb:{o}:{a}:table/ab", None, FRAME),
        (f"arn::s3:{r}:{a}:table/{n}", None, FRAME),
    ]


def _message(call):
    with pytest.raises(ClientError) as exc:
        call()
    err = exc.value.response
    assert err["ResponseMetadata"]["HTTPStatusCode"] == 400
    assert err["Error"]["Code"] == "ValidationException", err["Error"]
    return err["Error"]["Message"]


def _at(arn, location, constraint):
    return (
        f"1 validation error detected: Value '{arn}' at '{location}' failed to satisfy "
        f"constraint: {constraint}"
    )


def test_control_plane_operations_name_the_segment(raw_client, table):
    for arn, segment, constraint in _cases(table):
        if segment:
            want = f"1 validation error detected: Invalid {segment} in '{arn}'"
        else:
            want = _at(arn, "tableName", constraint)
        for call in [
            lambda: raw_client.describe_table(TableName=arn),
            lambda: raw_client.describe_time_to_live(TableName=arn),
            lambda: raw_client.describe_continuous_backups(TableName=arn),
            lambda: raw_client.update_table(TableName=arn, BillingMode="PAY_PER_REQUEST"),
            lambda: raw_client.list_backups(TableName=arn),
            lambda: raw_client.create_backup(TableName=arn, BackupName="b794"),
            lambda: raw_client.delete_table(TableName=arn),
        ]:
            assert _message(call) == want, arn


def test_item_operations_give_the_segment_at_table_name(raw_client, table):
    for arn, _, constraint in _cases(table):
        want = _at(arn, "tableName", constraint)
        for call in [
            lambda: raw_client.get_item(TableName=arn, Key=KEY),
            lambda: raw_client.put_item(TableName=arn, Item={"pk": {"S": "p"}}),
            lambda: raw_client.update_item(
                TableName=arn, Key=KEY, UpdateExpression="SET v = :v",
                ExpressionAttributeValues={":v": {"N": "1"}}),
            lambda: raw_client.delete_item(TableName=arn, Key=KEY),
            lambda: raw_client.query(
                TableName=arn, KeyConditionExpression="pk = :p",
                ExpressionAttributeValues={":p": {"S": "a"}}),
            lambda: raw_client.scan(TableName=arn),
        ]:
            assert _message(call) == want


def test_transaction_members_give_the_segment_at_their_location(raw_client, table):
    for arn, _, constraint in _cases(table):
        get = "transactItems.1.member.get.tableName"
        assert _message(lambda: raw_client.transact_get_items(
            TransactItems=[{"Get": {"TableName": arn, "Key": KEY}}])) == _at(arn, get, constraint)
        check = "transactItems.1.member.conditionCheck.tableName"
        assert _message(lambda: raw_client.transact_write_items(TransactItems=[{
            "ConditionCheck": {"TableName": arn, "Key": KEY,
                               "ConditionExpression": "attribute_exists(pk)"}}])) == _at(
            arn, check, constraint)


def test_a_limit_below_one_is_answered_before_any_arn_fault(raw_client, table):
    n, r, o, a = table["name"], table["region"], table["other"], table["account"]
    want = (
        "1 validation error detected: Value at 'Limit' failed to satisfy constraint: "
        "Member must have value greater than or equal to 1"
    )
    for arn in [
        f"arn:aws:dynamodb:{o}:{a}:table/{n}",
        f"arn:aws:dynamodb:{o}:{a}:table/ab",
        f"arn:aws-cn:dynamodb:{r}:{a}:table/{n}",
        f"arn:aws:dynamodb::{a}:table/{n}",
        f"arn:aws:s3:{o}:{a}:table/{n}",
        f"arn:aws:dynamodb:{o}:{a}:table/{n}/index/i1",
        f"arn:aws:dynamodb:{r}:{a}:table/a*b",
        f"arn:aws:dynamodb:{r}:12345:table/{n}",
        "arn:bogus",
    ]:
        assert _message(lambda: raw_client.scan(TableName=arn, Limit=0)) == want, arn
        assert _message(lambda: raw_client.query(
            TableName=arn, Limit=0, KeyConditionExpression="pk = :p",
            ExpressionAttributeValues={":p": {"S": "a"}})) == want, arn


def test_every_faulty_transaction_member_is_listed_in_order(raw_client, table):
    r, o, a = table["region"], table["other"], table["account"]
    other = f"arn:aws:dynamodb:{o}:{a}:table/ab"
    cn = f"arn:aws-cn:dynamodb:{r}:{a}:table/ab"
    own = f"arn:aws:dynamodb:{r}:{a}:table/ab"
    own_long = f"arn:aws:dynamodb:{r}:{a}:table/" + "a" * 256
    short = "Member must have length greater than or equal to 3"
    arn_short = "Table name of ARN must have length greater than or equal to 3"
    arn_long = "Table name of ARN must have length less than or equal to 255"
    region = "Invalid AWS region"

    for op, member, call in [
        ("Put", "put", raw_client.transact_write_items),
        ("Get", "get", raw_client.transact_get_items),
    ]:
        def at(value, i, constraint):
            return (f"Value '{value}' at 'transactItems.{i}.member.{member}.tableName' "
                    f"failed to satisfy constraint: {constraint}")

        def item(name):
            body = {"Item": KEY} if op == "Put" else {"Key": KEY}
            return {op: {"TableName": name, **body}}

        for names, clauses in [
            (["ab", other], [at("ab", 1, short), at(other, 2, region)]),
            ([other, "ab"], [at(other, 1, region), at("ab", 2, short)]),
            ([other, "ab", cn], [
                at(other, 1, region), at("ab", 2, short),
                at(cn, 3, "Invalid AWS partition")]),
            ([own, other], [at(own, 1, arn_short), at(other, 2, region)]),
            ([other, own_long], [at(other, 1, region), at(own_long, 2, arn_long)]),
        ]:
            want = f"{len(clauses)} validation errors detected: " + "; ".join(clauses)
            items = [item(n) for n in names]
            assert _message(lambda: call(TransactItems=items)) == want, (op, names)


def test_the_member_count_and_token_come_before_member_faults(raw_client, table):
    o, a = table["other"], table["account"]
    other = f"arn:aws:dynamodb:{o}:{a}:table/ab"
    put = {"Put": {"TableName": other, "Item": KEY}}
    get = {"Get": {"TableName": other, "Key": KEY}}
    count = "failed to satisfy constraint: Member must have length less than or equal to 100"
    for call, item in [
        (raw_client.transact_write_items, put),
        (raw_client.transact_get_items, get),
    ]:
        # The service quotes no value here, ExtendDB quotes the member list.
        message = _message(lambda: call(TransactItems=[item] * 101))
        assert message.startswith("1 validation error detected: Value "), message
        assert message.endswith(count), message
    for token, constraint in [("", "greater than or equal to 1"), ("a" * 37, "less than or equal to 36")]:
        want = (
            "1 validation error detected: Value at 'ClientRequestToken' failed to satisfy "
            f"constraint: Member must have length {constraint}"
        )
        for items in [[put], [{"Put": {"TableName": "a*b", "Item": KEY}}]]:
            assert _message(lambda: raw_client.transact_write_items(
                TransactItems=items, ClientRequestToken=token)) == want, token


def test_a_value_of_another_json_type_comes_before_the_token_only(raw_client, table):
    o, a = table["other"], table["account"]
    put = {"Put": {"TableName": f"arn:aws:dynamodb:{o}:{a}:table/ab", "Item": KEY}}
    token = "a" * 37
    for kwargs in [
        {"TransactItems": [{"Put": {"TableName": table["name"], "Item": {"pk": {"S": 5}}}}]},
        {"TransactItems": [put], "ReturnConsumedCapacity": 5},
    ]:
        with pytest.raises(ClientError) as exc:
            raw_client.transact_write_items(ClientRequestToken=token, **kwargs)
        assert exc.value.response["Error"]["Code"] == "SerializationException", kwargs
    want = (
        "1 validation error detected: Value at 'ClientRequestToken' failed to satisfy "
        "constraint: Member must have length less than or equal to 36"
    )
    for kwargs in [
        {"TransactItems": [put], "ReturnConsumedCapacity": "NOPE"},
        {"TransactItems": [{"Put": {**put["Put"], "Item": {"pk": {"B": "!"}}}}]},
    ]:
        assert _message(lambda: raw_client.transact_write_items(
            ClientRequestToken=token, **kwargs)) == want, kwargs
    count = "failed to satisfy constraint: Member must have length less than or equal to 100"
    for kwargs in [
        {"TransactItems": [{"Put": {**put["Put"], "Item": {"pk": {}}}}] * 101},
        {"TransactItems": [put] * 101, "ReturnConsumedCapacity": "total"},
    ]:
        message = _message(lambda: raw_client.transact_write_items(**kwargs))
        assert message.endswith(count), kwargs


def test_batch_keys_get_the_map_key_list(raw_client, table):
    for arn, _, _ in _cases(table):
        for call in [
            lambda: raw_client.batch_get_item(RequestItems={arn: {"Keys": [KEY]}}),
            lambda: raw_client.batch_write_item(
                RequestItems={arn: [{"PutRequest": {"Item": {"pk": {"S": "p"}}}}]}),
        ]:
            message = _message(call)
            # The service writes the whole map in the value and ExtendDB the key.
            assert message.startswith("1 validation error detected: Value '"), message
            value = message.split(" at 'requestItems'")[0]
            assert arn in value or json.dumps(arn)[1:-1] in value, message
            assert message.endswith(
                f"at 'requestItems' failed to satisfy constraint: {MAP_KEYS_ARN}"), message


def test_another_account_is_answered_first_on_the_control_plane_only(raw_client, table):
    n, o = table["name"], table["other"]
    for arn, constraint in [
        (f"arn:aws-cn:dynamodb:{table['region']}:111122223333:table/{n}", "Invalid AWS partition"),
        (f"arn:aws:dynamodb:{o}:111122223333:table/{n}", "Invalid AWS region"),
        (f"arn:aws:dynamodb:{o}::table/{n}", "Invalid AWS region"),
        (f"arn:aws:dynamodb:{o}:12345:table/{n}", "Invalid AWS region"),
    ]:
        with pytest.raises(ClientError) as exc:
            raw_client.describe_table(TableName=arn)
        assert exc.value.response["Error"]["Code"] == "AccessDeniedException"
        assert exc.value.response["Error"]["Message"] == "Access is denied"
        assert _message(lambda: raw_client.get_item(TableName=arn, Key=KEY)) == _at(
            arn, "tableName", constraint)


def _raw(client, operation, body, **params):
    """`operation` with `body` sent as written: botocore cannot serialize a
    value of another JSON type, so the JSON is put in place before signing."""
    payload = json.dumps(body).encode()

    def swap(params, **_kwargs):
        params["body"] = payload

    event = f"before-call.dynamodb.{operation}"
    client.meta.events.register(event, swap, unique_id="arn-raw-body")
    try:
        return getattr(client, xform_name(operation))(**params)
    finally:
        client.meta.events.unregister(event, unique_id="arn-raw-body")


def _code(client, operation, body):
    params = {"RequestItems": {}} if operation.startswith("Batch") else {}
    with pytest.raises(ClientError) as exc:
        _raw(client, operation, body, **params)
    return exc.value.response["Error"]["Code"]


def test_a_value_of_another_json_type_comes_before_the_arn_fault(raw_client, table):
    o, a = table["other"], table["account"]
    arn = f"arn:aws:dynamodb:{o}:{a}:table/T"
    bad = {"pk": {"S": 5}}
    for operation, body in [
        ("Scan", {"TableName": arn, "Limit": "0"}),
        ("Query", {"TableName": arn, "Limit": "0"}),
        ("Scan", {"TableName": arn, "Segment": "x"}),
        ("GetItem", {"TableName": arn, "Key": KEY, "ConsistentRead": 5}),
        ("DeleteItem", {"TableName": arn, "Key": bad}),
        ("UpdateTimeToLive", {"TableName": arn, "TimeToLiveSpecification": {"Enabled": 5, "AttributeName": "t"}}),
        ("TransactGetItems", {"TransactItems": [{"Get": {"TableName": arn, "Key": bad}}]}),
        ("TransactGetItems", {"TransactItems": [{"Get": {"TableName": arn, "Key": KEY}}], "ReturnConsumedCapacity": 5}),
        ("BatchGetItem", {"RequestItems": {arn: {"Keys": [bad]}}}),
        ("BatchWriteItem", {"RequestItems": {arn: [{"PutRequest": {"Item": bad}}]}}),
    ]:
        assert _code(raw_client, operation, body) == "SerializationException", (operation, body)


def test_a_raw_binary_the_service_cannot_decode_comes_before_the_token(raw_client, table):
    o, a = table["other"], table["account"]
    put = {"Put": {"TableName": f"arn:aws:dynamodb:{o}:{a}:table/ab", "Item": {"pk": {"B": "!"}}}}
    body = {"TransactItems": [put], "ClientRequestToken": "a" * 37}
    assert _code(raw_client, "TransactWriteItems", body) == "SerializationException"


def test_enum_faults_follow_the_member_clauses(raw_client, table):
    o, a = table["other"], table["account"]
    arn = f"arn:aws:dynamodb:{o}:{a}:table/ab"
    region = "failed to satisfy constraint: Invalid AWS region"
    capacity = (
        "Value 'NOPE' at 'returnConsumedCapacity' failed to satisfy constraint: "
        "Member must satisfy enum value set: [INDEXES, TOTAL, NONE]"
    )
    metrics = (
        "Value 'NOPE' at 'returnItemCollectionMetrics' failed to satisfy constraint: "
        "Member must satisfy enum value set: [SIZE, NONE]"
    )
    message = _message(lambda: raw_client.transact_write_items(
        TransactItems=[{"Put": {"TableName": arn, "Item": KEY}}],
        ReturnConsumedCapacity="NOPE", ReturnItemCollectionMetrics="NOPE"))
    assert message.startswith("3 validation errors detected: "), message
    assert message.endswith(f"{region}; {capacity}; {metrics}"), message
    message = _message(lambda: raw_client.transact_get_items(
        TransactItems=[{"Get": {"TableName": arn, "Key": KEY}}],
        ReturnConsumedCapacity="NOPE"))
    assert message.startswith("2 validation errors detected: "), message
    assert message.endswith(f"{region}; {capacity}"), message


def test_a_float_limit_is_cut_before_the_arn_fault(raw_client, table):
    o, a = table["other"], table["account"]
    arn = f"arn:aws:dynamodb:{o}:{a}:table/T"
    for limit, cut in [(0.0, 0), (0.5, 0), (-0.5, 0), (-1.5, -1)]:
        with pytest.raises(ClientError) as exc:
            _raw(raw_client, "Scan", {"TableName": arn, "Limit": limit})
        assert exc.value.response["Error"]["Message"] == (
            f"1 validation error detected: Value '{cut}' at 'limit' failed to satisfy "
            "constraint: Member must have value greater than or equal to 1"), limit
    # Below 32 bits the cut is clamped, as the service answers it.
    for limit in (-2147483649.0, -1e10):
        with pytest.raises(ClientError) as exc:
            _raw(raw_client, "Scan", {"TableName": arn, "Limit": limit})
        assert "Value '-2147483648' at 'limit'" in exc.value.response["Error"]["Message"], limit
    # Another fault in the body, or another account, keeps the ARN clause or
    # the service's own answer: no cut.
    for extra in ({"Segment": "x"}, {"ConsistentRead": 5}):
        assert _code(raw_client, "Scan", {"TableName": arn, "Limit": 0.5, **extra}) == (
            "SerializationException"
        ), extra
    foreign = f"arn:aws:dynamodb:{o}:111122223333:table/T"
    with pytest.raises(ClientError) as exc:
        _raw(raw_client, "Scan", {"TableName": foreign, "Limit": 0.5})
    assert "'limit'" not in exc.value.response["Error"]["Message"]


def test_a_validation_fault_keeps_the_arn_clause(raw_client, table):
    o, a = table["other"], table["account"]
    arn = f"arn:aws:dynamodb:{o}:{a}:table/T"
    for operation, body in [
        ("GetItem", {"TableName": arn}),
        ("PutItem", {"TableName": arn}),
        ("DeleteItem", {"TableName": arn, "Key": None}),
        ("GetItem", {"TableName": arn, "Key": {"pk": {"S": None}}}),
        ("GetItem", {"TableName": arn, "Key": {"pk": {"Z": "x"}}}),
        ("CreateTable", {"TableName": arn, "BillingMode": "NOPE"}),
        ("UpdateTimeToLive", {"TableName": arn, "TimeToLiveSpecification": None}),
        ("Scan", {"TableName": arn, "Segment": 1.5}),
    ]:
        assert _code(raw_client, operation, body) == "ValidationException", (operation, body)
    for body in [{"TableName": arn, "ConsistentRead": 1.5}, {"TableName": arn, "Select": 1.5}]:
        assert _code(raw_client, "Scan", body) == "SerializationException", body


def test_a_list_backups_limit_of_another_type_comes_before_the_arn_clause(raw_client, table):
    o, a = table["other"], table["account"]
    arn = f"arn:aws:dynamodb:{o}:{a}:table/T"
    assert _code(raw_client, "ListBackups", {"TableName": arn, "Limit": "x"}) == (
        "SerializationException"
    )
