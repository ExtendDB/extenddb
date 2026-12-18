# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""Dual-target wire tests for the order of the members of a number set in an
item that a request returns.

DynamoDB lists the members of an NS in numeric order, whatever order they
were written in. It does so in the item of GetItem, Query, Scan, BatchGetItem
and TransactGetItems, in a projection, in the Attributes of ReturnValues, in
the item of a failed condition of PutItem, UpdateItem, DeleteItem and
TransactWriteItems, and for an NS inside a list or a map. Two members whose
nearest binary64 values are equal keep their exact order. A PartiQL answer
and a stream record list the members in another order (#2292). ExtendDB lists
them there in the text order of the members, which is DynamoDB's order for
the three sets of the PartiQL and stream rows below.

Runs against real DynamoDB (EXTENDDB_TEST_ENDPOINT unset, AWS credentials) and
against an extenddb server (EXTENDDB_TEST_ENDPOINT set) with identical
assertions. Every expected answer was measured in us-east-1 on 2026-12-15 and
2026-12-16, each request twice.
"""

from __future__ import annotations

import os
import time

import boto3
import pytest
from botocore.exceptions import ClientError

from conftest import scoped_table

SMALL = ["10", "9", "-1", "1.5", "0", "1e2", "0.001", "-0.5"]
SMALL_READ = ["-1", "-0.5", "0", "0.001", "1.5", "9", "10", "100"]

DIGITS = "12345678901234567890123456789012345678"
NEXT = "12345678901234567890123456789012345679"
LARGEST = "9.9999999999999999999999999999999999999E+125"
LARGEST_READ = "9" * 38 + "0" * 88
SMALLEST_READ = "0." + "0" * 129 + "1"
BELOW = "9" * 37 + ".9"
ABOVE = "1" + "0" * 36 + "1"
TENTH = "-0.1000000000000000055511151231257827"
WIDE = [
    "9", "10", "100", "-1", "-0.5", f"-{DIGITS}", f"-{NEXT}", DIGITS, NEXT, ABOVE, BELOW,
    "-0.1", TENTH, "1", "1.0000000000000001", "0.99999999999999999", "-7E1", "2.5E-3",
    "123E-2", LARGEST, f"-{LARGEST}", "1E-130", "-1E-130",
]
WIDE_READ = [
    f"-{LARGEST_READ}", f"-{NEXT}", f"-{DIGITS}", "-70", "-1", "-0.5", TENTH, "-0.1",
    f"-{SMALLEST_READ}", SMALLEST_READ, "0.0025", "0.99999999999999999", "1",
    "1.0000000000000001", "1.23", "9", "10", "100", BELOW, ABOVE, DIGITS, NEXT, LARGEST_READ,
]


# The written sets of the PartiQL and stream rows, and the order DynamoDB
# lists them in there (measured 2026-12-16).
TEXT_ORDER = [(["9", "10"], ["10", "9"]), (["10", "9"], ["10", "9"]),
              (["-0.5", "-1"], ["-0.5", "-1"])]
TEXT_ORDER_IDS = ["9-10", "10-9", "negative"]


@pytest.fixture(scope="module")
def table(dynamodb_client):
    stream = {"StreamEnabled": True, "StreamViewType": "NEW_AND_OLD_IMAGES"}
    with scoped_table(dynamodb_client, StreamSpecification=stream) as name:
        yield name


@pytest.fixture(scope="module")
def streams_client(endpoint_url):
    kwargs: dict = {
        "service_name": "dynamodbstreams",
        "region_name": os.environ.get("AWS_DEFAULT_REGION", "us-east-1"),
    }
    if endpoint_url:
        kwargs["endpoint_url"] = endpoint_url
        if endpoint_url.startswith("https://"):
            kwargs["verify"] = False
    return boto3.client(**kwargs)


def _put(client, table, pk, **attributes):
    client.put_item(TableName=table, Item={"pk": {"S": pk}, **attributes})


def _get(client, table, pk, **kwargs):
    return client.get_item(
        TableName=table, Key={"pk": {"S": pk}}, ConsistentRead=True, **kwargs
    )["Item"]


def _get_item(client, table, pk, members):
    _put(client, table, pk, ns={"NS": members})
    return _get(client, table, pk)["ns"]["NS"]


def _projection(client, table, pk, members):
    _put(client, table, pk, ns={"NS": members})
    return _get(client, table, pk, ProjectionExpression="ns")["ns"]["NS"]


def _query(client, table, pk, members):
    _put(client, table, pk, ns={"NS": members})
    items = client.query(
        TableName=table,
        KeyConditionExpression="pk = :p",
        ExpressionAttributeValues={":p": {"S": pk}},
        ConsistentRead=True,
    )["Items"]
    return items[0]["ns"]["NS"]


def _scan(client, table, pk, members):
    _put(client, table, pk, ns={"NS": members})
    items = client.scan(
        TableName=table,
        FilterExpression="pk = :p",
        ExpressionAttributeValues={":p": {"S": pk}},
        ConsistentRead=True,
    )["Items"]
    return items[0]["ns"]["NS"]


def _batch_get(client, table, pk, members):
    _put(client, table, pk, ns={"NS": members})
    answer = client.batch_get_item(
        RequestItems={table: {"Keys": [{"pk": {"S": pk}}], "ConsistentRead": True}}
    )
    return answer["Responses"][table][0]["ns"]["NS"]


def _transact_get(client, table, pk, members):
    _put(client, table, pk, ns={"NS": members})
    answer = client.transact_get_items(
        TransactItems=[{"Get": {"TableName": table, "Key": {"pk": {"S": pk}}}}]
    )
    return answer["Responses"][0]["Item"]["ns"]["NS"]


def _all_old(client, table, pk, members):
    _put(client, table, pk, ns={"NS": members})
    answer = client.put_item(TableName=table, Item={"pk": {"S": pk}}, ReturnValues="ALL_OLD")
    return answer["Attributes"]["ns"]["NS"]


def _updated_new(client, table, pk, members):
    answer = client.update_item(
        TableName=table,
        Key={"pk": {"S": pk}},
        UpdateExpression="SET ns = :n",
        ExpressionAttributeValues={":n": {"NS": members}},
        ReturnValues="UPDATED_NEW",
    )
    return answer["Attributes"]["ns"]["NS"]


def _add_all_new(client, table, pk, members):
    half = len(members) // 2
    _put(client, table, pk, ns={"NS": members[:half]})
    answer = client.update_item(
        TableName=table,
        Key={"pk": {"S": pk}},
        UpdateExpression="ADD ns :n",
        ExpressionAttributeValues={":n": {"NS": members[half:]}},
        ReturnValues="ALL_NEW",
    )
    return answer["Attributes"]["ns"]["NS"]


def _delete_all_old(client, table, pk, members):
    _put(client, table, pk, ns={"NS": members})
    answer = client.delete_item(TableName=table, Key={"pk": {"S": pk}}, ReturnValues="ALL_OLD")
    return answer["Attributes"]["ns"]["NS"]


def _failed(write, member="Item"):
    """The item of the failed condition of `write`."""
    with pytest.raises(ClientError) as failed:
        write()
    answer = failed.value.response
    item = answer["CancellationReasons"][0]["Item"] if member == "reason" else answer["Item"]
    return item["ns"]["NS"]


ABSENT = {"ConditionExpression": "attribute_not_exists(pk)",
          "ReturnValuesOnConditionCheckFailure": "ALL_OLD"}


def _put_condition(client, table, pk, members):
    _put(client, table, pk, ns={"NS": members})
    return _failed(lambda: client.put_item(TableName=table, Item={"pk": {"S": pk}}, **ABSENT))


def _update_condition(client, table, pk, members):
    _put(client, table, pk, ns={"NS": members})
    return _failed(lambda: client.update_item(
        TableName=table, Key={"pk": {"S": pk}}, UpdateExpression="SET x = :x",
        ExpressionAttributeValues={":x": {"S": "x"}}, **ABSENT))


def _delete_condition(client, table, pk, members):
    _put(client, table, pk, ns={"NS": members})
    return _failed(lambda: client.delete_item(TableName=table, Key={"pk": {"S": pk}}, **ABSENT))


def _transact_write_condition(client, table, pk, members):
    _put(client, table, pk, ns={"NS": members})
    check = {"TableName": table, "Key": {"pk": {"S": pk}}, **ABSENT}
    return _failed(lambda: client.transact_write_items(TransactItems=[{"ConditionCheck": check}]),
                   "reason")


def _in_list(client, table, pk, members):
    _put(client, table, pk, l={"L": [{"NS": members}]})
    return _get(client, table, pk)["l"]["L"][0]["NS"]


def _in_map(client, table, pk, members):
    _put(client, table, pk, m={"M": {"x": {"NS": members}}})
    return _get(client, table, pk)["m"]["M"]["x"]["NS"]


READS = {
    "get-item": _get_item,
    "projection": _projection,
    "query": _query,
    "scan": _scan,
    "batch-get-item": _batch_get,
    "transact-get-items": _transact_get,
    "put-item-all-old": _all_old,
    "update-item-updated-new": _updated_new,
    "update-item-add-all-new": _add_all_new,
    "delete-item-all-old": _delete_all_old,
    "put-item-condition-item": _put_condition,
    "update-item-condition-item": _update_condition,
    "delete-item-condition-item": _delete_condition,
    "transact-write-items-reason-item": _transact_write_condition,
    "in-list": _in_list,
    "in-map": _in_map,
}


@pytest.mark.parametrize("members, expected", [(SMALL, SMALL_READ), (WIDE, WIDE_READ)],
                         ids=["small", "wide"])
@pytest.mark.parametrize("read", list(READS))
def test_a_number_set_is_listed_in_numeric_order(dynamodb_client, table, read, members,
                                                 expected):
    pk = f"{read}-{len(members)}"
    assert READS[read](dynamodb_client, table, pk, members) == expected


def test_an_add_answer_lists_its_number_set_in_numeric_order(dynamodb_client, table):
    """The string sets of the same answer keep their code point order."""
    _put(dynamodb_client, table, "add-answer", ss={"SS": ["b", "a", "B", "\uff5e", "\U0001F600"]},
         ns={"NS": ["10", "9", "1e2", "-1"]})
    answer = dynamodb_client.update_item(
        TableName=table,
        Key={"pk": {"S": "add-answer"}},
        UpdateExpression="ADD ss :s, ns :n SET s2 = :v",
        ExpressionAttributeValues={
            ":s": {"SS": ["c", ""]},
            ":n": {"NS": ["5", "-3"]},
            ":v": {"SS": ["z", "y"]},
        },
        ReturnValues="ALL_NEW",
    )["Attributes"]
    assert answer["ns"] == {"NS": ["-3", "-1", "5", "9", "10", "100"]}
    assert answer["ss"] == {"SS": ["", "B", "a", "b", "c", "\uff5e", "\U0001F600"]}
    assert answer["s2"] == {"SS": ["y", "z"]}


def _statement(pk, table, condition=""):
    return f"UPDATE \"{table}\" SET x = 'r' WHERE pk = '{pk}'{condition}"


def _select_statement(pk, table):
    return f"SELECT ns FROM \"{table}\" WHERE pk = '{pk}'"


def _select(client, table, pk):
    answer = client.execute_statement(Statement=_select_statement(pk, table), ConsistentRead=True)
    return answer["Items"][0]["ns"]["NS"]


def _batch_select(client, table, pk):
    statement = {"Statement": _select_statement(pk, table), "ConsistentRead": True}
    answer = client.batch_execute_statement(Statements=[statement])
    return answer["Responses"][0]["Item"]["ns"]["NS"]


def _transaction_select(client, table, pk):
    answer = client.execute_transaction(
        TransactStatements=[{"Statement": _select_statement(pk, table)}])
    return answer["Responses"][0]["Item"]["ns"]["NS"]


def _returning(client, table, pk):
    answer = client.execute_statement(Statement=_statement(pk, table, " RETURNING ALL OLD *"))
    return answer["Items"][0]["ns"]["NS"]


def _statement_condition(client, table, pk):
    return _failed(lambda: client.execute_statement(
        Statement=_statement(pk, table, " AND x = 'absent'"),
        ReturnValuesOnConditionCheckFailure="ALL_OLD"))


def _transaction_condition(client, table, pk):
    statement = {"Statement": _statement(pk, table, " AND x = 'absent'"),
                 "ReturnValuesOnConditionCheckFailure": "ALL_OLD"}
    return _failed(lambda: client.execute_transaction(TransactStatements=[statement]), "reason")


def _batch_condition(client, table, pk):
    statement = {"Statement": _statement(pk, table, " AND x = 'absent'"),
                 "ReturnValuesOnConditionCheckFailure": "ALL_OLD"}
    answer = client.batch_execute_statement(Statements=[statement])
    return answer["Responses"][0]["Error"]["Item"]["ns"]["NS"]


PARTIQL = {
    "execute-statement-select": _select,
    "batch-execute-statement-select": _batch_select,
    "execute-transaction-select": _transaction_select,
    "execute-statement-returning": _returning,
    "execute-statement-condition-item": _statement_condition,
    "execute-transaction-reason-item": _transaction_condition,
    "batch-execute-statement-error-item": _batch_condition,
}


@pytest.mark.parametrize("members, expected", TEXT_ORDER, ids=TEXT_ORDER_IDS)
@pytest.mark.parametrize("read", list(PARTIQL))
def test_a_partiql_answer_keeps_the_text_order(dynamodb_client, table, read, members, expected):
    pk = f"{read}-{'-'.join(members)}"
    _put(dynamodb_client, table, pk, ns={"NS": members})
    assert PARTIQL[read](dynamodb_client, table, pk) == expected


def _stream_images(streams, client, table, pk, count):
    """The (event, image, NS) of the stream records of `pk`, in stream order."""
    arn = client.describe_table(TableName=table)["Table"]["LatestStreamArn"]
    shards = streams.describe_stream(StreamArn=arn)["StreamDescription"]["Shards"]
    iterators = [
        streams.get_shard_iterator(
            StreamArn=arn, ShardId=shard["ShardId"], ShardIteratorType="TRIM_HORIZON"
        )["ShardIterator"]
        for shard in shards
    ]
    images = []
    deadline = time.monotonic() + 60
    while iterators and len(images) < count and time.monotonic() < deadline:
        # DynamoDB Streams serves at most 5 GetRecords calls a second on a shard.
        time.sleep(0.25)
        page = streams.get_records(ShardIterator=iterators[0])
        for record in page["Records"]:
            if record["dynamodb"]["Keys"]["pk"]["S"] == pk:
                for image in ("OldImage", "NewImage"):
                    if image in record["dynamodb"]:
                        members = record["dynamodb"][image]["ns"]["NS"]
                        images.append((record["eventName"], image, members))
        following = page.get("NextShardIterator")
        iterators = iterators[1:] + ([following] if following else [])
    return images


@pytest.mark.parametrize("members, expected", TEXT_ORDER, ids=TEXT_ORDER_IDS)
def test_a_stream_record_keeps_the_text_order(dynamodb_client, streams_client, table, members,
                                              expected):
    pk = f"stream-{'-'.join(members)}"
    key = {"pk": {"S": pk}}
    _put(dynamodb_client, table, pk, ns={"NS": members})
    dynamodb_client.update_item(TableName=table, Key=key, UpdateExpression="SET x = :x",
                                ExpressionAttributeValues={":x": {"S": "x"}})
    dynamodb_client.delete_item(TableName=table, Key=key)
    assert _stream_images(streams_client, dynamodb_client, table, pk, 4) == [
        ("INSERT", "NewImage", expected),
        ("MODIFY", "OldImage", expected),
        ("MODIFY", "NewImage", expected),
        ("REMOVE", "OldImage", expected),
    ]
