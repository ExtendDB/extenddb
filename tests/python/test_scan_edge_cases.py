# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""Scan edge case tests: empty table, expression attribute names, numeric filters.

Covers scenarios from external suite: ScanEdgeCaseTests.
Tests run identically against real DynamoDB and extenddb.
"""

from __future__ import annotations

import pytest
from botocore.exceptions import ClientError

from helpers import assert_validation, unique_name, wait_for_active, wait_for_deleted


class TestScanEdgeCases:
    """Scan edge cases from external suite."""

    def test_scan_empty_table(self, table_factory, dynamodb_client):
        """Scan on empty table returns zero items."""
        name = table_factory()
        resp = dynamodb_client.scan(TableName=name)
        assert resp["Count"] == 0
        assert resp["Items"] == []

    def test_scan_all(self, table_factory, dynamodb_client):
        """Scan returns all items in a table."""
        name = table_factory()
        for i in range(10):
            dynamodb_client.put_item(
                TableName=name,
                Item={"pk": {"S": f"k{i}"}, "v": {"N": str(i)}},
            )
        resp = dynamodb_client.scan(TableName=name)
        assert resp["Count"] == 10

    def test_scan_with_expression_attribute_names(self, table_factory, dynamodb_client):
        """Scan with ExpressionAttributeNames for reserved words."""
        name = table_factory()
        dynamodb_client.put_item(
            TableName=name,
            Item={"pk": {"S": "k1"}, "status": {"S": "active"}},
        )
        dynamodb_client.put_item(
            TableName=name,
            Item={"pk": {"S": "k2"}, "status": {"S": "inactive"}},
        )
        resp = dynamodb_client.scan(
            TableName=name,
            FilterExpression="#s = :val",
            ExpressionAttributeNames={"#s": "status"},
            ExpressionAttributeValues={":val": {"S": "active"}},
        )
        assert resp["Count"] == 1
        assert resp["Items"][0]["status"]["S"] == "active"

    def test_scan_with_numeric_filter(self, table_factory, dynamodb_client):
        """Scan with numeric comparison filter."""
        name = table_factory()
        for i in range(10):
            dynamodb_client.put_item(
                TableName=name,
                Item={"pk": {"S": f"k{i}"}, "v": {"N": str(i)}},
            )
        resp = dynamodb_client.scan(
            TableName=name,
            FilterExpression="v > :min",
            ExpressionAttributeValues={":min": {"N": "5"}},
        )
        assert resp["Count"] == 4  # 6, 7, 8, 9

    def test_scan_with_multiple_filters(self, table_factory, dynamodb_client):
        """Scan with multiple filter conditions (AND)."""
        name = table_factory()
        for i in range(10):
            dynamodb_client.put_item(
                TableName=name,
                Item={
                    "pk": {"S": f"k{i}"},
                    "v": {"N": str(i)},
                    "cat": {"S": "even" if i % 2 == 0 else "odd"},
                },
            )
        resp = dynamodb_client.scan(
            TableName=name,
            FilterExpression="v > :min AND cat = :cat",
            ExpressionAttributeValues={
                ":min": {"N": "3"},
                ":cat": {"S": "even"},
            },
        )
        # Even numbers > 3: 4, 6, 8
        assert resp["Count"] == 3

    def test_scan_on_nonexistent_table(self, dynamodb_client):
        """Scan on nonexistent table returns ResourceNotFoundException."""
        with pytest.raises(ClientError) as exc:
            dynamodb_client.scan(TableName=unique_name("nonexistent"))
        assert exc.value.response["Error"]["Code"] == "ResourceNotFoundException"

    def test_scan_with_limit(self, table_factory, dynamodb_client):
        """Scan with Limit returns at most Limit items."""
        name = table_factory()
        for i in range(10):
            dynamodb_client.put_item(
                TableName=name,
                Item={"pk": {"S": f"k{i}"}},
            )
        resp = dynamodb_client.scan(TableName=name, Limit=3)
        assert len(resp["Items"]) <= 3

    def test_scan_pagination(self, table_factory, dynamodb_client):
        """Paginate through all items using ExclusiveStartKey."""
        name = table_factory()
        for i in range(10):
            dynamodb_client.put_item(
                TableName=name,
                Item={"pk": {"S": f"k{i}"}},
            )
        all_items = []
        kwargs = {"TableName": name, "Limit": 3}
        while True:
            resp = dynamodb_client.scan(**kwargs)
            all_items.extend(resp["Items"])
            if "LastEvaluatedKey" not in resp:
                break
            kwargs["ExclusiveStartKey"] = resp["LastEvaluatedKey"]
        assert len(all_items) == 10

    def test_scan_with_filter_expression(self, table_factory, dynamodb_client):
        """Scan with FilterExpression."""
        name = table_factory()
        dynamodb_client.put_item(
            TableName=name,
            Item={"pk": {"S": "k1"}, "color": {"S": "red"}},
        )
        dynamodb_client.put_item(
            TableName=name,
            Item={"pk": {"S": "k2"}, "color": {"S": "blue"}},
        )
        dynamodb_client.put_item(
            TableName=name,
            Item={"pk": {"S": "k3"}, "color": {"S": "red"}},
        )
        resp = dynamodb_client.scan(
            TableName=name,
            FilterExpression="color = :c",
            ExpressionAttributeValues={":c": {"S": "red"}},
        )
        assert resp["Count"] == 2

    def test_scan_with_projection_expression(self, table_factory, dynamodb_client):
        """Scan with ProjectionExpression returns only requested attributes."""
        name = table_factory()
        dynamodb_client.put_item(
            TableName=name,
            Item={"pk": {"S": "k1"}, "a": {"S": "1"}, "b": {"S": "2"}},
        )
        resp = dynamodb_client.scan(
            TableName=name,
            ProjectionExpression="pk, a",
        )
        item = resp["Items"][0]
        assert "a" in item
        assert "b" not in item

    def test_scan_malformed_exclusive_start_key(self, table_factory, dynamodb_client):
        """Scan with ExclusiveStartKey that doesn't match schema returns ValidationException."""
        name = table_factory()
        with pytest.raises(ClientError) as exc_info:
            dynamodb_client.scan(
                TableName=name,
                ExclusiveStartKey={"bad": {"S": "p"}},
            )
        assert_validation(exc_info.value, INVALID_START_KEY)

    def test_query_malformed_exclusive_start_key(self, table_factory, dynamodb_client):
        """Query with ExclusiveStartKey that doesn't match schema returns ValidationException."""
        name = table_factory()
        with pytest.raises(ClientError) as exc_info:
            dynamodb_client.query(
                TableName=name,
                KeyConditionExpression="pk = :v",
                ExpressionAttributeValues={":v": {"S": "x"}},
                ExclusiveStartKey={"bad": {"S": "p"}},
            )
        err = exc_info.value.response["Error"]
        assert err["Code"] == "ValidationException"
        assert err["Message"] == "The provided starting key is invalid"

    def test_scan_malformed_exclusive_start_key_on_gsi(self, dynamodb_client):
        """Scan GSI with ExclusiveStartKey missing index key returns ValidationException."""
        name = unique_name("gsi-esk")
        dynamodb_client.create_table(
            TableName=name,
            AttributeDefinitions=[
                {"AttributeName": "pk", "AttributeType": "S"},
                {"AttributeName": "gsi_pk", "AttributeType": "S"},
            ],
            KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}],
            GlobalSecondaryIndexes=[
                {
                    "IndexName": "gsi1",
                    "KeySchema": [{"AttributeName": "gsi_pk", "KeyType": "HASH"}],
                    "Projection": {"ProjectionType": "ALL"},
                }
            ],
            BillingMode="PAY_PER_REQUEST",
        )
        waiter = dynamodb_client.get_waiter("table_exists")
        waiter.wait(TableName=name, WaiterConfig={"Delay": 1, "MaxAttempts": 30})
        # Start key has table PK but missing GSI PK
        with pytest.raises(ClientError) as exc_info:
            dynamodb_client.scan(
                TableName=name,
                IndexName="gsi1",
                ExclusiveStartKey={"pk": {"S": "x"}},
            )
        err = exc_info.value.response["Error"]
        assert err["Code"] == "ValidationException"
        assert err["Message"] == "The provided starting key is invalid"
        dynamodb_client.delete_table(TableName=name)

    def test_query_malformed_exclusive_start_key_on_gsi(self, dynamodb_client):
        """Query GSI with ExclusiveStartKey missing index key returns ValidationException."""
        name = unique_name("gsi-esk-q")
        dynamodb_client.create_table(
            TableName=name,
            AttributeDefinitions=[
                {"AttributeName": "pk", "AttributeType": "S"},
                {"AttributeName": "gsi_pk", "AttributeType": "S"},
            ],
            KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}],
            GlobalSecondaryIndexes=[
                {
                    "IndexName": "gsi1",
                    "KeySchema": [{"AttributeName": "gsi_pk", "KeyType": "HASH"}],
                    "Projection": {"ProjectionType": "ALL"},
                }
            ],
            BillingMode="PAY_PER_REQUEST",
        )
        waiter = dynamodb_client.get_waiter("table_exists")
        waiter.wait(TableName=name, WaiterConfig={"Delay": 1, "MaxAttempts": 30})
        # Start key has table PK but missing GSI PK
        with pytest.raises(ClientError) as exc_info:
            dynamodb_client.query(
                TableName=name,
                IndexName="gsi1",
                KeyConditionExpression="gsi_pk = :v",
                ExpressionAttributeValues={":v": {"S": "x"}},
                ExclusiveStartKey={"pk": {"S": "x"}},
            )
        err = exc_info.value.response["Error"]
        assert err["Code"] == "ValidationException"
        assert err["Message"] == "The provided starting key is invalid"
        dynamodb_client.delete_table(TableName=name)

    def test_scan_empty_exclusive_start_key(self, table_factory, dynamodb_client):
        """Scan with an empty {} ExclusiveStartKey returns ValidationException."""
        name = table_factory()
        with pytest.raises(ClientError) as exc_info:
            dynamodb_client.scan(TableName=name, ExclusiveStartKey={})
        assert_validation(exc_info.value, INVALID_START_KEY)

    def test_query_empty_exclusive_start_key(self, table_factory, dynamodb_client):
        """Query with an empty {} ExclusiveStartKey returns ValidationException."""
        name = table_factory()
        with pytest.raises(ClientError) as exc_info:
            dynamodb_client.query(
                TableName=name,
                KeyConditionExpression="pk = :v",
                ExpressionAttributeValues={":v": {"S": "x"}},
                ExclusiveStartKey={},
            )
        err = exc_info.value.response["Error"]
        assert err["Code"] == "ValidationException"
        assert err["Message"] == "The provided starting key is invalid"

    def test_scan_extra_attribute_in_exclusive_start_key(self, table_factory, dynamodb_client):
        """Scan with a valid composite start key plus an extra non-key attr."""
        name = table_factory(range_key="sk")
        dynamodb_client.put_item(
            TableName=name,
            Item={"pk": {"S": "P"}, "sk": {"S": "S"}},
        )
        with pytest.raises(ClientError) as exc_info:
            dynamodb_client.scan(
                TableName=name,
                ExclusiveStartKey={
                    "pk": {"S": "P"},
                    "sk": {"S": "S"},
                    "extra": {"S": "junk"},
                },
            )
        assert_validation(exc_info.value, INVALID_START_KEY)

    def test_query_extra_attribute_in_exclusive_start_key(self, table_factory, dynamodb_client):
        """Query with a valid composite start key plus an extra non-key attr."""
        name = table_factory(range_key="sk")
        dynamodb_client.put_item(
            TableName=name,
            Item={"pk": {"S": "P"}, "sk": {"S": "S"}},
        )
        with pytest.raises(ClientError) as exc_info:
            dynamodb_client.query(
                TableName=name,
                KeyConditionExpression="pk = :v",
                ExpressionAttributeValues={":v": {"S": "P"}},
                ExclusiveStartKey={
                    "pk": {"S": "P"},
                    "sk": {"S": "S"},
                    "extra": {"S": "junk"},
                },
            )
        err = exc_info.value.response["Error"]
        assert err["Code"] == "ValidationException"
        assert err["Message"] == "The provided starting key is invalid"

    def test_scan_wrong_scalar_type_in_exclusive_start_key(
        self, table_factory, dynamodb_client
    ):
        """Scan with PK declared S but supplied as N raises ValidationException."""
        name = table_factory(range_key="sk")
        dynamodb_client.put_item(
            TableName=name,
            Item={"pk": {"S": "P"}, "sk": {"S": "S"}},
        )
        with pytest.raises(ClientError) as exc_info:
            dynamodb_client.scan(
                TableName=name,
                ExclusiveStartKey={
                    "pk": {"N": "42"},
                    "sk": {"S": "S"},
                },
            )
        assert_validation(exc_info.value, INVALID_START_KEY)

    def test_query_wrong_scalar_type_in_exclusive_start_key(
        self, table_factory, dynamodb_client
    ):
        """Query with PK declared S but supplied as N raises ValidationException."""
        name = table_factory(range_key="sk")
        dynamodb_client.put_item(
            TableName=name,
            Item={"pk": {"S": "P"}, "sk": {"S": "S"}},
        )
        with pytest.raises(ClientError) as exc_info:
            dynamodb_client.query(
                TableName=name,
                KeyConditionExpression="pk = :v",
                ExpressionAttributeValues={":v": {"S": "P"}},
                ExclusiveStartKey={
                    "pk": {"N": "42"},
                    "sk": {"S": "S"},
                },
            )
        err = exc_info.value.response["Error"]
        assert err["Code"] == "ValidationException"
        assert err["Message"] == "The provided starting key is invalid"

    def test_scan_simple_table_extra_attribute_in_exclusive_start_key(
        self, table_factory, dynamodb_client
    ):
        """Scan on a single-key table rejects an extra sk in the start key."""
        name = table_factory()  # default: pk only
        dynamodb_client.put_item(
            TableName=name,
            Item={"pk": {"S": "P"}},
        )
        with pytest.raises(ClientError) as exc_info:
            dynamodb_client.scan(
                TableName=name,
                ExclusiveStartKey={"pk": {"S": "P"}, "sk": {"S": "S"}},
            )
        assert_validation(exc_info.value, INVALID_START_KEY)

    def test_query_simple_table_extra_attribute_in_exclusive_start_key(
        self, table_factory, dynamodb_client
    ):
        """Query on a single-key table rejects an extra sk in the start key."""
        name = table_factory()  # default: pk only
        dynamodb_client.put_item(
            TableName=name,
            Item={"pk": {"S": "P"}},
        )
        with pytest.raises(ClientError) as exc_info:
            dynamodb_client.query(
                TableName=name,
                KeyConditionExpression="pk = :v",
                ExpressionAttributeValues={":v": {"S": "P"}},
                ExclusiveStartKey={"pk": {"S": "P"}, "sk": {"S": "S"}},
            )
        err = exc_info.value.response["Error"]
        assert err["Code"] == "ValidationException"
        assert err["Message"] == "The provided starting key is invalid"

    def test_scan_full_composite_exclusive_start_key_is_accepted(
        self, table_factory, dynamodb_client
    ):
        """Sanity: a complete, well-typed ExclusiveStartKey paginates without error."""
        name = table_factory(range_key="sk")
        dynamodb_client.put_item(
            TableName=name,
            Item={"pk": {"S": "P"}, "sk": {"S": "S"}, "v": {"N": "1"}},
        )
        resp = dynamodb_client.scan(
            TableName=name,
            ExclusiveStartKey={"pk": {"S": "P"}, "sk": {"S": "S"}},
        )
        # Implementation detail: the storage layer is free to return zero or
        # more items past the cursor. Contract under test is "no error".
        assert "Items" in resp

    def test_query_full_composite_exclusive_start_key_is_accepted(
        self, table_factory, dynamodb_client
    ):
        """Sanity: a complete, well-typed Query ExclusiveStartKey paginates without error."""
        name = table_factory(range_key="sk")
        dynamodb_client.put_item(
            TableName=name,
            Item={"pk": {"S": "P"}, "sk": {"S": "S"}, "v": {"N": "1"}},
        )
        resp = dynamodb_client.query(
            TableName=name,
            KeyConditionExpression="pk = :v",
            ExpressionAttributeValues={":v": {"S": "P"}},
            ExclusiveStartKey={"pk": {"S": "P"}, "sk": {"S": "S"}},
        )
        assert "Items" in resp


    def test_scan_rejects_negative_segment(self, table_factory, dynamodb_client):
        """Scan with negative Segment returns ValidationException."""
        import os
        import boto3
        import botocore.config

        name = table_factory()
        # Create a client without parameter validation to bypass boto3 client-side checks
        endpoint = os.environ.get("DYNAMODB_ENDPOINT")
        kwargs = {
            "service_name": "dynamodb",
            "region_name": os.environ.get("AWS_DEFAULT_REGION", "us-east-1"),
            "config": botocore.config.Config(parameter_validation=False),
        }
        if endpoint:
            kwargs["endpoint_url"] = endpoint
            if endpoint.startswith("https://"):
                kwargs["verify"] = False
        raw_client = boto3.client(**kwargs)
        with pytest.raises(ClientError) as exc:
            raw_client.scan(TableName=name, Segment=-1, TotalSegments=4)
        err = exc.value.response["Error"]
        assert err["Code"] == "ValidationException"
        assert "greater than or equal to 0" in err["Message"]


# Index start keys of the wrong type, measured on Amazon DynamoDB in
# us-east-1 on 2026-11-14, 2026-11-16 and 2026-11-19, and start keys with an
# empty key value, measured there on 2026-12-13.
INVALID_START_KEY = "The provided starting key is invalid"
# The key condition of a Query: the partition key of what it reads (None is
# the table) and its value.
INDEX_HASH_KEY = {
    None: ("pk", {"S": "a"}),
    "gsi2": ("lsi1sk", {"S": "a"}),
    "lsi1": ("pk", {"S": "a"}),
    "gsib": ("bk", {"B": b"a"}),
    "gma": ("h", {"S": "a"}),
}
TABLE, GSI2, LSI1 = ("pk", "sk"), ("lsi1sk", "lsi2sk", "pk", "sk"), ("pk", "sk", "lsi1sk")
GSIB, GMA = ("bk", "pk", "sk"), ("h", "a", "b", "pk", "sk")
A, SS, E, EB = {"S": "a"}, {"SS": ["a"]}, {"S": ""}, {"B": b""}


def _empty_key(key, kind="string"):
    """The empty key value sentence of a Query or a table Scan."""
    return (
        "One or more parameter values are not valid. The AttributeValue for a key "
        f"attribute cannot contain an empty {kind} value. Key: {key}"
    )


def _empty_index_key(index, key, kind="string"):
    """The empty key value sentence of an index Scan."""
    return (
        "One or more parameter values are not valid. A value specified for a secondary "
        "index key is not supported. The AttributeValue for a key attribute cannot "
        f"contain an empty {kind} value. IndexName: {index}, IndexKey: {key}"
    )


def _key(keys, **changes):
    """Every key set to "a", then `changes`. A change to None leaves the key out."""
    key = dict.fromkeys(keys, A) | changes
    return {name: value for name, value in key.items() if value is not None}


# (operation, index, ExclusiveStartKey, expected): the key and sent type that the
# index key type sentence names, the sentence, or the count of an accepted read.
INDEX_START_KEY_ROWS = [
    # The rows first measured on 2026-11-14 and 2026-11-16.
    ("scan", "gsi2", _key(GSI2, lsi2sk=SS), ("lsi2sk", "SS")),
    ("scan", "lsi1", _key(LSI1, lsi1sk=SS), ("lsi1sk", "SS")),
    ("query", "gsi2", _key(GSI2, lsi2sk=SS), INVALID_START_KEY),
    ("query", "lsi1", _key(LSI1, lsi1sk=SS), INVALID_START_KEY),
    # A key left out, an attribute beside every key and an empty map.
    ("scan", "gsi2", _key(GSI2, lsi2sk=None), INVALID_START_KEY),
    ("scan", "lsi1", _key(LSI1, lsi1sk=None), INVALID_START_KEY),
    ("query", "gsi2", _key(GSI2, lsi2sk=None), INVALID_START_KEY),
    ("query", "lsi1", _key(LSI1, lsi1sk=None), INVALID_START_KEY),
    ("scan", "gsi2", _key(GSI2, extra=A), INVALID_START_KEY),
    ("scan", "lsi1", _key(LSI1, extra=A), INVALID_START_KEY),
    ("query", "gsi2", _key(GSI2, extra=A), INVALID_START_KEY),
    ("query", "lsi1", _key(LSI1, extra=A), INVALID_START_KEY),
    ("scan", "gsi2", {}, INVALID_START_KEY),
    ("scan", "lsi1", {}, INVALID_START_KEY),
    ("query", "gsi2", {}, INVALID_START_KEY),
    ("query", "lsi1", {}, INVALID_START_KEY),
    # Measured on 2026-11-19.
    ("scan", "gsi2", _key(GSI2, lsi1sk=SS), ("lsi1sk", "SS")),
    ("scan", "gsi2", _key(GSI2, sk=SS), ("sk", "SS")),
    ("scan", "lsi1", _key(LSI1, pk=SS), ("pk", "SS")),
    ("scan", "lsi1", _key(LSI1, lsi1sk={"N": "1"}), ("lsi1sk", "N")),
    ("scan", "lsi1", _key(LSI1, lsi1sk={"B": b"a"}), ("lsi1sk", "B")),
    ("scan", "gsi2", _key(GSI2, lsi2sk=SS, sk=None), ("lsi2sk", "SS")),
    ("scan", "gsi2", _key(GSI2, lsi2sk=SS, x=A), ("lsi2sk", "SS")),
    # Every key of its declared type.
    ("scan", "gsi2", _key(GSI2), 0),
    ("scan", "lsi1", _key(LSI1), 0),
    # Measured on 2026-12-13: an empty key value, ahead of a key left out or an
    # extra attribute. A Query or a table Scan reads the keys in order, the
    # index key ahead of the table key, and the start key's values in the same
    # order, so a key left out moves each later value up by one key.
    ("query", None, {"sk": E, "pk": E, "other": {"S": "x"}}, _empty_key("pk")),
    ("query", None, _key(TABLE, sk=E), _empty_key("sk")),
    ("query", None, {"sk": E}, _empty_key("pk")),
    ("query", None, {"pk": {"N": "1"}, "sk": E}, INVALID_START_KEY),
    # An empty value of another type than the key's: the type check comes first.
    ("query", None, {"pk": EB, "sk": A}, INVALID_START_KEY),
    ("scan", None, {"pk": EB, "sk": A}, INVALID_START_KEY),
    ("scan", None, _key(TABLE, pk=E), _empty_key("pk")),
    ("scan", None, {"pk": E}, _empty_key("pk")),
    ("scan", None, _key(TABLE, other=E), INVALID_START_KEY),
    ("query", "lsi1", _key(LSI1, sk=E, lsi1sk=E), _empty_key("lsi1sk")),
    ("query", "lsi1", _key(LSI1, pk=E, lsi1sk=E), _empty_key("pk")),
    ("query", "gsi2", _key(GSI2, lsi2sk=E), _empty_key("lsi2sk")),
    ("query", "gsi2", _key(GSI2, lsi1sk=None, lsi2sk=E), _empty_key("lsi1sk")),
    ("query", "gsi2", _key(GSI2, lsi1sk=SS, lsi2sk=E), INVALID_START_KEY),
    ("query", "gsib", _key(GSIB, bk=EB), _empty_key("bk", "binary")),
    ("scan", "lsi1", _key(LSI1, lsi1sk=E), _empty_index_key("lsi1", "lsi1sk")),
    ("scan", "lsi1", _key(LSI1, lsi1sk=E, other=A), _empty_index_key("lsi1", "lsi1sk")),
    ("scan", "gsi2", _key(GSI2, lsi1sk=E, sk=None), _empty_index_key("gsi2", "lsi1sk")),
    ("scan", "gsi2", _key(GSI2, lsi1sk=None, pk=E), _empty_index_key("gsi2", "pk")),
    ("scan", "gsib", _key(GSIB, bk=EB), _empty_index_key("gsib", "bk", "binary")),
    # A GSI with two RANGE attributes, a and b.
    ("query", "gma", _key(GMA, a=E), _empty_key("a")),
    ("scan", "gma", _key(GMA, a=E), _empty_index_key("gma", "a")),
    ("query", "gma", _key(GMA, a=None, pk=E), _empty_key("b")),
    ("scan", "gma", _key(GMA, a=None, pk=E), _empty_index_key("gma", "pk")),
]


def _type(value):
    """The type of a start key value, with an empty string or binary marked."""
    ((type_tag, inner),) = value.items()
    return f"{type_tag}-empty" if inner in ("", b"") else type_tag


def _row_id(row):
    operation, index, key, _ = row
    types = "-".join(f"{name}:{_type(value)}" for name, value in key.items())
    return f"{operation}-{index}-{types or 'empty'}"


@pytest.fixture(scope="module")
def index_type_table(dynamodb_client):
    """Keys pk and sk, the LSI lsi1 on (pk, lsi1sk), the GSI gsi2 on (lsi1sk, lsi2sk),
    the GSI gsib on the binary bk and the GSI gma on h with the RANGE attributes a and b."""
    def keys(*names):
        return [{"AttributeName": n, "KeyType": "RANGE" if i else "HASH"} for i, n in enumerate(names)]

    def index(index_name, *key):
        return {
            "IndexName": index_name,
            "KeySchema": keys(*key),
            "Projection": {"ProjectionType": "ALL"},
        }

    name = unique_name("esk-index-type")
    dynamodb_client.create_table(
        TableName=name,
        AttributeDefinitions=[
            {"AttributeName": a, "AttributeType": "S"}
            for a in ("pk", "sk", "lsi1sk", "lsi2sk", "h", "a", "b")
        ]
        + [{"AttributeName": "bk", "AttributeType": "B"}],
        KeySchema=keys("pk", "sk"),
        LocalSecondaryIndexes=[index("lsi1", "pk", "lsi1sk")],
        GlobalSecondaryIndexes=[
            index("gsi2", "lsi1sk", "lsi2sk"),
            index("gsib", "bk"),
            index("gma", "h", "a", "b"),
        ],
        BillingMode="PAY_PER_REQUEST",
    )
    try:
        wait_for_active(dynamodb_client, name)
        yield name
    finally:
        dynamodb_client.delete_table(TableName=name)
        wait_for_deleted(dynamodb_client, name)


@pytest.mark.parametrize(
    "operation,index,start_key,expected",
    INDEX_START_KEY_ROWS,
    ids=[_row_id(row) for row in INDEX_START_KEY_ROWS],
)
def test_start_key_rows(
    index_type_table, dynamodb_client, operation, index, start_key, expected
):
    request = {"TableName": index_type_table, "ExclusiveStartKey": start_key}
    if index:
        request["IndexName"] = index
    if operation == "query":
        hash_key, value = INDEX_HASH_KEY[index]
        request["KeyConditionExpression"] = f"{hash_key} = :p"
        request["ExpressionAttributeValues"] = {":p": value}
    read = getattr(dynamodb_client, operation)
    if isinstance(expected, int):
        assert read(**request)["Count"] == expected
        return
    if isinstance(expected, tuple):
        key, actual = expected
        expected = (
            "One or more parameter values were invalid: Type mismatch for Index Key "
            f"{key} Expected: S Actual: {actual} IndexName: {index}"
        )
    with pytest.raises(ClientError) as exc_info:
        read(**request)
    assert_validation(exc_info.value, expected)


# Table Scan start keys that do not fit the key schema, measured on Amazon
# DynamoDB in us-east-1 on 2026-11-19 and 2026-11-20 on tables that held one
# item. Table "a" is keyed on pk, table "b" on pk and sk, both S.
# (table, Segment of a TotalSegments of 2, ExclusiveStartKey, expected)
TABLE_START_KEY_ROWS = [
    ("a", None, {"pk": {"N": "42"}}, INVALID_START_KEY),
    ("b", None, {"pk": A, "sk": SS}, INVALID_START_KEY),
    ("b", None, {"pk": {"S": "P"}}, INVALID_START_KEY),
    ("b", None, {}, INVALID_START_KEY),
    ("b", 0, {"pk": {"N": "42"}, "sk": {"S": "S"}}, INVALID_START_KEY),
    ("b", 0, {"pk": {"S": "P"}}, INVALID_START_KEY),
]


@pytest.mark.parametrize(
    "table,segment,start_key,expected",
    TABLE_START_KEY_ROWS,
    ids=[_row_id(row) for row in TABLE_START_KEY_ROWS],
)
def test_table_start_keys(table_factory, dynamodb_client, table, segment, start_key, expected):
    range_key = "sk" if table == "b" else None
    name = table_factory(range_key=range_key)
    item = {"pk": {"S": "P"}, "sk": {"S": "S"}} if range_key else {"pk": {"S": "P"}}
    dynamodb_client.put_item(TableName=name, Item=item)
    request = {"TableName": name, "ExclusiveStartKey": start_key}
    if segment is not None:
        request |= {"Segment": segment, "TotalSegments": 2}
    with pytest.raises(ClientError) as exc_info:
        dynamodb_client.scan(**request)
    assert_validation(exc_info.value, expected)
