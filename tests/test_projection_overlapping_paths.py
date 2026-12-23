# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""Overlapping ProjectionExpression paths (C9).

Amazon DynamoDB rejects a ProjectionExpression in which one path is a prefix
of another (for example ``a`` and ``a.b``, or ``a[0]`` and ``a[0].b``, or a
duplicate ``a`` and ``a``) with a ValidationException. Sibling paths such as
``a.b`` and ``a.c`` are accepted. It also rejects two paths that conflict, such
as ``a.b`` and ``a[1]``. The rejection happens during request
validation, so it fires even when the item does not exist, and it applies to
every read API that takes a ProjectionExpression. All messages here were
captured directly from Amazon DynamoDB via the AWS CLI.
"""

from __future__ import annotations

import pytest
from botocore.exceptions import ClientError

from conftest import scoped_table
from search_vectors_wire import (
    SEARCH_NOT_SUPPORTED,
    expect_vectors,
    message,
    refused,
    signed_post,
    table_name,
)

OVERLAP = (
    "Invalid ProjectionExpression: Two document paths overlap with each other; "
    "must remove or rewrite one of these paths; path one: {one}, path two: {two}"
)
CONFLICT = (
    "Invalid ProjectionExpression: Two document paths conflict with each other; "
    "must remove or rewrite one of these paths; path one: {one}, path two: {two}"
)
KEY = {"pk": {"S": "k1"}}
READS = {
    "GetItem": lambda c, t, e: c.get_item(TableName=t, Key=KEY, ProjectionExpression=e),
    "Query": lambda c, t, e: c.query(
        TableName=t,
        KeyConditionExpression="pk = :p",
        ExpressionAttributeValues={":p": KEY["pk"]},
        ProjectionExpression=e,
    ),
    "Scan": lambda c, t, e: c.scan(TableName=t, ProjectionExpression=e),
    "BatchGetItem": lambda c, t, e: c.batch_get_item(
        RequestItems={t: {"Keys": [KEY], "ProjectionExpression": e}}
    ),
    "TransactGetItems": lambda c, t, e: c.transact_get_items(
        TransactItems=[{"Get": {"TableName": t, "Key": KEY, "ProjectionExpression": e}}]
    ),
}
# Two paths conflict when they part at one element that one names as a map
# member and the other as a list element. Each path in written order is
# compared with the paths before it, the latest first, and the first pair that
# overlaps or conflicts is refused with the earlier path as path one.
# Measured in us-east-1 on 2026-12-13.
MEETING_PATHS = [
    ("GetItem", "a.b, a[1]", CONFLICT.format(one="[a, b]", two="[a, [1]]")),
    ("GetItem", "a[1], a.b", CONFLICT.format(one="[a, [1]]", two="[a, b]")),
    ("GetItem", "a[0][1], a[0].b", CONFLICT.format(one="[a, [0], [1]]", two="[a, [0], b]")),
    ("GetItem", "a.b, c, c.d, a[1]", OVERLAP.format(one="[c]", two="[c, d]")),
    ("GetItem", "c, a.b, a[1], c.d", CONFLICT.format(one="[a, b]", two="[a, [1]]")),
    ("GetItem", "a.b, a.c, a[1]", CONFLICT.format(one="[a, c]", two="[a, [1]]")),
    ("GetItem", "a.c, a.b, a[1]", CONFLICT.format(one="[a, b]", two="[a, [1]]")),
    ("GetItem", "a[1], a[0], a.b", CONFLICT.format(one="[a, [0]]", two="[a, b]")),
    ("GetItem", "a.b, a.c, a", OVERLAP.format(one="[a, c]", two="[a]")),
    ("GetItem", "a.c, a.b, a", OVERLAP.format(one="[a, b]", two="[a]")),
    ("Query", "a.b, a[1]", CONFLICT.format(one="[a, b]", two="[a, [1]]")),
    (
        "Scan",
        "m.child[0].x, m.child.y",
        CONFLICT.format(one="[m, child, [0], x]", two="[m, child, y]"),
    ),
    ("BatchGetItem", "a.b, a[1]", CONFLICT.format(one="[a, b]", two="[a, [1]]")),
    ("TransactGetItems", "a.b, a[1]", CONFLICT.format(one="[a, b]", two="[a, [1]]")),
]


def _validation_message(excinfo) -> str:
    err = excinfo.value.response["Error"]
    assert err["Code"] == "ValidationException"
    return err["Message"]


class TestProjectionOverlap:
    @pytest.fixture(scope="class")
    def overlap_table(self, dynamodb_client):
        with scoped_table(dynamodb_client) as name:
            dynamodb_client.put_item(
                TableName=name,
                Item={
                    "pk": {"S": "k1"},
                    "a": {"M": {"b": {"S": "bv"}, "c": {"S": "cv"}}},
                    "x": {"S": "xv"},
                    "alist": {"L": [{"M": {"b": {"S": "lb"}}}]},
                },
            )
            yield name

    def test_get_item_parent_then_child(self, dynamodb_client, overlap_table):
        with pytest.raises(ClientError) as ei:
            dynamodb_client.get_item(
                TableName=overlap_table,
                Key={"pk": {"S": "k1"}},
                ProjectionExpression="a, a.b",
            )
        assert _validation_message(ei) == OVERLAP.format(one="[a]", two="[a, b]")

    def test_get_item_child_then_parent(self, dynamodb_client, overlap_table):
        with pytest.raises(ClientError) as ei:
            dynamodb_client.get_item(
                TableName=overlap_table,
                Key={"pk": {"S": "k1"}},
                ProjectionExpression="a.b, a",
            )
        assert _validation_message(ei) == OVERLAP.format(one="[a, b]", two="[a]")

    def test_get_item_exact_duplicate(self, dynamodb_client, overlap_table):
        with pytest.raises(ClientError) as ei:
            dynamodb_client.get_item(
                TableName=overlap_table,
                Key={"pk": {"S": "k1"}},
                ProjectionExpression="a, a",
            )
        assert _validation_message(ei) == OVERLAP.format(one="[a]", two="[a]")

    def test_get_item_missing_item_still_validates(self, dynamodb_client, overlap_table):
        # Validation runs before the lookup: a nonexistent key still errors.
        with pytest.raises(ClientError) as ei:
            dynamodb_client.get_item(
                TableName=overlap_table,
                Key={"pk": {"S": "does-not-exist"}},
                ProjectionExpression="a, a.b",
            )
        assert _validation_message(ei) == OVERLAP.format(one="[a]", two="[a, b]")

    def test_get_item_index_path_rendering(self, dynamodb_client, overlap_table):
        with pytest.raises(ClientError) as ei:
            dynamodb_client.get_item(
                TableName=overlap_table,
                Key={"pk": {"S": "k1"}},
                ProjectionExpression="alist[0], alist",
            )
        assert _validation_message(ei) == OVERLAP.format(one="[alist, [0]]", two="[alist]")

    def test_get_item_resolved_names(self, dynamodb_client, overlap_table):
        # The message reports resolved attribute names, not the #placeholders.
        with pytest.raises(ClientError) as ei:
            dynamodb_client.get_item(
                TableName=overlap_table,
                Key={"pk": {"S": "k1"}},
                ProjectionExpression="#p, #p.#q",
                ExpressionAttributeNames={"#p": "a", "#q": "b"},
            )
        assert _validation_message(ei) == OVERLAP.format(one="[a]", two="[a, b]")

    def test_get_item_first_pair_in_order(self, dynamodb_client, overlap_table):
        with pytest.raises(ClientError) as ei:
            dynamodb_client.get_item(
                TableName=overlap_table,
                Key={"pk": {"S": "k1"}},
                ProjectionExpression="x, a.b, a",
            )
        assert _validation_message(ei) == OVERLAP.format(one="[a, b]", two="[a]")

    def test_batch_get_item_overlap(self, dynamodb_client, overlap_table):
        with pytest.raises(ClientError) as ei:
            dynamodb_client.batch_get_item(
                RequestItems={
                    overlap_table: {
                        "Keys": [{"pk": {"S": "k1"}}],
                        "ProjectionExpression": "a, a.b",
                    }
                }
            )
        assert _validation_message(ei) == OVERLAP.format(one="[a]", two="[a, b]")

    def test_query_overlap(self, dynamodb_client, overlap_table):
        with pytest.raises(ClientError) as ei:
            dynamodb_client.query(
                TableName=overlap_table,
                KeyConditionExpression="pk = :p",
                ExpressionAttributeValues={":p": {"S": "k1"}},
                ProjectionExpression="a, a.b",
            )
        assert _validation_message(ei) == OVERLAP.format(one="[a]", two="[a, b]")

    def test_scan_overlap(self, dynamodb_client, overlap_table):
        with pytest.raises(ClientError) as ei:
            dynamodb_client.scan(
                TableName=overlap_table,
                ProjectionExpression="a, a.b",
            )
        assert _validation_message(ei) == OVERLAP.format(one="[a]", two="[a, b]")

    def test_transact_get_items_overlap(self, dynamodb_client, overlap_table):
        with pytest.raises(ClientError) as ei:
            dynamodb_client.transact_get_items(
                TransactItems=[
                    {
                        "Get": {
                            "TableName": overlap_table,
                            "Key": {"pk": {"S": "k1"}},
                            "ProjectionExpression": "a, a.b",
                        }
                    }
                ]
            )
        assert _validation_message(ei) == OVERLAP.format(one="[a]", two="[a, b]")

    @pytest.mark.parametrize(("operation", "expression", "expected"), MEETING_PATHS)
    def test_paths_that_meet(
        self, dynamodb_client, overlap_table, operation, expression, expected
    ):
        with pytest.raises(ClientError) as ei:
            READS[operation](dynamodb_client, overlap_table, expression)
        assert ei.value.response["ResponseMetadata"]["HTTPStatusCode"] == 400
        assert _validation_message(ei) == expected

    def test_search_vectors_conflict(self):
        # SearchVectors checks the projection before it looks up the table.
        resp = signed_post(
            "SearchVectors",
            {
                "TableName": table_name(),
                "IndexName": "vix",
                "SearchVector": [{"N": "1"}, {"N": "2"}, {"N": "3"}, {"N": "4"}],
                "TopK": 5,
                "ProjectionExpression": "a.b, a[1]",
            },
        )
        if resp.status_code == 400 and message(resp) == SEARCH_NOT_SUPPORTED:
            if expect_vectors() is True:
                pytest.fail("EXTENDDB_EXPECT_VECTORS=1 but the backend refuses SearchVectors")
            pytest.skip("target backend does not support SearchVectors")
        refused(resp, CONFLICT.format(one="[a, b]", two="[a, [1]]"))

    def test_overlap_precedes_unused_name_get_item(self, dynamodb_client, overlap_table):
        # With both an unused #name and an overlap, DynamoDB reports the overlap.
        with pytest.raises(ClientError) as ei:
            dynamodb_client.get_item(
                TableName=overlap_table,
                Key={"pk": {"S": "k1"}},
                ProjectionExpression="a, a.b",
                ExpressionAttributeNames={"#z": "zzz"},
            )
        assert _validation_message(ei) == OVERLAP.format(one="[a]", two="[a, b]")

    def test_overlap_precedes_unused_name_query(self, dynamodb_client, overlap_table):
        with pytest.raises(ClientError) as ei:
            dynamodb_client.query(
                TableName=overlap_table,
                KeyConditionExpression="pk = :p",
                ExpressionAttributeValues={":p": {"S": "k1"}},
                ProjectionExpression="a, a.b",
                ExpressionAttributeNames={"#z": "zzz"},
            )
        assert _validation_message(ei) == OVERLAP.format(one="[a]", two="[a, b]")

    def test_undefined_name_query_zero_match_validates_before_read(
        self, dynamodb_client, overlap_table
    ):
        # An undefined #name in the projection is rejected up front, even when
        # the query matches no items (validation runs before the read).
        with pytest.raises(ClientError) as ei:
            dynamodb_client.query(
                TableName=overlap_table,
                KeyConditionExpression="pk = :p",
                ExpressionAttributeValues={":p": {"S": "no-such-pk"}},
                ProjectionExpression="a.#u",
            )
        assert _validation_message(ei) == (
            "Invalid ProjectionExpression: An expression attribute name used in the "
            "document path is not defined; attribute name: #u"
        )

    def test_undefined_name_scan_validates_before_read(self, dynamodb_client, overlap_table):
        with pytest.raises(ClientError) as ei:
            dynamodb_client.scan(
                TableName=overlap_table,
                ProjectionExpression="a.#u",
            )
        assert _validation_message(ei) == (
            "Invalid ProjectionExpression: An expression attribute name used in the "
            "document path is not defined; attribute name: #u"
        )

    def test_siblings_accepted(self, dynamodb_client, overlap_table):
        # Non-overlapping sibling paths must still work.
        resp = dynamodb_client.get_item(
            TableName=overlap_table,
            Key={"pk": {"S": "k1"}},
            ProjectionExpression="a.b, a.c",
        )
        assert resp["Item"]["a"]["M"].keys() == {"b", "c"}
