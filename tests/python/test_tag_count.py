# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""The 50 tag limit of TagResource and CreateTable.

Measured against the service on 2026-11-20, 2026-12-10 and 2026-12-24
(us-east-1, every row sent twice with the same answer). A resource carries at
most 50 distinct tag keys. TagResource counts the stored keys and the new keys
(a key the table holds changes its value and counts once). The count comes
after the key and value grammar, the `aws:` prefix check and a repeated key,
and ahead of the table lookup and of CreateTable's other checks except its
TableName faults (missing, length, pattern), which come first. Keys count case
sensitively.
"""

import time

import pytest
from botocore.exceptions import ClientError

from helpers import assert_validation, unique_name

LIMIT = "Number of Tags exceed the current limit for the provided ResourceArn"


def tags(prefix, count):
    return [{"Key": f"{prefix}{i:02d}", "Value": f"v{i}"} for i in range(count)]


def create_args(name, **extra):
    return {
        "TableName": name,
        "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
        "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
        "BillingMode": "PAY_PER_REQUEST",
        **extra,
    }


def tag_and_wait(client, arn, new_tags):
    """TagResource, then wait until ListTagsOfResource shows the tags: the service lists
    the old tags for 1 to 2 s after a 200 and refuses a DeleteTable for about 4 s
    (measured 2026-12-24)."""
    client.tag_resource(ResourceArn=arn, Tags=new_tags)
    want = {t["Key"]: t["Value"] for t in new_tags}
    deadline = time.monotonic() + 30
    while time.monotonic() < deadline:
        listed = {t["Key"]: t["Value"] for t in client.list_tags_of_resource(ResourceArn=arn)["Tags"]}
        if all(listed.get(k) == v for k, v in want.items()):
            return
        time.sleep(0.5)
    raise AssertionError(f"tags not listed within 30 s: {want}")


class TestTagCount:
    def _table_with_50(self, table_factory, dynamodb_client):
        name = table_factory(Tags=tags("k", 50))
        return dynamodb_client.describe_table(TableName=name)["Table"]["TableArn"]

    def test_create_table_with_50_tags_is_served(self, table_factory, dynamodb_client):
        arn = self._table_with_50(table_factory, dynamodb_client)
        listed = dynamodb_client.list_tags_of_resource(ResourceArn=arn)["Tags"]
        assert len(listed) == 50

    def test_create_table_with_51_tags_is_refused(self, dynamodb_client):
        name = unique_name("tags51")
        with pytest.raises(ClientError) as exc:
            dynamodb_client.create_table(**create_args(name, Tags=tags("k", 51)))
        assert_validation(exc.value, LIMIT)
        with pytest.raises(ClientError) as gone:
            dynamodb_client.describe_table(TableName=name)
        assert gone.value.response["Error"]["Code"] == "ResourceNotFoundException"

    def test_create_table_counts_tags_before_the_throughput_and_key_schema(
        self, dynamodb_client
    ):
        no_throughput = create_args(unique_name("tags51"), Tags=tags("k", 51))
        no_throughput["BillingMode"] = "PROVISIONED"
        no_schema = create_args(unique_name("tags51"), Tags=tags("k", 51))
        del no_schema["KeySchema"]
        for args in (no_throughput, no_schema):
            with pytest.raises(ClientError) as exc:
                dynamodb_client.create_table(**args)
            assert_validation(exc.value, LIMIT)

    def test_a_tag_key_fault_comes_before_the_count(self, dynamodb_client):
        bad = tags("k", 50) + [{"Key": "bad!", "Value": "x"}]
        with pytest.raises(ClientError) as exc:
            dynamodb_client.create_table(**create_args(unique_name("tags51"), Tags=bad))
        assert_validation(exc.value, "The Tag Key provided is invalid, Key: bad!")
        prefixed = tags("k", 50) + [{"Key": "aws:x", "Value": "x"}]
        with pytest.raises(ClientError) as exc:
            dynamodb_client.create_table(**create_args(unique_name("tags51"), Tags=prefixed))
        assert_validation(exc.value, "Tag Key cannot be prefixed with aws:, Key: aws:x")
        long_value = tags("k", 50) + [{"Key": "z", "Value": "v" * 257}]
        with pytest.raises(ClientError) as exc:
            dynamodb_client.create_table(**create_args(unique_name("tags51"), Tags=long_value))
        assert_validation(exc.value, f"The Tag Value provided is invalid, Value: {'v' * 257}")

    def test_create_table_counts_before_the_prefix_fold(self, dynamodb_client):
        folded = tags("k", 50) + [{"Key": "aw\u017f:x", "Value": "x"}]
        with pytest.raises(ClientError) as exc:
            dynamodb_client.create_table(**create_args(unique_name("tags51"), Tags=folded))
        assert_validation(exc.value, LIMIT)

    def test_keys_count_case_sensitively(self, dynamodb_client):
        cased = tags("k", 50) + [{"Key": "K00", "Value": "x"}]
        with pytest.raises(ClientError) as exc:
            dynamodb_client.create_table(**create_args(unique_name("tags51"), Tags=cased))
        assert_validation(exc.value, LIMIT)

    def test_tag_resource_refuses_a_new_key_on_a_table_with_50(
        self, table_factory, dynamodb_client
    ):
        arn = self._table_with_50(table_factory, dynamodb_client)
        with pytest.raises(ClientError) as exc:
            dynamodb_client.tag_resource(ResourceArn=arn, Tags=[{"Key": "new", "Value": "x"}])
        assert_validation(exc.value, LIMIT)
        with pytest.raises(ClientError) as exc:
            dynamodb_client.tag_resource(
                ResourceArn=arn,
                Tags=[{"Key": "k01", "Value": "m"}, {"Key": "new", "Value": "x"}],
            )
        assert_validation(exc.value, LIMIT)
        # A key the table holds changes its value and counts once. The write
        # comes last: the service refuses a tag write that follows another.
        tag_and_wait(dynamodb_client, arn, [{"Key": "k00", "Value": "moved"}])
        listed = dynamodb_client.list_tags_of_resource(ResourceArn=arn)["Tags"]
        assert len(listed) == 50 and "new" not in {t["Key"] for t in listed}

    def test_tag_resource_counts_before_the_prefix_fold(self, table_factory, dynamodb_client):
        arn = self._table_with_50(table_factory, dynamodb_client)
        with pytest.raises(ClientError) as exc:
            dynamodb_client.tag_resource(
                ResourceArn=arn,
                Tags=[{"Key": "new", "Value": "x"}, {"Key": "aw\u017f:x", "Value": "x"}],
            )
        assert_validation(exc.value, LIMIT)

    def test_tag_resource_fills_to_50_across_requests(self, table_factory, dynamodb_client):
        name = table_factory(Tags=tags("held", 30))
        arn = dynamodb_client.describe_table(TableName=name)["Table"]["TableArn"]
        with pytest.raises(ClientError) as exc:
            dynamodb_client.tag_resource(ResourceArn=arn, Tags=tags("more", 30))
        assert_validation(exc.value, LIMIT)
        assert len(dynamodb_client.list_tags_of_resource(ResourceArn=arn)["Tags"]) == 30
        # 10 keys the table holds and 20 new keys leave it with 50.
        tag_and_wait(dynamodb_client, arn, tags("held", 10) + tags("more", 20))
        assert len(dynamodb_client.list_tags_of_resource(ResourceArn=arn)["Tags"]) == 50

    def test_tag_resource_counts_before_the_table_lookup(self, table_factory, dynamodb_client):
        arn = self._table_with_50(table_factory, dynamodb_client)
        missing = arn.rsplit("/", 1)[0] + "/" + unique_name("absent")
        with pytest.raises(ClientError) as exc:
            dynamodb_client.tag_resource(ResourceArn=missing, Tags=tags("n", 51))
        assert_validation(exc.value, LIMIT)
        with pytest.raises(ClientError) as exc:
            dynamodb_client.tag_resource(ResourceArn=missing, Tags=tags("n", 50))
        assert exc.value.response["Error"]["Code"] == "ResourceNotFoundException"
