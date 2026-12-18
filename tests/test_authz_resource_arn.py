# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""Explicit-Deny enforcement on resource-ARN operations.

Operations that carry their resource in a field other than a top-level
TableName (ResourceArn on the tag operations, StreamArn on stream operations,
BackupArn on backup operations, IndexName on Query and Scan, and a table ARN in
TableName) must authorize against that specific resource. A policy that allows
dynamodb:* on * but explicitly Denies one action on one specific ARN must block
that action, matching live DynamoDB: every case below returns
AccessDeniedException while an allowed control on the same principal succeeds.

These tests provision builtin-IAM principals through the management API, so they
run against ExtendDB on every storage backend in CI. The equivalent behavior on
live DynamoDB was measured with real IAM principals and recorded in the builder
report's Service measurements section.

Prerequisites:
  - extenddb running with `auth.provider = "builtin"` on EXTENDDB_TEST_ENDPOINT
  - Admin credentials in EXTENDDB_ADMIN_USER / EXTENDDB_ADMIN_PASSWORD

REQ-TEST-001, REQ-AUTH-002
"""

from __future__ import annotations

import base64
import os
import time
import uuid
from typing import Any

import boto3
import pytest
from botocore.config import Config as BotoConfig
from botocore.exceptions import ClientError

from conftest import ENABLE_REFUSED, RESTORE_REFUSED, forge_shard_iterator, wait_for_active
from management_helpers import ManagementClient
from python.helpers import STREAM_DOES_NOT_EXIST
from test_backup_restore_fidelity import _delete_backup_when_available


def _require_auth_env() -> tuple[str, str, str]:
    endpoint = os.environ.get("EXTENDDB_TEST_ENDPOINT", "").strip()
    admin_user = os.environ.get("EXTENDDB_ADMIN_USER", "").strip()
    admin_pass = os.environ.get("EXTENDDB_ADMIN_PASSWORD", "").strip()
    if not endpoint or not admin_user or not admin_pass:
        pytest.fail(
            "MISCONFIGURED: resource-ARN authz tests require EXTENDDB_TEST_ENDPOINT, "
            "EXTENDDB_ADMIN_USER, and EXTENDDB_ADMIN_PASSWORD. "
            "These must be set by devtools/run-tests before test execution."
        )
    return endpoint, admin_user, admin_pass


def _client(
    endpoint: str, ak: str, sk: str, region: str, service: str = "dynamodb", validate: bool = True
) -> Any:
    kwargs: dict = dict(
        service_name=service,
        endpoint_url=endpoint,
        aws_access_key_id=ak,
        aws_secret_access_key=sk,
        region_name=region,
        config=BotoConfig(retries={"max_attempts": 0}, parameter_validation=validate),
    )
    if endpoint.startswith("https://"):
        kwargs["verify"] = False
    return boto3.client(**kwargs)


ALLOW_ALL = {
    "Version": "2012-10-17",
    "Statement": [{"Effect": "Allow", "Action": "dynamodb:*", "Resource": "*"}],
}


def _allow_all_deny(action: str, resource: str) -> dict:
    return {
        "Version": "2012-10-17",
        "Statement": [
            {"Effect": "Allow", "Action": "dynamodb:*", "Resource": "*"},
            {"Effect": "Deny", "Action": f"dynamodb:{action}", "Resource": resource},
        ],
    }


@pytest.fixture(scope="module")
def auth_env():
    return _require_auth_env()


@pytest.fixture(scope="module")
def mgmt(auth_env) -> ManagementClient:
    endpoint, admin_user, admin_pass = auth_env
    return ManagementClient(endpoint, admin_user, admin_pass)


@pytest.fixture(scope="module")
def region() -> str:
    return os.environ.get("AWS_DEFAULT_REGION", "us-east-1")


@pytest.fixture(scope="module")
def account_id(mgmt) -> str:
    acct = f"{uuid.uuid4().int % 10**12:012d}"
    resp = mgmt.create_account(acct, f"arnauthz-{acct}")
    assert resp.status_code == 201, resp.text
    yield acct
    mgmt.delete_account(acct)


def _user_with_policy(mgmt: ManagementClient, account_id: str, policy: dict) -> tuple[str, str]:
    """Create a fresh IAM user with the given policy and return (ak, sk)."""
    user = f"u{uuid.uuid4().hex[:10]}"
    assert mgmt.create_user(account_id, user, "TestPass123!").status_code == 201
    assert mgmt.put_user_policy(account_id, user, "p", policy).status_code == 204
    resp = mgmt.create_access_key(account_id, user)
    assert resp.status_code == 201, resp.text
    creds = resp.json()
    return creds["access_key_id"], creds["secret_access_key"]


@pytest.fixture(scope="module")
def table(auth_env, mgmt, account_id, region):
    """A table with a GSI, a stream, one item, and a backup. Returns the
    canonical table, index, stream, and backup ARNs. The cells deny
    DeleteBackup and DeleteTable to other users, so the backup and the table
    are deleted here once the module is done: on a server with a configured
    `[backup.store]` the backup is a complete set of objects under the store,
    and one that is left behind stays until someone deletes it (CI runners
    die with theirs; a developer's server keeps them). The backup is deleted
    once AVAILABLE, since a backup still CREATING refuses DeleteBackup."""
    endpoint = auth_env[0]
    ak, sk = _user_with_policy(mgmt, account_id, ALLOW_ALL)
    admin = _client(endpoint, ak, sk, region)
    name = f"t{uuid.uuid4().hex[:8]}"
    admin.create_table(
        TableName=name,
        AttributeDefinitions=[
            {"AttributeName": "pk", "AttributeType": "S"},
            {"AttributeName": "g1pk", "AttributeType": "S"},
        ],
        KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}],
        GlobalSecondaryIndexes=[{
            "IndexName": "gsi1",
            "KeySchema": [{"AttributeName": "g1pk", "KeyType": "HASH"}],
            "Projection": {"ProjectionType": "ALL"},
        }],
        BillingMode="PAY_PER_REQUEST",
        StreamSpecification={"StreamEnabled": True, "StreamViewType": "NEW_AND_OLD_IMAGES"},
    )
    wait_for_active(admin, name)
    admin.put_item(TableName=name, Item={"pk": {"S": "p1"}, "g1pk": {"S": "g1"}})
    desc = admin.describe_table(TableName=name)["Table"]
    table_arn = desc["TableArn"]
    backup_arn = admin.create_backup(TableName=name, BackupName="arnbk")["BackupDetails"]["BackupArn"]
    yield {
        "name": name,
        "table_arn": table_arn,
        "index_arn": table_arn + "/index/gsi1",
        "stream_arn": desc.get("LatestStreamArn"),
        "backup_arn": backup_arn,
    }
    _delete_backup_when_available(admin, backup_arn)
    try:
        admin.delete_table(TableName=name)
    except ClientError:
        pass


class TestExplicitDenyOnResourceArn:
    @pytest.fixture(autouse=True)
    def setup(self, auth_env, mgmt, account_id, region):
        self.endpoint = auth_env[0]
        self.mgmt = mgmt
        self.account_id = account_id
        self.region = region

    def _ddb(self, policy: dict, service: str = "dynamodb"):
        ak, sk = _user_with_policy(self.mgmt, self.account_id, policy)
        return _client(self.endpoint, ak, sk, self.region, service)

    def _assert_denied(self, fn):
        with pytest.raises(ClientError) as exc:
            fn()
        assert exc.value.response["Error"]["Code"] == "AccessDeniedException", (
            exc.value.response["Error"]
        )

    def _assert_validation(self, fn, substr: str):
        with pytest.raises(ClientError) as exc:
            fn()
        err = exc.value.response["Error"]
        assert err["Code"] == "ValidationException", err
        assert substr in err.get("Message", ""), err

    # -- tag operations: the core defect, explicit Deny on a tagged resource --

    def test_tag_resource_deny_blocks(self, table):
        d = self._ddb(_allow_all_deny("TagResource", table["table_arn"]))
        self._assert_denied(lambda: d.tag_resource(
            ResourceArn=table["table_arn"], Tags=[{"Key": "k", "Value": "v"}]))

    def test_untag_resource_deny_blocks(self, table):
        d = self._ddb(_allow_all_deny("UntagResource", table["table_arn"]))
        self._assert_denied(lambda: d.untag_resource(
            ResourceArn=table["table_arn"], TagKeys=["k"]))

    def test_list_tags_deny_blocks(self, table):
        d = self._ddb(_allow_all_deny("ListTagsOfResource", table["table_arn"]))
        self._assert_denied(lambda: d.list_tags_of_resource(ResourceArn=table["table_arn"]))

    # -- stream, backup, index operations --

    def test_describe_stream_deny_blocks(self, table):
        s = self._ddb(_allow_all_deny("DescribeStream", table["stream_arn"]), "dynamodbstreams")
        self._assert_denied(lambda: s.describe_stream(StreamArn=table["stream_arn"]))

    def test_describe_stream_wildcard_label_deny_blocks(self, table):
        # A stream label contains ':'. A Deny on table/<T>/stream/* must match
        # the concrete stream ARN, so the resource field is matched as a whole
        # with the wildcard spanning the colons in the label.
        wild = table["table_arn"] + "/stream/*"
        s = self._ddb(_allow_all_deny("DescribeStream", wild), "dynamodbstreams")
        self._assert_denied(lambda: s.describe_stream(StreamArn=table["stream_arn"]))

    def test_describe_stream_wildcard_label_allow_permits(self, table):
        # An Allow that grants only DescribeStream on table/<T>/stream/* must
        # match the concrete stream ARN and permit the call.
        wild = table["table_arn"] + "/stream/*"
        policy = {"Version": "2012-10-17", "Statement": [
            {"Effect": "Allow", "Action": "dynamodb:DescribeStream", "Resource": wild}]}
        s = self._ddb(policy, "dynamodbstreams")
        s.describe_stream(StreamArn=table["stream_arn"])  # must not raise

    def test_getrecords_exact_stream_deny_blocks(self, table):
        # GetShardIterator stays allowed; GetRecords against the same stream is
        # denied, because GetRecords is authorized against the stream the
        # iterator reads, not a table/*/stream/* wildcard.
        s = self._ddb(_allow_all_deny("GetRecords", table["stream_arn"]), "dynamodbstreams")
        desc = s.describe_stream(StreamArn=table["stream_arn"])["StreamDescription"]
        shard_id = desc["Shards"][0]["ShardId"]
        it = s.get_shard_iterator(
            StreamArn=table["stream_arn"], ShardId=shard_id,
            ShardIteratorType="TRIM_HORIZON")["ShardIterator"]
        self._assert_denied(lambda: s.get_records(ShardIterator=it))

    def test_getrecords_preupgrade_iterator_is_expired_not_invalid(self, table):
        # A shard iterator from a build before the stream ARN was carried in the
        # token decodes to exactly four fields (shard, type, seq, timestamp) with
        # no stream ARN. Before, GetRecords answered it with the non-retryable
        # ValidationException "Invalid ShardIterator", so a consumer reading
        # across the upgrade failed hard and its iterator chain renewed into the
        # same error on every call. It is now answered with
        # ExpiredIteratorException before authorization, whatever the caller's
        # policy, so the consumer renews its iterator instead.
        now = int(time.time())
        old_token = base64.standard_b64encode(
            f"shardId-00000000000000000000-00000001|TRIM_HORIZON||{now}".encode()
        ).decode()
        stream_wildcard = f"arn:aws:dynamodb:{self.region}:{self.account_id}:table/*/stream/*"
        policies = [
            ALLOW_ALL,
            {"Version": "2012-10-17", "Statement": [
                {"Effect": "Allow", "Action": "dynamodb:ListTables", "Resource": "*"}]},
            _allow_all_deny("GetRecords", stream_wildcard),
        ]
        for policy in policies:
            s = self._ddb(policy, "dynamodbstreams")
            with pytest.raises(ClientError) as exc:
                s.get_records(ShardIterator=old_token)
            err = exc.value.response["Error"]
            assert err["Code"] == "ExpiredIteratorException", (policy, err)
            assert err.get("Message") == "Shard iterator has expired", (policy, err)

    def test_getrecords_undecodable_iterator_is_invalid(self, table):
        # A token that does not decode (random base64, or a non-base64 string)
        # stays ValidationException "Invalid ShardIterator" before authorization,
        # whatever the caller's policy (measured 2026-10-20 for an allow-all
        # principal, a principal allowed only ListTables, and one with an
        # explicit Deny on GetRecords for every stream).
        tokens = [
            base64.standard_b64encode(uuid.uuid4().bytes * 8).decode(),
            "not-a-real-iterator-" + "x" * 40,
        ]
        stream_wildcard = f"arn:aws:dynamodb:{self.region}:{self.account_id}:table/*/stream/*"
        policies = [
            ALLOW_ALL,
            {"Version": "2012-10-17", "Statement": [
                {"Effect": "Allow", "Action": "dynamodb:ListTables", "Resource": "*"}]},
            _allow_all_deny("GetRecords", stream_wildcard),
        ]
        for policy in policies:
            s = self._ddb(policy, "dynamodbstreams")
            for token in tokens:
                with pytest.raises(ClientError) as exc:
                    s.get_records(ShardIterator=token)
                err = exc.value.response["Error"]
                assert err["Code"] == "ValidationException", (policy, token, err)
                assert err.get("Message") == "Invalid ShardIterator", (policy, token, err)

    def test_getrecords_forged_shard_reads_nothing(self, table):
        # A token that names the allowed stream ARN but a shard that does not
        # belong to it must not read: the storage read resolves the shard
        # against that stream. The real shard reads; the forged one errors.
        s = self._ddb({"Version": "2012-10-17", "Statement": [
            {"Effect": "Allow", "Action": "dynamodb:*", "Resource": "*"}]}, "dynamodbstreams")
        desc = s.describe_stream(StreamArn=table["stream_arn"])["StreamDescription"]
        shard_id = desc["Shards"][0]["ShardId"]
        real_it = s.get_shard_iterator(
            StreamArn=table["stream_arn"], ShardId=shard_id,
            ShardIteratorType="TRIM_HORIZON")["ShardIterator"]
        s.get_records(ShardIterator=real_it)  # control: real shard reads
        # Control: the helper's token of the real shard reads too, so the
        # refusal below comes from the shard, not from the token.
        s.get_records(ShardIterator=forge_shard_iterator(shard_id, table["stream_arn"]))
        forged = forge_shard_iterator("shardId-forged-0000000000000000", table["stream_arn"])
        with pytest.raises(ClientError) as exc:
            s.get_records(ShardIterator=forged)
        assert exc.value.response["Error"] == {
            "Code": "ResourceNotFoundException",
            "Message": STREAM_DOES_NOT_EXIST,
        }

    def test_delete_backup_deny_blocks(self, table):
        d = self._ddb(_allow_all_deny("DeleteBackup", table["backup_arn"]))
        self._assert_denied(lambda: d.delete_backup(BackupArn=table["backup_arn"]))

    # -- ListBackups authorizes the backup sub-resource, not the table --
    # The service evaluates table/<T>/backup/* (with TableName) and
    # table/*/backup/* (without), measured live. A Deny on that resource must
    # block ListBackups, and a least-privilege Allow on it must permit it; a
    # policy written against the bare table ARN does not affect ListBackups.

    def _backup_wild_table(self, table) -> str:
        return table["table_arn"] + "/backup/*"

    def _backup_wild_all(self) -> str:
        return f"arn:aws:dynamodb:{self.region}:{self.account_id}:table/*/backup/*"

    def test_list_backups_deny_backup_wildcard_with_table_blocks(self, table):
        d = self._ddb(_allow_all_deny("ListBackups", self._backup_wild_table(table)))
        self._assert_denied(lambda: d.list_backups(TableName=table["name"]))

    def test_list_backups_deny_backup_wildcard_no_table_blocks(self, table):
        d = self._ddb(_allow_all_deny("ListBackups", self._backup_wild_all()))
        self._assert_denied(lambda: d.list_backups())

    def test_list_backups_allow_backup_wildcard_with_table_permits(self, table):
        policy = {"Version": "2012-10-17", "Statement": [
            {"Effect": "Allow", "Action": "dynamodb:ListBackups",
             "Resource": self._backup_wild_table(table)}]}
        d = self._ddb(policy)
        d.list_backups(TableName=table["name"])  # must not raise

    def test_list_backups_allow_bare_table_denies(self, table):
        # An Allow written only on the bare table ARN does not grant ListBackups,
        # because the service evaluates the backup sub-resource.
        policy = {"Version": "2012-10-17", "Statement": [
            {"Effect": "Allow", "Action": "dynamodb:ListBackups",
             "Resource": table["table_arn"]}]}
        d = self._ddb(policy)
        self._assert_denied(lambda: d.list_backups(TableName=table["name"]))

    def test_list_backups_deny_bare_table_permits(self, table):
        # A Deny written on the bare table ARN does not block ListBackups,
        # because that is not the resource the service evaluates.
        d = self._ddb(_allow_all_deny("ListBackups", table["table_arn"]))
        d.list_backups(TableName=table["name"])  # must not raise

    def test_query_on_index_deny_blocks(self, table):
        d = self._ddb(_allow_all_deny("Query", table["index_arn"]))
        self._assert_denied(lambda: d.query(
            TableName=table["name"], IndexName="gsi1",
            KeyConditionExpression="g1pk = :p",
            ExpressionAttributeValues={":p": {"S": "g1"}}))

    # -- tag operations on an index ARN: ValidationException for every principal
    # The service accepts tags only on a table or stream; an index ARN is a
    # ValidationException before the IAM decision, for a principal with full
    # access and for one with none.

    _INDEX_MSG = "only table or stream is accepted"

    def test_tag_ops_on_index_arn_rejected_admin(self, table):
        d = self._ddb(ALLOW_ALL)
        self._assert_validation(lambda: d.tag_resource(
            ResourceArn=table["index_arn"], Tags=[{"Key": "k", "Value": "v"}]), self._INDEX_MSG)
        self._assert_validation(lambda: d.untag_resource(
            ResourceArn=table["index_arn"], TagKeys=["k"]), self._INDEX_MSG)
        self._assert_validation(lambda: d.list_tags_of_resource(
            ResourceArn=table["index_arn"]), self._INDEX_MSG)

    def test_tag_ops_on_index_arn_rejected_noperm(self, table):
        noperm = {"Version": "2012-10-17", "Statement": [
            {"Effect": "Allow", "Action": "dynamodb:ListTables", "Resource": "*"}]}
        d = self._ddb(noperm)
        self._assert_validation(lambda: d.tag_resource(
            ResourceArn=table["index_arn"], Tags=[{"Key": "k", "Value": "v"}]), self._INDEX_MSG)
        self._assert_validation(lambda: d.untag_resource(
            ResourceArn=table["index_arn"], TagKeys=["k"]), self._INDEX_MSG)
        self._assert_validation(lambda: d.list_tags_of_resource(
            ResourceArn=table["index_arn"]), self._INDEX_MSG)

    # -- tag operations on a backup ARN: not a DynamoDB resource, every principal
    # Measured live with a real backup ARN and with a short backup id.

    def test_tag_ops_on_backup_arn_rejected(self, table):
        arn = table["backup_arn"]
        msg = f"Provided Arn is not a DynamoDB resource arn: {arn}"
        noperm = {"Version": "2012-10-17", "Statement": [
            {"Effect": "Allow", "Action": "dynamodb:ListTables", "Resource": "*"}]}
        for policy in (ALLOW_ALL, noperm):
            d = self._ddb(policy)
            self._assert_validation(lambda: d.tag_resource(
                ResourceArn=arn, Tags=[{"Key": "k", "Value": "v"}]), msg)
            self._assert_validation(lambda: d.untag_resource(ResourceArn=arn, TagKeys=["k"]), msg)
            self._assert_validation(lambda: d.list_tags_of_resource(ResourceArn=arn), msg)

    # -- resource tags on stream and backup operations, measured live --
    # The service evaluates aws:ResourceTag only for a table, and for an index
    # through its base table. A stream holds a tag set of its own, but neither
    # the stream's tags nor the table's reach an operation on the stream, and a
    # backup operation sees none of the source table's tags. A StringEquals on
    # the tag never matches there and a Null test is true.

    def _abac_user(self, actions: list, key: str, null: bool = False):
        cond = ({"Null": {f"aws:ResourceTag/{key}": "true"}} if null
                else {"StringEquals": {f"aws:ResourceTag/{key}": "v"}})
        policy = {"Version": "2012-10-17", "Statement": [
            {"Effect": "Allow", "Action": actions, "Resource": "*", "Condition": cond}]}
        ak, sk = _user_with_policy(self.mgmt, self.account_id, policy)
        return (_client(self.endpoint, ak, sk, self.region),
                _client(self.endpoint, ak, sk, self.region, "dynamodbstreams"))

    def test_stream_operations_see_no_resource_tags(self, table):
        admin = self._ddb(ALLOW_ALL)
        stream, tbl = table["stream_arn"], table["table_arn"]
        admin.tag_resource(ResourceArn=stream, Tags=[{"Key": "stk", "Value": "v"}])
        admin.tag_resource(ResourceArn=tbl, Tags=[{"Key": "ttk", "Value": "v"}])
        try:
            # The stream and its table hold separate tag sets.
            stream_tags = admin.list_tags_of_resource(ResourceArn=stream)["Tags"]
            table_tags = admin.list_tags_of_resource(ResourceArn=tbl)["Tags"]
            assert {"Key": "stk", "Value": "v"} in stream_tags
            assert {"Key": "ttk", "Value": "v"} not in stream_tags
            assert {"Key": "ttk", "Value": "v"} in table_tags
            assert {"Key": "stk", "Value": "v"} not in table_tags

            actions = ["dynamodb:DescribeStream", "dynamodb:GetShardIterator",
                       "dynamodb:ListTagsOfResource"]
            for key in ("stk", "ttk"):
                d, s = self._abac_user(actions, key)
                self._assert_denied(lambda: s.describe_stream(StreamArn=stream))
                self._assert_denied(lambda: d.list_tags_of_resource(ResourceArn=stream))
            # Control: the table-tag condition is in force for the table itself.
            d, _ = self._abac_user(actions, "ttk")
            d.list_tags_of_resource(ResourceArn=tbl)  # must not raise

            # The tag is absent on the stream, so a Null test matches.
            d, s = self._abac_user(actions, "stk", null=True)
            shard = s.describe_stream(StreamArn=stream)["StreamDescription"]["Shards"][0]["ShardId"]
            s.get_shard_iterator(StreamArn=stream, ShardId=shard, ShardIteratorType="TRIM_HORIZON")
            d.list_tags_of_resource(ResourceArn=stream)
        finally:
            admin.untag_resource(ResourceArn=stream, TagKeys=["stk"])
            admin.untag_resource(ResourceArn=tbl, TagKeys=["ttk"])

    def test_backup_operations_see_no_resource_tags(self, table):
        # Pins the measured behaviour; the branch before the fix also read no
        # tags here, because nothing can be stored under a backup ARN.
        admin = self._ddb(ALLOW_ALL)
        tbl, backup = table["table_arn"], table["backup_arn"]
        admin.tag_resource(ResourceArn=tbl, Tags=[{"Key": "btk", "Value": "v"}])
        try:
            actions = ["dynamodb:DescribeBackup", "dynamodb:ListTagsOfResource"]
            d, _ = self._abac_user(actions, "btk")
            self._assert_denied(lambda: d.describe_backup(BackupArn=backup))
            d.list_tags_of_resource(ResourceArn=tbl)  # control: must not raise
            d, _ = self._abac_user(actions, "btk", null=True)
            d.describe_backup(BackupArn=backup)  # must not raise
        finally:
            admin.untag_resource(ResourceArn=tbl, TagKeys=["btk"])

    # -- TagResource ResourceArn error ordering, measured live, every row --
    # ValidationException before authorization (every principal) for a malformed
    # or non-table/stream ARN; for an admin, a table ARN with a wrong partition,
    # service, or region is ValidationException where a no-permissions principal
    # is denied by authorization. Every case is a refusal.

    def _ordering_variants(self, table) -> dict:
        parts = table["table_arn"].split(":")  # arn:aws:dynamodb:region:acct:table/name
        region, account = parts[3], parts[4]
        other_region = "us-west-2" if region != "us-west-2" else "us-east-1"
        return {
            "not_an_arn": "banana",
            "bad_resource_type": f"arn:aws:dynamodb:{region}:{account}:banana/x",
            "wrong_partition": table["table_arn"].replace("arn:aws:", "arn:aws-cn:", 1),
            "wrong_service": table["table_arn"].replace(":dynamodb:", ":s3:", 1),
            "cross_account": f"arn:aws:dynamodb:{region}:111122223333:table/{table['name']}",
            "cross_region": f"arn:aws:dynamodb:{other_region}:{account}:table/{table['name']}",
            "nonexistent": f"arn:aws:dynamodb:{region}:{account}:table/{table['name']}-nope-xyz",
            "index_arn_for_tag": table["index_arn"],
        }

    def _assert_code(self, fn, code: str, substr: str = ""):
        with pytest.raises(ClientError) as exc:
            fn()
        err = exc.value.response["Error"]
        assert err["Code"] == code, err
        if substr:
            assert substr in err.get("Message", ""), err

    def test_tag_ordering_noperm_matches_service(self, table):
        v = self._ordering_variants(table)
        noperm = {"Version": "2012-10-17", "Statement": [
            {"Effect": "Allow", "Action": "dynamodb:ListTables", "Resource": "*"}]}
        expect = {
            "not_an_arn": ("ValidationException", "ARNs must start with 'arn:'"),
            "bad_resource_type": ("ValidationException", "Provided Arn is not a DynamoDB resource arn"),
            "wrong_partition": ("AccessDeniedException", ""),
            "wrong_service": ("AccessDeniedException", ""),
            "cross_account": ("AccessDeniedException", ""),
            "cross_region": ("AccessDeniedException", ""),
            "nonexistent": ("AccessDeniedException", ""),
            "index_arn_for_tag": ("ValidationException", "only table or stream is accepted"),
        }
        for label, arn in v.items():
            code, substr = expect[label]
            d = self._ddb(noperm)
            self._assert_code(
                lambda a=arn, dd=d: dd.tag_resource(ResourceArn=a, Tags=[{"Key": "k", "Value": "v"}]),
                code, substr)

    def test_tag_ordering_admin_matches_service(self, table):
        v = self._ordering_variants(table)
        expect = {
            "not_an_arn": ("ValidationException", "ARNs must start with 'arn:'"),
            "bad_resource_type": ("ValidationException", "Provided Arn is not a DynamoDB resource arn"),
            "wrong_partition": ("ValidationException", "Invalid TableArn"),
            "wrong_service": ("ValidationException", "Invalid TableArn"),
            "cross_account": ("AccessDeniedException", ""),
            "cross_region": ("ValidationException", "Invalid TableArn"),
            "nonexistent": ("ResourceNotFoundException", ""),
            "index_arn_for_tag": ("ValidationException", "only table or stream is accepted"),
        }
        for label, arn in v.items():
            code, substr = expect[label]
            d = self._ddb(ALLOW_ALL)
            self._assert_code(
                lambda a=arn, dd=d: dd.tag_resource(ResourceArn=a, Tags=[{"Key": "k", "Value": "v"}]),
                code, substr)

    # -- the denial names the ARN as the caller supplied it (issue #447) --
    # Measured on DynamoDB 2026-10-20 (TagResource, no-policy caller): the
    # message carries the caller's partition, service and region unchanged, and
    # an ARN in another account answers "Access is denied" for an admin and a
    # no-policy caller alike.

    def _denial_message(self, fn) -> str:
        with pytest.raises(ClientError) as exc:
            fn()
        err = exc.value.response["Error"]
        assert err["Code"] == "AccessDeniedException", err
        return err["Message"]

    def test_tag_denial_names_supplied_arn_noperm(self, table):
        v = self._ordering_variants(table)
        noperm = {"Version": "2012-10-17", "Statement": [
            {"Effect": "Allow", "Action": "dynamodb:ListTables", "Resource": "*"}]}
        d = self._ddb(noperm)
        for label in ("wrong_partition", "wrong_service", "cross_region", "nonexistent"):
            arn = v[label]
            msg = self._denial_message(
                lambda a=arn: d.tag_resource(ResourceArn=a, Tags=[{"Key": "k", "Value": "v"}]))
            assert f"on resource: {arn} because no identity-based policy allows " in msg, (label, msg)

    def test_tag_cross_account_is_access_denied_for_every_principal(self, table):
        arn = self._ordering_variants(table)["cross_account"]
        noperm = {"Version": "2012-10-17", "Statement": [
            {"Effect": "Allow", "Action": "dynamodb:ListTables", "Resource": "*"}]}
        for policy in (noperm, ALLOW_ALL):
            d = self._ddb(policy)
            msg = self._denial_message(
                lambda: d.tag_resource(ResourceArn=arn, Tags=[{"Key": "k", "Value": "v"}]))
            assert msg == "Access is denied", msg

    def test_tag_cross_account_index_and_backup_arns_are_access_denied(self, table):
        # Measured on DynamoDB 2026-10-24 (admin): another account's index or
        # backup ARN answers "Access is denied", not the shape ValidationException
        # the same ARN in this account gets.
        region = table["table_arn"].split(":")[3]
        base = f"arn:aws:dynamodb:{region}:111122223333:table/{table['name']}"
        d = self._ddb(ALLOW_ALL)
        for arn in (f"{base}/index/gsi1", f"{base}/backup/01700000000000-aaaaaaaa"):
            msg = self._denial_message(
                lambda a=arn: d.tag_resource(ResourceArn=a, Tags=[{"Key": "k", "Value": "v"}]))
            assert msg == "Access is denied", (arn, msg)

    def test_get_item_table_arn_in_tablename_denial_names_table_arn(self, table):
        # Measured on DynamoDB 2026-10-20 (resource-probe GetItem_tableArnInTableName).
        noperm = {"Version": "2012-10-17", "Statement": [
            {"Effect": "Allow", "Action": "dynamodb:ListTables", "Resource": "*"}]}
        d = self._ddb(noperm)
        msg = self._denial_message(
            lambda: d.get_item(TableName=table["table_arn"], Key={"pk": {"S": "p1"}}))
        assert (
            f"dynamodb:GetItem on resource: {table['table_arn']} because no identity-based "
            "policy allows the dynamodb:GetItem action"
        ) in msg, msg

    # -- permission chains: a Deny anywhere in the chain blocks the operation --

    def test_restore_from_backup_deny_target_item_action_blocks(self, table):
        # A restore writes items into the target table, so the service (and now
        # ExtendDB) require the item actions on the target. A Deny on PutItem for
        # the target table name blocks the restore.
        target = table["table_arn"] + "-rfb"
        d = self._ddb(_allow_all_deny("PutItem", target))
        self._assert_denied(lambda: d.restore_table_from_backup(
            TargetTableName=table["name"] + "-rfb", BackupArn=table["backup_arn"]))

    def test_restore_to_point_in_time_is_refused_before_authorization(self, table):
        # On DynamoDB (measured 2026-10-22 and 2026-11-10), a caller with no
        # policy is denied on dynamodb:Scan on the target table, and a caller
        # allowed dynamodb:* gets "Table ARN is invalid." for an index source.
        # Point-in-time recovery is not in this release, so ExtendDB refuses
        # every restore before it authorizes it: each caller, including one
        # with an explicit Deny on the target, gets the same refusal.
        policies = [
            {"Version": "2012-10-17", "Statement": []},
            ALLOW_ALL,
            _allow_all_deny("PutItem", table["table_arn"] + "-pitr"),
        ]
        for policy in policies:
            d = self._ddb(policy)
            for source in ({"SourceTableArn": table["index_arn"]},
                           {"SourceTableName": table["name"]}):
                with pytest.raises(ClientError) as exc:
                    d.restore_table_to_point_in_time(
                        TargetTableName=table["name"] + "-pitr", UseLatestRestorableTime=True,
                        **source)
                err = exc.value.response["Error"]
                assert (err["Code"], err["Message"]) == RESTORE_REFUSED, (policy, source, err)

    def test_an_enable_is_authorized_before_it_is_refused(self, table):
        # An UpdateContinuousBackups that enables point-in-time recovery is
        # authorized as a disable is: a caller with no policy and a caller
        # with an explicit Deny on the action for the table are denied, and a
        # caller allowed dynamodb:* gets the refusal.
        denied = [
            {"Version": "2012-10-17", "Statement": []},
            _allow_all_deny("UpdateContinuousBackups", table["table_arn"]),
        ]
        for policy in denied + [ALLOW_ALL]:
            ak, sk = _user_with_policy(self.mgmt, self.account_id, policy)
            d = _client(self.endpoint, ak, sk, self.region, validate=False)
            for flag in (True, "true"):
                with pytest.raises(ClientError) as exc:
                    d.update_continuous_backups(
                        TableName=table["name"],
                        PointInTimeRecoverySpecification={"PointInTimeRecoveryEnabled": flag})
                err = exc.value.response["Error"]
                if policy is ALLOW_ALL:
                    assert (err["Code"], err["Message"]) == ENABLE_REFUSED, (policy, flag, err)
                else:
                    assert err["Code"] == "AccessDeniedException", (policy, flag, err)

    def test_the_refusal_comes_after_authentication(self, table):
        # A request that does not authenticate gets the authentication error,
        # not the point-in-time recovery refusal.
        ak, _ = _user_with_policy(self.mgmt, self.account_id, ALLOW_ALL)
        clients = {
            "UnrecognizedClientException": _client(
                self.endpoint, "AKIA" + "X" * 16, "x" * 40, self.region),
            "InvalidSignatureException": _client(self.endpoint, ak, "x" * 40, self.region),
        }
        for code, d in clients.items():
            for call in (
                lambda: d.restore_table_to_point_in_time(
                    SourceTableName=table["name"], TargetTableName=table["name"] + "-pitr",
                    UseLatestRestorableTime=True),
                lambda: d.update_continuous_backups(
                    TableName=table["name"],
                    PointInTimeRecoverySpecification={"PointInTimeRecoveryEnabled": True}),
            ):
                with pytest.raises(ClientError) as exc:
                    call()
                assert exc.value.response["Error"]["Code"] == code, exc.value.response["Error"]

    def test_export_deny_table_blocks(self, table):
        d = self._ddb(_allow_all_deny("ExportTableToPointInTime", table["table_arn"]))
        self._assert_denied(lambda: d.export_table_to_point_in_time(
            TableArn=table["table_arn"], S3Bucket="bb-arn-nobucket"))

    def test_import_deny_new_table_blocks(self, table):
        new_table = table["table_arn"] + "-imp"
        d = self._ddb(_allow_all_deny("ImportTable", new_table))
        self._assert_denied(lambda: d.import_table(
            S3BucketSource={"S3Bucket": "bb-arn-nobucket"},
            InputFormat="DYNAMODB_JSON",
            TableCreationParameters={
                "TableName": table["name"] + "-imp", "BillingMode": "PAY_PER_REQUEST",
                "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
                "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}]}))

    # -- fail closed: a respelled ARN cannot evade a Deny on the canonical ARN --

    def test_respelled_stream_arn_cannot_bypass_deny(self, table):
        """A principal with a Deny on the canonical stream ARN gets no stream
        back for a request that respells the partition. The service refuses the
        respelled ARN before the IAM decision with ValidationException "Invalid
        StreamArn" (measured 2026-10-22), so ExtendDB does the same instead of
        canonicalizing it; the fuller matrix is in test_stream_arn_scope.py."""
        respelled = table["stream_arn"].replace("arn:aws:", "arn:aws-cn:")
        s = self._ddb(_allow_all_deny("DescribeStream", table["stream_arn"]), "dynamodbstreams")
        with pytest.raises(ClientError) as exc:
            s.describe_stream(StreamArn=respelled)
        err = exc.value.response["Error"]
        assert err["Code"] == "ValidationException", err
        assert err.get("Message") == "Invalid StreamArn", err

    def test_table_arn_in_tablename_deny_blocks(self, table):
        """A Deny on the table ARN blocks GetItem whether TableName is the bare
        name or the table ARN."""
        d = self._ddb(_allow_all_deny("GetItem", table["table_arn"]))
        self._assert_denied(lambda: d.get_item(
            TableName=table["name"], Key={"pk": {"S": "p1"}}))
        d2 = self._ddb(_allow_all_deny("GetItem", table["table_arn"]))
        self._assert_denied(lambda: d2.get_item(
            TableName=table["table_arn"], Key={"pk": {"S": "p1"}}))

    def test_table_arn_in_tablename_keeps_leading_keys_fence(self, table):
        """A principal fenced to one partition with dynamodb:LeadingKeys is
        refused another partition when it names the table by ARN, as it is when
        it names the table by name. Measured on DynamoDB 2026-10-20: GetItem with
        the table ARN as TableName for a partition outside the fence returns
        AccessDeniedException."""
        d = self._ddb({
            "Version": "2012-10-17",
            "Statement": [{
                "Effect": "Allow",
                "Action": "dynamodb:*",
                "Resource": table["table_arn"],
                "Condition": {"ForAllValues:StringEquals": {"dynamodb:LeadingKeys": ["p1"]}},
            }],
        })
        self._assert_denied(lambda: d.get_item(
            TableName=table["name"], Key={"pk": {"S": "other"}}))
        self._assert_denied(lambda: d.get_item(
            TableName=table["table_arn"], Key={"pk": {"S": "other"}}))

    # -- positive control: without the Deny, the operation is allowed --

    def test_allow_without_deny_permits_tagging(self, table):
        d = self._ddb(ALLOW_ALL)
        # Must not raise.
        d.tag_resource(ResourceArn=table["table_arn"], Tags=[{"Key": "ctrl", "Value": "1"}])
        time.sleep(0)

    # -- AccessDenied message form matches the service (both forms) --

    def test_explicit_deny_message_form(self, table):
        d = self._ddb(_allow_all_deny("TagResource", table["table_arn"]))
        with pytest.raises(ClientError) as exc:
            d.tag_resource(ResourceArn=table["table_arn"], Tags=[{"Key": "k", "Value": "v"}])
        msg = exc.value.response["Error"]["Message"]
        assert "with an explicit deny in an identity-based policy" in msg, msg

    def test_implicit_deny_message_form(self, table):
        # A principal allowed only ListTables is denied GetItem with the
        # implicit-deny message form.
        policy = {"Version": "2012-10-17", "Statement": [
            {"Effect": "Allow", "Action": "dynamodb:ListTables", "Resource": "*"}]}
        d = self._ddb(policy)
        with pytest.raises(ClientError) as exc:
            d.get_item(TableName=table["name"], Key={"pk": {"S": "p1"}})
        msg = exc.value.response["Error"]["Message"]
        assert "because no identity-based policy allows the dynamodb:GetItem action" in msg, msg

    # -- DescribeEndpoints: signed request, no IAM permission ----------------

    def test_describe_endpoints_needs_no_iam_permission(self):
        # DynamoDB checks the signature on DescribeEndpoints but evaluates no
        # IAM policy: a user with no policy, one allowed only ListTables, and
        # ones with an explicit Deny on dynamodb:DescribeEndpoints or on
        # dynamodb:* all get the endpoint list (measured 2026-10-20).
        user = f"u{uuid.uuid4().hex[:10]}"
        assert self.mgmt.create_user(self.account_id, user, "TestPass123!").status_code == 201
        resp = self.mgmt.create_access_key(self.account_id, user)
        assert resp.status_code == 201, resp.text
        creds = resp.json()
        no_policy = _client(self.endpoint, creds["access_key_id"],
                            creds["secret_access_key"], self.region)
        clients = [
            no_policy,
            self._ddb({"Version": "2012-10-17", "Statement": [
                {"Effect": "Allow", "Action": "dynamodb:ListTables", "Resource": "*"}]}),
            self._ddb(_allow_all_deny("DescribeEndpoints", "*")),
            self._ddb({"Version": "2012-10-17", "Statement": [
                {"Effect": "Deny", "Action": "dynamodb:*", "Resource": "*"}]}),
        ]
        for c in clients:
            endpoints = c.describe_endpoints()["Endpoints"]
            assert len(endpoints) == 1, endpoints
            assert endpoints[0]["Address"], endpoints


def _deny_tag(actions: list[str], key: str, value: str = "secret") -> dict:
    return {
        "Version": "2012-10-17",
        "Statement": [
            {"Effect": "Allow", "Action": "dynamodb:*", "Resource": "*"},
            {
                "Effect": "Deny",
                "Action": [f"dynamodb:{a}" for a in actions],
                "Resource": "*",
                "Condition": {"StringEquals": {key: value}},
            },
        ],
    }


def _abac_allow_tag(actions: list[str], key: str, region: str, account_id: str,
                    value: str = "secret") -> dict:
    return {
        "Version": "2012-10-17",
        "Statement": [
            {
                "Effect": "Allow",
                "Action": [f"dynamodb:{a}" for a in actions],
                "Resource": f"arn:aws:dynamodb:{region}:{account_id}:table/*",
                "Condition": {"StringEquals": {key: value}},
            }
        ],
    }


@pytest.fixture(scope="module")
def tagged_table(auth_env, mgmt, account_id, region):
    """A table with a GSI, one item, and a resource tag classification=secret."""
    endpoint = auth_env[0]
    ak, sk = _user_with_policy(mgmt, account_id, ALLOW_ALL)
    admin = _client(endpoint, ak, sk, region)
    name = f"t{uuid.uuid4().hex[:8]}"
    admin.create_table(
        TableName=name,
        AttributeDefinitions=[
            {"AttributeName": "pk", "AttributeType": "S"},
            {"AttributeName": "g1pk", "AttributeType": "S"},
        ],
        KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}],
        GlobalSecondaryIndexes=[{
            "IndexName": "gsi1",
            "KeySchema": [{"AttributeName": "g1pk", "KeyType": "HASH"}],
            "Projection": {"ProjectionType": "ALL"},
        }],
        BillingMode="PAY_PER_REQUEST",
        Tags=[{"Key": "classification", "Value": "secret"}],
    )
    wait_for_active(admin, name)
    admin.put_item(TableName=name, Item={"pk": {"S": "p1"}, "g1pk": {"S": "g1"}})
    desc = admin.describe_table(TableName=name)["Table"]
    return {"name": name, "table_arn": desc["TableArn"],
            "index_arn": desc["TableArn"] + "/index/gsi1"}


class TestIndexResourceTagAuthorization:
    """A secondary index inherits its table's tags for authorization.

    Resource tags are stored under the table ARN. An index Query or Scan is
    authorized against the index ARN, so looking tags up by that exact ARN found
    nothing: an ABAC Deny on the table's tags did not reach the index (the index
    read returned the same items the base-table read was denied), and an ABAC
    Allow conditioned on the table's tags refused every index read. The key is
    aws:ResourceTag, the only form the service resolves; dynamodb:ResourceTag is
    absent for every resource (see test_abac.py). The DynamoDB developer guide
    states indexes inherit the tags you add to the table.
    """

    @pytest.fixture(autouse=True)
    def setup(self, auth_env, mgmt, account_id, region):
        self.endpoint = auth_env[0]
        self.mgmt = mgmt
        self.account_id = account_id
        self.region = region

    def _ddb(self, policy: dict):
        ak, sk = _user_with_policy(self.mgmt, self.account_id, policy)
        return _client(self.endpoint, ak, sk, self.region)

    def _base_query(self, d, name):
        return d.query(TableName=name, KeyConditionExpression="pk = :p",
                       ExpressionAttributeValues={":p": {"S": "p1"}})

    def _index_query(self, d, name):
        return d.query(TableName=name, IndexName="gsi1",
                       KeyConditionExpression="g1pk = :g",
                       ExpressionAttributeValues={":g": {"S": "g1"}})

    def _index_scan(self, d, name):
        return d.scan(TableName=name, IndexName="gsi1")

    def _denied(self, fn):
        with pytest.raises(ClientError) as exc:
            fn()
        assert exc.value.response["Error"]["Code"] == "AccessDeniedException", (
            exc.value.response["Error"]
        )

    @pytest.mark.parametrize("key", ["aws:ResourceTag/classification"])
    def test_abac_deny_on_table_tag_reaches_index(self, tagged_table, key):
        # Allow * with a Deny on Query/Scan when the resource tag
        # classification=secret. The base-table Query is denied (the tag
        # resolves on the table); the index Query and index Scan must be denied
        # too, because the index inherits the table's tag. Before, the index
        # read saw an empty tag set and returned the items.
        d = self._ddb(_deny_tag(["Query", "Scan"], key))
        self._denied(lambda: self._base_query(d, tagged_table["name"]))
        self._denied(lambda: self._index_query(d, tagged_table["name"]))
        self._denied(lambda: self._index_scan(d, tagged_table["name"]))

    @pytest.mark.parametrize("key", ["aws:ResourceTag/classification"])
    def test_abac_allow_conditioned_on_table_tag_grants_index(self, tagged_table, key):
        # An Allow on Query/Scan for table/* conditioned on the resource tag
        # classification=secret grants the base-table Query and must also grant
        # the index Query and Scan, because the index inherits the table's tag.
        # Before, the index read saw an empty tag set and was refused.
        d = self._ddb(_abac_allow_tag(["Query", "Scan"], key, self.region, self.account_id))
        self._base_query(d, tagged_table["name"])
        self._index_query(d, tagged_table["name"])
        self._index_scan(d, tagged_table["name"])


class TestArnKindValidationMessages:
    """ARN-field validation before the IAM decision, measured on live DynamoDB
    (security-2026-10-20/bounty/live-r2/arn-kinds-live.json).

    Stream and backup fields are validated strictly before authorization: a
    table ARN, an xrn: ARN, or an empty partition gives ValidationException
    'Invalid StreamArn' / 'Invalid Backup ARN', for a no-permissions principal
    and an admin alike. An export TableArn is validated loosely: only an
    unparseable value is refused before authorization ('tableArn is not a valid
    ARN'); a well-formed stream ARN of the wrong kind is authorized against that
    stream ARN (a no-permissions principal is denied naming it) and the export
    handler then refuses it ('Invalid Request: Table ARN is invalid.').
    """

    @pytest.fixture(autouse=True)
    def setup(self, auth_env, mgmt, account_id, region):
        self.endpoint = auth_env[0]
        self.mgmt = mgmt
        self.account_id = account_id
        self.region = region

    def _ddb(self, policy: dict, service: str = "dynamodb"):
        ak, sk = _user_with_policy(self.mgmt, self.account_id, policy)
        return _client(self.endpoint, ak, sk, self.region, service)

    def _tarn(self, name: str = "t") -> str:
        return f"arn:aws:dynamodb:{self.region}:{self.account_id}:table/{name}"

    def _assert_validation(self, fn, msg: str):
        with pytest.raises(ClientError) as exc:
            fn()
        err = exc.value.response["Error"]
        assert err["Code"] == "ValidationException", err
        assert err.get("Message") == msg, err

    # -- stream reads: strict, 'Invalid StreamArn' before authz --

    def test_describe_stream_wrong_kind_is_invalid_streamarn(self):
        for policy in (ALLOW_ALL, {"Version": "2012-10-17", "Statement": []}):
            s = self._ddb(policy, "dynamodbstreams")
            for arn in [
                self._tarn(),  # a table ARN
                "xrn:aws:dynamodb:" + self.region + ":" + self.account_id + ":table/t/stream/x",
                "arn::dynamodb:" + self.region + ":" + self.account_id + ":table/t/stream/x",
            ]:
                self._assert_validation(
                    lambda a=arn, c=s: c.describe_stream(StreamArn=a), "Invalid StreamArn")

    def test_get_shard_iterator_table_arn_is_invalid_streamarn(self):
        s = self._ddb(ALLOW_ALL, "dynamodbstreams")
        self._assert_validation(
            lambda: s.get_shard_iterator(
                StreamArn=self._tarn(), ShardId="shardId-00000000000000000000-00000001", ShardIteratorType="TRIM_HORIZON"),
            "Invalid StreamArn")

    # -- backup ops: strict, 'Invalid Backup ARN' before authz --

    def test_describe_backup_wrong_kind_is_invalid_backup_arn(self):
        for policy in (ALLOW_ALL, {"Version": "2012-10-17", "Statement": []}):
            d = self._ddb(policy)
            for arn in [
                self._tarn(),
                "xrn:aws:dynamodb:" + self.region + ":" + self.account_id + ":table/t/backup/01-ab",
            ]:
                self._assert_validation(
                    lambda a=arn, c=d: c.describe_backup(BackupArn=a), "Invalid Backup ARN")

    def test_delete_backup_table_arn_is_invalid_backup_arn(self):
        d = self._ddb(ALLOW_ALL)
        self._assert_validation(
            lambda: d.delete_backup(BackupArn=self._tarn()), "Invalid Backup ARN")

    def test_blank_backup_id_is_invalid_backup_arn_before_authz(self):
        # A backup id of one or two whitespace characters, counted as sent
        # with its line terminator, sent by a principal with no policy
        # (measured on 2026-12-08).
        d = self._ddb({"Version": "2012-10-17", "Statement": []})
        for backup_id in (" ", "  ", "\t", "\n\n"):
            arn = self._tarn() + "/backup/" + backup_id
            for call in (d.describe_backup, d.delete_backup):
                self._assert_validation(lambda c=call, a=arn: c(BackupArn=a), "Invalid Backup ARN")

    # -- export: unparseable refused before authz; well-formed wrong-kind after --

    def test_export_unparseable_tablearn_is_refused_before_authz(self):
        # Refused for a no-permissions principal and an admin alike, before the
        # IAM decision. Includes the A1 bypass ARN (repeated table/ segment).
        for arn in [
            self._tarn("allowed") + "/stream/table/secret",  # A1 bypass
            self._tarn("a") + "/index/table/b",
            "table/x",
            "xrn:aws:dynamodb:" + self.region + ":" + self.account_id + ":table/t",
        ]:
            for policy in (ALLOW_ALL, {"Version": "2012-10-17", "Statement": []}):
                d = self._ddb(policy)
                self._assert_validation(
                    lambda a=arn, c=d: c.export_table_to_point_in_time(
                        TableArn=a, S3Bucket="b"),
                    "One or more parameter values were invalid: tableArn is not a valid ARN")

    def test_export_wellformed_stream_arn_is_authorized_then_refused(self):
        # A well-formed stream ARN of the wrong kind is NOT refused before
        # authorization: authorization runs against the stream ARN as given,
        # not against the table it belongs to (measured live: a no-permissions
        # principal's AccessDenied names the stream ARN).
        stream = self._tarn("t") + "/stream/2026-01-01T00:00:00.000"

        # No-permissions principal: denied, and the denial names the stream
        # ARN. An authorization that dropped the stream sub-resource would name
        # the bare table ARN instead.
        noperm = self._ddb({"Version": "2012-10-17", "Statement": []})
        with pytest.raises(ClientError) as exc:
            noperm.export_table_to_point_in_time(TableArn=stream, S3Bucket="b")
        err = exc.value.response["Error"]
        assert err["Code"] == "AccessDeniedException", err
        assert f"on resource: {stream} because" in err.get("Message", ""), err

        # An Allow on the bare table ARN does not cover the stream ARN, so the
        # export is denied. An authorization against the bare table would let
        # it through to the handler.
        table_only = self._ddb({
            "Version": "2012-10-17",
            "Statement": [{
                "Effect": "Allow",
                "Action": "dynamodb:ExportTableToPointInTime",
                "Resource": self._tarn("t"),
            }],
        })
        with pytest.raises(ClientError) as exc:
            table_only.export_table_to_point_in_time(TableArn=stream, S3Bucket="b")
        err = exc.value.response["Error"]
        assert err["Code"] == "AccessDeniedException", err
        assert f"on resource: {stream} because" in err.get("Message", ""), err

        # An authorized principal passes authorization and the handler refuses
        # the request with a ValidationException. The handler's own 'Invalid
        # Request: Table ARN is invalid.' message is covered by the
        # extract_table_name_from_arn unit test, because this server has no
        # export paths configured and its 'export disabled' check runs first.
        admin = self._ddb(ALLOW_ALL)
        with pytest.raises(ClientError) as exc:
            admin.export_table_to_point_in_time(TableArn=stream, S3Bucket="b")
        assert exc.value.response["Error"]["Code"] == "ValidationException", (
            exc.value.response["Error"])
