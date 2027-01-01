# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""U+0000 in index names and table names, and table names of a bad length.

DynamoDB refuses U+0000 inside an index name or a table name with the member
pattern ValidationException. Measured against the service with SDK parameter
validation off, so the service, not the SDK, decided: the index name row on
2026-09-18, and every other row on 2026-10-24 (the CreateTable table name row
on both dates). Every row passed against the service again on 2026-11-04
(us-east-1).

The table-name row is checked on every operation that carries a bare
TableName, since the name is used before any handler runs.

Order against authorization (measured 2026-10-24, not encoded as a test): a
principal with no DynamoDB permission gets the same tableName pattern
ValidationException for DescribeTable, PutItem and Scan with a U+0000 name
(and the requestItems sentence for BatchWriteItem), and AccessDeniedException
for DescribeTable on a real table. The pattern check precedes the IAM decision.
This suite has no denied-principal fixture against the service, so the row is
recorded here as a comment; the server places the check before authorization
(crates/server/src/table_name_gate.rs).
"""

import pytest
from botocore.exceptions import ClientError

from helpers import (
    assert_member_pattern,
    assert_validation,
    unique_name,
    wait_for_active,
    wait_for_deleted,
)

NUL = "\u0000"
PATTERN = "Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+"
MAP_KEYS = (
    "Map keys must satisfy constraint: [Member must have length less than or equal to 255, "
    "Member must have length greater than or equal to 3, "
    "Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+]"
)


@pytest.fixture()
def raw_table_factory(raw_client):
    created: list[str] = []

    def _create(**kwargs) -> str:
        name = kwargs.pop("TableName", None) or unique_name("nul")
        raw_client.create_table(TableName=name, BillingMode="PAY_PER_REQUEST", **kwargs)
        created.append(name)
        wait_for_active(raw_client, name)
        return name

    yield _create

    for name in created:
        try:
            raw_client.delete_table(TableName=name)
            wait_for_deleted(raw_client, name)
        except Exception:
            pass


def _validation_error(exc: ClientError, location: str, value: str) -> None:
    assert_member_pattern(exc, location, value)


class TestNulInNames:
    def test_gsi_name_with_nul_is_refused(self, raw_client):
        gsi_name = f"gsi{NUL}1"
        with pytest.raises(ClientError) as exc:
            raw_client.create_table(
                TableName=unique_name("nul"),
                BillingMode="PAY_PER_REQUEST",
                KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}],
                AttributeDefinitions=[
                    {"AttributeName": "pk", "AttributeType": "S"},
                    {"AttributeName": "gk", "AttributeType": "S"},
                ],
                GlobalSecondaryIndexes=[
                    {
                        "IndexName": gsi_name,
                        "KeySchema": [{"AttributeName": "gk", "KeyType": "HASH"}],
                        "Projection": {"ProjectionType": "ALL"},
                    }
                ],
            )
        resp = exc.value.response
        assert resp["ResponseMetadata"]["HTTPStatusCode"] == 400
        assert resp["Error"]["Code"] == "ValidationException"
        assert "indexName" in resp["Error"]["Message"]
        assert PATTERN in resp["Error"]["Message"]

    def test_create_table_with_nul_in_table_name_is_refused(self, raw_client):
        bad = f"nul{NUL}table"
        with pytest.raises(ClientError) as exc:
            raw_client.create_table(
                TableName=bad,
                BillingMode="PAY_PER_REQUEST",
                KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}],
                AttributeDefinitions=[{"AttributeName": "pk", "AttributeType": "S"}],
            )
        _validation_error(exc.value, "tableName", bad)

    @pytest.mark.parametrize(
        "call",
        [
            pytest.param(lambda c, t: c.describe_table(TableName=t), id="DescribeTable"),
            pytest.param(lambda c, t: c.delete_table(TableName=t), id="DeleteTable"),
            pytest.param(
                lambda c, t: c.update_table(TableName=t, BillingMode="PAY_PER_REQUEST"),
                id="UpdateTable",
            ),
            pytest.param(
                lambda c, t: c.put_item(TableName=t, Item={"pk": {"S": "a"}}), id="PutItem"
            ),
            pytest.param(
                lambda c, t: c.get_item(TableName=t, Key={"pk": {"S": "a"}}), id="GetItem"
            ),
            pytest.param(
                lambda c, t: c.update_item(
                    TableName=t,
                    Key={"pk": {"S": "a"}},
                    UpdateExpression="SET v = :v",
                    ExpressionAttributeValues={":v": {"S": "a"}},
                ),
                id="UpdateItem",
            ),
            pytest.param(
                lambda c, t: c.delete_item(TableName=t, Key={"pk": {"S": "a"}}),
                id="DeleteItem",
            ),
            pytest.param(
                lambda c, t: c.query(
                    TableName=t,
                    KeyConditionExpression="pk = :v",
                    ExpressionAttributeValues={":v": {"S": "a"}},
                ),
                id="Query",
            ),
            pytest.param(lambda c, t: c.scan(TableName=t), id="Scan"),
        ],
    )
    def test_operations_with_nul_in_table_name_are_refused(self, raw_client, call):
        bad = f"nul{NUL}table"
        with pytest.raises(ClientError) as exc:
            call(raw_client, bad)
        _validation_error(exc.value, "tableName", bad)

    @pytest.mark.parametrize("name", ["a b"], ids=["space"])
    def test_query_and_scan_with_other_bad_characters_are_refused(self, raw_client, name):
        """Same sentence for any character outside the pattern (measured with a space)."""
        with pytest.raises(ClientError) as exc:
            raw_client.scan(TableName=name)
        _validation_error(exc.value, "tableName", name)
        with pytest.raises(ClientError) as exc:
            raw_client.query(
                TableName=name,
                KeyConditionExpression="pk = :v",
                ExpressionAttributeValues={":v": {"S": "a"}},
            )
        _validation_error(exc.value, "tableName", name)


class TestNulInNestedTableNames:
    """Table names carried inside RequestItems or TransactItems.

    Measured 2026-10-24 and 2026-12-24. For the batch operations the service
    quotes the whole RequestItems map inside ``Value '...'`` as compact JSON,
    which ExtendDB does too for a key outside the pattern (see
    ``test_batch_map_key_quote.py``). These tests compare the sentence from
    ``at 'requestItems'`` onward, and the offending key must appear in the
    value (with the U+0000 normalised, since the value carries it as the six
    characters ``\\u0000``). A key of a bad length inside the pattern is
    still quoted alone by the engine (#1056).
    """

    @staticmethod
    def _request_items_error(exc: ClientError, key: str, constraint: str = MAP_KEYS) -> None:
        resp = exc.response
        assert resp["ResponseMetadata"]["HTTPStatusCode"] == 400
        assert resp["Error"]["Code"] == "ValidationException"
        msg = resp["Error"]["Message"]
        assert msg.startswith("1 validation error detected: Value '"), msg
        assert msg.endswith(f"' at 'requestItems' failed to satisfy constraint: {constraint}"), msg
        value = msg[len("1 validation error detected: Value '") : msg.rindex("' at 'requestItems'")]
        assert key.replace(NUL, "") in value.replace(NUL, "").replace("\\u0000", ""), msg

    def test_batch_write_item_with_nul_request_items_key_is_refused(self, raw_client):
        bad = f"nul{NUL}table"
        with pytest.raises(ClientError) as exc:
            raw_client.batch_write_item(
                RequestItems={bad: [{"PutRequest": {"Item": {"pk": {"S": "a"}}}}]}
            )
        self._request_items_error(exc.value, bad)

    def test_batch_get_item_with_nul_request_items_key_is_refused(self, raw_client):
        bad = f"nul{NUL}table"
        with pytest.raises(ClientError) as exc:
            raw_client.batch_get_item(RequestItems={bad: {"Keys": [{"pk": {"S": "a"}}]}})
        self._request_items_error(exc.value, bad)

    def test_transact_write_items_with_nul_table_name_is_refused(self, raw_client):
        bad = f"nul{NUL}table"
        with pytest.raises(ClientError) as exc:
            raw_client.transact_write_items(
                TransactItems=[{"Put": {"TableName": bad, "Item": {"pk": {"S": "a"}}}}]
            )
        _validation_error(exc.value, "transactItems.1.member.put.tableName", bad)

    def test_transact_get_items_with_nul_table_name_is_refused(self, raw_client):
        bad = f"nul{NUL}table"
        with pytest.raises(ClientError) as exc:
            raw_client.transact_get_items(
                TransactItems=[{"Get": {"TableName": bad, "Key": {"pk": {"S": "a"}}}}]
            )
        _validation_error(exc.value, "transactItems.1.member.get.tableName", bad)


class TestNulInTableArn:
    """A TableName or ResourceArn that is a table ARN whose table segment
    contains U+0000 (measured 2026-10-24). The ARN is built in the caller's
    own account and region, read from a table the test creates."""

    @pytest.fixture()
    def nul_arn(self, raw_client, raw_table_factory):
        name = raw_table_factory(
            KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}],
            AttributeDefinitions=[{"AttributeName": "pk", "AttributeType": "S"}],
        )
        real = raw_client.describe_table(TableName=name)["Table"]["TableArn"]
        prefix = real[: real.rindex("table/") + len("table/")]
        return f"{prefix}nul{NUL}table"

    @staticmethod
    def _arn_table_name_error(exc: ClientError, arn: str) -> None:
        resp = exc.response
        assert resp["ResponseMetadata"]["HTTPStatusCode"] == 400
        assert resp["Error"]["Code"] == "ValidationException"
        assert resp["Error"]["Message"] == (
            f"1 validation error detected: Value '{arn}' at 'tableName' failed to satisfy "
            "constraint: Table name of ARN must satisfy regular expression pattern: "
            "[a-zA-Z0-9_.-]+"
        )

    def test_describe_table_with_nul_arn_segment_is_refused(self, raw_client, nul_arn):
        with pytest.raises(ClientError) as exc:
            raw_client.describe_table(TableName=nul_arn)
        self._arn_table_name_error(exc.value, nul_arn)

    def test_put_item_with_nul_arn_segment_is_refused(self, raw_client, nul_arn):
        with pytest.raises(ClientError) as exc:
            raw_client.put_item(TableName=nul_arn, Item={"pk": {"S": "a"}})
        self._arn_table_name_error(exc.value, nul_arn)

    @pytest.mark.parametrize(
        "call",
        [
            pytest.param(
                lambda c, a: c.tag_resource(ResourceArn=a, Tags=[{"Key": "k", "Value": "v"}]),
                id="TagResource",
            ),
            pytest.param(lambda c, a: c.untag_resource(ResourceArn=a, TagKeys=["k"]), id="UntagResource"),
            pytest.param(lambda c, a: c.list_tags_of_resource(ResourceArn=a), id="ListTagsOfResource"),
        ],
    )
    def test_tag_operations_with_nul_arn_segment_are_refused(self, raw_client, nul_arn, call):
        """Measured on all three operations on 2026-10-24."""
        with pytest.raises(ClientError) as exc:
            call(raw_client, nul_arn)
        resp = exc.value.response
        assert resp["ResponseMetadata"]["HTTPStatusCode"] == 400
        assert resp["Error"]["Code"] == "ValidationException"
        assert resp["Error"]["Message"] == (
            f"Invalid TableArn: Invalid ResourceArn provided as input {nul_arn}"
        )


N256 = "n" * 256
E256 = "\u00e9" * 256
K256 = "k" * 256
LEN3 = "Member must have length greater than or equal to 3"
LEN255 = "Member must have length less than or equal to 255"
EMPTY = (
    "1 validation error detected: Value at 'TableName' failed to satisfy constraint: "
    "Member must have length greater than or equal to 1"
)
A1024 = "a" * 1024
A1025 = "a" * 1025
X65536 = "x" * 65536
MAP_KEYS_MEMBER = (
    "Map keys must satisfy constraint: [Member must have length less than or equal to 1024, "
    "Member must have length greater than or equal to 1]"
)


def _at(value: str, location: str, clause: str) -> str:
    return f"Value '{value}' at '{location}' failed to satisfy constraint: {clause}"


def _one(value: str, location: str, clause: str) -> str:
    return f"1 validation error detected: {_at(value, location, clause)}"


def _key(pk: str) -> dict:
    return {"pk": {"S": pk}, "sk": {"S": "b"}}


def _put(table: str, pk: str) -> dict:
    return {"Put": {"TableName": table, "Item": _key(pk)}}


def _over(location: str) -> str:
    """A name over the 1024 characters of the TableName member."""
    return (
        f"1 validation error detected: Value at '{location}' failed to satisfy constraint: "
        "Member must have length less than or equal to 1024"
    )


def _pk(pk: str) -> dict:
    return {"pk": {"S": pk}}


# Issue #1056: a table name shorter than 3 or longer than 255 characters, and
# an empty one, measured on 2026-11-13, 2026-11-14 and 2026-11-18 (us-east-1).
# The rows from GetItem-over-1024 on were measured on 2026-12-03: a name over
# 1024 characters, and the faults that a name of a bad length comes ahead of.
# Each row is (call, expected): a message, or ("requestItems", key) for the
# map-key sentence, whose quoted value is compared as in
# TestNulInNestedTableNames, with the constraint list as a third item when it
# is not MAP_KEYS. `t` is a table keyed on pk and sk.
LENGTH_ROWS = [
    pytest.param(
        lambda c, t: c.get_item(TableName="ab", Key={"pk": {"S": "a"}}),
        _one("ab", "tableName", LEN3),
        id="GetItem-short",
    ),
    pytest.param(
        lambda c, t: c.get_item(TableName=N256, Key=_key("a")),
        _one(N256, "tableName", LEN255),
        id="GetItem-long",
    ),
    pytest.param(
        lambda c, t: c.get_item(TableName="", Key={"pk": {"S": "a"}}), EMPTY, id="GetItem-empty"
    ),
    pytest.param(
        lambda c, t: c.put_item(TableName="", Item={"pk": {"S": "a"}}), EMPTY, id="PutItem-empty"
    ),
    pytest.param(
        lambda c, t: c.describe_table(TableName=""),
        f"2 validation errors detected: {_at('', 'tableName', LEN3)}; {_at('', 'tableName', PATTERN)}",
        id="DescribeTable-empty",
    ),
    pytest.param(
        lambda c, t: c.transact_write_items(
            TransactItems=[
                _put(t, "a"),
                {
                    "Update": {
                        "TableName": "ab",
                        "Key": _key("c"),
                        "UpdateExpression": "SET v = :v",
                        "ExpressionAttributeValues": {":v": {"S": "x"}},
                    }
                },
            ]
        ),
        _one("ab", "transactItems.2.member.update.tableName", LEN3),
        id="TransactWriteItems-short",
    ),
    pytest.param(
        lambda c, t: c.transact_write_items(
            TransactItems=[
                _put(t, "a"),
                _put(t, "c"),
                {"Delete": {"TableName": N256, "Key": _key("d")}},
            ]
        ),
        _one(N256, "transactItems.3.member.delete.tableName", LEN255),
        id="TransactWriteItems-long",
    ),
    pytest.param(
        lambda c, t: c.transact_write_items(
            TransactItems=[_put("ab", "a"), {"Delete": {"TableName": N256, "Key": _key("c")}}]
        ),
        "2 validation errors detected: "
        f"{_at('ab', 'transactItems.1.member.put.tableName', LEN3)}; "
        f"{_at(N256, 'transactItems.2.member.delete.tableName', LEN255)}",
        id="TransactWriteItems-short-and-long",
    ),
    pytest.param(
        lambda c, t: c.transact_write_items(
            TransactItems=[_put("ab", "a"), {"Delete": {"TableName": "bad name", "Key": _key("c")}}]
        ),
        "2 validation errors detected: "
        f"{_at('ab', 'transactItems.1.member.put.tableName', LEN3)}; "
        f"{_at('bad name', 'transactItems.2.member.delete.tableName', PATTERN)}",
        id="TransactWriteItems-short-and-pattern",
    ),
    # Issue #1488, measured 2026-11-18 and 2026-12-28: a name that fails both
    # constraints lists the pattern clause first in every action.
    pytest.param(
        lambda c, t: c.transact_write_items(
            TransactItems=[{"Delete": {"TableName": "a*", "Key": _key("c")}}]
        ),
        "2 validation errors detected: "
        f"{_at('a*', 'transactItems.1.member.delete.tableName', PATTERN)}; "
        f"{_at('a*', 'transactItems.1.member.delete.tableName', LEN3)}",
        id="TransactWriteItems-pattern-then-short",
    ),
    pytest.param(
        lambda c, t: c.transact_write_items(
            TransactItems=[_put("ab", "a"), _put(E256, "b"), _put("b*", "c")]
        ),
        "5 validation errors detected: "
        f"{_at('ab', 'transactItems.1.member.put.tableName', LEN3)}; "
        f"{_at(E256, 'transactItems.2.member.put.tableName', PATTERN)}; "
        f"{_at(E256, 'transactItems.2.member.put.tableName', LEN255)}; "
        f"{_at('b*', 'transactItems.3.member.put.tableName', PATTERN)}; "
        f"{_at('b*', 'transactItems.3.member.put.tableName', LEN3)}",
        id="TransactWriteItems-pattern-then-length-in-member-order",
    ),
    pytest.param(
        lambda c, t: c.batch_get_item(RequestItems={"ab": {"Keys": [{"pk": {"S": "a"}}]}}),
        ("requestItems", "ab"),
        id="BatchGetItem-short",
    ),
    pytest.param(
        lambda c, t: c.batch_get_item(RequestItems={"ab": {"Keys": [{"pk": {"S": 'a"b\\c\nd'}}]}}),
        ("requestItems", "ab"),
        id="BatchGetItem-short-escaped-value",
    ),
    pytest.param(
        lambda c, t: c.batch_get_item(
            RequestItems={
                K256: {
                    "ConsistentRead": True,
                    "ExpressionAttributeNames": {"#p": "pk"},
                    "Keys": [{"pk": {"S": "a"}}],
                    "ProjectionExpression": "#p",
                }
            }
        ),
        ("requestItems", K256),
        id="BatchGetItem-long",
    ),
    pytest.param(
        lambda c, t: c.batch_write_item(
            RequestItems={"ab": [{"PutRequest": {"Item": {"pk": {"S": "a"}}}}]}
        ),
        ("requestItems", "ab"),
        id="BatchWriteItem-short",
    ),
    pytest.param(
        lambda c, t: c.get_item(TableName=A1025, Key=_pk("a")),
        _over("TableName"),
        id="GetItem-over-1024",
    ),
    pytest.param(
        lambda c, t: c.get_item(TableName=A1024, Key=_pk("a")),
        _one(A1024, "tableName", LEN255),
        id="GetItem-1024",
    ),
    pytest.param(
        lambda c, t: c.put_item(TableName=A1025, Item=_pk("a")),
        _over("TableName"),
        id="PutItem-over-1024",
    ),
    pytest.param(
        lambda c, t: c.batch_get_item(
            RequestItems={"ab": {"Keys": [_pk("a")]}, A1025: {"Keys": [_pk("a")]}}
        ),
        _over(f"RequestItems.{A1025}"),
        id="BatchGetItem-over-1024-beside-short",
    ),
    pytest.param(
        lambda c, t: c.batch_write_item(
            RequestItems={
                "ab": [{"PutRequest": {"Item": _pk("a")}}],
                A1025: [{"PutRequest": {"Item": _pk("a")}}],
            }
        ),
        ("requestItems", A1025, MAP_KEYS_MEMBER),
        id="BatchWriteItem-over-1024-beside-short",
    ),
    pytest.param(
        lambda c, t: c.transact_write_items(
            TransactItems=[
                {"Put": {"TableName": "ab", "Item": _pk("a")}},
                {"Delete": {"TableName": A1025, "Key": _pk("b")}},
            ]
        ),
        _over("TransactItems.1.member.Delete.TableName"),
        id="TransactWriteItems-over-1024-beside-short",
    ),
    pytest.param(
        lambda c, t: c.transact_write_items(
            TransactItems=[
                {"Put": {"TableName": "bad name", "Item": _pk("a")}},
                {"Delete": {"TableName": A1025, "Key": _pk("b")}},
            ]
        ),
        _over("TransactItems.1.member.Delete.TableName"),
        id="TransactWriteItems-over-1024-beside-pattern",
    ),
    pytest.param(
        lambda c, t: c.transact_write_items(
            TransactItems=[{"Put": {"TableName": A1024, "Item": _pk("a")}}]
        ),
        _one(A1024, "transactItems.1.member.put.tableName", LEN255),
        id="TransactWriteItems-1024",
    ),
    pytest.param(
        lambda c, t: c.transact_write_items(
            TransactItems=[{"Put": {"TableName": "ab", "Item": {**_pk("a"), X65536: {"S": "v"}}}}]
        ),
        _one("ab", "transactItems.1.member.put.tableName", LEN3),
        id="TransactWriteItems-short-before-attribute-name",
    ),
    pytest.param(
        lambda c, t: c.transact_write_items(
            TransactItems=[
                {
                    "Update": {
                        "TableName": "ab",
                        "Key": _pk("a"),
                        "UpdateExpression": "SET #n = :v",
                        "ExpressionAttributeNames": {"#n": X65536},
                        "ExpressionAttributeValues": {":v": {"S": "x"}},
                    }
                }
            ]
        ),
        _one("ab", "transactItems.1.member.update.tableName", LEN3),
        id="TransactWriteItems-short-before-expression-name",
    ),
    pytest.param(
        lambda c, t: c.transact_write_items(
            TransactItems=[
                {
                    "Put": {"TableName": "ab", "Item": _pk("a")},
                    "Delete": {"TableName": f"{t}-absent", "Key": _pk("a")},
                }
            ]
        ),
        _one("ab", "transactItems.1.member.put.tableName", LEN3),
        id="TransactWriteItems-short-before-two-members",
    ),
    pytest.param(
        lambda c, t: c.transact_write_items(
            ClientRequestToken="t" * 37,
            TransactItems=[{"Put": {"TableName": "ab", "Item": _pk("a")}}],
        ),
        "1 validation error detected: Value at 'ClientRequestToken' failed to satisfy constraint: "
        "Member must have length less than or equal to 36",
        id="TransactWriteItems-token-before-short",
    ),
    # Measured on 2026-12-07: an action with no operation comes ahead of the
    # name of a bad length.
    pytest.param(
        lambda c, t: c.transact_write_items(
            TransactItems=[{}, {"Put": {"TableName": "ab", "Item": _pk("a")}}]
        ),
        _one("", "transactItems",
             "TransactWriteRequest should contain Delete or Put or Update or ConditionCheck"),
        id="TransactWriteItems-no-operation-before-short",
    ),
    pytest.param(
        lambda c, t: c.batch_write_item(
            RequestItems={"ab": [{"PutRequest": {"Item": {**_pk("a"), X65536: {"S": "v"}}}}]}
        ),
        ("requestItems", "ab"),
        id="BatchWriteItem-short-before-attribute-name",
    ),
    # Measured on 2026-12-15: a BatchGetItem name of a bad length comes ahead
    # of the parameter, projection, duplicate key, NULL key and number checks,
    # also for a name over 1024 characters and for a fault in another table.
    *(
        pytest.param(
            lambda c, t, ka=ka: c.batch_get_item(RequestItems={"ab": ka}),
            ("requestItems", "ab"),
            id=f"BatchGetItem-short-before-{fault}",
        )
        for fault, ka in [
            ("null-key", {"Keys": [{"pk": {"NULL": True}}]}),
            ("null-false-key", {"Keys": [{"pk": {"NULL": False}}]}),
            ("duplicate-keys", {"Keys": [_pk("a"), _pk("a")]}),
            ("number", {"Keys": [{"pk": {"N": "abc"}}]}),
            ("parameter-mix", {"Keys": [_pk("a")], "ProjectionExpression": "pk",
                               "AttributesToGet": ["pk"]}),
            ("undefined-name", {"Keys": [_pk("a")], "ProjectionExpression": "#x"}),
            ("projection-syntax", {"Keys": [_pk("a")], "ProjectionExpression": "a b"}),
            ("unused-name", {"Keys": [_pk("a")], "ProjectionExpression": "pk",
                             "ExpressionAttributeNames": {"#u": "u"}}),
            ("overlapping-paths", {"Keys": [_pk("a")], "ProjectionExpression": "a, a.b"}),
            ("names-without-expression", {"Keys": [_pk("a")],
                                          "ExpressionAttributeNames": {"#u": "u"}}),
        ]
    ),
    pytest.param(
        lambda c, t: c.batch_get_item(RequestItems={A1025: {"Keys": [_pk("a"), _pk("a")]}}),
        _over(f"RequestItems.{A1025}"),
        id="BatchGetItem-over-1024-before-duplicate-keys",
    ),
    pytest.param(
        lambda c, t: c.batch_get_item(
            RequestItems={"ab": {"Keys": [_pk("a")]}, "abc": {"Keys": [_pk("a"), _pk("a")]}}
        ),
        ("requestItems", "ab"),
        id="BatchGetItem-short-before-duplicate-keys-of-another-table",
    ),
]


class TestTableNameLengths:
    """The service refuses these names with ValidationException before it
    looks a table up; the TransactWriteItems rows list every action's fault."""

    @pytest.fixture(scope="class")
    def keyed_table(self, raw_client):
        name = unique_name("len")
        raw_client.create_table(
            TableName=name,
            BillingMode="PAY_PER_REQUEST",
            KeySchema=[
                {"AttributeName": "pk", "KeyType": "HASH"},
                {"AttributeName": "sk", "KeyType": "RANGE"},
            ],
            AttributeDefinitions=[
                {"AttributeName": "pk", "AttributeType": "S"},
                {"AttributeName": "sk", "AttributeType": "S"},
            ],
        )
        wait_for_active(raw_client, name)
        yield name
        try:
            raw_client.delete_table(TableName=name)
            wait_for_deleted(raw_client, name)
        except Exception:
            pass

    @pytest.mark.parametrize("call,expected", LENGTH_ROWS)
    def test_a_name_of_a_bad_length_is_refused(self, raw_client, keyed_table, call, expected):
        with pytest.raises(ClientError) as exc:
            call(raw_client, keyed_table)
        if isinstance(expected, tuple):
            TestNulInNestedTableNames._request_items_error(exc.value, *expected[1:])
        else:
            assert_validation(exc.value, expected)
