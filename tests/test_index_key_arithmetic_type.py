"""An arithmetic value written to a secondary index key of another type.

Measured on DynamoDB (us-east-1, 2026-12-18, each request twice):

- UpdateItem and TransactWriteItems name a set of number types after `Actual:`,
  `{N,HD,DOUBLE,FLOAT}`. The service's order of the names varies, so the tests
  compare the set. It does so for a sum of literals, a sum that reads attributes,
  and a difference, and before the condition of the request.
- ExecuteStatement names five types, `{HD, N, FLOAT, DOUBLE, INT}`, or six with
  DECIMAL. The service chooses by table, on a GSI made by CreateTable and on one
  added by UpdateTable alike, and keeps its choice for the life of the table.
  ExtendDB names five. ExecuteTransaction and BatchExecuteStatement name six, with DECIMAL.
- With more than one faulty index key, an UpdateExpression request reports the
  first index in byte order of the names, each index's key attributes in key
  schema order, whatever the order of the actions and the kind of operand. A
  PartiQL UPDATE walks the indexes in an order that is a function of the names
  and not their order, so these tests send it one fault.

On the service, a new table with several GSIs answers the computed value wording
for its first requests. The `arith_table` fixture sends a bounded warm-up before
the tests, so the file can run against the service as well as against ExtendDB.
"""

from __future__ import annotations

import re
import time

import pytest
from botocore.exceptions import ClientError

from conftest import _is_real_dynamodb, scoped_table

HEAD = "One or more parameter values were invalid: Type mismatch for Index Key "
UPDATE_SET = {"N", "HD", "DOUBLE", "FLOAT"}
STATEMENT_SET = {"N", "HD", "DOUBLE", "FLOAT", "INT"}
PARTIQL_WRITE_SET = STATEMENT_SET | {"DECIMAL"}
ONE = {":one": {"N": "1"}}


@pytest.fixture(scope="module")
def arith_table(dynamodb_client):
    """GSIs gsi_b on the string attribute sa, gsi_c on the binary attribute bb and gsi_a on the
    number attribute na, so that the index name order differs from the attribute order."""
    with scoped_table(
        dynamodb_client,
        attribute_definitions=[
            {"AttributeName": "pk", "AttributeType": "S"},
            {"AttributeName": "sa", "AttributeType": "S"},
            {"AttributeName": "bb", "AttributeType": "B"},
            {"AttributeName": "na", "AttributeType": "N"},
            {"AttributeName": "ch", "AttributeType": "S"},
            {"AttributeName": "cr", "AttributeType": "B"},
            {"AttributeName": "be", "AttributeType": "S"},
            {"AttributeName": "al", "AttributeType": "S"},
        ],
        key_schema=[{"AttributeName": "pk", "KeyType": "HASH"}],
        GlobalSecondaryIndexes=[
            {
                "IndexName": name,
                "KeySchema": [{"AttributeName": attr, "KeyType": "HASH"}],
                "Projection": {"ProjectionType": "ALL"},
            }
            for name, attr in [("gsi_b", "sa"), ("gsi_c", "bb"), ("gsi_a", "na"), ("alpha", "al"), ("Beta", "be")]
        ]
        + [
            {
                "IndexName": "gsi_h",
                "KeySchema": [
                    {"AttributeName": "ch", "KeyType": "HASH"},
                    {"AttributeName": "cr", "KeyType": "RANGE"},
                ],
                "Projection": {"ProjectionType": "ALL"},
            }
        ],
    ) as name:
        _warm_up(dynamodb_client, name)
        yield name


def _warm_up(client, table: str) -> None:
    """Send the probe until the service answers the type mismatch text, at most 40 times.

    shortcut: bounded retry on a service-side warm-up, drop once the service stops needing it."""
    for _ in range(40):
        try:
            client.update_item(
                TableName=table, Key={"pk": {"S": "k"}}, UpdateExpression="SET sa = :one - :one",
                ExpressionAttributeValues=ONE,
            )
        except ClientError as err:
            if err.response["Error"]["Message"].startswith(HEAD):
                return
            time.sleep(0.25)


def _parse(message: str) -> tuple[str, str, str, set[str], str]:
    """The attribute, expected type, actual types and index of an index key mismatch."""
    assert message.startswith(HEAD), message
    m = re.fullmatch(r"(\w+) Expected: (\w) Actual: (\{[^}]*\}|\w+) IndexName: (\w+)", message[len(HEAD):])
    assert m, message
    actual = m.group(3)
    names = {n.strip() for n in actual.strip("{}").split(",")}
    return m.group(1), m.group(2), actual, names, m.group(4)


def _update_message(client, table: str, expr: str, vals: dict | None = None, cond: str | None = None) -> str:
    args = {"TableName": table, "Key": {"pk": {"S": "k"}}, "UpdateExpression": expr}
    if vals:
        args["ExpressionAttributeValues"] = vals
    if cond:
        args["ConditionExpression"] = cond
    with pytest.raises(ClientError) as exc_info:
        client.update_item(**args)
    assert exc_info.value.response["Error"]["Code"] == "ValidationException"
    return exc_info.value.response["Error"]["Message"]


def _transact_message(client, table: str, expr: str, vals: dict | None = None) -> str:
    update = {"TableName": table, "Key": {"pk": {"S": "k"}}, "UpdateExpression": expr}
    if vals:
        update["ExpressionAttributeValues"] = vals
    with pytest.raises(ClientError) as exc_info:
        client.transact_write_items(TransactItems=[{"Update": update}])
    reasons = exc_info.value.response["CancellationReasons"]
    assert [r["Code"] for r in reasons] == ["ValidationError"]
    return reasons[0]["Message"]


def _partiql_message(client, table: str, statement: str, surface: str) -> str:
    statement = statement.format(table=table)
    if surface == "statement":
        with pytest.raises(ClientError) as single:
            client.execute_statement(Statement=statement)
        return single.value.response["Error"]["Message"]
    if surface == "transaction":
        with pytest.raises(ClientError) as txn:
            client.execute_transaction(TransactStatements=[{"Statement": statement}])
        return txn.value.response["CancellationReasons"][0]["Message"]
    return client.batch_execute_statement(Statements=[{"Statement": statement}])["Responses"][0]["Error"]["Message"]


SURFACES = [("statement", STATEMENT_SET), ("transaction", PARTIQL_WRITE_SET), ("batch", PARTIQL_WRITE_SET)]


class TestArithmeticTypeSet:
    @pytest.mark.parametrize(
        "expr, vals",
        [
            ("SET sa = :one - :one", ONE),
            ("SET sa = :one + :one, na = :one", ONE),
            ("SET sa = na + :one", ONE),
            ("SET sa = na + na", None),
            ("SET sa = absent + :one", ONE),
        ],
        ids=["difference", "sum-of-literals", "sum-reading-an-attribute", "two-attributes", "absent-attribute"],
    )
    def test_update_item_and_transact_name_the_set_of_number_types(self, dynamodb_client, arith_table, expr, vals):
        for message in (
            _update_message(dynamodb_client, arith_table, expr, vals),
            _transact_message(dynamodb_client, arith_table, expr, vals),
        ):
            attr, expected, _, names, index = _parse(message)
            assert (attr, expected, index) == ("sa", "S", "gsi_b")
            assert names == UPDATE_SET

    def test_the_type_is_checked_before_the_condition_of_an_absent_item(self, dynamodb_client, arith_table):
        message = _update_message(
            dynamodb_client, arith_table, "SET sa = :one - :one", ONE, "attribute_exists(pk)"
        )
        assert _parse(message)[3] == UPDATE_SET

    def test_a_binary_key_gets_the_same_set(self, dynamodb_client, arith_table):
        attr, expected, _, names, index = _parse(_update_message(dynamodb_client, arith_table, "SET bb = na - :one", ONE))
        assert (attr, expected, index, names) == ("bb", "B", "gsi_c", UPDATE_SET)

    def test_list_append_keeps_its_one_type(self, dynamodb_client, arith_table):
        vals = {":l": {"L": [{"N": "1"}]}}
        message = _update_message(dynamodb_client, arith_table, "SET sa = list_append(l, :l)", vals)
        assert _parse(message)[2] == "L"

    def test_arithmetic_on_a_number_key_is_not_a_type_fault(self, dynamodb_client, arith_table):
        dynamodb_client.put_item(TableName=arith_table, Item={"pk": {"S": "num"}, "x": {"N": "2"}})
        dynamodb_client.update_item(
            TableName=arith_table, Key={"pk": {"S": "num"}}, UpdateExpression="SET na = x + :one",
            ExpressionAttributeValues=ONE,
        )
        item = dynamodb_client.get_item(TableName=arith_table, Key={"pk": {"S": "num"}}, ConsistentRead=True)["Item"]
        assert item["na"] == {"N": "3"}


class TestWhichFaultIsReported:
    """Indexes gsi_a on na (N), gsi_b on sa (S), gsi_c on bb (B), in name order."""

    @pytest.mark.parametrize(
        "expr",
        [
            "SET sa = :one + :one, bb = :one",
            "SET bb = :one, sa = :one + :one",
            "SET sa = :one, bb = :one + :one",
        ],
        ids=["arithmetic-then-literal", "literal-then-arithmetic", "literal-then-arithmetic-on-the-later-index"],
    )
    def test_the_first_index_in_name_order_decides_whatever_the_order_of_the_actions(self, dynamodb_client, arith_table, expr):
        for message in (
            _update_message(dynamodb_client, arith_table, expr, ONE),
            _transact_message(dynamodb_client, arith_table, expr, ONE),
        ):
            assert _parse(message)[4] == "gsi_b"

    def test_a_literal_on_an_earlier_index_beats_an_arithmetic_value(self, dynamodb_client, arith_table):
        vals = {":s": {"S": "x"}, **ONE}
        message = _update_message(dynamodb_client, arith_table, "SET sa = :one + :one, na = :s", vals)
        assert _parse(message)[:3] == ("na", "N", "S")


    def test_the_hash_key_of_an_index_is_reported_before_its_range_key(self, dynamodb_client, arith_table):
        for expr in ("SET cr = :one, ch = :one", "SET ch = :one, cr = :one", "SET cr = :one, ch = :one + :one"):
            message = _update_message(dynamodb_client, arith_table, expr, ONE)
            assert _parse(message)[:2] == ("ch", "S")

    def test_index_names_are_compared_by_byte_order(self, dynamodb_client, arith_table):
        for expr in ("SET al = :one, be = :one", "SET be = :one, al = :one"):
            assert _parse(_update_message(dynamodb_client, arith_table, expr, ONE))[4] == "Beta"


class TestPartiQLUpdate:
    @pytest.mark.parametrize("surface, types", SURFACES)
    def test_a_partiql_update_names_the_types_of_its_api(self, dynamodb_client, arith_table, surface, types):
        statement = "UPDATE \"{table}\" SET sa = na + 1 WHERE pk = 'k'"
        attr, expected, _, names, index = _parse(_partiql_message(dynamodb_client, arith_table, statement, surface))
        assert (attr, expected, index) == ("sa", "S", "gsi_b")
        if surface == "statement" and _is_real_dynamodb():
            assert names in (types, types | {"DECIMAL"})
        else:
            assert names == types
