# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""A zero with an exponent outside the number range is refused (#1526).

DynamoDB range checks a zero on its exponent less its fraction digits, as it
does any other number: `0E126` is a `Number overflow` and `0E-131` a `Number
underflow`. The legacy `QueryFilter`, `ScanFilter` and the Scan
`ExpressionAttributeValues` check no number on main (#562, #618) and are not
covered here. The checks match the message by its first words, because the
prefix each operation puts ahead of it is covered by
test_number_validation_all_ops.py.
"""

from __future__ import annotations

import pytest
from botocore.exceptions import ClientError

OVERFLOW = "Number overflow"
UNDERFLOW = "Number underflow"

REFUSED = [
    ("0e999", OVERFLOW),
    ("0e126", OVERFLOW),
    ("0.0e200", OVERFLOW),
    ("-0E126", OVERFLOW),
    ("0e-999", UNDERFLOW),
    ("0E-131", UNDERFLOW),
    ("0.0E-130", UNDERFLOW),
]
ACCEPTED = ["0E125", "0.0E126", "0E-130", "0"]


@pytest.fixture()
def string_table(create_and_cleanup_table) -> str:
    return create_and_cleanup_table()["TableDescription"]["TableName"]


@pytest.fixture()
def number_table(create_and_cleanup_table) -> str:
    return create_and_cleanup_table(
        AttributeDefinitions=[
            {"AttributeName": "pk", "AttributeType": "S"},
            {"AttributeName": "sk", "AttributeType": "N"},
        ],
        KeySchema=[
            {"AttributeName": "pk", "KeyType": "HASH"},
            {"AttributeName": "sk", "KeyType": "RANGE"},
        ],
    )["TableDescription"]["TableName"]


def _refused(call, text: str) -> None:
    with pytest.raises(ClientError) as ei:
        call()
    err = ei.value.response["Error"]
    assert err["Code"] == "ValidationException"
    assert text in err["Message"], err["Message"]


@pytest.mark.parametrize("value,text", REFUSED)
class TestRefused:
    def test_put_item_attribute(self, dynamodb_client, string_table, value, text):
        _refused(lambda: dynamodb_client.put_item(
            TableName=string_table,
            Item={"pk": {"S": "a"}, "n": {"N": value}},
        ), text)

    def test_put_item_in_number_set_list_and_map(
        self, dynamodb_client, string_table, value, text
    ):
        for attribute in (
            {"NS": ["1", value]},
            {"L": [{"N": value}]},
            {"M": {"x": {"N": value}}},
        ):
            _refused(lambda: dynamodb_client.put_item(
                TableName=string_table,
                Item={"pk": {"S": "a"}, "n": attribute},
            ), text)

    def test_put_item_sort_key(self, dynamodb_client, number_table, value, text):
        _refused(lambda: dynamodb_client.put_item(
            TableName=number_table,
            Item={"pk": {"S": "a"}, "sk": {"N": value}},
        ), text)

    def test_put_item_condition_value(self, dynamodb_client, string_table, value, text):
        _refused(lambda: dynamodb_client.put_item(
            TableName=string_table,
            Item={"pk": {"S": "a"}},
            ConditionExpression="attribute_not_exists(n) OR n = :v",
            ExpressionAttributeValues={":v": {"N": value}},
        ), text)

    def test_update_item_value(self, dynamodb_client, string_table, value, text):
        _refused(lambda: dynamodb_client.update_item(
            TableName=string_table,
            Key={"pk": {"S": "a"}},
            UpdateExpression="SET n = :v",
            ExpressionAttributeValues={":v": {"N": value}},
        ), text)

    def test_get_item_key(self, dynamodb_client, number_table, value, text):
        _refused(lambda: dynamodb_client.get_item(
            TableName=number_table, Key={"pk": {"S": "a"}, "sk": {"N": value}}
        ), text)

    def test_delete_item_key(self, dynamodb_client, number_table, value, text):
        _refused(lambda: dynamodb_client.delete_item(
            TableName=number_table, Key={"pk": {"S": "a"}, "sk": {"N": value}}
        ), text)

    def test_batch_get_item_key(self, dynamodb_client, number_table, value, text):
        _refused(lambda: dynamodb_client.batch_get_item(RequestItems={
            number_table: {"Keys": [{"pk": {"S": "a"}, "sk": {"N": value}}]}
        }), text)

    def test_batch_write_item_item(self, dynamodb_client, string_table, value, text):
        _refused(lambda: dynamodb_client.batch_write_item(RequestItems={
            string_table: [
                {"PutRequest": {"Item": {"pk": {"S": "a"}, "n": {"N": value}}}}
            ]
        }), text)

    def test_transact_write_items_item(self, dynamodb_client, string_table, value, text):
        _refused(lambda: dynamodb_client.transact_write_items(TransactItems=[
            {"Put": {
                "TableName": string_table,
                "Item": {"pk": {"S": "a"}, "n": {"N": value}},
            }},
        ]), text)

    def test_transact_get_items_key(self, dynamodb_client, number_table, value, text):
        _refused(lambda: dynamodb_client.transact_get_items(TransactItems=[
            {"Get": {
                "TableName": number_table,
                "Key": {"pk": {"S": "a"}, "sk": {"N": value}},
            }},
        ]), text)

    def test_query_key_condition_value(self, dynamodb_client, number_table, value, text):
        _refused(lambda: dynamodb_client.query(
            TableName=number_table,
            KeyConditionExpression="pk = :p AND sk = :v",
            ExpressionAttributeValues={":p": {"S": "a"}, ":v": {"N": value}},
        ), text)

    def test_query_legacy_key_conditions(self, dynamodb_client, number_table, value, text):
        _refused(lambda: dynamodb_client.query(
            TableName=number_table,
            KeyConditions={
                "pk": {"AttributeValueList": [{"S": "a"}], "ComparisonOperator": "EQ"},
                "sk": {"AttributeValueList": [{"N": value}], "ComparisonOperator": "EQ"},
            },
        ), text)

    def test_query_filter_expression_value(self, dynamodb_client, number_table, value, text):
        _refused(lambda: dynamodb_client.query(
            TableName=number_table,
            KeyConditionExpression="pk = :p",
            FilterExpression="n = :v",
            ExpressionAttributeValues={":p": {"S": "a"}, ":v": {"N": value}},
        ), text)

    def test_partiql_select_parameter(self, dynamodb_client, string_table, value, text):
        _refused(lambda: dynamodb_client.execute_statement(
            Statement=f'SELECT * FROM "{string_table}" WHERE pk = ? AND n = ?',
            Parameters=[{"S": "a"}, {"N": value}],
        ), text)

    def test_partiql_insert_parameter(self, dynamodb_client, string_table, value, text):
        _refused(lambda: dynamodb_client.execute_statement(
            Statement=f"INSERT INTO \"{string_table}\" VALUE {{'pk': ?, 'n': ?}}",
            Parameters=[{"S": "a"}, {"N": value}],
        ), text)

    def test_partiql_literal(self, dynamodb_client, string_table, value, text):
        # A minus sign before a zero literal is a different refusal.
        if value.startswith("-"):
            pytest.skip("negative zero literal has its own refusal")
        _refused(lambda: dynamodb_client.execute_statement(
            Statement=f"SELECT * FROM \"{string_table}\" WHERE pk = 'a' AND n = {value}",
        ), text)


OVERFLOW_MESSAGE = (
    "Number overflow. Attempting to store a number with magnitude larger than "
    "supported range"
)


def _zero_scale(digits: int) -> str:
    return "0." + "0" * digits


def test_partiql_literal_zero_overflow_has_the_literal_suffix(dynamodb_client, string_table):
    # The same text as `1E126` gets in a literal (measured on the service,
    # 7 Dec 2026, a table name that does not exist).
    with pytest.raises(ClientError) as ei:
        dynamodb_client.execute_statement(
            Statement=f"SELECT * FROM \"{string_table}\" WHERE pk = 'a' AND n = 0E126",
        )
    err = ei.value.response["Error"]
    assert err["Code"] == "ValidationException"
    assert err["Message"] == OVERFLOW_MESSAGE + " under root"


def test_partiql_update_parameter_zero_overflow_has_no_prefix(dynamodb_client, string_table):
    with pytest.raises(ClientError) as ei:
        dynamodb_client.execute_statement(
            Statement=f"UPDATE \"{string_table}\" SET n = ? WHERE pk = 'a'",
            Parameters=[{"N": "0E126"}],
        )
    err = ei.value.response["Error"]
    assert err["Code"] == "ValidationException"
    assert err["Message"] == OVERFLOW_MESSAGE


@pytest.mark.parametrize("digits", [130, 131, 140])
class TestPartiqlZeroWithManyFractionDigits:
    """PartiQL reads a zero with no exponent as `0` at any scale, where an item
    operation refuses one past 130 fraction digits (#1572 review)."""

    def test_insert_literal(self, dynamodb_client, string_table, digits):
        dynamodb_client.execute_statement(
            Statement=f"INSERT INTO \"{string_table}\" VALUE "
            f"{{'pk': 'a', 'n': {_zero_scale(digits)}}}",
        )
        stored = dynamodb_client.get_item(
            TableName=string_table, Key={"pk": {"S": "a"}}, ConsistentRead=True
        )
        assert stored["Item"]["n"] == {"N": "0"}

    def test_insert_parameter(self, dynamodb_client, string_table, digits):
        dynamodb_client.execute_statement(
            Statement=f"INSERT INTO \"{string_table}\" VALUE {{'pk': ?, 'n': ?}}",
            Parameters=[{"S": "a"}, {"N": _zero_scale(digits)}],
        )
        stored = dynamodb_client.get_item(
            TableName=string_table, Key={"pk": {"S": "a"}}, ConsistentRead=True
        )
        assert stored["Item"]["n"] == {"N": "0"}

    def test_select_literal_and_parameter(self, dynamodb_client, string_table, digits):
        dynamodb_client.put_item(
            TableName=string_table, Item={"pk": {"S": "a"}, "n": {"N": "0"}}
        )
        zero = _zero_scale(digits)
        literal = dynamodb_client.execute_statement(
            Statement=f"SELECT pk FROM \"{string_table}\" WHERE pk = 'a' AND n = {zero}",
        )
        parameter = dynamodb_client.execute_statement(
            Statement=f"SELECT pk FROM \"{string_table}\" WHERE pk = ? AND n = ?",
            Parameters=[{"S": "a"}, {"N": zero}],
        )
        assert literal["Items"] == parameter["Items"] == [{"pk": {"S": "a"}}]

    def test_update_literal_and_parameter(self, dynamodb_client, string_table, digits):
        dynamodb_client.put_item(
            TableName=string_table, Item={"pk": {"S": "a"}, "n": {"N": "1"}}
        )
        zero = _zero_scale(digits)
        dynamodb_client.execute_statement(
            Statement=f"UPDATE \"{string_table}\" SET n = {zero} WHERE pk = 'a'",
        )
        dynamodb_client.execute_statement(
            Statement=f"UPDATE \"{string_table}\" SET m = ? WHERE pk = 'a' AND n = ?",
            Parameters=[{"N": zero}, {"N": zero}],
        )
        stored = dynamodb_client.get_item(
            TableName=string_table, Key={"pk": {"S": "a"}}, ConsistentRead=True
        )
        assert stored["Item"]["n"] == {"N": "0"}
        assert stored["Item"]["m"] == {"N": "0"}

    def test_delete_literal_and_parameter(self, dynamodb_client, string_table, digits):
        zero = _zero_scale(digits)
        for statement, parameters in [
            (f"DELETE FROM \"{string_table}\" WHERE pk = 'a' AND n = {zero}", []),
            (f"DELETE FROM \"{string_table}\" WHERE pk = ? AND n = ?",
             [{"S": "a"}, {"N": zero}]),
        ]:
            dynamodb_client.put_item(
                TableName=string_table, Item={"pk": {"S": "a"}, "n": {"N": "0"}}
            )
            if parameters:
                dynamodb_client.execute_statement(Statement=statement, Parameters=parameters)
            else:
                dynamodb_client.execute_statement(Statement=statement)
            stored = dynamodb_client.get_item(
                TableName=string_table, Key={"pk": {"S": "a"}}, ConsistentRead=True
            )
            assert "Item" not in stored


@pytest.mark.parametrize("members", [["0E126", "0"], ["0", "0E126"]])
def test_number_set_holding_a_refused_zero_and_zero(dynamodb_client, string_table, members):
    # The set is refused as an overflow in either order, not as a set that
    # holds a number twice.
    _refused(lambda: dynamodb_client.put_item(
        TableName=string_table,
        Item={"pk": {"S": "a"}, "n": {"NS": members}},
    ), OVERFLOW)


@pytest.mark.parametrize("value", ACCEPTED)
def test_a_zero_inside_the_range_is_stored_as_zero(dynamodb_client, string_table, value):
    dynamodb_client.put_item(
        TableName=string_table, Item={"pk": {"S": "a"}, "n": {"N": value}}
    )
    stored = dynamodb_client.get_item(
        TableName=string_table, Key={"pk": {"S": "a"}}, ConsistentRead=True
    )
    assert stored["Item"]["n"] == {"N": "0"}


def test_a_refused_zero_writes_nothing(dynamodb_client, string_table):
    _refused(lambda: dynamodb_client.batch_write_item(RequestItems={string_table: [
        {"PutRequest": {"Item": {"pk": {"S": "good"}}}},
        {"PutRequest": {"Item": {"pk": {"S": "bad"}, "n": {"N": "0E126"}}}},
    ]}), OVERFLOW)
    stored = dynamodb_client.get_item(
        TableName=string_table, Key={"pk": {"S": "good"}}, ConsistentRead=True
    )
    assert "Item" not in stored
