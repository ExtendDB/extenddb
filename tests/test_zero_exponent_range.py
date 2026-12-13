# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""A zero with an exponent outside the number range is refused (#1526).

DynamoDB range checks a zero on its exponent less its fraction digits, as it
does any other number: `0E126` is a `Number overflow` and `0E-131` a `Number
underflow`. The Scan `FilterExpression` value (`ExpressionAttributeValues`)
checks no number (#562, #618) and is covered only for the rows it returns. The
legacy `ScanFilter` and `QueryFilter` already check numbers, and now refuse an
out-of-range zero as they refuse `1E126`. The checks match the message by its first words, because the
prefix each operation puts ahead of it is covered by
test_number_validation_all_ops.py.

A zero written with 19 or more characters is a different case. BatchWriteItem
(put values, delete keys) and PartiQL (ExecuteStatement, BatchExecuteStatement,
ExecuteTransaction) store it as `0` at any exponent, and every other operation
refuses it as it refuses a shorter one (measured on the service 7 Dec 2026).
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
    with pytest.raises(ClientError) as ei:
        dynamodb_client.put_item(
            TableName=string_table,
            Item={"pk": {"S": "a"}, "n": {"NS": members}},
        )
    err = ei.value.response["Error"]
    assert err["Code"] == "ValidationException"
    # The full text, so that the test fails when the zero is read as `0`
    # again (the duplicates text then). PutItem's item numbers carry no
    # `1 validation error detected: ` prefix on this branch or on main; the
    # review of #1572 reports that the service sends it here.
    assert err["Message"] == OVERFLOW_MESSAGE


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


# ---------------------------------------------------------------------------
# A zero of 19 or more characters, and its 18 character neighbours.
# ---------------------------------------------------------------------------

# Each is 19 characters or more. `0.` and 131 zeros has 131 fraction digits.
LONG_ZEROS = [
    pytest.param("00000000000000E-131", UNDERFLOW, id="19-underflow"),
    pytest.param("0.0000000000000E140", OVERFLOW, id="19-overflow"),
    pytest.param("0.000000000000E-119", UNDERFLOW, id="scale-131"),
    pytest.param("0.0000000000E-12345", UNDERFLOW, id="exponent-12345"),
    pytest.param("0." + "0" * 131, UNDERFLOW, id="131-fraction-digits"),
    pytest.param("0." + "0" * 200, UNDERFLOW, id="200-fraction-digits"),
]
# Each is 18 characters: refused everywhere.
SHORT_ZEROS = [
    pytest.param("0000000000000E-131", UNDERFLOW, id="18-underflow"),
    pytest.param("0.000000000000E140", OVERFLOW, id="18-overflow"),
]


def test_the_zeros_are_the_lengths_the_tests_name():
    assert all(len(p.values[0]) >= 19 for p in LONG_ZEROS)
    assert all(len(p.values[0]) == 18 for p in SHORT_ZEROS)


def _stored(dynamodb_client, table: str, key: dict):
    return dynamodb_client.get_item(TableName=table, Key=key, ConsistentRead=True)


class TestLongZeroIsRefusedByTheItemOperations:
    @pytest.mark.parametrize("value,text", LONG_ZEROS + SHORT_ZEROS)
    def test_put_update_transact_get_and_query(
        self, dynamodb_client, number_table, value, text
    ):
        key = {"pk": {"S": "a"}, "sk": {"N": value}}
        for call in (
            lambda: dynamodb_client.put_item(
                TableName=number_table, Item={**key, "n": {"N": value}}),
            lambda: dynamodb_client.put_item(TableName=number_table, Item=key),
            lambda: dynamodb_client.update_item(
                TableName=number_table, Key={"pk": {"S": "a"}, "sk": {"N": "1"}},
                UpdateExpression="SET n = :v",
                ExpressionAttributeValues={":v": {"N": value}}),
            lambda: dynamodb_client.transact_write_items(TransactItems=[
                {"Put": {"TableName": number_table, "Item": key}}]),
            lambda: dynamodb_client.get_item(TableName=number_table, Key=key),
            lambda: dynamodb_client.query(
                TableName=number_table,
                KeyConditionExpression="pk = :p AND sk = :v",
                ExpressionAttributeValues={":p": {"S": "a"}, ":v": {"N": value}}),
        ):
            _refused(call, text)


class TestPutItemFractionDigits:
    def test_130_fraction_digits_is_zero_and_131_is_refused(
        self, dynamodb_client, string_table
    ):
        dynamodb_client.put_item(
            TableName=string_table,
            Item={"pk": {"S": "a"}, "n": {"N": "0." + "0" * 130}},
        )
        assert _stored(dynamodb_client, string_table, {"pk": {"S": "a"}})["Item"]["n"] == {"N": "0"}
        _refused(lambda: dynamodb_client.put_item(
            TableName=string_table,
            Item={"pk": {"S": "b"}, "n": {"N": "0." + "0" * 131}},
        ), UNDERFLOW)


class TestBatchWriteItemLongZero:
    @pytest.mark.parametrize("value,text", LONG_ZEROS)
    def test_put_value_is_stored_as_zero(
        self, dynamodb_client, string_table, value, text
    ):
        dynamodb_client.batch_write_item(RequestItems={string_table: [
            {"PutRequest": {"Item": {
                "pk": {"S": "a"},
                "n": {"N": value},
                "s": {"NS": [value, "1"]},
                "l": {"L": [{"N": value}]},
                "m": {"M": {"x": {"N": value}}},
            }}},
        ]})
        item = _stored(dynamodb_client, string_table, {"pk": {"S": "a"}})["Item"]
        assert item["n"] == {"N": "0"}
        assert sorted(item["s"]["NS"]) == ["0", "1"]
        assert item["l"] == {"L": [{"N": "0"}]}
        assert item["m"] == {"M": {"x": {"N": "0"}}}

    @pytest.mark.parametrize("value,text", LONG_ZEROS)
    def test_delete_key_is_read_as_zero(
        self, dynamodb_client, number_table, value, text
    ):
        dynamodb_client.put_item(
            TableName=number_table, Item={"pk": {"S": "a"}, "sk": {"N": "0"}}
        )
        dynamodb_client.batch_write_item(RequestItems={number_table: [
            {"DeleteRequest": {"Key": {"pk": {"S": "a"}, "sk": {"N": value}}}},
        ]})
        assert "Item" not in _stored(
            dynamodb_client, number_table, {"pk": {"S": "a"}, "sk": {"N": "0"}}
        )

    @pytest.mark.parametrize("value,text", SHORT_ZEROS)
    def test_a_zero_of_18_characters_is_refused_in_a_put_value(
        self, dynamodb_client, string_table, value, text
    ):
        _refused(lambda: dynamodb_client.batch_write_item(RequestItems={string_table: [
            {"PutRequest": {"Item": {"pk": {"S": "a"}, "n": {"N": value}}}}
        ]}), text)

    @pytest.mark.parametrize("value,text", SHORT_ZEROS)
    def test_a_zero_of_18_characters_is_refused_in_a_delete_key(
        self, dynamodb_client, number_table, value, text
    ):
        _refused(lambda: dynamodb_client.batch_write_item(RequestItems={number_table: [
            {"DeleteRequest": {"Key": {"pk": {"S": "a"}, "sk": {"N": value}}}}
        ]}), text)

    @pytest.mark.parametrize("value", [
        "0E-2147483648", "0.0E-2147483647", "0.0E-2147483648",
    ])
    def test_a_zero_whose_scale_is_over_32_bits_cannot_be_converted(
        self, dynamodb_client, string_table, value
    ):
        with pytest.raises(ClientError) as ei:
            dynamodb_client.batch_write_item(RequestItems={string_table: [
                {"PutRequest": {"Item": {"pk": {"S": "a"}, "n": {"N": value}}}}
            ]})
        err = ei.value.response["Error"]
        assert err["Code"] == "ValidationException"
        assert err["Message"] == (
            f"The parameter cannot be converted to a numeric value: {value}"
        )


def _insert(client, table: str, number: str, as_parameter: bool) -> None:
    if as_parameter:
        client.execute_statement(
            Statement=f"INSERT INTO \"{table}\" VALUE {{'pk': ?, 'n': ?}}",
            Parameters=[{"S": "a"}, {"N": number}],
        )
    else:
        client.execute_statement(
            Statement=f"INSERT INTO \"{table}\" VALUE {{'pk': 'a', 'n': {number}}}",
        )


@pytest.mark.parametrize("as_parameter", [True, False], ids=["parameter", "literal"])
class TestPartiqlLongZero:
    @pytest.mark.parametrize("value,text", LONG_ZEROS)
    def test_a_zero_of_19_characters_is_stored_as_zero(
        self, dynamodb_client, string_table, value, text, as_parameter
    ):
        _insert(dynamodb_client, string_table, value, as_parameter)
        item = _stored(dynamodb_client, string_table, {"pk": {"S": "a"}})["Item"]
        assert item["n"] == {"N": "0"}

    @pytest.mark.parametrize("value,text", SHORT_ZEROS)
    def test_a_zero_of_18_characters_is_refused(
        self, dynamodb_client, string_table, value, text, as_parameter
    ):
        _refused(lambda: _insert(dynamodb_client, string_table, value, as_parameter), text)

    @pytest.mark.parametrize("value,text", LONG_ZEROS)
    def test_select_and_update_accept_a_zero_of_19_characters(
        self, dynamodb_client, string_table, value, text, as_parameter
    ):
        dynamodb_client.put_item(
            TableName=string_table, Item={"pk": {"S": "a"}, "n": {"N": "0"}}
        )
        if as_parameter:
            select = dict(
                Statement=f"SELECT pk FROM \"{string_table}\" WHERE pk = ? AND n = ?",
                Parameters=[{"S": "a"}, {"N": value}],
            )
            update = dict(
                Statement=f"UPDATE \"{string_table}\" SET m = ? WHERE pk = 'a'",
                Parameters=[{"N": value}],
            )
        else:
            select = dict(
                Statement=f"SELECT pk FROM \"{string_table}\" WHERE pk = 'a' AND n = {value}"
            )
            update = dict(
                Statement=f"UPDATE \"{string_table}\" SET m = {value} WHERE pk = 'a'"
            )
        assert dynamodb_client.execute_statement(**select)["Items"] == [{"pk": {"S": "a"}}]
        dynamodb_client.execute_statement(**update)
        assert _stored(dynamodb_client, string_table, {"pk": {"S": "a"}})["Item"]["m"] == {"N": "0"}


class TestPartiqlOtherStatements:
    @pytest.mark.parametrize("value,text", LONG_ZEROS[:2])
    def test_batch_execute_statement_and_execute_transaction_accept_a_long_zero(
        self, dynamodb_client, string_table, value, text
    ):
        dynamodb_client.batch_execute_statement(Statements=[{
            "Statement": f"INSERT INTO \"{string_table}\" VALUE {{'pk': ?, 'n': ?}}",
            "Parameters": [{"S": "a"}, {"N": value}],
        }])
        dynamodb_client.execute_transaction(TransactStatements=[{
            "Statement": f"INSERT INTO \"{string_table}\" VALUE {{'pk': ?, 'n': ?}}",
            "Parameters": [{"S": "b"}, {"N": value}],
        }])
        for pk in ("a", "b"):
            assert _stored(dynamodb_client, string_table, {"pk": {"S": pk}})["Item"]["n"] == {"N": "0"}

    @pytest.mark.parametrize("value", ["0E126", "1E126"])
    def test_batch_execute_statement_refuses_the_value_per_statement(
        self, dynamodb_client, string_table, value
    ):
        resp = dynamodb_client.batch_execute_statement(Statements=[{
            "Statement": f"INSERT INTO \"{string_table}\" VALUE {{'pk': ?, 'n': ?}}",
            "Parameters": [{"S": "a"}, {"N": value}],
        }])
        assert resp["Responses"] == [{"Error": {
            "Code": "ValidationError",
            "Message": OVERFLOW_MESSAGE,
        }}]
        assert "Item" not in _stored(dynamodb_client, string_table, {"pk": {"S": "a"}})


class TestPartiqlScanAndExponents:
    """A zero with an exponent is range checked in a scan filter as `1E126` is."""

    @pytest.mark.parametrize("value", ["0E126", "1E126"])
    def test_scan_parameter_and_literal(self, dynamodb_client, string_table, value):
        dynamodb_client.put_item(
            TableName=string_table, Item={"pk": {"S": "a"}, "n": {"N": "0"}}
        )
        for call, suffix in (
            (lambda: dynamodb_client.execute_statement(
                Statement=f"SELECT * FROM \"{string_table}\" WHERE n = ?",
                Parameters=[{"N": value}]), ""),
            (lambda: dynamodb_client.execute_statement(
                Statement=f"SELECT * FROM \"{string_table}\" WHERE n = {value}"),
             " under root"),
        ):
            with pytest.raises(ClientError) as ei:
                call()
            err = ei.value.response["Error"]
            assert err["Code"] == "ValidationException"
            assert err["Message"] == OVERFLOW_MESSAGE + suffix

    @pytest.mark.parametrize("value", ["0E2147483647", "0E2147483646", "0.0E2147483647"])
    def test_a_zero_exponent_near_the_32_bit_maximum_is_an_underflow(
        self, dynamodb_client, string_table, value
    ):
        for statement, parameters in (
            (f"SELECT * FROM \"{string_table}\" WHERE n = ?", [{"N": value}]),
            (f"SELECT * FROM \"{string_table}\" WHERE pk = ? AND n = ?",
             [{"S": "a"}, {"N": value}]),
        ):
            _refused(lambda: dynamodb_client.execute_statement(
                Statement=statement, Parameters=parameters), UNDERFLOW)

    def test_a_negative_zero_literal_has_its_own_refusal(
        self, dynamodb_client, string_table
    ):
        _refused(lambda: dynamodb_client.execute_statement(
            Statement=f"SELECT * FROM \"{string_table}\" WHERE pk = 'a' AND n = -0E126",
        ), "Negative zero decimal is not supported")


@pytest.mark.parametrize("value", ["0E-99999", "1E-99999", "0E126"])
def test_query_exclusive_start_key_with_a_number_out_of_range_is_refused(
    dynamodb_client, number_table, value
):
    # On PostgreSQL this was a 500: the value cannot be bound as a NUMERIC.
    text = OVERFLOW if value.endswith("126") else UNDERFLOW
    _refused(lambda: dynamodb_client.query(
        TableName=number_table,
        KeyConditionExpression="pk = :p",
        ExpressionAttributeValues={":p": {"S": "a"}},
        ExclusiveStartKey={"pk": {"S": "a"}, "sk": {"N": value}},
    ), text)


START_KEYS = [
    ("0E-99999", UNDERFLOW),
    ("1E-99999", UNDERFLOW),
    ("0E126", OVERFLOW),
    ("1E126", OVERFLOW),
    ("00000000000000E-131", UNDERFLOW),
]


@pytest.fixture()
def number_table_with_index(create_and_cleanup_table) -> str:
    return create_and_cleanup_table(
        AttributeDefinitions=[
            {"AttributeName": "pk", "AttributeType": "S"},
            {"AttributeName": "sk", "AttributeType": "N"},
            {"AttributeName": "g", "AttributeType": "N"},
        ],
        KeySchema=[
            {"AttributeName": "pk", "KeyType": "HASH"},
            {"AttributeName": "sk", "KeyType": "RANGE"},
        ],
        GlobalSecondaryIndexes=[{
            "IndexName": "gidx",
            "KeySchema": [
                {"AttributeName": "pk", "KeyType": "HASH"},
                {"AttributeName": "g", "KeyType": "RANGE"},
            ],
            "Projection": {"ProjectionType": "ALL"},
        }],
    )["TableDescription"]["TableName"]


@pytest.mark.parametrize("value,text", START_KEYS)
class TestStartKeyNumberOutOfRange:
    """A start key number is refused before it reaches the storage layer.

    On PostgreSQL a zero kept as written (`0E-99999`) cannot be bound as a
    NUMERIC and answered a 500 for a Scan, as `1E-99999` already did on main.
    """

    def test_scan(self, dynamodb_client, number_table, value, text):
        _refused(lambda: dynamodb_client.scan(
            TableName=number_table,
            ExclusiveStartKey={"pk": {"S": "a"}, "sk": {"N": value}},
        ), text)

    def test_scan_segment(self, dynamodb_client, number_table, value, text):
        _refused(lambda: dynamodb_client.scan(
            TableName=number_table,
            Segment=0,
            TotalSegments=2,
            ExclusiveStartKey={"pk": {"S": "a"}, "sk": {"N": value}},
        ), text)

    def test_scan_index(self, dynamodb_client, number_table_with_index, value, text):
        _refused(lambda: dynamodb_client.scan(
            TableName=number_table_with_index,
            IndexName="gidx",
            ExclusiveStartKey={
                "pk": {"S": "a"}, "sk": {"N": "1"}, "g": {"N": value},
            },
        ), text)

    def test_query_index(self, dynamodb_client, number_table_with_index, value, text):
        _refused(lambda: dynamodb_client.query(
            TableName=number_table_with_index,
            IndexName="gidx",
            KeyConditionExpression="pk = :p",
            ExpressionAttributeValues={":p": {"S": "a"}},
            ExclusiveStartKey={
                "pk": {"S": "a"}, "sk": {"N": "1"}, "g": {"N": value},
            },
        ), text)


def test_a_scan_start_key_inside_the_range_still_pages(dynamodb_client, number_table):
    for sk in ("0", "1", "2"):
        dynamodb_client.put_item(
            TableName=number_table, Item={"pk": {"S": "a"}, "sk": {"N": sk}}
        )
    page = dynamodb_client.scan(
        TableName=number_table,
        ExclusiveStartKey={"pk": {"S": "a"}, "sk": {"N": "0E125"}},
    )
    assert "Items" in page
    page = dynamodb_client.scan(
        TableName=number_table, Limit=1,
    )
    again = dynamodb_client.scan(
        TableName=number_table, ExclusiveStartKey=page["LastEvaluatedKey"],
    )
    assert page["Count"] + again["Count"] == 3


@pytest.mark.parametrize("members", [
    ["0", "00000000000000E-131"],
    ["00000000000000E-131", "0"],
    ["00000000000000E-131", "0" * 19],
])
def test_batch_write_item_refuses_a_number_set_of_two_zeros(
    dynamodb_client, string_table, members
):
    """BatchWriteItem stores a long zero as `0`, so two zeros are a duplicate."""
    with pytest.raises(ClientError) as ei:
        dynamodb_client.batch_write_item(RequestItems={string_table: [
            {"PutRequest": {"Item": {"pk": {"S": "a"}, "s": {"NS": members}}}},
        ]})
    err = ei.value.response["Error"]
    assert err["Code"] == "ValidationException"
    assert err["Message"] == "Input collection contains duplicates", err["Message"]
    assert "Item" not in _stored(dynamodb_client, string_table, {"pk": {"S": "a"}})


class TestLegacyAndExpressionFilters:
    """`ScanFilter` and `QueryFilter` check numbers; a `FilterExpression` value does not."""

    @pytest.fixture()
    def rows(self, dynamodb_client, number_table):
        for sk, n in (("1", "0"), ("2", "5"), ("3", "7")):
            dynamodb_client.put_item(TableName=number_table, Item={
                "pk": {"S": "a"}, "sk": {"N": sk}, "n": {"N": n},
            })
        return number_table

    @pytest.mark.parametrize("value,text", [
        ("0E126", OVERFLOW), ("0E-131", UNDERFLOW), ("1E126", OVERFLOW),
    ])
    @pytest.mark.parametrize("op", ["EQ", "NE", "LT"])
    def test_scan_filter_and_query_filter_refuse_the_number(
        self, dynamodb_client, rows, value, text, op
    ):
        condition = {"AttributeValueList": [{"N": value}], "ComparisonOperator": op}
        _refused(lambda: dynamodb_client.scan(
            TableName=rows, ScanFilter={"n": condition}), text)
        _refused(lambda: dynamodb_client.query(
            TableName=rows,
            KeyConditions={"pk": {
                "AttributeValueList": [{"S": "a"}], "ComparisonOperator": "EQ"}},
            QueryFilter={"n": condition}), text)

    @pytest.mark.parametrize("value", ["0E126", "0E-131"])
    def test_a_filter_expression_value_is_not_checked(
        self, dynamodb_client, rows, value
    ):
        def count(expression: str) -> int:
            return dynamodb_client.scan(
                TableName=rows,
                FilterExpression=expression,
                ExpressionAttributeValues={":v": {"N": value}},
            )["Count"]

        assert count("n = :v") == 0
        assert count("n <> :v") == 3


LONG_ZERO = "00000000000000E-131"


@pytest.mark.parametrize("members", [["0", LONG_ZERO], [LONG_ZERO, "0"]])
def test_put_item_and_update_item_refuse_a_long_zero_beside_a_zero_as_out_of_range(
    dynamodb_client, string_table, members
):
    """The service answers `Number underflow`, not a duplicate (measured 2026-12-08)."""
    _refused(lambda: dynamodb_client.put_item(
        TableName=string_table, Item={"pk": {"S": "a"}, "s": {"NS": members}}), UNDERFLOW)
    _refused(lambda: dynamodb_client.update_item(
        TableName=string_table, Key={"pk": {"S": "a"}},
        UpdateExpression="SET s = :v",
        ExpressionAttributeValues={":v": {"NS": members}}), UNDERFLOW)
    _refused(lambda: dynamodb_client.transact_write_items(TransactItems=[{"Put": {
        "TableName": string_table,
        "Item": {"pk": {"S": "a"}, "s": {"NS": members}}}}]), UNDERFLOW)


def test_partiql_parameter_set_of_a_long_zero_and_zero_has_the_short_duplicates_text(
    dynamodb_client, string_table
):
    with pytest.raises(ClientError) as ei:
        dynamodb_client.execute_statement(
            Statement=f'INSERT INTO "{string_table}" VALUE {{\'pk\': \'a\', \'s\': ?}}',
            Parameters=[{"NS": ["0", LONG_ZERO]}],
        )
    err = ei.value.response["Error"]
    assert err["Code"] == "ValidationException"
    assert "Input collection contains duplicates" in err["Message"], err["Message"]
    assert "[" not in err["Message"], err["Message"]


def test_partiql_literal_set_of_a_long_zero_and_zero_lists_the_member_as_written(
    dynamodb_client, string_table
):
    with pytest.raises(ClientError) as ei:
        dynamodb_client.execute_statement(
            Statement=(
                f"INSERT INTO \"{string_table}\" VALUE "
                f"{{'pk': 'a', 's': <<0, {LONG_ZERO}>>}}"
            ),
        )
    err = ei.value.response["Error"]
    assert err["Code"] == "ValidationException"
    assert "Input collection [0, 0E-131] contains duplicates! under" in err["Message"], (
        err["Message"]
    )
