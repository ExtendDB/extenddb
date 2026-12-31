# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""UpdateContinuousBackups reads its body in written order.

The first member of another JSON type, or a second copy of a member the
model names, is answered with SerializationException ahead of the table
name, ARN and specification checks and the table lookup. Each row was
measured on DynamoDB in us-east-1 on 29 Dec 2026, two samples each. No row
names a table that exists.
"""

from __future__ import annotations

import pytest

from raw_signed_request import client_post

SER = "SerializationException"
BAD = '"bad name!"'
FOREIGN = '"arn:aws:dynamodb:us-east-1:111122223333:table/no-such-table"'


def _spec(member: str, value: str, name: str = BAD) -> bytes:
    return (
        '{"TableName":%s,"PointInTimeRecoverySpecification":{"PointInTimeRecoveryEnabled":true,'
        '"%s":%s}}' % (name, member, value)
    ).encode()


ROWS = [
    # A wrong-type period ahead of a bad, short, foreign or non-table name.
    (_spec("RecoveryPeriodInDays", '"7"'), "STRING_VALUE cannot be converted to Integer"),
    (_spec("RecoveryPeriodInDays", "true"), "TRUE_VALUE cannot be converted to Integer"),
    (_spec("RecoveryPeriodInDays", "false"), "FALSE_VALUE cannot be converted to Integer"),
    (_spec("RecoveryPeriodInDays", "[]"), ""),
    (_spec("RecoveryPeriodInDays", "{}"), "Start of structure or map found where not expected"),
    (_spec("RecoveryPeriodInDays", '"7"', '"ab"'), "STRING_VALUE cannot be converted to Integer"),
    (_spec("RecoveryPeriodInDays", '"7"', FOREIGN), "STRING_VALUE cannot be converted to Integer"),
    (_spec("RecoveryPeriodInDays", '"7"', '"arn:aws:s3:::bucket"'), "STRING_VALUE cannot be converted to Integer"),
    # The flag and the specification.
    (b'{"TableName":"bad name!","PointInTimeRecoverySpecification":{"PointInTimeRecoveryEnabled":1}}',
     "NUMBER_VALUE cannot be converted to Boolean"),
    (b'{"TableName":"bad name!","PointInTimeRecoverySpecification":{"PointInTimeRecoveryEnabled":1.5}}',
     "DECIMAL_VALUE cannot be converted to Boolean"),
    (b'{"TableName":"bad name!","PointInTimeRecoverySpecification":{"PointInTimeRecoveryEnabled":"x"}}',
     "Unexpected token received from parser"),
    (b'{"TableName":"bad name!","PointInTimeRecoverySpecification":"x"}', "Unexpected field type"),
    (b'{"TableName":"bad name!","PointInTimeRecoverySpecification":[]}', ""),
    (b'{"TableName":"ab","PointInTimeRecoverySpecification":true}', "Unexpected field type"),
    # TableName texts, and the order of two faults.
    (b'{"TableName":123}', "NUMBER_VALUE cannot be converted to String"),
    (b'{"TableName":-0}', "NUMBER_VALUE cannot be converted to String"),
    (b'{"TableName":1.5}', "DECIMAL_VALUE cannot be converted to String"),
    (b'{"TableName":true}', "TRUE_VALUE cannot be converted to String"),
    (b'{"TableName":{}}', "Start of structure or map found where not expected"),
    (b'{"TableName":[]}', ""),
    (b'{"PointInTimeRecoverySpecification":{"PointInTimeRecoveryEnabled":true,"RecoveryPeriodInDays":"7"},'
     b'"TableName":123}', "STRING_VALUE cannot be converted to Integer"),
    (b'{"TableName":"t1778","PointInTimeRecoverySpecification":{"RecoveryPeriodInDays":"7",'
     b'"PointInTimeRecoveryEnabled":1}}', "STRING_VALUE cannot be converted to Integer"),
    (b'{"TableName":"t1778","PointInTimeRecoverySpecification":{"PointInTimeRecoveryEnabled":1,'
     b'"RecoveryPeriodInDays":"7"}}', "NUMBER_VALUE cannot be converted to Boolean"),
    (b'{"PointInTimeRecoverySpecification":"x"}', "Unexpected field type"),
    # Numbers the request parser rewrites (`01`, `-`, `1.`) are read as numbers.
    (b'{"TableName":01}', "NUMBER_VALUE cannot be converted to String"),
    (b'{"TableName":-}', "NUMBER_VALUE cannot be converted to String"),
    (b'{"TableName":1.}', "DECIMAL_VALUE cannot be converted to String"),
    (b'{"TableName":"bad name!","PointInTimeRecoverySpecification":{"PointInTimeRecoveryEnabled":1.}}',
     "DECIMAL_VALUE cannot be converted to Boolean"),
    (b'{"TableName":"bad name!","PointInTimeRecoverySpecification":{"RecoveryPeriodInDays":07,'
     b'"PointInTimeRecoveryEnabled":1}}', "NUMBER_VALUE cannot be converted to Boolean"),
    (b'{"Foo":01,"TableName":"bad name!","TableName":"x"}', "Duplicate key found in payload"),
    # A repeated member of the model.
    (b'{"TableName":"t1778","TableName":"bad name!","PointInTimeRecoverySpecification":'
     b'{"PointInTimeRecoveryEnabled":true}}', "Duplicate key found in payload"),
    (b'{"TableName":"bad name!","PointInTimeRecoverySpecification":{"PointInTimeRecoveryEnabled":true,'
     b'"PointInTimeRecoveryEnabled":false}}', "Duplicate key found in payload"),
    (b'{"TableName":"t1778","PointInTimeRecoverySpecification":{"PointInTimeRecoveryEnabled":true,'
     b'"RecoveryPeriodInDays":"x","RecoveryPeriodInDays":7}}', "STRING_VALUE cannot be converted to Integer"),
    # A second copy of another JSON type, at both levels (measured on 31 Dec 2026).
    (b'{"TableName":"bad name!","TableName":123}', "Duplicate key found in payload"),
    (b'{"TableName":"bad name!","PointInTimeRecoverySpecification":{"PointInTimeRecoveryEnabled":true,'
     b'"PointInTimeRecoveryEnabled":1}}', "Duplicate key found in payload"),
    (b'{"TableName":"bad name!","PointInTimeRecoverySpecification":{"PointInTimeRecoveryEnabled":true},'
     b'"PointInTimeRecoverySpecification":"x"}', "Duplicate key found in payload"),
    (b'{"TableName":false}', "FALSE_VALUE cannot be converted to String"),
    # A body that does not parse gets no message, even after a member of
    # another JSON type (measured on 31 Dec 2026).
    (b'{"TableName":123,"Foo":tru}', ""),
    (b'{"TableName":123,"PointInTimeRecoverySpecification":{"PointInTimeRecoveryEnabled":true}', ""),
]

NAME_FAULT = (
    "1 validation error detected: Value 'bad name!' at 'tableName' failed to satisfy "
    "constraint: Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+"
)

# Bodies the type check passes on to the name check.
PASSED = [
    _spec("RecoveryPeriodInDays", "7.5"),
    _spec("RecoveryPeriodInDays", "null"),
    _spec("PointInTimeRecoveryEnabled", '"TRUE"').replace(b'"PointInTimeRecoveryEnabled":true,', b""),
    b'{"TableName":"bad name!","Foo":1,"Foo":2}',
    b'{"TableName":"bad name!","PointInTimeRecoverySpecification":{"Bar":1,"Bar":1,'
    b'"PointInTimeRecoveryEnabled":true}}',
]


@pytest.mark.parametrize("body,message", ROWS, ids=[r[0].decode() for r in ROWS])
def test_the_first_member_of_another_type_answers(dynamodb_client_no_validation, body, message):
    status, doc = client_post(dynamodb_client_no_validation, "UpdateContinuousBackups", body)
    assert status == 400, doc
    assert doc.get("__type", "").split("#")[-1] == SER, doc
    assert doc.get("message", doc.get("Message", "")) == message, doc


@pytest.mark.parametrize("body", PASSED, ids=[b.decode() for b in PASSED])
def test_a_body_of_readable_types_reaches_the_name_check(dynamodb_client_no_validation, body):
    status, doc = client_post(dynamodb_client_no_validation, "UpdateContinuousBackups", body)
    assert status == 400, doc
    assert doc.get("__type", "").split("#")[-1] == "ValidationException", doc
    assert doc.get("message", doc.get("Message", "")) == NAME_FAULT, doc
