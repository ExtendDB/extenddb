# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""CreateBackup with a TableName or BackupName of another JSON type.

DynamoDB reads both members as strings before any other check: the first one
in body order that is neither a string nor null gets SerializationException
with the text of its JSON type, ahead of a missing member, a name outside its
pattern or bounds and a table ARN of another account or region. Measured in
us-east-1 on 25 Dec 2026, each request twice, on a table that does not exist.
"""

from test_vector_index_query_scan import _signed_post

MISSING = "oracle-1553-missing"
NUMBER = "NUMBER_VALUE cannot be converted to String"
DECIMAL = "DECIMAL_VALUE cannot be converted to String"
STRUCTURE = "Start of structure or map found where not expected"


def _answer(body):
    resp = _signed_post("CreateBackup", body)
    payload = resp.json()
    return (
        resp.status_code,
        payload["__type"].split("#")[-1],
        payload.get("Message", payload.get("message")),
    )


def test_a_member_of_another_json_type_gets_the_text_of_its_type():
    values = [
        (5, NUMBER),
        (5.5, DECIMAL),
        (5.0, DECIMAL),
        (True, "TRUE_VALUE cannot be converted to String"),
        (False, "FALSE_VALUE cannot be converted to String"),
        ({}, STRUCTURE),
        ({"S": "x"}, STRUCTURE),
        ([], None),
        (["x"], None),
    ]
    for value, text in values:
        for body in (
            {"TableName": value, "BackupName": "bk1553"},
            {"TableName": MISSING, "BackupName": value},
        ):
            assert _answer(body) == (400, "SerializationException", text), body


def test_the_type_fault_comes_before_every_other_check():
    other_account = "arn:aws:dynamodb:us-east-1:111111111111:table/abc"
    rows = [
        ({"TableName": 5, "BackupName": True}, NUMBER),
        ({"BackupName": True, "TableName": 5}, "TRUE_VALUE cannot be converted to String"),
        ({"TableName": {}, "BackupName": 5}, STRUCTURE),
        ({"TableName": 5, "BackupName": "a!"}, NUMBER),
        ({"TableName": "a!", "BackupName": 5}, NUMBER),
        ({"BackupName": 5}, NUMBER),
        ({"TableName": 5}, NUMBER),
        ({"TableName": "ab", "BackupName": 5}, NUMBER),
        ({"TableName": "", "BackupName": 5}, NUMBER),
        ({"TableName": other_account, "BackupName": 5}, NUMBER),
    ]
    for body, text in rows:
        assert _answer(body) == (400, "SerializationException", text), body


def test_a_null_backup_name_is_read_as_absent():
    text = (
        "1 validation error detected: Value null at 'backupName' failed to "
        "satisfy constraint: Member must not be null"
    )
    body = {"TableName": MISSING, "BackupName": None}
    assert _answer(body) == (400, "ValidationException", text)
