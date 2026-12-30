# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""BatchWriteItem rejects a faulty batch before it applies any request.

The BatchWriteItem API reference has DynamoDB reject the whole batch, with a
400, for a request fault (a key that does not match the table's schema,
duplicate keys, an item over 400 KB, a table that does not exist). None of the
batch's requests is applied, wherever the faulty request sits: the checks run
for the whole batch before the first write, so a valid request listed ahead of
the faulty one is not applied either. A put whose global secondary index key
has the wrong type or is an empty string is rejected the same way, although
the reference does not list that fault. When a table's requests hold two
faults, the service reports the first one in list order.

For an index key fault the service is not exact: on about 1 batch in 15 to
30 it applied the valid put anyway, or answered 200 with the faulty put in
UnprocessedItems, and it did so on the first 3 such batches sent to a new
table (us-east-1, 2026-12-24). ExtendDB never applies the valid put, so the
tests check that only against ExtendDB, and the fixtures send their first
index key faults before any test runs.

Each test checks the error code and the message. The messages are the ones
the service answered to these batches (us-east-1, 2026-11-10, two sends
each).

The tests need no contention: a valid request first and a faulty one second
is enough to tell a handler that checks the whole batch from one that checks
each request just before it writes it.
"""

from __future__ import annotations

import uuid

import pytest
from botocore.exceptions import ClientError

from conftest import _is_real_dynamodb, scoped_table

# A table that is never created.
ABSENT_TABLE = f"extenddb-absent-{uuid.uuid4().hex[:12]}"

# The server visits the tables of one batch in an unspecified order, so a
# cross-table batch is sent several times, each time with fresh keys.
ROUNDS = 8

KEY_MISMATCH = "The provided key element does not match the schema"
TABLE_NOT_FOUND = "Requested resource not found"
DUPLICATE_KEYS = "Provided list of item keys contains duplicates"
ITEM_TOO_LARGE = "Item size has exceeded the maximum allowed size"
GSI_KEY_TYPE_MISMATCH = (
    "One or more parameter values were invalid: Type mismatch for Index Key g "
    "Expected: S Actual: N IndexName: by-g"
)
# shortcut: about 1 send in 30 to a warm table still answers 200 on the
# service; retry the test if that ever makes a live run fail.
def _warm_up_index_checks(client, table: str, valid_key: dict, faulty_puts: list) -> None:
    """Send each faulty put after a valid put until a batch is rejected with
    nothing applied, at most 10 times. Against the service only."""
    if not _is_real_dynamodb():
        return
    for faulty in faulty_puts:
        for _ in range(10):
            try:
                client.batch_write_item(
                    RequestItems={table: [{"PutRequest": {"Item": valid_key}}, faulty]}
                )
                rejected = False
            except ClientError:
                rejected = True
            if "Item" in client.get_item(TableName=table, Key=valid_key, ConsistentRead=True):
                client.delete_item(TableName=table, Key=valid_key)
            elif rejected:
                break


def _index_fault_on_the_service(message: str) -> bool:
    """True when the batch went to the service and was rejected for an index
    key fault, the case in which the service may apply the valid put."""
    return _is_real_dynamodb() and "IndexName" in message


GSI_KEY_EMPTY = (
    "One or more parameter values are not valid. A value specified for a "
    "secondary index key is not supported. The AttributeValue for a key "
    "attribute cannot contain an empty string value. IndexName: by-g, IndexKey: g"
)


@pytest.fixture(scope="module")
def table_a(dynamodb_client):
    with scoped_table(dynamodb_client) as name:
        yield name


@pytest.fixture(scope="module")
def table_b(dynamodb_client):
    with scoped_table(dynamodb_client) as name:
        yield name


@pytest.fixture(scope="module")
def table_with_gsi(dynamodb_client):
    """Keyed on pk (S), with a global secondary index by-g keyed on g (S)."""
    with scoped_table(
        dynamodb_client,
        attribute_definitions=[
            {"AttributeName": "pk", "AttributeType": "S"},
            {"AttributeName": "g", "AttributeType": "S"},
        ],
        GlobalSecondaryIndexes=[
            {
                "IndexName": "by-g",
                "KeySchema": [{"AttributeName": "g", "KeyType": "HASH"}],
                "Projection": {"ProjectionType": "ALL"},
            }
        ],
    ) as name:
        _warm_up_index_checks(
            dynamodb_client,
            name,
            {"pk": {"S": "warm-up"}},
            [{"PutRequest": {"Item": {"pk": {"S": "warm-up-f"}, "g": {"N": "1"}}}}],
        )
        yield name


def _put(pk: str, **attributes) -> dict:
    return {"PutRequest": {"Item": {"pk": {"S": pk}, **attributes}}}


def _put_with_wrong_key_type() -> dict:
    """A put whose partition key is a number, against tables keyed by a string."""
    return {"PutRequest": {"Item": {"pk": {"N": "1"}}}}


def _delete(pk: str) -> dict:
    return {"DeleteRequest": {"Key": {"pk": {"S": pk}}}}


def _put_over_the_item_size_limit(pk: str) -> dict:
    """A put of 401 KB, past the item limit of 400 KB (409,600 bytes)."""
    item = {"pk": {"S": pk}, "pad": {"S": "x" * (401 * 1024)}}
    return {"PutRequest": {"Item": item}}


def _delete_with_an_extra_key_attribute(pk: str) -> dict:
    """A delete whose key carries an attribute that is not part of the key."""
    return {"DeleteRequest": {"Key": {"pk": {"S": pk}, "extra": {"S": "x"}}}}


def _put_with_a_number_gsi_key(pk: str) -> dict:
    return _put(pk, g={"N": "1"})


def _put_with_an_empty_gsi_key(pk: str) -> dict:
    return _put(pk, g={"S": ""})


def _put_with_a_number_table_key(_pk: str) -> dict:
    """The put of `_put_with_wrong_key_type`, with the key argument that the
    other faulty puts of a parameter list take. Its partition key is the
    number 1."""
    return _put_with_wrong_key_type()


def _exists(client, table: str, pk: str) -> bool:
    resp = client.get_item(
        TableName=table, Key={"pk": {"S": pk}}, ConsistentRead=True
    )
    return "Item" in resp


def _rejected(client, request_items: dict) -> tuple[str, str]:
    """Send the batch, require a 400 and return its error code and message."""
    with pytest.raises(ClientError) as exc_info:
        client.batch_write_item(RequestItems=request_items)
    assert exc_info.value.response["ResponseMetadata"]["HTTPStatusCode"] == 400
    error = exc_info.value.response["Error"]
    return error["Code"], error["Message"]


def test_valid_put_before_an_invalid_put_is_not_applied(dynamodb_client, table_a):
    pk = f"valid-{uuid.uuid4().hex[:8]}"

    code, message = _rejected(
        dynamodb_client, {table_a: [_put(pk), _put_with_wrong_key_type()]}
    )

    assert code == "ValidationException"
    assert message == KEY_MISMATCH
    assert not _exists(dynamodb_client, table_a, pk)


def test_valid_delete_before_an_invalid_put_is_not_applied(dynamodb_client, table_a):
    pk = f"keep-{uuid.uuid4().hex[:8]}"
    dynamodb_client.put_item(TableName=table_a, Item={"pk": {"S": pk}})

    code, message = _rejected(
        dynamodb_client, {table_a: [_delete(pk), _put_with_wrong_key_type()]}
    )

    assert code == "ValidationException"
    assert message == KEY_MISMATCH
    assert _exists(dynamodb_client, table_a, pk)


def test_valid_put_in_one_table_with_an_invalid_put_in_another_is_not_applied(
    dynamodb_client, table_a, table_b
):
    for _ in range(ROUNDS):
        pk = f"valid-{uuid.uuid4().hex[:8]}"

        code, message = _rejected(
            dynamodb_client,
            {table_a: [_put(pk)], table_b: [_put_with_wrong_key_type()]},
        )

        assert code == "ValidationException"
        assert message == KEY_MISMATCH
        assert not _exists(dynamodb_client, table_a, pk)


def test_valid_put_with_a_put_to_a_missing_table_is_not_applied(
    dynamodb_client, table_a
):
    for _ in range(ROUNDS):
        pk = f"valid-{uuid.uuid4().hex[:8]}"

        code, message = _rejected(
            dynamodb_client, {table_a: [_put(pk)], ABSENT_TABLE: [_put(pk)]}
        )

        assert code == "ResourceNotFoundException"
        assert message == TABLE_NOT_FOUND
        assert not _exists(dynamodb_client, table_a, pk)


def test_valid_put_with_duplicate_keys_in_another_table_is_not_applied(
    dynamodb_client, table_a, table_b
):
    for _ in range(ROUNDS):
        pk = f"valid-{uuid.uuid4().hex[:8]}"
        dup = f"dup-{uuid.uuid4().hex[:8]}"

        code, message = _rejected(
            dynamodb_client,
            {table_a: [_put(pk)], table_b: [_put(dup), _put(dup)]},
        )

        assert code == "ValidationException"
        assert message == DUPLICATE_KEYS
        assert not _exists(dynamodb_client, table_a, pk)


@pytest.mark.parametrize(
    ("faulty_request", "expected_message"),
    [
        (_put_over_the_item_size_limit, ITEM_TOO_LARGE),
        (_delete_with_an_extra_key_attribute, KEY_MISMATCH),
    ],
    ids=["item_over_400_kb", "delete_with_an_extra_key_attribute"],
)
def test_valid_put_before_an_oversized_item_or_a_malformed_delete_is_not_applied(
    dynamodb_client, table_a, faulty_request, expected_message
):
    pk = f"valid-{uuid.uuid4().hex[:8]}"
    faulty_pk = f"faulty-{uuid.uuid4().hex[:8]}"

    code, message = _rejected(
        dynamodb_client, {table_a: [_put(pk), faulty_request(faulty_pk)]}
    )

    assert code == "ValidationException"
    assert message == expected_message
    assert not _exists(dynamodb_client, table_a, pk)


@pytest.mark.parametrize(
    ("faulty_request", "expected_message"),
    [
        (_put_with_a_number_gsi_key, GSI_KEY_TYPE_MISMATCH),
        (_put_with_an_empty_gsi_key, GSI_KEY_EMPTY),
    ],
    ids=["gsi_key_as_a_number", "gsi_key_as_an_empty_string"],
)
def test_valid_put_before_a_faulty_gsi_key_is_not_applied(
    dynamodb_client, table_with_gsi, faulty_request, expected_message
):
    pk = f"valid-{uuid.uuid4().hex[:8]}"
    faulty_pk = f"faulty-{uuid.uuid4().hex[:8]}"

    code, message = _rejected(
        dynamodb_client,
        {table_with_gsi: [_put(pk, g={"S": "ok"}), faulty_request(faulty_pk)]},
    )

    assert code == "ValidationException"
    assert message == expected_message
    assert _index_fault_on_the_service(message) or not _exists(
        dynamodb_client, table_with_gsi, pk
    )


# A valid put, then two faulty puts in one table, in both orders. The service
# answered with the fault of the first faulty put in list order and applied
# nothing.
@pytest.mark.parametrize(
    ("faulty_requests", "expected_message"),
    [
        pytest.param(
            [_put_with_a_number_gsi_key, _put_with_a_number_table_key],
            GSI_KEY_TYPE_MISMATCH,
            id="gsi_key_as_a_number_then_table_key_as_a_number",
        ),
        pytest.param(
            [_put_with_a_number_table_key, _put_with_a_number_gsi_key],
            KEY_MISMATCH,
            id="table_key_as_a_number_then_gsi_key_as_a_number",
        ),
        pytest.param(
            [_put_with_an_empty_gsi_key, _put_with_a_number_table_key],
            GSI_KEY_EMPTY,
            id="empty_gsi_key_then_table_key_as_a_number",
        ),
        pytest.param(
            [_put_with_a_number_table_key, _put_with_an_empty_gsi_key],
            KEY_MISMATCH,
            id="table_key_as_a_number_then_empty_gsi_key",
        ),
    ],
)
def test_two_faulty_puts_report_the_first_in_list_order(
    dynamodb_client, table_with_gsi, faulty_requests, expected_message
):
    pk = f"valid-{uuid.uuid4().hex[:8]}"
    faulty = [build(f"faulty-{uuid.uuid4().hex[:8]}") for build in faulty_requests]

    code, message = _rejected(
        dynamodb_client, {table_with_gsi: [_put(pk, g={"S": "ok"}), *faulty]}
    )

    assert code == "ValidationException"
    assert message == expected_message
    assert _index_fault_on_the_service(message) or not _exists(
        dynamodb_client, table_with_gsi, pk
    )


# --- faults inside one put of a table with a local secondary index -----------

LSI_KEY_TYPE_MISMATCH = (
    "One or more parameter values were invalid: Type mismatch for Index Key lk "
    "Expected: N Actual: S IndexName: lidx"
)
LSI_KEY_EMPTY = (
    "One or more parameter values are not valid. A value specified for a "
    "secondary index key is not supported. The AttributeValue for a key "
    "attribute cannot contain an empty string value. IndexName: lidxs, IndexKey: ls"
)
GSI_KEY_N_TYPE_MISMATCH = (
    "One or more parameter values were invalid: Type mismatch for Index Key gk "
    "Expected: N Actual: S IndexName: gidx"
)


@pytest.fixture(scope="module")
def table_with_gsi_and_lsi(dynamodb_client):
    """Keyed on pk and sk (S), a GSI gidx on gk (N), an LSI lidx on lk (N)
    and an LSI lidxs on ls (S)."""
    with scoped_table(
        dynamodb_client,
        attribute_definitions=[
            {"AttributeName": "pk", "AttributeType": "S"},
            {"AttributeName": "sk", "AttributeType": "S"},
            {"AttributeName": "gk", "AttributeType": "N"},
            {"AttributeName": "lk", "AttributeType": "N"},
            {"AttributeName": "ls", "AttributeType": "S"},
        ],
        key_schema=[
            {"AttributeName": "pk", "KeyType": "HASH"},
            {"AttributeName": "sk", "KeyType": "RANGE"},
        ],
        GlobalSecondaryIndexes=[
            {
                "IndexName": "gidx",
                "KeySchema": [{"AttributeName": "gk", "KeyType": "HASH"}],
                "Projection": {"ProjectionType": "ALL"},
            }
        ],
        LocalSecondaryIndexes=[
            {
                "IndexName": "lidx",
                "KeySchema": [
                    {"AttributeName": "pk", "KeyType": "HASH"},
                    {"AttributeName": "lk", "KeyType": "RANGE"},
                ],
                "Projection": {"ProjectionType": "ALL"},
            },
            {
                "IndexName": "lidxs",
                "KeySchema": [
                    {"AttributeName": "pk", "KeyType": "HASH"},
                    {"AttributeName": "ls", "KeyType": "RANGE"},
                ],
                "Projection": {"ProjectionType": "ALL"},
            },
        ],
    ) as name:
        _warm_up_index_checks(
            dynamodb_client,
            name,
            {"pk": {"S": "warm-up"}, "sk": {"S": "a"}},
            [
                _put_pk_sk({"S": "warm-up-f"}, gk={"S": "g"}),
                _put_pk_sk({"S": "warm-up-f"}, lk={"S": "l"}),
                _put_pk_sk({"S": "warm-up-f"}, ls={"S": ""}),
            ],
        )
        yield name


def _put_pk_sk(pk, sk="a", **attributes) -> dict:
    return {"PutRequest": {"Item": {"pk": pk, "sk": {"S": sk}, **attributes}}}


def _one_put_is_rejected(client, table, faulty) -> tuple[str, str]:
    """Send a valid put and the faulty one, require that the valid one is not
    applied, and return the error code and message."""
    pk = f"valid-{uuid.uuid4().hex[:8]}"
    code, message = _rejected(client, {table: [_put_pk_sk({"S": pk}), faulty]})
    resp = client.get_item(
        TableName=table, Key={"pk": {"S": pk}, "sk": {"S": "a"}}, ConsistentRead=True
    )
    assert _index_fault_on_the_service(message) or "Item" not in resp
    return code, message


# The service answered each of these twice with the same message
# (us-east-1, 2026-12-23 and 2026-12-24). An empty string in the number key
# lk fails the type check first.
@pytest.mark.parametrize(
    ("attributes", "expected_message"),
    [
        pytest.param(
            {"lk": {"S": "l"}}, LSI_KEY_TYPE_MISMATCH, id="lsi_key_as_a_string"
        ),
        pytest.param(
            {"lk": {"S": ""}},
            LSI_KEY_TYPE_MISMATCH,
            id="empty_string_in_a_number_lsi_key",
        ),
        pytest.param(
            {"ls": {"S": ""}}, LSI_KEY_EMPTY, id="empty_string_in_a_string_lsi_key"
        ),
    ],
)
def test_a_faulty_lsi_key_rejects_the_batch(
    dynamodb_client, table_with_gsi_and_lsi, attributes, expected_message
):
    code, message = _one_put_is_rejected(
        dynamodb_client,
        table_with_gsi_and_lsi,
        _put_pk_sk({"S": "faulty"}, **attributes),
    )

    assert code == "ValidationException"
    assert message == expected_message


@pytest.mark.parametrize(
    "attributes",
    [{"gk": {"S": "g"}}, {"lk": {"S": "l"}}],
    ids=["gsi_key_as_a_string", "lsi_key_as_a_string"],
)
def test_a_table_key_fault_comes_ahead_of_an_index_key_fault_in_one_put(
    dynamodb_client, table_with_gsi_and_lsi, attributes
):
    code, message = _one_put_is_rejected(
        dynamodb_client,
        table_with_gsi_and_lsi,
        _put_pk_sk({"N": "1"}, **attributes),
    )

    assert code == "ValidationException"
    assert message == KEY_MISMATCH


@pytest.mark.parametrize(
    "attributes",
    [{"gk": {"S": "g"}}, {"lk": {"S": "l"}}],
    ids=["gsi_key_as_a_string", "lsi_key_as_a_string"],
)
def test_a_put_without_its_partition_key_is_reported_ahead_of_an_index_key_fault(
    dynamodb_client, table_with_gsi_and_lsi, attributes
):
    faulty = {"PutRequest": {"Item": {"sk": {"S": "a"}, **attributes}}}

    code, message = _one_put_is_rejected(dynamodb_client, table_with_gsi_and_lsi, faulty)

    assert code == "ValidationException"
    assert message == KEY_MISMATCH


@pytest.mark.parametrize(
    "attributes",
    [{"gk": {"S": "g"}}, {"lk": {"S": "l"}}],
    ids=["gsi_key_as_a_string", "lsi_key_as_a_string"],
)
def test_an_item_over_the_size_limit_comes_ahead_of_an_index_key_fault_in_one_put(
    dynamodb_client, table_with_gsi_and_lsi, attributes
):
    pad = {"S": "x" * (401 * 1024)}
    code, message = _one_put_is_rejected(
        dynamodb_client,
        table_with_gsi_and_lsi,
        _put_pk_sk({"S": "faulty"}, pad=pad, **attributes),
    )

    assert code == "ValidationException"
    assert message == ITEM_TOO_LARGE


def test_a_table_key_fault_comes_ahead_of_the_item_size_limit_in_one_put(
    dynamodb_client, table_with_gsi_and_lsi
):
    pad = {"S": "x" * (401 * 1024)}
    code, message = _one_put_is_rejected(
        dynamodb_client, table_with_gsi_and_lsi, _put_pk_sk({"N": "1"}, pad=pad)
    )

    assert code == "ValidationException"
    assert message == KEY_MISMATCH


# With a faulty GSI key and a faulty LSI key in one put, the service named
# either index: over 20 sends each it answered "lidx" 8 and 13 times and
# "gidx" 12 and 7 times. The test accepts both and pins the rest.
@pytest.mark.parametrize(
    "attributes",
    [
        pytest.param({"gk": {"S": "g"}, "lk": {"S": "l"}}, id="both_as_a_string"),
        pytest.param(
            {"gk": {"S": ""}, "lk": {"S": "l"}}, id="empty_string_in_a_number_gsi_key"
        ),
    ],
)
def test_two_faulty_index_keys_in_one_put_name_one_of_the_two_indexes(
    dynamodb_client, table_with_gsi_and_lsi, attributes
):
    code, message = _one_put_is_rejected(
        dynamodb_client,
        table_with_gsi_and_lsi,
        _put_pk_sk({"S": "faulty"}, **attributes),
    )

    assert code == "ValidationException"
    assert message in (GSI_KEY_N_TYPE_MISMATCH, LSI_KEY_TYPE_MISMATCH)
