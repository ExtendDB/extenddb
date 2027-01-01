# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""Shared fixtures for extenddb dual-target tests.

Tests run against both real DynamoDB and extenddb with identical assertions.
The target is controlled by the EXTENDDB_TEST_ENDPOINT environment variable:
  - Unset or empty: tests run against real DynamoDB (requires AWS credentials)
  - Set to a URL: tests run against extenddb at that URL

REQ-TEST-002, REQ-TEST-003
"""

from __future__ import annotations

import functools
import os
import ssl
import sys
import time
import traceback
import uuid

import boto3
import pytest
import urllib3
from botocore.config import Config
from botocore.exceptions import BotoCoreError, ClientError, SSLError

# tests/python imports its helpers from helpers.py and cannot import this
# conftest, so this suite imports the one copy of the helper from there.
from python.helpers import forge_shard_iterator  # noqa: F401

# D4: Suppress InsecureRequestWarning for self-signed TLS certs from ``extenddb init``.
urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)
# The message of every refused point-in-time recovery request, because
# point-in-time recovery is not in this release: a restore is refused before
# authorization, and an enable once its table is found.
PITR_REFUSAL = "Point-in-time recovery is not supported by this storage backend"
RESTORE_REFUSED = ("PointInTimeRecoveryUnavailableException", PITR_REFUSAL)
ENABLE_REFUSED = ("ContinuousBackupsUnavailableException", PITR_REFUSAL)


@pytest.fixture(scope="session")
def endpoint_url() -> str | None:
    """Return the endpoint URL if targeting extenddb, None for real DynamoDB."""
    url = os.environ.get("EXTENDDB_TEST_ENDPOINT", "").strip()
    return url if url else None
@pytest.fixture(scope="session")
def dynamodb_client(endpoint_url: str | None):
    """Create a boto3 DynamoDB client targeting either extenddb or real DynamoDB.

    When targeting extenddb over HTTPS with a self-signed certificate, SSL
    verification is disabled (the default ``extenddb init`` cert is self-signed).
    """
    kwargs: dict = {
        "service_name": "dynamodb",
        "region_name": os.environ.get("AWS_DEFAULT_REGION", "us-east-1"),
    }
    if endpoint_url:
        kwargs["endpoint_url"] = endpoint_url
        # D4: Self-signed certs from `extenddb init` — disable SSL verification.
        if endpoint_url.startswith("https://"):
            kwargs["verify"] = False
    return boto3.client(**kwargs)
@pytest.fixture(scope="session")
def dynamodb_client_no_validation(endpoint_url: str | None):
    """DynamoDB client with parameter validation disabled.

    Use this when testing that the *service* rejects invalid parameters,
    bypassing botocore's client-side validation.
    """
    kwargs: dict = {
        "service_name": "dynamodb",
        "region_name": os.environ.get("AWS_DEFAULT_REGION", "us-east-1"),
        "config": Config(parameter_validation=False),
    }
    if endpoint_url:
        kwargs["endpoint_url"] = endpoint_url
        if endpoint_url.startswith("https://"):
            kwargs["verify"] = False
    return boto3.client(**kwargs)
@pytest.fixture()
def unique_table_name() -> str:
    """Generate a unique table name for test isolation."""
    return f"extenddb-test-{uuid.uuid4().hex[:12]}"
def _is_real_dynamodb() -> bool:
    """Return True when tests target real DynamoDB (no EXTENDDB_TEST_ENDPOINT)."""
    return not os.environ.get("EXTENDDB_TEST_ENDPOINT", "").strip()


def config_value(section: str, key: str) -> str | None:
    """`key` of the `[section]` table in the server's config file
    (`EXTENDDB_CONFIG`, else `extenddb.toml`), unquoted, or None when the file
    or the key is missing. Reads plain `key = "value"` lines only, which is
    what `extenddb init` writes."""
    path = os.environ.get("EXTENDDB_CONFIG", "").strip() or "extenddb.toml"
    try:
        with open(path, encoding="utf-8") as f:
            text = f.read()
    except OSError:
        return None
    current = None
    for line in text.splitlines():
        line = line.split("#", 1)[0].strip()
        if line.startswith("["):
            current = line.strip("[]").strip()
        elif current == section and "=" in line and line.split("=", 1)[0].strip() == key:
            return line.split("=", 1)[1].strip().strip('"').strip("'")
    return None


def configured_backend() -> str | None:
    """The backend of the server under test: `EXTENDDB_TEST_BACKEND` (exported
    by devtools/run-tests), else the `[storage] backend` of its config file,
    else None (real DynamoDB, or a server started elsewhere)."""
    explicit = os.environ.get("EXTENDDB_TEST_BACKEND", "").strip()
    return explicit or config_value("storage", "backend")


def _poll_interval() -> float:
    """Return polling interval: 200ms for real DynamoDB, 20ms for ExtendDB."""
    return 0.2 if _is_real_dynamodb() else 0.02


def wait_for_active(client, table_name: str, timeout: float = 120.0, *, indexes: bool = False) -> None:
    """Poll DescribeTable until status is ACTIVE, and with `indexes` until
    each global secondary index and vector index is ACTIVE too.

    Shared helper — import from conftest instead of duplicating per-module.
    """
    interval = _poll_interval()
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        table = client.describe_table(TableName=table_name)["Table"]
        if table["TableStatus"] == "ACTIVE" and (
            not indexes
            or all(
                i["IndexStatus"] == "ACTIVE"
                for i in table.get("GlobalSecondaryIndexes", []) + table.get("VectorIndexes", [])
            )
        ):
            return
        time.sleep(interval)
    raise TimeoutError(f"Table {table_name} did not become ACTIVE within {timeout}s")


REPEATED_NAME = "The KeySchema contains multiple key attributes with the same name"


def refused(call) -> str:
    """Run ``call``, which must be refused with HTTP 400 and a
    ValidationException; return the message."""
    with pytest.raises(ClientError) as ei:
        call()
    answer = ei.value.response
    status = answer["ResponseMetadata"]["HTTPStatusCode"]
    assert (status, answer["Error"]["Code"]) == (400, "ValidationException"), answer["Error"]
    return answer["Error"]["Message"]


def refused_create(client, table_name: str, **kwargs) -> str:
    """CreateTable that must be refused with a ValidationException; returns
    the message.

    A table created by mistake is deleted afterwards, so a regression does not
    leave it behind (the test then fails on the missing error). A table is
    CREATING right after CreateTable and DeleteTable refuses a CREATING table,
    so this waits for ACTIVE first. A table that is not ACTIVE within 120 s
    stays: the wait gives up and the test still fails on the missing error.
    """
    try:
        return refused(lambda: client.create_table(TableName=table_name, **kwargs))
    finally:
        try:
            wait_for_active(client, table_name)
            client.delete_table(TableName=table_name)
        except (ClientError, TimeoutError):
            pass


def wait_for_gsi_items(paginate, expected: int, timeout: float = 15.0):
    """Poll a paginated GSI query/scan until it yields at least ``expected`` items.

    GSIs are eventually consistent: an item written to the base table is not
    guaranteed to be visible through a secondary index immediately — ExtendDB
    applies the configured ``index_propagation_delay_ms`` (like real DynamoDB), so
    a read-back through a GSI right after the write can legitimately be short.
    Tests that write then page a GSI must poll rather than read once.

    ``paginate`` is a zero-arg callable that runs the *entire* pagination and
    returns the collected list; it is retried until it returns at least
    ``expected`` items or the timeout elapses. The last collected list is
    returned so the caller's ordering/dedup assertions run on the converged
    result.
    """
    interval = _poll_interval()
    deadline = time.monotonic() + timeout
    items = paginate()
    while len(items) < expected and time.monotonic() < deadline:
        time.sleep(interval)
        items = paginate()
    return items


def _paginate(client, operation: str, max_pages: int = 100, **kwargs) -> list[dict]:
    """Run a Scan or Query to exhaustion, returning the list of raw pages.

    Bounded so a LastEvaluatedKey that fails to advance surfaces as a short
    result instead of spinning forever.
    """
    pages: list[dict] = []
    call = getattr(client, operation)
    request = dict(kwargs)
    for _ in range(max_pages):
        resp = call(**request)
        pages.append(resp)
        if "LastEvaluatedKey" not in resp:
            break
        request["ExclusiveStartKey"] = resp["LastEvaluatedKey"]
    return pages

@pytest.fixture()
def create_and_cleanup_table(dynamodb_client, unique_table_name):
    """Create a table and ensure it's deleted after the test (REQ-TEST-005)."""
    created_tables: list[str] = []

    def _create(table_name: str | None = None, **kwargs) -> dict:
        name = table_name or unique_table_name
        defaults = {
            "TableName": name,
            "AttributeDefinitions": [
                {"AttributeName": "pk", "AttributeType": "S"},
            ],
            "KeySchema": [
                {"AttributeName": "pk", "KeyType": "HASH"},
            ],
            "BillingMode": "PAY_PER_REQUEST",
        }
        defaults.update(kwargs)
        result = dynamodb_client.create_table(**defaults)
        created_tables.append(name)
        # D-2: Always wait for ACTIVE — matches real DynamoDB behavior.
        wait_for_active(dynamodb_client, name)
        return result

    yield _create

    # Cleanup: delete all tables created during the test, then wait for
    # deletion to complete so teardown doesn't race with the next test.
    def delete_and_wait(name: str) -> None:
        try:
            dynamodb_client.delete_table(TableName=name)
        except dynamodb_client.exceptions.ResourceNotFoundException:
            return
        except dynamodb_client.exceptions.ResourceInUseException as e:
            # Table may be UPDATING (e.g., billing mode switch), or have a
            # global secondary index or vector index that is still being
            # created, which DeleteTable refuses.
            # Wait for all of them to be ACTIVE then retry the delete. A table
            # the test already deleted is refused too while DELETING; then
            # only wait for it to go.
            # DynamoDB took about 1000 s to build a GSI that UpdateTable added
            # to an empty on-demand table (measured in us-east-1 on
            # 2026-12-15), so against it the wait is 1800 s, the bound of
            # search_vectors_wire.wait_active.
            if "Table is being deleted" not in str(e):
                timeout = 1800.0 if _is_real_dynamodb() else 120.0
                wait_for_active(dynamodb_client, name, timeout, indexes=True)
                try:
                    dynamodb_client.delete_table(TableName=name)
                except dynamodb_client.exceptions.ResourceNotFoundException:
                    return
        # Wait for the table to be fully removed.
        wait_for_deleted(dynamodb_client, name)

    # A wait that times out does not end the loop: its TimeoutError is
    # raised after the loop has tried every table.
    timeouts: list[str] = []
    for name in created_tables:
        try:
            delete_and_wait(name)
        except TimeoutError as e:
            timeouts.append(str(e))
    if timeouts:
        raise TimeoutError("; ".join(timeouts))
def wait_for_deleted(client, table_name: str, timeout: float = 300.0) -> None:
    """Poll DescribeTable until the table no longer exists."""
    interval = _poll_interval()
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            client.describe_table(TableName=table_name)
        except client.exceptions.ResourceNotFoundException:
            return
        time.sleep(interval)
    raise TimeoutError(f"Table {table_name} was not deleted within {timeout}s")


from contextlib import contextmanager
from typing import Generator


@contextmanager
def scoped_table(
    client,
    attribute_definitions: list[dict] | None = None,
    key_schema: list[dict] | None = None,
    **extra_kwargs,
) -> Generator[str, None, None]:
    """Create a uniquely-named table, yield its name, delete on exit.

    Use this in class/module-scoped fixtures to avoid repeating
    create/wait/delete boilerplate:

        @pytest.fixture(scope="class")
        def my_table(dynamodb_client):
            with scoped_table(dynamodb_client) as name:
                yield name

    A `TableName` in `extra_kwargs` replaces the generated name.
    """
    name = extra_kwargs.pop("TableName", f"extenddb-test-{uuid.uuid4().hex[:12]}")
    create_kwargs: dict = {
        "TableName": name,
        "AttributeDefinitions": attribute_definitions or [
            {"AttributeName": "pk", "AttributeType": "S"},
        ],
        "KeySchema": key_schema or [
            {"AttributeName": "pk", "KeyType": "HASH"},
        ],
        "BillingMode": "PAY_PER_REQUEST",
    }
    create_kwargs.update(extra_kwargs)
    client.create_table(**create_kwargs)
    wait_for_active(client, name)
    try:
        yield name
    finally:
        try:
            client.delete_table(TableName=name)
        except client.exceptions.ResourceNotFoundException:
            pass  # Already deleted by the test itself.


def _in_tls_handshake(error: BaseException) -> bool:
    """Whether the `ssl.SSLError` that `error` wraps was raised in a TLS
    handshake. Follows the wrapping botocore and urllib3 record on the error
    (`BotoCoreError.kwargs["error"]`, `HTTPError.args[0]`), not `__context__`.
    botocore stores an error and raises it again later. When that happens inside
    the caller's `except` block, Python sets `__context__` to the error the
    block handles, so a post-send failure raised next to a handshake failure
    would look like one."""
    e: BaseException | None = error
    for _ in range(4):
        if isinstance(e, ssl.SSLError):
            return any(f.name == "do_handshake" for f in traceback.extract_tb(e.__traceback__))
        if isinstance(e, BotoCoreError):
            e = e.kwargs.get("error")
        elif isinstance(e, urllib3.exceptions.HTTPError) and e.args:
            e = e.args[0]
        else:
            return False
    return False


def call_with_handshake_retry(fn, *args, attempts: int = 4, **kwargs):
    """Call `fn(*args, **kwargs)`, retrying an `SSLError` raised in the TLS
    handshake of a new connection, before the request was sent. Every other
    error, a `ClientError` or a connection the server closed after the
    request was sent included, is raised at once, so a test still sees every
    answer and every dropped request. Each retried error is printed, so the
    failures stay in the job log. The last error is raised once the attempts
    run out.

    A retried request was never sent, so the retry is safe for a client that
    does not retry by itself (total_max_attempts=1), even for a
    TransactWriteItems that gets a new ClientRequestToken. With a client that
    retries, an earlier attempt can send the request before a later handshake
    fails.
    """
    if attempts < 1:
        raise ValueError("attempts must be at least 1")
    for attempt in range(attempts):
        try:
            return fn(*args, **kwargs)
        except SSLError as e:
            if not _in_tls_handshake(e) or attempt == attempts - 1:
                raise
            sys.stdout.write(f"retrying after a TLS handshake failure: {e!r}\n")
            time.sleep(0.05 * (attempt + 1))


class HandshakeRetryClient:
    """Wraps a boto3 client so that each operation goes through
    `call_with_handshake_retry`.

    The client must be built with `retries={"total_max_attempts": 1, ...}`.
    On a client that retries by itself, an earlier attempt can send the request
    before a later handshake fails, and the retry here would send it again, so
    the constructor refuses such a client.

    Only an `SSLError` raised in a TLS handshake is retried. That includes an
    EOF that ends the handshake (`UNEXPECTED_EOF_WHILE_READING`), because no
    request bytes were sent. Every other error, and every error after the
    request was sent, is raised at once. Attributes that are not callable (`exceptions`,
    `meta`) pass through unchanged. `get_paginator` and `get_waiter` are
    wrapped like an operation, but the paginator or waiter they return calls
    the bare client, so its requests are not retried."""

    def __init__(self, client, attempts: int = 4):
        retries = client.meta.config.retries or {}
        if retries.get("total_max_attempts") != 1:
            raise ValueError(
                "HandshakeRetryClient needs a client built with "
                f'retries={{"total_max_attempts": 1}}, got {retries!r}'
            )
        self._client = client
        self._attempts = attempts

    def __getattr__(self, name):
        # Called only for names not found on the wrapper. Without this check a
        # copy or a pickle, which reads attributes before __init__ ran, would
        # recurse on self._client.
        if name == "_client" or (name.startswith("__") and name.endswith("__")):
            raise AttributeError(name)
        attr = getattr(self._client, name)
        if not callable(attr):
            return attr
        return functools.partial(call_with_handshake_retry, attr, attempts=self._attempts)


# Shared CLI/lifecycle fixture (used by lifecycle + GSI-queue integration tests).
from lifecycle_helpers import cli_env  # noqa: F401
