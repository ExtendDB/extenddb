# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""`conftest.create_backup_unsupported` accepts a refused CreateBackup only when
the server under test runs the Bigtable backend, the one backend without
CreateBackup. On every other backend the same answer is a regression, and the
fixtures that call it re-raise. These tests need no ExtendDB server.
"""

from __future__ import annotations

import pytest
from botocore.exceptions import ClientError

from conftest import create_backup_unsupported

REFUSAL = "CreateBackup is not supported by this storage backend"


def _client_error(code: str, message: str) -> ClientError:
    return ClientError({"Error": {"Code": code, "Message": message}}, "CreateBackup")


def test_the_refusal_is_accepted_on_bigtable(monkeypatch):
    monkeypatch.setenv("EXTENDDB_TEST_BACKEND", "bigtable")
    assert create_backup_unsupported(_client_error("ValidationException", REFUSAL))


@pytest.mark.parametrize("backend", ["postgres", "sqlite", "mongodb", "cassandra"])
def test_the_refusal_is_a_failure_on_every_other_backend(monkeypatch, backend):
    monkeypatch.setenv("EXTENDDB_TEST_BACKEND", backend)
    assert not create_backup_unsupported(_client_error("ValidationException", REFUSAL))


@pytest.mark.parametrize(
    ("code", "message"),
    [
        ("ValidationException", "1 validation error detected"),
        ("ResourceInUseException", REFUSAL),
        ("LimitExceededException", "Too many backups"),
    ],
)
def test_another_error_is_a_failure_on_bigtable(monkeypatch, code, message):
    monkeypatch.setenv("EXTENDDB_TEST_BACKEND", "bigtable")
    assert not create_backup_unsupported(_client_error(code, message))
