# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""`EXTENDDB_DEV_IGNORE_CLOCK_SKEW` lets a dev-mode server accept stale dates.

Test suites that freeze or travel time sign requests with an `X-Amz-Date`
outside the 15 minute window (#359). With the variable set, a dev-mode server
skips that check and still verifies the signature.

These require a dev-mode server, so they are gated on EXTENDDB_TEST_DEV_MODE.
Set EXTENDDB_TEST_DEV_IGNORE_CLOCK_SKEW=1 when that server was started with
EXTENDDB_DEV_IGNORE_CLOCK_SKEW=1; unset, the check is asserted to be on.
"""

from __future__ import annotations

import os

import pytest

from test_sigv4_scope_date import _send

pytestmark = pytest.mark.skipif(
    os.environ.get("EXTENDDB_TEST_DEV_MODE", "").strip() != "1",
    reason="requires a dev-mode server (set EXTENDDB_TEST_DEV_MODE=1)",
)

SKEW_IGNORED = os.environ.get("EXTENDDB_TEST_DEV_IGNORE_CLOCK_SKEW", "").strip() == "1"

# The seeded zero-config dev credential.
EXAMPLE_KEY = "AKIAIOSFODNN7EXAMPLE"
EXAMPLE_SECRET = "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY"
STALE = "20210101T000000Z"


@pytest.mark.skipif(SKEW_IGNORED, reason="the server was started with the check off")
def test_a_request_dated_years_ago_is_refused_by_default(endpoint_url):
    status, _, message, _ = _send(endpoint_url, EXAMPLE_KEY, EXAMPLE_SECRET, amzdate=STALE)
    assert status == 400
    assert message.startswith("Signature expired"), message


@pytest.mark.skipif(
    not SKEW_IGNORED,
    reason="requires a server started with EXTENDDB_DEV_IGNORE_CLOCK_SKEW=1 "
    "(set EXTENDDB_TEST_DEV_IGNORE_CLOCK_SKEW=1)",
)
def test_a_request_dated_years_ago_is_served(endpoint_url):
    status, error_type, message, _ = _send(
        endpoint_url, EXAMPLE_KEY, EXAMPLE_SECRET, amzdate=STALE
    )
    assert status == 200, (error_type, message)
