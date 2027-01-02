# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""A write whose client leaves before the answer is applied in full.

The client sends a signed BatchWriteItem of 25 items and resets its
connection as soon as the request is sent, without reading the answer. The
service applies a request it has received whether or not the client reads
the answer, so every item is then readable, in the table's GSI as well.
"""

from __future__ import annotations

import fcntl
import json
import socket
import ssl
import struct
import termios
import time
import uuid
from urllib.parse import urlsplit

from botocore.awsrequest import AWSRequest
from botocore.httpsession import get_cert_path

from conftest import wait_for_active

ITEMS = 25
PAD = "x" * 20_000
SETTLE_S = 30.0


def _send_and_reset(client, operation: str, body: dict) -> None:
    """Sign ``body`` with ``client``'s signer, send it to ``client``'s
    endpoint, wait until the server has acknowledged every byte, then reset
    the connection (SO_LINGER 0) without reading a byte of the answer. A
    reset sent while bytes are still queued discards them, and the server
    never receives the request. It verifies the certificate as ``client``
    does: against the client's CA bundle, or not at all for a client made
    with ``verify=False``."""
    url = client.meta.endpoint_url
    req = AWSRequest(
        method="POST",
        url=url,
        data=json.dumps(body),
        headers={
            "Content-Type": "application/x-amz-json-1.0",
            "X-Amz-Target": f"DynamoDB_20120810.{operation}",
        },
    )
    client._request_signer.sign(operation, req)
    prepared = req.prepare()
    parts = urlsplit(url)
    host = parts.hostname
    port = parts.port or (443 if parts.scheme == "https" else 80)
    headers = dict(prepared.headers)
    headers["Host"] = parts.netloc
    headers["Content-Length"] = str(len(prepared.body))
    headers["Connection"] = "close"
    head = f"POST {parts.path or '/'} HTTP/1.1\r\n"
    head += "".join(f"{k}: {v}\r\n" for k, v in headers.items()) + "\r\n"
    body_bytes = prepared.body if isinstance(prepared.body, bytes) else prepared.body.encode()

    raw = socket.create_connection((host, port), timeout=10)
    raw.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0))
    sock = raw
    if parts.scheme == "https":
        verify = client._endpoint.http_session._verify
        context = ssl.create_default_context(cafile=get_cert_path(verify) if verify else None)
        context.minimum_version = ssl.TLSVersion.TLSv1_2
        if not verify:
            context.check_hostname = False
            context.verify_mode = ssl.CERT_NONE
        sock = context.wrap_socket(raw, server_hostname=host)
    sock.sendall(head.encode() + body_bytes)
    deadline = time.monotonic() + 10
    while time.monotonic() < deadline:
        queued = struct.unpack("i", fcntl.ioctl(sock.fileno(), termios.TIOCOUTQ, b"\0" * 4))[0]
        if queued == 0:
            break
        time.sleep(0.005)
    sock.close()


def _stored(client, table, group):
    found = 0
    for i in range(ITEMS):
        resp = client.get_item(
            TableName=table,
            Key={"id": {"S": f"{group}-{i:02d}"}},
            ProjectionExpression="id",
            ConsistentRead=True,
        )
        found += "Item" in resp
    return found


def _in_index(client, table, group):
    count, kwargs = 0, {}
    while True:
        resp = client.query(
            TableName=table,
            IndexName="gix",
            KeyConditionExpression="g = :g",
            ExpressionAttributeValues={":g": {"S": group}},
            Select="COUNT",
            **kwargs,
        )
        count += resp["Count"]
        if "LastEvaluatedKey" not in resp:
            return count
        kwargs["ExclusiveStartKey"] = resp["LastEvaluatedKey"]


def test_a_batch_whose_client_leaves_is_applied_in_full(
    dynamodb_client, create_and_cleanup_table, unique_table_name
):
    create_and_cleanup_table(
        AttributeDefinitions=[
            {"AttributeName": "id", "AttributeType": "S"},
            {"AttributeName": "g", "AttributeType": "S"},
        ],
        KeySchema=[{"AttributeName": "id", "KeyType": "HASH"}],
        GlobalSecondaryIndexes=[
            {
                "IndexName": "gix",
                "KeySchema": [{"AttributeName": "g", "KeyType": "HASH"}],
                "Projection": {"ProjectionType": "KEYS_ONLY"},
            }
        ],
        BillingMode="PAY_PER_REQUEST",
    )
    wait_for_active(dynamodb_client, unique_table_name)
    group = uuid.uuid4().hex[:8]
    requests = [
        {
            "PutRequest": {
                "Item": {
                    "id": {"S": f"{group}-{i:02d}"},
                    "g": {"S": group},
                    "p": {"S": PAD},
                }
            }
        }
        for i in range(ITEMS)
    ]

    _send_and_reset(
        dynamodb_client, "BatchWriteItem", {"RequestItems": {unique_table_name: requests}}
    )

    deadline = time.monotonic() + SETTLE_S
    while True:
        stored = _stored(dynamodb_client, unique_table_name, group)
        indexed = _in_index(dynamodb_client, unique_table_name, group)
        if (stored, indexed) == (ITEMS, ITEMS) or time.monotonic() > deadline:
            break
        time.sleep(0.5)
    assert (stored, indexed) == (ITEMS, ITEMS)
