# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""Length bounds of tag operation members on a stream ARN.

Every tag operation first refuses a ResourceArn over 1600 UTF-8 bytes, on any
resource kind and account. On a stream ARN the service then checks the request
against the model's length bounds (an ARN of at most 1283 code points, a key of
1 to 128, a value of 0 to 256; ListTagsOfResource checks the ARN) and reports
every failed bound in the ``N validation errors detected`` form, up to ten. It
does so after the account
check and before the stream checks (``Invalid StreamArn``, the region, the
table and the label), the tag grammar, the ``aws:`` prefix, a repeated key and
the tag count. On a table ARN it applies no such check, and an over-long key
or value gets the grammar's sentence. Every expected response in this file was
measured against DynamoDB in us-east-1 on 2026-12-09, 2026-12-10 or 2026-12-14, twice,
as an administrator; ``test_tag_stream_lengths_authz.py`` holds the order against
the IAM decision. ``test_a_nul_label_never_reaches_storage`` pins only the
error class, which is the service's: its message depends on which ExtendDB
check refuses the request first.

The requests go through ``dynamodb_client_no_validation`` because botocore
enforces the same bounds on the client.

REQ-TEST-001
"""

from __future__ import annotations

import uuid

import pytest
from botocore.exceptions import ClientError

from conftest import scoped_table, wait_for_active, wait_for_deleted

K129 = "k" * 129
V257 = "v" * 257
STREAM_SPEC = {"StreamEnabled": True, "StreamViewType": "KEYS_ONLY"}
AT_MOST_128 = "Member must have length less than or equal to 128"
AT_MOST_256 = "Member must have length less than or equal to 256"
AT_LEAST_1 = "Member must have length greater than or equal to 1"
TAG_KEYS_BOUNDS = f"Member must satisfy constraint: [{AT_MOST_128}, {AT_LEAST_1}]"


def part(value: str, location: str, constraint: str) -> str:
    return f"Value '{value}' at '{location}' failed to satisfy constraint: {constraint}"


def key_part(key: str, n: int) -> str:
    return part(key, f"tags.{n}.member.key", AT_MOST_128 if key else AT_LEAST_1)


def value_part(value: str, n: int) -> str:
    return part(value, f"tags.{n}.member.value", AT_MOST_256)


def keys_part(keys: list[str]) -> str:
    return part(f"[{', '.join(keys)}]", "tagKeys", TAG_KEYS_BOUNDS)


def arn_part(arn: str) -> str:
    return part(arn, "resourceArn", "Member must have length less than or equal to 1283")


def refusal(*parts: str) -> str:
    if len(parts) == 1:
        return f"1 validation error detected: {parts[0]}"
    return f"{len(parts)} validation errors detected: {'; '.join(parts)}"


def error_of(call) -> tuple[str, str]:
    with pytest.raises(ClientError) as exc:
        call()
    err = exc.value.response["Error"]
    return err["Code"], err["Message"]


def with_field(arn: str, index: int, value: str) -> str:
    fields = arn.split(":", 5)
    fields[index] = value
    return ":".join(fields)


@pytest.fixture(scope="module")
def streams(dynamodb_client):
    """A live table's stream and a deleted table's stream."""
    with scoped_table(dynamodb_client, StreamSpecification=STREAM_SPEC) as name:
        table = dynamodb_client.describe_table(TableName=name)["Table"]
        gone = f"extenddb-test-{uuid.uuid4().hex[:12]}"
        dynamodb_client.create_table(
            TableName=gone,
            AttributeDefinitions=[{"AttributeName": "pk", "AttributeType": "S"}],
            KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}],
            BillingMode="PAY_PER_REQUEST",
            StreamSpecification=STREAM_SPEC,
        )
        wait_for_active(dynamodb_client, gone)
        gone_stream = dynamodb_client.describe_table(TableName=gone)["Table"]["LatestStreamArn"]
        dynamodb_client.delete_table(TableName=gone)
        wait_for_deleted(dynamodb_client, gone)
        yield {
            "name": name,
            "table": table["TableArn"],
            "stream": table["LatestStreamArn"],
            "gone_stream": gone_stream,
        }


def stream_shapes(s) -> dict[str, str]:
    stream = s["stream"]
    label = stream.split("/stream/")[1]
    region = stream.split(":")[3]
    absent = s["table"].replace(s["name"], f"absent-{uuid.uuid4().hex[:8]}")
    return {
        "live-table": stream,
        "deleted-table": s["gone_stream"],
        "absent-table": f"{absent}/stream/{label}",
        "other-label": f"{s['table']}/stream/2026-01-01T00:00:00.000",
        "other-region": with_field(stream, 3, "eu-west-1" if region != "eu-west-1" else "us-west-2"),
        "aws-cn": with_field(stream, 1, "aws-cn"),
        "s3": with_field(stream, 2, "s3"),
        "bad-table-segment": stream.replace(s["name"], "bad!name"),
        "nul-in-label": stream + "\u0000",
    }


SHAPES = [
    "live-table",
    "deleted-table",
    "absent-table",
    "other-label",
    "other-region",
    "aws-cn",
    "s3",
    "bad-table-segment",
    "nul-in-label",
]


# The shapes each further request was measured on; the over-long key was
# measured on every shape.
EMPTY_KEY_MEASURED = {"live-table", "deleted-table", "absent-table", "other-label", "other-region"}
VALUE_MEASURED = EMPTY_KEY_MEASURED | {"nul-in-label"}


@pytest.mark.parametrize("shape", SHAPES)
def test_every_stream_arn_reports_the_length_bounds(dynamodb_client_no_validation, streams, shape):
    client = dynamodb_client_no_validation
    arn = stream_shapes(streams)[shape]
    tag = lambda tags: error_of(lambda: client.tag_resource(ResourceArn=arn, Tags=tags))
    untag = lambda keys: error_of(lambda: client.untag_resource(ResourceArn=arn, TagKeys=keys))
    v = "ValidationException"
    assert tag([{"Key": K129, "Value": "v"}]) == (v, refusal(key_part(K129, 1)))
    assert untag([K129]) == (v, refusal(keys_part([K129])))
    if shape in VALUE_MEASURED:
        assert tag([{"Key": "k", "Value": V257}]) == (v, refusal(value_part(V257, 1)))
    if shape in EMPTY_KEY_MEASURED:
        assert tag([{"Key": "", "Value": "v"}]) == (v, refusal(key_part("", 1)))
        assert untag([""]) == (v, refusal(keys_part([""])))


def test_a_table_arn_keeps_the_grammar_sentence(dynamodb_client_no_validation, streams):
    client = dynamodb_client_no_validation
    arn = streams["table"]
    v = "ValidationException"
    assert error_of(lambda: client.tag_resource(ResourceArn=arn, Tags=[{"Key": K129, "Value": "v"}])) == (
        v,
        f"The Tag Key provided is invalid, Key: {K129}",
    )
    assert error_of(lambda: client.tag_resource(ResourceArn=arn, Tags=[{"Key": "k", "Value": V257}])) == (
        v,
        f"The Tag Value provided is invalid, Value: {V257}",
    )
    assert error_of(lambda: client.untag_resource(ResourceArn=arn, TagKeys=[K129])) == (
        v,
        f"The Tag Key provided is invalid, Key: {K129}",
    )


Q130, W258 = "q" * 130, "w" * 258
ELEVEN = [f"{i:02d}" + "k" * 130 for i in range(11)]
FIFTY = [{"Key": f"k{i}", "Value": "v"} for i in range(50)]
FIVE_PAIRS = [{"Key": f"{i}" + "k" * 128, "Value": f"{i}" + "v" * 256} for i in range(5)]
LONG_ARN = object()
TAG_CASES = [
    ("key-then-value", [{"Key": K129, "Value": "v"}, {"Key": "b", "Value": V257}], [key_part(K129, 1), value_part(V257, 2)]),
    ("value-before-key", [{"Key": K129, "Value": V257}, {"Key": Q130, "Value": W258}],
     [value_part(V257, 1), key_part(K129, 1), value_part(W258, 2), key_part(Q130, 2)]),
    ("skips-a-good-tag", [{"Key": "a", "Value": V257}, {"Key": "ok", "Value": "ok"}, {"Key": K129, "Value": "w" * 300}, {"Key": "", "Value": "x"}],
     [value_part(V257, 1), value_part("w" * 300, 3), key_part(K129, 3), key_part("", 4)]),
    ("ten-of-eleven", [{"Key": k, "Value": "v"} for k in ELEVEN], [key_part(k, i + 1) for i, k in enumerate(ELEVEN[:10])]),
    ("before-the-grammar", [{"Key": "k!", "Value": "v"}, {"Key": K129, "Value": "v"}], [key_part(K129, 2)]),
    ("before-a-bad-value", [{"Key": "a", "Value": "v!"}, {"Key": "b", "Value": V257}], [value_part(V257, 2)]),
    ("before-the-prefix", [{"Key": "aws:foo", "Value": V257}], [value_part(V257, 1)]),
    ("prefix-with-long-key", [{"Key": "aws:" + "k" * 125, "Value": "v"}], [key_part("aws:" + "k" * 125, 1)]),
    ("before-the-long-s-prefix", [{"Key": "awſ:foo", "Value": "v"}, {"Key": K129, "Value": "v"}], [key_part(K129, 2)]),
    ("before-a-repeated-key", [{"Key": "d", "Value": "v"}, {"Key": "d", "Value": "w"}, {"Key": K129, "Value": "v"}], [key_part(K129, 3)]),
    ("before-the-tag-count", FIFTY + [{"Key": K129, "Value": "v"}], [key_part(K129, 51)]),
    ("code-points-e-acute", [{"Key": "é" * 129, "Value": "v"}], [key_part("é" * 129, 1)]),
    ("code-points-astral", [{"Key": "\U00020000" * 129, "Value": "v"}], [key_part("\U00020000" * 129, 1)]),
    ("code-points-astral-value", [{"Key": "k", "Value": "\U00020000" * 257}], [value_part("\U00020000" * 257, 1)]),
    ("quote-kept", [{"Key": "it's" + "k" * 126, "Value": "v"}], [key_part("it's" + "k" * 126, 1)]),
    # After an over-long ARN (LONG_ARN: a stream ARN whose label is 1300 x), five tags of a 129 key
    # and a 257 value: the tenth part is the fifth value.
    ("ten-inside-a-tag", FIVE_PAIRS,
     [LONG_ARN] + [p for i, t in enumerate(FIVE_PAIRS) for p in (value_part(t["Value"], i + 1), key_part(t["Key"], i + 1))][:9]),
]


@pytest.mark.parametrize("tags,parts", [c[1:] for c in TAG_CASES], ids=[c[0] for c in TAG_CASES])
def test_tag_resource_lists_every_failed_bound(dynamodb_client_no_validation, streams, tags, parts):
    client = dynamodb_client_no_validation
    arn = streams["stream"]
    if parts[0] is LONG_ARN:
        arn = f"{streams['table']}/stream/" + "x" * 1300
        parts = [arn_part(arn), *parts[1:]]
    got = error_of(lambda: client.tag_resource(ResourceArn=arn, Tags=tags))
    assert got == ("ValidationException", refusal(*parts))


UNTAG_CASES = [
    ("ok-then-long", ["ok", K129]),
    ("empty-then-ok", ["", "a"]),
    ("three-bad", [K129, "", "q" * 200]),
    ("with-prefix", ["aws:x", K129]),
    ("astral", ["\U00020000" * 129]),
    ("fifty-one", [f"k{i}" for i in range(50)] + [K129]),
]


@pytest.mark.parametrize("keys", [c[1] for c in UNTAG_CASES], ids=[c[0] for c in UNTAG_CASES])
def test_untag_resource_reports_the_key_list_once(dynamodb_client_no_validation, streams, keys):
    client = dynamodb_client_no_validation
    got = error_of(lambda: client.untag_resource(ResourceArn=streams["stream"], TagKeys=keys))
    assert got == ("ValidationException", refusal(keys_part(keys)))


def test_a_key_within_the_bound_gets_the_grammar_sentence(dynamodb_client_no_validation, streams):
    """128 U+20000 are 128 code points, so this check passes them, and 256
    UTF-16 units, so the grammar's bound refuses them."""
    client = dynamodb_client_no_validation
    key = "\U00020000" * 128
    for call in (
        lambda: client.tag_resource(ResourceArn=streams["stream"], Tags=[{"Key": key, "Value": "v"}]),
        lambda: client.untag_resource(ResourceArn=streams["stream"], TagKeys=["\U00020000" * 65]),
    ):
        code, message = error_of(call)
        assert code == "ValidationException"
        assert message.startswith("The Tag Key provided is invalid, Key: \U00020000"), message


def test_an_over_long_stream_arn_is_listed(dynamodb_client_no_validation, streams):
    client = dynamodb_client_no_validation
    arn = f"{streams['table']}/stream/" + "x" * 1300
    tag = lambda tags: error_of(lambda: client.tag_resource(ResourceArn=arn, Tags=tags))
    v = "ValidationException"
    assert tag([{"Key": "ok", "Value": "v"}]) == (v, refusal(arn_part(arn)))
    assert tag([{"Key": K129, "Value": "v"}]) == (v, refusal(arn_part(arn), key_part(K129, 1)))
    eleven = [{"Key": k, "Value": "v"} for k in ELEVEN]
    nine = [key_part(k, i + 1) for i, k in enumerate(ELEVEN[:9])]
    assert tag(eleven) == (v, refusal(arn_part(arn), *nine))
    assert error_of(lambda: client.untag_resource(ResourceArn=arn, TagKeys=["", "a"])) == (
        v,
        refusal(keys_part(["", "a"]), arn_part(arn)),
    )


def test_list_tags_of_resource_refuses_a_stream_arn_over_1283_code_points(
    dynamodb_client_no_validation, streams
):
    """1284 code points are refused, with 100 of them ``é`` too, before
    ``Invalid StreamArn``, the region, a bad table segment and U+0000 in the
    label; 1283 pass the bound, and with a bad table segment get
    ``Invalid StreamArn``."""
    client = dynamodb_client_no_validation
    stream = streams["stream"]

    def to_chars(base: str, n: int, multi: int = 0) -> str:
        return base + "\u00e9" * multi + "x" * (n - len(base) - multi)

    def listed(arn: str) -> tuple[str, str]:
        return error_of(lambda: client.list_tags_of_resource(ResourceArn=arn))

    v = "ValidationException"
    region = stream.split(":")[3]
    for base in (
        stream,
        stream.replace(f"table/{streams['name']}/", "table/bad!x/"),
        stream + "\u0000",
        with_field(stream, 3, "eu-west-1" if region != "eu-west-1" else "us-west-2"),
    ):
        for multi in (0, 100):
            over = to_chars(base, 1284, multi)
            assert listed(over) == (v, refusal(arn_part(over))), repr(base)
    bad = stream.replace(f"table/{streams['name']}/", "table/bad!x/")
    assert listed(to_chars(bad, 1283)) == (v, "Invalid StreamArn")


def test_the_account_and_non_stream_shapes_answer_first(dynamodb_client_no_validation, streams):
    client = dynamodb_client_no_validation
    stream = streams["stream"]
    account = stream.split(":")[4]
    other = "111122223333" if account != "111122223333" else "222233334444"
    long_key = [{"Key": K129, "Value": "v"}]
    for arn in (with_field(stream, 4, other), with_field(stream.replace(streams["name"], "bad!name"), 4, other)):
        assert error_of(lambda: client.tag_resource(ResourceArn=arn, Tags=long_key)) == (
            "AccessDeniedException",
            "Access is denied",
        )
        assert error_of(lambda: client.untag_resource(ResourceArn=arn, TagKeys=[K129])) == (
            "AccessDeniedException",
            "Access is denied",
        )
        over = arn + "x" * 1300
        assert error_of(lambda: client.list_tags_of_resource(ResourceArn=over)) == (
            "AccessDeniedException",
            "Access is denied",
        )
    for arn in (f"{streams['table']}/stream/", f"{stream}/extra", f"{streams['table']}/index/g/stream/{stream.split('/stream/')[1]}"):
        assert error_of(lambda: client.tag_resource(ResourceArn=arn, Tags=long_key)) == (
            "ValidationException",
            "One or more parameter values were invalid: Provided Arn is not a DynamoDB "
            f"resource arn: {arn}",
        )


def pad(base: str, size: int, char: str = "x") -> str:
    """`base` padded with `char`, then ASCII, to `size` UTF-8 bytes."""
    room = size - len(base.encode())
    count, rest = divmod(room, len(char.encode()))
    return base + char * count + "y" * rest


def mixed(base: str, chars: int, multi: int, char: str) -> str:
    """`base`, `multi` copies of `char`, then ASCII, to `chars` code points."""
    return base + char * multi + "z" * (chars - len(base) - multi)


def at_most_1600(arn: str) -> tuple[str, str]:
    return ("ValidationException", f"One or more parameter values were invalid: ARNs must be at most 1600: {arn}")


def test_an_arn_over_1600_bytes_is_refused_first(dynamodb_client_no_validation, streams):
    """On every resource kind and account, all three operations, ahead of the
    account check and the length bounds; 1600 bytes is within the size."""
    client = dynamodb_client_no_validation
    stream, table = streams["stream"], streams["table"]
    prefix = f"{table}/stream/"
    account = stream.split(":")[4]
    other = "111122223333" if account != "111122223333" else "222233334444"
    shapes = [
        pad(prefix, 1601),
        pad(prefix, 1601, "é"),
        pad(prefix, 1601, "一"),
        pad(prefix, 1601, "\U00020000"),
        pad(streams["gone_stream"] + "x", 1601),
        pad(table, 1601),
        pad(f"{table}/index/", 1601),
        pad(with_field(prefix, 4, other), 1601),
        pad(with_field(table, 4, other), 1601),
        pad(prefix.replace(streams["name"], "bad!name"), 1601),
        "arn:aws:s3:::" + "x" * 1588,
    ]
    for arn in shapes:
        assert len(arn.encode()) == 1601
        for call in (
            lambda: client.tag_resource(ResourceArn=arn, Tags=[{"Key": "ok", "Value": "v"}]),
            lambda: client.tag_resource(ResourceArn=arn, Tags=[{"Key": K129, "Value": "v"}]),
            lambda: client.untag_resource(ResourceArn=arn, TagKeys=[K129]),
            lambda: client.list_tags_of_resource(ResourceArn=arn),
        ):
            assert error_of(call) == at_most_1600(arn)
    fits = pad(prefix, 1600)
    assert error_of(lambda: client.tag_resource(ResourceArn=fits, Tags=[{"Key": "ok", "Value": "v"}])) == (
        "ValidationException",
        refusal(arn_part(fits)),
    )
    fits_e = pad(prefix, 1600, "é")
    assert error_of(lambda: client.untag_resource(ResourceArn=fits_e, TagKeys=[K129])) == (
        "ValidationException",
        refusal(keys_part([K129])),
    )


def test_the_arn_bound_counts_code_points(dynamodb_client_no_validation, streams):
    """1000 code points in 1400 UTF-8 bytes and 1250 code points in 1290 UTF-16
    units are within the 1283 bound; 1284 code points with 100 `é` are not."""
    client = dynamodb_client_no_validation
    prefix = f"{streams['table']}/stream/"
    long_key = [{"Key": K129, "Value": "v"}]
    for arn in (mixed(prefix, 1000, 400, "é"), mixed(prefix, 1250, 40, "\U00020000")):
        assert error_of(lambda: client.tag_resource(ResourceArn=arn, Tags=long_key)) == (
            "ValidationException",
            refusal(key_part(K129, 1)),
        )
    over = mixed(prefix, 1284, 100, "é")
    assert error_of(lambda: client.tag_resource(ResourceArn=over, Tags=long_key)) == (
        "ValidationException",
        refusal(arn_part(over), key_part(K129, 1)),
    )
    assert error_of(lambda: client.untag_resource(ResourceArn=over, TagKeys=[K129])) == (
        "ValidationException",
        refusal(keys_part([K129]), arn_part(over)),
    )


def test_the_value_bound_counts_code_points(dynamodb_client_no_validation, streams):
    """A value of 256 characters is accepted; 256 U+20000 pass this bound and
    fail the grammar's UTF-16 bound."""
    client = dynamodb_client_no_validation
    stream = streams["stream"]
    # Left on the stream: an UntagResource right after it is throttled on the
    # service (`Table tags are being updated`), and the table is deleted.
    client.tag_resource(ResourceArn=stream, Tags=[{"Key": "v256", "Value": "v" * 256}])
    value = "\U00020000" * 256
    assert error_of(lambda: client.tag_resource(ResourceArn=stream, Tags=[{"Key": "k", "Value": value}])) == (
        "ValidationException",
        f"The Tag Value provided is invalid, Value: {value}",
    )


def test_an_empty_partition_takes_no_length_check(dynamodb_client_no_validation, streams):
    """The service answers `Partition must be non-empty` before the bounds."""
    client = dynamodb_client_no_validation
    arn = with_field(streams["stream"], 1, "")
    code, message = error_of(lambda: client.tag_resource(ResourceArn=arn, Tags=[{"Key": K129, "Value": "v"}]))
    assert code == "ValidationException"
    assert "validation error detected" not in message, message


def test_a_nul_label_never_reaches_storage(dynamodb_client_no_validation, streams):
    """U+0000 in the label of an existing table's stream, within the ARN bound
    and with valid tags, so no length bound answers first: refused, never a
    server error, and nothing is stored."""
    client = dynamodb_client_no_validation
    arn = streams["stream"] + "\u0000"
    for call in (
        lambda: client.tag_resource(ResourceArn=arn, Tags=[{"Key": "nul", "Value": "v"}]),
        lambda: client.untag_resource(ResourceArn=arn, TagKeys=["nul"]),
    ):
        with pytest.raises(ClientError) as exc:
            call()
        assert exc.value.response["ResponseMetadata"]["HTTPStatusCode"] == 400
        assert exc.value.response["Error"]["Code"] == "ValidationException"
    tags = client.list_tags_of_resource(ResourceArn=streams["stream"])["Tags"]
    assert "nul" not in {t["Key"] for t in tags}


def test_the_arn_size_comes_before_missing_members(dynamodb_client_no_validation, streams):
    """A 1601-byte ARN with no `Tags`, a tag without `Value` or no `TagKeys`
    gets the size sentence, not the missing member."""
    client = dynamodb_client_no_validation
    for arn in (pad(streams["stream"], 1601), pad(streams["table"], 1601)):
        for call in (
            lambda: client.tag_resource(ResourceArn=arn),
            lambda: client.tag_resource(ResourceArn=arn, Tags=[{"Key": "k"}]),
            lambda: client.untag_resource(ResourceArn=arn),
        ):
            assert error_of(call) == at_most_1600(arn)
