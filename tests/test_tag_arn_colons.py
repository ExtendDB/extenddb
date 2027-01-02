# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""A tag operation's ResourceArn with fewer than five fields.

TagResource, UntagResource and ListTagsOfResource refuse an ``arn:`` string
with fewer than five colon-separated fields with ValidationException. The text
names the first fault read left to right: no second colon, an empty partition,
no third colon, an empty service, no fourth colon, no fifth colon. An empty
partition or service is refused with five fields too, before the table segment
and stream label. The check runs before the tags, the account and the IAM
decision, but after the JSON types of the operation's members are read. Every
expected response in this file was measured against DynamoDB in us-east-1 on
2026-12-24, 2026-12-30 or 2026-12-31, each request twice.

REQ-TEST-001
"""

from __future__ import annotations

import pytest

from raw_signed_request import client_post
from test_query_leading_keys_values import ManagementPrincipals
from test_tag_validation import assert_validation

P = "One or more parameter values were invalid: "
SECOND = "Second colon partition not found"
PARTITION = "Partition must be non-empty"
THIRD = "Third colon vendor not found"
VENDOR = "Vendor must be non-empty"
FOURTH = "Fourth colon (region/namespace delimiter) not found"
FIFTH = "Fifth colon (namespace/relative-id delimiter) not found"

# (ResourceArn, reason). The account field is not read at this step: the
# caller's account and another account got the same answer.
ACCT = "111122223333"
ROWS = [
    ("arn:", SECOND),
    ("arn:aws", SECOND),
    ("arn::", PARTITION),
    ("arn:::", PARTITION),
    ("arn::dynamodb", PARTITION),
    ("arn::dynamodb:us-east-1", PARTITION),
    ("arn::dynamodb:us-east-1:" + ACCT, PARTITION),
    ("arn:aws:", THIRD),
    ("arn:aws:dynamodb", THIRD),
    ("arn:aws::", VENDOR),
    ("arn:aws::us-east-1", VENDOR),
    ("arn:aws::us-east-1:" + ACCT, VENDOR),
    ("arn:aws:dynamodb:", FOURTH),
    ("arn:aws:dynamodb:us-east-1", FOURTH),
    ("arn:aws:dynamodb:us-west-2", FOURTH),
    ("arn:aws-cn:dynamodb:cn-north-1", FOURTH),
    ("arn:aws:s3:us-east-1", FOURTH),
    ("arn:aws:dynamodb:us-east-1/table/t", FOURTH),
    ("arn:aws:dynamodb:us-east-1\u0001", FOURTH),
    ("arn:aws:dynamodb:" + "r" * 1600, FOURTH),
    ("arn:aws:dynamodb::", FIFTH),
    ("arn:aws:dynamodb::" + ACCT, FIFTH),
    ("arn:aws:dynamodb:us-east-1:", FIFTH),
    ("arn:aws:dynamodb:us-east-1:" + ACCT, FIFTH),
    ("arn:aws:dynamodb:us-east-1:" + "1" * 1600, FIFTH),
    ("arn::::1:table/t", PARTITION),
    ("arn:aws:::1:table/t", VENDOR),
    ("arn::dynamodb:us-east-1:" + ACCT + ":table/t", PARTITION),
    ("arn:aws:::1:table/a:b", VENDOR),
    ("arn::::1:table/t!x", PARTITION),
    ("arn:aws::us-east-1:" + ACCT + ":table/a b", VENDOR),
    ("arn:aws:::1:table/t/stream/2026-12-31T00:00:00.000\u0000", VENDOR),
]

CALLS = {
    "TagResource": lambda c, arn: c.tag_resource(ResourceArn=arn, Tags=[{"Key": "k", "Value": "v"}]),
    "UntagResource": lambda c, arn: c.untag_resource(ResourceArn=arn, TagKeys=["k"]),
    "ListTagsOfResource": lambda c, arn: c.list_tags_of_resource(ResourceArn=arn),
}

# Other faults in the same request; the ARN text still wins.
BESIDE = {
    "bad key": lambda c, arn: c.tag_resource(ResourceArn=arn, Tags=[{"Key": "k!", "Value": "v"}]),
    "aws: key": lambda c, arn: c.tag_resource(ResourceArn=arn, Tags=[{"Key": "aws:x", "Value": "v"}]),
    "empty Tags": lambda c, arn: c.tag_resource(ResourceArn=arn, Tags=[]),
    "no Tags": lambda c, arn: c.tag_resource(ResourceArn=arn),
    "empty TagKeys": lambda c, arn: c.untag_resource(ResourceArn=arn, TagKeys=[]),
    "no TagKeys": lambda c, arn: c.untag_resource(ResourceArn=arn),
    "NextToken": lambda c, arn: c.list_tags_of_resource(ResourceArn=arn, NextToken="x"),
}


@pytest.mark.parametrize("op", sorted(CALLS))
@pytest.mark.parametrize("arn,reason", ROWS)
def test_a_short_arn_names_its_first_fault(dynamodb_client_no_validation, op, arn, reason):
    assert_validation(lambda: CALLS[op](dynamodb_client_no_validation, arn), P + reason + ": " + arn)


@pytest.mark.parametrize("beside", sorted(BESIDE))
@pytest.mark.parametrize("arn,reason", [("arn:aws:dynamodb:us-east-1", FOURTH),
                                        ("arn:aws:dynamodb:us-east-1:" + ACCT, FIFTH)])
def test_the_arn_text_comes_before_the_other_faults(dynamodb_client_no_validation, beside, arn, reason):
    assert_validation(lambda: BESIDE[beside](dynamodb_client_no_validation, arn), P + reason + ": " + arn)


class TestBeforeAuthorization(ManagementPrincipals):
    """extenddb only: a principal with no policy gets the ARN text, as the
    service gives it to a role not allowed the tag operations."""

    @pytest.mark.parametrize("op", sorted(CALLS))
    def test_a_principal_with_no_policy_gets_the_arn_text(self, op):
        client = self._client(None)
        for arn, reason in (("arn:aws:dynamodb:us-east-1", FOURTH),
                            (f"arn:aws:dynamodb:us-east-1:{self.account_id}", FIFTH),
                            ("arn:aws::us-east-1", VENDOR)):
            assert_validation(lambda arn=arn: CALLS[op](client, arn), P + reason + ": " + arn)


# A member of the operation with the wrong JSON type answers before the ARN,
# with SerializationException. A null member, a null element, a missing Key and
# a member the operation does not read do not.
WRONG_TYPE = [
    ("TagResource", {"Tags": "x"}),
    ("TagResource", {"Tags": {}}),
    ("TagResource", {"Tags": [5]}),
    ("TagResource", {"Tags": [{"Key": 5, "Value": "v"}]}),
    ("TagResource", {"Tags": [{"Key": "k", "Value": True}]}),
    ("UntagResource", {"TagKeys": "x"}),
    ("UntagResource", {"TagKeys": [5]}),
    ("ListTagsOfResource", {"NextToken": 5}),
    ("ListTagsOfResource", {"NextToken": []}),
]
NOT_READ = [
    ("TagResource", {"Tags": None}),
    ("TagResource", {"Tags": [None]}),
    ("TagResource", {"Tags": [{"Key": None, "Value": "v"}]}),
    ("TagResource", {"Tags": [{"Value": "v"}]}),
    ("TagResource", {"Tags": [{"Key": "k", "Value": "v"}], "TagKeys": 5}),
    ("UntagResource", {"TagKeys": [None]}),
    ("UntagResource", {"TagKeys": ["k"], "Tags": 5}),
    ("ListTagsOfResource", {"NextToken": None}),
    ("ListTagsOfResource", {"Tags": 5}),
]


@pytest.mark.parametrize("op,members", WRONG_TYPE)
def test_a_member_of_the_wrong_type_comes_before_the_arn(dynamodb_client_no_validation, op, members):
    status, doc = client_post(dynamodb_client_no_validation, op,
                              {"ResourceArn": "arn:aws:dynamodb:us-east-1", **members})
    # The message differs from the service's (#1012), so only the type is compared.
    assert (status, doc.get("__type", "").rsplit("#", 1)[-1]) == (400, "SerializationException"), doc


@pytest.mark.parametrize("op,members", NOT_READ)
def test_a_null_or_unread_member_leaves_the_arn_text(dynamodb_client_no_validation, op, members):
    arn = "arn:aws:dynamodb:us-east-1"
    status, doc = client_post(dynamodb_client_no_validation, op, {"ResourceArn": arn, **members})
    assert (status, doc.get("message")) == (400, P + FOURTH + ": " + arn), doc
