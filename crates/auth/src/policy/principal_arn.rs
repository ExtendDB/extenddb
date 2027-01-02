// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The value of the `aws:PrincipalArn` condition key.
//!
//! For an IAM user the key is the user's ARN. For a role session it is the
//! ARN of the role (`arn:aws:iam::<account>:role/<role>`), not the session's
//! STS ARN (`arn:aws:sts::<account>:assumed-role/<role>/<session>`). Measured
//! on Amazon DynamoDB in us-east-1 on 2026-12-24: a role session calling
//! `GetItem` on a table whose resource-based policy denies the action under
//! `ArnEquals` `aws:PrincipalArn` was refused with the role ARN as the value
//! and answered 200 with the session's STS ARN as the value (2 of 2 each). The
//! IAM condition key reference states the same for every request: "For IAM
//! roles, the request context returns the ARN of the role".
//!
//! The principal a denial message names stays the session's STS ARN.

/// The ARN of role `role_name` in `account_id`. ExtendDB roles have no path,
/// so the resource is `role/<role_name>`.
#[must_use]
pub fn role_arn(account_id: &str, role_name: &str) -> String {
    format!("arn:aws:iam::{account_id}:role/{role_name}")
}

/// The `aws:PrincipalArn` value for a caller identified by `caller_arn`, as the
/// `AssumeRole` trust path receives it. A role session's STS ARN
/// (`arn:<partition>:sts::<account>:assumed-role/<role>/<session>`) maps to
/// the role's ARN in the same partition and account. The first field must be
/// `arn`, and the session part holds no `/`, as an STS session name cannot.
/// Any other ARN, an IAM user's included, is returned as written.
#[must_use]
pub fn principal_arn_for_caller_arn(caller_arn: &str) -> String {
    let fields: Vec<&str> = caller_arn.splitn(6, ':').collect();
    if let ["arn", partition, "sts", "", account, resource] = fields.as_slice()
        && let Some(rest) = resource.strip_prefix("assumed-role/")
        && let Some((role, session)) = rest.split_once('/')
        && !role.is_empty()
        && !session.is_empty()
        && !session.contains('/')
    {
        return format!("arn:{partition}:iam::{account}:role/{role}");
    }
    caller_arn.to_owned()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn role_arn_has_the_iam_role_form() {
        assert_eq!(
            role_arn("123456789012", "app-role"),
            "arn:aws:iam::123456789012:role/app-role"
        );
    }

    #[test]
    fn a_role_session_maps_to_its_role() {
        assert_eq!(
            principal_arn_for_caller_arn("arn:aws:sts::123456789012:assumed-role/app-role/s-1"),
            "arn:aws:iam::123456789012:role/app-role"
        );
    }

    #[test]
    fn the_partition_is_kept() {
        assert_eq!(
            principal_arn_for_caller_arn("arn:aws-cn:sts::123456789012:assumed-role/app-role/s-1"),
            "arn:aws-cn:iam::123456789012:role/app-role"
        );
    }

    #[test]
    fn other_arns_are_kept() {
        for arn in [
            "arn:aws:iam::123456789012:user/alice",
            "arn:aws:iam::123456789012:root",
            "arn:aws:iam::123456789012:role/app-role",
            // Not an STS ARN, or not a whole assumed-role resource.
            "arn:aws:iam::123456789012:assumed-role/app-role/s-1",
            "arn:aws:sts::123456789012:assumed-role/app-role",
            "arn:aws:sts::123456789012:assumed-role//s-1",
            "arn:aws:sts::123456789012:assumed-role/app-role/",
            // A session part holding `/`, and a first field other than `arn`.
            "arn:aws:sts::123456789012:assumed-role/app-role/s-1/extra",
            "xyz:aws:sts::123456789012:assumed-role/app-role/s-1",
            "ARN:aws:sts::123456789012:assumed-role/app-role/s-1",
            "arn:aws:sts:us-east-1:123456789012:assumed-role/app-role/s-1",
            "not-an-arn",
            "",
        ] {
            assert_eq!(principal_arn_for_caller_arn(arn), arn, "{arn}");
        }
    }
}
