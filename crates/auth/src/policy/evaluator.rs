// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! IAM policy evaluation algorithm.
//!
//! Implements the 5-phase evaluation: explicit deny → permissions boundary →
//! session policy → identity allow → implicit deny. This is the same algorithm
//! used by real AWS IAM, supporting IBAC, RBAC, and ABAC patterns.

use super::condition::{ConditionMatch, evaluate_statement_conditions};
use super::context::ConditionContext;
use super::document::{ActionMatch, Effect, PolicyDocument, ResourceMatch, Statement};
use super::matcher::wildcard_match_ignore_case;
use super::variables::{resource_pattern_is_unresolvable, resource_pattern_matches};

/// The result of policy evaluation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AuthzDecision {
    /// Request is allowed by an explicit Allow statement.
    Allow,
    /// Request is denied (explicit deny or implicit deny).
    Deny,
}

/// Evaluate policies using the 5-phase IAM evaluation algorithm.
///
/// 1. **Explicit Deny** — any Deny statement in any policy that matches → DENY.
/// 2. **Permissions Boundary** — if set, must find an Allow → else DENY.
/// 3. **Session Policy** — if set, must find an Allow → else DENY.
/// 4. **Identity Allow** — find an Allow in identity policies → ALLOW.
/// 5. **Implicit Deny** → DENY.
///
/// # Parameters
///
/// - `identity_policies`: user + group policies, or role policies.
/// - `permissions_boundary`: optional boundary policy on the user or role.
/// - `session_policy`: optional inline policy from `AssumeRole`.
/// - `action`: the `DynamoDB` action (e.g., "dynamodb:PutItem").
/// - `resource_arn`: the target resource ARN.
/// - `context`: condition context for evaluating condition blocks.
pub fn evaluate_policies(
    identity_policies: &[PolicyDocument],
    permissions_boundary: Option<&PolicyDocument>,
    session_policy: Option<&PolicyDocument>,
    action: &str,
    resource_arn: &str,
    context: &impl ConditionContext,
) -> AuthzDecision {
    evaluate_with(
        identity_policies.iter(),
        permissions_boundary,
        session_policy,
        action,
        resource_arn,
        context,
    )
}

/// Variant of [`evaluate_policies`] accepting `Arc<PolicyDocument>` slices.
///
/// Used by the request hot path with the parsed-document cache to avoid
/// cloning policies out of `Arc` on every authorization decision.
pub fn evaluate_policies_arc(
    identity_policies: &[std::sync::Arc<PolicyDocument>],
    permissions_boundary: Option<&PolicyDocument>,
    session_policy: Option<&PolicyDocument>,
    action: &str,
    resource_arn: &str,
    context: &impl ConditionContext,
) -> AuthzDecision {
    evaluate_with(
        identity_policies.iter().map(std::sync::Arc::as_ref),
        permissions_boundary,
        session_policy,
        action,
        resource_arn,
        context,
    )
}

/// The policy type a denial names, which the service writes into the
/// AccessDenied message.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PolicyKind {
    /// The user's, its groups' or the role's own policies.
    Identity,
    /// The user's or the role's permissions boundary.
    PermissionsBoundary,
    /// The inline policy of a role session.
    Session,
}

/// Why a denied request was denied: the policy type the message names, and
/// whether a Deny statement in it matched (`explicit`) or no Allow did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DenySource {
    pub kind: PolicyKind,
    pub explicit: bool,
}

/// The policy type a denial names. Each type is checked on its own, identity
/// policies first, then the permissions boundary, then the session policy; the
/// first that does not grant the request is named, explicit when one of its
/// Deny statements matches. The live service names the identity policies when
/// they have no Allow, even when the session policy denies the action
/// (measured 2026-12-18). The server uses this only to choose the message; the
/// decision is the one `evaluate_policies_arc` already made.
#[must_use]
pub fn deny_source_arc(
    identity_policies: &[std::sync::Arc<PolicyDocument>],
    permissions_boundary: Option<&PolicyDocument>,
    session_policy: Option<&PolicyDocument>,
    action: &str,
    resource_arn: &str,
    context: &impl ConditionContext,
) -> DenySource {
    let refusal = |policies: &[&PolicyDocument]| {
        let applies = |stmt: &Statement, policy: &PolicyDocument, effect: Effect| {
            stmt.effect == effect
                && action_matches(stmt, action)
                && resource_matches(policy, stmt, resource_arn, context)
        };
        let denies = policies.iter().any(|policy| {
            policy.statements.iter().any(|stmt| {
                applies(stmt, policy, Effect::Deny) && deny_conditions_apply(policy, stmt, context)
            })
        });
        let allows = policies.iter().any(|policy| {
            policy.statements.iter().any(|stmt| {
                applies(stmt, policy, Effect::Allow)
                    && allow_conditions_grant(policy, stmt, context)
            })
        });
        (denies || !allows).then_some(denies)
    };
    let identity: Vec<&PolicyDocument> = identity_policies
        .iter()
        .map(std::sync::Arc::as_ref)
        .collect();
    [
        (PolicyKind::Identity, Some(identity)),
        (
            PolicyKind::PermissionsBoundary,
            permissions_boundary.map(|p| vec![p]),
        ),
        (PolicyKind::Session, session_policy.map(|p| vec![p])),
    ]
    .into_iter()
    .find_map(|(kind, policies)| refusal(&policies?).map(|explicit| DenySource { kind, explicit }))
    // Every type grants only when the request is allowed, which no caller
    // asks about; name the identity policies then.
    .unwrap_or(DenySource {
        kind: PolicyKind::Identity,
        explicit: false,
    })
}

fn evaluate_with<'a, I>(
    identity_policies: I,
    permissions_boundary: Option<&'a PolicyDocument>,
    session_policy: Option<&'a PolicyDocument>,
    action: &str,
    resource_arn: &str,
    context: &impl ConditionContext,
) -> AuthzDecision
where
    I: Iterator<Item = &'a PolicyDocument> + Clone,
{
    // Collect all policies for the explicit deny scan.
    let all_policies: Vec<&PolicyDocument> = identity_policies
        .clone()
        .chain(permissions_boundary)
        .chain(session_policy)
        .collect();

    // Phase 1: Explicit Deny — any Deny statement in any policy
    for policy in &all_policies {
        for stmt in &policy.statements {
            if stmt.effect == Effect::Deny
                && action_matches(stmt, action)
                && resource_matches(policy, stmt, resource_arn, context)
                && deny_conditions_apply(policy, stmt, context)
            {
                return AuthzDecision::Deny;
            }
        }
    }

    // Phase 2: Permissions Boundary — must find Allow (if boundary exists)
    if let Some(boundary) = permissions_boundary {
        let boundary_allows = boundary.statements.iter().any(|stmt| {
            stmt.effect == Effect::Allow
                && action_matches(stmt, action)
                && resource_matches(boundary, stmt, resource_arn, context)
                && allow_conditions_grant(boundary, stmt, context)
        });
        if !boundary_allows {
            return AuthzDecision::Deny;
        }
    }

    // Phase 3: Session Policy — must find Allow (if session policy exists)
    if let Some(session) = session_policy {
        let session_allows = session.statements.iter().any(|stmt| {
            stmt.effect == Effect::Allow
                && action_matches(stmt, action)
                && resource_matches(session, stmt, resource_arn, context)
                && allow_conditions_grant(session, stmt, context)
        });
        if !session_allows {
            return AuthzDecision::Deny;
        }
    }

    // Phase 4: Identity Policy Allow
    for policy in identity_policies {
        for stmt in &policy.statements {
            if stmt.effect == Effect::Allow
                && action_matches(stmt, action)
                && resource_matches(policy, stmt, resource_arn, context)
                && allow_conditions_grant(policy, stmt, context)
            {
                return AuthzDecision::Allow;
            }
        }
    }

    // Phase 5: Implicit Deny
    AuthzDecision::Deny
}

/// Check if the request action matches the statement's action constraint.
/// Action matching is case-insensitive per AWS IAM specification.
fn action_matches(statement: &Statement, request_action: &str) -> bool {
    match &statement.action_match {
        ActionMatch::Actions(patterns) => patterns
            .iter()
            .any(|p| wildcard_match_ignore_case(p, request_action)),
        ActionMatch::NotActions(patterns) => !patterns
            .iter()
            .any(|p| wildcard_match_ignore_case(p, request_action)),
    }
}

/// Check if the request resource matches the statement's resource constraint.
///
/// In a `2012-10-17` document, `${key}` policy variables in each pattern are
/// expanded from `context` before matching, and a pattern with an unresolved
/// variable matches nothing. For `Resource` the statement then does not
/// apply; for `NotResource` every resource is outside the pattern, so the
/// statement applies to all of them.
///
/// When no pattern matches and one names a key the service populates but the
/// context cannot resolve, the statement fails closed, as a condition on such
/// a key does: a `Deny` applies and an `Allow` does not grant, for `Resource`
/// and `NotResource` alike.
fn resource_matches(
    policy: &PolicyDocument,
    statement: &Statement,
    request_resource: &str,
    context: &impl ConditionContext,
) -> bool {
    let expand = policy.expands_policy_variables();
    let any_match = |patterns: &[String]| {
        patterns
            .iter()
            .any(|p| resource_pattern_matches(p, request_resource, expand, context))
    };
    let unresolvable = |patterns: &[String]| {
        patterns
            .iter()
            .any(|p| resource_pattern_is_unresolvable(p, expand, context))
    };
    let deny = statement.effect == Effect::Deny;
    match &statement.resource_match {
        ResourceMatch::Resources(patterns) => {
            any_match(patterns) || (deny && unresolvable(patterns))
        }
        ResourceMatch::NotResources(patterns) => {
            !any_match(patterns) && (deny || !unresolvable(patterns))
        }
    }
}

/// Outcome of a statement's `Condition` block, three-valued. `policy` is the
/// statement's document: its `Version` decides whether the condition values
/// expand policy variables, which only a `2012-10-17` document does
/// (`condition::evaluate_condition_with`).
fn statement_conditions(
    policy: &PolicyDocument,
    statement: &Statement,
    context: &impl ConditionContext,
) -> ConditionMatch {
    evaluate_statement_conditions(
        &statement.conditions,
        policy.expands_policy_variables(),
        context,
    )
}

/// Whether a `Deny` applies: its conditions match, or depend on a key the
/// service populates but the context cannot resolve (fail closed, so the Deny
/// blocks rather than being silently dropped).
fn deny_conditions_apply(
    policy: &PolicyDocument,
    statement: &Statement,
    context: &impl ConditionContext,
) -> bool {
    matches!(
        statement_conditions(policy, statement, context),
        ConditionMatch::Match | ConditionMatch::Unresolvable
    )
}

/// Whether an `Allow` grants: its conditions definitely match. An unresolvable
/// key does not grant (fail closed).
fn allow_conditions_grant(
    policy: &PolicyDocument,
    statement: &Statement,
    context: &impl ConditionContext,
) -> bool {
    matches!(
        statement_conditions(policy, statement, context),
        ConditionMatch::Match
    )
}

#[cfg(test)]
mod tests;
