// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Condition context trait and `DynamoDB` request context.
//!
//! `ConditionContext` is the shared trait for resolving condition keys during
//! policy evaluation. `RequestContext` implements it for `DynamoDB` operations;
//! `AssumeRoleContext` implements it for trust policy evaluation.

use std::collections::HashMap;

use request_tags::{RequestTagIndex, RequestTagLookup};

/// Trait for resolving condition keys during policy evaluation.
///
/// Implemented by `RequestContext` (`DynamoDB` operations) and
/// `AssumeRoleContext` (trust policy / `AssumeRole`).
pub trait ConditionContext {
    /// Resolve a condition key to its value(s).
    ///
    /// Returns `None` when the key is absent or not applicable to this context.
    /// Returns `Some(vec![])` when the key is present but has an empty value set.
    fn resolve_key(&self, key: &str) -> Option<Vec<&str>>;

    /// Returns `true` if `key` is a multivalued (set-valued) condition key in this
    /// context.
    ///
    /// Arity is a property of the *key*, not of how many values happen to be present
    /// on a given request. AWS IAM requires a `ForAllValues:`/`ForAnyValue:`
    /// set-operator qualifier for multivalued keys; a bare operator (no qualifier)
    /// applied to a multivalued key never matches, even when a single value is
    /// present. Verified against real AWS IAM (BR-7085). Returning `false` for an
    /// unknown key preserves the normal single-valued evaluation path.
    fn is_multivalued_key(&self, key: &str) -> bool;

    /// Whether `key` is one the service populates on a request of this kind but
    /// which this context cannot resolve.
    ///
    /// This distinguishes a key that is genuinely absent (the service would
    /// also have it absent, so IAM absent-key semantics apply) from a key the
    /// service populates that ExtendDB has no value for. A statement gated on
    /// an unresolvable key fails closed: a `Deny` blocks, an `Allow` does not
    /// grant. The default is `false` (no unresolvable keys), so a context that
    /// resolves every key it is asked about needs no override.
    fn is_unresolvable_key(&self, _key: &str) -> bool {
        false
    }

    /// Whether a bare negated operator (`StringNotEquals`, `StringNotLike`,
    /// `StringNotEqualsIgnoreCase` and the other `Not` forms) matches when
    /// `key`, a multivalued key, is absent from the request.
    ///
    /// IAM answers yes for every key: an absent key has no value, so "not
    /// equals" holds (measured with `simulate-custom-policy` for
    /// `aws:TagKeys`, `dynamodb:LeadingKeys` and `dynamodb:Attributes`). That
    /// answer is right for ExtendDB only where ExtendDB leaves the key absent
    /// on the same requests the service does. Where ExtendDB leaves a key
    /// absent that the service populates, matching would grant an Allow the
    /// service refuses, so the default is `false` (no match) and a context
    /// opts in per key. Consulted only for a key `is_multivalued_key` reports
    /// as multivalued; single-valued keys always match here.
    fn bare_negated_matches_absent_multivalued_key(&self, _key: &str) -> bool {
        false
    }
}

/// Look up a tag map by key, matching the live service.
///
/// Resolve a tag condition key against a stored tag map, deterministically.
///
/// The live service stores two tag keys that differ by more than ASCII case
/// (for example `mass` and `ma\u{00df}`) as distinct keys, and resolves a policy
/// key to the exact stored key when one matches exactly. ExtendDB mirrors that:
/// a byte-exact stored key wins; otherwise the key is resolved under `norm`
/// (Unicode case folding on the identity path, ASCII case on the trust path),
/// and when several stored keys normalize to the same string the smallest by
/// code point is chosen, so resolution is deterministic rather than depending on
/// `HashMap` iteration order.
///
/// `sub_key` is the original (un-normalized) tag sub-key from the policy.
fn tag_lookup<'a>(
    map: &'a HashMap<String, String>,
    sub_key: &str,
    norm: impl Fn(&str) -> String,
) -> Option<Vec<&'a str>> {
    if let Some(v) = map.get(sub_key) {
        return Some(vec![v.as_str()]);
    }
    let want = norm(sub_key);
    map.iter()
        .filter(|(k, _)| norm(k) == want)
        .min_by(|a, b| a.0.cmp(b.0))
        .map(|(_, v)| vec![v.as_str()])
}

/// Strip a tag prefix (`aws:PrincipalTag/`, `aws:RequestTag/`,
/// `aws:ResourceTag/`) from the front of `key`
/// ASCII-case-insensitively, returning the original (un-normalized) tag sub-key.
///
/// The prefix is ASCII, so the service (and ExtendDB) match it without regard to
/// ASCII case; the returned sub-key keeps its original bytes so `tag_lookup` can
/// prefer a byte-exact stored key.
fn strip_prefix_ci<'a>(key: &'a str, prefix: &str) -> Option<&'a str> {
    let head = key.get(..prefix.len())?;
    if head.eq_ignore_ascii_case(prefix) {
        key.get(prefix.len()..)
    } else {
        None
    }
}

/// Documented AWS global condition keys the live service populates for a
/// request from one of ExtendDB's callers but that this build cannot resolve to
/// the value the service would have. A statement using one fails closed: a
/// `Deny` blocks and an `Allow` does not grant, instead of the key being
/// treated as absent (where a negated operator on an absent single-valued key
/// would spuriously match).
///
/// This set is empty. ExtendDB resolves every global key the live service
/// populates for a signed IAM-user or assumed-role request, or an `AssumeRole`
/// call: the principal identity keys, `aws:userid`, the request time, region,
/// TLS state, source address, user agent, principal and resource account, and
/// the tag keys. Every other `aws:` global key is one the service leaves absent
/// for a standalone AWS account reached by a direct caller (the organization,
/// VPC-endpoint, federation, MFA, service-principal and cross-service keys), or
/// one the service does not recognize; the service treats both as absent.
/// ExtendDB does the same by not listing them here, so an unresolved key keeps
/// IAM absent-key semantics. The slice stays so a future global key the service
/// begins populating before ExtendDB resolves it can be made to fail closed by
/// listing it.
///
/// Two places read the set, through `is_unresolvable_key`. A condition fails
/// closed when its key is listed, or when one of its values names a listed key
/// through a `${key}` or `${key, 'default'}` variable in a `2012-10-17`
/// document under a string or ARN operator, where the value is expanded
/// (`condition::evaluate_condition_match`); a value that is not expanded
/// reads no key. A `Resource` or `NotResource` pattern whose variable names a
/// listed key fails closed in the same way
/// (`variables::resource_pattern_is_unresolvable`). In both, a default written
/// beside a listed key is not used, because the service would have a value
/// for the key.
const FAIL_CLOSED_GLOBAL_KEYS: &[&str] = &[];

/// Whether an unresolved condition key must fail closed for the context that
/// could not resolve it. Consulted only after `resolve_key` returned `None`.
///
/// A key fails closed only when it is on [`FAIL_CLOSED_GLOBAL_KEYS`] (currently
/// empty). Every other unresolved key, `aws:` global, `dynamodb:`,
/// `sts:` or a tag sub-key, keeps absent-key semantics: a genuinely absent key
/// does not match, and a negated operator on an absent single-valued key
/// matches, which is what the live service does for a key it does not populate.
#[must_use]
pub fn aws_key_is_unresolvable(key: &str) -> bool {
    let folded = super::casefold::case_fold(key);
    FAIL_CLOSED_GLOBAL_KEYS
        .iter()
        .any(|k| super::casefold::case_fold(k) == folded)
}

/// The request time as the pair (`aws:CurrentTime` as RFC 3339 UTC,
/// `aws:EpochTime` as whole seconds since the epoch).
#[must_use]
pub fn request_time_strings() -> (String, String) {
    let now = time::OffsetDateTime::now_utc();
    let iso = now
        .format(&time::format_description::well_known::Rfc3339)
        .unwrap_or_default();
    (iso, now.unix_timestamp().to_string())
}

/// Request parameters extracted from a `DynamoDB` operation for condition evaluation.
#[derive(Debug, Default)]
pub struct RequestParams {
    /// Partition key values being accessed (for `dynamodb:LeadingKeys`).
    /// `None` for table-level operations (`CreateTable`, etc.).
    pub leading_keys: Option<Vec<String>>,
    /// Attribute names being read/written (for `dynamodb:Attributes`).
    /// `None` when not applicable.
    pub attributes: Option<Vec<String>>,
    /// Whether the service leaves `dynamodb:Attributes` absent on this request
    /// as ExtendDB does, so that a bare negated operator over the absent key
    /// matches as it does in IAM. `true` for `SearchVectors`, which sets no
    /// value for the key on the service.
    pub attributes_absent_on_service: bool,
    /// The `dynamodb:Select` value, or `None` to leave the key absent. The
    /// server sets the request's `Select` parameter, or the value the
    /// operation uses when the request leaves it out.
    pub select: Option<String>,
    /// The `dynamodb:ReturnValues` value, set as `select` is.
    pub return_values: Option<String>,
    /// The `dynamodb:ReturnConsumedCapacity` value, set as `select` is.
    pub return_consumed_capacity: Option<String>,
    /// The enclosing operation for batch/transact sub-operations.
    pub enclosing_operation: Option<String>,
    /// `dynamodb:FullTableScan` for a request that is not a scan
    /// (`RequestContext::build` sets it to `true` for one). `None` leaves the
    /// key absent; a PartiQL read by key sets `false`.
    pub full_table_scan: Option<bool>,
    /// The caller ARN (`aws:PrincipalArn`), when known.
    pub principal_arn: Option<String>,
    /// The caller's account id (`aws:PrincipalAccount`), when known.
    pub principal_account: Option<String>,
    /// The server region (`aws:RequestedRegion`), when known.
    pub region: Option<String>,
    /// Whether the request arrived over TLS (`aws:SecureTransport`). The
    /// listener is entirely TLS or entirely plaintext, so this is a
    /// server-level value, not per-connection.
    pub secure_transport: bool,
    /// The caller principal type (`aws:PrincipalType`): `User` for an IAM user,
    /// `AssumedRole` for a role session.
    pub principal_type: Option<String>,
    /// The IAM user name (`aws:username`) for a user caller; `None` for a role
    /// session, where the service does not populate it.
    pub username: Option<String>,
    /// The caller's source IP (`aws:SourceIp`): the peer address of the
    /// connection the request arrived on. `None` when it could not be
    /// determined, where it keeps absent-key semantics.
    pub source_ip: Option<String>,
    /// The caller's `User-Agent` header (`aws:UserAgent`), when present.
    pub user_agent: Option<String>,
    /// The caller's principal unique id (`aws:userid`): an `AIDA...` id for a
    /// user, `<role-id>:<session-name>` for a role session.
    pub userid: Option<String>,
    /// The account that owns the target resource (`aws:ResourceAccount`). For
    /// ExtendDB this is the account in the resource ARN, which is the caller's
    /// account (ExtendDB resources are same-account).
    pub resource_account: Option<String>,
    /// The session issue time (`aws:TokenIssueTime`), RFC 3339 UTC, set only for
    /// a role-session caller. `None` for an IAM user, where the service leaves
    /// the key absent.
    pub token_issue_time: Option<String>,
    /// Whether the caller authenticated with MFA (`aws:MultiFactorAuthPresent`).
    /// The service populates this for a role session (`false` for a session
    /// assumed without MFA) and leaves it absent for an IAM user with long-term
    /// keys. `Some(false)` for a role session, `None` for an IAM user.
    pub multi_factor_auth_present: Option<bool>,
    /// The key prefix an `s3:ListBucket` evaluation lists under (`s3:prefix`).
    /// `None` for every other evaluation, where the key is absent.
    pub s3_prefix: Option<String>,
    /// The tags the request carries, for `aws:RequestTag/<key>`. `None` for an
    /// operation that carries no tag values, where the key is absent.
    pub request_tags: Option<HashMap<String, String>>,
    /// The tag keys the request names, for `aws:TagKeys`, in request order.
    /// `None` for an operation that names no tag key, where the key is absent.
    pub request_tag_keys: Option<Vec<String>>,
}

/// Context for evaluating conditions on `DynamoDB` operations.
///
/// Built by the server middleware before policy evaluation. Contains all
/// condition keys that IAM policies can reference for `DynamoDB` access control.
#[derive(Debug)]
pub struct RequestContext {
    /// Tags on the authenticated principal (`aws:PrincipalTag/*`).
    pub principal_tags: HashMap<String, String>,
    /// Tags on the target resource, resolved as `aws:ResourceTag/*`.
    pub resource_tags: HashMap<String, String>,
    /// Partition key values being accessed.
    pub leading_keys: Option<Vec<String>>,
    /// Attribute names being read/written.
    pub attributes: Option<Vec<String>>,
    /// Whether the service leaves `dynamodb:Attributes` absent on this
    /// request (see [`RequestParams::attributes_absent_on_service`]).
    pub attributes_absent_on_service: bool,
    /// The Select parameter value.
    pub select: Option<String>,
    /// The `ReturnValues` parameter value.
    pub return_values: Option<String>,
    /// The `ReturnConsumedCapacity` parameter value.
    pub return_consumed_capacity: Option<String>,
    /// Whether this is a Scan operation.
    pub full_table_scan: Option<bool>,
    /// The enclosing operation for batch/transact sub-operations.
    pub enclosing_operation: Option<String>,
    /// The caller ARN (`aws:PrincipalArn`), when known.
    pub principal_arn: Option<String>,
    /// The caller's account id (`aws:PrincipalAccount`), when known.
    pub principal_account: Option<String>,
    /// The server region (`aws:RequestedRegion`), when known.
    pub region: Option<String>,
    /// Whether the request arrived over TLS (`aws:SecureTransport`).
    pub secure_transport: bool,
    /// The caller principal type (`aws:PrincipalType`).
    pub principal_type: Option<String>,
    /// The IAM user name (`aws:username`) for a user caller; `None` for a role
    /// session.
    pub username: Option<String>,
    /// The caller's source IP (`aws:SourceIp`).
    pub source_ip: Option<String>,
    /// The caller's `User-Agent` header (`aws:UserAgent`).
    pub user_agent: Option<String>,
    /// The caller's principal unique id (`aws:userid`).
    pub userid: Option<String>,
    /// The target resource owner account (`aws:ResourceAccount`).
    pub resource_account: Option<String>,
    /// The session issue time (`aws:TokenIssueTime`) for a role-session caller;
    /// `None` for an IAM user (absent key).
    pub token_issue_time: Option<String>,
    /// Whether the caller authenticated with MFA (`aws:MultiFactorAuthPresent`):
    /// `Some(false)` for a role session assumed without MFA, `None` for an IAM
    /// user (absent key), matching the service.
    pub multi_factor_auth_present: Option<bool>,
    /// The key prefix of an `s3:ListBucket` evaluation (`s3:prefix`); `None`
    /// (absent key) for every other evaluation.
    pub s3_prefix: Option<String>,
    /// The request time formatted for `aws:CurrentTime` (RFC 3339 UTC).
    pub current_time: String,
    /// The request time formatted for `aws:EpochTime` (whole seconds).
    pub epoch_time: String,
    /// The tags the request carries, indexed by case-folded name and resolved
    /// as `aws:RequestTag/<key>`. `None` for an operation that carries no tag
    /// values, where the service leaves the key absent.
    pub request_tags: Option<RequestTagIndex>,
    /// The tag keys the request names, resolved as `aws:TagKeys`, in request
    /// order. `None` for an operation that names no tag key, where the service
    /// leaves the key absent.
    pub request_tag_keys: Option<Vec<String>>,
}

impl RequestContext {
    /// Build context for a `DynamoDB` operation.
    ///
    /// `principal_tags` and `resource_tags` come from the identity and target
    /// table respectively. `is_scan` should be true for Scan operations; for
    /// any other request `params.full_table_scan` gives the key.
    /// `params` carries operation-specific request parameters.
    #[must_use]
    pub fn build(
        principal_tags: HashMap<String, String>,
        resource_tags: HashMap<String, String>,
        is_scan: bool,
        params: RequestParams,
    ) -> Self {
        let (current_time, epoch_time) = request_time_strings();
        Self {
            principal_tags,
            resource_tags,
            leading_keys: params.leading_keys,
            attributes: params.attributes,
            attributes_absent_on_service: params.attributes_absent_on_service,
            select: params.select,
            return_values: params.return_values,
            return_consumed_capacity: params.return_consumed_capacity,
            full_table_scan: if is_scan {
                Some(true)
            } else {
                params.full_table_scan
            },
            enclosing_operation: params.enclosing_operation,
            principal_arn: params.principal_arn,
            principal_account: params.principal_account,
            region: params.region,
            secure_transport: params.secure_transport,
            principal_type: params.principal_type,
            username: params.username,
            source_ip: params.source_ip,
            user_agent: params.user_agent,
            userid: params.userid,
            resource_account: params.resource_account,
            token_issue_time: params.token_issue_time,
            multi_factor_auth_present: params.multi_factor_auth_present,
            s3_prefix: params.s3_prefix,
            current_time,
            epoch_time,
            // An operation that carries a tag set but an empty one populates
            // neither key: the service has no tag key to put in aws:TagKeys and
            // no value to put in aws:RequestTag/<key>, so both read absent.
            request_tags: RequestTagIndex::from_tags(params.request_tags),
            request_tag_keys: params.request_tag_keys.filter(|k| !k.is_empty()),
        }
    }
}

impl ConditionContext for RequestContext {
    fn resolve_key(&self, key: &str) -> Option<Vec<&str>> {
        // Condition key names are resolved under Unicode full case folding,
        // Tag keys are resolved deterministically: a byte-exact stored key
        // wins, else the smallest fold-matching stored key. The tag prefix is
        // ASCII and matched case-insensitively. Non-tag key names are matched
        // under Unicode full case folding, matching the live DynamoDB path.
        if let Some(sub) = strip_prefix_ci(key, "aws:PrincipalTag/") {
            tag_lookup(&self.principal_tags, sub, super::casefold::case_fold)
        } else if let Some(sub) = strip_prefix_ci(key, "aws:RequestTag/") {
            // The tags the request carries. The service populates this key for
            // the operations that take a tag set, from the tags in the request
            // body, and leaves it absent for every other operation. Resolved
            // from the same map the engine writes, so a statement gated on a
            // request tag reads the value the request would store. A request
            // naming the tag under several spellings that fold to one name
            // with differing values resolves to nothing here and is reported
            // by `is_unresolvable_key`, so the statement fails closed.
            match self.request_tag_values(sub) {
                RequestTagLookup::Value(v) => Some(vec![v]),
                RequestTagLookup::Absent | RequestTagLookup::Ambiguous => None,
            }
        } else if let Some(sub) = strip_prefix_ci(key, "aws:ResourceTag/") {
            // The service evaluates resource tags only as aws:ResourceTag/*,
            // resolved from the resource-tag map. dynamodb:ResourceTag/* is
            // left absent (it falls through to the match below and resolves to
            // None), matching the live service, which does not populate that
            // key.
            tag_lookup(&self.resource_tags, sub, super::casefold::case_fold)
        } else {
            match super::casefold::case_fold(key).as_str() {
                "dynamodb:leadingkeys" => self
                    .leading_keys
                    .as_ref()
                    .map(|v| v.iter().map(std::string::String::as_str).collect()),
                "dynamodb:attributes" => self
                    .attributes
                    .as_ref()
                    .map(|v| v.iter().map(std::string::String::as_str).collect()),
                "dynamodb:select" => self.select.as_deref().map(|v| vec![v]),
                "dynamodb:returnvalues" => self.return_values.as_deref().map(|v| vec![v]),
                "dynamodb:returnconsumedcapacity" => {
                    self.return_consumed_capacity.as_deref().map(|v| vec![v])
                }
                "dynamodb:fulltablescan" => self
                    .full_table_scan
                    .map(|v| vec![if v { "true" } else { "false" }]),
                "dynamodb:enclosingoperation" => {
                    self.enclosing_operation.as_deref().map(|v| vec![v])
                }
                "aws:principalarn" => self.principal_arn.as_deref().map(|v| vec![v]),
                "aws:principalaccount" => self.principal_account.as_deref().map(|v| vec![v]),
                "aws:requestedregion" => self.region.as_deref().map(|v| vec![v]),
                "aws:securetransport" => Some(vec![if self.secure_transport {
                    "true"
                } else {
                    "false"
                }]),
                "aws:currenttime" => Some(vec![self.current_time.as_str()]),
                "aws:epochtime" => Some(vec![self.epoch_time.as_str()]),
                "aws:principaltype" => self.principal_type.as_deref().map(|v| vec![v]),
                "aws:username" => self.username.as_deref().map(|v| vec![v]),
                "aws:sourceip" => self.source_ip.as_deref().map(|v| vec![v]),
                "aws:useragent" => self.user_agent.as_deref().map(|v| vec![v]),
                "aws:userid" => self.userid.as_deref().map(|v| vec![v]),
                "aws:resourceaccount" => self.resource_account.as_deref().map(|v| vec![v]),
                "aws:tokenissuetime" => self.token_issue_time.as_deref().map(|v| vec![v]),
                // The tag keys the request names, in request order. The service
                // populates this key for the operations that take a tag set and
                // leaves it absent for every other operation, and for a
                // tag-taking operation that names no key.
                "aws:tagkeys" => self
                    .request_tag_keys
                    .as_ref()
                    .map(|v| v.iter().map(std::string::String::as_str).collect()),
                // Populated for a role session (false for a session assumed
                // without MFA), absent for an IAM user, matching the service.
                "aws:multifactorauthpresent" => self
                    .multi_factor_auth_present
                    .map(|v| vec![if v { "true" } else { "false" }]),
                // ExtendDB is not an AWS service calling on a principal's behalf,
                // so these are always false, matching the service for a direct
                // caller.
                "aws:viaawsservice" => Some(vec!["false"]),
                "aws:principalisawsservice" => Some(vec!["false"]),
                // The listing prefix of an s3:ListBucket evaluation; absent for
                // every other evaluation.
                "s3:prefix" => self.s3_prefix.as_deref().map(|v| vec![v]),
                _ => None,
            }
        }
    }

    fn is_multivalued_key(&self, key: &str) -> bool {
        // Per the AWS DynamoDB service authorization reference these keys are
        // `ArrayOfString` (multivalued); all other DynamoDB keys and tag keys are
        // single-valued. Verified against real AWS IAM (BR-7085). `aws:TagKeys`
        // is multivalued for the same reason: it is the set of tag keys the
        // request names, and IAM answers a bare operator on it the way it
        // answers one on `dynamodb:LeadingKeys` (measured). Key names are
        // matched under Unicode full case folding, matching the service.
        let folded = super::casefold::case_fold(key);
        matches!(
            folded.as_str(),
            "dynamodb:leadingkeys" | "dynamodb:attributes" | "aws:tagkeys"
        )
    }

    fn is_unresolvable_key(&self, key: &str) -> bool {
        // A request tag key the request names under two or more spellings that
        // fold to one name and do not all carry one value cannot be read as one
        // value: the statement fails closed (a Deny blocks, an Allow does not
        // grant). Any other key is unresolvable only when it is listed in
        // FAIL_CLOSED_GLOBAL_KEYS, which is empty in this build, so every other
        // unresolved key, aws:PrincipalOrgID and aws:SourceIp among them, keeps
        // absent-key semantics. Keys resolved above never reach here.
        if let Some(sub) = strip_prefix_ci(key, "aws:RequestTag/") {
            return self.request_tag_values(sub) == RequestTagLookup::Ambiguous;
        }
        aws_key_is_unresolvable(key)
    }

    fn bare_negated_matches_absent_multivalued_key(&self, key: &str) -> bool {
        // IAM matches a bare negated operator on any absent multivalued key.
        // ExtendDB applies that to `aws:TagKeys`, which it populates on
        // exactly the three operations the AWS service authorization reference
        // lists it for (TagResource, UntagResource, CreateTable with Tags), so
        // its absence here is the service's absence. It applies it to
        // `dynamodb:Attributes` on a `SearchVectors`, where the service sets
        // no value for the key whatever the projection and the condition name
        // (measured 2026-11-21: a Deny gated on `Null` `true` refused every
        // search, a projected one included), and ExtendDB sets none either.
        // `dynamodb:LeadingKeys` is left absent on query shapes the extractor
        // cannot pin to a partition value, where the service populates it.
        // `dynamodb:Attributes` is otherwise absent only on a table that does
        // not exist, on a `GetItem`, transaction `Get` or `BatchGetItem` that
        // names no attribute outside its keys, a `Query` whose key condition
        // the key condition parser refuses and that names none elsewhere, and
        // a `Scan` that names none. On the service the key is present on a
        // `Scan` that names no attribute, and an Allow gated on a bare
        // `StringNotEquals` over it grants no `Scan` (measured 2026-11-01).
        // For those cases an absent key keeps the no-match rule, so an Allow
        // gated on a bare negated operator over them grants nothing.
        let key = super::casefold::case_fold(key);
        key == "aws:tagkeys" || (key == "dynamodb:attributes" && self.attributes_absent_on_service)
    }
}

/// Context for evaluating trust policy conditions during `AssumeRole`.
///
/// Trust policies can reference `aws:PrincipalTag/*`, `sts:ExternalId`, the
/// caller identity keys `aws:PrincipalArn` / `aws:PrincipalAccount` /
/// `aws:PrincipalType` / `aws:username`, the session-tag keys
/// `aws:RequestTag/*` / `aws:TagKeys`, and the request-wide keys
/// `aws:SecureTransport`, `aws:RequestedRegion`, `aws:CurrentTime`,
/// `aws:EpochTime`, `aws:ViaAWSService` and `aws:PrincipalIsAWSService`, all of
/// which this context resolves. Another key is reported as unresolvable (fail
/// closed) only when it is listed in `FAIL_CLOSED_GLOBAL_KEYS`, which is
/// empty in this build; every other key this context does not resolve, such
/// as `aws:PrincipalOrgID` or `aws:SourceIp`, keeps absent-key semantics.
/// `DynamoDB`-specific keys are not applicable.
#[derive(Debug)]
pub struct AssumeRoleContext {
    /// Tags on the calling principal.
    pub principal_tags: HashMap<String, String>,
    /// The external ID provided in the `AssumeRole` call (if any).
    pub external_id: Option<String>,
    /// The session name provided on the `AssumeRole` call
    /// (`sts:RoleSessionName`). STS populates this for every `AssumeRole`.
    pub session_name: Option<String>,
    /// The caller ARN (`aws:PrincipalArn`).
    pub principal_arn: String,
    /// The caller's account id (`aws:PrincipalAccount`), the account field of
    /// the caller ARN. `None` when the ARN has no account field.
    pub principal_account: Option<String>,
    /// Session tags passed on the call (`aws:RequestTag/*`, and their keys for
    /// `aws:TagKeys`).
    pub request_tags: HashMap<String, String>,
    /// The STS region (`aws:RequestedRegion`), when known.
    pub region: Option<String>,
    /// Whether the `AssumeRole` call arrived over TLS (`aws:SecureTransport`).
    pub secure_transport: bool,
    /// The calling principal's type (`aws:PrincipalType`): `User` for an IAM
    /// user, `AssumedRole` for a role session. `None` when it cannot be
    /// determined from the caller ARN (then it fails closed).
    pub principal_type: Option<String>,
    /// The calling IAM user's name (`aws:username`); `None` when the caller is
    /// not an IAM user (for example a role session), where it is absent.
    pub username: Option<String>,
    /// The caller's source IP (`aws:SourceIp`): the peer address of the
    /// `AssumeRole` connection, which is what STS records.
    pub source_ip: Option<String>,
    /// The caller's `User-Agent` header (`aws:UserAgent`) on the `AssumeRole`
    /// call.
    pub user_agent: Option<String>,
    /// The caller's principal unique id (`aws:userid`), derived from the caller
    /// ARN. `None` for a caller ARN that is neither a user nor an assumed-role
    /// session.
    pub userid: Option<String>,
    /// The account that owns the role being assumed (`aws:ResourceAccount`).
    pub resource_account: Option<String>,
    /// The request time formatted for `aws:CurrentTime` (RFC 3339 UTC).
    pub current_time: String,
    /// The request time formatted for `aws:EpochTime` (whole seconds).
    pub epoch_time: String,
}

impl ConditionContext for AssumeRoleContext {
    fn resolve_key(&self, key: &str) -> Option<Vec<&str>> {
        // The live AssumeRole trust path matches condition key names and tag
        // keys ASCII-case-insensitively only; unlike the DynamoDB request path
        // it does NOT apply Unicode case folding (measured: a key spelled with a
        // non-ASCII letter reads absent on live STS). Normalize with
        // `to_ascii_lowercase`, not `case_fold`.
        if let Some(sub) = strip_prefix_ci(key, "aws:PrincipalTag/") {
            tag_lookup(&self.principal_tags, sub, str::to_ascii_lowercase)
        } else if let Some(sub) = strip_prefix_ci(key, "aws:RequestTag/") {
            tag_lookup(&self.request_tags, sub, str::to_ascii_lowercase)
        } else {
            match key.to_ascii_lowercase().as_str() {
                "sts:externalid" => self.external_id.as_deref().map(|v| vec![v]),
                "sts:rolesessionname" => self.session_name.as_deref().map(|v| vec![v]),
                "aws:principalarn" => Some(vec![self.principal_arn.as_str()]),
                "aws:principalaccount" => self.principal_account.as_deref().map(|v| vec![v]),
                "aws:requestedregion" => self.region.as_deref().map(|v| vec![v]),
                "aws:securetransport" => Some(vec![if self.secure_transport {
                    "true"
                } else {
                    "false"
                }]),
                "aws:currenttime" => Some(vec![self.current_time.as_str()]),
                "aws:epochtime" => Some(vec![self.epoch_time.as_str()]),
                "aws:principaltype" => self.principal_type.as_deref().map(|v| vec![v]),
                "aws:username" => self.username.as_deref().map(|v| vec![v]),
                "aws:sourceip" => self.source_ip.as_deref().map(|v| vec![v]),
                "aws:useragent" => self.user_agent.as_deref().map(|v| vec![v]),
                "aws:userid" => self.userid.as_deref().map(|v| vec![v]),
                "aws:resourceaccount" => self.resource_account.as_deref().map(|v| vec![v]),
                "aws:viaawsservice" => Some(vec!["false"]),
                "aws:principalisawsservice" => Some(vec!["false"]),
                "aws:tagkeys" => {
                    if self.request_tags.is_empty() {
                        None
                    } else {
                        Some(self.request_tags.keys().map(String::as_str).collect())
                    }
                }
                _ => None,
            }
        }
    }

    fn is_multivalued_key(&self, key: &str) -> bool {
        // `aws:TagKeys` is the set of session-tag keys (`ArrayOfString`); every
        // other trust-policy key (`aws:PrincipalTag/*`, `aws:RequestTag/*`,
        // `sts:ExternalId`, `aws:PrincipalArn`, `aws:PrincipalAccount`) is
        // single-valued. Matched ASCII-case-insensitively, like the live trust
        // path (no Unicode folding).
        key.eq_ignore_ascii_case("aws:TagKeys")
    }

    fn is_unresolvable_key(&self, key: &str) -> bool {
        // Keys this context resolves (tags, external id, principal ARN and
        // account, region, secure transport, time, principal type, user name)
        // never reach here. Another key is unresolvable only when it is listed
        // in FAIL_CLOSED_GLOBAL_KEYS, which is empty in this build: a Deny gated
        // on a listed key fails closed and an Allow does not grant, and every
        // other unresolved key keeps absent-key semantics.
        aws_key_is_unresolvable(key)
    }
}

mod request_tags;

#[cfg(test)]
mod request_tag_tests;

#[cfg(test)]
mod tests {
    use super::*;

    /// Build an `AssumeRoleContext` for an IAM user caller with the given tags,
    /// external id and session tags, and the request-wide keys resolved.
    fn ar_ctx(
        principal_tags: HashMap<String, String>,
        external_id: Option<String>,
        request_tags: HashMap<String, String>,
    ) -> AssumeRoleContext {
        AssumeRoleContext {
            principal_tags,
            external_id,
            session_name: Some("probe".to_owned()),
            principal_arn: "arn:aws:iam::123456789012:user/alice".to_owned(),
            principal_account: Some("123456789012".to_owned()),
            request_tags,
            region: Some("us-east-1".to_owned()),
            secure_transport: true,
            principal_type: Some("User".to_owned()),
            username: Some("alice".to_owned()),
            source_ip: Some("203.0.113.9".to_owned()),
            user_agent: Some("aws-sdk-rust".to_owned()),
            userid: Some("AIDAEXAMPLEUSERID1234".to_owned()),
            resource_account: Some("123456789012".to_owned()),
            current_time: "2026-01-01T00:00:00Z".to_owned(),
            epoch_time: "1767225600".to_owned(),
        }
    }

    #[test]
    fn request_context_resolves_new_round3_keys() {
        let ctx = RequestContext::build(
            HashMap::new(),
            HashMap::new(),
            false,
            RequestParams {
                source_ip: Some("203.0.113.9".to_owned()),
                user_agent: Some("Botocore/1.0".to_owned()),
                userid: Some("AIDAEXAMPLEUSERID1234".to_owned()),
                resource_account: Some("123456789012".to_owned()),
                ..Default::default()
            },
        );
        assert_eq!(ctx.resolve_key("aws:SourceIp"), Some(vec!["203.0.113.9"]));
        assert_eq!(ctx.resolve_key("aws:UserAgent"), Some(vec!["Botocore/1.0"]));
        assert_eq!(
            ctx.resolve_key("aws:userid"),
            Some(vec!["AIDAEXAMPLEUSERID1234"])
        );
        assert_eq!(
            ctx.resolve_key("aws:ResourceAccount"),
            Some(vec!["123456789012"])
        );
        // Organization keys are absent for a standalone account, not
        // unresolvable: they return None and do not fail closed.
        assert_eq!(ctx.resolve_key("aws:PrincipalOrgID"), None);
        assert!(!ctx.is_unresolvable_key("aws:PrincipalOrgID"));
        assert!(!ctx.is_unresolvable_key("aws:PrincipalOrgPaths"));
    }

    #[test]
    fn request_context_token_issue_time_present_for_role_session_absent_for_user() {
        // A role session carries aws:TokenIssueTime (the session issue time).
        let role_ctx = RequestContext::build(
            HashMap::new(),
            HashMap::new(),
            false,
            RequestParams {
                token_issue_time: Some("2026-10-21T02:20:39Z".to_owned()),
                ..Default::default()
            },
        );
        assert_eq!(
            role_ctx.resolve_key("aws:TokenIssueTime"),
            Some(vec!["2026-10-21T02:20:39Z"])
        );
        // An IAM user leaves it absent: resolve_key returns None and the key is
        // not fail-closed (standard absent-key semantics apply).
        let user_ctx = RequestContext::build(
            HashMap::new(),
            HashMap::new(),
            false,
            RequestParams::default(),
        );
        assert_eq!(user_ctx.resolve_key("aws:TokenIssueTime"), None);
        assert!(!user_ctx.is_unresolvable_key("aws:TokenIssueTime"));
    }

    #[test]
    fn request_context_principal_tag() {
        let ctx = RequestContext::build(
            HashMap::from([("Department".to_owned(), "Eng".to_owned())]),
            HashMap::new(),
            false,
            RequestParams::default(),
        );
        assert_eq!(
            ctx.resolve_key("aws:PrincipalTag/Department"),
            Some(vec!["Eng"])
        );
        assert_eq!(ctx.resolve_key("aws:PrincipalTag/Missing"), None);
    }

    #[test]
    fn tag_lookup_fold_collision_is_deterministic_exact_wins() {
        // mass and ma\u{00df} both fold to "mass". The exact stored key must win
        // every time, and a non-exact fold-matching policy key must resolve to
        // the smallest stored key by code point, regardless of HashMap seed.
        let sharp = "ma\u{00df}";
        for _ in 0..64 {
            let mut m = HashMap::new();
            m.insert("mass".to_owned(), "A".to_owned());
            m.insert(sharp.to_owned(), "B".to_owned());
            // exact byte match wins
            assert_eq!(
                tag_lookup(&m, "mass", crate::policy::casefold::case_fold),
                Some(vec!["A"])
            );
            assert_eq!(
                tag_lookup(&m, sharp, crate::policy::casefold::case_fold),
                Some(vec!["B"])
            );
            // no exact: MASS folds to mass, matches both; smallest key "mass" wins
            assert_eq!(
                tag_lookup(&m, "MASS", crate::policy::casefold::case_fold),
                Some(vec!["A"])
            );
            // ASCII normalizer (trust path): "mass" exact wins; sharp s is not
            // folded to ss, so ma\u{00df} is a distinct key resolved exactly.
            assert_eq!(
                tag_lookup(&m, "mass", str::to_ascii_lowercase),
                Some(vec!["A"])
            );
            assert_eq!(
                tag_lookup(&m, sharp, str::to_ascii_lowercase),
                Some(vec!["B"])
            );
        }
    }

    #[test]
    fn request_context_resource_tag() {
        let ctx = RequestContext::build(
            HashMap::new(),
            HashMap::from([("Team".to_owned(), "Alpha".to_owned())]),
            false,
            RequestParams::default(),
        );
        assert_eq!(ctx.resolve_key("aws:ResourceTag/Team"), Some(vec!["Alpha"]));
        // dynamodb:ResourceTag/* is absent, as on the live service, so it keeps
        // absent-key semantics (StringEquals never matches, StringNotEquals
        // matches) and never fails closed.
        assert_eq!(ctx.resolve_key("dynamodb:ResourceTag/Team"), None);
        assert!(!ctx.is_unresolvable_key("dynamodb:ResourceTag/Team"));
    }

    #[test]
    fn request_context_mfa_present_for_role_session_absent_for_user() {
        // A role session carries aws:MultiFactorAuthPresent = false (assumed
        // without MFA); an IAM user leaves it absent (standard absent-key
        // semantics, not fail-closed).
        let role_ctx = RequestContext::build(
            HashMap::new(),
            HashMap::new(),
            false,
            RequestParams {
                multi_factor_auth_present: Some(false),
                ..Default::default()
            },
        );
        assert_eq!(
            role_ctx.resolve_key("aws:MultiFactorAuthPresent"),
            Some(vec!["false"])
        );
        // Case-insensitive on the key name too.
        assert_eq!(
            role_ctx.resolve_key("aws:multifactorauthpresent"),
            Some(vec!["false"])
        );
        let user_ctx = RequestContext::build(
            HashMap::new(),
            HashMap::new(),
            false,
            RequestParams::default(),
        );
        assert_eq!(user_ctx.resolve_key("aws:MultiFactorAuthPresent"), None);
        assert!(!user_ctx.is_unresolvable_key("aws:MultiFactorAuthPresent"));
    }

    #[test]
    fn request_context_tag_key_is_case_insensitive() {
        // The service resolves the tag key case-insensitively; the value stays
        // case-sensitive. Stored `Team`, policy names `team`.
        let ctx = RequestContext::build(
            HashMap::from([("Team".to_owned(), "contractors".to_owned())]),
            HashMap::from([("Env".to_owned(), "Prod".to_owned())]),
            false,
            RequestParams::default(),
        );
        assert_eq!(
            ctx.resolve_key("aws:PrincipalTag/team"),
            Some(vec!["contractors"])
        );
        assert_eq!(
            ctx.resolve_key("aws:PrincipalTag/TEAM"),
            Some(vec!["contractors"])
        );
        assert_eq!(ctx.resolve_key("aws:ResourceTag/env"), Some(vec!["Prod"]));
        // The value is not case-folded, only the key.
        assert_eq!(ctx.resolve_key("aws:PrincipalTag/missing"), None);
    }

    #[test]
    fn assume_role_context_tag_key_is_case_insensitive() {
        let ctx = ar_ctx(
            HashMap::from([("Team".to_owned(), "contractors".to_owned())]),
            None,
            HashMap::from([("Env".to_owned(), "prod".to_owned())]),
        );
        assert_eq!(
            ctx.resolve_key("aws:PrincipalTag/team"),
            Some(vec!["contractors"])
        );
        assert_eq!(ctx.resolve_key("aws:RequestTag/env"), Some(vec!["prod"]));
    }

    #[test]
    fn request_context_key_name_is_case_insensitive() {
        // The service resolves a condition key NAME regardless of case,
        // including the `aws:` prefix and the tag prefix. A miscased key must
        // resolve to the same value as its canonical form.
        let ctx = RequestContext::build(
            HashMap::from([("Team".to_owned(), "contractors".to_owned())]),
            HashMap::from([("Env".to_owned(), "prod".to_owned())]),
            false,
            RequestParams {
                source_ip: Some("203.0.113.9".to_owned()),
                secure_transport: true,
                principal_type: Some("User".to_owned()),
                leading_keys: Some(vec!["k1".to_owned()]),
                attributes: Some(vec!["pk".to_owned()]),
                ..Default::default()
            },
        );
        // Global keys in lower case and with an upper-cased prefix.
        assert_eq!(ctx.resolve_key("aws:securetransport"), Some(vec!["true"]));
        assert_eq!(ctx.resolve_key("AWS:SecureTransport"), Some(vec!["true"]));
        assert_eq!(ctx.resolve_key("aws:principaltype"), Some(vec!["User"]));
        assert_eq!(ctx.resolve_key("aws:sourceip"), Some(vec!["203.0.113.9"]));
        // dynamodb: keys in lower case, single- and multi-valued.
        assert_eq!(ctx.resolve_key("dynamodb:leadingkeys"), Some(vec!["k1"]));
        assert_eq!(ctx.resolve_key("dynamodb:attributes"), Some(vec!["pk"]));
        assert!(ctx.is_multivalued_key("dynamodb:leadingkeys"));
        assert!(ctx.is_multivalued_key("DYNAMODB:Attributes"));
        // Tag prefixes in lower/upper case; the sub-key case is already folded.
        assert_eq!(
            ctx.resolve_key("aws:principaltag/team"),
            Some(vec!["contractors"])
        );
        assert_eq!(ctx.resolve_key("aws:resourcetag/ENV"), Some(vec!["prod"]));
        // dynamodb:ResourceTag/* is absent in any case, as on the service.
        assert_eq!(ctx.resolve_key("dynamodb:resourcetag/env"), None);
    }

    #[test]
    fn request_context_key_name_unicode_case_folds() {
        // The service resolves a key name under Unicode full case folding.
        // Long s and Kelvin and the st ligature and sharp s fold to their ASCII
        // twins; the dotless and dotted i do NOT fold to i, matching the service
        // (measured).
        let ctx = RequestContext::build(
            HashMap::from([("class".to_owned(), "x".to_owned())]),
            HashMap::new(),
            false,
            RequestParams {
                secure_transport: true,
                principal_type: Some("User".to_owned()),
                region: Some("us-east-1".to_owned()),
                leading_keys: Some(vec!["k1".to_owned()]),
                ..Default::default()
            },
        );
        // long s (U+017F) in aws:SecureTran[s]port.
        assert_eq!(
            ctx.resolve_key("aws:SecureTran\u{017f}port"),
            Some(vec!["true"])
        );
        // st ligature (U+FB05) in aws:Reque[st]edRegion.
        assert_eq!(
            ctx.resolve_key("aws:Reque\u{fb05}edRegion"),
            Some(vec!["us-east-1"])
        );
        // Kelvin sign (U+212A) in dynamodb:Leading[k]eys.
        assert!(ctx.is_multivalued_key("dynamodb:Leading\u{212a}eys"));
        assert_eq!(
            ctx.resolve_key("dynamodb:Leading\u{212a}eys"),
            Some(vec!["k1"])
        );
        // sharp s (U+00DF) folds to ss in a tag key: cla[ß] matches stored class.
        assert_eq!(
            ctx.resolve_key("aws:PrincipalTag/cla\u{00df}"),
            Some(vec!["x"])
        );
        // dotless i (U+0131) does NOT fold to i: the key reads absent.
        assert_eq!(ctx.resolve_key("aws:Pr\u{0131}ncipalType"), None);
        // dotted I (U+0130) does NOT fold to i either.
        assert_eq!(ctx.resolve_key("aws:Pr\u{0130}ncipalType"), None);
    }

    #[test]
    fn assume_role_context_folds_ascii_only_not_unicode() {
        // The trust path matches ASCII-case-insensitively only; it does NOT
        // Unicode-fold, unlike the identity path. A key name or tag key spelled
        // with a non-ASCII letter that would fold to a resolvable ASCII key
        // reads as absent, matching live STS.
        let ctx = ar_ctx(
            HashMap::from([("class".to_owned(), "x".to_owned())]),
            Some("ext-123".to_owned()),
            HashMap::new(),
        );
        assert_eq!(ctx.resolve_key("STS:EXTERNALID"), Some(vec!["ext-123"]));
        assert_eq!(ctx.resolve_key("aws:PrincipalTag/CLASS"), Some(vec!["x"]));
        // Non-ASCII spellings do NOT resolve on the trust path.
        assert_eq!(ctx.resolve_key("sts:External\u{0131}d"), None);
        assert_eq!(ctx.resolve_key("aws:PrincipalTag/cla\u{00df}"), None);
        assert_eq!(ctx.resolve_key("aws:Reque\u{fb05}edRegion"), None);
    }

    #[test]
    fn assume_role_context_key_name_is_case_insensitive() {
        let ctx = ar_ctx(
            HashMap::from([("Team".to_owned(), "contractors".to_owned())]),
            Some("ext-123".to_owned()),
            HashMap::from([("env".to_owned(), "prod".to_owned())]),
        );
        assert_eq!(ctx.resolve_key("sts:externalid"), Some(vec!["ext-123"]));
        assert_eq!(ctx.resolve_key("STS:ExternalId"), Some(vec!["ext-123"]));
        assert_eq!(
            ctx.resolve_key("aws:principalarn"),
            Some(vec!["arn:aws:iam::123456789012:user/alice"])
        );
        assert_eq!(ctx.resolve_key("aws:requesttag/env"), Some(vec!["prod"]));
        assert_eq!(ctx.resolve_key("aws:tagkeys"), Some(vec!["env"]));
        assert!(ctx.is_multivalued_key("aws:tagkeys"));
    }

    #[test]
    fn request_context_leading_keys() {
        let ctx = RequestContext::build(
            HashMap::new(),
            HashMap::new(),
            false,
            RequestParams {
                leading_keys: Some(vec!["pk1".to_owned(), "pk2".to_owned()]),
                ..Default::default()
            },
        );
        assert_eq!(
            ctx.resolve_key("dynamodb:LeadingKeys"),
            Some(vec!["pk1", "pk2"])
        );
    }

    #[test]
    fn request_context_absent_key() {
        let ctx = RequestContext::build(
            HashMap::new(),
            HashMap::new(),
            false,
            RequestParams::default(),
        );
        assert_eq!(ctx.resolve_key("dynamodb:LeadingKeys"), None);
        assert_eq!(ctx.resolve_key("dynamodb:FullTableScan"), None);
    }

    #[test]
    fn request_context_full_table_scan() {
        let ctx = RequestContext::build(
            HashMap::new(),
            HashMap::new(),
            true,
            RequestParams::default(),
        );
        assert_eq!(
            ctx.resolve_key("dynamodb:FullTableScan"),
            Some(vec!["true"])
        );
    }

    #[test]
    fn request_context_full_table_scan_set_by_the_request() {
        // A PartiQL read by key carries "false" (measured 2026-11-03); a
        // request that sets nothing leaves the key absent unless it is a scan.
        let ctx = RequestContext::build(
            HashMap::new(),
            HashMap::new(),
            false,
            RequestParams {
                full_table_scan: Some(false),
                ..Default::default()
            },
        );
        assert_eq!(
            ctx.resolve_key("dynamodb:FullTableScan"),
            Some(vec!["false"])
        );
    }

    #[test]
    fn assume_role_context_external_id() {
        let ctx = ar_ctx(HashMap::new(), Some("ext-123".to_owned()), HashMap::new());
        assert_eq!(ctx.resolve_key("sts:ExternalId"), Some(vec!["ext-123"]));
        assert_eq!(ctx.resolve_key("dynamodb:LeadingKeys"), None);
    }

    #[test]
    fn assume_role_context_principal_arn_and_account() {
        let ctx = ar_ctx(HashMap::new(), None, HashMap::new());
        assert_eq!(
            ctx.resolve_key("aws:PrincipalArn"),
            Some(vec!["arn:aws:iam::123456789012:user/alice"])
        );
        assert_eq!(
            ctx.resolve_key("aws:PrincipalAccount"),
            Some(vec!["123456789012"])
        );
        // An organization key is absent for a standalone account, not
        // unresolvable: it returns None and keeps absent-key semantics.
        assert_eq!(ctx.resolve_key("aws:PrincipalOrgID"), None);
        assert!(!ctx.is_unresolvable_key("aws:PrincipalOrgID"));
        assert!(!ctx.is_unresolvable_key("sts:ExternalId"));
        assert!(!ctx.is_unresolvable_key("aws:PrincipalTag/team"));
    }

    #[test]
    fn assume_role_context_request_tags_and_tag_keys() {
        let ctx = ar_ctx(
            HashMap::new(),
            None,
            HashMap::from([("env".to_owned(), "prod".to_owned())]),
        );
        assert_eq!(ctx.resolve_key("aws:RequestTag/env"), Some(vec!["prod"]));
        assert_eq!(ctx.resolve_key("aws:RequestTag/missing"), None);
        assert_eq!(ctx.resolve_key("aws:TagKeys"), Some(vec!["env"]));
        assert!(ctx.is_multivalued_key("aws:TagKeys"));
        // With no session tags, aws:TagKeys is genuinely absent, not
        // unresolvable.
        let empty = ar_ctx(HashMap::new(), None, HashMap::new());
        assert_eq!(empty.resolve_key("aws:TagKeys"), None);
        assert!(!empty.is_unresolvable_key("aws:TagKeys"));
    }

    fn user_ctx() -> RequestContext {
        RequestContext::build(
            HashMap::new(),
            HashMap::from([("env".to_owned(), "prod".to_owned())]),
            false,
            RequestParams {
                principal_arn: Some("arn:aws:iam::123456789012:user/alice".to_owned()),
                principal_account: Some("123456789012".to_owned()),
                region: Some("us-east-1".to_owned()),
                secure_transport: true,
                principal_type: Some("User".to_owned()),
                username: Some("alice".to_owned()),
                ..Default::default()
            },
        )
    }

    #[test]
    fn request_context_resolves_request_wide_keys() {
        let ctx = user_ctx();
        assert_eq!(
            ctx.resolve_key("aws:RequestedRegion"),
            Some(vec!["us-east-1"])
        );
        assert_eq!(ctx.resolve_key("aws:SecureTransport"), Some(vec!["true"]));
        assert_eq!(ctx.resolve_key("aws:PrincipalType"), Some(vec!["User"]));
        assert_eq!(ctx.resolve_key("aws:username"), Some(vec!["alice"]));
        assert_eq!(ctx.resolve_key("aws:ViaAWSService"), Some(vec!["false"]));
        assert_eq!(
            ctx.resolve_key("aws:PrincipalIsAWSService"),
            Some(vec!["false"])
        );
        // Time keys are populated (non-empty).
        assert!(
            ctx.resolve_key("aws:CurrentTime")
                .is_some_and(|v| !v[0].is_empty())
        );
        assert!(
            ctx.resolve_key("aws:EpochTime")
                .is_some_and(|v| !v[0].is_empty())
        );
        // aws:ResourceTag/* resolves from the resource-tag map, case-insensitive key.
        assert_eq!(ctx.resolve_key("aws:ResourceTag/env"), Some(vec!["prod"]));
        assert_eq!(ctx.resolve_key("aws:ResourceTag/ENV"), Some(vec!["prod"]));
        assert_eq!(ctx.resolve_key("aws:ResourceTag/missing"), None);
    }

    #[test]
    fn request_context_secure_transport_false_when_plaintext() {
        let ctx = RequestContext::build(
            HashMap::new(),
            HashMap::new(),
            false,
            RequestParams {
                secure_transport: false,
                ..Default::default()
            },
        );
        assert_eq!(ctx.resolve_key("aws:SecureTransport"), Some(vec!["false"]));
    }

    #[test]
    fn request_context_role_session_username_is_absent_not_unresolvable() {
        // A role session has no user name; the service leaves aws:username
        // absent, so it keeps absent-key semantics rather than failing closed.
        let ctx = RequestContext::build(
            HashMap::new(),
            HashMap::new(),
            false,
            RequestParams {
                principal_type: Some("AssumedRole".to_owned()),
                username: None,
                ..Default::default()
            },
        );
        assert_eq!(
            ctx.resolve_key("aws:PrincipalType"),
            Some(vec!["AssumedRole"])
        );
        assert_eq!(ctx.resolve_key("aws:username"), None);
        assert!(!ctx.is_unresolvable_key("aws:username"));
    }

    #[test]
    fn no_documented_global_key_fails_closed_after_round3() {
        // The fail-closed set is empty. Every aws: global key is either resolved
        // by the context or kept absent (absent-key semantics), matching the
        // service; none is reported unresolvable. This includes the keys round
        // two failed closed on (the organization keys, aws:userid, aws:SourceIp,
        // aws:UserAgent), the keys the service leaves absent for a direct caller,
        // an unknown key, tag sub-keys and non-aws: keys.
        for k in [
            "aws:PrincipalOrgID",
            "aws:PrincipalOrgPaths",
            "aws:ResourceOrgID",
            "aws:ResourceOrgPaths",
            "aws:SourceOrgID",
            "aws:SourceOrgPaths",
            "aws:userid",
            "aws:SourceIp",
            "aws:UserAgent",
            "aws:ResourceAccount",
            "aws:MultiFactorAuthPresent",
            "aws:MultiFactorAuthAge",
            "aws:TokenIssueTime",
            "aws:SourceVpc",
            "aws:SourceVpce",
            "aws:VpcSourceIp",
            "aws:FederatedProvider",
            "aws:PrincipalServiceName",
            "aws:NoSuchGlobalKey",
            "aws:PrincipalTag/team",
            "aws:RequestTag/env",
            "aws:ResourceTag/env",
            "dynamodb:LeadingKeys",
            "sts:ExternalId",
        ] {
            assert!(!aws_key_is_unresolvable(k), "{k} must not fail closed");
        }
    }
}
