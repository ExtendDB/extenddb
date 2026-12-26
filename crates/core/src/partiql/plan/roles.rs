// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! What each condition of a WHERE clause is to the key reading.

use super::{KeyNames, SortCondition};
use crate::partiql::ast::{BooleanComparison, CompareOp, Operand, Path, WhereExpr};

/// What one condition of a disjunct is to the key reading.
#[derive(Debug, Clone, Copy, PartialEq)]
pub(super) enum Role<'a> {
    /// An equality of the partition key with a value.
    Partition(&'a Operand),
    /// The comparison with a boolean that key conditions of the disjunct are
    /// under (see `split`). It adds no condition of its own.
    Compared(BooleanComparison),
    /// A key condition on the sort key.
    Sort(SortCondition<'a>),
    /// Any other predicate on a key attribute.
    OnKey,
    /// A key attribute compared with another attribute by an operator that
    /// makes no key condition with a value in its place (`pk < a`, `sk <>
    /// a`): a predicate on the key, as `OnKey` is. A keyed read took it as a
    /// filter before, and `dynamodb:LeadingKeys` still does (see
    /// `WhereAnalysis::scan_partitions`).
    OnKeyAndPath,
    /// A key attribute compared with something that is not a value.
    KeyAndPath(&'a str),
    /// A condition on another attribute with a key attribute after it (`a =
    /// sk`, `a IN [sk]`, `contains(a, sk)`), which stays in the filter and
    /// does not split an OR.
    PathAndKey(&'a str),
    /// A path into a key attribute.
    IntoKey(&'a str),
    /// A condition on other attributes.
    Filter,
}

impl Role<'_> {
    /// Whether an OR with this condition on either side is split.
    pub(super) fn splits(self) -> bool {
        !matches!(self, Role::PathAndKey(_) | Role::IntoKey(_) | Role::Filter)
    }
}

/// The role of one condition (not an AND).
pub(super) fn role<'a>(expr: &'a WhereExpr, keys: KeyNames<'_>) -> Role<'a> {
    match expr {
        WhereExpr::Compare(l, op, r) => {
            if let Some(key) = bare_key(l, keys)
                && is_value(r)
            {
                return key_comparison(key, *op, r, keys);
            }
            if let Some(key) = bare_key(r, keys)
                && is_value(l)
            {
                return key_comparison(key, mirror(*op), l, keys);
            }
            let scan = bare_key(l, keys)
                .is_some_and(|key| matches!(key_comparison(key, *op, r, keys), Role::OnKey));
            comparison_role(&[l, r], scan, keys)
        }
        WhereExpr::Between(v, low, high) => {
            if let Some(key) = size_of_key(&[v, low, high], keys) {
                return Role::PathAndKey(key);
            }
            match bare_key(v, keys) {
                Some(key) if is_value(low) && is_value(high) => {
                    if Some(key) == keys.sort {
                        Role::Sort(SortCondition::Between(low, high))
                    } else {
                        Role::OnKey
                    }
                }
                key => comparison_role(&[v, low, high], key == Some(keys.partition), keys),
            }
        }
        WhereExpr::BeginsWith(v, prefix) => match bare_key(v, keys) {
            Some(key) if is_value(prefix) => {
                if Some(key) == keys.sort {
                    Role::Sort(SortCondition::BeginsWith(prefix))
                } else {
                    Role::OnKey
                }
            }
            key => comparison_role(&[v, prefix], key == Some(keys.partition), keys),
        },
        // An IN on a key attribute with values only is split into one
        // equality per value before a role is asked for. With a path in the
        // list it is one more predicate on the key (measured 2026-11-02:
        // `pk = 'a' AND sk IN [a]` runs).
        WhereExpr::In(v, items) => {
            let operands: Vec<&Operand> = std::iter::once(v).chain(items).collect();
            if let Some(key) = size_of_key(&operands, keys) {
                return Role::PathAndKey(key);
            }
            // The one measured exception to a bare key keeping its role: a
            // list of one that holds `size` of that same key, bare
            // (`sk IN [size(sk)]` is refused as a filter on sk, measured
            // 2026-12-16; `sk IN ['a', size(sk)]` runs). Any other list of
            // one keeps the role of the key, as on main.
            if let Some(key) = bare_key(v, keys)
                && let [Operand::Function(name, args)] = items.as_slice()
                && name == "size"
                && let [arg] = args.as_slice()
                && bare_key(arg, keys) == Some(key)
            {
                return Role::PathAndKey(key);
            }
            if bare_key(v, keys).is_some() {
                return Role::OnKey;
            }
            comparison_role(&operands, false, keys)
        }
        // `contains` with another attribute or a function of one first tests
        // that operand, and a key attribute after it is named as for `samesk
        // = sk` or `size(a) = sk` (measured 2026-12-18 beside `pk = 'p'`:
        // `contains(samesk, sk)`, alone and in `(a = b OR contains(samesk,
        // sk))`, and `contains(size(a), sk)` name sk in the filter refusal,
        // `contains(samesk, pk)` names pk, and `(a = b OR contains(size(a),
        // sk))` is refused as overlapping; on a global index, `gk = 'g' AND
        // contains(pk, gs)` names gs). With a value or a key attribute first
        // it is a predicate on the key (`contains('r1x', sk)` and
        // `contains(sk, samesk)` run as scans).
        WhereExpr::Contains(v, operand)
            if !is_value(v)
                && operand_key(v, keys).is_none()
                && operand_path_into_key(v, keys).is_none() =>
        {
            comparison_role(&[v, operand], false, keys)
        }
        // A NOT over an AND or an OR is not read for key conditions: it stays
        // in the disjunct's filter (measured 2026-11-02: `pk = 'a' AND NOT
        // (sk = 'x' AND a = 1) OR pk = 'a' AND sk = 'y'` is refused as
        // overlapping, so its first disjunct reads partition 'a' by key). A
        // path into a key attribute under it gets the refusal a key compared
        // with a path gets (measured 2026-11-02: `pk = 'a' AND NOT (sk.q = 1
        // AND n = 1)` names sk in the filter refusal). See [`named_key`] for
        // the key it names.
        WhereExpr::Not(_) => negation_role(expr, keys),
        // A comparison with a boolean that keeps the condition is the
        // condition, and one that negates it is read as a NOT. A key
        // condition compared with a boolean is read by `split` before a role
        // is asked for.
        WhereExpr::ComparedWithBoolean(inner, comparison) => {
            if comparison.negates() {
                negation_role(expr, keys)
            } else {
                role(inner, keys)
            }
        }
        // An OR with one condition anywhere in it that tests another attribute
        // with a key attribute after it, and nothing that splits it, is kept
        // whole by `split` and stays in the disjunct's filter. The refusal
        // names the key as for a NOT over an AND or an OR, or is the refusal
        // of a path into a key when the OR reads one (measured 2026-12-12:
        // beside `pk = 'p'`, `(a = b OR samesk = sk)` names sk and `(a = b OR
        // samepk = pk)` names pk; `gk = 'g' AND (gs.x = 's1' OR samegs = gs)`
        // on an index gets the refusal of a path into gs). An OR that also
        // holds a `Role::OnKey` condition is read as before, and its disjunct
        // is a scan. `split` keeps such an OR whole only when that condition
        // is under a NOT: any other predicate on a key attribute splits it
        // (measured 2026-12-12: `pk = 'p' AND (NOT begins_with(sk, 1) OR
        // samesk = sk)` gets the operand type refusal of begins_with, and `pk
        // = 'p' AND (samesk = sk OR pk < samesk)` returns p/r1 and p/r2). An
        // OR compared with true or false still reaches this arm whole, through
        // `first_path_into_key`, which asks the role of the comparison as one
        // condition. Such an OR that holds `sk <> a`, `a = sk` and `sk.x = 1`
        // gets the refusal of a path into sk here, where DynamoDB names sk in
        // the filter (measured 2026-12-13: `pk = 'p' AND (sk <> a OR sk.x = 1
        // OR a = sk) = true`).
        WhereExpr::Or(..) => match named_key(expr, keys) {
            Some(key) if kept_whole(expr, keys) => {
                path_into_key(expr, keys).map_or(Role::KeyAndPath(key), Role::IntoKey)
            }
            _ => other_role(expr, keys),
        },
        other => other_role(other, keys),
    }
}

/// What `pick` takes from the role of the first condition of `expr`, in
/// statement order, that it takes anything from. The walk goes through AND
/// and OR only, with its own stack, and asks each other condition its role.
pub(super) fn first_role<'a, T>(
    expr: &'a WhereExpr,
    keys: KeyNames<'_>,
    mut pick: impl FnMut(Role<'a>) -> Option<T>,
) -> Option<T> {
    let mut pending = vec![expr];
    while let Some(expr) = pending.pop() {
        match expr {
            WhereExpr::And(a, b) | WhereExpr::Or(a, b) => {
                pending.push(b);
                pending.push(a);
            }
            condition => {
                if let Some(key) = pick(role(condition, keys)) {
                    return Some(key);
                }
            }
        }
    }
    None
}

/// Whether an OR holds, through AND and OR, a condition with a key attribute
/// after another attribute (`Role::PathAndKey`) and no `Role::OnKey`
/// condition. One walk asks each condition its role once: an OR nested
/// in it as `(...) = true` is asked again at each level, and two walks would
/// double the cost with each level.
fn kept_whole(expr: &WhereExpr, keys: KeyNames<'_>) -> bool {
    let mut path_and_key = false;
    let on_key = first_role(expr, keys, |role| {
        path_and_key |= matches!(role, Role::PathAndKey(_));
        matches!(role, Role::OnKey).then_some(())
    });
    path_and_key && on_key.is_none()
}

/// Whether a condition is a key condition, or an AND of key conditions: an
/// equality of the partition key with a value, or a key condition on the
/// sort key.
pub(super) fn is_key_condition(expr: &WhereExpr, keys: KeyNames<'_>) -> bool {
    let mut pending = vec![expr];
    while let Some(expr) = pending.pop() {
        match expr {
            WhereExpr::And(a, b) => {
                pending.push(a);
                pending.push(b);
            }
            other => {
                if !matches!(role(other, keys), Role::Partition(_) | Role::Sort(_)) {
                    return false;
                }
            }
        }
    }
    true
}

/// The role of a negated condition: a NOT over an AND or an OR stays in
/// the filter (see [`role`]), and any other is read as what it holds.
fn negation_role<'a>(expr: &'a WhereExpr, keys: KeyNames<'_>) -> Role<'a> {
    if matches!(
        expr.without_nots().1,
        WhereExpr::And(..) | WhereExpr::Or(..)
    ) {
        match named_key(expr, keys) {
            Some(key) => Role::KeyAndPath(key),
            None => Role::Filter,
        }
    } else if let Some(key) = negated_size_key(expr.without_nots().1, keys) {
        // The NOT forms of `size(<key>) IN` and `BETWEEN` are a filter on the
        // key too, as without the NOT (see [`size_of_key`]).
        Role::PathAndKey(key)
    } else {
        other_role(expr, keys)
    }
}

/// The key a `size(<key>)` names in an IN or BETWEEN.
fn negated_size_key<'a>(expr: &'a WhereExpr, keys: KeyNames<'_>) -> Option<&'a str> {
    match expr {
        WhereExpr::Between(v, low, high) => size_of_key(&[v, low, high], keys),
        WhereExpr::In(v, items) => {
            size_of_key(&std::iter::once(v).chain(items).collect::<Vec<_>>(), keys)
        }
        _ => None,
    }
}

/// The role of a condition that is no key condition: a predicate on a key
/// attribute, a path into one, or a filter.
fn other_role<'a>(expr: &'a WhereExpr, keys: KeyNames<'_>) -> Role<'a> {
    if mentions_key(expr, keys) {
        Role::OnKey
    } else if let Some(key) = path_into_key(expr, keys) {
        Role::IntoKey(key)
    } else {
        Role::Filter
    }
}

/// A comparison of `key` with a value, the key on the left.
pub(super) fn key_comparison<'a>(
    key: &str,
    op: CompareOp,
    value: &'a Operand,
    keys: KeyNames<'_>,
) -> Role<'a> {
    if key == keys.partition {
        if op == CompareOp::Eq {
            Role::Partition(value)
        } else {
            Role::OnKey
        }
    } else if op == CompareOp::Ne {
        Role::OnKey
    } else {
        Role::Sort(SortCondition::Compare(op, value))
    }
}

/// The role of a comparison that is not a key compared with values. The
/// comparison tests its first operand. `scan` is whether that operand is a
/// key attribute that the comparison, with values for its other operands,
/// would test with no key condition (`pk < 1`, `sk <> 1`, `begins_with(pk,
/// 'x')`).
///
/// Measured 2026-12-12 beside `pk = 'p'`: with attributes for some of those
/// operands (`pk < a`, `sk <> a`, `pk < sk`, `pk BETWEEN a AND 'z'`) it is a
/// predicate on the key, and with a function of one (`sk <> size(a)`) or an
/// operator of a key condition (`sk > a`, `pk = a`) the key stays in the
/// filter. With another attribute tested (`a <> sk`, `a BETWEEN sk AND 'z'`,
/// `a IN [sk]`) the condition is on that attribute and names the key. Of two
/// keys it names the one [`named_key`] would (measured 2026-12-13: `a
/// BETWEEN pk AND sk` and `a IN [pk, sk]` name sk).
fn comparison_role<'a>(operands: &[&'a Operand], scan: bool, keys: KeyNames<'_>) -> Role<'a> {
    if let Some(key) = keys.named(operands.iter().filter_map(|op| bare_key(op, keys))) {
        if scan
            && operands
                .iter()
                .all(|op| is_value(op) || is_attribute(op, keys))
        {
            return Role::OnKeyAndPath;
        }
        return match operands.first() {
            Some(Operand::Path(path)) if !keys.is_key(&path.root) => Role::PathAndKey(key),
            _ => Role::KeyAndPath(key),
        };
    }
    if operands.iter().any(|op| operand_key(op, keys).is_some()) {
        return Role::OnKey;
    }
    match operands
        .iter()
        .find_map(|op| operand_path_into_key(op, keys))
    {
        Some(key) => Role::IntoKey(key),
        None => Role::Filter,
    }
}

/// The comparison with its two sides swapped: `1 < sk` is `sk > 1`.
fn mirror(op: CompareOp) -> CompareOp {
    match op {
        CompareOp::Eq => CompareOp::Eq,
        CompareOp::Ne => CompareOp::Ne,
        CompareOp::Lt => CompareOp::Gt,
        CompareOp::Le => CompareOp::Ge,
        CompareOp::Gt => CompareOp::Lt,
        CompareOp::Ge => CompareOp::Le,
    }
}

/// The key attribute a `size` call among `operands` takes as its argument
/// (measured 2026-12-07 on #1673: `size(sk) IN [1]` and `size(sk) BETWEEN 1
/// AND 1` are refused as a filter on a key, `size(sk) = 1` runs).
///
/// Measured 2026-12-24 beside `pk = 'p0'`: a bare key attribute as the first
/// operand keeps its role, and the call is not asked about (`sk IN ['a',
/// size(sk)]`, `sk NOT IN [size(sk)]` and `sk NOT BETWEEN size(sk) AND 'z'`
/// run, `sk BETWEEN size(pk) AND 'z'` names sk). A call with more or fewer
/// than one argument is the operand count refusal of the service, which is
/// answered before this one (`a IN [size(sk, 1)]`).
fn size_of_key<'a>(operands: &[&'a Operand], keys: KeyNames<'_>) -> Option<&'a str> {
    // A path into a key as the first operand keeps the path-into-key text
    // (measured 2026-12-16: `sk.x IN [1]`), as a bare key keeps its role.
    if operands
        .first()
        .is_some_and(|v| matches!(v, Operand::Path(p) if keys.is_key(&p.root)))
    {
        return None;
    }
    // The operand count refusal is answered before the key refusal.
    if operands
        .iter()
        .any(|op| matches!(op, Operand::Function(name, args) if name == "size" && args.len() != 1))
    {
        return None;
    }
    operands.iter().find_map(|op| match op {
        Operand::Function(name, args) if name == "size" && args.len() == 1 => match &args[0] {
            // A path into a key names the key too (measured 2026-12-16:
            // `size(sk.x) IN [1]` and `size(sk[0]) IN [1]`).
            Operand::Path(path) if keys.is_key(&path.root) => Some(path.root.as_str()),
            _ => None,
        },
        _ => None,
    })
}

/// The key attribute an operand names as a bare path.
pub(super) fn bare_key<'a>(op: &'a Operand, keys: KeyNames<'_>) -> Option<&'a str> {
    simple_path(op).filter(|name| keys.is_key(name))
}

/// The attribute name when the operand is a bare attribute path, else `None`.
fn simple_path(op: &Operand) -> Option<&str> {
    match op {
        Operand::Path(Path { root, steps }) if steps.is_empty() => Some(root.as_str()),
        _ => None,
    }
}

pub(super) fn is_value(op: &Operand) -> bool {
    matches!(op, Operand::Literal(_) | Operand::Parameter(_))
}

/// Whether the operand is an attribute, or a path into one, other than a
/// path into a key attribute of the target or of its table (measured
/// 2026-12-13 on an index keyed on gk and gs of a table keyed on pk and sk:
/// `gk = 'g' AND gk < pk.x` and `gs <> sk.x` are refused).
fn is_attribute(op: &Operand, keys: KeyNames<'_>) -> bool {
    matches!(op, Operand::Path(path)
        if path.steps.is_empty() || !(keys.is_key(&path.root) || keys.is_table_key(&path.root)))
}

/// The key attribute of the first path into one in the operand.
fn operand_path_into_key<'a>(op: &'a Operand, keys: KeyNames<'_>) -> Option<&'a str> {
    match op {
        Operand::Path(path) if !path.steps.is_empty() && keys.is_key(&path.root) => {
            Some(path.root.as_str())
        }
        Operand::Function(_, args) => args.iter().find_map(|a| operand_path_into_key(a, keys)),
        Operand::Arith(l, _, r) => {
            operand_path_into_key(l, keys).or_else(|| operand_path_into_key(r, keys))
        }
        _ => None,
    }
}

/// What a condition tests: an operand, or the path of an `IS [NOT] MISSING`.
enum Leaf<'a> {
    Operand(&'a Operand),
    Missing(&'a Path),
}

/// The leaves of a condition, left to right. An explicit stack keeps a run
/// of NOTs and a long AND or OR chain off the call stack.
fn leaves(expr: &WhereExpr) -> Vec<Leaf<'_>> {
    let mut out = Vec::new();
    let mut pending = vec![expr];
    while let Some(expr) = pending.pop() {
        match expr {
            WhereExpr::Compare(a, _, b)
            | WhereExpr::BeginsWith(a, b)
            | WhereExpr::Contains(a, b)
            | WhereExpr::AttributeType(a, b) => {
                out.push(Leaf::Operand(a));
                out.push(Leaf::Operand(b));
            }
            WhereExpr::Between(v, low, high) => {
                out.extend([v, low, high].map(Leaf::Operand));
            }
            WhereExpr::In(v, items) => {
                out.push(Leaf::Operand(v));
                out.extend(items.iter().map(Leaf::Operand));
            }
            WhereExpr::Function(_, args) => out.extend(args.iter().map(Leaf::Operand)),
            WhereExpr::IsMissing(path, _) => out.push(Leaf::Missing(path)),
            WhereExpr::IsType(operand, ..) => out.push(Leaf::Operand(operand)),
            WhereExpr::And(a, b) | WhereExpr::Or(a, b) => {
                pending.push(b);
                pending.push(a);
            }
            WhereExpr::Not(inner) | WhereExpr::ComparedWithBoolean(inner, _) => pending.push(inner),
        }
    }
    out
}

/// Whether a condition tests a key attribute itself anywhere.
fn mentions_key(expr: &WhereExpr, keys: KeyNames<'_>) -> bool {
    first_key(expr, keys).is_some()
}

/// The first key attribute a condition tests itself, left to right.
fn first_key<'a>(expr: &'a WhereExpr, keys: KeyNames<'_>) -> Option<&'a str> {
    leaves(expr).into_iter().find_map(|leaf| match leaf {
        Leaf::Operand(op) => operand_key(op, keys),
        Leaf::Missing(path) => path.as_simple().filter(|name| keys.is_key(name)),
    })
}

/// Whether a call other than `size` that a condition tests as an operand
/// holds a key attribute as an argument (see `plan::call_operand_names_key`).
pub(super) fn call_operand_names_key(expr: &WhereExpr, keys: KeyNames<'_>) -> bool {
    leaves(expr).into_iter().any(|leaf| match leaf {
        Leaf::Operand(op @ Operand::Function(name, _)) => {
            name != "size" && operand_key(op, keys).is_some()
        }
        _ => false,
    })
}

/// The first key attribute an operand is or holds as a function's argument.
fn operand_key<'a>(op: &'a Operand, keys: KeyNames<'_>) -> Option<&'a str> {
    match op {
        Operand::Path(_) => bare_key(op, keys),
        Operand::Function(_, args) => args.iter().find_map(|a| operand_key(a, keys)),
        Operand::Arith(l, _, r) => operand_key(l, keys).or_else(|| operand_key(r, keys)),
        Operand::Literal(_) | Operand::Parameter(_) => None,
    }
}

/// The key attribute the filter refusal of a NOT over an AND or an OR names,
/// of those it names itself or as the root of a path (see
/// [`KeyNames::named`]; measured 2026-11-02: `pk = 'a' AND NOT (sk.q = 1 AND
/// pk = b)` and `pk = 'a' AND NOT (pk = b AND sk.q = 1)` name sk).
fn named_key<'a>(expr: &'a WhereExpr, keys: KeyNames<'_>) -> Option<&'a str> {
    let mut named = Vec::new();
    for leaf in leaves(expr) {
        match leaf {
            Leaf::Operand(op) => key_roots(op, keys, &mut named),
            Leaf::Missing(path) if keys.is_key(&path.root) => named.push(path.root.as_str()),
            Leaf::Missing(_) => {}
        }
    }
    keys.named(named.into_iter())
}

/// Every key attribute an operand names, itself or as the root of a path.
fn key_roots<'a>(op: &'a Operand, keys: KeyNames<'_>, out: &mut Vec<&'a str>) {
    match op {
        Operand::Path(path) if keys.is_key(&path.root) => out.push(path.root.as_str()),
        Operand::Function(_, args) => {
            for arg in args {
                key_roots(arg, keys, out);
            }
        }
        Operand::Arith(l, _, r) => {
            key_roots(l, keys, out);
            key_roots(r, keys, out);
        }
        Operand::Path(_) | Operand::Literal(_) | Operand::Parameter(_) => {}
    }
}

/// The key attribute of a condition that tests a path into one against
/// values alone (see `plan::path_tested_against_values`).
pub(super) fn value_test_of_path_into_key<'a>(
    expr: &'a WhereExpr,
    keys: KeyNames<'_>,
) -> Option<&'a str> {
    let into_key = |op: &'a Operand| match op {
        Operand::Path(path) if !path.steps.is_empty() && keys.is_key(&path.root) => {
            Some(path.root.as_str())
        }
        _ => None,
    };
    match expr {
        WhereExpr::Compare(l, _, r) => into_key(l)
            .filter(|_| is_value(r))
            .or_else(|| into_key(r).filter(|_| is_value(l))),
        WhereExpr::Between(v, low, high) => into_key(v).filter(|_| is_value(low) && is_value(high)),
        WhereExpr::In(v, items) => into_key(v).filter(|_| items.iter().all(is_value)),
        WhereExpr::BeginsWith(a, b)
        | WhereExpr::Contains(a, b)
        | WhereExpr::AttributeType(a, b) => into_key(a).filter(|_| is_value(b)),
        WhereExpr::IsType(operand, _, false) => into_key(operand),
        WhereExpr::ComparedWithBoolean(inner, _) => value_test_of_path_into_key(inner, keys),
        _ => None,
    }
}

/// Every key attribute a condition reads a path into, in statement order.
pub(super) fn keys_with_paths_into_them<'a>(
    expr: &'a WhereExpr,
    keys: KeyNames<'_>,
    out: &mut Vec<&'a str>,
) {
    for leaf in leaves(expr) {
        let path = match leaf {
            Leaf::Operand(op) => {
                paths_into_keys(op, keys, out);
                continue;
            }
            Leaf::Missing(path) => path,
        };
        if !path.steps.is_empty() && keys.is_key(&path.root) {
            out.push(path.root.as_str());
        }
    }
}

/// Every key attribute an operand reads a path into, itself or as a
/// function's argument or an arithmetic operand.
fn paths_into_keys<'a>(op: &'a Operand, keys: KeyNames<'_>, out: &mut Vec<&'a str>) {
    match op {
        Operand::Path(path) if !path.steps.is_empty() && keys.is_key(&path.root) => {
            out.push(path.root.as_str());
        }
        Operand::Function(_, args) => {
            for arg in args {
                paths_into_keys(arg, keys, out);
            }
        }
        Operand::Arith(l, _, r) => {
            paths_into_keys(l, keys, out);
            paths_into_keys(r, keys, out);
        }
        Operand::Path(_) | Operand::Literal(_) | Operand::Parameter(_) => {}
    }
}

/// The key attribute of the first path into one in a condition.
fn path_into_key<'a>(expr: &'a WhereExpr, keys: KeyNames<'_>) -> Option<&'a str> {
    leaves(expr).into_iter().find_map(|leaf| match leaf {
        Leaf::Operand(op) => operand_path_into_key(op, keys),
        Leaf::Missing(path) => {
            (!path.steps.is_empty() && keys.is_key(&path.root)).then_some(path.root.as_str())
        }
    })
}
