// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Range bounds for a byte-string prefix.
//!
//! The `PartiQL` planner and the storage backends that read a `begins_with`
//! condition, a partition, or an index key prefix as a byte range all need the
//! same bound, so it lives here.

/// Exclusive upper bound for a binary prefix range, or `None` when the range is
/// unbounded above.
///
/// The bound is the smallest byte string greater than every string having
/// `prefix` as a prefix. Found by incrementing the last byte below `0xFF` and
/// discarding everything after it: `[1, 2]` yields `[1, 3]`, so `[1, 2, 9]` is
/// still included but `[1, 3]` is not.
///
/// `None` when every byte is `0xFF`, which includes the empty prefix. No finite
/// bound exists in that case, because a longer all-`0xFF` string always sorts
/// after any candidate: with `[0xFF]` the strings `[0xFF, 0xFF]`,
/// `[0xFF, 0xFF, 0xFF]` and so on continue without end. A caller then reads
/// the range with no upper bound. A padded value such as
/// `vec![0xFF; prefix.len() + 1]` is inside the matching set rather than
/// above it, so using it as the bound drops every key that sorts at or after
/// it: for an empty prefix it is `[0xFF]`, and `begins_with([])` would return
/// part of the partition while reporting success. `None` is the only answer
/// that does not depend on a maximum key length.
#[must_use]
pub fn binary_prefix_upper_bound(prefix: &[u8]) -> Option<Vec<u8>> {
    let last_below_max = prefix.iter().rposition(|&b| b < u8::MAX)?;
    let mut upper = prefix[..=last_below_max].to_vec();
    upper[last_below_max] += 1;
    Some(upper)
}

#[cfg(test)]
mod tests {
    use super::binary_prefix_upper_bound;

    /// Every byte string having `prefix` as a prefix must sort below the bound,
    /// and the bound itself must not. Asserted against explicit witnesses rather
    /// than trusting the arithmetic, since the defect this replaces was an
    /// off-by-domain error that looked arithmetically reasonable.
    #[test]
    fn the_bound_excludes_itself_and_includes_every_extension() {
        let upper = binary_prefix_upper_bound(&[1, 2]).expect("finite bound exists");
        assert_eq!(upper, vec![1, 3]);
        for witness in [
            vec![1, 2],
            vec![1, 2, 0],
            vec![1, 2, 0xFF],
            vec![1, 2, 9, 9],
        ] {
            assert!(witness < upper, "{witness:?} must be inside the range");
        }
        assert!(vec![1, 3] >= upper, "the bound must be exclusive");
    }

    /// A trailing `0xFF` carries: the last byte below `0xFF` is incremented and
    /// everything after it is discarded.
    #[test]
    fn a_trailing_all_ones_byte_carries_into_the_previous_byte() {
        assert_eq!(binary_prefix_upper_bound(&[1, 0xFF]), Some(vec![2]));
        assert_eq!(binary_prefix_upper_bound(&[1, 0xFF, 0xFF]), Some(vec![2]));
        let upper = binary_prefix_upper_bound(&[1, 0xFF]).expect("finite bound exists");
        assert!(vec![1, 0xFF, 0xFF] < upper, "extension must be included");
    }

    /// The empty prefix matches everything, so no upper bound can exist. This is
    /// the case that silently dropped rows: the old code returned `[0xFF]`, which
    /// excluded every key sorting at or after it, so `begins_with([])` returned
    /// part of the partition and reported success.
    #[test]
    fn an_empty_prefix_has_no_upper_bound() {
        assert_eq!(binary_prefix_upper_bound(&[]), None);
    }

    /// Same defect one length up, and not only for the empty prefix: an all-`0xFF`
    /// prefix of any length has no finite bound, because a longer all-`0xFF`
    /// string always sorts after any candidate. The old code returned
    /// `[0xFF, 0xFF]` for `[0xFF]`, which wrongly excluded `[0xFF, 0xFF, 0xFF]`.
    #[test]
    fn an_all_ones_prefix_has_no_upper_bound_at_any_length() {
        for prefix in [vec![0xFF], vec![0xFF, 0xFF], vec![0xFF; 8]] {
            assert_eq!(
                binary_prefix_upper_bound(&prefix),
                None,
                "no finite bound exists above {prefix:?}"
            );
        }
    }
}
