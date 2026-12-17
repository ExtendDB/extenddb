// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The order in which the service visits the members of one request map.

/// The members of a map in the order the service visits them, given in the
/// order the request sends them: the iteration order of a Java `HashMap`
/// filled from the request's map. The service prints the maps of a statement
/// list's echo in this order (measured 2026-11-02 on maps of 2, 3, 4, 6, 12,
/// 13, 24 and 48 members). It checks the values of one
/// `ExpressionAttributeValues` map and the members of one PartiQL parameter
/// map in this order too (measured 2026-11-12 and 2026-11-19 on maps of 2, 3
/// and 4 members). For two malformed keys of `ExpressionAttributeValues` and
/// for two empty names of `ExpressionAttributeNames`, the service named
/// either member from one send to the next. `ExtendDB` checks the keys of
/// both placeholder maps, and the names, in this order too, by its own
/// choice.
///
/// The table has, at first, the smallest power of two of buckets at or above
/// `size / 0.75` rounded up, and grows as [`table_order`] says. A key sits in
/// the bucket its Java `String.hashCode` picks once the hash's high 16 bits
/// are folded into its low 16 by exclusive or. The buckets come in ascending
/// order, and the keys of one bucket in the order the request sends them.
///
/// The keys of one bucket keep the order `members` yields them in. For a
/// parsed request that is the request's order in every build that includes
/// the server: its crate turns on serde_json's `preserve_order` feature.
pub fn hash_map_order<K: AsRef<str>, V>(members: impl IntoIterator<Item = (K, V)>) -> Vec<(K, V)> {
    let members: Vec<(K, V)> = members.into_iter().collect();
    let buckets = presized_buckets(members.len());
    table_order(members, |(key, _)| key.as_ref(), buckets)
}

/// The names in the iteration order of a Java `HashSet` that has `buckets`
/// buckets at first, a power of two, given in the order they are added. A
/// name added again keeps its first place. The table grows as
/// [`table_order`] says.
pub fn hash_set_order<'a>(
    names: impl IntoIterator<Item = &'a str>,
    buckets: usize,
) -> Vec<&'a str> {
    let mut added = std::collections::HashSet::new();
    let names: Vec<&str> = names
        .into_iter()
        .filter(|name| added.insert(*name))
        .collect();
    table_order(names, |name| name, buckets)
}

/// `items` in the order a Java `HashMap` table of `buckets` buckets at first
/// lists the keys `key` gives, after it takes them in turn. The table doubles
/// when a ninth key lands in one bucket while it has fewer than 64 buckets,
/// where Java resizes instead of making that bucket a tree, and when it holds
/// more than three quarters of its buckets. The keys of one bucket keep the
/// order they came in, through each resize.
///
/// shortcut: with 64 buckets or more, Java makes a bucket of nine keys a tree
/// and lists the tree's root first, which this order does not follow. A tree
/// that a later resize splits keeps its order in buckets of fewer than nine
/// keys, so a final list can differ from Java there too. Upgrade when a
/// measured list has nine names in one bucket of such a table.
fn table_order<T>(items: Vec<T>, key: impl Fn(&T) -> &str, mut buckets: usize) -> Vec<T> {
    let hashes: Vec<u32> = items.iter().map(|item| spread_hash(key(item))).collect();
    let mut counts = vec![0_usize; buckets];
    for (added, &hash) in hashes.iter().enumerate() {
        let in_bucket = &mut counts[hash as usize & (buckets - 1)];
        *in_bucket += 1;
        let before = buckets;
        if *in_bucket > 8 && buckets < 64 {
            buckets *= 2;
        }
        if added + 1 > buckets * 3 / 4 {
            buckets *= 2;
        }
        if buckets != before {
            counts = vec![0; buckets];
            for &hash in &hashes[..=added] {
                counts[hash as usize & (buckets - 1)] += 1;
            }
        }
    }
    let mut keyed: Vec<(usize, T)> = hashes
        .iter()
        .map(|&hash| hash as usize & (buckets - 1))
        .zip(items)
        .collect();
    // The sort is stable, so the keys of one bucket keep their order.
    keyed.sort_by_key(|&(bucket, _)| bucket);
    keyed.into_iter().map(|(_, item)| item).collect()
}

/// `size / 0.75` rounded up, in whole numbers, then the next power of two:
/// the buckets of a table sized up front for `size` keys.
#[must_use]
pub fn presized_buckets(size: usize) -> usize {
    (size * 4).div_ceil(3).next_power_of_two()
}

/// Java's `String.hashCode` of `key` (31 times the hash plus each UTF-16
/// unit, wrapping at 32 bits), with its high 16 bits folded into its low 16
/// by exclusive or, as `HashMap` folds it.
fn spread_hash(key: &str) -> u32 {
    let hash = key.encode_utf16().fold(0_u32, |hash, unit| {
        hash.wrapping_mul(31).wrapping_add(u32::from(unit))
    });
    hash ^ (hash >> 16)
}

/// The bucket of `key` in a Java `HashMap` table of `buckets` buckets.
#[cfg(test)]
fn bucket(key: &str, buckets: usize) -> usize {
    spread_hash(key) as usize & (buckets - 1)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The keys of `members`, given in this order, in the order the service
    /// visits them.
    fn visited<'a>(members: impl IntoIterator<Item = &'a str>) -> Vec<&'a str> {
        hash_map_order(members.into_iter().map(|key| (key, ())))
            .into_iter()
            .map(|(key, ())| key)
            .collect()
    }

    #[test]
    fn map_members_come_in_the_measured_order() {
        assert_eq!(visited(["c", "a", "p"]), ["p", "a", "c"]);
        assert_eq!(
            visited(["zeta", "alpha", "mid", "beta"]),
            ["zeta", "mid", "beta", "alpha"]
        );
        let keys: Vec<String> = (0..=12).rev().map(|i| format!("k{i}")).collect();
        assert_eq!(
            visited(keys.iter().map(String::as_str)),
            [
                "k0", "k1", "k2", "k3", "k4", "k11", "k5", "k10", "k6", "k7", "k12", "k8", "k9"
            ]
        );
    }

    #[test]
    fn the_table_holds_size_over_three_quarters_rounded_up() {
        // 3 members take 4 buckets and 6 take 8, not 8 and 16.
        assert_eq!(visited(["m0", "m1", "m2"]), ["m1", "m2", "m0"]);
        assert_eq!(
            visited(["k0", "k1", "k2", "k3", "k4", "k5"]),
            ["k3", "k4", "k5", "k0", "k1", "k2"]
        );
    }

    /// Nine keys in bucket 0 of the 16 a map of ten starts with double the
    /// table to 32 (the echo of a statement list past its limit, measured in
    /// us-east-1 on 2026-12-17).
    #[test]
    fn a_ninth_key_in_one_bucket_doubles_a_map_under_64() {
        assert_eq!(
            visited(["aq", "aa", "br", "bb", "cs", "cc", "dt", "dd", "eu", "pk"]),
            ["aa", "bb", "cc", "dd", "aq", "br", "cs", "dt", "eu", "pk"]
        );
    }

    #[test]
    fn keys_that_share_a_bucket_keep_the_order_they_come_in() {
        // q and a share bucket 1 of 4.
        assert_eq!(bucket("q", 4), bucket("a", 4));
        assert_eq!(visited(["q", "a"]), ["q", "a"]);
        assert_eq!(visited(["a", "q"]), ["a", "q"]);
    }

    /// Nine names that share a bucket of 16 double the table to 32, and nine
    /// names that share a bucket of 32 double it to 64 (the lists of the
    /// service's unused-definition text, measured in us-east-1 on 2026-12-17).
    #[test]
    fn a_ninth_name_in_one_bucket_doubles_a_table_under_64() {
        let nine = ["av", "af", "bw", "bg", "cx", "ch", "dy", "di", "ez"];
        assert!(nine.iter().all(|name| bucket(name, 16) == bucket("av", 16)));
        assert_eq!(
            hash_set_order(nine.into_iter().chain(["pk"]), 16),
            ["af", "bg", "ch", "di", "av", "bw", "cx", "dy", "ez", "pk"]
        );
        assert_eq!(
            hash_set_order(nine.into_iter().take(8).chain(["pk"]), 16),
            ["av", "af", "bw", "bg", "cx", "ch", "dy", "di", "pk"]
        );
        let names = [
            "aa", "bb", "cc", "dd", "ee", "ff", "gg", "hh", "ii", "pk", "x1", "x2", "x3", "spare",
        ];
        assert_eq!(
            hash_set_order(names, presized_buckets(names.len())),
            [
                "bb", "dd", "ff", "hh", "spare", "aa", "cc", "ee", "gg", "ii", "x1", "x2", "pk",
                "x3"
            ]
        );
    }

    #[test]
    fn a_key_hashes_over_its_utf16_units() {
        // 0xD83D * 31 + 0xDE00 = 1772899, whose folded low five bits are 24.
        assert_eq!(bucket("\u{1F600}", 32), 24);
        assert_eq!(bucket("a", 1), 0);
    }
}
