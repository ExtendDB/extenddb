// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The order in which the service walks a map it holds as a Java `HashMap`.
//! The `PartiQL` request echo prints a map in it, and the `Query` request
//! checks name the first empty name or the first value with a fault in it.

use serde_json::{Map, Value};

/// The members of a map in the order the service prints them (measured
/// 2026-11-02 on maps of 2, 3, 4, 6, 12, 13, 24 and 48 members): the
/// iteration order of a Java `HashMap` filled from the request's map. Its
/// table has the smallest power of two of buckets at or above `size / 0.75`
/// rounded up. A key
/// sits in the bucket its Java `String.hashCode` picks once the hash's high
/// 16 bits are folded into its low 16 by exclusive or. The buckets print in
/// ascending order, and the keys of one bucket in the order the request sends
/// them.
///
/// Here the keys of one bucket come in the order the parsed request holds
/// them: the request's when the build includes the MongoDB storage crate,
/// whose JSON dependency makes every JSON map keep it (any build of the whole
/// workspace), and name order otherwise. In name order, two keys that share
/// a bucket print sorted by name, which differs from the service when the
/// request sends them in another order.
pub(crate) fn print_order(members: &Map<String, Value>) -> Vec<(&String, &Value)> {
    // `size / 0.75` rounded up, in whole numbers.
    let buckets = (members.len() * 4).div_ceil(3).next_power_of_two();
    let mut ordered: Vec<(usize, (&String, &Value))> = members
        .iter()
        .map(|member| (bucket(member.0, buckets), member))
        .collect();
    // The sort is stable, so the keys of one bucket keep their order.
    ordered.sort_by_key(|(bucket, _)| *bucket);
    ordered.into_iter().map(|(_, member)| member).collect()
}

/// The bucket of `key` in a Java `HashMap` table of `buckets` buckets.
pub(crate) fn bucket(key: &str, buckets: usize) -> usize {
    // Java's `String.hashCode`: 31 times the hash plus each UTF-16 unit,
    // wrapping at 32 bits.
    let hash = key.encode_utf16().fold(0_u32, |hash, unit| {
        hash.wrapping_mul(31).wrapping_add(u32::from(unit))
    });
    (hash ^ (hash >> 16)) as usize & (buckets - 1)
}
