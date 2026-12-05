// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Which segment of a parallel Scan holds a partition key.

/// The segment of a `total_segments`-way parallel Scan that holds every item
/// of the partition key whose stored text is `pk`: CRC32 of the text modulo
/// the count. The SQLite and MongoDB backends call it from their scan
/// predicate and their start-key check.
#[must_use]
pub fn scan_segment(pk: &[u8], total_segments: i64) -> i64 {
    // The engine admits 1 to 1,000,000 segments. The clamp keeps the function
    // total, so a count of 0 reaching it from SQL cannot divide by zero.
    let total = u32::try_from(total_segments.max(1)).unwrap_or(u32::MAX);
    i64::from(crc32fast::hash(pk) % total)
}

#[cfg(test)]
mod tests {
    use super::scan_segment;

    /// Fixed segments, so a change to the hash or to the clamp fails here and
    /// not only in a backend's tests. The CRC32 of `k0` is 3,775,500,351, of
    /// `k1` 2,517,541,033 and of `k2` 252,178,707.
    #[test]
    fn a_key_takes_the_crc32_of_its_text_modulo_the_count() {
        let cases: [(&str, i64, i64); 8] = [
            ("k0", 3, 0),
            ("k1", 3, 1),
            ("k2", 3, 0),
            ("k0", 1_000_000, 500_351),
            // A count above `u32::MAX` takes `u32::MAX`, so the segment is
            // the whole CRC32.
            ("k0", i64::MAX, 3_775_500_351),
            // A count below 1 takes 1.
            ("k1", 1, 0),
            ("k1", 0, 0),
            ("k1", -3, 0),
        ];
        for (pk, total_segments, segment) in cases {
            assert_eq!(
                scan_segment(pk.as_bytes(), total_segments),
                segment,
                "{pk} with {total_segments} segments"
            );
        }
    }
}
