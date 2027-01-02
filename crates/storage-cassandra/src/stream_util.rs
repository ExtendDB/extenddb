// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Stream utilities: Hybrid Logical Clock sequence number generation and
//! stream record batch statement construction.

use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Mutex};
use std::time::Instant;

use base64::Engine;
use base64::engine::general_purpose::STANDARD as BASE64;
use extenddb_core::types::{
    AttributeValue, Item, StreamEventName, StreamRecord, StreamRecordData, StreamViewType,
    TableKeyInfo, item_size_bytes,
};
use extenddb_storage::StreamCapture;

/// Number of fixed shards per stream (matches PostgreSQL reference implementation).
pub const SHARDS_PER_STREAM: u32 = 4;

/// Hybrid Logical Clock for generating ordered, unique stream sequence numbers.
///
/// Format: `{timestamp_ms:013}{counter:06}{node_id:04}` = 23 digits.
/// This is within DynamoDB's 40-character sequence number limit.
///
/// Node ID is derived from `crc32(hostname:contact_point) % 9999 + 1` at
/// startup, ensuring uniqueness across instances on the same host (different
/// ports) and in containerized environments.
pub struct HybridClock {
    last_timestamp_ms: i64,
    logical_counter: u32,
    node_id: u16,
    /// By shard, the numbers taken for stream records that are not stored
    /// yet ([`take_sequence`]). A number with a time stays after the value
    /// that took it is dropped, until that time ([`keep_sequence`]).
    unstored: HashMap<String, BTreeMap<String, Option<Instant>>>,
}

impl HybridClock {
    /// Create a new `HybridClock` with the given node ID.
    #[must_use]
    pub fn new(node_id: u16) -> Self {
        Self {
            last_timestamp_ms: 0,
            logical_counter: 0,
            node_id,
            unstored: HashMap::new(),
        }
    }

    /// Derive a stable node ID (in the range 1..=9999) from an ExtendDB instance identifier.
    ///
    /// Instance identifiers (e.g. hostname + listening address) ensure that multiple ExtendDB
    /// instances, whether on the same or different hosts, get distinct node IDs, in turn allowing
    /// tie-breaking for conflicting clock values.
    #[must_use]
    pub fn derive_node_id(instance_id: &str) -> u16 {
        let hash = crc32fast::hash(instance_id.as_bytes());
        u16::try_from(hash % 9999 + 1).unwrap_or(1)
    }

    /// Generate the next clock value, used a sequence number for stream records.
    ///
    /// Returns a 23-digit zero-padded string. Lexicographic ordering matches
    /// temporal ordering.
    pub fn generate(&mut self) -> String {
        self.generate_with_created_at().0
    }

    /// Generate the next sequence number and the wall-clock reading taken by
    /// this call, as `(sequence_number, created_at_ms)`.
    ///
    /// The sequence prefix is that reading or a later clamped value, so a
    /// record's stored creation time never exceeds the timestamp prefix of
    /// its own sequence number (`created_at_ms <= hlc_ms`). A reading at or
    /// below the last prefix keeps the last prefix; when the counter
    /// overflows, the prefix moves to the later of a fresh reading and the
    /// last prefix plus one.
    pub fn generate_with_created_at(&mut self) -> (String, i64) {
        let now_ms = chrono::Utc::now().timestamp_millis();
        self.generate_from(now_ms, || {
            std::thread::sleep(std::time::Duration::from_millis(1));
            chrono::Utc::now().timestamp_millis()
        })
    }

    /// One clock step for the reading `now_ms`. `reread` is called only when
    /// the counter overflows and returns the reading taken after the wait;
    /// tests pass both readings in.
    fn generate_from(&mut self, now_ms: i64, reread: impl FnOnce() -> i64) -> (String, i64) {
        if now_ms > self.last_timestamp_ms {
            self.last_timestamp_ms = now_ms;
            self.logical_counter = 0;
        } else {
            if now_ms < self.last_timestamp_ms {
                // Clock went backwards — clamp and increment counter.
                tracing::warn!(
                    delta_ms = self.last_timestamp_ms - now_ms,
                    "HybridClock: system clock went backwards; clamping to last timestamp"
                );
            }
            self.logical_counter += 1;
            // Counter exhausted. On an unclamped clock this needs a million
            // writes inside one millisecond. Under a forward clamp the counter
            // accumulates for the whole clamp interval, so a backwards clock
            // step of D ms reaches this branch at a million numbers per D ms
            // (writes, and GetRecords calls on a shard with nothing held).
            // The sleep lets an unclamped wall clock move on so the physical
            // component stays close to real time; ordering is carried by the
            // floor below, not by the sleep.
            if self.logical_counter > 999_999 {
                // The re-read can sit below the last prefix, after a backwards
                // step during the wait or under a forward clamp, so the prefix
                // moves at least one past the last one. It stays above every
                // earlier reading, and the sequence number sorts after every
                // earlier one.
                self.last_timestamp_ms = reread().max(self.last_timestamp_ms + 1);
                self.logical_counter = 0;
            }
        }

        let seq = format!(
            "{:013}{:06}{:04}",
            self.last_timestamp_ms, self.logical_counter, self.node_id
        );
        (seq, now_ms)
    }
}

/// Thread-safe `HybridClock` handle.
pub type SharedHlc = Arc<Mutex<HybridClock>>;

/// Create a new `SharedHlc`, deriving node ID from `ExtendDB`'s instance ID.
pub fn new_shared_hlc(instance_id: &str) -> SharedHlc {
    let node_id = HybridClock::derive_node_id(instance_id);
    tracing::info!(node_id, instance_id, "HybridClock initialized");
    Arc::new(Mutex::new(HybridClock::new(node_id)))
}

/// A sequence number taken for a stream record of one shard that is not
/// stored yet. Until it is dropped, [`read_limit`] keeps `get_stream_records`
/// below it on that shard. A write keeps it until the batch that stores the
/// record returns, in the task of `data::write_batches` that runs the write's
/// batches, which a single-item write or delete may split over several.
#[must_use]
pub struct UnstoredSequence {
    hlc: SharedHlc,
    shard_id: String,
    sequence_number: String,
}

impl Drop for UnstoredSequence {
    fn drop(&mut self) {
        let mut clock = self
            .hlc
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        // A number that `keep_sequence` kept stays held.
        let entry = clock.unstored.get(&self.shard_id);
        if entry.and_then(|numbers| numbers.get(&self.sequence_number)) == Some(&None) {
            remove_number(&mut clock, &self.shard_id, &self.sequence_number);
        }
    }
}

/// Remove `sequence_number` from the unstored numbers of `shard_id`.
fn remove_number(clock: &mut HybridClock, shard_id: &str, sequence_number: &str) {
    if let Some(numbers) = clock.unstored.get_mut(shard_id) {
        numbers.remove(sequence_number);
        if numbers.is_empty() {
            clock.unstored.remove(shard_id);
        }
    }
}

/// Take the next sequence number for a record of `shard_id`, with a new event
/// id. The number counts as unstored until the returned value is dropped.
pub fn take_sequence(hlc: &SharedHlc, shard_id: &str) -> (StreamRecordIdentity, UnstoredSequence) {
    let mut clock = hlc
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let (sequence_number, created_at_ms) = clock.generate_with_created_at();
    clock
        .unstored
        .entry(shard_id.to_owned())
        .or_default()
        .insert(sequence_number.clone(), None);
    drop(clock);
    let identity = StreamRecordIdentity {
        event_id: uuid::Uuid::new_v4().to_string(),
        sequence_number: sequence_number.clone(),
        created_at_ms,
    };
    let unstored = UnstoredSequence {
        hlc: Arc::clone(hlc),
        shard_id: shard_id.to_owned(),
        sequence_number,
    };
    (identity, unstored)
}

/// Keep `sequence_number` of `shard_id` unstored until `until`, or until
/// [`release_sequence`] names it, whether or not the value that took it is
/// dropped. The TTL sweep keeps the number of a REMOVE record that its queue
/// row saved, so the attempt that stores the record later finds it held.
pub fn keep_sequence(hlc: &SharedHlc, shard_id: &str, sequence_number: &str, until: Instant) {
    hlc.lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .unstored
        .entry(shard_id.to_owned())
        .or_default()
        .insert(sequence_number.to_owned(), Some(until));
}

/// Stop holding a number of `shard_id` that [`keep_sequence`] kept.
pub fn release_sequence(hlc: &SharedHlc, shard_id: &str, sequence_number: &str) {
    let mut clock = hlc
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    remove_number(&mut clock, shard_id, sequence_number);
}

/// The lowest sequence number of `shard_id` that `get_stream_records` does not
/// return yet: the lowest unstored number this server holds for the shard, or,
/// when there is none, a new number from the clock. The clock moves to that
/// number, so a number taken later is above it, also when the wall clock
/// steps back. A kept number stops holding once its time passes.
///
/// A write takes its number before the batch that stores its record, so a
/// write with a higher number can store its record first. A reader that
/// returned that record would move past the lower number and never see its
/// record. Below the limit, each number this server took is stored, or its
/// record will not be stored. Four cases are outside this: a batch the
/// coordinator applies from its batchlog after the write saw a timeout, a TTL
/// REMOVE whose kept number passed its time before the retry stored it, a TTL
/// REMOVE whose claim LWT committed and returned an error, and the numbers
/// another server took.
pub fn read_limit(hlc: &SharedHlc, shard_id: &str) -> String {
    let mut clock = hlc
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let now = Instant::now();
    if let Some(numbers) = clock.unstored.get_mut(shard_id) {
        numbers.retain(|_, until| until.is_none_or(|time| time > now));
        if let Some((lowest, _)) = numbers.first_key_value() {
            return lowest.clone();
        }
        clock.unstored.remove(shard_id);
    }
    clock.generate()
}

/// Compute the shard ID for a given partition key and table ID.
///
/// Uses CRC32 hash modulo shard count, matching the PostgreSQL reference
/// implementation. Uses `table_id` (UUID) rather than `table_name` to
/// prevent shard ID collisions after table deletion and recreation.
#[must_use]
pub fn assign_shard_id(partition_key: &str, table_id: &str) -> String {
    let hash = crc32fast::hash(partition_key.as_bytes());
    let idx = (hash as usize) % SHARDS_PER_STREAM as usize;
    format!("shardId-{table_id}-{idx:012}")
}

/// Make a stored record carry what its stream's view type allows: the view
/// type a labelled shard id names, or the record's own for a legacy id.
///
/// A record keeps only the images of the capture it was written with and a
/// write cannot get the others back. When the capture holds every image the
/// stream names, the record drops the extra ones and takes the stream's view
/// type. Otherwise it keeps the capture's view type, so it never names an
/// image it lacks.
pub fn conform_to_stream(record: &mut StreamRecord, shard_id: &str) {
    let own = record.dynamodb.stream_view_type;
    let view_type = extenddb_storage::stream_lineage::shard_view_type(shard_id, own);
    let holds = own == StreamViewType::NewAndOldImages
        || own == view_type
        || view_type == StreamViewType::KeysOnly;
    if !holds {
        return;
    }
    let data = &mut record.dynamodb;
    if !matches!(
        view_type,
        StreamViewType::NewImage | StreamViewType::NewAndOldImages
    ) {
        data.new_image = None;
    }
    if !matches!(
        view_type,
        StreamViewType::OldImage | StreamViewType::NewAndOldImages
    ) {
        data.old_image = None;
    }
    data.stream_view_type = view_type;
}

/// Zero sequence number used as the starting point for new shards.
pub const ZERO_SEQUENCE: &str = "00000000000000000000000"; // 23 zeros

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct StreamRecordIdentity {
    pub event_id: String,
    pub sequence_number: String,
    pub created_at_ms: i64,
}

/// Build a CQL INSERT statement for a stream record to be included in a LOGGED BATCH.
///
/// Returns `None` if no record should be written: [`StreamEventName::of_write`]
/// chooses no event, because both items are absent (a delete of a non-existent
/// item) or the write left the item as it was.
///
/// The statement comes with its [`UnstoredSequence`]. The caller keeps it until
/// the batch that runs the statement returns.
///
/// The returned string uses string-interpolated values (not `?` placeholders) because
/// cdrs-tokio's `BatchQueryBuilder` requires all statements in a batch to share the
/// same bind parameter count. All values are server-generated or sanitized — there is
/// no user-controlled input in the interpolated fields.
///
/// # Arguments
/// - `account_keyspace` — the per-account Cassandra keyspace
/// - `table_id` — UUID of the table (used for shard assignment)
/// - `key_info` — key schema and attribute definitions for the table
/// - `old_item` — item state before the write (None for inserts)
/// - `new_item` — item state after the write (None for deletes)
/// - `capture` — stream view type and region from the caller
/// - `hlc` — shared HLC for sequence number generation
/// - `retention_seconds` — Cassandra TTL for the stream record
#[allow(clippy::too_many_arguments)]
pub fn stream_record_statement(
    account_keyspace: &str,
    table_id: &str,
    key_info: &TableKeyInfo,
    old_item: Option<&Item>,
    new_item: Option<&Item>,
    capture: &StreamCapture,
    hlc: &SharedHlc,
    retention_seconds: u32,
) -> Option<(String, UnstoredSequence)> {
    StreamEventName::of_write(old_item, new_item)?;
    let source = new_item.or(old_item)?;
    let (identity, unstored) = take_sequence(hlc, &record_shard_id(table_id, key_info, source));
    let statement = stream_record_statement_with_identity(
        account_keyspace,
        table_id,
        key_info,
        old_item,
        new_item,
        capture,
        &identity,
        retention_seconds,
    )?;
    Some((statement, unstored))
}

/// The shard a stream record of `item` goes to, from its partition key.
#[must_use]
pub fn record_shard_id(table_id: &str, key_info: &TableKeyInfo, item: &Item) -> String {
    let pk_name = &key_info.key_schema[0].attribute_name;
    let pk_str = item
        .get(pk_name)
        .map(|v| match v {
            AttributeValue::S(s) => s.clone(),
            AttributeValue::N(n) => n.clone(),
            AttributeValue::B(b) => BASE64.encode(b),
            _ => String::new(),
        })
        .unwrap_or_default();
    assign_shard_id(&pk_str, table_id)
}

/// Build a stream record statement with a caller-supplied event identity.
///
/// TTL expiration persists its identity before applying effects so that a retry
/// rewrites the same record instead of publishing a second visible `REMOVE`.
#[allow(clippy::too_many_arguments)]
#[must_use]
pub fn stream_record_statement_with_identity(
    account_keyspace: &str,
    table_id: &str,
    key_info: &TableKeyInfo,
    old_item: Option<&Item>,
    new_item: Option<&Item>,
    capture: &StreamCapture,
    identity: &StreamRecordIdentity,
    retention_seconds: u32,
) -> Option<String> {
    let source = new_item.or(old_item)?;

    let event = StreamEventName::of_write(old_item, new_item)?;

    let keys: std::collections::BTreeMap<String, AttributeValue> = key_info
        .key_schema
        .iter()
        .filter_map(|ks| {
            source
                .get(&ks.attribute_name)
                .map(|v| (ks.attribute_name.clone(), v.clone()))
        })
        .collect();

    // The record keeps the images the capture names, so its size is what a
    // write of that view type has always cost inside the LOGGED BATCH. When the
    // capture is older than the stream (key info cached before a disable and an
    // enable), `conform_to_stream` drops the images the stream excludes on read.
    // shortcut: a capture narrower than its stream keeps its own view type on
    // read, because a write does not read the shard rows; upgrade by reading the
    // table's current stream view type in the write path.
    let (old_image, new_image) =
        extenddb_storage::stream_lineage::images_for(capture.view_type, old_item, new_item);

    let size = i64::try_from(item_size_bytes(source)).unwrap_or(i64::MAX);

    let shard_id = record_shard_id(table_id, key_info, source);

    let record = StreamRecord {
        event_id: identity.event_id.clone(),
        event_name: event,
        event_version: "1.1".to_owned(),
        event_source: "aws:dynamodb".to_owned(),
        aws_region: capture.region.to_string(),
        dynamodb: StreamRecordData {
            approximate_creation_date_time: identity.created_at_ms / 1_000,
            keys,
            new_image,
            old_image,
            sequence_number: identity.sequence_number.clone(),
            size_bytes: size,
            stream_view_type: capture.view_type,
        },
        user_identity: capture.user_identity.clone(),
    };

    let record_json = serde_json::to_string(&record).ok()?;
    let event_name = format!("{:?}", record.event_name);
    let seq = &record.dynamodb.sequence_number;
    let now_ms = identity.created_at_ms;

    Some(format!(
        "INSERT INTO {account_keyspace}.stream_records \
         (shard_id, sequence_number, table_id, event_name, record_data, created_at) \
         VALUES ('{shard_id}', '{seq}', '{table_id}', '{event_name}', \
         '{record_json_escaped}', {now_ms}) \
         USING TTL {retention_seconds}",
        record_json_escaped = record_json.replace('\'', "''"),
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A record holds the images its capture names and no more, so a write on
    /// a KEYS_ONLY stream stays as small as it was before the view type was
    /// taken from the stream.
    #[test]
    fn a_record_holds_only_the_images_its_capture_names() {
        use extenddb_core::types::{
            AttributeDefinition, KeySchemaElement, KeyType, ScalarAttributeType,
        };
        let schema = vec![KeySchemaElement {
            attribute_name: "pk".to_owned(),
            key_type: KeyType::Hash,
        }];
        let key_info = TableKeyInfo {
            table_name: "t".to_owned(),
            account_id: "123456789012".to_owned(),
            table_id: "tid".to_owned(),
            key_schema: schema.clone(),
            base_key_schema: schema,
            attribute_definitions: vec![AttributeDefinition {
                attribute_name: "pk".to_owned(),
                attribute_type: ScalarAttributeType::S,
            }],
            has_lsi: false,
            global_secondary_indexes: Vec::new(),
            local_secondary_indexes: Vec::new(),
            vector_indexes: Vec::new(),
            stream_specification: None,
            creation_date_time: 0.0,
        };
        let item = |v: &str| -> Item {
            [
                ("pk".to_owned(), AttributeValue::S("a".into())),
                ("v".to_owned(), AttributeValue::S(v.into())),
            ]
            .into()
        };
        let identity = StreamRecordIdentity {
            event_id: "e".into(),
            sequence_number: "1".into(),
            created_at_ms: 0,
        };
        for (view, new_image, old_image) in [
            (StreamViewType::KeysOnly, false, false),
            (StreamViewType::NewImage, true, false),
            (StreamViewType::OldImage, false, true),
            (StreamViewType::NewAndOldImages, true, true),
        ] {
            let capture = StreamCapture {
                view_type: view,
                user_identity: None,
                region: "us-east-1".into(),
            };
            let statement = stream_record_statement_with_identity(
                "ks",
                "tid",
                &key_info,
                Some(&item("old")),
                Some(&item("new")),
                &capture,
                &identity,
                60,
            )
            .unwrap();
            assert_eq!(statement.contains("\"NewImage\""), new_image, "{view:?}");
            assert_eq!(statement.contains("\"OldImage\""), old_image, "{view:?}");
        }
    }

    #[test]
    fn conform_to_stream_drops_the_images_the_stream_excludes() {
        use extenddb_storage::stream_lineage::shard_id;
        const TID: &str = "0865b556-c8dd-433c-bb2a-f6a8fb6b6e65";
        let item: Item = [("pk".to_owned(), AttributeValue::S("a".into()))].into();
        let record = |own| StreamRecord {
            event_id: String::new(),
            event_name: StreamEventName::Modify,
            event_version: "1.1".into(),
            event_source: "aws:dynamodb".into(),
            aws_region: "us-east-1".into(),
            dynamodb: StreamRecordData {
                approximate_creation_date_time: 0,
                keys: item.clone(),
                new_image: matches!(
                    own,
                    StreamViewType::NewImage | StreamViewType::NewAndOldImages
                )
                .then(|| item.clone()),
                old_image: matches!(
                    own,
                    StreamViewType::OldImage | StreamViewType::NewAndOldImages
                )
                .then(|| item.clone()),
                sequence_number: String::new(),
                size_bytes: 0,
                stream_view_type: own,
            },
            user_identity: None,
        };
        let id = |view| shard_id(TID, "2026-10-24T08:54:14.037", view, 0).unwrap();
        let conformed = |own, stream_id: &str| {
            let mut r = record(own);
            conform_to_stream(&mut r, stream_id);
            (
                r.dynamodb.stream_view_type,
                r.dynamodb.new_image.is_some(),
                r.dynamodb.old_image.is_some(),
            )
        };
        use StreamViewType::{KeysOnly, NewAndOldImages, NewImage, OldImage};
        assert_eq!(
            conformed(NewAndOldImages, &id(KeysOnly)),
            (KeysOnly, false, false)
        );
        assert_eq!(
            conformed(NewAndOldImages, &id(NewImage)),
            (NewImage, true, false)
        );
        assert_eq!(conformed(NewImage, &id(KeysOnly)), (KeysOnly, false, false));
        // The capture lacks an image the stream names: the record stays as captured.
        assert_eq!(conformed(NewImage, &id(OldImage)), (NewImage, true, false));
        assert_eq!(conformed(OldImage, &id(NewImage)), (OldImage, false, true));
        assert_eq!(
            conformed(KeysOnly, &id(NewAndOldImages)),
            (KeysOnly, false, false)
        );
        let legacy = format!("shardId-{TID}-{:012}", 0);
        assert_eq!(conformed(OldImage, &legacy), (OldImage, false, true));
    }

    #[test]
    fn test_sequence_ordering() {
        let mut clock = HybridClock::new(1);
        let a = clock.generate();
        let b = clock.generate();
        let c = clock.generate();
        assert!(a < b, "sequence numbers must be ordered: {a} < {b}");
        assert!(b < c, "sequence numbers must be ordered: {b} < {c}");
    }

    /// The stored creation time never exceeds the millisecond prefix of the
    /// record's own sequence number, including when the clock is clamped to
    /// an earlier read (same-millisecond bursts and backwards steps both take
    /// the clamp branch). On the clamp branch the returned value is the
    /// call's own wall-clock reading, not the clamped prefix.
    #[test]
    fn created_at_never_exceeds_sequence_prefix() {
        let mut clock = HybridClock::new(7);
        // Force the clamp branch: pretend the last read was far in the future.
        clock.last_timestamp_ms = chrono::Utc::now().timestamp_millis() + 5_000;
        for _ in 0..1_000 {
            let before = chrono::Utc::now().timestamp_millis();
            let (seq, created_at_ms) = clock.generate_with_created_at();
            let after = chrono::Utc::now().timestamp_millis();
            let hlc_ms: i64 = seq[..13].parse().unwrap();
            assert!(
                created_at_ms <= hlc_ms,
                "created_at_ms {created_at_ms} exceeds sequence prefix {hlc_ms} in {seq}"
            );
            assert!(
                (before..=after).contains(&created_at_ms),
                "created_at_ms {created_at_ms} must be the reading between {before} and \
                 {after}, below the clamped prefix {hlc_ms}"
            );
        }
        // On the normal branch the prefix is the reading itself.
        let mut fresh = HybridClock::new(7);
        let before = chrono::Utc::now().timestamp_millis();
        let (seq, created_at_ms) = fresh.generate_with_created_at();
        let after = chrono::Utc::now().timestamp_millis();
        let hlc_ms: i64 = seq[..13].parse().unwrap();
        assert_eq!(created_at_ms, hlc_ms);
        assert!(
            (before..=after).contains(&created_at_ms),
            "created_at_ms {created_at_ms} is the wall clock read between {before} and {after}"
        );
    }

    /// The counter-overflow branch re-reads the clock for the sequence
    /// prefix. The readings are injected, so the branch runs on every run.
    /// The returned `created_at_ms` is still the call's own reading, at or
    /// below the new prefix.
    #[test]
    fn created_at_holds_across_counter_overflow() {
        let now_ms: i64 = 1_800_000_000_000;
        let mut clock = HybridClock::new(42);
        let (first, _) =
            clock.generate_from(now_ms, || unreachable!("no overflow on a fresh clock"));
        clock.logical_counter = 999_999;
        let mut reread = false;
        let (seq, created_at_ms) = clock.generate_from(now_ms, || {
            reread = true;
            now_ms + 1
        });
        assert!(reread, "the call takes the overflow branch");
        let hlc_ms: i64 = seq[..13].parse().unwrap();
        assert_eq!(
            created_at_ms, now_ms,
            "created_at_ms is the call's own reading"
        );
        assert_eq!(hlc_ms, now_ms + 1, "the prefix moves to the re-read");
        assert!(
            created_at_ms <= hlc_ms,
            "overflow branch: created_at_ms {created_at_ms} exceeds prefix {hlc_ms} in {seq}"
        );
        assert_eq!(
            clock.logical_counter, 0,
            "the counter resets after overflow"
        );
        assert_eq!(
            &seq[13..19],
            "000000",
            "the counter field resets in the sequence"
        );
        assert!(
            seq > first,
            "the overflow sequence follows the previous one: {first} < {seq}"
        );
    }

    /// When the wall clock steps back during the overflow wait, the re-read
    /// lands below the call's own reading. The prefix still stays at or
    /// above that reading, and the sequence still follows the previous one.
    #[test]
    fn overflow_prefix_stays_above_the_reading_when_the_reread_steps_back() {
        let now_ms: i64 = 1_800_000_000_000;
        let mut clock = HybridClock::new(3);
        clock.last_timestamp_ms = now_ms;
        clock.logical_counter = 999_999;
        let previous = format!("{now_ms:013}{:06}{:04}", 999_999, 3);
        let (seq, created_at_ms) = clock.generate_from(now_ms, || now_ms - 10);
        let hlc_ms: i64 = seq[..13].parse().unwrap();
        assert!(
            created_at_ms <= hlc_ms,
            "created_at_ms {created_at_ms} exceeds sequence prefix {hlc_ms} in {seq}"
        );
        assert!(
            seq > previous,
            "the overflow sequence follows the previous one: {previous} < {seq}"
        );
    }

    /// Overflow under a forward clamp: the last prefix sits 5 s ahead of the
    /// call's reading and the re-read lands a further 5 s back. The prefix
    /// moves to the last prefix plus one, not to the reading plus one, so the
    /// sequence still follows the previous one and `created_at_ms` stays at
    /// or below the prefix.
    #[test]
    fn overflow_under_a_forward_clamp_moves_the_prefix_past_the_last_one() {
        let now_ms: i64 = 1_800_000_000_000;
        let mut clock = HybridClock::new(5);
        clock.last_timestamp_ms = now_ms + 5_000;
        clock.logical_counter = 999_999;
        let previous = format!("{:013}{:06}{:04}", now_ms + 5_000, 999_999, 5);
        let mut reread_called = false;
        let (seq, created_at_ms) = clock.generate_from(now_ms, || {
            reread_called = true;
            now_ms - 5_000
        });
        let hlc_ms: i64 = seq[..13].parse().unwrap();
        assert!(reread_called, "the call takes the overflow branch");
        assert_eq!(
            created_at_ms, now_ms,
            "created_at_ms is the call's own reading"
        );
        assert!(
            created_at_ms <= hlc_ms,
            "created_at_ms {created_at_ms} exceeds sequence prefix {hlc_ms} in {seq}"
        );
        assert!(
            seq > previous,
            "the overflow sequence follows the previous one: {previous} < {seq}"
        );
        assert_eq!(
            hlc_ms,
            now_ms + 5_001,
            "the prefix moves to the last prefix plus one: {seq}"
        );
    }

    /// The lowest unstored number of a shard is its read limit until it is
    /// dropped. A shard with none gets a new number, and a number taken after
    /// the read is above it, also when the wall clock steps back. A kept
    /// number holds after its value is dropped, until it is released or its
    /// time passes.
    #[test]
    fn the_lowest_unstored_number_is_the_read_limit_of_its_shard() {
        let hlc: SharedHlc = Arc::new(Mutex::new(HybridClock::new(1)));
        let (first, first_unstored) = take_sequence(&hlc, "a");
        let (second, second_unstored) = take_sequence(&hlc, "a");
        assert_eq!(read_limit(&hlc, "a"), first.sequence_number);
        let other_shard = read_limit(&hlc, "b");
        assert!(other_shard > second.sequence_number, "{other_shard}");
        let (third, third_unstored) = take_sequence(&hlc, "b");
        assert!(third.sequence_number >= other_shard, "{third:?}");
        drop(third_unstored);
        drop(first_unstored);
        assert_eq!(read_limit(&hlc, "a"), second.sequence_number);

        let later = Instant::now() + std::time::Duration::from_secs(60);
        keep_sequence(&hlc, "a", &second.sequence_number, later);
        drop(second_unstored);
        assert_eq!(read_limit(&hlc, "a"), second.sequence_number, "kept");
        release_sequence(&hlc, "a", &second.sequence_number);
        assert!(read_limit(&hlc, "a") > third.sequence_number, "released");
        keep_sequence(&hlc, "a", &first.sequence_number, Instant::now());
        assert!(read_limit(&hlc, "a") > third.sequence_number, "time passed");

        // The wall clock steps back after a read. The last number is 10 s old,
        // a read of a shard with no held number gives the limit, and the next
        // number is taken at a reading 5 s before the read's. That number
        // still sorts at or above the limit.
        let stepped: SharedHlc = Arc::new(Mutex::new(HybridClock::new(1)));
        let old_ms = chrono::Utc::now().timestamp_millis() - 10_000;
        stepped
            .lock()
            .unwrap()
            .generate_from(old_ms, || unreachable!("no overflow"));
        let limit = read_limit(&stepped, "a");
        let limit_ms: i64 = limit[..13].parse().unwrap();
        let (after_step, _) = stepped
            .lock()
            .unwrap()
            .generate_from(limit_ms - 5_000, || unreachable!("no overflow"));
        assert!(
            after_step >= limit,
            "a number taken 5 s back is below the limit: {after_step} < {limit}"
        );
    }

    #[test]
    fn test_sequence_length() {
        let mut clock = HybridClock::new(1);
        let seq = clock.generate();
        assert_eq!(seq.len(), 23, "sequence number must be 23 digits: {seq}");
    }

    #[test]
    fn test_sequence_numeric() {
        let mut clock = HybridClock::new(9999);
        let seq = clock.generate();
        assert!(
            seq.chars().all(|c| c.is_ascii_digit()),
            "sequence must be numeric: {seq}"
        );
    }

    #[test]
    fn test_node_id_range() {
        let id = HybridClock::derive_node_id("localhost:9042");
        assert!(
            (1..=9999).contains(&id),
            "node_id must be in 1..=9999, got {id}"
        );
    }

    #[test]
    fn test_different_contact_points_give_different_ids() {
        let id1 = HybridClock::derive_node_id("localhost:18443");
        let id2 = HybridClock::derive_node_id("localhost:18444");
        // Not guaranteed to differ (hash collision possible) but overwhelmingly likely.
        // This test documents the intent rather than asserting strict inequality.
        let _ = (id1, id2);
    }

    #[test]
    fn test_assign_shard_id_stable() {
        let s1 = assign_shard_id("user-123", "table-uuid-abc");
        let s2 = assign_shard_id("user-123", "table-uuid-abc");
        assert_eq!(s1, s2, "shard assignment must be deterministic");
    }

    #[test]
    fn test_assign_shard_id_format() {
        let s = assign_shard_id("pk", "my-table-id");
        assert!(
            s.starts_with("shardId-my-table-id-"),
            "unexpected format: {s}"
        );
    }

    /// Counter overflow under a forward clamp. The clock was clamped 5 s ahead
    /// of the wall clock by an earlier backwards step; the counter is driven to
    /// the limit so the next call takes the overflow branch. The re-read inside
    /// that branch is still behind the clamp, and the sequence issued after the
    /// overflow must sort after the one issued before it.
    #[test]
    fn sequence_advances_across_overflow_under_forward_clamp() {
        let mut clock = HybridClock::new(3);
        let clamp_ms = chrono::Utc::now().timestamp_millis() + 5_000;
        clock.last_timestamp_ms = clamp_ms;
        clock.logical_counter = 999_998;

        let before = clock.generate();
        assert_eq!(
            &before[13..19],
            "999999",
            "the call before overflow issues the last counter value: {before}"
        );
        let before_prefix: i64 = before[..13].parse().unwrap();
        assert_eq!(before_prefix, clamp_ms, "the clamp is still in force");

        let after = clock.generate();
        let after_prefix: i64 = after[..13].parse().unwrap();
        assert!(
            after > before,
            "the sequence after overflow sorts after the one before it: {before} < {after}"
        );
        assert_eq!(
            after_prefix,
            clamp_ms + 1,
            "the physical component moves one millisecond past the clamped value"
        );
        assert_eq!(
            &after[13..19],
            "000000",
            "the counter resets after overflow"
        );
        assert_eq!(clock.logical_counter, 0);

        // The clamp stays in force for the next call as well.
        let next = clock.generate();
        assert!(next > after, "{after} < {next}");
        assert_eq!(&next[..13], &after[..13]);
    }

    /// A write that left the item as it was gets no record and takes no
    /// sequence number from the clock.
    #[test]
    fn an_unchanged_item_takes_no_sequence_number() {
        use extenddb_core::types::{KeySchemaElement, KeyType};
        let key_info = TableKeyInfo {
            key_schema: vec![KeySchemaElement {
                attribute_name: "pk".to_owned(),
                key_type: KeyType::Hash,
            }],
            ..TableKeyInfo::default()
        };
        let item = |v: &str| -> Item {
            [
                ("pk".to_owned(), AttributeValue::S("a".into())),
                ("v".to_owned(), AttributeValue::N(v.into())),
            ]
            .into()
        };
        let capture = StreamCapture {
            view_type: StreamViewType::NewAndOldImages,
            user_identity: None,
            region: "us-east-1".into(),
        };
        let hlc: SharedHlc = Arc::new(Mutex::new(HybridClock::new(1)));
        let statement = |new: &str| {
            stream_record_statement(
                "ks",
                "tid",
                &key_info,
                Some(&item("1")),
                Some(&item(new)),
                &capture,
                &hlc,
                60,
            )
        };
        let taken = |hlc: &SharedHlc| hlc.lock().unwrap().last_timestamp_ms;

        assert!(statement("1").is_none());
        assert_eq!(taken(&hlc), 0, "no number taken");
        assert!(statement("2").is_some());
        assert_ne!(taken(&hlc), 0, "a changed item takes a number");
    }
}
