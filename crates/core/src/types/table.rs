// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0
use serde::{Deserialize, Serialize};

use super::key_schema::{AttributeDefinition, KeySchemaElement};

// --- Enums ---

/// Billing mode for a Virtual `DynamoDB` table.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum BillingMode {
    /// Provisioned capacity with explicit RCU/WCU.
    Provisioned,
    /// On-demand capacity — pay per request.
    PayPerRequest,
}

/// Current status of a Virtual `DynamoDB` table.
///
/// `Creating` is the [`Default`] so that [`TableDescription`] can derive
/// [`Default`], which is what lets a storage backend build one with
/// `..Default::default()` and stay unaffected when a field is added to the
/// description. `Creating` rather than `Active` because a partially built
/// description has certainly not been confirmed ready, so if a default ever does
/// leak it understates rather than overstates readiness. Every real construction
/// site sets the status explicitly.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum TableStatus {
    /// Table is being created.
    #[default]
    Creating,
    /// Table is ready for use.
    Active,
    /// Table is being deleted.
    Deleting,
    /// Table is being updated.
    Updating,
}

impl TableStatus {
    /// Whether the table serves requests: `ACTIVE`, or `UPDATING` while an
    /// UpdateTable change applies.
    #[must_use]
    pub fn serves(self) -> bool {
        matches!(self, Self::Active | Self::Updating)
    }
}

/// Projection type for a secondary index.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum ProjectionType {
    /// All attributes are projected.
    All,
    /// Only key attributes are projected.
    KeysOnly,
    /// Key attributes plus specified non-key attributes are projected.
    Include,
}

/// Distance function for a vector index. Selects the similarity metric used by
/// SearchVectors. Valid values: COSINE, EUCLIDEAN, DOT_PRODUCT.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub enum DistanceFunction {
    /// Cosine distance. SearchVectors reports the cosine distance.
    #[serde(rename = "COSINE")]
    Cosine,
    /// Euclidean (L2) distance. SearchVectors reports the L2 distance.
    #[serde(rename = "EUCLIDEAN")]
    Euclidean,
    /// Dot product (inner product). SearchVectors reports the inner product.
    #[serde(rename = "DOT_PRODUCT")]
    DotProduct,
}

impl DistanceFunction {
    /// Whether score `a` ranks ahead of score `b` under this distance function.
    ///
    /// Use this rather than comparing scores directly. Cosine and Euclidean are
    /// distances, so smaller wins; dot product is a similarity, so larger wins.
    /// Hand-rolled comparisons are the usual source of silently reversed
    /// rankings, and the direction is not uniform across the three.
    #[must_use]
    pub fn ranks_before(self, a: f64, b: f64) -> bool {
        match self {
            Self::Cosine | Self::Euclidean => a < b,
            Self::DotProduct => a > b,
        }
    }
}

impl<'de> serde::Deserialize<'de> for DistanceFunction {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let s = String::deserialize(deserializer)?;
        match s.as_str() {
            "COSINE" => Ok(Self::Cosine),
            "EUCLIDEAN" => Ok(Self::Euclidean),
            "DOT_PRODUCT" => Ok(Self::DotProduct),
            // Enum order measured against the live service 2026-08-06, and it is
            // neither alphabetical nor this enum's declaration order:
            //   [DOT_PRODUCT, COSINE, EUCLIDEAN]
            // An earlier version guessed alphabetical and was wrong.
            //
            // KNOWN DIVERGENCE: the service reports the positional path
            // 'vectorIndexes.1.member.distanceFunction'; this says
            // 'distanceFunction'. A serde deserializer for the enum cannot know its
            // index within the request, so closing this means deserialising the
            // field permissively and validating it in `validate_one_vector_index`,
            // which already does exactly that for the required `Projection` and
            // knows the 1-based position. Deliberately left as a separate change.
            other => Err(serde::de::Error::custom(format!(
                "1 validation error detected: Value '{other}' at 'distanceFunction' \
                 failed to satisfy constraint: Member must satisfy enum value set: [DOT_PRODUCT, COSINE, EUCLIDEAN]"
            ))),
        }
    }
}

/// View type for Virtual `DynamoDB` Streams records.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum StreamViewType {
    /// Only key attributes.
    KeysOnly,
    /// The entire item after modification.
    NewImage,
    /// The entire item before modification.
    OldImage,
    /// Both old and new images.
    NewAndOldImages,
}

/// Server-side encryption type.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum SseType {
    /// Amazon S3-managed encryption.
    AES256,
    /// AWS KMS-managed encryption.
    KMS,
}

// --- Structs ---

/// Provisioned throughput settings for a table or GSI (input).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ProvisionedThroughput {
    #[serde(rename = "ReadCapacityUnits")]
    #[serde(deserialize_with = "crate::serde_helpers::deserialize_capacity_units")]
    pub read_capacity_units: i64,
    #[serde(rename = "WriteCapacityUnits")]
    #[serde(deserialize_with = "crate::serde_helpers::deserialize_capacity_units")]
    pub write_capacity_units: i64,
}

/// Provisioned throughput description returned in responses.
///
/// Derives [`Default`] so [`TableDescription`] can. All-zero is the value a
/// PAY_PER_REQUEST table reports, so the default is meaningful rather than
/// invented.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Default)]
pub struct ProvisionedThroughputDescription {
    #[serde(rename = "ReadCapacityUnits")]
    pub read_capacity_units: i64,
    #[serde(rename = "WriteCapacityUnits")]
    pub write_capacity_units: i64,
    #[serde(rename = "NumberOfDecreasesToday")]
    pub number_of_decreases_today: i64,
    #[serde(
        rename = "LastIncreaseDateTime",
        skip_serializing_if = "Option::is_none"
    )]
    pub last_increase_date_time: Option<f64>,
    #[serde(
        rename = "LastDecreaseDateTime",
        skip_serializing_if = "Option::is_none"
    )]
    pub last_decrease_date_time: Option<f64>,
}

/// Index projection configuration — which attributes are copied into the index.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Projection {
    #[serde(rename = "ProjectionType")]
    pub projection_type: ProjectionType,
    #[serde(rename = "NonKeyAttributes", skip_serializing_if = "Option::is_none")]
    pub non_key_attributes: Option<Vec<String>>,
}

/// Virtual `DynamoDB` Streams configuration for a table.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct StreamSpecification {
    #[serde(rename = "StreamEnabled")]
    pub stream_enabled: bool,
    #[serde(rename = "StreamViewType", skip_serializing_if = "Option::is_none")]
    pub stream_view_type: Option<StreamViewType>,
}

/// Server-side encryption description.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SseDescription {
    #[serde(rename = "Status")]
    pub status: String,
    #[serde(rename = "SSEType", skip_serializing_if = "Option::is_none")]
    pub sse_type: Option<SseType>,
    #[serde(rename = "KMSMasterKeyArn", skip_serializing_if = "Option::is_none")]
    pub kms_master_key_arn: Option<String>,
}

impl SseDescription {
    /// The description ExtendDB reports for a stored `SSESpecification`.
    ///
    /// ExtendDB records SSE settings as metadata and does not encrypt with
    /// KMS, so an enabled specification is reported as `ENABLED`/`KMS` with a
    /// placeholder key ARN, and anything else as no description. This is the
    /// shape the SQL backends already build in their table descriptions; it
    /// lives here so `DescribeBackup` and the backends report one shape.
    #[must_use]
    pub fn from_specification(
        spec: Option<&serde_json::Value>,
        region: &str,
        account_id: &str,
    ) -> Option<Self> {
        let enabled = spec?
            .get("Enabled")
            .and_then(serde_json::Value::as_bool)
            .unwrap_or(false);
        enabled.then(|| Self {
            status: "ENABLED".to_owned(),
            sse_type: Some(SseType::KMS),
            kms_master_key_arn: Some(format!("arn:aws:kms:{region}:{account_id}:key/default")),
        })
    }
}

/// On-demand throughput settings for a table or index.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct OnDemandThroughput {
    #[serde(rename = "MaxReadRequestUnits")]
    pub max_read_request_units: Option<i64>,
    #[serde(rename = "MaxWriteRequestUnits")]
    pub max_write_request_units: Option<i64>,
}

impl OnDemandThroughput {
    /// Neither member: no ceilings. `UpdateTable` stores it to clear a
    /// table's ceilings, and a description reports no `OnDemandThroughput`
    /// for it.
    pub const UNSET: Self = Self {
        max_read_request_units: None,
        max_write_request_units: None,
    };

    /// Serialize `ceilings` as `DynamoDB` writes `OnDemandThroughput` in an
    /// answer, with only the members that are set: it leaves a member the
    /// table does not have out of the JSON (the raw `DescribeTable` body,
    /// measured in us-east-1 on 2026-12-15). The derived serialization writes
    /// such a member as `null`, which is what the backends store and what
    /// backup format version 1 pins, so the answer types use this one.
    // serde passes the field to `serialize_with` by reference.
    #[allow(clippy::ref_option)]
    pub(super) fn serialize_set_members<S: serde::Serializer>(
        ceilings: &Option<Self>,
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        let Some(ceilings) = ceilings else {
            return serializer.serialize_none();
        };
        let members = [
            ("MaxReadRequestUnits", ceilings.max_read_request_units),
            ("MaxWriteRequestUnits", ceilings.max_write_request_units),
        ];
        serializer.collect_map(
            members
                .into_iter()
                .filter_map(|(name, units)| Some((name, units?))),
        )
    }
}

/// Summary of the table's billing mode and last update timestamp.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct BillingModeSummary {
    #[serde(rename = "BillingMode")]
    pub billing_mode: BillingMode,
    #[serde(
        rename = "LastUpdateToPayPerRequestDateTime",
        skip_serializing_if = "Option::is_none"
    )]
    pub last_update_to_pay_per_request_date_time: Option<f64>,
}

/// Summary of the table's throughput mode, a mirror of [`BillingModeSummary`].
///
/// Measured 2026-08-21 against Amazon DynamoDB: table descriptions carry this
/// member exactly when they carry `BillingModeSummary`, with the same mode and
/// an identical `LastUpdateToPayPerRequestDateTime`. Derive it from the
/// billing-mode summary rather than assembling it independently, so the two
/// members cannot disagree.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TableThroughputModeSummary {
    #[serde(rename = "TableThroughputMode")]
    pub table_throughput_mode: BillingMode,
    #[serde(
        rename = "LastUpdateToPayPerRequestDateTime",
        skip_serializing_if = "Option::is_none"
    )]
    pub last_update_to_pay_per_request_date_time: Option<f64>,
}

impl From<&BillingModeSummary> for TableThroughputModeSummary {
    fn from(summary: &BillingModeSummary) -> Self {
        Self {
            table_throughput_mode: summary.billing_mode,
            last_update_to_pay_per_request_date_time: summary
                .last_update_to_pay_per_request_date_time,
        }
    }
}

/// A key-value tag attached to a Virtual `DynamoDB` resource.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Tag {
    #[serde(rename = "Key")]
    pub key: String,
    #[serde(rename = "Value")]
    pub value: String,
}

/// Global secondary index description returned in responses.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct GsiDescription {
    #[serde(rename = "IndexName")]
    pub index_name: String,
    #[serde(rename = "KeySchema")]
    pub key_schema: Vec<KeySchemaElement>,
    #[serde(rename = "Projection")]
    pub projection: Projection,
    #[serde(rename = "IndexStatus")]
    pub index_status: String,
    #[serde(
        rename = "ProvisionedThroughput",
        skip_serializing_if = "Option::is_none"
    )]
    pub provisioned_throughput: Option<ProvisionedThroughputDescription>,
    #[serde(rename = "IndexSizeBytes")]
    pub index_size_bytes: i64,
    #[serde(rename = "ItemCount")]
    pub item_count: i64,
    #[serde(rename = "IndexArn")]
    pub index_arn: String,
    /// Derived by `TableDescription::prepare_for_response` from
    /// `warm_throughput_record`; backends leave this `None`.
    #[serde(rename = "WarmThroughput", skip_serializing_if = "Option::is_none")]
    pub warm_throughput: Option<super::WarmThroughputDescription>,
    /// What the backend stored for this index, if a client ever set it. Not a
    /// wire member; see [`super::WarmThroughputRecord`]. Nothing acts on it.
    #[serde(skip)]
    pub warm_throughput_record: Option<super::WarmThroughputRecord>,
}

/// Local secondary index description returned in responses.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct LsiDescription {
    #[serde(rename = "IndexName")]
    pub index_name: String,
    #[serde(rename = "KeySchema")]
    pub key_schema: Vec<KeySchemaElement>,
    #[serde(rename = "Projection")]
    pub projection: Projection,
    #[serde(rename = "IndexSizeBytes")]
    pub index_size_bytes: i64,
    #[serde(rename = "ItemCount")]
    pub item_count: i64,
    #[serde(rename = "IndexArn")]
    pub index_arn: String,
}

/// Global secondary index definition for `CreateTable` requests.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct GsiInput {
    #[serde(rename = "IndexName")]
    pub index_name: String,
    #[serde(rename = "KeySchema")]
    pub key_schema: Vec<KeySchemaElement>,
    #[serde(rename = "Projection")]
    pub projection: Projection,
    #[serde(
        rename = "ProvisionedThroughput",
        skip_serializing_if = "Option::is_none"
    )]
    pub provisioned_throughput: Option<ProvisionedThroughput>,
    #[serde(
        rename = "WarmThroughput",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub warm_throughput: Option<super::WarmThroughput>,
}

/// Local secondary index definition for `CreateTable` requests.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct LsiInput {
    #[serde(rename = "IndexName")]
    pub index_name: String,
    #[serde(rename = "KeySchema")]
    pub key_schema: Vec<KeySchemaElement>,
    #[serde(rename = "Projection")]
    pub projection: Projection,
}

/// The item attribute that holds the vector for a vector index.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct VectorAttribute {
    #[serde(rename = "AttributeName")]
    pub attribute_name: String,
}

/// Role of a vector-index search-schema element.
///
/// A search schema declares the scalar attributes that a vector search may
/// filter on: at most one partition key (`HASH`) and any number of
/// inline-filter keys (`INLINE_FILTER`).
///
/// The `HASH` element is OPTIONAL, measured against the live service. Declaring
/// one makes `SearchConditionExpression` required and scopes the search to a
/// partition; omitting it searches the whole table.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum SearchSchemaElementType {
    #[serde(rename = "HASH")]
    Hash,
    #[serde(rename = "INLINE_FILTER")]
    InlineFilter,
}

/// A single element of a vector index search schema.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SearchSchemaElement {
    #[serde(rename = "AttributeName")]
    pub attribute_name: String,
    #[serde(rename = "SearchSchemaElementType")]
    pub element_type: SearchSchemaElementType,
}

impl VectorIndexSpecification {
    /// Collapse an empty `SearchSchema` to an absent one.
    ///
    /// A request may carry `SearchSchema: []`, and it means the same thing as
    /// omitting the member: the index is unscoped and a search spans the table.
    /// Amazon DynamoDB reports either an absent member or a populated one and
    /// never an empty list, so storing the empty list would create a third state
    /// that a describe echoes back and no client expects, and would let two
    /// backends answer the same request differently depending on whether each
    /// remembered to collapse it.
    ///
    /// Applied on the request paths, before any backend sees the specification,
    /// and again by the backends themselves so that a caller reaching the storage
    /// trait directly cannot store the third state either.
    pub fn normalize_search_schema(&mut self) {
        if self
            .search_schema
            .as_ref()
            .is_some_and(|elements| elements.is_empty())
        {
            self.search_schema = None;
        }
    }

    /// The search schema as it should be stored: absent when empty.
    ///
    /// The borrowing form of [`Self::normalize_search_schema`], for a caller that
    /// is serialising rather than holding a mutable specification.
    #[must_use]
    pub fn search_schema_for_storage(&self) -> Option<&[SearchSchemaElement]> {
        self.search_schema
            .as_deref()
            .filter(|elements| !elements.is_empty())
    }
}

/// Vector index definition for `CreateTable` requests.
///
/// A vector index is a specialized global secondary index that supports
/// similarity search over a vector-valued attribute via the SearchVectors API.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct VectorIndexSpecification {
    #[serde(rename = "IndexName")]
    pub index_name: String,
    #[serde(rename = "Dimensions")]
    pub dimensions: u32,
    #[serde(rename = "DistanceFunction")]
    pub distance_function: DistanceFunction,
    #[serde(rename = "VectorAttribute")]
    pub vector_attribute: VectorAttribute,
    #[serde(
        rename = "SearchSchema",
        skip_serializing_if = "Option::is_none",
        default
    )]
    pub search_schema: Option<Vec<SearchSchemaElement>>,
    /// Required by the service, but deserialised as `Option` so that omitting it
    /// is reported with the service's own message rather than a serde failure.
    /// See `validate_vector_indexes`.
    #[serde(
        rename = "Projection",
        skip_serializing_if = "Option::is_none",
        default
    )]
    pub projection: Option<Projection>,
}

/// Lifecycle status of a secondary index.
///
/// The value set is the service's own: `CREATING`, `UPDATING`, `DELETING`,
/// `ACTIVE`, taken from the shared `IndexStatus` shape in the service model, so
/// it is not specific to vector indexes even though only they are typed here for
/// now. `GsiDescription` still carries a bare `String`; converting it would change
/// an existing wire-facing type and belongs in its own change.
///
/// `Unknown` catches a value the service adds later. Without it a new status would
/// make `DescribeTable` fail to parse, turning a forward-compatible response into
/// an outage.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum IndexStatus {
    /// Being created, and not yet able to serve.
    #[default]
    Creating,
    /// Being modified.
    Updating,
    /// Being deleted.
    Deleting,
    /// Able to serve complete results.
    Active,
    /// A status this build does not recognise.
    #[serde(other)]
    Unknown,
}

impl IndexStatus {
    /// Whether the index can serve complete results.
    #[must_use]
    pub fn is_active(self) -> bool {
        matches!(self, Self::Active)
    }
}

/// Vector index description returned in responses.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct VectorIndexDescription {
    #[serde(rename = "IndexName")]
    pub index_name: String,
    #[serde(rename = "VectorAttribute")]
    pub vector_attribute: VectorAttribute,
    #[serde(rename = "Dimensions")]
    pub dimensions: u32,
    #[serde(
        rename = "SearchSchema",
        skip_serializing_if = "Option::is_none",
        default
    )]
    pub search_schema: Option<Vec<SearchSchemaElement>>,
    #[serde(rename = "DistanceFunction")]
    pub distance_function: DistanceFunction,
    #[serde(rename = "IndexStatus")]
    pub index_status: IndexStatus,
    /// Whether the index is still being populated.
    ///
    /// Measured against the service on 2026-08-06 in us-east-1, by seeding 3000
    /// items of 1024 dimensions and then adding the index with `UpdateTable`, so
    /// the backfill was slow enough to observe. It took 8.5 minutes. Three
    /// distinct states appeared, in this order:
    ///
    /// | elapsed | `IndexStatus` | `Backfilling` |
    /// |---|---|---|
    /// | +0.01s | `CREATING` | present, `false` |
    /// | +30.8s | `CREATING` | present, `true` |
    /// | +511.5s | `ACTIVE` | absent |
    ///
    /// Two consequences for anyone implementing this. Present does not imply
    /// backfilling: the member appears as `false` first, meaning the index exists
    /// but its backfill has not started, so a client must read the value rather
    /// than test for presence. And the member is removed once the index is
    /// `ACTIVE` rather than reported as `false`, which matches the documented GSI
    /// behaviour, so `None` here must serialise as an absent member.
    ///
    /// An earlier probe saw only the absence-when-`ACTIVE` case and wrongly
    /// inferred the flag might never be set at all. It was measuring an index over
    /// a handful of tiny items, which finished backfilling before the first poll.
    #[serde(
        rename = "Backfilling",
        skip_serializing_if = "Option::is_none",
        default
    )]
    pub backfilling: Option<bool>,
    #[serde(rename = "IndexSizeBytes")]
    pub index_size_bytes: i64,
    #[serde(rename = "ItemCount")]
    pub item_count: i64,
    #[serde(rename = "IndexArn")]
    pub index_arn: String,
    /// Returned by the service on every vector index description.
    #[serde(
        rename = "Projection",
        skip_serializing_if = "Option::is_none",
        default
    )]
    pub projection: Option<Projection>,
}

/// A single change to a table's vector indexes, as carried by
/// `UpdateTable.VectorIndexUpdates`.
///
/// Exactly one action per element, mirroring `GlobalSecondaryIndexUpdate`. The
/// service accepts a list, so several changes may arrive in one request.
#[derive(Debug, Clone, PartialEq, Deserialize, Serialize, Default)]
pub struct VectorIndexUpdate {
    #[serde(rename = "Create", skip_serializing_if = "Option::is_none", default)]
    pub create: Option<VectorIndexSpecification>,
    #[serde(rename = "Delete", skip_serializing_if = "Option::is_none", default)]
    pub delete: Option<DeleteVectorIndexAction>,
}

/// Remove a vector index from an existing table.
///
/// Measured on 2026-08-06: the service accepts a delete of an index that is still
/// backfilling, and of one that is `ACTIVE`. Core therefore imposes no readiness
/// condition on deletion; an earlier instinct to forbid deleting a backfilling
/// index would have been stricter than the service.
#[derive(Debug, Clone, PartialEq, Deserialize, Serialize)]
pub struct DeleteVectorIndexAction {
    #[serde(rename = "IndexName")]
    pub index_name: String,
}

/// Message the service returns when a vector index is created whose name is taken
/// by an index that has finished building.
///
/// Measured on 2026-08-06, and paired with
/// [`VECTOR_INDEX_CREATE_IN_USE_PREFIX`]: the error *class* depends on the state
/// of the existing index, so a backend cannot report one message for both.
/// `ACTIVE` gives a `ValidationException` carrying this text.
/// Maximum vector indexes per table. Measured 2026-08-13: five are accepted,
/// six are refused, on both the create and the update path.
pub const MAX_VECTOR_INDEXES_PER_TABLE: usize = 5;

/// Vector indexes require on-demand billing. Measured 2026-08-13, identical on
/// `CreateTable` with `PROVISIONED` and on an `UpdateTable` that switches a
/// table holding vector indexes to `PROVISIONED`.
pub const VECTOR_INDEX_REQUIRES_PAY_PER_REQUEST: &str = "One or more parameter values were invalid: Vector indexes are only supported for \
     PAY_PER_REQUEST tables";

/// Message the service returns when an `UpdateTable` switches a table holding
/// vector indexes to `PROVISIONED` **and** carries `VectorIndexUpdates`.
///
/// Measured 2026-08-19 (probe P14) on a switch combined with deleting the last
/// vector index, which the service refuses even though the resulting state would
/// carry no vector index at all: net-effect evaluation applies to a combined
/// switch and create, not to a combined switch and delete. Distinct text from
/// [`VECTOR_INDEX_REQUIRES_PAY_PER_REQUEST`], which is what a plain switch
/// reports.
///
/// The service gives this text before it reads the table for any switch to
/// `PROVISIONED` that carries a vector index `Create` or `Delete` (measured
/// 2026-12-15 on a table that does not exist), and `handle_update_table`
/// answers it there.
pub const VECTOR_TABLE_REQUIRES_PAY_PER_REQUEST_MODE: &str = "One or more parameter values were invalid: Tables with vector indexes must be in \
     PAY_PER_REQUEST mode";

/// Per-table vector index limit exceeded on `CreateTable`.
///
/// The create and update paths differ in BOTH class and text for this one rule,
/// so they get separate constants rather than one shared message. Measured
/// 2026-08-13: `CreateTable` reports this as a `ValidationException`.
pub const VECTOR_INDEX_COUNT_LIMIT_CREATE: &str =
    "One or more parameter values were invalid: VectorIndex count exceeds the per-table limit of 5";

/// A second online GSI change while one is still being built.
///
/// The service answers an UpdateTable that creates a GSI, or deletes a GSI other
/// than the one building, while a GSI on the table is `CREATING` with this
/// LimitExceededException; the same sentence it uses for two index actions in
/// one request.
pub const ONLINE_INDEX_LIMIT: &str = "Subscriber limit exceeded: Only 1 online index can be \
     created or deleted simultaneously per table";

/// Per-table vector index limit exceeded on `UpdateTable`.
///
/// Measured 2026-08-13: reported as a `LimitExceededException`, not a
/// `ValidationException`, and with different wording from the create path.
pub const VECTOR_INDEX_COUNT_LIMIT_UPDATE: &str =
    "Subscriber limit exceeded: Number of vector secondary indexes exceeds per-table limit of 5";

/// A `SearchSchema` element names an attribute with no `AttributeDefinition`.
///
/// Measured 2026-08-13, same text on both paths. On `UpdateTable` the
/// definition must be present in THAT request, even when the attribute is
/// already declared on the table.
pub const VECTOR_SEARCH_SCHEMA_UNDECLARED: &str = "One or more parameter values were invalid: One element in SearchSchema is not defined in \
     attribute definitions";

/// The vector attribute must NOT appear in `AttributeDefinitions`.
///
/// The opposite of the rule for key attributes, and the reason a table
/// partition key cannot be used as the vector attribute on `CreateTable`: the
/// key must be declared, so declaring it trips this. Measured 2026-08-13.
#[must_use]
pub fn vector_attribute_conflicting_definition(attribute_name: &str) -> String {
    format!(
        "One or more parameter values were invalid: Conflicting attribute definition for \
         '{attribute_name}'. An attribute cannot be defined in AttributeDefinitions when used \
         as a VectorAttribute."
    )
}

/// The vector attribute collides with an existing key attribute.
///
/// Distinct from [`vector_attribute_conflicting_definition`]: seen on
/// `UpdateTable`, where the key is not re-declared in the request so the
/// conflicting-definition rule cannot fire first. The message embeds both
/// schemas, reporting the vector as type `L` with its dimension count.
/// Measured 2026-08-13.
#[must_use]
pub fn vector_attribute_redefines_key(
    attribute_name: &str,
    existing_type: &str,
    existing_key_type: &str,
    dimensions: u32,
) -> String {
    format!(
        "One or more parameter values were invalid: Attributes cannot be redefined. Please check \
         that your attribute has the same type as previously defined. Existing schema: \
         Schema:[SchemaElement: key{{{attribute_name}:{existing_type}:{existing_key_type}}}] \
         New schema: VectorIndexSchema:[VectorAttribute: key{{{attribute_name}:L:{dimensions}}}]"
    )
}

/// The message for an UpdateTable create whose vector attribute is already
/// used by an existing vector index with different `Dimensions`. Measured
/// live 2026-08-24 (us-east-1): `Create vConf(emb, 16)` against a table whose
/// `vidx0` declares `emb` at 4 answers exactly this, with both sides rendered
/// in the `VectorIndexSchema` shape (contrast the key-redefinition sibling
/// above, whose existing side is a key `Schema`). Same attribute with the
/// SAME dimensions is accepted (also measured).
#[must_use]
pub fn vector_attribute_redefines_vector(
    attribute_name: &str,
    existing_dimensions: u32,
    new_dimensions: u32,
) -> String {
    format!(
        "One or more parameter values were invalid: Attributes cannot be redefined. Please check \
         that your attribute has the same type as previously defined. Existing schema: \
         VectorIndexSchema:[VectorAttribute: key{{{attribute_name}:L:{existing_dimensions}}}] \
         New schema: VectorIndexSchema:[VectorAttribute: key{{{attribute_name}:L:{new_dimensions}}}]"
    )
}

pub const VECTOR_INDEX_ALREADY_EXISTS: &str = "Attempting to create an index which already exists";

/// Prefix of the message the service returns when the name is taken by an index
/// that is still being created. Measured on 2026-08-06; carried as a
/// `ResourceInUseException`, not a `ValidationException`, and continues
/// "  Table: {table} Index: {index}" with two spaces after the full stop.
pub const VECTOR_INDEX_CREATE_IN_USE_PREFIX: &str =
    "Attempt to change a resource which is still in use: Index is being created.";

/// Message the service returns when a vector index is deleted while its creation
/// is still in the resource-allocation phase.
///
/// Measured byte-exact on 2026-08-19 (probe P2), carried as a
/// `ResourceInUseException` with HTTP 400. Deleting a `CREATING` vector index is
/// phase-dependent: refused while the index reports `Backfilling: false`,
/// accepted once it reports `Backfilling: true`, which is why the text tells the
/// caller to retry rather than that the request was wrong.
///
/// A function rather than a bare constant because the service names both
/// resources, separated by a single space and with no comma:
/// "... is active. Table: t Index: i".
#[must_use]
pub fn vector_index_delete_in_allocation_phase(table_name: &str, index_name: &str) -> String {
    format!(
        "Attempt to change a resource which is still in use: Index creation is in resource \
         allocation phase. Retry deletion during backfilling phase or when the index is active. \
         Table: {table_name} Index: {index_name}"
    )
}

/// Refusal for a Query naming a vector index. Measured 2026-08-20; note the
/// trailing period, which the Scan variant does not have.
pub const VECTOR_INDEX_QUERY_NOT_SUPPORTED: &str =
    "Query operation not supported on this index type.";

/// Refusal for a Scan naming a vector index that is past its backfill.
/// Measured 2026-08-20.
pub const VECTOR_INDEX_SCAN_NOT_SUPPORTED: &str = "Scan operation not supported on this index type";

/// Prefix of the Scan refusal while a vector index is still backfilling;
/// continues with the index name. The service reuses the GSI wording even
/// though the index is a vector index. Measured 2026-08-20.
pub const VECTOR_INDEX_BACKFILLING_SCAN_PREFIX: &str =
    "Cannot read from backfilling global secondary index: ";

impl VectorIndexDescription {
    /// Reject a description whose reported state the service would never produce.
    ///
    /// Two rules, both measured rather than assumed (see
    /// [`VectorIndexDescription::backfilling`] for the observed lifecycle).
    ///
    /// `ACTIVE` with a backfill in flight is a contradiction. An index that has
    /// not finished being populated cannot answer a search completely, so
    /// reporting it ready makes a client's first search silently undercount, which
    /// is the failure RFC 236 guards against. `Backfilling: true` was only ever
    /// observed alongside `CREATING`.
    ///
    /// `ACTIVE` carrying the member at all, even `false`, is also rejected. The
    /// service removes it on completion rather than reporting `false`, matching the
    /// documented GSI behaviour, so a backend that keeps emitting it diverges on
    /// the wire from what a client is entitled to expect.
    ///
    /// A contradictory pair is a backend defect rather than anything the caller
    /// did, hence `InternalServerError`.
    ///
    /// # Errors
    /// Returns [`DynamoDbError::InternalServerError`](crate::error::DynamoDbError::InternalServerError)
    /// if the index is reported `ACTIVE` with any `backfilling` value present.
    pub fn validate_readiness(&self) -> Result<(), crate::error::DynamoDbError> {
        if !self.index_status.is_active() {
            return Ok(());
        }
        match self.backfilling {
            Some(true) => Err(crate::error::DynamoDbError::InternalServerError(format!(
                "vector index '{}' reported ACTIVE while still \
                 backfilling; it cannot serve complete results yet",
                self.index_name
            ))),
            Some(false) => Err(crate::error::DynamoDbError::InternalServerError(format!(
                "vector index '{}' reported ACTIVE with a \
                 Backfilling member; the service removes it once the index is \
                 active rather than reporting false",
                self.index_name
            ))),
            None => Ok(()),
        }
    }
}

impl TableDescription {
    /// Validate the reported readiness of every vector index on the table.
    ///
    /// Called on the paths that hand a description to a client, so a backend that
    /// reports a contradictory state is caught once, centrally, rather than each
    /// response path having to remember. No in-tree backend populates
    /// `vector_indexes` yet, so this guards the backend implementations to come
    /// rather than anything shipping today.
    ///
    /// # Errors
    /// Propagates the first failure from
    /// [`VectorIndexDescription::validate_readiness`].
    pub fn validate_vector_index_readiness(&self) -> Result<(), crate::error::DynamoDbError> {
        for index in self.vector_indexes.iter().flatten() {
            index.validate_readiness()?;
        }
        Ok(())
    }

    /// Apply the rules every description handed to a client obeys. Called on
    /// every path that does so (CreateTable, UpdateTable, DeleteTable,
    /// DescribeTable, RestoreTableFromBackup), so each rule holds centrally
    /// rather than in each response path or backend:
    ///
    /// - `TableThroughputModeSummary` mirrors `BillingModeSummary`.
    /// - `RestoreSummary` is reported only while the table is CREATING, and
    ///   then with `RestoreInProgress: true`. The service drops it once the
    ///   table is ACTIVE (measured on DynamoDB, and still absent 30 s later).
    ///   Backends report the summary whenever the table has a registered
    ///   restore.
    /// - A disabled `StreamSpecification` is omitted: the service carries the
    ///   member only while a stream is enabled (measured 2026-10-24 on the
    ///   disable response and on `DescribeTable` afterwards). Backends keep
    ///   the disabled specification stored, with the closed stream's view
    ///   type, so `DescribeStream` of that stream can still report it.
    /// - A DELETING table is described without `AttributeDefinitions`,
    ///   `KeySchema`, `CreationDateTime`, `WarmThroughput`,
    ///   `GlobalSecondaryIndexes`, `LocalSecondaryIndexes` and
    ///   `VectorIndexes` (measured on DynamoDB 2026-11-23, DeleteTable's answer
    ///   and DescribeTable at the start of the window, on-demand and
    ///   provisioned tables, with and without indexes, a vector index, a
    ///   stream, a table class, KMS encryption and an on-demand throughput
    ///   cap). The other members are kept. Later in the window the service
    ///   sends less: first without `StreamSpecification`, then only
    ///   `ItemCount`, `ProvisionedThroughput`, `TableArn`, `TableName`,
    ///   `TableSizeBytes` and `TableStatus`. Neither later stage is
    ///   reproduced.
    /// - A PAY_PER_REQUEST table reports `ReadCapacityUnits` and
    ///   `WriteCapacityUnits` 0, for the table and every GSI. See
    ///   [`Self::zero_on_demand_units`].
    /// - [`OnDemandThroughput::UNSET`] is omitted: the service reports no
    ///   `OnDemandThroughput` for a table whose ceilings went when it went
    ///   PROVISIONED, or once a request set both to -1 (measured 2026-12-15).
    pub fn prepare_for_response(&mut self) {
        self.populate_table_throughput_mode_summary();
        if self.on_demand_throughput == Some(OnDemandThroughput::UNSET) {
            self.on_demand_throughput = None;
        }
        if self
            .stream_specification
            .as_ref()
            .is_some_and(|s| !s.stream_enabled)
        {
            self.stream_specification = None;
        }
        if self.table_status != TableStatus::Creating {
            self.restore_summary = None;
        } else if let Some(summary) = self.restore_summary.as_mut() {
            summary.restore_in_progress = true;
        }
        self.populate_warm_throughput(super::epoch_seconds_now());
        self.zero_on_demand_units();
        if self.table_status == TableStatus::Deleting {
            // The service sends no `LastIncreaseDateTime` in DeleteTable's
            // answer after a raise (measured in us-east-1 on 2026-11-19).
            // DescribeTable while DELETING is not measured and answers alike.
            self.provisioned_throughput.last_increase_date_time = None;
            // After a decrease, DeleteTable's answer and DescribeTable while
            // DELETING have no `LastDecreaseDateTime` and count none
            // (measured in us-east-1 on 2026-11-19 and 2026-12-31).
            self.provisioned_throughput.last_decrease_date_time = None;
            self.provisioned_throughput.number_of_decreases_today = 0;
            self.key_schema.clear();
            self.attribute_definitions.clear();
            self.creation_date_time = None;
            self.warm_throughput = None;
            self.global_secondary_indexes = None;
            self.local_secondary_indexes = None;
            self.vector_indexes = None;
        }
    }

    /// Derive the `WarmThroughput` member of the table and of each global
    /// secondary index from the stored records (see
    /// [`super::WarmThroughputRecord::describe_for`] for the measured rules).
    /// Local secondary indexes carry none. Reached through
    /// [`Self::prepare_for_response`]; `now` is epoch seconds.
    pub fn populate_warm_throughput(&mut self, now: f64) {
        let pay_per_request = self
            .billing_mode_summary
            .as_ref()
            .is_some_and(|s| s.billing_mode == BillingMode::PayPerRequest);
        let table_defaults = super::WarmThroughputDefaults::for_billing(
            pay_per_request,
            self.provisioned_throughput.read_capacity_units,
            self.provisioned_throughput.write_capacity_units,
        );
        self.warm_throughput = super::WarmThroughputRecord::describe_for(
            self.warm_throughput_record.as_ref(),
            self.table_status == TableStatus::Creating,
            table_defaults,
            now,
        );
        for gsi in self.global_secondary_indexes.iter_mut().flatten() {
            let (rcu, wcu) = gsi.provisioned_throughput.as_ref().map_or((0, 0), |pt| {
                (pt.read_capacity_units, pt.write_capacity_units)
            });
            let defaults = super::WarmThroughputDefaults::for_billing(pay_per_request, rcu, wcu);
            // An index created with its table is CREATING while the table is;
            // one added by UpdateTable is CREATING while it backfills.
            let creating =
                self.table_status == TableStatus::Creating || gsi.index_status == "CREATING";
            gsi.warm_throughput = super::WarmThroughputRecord::describe_for(
                gsi.warm_throughput_record.as_ref(),
                creating,
                defaults,
                now,
            );
        }
    }

    /// Populate `TableThroughputModeSummary` as an exact mirror of
    /// `BillingModeSummary`. Reached through [`Self::prepare_for_response`].
    fn populate_table_throughput_mode_summary(&mut self) {
        self.table_throughput_mode_summary = self.billing_mode_summary.as_ref().map(Into::into);
    }

    /// Report units 0 and 0 for a PAY_PER_REQUEST table and its GSIs. The
    /// service does so from the UpdateTable answer that switches the table to
    /// PAY_PER_REQUEST on, and keeps the `LastIncreaseDateTime` of an earlier
    /// raise (measured in us-east-1 on 2026-12-28). Backends keep the stored
    /// units through the switch. The service also stamps
    /// `LastDecreaseDateTime` for the switch, which ExtendDB does not (#1197). The DELETING entry of an UpdateTable GSI `Delete` is added
    /// after this runs and follows the same rule (`list_deleting_indexes`).
    fn zero_on_demand_units(&mut self) {
        if !self
            .billing_mode_summary
            .as_ref()
            .is_some_and(|s| s.billing_mode == BillingMode::PayPerRequest)
        {
            return;
        }
        let gsis = self.global_secondary_indexes.iter_mut().flatten();
        let units = gsis
            .filter_map(|gsi| gsi.provisioned_throughput.as_mut())
            .chain(std::iter::once(&mut self.provisioned_throughput));
        for pt in units {
            pt.read_capacity_units = 0;
            pt.write_capacity_units = 0;
        }
    }
}

/// Full description of a Virtual `DynamoDB` table, returned by `CreateTable`,
/// `DeleteTable`, and `DescribeTable`.
/// Derives [`Default`] deliberately: a storage backend assembles this and must
/// be able to write `..Default::default()` so that adding a field here, for a
/// feature that backend does not implement, does not break its build. Note that
/// `#[non_exhaustive]` would defeat that, since it forbids functional update
/// syntax from other crates entirely.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Default)]
pub struct TableDescription {
    #[serde(rename = "TableName")]
    pub table_name: String,
    // KeySchema, AttributeDefinitions and CreationDateTime are omitted while the
    // table is DELETING ([`Self::prepare_for_response`] empties the first two
    // and sets the time to `None`), so they skip serialisation when empty or
    // `None`. Every other status has a key schema and a creation time (0.0 when
    // a backend could not read the stored one, sent as before).
    #[serde(rename = "KeySchema", default, skip_serializing_if = "Vec::is_empty")]
    pub key_schema: Vec<KeySchemaElement>,
    #[serde(
        rename = "AttributeDefinitions",
        default,
        skip_serializing_if = "Vec::is_empty"
    )]
    pub attribute_definitions: Vec<AttributeDefinition>,
    #[serde(rename = "TableStatus")]
    pub table_status: TableStatus,
    #[serde(
        rename = "CreationDateTime",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub creation_date_time: Option<f64>,
    #[serde(rename = "TableSizeBytes")]
    pub table_size_bytes: i64,
    #[serde(rename = "ItemCount")]
    pub item_count: i64,
    #[serde(rename = "TableArn")]
    pub table_arn: String,
    #[serde(rename = "TableId")]
    pub table_id: String,
    #[serde(rename = "ProvisionedThroughput")]
    pub provisioned_throughput: ProvisionedThroughputDescription,
    #[serde(rename = "BillingModeSummary", skip_serializing_if = "Option::is_none")]
    pub billing_mode_summary: Option<BillingModeSummary>,
    /// Populated by the engine via `prepare_for_response()` on every path
    /// that emits a description. Backends leave this `None` and
    /// must not assemble it independently.
    #[serde(
        rename = "TableThroughputModeSummary",
        skip_serializing_if = "Option::is_none"
    )]
    pub table_throughput_mode_summary: Option<TableThroughputModeSummary>,
    #[serde(
        rename = "GlobalSecondaryIndexes",
        skip_serializing_if = "Option::is_none"
    )]
    pub global_secondary_indexes: Option<Vec<GsiDescription>>,
    #[serde(
        rename = "LocalSecondaryIndexes",
        skip_serializing_if = "Option::is_none"
    )]
    pub local_secondary_indexes: Option<Vec<LsiDescription>>,
    #[serde(rename = "VectorIndexes", skip_serializing_if = "Option::is_none")]
    pub vector_indexes: Option<Vec<VectorIndexDescription>>,
    #[serde(
        rename = "StreamSpecification",
        skip_serializing_if = "Option::is_none"
    )]
    pub stream_specification: Option<StreamSpecification>,
    #[serde(rename = "LatestStreamArn", skip_serializing_if = "Option::is_none")]
    pub latest_stream_arn: Option<String>,
    #[serde(rename = "LatestStreamLabel", skip_serializing_if = "Option::is_none")]
    pub latest_stream_label: Option<String>,
    #[serde(rename = "DeletionProtectionEnabled")]
    pub deletion_protection_enabled: bool,
    #[serde(rename = "SSEDescription", skip_serializing_if = "Option::is_none")]
    pub sse_description: Option<SseDescription>,
    #[serde(rename = "TableClassSummary", skip_serializing_if = "Option::is_none")]
    pub table_class_summary: Option<serde_json::Value>,
    #[serde(
        rename = "OnDemandThroughput",
        skip_serializing_if = "Option::is_none",
        serialize_with = "OnDemandThroughput::serialize_set_members"
    )]
    pub on_demand_throughput: Option<OnDemandThroughput>,
    #[serde(rename = "RestoreSummary", skip_serializing_if = "Option::is_none")]
    pub restore_summary: Option<RestoreSummary>,
    /// Derived by [`Self::prepare_for_response`] from `warm_throughput_record`,
    /// the billing mode and the provisioned units; backends leave this `None`.
    #[serde(rename = "WarmThroughput", skip_serializing_if = "Option::is_none")]
    pub warm_throughput: Option<super::WarmThroughputDescription>,
    /// What the backend stored for the table, if a client ever set it. Not a
    /// wire member; see [`super::WarmThroughputRecord`]. Nothing acts on it.
    #[serde(skip)]
    pub warm_throughput_record: Option<super::WarmThroughputRecord>,
}

/// Details of a restore reported on the restored table's description.
///
/// `RestoreTableFromBackup` reports the source backup and an in-progress flag
/// on its response's `TableDescription`; the ground-truth runs of 2026-08-24
/// (us-east-1 and eu-west-2) pin `SourceBackupArn` and
/// `RestoreInProgress: true` there. Measured on DynamoDB: `SourceTableArn`
/// is set, `RestoreDateTime` equals the source backup's
/// `BackupCreationDateTime` (not the moment the restore ran), and
/// DescribeTable stops reporting the member once the table is ACTIVE
/// (applied to every description by `TableDescription::prepare_for_response`).
/// Member names from botocore 1.33.13 `service-2.json` shape `RestoreSummary`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RestoreSummary {
    #[serde(rename = "SourceBackupArn", skip_serializing_if = "Option::is_none")]
    pub source_backup_arn: Option<String>,
    #[serde(
        rename = "SourceTableArn",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub source_table_arn: Option<String>,
    #[serde(rename = "RestoreDateTime")]
    pub restore_date_time: f64,
    #[serde(rename = "RestoreInProgress")]
    pub restore_in_progress: bool,
}

/// `CreateTable` request body.
#[derive(Debug, Clone, PartialEq, Deserialize, Default)]
pub struct CreateTableInput {
    #[serde(rename = "TableName")]
    pub table_name: String,
    #[serde(rename = "KeySchema")]
    pub key_schema: Vec<KeySchemaElement>,
    #[serde(rename = "AttributeDefinitions")]
    pub attribute_definitions: Vec<AttributeDefinition>,
    #[serde(rename = "BillingMode")]
    pub billing_mode: Option<BillingMode>,
    #[serde(rename = "TableThroughputMode")]
    pub table_throughput_mode: Option<BillingMode>,
    #[serde(rename = "ProvisionedThroughput")]
    pub provisioned_throughput: Option<ProvisionedThroughput>,
    #[serde(rename = "GlobalSecondaryIndexes")]
    pub global_secondary_indexes: Option<Vec<GsiInput>>,
    #[serde(rename = "LocalSecondaryIndexes")]
    pub local_secondary_indexes: Option<Vec<LsiInput>>,
    #[serde(rename = "VectorIndexes")]
    pub vector_indexes: Option<Vec<VectorIndexSpecification>>,
    #[serde(rename = "StreamSpecification")]
    pub stream_specification: Option<StreamSpecification>,
    #[serde(rename = "SSESpecification")]
    pub sse_specification: Option<serde_json::Value>,
    #[serde(rename = "Tags")]
    pub tags: Option<Vec<Tag>>,
    #[serde(rename = "DeletionProtectionEnabled")]
    pub deletion_protection_enabled: Option<bool>,
    #[serde(rename = "TableClass")]
    pub table_class: Option<String>,
    #[serde(rename = "OnDemandThroughput")]
    pub on_demand_throughput: Option<OnDemandThroughput>,
    #[serde(rename = "WarmThroughput", default)]
    pub warm_throughput: Option<super::WarmThroughput>,
}

/// `CreateTable` response body.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct CreateTableOutput {
    #[serde(rename = "TableDescription")]
    pub table_description: TableDescription,
}

impl CreateTableInput {
    /// Resolve `TableThroughputMode` into the billing-mode slot.
    ///
    /// Measured 2026-08-21 against Amazon DynamoDB: `BillingMode` wins when
    /// both members are present (a conflict is not refused), and
    /// `TableThroughputMode` applies only when `BillingMode` is absent. Every
    /// downstream validation message phrases the mode as `BillingMode` either
    /// way, which resolving here reproduces without further changes. The
    /// member is consumed, so the storage layer only ever sees the resolved
    /// `billing_mode`.
    pub fn resolve_table_throughput_mode(&mut self) {
        self.billing_mode = self.billing_mode.or(self.table_throughput_mode.take());
    }
}

/// `DeleteTable` request body.
#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct DeleteTableInput {
    #[serde(rename = "TableName")]
    pub table_name: String,
}

/// `DeleteTable` response body.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct DeleteTableOutput {
    #[serde(rename = "TableDescription")]
    pub table_description: TableDescription,
}

/// `DescribeTable` request body.
#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct DescribeTableInput {
    #[serde(rename = "TableName")]
    pub table_name: String,
}

/// `DescribeTable` response body.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct DescribeTableOutput {
    #[serde(rename = "Table")]
    pub table: TableDescription,
}

/// `ListTables` request body.
#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct ListTablesInput {
    #[serde(rename = "Limit")]
    pub limit: Option<i32>,
    #[serde(rename = "ExclusiveStartTableName")]
    pub exclusive_start_table_name: Option<String>,
}

/// `ListTables` response body.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct ListTablesOutput {
    #[serde(rename = "TableNames")]
    pub table_names: Vec<String>,
    #[serde(
        rename = "LastEvaluatedTableName",
        skip_serializing_if = "Option::is_none"
    )]
    pub last_evaluated_table_name: Option<String>,
}

// --- UpdateTable ---

/// A single GSI update action within an `UpdateTable` request.
#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct GlobalSecondaryIndexUpdate {
    #[serde(rename = "Create", skip_serializing_if = "Option::is_none")]
    pub create: Option<CreateGsiAction>,
    #[serde(rename = "Update", skip_serializing_if = "Option::is_none")]
    pub update: Option<UpdateGsiAction>,
    #[serde(rename = "Delete", skip_serializing_if = "Option::is_none")]
    pub delete: Option<DeleteGsiAction>,
}

/// Create a new GSI on an existing table.
#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct CreateGsiAction {
    #[serde(rename = "IndexName")]
    pub index_name: String,
    #[serde(rename = "KeySchema")]
    pub key_schema: Vec<KeySchemaElement>,
    #[serde(rename = "Projection")]
    pub projection: Projection,
    #[serde(
        rename = "ProvisionedThroughput",
        skip_serializing_if = "Option::is_none"
    )]
    pub provisioned_throughput: Option<ProvisionedThroughput>,
    #[serde(rename = "WarmThroughput", default)]
    pub warm_throughput: Option<super::WarmThroughput>,
}

/// Delete an existing GSI from a table.
#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct DeleteGsiAction {
    #[serde(rename = "IndexName")]
    pub index_name: String,
}

/// Update an existing GSI.
///
/// `WarmThroughput` is stored and reported (see [`super::WarmThroughputRecord`]).
/// `ProvisionedThroughput` is stored as the index's throughput on a table
/// that is PROVISIONED before and after the request. Both throughput members
/// are read as opaque values, so that the engine answers a malformed one
/// with the service's member-path sentence and refuses an `Update` carrying
/// `OnDemandThroughput`, with or without `WarmThroughput`, instead of
/// accepting it and dropping the member.
#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct UpdateGsiAction {
    #[serde(rename = "IndexName")]
    pub index_name: String,
    #[serde(rename = "WarmThroughput", default)]
    pub warm_throughput: Option<super::WarmThroughput>,
    #[serde(rename = "ProvisionedThroughput", default)]
    pub provisioned_throughput: Option<serde_json::Value>,
    #[serde(rename = "OnDemandThroughput", default)]
    pub on_demand_throughput: Option<serde_json::Value>,
}

impl UpdateGsiAction {
    /// Whether the action carries `ProvisionedThroughput` or
    /// `OnDemandThroughput`.
    #[must_use]
    pub fn carries_throughput(&self) -> bool {
        self.provisioned_throughput.is_some() || self.on_demand_throughput.is_some()
    }

    /// The action's `ProvisionedThroughput`, or `None` when it carries none or
    /// one that is not a throughput (which the engine refuses before a backend
    /// sees the request).
    #[must_use]
    pub fn provisioned_throughput_units(&self) -> Option<ProvisionedThroughput> {
        serde_json::from_value(self.provisioned_throughput.clone()?).ok()
    }
}

/// `UpdateTable` request body.
#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct UpdateTableInput {
    #[serde(rename = "TableName")]
    pub table_name: String,
    #[serde(rename = "BillingMode")]
    pub billing_mode: Option<BillingMode>,
    #[serde(rename = "TableThroughputMode")]
    pub table_throughput_mode: Option<BillingMode>,
    #[serde(rename = "ProvisionedThroughput")]
    pub provisioned_throughput: Option<ProvisionedThroughput>,
    #[serde(rename = "DeletionProtectionEnabled")]
    pub deletion_protection_enabled: Option<bool>,
    #[serde(rename = "GlobalSecondaryIndexUpdates")]
    pub global_secondary_index_updates: Option<Vec<GlobalSecondaryIndexUpdate>>,
    #[serde(rename = "AttributeDefinitions")]
    pub attribute_definitions: Option<Vec<AttributeDefinition>>,
    #[serde(rename = "StreamSpecification")]
    pub stream_specification: Option<StreamSpecification>,
    #[serde(rename = "TableClass")]
    pub table_class: Option<String>,
    #[serde(rename = "OnDemandThroughput")]
    pub on_demand_throughput: Option<OnDemandThroughput>,
    /// Vector index changes. `None` and an empty list both mean no change, so an
    /// ordinary `UpdateTable` against a backend without vector support is
    /// unaffected.
    #[serde(rename = "VectorIndexUpdates", default)]
    pub vector_index_updates: Option<Vec<VectorIndexUpdate>>,
    #[serde(rename = "WarmThroughput", default)]
    pub warm_throughput: Option<super::WarmThroughput>,
    /// Accepted so that a request carrying it is recognised: `UpdateTable`
    /// does not act on it (as before), but a table-level `WarmThroughput`
    /// beside it is refused with the service's sentence.
    #[serde(rename = "SSESpecification", default)]
    pub sse_specification: Option<serde_json::Value>,
    /// Read so that a value that is not a list of objects is refused, as the
    /// service refuses it. `UpdateTable` does not act on it.
    #[serde(rename = "ReplicaUpdates", default)]
    pub replica_updates: Option<Vec<serde_json::Map<String, serde_json::Value>>>,
}

/// `UpdateTable` response body.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct UpdateTableOutput {
    #[serde(rename = "TableDescription")]
    pub table_description: TableDescription,
}

impl UpdateTableInput {
    /// Resolve `TableThroughputMode` into the billing-mode slot.
    ///
    /// Same measured rule as [`CreateTableInput::resolve_table_throughput_mode`]:
    /// `BillingMode` wins when both members are present, no conflict refusal.
    /// The member is consumed, so the storage layer only ever sees the
    /// resolved `billing_mode`.
    pub fn resolve_table_throughput_mode(&mut self) {
        self.billing_mode = self.billing_mode.or(self.table_throughput_mode.take());
    }

    /// The on-demand ceilings a table stores once `self` applies to it, read
    /// inside the backend's write: `on_demand` when the table is
    /// `PAY_PER_REQUEST` and `stored` its ceilings. `None` leaves them as
    /// stored. A table keeps its ceilings only while it is `PAY_PER_REQUEST`:
    /// they go when it goes `PROVISIONED`, and a switch back does not bring
    /// them back. A member the request leaves out keeps the stored ceiling. A
    /// -1 is stored as absent, so both members at -1 store
    /// [`OnDemandThroughput::UNSET`]: `DynamoDB` reports a -1 that the request
    /// sets in the `UpdateTable` answer, and leaves it out of the
    /// description within 6 s (the merge measured in us-east-1 on
    /// 2026-11-13, 2026-11-14 and 2026-12-15, the -1 on 2026-12-15).
    #[must_use]
    pub fn on_demand_after(
        &self,
        on_demand: bool,
        stored: Option<&OnDemandThroughput>,
    ) -> Option<OnDemandThroughput> {
        let stays_on_demand = on_demand && self.billing_mode != Some(BillingMode::Provisioned);
        let Some(sent) = &self.on_demand_throughput else {
            return (self.billing_mode.is_some() && !stays_on_demand)
                .then_some(OnDemandThroughput::UNSET);
        };
        let stored = stored.filter(|_| stays_on_demand);
        let kept = |sent: Option<i64>, stored: Option<i64>| sent.or(stored).filter(|&u| u != -1);
        Some(OnDemandThroughput {
            max_read_request_units: kept(
                sent.max_read_request_units,
                stored.and_then(|s| s.max_read_request_units),
            ),
            max_write_request_units: kept(
                sent.max_write_request_units,
                stored.and_then(|s| s.max_write_request_units),
            ),
        })
    }
}

// --- TTL ---

/// TTL status for a table.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum TimeToLiveStatus {
    /// TTL is enabled and the expiration queue covers every item.
    Enabled,
    /// TTL has been requested and the queue backfill has not yet finished.
    /// Writes made in this state are TTL-tracked; pre-existing items are
    /// still being registered.
    Enabling,
    /// TTL is disabled.
    Disabled,
    /// TTL has been disabled and the old expiration queue is still being
    /// drained. No further expirations happen in this state.
    Disabling,
}

/// TTL description returned by `DescribeTimeToLive` and `UpdateTimeToLive`.
///
/// Deserializable because a backup records it (`BackupTableDefinition`) for
/// `DescribeBackup`'s `SourceTableFeatureDetails.TimeToLiveDescription`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TimeToLiveDescription {
    #[serde(rename = "TimeToLiveStatus")]
    pub time_to_live_status: TimeToLiveStatus,
    #[serde(rename = "AttributeName", skip_serializing_if = "Option::is_none")]
    pub attribute_name: Option<String>,
}

/// `DescribeTimeToLive` request body.
#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct DescribeTimeToLiveInput {
    #[serde(rename = "TableName")]
    pub table_name: String,
}

/// `DescribeTimeToLive` response body.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct DescribeTimeToLiveOutput {
    #[serde(rename = "TimeToLiveDescription")]
    pub time_to_live_description: TimeToLiveDescription,
}

/// `UpdateTimeToLive` request body.
#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct UpdateTimeToLiveInput {
    #[serde(rename = "TableName")]
    pub table_name: String,
    #[serde(rename = "TimeToLiveSpecification")]
    pub time_to_live_specification: TimeToLiveSpecification,
}

/// TTL specification for `UpdateTimeToLive`.
#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct TimeToLiveSpecification {
    #[serde(rename = "Enabled")]
    pub enabled: bool,
    #[serde(rename = "AttributeName")]
    pub attribute_name: String,
}

/// `UpdateTimeToLive` response body.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct UpdateTimeToLiveOutput {
    #[serde(rename = "TimeToLiveSpecification")]
    pub time_to_live_specification: TimeToLiveSpecificationOutput,
}

/// TTL specification in responses (uses status enum instead of bool).
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct TimeToLiveSpecificationOutput {
    #[serde(rename = "AttributeName")]
    pub attribute_name: String,
    #[serde(rename = "Enabled")]
    pub enabled: bool,
}

// --- Tags ---

/// `TagResource` request body.
#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct TagResourceInput {
    #[serde(rename = "ResourceArn")]
    pub resource_arn: String,
    /// `None` when absent or null.
    #[serde(rename = "Tags")]
    pub tags: Option<Vec<Tag>>,
}

/// `UntagResource` request body.
#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct UntagResourceInput {
    #[serde(rename = "ResourceArn")]
    pub resource_arn: String,
    /// `None` when absent or null.
    #[serde(rename = "TagKeys")]
    pub tag_keys: Option<Vec<String>>,
}

/// `ListTagsOfResource` request body.
#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct ListTagsOfResourceInput {
    #[serde(rename = "ResourceArn")]
    pub resource_arn: String,
    #[serde(rename = "NextToken")]
    pub next_token: Option<String>,
}

/// `ListTagsOfResource` response body.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct ListTagsOfResourceOutput {
    #[serde(rename = "Tags")]
    pub tags: Vec<Tag>,
    #[serde(rename = "NextToken", skip_serializing_if = "Option::is_none")]
    pub next_token: Option<String>,
}

// --- DescribeLimits ---

/// `DescribeLimits` response body.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct DescribeLimitsOutput {
    #[serde(rename = "AccountMaxReadCapacityUnits")]
    pub account_max_read_capacity_units: i64,
    #[serde(rename = "AccountMaxWriteCapacityUnits")]
    pub account_max_write_capacity_units: i64,
    #[serde(rename = "TableMaxReadCapacityUnits")]
    pub table_max_read_capacity_units: i64,
    #[serde(rename = "TableMaxWriteCapacityUnits")]
    pub table_max_write_capacity_units: i64,
}

#[cfg(test)]
mod tests {
    use super::*;

    /// `TableThroughputMode` is accepted and honoured by Amazon DynamoDB as a
    /// fallback alias of `BillingMode` (measured 2026-08-21: CreateTable with
    /// only `TableThroughputMode: PAY_PER_REQUEST` returns 200 with a
    /// PAY_PER_REQUEST `BillingModeSummary`, on plain and vector-indexed tables
    /// alike). An earlier version of this type deliberately ignored the member
    /// because it does not exist in the SDK model (checked against
    /// aws-sdk-dynamodb 1.119.0, where it still does not appear); that reasoning
    /// was sound, but the SDK model lagged the service, and the measurement
    /// supersedes it. Do not re-remove the member on SDK-model grounds.
    #[test]
    fn create_table_honours_the_table_throughput_mode_member() {
        let json = r#"{
            "TableName": "t",
            "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
            "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
            "TableThroughputMode": "PAY_PER_REQUEST"
        }"#;
        let mut input: CreateTableInput = serde_json::from_str(json).unwrap();
        assert_eq!(
            input.table_throughput_mode,
            Some(BillingMode::PayPerRequest)
        );
        assert_eq!(input.billing_mode, None, "the member is not BillingMode");
        input.resolve_table_throughput_mode();
        assert_eq!(
            input.billing_mode,
            Some(BillingMode::PayPerRequest),
            "alone, the member must resolve into the billing-mode slot"
        );
        assert_eq!(
            input.table_throughput_mode, None,
            "resolution consumes the member; storage sees only billing_mode"
        );
    }

    /// Measured 2026-08-21: when both members are present, `BillingMode` wins
    /// whatever the other member says. A conflict is not refused.
    #[test]
    fn create_table_billing_mode_wins_over_table_throughput_mode() {
        let json = r#"{
            "TableName": "t",
            "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
            "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
            "BillingMode": "PROVISIONED",
            "TableThroughputMode": "PAY_PER_REQUEST"
        }"#;
        let mut input: CreateTableInput = serde_json::from_str(json).unwrap();
        input.resolve_table_throughput_mode();
        assert_eq!(input.billing_mode, Some(BillingMode::Provisioned));
        assert_eq!(input.table_throughput_mode, None);
    }

    #[test]
    fn create_table_billing_mode_still_wins_when_present() {
        let json = r#"{
            "TableName": "t",
            "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
            "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
            "BillingMode": "PAY_PER_REQUEST"
        }"#;
        let input: CreateTableInput = serde_json::from_str(json).unwrap();
        assert_eq!(input.billing_mode, Some(BillingMode::PayPerRequest));
    }

    /// The UpdateTable twin of the CreateTable test above: the member is
    /// honoured as a fallback alias, resolved by the same measured rule.
    #[test]
    fn update_table_honours_the_table_throughput_mode_member() {
        let json = r#"{"TableName": "t", "TableThroughputMode": "PROVISIONED"}"#;
        let mut input: UpdateTableInput = serde_json::from_str(json).unwrap();
        assert_eq!(input.billing_mode, None);
        input.resolve_table_throughput_mode();
        assert_eq!(input.billing_mode, Some(BillingMode::Provisioned));
        assert_eq!(input.table_throughput_mode, None);
    }

    #[test]
    fn update_table_billing_mode_wins_over_table_throughput_mode() {
        let json = r#"{"TableName": "t", "BillingMode": "PAY_PER_REQUEST",
                       "TableThroughputMode": "PROVISIONED"}"#;
        let mut input: UpdateTableInput = serde_json::from_str(json).unwrap();
        input.resolve_table_throughput_mode();
        assert_eq!(input.billing_mode, Some(BillingMode::PayPerRequest));
        assert_eq!(
            input.table_throughput_mode, None,
            "the losing member is still consumed"
        );
    }

    /// The ceilings a table stores after an `UpdateTable`, from its billing
    /// mode and its stored ceilings; `None` leaves them as stored.
    #[test]
    fn on_demand_after_merges_on_an_on_demand_table_and_clears_on_a_switch() {
        let odt = |r, w| {
            Some(OnDemandThroughput {
                max_read_request_units: r,
                max_write_request_units: w,
            })
        };
        let ten = odt(Some(10), Some(10));
        // The request's members, whether the table is PAY_PER_REQUEST, what
        // it stores, and what it stores after. A stored -1 comes from a
        // version that stored the request's object as sent.
        for (members, on_demand, stored, expected) in [
            (
                serde_json::json!({"OnDemandThroughput": {"MaxReadRequestUnits": -1}}),
                true,
                odt(Some(5), Some(9)),
                odt(None, Some(9)),
            ),
            (
                serde_json::json!({"OnDemandThroughput": {"MaxReadRequestUnits": -1, "MaxWriteRequestUnits": -1}}),
                true,
                odt(None, Some(9)),
                odt(None, None),
            ),
            (
                serde_json::json!({"OnDemandThroughput": {"MaxWriteRequestUnits": 7}}),
                true,
                odt(Some(100), None),
                odt(Some(100), Some(7)),
            ),
            (
                serde_json::json!({"OnDemandThroughput": {"MaxWriteRequestUnits": 40}}),
                true,
                odt(Some(-1), Some(-1)),
                odt(None, Some(40)),
            ),
            (
                serde_json::json!({"OnDemandThroughput": {"MaxReadRequestUnits": 6}}),
                false,
                ten.clone(),
                odt(Some(6), None),
            ),
            (
                serde_json::json!({"BillingMode": "PAY_PER_REQUEST"}),
                false,
                ten.clone(),
                odt(None, None),
            ),
            (
                serde_json::json!({"BillingMode": "PAY_PER_REQUEST"}),
                true,
                ten.clone(),
                None,
            ),
            (
                serde_json::json!({"BillingMode": "PROVISIONED"}),
                true,
                ten.clone(),
                odt(None, None),
            ),
            (
                serde_json::json!({"BillingMode": "PAY_PER_REQUEST",
                "OnDemandThroughput": {"MaxWriteRequestUnits": 3}}),
                false,
                ten.clone(),
                odt(None, Some(3)),
            ),
            (
                serde_json::json!({"DeletionProtectionEnabled": true}),
                true,
                ten.clone(),
                None,
            ),
        ] {
            let mut body = members.clone();
            body["TableName"] = "t".into();
            let input: UpdateTableInput = serde_json::from_value(body).unwrap();
            assert_eq!(
                input.on_demand_after(on_demand, stored.as_ref()),
                expected,
                "{members} {on_demand}"
            );
        }
    }

    /// The mirror is a pure function of the billing-mode summary: same mode,
    /// same timestamp, absent when the sibling is absent.
    #[test]
    fn table_throughput_mode_summary_mirrors_billing_mode_summary() {
        let mut desc = TableDescription {
            billing_mode_summary: Some(BillingModeSummary {
                billing_mode: BillingMode::PayPerRequest,
                last_update_to_pay_per_request_date_time: Some(1787276378.446),
            }),
            ..Default::default()
        };
        desc.populate_table_throughput_mode_summary();
        let ttms = desc.table_throughput_mode_summary.as_ref().unwrap();
        assert_eq!(ttms.table_throughput_mode, BillingMode::PayPerRequest);
        assert_eq!(
            ttms.last_update_to_pay_per_request_date_time,
            Some(1787276378.446)
        );

        desc.billing_mode_summary = None;
        desc.populate_table_throughput_mode_summary();
        assert_eq!(desc.table_throughput_mode_summary, None);
    }

    /// `RestoreSummary` survives only while CREATING, with
    /// `RestoreInProgress: true`; every other status drops it, whichever
    /// operation returns the description.
    #[test]
    fn restore_summary_is_reported_only_while_creating() {
        let restored = |status| TableDescription {
            table_status: status,
            restore_summary: Some(RestoreSummary {
                source_backup_arn: Some("b".to_owned()),
                source_table_arn: Some("t".to_owned()),
                restore_date_time: 1.0,
                restore_in_progress: false,
            }),
            ..Default::default()
        };
        let mut creating = restored(TableStatus::Creating);
        creating.prepare_for_response();
        let summary = creating.restore_summary.expect("kept while CREATING");
        assert!(summary.restore_in_progress);
        assert_eq!(summary.source_table_arn.as_deref(), Some("t"));

        for status in [
            TableStatus::Active,
            TableStatus::Updating,
            TableStatus::Deleting,
        ] {
            let mut done = restored(status);
            done.prepare_for_response();
            assert!(done.restore_summary.is_none(), "{status:?}");
            let json = serde_json::to_value(&done).unwrap();
            assert!(json.get("RestoreSummary").is_none(), "{status:?}");
        }
    }

    /// A description carrying every member a table can have, ACTIVE unless
    /// `status` says otherwise, on-demand or provisioned.
    fn full_description(status: &str, on_demand: bool) -> TableDescription {
        let mut json = serde_json::json!({
            "TableName": "t",
            "TableStatus": status,
            "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
            "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
            "CreationDateTime": 1_700_000_000.0,
            "TableSizeBytes": 0,
            "ItemCount": 0,
            "TableArn": "arn",
            "TableId": "id",
            "ProvisionedThroughput": {
                "ReadCapacityUnits": 0, "WriteCapacityUnits": 0, "NumberOfDecreasesToday": 0,
                "LastIncreaseDateTime": 1_700_000_100.0
            },
            "DeletionProtectionEnabled": false,
            "GlobalSecondaryIndexes": [],
            "LocalSecondaryIndexes": [],
            "VectorIndexes": [{
                "IndexName": "v", "VectorAttribute": {"AttributeName": "emb"},
                "Dimensions": 3, "DistanceFunction": "COSINE", "IndexStatus": "ACTIVE",
                "IndexSizeBytes": 0, "ItemCount": 0, "IndexArn": ""
            }],
            "StreamSpecification": {"StreamEnabled": true, "StreamViewType": "NEW_IMAGE"},
            "LatestStreamArn": "stream",
            "LatestStreamLabel": "label",
            "TableClassSummary": {"TableClass": "STANDARD"},
            "SSEDescription": {"Status": "ENABLED", "SSEType": "KMS"},
            "OnDemandThroughput": {"MaxReadRequestUnits": 1, "MaxWriteRequestUnits": 1},
        });
        if on_demand {
            json["BillingModeSummary"] = serde_json::json!({"BillingMode": "PAY_PER_REQUEST"});
        }
        serde_json::from_value(json).unwrap()
    }

    /// The members of a description once `prepare_for_response` has run.
    fn response_members(mut desc: TableDescription) -> Vec<String> {
        desc.prepare_for_response();
        let json = serde_json::to_value(&desc).unwrap();
        let mut names: Vec<String> = json.as_object().unwrap().keys().cloned().collect();
        names.sort();
        names
    }

    /// A DELETING table is described with the members the service keeps and
    /// without the seven it drops; an ACTIVE or UPDATING table keeps all of
    /// them. The description still deserializes.
    #[test]
    fn a_deleting_description_omits_the_members_the_service_drops() {
        let kept = [
            "DeletionProtectionEnabled",
            "ItemCount",
            "LatestStreamArn",
            "LatestStreamLabel",
            "OnDemandThroughput",
            "ProvisionedThroughput",
            "SSEDescription",
            "StreamSpecification",
            "TableArn",
            "TableClassSummary",
            "TableId",
            "TableName",
            "TableSizeBytes",
            "TableStatus",
        ];
        // An on-demand table also carries the two billing summaries.
        let on_demand: Vec<&str> = {
            let mut all = kept.to_vec();
            all.extend(["BillingModeSummary", "TableThroughputModeSummary"]);
            all.sort_unstable();
            all
        };
        assert_eq!(
            response_members(full_description("DELETING", true)),
            on_demand
        );
        assert_eq!(response_members(full_description("DELETING", false)), kept);

        let dropped = [
            "AttributeDefinitions",
            "CreationDateTime",
            "GlobalSecondaryIndexes",
            "KeySchema",
            "LocalSecondaryIndexes",
            "VectorIndexes",
            "WarmThroughput",
        ];
        for status in ["ACTIVE", "UPDATING", "CREATING"] {
            let members = response_members(full_description(status, true));
            // A CREATING table has no warm throughput to report.
            let expected = dropped
                .iter()
                .filter(|name| status != "CREATING" || **name != "WarmThroughput")
                .chain(&kept);
            for name in expected {
                assert!(members.iter().any(|m| m == name), "{status} keeps {name}");
            }
        }

        let mut deleting = full_description("DELETING", true);
        deleting.prepare_for_response();
        let json = serde_json::to_value(&deleting).unwrap();
        let back: TableDescription = serde_json::from_value(json).unwrap();
        assert_eq!(back.table_status, TableStatus::Deleting);
        assert!(back.key_schema.is_empty() && back.creation_date_time.is_none());
        assert_eq!(back.provisioned_throughput.last_increase_date_time, None);
        let mut active = full_description("ACTIVE", false);
        active.prepare_for_response();
        assert_eq!(
            active.provisioned_throughput.last_increase_date_time,
            Some(1_700_000_100.0)
        );
    }

    /// Wire shape: the timestamp member is omitted, not null, when absent,
    /// matching the sibling summary's serialisation.
    #[test]
    fn table_throughput_mode_summary_omits_absent_timestamp() {
        let json = serde_json::to_string(&TableThroughputModeSummary {
            table_throughput_mode: BillingMode::PayPerRequest,
            last_update_to_pay_per_request_date_time: None,
        })
        .unwrap();
        assert_eq!(json, r#"{"TableThroughputMode":"PAY_PER_REQUEST"}"#);
    }

    #[test]
    fn on_demand_throughput_round_trips_json() {
        let odt = OnDemandThroughput {
            max_read_request_units: Some(100),
            max_write_request_units: Some(50),
        };
        let json = serde_json::to_value(&odt).unwrap();
        assert_eq!(json["MaxReadRequestUnits"], 100);
        assert_eq!(json["MaxWriteRequestUnits"], 50);
        let parsed: OnDemandThroughput = serde_json::from_value(json).unwrap();
        assert_eq!(parsed, odt);
    }

    /// An answer leaves a ceiling that the table does not have out of
    /// `OnDemandThroughput`, as `DynamoDB` does (the raw `DescribeTable` body,
    /// measured in us-east-1 on 2026-12-15). SDKs drop a `null` member, so the
    /// wire tests cannot see it.
    #[test]
    fn an_answer_leaves_an_absent_ceiling_out() {
        for (read, write, answer) in [
            (Some(5), None, serde_json::json!({"MaxReadRequestUnits": 5})),
            (
                None,
                Some(9),
                serde_json::json!({"MaxWriteRequestUnits": 9}),
            ),
            (
                Some(5),
                Some(9),
                serde_json::json!({"MaxReadRequestUnits": 5, "MaxWriteRequestUnits": 9}),
            ),
        ] {
            let ceilings = Some(OnDemandThroughput {
                max_read_request_units: read,
                max_write_request_units: write,
            });
            let table = TableDescription {
                on_demand_throughput: ceilings.clone(),
                ..Default::default()
            };
            let source = crate::types::SourceTableDetails {
                on_demand_throughput: ceilings,
                ..Default::default()
            };
            for (shape, json) in [
                ("TableDescription", serde_json::to_value(&table).unwrap()),
                ("SourceTableDetails", serde_json::to_value(&source).unwrap()),
            ] {
                assert_eq!(
                    json["OnDemandThroughput"], answer,
                    "{shape} {read:?} {write:?}"
                );
            }
        }
    }

    #[test]
    fn on_demand_throughput_deserializes_from_input() {
        let input_json = r#"{"MaxReadRequestUnits": 10, "MaxWriteRequestUnits": 5}"#;
        let odt: OnDemandThroughput = serde_json::from_str(input_json).unwrap();
        assert_eq!(odt.max_read_request_units, Some(10));
        assert_eq!(odt.max_write_request_units, Some(5));
    }

    #[test]
    fn sse_description_serializes_with_kms_arn() {
        let sse = SseDescription {
            status: "ENABLED".to_string(),
            sse_type: Some(SseType::KMS),
            kms_master_key_arn: Some("arn:aws:kms:us-east-1:123456789012:key/default".to_string()),
        };
        let json = serde_json::to_value(&sse).unwrap();
        assert_eq!(json["Status"], "ENABLED");
        assert_eq!(json["SSEType"], "KMS");
        assert_eq!(
            json["KMSMasterKeyArn"],
            "arn:aws:kms:us-east-1:123456789012:key/default"
        );
    }

    #[test]
    fn sse_description_omits_none_fields() {
        let sse = SseDescription {
            status: "ENABLED".to_string(),
            sse_type: None,
            kms_master_key_arn: None,
        };
        let json = serde_json::to_value(&sse).unwrap();
        assert_eq!(json["Status"], "ENABLED");
        assert!(json.get("SSEType").is_none());
        assert!(json.get("KMSMasterKeyArn").is_none());
    }

    #[test]
    fn create_table_input_deserializes_on_demand_throughput() {
        let json = r#"{
            "TableName": "T",
            "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
            "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
            "OnDemandThroughput": {"MaxReadRequestUnits": 10, "MaxWriteRequestUnits": 5}
        }"#;
        let input: CreateTableInput = serde_json::from_str(json).unwrap();
        let odt = input.on_demand_throughput.unwrap();
        assert_eq!(odt.max_read_request_units, Some(10));
        assert_eq!(odt.max_write_request_units, Some(5));
    }
}

#[cfg(test)]
mod vector_search_schema_normalisation_tests {
    use super::{
        DistanceFunction, SearchSchemaElement, SearchSchemaElementType, VectorAttribute,
        VectorIndexSpecification,
    };

    fn spec(search_schema: Option<Vec<SearchSchemaElement>>) -> VectorIndexSpecification {
        VectorIndexSpecification {
            index_name: "vidx".to_owned(),
            dimensions: 4,
            distance_function: DistanceFunction::Cosine,
            vector_attribute: VectorAttribute {
                attribute_name: "emb".to_owned(),
            },
            search_schema,
            projection: None,
        }
    }

    fn hash() -> Vec<SearchSchemaElement> {
        vec![SearchSchemaElement {
            attribute_name: "tenant".to_owned(),
            element_type: SearchSchemaElementType::Hash,
        }]
    }

    /// An empty list and an absent member mean the same thing, so only one of them
    /// may reach storage. The service reports an absent member or a populated one
    /// and never an empty list, so storing `[]` would make DescribeTable echo a
    /// third state, and would let two backends differ on whether they collapsed it.
    #[test]
    fn an_empty_search_schema_becomes_absent() {
        let mut empty = spec(Some(Vec::new()));
        empty.normalize_search_schema();
        assert_eq!(empty.search_schema, None);
        assert_eq!(spec(Some(Vec::new())).search_schema_for_storage(), None);
    }

    #[test]
    fn a_populated_search_schema_is_left_alone() {
        let mut scoped = spec(Some(hash()));
        scoped.normalize_search_schema();
        assert_eq!(scoped.search_schema, Some(hash()));
        assert_eq!(
            spec(Some(hash())).search_schema_for_storage(),
            Some(hash().as_slice())
        );
    }

    #[test]
    fn an_absent_search_schema_stays_absent() {
        let mut unscoped = spec(None);
        unscoped.normalize_search_schema();
        assert_eq!(unscoped.search_schema, None);
        assert_eq!(spec(None).search_schema_for_storage(), None);
    }

    /// The two forms must agree, since one is applied on the request path and the
    /// other by the backends: a caller reaching storage directly must not be able
    /// to store a state the request path would have collapsed.
    #[test]
    fn the_owning_and_borrowing_forms_agree() {
        for schema in [None, Some(Vec::new()), Some(hash())] {
            let mut owned = spec(schema.clone());
            owned.normalize_search_schema();
            let borrowed = spec(schema).search_schema_for_storage().map(<[_]>::to_vec);
            assert_eq!(owned.search_schema, borrowed);
        }
    }
}

#[cfg(test)]
mod vector_index_readiness_tests {

    /// The enum must round-trip the service's own strings, and an unrecognised
    /// value must parse rather than fail: a new status appearing upstream should
    /// not turn DescribeTable into an outage.
    #[test]
    fn index_status_round_trips_the_service_values() {
        for (value, expected) in [
            ("\"CREATING\"", IndexStatus::Creating),
            ("\"UPDATING\"", IndexStatus::Updating),
            ("\"DELETING\"", IndexStatus::Deleting),
            ("\"ACTIVE\"", IndexStatus::Active),
        ] {
            let parsed: IndexStatus = serde_json::from_str(value).expect("parses");
            assert_eq!(parsed, expected, "{value}");
            assert_eq!(
                serde_json::to_string(&expected).expect("serialises"),
                value,
                "must serialise back to the service's spelling"
            );
        }
        let unknown: IndexStatus =
            serde_json::from_str("\"SOMETHING_NEW\"").expect("an unknown status must still parse");
        assert_eq!(unknown, IndexStatus::Unknown);
        assert!(!unknown.is_active(), "an unknown status is not serviceable");
    }
    use super::*;
    use crate::error::DynamoDbError;

    fn description(index_status: IndexStatus, backfilling: Option<bool>) -> VectorIndexDescription {
        VectorIndexDescription {
            index_name: "vidx".to_owned(),
            vector_attribute: VectorAttribute {
                attribute_name: "emb".to_owned(),
            },
            dimensions: 4,
            search_schema: None,
            distance_function: DistanceFunction::Cosine,
            index_status,
            backfilling,
            index_size_bytes: 0,
            item_count: 0,
            index_arn: "arn:aws:dynamodb:us-east-1:123456789012:table/t/index/vidx".to_owned(),
            projection: Some(Projection {
                projection_type: ProjectionType::All,
                non_key_attributes: None,
            }),
        }
    }

    /// The contradiction the invariant exists to catch.
    #[test]
    fn active_while_backfilling_is_rejected() {
        let err = description(IndexStatus::Active, Some(true))
            .validate_readiness()
            .expect_err("ACTIVE plus a backfill in flight must not be reportable");
        match err {
            DynamoDbError::InternalServerError(m) => {
                assert!(m.contains("vidx"), "should name the index: {m}");
                assert!(m.contains("backfilling"), "should say why: {m}");
            }
            other => panic!("expected InternalServerError, got {other:?}"),
        }
    }

    /// ACTIVE must not carry the member at all. The service removes it on
    /// completion rather than reporting false, so emitting false diverges on the
    /// wire from what a client is entitled to expect.
    #[test]
    fn active_carrying_the_member_at_all_is_rejected() {
        let err = description(IndexStatus::Active, Some(false))
            .validate_readiness()
            .expect_err("ACTIVE must not carry a Backfilling member");
        match err {
            DynamoDbError::InternalServerError(m) => {
                assert!(m.contains("removes it"), "should say why: {m}");
            }
            other => panic!("expected InternalServerError, got {other:?}"),
        }
    }

    /// The three states actually observed, in the order observed, must all be
    /// reportable. Measured on 2026-08-06 by adding an index to a table of 3000
    /// items with UpdateTable and polling through the 8.5 minute backfill.
    #[test]
    fn the_observed_lifecycle_is_reportable() {
        for (status, backfilling, when) in [
            (
                IndexStatus::Creating,
                Some(false),
                "t+0.01s, created, backfill not started",
            ),
            (IndexStatus::Creating, Some(true), "t+30.8s, backfilling"),
            (
                IndexStatus::Active,
                None,
                "t+511.5s, complete, member removed",
            ),
        ] {
            assert!(
                description(status, backfilling)
                    .validate_readiness()
                    .is_ok(),
                "observed state must be permitted ({when})"
            );
        }
    }

    /// Non-ACTIVE statuses are unconstrained: the rules are about not claiming
    /// readiness, so anything short of ACTIVE passes whatever the flag says.
    #[test]
    fn non_active_statuses_are_unconstrained() {
        for (status, backfilling) in [
            (IndexStatus::Creating, None),
            (IndexStatus::Deleting, Some(true)),
            (IndexStatus::Deleting, None),
            (IndexStatus::Updating, Some(false)),
        ] {
            assert!(
                description(status, backfilling)
                    .validate_readiness()
                    .is_ok(),
                "{status:?} with backfilling={backfilling:?} should be permitted"
            );
        }
    }

    /// The table-level check reports the offending index rather than passing
    /// because a sibling is fine.
    #[test]
    fn table_level_check_finds_a_bad_index_among_good_ones() {
        // Built the way a backend builds one, which is the pattern the contract
        // relies on for opt-out.
        let table = TableDescription {
            vector_indexes: Some(vec![
                description(IndexStatus::Active, None),
                description(IndexStatus::Active, Some(true)),
            ]),
            ..Default::default()
        };
        assert!(table.validate_vector_index_readiness().is_err());
    }

    #[test]
    fn a_table_with_no_vector_indexes_passes() {
        assert!(
            TableDescription::default()
                .validate_vector_index_readiness()
                .is_ok()
        );
        let table = TableDescription {
            vector_indexes: Some(Vec::new()),
            ..Default::default()
        };
        assert!(table.validate_vector_index_readiness().is_ok());
    }

    /// Wire shape. The service omitted `Backfilling` entirely for an ACTIVE index,
    /// so `None` must not serialise to `"Backfilling": null`, which a client would
    /// see as a different response.
    #[test]
    fn backfilling_is_omitted_from_the_wire_when_absent() {
        let json =
            serde_json::to_string(&description(IndexStatus::Active, None)).expect("serialises");
        assert!(
            !json.contains("Backfilling"),
            "absent must mean omitted, not null: {json}"
        );
        let json = serde_json::to_string(&description(IndexStatus::Creating, Some(true)))
            .expect("serialises");
        assert!(
            json.contains(r#""Backfilling":true"#),
            "present must serialise under the service's member name: {json}"
        );
    }

    /// A response without the member deserialises, which is the shape the service
    /// actually returned.
    #[test]
    fn a_response_without_backfilling_deserialises() {
        let json =
            serde_json::to_string(&description(IndexStatus::Active, None)).expect("serialises");
        let round_tripped: VectorIndexDescription =
            serde_json::from_str(&json).expect("deserialises without the member");
        assert_eq!(round_tripped.backfilling, None);
    }
}
