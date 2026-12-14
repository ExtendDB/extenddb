// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0
mod attribute_value;
mod backup;
mod batch;
mod bulk_operation;
mod capacity;
mod import_export;
mod item;
mod key_schema;
mod query;
mod stream;
mod table;
mod transaction;
mod warm_throughput;

pub(crate) use attribute_value::from_descriptor;
pub use attribute_value::{
    AttributeValue, EMPTY_ATTRIBUTE_VALUE, MULTI_ATTRIBUTE_VALUE, check_binaries, decode_base64,
    decode_padded_base64, is_base64_refusal,
};
pub use backup::{
    BackupDescription, BackupDetails, BackupSummary, ContinuousBackupsDescription,
    GlobalSecondaryIndexInfo, LocalSecondaryIndexInfo, PointInTimeRecoveryDescription,
    SourceTableDetails, SourceTableFeatureDetails,
};
pub use batch::{
    BatchGetItemInput, BatchGetItemOutput, BatchWriteItemInput, BatchWriteItemOutput,
    DeleteRequest, KeysAndAttributes, PutRequest, WriteRequest,
};
pub use bulk_operation::{
    BulkOperationBytes, BulkOperationDescription, BulkOperationInputFormat,
    BulkOperationPerformanceTier, BulkOperationStatus, BulkOperationSummary,
    BulkOperationTableDetail, BulkOperationUsage, BulkOperationVectorBytes,
    CancelBulkOperationInput, CancelBulkOperationOutput, DescribeBulkOperationInput,
    DescribeBulkOperationOutput, InputCompressionType, InputS3Configuration,
    ListBulkOperationsInput, ListBulkOperationsOutput, OutputS3Configuration, OutputType,
    S3SseAlgorithm, StartBulkPutItemsInput, StartBulkPutItemsOutput,
};
pub use capacity::{
    Capacity, ConsumedCapacity, ItemCollectionMetrics, ReturnConsumedCapacity,
    ReturnItemCollectionMetrics, ReturnValuesOnConditionCheckFailure, VectorCapacity,
};
pub use import_export::{
    CsvOptions, ExportDescription, ExportFormat, ExportStatus, ExportTableToPointInTimeInput,
    ExportTableToPointInTimeOutput, FileSource, ImportStatus, ImportTableDescription,
    ImportTableInput, ImportTableOutput, InputFormat, InputFormatOptions, TableCreationParameters,
};
pub use item::{
    AttributeValueUpdate, ConditionalOperator, DeleteItemInput, DeleteItemOutput,
    ExpectedAttributeValue, GetItemInput, GetItemOutput, Item, PutItemInput, PutItemOutput,
    ReturnValues, UpdateItemInput, UpdateItemOutput, attribute_value_size, extract_key,
    item_size_bytes,
};
pub use key_schema::{
    AttributeDefinition, IndexInfo, IndexType, KeySchemaElement, KeyType, PartitionedIndexes,
    ScalarAttributeType, TableKeyInfo, VectorIndexKeyInfo, hash_key_elements,
    is_multipart_key_schema, partition_indexes, range_key_elements,
};
pub use query::{
    Condition, QueryInput, QueryOutput, ScanInput, ScanOutput, Select, saturated_int32,
};
pub use stream::{
    DescribeStreamInput, DescribeStreamOutput, GetRecordsInput, GetRecordsOutput,
    GetShardIteratorInput, GetShardIteratorOutput, ListStreamsInput, ListStreamsOutput,
    SequenceNumberRange, Shard, ShardIteratorType, StreamDescription, StreamEventName,
    StreamRecord, StreamRecordData, StreamStatus, StreamSummary, UserIdentity,
};
pub use table::{
    BillingMode, BillingModeSummary, CreateGsiAction, CreateTableInput, CreateTableOutput,
    DeleteGsiAction, DeleteTableInput, DeleteTableOutput, DeleteVectorIndexAction,
    DescribeLimitsOutput, DescribeTableInput, DescribeTableOutput, DescribeTimeToLiveInput,
    DescribeTimeToLiveOutput, DistanceFunction, GlobalSecondaryIndexUpdate, GsiDescription,
    GsiInput, IndexStatus, ListTablesInput, ListTablesOutput, ListTagsOfResourceInput,
    ListTagsOfResourceOutput, LsiDescription, LsiInput, MAX_VECTOR_INDEXES_PER_TABLE,
    ONLINE_INDEX_LIMIT, OnDemandThroughput, Projection, ProjectionType, ProvisionedThroughput,
    ProvisionedThroughputDescription, RestoreSummary, SearchSchemaElement, SearchSchemaElementType,
    SseDescription, SseType, StreamSpecification, StreamViewType, TableDescription, TableStatus,
    Tag, TagResourceInput, TimeToLiveDescription, TimeToLiveSpecification,
    TimeToLiveSpecificationOutput, TimeToLiveStatus, UntagResourceInput, UpdateGsiAction,
    UpdateTableInput, UpdateTableOutput, UpdateTimeToLiveInput, UpdateTimeToLiveOutput,
    VECTOR_INDEX_ALREADY_EXISTS, VECTOR_INDEX_BACKFILLING_SCAN_PREFIX,
    VECTOR_INDEX_COUNT_LIMIT_CREATE, VECTOR_INDEX_COUNT_LIMIT_UPDATE,
    VECTOR_INDEX_CREATE_IN_USE_PREFIX, VECTOR_INDEX_QUERY_NOT_SUPPORTED,
    VECTOR_INDEX_REQUIRES_PAY_PER_REQUEST, VECTOR_INDEX_SCAN_NOT_SUPPORTED,
    VECTOR_SEARCH_SCHEMA_UNDECLARED, VECTOR_TABLE_REQUIRES_PAY_PER_REQUEST_MODE, VectorAttribute,
    VectorIndexDescription, VectorIndexSpecification, VectorIndexUpdate,
    vector_attribute_conflicting_definition, vector_attribute_redefines_key,
    vector_attribute_redefines_vector, vector_index_delete_in_allocation_phase,
};
pub use transaction::{
    CancellationReason, ItemResponse, TransactConditionCheck, TransactDelete, TransactGet,
    TransactGetItem, TransactGetItemsInput, TransactGetItemsOutput, TransactPut, TransactUpdate,
    TransactWriteItem, TransactWriteItemsInput, TransactWriteItemsOutput,
};
pub use warm_throughput::{
    ON_DEMAND_WARM_READ_UNITS, ON_DEMAND_WARM_WRITE_UNITS, WarmThroughput, WarmThroughputDefaults,
    WarmThroughputDescription, WarmThroughputRecord, WarmThroughputStatus, epoch_seconds_now,
};
