// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

namespace cpp doris
namespace java org.apache.doris.thrift

include "Exprs.thrift"
include "ExternalTableSchema.thrift"
include "Types.thrift"
include "Descriptors.thrift"
include "Partitions.thrift"
include "PlanNodes.thrift"

enum TDataSinkType {
    DATA_STREAM_SINK = 0,
    RESULT_SINK = 1,
    DATA_SPLIT_SINK = 2, // deprecated
    MYSQL_TABLE_SINK = 3,
    EXPORT_SINK = 4,
    OLAP_TABLE_SINK = 5,
    MEMORY_SCRATCH_SINK = 6,
    ODBC_TABLE_SINK = 7,
    RESULT_FILE_SINK = 8,
    JDBC_TABLE_SINK = 9,
    MULTI_CAST_DATA_STREAM_SINK = 10,
    GROUP_COMMIT_OLAP_TABLE_SINK = 11, // deprecated
    GROUP_COMMIT_BLOCK_SINK = 12,
    HIVE_TABLE_SINK = 13,
    ICEBERG_TABLE_SINK = 14,
    DICTIONARY_SINK = 15,
    BLACKHOLE_SINK = 16,
    TVF_TABLE_SINK = 17,
    MAXCOMPUTE_TABLE_SINK = 18,
    ICEBERG_DELETE_SINK = 19,
    ICEBERG_MERGE_SINK = 20,
    PAIMON_TABLE_SINK = 21,
    DELTALAKE_TABLE_SINK = 22,
}

enum TResultSinkType {
    MYSQL_PROTOCOL = 0,
    ARROW_FLIGHT_PROTOCOL = 1,
    FILE = 2,    // deprecated, should not be used any more. FileResultSink is covered by TRESULT_FILE_SINK for concurrent purpose.
}

enum TParquetCompressionType {
    SNAPPY = 0,
    GZIP = 1,
    BROTLI = 2,
    ZSTD = 3,
    LZ4 = 4,
    LZO = 5,
    BZ2 = 6,
    UNCOMPRESSED = 7,
    // Hadoop-framed (deprecated Parquet "LZ4") codec. Distinct from LZ4 above, which maps to
    // Arrow LZ4_RAW. Used by the Iceberg/Hive Parquet writers so the output stays readable by
    // engines that support only the Hadoop-framed LZ4 codec (e.g. Trino), matching what
    // Spark/Iceberg writes for `write.parquet.compression-codec=lz4`.
    LZ4_HADOOP = 8,
}

enum TParquetVersion {
    PARQUET_1_0 = 0,
    PARQUET_2_LATEST = 1,
}

enum TParquetDataType {
    BOOLEAN = 0,
    INT32 = 1,
    INT64 = 2,
    INT96 = 3,
    BYTE_ARRAY = 4,
    FLOAT = 5,
    DOUBLE = 6,
    FIXED_LEN_BYTE_ARRAY = 7,
}

enum TParquetDataLogicalType {
    UNDEFINED = 0,  // Not a real logical type
    STRING = 1,
    MAP = 2,
    LIST = 3,
    ENUM = 4,
    DECIMAL = 5,
    DATE = 6,
    TIME = 7,
    TIMESTAMP = 8,
    INTERVAL = 9,
    INT = 10,
    NIL = 11,  // Thrift NullType: annotates data that is always null
    JSON = 12,
    BSON = 13,
    UUID = 14,
    NONE = 15  // Not a real logical type; should always be last element
}

enum TParquetRepetitionType {
    REQUIRED = 0,
    REPEATED = 1,
    OPTIONAL = 2,
}

struct TParquetSchema {
    1: optional TParquetRepetitionType schema_repetition_type
    2: optional TParquetDataType schema_data_type
    3: optional string schema_column_name
    4: optional TParquetDataLogicalType schema_data_logical_type
}

struct TResultFileSinkOptions {
    1: required string file_path
    2: required PlanNodes.TFileFormatType file_format
    3: optional string column_separator    // only for csv
    4: optional string line_delimiter  // only for csv
    5: optional i64 max_file_size_bytes
    6: optional list<Types.TNetworkAddress> broker_addresses; // only for remote file
    7: optional map<string, string> broker_properties // only for remote file
    8: optional string success_file_name
    9: optional list<list<string>> schema            // for orc file
    10: optional map<string, string> file_properties // for orc file

    //note: use outfile with parquet format, have deprecated 9:schema and 10:file_properties
    //because when this info thrift to BE, BE hava to find useful info in string,
    //have to check by use string directly, and maybe not so efficient
    11: optional list<TParquetSchema> parquet_schemas
    12: optional TParquetCompressionType parquet_compression_type
    13: optional bool parquet_disable_dictionary
    14: optional TParquetVersion parquet_version
    15: optional string orc_schema

    16: optional bool delete_existing_files; // deprecated: FE now handles outfile cleanup and clears this flag before BE execution; kept for compatibility with older FE
    17: optional string file_suffix;
    18: optional bool with_bom;

    19: optional PlanNodes.TFileCompressType orc_compression_type;

    // Since we have changed the type mapping from Doris to Orc type,
    // using the Outfile to export Date/Datetime types will cause BE core dump
    // when only upgrading BE without upgrading FE.
    // orc_writer_version = 1 means doris FE is higher than version 2.1.5
    // orc_writer_version = 0 means doris FE is less than or equal to version 2.1.5
    20: optional i64 orc_writer_version;

    //iceberg write sink use int64
    //hive write sink use int96
    //export data to file use by user define properties
    21: optional bool enable_int96_timestamps
    // currently only for csv
    // TODO: merge with parquet_compression_type and orc_compression_type
    22: optional PlanNodes.TFileCompressType compression_type

    // Zero-pad the per-file index in the output file name to this many digits
    // (e.g. my_prefix_{fragment_instance_id}_00000.csv). 0 or unset means no
    // padding, preserving the historical name format. Used to make rollover
    // files sort lexicographically (so _00011 sorts after _00002).
    23: optional i32 file_name_padding
}

struct TMemoryScratchSink {

}

// Specification of one output destination of a plan fragment
struct TPlanFragmentDestination {
  // the globally unique fragment instance id
  1: required Types.TUniqueId fragment_instance_id

  // ... which is being executed on this server
  2: required Types.TNetworkAddress server
  3: optional Types.TNetworkAddress brpc_server
}

// Sink which forwards data to a remote plan fragment,
// according to the given output partition specification
// (ie, the m:1 part of an m:n data stream)
struct TDataStreamSink {
  // destination node id
  1: required Types.TPlanNodeId dest_node_id

  // Specification of how the output of a fragment is partitioned.
  // If the partitioning type is UNPARTITIONED, the output is broadcast
  // to each destination host.
  2: required Partitions.TDataPartition output_partition

  3: optional bool ignore_not_found

  // per-destination projections
  4: optional list<Exprs.TExpr> output_exprs

  // project output tuple id
  5: optional Types.TTupleId output_tuple_id

  // per-destination filters
  6: optional list<Exprs.TExpr> conjuncts

  // per-destination runtime filters
  7: optional list<PlanNodes.TRuntimeFilterDesc> runtime_filters

  // used for partition_type = OLAP_TABLE_SINK_HASH_PARTITIONED
  8: optional Descriptors.TOlapTableSchemaParam tablet_sink_schema
  9: optional Descriptors.TOlapTablePartitionParam tablet_sink_partition
  10: optional Descriptors.TOlapTableLocationParam tablet_sink_location
  11: optional i64 tablet_sink_txn_id
  12: optional Types.TTupleId tablet_sink_tuple_id
  13: optional list<Exprs.TExpr> tablet_sink_exprs
  14: optional bool is_merge
}

struct TMultiCastDataStreamSink {
    1: optional list<TDataStreamSink> sinks;
    2: optional list<list<TPlanFragmentDestination>> destinations;
}

// [deprecated] Two-phase read is replaced by TopN lazy materialization.
struct TFetchOption {
    1: optional bool use_two_phase_fetch;
    // Nodes in this cluster, used for second phase fetch
    2: optional Descriptors.TPaloNodesInfo nodes_info;
    // Whether fetch row store
    3: optional bool fetch_row_store;
    // Fetch schema
    4: optional list<Descriptors.TColumn> column_desc;
}

struct TResultSink {
    1: optional TResultSinkType type;
    2: optional TResultFileSinkOptions file_options; // deprecated
    // [deprecated] Two-phase read is replaced by TopN lazy materialization.
    3: optional TFetchOption fetch_option;
    // Absent for old FEs, whose Flight schema comparison requires legacy field metadata.
    4: optional bool enable_arrow_type_metadata = false;
}

struct TResultFileSink {
    1: optional TResultFileSinkOptions file_options;
    2: optional Types.TStorageBackendType storage_backend_type;
    3: optional Types.TPlanNodeId dest_node_id;
    4: optional Types.TTupleId output_tuple_id;
    5: optional string header;
    6: optional string header_type;
}

struct TMysqlTableSink {
    1: required string host
    2: required i32 port
    3: required string user
    4: required string passwd
    5: required string db
    6: required string table
    7: required string charset
}

struct TOdbcTableSink {
    1: optional string connect_string
    2: optional string table
    3: optional bool use_transaction
}

struct TJdbcTableSink {
    1: optional Descriptors.TJdbcTable jdbc_table
    2: optional bool use_transaction
    3: optional Types.TOdbcTableType table_type
    4: optional string insert_sql
}

struct TExportSink {
    1: required Types.TFileType file_type
    2: required string export_path
    3: required string column_separator
    4: required string line_delimiter
    // properties need to access broker.
    5: optional list<Types.TNetworkAddress> broker_addresses
    6: optional map<string, string> properties
    7: optional string header
}

enum TGroupCommitMode {
    SYNC_MODE = 0,
    ASYNC_MODE = 1,
    OFF_MODE = 2
}

struct TOlapTableSink {
    1: required Types.TUniqueId load_id
    2: required i64 txn_id
    3: required i64 db_id
    4: required i64 table_id
    5: required i32 tuple_id
    6: required i32 num_replicas
    7: required bool need_gen_rollup    // Deprecated, not used since alter job v2
    8: optional string db_name
    9: optional string table_name
    10: required Descriptors.TOlapTableSchemaParam schema
    11: required Descriptors.TOlapTablePartitionParam partition
    12: required Descriptors.TOlapTableLocationParam location
    13: required Descriptors.TPaloNodesInfo nodes_info
    14: optional i64 load_channel_timeout_s // the timeout of load channels in second
    15: optional i32 send_batch_parallelism
    16: optional bool load_to_single_tablet
    17: optional bool write_single_replica
    18: optional Descriptors.TOlapTableLocationParam slave_location
    19: optional i64 txn_timeout_s // timeout of load txn in second
    20: optional bool write_file_cache

    // used by GroupCommitBlockSink
    21: optional i64 base_schema_version
    22: optional TGroupCommitMode group_commit_mode
    23: optional double max_filter_ratio

    24: optional string storage_vault_id

    // When true, FE should assign each sink a receiver bucket_be_id/load_tablet_idx pair for
    // random distribution partitions. Sinks routed to the same receiver BE for the same
    // partition share one ordered tablet sequence. BE then derives the bucket sequence owned by
    // bucket_be_id from the location info and rotates within that sequence once per-tablet write
    // volume exceeds the threshold (default 200 MB). This flag is set regardless of whether the
    // initial partition list is empty, so auto-partition tables whose first partitions arrive at
    // runtime still enter the correct mode from the start.
    25: optional bool enable_adaptive_random_bucket

    // Remote catalog endpoints follow their own cluster's transport policy.
    26: optional bool remote_endpoint = false
}

struct THiveLocationParams {
  1: optional string write_path
  2: optional string target_path
  3: optional Types.TFileType file_type
  // Other object store will convert write_path to s3 scheme path for BE, this field keeps the original write path.
  4: optional string original_write_path
}

struct TSortedColumn {
    1: optional string sort_column_name
    2: optional i32 order // asc(1) or desc(0)
}

struct TBucketingMode {
    1: optional i32 bucket_version
}

struct THiveBucket {
    1: optional list<string> bucketed_by
    2: optional TBucketingMode bucket_mode
    3: optional i32 bucket_count
    4: optional list<TSortedColumn> sorted_by
}

enum THiveColumnType {
    PARTITION_KEY = 0,
    REGULAR = 1,
    SYNTHESIZED = 2
}

struct THiveColumn {
  1: optional string name
  2: optional THiveColumnType column_type
}

struct THivePartition {
  1: optional list<string> values
  2: optional THiveLocationParams location
  3: optional PlanNodes.TFileFormatType file_format
}

struct THiveSerDeProperties {
    1: optional string field_delim
    2: optional string line_delim
    3: optional string collection_delim // array ,map ,struct delimiter 
    4: optional string mapkv_delim
    5: optional string escape_char
    6: optional string null_format
}

struct THiveTableSink {
    1: optional string db_name
    2: optional string table_name
    3: optional list<THiveColumn> columns
    4: optional list<THivePartition> partitions
    5: optional THiveBucket bucket_info
    6: optional PlanNodes.TFileFormatType file_format
    7: optional PlanNodes.TFileCompressType compression_type
    8: optional THiveLocationParams location
    9: optional map<string, string> hadoop_config
    10: optional bool overwrite
    11: optional THiveSerDeProperties serde_properties
    12: optional list<Types.TNetworkAddress> broker_addresses;
    13: optional bool supports_deferred_azure_multipart
    // Absent: legacy session timezone; empty: wall-clock INT96; otherwise: named catalog timezone.
    14: optional string hive_parquet_time_zone
}

enum TUpdateMode {
    NEW = 0, // add partition
    APPEND = 1, // alter partition
    OVERWRITE = 2 // insert overwrite
}

struct TS3MPUPendingUpload {
    1: optional string bucket
    2: optional string key
    3: optional string upload_id
    4: optional map<i32, string> etags
}

struct THivePartitionUpdate {
    1: optional string name
    2: optional TUpdateMode update_mode
    3: optional THiveLocationParams location
    4: optional list<string> file_names
    5: optional i64 row_count
    6: optional i64 file_size
    7: optional list<TS3MPUPendingUpload> s3_mpu_pending_uploads
}

enum TFileContent {
    DATA = 0,
    POSITION_DELETES = 1,
    EQUALITY_DELETES = 2,
    DELETION_VECTOR = 3
}

struct TIcebergColumnStats {
    1: optional map<i32, i64> column_sizes
    2: optional map<i32, i64> value_counts
    3: optional map<i32, i64> null_value_counts
    4: optional map<i32, i64> nan_value_counts
    5: optional map<i32, binary> lower_bounds;
    6: optional map<i32, binary> upper_bounds;
}

struct TIcebergCommitData {
    // The path Iceberg metadata records for the file: under the table's own form of the location
    // the sink carries (TIcebergTableSink.original_output_path, TIcebergDeleteSink.table_location),
    // never under the normalized output_path BE wrote it at. FE rejects a report outside it.
    1: optional string file_path
    // File-level record count used to construct Iceberg data/delete file metadata.
    2: optional i64 row_count
    3: optional i64 file_size
    4: optional TFileContent file_content
    5: optional list<string> partition_values 
    6: optional list<string> referenced_data_files
    7: optional TIcebergColumnStats column_stats
    // For equality delete files: field IDs of columns used for equality matching
    8: optional list<i32> equality_field_ids
    // For position delete files: the data file path that this delete file references
    9: optional string referenced_data_file_path
    // Partition spec ID for delete files
    10: optional i32 partition_spec_id
    // Partition data JSON for delete files
    11: optional string partition_data_json
    // For deletion vector (V3): offset of the DV blob within the Puffin file
    12: optional i64 content_offset
    // For deletion vector (V3): size of the DV blob in bytes
    13: optional i64 content_size_in_bytes
    // Rows newly affected by the current statement for this commit item.
    14: optional i64 affected_rows
    // Parquet data-file row-group starts, independent of column metrics policy.
    15: optional list<i64> split_offsets
}

struct TSortField {
    1: optional i32 source_column_id
    2: optional bool ascending
    3: optional bool null_first
}

// Iceberg table sink write type: normal insert vs rewrite/compaction
enum TIcebergWriteType {
    // Normal INSERT INTO
    INSERT = 0, 
    // rewrite_data_files / compaction  
    REWRITE = 1,
    // update / merge into
    UPDATE = 2     
}

struct TIcebergTableSink {
    1: optional string db_name
    2: optional string tb_name
    3: optional string schema_json
    4: optional map<i32, string> partition_specs_json
    5: optional i32 partition_spec_id
    6: optional list<TSortField> sort_fields
    7: optional PlanNodes.TFileFormatType file_format
    8: optional string output_path
    9: optional map<string, string> hadoop_config
    10: optional bool overwrite
    11: optional Types.TFileType file_type
    // The raw (un-normalized) data location: the same directory as output_path, in the table's
    // own form. BE writes data files under output_path and commits them under
    // original_output_path, e.g. written to s3://b/db/t/data/p=1/x.parquet, committed as
    // oss://b/db/t/data/p=1/x.parquet. "Same directory" is not "same text after the scheme":
    // normalization can also rewrite the authority, e.g. abfss://c@acct.dfs.core.windows.net/t/data
    // becomes s3://c/t/data.
    12: optional string original_output_path
    13: optional PlanNodes.TFileCompressType compression_type
    14: optional list<Types.TNetworkAddress> broker_addresses;
    // Static partition values for static partition overwrite
    // Key: partition column name, Value: partition value as string
    // When set, BE should use these values directly instead of computing from data
    15: optional map<string, string> static_partition_values;
    16: optional PlanNodes.TSortInfo sort_info;
    17: optional TIcebergWriteType write_type = TIcebergWriteType.INSERT;
    // Unset keeps collection enabled for rolling upgrades with older FEs.
    18: optional bool collect_column_stats;
    // Thrift map values cannot be null. These keys distinguish SQL NULL from text and empty bytes.
    19: optional set<string> static_partition_null_keys;
    // Iceberg field ids of the FLOAT/DOUBLE fields whose NaN count would survive the table's metrics policy
    // (effective mode != none). Counting a NaN is an extra pass over the data -- unlike the other statistics,
    // which the parquet footer already carries -- so BE must not pay it for a field FE would then drop.
    // Unset or empty means count nothing: an older FE does not read nan_value_counts back, so counting for it
    // would be pure waste, and a table whose float fields are all metrics-disabled has nothing to report.
    20: optional list<i32> nan_count_field_ids;
}

struct TIcebergRewritableDeleteFileSet {
    // Data file being modified by the current statement
    1: optional string referenced_data_file_path
    // old position delete file and old deletion vector that need to be merged into the new DV file.
    2: optional list<PlanNodes.TIcebergDeleteFileDesc> delete_files
}


struct TIcebergDeleteSink {
    1: optional string db_name
    2: optional string tb_name
    3: optional TFileContent delete_type  // POSITION_DELETES or EQUALITY_DELETES or DELETION_VECTOR
    4: optional list<i32> equality_field_ids  // For equality delete
    5: optional PlanNodes.TFileFormatType file_format
    6: optional PlanNodes.TFileCompressType compress_type
    7: optional string output_path
    // The raw (un-normalized) data location: the same directory as output_path, in the table's
    // own form. BE writes delete files under output_path and commits them under table_location,
    // e.g. written to s3://b/db/t/data/delete_x.parquet, committed as oss://b/db/t/data/delete_x.parquet.
    // It must not be the table root, or committed paths would miss the data directory. See
    // TIcebergTableSink.original_output_path for what "same directory" means.
    8: optional string table_location
    9: optional map<string, string> hadoop_config
    10: optional Types.TFileType file_type
    11: optional i32 partition_spec_id
    12: optional string partition_data_json
    13: optional list<Types.TNetworkAddress> broker_addresses;
    // Iceberg table format version (2 or 3), determines whether to write DVs
    14: optional i32 format_version
    // Only for format_version >= 3. Existing live delete files that should be merged into the new DV.
    15: optional list<TIcebergRewritableDeleteFileSet> rewritable_delete_file_sets
}

// Merge sink for Iceberg UPDATE: mix of position delete + data insert
struct TIcebergMergeSink {
    // table write side (same as TIcebergTableSink)
    1: optional string db_name
    2: optional string tb_name
    3: optional string schema_json
    4: optional map<i32, string> partition_specs_json
    5: optional i32 partition_spec_id
    6: optional list<TSortField> sort_fields
    7: optional PlanNodes.TFileFormatType file_format
    8: optional PlanNodes.TFileCompressType compression_type
    9: optional string output_path
    // Same contract as TIcebergTableSink.original_output_path, for the data files; FE sets it to
    // the same value as table_location, which the delete files are committed under.
    10: optional string original_output_path
    11: optional map<string, string> hadoop_config
    12: optional Types.TFileType file_type
    13: optional list<Types.TNetworkAddress> broker_addresses;
    // Unset keeps collection enabled for rolling upgrades with older FEs.
    14: optional bool collect_column_stats;
    // Unset preserves old-FE UPDATE behavior; execution version gates SQL MERGE validation.
    15: optional bool require_merge_cardinality_check;
    // Unset preserves old-FE UPDATE behavior, which always writes replacement data rows.
    16: optional bool writes_data_files;
    // Whether the complete target schema contains Variant; used only to fence old-BE writer omission.
    17: optional bool has_variant_schema;
    // Same contract as TIcebergTableSink.nan_count_field_ids, computed against the MERGE schema. The
    // replacement data files UPDATE / SQL MERGE write go through the same iceberg parquet writer, so
    // without this they would report no NaN counts and stay unprunable even when NaN-free.
    18: optional list<i32> nan_count_field_ids;

    // delete side (position delete only)
    20: optional TFileContent delete_type
    // Same contract as TIcebergDeleteSink.table_location: the raw form of output_path's directory.
    21: optional string table_location
    22: optional i32 partition_spec_id_for_delete
    23: optional string partition_data_json_for_delete
    // Iceberg table format version (2 or 3), determines whether to write DVs
    24: optional i32 format_version
    // Only for format_version >= 3. Existing live delete files that should be merged into the new DV.
    25: optional list<TIcebergRewritableDeleteFileSet> rewritable_delete_file_sets
}

enum TDictLayoutType {
    HASH_MAP = 0,
    IP_TRIE = 1,
}

struct TDictionarySink {
    1: optional i64 dictionary_id
    2: optional i64 version_id
    3: optional string dictionary_name
    4: optional TDictLayoutType layout_type
    5: optional list<i64> key_output_expr_slots
    6: optional list<i64> value_output_expr_slots
    7: optional list<string> value_names
    8: optional bool skip_null_key
    9: optional i64 memory_limit
}

struct TBlackholeSink {
}

enum TTVFWriterType {
    NATIVE = 0,
    JNI = 1
}

struct TTVFTableSink {
    1: optional string tvf_name              // "local", "s3", "hdfs"
    2: optional string file_path
    3: optional PlanNodes.TFileFormatType file_format
    4: optional Types.TFileType file_type // FILE_LOCAL, FILE_S3, FILE_HDFS
    5: optional map<string, string> properties
    6: optional list<Descriptors.TColumn> columns
    7: optional string column_separator
    8: optional string line_delimiter
    9: optional i64 max_file_size_bytes
    10: optional bool delete_existing_files // deprecated: FE handles TVF cleanup before execution and always sends false
    11: optional map<string, string> hadoop_config
    12: optional PlanNodes.TFileCompressType compression_type
    13: optional i64 backend_id              // local TVF: specify BE
    14: optional TTVFWriterType writer_type   // NATIVE or JNI
    // "<plugin>:<factory>", e.g. "java-writer:local-file" (required when writer_type=JNI). Not a
    // Java class name: a plugin's classes are private to its own classloader, so BE addresses a
    // writer by the plugin directory it is deployed in and the factory name within it.
    15: optional string writer_class
    // Zero-pad the per-file index in the output file name to this many digits.
    // 0 or unset means no padding. Mirrors TResultFileSinkOptions.file_name_padding.
    16: optional i32 file_name_padding
}

struct TMCCommitData {
    1: optional string session_id
    2: optional string partition_spec    // "key1=val1/key2=val2" format, empty for non-partitioned
    3: optional list<i64> block_ids      // successfully written block IDs (legacy, unused with Storage API)
    4: optional i64 row_count
    5: optional i64 written_bytes
    6: optional string commit_message    // Base64 serialized WriterCommitMessage from Storage API
}

struct TMaxComputeTableSink {
    1: optional string session_id       // FE pre-created UploadSession ID (empty for dynamic partition)
    2: optional string access_key
    3: optional string secret_key
    4: optional string endpoint
    5: optional string project
    6: optional string table_name
    7: optional string quota
    8: optional i64 block_id_start      // starting block_id for this fragment
    9: optional i64 block_id_count      // number of block_ids available for this fragment
    10: optional map<string, string> static_partition_spec  // static partition key-value pairs
    11: optional i32 connect_timeout
    12: optional i32 read_timeout
    13: optional i32 retry_count
    14: optional list<string> partition_columns  // partition column names for dynamic partition
    15: optional string write_session_id          // Storage API write session ID
    16: optional map<string, string> properties // contains authentication properties
    17: optional i32 max_write_batch_rows          // max rows per Arrow batch for write, deprecated.
    18: optional i64 txn_id                       // FE external transaction ID for runtime block_id allocation
}

enum TPaimonWriteBackendType {
    JNI = 0,
    FFI = 1,
}

enum TPaimonWriteMode {
    APPEND = 0,
    OVERWRITE = 1,
    CHANGELOG = 2,
}

struct TPaimonCommitMessage {
    1: optional binary payload          // Paimon native CommitMessageSerializer bytes (DPCM-framed)
}

struct TPaimonTableSink {
    1: optional string serialized_table           // required at runtime; serialized Paimon Table object (base64)
    2: optional map<string, string> hadoop_config
    3: optional list<string> column_names
    4: optional TPaimonWriteBackendType backend_type
    5: optional TPaimonWriteMode write_mode
    6: optional i64 transaction_id
    7: optional string commit_user
}

struct TDeltaLakeColumnStats {
    1: optional map<string, i64> null_counts
    2: optional map<string, string> min_values
    3: optional map<string, string> max_values
}

enum TDeltaLakeWriteMode {
    APPEND = 0,
    DELETE_DV = 1,
    DELETE_COW = 2,
    // UPDATE and MERGE write new rows and retire old positions in the same commit.
    MERGE_DV = 3,
    MERGE_COW = 4,
}

enum TDeltaLakeCommitEntryType {
    ADD_DATA_FILE = 0,
    REMOVE_WHOLE_FILE = 1,
    UPDATE_DELETION_VECTOR = 2,
    ADD_CDC_FILE = 3,
}

// Keyed by the original AddFile.path in delete_target_files.
struct TDeltaLakeDeleteTargetFile {
    1: optional string original_file_path
    2: optional string physical_file_path
    3: optional i64 file_size
    4: optional i64 num_records
    5: optional list<string> partition_values
    6: optional list<bool> partition_null_mask
    7: optional PlanNodes.TDeltaLakeDeletionVectorDesc existing_deletion_vector
    8: optional i64 base_row_id
    9: optional i64 default_row_commit_version
    10: optional i64 schema_id
}

struct TDeltaLakeCommitData {
    1: optional string file_path
    2: optional i64 row_count
    3: optional i64 file_size
    4: optional i64 modification_time
    5: optional list<string> partition_values
    // Parallel to partition_values, distinguishing SQL NULL from an empty string.
    6: optional list<bool> partition_null_mask
    7: optional TDeltaLakeColumnStats column_stats
    // Legacy append reports have no entry_type. A DELETE must identify every action.
    8: optional TDeltaLakeCommitEntryType entry_type
    // Source log path, never a newly created file owned by the writer.
    9: optional string referenced_data_file_path
    10: optional string dv_uuid_encoded
    11: optional i32 dv_offset
    12: optional i32 dv_size_in_bytes
    13: optional i64 dv_cardinality
    // Count new deletions once per source, even when several DV frames share file_path.
    14: optional i64 affected_rows
    15: optional i64 source_num_records
    // Updated positions in a removal/DV, or update images in a new data/CDC file.
    // The two halves of an update can be reported by different workers.
    16: optional i64 updated_rows
}

struct TDeltaLakeTableSink {
    1: optional string db_name
    2: optional string tb_name
    3: optional ExternalTableSchema.TSchema write_schema
    4: optional PlanNodes.TDeltaLakeColumnMappingMode column_mapping_mode
    5: optional list<i32> partition_column_indices
    6: optional list<string> partition_column_physical_names
    7: optional list<string> partition_column_logical_names
    8: optional bool materialize_partition_columns
    9: optional string output_path
    10: optional string original_output_path
    11: optional Types.TFileType file_type
    12: optional map<string, string> hadoop_config
    13: optional list<Types.TNetworkAddress> broker_addresses
    14: optional PlanNodes.TFileCompressType compression_type
    15: optional i64 target_file_size_bytes
    16: optional map<string, string> static_partition_values
    17: optional set<string> static_partition_null_keys
    18: optional bool collect_column_stats
    19: optional list<string> stats_min_max_paths
    20: optional list<string> stats_null_count_paths
    21: optional i32 stats_string_prefix_length
    22: optional bool enable_variant_shredding
    23: optional map<string, string> variant_shredding_schemas
    24: optional TDeltaLakeWriteMode write_mode
    25: optional map<string, TDeltaLakeDeleteTargetFile> delete_target_files
    26: optional i32 dv_random_prefix_length
    27: optional PlanNodes.TFileScanRangeParams cow_scan_params
    28: optional bool change_data_feed_enabled
    29: optional string materialized_row_id_column_name
    30: optional string materialized_row_commit_version_column_name
    // Row-level writes leave write_schema unset so a stale append-only writer rejects the sink.
    31: optional ExternalTableSchema.TSchema cow_write_schema
}

struct TDataSink {
  1: required TDataSinkType type
  2: optional TDataStreamSink stream_sink
  3: optional TResultSink result_sink
  5: optional TMysqlTableSink mysql_table_sink
  6: optional TExportSink export_sink
  7: optional TOlapTableSink olap_table_sink
  8: optional TMemoryScratchSink memory_scratch_sink
  9: optional TOdbcTableSink odbc_table_sink
  10: optional TResultFileSink result_file_sink
  11: optional TJdbcTableSink jdbc_table_sink
  12: optional TMultiCastDataStreamSink multi_cast_stream_sink
  13: optional THiveTableSink hive_table_sink
  14: optional TIcebergTableSink iceberg_table_sink
  15: optional TDictionarySink dictionary_sink
  16: optional TBlackholeSink blackhole_sink
  17: optional TTVFTableSink tvf_table_sink
  18: optional TMaxComputeTableSink max_compute_table_sink
  19: optional TIcebergDeleteSink iceberg_delete_sink
  20: optional TIcebergMergeSink iceberg_merge_sink
  21: optional TPaimonTableSink paimon_table_sink
  22: optional TDeltaLakeTableSink deltalake_table_sink
}
