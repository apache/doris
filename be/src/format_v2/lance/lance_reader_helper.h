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

#pragma once

#include <cstddef>
#include <cstdint>
#include <map>
#include <memory>
#include <string>
#include <string_view>
#include <unordered_map>
#include <vector>

#include "common/status.h"
#include "core/data_type/data_type.h"
#include "gen_cpp/PlanNodes_types.h"
#include "runtime/runtime_profile.h"

struct LanceBatch;
struct LanceDataset;
struct LanceScanner;

namespace arrow {
class Array;
class DataType;
class Field;
class MemoryPool;
class RecordBatch;
class Schema;
} // namespace arrow

namespace doris::format {
struct ColumnDefinition;
}

namespace doris::format::lance {

inline constexpr std::string_view LANCE_DISTANCE_COLUMN = "_distance";
inline constexpr std::string_view LANCE_SCORE_COLUMN = "_score";
inline constexpr std::string_view LANCE_ROW_ID_COLUMN = "_rowid";
inline constexpr const char* LANCE_READER_PROFILE = "LanceReader";
inline constexpr const char* LANCE_TIMING_PROFILE = "LanceTiming";
inline constexpr const char* LANCE_IO_PROFILE = "LanceIO";
inline constexpr const char* LANCE_INDEX_PROFILE = "LanceIndex";
inline constexpr const char* LANCE_VECTOR_INDEX_PROFILE = "LanceVectorIndex";
inline constexpr const char* LANCE_SCALAR_INDEX_PROFILE = "LanceScalarIndex";
inline constexpr const char* LANCE_EXECUTION_PLAN_PROFILE = "LanceExecutionPlan";
inline constexpr const char* LANCE_SCAN_PROFILE = "LanceScan";
inline constexpr const char* LANCE_SEARCH_PLAN_PROFILE = "LanceSearchPlan";
inline constexpr const char* LANCE_DATA_CACHE_PROFILE = "LanceDataCache";

struct LanceProfileMetric {
    std::string_view native_name;
    const char* profile_name;
    const char* group;
    TUnit::type unit;
};

// Lance invokes the statistics callback from its execution streams. Keep the metric definitions
// immutable and pre-register their counters before installing the callback. The callback then
// updates only metrics reported by Lance without changing the profile counter tree.
inline constexpr LanceProfileMetric LANCE_SCAN_METRICS[] = {
        {.native_name = "index_cache_hits",
         .profile_name = "LanceIndexCacheHits",
         .group = LANCE_INDEX_PROFILE,
         .unit = TUnit::UNIT},
        {.native_name = "index_cache_misses",
         .profile_name = "LanceIndexCacheMisses",
         .group = LANCE_INDEX_PROFILE,
         .unit = TUnit::UNIT},
        // Row-ID prefilter loader metrics are separate from ANN/FTS result counts.
        {.native_name = "prefilter_loads",
         .profile_name = "RowIdPrefilterLoads",
         .group = LANCE_SCAN_PROFILE,
         .unit = TUnit::UNIT},
        {.native_name = "prefilter_input_rows",
         .profile_name = "RowIdPrefilterInputRows",
         .group = LANCE_SCAN_PROFILE,
         .unit = TUnit::UNIT},
        {.native_name = "prefilter_input_batches",
         .profile_name = "RowIdPrefilterInputBatches",
         .group = LANCE_SCAN_PROFILE,
         .unit = TUnit::UNIT},
        {.native_name = "prefilter_row_ids",
         .profile_name = "RowIdPrefilterIds",
         .group = LANCE_SCAN_PROFILE,
         .unit = TUnit::UNIT},
        // LoadTime includes input polling and set construction, so it overlaps component timers.
        {.native_name = "prefilter_load_time",
         .profile_name = "RowIdPrefilterLoadTime",
         .group = LANCE_SCAN_PROFILE,
         .unit = TUnit::TIME_NS},
        {.native_name = "prefilter_input_time",
         .profile_name = "RowIdPrefilterInputTime",
         .group = LANCE_SCAN_PROFILE,
         .unit = TUnit::TIME_NS},
        {.native_name = "prefilter_build_time",
         .profile_name = "RowIdPrefilterBuildTime",
         .group = LANCE_SCAN_PROFILE,
         .unit = TUnit::TIME_NS},
        {.native_name = "fragments_scanned",
         .profile_name = "LanceFragmentsScanned",
         .group = LANCE_SCAN_PROFILE,
         .unit = TUnit::UNIT},
        {.native_name = "ranges_scanned",
         .profile_name = "LanceRowOffsetRangesScanned",
         .group = LANCE_SCAN_PROFILE,
         .unit = TUnit::UNIT},
        {.native_name = "rows_scanned",
         .profile_name = "LanceRowsScanned",
         .group = LANCE_SCAN_PROFILE,
         .unit = TUnit::UNIT},
        // This is Lance scan execution wait time, not Doris scanner scheduling wait time.
        {.native_name = "task_wait_time",
         .profile_name = "LanceScanTaskWaitTime",
         .group = LANCE_SCAN_PROFILE,
         .unit = TUnit::TIME_NS},
        {.native_name = "partitions_ranked",
         .profile_name = "LanceIVFPartitionsConsidered",
         .group = LANCE_VECTOR_INDEX_PROFILE,
         .unit = TUnit::UNIT},
        // Lance also reports partitions_searched for FTS, so keep it in the generic index group.
        {.native_name = "partitions_searched",
         .profile_name = "LanceIndexPartitionsSearched",
         .group = LANCE_INDEX_PROFILE,
         .unit = TUnit::UNIT},
        {.native_name = "deltas_searched",
         .profile_name = "LanceVectorIndexDeltasSearched",
         .group = LANCE_VECTOR_INDEX_PROFILE,
         .unit = TUnit::UNIT},
        // These partition stages accumulate across concurrent work and can overlap each other.
        {.native_name = "find_partitions_elapsed",
         .profile_name = "LanceIVFPartitionSelectionTime",
         .group = LANCE_VECTOR_INDEX_PROFILE,
         .unit = TUnit::TIME_NS},
        {.native_name = "scalar_index_auto_candidates",
         .profile_name = "LanceScalarIndexAutoCandidates",
         .group = LANCE_SCALAR_INDEX_PROFILE,
         .unit = TUnit::UNIT},
        {.native_name = "scalar_index_auto_changed",
         .profile_name = "LanceScalarIndexAutoChanged",
         .group = LANCE_SCALAR_INDEX_PROFILE,
         .unit = TUnit::UNIT},
        {.native_name = "scalar_index_auto_estimated_pages",
         .profile_name = "LanceScalarIndexAutoEstimatedPages",
         .group = LANCE_SCALAR_INDEX_PROFILE,
         .unit = TUnit::UNIT},
        {.native_name = "scalar_index_auto_estimated_rows",
         .profile_name = "LanceScalarIndexAutoEstimatedRows",
         .group = LANCE_SCALAR_INDEX_PROFILE,
         .unit = TUnit::UNIT},
        {.native_name = "scalar_index_auto_full_scans",
         .profile_name = "LanceScalarIndexAutoFullScans",
         .group = LANCE_SCALAR_INDEX_PROFILE,
         .unit = TUnit::UNIT},
        {.native_name = "scalar_segments_requested",
         .profile_name = "LanceScalarIndexSegmentsRequested",
         .group = LANCE_SCALAR_INDEX_PROFILE,
         .unit = TUnit::UNIT},
        {.native_name = "scalar_segments_searched",
         .profile_name = "LanceScalarIndexSegmentsSearched",
         .group = LANCE_SCALAR_INDEX_PROFILE,
         .unit = TUnit::UNIT},
        {.native_name = "scalar_segment_fallbacks",
         .profile_name = "LanceScalarIndexSegmentFallbacks",
         .group = LANCE_SCALAR_INDEX_PROFILE,
         .unit = TUnit::UNIT},
        {.native_name = "scalar_segment_candidate_rows",
         .profile_name = "LanceScalarIndexCandidateRows",
         .group = LANCE_SCALAR_INDEX_PROFILE,
         .unit = TUnit::UNIT},
        {.native_name = "scalar_segment_prepare_time",
         .profile_name = "LanceScalarIndexCandidateEvaluationTime",
         .group = LANCE_SCALAR_INDEX_PROFILE,
         .unit = TUnit::TIME_NS},
        {.native_name = "scalar_segment_search_time",
         .profile_name = "LanceScalarIndexSegmentSearchTime",
         .group = LANCE_SCALAR_INDEX_PROFILE,
         .unit = TUnit::TIME_NS},
        {.native_name = "search_time",
         .profile_name = "LanceScalarIndexQueryTime",
         .group = LANCE_SCALAR_INDEX_PROFILE,
         .unit = TUnit::TIME_NS},
        {.native_name = "serialization_time",
         .profile_name = "LanceScalarIndexResultSerializationTime",
         .group = LANCE_SCALAR_INDEX_PROFILE,
         .unit = TUnit::TIME_NS},
        // Index partition times overlap; DistanceTopK includes candidate filtering, scoring,
        // and heap updates.
        {.native_name = "index_open_time",
         .profile_name = "LanceIndexOpenTime",
         .group = LANCE_INDEX_PROFILE,
         .unit = TUnit::TIME_NS},
        {.native_name = "index_partition_load_time",
         .profile_name = "LanceIndexPartitionLoadTime",
         .group = LANCE_VECTOR_INDEX_PROFILE,
         .unit = TUnit::TIME_NS},
        {.native_name = "index_partition_prepare_time",
         .profile_name = "LanceIndexPartitionPrepareTime",
         .group = LANCE_VECTOR_INDEX_PROFILE,
         .unit = TUnit::TIME_NS},
        {.native_name = "index_prefilter_wait_time",
         .profile_name = "LanceIndexPrefilterWaitTime",
         .group = LANCE_VECTOR_INDEX_PROFILE,
         .unit = TUnit::TIME_NS},
        {.native_name = "index_cpu_queue_wait_time",
         .profile_name = "LanceIndexCpuQueueWaitTime",
         .group = LANCE_VECTOR_INDEX_PROFILE,
         .unit = TUnit::TIME_NS},
        {.native_name = "index_search_time",
         .profile_name = "LanceIndexSearchTime",
         .group = LANCE_VECTOR_INDEX_PROFILE,
         .unit = TUnit::TIME_NS},
        {.native_name = "index_query_prepare_time",
         .profile_name = "LanceIndexQueryPrepareTime",
         .group = LANCE_VECTOR_INDEX_PROFILE,
         .unit = TUnit::TIME_NS},
        {.native_name = "index_distance_topk_time",
         .profile_name = "LanceIndexDistanceTopKTime",
         .group = LANCE_VECTOR_INDEX_PROFILE,
         .unit = TUnit::TIME_NS},
        {.native_name = "index_result_materialize_time",
         .profile_name = "LanceIndexResultMaterializeTime",
         .group = LANCE_VECTOR_INDEX_PROFILE,
         .unit = TUnit::TIME_NS},
        // These execution-plan stage timers are also cumulative across concurrent tasks.
        {.native_name = "ANNIVFPartitionExec_elapsed_compute",
         .profile_name = "LanceANNPartitionExecTime",
         .group = LANCE_VECTOR_INDEX_PROFILE,
         .unit = TUnit::TIME_NS},
        {.native_name = "ANNSubIndexExec_elapsed_compute",
         .profile_name = "LanceANNSubIndexExecTime",
         .group = LANCE_VECTOR_INDEX_PROFILE,
         .unit = TUnit::TIME_NS},
        {.native_name = "ANNIvfBatchExec_elapsed_compute",
         .profile_name = "LanceANNBatchExecTime",
         .group = LANCE_VECTOR_INDEX_PROFILE,
         .unit = TUnit::TIME_NS},
        {.native_name = "SortExec_elapsed_compute",
         .profile_name = "LanceSortComputeTime",
         .group = LANCE_EXECUTION_PLAN_PROFILE,
         .unit = TUnit::TIME_NS},
        {.native_name = "SortPreservingMergeExec_elapsed_compute",
         .profile_name = "LanceSortMergeComputeTime",
         .group = LANCE_EXECUTION_PLAN_PROFILE,
         .unit = TUnit::TIME_NS},
        {.native_name = "TakeExec_elapsed_compute",
         .profile_name = "LanceTakeExecTime",
         .group = LANCE_EXECUTION_PLAN_PROFILE,
         .unit = TUnit::TIME_NS},
        {.native_name = "KNNVectorDistanceExec_elapsed_compute",
         .profile_name = "LanceVectorDistanceComputeTime",
         .group = LANCE_VECTOR_INDEX_PROFILE,
         .unit = TUnit::TIME_NS},
};

RuntimeProfile::Counter* add_lance_counter(RuntimeProfile* profile, const char* name,
                                           TUnit::type unit, const char* group);

struct LanceDatasetDeleter {
    void operator()(LanceDataset* dataset) const;
};

struct LanceScannerDeleter {
    void operator()(LanceScanner* scanner) const;
};

struct LanceBatchDeleter {
    void operator()(LanceBatch* batch) const;
};

size_t lance_vector_element_width(TVectorElementType::type type);

// Import the physical Arrow schema owned by a Lance dataset. The caller owns the resulting
// shared schema and may cache it for operations that need physical Arrow types.
Status import_lance_dataset_schema(LanceDataset* dataset, std::shared_ptr<arrow::Schema>* schema);

// Validate and convert the fragment and index-segment identifiers carried by the FE into the
// unsigned and packed representations expected by lance-c.
Status parse_fragment_ids(const TLanceFileDesc& split_params, std::vector<uint64_t>* fragment_ids);
Status parse_index_segment_uuids(const TLanceFileDesc& split_params,
                                 std::vector<uint8_t>* segment_uuids, size_t* segment_count);

// Resolve old-FE range identity into reader-owned scan parameters, then validate the same URI and
// version contract as new-FE scan parameters. Version zero remains valid for schema/latest scans.
bool has_dataset_identity(const TFileScanRangeParams& scan_params);
Status set_legacy_dataset_identity(const TFileRangeDesc& range, TFileScanRangeParams* scan_params);
Status validate_dataset_params(const TFileScanRangeParams& scan_params);
Status require_fixed_version(const TLanceScanParams& params, std::string_view what);

// Local datasets and external objects are unsupported for BLOB reads. FE checks registered bases.
bool lance_blob_storage_is_local(std::string_view uri);

// Convert Lance scan descriptors into a FILE column. Unknown external lengths remain
// NULL until FL_GET_BINARY resolves a handle in the pinned snapshot. FILE.uri is display-only;
// blob_source_id and blob_row_id identify the content within the current query.
Status convert_lance_blob_descriptors_to_file_column(
        const std::shared_ptr<arrow::Array>& descriptors, const std::vector<uint64_t>& row_ids,
        const ColumnDefinition& column, uint32_t source_id, MutableColumnPtr* output);

// Build FILE columns containing logical BLOB descriptors using FE's source IDs and native row IDs.
// This does not read BLOB payloads.
// Empty batches produce empty columns without requiring a row-ID array.
Status build_lance_blob_descriptor_columns(
        const std::shared_ptr<arrow::RecordBatch>& batch,
        const std::vector<ColumnDefinition>& projected_columns,
        const std::map<std::string, int32_t>& source_ids,
        std::unordered_map<std::string, MutableColumnPtr>* blob_columns);

// Resolves one Arrow field once when a stream schema is bound. Runtime conversion then reuses this
// plan instead of rescanning extension metadata and nested fields for every array.
class LanceArrowArrayNormalizer {
public:
    static Status create(const std::shared_ptr<arrow::Field>& field,
                         LanceArrowArrayNormalizer* normalizer);

    // Return an Arrow array whose physical layout and type can be consumed by Doris SerDes. The
    // input is returned unchanged when no compaction or type adaptation is required.
    Status normalize_for_doris(const std::shared_ptr<arrow::Array>& array,
                               arrow::MemoryPool* memory_pool,
                               std::shared_ptr<arrow::Array>* normalized) const;

private:
    // Return the array this normalizer reads for child `child_idx` of `parent`.
    Status _child_array_to_normalize(const arrow::Array& parent, size_t child_idx,
                                     arrow::MemoryPool* memory_pool,
                                     std::shared_ptr<arrow::Array>* child) const;

    std::string _field_name;
    std::shared_ptr<arrow::DataType> _storage_type;
    // decimal128(p, s) for a Decimal256 field with p <= 38, which Doris types DECIMAL32/64/128I
    // by precision; null for every other field.
    std::shared_ptr<arrow::DataType> _decimal128_type;
    std::vector<LanceArrowArrayNormalizer> _child_normalizers;
    bool _unwrap_registered_extension = false;
    bool _convert_bfloat16 = false;
    // Whether this field or one of its descendants narrows Decimal256 values with a cast that
    // rejects a value outside the declared precision.
    bool _narrows_decimal = false;
    bool _requires_special_handling = false;
};

#ifdef BE_TEST
// Expose Lance Arrow normalization for allocation-sensitive unit tests.
Status normalize_lance_arrow_array_for_test(const std::shared_ptr<arrow::Field>& field,
                                            const std::shared_ptr<arrow::Array>& array,
                                            std::shared_ptr<arrow::Array>* normalized,
                                            arrow::MemoryPool* memory_pool = nullptr);
#endif

// Convert every top-level field without discarding unsupported columns. Malformed schemas still
// return an error and leave both output vectors unchanged. DataTypeNothing is the local sentinel
// for a valid Arrow field whose logical type Doris does not support.
Status convert_arrow_schema_to_doris(const std::shared_ptr<arrow::Schema>& arrow_schema,
                                     std::vector<std::string>* column_names,
                                     std::vector<DataTypePtr>* column_types);

// The FE sends storage options in Lance's own vocabulary. Preserve the key-value sequence exactly
// while validating that every value can cross the C-string boundary into lance-c.
Status build_lance_storage_options(const TFileScanRangeParams* scan_params,
                                   std::vector<std::string>* options);
Status build_lance_storage_options(const std::map<std::string, std::string>& storage_options,
                                   std::vector<std::string>* options);

// Copy and release lance-c's thread-local error message before returning a Doris status.
Status lance_error(std::string_view operation);

} // namespace doris::format::lance
