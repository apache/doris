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

#include "format_v2/lance/lance_reader_profile.h"

// Arrow must define the stream ABI before lance.h, including in unity builds.
#include <arrow/c/abi.h>
#include <lance/lance.h>

#include <limits>
#include <string_view>

#include "common/config.h"
#include "common/logging.h"
#include "format_v2/lance/lance_reader_helper.h"
#include "gen_cpp/PlanNodes_types.h"
#include "runtime/file_scan_profile.h"

namespace doris::format::lance {

namespace {
constexpr const char* LANCE_READER_PROFILE = "LanceReader";
constexpr const char* LANCE_TIMING_PROFILE = "LanceTiming";
constexpr const char* LANCE_IO_PROFILE = "LanceIO";
constexpr const char* LANCE_INDEX_PROFILE = "LanceIndex";
constexpr const char* LANCE_VECTOR_INDEX_PROFILE = "LanceVectorIndex";
constexpr const char* LANCE_SCALAR_INDEX_PROFILE = "LanceScalarIndex";
constexpr const char* LANCE_EXECUTION_PLAN_PROFILE = "LanceExecutionPlan";
constexpr const char* LANCE_SCAN_PROFILE = "LanceScan";
constexpr const char* LANCE_SEARCH_PLAN_PROFILE = "LanceSearchPlan";
constexpr const char* LANCE_DATA_CACHE_PROFILE = "LanceDataCache";

struct LanceProfileMetric {
    std::string_view native_name;
    const char* profile_name;
    const char* group;
    TUnit::type unit;
};

// Lance invokes the statistics callback from its execution streams. Keep the metric definitions
// immutable and pre-register their counters before installing the callback. The callback then
// updates only metrics reported by Lance without changing the profile counter tree.
constexpr LanceProfileMetric LANCE_SCAN_METRICS[] = {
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
                                           TUnit::type unit, const char* group) {
    // These counters label sections; they do not represent time or a sum of their children.
    ADD_CHILD_COUNTER_WITH_LEVEL(profile, group, TUnit::NONE, LANCE_READER_PROFILE, 1);
    return ADD_CHILD_COUNTER_WITH_LEVEL(profile, name, unit, group, 1);
}

void update_counter(RuntimeProfile::Counter* counter, uint64_t value,
                    std::string_view metric_name) {
    if (counter == nullptr) {
        return;
    }
    if (value > static_cast<uint64_t>(std::numeric_limits<int64_t>::max())) {
        LOG(WARNING) << "Ignoring Lance scan metric '" << metric_name << "' with value " << value
                     << " because it exceeds INT64_MAX";
        return;
    }
    COUNTER_UPDATE(counter, static_cast<int64_t>(value));
}

} // namespace

void LanceReaderProfile::init(RuntimeProfile* profile, const TFileScanRangeParams& params,
                              SearchKind kind) {
    _scanner_profile = profile;
    if (kind == SearchKind::NORMAL) {
        _scanner_profile->add_info_string(
                "LanceScalarIndexAutoSelection",
                config::enable_lance_scalar_index_auto_selection ? "true" : "false");
    }

    const auto& lance_scan_params = params.lance_scan_params;
    ADD_CHILD_COUNTER_WITH_LEVEL(_scanner_profile, LANCE_READER_PROFILE, TUnit::NONE,
                                 file_scan_profile::TABLE_READER, 1);
    dataset_open_time = add_lance_counter(_scanner_profile, "LanceDatasetOpenTime", TUnit::TIME_NS,
                                          LANCE_TIMING_PROFILE);
    auto* session_index_cache_misses = add_lance_counter(
            _scanner_profile, "LanceSessionIndexCacheMisses", TUnit::UNIT, "LanceSessionCache");
    auto* session_metadata_cache_misses = add_lance_counter(
            _scanner_profile, "LanceSessionMetadataCacheMisses", TUnit::UNIT, "LanceSessionCache");
    // Overlapping dataset-open windows can count the same session cache miss more than once.
    _scanner_profile->add_info_string("LanceSessionCacheStatsScope",
                                      "BE-wide, includes concurrent readers");
    _scanner_profile->add_info_string("LanceSessionCacheStatsAvailable", "false");
    _session_cache_profile = std::make_unique<LanceSessionCacheProfile>(
            _scanner_profile, session_index_cache_misses, session_metadata_cache_misses);
    arrow_to_doris_block_time = add_lance_counter(_scanner_profile, "LanceArrowToDorisBlockTime",
                                                  TUnit::TIME_NS, LANCE_TIMING_PROFILE);
    _data_cache_bytes_read_from_cache =
            add_lance_counter(_scanner_profile, "LanceDataCacheBytesReadFromCache", TUnit::BYTES,
                              LANCE_DATA_CACHE_PROFILE);
    _data_cache_bytes_read_from_remote =
            add_lance_counter(_scanner_profile, "LanceDataCacheBytesReadFromRemote", TUnit::BYTES,
                              LANCE_DATA_CACHE_PROFILE);
    if (kind != SearchKind::NORMAL) {
        const auto& request = lance_scan_params.external_search_request;
        int64_t top_k;
        int64_t offset;
        if (kind == SearchKind::VECTOR) {
            const auto& vector_search = request.search_query.vector_search;
            top_k = vector_search.top_k;
            offset = vector_search.offset;
            _scanner_profile->add_info_string("LanceSearchType", "VECTOR");
        } else {
            DORIS_CHECK(kind == SearchKind::FULL_TEXT);
            const auto& full_text = request.search_query.full_text_search;
            top_k = full_text.top_k;
            offset = full_text.offset;
            _scanner_profile->add_info_string("LanceSearchType", "FULL_TEXT");
            _scanner_profile->add_info_string(
                    "LanceFtsCoverageMode",
                    full_text.coverage_mode == TFtsCoverageMode::STRICT ? "STRICT" : "INDEX_ONLY");
            if (full_text.query_type == TFtsQueryType::MATCH) {
                _scanner_profile->add_info_string("LanceFtsQueryType", "MATCH");
                _scanner_profile->add_info_string(
                        "LanceFtsMatchOperator",
                        full_text.match_operator == TFtsMatchOperator::AND ? "AND" : "OR");
                _scanner_profile->add_info_string("LanceFtsMaxFuzzyDistance",
                                                  std::to_string(full_text.max_fuzzy_distance));
            } else {
                _scanner_profile->add_info_string("LanceFtsQueryType", "PHRASE");
                _scanner_profile->add_info_string("LanceFtsPhraseSlop",
                                                  std::to_string(full_text.phrase_slop));
            }
        }
        _scanner_profile->add_info_string("LanceTopK", std::to_string(top_k));
        _scanner_profile->add_info_string("LanceOffset", std::to_string(offset));
    }
    if (params.__isset.lance_scan_params && lance_scan_params.__isset.lance_substrait_filter) {
        _scanner_profile->add_info_string("LancePushdownFormat", "SUBSTRAIT");
    }
}

void LanceReaderProfile::init_row_id_fetch() {
    if (row_id_take_read_time == nullptr) {
        row_id_take_read_time = ADD_CHILD_TIMER_WITH_LEVEL(
                _scanner_profile, "LanceRowIdTakeReadTime", LANCE_TIMING_PROFILE, 1);

        row_id_fetch_total_time = ADD_CHILD_TIMER_WITH_LEVEL(
                _scanner_profile, "LanceRowIdFetchTotalTime", LANCE_TIMING_PROFILE, 1);
        fetch_calls = ADD_CHILD_COUNTER_WITH_LEVEL(_scanner_profile, "LanceRowIdFetchCalls",
                                                   TUnit::UNIT, LANCE_READER_PROFILE, 1);
        fetch_rows = ADD_CHILD_COUNTER_WITH_LEVEL(_scanner_profile, "LanceRowIdFetchRows",
                                                  TUnit::UNIT, LANCE_READER_PROFILE, 1);
    }
}

void LanceReaderProfile::init_scanner(SearchKind kind) {
    if (scanner_configure_time != nullptr) {
        return;
    }

    scanner_configure_time = add_lance_counter(_scanner_profile, "LanceScannerConfigureTime",
                                               TUnit::TIME_NS, LANCE_TIMING_PROFILE);
    runtime_filter_sql_translation_time =
            add_lance_counter(_scanner_profile, "LanceRuntimeFilterSqlTranslationTime",
                              TUnit::TIME_NS, LANCE_TIMING_PROFILE);
    scanner_next_time = add_lance_counter(_scanner_profile, "LanceScannerNextTime", TUnit::TIME_NS,
                                          LANCE_TIMING_PROFILE);
    _execution_iops =
            add_lance_counter(_scanner_profile, "LanceIOReadOps", TUnit::UNIT, LANCE_IO_PROFILE);
    _execution_requests = add_lance_counter(_scanner_profile, "LanceIOReadRequests", TUnit::UNIT,
                                            LANCE_IO_PROFILE);
    _execution_bytes_read =
            add_lance_counter(_scanner_profile, "LanceIOReadBytes", TUnit::BYTES, LANCE_IO_PROFILE);
    _index_object_loads = add_lance_counter(_scanner_profile, "LanceIndexObjectLoads", TUnit::UNIT,
                                            LANCE_INDEX_PROFILE);
    _index_components_loaded = add_lance_counter(_scanner_profile, "LanceIndexComponentsLoaded",
                                                 TUnit::UNIT, LANCE_INDEX_PROFILE);
    _index_comparisons = add_lance_counter(_scanner_profile, "LanceIndexComparisons", TUnit::UNIT,
                                           LANCE_INDEX_PROFILE);

    _scan_metric_counters.reserve(std::size(LANCE_SCAN_METRICS));
    for (const auto& definition : LANCE_SCAN_METRICS) {
        _scan_metric_counters.emplace_back(add_lance_counter(
                _scanner_profile, definition.profile_name, definition.unit, definition.group));
    }

    if (kind != SearchKind::NORMAL) {
        _planned_index_segment_count =
                add_lance_counter(_scanner_profile, "LancePlannedIndexSegmentCount", TUnit::UNIT,
                                  LANCE_SEARCH_PLAN_PROFILE);
        _planned_indexed_fragment_count =
                add_lance_counter(_scanner_profile, "LancePlannedIndexedFragmentCount", TUnit::UNIT,
                                  LANCE_SEARCH_PLAN_PROFILE);
        if (kind == SearchKind::VECTOR) {
            _planned_flat_search_fragment_count =
                    add_lance_counter(_scanner_profile, "LancePlannedFlatSearchFragmentCount",
                                      TUnit::UNIT, LANCE_SEARCH_PLAN_PROFILE);
        }
    }
}

void LanceReaderProfile::record_search_split(size_t segment_count, size_t fragment_count) const {
    if (segment_count > 0) {
        COUNTER_UPDATE(_planned_index_segment_count, static_cast<int64_t>(segment_count));
        COUNTER_UPDATE(_planned_indexed_fragment_count, static_cast<int64_t>(fragment_count));
    } else {
        COUNTER_UPDATE(_planned_flat_search_fragment_count, static_cast<int64_t>(fragment_count));
    }
}

Status LanceReaderProfile::register_statistics_callback(LanceScanner* scanner) {
    const auto collect_scan_statistics = [](void* callback_ctx,
                                            const LanceScanStatistics* statistics) noexcept {
        try {
            auto* self = static_cast<LanceReaderProfile*>(callback_ctx);
            if (self == nullptr || statistics == nullptr) {
                LOG(WARNING) << "Lance scan statistics callback received a null argument";
                return;
            }
            update_counter(self->_execution_iops, statistics->iops, "iops");
            update_counter(self->_execution_requests, statistics->requests, "requests");
            update_counter(self->_execution_bytes_read, statistics->bytes_read, "bytes_read");
            update_counter(self->_index_object_loads, statistics->indices_loaded, "indices_loaded");
            update_counter(self->_index_components_loaded, statistics->index_partitions_loaded,
                           "index_partitions_loaded");
            update_counter(self->_index_comparisons, statistics->index_comparisons,
                           "index_comparisons");

            if (statistics->metrics_len != 0 && statistics->metrics == nullptr) {
                LOG(WARNING) << "Ignoring malformed Lance scan statistics: metrics is NULL while "
                             << "metrics_len is " << statistics->metrics_len;
                return;
            }
            for (size_t native_metric_index = 0; native_metric_index < statistics->metrics_len;
                 ++native_metric_index) {
                const auto& metric = statistics->metrics[native_metric_index];
                if (metric.name_len != 0 && metric.name == nullptr) {
                    LOG(WARNING) << "Ignoring malformed Lance scan metric at index "
                                 << native_metric_index << ": name is NULL while name_len is "
                                 << metric.name_len;
                    continue;
                }
                const std::string_view metric_name(metric.name == nullptr ? "" : metric.name,
                                                   metric.name_len);
                size_t counter_index = 0;
                for (const auto& definition : LANCE_SCAN_METRICS) {
                    if (definition.native_name != metric_name) {
                        ++counter_index;
                        continue;
                    }
                    const auto expected_kind = definition.unit == TUnit::TIME_NS
                                                       ? LANCE_SCAN_METRIC_TIME_NANOSECONDS
                                                       : LANCE_SCAN_METRIC_COUNT;
                    // init_scanner() registers one counter per LANCE_SCAN_METRICS entry before
                    // the callback is installed.
                    DCHECK_LT(counter_index, self->_scan_metric_counters.size());
                    if (metric.kind == expected_kind) {
                        update_counter(self->_scan_metric_counters[counter_index], metric.value,
                                       metric_name);
                    }
                    break;
                }
            }
        } catch (...) {
            // Lance statistics are best-effort; never unwind through the callback ABI.
        }
    };
    if (lance_scanner_set_statistics_callback(scanner, collect_scan_statistics, this) != 0) {
        return lance_error("set Lance scanner statistics callback");
    }

    return Status::OK();
}

void LanceReaderProfile::collect_data_cache_statistics(LanceDataset* dataset) {
    LanceDataCacheStatistics statistics {};
    if (lance_dataset_get_data_cache_statistics(dataset, &statistics) != 0) {
        const auto status = lance_error("get Lance data cache statistics");
        LOG(WARNING) << "Failed to collect Lance data cache statistics: " << status.to_string();
        return;
    }

    update_counter(_data_cache_bytes_read_from_cache, statistics.bytes_read_from_cache,
                   "bytes_read_from_cache");
    update_counter(_data_cache_bytes_read_from_remote, statistics.bytes_read_from_remote,
                   "bytes_read_from_remote");
}

} // namespace doris::format::lance
