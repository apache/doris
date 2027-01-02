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

#include <memory>
#include <vector>

#include "common/status.h"
#include "format_v2/lance/lance_scan_types.h"
#include "format_v2/lance/lance_session_cache_profile.h"
#include "runtime/runtime_profile.h"

struct LanceScanner;
struct LanceDataset;

namespace doris {
class TFileScanRangeParams;
} // namespace doris

namespace doris::format::lance {

// Owned by the reader. A scanner borrows this object until it is closed.
class LanceReaderProfile {
public:
    void init(RuntimeProfile* profile, const TFileScanRangeParams& params, SearchKind kind);
    void init_scanner(SearchKind kind);
    void init_row_id_fetch();

    void start_session_window() { _session_cache_profile->start(); }
    void stop_session_window() { _session_cache_profile->stop(); }
    Status register_statistics_callback(LanceScanner* scanner);
    void record_search_split(size_t segment_count, size_t fragment_count) const;
    // Counters can be shared by readers. Add this handle's cumulative values once at close.
    void collect_data_cache_statistics(LanceDataset* dataset);

    RuntimeProfile::Counter* dataset_open_time = nullptr;
    RuntimeProfile::Counter* scanner_configure_time = nullptr;
    RuntimeProfile::Counter* runtime_filter_sql_translation_time = nullptr;
    RuntimeProfile::Counter* scanner_next_time = nullptr;
    RuntimeProfile::Counter* arrow_to_doris_block_time = nullptr;
    RuntimeProfile::Counter* row_id_take_read_time = nullptr;
    RuntimeProfile::Counter* row_id_fetch_total_time = nullptr;
    RuntimeProfile::Counter* fetch_calls = nullptr;
    RuntimeProfile::Counter* fetch_rows = nullptr;

private:
    RuntimeProfile* _scanner_profile = nullptr;
    std::unique_ptr<LanceSessionCacheProfile> _session_cache_profile;
    RuntimeProfile::Counter* _planned_index_segment_count = nullptr;
    RuntimeProfile::Counter* _planned_indexed_fragment_count = nullptr;
    RuntimeProfile::Counter* _planned_flat_search_fragment_count = nullptr;
    RuntimeProfile::Counter* _execution_iops = nullptr;
    RuntimeProfile::Counter* _execution_requests = nullptr;
    RuntimeProfile::Counter* _execution_bytes_read = nullptr;
    // Pre-registered before installing Lance's callback so it only updates existing counters.
    std::vector<RuntimeProfile::Counter*> _scan_metric_counters;
    RuntimeProfile::Counter* _data_cache_bytes_read_from_cache = nullptr;
    RuntimeProfile::Counter* _data_cache_bytes_read_from_remote = nullptr;
    RuntimeProfile::Counter* _index_object_loads = nullptr;
    RuntimeProfile::Counter* _index_components_loaded = nullptr;
    RuntimeProfile::Counter* _index_comparisons = nullptr;
};

} // namespace doris::format::lance
