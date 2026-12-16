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
#include <memory>
#include <span>
#include <unordered_set>
#include <vector>

#include "common/status.h"
#include "core/column/column_nullable.h"
#include "core/data_type_serde/parquet_decode_source.h"

namespace doris::format::parquet::native {

// These cursor types belong to the native v2 decoder so its execution path never reaches into
// the legacy Parquet reader for filtering or level materialization.
using level_t = int16_t;

// The scheduler uses the same cutoff as the dictionary index decoder.
inline constexpr size_t SPARSE_DICTIONARY_RATIO = 16;

class FilterMap {
public:
    Status init(const uint8_t* filter_map_data, size_t filter_map_size, bool filter_all);

    Status generate_nested_filter_map(const std::vector<level_t>& rep_levels,
                                      std::vector<uint8_t>& nested_filter_map_data,
                                      std::unique_ptr<FilterMap>* nested_filter_map,
                                      size_t* current_row_ptr, size_t start_index = 0) const;

    const uint8_t* filter_map_data() const { return _filter_map_data; }
    size_t filter_map_size() const { return _filter_map_size; }
    bool has_filter() const { return _has_filter; }
    bool filter_all() const { return _filter_all; }
    double filter_ratio() const { return _has_filter ? _filter_ratio : 0; }

    bool can_filter_all(size_t remaining_num_values, size_t filter_map_index);

private:
    bool _filter_all = false;
    bool _has_filter = false;
    const uint8_t* _filter_map_data = nullptr;
    size_t _filter_map_size = 0;
    double _filter_ratio = 0;
};

class ColumnSelectVector {
public:
    enum DataReadType : uint8_t { CONTENT = 0, NULL_DATA, FILTERED_CONTENT, FILTERED_NULL };

    Status init(const std::vector<uint16_t>& run_length_null_map, size_t num_values,
                NullMap* null_map, FilterMap* filter_map, size_t filter_map_index,
                const std::unordered_set<size_t>* skipped_indices = nullptr);

    Status init_nested(std::vector<level_t>* repetition_levels,
                       std::vector<level_t>* definition_levels, size_t level_start_index,
                       level_t repeated_parent_def_level, level_t definition_level,
                       NullMap* null_map, FilterMap* parent_filter, size_t filter_map_index,
                       size_t* ancestor_null_count);

    size_t num_values() const { return _num_values; }
    size_t num_nulls() const { return _num_nulls; }
    size_t num_filtered() const { return _num_filtered; }
    bool has_filter() const { return _has_filter; }

    size_t compact_non_null_indices(std::span<uint32_t> indices);
    ParquetSelection consume_filtered_non_null_selection();
    void consume_filtered_non_null_selection(ParquetSelection& selection);

    template <bool has_filter>
    size_t get_next_run(DataReadType* data_read_type) {
        DCHECK_EQ(_has_filter, has_filter);
        if constexpr (has_filter) {
            if (_read_index == _num_values) {
                return 0;
            }
            const DataReadType type = _data_map[_read_index++];
            size_t run_length = 1;
            while (_read_index < _num_values && _data_map[_read_index] == type) {
                ++run_length;
                ++_read_index;
            }
            *data_read_type = type;
            return run_length;
        }

        size_t run_length = 0;
        while (run_length == 0) {
            if (_read_index == _run_length_null_map->size()) {
                return 0;
            }
            *data_read_type = _read_index % 2 == 0 ? CONTENT : NULL_DATA;
            run_length = (*_run_length_null_map)[_read_index++];
        }
        return run_length;
    }

private:
    void reset(bool has_filter);

    std::vector<DataReadType> _data_map;
    const std::vector<uint16_t>* _run_length_null_map = nullptr;
    bool _has_filter = false;
    size_t _num_values = 0;
    size_t _num_nulls = 0;
    size_t _num_filtered = 0;
    size_t _read_index = 0;
};

Status build_filtered_nullable_selection(const std::vector<uint16_t>& run_length_null_map,
                                         size_t num_values, size_t num_nulls,
                                         NullMap* output_null_map, FilterMap* filter_map,
                                         size_t filter_map_index, ParquetSelection* selection,
                                         NullMap* selected_nulls, size_t* num_filtered);

// Fusion pays for its additional planning branches only when definition levels are materially
// nullable and fragmented. Keep compact/no-NULL batches on the run-oriented legacy path.
bool should_use_fused_nullable_selection(size_t num_values, size_t num_nulls, size_t num_null_runs);

} // namespace doris::format::parquet::native
