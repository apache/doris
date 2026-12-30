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

#include <cctz/time_zone.h>

#include <cstddef>
#include <cstdint>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <unordered_map>
#include <vector>

#include "common/status.h"
#include "core/data_type_serde/data_type_serde.h"
#include "format_v2/column_data.h"
#include "format_v2/lance/lance_arrow_array_normalizer.h"
#include "format_v2/lance/lance_scan_types.h"

namespace arrow {
class MemoryPool;
class RecordBatch;
class Schema;
} // namespace arrow

namespace doris {
class RuntimeState;
class TFileScanRangeParams;
} // namespace doris

namespace doris::format::lance {

// The Doris projection stays fixed for the reader. When Lance returns a different Arrow
// schema, only the mapping from Arrow columns to Block columns needs to be rebuilt.
class LanceRecordBatchConverter {
public:
    Status init(RuntimeState* runtime_state, const std::vector<ColumnDefinition>& projected_columns,
                SearchKind search_kind, const TFileScanRangeParams& scan_params);

    Status append_to_block(const arrow::RecordBatch& batch, Block* block,
                           const std::optional<GlobalRowIdContext>& global_row_id_context,
                           size_t* rows_appended);

    bool has_blob_columns() const { return _has_blob_columns; }
    bool has_global_row_id_column() const { return _has_global_row_id_column; }
    bool needs_native_row_ids() const { return _has_blob_columns || _has_global_row_id_column; }
    bool is_global_row_id_column(size_t output_index) const {
        return _output_columns[output_index].kind == OutputColumnKind::GLOBAL_ROW_ID;
    }
    void reset_column_mapping();

private:
    enum class OutputColumnKind { REGULAR, BLOB, GLOBAL_ROW_ID };

    struct OutputColumn {
        std::string name;
        OutputColumnKind kind;
        DataTypeSerDeSPtr serde;
        uint32_t blob_source_id = 0;
    };

    struct ArrowColumnMapping {
        int arrow_column_index;
        size_t block_column_index;
        LanceArrowArrayNormalizer normalizer;
    };

    static arrow::MemoryPool* _query_arrow_memory_pool(RuntimeState* runtime_state);
    Status _add_output_column(const ColumnDefinition& column,
                              const TFileScanRangeParams& scan_params);
    Status _add_global_row_id_column(const ColumnDefinition& column);
    Status _add_blob_column(const std::string& column_name,
                            const TFileScanRangeParams& scan_params);
    Status _map_arrow_columns_to_block(const std::shared_ptr<arrow::Schema>& schema);
    Status _get_native_row_ids(const arrow::RecordBatch& batch,
                               std::span<const uint64_t>* row_ids) const;
    Status _append_regular_column(const arrow::RecordBatch& batch,
                                  const ArrowColumnMapping& mapping, IColumn& block_column) const;

    // Reader projection, in Doris Block order.
    SearchKind _search_kind = SearchKind::NORMAL;
    cctz::time_zone _timezone;
    arrow::MemoryPool* _memory_pool = nullptr;
    std::vector<OutputColumn> _output_columns;
    std::unordered_map<std::string, size_t> _output_index_by_arrow_name;
    bool _has_global_row_id_column = false;
    bool _has_blob_columns = false;

    // Only materialized columns need a mapping. FILE may also need a hidden _rowid.
    std::shared_ptr<arrow::Schema> _mapped_schema;
    std::vector<ArrowColumnMapping> _column_mappings;
    int _arrow_row_id_index = -1;
};

} // namespace doris::format::lance
