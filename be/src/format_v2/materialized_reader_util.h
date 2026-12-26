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
#include <optional>
#include <vector>

#include "common/status.h"
#include "core/block/block.h"
#include "core/column/column.h"
#include "core/data_type/data_type.h"
#include "format_v2/file_reader.h"
#include "runtime/runtime_profile.h"

namespace doris {
namespace io {
struct IOContext;
} // namespace io

namespace format {

// Describe children of already materialized ARRAY/MAP/STRUCT values in their local schema.
std::vector<ColumnDefinition> materialized_schema_children(const DataTypePtr& type);

// Shared helpers for FileReader implementations that deserialize or build already materialized
// Doris columns and then hand those columns to NativeTableReader for final mapping.
ColumnPtr make_column_nullable_if_needed(ColumnPtr column, const DataTypePtr& target_type);

// Optional profile counters for text-like readers. Native/JSON do not expose per-reader filter
// counters today, so they call apply_materialized_reader_filters() without this struct.
struct MaterializedReaderFilterProfile {
    RuntimeProfile::Counter* delete_conjunct_filter_time = nullptr;
    RuntimeProfile::Counter* conjunct_filter_time = nullptr;
    RuntimeProfile::Counter* rows_filtered_by_delete_conjunct = nullptr;
    RuntimeProfile::Counter* rows_filtered_by_conjunct = nullptr;
};

// Applies file-local filters in the same order used by FileScannerV2 readers:
// 1. delete_conjuncts remove rows that should not be visible to the scan output;
// 2. conjuncts apply ordinary file-local predicates.
//
// Only ordinary conjunct filtering contributes to IOContext::predicate_filtered_rows. This matches
// the previous JSON/Text/CSV behavior and keeps scanner accounting separate from delete filtering.
// When `profile` is provided, the helper also updates text-reader timer and row counters so CSV
// and Hive text keep their existing observability after sharing this implementation.
Status apply_materialized_reader_filters(const FileScanRequest* request, io::IOContext* io_ctx,
                                         Block* file_block, size_t* rows,
                                         const MaterializedReaderFilterProfile* profile = nullptr);

// Whole-field decoders bind the physical layout once at open and use a scoped projector
// per batch. A full projection writes directly into the caller's block.
class FileBlockProjector {
    struct ProjectedColumn {
        size_t position;
        ColumnDefinition field;
        LocalColumnIndex projection;
        DataTypePtr output_type;
    };

public:
    struct Plan {
        std::vector<ProjectedColumn> columns;
        Block empty_output;
    };
    static Status build_plan(const FileReader& reader, const FileScanRequest& request, Plan* plan);

    FileBlockProjector(Plan& plan, Block* output);
    Block* decode_block() { return _decoded ? &*_decoded : _output; }

    // Call after the decoder releases its column guards and before applying file-local
    // filters. Until then, an error or early EOF leaves the projected layout intact.
    void project(RuntimeProfile::Counter* materialize_time = nullptr);

private:
    Plan& _plan;
    Block* _output;
    std::optional<Block> _decoded;
};

} // namespace format
} // namespace doris
