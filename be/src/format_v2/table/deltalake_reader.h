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

#include <optional>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "format_v2/table_reader.h"

namespace doris::format::deltalake {

class DeltaReader final : public TableReader {
public:
    static constexpr std::string_view REWRITE_ROW_ID_COL = "__DORIS_DELTA_ROW_ID__";
    static constexpr std::string_view REWRITE_ROW_VERSION_COL =
            "__DORIS_DELTA_ROW_COMMIT_VERSION__";
    static constexpr std::string_view REWRITE_VERSION_COL_KEY =
            "deltalake.rewrite.row_commit_version_column_name";
    static constexpr std::string_view REWRITE_DEFAULT_VERSION_PREFIX =
            "deltalake.rewrite.default_version.";

    struct RowTracking {
        std::string id_name;
        std::string version_name;
        int64_t base_id;
        int64_t default_version;
    };

    ~DeltaReader() override = default;
    bool uses_field_id_access_paths() const override { return false; }
    Status prepare_split(const SplitReadOptions& options) override;
    Status prepare_rewrite(const SplitReadOptions& options,
                           std::shared_ptr<DeletionVector> positions, bool keep_only,
                           std::optional<RowTracking> tracking, bool append_positions = false);
    static Status describe_deletion_vector(const TDeltaLakeDeletionVectorDesc& dv,
                                           DeleteFileDesc* desc);

protected:
    Status create_file_reader(std::unique_ptr<FileReader>* reader) override;
    TableColumnMappingMode mapping_mode() const override;
    void configure_mapper_options(TableColumnMapperOptions* options) const override;
    bool _should_enable_condition_cache(const FileScanRequest& file_request) const override;
    bool _supports_aggregate_pushdown(TPushAggOp::type agg_type) const override;
    Status annotate_file_schema(std::vector<ColumnDefinition>* file_schema) override;
    Status customize_file_scan_request(FileScanRequest* file_request) override;
    Status materialize_virtual_columns(Block* table_block) override;
    Status finalize_chunk(Block* block, size_t rows) override;
    Status _parse_deletion_vector_file(const TTableFormatFileDesc& t_desc, DeleteFileDesc* desc,
                                       bool* has_delete_file) override;

private:
    struct CalendarCheck {
        size_t position = 0;
        PrimitiveType type = TYPE_NULL;
        std::vector<std::pair<PrimitiveType, size_t>> steps;
    };
    Status _prepare_calendar_checks(FileScanRequest* request);
    Status _configure_distributed_rewrite_tracking(FileScanRequest* file_request,
                                                   bool* distributed_rewrite_tracking);
    Status _bind_materialized_lineage(FileScanRequest* file_request, bool tracked,
                                      bool distributed_rewrite_tracking);
    Status _check_calendar() const;
    std::vector<CalendarCheck> _calendar_checks;

    int64_t _split_schema_id = -1;
    std::optional<size_t> _row_id_output;
    std::optional<size_t> _rewrite_row_id_output;
    std::optional<size_t> _rewrite_row_version_output;
    std::string _rewrite_version_col_name;
    int64_t _rewrite_default_commit_version = -1;
    std::optional<RowTracking> _rewrite_tracking;
    bool _is_rewrite = false;
    bool _append_rewrite_positions = false;
    std::optional<size_t> _materialized_id;
    std::optional<size_t> _materialized_version;
    size_t _position_in_file_block = 0;
    std::vector<LocalColumnIndex> _variant_schema_overrides;
};

} // namespace doris::format::deltalake
