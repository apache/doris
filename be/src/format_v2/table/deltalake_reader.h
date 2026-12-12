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

#include "format_v2/table_reader.h"

namespace doris::format::deltalake {

class DeltaReader final : public TableReader {
public:
    ~DeltaReader() override = default;
    bool uses_field_id_access_paths() const override { return false; }
    Status prepare_split(const SplitReadOptions& options) override;
    Status prepare_rewrite(const SplitReadOptions& options,
                           std::shared_ptr<DeletionVector> excluded);
    static Status describe_deletion_vector(const TDeltaLakeDeletionVectorDesc& dv,
                                           DeleteFileDesc* desc);

protected:
    Status create_file_reader(std::unique_ptr<FileReader>* reader) override;
    TableColumnMappingMode mapping_mode() const override;
    void configure_mapper_options(TableColumnMapperOptions* options) const override;
    bool _should_enable_condition_cache(const FileScanRequest& file_request) const override;
    Status annotate_file_schema(std::vector<ColumnDefinition>* file_schema) override;
    Status customize_file_scan_request(FileScanRequest* file_request) override;
    Status materialize_virtual_columns(Block* table_block) override;
    Status _parse_deletion_vector_file(const TTableFormatFileDesc& t_desc, DeleteFileDesc* desc,
                                       bool* has_delete_file) override;

private:
    int64_t _split_schema_id = -1;
    std::optional<size_t> _row_id_output;
    size_t _position_in_file_block = 0;
    std::vector<LocalColumnIndex> _variant_schema_overrides;
};

} // namespace doris::format::deltalake
