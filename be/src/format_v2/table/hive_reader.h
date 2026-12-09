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

#include "common/status.h"
#include "format_v2/native_table_reader.h"

namespace doris::format::hive {
// Adapts physical file schemas to Hive's column-mapping and Avro reader contracts.
class HiveReader final : public format::NativeTableReader {
public:
    ENABLE_FACTORY_CREATOR(HiveReader);
    HiveReader() : NativeTableReader(FileReadSemantics::hive()) {}
    ~HiveReader() final = default;

    Status prepare_split(const format::SplitReadOptions& options) override;
    format::TableColumnMappingMode mapping_mode() const;
    Status annotate_projected_column(const TFileScanSlotInfo& slot_info,
                                     format::ProjectedColumnBuildContext* context,
                                     format::ColumnDefinition* column) const override;
#ifndef NDEBUG
    void validate_projected_columns(
            const format::ProjectedColumnBuildContext& context) const override;
#endif
#ifdef BE_TEST
    Status TEST_annotate_file_schema(std::vector<format::ColumnDefinition>* file_schema) {
        return annotate_file_schema(file_schema);
    }
#endif

protected:
    Status plan_file_mapping(format::TableFileMappingPlan* plan) override {
        RETURN_IF_ERROR(annotate_file_schema(&plan->schema));
        plan->options.mode = mapping_mode();
        return Status::OK();
    }

    Status annotate_file_schema(std::vector<format::ColumnDefinition>* file_schema);

private:
    Status validate_avro_reader_schema() const;
};

} // namespace doris::format::hive
