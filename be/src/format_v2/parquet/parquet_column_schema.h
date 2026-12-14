// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//   http://www.apache.org/licenses/LICENSE-2.0
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

#pragma once

#include <memory>
#include <optional>
#include <string>
#include <vector>

#include "common/status.h"
#include "core/data_type/data_type.h"
#include "format_v2/column_data.h"
#include "format_v2/parquet/parquet_type.h"

namespace doris::format {
struct FileColumnReadBinding;
}

namespace doris::format::parquet {

class NativeFieldDescriptor;

enum class ParquetColumnSchemaKind {
    PRIMITIVE, // physical primitive leaf
    STRUCT,    // Parquet group with STRUCT semantics
    LIST,      // Parquet group with LIST semantics
    MAP,       // Parquet group with MAP semantics
    VARIANT,   // Parquet Variant logical group
};

// ============================================================================
// ============================================================================
// ============================================================================
struct ParquetColumnSchema {
    int local_id = -1;

    int parquet_field_id = -1;

    std::string name;

    DataTypePtr type = nullptr;

    std::optional<bool> timestamp_is_adjusted_to_utc = std::nullopt;
    // Set only for VARIANT. The public file type is DataTypeVariantV2, while this type describes
    // the metadata/value/typed_value STRUCT consumed by the native decoder.
    DataTypePtr variant_physical_type = nullptr;

    int leaf_column_id = -1;

    ParquetTypeDescriptor type_descriptor {};

    ParquetColumnSchemaKind kind = ParquetColumnSchemaKind::PRIMITIVE;

    // Cached during schema construction so readers created per row group do not repeatedly walk
    // ordinary nested schemas to discover whether Variant-specific planning is needed.
    bool contains_variant = false;

    // ======== Dremel Levels ========

    int16_t max_definition_level = 0;
    int16_t max_repetition_level = 0;

    int16_t nullable_definition_level = 0;

    int16_t definition_level = 0;
    int16_t repetition_level = 0;

    int16_t repeated_ancestor_definition_level = 0;

    int16_t repeated_repetition_level = 0;

    std::vector<std::unique_ptr<ParquetColumnSchema>> children {};
};

Status build_parquet_column_schema(const NativeFieldDescriptor& schema,
                                   std::vector<std::unique_ptr<ParquetColumnSchema>>* fields);

Status apply_output_bindings(const std::vector<format::FileColumnReadBinding>& bindings,
                             std::vector<std::unique_ptr<ParquetColumnSchema>>* fields);
bool apply_uuid_types(format::ColumnDefinition* column, ParquetColumnSchema* schema);

Status apply_variant_schema_overrides(
        const NativeFieldDescriptor& native_schema,
        const std::vector<format::LocalColumnIndex>& variant_schema_overrides,
        std::vector<std::unique_ptr<ParquetColumnSchema>>* fields);

} // namespace doris::format::parquet
