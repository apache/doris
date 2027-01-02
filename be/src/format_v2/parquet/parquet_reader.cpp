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

#include "format_v2/parquet/parquet_reader.h"

#include <arrow/util/secure_string.h>

#include <algorithm>
#include <limits>
#include <map>
#include <memory>
#include <optional>
#include <ranges>
#include <string_view>
#include <unordered_set>
#include <utility>
#include <vector>

#include "common/cast_set.h"
#include "core/assert_cast.h"
#include "core/block/block.h"
#include "core/data_type/data_type_array.h"
#include "core/data_type/data_type_factory.hpp"
#include "core/data_type/data_type_map.h"
#include "core/data_type/data_type_nullable.h"
#include "core/data_type/data_type_struct.h"
#include "format_v2/parquet/parquet_column_schema.h"
#include "format_v2/parquet/parquet_file_context.h"
#include "format_v2/parquet/parquet_scan.h"
#include "format_v2/parquet/parquet_statistics.h"
#include "format_v2/parquet/reader/count_column_reader.h"
#include "format_v2/parquet/reader/native/column_chunk_reader.h"
#include "io/io_common.h"
#include "runtime/runtime_state.h"
#include "util/timezone_utils.h"

namespace doris::format::parquet {

struct ParquetReaderScanState {
    ParquetFileContext file_context;
    std::vector<std::unique_ptr<ParquetColumnSchema>> file_schema;
    std::shared_ptr<RowGroupScanPlan> scan_plan;
    ParquetScanScheduler scheduler;
    const RuntimeState* runtime_state = nullptr;
    const cctz::time_zone* timezone = nullptr;
    std::optional<cctz::time_zone> int96_timezone;
    bool enable_bloom_filter = false;
    bool enable_page_cache = false;
    bool enable_strict_mode = false;
};

const ParquetColumnSchema* projected_schema_child(const ParquetColumnSchema& schema,
                                                  int32_t local_id) {
    const auto child_it = std::ranges::find_if(
            schema.children, [local_id](const auto& child) { return child->local_id == local_id; });
    return child_it == schema.children.end() ? nullptr : child_it->get();
}

const ParquetColumnSchema* schema_child_by_name(const ParquetColumnSchema& schema,
                                                std::string_view name) {
    const auto child_it = std::ranges::find_if(
            schema.children, [name](const auto& child) { return child->name == name; });
    return child_it == schema.children.end() ? nullptr : child_it->get();
}

bool collect_variant_terminal_fallback_leaf_ids(const ParquetColumnSchema& schema,
                                                const format::LocalColumnIndex& projection,
                                                std::vector<int>* residual_leaf_ids) {
    DORIS_CHECK(residual_leaf_ids != nullptr);
    const auto* value = schema_child_by_name(schema, "value");
    const auto* typed_value = schema_child_by_name(schema, "typed_value");
    if (value != nullptr && value->kind == ParquetColumnSchemaKind::PRIMITIVE &&
        typed_value != nullptr) {
        if (value->leaf_column_id < 0) {
            return false;
        }
        const auto typed_projection_it =
                std::ranges::find_if(projection.children, [&](const auto& child_projection) {
                    return child_projection.local_id() == typed_value->local_id;
                });
        if (typed_projection_it == projection.children.end()) {
            return false;
        }
        if (typed_value->kind != ParquetColumnSchemaKind::PRIMITIVE) {
            return collect_variant_terminal_fallback_leaf_ids(*typed_value, *typed_projection_it,
                                                              residual_leaf_ids);
        }
        // Object residual keys are disjoint from shredded keys. Only the fallback paired with the
        // terminal typed leaf can supply that projected path; ancestor values contain other keys.
        residual_leaf_ids->push_back(value->leaf_column_id);
        return true;
    }
    for (const auto& child_projection : projection.children) {
        const auto* child = projected_schema_child(schema, child_projection.local_id());
        if (child == nullptr || !collect_variant_terminal_fallback_leaf_ids(
                                        *child, child_projection, residual_leaf_ids)) {
            return false;
        }
    }
    return true;
}

namespace {

bool variant_residual_columns_are_prunable_impl(const tparquet::RowGroup& row_group,
                                                const ParquetColumnSchema& schema,
                                                const format::LocalColumnIndex& projection) {
    if (schema.kind != ParquetColumnSchemaKind::VARIANT || schema.max_repetition_level != 0 ||
        !format::is_pruned_projection(&projection)) {
        return false;
    }
    std::vector<int> residual_leaf_ids;
    if (!collect_variant_terminal_fallback_leaf_ids(schema, projection, &residual_leaf_ids) ||
        residual_leaf_ids.empty()) {
        return false;
    }
    std::ranges::sort(residual_leaf_ids);
    residual_leaf_ids.erase(std::unique(residual_leaf_ids.begin(), residual_leaf_ids.end()),
                            residual_leaf_ids.end());
    return std::ranges::all_of(residual_leaf_ids, [&](const int leaf_id) {
        if (leaf_id < 0 || leaf_id >= static_cast<int>(row_group.columns.size())) {
            return false;
        }
        const auto& chunk = row_group.columns[leaf_id];
        return row_group.num_rows >= 0 && chunk.__isset.meta_data &&
               chunk.meta_data.num_values == row_group.num_rows &&
               chunk.meta_data.__isset.statistics &&
               chunk.meta_data.statistics.__isset.null_count &&
               chunk.meta_data.statistics.null_count == chunk.meta_data.num_values;
    });
}

} // namespace

bool detail::variant_residual_columns_are_prunable_for_row_group(
        const tparquet::RowGroup& row_group, const ParquetColumnSchema& schema,
        const format::LocalColumnIndex& projection) {
    return variant_residual_columns_are_prunable_impl(row_group, schema, projection);
}

namespace {

void remove_child_projection(format::LocalColumnIndex* projection, int32_t local_id) {
    std::erase_if(projection->children, [local_id](const format::LocalColumnIndex& child) {
        return child.local_id() == local_id;
    });
}

void prune_variant_residual_columns_impl(const ParquetColumnSchema& schema,
                                         format::LocalColumnIndex* projection) {
    const auto* value = schema_child_by_name(schema, "value");
    const auto* typed_value = schema_child_by_name(schema, "typed_value");
    if (value != nullptr && typed_value != nullptr &&
        typed_value->kind == ParquetColumnSchemaKind::PRIMITIVE) {
        // Terminal wrapper: statistics proved its residual is entirely NULL for this row group,
        // so the shredded leaf alone answers every row.
        remove_child_projection(projection, value->local_id);
        return;
    }
    if (schema.kind == ParquetColumnSchemaKind::VARIANT) {
        // The root dictionary is only needed to decode a residual.
        if (const auto* metadata = schema_child_by_name(schema, "metadata"); metadata != nullptr) {
            remove_child_projection(projection, metadata->local_id);
        }
    }
    for (auto& child_projection : projection->children) {
        const auto* child = projected_schema_child(schema, child_projection.local_id());
        if (child != nullptr) {
            prune_variant_residual_columns_impl(*child, &child_projection);
        }
    }
}

} // namespace

namespace {

// A leaf projection can only answer rows whose value sits outside the shredded leaf if it actually
// reads the residual beside that leaf, and the root dictionary needed to decode it. A projection
// that omits either cannot serve those rows, and nothing else would notice: the leaf would report
// them as absent.
bool variant_projection_carries_residuals_impl(const ParquetColumnSchema& schema,
                                               const format::LocalColumnIndex& projection) {
    if (schema.kind == ParquetColumnSchemaKind::VARIANT && schema.max_repetition_level != 0) {
        // A repeated Variant produces one physical entry per array element, not per row. The
        // per-row residual merge and the row-group statistics both address rows, so a repeated
        // Variant keeps the complete wrapper exactly as it did before leaf projections existed.
        return false;
    }
    const auto* value = schema_child_by_name(schema, "value");
    const auto* typed_value = schema_child_by_name(schema, "typed_value");
    const auto projects = [&projection](int32_t local_id) {
        return std::ranges::any_of(projection.children, [local_id](const auto& child) {
            return child.local_id() == local_id;
        });
    };
    if (value != nullptr && typed_value != nullptr) {
        if (typed_value->kind == ParquetColumnSchemaKind::PRIMITIVE) {
            return projects(value->local_id);
        }
        if (schema.kind == ParquetColumnSchemaKind::VARIANT) {
            const auto* metadata = schema_child_by_name(schema, "metadata");
            if (metadata == nullptr || !projects(metadata->local_id)) {
                return false;
            }
        }
    }
    for (const auto& child_projection : projection.children) {
        const auto* child = projected_schema_child(schema, child_projection.local_id());
        if (child != nullptr &&
            !variant_projection_carries_residuals_impl(*child, child_projection)) {
            return false;
        }
    }
    return true;
}

} // namespace

bool detail::variant_projection_carries_residuals(const ParquetColumnSchema& schema,
                                                  const format::LocalColumnIndex& projection) {
    return variant_projection_carries_residuals_impl(schema, projection);
}

void detail::prune_variant_residual_columns(const ParquetColumnSchema& schema,
                                            format::LocalColumnIndex* projection) {
    DORIS_CHECK(projection != nullptr);
    if (format::is_pruned_projection(projection)) {
        prune_variant_residual_columns_impl(schema, projection);
    }
}

size_t detail::finalize_variant_leaf_projection_for_row_group(const tparquet::RowGroup& row_group,
                                                              const ParquetColumnSchema& schema,
                                                              format::LocalColumnIndex* projection,
                                                              size_t* residual_projections,
                                                              size_t* full_projections) {
    DORIS_CHECK(projection != nullptr);
    if (!format::is_pruned_projection(projection)) {
        return 0;
    }
    if (schema.kind == ParquetColumnSchemaKind::VARIANT) {
        // The residual null_count is row-group scoped, so the decision is per reader.
        if (variant_residual_columns_are_prunable_for_row_group(row_group, schema, *projection)) {
            detail::prune_variant_residual_columns(schema, projection);
            return 1;
        }
        if (variant_projection_carries_residuals_impl(schema, *projection)) {
            // The reader merges the rows stored outside the shredded leaves, so the row group
            // keeps reading leaves instead of the complete Variant.
            if (residual_projections != nullptr) {
                ++*residual_projections;
            }
            return 1;
        }
        // Nothing proves the residual is empty and the projection cannot read it. Restore the
        // complete Variant wrapper for only this reader so another row group can still keep its
        // typed-leaf projection.
        projection->mode = ProjectionMode::FULL;
        projection->children.clear();
        if (full_projections != nullptr) {
            ++*full_projections;
        }
        return 0;
    }

    size_t retained = 0;
    for (auto& child_projection : projection->children) {
        const auto* child_schema = projected_schema_child(schema, child_projection.local_id());
        DORIS_CHECK(child_schema != nullptr);
        retained += finalize_variant_leaf_projection_for_row_group(
                row_group, *child_schema, &child_projection, residual_projections,
                full_projections);
    }
    return retained;
}

size_t count_variant_leaf_projection_candidates(const ParquetColumnSchema& schema,
                                                const format::LocalColumnIndex& projection) {
    if (!format::is_pruned_projection(&projection)) {
        return 0;
    }
    if (schema.kind == ParquetColumnSchemaKind::VARIANT) {
        std::vector<int> residual_leaf_ids;
        return schema.max_repetition_level == 0 &&
                               collect_variant_terminal_fallback_leaf_ids(schema, projection,
                                                                          &residual_leaf_ids) &&
                               !residual_leaf_ids.empty()
                       ? 1
                       : 0;
    }
    size_t candidates = 0;
    for (const auto& child_projection : projection.children) {
        const auto* child_schema = projected_schema_child(schema, child_projection.local_id());
        DORIS_CHECK(child_schema != nullptr);
        candidates += count_variant_leaf_projection_candidates(*child_schema, child_projection);
    }
    return candidates;
}

size_t count_variant_leaf_projection_candidates(
        const std::vector<std::unique_ptr<ParquetColumnSchema>>& file_schema,
        const std::vector<format::LocalColumnIndex>& projections) {
    size_t candidates = 0;
    for (const auto& projection : projections) {
        const int32_t local_id = projection.local_id();
        if (local_id < 0 || local_id >= static_cast<int32_t>(file_schema.size()) ||
            !file_schema[local_id]->contains_variant) {
            continue;
        }
        candidates += count_variant_leaf_projection_candidates(*file_schema[local_id], projection);
    }
    return candidates;
}

Status validate_all_projected_leaves_supported(const ParquetColumnSchema& column_schema) {
    if (column_schema.kind == ParquetColumnSchemaKind::PRIMITIVE) {
        if (!column_schema.type_descriptor.unsupported_reason.empty()) {
            return Status::NotSupported("Unsupported parquet column '{}': {}", column_schema.name,
                                        column_schema.type_descriptor.unsupported_reason);
        }
        return Status::OK();
    }
    for (const auto& child : column_schema.children) {
        DORIS_CHECK(child != nullptr);
        RETURN_IF_ERROR(validate_all_projected_leaves_supported(*child));
    }
    return Status::OK();
}

Status validate_projected_leaves_supported(const ParquetColumnSchema& column_schema,
                                           const format::LocalColumnIndex& projection) {
    if (projection.is_null_only()) {
        if (column_schema.kind != ParquetColumnSchemaKind::STRUCT ||
            column_schema.children.empty()) {
            return Status::InvalidArgument(
                    "Parquet nullability projection requires a nonempty STRUCT");
        }
        // No child payload is decoded, so unsupported logical leaf types are immaterial.
        return Status::OK();
    }
    if (column_schema.kind == ParquetColumnSchemaKind::PRIMITIVE || projection.is_full()) {
        return validate_all_projected_leaves_supported(column_schema);
    }
    if (column_schema.kind == ParquetColumnSchemaKind::MAP) {
        // A MAP always consumes all keys, even when the request only names the value.
        if (format::find_child_projection(&projection, 1) == nullptr) {
            return Status::InvalidArgument("Parquet MAP projection must include a value");
        }
        RETURN_IF_ERROR(validate_all_projected_leaves_supported(*column_schema.children[0]));
    }
    for (const auto& child_projection : projection.children) {
        if (column_schema.kind == ParquetColumnSchemaKind::MAP &&
            child_projection.local_id() == 0) {
            continue;
        }
        const auto child_it =
                std::ranges::find_if(column_schema.children, [&](const auto& child_schema) {
                    return child_schema->local_id == child_projection.local_id();
                });
        DORIS_CHECK(child_it != column_schema.children.end());
        RETURN_IF_ERROR(validate_projected_leaves_supported(**child_it, child_projection));
    }
    return Status::OK();
}

Status validate_requested_columns_supported(
        const std::vector<std::unique_ptr<ParquetColumnSchema>>& file_schema,
        const format::FileScanRequest& request) {
    // Validate the projected native-schema leaves before pruning: checking a physical carrier at
    // a later read site can let an unsupported logical type silently pass when every row is pruned.
    auto validate_scan_column = [&](const format::LocalColumnIndex& projection) -> Status {
        const auto local_id = projection.local_id();
        if (local_id == format::ROW_POSITION_COLUMN_ID ||
            local_id == format::GLOBAL_ROWID_COLUMN_ID) {
            return Status::OK();
        }
        DORIS_CHECK(local_id >= 0 && local_id < static_cast<int32_t>(file_schema.size()));
        DORIS_CHECK(file_schema[local_id] != nullptr);
        return validate_projected_leaves_supported(*file_schema[local_id], projection);
    };
    for (const auto& column : request.predicate_columns) {
        RETURN_IF_ERROR(validate_scan_column(column));
    }
    for (const auto& column : request.non_predicate_columns) {
        if (!request.is_count_star_placeholder(column.column_id())) {
            RETURN_IF_ERROR(validate_scan_column(column));
        }
    }
    return Status::OK();
}

const ParquetColumnSchema& projected_root_schema(
        const std::vector<std::unique_ptr<ParquetColumnSchema>>& file_schema,
        const format::LocalColumnIndex& projection) {
    const auto local_id = projection.local_id();
    DORIS_CHECK(local_id >= 0 && local_id < static_cast<int32_t>(file_schema.size()));
    DORIS_CHECK(file_schema[local_id] != nullptr);
    return *file_schema[local_id];
}

int64_t count_loaded_non_null_values(const ParquetColumnSchema& root_schema,
                                     const CountColumnReader& shape_reader, int64_t expected_rows) {
    const auto& def_levels = shape_reader.definition_levels();
    const auto& rep_levels = shape_reader.repetition_levels();
    const int64_t levels_written = shape_reader.levels_written();
    DORIS_CHECK(levels_written >= expected_rows);
    if (root_schema.max_repetition_level == 0) {
        DORIS_CHECK(levels_written == expected_rows);
        const int16_t non_null_definition_level = root_schema.nullable_definition_level;
        int64_t count = 0;
        for (int64_t level_idx = 0; level_idx < levels_written; ++level_idx) {
            count += def_levels[level_idx] >= non_null_definition_level ? 1 : 0;
        }
        return count;
    }

    // For repeated encodings, repetition level zero starts a top-level row. Empty MAP/LIST rows
    // have no entries but still carry a level slot; they are non-NULL and must be counted by
    // count(col). The root nullable level distinguishes a NULL top-level value from a non-NULL
    // value regardless of which repeated leaf represents its shape.
    const int16_t non_null_definition_level = root_schema.nullable_definition_level;
    int64_t counted_rows = 0;
    int64_t non_null_rows = 0;
    for (int64_t level_idx = 0; level_idx < levels_written && counted_rows < expected_rows;
         ++level_idx) {
        if (rep_levels[level_idx] != 0) {
            continue;
        }
        ++counted_rows;
        non_null_rows += def_levels[level_idx] >= non_null_definition_level ? 1 : 0;
    }
    DORIS_CHECK(counted_rows == expected_rows);
    return non_null_rows;
}

DataTypePtr nullable_like_original(const DataTypePtr& type, DataTypePtr nested_type) {
    return type != nullptr && type->is_nullable() ? make_nullable(nested_type) : nested_type;
}

int timestamp_tz_scale(const ParquetTypeDescriptor& type_descriptor) {
    switch (type_descriptor.time_unit) {
    case ParquetTimeUnit::MILLIS:
        return 3;
    case ParquetTimeUnit::MICROS:
    case ParquetTimeUnit::UNKNOWN:
    default:
        return 6;
    }
}

bool should_map_to_timestamp_tz(const ParquetColumnSchema& column_schema) {
    const auto& type_descriptor = column_schema.type_descriptor;
    // INT96 has no instant annotation. Reinterpreting it here disagrees with FE schema inference
    // and makes the table-level cast apply the session timezone a second time.
    return type_descriptor.is_timestamp && type_descriptor.timestamp_is_adjusted_to_utc;
}

DataTypePtr apply_timestamp_tz_mapping(ParquetColumnSchema* column_schema) {
    DORIS_CHECK(column_schema != nullptr);
    if (column_schema->kind == ParquetColumnSchemaKind::PRIMITIVE) {
        if (should_map_to_timestamp_tz(*column_schema)) {
            const bool nullable =
                    column_schema->type != nullptr && column_schema->type->is_nullable();
            const auto scale = timestamp_tz_scale(column_schema->type_descriptor);
            column_schema->type = DataTypeFactory::instance().create_data_type(TYPE_TIMESTAMPTZ,
                                                                               nullable, 0, scale);
            column_schema->type_descriptor.doris_type = column_schema->type;
        }
        return column_schema->type;
    }

    std::vector<DataTypePtr> child_types;
    child_types.reserve(column_schema->children.size());
    for (auto& child : column_schema->children) {
        child_types.push_back(apply_timestamp_tz_mapping(child.get()));
    }

    if (column_schema->kind == ParquetColumnSchemaKind::LIST) {
        DORIS_CHECK(child_types.size() == 1);
        column_schema->type = nullable_like_original(
                column_schema->type, std::make_shared<DataTypeArray>(child_types[0]));
    } else if (column_schema->kind == ParquetColumnSchemaKind::MAP) {
        DORIS_CHECK(child_types.size() == 2);
        column_schema->type = nullable_like_original(
                column_schema->type, std::make_shared<DataTypeMap>(make_nullable(child_types[0]),
                                                                   make_nullable(child_types[1])));
    } else if (column_schema->kind == ParquetColumnSchemaKind::STRUCT) {
        Strings child_names;
        child_names.reserve(column_schema->children.size());
        for (const auto& child : column_schema->children) {
            child_names.push_back(child->name);
        }
        column_schema->type = nullable_like_original(
                column_schema->type, std::make_shared<DataTypeStruct>(child_types, child_names));
    } else if (column_schema->kind == ParquetColumnSchemaKind::VARIANT) {
        Strings child_names;
        child_names.reserve(column_schema->children.size());
        for (const auto& child : column_schema->children) {
            child_names.push_back(child->name);
        }
        column_schema->variant_physical_type =
                nullable_like_original(column_schema->variant_physical_type,
                                       std::make_shared<DataTypeStruct>(child_types, child_names));
    }
    return column_schema->type;
}

const format::LocalColumnIndex* find_semantic_child(const format::LocalColumnIndex& projection,
                                                    int32_t local_id) {
    const auto it = std::ranges::find_if(projection.children,
                                         [local_id](const format::LocalColumnIndex& child) {
                                             return child.local_id() == local_id;
                                         });
    return it == projection.children.end() ? nullptr : &*it;
}

DataTypePtr apply_projection_timestamp_semantics(ParquetColumnSchema* column_schema,
                                                 const format::LocalColumnIndex& projection) {
    DORIS_CHECK(column_schema != nullptr);
    column_schema->timestamp_is_adjusted_to_utc = projection.timestamp_is_adjusted_to_utc;
    if (column_schema->kind == ParquetColumnSchemaKind::PRIMITIVE) {
        const auto& descriptor = column_schema->type_descriptor;
        const bool physical_timestamp =
                descriptor.physical_type == tparquet::Type::INT96 || descriptor.is_timestamp;
        if (physical_timestamp && projection.timestamp_is_adjusted_to_utc.has_value()) {
            // A table's wall-clock annotation must not narrow a nanosecond physical column.
            auto target = TYPE_DATETIMEV2;
            if (*projection.timestamp_is_adjusted_to_utc) {
                target = TYPE_TIMESTAMPTZ;
            } else if (projection.timestamp_ns ||
                       (column_schema->type != nullptr &&
                        column_schema->type->get_primitive_type() == TYPE_TIMESTAMP_NS)) {
                target = TYPE_TIMESTAMP_NS;
            }
            column_schema->type = DataTypeFactory::instance().create_data_type(
                    target, column_schema->type != nullptr && column_schema->type->is_nullable(), 0,
                    timestamp_tz_scale(descriptor));
            column_schema->type_descriptor.doris_type = column_schema->type;
        }
        return column_schema->type;
    }

    std::vector<DataTypePtr> child_types;
    child_types.reserve(column_schema->children.size());
    for (auto& child : column_schema->children) {
        const auto* child_projection = find_semantic_child(projection, child->local_id);
        child_types.push_back(
                child_projection == nullptr
                        ? child->type
                        : apply_projection_timestamp_semantics(child.get(), *child_projection));
    }
    if (column_schema->kind == ParquetColumnSchemaKind::LIST) {
        DORIS_CHECK(child_types.size() == 1);
        column_schema->type = nullable_like_original(
                column_schema->type, std::make_shared<DataTypeArray>(child_types[0]));
    } else if (column_schema->kind == ParquetColumnSchemaKind::MAP) {
        DORIS_CHECK(child_types.size() == 2);
        column_schema->type = nullable_like_original(
                column_schema->type, std::make_shared<DataTypeMap>(make_nullable(child_types[0]),
                                                                   make_nullable(child_types[1])));
    } else if (column_schema->kind == ParquetColumnSchemaKind::STRUCT) {
        Strings child_names;
        child_names.reserve(column_schema->children.size());
        for (const auto& child : column_schema->children) {
            child_names.push_back(child->name);
        }
        column_schema->type = nullable_like_original(
                column_schema->type, std::make_shared<DataTypeStruct>(child_types, child_names));
    } else if (column_schema->kind == ParquetColumnSchemaKind::VARIANT) {
        Strings child_names;
        child_names.reserve(column_schema->children.size());
        for (const auto& child : column_schema->children) {
            child_names.push_back(child->name);
        }
        column_schema->variant_physical_type =
                nullable_like_original(column_schema->variant_physical_type,
                                       std::make_shared<DataTypeStruct>(child_types, child_names));
    }
    return column_schema->type;
}

void apply_request_timestamp_semantics(
        std::vector<std::unique_ptr<ParquetColumnSchema>>* file_schema,
        const format::FileScanRequest& request) {
    DORIS_CHECK(file_schema != nullptr);
    auto apply = [&](const format::LocalColumnIndex& projection) {
        const auto local_id = projection.local_id();
        if (local_id < 0 || local_id >= static_cast<int32_t>(file_schema->size())) {
            return;
        }
        apply_projection_timestamp_semantics((*file_schema)[local_id].get(), projection);
    };
    for (const auto& projection : request.predicate_columns) {
        apply(projection);
    }
    for (const auto& projection : request.non_predicate_columns) {
        apply(projection);
    }
}

void apply_timestamp_tz_mapping_in_variants(ParquetColumnSchema* column_schema) {
    DORIS_CHECK(column_schema != nullptr);
    if (column_schema->kind == ParquetColumnSchemaKind::VARIANT) {
        // Shredded Variant timestamps always represent instants, even when the surrounding table
        // did not request catalog-level TIMESTAMPTZ mapping for ordinary Parquet columns.
        apply_timestamp_tz_mapping(column_schema);
        return;
    }
    for (auto& child : column_schema->children) {
        apply_timestamp_tz_mapping_in_variants(child.get());
    }
}

static Status find_projected_minmax_leaf(const ParquetColumnSchema& column_schema,
                                         const format::LocalColumnIndex& projection,
                                         const ParquetColumnSchema** leaf_schema) {
    DORIS_CHECK(leaf_schema != nullptr);
    if (projection.is_full() || projection.children.empty()) {
        if (column_schema.leaf_column_id < 0) {
            return Status::NotSupported(
                    "Parquet aggregate pushdown only supports primitive column {}",
                    column_schema.name);
        }
        if (column_schema.max_repetition_level > 0) {
            return Status::NotSupported(
                    "Parquet aggregate pushdown does not support repeated column {}",
                    column_schema.name);
        }
        *leaf_schema = &column_schema;
        return Status::OK();
    }
    if (projection.children.size() != 1) {
        return Status::NotSupported(
                "Parquet aggregate pushdown only supports a single nested leaf under column {}",
                column_schema.name);
    }
    const auto& child_projection = projection.children[0];
    const auto child_schema_it =
            std::ranges::find_if(column_schema.children, [&](const auto& child_schema) {
                return child_schema->local_id == child_projection.local_id();
            });
    if (child_schema_it != column_schema.children.end()) {
        return find_projected_minmax_leaf(**child_schema_it, child_projection, leaf_schema);
    }
    return Status::InvalidArgument("Invalid parquet aggregate projection local id {} for column {}",
                                   child_projection.local_id(), column_schema.name);
}

static Status validate_minmax_aggregate_statistics(const ParquetColumnSchema& column_schema) {
    switch (column_schema.type_descriptor.physical_type) {
    case tparquet::Type::BYTE_ARRAY:
    case tparquet::Type::FIXED_LEN_BYTE_ARRAY:
        // Arrow 17 does not expose Parquet's min/max exactness flags. Binary statistics may be
        // truncated bounds rather than values present in the file, so they are safe for pruning
        // but cannot be returned as exact aggregate results.
        return Status::NotSupported(
                "Parquet MIN/MAX aggregate pushdown requires exact statistics for column {}",
                column_schema.name);
    default:
        return Status::OK();
    }
}

// REQUIRED only constrains definition levels. Fallible logical conversions such as DATE can
// still materialize NULL in non-strict mode, before a table-level NOT NULL check.
static bool parquet_decoding_can_yield_null(const ParquetColumnSchema& column) {
    if (column.type->is_nullable()) {
        return true;
    }
    if (column.kind != ParquetColumnSchemaKind::PRIMITIVE) {
        return column.kind == ParquetColumnSchemaKind::VARIANT;
    }
    const auto type = column.type->get_primitive_type();
    const auto& descriptor = column.type_descriptor;
    switch (descriptor.physical_type) {
    case tparquet::Type::BOOLEAN:
        return type != TYPE_BOOLEAN;
    case tparquet::Type::INT32:
        return type != TYPE_INT || descriptor.is_unsigned_integer;
    case tparquet::Type::INT64:
        return type != TYPE_BIGINT || descriptor.is_unsigned_integer;
    case tparquet::Type::FLOAT:
        return type != TYPE_FLOAT;
    case tparquet::Type::DOUBLE:
        return type != TYPE_DOUBLE;
    case tparquet::Type::FIXED_LEN_BYTE_ARRAY:
        if (type == TYPE_UUID && descriptor.fixed_length == 16) {
            return false;
        }
        [[fallthrough]];
    case tparquet::Type::BYTE_ARRAY:
        return !is_string_type(type) && type != TYPE_VARBINARY;
    default:
        return true;
    }
}

void ParquetReader::_fill_column_definition(const ParquetColumnSchema& column_schema,
                                            format::ColumnDefinition* field) const {
    if (column_schema.parquet_field_id >= 0) {
        field->identifier = Field::create_field<TYPE_INT>(column_schema.parquet_field_id);
    } else {
        field->identifier = Field::create_field<TYPE_STRING>(column_schema.name);
    }
    field->local_id = column_schema.local_id;
    field->has_unsupported_leaf = column_schema.kind == ParquetColumnSchemaKind::PRIMITIVE &&
                                  !column_schema.type_descriptor.unsupported_reason.empty();
    if (column_schema.can_decode_uuid()) {
        field->alternate_representation = format::FileValueRepresentation::UUID;
    }
    field->name = column_schema.name;
    field->decoded_nullable =
            column_schema.type != nullptr
                    ? std::optional<bool>(parquet_decoding_can_yield_null(column_schema))
                    : std::nullopt;
    field->type = column_schema.type != nullptr && !column_schema.type->is_nullable()
                          ? make_nullable(column_schema.type)
                          : column_schema.type;
    field->children.clear();
    field->children.reserve(column_schema.children.size());
    for (const auto& child : column_schema.children) {
        format::ColumnDefinition child_field;
        _fill_column_definition(*child, &child_field);
        field->has_unsupported_leaf |= child_field.has_unsupported_leaf;
        field->children.push_back(std::move(child_field));
    }
}

ParquetReader::ParquetReader(std::shared_ptr<io::FileSystemProperties>& system_properties,
                             std::unique_ptr<io::FileDescription>& file_description,
                             std::shared_ptr<io::IOContext> io_ctx, RuntimeProfile* profile,
                             std::optional<format::GlobalRowIdContext> global_rowid_context,
                             bool enable_mapping_timestamp_tz,
                             std::optional<std::string> hive_parquet_time_zone,
                             bool preserve_binary_uuid, ParquetProfileCache* profile_cache,
                             std::optional<TFileEncryptionInfo> encryption_info,
                             std::shared_ptr<const FileContext> file_context,
                             int64_t format_split_id, int64_t format_split_id_end,
                             bool spatial_annotations_as_bytes, ShardedKVCache* scan_cache,
                             std::shared_ptr<MemTrackerLimiter> footer_tracker)
        : FileReader(system_properties, file_description, io_ctx, profile),
          _profile_cache(profile_cache),
          _scan_cache(scan_cache),
          _footer_tracker(std::move(footer_tracker)),
          _global_rowid_context(global_rowid_context),
          _enable_mapping_timestamp_tz(enable_mapping_timestamp_tz),
          _preserve_binary_uuid(preserve_binary_uuid),
          _hive_parquet_time_zone(std::move(hive_parquet_time_zone)),
          _encryption_info(std::move(encryption_info)),
          _file_context(std::move(file_context)),
          _format_split_id(format_split_id),
          _format_split_id_end(format_split_id_end),
          _spatial_annotations_as_bytes(spatial_annotations_as_bytes) {}

ParquetReader::~ParquetReader() {
    _clear_decryption_parameters();
}

void ParquetReader::_clear_decryption_parameters() {
    if (_encryption_info.has_value()) {
        _wipe_decryption_keys(*_encryption_info);
        _encryption_info.reset();
    }
}

void ParquetReader::_wipe_decryption_keys(TFileEncryptionInfo& info) {
    ::arrow::util::SecureString::SecureClear(&info.key);
    // The descriptor owns temporary column DEKs as well as the footer DEK.
    for (auto& [ordinal, key] : info.column_keys) {
        ::arrow::util::SecureString::SecureClear(&key);
    }
}

Status ParquetReader::init(RuntimeState* state) {
    _init_profile();
    SCOPED_TIMER(_parquet_profile.total_time);
    if (_io_ctx != nullptr && _io_ctx->should_stop) {
        return Status::EndOfFile("stop");
    }
    RETURN_IF_ERROR(format::FileReader::init(state));
    if (_profile != nullptr) {
        COUNTER_UPDATE(_parquet_profile.file_reader_create_time,
                       _reader_statistics.file_reader_create_time);
        COUNTER_UPDATE(_parquet_profile.open_file_num, _reader_statistics.open_file_num);
    }
    _state = std::make_unique<ParquetReaderScanState>();
    _state->enable_bloom_filter =
            state != nullptr && state->query_options().enable_parquet_filter_by_bloom_filter;
    _state->enable_page_cache =
            state != nullptr && state->query_options().enable_parquet_file_page_cache;
    if (_hive_parquet_time_zone.has_value() && !_hive_parquet_time_zone->empty()) {
        cctz::time_zone int96_timezone;
        if (!TimezoneUtils::find_cctz_time_zone(*_hive_parquet_time_zone, int96_timezone)) {
            return Status::InvalidArgument("Invalid hive.parquet.time-zone: {}",
                                           *_hive_parquet_time_zone);
        }
        _state->int96_timezone = int96_timezone;
    }
    if (_hive_parquet_time_zone.has_value()) {
        _state->scheduler.set_int96_timezone(
                _state->int96_timezone.has_value() ? &*_state->int96_timezone : nullptr);
    }
    if (state != nullptr) {
        _state->runtime_state = state;
        _state->timezone = &state->timezone_obj();
        _state->enable_strict_mode = state->enable_strict_mode();
        _state->scheduler.set_timezone(&state->timezone_obj());
        _state->scheduler.set_enable_strict_mode(_state->enable_strict_mode);
        _state->scheduler.set_runtime_state(state);
    }
    int64_t merge_read_slice_size = -1;
    if (state != nullptr && state->query_options().__isset.merge_read_slice_size) {
        merge_read_slice_size = state->query_options().merge_read_slice_size;
    }
    _state->scheduler.set_merge_read_options(_profile, merge_read_slice_size);
    _state->scheduler.set_batch_size(_batch_size);
    // Opening the file parses the footer before any row group can be scheduled. Keep this timer
    // around the whole operation so footer/cache latency cannot disappear from a slow profile.
    Status file_context_status;
    {
        SCOPED_TIMER(_parquet_profile.parse_footer_time);
        file_context_status = _state->file_context.open(
                _tracing_file_reader, _io_ctx.get(), _state->enable_page_cache, *_file_description,
                _enable_mapping_timestamp_tz, _preserve_binary_uuid,
                _encryption_info.has_value() ? &*_encryption_info : nullptr, _file_context,
                _spatial_annotations_as_bytes, _scan_cache, _footer_tracker);
        // The file context owns a SecureString after opening; discard the temporary wire copy
        // on success and failure, before any scan request can retain it.
        _clear_decryption_parameters();
    }
    // Publish physical-footer outcomes even when opening the file fails so a failing footer path
    // remains visible in the profile that must diagnose it.
    if (_profile != nullptr) {
        COUNTER_UPDATE(_parquet_profile.file_footer_read_calls,
                       _state->file_context.native_footer_read_calls);
        COUNTER_UPDATE(_parquet_profile.file_footer_hit_cache,
                       _state->file_context.native_footer_cache_hits);
    }
    RETURN_IF_ERROR(file_context_status);
    if (_state->file_context.native_metadata->encryption() != nullptr) {
        _state->enable_page_cache = false;
    }
    // Build file schema from parquet metadata.
    // A file reader may expose raw file identifiers, such as Parquet field_id, through ColumnDefinition::identifier
    {
        SCOPED_TIMER(_parquet_profile.parse_meta_time);
        RETURN_IF_ERROR(build_parquet_column_schema(_state->file_context.native_metadata->schema(),
                                                    &_state->file_schema));
        _state->file_context.contains_variant =
                std::ranges::any_of(_state->file_schema, [](const auto& column) {
                    DORIS_CHECK(column != nullptr);
                    return column->contains_variant;
                });
        if (_enable_mapping_timestamp_tz) {
            for (auto& column_schema : _state->file_schema) {
                apply_timestamp_tz_mapping(column_schema.get());
            }
        }
    }
    return Status::OK();
}

Result<PhysicalSplitPlan> ParquetReader::build_physical_splits() const {
    if (_state == nullptr || _state->file_context.native_metadata == nullptr ||
        _state->file_context.shared_file_context == nullptr) {
        return ResultError(Status::Uninitialized("ParquetReader is not open"));
    }
    if (!_state->file_context.shared_file_context->has_stable_identity) {
        // A path and size do not identify a mutable remote object. Keep the initialized parent
        // reader instead of publishing children whose shared footer could become stale.
        return std::nullopt;
    }
    if (!_state->file_context.can_refine_physical_splits()) {
        return std::nullopt;
    }

    ParquetScanRange scan_range {
            .start_offset = _file_description->range_start_offset,
            .size = _file_description->range_size,
            .file_size = _file_description->file_size,
    };
    std::vector<int> selected_row_groups;
    if (_state->scan_plan != nullptr) {
        selected_row_groups.reserve(_state->scan_plan->row_groups.size());
        for (const auto& row_group_plan : _state->scan_plan->row_groups) {
            selected_row_groups.push_back(row_group_plan.row_group_id);
        }
    } else {
        RETURN_IF_ERROR_RESULT(detail::select_native_row_groups_by_scan_range(
                _state->file_context.native_metadata->to_thrift(), scan_range,
                _state->file_context.native_metadata->row_group_first_rows(),
                &selected_row_groups));
    }
    const auto& metadata = _state->file_context.native_metadata->to_thrift();
    const auto compat = native::parquet_reader_compat(
            metadata.__isset.created_by ? metadata.created_by : std::string {});
    const size_t file_size = _state->file_context.native_file->size();
    std::vector<PhysicalFileSplit> splits;
    splits.reserve(selected_row_groups.size());
    for (const int row_group_id : selected_row_groups) {
        const auto& row_group = metadata.row_groups[row_group_id];
        if (row_group.num_rows == 0) {
            // Empty row groups are valid and the ordinary scan planner ignores them. Refinement
            // must preserve that behavior before inspecting their potentially empty chunks.
            continue;
        }
        if (row_group.columns.empty()) {
            // A root-only schema can still carry rows for metadata COUNT(*), but it has no byte
            // envelope that can identify a child. Keep the initialized source reader so those
            // rows are not turned into a corruption error or discarded after tentative children.
            return std::nullopt;
        }
        size_t group_start = std::numeric_limits<size_t>::max();
        size_t group_end = 0;
        for (size_t column_id = 0; column_id < row_group.columns.size(); ++column_id) {
            const auto& chunk = row_group.columns[column_id];
            if (!chunk.__isset.meta_data) {
                // Scheduling envelopes span every chunk, including columns the current request
                // does not read. If an unused chunk cannot prove a safe envelope, retain the
                // initialized source reader so projected-column validation remains authoritative.
                return std::nullopt;
            }
            native::ColumnChunkRange chunk_range;
            const auto range_status = native::compute_column_chunk_range(
                    chunk.meta_data, file_size, compat.parquet_816_padding, &chunk_range);
            if (!range_status.ok()) {
                return std::nullopt;
            }
            group_start = std::min(group_start, chunk_range.offset);
            group_end = std::max(group_end, chunk_range.offset + chunk_range.length);
        }
        if (group_end <= group_start) {
            return std::nullopt;
        }
        PhysicalFileSplit child;
        child.start_offset = cast_set<int64_t>(group_start);
        child.size = cast_set<int64_t>(group_end - group_start);
        child.file_context = _state->file_context.shared_file_context;
        child.format_split_id = row_group_id;
        splits.push_back(std::move(child));
    }
    return splits;
}

void ParquetReader::set_batch_size(size_t batch_size) {
    _batch_size = std::max<size_t>(1, batch_size);
    if (_state != nullptr) {
        _state->scheduler.set_batch_size(_batch_size);
    }
}

Status ParquetReader::get_schema(std::vector<format::ColumnDefinition>* file_schema) const {
    SCOPED_TIMER(_parquet_profile.total_time);
    if (file_schema == nullptr) {
        return Status::InvalidArgument("file_schema is null");
    }
    file_schema->clear();
    if (_state == nullptr || _state->file_context.native_metadata == nullptr) {
        return Status::Uninitialized("ParquetReader is not open");
    }

    file_schema->reserve(_state->file_schema.size());
    for (size_t column_idx = 0; column_idx < _state->file_schema.size(); ++column_idx) {
        format::ColumnDefinition field;
        _fill_column_definition(*_state->file_schema[column_idx], &field);
        DORIS_CHECK(field.local_id == static_cast<int32_t>(column_idx));
        file_schema->push_back(std::move(field));
    }
    if (_global_rowid_context.has_value()) {
        file_schema->push_back(format::global_rowid_column_definition());
    }
    return Status::OK();
}

Status ParquetReader::open(std::shared_ptr<format::FileScanRequest> request) {
    SCOPED_TIMER(_parquet_profile.total_time);
    if (_state == nullptr || _state->file_context.native_metadata == nullptr) {
        return Status::Uninitialized("ParquetReader is not open");
    }
    auto request_snapshot = request;
    DORIS_CHECK(request_snapshot != nullptr);
    if (!request_snapshot->variant_schema_overrides.empty()) {
        // Apply table-format semantics before Variant projection planning. The override is the
        // explicit proof that an otherwise ordinary Parquet group is a Variant carrier.
        RETURN_IF_ERROR(apply_variant_schema_overrides(
                _state->file_context.native_metadata->schema(),
                request_snapshot->variant_schema_overrides, &_state->file_schema));
        for (auto& column_schema : _state->file_schema) {
            apply_timestamp_tz_mapping_in_variants(column_schema.get());
        }
        _state->file_context.contains_variant =
                std::ranges::any_of(_state->file_schema, [](const auto& column) {
                    DORIS_CHECK(column != nullptr);
                    return column->contains_variant;
                });
    }
    size_t variant_leaf_projection_candidates = 0;
    if (_state->file_context.contains_variant) {
        // This counter describes leaf candidates without scanning every row group's statistics.
        // The scheduler profiles the actual per-row-group leaf/full decision separately.
        variant_leaf_projection_candidates =
                count_variant_leaf_projection_candidates(_state->file_schema,
                                                         request_snapshot->predicate_columns) +
                count_variant_leaf_projection_candidates(_state->file_schema,
                                                         request_snapshot->non_predicate_columns);
    }
    if (_parquet_profile.variant_leaf_projections != nullptr) {
        COUNTER_UPDATE(_parquet_profile.variant_leaf_projections,
                       variant_leaf_projection_candidates);
    }
    RETURN_IF_ERROR(format::FileReader::open(std::move(request)));

    // `local_positions.empty()` means all columns are needed by table reader
    // TODO(gabriel): It will happen only for TVF `select *` query.
    if (request_snapshot->local_positions.empty()) {
        for (const auto& col : request_snapshot->predicate_columns) {
            request_snapshot->local_positions.emplace(col.column_id(),
                                                      format::LocalIndex(col.column_id().value()));
        }
        for (const auto& col : request_snapshot->non_predicate_columns) {
            request_snapshot->local_positions.emplace(col.column_id(),
                                                      format::LocalIndex(col.column_id().value()));
        }
    }

    RETURN_IF_ERROR(apply_output_bindings(request_snapshot->output_bindings, &_state->file_schema));
    apply_request_timestamp_semantics(&_state->file_schema, *request_snapshot);

    const auto num_fields = static_cast<int32_t>(_state->file_schema.size());
    const auto check_position = [&](const format::LocalColumnIndex& col) {
        DORIS_CHECK(request_snapshot->local_positions.contains(col.column_id()));
        const auto local_id = col.local_id();
        if (local_id == format::ROW_POSITION_COLUMN_ID ||
            local_id == format::GLOBAL_ROWID_COLUMN_ID) {
            return;
        }
        DORIS_CHECK(local_id >= 0 && local_id < num_fields);
    };
    std::ranges::for_each(request_snapshot->predicate_columns, check_position);
    std::ranges::for_each(request_snapshot->non_predicate_columns, check_position);

    // Reject requested unsupported logical leaves before row-group statistics, dictionaries,
    // bloom filters or page indexes inspect their physical fallback type. For example, a predicate
    // on TIME_MILLIS must fail here even when its INT32 statistics would prune every row group;
    // otherwise the same unsupported SELECT could fail or silently succeed depending on data.
    RETURN_IF_ERROR(validate_requested_columns_supported(_state->file_schema, *request_snapshot));

    auto row_group_plan = std::make_shared<RowGroupScanPlan>();
    ParquetScanRange scan_range;
    scan_range.start_offset = _file_description->range_start_offset;
    scan_range.size = _file_description->range_size;
    scan_range.file_size = _file_description->file_size;
    scan_range.row_group_id = _format_split_id;
    scan_range.row_group_id_end = _format_split_id_end;
    // Get selected ranges in row groups according to metadata (Row-Group level index and Page Index including Zonemap, Dictionary, Bloom Filter).
    RETURN_IF_ERROR(plan_parquet_row_groups(
            *_state->file_context.native_metadata, _state->file_schema, *request_snapshot,
            scan_range, _state->enable_bloom_filter, row_group_plan.get(), _state->timezone,
            _state->runtime_state, &_state->file_context,
            _parquet_profile.column_reader_profile()));
    if (_profile != nullptr) {
        _parquet_profile.update_pruning_stats(row_group_plan->pruning_stats);
    }
    // Native page readers admit exact validated page payloads to cache. Do not pre-register whole
    // column chunks here: footer offsets are untrusted and this obsolete range map is not consumed.
    _state->scan_plan = row_group_plan;
    _state->scheduler.set_page_skip_profile(_parquet_profile.page_skip_profile());
    if (_profile != nullptr) {
        _state->scheduler.set_pruning_profile(&_parquet_profile);
    }
    _state->scheduler.set_global_rowid_context(_global_rowid_context);
    _state->scheduler.set_scan_profile(_parquet_profile.scan_profile());
    DORIS_CHECK(_state->file_context.shared_file_context != nullptr);
    _state->scheduler.set_plan(std::move(row_group_plan));
    _state->scheduler.set_scan_request(
            request_snapshot, _state->file_context.shared_file_context->adaptive_scan_context);
    _eof = _state->scheduler.empty();
    return Status::OK();
}

FileReader::RuntimeFilterUpdater ParquetReader::runtime_filter_updater() {
    return [this](std::shared_ptr<format::FileScanRequest> request) {
        SCOPED_TIMER(_parquet_profile.total_time);
        SCOPED_TIMER(_parquet_profile.refresh_scan_request_time);
        if (_state == nullptr || _state->file_context.native_metadata == nullptr) {
            return Status::Uninitialized("ParquetReader is not open");
        }
        DORIS_CHECK(request != nullptr);
        RETURN_IF_ERROR(validate_requested_columns_supported(_state->file_schema, *request));
        // Existing column readers keep the active request until their row group drains.
        _state->scheduler.set_pending_scan_request(request);
        _request = std::move(request);
        return Status::OK();
    };
}

Status ParquetReader::get_block(Block* file_block, size_t* rows, bool* eof) {
    SCOPED_TIMER(_parquet_profile.total_time);
    if (_state == nullptr || _state->file_context.native_metadata == nullptr) {
        return Status::Uninitialized("ParquetReader is not open");
    }
    *rows = 0;
    if (_io_ctx != nullptr && _io_ctx->should_stop) {
        *eof = true;
        return Status::OK();
    }
    if (_eof) {
        *eof = true;
        return Status::OK();
    }
    if (_request == nullptr) {
        return Status::Cancelled("ParquetReader is closed");
    }

    const auto predicate_filtered_rows_before = _state->scheduler.predicate_filtered_rows();
    const auto raw_rows_read_before = _state->scheduler.raw_rows_read();
    Status st = _state->scheduler.read_next_batch(_state->file_context, _state->file_schema,
                                                  file_block, rows, eof);
    if (!st.ok()) {
        if (_io_ctx != nullptr && _io_ctx->should_stop) {
            *rows = 0;
            *eof = true;
            return Status::OK();
        }
        return st;
    }
    _sync_page_cache_profile();
    if (_io_ctx != nullptr) {
        _io_ctx->predicate_filtered_rows +=
                _state->scheduler.predicate_filtered_rows() - predicate_filtered_rows_before;
    }
    const auto raw_rows_read = _state->scheduler.raw_rows_read();
    DORIS_CHECK(raw_rows_read >= raw_rows_read_before);
    _record_scan_rows(raw_rows_read - raw_rows_read_before);
    _eof = *eof;
    return Status::OK();
}

bool ParquetReader::_should_stop() const {
    return _io_ctx != nullptr && _io_ctx->should_stop;
}

Status ParquetReader::_stop_status_if_requested(const Status& status) const {
    if (!status.ok() && _should_stop()) {
        return Status::EndOfFile("stop");
    }
    return status;
}

void ParquetReader::_sync_page_cache_profile() {
    if (_profile == nullptr || _state == nullptr) {
        return;
    }
    const auto stats = _state->file_context.page_cache_stats();
    COUNTER_UPDATE(_parquet_profile.page_read_counter,
                   stats.read_count - _reported_page_cache_stats.read_count);
    COUNTER_UPDATE(_parquet_profile.page_cache_write_counter,
                   stats.write_count - _reported_page_cache_stats.write_count);
    COUNTER_UPDATE(
            _parquet_profile.page_cache_compressed_write_counter,
            stats.compressed_write_count - _reported_page_cache_stats.compressed_write_count);
    COUNTER_UPDATE(_parquet_profile.page_cache_hit_counter,
                   stats.hit_count - _reported_page_cache_stats.hit_count);
    COUNTER_UPDATE(_parquet_profile.page_cache_missing_counter,
                   stats.miss_count - _reported_page_cache_stats.miss_count);
    COUNTER_UPDATE(_parquet_profile.page_cache_compressed_hit_counter,
                   stats.compressed_hit_count - _reported_page_cache_stats.compressed_hit_count);
    _reported_page_cache_stats = stats;
}

void ParquetReader::set_condition_cache_context(std::shared_ptr<ConditionCacheContext> ctx) {
    if (_state == nullptr || _state->scan_plan == nullptr ||
        _state->file_context.native_metadata->encryption() != nullptr) {
        return;
    }
    _state->scheduler.set_condition_cache_context(std::move(ctx));
    if (_io_ctx != nullptr) {
        // Condition-cache HIT filters row ranges before batch reading, so skipped rows never belong
        // to a later get_block() batch. Report the plan-level skipped rows at the same point where
        // the scan plan is rewritten.
        _io_ctx->condition_cache_filtered_rows += _state->scheduler.condition_cache_filtered_rows();
    }
}

int64_t ParquetReader::get_total_rows() const {
    if (_state == nullptr || _state->scan_plan == nullptr) {
        return 0;
    }
    int64_t rows = 0;
    for (const auto& row_group_plan : _state->scan_plan->row_groups) {
        rows += row_group_plan.row_group_rows;
    }
    return rows;
}

Status ParquetReader::get_aggregate_result(const format::FileAggregateRequest& request,
                                           format::FileAggregateResult* result) {
    SCOPED_TIMER(_parquet_profile.total_time);
    DORIS_CHECK(result != nullptr);
    if (_state == nullptr || _state->file_context.native_metadata == nullptr ||
        _state->scan_plan == nullptr) {
        return Status::Uninitialized("ParquetReader is not open");
    }
    if (_state->file_context.native_metadata->encryption() != nullptr) {
        return Status::NotSupported("File encryption [AGGREGATE_UNAVAILABLE]");
    }
    if (_should_stop()) {
        return Status::EndOfFile("stop");
    }
    result->count = 0;
    result->columns.clear();
    if (request.agg_type != TPushAggOp::type::COUNT &&
        request.agg_type != TPushAggOp::type::MINMAX) {
        return Status::NotSupported("Unsupported parquet aggregate pushdown type {}",
                                    request.agg_type);
    }

    // Aggregate pushdown bypasses the scheduler but still requires the exact pruned row-group set.
    // Finish lazy remote probes here; normal scans keep them at current-row-group granularity.
    RETURN_IF_ERROR(finalize_parquet_row_group_plans(
            *_state->file_context.native_metadata, _state->file_schema, *_request,
            _state->enable_bloom_filter, _state->scan_plan.get(), _state->timezone,
            _state->runtime_state, &_state->file_context, _parquet_profile.column_reader_profile(),
            _profile == nullptr ? nullptr : &_parquet_profile));

    for (const auto& aggregate_column : request.columns) {
        const auto local_id = aggregate_column.projection.local_id();
        if (local_id < 0 || local_id >= static_cast<int32_t>(_state->file_schema.size())) {
            return Status::InvalidArgument("Invalid parquet aggregate column id {}", local_id);
        }
        DORIS_CHECK(_state->file_schema[local_id] != nullptr);
        // Aggregate pushdown can return directly from footer statistics without constructing a
        // column reader. Validate first so MIN/MAX(TIME_MILLIS), or an all-pruned COUNT request,
        // cannot expose the physical INT32 fallback as a supported logical value.
        RETURN_IF_ERROR(validate_projected_leaves_supported(*_state->file_schema[local_id],
                                                            aggregate_column.projection));
    }

    // Aggregate row count in all selected row groups. For MIN/MAX aggregate, this is used to determine whether there is no row group selected.
    for (const auto& row_group_plan : _state->scan_plan->row_groups) {
        const auto& row_group_metadata = _state->file_context.native_metadata->to_thrift()
                                                 .row_groups[row_group_plan.row_group_id];
        result->count += row_group_metadata.num_rows;
    }
    if (request.agg_type == TPushAggOp::type::COUNT) {
        if (request.columns.empty()) {
            return Status::OK();
        }
        if (request.columns.size() != 1) {
            return Status::NotSupported("Parquet COUNT pushdown only supports one count column");
        }
        const auto& count_projection = request.columns[0].projection;
        const auto& root_schema = projected_root_schema(_state->file_schema, count_projection);
        std::vector<const ParquetColumnSchema*> date_leaves;
        if (_state->enable_strict_mode ||
            remove_nullable(root_schema.type)->get_primitive_type() == TYPE_DATEV2) {
            const auto collect_dates = [&](auto&& self, const ParquetColumnSchema& schema,
                                           const format::LocalColumnIndex* projection) -> void {
                if (schema.kind == ParquetColumnSchemaKind::PRIMITIVE) {
                    if (remove_nullable(schema.type)->get_primitive_type() == TYPE_DATEV2) {
                        date_leaves.push_back(&schema);
                    }
                    return;
                }
                for (const auto& child : schema.children) {
                    if (format::is_child_projected(projection, child->local_id)) {
                        self(self, *child,
                             format::find_child_projection(projection, child->local_id));
                    }
                }
            };
            collect_dates(collect_dates, root_schema, &count_projection);
        }
        const auto& footer = _state->file_context.native_metadata->to_thrift();
        // Older writers can publish incorrect all-NULL counts. They must not let COUNT
        // bypass DATE conversion when the same statistics are distrusted by normal reads.
        const bool null_count_trusted =
                native::parquet_reader_compat(footer.__isset.created_by ? footer.created_by : "")
                        .null_count_trusted;
        for (const auto* date_leaf : date_leaves) {
            // Definition levels count physical NULLs only. DATE conversion can add logical NULLs
            // or raise an error, including for nested children in strict mode. Validate every
            // projected DATE leaf before allowing a levels-only count to bypass conversion.
            for (const auto& row_group_plan : _state->scan_plan->row_groups) {
                const auto& group = _state->file_context.native_metadata->to_thrift()
                                            .row_groups[row_group_plan.row_group_id];
                const auto& chunk = group.columns[date_leaf->leaf_column_id];
                if (!chunk.__isset.meta_data || !chunk.meta_data.__isset.statistics) {
                    return Status::NotSupported("Parquet DATE COUNT requires value validation");
                }
                const auto stats = detail::sanitize_native_footer_statistics(
                        date_leaf->type_descriptor, chunk.meta_data.statistics,
                        detail::has_supported_type_defined_order(
                                _state->file_context.native_metadata->to_thrift(),
                                date_leaf->leaf_column_id));
                const auto decoded = ParquetStatisticsUtils::TransformColumnStatistics(
                        *date_leaf, &stats, chunk.meta_data.num_values, _state->timezone,
                        null_count_trusted);
                if (!decoded.has_min_max && !(decoded.has_null_count && !decoded.has_not_null)) {
                    return Status::NotSupported("Parquet DATE COUNT requires value validation");
                }
            }
        }
        // A required primitive COUNT(col) still carries its projection so the unsupported-type
        // validation above cannot be bypassed. Once validated, its definition level proves that
        // every selected row is non-NULL, so preserve the already-computed footer row count and
        // avoid reading definition levels merely to rediscover COUNT(col) == COUNT(*). Complex
        // roots continue through the shape reader because their count semantics and read-row
        // accounting are derived from nested levels.
        if (root_schema.kind == ParquetColumnSchemaKind::PRIMITIVE &&
            root_schema.max_definition_level == 0) {
            return Status::OK();
        }
        result->count = 0;
        for (const auto& row_group_plan : _state->scan_plan->row_groups) {
            std::unique_ptr<CountColumnReader> shape_reader;
            RETURN_IF_ERROR(CountColumnReader::create(
                    _state->file_context.native_data_file(), _state->file_context.native_metadata,
                    row_group_plan.row_group_id, root_schema, &count_projection,
                    _state->file_context.native_io_ctx,
                    _state->file_context.native_page_cache_enabled,
                    _state->file_context.native_page_cache_file_key,
                    _parquet_profile.scan_profile().column_reader_profile, &shape_reader));
            DORIS_CHECK(shape_reader != nullptr);

            int64_t row_group_cursor = 0;
            for (const auto& selected_range : row_group_plan.selected_ranges) {
                DORIS_CHECK(selected_range.start >= row_group_cursor);
                RETURN_IF_ERROR(_stop_status_if_requested(
                        shape_reader->skip(selected_range.start - row_group_cursor)));
                row_group_cursor = selected_range.start;

                int64_t range_rows_read = 0;
                while (range_rows_read < selected_range.length) {
                    const int64_t batch_rows =
                            std::min<int64_t>(_batch_size, selected_range.length - range_rows_read);
                    int64_t rows_read = 0;
                    RETURN_IF_ERROR(_stop_status_if_requested(
                            shape_reader->read_levels(batch_rows, &rows_read)));
                    if (rows_read != batch_rows) {
                        return Status::Corruption(
                                "Parquet COUNT reader returned {} rows, expected {}", rows_read,
                                batch_rows);
                    }
                    _record_scan_rows(rows_read);
                    result->count +=
                            count_loaded_non_null_values(root_schema, *shape_reader, rows_read);
                    range_rows_read += rows_read;
                    row_group_cursor += rows_read;
                }
            }
        }
        return Status::OK();
    }

    result->columns.resize(request.columns.size());
    for (size_t request_column_idx = 0; request_column_idx < request.columns.size();
         ++request_column_idx) {
        const auto file_column_id = request.columns[request_column_idx].projection.local_id();
        if (file_column_id < 0 ||
            file_column_id >= static_cast<int32_t>(_state->file_schema.size())) {
            return Status::InvalidArgument("Invalid parquet aggregate column id {}",
                                           file_column_id);
        }
        const auto& column_schema = _state->file_schema[file_column_id];
        DORIS_CHECK(column_schema != nullptr);
        const ParquetColumnSchema* leaf_schema = nullptr;
        RETURN_IF_ERROR(find_projected_minmax_leaf(
                *column_schema, request.columns[request_column_idx].projection, &leaf_schema));
        DORIS_CHECK(leaf_schema != nullptr);
        RETURN_IF_ERROR(validate_minmax_aggregate_statistics(*leaf_schema));

        auto& aggregate_column = result->columns[request_column_idx];
        aggregate_column.projection = request.columns[request_column_idx].projection;
        for (const auto& row_group_plan : _state->scan_plan->row_groups) {
            const auto& row_group_metadata = _state->file_context.native_metadata->to_thrift()
                                                     .row_groups[row_group_plan.row_group_id];
            DORIS_CHECK(leaf_schema->leaf_column_id >= 0 &&
                        leaf_schema->leaf_column_id <
                                static_cast<int>(row_group_metadata.columns.size()));
            const auto& column_chunk = row_group_metadata.columns[leaf_schema->leaf_column_id];
            DORIS_CHECK(column_chunk.__isset.meta_data);
            const auto& column_metadata = column_chunk.meta_data;
            std::optional<tparquet::Statistics> safe_statistics;
            if (column_metadata.__isset.statistics &&
                detail::can_use_native_footer_min_max(
                        leaf_schema->type_descriptor, column_metadata.statistics,
                        detail::has_supported_type_defined_order(
                                _state->file_context.native_metadata->to_thrift(),
                                leaf_schema->leaf_column_id))) {
                safe_statistics = detail::sanitize_native_footer_statistics(
                        leaf_schema->type_descriptor, column_metadata.statistics,
                        detail::has_supported_type_defined_order(
                                _state->file_context.native_metadata->to_thrift(),
                                leaf_schema->leaf_column_id));
            }
            const auto statistics = ParquetStatisticsUtils::TransformColumnStatistics(
                    *leaf_schema, safe_statistics.has_value() ? &*safe_statistics : nullptr,
                    column_metadata.num_values, _state->timezone);
            if (!statistics.has_min_max) {
                return Status::NotSupported("Missing parquet min/max statistics for column {}",
                                            leaf_schema->name);
            }
            if (!aggregate_column.has_min || statistics.min_value < aggregate_column.min_value) {
                aggregate_column.min_value = statistics.min_value;
                aggregate_column.has_min = true;
            }
            if (!aggregate_column.has_max || aggregate_column.max_value < statistics.max_value) {
                aggregate_column.max_value = statistics.max_value;
                aggregate_column.has_max = true;
            }
        }
        if (!aggregate_column.has_min || !aggregate_column.has_max) {
            return Status::NotSupported("No parquet row group selected for min/max pushdown");
        }
    }
    return Status::OK();
}

Status ParquetReader::get_metadata_aggregate_result(const format::FileAggregateRequest& request,
                                                    format::FileAggregateResult* result) {
    if (request.agg_type == TPushAggOp::type::COUNT && !request.columns.empty()) {
        if (request.columns.size() != 1 || _state == nullptr ||
            _state->file_context.native_metadata == nullptr) {
            return Status::NotSupported("Parquet COUNT requires row data");
        }
        const auto& projection = request.columns.front().projection;
        const auto& root_schema = projected_root_schema(_state->file_schema, projection);
        if (root_schema.kind != ParquetColumnSchemaKind::PRIMITIVE ||
            root_schema.max_definition_level != 0) {
            // Nullable and nested COUNT semantics come from definition/repetition levels. Do not
            // suppress row-group children unless the already-open reader can stay footer-only.
            return Status::NotSupported("Parquet COUNT requires definition levels");
        }
    }
    return get_aggregate_result(request, result);
}

Status ParquetReader::close() {
    _clear_decryption_parameters();
    SCOPED_TIMER(_parquet_profile.total_time);
    if (_state != nullptr) {
        _state->scheduler.close();
        _sync_page_cache_profile();
        RETURN_IF_ERROR(_state->file_context.close());
    }
    return FileReader::close();
}

void ParquetReader::_init_profile() {
    if (_profile_cache != nullptr) {
        _parquet_profile = _profile_cache->get();
    } else {
        // Standalone readers do not have a scan instance to own a shared counter set.
        _parquet_profile.init(_profile);
    }
}

} // namespace doris::format::parquet
