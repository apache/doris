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

#include "format_v2/native_table_reader.h"

#include <bvar/status.h>
#include <gen_cpp/ExternalTableSchema_types.h>
#include <gen_cpp/PlanNodes_types.h>
#include <gen_cpp/Types_types.h>

#include <algorithm>
#include <limits>
#include <memory>
#include <ranges>
#include <set>
#include <sstream>
#include <string_view>
#include <utility>
#include <vector>

#include "common/cast_set.h"
#include "common/status.h"
#include "core/assert_cast.h"
#include "core/column/column_const.h"
#include "core/column/column_map.h"
#include "core/column/column_struct.h"
#include "core/column/column_vector.h"
#include "core/data_type/data_type_array.h"
#include "core/data_type/data_type_factory.hpp"
#include "core/data_type/data_type_map.h"
#include "core/data_type/data_type_number.h"
#include "core/data_type/data_type_spatial.h"
#include "core/data_type/data_type_string.h"
#include "core/data_type/data_type_struct.h"
#include "core/data_type/primitive_type.h"
#include "exec/common/stringop_substring.h"
#include "exprs/vexpr_context.h"
#include "exprs/vslot_ref.h"
#include "format_v2/expr/evolution_cast.h"
#include "format_v2/parquet/reader/column_reader.h"
// Adding a format source changes unity groups; cache calls cannot depend on a neighbor's includes.
#include "format/format_common.h"
#include "format/table/deletion_vector_reader.h"
#include "format/table/iceberg_delete_file_reader_helper.h"
#include "format/table/iceberg_scan_semantics.h"
#include "format/table/paimon_deletion_vector.h"
#include "format_v2/column_mapper.h"
#include "format_v2/predicate_snapshot.h"
#include "format_v2/table/schema_history_util.h" // get_field_ptr
#include "io/file_factory.h"
#include "runtime/file_scan_profile.h"
#include "storage/segment/condition_cache.h"
#include "util/debug_points.h"
#include "util/hash_util.hpp"
#include "util/string_util.h"

namespace doris::format {

std::optional<std::string> NativeTableReader::_get_int96_timezone_override(
        const TFileScanRangeParams* params) {
    if (params == nullptr) {
        return std::nullopt;
    }
    // The timezone field predates the version marker. Honor intermediate FEs that send it alone,
    // including an explicit empty value selecting wall-clock semantics.
    if (params->__isset.hive_parquet_time_zone) {
        return params->hive_parquet_time_zone;
    }
    // Only a plan lacking both an explicit timezone and the new contract uses the legacy session.
    if (!params->__isset.parquet_timestamp_semantics_version ||
        params->parquet_timestamp_semantics_version < 1) {
        return std::nullopt;
    }
    return std::string {};
}

namespace {

// The namespace must be the same for both coarse and fine readers, even
// when runtime filters are still pending on one of them.
bool add_stable_s3_identity(const io::FileSystemProperties& fs, uint64_t& cache_digest) {
    if (fs.system_type != TFileType::FILE_S3) {
        return false;
    }
    const auto& properties = fs.properties;
    auto property = [&](const char* name) -> std::string_view {
        auto it = properties.find(name);
        return it == properties.end() ? std::string_view {} : it->second;
    };
    // Different tenants can share a bucket and endpoint. Use the FE fingerprint
    // only when both credentials and routing are fixed.
    const auto identity = property("doris.fs.cache.key");
    const auto override_endpoint = property("AWS_NEED_OVERRIDE_ENDPOINT");
    const bool fixed_auth =
            (!property("AWS_ACCESS_KEY").empty() && !property("AWS_SECRET_KEY").empty()) ||
            property("AWS_CREDENTIALS_PROVIDER_TYPE") == "ANONYMOUS";
    if (property("AWS_ENDPOINT").empty() || !fixed_auth ||
        (!override_endpoint.empty() && override_endpoint != "true") || identity.size() != 32 ||
        identity.find_first_not_of("0123456789abcdef") != std::string_view::npos) {
        return false;
    }
    for (const char* key : {"doris.fs.cache.key", "provider", "AWS_REGION", "AWS_ENDPOINT",
                            "AWS_NEED_OVERRIDE_ENDPOINT", "use_path_style"}) {
        if (auto it = properties.find(key); it != properties.end()) {
            cache_digest =
                    HashUtil::xxHash64WithSeed(it->first.data(), it->first.size(), cache_digest);
            cache_digest =
                    HashUtil::xxHash64WithSeed(it->second.data(), it->second.size(), cache_digest);
        }
    }
    return true;
}

bool supports_fine_filter(const FileScanRequest& request) {
    return std::ranges::all_of(request.conjuncts, [](const auto& ctx) {
        const auto& root = ctx->root();
        const auto impl = root->get_impl();
        return root->is_rf_wrapper() && impl && impl->is_safe_to_execute_on_selected_rows();
    });
}

void extend_format_split_id_range(PhysicalFileSplit* destination, const PhysicalFileSplit& source) {
    DORIS_CHECK(destination != nullptr);
    DORIS_CHECK(destination->format_split_id >= 0 && source.format_split_id >= 0);
    const int64_t destination_end = destination->format_split_id_end >= 0
                                            ? destination->format_split_id_end
                                            : destination->format_split_id;
    const int64_t source_end =
            source.format_split_id_end >= 0 ? source.format_split_id_end : source.format_split_id;
    DORIS_CHECK(destination_end < std::numeric_limits<int64_t>::max());
    DORIS_CHECK(source.format_split_id == destination_end + 1);
    destination->format_split_id_end = source_end;
}

std::vector<PhysicalFileSplit> coalesce_physical_splits(std::vector<PhysicalFileSplit> splits,
                                                        int64_t target_split_size) {
    if (target_split_size <= 0 || splits.size() < 2) {
        return splits;
    }

    const auto target_size = static_cast<uint64_t>(target_split_size);
    std::vector<PhysicalFileSplit> merged;
    merged.reserve(splits.size());
    auto current = std::move(splits.front());
    for (size_t index = 1; index < splits.size(); ++index) {
        auto& next = splits[index];
        const bool valid_ranges = current.start_offset >= 0 && current.size >= 0 &&
                                  next.start_offset >= 0 && next.size >= 0;
        const uint64_t current_start =
                valid_ranges ? static_cast<uint64_t>(current.start_offset) : 0;
        const uint64_t current_end = valid_ranges ? current_start + current.size : 0;
        const uint64_t next_start = valid_ranges ? static_cast<uint64_t>(next.start_offset) : 0;
        const uint64_t next_end = valid_ranges ? next_start + next.size : 0;
        const int64_t current_id_end = current.format_split_id_end >= 0
                                               ? current.format_split_id_end
                                               : current.format_split_id;
        const bool consecutive_ids = current_id_end >= 0 &&
                                     current_id_end < std::numeric_limits<int64_t>::max() &&
                                     next.format_split_id == current_id_end + 1;
        // Coalescing changes only scheduling granularity. Exact format ids remain attached so byte
        // padding or skipped physical granules cannot change which rows a child owns.
        const bool fits_target = valid_ranges && current.file_context == next.file_context &&
                                 consecutive_ids && next_start >= current_start &&
                                 next_end >= current_end && next_end - current_start <= target_size;
        if (fits_target) {
            current.size = cast_set<int64_t>(next_end - current_start);
            extend_format_split_id_range(&current, next);
        } else {
            merged.push_back(std::move(current));
            current = std::move(next);
        }
    }
    merged.push_back(std::move(current));

    if (merged.size() > 1) {
        auto& previous = merged[merged.size() - 2];
        auto& tail = merged.back();
        const bool valid_ranges = previous.start_offset >= 0 && previous.size >= 0 &&
                                  tail.start_offset >= 0 && tail.size >= 0;
        const uint64_t previous_start =
                valid_ranges ? static_cast<uint64_t>(previous.start_offset) : 0;
        const uint64_t previous_end = valid_ranges ? previous_start + previous.size : 0;
        const uint64_t tail_start = valid_ranges ? static_cast<uint64_t>(tail.start_offset) : 0;
        const uint64_t tail_end = valid_ranges ? tail_start + tail.size : 0;
        const uint64_t combined_size = valid_ranges ? tail_end - previous_start : 0;
        const int64_t previous_id_end = previous.format_split_id_end >= 0
                                                ? previous.format_split_id_end
                                                : previous.format_split_id;
        const bool consecutive_ids = previous_id_end >= 0 &&
                                     previous_id_end < std::numeric_limits<int64_t>::max() &&
                                     tail.format_split_id == previous_id_end + 1;
        // Avoid a tiny final task only when the ownership envelopes touch. A pruned gap must not
        // inflate its predecessor far beyond the FE target.
        if (valid_ranges && previous.file_context == tail.file_context && consecutive_ids &&
            previous.size <= target_split_size && tail.size <= (target_split_size - 1) / 2 &&
            tail_start <= previous_end && tail_end >= previous_end &&
            combined_size <= static_cast<uint64_t>(std::numeric_limits<int64_t>::max())) {
            previous.size = static_cast<int64_t>(combined_size);
            extend_format_split_id_range(&previous, tail);
            merged.pop_back();
        }
    }
    return merged;
}

template <typename T, typename Formatter>
std::string join_table_reader_debug_strings(const std::vector<T>& values, Formatter formatter) {
    std::ostringstream out;
    out << "[";
    for (size_t i = 0; i < values.size(); ++i) {
        if (i > 0) {
            out << ", ";
        }
        out << formatter(values[i]);
    }
    out << "]";
    return out.str();
}

std::string file_format_to_string(FileFormat format) {
    switch (format) {
    case FileFormat::AVRO:
        return "AVRO";
    case FileFormat::PARQUET:
        return "PARQUET";
    case FileFormat::ORC:
        return "ORC";
    case FileFormat::CSV:
        return "CSV";
    case FileFormat::JSON:
        return "JSON";
    case FileFormat::TEXT:
        return "TEXT";
    case FileFormat::JNI:
        return "JNI";
    case FileFormat::ARROW:
        return "ARROW";
    case FileFormat::MONGODB:
        return "MONGODB";
    case FileFormat::ES_HTTP:
        return "ES_HTTP";
    case FileFormat::WAL:
        return "WAL";
    case FileFormat::LANCE:
        return "LANCE";
    }
    return "UNKNOWN";
}

std::string push_down_agg_to_string(TPushAggOp::type op) {
    switch (op) {
    case TPushAggOp::NONE:
        return "NONE";
    case TPushAggOp::COUNT:
        return "COUNT";
    case TPushAggOp::MINMAX:
        return "MINMAX";
    case TPushAggOp::MIX:
        return "MIX";
    case TPushAggOp::COUNT_ON_INDEX:
        return "COUNT_ON_INDEX";
    }
    return "UNKNOWN";
}

std::string current_file_debug_string(const std::unique_ptr<ScanTask>& task) {
    if (task == nullptr || task->data_file == nullptr) {
        return "null";
    }
    const auto& file = *task->data_file;
    std::ostringstream out;
    out << "FileDescription{path=" << file.path << ", file_size=" << file.file_size
        << ", range_start_offset=" << file.range_start_offset << ", range_size=" << file.range_size
        << ", mtime=" << file.mtime << ", fs_name=" << file.fs_name
        << ", is_immutable=" << file.is_immutable
        << ", file_cache_admission=" << file.file_cache_admission << "}";
    return out.str();
}

std::string partition_values_debug_string(const std::map<std::string, Field>& partition_values) {
    std::ostringstream out;
    out << "{";
    size_t idx = 0;
    for (const auto& [key, _] : partition_values) {
        if (idx++ > 0) {
            out << ", ";
        }
        out << key;
    }
    out << "}";
    return out.str();
}

const schema::external::TField* find_external_field_by_id(
        const schema::external::TStructField* root, int32_t field_id) {
    if (root == nullptr || !root->__isset.fields) {
        return nullptr;
    }
    for (const auto& field_ptr : root->fields) {
        const auto* field = get_field_ptr(field_ptr);
        if (field == nullptr) {
            continue;
        }
        if (field->__isset.id && field->id == field_id) {
            return field;
        }
        if (!field->__isset.nestedField) {
            continue;
        }
        if (field->nestedField.__isset.struct_field) {
            if (const auto* result =
                        find_external_field_by_id(&field->nestedField.struct_field, field_id);
                result != nullptr) {
                return result;
            }
        } else if (field->nestedField.__isset.array_field &&
                   field->nestedField.array_field.__isset.item_field) {
            const auto* child = get_field_ptr(field->nestedField.array_field.item_field);
            if (child != nullptr) {
                schema::external::TStructField child_root;
                child_root.__set_fields({field->nestedField.array_field.item_field});
                if (const auto* result = find_external_field_by_id(&child_root, field_id);
                    result != nullptr) {
                    return result;
                }
            }
        } else if (field->nestedField.__isset.map_field) {
            schema::external::TStructField child_root;
            std::vector<schema::external::TFieldPtr> children;
            if (field->nestedField.map_field.__isset.key_field) {
                children.push_back(field->nestedField.map_field.key_field);
            }
            if (field->nestedField.map_field.__isset.value_field) {
                children.push_back(field->nestedField.map_field.value_field);
            }
            child_root.__set_fields(children);
            if (const auto* result = find_external_field_by_id(&child_root, field_id);
                result != nullptr) {
                return result;
            }
        }
    }
    return nullptr;
}

bool find_external_field_path_by_id(const schema::external::TField* field, int32_t field_id,
                                    std::vector<const schema::external::TField*>* const path) {
    DORIS_CHECK(path != nullptr);
    DORIS_CHECK(field != nullptr);
    path->push_back(field);
    if (field->__isset.id && field->id == field_id) {
        return true;
    }
    if (field->__isset.nestedField && field->nestedField.__isset.struct_field &&
        field->nestedField.struct_field.__isset.fields) {
        for (const auto& child_ptr : field->nestedField.struct_field.fields) {
            const auto* child = get_field_ptr(child_ptr);
            if (child != nullptr && find_external_field_path_by_id(child, field_id, path)) {
                return true;
            }
        }
    }
    path->pop_back();
    return false;
}

std::optional<std::vector<const schema::external::TField*>> find_external_struct_field_path_by_id(
        const schema::external::TSchema& schema, int32_t field_id) {
    if (!schema.__isset.root_field || !schema.root_field.__isset.fields) {
        return std::nullopt;
    }
    std::vector<const schema::external::TField*> path;
    for (const auto& field_ptr : schema.root_field.fields) {
        const auto* field = get_field_ptr(field_ptr);
        if (field != nullptr && find_external_field_path_by_id(field, field_id, &path)) {
            return path;
        }
    }
    return std::nullopt;
}

bool find_column_identity_path_by_id(const std::vector<ColumnDefinition>& fields, int32_t field_id,
                                     std::vector<ColumnDefinition>* path) {
    DORIS_CHECK(path != nullptr);
    for (const auto& field : fields) {
        path->push_back(field);
        if (field.has_identifier_field_id() && field.get_identifier_field_id() == field_id) {
            return true;
        }
        if (find_column_identity_path_by_id(field.children, field_id, path)) {
            return true;
        }
        path->pop_back();
    }
    return false;
}

const ColumnDefinition* find_identity_child(const ColumnDefinition& projected_child,
                                            const ColumnDefinition& identity_parent) {
    const auto child_it = std::ranges::find_if(
            identity_parent.children, [&](const ColumnDefinition& identity_child) {
                if (projected_child.has_identifier_field_id() &&
                    identity_child.has_identifier_field_id()) {
                    return projected_child.get_identifier_field_id() ==
                           identity_child.get_identifier_field_id();
                }
                if (to_lower(projected_child.name) == to_lower(identity_child.name)) {
                    return true;
                }
                return std::ranges::any_of(
                        identity_child.name_mapping, [&](const std::string& alias) {
                            return to_lower(projected_child.name) == to_lower(alias);
                        });
            });
    return child_it == identity_parent.children.end() ? nullptr : &*child_it;
}

void attach_full_schema_identity(ColumnDefinition* projected, const ColumnDefinition& identity) {
    DORIS_CHECK(projected != nullptr);
    // Access-path children control materialization, but wrapper discovery needs sibling IDs that
    // were pruned from that projection. Keep the complete identity tree on a separate channel.
    projected->identity_children = identity.children;
    for (auto& projected_child : projected->children) {
        if (const auto* identity_child = find_identity_child(projected_child, identity);
            identity_child != nullptr) {
            attach_full_schema_identity(&projected_child, *identity_child);
        }
    }
}

void clear_initial_default_metadata(ColumnDefinition* column) {
    DORIS_CHECK(column != nullptr);
    column->initial_default_value.reset();
    column->initial_default_value_is_base64 = false;
    for (auto& child : column->children) {
        clear_initial_default_metadata(&child);
    }
}

bool external_field_matches_name(const schema::external::TField& field, const std::string& name) {
    if (field.__isset.name && to_lower(field.name) == to_lower(name)) {
        return true;
    }
    return field.__isset.name_mapping &&
           std::ranges::any_of(field.name_mapping, [&](const std::string& alias) {
               return to_lower(alias) == to_lower(name);
           });
}

DataTypePtr find_struct_child_type_by_external_field(const DataTypeStruct& struct_type,
                                                     const schema::external::TField& field,
                                                     bool prefer_current_name) {
    if (prefer_current_name && field.__isset.name) {
        for (size_t field_idx = 0; field_idx < struct_type.get_elements().size(); ++field_idx) {
            if (to_lower(field.name) == to_lower(struct_type.get_element_name(field_idx))) {
                return struct_type.get_element(field_idx);
            }
        }
    }
    for (size_t field_idx = 0; field_idx < struct_type.get_elements().size(); ++field_idx) {
        const auto& element_name = struct_type.get_element_name(field_idx);
        if (external_field_matches_name(field, element_name)) {
            return struct_type.get_element(field_idx);
        }
    }
    return nullptr;
}

DataTypePtr restore_current_primitive_type(const schema::external::TField& field,
                                           DataTypePtr fallback_type) {
    if (!field.__isset.type) {
        return fallback_type;
    }
    DORIS_CHECK(fallback_type != nullptr);
    const auto primitive_type = thrift_to_type(field.type.type);
    // A hidden equality-delete key can fall back to unannotated VARBINARY. The table's
    // declared GEOGRAPHY('EPSG:4326', 'karney') must come from the schema, not that file.
    if (primitive_type == TYPE_GEOMETRY || primitive_type == TYPE_GEOGRAPHY) {
        DORIS_CHECK(field.type.__isset.spatial_crs);
        DORIS_CHECK(primitive_type != TYPE_GEOGRAPHY || field.type.__isset.spatial_algorithm);
        DataTypePtr spatial = std::make_shared<DataTypeSpatial>(
                primitive_type, field.type.spatial_crs, field.type.spatial_algorithm);
        return fallback_type->is_nullable() ? make_nullable(spatial) : spatial;
    }
    // Legacy schema carriers used STRING placeholders. Retain the spatial type for those
    // descriptors, but honor a declared BINARY even when its file has a spatial annotation.
    const auto fallback_primitive = fallback_type->get_primitive_type();
    if (primitive_type != TYPE_VARBINARY &&
        (fallback_primitive == TYPE_GEOMETRY || fallback_primitive == TYPE_GEOGRAPHY)) {
        return fallback_type;
    }
    if (is_complex_type(primitive_type)) {
        return fallback_type;
    }
    // The delete file can expose an older physical type, but initial defaults belong to the
    // current table field. Restore that type from FE before parsing the default and let the table
    // reader apply the normal promotion cast to the delete-key type.
    return DataTypeFactory::instance().create_data_type(
            primitive_type, fallback_type->is_nullable(),
            field.type.__isset.precision ? field.type.precision : 0,
            field.type.__isset.scale ? field.type.scale : 0,
            field.type.__isset.len ? field.type.len : -1);
}

ColumnDefinition build_schema_column_metadata_from_external_field(
        const schema::external::TField& field, DataTypePtr type) {
    type = restore_current_primitive_type(field, std::move(type));
    return ColumnDefinition {
            .identifier = field.__isset.id ? Field::create_field<TYPE_INT>(field.id) : Field {},
            .name = field.__isset.name ? field.name : "",
            .name_mapping =
                    field.__isset.name_mapping ? field.name_mapping : std::vector<std::string> {},
            .has_name_mapping = field.__isset.name_mapping_is_authoritative &&
                                field.name_mapping_is_authoritative,
            .type = std::move(type),
            .children = {},
            .default_expr = nullptr,
            .initial_default_value = field.__isset.initial_default_value
                                             ? std::make_optional(field.initial_default_value)
                                             : std::nullopt,
            .initial_default_value_is_base64 = field.__isset.initial_default_value_is_base64 &&
                                               field.initial_default_value_is_base64,
            .is_optional = field.__isset.is_optional ? std::make_optional(field.is_optional)
                                                     : std::nullopt,
            .timestamp_is_adjusted_to_utc =
                    field.__isset.timestamp_is_adjusted_to_utc
                            ? std::make_optional(field.timestamp_is_adjusted_to_utc)
                            : std::nullopt,
            .is_partition_key = false,
    };
}

// NOLINTNEXTLINE(readability-function-size): keep recursive Iceberg type reconstruction together.
ColumnDefinition build_schema_column_from_external_field(const schema::external::TField& field,
                                                         DataTypePtr type,
                                                         bool prefer_current_name) {
    auto column = build_schema_column_metadata_from_external_field(field, std::move(type));
    if (column.type == nullptr || !field.__isset.nestedField) {
        return column;
    }

    const auto nested_type = remove_nullable(column.type);
    switch (nested_type->get_primitive_type()) {
    case TYPE_STRUCT: {
        if (!field.nestedField.__isset.struct_field ||
            !field.nestedField.struct_field.__isset.fields) {
            return column;
        }
        const auto& struct_type = assert_cast<const DataTypeStruct&>(*nested_type);
        for (const auto& child_ptr : field.nestedField.struct_field.fields) {
            const auto* child_field = get_field_ptr(child_ptr);
            if (child_field == nullptr || !child_field->__isset.name) {
                continue;
            }
            auto child_type = find_struct_child_type_by_external_field(struct_type, *child_field,
                                                                       prefer_current_name);
            if (child_type == nullptr) {
                continue;
            }
            column.children.push_back(build_schema_column_from_external_field(
                    *child_field, child_type, prefer_current_name));
        }
        break;
    }
    case TYPE_ARRAY: {
        if (!field.nestedField.__isset.array_field ||
            !field.nestedField.array_field.__isset.item_field) {
            return column;
        }
        const auto* item_field = get_field_ptr(field.nestedField.array_field.item_field);
        if (item_field == nullptr) {
            return column;
        }
        const auto& array_type = assert_cast<const DataTypeArray&>(*nested_type);
        auto child = build_schema_column_from_external_field(
                *item_field, array_type.get_nested_type(), prefer_current_name);
        child.name = "element";
        if (child.has_identifier_name()) {
            child.identifier = Field::create_field<TYPE_STRING>(child.name);
        }
        column.children.push_back(std::move(child));
        break;
    }
    case TYPE_MAP: {
        if (!field.nestedField.__isset.map_field ||
            !field.nestedField.map_field.__isset.key_field ||
            !field.nestedField.map_field.__isset.value_field) {
            return column;
        }
        const auto& map_type = assert_cast<const DataTypeMap&>(*nested_type);
        const auto* key_field = get_field_ptr(field.nestedField.map_field.key_field);
        if (key_field != nullptr) {
            auto child = build_schema_column_from_external_field(
                    *key_field, map_type.get_key_type(), prefer_current_name);
            child.name = "key";
            if (child.has_identifier_name()) {
                child.identifier = Field::create_field<TYPE_STRING>(child.name);
            }
            column.children.push_back(std::move(child));
        }
        const auto* value_field = get_field_ptr(field.nestedField.map_field.value_field);
        if (value_field != nullptr) {
            auto child = build_schema_column_from_external_field(
                    *value_field, map_type.get_value_type(), prefer_current_name);
            child.name = "value";
            if (child.has_identifier_name()) {
                child.identifier = Field::create_field<TYPE_STRING>(child.name);
            }
            column.children.push_back(std::move(child));
        }
        break;
    }
    default:
        break;
    }
    return column;
}

const schema::external::TField* find_external_root_field(const TFileScanRangeParams* params,
                                                         const ColumnDefinition& column) {
    const auto* schema = find_current_schema(params);
    if (schema == nullptr || !schema->__isset.root_field || !schema->root_field.__isset.fields) {
        return nullptr;
    }
    if (!supports_iceberg_scan_semantics_v1(params)) {
        // Old BEs used one ordered current-name/alias pass. Preserve that result for old-FE plans
        // until the explicit scan-semantics marker makes exact-name precedence cluster-wide.
        for (const auto& field_ptr : schema->root_field.fields) {
            const auto* field = get_field_ptr(field_ptr);
            if (field != nullptr && external_field_matches_name(*field, column.name)) {
                return field;
            }
        }
        return nullptr;
    }
    // A reused name identifies the newly added field, not an older sibling that retained that
    // spelling as an alias. Exhaust exact current names before consulting historical aliases.
    for (const auto& field_ptr : schema->root_field.fields) {
        const auto* field = get_field_ptr(field_ptr);
        if (field != nullptr && field->__isset.name &&
            to_lower(field->name) == to_lower(column.name)) {
            return field;
        }
    }
    for (const auto& field_ptr : schema->root_field.fields) {
        const auto* field = get_field_ptr(field_ptr);
        if (field != nullptr && field->__isset.name_mapping &&
            std::ranges::any_of(field->name_mapping, [&](const std::string& alias) {
                return to_lower(alias) == to_lower(column.name);
            })) {
            return field;
        }
    }
    return nullptr;
}

std::string expr_context_debug_string(const VExprContextSPtr& context) {
    if (context == nullptr) {
        return "null";
    }
    const auto root = context->root();
    if (root == nullptr) {
        return "VExprContext{root=null}";
    }
    std::ostringstream out;
    out << "VExprContext{root_name=" << root->expr_name() << ", root_debug=" << root->debug_string()
        << "}";
    return out.str();
}

std::string table_filter_debug_string(const TableFilter& filter) {
    std::ostringstream out;
    out << "TableFilter{conjunct=" << expr_context_debug_string(filter.conjunct)
        << ", global_indices="
        << join_table_reader_debug_strings(
                   filter.global_indices,
                   [](GlobalIndex global_index) { return std::to_string(global_index.value()); })
        << "}";
    return out.str();
}

bool contains_runtime_filter(const VExprContextSPtrs& conjuncts) {
    return std::ranges::any_of(conjuncts, [](const auto& conjunct) {
        return conjunct != nullptr && conjunct->root() != nullptr &&
               conjunct->root()->is_rf_wrapper();
    });
}

void collect_global_indices(const VExprSPtr& expr, std::set<GlobalIndex>* global_indices) {
    if (expr == nullptr) {
        return;
    }
    if (expr->is_rf_wrapper()) {
        // RuntimeFilterExpr wraps a real predicate expression but its own thrift node can still
        // look like SLOT_REF. Collect indices from the wrapped predicate; do not cast the wrapper
        // itself to VSlotRef.
        collect_global_indices(expr->get_impl(), global_indices);
        return;
    }
    if (expr->is_slot_ref()) {
        const auto* slot_ref = assert_cast<const VSlotRef*>(expr.get());
        DORIS_CHECK(slot_ref->column_id() >= 0);
        global_indices->insert(GlobalIndex(cast_set<size_t>(slot_ref->column_id())));
    }
    for (const auto& child : expr->children()) {
        collect_global_indices(child, global_indices);
    }
}

Status build_table_filters_from_conjunct(const VExprContextSPtr& conjunct, RuntimeState* state,
                                         std::vector<TableFilter>* table_filters) {
    if (conjunct == nullptr) {
        return Status::OK();
    }
    std::set<GlobalIndex> global_indices;
    collect_global_indices(conjunct->root(), &global_indices);
    if (!global_indices.empty()) {
        TableFilter table_filter;
        VExprSPtr filter_root;
        RETURN_IF_ERROR(clone_table_expr_tree(conjunct->root(), &filter_root));
        table_filter.conjunct = VExprContext::create_shared(std::move(filter_root));
        for (const auto global_index : global_indices) {
            table_filter.global_indices.push_back(global_index);
        }
        table_filters->push_back(std::move(table_filter));
    }
    return Status::OK();
}

Status parse_deletion_vector(const char* buf, size_t buffer_size, DeleteFileDesc::Format format,
                             DeletionVector* deletion_vector) {
    DORIS_CHECK(buf != nullptr);
    DORIS_CHECK(deletion_vector != nullptr);
    DORIS_CHECK(format == DeleteFileDesc::Format::PAIMON ||
                format == DeleteFileDesc::Format::ICEBERG);

    if (format == DeleteFileDesc::Format::PAIMON) {
        RETURN_IF_ERROR(decode_paimon_deletion_vector_buffer(buf, buffer_size, deletion_vector));
        return Status::OK();
    }

    return decode_iceberg_deletion_vector_buffer(buf, buffer_size, deletion_vector);
}

} // namespace

std::shared_ptr<io::FileSystemProperties> create_system_properties(
        const TFileScanRangeParams* scan_params) {
    auto system_properties = std::make_shared<io::FileSystemProperties>();
    if (scan_params == nullptr || !scan_params->__isset.file_type) {
        system_properties->system_type = TFileType::FILE_LOCAL;
        return system_properties;
    }
    system_properties->system_type = scan_params->file_type;
    system_properties->properties = scan_params->properties;
    system_properties->hdfs_params = scan_params->hdfs_params;
    if (scan_params->__isset.broker_addresses) {
        system_properties->broker_addresses.assign(scan_params->broker_addresses.begin(),
                                                   scan_params->broker_addresses.end());
    }
    return system_properties;
}

std::string NativeTableReader::debug_string() const {
    std::ostringstream out;
    out << "NativeTableReader{format=" << file_format_to_string(_format)
        << ", push_down_agg_type=" << push_down_agg_to_string(_push_down_agg_type)
        << ", aggregate_pushdown_tried=" << _aggregate_pushdown_tried
        << ", has_current_reader=" << (_data_reader.reader != nullptr)
        << ", has_current_task=" << (_current_task != nullptr)
        << ", current_file=" << current_file_debug_string(_current_task)
        << ", has_delete_rows=" << (_delete_rows != nullptr)
        << ", delete_row_count=" << (_delete_rows == nullptr ? 0 : _delete_rows->size())
        << ", has_deletion_vector=" << (_deletion_vector != nullptr)
        << ", deletion_vector_cardinality="
        << (_deletion_vector == nullptr ? 0 : _deletion_vector->cardinality())
        << ", has_system_properties=" << (_system_properties != nullptr) << ", system_type="
        << (_system_properties == nullptr ? static_cast<int>(TFileType::FILE_LOCAL)
                                          : static_cast<int>(_system_properties->system_type))
        << ", has_scan_params=" << (_scan_params != nullptr)
        << ", has_io_ctx=" << (_io_ctx != nullptr)
        << ", has_runtime_state=" << (_runtime_state != nullptr)
        << ", has_scanner_profile=" << (_scanner_profile != nullptr)
        << ", mapper_options=" << _mapper_options.debug_string() << ", projected_columns="
        << join_table_reader_debug_strings(
                   _projected_columns,
                   [](const ColumnDefinition& column) { return column.debug_string(); })
        << ", partition_values=" << partition_values_debug_string(_partition_values)
        << ", table_filters="
        << join_table_reader_debug_strings(
                   _table_filters,
                   [](const TableFilter& filter) { return table_filter_debug_string(filter); })
        << ", conjunct_count=" << _conjuncts.size() << ", conjuncts="
        << join_table_reader_debug_strings(_conjuncts,
                                           [](const VExprContextSPtr& conjunct) {
                                               return expr_context_debug_string(conjunct);
                                           })
        << ", file_schema="
        << join_table_reader_debug_strings(
                   _data_reader.file_schema,
                   [](const ColumnDefinition& field) { return field.debug_string(); })
        << ", file_block_layout="
        << join_table_reader_debug_strings(
                   _data_reader.file_block_layout,
                   [](const FileBlockColumn& column) {
                       std::ostringstream column_out;
                       column_out << "FileBlockColumn{file_column_id=" << column.file_column_id
                                  << ", name=" << column.name << ", type="
                                  << (column.type == nullptr ? "null" : column.type->get_name())
                                  << "}";
                       return column_out.str();
                   })
        << ", block_template_columns=" << _data_reader.block_template.columns()
        << ", column_mapper="
        << (_data_reader.column_mapper == nullptr ? "null"
                                                  : _data_reader.column_mapper->debug_string())
        << "}";
    return out.str();
}

Status TableReaderRuntime::annotate_projected_column(const TFileScanSlotInfo& slot_info,
                                                     ProjectedColumnBuildContext* context,
                                                     ColumnDefinition* column) const {
    (void)slot_info;
    DORIS_CHECK(context != nullptr);
    DORIS_CHECK(column != nullptr);
    context->schema_column.reset();
    const auto* schema_field = find_external_root_field(context->scan_params, *column);
    if (schema_field == nullptr) {
        return Status::OK();
    }
    const bool use_current_semantics = supports_iceberg_scan_semantics_v1(context->scan_params);
    context->schema_column = build_schema_column_from_external_field(*schema_field, column->type,
                                                                     use_current_semantics);
    if (!use_current_semantics) {
        // IDs and encoded defaults predate the result-changing semantics. Strip only the new
        // default channel so an old-FE plan keeps the same generic root/nested values on every BE.
        clear_initial_default_metadata(&*context->schema_column);
    }
    column->identifier = context->schema_column->identifier;
    column->name_mapping = context->schema_column->name_mapping;
    column->has_name_mapping = context->schema_column->has_name_mapping;
    // Projected roots already carry a generic FE default expression, but Iceberg binary defaults
    // need the raw Base64 marker so missing-file materialization can decode rather than copy text.
    column->initial_default_value = context->schema_column->initial_default_value;
    column->initial_default_value_is_base64 =
            context->schema_column->initial_default_value_is_base64;
    return Status::OK();
}

std::optional<ColumnDefinition> NativeTableReader::_find_table_column_by_field_id(
        int32_t field_id, DataTypePtr type, bool include_historical_schemas) const {
    if (_scan_params == nullptr || !_scan_params->__isset.history_schema_info ||
        _scan_params->history_schema_info.empty()) {
        return std::nullopt;
    }
    const auto find_field = [field_id](const schema::external::TSchema& schema) {
        return schema.__isset.root_field ? find_external_field_by_id(&schema.root_field, field_id)
                                         : nullptr;
    };

    const auto* current_schema = find_current_schema(_scan_params);
    if (const auto* field = find_field(*current_schema); field != nullptr) {
        return build_schema_column_from_external_field(
                *field, std::move(type), supports_iceberg_scan_semantics_v1(_scan_params));
    }
    if (!include_historical_schemas) {
        return std::nullopt;
    }

    const schema::external::TSchema* latest_schema = nullptr;
    const schema::external::TField* latest_field = nullptr;
    for (const auto& candidate_schema : _scan_params->history_schema_info) {
        if (&candidate_schema == current_schema) {
            continue;
        }
        const auto* candidate_field = find_field(candidate_schema);
        if (candidate_field == nullptr) {
            continue;
        }
        if (latest_schema == nullptr || (candidate_schema.__isset.schema_id &&
                                         (!latest_schema->__isset.schema_id ||
                                          candidate_schema.schema_id > latest_schema->schema_id))) {
            latest_schema = &candidate_schema;
            latest_field = candidate_field;
        }
    }
    if (latest_field == nullptr) {
        return std::nullopt;
    }
    return build_schema_column_from_external_field(
            *latest_field, std::move(type), supports_iceberg_scan_semantics_v1(_scan_params));
}

std::optional<std::vector<ColumnDefinition>> NativeTableReader::_find_table_column_path_by_field_id(
        int32_t field_id, DataTypePtr leaf_type, bool include_historical_schemas) const {
    if (_scan_params == nullptr || !_scan_params->__isset.history_schema_info ||
        _scan_params->history_schema_info.empty()) {
        return std::nullopt;
    }
    const auto build_path = [&](const schema::external::TSchema& schema)
            -> std::optional<std::vector<ColumnDefinition>> {
        auto external_path = find_external_struct_field_path_by_id(schema, field_id);
        if (!external_path.has_value()) {
            return std::nullopt;
        }

        std::vector<DataTypePtr> path_types(external_path->size());
        path_types.back() = leaf_type;
        for (size_t index = external_path->size(); index > 1; --index) {
            const auto* parent = (*external_path)[index - 2];
            const auto* child = (*external_path)[index - 1];
            DORIS_CHECK(parent != nullptr);
            DORIS_CHECK(child != nullptr);
            DORIS_CHECK(child->__isset.name);
            if (!parent->__isset.nestedField || !parent->nestedField.__isset.struct_field) {
                return std::nullopt;
            }
            DataTypePtr path_type = std::make_shared<DataTypeStruct>(
                    DataTypes {path_types[index - 1]}, Strings {child->name});
            if (parent->__isset.is_optional && parent->is_optional) {
                path_type = make_nullable(path_type);
            }
            path_types[index - 2] = std::move(path_type);
        }

        std::vector<ColumnDefinition> result;
        result.reserve(external_path->size());
        for (size_t index = 0; index < external_path->size(); ++index) {
            result.push_back(build_schema_column_metadata_from_external_field(
                    *(*external_path)[index], path_types[index]));
        }
        // Keep metadata hierarchy aligned with the synthetic exact-ID ancestor types.
        for (size_t index = result.size(); index > 1; --index) {
            result[index - 2].children.push_back(result[index - 1]);
        }
        return result;
    };

    const auto* current_schema = find_current_schema(_scan_params);
    if (auto path = build_path(*current_schema); path.has_value()) {
        return path;
    }
    if (!include_historical_schemas) {
        return std::nullopt;
    }

    const schema::external::TSchema* latest_schema = nullptr;
    std::optional<std::vector<ColumnDefinition>> latest_path;
    for (const auto& candidate_schema : _scan_params->history_schema_info) {
        if (&candidate_schema == current_schema) {
            continue;
        }
        auto candidate_path = build_path(candidate_schema);
        if (!candidate_path.has_value()) {
            continue;
        }
        if (latest_schema == nullptr || (candidate_schema.__isset.schema_id &&
                                         (!latest_schema->__isset.schema_id ||
                                          candidate_schema.schema_id > latest_schema->schema_id))) {
            latest_schema = &candidate_schema;
            latest_path = std::move(candidate_path);
        }
    }
    return latest_path;
}

std::optional<std::vector<ColumnDefinition>>
NativeTableReader::_find_table_column_identity_path_by_field_id(
        int32_t field_id, bool include_historical_schemas) const {
    if (_scan_params == nullptr || !_scan_params->__isset.history_schema_info ||
        _scan_params->history_schema_info.empty()) {
        return std::nullopt;
    }
    const auto find_path = [field_id](const schema::external::TSchema& schema)
            -> std::optional<std::vector<ColumnDefinition>> {
        if (!schema.__isset.root_field || !schema.root_field.__isset.fields) {
            return std::nullopt;
        }
        std::vector<ColumnDefinition> roots;
        roots.reserve(schema.root_field.fields.size());
        for (const auto& field_ptr : schema.root_field.fields) {
            const auto* field = get_field_ptr(field_ptr);
            if (field != nullptr) {
                roots.push_back(build_schema_identity_from_external_field(*field));
            }
        }
        std::vector<ColumnDefinition> path;
        if (find_column_identity_path_by_id(roots, field_id, &path)) {
            return path;
        }
        return std::nullopt;
    };

    const auto* current_schema = find_current_schema(_scan_params);
    if (auto path = find_path(*current_schema); path.has_value()) {
        return path;
    }
    if (!include_historical_schemas) {
        return std::nullopt;
    }

    const schema::external::TSchema* latest_schema = nullptr;
    std::optional<std::vector<ColumnDefinition>> latest_path;
    for (const auto& candidate_schema : _scan_params->history_schema_info) {
        if (&candidate_schema == current_schema) {
            continue;
        }
        auto candidate_path = find_path(candidate_schema);
        if (!candidate_path.has_value()) {
            continue;
        }
        if (latest_schema == nullptr || (candidate_schema.__isset.schema_id &&
                                         (!latest_schema->__isset.schema_id ||
                                          candidate_schema.schema_id > latest_schema->schema_id))) {
            latest_schema = &candidate_schema;
            latest_path = std::move(candidate_path);
        }
    }
    return latest_path;
}

// Counter order and names are shared with existing query profiles; keep registration together.
// NOLINTNEXTLINE(readability-function-size)
void TableReaderRuntime::_init_profile_counters() {
    if (_scanner_profile != nullptr) {
        const auto hierarchy = file_scan_profile::ensure_hierarchy(_scanner_profile);
        static const char* table_profile = file_scan_profile::TABLE_READER;
        static const char* file_reader_profile = file_scan_profile::FILE_READER;
        _profile.total_timer = hierarchy.table_reader;
        _profile.file_reader_total_timer = hierarchy.file_reader;
        _profile.init_timer =
                ADD_CHILD_TIMER_WITH_LEVEL(_scanner_profile, "InitTime", table_profile, 1);
        _profile.num_delete_files = ADD_CHILD_COUNTER_WITH_LEVEL(_scanner_profile, "NumDeleteFiles",
                                                                 TUnit::UNIT, table_profile, 1);
        _profile.num_delete_rows = ADD_CHILD_COUNTER_WITH_LEVEL(_scanner_profile, "NumDeleteRows",
                                                                TUnit::UNIT, table_profile, 1);
        _profile.parse_delete_file_time = ADD_CHILD_TIMER_WITH_LEVEL(
                _scanner_profile, "ParseDeleteFileTime", table_profile, 1);
        _profile.equality_delete_index_cache_hit_count =
                ADD_CHILD_COUNTER_WITH_LEVEL(_scanner_profile, "EqualityDeleteIndexCacheHitCount",
                                             TUnit::UNIT, table_profile, 1);
        _profile.equality_delete_index_cache_miss_count =
                ADD_CHILD_COUNTER_WITH_LEVEL(_scanner_profile, "EqualityDeleteIndexCacheMissCount",
                                             TUnit::UNIT, table_profile, 1);
        _profile.equality_delete_hash_index_memory = ADD_CHILD_COUNTER_WITH_LEVEL(
                _scanner_profile, "EqualityDeleteHashIndexMemory", TUnit::BYTES, table_profile, 1);
        _profile.decoded_dv_cache_hit_count =
                ADD_CHILD_COUNTER_WITH_LEVEL(_scanner_profile, "DeletionVectorDecodedCacheHitCount",
                                             TUnit::UNIT, table_profile, 1);
        _profile.decoded_dv_cache_miss_count = ADD_CHILD_COUNTER_WITH_LEVEL(
                _scanner_profile, "DeletionVectorDecodedCacheMissCount", TUnit::UNIT, table_profile,
                1);
        _profile.dv_file_cache_hit_count = ADD_CHILD_COUNTER_WITH_LEVEL(
                _scanner_profile, "DeletionVectorFileCacheHitCount", TUnit::UNIT, table_profile, 1);
        _profile.dv_file_cache_miss_count =
                ADD_CHILD_COUNTER_WITH_LEVEL(_scanner_profile, "DeletionVectorFileCacheMissCount",
                                             TUnit::UNIT, table_profile, 1);
        _profile.dv_file_cache_peer_read_count = ADD_CHILD_COUNTER_WITH_LEVEL(
                _scanner_profile, "DeletionVectorFileCachePeerReadCount", TUnit::UNIT,
                table_profile, 1);
        _profile.exec_timer =
                ADD_CHILD_TIMER_WITH_LEVEL(_scanner_profile, "GetBlockTime", table_profile, 1);
        _profile.prepare_split_timer =
                ADD_CHILD_TIMER_WITH_LEVEL(_scanner_profile, "PrepareSplitTime", table_profile, 1);
        _profile.finalize_timer =
                ADD_CHILD_TIMER_WITH_LEVEL(_scanner_profile, "FinalizeBlockTime", table_profile, 1);
        _profile.create_reader_timer =
                ADD_CHILD_TIMER_WITH_LEVEL(_scanner_profile, "CreateReaderTime", table_profile, 1);
        _profile.pushdown_agg_timer =
                ADD_CHILD_TIMER_WITH_LEVEL(_scanner_profile, "PushDownAggTime", table_profile, 1);
        _profile.open_reader_timer =
                ADD_CHILD_TIMER_WITH_LEVEL(_scanner_profile, "OpenReaderTime", table_profile, 1);
        _profile.refresh_conjuncts_timer = ADD_CHILD_TIMER_WITH_LEVEL(
                _scanner_profile, "RefreshConjunctsTime", table_profile, 1);
        _profile.runtime_filter_partition_prune_timer = ADD_CHILD_TIMER_WITH_LEVEL(
                _scanner_profile, "FileScannerRuntimeFilterPartitionPruningTime", table_profile, 1);
        _profile.runtime_filter_partition_pruned_range_counter = ADD_CHILD_COUNTER_WITH_LEVEL(
                _scanner_profile, "RuntimeFilterPartitionPrunedRangeNum", TUnit::UNIT,
                table_profile, 1);
        _profile.close_timer =
                ADD_CHILD_TIMER_WITH_LEVEL(_scanner_profile, "CloseTime", table_profile, 1);
        // Lifecycle timer names remain globally unique because RuntimeProfile's visual hierarchy
        // does not namespace counters that share the same display parent.
        _profile.file_reader_init_timer = ADD_CHILD_TIMER_WITH_LEVEL(
                _scanner_profile, "FileReaderInitTime", file_reader_profile, 1);
        _profile.file_reader_schema_timer = ADD_CHILD_TIMER_WITH_LEVEL(
                _scanner_profile, "FileReaderGetSchemaTime", file_reader_profile, 1);
        _profile.file_reader_mapper_timer = ADD_CHILD_TIMER_WITH_LEVEL(
                _scanner_profile, "FileReaderCreateColumnMapperTime", file_reader_profile, 1);
        _profile.file_reader_open_timer = ADD_CHILD_TIMER_WITH_LEVEL(
                _scanner_profile, "FileReaderOpenTime", file_reader_profile, 1);
        _profile.file_reader_refresh_timer = ADD_CHILD_TIMER_WITH_LEVEL(
                _scanner_profile, "FileReaderRefreshScanRequestTime", file_reader_profile, 1);
        _profile.file_reader_get_block_timer = ADD_CHILD_TIMER_WITH_LEVEL(
                _scanner_profile, "FileReaderGetBlockTime", file_reader_profile, 1);
        _profile.file_reader_aggregate_timer = ADD_CHILD_TIMER_WITH_LEVEL(
                _scanner_profile, "FileReaderAggregatePushDownTime", file_reader_profile, 1);
        _profile.file_reader_close_timer = ADD_CHILD_TIMER_WITH_LEVEL(
                _scanner_profile, "FileReaderCloseTime", file_reader_profile, 1);
    }
}

Status TableReaderRuntime::init(TableReadOptions&& options) {
    _scanner_profile = options.scanner_profile;
    _file_reader_services = std::move(options.file_reader_services);
    _init_profile_counters();
    // Establish lifecycle timers before consuming options or constructing filesystem properties;
    // placing these scopes at the tail records only scope teardown and hides expensive init work.
    SCOPED_TIMER(_profile.total_timer);
    SCOPED_TIMER(_profile.init_timer);
    _scan_params = options.scan_params;
    _format = options.format;
    _io_ctx = options.io_ctx;
    _runtime_state = options.runtime_state;
    _file_slot_descs = options.file_slot_descs;
    _push_down_agg_type = options.push_down_agg_type;
    _push_down_count_columns = options.push_down_count_columns;
    _initial_condition_cache_digest = options.condition_cache_digest;
    _condition_cache_digest = _initial_condition_cache_digest;
    _projected_columns = options.projected_columns;
    if (supports_iceberg_scan_semantics_v1(_scan_params)) {
        for (auto& projected_column : _projected_columns) {
            const auto* schema_field = find_external_root_field(_scan_params, projected_column);
            if (schema_field != nullptr) {
                attach_full_schema_identity(
                        &projected_column,
                        build_schema_identity_from_external_field(*schema_field));
            }
        }
    }
    _conjuncts = options.conjuncts;
    _predicate_snapshot = options.predicate_snapshot != nullptr
                                  ? options.predicate_snapshot
                                  : std::make_shared<PredicateSnapshot>(_conjuncts);
    return Status::OK();
}

Status NativeTableReader::init(TableReadOptions&& options) {
    // Ordinary scans may also carry an empty argument list. Require explicit COUNT intent
    // and keep metadata eligibility governed solely by the aggregate opcode.
    _count_star_projection = (options.push_down_agg_type == TPushAggOp::COUNT ||
                              options.count_star_projection_only) &&
                             options.push_down_count_columns.has_value() &&
                             options.push_down_count_columns->empty();
    RETURN_IF_ERROR(TableReaderRuntime::init(std::move(options)));
    SCOPED_TIMER(_profile.total_timer);
    SCOPED_TIMER(_profile.init_timer);
    _system_properties = create_system_properties(_scan_params);
    _decode_options.mapping_timestamp_tz = _scan_params != nullptr &&
                                           _scan_params->__isset.enable_mapping_timestamp_tz &&
                                           _scan_params->enable_mapping_timestamp_tz;
    _decode_options.int96_timezone = _get_int96_timezone_override(_scan_params);
    _mapper_options.mode = TableColumnMappingMode::BY_NAME;
    return Status::OK();
}

Status NativeTableReader::_build_table_filters_from_conjuncts() {
    _table_filters.clear();
    _constant_pruning_safe_filter_count = 0;
    bool in_safe_prefix = true;
    for (const auto& conjunct : _conjuncts) {
        DORIS_CHECK(conjunct != nullptr);
        DORIS_CHECK(conjunct->root() != nullptr);
        // `_table_filters` omits expressions without slot references, but such an expression still
        // occupies a position in the row-level conjunct order. Record how many localized filters
        // precede the first unsafe original conjunct so constant pruning cannot jump over a
        // slotless non-deterministic/error-preserving barrier. Unsafe predicates remain solely on
        // Scanner's original row-level path because localizing a clone would execute their state
        // twice with independent state.
        if (in_safe_prefix && !_is_safe_to_pre_execute(conjunct)) {
            in_safe_prefix = false;
        }
        const size_t first_new_filter = _table_filters.size();
        RETURN_IF_ERROR(
                build_table_filters_from_conjunct(conjunct, _runtime_state, &_table_filters));
        for (size_t filter_idx = first_new_filter; filter_idx < _table_filters.size();
             ++filter_idx) {
            // Preserve the original conjunct-order fence even when the unsafe expression itself
            // had no slot and therefore produced no TableFilter entry.
            _table_filters[filter_idx].metadata_pruning_safe = in_safe_prefix;
        }
        if (in_safe_prefix) {
            _constant_pruning_safe_filter_count = _table_filters.size();
        }
    }
    return Status::OK();
}

namespace {

const LocalColumnIndex* scan_projection_at_position(const FileScanRequest& request,
                                                    LocalColumnId column_id,
                                                    bool deferred_non_predicate) {
    const auto find_by_id = [column_id](const std::vector<LocalColumnIndex>& projections) {
        return std::ranges::find_if(projections, [column_id](const LocalColumnIndex& projection) {
            return projection.column_id() == column_id;
        });
    };
    if (deferred_non_predicate) {
        const auto it = find_by_id(request.non_predicate_columns);
        return it == request.non_predicate_columns.end() ? nullptr : &*it;
    }

    auto it = find_by_id(request.predicate_columns);
    if (it != request.predicate_columns.end()) {
        return &*it;
    }
    it = find_by_id(request.non_predicate_columns);
    return it == request.non_predicate_columns.end() ? nullptr : &*it;
}

bool same_physical_scan_layout(const FileScanRequest& lhs, const FileScanRequest& rhs) {
    if (lhs.local_positions != rhs.local_positions ||
        lhs.non_predicate_positions != rhs.non_predicate_positions) {
        return false;
    }
    const auto same_projection = [&](LocalColumnId column_id, bool deferred_non_predicate) {
        const auto* lhs_projection =
                scan_projection_at_position(lhs, column_id, deferred_non_predicate);
        const auto* rhs_projection =
                scan_projection_at_position(rhs, column_id, deferred_non_predicate);
        return lhs_projection != nullptr && rhs_projection != nullptr &&
               same_local_column_index(*lhs_projection, *rhs_projection);
    };
    for (const auto& [column_id, _] : lhs.local_positions) {
        // A late filter may reclassify a root as a predicate without moving its physical slot.
        // Category membership is therefore not part of the immutable reader layout.
        if (!same_projection(column_id, false)) {
            return false;
        }
    }
    // Deferred complex roots have a second physical slot whose output projection must remain
    // stable independently from the eager predicate projection above.
    return std::ranges::all_of(lhs.non_predicate_positions, [&](const auto& position) {
        return same_projection(position.first, true);
    });
}

} // namespace

Status TableReaderRuntime::refresh_conjuncts(
        VExprContextSPtrs conjuncts, std::optional<uint64_t> condition_cache_digest,
        bool all_runtime_filters_applied,
        std::shared_ptr<const PredicateSnapshot> predicate_snapshot) {
    SCOPED_TIMER(_profile.total_timer);
    SCOPED_TIMER(_profile.refresh_conjuncts_timer);
    _conjuncts = std::move(conjuncts);
    _predicate_snapshot = predicate_snapshot != nullptr
                                  ? std::move(predicate_snapshot)
                                  : std::make_shared<PredicateSnapshot>(_conjuncts);
    if (all_runtime_filters_applied) {
        // A refresh can prove the last pending RF has arrived, but a later partial refresh must
        // never make the same split incomplete again.
        _all_runtime_filters_applied_for_split = true;
    }
    if (condition_cache_digest.has_value()) {
        // A runtime filter can arrive after a physical child is prepared but before its reader is
        // created. Keep that child's cache key tied to the same refreshed predicate snapshot.
        _condition_cache_digest = *condition_cache_digest;
        _condition_cache_digest_covers_current_split = true;
    }
    return Status::OK();
}

Status NativeTableReader::refresh_conjuncts(
        VExprContextSPtrs conjuncts, std::optional<uint64_t> condition_cache_digest,
        bool all_runtime_filters_applied,
        std::shared_ptr<const format::PredicateSnapshot> predicate_snapshot) {
    RETURN_IF_ERROR(TableReaderRuntime::refresh_conjuncts(
            std::move(conjuncts), condition_cache_digest, all_runtime_filters_applied,
            std::move(predicate_snapshot)));
    SCOPED_TIMER(_profile.total_timer);
    SCOPED_TIMER(_profile.refresh_conjuncts_timer);
    // Footer results belong to the prior snapshot and must not survive a late filter.
    _metadata_aggregate_result.reset();
    if (_data_reader.reader == nullptr) {
        // The split is prepared but its physical reader has not opened yet. open_reader() will use
        // this newest snapshot directly, so no pending request is needed.
        return Status::OK();
    }
    auto update_filters = _data_reader.reader->runtime_filter_updater();
    if (!update_filters) {
        return Status::OK();
    }

    RETURN_IF_ERROR(_build_table_filters_from_conjuncts());
    // create_scan_request() rebuilds mapping projections in place. Build late predicates with an
    // isolated mapper so the active row group cannot observe an unprepared or incompatible mapper
    // before its physical request reaches the reader's safe activation boundary.
    auto refreshed_mapper = _data_reader.reader->create_column_mapper(_mapper_options);
    DORIS_CHECK(refreshed_mapper != nullptr);
    RETURN_IF_ERROR(refreshed_mapper->create_mapping(_projected_columns, _partition_values,
                                                     _data_reader.file_schema, _partition_charge));
    auto refreshed_request = std::make_shared<FileScanRequest>();
    RETURN_IF_ERROR(refreshed_mapper->create_scan_request(
            _table_filters, _projected_columns, refreshed_request.get(), _runtime_state,
            _file_scan_request == nullptr ? nullptr : &_file_scan_request->local_positions,
            _file_scan_request == nullptr ? nullptr
                                          : &_file_scan_request->non_predicate_positions));
    refreshed_request->output_bindings = _data_reader.output_bindings;
    refreshed_request->row_ids = _row_ids;
    refreshed_request->predicate_snapshot = _predicate_snapshot;
    RETURN_IF_ERROR(customize_file_scan_request(refreshed_request.get()));
    RETURN_IF_ERROR(
            refreshed_mapper->reconcile_scan_request_after_customization(refreshed_request.get()));
    if (_file_scan_request == nullptr ||
        !same_physical_scan_layout(*refreshed_request, *_file_scan_request)) {
        // A reader cannot reinterpret columns already materialized with another block layout.
        // Keep scanner-level filtering as the correctness fallback for hidden slots or nested
        // projections instead of switching an incompatible physical shape mid-file.
        return Status::OK();
    }
    RETURN_IF_ERROR(_open_local_filter_exprs(*refreshed_request));

    if (_condition_cache_ctx != nullptr && !_condition_cache_ctx->is_hit) {
        // Rows before and after a late RF were evaluated by different predicate snapshots. Such a
        // partial MISS bitmap must never be published under either snapshot's cache key.
        if (_condition_cache_split_context) _condition_cache_split_context->invalidate();
        _condition_cache = nullptr;
        _condition_cache_ctx = nullptr;
        _data_reader.reader->set_condition_cache_context(nullptr);
    }
    {
        SCOPED_TIMER(_profile.file_reader_total_timer);
        SCOPED_TIMER(_profile.file_reader_refresh_timer);
        RETURN_IF_ERROR(update_filters(refreshed_request));
    }
    _file_scan_request = std::move(refreshed_request);
    return Status::OK();
}

Status NativeTableReader::_open_local_filter_exprs(const FileScanRequest& file_request) {
    RowDescriptor row_desc;
    for (const auto& conjunct : file_request.conjuncts) {
        RETURN_IF_ERROR(conjunct->prepare(_runtime_state, row_desc));
        RETURN_IF_ERROR(conjunct->open(_runtime_state));
    }
    for (const auto& delete_conjunct : file_request.delete_conjuncts) {
        RETURN_IF_ERROR(delete_conjunct->prepare(_runtime_state, row_desc));
        RETURN_IF_ERROR(delete_conjunct->open(_runtime_state));
    }
    return Status::OK();
}

std::optional<uint64_t> NativeTableReader::_condition_cache_localized_digest(
        const FileScanRequest& file_request) const {
    if (_condition_cache_digest == 0 || _push_down_agg_type == TPushAggOp::type::COUNT ||
        (_current_task == nullptr || _current_task->data_file == nullptr) ||
        _data_reader.reader == nullptr) {
        return std::nullopt;
    }
    // Condition cache is populated by file readers after evaluating file-local row-level
    // conjuncts. Metadata pruning can skip row groups/pages, but it does not produce a per-row
    // survivor bitmap that can safely populate the cache.
    if (file_request.conjuncts.empty()) {
        return std::nullopt;
    }
    // Localization may inject schema-evolution casts absent from the scanner's digest. Honor
    // their uncacheable contract: an unchanged field ID can acquire different timestamp semantics,
    // and reusing an old all-false granule would silently discard matching rows.
    uint64_t localized_digest = 0xcbf29ce484222325ULL;
    for (const auto& conjunct : file_request.conjuncts) {
        localized_digest = conjunct->get_digest(localized_digest);
        if (localized_digest == 0) {
            return std::nullopt;
        }
    }
    // Delete files/deletion vectors are table-format state. They may change independently of the
    // data file path/mtime/size used by the external cache key, so caching their result can become
    // stale. Keep delete filtering enabled, but do not read or write condition cache.
    if (_delete_rows != nullptr || _deletion_vector != nullptr ||
        !file_request.delete_conjuncts.empty()) {
        return std::nullopt;
    }
    // Only scanner-driven splits provide a digest rebuilt from the exact RF snapshot. Keep the
    // conservative behavior for standalone NativeTableReader callers: their initial digest may describe
    // only static predicate P and must not store P AND RF under that key.
    if (!_condition_cache_digest_covers_current_split &&
        contains_runtime_filter(file_request.conjuncts)) {
        return std::nullopt;
    }
    return localized_digest;
}

Status NativeTableReader::_init_reader_condition_cache(const FileScanRequest& file_request) {
    _condition_cache = nullptr;
    _condition_cache_ctx = nullptr;
    const auto localized_digest = _condition_cache_localized_digest(file_request);
    auto* cache = segment_v2::ConditionCache::instance();
    if (!localized_digest.has_value() || cache == nullptr || !cache->enable_prune()) {
        if (_condition_cache_split_context) _condition_cache_split_context->invalidate();
        return Status::OK();
    }
    const auto& file = *_current_task->data_file;
    // Iceberg can keep the scanner predicate P AND Q while a recreated nested child moves P
    // to residual evaluation. A bitmap for local P AND Q must not be reused for local Q alone.
    // Retain the scanner seed as well: it carries session and runtime-filter identity.
    auto cache_digest =
            HashUtil::xxHash64WithSeed(reinterpret_cast<const char*>(&*localized_digest),
                                       sizeof(*localized_digest), _condition_cache_digest);
    if (_format == FileFormat::PARQUET) {
        const auto timezone = _get_int96_timezone_override(_scan_params);
        if (timezone.has_value()) {
            // A cached false granule is valid only under the same INT96 interpretation. The
            // helper normalizes versioned omission to explicit empty; legacy absence keeps
            // the session-based key. Do not mutate the predicate seed reused by later splits.
            constexpr std::string_view contract_tag = "parquet-int96-timezone:";
            cache_digest = HashUtil::xxHash64WithSeed(contract_tag.data(), contract_tag.size(),
                                                      cache_digest);
            cache_digest =
                    HashUtil::xxHash64WithSeed(timezone->data(), timezone->size(), cache_digest);
        }
    }
    const auto cache_start = _condition_cache_source_range.has_value()
                                     ? _condition_cache_source_range->first
                                     : file.range_start_offset;
    const auto cache_size = _condition_cache_source_range.has_value()
                                    ? _condition_cache_source_range->second
                                    : file.range_size;
    const bool fine = _format == FileFormat::PARQUET && file.is_immutable &&
                      !file_request.row_ids &&
                      add_stable_s3_identity(*_system_properties, cache_digest) &&
                      _all_runtime_filters_applied_for_split && supports_fine_filter(file_request);
    _condition_cache_key = segment_v2::ConditionCache::ExternalCacheKey(
            file.path, file.mtime, file.file_size, cache_digest, cache_start, cache_size,
            segment_v2::ConditionCache::ExternalCacheKey::BASE_GRANULE_AWARE_VERSION);
    _condition_cache_initialized = true;

    segment_v2::ConditionCacheHandle handle;
    const bool condition_cache_hit = cache->lookup(_condition_cache_key, &handle);
    if (_condition_cache_split_context &&
        (condition_cache_hit ||
         _condition_cache_split_context->parent_key != _condition_cache_key.encode())) {
        _condition_cache_split_context->invalidate();
    }
    if (condition_cache_hit) {
        _condition_cache = handle.get_filter_result();
        ++_condition_cache_hit_count;
    } else {
        const int64_t total_rows = _data_reader.reader->get_total_rows();
        if (total_rows <= 0) {
            return Status::OK();
        }
        // Add one guard granule for split ranges that start in the middle of a granule. A guard
        // false bit beyond the real range never overlaps real rows, but avoids boundary overflow
        // when a reader marks the last partial granule.
        const size_t num_granules = (total_rows + ConditionCacheContext::GRANULE_SIZE - 1) /
                                    ConditionCacheContext::GRANULE_SIZE;
        _condition_cache = std::make_shared<std::vector<bool>>(num_granules + 1, false);
    }

    if (_condition_cache != nullptr) {
        _condition_cache_ctx = std::make_shared<ConditionCacheContext>();
        _condition_cache_ctx->is_hit = condition_cache_hit;
        _condition_cache_ctx->filter_result = _condition_cache;
        _condition_cache_ctx->num_granules = _condition_cache->size();
        _condition_cache_ctx->allow_fine = fine;
        if (condition_cache_hit) {
            _condition_cache_ctx->base_granule = handle.get_base_granule();
            if (fine) {
                _condition_cache_ctx->fine = handle.get_fine();
            }
        } else if (fine && _condition_cache_split_context) {
            std::lock_guard lock(_condition_cache_split_context->lock);
            _condition_cache_ctx->fine = _condition_cache_split_context->fine;
        }
        _data_reader.reader->set_condition_cache_context(_condition_cache_ctx);
    }
    return Status::OK();
}

// Keep refined-child coordination and EOF publication in one completion protocol.
// NOLINTNEXTLINE(readability-function-cognitive-complexity, readability-function-size)
void NativeTableReader::_finalize_reader_condition_cache() {
    if (_condition_cache_split_context) {
        std::shared_ptr<FineFilter> fine;
        std::vector<std::shared_ptr<ConditionCacheContext>> completed_fragments;
        std::vector<std::shared_ptr<ConditionCacheContext>> discarded_fragments;
        {
            std::scoped_lock lock(_condition_cache_split_context->lock);
            auto& split_context = *_condition_cache_split_context;
            if (!_condition_cache_initialized || !_current_reader_reached_eof) {
                split_context.valid = false;
            }
            if (split_context.valid && _condition_cache_ctx != nullptr &&
                _condition_cache != nullptr) {
                DORIS_CHECK(_condition_cache_ctx->num_granules <= _condition_cache->size());
                // Keep completed coarse fragments in O(1); final publication unions them once.
                split_context.fragments.push_back(std::move(_condition_cache_ctx));
            }
            DORIS_CHECK(split_context.remaining_children > 0);
            --split_context.remaining_children;
            if (!split_context.valid || split_context.remaining_children == 0) {
                fine = std::move(split_context.fine);
            }
            if (!split_context.valid) {
                discarded_fragments = std::move(split_context.fragments);
            } else if (split_context.remaining_children == 0 && !split_context.fragments.empty()) {
                completed_fragments = std::move(split_context.fragments);
            }
        }
        if (!completed_fragments.empty()) {
            // Only the final child owns these immutable fragments now. Allocate the full span
            // once and OR every child bit once, outside the coordinator lock. Adjacent row groups
            // may share a granule, so concatenation alone would lose surviving rows.
            int64_t base_granule = completed_fragments.front()->base_granule;
            int64_t end_granule = base_granule;
            for (const auto& fragment : completed_fragments) {
                base_granule = std::min(base_granule, fragment->base_granule);
                end_granule =
                        std::max(end_granule, fragment->base_granule +
                                                      cast_set<int64_t>(fragment->num_granules));
            }
            auto published_filter = std::make_shared<std::vector<bool>>(
                    cast_set<size_t>(end_granule - base_granule), false);
            for (const auto& fragment : completed_fragments) {
                const auto offset = cast_set<size_t>(fragment->base_granule - base_granule);
                for (size_t index = 0; index < fragment->num_granules; ++index) {
                    (*published_filter)[offset + index] = (*published_filter)[offset + index] ||
                                                          (*fragment->filter_result)[index];
                }
            }
            // Zero authoritative granules must not create an empty source-level cache entry.
            if (!published_filter->empty()) {
                if (auto* cache = segment_v2::ConditionCache::instance(); cache != nullptr) {
                    cache->insert(_condition_cache_key, std::move(published_filter), base_granule,
                                  std::move(fine));
                }
            }
        }
        _condition_cache = nullptr;
        _condition_cache_ctx = nullptr;
        _condition_cache_split_context.reset();
        _condition_cache_initialized = false;
        return;
    }
    if (_condition_cache_ctx == nullptr || _condition_cache_ctx->is_hit) {
        _condition_cache = nullptr;
        _condition_cache_ctx = nullptr;
        return;
    }
    // LIMIT or scanner cancellation may close a reader before all selected row ranges are visited.
    // Unvisited granules remain false in a MISS bitmap, so inserting a partial bitmap would make a
    // later HIT skip valid rows. Only publish cache entries after the physical reader reaches EOF.
    if (!_current_reader_reached_eof) {
        _condition_cache = nullptr;
        _condition_cache_ctx = nullptr;
        return;
    }
    DORIS_CHECK(_condition_cache_ctx->num_granules <= _condition_cache->size());
    _condition_cache->resize(_condition_cache_ctx->num_granules);
    segment_v2::ConditionCache::instance()->insert(
            _condition_cache_key, std::move(_condition_cache), _condition_cache_ctx->base_granule);
    _condition_cache = nullptr;
    _condition_cache_ctx = nullptr;
}

Status NativeTableReader::create_next_reader(bool* eos) {
    SCOPED_TIMER(_profile.create_reader_timer);
    DCHECK(_data_reader.reader == nullptr);
    if (_current_task == nullptr) {
        *eos = true;
        return Status::OK();
    }

    RETURN_IF_ERROR(create_file_reader(&_data_reader.reader));
    DORIS_CHECK(_data_reader.reader != nullptr);
    if (_batch_size > 0) {
        _data_reader.reader->set_batch_size(_batch_size);
    }
    Status st;
    {
        SCOPED_TIMER(_profile.file_reader_total_timer);
        SCOPED_TIMER(_profile.file_reader_init_timer);
        st = _data_reader.reader->init(_runtime_state);
    }
    if (!st.ok()) {
        if (_io_ctx != nullptr && _io_ctx->should_stop && st.is<ErrorCode::END_OF_FILE>()) {
            *eos = true;
            _data_reader.reader.reset();
            return Status::OK();
        }
        return st;
    }
    st = open_reader();
    if (!st.ok()) {
        if (_io_ctx != nullptr && _io_ctx->should_stop && st.is<ErrorCode::END_OF_FILE>()) {
            *eos = true;
            _data_reader.reader.reset();
            return Status::OK();
        }
        return st;
    }
    if (_data_reader.reader == nullptr) {
        *eos = _current_task == nullptr;
        return Status::OK();
    }
    *eos = false;
    return Status::OK();
}

Status NativeTableReader::create_file_reader(std::unique_ptr<FileReader>* reader) {
    DORIS_CHECK(_current_task != nullptr);
    DORIS_CHECK(_current_task->data_file != nullptr);
    auto decode = _decode_options;
    decode.global_rowid_context = _global_rowid_context;
    return FileReaderFactory::create(
            _format,
            {.properties = _system_properties,
             .file = *_current_task->data_file,
             .encryption = take_file_encryption(),
             .context = _current_task->file_context,
             .split_begin = _current_task->format_split_id,
             .split_end = _current_task->format_split_id_end},
            _file_semantics,
            {.io_ctx = _io_ctx,
             .profile = _scanner_profile,
             .parquet_profile_cache = _file_reader_services == nullptr
                                              ? nullptr
                                              : _file_reader_services->parquet_profile_cache,
             .encrypted_file_cache = _encrypted_file_cache,
             .footer_tracker = _range_charge ? _range_charge->tracker() : nullptr},
            decode,
            {.params = _scan_params,
             .slots = _file_slot_descs,
             .range = &_current_file_range_desc,
             .compression = _current_range_compress_type,
             .load_id = _current_range_load_id},
            reader);
}

std::unique_ptr<io::FileDescription> create_file_description(const TFileRangeDesc& range) {
    auto file_description = std::make_unique<io::FileDescription>();
    file_description->path = range.path;
    file_description->file_size = range.__isset.file_size ? range.file_size : -1;
    file_description->mtime = range.__isset.modification_time ? range.modification_time : 0;
    file_description->range_start_offset = range.__isset.start_offset ? range.start_offset : 0;
    file_description->range_size = range.__isset.size ? range.size : -1;
    if (range.__isset.fs_name) {
        file_description->fs_name = range.fs_name;
    }
    if (range.__isset.file_cache_admission) {
        file_description->file_cache_admission = range.file_cache_admission;
    }
    return file_description;
}

Status TableReaderRuntime::prepare_split(const SplitReadOptions& options) {
    SCOPED_TIMER(_profile.total_timer);
    SCOPED_TIMER(_profile.prepare_split_timer);
    _all_runtime_filters_applied_for_split = options.all_runtime_filters_applied;
    _condition_cache_digest_covers_current_split = options.condition_cache_digest.has_value();
    if (options.condition_cache_digest.has_value()) {
        // The split snapshot may include RFs that arrived after NativeTableReader::init(). Use the digest
        // computed from that exact snapshot. Example: an initial P digest must not be used to store
        // the bitmap for P AND late RF{7, 9}; the scanner supplies digest(P AND RF{7, 9}) here.
        _condition_cache_digest = *options.condition_cache_digest;
    } else {
        // An explicit scanner digest is split-scoped. Restore the init-time digest when a later
        // standalone split omits it instead of leaking the previous split's RF payload into its key.
        _condition_cache_digest = _initial_condition_cache_digest;
    }
    if (options.conjuncts.has_value()) {
        _conjuncts = *options.conjuncts;
        _predicate_snapshot = options.predicate_snapshot != nullptr
                                      ? options.predicate_snapshot
                                      : std::make_shared<PredicateSnapshot>(_conjuncts);
    }
    // Update to current split format to handle ORC/PARQUET files in one table.
    _format = options.current_split_format;
    release_partition_values();
    RETURN_IF_ERROR(SplitPayloadCharge::duplicate(options.partition_charge, &_partition_charge));
    _partition_values = options.partition_values;
    _global_rowid_context.reset();
    _row_ids = options.row_ids;
    _remaining_table_level_count = -1;
    _current_split_uses_aggregate_pushdown = false;
    bool pruned = false;
    RETURN_IF_ERROR(
            _evaluate_partition_prune_conjuncts(options.partition_prune_conjuncts, &pruned));
    if (pruned) {
        release_partition_values();
        COUNTER_UPDATE(_profile.runtime_filter_partition_pruned_range_counter, 1);
        return Status::SplitPruned();
    }
    _global_rowid_context = options.global_rowid_context;
    if (options.init_global_rowid_context) {
        RETURN_IF_ERROR(options.init_global_rowid_context(&_global_rowid_context));
    }
    // A table-level row count is only equivalent to scanning the split when no row predicate is
    // active and no predicate can arrive later. The metadata path can return several batches for
    // one split; after its first synthetic batch there is no way to recover the real rows if a
    // runtime filter arrives before the next scheduler turn.
    // Table-level metadata only contains the number of rows; it cannot evaluate an expression or
    // the NULL state of a COUNT argument. Require the new FE's explicit empty argument list, which
    // means COUNT(*)/COUNT(1). A non-empty list means COUNT(col), while nullopt comes from an old FE
    // whose COUNT semantics are unknown during a BE-first rolling upgrade.
    if (!_row_ids.has_value() && _push_down_agg_type == TPushAggOp::type::COUNT &&
        _push_down_count_columns.has_value() && _push_down_count_columns->empty() &&
        options.all_runtime_filters_applied && _conjuncts.empty() &&
        options.current_range.__isset.table_format_params &&
        options.current_range.table_format_params.__isset.table_level_row_count) {
        DORIS_CHECK(options.current_range.table_format_params.table_level_row_count >= -1);
        _remaining_table_level_count =
                options.current_range.table_format_params.table_level_row_count;
        _current_split_uses_aggregate_pushdown = _is_table_level_count_active();
    }
    return Status::OK();
}

TFileEncryptionInfo NativeTableReader::take_range_encryption(TFileEncryptionInfo& info) {
    if (_range_charge) {
        _opening_key_charge = _range_charge->detach_keys(info);
    }
    return std::move(info);
}

void NativeTableReader::release_remote_range() {
    release_partition_values();
    _opening_key_charge.reset();
    if (_range_charge) {
        // Destroy nested string buffers before releasing their query charge.
        static_cast<void>(std::exchange(_current_file_range_desc, {}));
        _range_charge.reset();
    }
}

Status NativeTableReader::prepare_split(const SplitReadOptions& options) {
    {
        SCOPED_TIMER(_profile.total_timer);
        SCOPED_TIMER(_profile.prepare_split_timer);
        if (_data_reader.reader != nullptr) {
            RETURN_IF_ERROR(close_current_reader());
        }
        _current_task.reset();
        _current_file_encryption.reset();
        _encrypted_file_cache = options.cache;
        _condition_cache_source_range = options.condition_cache_source_range;
        _condition_cache_split_context = options.condition_cache_split_context;
        _condition_cache_initialized = false;
        release_remote_range();
        _current_range_compress_type = options.current_range.__isset.compress_type
                                               ? options.current_range.compress_type
                                               : TFileCompressType::UNKNOWN;
        _current_range_load_id = options.current_range.__isset.load_id
                                         ? std::make_optional(options.current_range.load_id)
                                         : std::nullopt;
        _delete_rows = nullptr;
        _deletion_vector = nullptr;
        _aggregate_pushdown_tried = false;
        _metadata_aggregate_result.reset();
        _remaining_file_level_count = -1;
        _current_reader_reached_eof = false;
    }
    RETURN_IF_ERROR(TableReaderRuntime::prepare_split(options));
    SCOPED_TIMER(_profile.total_timer);
    SCOPED_TIMER(_profile.prepare_split_timer);
    // A pruned split skips reader cleanup before the scanner admits its next RPC batch.
    RETURN_IF_ERROR(SplitPayloadCharge::duplicate(options.payload_charge, &_range_charge));
    _current_file_range_desc = options.current_range;
    _current_file_encryption = options.file_encryption;
    auto system_type = TFileType::FILE_LOCAL;
    if (_scan_params != nullptr && _scan_params->__isset.file_type) {
        system_type = _scan_params->file_type;
    }
    if (options.current_range.__isset.file_type) {
        system_type = options.current_range.file_type;
    }
    auto physical_file = create_file_description(options.current_range);
    // A default ViewFS URI such as viewfs:/warehouse/data.avro needs viewfs:/// for libhdfs.
    // Keep the raw range as table metadata identity; normalize only transport/cache resources.
    FileFactory::resolve_file_location(physical_file->path, system_type, physical_file->fs_name);
    if (_system_properties->system_type != system_type) {
        // A table may mix storage backends. Keep properties held by earlier readers immutable,
        // and derive legacy fallback from the scan rather than the preceding split's transport.
        auto split_properties = std::make_shared<io::FileSystemProperties>(*_system_properties);
        split_properties->system_type = system_type;
        _system_properties = std::move(split_properties);
    }
    _current_task = std::make_unique<ScanTask>();
    _current_task->data_file = std::move(physical_file);
    _current_task->file_context = options.file_context;
    _current_task->format_split_id = options.format_split_id;
    _current_task->format_split_id_end = options.format_split_id_end;
    if (_is_table_level_count_active()) {
        return Status::OK();
    }
    return _parse_delete_predicates(options);
}

// Keep planning-reader ownership and every error cleanup in one refinement transaction.
// NOLINTNEXTLINE(readability-function-size)
Result<ScanSplitPlan> NativeTableReader::build_physical_splits(const FileScanSplit& source_split) {
    SCOPED_TIMER(_profile.total_timer);
    if (!FileReaderFactory::supports_physical_splits(_format) ||
        _current_split_uses_aggregate_pushdown || _current_task == nullptr) {
        return std::nullopt;
    }
    SCOPED_TIMER(_profile.create_reader_timer);

    std::unique_ptr<FileReader> reader;
    RETURN_IF_ERROR_RESULT(create_file_reader(&reader));
    DORIS_CHECK(reader != nullptr);
    auto close_planning_reader = [&]() {
        SCOPED_TIMER(_profile.file_reader_total_timer);
        SCOPED_TIMER(_profile.file_reader_close_timer);
        return reader->close();
    };
    Status init_status;
    {
        SCOPED_TIMER(_profile.file_reader_total_timer);
        SCOPED_TIMER(_profile.file_reader_init_timer);
        init_status = reader->init(_runtime_state);
    }
    if (!init_status.ok()) {
        // A failed init may still own partially opened resources. Close it through the same
        // lifecycle path while preserving the initialization error returned to the scanner.
        static_cast<void>(close_planning_reader());
        return ResultError(init_status);
    }

    _data_reader.reader = std::move(reader);
    if (_batch_size > 0) {
        _data_reader.reader->set_batch_size(_batch_size);
    }
    const auto open_status = open_reader();
    if (!open_status.ok()) {
        if (_data_reader.reader != nullptr) {
            static_cast<void>(close_current_reader());
        }
        return ResultError(open_status);
    }
    if (_data_reader.reader == nullptr) {
        // Constant pruning can close the eagerly opened planning reader. Publish an empty refined
        // source so scanners do not recreate and reopen the same already-rejected file.
        return std::vector<FileScanSplit> {};
    }

    if (_supports_aggregate_pushdown(_push_down_agg_type)) {
        FileAggregateRequest aggregate_request;
        const auto request_status =
                _build_file_aggregate_request(_push_down_agg_type, &aggregate_request);
        if (!request_status.ok()) {
            static_cast<void>(close_current_reader());
            return ResultError(request_status);
        }
        FileAggregateResult aggregate_result;
        Status aggregate_status;
        {
            SCOPED_TIMER(_profile.file_reader_total_timer);
            SCOPED_TIMER(_profile.file_reader_aggregate_timer);
            aggregate_status = _data_reader.reader->get_metadata_aggregate_result(
                    aggregate_request, &aggregate_result);
        }
        if (aggregate_status.ok()) {
            // The planning reader already owns the exact pruned physical-granule set. Retaining it
            // avoids replacing one metadata-only aggregate with N children that repeat the
            // reduction.
            _metadata_aggregate_result = std::move(aggregate_result);
            return std::nullopt;
        }
        if (!aggregate_status.is<ErrorCode::NOT_IMPLEMENTED_ERROR>()) {
            static_cast<void>(close_current_reader());
            return ResultError(aggregate_status);
        }
    }

    auto result = [&] {
        SCOPED_TIMER(_profile.file_reader_total_timer);
        return _data_reader.reader->build_physical_splits();
    }();
    if (!result) {
        static_cast<void>(close_current_reader());
        return ResultError(std::move(result).error());
    }
    auto& plan = result.value();
    if (!plan) {
        return std::nullopt;
    }
    auto& physical_splits = *plan;
    const auto& source_range = source_split.source_identity_range();
    if (source_range.__isset.target_split_size && source_range.target_split_size > 0) {
        physical_splits = coalesce_physical_splits(std::move(physical_splits),
                                                   source_range.target_split_size);
    }
    if (physical_splits.empty()) {
        // A fully pruned source needs no descriptor copy or memory reservation for children.
        RETURN_IF_ERROR_RESULT(close_current_reader());
        return std::vector<FileScanSplit> {};
    }
    if (physical_splits.size() == 1) {
        // Reuse the fully planned reader when refinement is unnecessary. Besides avoiding another
        // footer parse, this preserves the request snapshot whose metadata pruning selected the
        // single surviving physical granule.
        return std::nullopt;
    }
    // FileReader descriptors deliberately carry no scanner/table policy. Attach the FE source
    // identity and shared child coordination here so format readers cannot accidentally own range
    // progress, table metadata semantics, or Condition Cache publication.
    std::shared_ptr<SplitPayloadCharge> shared_charge;
    RETURN_IF_ERROR_RESULT(
            SplitPayloadCharge::duplicate(source_split.payload_charge, &shared_charge));
    const auto shared_source_range = std::make_shared<TFileRangeDesc>(source_split.range);
    std::shared_ptr<ConditionCacheSplitContext> condition_cache_split_context;
    if (physical_splits.size() > 1) {
        condition_cache_split_context = std::make_shared<ConditionCacheSplitContext>(
                physical_splits.size(),
                _condition_cache_initialized ? _condition_cache_key.encode() : std::string {});
        if (_condition_cache_ctx && !_condition_cache_ctx->is_hit &&
            _condition_cache_ctx->allow_fine && _runtime_state->get_query_ctx()) {
            if (auto* cache = segment_v2::ConditionCache::instance(); cache != nullptr) {
                condition_cache_split_context->fine = cache->try_build_fine(
                        _condition_cache_ctx->base_granule, _condition_cache_ctx->num_granules,
                        _runtime_state->query_mem_tracker(),
                        condition_cache_split_context->parent_key.size());
            }
        }
    }
    std::vector<FileScanSplit> splits;
    splits.reserve(physical_splits.size());
    for (auto& physical_split : physical_splits) {
        FileScanSplit child;
        child.source_range = shared_source_range;
        child.payload_charge = shared_charge;
        child.start_offset = physical_split.start_offset;
        child.size = physical_split.size;
        // A source-level count is not valid for one generated physical child. Child readers can
        // still derive an exact count from shared format metadata when pushdown is eligible.
        child.clear_table_level_row_count = true;
        child.file_context = std::move(physical_split.file_context);
        child.condition_cache_split_context = condition_cache_split_context;
        child.format_split_id = physical_split.format_split_id;
        child.format_split_id_end = physical_split.format_split_id_end;
        splits.push_back(std::move(child));
    }
    RETURN_IF_ERROR_RESULT(close_current_reader());
    return splits;
}

Status TableReaderRuntime::_evaluate_partition_prune_conjuncts(const VExprContextSPtrs& conjuncts,
                                                               bool* can_filter_all) {
    DORIS_CHECK(can_filter_all != nullptr);
    SCOPED_TIMER(_profile.runtime_filter_partition_prune_timer);
    *can_filter_all = false;
    if (conjuncts.empty() || _partition_values.empty()) {
        return Status::OK();
    }

    VExprContextSPtrs partition_conjuncts;
    for (const auto& conjunct : conjuncts) {
        DORIS_CHECK(conjunct != nullptr);
        DORIS_CHECK(conjunct->root() != nullptr);
        // Keep only the safe prefix of the original conjunct order. If an unsafe conjunct is
        // skipped, a later predicate could prune the split before the unsafe one reaches its
        // normal row-level evaluation point.
        if (!_is_safe_to_pre_execute(conjunct)) {
            break;
        }
        std::set<GlobalIndex> global_indices;
        collect_global_indices(conjunct->root(), &global_indices);
        if (global_indices.empty()) {
            continue;
        }
        const bool partition_only = std::ranges::all_of(global_indices, [&](GlobalIndex index) {
            if (index.value() >= _projected_columns.size()) {
                return false;
            }
            const auto& column = _projected_columns[index.value()];
            return column.is_partition_key &&
                   find_partition_value(column, _partition_values) != nullptr;
        });
        if (partition_only) {
            partition_conjuncts.push_back(conjunct);
        }
    }
    if (partition_conjuncts.empty()) {
        return Status::OK();
    }

    Block block;
    RETURN_IF_ERROR(_build_partition_prune_block(&block));
    RowDescriptor row_desc;
    for (const auto& conjunct : partition_conjuncts) {
        RETURN_IF_ERROR(conjunct->prepare(_runtime_state, row_desc));
        RETURN_IF_ERROR(conjunct->open(_runtime_state));
    }
    IColumn::Filter result_filter(block.rows(), 1);
    return VExprContext::execute_conjuncts(partition_conjuncts, nullptr, &block, &result_filter,
                                           can_filter_all);
}

bool TableReaderRuntime::_is_safe_to_pre_execute(const VExprContextSPtr& conjunct) {
    DORIS_CHECK(conjunct != nullptr);
    DORIS_CHECK(conjunct->root() != nullptr);
    const auto root = conjunct->root();
    const auto impl = root->get_impl();
    const auto predicate = impl != nullptr ? impl : root;
    // Split pruning evaluates a predicate once before any file rows are read. Reordering
    // non-deterministic or error-preserving expressions can change their row-level semantics,
    // even when every referenced slot is a partition column or maps to a constant entry.
    return predicate->is_safe_to_execute_on_selected_rows();
}

Status TableReaderRuntime::_build_partition_prune_block(Block* block) const {
    DORIS_CHECK(block != nullptr);
    DORIS_CHECK(!_projected_columns.empty());
    block->clear();
    for (const auto& column : _projected_columns) {
        DORIS_CHECK(column.type != nullptr);
        ColumnPtr value_column = column.type->create_column_const_with_default_value(1);
        if (column.is_partition_key) {
            const auto* partition_value = find_partition_value(column, _partition_values);
            if (partition_value != nullptr) {
                value_column = column.type->create_column_const(1, *partition_value);
            }
        }
        block->insert({std::move(value_column), column.type, column.name});
        if (column.is_partition_key && _truncates_partition_strings()) {
            _truncate_partition_value_for_pruning(block, block->columns() - 1);
        }
    }
    return Status::OK();
}

// Partition values come from split metadata without a file width. Both pruning stages
// must see the same bounded string as the scanner, without changing the split metadata.
void TableReaderRuntime::_truncate_partition_value_for_pruning(Block* block, size_t idx) const {
    if (_runtime_state == nullptr ||
        !_runtime_state->query_options().truncate_char_or_varchar_columns) {
        return;
    }
    auto& column = block->get_by_position(idx);
    const auto type = remove_nullable(column.type);
    if (type->get_primitive_type() != TYPE_CHAR && type->get_primitive_type() != TYPE_VARCHAR) {
        return;
    }
    const auto len = assert_cast<const DataTypeString&>(*type).len();
    if (len > 0) {
        column.column = column.column->convert_to_full_column_if_const();
        _truncate_char_or_varchar_column(block, idx, len);
    }
}

Status NativeTableReader::_parse_delete_predicates(const SplitReadOptions& options) {
    DeleteFileDesc desc {.fs_name = options.current_range.fs_name};
    bool has_delete_file = false;
    RETURN_IF_ERROR(_parse_deletion_vector_file(options.current_range.table_format_params, &desc,
                                                &has_delete_file));
    if (has_delete_file) {
        Status create_status = Status::OK();

        bool decoded_cache_hit = false;
        const auto load = [&]() -> std::shared_ptr<DeletionVector> {
            auto deletion_vector = std::make_shared<DeletionVector>();

            DeletionVectorReader dv_reader(_runtime_state, _scanner_profile, *_scan_params, desc,
                                           _io_ctx.get(), options.cache);
            create_status = dv_reader.open();
            if (!create_status.ok()) [[unlikely]] {
                return nullptr;
            }

            DBUG_EXECUTE_IF("TableReader.parse_deletion_vector.io_error", {
                create_status = Status::IOError("injected format v2 deletion vector read failure");
                return nullptr;
            });
            DBUG_EXECUTE_IF("TableReader.parse_deletion_vector.should_stop", {
                create_status = Status::EndOfFile("stop read.");
                return nullptr;
            });
            std::vector<char> buffer;
            if (desc.format == DeleteFileDesc::Format::PAIMON) {
                create_status = read_paimon_deletion_vector_buffer(dv_reader, desc, buffer);
            } else {
                buffer.resize(desc.size);
                create_status =
                        dv_reader.read_at(desc.start_offset, {buffer.data(), buffer.size()});
            }
            const auto& file_cache_stats = dv_reader.file_cache_statistics();
            COUNTER_UPDATE(_profile.dv_file_cache_hit_count, file_cache_stats.num_local_io_total);
            COUNTER_UPDATE(_profile.dv_file_cache_miss_count, file_cache_stats.num_remote_io_total);
            COUNTER_UPDATE(_profile.dv_file_cache_peer_read_count,
                           file_cache_stats.num_peer_io_total);
            if (!create_status.ok()) [[unlikely]] {
                return nullptr;
            }

            SCOPED_TIMER(_profile.parse_delete_file_time);
            create_status = parse_deletion_vector(buffer.data(), buffer.size(), desc.format,
                                                  deletion_vector.get());
            if (!create_status.ok()) [[unlikely]] {
                return nullptr;
            }
            COUNTER_UPDATE(_profile.num_delete_rows, deletion_vector->cardinality());
            return deletion_vector;
        };
        // A decoded path/range cache hit cannot authenticate this statement's independent DV key.
        // The disk-backed File Cache remains eligible because it stores only ciphertext.
        if (desc.encryption_info != nullptr) {
            _deletion_vector = load();
        } else {
            DORIS_CHECK(options.cache != nullptr);
            _deletion_vector =
                    options.cache->get<DeletionVector>(desc.key, load, &decoded_cache_hit);
        }
        RETURN_IF_ERROR(create_status);
        COUNTER_UPDATE(decoded_cache_hit ? _profile.decoded_dv_cache_hit_count
                                         : _profile.decoded_dv_cache_miss_count,
                       1);
    }

    return Status::OK();
}

bool TableReaderRuntime::_is_table_level_count_active() const {
    return _remaining_table_level_count >= 0;
}

Status TableReaderRuntime::_materialize_count_rows(size_t rows, Block* block) const {
    DORIS_CHECK(block != nullptr);
    DORIS_CHECK(block->columns() > 0 || rows == 0);
    for (size_t column_idx = 0; column_idx < block->columns(); ++column_idx) {
        auto column = block->get_by_position(column_idx).type->create_column();
        if (auto* nullable = check_and_get_column<ColumnNullable>(*column)) {
            // Metadata COUNT emits synthetic input rows for the unchanged upper aggregate.
            // They must be non-NULL for COUNT(nullable_col), and constructing them explicitly
            // also keeps every nullable null map boolean-valid in debug/ASAN block checks.
            nullable->get_nested_column().insert_many_defaults(rows);
            nullable->get_null_map_data().resize_fill(rows, 0);
        } else {
            column->insert_many_defaults(rows);
        }
        block->replace_by_position(column_idx, std::move(column));
    }
    return Status::OK();
}

Status TableReaderRuntime::_materialize_next_count_batch(int64_t* remaining_rows,
                                                         Block* block) const {
    DORIS_CHECK(remaining_rows != nullptr);
    DORIS_CHECK(*remaining_rows > 0);
    const int64_t batch_size = _runtime_state == nullptr
                                       ? *remaining_rows
                                       : static_cast<int64_t>(_runtime_state->batch_size());
    const auto rows = std::min(*remaining_rows, batch_size);
    RETURN_IF_ERROR(_materialize_count_rows(cast_set<size_t>(rows), block));
    *remaining_rows -= rows;
    return Status::OK();
}

Status TableReaderRuntime::_read_count_batch(int64_t* remaining_rows, Block* block, bool* eos) {
    DORIS_CHECK(block != nullptr);
    DORIS_CHECK(eos != nullptr);
    DORIS_CHECK(_push_down_agg_type == TPushAggOp::type::COUNT);
    DORIS_CHECK(remaining_rows != nullptr);
    DORIS_CHECK(*remaining_rows >= 0);
    if (*remaining_rows == 0) {
        // Metadata-only foreign readers never opened a scanner. Keep terminal zero until
        // prepare_split/close, or a repeated EOF read would enter an unopened physical reader.
        *eos = true;
        return Status::OK();
    }
    RETURN_IF_ERROR(_materialize_next_count_batch(remaining_rows, block));
    *eos = false;
    return Status::OK();
}

Status TableReaderRuntime::_read_table_level_count(Block* block, bool* eos) {
    return _read_count_batch(&_remaining_table_level_count, block, eos);
}

void TableReaderRuntime::_record_scan_rows(size_t rows) {
    if (_io_ctx != nullptr && _io_ctx->file_reader_stats != nullptr) {
        _io_ctx->file_reader_stats->read_rows += rows;
    }
}

void TableReaderRuntime::_truncate_char_or_varchar_column(Block* block, size_t idx, int len) {
    DORIS_CHECK(block != nullptr);
    auto int_type = std::make_shared<DataTypeInt32>();
    const auto num_columns_without_result = cast_set<uint32_t>(block->columns());
    auto& target = block->get_by_position(idx);
    const bool is_nullable = target.type->is_nullable();
    ColumnPtr input_column = target.column;
    ColumnPtr null_map_column;
    if (is_nullable) {
        const auto* nullable_column = assert_cast<const ColumnNullable*>(target.column.get());
        input_column = nullable_column->get_nested_column_ptr();
        null_map_column = nullable_column->get_null_map_column_ptr();
    }
    block->replace_by_position(idx, std::move(input_column));
    block->insert({int_type->create_column_const(block->rows(), to_field<TYPE_INT>(1)), int_type,
                   "const 1"});
    block->insert({int_type->create_column_const(block->rows(), to_field<TYPE_INT>(len)), int_type,
                   "const len"});
    block->insert({nullptr, std::make_shared<DataTypeString>(), "result"});

    ColumnNumbers temp_arguments(3);
    temp_arguments[0] = cast_set<uint32_t>(idx);
    temp_arguments[1] = num_columns_without_result;
    temp_arguments[2] = num_columns_without_result + 1;
    const uint32_t result_column_id = num_columns_without_result + 2;
    SubstringUtil::substring_execute(*block, temp_arguments, result_column_id, block->rows());

    ColumnPtr result_column = block->get_by_position(result_column_id).column;
    if (is_nullable) {
        result_column = ColumnNullable::create(result_column, null_map_column);
    }
    block->replace_by_position(idx, std::move(result_column));
    block->erase_tail(num_columns_without_result);
}

} // namespace doris::format

namespace doris::format {
void TableReaderRuntime::set_batch_size(size_t batch_size) {
    _batch_size = std::max<size_t>(1, batch_size);
}
Status TableReaderRuntime::abort_split() {
    release_partition_values();
    SCOPED_TIMER(_profile.total_timer);
    SCOPED_TIMER(_profile.close_timer);
    _remaining_table_level_count = -1;
    _current_split_uses_aggregate_pushdown = false;
    return Status::OK();
}
Status TableReaderRuntime::close() {
    return TableReaderRuntime::abort_split();
}
Result<ScanSplitPlan> TableReaderRuntime::build_physical_splits(const FileScanSplit&) {
    return std::nullopt;
}
std::string TableReaderRuntime::debug_string() const {
    return "TableReaderRuntime{format=" + file_format_to_string(_format) + "}";
}
} // namespace doris::format

namespace doris::format {
void NativeTableReader::set_batch_size(size_t batch_size) {
    _batch_size = std::max<size_t>(1, batch_size);
    if (_data_reader.reader != nullptr) {
        _data_reader.reader->set_batch_size(_batch_size);
    }
}

bool NativeTableReader::current_split_uses_aggregate_pushdown() const {
    return _current_split_uses_aggregate_pushdown || _metadata_aggregate_result.has_value();
}

Status NativeTableReader::abort_split() {
    // Ignored open failures still spend time closing partially initialized readers. Include
    // that recovery path in the common lifecycle profile so NOT_FOUND cannot become invisible.
    SCOPED_TIMER(_profile.total_timer);
    SCOPED_TIMER(_profile.close_timer);
    if (_data_reader.reader != nullptr) {
        RETURN_IF_ERROR(close_current_reader());
    } else {
        _current_task.reset();
        _current_file_encryption.reset();
    }
    release_remote_range();
    _delete_rows = nullptr;
    _remaining_table_level_count = -1;
    _remaining_file_level_count = -1;
    _current_split_uses_aggregate_pushdown = false;
    return Status::OK();
}

Status NativeTableReader::_prepare_native_batch(Block* block, bool* eos, bool* produced) {
    *produced = true;
    if (*eos) {
        return Status::OK();
    }
    if (_io_ctx != nullptr && _io_ctx->should_stop) {
        *eos = true;
        return Status::OK();
    }
    if (_data_reader.reader != nullptr) {
        *produced = false;
        return Status::OK();
    }
    if (_is_table_level_count_active()) {
        return _read_table_level_count(block, eos);
    }
    if (_is_file_level_count_active()) {
        return _read_file_level_count(block, eos);
    }
    RETURN_IF_ERROR(create_next_reader(eos));
    *produced = _data_reader.reader == nullptr;
    DCHECK(!*produced || *eos);
    return Status::OK();
}

Status NativeTableReader::get_block(Block* block, bool* eos) {
    SCOPED_TIMER(_profile.total_timer);
    SCOPED_TIMER(_profile.exec_timer);
    block->clear_column_data();

    while (true) {
        bool produced = false;
        RETURN_IF_ERROR(_prepare_native_batch(block, eos, &produced));
        if (produced) {
            return Status::OK();
        }
        RETURN_IF_ERROR(_try_aggregate_batch(block, eos, &produced));
        if (produced) {
            return Status::OK();
        }
        bool has_rows = false;
        RETURN_IF_ERROR(_read_native_batch(block, &has_rows));
        if (has_rows) {
            return Status::OK();
        }
    }
}

Status NativeTableReader::_try_aggregate_batch(Block* block, bool* eos, bool* produced) {
    *produced = false;
    if (_aggregate_pushdown_tried) {
        return Status::OK();
    }
    SCOPED_TIMER(_profile.pushdown_agg_timer);
    const auto status = _try_materialize_aggregate_pushdown_rows(block, produced);
    if (!status.ok()) {
        if (_io_ctx != nullptr && _io_ctx->should_stop && status.is<ErrorCode::END_OF_FILE>()) {
            *eos = true;
            *produced = true;
            return Status::OK();
        }
        return status;
    }
    return Status::OK();
}

Status NativeTableReader::_read_native_batch(Block* block, bool* has_rows) {
    *has_rows = false;
    bool current_eof = false;
    _data_reader.block_template.clear_column_data(
            cast_set<int64_t>(_data_reader.file_block_layout.size()));
    size_t current_rows = 0;
    {
        SCOPED_TIMER(_profile.file_reader_total_timer);
        SCOPED_TIMER(_profile.file_reader_get_block_timer);
        RETURN_IF_ERROR(_data_reader.reader->get_block(&_data_reader.block_template, &current_rows,
                                                       &current_eof));
    }
    const bool stopped_during_read = _io_ctx != nullptr && _io_ctx->should_stop;
    if (current_rows == 0) {
        if (current_eof) {
            _current_reader_reached_eof = !stopped_during_read;
            RETURN_IF_ERROR(close_current_reader());
        }
        return Status::OK();
    }
    DCHECK_EQ(_data_reader.block_template.columns(), _data_reader.file_block_layout.size())
            << _data_reader.block_template.dump_structure();
#ifndef NDEBUG
    RETURN_IF_ERROR(_check_file_block_columns("after file reader get_block", current_rows));
#endif
    RETURN_IF_ERROR(materialize_output(block, current_rows));
    if (current_eof) {
        _current_reader_reached_eof = !stopped_during_read;
        RETURN_IF_ERROR(close_current_reader());
    }
    *has_rows = true;
    return Status::OK();
}

Status NativeTableReader::close() {
    SCOPED_TIMER(_profile.total_timer);
    SCOPED_TIMER(_profile.close_timer);
    if (_data_reader.reader) {
        RETURN_IF_ERROR(close_current_reader());
    }
    _current_task.reset();
    _current_file_encryption.reset();
    release_remote_range();
    _remaining_table_level_count = -1;
    _remaining_file_level_count = -1;
    _current_split_uses_aggregate_pushdown = false;
    return Status::OK();
}

int64_t NativeTableReader::condition_cache_hit_count() const {
    return _condition_cache_hit_count;
}

void NativeTableReader::mark_current_data_file_immutable() {
    DORIS_CHECK(_current_task != nullptr);
    DORIS_CHECK(_current_task->data_file != nullptr);
    _current_task->data_file->is_immutable = true;
}

Status NativeTableReader::_parse_deletion_vector_file(const TTableFormatFileDesc& t_desc,
                                                      DeleteFileDesc* desc, bool* has_delete_file) {
    *has_delete_file = false;
    return Status::OK();
}

Status NativeTableReader::plan_file_mapping(TableFileMappingPlan*) {
    return Status::OK();
}
Status NativeTableReader::prepare_output() {
    return Status::OK();
}

Status NativeTableReader::validate_file_mapping(const TableColumnMapper&) const {
    return Status::OK();
}

Status NativeTableReader::_prepare_file_mapping() {
    // 1. Get file schema and create column mapping.
    std::vector<ColumnDefinition> file_schema;
    {
        SCOPED_TIMER(_profile.file_reader_total_timer);
        SCOPED_TIMER(_profile.file_reader_schema_timer);
        RETURN_IF_ERROR(_data_reader.reader->get_schema(&file_schema));
    }
    // For Paimon/Hudi, FE can provide field ids through `history_schema_info`. Annotate the
    // file schema before column mapping when the table format maps columns by field id.
    TableFileMappingPlan plan {.schema = std::move(file_schema), .options = _mapper_options};
    plan.options.mode = TableColumnMappingMode::BY_NAME;
    RETURN_IF_ERROR(plan_file_mapping(&plan));
    if (_file_semantics.uuid == UuidRepresentation::FROM_TABLE) {
        RETURN_IF_ERROR(TableColumnMapper::bind_output_types(
                FileValueRepresentation::UUID, _projected_columns, &plan.schema, plan.options));
    }
    _data_reader.file_schema = std::move(plan.schema);
    _mapper_options = plan.options;

    {
        SCOPED_TIMER(_profile.file_reader_total_timer);
        SCOPED_TIMER(_profile.file_reader_mapper_timer);
        _data_reader.column_mapper = _data_reader.reader->create_column_mapper(_mapper_options);
    }
    DORIS_CHECK(_data_reader.column_mapper != nullptr);
    RETURN_IF_ERROR(_data_reader.column_mapper->create_mapping(
            _projected_columns, _partition_values, _data_reader.file_schema, _partition_charge));
    DORIS_CHECK(_data_reader.column_mapper->mappings().size() == _projected_columns.size());

    // 2. Build table filters based on conjuncts and column predicates.
    RETURN_IF_ERROR(_build_table_filters_from_conjuncts());

    return Status::OK();
}

Status NativeTableReader::_build_file_scan_request(FileScanRequest* file_request) {
    RETURN_IF_ERROR(_data_reader.column_mapper->create_scan_request(
            _table_filters, _projected_columns, file_request, _runtime_state));
    TableColumnMapper::collect_output_bindings(_data_reader.file_schema, file_request);
    _data_reader.output_bindings = file_request->output_bindings;
    file_request->row_ids = _row_ids;
    file_request->predicate_snapshot = _predicate_snapshot;
    _constant_pruning_safe_filter_count =
            std::min(_constant_pruning_safe_filter_count,
                     file_request->constant_pruning_safe_table_filter_count);
    bool constant_filter_pruned_split = false;
    RETURN_IF_ERROR(_evaluate_constant_filters(&constant_filter_pruned_split));
    if (constant_filter_pruned_split) {
        RETURN_IF_ERROR(close_current_reader());
        return Status::OK();
    }
    RETURN_IF_ERROR(customize_file_scan_request(file_request));
    RETURN_IF_ERROR(
            _data_reader.column_mapper->reconcile_scan_request_after_customization(file_request));
    RETURN_IF_ERROR(validate_file_mapping(*_data_reader.column_mapper));
    RETURN_IF_ERROR(_open_local_filter_exprs(*file_request));
    return Status::OK();
}

bool NativeTableReader::contains_empty_struct(const DataTypePtr& type) {
    const auto nested = remove_nullable(type);
    switch (nested->get_primitive_type()) {
    case TYPE_STRUCT: {
        const auto& children = assert_cast<const DataTypeStruct&>(*nested).get_elements();
        return children.empty() || std::ranges::any_of(children, contains_empty_struct);
    }
    case TYPE_ARRAY:
        return contains_empty_struct(assert_cast<const DataTypeArray&>(*nested).get_nested_type());
    case TYPE_MAP: {
        const auto& map = assert_cast<const DataTypeMap&>(*nested);
        return contains_empty_struct(map.get_key_type()) ||
               contains_empty_struct(map.get_value_type());
    }
    default:
        return false;
    }
}

Status NativeTableReader::_prepare_file_block(const FileScanRequest& request) {
    _data_reader.file_block_layout.clear();
    _data_reader.block_template.clear();
    _file_scan_request.reset();
    _data_reader.file_block_layout.resize(request.block_column_count());

    // 4. Build file block layout from file schema and column mapping. The layout describes
    // the block returned by file reader before table-column materialization.
    auto add_file_block_column = [&](const LocalColumnIndex& projection,
                                     LocalIndex block_position) -> Status {
        DORIS_CHECK(block_position.value() < _data_reader.file_block_layout.size());
        const auto file_column_id = projection.column_id();
        const auto* field = _find_column_definition(_data_reader.file_schema, file_column_id);
        DORIS_CHECK(field != nullptr);

        ColumnDefinition projected_field;
        RETURN_IF_ERROR(project_column_definition(*field, projection, &projected_field));
        if (_format == FileFormat::ORC) {
            // Block construction precedes reader open. ColumnStruct requires at least one child,
            // while a pure COUNT(*) slot only needs to carry the surviving row count.
            if (request.is_unused_count_star_placeholder(file_column_id)) {
                projected_field.type = std::make_shared<DataTypeUInt8>();
            } else if (contains_empty_struct(projected_field.type)) {
                return Status::NotSupported("Cannot materialize empty ORC STRUCT in column {}",
                                            field->name);
            }
        }
        _data_reader.file_block_layout[block_position.value()] = {
                .file_column_id = file_column_id,
                .name = projected_field.name,
                .type = projected_field.type,
        };
        DORIS_CHECK(_data_reader.file_block_layout[block_position.value()].type != nullptr);
        return Status::OK();
    };
    for (const auto& projection : request.predicate_columns) {
        RETURN_IF_ERROR(add_file_block_column(projection,
                                              request.local_positions.at(projection.column_id())));
    }
    for (const auto& projection : request.non_predicate_columns) {
        RETURN_IF_ERROR(add_file_block_column(
                projection, request.non_predicate_position(projection.column_id())));
    }

    // 5. Prepare block template from file block layout. The block template stores the block
    // returned by file reader before table-column materialization.
    _data_reader.block_template.reserve(_data_reader.file_block_layout.size());
    for (const auto& column : _data_reader.file_block_layout) {
        _data_reader.block_template.insert(
                {column.type->create_column(), column.type, column.name});
    }
    if (VLOG_DEBUG_IS_ON) {
        VLOG_DEBUG << "NativeTableReader debug: " << debug_string();
    }
    return Status::OK();
}

Status NativeTableReader::open_reader() {
    SCOPED_TIMER(_profile.open_reader_timer);
    // Both planning and direct reads reach here after init has discarded the wire keys,
    // including on a footer cache hit. The authenticated metadata has its own owner.
    _opening_key_charge.reset();
    RETURN_IF_ERROR(_prepare_file_mapping());
    auto file_request = std::make_shared<FileScanRequest>();
    RETURN_IF_ERROR(_build_file_scan_request(file_request.get()));
    if (_data_reader.reader == nullptr) {
        return Status::OK();
    }
    RETURN_IF_ERROR(_prepare_file_block(*file_request));
    RETURN_IF_ERROR(_open_mapping_exprs());
    {
        SCOPED_TIMER(_profile.file_reader_total_timer);
        SCOPED_TIMER(_profile.file_reader_open_timer);
        RETURN_IF_ERROR(_data_reader.reader->open(file_request));
    }
    _file_scan_request = std::move(file_request);
    RETURN_IF_ERROR(_init_reader_condition_cache(*_file_scan_request));
    return prepare_output();
}

Status NativeTableReader::_evaluate_constant_filters(bool* can_filter_all) {
    DORIS_CHECK(can_filter_all != nullptr);
    DORIS_CHECK_LE(_constant_pruning_safe_filter_count, _table_filters.size());
    *can_filter_all = false;
    // The bound was derived from the original `_conjuncts` order, which includes slotless
    // expressions omitted from `_table_filters`. Iterating only this prefix therefore cannot
    // skip an unsafe row-level predicate and pre-execute a later constant predicate.
    for (size_t i = 0; i < _constant_pruning_safe_filter_count; ++i) {
        const auto& table_filter = _table_filters[i];
        if (table_filter.conjunct == nullptr) {
            continue;
        }
        DORIS_CHECK(_is_safe_to_pre_execute(table_filter.conjunct));
        // RuntimeFilterExpr does not implement execute_column_impl(); it is evaluated by the
        // row-level filter path through execute_filter(). Constant split pruning uses
        // VExprContext::execute() on a one-row synthetic block, so runtime filters must not be
        // pre-executed here even when their referenced slot maps to a constant value.
        if (table_filter.conjunct->root()->is_rf_wrapper() ||
            !_table_filter_has_only_constant_entries(table_filter)) {
            continue;
        }
        Block eval_block;
        RETURN_IF_ERROR(_build_constant_filter_block(table_filter, &eval_block));
        RowDescriptor row_desc;
        RETURN_IF_ERROR(table_filter.conjunct->prepare(_runtime_state, row_desc));
        RETURN_IF_ERROR(table_filter.conjunct->open(_runtime_state));
        int result_column_id = -1;
        RETURN_IF_ERROR(table_filter.conjunct->execute(&eval_block, &result_column_id));
        DORIS_CHECK(result_column_id >= 0);
        if (_filter_result_filters_all(eval_block.get_by_position(result_column_id).column)) {
            *can_filter_all = true;
            return Status::OK();
        }
    }
    return Status::OK();
}

bool NativeTableReader::_table_filter_has_only_constant_entries(
        const TableFilter& table_filter) const {
    const auto& filter_entries = _data_reader.column_mapper->filter_entries();
    for (const auto global_index : table_filter.global_indices) {
        const auto entry_it = filter_entries.find(global_index);
        if (entry_it == filter_entries.end() || !entry_it->second.is_constant()) {
            return false;
        }
    }
    return !table_filter.global_indices.empty();
}

Status NativeTableReader::_build_constant_filter_block(const TableFilter& table_filter,
                                                       Block* eval_block) {
    DORIS_CHECK(eval_block != nullptr);
    eval_block->clear();
    const auto& mappings = _data_reader.column_mapper->mappings();
    const auto& filter_entries = _data_reader.column_mapper->filter_entries();
    DORIS_CHECK(mappings.size() == _projected_columns.size());
    for (size_t column_idx = 0; column_idx < mappings.size(); ++column_idx) {
        const auto global_index = GlobalIndex(column_idx);
        const auto& mapping = mappings[column_idx];
        const auto entry_it = filter_entries.find(global_index);
        const bool referenced_by_filter =
                std::ranges::find(table_filter.global_indices, global_index) !=
                table_filter.global_indices.end();
        if (referenced_by_filter && entry_it != filter_entries.end() &&
            entry_it->second.is_constant()) {
            ColumnPtr constant_column;
            RETURN_IF_ERROR(_materialize_constant_filter_column(entry_it->second.constant_index(),
                                                                &constant_column));
            eval_block->insert(
                    {std::move(constant_column), mapping.table_type, mapping.table_column_name});
            if (_projected_columns[column_idx].is_partition_key) {
                _truncate_partition_value_for_pruning(eval_block, column_idx);
            }
        } else {
            eval_block->insert({mapping.table_type->create_column_const_with_default_value(1),
                                mapping.table_type, mapping.table_column_name});
        }
    }
    return Status::OK();
}

Status NativeTableReader::_materialize_constant_filter_column(ConstantIndex constant_index,
                                                              ColumnPtr* column) {
    DORIS_CHECK(column != nullptr);
    const auto& constant_entry = _data_reader.column_mapper->constant_map().get(constant_index);
    DORIS_CHECK(constant_entry.expr != nullptr);
    DORIS_CHECK(constant_entry.type != nullptr);
    RowDescriptor row_desc;
    RETURN_IF_ERROR(constant_entry.expr->prepare(_runtime_state, row_desc));
    RETURN_IF_ERROR(constant_entry.expr->open(_runtime_state));
    Block eval_block;
    eval_block.insert({constant_entry.type->create_column_const_with_default_value(1),
                       constant_entry.type, "__table_reader_constant_filter"});
    int result_column_id = -1;
    RETURN_IF_ERROR(constant_entry.expr->execute(&eval_block, &result_column_id));
    DORIS_CHECK(result_column_id >= 0);
    *column = eval_block.get_by_position(result_column_id).column;
    DORIS_CHECK((*column)->size() == 1);
    return Status::OK();
}

bool NativeTableReader::_filter_result_filters_all(const ColumnPtr& filter_column) {
    DORIS_CHECK(filter_column.get() != nullptr);
    DORIS_CHECK(filter_column->size() == 1);
    return !filter_column->get_bool(0);
}

Status NativeTableReader::customize_file_scan_request(FileScanRequest* file_request) {
    // A protected split can have only an encrypted delete. Parquet and ORC can then count
    // virtual positions without opening data pages. Avro still reads blocks with no fields.
    if (_count_star_projection && _all_runtime_filters_applied_for_split &&
        (_push_down_agg_type == TPushAggOp::COUNT || _format == FileFormat::AVRO)) {
        file_request->mark_count_star_placeholders();
    }
    return _append_delete_predicate(file_request);
}

bool NativeTableReader::_is_file_level_count_active() const {
    return _remaining_file_level_count >= 0;
}

Status NativeTableReader::_read_file_level_count(Block* block, bool* eos) {
    return _read_count_batch(&_remaining_file_level_count, block, eos);
}

void NativeTableReader::_append_file_scan_column(FileScanRequest* request, LocalColumnId column_id,
                                                 std::vector<LocalColumnIndex>* scan_columns) {
    DORIS_CHECK(request != nullptr);
    DORIS_CHECK(scan_columns != nullptr);
    FileScanRequestBuilder builder(request);
    Status status;
    if (scan_columns == &request->predicate_columns) {
        status = builder.add_predicate_column(column_id);
    } else {
        DORIS_CHECK(scan_columns == &request->non_predicate_columns);
        status = builder.add_non_predicate_column(column_id);
    }
    DORIS_CHECK(status.ok()) << status.to_string();
    if (column_id == LocalColumnId(ROW_POSITION_COLUMN_ID) &&
        _find_column_definition(_data_reader.file_schema, column_id) == nullptr) {
        _data_reader.file_schema.push_back(row_position_column_definition());
    }
}

Status NativeTableReader::_append_delete_predicate(FileScanRequest* request) {
    DORIS_CHECK(request != nullptr);
    if ((_delete_rows == nullptr || _delete_rows->empty()) &&
        (_deletion_vector == nullptr || _deletion_vector->isEmpty())) {
        return Status::OK();
    }
    const auto row_position_column_id = LocalColumnId(ROW_POSITION_COLUMN_ID);
    _append_file_scan_column(request, row_position_column_id, &request->predicate_columns);

    const auto block_position = request->local_positions.at(row_position_column_id);
    auto append_predicate = [&](auto& deleted_rows) {
        auto delete_predicate = std::make_shared<DeletePredicate>(deleted_rows);
        delete_predicate->add_child(VSlotRef::create_shared(
                cast_set<int>(block_position.value()), cast_set<int>(block_position.value()), -1,
                std::make_shared<DataTypeInt64>(), ROW_POSITION_COLUMN_NAME));
        request->delete_conjuncts.push_back(
                VExprContext::create_shared(std::move(delete_predicate)));
    };
    if (_delete_rows != nullptr && !_delete_rows->empty()) {
        append_predicate(*_delete_rows);
    }
    if (_deletion_vector != nullptr && !_deletion_vector->isEmpty()) {
        append_predicate(*_deletion_vector);
    }
    return Status::OK();
}

Status NativeTableReader::close_current_reader() {
    _finalize_reader_condition_cache();
    {
        SCOPED_TIMER(_profile.file_reader_total_timer);
        SCOPED_TIMER(_profile.file_reader_close_timer);
        RETURN_IF_ERROR(_data_reader.reader->close());
    }
    _data_reader.reader.reset();
    if (_data_reader.column_mapper != nullptr) {
        _data_reader.column_mapper->clear();
        _data_reader.column_mapper.reset();
    }
    _table_filters.clear();
    _constant_pruning_safe_filter_count = 0;
    _data_reader.file_schema.clear();
    _data_reader.output_bindings.clear();
    _data_reader.file_block_layout.clear();
    _data_reader.block_template.clear();
    _file_scan_request.reset();
    // A retained footer aggregate belongs to this file session, including its execution mode.
    _metadata_aggregate_result.reset();
    _current_task.reset();
    _current_file_encryption.reset();
    release_remote_range();
    _current_reader_reached_eof = false;
    return Status::OK();
}

Status NativeTableReader::materialize_output(Block* block, const size_t rows) {
    SCOPED_TIMER(_profile.finalize_timer);
    DORIS_CHECK(block->columns() == _projected_columns.size());
    DORIS_CHECK(block->columns() == _data_reader.column_mapper->mappings().size());
    size_t idx = 0;
    const auto& mappings = _data_reader.column_mapper->mappings();
    for (const auto& mapping : mappings) {
        ColumnPtr column;
        if (_file_scan_request != nullptr && mapping.file_local_id.has_value() &&
            _file_scan_request->is_count_star_placeholder(LocalColumnId(*mapping.file_local_id))) {
            // Delete filtering may read only a key subtree of this physical root. COUNT(*)
            // needs surviving cardinality, not reconstruction of its full table STRUCT.
            auto placeholder = mapping.table_type->create_column();
            placeholder->insert_many_defaults(rows);
            column = std::move(placeholder);
        } else {
            RETURN_IF_ERROR(_materialize_mapping_column(mapping, &_data_reader.block_template, rows,
                                                        &column, idx + 1 == mappings.size()));
        }
        block->replace_by_position(idx, IColumn::mutate(std::move(column)));
        idx++;
    }
    RETURN_IF_ERROR(fill_virtual_columns(block));
    // Enforce CHAR/VARCHAR length declared by the table schema after all file-to-table
    // materialization has finished.
    RETURN_IF_ERROR(_truncate_char_or_varchar_columns(block));
#ifndef NDEBUG
    // Validate the materialized schema before a subclass transforms rows or output columns.
    RETURN_IF_ERROR(_check_table_block_columns("after table materialization", block, rows));
#endif
    return Status::OK();
}

Status NativeTableReader::fill_virtual_columns(Block* table_block) {
    return Status::OK();
}

#ifndef NDEBUG
Status NativeTableReader::_check_file_block_columns(std::string_view stage, size_t rows) {
    DORIS_CHECK(_data_reader.block_template.columns() == _data_reader.file_block_layout.size());
    for (size_t idx = 0; idx < _data_reader.block_template.columns(); ++idx) {
        const auto& file_block_column = _data_reader.file_block_layout[idx];
        const auto& column_with_type = _data_reader.block_template.get_by_position(idx);
        const auto* column = column_with_type.column.get();
        try {
            if (column == nullptr) {
                auto st = Status::InternalError(
                        "Invalid file block column {} at {}: file_column_id={}, name='{}', "
                        "type={}, column=null, expected_rows={}, reader={}",
                        idx, stage, file_block_column.file_column_id.value(),
                        file_block_column.name,
                        file_block_column.type == nullptr ? "null"
                                                          : file_block_column.type->get_name(),
                        rows, debug_string());
                LOG(WARNING) << st;
                return st;
            }
            column->sanity_check();
            auto st = column_with_type.check_type_and_column_match();
            if (!st.ok()) {
                auto contextual_status = Status::InternalError(
                        "Invalid file block column {} at {}: file_column_id={}, name='{}', "
                        "type={}, column={}, column_size={}, expected_rows={}, error={}, "
                        "reader={}",
                        idx, stage, file_block_column.file_column_id.value(),
                        file_block_column.name,
                        file_block_column.type == nullptr ? "null"
                                                          : file_block_column.type->get_name(),
                        column->get_name(), column->size(), rows, st.to_string(), debug_string());
                LOG(WARNING) << contextual_status;
                return contextual_status;
            }
        } catch (const Exception& e) {
            auto st = Status::InternalError(
                    "Invalid file block column {} at {}: file_column_id={}, name='{}', "
                    "type={}, column={}, column_size={}, expected_rows={}, error={}, "
                    "reader={}",
                    idx, stage, file_block_column.file_column_id.value(), file_block_column.name,
                    file_block_column.type == nullptr ? "null" : file_block_column.type->get_name(),
                    column == nullptr ? "null" : column->get_name(),
                    column == nullptr ? 0 : column->size(), rows, e.to_string(), debug_string());
            LOG(WARNING) << st;
            return st;
        } catch (const std::exception& e) {
            auto st = Status::InternalError(
                    "Invalid file block column {} at {}: file_column_id={}, name='{}', "
                    "type={}, column={}, column_size={}, expected_rows={}, error={}, "
                    "reader={}",
                    idx, stage, file_block_column.file_column_id.value(), file_block_column.name,
                    file_block_column.type == nullptr ? "null" : file_block_column.type->get_name(),
                    column == nullptr ? "null" : column->get_name(),
                    column == nullptr ? 0 : column->size(), rows, e.what(), debug_string());
            LOG(WARNING) << st;
            return st;
        }
    }
    return Status::OK();
}
#endif

#ifndef NDEBUG
Status NativeTableReader::_check_table_block_columns(std::string_view stage, const Block* block,
                                                     size_t rows) const {
    DORIS_CHECK(block != nullptr);
    DORIS_CHECK(block->columns() == _data_reader.column_mapper->mappings().size());
    for (size_t idx = 0; idx < block->columns(); ++idx) {
        const auto& mapping = _data_reader.column_mapper->mappings()[idx];
        const auto& column_with_type = block->get_by_position(idx);
        const auto* column = column_with_type.column.get();
        try {
            if (column == nullptr) {
                auto st = Status::InternalError(
                        "Invalid table block column {} at {}: table_column='{}', "
                        "global_index={}, type={}, column=null, expected_rows={}, mapping={}",
                        idx, stage, mapping.table_column_name, mapping.global_index.value(),
                        mapping.table_type == nullptr ? "null" : mapping.table_type->get_name(),
                        rows, mapping.debug_string());
                LOG(WARNING) << st;
                return st;
            }
            column->sanity_check();
            auto st = column_with_type.check_type_and_column_match();
            if (!st.ok()) {
                auto contextual_status = Status::InternalError(
                        "Invalid table block column {} at {}: table_column='{}', "
                        "global_index={}, type={}, column={}, column_size={}, "
                        "expected_rows={}, error={}, mapping={}",
                        idx, stage, mapping.table_column_name, mapping.global_index.value(),
                        mapping.table_type == nullptr ? "null" : mapping.table_type->get_name(),
                        column->get_name(), column->size(), rows, st.to_string(),
                        mapping.debug_string());
                LOG(WARNING) << contextual_status;
                return contextual_status;
            }
        } catch (const Exception& e) {
            auto st = Status::InternalError(
                    "Invalid table block column {} at {}: table_column='{}', global_index={}, "
                    "type={}, column={}, column_size={}, expected_rows={}, error={}, "
                    "mapping={}",
                    idx, stage, mapping.table_column_name, mapping.global_index.value(),
                    mapping.table_type == nullptr ? "null" : mapping.table_type->get_name(),
                    column == nullptr ? "null" : column->get_name(),
                    column == nullptr ? 0 : column->size(), rows, e.to_string(),
                    mapping.debug_string());
            LOG(WARNING) << st;
            return st;
        } catch (const std::exception& e) {
            auto st = Status::InternalError(
                    "Invalid table block column {} at {}: table_column='{}', global_index={}, "
                    "type={}, column={}, column_size={}, expected_rows={}, error={}, "
                    "mapping={}",
                    idx, stage, mapping.table_column_name, mapping.global_index.value(),
                    mapping.table_type == nullptr ? "null" : mapping.table_type->get_name(),
                    column == nullptr ? "null" : column->get_name(),
                    column == nullptr ? 0 : column->size(), rows, e.what(), mapping.debug_string());
            LOG(WARNING) << st;
            return st;
        }
    }
    return Status::OK();
}
#endif

Status NativeTableReader::_truncate_char_or_varchar_columns(Block* block) {
    DORIS_CHECK(block != nullptr);
    if (_runtime_state == nullptr ||
        !_runtime_state->query_options().truncate_char_or_varchar_columns) {
        return Status::OK();
    }
    DORIS_CHECK(block->columns() == _data_reader.column_mapper->mappings().size());
    for (size_t idx = 0; idx < _data_reader.column_mapper->mappings().size(); ++idx) {
        const auto& mapping = _data_reader.column_mapper->mappings()[idx];
        if (!_should_truncate_char_or_varchar_column(mapping)) {
            continue;
        }
        const auto target_len =
                assert_cast<const DataTypeString*>(remove_nullable(mapping.table_type).get())
                        ->len();
        _truncate_char_or_varchar_column(block, idx, target_len);
    }
    return Status::OK();
}

bool NativeTableReader::_should_truncate_char_or_varchar_column(const ColumnMapping& mapping) {
    if (mapping.table_type == nullptr) {
        return false;
    }
    const auto table_type = remove_nullable(mapping.table_type);
    const auto primitive_type = table_type->get_primitive_type();
    if (primitive_type != TYPE_VARCHAR && primitive_type != TYPE_CHAR) {
        return false;
    }
    const auto target_len = assert_cast<const DataTypeString*>(table_type.get())->len();
    if (target_len <= 0) {
        return false;
    }
    if (mapping.file_type == nullptr) {
        return true;
    }
    const auto file_type = remove_nullable(mapping.file_type);
    DORIS_CHECK(file_type != nullptr);
    int file_len = -1;
    if (file_type->get_primitive_type() == TYPE_VARCHAR ||
        file_type->get_primitive_type() == TYPE_CHAR ||
        file_type->get_primitive_type() == TYPE_STRING) {
        file_len = assert_cast<const DataTypeString*>(file_type.get())->len();
    }

    return file_len < 0 || target_len < file_len;
}

Status NativeTableReader::_try_materialize_aggregate_pushdown_rows(Block* block,
                                                                   bool* pushed_down) {
    DORIS_CHECK(block != nullptr);
    DORIS_CHECK(pushed_down != nullptr);
    *pushed_down = false;
    _aggregate_pushdown_tried = true;
    if (_row_ids.has_value() || !_supports_aggregate_pushdown(_push_down_agg_type)) {
        return Status::OK();
    }
    block->clear_column_data(_projected_columns.size());

    FileAggregateRequest file_request;
    RETURN_IF_ERROR(_build_file_aggregate_request(_push_down_agg_type, &file_request));
    FileAggregateResult file_result;
    Status status;
    if (_metadata_aggregate_result.has_value()) {
        file_result = std::move(*_metadata_aggregate_result);
        _metadata_aggregate_result.reset();
        status = Status::OK();
    } else {
        SCOPED_TIMER(_profile.file_reader_total_timer);
        SCOPED_TIMER(_profile.file_reader_aggregate_timer);
        status = _data_reader.reader->get_aggregate_result(file_request, &file_result);
    }
    if (status.is<ErrorCode::NOT_IMPLEMENTED_ERROR>()) {
        return Status::OK();
    }
    RETURN_IF_ERROR(status);
    if (_push_down_agg_type == TPushAggOp::type::COUNT) {
        DORIS_CHECK(file_result.count >= 0);
        // The upper aggregate consumes synthetic input rows, but emitting the whole metadata
        // count in one block bypasses the runtime batch contract and can allocate by file size.
        // Keep the remaining cardinality as split state and expose at most one batch per call.
        _remaining_file_level_count = file_result.count;
        if (_remaining_file_level_count > 0) {
            RETURN_IF_ERROR(_materialize_next_count_batch(&_remaining_file_level_count, block));
        }
    } else {
        RETURN_IF_ERROR(
                _materialize_aggregate_pushdown_rows(_push_down_agg_type, file_result, block));
    }
    // COUNT carriers and MIN/MAX candidates do not represent physical row widths. Publish the
    // execution mode only after success, so unsupported aggregates keep adaptive row sampling.
    _current_split_uses_aggregate_pushdown = true;
    *pushed_down = true;
    RETURN_IF_ERROR(close_current_reader());
    return Status::OK();
}

bool NativeTableReader::_supports_aggregate_pushdown(TPushAggOp::type agg_type) const {
    // Only COUNT and MIN/MAX can be push down.
    if (agg_type != TPushAggOp::type::COUNT && agg_type != TPushAggOp::type::MINMAX) {
        return false;
    }
    // Aggregate pushdown returns reduced synthetic rows and may close the physical reader
    // before the next scheduler turn. If a runtime filter is still pending, those rows could
    // escape before the filter arrives and cannot later be reconstructed from real file rows.
    // This is the same irreversibility constraint as table-level metadata COUNT, and applies
    // to COUNT and MIN/MAX for Parquet/ORC as well as COUNT for text readers.
    if (!_all_runtime_filters_applied_for_split) {
        return false;
    }
    // Scanner owns the original conjunct list and evaluates it after NativeTableReader finalizes
    // rows. Even a slotless conjunct that cannot become a TableFilter must see every source
    // row before an aggregate reduces the stream to synthetic COUNT/MINMAX rows.
    if (!_conjuncts.empty()) {
        return false;
    }
    // Only support aggregate pushdown when there is no delete or filter, so
    // the reduced rows consumed by the upper aggregate remain semantically equivalent to a
    // normal scan.
    if ((_delete_rows != nullptr && !_delete_rows->empty()) ||
        (_deletion_vector != nullptr && !_deletion_vector->isEmpty())) {
        return false;
    }
    if (!_table_filters.empty()) {
        return false;
    }
    if (agg_type == TPushAggOp::type::COUNT) {
        // Old FEs do not serialize push_down_count_slot_ids. During the supported BE-first
        // rolling upgrade, nullopt therefore means "COUNT semantics are unknown", not
        // COUNT(*). Fall back to reading rows until the FE explicitly sends either an empty
        // list for COUNT(*) or one slot for COUNT(col).
        if (!_push_down_count_columns.has_value()) {
            return false;
        }
        // COUNT(*) needs no column metadata. COUNT(col) currently supports one direct file
        // column; multiple COUNT arguments fall back to the normal scan so every upper
        // aggregate receives the original rows.
        if (_push_down_count_columns->empty()) {
            return true;
        }
        if (_push_down_count_columns->size() != 1) {
            return false;
        }
        const auto& mapping = _push_down_count_mapping();
        // Metadata COUNT skips NativeTableReader's normal materialization path. Only a trivial
        // mapping is safe: for example, a nullable Parquet INT mapped to a NOT NULL table
        // BIGINT normally needs both an INT->BIGINT cast and nullability validation. Counting
        // footer values directly would bypass both operations and could hide invalid data.
        return mapping.file_local_id.has_value() && mapping.file_type != nullptr &&
               mapping.table_type != nullptr && mapping.is_trivial &&
               mapping.virtual_column_type == TableVirtualColumnType::INVALID &&
               mapping.default_expr == nullptr;
    }
    // For MIN/MAX, only support direct file-to-table column mappings. The two emitted rows
    // must be enough for the upper MIN/MAX aggregate without evaluating default expressions or
    // virtual columns.
    return std::ranges::all_of(_data_reader.column_mapper->mappings(), [&](const auto& mapping) {
        // BLOB mappings contain physical descriptors, so their MIN/MAX is not the FILE result.
        return mapping.file_local_id.has_value() && !mapping.requires_blob_materialization &&
               mapping.virtual_column_type == TableVirtualColumnType::INVALID &&
               mapping.default_expr == nullptr && mapping.file_type != nullptr &&
               mapping.table_type != nullptr && _can_push_down_minmax_for_mapping(mapping);
    });
}

ColumnPtr NativeTableReader::_detach_column(ColumnPtr column) {
    DORIS_CHECK(column.get() != nullptr);
    return IColumn::mutate(std::move(column));
}

ColumnPtr NativeTableReader::_take_and_detach_block_column(Block* block, int position) {
    DORIS_CHECK(block != nullptr);
    DORIS_CHECK(position >= 0 && std::cmp_less(position, block->columns()));
    auto& source = block->get_by_position(position);
    ColumnPtr column = source.column;
    // The final mapping no longer needs the file block. Release its COW owner before mutate(),
    // otherwise nested MAP/STRING columns are deep-copied and a multi-GB payload can OOM.
    block->replace_by_position(position, source.type->create_column());
    return _detach_column(std::move(column));
}

// A NULL ancestor masks required descendant placeholders; keep recursive alignment in one phase.
// NOLINTNEXTLINE(readability-function-cognitive-complexity,readability-function-size)
Status TableReaderRuntime::_align_column_nullability(ColumnPtr* column,
                                                     const DataTypePtr& table_type,
                                                     const NullMap* nullable_parent_null_map) {
    DORIS_CHECK(column != nullptr);
    DORIS_CHECK(column->get() != nullptr);
    DORIS_CHECK(table_type != nullptr);
    // Must return non-const column
    *column = (*column)->convert_to_full_column_if_const();
    if (table_type->is_nullable()) {
        const auto& nested_type =
                assert_cast<const DataTypeNullable&>(*table_type).get_nested_type();
        if (!(*column)->is_nullable()) {
            RETURN_IF_ERROR(
                    _align_column_nullability(column, nested_type, nullable_parent_null_map));
            *column = make_nullable(*column);
            return Status::OK();
        }
        const auto& nullable_column = assert_cast<const ColumnNullable&>(**column);
        ColumnPtr nested_column = nullable_column.get_nested_column_ptr();
        NullMap combined_null_map;
        const NullMap* nested_parent_null_map = &nullable_column.get_null_map_data();
        if (nullable_parent_null_map != nullptr) {
            const auto& own_null_map = nullable_column.get_null_map_data();
            DORIS_CHECK(nullable_parent_null_map->size() == own_null_map.size());
            // Required descendants are hidden when either this nullable container or any
            // inherited nullable ancestor masks the row, so preserve the union recursively.
            combined_null_map.resize(own_null_map.size());
            for (size_t i = 0; i < own_null_map.size(); ++i) {
                combined_null_map[i] = own_null_map[i] || (*nullable_parent_null_map)[i];
            }
            nested_parent_null_map = &combined_null_map;
        }
        RETURN_IF_ERROR(
                _align_column_nullability(&nested_column, nested_type, nested_parent_null_map));
        *column = ColumnNullable::create(nested_column, nullable_column.get_null_map_column_ptr());
        return Status::OK();
    }
    if ((*column)->is_nullable()) {
        const auto& nullable_column = assert_cast<const ColumnNullable&>(**column);
        if (nullable_column.has_null()) {
            const auto& null_map = nullable_column.get_null_map_data();
            if (nullable_parent_null_map == nullptr ||
                nullable_parent_null_map->size() != null_map.size()) {
                return Status::InternalError(
                        "Default expression produced NULL for non-nullable table column");
            }
            for (size_t i = 0; i < null_map.size(); ++i) {
                // A required child may contain a physical NULL placeholder only when its
                // nullable parent masks that row from the logical value.
                if (null_map[i] && !(*nullable_parent_null_map)[i]) {
                    return Status::InternalError(
                            "Default expression produced NULL for non-nullable table column");
                }
            }
        }
        ColumnPtr nested_column = nullable_column.get_nested_column_ptr();
        RETURN_IF_ERROR(
                _align_column_nullability(&nested_column, table_type, nullable_parent_null_map));
        *column = nested_column;
        return Status::OK();
    }
    if (const auto* array_type = typeid_cast<const DataTypeArray*>(table_type.get())) {
        const auto& array_column = assert_cast<const ColumnArray&>(**column);
        ColumnPtr nested_column = array_column.get_data_ptr();
        NullMap descendant_parent_null_map;
        // Collection entries use offset coordinates, so inherited row masks must be projected
        // only when a required descendant can consume them. This avoids scratch proportional
        // to all array entries for the common all-required schema.
        const NullMap* descendant_parent_null_map_ptr = nullptr;
        if (_requires_collection_parent_null_map(nullable_parent_null_map, nested_column,
                                                 array_type->get_nested_type(), array_column.size(),
                                                 array_column.get_offsets())) {
            descendant_parent_null_map_ptr = _project_collection_parent_null_map_for_hidden_entries(
                    nullptr, nullable_parent_null_map, array_column.size(),
                    array_column.get_offsets(), nested_column->size(), &descendant_parent_null_map);
        }
        RETURN_IF_ERROR(_align_column_nullability(&nested_column, array_type->get_nested_type(),
                                                  descendant_parent_null_map_ptr));
        *column = ColumnArray::create(nested_column, array_column.get_offsets_ptr());
        return Status::OK();
    }
    if (const auto* map_type = typeid_cast<const DataTypeMap*>(table_type.get())) {
        const auto& map_column = assert_cast<const ColumnMap&>(**column);
        ColumnPtr key_column = map_column.get_keys_ptr();
        ColumnPtr value_column = map_column.get_values_ptr();
        NullMap descendant_parent_null_map;
        const NullMap* descendant_parent_null_map_ptr = nullptr;
        if (_requires_collection_parent_null_map(nullable_parent_null_map, key_column,
                                                 map_type->get_key_type(), map_column.size(),
                                                 map_column.get_offsets()) ||
            _requires_collection_parent_null_map(nullable_parent_null_map, value_column,
                                                 map_type->get_value_type(), map_column.size(),
                                                 map_column.get_offsets())) {
            // Keys and values share offsets, so one projected mask safely covers both streams.
            descendant_parent_null_map_ptr = _project_collection_parent_null_map_for_hidden_entries(
                    nullptr, nullable_parent_null_map, map_column.size(), map_column.get_offsets(),
                    key_column->size(), &descendant_parent_null_map);
        }
        RETURN_IF_ERROR(_align_column_nullability(&key_column, map_type->get_key_type(),
                                                  descendant_parent_null_map_ptr));
        RETURN_IF_ERROR(_align_column_nullability(&value_column, map_type->get_value_type(),
                                                  descendant_parent_null_map_ptr));
        *column = ColumnMap::create(key_column, value_column, map_column.get_offsets_ptr());
        return Status::OK();
    }
    if (const auto* struct_type = typeid_cast<const DataTypeStruct*>(table_type.get())) {
        const auto& struct_column = assert_cast<const ColumnStruct&>(**column);
        Columns columns = struct_column.get_columns_copy();
        DORIS_CHECK(columns.size() == struct_type->get_elements().size());
        for (size_t i = 0; i < columns.size(); ++i) {
            RETURN_IF_ERROR(_align_column_nullability(&columns[i], struct_type->get_element(i),
                                                      nullable_parent_null_map));
        }
        *column = ColumnStruct::create(columns);
        return Status::OK();
    }
    return Status::OK();
}

Status NativeTableReader::_execute_default_expr_without_root_type_check(
        const VExprContextSPtr& default_expr, const Block* block,
        ColumnWithTypeAndName* result_data) {
    DORIS_CHECK(default_expr != nullptr);
    DORIS_CHECK(block != nullptr);
    DORIS_CHECK(result_data != nullptr);
    ColumnPtr result_column;
    Status st;
    RETURN_IF_CATCH_EXCEPTION({
        st = default_expr->root()->execute_column_impl(default_expr.get(), block, nullptr,
                                                       block->rows(), result_column);
    });
    RETURN_IF_ERROR(st);
    DORIS_CHECK(result_column.get() != nullptr);
    if (result_column->size() != block->rows()) {
        return Status::InternalError(
                "Default expr {} return column size {} not equal to expected size {}",
                default_expr->expr_name(), result_column->size(), block->rows());
    }
    result_data->column = result_column;
    result_data->type = default_expr->execute_type(block);
    result_data->name = default_expr->expr_name();
    return Status::OK();
}

Status NativeTableReader::_cast_column_to_type(ColumnPtr* column, const DataTypePtr& file_type,
                                               const DataTypePtr& table_type,
                                               const std::string& column_name,
                                               bool truncate_datetimev2_precision) const {
    DORIS_CHECK(column != nullptr);
    DORIS_CHECK(column->get() != nullptr);
    DORIS_CHECK(file_type != nullptr);
    DORIS_CHECK(table_type != nullptr);
    if (file_type->equals(*table_type) ||
        remove_nullable(file_type)->equals(*remove_nullable(table_type))) {
        return Status::OK();
    }

    DataTypePtr input_type = file_type;
    // Cast wrappers unwrap nullable inputs according to the declared input type, so keep the
    // root nullability of the declared input aligned with the actual column shape. When the
    // runtime column is nullable, also keep the cast target nullable; the caller applies the
    // table's final nullability after value conversion. Casting a nullable runtime column
    // directly to a non-nullable target would pass ColumnNullable to CastToImpl.
    if ((*column)->is_nullable() && !input_type->is_nullable()) {
        input_type = make_nullable(input_type);
    } else if (!(*column)->is_nullable() && input_type->is_nullable()) {
        input_type = remove_nullable(input_type);
    }
    DataTypePtr cast_type = table_type;
    if ((*column)->is_nullable() && !cast_type->is_nullable()) {
        cast_type = make_nullable(cast_type);
    }
    Block cast_block;
    cast_block.insert({*column, input_type, column_name});
    auto slot_ref = VSlotRef::create_shared(0, 0, -1, input_type, column_name);
    auto cast_expr = EvolutionCast::create_shared(cast_type, truncate_datetimev2_precision);
    cast_expr->add_child(std::move(slot_ref));
    auto cast_ctx = VExprContext::create_shared(std::move(cast_expr));
    RowDescriptor row_desc;
    RETURN_IF_ERROR(cast_ctx->prepare(_runtime_state, row_desc));
    RETURN_IF_ERROR(cast_ctx->open(_runtime_state));
    ColumnPtr cast_column;
    RETURN_IF_ERROR(cast_ctx->execute(&cast_block, cast_column));
    *column = std::move(cast_column);
    return Status::OK();
}

Status NativeTableReader::_try_materialize_scalar_cast_with_runtime_nullability(
        const ColumnMapping& mapping, const Block* current_block, ColumnPtr* column,
        bool* handled) const {
    DORIS_CHECK(column != nullptr);
    DORIS_CHECK(handled != nullptr);
    *handled = false;
    if (mapping.projection == nullptr || !mapping.file_local_id.has_value() ||
        !mapping.child_mappings.empty()) {
        return Status::OK();
    }

    const auto& root = mapping.projection->root();
    if (root == nullptr || root->node_type() != TExprNodeType::CAST_EXPR) {
        return Status::OK();
    }
    DORIS_CHECK(root->get_num_children() == 1);
    const auto* slot = dynamic_cast<const VSlotRef*>(root->get_child(0).get());
    DORIS_CHECK(slot != nullptr);
    DORIS_CHECK(current_block != nullptr);
    DORIS_CHECK(slot->column_id() >= 0);
    DORIS_CHECK(cast_set<size_t>(slot->column_id()) < current_block->columns());
    const auto& source = current_block->get_by_position(slot->column_id());
    DORIS_CHECK(source.column.get() != nullptr);
    DORIS_CHECK(slot->data_type() != nullptr);
    DORIS_CHECK(mapping.table_type != nullptr);
    const bool runtime_input_mismatch =
            source.column->is_nullable() != slot->data_type()->is_nullable();
    const bool nullable_input_to_required_table =
            source.column->is_nullable() && !mapping.table_type->is_nullable();
    if (!runtime_input_mismatch && !nullable_input_to_required_table) {
        return Status::OK();
    }

    // File readers can return a nullable runtime column even when the physical schema marks the
    // leaf required. A pre-built Cast binds to the declared file type and can therefore pass a
    // ColumnNullable to a non-nullable CastToImpl. Rebuild only when that runtime shape differs
    // from the declared input, or when a declared nullable file field maps to a required table
    // field. Keep the cast target nullable while converting values, then let
    // _align_column_nullability() reject an actual NULL before removing the wrapper.
    ColumnPtr result_column = source.column;
    RETURN_IF_ERROR(_cast_column_to_type(&result_column, slot->data_type(), mapping.table_type,
                                         mapping.file_column_name,
                                         mapping.truncate_datetimev2_precision));
    RETURN_IF_ERROR(_align_column_nullability(&result_column, mapping.table_type));
    *column = _detach_column(std::move(result_column));
    *handled = true;
    return Status::OK();
}

Status NativeTableReader::_materialize_present_child_mapping_column(
        const ColumnMapping& mapping, const ColumnPtr& file_column, const size_t rows,
        ColumnPtr* column, const NullMap* nullable_parent_null_map) {
    DORIS_CHECK(column != nullptr);
    DORIS_CHECK(mapping.file_type != nullptr);
    DORIS_CHECK(mapping.table_type != nullptr);
    if (mapping.table_type->is_null_literal()) {
        // ARRAY/MAP retain a physical child stream to recover offsets. UNKNOWN values must
        // still be NULL, rather than cast from that stream (for example STRING to UInt8).
        return _materialize_default_or_missing_column(mapping, nullptr, rows, column,
                                                      nullable_parent_null_map);
    }
    *column = file_column;
    if (!mapping.is_trivial) {
        if (!mapping.child_mappings.empty()) {
            RETURN_IF_ERROR(_materialize_complex_mapping_column(mapping, *column, rows, column,
                                                                nullable_parent_null_map));
        } else {
            RETURN_IF_ERROR(_cast_column_to_type(column, mapping.file_type, mapping.table_type,
                                                 mapping.file_column_name,
                                                 mapping.truncate_datetimev2_precision));
        }
    }
    RETURN_IF_ERROR(
            _align_column_nullability(column, mapping.table_type, nullable_parent_null_map));
    return Status::OK();
}

Status NativeTableReader::_materialize_default_or_missing_column(
        const ColumnMapping& mapping, const Block* current_block, const size_t rows,
        ColumnPtr* column, const NullMap* nullable_parent_null_map) {
    DORIS_CHECK(mapping.table_type != nullptr);
    DORIS_CHECK(column != nullptr);
    if (mapping.default_expr != nullptr) {
        Block synthetic_block;
        const Block* eval_block = current_block;
        if (eval_block == nullptr || eval_block->rows() != rows) {
            // Nested ARRAY/MAP children use element/entry cardinality rather than the root
            // block's row count. Iceberg initial defaults are typed literals, so a synthetic
            // block with the desired row count is sufficient and avoids a top-level
            // ConstantMap dependency for nested mappings.
            synthetic_block.insert(
                    {mapping.table_type->create_column_const_with_default_value(rows),
                     mapping.table_type, "__table_reader_nested_default_rows"});
            eval_block = &synthetic_block;
        }
        ColumnWithTypeAndName result;
        RETURN_IF_ERROR(_execute_default_expr_without_root_type_check(mapping.default_expr,
                                                                      eval_block, &result));
        ColumnPtr result_column = result.column;
        RETURN_IF_ERROR(_align_column_nullability(&result_column, mapping.table_type,
                                                  nullable_parent_null_map));
        *column = _detach_column(std::move(result_column));
        return Status::OK();
    }
    ColumnPtr result_column = mapping.table_type->create_column_const_with_default_value(rows);
    RETURN_IF_ERROR(_align_column_nullability(&result_column, mapping.table_type,
                                              nullable_parent_null_map));
    *column = _detach_column(std::move(result_column));
    return Status::OK();
}

Status NativeTableReader::_materialize_mapping_column(const ColumnMapping& mapping,
                                                      Block* current_block, const size_t rows,
                                                      ColumnPtr* column,
                                                      bool take_projection_result) {
    if (mapping.requires_blob_materialization) {
        // Preserve the physical source until fill_virtual_columns(). The placeholder
        // already has the public table type, so physical binary values never escape upstream.
        *column = mapping.table_type->create_column_const_with_default_value(rows)
                          ->convert_to_full_column_if_const();
        return Status::OK();
    }
    if (!mapping.is_trivial && mapping.file_local_id.has_value() &&
        !mapping.child_mappings.empty()) {
        DCHECK(mapping.projection != nullptr);
        int res_id;
        auto st = mapping.projection->execute(current_block, &res_id);
        if (!st.ok()) {
            return Status::InternalError(
                    "Failed to execute complex mapping projection for table column '{}' "
                    "(global_index={}, file_local_id={}, rows={}): {}, mapping={}",
                    mapping.table_column_name, mapping.global_index.value(), *mapping.file_local_id,
                    rows, st.to_string(), mapping.debug_string());
        }
        ColumnPtr result_column = take_projection_result
                                          ? _take_and_detach_block_column(current_block, res_id)
                                          : current_block->get_by_position(res_id).column;
        RETURN_IF_ERROR(_materialize_complex_mapping_column(mapping, result_column, rows, column));
        return Status::OK();
    }
    bool runtime_nullability_cast_handled = false;
    RETURN_IF_ERROR(_try_materialize_scalar_cast_with_runtime_nullability(
            mapping, current_block, column, &runtime_nullability_cast_handled));
    if (runtime_nullability_cast_handled) {
        return Status::OK();
    }
    if (mapping.projection != nullptr) {
        int res_id;
        auto st = mapping.projection->execute(current_block, &res_id);
        if (!st.ok()) {
            std::string file_local_id = "null";
            if (mapping.file_local_id.has_value()) {
                file_local_id = std::to_string(*mapping.file_local_id);
            }
            return Status::InternalError(
                    "Failed to execute mapping projection for table column '{}' "
                    "(global_index={}, file_local_id={}, rows={}): {}, mapping={}",
                    mapping.table_column_name, mapping.global_index.value(), file_local_id, rows,
                    st.to_string(), mapping.debug_string());
        }
        if (take_projection_result) {
            *column = _take_and_detach_block_column(current_block, res_id);
        } else {
            ColumnPtr result_column = current_block->get_by_position(res_id).column;
            *column = _detach_column(std::move(result_column));
        }
        return Status::OK();
    }
    return _materialize_default_or_missing_column(mapping, current_block, rows, column);
}

Status NativeTableReader::_materialize_complex_mapping_column(
        const ColumnMapping& mapping, const ColumnPtr& file_column, const size_t rows,
        ColumnPtr* column, const NullMap* nullable_parent_null_map) {
    DORIS_CHECK(mapping.table_type != nullptr);
    DORIS_CHECK(file_column.get() != nullptr);
    const auto table_type = remove_nullable(mapping.table_type);
    switch (table_type->get_primitive_type()) {
    case TYPE_STRUCT:
        RETURN_IF_ERROR(_materialize_struct_mapping_column(mapping, file_column, rows, column,
                                                           nullable_parent_null_map));
        break;
    case TYPE_ARRAY:
        RETURN_IF_ERROR(_materialize_array_mapping_column(mapping, file_column, rows, column,
                                                          nullable_parent_null_map));
        break;
    case TYPE_MAP:
        RETURN_IF_ERROR(_materialize_map_mapping_column(mapping, file_column, rows, column,
                                                        nullable_parent_null_map));
        break;
    default:
        *column = _detach_column(file_column);
        break;
    }
    return Status::OK();
}

std::vector<const ColumnMapping*> NativeTableReader::_present_child_mappings_in_file_order(
        const std::vector<ColumnMapping>& child_mappings) {
    std::vector<const ColumnMapping*> result;
    result.reserve(child_mappings.size());
    for (const auto& child_mapping : child_mappings) {
        if (child_mapping.file_local_id.has_value()) {
            result.push_back(&child_mapping);
        }
    }
    std::ranges::sort(result, [](const ColumnMapping* lhs, const ColumnMapping* rhs) {
        DORIS_CHECK(lhs->file_local_id.has_value());
        DORIS_CHECK(rhs->file_local_id.has_value());
        return *lhs->file_local_id < *rhs->file_local_id;
    });
    return result;
}

std::vector<const ColumnMapping*> NativeTableReader::_child_mappings_in_table_type_order(
        const ColumnMapping& mapping, const DataTypeStruct& table_type) {
    std::vector<const ColumnMapping*> result;
    result.reserve(mapping.child_mappings.size());
    for (size_t child_idx = 0; child_idx < table_type.get_elements().size(); ++child_idx) {
        const auto& child_name = table_type.get_element_name(child_idx);
        const auto child_it = std::ranges::find_if(
                mapping.child_mappings, [&](const ColumnMapping& child_mapping) {
                    return child_mapping.table_column_name == child_name;
                });
        DORIS_CHECK(child_it != mapping.child_mappings.end())
                << mapping.debug_string() << ", table_child_name=" << child_name;
        result.push_back(&*child_it);
    }
    return result;
}

bool TableReaderRuntime::_requires_parent_null_map_for_alignment(const ColumnPtr& column,
                                                                 const DataTypePtr& table_type) {
    DORIS_CHECK(column.get() != nullptr);
    DORIS_CHECK(table_type != nullptr);
    if (table_type->is_nullable()) {
        const auto& nested_type =
                assert_cast<const DataTypeNullable&>(*table_type).get_nested_type();
        if (const auto* nullable_column = check_and_get_column<ColumnNullable>(*column)) {
            return _requires_parent_null_map_for_alignment(nullable_column->get_nested_column_ptr(),
                                                           nested_type);
        }
        return _requires_parent_null_map_for_alignment(column, nested_type);
    }
    if (const auto* nullable_column = check_and_get_column<ColumnNullable>(*column)) {
        if (nullable_column->has_null()) {
            return true;
        }
        return _requires_parent_null_map_for_alignment(nullable_column->get_nested_column_ptr(),
                                                       table_type);
    }
    if (const auto* array_type = typeid_cast<const DataTypeArray*>(table_type.get())) {
        const auto& array_column = assert_cast<const ColumnArray&>(*column);
        return _requires_parent_null_map_for_alignment(array_column.get_data_ptr(),
                                                       array_type->get_nested_type());
    }
    if (const auto* map_type = typeid_cast<const DataTypeMap*>(table_type.get())) {
        const auto& map_column = assert_cast<const ColumnMap&>(*column);
        return _requires_parent_null_map_for_alignment(map_column.get_keys_ptr(),
                                                       map_type->get_key_type()) ||
               _requires_parent_null_map_for_alignment(map_column.get_values_ptr(),
                                                       map_type->get_value_type());
    }
    if (const auto* struct_type = typeid_cast<const DataTypeStruct*>(table_type.get())) {
        const auto& struct_column = assert_cast<const ColumnStruct&>(*column);
        DORIS_CHECK(struct_column.tuple_size() == struct_type->get_elements().size());
        for (size_t i = 0; i < struct_column.tuple_size(); ++i) {
            if (_requires_parent_null_map_for_alignment(struct_column.get_column_ptr(i),
                                                        struct_type->get_element(i))) {
                return true;
            }
        }
    }
    return false;
}

bool TableReaderRuntime::_requires_parent_null_map_for_alignment_at(const ColumnPtr& column,
                                                                    const DataTypePtr& table_type,
                                                                    const size_t row) {
    DORIS_CHECK(column.get() != nullptr);
    DORIS_CHECK(table_type != nullptr);
    DORIS_CHECK(row < column->size());
    if (table_type->is_nullable()) {
        const auto& nested_type =
                assert_cast<const DataTypeNullable&>(*table_type).get_nested_type();
        if (const auto* nullable_column = check_and_get_column<ColumnNullable>(*column)) {
            // A nearer nullable wrapper already protects its descendants at this entry, so an
            // inherited collection mask cannot be needed there.
            if (nullable_column->is_null_at(row)) {
                return false;
            }
            return _requires_parent_null_map_for_alignment_at(
                    nullable_column->get_nested_column_ptr(), nested_type, row);
        }
        return _requires_parent_null_map_for_alignment_at(column, nested_type, row);
    }
    if (const auto* nullable_column = check_and_get_column<ColumnNullable>(*column)) {
        if (nullable_column->is_null_at(row)) {
            return true;
        }
        return _requires_parent_null_map_for_alignment_at(nullable_column->get_nested_column_ptr(),
                                                          table_type, row);
    }
    if (const auto* array_type = typeid_cast<const DataTypeArray*>(table_type.get())) {
        const auto& array_column = assert_cast<const ColumnArray&>(*column);
        const auto& offsets = array_column.get_offsets();
        const size_t begin = row == 0 ? 0 : offsets[row - 1];
        const size_t end = offsets[row];
        for (size_t child_row = begin; child_row < end; ++child_row) {
            if (_requires_parent_null_map_for_alignment_at(
                        array_column.get_data_ptr(), array_type->get_nested_type(), child_row)) {
                return true;
            }
        }
        return false;
    }
    if (const auto* map_type = typeid_cast<const DataTypeMap*>(table_type.get())) {
        const auto& map_column = assert_cast<const ColumnMap&>(*column);
        const auto& offsets = map_column.get_offsets();
        const size_t begin = row == 0 ? 0 : offsets[row - 1];
        const size_t end = offsets[row];
        for (size_t child_row = begin; child_row < end; ++child_row) {
            if (_requires_parent_null_map_for_alignment_at(map_column.get_keys_ptr(),
                                                           map_type->get_key_type(), child_row) ||
                _requires_parent_null_map_for_alignment_at(map_column.get_values_ptr(),
                                                           map_type->get_value_type(), child_row)) {
                return true;
            }
        }
        return false;
    }
    if (const auto* struct_type = typeid_cast<const DataTypeStruct*>(table_type.get())) {
        const auto& struct_column = assert_cast<const ColumnStruct&>(*column);
        DORIS_CHECK(struct_column.tuple_size() == struct_type->get_elements().size());
        for (size_t i = 0; i < struct_column.tuple_size(); ++i) {
            if (_requires_parent_null_map_for_alignment_at(struct_column.get_column_ptr(i),
                                                           struct_type->get_element(i), row)) {
                return true;
            }
        }
    }
    return false;
}

bool TableReaderRuntime::_requires_collection_parent_null_map(const NullMap* parent_null_map,
                                                              const ColumnPtr& column,
                                                              const DataTypePtr& table_type) {
    // Descendant null maps can be entry-sized. Scan them only when an inherited mask can
    // actually hide a row; absent/all-clear masks cannot authorize any physical child NULL.
    if (parent_null_map == nullptr ||
        std::ranges::none_of(*parent_null_map, [](const auto value) { return value != 0; })) {
        return false;
    }
    return _requires_parent_null_map_for_alignment(column, table_type);
}

// Parent presence, defaults and physical child order must be reconciled together for each STRUCT.
// NOLINTNEXTLINE(readability-function-cognitive-complexity,readability-function-size)
Status NativeTableReader::_materialize_struct_mapping_column(
        const ColumnMapping& mapping, const ColumnPtr& file_column, const size_t rows,
        ColumnPtr* column, const NullMap* nullable_parent_null_map) {
    DORIS_CHECK(mapping.table_type != nullptr);
    const auto* table_type =
            assert_cast<const DataTypeStruct*>(remove_nullable(mapping.table_type).get());
    const auto full_file_column = file_column->convert_to_full_column_if_const();
    const NullMap* parent_null_map = nullptr;
    const auto* nested_file_column = _nested_column_if_nullable(full_file_column, &parent_null_map);
    // A default-only STRUCT carries its parent's NULL map without historical child values.
    // Reconciliation restores a real STRUCT if another dependency needs those values.
    const auto* file_struct = mapping.reads_nullability_only()
                                      ? nullptr
                                      : assert_cast<const ColumnStruct*>(nested_file_column);
    DORIS_CHECK(table_type->get_elements().size() == mapping.child_mappings.size());

    NullMap combined_parent_null_map;
    const NullMap* descendant_parent_null_map = nullable_parent_null_map;
    if (parent_null_map != nullptr) {
        DORIS_CHECK(parent_null_map->size() == rows);
        if (nullable_parent_null_map != nullptr) {
            DORIS_CHECK(nullable_parent_null_map->size() == rows);
        }
        if (!mapping.table_type->is_nullable()) {
            for (size_t i = 0; i < rows; ++i) {
                // A required nested container may drop its own NULL only when an ancestor
                // already hides that row; otherwise physical defaults become visible values.
                if ((*parent_null_map)[i] &&
                    (nullable_parent_null_map == nullptr || !(*nullable_parent_null_map)[i])) {
                    return Status::InternalError(
                            "Source struct contains NULL for non-nullable table column");
                }
            }
        }
        combined_parent_null_map.resize(rows);
        for (size_t i = 0; i < rows; ++i) {
            combined_parent_null_map[i] =
                    (*parent_null_map)[i] ||
                    (nullable_parent_null_map != nullptr && (*nullable_parent_null_map)[i]);
        }
        descendant_parent_null_map = &combined_parent_null_map;
    }

    Columns child_columns;
    child_columns.reserve(mapping.child_mappings.size());
    const auto file_ordered_children =
            _present_child_mappings_in_file_order(mapping.child_mappings);
    const auto table_ordered_children = _child_mappings_in_table_type_order(mapping, *table_type);
    for (const auto* child_mapping : table_ordered_children) {
        DORIS_CHECK(child_mapping != nullptr);
        if (!child_mapping->file_local_id.has_value()) {
            ColumnPtr child_column;
            RETURN_IF_ERROR(_materialize_default_or_missing_column(
                    *child_mapping, nullptr, rows, &child_column, descendant_parent_null_map));
            child_column = child_column->convert_to_full_column_if_const();
            child_columns.push_back(std::move(child_column));
            continue;
        }
        const auto file_child_idx =
                _file_child_ordinal_for_mapping(mapping, *child_mapping, file_ordered_children);
        DCHECK(file_struct != nullptr);
        DORIS_CHECK(file_child_idx < file_struct->get_columns().size());
        ColumnPtr child_column = file_struct->get_column_ptr(file_child_idx);
        RETURN_IF_ERROR(_materialize_present_child_mapping_column(
                *child_mapping, child_column, rows, &child_column, descendant_parent_null_map));
        child_columns.push_back(std::move(child_column));
    }
    MutableColumns mutable_child_columns;
    mutable_child_columns.reserve(child_columns.size());
    for (auto& child_column : child_columns) {
        mutable_child_columns.push_back(IColumn::mutate(std::move(child_column)));
    }
    auto result = ColumnStruct::create(std::move(mutable_child_columns));
    if (mapping.table_type->is_nullable()) {
        auto null_map = ColumnUInt8::create();
        auto& null_map_data = null_map->get_data();
        null_map_data.resize(rows);
        if (parent_null_map != nullptr) {
            DORIS_CHECK(parent_null_map->size() == rows);
            null_map_data.assign(parent_null_map->begin(), parent_null_map->end());
        } else {
            std::ranges::fill(null_map_data, 0);
        }
        *column = ColumnNullable::create(std::move(result), std::move(null_map));
    } else {
        *column = std::move(result);
    }
    return Status::OK();
}

Status NativeTableReader::_materialize_array_mapping_column(
        const ColumnMapping& mapping, const ColumnPtr& file_column, const size_t rows,
        ColumnPtr* column, const NullMap* nullable_parent_null_map) {
    DORIS_CHECK(mapping.child_mappings.size() == 1);
    const auto full_file_column = file_column->convert_to_full_column_if_const();
    const NullMap* parent_null_map = nullptr;
    const auto* nested_file_column = _nested_column_if_nullable(full_file_column, &parent_null_map);
    if (parent_null_map != nullptr && !mapping.table_type->is_nullable()) {
        DORIS_CHECK(parent_null_map->size() == rows);
        if (nullable_parent_null_map != nullptr) {
            DORIS_CHECK(nullable_parent_null_map->size() == rows);
        }
        for (size_t i = 0; i < rows; ++i) {
            // ARRAY row masks cannot be forwarded to elements because they use different
            // coordinates, so validate the container before dropping its nullable wrapper.
            if ((*parent_null_map)[i] &&
                (nullable_parent_null_map == nullptr || !(*nullable_parent_null_map)[i])) {
                return Status::InternalError(
                        "Source array contains NULL for non-nullable table column");
            }
        }
    }
    const auto* file_array = assert_cast<const ColumnArray*>(nested_file_column);
    ColumnPtr nested_column = file_array->get_data_ptr();
    auto element_mapping = mapping.child_mappings[0];
    // Keep the descriptor type for schema matching. ARRAY's nullable element wrapper is a
    // storage invariant, so add it only at the materialization boundary.
    element_mapping.table_type = make_nullable(element_mapping.table_type);
    NullMap descendant_parent_null_map;
    const NullMap* descendant_parent_null_map_ptr =
            _project_collection_parent_null_map_for_hidden_entries(
                    parent_null_map, nullable_parent_null_map, rows, file_array->get_offsets(),
                    nested_column->size(), &descendant_parent_null_map);
    RETURN_IF_ERROR(_materialize_present_child_mapping_column(element_mapping, nested_column,
                                                              nested_column->size(), &nested_column,
                                                              descendant_parent_null_map_ptr));
    auto offsets_column = file_array->get_offsets_ptr()->convert_to_full_column_if_const();
    auto result = ColumnArray::create(IColumn::mutate(std::move(nested_column)),
                                      IColumn::mutate(std::move(offsets_column)));
    if (mapping.table_type->is_nullable()) {
        auto null_map = ColumnUInt8::create();
        auto& null_map_data = null_map->get_data();
        null_map_data.resize(rows);
        if (parent_null_map != nullptr) {
            DORIS_CHECK(parent_null_map->size() == rows);
            null_map_data.assign(parent_null_map->begin(), parent_null_map->end());
        } else {
            std::ranges::fill(null_map_data, 0);
        }
        *column = ColumnNullable::create(std::move(result), std::move(null_map));
    } else {
        *column = std::move(result);
    }
    return Status::OK();
}

// MAP keys, values and parent masks must advance over the same retained entries.
// NOLINTNEXTLINE(readability-function-cognitive-complexity,readability-function-size)
Status NativeTableReader::_materialize_map_mapping_column(const ColumnMapping& mapping,
                                                          const ColumnPtr& file_column,
                                                          const size_t rows, ColumnPtr* column,
                                                          const NullMap* nullable_parent_null_map) {
    const auto full_file_column = file_column->convert_to_full_column_if_const();
    const NullMap* parent_null_map = nullptr;
    const auto* nested_file_column = _nested_column_if_nullable(full_file_column, &parent_null_map);
    if (parent_null_map != nullptr && !mapping.table_type->is_nullable()) {
        DORIS_CHECK(parent_null_map->size() == rows);
        if (nullable_parent_null_map != nullptr) {
            DORIS_CHECK(nullable_parent_null_map->size() == rows);
        }
        for (size_t i = 0; i < rows; ++i) {
            // MAP row masks cannot be forwarded to entries because they use different
            // coordinates, so validate the container before dropping its nullable wrapper.
            if ((*parent_null_map)[i] &&
                (nullable_parent_null_map == nullptr || !(*nullable_parent_null_map)[i])) {
                return Status::InternalError(
                        "Source map contains NULL for non-nullable table column");
            }
        }
    }
    const auto* file_map = assert_cast<const ColumnMap*>(nested_file_column);
    ColumnPtr key_column = file_map->get_keys_ptr();
    ColumnPtr value_column = file_map->get_values_ptr();
    DORIS_CHECK(key_column->size() == value_column->size());
    NullMap descendant_parent_null_map;
    const NullMap* descendant_parent_null_map_ptr =
            _project_collection_parent_null_map_for_hidden_entries(
                    parent_null_map, nullable_parent_null_map, rows, file_map->get_offsets(),
                    key_column->size(), &descendant_parent_null_map);

    const ColumnMapping* key_mapping = nullptr;
    const ColumnMapping* value_mapping = nullptr;
    for (const auto& child_mapping : mapping.child_mappings) {
        if (!child_mapping.file_local_id.has_value()) {
            if (child_mapping.table_type->is_null_literal()) {
                // Iceberg map keys are required, so only the value can be UNKNOWN. Its
                // mapping deliberately has no file ID even though the parent has offsets.
                DORIS_CHECK(assert_cast<const DataTypeMap&>(*remove_nullable(mapping.table_type))
                                    .get_value_type()
                                    ->is_null_literal());
                value_mapping = &child_mapping;
            }
            continue;
        }
        if (*child_mapping.file_local_id == 0) {
            key_mapping = &child_mapping;
        } else if (*child_mapping.file_local_id == 1) {
            value_mapping = &child_mapping;
        }
    }

    if (key_mapping != nullptr) {
        RETURN_IF_ERROR(_materialize_present_child_mapping_column(*key_mapping, key_column,
                                                                  key_column->size(), &key_column,
                                                                  descendant_parent_null_map_ptr));
    } else {
        const auto* table_map =
                assert_cast<const DataTypeMap*>(remove_nullable(mapping.table_type).get());
        // Value-only projection retains the physical key stream to preserve entry offsets;
        // align it under the entry mask so NULL placeholders from hidden Map rows stay hidden.
        RETURN_IF_ERROR(_align_column_nullability(&key_column, table_map->get_key_type(),
                                                  descendant_parent_null_map_ptr));
    }
    if (value_mapping != nullptr) {
        RETURN_IF_ERROR(_materialize_present_child_mapping_column(
                *value_mapping, value_column, value_column->size(), &value_column,
                descendant_parent_null_map_ptr));
    } else {
        const auto* table_map =
                assert_cast<const DataTypeMap*>(remove_nullable(mapping.table_type).get());
        // A retained structural value stream follows the same hidden-entry invariant as keys.
        RETURN_IF_ERROR(_align_column_nullability(&value_column, table_map->get_value_type(),
                                                  descendant_parent_null_map_ptr));
    }
    auto offsets_column = file_map->get_offsets_ptr()->convert_to_full_column_if_const();
    auto result = ColumnMap::create(IColumn::mutate(std::move(key_column)),
                                    IColumn::mutate(std::move(value_column)),
                                    IColumn::mutate(std::move(offsets_column)));
    if (mapping.table_type->is_nullable()) {
        auto null_map = ColumnUInt8::create();
        auto& null_map_data = null_map->get_data();
        null_map_data.resize(rows);
        if (parent_null_map != nullptr) {
            DORIS_CHECK(parent_null_map->size() == rows);
            null_map_data.assign(parent_null_map->begin(), parent_null_map->end());
        } else {
            std::ranges::fill(null_map_data, 0);
        }
        *column = ColumnNullable::create(std::move(result), std::move(null_map));
    } else {
        *column = std::move(result);
    }
    return Status::OK();
}

Status NativeTableReader::_open_mapping_expr_tree(const ColumnMapping& mapping,
                                                  const RowDescriptor& row_desc) {
    if (mapping.projection != nullptr) {
        RETURN_IF_ERROR(mapping.projection->prepare(_runtime_state, row_desc));
        RETURN_IF_ERROR(mapping.projection->open(_runtime_state));
    }
    if (mapping.default_expr != nullptr) {
        RETURN_IF_ERROR(mapping.default_expr->prepare(_runtime_state, row_desc));
        RETURN_IF_ERROR(mapping.default_expr->open(_runtime_state));
    }
    for (const auto& child_mapping : mapping.child_mappings) {
        RETURN_IF_ERROR(_open_mapping_expr_tree(child_mapping, row_desc));
    }
    return Status::OK();
}

Status NativeTableReader::_open_mapping_exprs() {
    RowDescriptor row_desc;
    for (const auto& mapping : _data_reader.column_mapper->mappings()) {
        RETURN_IF_ERROR(_open_mapping_expr_tree(mapping, row_desc));
    }
    return Status::OK();
}

Status NativeTableReader::_build_file_aggregate_request(TPushAggOp::type agg_type,
                                                        FileAggregateRequest* request) const {
    DORIS_CHECK(request != nullptr);
    DORIS_CHECK(_supports_aggregate_pushdown(agg_type));
    request->agg_type = agg_type;
    request->columns.clear();
    if (agg_type == TPushAggOp::type::COUNT) {
        DORIS_CHECK(_push_down_count_columns.has_value());
        // An empty explicit list is the semantic signal for COUNT(*). Do not inspect the
        // mapping count: `SELECT COUNT(*) FROM t` may still project one nullable column because
        // the planner keeps a placeholder slot. In a 10,000-row file where that arbitrary slot
        // has 9,015 non-null values, passing the slot would ask Parquet/ORC metadata for
        // COUNT(slot)=9,015 instead of the required row count 10,000.
        if (!_push_down_count_columns->empty()) {
            const auto& mapping = _push_down_count_mapping();
            DORIS_CHECK(mapping.file_local_id.has_value());
            FileAggregateRequest::Column column;
            column.projection = LocalColumnIndex::top_level(LocalColumnId(*mapping.file_local_id));
            request->columns.push_back(std::move(column));
        }
        return Status::OK();
    }
    request->columns.reserve(_data_reader.column_mapper->mappings().size());
    for (const auto& mapping : _data_reader.column_mapper->mappings()) {
        DORIS_CHECK(mapping.file_local_id.has_value());
        FileAggregateRequest::Column column;
        column.projection = LocalColumnIndex::top_level(LocalColumnId(*mapping.file_local_id));
        if (!mapping.child_mappings.empty()) {
            RETURN_IF_ERROR(build_aggregate_projection(mapping, &column.projection));
        }
        request->columns.push_back(std::move(column));
    }
    return Status::OK();
}

Status NativeTableReader::_materialize_aggregate_pushdown_rows(
        TPushAggOp::type agg_type, const FileAggregateResult& file_result, Block* block) {
    DORIS_CHECK(agg_type == TPushAggOp::type::MINMAX);
    // MIN/MAX pushdown emits two rows, min first and max second, for each projected column.
    // The upper MIN/MAX aggregate consumes those two rows to produce the final aggregate value.
    DORIS_CHECK(file_result.columns.size() == _data_reader.column_mapper->mappings().size());
    DORIS_CHECK(block->columns() == _data_reader.column_mapper->mappings().size());
    Block file_block;
    file_block.reserve(_data_reader.file_block_layout.size());
    for (const auto& column : _data_reader.file_block_layout) {
        file_block.insert({column.type->create_column(), column.type, column.name});
    }
    for (size_t column_idx = 0; column_idx < file_result.columns.size(); ++column_idx) {
        const auto& result_column = file_result.columns[column_idx];
        if (!result_column.has_min || !result_column.has_max) {
            return Status::NotSupported("Missing min/max aggregate result for column {}",
                                        _projected_columns[column_idx].name);
        }
        bool found_file_column = false;
        for (size_t block_position = 0; block_position < _data_reader.file_block_layout.size();
             ++block_position) {
            if (_data_reader.file_block_layout[block_position].file_column_id ==
                file_result.columns[column_idx].projection.column_id()) {
                found_file_column = true;
                auto column = file_block.get_by_position(block_position)
                                      .type->create_column()
                                      ->assert_mutable();
                RETURN_IF_ERROR(_insert_aggregate_projection_value(
                        file_result.columns[column_idx].projection, result_column.min_value,
                        column.get()));
                RETURN_IF_ERROR(_insert_aggregate_projection_value(
                        file_result.columns[column_idx].projection, result_column.max_value,
                        column.get()));
                file_block.replace_by_position(block_position, std::move(column));
                break;
            }
        }
        DORIS_CHECK(found_file_column);
    }
    for (size_t column_idx = 0; column_idx < _data_reader.column_mapper->mappings().size();
         ++column_idx) {
        ColumnPtr table_column;
        RETURN_IF_ERROR(_materialize_mapping_column(
                _data_reader.column_mapper->mappings()[column_idx], &file_block, 2, &table_column,
                column_idx + 1 == _data_reader.column_mapper->mappings().size()));
        block->replace_by_position(column_idx, std::move(table_column));
    }
    return Status::OK();
}

const ColumnDefinition* NativeTableReader::_find_column_definition(
        const std::vector<ColumnDefinition>& schema, LocalColumnId column_id) {
    for (const auto& field : schema) {
        if (field.file_local_id() == column_id.value()) {
            return &field;
        }
    }
    return nullptr;
}

bool NativeTableReader::_can_push_down_minmax_for_mapping(const ColumnMapping& mapping) {
    if (mapping.child_mappings.empty()) {
        // Direct mappings use a slot-ref projection to materialize the file column. The
        // projection does not transform ordering; casts and other conversions are already
        // represented by a non-trivial mapping and must fall back to row scanning.
        return mapping.is_trivial;
    }
    const auto primitive_type = remove_nullable(mapping.file_type)->get_primitive_type();
    if (primitive_type != TYPE_STRUCT) {
        return false;
    }
    size_t mapped_children = 0;
    const ColumnMapping* mapped_child = nullptr;
    for (const auto& child_mapping : mapping.child_mappings) {
        if (!child_mapping.file_local_id.has_value()) {
            continue;
        }
        ++mapped_children;
        mapped_child = &child_mapping;
    }
    return mapped_children == 1 && mapped_child != nullptr &&
           _can_push_down_minmax_for_mapping(*mapped_child);
}

Status NativeTableReader::build_aggregate_projection(const ColumnMapping& mapping,
                                                     LocalColumnIndex* projection) {
    DORIS_CHECK(projection != nullptr);
    DORIS_CHECK(mapping.file_local_id.has_value());
    *projection = LocalColumnIndex::local(*mapping.file_local_id);
    projection->children.clear();
    projection->mode = ProjectionMode::FULL;
    if (mapping.child_mappings.empty()) {
        return Status::OK();
    }
    projection->mode = ProjectionMode::PARTIAL;
    for (const auto& child_mapping : mapping.child_mappings) {
        if (!child_mapping.file_local_id.has_value()) {
            continue;
        }
        LocalColumnIndex child_projection;
        RETURN_IF_ERROR(build_aggregate_projection(child_mapping, &child_projection));
        projection->children.push_back(std::move(child_projection));
    }
    DORIS_CHECK(projection->children.size() == 1);
    return Status::OK();
}

Status NativeTableReader::_insert_aggregate_projection_value(const LocalColumnIndex& projection,
                                                             const Field& value, IColumn* column) {
    DORIS_CHECK(column != nullptr);
    if (auto* nullable_column = check_and_get_column<ColumnNullable>(*column)) {
        RETURN_IF_ERROR(_insert_aggregate_projection_value(projection, value,
                                                           &nullable_column->get_nested_column()));
        nullable_column->get_null_map_data().push_back(0);
        return Status::OK();
    }
    if (projection.is_full() || projection.children.empty()) {
        column->insert(value);
        return Status::OK();
    }
    auto* struct_column = assert_cast<ColumnStruct*>(column);
    DORIS_CHECK(projection.children.size() == 1);
    const auto& child_projection = projection.children[0];
    DORIS_CHECK(struct_column->get_columns().size() == 1);
    RETURN_IF_ERROR(_insert_aggregate_projection_value(child_projection, value,
                                                       &struct_column->get_column(0)));
    return Status::OK();
}
} // namespace doris::format
