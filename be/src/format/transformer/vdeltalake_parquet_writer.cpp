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

#include "format/transformer/vdeltalake_parquet_writer.h"

#include <arrow/type.h>
#include <arrow/util/decimal.h>
#include <arrow/util/key_value_metadata.h>
#include <parquet/api/reader.h>
#include <parquet/arrow/schema.h>
#include <unicode/utf8.h>

#include <algorithm>
#include <chrono>
#include <cmath>
#include <optional>

#include "core/block/block.h"
#include "core/column/column_const.h"
#include "core/column/column_nullable.h"
#include "core/column/column_struct.h"
#include "core/column/column_vector.h"
#include "format/table/parquet_utils.h"
#include "runtime/exec_env.h"

namespace doris {
namespace {

// Delta statistics describe logical rows. A physical NaN under a NULL struct does not belong to one.
bool delta_contains_nan(const Block& block, const DorisVector<size_t>& ordinals) {
    struct Mask {
        const NullMap* nulls;
        bool constant;
    };
    DorisVector<Mask> masks;
    bool constant = false;
    auto unwrap = [&](const IColumn* column) {
        if (const auto* value = check_and_get_column<ColumnConst>(column)) {
            constant = true;
            column = &value->get_data_column();
        }
        if (const auto* nullable = check_and_get_column<ColumnNullable>(column)) {
            masks.push_back({&nullable->get_null_map_data(), constant});
            column = &nullable->get_nested_column();
        }
        return column;
    };
    const IColumn* column = unwrap(block.get_by_position(ordinals.front()).column.get());
    for (size_t i = 1; i < ordinals.size(); ++i) {
        column = unwrap(&assert_cast<const ColumnStruct&>(*column).get_column(ordinals[i]));
    }
    auto contains_nan = [&](const auto& values) {
        if (constant && !std::isnan(values[0])) {
            return false;
        }
        const size_t rows = block.rows();
        for (size_t row = 0; row < rows; ++row) {
            if (std::isnan(values[constant ? 0 : row]) &&
                std::none_of(masks.begin(), masks.end(), [&](const Mask& mask) {
                    return (*mask.nulls)[mask.constant ? 0 : row] != 0;
                })) {
                return true;
            }
        }
        return false;
    };
    if (const auto* floats = check_and_get_column<ColumnFloat32>(column)) {
        return contains_nan(floats->get_data());
    }
    return contains_nan(assert_cast<const ColumnFloat64&>(*column).get_data());
}

// A truncated lower bound is a prefix. A truncated upper bound must exceed the whole input:
// "ab<U+10FFFF>x" at three characters becomes "ac", not "ab<U+10FFFF>".
std::optional<std::string> delta_string_bound(std::string_view bytes, int limit, bool lower) {
    // A zero prefix cannot bound a nonempty value; Spark omits both bounds in this case.
    if (limit == 0 && !bytes.empty()) {
        return std::nullopt;
    }
    const auto size = static_cast<int64_t>(bytes.size());
    int64_t end = 0;
    int64_t carry_pos = 0;
    UChar32 carry = -1;
    for (int n = 0; n < limit && end < size; ++n) {
        const auto start = end;
        UChar32 cp;
        U8_NEXT(bytes.data(), end, size, cp);
        if (cp < 0) {
            return std::nullopt;
        }
        if (cp < 0x10FFFF) {
            carry_pos = start;
            carry = cp;
        }
    }
    if (end == size || lower) {
        return std::string(bytes.substr(0, end));
    }
    if (carry < 0) {
        return std::nullopt;
    }
    UChar32 next = carry == 0xD7FF ? 0xE000 : carry + 1;
    uint8_t encoded[U8_MAX_LENGTH];
    int length = 0;
    U8_APPEND_UNSAFE(encoded, length, next);
    return std::string(bytes.substr(0, carry_pos))
            .append(reinterpret_cast<const char*>(encoded), length);
}

template <class Statistics>
auto delta_endpoint(const ::parquet::Statistics& stats, bool lower) {
    const auto& values = static_cast<const Statistics&>(stats);
    return lower ? values.min() : values.max();
}

template <typename T>
std::string delta_float_bound(T value, bool lower) {
    if (value == 0) {
        // A Parquet writer may normalize both zeros. Span both signs even in a file containing one.
        return lower ? "-0.0" : "0.0";
    }
    if (std::isinf(value)) {
        return value < 0 ? "-Infinity" : "Infinity";
    }
    return fmt::format("{}", value);
}

std::string delta_decimal_bound(const arrow::Decimal128& value, int scale) {
    std::string text = value.ToIntegerString();
    if (scale == 0) {
        return text;
    }
    size_t start = text.front() == '-' ? 1 : 0;
    size_t digits = text.size() - start;
    if (digits <= static_cast<size_t>(scale)) {
        text.insert(start, scale + 1 - digits, '0');
    }
    text.insert(text.size() - scale, 1, '.');
    return text;
}

std::optional<std::string> delta_bound(const ::parquet::Statistics& stats, bool lower,
                                       int string_limit) {
    const auto* descr = stats.descr();
    const auto& logical = descr->logical_type();
    switch (stats.physical_type()) {
    case ::parquet::Type::BOOLEAN:
        return delta_endpoint<::parquet::BoolStatistics>(stats, lower) ? "true" : "false";
    case ::parquet::Type::INT32: {
        auto value = delta_endpoint<::parquet::Int32Statistics>(stats, lower);
        if (logical->is_date()) {
            return cctz::format(
                    "%Y-%m-%d",
                    cctz::time_point<cctz::seconds>(cctz::seconds(int64_t(value) * 86400)),
                    cctz::utc_time_zone());
        }
        if (logical->is_decimal()) {
            return delta_decimal_bound(arrow::Decimal128(value), descr->type_scale());
        }
        return std::to_string(value);
    }
    case ::parquet::Type::INT64: {
        auto value = delta_endpoint<::parquet::Int64Statistics>(stats, lower);
        if (logical->is_timestamp()) {
            const auto& ts = assert_cast<const ::parquet::TimestampLogicalType&>(*logical);
            const auto time =
                    cctz::time_point<std::chrono::microseconds>(std::chrono::microseconds(value));
            return cctz::format(
                    ts.is_adjusted_to_utc() ? "%Y-%m-%dT%H:%M:%E6SZ" : "%Y-%m-%dT%H:%M:%E6S", time,
                    cctz::utc_time_zone());
        }
        if (logical->is_decimal()) {
            return delta_decimal_bound(arrow::Decimal128(value), descr->type_scale());
        }
        return std::to_string(value);
    }
    case ::parquet::Type::FIXED_LEN_BYTE_ARRAY: {
        if (!logical->is_decimal()) {
            return std::nullopt;
        }
        auto bytes = delta_endpoint<::parquet::FLBAStatistics>(stats, lower);
        auto value = arrow::Decimal128::FromBigEndian(bytes.ptr, descr->type_length());
        DORIS_CHECK(value.ok());
        return delta_decimal_bound(*value, descr->type_scale());
    }
    case ::parquet::Type::FLOAT:
        return delta_float_bound(delta_endpoint<::parquet::FloatStatistics>(stats, lower), lower);
    case ::parquet::Type::DOUBLE:
        return delta_float_bound(delta_endpoint<::parquet::DoubleStatistics>(stats, lower), lower);
    case ::parquet::Type::BYTE_ARRAY: {
        if (!logical->is_string()) {
            return std::nullopt;
        }
        auto value = delta_endpoint<::parquet::ByteArrayStatistics>(stats, lower);
        return delta_string_bound(static_cast<std::string_view>(value), string_limit, lower);
    }
    default:
        return std::nullopt;
    }
}

bool is_shredded_variant(const arrow::Field& field) {
    return field.metadata() &&
           field.metadata()->Contains(deltalake::DeltaArrowBlockConvertor::SHREDDED_VARIANT_KEY);
}

bool has_shredded_variant(const arrow::FieldVector& fields) {
    return std::ranges::any_of(fields, [](const auto& field) {
        return is_shredded_variant(*field) || (field->type()->id() == arrow::Type::STRUCT &&
                                               has_shredded_variant(field->type()->fields()));
    });
}

std::shared_ptr<::parquet::schema::GroupNode> annotate_variants(
        const ::parquet::schema::GroupNode& group, const arrow::FieldVector& fields,
        bool variant = false) {
    ::parquet::schema::NodeVector children;
    children.reserve(group.field_count());
    for (int i = 0; i < group.field_count(); ++i) {
        auto child = group.field(i);
        if (!variant && fields[i]->type()->id() == arrow::Type::STRUCT) {
            const auto& nested = static_cast<const ::parquet::schema::GroupNode&>(*child);
            if (is_shredded_variant(*fields[i])) {
                child = annotate_variants(nested, {}, true);
            } else if (has_shredded_variant(fields[i]->type()->fields())) {
                child = annotate_variants(nested, fields[i]->type()->fields());
            }
        }
        children.emplace_back(std::move(child));
    }
    // GroupNode has one parent pointer per child. The old descriptor is used only to
    // build this replacement tree and discarded before opening the writer.
    if (variant) {
        return std::static_pointer_cast<::parquet::schema::GroupNode>(
                ::parquet::schema::GroupNode::Make(group.name(), group.repetition(), children,
                                                   ::parquet::LogicalType::Variant(),
                                                   group.field_id()));
    }
    return std::static_pointer_cast<::parquet::schema::GroupNode>(
            ::parquet::schema::GroupNode::Make(group.name(), group.repetition(), children,
                                               group.converted_type(), group.field_id()));
}

} // namespace

VDeltaLakeParquetWriter::VDeltaLakeParquetWriter(RuntimeState* state, io::FileWriter* file_writer,
                                                 const VExprContextSPtrs& output_vexpr_ctxs,
                                                 const ParquetFileOptions& parquet_options,
                                                 const schema::external::TSchema& file_schema,
                                                 const TDeltaLakeTableSink& sink)
        : VParquetWriter(state, file_writer, output_vexpr_ctxs, std::vector<std::string> {}, false,
                         parquet_options),
          _file_schema(file_schema),
          _sink(sink) {}

void VDeltaLakeParquetWriter::_bind_float_leaves(const schema::external::TStructField& fields,
                                                 const std::string& prefix,
                                                 DorisVector<size_t>& ordinals) {
    for (size_t i = 0; i < fields.fields.size(); ++i) {
        const auto& field = *fields.fields[i].field_ptr;
        const auto path = prefix.empty() ? field.name : prefix + "." + field.name;
        ordinals.push_back(i);
        if (field.type.type == TPrimitiveType::STRUCT) {
            _bind_float_leaves(field.nestedField.struct_field, path, ordinals);
        } else if ((field.type.type == TPrimitiveType::FLOAT ||
                    field.type.type == TPrimitiveType::DOUBLE) &&
                   _min_max_paths.contains(path)) {
            _float_leaves.emplace(path, FloatLeaf {ordinals});
        }
        ordinals.pop_back();
    }
}

Status VDeltaLakeParquetWriter::open() {
    if (_sink.__isset.stats_string_prefix_length && _sink.stats_string_prefix_length < 0) {
        return Status::InvalidArgument("Negative Delta statistics string prefix length");
    }
    if (_sink.enable_variant_shredding) {
        RETURN_IF_ERROR(deltalake::DeltaArrowBlockConvertor::resolve_shredding_layouts(
                _file_schema, _sink.variant_shredding_schemas, &_variant_layouts, &_needs_sample));
    }
    if (!_needs_sample) {
        RETURN_IF_ERROR(VParquetWriter::open());
    }
    if (_sink.collect_column_stats) {
        _null_count_paths.insert(_sink.stats_null_count_paths.begin(),
                                 _sink.stats_null_count_paths.end());
        _min_max_paths.insert(_sink.stats_min_max_paths.begin(), _sink.stats_min_max_paths.end());
        DorisVector<size_t> ordinals;
        _bind_float_leaves(_file_schema.root_field, "", ordinals);
    }
    return Status::OK();
}

Status VDeltaLakeParquetWriter::write(const Block& block) {
    if (block.rows() == 0) {
        return Status::OK();
    }
    if (_needs_sample) {
        _needs_sample = false;
        _sample = &block;
        const auto status = VParquetWriter::open();
        _sample = nullptr;
        RETURN_IF_ERROR(status);
    }
    RETURN_IF_ERROR(VParquetWriter::write(block));
    for (auto& [path, leaf] : _float_leaves) {
        if (!leaf.has_nan) {
            leaf.has_nan = delta_contains_nan(block, leaf.ordinals);
        }
    }
    return Status::OK();
}

Status VDeltaLakeParquetWriter::close() {
    if (_needs_sample) {
        // If the file never received a nonempty block there is no inferred layout.
        _needs_sample = false;
        _variant_layouts.clear();
        RETURN_IF_ERROR(VParquetWriter::open());
    }
    return VParquetWriter::close();
}

arrow::Status VDeltaLakeParquetWriter::_open_file_writer() {
    auto schema = _arrow_block_convertor->arrow_schema();
    if (!has_shredded_variant(schema->fields())) {
        return VParquetWriter::_open_file_writer();
    }
    // Variant exact decimals use INT32/INT64 for decimal4/decimal8 and fixed bytes
    // for decimal16. The same storage choice is legal for ordinary Delta decimals.
    auto properties = ::parquet::WriterProperties::Builder(*_parquet_writer_properties)
                              .enable_store_decimal_as_integer()
                              ->build();
    std::shared_ptr<::parquet::SchemaDescriptor> descriptor;
    ARROW_RETURN_NOT_OK(::parquet::arrow::ToParquetSchema(schema.get(), *properties,
                                                          *_arrow_properties, &descriptor));
    try {
        auto group = annotate_variants(*descriptor->group_node(), schema->fields());
        descriptor.reset();
        // The physical schema carries VARIANT(1). The three-field Arrow storage type
        // cannot use Arrow's unshredded extension, so omit the plain struct ARROW:schema.
        return ::parquet::arrow::FileWriter::Make(
                ExecEnv::GetInstance()->arrow_memory_pool(),
                ::parquet::ParquetFileWriter::Open(_outstream, std::move(group), properties),
                std::move(schema), _arrow_properties, &_writer);
    } catch (const ::parquet::ParquetException& e) {
        return arrow::Status::IOError(e.what());
    }
}

std::unique_ptr<ArrowBlockConvertor> VDeltaLakeParquetWriter::_create_arrow_block_convertor(
        DataTypes, std::vector<std::string>, const std::string&, const cctz::time_zone& timezone,
        bool) const {
    return std::make_unique<deltalake::DeltaArrowBlockConvertor>(
            _file_schema, _sink.column_mapping_mode, timezone, _variant_layouts, _sample);
}

Status VDeltaLakeParquetWriter::collect_file_statistics_after_close(TDeltaLakeColumnStats* stats,
                                                                    int64_t* row_count) {
    auto metadata = _file_metadata();
    if (metadata == nullptr) {
        return Status::InternalError("Delta Parquet footer is unavailable before close");
    }
    *row_count = metadata->num_rows();
    *stats = TDeltaLakeColumnStats {};
    if (!_sink.collect_column_stats) {
        return Status::OK();
    }
    int string_limit =
            _sink.__isset.stats_string_prefix_length ? _sink.stats_string_prefix_length : 32;
    Paths visited;
    for (int col = 0; col < metadata->num_columns(); ++col) {
        const auto* descriptor = metadata->schema()->Column(col);
        // Repeated leaves describe array/map entries rather than logical rows.
        if (descriptor->max_repetition_level() != 0) {
            continue;
        }
        const auto& node = descriptor->schema_node();
        const auto* parent = node->parent();
        const ::parquet::schema::Node* variant = parent;
        while (variant != nullptr && !variant->logical_type()->is_variant()) {
            variant = variant->parent();
        }
        // Only metadata's definition levels describe the logical Variant's SQL nulls.
        if (variant != nullptr && (variant != parent || node->name() != "metadata")) {
            continue;
        }
        const std::string path = (variant ? variant->path() : descriptor->path())->ToDotString();
        bool count = _null_count_paths.contains(path);
        const auto leaf = _float_leaves.find(path);
        bool bounds = !variant && _min_max_paths.contains(path) &&
                      (leaf == _float_leaves.end() || !leaf->second.has_nan);
        if (!_null_count_paths.contains(path) && !_min_max_paths.contains(path)) {
            continue;
        }
        // A logical "a.b" and the field b inside struct a have the same wire key. Emitting
        // either leaf's statistics for both would make pruning unsafe.
        if (!visited.insert(path).second) {
            stats->null_counts.erase(path);
            stats->min_values.erase(path);
            stats->max_values.erase(path);
            continue;
        }
        if (!bounds && !count) {
            continue;
        }
        int64_t nulls = 0;
        std::shared_ptr<::parquet::Statistics> merged;
        for (int rg = 0; rg < metadata->num_row_groups(); ++rg) {
            auto group = metadata->RowGroup(rg);
            if (group->num_rows() == 0) {
                continue;
            }
            auto chunk = group->ColumnChunk(col);
            if (!chunk->is_stats_set()) {
                count = bounds = false;
                break;
            }
            auto values = chunk->statistics();
            if (values->HasNullCount()) {
                nulls += values->null_count();
            } else {
                count = false;
            }
            if (!bounds) {
                continue;
            }
            if (!values->HasMinMax()) {
                // Only a group proven all NULL can contribute no range without invalidating it.
                bounds = values->HasNullCount() && values->null_count() == group->num_rows();
            } else if (merged) {
                parquet_utils::merge_stats(merged, values);
            } else {
                merged = std::move(values);
            }
        }
        if (count) {
            stats->null_counts[path] = nulls;
        }
        if (bounds && merged) {
            if (auto min = delta_bound(*merged, true, string_limit)) {
                stats->min_values[path] = std::move(*min);
            }
            if (auto max = delta_bound(*merged, false, string_limit)) {
                stats->max_values[path] = std::move(*max);
            }
        }
    }
    stats->__isset.null_counts = !stats->null_counts.empty();
    stats->__isset.min_values = !stats->min_values.empty();
    stats->__isset.max_values = !stats->max_values.empty();
    return Status::OK();
}

} // namespace doris
