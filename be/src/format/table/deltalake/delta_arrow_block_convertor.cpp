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

#include "format/table/deltalake/delta_arrow_block_convertor.h"

#include <arrow/array/builder_nested.h>
#include <arrow/array/builder_primitive.h>
#include <arrow/type.h>
#include <arrow/util/key_value_metadata.h>
#include <gen_cpp/ExternalTableSchema_types.h>

#include <iterator>
#include <span>

#include "core/block/block.h"
#include "core/column/column_array.h"
#include "core/column/column_const.h"
#include "core/column/column_map.h"
#include "core/column/column_nullable.h"
#include "core/column/column_struct.h"
#include "core/column/column_vector.h"
#include "core/data_type/data_type_array.h"
#include "core/data_type/data_type_map.h"
#include "core/data_type/data_type_nullable.h"
#include "core/data_type/data_type_struct.h"
#include "core/data_type_serde/data_type_datetimev2_serde.h"
#include "core/data_type_serde/data_type_nullable_serde.h"
#include "core/data_type_serde/data_type_timestamptz_serde.h"
#include "core/value/vdatetime_value.h"
#include "format/arrow/arrow_utils.h"
#include "format/parquet/variant_shredding_encoder.h"

namespace doris::deltalake {
namespace {

using schema::external::TFieldPtr;

struct SampleColumn {
    const IColumn* column = nullptr;
    std::span<const uint8_t> nulls;
};

Status arrow_field(const TFieldPtr& ref, bool mapped, const DeltaVariantLayouts& layouts,
                   SampleColumn input, std::shared_ptr<arrow::Field>* out);

// The write schema is pinned by FE. In mapped tables the physical name and id belong to
// each individual field, including list elements and map keys/values.
Status arrow_field(const TFieldPtr& ref, bool mapped, const DeltaVariantLayouts& layouts,
                   SampleColumn input, std::shared_ptr<arrow::Field>* out) {
    if (!ref.field_ptr || !ref.field_ptr->__isset.type) {
        return Status::InvalidArgument("Delta write schema is missing a field or its type");
    }
    const auto& f = *ref.field_ptr;
    std::shared_ptr<arrow::DataType> type;
    ColumnPtr sample;
    NullMap combined_nulls;
    // Mask children of null STRUCT rows as well as the child's own SQL nulls. Their
    // backing column values are defaults and must not influence the inferred layout.
    if (input.column != nullptr &&
        (f.type.type == TPrimitiveType::STRUCT || f.type.type == TPrimitiveType::VARIANT)) {
        sample = input.column->convert_to_full_column_if_const();
        input.column = sample.get();
        if (const auto* nullable = check_and_get_column<ColumnNullable>(*sample)) {
            input.column = &nullable->get_nested_column();
            const auto& map = nullable->get_null_map_data();
            if (input.nulls.empty()) {
                input.nulls = {map.data(), map.size()};
            } else {
                combined_nulls.resize(map.size());
                for (size_t row = 0; row < map.size(); ++row) {
                    combined_nulls[row] = input.nulls[row] | map[row];
                }
                input.nulls = {combined_nulls.data(), combined_nulls.size()};
            }
        }
    }
    switch (f.type.type) {
    case TPrimitiveType::BOOLEAN:
        type = arrow::boolean();
        break;
    case TPrimitiveType::TINYINT:
        type = arrow::int8();
        break;
    case TPrimitiveType::SMALLINT:
        type = arrow::int16();
        break;
    case TPrimitiveType::INT:
        type = arrow::int32();
        break;
    case TPrimitiveType::BIGINT:
        type = arrow::int64();
        break;
    case TPrimitiveType::FLOAT:
        type = arrow::float32();
        break;
    case TPrimitiveType::DOUBLE:
        type = arrow::float64();
        break;
    case TPrimitiveType::DECIMAL32:
    case TPrimitiveType::DECIMAL64:
    case TPrimitiveType::DECIMAL128I: {
        const auto decimal = arrow::Decimal128Type::Make(f.type.precision, f.type.scale);
        if (!decimal.ok() || f.type.scale < 0 || f.type.scale > f.type.precision) {
            return Status::InvalidArgument("Invalid Delta decimal({}, {}) for field '{}'",
                                           f.type.precision, f.type.scale, f.name);
        }
        type = *decimal;
        break;
    }
    case TPrimitiveType::CHAR:
    case TPrimitiveType::VARCHAR:
    case TPrimitiveType::STRING:
        type = arrow::utf8();
        break;
    case TPrimitiveType::VARBINARY:
        type = arrow::binary();
        break;
    case TPrimitiveType::DATE:
    case TPrimitiveType::DATEV2:
        type = arrow::date32();
        break;
    case TPrimitiveType::DATETIME:
    case TPrimitiveType::DATETIMEV2:
    case TPrimitiveType::TIMESTAMPTZ:
        type = arrow::timestamp(arrow::TimeUnit::MICRO,
                                f.timestamp_is_adjusted_to_utc ? "UTC" : "");
        break;
    case TPrimitiveType::VARIANT:
        if (auto explicit_layout = layouts.find(&f); explicit_layout != layouts.end()) {
            type = explicit_layout->second;
        } else if (input.column != nullptr) {
            RETURN_IF_ERROR(ParquetVariantShreddingEncoder::infer_schema(*input.column, input.nulls,
                                                                         &type));
        }
        // Delta supplies the logical type. Spark 4.0 cannot read the Parquet VARIANT
        // annotation, even for a two-field metadata/value group.
        if (!type) {
            type = arrow::struct_({arrow::field("metadata", arrow::binary(), false),
                                   arrow::field("value", arrow::binary(), false)});
        }
        break;
    case TPrimitiveType::STRUCT: {
        arrow::FieldVector children;
        const auto& fields = f.nestedField.struct_field.fields;
        const ColumnStruct* source = nullptr;
        if (input.column != nullptr) {
            source = check_and_get_column<ColumnStruct>(*input.column);
            if (source == nullptr || source->tuple_size() != fields.size()) {
                return Status::InvalidArgument("Invalid sample for Delta struct '{}'", f.name);
            }
        }
        children.reserve(fields.size());
        for (size_t i = 0; i < fields.size(); ++i) {
            RETURN_IF_ERROR(
                    arrow_field(fields[i], mapped, layouts,
                                {source == nullptr ? nullptr : &source->get_column(i), input.nulls},
                                &children.emplace_back()));
        }
        type = arrow::struct_(std::move(children));
        break;
    }
    case TPrimitiveType::ARRAY: {
        std::shared_ptr<arrow::Field> item;
        RETURN_IF_ERROR(
                arrow_field(f.nestedField.array_field.item_field, mapped, layouts, {}, &item));
        type = arrow::list(item);
        break;
    }
    case TPrimitiveType::MAP: {
        std::shared_ptr<arrow::Field> key, value;
        RETURN_IF_ERROR(arrow_field(f.nestedField.map_field.key_field, mapped, layouts, {}, &key));
        RETURN_IF_ERROR(
                arrow_field(f.nestedField.map_field.value_field, mapped, layouts, {}, &value));
        type = std::make_shared<arrow::MapType>(key->WithNullable(false), value);
        break;
    }
    default:
        return Status::NotSupported("Unsupported Delta write type {} for '{}'", f.type.type,
                                    f.name);
    }
    std::shared_ptr<arrow::KeyValueMetadata> metadata;
    if (mapped) {
        if (!f.__isset.id) {
            return Status::InvalidArgument("Delta column mapping requires a field id for '{}'",
                                           f.name);
        }
        metadata = arrow::KeyValueMetadata::Make({"PARQUET:field_id"}, {std::to_string(f.id)});
    }
    if (f.type.type == TPrimitiveType::VARIANT) {
        if (!metadata) {
            metadata = std::make_shared<arrow::KeyValueMetadata>();
        }
        metadata->Append(DeltaArrowBlockConvertor::VARIANT_KEY, "true");
    }
    *out = arrow::field(f.name, std::move(type), f.is_optional, std::move(metadata));
    return Status::OK();
}

bool matches_scalar(const IDataType& type, const arrow::DataType& target) {
    PrimitiveType p = type.get_primitive_type();
    switch (target.id()) {
    case arrow::Type::BOOL:
        return p == TYPE_BOOLEAN;
    case arrow::Type::INT8:
        return p == TYPE_TINYINT;
    case arrow::Type::INT16:
        return p == TYPE_SMALLINT;
    case arrow::Type::INT32:
        return p == TYPE_INT;
    case arrow::Type::INT64:
        return p == TYPE_BIGINT;
    case arrow::Type::FLOAT:
        return p == TYPE_FLOAT;
    case arrow::Type::DOUBLE:
        return p == TYPE_DOUBLE;
    case arrow::Type::DECIMAL128: {
        const auto& decimal = static_cast<const arrow::Decimal128Type&>(target);
        return (p == TYPE_DECIMAL32 || p == TYPE_DECIMAL64 || p == TYPE_DECIMAL128I) &&
               type.get_scale() == decimal.scale() && type.get_precision() <= decimal.precision();
    }
    case arrow::Type::STRING:
    case arrow::Type::LARGE_STRING:
        return is_string_type(p);
    case arrow::Type::BINARY:
    case arrow::Type::LARGE_BINARY:
        return p == TYPE_VARBINARY || is_string_type(p);
    case arrow::Type::DATE32:
        return p == TYPE_DATEV2;
    default:
        return false;
    }
}

Status write_values(const DataTypePtr& input_type, const DataTypeSerDe& serde, const IColumn& input,
                    const NullMap* nulls, const std::shared_ptr<arrow::Field>& field,
                    arrow::ArrayBuilder* builder, int64_t start, int64_t end,
                    const cctz::time_zone& tz) {
    if (const auto* constant = check_and_get_column<ColumnConst>(input)) {
        for (int64_t i = start; i < end; ++i) {
            RETURN_IF_ERROR(write_values(input_type, serde, constant->get_data_column(), nullptr,
                                         field, builder, 0, 1, tz));
        }
        return Status::OK();
    }
    if (const auto* nullable = check_and_get_column<ColumnNullable>(input)) {
        // A materialized partition column may acquire a null map during empty-string
        // normalization even when the input expression was declared non-nullable.
        const auto& nested_serde =
                input_type->is_nullable()
                        ? *assert_cast<const DataTypeNullableSerDe&>(serde).get_nested_serde()
                        : serde;
        return write_values(remove_nullable(input_type), nested_serde,
                            nullable->get_nested_column(), &nullable->get_null_map_data(), field,
                            builder, start, end, tz);
    }
    const auto& target = *field->type();
    const auto p = input_type->get_primitive_type();
    if (target.id() == arrow::Type::TIMESTAMP) {
        // Both physical Doris timestamps can have precision 0..6. Delta stores microseconds
        // at every precision, regardless of the unit chosen for Doris' ordinary Arrow output.
        if (p == TYPE_DATETIMEV2) {
            return DataTypeDateTimeV2SerDe(6).write_column_to_arrow(input, nulls, builder, start,
                                                                    end, tz);
        }
        if (p == TYPE_TIMESTAMPTZ &&
            !static_cast<const arrow::TimestampType&>(target).timezone().empty()) {
            return DataTypeTimeStampTzSerDe(6).write_column_to_arrow(input, nulls, builder, start,
                                                                     end, tz);
        }
    }
    if (target.id() == arrow::Type::DATE32 && p == TYPE_DATE) {
        const auto& column = assert_cast<const ColumnDate&>(input);
        auto& dates = assert_cast<arrow::Date32Builder&>(*builder);
        for (auto i = start; i < end; ++i) {
            const auto status =
                    nulls != nullptr && (*nulls)[i]
                            ? dates.AppendNull()
                            : dates.Append(column.get_data()[i].daynr() - calc_daynr(1970, 1, 1));
            RETURN_IF_ERROR(to_doris_status(status));
        }
        return Status::OK();
    }
    // The marker distinguishes Variant storage from a user struct with the same fields.
    if (field->metadata() && field->metadata()->Contains(DeltaArrowBlockConvertor::VARIANT_KEY)) {
        if (p != TYPE_VARIANT) {
            return Status::InvalidArgument("Expected Variant input for Delta field '{}'",
                                           field->name());
        }
        // Only shredded layouts have a third (typed_value) child.
        if (target.num_fields() == 2) {
            return serde.write_column_to_arrow(input, nulls, builder, start, end, tz);
        }
        const std::span<const uint8_t> sql_nulls =
                nulls == nullptr ? std::span<const uint8_t> {}
                                 : std::span(nulls->data(), nulls->size());
        return ParquetVariantShreddingEncoder::append(input, sql_nulls, start, end,
                                                      assert_cast<arrow::StructBuilder&>(*builder));
    }
    if (matches_scalar(*input_type, target)) {
        return serde.write_column_to_arrow(input, nulls, builder, start, end, tz);
    }
    if (target.id() == arrow::Type::STRUCT && p == TYPE_STRUCT) {
        const auto& col = assert_cast<const ColumnStruct&>(input);
        const auto& type = assert_cast<const DataTypeStruct&>(*input_type);
        auto& dest = assert_cast<arrow::StructBuilder&>(*builder);
        if (type.get_elements().size() != static_cast<size_t>(target.num_fields())) {
            return Status::InvalidArgument(
                    "Delta struct '{}' has a different number of fields than the input",
                    field->name());
        }
        const auto children = serde.get_nested_serdes();
        for (auto row = start; row < end; ++row) {
            if (nulls != nullptr && (*nulls)[row]) {
                RETURN_IF_ERROR(to_doris_status(dest.AppendNull()));
                continue;
            }
            RETURN_IF_ERROR(to_doris_status(dest.Append()));
            for (int i = 0; i < target.num_fields(); ++i) {
                RETURN_IF_ERROR(write_values(type.get_element(i), *children[i], col.get_column(i),
                                             nullptr, target.field(i), dest.field_builder(i), row,
                                             row + 1, tz));
            }
        }
        return Status::OK();
    }
    if (target.id() == arrow::Type::LIST && p == TYPE_ARRAY) {
        const auto& col = assert_cast<const ColumnArray&>(input);
        const auto& type = assert_cast<const DataTypeArray&>(*input_type);
        auto& dest = assert_cast<arrow::ListBuilder&>(*builder);
        const auto child = type.get_nested_type();
        const auto children = serde.get_nested_serdes();
        for (auto row = start; row < end; ++row) {
            if (nulls != nullptr && (*nulls)[row]) {
                RETURN_IF_ERROR(to_doris_status(dest.AppendNull()));
            } else {
                RETURN_IF_ERROR(to_doris_status(dest.Append()));
                RETURN_IF_ERROR(write_values(child, *children[0], col.get_data(), nullptr,
                                             target.field(0), dest.value_builder(),
                                             col.offset_at(row), col.get_offsets()[row], tz));
            }
        }
        return Status::OK();
    }
    if (target.id() == arrow::Type::MAP && p == TYPE_MAP) {
        const auto& col = assert_cast<const ColumnMap&>(input);
        const auto& type = assert_cast<const DataTypeMap&>(*input_type);
        const auto& map = static_cast<const arrow::MapType&>(target);
        auto& dest = assert_cast<arrow::MapBuilder&>(*builder);
        const auto children = serde.get_nested_serdes();
        for (auto row = start; row < end; ++row) {
            if (nulls != nullptr && (*nulls)[row]) {
                RETURN_IF_ERROR(to_doris_status(dest.AppendNull()));
            } else {
                RETURN_IF_ERROR(to_doris_status(dest.Append()));
                auto first = col.offset_at(row);
                auto last = col.get_offsets()[row];
                RETURN_IF_ERROR(write_values(type.get_key_type(), *children[0], col.get_keys(),
                                             nullptr, map.key_field(), dest.key_builder(), first,
                                             last, tz));
                RETURN_IF_ERROR(write_values(type.get_value_type(), *children[1], col.get_values(),
                                             nullptr, map.item_field(), dest.item_builder(), first,
                                             last, tz));
            }
        }
        return Status::OK();
    }
    return Status::InvalidArgument("Cannot write Doris type {} to Delta field {}",
                                   input_type->get_name(), field->ToString());
}
void collect_variant_fields(const std::vector<TFieldPtr>& fields, const std::string& parent,
                            std::multimap<std::string, const schema::external::TField*>& out) {
    for (const auto& item : fields) {
        const auto& field = *item.field_ptr;
        const auto path = parent.empty() ? field.name : parent + "." + field.name;
        if (field.type.type == TPrimitiveType::VARIANT) {
            out.emplace(path, &field);
        } else if (field.type.type == TPrimitiveType::STRUCT) {
            collect_variant_fields(field.nestedField.struct_field.fields, path, out);
        }
    }
}

} // namespace

Status DeltaArrowBlockConvertor::resolve_shredding_layouts(
        const schema::external::TSchema& schema,
        const std::map<std::string, std::string>& descriptions, DeltaVariantLayouts* layouts,
        bool* needs_sample) {
    std::multimap<std::string, const schema::external::TField*> candidates;
    collect_variant_fields(schema.root_field.fields, "", candidates);
    for (const auto& [path, description] : descriptions) {
        auto [first, last] = candidates.equal_range(path);
        if (first == last || std::next(first) != last) {
            return Status::InvalidArgument(
                    "Expected a unique Delta Variant field for shredding path '{}'", path);
        }
        RETURN_IF_ERROR(ParquetVariantShreddingEncoder::parse_schema(description,
                                                                     &(*layouts)[first->second]));
    }
    *needs_sample = layouts->size() < candidates.size();
    return Status::OK();
}

Status DeltaArrowBlockConvertor::init() {
    arrow::FieldVector fields;
    const auto& inputs = _schema.root_field.fields;
    if (_sample != nullptr && _sample->columns() != inputs.size()) {
        return Status::InvalidArgument("Delta Variant sample does not match the file schema");
    }
    fields.reserve(inputs.size());
    for (size_t i = 0; i < inputs.size(); ++i) {
        const IColumn* column =
                _sample == nullptr ? nullptr : _sample->get_by_position(i).column.get();
        RETURN_IF_ERROR(arrow_field(inputs[i], _mode != TDeltaLakeColumnMappingMode::NONE, _layouts,
                                    {column, {}}, &fields.emplace_back()));
    }
    _sample = nullptr;
    _arrow_schema = arrow::schema(std::move(fields));
    return Status::OK();
}

Status DeltaArrowBlockConvertor::write_column(const DataTypePtr& type, const DataTypeSerDe& serde,
                                              const IColumn& column, const NullMap* null_map,
                                              const std::shared_ptr<arrow::Field>& field,
                                              arrow::ArrayBuilder* builder, int64_t start,
                                              int64_t end, const cctz::time_zone& timezone) const {
    return write_values(type, serde, column, null_map, field, builder, start, end, timezone);
}
} // namespace doris::deltalake
