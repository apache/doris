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

#include "format/parquet/variant_shredding_encoder.h"

#include <arrow/array/builder_binary.h>
#include <arrow/array/builder_decimal.h>
#include <arrow/array/builder_nested.h>
#include <arrow/array/builder_primitive.h>
#include <arrow/type.h>
#include <arrow/util/decimal.h>
#include <rapidjson/document.h>

#include <algorithm>
#include <cctype>
#include <charconv>
#include <limits>
#include <map>
#include <optional>
#include <string>
#include <vector>

#include "core/column/variant_v2/column_variant_v2.h"
#include "core/custom_allocator.h"
#include "core/value/variant/variant_batch_builder.h"
#include "format/arrow/arrow_utils.h"

namespace doris {
namespace {

constexpr int MAX_OBJECT_LEVELS = 8;

std::shared_ptr<arrow::DataType> variant_type(std::shared_ptr<arrow::DataType> object) {
    return arrow::struct_({arrow::field("metadata", arrow::binary(), false),
                           arrow::field("value", arrow::binary()),
                           arrow::field("typed_value", std::move(object))});
}

std::shared_ptr<arrow::Field> object_field(std::string name,
                                           std::shared_ptr<arrow::DataType> typed) {
    return arrow::field(std::move(name),
                        arrow::struct_({arrow::field("value", arrow::binary()),
                                        arrow::field("typed_value", std::move(typed))}),
                        false);
}

void skip_space(std::string_view& input) {
    input.remove_prefix(std::min(input.find_first_not_of(" \t\r\n"), input.size()));
}

bool parse_int(std::string_view input, int* value) {
    skip_space(input);
    input = input.substr(0, input.find_last_not_of(" \t\r\n") + 1);
    auto [end, error] = std::from_chars(input.data(), input.data() + input.size(), *value);
    return error == std::errc() && end == input.data() + input.size();
}

std::string lower_case(std::string_view text) {
    std::string lower(text);
    std::ranges::transform(text, lower.begin(),
                           [](unsigned char c) { return static_cast<char>(std::tolower(c)); });
    return lower;
}

std::shared_ptr<arrow::DataType> parse_scalar(std::string_view text) {
    const auto normalized = lower_case(text);
    const std::string_view name = normalized;
    static const std::map<std::string_view, std::shared_ptr<arrow::DataType>> types {
            {"boolean", arrow::boolean()},
            {"int8", arrow::int8()},
            {"int16", arrow::int16()},
            {"int32", arrow::int32()},
            {"int64", arrow::int64()},
            {"tinyint", arrow::int8()},
            {"smallint", arrow::int16()},
            {"int", arrow::int32()},
            {"bigint", arrow::int64()},
            {"float", arrow::float32()},
            {"double", arrow::float64()},
            {"date", arrow::date32()},
            {"string", arrow::utf8()},
            {"binary", arrow::binary()},
            {"timestamp", arrow::timestamp(arrow::TimeUnit::MICRO, "UTC")},
            {"timestamp_ntz", arrow::timestamp(arrow::TimeUnit::MICRO)}};
    if (auto found = types.find(name); found != types.end()) {
        return found->second;
    }
    if (name.starts_with("decimal(") && name.ends_with(')')) {
        const auto args = name.substr(8, name.size() - 9);
        const auto comma = args.find(',');
        int precision = 0;
        int scale = 0;
        if (comma != std::string_view::npos && parse_int(args.substr(0, comma), &precision) &&
            parse_int(args.substr(comma + 1), &scale) && precision > 0 && precision <= 38 &&
            scale >= 0 && scale <= precision) {
            return arrow::decimal128(precision, scale);
        }
    }
    return nullptr;
}

Status parse_object(const rapidjson::Value& object, int depth,
                    std::shared_ptr<arrow::DataType>* out) {
    if (!object.IsObject() || object.ObjectEmpty() || depth > MAX_OBJECT_LEVELS) {
        return Status::InvalidArgument(
                "Expected a nonempty Variant shredding object within {} levels", MAX_OBJECT_LEVELS);
    }
    std::map<std::string, std::shared_ptr<arrow::DataType>> fields;
    for (auto member = object.MemberBegin(); member != object.MemberEnd(); ++member) {
        std::string key(member->name.GetString(), member->name.GetStringLength());
        std::shared_ptr<arrow::DataType> type;
        if (member->value.IsObject()) {
            RETURN_IF_ERROR(parse_object(member->value, depth + 1, &type));
        } else if (member->value.IsString()) {
            type = parse_scalar({member->value.GetString(), member->value.GetStringLength()});
        }
        if (key.empty() || !type || !fields.emplace(key, std::move(type)).second) {
            return Status::InvalidArgument("Invalid or duplicate Variant shredding field '{}'",
                                           key);
        }
    }
    arrow::FieldVector children;
    for (auto& [name, type] : fields) {
        children.emplace_back(object_field(name, std::move(type)));
    }
    *out = arrow::struct_(std::move(children));
    return Status::OK();
}

// The DDL spelling is useful for callers that already model Parquet types as
// struct<name:type,...>. JSON remains available for keys containing punctuation.
class StructLayoutParser {
public:
    explicit StructLayoutParser(std::string_view text) : _remaining(text) {}

    std::shared_ptr<arrow::DataType> parse() {
        if (lower_case(identifier()) != "struct") {
            return nullptr;
        }
        auto result = object(1);
        skip_space(_remaining);
        return _remaining.empty() ? result : nullptr;
    }

private:
    std::string_view identifier() {
        skip_space(_remaining);
        size_t size = 0;
        while (size < _remaining.size()) {
            const auto c = static_cast<unsigned char>(_remaining[size]);
            if (std::isalnum(c) == 0 && c != '_') {
                break;
            }
            ++size;
        }
        const auto result = _remaining.substr(0, size);
        _remaining.remove_prefix(size);
        return result;
    }

    bool consume(char c) {
        skip_space(_remaining);
        if (!_remaining.starts_with(c)) {
            return false;
        }
        _remaining.remove_prefix(1);
        return true;
    }

    std::shared_ptr<arrow::DataType> object(int depth) {
        if (depth > MAX_OBJECT_LEVELS || !consume('<')) {
            return nullptr;
        }
        std::map<std::string, std::shared_ptr<arrow::DataType>> fields;
        do {
            const auto key = identifier();
            if (key.empty() || !consume(':')) {
                return nullptr;
            }
            auto type = field_type(depth);
            if (!type || !fields.emplace(key, std::move(type)).second) {
                return nullptr;
            }
        } while (consume(','));
        if (!consume('>')) {
            return nullptr;
        }
        arrow::FieldVector children;
        for (auto& [key, type] : fields) {
            children.emplace_back(object_field(key, std::move(type)));
        }
        return arrow::struct_(std::move(children));
    }

    std::shared_ptr<arrow::DataType> field_type(int depth) {
        auto type = lower_case(identifier());
        if (type == "struct") {
            return object(depth + 1);
        }
        if (type == "decimal" && consume('(')) {
            const auto end = _remaining.find(')');
            if (end == std::string_view::npos) {
                return nullptr;
            }
            type += '(';
            type.append(_remaining.substr(0, end + 1));
            _remaining.remove_prefix(end + 1);
        }
        return parse_scalar(type);
    }

    std::string_view _remaining;
};

struct Observation {
    arrow::Type::type type;
    int precision = 0;
    int scale = 0;
    bool utc = false;
};

Observation observe(VariantRef value) {
    switch (value.basic_type()) {
    case VariantBasicType::SHORT_STRING:
        return {arrow::Type::STRING};
    case VariantBasicType::OBJECT:
        return {arrow::Type::STRUCT};
    case VariantBasicType::ARRAY:
        return {arrow::Type::NA};
    case VariantBasicType::PRIMITIVE:
        break;
    }
    switch (value.primitive_id()) {
    case VariantPrimitiveId::TRUE_VALUE:
    case VariantPrimitiveId::FALSE_VALUE:
        return {arrow::Type::BOOL};
    case VariantPrimitiveId::INT8:
        return {arrow::Type::INT8};
    case VariantPrimitiveId::INT16:
        return {arrow::Type::INT16};
    case VariantPrimitiveId::INT32:
        return {arrow::Type::INT32};
    case VariantPrimitiveId::INT64:
        return {arrow::Type::INT64};
    case VariantPrimitiveId::FLOAT:
        return {arrow::Type::FLOAT};
    case VariantPrimitiveId::DOUBLE:
        return {arrow::Type::DOUBLE};
    case VariantPrimitiveId::DECIMAL4:
    case VariantPrimitiveId::DECIMAL8:
    case VariantPrimitiveId::DECIMAL16: {
        const auto decimal = value.get_decimal();
        return {arrow::Type::DECIMAL128,
                decimal.width == 4   ? 9
                : decimal.width == 8 ? 18
                                     : 38,
                decimal.scale};
    }
    case VariantPrimitiveId::DATE:
        return {arrow::Type::DATE32};
    case VariantPrimitiveId::TIMESTAMP_MICROS:
        return {.type = arrow::Type::TIMESTAMP, .utc = true};
    case VariantPrimitiveId::TIMESTAMP_NTZ_MICROS:
        return {arrow::Type::TIMESTAMP};
    case VariantPrimitiveId::BINARY:
        return {arrow::Type::BINARY};
    case VariantPrimitiveId::STRING:
        return {arrow::Type::STRING};
    default:
        return {arrow::Type::NA};
    }
}

int signed_width(arrow::Type::type type) {
    switch (type) {
    case arrow::Type::INT8:
        return 8;
    case arrow::Type::INT16:
        return 16;
    case arrow::Type::INT32:
        return 32;
    case arrow::Type::INT64:
        return 64;
    default:
        return 0;
    }
}

std::shared_ptr<arrow::DataType> scalar_type(arrow::Type::type type) {
    switch (type) {
    case arrow::Type::BOOL:
        return arrow::boolean();
    case arrow::Type::INT8:
        return arrow::int8();
    case arrow::Type::INT16:
        return arrow::int16();
    case arrow::Type::INT32:
        return arrow::int32();
    case arrow::Type::INT64:
        return arrow::int64();
    case arrow::Type::FLOAT:
        return arrow::float32();
    case arrow::Type::DOUBLE:
        return arrow::float64();
    case arrow::Type::DATE32:
        return arrow::date32();
    case arrow::Type::STRING:
        return arrow::utf8();
    case arrow::Type::BINARY:
        return arrow::binary();
    default:
        return nullptr;
    }
}

struct ObjectSample;

struct KeySample {
    std::optional<Observation> observation;
    bool mixed = false;
    size_t count = 0;
    std::unique_ptr<ObjectSample> object;
};

struct ObjectSample {
    size_t rows = 0;
    std::map<std::string, KeySample, std::less<>> keys;

    void add(VariantRef value, int level) {
        ++rows;
        const auto view = value.object_view();
        for (uint32_t i = 0; i < view.size(); ++i) {
            uint32_t id;
            VariantRef member = view.value_at(i, &id);
            if (member.is_null()) {
                continue;
            }
            const auto name = value.metadata.key_at(id);
            auto& key = keys[std::string(name.data, name.size)];
            if (key.mixed) {
                continue;
            }
            const auto next = observe(member);
            ++key.count;
            if (!key.observation) {
                key.observation = next;
            }
            auto& seen = *key.observation;
            if (signed_width(seen.type) && signed_width(next.type)) {
                if (signed_width(next.type) > signed_width(seen.type)) {
                    seen = next;
                }
            } else if (seen.type != next.type || seen.utc != next.utc || seen.scale != next.scale ||
                       seen.type == arrow::Type::NA) {
                key.mixed = true;
                key.object.reset();
                continue;
            }
            seen.precision = std::max(seen.precision, next.precision);
            if (seen.type == arrow::Type::STRUCT && level < MAX_OBJECT_LEVELS) {
                if (!key.object) {
                    key.object = std::make_unique<ObjectSample>();
                }
                key.object->add(member, level + 1);
            }
        }
    }

    std::shared_ptr<arrow::DataType> layout() const {
        arrow::FieldVector fields;
        for (const auto& [name, key] : keys) {
            // One useful value suffices in a one-object block; sparse paths stay in value.
            if (name.empty() || key.mixed || key.count < rows - rows / 2) {
                continue;
            }
            const auto& seen = *key.observation;
            std::shared_ptr<arrow::DataType> type;
            switch (seen.type) {
            case arrow::Type::STRUCT:
                if (key.object) {
                    type = key.object->layout();
                }
                break;
            case arrow::Type::DECIMAL128:
                type = arrow::decimal128(seen.precision, seen.scale);
                break;
            case arrow::Type::TIMESTAMP:
                type = arrow::timestamp(arrow::TimeUnit::MICRO, seen.utc ? "UTC" : "");
                break;
            default:
                type = scalar_type(seen.type);
                break;
            }
            if (type) {
                fields.emplace_back(object_field(name, std::move(type)));
            }
        }
        return fields.empty() ? nullptr : arrow::struct_(std::move(fields));
    }
};

bool matches(VariantRef value, const arrow::DataType& target) {
    const auto input = observe(value);
    if (const int width = signed_width(input.type); width != 0) {
        return width <= signed_width(target.id());
    }
    if (input.type != target.id()) {
        return false;
    }
    if (input.type == arrow::Type::DECIMAL128) {
        const auto& type = static_cast<const arrow::Decimal128Type&>(target);
        const auto decimal = value.get_decimal();
        return decimal.scale == type.scale() &&
               variant_unsigned_magnitude(decimal.unscaled) <=
                       variant_decimal_max_unscaled(static_cast<uint8_t>(type.precision()));
    }
    if (input.type == arrow::Type::TIMESTAMP) {
        return input.utc == !static_cast<const arrow::TimestampType&>(target).timezone().empty();
    }
    return input.type != arrow::Type::NA;
}

arrow::Status append_binary(arrow::BinaryBuilder& dest, StringRef bytes) {
    if (bytes.size > std::numeric_limits<int32_t>::max()) {
        return arrow::Status::Invalid("Variant fragment exceeds Arrow binary size limit");
    }
    return dest.Append(bytes.data, static_cast<int32_t>(bytes.size));
}

arrow::Status append_scalar(arrow::ArrayBuilder& dest, VariantRef value) {
    switch (dest.type()->id()) {
    case arrow::Type::BOOL:
        return static_cast<arrow::BooleanBuilder&>(dest).Append(value.get_bool());
    case arrow::Type::INT8:
        return static_cast<arrow::Int8Builder&>(dest).Append(static_cast<int8_t>(value.get_int()));
    case arrow::Type::INT16:
        return static_cast<arrow::Int16Builder&>(dest).Append(
                static_cast<int16_t>(value.get_int()));
    case arrow::Type::INT32:
        return static_cast<arrow::Int32Builder&>(dest).Append(
                static_cast<int32_t>(value.get_int()));
    case arrow::Type::INT64:
        return static_cast<arrow::Int64Builder&>(dest).Append(value.get_int());
    case arrow::Type::FLOAT:
        return static_cast<arrow::FloatBuilder&>(dest).Append(value.get_float());
    case arrow::Type::DOUBLE:
        return static_cast<arrow::DoubleBuilder&>(dest).Append(value.get_double());
    case arrow::Type::DECIMAL128: {
        const auto bits = static_cast<unsigned __int128>(value.get_decimal().unscaled);
        return static_cast<arrow::Decimal128Builder&>(dest).Append(
                arrow::Decimal128(static_cast<int64_t>(bits >> 64), static_cast<uint64_t>(bits)));
    }
    case arrow::Type::DATE32:
        return static_cast<arrow::Date32Builder&>(dest).Append(value.get_date());
    case arrow::Type::TIMESTAMP:
        return static_cast<arrow::TimestampBuilder&>(dest).Append(
                value.primitive_id() == VariantPrimitiveId::TIMESTAMP_MICROS
                        ? value.get_timestamp_micros()
                        : value.get_timestamp_ntz_micros());
    case arrow::Type::STRING:
        return append_binary(static_cast<arrow::StringBuilder&>(dest), value.get_string());
    case arrow::Type::BINARY:
        return append_binary(static_cast<arrow::BinaryBuilder&>(dest), value.get_binary());
    default:
        return arrow::Status::Invalid("Unsupported shredded Variant scalar type");
    }
}

// Seal all fragments and names from typed columns against the same sorted row dictionary.
// For example, the binary fragment {"other":1} and the typed field "k" both need entries.
struct Residuals {
    std::optional<VariantBatchBuilder> batch;
    std::vector<arrow::BinaryBuilder*> destinations;
    DorisVector<StringRef> shredded_keys;

    VariantBatchBuilder::Row begin(arrow::BinaryBuilder& dest) {
        if (!batch) {
            batch.emplace();
        }
        destinations.push_back(&dest);
        return batch->begin_row();
    }

    arrow::Status finish(arrow::BinaryBuilder& metadata) {
        // A fully shredded object still needs metadata even when it has no binary fragments.
        if (!batch) {
            // An empty object has no names to intern.
            if (shredded_keys.empty()) {
                return metadata.Append(VARIANT_EMPTY_METADATA.data(),
                                       VARIANT_EMPTY_METADATA.size());
            }
            VariantMetadataBuilder dictionary;
            for (const auto& key : shredded_keys) {
                dictionary.register_key(key);
            }
            dictionary.seal();
            return append_binary(metadata, dictionary.encoded_metadata());
        }
        // Seal once so every fragment is encoded with IDs from the complete dictionary.
        for (const auto& key : shredded_keys) {
            batch->register_metadata_key(key);
        }
        auto encoded = batch->finish_batch();
        for (size_t i = 0; i < destinations.size(); ++i) {
            ARROW_RETURN_NOT_OK(append_binary(*destinations[i], encoded.value_at(i).value));
        }
        auto keys = encoded.metadata_ref();
        return append_binary(metadata, {keys.data, keys.size});
    }
};

arrow::Status append_value(arrow::BinaryBuilder& fallback, arrow::ArrayBuilder& typed,
                           const arrow::DataType& type, VariantRef value, Residuals& residuals);

arrow::Status append_object(arrow::BinaryBuilder& fallback, arrow::StructBuilder& typed,
                            const arrow::StructType& type, VariantRef value, Residuals& residuals) {
    ARROW_RETURN_NOT_OK(typed.Append());
    std::vector<std::optional<VariantRef>> matches(type.num_fields());
    const auto view = value.object_view();
    // Visit again only if a residual object must be constructed. No key assigned to a wrapper
    // can enter the residual object, even when its value has the wrong type for typed_value.
    bool partial = false;
    for (uint32_t i = 0; i < view.size(); ++i) {
        uint32_t id;
        auto member = view.value_at(i, &id);
        auto name = value.metadata.key_at(id);
        const int index = type.GetFieldIndex(std::string(name.data, name.size));
        if (index == -1) {
            partial = true;
        } else {
            matches[index] = member;
            // The object's key is present even when its wrapper falls back to binary value.
            residuals.shredded_keys.push_back(name);
        }
    }
    if (partial) {
        auto row = residuals.begin(fallback);
        auto object = row.start_object();
        for (uint32_t i = 0; i < view.size(); ++i) {
            uint32_t id;
            auto member = view.value_at(i, &id);
            auto name = value.metadata.key_at(id);
            if (type.GetFieldIndex(std::string(name.data, name.size)) == -1) {
                object.add_key(name);
                row.add_value(member);
            }
        }
        object.finish();
        row.finish();
    } else {
        ARROW_RETURN_NOT_OK(fallback.AppendNull());
    }
    for (int i = 0; i < type.num_fields(); ++i) {
        auto& wrapper = static_cast<arrow::StructBuilder&>(*typed.field_builder(i));
        const auto& wrapper_type = static_cast<const arrow::StructType&>(*type.field(i)->type());
        ARROW_RETURN_NOT_OK(wrapper.Append());
        auto& bytes = static_cast<arrow::BinaryBuilder&>(*wrapper.field_builder(0));
        auto& data = *wrapper.field_builder(1);
        if (matches[i]) {
            ARROW_RETURN_NOT_OK(append_value(bytes, data, *wrapper_type.field(1)->type(),
                                             *matches[i], residuals));
        } else {
            ARROW_RETURN_NOT_OK(bytes.AppendNull());
            ARROW_RETURN_NOT_OK(data.AppendNull());
        }
    }
    return arrow::Status::OK();
}

arrow::Status append_value(arrow::BinaryBuilder& fallback, arrow::ArrayBuilder& typed,
                           const arrow::DataType& type, VariantRef value, Residuals& residuals) {
    if (!matches(value, type)) {
        auto row = residuals.begin(fallback);
        row.add_value(value);
        row.finish();
        return typed.AppendNull();
    }
    if (type.id() == arrow::Type::STRUCT) {
        return append_object(fallback, static_cast<arrow::StructBuilder&>(typed),
                             static_cast<const arrow::StructType&>(type), value, residuals);
    }
    ARROW_RETURN_NOT_OK(fallback.AppendNull());
    return append_scalar(typed, value);
}

arrow::Status append_row(arrow::StructBuilder& builder, const arrow::DataType& typed_type,
                         VariantRef value) {
    ARROW_RETURN_NOT_OK(builder.Append());
    Residuals residuals;
    ARROW_RETURN_NOT_OK(append_value(static_cast<arrow::BinaryBuilder&>(*builder.field_builder(1)),
                                     *builder.field_builder(2), typed_type, value, residuals));
    return residuals.finish(static_cast<arrow::BinaryBuilder&>(*builder.field_builder(0)));
}

} // namespace

Status ParquetVariantShreddingEncoder::parse_schema(std::string_view description,
                                                    std::shared_ptr<arrow::DataType>* out) {
    skip_space(description);
    if (!description.starts_with('{')) {
        auto object = StructLayoutParser(description).parse();
        if (!object) {
            return Status::InvalidArgument(
                    "Invalid Variant shredding schema, expected a nonempty object");
        }
        *out = variant_type(std::move(object));
        return Status::OK();
    }

    rapidjson::Document schema;
    schema.Parse<rapidjson::kParseValidateEncodingFlag | rapidjson::kParseIterativeFlag>(
            description.data(), description.size());
    if (schema.HasParseError()) {
        return Status::InvalidArgument("Invalid JSON Variant shredding schema at byte {}",
                                       schema.GetErrorOffset());
    }
    std::shared_ptr<arrow::DataType> object;
    RETURN_IF_ERROR(parse_object(schema, 1, &object));
    *out = variant_type(std::move(object));
    return Status::OK();
}

Status ParquetVariantShreddingEncoder::infer_schema(const IColumn& column,
                                                    std::span<const unsigned char> sql_nulls,
                                                    std::shared_ptr<arrow::DataType>* out) {
    ObjectSample sample;
    visit_variant_v2_values(
            column, 0, column.size(), sql_nulls, [](size_t) {},
            [&](size_t, VariantRef value) {
                if (value.basic_type() == VariantBasicType::OBJECT) {
                    sample.add(value, 1);
                }
            });
    auto object = sample.layout();
    *out = object ? variant_type(std::move(object)) : nullptr;
    return Status::OK();
}

Status ParquetVariantShreddingEncoder::append(const IColumn& column,
                                              std::span<const unsigned char> sql_nulls,
                                              size_t start, size_t end,
                                              arrow::StructBuilder& builder) {
    const auto type = builder.type();
    const auto& typed_type = *type->field(2)->type();
    arrow::Status status;
    visit_variant_v2_values(
            column, start, end, sql_nulls,
            [&](size_t) {
                if (status.ok()) {
                    status = builder.AppendNull();
                }
            },
            [&](size_t, VariantRef value) {
                if (status.ok()) {
                    status = append_row(builder, typed_type, value);
                }
            });
    return to_doris_status(status);
}

} // namespace doris
