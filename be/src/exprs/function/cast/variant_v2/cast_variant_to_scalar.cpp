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

#include <cctz/time_zone.h>
#include <fmt/format.h>

#include <algorithm>
#include <array>
#include <cstdint>
#include <iterator>
#include <limits>
#include <memory>
#include <string>
#include <utility>

#include "common/exception.h"
#include "core/assert_cast.h"
#include "core/block/block.h"
#include "core/column/column_decimal.h"
#include "core/column/column_string.h"
#include "core/column/column_vector.h"
#include "core/column/variant_v2/column_variant_v2.h"
#include "core/custom_allocator.h"
#include "core/data_type/data_type_array.h"
#include "core/data_type/data_type_date_or_datetime_v2.h"
#include "core/data_type/data_type_decimal.h"
#include "core/data_type/data_type_jsonb.h"
#include "core/data_type/data_type_nullable.h"
#include "core/data_type/data_type_number.h"
#include "core/data_type/data_type_string.h"
#include "core/data_type/data_type_timestamp_ns.h"
#include "core/data_type/data_type_timestamptz.h"
#include "core/data_type/data_type_uuid.h"
#include "core/data_type_serde/complex_type_deserialize_util.h"
#include "core/value/timestamptz_value.h"
#include "core/value/uuid_value.h"
#include "core/value/vdatetime_value.h"
#include "exprs/function/cast/cast_base.h"
#include "exprs/function/cast/variant_v2/cast_variant_v2_internal.h"
#include "runtime/runtime_state.h"

namespace doris::CastWrapper::variant_v2_internal {
namespace {

constexpr size_t DECIMAL_SCALE_COUNT = DataTypeDecimal128::max_precision() + 1;

constexpr size_t INVALID_GROUP = 0;
constexpr size_t BOOL_GROUP = INVALID_GROUP + 1;
constexpr size_t INT_GROUP = BOOL_GROUP + 1;
constexpr size_t FLOAT_GROUP = INT_GROUP + 1;
constexpr size_t DOUBLE_GROUP = FLOAT_GROUP + 1;
constexpr size_t DECIMAL_GROUP_BEGIN = DOUBLE_GROUP + 1;
constexpr size_t DATE_GROUP = DECIMAL_GROUP_BEGIN + DECIMAL_SCALE_COUNT;
constexpr size_t TIMESTAMP_NTZ_GROUP = DATE_GROUP + 1;
constexpr size_t TIMESTAMP_NANOS_GROUP = TIMESTAMP_NTZ_GROUP + 1;
constexpr size_t TIMESTAMP_TZ_GROUP = TIMESTAMP_NANOS_GROUP + 1;
constexpr size_t STRING_GROUP = TIMESTAMP_TZ_GROUP + 1;
constexpr size_t UUID_GROUP = STRING_GROUP + 1;
constexpr size_t LARGEINT_GROUP = UUID_GROUP + 1;
constexpr size_t JSONB_GROUP = LARGEINT_GROUP + 1;
constexpr size_t UTC_NANOS_GROUP = JSONB_GROUP + 1;
constexpr size_t GROUP_COUNT = UTC_NANOS_GROUP + 1;

struct ScalarGroup {
    DataTypePtr type;
    MutableColumnPtr values;
    DorisVector<size_t> source_rows;
};

using ScalarGroups = std::array<ScalarGroup, GROUP_COUNT>;

template <typename TypeFactory>
ScalarGroup& initialize_group(ScalarGroups& groups, size_t index, TypeFactory&& make_type) {
    ScalarGroup& group = groups[index];
    if (!group.values) {
        group.type = std::forward<TypeFactory>(make_type)();
        group.values = group.type->create_column();
    }
    return group;
}

template <typename Type, typename Column = typename Type::ColumnType, typename Value>
void append_value(ScalarGroups& groups, size_t index, size_t row, Value value) {
    auto& group = initialize_group(groups, index, []() -> const DataTypePtr& {
        static const DataTypePtr type = std::make_shared<Type>();
        return type;
    });
    assert_cast<Column&>(*group.values).insert_value(value);
    group.source_rows.push_back(row);
}

void append_invalid(ScalarGroups& groups, size_t row) {
    groups[INVALID_GROUP].source_rows.push_back(row);
}

int64_t nanos_to_micros(int64_t nanos) {
    int64_t micros = nanos / 1000;
    if (nanos % 1000 < 0) {
        --micros;
    }
    return micros;
}

template <bool Declared>
void append_decimal(ScalarGroups& groups, size_t row, VariantDecimal value) {
    if (value.scale >= DECIMAL_SCALE_COUNT) {
        append_invalid(groups, row);
        return;
    }
    if constexpr (Declared) {
        if (value.width == 16 && value.scale == 0) {
            append_value<DataTypeInt128>(groups, LARGEINT_GROUP, row, value.unscaled);
            return;
        }
        const auto limit =
                DataTypeDecimal128::get_max_digits_number(DataTypeDecimal128::max_precision());
        if (value.unscaled < -limit || value.unscaled > limit) {
            throw Exception(ErrorCode::INVALID_ARGUMENT,
                            "Variant decimal value cannot be represented at scale {}", value.scale);
        }
    }
    const size_t index = DECIMAL_GROUP_BEGIN + value.scale;
    auto& group = initialize_group(groups, index, [scale = value.scale] {
        return std::make_shared<DataTypeDecimal128>(DataTypeDecimal128::max_precision(), scale);
    });
    assert_cast<ColumnDecimal128V3&>(*group.values).insert_value(Decimal128V3 {value.unscaled});
    group.source_rows.push_back(row);
}

bool append_date(ScalarGroups& groups, size_t row, int32_t days_since_epoch) {
    const cctz::civil_day civil = cctz::civil_day(1970, 1, 1) + days_since_epoch;
    if (civil.year() < 1 || civil.year() > 9999) {
        return false;
    }
    DateV2Value<DateV2ValueType> value;
    value.unchecked_set_time(static_cast<uint16_t>(civil.year()),
                             static_cast<uint8_t>(civil.month()), static_cast<uint8_t>(civil.day()),
                             0, 0, 0);
    auto& group =
            initialize_group(groups, DATE_GROUP, [] { return std::make_shared<DataTypeDateV2>(); });
    assert_cast<ColumnDateV2&>(*group.values).insert_value(value);
    group.source_rows.push_back(row);
    return true;
}

bool append_timestamp(ScalarGroups& groups, size_t row, int64_t micros, bool utc_adjusted,
                      bool utc_nanos = false) {
    DateV2Value<DateTimeV2ValueType> value;
    if (!datetime_v2_from_epoch_micros(micros, &value)) {
        return false;
    }
    if (utc_adjusted) {
        auto& group = initialize_group(groups, utc_nanos ? UTC_NANOS_GROUP : TIMESTAMP_TZ_GROUP,
                                       [] { return std::make_shared<DataTypeTimeStampTz>(6); });
        assert_cast<ColumnTimeStampTz&>(*group.values).insert_value(TimestampTzValue(value));
        group.source_rows.push_back(row);
        return true;
    }
    auto& group = initialize_group(groups, TIMESTAMP_NTZ_GROUP,
                                   [] { return std::make_shared<DataTypeDateTimeV2>(6); });
    assert_cast<ColumnDateTimeV2&>(*group.values).insert_value(value);
    group.source_rows.push_back(row);
    return true;
}

void append_timestamp_nanos(RuntimeState* state, ScalarGroups& groups, size_t row, int64_t nanos,
                            bool utc_adjusted, bool declared = false) {
    if (utc_adjusted) {
        DORIS_CHECK(state != nullptr);
        const auto seconds = TimeStampNsValue(nanos).epoch_seconds();
        const auto instant = cctz::time_point<cctz::seconds>(cctz::seconds(seconds));
        const auto offset = state->timezone_obj().lookup(instant).offset;
        const auto local_nanos = static_cast<__int128>(nanos) +
                                 static_cast<__int128>(offset) * TimeStampNsValue::NANOS_PER_SECOND;
        if (local_nanos < std::numeric_limits<int64_t>::min() ||
            local_nanos > std::numeric_limits<int64_t>::max()) {
            append_invalid(groups, row);
            return;
        }
        nanos = static_cast<int64_t>(local_nanos);
    }
    auto& group = initialize_group(
            groups, declared && utc_adjusted ? UTC_NANOS_GROUP : TIMESTAMP_NANOS_GROUP,
            [] { return std::make_shared<DataTypeTimeStampNs>(); });
    assert_cast<ColumnTimeStampNs&>(*group.values).insert_value(TimeStampNsValue(nanos));
    group.source_rows.push_back(row);
}

void append_string(ScalarGroups& groups, size_t row, StringRef value) {
    auto& group = initialize_group(groups, STRING_GROUP,
                                   [] { return std::make_shared<DataTypeString>(); });
    assert_cast<ColumnString&>(*group.values).insert_data(value.data, value.size);
    group.source_rows.push_back(row);
}

void append_timestamp_nanos_string(RuntimeState* state, ScalarGroups& groups, size_t row,
                                   int64_t nanos, bool utc_adjusted) {
    const TimeStampNsValue value(nanos);
    if (!utc_adjusted) {
        const std::string text = value.to_string();
        append_string(groups, row, StringRef(text.data(), text.size()));
        return;
    }

    DORIS_CHECK(state != nullptr);
    const auto instant = cctz::time_point<cctz::seconds>(cctz::seconds(value.epoch_seconds()));
    std::string text = cctz::format("%Y-%m-%d %H:%M:%S", instant, state->timezone_obj());
    fmt::format_to(std::back_inserter(text), ".{:09}", value.nanosecond());
    append_string(groups, row, StringRef(text.data(), text.size()));
}

template <bool Declared = false>
void classify_value(RuntimeState* state, ScalarGroups& groups, size_t row, VariantRef value,
                    PrimitiveType target_primitive, bool forced_null,
                    AppendVariantJsonb append_jsonb = nullptr) {
    if (forced_null) {
        append_invalid(groups, row);
        return;
    }
    const auto basic = value.basic_type();
    const auto id = basic == VariantBasicType::PRIMITIVE ? value.primitive_id()
                                                         : VariantPrimitiveId::NULL_VALUE;
    if (basic == VariantBasicType::PRIMITIVE && id == VariantPrimitiveId::NULL_VALUE) {
        append_invalid(groups, row);
        return;
    }
    const auto append_as_jsonb = [&] {
        auto& group = initialize_group(groups, JSONB_GROUP,
                                       [] { return std::make_shared<DataTypeJsonb>(); });
        append_jsonb(value, group.values.get());
        group.source_rows.push_back(row);
    };
    const bool accepts_jsonb = is_string_type(target_primitive) || target_primitive == TYPE_JSONB;
    const auto append_unsupported = [&] {
        if constexpr (Declared) {
            if (accepts_jsonb) {
                append_as_jsonb();
                return;
            }
            static_cast<void>(value.value_size());
        }
        append_invalid(groups, row);
    };
    const auto append_out_of_range = [&] {
        if constexpr (Declared) {
            append_as_jsonb();
        } else {
            append_invalid(groups, row);
        }
    };
    if constexpr (Declared) {
        if (target_primitive == TYPE_JSONB) {
            append_as_jsonb();
            return;
        }
    }
    if (basic == VariantBasicType::SHORT_STRING || id == VariantPrimitiveId::STRING) {
        append_string(groups, row, value.get_string());
        return;
    }
    if constexpr (Declared) {
        // DATEV2 has integer kernels starting at INT. A narrower declaration stores NULL.
        const bool unsupported_date =
                id == VariantPrimitiveId::DATE &&
                (target_primitive == TYPE_TINYINT || target_primitive == TYPE_SMALLINT);
        if (target_primitive == TYPE_IPV4 || target_primitive == TYPE_IPV6 || unsupported_date) {
            static_cast<void>(value.value_size());
            append_invalid(groups, row);
            return;
        }
    }
    if (basic == VariantBasicType::OBJECT || basic == VariantBasicType::ARRAY) {
        append_unsupported();
        return;
    }
    switch (id) {
    case VariantPrimitiveId::BINARY:
    case VariantPrimitiveId::TIME_NTZ_MICROS:
        append_unsupported();
        return;
    case VariantPrimitiveId::UUID:
        append_value<DataTypeUUID, ColumnUUID>(groups, UUID_GROUP, row,
                                               UUIDValue::from_big_endian(value.get_uuid().data()));
        return;
    case VariantPrimitiveId::TRUE_VALUE:
        append_value<DataTypeBool>(groups, BOOL_GROUP, row, true);
        return;
    case VariantPrimitiveId::FALSE_VALUE:
        append_value<DataTypeBool>(groups, BOOL_GROUP, row, false);
        return;
    case VariantPrimitiveId::INT8:
    case VariantPrimitiveId::INT16:
    case VariantPrimitiveId::INT32:
    case VariantPrimitiveId::INT64:
        append_value<DataTypeInt64>(groups, INT_GROUP, row, value.get_int());
        return;
    case VariantPrimitiveId::FLOAT:
        append_value<DataTypeFloat32>(groups, FLOAT_GROUP, row, value.get_float());
        return;
    case VariantPrimitiveId::DOUBLE:
        append_value<DataTypeFloat64>(groups, DOUBLE_GROUP, row, value.get_double());
        return;
    case VariantPrimitiveId::DECIMAL4:
    case VariantPrimitiveId::DECIMAL8:
    case VariantPrimitiveId::DECIMAL16:
        append_decimal<Declared>(groups, row, value.get_decimal());
        return;
    case VariantPrimitiveId::DATE:
        if (!append_date(groups, row, value.get_date())) {
            append_out_of_range();
        }
        return;
    case VariantPrimitiveId::TIMESTAMP_MICROS:
        if (!append_timestamp(groups, row, value.get_timestamp_micros(), true)) {
            append_out_of_range();
        }
        return;
    case VariantPrimitiveId::TIMESTAMP_NTZ_MICROS:
        if (!append_timestamp(groups, row, value.get_timestamp_ntz_micros(), false)) {
            append_out_of_range();
        }
        return;
    case VariantPrimitiveId::TIMESTAMP_NANOS:
        // Storage preserves the encoded UTC offset when formatting strings.
        if (Declared && accepts_jsonb) {
            append_as_jsonb();
            return;
        }
        if (!Declared && target_primitive == TYPE_STRING) {
            append_timestamp_nanos_string(state, groups, row, value.get_timestamp_nanos(), true);
            return;
        }
        if (target_primitive == TYPE_TIMESTAMP_NS) {
            append_timestamp_nanos(state, groups, row, value.get_timestamp_nanos(), true, Declared);
            return;
        }
        if (!append_timestamp(groups, row, nanos_to_micros(value.get_timestamp_nanos()), true,
                              Declared)) {
            append_out_of_range();
        }
        return;
    case VariantPrimitiveId::TIMESTAMP_NTZ_NANOS:
        // The storage cast rounds to the declared precision from all nine digits.
        if (!Declared && target_primitive == TYPE_STRING) {
            append_timestamp_nanos_string(state, groups, row, value.get_timestamp_ntz_nanos(),
                                          false);
            return;
        }
        if (Declared || target_primitive == TYPE_TIMESTAMP_NS) {
            append_timestamp_nanos(state, groups, row, value.get_timestamp_ntz_nanos(), false);
            return;
        }
        if (!append_timestamp(groups, row, nanos_to_micros(value.get_timestamp_ntz_nanos()),
                              false)) {
            append_out_of_range();
        }
        return;
    case VariantPrimitiveId::NULL_VALUE:
    case VariantPrimitiveId::STRING:
        break;
    }
    throw Exception(ErrorCode::CORRUPTION, "Unknown Variant primitive id");
}

bool missing_cast_kernel(const Status& status, const IDataType& source, const IDataType& target) {
    // The existing CAST wrappers report missing kernels through two generic status codes.
    // Match those diagnostics at the single-group boundary and propagate actual execution errors.
    if (status.is<ErrorCode::RUNTIME_ERROR>()) {
        return status.msg().starts_with("not support  NonStrictMode: from ") &&
               status.msg().ends_with(fmt::format(" cast to {} ", target.get_name()));
    }
    if (status.is<ErrorCode::INVALID_ARGUMENT>()) {
        const auto& message = status.msg();
        return (message.starts_with("CAST AS ") &&
                message.ends_with(fmt::format(" not supported {}", source.get_name()))) ||
               message == fmt::format("Conversion from {} to {} is not supported",
                                      source.get_name(), target.get_name());
    }
    return false;
}

enum class ScalarCastMode { SQL, DECLARED, DECLARED_UTC_NANOS };

Status execute_non_strict_scalar_cast(RuntimeState* state, const ColumnPtr& source,
                                      const DataTypePtr& source_type,
                                      const DataTypePtr& nullable_target, const char* source_name,
                                      size_t rows, ColumnPtr* output,
                                      ScalarCastMode mode = ScalarCastMode::SQL) {
    const bool declared = mode == ScalarCastMode::DECLARED;
    ColumnWithTypeAndName source_column {source, source_type, source_name};
    ColumnWithTypeAndName target_column {nullable_target->create_column(), nullable_target,
                                         "variant-v2-result"};
    WrapperType wrapper = bind_cast_executor(
            CastOptions {.string_as_jsonb_string = declared, .jsonb_string_as_string = declared},
            source_type, nullable_target);
    Status status = declared ? execute_wrapper(state, wrapper, source_column, target_column, rows)
                             : wrapper(state, source_column, target_column, rows, nullptr);
    if (!status.ok()) {
        const auto& target_type =
                assert_cast<const DataTypeNullable&>(*nullable_target).get_nested_type();
        if ((!declared && status.is<ErrorCode::INVALID_ARGUMENT>()) ||
            (mode != ScalarCastMode::SQL &&
             missing_cast_kernel(status, *source_type, *target_type))) {
            *output = make_all_null_column(target_type, rows);
            return Status::OK();
        }
        return status;
    }
    *output = make_nullable(std::move(target_column.column));
    return Status::OK();
}

Status assemble_groups(RuntimeState* state, const ScalarGroups& groups,
                       const DataTypePtr& target_type, size_t rows, ColumnPtr* output,
                       bool declared = false) {
    const DataTypePtr nullable_target = make_nullable(target_type);
    MutableColumnPtr result;
    IColumn::Permutation permutation;
    size_t offset = 0;
    for (size_t index = 0; index < groups.size(); ++index) {
        const auto& group = groups[index];
        const size_t count = group.source_rows.size();
        if (count == 0) {
            continue;
        }
        const auto declared_mode = index == UTC_NANOS_GROUP ? ScalarCastMode::DECLARED_UTC_NANOS
                                                            : ScalarCastMode::DECLARED;
        const auto mode = declared ? declared_mode : ScalarCastMode::SQL;
        ColumnPtr converted;
        if (index != INVALID_GROUP) {
            RETURN_IF_ERROR(execute_non_strict_scalar_cast(
                    state, group.values->get_ptr(), group.type, nullable_target, "variant-v2-group",
                    count, &converted, mode));
        }
        if (count == rows) {
            *output = converted ? std::move(converted) : make_all_null_column(target_type, rows);
            return Status::OK();
        }
        if (!result) {
            result = nullable_target->create_column();
            result->reserve(rows);
            permutation.resize(rows);
        }
        if (converted) {
            result->insert_range_from(*converted, 0, count);
        } else {
            result->insert_many_defaults(count);
        }
        for (size_t row : group.source_rows) {
            permutation[row] = offset++;
        }
    }
    if (offset != rows) {
        return Status::InternalError("Variant V2 scalar grouping produced {} rows, expected {}",
                                     offset, rows);
    }
    *output = result ? result->permute(permutation, rows) : make_all_null_column(target_type, rows);
    return Status::OK();
}

Status execute_typed_cast(RuntimeState* state, const ColumnPtr& source,
                          const DataTypePtr& source_type, const DataTypePtr& target_type,
                          size_t rows, ColumnPtr* output) {
    const DataTypePtr nullable_source = make_nullable(source_type);
    return execute_non_strict_scalar_cast(state, source, nullable_source,
                                          make_nullable(target_type), "variant-v2-typed", rows,
                                          output);
}

// Older mixed batches accepted ["'20240229'"] and ['"20240229"']. Keep one
// quote pair around the exact payload, as compact dates cannot contain padding.
void unwrap_array_literals(std::string& buffer, StringRef text, size_t depth) {
    if (text.size < 2 || text.front() != '[' || text.back() != ']') {
        return; // Leave malformed arrays to the regular STRING CAST.
    }
    auto body = text.substring(1, text.size - 2);
    for (const auto& part :
         ComplexTypeDeserializeUtil::split_by_delimiter(body, [](char c) { return c == ','; })) {
        const auto inner = part.element.trim_quote();
        if (depth > 1) {
            unwrap_array_literals(buffer, inner, depth - 1);
        } else if (inner.trim_quote().size < inner.size && inner.front() != part.element.front()) {
            // Move the original delimiters inward to keep embedded commas quoted.
            const auto first = part.element.data - buffer.data();
            const auto last = first + part.element.size - 1;
            buffer[first + 1] = buffer[last - 1] = part.element.front();
            buffer[first] = buffer[last] = ' ';
        }
    }
}

} // namespace

bool is_supported_scalar_source(const DataTypePtr& type) {
    // Every scalar admitted by the typed state has a Parquet Variant mapping in
    // with_variant_typed_scalar(), so CAST and the physical typed-state whitelist must stay
    // identical.
    return is_supported_variant_typed_identity(remove_nullable(type)->get_primitive_type());
}

bool is_supported_scalar_target(const DataTypePtr& type) {
    switch (remove_nullable(type)->get_primitive_type()) {
    case TYPE_BOOLEAN:
    case TYPE_TINYINT:
    case TYPE_SMALLINT:
    case TYPE_INT:
    case TYPE_BIGINT:
    case TYPE_LARGEINT:
    case TYPE_FLOAT:
    case TYPE_DOUBLE:
    case TYPE_DECIMALV2:
    case TYPE_DECIMAL32:
    case TYPE_DECIMAL64:
    case TYPE_DECIMAL128I:
    case TYPE_DECIMAL256:
    case TYPE_DATE:
    case TYPE_DATEV2:
    case TYPE_DATETIME:
    case TYPE_DATETIMEV2:
    case TYPE_TIMESTAMP_NS:
    case TYPE_TIMESTAMPTZ:
    case TYPE_IPV4:
    case TYPE_IPV6:
    case TYPE_UUID:
        return true;
    default:
        return false;
    }
}

Status cast_scalar_to_variant(const ColumnPtr& source, const DataTypePtr& source_type, size_t rows,
                              ForcedNulls forced_nulls, ColumnPtr* output) {
    if (!source || source->size() != rows ||
        (!forced_nulls.empty() && forced_nulls.size() != rows)) {
        return Status::InternalError("Invalid scalar input shape for Variant V2 CAST");
    }
    auto nulls = ColumnUInt8::create(rows, 0);
    if (!forced_nulls.empty()) {
        std::ranges::copy(forced_nulls, nulls->get_data().begin());
    }
    ColumnPtr null_map = std::move(nulls);
    ColumnPtr nullable = ColumnNullable::create(source, null_map);
    auto typed = ColumnVariantV2::create_typed(std::move(nullable), source_type);
    // A scalar column can hold values Variant cannot, such as a string that is not UTF-8. Reject
    // them here, as encoding would, so the typed state never compares or hashes a value that its
    // encoded form could not hold. The CAST wrapper turns the exception into the statement error.
    typed->validate_typed_rows();
    *output = std::move(typed);
    return Status::OK();
}

Status cast_typed_variant_to_scalar(RuntimeState* state, const ColumnVariantV2& source,
                                    const DataTypePtr& target_type, size_t rows,
                                    ForcedNulls forced_nulls, ColumnPtr* output) {
    if (!source.is_typed() || source.size() != rows) {
        return Status::InternalError("Expected a typed Variant V2 source with {} rows", rows);
    }
    ColumnPtr converted;
    RETURN_IF_ERROR(execute_typed_cast(state, source.typed_column().get_ptr(), source.typed_type(),
                                       target_type, rows, &converted));
    return apply_forced_nulls(std::move(converted), forced_nulls, output);
}

Status cast_declared_scalar(RuntimeState* state, std::span<const VariantRef> values,
                            const DataTypePtr& target, AppendVariantJsonb append_jsonb,
                            ColumnPtr* output) {
    ScalarGroups groups;
    size_t depth = 0;
    const auto* leaf = target.get();
    while (leaf->get_primitive_type() == TYPE_ARRAY) {
        const auto& array = assert_cast<const DataTypeArray&>(*leaf);
        leaf = array.get_nullable_nested_type()->get_nested_type().get();
        ++depth;
    }
    const auto leaf_type = leaf->get_primitive_type();
    const bool unwrap_literals =
            depth > 0 && (is_date_v2_or_datetime_v2(leaf_type) || is_timestamp_ns_type(leaf_type) ||
                          is_ip(leaf_type) || leaf_type == TYPE_UUID);
    for (size_t row = 0; row < values.size(); ++row) {
        // Only text rows reach this callback with an ARRAY target.
        if (unwrap_literals) {
            const auto text = values[row].get_string();
            // Both quote orders contain this pair, at opposite ends of the token.
            if (text.to_string_view().find("\"'") != std::string::npos) {
                auto buffer = text.to_string();
                unwrap_array_literals(buffer, StringRef(buffer), depth);
                append_string(groups, row, StringRef(buffer));
                continue;
            }
        }
        classify_value<true>(state, groups, row, values[row], target->get_primitive_type(), false,
                             append_jsonb);
    }
    return assemble_groups(state, groups, target, values.size(), output, true);
}

Status cast_variant_refs_to_scalar(RuntimeState* state, std::span<const VariantRef> values,
                                   const DataTypePtr& target_type, ForcedNulls forced_nulls,
                                   ColumnPtr* output) {
    if (!forced_nulls.empty() && forced_nulls.size() != values.size()) {
        return Status::InternalError("Variant V2 CAST null map has {} rows, expected {}",
                                     forced_nulls.size(), values.size());
    }
    ScalarGroups groups;
    for (size_t row = 0; row < values.size(); ++row) {
        classify_value(state, groups, row, values[row], target_type->get_primitive_type(),
                       !forced_nulls.empty() && forced_nulls[row] != 0);
    }
    return assemble_groups(state, groups, target_type, values.size(), output);
}

Status cast_encoded_variant_to_scalar(RuntimeState* state, const ColumnVariantV2& source,
                                      const DataTypePtr& target_type, size_t rows,
                                      ForcedNulls forced_nulls, ColumnPtr* output) {
    if (source.is_typed() || source.size() != rows ||
        (!forced_nulls.empty() && forced_nulls.size() != rows)) {
        return Status::InternalError("Invalid encoded Variant V2 input for scalar CAST");
    }
    ScalarGroups groups;
    for (size_t row = 0; row < rows; ++row) {
        classify_value(state, groups, row, source.get_value_ref(row),
                       target_type->get_primitive_type(),
                       !forced_nulls.empty() && forced_nulls[row] != 0);
    }
    return assemble_groups(state, groups, target_type, rows, output);
}

Status cast_variant_values_to_scalar(RuntimeState* state, const ColumnVariantV2& source,
                                     const DataTypePtr& target_type, size_t rows,
                                     ForcedNulls forced_nulls, ColumnPtr* output) {
    if (source.size() != rows || (!forced_nulls.empty() && forced_nulls.size() != rows)) {
        return Status::InternalError("Invalid Variant V2 input for canonical scalar CAST");
    }
    ScalarGroups groups;
    visit_variant_v2_values(
            source, 0, rows, forced_nulls, [&](size_t row) { append_invalid(groups, row); },
            [&](size_t row, VariantRef value) {
                classify_value(state, groups, row, value, target_type->get_primitive_type(), false);
            });
    return assemble_groups(state, groups, target_type, rows, output);
}

ColumnPtr make_all_null_column(const DataTypePtr& nested_type, size_t rows) {
    const DataTypePtr concrete_type = remove_nullable(nested_type);
    MutableColumnPtr nested = concrete_type->create_column();
    nested->insert_many_defaults(rows);
    return make_nullable(nested->get_ptr(), true);
}

Status apply_forced_nulls(ColumnPtr column, ForcedNulls forced_nulls, ColumnPtr* output) {
    if (!column) {
        return Status::InternalError("Cannot apply a null map to an empty Variant V2 result");
    }
    if (forced_nulls.empty()) {
        *output = std::move(column);
        return Status::OK();
    }
    if (forced_nulls.size() != column->size()) {
        return Status::InternalError("Variant V2 CAST null map has {} rows, expected {}",
                                     forced_nulls.size(), column->size());
    }
    auto nulls = ColumnUInt8::create(column->size(), 0);
    if (const auto* nullable = check_and_get_column<ColumnNullable>(column.get())) {
        // Passing the nullable column directly to ColumnNullable::create() would also merge the
        // maps, but its shared-column overload clones the supplied map first. Merge here to avoid
        // an extra O(rows) allocation and copy on this cast path.
        const NullMap& existing = nullable->get_null_map_data();
        for (size_t row = 0; row < column->size(); ++row) {
            nulls->get_data()[row] = existing[row] | forced_nulls[row];
        }
        *output = ColumnNullable::create(nullable->get_nested_column_ptr(), std::move(nulls));
        return Status::OK();
    }
    std::ranges::copy(forced_nulls, nulls->get_data().begin());
    *output = ColumnNullable::create(column, std::move(nulls));
    return Status::OK();
}

} // namespace doris::CastWrapper::variant_v2_internal
