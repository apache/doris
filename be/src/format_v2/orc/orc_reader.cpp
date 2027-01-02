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

#include "format_v2/orc/orc_reader.h"

#include <cctz/time_zone.h>
#include <gen_cpp/Types_types.h>

#include <Timezone.hh>
#include <algorithm>
#include <atomic>
#include <cctype>
#include <charconv>
#include <cmath>
#include <cstdint>
#include <limits>
#include <list>
#include <map>
#include <memory>
#include <new>
#include <optional>
#include <orc/OrcFile.hh>
#include <orc/Vector.hh>
#include <orc/sargs/Literal.hh>
#include <orc/sargs/SearchArgument.hh>
#include <set>
#include <stdexcept>
#include <string>
#include <string_view>
#include <system_error>
#include <type_traits>
#include <unordered_map>
#include <utility>
#include <vector>

#include "common/cast_set.h"
#include "common/config.h"
#include "common/consts.h"
#include "common/exception.h"
#include "common/logging.h"
#include "core/block/block.h"
#include "core/column/column_nullable.h"
#include "core/column/column_string.h"
#include "core/column/column_vector.h"
#include "core/data_type/data_type_array.h"
#include "core/data_type/data_type_date_or_datetime_v2.h"
#include "core/data_type/data_type_date_time.h"
#include "core/data_type/data_type_decimal.h"
#include "core/data_type/data_type_map.h"
#include "core/data_type/data_type_nullable.h"
#include "core/data_type/data_type_number.h"
#include "core/data_type/data_type_string.h"
#include "core/data_type/data_type_struct.h"
#include "core/data_type/data_type_timestamp_ns.h"
#include "core/data_type/data_type_timestamptz.h"
#include "core/data_type/data_type_uuid.h"
#include "core/data_type/data_type_varbinary.h"
#include "core/data_type_serde/data_type_serde.h"
#include "core/data_type_serde/orc_serde_utils.h"
#include "core/data_type_serde/orc_timestamp_decode_context.h"
#include "core/types.h"
#include "core/value/timestamptz_value.h"
#include "core/value/vdatetime_value.h"
#include "exprs/vexpr_context.h"
#include "exprs/vliteral.h"
#include "exprs/vslot_ref.h"
#include "format_v2/orc/orc_file_input_stream.h"
#include "format_v2/orc/orc_search_argument.h"
#include "format_v2/timestamp_statistics.h"
#include "io/fs/file_meta_cache.h"
#include "io/fs/file_reader.h"
#include "runtime/exec_env.h"
#include "runtime/file_scan_profile.h"
#include "runtime/runtime_profile.h"
#include "storage/index/zone_map/zone_map_index.h"
#include "storage/segment/condition_cache.h"
#include "storage/utils.h"
#include "util/debug_points.h"
#include "util/slice.h"
#include "util/timezone_utils.h"

namespace doris::format::orc {

bool detail::valid_statistics_bounds(const Field& min_value, const Field& max_value) {
    DORIS_CHECK(min_value.get_type() == max_value.get_type());
    if (min_value.get_type() == TYPE_FLOAT &&
        (std::isnan(min_value.get<TYPE_FLOAT>()) || std::isnan(max_value.get<TYPE_FLOAT>()))) {
        return false;
    }
    if (min_value.get_type() == TYPE_DOUBLE &&
        (std::isnan(min_value.get<TYPE_DOUBLE>()) || std::isnan(max_value.get<TYPE_DOUBLE>()))) {
        return false;
    }
    return !(max_value < min_value);
}

namespace {

// Keep the existing lazy-callback ceiling while honoring smaller session/adaptive caps.
constexpr uint64_t MAX_ORC_READ_BATCH_SIZE = 4096;
constexpr int DECIMAL_PRECISION_FOR_HIVE11 = BeConsts::MAX_DECIMAL128_PRECISION;
constexpr int DECIMAL_SCALE_FOR_HIVE11 = 10;
constexpr const char* ORC_LIST_ELEMENT_NAME = "element";
constexpr const char* ORC_MAP_KEY_NAME = "key";
constexpr const char* ORC_MAP_VALUE_NAME = "value";
constexpr const char* ORC_ICEBERG_ID_ATTRIBUTE = "iceberg.id";

bool set_validated_zone_map(Field min_value, Field max_value, segment_v2::ZoneMap* zone_map) {
    DORIS_CHECK(zone_map != nullptr);
    if (!detail::valid_statistics_bounds(min_value, max_value)) {
        return false;
    }
    zone_map->min_value = std::move(min_value);
    zone_map->max_value = std::move(max_value);
    return true;
}

uint64_t orc_metric_value(const std::atomic<uint64_t>& metric) {
    return metric.load(std::memory_order_relaxed);
}

template <typename Metrics, typename = void>
struct OrcReadRowCountMetric {
    static uint64_t value(const Metrics&) { return 0; }
};

template <typename Metrics>
struct OrcReadRowCountMetric<Metrics,
                             std::void_t<decltype(std::declval<const Metrics&>().ReadRowCount)>> {
    static uint64_t value(const Metrics& metrics) { return orc_metric_value(metrics.ReadRowCount); }
};

uint64_t orc_read_row_count(const ::orc::ReaderMetrics& metrics) {
    return OrcReadRowCountMetric<::orc::ReaderMetrics>::value(metrics);
}

bool is_orc_stop(const io::IOContext* io_ctx, const std::exception& e) {
    return io_ctx != nullptr && io_ctx->should_stop && std::string_view(e.what()) == "stop";
}

Status orc_next_batch_error(const std::exception& e) {
    // SDK callbacks throw Doris statuses; retain their codes after the caller handles clean EOF.
    if (const auto* status_error = dynamic_cast<const doris::Exception*>(&e)) {
        return status_error->to_status().prepend("Orc row reader nextBatch failed. reason = ");
    }
    return Status::InternalError("Orc row reader nextBatch failed. reason = {}", e.what());
}

Status fall_back_without_orc_sarg(const char* operation, const std::string& file_path,
                                  ::orc::RowReaderOptions* row_reader_options,
                                  const std::exception& e) {
    LOG(WARNING) << "Failed to " << operation << " ORC search argument for file " << file_path
                 << "; falling back to scan without SARG: " << e.what();
    row_reader_options->searchArgument(nullptr);
    return Status::OK();
}

Status handle_orc_sarg_exception(const char* operation, const std::string& file_path,
                                 ::orc::RowReaderOptions* row_reader_options, const Exception& e) {
    if (e.code() == ErrorCode::MEM_ALLOC_FAILED) {
        return Status::MemoryLimitExceeded("Failed to {} ORC search argument: {}", operation,
                                           e.what());
    }
    if (e.code() == ErrorCode::MEM_LIMIT_EXCEEDED) {
        return e.to_status();
    }
    return fall_back_without_orc_sarg(operation, file_path, row_reader_options, e);
}

bool is_hour_offset_timezone(std::string_view timezone) {
    return timezone.size() == 6 && (timezone[0] == '+' || timezone[0] == '-') &&
           std::isdigit(static_cast<unsigned char>(timezone[1])) &&
           std::isdigit(static_cast<unsigned char>(timezone[2])) && timezone[3] == ':' &&
           timezone[4] == '0' && timezone[5] == '0';
}

Status set_orc_reader_timezone(const std::string& timezone,
                               ::orc::RowReaderOptions* row_reader_options) {
    if (timezone == "CST") {
        row_reader_options->setTimezoneName("Asia/Shanghai");
        return Status::OK();
    }

    if (!timezone.empty() && (timezone[0] == '+' || timezone[0] == '-') &&
        is_hour_offset_timezone(timezone)) {
        const int hour = (timezone[1] - '0') * 10 + timezone[2] - '0';
        row_reader_options->setTimezoneName(
                hour == 0 ? "Etc/GMT"
                          : fmt::format("Etc/GMT{}{}", timezone[0] == '+' ? '-' : '+', hour));
        return Status::OK();
    }

    row_reader_options->setTimezoneName(timezone.empty() ? "UTC" : timezone);
    return Status::OK();
}

// selected_rows is a source-row remap produced by ORC lazy callback:
// predicate columns are decoded first, then surviving row ids drive follower decodes.
size_t decode_row_count(size_t rows, const std::vector<size_t>* selected_rows) {
    if (selected_rows == nullptr) {
        return rows;
    }
    return selected_rows->size();
}

size_t source_row_at(size_t row, const std::vector<size_t>* selected_rows) {
    if (selected_rows == nullptr) {
        return row;
    }
    return (*selected_rows)[row];
}

size_t trim_right_spaces(const char* value, size_t length) {
    while (length > 0 && value[length - 1] == ' ') {
        --length;
    }
    return length;
}

Int128 to_int128(::orc::Int128 value) {
    const auto high_bits = static_cast<__uint128_t>(static_cast<uint64_t>(value.getHighBits()));
    const auto low_bits = static_cast<__uint128_t>(value.getLowBits());
    return static_cast<Int128>((high_bits << 64) | low_bits);
}

// ORC nested projection is type-id based. These helpers translate Doris'
// LocalColumnIndex tree into the ORC type ids expected by includeTypes().
Status get_projection_child_index(const format::LocalColumnIndex& child, int32_t child_count,
                                  const std::string& column_name, int32_t* child_idx) {
    DORIS_CHECK(child_idx != nullptr);
    *child_idx = child.local_id();
    if (*child_idx < 0 || *child_idx >= child_count) {
        return Status::InvalidArgument("Invalid ORC projection child index {} for column {}",
                                       *child_idx, column_name);
    }
    return Status::OK();
}

void collect_type_and_descendant_ids(const ::orc::Type& type, std::set<uint64_t>* const type_ids) {
    DORIS_CHECK(type_ids != nullptr);
    type_ids->insert(type.getColumnId());
    for (uint64_t child_idx = 0; child_idx < type.getSubtypeCount(); ++child_idx) {
        const auto* child_type = type.getSubtype(child_idx);
        DORIS_CHECK(child_type != nullptr);
        collect_type_and_descendant_ids(*child_type, type_ids);
    }
}

Status collect_projected_type_ids(const ::orc::Type& type,
                                  const format::LocalColumnIndex& projection,
                                  std::set<uint64_t>* const type_ids);

Status collect_projected_map_type_ids(const ::orc::Type& type,
                                      const format::LocalColumnIndex& projection,
                                      std::set<uint64_t>* const type_ids) {
    DORIS_CHECK(type.getKind() == ::orc::TypeKind::MAP);
    DORIS_CHECK(type.getSubtypeCount() == 2);
    // Value-only projections still materialize the complete key to preserve entry offsets.
    collect_type_and_descendant_ids(*type.getSubtype(0), type_ids);
    bool selected_value = false;
    for (const auto& key_value_projection : projection.children) {
        int32_t key_value_idx = 0;
        RETURN_IF_ERROR(
                get_projection_child_index(key_value_projection, 2, "orc_map", &key_value_idx));
        if (key_value_idx == 0) {
            continue;
        }
        const auto* child_type = type.getSubtype(static_cast<uint64_t>(key_value_idx));
        DORIS_CHECK(child_type != nullptr);
        RETURN_IF_ERROR(collect_projected_type_ids(*child_type, key_value_projection, type_ids));
        selected_value = true;
    }
    if (!selected_value) {
        return Status::NotSupported("ORC MAP projection must include a value");
    }
    return Status::OK();
}

Status collect_projected_type_ids(const ::orc::Type& type,
                                  const format::LocalColumnIndex& projection,
                                  std::set<uint64_t>* const type_ids) {
    DORIS_CHECK(type_ids != nullptr);
    type_ids->insert(type.getColumnId());
    if (projection.is_full()) {
        collect_type_and_descendant_ids(type, type_ids);
        return Status::OK();
    }
    if (projection.is_null_only()) {
        // Selecting the STRUCT id alone keeps its PRESENT stream and skips every child.
        return type.getKind() == ::orc::TypeKind::STRUCT
                       ? Status::OK()
                       : Status::InvalidArgument("ORC nullability projection requires a STRUCT");
    }
    if (type.getKind() == ::orc::TypeKind::MAP) {
        return collect_projected_map_type_ids(type, projection, type_ids);
    }
    if (type.getKind() != ::orc::TypeKind::STRUCT && type.getKind() != ::orc::TypeKind::LIST) {
        return Status::InvalidArgument("Cannot project children from non-complex ORC type {}",
                                       static_cast<int>(type.getKind()));
    }

    const auto child_count = static_cast<int32_t>(type.getSubtypeCount());
    for (const auto& child_projection : projection.children) {
        int32_t child_idx = 0;
        RETURN_IF_ERROR(get_projection_child_index(child_projection, child_count, "orc_complex",
                                                   &child_idx));
        const auto* child_type = type.getSubtype(static_cast<uint64_t>(child_idx));
        DORIS_CHECK(child_type != nullptr);
        RETURN_IF_ERROR(collect_projected_type_ids(*child_type, child_projection, type_ids));
    }
    return Status::OK();
}

bool is_row_position_column(format::LocalColumnId file_column_id) {
    return file_column_id == format::LocalColumnId(format::ROW_POSITION_COLUMN_ID);
}

bool is_global_rowid_column(format::LocalColumnId file_column_id) {
    return file_column_id == format::LocalColumnId(format::GLOBAL_ROWID_COLUMN_ID);
}

bool is_virtual_column(format::LocalColumnId file_column_id) {
    return is_row_position_column(file_column_id) || is_global_rowid_column(file_column_id);
}

format::ColumnDefinition nullable_global_rowid_column_definition() {
    auto field = format::global_rowid_column_definition();
    field.type = make_nullable(field.type);
    return field;
}

const format::LocalColumnIndex* find_projection(
        const std::vector<format::LocalColumnIndex>& projections,
        format::LocalColumnId file_column_id) {
    const auto it = std::find_if(projections.begin(), projections.end(),
                                 [&](const format::LocalColumnIndex& projection) {
                                     return projection.column_id() == file_column_id;
                                 });
    return it == projections.end() ? nullptr : &*it;
}

bool local_column_ids_are_unique(const std::vector<format::LocalColumnIndex>& projections) {
    std::set<format::LocalColumnId> column_ids;
    for (const auto& projection : projections) {
        if (!column_ids.insert(projection.column_id()).second) {
            return false;
        }
    }
    return true;
}

Status prepare_read_columns(format::FileScanRequest& request,
                            std::vector<format::LocalColumnId>& read_columns) {
    const bool assign_positions = request.local_positions.empty();
    read_columns.clear();
    read_columns.reserve(request.predicate_columns.size() + request.non_predicate_columns.size());
    // Preserve request order for block positions before sorting the physical column ids.
    for (const auto* columns : {&request.predicate_columns, &request.non_predicate_columns}) {
        DCHECK(local_column_ids_are_unique(*columns));
        for (const auto& projection : *columns) {
            const auto id = projection.column_id();
            if (assign_positions) {
                request.local_positions.try_emplace(
                        id, format::LocalIndex(request.local_positions.size()));
            }
            if (!request.local_positions.contains(id)) {
                return Status::InvalidArgument("Missing ORC block position for column {}",
                                               id.value());
            }
            // COUNT(*) may retain a slot whose type has no value decoder (e.g. STRUCT<>).
            // Keep its block position but omit the stream unless a predicate needs it.
            if (!request.is_unused_count_star_placeholder(id)) {
                read_columns.push_back(id);
            }
        }
    }
    std::ranges::sort(read_columns, {}, &format::LocalColumnId::value);
    read_columns.erase(std::ranges::unique(read_columns).begin(), read_columns.end());
    return Status::OK();
}

const format::LocalColumnIndex* find_request_projection(const format::FileScanRequest& request,
                                                        format::LocalColumnId file_column_id) {
    if (const auto* projection = find_projection(request.predicate_columns, file_column_id);
        projection != nullptr) {
        return projection;
    }
    return find_projection(request.non_predicate_columns, file_column_id);
}

Status collect_lazy_filter_type_ids(const ::orc::Type& root_type,
                                    const std::vector<format::LocalColumnIndex>& projections,
                                    std::set<uint64_t>* const type_ids) {
    DORIS_CHECK(type_ids != nullptr);
    for (const auto& projection : projections) {
        const auto file_column_id = projection.column_id();
        if (is_virtual_column(file_column_id)) {
            continue;
        }
        const auto* type = root_type.getSubtype(static_cast<uint64_t>(file_column_id.value()));
        DORIS_CHECK(type != nullptr);
        RETURN_IF_ERROR(collect_projected_type_ids(*type, projection, type_ids));
    }
    return Status::OK();
}

// Stripe pruning maps ORC stripe statistics into Doris ZoneMap semantics. Missing
// or unsupported statistics are treated conservatively and never prune.
bool set_integer_zone_map(const ::orc::Type& type, const ::orc::ColumnStatistics& statistics,
                          segment_v2::ZoneMap* zone_map) {
    const auto* integer_statistics =
            dynamic_cast<const ::orc::IntegerColumnStatistics*>(&statistics);
    if (integer_statistics == nullptr || !integer_statistics->hasMinimum() ||
        !integer_statistics->hasMaximum()) {
        return false;
    }
    switch (type.getKind()) {
    case ::orc::TypeKind::BYTE:
        return set_validated_zone_map(
                Field::create_field<TYPE_TINYINT>(cast_set<Int8>(integer_statistics->getMinimum())),
                Field::create_field<TYPE_TINYINT>(cast_set<Int8>(integer_statistics->getMaximum())),
                zone_map);
    case ::orc::TypeKind::SHORT:
        return set_validated_zone_map(Field::create_field<TYPE_SMALLINT>(
                                              cast_set<Int16>(integer_statistics->getMinimum())),
                                      Field::create_field<TYPE_SMALLINT>(
                                              cast_set<Int16>(integer_statistics->getMaximum())),
                                      zone_map);
    case ::orc::TypeKind::INT:
        return set_validated_zone_map(
                Field::create_field<TYPE_INT>(cast_set<Int32>(integer_statistics->getMinimum())),
                Field::create_field<TYPE_INT>(cast_set<Int32>(integer_statistics->getMaximum())),
                zone_map);
    case ::orc::TypeKind::LONG:
        return set_validated_zone_map(
                Field::create_field<TYPE_BIGINT>(integer_statistics->getMinimum()),
                Field::create_field<TYPE_BIGINT>(integer_statistics->getMaximum()), zone_map);
    default:
        return false;
    }
}

bool set_boolean_zone_map(const ::orc::ColumnStatistics& statistics,
                          segment_v2::ZoneMap* zone_map) {
    const auto* boolean_statistics =
            dynamic_cast<const ::orc::BooleanColumnStatistics*>(&statistics);
    if (boolean_statistics == nullptr || !boolean_statistics->hasCount()) {
        return false;
    }
    const bool has_false = boolean_statistics->getFalseCount() > 0;
    const bool has_true = boolean_statistics->getTrueCount() > 0;
    if (!has_false && !has_true) {
        return false;
    }
    return set_validated_zone_map(
            Field::create_field<TYPE_BOOLEAN>(static_cast<UInt8>(has_false ? 0 : 1)),
            Field::create_field<TYPE_BOOLEAN>(static_cast<UInt8>(has_true ? 1 : 0)), zone_map);
}

bool set_floating_zone_map(const ::orc::Type& type, const ::orc::ColumnStatistics& statistics,
                           segment_v2::ZoneMap* zone_map) {
    const auto* double_statistics = dynamic_cast<const ::orc::DoubleColumnStatistics*>(&statistics);
    // A standard writer can give [1, NaN, 2] finite bounds but a NaN sum. Without a finite
    // sum, metadata MIN/MAX cannot preserve the row scanner's NaN ordering.
    if (double_statistics == nullptr || !double_statistics->hasMinimum() ||
        !double_statistics->hasMaximum() || !double_statistics->hasSum() ||
        !std::isfinite(double_statistics->getSum())) {
        return false;
    }
    if (type.getKind() == ::orc::TypeKind::FLOAT) {
        return set_validated_zone_map(Field::create_field<TYPE_FLOAT>(static_cast<Float32>(
                                              double_statistics->getMinimum())),
                                      Field::create_field<TYPE_FLOAT>(static_cast<Float32>(
                                              double_statistics->getMaximum())),
                                      zone_map);
    }
    if (type.getKind() == ::orc::TypeKind::DOUBLE) {
        return set_validated_zone_map(
                Field::create_field<TYPE_DOUBLE>(double_statistics->getMinimum()),
                Field::create_field<TYPE_DOUBLE>(double_statistics->getMaximum()), zone_map);
    }
    return false;
}

bool set_string_zone_map(const ::orc::Type& type, const ::orc::ColumnStatistics& statistics,
                         segment_v2::ZoneMap* zone_map) {
    const auto* string_statistics = dynamic_cast<const ::orc::StringColumnStatistics*>(&statistics);
    if (string_statistics == nullptr || !string_statistics->hasMinimum() ||
        !string_statistics->hasMaximum()) {
        return false;
    }
    const auto build_field = [&](const std::string& value) {
        if (type.getKind() != ::orc::TypeKind::CHAR) {
            return Field::create_field<TYPE_STRING>(value);
        }
        return Field::create_field<TYPE_STRING>(
                std::string(value.data(), trim_right_spaces(value.data(), value.size())));
    };
    return set_validated_zone_map(build_field(string_statistics->getMinimum()),
                                  build_field(string_statistics->getMaximum()), zone_map);
}

bool set_date_zone_map(const ::orc::ColumnStatistics& statistics, segment_v2::ZoneMap* zone_map) {
    const auto* date_statistics = dynamic_cast<const ::orc::DateColumnStatistics*>(&statistics);
    if (date_statistics == nullptr || !date_statistics->hasMinimum() ||
        !date_statistics->hasMaximum()) {
        return false;
    }
    if (!epoch_days_range_is_representable(date_statistics->getMinimum(),
                                           date_statistics->getMaximum())) {
        return false;
    }
    // ORC DATE statistics are proleptic-Gregorian day ordinals, the same domain the row decoder
    // (DataTypeDateV2SerDe::read_column_from_orc) interprets. Converting them through
    // `date_day_offset_dict` instead would put the year-zero window one day off the rows and let a
    // pushed-down MIN/MAX report a value no row holds. A bound with no Doris DATE disables the
    // statistics, so MIN/MAX falls back to scanning rows.
    const auto to_date = [](int64_t epoch_days) -> std::optional<DateV2Value<DateV2ValueType>> {
        const int64_t daynr = epoch_days_to_daynr(epoch_days);
        DateV2Value<DateV2ValueType> value;
        if (daynr == 0 || !value.get_date_from_daynr(static_cast<uint64_t>(daynr))) {
            return std::nullopt;
        }
        return value;
    };
    const auto min_value = to_date(date_statistics->getMinimum());
    const auto max_value = to_date(date_statistics->getMaximum());
    if (!min_value.has_value() || !max_value.has_value()) {
        return false;
    }
    return set_validated_zone_map(Field::create_field<TYPE_DATEV2>(*min_value),
                                  Field::create_field<TYPE_DATEV2>(*max_value), zone_map);
}

std::optional<DateV2Value<DateTimeV2ValueType>> datetime_v2_from_orc_millis(
        int64_t millis, int32_t nanos_tail, const cctz::time_zone& timezone) {
    int64_t seconds = millis / 1000;
    int64_t millis_remainder = millis % 1000;
    if (millis_remainder < 0) {
        --seconds;
        millis_remainder += 1000;
    }
    // The tail is a sub-millisecond remainder. Malformed statistics must not prune valid rows.
    if (nanos_tail < 0 || nanos_tail >= 1000000) {
        return std::nullopt;
    }
    orc_serde_utils::RoundedOrcTimestamp rounded;
    if (!orc_serde_utils::round_orc_timestamp_to_microseconds(
                 seconds, millis_remainder * 1000000 + nanos_tail, &rounded)
                 .ok()) {
        return std::nullopt;
    }
    DateV2Value<DateTimeV2ValueType> value;
    if (!orc_serde_utils::orc_timestamp_to_datetime(rounded.seconds, rounded.microseconds, timezone,
                                                    false, &value)
                 .ok()) {
        return std::nullopt;
    }
    return value;
}

std::optional<TimestampTzValue> timestamp_tz_from_orc_millis(int64_t millis, int32_t nanos_tail) {
    static const auto utc_time_zone = cctz::utc_time_zone();
    auto value = datetime_v2_from_orc_millis(millis, nanos_tail, utc_time_zone);
    if (!value.has_value()) {
        return std::nullopt;
    }
    return TimestampTzValue(*value);
}

bool set_timestamp_zone_map(const ::orc::ColumnStatistics& statistics,
                            const cctz::time_zone& timezone, bool use_timestamp_tz,
                            segment_v2::ZoneMap* zone_map) {
    const auto* timestamp_statistics =
            dynamic_cast<const ::orc::TimestampColumnStatistics*>(&statistics);
    if (timestamp_statistics == nullptr || !timestamp_statistics->hasMinimum() ||
        !timestamp_statistics->hasMaximum()) {
        return false;
    }
    // ORC substitutes these conservative tails when ORC-611 nanos fields are absent. The public
    // statistics API cannot distinguish those sentinels from equal serialized values, so fall
    // back to a row scan rather than expose an inexact bound as an exact aggregate result.
    if (timestamp_statistics->getMinimumNanos() == 0 ||
        timestamp_statistics->getMaximumNanos() == 999999) {
        return false;
    }
    const auto min_endpoint =
            std::pair(timestamp_statistics->getMinimum(), timestamp_statistics->getMinimumNanos());
    const auto max_endpoint =
            std::pair(timestamp_statistics->getMaximum(), timestamp_statistics->getMaximumNanos());
    if (min_endpoint > max_endpoint) {
        return false;
    }
    if (use_timestamp_tz) {
        auto min_value = timestamp_tz_from_orc_millis(timestamp_statistics->getMinimum(),
                                                      timestamp_statistics->getMinimumNanos());
        auto max_value = timestamp_tz_from_orc_millis(timestamp_statistics->getMaximum(),
                                                      timestamp_statistics->getMaximumNanos());
        if (!min_value.has_value() || !max_value.has_value()) {
            return false;
        }
        return set_validated_zone_map(Field::create_field<TYPE_TIMESTAMPTZ>(*min_value),
                                      Field::create_field<TYPE_TIMESTAMPTZ>(*max_value), zone_map);
    }
    if (!format::utc_timestamp_range_is_monotonic(
                format::floor_epoch_seconds(timestamp_statistics->getMinimum(), 1000),
                format::floor_epoch_seconds(timestamp_statistics->getMaximum(), 1000), timezone)) {
        return false;
    }
    auto min_value = datetime_v2_from_orc_millis(timestamp_statistics->getMinimum(),
                                                 timestamp_statistics->getMinimumNanos(), timezone);
    auto max_value = datetime_v2_from_orc_millis(timestamp_statistics->getMaximum(),
                                                 timestamp_statistics->getMaximumNanos(), timezone);
    if (!min_value.has_value() || !max_value.has_value()) {
        return false;
    }
    return set_validated_zone_map(Field::create_field<TYPE_DATETIMEV2>(*min_value),
                                  Field::create_field<TYPE_DATETIMEV2>(*max_value), zone_map);
}

int32_t decimal_scale_for_orc_type(const ::orc::Type& type) {
    return type.getPrecision() == 0 ? DECIMAL_SCALE_FOR_HIVE11 : cast_set<int32_t>(type.getScale());
}

std::optional<Decimal128V3> decimal_value_at_scale(const ::orc::Decimal& decimal,
                                                   int32_t target_scale) {
    if (decimal.scale == target_scale) {
        return Decimal128V3(to_int128(decimal.value));
    }
    if (decimal.scale < target_scale) {
        bool overflow = false;
        const auto scaled = ::orc::scaleUpInt128ByPowerOfTen(
                decimal.value, target_scale - decimal.scale, overflow);
        if (overflow) {
            return std::nullopt;
        }
        return Decimal128V3(to_int128(scaled));
    }

    const auto scale_diff = decimal.scale - target_scale;
    const auto scaled = ::orc::scaleDownInt128ByPowerOfTen(decimal.value, scale_diff);
    bool overflow = false;
    const auto restored = ::orc::scaleUpInt128ByPowerOfTen(scaled, scale_diff, overflow);
    if (overflow || restored != decimal.value) {
        return std::nullopt;
    }
    return Decimal128V3(to_int128(scaled));
}

bool set_decimal_zone_map(const ::orc::Type& type, const ::orc::ColumnStatistics& statistics,
                          segment_v2::ZoneMap* zone_map) {
    const auto* decimal_statistics =
            dynamic_cast<const ::orc::DecimalColumnStatistics*>(&statistics);
    if (decimal_statistics == nullptr || !decimal_statistics->hasMinimum() ||
        !decimal_statistics->hasMaximum()) {
        return false;
    }
    const auto min = decimal_statistics->getMinimum();
    const auto max = decimal_statistics->getMaximum();
    const auto expected_scale = decimal_scale_for_orc_type(type);
    const auto min_value = decimal_value_at_scale(min, expected_scale);
    const auto max_value = decimal_value_at_scale(max, expected_scale);
    if (!min_value.has_value() || !max_value.has_value()) {
        return false;
    }
    return set_validated_zone_map(Field::create_field<TYPE_DECIMAL128I>(*min_value),
                                  Field::create_field<TYPE_DECIMAL128I>(*max_value), zone_map);
}

bool build_zone_map_from_orc_statistics(const ::orc::Type& type,
                                        const ::orc::ColumnStatistics& statistics,
                                        const cctz::time_zone& timezone,
                                        bool enable_mapping_timestamp_tz,
                                        segment_v2::ZoneMap* zone_map) {
    DORIS_CHECK(zone_map != nullptr);
    zone_map->has_null = statistics.hasNull();
    zone_map->has_not_null = statistics.getNumberOfValues() > 0;
    if (!zone_map->has_not_null) {
        return true;
    }
    switch (type.getKind()) {
    case ::orc::TypeKind::BOOLEAN:
        return set_boolean_zone_map(statistics, zone_map);
    case ::orc::TypeKind::BYTE:
    case ::orc::TypeKind::SHORT:
    case ::orc::TypeKind::INT:
    case ::orc::TypeKind::LONG:
        return set_integer_zone_map(type, statistics, zone_map);
    case ::orc::TypeKind::FLOAT:
    case ::orc::TypeKind::DOUBLE:
        return set_floating_zone_map(type, statistics, zone_map);
    case ::orc::TypeKind::STRING:
    case ::orc::TypeKind::VARCHAR:
    case ::orc::TypeKind::CHAR:
        return set_string_zone_map(type, statistics, zone_map);
    case ::orc::TypeKind::DATE:
        return set_date_zone_map(statistics, zone_map);
    case ::orc::TypeKind::TIMESTAMP: {
        if (type.hasAttributeKey("iceberg.timestamp-unit") &&
            type.getAttributeValue("iceberg.timestamp-unit") == "NANOS") {
            // The microsecond statistics carrier cannot safely prune nanosecond values.
            return false;
        }
        // ORC stores timestamp statistics as wall-clock values in UTC coordinates. Restore them
        // with UTC so the session timezone does not shift the civil time.
        static const auto utc_time_zone = cctz::utc_time_zone();
        return set_timestamp_zone_map(statistics, utc_time_zone, false, zone_map);
    }
    case ::orc::TypeKind::TIMESTAMP_INSTANT:
        return set_timestamp_zone_map(statistics, timezone, enable_mapping_timestamp_tz, zone_map);
    case ::orc::TypeKind::DECIMAL:
        return set_decimal_zone_map(type, statistics, zone_map);
    default:
        return false;
    }
}

Status find_projected_minmax_leaf_in_type(const ::orc::Type& type,
                                          const format::LocalColumnIndex& projection,
                                          const ::orc::Type** leaf_type) {
    DORIS_CHECK(leaf_type != nullptr);
    if (projection.timestamp_ns) {
        return Status::NotSupported(
                "ORC timestamp statistics cannot distinguish Paimon nanoseconds");
    }
    if (projection.is_full() || projection.children.empty()) {
        if (type.getSubtypeCount() > 0) {
            return Status::NotSupported(
                    "ORC aggregate pushdown only supports primitive column kind {}",
                    static_cast<int>(type.getKind()));
        }
        *leaf_type = &type;
        return Status::OK();
    }
    if (projection.children.size() != 1) {
        return Status::NotSupported(
                "ORC aggregate pushdown only supports a single nested leaf under column kind {}",
                static_cast<int>(type.getKind()));
    }
    if (type.getKind() != ::orc::TypeKind::STRUCT) {
        return Status::NotSupported(
                "ORC aggregate pushdown only supports struct nested leaf projection, got kind {}",
                static_cast<int>(type.getKind()));
    }
    const auto& child_projection = projection.children[0];
    if (child_projection.local_id() < 0 ||
        child_projection.local_id() >= static_cast<int32_t>(type.getSubtypeCount())) {
        return Status::InvalidArgument("Invalid ORC aggregate child local id {} for kind {}",
                                       child_projection.local_id(),
                                       static_cast<int>(type.getKind()));
    }
    const auto* child_type = type.getSubtype(static_cast<uint64_t>(child_projection.local_id()));
    DORIS_CHECK(child_type != nullptr);
    return find_projected_minmax_leaf_in_type(*child_type, child_projection, leaf_type);
}

Status find_projected_minmax_leaf(const ::orc::Type& root_type,
                                  const format::LocalColumnIndex& projection,
                                  const ::orc::Type** leaf_type) {
    DORIS_CHECK(leaf_type != nullptr);
    if (root_type.getKind() != ::orc::TypeKind::STRUCT) {
        return Status::NotSupported("ORC aggregate pushdown requires top-level struct schema");
    }
    const auto file_column_id = projection.column_id();
    if (!file_column_id.is_valid() ||
        file_column_id.value() >= static_cast<int32_t>(root_type.getSubtypeCount())) {
        return Status::InvalidArgument("Invalid ORC aggregate column id {}",
                                       file_column_id.value());
    }
    const auto* column_type = root_type.getSubtype(static_cast<uint64_t>(file_column_id.value()));
    DORIS_CHECK(column_type != nullptr);
    return find_projected_minmax_leaf_in_type(*column_type, projection, leaf_type);
}

} // namespace

// OrcReaderScanState has external linkage, so GCC requires its member types to stay
// outside the anonymous namespace (-Wsubobject-linkage).
// Keep SDK workarounds and their scan requirements in one plan. SerDes receive only the
// resulting decode context and never need to infer which reader strategy produced a batch.
class OrcTimestampReadPlan {
public:
    void configure(const ::orc::Type& file_schema,
                   const std::vector<format::LocalColumnId>& read_columns,
                   const cctz::time_zone& session_timezone, bool projected_nanos) {
        _context = OrcTimestampDecodeContext(session_timezone);
        // An unprojected NANOS sibling can affect the SDK's ordinary timestamp decoding.
        const bool needs_writer_timezone =
                (projected_nanos || orc_serde_utils::has_nanosecond_timestamp(file_schema)) &&
                std::ranges::any_of(read_columns, [&](const auto column_id) {
                    return !is_virtual_column(column_id) &&
                           has_timestamp(*file_schema.getSubtype(column_id.value()), false);
                });
        _timezone_source =
                needs_writer_timezone ? TimezoneSource::STRIPE_WRITER : TimezoneSource::SESSION;
    }

    bool requires_stripe_reader() const {
        return _timezone_source == TimezoneSource::STRIPE_WRITER;
    }

    bool requires_dense_decoding(const ::orc::Type& column_type) const {
        // The pinned SDK's selected timestamp decoder checks a fraction at the wrong row index.
        // Decode timestamp leaders densely while retaining lazy reads for other followers.
        return requires_stripe_reader() && has_timestamp(column_type, true);
    }

    Status configure_stripe(const ::orc::StripeInformation& stripe, ::orc::WriterId writer,
                            ::orc::RowReaderOptions* options) {
        DORIS_CHECK(requires_stripe_reader());
        const auto& name = stripe.getWriterTimezone();
        const auto writer_timezone = name.empty() ? "GMT" : name;
        if (!TimezoneUtils::find_cctz_time_zone(writer_timezone, _context.reader_timezone)) {
            return Status::InvalidArgument("Unknown ORC stripe writer timezone: {}",
                                           writer_timezone);
        }
        // Matching zones preserves the SDK's UTC carrier until its negative-fraction correction
        // is complete. SerDes then apply historical offsets to that original second with cctz.
        options->setTimezoneName(writer_timezone);
        if (writer == ::orc::ORC_JAVA_WRITER) {
            // Java and C++ ancient carriers differ. Preserve the SDK Java writer rules
            // instead of applying cctz LMT to a Java standard-offset carrier.
            const auto* timezone = &::orc::getTimezoneByName(writer_timezone);
            _context.writer_timezone = [timezone,
                                        zones = std::unordered_map<int64_t, cctz::time_zone> {}](
                                               int64_t seconds) mutable {
                const auto offset = timezone->getVariant(seconds).gmtOffset;
                auto it = zones.find(offset);
                if (it == zones.end()) {
                    // Cache the few SDK offsets; fixed_time_zone takes a global cache lock.
                    it = zones.emplace(offset, cctz::fixed_time_zone(cctz::seconds(offset))).first;
                }
                return it->second;
            };
        }
        return Status::OK();
    }

    const OrcTimestampDecodeContext& decode_context() const { return _context; }

private:
    enum class TimezoneSource { SESSION, STRIPE_WRITER };

    static bool has_timestamp(const ::orc::Type& type, bool include_instant) {
        if (type.getKind() == ::orc::TIMESTAMP ||
            (include_instant && type.getKind() == ::orc::TIMESTAMP_INSTANT)) {
            return true;
        }
        for (uint64_t child = 0; child < type.getSubtypeCount(); ++child) {
            if (has_timestamp(*type.getSubtype(child), include_instant)) {
                return true;
            }
        }
        return false;
    }

    TimezoneSource _timezone_source = TimezoneSource::SESSION;
    OrcTimestampDecodeContext _context {cctz::utc_time_zone()};
};

class OrcReader::OrcFilterImpl final : public ::orc::ORCFilter {
public:
    explicit OrcFilterImpl(OrcReader* reader) : _reader(reader) {}

    void filter(::orc::ColumnVectorBatch& data, uint16_t* sel, uint16_t size,
                void* arg) const override {
        THROW_IF_ERROR(_reader->_filter_orc_batch(data, sel, size, arg));
    }

private:
    OrcReader* _reader = nullptr;
};

// Per-open mutable ORC state. close() publishes counters first, then resets this
// object so the reader can be opened again without carrying stale scan state.
// Batches between two measured-order rechecks of the scan conjuncts.
constexpr int64_t kScanConjunctReorderIntervalBatches = 16;

struct OrcReaderScanState {
    struct StripeRange {
        uint64_t first_stripe = 0;
        uint64_t last_stripe = 0;
        uint64_t offset = 0;
        uint64_t length = 0;
        uint64_t first_row = 0;
        uint64_t end_row = 0;
        bool disable_sarg = false;
    };

    std::unique_ptr<::orc::Reader> reader;
    std::shared_ptr<const OrcSharedFileContext> file_context;
    const ::orc::Type* root_type = nullptr;
    ::orc::ReaderMetrics reader_metrics;
    int64_t footer_read_calls = 0;
    int64_t footer_cache_hits = 0;
    ::orc::RowReaderOptions row_reader_options; // projection + filter + SARG + stripe range
    ::orc::RowReaderOptions active_row_reader_options;
    std::string timezone = TimezoneUtils::default_time_zone;
    cctz::time_zone timezone_obj;
    OrcTimestampReadPlan timestamp_plan;
    std::unique_ptr<::orc::RowReader> row_reader;
    const ::orc::Type* selected_type = nullptr;
    std::unique_ptr<::orc::ColumnVectorBatch> batch;

    std::vector<format::LocalColumnId> read_columns;
    DataTypes read_types;
    std::map<format::LocalColumnId, size_t> column_to_selected_batch_index;

    uint64_t current_batch_first_row = 0;
    uint64_t row_reader_range_first_row = 0;
    uint64_t row_reader_range_end_row = 0;
    uint64_t row_reader_range_rows = 0;
    uint64_t condition_cache_next_row = 0;
    std::shared_ptr<ConditionCacheContext> condition_cache_ctx;

    Block orc_lazy_predicate_block;
    std::vector<size_t> orc_lazy_selected_rows;
    size_t orc_lazy_input_rows = 0;
    bool enable_lazy_materialization = true;
    bool enable_filter_by_min_max = true;
    // Scan-level execution of the residual conjuncts. The request order is left untouched because
    // the metadata-pruning safe prefix and the dictionary filter read it as a fence.
    bool reorder_scan_conjuncts_by_cost = false;
    bool execute_scan_conjuncts_selective = false;
    bool adaptively_reorder_scan_conjuncts = false;
    bool scan_conjunct_order_initialized = false;
    VExprContextSPtrs ordered_scan_conjuncts;
    int64_t scan_conjunct_batches = 0;
    bool orc_lazy_read_enabled = false;
    bool orc_lazy_selection_valid = false;
    OrcSargBuildOptions sarg_build_options;

    std::vector<uint64_t> decoded_date_column_ids;
    std::vector<StripeRange> selected_stripe_ranges;
    size_t current_stripe_range = 0;
    bool stripe_ranges_applied = false;
    size_t next_row_id = 0;

    bool row_reader_created = false;
};

// Dictionary rejection is independent of SARG min/max pruning: an absent value can lie
// between both bounds. Retain per-stripe matches to filter encoded rows before string expansion.
class OrcReader::StringDictFilterImpl final : public ::orc::StringDictFilter {
public:
    explicit StringDictFilterImpl(OrcReader* reader) : _reader(reader) {
        const auto& request = *_reader->_request;
        // Phase-two fetches must materialize every requested physical row.
        if (request.row_ids.has_value()) {
            return;
        }
        const auto safe_count =
                std::min(request.metadata_pruning_safe_conjunct_count, request.conjuncts.size());
        for (size_t i = 0; i < safe_count; ++i) {
            _add_predicate(request.conjuncts[i]);
        }
        if (_columns.empty()) {
            return;
        }
        // The SDK's depth-first dotted-path map uses last-write wins: root "a.b" can name
        // nested a.b instead. Resolve requested names once and retain only matching physical IDs.
        std::unordered_map<std::string, uint64_t> sdk_type_ids;
        for (const auto& [id, column] : _columns) {
            sdk_type_ids.emplace(column.name, id);
        }
        const auto resolve_names = [&](auto&& self, const ::orc::Type& type,
                                       const std::string& prefix) -> void {
            for (uint64_t i = 0; i < type.getSubtypeCount(); ++i) {
                const auto& child = *type.getSubtype(i);
                auto path = prefix;
                if (type.getKind() == ::orc::STRUCT) {
                    path = type.getColumnId() == 0 ? type.getFieldName(i)
                                                   : prefix + "." + type.getFieldName(i);
                    if (const auto it = sdk_type_ids.find(path); it != sdk_type_ids.end()) {
                        it->second = child.getColumnId();
                    }
                }
                self(self, child, path);
            }
        };
        resolve_names(resolve_names, *_reader->_state->root_type, "");
        std::erase_if(_columns, [&](const auto& entry) {
            return sdk_type_ids.at(entry.second.name) != entry.first;
        });
    }

    bool empty() const { return _columns.empty(); }
    bool has_matches() const { return !_stripe_matches.empty(); }

    void fillDictFilterColumnNames(std::unique_ptr<::orc::StripeInformation>,
                                   std::list<std::string>& names) const override {
        for (const auto& [id, column] : _columns) {
            names.push_back(column.name);
        }
    }

    void onStringDictsLoaded(
            std::unordered_map<std::string, ::orc::StringDictionary*>& dictionaries,
            bool* stripe_filtered) const override {
        SCOPED_RAW_TIMER(&_reader->_reader_statistics.dict_filter_rewrite_time);
        *stripe_filtered = false;
        // Encodings and dictionary IDs are stripe-local, including dictionary-to-direct transitions.
        _stripe_matches.clear();
        for (const auto& [id, column] : _columns) {
            const auto it = dictionaries.find(column.name);
            // A later stripe may use direct encoding for a column that previously had a dictionary.
            if (it == dictionaries.end()) {
                continue;
            }
            bool has_match = false;
            THROW_IF_ERROR(_has_match(column, *it->second, &has_match, &_stripe_matches[id]));
            if (!has_match) {
                *stripe_filtered = true;
                if (_reader->_profile != nullptr) {
                    COUNTER_UPDATE(_reader->_orc_profile.dictionary_stripes_filtered, 1);
                }
                return;
            }
        }
    }

    Status select_rows(const ::orc::StructVectorBatch& batch, size_t rows,
                       std::vector<size_t>* selected) const {
        IColumn::Filter keep(rows, 1);
        for (const auto& [id, matches] : _stripe_matches) {
            const auto& column = _columns.at(id);
            const auto batch_index =
                    _reader->_state->column_to_selected_batch_index.at(column.local_id);
            const auto* encoded =
                    dynamic_cast<const ::orc::EncodedStringVectorBatch*>(batch.fields[batch_index]);
            // A direct-encoded stripe has no usable dictionary IDs even if a prior stripe did.
            if (encoded == nullptr || !encoded->isEncoded) {
                continue;
            }
            for (size_t row = 0; row < rows; ++row) {
                if (encoded->hasNulls && !encoded->notNull[row]) {
                    keep[row] &= matches.back();
                    continue;
                }
                const auto index = encoded->index[row];
                // Corrupt row codes must not index past the validated dictionary domain.
                if (index < 0 || static_cast<uint64_t>(index) >= matches.size() - 1) {
                    return Status::Corruption("Invalid ORC dictionary index {} for column {}",
                                              index, column.name);
                }
                keep[row] &= matches[index];
            }
        }
        selected->clear();
        selected->reserve(rows);
        for (size_t row = 0; row < rows; ++row) {
            if (keep[row] != 0) {
                selected->push_back(row);
            }
        }
        return Status::OK();
    }

private:
    struct DictionaryColumn {
        std::string name;
        format::LocalColumnId local_id;
        size_t position = 0;
        DataTypePtr type;
        VExprContextSPtrs conjuncts;
    };

    void _add_predicate(const VExprContextSPtr& conjunct) {
        const auto& root = conjunct->root();
        const auto& children = root->children();
        // Only direct slot/literal comparisons and IN lists are stable dictionary predicates.
        // Casts, multi-column expressions and mutable runtime filters retain row-level evaluation.
        if ((root->node_type() != TExprNodeType::BINARY_PRED &&
             root->node_type() != TExprNodeType::IN_PRED) ||
            root->is_rf_wrapper() || children.size() < 2 || !children[0]->is_slot_ref() ||
            !std::ranges::all_of(children.begin() + 1, children.end(),
                                 [](const auto& child) { return child->is_literal(); })) {
            return;
        }
        const auto* slot = assert_cast<const VSlotRef*>(children[0].get());
        const auto& request = *_reader->_request;
        const auto column = std::ranges::find_if(request.local_positions, [&](const auto& entry) {
            return static_cast<int64_t>(entry.second.value()) == slot->column_id();
        });
        if (column == request.local_positions.end() || is_virtual_column(column->first)) {
            return;
        }
        const auto id = column->first.value();
        const auto& type = *_reader->_state->root_type->getSubtype(id);
        // CHAR padding and binary logical annotations need their own physical-to-value rules.
        if (type.getKind() != ::orc::STRING && type.getKind() != ::orc::VARCHAR) {
            return;
        }
        auto& target = _columns[type.getColumnId()];
        target.name = _reader->_state->root_type->getFieldName(id);
        target.local_id = column->first;
        target.position = column->second.value();
        target.type = _reader->_convert_to_doris_type(type);
        target.conjuncts.push_back(conjunct);
    }

    Status _has_match(const DictionaryColumn& column, ::orc::StringDictionary& dictionary,
                      bool* has_match, std::vector<uint8_t>* matches) const {
        DBUG_EXECUTE_IF("OrcReader::dictionary_loaded", DBUG_RUN_CALLBACK(&dictionary));
        const auto offset_count = dictionary.dictionaryOffset.size();
        const auto* offsets = dictionary.dictionaryOffset.data();
        // Validate the whole dictionary before reading entries or retaining their match bits.
        // Empty, decreasing or oversized offsets can underflow counts/lengths or read past the blob.
        if (offset_count == 0 || offsets[0] != 0) {
            return Status::Corruption(
                    "Invalid ORC dictionary offsets for column {}: missing zero sentinel",
                    column.name);
        }
        for (size_t i = 1; i < offset_count; ++i) {
            if (offsets[i] < offsets[i - 1] ||
                std::cmp_greater(offsets[i], dictionary.dictionaryBlob.size())) {
                return Status::Corruption(
                        "Invalid ORC dictionary offsets for column {} at entry {}", column.name, i);
            }
        }
        const auto value_count = offset_count - 1;
        matches->assign(value_count + 1, 0);
        *has_match = false;
        const auto batch_size = _reader->_read_batch_size();
        // Include NULL because dictionaries contain only non-null values. A null-safe predicate
        // may accept NULL even when no dictionary value matches. Bound each temporary string block.
        for (size_t offset = 0; offset <= value_count; offset += batch_size) {
            const auto rows = std::min<size_t>(batch_size, value_count + 1 - offset);
            auto values = column.type->create_column();
            auto& nullable = assert_cast<ColumnNullable&>(*values);
            auto& strings = assert_cast<ColumnString&>(nullable.get_nested_column());
            for (size_t row = 0; row < rows; ++row) {
                const auto index = offset + row;
                if (index == value_count) {
                    nullable.insert_default();
                } else {
                    char* data = nullptr;
                    int64_t length = 0;
                    dictionary.getValueByIndex(index, data, length);
                    strings.insert_data(length == 0 ? "" : data, length);
                    nullable.get_null_map_data().push_back(0);
                }
            }
            Block block;
            for (size_t position = 0; position < _reader->_state->read_types.size(); ++position) {
                block.insert({column.type->create_column_const_with_default_value(rows),
                              column.type, ""});
            }
            block.replace_by_position(column.position, std::move(values));
            IColumn::Filter keep(rows, 1);
            for (const auto& conjunct : column.conjuncts) {
                IColumn::Filter filter(rows, 1);
                bool filter_all = false;
                RETURN_IF_ERROR(
                        conjunct->execute_filter(&block, filter.data(), rows, false, &filter_all));
                for (size_t row = 0; row < rows; ++row) {
                    keep[row] &= filter[row];
                }
            }
            if (_reader->_profile != nullptr) {
                COUNTER_UPDATE(_reader->_orc_profile.dictionary_values_evaluated, rows);
            }
            for (size_t row = 0; row < rows; ++row) {
                (*matches)[offset + row] = keep[row];
                *has_match |= keep[row] != 0;
            }
        }
        return Status::OK();
    }

    OrcReader* _reader;
    std::map<uint64_t, DictionaryColumn> _columns;
    mutable std::map<uint64_t, std::vector<uint8_t>> _stripe_matches;
};

OrcReader::OrcReader(std::shared_ptr<io::FileSystemProperties>& system_properties,
                     std::unique_ptr<io::FileDescription>& file_description,
                     std::shared_ptr<io::IOContext> io_ctx, RuntimeProfile* profile,
                     std::optional<format::GlobalRowIdContext> global_rowid_context,
                     bool enable_mapping_timestamp_tz,
                     std::shared_ptr<const FileContext> file_context, int64_t format_split_id,
                     int64_t format_split_id_end)
        : FileReader(system_properties, file_description, io_ctx, profile),
          _global_rowid_context(std::move(global_rowid_context)),
          _enable_mapping_timestamp_tz(enable_mapping_timestamp_tz),
          _file_context(std::move(file_context)),
          _format_split_id(format_split_id),
          _format_split_id_end(format_split_id_end) {}

OrcReader::~OrcReader() = default;

void OrcReader::set_batch_size(size_t batch_size) {
    _batch_size = std::max<size_t>(1, batch_size);
}

size_t OrcReader::_read_batch_size() const {
    // RowID fetch must not decode sequential rows following the requested position.
    return _request != nullptr && _request->row_ids.has_value()
                   ? 1
                   : std::min<uint64_t>(_batch_size, MAX_ORC_READ_BATCH_SIZE);
}

// Expose ORC pruning and lazy-read statistics in RuntimeProfile. These counters
// are the quickest way to confirm whether SARG/stripe pruning actually fired.
void OrcReader::_init_profile() {
    if (_profile == nullptr) {
        return;
    }

    static const char* orc_profile = "OrcReader";
    file_scan_profile::ensure_hierarchy(_profile);
    _orc_profile.total_time =
            ADD_CHILD_TIMER_WITH_LEVEL(_profile, orc_profile, file_scan_profile::FILE_READER, 1);
    _orc_profile.row_readers_created = ADD_CHILD_COUNTER_WITH_LEVEL(
            _profile, "OrcRowReadersCreated", TUnit::UNIT, orc_profile, 1);
    _orc_profile.dictionary_stripes_filtered = ADD_CHILD_COUNTER_WITH_LEVEL(
            _profile, "DictionaryStripesFiltered", TUnit::UNIT, orc_profile, 1);
    _orc_profile.dictionary_values_evaluated = ADD_CHILD_COUNTER_WITH_LEVEL(
            _profile, "DictionaryValuesEvaluated", TUnit::UNIT, orc_profile, 1);
    // Counter names are global to the scanner profile even when their parents differ. Keep ORC
    // footer deltas separate from Parquet when both formats share the same scanner profile.
    _orc_profile.file_footer_read_calls = ADD_CHILD_COUNTER_WITH_LEVEL(
            _profile, "OrcFileFooterReadCalls", TUnit::UNIT, orc_profile, 1);
    _orc_profile.file_footer_cache_hits = ADD_CHILD_COUNTER_WITH_LEVEL(
            _profile, "OrcFileFooterHitCache", TUnit::UNIT, orc_profile, 1);
    _orc_profile.stripe_statistics_parses = ADD_CHILD_COUNTER_WITH_LEVEL(
            _profile, "OrcStripeStatisticsParses", TUnit::UNIT, orc_profile, 1);
    _orc_profile.stripe_statistics_evaluations = ADD_CHILD_COUNTER_WITH_LEVEL(
            _profile, "OrcStripeStatisticsEvaluations", TUnit::UNIT, orc_profile, 1);
    _orc_profile.file_tail_parses = ADD_CHILD_COUNTER_WITH_LEVEL(_profile, "OrcFileTailParses",
                                                                 TUnit::UNIT, orc_profile, 1);
    _orc_profile.stripe_directory_entries = ADD_CHILD_COUNTER_WITH_LEVEL(
            _profile, "OrcStripeDirectoryEntries", TUnit::UNIT, orc_profile, 1);
    _orc_profile.row_reader_stripe_visits = ADD_CHILD_COUNTER_WITH_LEVEL(
            _profile, "OrcRowReaderStripeVisits", TUnit::UNIT, orc_profile, 1);
    _orc_profile.reader_call =
            ADD_CHILD_COUNTER_WITH_LEVEL(_profile, "ReaderCall", TUnit::UNIT, orc_profile, 1);
    _orc_profile.reader_inclusive_latency_us = ADD_CHILD_COUNTER_WITH_LEVEL(
            _profile, "ReaderInclusiveLatencyUs", TUnit::UNIT, orc_profile, 1);
    _orc_profile.decompression_call = ADD_CHILD_COUNTER_WITH_LEVEL(_profile, "DecompressionCall",
                                                                   TUnit::UNIT, orc_profile, 1);
    _orc_profile.decompression_latency_us = ADD_CHILD_COUNTER_WITH_LEVEL(
            _profile, "DecompressionLatencyUs", TUnit::UNIT, orc_profile, 1);
    _orc_profile.decoding_call =
            ADD_CHILD_COUNTER_WITH_LEVEL(_profile, "DecodingCall", TUnit::UNIT, orc_profile, 1);
    _orc_profile.decoding_latency_us = ADD_CHILD_COUNTER_WITH_LEVEL(_profile, "DecodingLatencyUs",
                                                                    TUnit::UNIT, orc_profile, 1);
    _orc_profile.byte_decoding_call =
            ADD_CHILD_COUNTER_WITH_LEVEL(_profile, "ByteDecodingCall", TUnit::UNIT, orc_profile, 1);
    _orc_profile.byte_decoding_latency_us = ADD_CHILD_COUNTER_WITH_LEVEL(
            _profile, "ByteDecodingLatencyUs", TUnit::UNIT, orc_profile, 1);
    _orc_profile.io_count =
            ADD_CHILD_COUNTER_WITH_LEVEL(_profile, "IOCount", TUnit::UNIT, orc_profile, 1);
    _orc_profile.io_blocking_latency_us = ADD_CHILD_COUNTER_WITH_LEVEL(
            _profile, "IOBlockingLatencyUs", TUnit::UNIT, orc_profile, 1);
    _orc_profile.selected_row_group_count = ADD_CHILD_COUNTER_WITH_LEVEL(
            _profile, "SelectedRowGroupCount", TUnit::UNIT, orc_profile, 1);
    _orc_profile.evaluated_row_group_count = ADD_CHILD_COUNTER_WITH_LEVEL(
            _profile, "EvaluatedRowGroupCount", TUnit::UNIT, orc_profile, 1);
    _orc_profile.read_row_count =
            ADD_CHILD_COUNTER_WITH_LEVEL(_profile, "ReadRowCount", TUnit::UNIT, orc_profile, 1);
    // RuntimeProfile counter names are flat; format-qualified names keep ORC ownership stable when
    // one scan profile also initializes Parquet counters in either order.
    _orc_profile.filtered_row_groups = ADD_CHILD_COUNTER_WITH_LEVEL(
            _profile, "OrcRowGroupsFiltered", TUnit::UNIT, orc_profile, 1);
    _orc_profile.filtered_row_groups_by_min_max = ADD_CHILD_COUNTER_WITH_LEVEL(
            _profile, "OrcRowGroupsFilteredByMinMax", TUnit::UNIT, orc_profile, 1);
    _orc_profile.read_row_groups = ADD_CHILD_COUNTER_WITH_LEVEL(_profile, "OrcRowGroupsReadNum",
                                                                TUnit::UNIT, orc_profile, 1);
    _orc_profile.filtered_group_rows = ADD_CHILD_COUNTER_WITH_LEVEL(
            _profile, "OrcFilteredRowsByGroup", TUnit::UNIT, orc_profile, 1);
    _orc_profile.lazy_read_filtered_rows = ADD_CHILD_COUNTER_WITH_LEVEL(
            _profile, "OrcFilteredRowsByLazyRead", TUnit::UNIT, orc_profile, 1);
    _orc_profile.filtered_bytes = ADD_CHILD_COUNTER_WITH_LEVEL(_profile, "OrcFilteredBytes",
                                                               TUnit::BYTES, orc_profile, 1);
    _orc_profile.open_file_num =
            ADD_CHILD_COUNTER_WITH_LEVEL(_profile, "OrcFileNum", TUnit::UNIT, orc_profile, 1);
}

void OrcReader::_collect_profile() const {
    if (_state == nullptr) {
        return;
    }

    const auto& reader_metrics = _state->reader_metrics;
    const uint64_t read_row_count = orc_read_row_count(reader_metrics);
    if (_profile != nullptr) {
        COUNTER_UPDATE(_orc_profile.file_tail_parses,
                       orc_metric_value(reader_metrics.FileTailParseCount));
        COUNTER_UPDATE(_orc_profile.stripe_directory_entries,
                       orc_metric_value(reader_metrics.StripeDirectoryEntryCount));
        COUNTER_UPDATE(_orc_profile.row_reader_stripe_visits,
                       orc_metric_value(reader_metrics.RowReaderStripeVisitCount));
        COUNTER_UPDATE(_orc_profile.stripe_statistics_parses,
                       orc_metric_value(reader_metrics.MetadataParseCount));
        COUNTER_UPDATE(_orc_profile.stripe_statistics_evaluations,
                       orc_metric_value(reader_metrics.StripeStatisticsEvaluationCount));
        COUNTER_UPDATE(_orc_profile.reader_call, orc_metric_value(reader_metrics.ReaderCall));
        COUNTER_UPDATE(_orc_profile.reader_inclusive_latency_us,
                       orc_metric_value(reader_metrics.ReaderInclusiveLatencyUs));
        COUNTER_UPDATE(_orc_profile.decompression_call,
                       orc_metric_value(reader_metrics.DecompressionCall));
        COUNTER_UPDATE(_orc_profile.decompression_latency_us,
                       orc_metric_value(reader_metrics.DecompressionLatencyUs));
        COUNTER_UPDATE(_orc_profile.decoding_call, orc_metric_value(reader_metrics.DecodingCall));
        COUNTER_UPDATE(_orc_profile.decoding_latency_us,
                       orc_metric_value(reader_metrics.DecodingLatencyUs));
        COUNTER_UPDATE(_orc_profile.byte_decoding_call,
                       orc_metric_value(reader_metrics.ByteDecodingCall));
        COUNTER_UPDATE(_orc_profile.byte_decoding_latency_us,
                       orc_metric_value(reader_metrics.ByteDecodingLatencyUs));
        COUNTER_UPDATE(_orc_profile.io_count, orc_metric_value(reader_metrics.IOCount));
        COUNTER_UPDATE(_orc_profile.io_blocking_latency_us,
                       orc_metric_value(reader_metrics.IOBlockingLatencyUs));
        int64_t selected_row_group_count = orc_metric_value(reader_metrics.SelectedRowGroupCount);
        int64_t evaluated_row_group_count = orc_metric_value(reader_metrics.EvaluatedRowGroupCount);
        if (_reader_statistics.filtered_row_groups > 0) {
            selected_row_group_count = _reader_statistics.read_row_groups;
            evaluated_row_group_count =
                    _reader_statistics.filtered_row_groups + _reader_statistics.read_row_groups;
        }
        COUNTER_UPDATE(_orc_profile.selected_row_group_count, selected_row_group_count);
        COUNTER_UPDATE(_orc_profile.evaluated_row_group_count, evaluated_row_group_count);
        COUNTER_UPDATE(_orc_profile.read_row_count, read_row_count);
        COUNTER_UPDATE(_orc_profile.filtered_row_groups, _reader_statistics.filtered_row_groups);
        COUNTER_UPDATE(_orc_profile.filtered_row_groups_by_min_max,
                       _reader_statistics.filtered_row_groups_by_min_max);
        COUNTER_UPDATE(_orc_profile.read_row_groups, _reader_statistics.read_row_groups);
        COUNTER_UPDATE(_orc_profile.filtered_group_rows, _reader_statistics.filtered_group_rows);
        COUNTER_UPDATE(_orc_profile.lazy_read_filtered_rows,
                       _reader_statistics.lazy_read_filtered_rows);
        COUNTER_UPDATE(_orc_profile.filtered_bytes, _reader_statistics.filtered_bytes);
        COUNTER_UPDATE(_orc_profile.open_file_num, _reader_statistics.open_file_num);
        COUNTER_UPDATE(_orc_profile.file_footer_read_calls, _state->footer_read_calls);
        COUNTER_UPDATE(_orc_profile.file_footer_cache_hits, _state->footer_cache_hits);
    }
    if (_io_ctx != nullptr && _io_ctx->file_reader_stats != nullptr) {
        _io_ctx->file_reader_stats->read_rows += read_row_count;
    }
}

format::ColumnDefinition OrcReader::row_position_column_definition() {
    return format::row_position_column_definition();
}

Status OrcReader::init(RuntimeState* state) {
    _init_profile();
    SCOPED_TIMER(_orc_profile.total_time);
    RETURN_IF_ERROR(format::FileReader::init(state));
    if (_batch_size == 0) {
        // Session limits still apply when no adaptive cap was supplied before init().
        _batch_size = std::max(1, state->batch_size());
    }
    _state = std::make_unique<OrcReaderScanState>();
    _uuid_column_ids.clear();
    DORIS_CHECK(TimezoneUtils::find_cctz_time_zone(_state->timezone, _state->timezone_obj));
    if (state != nullptr) {
        _state->enable_lazy_materialization = state->query_options().enable_orc_lazy_mat;
        _state->enable_filter_by_min_max = state->query_options().enable_orc_filter_by_min_max;
        _state->reorder_scan_conjuncts_by_cost =
                state->query_options().enable_scan_conjunct_reorder;
        _state->execute_scan_conjuncts_selective =
                state->query_options().enable_scan_selective_filter;
        _state->adaptively_reorder_scan_conjuncts =
                state->query_options().enable_scan_adaptive_reorder;
        _state->timezone = state->timezone();
        _state->timezone_obj = state->timezone_obj();
        if (state->query_options().__isset.max_pushdown_conditions_per_column) {
            _state->sarg_build_options.max_pushdown_conditions_per_column =
                    state->query_options().max_pushdown_conditions_per_column;
        }
    }

    auto* meta_cache = ExecEnv::GetInstance()->file_meta_cache();
    // Preserve the V1 identity policy, including its file-size fallback when mtime is absent.
    auto cache_key = FileMetaCache::get_key(_file_reader, *_file_description);
    // The shared cache also contains Parquet objects and legacy ORC strings under other keys.
    // Keep serialized V2 tails in their own domain so a hit always has the expected value type.
    const bool cache_enabled = meta_cache != nullptr && meta_cache->enabled();
    cache_key.append("\0orc-v2-tail", 12);
    OrcFileInputStreamOptions input_stream_options;
    const auto natural_read_size_mb = config::orc_natural_read_size_mb;
    if (natural_read_size_mb <= 0 || natural_read_size_mb > 1024) {
        return Status::InvalidArgument(
                "Invalid orc_natural_read_size_mb {}, valid range is [1, 1024]",
                natural_read_size_mb);
    }
    input_stream_options.natural_read_size = static_cast<uint64_t>(natural_read_size_mb) << 20;
    if (state != nullptr) {
        input_stream_options.once_max_read_bytes = state->query_options().orc_once_max_read_bytes;
        input_stream_options.max_merge_distance_bytes =
                state->query_options().orc_max_merge_distance_bytes;
    }
    auto create_reader = [&](const OrcSharedFileContext* shared_context,
                             std::unique_ptr<::orc::Reader>* reader) -> Status {
        DORIS_CHECK(reader != nullptr);
        ::orc::ReaderOptions options;
        ObjLRUCache::CacheHandle cache_handle;
        const bool cache_hit = shared_context == nullptr && cache_enabled &&
                               meta_cache->lookup(cache_key, &cache_handle);
        options.setMemoryPool(*ExecEnv::GetInstance()->orc_memory_pool());
        options.setReaderMetrics(&_state->reader_metrics);
        if (shared_context != nullptr) {
            // Re-parsing a serialized tail in every one-stripe child turns file-wide SDK setup
            // quadratic. Share parsed metadata and prefixes; streams, schema and SARG stay private.
            options.setSharedFileTail(shared_context->file_tail);
            options.setSharedStripeStatistics(shared_context->stripe_statistics);
        } else if (cache_hit) {
            options.setSerializedFileTail(*cache_handle.data<std::string>());
        }
        auto input_stream =
                std::make_unique<OrcFileInputStream>(_file_description->path, _file_reader,
                                                     _io_ctx.get(), _profile, input_stream_options);
        try {
            *reader = ::orc::createReader(std::move(input_stream), options);
        } catch (const std::exception& e) {
            if (is_orc_stop(_io_ctx.get(), e)) {
                return Status::EndOfFile("stop");
            }
            const std::string err_msg = e.what();
            if (err_msg.find("No such file or directory") != std::string::npos ||
                err_msg.find("NoSuchKey") != std::string::npos) {
                return Status::NotFound(err_msg);
            }
            return Status::InternalError("Failed to open ORC file {}: {}", _file_description->path,
                                         err_msg);
        }
        // Parent contexts retain the existing process-wide tail cache policy. A child uses its
        // parent's tail without reporting another physical footer read or process-cache lookup.
        if (shared_context == nullptr) {
            if (cache_hit) {
                ++_reader_statistics.file_footer_hit_cache;
                ++_state->footer_cache_hits;
            } else {
                ++_reader_statistics.file_footer_read_calls;
                ++_state->footer_read_calls;
                if (cache_enabled) {
                    meta_cache->insert(cache_key,
                                       new std::string((*reader)->getSerializedFileTail()),
                                       &cache_handle);
                }
            }
        }
        return Status::OK();
    };

    const int64_t resolved_mtime =
            _file_description->mtime != 0 ? _file_description->mtime : _file_reader->mtime();
    const int64_t resolved_file_size = _file_description->file_size >= 0
                                               ? _file_description->file_size
                                               : cast_set<int64_t>(_file_reader->size());
    const bool has_stable_identity = resolved_mtime != 0 || _file_description->is_immutable;
    const auto reader_path = _file_reader->path().native();
    const std::string file_identity = fmt::format(
            "orc::fs[{}]={}::path[{}]={}::mtime={}::size={}::immutable={}",
            _file_description->fs_name.size(), _file_description->fs_name, reader_path.size(),
            reader_path, resolved_mtime, resolved_file_size, _file_description->is_immutable);
    auto build_context = [&](const ::orc::Reader& reader,
                             std::shared_ptr<const FileContext>* result) -> Status {
        DORIS_CHECK(result != nullptr);
        auto context = std::make_shared<OrcSharedFileContext>();
        context->file_identity = file_identity;
        context->has_stable_identity = has_stable_identity;
        context->stripe_statistics = reader.getSharedStripeStatistics();
        context->file_tail = reader.getSharedFileTail();
        try {
            const auto stripe_count = reader.getNumberOfStripes();
            context->stripes.reserve(stripe_count);
            uint64_t first_row = 0;
            for (uint64_t stripe_id = 0; stripe_id < stripe_count; ++stripe_id) {
                const auto stripe = reader.getStripe(stripe_id);
                DORIS_CHECK(stripe != nullptr);
                context->stripes.push_back({.offset = stripe->getOffset(),
                                            .length = stripe->getLength(),
                                            .rows = stripe->getNumberOfRows(),
                                            .first_row = first_row});
                first_row += context->stripes.back().rows;
            }
        } catch (const std::exception& e) {
            return Status::InternalError("Failed to cache ORC file context for {}: {}",
                                         _file_description->path, e.what());
        }
        *result = std::move(context);
        return Status::OK();
    };

    std::shared_ptr<const FileContext> resolved_context = std::move(_file_context);
    std::unique_ptr<::orc::Reader> loaded_reader;
    if (resolved_context == nullptr) {
        RETURN_IF_ERROR(create_reader(nullptr, &loaded_reader));
        RETURN_IF_ERROR(build_context(*loaded_reader, &resolved_context));
    }

    if (resolved_context != nullptr) {
        _state->file_context =
                std::dynamic_pointer_cast<const OrcSharedFileContext>(resolved_context);
        if (_state->file_context == nullptr) {
            return Status::InvalidArgument("ORC split has an incompatible file context");
        }
        if (_state->file_context->file_identity != file_identity) {
            return Status::InvalidArgument("ORC split file context does not match file identity");
        }
        if (loaded_reader != nullptr) {
            // The parent keeps the reader that produced the context. Children retain the parsed
            // tail without retaining the parent reader or its stream.
            _state->reader = std::move(loaded_reader);
        } else {
            RETURN_IF_ERROR(create_reader(_state->file_context.get(), &_state->reader));
        }
    }
    _state->root_type = &_state->reader->getType();
    return Status::OK();
}

void OrcReader::_extend_condition_cache_context_for_current_range() {
    if (_state->condition_cache_ctx == nullptr ||
        _state->condition_cache_ctx->filter_result == nullptr ||
        _state->condition_cache_ctx->is_hit) {
        return;
    }
    const auto end_granule = (_state->row_reader_range_first_row + _state->row_reader_range_rows +
                              ConditionCacheContext::GRANULE_SIZE - 1) /
                             ConditionCacheContext::GRANULE_SIZE;
    DORIS_CHECK(end_granule > static_cast<uint64_t>(_state->condition_cache_ctx->base_granule));
    const auto required_granules = static_cast<size_t>(
            end_granule - static_cast<uint64_t>(_state->condition_cache_ctx->base_granule));
    if (_state->condition_cache_ctx->filter_result->size() < required_granules) {
        _state->condition_cache_ctx->filter_result->resize(required_granules, false);
    }
    _state->condition_cache_ctx->num_granules =
            std::max(_state->condition_cache_ctx->num_granules, required_granules);
}

void OrcReader::set_condition_cache_context(std::shared_ptr<ConditionCacheContext> ctx) {
    DORIS_CHECK(_state != nullptr);
    _state->condition_cache_ctx = std::move(ctx);
    if (_state->condition_cache_ctx != nullptr &&
        _state->condition_cache_ctx->filter_result != nullptr &&
        !_state->condition_cache_ctx->is_hit) {
        _state->condition_cache_ctx->base_granule = static_cast<int64_t>(
                _state->row_reader_range_first_row / ConditionCacheContext::GRANULE_SIZE);
        _state->condition_cache_ctx->num_granules = 0;
        _extend_condition_cache_context_for_current_range();
    }
}

int64_t OrcReader::get_total_rows() const {
    DORIS_CHECK(_state != nullptr);
    if (_state->stripe_ranges_applied && _state->selected_stripe_ranges.empty()) {
        return 0;
    }
    if (_state->timestamp_plan.requires_stripe_reader() && _state->stripe_ranges_applied) {
        uint64_t rows = 0;
        for (const auto& range : _state->selected_stripe_ranges) {
            rows += range.end_row - range.first_row;
        }
        return cast_set<int64_t>(rows);
    }
    if (_state->row_reader != nullptr) {
        return cast_set<int64_t>(_state->row_reader_range_rows);
    }
    if (_state->reader != nullptr) {
        return cast_set<int64_t>(_state->reader->getNumberOfRows());
    }
    return 0;
}

DataTypePtr OrcReader::_convert_to_doris_type(const ::orc::Type& type,
                                              const format::LocalColumnIndex* projection) const {
    if (projection && projection->timestamp_ns && type.getKind() == ::orc::TIMESTAMP) {
        return make_nullable(std::make_shared<DataTypeTimeStampNs>());
    }
    switch (type.getKind()) {
    case ::orc::TypeKind::LIST:
        return make_nullable(_convert_list_to_doris_type(type, projection));
    case ::orc::TypeKind::MAP:
        return make_nullable(_convert_map_to_doris_type(type, projection));
    case ::orc::TypeKind::STRUCT:
        return make_nullable(_convert_struct_to_doris_type(type, projection));
    default:
        return make_nullable(_convert_primitive_to_doris_type(type));
    }
}

DataTypePtr OrcReader::_convert_primitive_to_doris_type(const ::orc::Type& type) const {
    DataTypePtr data_type;
    switch (type.getKind()) {
    case ::orc::TypeKind::BOOLEAN:
        data_type = std::make_shared<DataTypeUInt8>();
        break;
    case ::orc::TypeKind::BYTE:
        data_type = std::make_shared<DataTypeInt8>();
        break;
    case ::orc::TypeKind::SHORT:
        data_type = std::make_shared<DataTypeInt16>();
        break;
    case ::orc::TypeKind::INT:
        data_type = std::make_shared<DataTypeInt32>();
        break;
    case ::orc::TypeKind::LONG:
        data_type = std::make_shared<DataTypeInt64>();
        break;
    case ::orc::TypeKind::FLOAT:
        data_type = std::make_shared<DataTypeFloat32>();
        break;
    case ::orc::TypeKind::DOUBLE:
        data_type = std::make_shared<DataTypeFloat64>();
        break;
    case ::orc::TypeKind::STRING:
        data_type = std::make_shared<DataTypeString>();
        break;
    case ::orc::TypeKind::BINARY:
        // UUID metadata takes precedence over the physical BINARY kind.
        if (_uuid_column_ids.contains(type.getColumnId()) ||
            (type.hasAttributeKey("doris.logical_type") &&
             type.getAttributeValue("doris.logical_type") == "uuid") ||
            (type.hasAttributeKey("iceberg.binary-type") &&
             type.getAttributeValue("iceberg.binary-type") == "UUID")) {
            data_type = std::make_shared<DataTypeUUID>();
        } else {
            // Match Parquet's raw-byte contract even for plans with no legacy mapping flag.
            data_type = std::make_shared<DataTypeVarbinary>();
        }
        break;
    case ::orc::TypeKind::VARCHAR:
        data_type = std::make_shared<DataTypeString>(cast_set<int>(type.getMaximumLength()),
                                                     PrimitiveType::TYPE_VARCHAR);
        break;
    case ::orc::TypeKind::CHAR:
        data_type = std::make_shared<DataTypeString>(cast_set<int>(type.getMaximumLength()),
                                                     PrimitiveType::TYPE_CHAR);
        break;
    case ::orc::TypeKind::DATE:
        data_type = std::make_shared<DataTypeDateV2>();
        break;
    case ::orc::TypeKind::TIMESTAMP:
        if (type.hasAttributeKey("iceberg.timestamp-unit") &&
            type.getAttributeValue("iceberg.timestamp-unit") == "NANOS") {
            data_type = std::make_shared<DataTypeTimeStampNs>();
        } else {
            data_type = std::make_shared<DataTypeDateTimeV2>(6);
        }
        break;
    case ::orc::TypeKind::TIMESTAMP_INSTANT:
        if (_enable_mapping_timestamp_tz) {
            data_type = std::make_shared<DataTypeTimeStampTz>(6);
        } else {
            data_type = std::make_shared<DataTypeDateTimeV2>(6);
        }
        break;
    case ::orc::TypeKind::DECIMAL:
        data_type = std::make_shared<DataTypeDecimal<TYPE_DECIMAL128I>>(
                type.getPrecision() == 0 ? DECIMAL_PRECISION_FOR_HIVE11
                                         : cast_set<int>(type.getPrecision()),
                type.getPrecision() == 0 ? DECIMAL_SCALE_FOR_HIVE11
                                         : cast_set<int>(type.getScale()));
        break;
    default:
        throw doris::Exception(
                Status::NotSupported("ORC type {} is not supported by new ORC reader",
                                     static_cast<int>(type.getKind())));
    }
    return data_type;
}

// A null projection means schema inference. A full read also requests every
// descendant, including children without an explicit entry in the request.
static const format::LocalColumnIndex* orc_child_projection(
        const format::LocalColumnIndex* projection, int32_t index) {
    if (!projection || projection->children.empty()) {
        return is_full_projection(projection) ? projection : nullptr;
    }
    // Full projections may still carry timestamp overrides for individual children.
    for (const auto& child : projection->children) {
        if (child.local_id() == index) {
            return &child;
        }
    }
    static const auto full = format::LocalColumnIndex::local(0);
    return projection->is_full() ? &full : nullptr;
}

DataTypePtr OrcReader::_convert_list_to_doris_type(
        const ::orc::Type& type, const format::LocalColumnIndex* projection) const {
    DORIS_CHECK(type.getKind() == ::orc::TypeKind::LIST);
    DORIS_CHECK(type.getSubtypeCount() == 1);
    const auto* element_type = type.getSubtype(0);
    DORIS_CHECK(element_type != nullptr);
    return std::make_shared<DataTypeArray>(
            _convert_to_doris_type(*element_type, orc_child_projection(projection, 0)));
}

DataTypePtr OrcReader::_convert_map_to_doris_type(
        const ::orc::Type& type, const format::LocalColumnIndex* projection) const {
    DORIS_CHECK(type.getKind() == ::orc::TypeKind::MAP);
    DORIS_CHECK(type.getSubtypeCount() == 2);
    const auto* key_type = type.getSubtype(0);
    const auto* value_type = type.getSubtype(1);
    DORIS_CHECK(key_type != nullptr);
    DORIS_CHECK(value_type != nullptr);
    const auto full_key = format::LocalColumnIndex::local(0);
    const auto* key = orc_child_projection(projection, 0);
    return std::make_shared<DataTypeMap>(
            _convert_to_doris_type(*key_type, projection && !key ? &full_key : key),
            _convert_to_doris_type(*value_type, orc_child_projection(projection, 1)));
}

DataTypePtr OrcReader::_convert_struct_to_doris_type(
        const ::orc::Type& type, const format::LocalColumnIndex* projection) const {
    DORIS_CHECK(type.getKind() == ::orc::TypeKind::STRUCT);
    // A footer can contain a real STRUCT<>. Only an explicit presence request
    // uses UInt8, and ColumnStruct needs a first child to represent row counts.
    if (projection != nullptr && projection->is_null_only()) {
        return std::make_shared<DataTypeUInt8>();
    }
    if (projection != nullptr && type.getSubtypeCount() == 0) {
        throw doris::Exception(Status::NotSupported(
                "Cannot materialize empty ORC STRUCT at column id {}", type.getColumnId()));
    }
    DataTypes child_types;
    Strings child_names;
    child_types.reserve(type.getSubtypeCount());
    child_names.reserve(type.getSubtypeCount());
    for (uint64_t child_idx = 0; child_idx < type.getSubtypeCount(); ++child_idx) {
        const auto* child_type = type.getSubtype(child_idx);
        DORIS_CHECK(child_type != nullptr);
        const auto* child = orc_child_projection(projection, cast_set<int32_t>(child_idx));
        if (projection != nullptr && child == nullptr) {
            continue;
        }
        child_types.push_back(_convert_to_doris_type(*child_type, child));
        child_names.push_back(type.getFieldName(child_idx));
    }
    return std::make_shared<DataTypeStruct>(child_types, child_names);
}

Status OrcReader::_fill_schema_field(const ::orc::Type& type, int32_t local_id,
                                     const std::string& field_name,
                                     format::ColumnDefinition* const field) const {
    if (field == nullptr) {
        return Status::InvalidArgument("schema field is null");
    }
    field->local_id = local_id;
    field->name = field_name;
    field->column_type = format::ColumnType::DATA_COLUMN;
    if (type.hasAttributeKey(ORC_ICEBERG_ID_ATTRIBUTE)) {
        const auto iceberg_id = type.getAttributeValue(ORC_ICEBERG_ID_ATTRIBUTE);
        int32_t parsed_id = 0;
        const auto* begin = iceberg_id.data();
        const auto* end = begin + iceberg_id.size();
        const auto [ptr, ec] = std::from_chars(begin, end, parsed_id);
        if (ec != std::errc() || ptr != end) {
            return Status::InvalidArgument("Invalid ORC Iceberg field id '{}' for column {}",
                                           iceberg_id, field_name);
        }
        field->identifier = Field::create_field<TYPE_INT>(parsed_id);
    }
    try {
        field->type = _convert_to_doris_type(type);
        if (type.getKind() == ::orc::TypeKind::BINARY &&
            remove_nullable(field->type)->get_primitive_type() == TYPE_VARBINARY) {
            field->alternate_representation = format::FileValueRepresentation::UUID;
        }
    } catch (const doris::Exception& e) {
        return e.to_status();
    }
    field->children.clear();
    switch (type.getKind()) {
    case ::orc::TypeKind::STRUCT:
        return _fill_struct_schema_children(type, field);
    case ::orc::TypeKind::LIST:
        return _fill_list_schema_children(type, field);
    case ::orc::TypeKind::MAP:
        return _fill_map_schema_children(type, field);
    default:
        break;
    }
    return Status::OK();
}

Status OrcReader::_fill_struct_schema_children(const ::orc::Type& type,
                                               format::ColumnDefinition* const field) const {
    DORIS_CHECK(type.getKind() == ::orc::TypeKind::STRUCT);
    field->children.reserve(type.getSubtypeCount());
    for (uint64_t child_idx = 0; child_idx < type.getSubtypeCount(); ++child_idx) {
        const auto* child_type = type.getSubtype(child_idx);
        DORIS_CHECK(child_type != nullptr);
        const auto child_name = type.getFieldName(child_idx);
        format::ColumnDefinition child_field;
        RETURN_IF_ERROR(_fill_schema_field(*child_type, static_cast<int32_t>(child_idx), child_name,
                                           &child_field));
        field->children.push_back(std::move(child_field));
    }
    return Status::OK();
}

Status OrcReader::_fill_list_schema_children(const ::orc::Type& type,
                                             format::ColumnDefinition* const field) const {
    DORIS_CHECK(type.getKind() == ::orc::TypeKind::LIST);
    DORIS_CHECK(type.getSubtypeCount() == 1);
    const auto* element_type = type.getSubtype(0);
    DORIS_CHECK(element_type != nullptr);

    format::ColumnDefinition element_field;
    RETURN_IF_ERROR(_fill_schema_field(*element_type, 0, ORC_LIST_ELEMENT_NAME, &element_field));
    field->children.push_back(std::move(element_field));
    return Status::OK();
}

Status OrcReader::_fill_map_schema_children(const ::orc::Type& type,
                                            format::ColumnDefinition* const field) const {
    DORIS_CHECK(type.getKind() == ::orc::TypeKind::MAP);
    DORIS_CHECK(type.getSubtypeCount() == 2);
    const auto* key_type = type.getSubtype(0);
    const auto* value_type = type.getSubtype(1);
    DORIS_CHECK(key_type != nullptr);
    DORIS_CHECK(value_type != nullptr);

    format::ColumnDefinition key_field;
    RETURN_IF_ERROR(_fill_schema_field(*key_type, 0, ORC_MAP_KEY_NAME, &key_field));
    format::ColumnDefinition value_field;
    RETURN_IF_ERROR(_fill_schema_field(*value_type, 1, ORC_MAP_VALUE_NAME, &value_field));

    field->children.push_back(std::move(key_field));
    field->children.push_back(std::move(value_field));
    return Status::OK();
}

Status OrcReader::get_schema(std::vector<format::ColumnDefinition>* const file_schema) const {
    SCOPED_TIMER(_orc_profile.total_time);
    if (file_schema == nullptr) {
        return Status::InvalidArgument("file_schema is null");
    }
    if (_state == nullptr || _state->root_type == nullptr) {
        return Status::Uninitialized("OrcReader is not open");
    }
    if (_state->root_type->getKind() != ::orc::TypeKind::STRUCT) {
        return Status::NotSupported("ORC reader only supports top-level struct schema");
    }
    file_schema->clear();
    const auto extra_columns = _global_rowid_context.has_value() ? 1 : 0;
    file_schema->reserve(_state->root_type->getSubtypeCount() + extra_columns);
    for (uint64_t child_idx = 0; child_idx < _state->root_type->getSubtypeCount(); ++child_idx) {
        const auto* child_type = _state->root_type->getSubtype(child_idx);
        DORIS_CHECK(child_type != nullptr);
        const auto child_name = _state->root_type->getFieldName(child_idx);
        format::ColumnDefinition field;
        RETURN_IF_ERROR(_fill_schema_field(*child_type, static_cast<int32_t>(child_idx), child_name,
                                           &field));
        file_schema->push_back(std::move(field));
    }
    if (_global_rowid_context.has_value()) {
        file_schema->push_back(nullable_global_rowid_column_definition());
    }
    return Status::OK();
}

Status OrcReader::_apply_output_bindings(
        const ::orc::Type& root, const std::vector<format::FileColumnReadBinding>& bindings) {
    // The ORC type tree can be shared. Keep the selected decoders local to this reader.
    _uuid_column_ids.clear();
    for (const auto& binding : bindings) {
        const auto* field = &root;
        for (const auto id : binding.path) {
            if (id.value() < 0 || static_cast<uint64_t>(id.value()) >= field->getSubtypeCount()) {
                return Status::InvalidArgument("Invalid ORC output binding column {}", id.value());
            }
            field = field->getSubtype(id.value());
        }
        if (binding.path.empty() ||
            binding.representation != format::FileValueRepresentation::UUID ||
            field->getKind() != ::orc::TypeKind::BINARY) {
            return Status::InvalidArgument("Unsupported ORC output binding");
        }
        _uuid_column_ids.insert(field->getColumnId());
    }
    return Status::OK();
}

Status OrcReader::open(std::shared_ptr<format::FileScanRequest> request) {
    SCOPED_TIMER(_orc_profile.total_time);
    if (_state == nullptr || _state->reader == nullptr || _state->root_type == nullptr) {
        return Status::Uninitialized("OrcReader is not open");
    }
    RETURN_IF_ERROR(format::FileReader::open(std::move(request)));
    RETURN_IF_ERROR(_apply_output_bindings(*_state->root_type, _request->output_bindings));
    _state->next_row_id = 0;

    RETURN_IF_ERROR(_prepare_read_plan());
    RETURN_IF_ERROR(set_orc_reader_timezone(_state->timezone, &_state->row_reader_options));
    _state->row_reader_options.setEnableLazyDecoding(_state->orc_lazy_read_enabled ||
                                                     !_string_dict_filter->empty());
    _state->row_reader_options.setUseTightNumericVector(false);

    RETURN_IF_ERROR(_init_search_argument_from_local_filters());

    // Seed the split byte range so this scanner only reads its own stripes. When SARG
    // pruning applies, _apply_current_stripe_range() overwrites this with the (already
    // split-constrained) stripe ranges; otherwise this seeded range governs selection.
    _apply_split_range();

    RETURN_IF_ERROR(_select_stripe_ranges_by_statistics());
    RETURN_IF_ERROR(_prepare_timestamp_stripe_ranges());
    if (_state->stripe_ranges_applied && _state->selected_stripe_ranges.empty()) {
        _eof = true;
        return Status::OK();
    }
    RETURN_IF_ERROR(_apply_current_stripe_range());

    RETURN_IF_ERROR(_create_row_reader());
    if (_request->row_ids.has_value()) {
        size_t range_index = 0;
        for (const int64_t row_id : *_request->row_ids) {
            uint64_t first_row = _state->row_reader_range_first_row;
            uint64_t end_row = _state->row_reader_range_end_row;
            if (_state->timestamp_plan.requires_stripe_reader()) {
                const auto& ranges = _state->selected_stripe_ranges;
                while (range_index + 1 < ranges.size() &&
                       std::cmp_greater_equal(row_id, ranges[range_index].end_row)) {
                    ++range_index;
                }
                first_row = ranges[range_index].first_row;
                end_row = ranges[range_index].end_row;
            }
            if (std::cmp_less(row_id, first_row) || std::cmp_greater_equal(row_id, end_row)) {
                return Status::InvalidArgument(
                        "ORC row id {} is outside the current split row range [{}, {})", row_id,
                        first_row, end_row);
            }
        }
    }
    _eof = get_total_rows() == 0;
    return Status::OK();
}

Status OrcReader::_prepare_read_plan() {
    RETURN_IF_ERROR(prepare_read_columns(*_request, _state->read_columns));
    _state->orc_lazy_predicate_block.clear();
    _string_dict_filter = std::make_unique<StringDictFilterImpl>(this);
    _state->orc_lazy_read_enabled = _can_apply_orc_lazy_callback();

    RETURN_IF_ERROR(_configure_row_reader_projection());
    // Direct callers may reserve unused slots. Decode and dictionary buffers are indexed
    // by block position, so their width can exceed the number of requested columns.
    _state->read_types.assign(_request->block_column_count(), nullptr);
    for (const auto id : _state->read_columns) {
        if (is_virtual_column(id)) {
            continue;
        }
        const auto position = _request->local_positions.at(id).value();
        if (position >= _state->read_types.size()) {
            return Status::InvalidArgument("ORC scan local position {} is out of range {}",
                                           position, _state->read_types.size());
        }
        const auto* type = _state->root_type->getSubtype(id.value());
        RETURN_IF_CATCH_EXCEPTION(_state->read_types[position] = _convert_to_doris_type(
                                          *type, find_request_projection(*_request, id)));
    }
    return Status::OK();
}

bool OrcReader::_can_apply_orc_lazy_callback() const {
    if (!_state->enable_lazy_materialization) {
        return false;
    }
    // The lazy callback constructs a dense predicate block. Preserve caller-owned gaps
    // by decoding directly into the supplied block for sparse requests.
    if (_request->block_column_count() != _request->local_positions.size()) {
        return false;
    }
    if (!_filter_has_row_level_predicates() || _request->predicate_columns.empty() ||
        _request->non_predicate_columns.empty()) {
        return false;
    }
    bool has_physical_read_column = false;
    for (const auto file_column_id : _state->read_columns) {
        if (is_virtual_column(file_column_id)) {
            continue;
        }
        has_physical_read_column = true;
        if (find_request_projection(*_request, file_column_id) == nullptr) {
            return false;
        }
    }
    if (!has_physical_read_column) {
        return false;
    }
    std::set<format::LocalColumnId> decoded_columns;
    for (const auto& projection : _request->predicate_columns) {
        const auto file_column_id = projection.column_id();
        // Virtual row columns need the real batch start from row_reader->getRowNumber().
        if (is_virtual_column(file_column_id)) {
            return false;
        }
        decoded_columns.insert(file_column_id);
    }
    if (decoded_columns.empty()) {
        return false;
    }
    return _can_filter_with_decoded_columns(decoded_columns);
}

static void configure_whole_orc_columns(const ::orc::Type& root,
                                        const std::vector<format::LocalColumnId>& columns,
                                        const std::vector<format::LocalColumnIndex>& filters,
                                        bool lazy, ::orc::RowReaderOptions* options) {
    std::list<uint64_t> include_columns;
    for (const auto file_column_id : columns) {
        if (is_virtual_column(file_column_id)) {
            continue;
        }
        include_columns.push_back(static_cast<uint64_t>(file_column_id.value()));
    }
    options->include(include_columns);
    if (lazy) {
        std::list<std::string> filter_columns;
        for (const auto& projection : filters) {
            if (is_row_position_column(projection.column_id())) {
                continue;
            }
            DORIS_CHECK(!is_virtual_column(projection.column_id()));
            // ORC RowReader lazy filter uses column names (or type ids) to mark leaders.
            // Passing field indexes does not activate the callback in this ORC build.
            filter_columns.push_back(root.getFieldName(projection.column_id().value()));
        }
        if (filter_columns.empty()) {
            DORIS_CHECK(!include_columns.empty());
            filter_columns.push_back(root.getFieldName(include_columns.front()));
        }
        options->filter(filter_columns);
    }
}

static bool projects_timestamp_ns(const format::LocalColumnIndex& column) {
    return column.timestamp_ns || std::ranges::any_of(column.children, projects_timestamp_ns);
}

Status OrcReader::_configure_row_reader_projection() {
    bool projected_nanos = false;
    const auto num_fields = static_cast<int32_t>(_state->root_type->getSubtypeCount());
    bool has_complex_projection = false;
    for (const auto file_column_id : _state->read_columns) {
        if (is_virtual_column(file_column_id)) {
            continue;
        }
        if (!file_column_id.is_valid() || file_column_id.value() >= num_fields) {
            return Status::InvalidArgument("Invalid ORC column {}", file_column_id.value());
        }
        const auto* projection = find_request_projection(*_request, file_column_id);
        DORIS_CHECK(projection != nullptr);
        projected_nanos = projected_nanos || projects_timestamp_ns(*projection);
        has_complex_projection = has_complex_projection || !projection->is_full();
    }
    _state->timestamp_plan.configure(*_state->root_type, _state->read_columns, _state->timezone_obj,
                                     projected_nanos);
    auto filter_projections = _request->predicate_columns;
    if (_state->orc_lazy_read_enabled) {
        for (const auto column_id : _state->read_columns) {
            if (!is_virtual_column(column_id) &&
                _state->timestamp_plan.requires_dense_decoding(
                        *_state->root_type->getSubtype(column_id.value())) &&
                std::ranges::none_of(filter_projections, [column_id](const auto& projection) {
                    return projection.column_id() == column_id;
                })) {
                filter_projections.push_back(*find_request_projection(*_request, column_id));
            }
        }
    }
    if (!has_complex_projection) {
        configure_whole_orc_columns(*_state->root_type, _state->read_columns, filter_projections,
                                    _state->orc_lazy_read_enabled, &_state->row_reader_options);
        return Status::OK();
    }

    std::set<uint64_t> include_type_ids;
    include_type_ids.insert(_state->root_type->getColumnId());
    for (const auto file_column_id : _state->read_columns) {
        if (is_virtual_column(file_column_id)) {
            continue;
        }
        const auto* type =
                _state->root_type->getSubtype(static_cast<uint64_t>(file_column_id.value()));
        DORIS_CHECK(type != nullptr);
        const auto* projection = find_request_projection(*_request, file_column_id);
        DORIS_CHECK(projection != nullptr);
        RETURN_IF_ERROR(collect_projected_type_ids(*type, *projection, &include_type_ids));
    }
    std::list<uint64_t> include_type_id_list(include_type_ids.begin(), include_type_ids.end());
    _state->row_reader_options.includeTypes(include_type_id_list);
    if (_state->orc_lazy_read_enabled) {
        std::set<uint64_t> filter_type_ids;
        RETURN_IF_ERROR(collect_lazy_filter_type_ids(*_state->root_type, filter_projections,
                                                     &filter_type_ids));
        DORIS_CHECK(!filter_type_ids.empty());
        std::list<uint64_t> filter_type_id_list(filter_type_ids.begin(), filter_type_ids.end());
        _state->row_reader_options.filterTypes(filter_type_id_list);
    }
    return Status::OK();
}

Status OrcReader::_init_search_argument_from_local_filters() {
    const size_t safe_count =
            std::min(_request->metadata_pruning_safe_conjunct_count, _request->conjuncts.size());
    if (!_state->enable_filter_by_min_max || safe_count == 0) {
        return Status::OK();
    }

    try {
        const auto collect_dates = [&](const auto& self, const ::orc::Type& type,
                                       const std::set<uint64_t>* projected_ids) -> void {
            if (projected_ids != nullptr && !projected_ids->contains(type.getColumnId())) {
                return;
            }
            if (type.getKind() == ::orc::TypeKind::DATE) {
                _state->decoded_date_column_ids.push_back(type.getColumnId());
            }
            for (uint64_t child = 0; child < type.getSubtypeCount(); ++child) {
                self(self, *type.getSubtype(child), projected_ids);
            }
        };
        for (const auto column_id : _state->read_columns) {
            if (is_virtual_column(column_id)) {
                continue;
            }
            const auto& type =
                    *_state->root_type->getSubtype(static_cast<uint64_t>(column_id.value()));
            const auto* projection = find_request_projection(*_request, column_id);
            DORIS_CHECK(projection != nullptr);
            std::set<uint64_t> projected_ids;
            const bool partial = !projection->is_full();
            if (partial) {
                // Match includeTypes exactly: an unread DATE sibling cannot raise a conversion
                // error and must not disable pruning for the projected columns.
                RETURN_IF_ERROR(collect_projected_type_ids(type, *projection, &projected_ids));
            }
            collect_dates(collect_dates, type, partial ? &projected_ids : nullptr);
        }
        auto builder = ::orc::SearchArgumentFactory::newBuilder();
        bool has_pushdown = false;
        builder->startAnd();
        // ORC may omit unsupported expressions from a SARG, so a later predicate must not cross
        // an earlier error-preserving barrier.
        for (size_t i = 0; i < safe_count; ++i) {
            const auto& conjunct = _request->conjuncts[i];
            if (conjunct == nullptr) {
                continue;
            }
            has_pushdown = build_orc_search_argument(
                                   *_request, *_state->root_type, _state->timezone_obj,
                                   _state->sarg_build_options, conjunct->root(), builder) ||
                           has_pushdown;
        }
        if (!has_pushdown) {
            return Status::OK();
        }
        builder->end();
        DBUG_EXECUTE_IF("OrcReader._init_search_argument_from_local_filters.inject_failure",
                        DBUG_RUN_CALLBACK());
        _state->row_reader_options.searchArgument(builder->build());
    } catch (const Exception& e) {
        return handle_orc_sarg_exception("build", _file_description->path,
                                         &_state->row_reader_options, e);
    } catch (const std::bad_alloc& e) {
        return Status::MemoryLimitExceeded("Failed to build ORC search argument: {}", e.what());
    } catch (const std::exception& e) {
        return fall_back_without_orc_sarg("build", _file_description->path,
                                          &_state->row_reader_options, e);
    }
    return Status::OK();
}

void OrcReader::_split_byte_window(uint64_t* start, uint64_t* end) const {
    const int64_t range_start = _file_description->range_start_offset;
    const int64_t range_size = _file_description->range_size;
    DORIS_CHECK(range_start >= 0);
    *start = static_cast<uint64_t>(range_start);
    if (range_size < 0) {
        // Unset sentinel: read the whole file.
        *end = std::numeric_limits<uint64_t>::max();
        return;
    }
    DORIS_CHECK(range_size <= std::numeric_limits<int64_t>::max() - range_start);
    const int64_t range_end = range_start + range_size;
    DORIS_CHECK(range_end >= range_start);
    *end = static_cast<uint64_t>(range_end);
}

Status OrcReader::_collect_split_stripes(std::vector<uint64_t>* stripe_indices) const {
    DORIS_CHECK(stripe_indices != nullptr);
    stripe_indices->clear();
    DORIS_CHECK(_state->file_context != nullptr);
    const auto stripe_count = _state->file_context->stripes.size();
    uint64_t first_stripe = 0;
    uint64_t stripe_end = stripe_count;
    uint64_t split_start = 0;
    uint64_t split_end = std::numeric_limits<uint64_t>::max();
    // A generated child already owns an exact inclusive stripe-id interval. For example, child
    // [17, 17] of a 64-stripe file must visit/reserve one entry, not rediscover it among all 64.
    if (_format_split_id >= 0) {
        const auto last_stripe =
                _format_split_id_end >= 0 ? _format_split_id_end : _format_split_id;
        DORIS_CHECK(last_stripe >= _format_split_id);
        DORIS_CHECK(static_cast<uint64_t>(last_stripe) < stripe_count);
        first_stripe = static_cast<uint64_t>(_format_split_id);
        stripe_end = static_cast<uint64_t>(last_stripe) + 1;
    } else {
        // Original FE ranges have no physical ids and still resolve ownership by byte offsets.
        _split_byte_window(&split_start, &split_end);
    }
    stripe_indices->reserve(stripe_end - first_stripe);

    for (uint64_t stripe_index = first_stripe; stripe_index < stripe_end; ++stripe_index) {
#ifdef BE_TEST
        ++_stripe_ownership_visits;
#endif
        const auto stripe_offset = _state->file_context->stripes[stripe_index].offset;
        if (stripe_offset >= split_start && stripe_offset < split_end) {
            stripe_indices->push_back(stripe_index);
        }
    }
    return Status::OK();
}

Status OrcReader::_collect_selected_stripes(std::vector<uint64_t>* stripe_indices) const {
    DORIS_CHECK(stripe_indices != nullptr);
    stripe_indices->clear();
    if (!_state->stripe_ranges_applied) {
        return _collect_split_stripes(stripe_indices);
    }
    const auto stripe_count = _state->reader->getNumberOfStripes();
    for (const auto& stripe_range : _state->selected_stripe_ranges) {
        if (stripe_range.last_stripe < stripe_range.first_stripe ||
            stripe_range.last_stripe > stripe_count) {
            return Status::InternalError("Invalid ORC stripe range {}-{}",
                                         stripe_range.first_stripe, stripe_range.last_stripe);
        }
        for (uint64_t stripe_id = stripe_range.first_stripe; stripe_id < stripe_range.last_stripe;
             ++stripe_id) {
            stripe_indices->push_back(stripe_id);
        }
    }
    return Status::OK();
}

Result<PhysicalSplitPlan> OrcReader::build_physical_splits() const {
    if (_state == nullptr || _state->reader == nullptr || _state->file_context == nullptr) {
        return ResultError(Status::Uninitialized("OrcReader is not open"));
    }
    if (!_state->file_context->has_stable_identity) {
        // Generated readers outlive the planning reader. Without a versioned identity, sharing a
        // serialized tail could pair stale stripe metadata with bytes from an overwritten object.
        return std::nullopt;
    }

    std::vector<uint64_t> selected_stripes;
    RETURN_IF_ERROR_RESULT(_collect_selected_stripes(&selected_stripes));
    std::vector<PhysicalFileSplit> splits;
    splits.reserve(selected_stripes.size());
    for (const auto stripe_id : selected_stripes) {
        if (stripe_id >= _state->file_context->stripes.size()) {
            return ResultError(Status::InternalError("Invalid ORC physical stripe {}", stripe_id));
        }
        const auto& stripe = _state->file_context->stripes[stripe_id];
        if (stripe_id > static_cast<uint64_t>(std::numeric_limits<int64_t>::max()) ||
            stripe.length == 0 ||
            stripe.offset > static_cast<uint64_t>(std::numeric_limits<int64_t>::max()) ||
            stripe.length > static_cast<uint64_t>(std::numeric_limits<int64_t>::max()) ||
            stripe.offset + stripe.length < stripe.offset ||
            stripe.offset + stripe.length >
                    static_cast<uint64_t>(std::numeric_limits<int64_t>::max())) {
            // A malformed envelope must stay on the initialized reader, whose ORC validation is
            // authoritative and cannot accidentally publish an overlapping child range.
            return std::nullopt;
        }
        PhysicalFileSplit split;
        split.start_offset = static_cast<int64_t>(stripe.offset);
        split.size = static_cast<int64_t>(stripe.length);
        split.file_context = _state->file_context;
        split.format_split_id = static_cast<int64_t>(stripe_id);
        splits.push_back(std::move(split));
    }
    return splits;
}

void OrcReader::_apply_split_range() {
    uint64_t start = 0;
    uint64_t end = std::numeric_limits<uint64_t>::max();
    _split_byte_window(&start, &end);
    if (start == 0 && end == std::numeric_limits<uint64_t>::max()) {
        // Whole file: keep ORC library defaults and avoid uint64 overflow on (start + length).
        return;
    }
    _state->row_reader_options.range(start, end - start);
}

// ORC RowReader ranges are continuous, so non-adjacent surviving stripes are
// compacted into separate ranges.
// Keep stripe selection and range state transitions atomic.
// NOLINTNEXTLINE(readability-function-size)
Status OrcReader::_select_stripe_ranges_by_statistics() {
    _state->selected_stripe_ranges.clear();
    _state->current_stripe_range = 0;
    _state->stripe_ranges_applied = false;
    const bool has_search_argument = _state->row_reader_options.getSearchArgument() != nullptr;
    if (!has_search_argument) {
        return Status::OK();
    }

    std::vector<uint64_t> split_stripes;
    RETURN_IF_ERROR(_collect_split_stripes(&split_stripes));
    if (split_stripes.empty()) {
        return Status::OK();
    }

    std::vector<int> sarg_needed_stripes;
    std::set<uint64_t> unsafe_date_stripes;
    try {
        if (!_state->decoded_date_column_ids.empty()) {
            // A metadata-only SARG proves safety without opening ROW_INDEX streams of skipped
            // stripes, which may be malformed or belong to columns the query does not read.
            constexpr auto date_type = ::orc::PredicateDataType::DATE;
            auto builder = ::orc::SearchArgumentFactory::newBuilder();
            builder->startOr();
            for (const auto column_id : _state->decoded_date_column_ids) {
                builder->lessThan(column_id, date_type, ::orc::Literal(date_type, EPOCH_DAYS_MIN));
                builder->startNot();
                builder->lessThanEquals(column_id, date_type,
                                        ::orc::Literal(date_type, EPOCH_DAYS_MAX));
                builder->end();
                builder->equals(column_id, date_type,
                                ::orc::Literal(date_type, EPOCH_DAYS_0000_02_29));
            }
            builder->end();
            // The SDK non-const copy constructor transfers ownership instead of copying.
            ::orc::RowReaderOptions validation_options(std::as_const(_state->row_reader_options));
            validation_options.searchArgument(builder->build());
            const auto needs_validation = _state->reader->getNeedReadStripes(
                    validation_options, split_stripes.front(),
                    split_stripes.back() - split_stripes.front() + 1);
            // The SDK caches a borrowed evaluator. Consume it while these options remain alive.
            _state->reader->createRowReader(validation_options).reset();
            for (const auto stripe_index : split_stripes) {
                if (needs_validation[stripe_index - split_stripes.front()] != 0) {
                    unsafe_date_stripes.insert(stripe_index);
                }
            }
        }
        // Byte-window parents and exact-id children both evaluate only their owned interval.
        // Eight one-stripe children must not each re-evaluate all eight file stripes.
        sarg_needed_stripes = _state->reader->getNeedReadStripes(
                _state->row_reader_options, split_stripes.front(),
                split_stripes.back() - split_stripes.front() + 1);
        if (!unsafe_date_stripes.empty()) {
            // Consume the cached query evaluator before opening an unsafe range without SARG.
            _state->reader->createRowReader(_state->row_reader_options).reset();
        }
    } catch (const Exception& e) {
        if (is_orc_stop(_io_ctx.get(), e)) {
            return Status::EndOfFile("stop");
        }
        return handle_orc_sarg_exception("evaluate", _file_description->path,
                                         &_state->row_reader_options, e);
    } catch (const std::bad_alloc& e) {
        return Status::MemoryLimitExceeded("Failed to evaluate ORC search argument: {}", e.what());
    } catch (const std::exception& e) {
        if (is_orc_stop(_io_ctx.get(), e)) {
            return Status::EndOfFile("stop");
        }
        return fall_back_without_orc_sarg("evaluate", _file_description->path,
                                          &_state->row_reader_options, e);
    }

    std::vector<uint64_t> selected_stripes;
    selected_stripes.reserve(split_stripes.size());
    int64_t filtered_stripes = 0;
    int64_t filtered_rows = 0;
    int64_t filtered_bytes = 0;
    for (const auto stripe_index : split_stripes) {
        bool drop = false;
        // An unsafe DATE must reach decoding, preserving strict errors or conversion-generated NULLs.
        if (!unsafe_date_stripes.contains(stripe_index) &&
            sarg_needed_stripes[stripe_index - split_stripes.front()] == 0) {
            drop = true;
        }
        if (!drop) {
            selected_stripes.push_back(stripe_index);
            continue;
        }

        ++filtered_stripes;
        try {
            const auto stripe = _state->reader->getStripe(stripe_index);
            filtered_rows += cast_set<int64_t>(stripe->getNumberOfRows());
            filtered_bytes += cast_set<int64_t>(stripe->getLength());
        } catch (const std::exception&) {
        }
    }

    if (filtered_stripes == 0 && unsafe_date_stripes.empty()) {
        return Status::OK();
    }

    _state->stripe_ranges_applied = true;
    _reader_statistics.filtered_row_groups = cast_set<int32_t>(filtered_stripes);
    _reader_statistics.filtered_row_groups_by_min_max = cast_set<int32_t>(filtered_stripes);
    _reader_statistics.filtered_group_rows = filtered_rows;
    _reader_statistics.filtered_bytes = filtered_bytes;
    _reader_statistics.read_row_groups = cast_set<int32_t>(selected_stripes.size());
    if (selected_stripes.empty()) {
        return Status::OK();
    }

    auto append_stripe_range = [&](uint64_t first_stripe, uint64_t last_stripe) -> Status {
        DORIS_CHECK(first_stripe < last_stripe);
        try {
            const auto first = _state->reader->getStripe(first_stripe);
            const auto last = _state->reader->getStripe(last_stripe - 1);
            const auto offset = first->getOffset();
            const auto end_offset = last->getOffset() + last->getLength();
            DORIS_CHECK(end_offset > offset);
            _state->selected_stripe_ranges.push_back(OrcReaderScanState::StripeRange {
                    .first_stripe = first_stripe,
                    .last_stripe = last_stripe,
                    .offset = offset,
                    .length = end_offset - offset,
                    .disable_sarg = unsafe_date_stripes.contains(first_stripe),
            });
        } catch (const std::exception& e) {
            return Status::InternalError("Failed to build ORC stripe read range: {}", e.what());
        }
        return Status::OK();
    };

    uint64_t range_first = selected_stripes.front();
    uint64_t previous = range_first;
    for (size_t idx = 1; idx < selected_stripes.size(); ++idx) {
        const auto stripe_index = selected_stripes[idx];
        if (stripe_index == previous + 1 &&
            unsafe_date_stripes.contains(stripe_index) == unsafe_date_stripes.contains(previous)) {
            previous = stripe_index;
            continue;
        }
        RETURN_IF_ERROR(append_stripe_range(range_first, previous + 1));
        range_first = stripe_index;
        previous = stripe_index;
    }
    RETURN_IF_ERROR(append_stripe_range(range_first, previous + 1));
    return Status::OK();
}

Status OrcReader::_prepare_timestamp_stripe_ranges() {
    if (!_state->timestamp_plan.requires_stripe_reader()) {
        return Status::OK();
    }
    std::vector<uint64_t> stripes;
    std::set<uint64_t> unsafe_date_stripes;
    if (_state->stripe_ranges_applied) {
        for (const auto& range : _state->selected_stripe_ranges) {
            for (auto stripe = range.first_stripe; stripe < range.last_stripe; ++stripe) {
                stripes.push_back(stripe);
                if (range.disable_sarg) {
                    unsafe_date_stripes.insert(stripe);
                }
            }
        }
    } else {
        RETURN_IF_ERROR(_collect_split_stripes(&stripes));
    }
    _state->selected_stripe_ranges.clear();
    _state->stripe_ranges_applied = true;
    _reader_statistics.read_row_groups = cast_set<int32_t>(stripes.size());
    if (stripes.empty()) {
        return Status::OK();
    }
    try {
        std::string previous_timezone;
        // Row prefixes belong to the shared immutable directory. A child starting at stripe 17
        // must not reopen stripes 0..16 merely to recover its file-global row position.
        for (const auto index : stripes) {
#ifdef BE_TEST
            ++_timestamp_stripe_visits;
#endif
            const auto stripe = _state->reader->getStripe(index);
            const auto& metadata = _state->file_context->stripes[index];
            const auto first_row = metadata.first_row;
            const auto end_row = first_row + metadata.rows;
            const auto& name = stripe->getWriterTimezone();
            const std::string timezone = name.empty() ? "GMT" : name;
            auto& ranges = _state->selected_stripe_ranges;
            // Each SDK RowReader scans the entire stripe directory. Reuse it across
            // adjacent stripes with the same timezone to avoid quadratic setup work.
            if (!ranges.empty() && ranges.back().last_stripe == index &&
                previous_timezone == timezone &&
                ranges.back().disable_sarg == unsafe_date_stripes.contains(index)) {
                auto& range = ranges.back();
                range.last_stripe = index + 1;
                range.length = stripe->getOffset() + stripe->getLength() - range.offset;
                range.end_row = end_row;
            } else {
                ranges.push_back({
                        .first_stripe = index,
                        .last_stripe = index + 1,
                        .offset = stripe->getOffset(),
                        .length = stripe->getLength(),
                        .first_row = first_row,
                        .end_row = end_row,
                        .disable_sarg = unsafe_date_stripes.contains(index),
                });
            }
            previous_timezone = timezone;
        }
    } catch (const std::exception& e) {
        return Status::InternalError("Failed to prepare ORC timestamp stripe ranges: {}", e.what());
    }
    return Status::OK();
}

Status OrcReader::_apply_current_stripe_range() {
    if (!_state->stripe_ranges_applied || _state->selected_stripe_ranges.empty()) {
        return Status::OK();
    }
    DORIS_CHECK(_state->current_stripe_range < _state->selected_stripe_ranges.size());
    const auto& stripe_range = _state->selected_stripe_ranges[_state->current_stripe_range];
    _state->row_reader_options.range(stripe_range.offset, stripe_range.length);
    if (_state->timestamp_plan.requires_stripe_reader()) {
        try {
            const auto stripe = _state->reader->getStripe(stripe_range.first_stripe);
            RETURN_IF_ERROR(_state->timestamp_plan.configure_stripe(
                    *stripe, _state->reader->getWriterId(), &_state->row_reader_options));
        } catch (const std::exception& e) {
            if (is_orc_stop(_io_ctx.get(), e)) {
                return Status::EndOfFile("stop");
            }
            return Status::InternalError("Failed to read ORC stripe writer timezone: {}", e.what());
        }
    }
    return Status::OK();
}

Status OrcReader::_advance_to_next_stripe_range(bool* advanced) {
    DORIS_CHECK(advanced != nullptr);
    *advanced = false;
    if (!_state->stripe_ranges_applied || _state->selected_stripe_ranges.empty() ||
        _state->current_stripe_range + 1 >= _state->selected_stripe_ranges.size()) {
        return Status::OK();
    }
    ++_state->current_stripe_range;
    RETURN_IF_ERROR(_apply_current_stripe_range());
    RETURN_IF_ERROR(_create_row_reader());
    *advanced = true;
    return Status::OK();
}

Status OrcReader::_create_row_reader() {
    try {
        if (_state->orc_lazy_read_enabled && _orc_filter == nullptr) {
            _orc_filter = std::make_unique<OrcFilterImpl>(this);
        }
        // The SDK retains its SARG by reference; release the previous reader before replacing
        // the options it borrowed. Keep the original SARG for later safe stripe ranges.
        _state->row_reader.reset();
        auto& options = _state->active_row_reader_options;
        options = std::as_const(_state->row_reader_options);
        if (_state->stripe_ranges_applied && !_state->selected_stripe_ranges.empty() &&
            _state->selected_stripe_ranges[_state->current_stripe_range].disable_sarg) {
            options.searchArgument(nullptr);
        }
        _state->row_reader = _state->reader->createRowReader(
                options, _state->orc_lazy_read_enabled ? _orc_filter.get() : nullptr,
                _string_dict_filter->empty() ? nullptr : _string_dict_filter.get());
        if (_profile != nullptr) {
            COUNTER_UPDATE(_orc_profile.row_readers_created, 1);
        }
        _state->selected_type = &_state->row_reader->getSelectedType();
        DORIS_CHECK(_state->selected_type->getKind() == ::orc::TypeKind::STRUCT);
        _state->batch = _state->row_reader->createRowBatch(_read_batch_size());
        _state->orc_lazy_selection_valid = false;
        _state->orc_lazy_selected_rows.clear();
        _state->orc_lazy_input_rows = 0;
        const uint64_t file_total_rows = _state->reader->getNumberOfRows();
        const auto initial_row_number = _state->row_reader->getRowNumber();
        _state->row_reader_range_rows = _state->row_reader->getNumberOfRows();
        if (initial_row_number == std::numeric_limits<uint64_t>::max()) {
            _state->row_reader_range_first_row = 0;
        } else if (initial_row_number >= file_total_rows) {
            _state->row_reader_range_first_row = file_total_rows;
        } else {
            _state->row_reader_range_first_row = initial_row_number + 1;
        }
        DORIS_CHECK(_state->row_reader_range_first_row <= file_total_rows);
        DORIS_CHECK(_state->row_reader_range_rows <=
                    file_total_rows - _state->row_reader_range_first_row);
        _state->row_reader_range_end_row =
                _state->row_reader_range_first_row + _state->row_reader_range_rows;
        _state->condition_cache_next_row = _state->row_reader_range_first_row;
        _extend_condition_cache_context_for_current_range();
        _state->column_to_selected_batch_index.clear();
        size_t physical_read_column_count = 0;
        for (const auto file_column_id : _state->read_columns) {
            physical_read_column_count += !is_virtual_column(file_column_id);
        }
        for (uint64_t selected_idx = 0; selected_idx < _state->selected_type->getSubtypeCount();
             ++selected_idx) {
            const auto field_name = _state->selected_type->getFieldName(selected_idx);
            for (const auto file_column_id : _state->read_columns) {
                if (is_virtual_column(file_column_id)) {
                    continue;
                }
                if (field_name == _state->root_type->getFieldName(file_column_id.value())) {
                    _state->column_to_selected_batch_index.emplace(
                            file_column_id, static_cast<size_t>(selected_idx));
                    break;
                }
            }
        }
        DORIS_CHECK(_state->column_to_selected_batch_index.size() == physical_read_column_count);
        _state->row_reader_created = true;
    } catch (const std::exception& e) {
        return Status::InternalError("Failed to create ORC row reader: {}", e.what());
    }
    return Status::OK();
}

void OrcReader::_skip_condition_cache_false_granules(size_t* rows, bool* eof) {
    DORIS_CHECK(rows != nullptr);
    DORIS_CHECK(eof != nullptr);
    if (_state->condition_cache_ctx == nullptr || !_state->condition_cache_ctx->is_hit) {
        return;
    }
    DORIS_CHECK(_state->condition_cache_ctx->filter_result != nullptr);
    const auto base_granule = _state->condition_cache_ctx->base_granule;
    const auto& cache = *_state->condition_cache_ctx->filter_result;
    constexpr uint64_t granule_size = ConditionCacheContext::GRANULE_SIZE;
    const uint64_t file_total_rows = _state->reader->getNumberOfRows();
    DORIS_CHECK(_state->condition_cache_next_row <= file_total_rows);

    const auto current_granule =
            static_cast<int64_t>(_state->condition_cache_next_row / granule_size);
    const auto cache_idx_offset = current_granule - base_granule;
    if (cache_idx_offset < 0 || static_cast<size_t>(cache_idx_offset) >= cache.size()) {
        return;
    }
    size_t cache_idx = static_cast<size_t>(cache_idx_offset);
    while (cache_idx < cache.size() && !cache[cache_idx]) {
        ++cache_idx;
    }
    if (cache_idx >= cache.size()) {
        if (_state->row_reader_range_end_row <= _state->condition_cache_next_row) {
            return;
        }
        const auto last_range_granule =
                static_cast<int64_t>((_state->row_reader_range_end_row - 1) / granule_size);
        const auto last_cache_idx_offset = last_range_granule - base_granule;
        if (last_cache_idx_offset < 0 ||
            static_cast<size_t>(last_cache_idx_offset) >= cache.size()) {
            return;
        }
        _state->row_reader->seekToRow(_state->row_reader_range_end_row);
        if (_io_ctx != nullptr) {
            _io_ctx->condition_cache_filtered_rows +=
                    _state->row_reader_range_end_row - _state->condition_cache_next_row;
        }
        _state->condition_cache_next_row = _state->row_reader_range_end_row;
        return;
    }

    const auto target_granule_offset = base_granule + static_cast<int64_t>(cache_idx);
    DORIS_CHECK(target_granule_offset >= 0);
    const auto target_granule = static_cast<uint64_t>(target_granule_offset);
    const uint64_t target_row = target_granule * granule_size;
    if (target_row >= _state->row_reader_range_end_row) {
        if (_state->row_reader_range_end_row > _state->condition_cache_next_row) {
            _state->row_reader->seekToRow(_state->row_reader_range_end_row);
            if (_io_ctx != nullptr) {
                _io_ctx->condition_cache_filtered_rows +=
                        _state->row_reader_range_end_row - _state->condition_cache_next_row;
            }
            _state->condition_cache_next_row = _state->row_reader_range_end_row;
        }
        return;
    }
    if (target_row > _state->condition_cache_next_row) {
        DORIS_CHECK(target_row <= file_total_rows);
        DBUG_EXECUTE_IF("OrcReader._skip_condition_cache_false_granules.before_seek_to_row",
                        DBUG_RUN_CALLBACK());
        _state->row_reader->seekToRow(target_row);
        if (_io_ctx != nullptr) {
            _io_ctx->condition_cache_filtered_rows += target_row - _state->condition_cache_next_row;
        }
        _state->condition_cache_next_row = target_row;
    }
}

void OrcReader::_mark_condition_cache_surviving_rows(const IColumn::Filter& keep_filter,
                                                     size_t rows) const {
    DORIS_CHECK(keep_filter.size() == rows);
    if (_state->condition_cache_ctx == nullptr || _state->condition_cache_ctx->is_hit) {
        return;
    }
    DORIS_CHECK(_state->condition_cache_ctx->filter_result != nullptr);
    const auto base_granule = _state->condition_cache_ctx->base_granule;
    auto& cache = *_state->condition_cache_ctx->filter_result;
    constexpr uint64_t granule_size = ConditionCacheContext::GRANULE_SIZE;
    for (size_t row = 0; row < rows; ++row) {
        if (keep_filter[row] == 0) {
            continue;
        }
        const auto granule =
                static_cast<int64_t>((_state->current_batch_first_row + row) / granule_size);
        const auto cache_idx = granule - base_granule;
        if (cache_idx >= 0 && static_cast<size_t>(cache_idx) < cache.size()) {
            cache[static_cast<size_t>(cache_idx)] = true;
        }
    }
}

void OrcReader::_mark_condition_cache_selected_rows(
        size_t rows, const std::vector<size_t>* selected_rows) const {
    if (_state->condition_cache_ctx == nullptr || _state->condition_cache_ctx->is_hit) {
        return;
    }
    DORIS_CHECK(_state->condition_cache_ctx->filter_result != nullptr);
    const auto base_granule = _state->condition_cache_ctx->base_granule;
    auto& cache = *_state->condition_cache_ctx->filter_result;
    constexpr uint64_t granule_size = ConditionCacheContext::GRANULE_SIZE;
    const auto mark_row = [&](size_t row) {
        DORIS_CHECK(row < rows);
        const auto granule =
                static_cast<int64_t>((_state->current_batch_first_row + row) / granule_size);
        const auto cache_idx = granule - base_granule;
        if (cache_idx >= 0 && static_cast<size_t>(cache_idx) < cache.size()) {
            cache[static_cast<size_t>(cache_idx)] = true;
        }
    };
    if (selected_rows == nullptr) {
        for (size_t row = 0; row < rows; ++row) {
            mark_row(row);
        }
        return;
    }
    for (const auto row : *selected_rows) {
        mark_row(row);
    }
}

Status OrcReader::_init_lazy_predicate_block() {
    std::vector<std::optional<format::LocalColumnId>> position_to_column(
            _request->local_positions.size());
    for (const auto& [file_column_id, local_position] : _request->local_positions) {
        const auto position = local_position.value();
        if (position >= position_to_column.size()) {
            return Status::InvalidArgument("ORC scan local position {} is out of range {}",
                                           position, position_to_column.size());
        }
        if (position_to_column[position].has_value()) {
            return Status::InvalidArgument("ORC scan local position {} is duplicated", position);
        }
        position_to_column[position] = file_column_id;
    }

    auto& filter_block = _state->orc_lazy_predicate_block;
    filter_block.reserve(position_to_column.size());
    for (size_t position = 0; position < position_to_column.size(); ++position) {
        if (!position_to_column[position].has_value()) {
            return Status::InvalidArgument("ORC scan local positions are not dense at {}",
                                           position);
        }
        const auto file_column_id = *position_to_column[position];
        if (_request->is_unused_count_star_placeholder(file_column_id)) {
            filter_block.insert({std::make_shared<DataTypeUInt8>(), ""});
            continue;
        }
        if (is_row_position_column(file_column_id)) {
            auto field = row_position_column_definition();
            filter_block.insert({field.type->create_column(), field.type, field.name});
            continue;
        }
        if (is_global_rowid_column(file_column_id)) {
            auto field = nullable_global_rowid_column_definition();
            filter_block.insert({field.type->create_column(), field.type, field.name});
            continue;
        }
        const auto& column_type = _state->read_types[position];
        filter_block.insert({column_type->create_column(), column_type,
                             _state->root_type->getFieldName(file_column_id.value())});
    }

    return Status::OK();
}

Status OrcReader::_filter_orc_batch(::orc::ColumnVectorBatch& data, uint16_t* sel, uint16_t size,
                                    void* /*arg*/) {
    if (!_state->orc_lazy_read_enabled || sel == nullptr || size == 0) {
        data.numElements = size;
        return Status::OK();
    }
    if (size > MAX_ORC_READ_BATCH_SIZE) {
        return Status::InvalidArgument("ORC lazy filter batch size {} exceeds {}", size,
                                       MAX_ORC_READ_BATCH_SIZE);
    }

    auto* struct_batch = dynamic_cast<::orc::StructVectorBatch*>(&data);
    if (struct_batch == nullptr) {
        return Status::InternalError("New ORC lazy filter expects struct row batch");
    }

    // Reuse the callback's column layout and buffers. A fully rejected SDK batch can
    // invoke this callback again before get_block() returns, so clear its prior rows first.
    auto& filter_block = _state->orc_lazy_predicate_block;
    if (filter_block.columns() == 0) {
        RETURN_IF_ERROR(_init_lazy_predicate_block());
    }
    filter_block.clear_column_data(_request->local_positions.size());

    std::vector<size_t> candidates;
    // Direct-encoded batches retain the dense path without allocating a second row-index vector.
    const bool dictionary_filter = _string_dict_filter->has_matches();
    if (dictionary_filter) {
        RETURN_IF_ERROR(_string_dict_filter->select_rows(*struct_batch, size, &candidates));
    }
    const auto* remap = dictionary_filter && candidates.size() != size ? &candidates : nullptr;
    const size_t candidate_rows = remap == nullptr ? size : candidates.size();
    std::set<format::LocalColumnId> decoded_columns;
    RETURN_IF_ERROR(_decode_columns(*struct_batch, _request->predicate_columns, size, &filter_block,
                                    &decoded_columns, remap));
    IColumn::Filter keep_filter(candidate_rows, 1);
    RETURN_IF_ERROR(_build_keep_filter(&filter_block, candidate_rows, &keep_filter));

    _state->orc_lazy_selected_rows.clear();
    _state->orc_lazy_selected_rows.reserve(candidate_rows);
    uint16_t selected_rows = 0;
    for (size_t row = 0; row < candidate_rows; ++row) {
        if (keep_filter[row] == 0) {
            continue;
        }
        const auto physical_row = remap == nullptr ? row : candidates[row];
        sel[selected_rows++] = static_cast<uint16_t>(physical_row);
        _state->orc_lazy_selected_rows.push_back(physical_row);
    }
    // Leaders now contain dictionary candidates, not every physical row (e.g. 5 of 4096).
    // Compact them with residual results here; get_block must not apply physical indices twice.
    if (selected_rows != candidate_rows) {
        _filter_decoded_columns(&filter_block, keep_filter, selected_rows, decoded_columns);
    }
    _state->orc_lazy_input_rows = size;
    _state->orc_lazy_selection_valid = true;
    data.numElements = selected_rows;
    const auto filtered_rows = cast_set<int64_t>(size - selected_rows);
    _reader_statistics.lazy_read_filtered_rows += filtered_rows;
    return Status::OK();
}

Status OrcReader::_materialize_dictionary_selection(const ::orc::StructVectorBatch& batch,
                                                    size_t physical_rows,
                                                    const std::vector<size_t>& candidates,
                                                    Block* block, size_t* rows) {
    std::set<format::LocalColumnId> decoded;
    RETURN_IF_ERROR(_decode_columns(batch, _request->predicate_columns, physical_rows, block,
                                    &decoded, &candidates));
    RETURN_IF_ERROR(_decode_columns(batch, _request->non_predicate_columns, physical_rows, block,
                                    &decoded, &candidates));
    IColumn::Filter keep(candidates.size(), 1);
    auto status = _build_keep_filter(block, candidates.size(), &keep);
    if (!status.ok()) {
        return status.prepend("Orc row reader nextBatch failed. reason = ");
    }
    std::vector<size_t> surviving_rows;
    for (size_t row = 0; row < candidates.size(); ++row) {
        if (keep[row] != 0) {
            surviving_rows.push_back(candidates[row]);
        }
    }
    // Condition-cache granules use file row positions, not compact dictionary-candidate positions.
    _mark_condition_cache_selected_rows(physical_rows, &surviving_rows);
    *rows = candidates.size();
    _filter_block_with_keep_filter(block, keep, surviving_rows.size(), rows);
    return Status::OK();
}

Status OrcReader::_decode_column(const ::orc::Type& file_type, const ::orc::Type& selected_type,
                                 const ::orc::ColumnVectorBatch& batch,
                                 const DataTypePtr& column_type, MutableColumnPtr& column,
                                 size_t rows, const std::vector<size_t>* selected_rows) const {
    DBUG_EXECUTE_IF("OrcReader::_decode_column", DBUG_RUN_CALLBACK());
    DORIS_CHECK(file_type.getKind() == selected_type.getKind());
    DORIS_CHECK(column->is_nullable());
    OrcDecodedColumnView view;
    view.file_type = &file_type;
    view.selected_type = &selected_type;
    view.batch = &batch;
    view.rows = rows;
    view.selected_rows = selected_rows;
    view.timestamp_context = &_state->timestamp_plan.decode_context();
    view.enable_mapping_timestamp_tz = _enable_mapping_timestamp_tz;
    return orc_serde_utils::read_orc_column(column_type->get_serde(), column, view);
}

Status OrcReader::get_block(Block* file_block, size_t* rows, bool* eof) {
    SCOPED_TIMER(_orc_profile.total_time);
    DORIS_CHECK(file_block != nullptr);
    DORIS_CHECK(rows != nullptr);
    DORIS_CHECK(eof != nullptr);
    if (_state == nullptr) {
        return Status::Uninitialized("OrcReader is not open");
    }
    *rows = 0;
    file_block->clear_column_data(file_block->columns());
    if (_io_ctx != nullptr && _io_ctx->should_stop) {
        *eof = true;
        _eof = true;
        return Status::OK();
    }
    if (_eof) {
        *eof = true;
        return Status::OK();
    }
    if (!_state->row_reader_created || _state->batch == nullptr) {
        return Status::Uninitialized("OrcReader is not open");
    }

    bool has_next = false;
    std::optional<uint64_t> fetched_row_id;
    while (true) {
        try {
            const auto batch_size = _read_batch_size();
            if (_state->batch->capacity != batch_size) {
                // ORC uses the batch capacity as its decode limit. Resize before next(), without
                // recreating the RowReader or losing its position when the adaptive cap changes.
                _state->batch = _state->row_reader->createRowBatch(batch_size);
            }
            if (_request->row_ids.has_value()) {
                if (_state->next_row_id >= _request->row_ids->size()) {
                    _eof = true;
                    *eof = true;
                    return Status::OK();
                }
                fetched_row_id = static_cast<uint64_t>((*_request->row_ids)[_state->next_row_id]);
                // Row ids are sorted globally and can cross the per-writer-timezone ranges.
                while (_state->timestamp_plan.requires_stripe_reader() &&
                       *fetched_row_id >= _state->row_reader_range_end_row) {
                    bool advanced = false;
                    RETURN_IF_ERROR(_advance_to_next_stripe_range(&advanced));
                    DORIS_CHECK(advanced);
                }
                // Exercise seek failures inside the phase-two materialization error boundary.
                DBUG_EXECUTE_IF("OrcReader::rowid_seek.inject_error",
                                { throw std::runtime_error("injected ORC RowID seek failure"); });
                _state->row_reader->seekToRow(*fetched_row_id);
            }
            // Condition-cache seeks can perform I/O, so keep them in the same cancellation
            // boundary as next().
            if (!_request->row_ids.has_value()) {
                _skip_condition_cache_false_granules(rows, eof);
            }
            if (*eof) {
                return Status::OK();
            }
            _state->orc_lazy_selection_valid = false;
            _state->orc_lazy_selected_rows.clear();
            _state->orc_lazy_input_rows = 0;
            has_next = _state->row_reader->next(*_state->batch);
            if (_request->row_ids.has_value() && has_next) {
                ++_state->next_row_id;
            }
        } catch (const std::exception& e) {
            if (is_orc_stop(_io_ctx.get(), e)) {
                file_block->clear_column_data(file_block->columns());
                *rows = 0;
                *eof = true;
                _eof = true;
                return Status::OK();
            }
            return orc_next_batch_error(e);
        }
        if (has_next) {
            if (_state->orc_lazy_read_enabled && _state->orc_lazy_selection_valid &&
                _state->batch != nullptr && _state->batch->numElements == 0 &&
                _state->orc_lazy_input_rows > 0 && _state->orc_lazy_selected_rows.empty()) {
                // ORC lazy can read rows but return an empty batch when the callback rejects all
                // rows. Keep pulling so callers either see real rows or a clean EOF.
                continue;
            }
            break;
        }
        if (_request->row_ids.has_value()) {
            return Status::InternalError("ORC row id {} could not be read from the current split",
                                         *fetched_row_id);
        }
        bool advanced = false;
        RETURN_IF_ERROR(_advance_to_next_stripe_range(&advanced));
        if (!advanced) {
            _eof = true;
            *eof = true;
            return Status::OK();
        }
    }

    const auto batch_rows = static_cast<size_t>(_state->batch->numElements);
    const auto batch_first_row = fetched_row_id.value_or(_state->row_reader->getRowNumber());
    _state->current_batch_first_row = batch_first_row;
    _state->condition_cache_next_row = _state->current_batch_first_row + batch_rows;
    auto* struct_batch = dynamic_cast<::orc::StructVectorBatch*>(_state->batch.get());
    if (struct_batch == nullptr) {
        return Status::InternalError("New ORC reader expects struct row batch");
    }

    const bool orc_lazy_read_applied =
            _state->orc_lazy_read_enabled && _state->orc_lazy_selection_valid;
    if (orc_lazy_read_applied && _state->orc_lazy_input_rows != batch_rows) {
        return Status::InternalError("ORC lazy filter selected from {} rows but batch has {} rows",
                                     _state->orc_lazy_input_rows, batch_rows);
    }

    // Without the SDK lazy callback, dictionary codes still avoid expanding rejected strings.
    if (!orc_lazy_read_applied && _string_dict_filter->has_matches()) {
        std::vector<size_t> candidates;
        RETURN_IF_ERROR(_string_dict_filter->select_rows(*struct_batch, batch_rows, &candidates));
        if (candidates.size() != batch_rows) {
            RETURN_IF_ERROR(_materialize_dictionary_selection(*struct_batch, batch_rows, candidates,
                                                              file_block, rows));
            *eof = false;
            return Status::OK();
        }
    }

    std::set<format::LocalColumnId> decoded_columns;
    if (orc_lazy_read_applied) {
        // The callback already converted these leaders. Exchange ownership with the empty
        // output columns so each predicate value is copied once and scratch can be reused.
        for (const auto& projection : _request->predicate_columns) {
            const auto column_id = projection.column_id();
            const auto position = _request->local_positions.at(column_id).value();
            std::swap(file_block->get_by_position(position).column,
                      _state->orc_lazy_predicate_block.get_by_position(position).column);
            decoded_columns.insert(column_id);
        }
    } else {
        RETURN_IF_ERROR(_decode_columns(*struct_batch, _request->predicate_columns, batch_rows,
                                        file_block, &decoded_columns));
    }

    size_t selected_rows = batch_rows;
    std::vector<size_t> selected_row_indices;
    const std::vector<size_t>* non_predicate_selected_rows = nullptr;
    if (orc_lazy_read_applied) {
        selected_rows = _state->orc_lazy_selected_rows.size();
        if (selected_rows != batch_rows) {
            selected_row_indices = _state->orc_lazy_selected_rows;
            non_predicate_selected_rows = &selected_row_indices;
        }
        _mark_condition_cache_selected_rows(batch_rows, non_predicate_selected_rows);
    }

    RETURN_IF_ERROR(_decode_columns(*struct_batch, _request->non_predicate_columns, batch_rows,
                                    file_block, &decoded_columns, non_predicate_selected_rows));

    *rows = batch_rows;
    if (orc_lazy_read_applied) {
        if (selected_rows != batch_rows) {
            *rows = selected_rows;
        }
        _state->orc_lazy_selection_valid = false;
    } else {
        auto filter_status = _filter_block(file_block, rows);
        if (!filter_status.ok()) {
            // V2 evaluates residual predicates after ORC returns the batch, while callers retain
            // the historical nextBatch error contract used to identify row-filter failures.
            filter_status.prepend("Orc row reader nextBatch failed. reason = ");
            return filter_status;
        }
    }
    *eof = false;
    return Status::OK();
}

// COUNT and MIN/MAX share selected-stripe metadata and the same conservative fallback contract.
// NOLINTNEXTLINE(readability-function-size)
Status OrcReader::get_aggregate_result(const format::FileAggregateRequest& request,
                                       format::FileAggregateResult* result) {
    SCOPED_TIMER(_orc_profile.total_time);
    DORIS_CHECK(result != nullptr);
    if (_state == nullptr || _state->reader == nullptr || _state->root_type == nullptr) {
        return Status::Uninitialized("OrcReader is not open");
    }

    result->count = 0;
    result->columns.clear();
    if (request.agg_type != TPushAggOp::type::COUNT &&
        request.agg_type != TPushAggOp::type::MINMAX) {
        return Status::NotSupported("Unsupported ORC aggregate pushdown type {}", request.agg_type);
    }

    std::vector<uint64_t> selected_stripes;
    RETURN_IF_ERROR(_collect_selected_stripes(&selected_stripes));

    for (const auto stripe_index : selected_stripes) {
        std::unique_ptr<::orc::StripeInformation> stripe_information;
        try {
            stripe_information = _state->reader->getStripe(stripe_index);
        } catch (const std::exception& e) {
            return Status::InternalError("Failed to read ORC stripe {}: {}", stripe_index,
                                         e.what());
        }
        DORIS_CHECK(stripe_information != nullptr);
        result->count += cast_set<int64_t>(stripe_information->getNumberOfRows());
    }

    if (request.agg_type == TPushAggOp::type::COUNT) {
        if (request.columns.empty()) {
            return Status::OK();
        }
        if (request.columns.size() != 1) {
            return Status::NotSupported("ORC COUNT pushdown only supports one count column");
        }
        const auto& count_projection = request.columns[0].projection;
        if (!count_projection.is_full() || !count_projection.children.empty()) {
            return Status::NotSupported(
                    "ORC COUNT pushdown only supports top-level column projection");
        }
        if (count_projection.local_id() < 0 ||
            count_projection.local_id() >=
                    static_cast<int32_t>(_state->root_type->getSubtypeCount())) {
            return Status::InvalidArgument("Invalid ORC COUNT aggregate column id {}",
                                           count_projection.local_id());
        }
        const auto* count_type =
                _state->root_type->getSubtype(static_cast<uint64_t>(count_projection.local_id()));
        DORIS_CHECK(count_type != nullptr);

        std::vector<uint32_t> date_column_ids;
        const auto collect_dates = [&](auto&& self, const ::orc::Type& type) -> void {
            if (type.getKind() == ::orc::TypeKind::DATE) {
                date_column_ids.push_back(cast_set<uint32_t>(type.getColumnId()));
            }
            for (uint64_t i = 0; i < type.getSubtypeCount(); ++i) {
                self(self, *type.getSubtype(i));
            }
        };
        collect_dates(collect_dates, *count_type);

        result->count = 0;
        const auto stripe_statistics_count = _state->reader->getNumberOfStripeStatistics();
        for (const auto stripe_index : selected_stripes) {
            if (stripe_index >= stripe_statistics_count) {
                return Status::NotSupported(
                        "Missing ORC stripe statistics for COUNT column kind {} in stripe {}",
                        static_cast<int>(count_type->getKind()), stripe_index);
            }
            std::unique_ptr<::orc::StripeStatistics> stripe_statistics;
            try {
                stripe_statistics = _state->reader->getStripeStatistics(stripe_index);
            } catch (const std::exception& e) {
                return Status::InternalError("Failed to read ORC stripe statistics {}: {}",
                                             stripe_index, e.what());
            }
            if (stripe_statistics == nullptr) {
                return Status::NotSupported("Missing ORC stripe statistics for stripe {}",
                                            stripe_index);
            }
            // COUNT skips decoding even for complex arguments. Every DATE leaf must be safe,
            // including an unrepresentable day inside otherwise valid bounds, to preserve errors.
            for (const auto column_id : date_column_ids) {
                // Schema IDs can outlive truncated stripe statistics; the SDK lookup is unchecked.
                if (column_id >= stripe_statistics->getNumberOfColumns()) {
                    return Status::NotSupported("Missing ORC DATE statistics for COUNT");
                }
                const auto* date_statistics = dynamic_cast<const ::orc::DateColumnStatistics*>(
                        stripe_statistics->getColumnStatistics(column_id));
                if (date_statistics == nullptr ||
                    (date_statistics->getNumberOfValues() != 0 &&
                     (!date_statistics->hasMinimum() || !date_statistics->hasMaximum() ||
                      !epoch_days_range_is_representable(date_statistics->getMinimum(),
                                                         date_statistics->getMaximum())))) {
                    return Status::NotSupported("ORC DATE COUNT requires value validation");
                }
            }
            if (count_type->getColumnId() >= stripe_statistics->getNumberOfColumns()) {
                return Status::NotSupported("Missing ORC COUNT column statistics");
            }
            const auto* column_statistics = stripe_statistics->getColumnStatistics(
                    cast_set<uint32_t>(count_type->getColumnId()));
            if (column_statistics == nullptr) {
                return Status::NotSupported(
                        "Missing ORC COUNT statistics for column kind {} in stripe {}",
                        static_cast<int>(count_type->getKind()), stripe_index);
            }
            result->count += cast_set<int64_t>(column_statistics->getNumberOfValues());
        }
        return Status::OK();
    }

    result->columns.resize(request.columns.size());
    if (selected_stripes.empty()) {
        return Status::NotSupported("No ORC stripe selected for min/max pushdown");
    }

    const auto stripe_statistics_count = _state->reader->getNumberOfStripeStatistics();
    for (size_t column_idx = 0; column_idx < request.columns.size(); ++column_idx) {
        const auto& request_column = request.columns[column_idx];
        const ::orc::Type* leaf_type = nullptr;
        RETURN_IF_ERROR(find_projected_minmax_leaf(*_state->root_type, request_column.projection,
                                                   &leaf_type));
        DORIS_CHECK(leaf_type != nullptr);
        if (leaf_type->getKind() == ::orc::TypeKind::TIMESTAMP &&
            _state->reader->getWriterVersion() < ::orc::WriterVersion_ORC_135) {
            return Status::NotSupported(
                    "ORC TIMESTAMP min/max statistics are unsafe before writer version ORC-135");
        }
        if (leaf_type->getKind() == ::orc::TypeKind::TIMESTAMP_INSTANT &&
            !_enable_mapping_timestamp_tz) {
            // Raw timestamp order does not preserve local DATETIMEV2 order across a DST fold.
            int32_t fixed_offset_seconds = 0;
            if (!TimezoneUtils::try_get_fixed_offset_seconds(_state->timezone_obj,
                                                             &fixed_offset_seconds)) {
                return Status::NotSupported(
                        "ORC timestamp min/max pushdown requires a fixed-offset timezone");
            }
        }

        auto& aggregate_column = result->columns[column_idx];
        aggregate_column.projection = request_column.projection;
        for (const auto stripe_index : selected_stripes) {
            if (stripe_index >= stripe_statistics_count) {
                return Status::NotSupported(
                        "Missing ORC stripe statistics for stripe {} and column kind {}",
                        stripe_index, static_cast<int>(leaf_type->getKind()));
            }
            std::unique_ptr<::orc::StripeStatistics> stripe_statistics;
            try {
                if (leaf_type->getKind() == ::orc::TIMESTAMP &&
                    orc_serde_utils::has_nanosecond_timestamp(*_state->root_type) &&
                    _state->reader->getWriterId() == ::orc::ORC_CPP_WRITER) {
                    // Named-zone C++ statistics use SDK historical offsets, whereas rows use cctz.
                    // Preserve exact metadata aggregates for fixed-zone writers; otherwise scan rows.
                    const auto stripe = _state->reader->getStripe(stripe_index);
                    const auto& name = stripe->getWriterTimezone();
                    cctz::time_zone writer_zone;
                    int32_t offset = 0;
                    if (!TimezoneUtils::find_cctz_time_zone(name.empty() ? "GMT" : name,
                                                            writer_zone) ||
                        !TimezoneUtils::try_get_fixed_offset_seconds(writer_zone, &offset)) {
                        return Status::NotSupported(
                                "ORC C++ named-zone mixed nanos timestamps require row min/max");
                    }
                }
                stripe_statistics = _state->reader->getStripeStatistics(stripe_index);
            } catch (const std::exception& e) {
                return Status::InternalError("Failed to read ORC stripe statistics {}: {}",
                                             stripe_index, e.what());
            }
            if (stripe_statistics == nullptr) {
                return Status::NotSupported("Missing ORC stripe statistics for stripe {}",
                                            stripe_index);
            }
            if (leaf_type->getColumnId() >= stripe_statistics->getNumberOfColumns()) {
                return Status::NotSupported("Missing ORC min/max column statistics");
            }
            const auto* column_statistics = stripe_statistics->getColumnStatistics(
                    cast_set<uint32_t>(leaf_type->getColumnId()));
            if (column_statistics == nullptr) {
                return Status::NotSupported(
                        "Missing ORC min/max statistics for column kind {} in stripe {}",
                        static_cast<int>(leaf_type->getKind()), stripe_index);
            }

            segment_v2::ZoneMap zone_map;
            if (!build_zone_map_from_orc_statistics(*leaf_type, *column_statistics,
                                                    _state->timezone_obj,
                                                    _enable_mapping_timestamp_tz, &zone_map)) {
                return Status::NotSupported(
                        "Missing ORC min/max statistics for column kind {} in stripe {}",
                        static_cast<int>(leaf_type->getKind()), stripe_index);
            }
            if (!zone_map.has_not_null) {
                continue;
            }
            if (!aggregate_column.has_min || zone_map.min_value < aggregate_column.min_value) {
                aggregate_column.min_value = zone_map.min_value;
                aggregate_column.has_min = true;
            }
            if (!aggregate_column.has_max || aggregate_column.max_value < zone_map.max_value) {
                aggregate_column.max_value = zone_map.max_value;
                aggregate_column.has_max = true;
            }
        }
        if (!aggregate_column.has_min || !aggregate_column.has_max) {
            return Status::NotSupported("No ORC non-null statistics selected for min/max pushdown");
        }
    }
    return Status::OK();
}

Status OrcReader::_decode_column_into_block(const ::orc::StructVectorBatch& struct_batch,
                                            format::LocalColumnId file_column_id, size_t rows,
                                            Block* file_block,
                                            const std::vector<size_t>* selected_rows) const {
    DORIS_CHECK(file_block != nullptr);
    if (is_virtual_column(file_column_id)) {
        return Status::OK();
    }
    const auto position_it = _request->local_positions.find(file_column_id);
    DORIS_CHECK(position_it != _request->local_positions.end());
    const auto block_position = position_it->second;
    DORIS_CHECK(block_position.value() < file_block->columns());
    const auto* type = _state->root_type->getSubtype(static_cast<uint64_t>(file_column_id.value()));
    DORIS_CHECK(type != nullptr);
    const auto batch_index_it = _state->column_to_selected_batch_index.find(file_column_id);
    DORIS_CHECK(batch_index_it != _state->column_to_selected_batch_index.end());
    const size_t selected_batch_idx = batch_index_it->second;
    DORIS_CHECK(selected_batch_idx < struct_batch.fields.size());
    const auto* selected_type = _state->selected_type->getSubtype(selected_batch_idx);
    DORIS_CHECK(selected_type != nullptr);
    auto column = file_block->get_by_position(block_position.value()).column->assert_mutable();
    auto status =
            _decode_column(*type, *selected_type, *struct_batch.fields[selected_batch_idx],
                           _state->read_types[block_position.value()], column, rows, selected_rows);
    if (!status.ok()) {
        // The decoders work on a bare value buffer and cannot name the column themselves; without
        // this the user only learns that some DATE/TIMESTAMP in some file is unrepresentable.
        return status.prepend(fmt::format(
                "Failed to decode ORC column '{}': ",
                _state->root_type->getFieldName(static_cast<uint64_t>(file_column_id.value()))));
    }
    file_block->replace_by_position(block_position.value(), std::move(column));
    return Status::OK();
}

Status OrcReader::_decode_columns(const ::orc::StructVectorBatch& struct_batch,
                                  const std::vector<format::LocalColumnIndex>& projections,
                                  size_t rows, Block* file_block,
                                  std::set<format::LocalColumnId>* decoded_columns,
                                  const std::vector<size_t>* selected_rows) const {
    DORIS_CHECK(decoded_columns != nullptr);
    for (const auto& projection : projections) {
        const auto file_column_id = projection.column_id();
        if (!decoded_columns->insert(file_column_id).second) {
            continue;
        }
        if (_request->is_unused_count_star_placeholder(file_column_id)) {
            const auto position = _request->local_positions.at(file_column_id).value();
            file_block->get_by_position(position).column->assert_mutable()->insert_many_defaults(
                    selected_rows == nullptr ? rows : selected_rows->size());
        } else if (is_row_position_column(file_column_id)) {
            _fill_row_position_column(file_block, rows, selected_rows);
        } else if (is_global_rowid_column(file_column_id)) {
            RETURN_IF_ERROR(_fill_global_rowid_column(file_block, rows, selected_rows));
        } else {
            RETURN_IF_ERROR(_decode_column_into_block(struct_batch, file_column_id, rows,
                                                      file_block, selected_rows));
        }
    }
    return Status::OK();
}

// The row-position virtual column stores the original physical ORC row number.
void OrcReader::_fill_row_position_column(Block* file_block, size_t rows,
                                          const std::vector<size_t>* selected_rows) const {
    const auto position_it =
            _request->local_positions.find(format::LocalColumnId(format::ROW_POSITION_COLUMN_ID));
    if (position_it == _request->local_positions.end()) {
        return;
    }
    DORIS_CHECK(file_block != nullptr);
    const auto block_position = position_it->second;
    DORIS_CHECK(block_position.value() < file_block->columns());
    auto column = file_block->get_by_position(block_position.value()).column->assert_mutable();
    const auto output_rows = decode_row_count(rows, selected_rows);
    if (auto* nullable_column = check_and_get_column<ColumnNullable>(*column)) {
        auto& data = assert_cast<ColumnInt64&>(nullable_column->get_nested_column()).get_data();
        auto& null_map = nullable_column->get_null_map_data();
        const auto old_size = data.size();
        data.resize(old_size + output_rows);
        null_map.resize_fill(old_size + output_rows, 0);
        for (size_t row = 0; row < output_rows; ++row) {
            data[old_size + row] = cast_set<int64_t>(_state->current_batch_first_row +
                                                     source_row_at(row, selected_rows));
        }
    } else {
        auto& data = assert_cast<ColumnInt64&>(*column).get_data();
        const auto old_size = data.size();
        data.resize(old_size + output_rows);
        for (size_t row = 0; row < output_rows; ++row) {
            data[old_size + row] = cast_set<int64_t>(_state->current_batch_first_row +
                                                     source_row_at(row, selected_rows));
        }
    }
    file_block->replace_by_position(block_position.value(), std::move(column));
}

Status OrcReader::_fill_global_rowid_column(Block* file_block, size_t rows,
                                            const std::vector<size_t>* selected_rows) const {
    const auto position_it =
            _request->local_positions.find(format::LocalColumnId(format::GLOBAL_ROWID_COLUMN_ID));
    if (position_it == _request->local_positions.end()) {
        return Status::OK();
    }
    if (!_global_rowid_context.has_value()) {
        return Status::InvalidArgument("ORC global row id requested without row id context");
    }

    DORIS_CHECK(file_block != nullptr);
    const auto block_position = position_it->second;
    DORIS_CHECK(block_position.value() < file_block->columns());
    auto column = file_block->get_by_position(block_position.value()).column->assert_mutable();
    const auto output_rows = decode_row_count(rows, selected_rows);

    ColumnString* data_column = nullptr;
    ColumnUInt8::Container* null_map = nullptr;
    if (auto* nullable_column = check_and_get_column<ColumnNullable>(*column)) {
        data_column = check_and_get_column<ColumnString>(nullable_column->get_nested_column());
        null_map = &nullable_column->get_null_map_data();
    } else {
        data_column = check_and_get_column<ColumnString>(*column);
    }
    if (data_column == nullptr) {
        return Status::InvalidArgument("ORC global row id column must be STRING");
    }
    if (null_map != nullptr) {
        null_map->resize_fill(null_map->size() + output_rows, 0);
    }

    const auto& context = *_global_rowid_context;
    for (size_t row = 0; row < output_rows; ++row) {
        const auto row_id = cast_set<uint32_t>(_state->current_batch_first_row +
                                               source_row_at(row, selected_rows));
        const GlobalRowLoacationV2 location(context.version, context.backend_id, context.file_id,
                                            row_id);
        data_column->insert_data(reinterpret_cast<const char*>(&location), sizeof(location));
    }
    file_block->replace_by_position(block_position.value(), std::move(column));
    return Status::OK();
}

bool OrcReader::_can_filter_with_decoded_columns(
        const std::set<format::LocalColumnId>& decoded_columns) const {
    auto expr_can_run = [&](const VExprContextSPtr& expr) {
        DORIS_CHECK(expr != nullptr);
        std::set<int> block_positions;
        expr->root()->collect_slot_column_ids(block_positions);
        for (const auto block_position : block_positions) {
            if (block_position < 0) {
                return false;
            }
            const auto local_position = format::LocalIndex(cast_set<size_t>(block_position));
            const auto position_it = std::ranges::find_if(
                    _request->local_positions,
                    [&](const auto& entry) { return entry.second == local_position; });
            if (position_it == _request->local_positions.end() ||
                !decoded_columns.contains(position_it->first)) {
                return false;
            }
        }
        return true;
    };

    for (const auto& conjunct : _request->conjuncts) {
        if (!expr_can_run(conjunct)) {
            return false;
        }
    }
    for (const auto& delete_conjunct : _request->delete_conjuncts) {
        if (!expr_can_run(delete_conjunct)) {
            return false;
        }
    }
    return true;
}

bool OrcReader::_filter_has_row_level_predicates() const {
    return !_request->conjuncts.empty() || !_request->delete_conjuncts.empty();
}

Status OrcReader::_build_keep_filter(Block* file_block, size_t rows,
                                     IColumn::Filter* keep_filter) const {
    DORIS_CHECK(keep_filter != nullptr);
    if (!_filter_has_row_level_predicates()) {
        return Status::OK();
    }
    DORIS_CHECK(file_block != nullptr);
    DORIS_CHECK(keep_filter->size() == rows);
    if (rows == 0) {
        return Status::OK();
    }

    RETURN_IF_ERROR(_execute_conjuncts(file_block, rows, keep_filter));
    RETURN_IF_ERROR(_execute_delete_conjuncts(file_block, rows, keep_filter));
    return Status::OK();
}

Status OrcReader::_filter_block(Block* file_block, size_t* rows) const {
    if (!_filter_has_row_level_predicates()) {
        return Status::OK();
    }
    DORIS_CHECK(file_block != nullptr);
    DORIS_CHECK(rows != nullptr);
    if (*rows == 0) {
        return Status::OK();
    }

    IColumn::Filter keep_filter(*rows, 1);
    RETURN_IF_ERROR(_build_keep_filter(file_block, *rows, &keep_filter));
    _mark_condition_cache_surviving_rows(keep_filter, *rows);
    size_t selected_rows = 0;
    for (const auto keep : keep_filter) {
        selected_rows += keep != 0;
    }
    _filter_block_with_keep_filter(file_block, keep_filter, selected_rows, rows);
    return Status::OK();
}

void OrcReader::_filter_block_with_keep_filter(Block* file_block,
                                               const IColumn::Filter& keep_filter,
                                               size_t selected_rows, size_t* rows) const {
    DORIS_CHECK(file_block != nullptr);
    DORIS_CHECK(rows != nullptr);
    if (selected_rows == *rows) {
        return;
    }
    _filter_requested_columns(file_block, keep_filter, selected_rows);
    *rows = selected_rows;
}

void OrcReader::_filter_decoded_columns(
        Block* file_block, const IColumn::Filter& keep_filter, size_t selected_rows,
        const std::set<format::LocalColumnId>& decoded_columns) const {
    DORIS_CHECK(file_block != nullptr);
    for (const auto file_column_id : decoded_columns) {
        const auto position_it = _request->local_positions.find(file_column_id);
        DORIS_CHECK(position_it != _request->local_positions.end());
        const auto position = position_it->second.value();
        DORIS_CHECK(position < file_block->columns());
        file_block->replace_by_position(
                position,
                file_block->get_by_position(position).column->filter(keep_filter, selected_rows));
    }
}

Status OrcReader::_execute_conjuncts(Block* file_block, size_t rows,
                                     IColumn::Filter* keep_filter) const {
    DORIS_CHECK(file_block != nullptr);
    DORIS_CHECK(keep_filter != nullptr);
    auto& state = *_state;
    if (!state.scan_conjunct_order_initialized) {
        state.scan_conjunct_order_initialized = true;
        if (state.reorder_scan_conjuncts_by_cost || state.execute_scan_conjuncts_selective) {
            state.ordered_scan_conjuncts = _request->conjuncts;
            // Evaluating on surviving rows or in another order is only semantically neutral for
            // conjuncts that are deterministic and total. One unsafe conjunct (random(), an
            // error-preserving cast or function) keeps the whole list on the full-width
            // request-order path so no error it would raise on a rejected row is hidden.
            const bool all_safe =
                    std::ranges::all_of(state.ordered_scan_conjuncts, [](const auto& conjunct) {
                        return conjunct != nullptr && conjunct->root() != nullptr &&
                               conjunct->root()->is_safe_to_execute_on_selected_rows();
                    });
            if (all_safe) {
                if (state.reorder_scan_conjuncts_by_cost) {
                    VExpr::reorder_conjuncts_by_cost(state.ordered_scan_conjuncts);
                }
            } else {
                state.ordered_scan_conjuncts.clear();
                state.reorder_scan_conjuncts_by_cost = false;
                state.execute_scan_conjuncts_selective = false;
            }
        }
    }
    if (state.execute_scan_conjuncts_selective && state.ordered_scan_conjuncts.size() > 1) {
        // The scan owns one VExprContext per conjunct, so FilterRuntimeStats accumulate across
        // batches; recheck the measured order periodically once enough rows were timed.
        if (state.adaptively_reorder_scan_conjuncts &&
            ++state.scan_conjunct_batches % kScanConjunctReorderIntervalBatches == 0) {
            VExprContext::adaptive_reorder_conjuncts(
                    state.ordered_scan_conjuncts, VExprContext::FilterRuntimeStats::kTimingMinRows);
        }
        bool can_filter_all = false;
        RETURN_IF_ERROR(VExprContext::execute_conjuncts_selective(
                state.ordered_scan_conjuncts, nullptr, file_block, keep_filter, &can_filter_all));
        return Status::OK();
    }
    const auto& conjuncts = state.ordered_scan_conjuncts.empty() ? _request->conjuncts
                                                                 : state.ordered_scan_conjuncts;
    for (const auto& conjunct : conjuncts) {
        IColumn::Filter conjunct_filter(rows, 1);
        bool can_filter_all = false;
        RETURN_IF_ERROR(conjunct->execute_filter(file_block, conjunct_filter.data(), rows, false,
                                                 &can_filter_all));
        if (can_filter_all) {
            std::fill(keep_filter->begin(), keep_filter->end(), 0);
            return Status::OK();
        }
        for (size_t row = 0; row < rows; ++row) {
            (*keep_filter)[row] &= conjunct_filter[row];
        }
    }
    return Status::OK();
}

Status OrcReader::_execute_delete_conjuncts(Block* file_block, size_t rows,
                                            IColumn::Filter* keep_filter) const {
    DORIS_CHECK(file_block != nullptr);
    DORIS_CHECK(keep_filter != nullptr);
    for (const auto& delete_conjunct : _request->delete_conjuncts) {
        DORIS_CHECK(delete_conjunct != nullptr);
        int result_column_id = -1;
        RETURN_IF_ERROR(delete_conjunct->root()->execute(delete_conjunct.get(), file_block,
                                                         &result_column_id));
        DORIS_CHECK(result_column_id >= 0 &&
                    result_column_id < static_cast<int>(file_block->columns()));
        const auto& delete_filter = assert_cast<const ColumnUInt8&>(
                                            *file_block->get_by_position(result_column_id).column)
                                            .get_data();
        DORIS_CHECK(delete_filter.size() == rows);
        for (size_t row = 0; row < rows; ++row) {
            (*keep_filter)[row] &= !delete_filter[row];
        }
        file_block->erase(result_column_id);
    }
    return Status::OK();
}

void OrcReader::_filter_requested_columns(Block* file_block, const IColumn::Filter& keep_filter,
                                          size_t selected_rows) const {
    DORIS_CHECK(file_block != nullptr);
    for (const auto& [_, block_position] : _request->local_positions) {
        const auto position = block_position.value();
        DORIS_CHECK(position < file_block->columns());
        file_block->replace_by_position(
                position,
                file_block->get_by_position(position).column->filter(keep_filter, selected_rows));
    }
}

Status OrcReader::close() {
    SCOPED_TIMER(_orc_profile.total_time);
    _collect_profile();
    // A later init() must take its default cap from that session, not the previous scan.
    _batch_size = 0;
    if (_state != nullptr) {
        _state = std::make_unique<OrcReaderScanState>();
    }
    // RowReader must release the callback before its retained predicate contexts are cleared.
    _string_dict_filter.reset();
    return format::FileReader::close();
}

} // namespace doris::format::orc
