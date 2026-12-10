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

#include "storage/index/zone_map/zone_map_index.h"

#include <gen_cpp/segment_v2.pb.h>
#include <glog/logging.h>

#include <algorithm>
#include <bit>
#include <limits>
#include <string_view>
#include <type_traits>

#include "core/column/column.h"
#include "core/column/column_string.h"
#include "core/data_type/data_type.h"
#include "core/data_type/define_primitive_type.h"
#include "core/data_type/primitive_type.h"
#include "core/string_ref.h"
#include "core/value/decimalv2_value.h"
#include "core/value/vdatetime_value.h"
#include "storage/cache/page_cache.h"
#include "storage/index/indexed_column_reader.h"
#include "storage/index/indexed_column_writer.h"
#include "storage/olap_common.h"
#include "storage/segment/encoding_info.h"
#include "storage/segment/page_io.h"
#include "storage/storage_layout.h"
#include "storage/tablet/tablet_schema.h"
#include "storage/types.h"
#include "storage/utils.h"
#include "util/slice.h"
#include "util/unaligned.h"

namespace doris {
struct uint24_t;

namespace segment_v2 {
namespace {

// Only FLOAT and DOUBLE can come out reversed: any value of any other type moves both bounds.
bool is_reversed(const Field& min_value, const Field& max_value, FieldType field_type) {
    if (FieldType::OLAP_FIELD_TYPE_FLOAT == field_type) {
        return min_value.get<TYPE_FLOAT>() > max_value.get<TYPE_FLOAT>();
    }
    if (FieldType::OLAP_FIELD_TYPE_DOUBLE == field_type) {
        return min_value.get<TYPE_DOUBLE>() > max_value.get<TYPE_DOUBLE>();
    }
    return false;
}

Status finish_zone_map(ZoneMap& zone_map_info, std::string_view encoded_max, FieldType field_type) {
    // A max of all 0xff carries past its first byte and ends up all zero, which stands above
    // nothing. Give up the range instead of ruling out rows with it.
    if (!zone_map_info.pass_all && is_string_type(field_type) &&
        encoded_max.size() == MAX_ZONE_MAP_INDEX_SIZE &&
        encoded_max.find_first_not_of('\0') == std::string::npos) {
        zone_map_info.pass_all = true;
    }

    // NaN and infinity only set the flags below, never min/max, so a page holding nothing
    // else leaves both at the values add_values() starts from: min = DBL_MAX and
    // max = -DBL_MAX, neither of which is a value in the page.
    if (!zone_map_info.pass_all &&
        is_reversed(zone_map_info.min_value, zone_map_info.max_value, field_type)) {
        zone_map_info.pass_all = true;
    }

    if (zone_map_info.has_negative_inf) {
        if (FieldType::OLAP_FIELD_TYPE_FLOAT == field_type) {
            static auto constexpr float_neg_inf = -std::numeric_limits<float>::infinity();
            zone_map_info.min_value = Field::create_field<TYPE_FLOAT>(float_neg_inf);
        } else if (FieldType::OLAP_FIELD_TYPE_DOUBLE == field_type) {
            static auto constexpr double_neg_inf = -std::numeric_limits<double>::infinity();
            zone_map_info.min_value = Field::create_field<TYPE_DOUBLE>(double_neg_inf);
        } else {
            return Status::InternalError("invalid zone map with negative Infinity");
        }
    }

    if (zone_map_info.has_nan) {
        if (FieldType::OLAP_FIELD_TYPE_FLOAT == field_type) {
            static auto constexpr float_nan = std::numeric_limits<float>::quiet_NaN();
            zone_map_info.max_value = Field::create_field<TYPE_FLOAT>(float_nan);
        } else if (FieldType::OLAP_FIELD_TYPE_DOUBLE == field_type) {
            static auto constexpr double_nan = std::numeric_limits<double>::quiet_NaN();
            zone_map_info.max_value = Field::create_field<TYPE_DOUBLE>(double_nan);
        } else {
            return Status::InternalError("invalid zone map with NaN");
        }
    } else if (zone_map_info.has_positive_inf) {
        if (FieldType::OLAP_FIELD_TYPE_FLOAT == field_type) {
            static auto constexpr float_pos_inf = std::numeric_limits<float>::infinity();
            zone_map_info.max_value = Field::create_field<TYPE_FLOAT>(float_pos_inf);
        } else if (FieldType::OLAP_FIELD_TYPE_DOUBLE == field_type) {
            static auto constexpr double_pos_inf = std::numeric_limits<double>::infinity();
            zone_map_info.max_value = Field::create_field<TYPE_DOUBLE>(double_pos_inf);
        } else {
            return Status::InternalError("invalid zone map with positive Infinity");
        }
    }
    return Status::OK();
}

constexpr uint8_t FLAG_NULL = 1 << 0;
constexpr uint8_t FLAG_NOT_NULL = 1 << 1;
constexpr uint8_t FLAG_PASS_ALL = 1 << 2;
constexpr uint8_t FLAG_POS_INF = 1 << 3;
constexpr uint8_t FLAG_NEG_INF = 1 << 4;
constexpr uint8_t FLAG_NAN = 1 << 5;

// V4 uses the fixed-width little-endian scalar layouts of the data pages.
static_assert(std::endian::native == std::endian::little);

bool has_bounds(const ZoneMap& zone_map) {
    return zone_map.has_not_null && !zone_map.pass_all;
}

uint8_t encode_flags(const ZoneMap& zone_map) {
    return (zone_map.has_null ? FLAG_NULL : 0) | (zone_map.has_not_null ? FLAG_NOT_NULL : 0) |
           (zone_map.pass_all ? FLAG_PASS_ALL : 0) |
           (zone_map.has_positive_inf ? FLAG_POS_INF : 0) |
           (zone_map.has_negative_inf ? FLAG_NEG_INF : 0) | (zone_map.has_nan ? FLAG_NAN : 0);
}

template <PrimitiveType Type>
void append_zone_map_value(const Field& field, bool valid, std::string& out) {
    if constexpr (is_string_type(Type)) {
        if (valid) {
            out.append(field.get<Type>());
        }
    } else {
        using Layout = StorageLayout<primitive_type_to_storage_field_type(Type)>;
        if (valid) {
            const auto value = Layout::to_storage(field.get<Type>());
            out.append(reinterpret_cast<const char*>(&value), sizeof(value));
        } else {
            out.append(sizeof(typename Layout::StorageValue), '\0');
        }
    }
}

template <PrimitiveType Type>
Status decode_zone_map_bounds(std::string_view min, std::string_view max,
                              const PageZoneMapPB* pages, size_t page_id, ZoneMap& zone_map) {
    if constexpr (is_string_type(Type)) {
        if (pages != nullptr) {
            const auto& mins = pages->min_offsets();
            const auto& maxs = pages->max_offsets();
            const auto count = cast_set<int>(pages->flags().size() + 1);
            if (mins.size() != count || maxs.size() != count) {
                return Status::Corruption("Invalid binary zone map offset count");
            }
            const auto ordinal = cast_set<int>(page_id);
            const uint32_t min_start = mins[ordinal];
            const uint32_t min_end = mins[ordinal + 1];
            const uint32_t max_start = maxs[ordinal];
            const uint32_t max_end = maxs[ordinal + 1];
            if (min_start > min_end || min_end > min.size() || max_start > max_end ||
                max_end > max.size()) {
                return Status::Corruption("Invalid binary zone map offsets");
            }
            min = min.substr(min_start, min_end - min_start);
            max = max.substr(max_start, max_end - max_start);
        }
        auto make_field = [](std::string_view value) {
            if constexpr (Type == TYPE_CHAR) {
                value = value.substr(0, value.find('\0'));
            }
            return Field::create_field<Type>(std::string(value));
        };
        zone_map.min_value = make_field(min);
        zone_map.max_value = make_field(max);
    } else {
        using Layout = StorageLayout<primitive_type_to_storage_field_type(Type)>;
        using StorageValue = typename Layout::StorageValue;
        constexpr size_t width = sizeof(StorageValue);
        if (pages != nullptr) {
            if (min.size() != pages->flags().size() * width || min.size() != max.size()) {
                return Status::Corruption("Invalid binary zone map column width");
            }
            min = min.substr(page_id * width, width);
            max = max.substr(page_id * width, width);
        }
        if (min.size() != width || max.size() != width) {
            return Status::Corruption("Invalid binary zone map bound width");
        }
        zone_map.min_value = Field::create_field<Type>(
                Layout::to_primitive(unaligned_load<StorageValue>(min.data())));
        zone_map.max_value = Field::create_field<Type>(
                Layout::to_primitive(unaligned_load<StorageValue>(max.data())));
    }
    return finish_zone_map(zone_map, max, primitive_type_to_storage_field_type(Type));
}

#define APPLY_FOR_PRIMITITYPE(M) \
    M(TYPE_TINYINT)              \
    M(TYPE_SMALLINT)             \
    M(TYPE_INT)                  \
    M(TYPE_BIGINT)               \
    M(TYPE_LARGEINT)             \
    M(TYPE_FLOAT)                \
    M(TYPE_DOUBLE)               \
    M(TYPE_CHAR)                 \
    M(TYPE_DATE)                 \
    M(TYPE_DATETIME)             \
    M(TYPE_DATEV2)               \
    M(TYPE_DATETIMEV2)           \
    M(TYPE_TIMESTAMP_NS)         \
    M(TYPE_TIMESTAMPTZ)          \
    M(TYPE_IPV4)                 \
    M(TYPE_IPV6)                 \
    M(TYPE_UUID)                 \
    M(TYPE_VARCHAR)              \
    M(TYPE_STRING)               \
    M(TYPE_DECIMAL32)            \
    M(TYPE_DECIMAL64)            \
    M(TYPE_DECIMAL128I)          \
    M(TYPE_DECIMAL256)

Status decode_zone_map(uint32_t flags, const DataTypePtr& data_type, std::string_view min,
                       std::string_view max, const PageZoneMapPB* pages, size_t page_id,
                       ZoneMap& zone_map) {
    zone_map.has_null = (flags & FLAG_NULL) != 0;
    zone_map.has_not_null = (flags & FLAG_NOT_NULL) != 0;
    zone_map.pass_all = (flags & FLAG_PASS_ALL) != 0;
    zone_map.has_positive_inf = (flags & FLAG_POS_INF) != 0;
    zone_map.has_negative_inf = (flags & FLAG_NEG_INF) != 0;
    zone_map.has_nan = (flags & FLAG_NAN) != 0;
    if (!zone_map.has_not_null) {
        return Status::OK();
    }
    if (zone_map.pass_all) {
        return finish_zone_map(zone_map, {}, data_type->get_storage_field_type());
    }
    switch (data_type->get_primitive_type()) {
#define M(TYPE) \
    case TYPE:  \
        return decode_zone_map_bounds<TYPE>(min, max, pages, page_id, zone_map);
        APPLY_FOR_PRIMITITYPE(M)
        M(TYPE_DECIMALV2)
        M(TYPE_BOOLEAN)
#undef M
    default:
        return Status::Corruption("Invalid type for binary zone map");
    }
}

} // namespace

Status ZoneMap::from_proto(const ZoneMapPB& zone_map, const DataTypePtr& data_type,
                           ZoneMap& zone_map_info) {
    zone_map_info.has_null = zone_map.has_null();
    zone_map_info.has_not_null = zone_map.has_not_null();
    zone_map_info.pass_all = zone_map.pass_all();
    zone_map_info.has_negative_inf = zone_map.has_negative_inf();
    zone_map_info.has_positive_inf = zone_map.has_positive_inf();
    zone_map_info.has_nan = zone_map.has_nan();

    // A bound that fails to parse makes the zone map invalid: mark it pass_all so it prunes
    // nothing, instead of failing the scan that loads it.
    auto parse_bound = [&](const std::string& bound, Field& value) {
        if (!data_type->get_serde()->from_zonemap_string(bound, value).ok()) {
            zone_map_info.pass_all = true;
        }
    };

    auto field_type = data_type->get_storage_field_type();

    // has_nan arrived with NaN-aware float/double zone maps, so its absence means the writer could
    // not report NaN and the bounds came from a comparison that never selects one: a hidden NaN
    // cannot be ruled out. Doris orders NaN above every other value, so `x > c` can be true for a
    // row that these bounds say cannot exist. Treat such a zone map as covering everything instead
    // of as NaN-free. A zone with no non-null value never received one, so it has no NaN to hide;
    // leaving it usable keeps the three ColumnPredicate checks that start from has_not_null: the
    // null predicates, each comparison predicate's early return, and the in-list one's.
    if ((field_type == FieldType::OLAP_FIELD_TYPE_FLOAT ||
         field_type == FieldType::OLAP_FIELD_TYPE_DOUBLE) &&
        zone_map.has_not_null() && !zone_map.has_has_nan()) {
        zone_map_info.pass_all = true;
    }

    // min value and max value are valid if has_not_null is true
    if (zone_map.has_not_null()) {
        if (!zone_map_info.pass_all) {
            parse_bound(zone_map.min(), zone_map_info.min_value);
            parse_bound(zone_map.max(), zone_map_info.max_value);
        }

        return finish_zone_map(zone_map_info, zone_map.max(), field_type);
    }
    return Status::OK();
}

Status ZoneMap::from_proto(const SegmentZoneMapPB& zone_map, const DataTypePtr& data_type,
                           ZoneMap& zone_map_info) {
    return decode_zone_map(zone_map.flags(), data_type, zone_map.min_value(), zone_map.max_value(),
                           nullptr, 0, zone_map_info);
}

size_t ZoneMap::string_bytes() const {
    auto bytes = [](const Field& field) -> size_t {
        return is_string_type(field.get_type()) ? field.as_string_view().size() : 0;
    };
    return bytes(min_value) + bytes(max_value);
}

template <PrimitiveType Type>
TypedZoneMapIndexWriter<Type>::TypedZoneMapIndexWriter(DataTypePtr&& data_type,
                                                       ZoneMapFormat format)
        : _data_type(std::move(data_type)), _format(format) {
    if constexpr (is_string_type(Type)) {
        if (_format == ZoneMapFormat::V4) {
            _page_zone_maps.add_min_offsets(0);
            _page_zone_maps.add_max_offsets(0);
        }
    }
    _page_zone_map.min_value =
            doris::Field::create_field<Type>(typename PrimitiveTypeTraits<Type>::CppType());
    _page_zone_map.max_value =
            doris::Field::create_field<Type>(typename PrimitiveTypeTraits<Type>::CppType());
    _segment_zone_map.min_value =
            doris::Field::create_field<Type>(typename PrimitiveTypeTraits<Type>::CppType());
    _segment_zone_map.max_value =
            doris::Field::create_field<Type>(typename PrimitiveTypeTraits<Type>::CppType());
    _reset_zone_map(&_page_zone_map);
    _reset_zone_map(&_segment_zone_map);
}

template <PrimitiveType Type>
void TypedZoneMapIndexWriter<Type>::_update_page_zonemap(const ValType& min_value,
                                                         const ValType& max_value) {
    // Hot path: compare/store using raw CppType to avoid Field temporaries.
    // For string types, truncate to MAX_ZONE_MAP_INDEX_SIZE (matching the old
    // Field-based path) and copy bytes into _page_{min,max}_storage so the
    // StringRef stays valid across add_values() calls.
    if constexpr (is_string_type(Type)) {
        auto truncate_into = [](const StringRef& src, std::string& dst) {
            auto sz = std::min<size_t>(src.size, MAX_ZONE_MAP_INDEX_SIZE);
            dst.assign(src.data, sz);
            return StringRef(dst.data(), dst.size());
        };
        StringRef min_t(min_value.data, std::min<size_t>(min_value.size, MAX_ZONE_MAP_INDEX_SIZE));
        StringRef max_t(max_value.data, std::min<size_t>(max_value.size, MAX_ZONE_MAP_INDEX_SIZE));
        if (!_page_zone_map.has_not_null || min_t < _page_min) {
            _page_min = truncate_into(min_value, _page_min_storage);
        }
        if (!_page_zone_map.has_not_null || _page_max < max_t) {
            _page_max = truncate_into(max_value, _page_max_storage);
        }
    } else {
        if (!_page_zone_map.has_not_null || min_value < _page_min) {
            _page_min = min_value;
        }
        if (!_page_zone_map.has_not_null || max_value > _page_max) {
            _page_max = max_value;
        }
    }
    _page_zone_map.has_not_null = true;
}

template <PrimitiveType Type>
void TypedZoneMapIndexWriter<Type>::_materialize_page_minmax() {
    if (!_page_zone_map.has_not_null) {
        return;
    }
    if constexpr (is_string_type(Type)) {
        _page_zone_map.min_value =
                Field::create_field<Type>(String(_page_min.data, _page_min.size));
        _page_zone_map.max_value =
                Field::create_field<Type>(String(_page_max.data, _page_max.size));
    } else {
        using Layout = StorageLayout<primitive_type_to_storage_field_type(Type)>;
        _page_zone_map.min_value = Field::create_field<Type>(Layout::to_primitive(_page_min));
        _page_zone_map.max_value = Field::create_field<Type>(Layout::to_primitive(_page_max));
    }
}

template <PrimitiveType Type>
void TypedZoneMapIndexWriter<Type>::add_values(const uint8_t* values, size_t count) {
    if (count == 0) {
        return;
    }
    const auto* vals = reinterpret_cast<const ValType*>(values);
    if constexpr (Type == TYPE_FLOAT || Type == TYPE_DOUBLE) {
        ValType min = std::numeric_limits<ValType>::max();
        ValType max = std::numeric_limits<ValType>::lowest();
        for (size_t i = 0; i < count; ++i) {
            if (std::isnan(vals[i])) {
                _page_zone_map.has_nan = true;
            } else if (vals[i] == std::numeric_limits<ValType>::infinity()) {
                _page_zone_map.has_positive_inf = true;
            } else if (vals[i] == -std::numeric_limits<ValType>::infinity()) {
                _page_zone_map.has_negative_inf = true;
            } else {
                if (vals[i] < min) {
                    min = vals[i];
                }
                if (vals[i] > max) {
                    max = vals[i];
                }
            }
        }
        _update_page_zonemap(min, max);
    } else {
        auto [min, max] = std::minmax_element(vals, vals + count);
        _update_page_zonemap(unaligned_load<ValType>(min), unaligned_load<ValType>(max));
    }
}

template <PrimitiveType Type>
void TypedZoneMapIndexWriter<Type>::modify_index_before_flush(
        struct doris::segment_v2::ZoneMap& zone_map) {
    // Only varchar/string filed need modify zone map index when zone map max_value
    // For varchar/string type, the zone map buffer is truncated at MAX_ZONE_MAP_INDEX_SIZE (512 bytes).
    // When a string value is longer than 512 bytes, only the first 512 bytes are stored.
    //
    // Truncating the max value creates a correctness problem: the truncated max is now smaller than the actual max.
    // This means the zone map could incorrectly skip pages that actually contain matching rows.
    //
    // So here we add one for the last byte if the max value is truncated, which makes the truncated max value
    // slightly larger than any real string that shares the same 512-byte prefix, ensuring no false negatives —
    // the zone map will never incorrectly skip a page that contains matching data.
    //
    // A string column holds arbitrary bytes, so the last byte can be 0xff. Adding one to it wraps
    // to 0x00 and leaves a max below the data, so carry into the byte before it.
    if constexpr (Type == TYPE_CHAR || Type == TYPE_VARCHAR || Type == TYPE_STRING) {
        auto& str = zone_map.max_value.get<Type>();
        if (str.size() == MAX_ZONE_MAP_INDEX_SIZE) {
            for (size_t i = str.size(); i > 0; --i) {
                auto byte = static_cast<uint8_t>(str[i - 1]) + 1;
                str[i - 1] = static_cast<char>(byte);
                if (static_cast<uint8_t>(byte) != 0) {
                    break;
                }
            }
        }
    }
}

template <PrimitiveType Type>
void TypedZoneMapIndexWriter<Type>::invalid_page_zone_map() {
    _page_zone_map.pass_all = true;
}

template <PrimitiveType Type>
Status TypedZoneMapIndexWriter<Type>::flush() {
    // Materialize the running CppType min/max into the Field-typed page zone map
    // before merging into the segment zone map / serializing to proto.
    _materialize_page_minmax();

    // Update segment zone map.
    if (_page_zone_map.has_not_null) {
        if (!_segment_zone_map.has_not_null ||
            _segment_zone_map.min_value.get<Type>() > _page_zone_map.min_value.get<Type>()) {
            _segment_zone_map.min_value = _page_zone_map.min_value;
        }
        if (!_segment_zone_map.has_not_null ||
            _segment_zone_map.max_value.get<Type>() < _page_zone_map.max_value.get<Type>()) {
            _segment_zone_map.max_value = _page_zone_map.max_value;
        }
    }
    if (_page_zone_map.has_null) {
        _segment_zone_map.has_null = true;
    }
    if (_page_zone_map.has_not_null) {
        _segment_zone_map.has_not_null = true;
    }
    if (_page_zone_map.has_positive_inf) {
        _segment_zone_map.has_positive_inf = true;
    }
    if (_page_zone_map.has_negative_inf) {
        _segment_zone_map.has_negative_inf = true;
    }
    if (_page_zone_map.has_nan) {
        _segment_zone_map.has_nan = true;
    }

    modify_index_before_flush(_page_zone_map);
    if (_format == ZoneMapFormat::V4) {
        const auto valid = has_bounds(_page_zone_map);
        append_zone_map_value<Type>(_page_zone_map.min_value, valid,
                                    *_page_zone_maps.mutable_min_values());
        append_zone_map_value<Type>(_page_zone_map.max_value, valid,
                                    *_page_zone_maps.mutable_max_values());
        _page_zone_maps.mutable_flags()->push_back(static_cast<char>(encode_flags(_page_zone_map)));
        if constexpr (is_string_type(Type)) {
            _page_zone_maps.add_min_offsets(
                    cast_set<uint32_t>(_page_zone_maps.min_values().size()));
            _page_zone_maps.add_max_offsets(
                    cast_set<uint32_t>(_page_zone_maps.max_values().size()));
        }
        _estimated_size =
                _page_zone_maps.min_values().size() + _page_zone_maps.max_values().size() +
                _page_zone_maps.flags().size() +
                (_page_zone_maps.min_offsets_size() + _page_zone_maps.max_offsets_size()) *
                        sizeof(uint32_t);
        _reset_zone_map(&_page_zone_map);
        return Status::OK();
    }

    ZoneMapPB zone_map_pb;
    _page_zone_map.to_proto(&zone_map_pb, _data_type);
    _reset_zone_map(&_page_zone_map);

    std::string serialized_zone_map;
    bool ret = zone_map_pb.SerializeToString(&serialized_zone_map);
    if (!ret) {
        return Status::InternalError("serialize zone map failed");
    }
    _estimated_size += serialized_zone_map.size() + sizeof(uint32_t);
    _legacy_values.push_back(std::move(serialized_zone_map));
    return Status::OK();
}

template <PrimitiveType Type>
Status TypedZoneMapIndexWriter<Type>::finish_legacy(io::FileWriter* file_writer,
                                                    ColumnIndexMetaPB* index_meta) {
    index_meta->set_type(ZONE_MAP_INDEX);
    ZoneMapIndexPB* meta = index_meta->mutable_zone_map_index();
    // store segment zone map
    modify_index_before_flush(_segment_zone_map);
    _segment_zone_map.to_proto(meta->mutable_segment_zone_map(), _data_type);

    // write out zone map for each data pages
    constexpr FieldType type = FieldType::OLAP_FIELD_TYPE_BITMAP;
    IndexedColumnWriterOptions options;
    options.write_ordinal_index = true;
    options.write_value_index = false;
    // Zone map page always uses PLAIN_ENCODING. Do not change.
    options.encoding = PLAIN_ENCODING;
    options.compression = NO_COMPRESSION; // currently not compressed

    IndexedColumnWriter writer(options, type, file_writer);
    RETURN_IF_ERROR(writer.init());

    for (auto& value : _legacy_values) {
        Slice value_slice(value);
        RETURN_IF_ERROR(writer.add(reinterpret_cast<const uint8_t*>(&value_slice)));
    }
    return writer.finish(meta->mutable_page_zone_maps());
}

template <PrimitiveType Type>
Status TypedZoneMapIndexWriter<Type>::finish(io::FileWriter* file_writer, ColumnMetaPB* meta) {
    if (_format == ZoneMapFormat::LEGACY) {
        return finish_legacy(file_writer, meta->add_indexes());
    }
    modify_index_before_flush(_segment_zone_map);
    auto* segment = meta->mutable_segment_zone_map();
    segment->set_flags(encode_flags(_segment_zone_map));
    if (has_bounds(_segment_zone_map)) {
        append_zone_map_value<Type>(_segment_zone_map.min_value, true,
                                    *segment->mutable_min_value());
        append_zone_map_value<Type>(_segment_zone_map.max_value, true,
                                    *segment->mutable_max_value());
    }

    if (_page_zone_maps.flags().empty()) {
        return Status::OK();
    }
    std::string body;
    if (!_page_zone_maps.SerializeToString(&body)) {
        return Status::InternalError("Failed to serialize binary page zone maps");
    }
    PageFooterPB footer;
    footer.set_type(ZONE_MAP_PAGE);
    footer.set_uncompressed_size(cast_set<uint32_t>(body.size()));
    PagePointer page;
    RETURN_IF_ERROR(PageIO::write_page(file_writer, {Slice(body)}, footer, &page));
    page.to_proto(meta->mutable_page_zone_map());
    return Status::OK();
}

Status ZoneMapIndexReader::_load(bool use_page_cache, bool kept_in_memory,
                                 OlapReaderStatistics* stats, const io::IOContext* io_ctx) {
    OlapReaderStatistics local_stats;
    auto context = io_ctx != nullptr ? *io_ctx : io::IOContext {};
    context.is_index_data = true;
    auto* stats_ptr = stats != nullptr ? stats : &local_stats;
    context.file_cache_stats = &stats_ptr->file_cache_stats;
    PageReadOptions opts(context);
    opts.type = INDEX_PAGE; // Zone maps share the index page cache.
    opts.file_reader = _file_reader.get();
    opts.use_page_cache = use_page_cache;
    opts.kept_in_memory = kept_in_memory;
    opts.pre_decode = false;
    opts.page_pointer = PagePointer(*_page_zone_map_pointer);
    opts.stats = stats_ptr;
    PageHandle handle;
    Slice body;
    PageFooterPB footer;
    RETURN_IF_ERROR(PageIO::read_and_decompress_page(opts, &handle, &body, &footer));
    PageZoneMapPB pages;
    if (footer.type() != ZONE_MAP_PAGE ||
        !pages.ParseFromArray(body.data, cast_set<int>(body.size))) {
        return Status::Corruption("Failed to parse binary page zone maps");
    }

    std::vector<ZoneMap> zone_maps(pages.flags().size());
    for (size_t i = 0; i < zone_maps.size(); ++i) {
        RETURN_IF_ERROR(decode_zone_map(static_cast<uint8_t>(pages.flags()[i]), _data_type,
                                        pages.min_values(), pages.max_values(), &pages, i,
                                        zone_maps[i]));
    }
    _page_zone_maps = std::move(zone_maps);
    return Status::OK();
}

Status ZoneMapIndexReader::load(bool use_page_cache, bool kept_in_memory,
                                OlapReaderStatistics* index_load_stats,
                                const io::IOContext* io_ctx) {
    // TODO yyq: implement a new once flag to avoid status construct.
    return _load_once.call([this, use_page_cache, kept_in_memory, index_load_stats, io_ctx] {
        if (_page_zone_map_pointer) {
            RETURN_IF_ERROR(_load(use_page_cache, kept_in_memory, index_load_stats, io_ctx));
        } else {
            RETURN_IF_ERROR(_load_legacy(use_page_cache, kept_in_memory,
                                         std::move(_legacy_page_zone_maps_meta), index_load_stats,
                                         io_ctx));
        }
        size_t size = _page_zone_maps.capacity() * sizeof(ZoneMap);
        if (is_string_type(_data_type->get_primitive_type())) {
            for (const auto& zone_map : _page_zone_maps) {
                size += zone_map.string_bytes();
            }
        }
        _page_zone_maps_size = cast_set<int64_t>(size);
        update_metadata_size();
        return Status::OK();
    });
}

Status ZoneMapIndexReader::_load_legacy(bool use_page_cache, bool kept_in_memory,
                                        std::unique_ptr<IndexedColumnMetaPB> page_zone_maps_meta,
                                        OlapReaderStatistics* index_load_stats,
                                        const io::IOContext* io_ctx) {
    IndexedColumnReader reader(_file_reader, *page_zone_maps_meta);
    RETURN_IF_ERROR(reader.load(use_page_cache, kept_in_memory, index_load_stats, io_ctx));
    IndexedColumnIterator iter(&reader, index_load_stats, io_ctx);

    std::vector<ZoneMap> zone_maps(reader.num_values());
    ZoneMapPB pb;

    // read and cache all page zone maps
    for (size_t i = 0; i < zone_maps.size(); ++i) {
        size_t num_to_read = 1;
        // The type of reader is FieldType::OLAP_FIELD_TYPE_BITMAP.
        // ColumnBitmap will be created when using FieldType::OLAP_FIELD_TYPE_BITMAP.
        // But what we need actually is ColumnString.
        MutableColumnPtr column = ColumnString::create();

        RETURN_IF_ERROR(iter.seek_to_ordinal(i));
        size_t num_read = num_to_read;
        RETURN_IF_ERROR(iter.next_batch(&num_read, column));
        DCHECK(num_to_read == num_read);

        if (!pb.ParseFromArray(column->get_data_at(0).data,
                               cast_set<int>(column->get_data_at(0).size))) {
            return Status::Corruption("Failed to parse zone map");
        }
        RETURN_IF_ERROR(ZoneMap::from_proto(pb, _data_type, zone_maps[i]));
    }
    _page_zone_maps = std::move(zone_maps);
    return Status::OK();
}

int64_t ZoneMapIndexReader::get_metadata_size() const {
    return sizeof(ZoneMapIndexReader) + _page_zone_maps_size;
}

ZoneMapIndexReader::~ZoneMapIndexReader() = default;
Status ZoneMapIndexWriter::create(DataTypePtr data_type, const TabletColumn* column,
                                  std::unique_ptr<ZoneMapIndexWriter>& res, ZoneMapFormat format) {
    switch (column->type()) {
#define M(NAME)                                                                              \
    case FieldType::OLAP_FIELD_##NAME: {                                                     \
        res = std::make_unique<TypedZoneMapIndexWriter<NAME>>(std::move(data_type), format); \
        return Status::OK();                                                                 \
    }
        APPLY_FOR_PRIMITITYPE(M)
#undef M
    case FieldType::OLAP_FIELD_TYPE_DECIMAL: {
        res = std::make_unique<TypedZoneMapIndexWriter<TYPE_DECIMALV2>>(std::move(data_type),
                                                                        format);
        return Status::OK();
    }
    case FieldType::OLAP_FIELD_TYPE_BOOL: {
        res = std::make_unique<TypedZoneMapIndexWriter<TYPE_BOOLEAN>>(std::move(data_type), format);
        return Status::OK();
    }
    default:
        return Status::InvalidArgument("Invalid type!");
    }
}
} // namespace segment_v2
} // namespace doris
