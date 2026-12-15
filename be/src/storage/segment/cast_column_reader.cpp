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

#include "storage/segment/cast_column_reader.h"

#include <cmath>

#include "core/call_on_type_index.h"
#include "core/data_type/data_type_nullable.h"
#include "core/data_type/data_type_relation.h"
#include "core/data_type/primitive_type.h"
#include "exprs/function/cast/cast_to_basic_number_common.h"
#include "exprs/function/cast/cast_to_decimal.h"

namespace doris::segment_v2 {
namespace {

constexpr bool is_zone_map_numeric_type(PrimitiveType type) {
    return is_int(type) || is_float_or_double(type) || is_decimalv3(type);
}

constexpr bool is_same_zone_map_family(PrimitiveType storage_type, PrimitiveType target_type) {
    return (is_int(storage_type) && is_int(target_type)) ||
           (is_float_or_double(storage_type) && is_float_or_double(target_type)) ||
           (is_decimalv3(storage_type) && is_decimalv3(target_type));
}

template <PrimitiveType StorageType, PrimitiveType TargetType>
bool cast_zone_map_endpoint_value(
        const typename PrimitiveTypeTraits<StorageType>::CppType& storage_value,
        const DataTypePtr& storage_type, const DataTypePtr& target_type,
        typename PrimitiveTypeTraits<TargetType>::CppType* target_value) {
    static_assert(is_same_zone_map_family(StorageType, TargetType));
    CastParameters params;
    if constexpr (is_int(StorageType)) {
        return CastToInt::from_int(storage_value, *target_value, params);
    } else if constexpr (is_float_or_double(StorageType)) {
        return CastToFloat::from_float(storage_value, *target_value, params);
    } else {
        static_assert(is_decimalv3(StorageType) && is_decimalv3(TargetType));
        return CastToDecimal::from_decimal(
                storage_value, storage_type->get_precision(), storage_type->get_scale(),
                *target_value, target_type->get_precision(), target_type->get_scale(), params);
    }
}

template <PrimitiveType StorageType, PrimitiveType TargetType>
bool cast_zone_map_endpoint(const Field& storage_value, const DataTypePtr& storage_type,
                            const DataTypePtr& target_type, Field* target_value) {
    using TargetCppType = typename PrimitiveTypeTraits<TargetType>::CppType;
    TargetCppType converted_value {};
    if (!cast_zone_map_endpoint_value<StorageType, TargetType>(
                storage_value.get<StorageType>(), storage_type, target_type, &converted_value)) {
        return false;
    }
    *target_value = Field::create_field<TargetType>(std::move(converted_value));
    return true;
}

bool cast_zone_map_endpoint(const Field& storage_value, const DataTypePtr& storage_type,
                            const DataTypePtr& target_type, Field* target_value) {
    bool cast_succeeded = false;
    const bool storage_type_dispatched =
            dispatch_switch_number(storage_type->get_primitive_type(), [&](auto storage_tag) {
                constexpr PrimitiveType StorageType = decltype(storage_tag)::PType;
                if constexpr (is_zone_map_numeric_type(StorageType)) {
                    const bool target_type_dispatched = dispatch_switch_number(
                            target_type->get_primitive_type(), [&](auto target_tag) {
                                constexpr PrimitiveType TargetType = decltype(target_tag)::PType;
                                if constexpr (is_same_zone_map_family(StorageType, TargetType)) {
                                    cast_succeeded =
                                            cast_zone_map_endpoint<StorageType, TargetType>(
                                                    storage_value, storage_type, target_type,
                                                    target_value);
                                    return true;
                                }
                                return false;
                            });
                    DORIS_CHECK(target_type_dispatched);
                    return true;
                }
                return false;
            });
    DORIS_CHECK(storage_type_dispatched);
    return cast_succeeded;
}

bool is_finite_float_field(const Field& field, PrimitiveType type) {
    switch (type) {
    case TYPE_FLOAT:
        return std::isfinite(field.get<TYPE_FLOAT>());
    case TYPE_DOUBLE:
        return std::isfinite(field.get<TYPE_DOUBLE>());
    default:
        return true;
    }
}

void set_conservative_zone_map(ZoneMap* zone_map) {
    zone_map->pass_all = true;
    zone_map->has_null = true;
    zone_map->has_not_null = true;
    zone_map->has_positive_inf = false;
    zone_map->has_negative_inf = false;
    zone_map->has_nan = false;
    zone_map->min_value = Field();
    zone_map->max_value = Field();
}

} // namespace

CastColumnReader::CastColumnReader(std::shared_ptr<ColumnReader> inner, DataTypePtr storage_type,
                                   DataTypePtr target_type)
        : _inner(std::move(inner)),
          _storage_type(std::move(storage_type)),
          _target_type(std::move(target_type)) {
    DORIS_CHECK(_inner != nullptr);
    DORIS_CHECK(can_cast_zone_map(_storage_type, _target_type));
    _wrapper_only = remove_nullable(_storage_type)->equals(*remove_nullable(_target_type));
}

bool CastColumnReader::can_cast_zone_map(const DataTypePtr& storage_type,
                                         const DataTypePtr& target_type) {
    DORIS_CHECK(storage_type != nullptr);
    DORIS_CHECK(target_type != nullptr);
    // Only a scalar has an ordered [min, max] to convert. A complex type may still relate to its
    // requested type through widened elements, but that says nothing about an envelope.
    if (is_complex_type(remove_nullable(storage_type)->get_primitive_type()) ||
        is_complex_type(remove_nullable(target_type)->get_primitive_type())) {
        return false;
    }
    // The ZoneMap stores plain values, so its envelope survives exactly when the value domain
    // does not shrink: a wrapper-only difference keeps every endpoint, and a numeric widening is
    // order-preserving, never overflows, and never turns a value into NULL. Narrowing and
    // cross-family pairs give up ZoneMap pruning instead of modeling a lossy envelope; their
    // data path still casts row by row.
    return classify_type_relation(storage_type, target_type) <= TypeRelation::kValueWidened;
}

Status CastColumnReader::get_segment_zone_map(ZoneMap* zone_map) const {
    DORIS_CHECK(zone_map != nullptr);
    ZoneMap storage_zone_map;
    RETURN_IF_ERROR(_inner->get_segment_zone_map(&storage_zone_map));
    return _cast_zone_map(storage_zone_map, zone_map);
}

Status CastColumnReader::get_page_zone_map_count(const ColumnIteratorOptions& iter_opts,
                                                 size_t* count) {
    return _inner->get_page_zone_map_count(iter_opts, count);
}

Status CastColumnReader::get_page_zone_map(size_t page_index, RowRange* rows, ZoneMap* zone_map) {
    ZoneMap storage_zone_map;
    RETURN_IF_ERROR(_inner->get_page_zone_map(page_index, rows, &storage_zone_map));
    return _cast_zone_map(storage_zone_map, zone_map);
}

Status CastColumnReader::_cast_zone_map(const ZoneMap& storage_zone_map,
                                        ZoneMap* target_zone_map) const {
    DORIS_CHECK(target_zone_map != nullptr);
#ifdef BE_TEST
    ++_zone_map_cast_count;
#endif
    *target_zone_map = storage_zone_map;
    if (storage_zone_map.pass_all || storage_zone_map.has_nan ||
        storage_zone_map.has_positive_inf || storage_zone_map.has_negative_inf) {
        // Special values carry no ordered endpoints to convert.
        set_conservative_zone_map(target_zone_map);
        return Status::OK();
    }
    if (!storage_zone_map.has_not_null) {
        target_zone_map->min_value = Field();
        target_zone_map->max_value = Field();
        return Status::OK();
    }
    if (_wrapper_only) {
        // The values are identical; only the nullable wrapper differs.
        return Status::OK();
    }

    Field target_min;
    Field target_max;
    const bool min_cast_succeeded = cast_zone_map_endpoint(
            storage_zone_map.min_value, _storage_type, _target_type, &target_min);
    const bool max_cast_succeeded = cast_zone_map_endpoint(
            storage_zone_map.max_value, _storage_type, _target_type, &target_max);
    // A widening cast never overflows and a finite value stays finite; can_cast_zone_map()
    // admitted only widening pairs.
    DORIS_CHECK(min_cast_succeeded && max_cast_succeeded)
            << "widening zone-map cast failed from " << _storage_type->get_name() << " to "
            << _target_type->get_name();
    const PrimitiveType target_type = _target_type->get_primitive_type();
    DORIS_CHECK(is_finite_float_field(target_min, target_type));
    DORIS_CHECK(is_finite_float_field(target_max, target_type));
    DORIS_CHECK(target_min <= target_max);
    target_zone_map->min_value = std::move(target_min);
    target_zone_map->max_value = std::move(target_max);
    return Status::OK();
}

} // namespace doris::segment_v2
