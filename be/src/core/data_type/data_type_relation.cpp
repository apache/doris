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

#include "core/data_type/data_type_relation.h"

#include "core/data_type/data_type_nullable.h"
#include "core/data_type/primitive_type.h"

namespace doris {

namespace {

bool is_scalar_numeric_widening(const DataTypePtr& storage_type,
                                const DataTypePtr& requested_type) {
    const PrimitiveType storage_primitive = storage_type->get_primitive_type();
    const PrimitiveType requested_primitive = requested_type->get_primitive_type();
    if (is_int(storage_primitive) && is_int(requested_primitive)) {
        // The integral enumerators are ordered by width (TINYINT..LARGEINT), the same
        // assumption is_same_or_wider_decimalv3 makes.
        return storage_primitive <= requested_primitive;
    }
    if (is_float_or_double(storage_primitive) && is_float_or_double(requested_primitive)) {
        // Every float value is exactly representable as a double.
        return storage_primitive == requested_primitive || requested_primitive == TYPE_DOUBLE;
    }
    if (is_decimalv3(storage_primitive) && is_decimalv3(requested_primitive)) {
        // Widening must not shrink either side of the decimal point: the scale may only grow
        // and the integer-digit capacity (precision - scale) may only grow.
        const auto storage_scale = storage_type->get_scale();
        const auto requested_scale = requested_type->get_scale();
        const auto storage_integer_digits = storage_type->get_precision() - storage_scale;
        const auto requested_integer_digits = requested_type->get_precision() - requested_scale;
        return storage_scale <= requested_scale &&
               storage_integer_digits <= requested_integer_digits;
    }
    return false;
}

} // namespace

TypeRelation classify_type_relation(const DataTypePtr& storage_type,
                                    const DataTypePtr& requested_type) {
    if (storage_type->equals(*requested_type)) {
        return TypeRelation::kEqual;
    }
    // A stored NULL has no representation in a non-nullable destination, so nullability may only
    // be added, never removed.
    if (storage_type->is_nullable() && !requested_type->is_nullable()) {
        return TypeRelation::kIncompatible;
    }
    const DataTypePtr storage_inner = remove_nullable(storage_type);
    const DataTypePtr requested_inner = remove_nullable(requested_type);
    // The whole types are known to differ, so equal inner types leave only the outer wrapper.
    if (storage_inner->equals(*requested_inner)) {
        return TypeRelation::kNullableWidened;
    }
    if (is_scalar_numeric_widening(storage_inner, requested_inner)) {
        return TypeRelation::kValueWidened;
    }
    return TypeRelation::kIncompatible;
}

} // namespace doris
