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

#pragma once

#include "core/data_type/data_type.h"

namespace doris {

// How a requested (schema/slot) type relates to a stored type, graded by how much of the read
// path still works across the difference. Each caller compares against the level it needs and
// adds its own further conditions.
//
// Callers today: a data read needs kEqual to skip CastColumnIterator; value-encoding indexes
// and statistics (bloom filter, dictionary, inverted, ANN, VStatisticsIterator) need at most
// kNullableWidened, because a nullable wrapper changes only the null map and leaves the encoded
// values untouched; ZoneMap envelope conversion needs at most kValueWidened AND a scalar type.
enum class TypeRelation {
    kEqual = 0,
    // Only the outer nullable wrapper differs, and only in the widening direction (storage
    // non-null, requested nullable).
    kNullableWidened = 1,
    // Scalar values widen within one numeric family: integers to wider integers, float to
    // double, DecimalV3 with non-shrinking scale and integer-digit capacity. Such a cast is
    // order-preserving, never overflows and never turns a value into NULL, which is what makes
    // a converted ZoneMap envelope sound. Complex types never reach this level: they have no
    // envelope to convert, and no other channel distinguishes it from kIncompatible.
    kValueWidened = 2,
    // Any other difference. The data path still casts row by row; nothing else survives.
    kIncompatible = 3,
};

TypeRelation classify_type_relation(const DataTypePtr& storage_type,
                                    const DataTypePtr& requested_type);

} // namespace doris
