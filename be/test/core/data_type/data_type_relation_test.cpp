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

#include <gtest/gtest.h>

#include <memory>

#include "core/data_type/data_type_array.h"
#include "core/data_type/data_type_decimal.h"
#include "core/data_type/data_type_nullable.h"
#include "core/data_type/data_type_number.h"
#include "core/data_type/data_type_string.h"

namespace doris {
namespace {

DataTypePtr nullable_array_of(const DataTypePtr& element_type) {
    return make_nullable(std::make_shared<DataTypeArray>(make_nullable(element_type)));
}

TEST(DataTypeRelationTest, EqualTypes) {
    EXPECT_EQ(classify_type_relation(std::make_shared<DataTypeInt32>(),
                                     std::make_shared<DataTypeInt32>()),
              TypeRelation::kEqual);
    EXPECT_EQ(classify_type_relation(make_nullable(std::make_shared<DataTypeInt32>()),
                                     make_nullable(std::make_shared<DataTypeInt32>())),
              TypeRelation::kEqual);
    // CHAR/VARCHAR/STRING are one DataType class backed by one ColumnString. Reading a stored
    // VARCHAR as STRING must stay a plain read, so keep them equal and out of the cast path.
    // (A stored CHAR is padded, which FieldType still separates -- see the column type check in
    // Segment::new_column_iterator.)
    EXPECT_EQ(classify_type_relation(
                      std::make_shared<DataTypeString>(-1, PrimitiveType::TYPE_VARCHAR),
                      std::make_shared<DataTypeString>()),
              TypeRelation::kEqual);
    EXPECT_EQ(classify_type_relation(std::make_shared<DataTypeString>(10, PrimitiveType::TYPE_CHAR),
                                     std::make_shared<DataTypeString>()),
              TypeRelation::kEqual);
    EXPECT_EQ(classify_type_relation(nullable_array_of(std::make_shared<DataTypeInt32>()),
                                     nullable_array_of(std::make_shared<DataTypeInt32>())),
              TypeRelation::kEqual);
}

TEST(DataTypeRelationTest, NullableWidened) {
    EXPECT_EQ(classify_type_relation(std::make_shared<DataTypeInt32>(),
                                     make_nullable(std::make_shared<DataTypeInt32>())),
              TypeRelation::kNullableWidened);
    EXPECT_EQ(classify_type_relation(std::make_shared<DataTypeString>(),
                                     make_nullable(std::make_shared<DataTypeString>())),
              TypeRelation::kNullableWidened);
    // The wrapper may widen at any nesting level.
    EXPECT_EQ(classify_type_relation(
                      std::make_shared<DataTypeArray>(std::make_shared<DataTypeInt32>()),
                      nullable_array_of(std::make_shared<DataTypeInt32>())),
              TypeRelation::kNullableWidened);
}

TEST(DataTypeRelationTest, ValueWidened) {
    EXPECT_EQ(classify_type_relation(std::make_shared<DataTypeInt16>(),
                                     std::make_shared<DataTypeInt32>()),
              TypeRelation::kValueWidened);
    // A simultaneous wrapper widening keeps the weaker value-widened classification.
    EXPECT_EQ(classify_type_relation(std::make_shared<DataTypeInt32>(),
                                     make_nullable(std::make_shared<DataTypeInt64>())),
              TypeRelation::kValueWidened);
    EXPECT_EQ(classify_type_relation(std::make_shared<DataTypeFloat32>(),
                                     std::make_shared<DataTypeFloat64>()),
              TypeRelation::kValueWidened);
    EXPECT_EQ(classify_type_relation(std::make_shared<DataTypeDecimal32>(5, 1),
                                     std::make_shared<DataTypeDecimal64>(10, 2)),
              TypeRelation::kValueWidened);
}

TEST(DataTypeRelationTest, Incompatible) {
    // Narrowing in any dimension.
    EXPECT_EQ(classify_type_relation(std::make_shared<DataTypeInt64>(),
                                     std::make_shared<DataTypeInt32>()),
              TypeRelation::kIncompatible);
    EXPECT_EQ(classify_type_relation(make_nullable(std::make_shared<DataTypeInt32>()),
                                     std::make_shared<DataTypeInt32>()),
              TypeRelation::kIncompatible);
    EXPECT_EQ(classify_type_relation(std::make_shared<DataTypeFloat64>(),
                                     std::make_shared<DataTypeFloat32>()),
              TypeRelation::kIncompatible);
    // A decimal scale shrink refuses even when the physical width grows.
    EXPECT_EQ(classify_type_relation(std::make_shared<DataTypeDecimal64>(18, 4),
                                     std::make_shared<DataTypeDecimal128>(20, 3)),
              TypeRelation::kIncompatible);
    // Cross-family.
    EXPECT_EQ(classify_type_relation(std::make_shared<DataTypeInt32>(),
                                     std::make_shared<DataTypeFloat64>()),
              TypeRelation::kIncompatible);
    EXPECT_EQ(classify_type_relation(std::make_shared<DataTypeString>(),
                                     std::make_shared<DataTypeInt32>()),
              TypeRelation::kIncompatible);
    // Only scalars can be value-widened. A complex type has no envelope to convert, and no
    // other channel treats widened elements differently from an unrelated type.
    EXPECT_EQ(classify_type_relation(nullable_array_of(std::make_shared<DataTypeInt16>()),
                                     nullable_array_of(std::make_shared<DataTypeInt32>())),
              TypeRelation::kIncompatible);
    // Array versus scalar.
    EXPECT_EQ(classify_type_relation(nullable_array_of(std::make_shared<DataTypeInt32>()),
                                     make_nullable(std::make_shared<DataTypeInt32>())),
              TypeRelation::kIncompatible);
}

} // namespace
} // namespace doris
