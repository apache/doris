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

#include "format_v2/table/iceberg_initial_default.h"

#include <gtest/gtest.h>

#include <memory>

#include "core/data_type/data_type_struct.h"
#include "core/data_type/data_type_timestamp_ns.h"
#include "core/field.h"
#include "exprs/vexpr_context.h"
#include "exprs/vliteral.h"
#include "format_v2/column_data.h"

namespace doris::format::iceberg {

TEST(IcebergInitialDefaultTest, ProjectionAndDeleteKeyKeepCivilNanoseconds) {
    ColumnDefinition child;
    child.name = "ts";
    child.identifier = Field::create_field<TYPE_INT>(2);
    child.type = std::make_shared<DataTypeTimeStampNs>();
    ColumnDefinition parent;
    parent.name = "payload";
    parent.type = std::make_shared<DataTypeStruct>(DataTypes {child.type}, Strings {child.name});
    parent.children = {child};
    parent.initial_default_value = R"({"2":"2024-02-29T12:34:56.123456789Z"})";

    const auto status = prepare_iceberg_initial_default_exprs(&parent);
    ASSERT_TRUE(status.ok()) << status;
    ASSERT_NE(parent.default_expr, nullptr);
    const auto* projected = dynamic_cast<const VLiteral*>(parent.default_expr->root().get());
    ASSERT_NE(projected, nullptr);
    Field value;
    projected->get_column_ptr()->get(0, value);
    const auto& fields = value.get<TYPE_STRUCT>();
    ASSERT_EQ(fields.size(), 1);
    EXPECT_EQ(fields.front().get<TYPE_TIMESTAMP_NS>().to_string(), "2024-02-29 12:34:56.123456789");

    VExprSPtr key;
    const auto key_status = build_iceberg_missing_key_default({parent, child}, true, &key);
    ASSERT_TRUE(key_status.ok()) << key_status;
    const auto* literal = dynamic_cast<const VLiteral*>(key.get());
    ASSERT_NE(literal, nullptr);
    Field leaf;
    literal->get_column_ptr()->get(0, leaf);
    EXPECT_EQ(leaf.get<TYPE_TIMESTAMP_NS>().to_string(), "2024-02-29 12:34:56.123456789");
}

} // namespace doris::format::iceberg
