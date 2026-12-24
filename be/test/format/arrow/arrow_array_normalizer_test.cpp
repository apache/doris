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

#include "format/arrow/arrow_array_normalizer.h"

#include <arrow/array.h>
#include <arrow/builder.h>
#include <arrow/extension/uuid.h>
#include <arrow/extension_type.h>
#include <arrow/memory_pool.h>
#include <arrow/type.h>
#include <arrow/util/key_value_metadata.h>
#include <gtest/gtest.h>

#include <algorithm>
#include <cstring>
#include <limits>
#include <memory>
#include <string>
#include <vector>

namespace doris {

namespace {
template <typename Builder>
void make_uuid_list_view_ranges(std::shared_ptr<arrow::Array>* offsets,
                                std::shared_ptr<arrow::Array>* sizes) {
    Builder offsets_builder;
    Builder sizes_builder;
    ASSERT_TRUE(offsets_builder.Append(0).ok());
    ASSERT_TRUE(offsets_builder.Append(2).ok());
    ASSERT_TRUE(offsets_builder.AppendNull().ok());
    ASSERT_TRUE(offsets_builder.AppendValues({0, 1}).ok());
    ASSERT_TRUE(sizes_builder.AppendValues({1, 1, 0, 2, 2}).ok());
    ASSERT_TRUE(offsets_builder.Finish(offsets).ok());
    ASSERT_TRUE(sizes_builder.Finish(sizes).ok());
}

void make_uuid_list_view_values(bool registered, int nested, std::shared_ptr<arrow::Array>* values,
                                std::shared_ptr<arrow::Field>* field) {
    arrow::FixedSizeBinaryBuilder builder(arrow::fixed_size_binary(16));
    ASSERT_TRUE(builder.Append(std::string(16, '\x11')).ok());
    ASSERT_TRUE(builder.AppendNull().ok());
    ASSERT_TRUE(builder.Append(std::string(16, '\xfe')).ok());
    ASSERT_TRUE(builder.Finish(values).ok());
    if (registered) {
        *values = arrow::ExtensionType::WrapArray(arrow::extension::uuid(), *values);
    }
    *field = arrow::field("uuid_item", (*values)->type())
                     ->WithMetadata(arrow::key_value_metadata({"ARROW:extension:name", "custom"},
                                                              {"arrow.uuid", "retained"}));
    if (nested == 1) {
        auto structure = arrow::StructArray::Make({*values}, {*field});
        ASSERT_TRUE(structure.ok());
        *values = structure.ValueUnsafe();
        *field = arrow::field("entry", (*values)->type(), false)
                         ->WithMetadata(arrow::key_value_metadata({"custom"}, {"parent"}));
    } else if (nested == 2) {
        arrow::Int32Builder offsets_builder;
        ASSERT_TRUE(offsets_builder.AppendValues({0, 1, 2, 3}).ok());
        std::shared_ptr<arrow::Array> offsets;
        ASSERT_TRUE(offsets_builder.Finish(&offsets).ok());
        auto lists = arrow::ListArray::FromArrays(arrow::list(*field), *offsets, **values);
        ASSERT_TRUE(lists.ok());
        *values = lists.ValueUnsafe();
        *field = arrow::field("nested_list", (*values)->type(), false);
    }
}

void make_uuid_list_view(bool large, const std::shared_ptr<arrow::Array>& values,
                         const std::shared_ptr<arrow::Field>& field,
                         std::shared_ptr<arrow::Array>* result) {
    std::shared_ptr<arrow::Array> offsets;
    std::shared_ptr<arrow::Array> sizes;
    if (large) {
        ASSERT_NO_FATAL_FAILURE(make_uuid_list_view_ranges<arrow::Int64Builder>(&offsets, &sizes));
        auto view = arrow::LargeListViewArray::FromArrays(arrow::large_list_view(field), *offsets,
                                                          *sizes, *values);
        ASSERT_TRUE(view.ok());
        *result = view.ValueUnsafe();
    } else {
        ASSERT_NO_FATAL_FAILURE(make_uuid_list_view_ranges<arrow::Int32Builder>(&offsets, &sizes));
        auto view = arrow::ListViewArray::FromArrays(arrow::list_view(field), *offsets, *sizes,
                                                     *values);
        ASSERT_TRUE(view.ok());
        *result = view.ValueUnsafe();
    }
}

void check_uuid_list_view_rows(bool large, const std::shared_ptr<arrow::Array>& output,
                               const std::shared_ptr<arrow::Array>& values) {
    for (int64_t row : {0, 2, 3}) {
        auto actual = large ? static_cast<const arrow::LargeListArray&>(*output).value_slice(row)
                            : static_cast<const arrow::ListArray&>(*output).value_slice(row);
        const int64_t offset = row == 0 ? 2 : row - 2;
        EXPECT_TRUE(actual->Equals(values->Slice(offset, row == 0 ? 1 : 2))) << actual->ToString();
    }
}

void check_uuid_list_view_case(bool large, bool registered, int nested) {
    SCOPED_TRACE(registered);
    SCOPED_TRACE(nested);
    std::shared_ptr<arrow::Array> values;
    std::shared_ptr<arrow::Field> field;
    ASSERT_NO_FATAL_FAILURE(make_uuid_list_view_values(registered, nested, &values, &field));
    std::shared_ptr<arrow::Array> input;
    ASSERT_NO_FATAL_FAILURE(make_uuid_list_view(large, values, field, &input));
    input = input->Slice(1, 4);
    std::shared_ptr<arrow::Array> output;
    auto status = normalize_arrow_array(input, arrow::default_memory_pool(), &output);
    ASSERT_TRUE(status.ok()) << status;
    ASSERT_EQ(4, output->length());
    ASSERT_EQ(large ? arrow::Type::LARGE_LIST : arrow::Type::LIST, output->type_id());
    const auto& type = static_cast<const arrow::BaseListType&>(*output->type());
    EXPECT_TRUE(type.value_field()->Equals(field, true));
    EXPECT_TRUE(output->IsNull(1));
    check_uuid_list_view_rows(large, output, values);
}

void expect_uuid_list_view_preserves_logical_fields(bool large) {
    for (bool registered : {false, true}) {
        for (int nested : {0, 1, 2}) {
            ASSERT_NO_FATAL_FAILURE(check_uuid_list_view_case(large, registered, nested));
        }
    }
}

} // namespace

TEST(ArrowArrayNormalizerTest, ListViewUuidChildrenKeepIdentityAndReorderedNulls) {
    expect_uuid_list_view_preserves_logical_fields(false);
}

TEST(ArrowArrayNormalizerTest, LargeListViewUuidChildrenKeepIdentityAndReorderedNulls) {
    expect_uuid_list_view_preserves_logical_fields(true);
}

} // namespace doris
