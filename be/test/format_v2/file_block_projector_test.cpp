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

#include <gtest/gtest.h>

#include "core/assert_cast.h"
#include "core/column/column_nullable.h"
#include "core/data_type/data_type_nullable.h"
#include "core/data_type/data_type_number.h"
#include "core/data_type/data_type_string.h"
#include "core/data_type/data_type_struct.h"
#include "format_v2/materialized_reader_util.h"

namespace doris::format {
namespace {

class ProjectionTestReader final : public FileReader {
public:
    using FileReader::FileReader;

    Status get_schema(std::vector<ColumnDefinition>* schema) const override {
        ++schema_calls;
        *schema = {ColumnDefinition {.identifier = {},
                                     .local_id = 5,
                                     .name = "s",
                                     .type = type,
                                     .children = materialized_schema_children(type)}};
        return Status::OK();
    }

    mutable int schema_calls = 0;
    const DataTypePtr type = make_nullable(std::make_shared<DataTypeStruct>(
            DataTypes {std::make_shared<DataTypeInt32>()}, Strings {"x"}));
};

TEST(FileBlockProjectorTest, DecodeFailureDoesNotPublishPhysicalLayout) {
    std::shared_ptr<io::FileSystemProperties> properties;
    std::unique_ptr<io::FileDescription> description;
    ProjectionTestReader reader(properties, description, nullptr, nullptr);
    FileScanRequest request;
    ASSERT_TRUE(FileScanRequestBuilder(&request)
                        .add_non_predicate_column(LocalColumnIndex::nullability_only(5))
                        .ok());
    FileBlockProjector::Plan plan;
    ASSERT_TRUE(FileBlockProjector::build_plan(reader, request, &plan).ok());

    Block output;
    const auto presence = make_nullable(std::make_shared<DataTypeUInt8>());
    output.insert({presence, "s"});
    {
        // A decoder may return on an error after it has already appended a row.
        FileBlockProjector failed(plan, &output);
        auto& slot = failed.decode_block()->get_by_position(0);
        ASSERT_TRUE(slot.type->equals(*reader.type));
        slot.column->assert_mutable()->insert_default();
    }
    EXPECT_EQ(output.rows(), 0);
    EXPECT_EQ(output.get_by_position(0).type, presence);

    FileBlockProjector next(plan, &output);
    auto& slot = next.decode_block()->get_by_position(0);
    assert_cast<ColumnNullable&>(*slot.column->assert_mutable()).insert_not_null_elements(1);
    slot.column->assert_mutable()->insert_default();
    next.project();
    ASSERT_EQ(output.rows(), 2);
    EXPECT_TRUE(output.get_by_position(0).type->equals(*presence));
    EXPECT_FALSE(output.get_by_position(0).column->is_null_at(0));
    EXPECT_TRUE(output.get_by_position(0).column->is_null_at(1));
    EXPECT_EQ(reader.schema_calls, 1);
}

TEST(FileBlockProjectorTest, SingleCursorReaderRejectsIndependentSlotsForOneRoot) {
    std::shared_ptr<io::FileSystemProperties> properties;
    std::unique_ptr<io::FileDescription> description;
    ProjectionTestReader reader(properties, description, nullptr, nullptr);
    auto request = std::make_shared<FileScanRequest>();
    FileScanRequestBuilder builder(request.get());
    ASSERT_TRUE(builder.add_predicate_column(LocalColumnIndex::nullability_only(5)).ok());
    ASSERT_TRUE(builder.add_deferred_non_predicate_column(LocalColumnIndex::local(5)).ok());
    EXPECT_TRUE(reader.open(request).is<ErrorCode::NOT_IMPLEMENTED_ERROR>());
}

TEST(FileBlockProjectorTest, FullRequestClearsOldPlanAndSkipsSchemaLookup) {
    std::shared_ptr<io::FileSystemProperties> properties;
    std::unique_ptr<io::FileDescription> description;
    ProjectionTestReader reader(properties, description, nullptr, nullptr);
    FileBlockProjector::Plan plan;
    FileScanRequest partial;
    ASSERT_TRUE(FileScanRequestBuilder(&partial)
                        .add_non_predicate_column(LocalColumnIndex::nullability_only(5))
                        .ok());
    ASSERT_TRUE(FileBlockProjector::build_plan(reader, partial, &plan).ok());
    ASSERT_EQ(plan.columns.size(), 1);
    FileScanRequest full;
    ASSERT_TRUE(FileScanRequestBuilder(&full).add_non_predicate_column(LocalColumnId(5)).ok());
    ASSERT_TRUE(FileBlockProjector::build_plan(reader, full, &plan).ok());
    EXPECT_EQ(reader.schema_calls, 1);
    Block output;
    output.insert({reader.type, "s"});
    FileBlockProjector projector(plan, &output);
    EXPECT_EQ(projector.decode_block(), &output);
    projector.project();

    FileScanRequest unknown;
    ASSERT_TRUE(FileScanRequestBuilder(&unknown)
                        .add_non_predicate_column(LocalColumnIndex::nullability_only(6))
                        .ok());
    EXPECT_FALSE(FileBlockProjector::build_plan(reader, unknown, &plan).ok());
}

TEST(FileBlockProjectorTest, ReusesOneLargeSiblingBufferAcrossSuccessiveBatches) {
    std::shared_ptr<io::FileSystemProperties> properties;
    std::unique_ptr<io::FileDescription> description;
    ProjectionTestReader reader(properties, description, nullptr, nullptr);
    FileScanRequest request;
    FileScanRequestBuilder builder(&request);
    ASSERT_TRUE(builder.add_non_predicate_column(LocalColumnIndex::nullability_only(5)).ok());
    ASSERT_TRUE(builder.add_non_predicate_column(LocalColumnId(6)).ok());
    FileBlockProjector::Plan plan;
    ASSERT_TRUE(FileBlockProjector::build_plan(reader, request, &plan).ok());
    Block output;
    output.insert({make_nullable(std::make_shared<DataTypeUInt8>()), "s"});
    output.insert({std::make_shared<DataTypeString>(), "payload"});
    const std::string payload(65536, 'a');
    const auto* original = output.get_by_position(1).column.get();
    for (int batch = 0; batch < 2; ++batch) {
        output.clear_column_data();
        FileBlockProjector projector(plan, &output);
        auto* decoded = projector.decode_block();
        decoded->get_by_position(0).column->assert_mutable()->insert_default();
        auto& sibling = decoded->get_by_position(1);
        EXPECT_EQ(sibling.column.get(), original);
        sibling.column->assert_mutable()->insert_data(payload.data(), payload.size());
        projector.project();
        EXPECT_EQ(output.get_by_position(1).column->get_data_at(0).to_string(), payload);
        EXPECT_EQ(plan.empty_output.rows(), 0);
    }
}

TEST(FileBlockProjectorTest, ReusesFullColumnBufferBesidePartialProjection) {
    std::shared_ptr<io::FileSystemProperties> properties;
    std::unique_ptr<io::FileDescription> description;
    ProjectionTestReader reader(properties, description, nullptr, nullptr);
    FileScanRequest request;
    ASSERT_TRUE(FileScanRequestBuilder(&request)
                        .add_non_predicate_column(LocalColumnIndex::nullability_only(5))
                        .ok());
    ASSERT_TRUE(FileScanRequestBuilder(&request).add_non_predicate_column(LocalColumnId(6)).ok());
    FileBlockProjector::Plan plan;
    ASSERT_TRUE(FileBlockProjector::build_plan(reader, request, &plan).ok());

    Block output;
    output.insert({make_nullable(std::make_shared<DataTypeUInt8>()), "s"});
    output.insert({make_nullable(std::make_shared<DataTypeString>()), "full"});
    output.get_by_position(0).column->assert_mutable()->insert_default();
    output.get_by_position(1).column->assert_mutable()->insert_data("previous", 8);
    const auto* full_column = output.get_by_position(1).column.get();
    const auto* nulls = output.get_by_position(1).get_nullable_column().get_null_map_data().data();
    {
        FileBlockProjector first(plan, &output);
        first.project();
    }
    FileBlockProjector second(plan, &output);
    EXPECT_EQ(second.decode_block()->get_by_position(1).column.get(), full_column);
    EXPECT_EQ(second.decode_block()->get_by_position(1).column->size(), 0);
    second.project();
    EXPECT_EQ(output.get_by_position(1).column.get(), full_column);
    EXPECT_EQ(output.get_by_position(1).get_nullable_column().get_null_map_data().data(), nulls);
}

} // namespace
} // namespace doris::format
