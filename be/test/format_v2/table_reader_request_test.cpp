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

#include "core/data_type/data_type_nullable.h"
#include "core/data_type/data_type_number.h"
#include "core/data_type/data_type_struct.h"
#include "format_v2/native_table_reader.h"
#include "format_v2/schema_projection.h"

namespace doris::format {
namespace {

class TableReaderRequestTestHelper final : public NativeTableReader {
public:
    using NativeTableReader::_append_file_scan_column;
};

// Scenario: FileScanRequestBuilder owns request-local block positions and merges repeated nested
// projections for the same root. ColumnMapper can focus on producing file-local projection trees.
TEST(FileScanRequestBuilderTest, MergesNestedProjectionAndKeepsStableBlockPosition) {
    FileScanRequest request;
    FileScanRequestBuilder builder(&request);

    auto name_projection = LocalColumnIndex::partial_local(5);
    name_projection.children.push_back(LocalColumnIndex::local(2));
    ASSERT_TRUE(builder.add_non_predicate_column(std::move(name_projection)).ok());

    auto id_projection = LocalColumnIndex::partial_local(5);
    id_projection.children.push_back(LocalColumnIndex::local(0));
    ASSERT_TRUE(builder.add_non_predicate_column(std::move(id_projection)).ok());

    ASSERT_EQ(request.local_positions.size(), 1);
    EXPECT_EQ(request.local_positions.at(LocalColumnId(5)).value(), 0);
    ASSERT_EQ(request.non_predicate_columns.size(), 1);
    const auto& projection = request.non_predicate_columns[0];
    EXPECT_EQ(projection.column_id(), LocalColumnId(5));
    ASSERT_FALSE(projection.is_full());
    ASSERT_EQ(projection.children.size(), 2);
    EXPECT_EQ(projection.children[0].local_id(), 0);
    EXPECT_EQ(projection.children[1].local_id(), 2);
}

TEST(FileScanRequestBuilderTest, RejectsDuplicateChildrenWithinOneProjection) {
    FileScanRequest request;
    FileScanRequestBuilder builder(&request);
    auto root = LocalColumnIndex::partial_local(0);
    auto nested = LocalColumnIndex::partial_local(1);
    nested.children = {LocalColumnIndex::local(0), LocalColumnIndex::local(0)};
    root.children.push_back(nested);
    EXPECT_FALSE(builder.add_predicate_column(root).ok());
    EXPECT_TRUE(request.predicate_columns.empty());
    EXPECT_TRUE(request.local_positions.empty());
}

TEST(FileScanRequestBuilderTest, ChildlessPartialKeepsWholeValueAcrossMerges) {
    const auto whole = LocalColumnIndex::partial_local(5);
    auto narrow = LocalColumnIndex::partial_local(5);
    narrow.children = {LocalColumnIndex::local(1), LocalColumnIndex::local(2)};
    narrow.children[1].timestamp_is_adjusted_to_utc = false;
    for (bool whole_first : {true, false}) {
        FileScanRequest request;
        FileScanRequestBuilder builder(&request);
        ASSERT_TRUE(builder.add_non_predicate_column(whole_first ? whole : narrow).ok());
        ASSERT_TRUE(builder.add_predicate_column(whole_first ? narrow : whole).ok());
        ASSERT_EQ(request.predicate_columns.size(), 1);
        const auto& merged = request.predicate_columns.front();
        EXPECT_TRUE(merged.is_full());
        EXPECT_TRUE(is_child_projected(&merged, 0));
        ASSERT_EQ(merged.children.size(), 1);
        EXPECT_EQ(merged.children.front().local_id(), 2);
        EXPECT_EQ(merged.children.front().timestamp_is_adjusted_to_utc, false);
    }
}

// Scenario: predicate scan columns dominate non-predicate columns because file readers return
// predicate columns in the same file-local block and NativeTableReader can reuse them for output.
TEST(FileScanRequestBuilderTest, PredicateColumnRemovesDuplicateNonPredicateColumn) {
    FileScanRequest request;
    FileScanRequestBuilder builder(&request);

    ASSERT_TRUE(builder.add_non_predicate_column(LocalColumnId(1)).ok());
    ASSERT_TRUE(builder.add_non_predicate_column(LocalColumnId(2)).ok());
    ASSERT_TRUE(builder.add_predicate_column(LocalColumnId(1)).ok());

    ASSERT_EQ(request.local_positions.size(), 2);
    EXPECT_EQ(request.local_positions.at(LocalColumnId(1)).value(), 0);
    EXPECT_EQ(request.local_positions.at(LocalColumnId(2)).value(), 1);
    ASSERT_EQ(request.predicate_columns.size(), 1);
    EXPECT_EQ(request.predicate_columns[0].column_id(), LocalColumnId(1));
    ASSERT_EQ(request.non_predicate_columns.size(), 1);
    EXPECT_EQ(request.non_predicate_columns[0].column_id(), LocalColumnId(2));
}

TEST(FileScanRequestBuilderTest, DeferredComplexOutputSurvivesLaterPredicateMerge) {
    FileScanRequest request;
    FileScanRequestBuilder builder(&request);

    auto predicate = LocalColumnIndex::partial_local(5);
    predicate.children.push_back(LocalColumnIndex::local(0));
    ASSERT_TRUE(builder.add_predicate_column(std::move(predicate)).ok());

    auto output = LocalColumnIndex::partial_local(5);
    output.children.push_back(LocalColumnIndex::local(0));
    output.children.push_back(LocalColumnIndex::local(1));
    ASSERT_TRUE(builder.add_deferred_non_predicate_column(std::move(output)).ok());

    auto delete_predicate = LocalColumnIndex::partial_local(5);
    delete_predicate.children.push_back(LocalColumnIndex::local(2));
    ASSERT_TRUE(builder.add_predicate_column(std::move(delete_predicate)).ok());

    ASSERT_EQ(request.predicate_columns.size(), 1);
    EXPECT_EQ(request.predicate_columns[0].children.size(), 2);
    ASSERT_EQ(request.non_predicate_columns.size(), 1);
    EXPECT_EQ(request.non_predicate_columns[0].children.size(), 2);
    EXPECT_EQ(request.local_positions.at(LocalColumnId(5)), LocalIndex(0));
    EXPECT_EQ(request.non_predicate_position(LocalColumnId(5)), LocalIndex(1));
    EXPECT_TRUE(request.is_predicate_only(LocalColumnId(5)));
}

Status build_eager_shared_projection(FileScanRequest* request, bool predicate_first,
                                     bool full_output) {
    FileScanRequestBuilder builder(request);
    auto key = LocalColumnIndex::partial_local(5);
    key.children.push_back(LocalColumnIndex::local(2));
    auto output = LocalColumnIndex::local(5);
    if (!full_output) {
        output = LocalColumnIndex::partial_local(5);
        output.children.push_back(LocalColumnIndex::local(0));
    }
    if (predicate_first) {
        RETURN_IF_ERROR(builder.add_predicate_column(std::move(key)));
        RETURN_IF_ERROR(builder.add_non_predicate_column(std::move(output)));
    } else {
        RETURN_IF_ERROR(builder.add_non_predicate_column(std::move(output)));
        RETURN_IF_ERROR(builder.add_predicate_column(std::move(key)));
    }
    return Status::OK();
}

void expect_eager_shared_projection(const FileScanRequest& request, bool full_output) {
    ASSERT_EQ(request.predicate_columns.size(), 1);
    EXPECT_TRUE(request.non_predicate_columns.empty());
    ASSERT_EQ(request.local_positions.size(), 1);
    EXPECT_EQ(request.local_positions.at(LocalColumnId(5)), LocalIndex(0));
    const auto& projection = request.predicate_columns[0];
    EXPECT_EQ(projection.is_full(), full_output);
    if (!full_output) {
        ASSERT_EQ(projection.children.size(), 2);
        EXPECT_EQ(projection.children[0].local_id(), 0);
        EXPECT_EQ(projection.children[1].local_id(), 2);
    }
}

TEST(FileScanRequestBuilderTest, EagerHiddenKeysAndOutputShareACompleteProjectionInEitherOrder) {
    for (const bool predicate_first : {false, true}) {
        for (const bool full_output : {false, true}) {
            FileScanRequest request;
            ASSERT_TRUE(build_eager_shared_projection(&request, predicate_first, full_output).ok());
            ASSERT_NO_FATAL_FAILURE(expect_eager_shared_projection(request, full_output));
        }
    }
}

// Scenario: NativeTableReader's format-specific customization path delegates to FileScanRequestBuilder
// and preserves the same predicate/non-predicate de-duplication rule.
TEST(TableReaderRequestTest, AppendPredicateColumnKeepsOtherNonPredicateColumns) {
    TableReaderRequestTestHelper reader;
    FileScanRequest request;

    reader._append_file_scan_column(&request, LocalColumnId(1), &request.non_predicate_columns);
    reader._append_file_scan_column(&request, LocalColumnId(2), &request.non_predicate_columns);
    reader._append_file_scan_column(&request, LocalColumnId(1), &request.predicate_columns);

    ASSERT_EQ(request.local_positions.size(), 2);
    EXPECT_EQ(request.local_positions.at(LocalColumnId(1)).value(), 0);
    EXPECT_EQ(request.local_positions.at(LocalColumnId(2)).value(), 1);

    ASSERT_EQ(request.predicate_columns.size(), 1);
    EXPECT_EQ(request.predicate_columns[0].column_id(), LocalColumnId(1));

    ASSERT_EQ(request.non_predicate_columns.size(), 1);
    EXPECT_EQ(request.non_predicate_columns[0].column_id(), LocalColumnId(2));
}

TEST(FileScanRequestBuilderTest, CountCarriersKeepOriginalDeferredAndResidualPredicateValues) {
    FileScanRequest request;
    FileScanRequestBuilder builder(&request);
    ASSERT_TRUE(builder.add_non_predicate_column(LocalColumnId(0)).ok());
    auto predicate = LocalColumnIndex::partial_local(1);
    predicate.children.push_back(LocalColumnIndex::local(0));
    ASSERT_TRUE(builder.add_predicate_column(std::move(predicate)).ok());
    ASSERT_TRUE(builder.add_deferred_non_predicate_column(LocalColumnIndex::local(1)).ok());
    ASSERT_TRUE(builder.add_non_predicate_column(LocalColumnId(2)).ok());
    request.residual_predicate_columns.emplace_back(2);
    request.mark_count_star_placeholders();
    EXPECT_EQ(request.count_star_placeholder_columns,
              std::vector<LocalColumnId> {LocalColumnId(0)});
    auto key = LocalColumnIndex::partial_local(0);
    key.children.push_back(LocalColumnIndex::local(2));
    ASSERT_TRUE(builder.add_predicate_column(std::move(key)).ok());
    EXPECT_TRUE(request.is_count_star_placeholder(LocalColumnId(0)));
    const auto& promoted = request.predicate_columns.back();
    EXPECT_FALSE(promoted.is_full());
    ASSERT_EQ(promoted.children.size(), 1);
    EXPECT_EQ(promoted.children[0].local_id(), 2);
}

void expect_merged_presence_projection(const LocalColumnIndex& merged) {
    EXPECT_FALSE(merged.is_null_only());
    EXPECT_FALSE(merged.is_full());
    ASSERT_EQ(merged.children.size(), 1);
    EXPECT_FALSE(merged.children.front().is_null_only());
    ASSERT_EQ(merged.children.front().children.size(), 1);
    EXPECT_EQ(merged.children.front().children.front().local_id(), 2);
}

TEST(FileScanRequestBuilderTest, ValueProjectionDominatesOnlyTheSameNullabilityTerminal) {
    for (const bool presence_first : {false, true}) {
        auto presence = LocalColumnIndex::nullability_only(0);
        auto nested = LocalColumnIndex::partial_local(0);
        nested.children.push_back(LocalColumnIndex::nullability_only(1));
        auto stored = LocalColumnIndex::partial_local(0);
        stored.children.push_back(LocalColumnIndex::partial_local(1));
        stored.children.front().children.push_back(LocalColumnIndex::local(2));
        auto merged = presence_first ? presence : stored;
        ASSERT_TRUE(merge_local_column_index(&merged, nested).ok());
        ASSERT_TRUE(merge_local_column_index(&merged, presence_first ? stored : presence).ok());
        ASSERT_NO_FATAL_FAILURE(expect_merged_presence_projection(merged));
    }
}

TEST(TableReaderRequestTest, NullabilityProjectionUsesAnOpaqueNullableScalarAndDistinctLayout) {
    ColumnDefinition field;
    field.name = "payload";
    field.type = make_nullable(std::make_shared<DataTypeStruct>(
            DataTypes {make_nullable(std::make_shared<DataTypeInt32>())}, Strings {"unused"}));
    ColumnDefinition projected;
    const auto presence = LocalColumnIndex::nullability_only(0);
    ASSERT_TRUE(project_column_definition(field, presence, &projected).ok());
    EXPECT_TRUE(projected.children.empty());
    EXPECT_TRUE(projected.type->is_nullable());
    EXPECT_EQ(remove_nullable(projected.type)->get_primitive_type(), TYPE_BOOLEAN);
    // Empty partial projections predate presence reads and still request the original subtree.
    EXPECT_FALSE(same_local_column_index(presence, LocalColumnIndex::partial_local(0)));
    ASSERT_TRUE(
            project_column_definition(field, LocalColumnIndex::partial_local(0), &projected).ok());
    EXPECT_EQ(remove_nullable(projected.type)->get_primitive_type(), TYPE_STRUCT);
}

} // namespace
} // namespace doris::format
