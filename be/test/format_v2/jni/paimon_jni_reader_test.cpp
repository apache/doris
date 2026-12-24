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

#include "format_v2/jni/paimon_jni_reader.h"

#include <gtest/gtest.h>

#include <map>
#include <string>
#include <utility>

#include "core/block/block.h"
#include "core/column/column_array.h"
#include "core/column/column_file.h"
#include "core/column/column_map.h"
#include "core/column/column_nullable.h"
#include "core/column/column_string.h"
#include "core/column/column_struct.h"
#include "core/column/column_vector.h"
#include "core/data_type/data_type_file.h"
#include "core/data_type/data_type_nullable.h"
#include "core/data_type/data_type_number.h"
#include "core/data_type/data_type_string.h"
#include "core/data_type/data_type_variant_v2.h"
#include "exprs/vexpr_context.h"
#include "exprs/vslot_ref.h"
#include "format_v2/native_table_reader.h"
#include "format_v2/paimon/paimon_file_column_builder.h"
#include "gen_cpp/PlanNodes_types.h"
#include "runtime/descriptors.h"
#include "runtime/runtime_state.h"

namespace doris::format::paimon {
namespace {

TFileRangeDesc make_paimon_jni_range() {
    TFileRangeDesc range;
    TTableFormatFileDesc table_format_params;
    table_format_params.__set_table_format_type("paimon");
    TPaimonFileDesc paimon_params;
    paimon_params.__set_reader_type(TPaimonReaderType::PAIMON_JNI);
    paimon_params.__set_paimon_split("serialized-split");
    table_format_params.__set_paimon_params(std::move(paimon_params));
    range.__set_table_format_params(std::move(table_format_params));
    return range;
}

TFileScanRangeParams make_scan_params() {
    TFileScanRangeParams scan_params;
    scan_params.__set_serialized_table("serialized-table");
    return scan_params;
}

Status init_reader(PaimonJniReader* reader, TFileScanRangeParams* scan_params,
                   RuntimeState* runtime_state = nullptr,
                   std::vector<ColumnDefinition> projected_columns = {}) {
    return reader->init({
            .projected_columns = std::move(projected_columns),
            .conjuncts = {},
            .format = FileFormat::JNI,
            .scan_params = scan_params,
            .io_ctx = nullptr,
            .runtime_state = runtime_state,
            .scanner_profile = nullptr,
    });
}

Status build_params(PaimonJniReader* reader, const TFileRangeDesc& range,
                    std::map<std::string, std::string>* params) {
    reader->_current_range = range;
    return reader->build_scanner_params(params);
}

Field descriptor(const std::string& uri) {
    File file(DataTypeFile::FIELD_COUNT);
    file[0] = Field::create_field<TYPE_STRING>(uri);
    file[1] = Field::create_field<TYPE_BIGINT>(7);
    file[2] = Field::create_field<TYPE_BIGINT>(3);
    return Field::create_field<TYPE_FILE>(std::move(file));
}

TEST(PaimonJniReaderTest, BindsEachBatchBeforeReorderingAndRetainsPreviousSplitIds) {
    PaimonJniReader reader;
    const auto type = std::make_shared<DataTypeFile>();
    const auto flag = std::make_shared<DataTypeUInt8>();
    auto conjunct = VExprContext::create_shared(VSlotRef::create_shared(0, 0, 0, flag, "keep"));
    RowDescriptor row_desc;
    ASSERT_TRUE(conjunct->prepare(nullptr, row_desc).ok());
    ASSERT_TRUE(conjunct->open(nullptr).ok());
    ASSERT_TRUE(reader.refresh_conjuncts({conjunct}).ok());
    reader._jni_columns = {
            {.java_name = "image", .output_index = 1, .output_type = type, .transfer_type = type},
            {.java_name = "keep", .output_index = 0, .output_type = flag, .transfer_type = flag}};
    Columns retained;
    for (int source_id : {17, 29}) {
        auto range = make_paimon_jni_range();
        range.table_format_params.paimon_params.__set_blob_read_source_id(source_id);
        reader._current_range = range;
        auto files = type->create_column();
        files->insert(descriptor("s3://bucket/filtered-out"));
        files->insert(descriptor("s3://bucket/image-" + std::to_string(source_id)));
        auto keep = ColumnUInt8::create();
        keep->insert_value(0);
        keep->insert_value(1);
        Block batch({{std::move(files), type, "image"}, {std::move(keep), flag, "keep"}});
        Block output(
                {{flag->create_column(), flag, "keep"}, {type->create_column(), type, "image"}});
        size_t rows = 2;
        ASSERT_TRUE(reader.finalize_jni_block(&batch, &output, &rows).ok());
        ASSERT_EQ(rows, 1);
        retained.push_back(output.get_by_position(1).column);
        EXPECT_EQ(assert_cast<const ColumnFile&>(*retained.back()).blob_source_id_at(0), source_id);
        EXPECT_EQ(output.get_by_position(0).column->get_int(0), 1);
        EXPECT_EQ(assert_cast<const ColumnFile&>(*retained.back())
                          .get_column(0)
                          .get_data_at(0)
                          .to_string(),
                  "s3://bucket/image-" + std::to_string(source_id));
    }
    EXPECT_EQ(assert_cast<const ColumnFile&>(*retained[0]).blob_source_id_at(0), 17);
    EXPECT_EQ(assert_cast<const ColumnFile&>(*retained[1]).blob_source_id_at(0), 29);
    conjunct->close();
}

TEST(PaimonJniReaderTest, BindsNestedDescriptorsWithoutBindingNullParentsOrInlineValues) {
    auto file_type = make_nullable(std::make_shared<DataTypeFile>());
    auto make_files = [&] {
        auto files = file_type->create_column();
        files->insert(descriptor("file:/not-opened"));
        File inline_file(DataTypeFile::FIELD_COUNT);
        // Include a URI with inline data: the already available payload must take precedence.
        inline_file[0] = Field::create_field<TYPE_STRING>("file:/inline");
        inline_file[5] = Field::create_field<TYPE_VARBINARY>(StringView("inline", 6));
        files->insert(Field::create_field<TYPE_FILE>(std::move(inline_file)));
        files->insert(Field());
        files->insert(descriptor("file:/hidden-by-parent-null"));
        return files;
    };
    auto offsets = ColumnOffset64::create();
    offsets->insert_value(3);
    offsets->insert_value(4);
    ColumnPtr array = ColumnArray::create(make_files(), IColumn::mutate(offsets->get_ptr()));
    auto keys = ColumnString::create();
    for (const auto* key : {"a", "b", "c", "d"}) {
        keys->insert_data(key, 1);
    }
    ColumnPtr map =
            ColumnMap::create(std::move(keys), make_files(), IColumn::mutate(offsets->get_ptr()));
    auto scalar = file_type->create_column();
    scalar->insert(descriptor("file:/scalar"));
    scalar->insert(descriptor("file:/hidden-scalar"));
    auto structure = ColumnStruct::create(Columns {std::move(scalar), array, map});
    auto nulls = ColumnUInt8::create();
    nulls->insert_value(0);
    nulls->insert_value(1);
    ColumnPtr column = ColumnNullable::create(std::move(structure), std::move(nulls));
    // Keep the unbound input shared: binding must not mutate another owner's column.
    const ColumnPtr original = column;
    ASSERT_TRUE(bind_paimon_file_references(&column, 41).ok());
    const auto& result = assert_cast<const ColumnStruct&>(
            assert_cast<const ColumnNullable&>(*column).get_nested_column());
    const auto& scalar_files = assert_cast<const ColumnFile&>(
            assert_cast<const ColumnNullable&>(result.get_column(0)).get_nested_column());
    EXPECT_EQ(scalar_files.blob_source_id_at(0), 41);
    EXPECT_EQ(scalar_files.blob_source_id_at(1), 0);
    const auto& array_files = assert_cast<const ColumnFile&>(
            assert_cast<const ColumnNullable&>(
                    assert_cast<const ColumnArray&>(result.get_column(1)).get_data())
                    .get_nested_column());
    const auto& map_files = assert_cast<const ColumnFile&>(
            assert_cast<const ColumnNullable&>(
                    assert_cast<const ColumnMap&>(result.get_column(2)).get_values())
                    .get_nested_column());
    for (const auto* files : {&array_files, &map_files}) {
        EXPECT_EQ(files->blob_source_id_at(0), 41);
        for (size_t row : {1, 2, 3}) {
            EXPECT_EQ(files->blob_source_id_at(row), 0);
        }
    }
    const auto& old_structure = assert_cast<const ColumnStruct&>(
            assert_cast<const ColumnNullable&>(*original).get_nested_column());
    EXPECT_FALSE(assert_cast<const ColumnFile&>(
                         assert_cast<const ColumnNullable&>(old_structure.get_column(0))
                                 .get_nested_column())
                         .has_blob_references());
    IColumn::Filter filter {0, 1};
    auto filtered = column->filter(filter, -1);
    EXPECT_TRUE(filtered->is_null_at(0));
}

TEST(PaimonJniReaderTest, PublishesVariantAccessPathsByProjectedColumnPosition) {
    auto range = make_paimon_jni_range();
    range.table_format_params.paimon_params.__set_paimon_predicate("serialized-predicate");
    auto scan_params = make_scan_params();

    ColumnDefinition id;
    id.name = "id";
    id.type = std::make_shared<DataTypeString>();
    ColumnDefinition payload;
    payload.name = "payload";
    payload.type = std::make_shared<DataTypeVariantV2>();
    payload.variant_access_paths = {{"name"}, {"profile", "city"}};

    PaimonJniReader reader;
    ASSERT_TRUE(init_reader(&reader, &scan_params, nullptr, {id, payload}).ok());

    std::map<std::string, std::string> params;
    ASSERT_TRUE(build_params(&reader, range, &params).ok());
    EXPECT_FALSE(params.contains("variant_access_path.0.0"));
    EXPECT_EQ(params.at("variant_access_path.1.0"), "$bmFtZQ==");
    EXPECT_EQ(params.at("variant_access_path.1.1"), "$cHJvZmlsZQ==,$Y2l0eQ==");
}

TEST(PaimonJniReaderTest, UsesScanLevelPredicateBeforeLegacySplitPredicate) {
    auto range = make_paimon_jni_range();
    range.table_format_params.paimon_params.__set_paimon_predicate("legacy-predicate");

    auto scan_params = make_scan_params();
    scan_params.__set_paimon_predicate("scan-predicate");

    PaimonJniReader reader;
    ASSERT_TRUE(init_reader(&reader, &scan_params).ok());
    ASSERT_TRUE(reader.validate_scan_range(range).ok());

    std::map<std::string, std::string> params;
    ASSERT_TRUE(build_params(&reader, range, &params).ok());
    EXPECT_EQ(params["paimon_predicate"], "scan-predicate");
}

TEST(PaimonJniReaderTest, LambdaSkipsJavaPredicateWithoutDroppingSplitOrTable) {
    auto range = make_paimon_jni_range();
    range.table_format_params.paimon_params.__set_paimon_predicate("legacy-predicate");
    auto scan_params = make_scan_params();
    scan_params.__set_paimon_predicate("scan-predicate");
    PaimonJniReader reader;
    ASSERT_TRUE(init_reader(&reader, &scan_params).ok());
    TExprNode node;
    node.__set_node_type(TExprNodeType::LAMBDA_FUNCTION_CALL_EXPR);
    node.__set_type(std::make_shared<DataTypeUInt8>()->to_thrift());
    VExprSPtr lambda;
    ASSERT_TRUE(VExpr::create_expr(node, lambda).ok());
    ASSERT_TRUE(reader.refresh_conjuncts({VExprContext::create_shared(lambda)}).ok());
    std::map<std::string, std::string> params;
    ASSERT_TRUE(reader.validate_scan_range(range).ok());
    ASSERT_TRUE(build_params(&reader, range, &params).ok());
    EXPECT_FALSE(params.contains("paimon_predicate"));
    EXPECT_EQ(params.at("paimon_split"), "serialized-split");
    EXPECT_EQ(params.at("serialized_table"), "serialized-table");
    ASSERT_TRUE(reader.refresh_conjuncts({}).ok());
    ASSERT_TRUE(build_params(&reader, range, &params).ok());
    EXPECT_EQ(params.at("paimon_predicate"), "scan-predicate");
}

TEST(PaimonJniReaderTest, UsesDefaultBlobMaxSizeWithoutRuntimeState) {
    auto range = make_paimon_jni_range();
    auto scan_params = make_scan_params();
    scan_params.__set_paimon_predicate("serialized-predicate");
    PaimonJniReader reader;
    ASSERT_TRUE(init_reader(&reader, &scan_params).ok());

    std::map<std::string, std::string> params;
    ASSERT_TRUE(build_params(&reader, range, &params).ok());
    EXPECT_EQ(params.at("paimon_blob_max_size"), "10485760");
}

TEST(PaimonJniReaderTest, ForwardsBlobMaxSizeFromRuntimeState) {
    TQueryOptions query_options;
    query_options.__set_paimon_blob_max_size(8);
    RuntimeState state {query_options, TQueryGlobals()};
    auto range = make_paimon_jni_range();
    auto scan_params = make_scan_params();
    scan_params.__set_paimon_predicate("serialized-predicate");
    PaimonJniReader reader;
    ASSERT_TRUE(init_reader(&reader, &scan_params, &state).ok());

    std::map<std::string, std::string> params;
    ASSERT_TRUE(build_params(&reader, range, &params).ok());
    EXPECT_EQ(params.at("paimon_blob_max_size"), "8");
}

TEST(PaimonJniReaderTest, ForwardsSerializedTableCacheKey) {
    auto range = make_paimon_jni_range();
    range.table_format_params.paimon_params.__set_paimon_predicate("serialized-predicate");

    auto scan_params = make_scan_params();
    scan_params.__set_serialized_table_cache_key("table-cache-key");

    PaimonJniReader reader;
    ASSERT_TRUE(init_reader(&reader, &scan_params).ok());

    std::map<std::string, std::string> params;
    ASSERT_TRUE(build_params(&reader, range, &params).ok());
    EXPECT_EQ(params["serialized_table_cache_key"], "table-cache-key");
}

TEST(PaimonJniReaderTest, GeneratesMissingOrEmptySerializedTableCacheKey) {
    auto range = make_paimon_jni_range();
    range.table_format_params.paimon_params.__set_paimon_predicate("serialized-predicate");
    auto scan_params = make_scan_params();

    PaimonJniReader reader;
    ASSERT_TRUE(init_reader(&reader, &scan_params).ok());

    std::map<std::string, std::string> params;
    ASSERT_TRUE(build_params(&reader, range, &params).ok());
    EXPECT_EQ(params["serialized_table"], "serialized-table");
    const std::string missing_key = params["serialized_table_cache_key"];
    EXPECT_FALSE(missing_key.empty());

    scan_params.__set_serialized_table_cache_key("");
    ASSERT_TRUE(build_params(&reader, range, &params).ok());
    EXPECT_EQ(params["serialized_table"], "serialized-table");
    const std::string empty_key = params["serialized_table_cache_key"];
    EXPECT_FALSE(empty_key.empty());
    EXPECT_NE(missing_key, empty_key);
}

TEST(PaimonJniReaderTest, FallsBackToLegacySplitPredicateWhenScanPredicateIsMissing) {
    auto range = make_paimon_jni_range();
    range.table_format_params.paimon_params.__set_paimon_predicate("legacy-predicate");

    auto scan_params = make_scan_params();

    PaimonJniReader reader;
    ASSERT_TRUE(init_reader(&reader, &scan_params).ok());
    ASSERT_TRUE(reader.validate_scan_range(range).ok());

    std::map<std::string, std::string> params;
    ASSERT_TRUE(build_params(&reader, range, &params).ok());
    EXPECT_EQ(params["paimon_predicate"], "legacy-predicate");
}

TEST(PaimonJniReaderTest, FallsBackToLegacySplitPredicateWhenScanPredicateIsEmpty) {
    auto range = make_paimon_jni_range();
    range.table_format_params.paimon_params.__set_paimon_predicate("legacy-predicate");

    auto scan_params = make_scan_params();
    scan_params.__set_paimon_predicate("");

    PaimonJniReader reader;
    ASSERT_TRUE(init_reader(&reader, &scan_params).ok());
    ASSERT_TRUE(reader.validate_scan_range(range).ok());

    std::map<std::string, std::string> params;
    ASSERT_TRUE(build_params(&reader, range, &params).ok());
    EXPECT_EQ(params["paimon_predicate"], "legacy-predicate");
}

TEST(PaimonJniReaderTest, RejectsMissingPredicateFromBothProtocolLocations) {
    const auto range = make_paimon_jni_range();
    auto scan_params = make_scan_params();

    PaimonJniReader reader;
    ASSERT_TRUE(init_reader(&reader, &scan_params).ok());
    const auto status = reader.validate_scan_range(range);
    EXPECT_FALSE(status.ok());
    EXPECT_NE(status.to_string().find("missing paimon_predicate"), std::string::npos);
}

TEST(PaimonJniReaderTest, FallsBackToLegacySplitOptionsAndHadoopConf) {
    auto range = make_paimon_jni_range();
    auto& paimon_params = range.table_format_params.paimon_params;
    paimon_params.__set_paimon_predicate("legacy-predicate");
    paimon_params.__set_paimon_options({{"legacy-option", "legacy-value"}});
    paimon_params.__set_hadoop_conf({{"fs.defaultFS", "hdfs://legacy"}});

    auto scan_params = make_scan_params();
    PaimonJniReader reader;
    ASSERT_TRUE(init_reader(&reader, &scan_params).ok());

    std::map<std::string, std::string> params;
    ASSERT_TRUE(build_params(&reader, range, &params).ok());
    EXPECT_EQ(params["paimon.legacy-option"], "legacy-value");
    EXPECT_EQ(params["hadoop.fs.defaultFS"], "hdfs://legacy");
}

TEST(PaimonJniReaderTest, ScanLevelOptionsOverrideLegacySplitFallbacks) {
    auto range = make_paimon_jni_range();
    auto& paimon_params = range.table_format_params.paimon_params;
    paimon_params.__set_paimon_predicate("legacy-predicate");
    paimon_params.__set_paimon_options({{"source", "legacy"}});
    paimon_params.__set_hadoop_conf({{"source", "legacy"}});

    auto scan_params = make_scan_params();
    scan_params.__set_paimon_options({{"source", "scan"}});
    scan_params.__set_properties({{"source", "scan"}});
    PaimonJniReader reader;
    ASSERT_TRUE(init_reader(&reader, &scan_params).ok());

    std::map<std::string, std::string> params;
    ASSERT_TRUE(build_params(&reader, range, &params).ok());
    EXPECT_EQ(params["paimon.source"], "scan");
    EXPECT_EQ(params["hadoop.source"], "scan");
}

TEST(PaimonJniReaderTest, PublishesEncodedSchemaForQuotedIdentifiers) {
    PaimonJniReader reader;
    reader._jni_columns = {JniTableReader::JniColumn {
            .java_name = "region,code",
            // Keep the aggregate complete because BE UT treats omitted JNI column fields as errors.
            .output_type = std::make_shared<DataTypeString>(),
            .transfer_type = std::make_shared<DataTypeString>(),
    }};

    reader._prepare_jni_scanner_schema();

    EXPECT_EQ(reader._scanner_params.at("required_fields_base64"), "$cmVnaW9uLGNvZGU=");
    EXPECT_TRUE(reader._scanner_params.contains("columns_types_base64"));
}

TEST(PaimonJniReaderTest, UsesStableRuntimeBatchSizeBeforeAndAfterOpen) {
    TQueryOptions query_options;
    query_options.__set_batch_size(8160);
    RuntimeState state {query_options, TQueryGlobals()};
    auto scan_params = make_scan_params();
    PaimonJniReader reader;
    ASSERT_TRUE(init_reader(&reader, &scan_params, &state).ok());

    reader.set_batch_size(32);
    EXPECT_EQ(reader.TEST_batch_size(), 8160);

    reader.TEST_set_split_state(true, false);
    reader.set_batch_size(1);
    EXPECT_EQ(reader.TEST_batch_size(), 8160);
}

} // namespace
} // namespace doris::format::paimon
