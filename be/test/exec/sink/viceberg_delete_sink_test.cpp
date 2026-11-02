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

#include "exec/sink/viceberg_delete_sink.h"

#include <arrow/api.h>
#include <arrow/io/api.h>
#include <gtest/gtest.h>
#include <parquet/arrow/reader.h>
#include <rapidjson/document.h>

#include <avro/Compiler.hh>
#include <avro/DataFile.hh>
#include <avro/Generic.hh>
#include <filesystem>
#include <fstream>
#include <optional>

#include "common/consts.h"
#include "common/object_pool.h"
#include "core/block/block.h"
#include "core/column/column_string.h"
#include "core/column/column_struct.h"
#include "core/column/column_vector.h"
#include "core/data_type/data_type_number.h"
#include "core/data_type/data_type_string.h"
#include "core/data_type/data_type_struct.h"
#include "exec/common/endian.h"
#include "format/table/deletion_vector.h"
#include "format/table/iceberg_delete_file_reader_helper.h"
#include "gen_cpp/DataSinks_types.h"
#include "gen_cpp/Types_types.h"
#include "runtime/exec_env.h"
#include "runtime/runtime_state.h"
#include "testutil/scoped_temp_dir.h"
#include "util/defer_op.h"
#include "util/uid_util.h"

namespace doris {

class VIcebergDeleteSinkTest : public testing::Test {
protected:
    void SetUp() override {
        // Create a basic TDataSink for testing
        _t_data_sink.__set_type(TDataSinkType::ICEBERG_DELETE_SINK);

        TIcebergDeleteSink delete_sink;
        delete_sink.__set_db_name("test_db");
        delete_sink.__set_tb_name("test_table");
        delete_sink.__set_delete_type(TFileContent::POSITION_DELETES);
        delete_sink.__set_file_format(TFileFormatType::FORMAT_PARQUET);
        delete_sink.__set_compress_type(TFileCompressType::SNAPPYBLOCK);
        delete_sink.__set_output_path("/tmp/iceberg/test");
        delete_sink.__set_table_location("/tmp/iceberg/test_table");

        std::map<std::string, std::string> hadoop_conf;
        hadoop_conf["fs.defaultFS"] = "hdfs://localhost:9000";
        delete_sink.__set_hadoop_config(hadoop_conf);

        _t_data_sink.__set_iceberg_delete_sink(delete_sink);
    }

    TDataSink build_local_delete_sink(const std::string& output_path, int32_t format_version) {
        TDataSink t_data_sink;
        t_data_sink.__set_type(TDataSinkType::ICEBERG_DELETE_SINK);

        TIcebergDeleteSink delete_sink;
        delete_sink.__set_db_name("test_db");
        delete_sink.__set_tb_name("test_table");
        delete_sink.__set_delete_type(TFileContent::POSITION_DELETES);
        delete_sink.__set_file_format(TFileFormatType::FORMAT_PARQUET);
        delete_sink.__set_compress_type(TFileCompressType::SNAPPYBLOCK);
        delete_sink.__set_output_path(output_path);
        delete_sink.__set_table_location(output_path);
        delete_sink.__set_file_type(TFileType::FILE_LOCAL);
        delete_sink.__set_format_version(format_version);

        t_data_sink.__set_iceberg_delete_sink(delete_sink);
        return t_data_sink;
    }

    TDataSink _t_data_sink;
};

TEST_F(VIcebergDeleteSinkTest, TestInitProperties) {
    VExprContextSPtrs output_exprs;
    auto sink = std::make_shared<VIcebergDeleteSink>(_t_data_sink, output_exprs, nullptr, nullptr);

    ObjectPool pool;
    Status status = sink->init_properties(&pool);
    ASSERT_TRUE(status.ok());
}

TEST_F(VIcebergDeleteSinkTest, RejectsCoordinatorWithoutExternalFileReportAck) {
    VExprContextSPtrs output_exprs;
    auto sink = std::make_shared<VIcebergDeleteSink>(_t_data_sink, output_exprs, nullptr, nullptr);
    RuntimeState state;
    RuntimeProfile profile("test");

    Status status = sink->open(&state, &profile);

    EXPECT_TRUE(status.is<ErrorCode::NOT_IMPLEMENTED_ERROR>());
    EXPECT_NE(std::string::npos, status.to_string().find("acknowledges external-file reports"));
}

TEST_F(VIcebergDeleteSinkTest, TestGetRowIdColumnIndex) {
    VExprContextSPtrs output_exprs;
    auto sink = std::make_shared<VIcebergDeleteSink>(_t_data_sink, output_exprs, nullptr, nullptr);

    // Create a block with $row_id column
    Block block;

    // Add a regular column
    auto col1 = ColumnInt32::create();
    col1->insert_value(1);
    block.insert(ColumnWithTypeAndName(std::move(col1), std::make_shared<DataTypeInt32>(), "id"));

    // Add __DORIS_ICEBERG_ROWID_COL__ column (as struct)
    auto file_path_col = ColumnString::create();
    file_path_col->insert_data("file1.parquet", 13);

    auto row_pos_col = ColumnInt64::create();
    row_pos_col->insert_value(100);

    Columns struct_cols;
    struct_cols.push_back(std::move(file_path_col));
    struct_cols.push_back(std::move(row_pos_col));

    auto struct_col = ColumnStruct::create(std::move(struct_cols));

    DataTypes struct_types;
    struct_types.push_back(std::make_shared<DataTypeString>());
    struct_types.push_back(std::make_shared<DataTypeInt64>());

    Strings field_names = {"file_path", "row_position"};
    auto struct_type = std::make_shared<DataTypeStruct>(struct_types, field_names);

    block.insert(ColumnWithTypeAndName(std::move(struct_col), struct_type,
                                       doris::BeConsts::ICEBERG_ROWID_COL));

    // Test finding the column
    int idx = sink->_get_row_id_column_index(block);
    ASSERT_EQ(1, idx);
    ASSERT_EQ(doris::BeConsts::ICEBERG_ROWID_COL, block.get_by_position(idx).name);
}

TEST_F(VIcebergDeleteSinkTest, TestGetRowIdColumnIndexWithIcebergRowId) {
    VExprContextSPtrs output_exprs;
    auto sink = std::make_shared<VIcebergDeleteSink>(_t_data_sink, output_exprs, nullptr, nullptr);

    Block block;

    auto file_path_col = ColumnString::create();
    file_path_col->insert_data("file1.parquet", 13);

    auto row_pos_col = ColumnInt64::create();
    row_pos_col->insert_value(100);

    Columns struct_cols;
    struct_cols.push_back(std::move(file_path_col));
    struct_cols.push_back(std::move(row_pos_col));

    auto struct_col = ColumnStruct::create(std::move(struct_cols));

    DataTypes struct_types;
    struct_types.push_back(std::make_shared<DataTypeString>());
    struct_types.push_back(std::make_shared<DataTypeInt64>());

    Strings field_names = {"file_path", "row_position"};
    auto struct_type = std::make_shared<DataTypeStruct>(struct_types, field_names);

    block.insert(ColumnWithTypeAndName(std::move(struct_col), struct_type,
                                       doris::BeConsts::ICEBERG_ROWID_COL));

    int idx = sink->_get_row_id_column_index(block);
    ASSERT_EQ(0, idx);
    ASSERT_EQ(doris::BeConsts::ICEBERG_ROWID_COL, block.get_by_position(idx).name);
}

TEST_F(VIcebergDeleteSinkTest, TestCollectPositionDeletes) {
    VExprContextSPtrs output_exprs;
    auto sink = std::make_shared<VIcebergDeleteSink>(_t_data_sink, output_exprs, nullptr, nullptr);

    // Create a block with multiple $row_id entries
    Block block;

    auto file_path_col = ColumnString::create();
    file_path_col->insert_data("file1.parquet", 13);
    file_path_col->insert_data("file2.parquet", 13);
    file_path_col->insert_data("file1.parquet", 13);

    auto row_pos_col = ColumnInt64::create();
    row_pos_col->insert_value(100);
    row_pos_col->insert_value(200);
    row_pos_col->insert_value(150);

    auto spec_id_col = ColumnInt32::create();
    spec_id_col->insert_value(1);
    spec_id_col->insert_value(2);
    spec_id_col->insert_value(1);

    auto partition_data_col = ColumnString::create();
    partition_data_col->insert_data("p=1", 3);
    partition_data_col->insert_data("p=2", 3);
    partition_data_col->insert_data("p=1", 3);

    Columns struct_cols;
    struct_cols.push_back(std::move(file_path_col));
    struct_cols.push_back(std::move(row_pos_col));
    struct_cols.push_back(std::move(spec_id_col));
    struct_cols.push_back(std::move(partition_data_col));

    auto struct_col = ColumnStruct::create(std::move(struct_cols));

    DataTypes struct_types;
    struct_types.push_back(std::make_shared<DataTypeString>());
    struct_types.push_back(std::make_shared<DataTypeInt64>());
    struct_types.push_back(std::make_shared<DataTypeInt32>());
    struct_types.push_back(std::make_shared<DataTypeString>());

    Strings field_names = {"file_path", "row_position", "partition_spec_id", "partition_data"};
    auto struct_type = std::make_shared<DataTypeStruct>(struct_types, field_names);

    block.insert(ColumnWithTypeAndName(std::move(struct_col), struct_type,
                                       doris::BeConsts::ICEBERG_ROWID_COL));

    // Extract and group
    std::map<std::string, IcebergFileDeletion> file_deletions;
    Status status = sink->_collect_position_deletes(block, file_deletions);
    ASSERT_TRUE(status.ok());

    // Verify grouping
    ASSERT_EQ(2, file_deletions.size());

    ASSERT_TRUE(file_deletions.count("file1.parquet") > 0);
    const auto& file1 = file_deletions.at("file1.parquet");
    ASSERT_EQ(1, file1.partition_spec_id);
    ASSERT_EQ("p=1", file1.partition_data_json);
    ASSERT_EQ(2, file1.rows_to_delete.cardinality());
    ASSERT_TRUE(file1.rows_to_delete.contains(static_cast<uint64_t>(100)));
    ASSERT_TRUE(file1.rows_to_delete.contains(static_cast<uint64_t>(150)));

    ASSERT_TRUE(file_deletions.count("file2.parquet") > 0);
    const auto& file2 = file_deletions.at("file2.parquet");
    ASSERT_EQ(2, file2.partition_spec_id);
    ASSERT_EQ("p=2", file2.partition_data_json);
    ASSERT_EQ(1, file2.rows_to_delete.cardinality());
    ASSERT_TRUE(file2.rows_to_delete.contains(static_cast<uint64_t>(200)));
}

TEST_F(VIcebergDeleteSinkTest, TestCollectPositionDeletesByFieldNames) {
    VExprContextSPtrs output_exprs;
    auto sink = std::make_shared<VIcebergDeleteSink>(_t_data_sink, output_exprs, nullptr, nullptr);

    Block block;

    auto row_pos_col = ColumnInt64::create();
    row_pos_col->insert_value(100);

    auto file_path_col = ColumnString::create();
    file_path_col->insert_data("file1.parquet", 13);

    auto partition_data_col = ColumnString::create();
    partition_data_col->insert_data("[\"p=1\"]", 7);

    auto spec_id_col = ColumnInt32::create();
    spec_id_col->insert_value(3);

    Columns struct_cols;
    struct_cols.push_back(std::move(row_pos_col));
    struct_cols.push_back(std::move(file_path_col));
    struct_cols.push_back(std::move(partition_data_col));
    struct_cols.push_back(std::move(spec_id_col));

    DataTypes struct_types;
    struct_types.push_back(std::make_shared<DataTypeInt64>());
    struct_types.push_back(std::make_shared<DataTypeString>());
    struct_types.push_back(std::make_shared<DataTypeString>());
    struct_types.push_back(std::make_shared<DataTypeInt32>());

    // Standard field names are accepted even if order changes.
    Strings field_names = {"row_position", "file_path", "partition_data", "partition_spec_id"};
    auto struct_type = std::make_shared<DataTypeStruct>(struct_types, field_names);

    auto struct_col = ColumnStruct::create(std::move(struct_cols));
    block.insert(ColumnWithTypeAndName(std::move(struct_col), struct_type,
                                       doris::BeConsts::ICEBERG_ROWID_COL));

    std::map<std::string, IcebergFileDeletion> file_deletions;
    Status status = sink->_collect_position_deletes(block, file_deletions);
    ASSERT_TRUE(status.ok());

    ASSERT_EQ(1, file_deletions.size());
    const auto& file = file_deletions.at("file1.parquet");
    ASSERT_EQ(3, file.partition_spec_id);
    ASSERT_EQ("[\"p=1\"]", file.partition_data_json);
    ASSERT_EQ(1, file.rows_to_delete.cardinality());
    ASSERT_TRUE(file.rows_to_delete.contains(static_cast<uint64_t>(100)));
}

TEST_F(VIcebergDeleteSinkTest, TestCollectPositionDeletesRejectNonStandardFieldNames) {
    VExprContextSPtrs output_exprs;
    auto sink = std::make_shared<VIcebergDeleteSink>(_t_data_sink, output_exprs, nullptr, nullptr);

    Block block;

    auto row_pos_col = ColumnInt64::create();
    row_pos_col->insert_value(100);

    auto file_path_col = ColumnString::create();
    file_path_col->insert_data("file1.parquet", 13);

    auto partition_data_col = ColumnString::create();
    partition_data_col->insert_data("[\"p=1\"]", 7);

    auto spec_id_col = ColumnInt32::create();
    spec_id_col->insert_value(3);

    Columns struct_cols;
    struct_cols.push_back(std::move(row_pos_col));
    struct_cols.push_back(std::move(file_path_col));
    struct_cols.push_back(std::move(partition_data_col));
    struct_cols.push_back(std::move(spec_id_col));

    DataTypes struct_types;
    struct_types.push_back(std::make_shared<DataTypeInt64>());
    struct_types.push_back(std::make_shared<DataTypeString>());
    struct_types.push_back(std::make_shared<DataTypeString>());
    struct_types.push_back(std::make_shared<DataTypeInt32>());

    Strings field_names = {"pos", "file_path", "partition_data_json", "spec_id"};
    auto struct_type = std::make_shared<DataTypeStruct>(struct_types, field_names);

    auto struct_col = ColumnStruct::create(std::move(struct_cols));
    block.insert(ColumnWithTypeAndName(std::move(struct_col), struct_type,
                                       doris::BeConsts::ICEBERG_ROWID_COL));

    std::map<std::string, IcebergFileDeletion> file_deletions;
    Status status = sink->_collect_position_deletes(block, file_deletions);
    ASSERT_FALSE(status.ok());
}

TEST_F(VIcebergDeleteSinkTest, TestCollectPositionDeletesFallbackPartitionInfo) {
    TDataSink t_data_sink;
    t_data_sink.__set_type(TDataSinkType::ICEBERG_DELETE_SINK);

    TIcebergDeleteSink delete_sink;
    delete_sink.__set_db_name("test_db");
    delete_sink.__set_tb_name("test_table");
    delete_sink.__set_delete_type(TFileContent::POSITION_DELETES);
    delete_sink.__set_file_format(TFileFormatType::FORMAT_PARQUET);
    delete_sink.__set_compress_type(TFileCompressType::SNAPPYBLOCK);
    delete_sink.__set_output_path("/tmp/iceberg/test");
    delete_sink.__set_table_location("/tmp/iceberg/test_table");
    delete_sink.__set_partition_spec_id(11);
    delete_sink.__set_partition_data_json("[\"11\"]");

    t_data_sink.__set_iceberg_delete_sink(delete_sink);

    VExprContextSPtrs output_exprs;
    auto sink = std::make_shared<VIcebergDeleteSink>(t_data_sink, output_exprs, nullptr, nullptr);
    ObjectPool pool;
    ASSERT_TRUE(sink->init_properties(&pool).ok());

    Block block;

    auto file_path_col = ColumnString::create();
    file_path_col->insert_data("file1.parquet", 13);

    auto row_pos_col = ColumnInt64::create();
    row_pos_col->insert_value(100);

    Columns struct_cols;
    struct_cols.push_back(std::move(file_path_col));
    struct_cols.push_back(std::move(row_pos_col));

    auto struct_col = ColumnStruct::create(std::move(struct_cols));

    DataTypes struct_types;
    struct_types.push_back(std::make_shared<DataTypeString>());
    struct_types.push_back(std::make_shared<DataTypeInt64>());

    Strings field_names = {"file_path", "row_position"};
    auto struct_type = std::make_shared<DataTypeStruct>(struct_types, field_names);

    block.insert(ColumnWithTypeAndName(std::move(struct_col), struct_type,
                                       doris::BeConsts::ICEBERG_ROWID_COL));

    std::map<std::string, IcebergFileDeletion> file_deletions;
    Status status = sink->_collect_position_deletes(block, file_deletions);
    ASSERT_TRUE(status.ok());

    ASSERT_EQ(1, file_deletions.size());
    const auto& file = file_deletions.at("file1.parquet");
    ASSERT_EQ(11, file.partition_spec_id);
    ASSERT_EQ("[\"11\"]", file.partition_data_json);
    ASSERT_EQ(1, file.rows_to_delete.cardinality());
    ASSERT_TRUE(file.rows_to_delete.contains(static_cast<uint64_t>(100)));
}

TEST_F(VIcebergDeleteSinkTest, TestCollectPositionDeletesInvalidRowPosition) {
    VExprContextSPtrs output_exprs;
    auto sink = std::make_shared<VIcebergDeleteSink>(_t_data_sink, output_exprs, nullptr, nullptr);

    Block block;

    auto file_path_col = ColumnString::create();
    file_path_col->insert_data("file1.parquet", 13);

    auto row_pos_col = ColumnInt64::create();
    row_pos_col->insert_value(-1);

    Columns struct_cols;
    struct_cols.push_back(std::move(file_path_col));
    struct_cols.push_back(std::move(row_pos_col));

    auto struct_col = ColumnStruct::create(std::move(struct_cols));

    DataTypes struct_types;
    struct_types.push_back(std::make_shared<DataTypeString>());
    struct_types.push_back(std::make_shared<DataTypeInt64>());

    Strings field_names = {"file_path", "row_position"};
    auto struct_type = std::make_shared<DataTypeStruct>(struct_types, field_names);

    block.insert(ColumnWithTypeAndName(std::move(struct_col), struct_type,
                                       doris::BeConsts::ICEBERG_ROWID_COL));

    std::map<std::string, IcebergFileDeletion> file_deletions;
    Status status = sink->_collect_position_deletes(block, file_deletions);
    ASSERT_FALSE(status.ok());
}

TEST_F(VIcebergDeleteSinkTest, TestBuildPositionDeleteBlock) {
    VExprContextSPtrs output_exprs;
    auto sink = std::make_shared<VIcebergDeleteSink>(_t_data_sink, output_exprs, nullptr, nullptr);

    std::string file_path = "test_file.parquet";
    std::vector<int64_t> positions = {10, 20, 30, 40};

    Block output_block;
    Status status = sink->_build_position_delete_block(file_path, positions, output_block);
    ASSERT_TRUE(status.ok());

    // Verify block structure
    ASSERT_EQ(2, output_block.columns());
    ASSERT_EQ(4, output_block.rows());

    // Verify column names
    ASSERT_EQ("file_path", output_block.get_by_position(0).name);
    ASSERT_EQ("pos", output_block.get_by_position(1).name);

    // Verify file_path column
    auto file_path_column =
            check_and_get_column<ColumnString>(output_block.get_by_position(0).column.get());
    ASSERT_NE(nullptr, file_path_column);
    for (size_t i = 0; i < 4; i++) {
        ASSERT_EQ(file_path, file_path_column->get_data_at(i).to_string());
    }

    // Verify pos column
    auto pos_column =
            check_and_get_column<ColumnInt64>(output_block.get_by_position(1).column.get());
    ASSERT_NE(nullptr, pos_column);
    ASSERT_EQ(10, pos_column->get_element(0));
    ASSERT_EQ(20, pos_column->get_element(1));
    ASSERT_EQ(30, pos_column->get_element(2));
    ASSERT_EQ(40, pos_column->get_element(3));
}

TEST_F(VIcebergDeleteSinkTest, TestDeleteFileNames) {
    VExprContextSPtrs output_exprs;
    auto sink = std::make_shared<VIcebergDeleteSink>(_t_data_sink, output_exprs, nullptr, nullptr);
    ObjectPool pool;
    ASSERT_TRUE(sink->init_properties(&pool).ok());

    // Names are relative to the data location; the location supplies both forms of the directory.
    std::string delete_file_name = sink->_delete_file_name("data/file1.parquet");
    EXPECT_TRUE(delete_file_name.starts_with("delete_pos_")) << delete_file_name;
    EXPECT_TRUE(delete_file_name.ends_with(".snappy.parquet")) << delete_file_name;
    EXPECT_EQ(std::string::npos, delete_file_name.find('/'));
    EXPECT_NE(delete_file_name, sink->_delete_file_name("data/file1.parquet"));

    std::string puffin_file_name = sink->_puffin_file_name();
    EXPECT_TRUE(puffin_file_name.starts_with("delete_dv_")) << puffin_file_name;
    EXPECT_TRUE(puffin_file_name.ends_with(".puffin")) << puffin_file_name;
    EXPECT_EQ(std::string::npos, puffin_file_name.find('/'));
}

TEST_F(VIcebergDeleteSinkTest, TestInitPropertiesTakesBothFormsOfTheDataLocation) {
    // FE writes through the normalized output_path but the table records its own location.
    TDataSink t_data_sink = _t_data_sink;
    t_data_sink.iceberg_delete_sink.__set_output_path("s3://b/db/t/data");
    t_data_sink.iceberg_delete_sink.__set_table_location("oss://b/db/t/data/");
    VExprContextSPtrs output_exprs;
    auto sink = std::make_shared<VIcebergDeleteSink>(t_data_sink, output_exprs, nullptr, nullptr);
    ObjectPool pool;
    ASSERT_TRUE(sink->init_properties(&pool).ok());
    ASSERT_TRUE(sink->_output_location.has_value());
    EXPECT_EQ("s3://b/db/t/data/delete_dv_1.puffin",
              sink->_output_location->write_path("delete_dv_1.puffin"));
    EXPECT_EQ("oss://b/db/t/data/delete_dv_1.puffin",
              sink->_output_location->commit_path("delete_dv_1.puffin"));

    // Without the table's own form the commit could only record the s3:// address BE wrote.
    t_data_sink.iceberg_delete_sink.__isset.table_location = false;
    t_data_sink.iceberg_delete_sink.table_location.clear();
    auto no_table_location =
            std::make_shared<VIcebergDeleteSink>(t_data_sink, output_exprs, nullptr, nullptr);
    Status status = no_table_location->init_properties(&pool);
    EXPECT_TRUE(status.is<ErrorCode::INTERNAL_ERROR>()) << status;
    EXPECT_NE(std::string::npos, status.to_string().find("table_location"));

    t_data_sink.iceberg_delete_sink.__set_table_location("oss://b/db/t/data/");
    t_data_sink.iceberg_delete_sink.__isset.output_path = false;
    t_data_sink.iceberg_delete_sink.output_path.clear();
    auto no_output_path =
            std::make_shared<VIcebergDeleteSink>(t_data_sink, output_exprs, nullptr, nullptr);
    status = no_output_path->init_properties(&pool);
    EXPECT_TRUE(status.is<ErrorCode::INTERNAL_ERROR>()) << status;
    EXPECT_NE(std::string::npos, status.to_string().find("output_path"));
}

TEST_F(VIcebergDeleteSinkTest, TestUnsupportedDeleteType) {
    // Create a TDataSink for an unsupported delete type
    TDataSink t_eq_delete_sink;
    t_eq_delete_sink.__set_type(TDataSinkType::ICEBERG_DELETE_SINK);

    TIcebergDeleteSink delete_sink;
    delete_sink.__set_db_name("test_db");
    delete_sink.__set_tb_name("test_table");
    delete_sink.__set_delete_type(TFileContent::EQUALITY_DELETES);
    delete_sink.__set_file_format(TFileFormatType::FORMAT_PARQUET);
    delete_sink.__set_compress_type(TFileCompressType::SNAPPYBLOCK);
    delete_sink.__set_output_path("/tmp/iceberg/test");

    std::map<std::string, std::string> hadoop_conf;
    delete_sink.__set_hadoop_config(hadoop_conf);

    t_eq_delete_sink.__set_iceberg_delete_sink(delete_sink);

    VExprContextSPtrs output_exprs;
    auto sink =
            std::make_shared<VIcebergDeleteSink>(t_eq_delete_sink, output_exprs, nullptr, nullptr);

    ObjectPool pool;
    Status status = sink->init_properties(&pool);
    ASSERT_FALSE(status.ok());
}

TEST_F(VIcebergDeleteSinkTest, TestValidateDeletionVectorContentSize) {
    constexpr size_t max_bitmap_size = static_cast<size_t>(MAX_ICEBERG_DELETION_VECTOR_BYTES) -
                                       ICEBERG_DELETION_VECTOR_BLOB_OVERHEAD_BYTES;
    int64_t content_size = 0;
    ASSERT_TRUE(
            calculate_iceberg_deletion_vector_content_size(max_bitmap_size, &content_size).ok());
    ASSERT_EQ(MAX_ICEBERG_DELETION_VECTOR_BYTES, content_size);

    const auto unsupported_status =
            calculate_iceberg_deletion_vector_content_size(max_bitmap_size + 1, &content_size);
    ASSERT_TRUE(unsupported_status.is<ErrorCode::NOT_IMPLEMENTED_ERROR>()) << unsupported_status;
}

TEST_F(VIcebergDeleteSinkTest, TestWritePositionDeletesCommitsTableLocation) {
    // The Parquet writer's dictionary encoder allocates from ExecEnv's Arrow pool, which this
    // fixture does not otherwise initialize.
    auto* env = ExecEnv::GetInstance();
    auto* previous_pool = env->_arrow_memory_pool;
    env->_arrow_memory_pool = arrow::default_memory_pool();
    Defer restore_pool([&] { env->_arrow_memory_pool = previous_pool; });

    const doris::test::ScopedTempDirectory scoped_temp_dir("viceberg_delete_sink_test");
    std::filesystem::path temp_dir =
            scoped_temp_dir.path() / ("iceberg_delete_sink_test_" + generate_uuid_string());
    ASSERT_TRUE(std::filesystem::create_directories(temp_dir));

    // Write locally, but record the table's original URI in the commit metadata.
    const std::string table_location = "oss://bucket/warehouse/table/data/";
    const std::string data_file_path = table_location + "file1.parquet";
    TDataSink t_data_sink = build_local_delete_sink(temp_dir.string(), 2);
    t_data_sink.iceberg_delete_sink.__set_table_location(table_location);
    RuntimeState state;
    VExprContextSPtrs output_exprs;
    auto sink = std::make_shared<VIcebergDeleteSink>(t_data_sink, output_exprs, nullptr, nullptr);
    ObjectPool pool;
    ASSERT_TRUE(sink->init_properties(&pool).ok());
    sink->_state = &state;

    std::map<std::string, IcebergFileDeletion> file_deletions;
    auto [it, inserted] =
            file_deletions.emplace(data_file_path, IcebergFileDeletion(1, "[\"p=1\"]"));
    ASSERT_TRUE(inserted);
    it->second.rows_to_delete.add(uint32_t {10});
    it->second.rows_to_delete.add(uint32_t {20});

    const auto status = sink->_write_position_delete_files(file_deletions);
    ASSERT_TRUE(status.ok()) << status;
    ASSERT_EQ(1, sink->_commit_data_list.size());
    ASSERT_EQ(1, sink->_created_files.size());
    ASSERT_EQ(1, sink->_delete_file_count);

    const std::filesystem::path write_path = sink->_created_files[0].second;
    ASSERT_EQ(temp_dir, write_path.parent_path());
    ASSERT_TRUE(std::filesystem::exists(write_path));
    const auto& commit_data = sink->_commit_data_list[0];
    EXPECT_EQ(table_location + write_path.filename().string(), commit_data.file_path);
    EXPECT_EQ(data_file_path, commit_data.referenced_data_file_path);
    EXPECT_EQ(TFileContent::POSITION_DELETES, commit_data.file_content);
    EXPECT_EQ(2, commit_data.row_count);
    EXPECT_EQ(2, commit_data.affected_rows);
    EXPECT_EQ(1, commit_data.partition_spec_id);
    EXPECT_EQ("[\"p=1\"]", commit_data.partition_data_json);
    EXPECT_EQ(std::filesystem::file_size(write_path), commit_data.file_size);

    // The referenced data-file URI inside the position-delete file must stay unchanged too.
    auto input = arrow::io::ReadableFile::Open(write_path.string());
    ASSERT_TRUE(input.ok()) << input.status();
    auto reader = ::parquet::arrow::OpenFile(*input, arrow::default_memory_pool());
    ASSERT_TRUE(reader.ok()) << reader.status();
    auto table = (*reader)->ReadTable();
    ASSERT_TRUE(table.ok()) << table.status();
    ASSERT_EQ(2, (*table)->num_rows());
    ASSERT_EQ(2, (*table)->num_columns());
    for (int64_t row = 0; row < 2; ++row) {
        auto file_path = (*table)->column(0)->GetScalar(row);
        ASSERT_TRUE(file_path.ok()) << file_path.status();
        EXPECT_EQ(data_file_path, (*file_path)->ToString());
        auto position = (*table)->column(1)->GetScalar(row);
        ASSERT_TRUE(position.ok()) << position.status();
        EXPECT_EQ(std::to_string((row + 1) * 10), (*position)->ToString());
    }

    std::filesystem::remove_all(temp_dir);
}

TEST_F(VIcebergDeleteSinkTest, RewriteAvroPositionDeletesIntoDeletionVector) {
    doris::test::ScopedTempDirectory temp("iceberg_avro_delete_rewrite");
    const std::string data_file = "s3://bucket/table/data/target.parquet";
    const auto schema = ::avro::compileJsonSchemaFromString(
            R"({"type":"record","name":"position_delete","fields":[
                {"name":"file_path","type":"string","field-id":2147483546},
                {"name":"pos","type":"long","field-id":2147483545}]})");
    for (auto codec : {::avro::NULL_CODEC, ::avro::DEFLATE_CODEC, ::avro::SNAPPY_CODEC}) {
        const auto delete_path = (temp.path() / "old-deletes.avro").string();
        {
            ::avro::DataFileWriter<::avro::GenericDatum> writer(delete_path.c_str(), schema, 32,
                                                                codec);
            ::avro::GenericDatum datum(schema);
            auto& record = datum.value<::avro::GenericRecord>();
            for (const auto& [path, pos] : std::vector<std::pair<std::string, int64_t>> {
                         {data_file, 2},
                         {data_file, 7},
                         {"s3://bucket/table/data/other.parquet", 99}}) {
                record.fieldAt(0).value<std::string>() = path;
                record.fieldAt(1).value<int64_t>() = pos;
                writer.write(datum);
            }
            writer.close();
        }
        TIcebergDeleteFileDesc previous_delete;
        previous_delete.__set_path(delete_path);
        previous_delete.__set_file_format(TFileFormatType::FORMAT_AVRO);
        previous_delete.__set_file_size(std::filesystem::file_size(delete_path));
        TIcebergRewritableDeleteFileSet previous_set;
        previous_set.__set_referenced_data_file_path(data_file);
        previous_set.__set_delete_files({previous_delete});
        auto t_sink = build_local_delete_sink(temp.path().string(), 3);
        t_sink.iceberg_delete_sink.__set_rewritable_delete_file_sets({previous_set});
        VExprContextSPtrs output_exprs;
        auto sink = std::make_shared<VIcebergDeleteSink>(t_sink, output_exprs, nullptr, nullptr);
        ObjectPool pool;
        ASSERT_TRUE(sink->init_properties(&pool).ok());
        RuntimeState state {TQueryOptions(), TQueryGlobals()};
        sink->_state = &state;
        std::map<std::string, IcebergFileDeletion> deletions;
        auto& deletion = deletions.try_emplace(data_file, 0, "").first->second;
        deletion.rows_to_delete.add(uint64_t(7));
        deletion.rows_to_delete.add(uint64_t(11));

        // A v3 rewrite must carry old positions forward and filter shared delete files by data path.
        const auto status = sink->_write_deletion_vector_files(deletions);
        ASSERT_TRUE(status.ok()) << status;
        ASSERT_EQ(sink->_commit_data_list.size(), 1);
        ASSERT_EQ(sink->_created_files.size(), 1);
        const auto& commit = sink->_commit_data_list.front();
        EXPECT_EQ(commit.file_content, TFileContent::DELETION_VECTOR);
        EXPECT_EQ(commit.referenced_data_file_path, data_file);
        EXPECT_EQ(commit.row_count, 3);
        EXPECT_EQ(commit.affected_rows, 2);
        std::ifstream input(sink->_created_files.front().second, std::ios::binary);
        ASSERT_TRUE(input.good());
        const std::string bytes((std::istreambuf_iterator<char>(input)),
                                std::istreambuf_iterator<char>());
        ASSERT_GE(commit.content_offset, 0);
        ASSERT_GT(commit.content_size_in_bytes, 0);
        ASSERT_LE(commit.content_offset + commit.content_size_in_bytes, bytes.size());
        DeletionVector actual;
        ASSERT_TRUE(decode_iceberg_deletion_vector_buffer(bytes.data() + commit.content_offset,
                                                          commit.content_size_in_bytes, &actual)
                            .ok());
        EXPECT_EQ(actual.cardinality(), 3);
        EXPECT_TRUE(actual.contains(uint64_t(2)));
        EXPECT_TRUE(actual.contains(uint64_t(7)));
        EXPECT_TRUE(actual.contains(uint64_t(11)));
        EXPECT_FALSE(actual.contains(uint64_t(99)));
    }
}

TEST_F(VIcebergDeleteSinkTest, TestWriteDeletionVectorsToSingleSharedPuffin) {
    const doris::test::ScopedTempDirectory scoped_temp_dir("viceberg_delete_sink_test");
    std::filesystem::path temp_dir =
            scoped_temp_dir.path() / ("iceberg_delete_sink_test_" + generate_uuid_string());
    ASSERT_TRUE(std::filesystem::create_directories(temp_dir));

    const std::string table_location =
            "abfss://container@account.dfs.core.windows.net/warehouse/table/data";
    const std::string first_data_file = table_location + "/file1.parquet";
    const std::string second_data_file = table_location + "/file2.parquet";
    TDataSink t_data_sink = build_local_delete_sink(temp_dir.string() + "/", 3);
    t_data_sink.iceberg_delete_sink.__set_table_location(table_location);
    VExprContextSPtrs output_exprs;
    auto sink = std::make_shared<VIcebergDeleteSink>(t_data_sink, output_exprs, nullptr, nullptr);
    ObjectPool pool;
    ASSERT_TRUE(sink->init_properties(&pool).ok());

    std::map<std::string, IcebergFileDeletion> file_deletions;
    auto [file1_it, file1_inserted] =
            file_deletions.emplace(first_data_file, IcebergFileDeletion(1, "[\"p=1\"]"));
    ASSERT_TRUE(file1_inserted);
    file1_it->second.rows_to_delete.add((uint32_t)10);
    file1_it->second.rows_to_delete.add((uint32_t)20);

    auto [file2_it, file2_inserted] =
            file_deletions.emplace(second_data_file, IcebergFileDeletion(2, "[\"p=2\"]"));
    ASSERT_TRUE(file2_inserted);
    file2_it->second.rows_to_delete.add((uint32_t)30);

    const auto status = sink->_write_deletion_vector_files(file_deletions);
    ASSERT_TRUE(status.ok()) << status;
    ASSERT_EQ(2, sink->_commit_data_list.size());
    ASSERT_EQ(2, sink->_delete_file_count);
    ASSERT_EQ(1, sink->_created_files.size());

    const std::filesystem::path write_path = sink->_created_files[0].second;
    ASSERT_EQ(temp_dir, write_path.parent_path());
    ASSERT_TRUE(std::filesystem::exists(write_path));

    const auto& first_commit = sink->_commit_data_list[0];
    const auto& second_commit = sink->_commit_data_list[1];
    EXPECT_EQ(table_location + "/" + write_path.filename().string(), first_commit.file_path);
    ASSERT_EQ(first_commit.file_path, second_commit.file_path);
    EXPECT_EQ(first_data_file, first_commit.referenced_data_file_path);
    EXPECT_EQ(second_data_file, second_commit.referenced_data_file_path);
    EXPECT_EQ(TFileContent::DELETION_VECTOR, first_commit.file_content);
    EXPECT_EQ(TFileContent::DELETION_VECTOR, second_commit.file_content);
    EXPECT_EQ(1, first_commit.partition_spec_id);
    EXPECT_EQ(2, second_commit.partition_spec_id);
    EXPECT_EQ("[\"p=1\"]", first_commit.partition_data_json);
    EXPECT_EQ("[\"p=2\"]", second_commit.partition_data_json);
    ASSERT_EQ(first_commit.file_size, second_commit.file_size);
    ASSERT_LT(first_commit.content_offset, second_commit.content_offset);

    size_t puffin_file_count = 0;
    for (const auto& entry : std::filesystem::directory_iterator(temp_dir)) {
        if (entry.path().extension() == ".puffin") {
            ++puffin_file_count;
        }
    }
    ASSERT_EQ(1, puffin_file_count);

    std::ifstream input(write_path, std::ios::binary);
    ASSERT_TRUE(input.good());
    std::string file_bytes((std::istreambuf_iterator<char>(input)),
                           std::istreambuf_iterator<char>());
    ASSERT_EQ(static_cast<size_t>(first_commit.file_size), file_bytes.size());
    ASSERT_GE(file_bytes.size(), 16);
    ASSERT_EQ("PFA1", std::string(file_bytes.data(), 4));
    ASSERT_EQ("PFA1", std::string(file_bytes.data() + file_bytes.size() - 4, 4));

    uint32_t footer_size = LittleEndian::Load32(file_bytes.data() + file_bytes.size() - 12);
    size_t footer_start = file_bytes.size() - 12 - footer_size;
    std::string footer_json = file_bytes.substr(footer_start, footer_size);

    rapidjson::Document footer_doc;
    footer_doc.Parse(footer_json.c_str(), footer_json.size());
    ASSERT_FALSE(footer_doc.HasParseError());
    ASSERT_TRUE(footer_doc.HasMember("blobs"));
    ASSERT_TRUE(footer_doc["blobs"].IsArray());
    ASSERT_EQ(2u, footer_doc["blobs"].Size());

    std::map<std::string, const TIcebergCommitData*> commit_data_by_file;
    commit_data_by_file.emplace(first_commit.referenced_data_file_path, &first_commit);
    commit_data_by_file.emplace(second_commit.referenced_data_file_path, &second_commit);

    for (const auto& blob : footer_doc["blobs"].GetArray()) {
        ASSERT_TRUE(blob.IsObject());
        ASSERT_TRUE(blob.HasMember("properties"));
        ASSERT_TRUE(blob["properties"].IsObject());
        const auto& properties = blob["properties"];
        ASSERT_TRUE(properties.HasMember("referenced-data-file"));
        ASSERT_TRUE(properties.HasMember("cardinality"));

        std::string referenced_data_file = properties["referenced-data-file"].GetString();
        auto commit_it = commit_data_by_file.find(referenced_data_file);
        ASSERT_NE(commit_data_by_file.end(), commit_it);

        const auto* commit_data = commit_it->second;
        ASSERT_EQ(commit_data->content_offset, blob["offset"].GetInt64());
        ASSERT_EQ(commit_data->content_size_in_bytes, blob["length"].GetInt64());
        ASSERT_EQ(std::to_string(commit_data->row_count), properties["cardinality"].GetString());
    }

    std::filesystem::remove_all(temp_dir);
}

TEST_F(VIcebergDeleteSinkTest, TestCloseDeleteOnlyRowsAttachToSingleCommitItem) {
    for (const auto delete_only_rows :
         {std::optional<int64_t> {}, std::optional<int64_t> {0}, std::optional<int64_t> {1}}) {
        SCOPED_TRACE(delete_only_rows.has_value() ? std::to_string(*delete_only_rows)
                                                  : "ordinary DELETE");
        std::filesystem::path temp_dir = std::filesystem::temp_directory_path() /
                                         ("iceberg_delete_sink_test_" + generate_uuid_string());
        ASSERT_TRUE(std::filesystem::create_directories(temp_dir));

        TDataSink t_data_sink = build_local_delete_sink(temp_dir.string(), 3);
        VExprContextSPtrs output_exprs;
        auto sink =
                std::make_shared<VIcebergDeleteSink>(t_data_sink, output_exprs, nullptr, nullptr);
        ObjectPool pool;
        ASSERT_TRUE(sink->init_properties(&pool).ok());

        std::map<std::string, IcebergFileDeletion> file_deletions;
        auto [file1_it, file1_inserted] =
                file_deletions.emplace("file1.parquet", IcebergFileDeletion(1, "[\"p=1\"]"));
        ASSERT_TRUE(file1_inserted);
        file1_it->second.rows_to_delete.add(static_cast<uint32_t>(10));
        auto [file2_it, file2_inserted] =
                file_deletions.emplace("file2.parquet", IcebergFileDeletion(2, "[\"p=2\"]"));
        ASSERT_TRUE(file2_inserted);
        file2_it->second.rows_to_delete.add(static_cast<uint32_t>(30));

        sink->_file_deletions = std::move(file_deletions);
        // MERGE defers cleanup until both inner writers close; no RuntimeState is needed to inspect
        // the generated commit items before ownership transfers to the outer writer.
        sink->defer_file_cleanup_until_outer_close();
        if (delete_only_rows.has_value()) {
            ASSERT_TRUE(sink->close(Status::OK(), delete_only_rows).ok());
        } else {
            AsyncResultWriter& writer = *sink;
            ASSERT_TRUE(writer.close(Status::OK()).ok());
        }
        ASSERT_EQ(2, sink->_commit_data_list.size());
        EXPECT_EQ(delete_only_rows.has_value(),
                  sink->_commit_data_list.front().__isset.delete_only_rows);
        if (delete_only_rows.has_value()) {
            EXPECT_EQ(*delete_only_rows, sink->_commit_data_list.front().delete_only_rows);
        }

        // The sink-wide action count belongs to one item, not every physical delete file.
        EXPECT_FALSE(sink->_commit_data_list.back().__isset.delete_only_rows);

        std::filesystem::remove_all(temp_dir);
    }
}

} // namespace doris
