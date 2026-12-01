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

#include "information_schema/schema_table_stream_consumption_scanner.h"

#include <gen_cpp/FrontendService_types.h>
#include <gen_cpp/Status_types.h>
#include <gtest/gtest.h>

#include <string>
#include <vector>

#include "common/object_pool.h"
#include "core/block/block.h"
#include "core/data_type/define_primitive_type.h"
#include "testutil/mock/mock_runtime_state.h"

namespace doris {
namespace {

TRow make_legacy_row(const std::string& db, const std::string& stream, int64_t stream_id,
                     const std::string& unit, const std::string& status, const std::string& lag,
                     int64_t last_time) {
    std::vector<TCell> cells(7);
    cells[0].__set_stringVal(db);
    cells[1].__set_stringVal(stream);
    cells[2].__set_longVal(stream_id);
    cells[3].__set_stringVal(unit);
    cells[4].__set_stringVal(status);
    cells[5].__set_stringVal(lag);
    cells[6].__set_longVal(last_time);
    TRow row;
    row.__set_column_value(cells);
    return row;
}

TRow make_full_row(const std::string& db, const std::string& stream, int64_t stream_id,
                   const std::string& unit, const std::string& status, const std::string& lag,
                   int64_t last_time, double pending_age, int32_t can_resume,
                   const std::string& reason) {
    TRow row = make_legacy_row(db, stream, stream_id, unit, status, lag, last_time);
    TCell c7;
    c7.__set_doubleVal(pending_age);
    TCell c8;
    c8.__set_intVal(can_resume);
    TCell c9;
    c9.__set_stringVal(reason);
    row.column_value.push_back(c7);
    row.column_value.push_back(c8);
    row.column_value.push_back(c9);
    return row;
}

} // namespace

TEST(SchemaTableStreamConsumptionScannerTest, column_descriptors_match_schema) {
    SchemaTableStreamConsumptionScanner scanner;
    const auto& cols = scanner.get_column_desc();
    ASSERT_EQ(10, cols.size());
    EXPECT_STREQ("DB_NAME", cols[0].name);
    EXPECT_EQ(TYPE_VARCHAR, cols[0].type);
    EXPECT_STREQ("STREAM_ID", cols[2].name);
    EXPECT_EQ(TYPE_BIGINT, cols[2].type);
    EXPECT_STREQ("LAST_CONSUMPTION_TIME", cols[6].name);
    EXPECT_EQ(TYPE_BIGINT, cols[6].type);
    EXPECT_STREQ("PENDING_AGE_SECONDS", cols[7].name);
    EXPECT_EQ(TYPE_DOUBLE, cols[7].type);
    EXPECT_TRUE(cols[7].is_null);
    EXPECT_STREQ("CAN_RESUME", cols[8].name);
    EXPECT_EQ(TYPE_INT, cols[8].type);
    EXPECT_TRUE(cols[8].is_null);
    EXPECT_STREQ("UNRESUMABLE_REASON", cols[9].name);
    EXPECT_EQ(TYPE_VARCHAR, cols[9].type);
    EXPECT_TRUE(cols[9].is_null);
}

TEST(SchemaTableStreamConsumptionScannerTest, forwards_frontend_conjuncts_and_legacy_column_count) {
    const std::string frontend_conjuncts = R"([{"column":"UNIT","value":"p1"}])";
    MockRuntimeState state;
    SchemaScannerParam param;
    param.common_param->frontend_conjuncts = &frontend_conjuncts;
    ObjectPool pool;

    SchemaTableStreamConsumptionScanner scanner;
    ASSERT_TRUE(scanner.init(&state, &param, &pool).ok());

    TFetchSchemaTableDataRequest request = scanner._build_fetch_request();
    EXPECT_EQ(TSchemaTableName::TABLE_STREAM_CONSUMPTION, request.schema_table_name);
    ASSERT_TRUE(request.__isset.schema_table_params);
    ASSERT_TRUE(request.schema_table_params.__isset.columns_name);
    EXPECT_EQ(10, request.schema_table_params.columns_name.size());
    EXPECT_EQ("PENDING_AGE_SECONDS", request.schema_table_params.columns_name[7]);
    EXPECT_EQ("CAN_RESUME", request.schema_table_params.columns_name[8]);
    EXPECT_EQ("UNRESUMABLE_REASON", request.schema_table_params.columns_name[9]);
    ASSERT_TRUE(request.schema_table_params.__isset.frontend_conjuncts);
    EXPECT_EQ(frontend_conjuncts, request.schema_table_params.frontend_conjuncts);

    TFetchSchemaTableDataRequest legacy_request = scanner._build_fetch_request(7);
    ASSERT_TRUE(legacy_request.schema_table_params.__isset.columns_name);
    EXPECT_EQ(7, legacy_request.schema_table_params.columns_name.size());
    EXPECT_EQ("LAST_CONSUMPTION_TIME", legacy_request.schema_table_params.columns_name[6]);
}

TEST(SchemaTableStreamConsumptionScannerTest, decodes_full_10_column_and_legacy_7_column_rows) {
    MockRuntimeState state;
    SchemaScannerParam param;
    ObjectPool pool;
    SchemaTableStreamConsumptionScanner scanner;
    ASSERT_TRUE(scanner.init(&state, &param, &pool).ok());

    // 10-column response including unknown (-1.0 / -1) and empty reason.
    TFetchSchemaTableDataResult full_result;
    full_result.status.__set_status_code(TStatusCode::OK);
    full_result.__set_data_batch({
            make_full_row("db1", "s1", 101, "p1", "100", "30", 999, 12.5, 0, "TTL_EXPIRED"),
            make_full_row("db1", "s2", 102, "p2", "N/A", "0", -1, -1.0, -1, ""),
    });
    ASSERT_TRUE(scanner._process_table_stream_consumption_result(full_result).ok());
    ASSERT_NE(nullptr, scanner._table_stream_consumption_block);
    ASSERT_EQ(2, scanner._table_stream_consumption_block->rows());
    EXPECT_DOUBLE_EQ(12.5, (*scanner._table_stream_consumption_block->get_by_position(7).column)[0]
                                   .get<TYPE_DOUBLE>());
    EXPECT_EQ(0, (*scanner._table_stream_consumption_block->get_by_position(8).column)[0]
                         .get<TYPE_INT>());
    EXPECT_EQ("TTL_EXPIRED",
              (*scanner._table_stream_consumption_block->get_by_position(9).column)[0]
                      .get<TYPE_VARCHAR>());
    EXPECT_DOUBLE_EQ(-1.0, (*scanner._table_stream_consumption_block->get_by_position(7).column)[1]
                                   .get<TYPE_DOUBLE>());
    EXPECT_EQ(-1, (*scanner._table_stream_consumption_block->get_by_position(8).column)[1]
                          .get<TYPE_INT>());
    EXPECT_EQ("", (*scanner._table_stream_consumption_block->get_by_position(9).column)[1]
                          .get<TYPE_VARCHAR>());

    // Legacy 7-column FE response fills trailing 3 columns with NULL defaults.
    TFetchSchemaTableDataResult legacy_result;
    legacy_result.status.__set_status_code(TStatusCode::OK);
    legacy_result.__set_data_batch({make_legacy_row("db1", "s1", 101, "p1", "100", "0", 999)});
    ASSERT_TRUE(scanner._process_table_stream_consumption_result(legacy_result).ok());
    ASSERT_EQ(1, scanner._table_stream_consumption_block->rows());
    EXPECT_TRUE(scanner._table_stream_consumption_block->get_by_position(7).column->is_null_at(0));
    EXPECT_TRUE(scanner._table_stream_consumption_block->get_by_position(8).column->is_null_at(0));
    EXPECT_TRUE(scanner._table_stream_consumption_block->get_by_position(9).column->is_null_at(0));

    // Unexpected column count (e.g. 8) or inconsistent row lengths are rejected.
    TFetchSchemaTableDataResult bad_size_result;
    bad_size_result.status.__set_status_code(TStatusCode::OK);
    TRow eight_col_row = make_legacy_row("db1", "s1", 101, "p1", "100", "0", 999);
    TCell extra;
    extra.__set_doubleVal(1.0);
    eight_col_row.column_value.push_back(extra);
    bad_size_result.__set_data_batch({eight_col_row});
    EXPECT_TRUE(scanner._process_table_stream_consumption_result(bad_size_result)
                        .is<ErrorCode::INTERNAL_ERROR>());

    TFetchSchemaTableDataResult inconsistent_rows;
    inconsistent_rows.status.__set_status_code(TStatusCode::OK);
    inconsistent_rows.__set_data_batch({
            make_full_row("db1", "s1", 101, "p1", "100", "0", 999, 0.0, 1, ""),
            make_legacy_row("db1", "s2", 102, "p2", "100", "0", 999),
    });
    EXPECT_TRUE(scanner._process_table_stream_consumption_result(inconsistent_rows)
                        .is<ErrorCode::INTERNAL_ERROR>());
}

} // namespace doris
