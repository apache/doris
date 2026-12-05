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
                   int64_t last_time, double pending_age, int64_t can_resume,
                   const std::string& reason) {
    TRow row = make_legacy_row(db, stream, stream_id, unit, status, lag, last_time);
    TCell c7;
    c7.__set_doubleVal(pending_age);
    TCell c8;
    c8.__set_longVal(can_resume);
    TCell c9;
    c9.__set_stringVal(reason);
    row.column_value.push_back(c7);
    row.column_value.push_back(c8);
    row.column_value.push_back(c9);
    return row;
}

std::unique_ptr<Block> create_output_block(SchemaTableStreamConsumptionScanner* scanner) {
    auto block = Block::create_unique();
    scanner->_init_block(block.get());
    return block;
}

} // namespace

TEST(SchemaTableStreamConsumptionScannerTest, column_descriptors_match_schema) {
    SchemaTableStreamConsumptionScanner scanner;
    const auto& cols = scanner.get_column_desc();
    ASSERT_EQ(10, cols.size());
    EXPECT_STREQ("DB_NAME", cols[0].name);
    EXPECT_EQ(TYPE_VARCHAR, cols[0].type);
    EXPECT_STREQ("STREAM_NAME", cols[1].name);
    EXPECT_EQ(TYPE_VARCHAR, cols[1].type);
    EXPECT_STREQ("STREAM_ID", cols[2].name);
    EXPECT_EQ(TYPE_BIGINT, cols[2].type);
    EXPECT_STREQ("UNIT", cols[3].name);
    EXPECT_EQ(TYPE_VARCHAR, cols[3].type);
    EXPECT_STREQ("CONSUMPTION_STATUS", cols[4].name);
    EXPECT_EQ(TYPE_VARCHAR, cols[4].type);
    EXPECT_STREQ("LAG", cols[5].name);
    EXPECT_EQ(TYPE_VARCHAR, cols[5].type);
    EXPECT_STREQ("LAST_CONSUMPTION_TIME", cols[6].name);
    EXPECT_EQ(TYPE_BIGINT, cols[6].type);
    EXPECT_STREQ("PENDING_AGE_SECONDS", cols[7].name);
    EXPECT_EQ(TYPE_DOUBLE, cols[7].type);
    EXPECT_TRUE(cols[7].is_null);
    EXPECT_STREQ("CAN_RESUME", cols[8].name);
    EXPECT_EQ(TYPE_BIGINT, cols[8].type);
    EXPECT_TRUE(cols[8].is_null);
    EXPECT_STREQ("UNRESUMABLE_REASON", cols[9].name);
    EXPECT_EQ(TYPE_VARCHAR, cols[9].type);
    EXPECT_TRUE(cols[9].is_null);
}

TEST(SchemaTableStreamConsumptionScannerTest,
     fetch_request_respects_required_columns_and_conjuncts) {
    const std::string frontend_conjuncts = R"([{"column":"UNIT","value":"p1"}])";
    MockRuntimeState state;
    SchemaScannerParam param;
    param.common_param->frontend_conjuncts = &frontend_conjuncts;
    ObjectPool pool;

    // 1. Empty required_columns (e.g. COUNT(*)) omits columns_name for legacy FE compatibility.
    SchemaTableStreamConsumptionScanner scanner;
    ASSERT_TRUE(scanner.init(&state, &param, &pool).ok());
    TFetchSchemaTableDataRequest empty_req = scanner._build_fetch_request();
    EXPECT_EQ(TSchemaTableName::TABLE_STREAM_CONSUMPTION, empty_req.schema_table_name);
    ASSERT_TRUE(empty_req.__isset.schema_table_params);
    EXPECT_FALSE(empty_req.schema_table_params.__isset.columns_name);
    ASSERT_TRUE(empty_req.schema_table_params.__isset.frontend_conjuncts);
    EXPECT_EQ(frontend_conjuncts, empty_req.schema_table_params.frontend_conjuncts);

    // 2. Legacy-only required_columns omits columns_name so BE-before-FE upgrades work in 1 RPC.
    param.common_param->required_columns = {"DB_NAME", "STREAM_NAME", "LAG"};
    TFetchSchemaTableDataRequest legacy_req = scanner._build_fetch_request();
    EXPECT_FALSE(legacy_req.schema_table_params.__isset.columns_name);

    // 3. Requesting any monitoring column sets all 10 column names.
    param.common_param->required_columns = {"STREAM_NAME", "CAN_RESUME"};
    TFetchSchemaTableDataRequest mon_req = scanner._build_fetch_request();
    ASSERT_TRUE(mon_req.schema_table_params.__isset.columns_name);
    EXPECT_EQ(10, mon_req.schema_table_params.columns_name.size());
    EXPECT_EQ("PENDING_AGE_SECONDS", mon_req.schema_table_params.columns_name[7]);
    EXPECT_EQ("CAN_RESUME", mon_req.schema_table_params.columns_name[8]);
    EXPECT_EQ("UNRESUMABLE_REASON", mon_req.schema_table_params.columns_name[9]);
}

TEST(SchemaTableStreamConsumptionScannerTest, decodes_full_10_column_and_legacy_7_column_rows) {
    MockRuntimeState state;
    SchemaScannerParam param;
    param.common_param->required_columns = {"DB_NAME", "STREAM_NAME", "CAN_RESUME"};
    ObjectPool pool;
    SchemaTableStreamConsumptionScanner scanner;
    ASSERT_TRUE(scanner.init(&state, &param, &pool).ok());

    // 10-column response including columns 0..9, unknown (-1.0 / -1), and empty reason.
    TFetchSchemaTableDataResult full_result;
    full_result.status.__set_status_code(TStatusCode::OK);
    full_result.__set_data_batch({
            make_full_row("db1", "s1", 101, "p1", "100", "30", 999, 12.5, 0, "TTL_EXPIRED"),
            make_full_row("db1", "s2", 102, "p2", "N/A", "0", -1, -1.0, -1, ""),
    });
    ASSERT_TRUE(scanner._process_table_stream_consumption_result(full_result).ok());
    ASSERT_NE(nullptr, scanner._table_stream_consumption_block);
    ASSERT_EQ(2, scanner._table_stream_consumption_block->rows());
    EXPECT_EQ("db1", (*scanner._table_stream_consumption_block->get_by_position(0).column)[0]
                             .get<TYPE_VARCHAR>());
    EXPECT_EQ("s1", (*scanner._table_stream_consumption_block->get_by_position(1).column)[0]
                            .get<TYPE_VARCHAR>());
    EXPECT_EQ(101, (*scanner._table_stream_consumption_block->get_by_position(2).column)[0]
                           .get<TYPE_BIGINT>());
    EXPECT_EQ("p1", (*scanner._table_stream_consumption_block->get_by_position(3).column)[0]
                            .get<TYPE_VARCHAR>());
    EXPECT_EQ("100", (*scanner._table_stream_consumption_block->get_by_position(4).column)[0]
                             .get<TYPE_VARCHAR>());
    EXPECT_EQ("30", (*scanner._table_stream_consumption_block->get_by_position(5).column)[0]
                            .get<TYPE_VARCHAR>());
    EXPECT_EQ(999, (*scanner._table_stream_consumption_block->get_by_position(6).column)[0]
                           .get<TYPE_BIGINT>());
    EXPECT_DOUBLE_EQ(12.5, (*scanner._table_stream_consumption_block->get_by_position(7).column)[0]
                                   .get<TYPE_DOUBLE>());
    EXPECT_EQ(0, (*scanner._table_stream_consumption_block->get_by_position(8).column)[0]
                         .get<TYPE_BIGINT>());
    EXPECT_EQ("TTL_EXPIRED",
              (*scanner._table_stream_consumption_block->get_by_position(9).column)[0]
                      .get<TYPE_VARCHAR>());
    EXPECT_DOUBLE_EQ(-1.0, (*scanner._table_stream_consumption_block->get_by_position(7).column)[1]
                                   .get<TYPE_DOUBLE>());
    EXPECT_EQ(-1, (*scanner._table_stream_consumption_block->get_by_position(8).column)[1]
                          .get<TYPE_BIGINT>());
    EXPECT_EQ("", (*scanner._table_stream_consumption_block->get_by_position(9).column)[1]
                          .get<TYPE_VARCHAR>());

    // When monitoring columns ARE required, a 7-column FE response must be rejected (no silent NULL padding).
    TFetchSchemaTableDataResult legacy_result;
    legacy_result.status.__set_status_code(TStatusCode::OK);
    legacy_result.__set_data_batch({make_legacy_row("db1", "s1", 101, "p1", "100", "0", 999)});
    EXPECT_TRUE(scanner._process_table_stream_consumption_result(legacy_result)
                        .is<ErrorCode::INTERNAL_ERROR>());

    // When only legacy columns are required, a 7-column FE response succeeds, NULL-pads columns 7..9,
    // and transfers cleanly through get_next_block_internal() into an initialized output block.
    param.common_param->required_columns = {"DB_NAME", "STREAM_NAME"};
    ASSERT_TRUE(scanner.start(&state).ok());
    ASSERT_TRUE(scanner._process_table_stream_consumption_result(legacy_result).ok());
    ASSERT_EQ(1, scanner._table_stream_consumption_block->rows());
    auto legacy_out = create_output_block(&scanner);
    bool legacy_eos = false;
    ASSERT_TRUE(scanner.get_next_block_internal(legacy_out.get(), &legacy_eos).ok());
    EXPECT_TRUE(legacy_eos);
    ASSERT_EQ(1, legacy_out->rows());
    EXPECT_EQ("db1", (*legacy_out->get_by_position(0).column)[0].get<TYPE_VARCHAR>());
    EXPECT_EQ("s1", (*legacy_out->get_by_position(1).column)[0].get<TYPE_VARCHAR>());
    EXPECT_EQ(101, (*legacy_out->get_by_position(2).column)[0].get<TYPE_BIGINT>());
    EXPECT_TRUE(legacy_out->get_by_position(7).column->is_null_at(0));
    EXPECT_TRUE(legacy_out->get_by_position(8).column->is_null_at(0));
    EXPECT_TRUE(legacy_out->get_by_position(9).column->is_null_at(0));

    // Empty data_batch resets block rows to 0 and sets eos=true cleanly on get_next_block_internal().
    TFetchSchemaTableDataResult empty_result;
    empty_result.status.__set_status_code(TStatusCode::OK);
    empty_result.__set_data_batch({});
    ASSERT_TRUE(scanner._process_table_stream_consumption_result(empty_result).ok());
    ASSERT_EQ(0, scanner._table_stream_consumption_block->rows());
    auto out_block = create_output_block(&scanner);
    bool eos = false;
    ASSERT_TRUE(scanner.get_next_block_internal(out_block.get(), &eos).ok());
    EXPECT_TRUE(eos);
    EXPECT_EQ(0, out_block->rows());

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
