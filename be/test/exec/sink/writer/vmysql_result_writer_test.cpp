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

#include "exec/sink/writer/vmysql_result_writer.h"

#include <gen_cpp/Data_types.h>
#include <gtest/gtest.h>

#include <memory>
#include <string>
#include <vector>

#include "common/exception.h"
#include "core/assert_cast.h"
#include "core/block/block.h"
#include "core/column/column_nullable.h"
#include "core/data_type/data_type_nullable.h"
#include "core/data_type_serde/data_type_serde.h"
#include "runtime/result_block_buffer.h"
#include "testutil/mock/mock_runtime_state.h"
#include "testutil/mock/mock_slot_ref.h"
#include "testutil/protocol_sample.h"

namespace doris {

// The client takes a binary row apart as the column definitions say, and those come from the
// frontend. Its MysqlBinaryRowTest checks them against the same file.
class VMysqlResultWriterTest : public testing::Test {
protected:
    void SetUp() override { _state.set_timezone("Asia/Shanghai"); }

    static std::vector<std::vector<std::string>> sample() {
        return test::read_protocol_sample_table(
                "fe/fe-client-protocol-mysql/src/test/resources/protocol-golden/"
                "mysql-binary-rows.txt");
    }

    // In the sample, "03 'abc'" is the byte 03 and the text abc.
    static std::string parse_bytes(const std::string& cell) {
        std::string bytes;
        for (size_t i = 0; i < cell.size();) {
            if (cell[i] == '\'') {
                const size_t end = cell.find('\'', i + 1);
                bytes += cell.substr(i + 1, end - i - 1);
                i = end + 1;
            } else if (cell[i] == ' ') {
                ++i;
            } else {
                bytes += static_cast<char>(std::stoi(cell.substr(i, 2), nullptr, 16));
                i += 2;
            }
        }
        return bytes;
    }

    // A column with one row, whose value the sample writes as `text`.
    ColumnPtr create_column(const DataTypePtr& type, std::string text) const {
        auto column = type->create_column();
        auto& nullable = assert_cast<ColumnNullable&>(*column);
        auto& values = nullable.get_nested_column();
        const auto serde = remove_nullable(type)->get_serde();
        auto options = DataTypeSerDe::get_default_format_options();
        options.timezone = &_state.timezone_obj();
        switch (type->get_primitive_type()) {
        case TYPE_BITMAP:
        case TYPE_HLL:
        case TYPE_QUANTILE_STATE:
            // The value is not NULL, only the client gets NULL.
            values.insert_default();
            break;
        case TYPE_VARIANT:
        case TYPE_FILE: {
            Slice json(text);
            THROW_IF_ERROR(serde->deserialize_one_cell_from_json(values, json, options));
            break;
        }
        case TYPE_GEOMETRY:
        case TYPE_GEOGRAPHY: {
            // The column holds the shape as WKB: the byte order, the kind "point", and x and y.
            EXPECT_EQ(text, "POINT (1 2)");
            const std::string wkb =
                    parse_bytes("01 01 00 00 00 00 00 00 00 00 00 f0 3f 00 00 00 00 00 00 00 40");
            values.insert_data(wkb.data(), wkb.size());
            break;
        }
        default:
            if (text == "NULL") {
                nullable.insert_default();
                return column;
            }
            StringRef value(text);
            THROW_IF_ERROR(serde->from_string(value, values, options));
        }
        nullable.get_null_map_data().push_back(0);
        return column;
    }

    // What the client gets for a block with one row.
    std::string write_binary_row(Block& block) {
        auto buffer = std::make_shared<MySQLResultBlockBuffer>(TUniqueId(), &_state, 1);
        const auto columns = MockSlotRef::create_mock_contexts(block.get_data_types());
        VMysqlResultWriter writer(buffer, columns, nullptr, true);
        THROW_IF_ERROR(writer.init(&_state));
        THROW_IF_ERROR(writer.write(&_state, block));
        return buffer->_result_batch_queue.front()->result_batch.rows.at(0);
    }

    MockRuntimeState _state;
};

TEST_F(VMysqlResultWriterTest, WritesTheBinaryRowsOfTheSample) {
    for (const auto& row : sample()) {
        SCOPED_TRACE(row.at(0) + " " + row.at(2));
        const auto type = test::create_column_type(row[0]);
        Block block;
        block.insert({create_column(type, row[2]), type, "c"});
        EXPECT_EQ(write_binary_row(block), parse_bytes(row.at(3)));
    }
}

// With more columns the bitmap takes more bytes, and the values follow one another.
TEST_F(VMysqlResultWriterTest, WritesAllColumnsOfTheSampleInOneRow) {
    const auto rows = sample();
    Block block;
    std::string bitmap((rows.size() + 9) / 8, '\0');
    std::string values;
    for (size_t i = 0; i < rows.size(); ++i) {
        const auto type = test::create_column_type(rows[i].at(0));
        block.insert({create_column(type, rows[i].at(2)), type, "c" + std::to_string(i)});
        if (rows[i][2] == "NULL") {
            bitmap[(i + 2) / 8] |= static_cast<char>(1 << ((i + 2) % 8));
        }
        values += parse_bytes(rows[i].at(3)).substr(2);
    }
    EXPECT_EQ(write_binary_row(block), std::string(1, '\0') + bitmap + values);
}

} // namespace doris
