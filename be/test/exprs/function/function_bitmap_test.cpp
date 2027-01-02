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

#include <cstdint>
#include <limits>
#include <string>
#include <utility>
#include <vector>

#include "common/config.h"
#include "common/status.h"
#include "core/assert_cast.h"
#include "core/block/block.h"
#include "core/column/column_complex.h"
#include "core/column/column_const.h"
#include "core/column/column_nullable.h"
#include "core/column/column_string.h"
#include "core/column/column_vector.h"
#include "core/data_type/data_type_bitmap.h"
#include "core/data_type/data_type_nullable.h"
#include "core/data_type/data_type_number.h"
#include "core/data_type/data_type_string.h"
#include "core/types.h"
#include "core/value/bitmap_value.h"
#include "exprs/function/function.h"
#include "exprs/function/function_test_util.h"
#include "exprs/function/simple_function_factory.h"
#include "exprs/function_context.h"
#include "testutil/function_utils.h"
#include "testutil/test_config.h"
#include "util/debug_points.h"
#include "util/defer_op.h"
#include "util/url_coding.h"

namespace doris {

TEST(function_bitmap_test, function_bitmap_min_test) {
    std::string func_name = "bitmap_min";
    InputTypeSet input_types = {PrimitiveType::TYPE_BITMAP};

    BitmapValue bitmap1(1);
    BitmapValue bitmap2({1, 9999999});
    BitmapValue empty_bitmap;
    DataSet data_set = {{{&bitmap1}, (int64_t)1},
                        {{&bitmap2}, (int64_t)1},
                        {{&empty_bitmap}, Null()},
                        {{Null()}, Null()}};

    static_cast<void>(check_function<DataTypeInt64, true>(func_name, input_types, data_set));
}
TEST(function_bitmap_test, function_bitmap_max_test) {
    std::string func_name = "bitmap_max";
    InputTypeSet input_types = {PrimitiveType::TYPE_BITMAP};

    BitmapValue bitmap1(1);
    BitmapValue bitmap2({1, 9999999});
    BitmapValue empty_bitmap;
    DataSet data_set = {{{&bitmap1}, (int64_t)1},
                        {{&bitmap2}, (int64_t)9999999},
                        {{&empty_bitmap}, Null()},
                        {{Null()}, Null()}};

    static_cast<void>(check_function<DataTypeInt64, true>(func_name, input_types, data_set));
}

TEST(function_bitmap_test, function_bitmap_to_string_test) {
    std::string func_name = "bitmap_to_string";
    InputTypeSet input_types = {PrimitiveType::TYPE_BITMAP};

    BitmapValue bitmap1(1);
    BitmapValue bitmap2({1, 9999999});
    BitmapValue empty_bitmap;
    DataSet data_set = {{{&bitmap1}, std::string("1")},
                        {{&bitmap2}, std::string("1,9999999")},
                        {{&empty_bitmap}, std::string("")},
                        {{Null()}, Null()}};

    static_cast<void>(check_function<DataTypeString, true>(func_name, input_types, data_set));
}

TEST(function_bitmap_test, function_bitmap_remove) {
    std::string func_name = "bitmap_remove";
    InputTypeSet input_types = {PrimitiveType::TYPE_BITMAP, PrimitiveType::TYPE_BIGINT};

    BitmapValue bitmap1({1, 3});
    BitmapValue bitmap2({1, 3, 5});

    BitmapValue bitmap1_res(1);
    BitmapValue bitmap2_res({1, 3, 5});
    {
        DataSet data_set = {{{&bitmap1, (int64_t)3}, &bitmap1_res},
                            {{&bitmap2, (int64_t)6}, &bitmap2_res},
                            {{&bitmap1, Null()}, Null()}};

        static_cast<void>(check_function<DataTypeBitMap, true>(func_name, input_types, data_set));
    }
}

namespace doris::config {
DECLARE_Bool(enable_set_in_bitmap_value);
}

std::string encode_bitmap_to_base64(const BitmapValue& bitmap) {
    std::string serialized(bitmap.getSizeInBytes(), '\0');
    bitmap.write_to(serialized.data());
    std::string encoded;
    base64_encode(serialized, &encoded);
    return encoded;
}

DORIS_TEST_CONFIG(function_bitmap_test, function_bitmap_to_base64) {
    config::enable_set_in_bitmap_value = false;
    config::bitmap_serialize_version = 1;
}

TEST(function_bitmap_test, function_bitmap_to_base64) {
    std::string func_name = "bitmap_to_base64";
    InputTypeSet input_types = {PrimitiveType::TYPE_BITMAP};
    std::vector<uint64_t> bits32 {0,  1,  2,  3,  4,  5,  6,  7,  8,  9,  10, 11,
                                  12, 13, 14, 15, 16, 17, 18, 19, 20, 21, 22, 23,
                                  24, 25, 26, 27, 28, 29, 30, 31, 32}; // SET_TYPE_THRESHOLD + 1
    std::vector<uint64_t> bits64 {
            0,  1,  2,  3,  4,  5,  6,  7,  8,  9,  10,
            11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21,
            22, 23, 24, 25, 26, 27, 28, 29, 30, 31, (uint64_t)4294967296}; // SET_TYPE_THRESHOLD + 1

    BitmapValue bitmap32_1(1);            // single
    BitmapValue bitmap32_2({1, 9999999}); // bitmap
    BitmapValue bitmap32_3(bits32);       // bitmap

    BitmapValue bitmap64_1((uint64_t)4294967296);      // single
    BitmapValue bitmap64_2({1, (uint64_t)4294967296}); // bitmap
    BitmapValue bitmap64_3(bits64);                    // bitmap

    BitmapValue empty_bitmap;

    EXPECT_EQ(bitmap32_1.get_type_code(), BitmapTypeCode::SINGLE32);
    EXPECT_EQ(bitmap32_2.get_type_code(), BitmapTypeCode::BITMAP32);
    EXPECT_EQ(bitmap32_3.get_type_code(), BitmapTypeCode::BITMAP32);

    EXPECT_EQ(bitmap64_1.get_type_code(), BitmapTypeCode::SINGLE64);
    EXPECT_EQ(bitmap64_2.get_type_code(), BitmapTypeCode::BITMAP64);
    EXPECT_EQ(bitmap64_3.get_type_code(), BitmapTypeCode::BITMAP64);

    {
        DataSet data_set = {
                {{&bitmap32_1}, std::string("AQEAAAA=")},
                {{&bitmap32_2}, std::string("AjowAAACAAAAAAAAAJgAAAAYAAAAGgAAAAEAf5Y=")},
                {{&bitmap32_3}, std::string("AjswAAABAAAgAAEAAAAgAA==")},
                {{&bitmap64_1}, std::string("AwAAAAABAAAA")},
                {{&bitmap64_2},
                 std::string("BAIAAAAAOjAAAAEAAAAAAAAAEAAAAAEAAQAAADowAAABAAAAAAAAABAAAAAAAA==")},
                {{&bitmap64_3},
                 std::string("BAIAAAAAOzAAAAEAAB8AAQAAAB8AAQAAADowAAABAAAAAAAAABAAAAAAAA==")},
                {{&empty_bitmap}, std::string("AA==")},
                {{Null()}, Null()}};

        static_cast<void>(check_function<DataTypeString, true>(func_name, input_types, data_set));
    }

    test::set_config(config::enable_set_in_bitmap_value, true);
    bitmap32_1 = BitmapValue(1);            // single
    bitmap32_2 = BitmapValue({1, 9999999}); // set
    bitmap32_3 = BitmapValue(bits32);       // bitmap

    bitmap64_1 = BitmapValue((uint64_t)4294967296);      // single
    bitmap64_2 = BitmapValue({1, (uint64_t)4294967296}); // set
    bitmap64_3 = BitmapValue(bits64);                    // bitmap

    EXPECT_EQ(bitmap32_1.get_type_code(), BitmapTypeCode::SINGLE32);
    EXPECT_EQ(bitmap32_2.get_type_code(), BitmapTypeCode::SET);
    EXPECT_EQ(bitmap32_3.get_type_code(), BitmapTypeCode::BITMAP32);

    EXPECT_EQ(bitmap64_1.get_type_code(), BitmapTypeCode::SINGLE64);
    EXPECT_EQ(bitmap64_2.get_type_code(), BitmapTypeCode::SET);
    EXPECT_EQ(bitmap64_3.get_type_code(), BitmapTypeCode::BITMAP64);

    {
        DataSet data_set = {
                {{&bitmap32_1}, std::string("AQEAAAA=")},
                {{&bitmap32_3}, std::string("AjswAAABAAAgAAEAAAAgAA==")},
                {{&bitmap64_1}, std::string("AwAAAAABAAAA")},
                {{&bitmap64_3},
                 std::string("BAIAAAAAOzAAAAEAAB8AAQAAAB8AAQAAADowAAABAAAAAAAAABAAAAAAAA==")},
                {{&empty_bitmap}, std::string("AA==")},
                {{Null()}, Null()}};

        static_cast<void>(check_function<DataTypeString, true>(func_name, input_types, data_set));
    }

    {
        // SET serialization depends on hash-set iteration order, so do not pin a hard-coded
        // base64 string here. The contract is that the current serialization can round-trip.
        DataSet data_set = {{{&bitmap32_2}, encode_bitmap_to_base64(bitmap32_2)},
                            {{&bitmap64_2}, encode_bitmap_to_base64(bitmap64_2)}};
        static_cast<void>(check_function<DataTypeString, true>(func_name, input_types, data_set));
    }

    {
        BitmapValue bitmap;
        bitmap.add(0);
        bitmap.add(1);
        bitmap.add(2);
        bitmap.add(3);
        DataSet data_set = {{{&bitmap}, encode_bitmap_to_base64(bitmap)}};
        static_cast<void>(check_function<DataTypeString, true>(func_name, input_types, data_set));
    }

    // test bitmap serialize version2
    test::set_config(config::bitmap_serialize_version, 2);
    bitmap32_3 = BitmapValue(bits32); // bitmap32
    bitmap64_3 = BitmapValue(bits64); // bitmap64
    EXPECT_EQ(bitmap32_3.get_type_code(), BitmapTypeCode::BITMAP32_V2);
    EXPECT_EQ(bitmap64_3.get_type_code(), BitmapTypeCode::BITMAP64_V2);

    {
        DataSet data_set = {
                {{&bitmap32_3}, std::string("DAI7MAAAAQAAIAABAAAAIAA=")},
                {{&bitmap64_3}, std::string("DQIAAAAAAjswAAABAAAfAAEAAAAfAAEAAAABAQAAAAAAAAA=")}};

        static_cast<void>(check_function<DataTypeString, true>(func_name, input_types, data_set));
    }
}

DORIS_TEST_CONFIG(function_bitmap_test, function_bitmap_from_base64) {
    config::enable_set_in_bitmap_value = false;
}

TEST(function_bitmap_test, function_bitmap_from_base64) {
    std::string func_name = "bitmap_from_base64";
    InputTypeSet input_types = {PrimitiveType::TYPE_VARCHAR};
    std::string bitmap32_base64_1("AQEAAAA=");
    std::string bitmap32_base64_2("AjowAAACAAAAAAAAAJgAAAAYAAAAGgAAAAEAf5Y=");
    std::string bitmap32_base64_3("AjswAAABAAAgAAEAAAAgAA==");

    std::string bitmap64_base64_1("AwAAAAABAAAA");
    std::string bitmap64_base64_2(
            "BAIAAAAAOjAAAAEAAAAAAAAAEAAAAAEAAQAAADowAAABAAAAAAAAABAAAAAAAA==");
    std::string bitmap64_base64_3("BAIAAAAAOzAAAAEAAB8AAQAAAB8AAQAAADowAAABAAAAAAAAABAAAAAAAA==");
    std::string base64_empty("AA==");

    std::vector<uint64_t> bits32 {0,  1,  2,  3,  4,  5,  6,  7,  8,  9,  10, 11,
                                  12, 13, 14, 15, 16, 17, 18, 19, 20, 21, 22, 23,
                                  24, 25, 26, 27, 28, 29, 30, 31, 32}; // SET_TYPE_THRESHOLD + 1
    std::vector<uint64_t> bits64 {
            0,  1,  2,  3,  4,  5,  6,  7,  8,  9,  10,
            11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21,
            22, 23, 24, 25, 26, 27, 28, 29, 30, 31, (uint64_t)4294967296}; // SET_TYPE_THRESHOLD + 1

    BitmapValue bitmap32_1(1);            // single
    BitmapValue bitmap32_2({1, 9999999}); // bitmap
    BitmapValue bitmap32_3(bits32);       // bitmap

    BitmapValue bitmap64_1((uint64_t)4294967296);      // single
    BitmapValue bitmap64_2({1, (uint64_t)4294967296}); // bitmap
    BitmapValue bitmap64_3(bits64);                    // bitmap

    BitmapValue empty_bitmap;
    {
        DataSet data_set = {{{bitmap32_base64_1}, &bitmap32_1}, {{bitmap32_base64_2}, &bitmap32_2},
                            {{bitmap32_base64_3}, &bitmap32_3}, {{bitmap64_base64_1}, &bitmap64_1},
                            {{bitmap64_base64_2}, &bitmap64_2}, {{bitmap64_base64_3}, &bitmap64_3},
                            {{base64_empty}, &empty_bitmap},    {{Null()}, Null()}};

        static_cast<void>(check_function<DataTypeBitMap, true>(func_name, input_types, data_set));
    }

    test::set_config(config::enable_set_in_bitmap_value, true);
    bitmap32_base64_1 = ("AQEAAAA=");
    bitmap32_base64_2 = ("BQIBAAAAAAAAAH+WmAAAAAAA");
    bitmap32_base64_3 = ("AjswAAABAAAgAAEAAAAgAA==");

    bitmap64_base64_1 = ("AwAAAAABAAAA");
    bitmap64_base64_2 = ("BQIAAAAAAQAAAAEAAAAAAAAA");
    bitmap64_base64_3 = ("BAIAAAAAOzAAAAEAAB8AAQAAAB8AAQAAADowAAABAAAAAAAAABAAAAAAAA==");

    {
        DataSet data_set = {{{bitmap32_base64_1}, &bitmap32_1}, {{bitmap32_base64_2}, &bitmap32_2},
                            {{bitmap32_base64_3}, &bitmap32_3}, {{bitmap64_base64_1}, &bitmap64_1},
                            {{bitmap64_base64_2}, &bitmap64_2}, {{bitmap64_base64_3}, &bitmap64_3},
                            {{base64_empty}, &empty_bitmap},    {{Null()}, Null()}};

        static_cast<void>(check_function<DataTypeBitMap, true>(func_name, input_types, data_set));
    }

    {
        std::string base64("CgIAAAAAAAAAAAAAAAEAAAAAAAAA");
        BitmapValue bitmap;
        bitmap.add(0);
        bitmap.add(1);
        DataSet data_set = {{{base64}, &bitmap}};
        static_cast<void>(check_function<DataTypeBitMap, true>(func_name, input_types, data_set));
    }
    {
        // Historical SET bytes may store the same elements in different orders; decoding must
        // preserve the bitmap contents instead of relying on the serialized payload order.
        std::string set_v1_reversed("BQJ/lpgAAAAAAAEAAAAAAAAA");
        std::string set_v2_reversed("CgIAAAB/lpgAAAAAAAEAAAAAAAAA");
        BitmapValue bitmap({1, 9999999});
        DataSet data_set = {{{set_v1_reversed}, &bitmap}, {{set_v2_reversed}, &bitmap}};
        static_cast<void>(check_function<DataTypeBitMap, true>(func_name, input_types, data_set));
    }
    {
        test::set_config(config::bitmap_serialize_version, 1);

        std::string base64_32_v1(
                "AjowAAABAAAAAAAgABAAAAAAAAEAAgADAAQABQAGAAcACAAJAAoACwAMAA0ADgAPABAAEQASABMAFAAVAB"
                "YAFwAYABkAGgAbABwAHQAeAB8AIAA=");
        std::string base64_64_v1(
                "BAIAAAAAOjAAAAEAAAAAAB8AEAAAAAAAAQACAAMABAAFAAYABwAIAAkACgALAAwADQAOAA8AEAARABIAEw"
                "AUABUAFgAXABgAGQAaABsAHAAdAB4AHwABAAAAOjAAAAEAAAAAAAAAEAAAAAAA");
        DataSet data_set = {{{base64_32_v1}, &bitmap32_3}, {{base64_64_v1}, &bitmap64_3}};
        static_cast<void>(check_function<DataTypeBitMap, true>(func_name, input_types, data_set));
    }
    {
        test::set_config(config::bitmap_serialize_version, 2);

        std::string base64_32_v2(
                "DAI6MAAAAQAAAAAAIAAQAAAAAAABAAIAAwAEAAUABgAHAAgACQAKAAsADAANAA4ADwAQABEAEgATABQAFQ"
                "AWABcAGAAZABoAGwAcAB0AHgAfACAA");
        std::string base64_64_v2(
                "DQIAAAAAAjowAAABAAAAAAAfABAAAAAAAAEAAgADAAQABQAGAAcACAAJAAoACwAMAA0ADgAPABAAEQASAB"
                "MAFAAVABYAFwAYABkAGgAbABwAHQAeAB8AAQAAAAEBAAAAAAAAAA==");
        DataSet data_set = {{{base64_32_v2}, &bitmap32_3}, {{base64_64_v2}, &bitmap64_3}};
        static_cast<void>(check_function<DataTypeBitMap, true>(func_name, input_types, data_set));
    }
    {
        // The decode buffer is reused across rows of one block. An empty string
        // must be NULL at the start of the block and after valid rows, and must
        // not affect the rows that follow it.
        DataSet data_set = {{{std::string("")}, Null()},     {{bitmap32_base64_1}, &bitmap32_1},
                            {{std::string("")}, Null()},     {{std::string("")}, Null()},
                            {{base64_empty}, &empty_bitmap}, {{Null()}, Null()},
                            {{std::string("")}, Null()},     {{bitmap64_base64_1}, &bitmap64_1}};
        static_cast<void>(check_function<DataTypeBitMap, true>(func_name, input_types, data_set));
    }
    {
        // Invalid input is NULL on its own row and does not affect the rows after it.
        // "AQ==" is a SINGLE32 type byte without its 4-byte value, "CQoL" starts with
        // unknown type code 9, "!!!!" is not base64, and "AAAA" decodes to three 0x00
        // bytes: a complete EMPTY bitmap followed by extra bytes.
        DataSet data_set = {
                {{bitmap32_base64_1}, &bitmap32_1},     {{std::string("AQ==")}, Null()},
                {{bitmap64_base64_1}, &bitmap64_1},     {{std::string("CQoL")}, Null()},
                {{std::string("!!!!")}, Null()},        {{bitmap32_base64_1}, &bitmap32_1},
                {{std::string("AAAA")}, &empty_bitmap}, {{bitmap64_base64_1}, &bitmap64_1}};
        static_cast<void>(check_function<DataTypeBitMap, true>(func_name, input_types, data_set));
    }
    {
        // SET payload with two equal values. It is NULL on its row, and the next row decodes.
        // The following SET_V2 payload is the same pair {7, 7}; user input is NULL there too.
        DataSet data_set = {{{std::string("BQIHAAAAAAAAAAcAAAAAAAAA")}, Null()},
                            {{std::string("CgIAAAAHAAAAAAAAAAcAAAAAAAAA")}, Null()},
                            {{bitmap32_base64_1}, &bitmap32_1}};
        static_cast<void>(check_function<DataTypeBitMap, true>(func_name, input_types, data_set));
    }
    {
        // Complete BITMAP32 payloads whose roaring contents are inconsistent: two
        // containers with key 0, one array container holding 5 before 3, negative
        // portable container counts (INT32_MIN / -1) in BITMAP32 and BITMAP32_V2, and an
        // overflowing 10-byte varint64 in BITMAP64. Each bad row returns NULL and the
        // valid row after them still decodes to 1 and 65538.
        BitmapValue distinct_keys({1, 65538});
        DataSet data_set = {
                {{std::string("AjowAAACAAAAAAAAAAAAAAAYAAAAGgAAAAEAAgA=")}, Null()},
                {{std::string("AjowAAABAAAAAAABABAAAAAFAAMA")}, Null()},
                {{std::string("AjowAAAAAACA")}, Null()},
                {{std::string("DAI6MAAAAAAAgA==")}, Null()},
                {{std::string("AjowAAD/////")}, Null()},
                {{std::string("BICAgICAgICAgAI=")}, Null()},
                {{std::string("AjowAAACAAAAAAAAAAEAAAAYAAAAGgAAAAEAAgA=")}, &distinct_keys}};
        static_cast<void>(check_function<DataTypeBitMap, true>(func_name, input_types, data_set));
    }
}

TEST(function_bitmap_test, function_bitmap_from_base64_normalizes_empty_payloads) {
    // Zero-cardinality payloads in SET, SET_V2, BITMAP64, BITMAP32, and BITMAP32_V2
    // native flat-array encodings must normalize to the canonical EMPTY type rather than
    // leaving a non-EMPTY representation with 0 elements. check_function only compares
    // BitmapValue::to_string(), so inspect BitmapValue invariants directly.
    const std::vector<std::string> rows = {
            "BQA=",         // SET(0)
            "CgAAAAA=",     // SET_V2(0)
            "BAA=",         // BITMAP64(0)
            "AjowAAAAAAAA", // BITMAP32(0)
            "DAEAAAAA",     // BITMAP32_V2 flat array card=0
    };
    auto nested = ColumnString::create();
    for (const auto& value : rows) {
        nested->insert_data(value.data(), value.size());
    }
    auto input_type = std::make_shared<DataTypeString>();
    auto result_type = make_nullable(std::make_shared<DataTypeBitMap>());
    Block block({{std::move(nested), input_type, "input"}, {nullptr, result_type, "result"}});

    auto function = SimpleFunctionFactory::instance().get_function(
            "bitmap_from_base64", {block.get_by_position(0)}, result_type);
    ASSERT_NE(function, nullptr);
    FunctionUtils utils(result_type, {input_type}, false);
    auto* context = utils.get_fn_ctx();
    ASSERT_TRUE(function->open(context, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL).ok());
    ASSERT_TRUE(function->open(context, FunctionContext::FunctionStateScope::THREAD_LOCAL).ok());
    Status st = function->execute(context, block, {0}, 1, rows.size());
    ASSERT_TRUE(st.ok()) << st;
    ASSERT_TRUE(function->close(context, FunctionContext::FunctionStateScope::THREAD_LOCAL).ok());
    ASSERT_TRUE(function->close(context, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL).ok());

    const auto& result = assert_cast<const ColumnNullable&>(*block.get_by_position(1).column);
    const auto& bitmaps = assert_cast<const ColumnBitmap&>(result.get_nested_column()).get_data();
    ASSERT_EQ(result.size(), rows.size());
    for (size_t i = 0; i < rows.size(); ++i) {
        EXPECT_FALSE(result.is_null_at(i)) << "row=" << i << " input=" << rows[i];
        EXPECT_TRUE(bitmaps[i].empty()) << "row=" << i << " input=" << rows[i];
        EXPECT_EQ(bitmaps[i].cardinality(), 0) << "row=" << i << " input=" << rows[i];
        EXPECT_EQ(bitmaps[i].get_type_code(), BitmapTypeCode::EMPTY)
                << "row=" << i << " input=" << rows[i];
        EXPECT_EQ(bitmaps[i].getSizeInBytes(), 1) << "row=" << i << " input=" << rows[i];
    }
}

TEST(function_bitmap_test, function_bitmap_from_base64_allocation_failure) {
    // A well-formed roaring payload that cannot be loaded fails the query instead of
    // returning NULL for a value that is valid.
    test::set_config(config::enable_debug_points, true);
    DebugPoints::instance()->add("Roaring64Map.read_roaring.alloc_failed");
    Defer cleanup {
            [] { DebugPoints::instance()->remove("Roaring64Map.read_roaring.alloc_failed"); }};

    InputTypeSet input_types = {PrimitiveType::TYPE_VARCHAR};
    BitmapValue distinct_keys({1, 65538});
    DataSet data_set = {
            {{std::string("AjowAAACAAAAAAAAAAEAAAAYAAAAGgAAAAEAAgA=")}, &distinct_keys}};
    Status st = check_function<DataTypeBitMap, true>("bitmap_from_base64", input_types, data_set,
                                                     -1, -1, true);
    EXPECT_TRUE(st.is<ErrorCode::MEM_LIMIT_EXCEEDED>()) << st;
}

TEST(function_bitmap_test, function_bitmap_from_base64_copy_allocation_failure) {
    test::set_config(config::enable_debug_points, true);
    DebugPoints::instance()->add("Roaring64Map.read.emplace_alloc_failed");
    Defer cleanup {
            [] { DebugPoints::instance()->remove("Roaring64Map.read.emplace_alloc_failed"); }};

    InputTypeSet input_types = {PrimitiveType::TYPE_VARCHAR};
    BitmapValue distinct_keys({1, 65538});
    DataSet data_set = {
            {{std::string("AjowAAACAAAAAAAAAAEAAAAYAAAAGgAAAAEAAgA=")}, &distinct_keys}};
    Status st = check_function<DataTypeBitMap, true>("bitmap_from_base64", input_types, data_set,
                                                     -1, -1, true);
    EXPECT_TRUE(st.is<ErrorCode::MEM_LIMIT_EXCEEDED>()) << st;
}

TEST(function_bitmap_test, function_bitmap_from_base64_map_node_bad_alloc) {
    test::set_config(config::enable_debug_points, true);
    DebugPoints::instance()->add("Roaring64Map.read.emplace_bad_alloc");
    Defer cleanup {[] { DebugPoints::instance()->remove("Roaring64Map.read.emplace_bad_alloc"); }};

    InputTypeSet input_types = {PrimitiveType::TYPE_VARCHAR};
    BitmapValue distinct_keys({1, 65538});
    DataSet data_set = {
            {{std::string("AjowAAACAAAAAAAAAAEAAAAYAAAAGgAAAAEAAgA=")}, &distinct_keys}};
    Status st = check_function<DataTypeBitMap, true>("bitmap_from_base64", input_types, data_set,
                                                     -1, -1, true);
    EXPECT_TRUE(st.is<ErrorCode::MEM_LIMIT_EXCEEDED>()) << st;
}

TEST(function_bitmap_test, function_bitmap_from_base64_skips_masked_rows) {
    // NULLIF(v, 'AQ==') leaves the original text under a NULL mask. The masked roaring
    // payload is valid, so decoding it with the allocation debug point would fail the
    // query. The call succeeds only when that row is skipped, and the visible singleton
    // still decodes.
    test::set_config(config::enable_debug_points, true);
    DebugPoints::instance()->add("Roaring64Map.read_roaring.alloc_failed");
    Defer cleanup {
            [] { DebugPoints::instance()->remove("Roaring64Map.read_roaring.alloc_failed"); }};
    const std::vector<std::pair<std::string, uint8_t>> rows = {
            {"AXKHJwM=", 0}, {"AQ==", 1}, {"AjowAAACAAAAAAAAAAEAAAAYAAAAGgAAAAEAAgA=", 1}, {"", 0}};
    auto nested = ColumnString::create();
    auto input_null_map = ColumnUInt8::create();
    for (const auto& [value, is_null] : rows) {
        nested->insert_data(value.data(), value.size());
        input_null_map->insert_value(is_null);
    }
    auto input_type = make_nullable(std::make_shared<DataTypeString>());
    auto result_type = make_nullable(std::make_shared<DataTypeBitMap>());
    Block block({{ColumnNullable::create(std::move(nested), std::move(input_null_map)), input_type,
                  "input"},
                 {nullptr, result_type, "result"}});

    auto function = SimpleFunctionFactory::instance().get_function(
            "bitmap_from_base64", {block.get_by_position(0)}, result_type);
    ASSERT_NE(function, nullptr);
    FunctionUtils utils(result_type, {input_type}, false);
    auto* context = utils.get_fn_ctx();
    ASSERT_TRUE(function->open(context, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL).ok());
    ASSERT_TRUE(function->open(context, FunctionContext::FunctionStateScope::THREAD_LOCAL).ok());
    Status st = function->execute(context, block, {0}, 1, rows.size());
    ASSERT_TRUE(st.ok()) << st;
    ASSERT_TRUE(function->close(context, FunctionContext::FunctionStateScope::THREAD_LOCAL).ok());
    ASSERT_TRUE(function->close(context, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL).ok());

    const auto& result = assert_cast<const ColumnNullable&>(*block.get_by_position(1).column);
    const auto& bitmaps = assert_cast<const ColumnBitmap&>(result.get_nested_column()).get_data();
    ASSERT_EQ(result.size(), rows.size());
    EXPECT_FALSE(result.is_null_at(0));
    EXPECT_EQ(bitmaps[0].to_string(), "52922226");
    EXPECT_TRUE(result.is_null_at(1));
    EXPECT_TRUE(result.is_null_at(2));
    EXPECT_TRUE(result.is_null_at(3));
}

TEST(function_bitmap_test, function_bitmap_from_base64_constant_null) {
    // The default constant handling runs the function on the single row of a const null
    // column, which takes the only-null path, and wraps the result back in a const column.
    auto nested = ColumnString::create();
    nested->insert_default();
    auto constant_null = ColumnConst::create(
            ColumnNullable::create(std::move(nested), ColumnUInt8::create(1, 1)), 3);
    auto input_type = make_nullable(std::make_shared<DataTypeString>());
    auto result_type = make_nullable(std::make_shared<DataTypeBitMap>());
    Block block(
            {{std::move(constant_null), input_type, "input"}, {nullptr, result_type, "result"}});

    auto function = SimpleFunctionFactory::instance().get_function(
            "bitmap_from_base64", {block.get_by_position(0)}, result_type);
    ASSERT_NE(function, nullptr);
    FunctionUtils utils(result_type, {input_type}, false);
    auto* context = utils.get_fn_ctx();
    ASSERT_TRUE(function->execute(context, block, {0}, 1, 3).ok());

    const ColumnPtr full = block.get_by_position(1).column->convert_to_full_column_if_const();
    const auto& result = assert_cast<const ColumnNullable&>(*full);
    ASSERT_EQ(result.size(), 3);
    EXPECT_TRUE(result.is_null_at(0));
    EXPECT_TRUE(result.is_null_at(1));
    EXPECT_TRUE(result.is_null_at(2));
}

TEST(function_bitmap_test, function_bitmap_from_base64_constant_value) {
    // A visible non-NULL constant must stay a ColumnConst of the logical row count.
    // Expanding it before inspection would hide a wrapper that decoded once per row.
    auto nested = ColumnString::create();
    nested->insert_data("AXKHJwM=", 8);
    auto constant_value = ColumnConst::create(
            ColumnNullable::create(std::move(nested), ColumnUInt8::create(1, 0)), 3);
    auto input_type = make_nullable(std::make_shared<DataTypeString>());
    auto result_type = make_nullable(std::make_shared<DataTypeBitMap>());
    Block block(
            {{std::move(constant_value), input_type, "input"}, {nullptr, result_type, "result"}});

    auto function = SimpleFunctionFactory::instance().get_function(
            "bitmap_from_base64", {block.get_by_position(0)}, result_type);
    ASSERT_NE(function, nullptr);
    FunctionUtils utils(result_type, {input_type}, false);
    auto* context = utils.get_fn_ctx();
    ASSERT_TRUE(function->execute(context, block, {0}, 1, 3).ok());

    const ColumnPtr& column = block.get_by_position(1).column;
    ASSERT_TRUE(is_column_const(*column));
    ASSERT_EQ(column->size(), 3);
    const auto& data = assert_cast<const ColumnConst&>(*column).get_data_column();
    ASSERT_EQ(data.size(), 1);
    const auto& result = assert_cast<const ColumnNullable&>(data);
    EXPECT_FALSE(result.is_null_at(0));
    const auto& bitmaps = assert_cast<const ColumnBitmap&>(result.get_nested_column()).get_data();
    ASSERT_EQ(bitmaps.size(), 1);
    EXPECT_TRUE(bitmaps[0].contains(uint64_t {52922226}));
}

TEST(function_bitmap_test, function_bitmap_from_base64_all_null_rows) {
    // A column whose rows are all NULL, though not a constant, returns one constant NULL
    // rather than a bitmap per row.
    const std::vector<std::string> rows = {"AXKHJwM=", "AQ==", ""};
    auto nested = ColumnString::create();
    auto input_null_map = ColumnUInt8::create();
    for (const auto& value : rows) {
        nested->insert_data(value.data(), value.size());
        input_null_map->insert_value(1);
    }
    auto input_type = make_nullable(std::make_shared<DataTypeString>());
    auto result_type = make_nullable(std::make_shared<DataTypeBitMap>());
    Block block({{ColumnNullable::create(std::move(nested), std::move(input_null_map)), input_type,
                  "input"},
                 {nullptr, result_type, "result"}});

    auto function = SimpleFunctionFactory::instance().get_function(
            "bitmap_from_base64", {block.get_by_position(0)}, result_type);
    ASSERT_NE(function, nullptr);
    FunctionUtils utils(result_type, {input_type}, false);
    auto* context = utils.get_fn_ctx();
    ASSERT_TRUE(function->execute(context, block, {0}, 1, rows.size()).ok());

    const ColumnPtr& column = block.get_by_position(1).column;
    ASSERT_TRUE(is_column_const(*column));
    ASSERT_EQ(column->size(), rows.size());
    for (size_t i = 0; i < column->size(); ++i) {
        EXPECT_TRUE(column->is_null_at(i));
    }
}

TEST(function_bitmap_test, function_bitmap_from_base64_empty_block) {
    auto result_type = make_nullable(std::make_shared<DataTypeBitMap>());

    // Non-nullable empty input column.
    {
        auto input_type = std::make_shared<DataTypeString>();
        Block block(
                {{ColumnString::create(), input_type, "input"}, {nullptr, result_type, "result"}});
        auto function = SimpleFunctionFactory::instance().get_function(
                "bitmap_from_base64", {block.get_by_position(0)}, result_type);
        ASSERT_NE(function, nullptr);
        FunctionUtils utils(result_type, {input_type}, false);
        auto* context = utils.get_fn_ctx();
        ASSERT_TRUE(function->execute(context, block, {0}, 1, 0).ok());
        EXPECT_EQ(block.get_by_position(1).column->size(), 0);
    }

    // Nullable empty input column.
    {
        auto input_type = make_nullable(std::make_shared<DataTypeString>());
        Block block({{ColumnNullable::create(ColumnString::create(), ColumnUInt8::create()),
                      input_type, "input"},
                     {nullptr, result_type, "result"}});
        auto function = SimpleFunctionFactory::instance().get_function(
                "bitmap_from_base64", {block.get_by_position(0)}, result_type);
        ASSERT_NE(function, nullptr);
        FunctionUtils utils(result_type, {input_type}, false);
        auto* context = utils.get_fn_ctx();
        ASSERT_TRUE(function->execute(context, block, {0}, 1, 0).ok());
        EXPECT_EQ(block.get_by_position(1).column->size(), 0);
    }
}

TEST(function_bitmap_test, function_bitmap_and_count) {
    std::string func_name = "bitmap_and_count";
    InputTypeSet input_types = {PrimitiveType::TYPE_BITMAP, PrimitiveType::TYPE_BITMAP};
    BitmapValue bitmap1({1, 2, 3});
    BitmapValue bitmap2({3, 4, 5});
    BitmapValue empty_bitmap;
    DataSet data_set = {{{&bitmap1, &empty_bitmap}, (int64_t)0}, {{&bitmap1, &bitmap1}, (int64_t)3},
                        {{&bitmap1, &bitmap2}, (int64_t)1},      {{Null(), &bitmap1}, (int64_t)0},
                        {{&bitmap1, Null()}, (int64_t)0},        {{Null(), Null()}, (int64_t)0}};

    static_cast<void>(check_function<DataTypeInt64, true>(func_name, input_types, data_set));

    {
        InputTypeSet input_types = {PrimitiveType::TYPE_BITMAP, PrimitiveType::TYPE_BITMAP,
                                    PrimitiveType::TYPE_BITMAP};
        BitmapValue bitmap1({33, 1, 2019});
        BitmapValue bitmap2({0, 33, std::numeric_limits<uint64_t>::min()});
        BitmapValue bitmap3({33, 5, std::numeric_limits<uint64_t>::max()});
        BitmapValue empty_bitmap; //test empty

        DataSet data_set = {{{&bitmap1, &bitmap2, &empty_bitmap}, (int64_t)0},
                            {{&bitmap1, &bitmap2, &bitmap3}, (int64_t)1}, //33
                            {{&bitmap1, &bitmap2, Null()}, (int64_t)0},
                            {{&bitmap1, &bitmap3, &bitmap3}, (int64_t)1}}; //33

        static_cast<void>(check_function<DataTypeInt64, true>(func_name, input_types, data_set));
    }
}

// The SET case below needs bitmaps of two to four values kept as SET.
DORIS_TEST_CONFIG(function_bitmap_test, function_bitmap_or_count) {
    config::enable_set_in_bitmap_value = true;
}

TEST(function_bitmap_test, function_bitmap_or_count) {
    std::string func_name = "bitmap_or_count";
    InputTypeSet input_types = {PrimitiveType::TYPE_BITMAP, PrimitiveType::TYPE_BITMAP};

    BitmapValue bitmap1({1, 2, 3});
    BitmapValue bitmap2({1, 2, 3, 4});
    BitmapValue bitmap3({2, 3});
    BitmapValue empty_bitmap;
    DataSet data_set = {{{&bitmap1, &empty_bitmap}, (int64_t)3}, {{&bitmap2, &bitmap3}, (int64_t)4},
                        {{&bitmap1, &bitmap3}, (int64_t)3},      {{Null(), &bitmap1}, (int64_t)3},
                        {{&bitmap1, Null()}, (int64_t)3},        {{Null(), Null()}, (int64_t)0}};

    static_cast<void>(check_function<DataTypeInt64, true>(func_name, input_types, data_set));

    {
        BitmapValue short_bitmap1({1, 2});
        BitmapValue short_bitmap2({2, 3, 4, 5});
        EXPECT_EQ(short_bitmap1.get_type_code(), BitmapTypeCode::SET);
        EXPECT_EQ(short_bitmap2.get_type_code(), BitmapTypeCode::SET);

        DataSet set_data_set = {{{&short_bitmap1, &short_bitmap2}, (int64_t)5}};
        static_cast<void>(
                check_function<DataTypeInt64, true>(func_name, input_types, set_data_set));
    }

    {
        InputTypeSet input_types = {PrimitiveType::TYPE_BITMAP, PrimitiveType::TYPE_BITMAP,
                                    PrimitiveType::TYPE_BITMAP};
        BitmapValue bitmap1({1024, 1, 2019});
        BitmapValue bitmap2({0, 33, std::numeric_limits<uint64_t>::min()});
        BitmapValue bitmap3({33, 5, std::numeric_limits<uint64_t>::max()}); //18446744073709551615
        BitmapValue empty_bitmap;                                           //test empty

        DataSet data_set = {{{&bitmap1, &bitmap2, &empty_bitmap}, (int64_t)5}, //0,1,33,1024,2019
                            {{&bitmap1, &bitmap2, &bitmap3},
                             (int64_t)7}, //0,1,5,33,1024,2019,18446744073709551615
                            {{&bitmap1, &empty_bitmap, Null()}, (int64_t)3},
                            {{&bitmap1, &bitmap3, &bitmap3},
                             (int64_t)6}}; //1,5,33,1024,2019,18446744073709551615

        static_cast<void>(check_function<DataTypeInt64, true>(func_name, input_types, data_set));
    }
}

TEST(function_bitmap_test, function_bitmap_xor_count) {
    std::string func_name = "bitmap_xor_count";
    InputTypeSet input_types = {PrimitiveType::TYPE_BITMAP, PrimitiveType::TYPE_BITMAP};

    BitmapValue bitmap1({1, 2, 3});
    BitmapValue bitmap2({1, 2, 3, 4});
    BitmapValue bitmap3({2, 3});
    BitmapValue bitmap4({1, 2, 6});
    BitmapValue empty_bitmap;
    DataSet data_set = {{{&bitmap1, &empty_bitmap}, (int64_t)3}, {{&bitmap2, &bitmap3}, (int64_t)2},
                        {{&bitmap1, &bitmap4}, (int64_t)2},      {{Null(), &bitmap1}, (int64_t)0},
                        {{&bitmap1, Null()}, (int64_t)0},        {{Null(), Null()}, (int64_t)0}};

    static_cast<void>(check_function<DataTypeInt64, true>(func_name, input_types, data_set));

    {
        InputTypeSet input_types = {PrimitiveType::TYPE_BITMAP, PrimitiveType::TYPE_BITMAP,
                                    PrimitiveType::TYPE_BITMAP};
        BitmapValue bitmap1({1024, 1, 2019});
        BitmapValue bitmap2({0, 33, std::numeric_limits<uint64_t>::min()});
        BitmapValue bitmap3({33, 5, std::numeric_limits<uint64_t>::max()});
        BitmapValue empty_bitmap; //test empty

        DataSet data_set = {
                {{&bitmap1, &bitmap2, &empty_bitmap}, (int64_t)5}, //0,1,33,1024,2019
                {{&bitmap1, &bitmap2, &bitmap3}, (int64_t)6}, //0,1,5,1024,2019,18446744073709551615
                {{&bitmap1, &empty_bitmap, Null()}, (int64_t)0},
                {{&bitmap1, &bitmap3, &bitmap3}, (int64_t)3}}; //1,1024,2019

        static_cast<void>(check_function<DataTypeInt64, true>(func_name, input_types, data_set));
    }
}

TEST(function_bitmap_test, function_bitmap_and_not_count) {
    std::string func_name = "bitmap_and_not_count";
    InputTypeSet input_types = {PrimitiveType::TYPE_BITMAP, PrimitiveType::TYPE_BITMAP};
    BitmapValue bitmap1({1, 2, 3});
    BitmapValue bitmap2({3, 4, std::numeric_limits<uint64_t>::min()});
    BitmapValue bitmap3({33, 5, std::numeric_limits<uint64_t>::max()});
    BitmapValue empty_bitmap;

    DataSet data_set = {
            {{&bitmap1, &empty_bitmap}, (int64_t)3}, //1,2,3
            {{Null(), &bitmap1}, (int64_t)0},        {{&bitmap2, Null()}, (int64_t)0},
            {{Null(), Null()}, (int64_t)0},          {{&bitmap2, &bitmap3}, (int64_t)3}, //0,3,4
            {{&bitmap1, &bitmap2}, (int64_t)2}};                                         //1,2

    static_cast<void>(check_function<DataTypeInt64, true>(func_name, input_types, data_set));
}

TEST(function_bitmap_test, function_bitmap_op_count_v2_nullable_args) {
    InputTypeSet input_types = {PrimitiveType::TYPE_BITMAP, PrimitiveType::TYPE_BITMAP};
    BitmapValue bitmap1({1, 2, 3});
    BitmapValue bitmap2({3, 4, 5});

    {
        DataSet data_set = {{{&bitmap1, &bitmap2}, (int64_t)1},
                            {{Null(), &bitmap1}, (int64_t)0},
                            {{&bitmap1, Null()}, (int64_t)0},
                            {{Null(), Null()}, (int64_t)0}};
        static_cast<void>(
                check_function<DataTypeInt64, false>("bitmap_and_count_v2", input_types, data_set));
    }
    {
        DataSet data_set = {{{&bitmap1, &bitmap2}, (int64_t)5},
                            {{Null(), &bitmap1}, (int64_t)3},
                            {{&bitmap1, Null()}, (int64_t)3},
                            {{Null(), Null()}, (int64_t)0}};
        static_cast<void>(
                check_function<DataTypeInt64, false>("bitmap_or_count_v2", input_types, data_set));
    }
    {
        DataSet data_set = {{{&bitmap1, &bitmap2}, (int64_t)4},
                            {{Null(), &bitmap1}, (int64_t)0},
                            {{&bitmap1, Null()}, (int64_t)0},
                            {{Null(), Null()}, (int64_t)0}};
        static_cast<void>(
                check_function<DataTypeInt64, false>("bitmap_xor_count_v2", input_types, data_set));
    }
    {
        DataSet data_set = {{{&bitmap1, &bitmap2}, (int64_t)2},
                            {{Null(), &bitmap1}, (int64_t)0},
                            {{&bitmap1, Null()}, (int64_t)0},
                            {{Null(), Null()}, (int64_t)0}};
        static_cast<void>(check_function<DataTypeInt64, false>("bitmap_and_not_count_v2",
                                                               input_types, data_set));
    }
}

TEST(function_bitmap_test, function_bitmap_and_not_count_alias) {
    std::string func_name = "bitmap_andnot_count";
    InputTypeSet input_types = {PrimitiveType::TYPE_BITMAP, PrimitiveType::TYPE_BITMAP};
    BitmapValue bitmap1({1, 2, 3});
    BitmapValue bitmap2({3, 4, std::numeric_limits<uint64_t>::min()});
    BitmapValue bitmap3({33, 5, std::numeric_limits<uint64_t>::max()});
    BitmapValue empty_bitmap;

    DataSet data_set = {{{&bitmap1, &empty_bitmap}, (int64_t)3}, //1,2,3
                        {{&bitmap2, Null()}, (int64_t)0},
                        {{&bitmap2, &bitmap3}, (int64_t)3},  //0,3,4
                        {{&bitmap1, &bitmap2}, (int64_t)2}}; //1,2

    static_cast<void>(check_function<DataTypeInt64, true>(func_name, input_types, data_set));
}
TEST(function_bitmap_test, function_bitmap_has_all) {
    std::string func_name = "bitmap_has_all";
    InputTypeSet input_types = {PrimitiveType::TYPE_BITMAP, PrimitiveType::TYPE_BITMAP};

    BitmapValue bitmap1(
            {1, 4, 5, std::numeric_limits<uint64_t>::max(), std::numeric_limits<uint64_t>::min()});
    BitmapValue bitmap2(
            {4, std::numeric_limits<uint64_t>::max(), std::numeric_limits<uint64_t>::min()});
    BitmapValue bitmap3 = BitmapValue({0, 1, 2});
    BitmapValue bitmap4 = BitmapValue({0, 1, 2, std::numeric_limits<uint64_t>::max()});
    BitmapValue bitmap5 = BitmapValue({0, 1, 2});
    BitmapValue empty_bitmap1;
    BitmapValue empty_bitmap2;

    DataSet data_set = {{{&bitmap1, &bitmap2}, uint8_t(true)},
                        {{&empty_bitmap1, &empty_bitmap2}, uint8_t(true)},
                        {{&bitmap3, &bitmap4}, uint8_t(false)},
                        {{&bitmap4, &bitmap5}, uint8_t(true)},
                        {{Null(), &empty_bitmap1}, Null()}};

    static_cast<void>(check_function<DataTypeUInt8, true>(func_name, input_types, data_set));
}

TEST(function_bitmap_test, function_bitmap_from_string) {
    std::string func_name = "bitmap_from_string";
    InputTypeSet input_types = {PrimitiveType::TYPE_VARCHAR};

    BitmapValue bitmap1(1);
    BitmapValue bitmap2({1, 2, 3});
    BitmapValue bitmap3({1, 9999999});
    BitmapValue empty_bitmap;
    BitmapValue bitmap4({0, 1, 2, 3, 4, 5});
    BitmapValue bitmap5({10, 20, 30});

    DataSet data_set = {{{std::string("1")}, &bitmap1},
                        {{std::string("1,2,3")}, &bitmap2},
                        {{std::string("1,9999999")}, &bitmap3},
                        {{std::string("")}, &empty_bitmap},
                        {{std::string("0,1,2,3,4,5")}, &bitmap4},
                        {{std::string("10,20,30")}, &bitmap5},
                        {{std::string("1,abc,3")}, Null()},
                        {{std::string("invalid")}, Null()},
                        {{Null()}, Null()}};

    static_cast<void>(check_function<DataTypeBitMap, true>(func_name, input_types, data_set));
}

TEST(function_bitmap_test, function_bitmap_from_string_multiple_rows) {
    std::string func_name = "bitmap_from_string";
    InputTypeSet input_types = {PrimitiveType::TYPE_VARCHAR};

    BitmapValue bitmap1({1, 2, 3});
    BitmapValue bitmap2({4, 5, 6});
    BitmapValue bitmap3({7, 8, 9});
    BitmapValue bitmap4({10, 11, 12});
    BitmapValue bitmap5({13, 14, 15});
    BitmapValue bitmap6({18, 19, 20});

    DataSet data_set = {
            {{std::string("1,2,3")}, &bitmap1},    {{std::string("4,5,6")}, &bitmap2},
            {{std::string("7,8,9")}, &bitmap3},    {{std::string("10,11,12")}, &bitmap4},
            {{std::string("13,14,15")}, &bitmap5}, {{std::string("16,invalid,17")}, Null()},
            {{std::string("18,19,20")}, &bitmap6}};

    static_cast<void>(check_function<DataTypeBitMap, true>(func_name, input_types, data_set));
}

} // namespace doris
