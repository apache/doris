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
#include <vector>

#include "common/config.h"
#include "common/status.h"
#include "core/column/column_array.h"
#include "core/data_type/data_type_array.h"
#include "core/data_type/data_type_bitmap.h"
#include "core/data_type/data_type_number.h"
#include "core/data_type/data_type_string.h"
#include "core/types.h"
#include "core/value/bitmap_value.h"
#include "exprs/function/function_test_util.h"
#include "util/url_coding.h"

namespace doris {

TEST(function_bitmap_test, bitmap_extrema_uint64) {
    const UInt64 h = UInt64 {1} << 63;
    const UInt64 u = std::numeric_limits<UInt64>::max();
    BitmapValue upper_h(h);
    BitmapValue upper_u(u);
    BitmapValue upper_pair(std::vector<UInt64> {h, u});
    BitmapValue lower_pair(std::vector<UInt64> {0, h - 1});
    BitmapValue empty;
    const InputTypeSet input_types = {PrimitiveType::TYPE_BITMAP};
    DataSet minima = {{{&upper_h}, static_cast<Int128>(h)},
                      {{&upper_u}, static_cast<Int128>(u)},
                      {{&upper_pair}, static_cast<Int128>(h)},
                      {{&lower_pair}, Int128 {0}},
                      {{&empty}, Null()},
                      {{Null()}, Null()}};
    DataSet maxima = {{{&upper_h}, static_cast<Int128>(h)},
                      {{&upper_u}, static_cast<Int128>(u)},
                      {{&upper_pair}, static_cast<Int128>(u)},
                      {{&lower_pair}, static_cast<Int128>(h - 1)},
                      {{&empty}, Null()},
                      {{Null()}, Null()}};
    EXPECT_TRUE((check_function<DataTypeInt128, true>("bitmap_min_v2", input_types, minima)).ok());
    EXPECT_TRUE((check_function<DataTypeInt128, true>("bitmap_max_v2", input_types, maxima)).ok());
}

TEST(function_bitmap_test, bitmap_legacy_extrema_contract) {
    BitmapValue small(UInt64 {20});
    BitmapValue upper_h(UInt64 {1} << 63);
    BitmapValue upper_u(std::numeric_limits<UInt64>::max());
    BitmapValue empty;
    const InputTypeSet input_types = {PrimitiveType::TYPE_BITMAP};
    const DataSet data = {{{&small}, Int64 {20}},
                          {{&upper_h}, std::numeric_limits<Int64>::min()},
                          {{&upper_u}, Int64 {-1}},
                          {{&empty}, Null()},
                          {{Null()}, Null()}};
    for (const auto* name : {"bitmap_min", "bitmap_max"}) {
        EXPECT_TRUE((check_function<DataTypeInt64, true>(name, input_types, data)).ok());
    }
}

TEST(function_bitmap_test, bitmap_dispatch_rejects_wrong_return_type) {
    const ColumnsWithTypeAndName args {{nullptr, std::make_shared<DataTypeBitMap>(), "b"}};
    auto& factory = SimpleFunctionFactory::instance();
    for (const auto* name : {"bitmap_min", "bitmap_max", "bitmap_to_array"}) {
        const bool array = std::string(name) == "bitmap_to_array";
        DataTypePtr old_type = make_nullable(std::make_shared<DataTypeInt64>());
        DataTypePtr new_type = make_nullable(std::make_shared<DataTypeInt128>());
        if (array) {
            old_type = std::make_shared<DataTypeArray>(old_type);
            new_type = std::make_shared<DataTypeArray>(new_type);
        }
        const std::string v2 = std::string(name) + "_v2";
        EXPECT_NE(factory.get_function(name, args, old_type), nullptr);
        EXPECT_NE(factory.get_function(v2, args, new_type), nullptr);
        // The generic factory checks scalar widths at build time. Array widths
        // are checked against the materialized result column at execution time.
        if (!array) {
            EXPECT_THROW(factory.get_function(name, args, new_type), Exception);
            EXPECT_THROW(factory.get_function(v2, args, old_type), Exception);
        }
        auto old_builder = factory.function_creators.at(name)();
        auto new_builder = factory.function_creators.at(v2)();
        auto* old_impl = dynamic_cast<FunctionBuilderImpl*>(old_builder.get());
        auto* new_impl = dynamic_cast<FunctionBuilderImpl*>(new_builder.get());
        ASSERT_NE(old_impl, nullptr);
        ASSERT_NE(new_impl, nullptr);
        EXPECT_TRUE(old_impl->get_return_type(args)->equals(*old_type));
        EXPECT_TRUE(new_impl->get_return_type(args)->equals(*new_type));
    }
}

TEST(function_bitmap_test, function_bitmap_min_test) {
    std::string func_name = "bitmap_min";
    InputTypeSet input_types = {PrimitiveType::TYPE_BITMAP};

    BitmapValue bitmap1(1);
    BitmapValue bitmap2({1, 9999999});
    BitmapValue empty_bitmap;
    DataSet data_set = {{{&bitmap1}, Int64 {1}},
                        {{&bitmap2}, Int64 {1}},
                        {{&empty_bitmap}, Null()},
                        {{Null()}, Null()}};

    EXPECT_TRUE((check_function<DataTypeInt64, true>(func_name, input_types, data_set)).ok());
}
TEST(function_bitmap_test, function_bitmap_max_test) {
    std::string func_name = "bitmap_max";
    InputTypeSet input_types = {PrimitiveType::TYPE_BITMAP};

    BitmapValue bitmap1(1);
    BitmapValue bitmap2({1, 9999999});
    BitmapValue empty_bitmap;
    DataSet data_set = {{{&bitmap1}, Int64 {1}},
                        {{&bitmap2}, Int64 {9999999}},
                        {{&empty_bitmap}, Null()},
                        {{Null()}, Null()}};

    EXPECT_TRUE((check_function<DataTypeInt64, true>(func_name, input_types, data_set)).ok());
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

TEST(function_bitmap_test, function_bitmap_to_base64) {
    config::Register::Field field("bool", "enable_set_in_bitmap_value",
                                  &config::enable_set_in_bitmap_value, "false", false);
    config::Register::_s_field_map->insert(
            std::make_pair(std::string("enable_set_in_bitmap_value"), field));

    config::Register::Field field_ser_ver("int16_t", "bitmap_serialize_version",
                                          &config::bitmap_serialize_version, "1", false);
    config::Register::_s_field_map->insert(
            std::make_pair(std::string("bitmap_serialize_version"), field_ser_ver));

    std::string func_name = "bitmap_to_base64";
    InputTypeSet input_types = {PrimitiveType::TYPE_BITMAP};

    EXPECT_TRUE(config::set_config("enable_set_in_bitmap_value", "false", false, true).ok());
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

    EXPECT_TRUE(config::set_config("enable_set_in_bitmap_value", "true", false, true).ok());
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
    EXPECT_TRUE(config::set_config("bitmap_serialize_version", "2", false, true).ok());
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

TEST(function_bitmap_test, function_bitmap_from_base64) {
    config::Register::Field field("bool", "enable_set_in_bitmap_value",
                                  &config::enable_set_in_bitmap_value, "false", false);
    config::Register::_s_field_map->insert(
            std::make_pair(std::string("enable_set_in_bitmap_value"), field));

    config::Register::Field field_ser_ver("int16_t", "bitmap_serialize_version",
                                          &config::bitmap_serialize_version, "1", false);
    config::Register::_s_field_map->insert(
            std::make_pair(std::string("bitmap_serialize_version"), field_ser_ver));

    std::string func_name = "bitmap_from_base64";
    InputTypeSet input_types = {PrimitiveType::TYPE_VARCHAR};

    EXPECT_TRUE(config::set_config("enable_set_in_bitmap_value", "false", false, true).ok());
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

    EXPECT_TRUE(config::set_config("enable_set_in_bitmap_value", "true", false, true).ok());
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
        EXPECT_TRUE(config::set_config("bitmap_serialize_version", "1", false, true).ok());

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
        EXPECT_TRUE(config::set_config("bitmap_serialize_version", "2", false, true).ok());

        std::string base64_32_v2(
                "DAI6MAAAAQAAAAAAIAAQAAAAAAABAAIAAwAEAAUABgAHAAgACQAKAAsADAANAA4ADwAQABEAEgATABQAFQ"
                "AWABcAGAAZABoAGwAcAB0AHgAfACAA");
        std::string base64_64_v2(
                "DQIAAAAAAjowAAABAAAAAAAfABAAAAAAAAEAAgADAAQABQAGAAcACAAJAAoACwAMAA0ADgAPABAAEQASAB"
                "MAFAAVABYAFwAYABkAGgAbABwAHQAeAB8AAQAAAAEBAAAAAAAAAA==");
        DataSet data_set = {{{base64_32_v2}, &bitmap32_3}, {{base64_64_v2}, &bitmap64_3}};
        static_cast<void>(check_function<DataTypeBitMap, true>(func_name, input_types, data_set));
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
        const auto old_config = config::enable_set_in_bitmap_value;
        config::enable_set_in_bitmap_value = true;
        BitmapValue short_bitmap1({1, 2});
        BitmapValue short_bitmap2({2, 3, 4, 5});
        EXPECT_EQ(short_bitmap1.get_type_code(), BitmapTypeCode::SET);
        EXPECT_EQ(short_bitmap2.get_type_code(), BitmapTypeCode::SET);

        DataSet set_data_set = {{{&short_bitmap1, &short_bitmap2}, (int64_t)5}};
        static_cast<void>(
                check_function<DataTypeInt64, true>(func_name, input_types, set_data_set));
        config::enable_set_in_bitmap_value = old_config;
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

TEST(function_bitmap_test, bitmap_to_array_uint64) {
    const UInt64 h = UInt64 {1} << 63;
    for (bool nullable : {false, true}) {
        auto values = ColumnBitmap::create();
        values->insert_value(BitmapValue(std::vector<UInt64> {20, 30, h}));
        values->insert_value(BitmapValue());
        values->insert_value(BitmapValue());
        DataTypePtr input_type = std::make_shared<DataTypeBitMap>();
        ColumnPtr input = std::move(values);
        if (nullable) {
            input_type = make_nullable(input_type);
            auto nulls = ColumnUInt8::create(3, 0);
            nulls->get_data()[2] = 1;
            input = ColumnNullable::create(std::move(input), std::move(nulls));
        }
        DataTypePtr output_type =
                std::make_shared<DataTypeArray>(make_nullable(std::make_shared<DataTypeInt128>()));
        if (nullable) output_type = make_nullable(output_type);
        Block block;
        block.insert({input, input_type, "b"});
        auto function = SimpleFunctionFactory::instance().get_function(
                "bitmap_to_array_v2", block.get_columns_with_type_and_name(), output_type);
        ASSERT_NE(function, nullptr);
        ASSERT_EQ(function->get_return_type()->get_name(), output_type->get_name());
        FunctionUtils utils(output_type, {input_type}, false);
        auto* context = utils.get_fn_ctx();
        context->set_constant_cols({nullptr});
        ASSERT_TRUE(
                function->open(context, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL).ok());
        ASSERT_TRUE(
                function->open(context, FunctionContext::FunctionStateScope::THREAD_LOCAL).ok());
        block.insert({nullptr, output_type, "result"});
        ASSERT_TRUE(function->execute(context, block, {0}, 1, 3).ok());
        EXPECT_TRUE(
                function->close(context, FunctionContext::FunctionStateScope::THREAD_LOCAL).ok());
        EXPECT_TRUE(
                function->close(context, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL).ok());
        const IColumn* result = block.get_by_position(1).column.get();
        if (nullable) {
            const auto& outer = assert_cast<const ColumnNullable&>(*result);
            ASSERT_EQ(outer.get_null_map_data().size(), 3);
            EXPECT_EQ(outer.get_null_map_data()[0], 0);
            EXPECT_EQ(outer.get_null_map_data()[1], 0);
            EXPECT_EQ(outer.get_null_map_data()[2], 1);
            result = &outer.get_nested_column();
        }
        const auto& array = assert_cast<const ColumnArray&>(*result);
        ASSERT_EQ(array.get_offsets().size(), 3);
        EXPECT_EQ(array.get_offsets()[0], 3);
        EXPECT_EQ(array.get_offsets()[1], 3);
        EXPECT_EQ(array.get_offsets()[2], 3);
        const auto& nested = assert_cast<const ColumnNullable&>(array.get_data());
        const auto& data = assert_cast<const ColumnInt128&>(nested.get_nested_column()).get_data();
        ASSERT_EQ(data.size(), 3);
        EXPECT_EQ(data[0], Int128 {20});
        EXPECT_EQ(data[1], Int128 {30});
        EXPECT_EQ(data[2], static_cast<Int128>(h));
        for (UInt8 null : nested.get_null_map_data()) EXPECT_EQ(null, 0);
    }
}

TEST(function_bitmap_test, bitmap_to_array_legacy_contract) {
    const UInt64 h = UInt64 {1} << 63;
    for (bool nullable : {false, true}) {
        auto values = ColumnBitmap::create();
        values->insert_value(BitmapValue(std::vector<UInt64> {20, 30, h}));
        values->insert_value(BitmapValue());
        values->insert_value(BitmapValue());
        DataTypePtr input_type = std::make_shared<DataTypeBitMap>();
        ColumnPtr input = std::move(values);
        if (nullable) {
            input_type = make_nullable(input_type);
            auto nulls = ColumnUInt8::create(3, 0);
            nulls->get_data()[2] = 1;
            input = ColumnNullable::create(std::move(input), std::move(nulls));
        }
        DataTypePtr output_type =
                std::make_shared<DataTypeArray>(make_nullable(std::make_shared<DataTypeInt64>()));
        if (nullable) output_type = make_nullable(output_type);
        Block block;
        block.insert({input, input_type, "b"});
        auto function = SimpleFunctionFactory::instance().get_function(
                "bitmap_to_array", block.get_columns_with_type_and_name(), output_type);
        ASSERT_NE(function, nullptr);
        ASSERT_EQ(function->get_return_type()->get_name(), output_type->get_name());
        FunctionUtils utils(output_type, {input_type}, false);
        auto* context = utils.get_fn_ctx();
        context->set_constant_cols({nullptr});
        ASSERT_TRUE(
                function->open(context, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL).ok());
        ASSERT_TRUE(
                function->open(context, FunctionContext::FunctionStateScope::THREAD_LOCAL).ok());
        block.insert({nullptr, output_type, "result"});
        ASSERT_TRUE(function->execute(context, block, {0}, 1, 3).ok());
        EXPECT_TRUE(
                function->close(context, FunctionContext::FunctionStateScope::THREAD_LOCAL).ok());
        EXPECT_TRUE(
                function->close(context, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL).ok());
        const IColumn* result = block.get_by_position(1).column.get();
        if (nullable) {
            const auto& outer = assert_cast<const ColumnNullable&>(*result);
            ASSERT_EQ(outer.get_null_map_data().size(), 3);
            EXPECT_EQ(outer.get_null_map_data()[0], 0);
            EXPECT_EQ(outer.get_null_map_data()[1], 0);
            EXPECT_EQ(outer.get_null_map_data()[2], 1);
            result = &outer.get_nested_column();
        }
        const auto& array = assert_cast<const ColumnArray&>(*result);
        ASSERT_EQ(array.get_offsets().size(), 3);
        EXPECT_EQ(array.get_offsets()[0], 3);
        EXPECT_EQ(array.get_offsets()[1], 3);
        EXPECT_EQ(array.get_offsets()[2], 3);
        const auto& nested = assert_cast<const ColumnNullable&>(array.get_data());
        const auto& data = assert_cast<const ColumnInt64&>(nested.get_nested_column()).get_data();
        ASSERT_EQ(data.size(), 3);
        EXPECT_EQ(data[0], Int64 {20});
        EXPECT_EQ(data[1], Int64 {30});
        EXPECT_EQ(data[2], static_cast<Int64>(h));
        for (UInt8 null : nested.get_null_map_data()) EXPECT_EQ(null, 0);
    }
}

TEST(function_bitmap_test, bitmap_from_array_largeint_range) {
    const Int128 h = static_cast<Int128>(UInt64 {1} << 63);
    const Int128 u = static_cast<Int128>(std::numeric_limits<UInt64>::max());
    BitmapValue valid(std::vector<UInt64> {0, static_cast<UInt64>(h), static_cast<UInt64>(u)});
    BitmapValue next(UInt64 {30});
    BitmapValue empty;
    const InputTypeSet input_types = {PrimitiveType::TYPE_ARRAY, PrimitiveType::TYPE_LARGEINT};
    DataSet data = {{{AnyType(TestArray {Int128 {0}, h, u})}, &valid},
                    {{AnyType(TestArray {})}, &empty},
                    {{Null()}, Null()},
                    {{AnyType(TestArray {Int128 {30}})}, &next},
                    {{AnyType(TestArray {Int128 {1}, Null()})}, Null()},
                    {{AnyType(TestArray {Int128 {30}})}, &next},
                    {{AnyType(TestArray {Int128 {-1}})}, Null()},
                    {{AnyType(TestArray {Int128 {30}})}, &next},
                    {{AnyType(TestArray {u + 1})}, Null()},
                    {{AnyType(TestArray {Int128 {30}})}, &next}};
    EXPECT_TRUE(
            (check_function<DataTypeBitMap, true>("bitmap_from_array", input_types, data)).ok());
}

TEST(function_bitmap_test, bitmap_to_array_output_width) {
    constexpr size_t member_count = 65536;
    std::vector<UInt64> members;
    members.reserve(member_count);
    for (UInt64 value = 0; value < member_count; ++value) members.push_back(value);
    auto input = ColumnBitmap::create();
    input->insert_value(BitmapValue(members));
    auto input_type = std::make_shared<DataTypeBitMap>();
    Block block;
    block.insert({std::move(input), input_type, "b"});
    auto builder = SimpleFunctionFactory::instance().function_creators.at("bitmap_to_array_v2")();
    const auto* implementation = dynamic_cast<const FunctionBuilderImpl*>(builder.get());
    ASSERT_NE(implementation, nullptr);
    auto output_type = implementation->get_return_type(block.get_columns_with_type_and_name());
    auto function = builder->build(block.get_columns_with_type_and_name(), output_type);
    ASSERT_NE(function, nullptr);
    FunctionUtils utils(output_type, {input_type}, false);
    auto* context = utils.get_fn_ctx();
    context->set_constant_cols({nullptr});
    ASSERT_TRUE(function->open(context, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL).ok());
    ASSERT_TRUE(function->open(context, FunctionContext::FunctionStateScope::THREAD_LOCAL).ok());
    block.insert({nullptr, output_type, "result"});
    ASSERT_TRUE(function->execute(context, block, {0}, 1, 1).ok());
    EXPECT_TRUE(function->close(context, FunctionContext::FunctionStateScope::THREAD_LOCAL).ok());
    EXPECT_TRUE(function->close(context, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL).ok());
    const auto& result = assert_cast<const ColumnArray&>(*block.get_by_position(1).column);
    const auto& values = assert_cast<const ColumnNullable&>(result.get_data()).get_nested_column();
    ASSERT_EQ(values.size(), member_count);
    RecordProperty("bitmap_array_numeric_output_bytes", std::to_string(values.byte_size()));
    EXPECT_EQ(values.byte_size(), member_count * sizeof(Int128));
}

} // namespace doris
