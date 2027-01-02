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

#include "exprs/function/array/function_array_index.h"

#include <memory>
#include <string>
#include <vector>

#include "core/column/column_const.h"
#include "core/data_type/data_type_number.h"
#include "core/field.h"
#include "core/types.h"
#include "exprs/function/function_test_util.h"
#include "storage/index/index_iterator.h"
#include "storage/index/inverted/inverted_index_reader.h"

namespace doris {

TEST(function_array_index_test, array_contains) {
    std::string func_name = "array_contains";
    TestArray empty_arr;

    // array_contains(Array<Int32>, Int32)
    {
        InputTypeSet input_types = {PrimitiveType::TYPE_ARRAY, PrimitiveType::TYPE_INT,
                                    PrimitiveType::TYPE_INT};

        TestArray vec = {Int32(1), Int32(2), Int32(3)};
        DataSet data_set = {{{vec, 2}, UInt8(1)},
                            {{vec, 4}, UInt8(0)},
                            {{Null(), 1}, Null()},
                            {{empty_arr, 1}, UInt8(0)}};

        static_cast<void>(check_function<DataTypeUInt8, true>(func_name, input_types, data_set));
    }

    // array_contains(Array<Int8>, Int8)
    {
        InputTypeSet input_types = {PrimitiveType::TYPE_ARRAY, PrimitiveType::TYPE_TINYINT,
                                    PrimitiveType::TYPE_TINYINT};

        TestArray vec = {Int8(1), Int8(2), Int8(3)};
        DataSet data_set = {{{vec, Int8(2)}, UInt8(1)},
                            {{vec, Int8(4)}, UInt8(0)},
                            {{Null(), Int8(1)}, Null()},
                            {{empty_arr, Int8(1)}, UInt8(0)}};

        static_cast<void>(check_function<DataTypeUInt8, true>(func_name, input_types, data_set));
    }

    // array_contains(Array<Int64>, Int64)
    {
        InputTypeSet input_types = {PrimitiveType::TYPE_ARRAY, PrimitiveType::TYPE_BIGINT,
                                    PrimitiveType::TYPE_BIGINT};

        TestArray vec = {Int64(1), Int64(2), Int64(3)};
        DataSet data_set = {{{vec, Int64(2)}, UInt8(1)},
                            {{vec, Int64(4)}, UInt8(0)},
                            {{Null(), Int64(1)}, Null()},
                            {{empty_arr, Int64(1)}, UInt8(0)}};

        static_cast<void>(check_function<DataTypeUInt8, true>(func_name, input_types, data_set));
    }

    // array_contains(Array<Int128>, Int128)
    {
        InputTypeSet input_types = {PrimitiveType::TYPE_ARRAY, PrimitiveType::TYPE_LARGEINT,
                                    PrimitiveType::TYPE_LARGEINT};

        TestArray vec = {Int128(11111111111LL), Int128(22222LL), Int128(333LL)};
        DataSet data_set = {{{vec, Int128(11111111111LL)}, UInt8(1)},
                            {{vec, Int128(4)}, UInt8(0)},
                            {{Null(), Int128(1)}, Null()},
                            {{empty_arr, Int128(1)}, UInt8(0)}};

        static_cast<void>(check_function<DataTypeUInt8, true>(func_name, input_types, data_set));
    }

    // array_contains(Array<Float32>, Float32)
    {
        InputTypeSet input_types = {PrimitiveType::TYPE_ARRAY, PrimitiveType::TYPE_FLOAT,
                                    PrimitiveType::TYPE_FLOAT};

        TestArray vec = {float(1.2345), float(2.222), float(3.0)};
        DataSet data_set = {{{vec, float(2.222)}, UInt8(1)},
                            {{vec, float(4)}, UInt8(0)},
                            {{Null(), float(1)}, Null()},
                            {{empty_arr, float(1)}, UInt8(0)}};

        static_cast<void>(check_function<DataTypeUInt8, true>(func_name, input_types, data_set));
    }

    // array_contains(Array<Float64>, Float64)
    {
        InputTypeSet input_types = {PrimitiveType::TYPE_ARRAY, PrimitiveType::TYPE_DOUBLE,
                                    PrimitiveType::TYPE_DOUBLE};

        TestArray vec = {double(1.2345), double(2.222), double(3.0)};
        DataSet data_set = {{{vec, double(2.222)}, UInt8(1)},
                            {{vec, double(4)}, UInt8(0)},
                            {{Null(), double(1)}, Null()},
                            {{empty_arr, double(1)}, UInt8(0)}};

        static_cast<void>(check_function<DataTypeUInt8, true>(func_name, input_types, data_set));
    }

    {
        InputTypeSet input_types = {PrimitiveType::TYPE_ARRAY, PrimitiveType::TYPE_DECIMALV2,
                                    PrimitiveType::TYPE_DECIMALV2};

        TestArray vec = {ut_type::DECIMALV2VALUEFROMDOUBLE(17014116.67),
                         ut_type::DECIMALV2VALUEFROMDOUBLE(-17014116.67),
                         ut_type::DECIMALV2VALUEFROMDOUBLE(0.0)};
        DataSet data_set = {{{vec, ut_type::DECIMALV2VALUEFROMDOUBLE(-17014116.67)}, UInt8(1)},
                            {{vec, ut_type::DECIMALV2VALUEFROMDOUBLE(0)}, UInt8(1)},
                            {{Null(), ut_type::DECIMALV2VALUEFROMDOUBLE(0)}, Null()},
                            {{empty_arr, ut_type::DECIMALV2VALUEFROMDOUBLE(0)}, UInt8(0)}};

        static_cast<void>(check_function<DataTypeUInt8, true>(func_name, input_types, data_set));
    }

    // array_contains(Array<String>, String)
    {
        InputTypeSet input_types = {PrimitiveType::TYPE_ARRAY, PrimitiveType::TYPE_VARCHAR,
                                    PrimitiveType::TYPE_VARCHAR};

        TestArray vec = {std::string("abc"), std::string(""), std::string("def")};
        DataSet data_set = {{{vec, std::string("abc")}, UInt8(1)},
                            {{vec, std::string("aaa")}, UInt8(0)},
                            {{vec, std::string("")}, UInt8(1)},
                            {{Null(), std::string("abc")}, Null()},
                            {{empty_arr, std::string("")}, UInt8(0)}};

        static_cast<void>(check_function<DataTypeUInt8, true>(func_name, input_types, data_set));
    }
}

TEST(function_array_index_test, array_position) {
    std::string func_name = "array_position";
    TestArray empty_arr;

    // array_position(Array<Int32>, Int32)
    {
        InputTypeSet input_types = {PrimitiveType::TYPE_ARRAY, PrimitiveType::TYPE_INT,
                                    PrimitiveType::TYPE_INT};

        TestArray vec = {Int32(1), Int32(2), Int32(3)};
        DataSet data_set = {{{vec, 2}, Int64(2)},
                            {{vec, 4}, Int64(0)},
                            {{Null(), 1}, Null()},
                            {{empty_arr, 1}, Int64(0)}};

        static_cast<void>(check_function<DataTypeInt64, true>(func_name, input_types, data_set));
    }

    // array_position(Array<Int32>, Int32)
    {
        InputTypeSet input_types = {PrimitiveType::TYPE_ARRAY, PrimitiveType::TYPE_INT,
                                    PrimitiveType::TYPE_INT};

        TestArray vec = {Int32(1), Int32(2), Int32(3)};
        DataSet data_set = {{{vec, Int32(2)}, Int64(2)},
                            {{vec, Int32(4)}, Int64(0)},
                            {{Null(), Int32(1)}, Null()},
                            {{empty_arr, Int32(1)}, Int64(0)}};

        static_cast<void>(check_function<DataTypeInt64, true>(func_name, input_types, data_set));
    }

    // array_position(Array<Int8>, Int8)
    {
        InputTypeSet input_types = {PrimitiveType::TYPE_ARRAY, PrimitiveType::TYPE_TINYINT,
                                    PrimitiveType::TYPE_TINYINT};

        TestArray vec = {Int8(1), Int8(2), Int8(3)};
        DataSet data_set = {{{vec, Int8(2)}, Int64(2)},
                            {{vec, Int8(4)}, Int64(0)},
                            {{Null(), Int8(1)}, Null()},
                            {{empty_arr, Int8(1)}, Int64(0)}};

        static_cast<void>(check_function<DataTypeInt64, true>(func_name, input_types, data_set));
    }

    // array_position(Array<Decimal128V2>, Decimal128V2)
    {
        InputTypeSet input_types = {PrimitiveType::TYPE_ARRAY, PrimitiveType::TYPE_DECIMALV2,
                                    PrimitiveType::TYPE_DECIMALV2};

        TestArray vec = {ut_type::DECIMALV2VALUEFROMDOUBLE(17014116.67),
                         ut_type::DECIMALV2VALUEFROMDOUBLE(-17014116.67),
                         ut_type::DECIMALV2VALUEFROMDOUBLE(0)};
        DataSet data_set = {{{vec, ut_type::DECIMALV2VALUEFROMDOUBLE(-17014116.67)}, Int64(2)},
                            {{vec, ut_type::DECIMALV2VALUEFROMDOUBLE(0)}, Int64(3)},
                            {{Null(), ut_type::DECIMALV2VALUEFROMDOUBLE(0)}, Null()},
                            {{empty_arr, ut_type::DECIMALV2VALUEFROMDOUBLE(0)}, Int64(0)}};

        static_cast<void>(check_function<DataTypeInt64, true>(func_name, input_types, data_set));
    }

    // array_position(Array<String>, String)
    {
        InputTypeSet input_types = {PrimitiveType::TYPE_ARRAY, PrimitiveType::TYPE_VARCHAR,
                                    PrimitiveType::TYPE_VARCHAR};

        TestArray vec = {std::string("abc"), std::string(""), std::string("def")};
        DataSet data_set = {{{vec, std::string("abc")}, Int64(1)},
                            {{vec, std::string("aaa")}, Int64(0)},
                            {{vec, std::string("")}, Int64(2)},
                            {{Null(), std::string("abc")}, Null()},
                            {{empty_arr, std::string("")}, Int64(0)}};

        static_cast<void>(check_function<DataTypeInt64, true>(func_name, input_types, data_set));
    }
}

TEST(function_array_index_test, const_arguments) {
    TestArray vec = {Int32(1), Null(), Int32(3), Int32(1)};

    {
        InputTypeSet input_types = {Consted {PrimitiveType::TYPE_ARRAY}, PrimitiveType::TYPE_INT,
                                    PrimitiveType::TYPE_INT};
        DataSet data_set = {{{vec, Int32(1)}, UInt8(1)}};
        static_cast<void>(
                check_function<DataTypeUInt8, true>("array_contains", input_types, data_set));
    }
    {
        InputTypeSet input_types = {PrimitiveType::TYPE_ARRAY, PrimitiveType::TYPE_INT,
                                    Consted {PrimitiveType::TYPE_INT}};
        DataSet data_set = {{{vec, Null()}, Int64(2)}};
        static_cast<void>(
                check_function<DataTypeInt64, true>("array_position", input_types, data_set));
    }
    {
        InputTypeSet input_types = {Consted {PrimitiveType::TYPE_ARRAY}, PrimitiveType::TYPE_INT,
                                    Consted {PrimitiveType::TYPE_INT}};
        DataSet data_set = {{{vec, Int32(1)}, Int64(2)}};
        static_cast<void>(check_function<DataTypeInt64, true>("countequal", input_types, data_set));
    }
}

class MockArrayIndexReader : public segment_v2::InvertedIndexReader {
public:
    MockArrayIndexReader(const TabletIndex& index_meta)
            : segment_v2::InvertedIndexReader(&index_meta, nullptr) {}
    ~MockArrayIndexReader() override = default;
    segment_v2::InvertedIndexReaderType type() override {
        return segment_v2::InvertedIndexReaderType::BKD;
    }
    Status query(const segment_v2::IndexQueryContextPtr& context, const std::string& column_name,
                 const Field& query_value, segment_v2::InvertedIndexQueryType query_type,
                 std::shared_ptr<roaring::Roaring>& bit_map,
                 const InvertedIndexAnalyzerCtx* analyzer_ctx = nullptr) override {
        return Status::OK();
    }
    Status try_query(const segment_v2::IndexQueryContextPtr& context,
                     const std::string& column_name, const Field& query_value,
                     segment_v2::InvertedIndexQueryType query_type, size_t* count) override {
        return Status::OK();
    }
    Status new_iterator(std::unique_ptr<segment_v2::IndexIterator>* iterator) override {
        return Status::OK();
    }
};

class MockArrayIndexIterator : public segment_v2::IndexIterator {
public:
    MockArrayIndexIterator(std::shared_ptr<MockArrayIndexReader> reader) : _reader(reader) {}
    ~MockArrayIndexIterator() override = default;
    segment_v2::IndexReaderPtr get_reader(segment_v2::IndexReaderType reader_type) const override {
        if (std::holds_alternative<segment_v2::InvertedIndexReaderType>(reader_type)) {
            if (std::get<segment_v2::InvertedIndexReaderType>(reader_type) ==
                segment_v2::InvertedIndexReaderType::BKD) {
                return _reader;
            }
        }
        return nullptr;
    }
    Status read_from_index(const segment_v2::IndexParam& param) override {
        queried = true;
        std::get<segment_v2::InvertedIndexParam*>(param)->roaring->add(0);
        return Status::OK();
    }
    Status read_null_bitmap(segment_v2::InvertedIndexQueryCacheHandle* cache_handle) override {
        return Status::OK();
    }
    Result<bool> has_null() override { return false; }

    bool queried = false;

private:
    std::shared_ptr<MockArrayIndexReader> _reader;
};

template <typename Function>
void check_evaluate_inverted_index(bool expect_index_used) {
    Function func;
    auto value_col = ColumnInt64::create();
    value_col->insert_value(9000000000LL);
    ColumnsWithTypeAndName arguments = {{ColumnConst::create(std::move(value_col), 1),
                                         std::make_shared<DataTypeInt64>(), "value"}};
    std::vector<IndexFieldNameAndTypePair> data_type_with_names = {
            {"a", std::make_shared<DataTypeInt64>()}};

    TabletIndex index_meta;
    auto reader = std::make_shared<MockArrayIndexReader>(index_meta);
    auto iter = std::make_unique<MockArrayIndexIterator>(reader);
    std::vector<segment_v2::IndexIterator*> iterators = {iter.get()};

    segment_v2::InvertedIndexResultBitmap bitmap_result;
    auto status = func.evaluate_inverted_index(arguments, data_type_with_names, iterators, 1,
                                               nullptr, bitmap_result);
    ASSERT_TRUE(status.ok()) << status;
    EXPECT_EQ(iter->queried, expect_index_used);
    if (expect_index_used) {
        ASSERT_NE(bitmap_result.get_data_bitmap(), nullptr);
        EXPECT_TRUE(bitmap_result.get_data_bitmap()->contains(0));
    } else {
        EXPECT_TRUE(bitmap_result.is_empty());
    }
}

TEST(function_array_index_test, evaluate_inverted_index) {
    check_evaluate_inverted_index<FunctionArrayIndex<ArrayContainsAction>>(true);
    check_evaluate_inverted_index<FunctionArrayIndex<ArrayPositionAction>>(false);
    check_evaluate_inverted_index<FunctionArrayIndex<ArrayCountEqual>>(false);
}

} // namespace doris
