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

#include "exprs/aggregate/aggregate_function_min_max.h"

#include <gtest/gtest.h>

#include <array>
#include <cstdint>
#include <cstring>
#include <memory>
#include <string>
#include <vector>

#include "agent/be_exec_version_manager.h"
#include "core/arena.h"
#include "core/column/column_decimal.h"
#include "core/column/column_fixed_length_object.h"
#include "core/column/column_nullable.h"
#include "core/column/column_string.h"
#include "core/column/column_struct.h"
#include "core/column/column_vector.h"
#include "core/data_type/data_type_array.h"
#include "core/data_type/data_type_date.h"
#include "core/data_type/data_type_date_or_datetime_v2.h"
#include "core/data_type/data_type_date_time.h"
#include "core/data_type/data_type_decimal.h"
#include "core/data_type/data_type_ipv4.h"
#include "core/data_type/data_type_ipv6.h"
#include "core/data_type/data_type_nullable.h"
#include "core/data_type/data_type_number.h"
#include "core/data_type/data_type_string.h"
#include "core/data_type/data_type_struct.h"
#include "core/data_type/data_type_timestamp_ns.h"
#include "core/data_type/data_type_timestamptz.h"
#include "core/data_type/data_type_uuid.h"
#include "core/field.h"
#include "core/string_buffer.hpp"
#include "exprs/aggregate/aggregate_function_simple_factory.h"

namespace doris {

class SingleValueDataStringTest : public testing::Test {
protected:
    void set_value(SingleValueDataString& data, const std::string& value) {
        auto column = ColumnString::create();
        column->insert_data(value.data(), value.size());
        data.set(*column, 0, arena);
    }

    std::string get_value(const SingleValueDataString& data) {
        auto column = ColumnString::create();
        data.insert_result_into(*column);
        return column->get_data_at(0).to_string();
    }

    Arena arena;
};

TEST_F(SingleValueDataStringTest, DefaultNotHas) {
    SingleValueDataString data;
    ASSERT_FALSE(data.has());
}

TEST_F(SingleValueDataStringTest, ResetWhenNoValue) {
    SingleValueDataString data;
    // reset on empty should not crash
    data.reset();
    ASSERT_FALSE(data.has());
}

TEST_F(SingleValueDataStringTest, SetSmallString) {
    SingleValueDataString data;
    std::string small = "hello";
    set_value(data, small);
    ASSERT_TRUE(data.has());
    ASSERT_EQ(get_value(data), small);
}

TEST_F(SingleValueDataStringTest, SetLargeString) {
    SingleValueDataString data;
    // Create a string larger than MAX_SMALL_STRING_SIZE
    std::string large(SingleValueDataString::MAX_SMALL_STRING_SIZE + 10, 'x');
    set_value(data, large);
    ASSERT_TRUE(data.has());
    ASSERT_EQ(get_value(data), large);
}

TEST_F(SingleValueDataStringTest, ResetAfterSet) {
    SingleValueDataString data;
    std::string s = "test";
    set_value(data, s);
    ASSERT_TRUE(data.has());
    data.reset();
    ASSERT_FALSE(data.has());
}

TEST_F(SingleValueDataStringTest, SetIfSmaller) {
    SingleValueDataString data;
    std::string a = "banana";
    std::string b = "apple";

    set_value(data, a);
    ASSERT_EQ(get_value(data), a);

    SingleValueDataString other;
    set_value(other, b);

    ASSERT_TRUE(data.set_if_smaller(other, arena));
    ASSERT_EQ(get_value(data), b);

    // "apple" is not less than "apple"
    ASSERT_FALSE(data.set_if_smaller(other, arena));
}

TEST_F(SingleValueDataStringTest, SetIfGreater) {
    SingleValueDataString data;
    std::string a = "apple";
    std::string b = "banana";

    set_value(data, a);

    SingleValueDataString other;
    set_value(other, b);

    ASSERT_TRUE(data.set_if_greater(other, arena));
    ASSERT_EQ(get_value(data), b);

    ASSERT_FALSE(data.set_if_greater(other, arena));
}

TEST_F(SingleValueDataStringTest, SetFromState) {
    SingleValueDataString data;
    SingleValueDataString src;
    std::string s = "first";
    set_value(src, s);

    data.set(src, arena);
    ASSERT_TRUE(data.has());
    ASSERT_EQ(get_value(data), s);

    SingleValueDataString other;
    std::string s2 = "second";
    set_value(other, s2);
    data.set(other, arena);
    ASSERT_EQ(get_value(data), s2);
}

TEST_F(SingleValueDataStringTest, WriteReadSmallString) {
    SingleValueDataString data;
    std::string s = "serialize_me";
    set_value(data, s);

    // Write
    auto col_write = ColumnString::create();
    BufferWritable writer(*col_write);
    auto data_type = std::make_shared<DataTypeString>();
    data.write(writer, data_type, -1);
    writer.commit();

    // Read
    auto ref = col_write->get_data_at(0);
    BufferReadable reader(ref);
    SingleValueDataString data2;
    data2.read(reader, data_type, -1, arena);

    ASSERT_TRUE(data2.has());
    ASSERT_EQ(get_value(data2), s);
}

TEST_F(SingleValueDataStringTest, WriteReadLargeString) {
    SingleValueDataString data;
    std::string s(SingleValueDataString::MAX_SMALL_STRING_SIZE + 20, 'L');
    set_value(data, s);

    auto col_write = ColumnString::create();
    BufferWritable writer(*col_write);
    auto data_type = std::make_shared<DataTypeString>();
    data.write(writer, data_type, -1);
    writer.commit();

    auto ref = col_write->get_data_at(0);
    BufferReadable reader(ref);
    SingleValueDataString data2;
    data2.read(reader, data_type, -1, arena);

    ASSERT_TRUE(data2.has());
    ASSERT_EQ(get_value(data2), s);
}

TEST_F(SingleValueDataStringTest, WriteReadNoValue) {
    SingleValueDataString data;

    auto col_write = ColumnString::create();
    BufferWritable writer(*col_write);
    auto data_type = std::make_shared<DataTypeString>();
    data.write(writer, data_type, -1);
    writer.commit();

    auto ref = col_write->get_data_at(0);
    BufferReadable reader(ref);
    SingleValueDataString data2;
    data2.read(reader, data_type, -1, arena);

    ASSERT_FALSE(data2.has());
}

TEST_F(SingleValueDataStringTest, InsertResultIntoWithValue) {
    SingleValueDataString data;
    std::string s = "result";
    set_value(data, s);

    auto col = ColumnString::create();
    data.insert_result_into(*col);
    ASSERT_EQ(col->size(), 1);
    auto ref = col->get_data_at(0);
    ASSERT_EQ(std::string(ref.data, ref.size), s);
}

TEST_F(SingleValueDataStringTest, InsertResultIntoWithoutValue) {
    SingleValueDataString data;
    auto col = ColumnString::create();
    data.insert_result_into(*col);
    ASSERT_EQ(col->size(), 1);
    // Default is empty string
    auto ref = col->get_data_at(0);
    ASSERT_EQ(ref.size, 0);
}

TEST_F(SingleValueDataStringTest, LargeStringRealloc) {
    SingleValueDataString data;
    // First large allocation
    std::string s1(SingleValueDataString::MAX_SMALL_STRING_SIZE + 10, 'A');
    set_value(data, s1);
    ASSERT_EQ(get_value(data), s1);

    // Second larger allocation triggers realloc
    std::string s2(SingleValueDataString::MAX_SMALL_STRING_SIZE + 200, 'B');
    set_value(data, s2);
    ASSERT_EQ(get_value(data), s2);
}

TEST_F(SingleValueDataStringTest, SizeStaticAssert) {
    static_assert(sizeof(SingleValueDataString) == SingleValueDataString::AUTOMATIC_STORAGE_SIZE);
}

TEST(SingleValueDataColumnTest, OwnsValueAndCreatesColumnLazily) {
    auto array_type = std::make_shared<DataTypeArray>(std::make_shared<DataTypeInt32>());
    SingleValueDataColumn data;
    EXPECT_FALSE(data.has());
    EXPECT_EQ(data.allocated_bytes(), 0);

    auto source = array_type->create_column();
    source->insert(Field::create_field<TYPE_ARRAY>(
            Array {Field::create_field<TYPE_INT>(1), Field::create_field<TYPE_INT>(2)}));
    Arena arena;
    data.set(*source, 0, arena);
    ASSERT_TRUE(data.has());

    source->clear();
    auto result = array_type->create_column();
    data.insert_result_into(*result);
    ASSERT_EQ(result->size(), 1);
    EXPECT_EQ((*result)[0],
              Field::create_field<TYPE_ARRAY>(
                      Array {Field::create_field<TYPE_INT>(1), Field::create_field<TYPE_INT>(2)}));
}

TEST(SingleValueDataColumnTest, AllocationDoesNotScaleWithSourceRows) {
    constexpr size_t large_source_rows = 4096;
    auto array_type = std::make_shared<DataTypeArray>(std::make_shared<DataTypeInt32>());
    auto create_source = [&](size_t rows) {
        auto source = array_type->create_column();
        const auto value = Field::create_field<TYPE_ARRAY>(
                Array {Field::create_field<TYPE_INT>(1), Field::create_field<TYPE_INT>(2)});
        for (size_t i = 0; i < rows; ++i) {
            source->insert(value);
        }
        return source;
    };

    auto single_row_source = create_source(1);
    auto large_source = create_source(large_source_rows);
    ASSERT_GT(large_source->allocated_bytes(), single_row_source->allocated_bytes());

    Arena arena;
    SingleValueDataColumn single_row_state;
    single_row_state.set(*single_row_source, 0, arena);
    SingleValueDataColumn large_source_state;
    large_source_state.set(*large_source, large_source_rows - 1, arena);

    EXPECT_EQ(large_source_state.allocated_bytes(), single_row_state.allocated_bytes());
    EXPECT_LT(large_source_state.allocated_bytes(), large_source->allocated_bytes());

    auto result = array_type->create_column();
    large_source_state.insert_result_into(*result);
    ASSERT_EQ(result->size(), 1);
    EXPECT_EQ((*result)[0], (*large_source)[large_source_rows - 1]);
}

TEST(SingleValueDataColumnTest, CompareCopyAndSerialize) {
    auto array_type = std::make_shared<DataTypeArray>(std::make_shared<DataTypeInt32>());
    const int be_exec_version = BeExecVersionManager::get_newest_version();
    auto source = array_type->create_column();
    source->insert(Field::create_field<TYPE_ARRAY>(Array {Field::create_field<TYPE_INT>(2)}));
    source->insert(Field::create_field<TYPE_ARRAY>(Array {Field::create_field<TYPE_INT>(1)}));

    Arena arena;
    SingleValueDataColumn data;
    EXPECT_TRUE(data.set_if_smaller(*source, 0, arena));
    EXPECT_TRUE(data.set_if_smaller(*source, 1, arena));
    EXPECT_TRUE(data.is_equal_to(*source, 1));

    SingleValueDataColumn copied;
    copied.set(data, arena);
    data.reset();
    ASSERT_TRUE(copied.has());

    auto serialized = ColumnString::create();
    BufferWritable writer(*serialized);
    copied.write(writer, array_type, be_exec_version);
    writer.commit();

    SingleValueDataColumn restored;
    BufferReadable reader(serialized->get_data_at(0));
    restored.read(reader, array_type, be_exec_version, arena);
    auto result = array_type->create_column();
    restored.insert_result_into(*result);
    ASSERT_EQ(result->size(), 1);
    EXPECT_EQ((*result)[0],
              Field::create_field<TYPE_ARRAY>(Array {Field::create_field<TYPE_INT>(1)}));
}

namespace min_max_serialization_test_detail {

struct PoisonedStateGuard {
    const IAggregateFunction* fn;
    AggregateDataPtr place;

    PoisonedStateGuard(Arena& arena, const IAggregateFunction& function, uint8_t poison)
            : fn(&function),
              place(arena.aligned_alloc(function.size_of_data(), function.align_of_data())) {
        std::memset(place, poison, function.size_of_data());
        fn->create(place);
    }

    ~PoisonedStateGuard() { fn->destroy(place); }

    PoisonedStateGuard(const PoisonedStateGuard&) = delete;
    PoisonedStateGuard& operator=(const PoisonedStateGuard&) = delete;
};

MutableColumnPtr create_poisoned_fixed_column(size_t item_size, size_t prealloc_rows,
                                              uint8_t poison) {
    auto col = ColumnFixedLengthObject::create(item_size);
    col->resize(prealloc_rows);
    std::memset(col->get_data().data(), poison, prealloc_rows * item_size);
    col->clear();
    return col;
}

void expect_bytes_zero(const ColumnFixedLengthObject& col, size_t row, size_t begin, size_t end,
                       const char* label) {
    const auto* slot = col.get_data().data() + row * col.item_size();
    for (size_t offset = begin; offset < end; ++offset) {
        EXPECT_EQ(slot[offset], 0) << label << " row=" << row << " offset=" << offset
                                   << " item_size=" << col.item_size();
    }
}

template <PrimitiveType PT>
MutableColumnPtr make_typed_column(
        const DataTypePtr& type,
        const std::vector<typename PrimitiveTypeTraits<PT>::CppType>& values) {
    auto col = type->create_column();
    auto& typed = assert_cast<typename PrimitiveTypeTraits<PT>::ColumnType&>(*col);
    for (const auto& v : values) {
        typed.insert_value(v);
    }
    return col;
}

template <PrimitiveType PT, typename Data>
typename PrimitiveTypeTraits<PT>::CppType extract_single_value_result(
        const AggregateFunctionsSingleValue<Data>& fn, const DataTypePtr& type,
        ConstAggregateDataPtr place) {
    auto out = type->create_column();
    fn.insert_result_into(place, *out);
    return assert_cast<const typename PrimitiveTypeTraits<PT>::ColumnType&>(*out).get_data()[0];
}

template <PrimitiveType PT, typename Data>
void verify_fixed_batch_and_single_serialization(
        const AggregateFunctionsSingleValue<Data>& fn, const DataTypePtr& type,
        const std::vector<AggregateDataPtr>& places,
        const typename PrimitiveTypeTraits<PT>::CppType& expected_merged, size_t pad_begin,
        size_t pad_end) {
    Arena arena;
    auto ser_col = create_poisoned_fixed_column(sizeof(Data), 4, 0x55);
    fn.serialize_to_column(places, 0, ser_col, places.size());
    const auto& ser_fixed = assert_cast<const ColumnFixedLengthObject&>(*ser_col);
    ASSERT_EQ(ser_fixed.size(), 3);
    expect_bytes_zero(ser_fixed, 0, pad_begin, pad_end, "serialize_to_column populated");
    expect_bytes_zero(ser_fixed, 1, 0, sizeof(Data), "serialize_to_column empty");
    expect_bytes_zero(ser_fixed, 2, 0, sizeof(Data), "serialize_to_column reset");

    PoisonedStateGuard restored(arena, fn, 0xCC);
    fn.deserialize_from_column_row(restored.place, ser_fixed, 0, arena);
    EXPECT_EQ(extract_single_value_result<PT>(fn, type, restored.place), expected_merged);

    PoisonedStateGuard restored_empty(arena, fn, 0xCC);
    fn.deserialize_from_column_row(restored_empty.place, ser_fixed, 1, arena);
    EXPECT_FALSE(fn.data(restored_empty.place).has());
    fn.deserialize_from_column_row(restored_empty.place, ser_fixed, 2, arena);
    EXPECT_FALSE(fn.data(restored_empty.place).has());

    auto single_col = create_poisoned_fixed_column(sizeof(Data), 4, 0x55);
    fn.serialize_without_key_to_column(places[0], *single_col);
    fn.serialize_without_key_to_column(places[1], *single_col);
    fn.serialize_without_key_to_column(places[2], *single_col);
    const auto& single_fixed = assert_cast<const ColumnFixedLengthObject&>(*single_col);
    ASSERT_EQ(single_fixed.size(), 3);
    expect_bytes_zero(single_fixed, 0, pad_begin, pad_end,
                      "serialize_without_key_to_column populated");
    expect_bytes_zero(single_fixed, 1, 0, sizeof(Data), "serialize_without_key_to_column empty");
    expect_bytes_zero(single_fixed, 2, 0, sizeof(Data), "serialize_without_key_to_column reset");
}

template <PrimitiveType PT, typename Data>
MutableColumnPtr verify_fixed_streaming_serialization(
        const AggregateFunctionsSingleValue<Data>& fn, const DataTypePtr& type,
        const IColumn* const* cols,
        const std::vector<typename PrimitiveTypeTraits<PT>::CppType>& values, size_t pad_begin,
        size_t pad_end) {
    Arena arena;
    auto stream_col = create_poisoned_fixed_column(sizeof(Data), values.size() + 2, 0x55);
    fn.streaming_agg_serialize_to_column(const_cast<const IColumn**>(cols), stream_col,
                                         values.size(), arena);
    const auto& stream_fixed = assert_cast<const ColumnFixedLengthObject&>(*stream_col);
    EXPECT_EQ(stream_fixed.size(), values.size());
    for (size_t row = 0; row < values.size(); ++row) {
        expect_bytes_zero(stream_fixed, row, pad_begin, pad_end,
                          "streaming_agg_serialize_to_column");
        PoisonedStateGuard restored(arena, fn, 0xCC);
        fn.deserialize_from_column_row(restored.place, stream_fixed, row, arena);
        EXPECT_EQ(extract_single_value_result<PT>(fn, type, restored.place), values[row]);
    }
    return stream_col;
}

template <typename Data>
void verify_fixed_determinism(const AggregateFunctionsSingleValue<Data>& fn,
                              const IColumn* const* cols) {
    auto serialize_with_poison = [&](uint8_t arena_poison, uint8_t col_poison) {
        Arena arena;
        PoisonedStateGuard populated(arena, fn, arena_poison);
        fn.add(populated.place, const_cast<const IColumn**>(cols), 0, arena);
        fn.add(populated.place, const_cast<const IColumn**>(cols), 1, arena);
        PoisonedStateGuard empty_state(arena, fn, arena_poison);
        PoisonedStateGuard reset_state(arena, fn, arena_poison);
        fn.add(reset_state.place, const_cast<const IColumn**>(cols), 0, arena);
        fn.reset(reset_state.place);

        auto col = create_poisoned_fixed_column(sizeof(Data), 4, col_poison);
        std::vector<AggregateDataPtr> places = {populated.place, empty_state.place,
                                                reset_state.place};
        fn.serialize_to_column(places, 0, col, places.size());
        return col;
    };

    auto col_a = serialize_with_poison(0xAA, 0x55);
    auto col_b = serialize_with_poison(0x33, 0x77);
    const auto& fixed_a = assert_cast<const ColumnFixedLengthObject&>(*col_a);
    const auto& fixed_b = assert_cast<const ColumnFixedLengthObject&>(*col_b);
    ASSERT_EQ(fixed_a.get_data().size(), fixed_b.get_data().size());
    EXPECT_EQ(std::memcmp(fixed_a.get_data().data(), fixed_b.get_data().data(),
                          fixed_a.get_data().size()),
              0);
}

template <PrimitiveType PT, typename Data>
void verify_fixed_legacy_dirty_padding_compat(
        const AggregateFunctionsSingleValue<Data>& fn, const DataTypePtr& type,
        const IColumn& stream_col,
        const std::vector<typename PrimitiveTypeTraits<PT>::CppType>& values,
        const typename PrimitiveTypeTraits<PT>::CppType& expected_merged, size_t pad_begin,
        size_t pad_end) {
    auto legacy_col = stream_col.clone();
    auto& legacy_fixed = assert_cast<ColumnFixedLengthObject&>(*legacy_col);
    for (size_t row = 0; row < legacy_fixed.size(); ++row) {
        if (pad_end > pad_begin) {
            std::memset(legacy_fixed.get_data().data() + row * sizeof(Data) + pad_begin, 0xFF,
                        pad_end - pad_begin);
        }
    }

    Arena arena;
    PoisonedStateGuard merged_range(arena, fn, 0xAA);
    fn.deserialize_and_merge_from_column_range(merged_range.place, legacy_fixed, 0, 1, arena);
    EXPECT_EQ(extract_single_value_result<PT>(fn, type, merged_range.place), expected_merged);

    PoisonedStateGuard merged_vec_state(arena, fn, 0xAA);
    std::vector<AggregateDataPtr> vec_places = {merged_vec_state.place, merged_vec_state.place};
    fn.deserialize_and_merge_vec(vec_places.data(), 0, nullptr, &legacy_fixed, arena, 2);
    EXPECT_EQ(extract_single_value_result<PT>(fn, type, merged_vec_state.place), expected_merged);

    PoisonedStateGuard merged_sel_state(arena, fn, 0xAA);
    std::vector<AggregateDataPtr> sel_places = {merged_sel_state.place, nullptr};
    fn.deserialize_and_merge_vec_selected(sel_places.data(), 0, nullptr, &legacy_fixed, arena, 2);
    EXPECT_EQ(extract_single_value_result<PT>(fn, type, merged_sel_state.place), values[0]);

    auto reser_col = create_poisoned_fixed_column(sizeof(Data), 2, 0x55);
    std::vector<AggregateDataPtr> merged_places = {merged_range.place};
    fn.serialize_to_column(merged_places, 0, reser_col, 1);
    expect_bytes_zero(assert_cast<const ColumnFixedLengthObject&>(*reser_col), 0, pad_begin,
                      pad_end, "legacy re-serialize");
}

template <PrimitiveType PT, typename Data>
void verify_packed_single_value(
        AggregateFunctionsSingleValue<Data>& fn, const IColumn** cols, const IColumn& legacy,
        const std::vector<typename PrimitiveTypeTraits<PT>::CppType>& values,
        const typename PrimitiveTypeTraits<PT>::CppType& expected_merged,
        const std::vector<AggregateDataPtr>& places) {
    using ValueType = typename PrimitiveTypeTraits<PT>::CppType;
    const auto type = fn.get_return_type();
    Arena arena;
    fn.set_version(USE_PACKED_AGGREGATE_STATES_VERSION);
    constexpr size_t width = 1 + sizeof(ValueType);
    auto packed = fn.create_serialize_column();
    const auto& fixed = assert_cast<const ColumnFixedLengthObject&>(*packed);
    ASSERT_EQ(fixed.item_size(), width);
    fn.streaming_agg_serialize_to_column(cols, packed, values.size(), arena);
    for (size_t i = 0; i < values.size(); ++i) {
        const auto* slot = fixed.get_data().data() + i * width;
        EXPECT_EQ(slot[0], 1);
        EXPECT_EQ(std::memcmp(slot + 1, &values[i], sizeof(ValueType)), 0);
    }

    // The same reader can merge an old block and a new block, including the second row
    // whose value is no longer naturally aligned.
    const IColumn* inputs[] = {&legacy, packed.get()};
    for (const auto* column : inputs) {
        PoisonedStateGuard result(arena, fn, 0xAA);
        fn.deserialize_from_column_row(result.place, *column, 1, arena);
        EXPECT_EQ(extract_single_value_result<PT>(fn, type, result.place), values[1]);
        fn.reset(result.place);
        fn.deserialize_and_merge_from_column_range(result.place, *column, 0, 1, arena);
        EXPECT_EQ(extract_single_value_result<PT>(fn, type, result.place), expected_merged);
    }
    fn.serialize_to_column(places, 0, packed, places.size());
    expect_bytes_zero(fixed, 1, 0, width, "packed empty");
    expect_bytes_zero(fixed, 2, 0, width, "packed reset");
    auto single = fn.create_serialize_column();
    for (auto* place : places) {
        fn.serialize_without_key_to_column(place, *single);
    }
    const auto& appended = assert_cast<const ColumnFixedLengthObject&>(*single);
    ASSERT_EQ(appended.byte_size(), fixed.byte_size());
    EXPECT_EQ(std::memcmp(appended.get_data().data(), fixed.get_data().data(), fixed.byte_size()),
              0);
}

template <PrimitiveType PT, template <typename> class DataTemplate>
void verify_fixed_single_value_serialization(
        const DataTypePtr& type,
        const std::vector<typename PrimitiveTypeTraits<PT>::CppType>& values) {
    using FixedData = SingleValueDataFixed<PT>;
    using Data = DataTemplate<FixedData>;
    using ValueType = typename PrimitiveTypeTraits<PT>::CppType;

    static_assert(sizeof(Data) == sizeof(FixedData));
    static_assert(sizeof(Data) == alignof(ValueType) + sizeof(ValueType));
    constexpr size_t pad_begin = sizeof(bool);
    constexpr size_t pad_end = alignof(ValueType);

    AggregateFunctionsSingleValue<Data> fn({type});
    fn.set_version(USE_PACKED_AGGREGATE_STATES_VERSION - 1);
    ASSERT_GE(values.size(), 2);

    auto input_col = make_typed_column<PT>(type, values);
    const IColumn* cols[] = {input_col.get()};
    Arena arena;
    Data ref_state;
    ref_state.change_if_better(*input_col, 0, arena);
    ref_state.change_if_better(*input_col, 1, arena);
    auto ref_out = type->create_column();
    ref_state.insert_result_into(*ref_out);
    const ValueType expected_merged =
            assert_cast<const typename PrimitiveTypeTraits<PT>::ColumnType&>(*ref_out)
                    .get_data()[0];

    PoisonedStateGuard populated(arena, fn, 0xAA);
    fn.add(populated.place, cols, 0, arena);
    fn.add(populated.place, cols, 1, arena);
    PoisonedStateGuard empty_state(arena, fn, 0xAA);
    PoisonedStateGuard reset_state(arena, fn, 0xAA);
    fn.add(reset_state.place, cols, 0, arena);
    fn.reset(reset_state.place);
    std::vector<AggregateDataPtr> places = {populated.place, empty_state.place, reset_state.place};

    verify_fixed_batch_and_single_serialization<PT>(fn, type, places, expected_merged, pad_begin,
                                                    pad_end);
    auto stream_col =
            verify_fixed_streaming_serialization<PT>(fn, type, cols, values, pad_begin, pad_end);
    verify_fixed_determinism(fn, cols);
    verify_fixed_legacy_dirty_padding_compat<PT>(fn, type, *stream_col, values, expected_merged,
                                                 pad_begin, pad_end);
    verify_packed_single_value<PT>(fn, cols, *stream_col, values, expected_merged, places);
}

template <PrimitiveType PT>
void verify_all_single_value_ops(
        const DataTypePtr& type,
        const std::vector<typename PrimitiveTypeTraits<PT>::CppType>& values) {
    verify_fixed_single_value_serialization<PT, AggregateFunctionMaxData>(type, values);
    verify_fixed_single_value_serialization<PT, AggregateFunctionMinData>(type, values);
    verify_fixed_single_value_serialization<PT, AggregateFunctionAnyData>(type, values);
}

Field make_large_compressible_string_array() {
    Array arr;
    arr.reserve(64);
    for (int i = 0; i < 64; ++i) {
        arr.push_back(
                Field::create_field<TYPE_STRING>("compressible_payload_" + std::to_string(i % 4)));
    }
    return Field::create_field<TYPE_ARRAY>(std::move(arr));
}

} // namespace min_max_serialization_test_detail

TEST(SingleValueDataFixedSerializationTest, ZeroesPaddingAcrossAllAlignmentWidths) {
    using namespace min_max_serialization_test_detail;

    // 0-byte padding (alignof(ValueType) == 1)
    verify_all_single_value_ops<TYPE_BOOLEAN>(std::make_shared<DataTypeUInt8>(), {0, 1});
    verify_all_single_value_ops<TYPE_TINYINT>(std::make_shared<DataTypeInt8>(), {-5, 42});

    // 1-byte padding (alignof(ValueType) == 2)
    verify_all_single_value_ops<TYPE_SMALLINT>(std::make_shared<DataTypeInt16>(), {-123, 456});
    {
        VecDateTimeValue d1;
        d1.from_date_int64(20240101);
        d1.cast_to_date();
        VecDateTimeValue d2;
        d2.from_date_int64(20251231);
        d2.cast_to_date();
        verify_all_single_value_ops<TYPE_DATE>(std::make_shared<DataTypeDate>(), {d1, d2});
    }
    {
        VecDateTimeValue dt1;
        dt1.from_date_int64(20240101120000);
        VecDateTimeValue dt2;
        dt2.from_date_int64(20251231235959);
        verify_all_single_value_ops<TYPE_DATETIME>(std::make_shared<DataTypeDateTime>(),
                                                   {dt1, dt2});
    }

    // 3-byte padding (alignof(ValueType) == 4)
    verify_all_single_value_ops<TYPE_INT>(std::make_shared<DataTypeInt32>(), {10, 999});
    verify_all_single_value_ops<TYPE_FLOAT>(std::make_shared<DataTypeFloat32>(), {-1.5F, 3.25F});
    {
        DateV2Value<DateV2ValueType> dv1;
        dv1.unchecked_set_time(2024, 1, 2, 0, 0, 0, 0);
        DateV2Value<DateV2ValueType> dv2;
        dv2.unchecked_set_time(2026, 6, 15, 0, 0, 0, 0);
        verify_all_single_value_ops<TYPE_DATEV2>(std::make_shared<DataTypeDateV2>(), {dv1, dv2});
    }
    verify_all_single_value_ops<TYPE_IPV4>(std::make_shared<DataTypeIPv4>(),
                                           {0x01020304U, 0x0A000001U});
    verify_all_single_value_ops<TYPE_DECIMAL32>(std::make_shared<DataTypeDecimal32>(9, 2),
                                                {Decimal32(100), Decimal32(250)});

    // 7-byte padding (alignof(ValueType) == 8)
    verify_all_single_value_ops<TYPE_BIGINT>(std::make_shared<DataTypeInt64>(),
                                             {-10000000000LL, 90000000000LL});
    verify_all_single_value_ops<TYPE_DOUBLE>(std::make_shared<DataTypeFloat64>(), {-2.5, 9.75});
    {
        DateV2Value<DateTimeV2ValueType> dtv1;
        dtv1.unchecked_set_time(2024, 1, 2, 3, 4, 5, 6);
        DateV2Value<DateTimeV2ValueType> dtv2;
        dtv2.unchecked_set_time(2026, 6, 15, 16, 17, 18, 19);
        verify_all_single_value_ops<TYPE_DATETIMEV2>(std::make_shared<DataTypeDateTimeV2>(6),
                                                     {dtv1, dtv2});
        verify_all_single_value_ops<TYPE_TIMESTAMPTZ>(
                std::make_shared<DataTypeTimeStampTz>(6),
                {TimestampTzValue(dtv1), TimestampTzValue(dtv2)});
    }
    verify_all_single_value_ops<TYPE_TIMESTAMP_NS>(
            std::make_shared<DataTypeTimeStampNs>(),
            {TimeStampNsValue(1000), TimeStampNsValue(999999)});
    verify_all_single_value_ops<TYPE_DECIMAL64>(std::make_shared<DataTypeDecimal64>(18, 4),
                                                {Decimal64(123456), Decimal64(987654)});
    verify_all_single_value_ops<TYPE_DECIMAL256>(
            std::make_shared<DataTypeDecimal256>(76, 6),
            {Decimal256(wide::Int256(1000000)), Decimal256(wide::Int256(2000000))});

    // 15-byte padding (alignof(ValueType) == 16)
    verify_all_single_value_ops<TYPE_LARGEINT>(std::make_shared<DataTypeInt128>(),
                                               {Int128(-99999), Int128(123456789)});
    verify_all_single_value_ops<TYPE_DECIMAL128I>(std::make_shared<DataTypeDecimal128>(38, 6),
                                                  {Decimal128V3(111111), Decimal128V3(222222)});
    verify_all_single_value_ops<TYPE_DECIMALV2>(std::make_shared<DataTypeDecimalV2>(27, 9),
                                                {DecimalV2Value(10, 5), DecimalV2Value(20, 7)});
    verify_all_single_value_ops<TYPE_IPV6>(std::make_shared<DataTypeIPv6>(),
                                           {IPv6(1), IPv6(0x12345678ULL)});
    verify_all_single_value_ops<TYPE_UUID>(std::make_shared<DataTypeUUID>(),
                                           {uint128_t(11), uint128_t(22)});
}

TEST(SingleValueDataFixedSerializationTest, NullableV2WrapperZeroesPadding) {
    using namespace min_max_serialization_test_detail;

    constexpr int version = USE_PACKED_AGGREGATE_STATES_VERSION - 1;
    auto check_nullable = [&](const DataTypePtr& nested_type, size_t pad_begin, size_t pad_end,
                              auto&& make_input) {
        const auto nullable_type = make_nullable(nested_type);
        for (const char* name : {"max", "min", "any"}) {
            auto fn = AggregateFunctionSimpleFactory::instance().get(name, {nullable_type}, nullptr,
                                                                     true, version);
            ASSERT_NE(fn, nullptr) << name;
            Arena arena;

            // Streaming: all-null, mixed, all-non-null into a reused poisoned column.
            auto stream_dst = fn->create_serialize_column();
            auto& nullable_dst = assert_cast<ColumnNullable&>(*stream_dst);
            auto& nested_dst =
                    assert_cast<ColumnFixedLengthObject&>(nullable_dst.get_nested_column());
            const size_t item_size = nested_dst.item_size();
            for (const std::vector<UInt8>& nulls :
                 {std::vector<UInt8> {1, 1, 1}, std::vector<UInt8> {1, 0, 1},
                  std::vector<UInt8> {0, 0, 0}}) {
                nested_dst.resize(nulls.size() + 1);
                std::memset(nested_dst.get_data().data(), 0x55, (nulls.size() + 1) * item_size);
                nullable_dst.clear();

                auto input = make_input(nulls);
                const IColumn* cols[] = {input.get()};
                fn->streaming_agg_serialize_to_column(cols, stream_dst, nulls.size(), arena);
                ASSERT_EQ(nullable_dst.size(), nulls.size());
                for (size_t row = 0; row < nulls.size(); ++row) {
                    if (nulls[row]) {
                        expect_bytes_zero(nested_dst, row, 0, item_size,
                                          "nullable streaming null row");
                    } else {
                        expect_bytes_zero(nested_dst, row, pad_begin, pad_end,
                                          "nullable streaming value row");
                    }
                }
            }

            // serialize_to_column and serialize_without_key_to_column with poisoned states.
            PoisonedStateGuard populated(arena, *fn, 0xAA);
            PoisonedStateGuard null_only(arena, *fn, 0xAA);
            auto mixed_input = make_input({1, 0, 1});
            const IColumn* mixed_cols[] = {mixed_input.get()};
            fn->add(populated.place, mixed_cols, 1, arena);
            fn->add(null_only.place, mixed_cols, 0, arena);

            auto batch_dst = fn->create_serialize_column();
            auto& batch_nullable = assert_cast<ColumnNullable&>(*batch_dst);
            auto& batch_nested =
                    assert_cast<ColumnFixedLengthObject&>(batch_nullable.get_nested_column());
            batch_nested.resize(4);
            std::memset(batch_nested.get_data().data(), 0x55, 4 * item_size);
            batch_nullable.clear();
            std::vector<AggregateDataPtr> places = {populated.place, null_only.place};
            fn->serialize_to_column(places, 0, batch_dst, places.size());
            expect_bytes_zero(batch_nested, 0, pad_begin, pad_end, "nullable serialize_to_column");
            expect_bytes_zero(batch_nested, 1, 0, item_size, "nullable serialize_to_column null");

            auto single_dst = fn->create_serialize_column();
            auto& single_nullable = assert_cast<ColumnNullable&>(*single_dst);
            auto& single_nested =
                    assert_cast<ColumnFixedLengthObject&>(single_nullable.get_nested_column());
            single_nested.resize(4);
            std::memset(single_nested.get_data().data(), 0x55, 4 * item_size);
            single_nullable.clear();
            fn->serialize_without_key_to_column(populated.place, *single_dst);
            fn->serialize_without_key_to_column(null_only.place, *single_dst);
            expect_bytes_zero(single_nested, 0, pad_begin, pad_end,
                              "nullable serialize_without_key");
            expect_bytes_zero(single_nested, 1, 0, item_size,
                              "nullable serialize_without_key null");
        }
    };

    check_nullable(std::make_shared<DataTypeInt32>(), sizeof(bool), alignof(Int32),
                   [](const std::vector<UInt8>& nulls) {
                       auto data = ColumnInt32::create();
                       data->get_data().assign({11, 22, 33});
                       auto nm = ColumnUInt8::create();
                       nm->get_data().assign(nulls.begin(), nulls.end());
                       return ColumnNullable::create(std::move(data), std::move(nm));
                   });
    check_nullable(std::make_shared<DataTypeInt64>(), sizeof(bool), alignof(Int64),
                   [](const std::vector<UInt8>& nulls) {
                       auto data = ColumnInt64::create();
                       data->get_data().assign({101, 202, 303});
                       auto nm = ColumnUInt8::create();
                       nm->get_data().assign(nulls.begin(), nulls.end());
                       return ColumnNullable::create(std::move(data), std::move(nm));
                   });
    check_nullable(std::make_shared<DataTypeInt128>(), sizeof(bool), alignof(Int128),
                   [](const std::vector<UInt8>& nulls) {
                       auto data = ColumnInt128::create();
                       data->get_data().assign({Int128(1001), Int128(2002), Int128(3003)});
                       auto nm = ColumnUInt8::create();
                       nm->get_data().assign(nulls.begin(), nulls.end());
                       return ColumnNullable::create(std::move(data), std::move(nm));
                   });
}

TEST(SingleValueDataColumnTest, WriteLargeCompressedArrayAndStructWriteExactBytes) {
    const int be_exec_version = BeExecVersionManager::get_newest_version();
    Arena arena;

    auto verify_compressed_column = [&](const DataTypePtr& data_type, const Field& field) {
        auto source = data_type->create_column();
        source->insert(field);
        const int64_t max_bytes =
                data_type->get_uncompressed_serialized_bytes(*source, be_exec_version);

        SingleValueDataColumn data;
        data.set(*source, 0, arena);

        auto serialized = ColumnString::create();
        // Pre-poison chars capacity to simulate reused serialization buffers.
        serialized->get_chars().resize(static_cast<size_t>(max_bytes) + 64);
        std::memset(serialized->get_chars().data(), 0x55, serialized->get_chars().size());
        serialized->clear();

        BufferWritable writer(*serialized);
        data.write(writer, data_type, be_exec_version);
        writer.commit();

        StringRef ref = serialized->get_data_at(0);
        ASSERT_GE(ref.size, sizeof(bool) + sizeof(int64_t));
        bool has_flag = false;
        int64_t framed_bytes = 0;
        std::memcpy(&has_flag, ref.data, sizeof(bool));
        std::memcpy(&framed_bytes, ref.data + sizeof(bool), sizeof(int64_t));
        EXPECT_TRUE(has_flag);
        EXPECT_GT(framed_bytes, 0);
        EXPECT_LT(framed_bytes, max_bytes);
        EXPECT_EQ(ref.size, sizeof(bool) + sizeof(int64_t) + static_cast<size_t>(framed_bytes));

        SingleValueDataColumn restored;
        BufferReadable reader(ref);
        restored.read(reader, data_type, be_exec_version, arena);
        EXPECT_FALSE(reader.has_remaining());

        auto result = data_type->create_column();
        restored.insert_result_into(*result);
        ASSERT_EQ(result->size(), 1);
        EXPECT_EQ((*result)[0], field);
    };

    verify_compressed_column(
            std::make_shared<DataTypeArray>(std::make_shared<DataTypeString>()),
            min_max_serialization_test_detail::make_large_compressible_string_array());

    auto struct_type = std::make_shared<DataTypeStruct>(
            DataTypes {std::make_shared<DataTypeString>(), std::make_shared<DataTypeInt32>()},
            Strings {"s", "n"});
    Struct struct_val {Field::create_field<TYPE_STRING>(std::string(1024, 'A')),
                       Field::create_field<TYPE_INT>(42)};
    verify_compressed_column(struct_type, Field::create_field<TYPE_STRUCT>(std::move(struct_val)));
}

TEST(SingleValueDataColumnTest, ReadLegacyUpperBoundFrame) {
    const int be_exec_version = BeExecVersionManager::get_newest_version();
    auto array_type = std::make_shared<DataTypeArray>(std::make_shared<DataTypeString>());
    const Field field = min_max_serialization_test_detail::make_large_compressible_string_array();
    auto source = array_type->create_column();
    source->insert(field);

    const auto max_bytes = cast_set<size_t>(
            array_type->get_uncompressed_serialized_bytes(*source, be_exec_version));
    std::string serialized_col(max_bytes, '\0');
    const char* end = array_type->serialize(*source, serialized_col.data(), be_exec_version);
    const auto exact_bytes = cast_set<int64_t>(end - serialized_col.data());
    ASSERT_GT(exact_bytes, 0);
    ASSERT_LT(exact_bytes, cast_set<int64_t>(max_bytes));

    // Synthesize an older writer's frame: header records exact_bytes + 32 trailing unused bytes,
    // followed by a sentinel byte to confirm read() advances past the entire legacy frame.
    constexpr int64_t extra_tail = 32;
    const int64_t legacy_size = exact_bytes + extra_tail;
    std::string legacy_payload;
    legacy_payload.push_back(static_cast<char>(1));
    legacy_payload.append(reinterpret_cast<const char*>(&legacy_size), sizeof(legacy_size));
    legacy_payload.append(serialized_col.data(), static_cast<size_t>(exact_bytes));
    legacy_payload.append(static_cast<size_t>(extra_tail), static_cast<char>(0xCC));
    legacy_payload.push_back(static_cast<char>(0x42));

    Arena arena;
    SingleValueDataColumn restored;
    BufferReadable reader(StringRef(legacy_payload.data(), legacy_payload.size()));
    restored.read(reader, array_type, be_exec_version, arena);
    ASSERT_TRUE(reader.has_remaining());
    uint8_t sentinel = 0;
    reader.read_binary(sentinel);
    EXPECT_EQ(sentinel, 0x42);
    EXPECT_FALSE(reader.has_remaining());

    auto result = array_type->create_column();
    restored.insert_result_into(*result);
    ASSERT_EQ(result->size(), 1);
    EXPECT_EQ((*result)[0], field);
}

} // namespace doris
