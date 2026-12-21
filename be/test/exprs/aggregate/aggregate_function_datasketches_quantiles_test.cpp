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

#include <limits>
#include <optional>
#include <quantiles_sketch.hpp>

#include "agent/be_exec_version_manager.h"
#include "core/column/column_nullable.h"
#include "core/column/column_string.h"
#include "core/column/column_vector.h"
#include "core/data_type/data_type_number.h"
#include "core/data_type/data_type_string.h"
#include "core/string_buffer.hpp"
#include "exec/common/hash_table/hash.h"
#include "exprs/aggregate/aggregate_function.h"
#include "exprs/aggregate/aggregate_function_simple_factory.h"
#include "util/unaligned.h"

namespace doris::quantiles_agg_test {

class DataSketchesQuantilesTest : public ::testing::Test {
protected:
    using Sketch = datasketches::quantiles_sketch<double>;

    void SetUp() override {
        auto str = std::make_shared<DataTypeString>();
        fn = AggregateFunctionSimpleFactory::instance().get(
                "ds_quantiles_doubles_estimate", {str, std::make_shared<DataTypeFloat64>(), str},
                nullptr, true, BeExecVersionManager::get_newest_version());
        ASSERT_NE(fn, nullptr);
    }

    static std::string image(uint16_t k, int count, double start = 1) {
        Sketch sketch(k);
        for (int i = 0; i < count; ++i) {
            sketch.update(start + i);
        }
        const auto bytes = sketch.serialize();
        return {reinterpret_cast<const char*>(bytes.data()), bytes.size()};
    }

    void add(AggregateDataPtr place, const std::string& bytes, double rank = 0.5,
             bool inclusive = true) {
        auto input = ColumnString::create();
        input->insert_data(bytes.data(), bytes.size());
        auto ranks = ColumnFloat64::create();
        ranks->insert_value(rank);
        auto criteria = ColumnString::create();
        criteria->insert_data(inclusive ? "INCLUSIVE" : "EXCLUSIVE", 9);
        const IColumn* columns[] = {input.get(), ranks.get(), criteria.get()};
        fn->add(place, columns, 0, arena);
    }

    std::string serialize(AggregateDataPtr place) {
        auto output = ColumnString::create();
        BufferWritable writer(*output);
        fn->serialize(place, writer);
        writer.commit();
        return output->get_data_at(0).to_string();
    }

    void restore(AggregateDataPtr place, const std::string& bytes) {
        BufferReadable reader(StringRef(bytes.data(), bytes.size()));
        fn->deserialize(place, reader, arena);
        EXPECT_FALSE(reader.has_remaining());
    }

    static Sketch payload(const std::string& state) {
        constexpr size_t offset = 2 + sizeof(double) + sizeof(uint32_t);
        return Sketch::deserialize(state.data() + offset, state.size() - offset);
    }

    std::optional<double> result(AggregateDataPtr place) {
        auto column = fn->get_return_type()->create_column();
        fn->insert_result_into(place, *column);
        const auto& nullable = assert_cast<const ColumnNullable&>(*column);
        if (nullable.is_null_at(0)) {
            return std::nullopt;
        }
        return assert_cast<const ColumnFloat64&>(nullable.get_nested_column()).get_element(0);
    }

    Arena arena;
    AggregateFunctionPtr fn;
};

TEST_F(DataSketchesQuantilesTest, EmptyAndReset) {
    AggregateFunctionGuard state(fn.get());
    AggregateFunctionGuard empty(fn.get());
    auto* place = state.data();
    add(place, image(2, 0));
    EXPECT_FALSE(result(place));
    EXPECT_EQ(serialize(place), std::string("\x01\x00", 2));
    add(place, image(128, 4), 0.5, false);
    fn->merge(place, empty.data(), arena);
    EXPECT_EQ(payload(serialize(place)).get_k(), 128);
    EXPECT_EQ(result(place), 3);
    restore(place, serialize(empty.data()));
    EXPECT_FALSE(result(place));
    add(place, image(128, 4));
    EXPECT_EQ(result(place), 2);
    fn->reset(place);
    EXPECT_FALSE(result(place));
}

TEST_F(DataSketchesQuantilesTest, MixedPrecisionAcrossExchange) {
    const auto small = image(2, 2);
    const auto large = image(128, 256, 3);
    for (bool small_first : {true, false}) {
        AggregateFunctionGuard local(fn.get());
        AggregateFunctionGuard partial(fn.get());
        AggregateFunctionGuard final_state(fn.get());
        add(local.data(), small);
        add(local.data(), small_first ? small : large);
        restore(partial.data(), serialize(local.data()));
        if (small_first) {
            fn->merge(final_state.data(), partial.data(), arena);
            add(final_state.data(), large);
        } else {
            add(final_state.data(), small);
            fn->merge(final_state.data(), partial.data(), arena);
        }
        const auto state = serialize(final_state.data());
        restore(final_state.data(), state);
        auto sketch = payload(serialize(final_state.data()));
        EXPECT_EQ(sketch.get_n(), 260);
        EXPECT_EQ(sketch.get_k(), small_first ? 2 : 128);
        EXPECT_EQ(sketch.get_min_item(), 1);
        EXPECT_EQ(sketch.get_max_item(), 258);
    }
}

TEST_F(DataSketchesQuantilesTest, EndpointsAndNativeRounding) {
    AggregateFunctionGuard state(fn.get());
    for (bool inclusive : {true, false}) {
        for (double rank : {0.0, 1.0}) {
            fn->reset(state.data());
            add(state.data(), image(2, 4), rank, inclusive);
            EXPECT_EQ(result(state.data()), rank == 0 ? 1 : 4);
        }
    }
    fn->reset(state.data());
    add(state.data(), image(128, 100), 0.07);
    EXPECT_EQ(result(state.data()), 8);
}

TEST_F(DataSketchesQuantilesTest, RejectInvalidSketch) {
    AggregateFunctionGuard state(fn.get());
    auto* place = state.data();
    const auto good = image(128, 4);
    add(place, good);
    const auto expect_invalid = [&](const std::string& bytes) {
        EXPECT_THROW(add(place, bytes), Exception);
    };
    for (size_t i = 0; i < good.size(); ++i) {
        expect_invalid(good.substr(0, i));
    }
    for (size_t offset : {0, 1, 2, 3, 4, 8}) {
        auto invalid = good;
        invalid[offset] = 0;
        expect_invalid(invalid);
    }
    auto invalid = good;
    invalid[3] |= 1;
    expect_invalid(invalid);
    expect_invalid(good + "x");
    expect_invalid(image(2, 0) + "x");
    for (size_t offset : {16, 24, 32, 56}) {
        auto nan = good;
        unaligned_store<double>(nan.data() + offset, std::numeric_limits<double>::quiet_NaN());
        expect_invalid(nan);
    }
    EXPECT_EQ(payload(serialize(place)).get_n(), 4);
}

TEST_F(DataSketchesQuantilesTest, RejectInvalidExchange) {
    AggregateFunctionGuard state(fn.get());
    auto* place = state.data();
    add(place, image(128, 4));
    const auto good = serialize(place);
    const auto expect_invalid = [&](const std::string& bytes) {
        EXPECT_THROW(restore(place, bytes), Exception);
    };
    for (size_t i = 0; i < good.size(); ++i) {
        expect_invalid(good.substr(0, i));
    }
    expect_invalid(good + "x");
    auto invalid = good;
    invalid[0] = 2;
    expect_invalid(invalid);
    for (int flags : {0, 2, 4, 7}) {
        invalid = good;
        invalid[1] = flags;
        expect_invalid(invalid);
    }
    for (double rank : {-0.1, 1.1, std::numeric_limits<double>::quiet_NaN()}) {
        invalid = good;
        unaligned_store<double>(invalid.data() + 2, rank);
        expect_invalid(invalid);
    }
    invalid = good.substr(0, 2 + sizeof(double) + sizeof(uint32_t)) + image(128, 0);
    unaligned_store<uint32_t>(invalid.data() + 2 + sizeof(double), 8);
    expect_invalid(invalid);
}

TEST_F(DataSketchesQuantilesTest, RejectMismatchedParameters) {
    AggregateFunctionGuard state(fn.get());
    AggregateFunctionGuard partial(fn.get());
    auto* place = state.data();
    add(place, image(128, 4));
    add(partial.data(), image(2, 1), 0.5, false);
    EXPECT_THROW(fn->merge(place, partial.data(), arena), Exception);
    fn->reset(partial.data());
    add(partial.data(), image(2, 1), 0.9);
    EXPECT_THROW(fn->merge(place, partial.data(), arena), Exception);
}

} // namespace doris::quantiles_agg_test
