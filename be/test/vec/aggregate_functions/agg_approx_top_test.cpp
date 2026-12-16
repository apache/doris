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
#include <rapidjson/document.h>

#include <map>
#include <memory>
#include <string>
#include <thread>
#include <vector>

#include "vec/aggregate_functions/aggregate_function.h"
#include "vec/aggregate_functions/aggregate_function_simple_factory.h"
#include "vec/columns/column_string.h"
#include "vec/columns/columns_number.h"
#include "vec/common/arena.h"
#include "vec/common/string_buffer.hpp"
#include "vec/data_types/data_type_number.h"
#include "vec/data_types/data_type_string.h"

namespace doris::vectorized {

namespace {

struct Place {
    explicit Place(const AggregateFunctionPtr& fn) : fn(fn), memory(new char[fn->size_of_data()]) {
        fn->create(memory.get());
    }
    ~Place() { fn->destroy(memory.get()); }
    AggregateDataPtr get() const { return memory.get(); }

    AggregateFunctionPtr fn;
    std::unique_ptr<char[]> memory;
};

// rows of (key, const key, k, reserved), the parameter columns materialized as constants
struct Input {
    Input(const std::vector<std::string>& keys, int32_t k, int32_t reserved) {
        auto s = ColumnString::create();
        auto c = ColumnString::create();
        auto kk = ColumnInt32::create();
        auto rr = ColumnInt32::create();
        for (const auto& key : keys) {
            s->insert_data(key.data(), key.size());
            c->insert_data("x", 1);
            kk->insert_value(k);
            rr->insert_value(reserved);
        }
        key_col = std::move(s);
        const_key_col = std::move(c);
        k_col = std::move(kk);
        reserved_col = std::move(rr);
    }
    ColumnPtr key_col;
    ColumnPtr const_key_col;
    ColumnPtr k_col;
    ColumnPtr reserved_col;
};

std::string result_of(const AggregateFunctionPtr& fn, AggregateDataPtr place) {
    auto col = ColumnString::create();
    fn->insert_result_into(place, *col);
    return col->get_data_at(0).to_string();
}

std::string serialize(const AggregateFunctionPtr& fn, AggregateDataPtr place) {
    auto col = ColumnString::create();
    BufferWritable buf(*col);
    fn->serialize(place, buf);
    buf.commit();
    return col->get_data_at(0).to_string();
}

void deserialize_and_merge(const AggregateFunctionPtr& fn, AggregateDataPtr dst,
                           const std::string& state, Arena* arena) {
    Place tmp(fn);
    StringRef ref(state.data(), state.size());
    BufferReadable buf(ref);
    fn->deserialize(tmp.get(), buf, arena);
    fn->merge(dst, tmp.get(), arena);
}

std::map<std::string, std::string> counts_of(const std::string& json, const std::string& key) {
    rapidjson::Document doc;
    doc.Parse(json.c_str());
    EXPECT_TRUE(doc.IsArray()) << json;
    std::map<std::string, std::string> res;
    for (const auto& obj : doc.GetArray()) {
        res[obj[key.c_str()].GetString()] = obj["count"].GetString();
    }
    return res;
}

} // namespace

// merging partial states must not inflate the counts of a set that is not full
TEST(AggApproxTopTest, merge_partial_states_is_exact) {
    DataTypes types {std::make_shared<DataTypeString>(), std::make_shared<DataTypeInt32>(),
                     std::make_shared<DataTypeInt32>()};
    auto fn = AggregateFunctionSimpleFactory::instance().get("approx_top_k", types, false, -1,
                                                             {.column_names = {"s", "", ""}});
    ASSERT_NE(fn, nullptr);
    Arena arena;

    std::vector<std::vector<std::string>> parts = {{"A", "A", "B"}, {"A", "C"}, {"A", "B"}};
    Place result(fn);
    for (const auto& part : parts) {
        Input input(part, 3, 10);
        const IColumn* columns[] = {input.key_col.get(), input.k_col.get(),
                                    input.reserved_col.get()};
        Place local(fn);
        for (size_t row = 0; row < part.size(); ++row) {
            fn->add(local.get(), columns, row, &arena);
        }
        deserialize_and_merge(fn, result.get(), serialize(fn, local.get()), &arena);
    }

    auto counts = counts_of(result_of(fn, result.get()), "s");
    EXPECT_EQ((std::map<std::string, std::string> {{"A", "4"}, {"B", "2"}, {"C", "1"}}), counts);
}

// a constant key is still a key, so k / reserved stay at the last two arguments
TEST(AggApproxTopTest, constant_key_keeps_param_index) {
    DataTypes types {std::make_shared<DataTypeString>(), std::make_shared<DataTypeString>(),
                     std::make_shared<DataTypeInt32>(), std::make_shared<DataTypeInt32>()};
    auto fn = AggregateFunctionSimpleFactory::instance().get("approx_top_k", types, false, -1,
                                                             {.column_names = {"s", "", "", ""}});
    ASSERT_NE(fn, nullptr);
    Arena arena;

    std::vector<std::string> keys = {"A", "A", "B", "C"};
    Input input(keys, 2, 10);
    const IColumn* columns[] = {input.key_col.get(), input.const_key_col.get(), input.k_col.get(),
                                input.reserved_col.get()};
    Place place(fn);
    for (size_t row = 0; row < keys.size(); ++row) {
        fn->add(place.get(), columns, row, &arena);
    }

    auto json = result_of(fn, place.get());
    rapidjson::Document doc;
    doc.Parse(json.c_str());
    ASSERT_TRUE(doc.IsArray()) << json;
    ASSERT_EQ(2, doc.Size()) << json;
    EXPECT_STREQ("A", doc[0]["s"].GetString());
    EXPECT_STREQ("x", doc[0]["col_1"].GetString());
    EXPECT_STREQ("2", doc[0]["count"].GetString());
}

// the function object is shared by all the pipeline tasks of a fragment
TEST(AggApproxTopTest, concurrent_merge_on_shared_function) {
    DataTypes types {std::make_shared<DataTypeString>(), std::make_shared<DataTypeInt32>(),
                     std::make_shared<DataTypeInt32>()};
    auto fn = AggregateFunctionSimpleFactory::instance().get("approx_top_k", types, false, -1,
                                                             {.column_names = {"s", "", ""}});
    ASSERT_NE(fn, nullptr);

    std::string state;
    {
        Arena arena;
        std::vector<std::string> keys = {"A", "A", "B"};
        Input input(keys, 3, 10);
        const IColumn* columns[] = {input.key_col.get(), input.k_col.get(),
                                    input.reserved_col.get()};
        Place local(fn);
        for (size_t row = 0; row < keys.size(); ++row) {
            fn->add(local.get(), columns, row, &arena);
        }
        state = serialize(fn, local.get());
    }

    std::vector<std::thread> threads;
    for (int t = 0; t < 8; ++t) {
        threads.emplace_back([&] {
            Arena arena;
            for (int i = 0; i < 200; ++i) {
                Place result(fn);
                deserialize_and_merge(fn, result.get(), state, &arena);
                auto counts = counts_of(result_of(fn, result.get()), "s");
                EXPECT_EQ("2", counts["A"]);
            }
        });
    }
    for (auto& thread : threads) {
        thread.join();
    }
}

} // namespace doris::vectorized
