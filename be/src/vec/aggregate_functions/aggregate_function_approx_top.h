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

#pragma once

#include <fmt/format.h>
#include <rapidjson/prettywriter.h>
#include <rapidjson/stringbuffer.h>
#include <rapidjson/writer.h>

#include <algorithm>
#include <string>
#include <vector>

#include "common/exception.h"
#include "vec/columns/column.h"
#include "vec/columns/column_string.h"
#include "vec/common/arena.h"
#include "vec/common/assert_cast.h"
#include "vec/common/space_saving.h"
#include "vec/common/string_ref.h"
#include "vec/core/types.h"
#include "vec/data_types/data_type.h"
#include "vec/data_types/data_type_nullable.h"
#include "vec/io/io_helper.h"

namespace doris::vectorized {

// The constant parameters live in the state, like AggregateFunctionTopNData, because the
// function object is shared by all the pipeline tasks of a fragment.
struct AggregateFunctionTopKGenericData {
    using Set = SpaceSaving<StringRef, StringRefHash>;

    static inline constexpr UInt64 TOP_K_MAX_SIZE = 0xFFFFFF;
    static inline constexpr UInt64 MAX_PARAM_VALUE = 4096;

    Set value;
    std::vector<std::string> column_names;
    // 0 means not initialized yet
    uint64_t threshold = 0;
    uint64_t reserved = 0;

    void set_parameters(const std::vector<std::string>& names, uint64_t input_threshold,
                        uint64_t input_reserved) {
        column_names = names;
        threshold = input_threshold;
        reserved = std::max(input_reserved, input_threshold);
        value.resize(reserved);
    }

    // clear() also drops the alpha map, so reset the parameters and let add() resize again
    void reset() {
        value.clear();
        column_names.clear();
        threshold = 0;
        reserved = 0;
    }

    void merge(const AggregateFunctionTopKGenericData& rhs) {
        if (!rhs.threshold) {
            return;
        }
        if (!threshold) {
            set_parameters(rhs.column_names, rhs.threshold, rhs.reserved);
        }
        value.merge(rhs.value);
    }

    void write(BufferWritable& buf) const {
        value.write(buf);
        write_var_uint(column_names.size(), buf);
        for (const auto& column_name : column_names) {
            write_string_binary(column_name, buf);
        }
        write_var_uint(threshold, buf);
        write_var_uint(reserved, buf);
    }

    void read(BufferReadable& buf) {
        value.clear();

        uint64_t size = 0;
        read_var_uint(size, buf);
        if (UNLIKELY(size > TOP_K_MAX_SIZE)) {
            throw Exception(ErrorCode::INTERNAL_ERROR,
                            "Too large size ({}) for approx top state (maximum is {})", size,
                            TOP_K_MAX_SIZE);
        }
        // one free slot so that inserting the counters never evicts
        value.resize(size + 1);
        for (size_t i = 0; i < size; ++i) {
            StringRef ref;
            read_string_binary(ref, buf);
            uint64_t count = 0;
            uint64_t error = 0;
            read_var_uint(count, buf);
            read_var_uint(error, buf);
            value.insert(ref, count, error);
        }
        value.read_alpha_map(buf);

        uint64_t column_size = 0;
        read_var_uint(column_size, buf);
        column_names.resize(column_size);
        for (auto& column_name : column_names) {
            read_string_binary(column_name, buf);
        }
        read_var_uint(threshold, buf);
        read_var_uint(reserved, buf);
        if (threshold > MAX_PARAM_VALUE || reserved > MAX_PARAM_VALUE) {
            throw Exception(ErrorCode::INTERNAL_ERROR,
                            "Invalid approx top params, threshold: {}, reserved: {}", threshold,
                            reserved);
        }
        // a set that is not full must not be treated as full by merge()
        value.resize(std::max<uint64_t>(reserved, size));
    }

    // `value_name` is "count" or "sum"
    void insert_result_into(IColumn& to, const DataTypes& argument_types,
                            const char* value_name) const {
        const size_t keys_size = std::min(column_names.size(), argument_types.size());
        rapidjson::StringBuffer buffer;
        rapidjson::PrettyWriter<rapidjson::StringBuffer> writer(buffer);
        writer.StartArray();
        for (auto& result : value.top_k(threshold)) {
            rapidjson::StringBuffer sub_buffer;
            rapidjson::Writer<rapidjson::StringBuffer> sub_writer(sub_buffer);
            sub_writer.StartObject();
            const char* begin = result.key.data;
            for (size_t i = 0; i < keys_size; i++) {
                auto column = argument_types[i]->create_column();
                begin = column->deserialize_and_insert_from_arena(begin);
                std::string row_str = argument_types[i]->to_string(*column, 0);
                sub_writer.Key(column_names[i].data(), column_names[i].size());
                sub_writer.String(row_str.data(), row_str.size());
            }
            sub_writer.Key(value_name);
            sub_writer.String(std::to_string(result.count).c_str());
            sub_writer.EndObject();
            writer.RawValue(sub_buffer.GetString(), sub_buffer.GetSize(), rapidjson::kObjectType);
        }
        writer.EndArray();
        assert_cast<ColumnString&, TypeCheckOnRelease::DISABLE>(to).insert_data(buffer.GetString(),
                                                                                buffer.GetSize());
    }
};

// approx_top_k(key1, ..., keyN, k, reserved) and approx_top_sum(key1, ..., keyN, k, reserved):
// every argument before the last two is a key, constant keys included.
class AggregateFunctionApproxTop {
public:
    AggregateFunctionApproxTop(const std::vector<std::string>& column_names, size_t num_arguments)
            : _keys_size(num_arguments - 2) {
        _column_names.reserve(_keys_size);
        for (size_t i = 0; i < _keys_size; ++i) {
            if (i < column_names.size() && !column_names[i].empty()) {
                _column_names.emplace_back(column_names[i]);
            } else {
                _column_names.emplace_back(fmt::format("col_{}", i));
            }
        }
    }

    static int32_t is_valid_const_columns(const std::vector<bool>& is_const_columns) {
        int32_t true_count = 0;
        bool found_false_after_true = false;
        for (int32_t i = is_const_columns.size() - 1; i >= 0; --i) {
            if (is_const_columns[i]) {
                true_count++;
                if (found_false_after_true) {
                    return false;
                }
            } else {
                if (true_count > 2) {
                    return false;
                }
                found_false_after_true = true;
            }
        }
        if (true_count > 2) {
            throw Exception(ErrorCode::INVALID_ARGUMENT, "Invalid is_const_columns configuration");
        }
        return true_count;
    }

protected:
    void init_state_if_needed(AggregateFunctionTopKGenericData& state, const IColumn** columns,
                              ssize_t row_num, const DataTypes& argument_types) const {
        if (state.threshold) {
            return;
        }
        state.set_parameters(_column_names, get_param(_keys_size, argument_types, columns, row_num),
                             get_param(_keys_size + 1, argument_types, columns, row_num));
    }

    StringRef serialize_keys(const IColumn** columns, ssize_t row_num, Arena* arena) const {
        const char* begin = nullptr;
        size_t sum_size = 0;
        for (size_t j = 0; j < _keys_size; ++j) {
            sum_size += columns[j]->serialize_value_into_arena(row_num, *arena, begin).size;
        }
        return {begin, sum_size};
    }

    const size_t _keys_size;
    std::vector<std::string> _column_names;

private:
    static uint64_t get_param(size_t idx, const DataTypes& data_types, const IColumn** columns,
                              ssize_t row_num) {
        const auto& type = remove_nullable(data_types.at(idx));
        if (!is_integer(type)) {
            throw Exception(ErrorCode::INVALID_ARGUMENT,
                            "The last two parameters must be integer, but got {}",
                            type->get_name());
        }
        Int64 value = columns[idx]->get_int(row_num);
        if (value <= 0) {
            throw Exception(ErrorCode::INVALID_ARGUMENT,
                            "The parameter cannot be less than or equal to 0.");
        }
        return std::min<uint64_t>(value, AggregateFunctionTopKGenericData::MAX_PARAM_VALUE);
    }
};

} // namespace doris::vectorized
