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
#include <gen_cpp/data.pb.h>
#include <gen_cpp/segment_v2.pb.h>
#include <glog/logging.h>
#include <stddef.h>

#include <string>
#include <utility>
#include <vector>

#include "core/block/block.h"
#include "core/block/column_with_type_and_name.h"
#include "core/column/column.h"
#include "core/column/column_nullable.h"
#include "core/column/column_string.h"
#include "core/data_type/primitive_type.h"
#include "core/types.h"
#include "exec/sort/sort_block.h"
#include "exec/sort/sort_description.h"
#include "exprs/aggregate/aggregate_function.h"
#include "runtime/runtime_state.h"

namespace doris {
class Arena;
class BufferReadable;
class BufferWritable;
} // namespace doris

namespace doris {

struct AggregateFunctionSortData {
    const SortDescription sort_desc;
    // The aggregate state is the sole owner of these columns and appends rows in add(), which is
    // a hot path. Keep the long-lived state as MutableBlock and only materialize temporary Block
    // views for APIs that require immutable Block input.
    MutableBlock block;

    // The construct only support the template compiler, useless
    AggregateFunctionSortData() : sort_desc() {};
    AggregateFunctionSortData(SortDescription sort_desc, const Block& block)
            : sort_desc(std::move(sort_desc)), block(block.clone_empty()) {}

    void merge(const AggregateFunctionSortData& rhs) { append_block(rhs, 0, rhs.block.rows()); }

    void serialize(const RuntimeState* state, BufferWritable& buf) const {
        PBlock pblock;
        size_t uncompressed_bytes = 0;
        size_t compressed_bytes = 0;
        int64_t compressed_time = 0;
        auto block_view = to_block_view();
        auto st = block_view.serialize(state->be_exec_version(), &pblock, &uncompressed_bytes,
                                       &compressed_bytes, &compressed_time,
                                       segment_v2::CompressionTypePB::NO_COMPRESSION);
        if (!st.ok()) {
            throw doris::Exception(st);
        }

        buf.write_binary(pblock.SerializeAsString());
    }

    void deserialize(BufferReadable& buf) {
        std::string data;
        buf.read_binary(data);

        PBlock pblock;
        pblock.ParseFromString(data);
        [[maybe_unused]] size_t uncompressed_size = 0;
        [[maybe_unused]] int64_t uncompressed_time = 0;
        Block deserialized_block;
        auto st = deserialized_block.deserialize(pblock, &uncompressed_size, &uncompressed_time);
        // If memory allocate failed during deserialize, st is not ok, throw exception here to
        // stop the query.
        if (!st.ok()) {
            throw doris::Exception(st);
        }
        block = MutableBlock(std::move(deserialized_block));
    }

    void add(const IColumn** columns, size_t columns_num, size_t row_num) {
        DCHECK(block.columns() == columns_num)
                << fmt::format("block.columns()!=columns_num, block.columns()={}, columns_num={}",
                               block.columns(), columns_num);

        reserve_for_first_append(1);
        for (size_t i = 0; i < columns_num; ++i) {
            block.get_column_by_position(i)->insert_from(*columns[i], row_num);
        }
    }

    void sort() {
        auto block_view = to_block_view();
        auto sorted_block = block_view.clone_empty();
        HybridSorter hybrid_sorter;
        sort_block(block_view, sorted_block, sort_desc, hybrid_sorter, block_view.rows());
        block = MutableBlock(std::move(sorted_block));
    }

private:
    void reserve_for_first_append(size_t rows) {
        // An empty ARRAY sort key has one parent row but zero child rows; reserve would
        // allocate every nested field. Flat columns still avoid batch-sized first buffers.
        if (rows != 0 && block.rows() == 0) {
            for (size_t i = 0; i < block.columns(); ++i) {
                const auto type = block.get_datatype_by_position(i)->get_primitive_type();
                // AGG_STATE can use a physical ARRAY column, despite its scalar logical tag.
                if (!is_complex_type(type) && type != TYPE_VARIANT && type != TYPE_AGG_STATE) {
                    auto& column = *block.get_column_by_position(i);
                    // STRING and JSONB both use ColumnString. Empty or NULL rows need offsets
                    // (and null bits), not a chars buffer of the same size as the row count.
                    if (is_string_type(type) || type == TYPE_JSONB) {
                        IColumn* nested = &column;
                        if (column.is_nullable()) {
                            auto& nullable = assert_cast<ColumnNullable&>(column);
                            nullable.get_null_map_data().reserve(rows);
                            nested = &nullable.get_nested_column();
                        }
                        assert_cast<ColumnString&>(*nested).get_offsets().reserve(rows);
                    } else {
                        column.reserve(rows);
                    }
                }
            }
        }
    }

    void append_block(const AggregateFunctionSortData& rhs, size_t start, size_t length) {
        DCHECK_EQ(block.columns(), rhs.block.columns());
        reserve_for_first_append(length);
        for (size_t i = 0; i < block.columns(); ++i) {
            DCHECK(block.get_datatype_by_position(i)->equals(
                    *rhs.block.get_datatype_by_position(i)))
                    << "lhs type: " << block.get_datatype_by_position(i)->get_name()
                    << ", rhs type: " << rhs.block.get_datatype_by_position(i)->get_name();
            block.get_column_by_position(i)->insert_range_from(*rhs.block.get_column_by_position(i),
                                                               start, length);
        }
    }

    Block to_block_view() const {
        ColumnsWithTypeAndName columns_with_schema;
        columns_with_schema.reserve(block.columns());
        for (size_t i = 0; i < block.columns(); ++i) {
            columns_with_schema.emplace_back(
                    static_cast<const IColumn&>(*block.get_column_by_position(i)).get_ptr(),
                    block.get_datatype_by_position(i), "");
        }
        return {std::move(columns_with_schema)};
    }
};

template <typename Data>
class AggregateFunctionSort final
        : public IAggregateFunctionDataHelper<Data, AggregateFunctionSort<Data>> {
private:
    static constexpr auto prefix_size = sizeof(Data);
    AggregateFunctionPtr _nested_func;
    DataTypes _arguments;
    const SortDescription& _sort_desc;
    Block _block;
    const RuntimeState* _state = nullptr;

    AggregateDataPtr get_nested_place(AggregateDataPtr __restrict place) const noexcept {
        return place + prefix_size;
    }

    ConstAggregateDataPtr get_nested_place(ConstAggregateDataPtr __restrict place) const noexcept {
        return place + prefix_size;
    }

public:
    AggregateFunctionSort(AggregateFunctionPtr nested_func, const DataTypes& arguments,
                          const SortDescription& sort_desc, const RuntimeState* state)
            : IAggregateFunctionDataHelper<Data, AggregateFunctionSort>(arguments),
              _nested_func(std::move(nested_func)),
              _arguments(arguments),
              _sort_desc(sort_desc),
              _state(state) {
        if (auto* f = _nested_func->transmit_to_stable(); f) {
            _nested_func = AggregateFunctionPtr(f);
        }
        for (const auto& type : _arguments) {
            _block.insert({type, ""});
        }
    }

    void add(AggregateDataPtr __restrict place, const IColumn** columns, ssize_t row_num,
             Arena&) const override {
        this->data(place).add(columns, _arguments.size(), row_num);
    }

    void merge(AggregateDataPtr __restrict place, ConstAggregateDataPtr rhs,
               Arena&) const override {
        this->data(place).merge(this->data(rhs));
    }

    void serialize(ConstAggregateDataPtr __restrict place, BufferWritable& buf) const override {
        this->data(place).serialize(_state, buf);
    }

    void deserialize(AggregateDataPtr __restrict place, BufferReadable& buf,
                     Arena&) const override {
        this->data(place).deserialize(buf);
    }

    void insert_result_into(ConstAggregateDataPtr targetplace, IColumn& to) const override {
        // place is essentially an AggregateDataPtr, passed as a ConstAggregateDataPtr.
        auto* place = const_cast<AggregateDataPtr>(targetplace);
        Arena arena;
        if (!this->data(place).block.empty()) {
            this->data(place).sort();

            ColumnRawPtrs arguments_nested;
            for (int i = 0; i < _arguments.size() - _sort_desc.size(); i++) {
                arguments_nested.emplace_back(
                        this->data(place).block.get_column_by_position(i).get());
            }

            _nested_func->add_batch_single_place(arguments_nested[0]->size(),
                                                 get_nested_place(place), arguments_nested.data(),
                                                 arena);
        }

        _nested_func->insert_result_into(get_nested_place(place), to);
    }

    void check_input_columns_type(const IColumn** columns) const override {
        this->check_columns_type(_arguments, columns);
        _nested_func->check_input_columns_type(columns);
    }

    void check_result_column_type(const IColumn& to) const override {
        _nested_func->check_result_column_type(to);
    }

    size_t size_of_data() const override { return prefix_size + _nested_func->size_of_data(); }

    size_t align_of_data() const override { return _nested_func->align_of_data(); }

    void create(AggregateDataPtr __restrict place) const override {
        new (place) Data(_sort_desc, _block);
        SAFE_CREATE(_nested_func->create(get_nested_place(place)), this->data(place).~Data());
    }

    void destroy(AggregateDataPtr __restrict place) const noexcept override {
        this->data(place).~Data();
        _nested_func->destroy(get_nested_place(place));
    }

    String get_name() const override { return _nested_func->get_name() + "Sort"; }

    DataTypePtr get_return_type() const override { return _nested_func->get_return_type(); }
};

AggregateFunctionPtr transform_to_sort_agg_function(const AggregateFunctionPtr& nested_function,
                                                    const DataTypes& arguments,
                                                    const SortDescription& sort_desc,
                                                    RuntimeState* state);
} // namespace doris
