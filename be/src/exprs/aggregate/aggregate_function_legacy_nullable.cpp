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

#include "agent/be_exec_version_manager.h"
#include "core/column/column_nullable.h"
#include "core/data_type/data_type_agg_state.h"
#include "exprs/aggregate/aggregate_function.h"

namespace doris {

void IAggregateFunction::insert_agg_state_result(ConstAggregateDataPtr place, IColumn& to,
                                                 bool wrap_nullable) const {
    if (!wrap_nullable) {
        insert_result_into(place, to);
        return;
    }
    // For example, AVG has no result until its serialized count becomes positive.
    if (!has_agg_state_value(place)) {
        to.insert_default();
        return;
    }
    auto& nullable = assert_cast<ColumnNullable&>(to);
    insert_result_into(place, nullable.get_nested_column());
    nullable.get_null_map_data().push_back(0);
}

namespace {

// SUM(0) and BITMAP_INTERSECT(bitmap_empty()) are valid inputs. Neither native
// column has a spare value for an empty state. Use the nullable flag + byte stream
// layout only for these AGG_STATE signatures, leaving ordinary aggregation untouched.
class AggregateFunctionStatePresence final
        : public IAggregateFunctionHelper<AggregateFunctionStatePresence> {
public:
    explicit AggregateFunctionStatePresence(AggregateFunctionPtr nested)
            : IAggregateFunctionHelper(nested->get_argument_types()),
              _nested(std::move(nested)),
              _offset(_nested->align_of_data()),
              _nullable_input(argument_types[0]->is_nullable()) {}

    // A legacy zero is a value. No bit in a pre-v22 cell can tell us otherwise.
    AggregateDataPtr legacy_payload(AggregateDataPtr place) const {
        place[0] = 1;
        return place + _offset;
    }

    String get_name() const override { return _nested->get_name(); }
    DataTypePtr get_return_type() const override { return _nested->get_return_type(); }
    size_t size_of_data() const override { return _offset + _nested->size_of_data(); }
    size_t align_of_data() const override { return _offset; }
    bool is_trivial() const override { return _nested->is_trivial(); }
    bool has_agg_state_value(ConstAggregateDataPtr place) const override { return place[0] != 0; }

    void set_version(int v) override {
        IAggregateFunctionHelper::set_version(v);
        _nested->set_version(v);
    }
    void create(AggregateDataPtr place) const override {
        place[0] = 0;
        _nested->create(place + _offset);
    }
    void reset(AggregateDataPtr place) const override {
        place[0] = 0;
        _nested->reset(place + _offset);
    }
    void destroy(AggregateDataPtr place) const noexcept override {
        _nested->destroy(place + _offset);
    }

    void add(AggregateDataPtr place, const IColumn** columns, ssize_t row,
             Arena& arena) const override {
        // Nullable bitmap inputs are skipped by the nested function. They must not
        // mark a partition as containing an actual empty bitmap.
        if (_nullable_input && columns[0]->is_null_at(row)) {
            return;
        }
        _nested->add(place + _offset, columns, row, arena);
        place[0] = 1;
    }
    void merge(AggregateDataPtr place, ConstAggregateDataPtr rhs, Arena& arena) const override {
        // Intersecting with a missing partial would discard every bit in the destination.
        if (has_agg_state_value(rhs)) {
            _nested->merge(place + _offset, rhs + _offset, arena);
            place[0] = 1;
        }
    }
    void serialize(ConstAggregateDataPtr place, BufferWritable& buf) const override {
        buf.write_binary(place[0]);
        if (has_agg_state_value(place)) {
            _nested->serialize(place + _offset, buf);
        }
    }
    void deserialize(AggregateDataPtr place, BufferReadable& buf, Arena& arena) const override {
        buf.read_binary(place[0]);
        if (has_agg_state_value(place)) {
            _nested->deserialize(place + _offset, buf, arena);
        }
    }
    void insert_result_into(ConstAggregateDataPtr place, IColumn& to) const override {
        _nested->insert_result_into(place + _offset, to);
    }

private:
    AggregateFunctionPtr _nested;
    const size_t _offset;
    const bool _nullable_input;
};

} // namespace

AggregateFunctionPtr make_agg_state_with_presence(AggregateFunctionPtr function) {
    return std::make_shared<AggregateFunctionStatePresence>(std::move(function));
}

MutableColumnPtr DataTypeAggState::convert_presence(const DataTypeAggState& target,
                                                    const IColumn& input,
                                                    const UInt8* null_map) const {
    const auto& source_fn = get_nested_function();
    const auto& target_fn = target.get_nested_function();
    const auto& flagged = assert_cast<const AggregateFunctionStatePresence&>(
            has_presence_flag() ? *source_fn : *target_fn);
    auto output = target.create_column();
    output->reserve(input.size());
    AlignedAggregateData storage(flagged.size_of_data(), flagged.align_of_data());
    auto* place = storage.data();
    Arena arena;
    for (size_t row = 0; row < input.size(); ++row) {
        // A NULL-extended row may have no serialized payload at all.
        if (null_map && null_map[row]) {
            output->insert_default();
            continue;
        }
        flagged.create(place);
        {
            DEFER(flagged.destroy(place));
            // Both codecs use the same accumulator. On a downgrade an empty state
            // can only be represented by its legacy identity (e.g. zero for SUM).
            auto* payload = flagged.legacy_payload(place);
            source_fn->deserialize_from_column_row(has_presence_flag() ? place : payload, input,
                                                   row, arena);
            target_fn->serialize_without_key_to_column(target.has_presence_flag() ? place : payload,
                                                       *output);
        }
        arena.clear();
    }
    return output;
}

// AGG_STATE's persisted nullable representation predates native intermediate columns.
// Keep String as this wrapper's serialized column for rowsets, compaction and Exchange.
// The nested aggregate keeps the selected function codec. This adapter only changes
// the serialized column representation; it does not select an execution implementation.
// Every add/merge/reset operates on the same V2 execution state.
// Other native AGG_STATE types (count, bitmap, array, map) retain their existing codecs.

AggregateFunctionPtr make_agg_state_compatible_function(AggregateFunctionPtr function) {
    if (function->has_legacy_nullable_state_format()) {
        const auto* concrete_function = function.get();
        return concrete_function->create_legacy_nullable_codec(std::move(function));
    }
    return function;
}

AggregateFunctionPtr make_nullable_wire_compatible_function(AggregateFunctionPtr function,
                                                            int be_exec_version,
                                                            bool legacy_unary_v2) {
    // Before version 21, only unary functions have a native nullable codec. The old
    // protocol flag tells us which unary codec a coordinator requested; computation is V2
    // in both cases. Persisted AGG_STATE uses its separate, session-independent boundary.
    if (be_exec_version < USE_UNIFIED_NULLABLE_AGGREGATION_VERSION &&
        (function->get_argument_types().size() > 1 || !legacy_unary_v2)) {
        return make_agg_state_compatible_function(std::move(function));
    }
    return function;
}

} // namespace doris
