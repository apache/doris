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

#include <bit>
#include <cstddef>
#include <cstdint>
#include <optional>
#include <span>
#include <type_traits>
#include <variant>
#include <vector>

#include "common/logging.h"
#include "exec/common/agg_utils.h"
#include "exec/common/equality_key_columns.h"
#include "exec/common/template_helpers.hpp"
#include "exprs/vexpr_fwd.h"
#include "runtime/runtime_profile.h"

namespace doris {

class AggFnEvaluator;
class Block;
class RowDescriptor;
class GroupingLimit;
struct AggSharedState;

// State construction is shared by grouped aggregation, spill recovery and
// the ungrouped case. The caller owns both the layout and the evaluators.
void create_aggregate_states(AggregateDataPtr place, std::span<AggFnEvaluator* const> evaluators,
                             std::span<const size_t> offsets);
void destroy_aggregate_states(AggregateDataPtr place, std::span<AggFnEvaluator* const> evaluators,
                              std::span<const size_t> offsets);

// A failed insert can leave a key without a state. A bucket merge can also
// transfer ownership to another table. Only populated slots own live states.
// Revoke ownership here so close is safe if a subsequent reset allocation fails.
template <typename Variants>
void destroy_groups(Variants& data, std::span<AggFnEvaluator* const> evaluators,
                    std::span<const size_t> offsets) {
    auto destroy = [&](AggregateDataPtr& slot) {
        if (slot) {
            destroy_aggregate_states(slot, evaluators, offsets);
            slot = nullptr;
        }
    };
    std::visit(Overload {[](std::monostate&) {},
                         [&](auto& context) {
                             auto& table = context.table();
                             table.for_each_mapped(destroy);
                             if constexpr (stores_null_key<std::decay_t<decltype(table)>>) {
                                 if (table.has_null_key_data()) {
                                     destroy(table.template get_null_key_data<AggregateDataPtr>());
                                     table.has_null_key_data() = false;
                                 }
                             }
                         }},
               data.context);
}

/// Borrowed only while processing one batch. Ordinary groups keep their
/// output key in the data container. Bucketed groups iterate the table itself.
struct AggregateGroups {
    Arena& arena;
    const std::vector<AggFnEvaluator*>& evaluators;
    const std::vector<size_t>& offsets;
    size_t state_size;
    size_t alignment;
    AggregateDataContainer* container;
    GroupingLimit* limit;

    static AggregateGroups from(AggSharedState& state);

    template <typename Key, typename Insert>
    AggregateDataPtr get_or_create(const EqualityKeyColumns& columns, uint32_t row,
                                   Insert&& insert) const {
        // A string subtable can resize after its constructor callback and
        // revoke the slot on failure. Only create states once insertion returns.
        std::optional<Key> new_key;
        auto* slot = insert(
                [&](const auto& ctor, const auto& key, auto origin) {
                    // For short strings origin is the output string and key is
                    // its packed integer. Only the creator needs a durable copy.
                    construct_persistent_key(ctor, key, origin, arena, nullptr);
                    new_key.emplace(origin);
                },
                [&](auto& mapped) { _create(mapped, _allocate(), row, columns); });
        if (new_key) {
            auto* state = container ? container->append_data(*new_key) : _allocate();
            _create(*slot, state, row, columns);
        }
        return *slot;
    }

private:
    AggregateDataPtr _allocate() const { return arena.aligned_alloc(state_size, alignment); }
    void _create(AggregateDataPtr& slot, AggregateDataPtr state, uint32_t row,
                 const EqualityKeyColumns& columns) const;
};

/// Simple COUNT stores the counter directly in the mapped slot and needs no
/// separate group state or original string when the key is packed inline.
inline void add_inline_count(AggregateDataPtr& slot, UInt64 increment) {
    slot = std::bit_cast<AggregateDataPtr>(std::bit_cast<UInt64>(slot) + increment);
}

template <typename Insert>
void update_inline_count(Insert&& insert, Arena& arena, UInt64 increment) {
    auto* slot = insert([&](const auto& ctor, auto key,
                            auto&) { construct_persistent_key(ctor, key, key, arena, nullptr); },
                        [](auto& mapped) { mapped = nullptr; });
    add_inline_count(*slot, increment);
}

/// Shared dispatch for ordinary aggregation, streaming and spill recovery.
struct AggregateLookup {
    AggregatedDataVariants& data;
    RuntimeProfile::Counter* compute_timer;
    RuntimeProfile::Counter* emplace_timer;
    RuntimeProfile::Counter* input_counter;

    void emplace(const EqualityKeyColumns& columns, const AggregateGroups& groups,
                 AggregateDataPtr* places) const;
    void count(const EqualityKeyColumns& columns, Arena& arena,
               const IColumn* partial_counts = nullptr) const;
    void find(const EqualityKeyColumns& columns, AggregateDataPtr* places) const;
};

/// One pull from ordinary or streaming aggregation. Iterators live on the
/// table/container and outlive this view. Only inline COUNT skips the state
/// container and reads the counter bits directly from the hash table.
struct AggregateGroupReader {
    class Source {
    public:
        static Source from_states(AggregateDataContainer& states) { return Source(&states); }
        static Source inline_count() { return Source(nullptr); }

        bool is_inline_count() const { return _states == nullptr; }
        AggregateDataContainer& states() const {
            DCHECK(!is_inline_count());
            return *_states;
        }

    private:
        explicit Source(AggregateDataContainer* states) : _states(states) {}
        AggregateDataContainer* _states;
    };

    AggregatedDataVariants& data;
    Source source;
    const VExprContextSPtrs& key_exprs;
    const std::vector<AggFnEvaluator*>& evaluators;
    const std::vector<size_t>& offsets;
    std::vector<AggregateDataPtr>& values;
    RuntimeProfile::Counter* iterate_timer;
    RuntimeProfile::Counter* insert_keys_timer;
    RuntimeProfile::Counter* insert_values_timer;

    /// Return true after the last group. Without a final schema, emit
    /// intermediate states that can be merged again, including after spill.
    bool read(Block& block, uint32_t batch_size, bool reuse,
              const RowDescriptor* final_schema) const;

private:
    bool _read_keys(MutableColumns& columns, uint32_t batch_size) const;
};

} // namespace doris
