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

#include "exec/common/aggregate_groups.h"

#include <algorithm>
#include <cstring>

#include "core/block/block.h"
#include "core/column/column_fixed_length_object.h"
#include "core/column/column_vector.h"
#include "exec/common/grouping_keys.h"
#include "exec/common/util.hpp"
#include "exec/pipeline/shared_state.h"
#include "exprs/aggregate/aggregate_function_count.h"
#include "exprs/vectorized_agg_fn.h"
#include "exprs/vexpr.h"
#include "exprs/vexpr_context.h"

namespace doris {

void destroy_aggregate_states(AggregateDataPtr place, std::span<AggFnEvaluator* const> evaluators,
                              std::span<const size_t> offsets) {
    for (size_t i = 0; i < evaluators.size(); ++i) {
        evaluators[i]->destroy(place + offsets[i]);
    }
}

void create_aggregate_states(AggregateDataPtr place, std::span<AggFnEvaluator* const> evaluators,
                             std::span<const size_t> offsets) {
    size_t created = 0;
    try {
        for (; created < evaluators.size(); ++created) {
            evaluators[created]->create(place + offsets[created]);
        }
    } catch (...) {
        destroy_aggregate_states(place, evaluators.first(created), offsets);
        throw;
    }
}

AggregateGroups AggregateGroups::from(AggSharedState& state) {
    return {.arena = state.agg_arena_pool,
            .evaluators = state.aggregate_evaluators,
            .offsets = state.offsets_of_aggregate_states,
            .state_size = state.total_size_of_aggregate_states,
            .alignment = state.align_aggregate_states,
            .container = state.aggregate_data_container.get(),
            .limit = state.ordered_limit.get()};
}

void AggregateGroups::_create(AggregateDataPtr& slot, AggregateDataPtr state, uint32_t row,
                              const EqualityKeyColumns& columns) const {
    create_aggregate_states(state, evaluators, offsets);
    commit_aggregate_state(
            slot, state,
            [&] {
                if (limit && limit->ready()) {
                    limit->add_group(row, columns);
                }
            },
            [&](AggregateDataPtr place) { destroy_aggregate_states(place, evaluators, offsets); });
}

namespace {
template <typename Process>
void insert_groups(const AggregateLookup& lookup, const EqualityKeyColumns& columns,
                   Process&& process) {
    std::visit(Overload {[](std::monostate&) {
                             throw Exception(ErrorCode::INTERNAL_ERROR, "uninited hash table");
                         },
                         [&](auto& context) {
                             SCOPED_TIMER(lookup.compute_timer);
                             const auto keys = context.prepare_keys(columns);
                             SCOPED_TIMER(lookup.emplace_timer);
                             process(keys, context.table());
                             COUNTER_UPDATE(lookup.input_counter, keys.size());
                         }},
               lookup.data.context);
}
} // namespace

void AggregateLookup::emplace(const EqualityKeyColumns& columns, const AggregateGroups& groups,
                              AggregateDataPtr* places) const {
    insert_groups(
            *this, columns, [&]<typename Table>(const PreparedKeys<Table>& keys, Table& table) {
                keys.for_each_key(table, [&](uint32_t row, auto insert) {
                    places[row] =
                            groups.get_or_create<typename Table::key_type>(columns, row, insert);
                });
            });
}

void AggregateLookup::count(const EqualityKeyColumns& columns, Arena& arena,
                            const IColumn* partial_counts) const {
    const auto* counts =
            partial_counts ? reinterpret_cast<const AggregateFunctionCountData*>(
                                     assert_cast<const ColumnFixedLengthObject&>(*partial_counts)
                                             .get_data()
                                             .data())
                           : nullptr;
    insert_groups(*this, columns, [&](const auto& keys, auto& table) {
        keys.for_each_key(table, [&](uint32_t row, auto insert) {
            update_inline_count(insert, arena, counts ? counts[row].count : 1);
        });
    });
}

void AggregateLookup::find(const EqualityKeyColumns& columns, AggregateDataPtr* places) const {
    std::visit(Overload {[](std::monostate&) {
                             throw Exception(ErrorCode::INTERNAL_ERROR, "uninited hash table");
                         },
                         [&](auto& context) {
                             SCOPED_TIMER(compute_timer);
                             const auto keys = context.prepare_keys(columns);
                             keys.find_batch(context.table(), [&](uint32_t row, auto* slot) {
                                 places[row] = slot ? *slot : nullptr;
                             });
                         }},
               data.context);
}

namespace {

// Inline COUNT stores the UInt64 bits directly in each mapped slot. Its
// serialized state and its non-null BIGINT result have the same width.
void write_inline_counts(IColumn& column, const std::vector<AggregateDataPtr>& values,
                         bool finalize) {
    static_assert(sizeof(AggregateDataPtr) == sizeof(UInt64));
    static_assert(sizeof(AggregateFunctionCountData) == sizeof(UInt64));
    const size_t rows = values.size();
    if (rows == 0) {
        return;
    }
    column.resize(rows);
    void* dest;
    if (finalize) {
        dest = assert_cast<ColumnInt64&>(column).get_data().data();
    } else {
        dest = assert_cast<ColumnFixedLengthObject&>(column).get_data().data();
    }
    DCHECK_EQ(column.byte_size(), rows * sizeof(UInt64));
    std::memcpy(dest, values.data(), rows * sizeof(UInt64));
}

} // namespace

bool AggregateGroupReader::read(Block& block, uint32_t batch_size, bool reuse,
                                const RowDescriptor* final_schema) const {
    ColumnsWithTypeAndName schema;
    if (!reuse) {
        if (final_schema) {
            schema = VectorizedUtils::create_columns_with_type_and_name(*final_schema);
            // Restore the layout used at insertion. An output-only nullable wrapper
            // would make packed and serialized keys appear to contain extra NULL flags.
            for (size_t i = 0; i < key_exprs.size(); ++i) {
                schema[i].type = key_exprs[i]->root()->data_type();
            }
        } else {
            for (const auto& key : key_exprs) {
                schema.emplace_back(nullptr, key->root()->data_type(), key->root()->expr_name());
            }
            for (const auto* evaluator : evaluators) {
                schema.emplace_back(nullptr, evaluator->get_serialized_type(), "");
            }
        }
    }

    const auto key_count = key_exprs.size();
    MutableColumns columns;
    columns.reserve(key_count + evaluators.size());
    for (size_t i = 0; i < key_count; ++i) {
        columns.emplace_back(reuse ? IColumn::mutate(std::move(block.get_by_position(i).column))
                                   : schema[i].type->create_column());
    }

    const bool eos = _read_keys(columns, batch_size);
    {
        SCOPED_TIMER(insert_values_timer);
        for (size_t i = 0; i < evaluators.size(); ++i) {
            const auto slot = key_count + i;
            auto* evaluator = evaluators[i];
            MutableColumnPtr result;
            if (reuse) {
                result = IColumn::mutate(std::move(block.get_by_position(slot).column));
            } else if (final_schema) {
                result = schema[slot].type->create_column();
            } else {
                result = evaluator->create_serialize_column();
            }
            if (source.is_inline_count()) {
                DCHECK_EQ(evaluators.size(), 1);
                write_inline_counts(*result, values, final_schema != nullptr);
            } else if (final_schema) {
                evaluator->insert_result_info_vec(values, offsets[i], result.get(), values.size());
            } else {
                evaluator->serialize_to_column(values, offsets[i], result, values.size());
            }
            columns.emplace_back(std::move(result));
        }
    }
    if (!reuse) {
        block = Block(schema);
    }
    block.set_columns(std::move(columns));
    return eos;
}

bool AggregateGroupReader::_read_keys(MutableColumns& columns, uint32_t batch_size) const {
    return std::visit(
            Overload {[](std::monostate&) -> bool {
                          throw Exception(ErrorCode::INTERNAL_ERROR, "uninited hash table");
                      },
                      [&](auto& context) {
                          using Key = typename std::decay_t<decltype(context)>::Key;
                          auto& table = context.table();
                          auto& keys = context.output_keys;
                          const auto size = std::min<size_t>(table.size(), batch_size);
                          keys.resize(size);
                          values.resize(size);
                          uint32_t rows = 0;
                          bool done;
                          {
                              SCOPED_TIMER(iterate_timer);
                              if (!source.is_inline_count()) {
                                  auto& states = source.states();
                                  states.init_once();
                                  auto& it = states.iterator;
                                  while (it != states.end() && rows < batch_size) {
                                      keys[rows] = it.template get_key<Key>();
                                      values[rows++] = it.get_aggregate_data();
                                      ++it;
                                  }
                                  done = it == states.end();
                              } else {
                                  auto& it = context.output_iterator();
                                  const auto end = table.end();
                                  while (it != end && rows < batch_size) {
                                      keys[rows] = it.get_first();
                                      values[rows++] = it.get_second();
                                      ++it;
                                  }
                                  done = it == end;
                              }
                          }

                          SCOPED_TIMER(insert_keys_timer);
                          context.insert_keys_into_columns(keys, columns, rows);
                          // Both iterators exclude a single nullable key's NULL slot.
                          // When the batch is full, emit it in the next pull.
                          if (done && table.has_null_key_data()) {
                              if (rows == batch_size) {
                                  done = false;
                              } else {
                                  DCHECK_EQ(columns.size(), 1);
                                  DCHECK(columns.front()->is_nullable());
                                  columns.front()->insert_data(nullptr, 0);
                                  values[rows++] =
                                          table.template get_null_key_data<AggregateDataPtr>();
                              }
                          }
                          values.resize(rows);
                          return done;
                      }},
            data.context);
}

} // namespace doris
