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

#include "exec/operator/hashjoin_build_sink.h"

#include <algorithm>
#include <bit>
#include <cstdlib>
#include <limits>
#include <string>
#include <type_traits>
#include <variant>

#include "common/config.h"
#include "core/block/block.h"
#include "core/column/column_const.h"
#include "core/column/column_nullable.h"
#include "core/column/column_string.h"
#include "core/custom_allocator.h"
#include "core/data_type/data_type_nullable.h"
#include "core/data_type/primitive_type.h"
#include "core/string_ref.h"
#include "exec/common/asof_grouping.h"
#include "exec/common/hash_table/hash_key_type.h"
#include "exec/common/hash_table/hash_map_util.h"
#include "exec/common/hash_table/packed_string_join_key.h"
#include "exec/common/join_utils.h"
#include "exec/common/template_helpers.hpp"
#include "exec/operator/hashjoin_probe_operator.h"
#include "exec/operator/operator.h"
#include "exec/pipeline/pipeline_task.h"
#include "exprs/vslot_ref.h"
#include "util/pretty_printer.h"
#include "util/simd/bits.h"
#include "util/uid_util.h"

namespace doris {
namespace {
bool hash_table_built(const HashJoinSharedState* shared_state) {
    DORIS_CHECK(shared_state != nullptr);
    DORIS_CHECK(!shared_state->hash_table_variant_vector.empty());
    return !std::holds_alternative<std::monostate>(
            shared_state->hash_table_variant_vector.front()->method_variant);
}

// prepare_build sizes the hash table with one extra element, then appends
// the NULL and no-match buckets. build_slots already includes mock row 0.
size_t asof_hash_head_slots(size_t build_slots) {
    return hash_join_table_calc_bucket_size(build_slots + 1) + 2;
}

// The last input is appended, not transferred. A 128 KiB string can arrive
// after a one-byte prefix; the prefix's average row size cannot predict it.
size_t asof_merge_bytes(const MutableBlock& prefix, const Block& block) {
    size_t copy = 0;
    size_t temporary = 0;
    for (size_t i = 0; i < block.columns(); ++i) {
        const auto& input = block.get_by_position(i).column;
        const auto* constant = check_and_get_column<ColumnConst>(input.get());
        const auto& src = constant ? constant->get_data_column() : *input;
        const size_t repeats = constant ? block.rows() : 1;
        const size_t bytes = constant ? src.byte_size() * repeats : src.allocated_bytes();
        // merge_ignore_overflow expands one constant column at a time.
        if (constant) {
            temporary = std::max(temporary, bytes);
        }
        if (prefix.empty()) {
            copy += bytes;
            continue;
        }
        const auto& dst = *prefix.get_column_by_position(i);
        if (src.is_column_string()) {
            // Chars and offsets grow separately. Reallocation charges the new
            // buffer before freeing the old one, even for a one-row append.
            const size_t chars = with_join_string_column(
                    src, [&](const auto& col) { return col.get_chars().size() * repeats; });
            auto growth = [](const auto& buffer, size_t extra) {
                const size_t n = buffer.size() + extra;
                return n > buffer.capacity() ? buffer.allocated_bytes_for_elements(n) : 0;
            };
            copy += with_join_string_column(dst, [&](const auto& col) {
                return growth(col.get_chars(), chars) + growth(col.get_offsets(), block.rows());
            });
            if (const auto* nullable = check_and_get_column<ColumnNullable>(dst)) {
                copy += growth(nullable->get_null_map_data(), block.rows());
            }
        } else if (constant || !dst.has_enough_capacity(src)) {
            copy += dst.allocated_bytes() + bytes;
        }
    }
    // _do_evaluate appends the time and any computed keys after the input
    // columns. They are not in the pending block yet; keep a growth allowance
    // based on the materialized prefix for those columns only.
    for (size_t i = block.columns(); i < prefix.columns(); ++i) {
        const auto& dst = *prefix.get_column_by_position(i);
        const size_t needed = dst.byte_size() + dst.byte_size() / prefix.rows() * block.rows();
        if (needed > dst.allocated_bytes()) {
            copy += std::bit_ceil(needed);
        }
    }
    return copy + temporary;
}

// Match _extract_join_column: only null-safe composite keys carry a NULL
// flag in the packed tuple. Ordinary equality uses an external null map.
std::vector<DataTypePtr> build_key_types(const VExprContextSPtrs& keys,
                                         const std::vector<bool>& serialize_null) {
    std::vector<DataTypePtr> types;
    types.reserve(keys.size());
    for (size_t i = 0; i < keys.size(); ++i) {
        const auto& type = keys[i]->root()->data_type();
        types.emplace_back(serialize_null[i] ? make_nullable(type) : remove_nullable(type));
    }
    return types;
}

// Key vectors outlive grouping, including rows skipped for NULL times.
// MethodKeysFixed packs two BIGINTs into UInt128, or UInt136 with a NULL flag.
size_t asof_composite_key_bytes(const VExprContextSPtrs& keys,
                                const std::vector<bool>& serialize_null, size_t slots,
                                const MutableBlock& block, std::span<const int> key_ids,
                                const Block* pending, std::vector<size_t>& prefix_widths) {
    const auto types = build_key_types(keys, serialize_null);
    switch (get_hash_key_type_fixed(types)) {
    case HashKeyType::fixed64:
        return slots * sizeof(UInt64);
    case HashKeyType::fixed72:
        return slots * sizeof(UInt72);
    case HashKeyType::fixed96:
        return slots * sizeof(UInt96);
    case HashKeyType::fixed104:
        return slots * sizeof(UInt104);
    case HashKeyType::fixed128:
        return slots * sizeof(UInt128);
    case HashKeyType::fixed136:
        return slots * sizeof(UInt136);
    case HashKeyType::fixed256:
        return slots * sizeof(UInt256);
    default:
        break; // MethodSerialized
    }

    // Batch serialization reserves the sum of column maxima for EVERY
    // slot, including the mock. Above the batch limit it writes row by row.
    size_t row_width = 0;
    size_t payload = 0;
    if (!key_ids.empty() && prefix_widths.empty()) {
        prefix_widths.resize(keys.size());
    }
    for (size_t i = 0; i < keys.size(); ++i) {
        const auto& type = types[i];
        if (type->have_maximum_size_of_value() && !is_complex_type(type->get_primitive_type())) {
            row_width += type->get_size_of_value_in_memory();
            payload += type->get_size_of_value_in_memory() * slots;
            continue;
        }
        const auto& expr = keys[i]->root();
        size_t width = 0;
        auto observe = [&](const IColumn& column, size_t& max_bytes) {
            const auto* c = check_and_get_column<ColumnConst>(column);
            const IColumn& data = c ? c->get_data_column() : column;
            const auto* nullable = check_and_get_column<ColumnNullable>(data);
            const auto& nested = nullable ? nullable->get_nested_column() : data;
            // get_max_row_byte_size scans string offsets. Retrying EOS must
            // not repeat that scan on the same materialized prefix.
            if (max_bytes == 0) {
                max_bytes = nested.get_max_row_byte_size();
            }
            width = std::max(width, max_bytes);
            payload += nested.byte_size() * (c ? column.size() : 1);
        };
        // The prefix already has evaluated expressions. Pending and spilled
        // inputs expose only slots; never execute a computed key for admission.
        if (!key_ids.empty()) {
            observe(*block.get_column_by_position(key_ids[i]), prefix_widths[i]);
        }
        if (expr->is_slot_ref()) {
            const int id = assert_cast<const VSlotRef*>(expr.get())->column_id();
            size_t input_width = 0;
            if (pending && !pending->empty()) {
                observe(*pending->get_by_position(id).column, input_width);
            } else if (key_ids.empty() && !block.empty()) {
                observe(*block.get_column_by_position(id), input_width);
            }
        }
        row_width += width + serialize_null[i];
        payload += slots * serialize_null[i];
    }
    // A fresh Arena starts at 4 KiB. A larger batch also needs a page-rounded
    // chunk (including padding). Row-wise chunks double up to 128 MiB; allow
    // for the current row crossing a chunk without charging its width to all rows.
    constexpr size_t page = 4096;
    constexpr size_t linear_growth = 128UL << 20;
    const size_t batch = row_width * slots;
    const size_t arena =
            batch > config::pre_serialize_keys_limit_bytes
                    ? std::min(std::bit_ceil(payload + row_width + page), payload + linear_growth)
                    : batch + 2 * page;
    return slots * sizeof(StringRef) + arena;
}

// Each new key tuple after row 0 changes at least one slot. Summing slot transitions
// can overcount (e.g. A,B,A), but bounds the number of groups without allocating a
// distinct set during admission. Repartitioning cannot split a repeated key.
size_t asof_group_bound(const MutableBlock& block, const VExprContextSPtrs& keys,
                        std::span<const int> key_ids, size_t max_groups) {
    const size_t first_row = key_ids.empty() ? 0 : 1; // skip the prefix's mock row
    size_t bound = 1;
    for (size_t k = 0; k < keys.size(); ++k) {
        const auto& expr = keys[k]->root();
        const auto type = expr->data_type()->get_primitive_type();
        // Recovery has only input slots. An evaluated prefix can also bound
        // computed keys. NaN comparisons need not preserve key distinctions.
        if ((key_ids.empty() && !expr->is_slot_ref()) ||
            !(is_string_type(type) || is_int_or_bool(type) || is_date_type(type) ||
              is_decimal(type))) {
            return max_groups;
        }
        const int id = key_ids.empty() ? assert_cast<const VSlotRef*>(expr.get())->column_id()
                                       : key_ids[k];
        const auto& col = *block.get_column_by_position(id);
        if (is_column_const(col)) {
            continue;
        }
        for (size_t i = first_row + 1; i < col.size() && bound < max_groups; ++i) {
            bound += col.compare_at(i, i - 1, col, 1) != 0;
        }
    }
    return bound;
}
} // namespace

HashJoinBuildSinkLocalState::HashJoinBuildSinkLocalState(DataSinkOperatorXBase* parent,
                                                         RuntimeState* state)
        : JoinBuildSinkLocalState(parent, state) {
    _finish_dependency = std::make_shared<CountedFinishDependency>(
            parent->operator_id(), parent->node_id(), parent->get_name() + "_FINISH_DEPENDENCY");
}

Status HashJoinBuildSinkLocalState::init(RuntimeState* state, LocalSinkStateInfo& info) {
    RETURN_IF_ERROR(JoinBuildSinkLocalState::init(state, info));
    SCOPED_TIMER(exec_time_counter());
    SCOPED_TIMER(_init_timer);
    _task_idx = info.task_idx;
    auto& p = _parent->cast<HashJoinBuildSinkOperatorX>();
    _shared_state->join_op_variants = p._join_op_variants;
    custom_profile()->add_info_string("InstanceID", print_id(state->fragment_instance_id()));

    _build_expr_ctxs.resize(p._build_expr_ctxs.size());
    for (size_t i = 0; i < _build_expr_ctxs.size(); i++) {
        RETURN_IF_ERROR(p._build_expr_ctxs[i]->clone(state, _build_expr_ctxs[i]));
    }
    _shared_state->build_exprs_size = _build_expr_ctxs.size();

    _should_build_hash_table = true;
    custom_profile()->add_info_string("BroadcastJoin", std::to_string(p._is_broadcast_join));
    if (p._use_shared_hash_table) {
        _should_build_hash_table = info.task_idx == 0;
    }
    custom_profile()->add_info_string("BuildShareHashTable",
                                      std::to_string(_should_build_hash_table));
    custom_profile()->add_info_string("ShareHashTableEnabled",
                                      std::to_string(p._use_shared_hash_table));
    if (!_should_build_hash_table) {
        _dependency->block();
        _finish_dependency->block();
        {
            LockGuard guard(p._mutex);
            p._finish_dependencies.push_back(_finish_dependency);
        }
    } else {
        _dependency->set_ready();
    }

    _build_blocks_memory_usage =
            ADD_COUNTER_WITH_LEVEL(custom_profile(), "MemoryUsageBuildBlocks", TUnit::BYTES, 1);
    _hash_table_memory_usage =
            ADD_COUNTER_WITH_LEVEL(custom_profile(), "MemoryUsageHashTable", TUnit::BYTES, 1);
    _build_arena_memory_usage =
            ADD_COUNTER_WITH_LEVEL(custom_profile(), "MemoryUsageBuildKeyArena", TUnit::BYTES, 1);

    // Build phase
    auto* record_profile = _should_build_hash_table ? custom_profile() : faker_runtime_profile();
    _build_table_timer = ADD_TIMER(custom_profile(), "BuildHashTableTime");
    _build_side_merge_block_timer = ADD_TIMER(custom_profile(), "MergeBuildBlockTime");
    _build_table_insert_timer = ADD_TIMER(record_profile, "BuildTableInsertTime");
    _build_expr_call_timer = ADD_TIMER(record_profile, "BuildExprCallTime");

    // ASOF index build counters (only for ASOF join types)
    if (is_asof_join(p._join_op) && state->enable_profile() && state->profile_level() >= 2) {
        static constexpr auto ASOF_INDEX_BUILD_TIMER = "AsofIndexBuildTime";
        _asof_index_total_timer = ADD_TIMER_WITH_LEVEL(custom_profile(), ASOF_INDEX_BUILD_TIMER, 2);
        _asof_index_expr_timer = ADD_CHILD_TIMER_WITH_LEVEL(custom_profile(), "AsofIndexExprTime",
                                                            ASOF_INDEX_BUILD_TIMER, 2);
        _asof_index_sort_timer = ADD_CHILD_TIMER_WITH_LEVEL(custom_profile(), "AsofIndexSortTime",
                                                            ASOF_INDEX_BUILD_TIMER, 2);
        _asof_index_group_timer = ADD_CHILD_TIMER_WITH_LEVEL(custom_profile(), "AsofIndexGroupTime",
                                                             ASOF_INDEX_BUILD_TIMER, 2);
    }

    _runtime_filter_producer_helper = std::make_shared<RuntimeFilterProducerHelper>(
            _should_build_hash_table, p._is_broadcast_join);
    RETURN_IF_ERROR(
            _runtime_filter_producer_helper->init(state, _build_expr_ctxs, p._runtime_filter_descs,
                                                  p._child->operator_row_desc_after_projection()));
    return Status::OK();
}

Status HashJoinBuildSinkLocalState::open(RuntimeState* state) {
    SCOPED_TIMER(exec_time_counter());
    SCOPED_TIMER(_open_timer);
    RETURN_IF_ERROR(JoinBuildSinkLocalState::open(state));
    return Status::OK();
}

Status HashJoinBuildSinkLocalState::terminate(RuntimeState* state) {
    SCOPED_TIMER(exec_time_counter());
    if (_terminated) {
        return Status::OK();
    }
    // Defensive null-guard: other paths in this file already gate on
    // `_runtime_filter_producer_helper` because cancel / early wake-up may
    // run terminate before the helper is attached. The terminate path used
    // to be the only one missing the guard, which would NPE inside
    // skip_process() and surface as a generic crash deep in the allocator.
    if (_runtime_filter_producer_helper) {
        RETURN_IF_ERROR(_runtime_filter_producer_helper->skip_process(state));
    }
    return JoinBuildSinkLocalState::terminate(state);
}

size_t HashJoinBuildSinkOperatorX::get_recovered_asof_reserve_mem_size(
        const MutableBlock& block, PrimaryKeyBoundsVariant& cached_bounds) const {
    // The file is exhausted. A probe batch is not part of this build.
    const size_t rows = block.rows();
    const size_t build_slots = rows + 1;
    const size_t bytes = asof_hash_head_slots(build_slots) * sizeof(uint32_t) +
                         get_asof_reserve_mem_size(block, rows, {}, &cached_bounds);
    if (_build_expr_ctxs.size() > 1) {
        std::vector<size_t> widths;
        return bytes + asof_composite_key_bytes(_build_expr_ctxs, _serialize_null_into_key,
                                                build_slots, block, {}, nullptr, widths);
    }
    // Both packed and unpacked single-string contexts retain keys even when
    // every timestamp is NULL. Their bucket_nums are already in the index peak.
    if (_build_expr_ctxs.size() != 1 ||
        !is_string_type(_build_expr_ctxs.front()->root()->data_type()->get_primitive_type())) {
        return bytes;
    }
    const auto& expr = _build_expr_ctxs.front()->root();
    // Computed keys are not materialized yet. StringRef also covers the
    // widest packed representation without evaluating the expression.
    size_t width = sizeof(StringRef);
    if (expr->is_slot_ref()) {
        const auto* slot = assert_cast<const VSlotRef*>(expr.get());
        const IColumn* col = block.get_column_by_position(slot->column_id()).get();
        if (const auto* constant = check_and_get_column<ColumnConst>(col)) {
            col = &constant->get_data_column();
        }
        const auto* nullable = check_and_get_column<ColumnNullable>(col);
        const auto* null_map = nullable ? nullable->get_null_map_data().data() : nullptr;
        const size_t length = with_join_string_column(*col, [null_map](const auto& column) {
            return packed_string_join::max_build_key_length(column.get_chars().data(),
                                                            column.get_offsets().data() - 1,
                                                            column.size(), null_map, 0);
        });
        // Match _hash_table_init: 4/8/16 bytes, or StringRef for a
        // non-packable key such as a string ending in a zero byte.
        if (length != 0) {
            width = std::bit_ceil(std::max(length, sizeof(UInt32)));
        }
    }
    return bytes + build_slots * width;
}

size_t HashJoinBuildSinkOperatorX::get_asof_reserve_mem_size(const MutableBlock& block, size_t rows,
                                                             std::span<const int> key_ids,
                                                             PrimaryKeyBoundsVariant* cached_bounds,
                                                             const Block* pending_block,
                                                             size_t* cached_prefix_groups) const {
    DCHECK(is_asof_join(_join_op));
    DORIS_CHECK(_asof_build_side_expr);
    // Materialized build blocks pass evaluated key_ids (and start with mock row 0)
    // or a pending EOS input block. Recovered spill blocks pass neither and contain
    // input slots starting at row 0 without mock row 0.
    const bool is_recovery = key_ids.empty() && pending_block == nullptr && block.rows() > 0;
    const size_t build_slots = is_recovery ? rows + 1 : rows;
    const size_t first_row = key_ids.empty() ? 0 : 1;
    const size_t pending_block_rows = pending_block != nullptr ? pending_block->rows() : 0;
    const IColumn* key = nullptr;
    const IColumn* pending_key = nullptr;
    DataTypePtr key_type;
    if (_build_expr_ctxs.size() == 1) {
        const auto& expr = _build_expr_ctxs.front()->root();
        key_type = expr->data_type();
        if (block.rows() > first_row) {
            if (!key_ids.empty()) {
                key = block.get_column_by_position(key_ids.front()).get();
            } else if (expr->is_slot_ref()) {
                const auto* slot = assert_cast<const VSlotRef*>(expr.get());
                key = block.get_column_by_position(slot->column_id()).get();
            }
        }
        if (pending_block_rows > 0 && expr->is_slot_ref()) {
            const auto* slot = assert_cast<const VSlotRef*>(expr.get());
            if (slot->column_id() >= 0 &&
                static_cast<size_t>(slot->column_id()) < pending_block->columns()) {
                pending_key = pending_block->get_by_position(slot->column_id()).column.get();
            }
        }
    }

    // The hash method is chosen only after EOS. Avoid budgeting one group per
    // row for a compact fixed-width key (e.g. 100M rows in a few thousand regions).
    size_t eligible_rows = rows;
    size_t max_groups = rows;
    size_t direct_range = 0;
    // A computed first batch (or an unevaluated recovered partition) has no
    // prefix. Two unseen values alone can span the entire direct table.
    if (key_type && !key && !pending_key && build_slots > 2) {
        direct_range = direct_mapping_range_limit(primary_key_width(key_type), build_slots, false);
    }
    bool dense = false;
    if (key != nullptr || pending_key != nullptr) {
        PrimaryKeyBoundsVariant local_bounds;
        auto& bounds = cached_bounds ? *cached_bounds : local_bounds;
        std::optional<PrimaryKeyRangeStats> stats;
        size_t observed_rows = 0;
        size_t prefix_range = 0;
        if (key != nullptr) {
            stats = update_primary_key_bounds_for_type(key_type, *key, first_row, bounds);
            observed_rows = block.rows() - first_row;
            if (stats.has_value()) {
                prefix_range = stats->range;
            }
        }
        size_t unseen_pending_rows = 0;
        if (!is_recovery) {
            unseen_pending_rows = pending_block != nullptr
                                          ? pending_block_rows
                                          : (rows <= block.rows() ? 0 : rows - block.rows());
        }
        size_t scanned_pending_rows = 0;
        if (pending_key != nullptr && (key == nullptr || stats.has_value())) {
            // Inspect the pending EOS slot on a local copy so cached prefix bounds stay
            // aligned with `block` across retries and later _hash_table_init() extension.
            PrimaryKeyBoundsVariant combined_bounds = bounds;
            reset_primary_key_bounds_cursor(combined_bounds);
            const auto combined_stats =
                    update_primary_key_bounds_for_type(key_type, *pending_key, 0, combined_bounds);
            if (combined_stats.has_value()) {
                stats = combined_stats;
                observed_rows += pending_block_rows;
                scanned_pending_rows = pending_block_rows;
                unseen_pending_rows = 0;
            }
        }
        if (stats.has_value()) {
            const bool keep_null_key =
                    _is_null_safe_eq_join.size() == 1 && _is_null_safe_eq_join.front();
            if (!keep_null_key && stats->non_null_rows < observed_rows) {
                // Ordinary equality skips NULL build keys before inserting group entries or
                // search arrays (e.g. 4M NULL keys in a recovered partition need only bucket
                // scratch). Keep scratch for all build slots but size entries for eligible rows.
                eligible_rows = std::min(rows, stats->non_null_rows + unseen_pending_rows);
                max_groups = eligible_rows;
            }
            // The mask is active only for real NULLs, never for the outer join's mock row.
            // Once a NULL is observed, even an unseen EOS batch cannot lift the sparse cap.
            const size_t limit = direct_mapping_range_limit(
                    primary_key_width(key_type), build_slots, stats->non_null_rows < observed_rows);
            if (stats->range <= limit) {
                // All-NULL builds map [0, 0]. Two unseen or distinct keys can span the limit.
                direct_range =
                        unseen_pending_rows > 0 && stats->non_null_rows + unseen_pending_rows > 1
                                ? limit
                                : std::max<size_t>(stats->range, 1);
            }
            const size_t null_group = keep_null_key ? 1 : 0;
            // Distinct non-NULL keys cannot exceed the combined key span nor
            // prefix_range + scanned_pending_rows (e.g. 1M zeros + 1 outlier key -> <= 2 groups).
            const size_t observed_key_bound =
                    scanned_pending_rows > 0
                            ? std::min(stats->range, prefix_range + scanned_pending_rows)
                            : stats->range;
            max_groups =
                    std::min(eligible_rows, unseen_pending_rows + observed_key_bound + null_group);
            // Select the dense estimate only when every build key has been observed; an
            // unseen pending EOS batch could widen the range and fall back to hashed growth.
            dense = unseen_pending_rows == 0 && direct_range > 0 &&
                    use_dense_asof_grouping(build_slots, direct_range + 1);
        }
    }
    if (is_recovery) {
        // On spill recovery the partition is already in memory; exclude known NULL ASOF
        // timestamps via SIMD null-map count (normal EOS avoids this extra full-column scan).
        const auto& time_expr = _asof_build_side_expr->root();
        if (time_expr->data_type()->is_nullable() && time_expr->is_slot_ref()) {
            const auto* time_slot = assert_cast<const VSlotRef*>(time_expr.get());
            if (time_slot->column_id() >= 0 &&
                static_cast<size_t>(time_slot->column_id()) < block.columns()) {
                const IColumn* time_col =
                        block.get_column_by_position(time_slot->column_id()).get();
                size_t valid_time_rows = block.rows();
                if (const auto* const_col = check_and_get_column<ColumnConst>(time_col)) {
                    valid_time_rows = const_col->is_null_at(0) ? 0 : block.rows();
                } else if (const auto* nullable = check_and_get_column<ColumnNullable>(time_col)) {
                    const auto& null_map = nullable->get_null_map_data();
                    valid_time_rows = simd::count_zero_num(
                            reinterpret_cast<const int8_t*>(null_map.data()), null_map.size());
                }
                if (valid_time_rows < eligible_rows) {
                    eligible_rows = valid_time_rows;
                    max_groups = std::min(max_groups, eligible_rows);
                }
            }
        }
    }
    // A repeated string or composite prefix may contain millions of rows
    // but only one group. Each unmerged row can introduce at most one more.
    if (max_groups > 1 && block.rows() > first_row &&
        (_build_expr_ctxs.size() > 1 || (key && is_string_type(key_type->get_primitive_type())))) {
        size_t local_groups = 0;
        auto& groups = cached_prefix_groups ? *cached_prefix_groups : local_groups;
        if (groups == 0) {
            groups = asof_group_bound(block, _build_expr_ctxs, key_ids, max_groups);
        }
        max_groups = std::min(max_groups, groups + (rows - block.rows()));
    }
    const auto type = _asof_build_side_expr->root()->data_type()->get_primitive_type();
    const size_t index_bytes = type == TYPE_DATEV2
                                       ? estimate_asof_index_bytes<uint32_t>(
                                                 eligible_rows, max_groups, dense, build_slots)
                                       : estimate_asof_index_bytes<uint64_t>(
                                                 eligible_rows, max_groups, dense, build_slots);
    // Direct heads include out-of-range, NULL and miss. Only charge the excess
    // over the hashed head array already counted by the caller.
    const size_t hashed_slots = asof_hash_head_slots(build_slots);
    const size_t direct_heads_extra =
            (std::max(hashed_slots, direct_range + 3) - hashed_slots) * sizeof(uint32_t);
    return direct_heads_extra + index_bytes;
}

size_t HashJoinBuildSinkLocalState::get_reserve_mem_size(RuntimeState* state, bool eos) {
    return get_reserve_mem_size(state, eos, nullptr);
}

size_t HashJoinBuildSinkLocalState::get_reserve_mem_size(RuntimeState* state, bool eos,
                                                         const Block* in_block) {
    if (!_should_build_hash_table) {
        return 0;
    }

    if (_shared_state->build_block) {
        return 0;
    }

    const size_t build_block_rows = _build_side_mutable_block.rows();
    auto& p = _parent->cast<HashJoinBuildSinkOperatorX>();
    const bool asof_eos = eos && is_asof_join(p._join_op);
    size_t size_to_reserve = 0;
    if (asof_eos && in_block) {
        // With an actual EOS input we know the append, including an empty
        // final block. Do not also budget a speculative batch of prefix rows.
        if (!in_block->empty()) {
            size_to_reserve = asof_merge_bytes(_build_side_mutable_block, *in_block);
        }
    } else if (build_block_rows != 0) {
        const auto bytes = _build_side_mutable_block.bytes();
        const auto allocated_bytes = _build_side_mutable_block.allocated_bytes();
        const auto bytes_per_row = bytes / build_block_rows;
        const auto estimated_size_of_next_block = bytes_per_row * state->batch_size();
        // If the new size is greater than 85% of allocalted bytes, it maybe need to realloc.
        if (((estimated_size_of_next_block + bytes) * 100 / allocated_bytes) >= 85) {
            size_to_reserve += static_cast<size_t>(static_cast<double>(allocated_bytes) * 1.15);
        }
    }

    if (asof_eos) {
        const size_t rows = in_block ? std::max<size_t>(1, build_block_rows) + in_block->rows()
                                     : build_block_rows + state->batch_size();
        size_to_reserve += asof_hash_head_slots(rows) * sizeof(uint32_t);
        size_to_reserve +=
                p.get_asof_reserve_mem_size(_build_side_mutable_block, rows, _build_col_ids,
                                            &_build_key_bounds, in_block, &_asof_prefix_groups);
        // _hash_table_init runs after admission. Its variant is still empty;
        // account for retained keys directly, not bucket_nums a second time.
        if (p._build_expr_ctxs.size() > 1) {
            size_to_reserve += asof_composite_key_bytes(
                    p._build_expr_ctxs, p._serialize_null_into_key, rows, _build_side_mutable_block,
                    _build_col_ids, in_block, _asof_prefix_widths);
        } else if (p._build_expr_ctxs.size() == 1 &&
                   is_string_type(
                           p._build_expr_ctxs.front()->root()->data_type()->get_primitive_type())) {
            // StringRef also covers the widest packed key without another scan.
            size_to_reserve += rows * sizeof(StringRef);
        }
        return size_to_reserve + _evaluate_mem_usage;
    }

    if (eos) {
        const size_t rows = build_block_rows + state->batch_size();
        const auto bucket_size = hash_join_table_calc_bucket_size(rows);
        size_to_reserve += bucket_size * sizeof(uint32_t); // JoinHashTable::first
        size_to_reserve += rows * sizeof(uint32_t);        // JoinHashTable::next
        if (p._join_op == TJoinOp::FULL_OUTER_JOIN || p._join_op == TJoinOp::RIGHT_OUTER_JOIN ||
            p._join_op == TJoinOp::RIGHT_ANTI_JOIN || p._join_op == TJoinOp::RIGHT_SEMI_JOIN) {
            size_to_reserve += rows * sizeof(uint8_t); // JoinHashTable::visited
        }
        size_to_reserve += _evaluate_mem_usage;

        ColumnRawPtrs raw_ptrs(_build_expr_ctxs.size());

        if (build_block_rows > 0) {
            auto block = _build_side_mutable_block.to_block();
            std::vector<uint16_t> converted_columns;
            Defer defer([&]() {
                for (auto i : converted_columns) {
                    auto& data = block.get_by_position(i);
                    data.column = remove_nullable(data.column);
                    data.type = remove_nullable(data.type);
                }
                _build_side_mutable_block = MutableBlock(std::move(block));
            });
            ColumnUInt8::MutablePtr null_map_val;
            if (p._join_op == TJoinOp::LEFT_OUTER_JOIN || p._join_op == TJoinOp::FULL_OUTER_JOIN ||
                p._join_op == TJoinOp::ASOF_LEFT_OUTER_JOIN) {
                converted_columns = _convert_block_to_null(block);
                // first row is mocked
                for (int i = 0; i < block.columns(); i++) {
                    auto [column, is_const] = unpack_if_const(block.safe_get_by_position(i).column);
                    assert_cast<ColumnNullable*>(column->assert_mutable().get())
                            ->get_null_map_column()
                            .get_data()
                            .data()[0] = 1;
                }
            }

            null_map_val = ColumnUInt8::create();
            null_map_val->get_data().assign(build_block_rows, (uint8_t)0);

            // Get the key column that needs to be built
            Status st = _extract_join_column(block, null_map_val, raw_ptrs, _build_col_ids);
            if (!st.ok()) {
                throw Exception(st);
            }

            std::visit(Overload {[&](std::monostate& arg) {},
                                 [&](auto&& hash_map_context) {
                                     size_to_reserve += hash_map_context.estimated_size(
                                             raw_ptrs, (uint32_t)block.rows(), true, true,
                                             bucket_size);
                                 }},
                       _shared_state->hash_table_variant_vector.front()->method_variant);
        }
    }
    return size_to_reserve;
}

Status HashJoinBuildSinkLocalState::close(RuntimeState* state, Status exec_status) {
    if (_closed) {
        return Status::OK();
    }
    auto& p = _parent->cast<HashJoinBuildSinkOperatorX>();
    Defer defer {[&]() {
        if (!_should_build_hash_table) {
            return;
        }
        // The build side hash key column maybe no need output, but we need to keep the column in block
        // because it is used to compare with probe side hash key column

        if (p._should_keep_hash_key_column && _build_col_ids.size() == 1) {
            // when key column from build side tuple, we should keep it
            // if key column belong to intermediate tuple, it means _build_col_ids[0] >= _should_keep_column_flags.size(),
            // key column still kept too.
            if (_build_col_ids[0] < p._should_keep_column_flags.size()) {
                p._should_keep_column_flags[_build_col_ids[0]] = true;
            }
        }

        if (_shared_state->build_block) {
            // release the memory of unused column in probe stage
            _shared_state->build_block->clear_column_mem_not_keep(p._should_keep_column_flags,
                                                                  p._use_shared_hash_table);
        }

        if (p._use_shared_hash_table) {
            LockGuard lock(p._mutex);
            // Do not wake non-builders into a monostate hash table after early termination/errors.
            const auto should_signal = !_terminated && hash_table_built(_shared_state);
            if (should_signal) {
                p._signaled = true;
            }
            for (auto& dep : _shared_state->sink_deps) {
                dep->set_ready();
            }
            for (auto& dep : p._finish_dependencies) {
                dep->set_ready();
            }
        }
    }};

    try {
        if (!_terminated && _runtime_filter_producer_helper && !state->is_cancelled()) {
            RETURN_IF_ERROR(_runtime_filter_producer_helper->build(
                    state, _shared_state->build_block.get(), p._use_shared_hash_table,
                    p._runtime_filters));
            // only single join conjunct and left semi join can direct return
            if (p.allow_left_semi_direct_return(state)) {
                auto wrapper = _runtime_filter_producer_helper->detect_local_in_filter(state);
                if (wrapper) {
                    _shared_state->left_semi_direct_return = true;
                    wrapper->set_disable_always_true_logic();
                    custom_profile()->add_info_string(
                            "LeftSemiDirectReturn",
                            std::to_string(_shared_state->left_semi_direct_return));
                }
            }
            RETURN_IF_ERROR(_runtime_filter_producer_helper->publish(state));
        }
    } catch (Exception& e) {
        bool blocked_by_shared_hash_table_signal =
                !_should_build_hash_table && p._use_shared_hash_table && !p._signaled;

        return Status::InternalError(
                "rf process meet error: {}, _terminated: {}, should_build_hash_table: "
                "{}, _finish_dependency: {}, "
                "blocked_by_shared_hash_table_signal: "
                "{}",
                e.to_string(), _terminated, _should_build_hash_table,
                _finish_dependency ? _finish_dependency->debug_string() : "null",
                blocked_by_shared_hash_table_signal);
    }
    if (_runtime_filter_producer_helper) {
        _runtime_filter_producer_helper->collect_realtime_profile(custom_profile());
    }
    return Base::close(state, exec_status);
}

bool HashJoinBuildSinkLocalState::build_unique() const {
    return _parent->cast<HashJoinBuildSinkOperatorX>()._build_unique;
}

void HashJoinBuildSinkLocalState::init_short_circuit_for_probe() {
    auto& p = _parent->cast<HashJoinBuildSinkOperatorX>();
    bool empty_block =
            !_shared_state->build_block ||
            !(_shared_state->build_block->rows() > 1); // build size always mock a row into block
    _shared_state->short_circuit_for_probe =
            ((_shared_state->_has_null_in_build_side &&
              p._join_op == TJoinOp::NULL_AWARE_LEFT_ANTI_JOIN) ||
             (empty_block &&
              (p._join_op == TJoinOp::INNER_JOIN || p._join_op == TJoinOp::LEFT_SEMI_JOIN ||
               p._join_op == TJoinOp::RIGHT_OUTER_JOIN || p._join_op == TJoinOp::RIGHT_SEMI_JOIN ||
               p._join_op == TJoinOp::RIGHT_ANTI_JOIN ||
               p._join_op == TJoinOp::ASOF_LEFT_INNER_JOIN))) &&
            !p._is_mark_join;

    //when build table rows is 0 and not have other_join_conjunct and not _is_mark_join and join type is one of LEFT_OUTER_JOIN/FULL_OUTER_JOIN/LEFT_ANTI_JOIN
    //we could get the result is probe table + null-column(if need output)
    _shared_state->empty_right_table_need_probe_dispose =
            (empty_block && !p._have_other_join_conjunct && !p._is_mark_join) &&
            (p._join_op == TJoinOp::LEFT_OUTER_JOIN || p._join_op == TJoinOp::FULL_OUTER_JOIN ||
             p._join_op == TJoinOp::LEFT_ANTI_JOIN || p._join_op == TJoinOp::ASOF_LEFT_OUTER_JOIN);
}

Status HashJoinBuildSinkLocalState::build_asof_index(Block& block) {
    auto& p = _parent->cast<HashJoinBuildSinkOperatorX>();

    // Only for ASOF JOIN types
    if (!is_asof_join(p._join_op)) {
        return Status::OK();
    }

    // The index owns the extracted keys; the temporary materialized column is no longer needed.
    Defer release_asof_key([&]() { block.erase(_asof_build_col_id); });
    SCOPED_TIMER(_asof_index_total_timer);

    DORIS_CHECK(block.rows() != 0);
    if (block.rows() == 1) {
        // Empty or only mock row
        return Status::OK();
    }

    // Set inequality direction from opcode (moved from probe open())
    _shared_state->asof_inequality_is_greater =
            (p._asof_opcode == TExprOpcode::GE || p._asof_opcode == TExprOpcode::GT);
    _shared_state->asof_inequality_is_strict =
            (p._asof_opcode == TExprOpcode::GT || p._asof_opcode == TExprOpcode::LT);

    // The ASOF key was materialized on real input rows before merging with the mock row.
    auto asof_build_col = block.get_by_position(_asof_build_col_id).column;

    // Handle nullable: extract nested column for value access, keep nullable for null checks
    const ColumnNullable* nullable_col = nullptr;
    ColumnPtr build_col_nested = asof_build_col;
    if (const auto* nullable = check_and_get_column<ColumnNullable>(asof_build_col.get())) {
        nullable_col = nullable;
        build_col_nested = nullable_col->get_nested_column_ptr();
    }

    const uint8_t* time_nulls = nullable_col ? nullable_col->get_null_map_data().data() : nullptr;
    asof_column_dispatch(build_col_nested.get(), [&](const auto* typed_col) {
        using ColType = std::remove_const_t<std::remove_pointer_t<decltype(typed_col)>>;
        if constexpr (std::is_same_v<ColType, IColumn>) {
            throw Exception(ErrorCode::INTERNAL_ERROR,
                            "Unsupported ASOF column type for inline optimization");
        } else {
            const auto& data = typed_col->get_data();
            using IntType = typename AsofColumnIntType<ColType>::type;
            auto& groups = _shared_state->asof_index_groups.emplace<AsofIndexGroups<IntType>>();
            size_t table_growth = 0;
            auto build_groups = [&](auto& ctx) {
                auto& table = *ctx.hash_table;
                SCOPED_TIMER(_asof_index_group_timer);
                // The build counters already include the bucket heads. Only hashed
                // groups allocate additional collision links during insertion.
                const size_t before = table.get_byte_size();
                table.build_asof_groups(
                        ctx.bucket_nums, time_nulls,
                        [&](uint32_t row) { return data[row].to_date_int_val(); }, groups);
                table_growth = table.get_byte_size() - before;
                // Probe initializes its own bucket numbers for each input block. Release
                // build scratch before sorting, never grow a tiny EOS block to a full batch.
                DorisVector<uint32_t>().swap(ctx.bucket_nums);
            };
            std::visit(
                    Overload {[](std::monostate&) { DORIS_CHECK(false); }, std::move(build_groups)},
                    _shared_state->hash_table_variant_vector.front()->method_variant);
            SCOPED_TIMER(_asof_index_sort_timer);
            const size_t index_bytes = table_growth + finalize_asof_groups(groups);
            COUNTER_UPDATE(_hash_table_memory_usage, index_bytes);
            COUNTER_UPDATE(_memory_used_counter, index_bytes);
        }
    });

    return Status::OK();
}

Status HashJoinBuildSinkLocalState::_do_evaluate(Block& block, VExprContextSPtrs& exprs,
                                                 RuntimeProfile::Counter& expr_call_timer,
                                                 std::vector<int>& res_col_ids, bool is_mock) {
    auto origin_size = block.allocated_bytes();
    for (size_t i = 0; i < exprs.size(); ++i) {
        int result_col_id = -1;
        // execute build column
        {
            SCOPED_TIMER(&expr_call_timer);
            RETURN_IF_ERROR(exprs[i]->execute(&block, &result_col_id));
        }

        // _extract_join_column() handles physical ColumnNullable only, so build-key const
        // columns, including Const(Nullable), must be materialized before they are merged.
        // TODO: if const-key optimization is added, update _extract_join_column() together.
        block.get_by_position(result_col_id).column =
                block.get_by_position(result_col_id).column->convert_to_full_column_if_const();
        res_col_ids[i] = result_col_id;
    }

    auto& p = _parent->cast<HashJoinBuildSinkOperatorX>();
    if (is_asof_join(p._join_op)) {
        SCOPED_TIMER(_asof_index_total_timer);
        SCOPED_TIMER(_asof_index_expr_timer);
        DORIS_CHECK(p._asof_build_side_expr);
        ColumnWithTypeAndName asof_key {nullptr, p._asof_build_side_expr->execute_type(&block),
                                        p._asof_build_side_expr->expr_name()};
        // The mock row only reserves hash-table index 0. Evaluating years_sub(dt, 400)
        // on its default 1970 value would make a strict TIMESTAMP_NS cast overflow,
        // even when every real input (e.g. dt = 2200, key = 1800) is in range.
        if (is_mock) {
            _asof_build_col_id = block.columns();
            auto column = asof_key.type->create_column();
            column->insert_default();
            asof_key.column = std::move(column);
        } else {
            DCHECK_EQ(_asof_build_col_id, block.columns());
            RETURN_IF_ERROR(p._asof_build_side_expr->execute(&block, asof_key.column));
        }
        // Match MutableBlock's row-aligned storage, including constant/nullable keys.
        asof_key.column = asof_key.column->convert_to_full_column_if_const();
        block.insert(std::move(asof_key));
    }

    _evaluate_mem_usage = block.allocated_bytes() - origin_size;
    return Status::OK();
}

std::vector<uint16_t> HashJoinBuildSinkLocalState::_convert_block_to_null(Block& block) {
    std::vector<uint16_t> results;
    for (int i = 0; i < block.columns(); ++i) {
        if (auto& column_type = block.safe_get_by_position(i); !column_type.type->is_nullable()) {
            DCHECK(!column_type.column->is_nullable());
            column_type.column = make_nullable(column_type.column);
            column_type.type = make_nullable(column_type.type);
            results.emplace_back(i);
        }
    }
    return results;
}

Status HashJoinBuildSinkLocalState::_extract_join_column(Block& block,
                                                         ColumnUInt8::MutablePtr& null_map,
                                                         ColumnRawPtrs& raw_ptrs,
                                                         const std::vector<int>& res_col_ids) {
    DCHECK(_should_build_hash_table);
    auto& shared_state = *_shared_state;
    for (size_t i = 0; i < shared_state.build_exprs_size; ++i) {
        const auto& column_ptr = block.get_by_position(res_col_ids[i]).column;
        const auto* column = column_ptr.get();
        const bool serialize_null_into_key =
                _parent->cast<HashJoinBuildSinkOperatorX>()._serialize_null_into_key[i];
        // _do_evaluate() must have materialized Const(Nullable) build keys. If this check fails,
        // is_nullable() no longer implies a physical ColumnNullable for the logic below.
        const auto* const_column = check_and_get_column<ColumnConst>(*column);
        DORIS_CHECK(const_column == nullptr ||
                    !is_column_nullable(const_column->get_data_column()));
        if (!column->is_nullable() && serialize_null_into_key) {
            _key_columns_holder.emplace_back(
                    make_nullable(block.get_by_position(res_col_ids[i]).column));
            raw_ptrs[i] = _key_columns_holder.back().get();
        } else if (const auto* nullable = check_and_get_column<ColumnNullable>(*column);
                   !serialize_null_into_key && nullable) {
            // update nulllmap and split nested out of ColumnNullable when serialize_null_into_key is false and column is nullable
            const auto& col_nested = nullable->get_nested_column();
            const auto& col_nullmap = nullable->get_null_map_data();
            DCHECK(null_map);
            VectorizedUtils::update_null_map(null_map->get_data(), col_nullmap);
            raw_ptrs[i] = &col_nested;
        } else {
            raw_ptrs[i] = column;
        }
    }
    return Status::OK();
}

Status HashJoinBuildSinkLocalState::process_build_block(RuntimeState* state, Block& block) {
    DCHECK(_should_build_hash_table);
    auto& p = _parent->cast<HashJoinBuildSinkOperatorX>();
    SCOPED_TIMER(_build_table_timer);
    auto rows = (uint32_t)block.rows();
    // Dispose the overflow of ColumnString.
    for (auto& data : block) {
        data.column = IColumn::mutate(std::move(data.column))->convert_column_if_overflow();
    }

    ColumnRawPtrs raw_ptrs(_build_expr_ctxs.size());
    ColumnUInt8::MutablePtr null_map_val;
    if (p._join_op == TJoinOp::LEFT_OUTER_JOIN || p._join_op == TJoinOp::FULL_OUTER_JOIN ||
        p._join_op == TJoinOp::ASOF_LEFT_OUTER_JOIN) {
        _convert_block_to_null(block);
        // first row is mocked
        for (int i = 0; i < block.columns(); i++) {
            auto [column, is_const] = unpack_if_const(block.safe_get_by_position(i).column);
            assert_cast<ColumnNullable*>(column->assert_mutable().get())
                    ->get_null_map_column()
                    .get_data()
                    .data()[0] = 1;
        }
    }

    _set_build_side_has_external_nullmap(block, _build_col_ids);
    if (_build_side_has_external_nullmap) {
        null_map_val = ColumnUInt8::create();
        null_map_val->get_data().assign((size_t)rows, (uint8_t)0);
    }

    // Get the key column that needs to be built
    RETURN_IF_ERROR(_extract_join_column(block, null_map_val, raw_ptrs, _build_col_ids));

    // The first row is a placeholder. Check the remaining rows once, before choosing the
    // hash table, so a nullable key with no actual NULLs still uses the unmasked range scan.
    const auto* null_map = null_map_val ? &null_map_val->get_data() : nullptr;
    const bool has_null_key =
            null_map && rows > 1 && simd::contain_one(null_map->data() + 1, rows - 1);
    _shared_state->_has_null_in_build_side = has_null_key;
    const bool short_circuit = p._short_circuit_for_null_in_build_side && has_null_key;
    RETURN_IF_ERROR(
            _hash_table_init(raw_ptrs, has_null_key ? null_map->data() : nullptr, short_circuit));

    return std::visit(
            Overload {[&](std::monostate& arg, auto join_op) -> Status {
                          throw Exception(Status::FatalError("FATAL: uninited hash table"));
                      },
                      [&](auto&& arg, auto&& join_op) -> Status {
                          // A short-circuited NOT IN still owns the table sentinels.
                          Status st = Status::OK();
                          if (!short_circuit) {
                              using HashTableCtxType = std::decay_t<decltype(arg)>;
                              using JoinOpType = std::decay_t<decltype(join_op)>;
                              ProcessHashTableBuild<HashTableCtxType> hash_table_build_process(
                                      rows, raw_ptrs, this, state->batch_size(), state);
                              st = hash_table_build_process.template run<JoinOpType::value>(
                                      arg, null_map, has_null_key, p._have_other_join_conjunct);
                          }
                          COUNTER_SET(_memory_used_counter,
                                      _build_blocks_memory_usage->value() +
                                              (int64_t)(arg.hash_table->get_byte_size() +
                                                        arg.serialized_keys_size(true)));
                          return st;
                      }},
            _shared_state->hash_table_variant_vector.front()->method_variant,
            _shared_state->join_op_variants);
}

void HashJoinBuildSinkLocalState::_set_build_side_has_external_nullmap(
        Block& block, const std::vector<int>& res_col_ids) {
    DCHECK(_should_build_hash_table);
    auto& p = _parent->cast<HashJoinBuildSinkOperatorX>();
    if (p._short_circuit_for_null_in_build_side) {
        _build_side_has_external_nullmap = true;
        return;
    }
    for (size_t i = 0; i < _build_expr_ctxs.size(); ++i) {
        const auto* column = block.get_by_position(res_col_ids[i]).column.get();
        if (column->is_nullable() && !p._serialize_null_into_key[i]) {
            _build_side_has_external_nullmap = true;
            return;
        }
    }
}

Status HashJoinBuildSinkLocalState::_hash_table_init(const ColumnRawPtrs& raw_ptrs,
                                                     const uint8_t* null_map, bool short_circuit) {
    auto& p = _parent->cast<HashJoinBuildSinkOperatorX>();
    const auto data_types = build_key_types(_build_expr_ctxs, p._serialize_null_into_key);
    if (_build_expr_ctxs.size() == 1) {
        p._should_keep_hash_key_column = true;
    }

    std::vector<std::shared_ptr<JoinDataVariants>> variant_ptrs;
    if (p._is_broadcast_join && p._use_shared_hash_table) {
        variant_ptrs = _shared_state->hash_table_variant_vector;
    } else {
        variant_ptrs.emplace_back(
                _shared_state->hash_table_variant_vector[p._use_shared_hash_table ? _task_idx : 0]);
    }

    // A build NULL decides non-mark NOT IN. Broadcast peers still need matching
    // variants, but there is no need to scan keys for a packed width or direct range.
    const bool select_by_value = !short_circuit && data_types.size() == 1;
    if (select_by_value && is_string_type(data_types[0]->get_primitive_type())) {
        const size_t max_length =
                with_join_string_column(*raw_ptrs[0], [null_map](const auto& column) {
                    return packed_string_join::max_build_key_length(column.get_chars().data(),
                                                                    column.get_offsets().data() - 1,
                                                                    column.size(), null_map);
                });
        if (max_length != 0) {
            for (auto& variant_ptr : variant_ptrs) {
                auto& variant = variant_ptr->method_variant;
                if (max_length <= sizeof(UInt32)) {
                    variant.emplace<PackedStringJoinContext<UInt32>>(max_length);
                } else if (max_length <= sizeof(UInt64)) {
                    variant.emplace<PackedStringJoinContext<UInt64>>(max_length);
                } else {
                    variant.emplace<PackedStringJoinContext<UInt128>>(max_length);
                }
            }
            return Status::OK();
        }
    }

    for (auto& variant_ptr : variant_ptrs) {
        RETURN_IF_ERROR(init_hash_method<JoinDataVariants>(variant_ptr.get(), data_types, true));
    }
    if (select_by_value) {
        auto* cached_bounds = is_asof_join(p._join_op) ? &_build_key_bounds : nullptr;
        std::visit(
                [&](auto&& arg) {
                    try_convert_to_direct_mapping(&arg, raw_ptrs, null_map, variant_ptrs,
                                                  cached_bounds);
                },
                variant_ptrs[0]->method_variant);
    }
    return Status::OK();
}

HashJoinBuildSinkOperatorX::HashJoinBuildSinkOperatorX(ObjectPool* pool, int operator_id,
                                                       int dest_id, const TPlanNode& tnode,
                                                       const DescriptorTbl& descs)
        : JoinBuildSinkOperatorX(pool, operator_id, dest_id, tnode, descs),
          _join_distribution(tnode.hash_join_node.__isset.dist_type ? tnode.hash_join_node.dist_type
                                                                    : TJoinDistributionType::NONE),
          _is_broadcast_join(tnode.hash_join_node.__isset.is_broadcast_join &&
                             tnode.hash_join_node.is_broadcast_join),
          _partition_exprs(tnode.__isset.distribute_expr_lists && !_is_broadcast_join
                                   ? tnode.distribute_expr_lists[1]
                                   : std::vector<TExpr> {}) {}

Status HashJoinBuildSinkOperatorX::init(const TPlanNode& tnode, RuntimeState* state) {
    RETURN_IF_ERROR(JoinBuildSinkOperatorX::init(tnode, state));
    DCHECK(tnode.__isset.hash_join_node);
    if (_is_mark_join && _join_op == TJoinOp::RIGHT_ANTI_JOIN) {
        return Status::InternalError(
                "Hash join does not support right anti mark join, query={}, node={}, join_op={}",
                print_id(state->query_id()), node_id(), to_string(_join_op));
    }

    if (tnode.hash_join_node.__isset.hash_output_slot_ids) {
        _hash_output_slot_ids = tnode.hash_join_node.hash_output_slot_ids;
    }

    const std::vector<TEqJoinCondition>& eq_join_conjuncts = tnode.hash_join_node.eq_join_conjuncts;
    for (const auto& eq_join_conjunct : eq_join_conjuncts) {
        VExprContextSPtr build_ctx;
        RETURN_IF_ERROR(VExpr::create_expr_tree(eq_join_conjunct.right, build_ctx));
        {
            // for type check
            VExprContextSPtr probe_ctx;
            RETURN_IF_ERROR(VExpr::create_expr_tree(eq_join_conjunct.left, probe_ctx));
            auto build_side_expr_type = build_ctx->root()->data_type();
            auto probe_side_expr_type = probe_ctx->root()->data_type();
            if (!make_nullable(build_side_expr_type)
                         ->equals(*make_nullable(probe_side_expr_type))) {
                return Status::InternalError(
                        "build side type {}, not match probe side type {} , node info "
                        "{}",
                        build_side_expr_type->get_name(), probe_side_expr_type->get_name(),
                        this->debug_string(0));
            }
        }
        _build_expr_ctxs.push_back(build_ctx);

        const auto vexpr = _build_expr_ctxs.back()->root();

        /// null safe equal means null = null is true, the operator in SQL should be: <=>.
        const bool is_null_safe_equal =
                eq_join_conjunct.__isset.opcode &&
                (eq_join_conjunct.opcode == TExprOpcode::EQ_FOR_NULL) &&
                // For a null safe equal join, FE may generate a plan that
                // both sides of the conjuct are not nullable, we just treat it
                // as a normal equal join conjunct.
                (eq_join_conjunct.right.nodes[0].is_nullable ||
                 eq_join_conjunct.left.nodes[0].is_nullable);

        _is_null_safe_eq_join.push_back(is_null_safe_equal);

        if (eq_join_conjuncts.size() == 1) {
            // single column key serialize method must use nullmap for represent null to instead serialize null into key
            _serialize_null_into_key.emplace_back(false);
        } else if (is_null_safe_equal) {
            // use serialize null into key to represent multi column null value
            _serialize_null_into_key.emplace_back(true);
        } else {
            // on normal conditions, because null!=null, it can be expressed directly with nullmap.
            _serialize_null_into_key.emplace_back(false);
        }
    }

    // For ASOF JOIN, extract the build-side expression from match_condition field.
    // match_condition is bound on input tuples (left child output + right child output),
    // so child(1) references build child's slots directly.
    if (is_asof_join(_join_op)) {
        DORIS_CHECK(tnode.hash_join_node.__isset.match_condition);
        DORIS_CHECK(!_asof_build_side_expr);
        VExprContextSPtr full_conjunct;
        RETURN_IF_ERROR(
                VExpr::create_expr_tree(tnode.hash_join_node.match_condition, full_conjunct));
        DORIS_CHECK(full_conjunct);
        DORIS_CHECK(full_conjunct->root());
        DORIS_CHECK(full_conjunct->root()->get_num_children() == 2);
        _asof_opcode = full_conjunct->root()->op();
        auto right_child_expr = full_conjunct->root()->get_child(1);
        _asof_build_side_expr = std::make_shared<VExprContext>(right_child_expr);
    }

    return Status::OK();
}

Status HashJoinBuildSinkOperatorX::prepare(RuntimeState* state) {
    RETURN_IF_ERROR(JoinBuildSinkOperatorX<HashJoinBuildSinkLocalState>::prepare(state));
    if (_is_broadcast_join && (_match_all_build || _is_right_semi_anti)) {
        return Status::NotSupported(
                "Broadcast hash join does not support {} because build-side rows must be "
                "finalized exactly once",
                to_string(_join_op));
    }
    _use_shared_hash_table =
            _is_broadcast_join && state->enable_share_hash_table_for_broadcast_join();
    auto init_keep_column_flags = [&](auto& tuple_descs, auto& output_slot_flags) {
        for (const auto& tuple_desc : tuple_descs) {
            for (const auto& slot_desc : tuple_desc->slots()) {
                output_slot_flags.emplace_back(
                        std::find(_hash_output_slot_ids.begin(), _hash_output_slot_ids.end(),
                                  slot_desc->id()) != _hash_output_slot_ids.end());
            }
        }
    };
    init_keep_column_flags(_child->operator_row_desc_after_projection().tuple_descriptors(),
                           _should_keep_column_flags);
    RETURN_IF_ERROR(
            VExpr::prepare(_build_expr_ctxs, state, _child->operator_row_desc_after_projection()));
    // Prepare ASOF build-side expression against build child's row_desc directly.
    // match_condition is bound on input tuples, so child(1) references build child's slots.
    if (is_asof_join(_join_op)) {
        DORIS_CHECK(_asof_build_side_expr);
        RETURN_IF_ERROR(_asof_build_side_expr->prepare(
                state, _child->operator_row_desc_after_projection()));
        RETURN_IF_ERROR(_asof_build_side_expr->open(state));
    }
    return VExpr::open(_build_expr_ctxs, state);
}

Status HashJoinBuildSinkOperatorX::sink_impl(RuntimeState* state, Block* in_block, bool eos) {
    auto& local_state = get_local_state(state);
    SCOPED_TIMER(local_state.exec_time_counter());
    COUNTER_UPDATE(local_state.rows_input_counter(), (int64_t)in_block->rows());

    if (local_state._should_build_hash_table) {
        // If eos or have already met a null value using short-circuit strategy, we do not need to pull
        // data from probe side.

        if (local_state._build_side_mutable_block.empty()) {
            auto tmp_build_block = VectorizedUtils::create_empty_columnswithtypename(
                    _child->operator_row_desc_after_projection());
            tmp_build_block = *(tmp_build_block.create_same_struct_block(1, false));
            local_state._build_col_ids.resize(_build_expr_ctxs.size());
            RETURN_IF_ERROR(local_state._do_evaluate(tmp_build_block, local_state._build_expr_ctxs,
                                                     *local_state._build_expr_call_timer,
                                                     local_state._build_col_ids, true));
            local_state._build_side_mutable_block =
                    MutableBlock::build_mutable_block(std::move(tmp_build_block));
        }

        if (!in_block->empty()) {
            std::vector<int> res_col_ids(_build_expr_ctxs.size());
            RETURN_IF_ERROR(local_state._do_evaluate(*in_block, local_state._build_expr_ctxs,
                                                     *local_state._build_expr_call_timer,
                                                     res_col_ids));
            local_state._build_side_rows += in_block->rows();
            if (local_state._build_side_rows > std::numeric_limits<uint32_t>::max()) {
                return Status::NotSupported(
                        "Hash join do not support build table rows over: {}, you should enable "
                        "join spill to avoid this issue",
                        std::to_string(std::numeric_limits<uint32_t>::max()));
            }

            SCOPED_TIMER(local_state._build_side_merge_block_timer);
            RETURN_IF_ERROR(local_state._build_side_mutable_block.merge_ignore_overflow(
                    std::move(*in_block)));
            int64_t blocks_mem_usage = local_state._build_side_mutable_block.allocated_bytes();
            COUNTER_SET(local_state._memory_used_counter, blocks_mem_usage);
            COUNTER_SET(local_state._build_blocks_memory_usage, blocks_mem_usage);
        }
    }

    if (local_state._should_build_hash_table && eos) {
        DCHECK(!local_state._build_side_mutable_block.empty());
        local_state._shared_state->build_block =
                std::make_shared<Block>(local_state._build_side_mutable_block.to_block());

        RETURN_IF_ERROR(local_state._runtime_filter_producer_helper->send_filter_size(
                state, local_state._shared_state->build_block->rows(),
                local_state._finish_dependency));

        RETURN_IF_ERROR(
                local_state.process_build_block(state, (*local_state._shared_state->build_block)));
        // For ASOF JOIN, build pre-sorted index for O(log K) lookup
        RETURN_IF_ERROR(local_state.build_asof_index(*local_state._shared_state->build_block));
        local_state.init_short_circuit_for_probe();
        // An empty build can end the local probe as soon as its read dependency becomes ready.
        // Keep RF size synchronization and publication alive for remote scans after build EOS.
        if (!_runtime_filter_descs.empty()) {
            local_state._finish_dependency->require_finish_after_downstream_closes();
        }
    } else if (!local_state._should_build_hash_table) {
        // The non-builder instance waits for the builder (task 0) to finish building the hash table.
        // If _signaled is false, either the builder hasn't finished yet, or the builder was
        // terminated (woken up early) without building the hash table — in both cases, return EOF.
        //
        // The close() Defer in the builder conditionally sets _signaled=true ONLY when the builder
        // was NOT terminated (i.e., the hash table was actually built). When the builder is
        // terminated, _signaled stays false, so non-builders always hit this guard and return EOF
        // safely — never reaching the std::visit on an uninitialized (monostate) hash table.
        //
        // At this point, termination is reflected solely through the value of _signaled: a
        // terminated builder never sets _signaled to true. Checking !_signaled is therefore
        // sufficient and serves as the real guard against racing with an uninitialized hash table.
        if (!_signaled) {
            return Status::Error<ErrorCode::END_OF_FILE>("source has closed");
        }

        DCHECK_LE(local_state._task_idx,
                  local_state._shared_state->hash_table_variant_vector.size());
        std::visit(
                [](auto&& dst, auto&& src) {
                    if constexpr (!std::is_same_v<std::monostate, std::decay_t<decltype(dst)>> &&
                                  std::is_same_v<std::decay_t<decltype(src)>,
                                                 std::decay_t<decltype(dst)>>) {
                        dst.hash_table = src.hash_table;
                    } else {
                        throw Exception(Status::InternalError(
                                "Hash table type mismatch when share hash table"));
                    }
                },
                local_state._shared_state->hash_table_variant_vector[local_state._task_idx]
                        ->method_variant,
                local_state._shared_state->hash_table_variant_vector.front()->method_variant);
    }

    if (eos) {
        // If a shared hash table is used, states are shared by all tasks.
        // Sink and source has n-n relationship If a shared hash table is used otherwise 1-1 relationship.
        // So we should notify the `_task_idx` source task if a shared hash table is used.
        local_state._shared_state->set_ready_to_read(_use_shared_hash_table ? local_state._task_idx
                                                                            : 0);
    }

    return Status::OK();
}

size_t HashJoinBuildSinkOperatorX::get_reserve_mem_size(RuntimeState* state, bool eos) {
    auto& local_state = get_local_state(state);
    return local_state.get_reserve_mem_size(state, eos);
}

size_t HashJoinBuildSinkOperatorX::get_reserve_mem_size(RuntimeState* state, bool eos,
                                                        const Block* block) {
    auto& local_state = get_local_state(state);
    return local_state.get_reserve_mem_size(state, eos, block);
}

size_t HashJoinBuildSinkOperatorX::get_memory_usage(RuntimeState* state) const {
    auto& local_state = get_local_state(state);
    return local_state._memory_used_counter->value();
}

std::string HashJoinBuildSinkOperatorX::get_memory_usage_debug_str(RuntimeState* state) const {
    auto& local_state = get_local_state(state);
    return fmt::format("build block: {}, hash table: {}, build key arena: {}",
                       PrettyPrinter::print_bytes(local_state._build_blocks_memory_usage->value()),
                       PrettyPrinter::print_bytes(local_state._hash_table_memory_usage->value()),
                       PrettyPrinter::print_bytes(local_state._build_arena_memory_usage->value()));
}

} // namespace doris
