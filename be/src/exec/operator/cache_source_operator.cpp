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

#include "exec/operator/cache_source_operator.h"

#include <functional>
#include <utility>

#include "common/exception.h"
#include "common/logging.h"
#include "common/status.h"
#include "core/block/block.h"
#include "exec/operator/operator.h"
#include "exec/pipeline/dependency.h"
#include "runtime/thread_context.h"
#include "util/defer_op.h"

namespace doris {
class RuntimeState;

Status CacheSourceLocalState::init(RuntimeState* state, LocalStateInfo& info) {
    RETURN_IF_ERROR(Base::init(state, info));
    SCOPED_TIMER(exec_time_counter());
    SCOPED_TIMER(_init_timer);
    _shared_state->data_queue.set_source_dependency(_shared_state->source_deps.front());
    const auto& scan_ranges = info.scan_ranges;

    auto& parent = _parent->cast<CacheSourceOperatorX>();
    const auto& cache_param = parent._cache_param;
    // 1. init the slot orders
    const auto& tuple_descs = parent.operator_row_desc_after_projection().tuple_descriptors();
    for (auto tuple_desc : tuple_descs) {
        for (auto slot_desc : tuple_desc->slots()) {
            if (cache_param.output_slot_mapping.find(slot_desc->id()) !=
                cache_param.output_slot_mapping.end()) {
                _slot_orders.emplace_back(cache_param.output_slot_mapping.at(slot_desc->id()));
            } else {
                return Status::InternalError(
                        fmt::format("Cache can find the mapping slot id {}, node id {}",
                                    slot_desc->id(), cache_param.node_id));
            }
        }
    }

    std::vector<int64_t> cache_tablet_ids;
    cache_tablet_ids.reserve(scan_ranges.size());
    for (const auto& scan_range : scan_ranges) {
        cache_tablet_ids.push_back(scan_range.scan_range.palo_scan_range.tablet_id);
    }
    std::sort(cache_tablet_ids.begin(), cache_tablet_ids.end());
    std::string tablet_ids_str;
    for (size_t i = 0; i < cache_tablet_ids.size(); ++i) {
        tablet_ids_str += std::to_string(cache_tablet_ids[i]);
        if (i < cache_tablet_ids.size() - 1) {
            tablet_ids_str += ",";
        }
    }
    custom_profile()->add_info_string("CacheTabletId", tablet_ids_str);

    // 2. consume the per-instance cache decision. It is made exactly once for
    // this instance and shared with the olap scan operator, so both operators
    // always act consistently (e.g. the scan skips scanning if and only if this
    // operator emits the cached blocks) -- whatever their init order is, and
    // even if the entry gets evicted in between (the decision pins it).
    if (parent._query_cache_runtime == nullptr) {
        // The fragment context always creates the runtime together with this
        // operator. Degrading to a pass-through here would silently drop data
        // if the paired scan operator still made a HIT decision (it skips
        // scanning while nothing emits the entry), so a broken setup must
        // fail loudly, mirroring the scan side.
        return Status::InternalError(
                "query cache runtime is absent at the cache source, node_id={}",
                cache_param.node_id);
    }
    _global_cache = parent._query_cache_runtime->cache();
    _cache_decision = parent._query_cache_runtime->get_or_make_decision(scan_ranges);
    _cache_key = _cache_decision->cache_key;
    _version = _cache_decision->current_version;

    using Mode = QueryCacheInstanceDecision::Mode;
    const bool hit_cache = _cache_decision->mode == Mode::HIT;
    _is_incremental = _cache_decision->mode == Mode::INCREMENTAL;
    // HIT emits the entry unchanged, so there is nothing to write back; both
    // MISS and INCREMENTAL rebuild the entry (from scratch / by merge), unless
    // the decision already knows the merged entry could never fit the entry
    // limits (write_back_feasible == false).
    _need_insert_cache =
            _cache_decision->key_valid && !hit_cache && _cache_decision->write_back_feasible;
    _insert_delta_count = _is_incremental ? _cache_decision->cached_delta_count + 1 : 0;

    if (hit_cache || _is_incremental) {
        _hit_cache_results = _cache_decision->handle.get_cache_result();
        auto hit_cache_slot_orders = _cache_decision->handle.get_cache_slot_orders();

        if (_slot_orders != *hit_cache_slot_orders) {
            for (auto slot_id : _slot_orders) {
                auto find_res = std::find(hit_cache_slot_orders->begin(),
                                          hit_cache_slot_orders->end(), slot_id);
                if (find_res != hit_cache_slot_orders->end()) {
                    _hit_cache_column_orders.emplace_back(find_res -
                                                          hit_cache_slot_orders->begin());
                } else {
                    return Status::InternalError(fmt::format(
                            "Cache can find the mapping slot id {}, node id {}, "
                            "hit_cache_column_orders [{}]",
                            slot_id, cache_param.node_id, fmt::join(*hit_cache_slot_orders, ",")));
                }
            }
        }
    }

    custom_profile()->add_info_string("HitCache", std::to_string(hit_cache));
    custom_profile()->add_info_string("HitCacheStale", std::to_string(_is_incremental));
    if (_is_incremental) {
        custom_profile()->add_info_string(
                "IncrementalDeltaVersions",
                fmt::format("({}, {}]", _cache_decision->cached_version, _version));
    }
    if (!_cache_decision->incremental_fallback_reason.empty()) {
        custom_profile()->add_info_string("IncrementalFallbackReason",
                                          _cache_decision->incremental_fallback_reason);
    }

    return Status::OK();
}

Status CacheSourceLocalState::open(RuntimeState* state) {
    SCOPED_TIMER(exec_time_counter());
    SCOPED_TIMER(_open_timer);
    RETURN_IF_ERROR(Base::open(state));

    return Status::OK();
}

bool CacheSourceLocalState::_account_write_back(int64_t rows, int64_t bytes) {
    _current_query_cache_rows += rows;
    _current_query_cache_bytes += bytes;
    const auto& cache_param = _parent->cast<CacheSourceOperatorX>()._cache_param;
    if (cache_param.entry_max_bytes < _current_query_cache_bytes ||
        cache_param.entry_max_rows < _current_query_cache_rows) {
        // over the max bytes/rows: pass the data through, no need to do cache
        _local_cache_blocks.clear();
        _need_insert_cache = false;
        return false;
    }
    return true;
}

void CacheSourceLocalState::_append_block_for_write_back(const Block& block) {
    if (!_account_write_back(block.rows(), block.allocated_bytes())) {
        return;
    }
    // The decision pins these COW columns until the new entry owns its snapshots.
    auto& kept = _local_cache_blocks.emplace_back(Block::create_unique());
    for (const auto& column : block.get_columns_with_type_and_name()) {
        kept->insert(column);
    }
}

Status CacheSourceLocalState::_commit_entry_if_finished(bool eos) {
    if (!eos) {
        return Status::OK();
    }
    custom_profile()->add_info_string("InsertCache", std::to_string(_need_insert_cache));
    if (!_need_insert_cache) {
        return Status::OK();
    }

    // Optional write-back must not spend the query's GC wait allowance.
    auto& memory = *thread_context()->thread_mem_tracker_mgr;
    const bool wait_gc = memory.wait_gc();
    memory.disable_wait_gc();
    Defer restore_wait_gc {[&] {
        if (wait_gc) {
            memory.enable_wait_gc();
        }
    }};
    const auto& cache_param = _parent->cast<CacheSourceOperatorX>()._cache_param;
    auto st = _global_cache->insert(_cache_key, _version, _local_cache_blocks, _slot_orders,
                                    _current_query_cache_bytes, _insert_delta_count,
                                    cache_param.entry_max_bytes);
    _local_cache_blocks.clear();
    // A repeated poll after EOS must not overwrite the result with an empty entry.
    _need_insert_cache = false;
    if (st.is<ErrorCode::MEM_LIMIT_EXCEEDED>() || st.is<ErrorCode::MEM_ALLOC_FAILED>()) {
        LOG(WARNING) << "Skip query cache write-back due to memory limit: " << st.msg();
        return Status::OK();
    }
    return st;
}

std::string CacheSourceLocalState::debug_string(int indentation_level) const {
    fmt::memory_buffer debug_string_buffer;
    fmt::format_to(debug_string_buffer, "{}", Base::debug_string(indentation_level));
    if (_shared_state) {
        fmt::format_to(debug_string_buffer, ", data_queue: {}",
                       _shared_state->data_queue.debug_string());
    }
    return fmt::to_string(debug_string_buffer);
}

// The input stays available for incremental write-back. Only a cache hit needs
// reader-local views of pending digests in the output.
static Status copy_cache_output(const Block& input, Block* output,
                                QuantileState::CacheViews* views = nullptr) {
    if (output->columns() == 0) {
        *output = input.clone_empty();
    }
    ScopedMutableBlock scoped(output);
    RETURN_IF_ERROR(scoped.mutable_block().merge(input));
    if (views) {
        RETURN_IF_CATCH_EXCEPTION(views->prepare(scoped.mutable_block()));
    }
    return Status::OK();
}

Status CacheSourceOperatorX::get_block_impl(RuntimeState* state, Block* block, bool* eos) {
    auto& local_state = get_local_state(state);
    SCOPED_TIMER(local_state.exec_time_counter());

    block->clear_column_data(_row_descriptor.num_slots());
    const bool has_cached_block =
            local_state._hit_cache_results != nullptr &&
            local_state._hit_cache_pos < local_state._hit_cache_results->size();

    if (has_cached_block) {
        // On an incremental hit, emit the cached partial states before the delta.
        const auto& hit = local_state._hit_cache_results->at(local_state._hit_cache_pos++);
        // Merge is positional. Reorder the source first because a reused output
        // block can already have the query's column order on the next pull.
        Block reordered;
        const Block* input = hit.get();
        if (!local_state._hit_cache_column_orders.empty()) {
            for (auto loc : local_state._hit_cache_column_orders) {
                reordered.insert(hit->get_by_position(loc));
            }
            input = &reordered;
        }
        auto* views = local_state._cache_decision->handle.has_digests()
                              ? &local_state._quantile_views
                              : nullptr;
        RETURN_IF_ERROR(copy_cache_output(*input, block, views));
        if (local_state._is_incremental && local_state._need_insert_cache) {
            local_state._append_block_for_write_back(*input);
        }
    } else if (local_state._hit_cache_results != nullptr && !local_state._is_incremental) {
        *eos = true;
    } else {
        auto queue_block = DORIS_TRY(local_state._shared_state->data_queue.get_block_from_queue());
        *eos = queue_block.eos;
        if (!queue_block.block) {
            return local_state._commit_entry_if_finished(*eos);
        }

        auto& input = queue_block.block;
        if (local_state._need_insert_cache) {
            RETURN_IF_ERROR(copy_cache_output(*input, block));
            if (local_state._account_write_back(input->rows(), input->allocated_bytes())) {
                local_state._local_cache_blocks.emplace_back(std::move(input));
            }
        } else {
            *block = std::move(*input);
        }
        // The last delta can arrive with EOS. Publish only after a successful merge.
        RETURN_IF_ERROR(local_state._commit_entry_if_finished(*eos));
    }

    local_state.reached_limit(block, eos);
    return Status::OK();
}

} // namespace doris
