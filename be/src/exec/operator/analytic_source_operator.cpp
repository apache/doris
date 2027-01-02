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

#include "exec/operator/analytic_source_operator.h"

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <ranges>
#include <string>
#include <utility>

#include "common/config.h"
#include "core/column/column_const.h"
#include "core/column/column_nullable.h"
#include "core/column/column_vector.h"
#include "core/pod_array.h"
#include "exec/operator/operator.h"
#include "exec/spill/spill_file.h"
#include "exec/spill/spill_file_reader.h"
#include "exprs/vectorized_agg_fn.h"

namespace doris {

AnalyticLocalState::AnalyticLocalState(RuntimeState* state, OperatorXBase* parent)
        : Base(state, parent) {}

Status AnalyticLocalState::init(RuntimeState* state, LocalStateInfo& info) {
    RETURN_IF_ERROR(Base::init(state, info));
    SCOPED_TIMER(exec_time_counter());
    SCOPED_TIMER(_init_timer);
    _get_next_timer = ADD_TIMER(custom_profile(), "GetNextTime");
    _filtered_rows_counter = ADD_COUNTER(custom_profile(), "FilteredRows", TUnit::UNIT);
    _partition_replay_timer = ADD_TIMER(custom_profile(), "PartitionReplayTime");
    return Status::OK();
}

Status AnalyticLocalState::close(RuntimeState* state) {
    if (_closed) {
        return Status::OK();
    }
    _finish_spill_batch();
    return Base::close(state);
}

void AnalyticLocalState::_finish_spill_batch() {
    if (_batch_reader) {
        auto st = _batch_reader->close();
        LOG_IF(WARNING, !st.ok()) << "close analytic spill batch reader failed: " << st;
        _batch_reader.reset();
    }
    if (_peer_group_reader) {
        auto st = _peer_group_reader->close();
        LOG_IF(WARNING, !st.ok()) << "close analytic spill peer group reader failed: " << st;
        _peer_group_reader.reset();
    }
    COUNTER_UPDATE(_memory_used_counter, -_in_memory_batch_bytes);
    _in_memory_batch_bytes = 0;
    _current_batch.reset();
    _replay_block.clear();
    _replay_block_position = 0;
    _peer_group_block.clear();
}

Status AnalyticLocalState::_open_spill_batch(RuntimeState* state,
                                             std::shared_ptr<AnalyticSpillBatch> batch) {
    DCHECK(batch != nullptr);
    DCHECK_GT(batch->rows, 0);
    DORIS_CHECK(!batch->partition_ends.empty());
    DORIS_CHECK_EQ(batch->partition_ends.back(), batch->rows);
    DORIS_CHECK_EQ(batch->strategies.size(), batch->result_types.size());
    DORIS_CHECK_EQ(batch->strategies.size(), batch->peer_functions.size());
    DORIS_CHECK_EQ(batch->strategies.size(), batch->partition_results.size());
    DORIS_CHECK_EQ(batch->strategies.size(), batch->ntile_bucket_counts.size());
    DORIS_CHECK_EQ(batch->strategies.size(), batch->change_to_nullable_flags.size());
    _current_batch = std::move(batch);
    _in_memory_block_index = 0;
    _batch_output_position = 0;
    _partition_index = 0;
    _partition_start = 0;
    _partition_end = _current_batch->partition_ends[0];
    _peer_group_start = 0;
    _peer_group_end = 0;
    _peer_group_block_position = 0;
    _in_memory_peer_group_index = 0;
    _peer_group_file_eos = false;
    for (const auto& block : _current_batch->blocks) {
        _in_memory_batch_bytes += block.allocated_bytes();
    }
    COUNTER_UPDATE(_memory_used_counter, _in_memory_batch_bytes);

    if (_current_batch->data_file) {
        _batch_reader = _current_batch->data_file->create_reader(state, operator_profile());
        RETURN_IF_ERROR(_batch_reader->open());
    }
    if (_current_batch->peer_group_file) {
        _peer_group_reader =
                _current_batch->peer_group_file->create_reader(state, operator_profile());
        RETURN_IF_ERROR(_peer_group_reader->open());
    }

    _has_peer_group_function =
            std::ranges::any_of(_current_batch->strategies, [](WindowSpillStrategy strategy) {
                return strategy == WindowSpillStrategy::PEER_GROUP;
            });
    if (_has_peer_group_function) {
        RETURN_IF_ERROR(_next_peer_group_end(state));
    }
    return Status::OK();
}

Status AnalyticLocalState::_read_batch_block(RuntimeState* state, Block* block, bool* batch_eos) {
    RETURN_IF_CANCELLED(state);
    if (_batch_reader) {
        return _batch_reader->read(block, batch_eos);
    }
    if (_in_memory_block_index >= _current_batch->blocks.size()) {
        *batch_eos = true;
        block->clear();
        return Status::OK();
    }
    auto& next_block = _current_batch->blocks[_in_memory_block_index++];
    const auto block_bytes = static_cast<int64_t>(next_block.allocated_bytes());
    COUNTER_UPDATE(_memory_used_counter, -block_bytes);
    _in_memory_batch_bytes -= block_bytes;
    block->swap(std::move(next_block));
    *batch_eos = false;
    return Status::OK();
}

Status AnalyticLocalState::_next_replay_rows(RuntimeState* state, Block* block, bool* batch_eos) {
    while (_replay_block_position >= _replay_block.rows()) {
        _replay_block.clear();
        _replay_block_position = 0;
        RETURN_IF_ERROR(_read_batch_block(state, &_replay_block, batch_eos));
        if (*batch_eos) {
            return Status::OK();
        }
    }
    *batch_eos = false;
    // Spilled Blocks are coalesced up to the spill buffer size, so a replayed Block can be much
    // larger than the batch size expected by downstream operators.
    DCHECK_GT(state->batch_size(), 0);
    const auto batch_size = static_cast<size_t>(state->batch_size());
    const size_t rows = std::min(batch_size, _replay_block.rows() - _replay_block_position);
    if (_replay_block_position == 0 && rows == _replay_block.rows()) {
        block->swap(_replay_block);
        _replay_block.clear();
        return Status::OK();
    }
    Block slice;
    for (const auto& column : _replay_block) {
        slice.insert({column.column->cut(_replay_block_position, rows), column.type, column.name});
    }
    slice.set_applied_runtime_filters(_replay_block.applied_runtime_filters());
    block->swap(slice);
    _replay_block_position += rows;
    return Status::OK();
}

size_t AnalyticLocalState::_spill_replay_reserve_bytes(RuntimeState* state) const {
    if (!_shared_state->spill_enabled.load()) {
        return 0;
    }
    const auto read_bytes = [state](AnalyticSpillBatch::RecordMemory memory,
                                    const SpillFile& file) {
        // The reader retains both a serialized window and PBlock; deserialization also owns
        // the decoded Block and may temporarily allocate another copy of its columns. Local
        // reads do not coalesce: a large configured spill buffer must not block a small file.
        // The footer offsets also outlive the serialized read window. Remote reads may fetch
        // a whole small part or coalesce adjacent records up to the configured read window.
        const size_t coalesce_bytes =
                file.is_remote() ? static_cast<size_t>(std::max<int64_t>(
                                           0, std::min(config::spill_remote_read_coalesce_bytes,
                                                       state->spill_buffer_size_bytes())))
                                 : 0;
        return std::max({memory.serialized_bytes, memory.footer_bytes, coalesce_bytes}) +
               memory.footer_bytes + memory.serialized_bytes + 2 * memory.decoded_bytes;
    };
    if (!_current_batch || _batch_output_position >= _current_batch->rows) {
        // The next call opens the batch at the head of the queue: it opens the readers of its
        // spilled files, reads the first peer group record and then the first data record.
        LockGuard lock(_shared_state->buffer_mutex);
        if (_replay_admission_checked && !_admitted_batch) {
            return 0;
        }
        if (_shared_state->spill_batches.empty() && !_admitted_batch) {
            return 0;
        }
        const auto& next_batch =
                _admitted_batch ? _admitted_batch : _shared_state->spill_batches.front();
        size_t reserve_bytes = 0;
        if (next_batch->data_file) {
            reserve_bytes += read_bytes(next_batch->data_record_memory, *next_batch->data_file);
        }
        if (next_batch->peer_group_file) {
            reserve_bytes +=
                    read_bytes(next_batch->peer_record_memory, *next_batch->peer_group_file);
        }
        return reserve_bytes;
    }
    size_t reserve_bytes = 0;
    if (_batch_reader && _replay_block_position >= _replay_block.rows()) {
        reserve_bytes += read_bytes(_current_batch->data_record_memory, *_current_batch->data_file);
    }
    if (_next_slice_reads_peer_group_record(state)) {
        reserve_bytes +=
                read_bytes(_current_batch->peer_record_memory, *_current_batch->peer_group_file);
    }
    return reserve_bytes;
}

size_t AnalyticLocalState::_next_output_reserve_bytes(RuntimeState* state) const {
    const AnalyticSpillBatch* batch = _current_batch.get();
    if (!batch || _batch_output_position >= batch->rows) {
        LockGuard lock(_shared_state->buffer_mutex);
        if (_replay_admission_checked && !_admitted_batch) {
            return 0;
        }
        if (!_admitted_batch && _shared_state->spill_batches.empty()) {
            return 0;
        }
        batch = (_admitted_batch ? _admitted_batch : _shared_state->spill_batches.front()).get();
    }
    size_t rows = static_cast<size_t>(std::min<int64_t>(state->batch_size(), batch->rows));
    const Block* cut_block = nullptr;
    size_t cut_start = 0;
    if (batch == _current_batch.get()) {
        rows = static_cast<size_t>(std::min<int64_t>(rows, batch->rows - _batch_output_position));
        if (_replay_block_position < _replay_block.rows()) {
            cut_block = &_replay_block;
            cut_start = _replay_block_position;
        } else if (!batch->data_file && _in_memory_block_index < batch->blocks.size()) {
            // The next in-memory Block is moved into _replay_block in this call. Its first
            // slice must be admitted too; a previous sort may supply a Block > batch_size.
            cut_block = &batch->blocks[_in_memory_block_index];
        }
    } else if (!batch->blocks.empty()) {
        cut_block = &batch->blocks.front();
    }
    if (cut_block) {
        rows = std::min(rows, cut_block->rows() - cut_start);
    }
    // A byte-wide PaddedPODArray gives a conservative row capacity for the fixed-width scalar
    // buffers, including nullable/struct children. Padding can cross a power-of-two boundary:
    // 65535 UInt8 values require 131072 bytes, so even 2 * rows would under-reserve the null map.
    const size_t padded_rows = PaddedPODArray<UInt8>::allocated_bytes_for_elements(rows);
    size_t bytes = 0;
    if (cut_block && (cut_start != 0 || rows != cut_block->rows())) {
        // A retained Block is cut into the next output slice. Count the actual rows rather
        // than carrying the previous whole-record read peak into every small slice.
        for (const auto& column : *cut_block) {
            if (!is_column_const(*column.column) && column.type->have_maximum_size_of_value()) {
                // A nullable cut copies both its null map and nested fixed-width values,
                // including values whose serialized NULL representation omits the nested bytes.
                bytes += padded_rows * column.type->get_size_of_value_in_memory();
            } else {
                for (size_t row = cut_start; row < cut_start + rows; ++row) {
                    bytes += 2 * column.column->serialize_size_at(row);
                }
            }
        }
    }
    for (size_t i = 0; i < batch->result_types.size(); ++i) {
        const auto& type = batch->result_types[i];
        if (type->have_maximum_size_of_value()) {
            bytes += padded_rows * type->get_size_of_value_in_memory();
        } else if (batch->partition_results[i]) {
            // One partition result may be repeated for every output row.
            bytes += rows * batch->partition_results[i]->byte_size();
        }
        if (batch->change_to_nullable_flags[i]) {
            bytes += padded_rows;
        }
    }
    return bytes;
}

bool AnalyticLocalState::_next_slice_reads_peer_group_record(RuntimeState* state) const {
    if (!_peer_group_reader) {
        return false;
    }
    // The next call outputs at most batch_size rows starting at _batch_output_position and needs
    // a new peer group record once one of them is not covered by the last group end read so far.
    DCHECK_GT(_peer_group_block.rows(), 0);
    const auto& column =
            assert_cast<const ColumnInt64&>(*_peer_group_block.get_by_position(0).column);
    const int64_t last_peer_group_end = column.get_data().back();
    size_t rows = static_cast<size_t>(state->batch_size());
    // A retained data Block ends this call even when batch_size extends into the next Block.
    // For example, 2 remaining rows and batch_size=8 cannot read a peer record for row 3.
    if (_replay_block_position < _replay_block.rows()) {
        rows = std::min(rows, _replay_block.rows() - _replay_block_position);
    }
    const int64_t slice_end =
            std::min<int64_t>(_batch_output_position + rows, _current_batch->rows);
    return last_peer_group_end < slice_end;
}

Status AnalyticLocalState::_next_peer_group_end(RuntimeState* state) {
    RETURN_IF_CANCELLED(state);
    _peer_group_start = _peer_group_end;
    if (!_peer_group_reader) {
        DORIS_CHECK_LT(_in_memory_peer_group_index, _current_batch->peer_group_ends.size());
        _peer_group_end = _current_batch->peer_group_ends[_in_memory_peer_group_index++];
    } else {
        while (_peer_group_block_position >= _peer_group_block.rows()) {
            _peer_group_block.clear();
            RETURN_IF_ERROR(_peer_group_reader->read(&_peer_group_block, &_peer_group_file_eos));
            _peer_group_block_position = 0;
            DORIS_CHECK(!_peer_group_file_eos || !_peer_group_block.empty());
        }
        const auto& column =
                assert_cast<const ColumnInt64&>(*_peer_group_block.get_by_position(0).column);
        _peer_group_end = column.get_data()[_peer_group_block_position++];
    }
    DORIS_CHECK_GT(_peer_group_end, _peer_group_start);
    DORIS_CHECK_LE(_peer_group_end, _current_batch->rows);
    return Status::OK();
}

void AnalyticLocalState::_next_spill_partition() {
    ++_partition_index;
    DORIS_CHECK_LT(_partition_index, _current_batch->partition_ends.size());
    _partition_start = _partition_end;
    _partition_end = _current_batch->partition_ends[_partition_index];
    DORIS_CHECK_GT(_partition_end, _partition_start);
}

Status AnalyticLocalState::_append_spill_results(RuntimeState* state, Block* block) {
    const auto rows = block->rows();
    DCHECK_GT(rows, 0);
    DCHECK_LE(_batch_output_position + static_cast<int64_t>(rows), _current_batch->rows);
    const auto function_count = _current_batch->strategies.size();
    std::vector<MutableColumnPtr> results(function_count);
    std::vector<IColumn*> computed_result_columns(function_count, nullptr);
    _create_spill_result_columns(rows, results, computed_result_columns);

    size_t offset = 0;
    while (offset < rows) {
        while (_batch_output_position >= _partition_end) {
            _next_spill_partition();
        }
        const size_t segment_rows =
                std::min<size_t>(rows - offset, _partition_end - _batch_output_position);
        _append_partition_results(segment_rows, computed_result_columns, results);
        if (_has_peer_group_function) {
            RETURN_IF_ERROR(
                    _append_peer_group_results(state, segment_rows, computed_result_columns));
        }
        _batch_output_position += segment_rows;
        offset += segment_rows;
    }
    _insert_spill_result_columns(block, results);
    return Status::OK();
}

void AnalyticLocalState::_create_spill_result_columns(
        size_t rows, std::vector<MutableColumnPtr>& results,
        std::vector<IColumn*>& computed_result_columns) const {
    const auto function_count = _current_batch->strategies.size();
    for (size_t i = 0; i < function_count; ++i) {
        results[i] = _current_batch->result_types[i]->create_column();
        results[i]->reserve(rows);
        if (_current_batch->strategies[i] == WindowSpillStrategy::NTILE ||
            _current_batch->strategies[i] == WindowSpillStrategy::PEER_GROUP) {
            if (_current_batch->result_types[i]->is_nullable()) {
                auto* nullable = assert_cast<ColumnNullable*>(results[i].get());
                nullable->get_null_map_data().resize_fill(rows, 0);
                computed_result_columns[i] = &nullable->get_nested_column();
            } else {
                computed_result_columns[i] = results[i].get();
            }
        }
    }
}

void AnalyticLocalState::_append_partition_results(
        size_t rows, const std::vector<IColumn*>& computed_result_columns,
        std::vector<MutableColumnPtr>& results) const {
    const auto function_count = _current_batch->strategies.size();
    for (size_t i = 0; i < function_count; ++i) {
        switch (_current_batch->strategies[i]) {
        case WindowSpillStrategy::PARTITION_REDUCE:
            DCHECK(_current_batch->partition_results[i]);
            results[i]->insert_many_from(*_current_batch->partition_results[i], _partition_index,
                                         rows);
            break;
        case WindowSpillStrategy::NTILE:
            _append_ntile_result(i, rows, computed_result_columns[i]);
            break;
        case WindowSpillStrategy::PEER_GROUP:
            break;
        case WindowSpillStrategy::UNSUPPORTED:
            DORIS_CHECK(false);
            break;
        }
    }
}

void AnalyticLocalState::_append_ntile_result(size_t function_index, size_t rows,
                                              IColumn* result_column) const {
    const int64_t bucket_num = _current_batch->ntile_bucket_counts[function_index];
    DORIS_CHECK_GT(bucket_num, 0);
    const int64_t partition_size = _partition_end - _partition_start;
    const int64_t small_bucket_size = partition_size / bucket_num;
    const int64_t big_bucket_num = partition_size % bucket_num;
    const int64_t first_small_bucket_row = big_bucket_num * (small_bucket_size + 1);
    const int64_t first_row_index = _batch_output_position - _partition_start;
    auto& data = assert_cast<ColumnInt64&>(*result_column).get_data();
    for (size_t row = 0; row < rows; ++row) {
        const int64_t row_index = first_row_index + row;
        const int64_t bucket =
                row_index >= first_small_bucket_row
                        ? big_bucket_num + 1 +
                                  (row_index - first_small_bucket_row) / small_bucket_size
                        : row_index / (small_bucket_size + 1) + 1;
        data.push_back(bucket);
    }
}

Status AnalyticLocalState::_append_peer_group_results(
        RuntimeState* state, size_t rows, const std::vector<IColumn*>& computed_result_columns) {
    const auto function_count = _current_batch->strategies.size();
    for (size_t offset = 0; offset < rows;) {
        RETURN_IF_CANCELLED(state);
        const int64_t batch_row = _batch_output_position + offset;
        while (batch_row >= _peer_group_end) {
            RETURN_IF_ERROR(_next_peer_group_end(state));
        }
        DCHECK_GE(_peer_group_start, _partition_start);
        DCHECK_LE(_peer_group_end, _partition_end);
        const size_t count =
                std::min(rows - offset, static_cast<size_t>(_peer_group_end - batch_row));
        for (size_t i = 0; i < function_count; ++i) {
            if (_current_batch->strategies[i] != WindowSpillStrategy::PEER_GROUP) {
                continue;
            }
            assert_cast<ColumnFloat64&>(*computed_result_columns[i])
                    .insert_many_vals(_current_peer_group_result(i), count);
        }
        offset += count;
    }
    return Status::OK();
}

double AnalyticLocalState::_current_peer_group_result(size_t function_index) const {
    const auto peer_function = _current_batch->peer_functions[function_index];
    DCHECK(peer_function != WindowSpillPeerFunction::NONE);
    const int64_t partition_rows = _partition_end - _partition_start;
    if (peer_function == WindowSpillPeerFunction::PERCENT_RANK) {
        return partition_rows <= 1 ? 0.0
                                   : static_cast<double>(_peer_group_start - _partition_start) /
                                             static_cast<double>(partition_rows - 1);
    }
    DCHECK(peer_function == WindowSpillPeerFunction::CUME_DIST);
    return static_cast<double>(_peer_group_end - _partition_start) /
           static_cast<double>(partition_rows);
}

void AnalyticLocalState::_insert_spill_result_columns(
        Block* block, std::vector<MutableColumnPtr>& results) const {
    const auto function_count = _current_batch->strategies.size();
    for (size_t i = 0; i < function_count; ++i) {
        DCHECK_EQ(results[i]->size(), block->rows());
        if (_current_batch->change_to_nullable_flags[i]) {
            block->insert({make_nullable(std::move(results[i])),
                           make_nullable(_current_batch->result_types[i]), ""});
        } else {
            block->insert({std::move(results[i]), _current_batch->result_types[i], ""});
        }
    }
}

bool AnalyticLocalState::_take_admitted_spill_batch(
        bool admission_checked, const std::shared_ptr<AnalyticSpillBatch>& admitted_batch,
        std::shared_ptr<AnalyticSpillBatch>* batch, bool* eos) {
    LockGuard lock(_shared_state->buffer_mutex);
    if (admission_checked && !admitted_batch && !_shared_state->spill_batches.empty()) {
        // The sink published this batch after admission. An empty round lets the pipeline
        // reserve the new reader and result memory before it opens the batch.
        *eos = false;
        return false;
    }
    if (!_shared_state->spill_batches.empty()) {
        if (admission_checked) {
            DORIS_CHECK_EQ(_shared_state->spill_batches.front(), admitted_batch);
        }
        *batch = std::move(_shared_state->spill_batches.front());
        _shared_state->spill_batches.pop();
        if (_shared_state->spill_batches.empty()) {
            _shared_state->set_ready_to_write();
        }
        return true;
    }
    LockGuard eos_lock(_shared_state->sink_eos_lock);
    *eos = _shared_state->sink_eos;
    if (!*eos) {
        _dependency->block();
        _shared_state->set_ready_to_write();
    }
    return false;
}

Status AnalyticLocalState::_get_spill_block(RuntimeState* state, Block* block, bool* eos) {
    SCOPED_TIMER(_partition_replay_timer);
    const bool admission_checked = std::exchange(_replay_admission_checked, false);
    auto admitted_batch = std::move(_admitted_batch);
    while (true) {
        RETURN_IF_CANCELLED(state);
        if (!_current_batch) {
            std::shared_ptr<AnalyticSpillBatch> batch;
            if (!_take_admitted_spill_batch(admission_checked, admitted_batch, &batch, eos)) {
                return Status::OK();
            }
            RETURN_IF_ERROR(_open_spill_batch(state, std::move(batch)));
        }

        bool batch_eos = false;
        RETURN_IF_ERROR(_next_replay_rows(state, block, &batch_eos));
        if (batch_eos) {
            DORIS_CHECK_EQ(_batch_output_position, _current_batch->rows);
            _finish_spill_batch();
            continue;
        }
        RETURN_IF_ERROR(_append_spill_results(state, block));
        *eos = false;
        return Status::OK();
    }
}

AnalyticSourceOperatorX::AnalyticSourceOperatorX(ObjectPool* pool, const TPlanNode& tnode,
                                                 int operator_id, const DescriptorTbl& descs)
        : OperatorX<AnalyticLocalState>(pool, tnode, operator_id, descs) {}

Status AnalyticSourceOperatorX::get_block_impl(RuntimeState* state, Block* output_block,
                                               bool* eos) {
    RETURN_IF_CANCELLED(state);
    auto& local_state = get_local_state(state);
    SCOPED_TIMER(local_state.exec_time_counter());
    SCOPED_TIMER(local_state._get_next_timer);
    local_state._estimate_memory_usage = 0;
    SCOPED_PEAK_MEM(&local_state._estimate_memory_usage);
    output_block->clear_column_data();
    if (local_state._shared_state->spill_enabled.load()) {
        RETURN_IF_ERROR(local_state._get_spill_block(state, output_block, eos));
        const size_t output_rows = output_block->rows();
        RETURN_IF_ERROR(local_state.filter_block(local_state._conjuncts, output_block));
        local_state.reached_limit(output_block, eos);
        if (output_rows > 0) {
            COUNTER_UPDATE(local_state._filtered_rows_counter, output_rows - output_block->rows());
        }
        return Status::OK();
    }
    size_t output_rows = 0;
    {
        LockGuard lock(local_state._shared_state->buffer_mutex);
        if (!local_state._shared_state->blocks_buffer.empty()) {
            local_state._shared_state->blocks_buffer.front().swap(*output_block);
            local_state._shared_state->blocks_buffer.pop();
            output_rows = output_block->rows();
            //if buffer have no data and sink not eos, block reading and wait for signal again
            RETURN_IF_ERROR(local_state.filter_block(local_state._conjuncts, output_block));
            if (local_state._shared_state->blocks_buffer.empty()) {
                // add this mutex to check, as in some case maybe is doing block(), and the sink is doing set eos.
                // so have to hold mutex to set block(), avoid to sink have set eos and set ready, but here set block() by mistake
                LockGuard lc(local_state._shared_state->sink_eos_lock);
                if (!local_state._shared_state->sink_eos) {
                    local_state._dependency->block();                // block self source
                    local_state._shared_state->set_ready_to_write(); // ready for sink write
                }
            }
        } else {
            //iff buffer have no data and sink eos, set eos
            LockGuard lc(local_state._shared_state->sink_eos_lock);
            *eos = local_state._shared_state->sink_eos;
        }
    }
    local_state.reached_limit(output_block, eos);
    if (!output_block->empty()) {
        auto return_rows = output_block->rows();
        COUNTER_UPDATE(local_state._filtered_rows_counter, output_rows - return_rows);
    }
    return Status::OK();
}

bool AnalyticSourceOperatorX::is_blockable(RuntimeState* state) const {
    // Replay can open/read both files in its first call. Its pipeline may have an ordinary
    // nonblocking sink, so consult this source's shared state rather than that sink alone.
    return get_local_state(state)._shared_state->spill_enabled.load() ||
           OperatorX<AnalyticLocalState>::is_blockable(state);
}

size_t AnalyticSourceOperatorX::get_reserve_mem_size(RuntimeState* state) {
    auto& local_state = get_local_state(state);
    if (!local_state._shared_state->spill_enabled.load()) {
        return OperatorX<AnalyticLocalState>::get_reserve_mem_size(state);
    }
    local_state._replay_admission_checked = true;
    if (!local_state._current_batch ||
        local_state._batch_output_position >= local_state._current_batch->rows) {
        LockGuard lock(local_state._shared_state->buffer_mutex);
        local_state._admitted_batch = local_state._shared_state->spill_batches.empty()
                                              ? nullptr
                                              : local_state._shared_state->spill_batches.front();
    } else {
        local_state._admitted_batch.reset();
    }
    // The prior call's read peak is irrelevant when this call only slices a retained Block.
    return state->minimum_operator_memory_required_bytes() +
           local_state._spill_replay_reserve_bytes(state) +
           local_state._next_output_reserve_bytes(state);
}

} // namespace doris
