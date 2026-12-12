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

#include "exec/operator/multi_cast_data_streamer.h"

#include <fmt/format.h>
#include <glog/logging.h>

#include <iterator>
#include <list>
#include <memory>
#include <utility>
#include <vector>

#include "common/config.h"
#include "common/exception.h"
#include "common/logging.h"
#include "common/status.h"
#include "core/block/block.h"
#include "exec/operator/multi_cast_data_stream_source.h"
#include "exec/operator/spill_utils.h"
#include "exec/pipeline/dependency.h"
#include "exec/spill/spill_file_manager.h"
#include "exec/spill/spill_file_reader.h"
#include "exec/spill/spill_file_writer.h"
#include "runtime/exec_env.h"
#include "runtime/runtime_state.h"
#include "util/pretty_printer.h"
#include "util/uid_util.h"

namespace doris {
#include "common/compile_check_begin.h"
MultiCastBlock::MultiCastBlock(Block* block, int un_finish_copy, size_t mem_size)
        : _un_finish_copy(un_finish_copy), _mem_size(mem_size) {
    _block = Block::create_unique(block->get_columns_with_type_and_name());
    block->clear();
}

Status MultiCastDataStreamer::pull(RuntimeState* state, int sender_idx, Block* block,
                                   bool* eos) NO_THREAD_SAFETY_ANALYSIS {
    MultiCastBlock* multi_cast_block = nullptr;
    {
        UniqueLock l(_mutex);
        RETURN_IF_ERROR(_spill_status);
        for (auto it = _spill_readers[sender_idx].begin();
             it != _spill_readers[sender_idx].end();) {
            if ((*it)->all_data_read) {
                it = _spill_readers[sender_idx].erase(it);
            } else {
                it++;
            }
        }

        if (!_cached_blocks[sender_idx].empty()) {
            *block = std::move(_cached_blocks[sender_idx].front());
            _cached_blocks[sender_idx].erase(_cached_blocks[sender_idx].begin());

            /** Eos:
                * 1. `_eos` is true means no more data will be added into queue.
                * 2. `_cached_blocks[sender_idx]` blocks recovered from spill.
                * 3. `_spill_readers[sender_idx].empty()` means there are no blocks on disk.
                * 4. No detached spill batch or newer in-memory blocks remain.
            */
            *eos = _eos && !_spill_in_progress && _cached_blocks[sender_idx].empty() &&
                   _spill_readers[sender_idx].empty() &&
                   _sender_pos_to_read[sender_idx] == _multi_cast_blocks.end();
            return Status::OK();
        }

        if (!_spill_readers[sender_idx].empty()) {
            auto reader_item = _spill_readers[sender_idx].front();
            if (!reader_item->spill_file->ready_for_reading()) {
                return Status::OK();
            }

            auto spill_func = [this, reader_item, sender_idx]() {
                // Each consumer owns its reader. Remote footer reads and seek prefetches
                // must not hold the stream mutex and stall the producer or sibling readers.
                RETURN_IF_ERROR(reader_item->reader->open());
                if (reader_item->block_offset != 0) {
                    RETURN_IF_ERROR(reader_item->reader->seek(reader_item->block_offset));
                    reader_item->block_offset = 0;
                }
                Block block;
                bool spill_eos = false;
                bool has_cached_blocks = false;
                size_t read_size = 0;
                while (!spill_eos) {
                    RETURN_IF_ERROR(reader_item->reader->read(&block, &spill_eos));
                    if (!block.empty()) {
                        LockGuard l(_mutex);
                        read_size += block.allocated_bytes();
                        _cached_blocks[sender_idx].emplace_back(std::move(block));
                        has_cached_blocks = true;
                        if (_cached_blocks[sender_idx].size() >= 32 ||
                            read_size > 2 * 1024 * 1024) {
                            break;
                        }
                    }
                }

                if (spill_eos || has_cached_blocks) {
                    reader_item->all_data_read = spill_eos;
                    _set_ready_for_read(sender_idx);
                }
                return Status::OK();
            };

            auto catch_exception_func = [spill_func = std::move(spill_func)]() {
                RETURN_IF_CATCH_EXCEPTION(return spill_func(););
            };

            l.unlock();
            // spill is synchronous; the profile passed to the runnable was only
            // used for counters that are now tracked externally, so call helper
            return run_spill_task(state, catch_exception_func);
        }

        if (_spill_in_progress) {
            _block_reading(sender_idx);
            *eos = false;
            return Status::OK();
        }

        auto& pos_to_pull = _sender_pos_to_read[sender_idx];
        const auto end = _multi_cast_blocks.end();
        if (pos_to_pull == end) {
            _block_reading(sender_idx);
            VLOG_DEBUG << "Query: " << print_id(state->query_id())
                       << ", pos_to_pull end: " << (void*)(_write_dependency);
            *eos = _eos;
            return Status::OK();
        }

        DCHECK_GT(pos_to_pull->_un_finish_copy, 0);
        DCHECK_LE(pos_to_pull->_un_finish_copy, _cast_sender_count);
        *block = *pos_to_pull->_block;

        multi_cast_block = &(*pos_to_pull);
        _copying_count.fetch_add(1);

        pos_to_pull++;

        if (pos_to_pull == end) {
            _block_reading(sender_idx);
            *eos = _eos;
        }
    }

    return _copy_block(state, sender_idx, block, *multi_cast_block);
}

Status MultiCastDataStreamer::_copy_block(RuntimeState* state, int32_t sender_idx, Block* block,
                                          MultiCastBlock& multi_cast_block) {
    const auto rows = block->rows();
    for (int i = 0; i < block->columns(); ++i) {
        block->get_by_position(i).column = block->get_by_position(i).column->clone_resized(rows);
    }

    SpillBatch batch;
    {
        LockGuard l(_mutex);
        multi_cast_block._un_finish_copy--;
        auto copying_count = _copying_count.fetch_sub(1) - 1;
        if (multi_cast_block._un_finish_copy == 0) {
            DCHECK_EQ(_multi_cast_blocks.front()._un_finish_copy, 0);
            DCHECK_EQ(&(_multi_cast_blocks.front()), &multi_cast_block);
            _multi_cast_blocks.pop_front();
            _write_dependency->set_ready();
        } else if (copying_count == 0) {
            _prepare_spill(state, &batch);
        }
    }
    return batch.blocks.empty() ? Status::OK() : _write_spill_batch(state, std::move(batch));
}

void MultiCastDataStreamer::_prepare_spill(RuntimeState* state, SpillBatch* batch) {
    if (!state->enable_spill() || _spill_in_progress || _eos ||
        _cumulative_mem_size.load() < config::exchg_node_buffer_size_bytes ||
        _multi_cast_blocks.size() < 4) {
        return;
    }
    _write_dependency->block();
    if (_copying_count.load() != 0) {
        return;
    }

    const auto end = _multi_cast_blocks.end();
    bool has_reached_end = false;
    for (auto pos : _sender_pos_to_read) {
        has_reached_end |= pos == end;
    }
    if (!has_reached_end) {
        return;
    }

    batch->reader_offsets.reserve(_cast_sender_count);
    for (int i = 0; i < _cast_sender_count; ++i) {
        auto& pos = _sender_pos_to_read[i];
        const auto offset = std::distance(_multi_cast_blocks.begin(), pos);
        if (!_spill_readers[i].empty()) {
            CHECK_EQ(offset, 0); // Older spill readers must precede the in-memory queue.
        }
        batch->reader_offsets.push_back(offset);
        pos = end;
    }
    batch->blocks.splice(batch->blocks.end(), _multi_cast_blocks);
    _cumulative_mem_size = 0;
    _spill_in_progress = true;
}

Status MultiCastDataStreamer::_write_spill_batch(RuntimeState* state, SpillBatch batch) {
    SpillFileSPtr spill_file;
    // The detached list and its offsets belong to this call. Readers can continue draining
    // older files and cached blocks without waiting for upload admission or multipart close.
    auto write = [&]() -> Status {
        auto* manager = ExecEnv::GetInstance()->spill_file_mgr();
        auto path = fmt::format("{}/MultiCastSender-{}-{}-{}", print_id(state->query_id()),
                                _node_id, state->task_id(), manager->next_id());
        RETURN_IF_ERROR(manager->create_spill_file(path, spill_file));
        SpillFileWriterSPtr writer;
        RETURN_IF_ERROR(spill_file->create_writer(state, _sink_operator_profile, writer));
        for (const auto& block : batch.blocks) {
            RETURN_IF_CANCELLED(state);
            RETURN_IF_ERROR(writer->write_block(state, *block._block));
        }
        RETURN_IF_ERROR(writer->close());
        VLOG_DEBUG << "Query: " << print_id(state->query_id()) << " multi cast wrote "
                   << batch.blocks.size() << " blocks";
        return Status::OK();
    };

    std::vector<std::list<std::shared_ptr<SpillingReader>>> readers;
    auto status = [&]() {
        RETURN_IF_CATCH_EXCEPTION({
            RETURN_IF_ERROR(run_spill_task(state, write));
            // Reader construction is only valid after close has finalized the part count.
            readers.resize(_cast_sender_count);
            const auto block_count = static_cast<int64_t>(batch.blocks.size());
            for (int i = 0; i < _cast_sender_count; ++i) {
                const auto offset = batch.reader_offsets[i];
                if (offset < block_count) {
                    auto reader = spill_file->create_reader(state, _source_operator_profiles[i]);
                    readers[i].emplace_back(std::make_shared<SpillingReader>(
                            std::move(reader), spill_file, offset, false));
                }
            }
            return Status::OK();
        });
    }();

    if (!status.ok()) {
        LOG(WARNING) << "Query: " << print_id(state->query_id())
                     << " multi cast write failed: " << status.to_string();
    }
    LockGuard l(_mutex);
    _spill_status = status;
    _spill_in_progress = false;
    if (status.ok()) {
        for (int i = 0; i < _cast_sender_count; ++i) {
            _spill_readers[i].splice(_spill_readers[i].end(), readers[i]);
            if (_eos) {
                _dependencies[i]->set_always_ready();
            } else {
                _set_ready_for_read(i);
            }
        }
    }
    _write_dependency->set_ready();
    return status;
}

Status MultiCastDataStreamer::push(RuntimeState* state, Block* block, bool eos) {
    const auto rows = block->rows();
    COUNTER_UPDATE(_process_rows, rows);
    const auto block_mem_size = block->allocated_bytes();
    SpillBatch batch;
    {
        LockGuard l(_mutex);
        RETURN_IF_ERROR(_spill_status);
        _cumulative_mem_size += block_mem_size;
        COUNTER_SET(_peak_mem_usage,
                    std::max(_cumulative_mem_size.load(), _peak_mem_usage->value()));
        if (rows > 0) {
            // Allocate the incoming node before detaching a batch. Splicing it after the
            // detach cannot fail or expose it to readers before the preceding batch.
            std::list<MultiCastBlock> incoming;
            incoming.emplace_back(block, _cast_sender_count, block_mem_size);
            if (!eos) {
                _prepare_spill(state, &batch);
            }
            if (!batch.blocks.empty()) {
                _cumulative_mem_size = block_mem_size;
            }
            _multi_cast_blocks.splice(_multi_cast_blocks.end(), incoming);
            for (int i = 0; i < _cast_sender_count; ++i) {
                if (_sender_pos_to_read[i] == _multi_cast_blocks.end()) {
                    _sender_pos_to_read[i] = std::prev(_multi_cast_blocks.end());
                    if (!_spill_in_progress) {
                        _set_ready_for_read(i);
                    }
                }
            }
        }
        _eos = eos;
        if (eos && !_spill_in_progress) {
            for (auto* dep : _dependencies) {
                dep->set_always_ready();
            }
        }
    }
    return batch.blocks.empty() ? Status::OK() : _write_spill_batch(state, std::move(batch));
}

void MultiCastDataStreamer::_set_ready_for_read(int sender_idx) {
    if (_dependencies.empty()) {
        return;
    }
    auto* dep = _dependencies[sender_idx];
    DCHECK(dep);
    dep->set_ready();
}

void MultiCastDataStreamer::_block_reading(int sender_idx) {
    if (_dependencies.empty()) {
        return;
    }
    auto* dep = _dependencies[sender_idx];
    DCHECK(dep);
    dep->block();
}

std::string MultiCastDataStreamer::debug_string() {
    size_t read_ready_count = 0;
    size_t pos_at_end_count = 0;
    size_t blocks_count = 0;
    {
        LockGuard l(_mutex);
        blocks_count = _multi_cast_blocks.size();
        for (int32_t i = 0; i != _cast_sender_count; ++i) {
            if (!_dependencies[i]->is_blocked_by()) {
                read_ready_count++;
            }

            if (_sender_pos_to_read[i] == _multi_cast_blocks.end()) {
                pos_at_end_count++;
            }
        }
    }

    fmt::memory_buffer debug_string_buffer;
    fmt::format_to(
            debug_string_buffer,
            "MemSize: {}, blocks: {}, sender count: {}, pos_at_end_count: {}, copying_count: {} "
            "read_ready_count: {}",
            PrettyPrinter::print_bytes(_cumulative_mem_size), blocks_count, _cast_sender_count,
            pos_at_end_count, _copying_count.load(), read_ready_count);
    return fmt::to_string(debug_string_buffer);
}

} // namespace doris