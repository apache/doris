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

#include "exec/operator/group_commit_block_sink_operator.h"

#include <gen_cpp/DataSinks_types.h>

#include <chrono>
#include <mutex>
#include <string>
#include <thread>

#include "common/cast_set.h"
#include "common/config.h"
#include "core/column/column_array.h"
#include "core/column/column_nullable.h"
#include "exec/sink/vtablet_block_convertor.h"
#include "load/group_commit/group_commit_mgr.h"
#include "storage/tablet/tablet_schema.h"
#include "util/debug_points.h"

namespace doris {
#include "common/compile_check_begin.h"
GroupCommitBlockSinkLocalState::~GroupCommitBlockSinkLocalState() {
    if (_load_block_queue) {
        DBUG_EXECUTE_IF("GroupCommitBlockSink.delay_teardown_remove_load_id", {
            int64_t waited_ms = 0;
            while (_load_block_queue->group_commit_load_count.load() < 2 && waited_ms < 10000 &&
                   DebugPoints::instance()->is_enable(
                           "GroupCommitBlockSink.delay_teardown_remove_load_id")) {
                std::this_thread::sleep_for(std::chrono::milliseconds(10));
                waited_ms += 10;
            }
            LOG(INFO) << "debug delayed teardown remove_load_id, label=" << _load_block_queue->label
                      << ", load_count=" << _load_block_queue->group_commit_load_count.load()
                      << ", waited_ms=" << waited_ms;
        });
        _remove_estimated_wal_bytes();
        if (!_load_id_removed) {
            [[maybe_unused]] auto st = _load_block_queue->remove_load_id(
                    _parent->cast<GroupCommitBlockSinkOperatorX>()._load_id);
        }
    } else {
        _state->exec_env()->group_commit_mgr()->remove_load_id(
                _parent->cast<GroupCommitBlockSinkOperatorX>()._table_id,
                _parent->cast<GroupCommitBlockSinkOperatorX>()._load_id);
    }
}

Status GroupCommitBlockSinkLocalState::open(RuntimeState* state) {
    RETURN_IF_ERROR(Base::open(state));
    SCOPED_TIMER(exec_time_counter());
    SCOPED_TIMER(_open_timer);
    auto& p = _parent->cast<GroupCommitBlockSinkOperatorX>();
    _table_id = p._table_id;
    _group_commit_mode = p._group_commit_mode;
    _vpartition = std::make_unique<doris::VOlapTablePartitionParam>(p._schema, p._partition);
    RETURN_IF_ERROR(_vpartition->init());
    _state = state;

    _block_convertor = std::make_unique<OlapTableBlockConvertor>(p._output_tuple_desc);
    _block_convertor->init_autoinc_info(p._schema->db_id(), p._schema->table_id(),
                                        _state->batch_size());

    _output_vexpr_ctxs.resize(p._output_vexpr_ctxs.size());
    for (size_t i = 0; i < _output_vexpr_ctxs.size(); i++) {
        RETURN_IF_ERROR(p._output_vexpr_ctxs[i]->clone(state, _output_vexpr_ctxs[i]));
    }
    _create_plan_dependency = Dependency::create_shared(_parent->operator_id(), _parent->node_id(),
                                                        "CreateGroupCommitPlanDependency", true);
    _put_block_dependency = Dependency::create_shared(_parent->operator_id(), _parent->node_id(),
                                                      "GroupCommitPutBlockDependency", true);
    auto st = _initialize_load_queue();
    if (st.is<ErrorCode::EXCEEDED_LIMIT>()) {
        return st;
    }
    return Status::OK();
}

Status GroupCommitBlockSinkLocalState::_initialize_load_queue() {
    SCOPED_TIMER(_init_load_queue_timer);
    auto& p = _parent->cast<GroupCommitBlockSinkOperatorX>();
    if (_state->exec_env()->wal_mgr()->is_running()) {
        DataTypes data_types;
        for (const auto* slot : p._output_tuple_desc->slots()) {
            data_types.push_back(slot->type());
        }
        RETURN_IF_ERROR(_state->exec_env()->group_commit_mgr()->get_first_block_load_queue(
                p._db_id, p._table_id, p._base_schema_version, p._schema->indexes().size(),
                p._load_id, _load_block_queue, _state->be_exec_version(), _group_commit_mode,
                _create_plan_dependency, _put_block_dependency, data_types));
        _state->set_import_label(_load_block_queue->label);
        _state->set_wal_id(_load_block_queue->txn_id); // wal_id is txn_id
        return Status::OK();
    } else {
        return Status::InternalError("be is stopping");
    }
}

Status GroupCommitBlockSinkLocalState::close(RuntimeState* state, Status close_status) {
    if (_closed) {
        return Status::OK();
    }
    SCOPED_TIMER(exec_time_counter());
    SCOPED_TIMER(_close_timer);
    RETURN_IF_ERROR(Base::close(state, close_status));
    RETURN_IF_ERROR(close_status);
    if (_wal_sync_waiter) {
        std::lock_guard lock(_load_block_queue->mutex);
        if (!_wal_sync_waiter->result) {
            return Status::Cancelled("group commit load closed before WAL sync completed");
        }
        RETURN_IF_ERROR(*_wal_sync_waiter->result);
    }
    // wait to wal
    auto st = Status::OK();
    if (_load_block_queue && (_load_block_queue->wait_internal_group_commit_finish ||
                              _group_commit_mode == TGroupCommitMode::SYNC_MODE)) {
        std::unique_lock l(_load_block_queue->mutex);
        if (!_load_block_queue->process_finish) {
            return Status::InternalError("_load_block_queue is not finished!");
        }
        st = _load_block_queue->status;
    }
    return st;
}

std::string GroupCommitBlockSinkLocalState::debug_string(int indentation_level) const {
    fmt::memory_buffer debug_string_buffer;
    fmt::format_to(debug_string_buffer, "{}", Base::debug_string(indentation_level));
    fmt::format_to(debug_string_buffer, ", _load_block_queue: ({}), _base_schema_version: {}",
                   _load_block_queue ? _load_block_queue->debug_string() : "NULL",
                   _parent->cast<GroupCommitBlockSinkOperatorX>()._base_schema_version);
    return fmt::to_string(debug_string_buffer);
}

Status GroupCommitBlockSinkLocalState::_finish_load(const UniqueId& load_id) {
    if (_group_commit_mode == TGroupCommitMode::ASYNC_MODE &&
        config::group_commit_wal_sync_before_ack) {
        _wal_sync_waiter = std::make_shared<WalSyncWaiter>();
        _wal_sync_waiter->finish_dep = _finish_dependency;
        RETURN_IF_ERROR(
                _load_block_queue->finish_wal_load(load_id, _load_wal_end_offset, _wal_sync_waiter,
                                                   *_state->exec_env()->group_commit_mgr()));
    } else {
        RETURN_IF_ERROR(_load_block_queue->remove_load_id(load_id));
    }
    _load_id_removed = true;
    return Status::OK();
}

Status GroupCommitBlockSinkLocalState::_add_block(RuntimeState* state,
                                                  std::shared_ptr<Block> block) {
    if (block->rows() == 0) {
        return Status::OK();
    }
    // the insert group commit tvf always accept nullable columns, so we should convert
    // the non-nullable columns to nullable columns
    for (int i = 0; i < block->columns(); ++i) {
        if (block->get_by_position(i).type->is_nullable()) {
            continue;
        }
        block->get_by_position(i).column = make_nullable(block->get_by_position(i).column);
        block->get_by_position(i).type = make_nullable(block->get_by_position(i).type);
    }
    // Add block to queue. The block has already been converted to all-nullable columns above
    // and contains exactly the rows to enqueue (filtering is done by the caller before
    // _add_block), so move its columns into a standalone output_block instead of deep-copying
    // them. The previous code appended every row through an identity selector, which duplicated
    // all column data (notably ColumnString chars) and dominated group-commit load memory.
    // Columns are COW shared_ptrs, so swapping into a fresh Block is O(1) and memory-safe: the
    // queued block is a distinct object (consumers swap/mutate only that object) while the
    // underlying data stays alive via reference counting and is only read downstream.
    std::shared_ptr<Block> output_block = Block::create_shared();
    output_block->swap(*block);
    if (!_is_block_appended && state->num_rows_load_total() + state->num_rows_load_unselected() +
                                               state->num_rows_load_filtered() <=
                                       config::group_commit_memory_rows_for_max_filter_ratio) {
        _blocks.emplace_back(output_block);
    } else {
        if (!_is_block_appended) {
            RETURN_IF_ERROR(_add_blocks(state, false));
        }
        RETURN_IF_ERROR(_load_block_queue->add_block(
                state, output_block, _group_commit_mode == TGroupCommitMode::ASYNC_MODE,
                _parent->cast<GroupCommitBlockSinkOperatorX>()._load_id, &_load_wal_end_offset));
    }
    return Status::OK();
}

size_t GroupCommitBlockSinkLocalState::_calculate_estimated_wal_bytes(
        bool is_blocks_contain_all_load_data) {
    size_t blocks_size = 0;
    for (auto block : _blocks) {
        blocks_size += block->bytes();
    }
    return is_blocks_contain_all_load_data
                   ? blocks_size
                   : (blocks_size > _state->content_length() ? blocks_size
                                                             : _state->content_length());
}

void GroupCommitBlockSinkLocalState::_remove_estimated_wal_bytes() {
    if (_estimated_wal_bytes == 0) {
        return;
    } else {
        std::string wal_path;
        Status st = ExecEnv::GetInstance()->wal_mgr()->get_wal_path(_load_block_queue->txn_id,
                                                                    wal_path);
        if (!st.ok()) {
            LOG(WARNING) << "Failed to get wal path in remove estimated wal bytes, reason: "
                         << st.to_string();
            return;
        }
        st = ExecEnv::GetInstance()->wal_mgr()->update_wal_dir_estimated_wal_bytes(
                WalManager::get_base_wal_path(wal_path), 0, _estimated_wal_bytes);
        if (!st.ok()) {
            LOG(WARNING) << "Failed to remove estimated wal bytes, reason: " << st.to_string();
            return;
        }
        _estimated_wal_bytes = 0;
    }
};

Status GroupCommitBlockSinkLocalState::_add_blocks(RuntimeState* state,
                                                   bool is_blocks_contain_all_load_data) {
    DCHECK(_is_block_appended == false);
    auto& p = _parent->cast<GroupCommitBlockSinkOperatorX>();
    if (_state->exec_env()->wal_mgr()->is_running()) {
        if (_group_commit_mode == TGroupCommitMode::ASYNC_MODE) {
            size_t estimated_wal_bytes =
                    _calculate_estimated_wal_bytes(is_blocks_contain_all_load_data);
            _group_commit_mode = _load_block_queue->has_enough_wal_disk_space(estimated_wal_bytes)
                                         ? TGroupCommitMode::ASYNC_MODE
                                         : TGroupCommitMode::SYNC_MODE;
            if (_group_commit_mode == TGroupCommitMode::SYNC_MODE) {
                LOG(INFO) << "Load id=" << print_id(_state->query_id())
                          << ", use group commit label=" << _load_block_queue->label
                          << " will not write wal because wal disk space usage reach max "
                             "limit. Detail info: "
                          << _state->exec_env()->wal_mgr()->get_wal_dirs_info_string();
            } else {
                _estimated_wal_bytes = estimated_wal_bytes;
            }
        }
        if (_load_block_queue->wait_internal_group_commit_finish ||
            _group_commit_mode == TGroupCommitMode::SYNC_MODE) {
            _load_block_queue->append_dependency(_finish_dependency);
        }
        _state->set_import_label(_load_block_queue->label);
        _state->set_wal_id(_load_block_queue->txn_id);
    } else {
        return Status::InternalError("be is stopping");
    }
    for (auto it = _blocks.begin(); it != _blocks.end(); ++it) {
        RETURN_IF_ERROR(_load_block_queue->add_block(
                state, *it, _group_commit_mode == TGroupCommitMode::ASYNC_MODE, p._load_id,
                &_load_wal_end_offset));
    }
    _is_block_appended = true;
    _blocks.clear();
    DBUG_EXECUTE_IF("LoadBlockQueue._finish_group_commit_load.get_wal_back_pressure_msg", {
        if (dp->param<int64_t>("table_id", -1) == _table_id) {
            if (_load_block_queue) {
                _remove_estimated_wal_bytes();
                RETURN_IF_ERROR(_finish_load(p._load_id));
            }
            if (ExecEnv::GetInstance()->group_commit_mgr()->debug_future.wait_for(
                        std ::chrono ::seconds(60)) == std ::future_status ::ready) {
                auto st = ExecEnv::GetInstance()->group_commit_mgr()->debug_future.get();
                ExecEnv::GetInstance()->group_commit_mgr()->debug_promise = std::promise<Status>();
                ExecEnv::GetInstance()->group_commit_mgr()->debug_future =
                        ExecEnv::GetInstance()->group_commit_mgr()->debug_promise.get_future();
                LOG(INFO) << "debug future output: " << st.to_string();
                RETURN_IF_ERROR(st);
            }
        }
    });
    return Status::OK();
}

Status GroupCommitBlockSinkLocalState::init(RuntimeState* state, LocalSinkStateInfo& info) {
    RETURN_IF_ERROR(Base::init(state, info));
    SCOPED_TIMER(exec_time_counter());
    SCOPED_TIMER(_init_timer);
    _init_load_queue_timer = ADD_TIMER(custom_profile(), "InitLoadQueueTime");
    _valid_and_convert_block_timer = ADD_TIMER(custom_profile(), "ValidAndConvertBlockTime");
    _find_partition_timer = ADD_TIMER(custom_profile(), "FindPartitionTime");
    _append_blocks_timer = ADD_TIMER(custom_profile(), "AppendBlocksTime");
    return Status::OK();
}

Status GroupCommitBlockSinkOperatorX::init(const TDataSink& t_sink) {
    RETURN_IF_ERROR(Base::init(t_sink));
    DCHECK(t_sink.__isset.olap_table_sink);
    auto& table_sink = t_sink.olap_table_sink;
    _tuple_desc_id = table_sink.tuple_id;
    _schema.reset(new OlapTableSchemaParam());
    RETURN_IF_ERROR(_schema->init(table_sink.schema));
    _db_id = table_sink.db_id;
    _table_id = table_sink.table_id;
    _base_schema_version = _schema->version();
    _partition = table_sink.partition;
    _group_commit_mode = table_sink.group_commit_mode;
    _load_id = table_sink.load_id;
    _max_filter_ratio = table_sink.max_filter_ratio;
    // From the thrift expressions create the real exprs.
    RETURN_IF_ERROR(VExpr::create_expr_trees(_t_output_expr, _output_vexpr_ctxs));
    return Status::OK();
}

Status GroupCommitBlockSinkOperatorX::prepare(RuntimeState* state) {
    RETURN_IF_ERROR(Base::prepare(state));
    // get table's tuple descriptor
    _output_tuple_desc = state->desc_tbl().get_tuple_descriptor(_tuple_desc_id);
    if (_output_tuple_desc == nullptr) {
        LOG(WARNING) << "unknown destination tuple descriptor, id=" << _tuple_desc_id;
        return Status::InternalError("unknown destination tuple descriptor");
    }
    RETURN_IF_ERROR(_init_ann_validation());
    RETURN_IF_ERROR(VExpr::prepare(_output_vexpr_ctxs, state, _row_desc));
    return VExpr::open(_output_vexpr_ctxs, state);
}

Status GroupCommitBlockSinkOperatorX::_init_ann_validation() {
    _ann_columns.clear();
    for (const auto* schema : _schema->indexes()) {
        for (const auto* index : schema->indexes) {
            // Only ANN imposes a fixed array dimension on an otherwise valid ARRAY column.
            if (!index->is_ann_index()) {
                continue;
            }
            const auto& properties = index->properties();
            auto it = properties.find("dim");
            // FE must supply the dimension; a BE fallback could validate against the wrong size.
            if (it == properties.end()) {
                return Status::InvalidArgument("Missing dim property for ANN index: {}",
                                               index->index_name());
            }
            // Match AnnIndexColumnWriter's parsing, including dimensions like "+3".
            const int dim = std::stoi(it->second);
            // A non-positive dimension or multiple indexed columns cannot describe an ANN vector.
            if (dim <= 0 || index->col_unique_ids().size() != 1) {
                return Status::InvalidArgument("Invalid ANN index metadata: {}",
                                               index->index_name());
            }
            bool found = false;
            for (const auto* column : schema->columns) {
                // Column IDs belong to the materialized index; resolve its name in the output tuple.
                if (column->unique_id() != index->col_unique_ids()[0]) {
                    continue;
                }
                const auto& slots = _output_tuple_desc->slots();
                for (size_t position = 0; position < slots.size(); ++position) {
                    // The converted block is ordered by destination slots, not index column IDs.
                    if (slots[position]->col_name_lower_case() == column->name_lower_case()) {
                        _ann_columns.push_back({position, cast_set<size_t>(dim), column->name()});
                        found = true;
                        break;
                    }
                }
                break;
            }
            // A missing indexed column cannot safely bypass validation and enter the WAL.
            if (!found) {
                return Status::InternalError("Cannot find column for ANN index {}",
                                             index->index_name());
            }
        }
    }
    return Status::OK();
}

Status GroupCommitBlockSinkOperatorX::_validate_ann_vectors(const Block& block) const {
    for (const auto& ann : _ann_columns) {
        auto column = block.get_by_position(ann.position).column->convert_to_full_column_if_const();
        const auto& array = assert_cast<const ColumnArray&>(*remove_nullable(column));
        const auto* nullable_items = check_and_get_column<ColumnNullable>(array.get_data());
        for (size_t row = 0; row < block.rows(); ++row) {
            const auto dimension = array.size_at(row);
            // A bad dimension would abort the shared background transaction after async success.
            // Fail this request before enqueue/WAL, even if max_filter_ratio would allow filtering.
            // Reject empty arrays before acknowledging the WAL, rather than failing only
            // in the background index writer. Keep the flag enabled after accepting such data.
            if (dimension == 0 && !config::enable_ann_index_empty_array) {
                return Status::InvalidArgument(
                        "Empty arrays in ANN-indexed columns require "
                        "enable_ann_index_empty_array=true. "
                        "Writing them prevents downgrade to versions without sparse ANN support. "
                        "Column: {}, row: {}",
                        ann.name, row);
            }
            if (dimension != 0 && dimension != ann.dimension) {
                return Status::InvalidArgument(
                        "Ann index expect array with {} dim, got {}. Column: {}, row: {}",
                        ann.dimension, dimension, ann.name, row);
            }
            // Reject [1, NULL, 3] before async success; the direct-load writer would otherwise
            // fail the shared transaction after this request had already entered the WAL.
            if (nullable_items != nullptr && dimension != 0) {
                const auto start = array.offset_at(cast_set<ssize_t>(row));
                if (nullable_items->has_null(start, start + dimension)) {
                    return Status::InvalidArgument(
                            "Ann index does not support NULL elements. Column: {}, row: {}",
                            ann.name, row);
                }
            }
        }
    }
    return Status::OK();
}

Status GroupCommitBlockSinkOperatorX::sink_impl(RuntimeState* state, Block* input_block, bool eos) {
    auto& local_state = get_local_state(state);
    SCOPED_TIMER(local_state.exec_time_counter());
    COUNTER_UPDATE(local_state.rows_input_counter(), (int64_t)input_block->rows());
    if (!local_state._load_block_queue) {
        RETURN_IF_ERROR(local_state._initialize_load_queue());
    }
    DCHECK(local_state._load_block_queue);
    Status status = Status::OK();

    auto wind_up = [&]() -> Status {
        if (eos) {
            int64_t total_rows = state->num_rows_load_total();
            int64_t loaded_rows = state->num_rows_load_total();
            state->set_num_rows_load_total(loaded_rows + state->num_rows_load_unselected() +
                                           state->num_rows_load_filtered());
            state->update_num_rows_load_filtered(local_state._block_convertor->num_filtered_rows() +
                                                 total_rows - loaded_rows);
            if (!local_state._is_block_appended) {
                // if not meet the max_filter_ratio, we should return error status directly
                int64_t num_selected_rows =
                        state->num_rows_load_total() - state->num_rows_load_unselected();
                if (num_selected_rows > 0 &&
                    (double)state->num_rows_load_filtered() / (double)num_selected_rows >
                            _max_filter_ratio) {
                    return Status::DataQualityError("too many filtered rows, {}",
                                                    state->get_first_error_msg());
                }
                RETURN_IF_ERROR(local_state._add_blocks(state, true));
            }
            local_state._remove_estimated_wal_bytes();
            if (!local_state._load_id_removed) {
                RETURN_IF_ERROR(local_state._finish_load(_load_id));
            }
        }
        return Status::OK();
    };

    auto rows = input_block->rows();
    if (UNLIKELY(rows == 0)) {
        return wind_up();
    }
    auto bytes = input_block->bytes();

    // update incrementally so that FE can get the progress.
    // the real 'num_rows_load_total' will be set when sink being closed.
    state->update_num_rows_load_total(rows);
    state->update_num_bytes_load_total(bytes);

    std::shared_ptr<Block> block;
    bool has_filtered_rows = false;
    {
        SCOPED_TIMER(local_state._valid_and_convert_block_timer);
        RETURN_IF_ERROR(local_state._block_convertor->validate_and_convert_block(
                state, input_block, block, local_state._output_vexpr_ctxs, rows,
                has_filtered_rows));
    }
    local_state._has_filtered_rows = false;
    if (!local_state._vpartition->is_auto_partition()) {
        SCOPED_TIMER(local_state._find_partition_timer);
        //reuse vars for find_partition
        local_state._partitions.assign(rows, nullptr);
        local_state._filter_bitmap.Reset(rows);

        for (int row_index = 0; row_index < rows; row_index++) {
            if (has_filtered_rows && local_state._block_convertor->filter_map()[row_index]) {
                continue;
            }
            local_state._vpartition->find_partition(block.get(), row_index,
                                                    local_state._partitions[row_index]);
            if (local_state._partitions[row_index] == nullptr) [[unlikely]] {
                local_state._filter_bitmap.Set(row_index, true);
                LOG(WARNING) << "no partition for this tuple. tuple="
                             << block->dump_data_json(row_index, 1);
                local_state._has_filtered_rows = true;
                state->update_num_rows_load_filtered(1);
                state->update_num_rows_load_total(-1);
                // meiyi: we should ignore this error in group commit,
                // as errors should no longer occur after the first 20,000 rows.
                static_cast<void>(state->append_error_msg_to_file(
                        []() -> std::string { return ""; },
                        [&]() -> std::string {
                            fmt::memory_buffer buf;
                            fmt::format_to(buf, "no partition for this tuple. tuple={}",
                                           block->dump_data_json(row_index, 1));
                            return fmt::to_string(buf);
                        }));
            }
        }
    }
    {
        SCOPED_TIMER(local_state._append_blocks_timer);
        if (local_state._block_convertor->num_filtered_rows() > 0 ||
            local_state._has_filtered_rows) {
            auto cloneBlock = block->clone_without_columns();
            auto res_block = MutableBlock::build_mutable_block(std::move(cloneBlock));
            std::vector<uint32_t> rows_to_keep;
            rows_to_keep.reserve(rows);
            for (int i = 0; i < rows; ++i) {
                if (local_state._block_convertor->filter_map()[i]) {
                    continue;
                }
                if (local_state._filter_bitmap.Get(i)) {
                    continue;
                }
                rows_to_keep.emplace_back(i);
            }
            RETURN_IF_ERROR(res_block.add_rows(block.get(), rows_to_keep.data(),
                                               rows_to_keep.data() + rows_to_keep.size()));
            block->swap(res_block.to_block());
        }
        // Check retained rows before buffering/enqueueing: async success only guarantees WAL storage,
        // and an invalid vector discovered by the segment writer cannot be repaired by WAL replay.
        RETURN_IF_ERROR(_validate_ann_vectors(*block));
        // add block into block queue
        RETURN_IF_ERROR(local_state._add_block(state, block));
    }

    return wind_up();
}

} // namespace doris
