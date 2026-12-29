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

#include "exec/operator/exchange_sink_operator.h"

#include <gen_cpp/DataSinks_types.h>
#include <gen_cpp/Partitions_types.h>
#include <gen_cpp/Types_types.h>
#include <gen_cpp/types.pb.h>

#include <algorithm>
#include <cstdint>
#include <memory>
#include <mutex>
#include <random>
#include <string>

#include "agent/be_exec_version_manager.h"
#include "common/status.h"
#include "core/column/column_const.h"
#include "exec/exchange/exchange_writer.h"
#include "exec/exchange/local_exchange_sink_operator.h"
#include "exec/operator/exchange_sink_buffer.h"
#include "exec/operator/operator.h"
#include "exec/operator/sort_source_operator.h"
#include "exec/partitioner/external/external_table_sink_hash_partitioner.h"
#include "exec/pipeline/dependency.h"
#include "exec/pipeline/pipeline_fragment_context.h"
#include "exec/sink/scale_writer_partitioning_exchanger.hpp"
#include "exec/sink/tablet_sink_hash_partitioner.h"
#include "exprs/vexpr.h"
#include "format/transformer/merge_partitioner.h"
#include "runtime/runtime_profile.h"
#include "util/uid_util.h"

namespace doris {
bool ExchangeSinkLocalState::transfer_large_data_by_brpc() const {
    return _parent->cast<ExchangeSinkOperatorX>()._transfer_large_data_by_brpc;
}

static const std::string wait_for_dependency_timer_name = "WaitForDependencyTime";

// A RANDOM sender can send one block to any one of its local queues.
// For example, if A is full and B is writable, send the block to B.
// If both queues are full, wait until either queue signals that it is writable.
// Give the scheduler one dependency for this decision. Separate dependencies
// would make the sender wait for A even when B can accept the block.
class ExchangeSinkLocalState::RandomLocalDependency final : public Dependency {
public:
    RandomLocalDependency(int operator_id, int node_id, const std::vector<int>& ids,
                          const std::vector<std::shared_ptr<Channel>>& channels)
            : Dependency(operator_id, node_id, "RandomLocalDependency", true) {
        for (int id : ids) {
            _targets.push_back({id, channels[id]->get_local_channel_dependency()});
        }
    }

    int select_channel() {
        // Another sender can fill a queue while this task reads the input block.
        // Check the queues again. If all are full, keep the previous choice.
        // For example, if B was the only writable queue, send this block to B.
        // The queue limit is soft. Check it again before reading the next block.
        _find_writable();
        return _targets[_next].id;
    }

    bool retire_channel() {
        // A closed receiver cannot accept another block. Keep its slot because
        // a pending callback uses the original index to identify its queue.
        _targets[_next].dep.reset();
        for (size_t i = 0; i < _targets.size(); ++i) {
            _next = (_next + 1) % _targets.size();
            if (_targets[_next].dep) {
                return true;
            }
        }
        return false;
    }

    void advance() {
        // Start at the next queue so that writable queues take turns.
        _next = (_next + 1) % _targets.size();
        prepare();
    }

    // Call this before the first input block and after each non-final block.
    void prepare() {
        if (_find_writable()) {
            return;
        }
        // A receiver can free space between the first check and registration.
        // Hold the sender lock until we select a queue or block the sender.
        // The queue releases its dependency lock before it calls _wake_up().
        std::lock_guard lock(_lock);
        bool active = false;
        for (size_t i = 0; i < _targets.size(); ++i) {
            auto& target = _targets[i];
            if (!target.dep) {
                continue;
            }
            active = true;
            if (!target.has_pending_wake_up_callback) {
                // The queue can outlive the sender. Keep only a weak reference.
                target.has_pending_wake_up_callback =
                        target.dep->is_blocked([weak = weak_from_this(), i] {
                            if (auto self = weak.lock()) {
                                static_cast<RandomLocalDependency&>(*self)._wake_up(i);
                            }
                        });
            }
            // is_blocked() returns false if the queue is already writable.
            // A queue with a pending callback can also be writable now.
            if (!target.has_pending_wake_up_callback || target.dep->ready()) {
                _next = i;
                return;
            }
        }
        // If all receivers have closed, no queue can wake the sender.
        if (active) {
            _block_locked(lock);
        }
    }

private:
    bool _find_writable() {
        for (size_t offset = 0; offset < _targets.size(); ++offset) {
            size_t i = (_next + offset) % _targets.size();
            if (const auto& dep = _targets[i].dep; dep && dep->ready()) {
                _next = i;
                return true;
            }
        }
        return false;
    }

    void _wake_up(size_t i) {
        std::unique_lock lock(_lock);
        _targets[i].has_pending_wake_up_callback = false;
        // Only the first callback for this wait can select a queue.
        // Store the index before waking the sender. While the sender is ready,
        // only the sender can change _next.
        if (!_ready && _targets[i].dep) {
            _next = i;
            _set_ready(std::move(lock));
        }
    }

    struct Target {
        int id;
        DependencySPtr dep;
        // True if this sender already has a wake-up callback for this queue.
        // If B wakes the sender while A stays full, A's flag stays true.
        // On the next wait, the sender reuses A's callback.
        // Only the callback for this queue clears the flag in _wake_up().
        // The sender lock protects this flag.
        bool has_pending_wake_up_callback = false;
    };
    std::vector<Target> _targets;
    size_t _next = 0; // Index in _targets. Target::id is the index in channels.
};

Status ExchangeSinkLocalState::init(RuntimeState* state, LocalSinkStateInfo& info) {
    RETURN_IF_ERROR(Base::init(state, info));
    SCOPED_TIMER(exec_time_counter());
    SCOPED_TIMER(_init_timer);
    _sender_id = info.sender_id;

    _bytes_sent_counter = ADD_COUNTER(custom_profile(), "BytesSent", TUnit::BYTES);
    _uncompressed_bytes_counter =
            ADD_COUNTER(custom_profile(), "UncompressedRowBatchSize", TUnit::BYTES);
    _local_sent_rows = ADD_COUNTER(custom_profile(), "LocalSentRows", TUnit::UNIT);
    _serialize_batch_timer = ADD_TIMER(custom_profile(), "SerializeBatchTime");
    _compress_timer = ADD_TIMER(custom_profile(), "CompressTime");
    _local_send_timer = ADD_TIMER(custom_profile(), "LocalSendTime");
    _split_block_hash_compute_timer = ADD_TIMER(custom_profile(), "SplitBlockHashComputeTime");
    _distribute_rows_into_channels_timer =
            ADD_TIMER(custom_profile(), "DistributeRowsIntoChannelsTime");
    _send_new_partition_timer = ADD_TIMER(custom_profile(), "SendNewPartitionTime");
    _add_partition_request_timer =
            ADD_CHILD_TIMER(custom_profile(), "AddPartitionRequestTime", "SendNewPartitionTime");
    _blocks_sent_counter =
            ADD_COUNTER_WITH_LEVEL(custom_profile(), "BlocksProduced", TUnit::UNIT, 1);
    _overall_throughput = custom_profile()->add_derived_counter(
            "OverallThroughput", TUnit::BYTES_PER_SECOND,
            [this]() {
                return RuntimeProfile::units_per_second(_bytes_sent_counter,
                                                        custom_profile()->total_time_counter());
            },
            "");
    _merge_block_timer = ADD_TIMER(custom_profile(), "MergeBlockTime");
    _local_bytes_send_counter = ADD_COUNTER(custom_profile(), "LocalBytesSent", TUnit::BYTES);
    _wait_for_dependency_timer =
            ADD_TIMER_WITH_LEVEL(common_profile(), wait_for_dependency_timer_name, 1);
    _wait_queue_timer = ADD_CHILD_TIMER_WITH_LEVEL(common_profile(), "WaitForRpcBufferQueue",
                                                   wait_for_dependency_timer_name, 1);

    _create_channels();
    for (auto& channel : channels) {
        RETURN_IF_ERROR(channel->init(state));
    }
    _wait_broadcast_buffer_timer = ADD_CHILD_TIMER(common_profile(), "WaitForBroadcastBuffer",
                                                   wait_for_dependency_timer_name);

    auto& p = _parent->cast<ExchangeSinkOperatorX>();
    _part_type = p._part_type;
    // Shuffle the channels randomly
    if (_part_type == TPartitionType::UNPARTITIONED || _part_type == TPartitionType::RANDOM ||
        _part_type == TPartitionType::HIVE_TABLE_SINK_UNPARTITIONED ||
        _part_type == TPartitionType::EXTERNAL_TABLE_SINK_UNPARTITIONED) {
        std::random_device rd;
        std::mt19937 g(rd());
        shuffle(channels.begin(), channels.end(), g);
    }

    size_t local_size = 0;
    for (int i = 0; i < channels.size(); ++i) {
        if (channels[i]->is_local()) {
            local_channel_ids.push_back(i);
            local_size++;
            _last_local_channel_idx = i;
        }
    }
    _only_local_exchange = local_size == channels.size();
    _rpc_channels_num = channels.size() - local_size;

    if (!_only_local_exchange) {
        _sink_buffer = p.get_sink_buffer(state, state->fragment_instance_id().lo);
        register_channels(_sink_buffer.get());
        _queue_dependency = Dependency::create_shared(_parent->operator_id(), _parent->node_id(),
                                                      "ExchangeSinkQueueDependency", true);
        _sink_buffer->set_dependency(state->fragment_instance_id().lo, _queue_dependency, this);
    }

    // Combine local dependencies only when a RANDOM sender can choose a queue.
    // Keep the RPC dependency separate. A broadcast with remote destinations
    // uses the RPC dependency for all destinations, including the local ones.
    if (_part_type == TPartitionType::RANDOM && !p._dest_is_merge && local_size > 1) {
        _random_local = std::make_shared<RandomLocalDependency>(
                _parent->operator_id(), _parent->node_id(), local_channel_ids, channels);
        _random_local->prepare();
        _local_channels_dependency.push_back(_random_local);
        _wait_channel_timer.push_back(common_profile()->add_nonzero_counter(
                "WaitForAnyLocalChannel", TUnit::TIME_NS, wait_for_dependency_timer_name, 1));
    } else if (!_uses_broadcast_buffer()) {
        for (int idx : local_channel_ids) {
            if (auto dep = channels[idx]->get_local_channel_dependency()) {
                _local_channels_dependency.push_back(std::move(dep));
                _wait_channel_timer.push_back(common_profile()->add_nonzero_counter(
                        fmt::format("WaitForLocalExchangeBuffer{}",
                                    _local_channels_dependency.size()),
                        TUnit::TIME_NS, wait_for_dependency_timer_name, 1));
            }
        }
    }

    if (_part_type == TPartitionType::HASH_PARTITIONED) {
        _partition_count = channels.size();
        if (_state->query_options().__isset.enable_new_shuffle_hash_method &&
            _state->query_options().enable_new_shuffle_hash_method) {
            _partitioner = std::make_unique<Crc32CHashPartitioner>(channels.size());
        } else {
            _partitioner =
                    std::make_unique<Crc32HashPartitioner<ShuffleChannelIds>>(channels.size());
        }
        RETURN_IF_ERROR(_partitioner->init(p._texprs));
        RETURN_IF_ERROR(_partitioner->prepare(state, p._row_desc));
        custom_profile()->add_info_string(
                "Partitioner", fmt::format("Crc32CHashPartitioner({})", _partition_count));
    } else if (_part_type == TPartitionType::BUCKET_SHFFULE_HASH_PARTITIONED) {
        _partition_count = channels.size();
        _partitioner = std::make_unique<Crc32HashPartitioner<ShuffleChannelIds>>(channels.size());
        RETURN_IF_ERROR(_partitioner->init(p._texprs));
        RETURN_IF_ERROR(_partitioner->prepare(state, p._row_desc));
        custom_profile()->add_info_string(
                "Partitioner", fmt::format("Crc32HashPartitioner({})", _partition_count));
    } else if (_part_type == TPartitionType::OLAP_TABLE_SINK_HASH_PARTITIONED) {
        // in ExchangeOlapWriter we rely on type of _partitioner here
        _partition_count = channels.size();
        custom_profile()->add_info_string(
                "Partitioner", fmt::format("TabletSinkHashPartitioner({})", _partition_count));
        _partitioner = std::make_unique<TabletSinkHashPartitioner>(
                cast_set<uint32_t>(_partition_count), p._tablet_sink_txn_id, p._tablet_sink_schema,
                p._tablet_sink_partition, p._tablet_sink_location, p._tablet_sink_tuple_id, this);
        RETURN_IF_ERROR(_partitioner->init({}));
        RETURN_IF_ERROR(_partitioner->prepare(state, {}));
    } else if (_part_type == TPartitionType::HIVE_TABLE_SINK_HASH_PARTITIONED) {
        _partition_count =
                channels.size() * config::table_sink_partition_write_max_partition_nums_per_writer;
        _partitioner = std::make_unique<ScaleWriterPartitioner>(
                channels.size(), _partition_count, channels.size(), 1,
                config::table_sink_partition_write_min_partition_data_processed_rebalance_threshold /
                                        state->task_num() ==
                                0
                        ? config::table_sink_partition_write_min_partition_data_processed_rebalance_threshold
                        : config::table_sink_partition_write_min_partition_data_processed_rebalance_threshold /
                                  state->task_num(),
                config::table_sink_partition_write_min_data_processed_rebalance_threshold /
                                        state->task_num() ==
                                0
                        ? config::table_sink_partition_write_min_data_processed_rebalance_threshold
                        : config::table_sink_partition_write_min_data_processed_rebalance_threshold /
                                  state->task_num());

        RETURN_IF_ERROR(_partitioner->init(p._texprs));
        RETURN_IF_ERROR(_partitioner->prepare(state, p._row_desc));
        custom_profile()->add_info_string(
                "Partitioner", fmt::format("ScaleWriterPartitioner({})", _partition_count));
    } else if (_part_type == TPartitionType::EXTERNAL_TABLE_SINK_HASH_PARTITIONED) {
        if (state->be_exec_version() < SUPPORT_EXTERNAL_TABLE_SINK_HASH_VERSION) {
            return Status::NotSupported(
                    "External table sink hash exchange requires BE execution version {}, actual {}",
                    SUPPORT_EXTERNAL_TABLE_SINK_HASH_VERSION, state->be_exec_version());
        }
        if (!p._has_external_table_sink_hash_partition_info) {
            return Status::InternalError("External table sink hash partition info is missing");
        }
        _partition_count = channels.size();
        const bool use_crc32c = _state->query_options().__isset.enable_new_shuffle_hash_method &&
                                _state->query_options().enable_new_shuffle_hash_method;
        const ShuffleHashMethod hash_method =
                use_crc32c ? ShuffleHashMethod::CRC32C : ShuffleHashMethod::CRC32;
        _partitioner = std::make_unique<ExternalTableSinkHashPartitioner>(
                _partition_count, hash_method, p._external_table_sink_hash_partition_info);
        RETURN_IF_ERROR(_partitioner->init(p._texprs));
        RETURN_IF_ERROR(_partitioner->prepare(state, p._row_desc));
        custom_profile()->add_info_string(
                "Partitioner",
                fmt::format("ExternalTableSinkHashPartitioner({})", _partition_count));
    } else if (_part_type == TPartitionType::MERGE_PARTITIONED) {
        if (!p._has_merge_partition_info) {
            return Status::InternalError("Merge partition info is missing");
        }
        _partition_count = channels.size();
        const bool use_new_shuffle_hash_method =
                _state->query_options().__isset.enable_new_shuffle_hash_method &&
                _state->query_options().enable_new_shuffle_hash_method;
        _partitioner = std::make_unique<MergePartitioner>(_partition_count, p._merge_partition_info,
                                                          use_new_shuffle_hash_method);
        RETURN_IF_ERROR(_partitioner->init({}));
        RETURN_IF_ERROR(_partitioner->prepare(state, p._row_desc));
        custom_profile()->add_info_string("Partitioner",
                                          fmt::format("MergePartitioner({})", _partition_count));
    }

    return Status::OK();
}

void ExchangeSinkLocalState::_create_channels() {
    auto& p = _parent->cast<ExchangeSinkOperatorX>();
    std::map<int64_t, int64_t> fragment_id_to_channel_index;
    for (int i = 0; i < p._dests.size(); ++i) {
        const auto& fragment_instance_id = p._dests[i].fragment_instance_id;
        if (!fragment_id_to_channel_index.contains(fragment_instance_id.lo)) {
            channels.push_back(std::make_shared<Channel>(this, p._dests[i].brpc_server,
                                                         fragment_instance_id, p._dest_node_id));
            fragment_id_to_channel_index.emplace(fragment_instance_id.lo, channels.size() - 1);

            if (fragment_instance_id.hi != -1 && fragment_instance_id.lo != -1) {
                _working_channels_count++;
            }
        } else {
            channels.emplace_back(channels[fragment_id_to_channel_index[fragment_instance_id.lo]]);
        }
    }
}

void ExchangeSinkLocalState::on_channel_finished(InstanceLoId channel_id) {
    LockGuard lock(_finished_channels_mutex);

    if (_finished_channels.contains(channel_id)) {
        LOG(WARNING) << "Query: " << print_id(_state->query_id())
                     << ", on_channel_finished on already finished channel: " << channel_id;
        return;
    } else {
        _finished_channels.emplace(channel_id);
        if (_working_channels_count.fetch_sub(1) == 1) {
            set_reach_limit();
            if (_finish_dependency) {
                _finish_dependency->set_ready();
            }
        }
    }
}

Status ExchangeSinkLocalState::open(RuntimeState* state) {
    SCOPED_TIMER(exec_time_counter());
    SCOPED_TIMER(_open_timer);
    RETURN_IF_ERROR(Base::open(state));
    if (_part_type == TPartitionType::OLAP_TABLE_SINK_HASH_PARTITIONED) {
        _writer = std::make_unique<ExchangeOlapWriter>(*this);
    } else {
        _writer = std::make_unique<ExchangeTrivialWriter>(*this);
    }

    for (auto& channel : channels) {
        RETURN_IF_ERROR(channel->open(state));
    }

    if (_uses_broadcast_buffer()) {
        _broadcast_pb_mem_limiter =
                BroadcastPBlockHolderMemLimiter::create_shared(_queue_dependency);
    }

    if (_part_type == TPartitionType::HASH_PARTITIONED ||
        _part_type == TPartitionType::BUCKET_SHFFULE_HASH_PARTITIONED ||
        _part_type == TPartitionType::HIVE_TABLE_SINK_HASH_PARTITIONED ||
        _part_type == TPartitionType::EXTERNAL_TABLE_SINK_HASH_PARTITIONED ||
        _part_type == TPartitionType::OLAP_TABLE_SINK_HASH_PARTITIONED ||
        _part_type == TPartitionType::MERGE_PARTITIONED) {
        RETURN_IF_ERROR(_partitioner->open(state));
    }
    return Status::OK();
}

std::string ExchangeSinkLocalState::name_suffix() {
    auto& p = _parent->cast<ExchangeSinkOperatorX>();
    if (_parent->nereids_id() == -1) {
        return fmt::format("(id={}, dest_id={})", _parent->node_id(), p._dest_node_id);
    } else {
        return fmt::format("(nereids_id={}, id={}, dest_id={})", _parent->nereids_id(),
                           _parent->node_id(), p._dest_node_id);
    }
}

segment_v2::CompressionTypePB ExchangeSinkLocalState::compression_type() const {
    return _parent->cast<ExchangeSinkOperatorX>()._compression_type;
}

ExchangeSinkOperatorX::ExchangeSinkOperatorX(
        RuntimeState* state, const RowDescriptor& row_desc, int operator_id,
        const TDataStreamSink& sink, const std::vector<TPlanFragmentDestination>& destinations,
        const std::vector<TUniqueId>& fragment_instance_ids)
        : DataSinkOperatorX(operator_id, sink.dest_node_id, std::numeric_limits<int>::max()),
          _texprs(sink.output_partition.partition_exprs),
          _row_desc(row_desc),
          _part_type(sink.output_partition.type),
          _dests(destinations),
          _dest_node_id(sink.dest_node_id),
          _transfer_large_data_by_brpc(config::transfer_large_data_by_brpc),
          _tablet_sink_schema(sink.tablet_sink_schema),
          _tablet_sink_partition(sink.tablet_sink_partition),
          _tablet_sink_location(sink.tablet_sink_location),
          _tablet_sink_tuple_id(sink.tablet_sink_tuple_id),
          _tablet_sink_txn_id(sink.tablet_sink_txn_id),
          _t_tablet_sink_exprs(&sink.tablet_sink_exprs),
          _dest_is_merge(sink.__isset.is_merge && sink.is_merge),
          _fragment_instance_ids(fragment_instance_ids) {
#ifndef BE_TEST
    DCHECK_GT(destinations.size(), 0);
    DCHECK(sink.output_partition.type == TPartitionType::UNPARTITIONED ||
           sink.output_partition.type == TPartitionType::HASH_PARTITIONED ||
           sink.output_partition.type == TPartitionType::RANDOM ||
           sink.output_partition.type == TPartitionType::RANGE_PARTITIONED ||
           sink.output_partition.type == TPartitionType::OLAP_TABLE_SINK_HASH_PARTITIONED ||
           sink.output_partition.type == TPartitionType::BUCKET_SHFFULE_HASH_PARTITIONED ||
           sink.output_partition.type == TPartitionType::HIVE_TABLE_SINK_HASH_PARTITIONED ||
           sink.output_partition.type == TPartitionType::HIVE_TABLE_SINK_UNPARTITIONED ||
           sink.output_partition.type == TPartitionType::EXTERNAL_TABLE_SINK_HASH_PARTITIONED ||
           sink.output_partition.type == TPartitionType::EXTERNAL_TABLE_SINK_UNPARTITIONED ||
           sink.output_partition.type == TPartitionType::MERGE_PARTITIONED);
#endif
    _name = "ExchangeSinkOperatorX";
    _pool = std::make_shared<ObjectPool>();
    if (sink.__isset.output_tuple_id) {
        _output_tuple_id = sink.output_tuple_id;
    }
    if (sink.output_partition.__isset.merge_partition_info) {
        _merge_partition_info = sink.output_partition.merge_partition_info;
        _has_merge_partition_info = true;
    }
    if (sink.output_partition.__isset.external_table_sink_hash_partition_info) {
        _external_table_sink_hash_partition_info =
                sink.output_partition.external_table_sink_hash_partition_info;
        _has_external_table_sink_hash_partition_info = true;
    }

    if (_part_type != TPartitionType::UNPARTITIONED) {
        // if the destinations only one dest, we need to use broadcast
        std::unordered_set<UniqueId> dest_fragment_ids_set;
        for (const auto& dest : _dests) {
            dest_fragment_ids_set.insert(dest.fragment_instance_id);
            if (dest_fragment_ids_set.size() > 1) {
                break;
            }
        }
        _part_type = dest_fragment_ids_set.size() == 1 ? TPartitionType::RANDOM : _part_type;
    }
}

Status ExchangeSinkOperatorX::init(const TDataSink& tsink) {
    RETURN_IF_ERROR(DataSinkOperatorX::init(tsink));
    if (_part_type == TPartitionType::RANGE_PARTITIONED) {
        return Status::InternalError("TPartitionType::RANGE_PARTITIONED should not be used");
    }
    if (_part_type == TPartitionType::OLAP_TABLE_SINK_HASH_PARTITIONED) {
        RETURN_IF_ERROR(VExpr::create_expr_trees(*_t_tablet_sink_exprs, _tablet_sink_expr_ctxs));
    }
    return Status::OK();
}

Status ExchangeSinkOperatorX::prepare(RuntimeState* state) {
    RETURN_IF_ERROR(DataSinkOperatorX<ExchangeSinkLocalState>::prepare(state));
    _state = state;
    _compression_type = state->fragement_transmission_compression_type();
    if (_part_type == TPartitionType::OLAP_TABLE_SINK_HASH_PARTITIONED) {
        if (_output_tuple_id == -1) {
            RETURN_IF_ERROR(VExpr::prepare(_tablet_sink_expr_ctxs, state,
                                           _child->operator_row_desc_after_projection()));
        } else {
            auto* output_tuple_desc = state->desc_tbl().get_tuple_descriptor(_output_tuple_id);
            auto* output_row_desc = _pool->add(new RowDescriptor(output_tuple_desc));
            RETURN_IF_ERROR(VExpr::prepare(_tablet_sink_expr_ctxs, state, *output_row_desc));
        }
        RETURN_IF_ERROR(VExpr::open(_tablet_sink_expr_ctxs, state));
    }

    _init_sink_buffer();
    return Status::OK();
}

void ExchangeSinkOperatorX::_init_sink_buffer() {
    std::vector<InstanceLoId> ins_ids;
    for (auto fragment_instance_id : _fragment_instance_ids) {
        ins_ids.push_back(fragment_instance_id.lo);
    }
    _sink_buffer = _create_buffer(_state, ins_ids);
}

template <typename ChannelPtrType>
Status ExchangeSinkOperatorX::_handle_eof_channel(RuntimeState* state, ChannelPtrType channel,
                                                  Status st) {
    channel->set_receiver_eof(st);
    // Chanel will not send RPC to the downstream when eof, so close chanel by OK status.
    return channel->close(state);
}

Status ExchangeSinkOperatorX::sink_impl(RuntimeState* state, Block* block, bool eos) {
    auto& local_state = get_local_state(state);
    COUNTER_UPDATE(local_state.rows_input_counter(),
                   (int64_t)block->rows()); // for auto-partition, may decease when do_partitioning
    SCOPED_TIMER(local_state.exec_time_counter());
    bool all_receiver_eof = true;
    for (auto& channel : local_state.channels) {
        if (!channel->is_receiver_eof()) {
            all_receiver_eof = false;
            break;
        }
    }
    if (all_receiver_eof) {
        return Status::EndOfFile("all data stream channels EOF");
    }

    if (local_state.low_memory_mode()) {
        set_low_memory_mode(state);
    }

    if (block->empty() && !eos) {
        return Status::OK();
    }

    auto get_serializer_mem_bytes = [&local_state]() -> int64_t {
        int64_t mem_usage = local_state._serializer.mem_usage();
        for (auto& channel : local_state.channels) {
            mem_usage += channel->mem_usage();
        }
        return mem_usage;
    };

    int64_t before_serializer_mem_bytes = get_serializer_mem_bytes();

    auto send_to_current_channel = [&]() -> Status {
        // 1. select channel
        auto& current_channel = local_state.channels[local_state.current_channel_idx];
        if (!current_channel->is_receiver_eof()) {
            // 2. serialize, send and rollover block
            if (current_channel->is_local()) {
                auto status = current_channel->send_local_block(block, eos, true);
                HANDLE_CHANNEL_STATUS(state, current_channel, status);
            } else {
                auto pblock = std::make_unique<PBlock>();
                if (!block->empty()) {
                    RETURN_IF_ERROR(local_state._serializer.serialize_block(block, pblock.get()));
                }
                auto status = current_channel->send_remote_block(std::move(pblock), eos);
                HANDLE_CHANNEL_STATUS(state, current_channel, status);
            }
        }
        return Status::OK();
    };

    if (_part_type == TPartitionType::UNPARTITIONED) {
        // 1. serialize depends on it is not local exchange
        // 2. send block
        // 3. rollover block
        if (local_state._only_local_exchange) {
            Status status;
            size_t idx = 0;
            for (auto& channel : local_state.channels) {
                if (!channel->is_receiver_eof()) {
                    // If this channel is the last, we can move this block to downstream pipeline.
                    // Otherwise, this block also need to be broadcasted to other channels so should be copied.
                    DCHECK_GE(local_state._last_local_channel_idx, 0);
                    status = channel->send_local_block(block, eos,
                                                       idx == local_state._last_local_channel_idx);
                    HANDLE_CHANNEL_STATUS(state, channel, status);
                }
                idx++;
            }
        } else {
            auto block_holder = BroadcastPBlockHolder::create_shared();
            {
                bool serialized = false;
                RETURN_IF_ERROR(local_state._serializer.next_serialized_block(
                        block, block_holder->get_block(), local_state._rpc_channels_num,
                        &serialized, eos));
                if (serialized) {
                    auto cur_block = local_state._serializer.get_block()->to_block();
                    if (!cur_block.empty()) {
                        DCHECK(eos || local_state._serializer.is_local()) << debug_string(state, 0);
                        RETURN_IF_ERROR(local_state._serializer.serialize_block(
                                &cur_block, block_holder->get_block(),
                                local_state._rpc_channels_num));
                    } else {
                        block_holder->reset_block();
                    }

                    RETURN_IF_ERROR(block_holder->prepare_serialized_block(
                            local_state._sink_buffer->send_multi_blocks(),
                            local_state._rpc_channels_num));
                    local_state._broadcast_pb_mem_limiter->acquire(*block_holder);

                    size_t idx = 0;
                    bool moved = false;
                    for (auto& channel : local_state.channels) {
                        if (!channel->is_receiver_eof()) {
                            Status status;
                            if (channel->is_local()) {
                                // If this channel is the last, we can move this block to downstream pipeline.
                                // Otherwise, this block also need to be broadcasted to other channels so should be copied.
                                DCHECK_GE(local_state._last_local_channel_idx, 0);
                                status = channel->send_local_block(
                                        &cur_block, eos,
                                        idx == local_state._last_local_channel_idx);
                                moved = idx == local_state._last_local_channel_idx;
                            } else {
                                status = channel->send_broadcast_block(block_holder, eos);
                            }
                            HANDLE_CHANNEL_STATUS(state, channel, status);
                        }
                        idx++;
                    }
                    if (moved || state->low_memory_mode()) {
                        local_state._serializer.reset_block();
                    } else {
                        cur_block.clear_column_data();
                        local_state._serializer.get_block()->set_mutable_columns(
                                std::move(cur_block).mutate_columns());
                    }
                }
            }
        }
    } else if (auto& random = local_state._random_local) {
        do {
            local_state.current_channel_idx = random->select_channel();
            RETURN_IF_ERROR(send_to_current_channel());
            if (!local_state.channels[local_state.current_channel_idx]->is_receiver_eof()) {
                // The common close loop sends EOS to all remaining channels.
                // The final block needs no queue for a subsequent write.
                if (!eos) {
                    random->advance();
                }
                break;
            }
            // A local receiver that returns EOF did not accept the block.
            // Try the same block, including its EOS flag, on another live channel.
        } while (random->retire_channel());
    } else if (_part_type == TPartitionType::RANDOM) {
        if (!local_state.local_channel_ids.empty()) {
            const auto& ids = local_state.local_channel_ids;
            // Find the first channel ID >= current_channel_idx
            auto it = std::ranges::lower_bound(ids, local_state.current_channel_idx);
            if (it != ids.end()) {
                local_state.current_channel_idx = *it;
            } else {
                // All IDs are < current_channel_idx; wrap around to the first one
                local_state.current_channel_idx = ids[0];
            }
        }
        RETURN_IF_ERROR(send_to_current_channel());
        local_state.current_channel_idx =
                (local_state.current_channel_idx + 1) % local_state.channels.size();
    } else if (_part_type == TPartitionType::HASH_PARTITIONED ||
               _part_type == TPartitionType::BUCKET_SHFFULE_HASH_PARTITIONED ||
               _part_type == TPartitionType::OLAP_TABLE_SINK_HASH_PARTITIONED ||
               _part_type == TPartitionType::HIVE_TABLE_SINK_HASH_PARTITIONED ||
               _part_type == TPartitionType::EXTERNAL_TABLE_SINK_HASH_PARTITIONED ||
               _part_type == TPartitionType::MERGE_PARTITIONED) {
        RETURN_IF_ERROR(local_state._writer->write(state, block, eos));
    } else if (_part_type == TPartitionType::HIVE_TABLE_SINK_UNPARTITIONED ||
               _part_type == TPartitionType::EXTERNAL_TABLE_SINK_UNPARTITIONED) {
        // Control the number of channels according to the flow, thereby controlling the number of table sink writers.
        const auto block_bytes = block->bytes();
        RETURN_IF_ERROR(send_to_current_channel());
        const auto writer_count = _update_writer_scaling(block_bytes, local_state.channels.size());
        local_state.current_channel_idx = (local_state.current_channel_idx + 1) % writer_count;
    } else {
        // Range partition
        // 1. calculate range
        // 2. dispatch rows to channel
    }

    int64_t after_serializer_mem_bytes = get_serializer_mem_bytes();

    int64_t delta_mem_bytes = after_serializer_mem_bytes - before_serializer_mem_bytes;
    COUNTER_UPDATE(local_state.memory_used_counter(), delta_mem_bytes);

    Status final_st = Status::OK();
    if (eos) {
        COUNTER_UPDATE(local_state.memory_used_counter(), -after_serializer_mem_bytes);
        local_state._serializer.reset_block();
        for (auto& channel : local_state.channels) {
            Status st = channel->close(state);
            /**
             * Consider this case below:
             *
             *                 +--- Channel0 (Running)
             *                 |
             * ExchangeSink ---+--- Channel1 (EOF)
             *                 |
             *                 +--- Channel2 (Running)
             *
             * Channel1 is EOF now and return `END_OF_FILE` here. However, Channel0 and Channel2
             * still need new data. If ExchangeSink returns EOF, downstream tasks will no longer receive
             * blocks including EOS signal. So we must ensure to return EOF iff all channels are EOF.
             */
            if (!st.ok() && !st.is<ErrorCode::END_OF_FILE>() && final_st.ok()) {
                final_st = st;
            }
        }
    }
    return final_st;
}

size_t ExchangeSinkOperatorX::_update_writer_scaling(size_t block_bytes, size_t max_writer_count) {
    LockGuard lock(_writer_scaling_mutex);
    _data_processed += block_bytes;
    if (_writer_count < max_writer_count &&
        _data_processed >=
                _writer_count *
                        config::table_sink_non_partition_write_scaling_data_processed_threshold) {
        ++_writer_count;
    }
    return _writer_count;
}

void ExchangeSinkLocalState::register_channels(ExchangeSinkBuffer* buffer) {
    for (auto& channel : channels) {
        channel->set_exchange_buffer(buffer);
    }
}

std::string ExchangeSinkLocalState::debug_string(int indentation_level) const {
    fmt::memory_buffer debug_string_buffer;
    fmt::format_to(debug_string_buffer, "{}", Base::debug_string(indentation_level));
    if (_sink_buffer) {
        fmt::format_to(debug_string_buffer,
                       ", Sink Buffer: (_is_finishing = {}, blocks in queue: {}, queue capacity: "
                       "{}, queue dep: {}), _reach_limit: {}, working channels: {}, total "
                       "channels: {}, remote channels: {}, each queue size: {}",
                       _sink_buffer->_is_failed.load(), _sink_buffer->_total_queue_size,
                       _sink_buffer->_queue_capacity, (void*)_queue_dependency.get(),
                       _reach_limit.load(), _working_channels_count.load(), channels.size(),
                       _rpc_channels_num, _sink_buffer->debug_each_instance_queue_size());
    }
    return fmt::to_string(debug_string_buffer);
}

Status ExchangeSinkLocalState::close(RuntimeState* state, Status exec_status) {
    if (_closed) {
        return Status::OK();
    }
    SCOPED_TIMER(exec_time_counter());
    if (_partitioner) {
        RETURN_IF_ERROR(_partitioner->close(state));
    }
    SCOPED_TIMER(_close_timer);
    if (_queue_dependency) {
        COUNTER_UPDATE(_wait_queue_timer, _queue_dependency->watcher_elapse_time());
    }

    COUNTER_SET(_wait_for_finish_dependency_timer, _finish_dependency->watcher_elapse_time());
    for (size_t i = 0; i < _local_channels_dependency.size(); i++) {
        COUNTER_UPDATE(_wait_channel_timer[i],
                       _local_channels_dependency[i]->watcher_elapse_time());
    }
    if (_sink_buffer) {
        _sink_buffer->update_profile(custom_profile());
        _sink_buffer->close();
    }
    return Base::close(state, exec_status);
}

std::shared_ptr<ExchangeSinkBuffer> ExchangeSinkOperatorX::_create_buffer(
        RuntimeState* state, const std::vector<InstanceLoId>& sender_ins_ids) {
    PUniqueId id;
    id.set_hi(_state->query_id().hi);
    id.set_lo(_state->query_id().lo);
    auto sink_buffer = std::make_unique<ExchangeSinkBuffer>(id, _dest_node_id, _node_id, state,
                                                            sender_ins_ids);
    for (const auto& _dest : _dests) {
        sink_buffer->construct_request(_dest.fragment_instance_id);
    }
    return sink_buffer;
}

// For a normal shuffle scenario, if the concurrency is n,
// there can be up to n * n RPCs in the current fragment.
// Therefore, a shared sink buffer is used here to limit the number of concurrent RPCs.
// (Note: This does not reduce the total number of RPCs.)
// In a merge sort scenario, there are only n RPCs, so a shared sink buffer is not needed.
std::shared_ptr<ExchangeSinkBuffer> ExchangeSinkOperatorX::get_sink_buffer(
        RuntimeState* state, InstanceLoId sender_ins_id) {
    // When the child is SortSourceOperatorX or LocalExchangeSourceOperatorX,
    // it is an order-by scenario.
    // In this case, there is only one target instance, and no n * n RPC concurrency will occur.
    // Therefore, sharing a sink buffer is not necessary.
    if (_dest_is_merge) {
        return _create_buffer(state, {sender_ins_id});
    }
    if (_state->enable_shared_exchange_sink_buffer()) {
        return _sink_buffer;
    }
    return _create_buffer(state, {sender_ins_id});
}
} // namespace doris
