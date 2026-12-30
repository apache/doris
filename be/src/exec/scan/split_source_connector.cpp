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

#include "exec/scan/split_source_connector.h"

#include <gen_cpp/Status_types.h>

#include "core/allocator.h"
#include "runtime/exec_env.h"
#include "runtime/query_context.h"

namespace doris {

Status SplitSourceConnector::get_next_split(bool* has_next, FileScanSplit* split,
                                            const std::atomic_bool* scanner_stop) {
    DORIS_CHECK(has_next != nullptr);
    DORIS_CHECK(split != nullptr);
    std::unique_lock lock(_split_lock);
    while (true) {
        *has_next = false;
        if (_stopped) {
            return Status::OK();
        }
        if (!_generated_splits.empty()) {
            *split = std::move(_generated_splits.front());
            _generated_splits.pop_front();
            *has_next = true;
            return Status::OK();
        }
        if (_source_exhausted) {
            if (_active_source_splits.empty()) {
                return Status::OK();
            }
            _split_ready.wait(lock);
            continue;
        }
        if (_source_claim_in_progress) {
            _split_ready.wait(lock);
            continue;
        }

        FileScanSplit source;
        bool has_source = false;
        // Record the in-flight claim before dropping the queue lock, so another scanner cannot
        // report raw EOS before this claim becomes an active source. The potentially blocking
        // remote RPC must not hold the queue lock because a footer producer may publish children
        // while that fetch is in flight.
        _source_claim_in_progress = true;
        lock.unlock();
        Status source_status;
        try {
            source_status = get_next(&has_source, &source,
                                     scanner_stop == nullptr ? &_stopped : scanner_stop);
        } catch (...) {
            // A failed allocation during batch accounting must also release waiting scanners.
            lock.lock();
            _source_claim_in_progress = false;
            _split_ready.notify_all();
            throw;
        }
        lock.lock();
        _source_claim_in_progress = false;
        if (source_status.ok() && !has_source) {
            // Both local exhaustion and an empty final remote batch are terminal. Remember EOS so
            // parent waiters do not wake each other into repeated empty source fetches.
            _source_exhausted = true;
        }
        _split_ready.notify_all();
        RETURN_IF_ERROR(source_status);
        if (_stopped) {
            return Status::OK();
        }
        if (has_source) {
            // A scanner reuses its output envelope across files. Reset child-only shared range and
            // context state before installing a raw FE range, or materialization can read the
            // previous child's file instead of this source.
            *split = std::move(source);
            split->is_source_split = true;
            split->source_split_id = _next_source_split_id++;
            split->source_progress = std::make_shared<SourceSplitProgress>();
            _active_source_splits.insert(split->source_split_id);
            *has_next = true;
            return Status::OK();
        }
        // A footer producer can publish children while the final remote fetch runs without the
        // queue lock. Re-enter the queue checks before deciding EOS so the fetching scanner can
        // claim those children even when no third scanner is waiting to be notified.
    }
}

Status SplitSourceConnector::finish_source_split(const FileScanSplit& source_split,
                                                 std::vector<FileScanSplit> generated_splits) {
    if (!source_split.is_source_split || source_split.source_split_id == 0) {
        return Status::InvalidArgument("Only an active source split can publish generated splits");
    }
    {
        std::scoped_lock lock(_split_lock);
        if (_active_source_splits.erase(source_split.source_split_id) != 1) {
            return Status::InvalidArgument("Source split {} is not active",
                                           source_split.source_split_id);
        }
        if (!_stopped) {
            if (!generated_splits.empty()) {
                DORIS_CHECK(source_split.source_progress != nullptr);
                source_split.source_progress->reset_for_children(generated_splits.size());
            }
            for (auto& split : generated_splits) {
                split.is_source_split = false;
                split.source_split_id = 0;
                split.source_progress = source_split.source_progress;
                _generated_splits.push_back(std::move(split));
            }
        }
    }
    _split_ready.notify_all();
    return Status::OK();
}

void SplitSourceConnector::stop() {
    {
        std::scoped_lock lock(_split_lock);
        _stopped = true;
        // Cancellation must release queued descriptors and footer contexts immediately; source
        // producers finishing later will only retire their reservation without publishing work.
        _generated_splits.clear();
    }
    discard_pending();
    _split_ready.notify_all();
}

Status LocalSplitSourceConnector::get_next(bool* has_next, FileScanSplit* split,
                                           const std::atomic_bool* /*scanner_stop*/) {
    std::lock_guard<std::mutex> l(_range_lock);
    *has_next = false;
    if (_scan_index < _scan_ranges.size()) {
        auto& ranges = _scan_ranges[_scan_index].scan_range.ext_scan_range.file_scan_range.ranges;
        if (_range_index < ranges.size()) {
            *has_next = true;
            split->range = std::move(ranges[_range_index++]);
            if (_range_index == ranges.size()) {
                _scan_index++;
                _range_index = 0;
            }
        }
    }
    return Status::OK();
}

Status RemoteSplitSourceConnector::get_next(bool* has_next, FileScanSplit* split,
                                            const std::atomic_bool* scanner_stop) {
    std::lock_guard<std::mutex> l(_range_lock);
    *has_next = false;
    // Serialize fetches, but allow stop() to drop the queue without waiting on an RPC.
    std::unique_lock pending_lock(_pending_lock);
    if (is_stopped()) {
        return Status::OK();
    }
    if (_pending.empty() && !_last_batch) {
        pending_lock.unlock();
        std::deque<FileScanSplit> pending;
        RETURN_IF_ERROR(_fetch_batch(scanner_stop, &pending));
        pending_lock.lock();
        if (is_stopped()) {
            return Status::OK();
        }
        _pending.swap(pending);
    }
    if (!_pending.empty()) {
        *has_next = true;
        *split = std::move(_pending.front());
        _pending.pop_front();
    }
    return Status::OK();
}

Status RemoteSplitSourceConnector::_fetch_batch(const std::atomic_bool* scanner_stop,
                                                std::deque<FileScanSplit>* pending) {
    SCOPED_TIMER(_get_split_timer);
    TFetchSplitBatchRequest request;
    request.__set_split_source_id(_split_source_id);
    request.__set_max_num_splits(config::remote_split_source_batch_size);
    TFetchSplitBatchResult result;
    do {
        RETURN_IF_CANCELLED(_state);
        // A local LIMIT stops this scanner without cancelling the query. Do not keep a scan
        // worker in the retry loop while another branch of the same query remains active.
        if (is_stopped() || scanner_stop->load(std::memory_order_acquire)) {
            return Status::OK();
        }
        // A locally stopped source need not have a coordinator context yet. Bind the FE
        // incarnation only after cancellation/stop checks, when a remote fetch is required.
        auto* query_ctx = _state->get_query_ctx();
        request.__set_fe_process_uuid(query_ctx->get_fe_process_uuid());
        Status coord_status;
        // Each FE call is bounded by the split-fetch wait interval. Release the client between
        // retries so a slow listing does not reserve a connection for the whole query.
        FrontendServiceConnection coord(_state->exec_env()->frontend_client_cache(),
                                        query_ctx->coord_addr, 0, &coord_status, 3,
                                        query_ctx->get_fe_process_uuid());
        RETURN_IF_ERROR(coord_status);
        try {
            coord->fetchSplitBatch(result, request);
            if (result.__isset.status && result.status.status_code == TStatusCode::INCOMPLETE) {
                // One Hive partition may have supplied the first range while another is still
                // listing files. FE's bounded wait is not EOF or a query failure in that case.
                continue;
            }
            if (result.__isset.status && result.status.status_code != TStatusCode::OK) {
                return Status::IOError<false>("Failed to get batch of split source: {}",
                                              result.status.error_msgs.empty()
                                                      ? "unknown error"
                                                      : result.status.error_msgs[0]);
            }
        } catch (std::exception& e) {
            // fetchSplitBatch consumes a queue; replay is unsafe after an ambiguous failure.
            // Closing the stream also prevents a late reply from being read by another query.
            coord.discard();
            return Status::IOError<false>("Failed to get batch of split source: {}", e.what());
        }
        break;
    } while (true);
    _last_batch = result.splits.empty();
    if (_last_batch) {
        return Status::OK();
    }
    // The deque bypasses DorisVector's process check. Check the whole queue before
    // publishing any split. Nested buffers move from the RPC result and are not new storage.
    size_t range_count = 0;
    for (const auto& location : result.splits) {
        range_count += location.scan_range.ext_scan_range.file_scan_range.ranges.size();
    }
    if (range_count == 0) {
        return Status::IOError("Remote split batch contains no file ranges");
    }
    std::string error;
    if (Allocator<false>().sys_memory_exceed(range_count * sizeof(FileScanSplit), &error)) {
        return Status::MemoryLimitExceeded("{}", error);
    }
    // Remote concurrency is chosen from _num_splits before fetching. Flatten in FE order
    // and move each descriptor once instead of cloning a potentially large singleton.
    for (auto& location : result.splits) {
        for (auto& range : location.scan_range.ext_scan_range.file_scan_range.ranges) {
            auto& next = pending->emplace_back();
            RETURN_IF_ERROR(SplitPayloadCharge::acquire(range, _state->query_mem_tracker(),
                                                        &next.payload_charge));
            next.range = std::move(range);
        }
    }
    return Status::OK();
}

} // namespace doris
