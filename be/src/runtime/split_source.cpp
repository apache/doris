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

#include "runtime/split_source.h"

#include <chrono>
#include <exception>
#include <utility>

#include "common/check.h"
#include "common/exception.h"
#include "util/defer_op.h"

namespace doris {

#ifdef BE_TEST
bool SplitSource::TEST_wait_for_waiters(int count) {
    std::unique_lock lock(_split_lock);
    return _test_waiter_entered.wait_for(lock, std::chrono::seconds(5),
                                         [&] { return _test_waiters >= count; });
}
#endif

Status SplitSource::get_next_split(ScanSplitSPtr* split, bool* has_next,
                                   const std::atomic_bool* scanner_stop) {
    DORIS_CHECK(has_next != nullptr);
    DORIS_CHECK(split != nullptr);
    *has_next = false;
    split->reset();
    std::unique_lock lock(_split_lock);
    while (!is_stopped() && !(scanner_stop && scanner_stop->load(std::memory_order_acquire))) {
        if (!_generation_status.ok()) {
            return _generation_status.status();
        }
        if (!_generated_splits.empty()) {
            auto& next = _generated_splits.front();
            if (next->is_source_split) {
                next->source_split_id = _next_source_split_id++;
                _active_source_splits.insert(next);
            }
            *split = std::move(next);
            _generated_splits.pop_front();
            *has_next = true;
            return Status::OK();
        }
        if (_source_exhausted && _active_source_splits.empty()) {
            return Status::OK();
        }
        if (_source_exhausted || _generating) {
#ifdef BE_TEST
            ++_test_waiters;
            _test_waiter_entered.notify_all();
            Defer leave_wait([&] { --_test_waiters; });
#endif
            _split_ready.wait(lock);
            continue;
        }

        // Serialize generation, but allow other scanners to consume children of
        // earlier ranges while this call waits for the next batch.
        _generating = true;
        lock.unlock();
        std::vector<ScanSplitSPtr> batch;
        bool eos = false;
        auto status =
                _generate_splits_with_status(&batch, &eos, scanner_stop ? scanner_stop : &_stopped);
        lock.lock();
        if (status.ok() && !is_stopped()) {
            status = _publish_splits(std::move(batch), eos);
        }
        _generation_status.update(status);
        _generating = false;
        _split_ready.notify_all();
        if (!status.ok()) {
            return status;
        }
        // Even when generation returned EOS, a scanner may have published
        // children while the lock was released. Check the queue first.
    }
    return Status::OK();
}

Status SplitSource::_generate_splits_with_status(std::vector<ScanSplitSPtr>* splits, bool* eos,
                                                 const std::atomic_bool* scanner_stop) {
    Status status;
    try {
        ASSIGN_STATUS_IF_CATCH_EXCEPTION(status = _generate_splits(splits, eos, scanner_stop),
                                         status);
    } catch (const std::exception& e) {
        return Status::InternalError("Catch std::exception: {}", e.what());
    }
    return status;
}

Status SplitSource::_publish_splits(std::vector<ScanSplitSPtr> batch, bool eos) {
    // The FE may have consumed the batch already. An allocation failure here
    // must prevent another fetch just like a failure in _generate_splits().
    Status status;
    try {
        ASSIGN_STATUS_IF_CATCH_EXCEPTION(
                {
                    for (auto& item : batch) {
                        DORIS_CHECK(item != nullptr);
                        _generated_splits.emplace_back(std::move(item));
                    }
                    _source_exhausted = eos;
                },
                status);
    } catch (const std::exception& e) {
        return Status::InternalError("Catch std::exception: {}", e.what());
    }
    return status;
}

Status SplitSource::finish_source_split(const ScanSplitSPtr& source_split,
                                        std::vector<ScanSplitSPtr> generated_splits) {
    if (!source_split || !source_split->is_source_split || source_split->source_split_id == 0) {
        return Status::InvalidArgument("Only an active source split can publish generated splits");
    }
    for (const auto& child : generated_splits) {
        if (!child || child == source_split) {
            return Status::InvalidArgument("Expected a distinct child split");
        }
    }
    {
        std::scoped_lock lock(_split_lock);
        if (_active_source_splits.erase(source_split) != 1) {
            return Status::InvalidArgument("Source split {} is not active",
                                           source_split->source_split_id);
        }
        if (!is_stopped()) {
            for (auto& child : generated_splits) {
                child->is_source_split = false;
                child->source_split_id = source_split->source_split_id;
                _generated_splits.emplace_back(std::move(child));
            }
        }
    }
    _split_ready.notify_all();
    return Status::OK();
}

void SplitSource::stop() {
    if (is_stopped()) {
        return;
    }
    std::deque<ScanSplitSPtr> discarded;
    {
        std::scoped_lock lock(_split_lock);
        _stopped.store(true, std::memory_order_release);
        // Drop references to shared metadata outside the queue lock.
        discarded.swap(_generated_splits);
    }
    _split_ready.notify_all();
}

} // namespace doris
