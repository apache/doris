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

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <functional>
#include <memory>
#include <mutex>
#include <optional>

#include "common/status.h"
#include "storage/index/inverted/snii/bkd/bkd_reader.h"

// What one opened SNII BKD logical index amounts to, and therefore what the
// searcher cache holds on to.
//
// The BkdReader alone is not enough: the null bitmap is a THIRD sub-file of the
// same blob entry, and re-resolving the container directory to find it on every
// read_null_bitmap would undo the point of caching. Its extent is 16 bytes of
// metadata, so it rides along.
namespace doris::snii::bkd {

// Lets the opens and cache hits of one index check its bkd_data one at a time, and remembers a
// pass. A caller that arrives during another caller's check waits for it, then returns OK if it
// passed and its status if it found the file corrupted. Any other result belongs to the query that
// got it, such as its cancel reason, so a waiter then checks bkd_data itself. A failure is not
// remembered: a caller that arrives after a check ended checks again.
//
// Example: opens A, B and C of one index arrive together. A checks while B and C wait. If A's query
// is cancelled, A returns its cancel reason, B checks bkd_data, and C takes B's pass.
class BkdDataCheck {
public:
    bool passed() const { return _passed.load(std::memory_order_acquire); }

    // Records a pass of the same file seen through another BkdDataCheck, before this one is shared.
    void mark_passed() { _passed.store(true, std::memory_order_release); }

    // Runs `check` unless bkd_data passed already. While another caller's check runs, calls `stop`
    // when it starts waiting and again every few milliseconds, and returns the first non-OK status
    // `stop` gives, such as the cancel reason of the caller's query.
    Status run(const std::function<Status()>& check, const std::function<Status()>& stop) {
        std::unique_lock lock(_mutex);
        while (!passed()) {
            if (!_running) {
                _running = true;
                lock.unlock();
                Status status;
                try {
                    status = check();
                } catch (...) {
                    // A check that throws, such as at a memory limit, ends without an answer, so a
                    // waiter checks bkd_data instead of waiting forever.
                    _end_check(Status::Error<ErrorCode::INTERNAL_ERROR, false>(
                            "the bkd_data check threw"));
                    throw;
                }
                _end_check(status);
                return status;
            }
            const uint64_t waited_for = _ended_checks;
            while (_ended_checks == waited_for) {
                lock.unlock();
                RETURN_IF_ERROR(stop());
                lock.lock();
                _ended.wait_for(lock, kStopPollInterval,
                                [&] { return _ended_checks != waited_for; });
            }
            if (!_failure.ok()) {
                return _failure;
            }
        }
        return Status::OK();
    }

private:
    static constexpr std::chrono::milliseconds kStopPollInterval {10};

    // OK is a pass, and INVERTED_INDEX_FILE_CORRUPTED is the answer of the waiters too. Any other
    // status gives them no answer.
    void _end_check(const Status& status) {
        std::scoped_lock guard(_mutex);
        _running = false;
        ++_ended_checks;
        if (status.ok()) {
            _passed.store(true, std::memory_order_release);
        }
        _failure = status.is<ErrorCode::INVERTED_INDEX_FILE_CORRUPTED>() ? status : Status::OK();
        _ended.notify_all();
    }

    std::atomic<bool> _passed {false};
    std::mutex _mutex;
    std::condition_variable _ended;
    // The fields below are guarded by _mutex.
    bool _running = false;
    uint64_t _ended_checks = 0;
    // The status of the check that ended last if it found the file corrupted, OK otherwise.
    Status _failure;
};

struct BkdSearcher {
    std::unique_ptr<BkdReader> reader;
    // Extent of the bkd_nulls sub-file inside the container. Every SNII BKD index
    // has one, even when the column has no NULL row.
    uint64_t null_bitmap_offset = 0;
    uint64_t null_bitmap_length = 0;
    // The container directory's crc32c of bkd_data, absent when the index has no bkd_data.
    std::optional<uint32_t> data_crc32c;
    // Passed once bkd_data passed that check. A searcher cached while the check was skipped checks
    // bkd_data at its first use after snii_bkd_data_crc_check_max_bytes covers it.
    BkdDataCheck data_check;

    // Real resident cost, for the searcher cache's accounting. The null extent
    // is not counted because its bytes are not held here.
    size_t memory_usage() const {
        return sizeof(*this) + (reader != nullptr ? reader->memory_usage() : 0);
    }
};

} // namespace doris::snii::bkd
