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

// How a caller's check of bkd_data reads a file cache block that is not cached, and the passes of
// other checks that let the caller skip its own. Each way of reading is one bit of a set of passes.
struct BkdDataCheckPolicy {
    // Through the cache, which then holds the copy the check read.
    static constexpr uint8_t kReadsThroughCache = 1;
    // From remote storage without writing the cache.
    static constexpr uint8_t kReadsRemoteOnly = 2;
    static constexpr uint8_t kAnyPass = kReadsThroughCache | kReadsRemoteOnly;

    uint8_t reads = kReadsThroughCache;
    // Always includes `reads`.
    uint8_t accepted = kReadsThroughCache;
};

// Lets the opens and cache hits of one index check its bkd_data one at a time, and remembers a
// pass. A caller that arrives during another caller's check waits for it, then returns OK if it
// passed and its status if the checksum did not match. Any other result belongs to the query that
// got it, also a cancel reason with the code of a mismatch. If that check stopped for its own
// query, such as on a cancel, or threw, the next waiter checks bkd_data and the others wait for
// it. After any other failure, such as a failed read, every waiter checks bkd_data itself at the
// same time, through its own query's I/O policy, so a slow failure is not repeated one waiter
// after another. Each waiter acts on how the check it waited for ended, even if a later check
// ended before the waiter woke. A failure is not remembered: a caller that arrives after a check
// ended checks again.
//
// A pass also records how its check read the file cache blocks that were not cached, which decides
// the callers it covers. A caller that waited for a pass it cannot take checks bkd_data next, as a
// caller arriving after that check would.
//
// Example: opens A, B and C of one index arrive together. A checks while B and C wait. If A's query
// is cancelled, A returns its cancel reason, B checks bkd_data, and C takes B's pass. If A's read
// fails instead, B and C check bkd_data at the same time. If A reads remote-only and passes, B, a
// query that may read a peer's cache, checks bkd_data next, and C, another remote-only query, takes
// A's pass.
class BkdDataCheck {
public:
    // Checks bkd_data once, and sets `*stopped` if it stopped early for its caller's query, as
    // `stop` would.
    using Check = std::function<Status(bool* stopped)>;
    using Policy = BkdDataCheckPolicy;

    // Whether a pass lets a caller with `policy` skip its check.
    bool passed(const Policy& policy = {}) const {
        return (_passes.load(std::memory_order_acquire) & policy.accepted) != 0;
    }

    // The passes recorded so far, as a set of the ways of reading above.
    uint8_t passes() const { return _passes.load(std::memory_order_acquire); }

    // Records passes of the same file seen through another BkdDataCheck, before this one is shared.
    void mark_passed(uint8_t passes) { _passes.fetch_or(passes, std::memory_order_release); }

    // Runs `check` unless a pass lets this caller skip it. While another caller's check runs, calls
    // `stop` when it starts waiting, then every few milliseconds and once more when that check ends,
    // and returns the first non-OK status it gives, such as the cancel reason of the caller's query.
    Status run(const Check& check, const std::function<Status()>& stop, const Policy& policy = {}) {
        DCHECK((policy.accepted & policy.reads) != 0);
        std::unique_lock lock(_mutex);
        while (!passed(policy)) {
            if (_running == nullptr) {
                auto attempt = std::make_shared<Attempt>();
                _running = attempt;
                lock.unlock();
                bool stopped = false;
                Status status;
                try {
                    status = check(&stopped);
                } catch (...) {
                    // A check that throws, such as at a memory limit, ends without an answer, so a
                    // waiter checks bkd_data instead of waiting forever. Ending it allocates
                    // nothing, so a second allocation failure cannot leave it running for good.
                    _end_check(attempt.get(), /*answer=*/nullptr, policy.reads);
                    throw;
                }
                _end_check(attempt.get(), stopped ? nullptr : &status, policy.reads);
                return status;
            }
            // Keeps the check this caller waits for: how it ended decides what this caller does,
            // even if a later check has also ended by the time this caller wakes.
            const std::shared_ptr<Attempt> attempt = _running;
            for (bool ended = false; !ended;) {
                ended = attempt->ended;
                lock.unlock();
                // Also polled after the check ended: a query cancelled while this caller slept
                // returns its cancel reason instead of going on to read leaves after a pass.
                RETURN_IF_ERROR(stop());
                lock.lock();
                if (!ended) {
                    _ended.wait_for(lock, kStopPollInterval, [&] { return attempt->ended; });
                }
            }
            if (!attempt->mismatch.ok()) {
                return attempt->mismatch;
            }
            if (attempt->waiters_check_at_once) {
                lock.unlock();
                return _check_without_waiting(check, policy.reads);
            }
            // A pass this caller cannot take, such as a remote-only pass for a query that may read
            // a peer's cache, leaves passed(policy) false, so the loop has this caller check next.
        }
        return Status::OK();
    }

private:
    static constexpr std::chrono::milliseconds kStopPollInterval {10};

    // One check of bkd_data and how it ended. Its fields are guarded by _mutex.
    struct Attempt {
        bool ended = false;
        // The status of the check if its checksum did not match, OK otherwise.
        Status mismatch;
        // Whether the callers that waited for this check check bkd_data at the same time.
        bool waiters_check_at_once = false;
    };

    // Checks bkd_data beside the other waiters released by the same failure, and remembers a pass
    // made with `reads`.
    Status _check_without_waiting(const Check& check, uint8_t reads) {
        bool stopped = false;
        Status status = check(&stopped);
        if (status.ok()) {
            _passes.fetch_or(reads, std::memory_order_release);
        }
        return status;
    }

    // `answer` is the status of the check, or null if the check stopped for its own query or threw.
    // OK is a pass, and INVERTED_INDEX_FILE_CORRUPTED is a checksum mismatch, the answer of the
    // waiters too. A stopped check gives no answer even with that code: a query cancelled because
    // another of its indexes is corrupt must not fail the waiters on this healthy one. Without an
    // answer one waiter checks bkd_data, and after any other failure they all do. A pass is
    // recorded with `reads`, how the check read.
    void _end_check(Attempt* attempt, const Status* answer, uint8_t reads) {
        std::scoped_lock guard(_mutex);
        // DORIS_CHECK's streaming failure branch deliberately expands to an unbraced else.
        // NOLINTNEXTLINE(readability-inconsistent-ifelse-braces)
        DORIS_CHECK(_running.get() == attempt);
        _running.reset();
        // Ended before the copy of a mismatch, which allocates, so the waiters go on even if it
        // throws.
        attempt->ended = true;
        if (answer != nullptr) {
            if (answer->ok()) {
                _passes.fetch_or(reads, std::memory_order_release);
            } else if (answer->is<ErrorCode::INVERTED_INDEX_FILE_CORRUPTED>()) {
                attempt->mismatch = *answer;
            } else {
                attempt->waiters_check_at_once = true;
            }
        }
        _ended.notify_all();
    }

    // The ways of reading of the checks that passed.
    std::atomic<uint8_t> _passes {0};
    std::mutex _mutex;
    std::condition_variable _ended;
    // The check running now, null when none runs. Guarded by _mutex.
    std::shared_ptr<Attempt> _running;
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
