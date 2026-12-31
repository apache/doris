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
#include <condition_variable>
#include <cstdint>
#include <deque>
#include <memory>
#include <mutex>
#include <unordered_set>
#include <vector>

#include "common/status.h"
#include "runtime/scan_split.h"

namespace doris {

class Dependency;
class RuntimeState;

// Shared by the scanners of one scan local state. Generation runs outside the
// queue lock so a scanner can publish children while a remote fetch is in flight.
class SplitSource {
public:
    virtual ~SplitSource() = default;

    // File sources are ready on construction. A source with asynchronous
    // preparation exposes its dependency and publishes open_status before
    // making the dependency ready.
    virtual Status open(RuntimeState* /*state*/) { return Status::OK(); }
    virtual Dependency* open_dependency() const { return nullptr; }
    virtual Status open_status() const { return Status::OK(); }
    virtual Status close() { return Status::OK(); }

    virtual int num_scan_ranges() const = 0;

    // On success has_next=true transfers one split to the caller. Normal EOS
    // requires an empty queue and no possible producers. stop() wakes all waiters.
    Status get_next_split(ScanSplitSPtr* split, bool* has_next,
                          const std::atomic_bool* scanner_stop = nullptr);

    // Retire a claimed source exactly once. An empty list means the caller
    // kept its reader or pruned the range. Children cannot be refined again.
    Status finish_source_split(const ScanSplitSPtr& source_split,
                               std::vector<ScanSplitSPtr> generated_splits);

    void stop();
    bool is_stopped() const { return _stopped.load(std::memory_order_acquire); }

protected:
    // An empty batch with eos=false skips a pruned range. A final batch may
    // contain work. Mark only splits that need a scanner's refinement decision
    // as is_source_split, so ordinary batches need no finish_source_split call.
    virtual Status _generate_splits(std::vector<ScanSplitSPtr>* splits, bool* eos,
                                    const std::atomic_bool* scanner_stop) = 0;

private:
    // Protects the queue, reservations and generation state. Never held across I/O.
    std::mutex _split_lock;
    std::condition_variable _split_ready;
    std::deque<ScanSplitSPtr> _generated_splits;
    // IDs are local to this source. Check object identity on retirement so
    // split 1 from a different scan cannot retire this scan's split 1.
    std::unordered_set<ScanSplitSPtr> _active_source_splits;
    AtomicStatus _generation_status;
    uint64_t _next_source_split_id = 1;
    bool _generating = false;
    bool _source_exhausted = false;
    std::atomic_bool _stopped {false};
};

using SplitSourceSPtr = std::shared_ptr<SplitSource>;

} // namespace doris
