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

// Distributes work among the scanners of one scan local state. Each split has one
// consumer. A ready split can be read immediately. A source split (is_source_split)
// lets its consumer decide whether to replace it with smaller splits before reading.
//
// Consider two scanners sharing one Parquet file.
//   1. A claims the file as a source split and reads its footer.
//   2. B finds no more input. It waits because A may still publish work.
//   3. A calls finish_source_split(file, {group0, group1}). A and B can now
//      each claim a row group through get_next_split().
//   4. Once both groups are claimed, the source can report end of input even
//      while they are being read. The scanners count the file as finished only
//      after both reads complete.
class SplitSource {
public:
    virtual ~SplitSource() = default;

    /// Start preparing this source once for all scanners that share it.
    ///
    /// @param[in] state Borrowed execution state of the scan. An asynchronous
    ///     implementation must finish using it before the state is destroyed.
    /// @return OK if preparation completed synchronously or was successfully
    ///     scheduled. Propagate an immediate error without waiting on a dependency.
    ///
    /// For example, file sources are ready at construction and use this no-op.
    /// A tablet source could schedule metadata reads here and return OK as soon
    /// as the work is accepted, before any RPC completes.
    virtual Status open(RuntimeState* /*state*/) { return Status::OK(); }

    /// Tell the pipeline whether it must wait for preparation after open() succeeds.
    ///
    /// @return A borrowed dependency to wait on, or nullptr if no wait is needed.
    ///     Readiness means preparation finished, including when it failed.
    ///
    /// For example, while tablet metadata is loading, the pipeline can yield the
    /// task on this dependency and use the worker for another task.
    virtual Dependency* open_dependency() const { return nullptr; }

    /// Check the result of preparation before requesting the first split. Call
    /// after open() succeeds and any dependency returned by open_dependency() is
    /// ready. An asynchronous implementation must publish the result before
    /// signaling the dependency on both success and failure.
    ///
    /// @return OK if scanning may begin, or the preparation error to propagate.
    ///     For example, open() may return OK but open_status() may report that
    ///     a metadata RPC timed out. In that case do not call get_next_split().
    virtual Status open_status() const { return Status::OK(); }

    /// Release resources owned by the source after background work and readers
    /// have finished using them. For example, a tablet source could release read
    /// snapshots here even if a LIMIT stopped the scan before all tablets were read.
    ///
    /// @return OK on successful cleanup, or the cleanup error. File sources use
    ///     the default no-op. Calling stop() alone does not perform this cleanup.
    virtual Status close() { return Status::OK(); }

    /// @return The initial range count used to size the scan. Local file sources
    ///     count ranges after grouping. Remote sources use the frontend's estimate.
    ///     FileScanLocalState treats zero as no input.
    ///
    /// For example, one input range may yield eight row-group splits. The count
    /// stays at one as scanners claim those splits. Use get_next_split() to
    /// determine when no more work is available.
    virtual int num_scan_ranges() const = 0;

    /// Claim one split. Concurrent callers consume queued work first. When the
    /// queue is empty, a caller may generate a batch or wait for another producer.
    ///
    /// @param[out] split Required output pointer. The previous value is reset on
    ///     entry. A successful claim gives one scanner responsibility for this
    ///     split even though the descriptor is shared. Null if no split was claimed.
    /// @param[out] has_next Required output pointer. On OK, true means *split is
    ///     ready to process. False means this caller stopped, the source stopped,
    ///     or input is exhausted with no queued work or possible producers left.
    /// @param[in] scanner_stop Optional stop flag for this scanner, borrowed for
    ///     the duration of the call. nullptr disables the per-scanner check.
    ///     Setting this flag alone does not wake waiters. Use stop() to wake all.
    /// @return OK for both a claim and normal termination. A generation failure
    ///     returns the stored error with *has_next=false and *split=nullptr.
    ///     Check the status first so a failed remote fetch cannot look like EOF.
    ///
    /// Keep a claimed source split until finish_source_split() releases it.
    /// For example, a scanner that always reads the original range can do this:
    /// @code
    /// ScanSplitSPtr split;
    /// bool has_next = false;
    /// RETURN_IF_ERROR(source->get_next_split(&split, &has_next, &scanner_stop));
    /// if (!has_next) {
    ///     return Status::OK();
    /// }
    /// if (split->is_source_split) {
    ///     RETURN_IF_ERROR(source->finish_source_split(split, {}));
    /// }
    /// return read_split(split);
    /// @endcode
    Status get_next_split(ScanSplitSPtr* split, bool* has_next,
                          const std::atomic_bool* scanner_stop = nullptr);

    /// Finish deciding whether to subdivide a source split. Call exactly once for
    /// each claimed source split, even after stop(). Reading can continue after
    /// this call. File completion is tracked separately by the scanner.
    ///
    /// @param[in] source_split The same object claimed from this source with
    ///     is_source_split=true. A copy with the same numeric ID is insufficient.
    /// @param[in] generated_splits Replacement work, or an empty vector if the
    ///     caller keeps or skips the original range. Each child must be a distinct,
    ///     non-null object. Initialize shared progress before publishing. The queue
    ///     assigns the parent's ID and clears is_source_split on each child, so
    ///     another scanner can read it immediately without a further finish call.
    /// @return OK when the claim is released. After stop(), the claim is still
    ///     released but children are discarded. InvalidArgument if the parent is
    ///     missing, foreign, already finished or not a source split, or if a
    ///     child is null or aliases the parent.
    ///
    /// For example, finish_source_split(file, {}) lets the caller read the whole
    /// file or skip it after pruning. With finish_source_split(file, {a, b}),
    /// the caller must skip the parent and claim new work to avoid reading twice.
    Status finish_source_split(const ScanSplitSPtr& source_split,
                               std::vector<ScanSplitSPtr> generated_splits);

    /// Stop distributing work to all scanners sharing this source. Repeated calls
    /// are safe. On return, queued work has been discarded and late publications
    /// will be ignored. Wakes waiters without waiting for I/O or closing readers.
    ///
    /// For example, once the scan operator satisfies LIMIT 10, stop() lets a
    /// scanner waiting for more work exit while another finishes a footer read.
    /// A scanner finishing just its own split should instead request another one.
    void stop();

    /// @return True once stop() has been requested for this source. Normal
    ///     exhaustion and a per-scanner stop flag alone leave this false.
    ///
    /// For example, check is_stopped() before retrying a frontend request so
    /// a scan stopped by LIMIT can exit even if the query is still running.
    bool is_stopped() const { return _stopped.load(std::memory_order_acquire); }

#ifdef BE_TEST
    /// Synchronize a test with callers parked in get_next_split(). For example,
    /// wait for three consumers before stopping a source with one fetch in flight.
    /// @param[in] count Minimum number of callers waiting on the queue.
    /// @return True once count callers are waiting, false on timeout.
    bool TEST_wait_for_waiters(int count);
#endif

protected:
    /// Produce one batch for get_next_split(). Only one scanner calls this hook
    /// at a time, outside the queue lock. Other scanners can publish and claim
    /// children during a remote fetch.
    ///
    /// @param[out] splits Initially empty vector. Append non-null descriptors.
    ///     Set is_source_split only when a scanner must decide whether to split
    ///     further, e.g. after reading a footer. Preplanned row ranges can be
    ///     returned directly with is_source_split=false.
    /// @param[out] eos Set true when this hook has no more input after this batch.
    ///     Even then, an earlier source split may still produce children.
    /// @param[in] scanner_stop Non-null flag borrowed for this call. It points to
    ///     the caller's flag when supplied, otherwise to the source's stop flag.
    ///     Check both *scanner_stop and is_stopped() in retry loops. If only this
    ///     scanner stops early, leave *eos=false so another can resume fetching.
    /// @return OK for any valid batch below. The queue converts Doris and standard
    ///     exceptions to Status and remembers the first failure for all scanners.
    ///     For example, an allocation failure after a successful fetch must not
    ///     let a waiter request the next batch. Handle retryable responses such
    ///     as a frontend INCOMPLETE inside this hook.
    ///
    /// The following examples show all four successful outcomes.
    /// @verbatim
    ///   *splits = {}      *eos = false   A range was pruned. Try the next range.
    ///   *splits = {a, b}  *eos = false   More input remains after this batch.
    ///   *splits = {a, b}  *eos = true    Serve both splits without fetching again.
    ///   *splits = {}      *eos = true    Input ended. Check for pending children.
    /// @endverbatim
    virtual Status _generate_splits(std::vector<ScanSplitSPtr>* splits, bool* eos,
                                    const std::atomic_bool* scanner_stop) = 0;

private:
    // Called outside _split_lock. Convert exceptions from the virtual hook to a
    // status that get_next_split() can share with all waiting scanners.
    Status _generate_splits_with_status(std::vector<ScanSplitSPtr>* splits, bool* eos,
                                        const std::atomic_bool* scanner_stop);

    // Called with _split_lock held, before waking consumers.
    Status _publish_splits(std::vector<ScanSplitSPtr> batch, bool eos);

    // Protects the queue, reservations and generation state. Never held across I/O.
    std::mutex _split_lock;
    std::condition_variable _split_ready;
#ifdef BE_TEST
    std::condition_variable _test_waiter_entered;
    int _test_waiters = 0;
#endif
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
