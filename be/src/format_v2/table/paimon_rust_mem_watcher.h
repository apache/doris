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
#include <cstdint>
#include <memory>
#include <mutex>
#include <unordered_map>

#include "paimon_rust/paimon.h"
#include "util/uid_util.h"

namespace doris {

class QueryContext;

// Deleter turning the paimon-rust resource-context FFI handle into a
// shared_ptr. Freeing the context is safe while any read builder / read /
// stream built from it is still alive: the C bindings clone the context
// rather than borrow it (paimon_read_builder_with_resources), so this free
// only drops the registration's own reference.
struct PaimonResourceContextDeleter {
    void operator()(paimon_resource_context* context) const noexcept {
        paimon_resource_context_free(context);
    }
};

using PaimonResourceContextPtr = std::shared_ptr<paimon_resource_context>;

// One query's paimon-rust memory admission state, shared between all of the
// query's readers (scanner threads attach the context to their read builders)
// and the watcher (daemon thread, periodic publication).
struct PaimonRustMemEntry {
    // The shared reservation budget every reader of this query admits its
    // reads against (paimon-rust's ResourceContext scheme: row groups are
    // admitted before IO against the reserved estimate, and an over-limit
    // admission fails the read with error code 6, ResourceExhausted). Kept
    // alive by this strong reference regardless of any single reader's
    // lifetime.
    PaimonResourceContextPtr context;
    // Reserved bytes already published into the query MemTracker on behalf
    // of this query's paimon reads. Exactly one publisher owns a given delta:
    // claim_paimon_mem_delta() hands a delta out only by moving `reserved`
    // from the last-published value to the freshly observed one under a CAS,
    // so every byte is published exactly once whichever publisher wins.
    // A value of zero therefore means "claimed down to zero": the owning
    // publisher's tracker update follows immediately after its claim, and a
    // reader of this field must not treat zero alone as "the tracker was
    // already updated" -- that distinction is what the late `draining` arming
    // in unregister_reader (publish first, arm the drain only afterwards)
    // exists to enforce.
    std::atomic<int64_t> reserved {0};
    // Whether the entry is currently in the watcher's registry; guarded by
    // _mutex, but atomic because claim_paimon_mem_delta() re-checks it AFTER
    // winning the CAS without holding the registry lock: the tick's
    // retirement can erase the entry while a claim holds a pre-retirement
    // rust sample, and that stale sample must not be published (see the
    // claim comment in the .cpp for the interleave). With the drain protocol
    // below, a live query's entry is never retired while a final publish is
    // still in flight, so the reachable guard trip is the tick's query-gone
    // purge, whose tracker publish would drop the delta anyway. Idempotent
    // unregister is against the tick's retirements.
    std::atomic<bool> registered {false};
    // Armed, under the watcher's mutex, when the query's LAST reader
    // unregistered AND that unregister's final claim+publish COMPLETED --
    // strictly in that order. The late arming is load-bearing: while a final
    // publish is in flight the entry must not look retire-able, or a tick
    // could observe the publish's zero baseline, retire the entry, and the
    // claim's registered-guard would drop the in-flight negative correction,
    // leaving a phantom +R on the query tracker for the rest of the query.
    // Once armed, the entry stays in the registry so the tick can publish
    // the asynchronous reservation RELEASES that paimon-rust performs after
    // the C++ reader is gone (v0.5.0 keeps row-group ReadPermits in detached
    // tokio producer tasks, so dropping the record-batch reader does not
    // synchronously return their reservations); the tick drains such entries
    // (publishing each release delta) and retires them once nothing is
    // reserved, re-validating the drain decision under the registry lock so
    // a reader that revived the entry in between keeps it. The query-gone
    // purge is the backstop if a release never lands. A late reader
    // registering onto a draining entry revives it (clearing draining, under
    // the mutex), and its own cohort's last unregister re-arms the drain.
    // Arming may still overlap a LATER cohort's in-flight final publish (the
    // unregister that arms sees reader_refs == 0 but cannot know a newer
    // cohort's publisher is mid-claim); the retirement is what waits for
    // that, through `pending_publishers` below.
    std::atomic<bool> draining {false};
    // Final publishers currently in flight: a final publish is the last
    // reader's claim + tracker consume inside unregister_reader, and it runs
    // with the registry lock released, so its author is "in flight" between
    // the two locked sections of its call. Registered (++) in the first
    // locked section of the call that takes reader_refs to zero and
    // unregistered (--) in its second, both under _mutex; a plain int like
    // reader_refs, because the only reader outside those sections is the
    // tick's drain re-validation, which holds the same lock. The retirement
    // waits for ALL of them, including a later cohort's: an earlier cohort's
    // drain arming cannot see a newer publisher (the unregister that arms
    // observes only reader_refs), and retiring under that straggler would
    // make its claim's registered-guard drop an already-claimed negative
    // correction -- a still-live query would keep a phantom +R forever (the
    // cross-cohort interleave found in the third review round).
    int pending_publishers = 0;
    // Identity for logging and registry dedup. Keyed by UniqueId rather
    // than QueryContext* so a recycled address cannot alias a live query's
    // entry.
    UniqueId query_id {0, 0};
    // The query whose tracker the deltas are published into; weak so the
    // watcher never pins a finished query's QueryContext alive. An expired
    // lock in the tick drops the entry: with the query gone, neither the
    // numbers nor a possible limit breach matter anymore.
    std::weak_ptr<QueryContext> query_ctx;
    // Readers currently sharing this entry; guarded by the watcher's _mutex.
    // The entry leaves the registry when the count reaches zero (or when the
    // tick finds the query gone), but shared_ptrs held by readers and tick
    // snapshots keep the context itself alive until the last one drops.
    int reader_refs = 0;
};

// Current reserved bytes of the context, or -1 when the metrics call fails.
// The handle is a live FFI object, so the failure path is defensive only
// (the caller skips the publish on -1); the error itself is consumed by the
// .cpp definition so the FFI-owned message buffer is freed and the reason
// lands in the log instead of leaking. Defined in the .cpp: its error
// handling shares the TU-local consume_error with register_reader, which
// keeps logging.h and the error plumbing out of this header.
int64_t paimon_ctx_reserved_bytes(const PaimonResourceContextPtr& context);

// Claim the context's reserved change since the last claim, exclusively.
//
// Reads the context's current reserved bytes (an atomic snapshot inside
// paimon-rust) and moves `reserved` from the previously published value to
// that reading under a CAS loop. Returns the delta the caller now owns and
// must publish into the query MemTracker exactly once (sign included:
// negative deltas are row-group reservations released back). Returns 0 when
// nothing changed, when the metrics call failed, when another publisher
// won the race, or when the entry left the registry while this claim held
// its rust sample (see the interleave comment in the .cpp) -- the delta
// telescopes, so every byte is published exactly once regardless of which
// publisher sees it.
//
// Declared here (and not TU-local in the .cpp) so the watcher's unit tests
// can drive the CAS directly; all implementations live in the .cpp, where
// the error handling shares the TU-local consume_error with
// paimon_ctx_reserved_bytes.
int64_t claim_paimon_mem_delta(const std::shared_ptr<PaimonRustMemEntry>& entry);

// Publishes paimon-rust reader memory into its query's MemTracker.
//
// Memory control on the paimon-rust read path is paimon-rust's
// ResourceContext scheme: the reader (BE) hands paimon-rust a per-query
// context carrying the query's memory limit, and every read admits its
// parquet row groups against the context's reservation estimate BEFORE the
// IO happens -- an over-limit admission terminates the read stream with
// paimon error code 6 (ResourceExhausted), which the reader surfaces as
// Status::MemoryLimitExceeded. The limit is thus enforced inside rust, at
// admission time, with none of the "allocate first, observe later" window.
//
// What rust's admission does not do is make the reserved estimate visible
// to BE: the query MemTracker (and the profile behind it) would stay at
// zero for the whole paimon read. This watcher closes that visibility gap:
// its tick (driven from Daemon::memory_maintenance_thread, 50ms cadence by
// default) polls each registered context's reserved bytes, publishes the
// claimed deltas into the query MemTracker exactly once, and drops entries
// whose query has finished.
class PaimonRustMemWatcher {
public:
    static PaimonRustMemWatcher* instance();

    // Registers one reader of a query. All readers of a query share one
    // entry (and thus one resource context carrying the query's memory
    // limit, read once at first registration: <= 0 means unlimited here).
    // query_ctx is weak on purpose (a strong reference would pin a finished
    // query alive). Returns null only if the context cannot be created (the
    // reader then runs without admission control rather than failing).
    std::shared_ptr<PaimonRustMemEntry> register_reader(std::weak_ptr<QueryContext> query_ctx);

    // Called from the reader destructor (its single unregister site): drops
    // this reader's reference. The last reader publishes the final claimed
    // delta and only then arms the entry's drain (see `draining` for why the
    // order matters); the tick retires the entry once nothing is reserved
    // anymore. Idempotent against the tick's retirements and against a
    // duplicate call: an entry that already left the registry, or whose
    // cohort already ended (no reader reference left), takes the no-op path.
    void unregister_reader(const std::shared_ptr<PaimonRustMemEntry>& entry);

    // One periodic pass over all registered queries, from the daemon's
    // memory maintenance thread: publish claimed deltas, retire entries
    // whose query is gone, and retire drained entries -- the drained
    // retirement re-validates its decision under the registry lock, so a
    // reader that revived the entry after the decision keeps it.
    void tick();

    // Number of live entries. For tests and diagnostics; not used in the
    // scan path itself.
    size_t entry_count() {
        std::lock_guard<std::mutex> lock(_mutex);
        return _entries_by_query.size();
    }

private:
    // Guards _entries_by_query (and the reader_refs / registered bookkeeping
    // inside each entry). ONLY that bookkeeping runs under it: every FFI
    // call (resource-context creation, reserved-bytes metrics reads) and
    // every tracker charge runs outside the lock -- register creates the
    // context before re-taking the lock to insert, unregister publishes the
    // final delta after releasing it, and the tick works on a snapshot of
    // shared_ptrs copied under the lock. The snapshot also keeps an entry
    // unregistered mid-tick alive through it, and no query lock is ever
    // held while claiming/publishing.
    std::mutex _mutex;
    std::unordered_map<UniqueId, std::shared_ptr<PaimonRustMemEntry>> _entries_by_query;
};

} // namespace doris
