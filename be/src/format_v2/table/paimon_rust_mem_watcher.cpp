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

#include "format_v2/table/paimon_rust_mem_watcher.h"

#include <memory>
#include <utility>
#include <vector>

#include "common/logging.h"
#include "runtime/query_context.h"
#include "util/uid_util.h"

namespace doris {

PaimonRustMemWatcher* PaimonRustMemWatcher::instance() {
    static PaimonRustMemWatcher watcher;
    return &watcher;
}

namespace {

struct PaimonErrorDeleter {
    void operator()(paimon_error* err) const noexcept {
        if (err != nullptr) {
            paimon_error_free(err);
        }
    }
};
std::string consume_error(paimon_error* err) {
    std::unique_ptr<paimon_error, PaimonErrorDeleter> owned(err);
    if (owned == nullptr) {
        return "unknown error";
    }
    std::string msg;
    if (owned->message.data != nullptr && owned->message.len > 0) {
        msg.assign(reinterpret_cast<const char*>(owned->message.data), owned->message.len);
    }
    return "code=" + std::to_string(owned->code) + ", msg=" + msg;
}

} // namespace

int64_t paimon_ctx_reserved_bytes(const PaimonResourceContextPtr& context) {
    if (UNLIKELY(context == nullptr)) {
        return 0;
    }
    paimon_resource_metrics metrics {};
    paimon_error* metrics_err = paimon_resource_context_metrics(context.get(), &metrics);
    if (UNLIKELY(metrics_err != nullptr)) {
        // Defensive only (the handle is a live FFI object); consumed so the
        // FFI-owned message buffer is freed and the reason is on the record.
        LOG(WARNING) << "paimon-rust reader: resource context metrics failed: "
                     << consume_error(metrics_err);
        return -1;
    }
    return static_cast<int64_t>(metrics.reserved_memory_bytes);
}

int64_t claim_paimon_mem_delta(const std::shared_ptr<PaimonRustMemEntry>& entry) {
    if (UNLIKELY(entry == nullptr || entry->context == nullptr)) {
        return 0;
    }
    int64_t last_published = entry->reserved.load(std::memory_order_relaxed);
    while (true) {
        const int64_t net = paimon_ctx_reserved_bytes(entry->context);
        if (net < 0 || net == last_published) {
            return 0;
        }
        if (entry->reserved.compare_exchange_weak(last_published, net)) {
            // Teardown-validation: the CAS only proves `reserved` still
            // equals OUR baseline; it never re-checks the rust side, and a
            // torn-down entry can no longer be corrected by a later
            // publisher. The corrupting interleave (a tick's stale sample
            // beating the last reader's final publish):
            //   1. tick samples net=R>0 from rust, stalls before the CAS;
            //   2. rust releases (R->0); the last reader unregisters; its
            //      final publish sees 0 == baseline 0 and returns WITHOUT
            //      touching `reserved`, so nothing invalidates the sample;
            //   3. the tick resumes, the CAS still succeeds (baseline is
            //      the same 0), and +R would be charged to the query while
            //      the entry is already out of the registry -- the -R
            //      correction has no publisher left.
            // Re-checking `registered` after winning the CAS closes it: any
            // teardown that ran before this check left registered=false
            // (and its final publish already accounted for the baseline it
            // saw), so this claim drops its stale sample and restores the
            // baseline for nobody -- the entry is dead. A teardown racing
            // AFTER this check publishes its own correction through the
            // final publish (which always runs), so both orders are safe.
            if (UNLIKELY(!entry->registered.load(std::memory_order_acquire))) {
                entry->reserved.store(last_published, std::memory_order_release);
                return 0;
            }
            return net - last_published;
        }
        // last_published was reloaded by the failed CAS; retry against it.
    }
}

std::shared_ptr<PaimonRustMemEntry> PaimonRustMemWatcher::register_reader(
        std::weak_ptr<QueryContext> query_ctx) {
    // One resource context per query, shared by every scanner of the query
    // (paimon-rust's "shared budget" design). The limit is the query's
    // existing memory limit, snapshotted here: it seeds the context, rust
    // enforces it at admission time, and a live query's limit does not
    // meaningfully change mid-flight. An expired weak_ptr is the finished-
    // query teardown race: register a standalone entry (never in the
    // registry) so the reader still gets a context to attach -- nothing is
    // published anywhere for it, the query is gone.
    int64_t limit = INT64_MAX;
    UniqueId query_id {0, 0};
    std::shared_ptr<QueryContext> locked = query_ctx.lock();
    if (locked != nullptr) {
        query_id = locked->query_id();
        limit = locked->query_mem_tracker()->limit();
        if (limit <= 0) {
            limit = INT64_MAX;
        }
    } else {
        // A reader construction race against query teardown (whose
        // QueryContext should still be pinned): the entry below is
        // registered as standalone -- an unlimited context, invisible to
        // the watcher -- which must be on the record rather than silently
        // degraded, because from here on nothing bounds this reader's rust
        // memory but the process-level watchdogs.
        LOG(WARNING) << "paimon-rust reader: query context already gone at reader "
                        "registration; its reads run without admission control "
                        "and are invisible to the memory watcher";
    }

    // Fast path first: an existing query entry needs no FFI, only the
    // bookkeeping under the lock.
    {
        std::lock_guard<std::mutex> lock(_mutex);
        if (locked != nullptr) {
            if (auto it = _entries_by_query.find(query_id); it != _entries_by_query.end()) {
                auto& existing = *it->second;
                existing.reader_refs++;
                // A late reader of the same query arriving while the entry
                // drains (its previous last reader already left): take the
                // entry out of draining so the tick keeps it as a normal
                // live-query entry instead of erasing it at reserved==0.
                existing.draining = false;
                return it->second;
            }
        }
    }

    // The query's first reader: create the resource context OUTSIDE the
    // registry lock. The call crosses the FFI boundary into rust and its
    // failure path logs, and neither belongs under the mutex (the tick's
    // snapshot pattern keeps its FFI outside the lock for the same reason).
    // Two racing first-readers of one query create two contexts; the loser
    // of the re-check below returns the winner's entry and its own context
    // is simply freed -- nothing was ever attached to it. One small rust
    // allocation is cheaper than serializing every new query's scanner
    // setup behind this global lock while it does FFI.
    paimon_result_resource_context ctx_res =
            paimon_resource_context_create(static_cast<uintptr_t>(limit));
    if (ctx_res.error != nullptr) {
        // Surface the failure (the consumed error is freed through its RAII
        // owner), but do not fail the scan over an accounting context: the
        // reader runs without admission control instead.
        LOG(WARNING) << "paimon-rust reader: resource context create failed for query "
                     << print_id(query_id) << ", reads will run without admission control: "
                     << consume_error(ctx_res.error);
        return nullptr;
    }
    // Own the handle IMMEDIATELY: the loser of the re-check below returns
    // the winner's entry, and its own context must then be freed by this
    // shared_ptr's RAII drop on that early return -- paimon_resource_context
    // is a plain C handle with no owner of its own, so leaving it raw leaks
    // one context per losing racer (scanner->open registers readers on the
    // concurrent scheduler threads, so the race is the common query start).
    PaimonResourceContextPtr context(ctx_res.context, PaimonResourceContextDeleter {});

    std::lock_guard<std::mutex> lock(_mutex);
    // Re-check: a racing first-reader may have inserted the query's entry
    // while the lock was released around the context creation. The existing
    // entry wins; the context created above is released by the RAII drop.
    if (locked != nullptr) {
        if (auto it = _entries_by_query.find(query_id); it != _entries_by_query.end()) {
            auto& existing = *it->second;
            existing.reader_refs++;
            // Same revival as the fast path: the entry may have started
            // draining between this reader's fast-path miss and now.
            existing.draining = false;
            return it->second;
        }
    }
    auto entry = std::make_shared<PaimonRustMemEntry>();
    entry->context = std::move(context);
    entry->query_id = query_id;
    entry->query_ctx = std::move(query_ctx);
    entry->reader_refs = 1;
    if (locked != nullptr) {
        entry->registered = true;
        _entries_by_query.emplace(query_id, entry);
    }
    return entry;
}

// Publish whatever the context still holds into the query tracker, from a
// thread that may not be the scanner thread (close / tick). The tracker's
// consume is an atomic add, so this is attribution-exact; a delta claimed
// here was by construction not claimed by another publisher.
static void publish_remaining_delta(const std::shared_ptr<PaimonRustMemEntry>& entry) {
    const int64_t delta = claim_paimon_mem_delta(entry);
    if (delta == 0) {
        return;
    }
    if (auto query_ctx = entry->query_ctx.lock(); query_ctx != nullptr) {
        query_ctx->query_mem_tracker()->consume(delta);
    }
    // query gone: nothing left to balance, and nobody reads that tracker.
}

void PaimonRustMemWatcher::unregister_reader(const std::shared_ptr<PaimonRustMemEntry>& entry) {
    if (entry == nullptr) {
        return;
    }
    // Bookkeeping only under the lock; the final publication runs after the
    // lock is released (see below), keeping every FFI metrics read and tracker
    // charge out of the registry mutex -- the same discipline the tick's
    // snapshot pattern follows.
    bool last_reader = false;
    {
        std::lock_guard<std::mutex> lock(_mutex);
        // Idempotent: the tick may have purged the entry (query gone), or a
        // duplicate unregister ran already.
        if (!entry->registered) {
            return;
        }
        if (--entry->reader_refs > 0) {
            return;
        }
        // Last reader of the query. The entry does NOT leave the registry
        // here: paimon-rust returns row-group reservations from detached
        // tokio producer tasks (parquet.rs:1162 producer, :1202
        // read_row_group each hold a ReadPermit; paimon_record_batch_reader_
        // free drops the stream without joining them), so the rust reserved
        // count can still be positive at this moment and reach zero only
        // after the reader is gone. Publishing the current residual now and
        // keeping the entry lets the tick publish that release (-R) when it
        // lands, so the query tracker is not left with a stale positive
        // charge; the tick erases the entry once nothing is reserved, and
        // the query-gone purge is the backstop if the release never lands.
        // The context itself stays alive until the last shared_ptr and is
        // freed by its deleter then -- safe for any read built from it (the
        // bindings clone it).
        entry->draining = true;
        last_reader = true;
    }
    // Publish the current residual so the tracker reflects what is still
    // reserved at this instant; the release correction follows through the
    // tick. This reads the FFI metrics and charges the query tracker;
    // neither needs the registry lock, and the entry stays alive through
    // this shared_ptr.
    if (last_reader) {
        publish_remaining_delta(entry);
    }
}

void PaimonRustMemWatcher::tick() {
    // Snapshot under the lock, work on it unlocked: an entry unregistered
    // mid-tick stays alive through its snapshot entry, and no query lock is
    // held while we touch one.
    std::vector<std::shared_ptr<PaimonRustMemEntry>> snapshot;
    {
        std::lock_guard<std::mutex> lock(_mutex);
        if (_entries_by_query.empty()) {
            return;
        }
        snapshot.reserve(_entries_by_query.size());
        for (const auto& [_, entry] : _entries_by_query) {
            snapshot.push_back(entry);
        }
    }

    // Entries whose query is already gone: the numbers no longer matter and
    // the readers are on their teardown path anyway (their lifetime is held
    // under the scan operator), so drop them instead of publishing into a
    // dead tracker.
    std::vector<UniqueId> stale;
    // Drained entries: their query's last reader is gone AND nothing is
    // reserved anymore (paimon-rust returned every async producer
    // reservation), so nothing is left to publish -- they leave the
    // registry now instead of lingering as reader-less bookkeeping.
    std::vector<UniqueId> drained;

    for (const auto& entry : snapshot) {
        auto query_ctx = entry->query_ctx.lock();
        if (query_ctx == nullptr) {
            stale.push_back(entry->query_id);
            continue;
        }

        const int64_t delta = claim_paimon_mem_delta(entry);
        if (delta != 0) {
            // Positive: row-group reservations admitted inside an in-flight
            // next() the scanner thread has not returned from yet, or the
            // residual still held when the last reader left. Negative:
            // reservations released between ticks -- for a draining entry
            // this is the async producer returning what the last-reader
            // publication charged, which only this tick can publish back.
            // Both charge the tracker to the reserved truth, which is the
            // whole point of the watcher: without it the profile would see
            // zero for the whole paimon read.
            query_ctx->query_mem_tracker()->consume(delta);
        }

        if (entry->draining.load(std::memory_order_acquire) &&
            entry->reserved.load(std::memory_order_relaxed) == 0) {
            drained.push_back(entry->query_id);
        }
    }

    if (stale.empty() && drained.empty()) {
        return;
    }
    std::lock_guard<std::mutex> lock(_mutex);
    for (const auto& query_id : stale) {
        if (auto it = _entries_by_query.find(query_id); it != _entries_by_query.end()) {
            it->second->registered = false;
            _entries_by_query.erase(it);
        }
    }
    for (const auto& query_id : drained) {
        if (auto it = _entries_by_query.find(query_id); it != _entries_by_query.end()) {
            it->second->registered = false;
            _entries_by_query.erase(it);
        }
    }
}

} // namespace doris
