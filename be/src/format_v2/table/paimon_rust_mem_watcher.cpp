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
            // retired entry can no longer be corrected by a later publisher.
            // The reachable interleave (a claim racing the tick's query-gone
            // purge of a finished query):
            //   1. this claim samples net = N from rust, then stalls before
            //      the CAS;
            //   2. the query finishes; the tick's stale pass retires the
            //      entry (registered = false) before this claim resumes;
            //   3. the CAS still succeeds (the baseline did not move), and
            //      the delta would be handed to a publisher whose tracker is
            //      already gone.
            // Re-checking `registered` after winning the CAS closes it: the
            // retirement ran before this check, so this claim drops its
            // sample and restores the baseline it moved (the dead entry's
            // last observed value stays on it, not a claimed-but-never-
            // published state). The publish side would drop the delta for a
            // gone query anyway; the guard keeps the claim itself from
            // handing out deltas on entries nobody owns. A retirement of a
            // LIVE query's entry must not meet a pending final publish --
            // which the arming order in unregister_reader alone CANNOT
            // guarantee: a later cohort's publish can be in flight while an
            // earlier unregister's second locked section arms the drain (the
            // cross-cohort interleave found in the third review round), so
            // the retirement itself refuses to fire while any final
            // publisher is registered (`pending_publishers`, re-checked
            // under the registry lock in the tick). With that gate, every
            // claim a live retirement can still interleave with belongs to
            // an already-finished query, whose publisher drops the delta
            // anyway.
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
// thread that may not be the scanner thread (reader dtor / tick). The
// tracker's consume is an atomic add, so this is attribution-exact; a delta
// claimed here was by construction not claimed by another publisher.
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
    {
        std::lock_guard<std::mutex> lock(_mutex);
        // Idempotent: an entry not in the registry accepts no further
        // accounting -- the tick retired it (its query is gone: a reader
        // outliving its query) or it never registered (the standalone
        // dead-query entry). No live tracker is left to publish into either
        // way.
        if (!entry->registered) {
            return;
        }
        // Idempotent against a duplicate call arriving after this cohort
        // already ended: refs at zero can only mean the previous call took
        // the last-reader path below and completed it (it is the only path
        // that both reaches zero and returns), so this call is spurious.
        // The watcher cannot identify callers -- a duplicate that consumes
        // a LIVE sibling's reference is the reader's bug, pinned by a unit
        // test -- but this one it can and must filter: re-running the final
        // accounting here would put a second claim+publish in flight on an
        // already-drainable entry, reopening the retirement race the late
        // `draining` arming below exists to prevent.
        if (entry->reader_refs <= 0) {
            return;
        }
        if (--entry->reader_refs > 0) {
            return;
        }
        // This call owns the cohort's final publish now. Register it before
        // releasing the lock: the publish below runs unlocked, and the tick's
        // drain retirement must not fire while it is in flight -- a claim
        // already past its CAS but not yet published would otherwise be
        // dropped by the claim guard once the entry retired (the
        // cross-cohort interleave: an EARLIER cohort's unregister can arm
        // `draining` below while THIS publisher is mid-claim, because all it
        // can see is reader_refs == 0; the retirement, not the arming, is
        // what must wait for the straggler).
        ++entry->pending_publishers;
    }
    // Last reader of the query. The entry does NOT leave the registry here
    // and `draining` is NOT armed yet: paimon-rust returns row-group
    // reservations from detached tokio producer tasks (parquet.rs:1162
    // producer, :1202 read_row_group each hold a ReadPermit;
    // paimon_record_batch_reader_free drops the stream without joining
    // them), so the rust reserved count can still be positive at this
    // moment and can reach zero only after the reader is gone. The tick
    // publishes those releases while the entry drains and retires it once
    // nothing is reserved; the query-gone purge is the backstop if a
    // release never lands.
    //
    // The final residual is published BEFORE `draining` is armed, and that
    // order is load-bearing (the interleave found in the follow-up review):
    // the tick retires a draining entry at a zero published baseline, but a
    // zero baseline only means "a claim has been taken down to zero", not
    // "the tracker was updated". If draining were armed first, a tick
    // landing between this claim and its tracker publish would see
    // baseline == 0, retire the entry (registered = false), and the claim's
    // guard above would then drop the already-owned -R correction -- the
    // query's tracker would keep a phantom +R for the rest of the query
    // and could refuse work that actually fits. With draining still false
    // the tick keeps the entry as an ordinary live one: the -R always
    // reaches the tracker (or is dropped only because the query itself is
    // gone), and only then does the entry become retire-able.
    publish_remaining_delta(entry);
    {
        std::lock_guard<std::mutex> lock(_mutex);
        // This call's final publish is done; release its registration. The
        // decrement is unconditional: the tick may have retired the entry
        // (the query finished) while the publish ran, and a straggler's
        // counter must not leak on a dead entry either.
        --entry->pending_publishers;
        // Arm the drain if nothing else changed while the final publish
        // ran: the tick may have retired the entry (the query finished --
        // its weak ref expired, nothing left to observe or publish into),
        // and a reader that registered in that window revived the entry
        // (its register took refs back above zero under this same mutex)
        // and now owns the next cohort's final accounting -- that cohort's
        // own unregister arms the drain. Arming here does NOT require
        // pending_publishers == 0: this call cannot see a later cohort's
        // publisher (that is the whole F-07 interleave), so the arming is
        // only a hint -- the tick's retirement re-validates the full
        // condition, pending publishers included, under its lock.
        if (entry->registered && entry->reader_refs == 0) {
            entry->draining = true;
        }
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
    // registry now instead of lingering as reader-less bookkeeping. The
    // decision is made here, outside the registry lock; the removal below
    // re-validates it under the lock.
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
            // Re-validate the drain decision under this lock: it was made
            // outside it, from the snapshot, and the world may have moved.
            // The flags:
            // - `draining` cleared means a reader of this query registered
            //   since the decision (register_reader revives the entry,
            //   refs > 0, under this same mutex): retire by the stale
            //   decision and the live reader loses its accounting -- its
            //   reservations would never be observed again and later readers
            //   of the query would admit against a fresh context, splitting
            //   the query's shared budget.
            // - a nonzero `reserved` means the tick's own claim above did
            //   not telescope to zero (a revived reader admitting row
            //   groups, or a release still pending): retirement waits.
            // - a nonzero `pending_publishers` means a final publish is
            //   mid-flight RIGHT NOW (some unregister call is between its
            //   claim and its tracker publish, possibly a LATER cohort's
            //   whose in-flight state the arming call could not see -- the
            //   cross-cohort interleave found in the third review round:
            //   A's arming runs at refs==0 while B's claim has already
            //   CASed the baseline down but not yet passed the guard, this
            //   re-validation is the only place that can see B's
            //   registration). Retiring now would set registered=false
            //   under B's claim, its guard would drop the already-owned -R,
            //   and a still-live query would keep a phantom +R forever.
            // (The map still holds the same entry: only this tick retires,
            // and a finished query's id cannot be re-inserted.)
            // `draining` implies reader_refs == 0 (refs only reach zero
            // with every reader gone, and any register clears draining under
            // this mutex).
            if (it->second->draining.load(std::memory_order_acquire) &&
                it->second->reserved.load(std::memory_order_relaxed) == 0 &&
                it->second->pending_publishers == 0) {
                it->second->registered = false;
                _entries_by_query.erase(it);
            }
        }
    }
}

} // namespace doris
