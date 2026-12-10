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

#include <gen_cpp/PaloInternalService_types.h>
#include <gtest/gtest.h>

#include <memory>

#include "runtime/exec_env.h"
#include "runtime/query_context.h"
#include "testutil/mock/mock_query_context.h"
#include "util/uid_util.h"

namespace doris {

// The context's reserved bytes are driven by paimon-rust's admission scheme
// (row-group reservations charged before the IO during a real read) -- there
// is no FFI that moves the reserved bytes from C++, so the exactly-once
// concurrency property of claim_paimon_mem_delta (two racing publishers, one
// delta) cannot be driven from a C++ unit test against a real read; what CAN
// be covered here is everything around it: claim on a null / contextless
// entry, context ownership and lifetime, the per-query sharing and register
// / unregister accounting, and the tick's expired-query purge.
TEST(PaimonRustMemWatcherTest, ClaimOnNullEntryIsZero) {
    EXPECT_EQ(claim_paimon_mem_delta(nullptr), 0);
    EXPECT_EQ(paimon_ctx_reserved_bytes(nullptr), 0);

    // An entry without a context (never happens through register_reader,
    // but the claim guard must hold for hand-built entries too).
    auto entry = std::make_shared<PaimonRustMemEntry>();
    EXPECT_EQ(claim_paimon_mem_delta(entry), 0);
}

// The entry owns a strong reference to the resource context, so it stays
// readable by the watcher even after the reader side is gone -- this is
// what makes a tick snapshot safe against a reader destroyed mid-tick.
// Dropping the reader-side reference must not destroy the context;
// unregistering must destroy it exactly once (on whichever thread holds
// the last reference) with no double free.
TEST(PaimonRustMemWatcherTest, EntryKeepsContextAlivePastReaderSideReset) {
    paimon_result_resource_context ctx_res = paimon_resource_context_create(INT64_MAX);
    ASSERT_EQ(ctx_res.error, nullptr);
    auto context = PaimonResourceContextPtr(ctx_res.context, PaimonResourceContextDeleter {});
    auto entry = std::make_shared<PaimonRustMemEntry>();
    entry->context = context;

    // Reader side goes away mid-tick (the reader destructor ran while the
    // watcher held the entry through its snapshot).
    context.reset();

    // The entry still holds the only context reference: claims read the
    // reserved bytes through it fine (a fresh context has nothing admitted).
    EXPECT_EQ(claim_paimon_mem_delta(entry), 0);
    EXPECT_EQ(paimon_ctx_reserved_bytes(entry->context), 0);

    // Last reference drops on this thread -- exactly one destroy, the
    // shared_ptr deleter's single-ownership guarantee that keeps the FFI
    // handle from being double-freed.
    entry->context.reset();
    entry.reset();
}

// A reader registering against a query whose context is already gone gets
// a standalone (never registered) entry: it still carries a usable resource
// context for the reader to attach, but never enters the registry and
// publishes nothing.
TEST(PaimonRustMemWatcherTest, DeadQueryRegistersStandaloneEntry) {
    auto* watcher = PaimonRustMemWatcher::instance();
    const size_t before = watcher->entry_count();

    auto entry = watcher->register_reader(std::weak_ptr<QueryContext> {});
    EXPECT_NE(entry, nullptr);
    EXPECT_NE(entry->context, nullptr);
    EXPECT_EQ(before, watcher->entry_count())
            << "an entry with an expired query must not enter the registry";

    // Unregistering it is a no-op (idempotent, never registered).
    watcher->unregister_reader(entry);
    watcher->unregister_reader(entry);
    EXPECT_EQ(before, watcher->entry_count());
}

// The F-03 guard: a claim whose rust sample was taken before the entry left
// the registry must not publish that stale sample. The entry's registry
// removal (tick purge / drained erase) sets registered=false BEFORE the
// removal becomes visible to the tick's snapshot, so a claim that wins its
// CAS after the removal sees the flag and drops the delta, restoring the
// baseline it moved. Without the guard the stale +R would be charged to the
// query while no publisher remains for the -R correction.
TEST(PaimonRustMemWatcherTest, ClaimOnUnregisteredEntryDropsTheStaleSample) {
    // A hand-built entry with a fresh context: rust reserved == 0. The
    // baseline is seeded so a pre-teardown claim would have a nonzero delta
    // (net 0 != baseline -50), and the entry is marked removed.
    paimon_result_resource_context ctx_res = paimon_resource_context_create(INT64_MAX);
    ASSERT_EQ(ctx_res.error, nullptr);
    auto entry = std::make_shared<PaimonRustMemEntry>();
    entry->context = PaimonResourceContextPtr(ctx_res.context, PaimonResourceContextDeleter {});
    entry->reserved.store(-50);
    entry->registered.store(false);

    // The claim CAS would succeed (-50 -> 0); the post-CAS guard must drop
    // it: no delta, and the baseline restored for the dead entry.
    EXPECT_EQ(claim_paimon_mem_delta(entry), 0);
    EXPECT_EQ(entry->reserved.load(), -50)
            << "the guard must restore the baseline it moved, not leave the "
               "stale net value on a removed entry";
}

class PaimonRustMemWatcherQueryTest : public testing::Test {
protected:
    static TUniqueId test_tuid(int64_t hi, int64_t lo) {
        TUniqueId id;
        id.__set_hi(hi);
        id.__set_lo(lo);
        return id;
    }

    static std::shared_ptr<QueryContext> make_query_ctx(TUniqueId id) {
        TQueryOptions options;
        options.__set_query_type(TQueryType::SELECT);
        // Nonzero: the QueryContext ctor DCHECKs the report FE address is
        // valid (nonempty hostname, nonzero port).
        TNetworkAddress fe_address;
        fe_address.hostname = "127.0.0.1";
        fe_address.port = 1;
        return MockQueryContext::create(id, ExecEnv::GetInstance(), options, fe_address, true,
                                        fe_address, QuerySource::INTERNAL_FRONTEND);
    }

    void SetUp() override { _query_ctx = make_query_ctx(test_tuid(1, 2)); }

    std::shared_ptr<QueryContext> _query_ctx;
};

// All readers of one query share a single registry entry (and through it a
// single resource context carrying the query's limit); the entry leaves the
// registry with the last reader's unregister, and unregister is idempotent
// against both double drops and the tick's stale purge.
TEST_F(PaimonRustMemWatcherQueryTest, ReadersShareEntryPerQuery) {
    auto* watcher = PaimonRustMemWatcher::instance();
    const size_t before = watcher->entry_count();

    auto entry_a = watcher->register_reader(_query_ctx);
    auto entry_b = watcher->register_reader(_query_ctx);
    EXPECT_EQ(entry_a, entry_b) << "all readers of a query must share one entry";
    EXPECT_EQ(entry_a->context, entry_b->context);
    EXPECT_EQ(UniqueId(_query_ctx->query_id()), entry_a->query_id);
    EXPECT_EQ(watcher->entry_count(), before + 1);

    // First reader unregisters: the query still has a reader, so the entry
    // must stay (the shared context must not be freed out from under the
    // surviving reader).
    watcher->unregister_reader(entry_a);
    EXPECT_EQ(watcher->entry_count(), before + 1);
    EXPECT_NE(entry_b->context, nullptr);

    // A second query gets its own entry and context.
    auto other_ctx = make_query_ctx(test_tuid(3, 4));
    auto entry_c = watcher->register_reader(other_ctx);
    EXPECT_NE(entry_c, nullptr);
    EXPECT_NE(entry_c, entry_b);
    EXPECT_EQ(watcher->entry_count(), before + 2);

    // Last readers unregister: the entries do NOT leave the registry here --
    // they drain, so the tick can publish the async reservation releases
    // paimon-rust performs after the reader is gone. A repeated unregister
    // (the reader dtor may run after a tick that already purged the entry)
    // is a no-op that must not crash or resurrect anything.
    watcher->unregister_reader(entry_b);
    watcher->unregister_reader(entry_b);
    watcher->unregister_reader(entry_c);
    watcher->unregister_reader(entry_c);
    EXPECT_EQ(watcher->entry_count(), before + 2)
            << "draining entries stay until the tick observes reserved == 0";
    EXPECT_TRUE(entry_b->draining.load());
    EXPECT_TRUE(entry_c->draining.load());

    // Fresh contexts reserve nothing, so the next tick drains both entries
    // (nothing left to publish) and erases them.
    watcher->tick();
    EXPECT_EQ(watcher->entry_count(), before);
}

// The F-02 regression guard: close() and the destructor are the only two
// unregister sites in the reader, and close may be retried -- so a reader
// that unregisters twice must not consume a LIVE sibling's reference. The
// entry-level registered flag cannot filter a same-reader second call (it
// is per entry, not per reader), so the second call here drives refs to
// zero while the sibling is still alive, tearing the shared entry down
// mid-query. This test pins the watcher-side behavior the reader relies on:
// refs move per unregister call, so the READER must call it exactly once.
// (The reader-side fix is dtor-only unregister; see the reader destructor.)
TEST_F(PaimonRustMemWatcherQueryTest, DoubleUnregisterOfNonLastReaderTearsTheEntry) {
    auto* watcher = PaimonRustMemWatcher::instance();
    const size_t before = watcher->entry_count();

    auto entry_a = watcher->register_reader(_query_ctx);
    auto entry_b = watcher->register_reader(_query_ctx);
    EXPECT_EQ(entry_a, entry_b);
    EXPECT_EQ(watcher->entry_count(), before + 1);

    // Reader A closes AND destructs (two unregister calls) while reader B
    // is still alive: the entry-level guard cannot stop the second call.
    watcher->unregister_reader(entry_a);
    watcher->unregister_reader(entry_a);
    EXPECT_TRUE(entry_a->draining.load())
            << "the second call dropped refs 2 -> 1 -> 0 while B lives; the watcher "
               "alone cannot prevent this -- the reader must unregister once "
               "(dtor-only), which is what this test pins";
    EXPECT_EQ(watcher->entry_count(), before + 1);

    watcher->tick();
    EXPECT_EQ(watcher->entry_count(), before);
}

// A draining entry that a late reader of the same query registers onto is
// revived: the tick must not erase it at reserved == 0 while the reader is
// attached.
TEST_F(PaimonRustMemWatcherQueryTest, LateReaderRevivesADrainingEntry) {
    auto* watcher = PaimonRustMemWatcher::instance();
    const size_t before = watcher->entry_count();

    auto entry_a = watcher->register_reader(_query_ctx);
    watcher->unregister_reader(entry_a);
    EXPECT_TRUE(entry_a->draining.load());
    EXPECT_EQ(watcher->entry_count(), before + 1);

    // The late reader shares the same (still draining) entry and revives it.
    auto entry_b = watcher->register_reader(_query_ctx);
    EXPECT_EQ(entry_b, entry_a);
    EXPECT_FALSE(entry_b->draining.load());

    // A tick while the revived entry is registered must NOT erase it, even
    // though nothing is reserved.
    watcher->tick();
    EXPECT_EQ(watcher->entry_count(), before + 1);

    watcher->unregister_reader(entry_b);
    watcher->tick();
    EXPECT_EQ(watcher->entry_count(), before);
}

// An entry whose query is already gone must never publish into a dead
// tracker: the tick drops it even while its readers are still alive, and a
// reader unregistering afterwards takes the idempotent no-op path.
TEST_F(PaimonRustMemWatcherQueryTest, TickPurgesEntriesWhoseQueryIsGone) {
    auto* watcher = PaimonRustMemWatcher::instance();
    const size_t before = watcher->entry_count();

    auto entry = watcher->register_reader(_query_ctx);
    EXPECT_EQ(watcher->entry_count(), before + 1);

    // The query finishes while the reader is still alive.
    _query_ctx.reset();

    watcher->tick();

    EXPECT_EQ(watcher->entry_count(), before)
            << "an entry with an expired query must be purged by the tick";

    // The reader outliving its query unregisters normally: the entry was
    // purged, so this takes the not-registered path without crashing.
    watcher->unregister_reader(entry);
    EXPECT_EQ(watcher->entry_count(), before);
}

} // namespace doris
