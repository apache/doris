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

package org.apache.doris.common.cache;

import org.apache.doris.nereids.SqlCacheContext.FullTableName;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicLongArray;

/** Process-local metadata revisions shared by SQL cache dependencies, independent of data versions. */
public final class SqlCacheMetadataVersions {
    private static final int STRIPE_COUNT = 4096;
    private static final int STRIPE_MASK = STRIPE_COUNT - 1;

    private final AtomicLong changes = new AtomicLong();
    private final AtomicLong all = new AtomicLong();
    // Bounded per-scope watermark stripes detect cold-table invalidations between snapshot() and addTable()
    // without rejecting queries on unrelated concurrent DDL or retaining per-table tombstones.
    private final AtomicLongArray tableIdStripes = new AtomicLongArray(STRIPE_COUNT);
    private final AtomicLongArray nameStripes = new AtomicLongArray(STRIPE_COUNT);
    // A dependency snapshot retains its revision cells. Unused scopes can be collected without tombstones.
    private final Cache<Long, AtomicLong> tableIds = Caffeine.newBuilder().weakValues().build();
    private final Cache<FullTableName, AtomicLong> names = Caffeine.newBuilder().weakValues().build();

    public Snapshot snapshot() {
        return new Snapshot();
    }

    public void invalidateTable(long tableId, FullTableName name) {
        long revision = changes.incrementAndGet();
        if (tableId != -1L) {
            // Update the stripe before the weak-value cell so addTable() (cell registration then stripe read)
            // cannot miss an invalidation that happened while no cell existed.
            advanceStripe(tableIdStripes, stripeIndex(Long.hashCode(tableId)), revision);
            advance(tableIds.getIfPresent(tableId), revision);
        }
        if (name != null) {
            advanceStripe(nameStripes, stripeIndex(name.hashCode()), revision);
            advance(names.getIfPresent(name), revision);
        }
    }

    public void invalidateNamespace(String catalog, String database) {
        long revision = changes.incrementAndGet();
        FullTableName scope = new FullTableName(catalog, database, null);
        advanceStripe(nameStripes, stripeIndex(scope.hashCode()), revision);
        advance(names.getIfPresent(scope), revision);
    }

    public void invalidateAll() {
        all.accumulateAndGet(changes.incrementAndGet(), Math::max);
    }

    private static int stripeIndex(int hash) {
        int mixed = hash ^ (hash >>> 16);
        return mixed & STRIPE_MASK;
    }

    private static void advanceStripe(AtomicLongArray stripes, int index, long revision) {
        stripes.accumulateAndGet(index, revision, Math::max);
    }

    private static void advance(AtomicLong version, long revision) {
        // Name-only/cold logs need not create revision cells when no query depends on that scope.
        if (version != null) {
            version.accumulateAndGet(revision, Math::max);
        }
    }

    /** One query's captured revisions; no query/context is registered with the revision owner. */
    public final class Snapshot {
        private final long start = changes.get();
        private final long allVersion = all.get();
        private final Map<AtomicLong, Long> dependencies = new LinkedHashMap<>();
        private boolean capturedBeforeChange = true;

        public void addTable(long tableId, FullTableName name) {
            FullTableName dbScope = new FullTableName(name.catalog, name.db, null);
            FullTableName catalogScope = new FullTableName(name.catalog, null, null);
            capture(tableIds.get(tableId, ignored -> new AtomicLong()));
            capture(names.get(name, ignored -> new AtomicLong()));
            capture(names.get(dbScope, ignored -> new AtomicLong()));
            capture(names.get(catalogScope, ignored -> new AtomicLong()));
            // Check only the stripes for this table's own scopes after registering weak-value cells.
            // Any matching invalidation either updated a registered cell or raised its stripe above start.
            capturedBeforeChange &= tableIdStripes.get(stripeIndex(Long.hashCode(tableId))) <= start;
            capturedBeforeChange &= nameStripes.get(stripeIndex(name.hashCode())) <= start;
            capturedBeforeChange &= nameStripes.get(stripeIndex(dbScope.hashCode())) <= start;
            capturedBeforeChange &= nameStripes.get(stripeIndex(catalogScope.hashCode())) <= start;
        }

        private void capture(AtomicLong version) {
            dependencies.putIfAbsent(version, version.get());
        }

        public boolean isCurrent() {
            if (!capturedBeforeChange || allVersion != all.get()) {
                return false;
            }
            for (Map.Entry<AtomicLong, Long> dependency : dependencies.entrySet()) {
                if (dependency.getKey().get() != dependency.getValue()) {
                    return false;
                }
            }
            return true;
        }
    }
}
