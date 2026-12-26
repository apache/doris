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

package org.apache.doris.connector.paimon;

import org.apache.doris.connector.cache.CatalogMetaCache;

import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataTypes;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Unit tests for {@link PaimonSchemaAtMemo} (FIX-B-MC2): the bounded, immutable second-level memo of the
 * time-travel schema-at-snapshot read. Verifies key dedup (the cross-query hit), that every component of
 * the handle identity participates in the key (the {@code sysName} Rule-9 guard), and that the bound
 * degrades to a re-read rather than ever serving a stale value (the no-regression "worst case = current").
 */
public class PaimonSchemaAtMemoTest {

    private static PaimonTableHandle handle(String db, String table) {
        return new PaimonTableHandle(db, table, Collections.emptyList(), Collections.emptyList());
    }

    private static PaimonCatalogOps.PaimonSchemaSnapshot snap() {
        return new PaimonCatalogOps.PaimonSchemaSnapshot(
                Collections.emptyList(), Collections.emptyList(), Collections.emptyList());
    }

    @Test
    public void boundHistoryRequiresMatchingPhysicalCoordinates() {
        PaimonSchemaAtMemo memo = new PaimonSchemaAtMemo(10);
        PaimonTableHandle table = handle("db", "events");
        Map<String, String> options = PaimonScanParams.pinOptionsToSnapshot(Collections.emptyMap(), 1L);
        PaimonTableHandle missing = table.withScanOptions(options);
        Assertions.assertNotSame(memo.getOrLoad(missing, 0, PaimonSchemaAtMemoTest::snap),
                memo.getOrLoad(missing, 0, PaimonSchemaAtMemoTest::snap));
        Assertions.assertEquals(0, memo.size());

        // Recreating a table can reuse both schema and snapshot numbers.
        String prefix = "doris.internal.paimon.schema-pin.";
        options.put(prefix + "schema", "first");
        options.put(prefix + "shape", "data");
        options.put(prefix + "schema-id", "1");
        options.put(prefix + "snapshot-id", "1");
        options.put(prefix + "snapshot", "one");
        PaimonTableHandle first = table.withScanOptions(Map.copyOf(options));
        PaimonCatalogOps.PaimonSchemaSnapshot cached = memo.getOrLoad(first, 0, PaimonSchemaAtMemoTest::snap);
        Assertions.assertSame(cached, memo.getOrLoad(table.withScanOptions(Map.copyOf(options)), 0,
                PaimonSchemaAtMemoTest::snap));
        Assertions.assertNotSame(cached, memo.getOrLoad(table, 0, PaimonSchemaAtMemoTest::snap));
        options.put(prefix + "schema", "second");
        Assertions.assertNotSame(cached, memo.getOrLoad(table.withScanOptions(Map.copyOf(options)), 0,
                PaimonSchemaAtMemoTest::snap));
        options.put(prefix + "schema", "first");
        options.put(prefix + "snapshot", "two");
        Assertions.assertNotSame(cached, memo.getOrLoad(table.withScanOptions(Map.copyOf(options)), 0,
                PaimonSchemaAtMemoTest::snap));
        memo.invalidate("db", "events");
        Assertions.assertEquals(0, memo.size());
    }

    @Test
    public void wideSchemaIsCachedUnderAWeightLimit() {
        // A walk of the whole snapshot ran out of the 10,000-visit budget at about 2,500 fields, so a wider schema
        // was read again on every time-travel query once a weight limit was set. MUTATION: estimating the snapshot
        // as one graph -> two loads and a rejected admission -> red.
        Map<String, String> properties = Map.of("meta.cache.max-weight", "64MB");
        try (CatalogMetaCache owner = CatalogMetaCache.managed(91201L, "paimon", properties)) {
            PaimonSchemaAtMemo memo = new PaimonSchemaAtMemo(owner, 100);
            List<DataField> fields = new ArrayList<>();
            for (int i = 0; i < 4_000; i++) {
                fields.add(new DataField(i, "col_" + i, DataTypes.INT(), "comment " + i));
            }
            PaimonCatalogOps.PaimonSchemaSnapshot wide = new PaimonCatalogOps.PaimonSchemaSnapshot(
                    fields, Collections.emptyList(), Collections.emptyList());
            AtomicInteger loads = new AtomicInteger();
            for (int i = 0; i < 2; i++) {
                memo.getOrLoad(handle("db", "t"), 5L, () -> {
                    loads.incrementAndGet();
                    return wide;
                });
            }

            Assertions.assertEquals(1, loads.get());
            Assertions.assertEquals(0L, owner.entries().get("paimon-schema-at").metrics().getWeightRejectCount());
        }
    }

    @Test
    public void sameKeyLoadsOnce() {
        PaimonSchemaAtMemo memo = new PaimonSchemaAtMemo(100);
        PaimonTableHandle h = handle("db", "t");
        AtomicInteger loads = new AtomicInteger();

        memo.getOrLoad(h, 5L, () -> {
            loads.incrementAndGet();
            return snap();
        });
        memo.getOrLoad(h, 5L, () -> {
            loads.incrementAndGet();
            return snap();
        });

        // WHY: a repeat (handle, schemaId) must be a memo hit — the whole point of FIX-B-MC2 (restore the
        // legacy cross-query schemaAt hit). MUTATION: never caching -> 2 loads -> red.
        Assertions.assertEquals(1, loads.get(), "the same (handle, schemaId) must load exactly once");
        Assertions.assertEquals(1, memo.size());
    }

    @Test
    public void sysTableNameDistinguishesKey() {
        // Two handles equal in (db, table, branch, schemaId) but differing ONLY in sysTableName.
        PaimonSchemaAtMemo memo = new PaimonSchemaAtMemo(100);
        PaimonTableHandle base = handle("db", "t");
        PaimonTableHandle sys = PaimonTableHandle.forSystemTable("db", "t", "snapshots", false);
        AtomicInteger loads = new AtomicInteger();

        memo.getOrLoad(base, 5L, () -> {
            loads.incrementAndGet();
            return snap();
        });
        memo.getOrLoad(sys, 5L, () -> {
            loads.incrementAndGet();
            return snap();
        });

        // WHY: sysName is part of table identity (a sys table is a distinct table with its own rowType);
        // the key must not collide a base table with its system table. MUTATION: drop sysTableName from
        // MemoKey -> one load -> red.
        Assertions.assertEquals(2, loads.get(), "base and its system table must be distinct memo keys");
    }

    @Test
    public void overflowEvictsAndReReadsNeverStale() {
        // Bound = 2: inserting a 3rd distinct key flushes the map; a previously-cached key then re-loads
        // (a re-read = the pre-fix behavior), proving eviction degrades to a re-read, never a stale value.
        PaimonSchemaAtMemo memo = new PaimonSchemaAtMemo(2);
        AtomicInteger loads = new AtomicInteger();

        memo.getOrLoad(handle("db", "t1"), 1L, () -> {
            loads.incrementAndGet();
            return snap();
        });
        memo.getOrLoad(handle("db", "t2"), 1L, () -> {
            loads.incrementAndGet();
            return snap();
        });
        // size() == 2 == bound -> this insert clears, then puts t3.
        memo.getOrLoad(handle("db", "t3"), 1L, () -> {
            loads.incrementAndGet();
            return snap();
        });
        Assertions.assertEquals(3, loads.get());

        // t1 was flushed by the overflow -> re-loads now (never serves a stale value).
        memo.getOrLoad(handle("db", "t1"), 1L, () -> {
            loads.incrementAndGet();
            return snap();
        });
        Assertions.assertEquals(4, loads.get(), "an evicted key must re-read (never serve a stale value)");
        Assertions.assertTrue(memo.size() <= 2, "the memo must stay bounded");
    }

    @Test
    public void invalidateDropsAllSchemaIdsOfOneTableOnly() {
        PaimonSchemaAtMemo memo = new PaimonSchemaAtMemo(100);
        memo.getOrLoad(handle("db", "t"), 0L, PaimonSchemaAtMemoTest::snap);
        memo.getOrLoad(handle("db", "t"), 1L, PaimonSchemaAtMemoTest::snap);   // same (db,t), other schemaId
        memo.getOrLoad(handle("db", "other"), 0L, PaimonSchemaAtMemoTest::snap);
        memo.getOrLoad(handle("db2", "t"), 0L, PaimonSchemaAtMemoTest::snap);  // same table name, other db
        Assertions.assertEquals(4, memo.size());

        memo.invalidate("db", "t");

        // WHY (Rule 9 / the §3 drop+recreate fix): invalidate must drop EVERY schemaId of (db,t) so a recreate
        // reusing schema 0 with different content cannot serve a stale schema-at memo, while leaving other
        // tables/dbs intact. A mutation matching on schemaId, or matching db only, changes this count.
        Assertions.assertEquals(2, memo.size(), "both (db,t) schemaIds gone; (db,other) and (db2,t) survive");

        AtomicInteger loads = new AtomicInteger();
        memo.getOrLoad(handle("db", "other"), 0L, () -> {
            loads.incrementAndGet();
            return snap();
        });
        memo.getOrLoad(handle("db2", "t"), 0L, () -> {
            loads.incrementAndGet();
            return snap();
        });
        Assertions.assertEquals(0, loads.get(), "unrelated (db,other) and (db2,t) must stay cached hits");
        memo.getOrLoad(handle("db", "t"), 0L, () -> {
            loads.incrementAndGet();
            return snap();
        });
        Assertions.assertEquals(1, loads.get(), "(db,t) must re-read after invalidate");
    }

    @Test
    public void invalidateDbDropsEveryTableOfOneDbOnly() {
        PaimonSchemaAtMemo memo = new PaimonSchemaAtMemo(100);
        memo.getOrLoad(handle("db", "t"), 0L, PaimonSchemaAtMemoTest::snap);
        memo.getOrLoad(handle("db", "t"), 1L, PaimonSchemaAtMemoTest::snap);   // same (db,t), other schemaId
        memo.getOrLoad(handle("db", "other"), 0L, PaimonSchemaAtMemoTest::snap); // same db, other table
        memo.getOrLoad(handle("db2", "t"), 0L, PaimonSchemaAtMemoTest::snap);  // other db
        Assertions.assertEquals(4, memo.size());

        memo.invalidateDb("db");

        // WHY (R2 / the DROP DATABASE + REFRESH DATABASE fix): invalidateDb must drop EVERY table (and every
        // schemaId) of db so a same-name recreate under that db cannot serve a stale time-travel schema, while
        // leaving other dbs intact. A mutation matching (db,table) instead of db-only, or a no-op, changes this.
        Assertions.assertEquals(1, memo.size(), "all of db's entries gone; only (db2,t) survives");

        AtomicInteger loads = new AtomicInteger();
        memo.getOrLoad(handle("db2", "t"), 0L, () -> {
            loads.incrementAndGet();
            return snap();
        });
        Assertions.assertEquals(0, loads.get(), "the other db's entry must stay a cached hit");
        memo.getOrLoad(handle("db", "other"), 0L, () -> {
            loads.incrementAndGet();
            return snap();
        });
        Assertions.assertEquals(1, loads.get(), "a table in the invalidated db must re-read");
    }

    @Test
    public void invalidateAllClearsEverything() {
        PaimonSchemaAtMemo memo = new PaimonSchemaAtMemo(100);
        memo.getOrLoad(handle("db", "t"), 0L, PaimonSchemaAtMemoTest::snap);
        memo.getOrLoad(handle("db2", "t2"), 0L, PaimonSchemaAtMemoTest::snap);
        Assertions.assertEquals(2, memo.size());

        memo.invalidateAll();

        // REFRESH CATALOG parity: the whole memo is dropped (the connector is rebuilt around it too).
        Assertions.assertEquals(0, memo.size(), "invalidateAll must clear the whole memo");
    }
}
