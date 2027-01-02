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

package org.apache.doris.connector.lance;

import org.apache.doris.connector.lance.LanceZoneMapPruner.ColumnZoneMapStatistics;

import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Schema;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.lance.index.scalar.ZoneStats;

import java.util.Arrays;
import java.util.Collections;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;

class LanceStatementScopeTest {

    /**
     * Statement-scoped values are keyed by (catalog, db, table, queryId) plus a connector-owned namespace.
     * Inside a heterogeneous gateway two connectors serve tables in one statement, so a namespace not
     * starting with the connector's type name could hand one connector the other's memoized object.
     */
    @Test
    void namespaceIsPrefixedWithTheConnectorType() {
        String type = new LanceConnectorProvider().getType();
        for (String namespace : Arrays.asList(LanceStatementScope.TABLE_METADATA_NAMESPACE,
                LanceStatementScope.INDEX_METADATA_NAMESPACE, LanceStatementScope.FILE_METADATA_NAMESPACE,
                LanceStatementScope.ZONEMAP_STATISTICS_NAMESPACE,
                LanceMetadataMetrics.TABLE_METRICS_NAMESPACE, LanceMetadataMetrics.SCAN_PROFILES_KEY_PREFIX)) {
            Assertions.assertTrue(namespace.startsWith(type + "."),
                    "Namespace '" + namespace + "' must start with the connector type '" + type + ".'");
        }
    }

    /** The query-begin pin reads the newest version; the pinned reads after it must not read it again. */
    @Test
    void newestVersionReadServesThePinnedReadsOfTheStatement() {
        LanceTestSession session = new LanceTestSession();
        LanceTableHandle handle = new LanceTableHandle("default", "t");
        LanceTableMetadata latest = metadata(5);
        int[] reads = {0};
        Assertions.assertSame(latest, LanceStatementScope.sharedMetadata(session, handle, () -> {
            reads[0]++;
            return latest;
        }));
        Assertions.assertSame(latest, LanceStatementScope.sharedMetadata(session, handle.withVersion(5),
                () -> Assertions.fail("version 5 was already read by this statement")));
        Assertions.assertSame(latest, LanceStatementScope.sharedMetadata(session, handle,
                () -> Assertions.fail("the newest version was already read by this statement")));
        Assertions.assertEquals(1, reads[0]);
        // Another version is another read.
        LanceTableMetadata older = metadata(4);
        Assertions.assertSame(older, LanceStatementScope.sharedMetadata(session, handle.withVersion(4), () -> {
            reads[0]++;
            return older;
        }));
        Assertions.assertEquals(2, reads[0]);
    }

    @Test
    void nullSessionRunsTheLoaderEveryTime() {
        int[] loads = {0};
        for (int i = 0; i < 3; i++) {
            LanceStatementScope.sharedMetadata(null, new LanceTableHandle("default", "t"), () -> {
                loads[0]++;
                return metadata(1);
            });
        }
        Assertions.assertEquals(3, loads[0]);
    }

    @Test
    void zoneMapMemoSharesColumnsAcrossOverlappingScanRequests() {
        LanceTestSession session = new LanceTestSession();
        LanceTableHandle handle = new LanceTableHandle("default", "t");
        LanceTableMetadata metadata = metadata(3);
        int[] loads = {0};
        Optional<ColumnZoneMapStatistics> first = sharedZoneMapStatistics(session, handle,
                metadata, "a", () -> {
                    loads[0]++;
                    return columnStatistics(10);
                });
        sharedZoneMapStatistics(session, handle, metadata, "b", () -> {
            loads[0]++;
            return columnStatistics(20);
        });
        Assertions.assertSame(first, sharedZoneMapStatistics(session, handle, metadata, "a",
                () -> Assertions.fail("The a column is shared by {a} and {a,b}")));
        Assertions.assertEquals(2, loads[0]);
    }

    @Test
    void zoneMapMemoKeepsAllSnapshotCoordinatesAndColumnNamesSeparate() {
        LanceTestSession session = new LanceTestSession();
        LanceTableMetadata metadata = metadata(3);
        Optional<ColumnZoneMapStatistics> first = columnStatistics(10);
        Optional<ColumnZoneMapStatistics> second = columnStatistics(20);
        sharedZoneMapStatistics(session, new LanceTableHandle("a:b", "t"), metadata,
                "z", () -> first);
        Assertions.assertSame(second, sharedZoneMapStatistics(session,
                new LanceTableHandle("a", "b:t"), metadata, "z", () -> second));
        Assertions.assertSame(second, sharedZoneMapStatistics(session,
                new LanceTableHandle("a:b", "t"), metadata(4), "z", () -> second));
        Assertions.assertSame(second, sharedZoneMapStatistics(session,
                new LanceTableHandle("a:b", "t"), metadata, "z,c", () -> second));
        LanceTableMetadata branchMetadata = new LanceTableMetadata(metadata.getAccess().onBranch("main",
                "file:///unused.lance/tree/main"), metadata.getVersion(), metadata.getSchema(), metadata.getFragments(),
                Collections.emptyList());
        Assertions.assertSame(second, sharedZoneMapStatistics(session,
                new LanceTableHandle("a:b", "t"), branchMetadata, "z", () -> second));
        sharedZoneMapStatistics(session, new LanceTableHandle("default", "t@3#a"), metadata,
                "b,z", () -> first);
        Assertions.assertSame(second, sharedZoneMapStatistics(session,
                new LanceTableHandle("default", "t"), metadata, "a@3#b,z", () -> second));
    }

    @Test
    void zoneMapMemoEndsWithPlanningWhileTableMetadataSurvives() {
        LanceTestSession session = new LanceTestSession();
        LanceTableHandle handle = new LanceTableHandle("default", "t").withVersion(3);
        LanceTableMetadata metadata = metadata(3);
        LanceStatementScope.sharedMetadata(session, handle, () -> metadata);
        Optional<ColumnZoneMapStatistics> first = columnStatistics(10);
        Assertions.assertSame(first,
                sharedZoneMapStatistics(session, handle, metadata, "z", () -> first));
        Assertions.assertSame(first, sharedZoneMapStatistics(session, handle, metadata, "z",
                () -> Assertions.fail("Planning passes must share the statistics")));
        session.getStatementScope().endPlanning();
        Assertions.assertSame(metadata, LanceStatementScope.sharedMetadata(session, handle,
                () -> Assertions.fail("Ordinary table metadata survives endPlanning")));
        Optional<ColumnZoneMapStatistics> second = columnStatistics(20);
        Assertions.assertSame(second,
                sharedZoneMapStatistics(session, handle, metadata, "z", () -> second));
    }

    @Test
    void zoneMapMemoWithoutStatementRunsTheLoaderEveryTime() {
        for (LanceTestSession session : Arrays.asList(null, LanceTestSession.withoutStatement())) {
            int[] loads = {0};
            for (int i = 0; i < 2; i++) {
                sharedZoneMapStatistics(session, new LanceTableHandle("default", "t"),
                        metadata(3), "z", () -> columnStatistics(++loads[0]));
            }
            Assertions.assertEquals(2, loads[0]);
        }
    }

    @Test
    void unusableColumnStatisticsAreMemoized() {
        LanceTestSession session = new LanceTestSession();
        LanceTableHandle handle = new LanceTableHandle("default", "t");
        sharedZoneMapStatistics(session, handle, metadata(3), "z", Optional::empty);
        Assertions.assertFalse(sharedZoneMapStatistics(session, handle, metadata(3), "z",
                () -> Assertions.fail("Do not reread unusable statistics")).isPresent());
    }

    @Test
    void planningBudgetIsSharedAcrossSnapshotsAndKeepsPreviousHits() {
        AtomicInteger remaining = new AtomicInteger(2);
        LanceStatementScope.ZoneMapCache first = new LanceStatementScope.ZoneMapCache(remaining);
        LanceStatementScope.ZoneMapCache second = new LanceStatementScope.ZoneMapCache(remaining);
        Optional<ColumnZoneMapStatistics> one = columnStatistics(1);
        Optional<ColumnZoneMapStatistics> two = Optional.of(new ColumnZoneMapStatistics("two",
                new ArrowType.Int(64, true), Collections.singletonMap(0L, Arrays.asList(
                        new ZoneStats(0, 0, 1, 1L, 1L, 0), new ZoneStats(0, 1, 1, 2L, 2L, 0)))));
        Assertions.assertSame(one, first.getOrLoad("a", () -> one));
        Assertions.assertFalse(second.getOrLoad("b", () -> two).isPresent());
        Assertions.assertFalse(second.needsRead("b"));
        Assertions.assertSame(one, second.getOrLoad("c", () -> one));
        Assertions.assertFalse(first.needsRead("d"));
        Assertions.assertFalse(first.getOrLoad("d", () -> Assertions.fail("Budget exhausted")).isPresent());
        Assertions.assertSame(one, first.getOrLoad("a", () -> Assertions.fail("Must keep earlier columns")));
    }

    private static Optional<ColumnZoneMapStatistics> sharedZoneMapStatistics(LanceTestSession session,
            LanceTableHandle handle, LanceTableMetadata metadata, String name,
            Supplier<Optional<ColumnZoneMapStatistics>> loader) {
        return LanceStatementScope.zoneMapCache(session, handle, metadata).getOrLoad(name, loader);
    }

    private static Optional<ColumnZoneMapStatistics> columnStatistics(long value) {
        return Optional.of(new ColumnZoneMapStatistics("z_zonemap", new ArrowType.Int(64, true),
                Collections.singletonMap(0L, Collections.singletonList(new ZoneStats(0, 0, 1, value, value, 0)))));
    }

    private static LanceTableMetadata metadata(long version) {
        return new LanceTableMetadata(new LanceTableAccess("/tmp/t.lance", Collections.emptyMap(), false), version,
                new Schema(Collections.emptyList()), Collections.emptyList(), Collections.emptyList());
    }
}
