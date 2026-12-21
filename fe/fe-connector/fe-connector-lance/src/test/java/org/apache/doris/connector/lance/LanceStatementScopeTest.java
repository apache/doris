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
import org.apache.doris.connector.lance.LanceZoneMapPruner.ZoneMapStatistics;
import org.apache.doris.connector.spi.ConnectorType;
import org.apache.doris.connector.spi.pushdown.ConnectorColumnRef;
import org.apache.doris.connector.spi.pushdown.ConnectorComparison;
import org.apache.doris.connector.spi.pushdown.ConnectorLiteral;

import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.Schema;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.lance.index.scalar.ZoneStats;

import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.Set;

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
    void zoneMapMemoKeepsTablesSeparateWhenNamesContainKeyDelimiters() {
        LanceTestSession session = new LanceTestSession();
        LanceTableMetadata firstMetadata = zoneMapMetadata("/tmp/first.lance", "b");
        LanceTableMetadata secondMetadata = zoneMapMetadata("/tmp/second.lance", "a@3#b");
        LanceTableHandle first = new LanceTableHandle("default", "t@3#a").withVersion(3);
        LanceTableHandle second = new LanceTableHandle("default", "t").withVersion(3);
        ZoneMapStatistics firstStatistics = zoneMapStatistics(10);
        ZoneMapStatistics secondStatistics = zoneMapStatistics(20);
        LanceStatementScope.sharedZoneMapStatistics(session, first, firstMetadata,
                new LinkedHashSet<>(Arrays.asList("b", "z")), () -> firstStatistics);
        ZoneMapStatistics actual = LanceStatementScope.sharedZoneMapStatistics(session, second, secondMetadata,
                new LinkedHashSet<>(Arrays.asList("a@3#b", "z")), () -> secondStatistics);
        ConnectorComparison predicate = new ConnectorComparison(ConnectorComparison.Operator.EQ,
                new ConnectorColumnRef("z", ConnectorType.of("BIGINT")), ConnectorLiteral.ofLong(20));
        Assertions.assertTrue(actual.pruneFragments(Collections.singletonList(new LanceFragmentInfo(0, 1, 1)),
                Collections.singletonList(predicate)).prunedFragmentIds.isEmpty(),
                "The second table's matching fragment must not be pruned using the first table's bounds");
        Assertions.assertSame(secondStatistics, actual);
        Assertions.assertSame(firstStatistics,
                LanceStatementScope.sharedZoneMapStatistics(session, first, firstMetadata,
                        new LinkedHashSet<>(Arrays.asList("z", "b")),
                        () -> Assertions.fail("The same column set must reuse the first table's statistics")));
    }

    @Test
    void zoneMapMemoKeepsColumnSetsSeparateWhenNamesContainCommas() {
        LanceTestSession session = new LanceTestSession();
        LanceTableHandle handle = new LanceTableHandle("default", "t").withVersion(3);
        LanceTableMetadata metadata = metadata(3);
        ZoneMapStatistics first = zoneMapStatistics(10);
        ZoneMapStatistics second = zoneMapStatistics(10);
        Set<String> firstColumns = new LinkedHashSet<>(Arrays.asList("a,b", "c", "z"));
        Set<String> secondColumns = new LinkedHashSet<>(Arrays.asList("a", "b,c", "z"));
        Assertions.assertSame(first, LanceStatementScope.sharedZoneMapStatistics(session, handle, metadata,
                firstColumns, () -> first));
        Assertions.assertSame(second, LanceStatementScope.sharedZoneMapStatistics(session, handle, metadata,
                secondColumns, () -> second));
    }

    @Test
    void zoneMapMemoEndsWithPlanningWhileTableMetadataSurvives() {
        LanceTestSession session = new LanceTestSession();
        LanceTableHandle handle = new LanceTableHandle("default", "t").withVersion(3);
        LanceTableMetadata metadata = metadata(3);
        LanceStatementScope.sharedMetadata(session, handle, () -> metadata);
        ZoneMapStatistics first = zoneMapStatistics(10);
        Set<String> columns = Collections.singleton("z");
        Assertions.assertSame(first,
                LanceStatementScope.sharedZoneMapStatistics(session, handle, metadata, columns, () -> first));
        Assertions.assertSame(first, LanceStatementScope.sharedZoneMapStatistics(session, handle, metadata, columns,
                () -> Assertions.fail("Planning passes must share the statistics")));
        session.getStatementScope().endPlanning();
        Assertions.assertSame(metadata, LanceStatementScope.sharedMetadata(session, handle,
                () -> Assertions.fail("Ordinary table metadata survives endPlanning")));
        ZoneMapStatistics second = zoneMapStatistics(20);
        Assertions.assertSame(second,
                LanceStatementScope.sharedZoneMapStatistics(session, handle, metadata, columns, () -> second));
    }

    @Test
    void zoneMapMemoKeepsDatabasesSeparate() {
        LanceTestSession session = new LanceTestSession();
        LanceTableMetadata metadata = metadata(3);
        ZoneMapStatistics first = zoneMapStatistics(10);
        ZoneMapStatistics second = zoneMapStatistics(20);
        Set<String> columns = Collections.singleton("z");
        LanceStatementScope.sharedZoneMapStatistics(session, new LanceTableHandle("a:b", "t"), metadata,
                columns, () -> first);
        Assertions.assertSame(second, LanceStatementScope.sharedZoneMapStatistics(session,
                new LanceTableHandle("a", "b:t"), metadata, columns, () -> second));
    }

    @Test
    void zoneMapMemoWithoutStatementRunsTheLoaderEveryTime() {
        for (LanceTestSession session : Arrays.asList(null, LanceTestSession.withoutStatement())) {
            int[] loads = {0};
            for (int i = 0; i < 2; i++) {
                LanceStatementScope.sharedZoneMapStatistics(session, new LanceTableHandle("default", "t"),
                        metadata(3), Collections.singleton("z"), () -> zoneMapStatistics(++loads[0]));
            }
            Assertions.assertEquals(2, loads[0]);
        }
    }

    private static ZoneMapStatistics zoneMapStatistics(long value) {
        return new ZoneMapStatistics(Collections.singletonMap("z",
                new ColumnZoneMapStatistics("z_zonemap", new ArrowType.Int(64, true),
                        Collections.singletonMap(0L, Collections.singletonList(
                                new ZoneStats(0, 0, 1, value, value, 0))))));
    }

    private static LanceTableMetadata zoneMapMetadata(String uri, String firstColumn) {
        ArrowType.Int integer = new ArrowType.Int(64, true);
        return new LanceTableMetadata(new LanceTableAccess(uri, Collections.emptyMap(), false), 3,
                new Schema(Arrays.asList(Field.nullable(firstColumn, integer), Field.nullable("z", integer))),
                Collections.singletonList(new LanceFragmentInfo(0, 1, 1)));
    }

    private static LanceTableMetadata metadata(long version) {
        return new LanceTableMetadata(new LanceTableAccess("/tmp/t.lance", Collections.emptyMap(), false), version,
                new Schema(Collections.emptyList()), Collections.emptyList());
    }
}
