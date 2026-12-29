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

import org.apache.doris.connector.lance.LanceStatementScope.ZoneMapCache;
import org.apache.doris.connector.lance.LanceZoneMapPlanner.ColumnRead;
import org.apache.doris.connector.lance.LanceZoneMapPruner.ColumnZoneMapStatistics;
import org.apache.doris.connector.lance.LanceZoneMapPruner.FragmentPruningResult;
import org.apache.doris.connector.spi.ConnectorType;
import org.apache.doris.connector.spi.pushdown.ConnectorAnd;
import org.apache.doris.connector.spi.pushdown.ConnectorColumnRef;
import org.apache.doris.connector.spi.pushdown.ConnectorComparison;
import org.apache.doris.connector.spi.pushdown.ConnectorExpression;
import org.apache.doris.connector.spi.pushdown.ConnectorLiteral;
import org.apache.doris.connector.spi.pushdown.ConnectorOr;

import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.Schema;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.lance.index.Index;
import org.lance.index.IndexFile;
import org.lance.index.IndexType;
import org.lance.index.scalar.ZoneStats;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.stream.Collectors;

class LanceZoneMapStatisticsReaderTest {
    private final LanceTableMetadata table = table(admissionSchema(),
            Collections.singletonList(new LanceFragmentInfo(0, 10, 10)));
    private final ZoneMapCache cache = LanceStatementScope.zoneMapCache(new LanceTestSession(),
            new LanceTableHandle("default", "t"), table);

    private static LanceTableMetadata table(Schema schema, List<LanceFragmentInfo> fragments) {
        return new LanceTableMetadata(new LanceTableAccess("file:///unused.lance", Collections.emptyMap(), false),
                3, schema, fragments, Collections.emptyList());
    }

    private LanceZoneMapPlanner planner(LanceTableMetadata snapshot, LanceIndexMetadata indexes, long maxBytes) {
        return new LanceZoneMapPlanner(snapshot, indexes, new LancePredicateConverter(snapshot.getSchema()), cache,
                maxBytes);
    }

    private Map<String, ColumnRead> plan(long maxBytes, ConnectorExpression... predicates) {
        return planner(table, admissionMetadata(false), maxBytes).plan(Arrays.asList(predicates));
    }

    @Test
    void fragmentReuseRejectsOtherwisePrunableRawOffsetsBeforeLoadingStatistics() {
        List<ConnectorExpression> predicates = Collections.singletonList(equalsOne("a"));
        Assertions.assertEquals(Collections.singleton("a"),
                planner(table, admissionMetadata(false), 100).plan(predicates).keySet());
        Assertions.assertTrue(planner(table, admissionMetadata(true), 100).plan(predicates).isEmpty());
    }

    @Test
    void oversizedColumnLeavesAllFourSlotsForAffordableConjuncts() {
        List<Field> fields = new ArrayList<>();
        List<LanceIndexSegmentInfo> segments = new ArrayList<>();
        Map<String, Integer> ids = new LinkedHashMap<>();
        List<ConnectorExpression> predicates = new ArrayList<>();
        for (int i = 0; i < 5; i++) {
            String name = "c" + i;
            fields.add(Field.nullable(name, new ArrowType.Int(64, true)));
            ids.put(name, i);
            segments.add(new LanceIndexSegmentInfo(new UUID(0, i), name + "_zonemap",
                    Collections.singletonList(i), Collections.singletonList(0L), IndexType.ZONEMAP, null,
                    i == 0 ? 401 : 100));
            predicates.add(equalsOne(name));
        }
        LanceIndexMetadata indexes = new LanceIndexMetadata(ids, segments);
        LanceTableMetadata snapshot = table(new Schema(fields), table.getFragments());
        Assertions.assertEquals(new HashSet<>(Arrays.asList("c1", "c2", "c3", "c4")),
                planner(snapshot, indexes, 400).plan(predicates).keySet());
    }

    @Test
    void byteAdmissionDropsPartialOrAndKeepsIndependentAndBeforeLoading() {
        ConnectorExpression or = new ConnectorOr(Arrays.asList(equalsOne("a"), equalsOne("b")));
        Map<String, ColumnRead> columns = plan(150, new ConnectorAnd(Arrays.asList(or, equalsOne("c"))));
        Assertions.assertEquals(Collections.singleton("c"), columns.keySet());
        List<String> reads = new ArrayList<>();
        new LanceZoneMapStatisticsReader(columns, cache).read(name -> {
            reads.add(name);
            return Collections.singletonList(zone(0, 0, 10));
        }, Assertions::fail);
        Assertions.assertEquals(Collections.singletonList("c"), reads);
        Assertions.assertEquals(new HashSet<>(Arrays.asList("a", "b")), plan(200, or).keySet());
        Assertions.assertTrue(plan(199, or).isEmpty());
    }

    @Test
    void noEligibleCoverageNeverLoadsOrCachesStatistics() {
        LanceTableMetadata snapshot = table(admissionSchema(), Arrays.asList(new LanceFragmentInfo(0, 10, 10, true),
                new LanceFragmentInfo(2, 10, 10)));
        Map<String, ColumnRead> columns = planner(snapshot, admissionMetadata(false), 100)
                .plan(Collections.singletonList(equalsOne("a")));
        Assertions.assertTrue(columns.isEmpty(), "The bitmap covers only fragment 0, which has an overlay");
        Assertions.assertFalse(new LanceZoneMapStatisticsReader(columns, cache).needsRead());
        Assertions.assertTrue(cache.needsRead("a"));
    }

    @Test
    void incompleteCoverageDoesNotPublishAnEmptyColumn() {
        LanceZoneMapStatisticsReader reader = new LanceZoneMapStatisticsReader(plan(100, equalsOne("a")), cache);
        Assertions.assertTrue(reader.read(name -> Collections.singletonList(zone(0, 0, 9)),
                Assertions::fail).isEmpty());
        Assertions.assertFalse(reader.needsRead());
    }

    @Test
    void overlappingScansShareColumnLoadsWithoutBypassingByteAdmission() {
        Map<String, Integer> reads = new HashMap<>();
        for (List<ConnectorExpression> predicates : Arrays.asList(Collections.singletonList(equalsOne("a")),
                Arrays.asList(equalsOne("a"), equalsOne("b")))) {
            Map<String, ColumnRead> columns = planner(table, admissionMetadata(false), 200).plan(predicates);
            LanceZoneMapStatisticsReader reader = new LanceZoneMapStatisticsReader(columns, cache);
            Map<String, ColumnZoneMapStatistics> statistics = reader.read(name -> {
                reads.merge(name, 1, Integer::sum);
                return Collections.singletonList(new ZoneStats(0, 0, 10, "a".equals(name) ? 2L : 0L, 9L, 0));
            }, Assertions::fail);
            Assertions.assertEquals(Collections.singleton(0L), new LanceZoneMapPruner(statistics)
                    .pruneFragments(table.getFragments(), predicates).prunedFragmentIds);
        }
        Assertions.assertEquals(Integer.valueOf(1), reads.get("a"));
        Assertions.assertEquals(Integer.valueOf(1), reads.get("b"));
        ConnectorExpression or = new ConnectorOr(Arrays.asList(equalsOne("a"), equalsOne("b")));
        LanceZoneMapStatisticsReader cached = new LanceZoneMapStatisticsReader(plan(200, or), cache);
        Assertions.assertFalse(cached.needsRead());
        Assertions.assertEquals(2, cached.cachedStatistics().size());
        Assertions.assertTrue(plan(150, or).isEmpty(), "Cached columns must still pay the combined cost");
    }

    @Test
    void repeatedReferencesResolveToOnePhysicalColumnAndOneCharge() {
        Map<String, ColumnRead> columns = plan(200, equalsOne("A"), equalsOne("a"), equalsOne("b"));
        Assertions.assertEquals(Arrays.asList("a", "b"), new ArrayList<>(columns.keySet()));
    }

    @Test
    void optionalOpenFailureKeepsCachedColumnsAndRecordsOnlyAdmittedMisses() {
        LanceZoneMapStatisticsReader first = new LanceZoneMapStatisticsReader(plan(100, equalsOne("a")), cache);
        first.read(name -> Collections.singletonList(zone(0, 0, 10)), Assertions::fail);
        LanceZoneMapStatisticsReader mixed = new LanceZoneMapStatisticsReader(
                plan(200, equalsOne("a"), equalsOne("b"), equalsOne("c")), cache);
        Assertions.assertTrue(mixed.needsRead());
        Assertions.assertEquals(Collections.singleton("a"), mixed.cachedStatistics().keySet());
        Assertions.assertFalse(mixed.needsRead());
        Assertions.assertTrue(cache.needsRead("c"), "The over-budget column was never attempted");
    }

    private static Schema admissionSchema() {
        return new Schema(Arrays.asList(Field.nullable("a", new ArrowType.Int(64, true)),
                Field.nullable("b", new ArrowType.Int(64, true)), Field.nullable("c", new ArrowType.Int(64, true))));
    }

    private static LanceIndexMetadata admissionMetadata(boolean fragmentReuse) {
        Map<String, Integer> ids = new LinkedHashMap<>();
        ids.put("a", 7);
        ids.put("b", 8);
        ids.put("c", 9);
        return new LanceIndexMetadata(true, ids, segments(admissionIndexes()), fragmentReuse);
    }

    private static List<Index> admissionIndexes() {
        return Arrays.asList(indexSegment("a_zonemap", Collections.singletonList(0), 100).build(),
                indexSegment("b_zonemap", Collections.singletonList(0), 100).fields(Collections.singletonList(8)).build(),
                indexSegment("c_zonemap", Collections.singletonList(0), 100).fields(Collections.singletonList(9)).build());
    }

    private static List<LanceIndexSegmentInfo> segments(List<Index> indexes) {
        return indexes.stream().map(index -> LanceIndexMetadata.segmentInfo(index, index.name(), index.fields(), null))
                .collect(Collectors.toList());
    }

    private Optional<ColumnRead> planColumnIndexRead(List<Index> indexes, int fieldId, long limit) {
        LanceIndexMetadata metadata = new LanceIndexMetadata(Collections.singletonMap("a", fieldId), segments(indexes));
        LanceTableMetadata snapshot = table(admissionSchema(), Arrays.asList(new LanceFragmentInfo(0, 10, 10),
                new LanceFragmentInfo(1, 10, 10), new LanceFragmentInfo(4_294_967_295L, 10, 10)));
        return Optional.ofNullable(planner(snapshot, metadata, limit)
                .plan(Collections.singletonList(equalsOne("a"))).get("a"));
    }

    private static ConnectorExpression equalsOne(String name) {
        return new ConnectorComparison(ConnectorComparison.Operator.EQ,
                new ConnectorColumnRef(name, ConnectorType.of("BIGINT")), ConnectorLiteral.ofLong(1));
    }

    @Test
    void readPlanCombinesSegmentsAndEnforcesTheTotalBudget() {
        List<Index> indexSegments = Arrays.asList(
                indexSegment("id_zonemap", Collections.singletonList(0), 100).build(),
                indexSegment("id_zonemap", Arrays.asList(1, -1), 200).build());
        Optional<ColumnRead> readPlan = planColumnIndexRead(indexSegments,
                7, 300);
        Assertions.assertTrue(readPlan.isPresent());
        Assertions.assertEquals("id_zonemap", readPlan.get().logicalIndexName);
        Assertions.assertEquals(300, readPlan.get().encodedFileBytes);
        Assertions.assertEquals(new HashSet<>(Arrays.asList(0L, 1L, 4_294_967_295L)),
                readPlan.get().coveredRows.keySet());
        Assertions.assertFalse(planColumnIndexRead(indexSegments, 7, 299).isPresent());
    }

    @Test
    void readPlanRejectsMultipleLogicalZoneMapsButIgnoresOtherIndexes() {
        Index first = indexSegment("id_zonemap", Collections.singletonList(0), 100).build();
        Index second = indexSegment("other_zonemap", Collections.singletonList(1), 100).build();
        Assertions.assertFalse(planColumnIndexRead(Arrays.asList(first, second),
                7, 300).isPresent());

        Index btree = indexSegment("id_btree", Collections.singletonList(0), 100)
                .indexType(IndexType.BTREE).build();
        Index differentColumn = indexSegment("another_column_zonemap", Collections.singletonList(0), 100)
                .fields(Collections.singletonList(8)).build();
        Optional<ColumnRead> readPlan = planColumnIndexRead(
                Arrays.asList(first, btree, differentColumn), 7, 100);
        Assertions.assertTrue(readPlan.isPresent());
        Assertions.assertEquals("id_zonemap", readPlan.get().logicalIndexName);
        Assertions.assertEquals(100, readPlan.get().encodedFileBytes);
    }

    @Test
    void readPlanRequiresKnownDisjointCoverageAndZoneMapFiles() {
        Index first = indexSegment("id_zonemap", Collections.singletonList(0), 100).build();
        Index overlapping = indexSegment("id_zonemap", Arrays.asList(0, 1), 100).build();
        Assertions.assertFalse(planColumnIndexRead(Arrays.asList(first, overlapping),
                7, 300).isPresent());
        for (Index unusable : Arrays.asList(
                indexSegment("id_zonemap", null, 100).build(),
                indexSegment("id_zonemap", Collections.singletonList(0), 100).files(null).build(),
                indexSegment("id_zonemap", Collections.singletonList(0), 100)
                        .files(Collections.singletonList(new IndexFile("metadata.json", 10))).build())) {
            Assertions.assertFalse(planColumnIndexRead(
                    Collections.singletonList(unusable), 7, 300).isPresent());
        }
    }

    @Test
    void fragmentCoverageRequiresContinuousPhysicalRows() {
        Assertions.assertTrue(LanceZoneMapStatisticsReader.coversEntireFragment(new ArrayList<>(Arrays.asList(
                zone(0, 5, 5), zone(0, 0, 5))), 10));
        for (List<ZoneStats> incomplete : Arrays.asList(
                Collections.singletonList(zone(0, 1, 9)),
                Collections.singletonList(zone(0, 0, 9)),
                Arrays.asList(zone(0, 0, 4), zone(0, 5, 5)),
                Arrays.asList(zone(0, 0, 6), zone(0, 5, 5)),
                Arrays.asList(zone(0, 0, 0), zone(0, 0, 10)),
                Collections.singletonList(zone(0, 0, 11)))) {
            Assertions.assertFalse(LanceZoneMapStatisticsReader.coversEntireFragment(new ArrayList<>(incomplete), 10));
        }
    }

    @Test
    void zoneGroupingKeepsOnlyCompleteCoveredCandidateFragments() {
        List<ZoneStats> columnZones = Arrays.asList(zone(0, 0, 10), zone(1, 0, 4), zone(1, 5, 5),
                zone(2, 0, 10), zone(3, 0, 10), zone(-1, 0, 10));
        Map<Long, Long> candidateFragmentPhysicalRows = new HashMap<>();
        for (long fragmentId : new long[] {0, 1, 4_294_967_295L}) {
            candidateFragmentPhysicalRows.put(fragmentId, 10L);
        }
        Map<Long, List<ZoneStats>> zonesByFragmentId = LanceZoneMapStatisticsReader.collectCompleteFragmentZones(
                columnZones, candidateFragmentPhysicalRows);
        Assertions.assertEquals(new HashSet<>(Arrays.asList(0L, 4_294_967_295L)), zonesByFragmentId.keySet());
    }

    @Test
    void incompleteOrUnindexedFragmentsSurvivePruning() {
        Map<Long, Long> candidateFragmentPhysicalRows = new HashMap<>();
        candidateFragmentPhysicalRows.put(0L, 10L);
        candidateFragmentPhysicalRows.put(1L, 10L);
        Map<Long, List<ZoneStats>> zonesByFragmentId = LanceZoneMapStatisticsReader.collectCompleteFragmentZones(
                Arrays.asList(zone(0, 0, 10), zone(1, 0, 4), zone(1, 5, 5)),
                candidateFragmentPhysicalRows);
        LanceZoneMapPruner pruner = new LanceZoneMapPruner(Collections.singletonMap("id",
                new ColumnZoneMapStatistics("id_zonemap", new ArrowType.Int(64, true), zonesByFragmentId)));
        ConnectorComparison filter = new ConnectorComparison(ConnectorComparison.Operator.EQ,
                new ConnectorColumnRef("id", ConnectorType.of("INT")), ConnectorLiteral.ofLong(200));
        FragmentPruningResult result = pruner.pruneFragments(Arrays.asList(new LanceFragmentInfo(0, 10, 10),
                new LanceFragmentInfo(1, 10, 10), new LanceFragmentInfo(2, 10, 10)), Collections.singletonList(filter));
        Assertions.assertEquals(Collections.singleton(0L), result.prunedFragmentIds);
        Assertions.assertEquals(Collections.singleton("id_zonemap"), result.evaluatedIndexNames);
    }

    private static Index.Builder indexSegment(String indexName, List<Integer> fragmentIds, long encodedFileBytes) {
        return Index.builder().uuid(UUID.randomUUID()).name(indexName).fields(Collections.singletonList(7))
                .indexType(IndexType.ZONEMAP).fragments(fragmentIds)
                .files(Collections.singletonList(new IndexFile("zonemap.lance", encodedFileBytes)));
    }

    private static ZoneStats zone(int fragmentId, long zoneStart, long zoneLength) {
        return new ZoneStats(fragmentId, zoneStart, zoneLength, 0L, 9L, 0);
    }
}
