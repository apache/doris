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
import org.apache.doris.connector.lance.LanceZoneMapPruner.FragmentPruningResult;
import org.apache.doris.connector.lance.LanceZoneMapPruner.ZoneMapStatistics;
import org.apache.doris.connector.lance.LanceZoneMapStatisticsReader.ZoneMapIndexReadPlan;
import org.apache.doris.connector.spi.ConnectorType;
import org.apache.doris.connector.spi.pushdown.ConnectorColumnRef;
import org.apache.doris.connector.spi.pushdown.ConnectorComparison;
import org.apache.doris.connector.spi.pushdown.ConnectorLiteral;

import org.apache.arrow.vector.types.pojo.ArrowType;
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
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

class LanceZoneMapStatisticsReaderTest {
    @Test
    void readPlanCombinesSegmentsAndEnforcesTheTotalBudget() {
        List<Index> indexSegments = Arrays.asList(
                indexSegment("id_zonemap", Collections.singletonList(0), 100).build(),
                indexSegment("id_zonemap", Arrays.asList(1, -1), 200).build());
        Optional<ZoneMapIndexReadPlan> readPlan = LanceZoneMapStatisticsReader.planColumnIndexRead(indexSegments,
                7, 300);
        Assertions.assertTrue(readPlan.isPresent());
        Assertions.assertEquals("id_zonemap", readPlan.get().logicalIndexName);
        Assertions.assertEquals(300, readPlan.get().encodedFileBytes);
        Assertions.assertEquals(new HashSet<>(Arrays.asList(0L, 1L, 4_294_967_295L)),
                readPlan.get().coveredFragmentIds);
        Assertions.assertFalse(LanceZoneMapStatisticsReader.planColumnIndexRead(indexSegments, 7, 299).isPresent());
    }

    @Test
    void readPlanRejectsMultipleLogicalZoneMapsButIgnoresOtherIndexes() {
        Index first = indexSegment("id_zonemap", Collections.singletonList(0), 100).build();
        Index second = indexSegment("other_zonemap", Collections.singletonList(1), 100).build();
        Assertions.assertFalse(LanceZoneMapStatisticsReader.planColumnIndexRead(Arrays.asList(first, second),
                7, 300).isPresent());

        Index btree = indexSegment("id_btree", Collections.singletonList(0), 100)
                .indexType(IndexType.BTREE).build();
        Index differentColumn = indexSegment("another_column_zonemap", Collections.singletonList(0), 100)
                .fields(Collections.singletonList(8)).build();
        Optional<ZoneMapIndexReadPlan> readPlan = LanceZoneMapStatisticsReader.planColumnIndexRead(
                Arrays.asList(first, btree, differentColumn), 7, 100);
        Assertions.assertTrue(readPlan.isPresent());
        Assertions.assertEquals("id_zonemap", readPlan.get().logicalIndexName);
        Assertions.assertEquals(100, readPlan.get().encodedFileBytes);
    }

    @Test
    void readPlanRequiresKnownDisjointCoverageAndZoneMapFiles() {
        Index first = indexSegment("id_zonemap", Collections.singletonList(0), 100).build();
        Index overlapping = indexSegment("id_zonemap", Arrays.asList(0, 1), 100).build();
        Assertions.assertFalse(LanceZoneMapStatisticsReader.planColumnIndexRead(Arrays.asList(first, overlapping),
                7, 300).isPresent());
        for (Index unusable : Arrays.asList(
                indexSegment("id_zonemap", null, 100).build(),
                indexSegment("id_zonemap", Collections.singletonList(0), 100).files(null).build(),
                indexSegment("id_zonemap", Collections.singletonList(0), 100)
                        .files(Collections.singletonList(new IndexFile("metadata.json", 10))).build())) {
            Assertions.assertFalse(LanceZoneMapStatisticsReader.planColumnIndexRead(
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
        for (long fragmentId : new long[] {0, 1, 2, 4_294_967_295L}) {
            candidateFragmentPhysicalRows.put(fragmentId, 10L);
        }
        Map<Long, List<ZoneStats>> zonesByFragmentId = LanceZoneMapStatisticsReader.collectCompleteFragmentZones(
                columnZones, new HashSet<>(Arrays.asList(0L, 1L, 3L, 4_294_967_295L)), candidateFragmentPhysicalRows);
        Assertions.assertEquals(new HashSet<>(Arrays.asList(0L, 4_294_967_295L)), zonesByFragmentId.keySet());
    }

    @Test
    void incompleteOrUnindexedFragmentsSurvivePruning() {
        Map<Long, Long> candidateFragmentPhysicalRows = new HashMap<>();
        candidateFragmentPhysicalRows.put(0L, 10L);
        candidateFragmentPhysicalRows.put(1L, 10L);
        candidateFragmentPhysicalRows.put(2L, 10L);
        Map<Long, List<ZoneStats>> zonesByFragmentId = LanceZoneMapStatisticsReader.collectCompleteFragmentZones(
                Arrays.asList(zone(0, 0, 10), zone(1, 0, 4), zone(1, 5, 5)),
                new HashSet<>(Arrays.asList(0L, 1L)), candidateFragmentPhysicalRows);
        ZoneMapStatistics statistics = new ZoneMapStatistics(Collections.singletonMap("id",
                new ColumnZoneMapStatistics("id_zonemap", new ArrowType.Int(64, true), zonesByFragmentId)));
        ConnectorComparison filter = new ConnectorComparison(ConnectorComparison.Operator.EQ,
                new ConnectorColumnRef("id", ConnectorType.of("INT")), ConnectorLiteral.ofLong(200));
        FragmentPruningResult result = statistics.pruneFragments(Arrays.asList(new LanceFragmentInfo(0, 10, 10),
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
