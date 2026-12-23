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
import org.apache.doris.connector.spi.pushdown.ConnectorExpression;

import org.apache.arrow.vector.types.pojo.Schema;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.lance.Dataset;
import org.lance.Fragment;
import org.lance.index.Index;
import org.lance.index.IndexFile;
import org.lance.index.IndexType;
import org.lance.index.scalar.ZoneStats;

import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.BiFunction;
import java.util.function.Function;
import java.util.function.Supplier;

/** Reads ZoneMap statistics from a pinned dataset and retains only complete, usable fragment coverage. */
final class LanceZoneMapStatisticsReader {
    private static final Logger LOG = LogManager.getLogger(LanceZoneMapStatisticsReader.class);
    private static final int MAX_ZONES_PER_COLUMN = 100_000;

    private LanceZoneMapStatisticsReader() {
    }

    /**
     * The budget covers encoded index files, not JNI/Java decoded memory. Native I/O and corruption errors
     * propagate to the catalog client; unsupported metadata simply contributes no pruning statistics.
     */
    static ZoneMapStatistics readZoneMapStatistics(Dataset dataset, Schema schema, LanceIndexMetadata indexMetadata,
            Set<String> pruningColumnNames, long maxIndexReadBytes, List<ConnectorExpression> predicates,
            BiFunction<String, Supplier<Optional<ColumnZoneMapStatistics>>, Optional<ColumnZoneMapStatistics>> cache) {
        if (maxIndexReadBytes == 0) {
            return ZoneMapStatistics.EMPTY;
        }
        return readSnapshotStatistics(dataset.getIndexes(),
                () -> collectCandidateFragmentPhysicalRows(dataset.getFragments()), dataset::getZonemapStats,
                schema, indexMetadata, pruningColumnNames, maxIndexReadBytes, predicates, cache);
    }

    static ZoneMapStatistics readSnapshotStatistics(List<Index> indexSegments, Supplier<Map<Long, Long>> candidateRows,
            Function<String, List<ZoneStats>> loadZones, Schema schema, LanceIndexMetadata indexMetadata,
            Set<String> pruningColumnNames, long maxIndexReadBytes, List<ConnectorExpression> predicates,
            BiFunction<String, Supplier<Optional<ColumnZoneMapStatistics>>, Optional<ColumnZoneMapStatistics>> cache) {
        if (indexSegments.stream().anyMatch(indexSegment -> "__lance_frag_reuse".equals(indexSegment.name()))) {
            // Raw zone offsets may refer to fragments before compaction; this API does not remap them.
            return ZoneMapStatistics.EMPTY;
        }
        Map<Long, Long> candidates = candidateRows.get();
        Map<String, ZoneMapIndexReadPlan> plans = planIndexReads(indexSegments, indexMetadata, pruningColumnNames,
                candidates, maxIndexReadBytes, predicates);
        return readPlannedStatistics(schema, plans, candidates, loadZones, cache);
    }

    /** Metadata-only admission precedes both cache lookup and decoding; each scan pays its own byte budget. */
    static Map<String, ZoneMapIndexReadPlan> planIndexReads(List<Index> indexSegments,
            LanceIndexMetadata indexMetadata, Set<String> columns, Map<Long, Long> candidates, long maxBytes,
            List<ConnectorExpression> predicates) {
        Map<String, ZoneMapIndexReadPlan> plans = new LinkedHashMap<>();
        Map<String, Long> columnBytes = new LinkedHashMap<>();
        for (String column : columns) {
            Optional<ZoneMapIndexReadPlan> plan = planColumnIndexRead(indexSegments,
                    indexMetadata.getLanceFieldId(column).orElse(-1), maxBytes);
            if (plan.isPresent() && !Collections.disjoint(plan.get().coveredFragmentIds, candidates.keySet())) {
                plans.put(column, plan.get());
                columnBytes.put(column, plan.get().encodedFileBytes);
            }
        }
        long remainingBytes = maxBytes;
        for (long bytes : columnBytes.values()) {
            if (bytes > remainingBytes) {
                LOG.info("Lance ZoneMap columns exceed the combined index read budget: columns={}, "
                                + "availableBudgetBytes={}; consider increasing {} in lance.conf",
                        columnBytes.keySet(), maxBytes, LanceConf.CONF_ZONEMAP_PRUNING_MAX_BYTES);
                break;
            }
            remainingBytes -= bytes;
        }
        // This greedy pass covers ordinary ORs; it deliberately does not search for an optimal nested plan.
        Set<String> selected = LanceZoneMapPruner.selectAffordableColumns(predicates, columnBytes, maxBytes);
        plans.keySet().retainAll(selected);
        return plans;
    }

    static ZoneMapStatistics readPlannedStatistics(Schema schema, Map<String, ZoneMapIndexReadPlan> plans,
            Map<Long, Long> candidates, Function<String, List<ZoneStats>> loadZones,
            BiFunction<String, Supplier<Optional<ColumnZoneMapStatistics>>, Optional<ColumnZoneMapStatistics>> cache) {
        Map<String, ColumnZoneMapStatistics> columns = new LinkedHashMap<>();
        plans.forEach((name, plan) -> cache.apply(name, () -> {
            List<ZoneStats> zones = loadZones.apply(name);
            // SDK 12 only exposes a full statistics read. This post-decode cap bounds retained
            // statistics and predicate work, not the SDK's peak decoding allocation.
            if (zones.size() > MAX_ZONES_PER_COLUMN) {
                return Optional.empty();
            }
            Map<Long, List<ZoneStats>> byFragment = collectCompleteFragmentZones(zones, plan.coveredFragmentIds,
                    candidates);
            return byFragment.isEmpty() ? Optional.empty()
                    : Optional.of(new ColumnZoneMapStatistics(plan.logicalIndexName,
                            schema.findField(name).getType(), byFragment));
        }).ifPresent(column -> columns.put(LanceZoneMapPruner.normalizeColumnName(name), column)));
        return columns.isEmpty() ? ZoneMapStatistics.EMPTY : new ZoneMapStatistics(columns);
    }

    private static Map<Long, Long> collectCandidateFragmentPhysicalRows(List<Fragment> fragments) {
        Map<Long, Long> candidateFragmentPhysicalRows = new HashMap<>();
        for (Fragment fragment : fragments) {
            // Overlay updates can replace values beyond the original index's bounds.
            if (fragment.metadata().getFiles().equals(fragment.metadata().getReferencedLanceFiles())) {
                candidateFragmentPhysicalRows.put(Integer.toUnsignedLong(fragment.getId()),
                        fragment.metadata().getPhysicalRows());
            }
        }
        return candidateFragmentPhysicalRows;
    }

    /** Plans a bounded read of one logical index, including every segment and its disjoint fragment coverage. */
    static Optional<ZoneMapIndexReadPlan> planColumnIndexRead(List<Index> indexSegments, int columnFieldId,
            long readBudgetBytes) {
        List<Index> columnIndexSegments = new ArrayList<>();
        Set<String> logicalIndexNames = new HashSet<>();
        for (Index indexSegment : indexSegments) {
            if (indexSegment.indexType() == IndexType.ZONEMAP && !indexSegment.fields().isEmpty()
                    && indexSegment.fields().get(0) == columnFieldId) {
                columnIndexSegments.add(indexSegment);
                logicalIndexNames.add(indexSegment.name());
            }
        }
        // getZonemapStats(column) chooses the first logical ZoneMap without identifying it in its result.
        if (logicalIndexNames.size() != 1) {
            return Optional.empty();
        }
        Set<Long> coveredFragmentIds = new HashSet<>();
        long totalIndexBytes = 0;
        for (Index indexSegment : columnIndexSegments) {
            if (!indexSegment.fragments().isPresent() || !indexSegment.getFiles().isPresent()) {
                return Optional.empty();
            }
            for (Integer fragmentId : indexSegment.fragments().get()) {
                if (!coveredFragmentIds.add(Integer.toUnsignedLong(fragmentId))) {
                    return Optional.empty();
                }
            }
            boolean hasZoneMapDataFile = false;
            for (IndexFile indexFile : indexSegment.getFiles().get()) {
                if (!"zonemap.lance".equals(indexFile.getPath())) {
                    continue;
                }
                hasZoneMapDataFile = true;
                if (indexFile.getSizeBytes() > readBudgetBytes - totalIndexBytes) {
                    LOG.info("Skipping Lance ZoneMap statistics read because the index read budget is insufficient: "
                                    + "fieldId={}, indexName={}, indexUuid={}, availableBudgetBytes={}, "
                                    + "plannedIndexBytes={}, nextIndexFileBytes={}; "
                                    + "consider increasing {} in lance.conf",
                            columnFieldId, indexSegment.name(), indexSegment.uuid(), readBudgetBytes,
                            totalIndexBytes, indexFile.getSizeBytes(), LanceConf.CONF_ZONEMAP_PRUNING_MAX_BYTES);
                    return Optional.empty();
                }
                totalIndexBytes += indexFile.getSizeBytes();
            }
            if (!hasZoneMapDataFile) {
                return Optional.empty();
            }
        }
        return Optional.of(new ZoneMapIndexReadPlan(logicalIndexNames.iterator().next(), totalIndexBytes,
                coveredFragmentIds));
    }

    static Map<Long, List<ZoneStats>> collectCompleteFragmentZones(List<ZoneStats> columnZones,
            Set<Long> coveredFragmentIds, Map<Long, Long> candidateFragmentPhysicalRows) {
        Map<Long, List<ZoneStats>> zonesByFragmentId = new HashMap<>();
        for (ZoneStats zoneStats : columnZones) {
            long fragmentId = Integer.toUnsignedLong(zoneStats.getFragmentId());
            if (candidateFragmentPhysicalRows.containsKey(fragmentId) && coveredFragmentIds.contains(fragmentId)) {
                zonesByFragmentId.computeIfAbsent(fragmentId, ignored -> new ArrayList<>()).add(zoneStats);
            }
        }
        // Statistics built after deletion may have gaps. Prove complete physical coverage before pruning.
        zonesByFragmentId.entrySet().removeIf(entry -> !coversEntireFragment(entry.getValue(),
                candidateFragmentPhysicalRows.get(entry.getKey())));
        return zonesByFragmentId;
    }

    static boolean coversEntireFragment(List<ZoneStats> fragmentZones, long fragmentPhysicalRows) {
        fragmentZones.sort(Comparator.comparingLong(ZoneStats::getZoneStart));
        long coveredRowEnd = 0;
        for (ZoneStats zoneStats : fragmentZones) {
            if (zoneStats.getZoneStart() != coveredRowEnd || zoneStats.getZoneLength() <= 0
                    || zoneStats.getZoneLength() > fragmentPhysicalRows - coveredRowEnd) {
                return false;
            }
            coveredRowEnd += zoneStats.getZoneLength();
        }
        return coveredRowEnd == fragmentPhysicalRows;
    }

    /** The metadata needed to identify, budget and validate the next getZonemapStats(column) call. */
    static final class ZoneMapIndexReadPlan {
        final String logicalIndexName;
        final long encodedFileBytes;
        final Set<Long> coveredFragmentIds;

        private ZoneMapIndexReadPlan(String logicalIndexName, long encodedFileBytes, Set<Long> coveredFragmentIds) {
            this.logicalIndexName = logicalIndexName;
            this.encodedFileBytes = encodedFileBytes;
            this.coveredFragmentIds = coveredFragmentIds;
        }
    }
}
