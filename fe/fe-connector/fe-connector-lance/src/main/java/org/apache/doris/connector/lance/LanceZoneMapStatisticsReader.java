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
import org.apache.doris.connector.lance.LanceZoneMapPruner.ColumnZoneMapStatistics;
import org.apache.doris.connector.lance.LanceZoneMapPruner.ZoneMapStatistics;
import org.apache.doris.connector.spi.pushdown.ConnectorExpression;

import org.apache.arrow.vector.types.pojo.Schema;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.lance.Dataset;
import org.lance.Fragment;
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
import java.util.function.Predicate;
import java.util.function.Supplier;

/** Reads ZoneMap statistics from a pinned dataset and retains only complete, usable fragment coverage. */
final class LanceZoneMapStatisticsReader {
    private static final Logger LOG = LogManager.getLogger(LanceZoneMapStatisticsReader.class);
    static final int MAX_ZONES_PER_COLUMN = 100_000;

    private LanceZoneMapStatisticsReader() {
    }

    /** Check recorded costs before opening a dataset or walking any fragment bitmap. */
    static Map<String, ZoneMapIndexReadPlan> planIndexReads(LanceIndexMetadata indexMetadata, Set<String> columns,
            long maxBytes, Predicate<String> needsRead) {
        Map<String, ZoneMapIndexReadPlan> plans = new LinkedHashMap<>();
        for (String column : columns) {
            int fieldId = indexMetadata.getLanceFieldId(column).orElse(-1);
            planColumnIndexRead(indexMetadata, fieldId, maxBytes, needsRead.test(column))
                    .ifPresent(plan -> plans.put(column, plan));
        }
        return plans;
    }

    static ZoneMapStatistics readZoneMapStatistics(Dataset dataset, Schema schema,
            Map<String, ZoneMapIndexReadPlan> plans, long maxBytes, List<ConnectorExpression> predicates,
            BiFunction<String, Supplier<Optional<ColumnZoneMapStatistics>>, Optional<ColumnZoneMapStatistics>> cache) {
        Map<Long, Long> candidates = collectCandidateFragmentPhysicalRows(dataset.getFragments());
        return readPlannedStatistics(schema, selectPlans(plans, candidates, maxBytes, predicates), candidates,
                name -> dataset.getZonemapStats(LanceIndexInspection.formatFieldPathSegment(name)), cache);
    }

    /** No dataset is needed on full hits. On an open failure, remember misses without losing earlier hits. */
    static ZoneMapStatistics readCachedStatistics(Map<String, ZoneMapIndexReadPlan> plans, long maxBytes,
            List<ConnectorExpression> predicates, ZoneMapCache cache) {
        Map<String, Long> columnBytes = new LinkedHashMap<>();
        plans.forEach((name, plan) -> columnBytes.put(name, plan.encodedFileBytes));
        Map<String, ColumnZoneMapStatistics> columns = new LinkedHashMap<>();
        for (String name : LanceZoneMapPruner.selectAffordableColumns(predicates, columnBytes, maxBytes)) {
            cache.getOrLoad(name, Optional::empty)
                    .ifPresent(column -> columns.put(LanceZoneMapPruner.normalizeColumnName(name), column));
        }
        return columns.isEmpty() ? ZoneMapStatistics.EMPTY : new ZoneMapStatistics(columns);
    }

    /** Cached columns must still pay their encoded cost in each scan's AND/OR admission. */
    static Map<String, ZoneMapIndexReadPlan> selectPlans(Map<String, ZoneMapIndexReadPlan> plans,
            Map<Long, Long> candidates, long maxBytes, List<ConnectorExpression> predicates) {
        Map<String, Long> columnBytes = new LinkedHashMap<>();
        plans.forEach((name, plan) -> {
            if (!plan.needsRead || !Collections.disjoint(plan.coveredFragmentIds, candidates.keySet())) {
                columnBytes.put(name, plan.encodedFileBytes);
            }
        });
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
        Map<String, ZoneMapIndexReadPlan> admitted = new LinkedHashMap<>();
        selected.forEach(name -> admitted.put(name, plans.get(name)));
        return admitted;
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
    static Optional<ZoneMapIndexReadPlan> planColumnIndexRead(LanceIndexMetadata metadata,
            int columnFieldId, long readBudgetBytes, boolean needsRead) {
        Optional<LanceIndexSegmentGroup> index = metadata.zoneMapIndex(columnFieldId);
        if (!index.isPresent()) {
            return Optional.empty();
        }
        LanceIndexSegmentGroup match = index.get();
        long totalIndexBytes = 0;
        for (LanceIndexSegmentInfo segment : match.getSegments()) {
            long bytes = segment.getZoneMapBytes();
            if (bytes < 0 || !segment.getFragmentIds().isPresent()) {
                return Optional.empty();
            }
            if (bytes > readBudgetBytes - totalIndexBytes) {
                LOG.info("Skipping Lance ZoneMap statistics read because the index read budget is insufficient: "
                                + "fieldId={}, indexName={}, indexUuid={}, availableBudgetBytes={}, "
                                + "plannedIndexBytes={}, nextIndexFileBytes={}; "
                                + "consider increasing {} in lance.conf",
                        columnFieldId, match.getName(), segment.getUuid(), readBudgetBytes, totalIndexBytes,
                        bytes, LanceConf.CONF_ZONEMAP_PRUNING_MAX_BYTES);
                return Optional.empty();
            }
            totalIndexBytes += bytes;
        }
        Set<Long> covered = needsRead ? new HashSet<>() : Collections.emptySet();
        if (needsRead) {
            for (LanceIndexSegmentInfo segment : match.getSegments()) {
                for (Long fragmentId : segment.getFragmentIds().get()) {
                    if (!covered.add(fragmentId)) {
                        return Optional.empty();
                    }
                }
            }
        }
        return Optional.of(new ZoneMapIndexReadPlan(match.getName(), totalIndexBytes, covered, needsRead));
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
        final boolean needsRead;

        private ZoneMapIndexReadPlan(String logicalIndexName, long encodedFileBytes, Set<Long> coveredFragmentIds,
                boolean needsRead) {
            this.needsRead = needsRead;
            this.logicalIndexName = logicalIndexName;
            this.encodedFileBytes = encodedFileBytes;
            this.coveredFragmentIds = coveredFragmentIds;
        }
    }
}
