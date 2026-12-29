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

import org.lance.index.scalar.ZoneStats;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.Consumer;
import java.util.function.Function;

/** Loads the missing columns of one plan and publishes only complete physical fragment coverage. */
final class LanceZoneMapStatisticsReader {
    static final int MAX_ZONES_PER_COLUMN = 100_000;

    private final Map<String, ColumnRead> plan;
    private final ZoneMapCache cache;

    LanceZoneMapStatisticsReader(Map<String, ColumnRead> plan, ZoneMapCache cache) {
        this.plan = plan;
        this.cache = cache;
    }

    boolean needsRead() {
        return plan.keySet().stream().anyMatch(cache::needsRead);
    }

    /** On an optional open failure, remember misses and preserve any already loaded columns. */
    Map<String, ColumnZoneMapStatistics> cachedStatistics() {
        return collect(column -> Optional.empty());
    }

    Map<String, ColumnZoneMapStatistics> read(Function<String, List<ZoneStats>> loadZones,
            Consumer<Exception> onFailure) {
        return collect(column -> {
            try {
                String path = LanceIndexInspection.formatFieldPathSegment(column.field.getName());
                List<ZoneStats> zones = loadZones.apply(path);
                // SDK 12 returns the entire column. This bounds retention after decoding.
                if (zones.size() > MAX_ZONES_PER_COLUMN) {
                    return Optional.empty();
                }
                Map<Long, List<ZoneStats>> complete = collectCompleteFragmentZones(zones, column.coveredRows);
                return complete.isEmpty() ? Optional.empty() : Optional.of(new ColumnZoneMapStatistics(
                        column.logicalIndexName, column.field.getType(), complete));
            } catch (Exception e) {
                onFailure.accept(e);
                return Optional.empty();
            }
        });
    }

    private Map<String, ColumnZoneMapStatistics> collect(
            Function<ColumnRead, Optional<ColumnZoneMapStatistics>> loader) {
        Map<String, ColumnZoneMapStatistics> columns = new LinkedHashMap<>();
        plan.forEach((name, column) -> cache.getOrLoad(name, () -> loader.apply(column))
                .ifPresent(stats -> columns.put(LanceZoneMapPruner.normalizeColumnName(name), stats)));
        return columns;
    }

    static Map<Long, List<ZoneStats>> collectCompleteFragmentZones(List<ZoneStats> columnZones,
            Map<Long, Long> coveredRows) {
        Map<Long, List<ZoneStats>> zonesByFragmentId = new HashMap<>();
        for (ZoneStats zoneStats : columnZones) {
            long fragmentId = Integer.toUnsignedLong(zoneStats.getFragmentId());
            if (coveredRows.containsKey(fragmentId)) {
                zonesByFragmentId.computeIfAbsent(fragmentId, ignored -> new ArrayList<>()).add(zoneStats);
            }
        }
        // Statistics built after deletion may have gaps. Prove complete physical coverage before pruning.
        zonesByFragmentId.entrySet().removeIf(entry -> !coversEntireFragment(entry.getValue(),
                coveredRows.get(entry.getKey())));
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
}
