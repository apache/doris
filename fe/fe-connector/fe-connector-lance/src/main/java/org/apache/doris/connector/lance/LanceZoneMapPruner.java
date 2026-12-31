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

import org.apache.doris.connector.spi.pushdown.ConnectorAnd;
import org.apache.doris.connector.spi.pushdown.ConnectorColumnRef;
import org.apache.doris.connector.spi.pushdown.ConnectorExpression;
import org.apache.doris.connector.spi.pushdown.ConnectorOr;

import org.apache.arrow.vector.types.pojo.ArrowType;
import org.lance.index.scalar.ZoneStats;

import java.util.Collections;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeSet;

/** Whole-fragment pruning only: unknown bounds always retain the fragment and BE rechecks the full filter. */
final class LanceZoneMapPruner {
    private static final int MAX_PREDICATE_DEPTH = 32;
    // Charge expression visits, zone visits and each comparison (including every IN option).
    private static final int MAX_EVALUATION_WORK = 1_000_000;

    private final Map<String, ColumnZoneMapStatistics> columnStatisticsByName;

    LanceZoneMapPruner(Map<String, ColumnZoneMapStatistics> columnStatisticsByName) {
        this.columnStatisticsByName = columnStatisticsByName;
    }

    FragmentPruningResult pruneFragments(List<LanceFragmentInfo> visibleFragments,
            List<ConnectorExpression> pushedConjuncts) {
        return pruneFragments(visibleFragments, pushedConjuncts, MAX_EVALUATION_WORK);
    }

    FragmentPruningResult pruneFragments(List<LanceFragmentInfo> visibleFragments,
            List<ConnectorExpression> pushedConjuncts, int maxWork) {
        // A zero byte budget or unusable indexes leave no statistics that can exclude a fragment.
        if (columnStatisticsByName.isEmpty()) {
            return FragmentPruningResult.EMPTY;
        }
        Set<Long> prunedFragmentIds = new HashSet<>();
        Set<String> evaluatedIndexNames = new HashSet<>();
        EvaluationContext context = new EvaluationContext(maxWork);
        for (LanceFragmentInfo fragment : visibleFragments) {
            if (context.isExhausted()) {
                break;
            }
            for (ConnectorExpression predicate : pushedConjuncts) {
                if (!fragmentMayMatch(predicate, fragment.getId(), 0, evaluatedIndexNames, context)) {
                    prunedFragmentIds.add(fragment.getId());
                    break;
                }
            }
        }
        return new FragmentPruningResult(prunedFragmentIds, evaluatedIndexNames);
    }

    private boolean fragmentMayMatch(ConnectorExpression predicate, long fragmentId, int predicateDepth,
            Set<String> evaluatedIndexNames, EvaluationContext context) {
        if (!context.tryConsume() || predicateDepth > MAX_PREDICATE_DEPTH) {
            return true;
        }
        if (predicate instanceof ConnectorAnd) {
            return predicate.getChildren().stream()
                    .allMatch(child -> fragmentMayMatch(child, fragmentId, predicateDepth + 1,
                            evaluatedIndexNames, context));
        }
        if (predicate instanceof ConnectorOr) {
            return predicate.getChildren().stream()
                    .anyMatch(child -> fragmentMayMatch(child, fragmentId, predicateDepth + 1,
                            evaluatedIndexNames, context));
        }
        Optional<ConnectorColumnRef> predicateColumn = LanceZoneMapPredicateEvaluator.findPredicateColumn(predicate);
        if (!predicateColumn.isPresent()) {
            return true;
        }
        String columnName = normalizeColumnName(predicateColumn.get().getColumnName());
        ColumnZoneMapStatistics columnStatistics = columnStatisticsByName.get(columnName);
        List<ZoneStats> fragmentZones = columnStatistics == null ? null
                : columnStatistics.zonesByFragmentId.get(fragmentId);
        if (fragmentZones == null) {
            return true;
        }
        evaluatedIndexNames.add(columnStatistics.logicalIndexName);
        for (ZoneStats zone : fragmentZones) {
            if (!context.tryConsume()
                    || columnStatistics.predicateEvaluator.zoneMayMatch(predicate, zone, context)) {
                return true;
            }
        }
        return false;
    }

    /** One logical index and its fully covered fragments for a single column. */
    static final class ColumnZoneMapStatistics {
        private final String logicalIndexName;
        private final Map<Long, List<ZoneStats>> zonesByFragmentId;
        private final LanceZoneMapPredicateEvaluator predicateEvaluator;

        ColumnZoneMapStatistics(String logicalIndexName, ArrowType columnType,
                Map<Long, List<ZoneStats>> zonesByFragmentId) {
            this.logicalIndexName = logicalIndexName;
            this.zonesByFragmentId = zonesByFragmentId;
            this.predicateEvaluator = new LanceZoneMapPredicateEvaluator(
                    LanceZoneMapValueComparator.forArrowType(columnType).orElseThrow(
                            () -> new IllegalArgumentException("Unsupported ZoneMap column type: " + columnType)));
        }

        int zoneCount() {
            return zonesByFragmentId.values().stream().mapToInt(List::size).sum();
        }
    }

    /** Fragment IDs to exclude and the logical indexes consulted during this evaluation. */
    static final class FragmentPruningResult {
        static final FragmentPruningResult EMPTY =
                new FragmentPruningResult(Collections.emptySet(), Collections.emptySet());

        final Set<Long> prunedFragmentIds;
        final Set<String> evaluatedIndexNames;

        FragmentPruningResult(Set<Long> prunedFragmentIds, Set<String> evaluatedIndexNames) {
            this.prunedFragmentIds = Collections.unmodifiableSet(new HashSet<>(prunedFragmentIds));
            this.evaluatedIndexNames = Collections.unmodifiableSet(new TreeSet<>(evaluatedIndexNames));
        }
    }

    /** Shared by all fragments, predicates and IN options of one evaluation pass. Exhaustion means unknown. */
    static final class EvaluationContext {
        // Column statistics are shared across scans. Keep encoded query literals local to this pass.
        final Map<String, byte[]> utf8Literals = new IdentityHashMap<>(4);
        private int remaining;

        EvaluationContext(int remaining) {
            this.remaining = remaining;
        }

        boolean tryConsume() {
            if (remaining == 0) {
                return false;
            }
            remaining--;
            return true;
        }

        boolean isExhausted() {
            return remaining == 0;
        }
    }

    static String normalizeColumnName(String columnName) {
        return columnName.toLowerCase(Locale.ROOT);
    }
}
