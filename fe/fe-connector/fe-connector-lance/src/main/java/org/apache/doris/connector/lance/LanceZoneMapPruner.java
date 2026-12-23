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
import org.apache.doris.connector.spi.pushdown.ConnectorComparison;
import org.apache.doris.connector.spi.pushdown.ConnectorExpression;
import org.apache.doris.connector.spi.pushdown.ConnectorIn;
import org.apache.doris.connector.spi.pushdown.ConnectorIsNull;
import org.apache.doris.connector.spi.pushdown.ConnectorLiteral;
import org.apache.doris.connector.spi.pushdown.ConnectorOr;

import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.lance.index.IndexType;
import org.lance.index.scalar.ZoneStats;

import java.util.Collections;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeSet;
import java.util.stream.Collectors;

/** Whole-fragment pruning only: unknown bounds always retain the fragment and BE rechecks the full filter. */
final class LanceZoneMapPruner {
    private static final int MAX_PRUNING_COLUMNS = 4;
    private static final int MAX_PREDICATE_DEPTH = 32;
    private static final int MAX_IN_VALUES = 64;
    // Charge expression visits, zone visits and each comparison (including every IN option).
    private static final int MAX_EVALUATION_WORK = 1_000_000;

    private LanceZoneMapPruner() {
    }

    /** Restrict JNI reads to supported predicate columns with one unambiguous logical ZoneMap. */
    static Set<String> selectPruningColumns(LanceTableMetadata metadata, LanceIndexMetadata indexMetadata,
            List<ConnectorExpression> pushedConjuncts) {
        if (LanceScalarIndexPlanner.exceedsExpressionBudget(pushedConjuncts)) {
            return Collections.emptySet();
        }
        Set<String> predicateColumnNames = new HashSet<>();
        for (ConnectorExpression predicate : pushedConjuncts) {
            collectPredicateColumns(predicate, predicateColumnNames, 0);
        }
        Set<String> pruningColumnNames = new LinkedHashSet<>();
        Set<String> resolvedColumnNames = new HashSet<>();
        for (Field field : metadata.getSchema().getFields()) {
            String normalizedColumnName = normalizeColumnName(field.getName());
            if (!resolvedColumnNames.add(normalizedColumnName)
                    || !LanceZoneMapValueComparator.forArrowType(field.getType()).isPresent()
                    || !predicateColumnNames.contains(normalizedColumnName)) {
                continue;
            }
            int columnFieldId = indexMetadata.getLanceFieldId(field.getName()).orElse(-1);
            long logicalZoneMapIndexCount = indexMetadata.getIndexes().stream().filter(indexGroup -> {
                LanceIndexSegmentInfo firstSegment = indexGroup.getSegments().get(0);
                return firstSegment.getIndexType() == IndexType.ZONEMAP
                        && !firstSegment.getFieldIds().isEmpty() && firstSegment.getFieldIds().get(0) == columnFieldId;
            }).count();
            // getZonemapStats(column) chooses the first logical ZoneMap without identifying it in its result.
            if (logicalZoneMapIndexCount == 1) {
                pruningColumnNames.add(field.getName());
            }
        }
        Map<String, Long> availableColumns = new LinkedHashMap<>();
        pruningColumnNames.forEach(name -> availableColumns.put(name, 0L));
        return selectAffordableColumns(pushedConjuncts, availableColumns, Long.MAX_VALUE);
    }

    /** Greedy admission: an infeasible OR releases its tentative slots and bytes for later AND terms. */
    static Set<String> selectAffordableColumns(List<ConnectorExpression> predicates,
            Map<String, Long> columnBytes, long maxBytes) {
        Map<String, Long> normalizedBytes = new LinkedHashMap<>();
        columnBytes.forEach((name, bytes) -> normalizedBytes.put(normalizeColumnName(name), bytes));
        Set<String> selected = new LinkedHashSet<>();
        for (ConnectorExpression predicate : predicates) {
            selectPredicateColumns(predicate, normalizedBytes, selected, maxBytes, 0);
        }
        return columnBytes.keySet().stream().filter(name -> selected.contains(normalizeColumnName(name)))
                .collect(Collectors.toCollection(LinkedHashSet::new));
    }

    private static boolean selectPredicateColumns(ConnectorExpression predicate, Map<String, Long> columnBytes,
            Set<String> selected, long maxBytes, int depth) {
        if (depth > MAX_PREDICATE_DEPTH) {
            return false;
        }
        if (predicate instanceof ConnectorAnd) {
            boolean useful = false;
            for (ConnectorExpression child : predicate.getChildren()) {
                useful |= selectPredicateColumns(child, columnBytes, selected, maxBytes, depth + 1);
            }
            return useful;
        }
        if (predicate instanceof ConnectorOr) {
            Set<String> tentative = new LinkedHashSet<>(selected);
            for (ConnectorExpression child : predicate.getChildren()) {
                if (!selectPredicateColumns(child, columnBytes, tentative, maxBytes, depth + 1)) {
                    return false;
                }
            }
            selected.addAll(tentative);
            return true;
        }
        Optional<ConnectorColumnRef> column = findPredicateColumn(predicate);
        if (!column.isPresent()) {
            return false;
        }
        String name = normalizeColumnName(column.get().getColumnName());
        if (!columnBytes.containsKey(name)) {
            return false;
        }
        if (selected.contains(name)) {
            return true;
        }
        long remainingBytes = maxBytes;
        for (String existing : selected) {
            remainingBytes -= columnBytes.get(existing);
        }
        if (selected.size() == MAX_PRUNING_COLUMNS || columnBytes.get(name) > remainingBytes) {
            return false;
        }
        selected.add(name);
        return true;
    }

    /** Gather candidates only; the admission pass decides which Boolean subtrees remain useful. */
    private static void collectPredicateColumns(ConnectorExpression predicate, Set<String> columnNames, int depth) {
        if (depth > MAX_PREDICATE_DEPTH) {
            return;
        }
        if (predicate instanceof ConnectorAnd || predicate instanceof ConnectorOr) {
            for (ConnectorExpression child : predicate.getChildren()) {
                collectPredicateColumns(child, columnNames, depth + 1);
            }
            return;
        }
        findPredicateColumn(predicate)
                .ifPresent(column -> columnNames.add(normalizeColumnName(column.getColumnName())));
    }

    /** The shared leaf-predicate contract for column selection and fragment evaluation. */
    private static Optional<ConnectorColumnRef> findPredicateColumn(ConnectorExpression predicate) {
        ConnectorExpression operand;
        if (predicate instanceof ConnectorComparison) {
            ConnectorComparison comparison = (ConnectorComparison) predicate;
            // NE has no bounds implementation; reading a non-nullable column cannot exclude any zone.
            if (comparison.getOperator() == ConnectorComparison.Operator.NE
                    || !(comparison.getRight() instanceof ConnectorLiteral)) {
                return Optional.empty();
            }
            operand = comparison.getLeft();
        } else if (predicate instanceof ConnectorIn) {
            ConnectorIn in = (ConnectorIn) predicate;
            // NOT IN pruning is not implemented; avoid reading statistics only for that predicate.
            // Bound positive-IN work before reading or evaluating statistics.
            if (in.isNegated() || in.getInList().size() > MAX_IN_VALUES) {
                return Optional.empty();
            }
            // getChildren() copies the entire IN list; only the tested column is needed here.
            operand = in.getValue();
        } else if (predicate instanceof ConnectorIsNull) {
            operand = ((ConnectorIsNull) predicate).getOperand();
        } else {
            return Optional.empty();
        }
        return operand instanceof ConnectorColumnRef
                ? Optional.of((ConnectorColumnRef) operand) : Optional.empty();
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

    /** Statistics shared by scans of the same pinned version within one statement. */
    static final class ZoneMapStatistics {
        static final ZoneMapStatistics EMPTY = new ZoneMapStatistics(Collections.emptyMap());

        private final Map<String, ColumnZoneMapStatistics> columnStatisticsByName;

        ZoneMapStatistics(Map<String, ColumnZoneMapStatistics> columnStatisticsByName) {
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
            Optional<ConnectorColumnRef> predicateColumn = findPredicateColumn(predicate);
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
