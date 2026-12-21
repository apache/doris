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
import org.apache.doris.connector.spi.pushdown.ConnectorOr;

import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.lance.index.IndexType;
import org.lance.index.scalar.ZoneStats;

import java.util.Collections;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeSet;
import java.util.function.Predicate;
import java.util.stream.Collectors;

/** Whole-fragment pruning only: unknown bounds always retain the fragment and BE rechecks the full filter. */
final class LanceZoneMapPruner {
    private static final int MAX_PRUNING_COLUMNS = 4;
    private static final int MAX_PREDICATE_DEPTH = 32;
    private static final int MAX_IN_VALUES = 64;

    private LanceZoneMapPruner() {
    }

    /** Restrict JNI reads to supported predicate columns with one unambiguous logical ZoneMap. */
    static Set<String> selectPruningColumns(LanceTableMetadata metadata, LanceIndexMetadata indexMetadata,
            List<ConnectorExpression> pushedConjuncts) {
        Set<String> predicateColumnNames = new HashSet<>();
        for (ConnectorExpression predicate : pushedConjuncts) {
            collectPredicateColumns(predicate, predicateColumnNames, 0, name -> true);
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
        // Drop OR subtrees whose arms lack supported, indexed columns before spending the column budget.
        Set<String> usefulColumns = usefulPredicateColumns(pushedConjuncts, pruningColumnNames);
        Set<String> selectedColumns = pruningColumnNames.stream()
                .filter(name -> usefulColumns.contains(normalizeColumnName(name)))
                .limit(MAX_PRUNING_COLUMNS).collect(Collectors.toCollection(LinkedHashSet::new));
        // The four-column cap can make another OR arm unavailable. Do not read a partial OR's statistics.
        Set<String> selectedUsefulColumns = usefulPredicateColumns(pushedConjuncts, selectedColumns);
        selectedColumns.removeIf(name -> !selectedUsefulColumns.contains(normalizeColumnName(name)));
        return selectedColumns;
    }

    private static Set<String> usefulPredicateColumns(List<ConnectorExpression> predicates, Set<String> columns) {
        Set<String> available = columns.stream().map(LanceZoneMapPruner::normalizeColumnName)
                .collect(Collectors.toSet());
        Set<String> useful = new HashSet<>();
        for (ConnectorExpression predicate : predicates) {
            collectPredicateColumns(predicate, useful, 0, available::contains);
        }
        return useful;
    }

    /** AND needs one useful child; OR needs every child to be capable of excluding a fragment. */
    private static boolean collectPredicateColumns(ConnectorExpression predicate, Set<String> predicateColumnNames,
            int predicateDepth, Predicate<String> availableColumn) {
        if (predicateDepth > MAX_PREDICATE_DEPTH) {
            return false;
        }
        if (predicate instanceof ConnectorAnd) {
            boolean canPrune = false;
            for (ConnectorExpression child : predicate.getChildren()) {
                canPrune |= collectPredicateColumns(child, predicateColumnNames, predicateDepth + 1, availableColumn);
            }
            return canPrune;
        }
        if (predicate instanceof ConnectorOr) {
            Set<String> orColumns = new HashSet<>();
            for (ConnectorExpression child : predicate.getChildren()) {
                if (!collectPredicateColumns(child, orColumns, predicateDepth + 1, availableColumn)) {
                    return false;
                }
            }
            predicateColumnNames.addAll(orColumns);
            return true;
        }
        Optional<ConnectorColumnRef> column = findPredicateColumn(predicate);
        if (!column.isPresent()) {
            return false;
        }
        String name = normalizeColumnName(column.get().getColumnName());
        if (!availableColumn.test(name)) {
            return false;
        }
        predicateColumnNames.add(name);
        return true;
    }

    /** The shared leaf-predicate contract for column selection and fragment evaluation. */
    private static Optional<ConnectorColumnRef> findPredicateColumn(ConnectorExpression predicate) {
        ConnectorExpression operand;
        if (predicate instanceof ConnectorComparison) {
            operand = ((ConnectorComparison) predicate).getLeft();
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
            // A zero byte budget or unusable indexes leave no statistics that can exclude a fragment.
            if (columnStatisticsByName.isEmpty()) {
                return FragmentPruningResult.EMPTY;
            }
            Set<Long> prunedFragmentIds = new HashSet<>();
            Set<String> evaluatedIndexNames = new HashSet<>();
            for (LanceFragmentInfo fragment : visibleFragments) {
                for (ConnectorExpression predicate : pushedConjuncts) {
                    if (!fragmentMayMatch(predicate, fragment.getId(), 0, evaluatedIndexNames)) {
                        prunedFragmentIds.add(fragment.getId());
                        break;
                    }
                }
            }
            return new FragmentPruningResult(prunedFragmentIds, evaluatedIndexNames);
        }

        private boolean fragmentMayMatch(ConnectorExpression predicate, long fragmentId, int predicateDepth,
                Set<String> evaluatedIndexNames) {
            if (predicateDepth > MAX_PREDICATE_DEPTH) {
                return true;
            }
            if (predicate instanceof ConnectorAnd) {
                return predicate.getChildren().stream()
                        .allMatch(child -> fragmentMayMatch(child, fragmentId, predicateDepth + 1,
                                evaluatedIndexNames));
            }
            if (predicate instanceof ConnectorOr) {
                return predicate.getChildren().stream()
                        .anyMatch(child -> fragmentMayMatch(child, fragmentId, predicateDepth + 1,
                                evaluatedIndexNames));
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
            return fragmentZones.stream()
                    .anyMatch(zone -> columnStatistics.predicateEvaluator.zoneMayMatch(predicate, zone));
        }
    }

    static String normalizeColumnName(String columnName) {
        return columnName.toLowerCase(Locale.ROOT);
    }
}
