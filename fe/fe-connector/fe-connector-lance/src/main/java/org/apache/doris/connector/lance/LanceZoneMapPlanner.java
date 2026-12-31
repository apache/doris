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
import org.apache.doris.connector.spi.pushdown.ConnectorAnd;
import org.apache.doris.connector.spi.pushdown.ConnectorExpression;
import org.apache.doris.connector.spi.pushdown.ConnectorOr;

import org.apache.arrow.vector.types.pojo.Field;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

/** Selects the columns for one scan from the pinned snapshot, before any optional SDK read. */
final class LanceZoneMapPlanner {
    private static final Logger LOG = LogManager.getLogger(LanceZoneMapPlanner.class);
    static final int MAX_PRUNING_COLUMNS = 4;

    private final LanceTableMetadata table;
    private final LanceIndexMetadata indexes;
    private final LancePredicateConverter converter;
    private final ZoneMapCache cache;
    private final long maxBytes;
    private Map<Long, Long> candidateRows;

    LanceZoneMapPlanner(LanceTableMetadata table, LanceIndexMetadata indexes, LancePredicateConverter converter,
            ZoneMapCache cache, long maxBytes) {
        this.table = table;
        this.indexes = indexes;
        this.converter = converter;
        this.cache = cache;
        this.maxBytes = maxBytes;
    }

    Map<String, ColumnRead> plan(List<ConnectorExpression> predicates) {
        if (LanceScalarIndexPlanner.exceedsExpressionBudget(predicates)) {
            return Collections.emptyMap();
        }
        Map<String, ColumnRead> selected = new LinkedHashMap<>();
        for (ConnectorExpression predicate : predicates) {
            select(predicate, selected);
        }
        return selected;
    }

    /** AND can use any child. An OR spends its slots and bytes only if every arm can contribute. */
    private boolean select(ConnectorExpression predicate, Map<String, ColumnRead> selected) {
        if (predicate instanceof ConnectorAnd) {
            boolean useful = false;
            for (ConnectorExpression child : predicate.getChildren()) {
                useful |= select(child, selected);
            }
            return useful;
        }
        if (predicate instanceof ConnectorOr) {
            Map<String, ColumnRead> tentative = new LinkedHashMap<>(selected);
            for (ConnectorExpression child : predicate.getChildren()) {
                if (!select(child, tentative)) {
                    return false;
                }
            }
            selected.putAll(tentative);
            return true;
        }
        Optional<Field> field = LanceZoneMapPredicateEvaluator.findPredicateColumn(predicate)
                .flatMap(converter::resolveField);
        if (!field.isPresent()) {
            return false;
        }
        String name = field.get().getName();
        if (selected.containsKey(name)) {
            return true;
        }
        if (selected.size() == MAX_PRUNING_COLUMNS) {
            return false;
        }
        long remaining = maxBytes;
        for (ColumnRead column : selected.values()) {
            remaining -= column.encodedFileBytes;
        }
        Optional<ColumnRead> column = planColumn(field.get(), remaining);
        column.ifPresent(read -> selected.put(name, read));
        return column.isPresent();
    }

    private Optional<ColumnRead> planColumn(Field field, long remaining) {
        if (!LanceZoneMapValueComparator.forArrowType(field.getType()).isPresent()) {
            return Optional.empty();
        }
        int fieldId = indexes.getLanceFieldId(field.getName()).orElse(-1);
        Optional<LanceIndexSegmentGroup> index = indexes.zoneMapIndex(fieldId);
        if (!index.isPresent()) {
            return Optional.empty();
        }
        LanceIndexSegmentGroup group = index.get();
        long bytes = 0;
        for (LanceIndexSegmentInfo segment : group.getSegments()) {
            long size = segment.getZoneMapBytes();
            if (size < 0 || !segment.getFragmentIds().isPresent()) {
                return Optional.empty();
            }
            if (size > remaining - bytes) {
                LOG.info("Skipping Lance ZoneMap index {} for field {} with {} bytes remaining in {}",
                        group.getName(), fieldId, remaining - bytes, LanceConf.CONF_ZONEMAP_PRUNING_MAX_BYTES);
                return Optional.empty();
            }
            bytes += size;
        }

        // Every scan pays the encoded cost. Only a cold column needs to validate its fragment bitmap.
        Map<Long, Long> coveredRows = Collections.emptyMap();
        if (cache.needsRead(field.getName())) {
            coveredRows = coveredRows(group);
            if (coveredRows.isEmpty()) {
                return Optional.empty();
            }
        }
        return Optional.of(new ColumnRead(field, group.getName(), bytes, coveredRows));
    }

    private Map<Long, Long> coveredRows(LanceIndexSegmentGroup group) {
        if (candidateRows == null) {
            candidateRows = new HashMap<>();
            for (LanceFragmentInfo fragment : table.getFragments()) {
                // Overlay updates can replace values beyond the original index bounds.
                if (!fragment.hasDataOverlay()) {
                    candidateRows.put(fragment.getId(), fragment.getPhysicalRows());
                }
            }
        }
        Map<Long, Long> covered = new HashMap<>();
        for (LanceIndexSegmentInfo segment : group.getSegments()) {
            for (Long id : segment.getFragmentIds().get()) {
                if (covered.containsKey(id)) {
                    return Collections.emptyMap();
                }
                covered.put(id, candidateRows.get(id));
            }
        }
        covered.values().removeIf(Objects::isNull);
        return covered;
    }

    static final class ColumnRead {
        final Field field;
        final String logicalIndexName;
        final long encodedFileBytes;
        final Map<Long, Long> coveredRows;

        private ColumnRead(Field field, String logicalIndexName, long encodedFileBytes, Map<Long, Long> coveredRows) {
            this.field = field;
            this.logicalIndexName = logicalIndexName;
            this.encodedFileBytes = encodedFileBytes;
            this.coveredRows = coveredRows;
        }
    }
}
