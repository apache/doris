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

package org.apache.doris.nereids.trees.plans.commands;

import org.apache.doris.catalog.Column;
import org.apache.doris.connector.spi.ConnectorColumn;
import org.apache.doris.connector.spi.ConnectorType;
import org.apache.doris.datasource.connector.converter.ConnectorColumnConverter;
import org.apache.doris.datasource.plugin.PluginDrivenExternalTable;
import org.apache.doris.nereids.NereidsPlanner;
import org.apache.doris.nereids.analyzer.UnboundResultSink;
import org.apache.doris.nereids.analyzer.UnboundSlot;
import org.apache.doris.nereids.analyzer.UnboundStar;
import org.apache.doris.nereids.exceptions.AnalysisException;
import org.apache.doris.nereids.properties.PhysicalProperties;
import org.apache.doris.nereids.trees.expressions.EqualTo;
import org.apache.doris.nereids.trees.expressions.Slot;
import org.apache.doris.nereids.trees.expressions.SlotReference;
import org.apache.doris.nereids.trees.plans.Plan;
import org.apache.doris.nereids.trees.plans.commands.merge.MergeClauses;
import org.apache.doris.nereids.trees.plans.commands.merge.MergeMatchedClause;
import org.apache.doris.nereids.trees.plans.commands.merge.MergeNotMatchedClause;
import org.apache.doris.nereids.trees.plans.logical.LogicalPlan;
import org.apache.doris.nereids.trees.plans.logical.LogicalProject;
import org.apache.doris.qe.ConnectContext;

import com.google.common.collect.ImmutableList;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;

/** Source names and target columns for one position-based MERGE. The target scan keeps its old shape. */
final class MergeWriteSchema {
    private final List<Column> output;
    private final Set<String> original = new TreeSet<>(String.CASE_INSENSITIVE_ORDER);
    private final Map<String, String> sourceNames = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);

    private MergeWriteSchema(List<Column> target, List<Column> output, List<ConnectorColumn> source) {
        this.output = output;
        target.forEach(column -> original.add(column.getName()));
        source.forEach(column -> sourceNames.put(column.getName(), column.getName()));
    }

    static MergeWriteSchema resolve(ConnectContext ctx, PluginDrivenExternalTable table,
            LogicalPlan source, Optional<LogicalPlan> cte, MergeClauses clauses) {
        List<Column> target = ConnectorWriteSchemaUtils.pinAndGet(ctx, table);
        if (!clauses.requiresSourceSchema()) {
            return new MergeWriteSchema(target, target, ImmutableList.of());
        }

        // Analyze the USING relation, including CTEs and expressions, without planning splits or
        // evaluating the source. The final statement uses the same connector snapshot scope.
        LogicalPlan projection = new LogicalProject<>(ImmutableList.of(new UnboundStar(ImmutableList.of())), source);
        LogicalPlan query = cte.isPresent() ? (LogicalPlan) cte.get().withChildren(projection) : projection;
        Plan analyzed = new NereidsPlanner(ctx.getStatementContext()).planWithLock(
                new UnboundResultSink<>(query), PhysicalProperties.ANY, ExplainCommand.ExplainLevel.ANALYZED_PLAN);
        List<ConnectorColumn> inputs = sourceColumns(analyzed.getOutput());
        List<ConnectorColumn> eligible = eligibleColumns(clauses, target, inputs);
        List<Column> columns = table.resolveMergeColumns(eligible).orElseThrow(() ->
                new AnalysisException("Target does not support MERGE schema evolution or star actions"));
        MergeWriteSchema result = new MergeWriteSchema(target, columns, inputs);
        if (!clauses.isSchemaEvolution()) {
            if (changesTable(target, columns)) {
                throw new AnalysisException("A plain MERGE cannot change the target schema");
            }
            for (Column column : target) {
                if (column.isVisible() && !result.hasSource(column)) {
                    throw new AnalysisException("MERGE star source is missing target column: " + column.getName());
                }
            }
        }
        return result;
    }

    static List<ConnectorColumn> sourceColumns(List<Slot> slots) {
        ImmutableList.Builder<ConnectorColumn> columns = ImmutableList.builder();
        Set<String> seen = new TreeSet<>(String.CASE_INSENSITIVE_ORDER);
        for (Slot slot : slots) {
            if (slot instanceof SlotReference && !((SlotReference) slot).isVisible()) {
                continue;
            }
            if (!seen.add(slot.getName())) {
                throw new AnalysisException("Duplicate MERGE source column: " + slot.getName());
            }
            ConnectorType type = slot.getDataType().isNullType() ? ConnectorType.of("NULL_TYPE")
                    : ConnectorColumnConverter.toConnectorType(slot.getDataType().toCatalogDataType());
            columns.add(new ConnectorColumn(slot.getName(), type, "", slot.nullable(), null));
        }
        return columns.build();
    }

    static List<ConnectorColumn> eligibleColumns(MergeClauses clauses, List<Column> target,
            List<ConnectorColumn> source) {
        if (!clauses.isSchemaEvolution()) {
            return ImmutableList.of();
        }
        if (clauses.hasStar()) {
            return source;
        }
        // NOT MATCHED BY SOURCE has no source values and cannot introduce fields. An assignment
        // can use an expression, but its target name must also occur in the source to evolve.
        Set<String> assigned = new TreeSet<>(String.CASE_INSENSITIVE_ORDER);
        for (MergeMatchedClause action : clauses.getMatched()) {
            for (EqualTo assignment : action.getAssignments()) {
                List<String> parts = ((UnboundSlot) assignment.left()).getNameParts();
                assigned.add(parts.get(parts.size() - 1));
            }
        }
        for (MergeNotMatchedClause action : clauses.getNotMatched()) {
            if (action.getColNames().isEmpty()) {
                target.stream().filter(Column::isVisible).map(Column::getName).forEach(assigned::add);
            } else {
                assigned.addAll(action.getColNames());
            }
        }
        return source.stream().filter(input -> assigned.contains(input.getName()))
                .collect(ImmutableList.toImmutableList());
    }

    static boolean changesTable(List<Column> target, List<Column> output) {
        if (target.size() != output.size()) {
            return true;
        }
        for (int i = 0; i < target.size(); i++) {
            Column old = target.get(i);
            Column next = output.get(i);
            if (!old.getName().equals(next.getName()) || !old.getType().equals(next.getType())
                    || old.isAllowNull() != next.isAllowNull()) {
                return true;
            }
        }
        return false;
    }

    List<Column> output() {
        return output;
    }

    boolean isNew(Column column) {
        return !original.contains(column.getName());
    }

    boolean hasSource(Column column) {
        return sourceNames.containsKey(column.getName());
    }

    UnboundSlot sourceSlot(Column column) {
        return new UnboundSlot(sourceNames.get(column.getName()));
    }
}
