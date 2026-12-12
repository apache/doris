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
import org.apache.doris.datasource.ExternalDatabase;
import org.apache.doris.datasource.ExternalTable;
import org.apache.doris.datasource.plugin.PluginDrivenExternalTable;
import org.apache.doris.nereids.analyzer.UnboundAlias;
import org.apache.doris.nereids.analyzer.UnboundSlot;
import org.apache.doris.nereids.trees.expressions.NamedExpression;
import org.apache.doris.nereids.trees.expressions.literal.TinyIntLiteral;
import org.apache.doris.nereids.trees.plans.commands.merge.MergeOperation;
import org.apache.doris.nereids.trees.plans.logical.LogicalExternalRowLevelDeleteSink;
import org.apache.doris.nereids.trees.plans.logical.LogicalPlan;
import org.apache.doris.nereids.trees.plans.logical.LogicalProject;
import org.apache.doris.nereids.util.Utils;
import org.apache.doris.qe.ConnectContext;

import com.google.common.collect.ImmutableList;

import java.util.List;
import java.util.Optional;

/** Projects the operation and a connector-defined row locator for each matching target row. */
public class ExternalRowLevelDeletePlanBuilder {

    protected final List<String> nameParts;
    protected final String tableAlias;
    protected final boolean isTempPart;
    protected final List<String> partitions;
    protected final LogicalPlan logicalQuery;

    /**
     * constructor
     */
    public ExternalRowLevelDeletePlanBuilder(
            List<String> nameParts,
            String tableAlias,
            boolean isTempPart,
            List<String> partitions,
            LogicalPlan logicalQuery) {
        this.nameParts = Utils.copyRequiredList(nameParts);
        this.tableAlias = tableAlias;
        this.isTempPart = isTempPart;
        this.partitions = Utils.copyRequiredList(partitions);
        this.logicalQuery = logicalQuery;
    }

    /**
     * Complete the query plan by adding necessary columns for position delete operation.
     * Select $row_id (file_path, row_position, partition info).
     */
    // package-visible: the generic RowLevelDmlCommand shell delegates synthesis here.
    LogicalPlan completeQueryPlan(ConnectContext ctx, LogicalPlan logicalQuery,
                                         ExternalTable targetTable) {
        // The row shape and conflict fence must come from one cache generation; otherwise a replacement
        // between planning and beginWrite could become the new baseline instead of aborting the stale DELETE.
        PluginDrivenExternalTable.WriteSchemaSnapshot writeSchema =
                ((PluginDrivenExternalTable) targetTable).getWriteSchemaSnapshot();
        LogicalPlan queryPlan = buildPositionDeletePlan(logicalQuery, targetTable);

        // Convert output to NamedExpression list
        List<NamedExpression> outputExprs;
        if (!RowLevelDmlRowIdUtils.hasUnboundPlan(queryPlan)) {
            outputExprs = queryPlan.getOutput().stream()
                    .map(slot -> (NamedExpression) slot)
                    .collect(java.util.stream.Collectors.toList());
        } else if (queryPlan instanceof LogicalProject) {
            outputExprs = ((LogicalProject<?>) queryPlan).getProjects();
        } else {
            outputExprs = ImmutableList.of();
        }

        // Wrap query plan with LogicalExternalRowLevelDeleteSink
        LogicalExternalRowLevelDeleteSink<LogicalPlan> deleteSink = new LogicalExternalRowLevelDeleteSink<>(
                (ExternalDatabase) targetTable.getDatabase(),
                targetTable,
                writeSchema.getWriteMetadataIdentity(),
                ConnectorWriteSchemaUtils.pinAndGet(ctx, targetTable),  // cols
                outputExprs,  // outputExprs
                Optional.empty(),  // groupExpression
                Optional.empty(),  // logicalProperties
                queryPlan  // child
        );

        return deleteSink;
    }

    private LogicalPlan buildPositionDeletePlan(LogicalPlan logicalQuery, ExternalTable targetTable) {
        LogicalPlan planWithRowId = RowLevelDmlRowIdUtils.injectRowIdColumn(logicalQuery, targetTable);
        NamedExpression operationColumn = new UnboundAlias(
                new TinyIntLiteral(MergeOperation.DELETE_OPERATION_NUMBER),
                MergeOperation.OPERATION_COLUMN);
        // In DELETE FROM t a USING t b both scans have the same table ID. Let the analyzer bind
        // the qualified reference to a's slot, even if b also exposes its own row locator.
        List<String> qualifier = tableAlias == null ? nameParts : ImmutableList.of(tableAlias);
        NamedExpression rowIdColumn = new UnboundSlot(ImmutableList.<String>builder()
                .addAll(qualifier).add(Column.ICEBERG_ROWID_COL).build());
        return new LogicalProject<>(ImmutableList.of(operationColumn, rowIdColumn), planWithRowId);
    }
}
