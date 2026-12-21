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

package org.apache.doris.nereids.rules.analysis;

import org.apache.doris.catalog.Column;
import org.apache.doris.connector.spi.ConnectorViewMetadata;
import org.apache.doris.datasource.connector.converter.ConnectorColumnConverter;
import org.apache.doris.datasource.plugin.PluginDrivenExternalTable;
import org.apache.doris.nereids.NereidsPlanner;
import org.apache.doris.nereids.StatementContext;
import org.apache.doris.nereids.analyzer.UnboundResultSink;
import org.apache.doris.nereids.analyzer.UnboundStar;
import org.apache.doris.nereids.exceptions.AnalysisException;
import org.apache.doris.nereids.properties.PhysicalProperties;
import org.apache.doris.nereids.trees.expressions.Slot;
import org.apache.doris.nereids.trees.plans.Plan;
import org.apache.doris.nereids.trees.plans.commands.ExplainCommand.ExplainLevel;
import org.apache.doris.nereids.trees.plans.logical.LogicalPlan;
import org.apache.doris.nereids.trees.plans.logical.LogicalProject;
import org.apache.doris.nereids.trees.plans.logical.LogicalSubQueryAlias;
import org.apache.doris.nereids.types.DataType;
import org.apache.doris.nereids.util.Utils;
import org.apache.doris.qe.ConnectContext;

import com.google.common.collect.ImmutableList;

import java.util.List;
import java.util.function.Function;
import java.util.stream.Collectors;

/**
 * Validates the query of {@code ALTER VIEW ... ADD/MODIFY DIALECT} against the view that is to store it, through the
 * analysis and the rewrite that a read of the view applies to it. The query is analyzed as {@link BindRelation}
 * analyzes the Doris SQL of a view read through its metadata: parsed under the default SQL mode, a query and nothing
 * else, its names resolved in the view's saved namespace ({@link BindRelation#qualifyConnectorView}), with the view
 * itself on the expansion path, so that a query that reads the view, directly or through other views, fails as a
 * cycle. It is then rewritten as a read is before it runs, as the body of a view below the query that reads the view,
 * which checks the caller's privileges on what it reads, as a read of the view checks them, and refuses what the
 * rewrite refuses in the body of a view, such as an IN subquery over a bitmap that refers to the outer query, or
 * score() in a query without ORDER BY score() and LIMIT, which only the outermost query may omit.
 *
 * <p>Its output must then match the view's declared columns: as many columns, each named like the declared column at
 * its position (ignoring case), each of a type that is the declared one or widens to it by the rule of the read
 * ({@link ExternalViewTypes#widens}). The names are compared, unlike a read, which names the output by the declared
 * columns whatever the query calls them, so that two columns of one type in the wrong order are caught here.
 * Top-level nullability is not compared: a connector may read a column as nullable although its table declares it
 * required, so a query over such a column could never match a required declared column.</p>
 *
 * <p>The validation ends with the rewrite. What a read checks later, when it optimizes the plan and translates it for
 * the backends, or when the query runs, is not checked here: for example whether an inverted index of the column
 * serves the analyzer that a MATCH names, which the translation checks, and which CREATE VIEW does not check for a
 * Doris view either. Such checks can also depend on what changes after the statement, such as the indexes of a table
 * the query reads. A query that fails one of them fails each read of the view until a MODIFY replaces it.</p>
 */
public final class ExternalViewDialectValidator {

    private ExternalViewDialectValidator() {
    }

    /**
     * Validates {@code sql} for {@code view}, whose current version is {@code metadata}, in the statement of
     * {@code ctx}. Throws an {@link AnalysisException} that says what to change when it does not fit.
     */
    public static void validate(ConnectContext ctx, PluginDrivenExternalTable view, ConnectorViewMetadata metadata,
            String sql) {
        String viewName = BindRelation.qualifiedConnectorViewName(view);
        LogicalPlan parsed = BindRelation.parseConnectorViewSql(sql);
        if (!BindRelation.isQuery(parsed)) {
            throw new AnalysisException("View " + viewName + " must contain a query");
        }
        StatementContext statement = ctx.getStatementContext();
        String identity = BindRelation.connectorViewIdentity(view, metadata);
        String currentCatalog = view.getCatalog().getName();
        // The statement is outside every view here, so the view is the first on the expansion path.
        statement.enterExternalView(identity);
        Function<List<String>, List<String>> previous = statement.exchangeExternalViewQualifier(
                names -> BindRelation.qualifyConnectorView(metadata, viewName, currentCatalog, names));
        Plan rewritten;
        try {
            // Rewritten, not only analyzed: the rewrite checks privileges after it unnests subqueries, as for a read,
            // so the left operand of an IN subquery, which the analyzed plan keeps only in its apply node, is checked.
            rewritten = new NereidsPlanner(statement).planWithLock(asViewBody(view, parsed), PhysicalProperties.ANY,
                    ExplainLevel.REWRITTEN_PLAN);
        } finally {
            statement.exchangeExternalViewQualifier(previous);
            statement.leaveExternalView(identity);
        }
        checkDeclaredColumns(viewName, ConnectorColumnConverter.convertColumns(metadata.columns()),
                rewritten.getOutput());
    }

    /**
     * The query as a read of the view plans it: the body of a view below the query that reads the view, so that what
     * the planner allows only in the outermost query is refused here as well. A subquery stands for the view: a view
     * node would also check the caller's SELECT on the view itself, which this statement does not require, and the
     * analysis does not enter the body of a view node.
     */
    private static LogicalPlan asViewBody(PluginDrivenExternalTable view, LogicalPlan query) {
        // isQuery admitted a query, which parses into a result sink above its plan.
        LogicalPlan body = (LogicalPlan) ((UnboundResultSink<?>) query).child();
        return new UnboundResultSink<>(new LogicalProject<>(ImmutableList.of(new UnboundStar(ImmutableList.of())),
                standIn(view.getName(), body)));
    }

    /**
     * The subquery that stands for the view, named after the view unless the planner would take that name for a
     * recursive reference. The planner turns a subquery whose query carries a LEADING hint into a common table
     * expression named by the subquery's alias, and a table that the query reads by the same one-part name would then
     * pass for a reference of the expression to itself: it would not be collected before the statement takes its read
     * locks, and the analysis, which binds it to the table, would fail.
     */
    private static LogicalSubQueryAlias<LogicalPlan> standIn(String viewName, LogicalPlan body) {
        LogicalSubQueryAlias<LogicalPlan> standIn = new LogicalSubQueryAlias<>(viewName, body);
        for (int i = 1; standIn.isRecursiveCte(); i++) {
            standIn = new LogicalSubQueryAlias<>(viewName + "_" + i, body);
        }
        return standIn;
    }

    /** Checks the output of the query against the declared columns, as {@link #validate} describes. */
    static void checkDeclaredColumns(String viewName, List<Column> declared, List<Slot> outputs) {
        if (outputs.size() != declared.size()) {
            throw new AnalysisException("The query returns " + outputs.size() + " columns, but view " + viewName
                    + " declares " + declared.size() + ": " + declared.stream().map(Column::getName)
                    .collect(Collectors.joining(", ")));
        }
        for (int i = 0; i < declared.size(); i++) {
            Column column = declared.get(i);
            Slot output = outputs.get(i);
            if (!output.getName().equalsIgnoreCase(column.getName())) {
                throw new AnalysisException("Column " + (i + 1) + " of the query is named " + output.getName()
                        + ", but view " + viewName + " declares " + column.getName() + " there; alias it AS "
                        + Utils.qualifiedNameWithBackquote(List.of(column.getName())));
            }
            DataType type = DataType.fromCatalogType(column.getType());
            if (!ExternalViewTypes.widens(output.getDataType(), type)) {
                throw new AnalysisException("Column " + column.getName() + " of the query returns "
                        + output.getDataType().toSql() + ", which does not widen to its type " + type.toSql()
                        + " in view " + viewName + "; CAST it to " + type.toSql());
            }
        }
    }
}
