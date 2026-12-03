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
import org.apache.doris.catalog.InfoSchemaDb;
import org.apache.doris.catalog.SchemaTable;
import org.apache.doris.catalog.TableIf;
import org.apache.doris.common.PatternMatcher;
import org.apache.doris.common.Status;
import org.apache.doris.common.UserException;
import org.apache.doris.common.util.TimeUtils;
import org.apache.doris.connector.spi.ConnectorMetadata;
import org.apache.doris.connector.spi.ConnectorSession;
import org.apache.doris.datasource.plugin.PluginDrivenExternalCatalog;
import org.apache.doris.datasource.plugin.PluginDrivenExternalDatabase;
import org.apache.doris.datasource.plugin.PluginDrivenMetadata;
import org.apache.doris.mysql.privilege.PrivPredicate;
import org.apache.doris.nereids.StatementContext;
import org.apache.doris.nereids.analyzer.UnboundRelation;
import org.apache.doris.nereids.analyzer.UnboundSlot;
import org.apache.doris.nereids.analyzer.UnboundStar;
import org.apache.doris.nereids.glue.LogicalPlanAdapter;
import org.apache.doris.nereids.trees.expressions.Alias;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.NamedExpression;
import org.apache.doris.nereids.trees.expressions.SlotReference;
import org.apache.doris.nereids.trees.expressions.StatementScopeIdGenerator;
import org.apache.doris.nereids.trees.expressions.SubqueryExpr;
import org.apache.doris.nereids.trees.expressions.literal.BigIntLiteral;
import org.apache.doris.nereids.trees.expressions.literal.DateTimeLiteral;
import org.apache.doris.nereids.trees.expressions.literal.Literal;
import org.apache.doris.nereids.trees.expressions.literal.NullLiteral;
import org.apache.doris.nereids.trees.expressions.literal.VarcharLiteral;
import org.apache.doris.nereids.trees.plans.Plan;
import org.apache.doris.nereids.trees.plans.algebra.SetOperation.Qualifier;
import org.apache.doris.nereids.trees.plans.logical.LogicalEmptyRelation;
import org.apache.doris.nereids.trees.plans.logical.LogicalOneRowRelation;
import org.apache.doris.nereids.trees.plans.logical.LogicalPlan;
import org.apache.doris.nereids.trees.plans.logical.LogicalSubQueryAlias;
import org.apache.doris.nereids.trees.plans.logical.LogicalUnion;
import org.apache.doris.nereids.types.DataType;
import org.apache.doris.nereids.types.VarcharType;
import org.apache.doris.qe.AutoCloseConnectContext;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.qe.StmtExecutor;
import org.apache.doris.statistics.repository.ResultRow;

import java.time.Instant;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;

/** Lists and filters views for a connector with a complete, authenticated view inventory. */
final class ConnectorShowViews {
    private static final List<Column> COLUMNS = SchemaTable.TABLE_MAP.get("tables").getBaseSchema();
    private static final Set<String> STATS_COLUMNS = Set.of(
            "TABLE_ROWS", "AVG_ROW_LENGTH", "DATA_LENGTH", "INDEX_LENGTH");
    private static final Set<String> TABLE_COLUMNS = Set.of(
            "CREATE_TIME", "UPDATE_TIME", "CHECK_TIME", "TABLE_COMMENT");
    private static final TableIf.TableType VIEW = TableIf.TableType.VIEW;

    private ConnectorShowViews() {
    }

    static List<List<String>> execute(ConnectContext ctx, StmtExecutor executor, PluginDrivenExternalDatabase database,
            PatternMatcher matcher, boolean verbose, boolean caseSensitive, Optional<LogicalPlan> filter)
            throws UserException {
        checkCancelled(executor);
        PluginDrivenExternalCatalog catalog = (PluginDrivenExternalCatalog) database.getCatalog();
        ConnectorSession session = catalog.buildConnectorSession();
        ConnectorMetadata metadata = PluginDrivenMetadata.get(session, catalog.getConnector());
        List<String> remoteNames = metadata.listViewNames(session, database.getRemoteName());
        checkCancelled(executor);

        List<String> visible = new ArrayList<>();
        Set<String> seen = new HashSet<>();
        for (String remote : remoteNames) {
            String name = database.canonicalLocalTableNameFromRemote(remote);
            if ((matcher == null || matcher.match(name)) && ctx.getEnv().getAccessManager()
                    .checkTblPriv(ctx, catalog.getName(), database.getFullName(), name, PrivPredicate.SHOW)) {
                String key = caseSensitive ? name : name.toLowerCase(Locale.ROOT);
                if (!seen.add(key)) {
                    throw new UserException("Conflicting view names in database '" + database.getFullName()
                            + "' for local name '" + name + "'");
                }
                visible.add(name);
            }
        }
        visible.sort(Comparator.naturalOrder());
        if (filter.isPresent()) {
            return filterViews(ctx, executor, catalog.getName(), database, visible, filter.get());
        }
        checkCancelled(executor);
        return visible.stream().map(name -> verbose ? List.of(name, VIEW.toMysqlType(), "NONE", "NONE")
                : List.of(name)).collect(Collectors.toList());
    }

    private static List<List<String>> filterViews(ConnectContext ctx, StmtExecutor executor, String catalog,
            PluginDrivenExternalDatabase database, List<String> names, LogicalPlan plan) throws UserException {
        Set<String> columns = new HashSet<>();
        collectColumns(plan, columns);
        boolean needsStats = columns.stream().anyMatch(STATS_COLUMNS::contains);
        boolean needsTable = needsStats || columns.stream().anyMatch(TABLE_COLUMNS::contains);
        List<List<NamedExpression>> rows = new ArrayList<>();
        for (String name : names) {
            checkCancelled(executor);
            TableIf view = needsTable ? database.getTableOrAnalysisException(name) : null;
            TableIf.TableStatusStats stats = needsStats ? view.getTableStatusStats() : null;
            List<NamedExpression> row = new ArrayList<>(COLUMNS.size());
            for (Column column : COLUMNS) {
                DataType type = DataType.fromCatalogType(column.getType());
                Literal value = columns.contains(column.getName())
                        ? metadataValue(column.getName(), type, catalog, database.getFullName(), name, view, stats)
                        : new NullLiteral(type);
                row.add(new Alias(value, column.getName()));
            }
            rows.add(row);
        }
        List<NamedExpression> slots = COLUMNS.stream().map(column -> (NamedExpression) new SlotReference(
                column.getName(), DataType.fromCatalogType(column.getType()), true)).collect(Collectors.toList());
        LogicalPlan relation;
        if (rows.isEmpty()) {
            relation = new LogicalEmptyRelation(StatementScopeIdGenerator.newRelationId(), slots);
        } else if (rows.size() == 1) {
            relation = new LogicalOneRowRelation(StatementScopeIdGenerator.newRelationId(), rows.get(0));
        } else {
            relation = new LogicalUnion(Qualifier.ALL, rows, List.of()).withNewOutputs(slots);
        }
        LogicalSubQueryAlias<LogicalPlan> source = new LogicalSubQueryAlias<>(
                List.of(catalog, InfoSchemaDb.DATABASE_NAME, "tables"), relation);
        // Plan children include the SHOW source. Subqueries in its predicate are expressions and retain their sources.
        LogicalPlan filtered = (LogicalPlan) plan.rewriteDownShortCircuit(node ->
                node instanceof UnboundRelation ? source : node);
        try (AutoCloseConnectContext scope = new AutoCloseConnectContext(ctx.createInternalQueryContext());
                StatementContext statement = ctx.getStatementContext().createShowQueryContext(scope.connectContext)) {
            ConnectContext internal = scope.connectContext;
            internal.setStatementContext(statement);
            LogicalPlanAdapter adapter = new LogicalPlanAdapter(filtered, statement);
            adapter.setOrigStmt(executor.getOriginStmt());
            StmtExecutor child = new StmtExecutor(internal, adapter);
            internal.setExecutor(child);
            executor.setCancelDelegate(child::cancel);
            checkCancelled(executor);
            List<List<String>> result = child.executeInternalQuery().stream().map(ResultRow::getValues)
                    .sorted(Comparator.comparing(row -> row.get(0))).collect(Collectors.toList());
            checkCancelled(executor);
            return result;
        } finally {
            executor.clearCancelDelegate();
        }
    }

    private static void collectColumns(Plan plan, Set<String> columns) {
        plan.foreach(node -> {
            for (Expression expression : ((Plan) node).getExpressions()) {
                expression.foreach(part -> {
                    if (part instanceof UnboundSlot) {
                        columns.add(((UnboundSlot) part).getName().toUpperCase(Locale.ROOT));
                    } else if (part instanceof SubqueryExpr) {
                        collectColumns(((SubqueryExpr) part).getQueryPlan(), columns);
                    } else if (part instanceof UnboundStar) {
                        COLUMNS.forEach(column -> columns.add(column.getName()));
                    }
                });
            }
        });
    }

    private static Literal metadataValue(String column, DataType type, String catalog, String database, String name,
            TableIf view, TableIf.TableStatusStats stats) {
        switch (column) {
            case "TABLE_CATALOG": return varchar(catalog, type);
            case "TABLE_SCHEMA": return varchar(database, type);
            case "TABLE_NAME": return varchar(name, type);
            case "TABLE_TYPE": return varchar(VIEW.toMysqlType(), type);
            case "ENGINE": return varchar(VIEW.toEngineName(), type);
            case "TABLE_COLLATION": return varchar("utf-8", type);
            case "TABLE_COMMENT": return varchar(view.getComment(), type);
            case "TABLE_ROWS": return new BigIntLiteral(stats.getRows());
            case "AVG_ROW_LENGTH": return new BigIntLiteral(stats.getAvgRowLength());
            case "DATA_LENGTH": return new BigIntLiteral(stats.getDataLength());
            case "INDEX_LENGTH": return new BigIntLiteral(stats.getIndexLength());
            case "CREATE_TIME": return timestamp(view.getCreateTime(), type);
            case "UPDATE_TIME": return timestamp(view.getUpdateTime() / 1000, type);
            case "CHECK_TIME": return timestamp(view.getLastCheckTime() / 1000, type);
            default: return new NullLiteral(type);
        }
    }

    private static VarcharLiteral varchar(String value, DataType type) {
        return new VarcharLiteral(value, ((VarcharType) type).getLen());
    }

    private static Literal timestamp(long seconds, DataType type) {
        if (seconds <= 0) {
            return new NullLiteral(type);
        }
        LocalDateTime time = LocalDateTime.ofInstant(Instant.ofEpochSecond(seconds),
                TimeUtils.getTimeZone().toZoneId());
        return new DateTimeLiteral(time.getYear(), time.getMonthValue(), time.getDayOfMonth(),
                time.getHour(), time.getMinute(), time.getSecond());
    }

    private static void checkCancelled(StmtExecutor executor) throws UserException {
        Status reason = executor.getPendingCancelReason();
        if (reason != null) {
            throw new UserException(reason.getErrorMsg());
        }
    }
}
