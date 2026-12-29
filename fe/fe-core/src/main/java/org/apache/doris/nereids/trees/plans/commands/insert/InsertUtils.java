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

package org.apache.doris.nereids.trees.plans.commands.insert;

import org.apache.doris.analysis.ExprToStringValueVisitor;
import org.apache.doris.analysis.StringValueContext;
import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.Database;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.GeneratedColumnInfo;
import org.apache.doris.catalog.KeysType;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.catalog.Table;
import org.apache.doris.catalog.TableIf;
import org.apache.doris.common.Config;
import org.apache.doris.common.util.DebugPointUtil;
import org.apache.doris.datasource.ExternalTable;
import org.apache.doris.datasource.connector.converter.ConnectorWriteValueConverter;
import org.apache.doris.datasource.plugin.PluginDrivenExternalTable;
import org.apache.doris.foundation.format.FormatOptions;
import org.apache.doris.nereids.CascadesContext;
import org.apache.doris.nereids.StatementContext;
import org.apache.doris.nereids.analyzer.Scope;
import org.apache.doris.nereids.analyzer.UnboundAlias;
import org.apache.doris.nereids.analyzer.UnboundBlackholeSink;
import org.apache.doris.nereids.analyzer.UnboundConnectorTableSink;
import org.apache.doris.nereids.analyzer.UnboundDictionarySink;
import org.apache.doris.nereids.analyzer.UnboundFunction;
import org.apache.doris.nereids.analyzer.UnboundInlineTable;
import org.apache.doris.nereids.analyzer.UnboundOneRowRelation;
import org.apache.doris.nereids.analyzer.UnboundSlot;
import org.apache.doris.nereids.analyzer.UnboundStar;
import org.apache.doris.nereids.analyzer.UnboundTableSink;
import org.apache.doris.nereids.analyzer.UnboundVariable;
import org.apache.doris.nereids.exceptions.AnalysisException;
import org.apache.doris.nereids.parser.NereidsParser;
import org.apache.doris.nereids.properties.PhysicalProperties;
import org.apache.doris.nereids.rules.analysis.ExpressionAnalyzer;
import org.apache.doris.nereids.rules.expression.ExpressionRewriteContext;
import org.apache.doris.nereids.rules.expression.rules.ConvertAggStateCast;
import org.apache.doris.nereids.rules.expression.rules.FoldConstantRuleOnFE;
import org.apache.doris.nereids.trees.expressions.Alias;
import org.apache.doris.nereids.trees.expressions.Cast;
import org.apache.doris.nereids.trees.expressions.DefaultValueSlot;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.NamedExpression;
import org.apache.doris.nereids.trees.expressions.functions.scalar.RowTtlExpiration;
import org.apache.doris.nereids.trees.expressions.literal.Literal;
import org.apache.doris.nereids.trees.expressions.literal.NullLiteral;
import org.apache.doris.nereids.trees.plans.Plan;
import org.apache.doris.nereids.trees.plans.algebra.InlineTable;
import org.apache.doris.nereids.trees.plans.commands.ConnectorWriteSchemaUtils;
import org.apache.doris.nereids.trees.plans.commands.info.DMLCommandType;
import org.apache.doris.nereids.trees.plans.logical.LogicalInlineTable;
import org.apache.doris.nereids.trees.plans.logical.LogicalPlan;
import org.apache.doris.nereids.trees.plans.logical.LogicalProject;
import org.apache.doris.nereids.trees.plans.logical.LogicalSubQueryAlias;
import org.apache.doris.nereids.trees.plans.logical.UnboundLogicalSink;
import org.apache.doris.nereids.types.AggStateType;
import org.apache.doris.nereids.types.DataType;
import org.apache.doris.nereids.types.VarcharType;
import org.apache.doris.nereids.util.MoreFieldsThread;
import org.apache.doris.nereids.util.RelationUtil;
import org.apache.doris.nereids.util.TypeCoercionUtils;
import org.apache.doris.proto.InternalService;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.qe.InsertStreamTxnExecutor;
import org.apache.doris.qe.MasterTxnExecutor;
import org.apache.doris.qe.SessionVariable;
import org.apache.doris.qe.StmtExecutor;
import org.apache.doris.service.ExecuteEnv;
import org.apache.doris.service.FrontendOptions;
import org.apache.doris.thrift.TFileFormatType;
import org.apache.doris.thrift.TFileType;
import org.apache.doris.thrift.TLoadTxnBeginRequest;
import org.apache.doris.thrift.TLoadTxnBeginResult;
import org.apache.doris.thrift.TMergeType;
import org.apache.doris.thrift.TStreamLoadPutRequest;
import org.apache.doris.thrift.TTxnParams;
import org.apache.doris.transaction.TransactionEntry;
import org.apache.doris.transaction.TransactionState;
import org.apache.doris.transaction.TransactionStatus;

import com.google.common.base.Strings;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.Lists;
import com.google.common.collect.Sets;
import org.apache.commons.collections4.CollectionUtils;
import org.apache.commons.lang3.StringUtils;

import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;

/**
 * The helper class for insert operation.
 */
public class InsertUtils {

    /**
     * execute insert values in transaction.
     */
    public static void executeBatchInsertTransaction(ConnectContext ctx, String dbName, String tableName,
            List<Column> columns, List<List<NamedExpression>> constantExprsList) {
        if (ctx.isInsertValuesTxnIniting()) { // first time, begin txn
            beginBatchInsertTransaction(ctx, dbName, tableName, columns);
        }
        if (!ctx.getTxnEntry().getTxnConf().getDb().equals(dbName)
                || !ctx.getTxnEntry().getTxnConf().getTbl().equals(tableName)) {
            throw new AnalysisException("Only one table can be inserted in one transaction.");
        }

        TransactionEntry txnEntry = ctx.getTxnEntry();
        int effectRows = 0;
        FormatOptions options = FormatOptions.getDefault();
        for (List<NamedExpression> row : constantExprsList) {
            ++effectRows;
            InternalService.PDataRow data = getRowStringValue(row, options);
            if (data == null) {
                continue;
            }
            List<InternalService.PDataRow> dataToSend = txnEntry.getDataToSend();
            dataToSend.add(data);
            if (dataToSend.size() >= StmtExecutor.MAX_DATA_TO_SEND_FOR_TXN) {
                // send data
                InsertStreamTxnExecutor executor = new InsertStreamTxnExecutor(txnEntry);
                try {
                    executor.sendData();
                } catch (Exception e) {
                    throw new AnalysisException("send data to be failed, because " + e.getMessage(), e);
                }
            }
        }
        txnEntry.setRowsInTransaction(txnEntry.getRowsInTransaction() + effectRows);

        // {'label':'my_label1', 'status':'visible', 'txnId':'123'}
        // {'label':'my_label1', 'status':'visible', 'txnId':'123' 'err':'error messages'}
        String sb = "{'label':'" + ctx.getTxnEntry().getLabel()
                + "', 'status':'" + TransactionStatus.PREPARE.name()
                + "', 'txnId':'" + ctx.getTxnEntry().getTxnConf().getTxnId() + "'"
                + "}";

        ctx.getState().setOk(effectRows, 0, sb);
        // set insert result in connection context,
        // so that user can use `show insert result` to get info of the last insert operation.
        ctx.setOrUpdateInsertResult(
                ctx.getTxnEntry().getTxnConf().getTxnId(),
                ctx.getTxnEntry().getLabel(),
                dbName,
                tableName,
                TransactionStatus.PREPARE,
                effectRows,
                0);
        // update it, so that user can get loaded rows in fe.audit.log
        ctx.updateReturnRows(effectRows);
    }

    /**
     * literal expr in insert operation
     */
    public static InternalService.PDataRow getRowStringValue(List<NamedExpression> cols, FormatOptions options) {
        if (cols.isEmpty()) {
            return null;
        }
        InternalService.PDataRow.Builder row = InternalService.PDataRow.newBuilder();
        for (Expression expr : cols) {
            while (expr instanceof Alias || expr instanceof Cast) {
                expr = expr.child(0);
            }
            if (!(expr instanceof Literal)) {
                throw new AnalysisException(
                        "do not support non-literal expr in transactional insert operation: " + expr.toSql());
            }
            row.addColBuilder().setValue(((Literal) expr).toLegacyLiteral().accept(
                    ExprToStringValueVisitor.INSTANCE, StringValueContext.forStreamLoad(options)));
        }
        return row.build();
    }

    private static void beginBatchInsertTransaction(ConnectContext ctx,
            String dbName, String tblName, List<Column> columns) {
        TransactionEntry txnEntry = ctx.getTxnEntry();
        if (txnEntry.isTransactionBegan()) {
            // FIXME: support mix usage of `insert into values` and `insert into select`
            throw new AnalysisException(
                    "Transaction insert can not insert into values and insert into select at the same time");
        }
        TTxnParams txnConf = txnEntry.getTxnConf();
        SessionVariable sessionVariable = ctx.getSessionVariable();
        long timeoutSecond = ctx.getExecTimeoutS();
        TransactionState.LoadJobSourceType sourceType = TransactionState.LoadJobSourceType.INSERT_STREAMING;
        Database dbObj = Env.getCurrentInternalCatalog()
                .getDbOrException(dbName, s -> new AnalysisException("database is invalid for dbName: " + s));
        Table tblObj = dbObj.getTableOrException(tblName, s -> new AnalysisException("table is invalid: " + s));
        txnConf.setDbId(dbObj.getId()).setTbl(tblName).setDb(dbName);
        txnEntry.setTable(tblObj);
        txnEntry.setDb(dbObj);
        String label = txnEntry.getLabel();
        try {
            long txnId;
            String token = Env.getCurrentEnv().getTokenManager().acquireToken();
            if (Config.isCloudMode() || Env.getCurrentEnv().isMaster()) {
                txnId = Env.getCurrentGlobalTransactionMgr().beginTransaction(
                        txnConf.getDbId(), Lists.newArrayList(tblObj.getId()), label,
                        new TransactionState.TxnCoordinator(TransactionState.TxnSourceType.FE, 0,
                                FrontendOptions.getLocalHostAddress(),
                                ExecuteEnv.getInstance().getStartupTime()),
                        sourceType, timeoutSecond);
            } else {
                MasterTxnExecutor masterTxnExecutor = new MasterTxnExecutor(ctx);
                TLoadTxnBeginRequest request = new TLoadTxnBeginRequest();
                request.setDb(txnConf.getDb()).setTbl(txnConf.getTbl()).setToken(token)
                        .setLabel(label).setUser("").setUserIp("").setPasswd("");
                TLoadTxnBeginResult result = masterTxnExecutor.beginTxn(request);
                txnId = result.getTxnId();
            }
            txnConf.setTxnId(txnId);
            txnConf.setToken(token);
        } catch (Exception e) {
            throw new AnalysisException(e.getMessage(), e);
        }

        TStreamLoadPutRequest request = new TStreamLoadPutRequest();
        long maxExecMemByte = sessionVariable.getMaxExecMemByte();
        String timeZone = sessionVariable.getTimeZone();
        int sendBatchParallelism = sessionVariable.getSendBatchParallelism();
        request.setTxnId(txnConf.getTxnId())
                .setDb(txnConf.getDb())
                .setTbl(txnConf.getTbl())
                .setColumns(columns.stream()
                        .map(Column::getName)
                        .map(n -> n.replace("`", "``"))
                        .map(n -> "`" + n + "`")
                        .collect(Collectors.joining(",")))
                .setFileType(TFileType.FILE_STREAM)
                .setFormatType(TFileFormatType.FORMAT_CSV_PLAIN)
                .setMergeType(TMergeType.APPEND)
                .setThriftRpcTimeoutMs(5000)
                .setLoadId(ctx.queryId())
                .setExecMemLimit(maxExecMemByte)
                .setTimeout((int) timeoutSecond)
                .setTimezone(timeZone)
                .setSendBatchParallelism(sendBatchParallelism)
                .setSequenceCol(columns.stream()
                        .filter(c -> Column.SEQUENCE_COL.equalsIgnoreCase(c.getName()))
                        .map(Column::getName)
                        .findFirst()
                        .orElse(null));

        // execute begin txn
        InsertStreamTxnExecutor executor = new InsertStreamTxnExecutor(txnEntry);
        try {
            executor.beginTransaction(request);
        } catch (Exception e) {
            throw new AnalysisException(e.getMessage(), e);
        }
    }

    /**
     * normalize plan to let it could be process correctly by nereids
     */
    public static Plan normalizePlan(LogicalPlan plan, TableIf table,
            Optional<CascadesContext> analyzeContext,
            Optional<InsertCommandContext> insertCtx) {
        table.readLock();
        try {
            return normalizePlanWithoutLock(plan, table, analyzeContext, insertCtx);
        } finally {
            table.readUnlock();
        }
    }

    private static Plan normalizePlanWithoutLock(LogicalPlan plan, TableIf table,
                                     Optional<CascadesContext> analyzeContext,
                                     Optional<InsertCommandContext> insertCtx) {
        UnboundLogicalSink<? extends Plan> unboundLogicalSink = (UnboundLogicalSink<? extends Plan>) plan;
        // Plugin-driven (flipped) external views: the legacy engine sinks rejected writes to a view (e.g.
        // IcebergTableSink threw on isView()); on the neutral write path that guard must live here, since a
        // flipped catalog reaches a connector sink, not the engine-specific sink.
        if (table instanceof PluginDrivenExternalTable && ((PluginDrivenExternalTable) table).isView()) {
            throw new AnalysisException("Write data to view is not supported");
        }
        // Re-read partial update settings from session variable to handle multi-statement
        // batches where SET and INSERT are parsed together before execution.
        // Only apply to original INSERT statements, not DELETE/UPDATE converted to INSERT.
        if (unboundLogicalSink instanceof UnboundTableSink
                && unboundLogicalSink.getDMLCommandType() == DMLCommandType.INSERT) {
            ConnectContext ctx = ConnectContext.get();
            if (ctx != null) {
                ((UnboundTableSink<? extends Plan>) unboundLogicalSink)
                        .setPartialUpdate(ctx.getSessionVariable().isEnableUniqueKeyPartialUpdate());
                ((UnboundTableSink<? extends Plan>) unboundLogicalSink)
                        .setPartialUpdateNewKeyPolicy(ctx.getSessionVariable().getPartialUpdateNewRowPolicy());
            }
        }
        if (table instanceof OlapTable && ((OlapTable) table).getKeysType() == KeysType.UNIQUE_KEYS) {
            if (unboundLogicalSink instanceof UnboundTableSink
                    && ((UnboundTableSink<? extends Plan>) unboundLogicalSink).isPartialUpdate()) {
                // check the necessary conditions for partial updates
                OlapTable olapTable = (OlapTable) table;

                if (!olapTable.getEnableUniqueKeyMergeOnWrite() || olapTable.isUniqKeyMergeOnWriteWithClusterKeys()) {
                    // when enable_unique_key_partial_update = true,
                    // only unique table with MOW (and without cluster keys)
                    // insert with target columns can consider be a partial update,
                    // and unique table without MOW, insert will be like a normal insert.
                    ((UnboundTableSink<? extends Plan>) unboundLogicalSink).setPartialUpdate(false);
                } else {
                    if (unboundLogicalSink.getDMLCommandType() == DMLCommandType.INSERT) {
                        if (unboundLogicalSink.getColNames().isEmpty()) {
                            ((UnboundTableSink<? extends Plan>) unboundLogicalSink).setPartialUpdate(false);
                        } else {
                            boolean hasSyncMaterializedView = olapTable.getFullSchema().stream()
                                    .anyMatch(col -> col.isMaterializedViewColumn());
                            if (hasSyncMaterializedView) {
                                throw new AnalysisException("Can't do partial update on merge-on-write Unique table"
                                        + " with sync materialized view.");
                            }
                            boolean hasMissingColExceptAutoIncKey = false;
                            boolean hasMissingAutoIncKey = false;
                            for (Column col : olapTable.getFullSchema()) {
                                Optional<String> insertCol = unboundLogicalSink.getColNames().stream()
                                        .filter(c -> c.equalsIgnoreCase(col.getName())).findFirst();
                                if (col.isKey() && !col.isAutoInc() && !insertCol.isPresent()) {
                                    throw new AnalysisException("Partial update should include all key columns,"
                                            + " missing: " + col.getName());
                                }
                                if (CollectionUtils.isNotEmpty(col.getGeneratedColumnsThatReferToThis())
                                        && col.getGeneratedColumnInfo() == null && !insertCol.isPresent()) {
                                    throw new AnalysisException("Partial update should include"
                                            + " all ordinary columns referenced"
                                            + " by generated columns, missing: " + col.getName());
                                }
                                if (!(col.isAutoInc() && col.isKey()) && !insertCol.isPresent()
                                        && (col.isVisible() || (col.isTtlColumn() && olapTable.isDirectRowTtl()))) {
                                    hasMissingColExceptAutoIncKey = true;
                                }
                                if (col.isAutoInc() && col.isKey() && !insertCol.isPresent()) {
                                    hasMissingAutoIncKey = true;
                                }
                            }
                            if (!hasMissingColExceptAutoIncKey) {
                                ((UnboundTableSink<? extends Plan>) unboundLogicalSink).setPartialUpdate(false);
                            } else {
                                if (hasMissingAutoIncKey) {
                                    // becuase of the uniqueness of genetaed value of auto-increment column,
                                    // we convert this load to upsert when is misses auto-increment key column
                                    ((UnboundTableSink<? extends Plan>) unboundLogicalSink).setPartialUpdate(false);
                                }
                            }
                        }
                    }
                }
            }
        }
        Plan query = unboundLogicalSink.child();
        checkGeneratedColumnForInsertIntoSelect(table, unboundLogicalSink, insertCtx);
        Optional<List<Column>> writeOnlyDefaultColumns = writeOnlyDefaultColumns(table);
        if (!(query instanceof UnboundInlineTable)) {
            if (writeOnlyDefaultColumns.isPresent()) {
                return plan.withChildren(resolveSelectDefaultReferences(
                        query, writeOnlyDefaultColumns, table, unboundLogicalSink.getNameParts()));
            }
            return plan;
        }

        UnboundInlineTable unboundInlineTable = (UnboundInlineTable) query;
        ImmutableList.Builder<List<NamedExpression>> optimizedRowConstructors
                = ImmutableList.builderWithExpectedSize(unboundInlineTable.getConstantExprsList().size());
        List<Column> columns = connectorWriteSchema(table, false);
        Map<String, Expression> staticPartitions = null;
        if (unboundLogicalSink instanceof UnboundConnectorTableSink) {
            staticPartitions = ((UnboundConnectorTableSink<?>) unboundLogicalSink).getStaticPartitionKeyValues();
        }
        if (staticPartitions != null && !staticPartitions.isEmpty()
                && CollectionUtils.isEmpty(unboundLogicalSink.getColNames())) {
            // Static partition columns get their values from the PARTITION clause instead of the
            // inline VALUES list, so they must be excluded from the implicit target schema before
            // the column-count check below. Otherwise e.g. Hive table (v, dt) with
            // PARTITION(dt='x') VALUES (1) would be checked against 2 columns and fail with
            // "Column count doesn't match value count".
            // Match case-insensitively via Locale.ROOT because partition column names are
            // case-insensitive (Hive stores them lowercase in HMS), avoiding locale-dependent
            // folding (e.g. the Turkish 'I').
            Set<String> staticPartitionColNames = staticPartitions.keySet().stream()
                    .map(name -> name.toLowerCase(Locale.ROOT))
                    .collect(Collectors.toSet());
            columns = columns.stream()
                    .filter(column -> !staticPartitionColNames.contains(column.getName().toLowerCase(Locale.ROOT)))
                    .collect(ImmutableList.toImmutableList());
        }

        ConnectContext context = ConnectContext.get();
        ExpressionRewriteContext rewriteContext = null;
        if (context != null && context.getStatementContext() != null) {
            if (unboundLogicalSink instanceof UnboundConnectorTableSink) {
                recordGeneratedDefaults(context.getStatementContext(), table.getId(), unboundLogicalSink.getColNames(),
                        columns, unboundInlineTable.getConstantExprsList());
            }
            rewriteContext = new ExpressionRewriteContext(
                    CascadesContext.initContext(
                            context.getStatementContext(), unboundInlineTable, PhysicalProperties.ANY
                    )
            );
        }

        Optional<ExpressionAnalyzer> analyzer = analyzeContext.map(
                cascadesContext -> buildExprAnalyzer(plan, cascadesContext)
        );
        boolean strictCast = SessionVariable.enableStrictCast();
        for (List<NamedExpression> values : unboundInlineTable.getConstantExprsList()) {
            ImmutableList.Builder<NamedExpression> optimizedRowConstructor = ImmutableList.builder();
            if (values.isEmpty()) {
                if (CollectionUtils.isNotEmpty(unboundLogicalSink.getColNames())) {
                    throw new AnalysisException("value list should not be empty if columns are specified");
                }
                for (int i = 0; i < columns.size(); i++) {
                    Column column = columns.get(i);
                    NamedExpression defaultExpression = generateDefaultExpression(column);
                    addColumnValue(analyzer, optimizedRowConstructor, defaultExpression,
                            null, rewriteContext, strictCast);
                }
            } else {
                if (CollectionUtils.isNotEmpty(unboundLogicalSink.getColNames())) {
                    if (values.size() != unboundLogicalSink.getColNames().size()) {
                        throw new AnalysisException("Column count doesn't match value count");
                    }
                    for (int i = 0; i < values.size(); i++) {
                        Column sameNameColumn = resolveExplicitConnectorWriteColumn(
                                table, unboundLogicalSink.getColNames().get(i));
                        if (sameNameColumn.getGeneratedColumnInfo() != null
                                && !(values.get(i) instanceof DefaultValueSlot)) {
                            throw new AnalysisException("The value specified for generated column '"
                                    + sameNameColumn.getName()
                                    + "' in table '" + table.getName() + "' is not allowed.");
                        }
                        if (values.get(i) instanceof DefaultValueSlot) {
                            NamedExpression defaultExpression = generateDefaultExpression(sameNameColumn);
                            addColumnValue(analyzer, optimizedRowConstructor, defaultExpression,
                                    null, rewriteContext, strictCast);
                        } else {
                            DataType targetType = DataType.fromCatalogType(sameNameColumn.getType());
                            NamedExpression value = resolveDefaultReferences(values.get(i),
                                    writeOnlyDefaultColumns, table, unboundLogicalSink.getNameParts());
                            if (sameNameColumn.isTtlColumn() && targetType.isBigIntType()) {
                                value = new UnboundAlias(new RowTtlExpiration(
                                        value instanceof Alias || value instanceof UnboundAlias
                                                ? value.child(0) : value));
                            }
                            addColumnValue(analyzer, optimizedRowConstructor, value,
                                    targetType, rewriteContext, strictCast, sameNameColumn);
                        }
                    }
                } else {
                    if (values.size() != columns.size()) {
                        throw new AnalysisException("Column count doesn't match value count");
                    }
                    for (int i = 0; i < columns.size(); i++) {
                        if (columns.get(i).getGeneratedColumnInfo() != null
                                && !(values.get(i) instanceof DefaultValueSlot)) {
                            throw new AnalysisException("The value specified for generated column '"
                                    + columns.get(i).getName()
                                    + "' in table '" + table.getName() + "' is not allowed.");
                        }
                        if (values.get(i) instanceof DefaultValueSlot) {
                            NamedExpression defaultExpression = generateDefaultExpression(columns.get(i));
                            addColumnValue(analyzer, optimizedRowConstructor, defaultExpression,
                                    null, rewriteContext, strictCast);
                        } else {
                            DataType targetType = DataType.fromCatalogType(columns.get(i).getType());
                            NamedExpression value = resolveDefaultReferences(values.get(i),
                                    writeOnlyDefaultColumns, table, unboundLogicalSink.getNameParts());
                            addColumnValue(analyzer, optimizedRowConstructor, value, targetType,
                                    rewriteContext, strictCast, columns.get(i));
                        }
                    }
                }
            }
            optimizedRowConstructors.add(optimizedRowConstructor.build());
        }
        return plan.withChildren(new LogicalInlineTable(optimizedRowConstructors.build()));
    }

    // DEFAULT placeholders become ordinary NULL expressions during VALUES normalization. Preserve
    // the distinction from an explicit SQL NULL for connector-generated columns.
    static void recordGeneratedDefaults(StatementContext statement, long tableId, List<String> names,
            List<Column> schema, List<List<NamedExpression>> rows) {
        var rules = statement.getConnectorWriteRules(tableId);
        if (rules.isEmpty()) {
            return;
        }
        Set<String> generated = Sets.newTreeSet(String.CASE_INSENSITIVE_ORDER);
        generated.addAll(rules.get().getGeneratedColumns().keySet());
        List<String> targets = CollectionUtils.isEmpty(names)
                ? schema.stream().map(Column::getName).collect(Collectors.toList()) : names;
        Set<String> implicit = Sets.newHashSet();
        for (int i = 0; i < targets.size(); i++) {
            String name = targets.get(i);
            if (!generated.contains(name)) {
                continue;
            }
            int defaults = 0;
            for (List<NamedExpression> row : rows) {
                if (row.isEmpty() || i < row.size() && row.get(i) instanceof DefaultValueSlot) {
                    defaults++;
                }
            }
            if (defaults == rows.size()) {
                implicit.add(name);
            } else if (defaults > 0) {
                throw new AnalysisException("Cannot mix DEFAULT and explicit generated values for column " + name);
            }
        }
        statement.setConnectorGeneratedDefaults(tableId, implicit);
    }

    static List<Column> connectorWriteSchema(TableIf table, boolean full) {
        return pinnedConnectorWriteSchema(table).orElseGet(() -> table.getBaseSchema(full));
    }

    private static Optional<List<Column>> pinnedConnectorWriteSchema(TableIf table) {
        ConnectContext context = ConnectContext.get();
        if (context == null || context.getStatementContext() == null) {
            return Optional.empty();
        }
        return context.getStatementContext().getConnectorWriteSchema(table.getId());
    }

    /**
     * The pinned writer schema of a target whose column defaults apply to writes only. The read schema of such a
     * table carries no defaults, so DEFAULT(column) in an INSERT into it must resolve against this schema.
     */
    private static Optional<List<Column>> writeOnlyDefaultColumns(TableIf table) {
        if (!(table instanceof PluginDrivenExternalTable)
                || !((PluginDrivenExternalTable) table).hasWriteOnlyDefaults()) {
            return Optional.empty();
        }
        return pinnedConnectorWriteSchema(table);
    }

    /** Resolve DEFAULT(column) in one inserted value by name against the target's pinned writer schema. */
    private static NamedExpression resolveDefaultReferences(NamedExpression value,
            Optional<List<Column>> writeOnlyDefaultColumns, TableIf table, List<String> targetNameParts) {
        if (!writeOnlyDefaultColumns.isPresent()) {
            return value;
        }
        if (value instanceof UnboundStar) {
            // SELECT * REPLACE(expr AS c) keeps its replacements in the star, not as expression children, so
            // resolving the star's expression tree would leave a DEFAULT(c) there to bind against the source.
            UnboundStar star = (UnboundStar) value;
            return new UnboundStar(star.getQualifier(), star.getExceptedSlots(), star.getReplacedAlias().stream()
                    .map(replace -> resolveDefaultReferences(replace, writeOnlyDefaultColumns, table, targetNameParts))
                    .collect(ImmutableList.toImmutableList()), star.getIndexInSqlString());
        }
        return (NamedExpression) ConnectorWriteSchemaUtils.resolveDefaultReferences(value,
                writeOnlyDefaultColumns.get(), (ExternalTable) table, ConnectContext.get(), targetNameParts, null);
    }

    /**
     * Resolve DEFAULT(column) in the select lists of an INSERT ... SELECT, including the replacements of
     * SELECT * REPLACE, by name against the target's pinned writer schema, before the source relations are
     * bound, so it names a target column whatever the source is.
     * A derived table in FROM is a query of its own: DEFAULT(column) in it names a column of its own FROM clause,
     * as without this resolution, so it is left alone.
     */
    private static Plan resolveSelectDefaultReferences(Plan query, Optional<List<Column>> writeOnlyDefaultColumns,
            TableIf table, List<String> targetNameParts) {
        if (query instanceof LogicalSubQueryAlias) {
            return query;
        }
        Plan plan = query.withChildren(child -> resolveSelectDefaultReferences(
                child, writeOnlyDefaultColumns, table, targetNameParts));
        if (plan instanceof LogicalProject) {
            LogicalProject<?> project = (LogicalProject<?>) plan;
            return project.withProjects(project.getProjects().stream()
                    .map(projection -> resolveDefaultReferences(
                            projection, writeOnlyDefaultColumns, table, targetNameParts))
                    .collect(ImmutableList.toImmutableList()));
        }
        if (plan instanceof UnboundOneRowRelation) {
            UnboundOneRowRelation relation = (UnboundOneRowRelation) plan;
            return new UnboundOneRowRelation(relation.getRelationId(), relation.getProjects().stream()
                    .map(projection -> resolveDefaultReferences(
                            projection, writeOnlyDefaultColumns, table, targetNameParts))
                    .collect(ImmutableList.toImmutableList()));
        }
        return plan;
    }

    static void pinConnectorWriteSchema(StatementContext statementContext, TableIf targetTableIf,
            LogicalPlan logicalQuery, Optional<String> branchName) {
        if (!(targetTableIf instanceof PluginDrivenExternalTable)
                || !(logicalQuery instanceof UnboundConnectorTableSink)
                || ((UnboundConnectorTableSink<?>) logicalQuery).isRewrite()
                || statementContext.getConnectorWriteSchema(targetTableIf.getId()).isPresent()) {
            return;
        }
        PluginDrivenExternalTable targetTable = (PluginDrivenExternalTable) targetTableIf;
        targetTable.resolveWriteColumns(branchName)
                .ifPresent(columns -> statementContext.setConnectorWriteSchema(
                        targetTableIf.getId(), columns));
    }

    /**
     * Records on the context of an INSERT OVERWRITE's inner insert the writer generation the plan of the overwrite
     * was normalized against.
     */
    static void recordNormalizedWriteGeneration(StatementContext statementContext, TableIf targetTableIf,
            PluginDrivenInsertCommandContext insertCtx) {
        statementContext.getConnectorWriteSchema(targetTableIf.getId())
                .ifPresent(writeSchema -> insertCtx.setNormalizedWriteGeneration(writeSchema,
                        statementContext.getConnectorWriteMetadataIdentity(targetTableIf.getId()),
                        statementContext.getConnectorGeneratedDefaults(targetTableIf.getId())));
    }

    /** Checks CREATE ownership after each attempt pins its independently resolved write target. */
    static void checkExpectedWriteMetadataIdentity(StatementContext statementContext, TableIf targetTableIf,
            Optional<InsertCommandContext> insertCtx) {
        if (insertCtx.isPresent() && insertCtx.get() instanceof PluginDrivenInsertCommandContext pluginCtx) {
            Optional<String> expected = pluginCtx.getExpectedWriteMetadataIdentity();
            if (expected.isPresent() && !expected.equals(
                    statementContext.getConnectorWriteMetadataIdentity(targetTableIf.getId()))) {
                throw new AnalysisException("CTAS target table " + targetTableIf.getName()
                        + " changed or was replaced before INSERT binding; retry the CTAS statement");
            }
        }
    }

    /**
     * INSERT OVERWRITE normalizes its plan against the writer schema it pinned, expanding DEFAULT and bare rows by
     * position and casting values to the column types, and then runs an inner insert that pins the writer schema
     * again. Without a column list that insert binds the normalized values by position, so values normalized for
     * one generation would be written into other columns of another. Fail the statement instead, as the commit
     * fences do for a schema that changes later.
     */
    static void checkNormalizedWriteGeneration(StatementContext statementContext, TableIf targetTableIf,
            Optional<InsertCommandContext> insertCtx) {
        if (!insertCtx.isPresent() || !(insertCtx.get() instanceof PluginDrivenInsertCommandContext)) {
            return;
        }
        PluginDrivenInsertCommandContext pluginCtx = (PluginDrivenInsertCommandContext) insertCtx.get();
        if (!pluginCtx.getNormalizedWriteSchema().isPresent()) {
            return;
        }
        Optional<List<Column>> writeSchema = statementContext.getConnectorWriteSchema(targetTableIf.getId());
        if (!writeSchema.isPresent()
                || !sameWriteGeneration(pluginCtx.getNormalizedWriteSchema().get(), writeSchema.get())
                || !pluginCtx.getNormalizedWriteMetadataIdentity().equals(
                        statementContext.getConnectorWriteMetadataIdentity(targetTableIf.getId()))) {
            throw new AnalysisException("Table " + targetTableIf.getName()
                    + " changed while INSERT OVERWRITE was planning its write; retry the statement");
        }
        // The inner INSERT uses an already normalized child. Restore the DEFAULT markers only
        // after verifying the new writer schema and metadata identity for this planning attempt.
        if (!pluginCtx.getNormalizedGeneratedDefaults().isEmpty()) {
            if (statementContext.getConnectorWriteRules(targetTableIf.getId()).isEmpty()) {
                throw new AnalysisException("Missing generated column rules while re-binding INSERT OVERWRITE");
            }
            statementContext.setConnectorGeneratedDefaults(targetTableIf.getId(),
                    pluginCtx.getNormalizedGeneratedDefaults());
        }
    }

    private static boolean sameWriteGeneration(List<Column> normalized, List<Column> pinned) {
        if (normalized.size() != pinned.size()) {
            return false;
        }
        for (int i = 0; i < normalized.size(); i++) {
            Column expected = normalized.get(i);
            Column actual = pinned.get(i);
            if (!expected.getName().equals(actual.getName()) || expected.getUniqueId() != actual.getUniqueId()
                    || !expected.getType().equals(actual.getType()) || expected.isAllowNull() != actual.isAllowNull()
                    || !Objects.equals(expected.getDefaultValueSql(), actual.getDefaultValueSql())) {
                return false;
            }
        }
        return true;
    }

    static Column resolveExplicitConnectorWriteColumn(TableIf table, String name) {
        Column column = connectorWriteSchema(table, true).stream()
                .filter(candidate -> candidate.getName().equalsIgnoreCase(name))
                .findFirst()
                .orElse(null);
        if (column == null && table instanceof PluginDrivenExternalTable) {
            // A connector's pinned writer schema contains data columns only. Consult the latest full target
            // schema solely for engine-managed invisible columns so an explicit row-lineage column retains
            // the established rejection instead of being misreported as an unknown data column.
            column = ((PluginDrivenExternalTable) table).getFullSchema(Optional.empty()).stream()
                    .filter(candidate -> !candidate.isVisible())
                    .filter(candidate -> candidate.getName().equalsIgnoreCase(name))
                    .findFirst()
                    .orElse(null);
        }
        if (column == null) {
            throw new AnalysisException("Unknown column '" + name + "' in target table.");
        }
        if (table instanceof PluginDrivenExternalTable && !column.isVisible()) {
            throw new AnalysisException(
                    "Cannot specify invisible column '" + name + "' in INSERT statement");
        }
        return column;
    }

    /** buildAnalyzer */
    public static ExpressionAnalyzer buildExprAnalyzer(Plan plan, CascadesContext analyzeContext) {
        return new ExpressionAnalyzer(plan, new Scope(ImmutableList.of()),
            analyzeContext, false, false) {
            @Override
            public Expression visitCast(Cast cast, ExpressionRewriteContext context) {
                Expression expr = super.visitCast(cast, context);
                if (expr instanceof Cast) {
                    if (expr.child(0).getDataType() instanceof AggStateType) {
                        expr = ConvertAggStateCast.convert((Cast) expr);
                    } else {
                        expr = foldConstantAfterBind(expr, context);
                    }
                }
                return expr;
            }

            @Override
            public Expression visitUnboundFunction(UnboundFunction unboundFunction, ExpressionRewriteContext context) {
                Expression expr = super.visitUnboundFunction(unboundFunction, context);
                if (expr instanceof UnboundFunction) {
                    throw new IllegalStateException("Can not analyze function " + unboundFunction.getName());
                }
                return expr;
            }

            @Override
            public Expression visitUnboundSlot(UnboundSlot unboundSlot, ExpressionRewriteContext context) {
                Expression expr = super.visitUnboundSlot(unboundSlot, context);
                if (expr instanceof UnboundFunction) {
                    throw new AnalysisException("Can not analyze slot " + unboundSlot.getName());
                }
                return expr;
            }

            @Override
            public Expression visitUnboundVariable(UnboundVariable unboundVariable, ExpressionRewriteContext context) {
                Expression expr = super.visitUnboundVariable(unboundVariable, context);
                if (expr instanceof UnboundVariable) {
                    throw new AnalysisException("Can not analyze variable " + unboundVariable.getName());
                }
                return expr;
            }

            @Override
            public Expression visitUnboundAlias(UnboundAlias unboundAlias, ExpressionRewriteContext context) {
                Expression expr = super.visitUnboundAlias(unboundAlias, context);
                if (expr instanceof UnboundVariable) {
                    throw new AnalysisException("Can not analyze alias");
                }
                return expr;
            }

            @Override
            public Expression visitUnboundStar(UnboundStar unboundStar, ExpressionRewriteContext context) {
                Expression expr = super.visitUnboundStar(unboundStar, context);
                if (expr instanceof UnboundStar) {
                    List<String> qualifier = unboundStar.getQualifier();
                    List<String> qualified = new ArrayList<>(qualifier);
                    qualified.add("*");
                    throw new AnalysisException("Can not analyze " + StringUtils.join(qualified, "."));
                }
                return expr;
            }
        };
    }

    private static void addColumnValue(
            Optional<ExpressionAnalyzer> analyzer,
            ImmutableList.Builder<NamedExpression> optimizedRowConstructor,
            NamedExpression value, DataType targetType, ExpressionRewriteContext rewriteContext,
            boolean strictCast) {
        addColumnValue(analyzer, optimizedRowConstructor, value, targetType, rewriteContext, strictCast, null);
    }

    private static void addColumnValue(Optional<ExpressionAnalyzer> analyzer,
            ImmutableList.Builder<NamedExpression> optimizedRowConstructor,
            NamedExpression value, DataType targetType, ExpressionRewriteContext rewriteContext,
            boolean strictCast, Column targetColumn) {
        if (targetColumn != null && targetColumn.getConnectorStringWriteType() != null) {
            // Preserve textual input until binding can apply the connector's semantic conversion.
            if (!analyzer.isPresent()) {
                optimizedRowConstructor.add(value);
                return;
            }
            value = (NamedExpression) analyzer.get().analyze(value,
                    new ExpressionRewriteContext(analyzer.get().getCascadesContext()));
            Expression input = value instanceof Alias ? value.child(0) : value;
            value = new Alias(ConnectorWriteValueConverter.convert(targetColumn, input), value.getName());
        }
        if (targetType != null) {
            // In strict cast/insert mode, we don't cast to target varchar type here,
            // we cast to varchar max here and do substring accordingly in BindSink.
            if (strictCast && (targetType.isVarcharType() || targetType.isCharType())) {
                value = castValue(value, VarcharType.MAX_VARCHAR_TYPE);
            } else {
                value = castValue(value, targetType);
            }
        }
        if (analyzer.isPresent() && !(value instanceof Alias && value.child(0) instanceof Literal)) {
            ExpressionAnalyzer expressionAnalyzer = analyzer.get();
            value = (NamedExpression) expressionAnalyzer.analyze(
                    value, new ExpressionRewriteContext(expressionAnalyzer.getCascadesContext())
            );
            value = rewriteContext == null
                    ? value
                    : (NamedExpression) foldConstantAfterBind(value, rewriteContext);
        }
        optimizedRowConstructor.add(value);
    }

    private static Expression foldConstantAfterBind(
            Expression expression, ExpressionRewriteContext rewriteContext) {
        return MoreFieldsThread.keepFunctionSignature(
                () -> FoldConstantRuleOnFE.evaluate(expression, rewriteContext));
    }

    private static NamedExpression castValue(Expression value, DataType targetType) {
        if (value instanceof Alias) {
            Expression oldChild = value.child(0);
            Expression newChild = TypeCoercionUtils.castUnbound(oldChild, targetType);
            return (Alias) (oldChild == newChild ? value : value.withChildren(newChild));
        } else if (value instanceof UnboundAlias) {
            UnboundAlias unboundAlias = (UnboundAlias) value;
            return new UnboundAlias(TypeCoercionUtils.castUnbound(unboundAlias.child(), targetType));
        } else {
            return new UnboundAlias(TypeCoercionUtils.castUnbound(value, targetType));
        }
    }

    /**
     * get target table from names.
     */
    public static TableIf getTargetTable(Plan plan, ConnectContext ctx) {
        List<String> tableQualifier = getTargetTableQualified(plan, ctx);
        return RelationUtil.getTable(tableQualifier, ctx.getEnv(), Optional.empty());
    }

    /**
     * get target table from names.
     */
    public static List<String> getTargetTableQualified(Plan plan, ConnectContext ctx) {
        UnboundLogicalSink<? extends Plan> unboundTableSink;
        if (plan instanceof UnboundTableSink) {
            unboundTableSink = (UnboundTableSink<? extends Plan>) plan;
        } else if (plan instanceof UnboundDictionarySink) {
            unboundTableSink = (UnboundDictionarySink<? extends Plan>) plan;
        } else if (plan instanceof UnboundBlackholeSink) {
            unboundTableSink = (UnboundBlackholeSink<? extends Plan>) plan;
        } else if (plan instanceof UnboundConnectorTableSink) {
            unboundTableSink = (UnboundConnectorTableSink<? extends Plan>) plan;
        } else {
            throw new AnalysisException(
                    "the root of plan only accept Olap, Dictionary, Hive, Iceberg, Connector"
                            + " or Jdbc table sink, but it is "
                            + plan.getType());
        }
        return RelationUtil.getQualifierName(ctx, unboundTableSink.getNameParts());
    }

    static NamedExpression generateDefaultExpression(Column column) {
        GeneratedColumnInfo generatedColumnInfo = column.getGeneratedColumnInfo();
        // Using NullLiteral as a placeholder.
        // If return the expr in generatedColumnInfo, will lead to slot not found error in analyze.
        // Instead, getting the generated column expr and analyze the expr in BindSink can avoid the error.
        if (generatedColumnInfo != null) {
            return new Alias(new NullLiteral(DataType.fromCatalogType(column.getType())), column.getName());
        }
        String defaultValueSql = column.getDefaultValueSql();
        if (defaultValueSql == null) {
            if (!column.isAllowNull() && !column.isAutoInc()) {
                throw new AnalysisException("Column has no default value, column=" + column.getName());
            }
            return new Alias(Literal.of(column.getDefaultValue())
                    .checkedCastWithStrictChecking(DataType.fromCatalogType(column.getType())),
                    column.getName());
        } else {
            Expression defualtValueExpression = new NereidsParser().parseExpression(
                    defaultValueSql);
            if (!(defualtValueExpression instanceof UnboundAlias)) {
                defualtValueExpression = new UnboundAlias(defualtValueExpression);
            }
            return (NamedExpression) defualtValueExpression;
        }
    }

    /**
     * get plan for explain.
     */
    public static Plan getPlanForExplain(
            ConnectContext ctx, Optional<CascadesContext> analyzeContext, LogicalPlan logicalQuery) {
        return getPlanForExplain(ctx, analyzeContext, logicalQuery, Optional.empty());
    }

    /** Normalize an INSERT plan for EXPLAIN against the connector writer schema of its target ref. */
    public static Plan getPlanForExplain(ConnectContext ctx, Optional<CascadesContext> analyzeContext,
            LogicalPlan logicalQuery, Optional<String> branchName) {
        TableIf targetTable = InsertUtils.getTargetTable(logicalQuery, ctx);
        pinConnectorWriteSchema(ctx.getStatementContext(), targetTable, logicalQuery, branchName);
        return InsertUtils.normalizePlan(
                logicalQuery, targetTable, analyzeContext, Optional.empty());
    }

    /** supportFastInsertIntoValues */
    public static boolean supportFastInsertIntoValues(
            LogicalPlan logicalPlan, TableIf targetTableIf, ConnectContext ctx) {
        return logicalPlan instanceof UnboundTableSink && logicalPlan.child(0) instanceof InlineTable
                && targetTableIf instanceof OlapTable
                && ctx != null && ctx.getSessionVariable().isEnableFastAnalyzeInsertIntoValues();
    }

    // check for insert into t1(a,b,gen_col) select 1,2,3;
    private static void checkGeneratedColumnForInsertIntoSelect(TableIf table,
            UnboundLogicalSink<? extends Plan> unboundLogicalSink, Optional<InsertCommandContext> insertCtx) {
        // should not check delete stmt, because deletestmt can transform to insert delete sign
        if (unboundLogicalSink.getDMLCommandType() == DMLCommandType.DELETE
                || unboundLogicalSink.getDMLCommandType() == DMLCommandType.GROUP_COMMIT) {
            return;
        }
        // This is for the insert overwrite values(),()
        // Insert overwrite stmt can enter normalizePlan() twice.
        // Insert overwrite values(),() is checked in the first time when deal with ConstantExprsList,
        // and then the insert into values(),() will be transformed to insert into union all in normalizePlan,
        // and this function is for insert into select, which will check the insert into union all again,
        // and that is no need, also will lead to problems.
        // So for insert overwrite values(),(), this check is only performed
        // when it first enters the normalizePlan checking constantExprsList
        if (insertCtx.isPresent() && insertCtx.get() instanceof OlapInsertCommandContext
                && ((OlapInsertCommandContext) insertCtx.get()).isOverwrite()) {
            return;
        }
        Plan query = unboundLogicalSink.child();
        if (table instanceof OlapTable && !(query instanceof InlineTable)) {
            OlapTable olapTable = (OlapTable) table;
            Set<String> insertNames = Sets.newHashSet();
            if (unboundLogicalSink.getColNames() != null) {
                insertNames.addAll(unboundLogicalSink.getColNames());
            }
            if (insertNames.isEmpty()) {
                for (Column col : olapTable.getFullSchema()) {
                    if (col.getGeneratedColumnInfo() != null) {
                        throw new AnalysisException("The value specified for generated column '"
                                + col.getName()
                                + "' in table '" + table.getName() + "' is not allowed.");
                    }
                }
            } else {
                for (Column col : olapTable.getFullSchema()) {
                    if (col.getGeneratedColumnInfo() != null && insertNames.contains(col.getName())) {
                        throw new AnalysisException("The value specified for generated column '"
                                + col.getName()
                                + "' in table '" + table.getName() + "' is not allowed.");
                    }
                }
            }
        }
    }

    /**
     * Cut the error message to ensure it fits within MySQL error packet size limit.
     * @param msg the main error message
     * @param firstErrorMsg the first error message from coordinator
     * @param url the tracking URL for error log
     * @return the final truncated error message
     */
    public static String getFinalErrorMsg(String msg, String firstErrorMsg, String url) {
        int maxTotalBytes = 512;

        // For test
        // 1. error msg length > 512, we will truncate it first to make sure the URL
        //    and FirstErrorMsg keep complete.
        // 2. if the FirstErrorMsg and URL length > 512 too, we will remind user use
        //    `show load` too see detail
        if (DebugPointUtil.isEnable("TestErrorMsgTruncate")) {
            StringBuilder sb = new StringBuilder();
            for (int i = 0; i < 128; i++) {
                sb.append("Test");
            }
            msg = sb.toString();
            firstErrorMsg = sb.toString();
            url = sb.toString();
        }

        // Calculate lengths first to avoid unnecessary string concatenation
        int firstErrorMsgPartLen = 0;
        int urlPartLen = 0;

        if (!Strings.isNullOrEmpty(firstErrorMsg)) {
            firstErrorMsgPartLen = ". first_error_msg: ".length() + firstErrorMsg.length();
        }

        if (!Strings.isNullOrEmpty(url)) {
            urlPartLen = ". url: ".length() + url.length();
        }

        // use boolean too avoid string copy
        boolean useFirstErrorMsgPlaceholder = false;
        boolean useUrlPlaceholder = false;

        // special case: url length > 512 or first error msg length > 512 or sum > 512
        if (urlPartLen > maxTotalBytes && firstErrorMsgPartLen > maxTotalBytes) {
            useUrlPlaceholder = true;
            urlPartLen = ". url: please use `show load` for detail msg".length();
            // only show once is enough
            firstErrorMsgPartLen = 0;
        } else if (urlPartLen > maxTotalBytes) {
            useUrlPlaceholder = true;
            urlPartLen = ". url: please use `show load` for detail msg".length();
        } else if (firstErrorMsgPartLen > maxTotalBytes) {
            useFirstErrorMsgPlaceholder = true;
            firstErrorMsgPartLen = ". first_error_msg: please use `show load` for detail msg".length();
        } else if (urlPartLen + firstErrorMsgPartLen > maxTotalBytes) {
            int tempLen = ". url: please use `show load` for detail msg".length();
            if (tempLen + firstErrorMsgPartLen > maxTotalBytes) {
                // just leave firstErrorMsg
                urlPartLen = 0;
            } else {
                useUrlPlaceholder = true;
                urlPartLen = tempLen;
            }
        }

        int maxMessageBytes = maxTotalBytes - firstErrorMsgPartLen - urlPartLen;

        if (msg.length() > maxMessageBytes && maxMessageBytes > 0) {
            msg = msg.substring(0, maxMessageBytes - 1);
        }

        StringBuilder finalErrorMsg = new StringBuilder();
        finalErrorMsg.append(msg);

        // Append firstErrorMsg part directly
        if (firstErrorMsgPartLen > 0) {
            if (useFirstErrorMsgPlaceholder) {
                finalErrorMsg.append(". first_error_msg: please use `show load` for detail msg");
            } else {
                finalErrorMsg.append(". first_error_msg: ").append(firstErrorMsg);
            }
        }

        // Append url part directly
        if (urlPartLen > 0) {
            if (useUrlPlaceholder) {
                finalErrorMsg.append(". url: please use `show load` for detail msg");
            } else {
                finalErrorMsg.append(". url: ").append(url);
            }
        }

        return finalErrorMsg.toString();
    }
}
