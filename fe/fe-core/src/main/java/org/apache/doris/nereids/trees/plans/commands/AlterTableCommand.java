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

import org.apache.doris.analysis.ColumnPath;
import org.apache.doris.analysis.StmtType;
import org.apache.doris.catalog.AggregateType;
import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.DatabaseIf;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.KeysType;
import org.apache.doris.catalog.MaterializedIndex;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.catalog.TableIf;
import org.apache.doris.catalog.Type;
import org.apache.doris.catalog.info.ColumnPosition;
import org.apache.doris.catalog.info.TableNameInfo;
import org.apache.doris.common.AnalysisException;
import org.apache.doris.common.DdlException;
import org.apache.doris.common.ErrorCode;
import org.apache.doris.common.ErrorReport;
import org.apache.doris.common.UserException;
import org.apache.doris.common.util.InternalDatabaseUtil;
import org.apache.doris.common.util.PropertyAnalyzer;
import org.apache.doris.datasource.CatalogIf;
import org.apache.doris.datasource.InternalCatalog;
import org.apache.doris.datasource.plugin.PluginDrivenExternalTable;
import org.apache.doris.mysql.privilege.AccessControllerManager;
import org.apache.doris.mysql.privilege.PrivPredicate;
import org.apache.doris.nereids.trees.plans.PlanType;
import org.apache.doris.nereids.trees.plans.commands.info.AddColumnOp;
import org.apache.doris.nereids.trees.plans.commands.info.AddPartitionFieldOp;
import org.apache.doris.nereids.trees.plans.commands.info.AddRollupOp;
import org.apache.doris.nereids.trees.plans.commands.info.AlterTableOp;
import org.apache.doris.nereids.trees.plans.commands.info.ColumnAlterOp;
import org.apache.doris.nereids.trees.plans.commands.info.ColumnDefinition;
import org.apache.doris.nereids.trees.plans.commands.info.CreateOrReplaceBranchOp;
import org.apache.doris.nereids.trees.plans.commands.info.CreateOrReplaceTagOp;
import org.apache.doris.nereids.trees.plans.commands.info.DropBranchOp;
import org.apache.doris.nereids.trees.plans.commands.info.DropPartitionFieldOp;
import org.apache.doris.nereids.trees.plans.commands.info.DropRollupOp;
import org.apache.doris.nereids.trees.plans.commands.info.DropTagOp;
import org.apache.doris.nereids.trees.plans.commands.info.EnableFeatureOp;
import org.apache.doris.nereids.trees.plans.commands.info.ModifyColumnCommentOp;
import org.apache.doris.nereids.trees.plans.commands.info.ModifyColumnOp;
import org.apache.doris.nereids.trees.plans.commands.info.ModifyTablePropertiesOp;
import org.apache.doris.nereids.trees.plans.commands.info.RenameTableOp;
import org.apache.doris.nereids.trees.plans.commands.info.ReplacePartitionFieldOp;
import org.apache.doris.nereids.trees.plans.commands.info.ReplaceTableOp;
import org.apache.doris.nereids.trees.plans.visitor.PlanVisitor;
import org.apache.doris.nereids.types.DataType;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.qe.StmtExecutor;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * AlterTableCommand
 */
public class AlterTableCommand extends Command implements ForwardWithSync {
    /** An authorized table and the names used for lookup and authorization. */
    public record ReplaceTableBinding(TableIf table, String lookupName, String name) {
    }

    /** The database and tables authorized for a single execution. */
    public record ReplaceTableBindings(DatabaseIf<?> database, String databaseLookupName, String databaseName,
            ReplaceTableBinding original, ReplaceTableBinding replacement) {
    }

    private TableNameInfo tbl;
    private List<AlterTableOp> ops;
    private List<AlterTableOp> originOps;

    public AlterTableCommand(TableNameInfo tbl, List<AlterTableOp> ops) {
        super(PlanType.ALTER_TABLE_COMMAND);
        this.tbl = tbl;
        this.ops = ops;
        this.originOps = ops;
    }

    public TableNameInfo getTbl() {
        return tbl;
    }

    /**
     * getOps
     */
    public List<AlterTableOp> getOps() {
        return ops;
    }

    /**
     * validate
     */
    private ReplaceTableBindings validate(ConnectContext ctx) throws UserException {
        if (tbl == null) {
            ErrorReport.reportAnalysisException(ErrorCode.ERR_NO_TABLES_USED);
        }
        tbl.analyze(ctx.getNameSpaceContext());
        InternalDatabaseUtil.checkDatabase(tbl.getDb(), ConnectContext.get());
        String ctlName = tbl.getCtl();
        String dbName = tbl.getDb();
        String tableName = tbl.getTbl();
        boolean replaceTable = InternalCatalog.INTERNAL_CATALOG_NAME.equals(ctlName)
                && ops != null && ops.size() == 1 && ops.get(0) instanceof ReplaceTableOp;
        if (!replaceTable) {
            checkAlterPrivilege(ConnectContext.get(), ctlName, dbName, tableName);
        }
        if (ops == null || ops.isEmpty()) {
            ErrorReport.reportAnalysisException(ErrorCode.ERR_NO_ALTER_OPERATION);
        }
        CatalogIf<?> catalog = Env.getCurrentEnv().getCatalogMgr()
                .getCatalogOrException(ctlName, name -> new DdlException("Unknown catalog " + name));
        DatabaseIf<?> dbIf = replaceTable ? catalog.getDbNullable(dbName) : catalog.getDbOrDdlException(dbName);
        String resolvedDbName = replaceTable && dbIf != null ? dbIf.getFullName() : dbName;
        ReplaceTableBinding original = replaceTable
                ? resolveReplaceTableOperand(ctx, dbIf, dbName, resolvedDbName, tableName) : null;
        TableIf tableIf = replaceTable ? original.table() : dbIf.getTableOrDdlException(tableName);
        if (tableIf.isTemporary()) {
            throw new AnalysisException("Do not support alter temporary table[" + tableName + "]");
        }
        checkColumnOperationsSupported(tableIf, ops);
        for (AlterTableOp op : ops) {
            op.setTableName(tbl);
            op.validate(ctx);
        }
        if (tableIf instanceof OlapTable) {
            rewriteAlterOpForOlapTable(ctx, (OlapTable) tableIf);
            if (replaceTable) {
                ReplaceTableOp op = (ReplaceTableOp) ops.get(0);
                ReplaceTableBinding replacement = resolveReplaceTableOperand(ctx, dbIf, dbName, resolvedDbName,
                        op.getTblName());
                return new ReplaceTableBindings(dbIf, dbName, resolvedDbName, original, replacement);
            }
        } else {
            checkExternalTableOperations(tableIf, ops);
        }
        return null;
    }

    private static ReplaceTableBinding resolveReplaceTableOperand(ConnectContext ctx, DatabaseIf<?> db,
            String requestedDatabase, String resolvedDatabase, String requestedName) throws UserException {
        AccessControllerManager accessManager = Env.getCurrentEnv().getAccessManager();
        TableIf table = db == null ? null : db.getTableNullable(requestedName);
        String resolvedName = table == null ? null : table.getName();
        if (table != null && accessManager.checkReplaceTableAlterPriv(ctx, resolvedDatabase, resolvedName)) {
            return new ReplaceTableBinding(table, requestedName, resolvedName);
        }
        // Use the request's policy decision only to choose a diagnostic for an invisible operand.
        boolean requestAlreadyDenied = requestedDatabase.equals(resolvedDatabase) && requestedName.equals(resolvedName);
        if (requestAlreadyDenied || !accessManager.checkReplaceTableAlterPriv(ctx, requestedDatabase, requestedName)) {
            reportAlterAccessDenied(ctx, requestedDatabase, requestedName);
        }
        if (db == null) {
            throw new DdlException(ErrorCode.ERR_BAD_DB_ERROR.formatErrorMsg(requestedDatabase),
                    ErrorCode.ERR_BAD_DB_ERROR);
        }
        throw new DdlException(ErrorCode.ERR_BAD_TABLE_ERROR.formatErrorMsg(requestedName),
                ErrorCode.ERR_BAD_TABLE_ERROR);
    }

    private static void checkAlterPrivilege(ConnectContext ctx, String catalog, String database, String name)
            throws AnalysisException {
        if (!Env.getCurrentEnv().getAccessManager().checkTblPriv(ctx, catalog, database, name, PrivPredicate.ALTER)) {
            reportAlterAccessDenied(ctx, database, name);
        }
    }

    private static void reportAlterAccessDenied(ConnectContext ctx, String database, String name)
            throws AnalysisException {
        ErrorReport.reportAnalysisException(ErrorCode.ERR_TABLEACCESS_DENIED_ERROR, "ALTER TABLE",
                ctx.getQualifiedUser(), ctx.getRemoteIP(), database + ": " + name);
    }

    static void checkColumnOperationsSupported(TableIf table, List<AlterTableOp> ops) throws AnalysisException {
        if (table instanceof PluginDrivenExternalTable plugin && plugin.supportsNestedColumnSchemaChange()) {
            for (AlterTableOp op : ops) {
                if (!(op instanceof ColumnAlterOp columnOp)) {
                    continue;
                }
                if (ops.size() > 1) {
                    throw new AnalysisException("Multiple Iceberg ALTER clauses are not supported when a statement "
                            + "contains a column operation");
                }
                checkIcebergColumnOperation(columnOp);
            }
            return;
        }
        // Check all generated columns before reporting a nested path, even in an earlier clause.
        if (table instanceof PluginDrivenExternalTable) {
            for (AlterTableOp op : ops) {
                if (!(op instanceof ColumnAlterOp columnOp)) {
                    continue;
                }
                for (ColumnDefinition definition : columnOp.getColumnDefinitions()) {
                    if (definition != null && definition.getGeneratedColumnDesc().isPresent()) {
                        throw new AnalysisException(
                                "Generated columns are not supported for external ADD/MODIFY COLUMN");
                    }
                }
            }
        }
        for (AlterTableOp op : ops) {
            if (op instanceof ColumnAlterOp columnOp) {
                ColumnPath path = columnOp.getColumnPath();
                if (path != null && path.isNested()) {
                    throw new AnalysisException("Nested column path is only supported for Iceberg tables: "
                            + path.getFullPath());
                }
            }
        }
    }

    private static void checkIcebergColumnOperation(ColumnAlterOp op) throws AnalysisException {
        // Report the nested-field error before AddColumnOp.validate() checks NOT NULL.
        if (op instanceof AddColumnOp add && add.getColumnDef() != null && add.getColumnPath() != null
                && add.getColumnPath().isNested() && !add.getColumnDef().isNullable()) {
            throw new AnalysisException("New nested field '" + add.getColumnPath().getFullPath()
                    + "' must be nullable");
        }
        if (op.getRollupName() != null) {
            throw new AnalysisException("Rollup is not supported for Iceberg column operations");
        }
        Map<String, String> properties = op.getProperties();
        if (properties != null && !properties.isEmpty()) {
            throw new AnalysisException("PROPERTIES are not supported for Iceberg column operations");
        }
        for (ColumnDefinition definition : op.getColumnDefinitions()) {
            checkIcebergColumnDefinition(op, definition);
        }
    }

    private static void checkIcebergColumnDefinition(ColumnAlterOp alterTableOp, ColumnDefinition columnDefinition)
            throws AnalysisException {
        if (columnDefinition == null) {
            return;
        }
        if (columnDefinition.isKey()) {
            throw new AnalysisException("KEY is not supported for Iceberg ADD/MODIFY COLUMN");
        }
        if (columnDefinition.getGeneratedColumnDesc().isPresent()) {
            throw new AnalysisException("Generated columns are not supported for Iceberg ADD/MODIFY COLUMN");
        }
        if (alterTableOp instanceof ModifyColumnOp) {
            if (columnDefinition.hasDefaultValue() || columnDefinition.hasOnUpdateDefaultValue()) {
                columnDefinition.validateComplexTypeDefaultValue();
                throw new AnalysisException("Modifying default values is not supported for Iceberg columns: "
                        + alterTableOp.getColumnPath().getFullPath());
            }
        } else if (columnDefinition.hasOnUpdateDefaultValue()) {
            throw new AnalysisException("ON UPDATE is not supported for Iceberg ADD COLUMN: "
                    + columnDefinition.getName());
        }
    }

    private void rewriteAlterOpForOlapTable(ConnectContext ctx, OlapTable table) throws UserException {
        List<AlterTableOp> alterTableOps = new ArrayList<>();
        for (AlterTableOp alterClause : ops) {
            if (alterClause instanceof EnableFeatureOp) {
                EnableFeatureOp.Features alterFeature = ((EnableFeatureOp) alterClause).getFeature();
                if (alterFeature == null || alterFeature == EnableFeatureOp.Features.UNKNOWN) {
                    throw new AnalysisException("unknown feature for alter clause");
                }
                if (alterFeature == EnableFeatureOp.Features.SEQUENCE_LOAD && table.hasRowTtl()) {
                    throw new AnalysisException(PropertyAnalyzer.ROW_TTL_SEQUENCE_COLUMN_CONFLICT);
                }
                if (table.getKeysType() != KeysType.UNIQUE_KEYS
                        && alterFeature == EnableFeatureOp.Features.BATCH_DELETE) {
                    throw new AnalysisException("Batch delete only supported in unique tables.");
                }
                if (table.getKeysType() != KeysType.UNIQUE_KEYS
                        && alterFeature == EnableFeatureOp.Features.SEQUENCE_LOAD) {
                    throw new AnalysisException("Sequence load only supported in unique tables.");
                }
                if (alterFeature == EnableFeatureOp.Features.UPDATE_FLEXIBLE_COLUMNS) {
                    if (!(table.getKeysType() == KeysType.UNIQUE_KEYS && table.getEnableUniqueKeyMergeOnWrite())) {
                        throw new AnalysisException("Update flexible columns feature is only supported"
                                + " on merge-on-write unique tables.");
                    }
                    if (table.hasSkipBitmapColumn()) {
                        throw new AnalysisException("table " + table.getName()
                                + " has enabled update flexible columns feature already.");
                    }
                }
                // analyse sequence column
                Type sequenceColType = null;
                if (alterFeature == EnableFeatureOp.Features.SEQUENCE_LOAD) {
                    Map<String, String> propertyMap = new HashMap<>(alterClause.getProperties());
                    try {
                        sequenceColType = PropertyAnalyzer.analyzeSequenceType(propertyMap, table.getKeysType());
                        if (sequenceColType == null) {
                            throw new AnalysisException("unknown sequence column type");
                        }
                    } catch (Exception e) {
                        throw new AnalysisException(e.getMessage());
                    }
                }

                // has rollup table
                if (table.getVisibleIndex().size() > 1) {
                    for (MaterializedIndex idx : table.getVisibleIndex()) {
                        // add a column to rollup index it will add to base table automatically,
                        // if add a column here it will duplicated
                        if (idx.getId() == table.getBaseIndexId()) {
                            continue;
                        }
                        AddColumnOp addColumnOp = null;
                        if (alterFeature == EnableFeatureOp.Features.BATCH_DELETE) {
                            addColumnOp = new AddColumnOp(ColumnDefinition.newDeleteSignColumnDefinition(), null,
                                    table.getIndexNameById(idx.getId()), null);
                        } else if (alterFeature == EnableFeatureOp.Features.SEQUENCE_LOAD) {
                            addColumnOp = new AddColumnOp(
                                    ColumnDefinition.newSequenceColumnDefinition(
                                            DataType.fromCatalogType(sequenceColType)),
                                    null,
                                    table.getIndexNameById(idx.getId()), null);
                        } else {
                            throw new AnalysisException("unknown feature : " + alterFeature);
                        }
                        addColumnOp.setTableName(tbl);
                        addColumnOp.validate(ctx);
                        alterTableOps.add(addColumnOp);
                    }
                } else {
                    // no rollup tables
                    AddColumnOp addColumnOp = null;
                    if (alterFeature == EnableFeatureOp.Features.BATCH_DELETE) {
                        addColumnOp = new AddColumnOp(ColumnDefinition.newDeleteSignColumnDefinition(), null,
                                null, null);
                    } else if (alterFeature == EnableFeatureOp.Features.SEQUENCE_LOAD) {
                        addColumnOp = new AddColumnOp(
                                ColumnDefinition.newSequenceColumnDefinition(DataType.fromCatalogType(sequenceColType)),
                                null,
                                null, null);
                    } else if (alterFeature == EnableFeatureOp.Features.UPDATE_FLEXIBLE_COLUMNS) {
                        ColumnDefinition skipBItmapCol = ColumnDefinition.newSkipBitmapColumnDef(AggregateType.NONE);
                        List<Column> fullSchema = table.getBaseSchema(true);
                        String lastCol = fullSchema.get(fullSchema.size() - 1).getName();
                        addColumnOp = new AddColumnOp(skipBItmapCol, new ColumnPosition(lastCol), null, null);
                    }
                    addColumnOp.setTableName(tbl);
                    addColumnOp.validate(ctx);
                    alterTableOps.add(addColumnOp);
                }
                // add hidden column to rollup table
            } else {
                alterTableOps.add(alterClause);
            }
        }
        ops = alterTableOps;
    }

    static void checkExternalTableOperations(TableIf table, List<AlterTableOp> ops) throws AnalysisException {
        for (AlterTableOp op : ops) {
            if (op instanceof ModifyColumnCommentOp) {
                if (table instanceof PluginDrivenExternalTable plugin && plugin.supportsNestedColumnSchemaChange()) {
                    continue;
                }
            } else if (op instanceof ColumnAlterOp
                    || op instanceof RenameTableOp
                    || op instanceof ModifyTablePropertiesOp
                    || op instanceof CreateOrReplaceBranchOp
                    || op instanceof CreateOrReplaceTagOp
                    || op instanceof DropBranchOp
                    || op instanceof DropTagOp
                    || op instanceof AddPartitionFieldOp
                    || op instanceof DropPartitionFieldOp
                    || op instanceof ReplacePartitionFieldOp) {
                continue;
            }
            throw new AnalysisException(table.getType().toString() + " [" + table.getName() + "] "
                    + "do not support " + op.getOpType().toString() + " clause now");
        }
    }

    /**
     * toSql
     */
    public String toSql() {
        StringBuilder sb = new StringBuilder();
        sb.append("ALTER TABLE ").append(tbl.toSql()).append(" ");
        int idx = 0;
        for (AlterTableOp op : originOps) {
            if (idx != 0) {
                sb.append(", \n");
            }
            if (op instanceof AddRollupOp) {
                if (idx == 0) {
                    sb.append("ADD ROLLUP");
                }
                sb.append(op.toSql().replace("ADD ROLLUP", ""));
            } else if (op instanceof DropRollupOp) {
                if (idx == 0) {
                    sb.append("DROP ROLLUP ");
                }
                sb.append(((DropRollupOp) op).getRollupName());
            } else {
                sb.append(op.toSql());
            }
            idx++;
        }
        return sb.toString();
    }

    @Override
    public String toString() {
        return toSql();
    }

    @Override
    public StmtType stmtType() {
        return StmtType.ALTER;
    }

    @Override
    public <R, C> R accept(PlanVisitor<R, C> visitor, C context) {
        return visitor.visitAlterTableCommand(this, context);
    }

    @Override
    public void run(ConnectContext ctx, StmtExecutor executor) throws Exception {
        ReplaceTableBindings bindings = validate(ctx);
        if (bindings == null) {
            ctx.getEnv().alterTable(this);
        } else {
            ctx.getEnv().alterTable(this, bindings);
        }
    }
}
