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

package org.apache.doris.datasource.plugin;

import org.apache.doris.analysis.ColumnPath;
import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.info.ColumnPosition;
import org.apache.doris.common.DdlException;
import org.apache.doris.common.UserException;
import org.apache.doris.common.util.PropertyAnalyzer;
import org.apache.doris.connector.spi.Connector;
import org.apache.doris.connector.spi.ConnectorColumn;
import org.apache.doris.connector.spi.ConnectorMetadata;
import org.apache.doris.connector.spi.ConnectorSession;
import org.apache.doris.connector.spi.ConnectorViewDialectChange;
import org.apache.doris.connector.spi.DorisConnectorException;
import org.apache.doris.connector.spi.ddl.ConnectorColumnPath;
import org.apache.doris.connector.spi.ddl.ConnectorColumnPosition;
import org.apache.doris.connector.spi.handle.ConnectorTableHandle;
import org.apache.doris.datasource.ExternalDatabase;
import org.apache.doris.datasource.ExternalTable;
import org.apache.doris.datasource.connector.converter.ConnectorBranchTagConverter;
import org.apache.doris.datasource.connector.converter.ConnectorColumnConverter;
import org.apache.doris.datasource.connector.converter.ConnectorPartitionFieldConverter;
import org.apache.doris.datasource.log.ExternalObjectLog;
import org.apache.doris.nereids.trees.plans.commands.info.AddColumnOp;
import org.apache.doris.nereids.trees.plans.commands.info.AddColumnsOp;
import org.apache.doris.nereids.trees.plans.commands.info.AddPartitionFieldOp;
import org.apache.doris.nereids.trees.plans.commands.info.AlterTableOp;
import org.apache.doris.nereids.trees.plans.commands.info.CreateOrReplaceBranchOp;
import org.apache.doris.nereids.trees.plans.commands.info.CreateOrReplaceTagOp;
import org.apache.doris.nereids.trees.plans.commands.info.DropBranchOp;
import org.apache.doris.nereids.trees.plans.commands.info.DropColumnOp;
import org.apache.doris.nereids.trees.plans.commands.info.DropPartitionFieldOp;
import org.apache.doris.nereids.trees.plans.commands.info.DropTagOp;
import org.apache.doris.nereids.trees.plans.commands.info.ModifyColumnCommentOp;
import org.apache.doris.nereids.trees.plans.commands.info.ModifyColumnOp;
import org.apache.doris.nereids.trees.plans.commands.info.ModifyTablePropertiesOp;
import org.apache.doris.nereids.trees.plans.commands.info.RenameColumnOp;
import org.apache.doris.nereids.trees.plans.commands.info.RenameTableOp;
import org.apache.doris.nereids.trees.plans.commands.info.ReorderColumnsOp;
import org.apache.doris.nereids.trees.plans.commands.info.ReplacePartitionFieldOp;
import org.apache.doris.persist.ModifyTablePropertyOperationLog;
import org.apache.doris.persist.TruncateTableInfo;

import com.google.common.base.Preconditions;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.List;
import java.util.Map;

/** Routes table and view changes through the connector for the current statement. */
final class PluginTableOperations {
    private static final Logger LOG = LogManager.getLogger(PluginTableOperations.class);

    private PluginTableOperations() {
    }

    @FunctionalInterface
    private interface AlterAction {
        void apply(ConnectorSession session, ConnectorMetadata metadata, ConnectorTableHandle handle);
    }

    static void alterTable(PluginDrivenExternalTable table, List<AlterTableOp> ops) throws UserException {
        for (AlterTableOp op : ops) {
            AlterAction change;
            if (op instanceof RenameTableOp rename) {
                table.getCatalog().getDbForDdl(table.getDbName())
                        .renameTable(table.getName(), rename.getNewTableName());
                continue;
            } else if (op instanceof ModifyTablePropertiesOp propertiesOp) {
                Map<String, String> properties = propertiesOp.getProperties();
                if (properties.containsKey(PropertyAnalyzer.PROPERTIES_AUTO_ANALYZE_POLICY)) {
                    Preconditions.checkState(ops.size() == 1);
                    setAutoAnalyzePolicy(table, properties);
                    continue;
                }
                change = (session, metadata, handle) -> metadata.setTableProperties(session, handle, properties);
            } else if (op instanceof AddColumnOp add) {
                change = addColumn(add.getColumnPath(), add.getColumn(), add.getColPos());
            } else if (op instanceof AddColumnsOp add) {
                change = (session, metadata, handle) -> metadata.addColumns(session, handle,
                        ConnectorColumnConverter.toConnectorColumns(add.getColumns()));
            } else if (op instanceof DropColumnOp drop) {
                change = dropColumn(drop.getColumnPath());
            } else if (op instanceof RenameColumnOp rename) {
                change = renameColumn(rename.getColumnPath(), rename.getNewColName());
            } else if (op instanceof ModifyColumnOp modify) {
                change = modifyColumn(modify.getColumnPath(), modify.getColumn(), modify.getColPos());
            } else if (op instanceof ModifyColumnCommentOp comment) {
                change = (session, metadata, handle) -> metadata.modifyColumnComment(session, handle,
                        toConnectorPath(comment.getColumnPath()), comment.getComment());
            } else if (op instanceof ReorderColumnsOp reorder) {
                change = (session, metadata, handle) ->
                        metadata.reorderColumns(session, handle, reorder.getColumnsByPos());
            } else if (op instanceof CreateOrReplaceBranchOp branch) {
                change = (session, metadata, handle) -> metadata.createOrReplaceBranch(session, handle,
                        ConnectorBranchTagConverter.toBranchChange(branch.getBranchInfo()));
            } else if (op instanceof CreateOrReplaceTagOp tag) {
                change = (session, metadata, handle) -> metadata.createOrReplaceTag(session, handle,
                        ConnectorBranchTagConverter.toTagChange(tag.getTagInfo()));
            } else if (op instanceof DropBranchOp drop) {
                change = (session, metadata, handle) -> metadata.dropBranch(session, handle,
                        ConnectorBranchTagConverter.toDropRefChange(drop.getDropBranchInfo()));
            } else if (op instanceof DropTagOp drop) {
                change = (session, metadata, handle) -> metadata.dropTag(session, handle,
                        ConnectorBranchTagConverter.toDropRefChange(drop.getDropTagInfo()));
            } else if (op instanceof AddPartitionFieldOp add) {
                change = (session, metadata, handle) -> metadata.addPartitionField(session, handle,
                        ConnectorPartitionFieldConverter.toAddChange(add));
            } else if (op instanceof DropPartitionFieldOp drop) {
                change = (session, metadata, handle) -> metadata.dropPartitionField(session, handle,
                        ConnectorPartitionFieldConverter.toDropChange(drop));
            } else if (op instanceof ReplacePartitionFieldOp replace) {
                change = (session, metadata, handle) -> metadata.replacePartitionField(session, handle,
                        ConnectorPartitionFieldConverter.toReplaceChange(replace));
            } else {
                throw new UserException("Invalid alter operations for external table: " + ops);
            }
            executeAlter(table, change);
        }
    }

    /** The auto-analyze policy is local to Doris and has its own journal record. */
    private static void setAutoAnalyzePolicy(PluginDrivenExternalTable table, Map<String, String> properties) {
        Preconditions.checkState(properties.size() == 1);
        String value = properties.get(PropertyAnalyzer.PROPERTIES_AUTO_ANALYZE_POLICY);
        Preconditions.checkState(PropertyAnalyzer.ENABLE_AUTO_ANALYZE_POLICY.equalsIgnoreCase(value)
                || PropertyAnalyzer.DISABLE_AUTO_ANALYZE_POLICY.equalsIgnoreCase(value)
                || PropertyAnalyzer.USE_CATALOG_AUTO_ANALYZE_POLICY.equalsIgnoreCase(value));
        String dbName = table.getDb().getFullName();
        table.getCatalog().setAutoAnalyzePolicy(dbName, table.getName(),
                PropertyAnalyzer.USE_CATALOG_AUTO_ANALYZE_POLICY.equalsIgnoreCase(value) ? null : value);
        Env.getCurrentEnv().getEditLog().logModifyTableProperties(new ModifyTablePropertyOperationLog(
                table.getCatalog().getName(), dbName, table.getName(), properties));
    }

    private static void executeAlter(PluginDrivenExternalTable table, AlterAction change) throws DdlException {
        PluginDrivenExternalCatalog catalog = (PluginDrivenExternalCatalog) table.getCatalog();
        Connector connector = catalog.getConnector();
        ConnectorSession session = catalog.buildConnectorSession();
        ConnectorMetadata metadata = PluginDrivenMetadata.get(session, connector);
        ConnectorTableHandle handle = catalog.resolveAlterHandle(table, session, metadata);
        long updateTime = System.currentTimeMillis();
        try {
            change.apply(session, metadata, handle);
        } catch (DorisConnectorException e) {
            throw new DdlException(e.getMessage(), e);
        }
        afterExternalDdl(catalog, table, updateTime);
    }

    /** A view is addressed by remote names and a validated version, without a table handle. */
    static void alterViewDialect(PluginDrivenExternalTable view, ConnectorViewDialectChange change)
            throws DdlException {
        PluginDrivenExternalCatalog catalog = (PluginDrivenExternalCatalog) view.getCatalog();
        Connector connector = catalog.getConnector();
        ConnectorSession session = catalog.buildConnectorSession();
        ConnectorMetadata metadata = PluginDrivenMetadata.get(session, connector);
        long updateTime = System.currentTimeMillis();
        try {
            metadata.alterViewDialect(session, view.getRemoteDbName(), view.getRemoteName(), change);
        } catch (DorisConnectorException e) {
            throw new DdlException(e.getMessage(), e);
        }
        afterExternalDdl(catalog, view, updateTime);
        LOG.info("finished to {} dialect {} of view {}.{}.{} on version {}", change.operation(), change.dialect(),
                catalog.getName(), view.getDbName(), view.getName(), change.base().versionId());
    }

    /** TRUNCATE has its own journal record and timestamps the completed mutation. */
    static void truncateTable(PluginDrivenExternalTable table, List<String> partitions) throws DdlException {
        ExternalDatabase db = table.getDb();
        PluginDrivenExternalCatalog catalog = (PluginDrivenExternalCatalog) table.getCatalog();
        Connector connector = catalog.getConnector();
        ConnectorSession session = catalog.buildConnectorSession();
        ConnectorMetadata metadata = PluginDrivenMetadata.get(session, connector);
        ConnectorTableHandle handle = catalog.resolveAlterHandle(table, session, metadata);
        try {
            metadata.truncateTable(session, handle, partitions);
        } catch (DorisConnectorException e) {
            throw new DdlException(e.getMessage(), e);
        }
        long updateTime = System.currentTimeMillis();
        Env.getCurrentEnv().getEditLog().logTruncateTable(
                new TruncateTableInfo(catalog.getName(), db.getFullName(), table.getName(), partitions, updateTime));
        Env.getCurrentEnv().getRefreshManager().refreshTableInternal(db, table, updateTime);
        LOG.info("finished to truncate table {}.{}.{}", catalog.getName(), db.getFullName(), table.getName());
    }

    /** Persist local identity before refreshing the cached table or the resolved transient table. */
    private static void afterExternalDdl(PluginDrivenExternalCatalog catalog, ExternalTable externalTable,
            long updateTime) {
        Env.getCurrentEnv().getEditLog().logRefreshExternalTable(
                ExternalObjectLog.createForRefreshTable(
                        catalog.getId(), externalTable.getDbName(), externalTable.getName(), updateTime));
        ExternalTable refreshTarget = catalog.getDbForReplay(externalTable.getDbName())
                .flatMap(db -> db.getTableForReplay(externalTable.getName()))
                .orElse(externalTable);
        Env.getCurrentEnv().getRefreshManager()
                .refreshTableInternal(refreshTarget.getDb(), refreshTarget, updateTime);
    }

    private static AlterAction addColumn(ColumnPath path, Column column, ColumnPosition position) {
        return (session, metadata, handle) -> {
            ConnectorColumn field = ConnectorColumnConverter.toConnectorColumn(column);
            ConnectorColumnPosition pos = toConnectorPosition(position);
            if (path.isNested()) {
                metadata.addNestedColumn(session, handle, toConnectorPath(path), field, pos);
            } else {
                metadata.addColumn(session, handle, field, pos);
            }
        };
    }

    private static AlterAction dropColumn(ColumnPath path) {
        return (session, metadata, handle) -> {
            if (path.isNested()) {
                metadata.dropNestedColumn(session, handle, toConnectorPath(path));
            } else {
                metadata.dropColumn(session, handle, path.getTopLevelName());
            }
        };
    }

    private static AlterAction renameColumn(ColumnPath path, String newName) {
        return (session, metadata, handle) -> {
            if (path.isNested()) {
                metadata.renameNestedColumn(session, handle, toConnectorPath(path), newName);
            } else {
                metadata.renameColumn(session, handle, path.getTopLevelName(), newName);
            }
        };
    }

    private static AlterAction modifyColumn(ColumnPath path, Column column, ColumnPosition position) {
        return (session, metadata, handle) -> {
            ConnectorColumn field = ConnectorColumnConverter.toConnectorColumn(column);
            ConnectorColumnPosition pos = toConnectorPosition(position);
            if (path.isNested()) {
                metadata.modifyNestedColumn(session, handle, toConnectorPath(path), field, pos);
            } else {
                metadata.modifyColumn(session, handle, field, pos);
            }
        };
    }

    private static ConnectorColumnPosition toConnectorPosition(ColumnPosition position) {
        if (position == null) {
            return null;
        }
        return position.isFirst()
                ? ConnectorColumnPosition.FIRST
                : ConnectorColumnPosition.after(position.getLastCol());
    }

    private static ConnectorColumnPath toConnectorPath(ColumnPath path) {
        return ConnectorColumnPath.of(path.getParts());
    }
}
