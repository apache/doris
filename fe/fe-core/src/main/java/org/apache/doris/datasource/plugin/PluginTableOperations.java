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
import org.apache.doris.catalog.info.CreateOrReplaceBranchInfo;
import org.apache.doris.catalog.info.CreateOrReplaceTagInfo;
import org.apache.doris.catalog.info.DropBranchInfo;
import org.apache.doris.catalog.info.DropTagInfo;
import org.apache.doris.common.DdlException;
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
import org.apache.doris.nereids.trees.plans.commands.info.AddPartitionFieldOp;
import org.apache.doris.nereids.trees.plans.commands.info.DropPartitionFieldOp;
import org.apache.doris.nereids.trees.plans.commands.info.ReplacePartitionFieldOp;
import org.apache.doris.persist.TruncateTableInfo;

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

    static void addColumn(PluginDrivenExternalTable table, ColumnPath path, Column column, ColumnPosition position)
            throws DdlException {
        executeAlter(table, (session, metadata, handle) -> {
            ConnectorColumn field = ConnectorColumnConverter.toConnectorColumn(column);
            ConnectorColumnPosition pos = toConnectorPosition(position);
            if (path.isNested()) {
                metadata.addNestedColumn(session, handle, toConnectorPath(path), field, pos);
            } else {
                metadata.addColumn(session, handle, field, pos);
            }
        });
    }

    static void addColumns(PluginDrivenExternalTable table, List<Column> columns) throws DdlException {
        executeAlter(table, (session, metadata, handle) ->
                metadata.addColumns(session, handle, ConnectorColumnConverter.toConnectorColumns(columns)));
    }

    static void dropColumn(PluginDrivenExternalTable table, ColumnPath path) throws DdlException {
        executeAlter(table, (session, metadata, handle) -> {
            if (path.isNested()) {
                metadata.dropNestedColumn(session, handle, toConnectorPath(path));
            } else {
                metadata.dropColumn(session, handle, path.getTopLevelName());
            }
        });
    }

    static void renameColumn(PluginDrivenExternalTable table, ColumnPath path, String newName) throws DdlException {
        executeAlter(table, (session, metadata, handle) -> {
            if (path.isNested()) {
                metadata.renameNestedColumn(session, handle, toConnectorPath(path), newName);
            } else {
                metadata.renameColumn(session, handle, path.getTopLevelName(), newName);
            }
        });
    }

    static void modifyColumn(PluginDrivenExternalTable table, ColumnPath path, Column column, ColumnPosition position)
            throws DdlException {
        executeAlter(table, (session, metadata, handle) -> {
            ConnectorColumn field = ConnectorColumnConverter.toConnectorColumn(column);
            ConnectorColumnPosition pos = toConnectorPosition(position);
            if (path.isNested()) {
                metadata.modifyNestedColumn(session, handle, toConnectorPath(path), field, pos);
            } else {
                metadata.modifyColumn(session, handle, field, pos);
            }
        });
    }

    static void modifyColumnComment(PluginDrivenExternalTable table, ColumnPath path, String comment)
            throws DdlException {
        executeAlter(table, (session, metadata, handle) ->
                metadata.modifyColumnComment(session, handle, toConnectorPath(path), comment));
    }

    static void reorderColumns(PluginDrivenExternalTable table, List<String> newOrder) throws DdlException {
        executeAlter(table, (session, metadata, handle) -> metadata.reorderColumns(session, handle, newOrder));
    }

    static void createOrReplaceBranch(PluginDrivenExternalTable table, CreateOrReplaceBranchInfo branchInfo)
            throws DdlException {
        executeAlter(table, (session, metadata, handle) ->
                metadata.createOrReplaceBranch(session, handle,
                        ConnectorBranchTagConverter.toBranchChange(branchInfo)));
    }

    static void createOrReplaceTag(PluginDrivenExternalTable table, CreateOrReplaceTagInfo tagInfo)
            throws DdlException {
        executeAlter(table, (session, metadata, handle) ->
                metadata.createOrReplaceTag(session, handle, ConnectorBranchTagConverter.toTagChange(tagInfo)));
    }

    static void dropBranch(PluginDrivenExternalTable table, DropBranchInfo branchInfo) throws DdlException {
        executeAlter(table, (session, metadata, handle) ->
                metadata.dropBranch(session, handle, ConnectorBranchTagConverter.toDropRefChange(branchInfo)));
    }

    static void dropTag(PluginDrivenExternalTable table, DropTagInfo tagInfo) throws DdlException {
        executeAlter(table, (session, metadata, handle) ->
                metadata.dropTag(session, handle, ConnectorBranchTagConverter.toDropRefChange(tagInfo)));
    }

    static void addPartitionField(PluginDrivenExternalTable table, AddPartitionFieldOp op) throws DdlException {
        executeAlter(table, (session, metadata, handle) ->
                metadata.addPartitionField(session, handle, ConnectorPartitionFieldConverter.toAddChange(op)));
    }

    static void dropPartitionField(PluginDrivenExternalTable table, DropPartitionFieldOp op) throws DdlException {
        executeAlter(table, (session, metadata, handle) ->
                metadata.dropPartitionField(session, handle, ConnectorPartitionFieldConverter.toDropChange(op)));
    }

    static void replacePartitionField(PluginDrivenExternalTable table, ReplacePartitionFieldOp op)
            throws DdlException {
        executeAlter(table, (session, metadata, handle) ->
                metadata.replacePartitionField(session, handle, ConnectorPartitionFieldConverter.toReplaceChange(op)));
    }

    static void updateTableProperties(PluginDrivenExternalTable table, Map<String, String> properties)
            throws DdlException {
        executeAlter(table, (session, metadata, handle) ->
                metadata.setTableProperties(session, handle, properties));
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
