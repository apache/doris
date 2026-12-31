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
import org.apache.doris.catalog.info.ColumnPosition;
import org.apache.doris.common.DdlException;
import org.apache.doris.connector.spi.Connector;
import org.apache.doris.connector.spi.ConnectorColumn;
import org.apache.doris.connector.spi.ConnectorMetadata;
import org.apache.doris.connector.spi.ConnectorSession;
import org.apache.doris.connector.spi.DorisConnectorException;
import org.apache.doris.connector.spi.ddl.ConnectorColumnPath;
import org.apache.doris.connector.spi.ddl.ConnectorColumnPosition;
import org.apache.doris.connector.spi.handle.ConnectorTableHandle;
import org.apache.doris.datasource.connector.converter.ConnectorColumnConverter;

import java.util.List;

/** Routes ALTER TABLE column changes through the connector for the current statement. */
final class PluginTableOperations {
    private PluginTableOperations() {
    }

    @FunctionalInterface
    private interface ColumnChange {
        void apply(ConnectorSession session, ConnectorMetadata metadata, ConnectorTableHandle handle);
    }

    private static void executeAlter(PluginDrivenExternalTable table, ColumnChange change) throws DdlException {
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
        catalog.afterExternalDdl(table, updateTime);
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
