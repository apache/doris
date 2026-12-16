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

package org.apache.doris.connector.jdbc;

import org.apache.doris.connector.jdbc.client.JdbcConnectorClient;
import org.apache.doris.connector.jdbc.client.JdbcFieldInfo;
import org.apache.doris.connector.spi.ConnectorColumn;
import org.apache.doris.connector.spi.ConnectorMetadata;
import org.apache.doris.connector.spi.ConnectorPassthroughSqlOps;
import org.apache.doris.connector.spi.ConnectorSession;
import org.apache.doris.connector.spi.ConnectorStatementScopes;
import org.apache.doris.connector.spi.ConnectorTableSchema;
import org.apache.doris.connector.spi.ConnectorTableStatistics;
import org.apache.doris.connector.spi.ConnectorType;
import org.apache.doris.connector.spi.handle.ConnectorColumnHandle;
import org.apache.doris.connector.spi.handle.ConnectorTableHandle;
import org.apache.doris.connector.spi.handle.ConnectorTransaction;
import org.apache.doris.connector.spi.handle.NoOpConnectorTransaction;
import org.apache.doris.connector.spi.handle.PassthroughQueryTableHandle;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/**
 * {@link ConnectorMetadata} implementation for JDBC sources.
 * Delegates metadata discovery to {@link JdbcConnectorClient}.
 */
public class JdbcConnectorMetadata implements ConnectorMetadata, ConnectorPassthroughSqlOps {

    private static final Logger LOG = LogManager.getLogger(JdbcConnectorMetadata.class);

    /**
     * Namespace for jdbc's per-statement RAW remote-columns memo (a {@code RemoteColumns}), shared by the
     * schema path ({@link #getTableSchema}), the scan column-handle path ({@link #getColumnHandles}) and the write
     * INSERT-SQL shaping ({@code JdbcWritePlanProvider#buildInsertSql}). Source-prefixed with the connector type
     * ("jdbc") so it stays distinct across a heterogeneous gateway; see {@link ConnectorStatementScopes}.
     */
    static final String COLUMNS_NAMESPACE = "jdbc.columns";
    static final String QUERY_SCHEMA_NAMESPACE = "jdbc.query-schema";

    private final JdbcConnectorClient client;
    private final JdbcCatalogProperties props;

    public JdbcConnectorMetadata(JdbcConnectorClient client, JdbcCatalogProperties props) {
        this.client = client;
        this.props = props;
    }

    // A catalog refresh can replace the scan provider while the statement still owns the old columns.
    private record RemoteColumns(JdbcCatalogProperties source, List<JdbcFieldInfo> fields) {
    }

    private List<JdbcFieldInfo> remoteColumns(ConnectorSession session, String db, String table) {
        return ConnectorStatementScopes.resolveInStatement(session, COLUMNS_NAMESPACE, db, table,
                () -> new RemoteColumns(props, client.getJdbcColumnsInfo(db, table))).fields();
    }

    static boolean columnsBelongTo(ConnectorSession session, JdbcTableHandle table, JdbcCatalogProperties props) {
        RemoteColumns columns = ConnectorStatementScopes.getIfPresent(session, COLUMNS_NAMESPACE,
                table.getRemoteDbName(), table.getRemoteTableName());
        return columns != null && columns.source() == props;
    }

    private JdbcIdentifierMapper getIdentifierMapper(ConnectorSession session) {
        boolean isLowerCaseMetaNames = props.isLowerCaseMetaNames();
        String metaNamesMapping = props.getMetaNamesMapping();
        int lowerCaseTableNames = 0;
        if (session != null) {
            String val = session.getSessionProperties().get(
                    // The catalog property of this name is rejected; this is the session variable
                    // that happens to share it.
                    JdbcCatalogProperties.LOWER_CASE_TABLE_NAMES);
            if (val != null) {
                try {
                    lowerCaseTableNames = Integer.parseInt(val);
                } catch (NumberFormatException e) {
                    // ignore
                }
            }
        }
        return new JdbcIdentifierMapper(
                lowerCaseTableNames != 0,
                isLowerCaseMetaNames,
                metaNamesMapping);
    }

    @Override
    public List<String> listDatabaseNames(ConnectorSession session) {
        return client.getDatabaseNameList();
    }

    @Override
    public boolean databaseExists(ConnectorSession session, String dbName) {
        return client.getDatabaseNameList().contains(dbName);
    }

    @Override
    public List<String> listTableNames(ConnectorSession session, String dbName) {
        return client.getTablesNameList(dbName);
    }

    @Override
    public Optional<ConnectorTableHandle> getTableHandle(
            ConnectorSession session, String dbName, String tableName) {
        if (client.isTableExist(dbName, tableName)) {
            return Optional.of(new JdbcTableHandle(dbName, tableName));
        }
        return Optional.empty();
    }

    @Override
    public ConnectorTableSchema getTableSchema(
            ConnectorSession session, ConnectorTableHandle handle) {
        if (handle instanceof PassthroughQueryTableHandle) {
            return new ConnectorTableSchema("__passthrough_query__",
                    Collections.emptyList(), "JDBC", props.getRaw());
        }
        JdbcTableHandle jdbcHandle = (JdbcTableHandle) handle;
        String dbName = jdbcHandle.getRemoteDbName();
        String tableName = jdbcHandle.getRemoteTableName();

        List<JdbcFieldInfo> fields = remoteColumns(session, dbName, tableName);

        List<ConnectorColumn> columns = new ArrayList<>(fields.size());
        for (JdbcFieldInfo field : fields) {
            ConnectorType connectorType = client.jdbcTypeToConnectorType(field);
            // isKey defaults to true for all columns, matching legacy behavior.
            // The old JdbcClient.getJdbcColumnsInfo() hardcoded setKey(true) for all columns.
            columns.add(new ConnectorColumn(
                    field.getColumnName(),
                    connectorType,
                    field.getRemarks(),
                    field.isAllowNull(),
                    null,
                    true));
        }
        return new ConnectorTableSchema(tableName, columns, "JDBC", props.getRaw());
    }

    @Override
    public Optional<ConnectorTableStatistics> getTableStatistics(
            ConnectorSession session, ConnectorTableHandle handle) {
        if (handle instanceof PassthroughQueryTableHandle) {
            return Optional.empty();
        }
        JdbcTableHandle jdbcHandle = (JdbcTableHandle) handle;
        long rowCount = client.getRowCount(jdbcHandle.getRemoteDbName(), jdbcHandle.getRemoteTableName());
        if (rowCount >= 0) {
            return Optional.of(new ConnectorTableStatistics(rowCount, -1));
        }
        return Optional.empty();
    }

    @Override
    public Map<String, ConnectorColumnHandle> getColumnHandles(
            ConnectorSession session, ConnectorTableHandle handle) {
        if (handle instanceof PassthroughQueryTableHandle) {
            Map<String, ConnectorColumnHandle> handles = new LinkedHashMap<>();
            ConnectorTableSchema schema = getColumnsFromQuery(
                    session, ((PassthroughQueryTableHandle) handle).getQuery());
            for (ConnectorColumn column : schema.getColumns()) {
                handles.put(column.getName(), new JdbcColumnHandle(
                        column.getName(), column.getName(), column.getType()));
            }
            return handles;
        }
        JdbcTableHandle jdbcHandle = (JdbcTableHandle) handle;
        String dbName = jdbcHandle.getRemoteDbName();
        String tableName = jdbcHandle.getRemoteTableName();

        JdbcIdentifierMapper mapper = getIdentifierMapper(session);
        List<JdbcFieldInfo> fields = remoteColumns(session, dbName, tableName);
        Map<String, ConnectorColumnHandle> handles = new LinkedHashMap<>(fields.size());
        for (JdbcFieldInfo field : fields) {
            String remoteName = field.getColumnName();
            String localName = mapper.fromRemoteColumnName(dbName, tableName, remoteName);
            handles.put(localName, new JdbcColumnHandle(localName, remoteName, client.jdbcTypeToConnectorType(field)));
        }
        return handles;
    }

    @Override
    public org.apache.doris.thrift.TTableDescriptor buildTableDescriptor(
            ConnectorSession session,
            long tableId, String tableName, String dbName,
            String remoteName, int numCols, long catalogId) {
        org.apache.doris.thrift.TJdbcTable tJdbcTable = new org.apache.doris.thrift.TJdbcTable();
        tJdbcTable.setCatalogId(catalogId);
        tJdbcTable.setJdbcUrl(props.getJdbcUrl());
        tJdbcTable.setJdbcUser(props.getUser());
        tJdbcTable.setJdbcPassword(props.getPassword());
        tJdbcTable.setJdbcTableName(remoteName);
        tJdbcTable.setJdbcDriverClass(props.getDriverClass());
        tJdbcTable.setJdbcDriverUrl(props.getDriverUrl());
        tJdbcTable.setJdbcResourceName("");
        tJdbcTable.setJdbcDriverChecksum(props.getDriverChecksum());
        tJdbcTable.setConnectionPoolMinSize(props.getConnectionPoolMinSize());
        tJdbcTable.setConnectionPoolMaxSize(props.getConnectionPoolMaxSize());
        tJdbcTable.setConnectionPoolMaxWaitTime(props.getConnectionPoolMaxWaitTime());
        tJdbcTable.setConnectionPoolMaxLifeTime(props.getConnectionPoolMaxLifeTime());
        tJdbcTable.setConnectionPoolKeepAlive(props.isConnectionPoolKeepAlive());

        org.apache.doris.thrift.TTableDescriptor desc = new org.apache.doris.thrift.TTableDescriptor(
                tableId, org.apache.doris.thrift.TTableType.JDBC_TABLE,
                numCols, 0, tableName, "");
        desc.setJdbcTable(tJdbcTable);
        return desc;
    }

    // ========= ConnectorPushdownOps =========

    @Override
    public boolean supportsCastPredicatePushdown(ConnectorSession session) {
        return Boolean.parseBoolean(
                session.getSessionProperties()
                        .getOrDefault("enable_jdbc_cast_predicate_push_down", "true"));
    }

    // ========= ConnectorIdentifierOps =========

    @Override
    public String fromRemoteDatabaseName(ConnectorSession session, String remoteDatabaseName) {
        return getIdentifierMapper(session).fromRemoteDatabaseName(remoteDatabaseName);
    }

    @Override
    public String fromRemoteTableName(ConnectorSession session,
            String remoteDatabaseName, String remoteTableName) {
        return getIdentifierMapper(session).fromRemoteTableName(remoteDatabaseName, remoteTableName);
    }

    @Override
    public String fromRemoteColumnName(ConnectorSession session,
            String remoteDatabaseName, String remoteTableName,
            String remoteColumnName) {
        return getIdentifierMapper(session).fromRemoteColumnName(
                remoteDatabaseName, remoteTableName, remoteColumnName);
    }

    @Override
    public String getTableComment(ConnectorSession session, String dbName, String tableName) {
        return client.getTableComment(dbName, tableName);
    }

    @Override
    public void executeStmt(ConnectorSession session, String stmt) {
        client.executeStmt(stmt);
    }

    @Override
    public ConnectorTableSchema getColumnsFromQuery(ConnectorSession session, String query) {
        // Binding and scan-handle construction must reuse the same metadata prepare within a statement.
        return ConnectorStatementScopes.resolveInStatement(session, QUERY_SCHEMA_NAMESPACE,
                "", query, () -> loadQuerySchema(query));
    }

    private ConnectorTableSchema loadQuerySchema(String query) {
        List<JdbcFieldInfo> fields = client.getColumnsFromQuery(query);
        List<ConnectorColumn> columns = new ArrayList<>(fields.size());
        for (JdbcFieldInfo field : fields) {
            ConnectorType connectorType = client.jdbcTypeToConnectorType(field);
            columns.add(new ConnectorColumn(
                    field.getColumnName(),
                    connectorType,
                    null,
                    true,
                    null,
                    true));
        }
        return new ConnectorTableSchema("query_result", columns, "JDBC", props.getRaw());
    }

    // ========= ConnectorWriteOps =========

    @Override
    public ConnectorTransaction beginTransaction(ConnectorSession session) {
        // JDBC writes are auto-committed by BE per row via PreparedStatement; there is no
        // FE-side transaction to coordinate. Return a degenerate no-op transaction so the
        // engine's write lifecycle is uniform (single ConnectorTransaction model). Its
        // getUpdateCnt() returns -1, so the executor keeps the coordinator's row counter
        // (DPP_NORMAL_ALL) for affected-rows instead of overwriting it with 0.
        return new NoOpConnectorTransaction(session.allocateTransactionId(), "JDBC");
    }
}
