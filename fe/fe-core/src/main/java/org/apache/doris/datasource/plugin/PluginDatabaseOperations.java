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

import org.apache.doris.catalog.Env;
import org.apache.doris.common.DdlException;
import org.apache.doris.common.ErrorCode;
import org.apache.doris.common.ErrorReport;
import org.apache.doris.connector.ddl.CreateTableInfoToConnectorRequestConverter;
import org.apache.doris.connector.spi.DorisConnectorException;
import org.apache.doris.connector.spi.ddl.ConnectorCreateTableRequest;
import org.apache.doris.connector.spi.handle.ConnectorTableHandle;
import org.apache.doris.datasource.ExternalTable;
import org.apache.doris.nereids.trees.plans.commands.info.CreateTableInfo;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.Optional;

/** Connector mutations that change the names in an external database. */
final class PluginDatabaseOperations {
    private static final Logger LOG = LogManager.getLogger(PluginDatabaseOperations.class);

    private PluginDatabaseOperations() {
    }

    static boolean createTable(PluginDrivenExternalDatabase db, CreateTableInfo createTableInfo) throws DdlException {
        String localTableName = db.canonicalLocalTableNameFromRemote(createTableInfo.getTableName());
        PluginDrivenExternalCatalog catalog = (PluginDrivenExternalCatalog) db.getCatalog();
        PluginDrivenMetadata ddl = PluginDrivenMetadata.forStatement(catalog);
        // Both views matter: name folding can expose a local conflict that the remote lookup does not see.
        boolean remoteExists = ddl.metadata.tableExists(ddl.session, db.getRemoteName(),
                createTableInfo.getTableName());
        boolean localExists = db.getTableNullable(localTableName) != null;
        if (remoteExists || localExists) {
            if (createTableInfo.isIfNotExists()) {
                LOG.info("create table[{}.{}.{}] which already exists; skipping (IF NOT EXISTS)",
                        catalog.getName(), createTableInfo.getDbName(), createTableInfo.getTableName());
                catalog.invalidateCreatedTableCaches(db, createTableInfo.getTableName(), localTableName);
                return true;
            }
            // Report the established MySQL error before a local-only conflict can create a remote duplicate.
            ErrorReport.reportDdlException(ErrorCode.ERR_TABLE_EXISTS_ERROR,
                    createTableInfo.getTableName());
        }
        if (createTableInfo.isIfNotExists()) {
            // Existing IF NOT EXISTS targets are required no-ops; validate only when a create will be attempted.
            catalog.validateCreateTableProperties(createTableInfo);
        }
        ConnectorCreateTableRequest request = CreateTableInfoToConnectorRequestConverter
                .convert(createTableInfo, db.getRemoteName());
        try {
            ddl.metadata.createTable(ddl.session, request);
        } catch (DorisConnectorException e) {
            // The probe and create are not atomic. A successful re-probe turns a lost IF NOT EXISTS race into
            // the same CTAS-short-circuit result as an initially existing table.
            if (createTableInfo.isIfNotExists()
                    && ddl.metadata.tableExists(ddl.session, db.getRemoteName(),
                            createTableInfo.getTableName())) {
                LOG.info("create table[{}.{}.{}] lost the race to a concurrent creator; "
                                + "treating as an IF NOT EXISTS no-op", catalog.getName(),
                        createTableInfo.getDbName(), createTableInfo.getTableName());
                catalog.invalidateCreatedTableCaches(db, createTableInfo.getTableName(), localTableName);
                return true;
            }
            throw new DdlException(e.getMessage(), e);
        }
        org.apache.doris.persist.CreateTableInfo persistInfo =
                new org.apache.doris.persist.CreateTableInfo(
                        catalog.getName(), db.getFullName(), localTableName);
        Env.getCurrentEnv().getEditLog().logCreateTable(persistInfo);
        catalog.invalidateCreatedTableCaches(db, createTableInfo.getTableName(), localTableName);
        LOG.info("finished to create table {}.{}.{}", catalog.getName(),
                createTableInfo.getDbName(), createTableInfo.getTableName());
        return false;
    }

    static void dropTable(PluginDrivenExternalDatabase db, String dbName, String tableName, boolean ifExists,
            boolean mustTemporary) throws DdlException {
        PluginDrivenExternalCatalog catalog = (PluginDrivenExternalCatalog) db.getCatalog();
        ExternalTable table = db.getTableNullable(tableName);
        if (table == null) {
            if (ifExists) {
                return;
            }
            throw new DdlException("Failed to get table: '" + tableName + "' in database: " + dbName);
        }
        // An external catalog has no temporary namespace. Never drop the permanent table on this path.
        if (mustTemporary) {
            if (ifExists) {
                LOG.info("drop temporary table[{}.{}.{}] which does not exist", catalog.getName(), dbName, tableName);
                return;
            }
            ErrorReport.reportDdlException(ErrorCode.ERR_UNKNOWN_TABLE, tableName, dbName);
        }
        PluginDrivenMetadata ddl = PluginDrivenMetadata.forStatement(catalog);
        // Views have no table handle. Resolve them in the connector's view namespace first.
        if (ddl.metadata.viewExists(ddl.session, table.getRemoteDbName(), table.getRemoteName())) {
            PluginDrivenMetadata.executeDdl(
                    () -> ddl.metadata.dropView(ddl.session, table.getRemoteDbName(), table.getRemoteName()));
            catalog.finishDropTable(db, table);
            LOG.info("finished to drop view {}.{}.{}", catalog.getName(), dbName, tableName);
            return;
        }
        // A query handle may refer to cached read metadata after an out-of-band drop. DDL must
        // first check current existence so IF EXISTS still performs local cleanup in that case.
        Optional<ConnectorTableHandle> handle = ddl.metadata.tableExists(
                ddl.session, table.getRemoteDbName(), table.getRemoteName())
                ? ddl.metadata.getTableHandleForDdl(ddl.session, table.getRemoteDbName(), table.getRemoteName())
                : Optional.empty();
        // The table is present in the FE cache but may have been dropped out-of-band on the remote
        // side; preserve the existing IF EXISTS handling for that case.
        if (!handle.isPresent()) {
            if (ifExists) {
                catalog.finishDropTable(db, table);
                return;
            }
            throw new DdlException("Failed to get table: '" + tableName + "' in database: " + dbName);
        }
        PluginDrivenMetadata.executeDdl(() -> ddl.metadata.dropTable(ddl.session, handle.get()));
        catalog.finishDropTable(db, table);
        LOG.info("finished to drop table {}.{}.{}", catalog.getName(), dbName, tableName);
    }

    static void renameTable(PluginDrivenExternalDatabase db, String oldTableName, String newTableName)
            throws DdlException {
        ExternalTable table = db.getTableForDdl(db.getFullName(), oldTableName);
        PluginDrivenExternalCatalog catalog = (PluginDrivenExternalCatalog) db.getCatalog();
        PluginDrivenMetadata ddl = PluginDrivenMetadata.forStatement(catalog);
        ConnectorTableHandle handle = ddl.resolveAlterHandle(table);
        String localNewTableName = db.canonicalLocalTableNameFromRemote(newTableName);
        PluginDrivenMetadata.executeDdl(() -> ddl.metadata.renameTable(ddl.session, handle, newTableName));
        catalog.afterExternalRename(db, table, newTableName, localNewTableName);
    }
}
