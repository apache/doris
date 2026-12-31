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
import org.apache.doris.connector.spi.Connector;
import org.apache.doris.connector.spi.ConnectorCapability;
import org.apache.doris.connector.spi.ConnectorDatabaseMetadata;
import org.apache.doris.connector.spi.ConnectorMetadata;
import org.apache.doris.connector.spi.ConnectorSession;
import org.apache.doris.datasource.ExternalCatalog;
import org.apache.doris.datasource.ExternalDatabase;
import org.apache.doris.datasource.ExternalTable;
import org.apache.doris.datasource.mvcc.PluginDrivenMvccExternalTable;
import org.apache.doris.mysql.privilege.PrivPredicate;
import org.apache.doris.nereids.trees.plans.commands.info.CreateTableInfo;
import org.apache.doris.qe.ConnectContext;

import java.util.function.Function;

/**
 * Generic {@link ExternalDatabase} for plugin-driven catalogs.
 *
 * <p>Provides minimal implementation that delegates table construction
 * to {@link PluginDrivenExternalTable}.</p>
 */
public class PluginDrivenExternalDatabase extends ExternalDatabase {

    /** No-arg constructor for GSON deserialization. */
    public PluginDrivenExternalDatabase() {
        super(null, 0, null, null);
    }

    public PluginDrivenExternalDatabase(ExternalCatalog extCatalog, long id,
            String name, String remoteName) {
        super(extCatalog, id, name, remoteName);
    }

    @Override
    public boolean createTable(CreateTableInfo info) throws DdlException {
        return PluginDatabaseOperations.createTable(this, info);
    }

    @Override
    public void dropTable(String requestedDbName, String tableName, boolean ifExists, boolean mustTemporary)
            throws DdlException {
        PluginDatabaseOperations.dropTable(this, requestedDbName, tableName, ifExists, mustTemporary);
    }

    @Override
    public void renameTable(String oldTableName, String newTableName) throws DdlException {
        PluginDatabaseOperations.renameTable(this, oldTableName, newTableName);
    }

    /**
     * Reports a missing table, first letting a catalog that reads views through SUPPORTS_VIEW_METADATA explain the
     * miss (for example a Hive view its settings hide). Only this path, where a miss is an error, asks the connector:
     * {@link #getTableNullable} answers null without it, so existence checks (CREATE TABLE, DROP IF EXISTS) and the
     * first lookup of a system table such as {@code t$snapshots} make no extra metastore call.
     */
    @Override
    public <E extends Exception> ExternalTable getTableOrException(String tableName,
            Function<String, E> e) throws E {
        ExternalTable table = getTableNullable(tableName);
        if (table != null) {
            return table;
        }
        explainLookupMiss(tableName);
        throw e.apply(tableName);
    }

    // The connector explains a miss only to a caller who may see the name; others get the plain error, as before.
    private void explainLookupMiss(String tableName) {
        ConnectContext context = ConnectContext.get();
        if (!(extCatalog instanceof PluginDrivenExternalCatalog catalog)
                || !catalog.hasConnectorCapability(ConnectorCapability.SUPPORTS_VIEW_METADATA) || context == null
                || !Env.getCurrentEnv().getAccessManager()
                        .checkTblPriv(context, catalog.getName(), getFullName(), tableName, PrivPredicate.SHOW)) {
            return;
        }
        ConnectorSession session = catalog.buildConnectorSession();
        ConnectorMetadata metadata = PluginDrivenMetadata.get(session, catalog.getConnector());
        PluginDrivenExternalTable.withPluginContextClassLoader(metadata, () -> {
            metadata.checkViewLookupMiss(session, getRemoteName(), tableName);
            return null;
        });
    }

    @Override
    protected PluginDrivenExternalTable buildTableInternal(String remoteTableName,
            String localTableName, long tblId, ExternalCatalog catalog, ExternalDatabase db) {
        // Capability gate: connectors that expose a point-in-time snapshot (e.g. Paimon) declare
        // SUPPORTS_MVCC_SNAPSHOT and get the MVCC/MTMV-capable subclass. The plain plugin connectors
        // (jdbc/es/max_compute/trino-connector) do NOT declare it and keep the base class, which has
        // no MTMV/MvccTable behavior. hasConnectorCapability forces init (makeSureInitialized) and degrades to
        // false for a not-yet-built or failed connector, falling back to the base class (post-init the
        // connector is normally non-null — initLocalObjectsImpl throws on null).
        if (catalog instanceof PluginDrivenExternalCatalog
                && ((PluginDrivenExternalCatalog) catalog)
                        .hasConnectorCapability(ConnectorCapability.SUPPORTS_MVCC_SNAPSHOT)) {
            return new PluginDrivenMvccExternalTable(tblId, localTableName, remoteTableName, catalog, db);
        }
        return new PluginDrivenExternalTable(tblId, localTableName, remoteTableName, catalog, db);
    }

    /**
     * The database (namespace) base location for the SHOW CREATE DATABASE {@code LOCATION '...'} clause,
     * fetched through the connector's {@code getDatabase} SPI (Trino-aligned properties-map, the
     * {@code location} key). Returns "" when the connector exposes no namespace location (the default
     * {@code getDatabase} returns an empty property map), so SHOW CREATE DATABASE renders no LOCATION for
     * connectors without a database-level location — matching their pre-flip behavior.
     */
    public String getLocation() {
        if (!(extCatalog instanceof PluginDrivenExternalCatalog)) {
            return "";
        }
        PluginDrivenExternalCatalog pluginCatalog = (PluginDrivenExternalCatalog) extCatalog;
        Connector connector = pluginCatalog.getConnector();
        if (connector == null) {
            return "";
        }
        ConnectorSession session = pluginCatalog.buildConnectorSession();
        ConnectorMetadata metadata = PluginDrivenMetadata.get(session, connector);
        ConnectorDatabaseMetadata dbMetadata = metadata.getDatabase(session, getRemoteName());
        return dbMetadata.getProperties().getOrDefault(ConnectorDatabaseMetadata.LOCATION_PROPERTY, "");
    }
}
