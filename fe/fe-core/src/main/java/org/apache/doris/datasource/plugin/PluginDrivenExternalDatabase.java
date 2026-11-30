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

import org.apache.doris.catalog.DatabaseIf;
import org.apache.doris.catalog.TableIf;
import org.apache.doris.connector.spi.Connector;
import org.apache.doris.connector.spi.ConnectorCapability;
import org.apache.doris.connector.spi.ConnectorDatabaseMetadata;
import org.apache.doris.connector.spi.ConnectorMetadata;
import org.apache.doris.connector.spi.ConnectorSession;
import org.apache.doris.datasource.ExternalCatalog;
import org.apache.doris.datasource.ExternalDatabase;
import org.apache.doris.datasource.mvcc.PluginDrivenMvccExternalTable;

import com.google.common.base.Suppliers;

import java.util.HashSet;
import java.util.Optional;
import java.util.Set;
import java.util.function.Predicate;
import java.util.function.Supplier;

/**
 * Generic {@link ExternalDatabase} for plugin-driven catalogs.
 *
 * <p>Provides minimal implementation that delegates table construction
 * to {@link PluginDrivenExternalTable}.</p>
 */
public class PluginDrivenExternalDatabase extends ExternalDatabase<PluginDrivenExternalTable> {

    /** No-arg constructor for GSON deserialization. */
    public PluginDrivenExternalDatabase() {
        super(null, 0, null, null);
    }

    public PluginDrivenExternalDatabase(ExternalCatalog extCatalog, long id,
            String name, String remoteName) {
        super(extCatalog, id, name, remoteName);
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
     * Classify plugin views for one database listing. Read the authenticated namespace only after a row
     * passes the caller's name and privilege filters. Keep the result local to that listing.
     */
    public static Predicate<TableIf> listedPluginViews(DatabaseIf<?> database) {
        if (!(database instanceof PluginDrivenExternalDatabase)) {
            return table -> false;
        }
        PluginDrivenExternalDatabase db = (PluginDrivenExternalDatabase) database;
        Supplier<Predicate<TableIf>> classifier = Suppliers.memoize(db::loadViewClassifier);
        return table -> classifier.get().test(table);
    }

    private Predicate<TableIf> loadViewClassifier() {
        PluginDrivenExternalCatalog catalog = (PluginDrivenExternalCatalog) extCatalog;
        Connector connector = catalog.getConnector();
        if (!connector.getCapabilities().contains(ConnectorCapability.SUPPORTS_BULK_VIEW_LISTING)) {
            return table -> false;
        }
        ConnectorSession session = catalog.buildCrossStatementSession();
        try {
            Set<String> names = new HashSet<>(PluginDrivenMetadata.get(session, connector)
                    .listViewNames(session, getRemoteName()));
            return table -> names.contains(((PluginDrivenExternalTable) table).getRemoteName());
        } finally {
            session.getStatementScope().closeAll();
        }
    }

    /** Only an explicit SHOW VIEWS may inspect individual table definitions, e.g. Hive's stored view text. */
    public static Optional<PluginDrivenExternalDatabase> requiringIndividualViewLookup(DatabaseIf<?> database) {
        if (database instanceof PluginDrivenExternalDatabase) {
            PluginDrivenExternalDatabase db = (PluginDrivenExternalDatabase) database;
            Set<ConnectorCapability> capabilities =
                    ((PluginDrivenExternalCatalog) db.extCatalog).getConnector().getCapabilities();
            if (capabilities.contains(ConnectorCapability.SUPPORTS_VIEW)
                    && !capabilities.contains(ConnectorCapability.SUPPORTS_BULK_VIEW_LISTING)) {
                return Optional.of(db);
            }
        }
        return Optional.empty();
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
