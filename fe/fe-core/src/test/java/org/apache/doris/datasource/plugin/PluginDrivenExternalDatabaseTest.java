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
import org.apache.doris.common.MetaNotFoundException;
import org.apache.doris.connector.spi.Connector;
import org.apache.doris.connector.spi.ConnectorCapability;
import org.apache.doris.connector.spi.ConnectorDatabaseMetadata;
import org.apache.doris.connector.spi.ConnectorMetadata;
import org.apache.doris.connector.spi.ConnectorSession;
import org.apache.doris.connector.spi.ConnectorStatementScope;
import org.apache.doris.connector.spi.DorisConnectorException;
import org.apache.doris.datasource.ExternalCatalog;
import org.apache.doris.mysql.privilege.AccessControllerManager;
import org.apache.doris.mysql.privilege.PrivPredicate;
import org.apache.doris.qe.ConnectContext;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Pins {@link PluginDrivenExternalDatabase#getLocation()}, the SHOW CREATE DATABASE LOCATION source for a
 * flipped iceberg (and any plugin-driven) catalog. It reads the namespace location through the connector's
 * {@code getDatabase} SPI (Trino-aligned properties-map, the {@code location} key) keyed off the
 * <b>remote</b> db name, degrading to "" (no LOCATION clause) when the connector exposes none.
 */
public class PluginDrivenExternalDatabaseTest {

    private static PluginDrivenExternalCatalog catalogReturning(ConnectorDatabaseMetadata dbMetadata) {
        ConnectorMetadata metadata = Mockito.mock(ConnectorMetadata.class);
        Mockito.when(metadata.getDatabase(Mockito.any(), Mockito.anyString())).thenReturn(dbMetadata);
        Connector connector = Mockito.mock(Connector.class);
        Mockito.when(connector.getMetadata(Mockito.any())).thenReturn(metadata);
        ConnectorSession session = Mockito.mock(ConnectorSession.class);
        Mockito.when(session.getStatementScope()).thenReturn(ConnectorStatementScope.NONE);
        PluginDrivenExternalCatalog catalog = Mockito.mock(PluginDrivenExternalCatalog.class);
        Mockito.when(catalog.getConnector()).thenReturn(connector);
        Mockito.when(catalog.buildConnectorSession()).thenReturn(session);
        Mockito.when(catalog.buildCrossStatementSession()).thenReturn(session);
        return catalog;
    }

    @Test
    public void getLocationSurfacesConnectorNamespaceLocationByRemoteName() {
        Map<String, String> props = new HashMap<>();
        props.put(ConnectorDatabaseMetadata.LOCATION_PROPERTY, "s3://bucket/remote_db");
        PluginDrivenExternalCatalog catalog =
                catalogReturning(new ConnectorDatabaseMetadata("remote_db", props));
        PluginDrivenExternalDatabase db =
                new PluginDrivenExternalDatabase(catalog, 1L, "db1", "remote_db");

        Assertions.assertEquals("s3://bucket/remote_db", db.getLocation(),
                "getLocation must surface the connector's namespace location property");
        // The lookup must use the REMOTE db name (the connector addresses the remote namespace).
        // MUTATION: passing the local name -> the verify fails.
        Mockito.verify(catalog.getConnector().getMetadata(null))
                .getDatabase(Mockito.any(), Mockito.eq("remote_db"));
    }

    @Test
    public void getLocationReturnsEmptyWhenNamespaceHasNoLocation() {
        // A connector with no namespace location (paimon/jdbc/es default getDatabase -> empty props) yields ""
        // so SHOW CREATE DATABASE renders no LOCATION clause. MUTATION: defaulting to a non-empty value -> red.
        PluginDrivenExternalCatalog catalog =
                catalogReturning(new ConnectorDatabaseMetadata("remote_db", Collections.emptyMap()));
        PluginDrivenExternalDatabase db =
                new PluginDrivenExternalDatabase(catalog, 1L, "db1", "remote_db");

        Assertions.assertEquals("", db.getLocation());
    }

    @Test
    public void getLocationReturnsEmptyWhenConnectorAbsent() {
        // MUTATION: dropping the null-connector guard NPEs here — a not-yet-built / read-only connector must
        // degrade to "" rather than crash SHOW CREATE DATABASE.
        PluginDrivenExternalCatalog catalog = Mockito.mock(PluginDrivenExternalCatalog.class);
        Mockito.when(catalog.getConnector()).thenReturn(null);
        PluginDrivenExternalDatabase db =
                new PluginDrivenExternalDatabase(catalog, 1L, "db1", "remote_db");

        Assertions.assertEquals("", db.getLocation());
    }

    /**
     * A database of a catalog whose connector explains a lookup miss with "hint", and whose own lookups miss.
     * Returns the connector metadata so the test can see whether it was asked.
     */
    private static ConnectorMetadata explainingMetadata() {
        ConnectorMetadata metadata = Mockito.mock(ConnectorMetadata.class);
        Mockito.doThrow(new DorisConnectorException("hint")).when(metadata)
                .checkViewLookupMiss(Mockito.any(), Mockito.anyString(), Mockito.anyString());
        return metadata;
    }

    private static PluginDrivenExternalDatabase missingDatabase(ConnectorMetadata metadata, boolean viewMetadata) {
        Connector connector = Mockito.mock(Connector.class);
        Mockito.when(connector.getMetadata(Mockito.any())).thenReturn(metadata);
        ConnectorSession session = Mockito.mock(ConnectorSession.class);
        Mockito.when(session.getStatementScope()).thenReturn(ConnectorStatementScope.NONE);
        PluginDrivenExternalCatalog catalog = Mockito.mock(PluginDrivenExternalCatalog.class);
        Mockito.when(catalog.getName()).thenReturn("lake");
        Mockito.when(catalog.getConnector()).thenReturn(connector);
        Mockito.when(catalog.buildConnectorSession()).thenReturn(session);
        Mockito.when(catalog.hasConnectorCapability(ConnectorCapability.SUPPORTS_VIEW_METADATA))
                .thenReturn(viewMetadata);
        PluginDrivenExternalDatabase db = Mockito.spy(
                new PluginDrivenExternalDatabase(catalog, 1L, "db1", "remote_db"));
        Mockito.doReturn(null).when(db).getTableNullable(Mockito.anyString());
        return db;
    }

    /** Runs the lookup of a missing name with a connection whose SHOW privilege on it is {@code showPrivilege}. */
    private static void lookUpMissing(PluginDrivenExternalDatabase db, Boolean showPrivilege) throws Exception {
        AccessControllerManager accessManager = Mockito.mock(AccessControllerManager.class);
        Mockito.when(accessManager.checkTblPriv(Mockito.any(ConnectContext.class), Mockito.eq("lake"),
                Mockito.eq("db1"), Mockito.eq("hv"), Mockito.eq(PrivPredicate.SHOW)))
                .thenReturn(Boolean.TRUE.equals(showPrivilege));
        Env env = Mockito.mock(Env.class);
        Mockito.when(env.getAccessManager()).thenReturn(accessManager);
        try (MockedStatic<Env> mockedEnv = Mockito.mockStatic(Env.class)) {
            mockedEnv.when(Env::getCurrentEnv).thenReturn(env);
            if (showPrivilege != null) {
                new ConnectContext().setThreadLocalInfo();
            }
            db.getTableOrException("hv", name -> new MetaNotFoundException("missing " + name));
        } finally {
            ConnectContext.remove();
        }
    }

    @Test
    public void lookupMissIsExplainedOnlyWhereItIsReportedAndOnlyToCallersWhoMaySeeTheName() throws Exception {
        // WHY (review F-08, F-13): the connector may explain a miss, such as a hidden Hive view, at a metastore
        // round trip, so it is asked only where the miss is an error, only in a SUPPORTS_VIEW_METADATA catalog, and
        // only for a caller with SHOW privilege on the name; everyone else gets the plain error, as before.
        // MUTATION: drop the capability, ConnectContext or privilege gate -> the connector is asked -> red; ask in
        // getTableNullable -> the existence check calls the connector -> red.
        ConnectorMetadata metadata = explainingMetadata();
        DorisConnectorException explained = Assertions.assertThrows(DorisConnectorException.class,
                () -> lookUpMissing(missingDatabase(metadata, true), true));
        Assertions.assertEquals("hint", explained.getMessage());
        Mockito.verify(metadata).checkViewLookupMiss(Mockito.any(), Mockito.eq("remote_db"), Mockito.eq("hv"));

        ConnectorMetadata withoutCapability = explainingMetadata();
        Assertions.assertThrows(MetaNotFoundException.class,
                () -> lookUpMissing(missingDatabase(withoutCapability, false), true));
        ConnectorMetadata withoutPrivilege = explainingMetadata();
        Assertions.assertThrows(MetaNotFoundException.class,
                () -> lookUpMissing(missingDatabase(withoutPrivilege, true), false));
        ConnectorMetadata withoutConnection = explainingMetadata();
        Assertions.assertThrows(MetaNotFoundException.class,
                () -> lookUpMissing(missingDatabase(withoutConnection, true), null));
        for (ConnectorMetadata unasked : List.of(withoutCapability, withoutPrivilege, withoutConnection)) {
            Mockito.verify(unasked, Mockito.never()).checkViewLookupMiss(Mockito.any(), Mockito.any(), Mockito.any());
        }
    }

    @Test
    public void existenceChecksKeepTheInheritedLookup() {
        // WHY (review F-08): CREATE TABLE of a new name, DROP ... IF EXISTS and the first lookup of a system table
        // such as t$snapshots only ask whether a name exists through getTableNullable; that answer must cost no
        // metastore call, so the explanation lives only in getTableOrException. MUTATION: explain the miss in an
        // getTableNullable override again -> red.
        Assertions.assertThrows(NoSuchMethodException.class,
                () -> PluginDrivenExternalDatabase.class.getDeclaredMethod("getTableNullable", String.class));
    }

    @Test
    public void getLocationReturnsEmptyWhenCatalogNotPluginDriven() {
        // MUTATION: dropping the instanceof guard ClassCast/NPEs — the defensive guard returns "" if the
        // owning catalog is somehow not plugin-driven.
        ExternalCatalog catalog = Mockito.mock(ExternalCatalog.class);
        PluginDrivenExternalDatabase db =
                new PluginDrivenExternalDatabase(catalog, 1L, "db1", "remote_db");

        Assertions.assertEquals("", db.getLocation());
    }
}
