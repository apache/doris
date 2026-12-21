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

import org.apache.doris.catalog.Env;
import org.apache.doris.common.PatternMatcherWrapper;
import org.apache.doris.common.Status;
import org.apache.doris.common.UserException;
import org.apache.doris.connector.spi.Connector;
import org.apache.doris.connector.spi.ConnectorCapability;
import org.apache.doris.connector.spi.ConnectorMetadata;
import org.apache.doris.connector.spi.ConnectorSession;
import org.apache.doris.connector.spi.ConnectorStatementScope;
import org.apache.doris.datasource.CatalogMgr;
import org.apache.doris.datasource.DelegatedCredential;
import org.apache.doris.datasource.SessionContext;
import org.apache.doris.datasource.plugin.PluginDrivenExternalCatalog;
import org.apache.doris.datasource.plugin.PluginDrivenExternalDatabase;
import org.apache.doris.datasource.plugin.PluginDrivenExternalTable;
import org.apache.doris.mysql.privilege.AccessControllerManager;
import org.apache.doris.mysql.privilege.PrivPredicate;
import org.apache.doris.nereids.StatementContext;
import org.apache.doris.nereids.parser.NereidsParser;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.qe.StmtExecutor;
import org.apache.doris.utframe.TestWithFeService;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

class ConnectorShowViewsTest extends TestWithFeService {
    @Test
    void usesTheCallerSessionAndFiltersBeforeLoadingAnyObjects() throws Exception {
        Fixture f = new Fixture(Map.of("include_table_list", "remote_db.V_REMOTE,remote_db.denied"));
        Mockito.when(f.metadata.listViewNames(f.session, "remote_db"))
                .thenReturn(List.of("V_REMOTE", "denied", "excluded"));
        Mockito.when(f.database.canonicalLocalTableNameFromRemote("V_REMOTE")).thenReturn("v_local");
        Mockito.when(f.database.canonicalLocalTableNameFromRemote("denied")).thenReturn("v_denied");
        Mockito.when(f.access.checkTblPriv(f.context, "ice", "db", "v_local", PrivPredicate.SHOW))
                .thenReturn(true);
        Assertions.assertEquals(List.of(List.of("v_local", "VIEW", "NONE", "NONE")),
                ConnectorShowViews.execute(f.context, f.executor, f.database,
                        PatternMatcherWrapper.createMysqlPattern("v_%", true), true, Optional.empty()));
        Mockito.verify(f.database, Mockito.never()).canonicalLocalTableNameFromRemote("excluded");
        Mockito.verify(f.connector).getMetadata(f.session);
        Mockito.verify(f.metadata).listViewNames(f.session, "remote_db");
        Mockito.verify(f.database, Mockito.never()).getTableNullable(Mockito.anyString());
    }

    @Test
    void propagatesTableViewNameConflictsWhenNamesFold() {
        Fixture f = new Fixture(Map.of("lower_case_meta_names", "true"));
        PluginDrivenExternalDatabase database = new PluginDrivenExternalDatabase(f.catalog, 2L, "db", "remote_db");
        Mockito.when(f.metadata.listViewNames(f.session, "remote_db")).thenReturn(List.of("Sales"));
        Mockito.doReturn(List.of("sales", "Sales")).when(f.catalog)
                .listTableNames(Mockito.any(), Mockito.eq("remote_db"));
        Mockito.doAnswer(call -> call.getArgument(1)).when(f.catalog)
                .fromRemoteTableName(Mockito.eq("remote_db"), Mockito.anyString());
        RuntimeException conflict = Assertions.assertThrows(RuntimeException.class, () ->
                ConnectorShowViews.execute(f.context, f.executor, database, null, false, Optional.empty()));
        Assertions.assertTrue(conflict.getMessage().contains("Conflicting remote table names"), conflict::getMessage);
    }

    @Test
    void listingFailureSurfacesAndCancellationPreventsSuccessfulRows() throws Exception {
        Fixture f = new Fixture();
        IllegalStateException unavailable = new IllegalStateException("views unavailable");
        Mockito.when(f.metadata.listViewNames(f.session, "remote_db")).thenThrow(unavailable)
                .thenReturn(List.of());
        Assertions.assertSame(unavailable, Assertions.assertThrows(IllegalStateException.class, f::execute));
        Mockito.when(f.executor.getPendingCancelReason()).thenReturn(null, Status.CANCELLED);
        Assertions.assertThrows(UserException.class, f::execute);
    }

    @Test
    void explicitShowUsesOnlyAuthorizedViewsForWhere() throws Exception {
        Fixture f = new Fixture();
        Env original = connectContext.getEnv();
        Env env = Mockito.spy(original);
        CatalogMgr catalogs = Mockito.spy(original.getCatalogMgr());
        Mockito.doReturn(catalogs).when(env).getCatalogMgr();
        Mockito.doReturn(f.access).when(env).getAccessManager();
        Mockito.doReturn(f.catalog).when(catalogs).getCatalogOrAnalysisException("ice");
        Mockito.doReturn(f.database).when(f.catalog).getDbOrAnalysisException("db");
        Mockito.when(f.connector.getCapabilities()).thenReturn(Set.of(ConnectorCapability.SUPPORTS_BULK_VIEW_LISTING,
                ConnectorCapability.SUPPORTS_USER_SESSION));
        Mockito.doReturn("iceberg").when(f.catalog).getDisplayEngineName();
        Mockito.when(f.metadata.listViewNames(f.session, "remote_db"))
                .thenReturn(List.of("v_beta", "denied", "v_alpha"), List.of("denied", "v_alpha"),
                        List.of("v_alpha"), List.of());
        Mockito.when(f.database.canonicalLocalTableNameFromRemote(Mockito.anyString()))
                .thenAnswer(call -> call.getArgument(0));
        Mockito.when(f.access.checkTblPriv(Mockito.eq(connectContext), Mockito.eq("ice"), Mockito.eq("db"),
                Mockito.startsWith("v_"), Mockito.eq(PrivPredicate.SHOW))).thenReturn(true);
        SessionContext originalSession = connectContext.getSessionContext();
        connectContext.setEnv(env);
        try {
            // Exercise multi-row plan construction with a predicate the FE can evaluate without a live BE.
            Assertions.assertTrue(query("SHOW FULL VIEWS FROM ice.db WHERE FALSE").isEmpty());
            Assertions.assertEquals(List.of(List.of("v_alpha", "VIEW")),
                    query("SHOW FULL VIEWS FROM ice.db WHERE (tables.TABLE_NAME = 'v_alpha' AND TABLE_TYPE = 'VIEW')"
                            + " OR TABLE_NAME = 'denied'"));
            Assertions.assertEquals(List.of(List.of("v_alpha")),
                    query("SHOW VIEWS FROM ice.db WHERE tables.ENGINE = 'iceberg' AND TABLE_SCHEMA = 'db'"));
            Assertions.assertTrue(query("SHOW VIEWS FROM ice.db WHERE TABLE_NAME LIKE '%'").isEmpty());
            Mockito.verify(f.metadata, Mockito.times(4)).listViewNames(f.session, "remote_db");
            Mockito.verify(f.database, Mockito.never()).getTables();

            String longName = "v_" + "x".repeat(63);
            Mockito.when(f.metadata.listViewNames(f.session, "remote_db")).thenReturn(List.of(longName));
            Assertions.assertEquals(List.of(List.of(longName)),
                    query("SHOW VIEWS FROM ice.db WHERE TABLE_NAME = '" + longName + "'"));

            Mockito.when(f.metadata.listViewNames(f.session, "remote_db")).thenReturn(List.of("denied", "v_alpha"));
            Assertions.assertEquals(List.of(List.of("v_alpha")),
                    query("SHOW VIEWS FROM ice.db WHERE tables.TABLE_COMMENT = ''"));
            Mockito.verify(f.database, Mockito.never()).buildTableFromListedName(Mockito.anyString(), Mockito.anyString());
            Mockito.verify(f.database, Mockito.never()).getTableForReplay(Mockito.anyString());

            connectContext.setSessionContext(SessionContext.of(
                    new DelegatedCredential(DelegatedCredential.Type.ACCESS_TOKEN, "test")));
            Mockito.when(f.metadata.listViewNames(f.session, "remote_db")).thenReturn(List.of("denied", "V_REMOTE"));
            Mockito.when(f.database.canonicalLocalTableNameFromRemote("V_REMOTE")).thenReturn("v_local");
            Mockito.when(f.database.buildTableFromListedName("V_REMOTE", "v_local"))
                    .thenReturn(Mockito.mock(PluginDrivenExternalTable.class));
            Assertions.assertEquals(List.of(List.of("v_local")),
                    query("SHOW VIEWS FROM ice.db WHERE tables.CREATE_TIME IS NULL"));
            Mockito.verify(f.database, Mockito.never()).buildTableFromListedName("denied", "denied");
            Mockito.verify(f.database, Mockito.never()).getTableOrAnalysisException(Mockito.anyString());
        } finally {
            connectContext.setSessionContext(originalSession);
            connectContext.setEnv(original);
        }
    }

    private List<List<String>> query(String sql) throws Exception {
        connectContext.getState().reset();
        StmtExecutor executor = new StmtExecutor(connectContext, sql);
        ShowTableCommand command = (ShowTableCommand) new NereidsParser().parseSingle(sql);
        StatementContext statement = connectContext.getStatementContext();
        try {
            return command.doRun(connectContext, executor).getResultRows();
        } finally {
            Assertions.assertSame(connectContext, ConnectContext.get());
            Assertions.assertSame(statement, connectContext.getStatementContext());
            Assertions.assertSame(executor, connectContext.getExecutor());
        }
    }

    private static class Fixture {
        final ConnectContext context = Mockito.mock(ConnectContext.class);
        final StmtExecutor executor = Mockito.mock(StmtExecutor.class);
        final PluginDrivenExternalDatabase database = Mockito.mock(PluginDrivenExternalDatabase.class);
        final PluginDrivenExternalCatalog catalog;
        final ConnectorSession session = Mockito.mock(ConnectorSession.class);
        final Connector connector = Mockito.mock(Connector.class);
        final ConnectorMetadata metadata = Mockito.mock(ConnectorMetadata.class);
        final AccessControllerManager access = Mockito.mock(AccessControllerManager.class);

        Fixture() {
            this(Map.of());
        }

        Fixture(Map<String, String> properties) {
            catalog = Mockito.spy(new PluginDrivenExternalCatalog(1L, "ice", null, properties, "", connector));
            Env env = Mockito.mock(Env.class);
            Mockito.when(context.getEnv()).thenReturn(env);
            Mockito.when(env.getAccessManager()).thenReturn(access);
            Mockito.doReturn(session).when(catalog).buildConnectorSession();
            Mockito.doReturn(connector).when(catalog).getConnector();
            Mockito.when(session.getStatementScope()).thenReturn(ConnectorStatementScope.NONE);
            Mockito.when(connector.getMetadata(session)).thenReturn(metadata);
            Mockito.when(database.getCatalog()).thenReturn(catalog);
            Mockito.when(database.getFullName()).thenReturn("db");
            Mockito.when(database.getRemoteName()).thenReturn("remote_db");
        }

        List<List<String>> execute() throws UserException {
            return ConnectorShowViews.execute(context, executor, database, null, false, Optional.empty());
        }
    }
}
