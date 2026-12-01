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

import org.apache.doris.analysis.UserIdentity;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.TableIf;
import org.apache.doris.catalog.info.TableNameInfo;
import org.apache.doris.common.AnalysisException;
import org.apache.doris.connector.spi.Connector;
import org.apache.doris.connector.spi.ConnectorMetadata;
import org.apache.doris.connector.spi.ConnectorSession;
import org.apache.doris.connector.spi.ConnectorStatementScope;
import org.apache.doris.connector.spi.DorisConnectorException;
import org.apache.doris.connector.spi.handle.ConnectorTableHandle;
import org.apache.doris.connector.spi.index.ConnectorIndex;
import org.apache.doris.connector.spi.index.ConnectorIndexOps;
import org.apache.doris.datasource.CatalogMgr;
import org.apache.doris.datasource.ExternalDatabase;
import org.apache.doris.datasource.infoschema.ExternalInfoSchemaDatabase;
import org.apache.doris.datasource.infoschema.ExternalMysqlDatabase;
import org.apache.doris.datasource.plugin.PluginDrivenExternalCatalog;
import org.apache.doris.datasource.plugin.PluginDrivenExternalTable;
import org.apache.doris.mysql.privilege.AccessControllerManager;
import org.apache.doris.mysql.privilege.PrivPredicate;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.qe.ShowResultSet;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.function.Supplier;

/** SHOW INDEX over a plugin catalog whose connector lists indexes ({@link ConnectorIndexOps}), and one that does not. */
public class ShowIndexCommandConnectorTest {
    private static final ConnectorIndex VECTOR = new ConnectorIndex("vec_idx", Collections.singletonList("embedding"),
            "IVF_PQ", "{\"metric_type\":\"L2\"}");
    private static final ConnectorIndex COMPOSITE = new ConnectorIndex("composite_idx",
            Arrays.asList("attributes.`child.with.dot`", "id"), "BTree", "{}");

    private ConnectContext previousContext;
    private MockedStatic<Env> envStatic;
    private AccessControllerManager accessManager;
    private PluginDrivenExternalCatalog catalog;
    private ExternalDatabase<?> database;
    private PluginDrivenExternalTable table;
    private ConnectorMetadata metadata;
    private ConnectorSession session;

    @BeforeEach
    public void setUp() throws Exception {
        previousContext = ConnectContext.get();
        ConnectContext context = new ConnectContext();
        context.setCurrentUserIdentity(UserIdentity.createAnalyzedUserIdentWithIp("reader", "%"));
        context.setThreadLocalInfo();

        Env env = Mockito.mock(Env.class);
        accessManager = Mockito.mock(AccessControllerManager.class);
        CatalogMgr catalogMgr = Mockito.mock(CatalogMgr.class);
        Mockito.when(env.getAccessManager()).thenReturn(accessManager);
        Mockito.when(env.getCatalogMgr()).thenReturn(catalogMgr);
        envStatic = Mockito.mockStatic(Env.class, Mockito.CALLS_REAL_METHODS);
        envStatic.when(Env::getCurrentEnv).thenReturn(env);
        Mockito.when(accessManager.checkTblPriv(Mockito.any(ConnectContext.class), Mockito.eq("ctl"),
                Mockito.eq("db"), Mockito.eq("t"), Mockito.eq(PrivPredicate.SHOW))).thenReturn(true);

        session = Mockito.mock(ConnectorSession.class);
        Mockito.when(session.getStatementScope()).thenReturn(ConnectorStatementScope.NONE);
        metadata = Mockito.mock(ConnectorMetadata.class,
                Mockito.withSettings().extraInterfaces(ConnectorIndexOps.class));
        catalog = Mockito.mock(PluginDrivenExternalCatalog.class);
        Mockito.when(catalog.getName()).thenReturn("ctl");
        useMetadata(metadata);
        Mockito.when(catalog.buildConnectorSession()).thenReturn(session);
        Mockito.doReturn(catalog).when(catalogMgr).getCatalogOrAnalysisException("ctl");
        database = Mockito.mock(ExternalDatabase.class);
        Mockito.doReturn(database).when(catalog).getDbOrAnalysisException("db");
        table = Mockito.mock(PluginDrivenExternalTable.class);
        Mockito.when(table.getName()).thenReturn("t");
        Mockito.doReturn(table).when(database).getTableOrAnalysisException("t");
        ConnectorTableHandle handle = Mockito.mock(ConnectorTableHandle.class);
        Mockito.when(table.resolveConnectorTableHandle(session, metadata)).thenReturn(Optional.of(handle));
        PluginDrivenExternalTable.MetadataRead read = Mockito.mock(PluginDrivenExternalTable.MetadataRead.class);
        Mockito.when(table.observeConnectorMetadata(Mockito.eq(session), Mockito.any())).thenReturn(read);
        Mockito.when(read.execute(Mockito.any())).thenAnswer(
                invocation -> ((Supplier<?>) invocation.getArgument(0)).get());
        Mockito.when(((ConnectorIndexOps) metadata).listIndexes(session, handle))
                .thenReturn(Arrays.asList(COMPOSITE, VECTOR));
    }

    @AfterEach
    public void tearDown() {
        envStatic.close();
        ConnectContext.remove();
        if (previousContext != null) {
            previousContext.setThreadLocalInfo();
        }
    }

    private void useMetadata(ConnectorMetadata connectorMetadata) {
        Connector connector = Mockito.mock(Connector.class);
        Mockito.when(connector.getMetadata(Mockito.any())).thenReturn(connectorMetadata);
        Mockito.when(catalog.getConnector()).thenReturn(connector);
    }

    private List<List<String>> showIndex() throws Exception {
        ShowResultSet result = new ShowIndexCommand(new TableNameInfo("ctl", "db", "t"))
                .doRun(ConnectContext.get(), null);
        return result.getResultRows();
    }

    @Test
    public void legacyLayoutShowsOneRowPerIndexColumn() throws Exception {
        Assertions.assertEquals(Arrays.asList(
                Arrays.asList("t", "", "composite_idx", "1", "attributes.`child.with.dot`", "", "", "", "", "",
                        "BTree", "", "{}"),
                Arrays.asList("t", "", "composite_idx", "2", "id", "", "", "", "", "", "BTree", "", "{}"),
                Arrays.asList("t", "", "vec_idx", "1", "embedding", "", "", "", "", "", "IVF_PQ", "",
                        "{\"metric_type\":\"L2\"}")),
                showIndex());
    }

    @Test
    public void mysqlCompatibleLayoutShowsNonUniqueVisibleRowsWithNullForWhatDoesNotApply() throws Exception {
        List<List<String>> rows = ShowIndexCommand.buildConnectorIndexRows("t", Arrays.asList(COMPOSITE, VECTOR),
                true);
        Assertions.assertEquals(Arrays.asList(
                Arrays.asList("t", "1", "composite_idx", "1", "attributes.`child.with.dot`", null, null, null, null,
                        null, "BTree", "", "", "YES", null, "{}"),
                Arrays.asList("t", "1", "composite_idx", "2", "id", null, null, null, null, null, "BTree", "", "",
                        "YES", null, "{}"),
                Arrays.asList("t", "1", "vec_idx", "1", "embedding", null, null, null, null, null, "IVF_PQ", "", "",
                        "YES", null, "{\"metric_type\":\"L2\"}")),
                rows);
    }

    @Test
    public void propertiesWiderThanTheColumnAreRefused() {
        char[] value = new char[390];
        Arrays.fill(value, 'x');
        ConnectorIndex wide = new ConnectorIndex("wide_idx", Collections.singletonList("c"), "BTree",
                "{\"metric_type\":\"" + new String(value) + "\"}");
        AnalysisException e = Assertions.assertThrows(AnalysisException.class,
                () -> ShowIndexCommand.buildConnectorIndexRows("t", Collections.singletonList(wide), false));
        Assertions.assertTrue(e.getMessage().contains("has properties longer than 400 bytes"), e.getMessage());
    }

    @Test
    public void connectorsListingNoIndexesKeepTheEmptyResultWithoutLookingTheTableUp() throws Exception {
        useMetadata(Mockito.mock(ConnectorMetadata.class));
        Assertions.assertEquals(Collections.emptyList(), showIndex());
        Mockito.verify(database, Mockito.never()).getTableOrAnalysisException(Mockito.anyString());
    }

    @Test
    public void externalSystemTablesReturnNoConnectorIndexesInBothLayouts() throws Exception {
        TableIf systemTable = Mockito.mock(TableIf.class);
        for (ExternalDatabase<?> systemDb : Arrays.asList(Mockito.mock(ExternalInfoSchemaDatabase.class),
                Mockito.mock(ExternalMysqlDatabase.class))) {
            Mockito.doReturn(systemDb).when(catalog).getDbOrAnalysisException("db");
            Mockito.doReturn(systemTable).when(systemDb).getTableOrAnalysisException("t");
            for (boolean mysqlCompatible : new boolean[] {false, true}) {
                ConnectContext.get().getSessionVariable().setEnableMysqlCompatibleIndexMetadata(mysqlCompatible);
                Assertions.assertEquals(Collections.emptyList(), showIndex());
            }
        }
        Mockito.verify(catalog, Mockito.never()).buildConnectorSession();
    }

    @Test
    public void connectorErrorsReachTheUserAndPrivilegeIsCheckedFirst() throws Exception {
        Mockito.when(((ConnectorIndexOps) metadata).listIndexes(Mockito.any(), Mockito.any()))
                .thenThrow(new DorisConnectorException("SHOW INDEX is not supported for REST catalogs"));
        AnalysisException e = Assertions.assertThrows(AnalysisException.class, this::showIndex);
        Assertions.assertTrue(e.getMessage().contains("SHOW INDEX is not supported for REST catalogs"),
                e.getMessage());

        Mockito.when(accessManager.checkTblPriv(Mockito.any(ConnectContext.class), Mockito.eq("ctl"),
                Mockito.eq("db"), Mockito.eq("t"), Mockito.eq(PrivPredicate.SHOW))).thenReturn(false);
        Mockito.clearInvocations(catalog);
        AnalysisException denied = Assertions.assertThrows(AnalysisException.class, this::showIndex);
        Assertions.assertTrue(denied.getMessage().contains("SHOW INDEX command denied"), denied.getMessage());
        Mockito.verify(catalog, Mockito.never()).getDbOrAnalysisException(Mockito.anyString());
    }
}
