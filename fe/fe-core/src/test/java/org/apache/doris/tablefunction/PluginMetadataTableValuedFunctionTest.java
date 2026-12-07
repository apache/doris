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

package org.apache.doris.tablefunction;

import org.apache.doris.analysis.UserIdentity;
import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.Env;
import org.apache.doris.common.AnalysisException;
import org.apache.doris.connector.ConnectorFactory;
import org.apache.doris.connector.ConnectorStatementScopeImpl;
import org.apache.doris.connector.PluginMetadataTableFunction;
import org.apache.doris.connector.spi.Connector;
import org.apache.doris.connector.spi.ConnectorColumn;
import org.apache.doris.connector.spi.ConnectorMetadata;
import org.apache.doris.connector.spi.ConnectorSession;
import org.apache.doris.connector.spi.ConnectorType;
import org.apache.doris.connector.spi.DorisConnectorException;
import org.apache.doris.connector.spi.handle.ConnectorTableHandle;
import org.apache.doris.connector.spi.metadatatable.ConnectorMetadataTableFunction;
import org.apache.doris.connector.spi.metadatatable.ConnectorMetadataTableOps;
import org.apache.doris.datasource.CatalogMgr;
import org.apache.doris.datasource.ExternalDatabase;
import org.apache.doris.datasource.ExternalTable;
import org.apache.doris.datasource.InternalCatalog;
import org.apache.doris.datasource.infoschema.ExternalInfoSchemaDatabase;
import org.apache.doris.datasource.infoschema.ExternalMysqlDatabase;
import org.apache.doris.datasource.plugin.PluginDrivenExternalCatalog;
import org.apache.doris.datasource.plugin.PluginDrivenExternalTable;
import org.apache.doris.mysql.privilege.AccessControllerManager;
import org.apache.doris.mysql.privilege.PrivPredicate;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.thrift.TCell;
import org.apache.doris.thrift.TConnectorTableFunctionParams;
import org.apache.doris.thrift.TFetchSchemaTableDataResult;
import org.apache.doris.thrift.TMetaScanRange;
import org.apache.doris.thrift.TMetadataTableRequestParams;
import org.apache.doris.thrift.TMetadataType;
import org.apache.doris.thrift.TStatusCode;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.Supplier;

public class PluginMetadataTableValuedFunctionTest {
    private static final ConnectorMetadataTableFunction DECLARATION = new ConnectorMetadataTableFunction(
            "my_entries", Arrays.asList(
                    new ConnectorColumn("Name", ConnectorType.of("STRING"), null, false, null),
                    new ConnectorColumn("Version", ConnectorType.of("BIGINT"), null, false, null),
                    new ConnectorColumn("Note", ConnectorType.of("VARCHAR", 32, 0), null, true, null)),
            Collections.singleton("snapshot"));

    private ConnectContext previousContext;
    private MockedStatic<Env> envStatic;
    private MockedStatic<ConnectorFactory> factoryStatic;
    private AccessControllerManager accessManager;
    private CatalogMgr catalogMgr;
    private PluginMetadataTableFunction function;
    private PluginDrivenExternalCatalog catalog;
    private ConnectorMetadata metadata;
    private ConnectorSession session;
    /** The scope of each session the master FE built to read rows, in order. */
    private final List<ConnectorStatementScopeImpl> rowScopes = new ArrayList<>();
    private ExternalDatabase<?> database;
    private PluginDrivenExternalTable table;
    private ConnectorTableHandle tableHandle;

    @BeforeEach
    public void setUp() throws Exception {
        previousContext = ConnectContext.get();
        ConnectContext context = new ConnectContext();
        context.setCurrentUserIdentity(UserIdentity.createAnalyzedUserIdentWithIp("reader", "%"));
        context.setThreadLocalInfo();

        Env env = Mockito.mock(Env.class);
        accessManager = Mockito.mock(AccessControllerManager.class);
        catalogMgr = Mockito.mock(CatalogMgr.class);
        Mockito.when(env.getAccessManager()).thenReturn(accessManager);
        Mockito.when(env.getCatalogMgr()).thenReturn(catalogMgr);
        envStatic = Mockito.mockStatic(Env.class, Mockito.CALLS_REAL_METHODS);
        envStatic.when(Env::getCurrentEnv).thenReturn(env);
        Mockito.when(accessManager.checkTblPriv(Mockito.any(ConnectContext.class), Mockito.eq("ctl"),
                Mockito.eq("db"), Mockito.eq("t"), Mockito.eq(PrivPredicate.SHOW))).thenReturn(true);
        Mockito.when(accessManager.checkTblPriv(
                Mockito.argThat((UserIdentity user) -> user != null && "reader".equals(user.getQualifiedUser())),
                Mockito.eq("ctl"), Mockito.eq("db"), Mockito.eq("t"), Mockito.eq(PrivPredicate.SHOW)))
                .thenReturn(true);

        function = Mockito.mock(PluginMetadataTableFunction.class);
        Mockito.when(function.getName()).thenReturn("my_entries");
        Mockito.when(function.getDeclaration()).thenReturn(DECLARATION);
        factoryStatic = Mockito.mockStatic(ConnectorFactory.class, Mockito.CALLS_REAL_METHODS);
        factoryStatic.when(() -> ConnectorFactory.getMetadataTableFunction("my_entries"))
                .thenReturn(Optional.of(function));

        session = Mockito.mock(ConnectorSession.class);
        Mockito.when(session.getStatementScope()).thenReturn(new ConnectorStatementScopeImpl());
        metadata = Mockito.mock(ConnectorMetadata.class,
                Mockito.withSettings().extraInterfaces(ConnectorMetadataTableOps.class));
        Connector connector = Mockito.mock(Connector.class);
        Mockito.when(connector.getMetadata(Mockito.any())).thenReturn(metadata);
        catalog = Mockito.spy(new PluginDrivenExternalCatalog(1L, "ctl", null, Collections.emptyMap(), "", connector));
        Mockito.doReturn(connector).when(catalog).getConnector();
        Mockito.doReturn(session).when(catalog).buildConnectorSession();
        // Each relayed call reads in a session of its own, which it closes.
        Mockito.doAnswer(invocation -> {
            ConnectorSession rowSession = (ConnectorSession) invocation.callRealMethod();
            rowScopes.add((ConnectorStatementScopeImpl) rowSession.getStatementScope());
            return rowSession;
        }).when(catalog).buildRelayedMetadataSession(Mockito.anyString());
        Mockito.when(function.isDeclaredFor(catalog)).thenReturn(true);
        Mockito.doReturn(catalog).when(catalogMgr).getCatalog("ctl");
        database = Mockito.mock(ExternalDatabase.class);
        Mockito.when(database.getFullName()).thenReturn("db");
        Mockito.doReturn(database).when(catalog).getDbOrAnalysisException("db");
        table = Mockito.mock(PluginDrivenExternalTable.class);
        Mockito.when(table.getName()).thenReturn("t");
        Mockito.doReturn(database).when(table).getDatabase();
        Mockito.doReturn(table).when(database).getTableOrAnalysisException("t");
        tableHandle = Mockito.mock(ConnectorTableHandle.class);
        Mockito.when(table.resolveConnectorTableHandle(Mockito.any(), Mockito.eq(metadata)))
                .thenReturn(Optional.of(tableHandle));
        PluginDrivenExternalTable.MetadataRead read = Mockito.mock(PluginDrivenExternalTable.MetadataRead.class);
        Mockito.when(table.observeConnectorMetadata(Mockito.any(), Mockito.eq(metadata))).thenReturn(read);
        Mockito.when(read.execute(Mockito.any())).thenAnswer(
                invocation -> ((Supplier<?>) invocation.getArgument(0)).get());
    }

    @AfterEach
    public void tearDown() {
        factoryStatic.close();
        envStatic.close();
        ConnectContext.remove();
        if (previousContext != null) {
            previousContext.setThreadLocalInfo();
        }
    }

    private static Map<String, String> arguments(String... keysAndValues) {
        Map<String, String> arguments = new LinkedHashMap<>();
        for (int i = 0; i < keysAndValues.length; i += 2) {
            arguments.put(keysAndValues[i], keysAndValues[i + 1]);
        }
        return arguments;
    }

    private PluginMetadataTableValuedFunction analyze(String... keysAndValues) throws AnalysisException {
        return new PluginMetadataTableValuedFunction(function, arguments(keysAndValues));
    }

    private void assertAnalysisFails(String expectedMessagePart, String... keysAndValues) {
        AnalysisException e = Assertions.assertThrows(AnalysisException.class, () -> analyze(keysAndValues));
        Assertions.assertTrue(e.getMessage().contains(expectedMessagePart), e.getMessage());
    }

    private ConnectorMetadataTableOps ops() {
        return (ConnectorMetadataTableOps) metadata;
    }

    private static TMetadataTableRequestParams request(String user) {
        TMetadataTableRequestParams params = new TMetadataTableRequestParams();
        params.setMetadataType(TMetadataType.CONNECTOR_TABLE_FUNCTION);
        Map<String, String> properties = new HashMap<>();
        properties.put("snapshot", "3");
        params.setConnectorTableFunctionParams(new TConnectorTableFunctionParams().setFunctionName("my_entries")
                .setCatalog("ctl").setDatabase("db").setTable("t").setProperties(properties));
        if (user != null) {
            params.setCurrentUserIdent(UserIdentity.createAnalyzedUserIdentWithIp(user, "%").toThrift());
        }
        return params;
    }

    @Test
    public void analysisResolvesTheTableAndPlansAConnectorTableFunctionScan() throws Exception {
        PluginMetadataTableValuedFunction tvf = analyze("TABLE", " ctl.db.t ", "Snapshot", "3");

        List<Column> columns = tvf.getTableColumns();
        Assertions.assertEquals(Arrays.asList("Name", "Version", "Note"),
                Arrays.asList(columns.get(0).getName(), columns.get(1).getName(), columns.get(2).getName()));
        Assertions.assertFalse(columns.get(1).isAllowNull());
        Assertions.assertTrue(columns.get(2).isAllowNull());
        Assertions.assertEquals(TMetadataType.CONNECTOR_TABLE_FUNCTION, tvf.getMetadataType());
        TMetaScanRange range = tvf.getMetaScanRange(Collections.emptyList());
        Assertions.assertEquals(TMetadataType.CONNECTOR_TABLE_FUNCTION, range.getMetadataType());
        Assertions.assertEquals(new TConnectorTableFunctionParams().setFunctionName("my_entries").setCatalog("ctl")
                .setDatabase("db").setTable("t").setProperties(Collections.singletonMap("snapshot", "3")),
                range.getConnectorTableFunctionParams());
        // Analysis only resolves the table; the rows are read on the master FE.
        Mockito.verify(ops(), Mockito.never()).listMetadataTableRows(Mockito.any(), Mockito.any(), Mockito.any(),
                Mockito.any(), Mockito.any(), Mockito.any());
    }

    @Test
    public void argumentsAreCheckedBeforeTheCatalogIsLookedUp() {
        assertAnalysisFails("Missing required my_entries property 'table'", "snapshot", "3");
        assertAnalysisFails("Missing required my_entries property 'table'", "table", "  ");
        assertAnalysisFails("Duplicate my_entries property 'table'", "table", "ctl.db.t", "Table", "ctl.db.t");
        assertAnalysisFails("'other' is an invalid property for my_entries", "table", "ctl.db.t", "other", "1");
        assertAnalysisFails("'table' must be a fully qualified catalog.database.table name", "table", "db.t");
        assertAnalysisFails("'table' must be a fully qualified catalog.database.table name", "table", "ctl.db.t+1");
        Mockito.verify(catalogMgr, Mockito.never()).getCatalog(Mockito.anyString());
    }

    @Test
    public void showPrivilegeIsCheckedBeforeTheCatalogIsLookedUp() {
        Mockito.when(accessManager.checkTblPriv(Mockito.any(ConnectContext.class), Mockito.eq("ctl"),
                Mockito.eq("db"), Mockito.eq("t"), Mockito.eq(PrivPredicate.SHOW))).thenReturn(false);
        assertAnalysisFails("SHOW command denied to user 'reader'", "table", "ctl.db.t");
        Mockito.verify(catalogMgr, Mockito.never()).getCatalog(Mockito.anyString());
    }

    @Test
    public void onlyCatalogsOfTheDeclaringPluginServeTheFunction() {
        Mockito.when(accessManager.checkTblPriv(Mockito.any(ConnectContext.class), Mockito.anyString(),
                Mockito.anyString(), Mockito.anyString(), Mockito.eq(PrivPredicate.SHOW))).thenReturn(true);
        assertAnalysisFails("Catalog 'missing' does not exist", "table", "missing.db.t");

        Mockito.doReturn(Mockito.mock(InternalCatalog.class)).when(catalogMgr).getCatalog("internal");
        assertAnalysisFails("Catalog 'internal' does not support my_entries()", "table", "internal.db.t");

        Mockito.when(function.isDeclaredFor(catalog)).thenReturn(false);
        assertAnalysisFails("Catalog 'ctl' does not support my_entries()", "table", "ctl.db.t");
        Mockito.verify(catalog, Mockito.never()).getConnector();

        Mockito.when(function.isDeclaredFor(catalog)).thenReturn(true);
        Connector plain = Mockito.mock(Connector.class);
        Mockito.when(plain.getMetadata(Mockito.any())).thenReturn(Mockito.mock(ConnectorMetadata.class));
        Mockito.when(catalog.getConnector()).thenReturn(plain);
        assertAnalysisFails("Catalog 'ctl' does not support my_entries()", "table", "ctl.db.t");
    }

    @Test
    public void tablesTheConnectorDoesNotFindDoNotExist() {
        Mockito.when(table.resolveConnectorTableHandle(Mockito.any(), Mockito.eq(metadata)))
                .thenReturn(Optional.empty());
        assertAnalysisFails("Table 'ctl.db.t' does not exist", "table", "ctl.db.t");
    }

    @Test
    public void rejectsInformationSchemaTable() throws AnalysisException {
        assertSystemTableRejected(Mockito.mock(ExternalInfoSchemaDatabase.class), "information_schema", "tables");
    }

    @Test
    public void rejectsMysqlSystemTable() throws AnalysisException {
        assertSystemTableRejected(Mockito.mock(ExternalMysqlDatabase.class), "mysql", "user");
    }

    private void assertSystemTableRejected(ExternalDatabase<?> systemDb, String dbName, String tableName)
            throws AnalysisException {
        UserIdentity reader = UserIdentity.createAnalyzedUserIdentWithIp("reader", "%");
        Mockito.when(accessManager.checkTblPriv(ConnectContext.get(), "ctl", dbName, tableName, PrivPredicate.SHOW))
                .thenReturn(true);
        Mockito.when(accessManager.checkTblPriv(reader, "ctl", dbName, tableName, PrivPredicate.SHOW)).thenReturn(true);
        Mockito.doReturn(systemDb).when(catalog).getDbOrAnalysisException(dbName);
        Mockito.doReturn(Mockito.mock(ExternalTable.class))
                .when(systemDb).getTableOrAnalysisException(tableName);

        String qualifiedName = "ctl." + dbName + "." + tableName;
        String expectedMessage = "Doris system table '" + qualifiedName + "'";
        TMetadataTableRequestParams params = request("reader");
        params.getConnectorTableFunctionParams().setDatabase(dbName).setTable(tableName);
        Assertions.assertAll(
                () -> assertAnalysisFails(expectedMessage, "table", qualifiedName),
                () -> {
                    TFetchSchemaTableDataResult result = PluginMetadataTableValuedFunction.fetchRows(params);
                    Assertions.assertEquals(TStatusCode.INTERNAL_ERROR, result.getStatus().getStatusCode());
                    String message = result.getStatus().getErrorMsgs().get(0);
                    Assertions.assertTrue(message.contains(expectedMessage), message);
                });
    }

    @Test
    public void prunedColumnsAreFoundByNameCaseInsensitively() throws Exception {
        TMetadataTableRequestParams params = request("reader");
        Assertions.assertEquals(1, MetadataTableValuedFunction.getColumnIndexFromColumnName(
                TMetadataType.CONNECTOR_TABLE_FUNCTION, "version", params));
        Assertions.assertEquals(2, MetadataTableValuedFunction.getColumnIndexFromColumnName(
                TMetadataType.CONNECTOR_TABLE_FUNCTION, "NOTE", params));
        AnalysisException e = Assertions.assertThrows(AnalysisException.class,
                () -> MetadataTableValuedFunction.getColumnIndexFromColumnName(
                        TMetadataType.CONNECTOR_TABLE_FUNCTION, "missing", params));
        Assertions.assertTrue(e.getMessage().contains("Table function my_entries() has no column 'missing'"));
    }

    @Test
    public void theMasterReadsTheRowsThroughTheConnectorByDeclaredType() {
        ConnectContext.remove();
        Mockito.when(database.getFullName()).thenReturn("visible_db");
        Mockito.when(table.getName()).thenReturn("visible_table");
        Map<String, String> properties = Collections.singletonMap("snapshot", "3");
        Mockito.when(ops().listMetadataTableRows(Mockito.any(), Mockito.eq("my_entries"), Mockito.eq(tableHandle),
                Mockito.eq("visible_db"), Mockito.eq("visible_table"), Mockito.eq(properties))).thenReturn(
                        Arrays.asList(Arrays.asList("a", 7L, null), Arrays.asList("b", 8L, "n")));

        TFetchSchemaTableDataResult result = PluginMetadataTableValuedFunction.fetchRows(request("reader"));

        Assertions.assertEquals(TStatusCode.OK, result.getStatus().getStatusCode(), result.toString());
        ArgumentCaptor<ConnectorSession> sessionCaptor = ArgumentCaptor.forClass(ConnectorSession.class);
        Mockito.verify(ops()).listMetadataTableRows(sessionCaptor.capture(), Mockito.eq("my_entries"),
                Mockito.eq(tableHandle), Mockito.eq("visible_db"), Mockito.eq("visible_table"), Mockito.eq(properties));
        Assertions.assertEquals("reader", sessionCaptor.getValue().getUser());
        Assertions.assertEquals(2, result.getDataBatchSize());
        List<TCell> first = result.getDataBatch().get(0).getColumnValue();
        Assertions.assertEquals(new TCell().setStringVal("a"), first.get(0));
        Assertions.assertEquals(new TCell().setLongVal(7L), first.get(1));
        Assertions.assertEquals(new TCell().setIsNull(true), first.get(2));
        Assertions.assertEquals(new TCell().setStringVal("n"), result.getDataBatch().get(1).getColumnValue().get(2));
        Assertions.assertEquals(1, rowScopes.size());
        Assertions.assertTrue(rowScopes.get(0).isClosed());
    }

    @Test
    public void theMasterChecksShowAgainForTheUserTheBeRelays() {
        TFetchSchemaTableDataResult denied = PluginMetadataTableValuedFunction.fetchRows(request("other"));
        Assertions.assertEquals(TStatusCode.INTERNAL_ERROR, denied.getStatus().getStatusCode());
        Assertions.assertTrue(denied.getStatus().getErrorMsgs().get(0).contains("SHOW command denied to user"),
                denied.toString());

        TFetchSchemaTableDataResult anonymous = PluginMetadataTableValuedFunction.fetchRows(request(null));
        Assertions.assertTrue(anonymous.getStatus().getErrorMsgs().get(0)
                .contains("Current user identity is not set for my_entries()"), anonymous.toString());
        // Neither resolved the catalog.
        Mockito.verify(catalogMgr, Mockito.never()).getCatalog(Mockito.anyString());
        Mockito.verify(ops(), Mockito.never()).listMetadataTableRows(Mockito.any(), Mockito.any(), Mockito.any(),
                Mockito.any(), Mockito.any(), Mockito.any());

        TMetadataTableRequestParams unknown = request("reader");
        unknown.getConnectorTableFunctionParams().setFunctionName("other_entries");
        Assertions.assertTrue(PluginMetadataTableValuedFunction.fetchRows(unknown).getStatus().getErrorMsgs().get(0)
                .contains("Could not find table function other_entries"));
        TMetadataTableRequestParams incomplete = request("reader");
        incomplete.getConnectorTableFunctionParams().unsetTable();
        Assertions.assertTrue(PluginMetadataTableValuedFunction.fetchRows(incomplete).getStatus().getErrorMsgs()
                .get(0).contains("Connector table function params are incomplete"));
    }

    @Test
    public void malformedRowsAndConnectorFailuresBecomeErrors() {
        for (List<List<Object>> rows : Arrays.asList(
                Collections.singletonList(Arrays.<Object>asList("a", 7L)),
                Collections.singletonList(Arrays.<Object>asList("a", 7, null)),
                Collections.singletonList(Arrays.<Object>asList(null, 7L, null)))) {
            Mockito.when(ops().listMetadataTableRows(Mockito.any(), Mockito.any(), Mockito.any(), Mockito.any(),
                    Mockito.any(), Mockito.any()))
                    .thenReturn(rows);
            TFetchSchemaTableDataResult result = PluginMetadataTableValuedFunction.fetchRows(request("reader"));
            Assertions.assertEquals(TStatusCode.INTERNAL_ERROR, result.getStatus().getStatusCode(), rows.toString());
            Assertions.assertTrue(result.getStatus().getErrorMsgs().get(0).startsWith("my_entries() returned"),
                    result.toString());
        }

        Mockito.when(ops().listMetadataTableRows(Mockito.any(), Mockito.any(), Mockito.any(), Mockito.any(),
                Mockito.any(), Mockito.any()))
                .thenThrow(new DorisConnectorException("my_entries is not supported for REST catalogs"));
        Assertions.assertEquals("my_entries is not supported for REST catalogs",
                PluginMetadataTableValuedFunction.fetchRows(request("reader")).getStatus().getErrorMsgs().get(0));

        Mockito.reset(ops());
        Mockito.when(ops().listMetadataTableRows(Mockito.any(), Mockito.any(), Mockito.any(), Mockito.any(),
                Mockito.any(), Mockito.any()))
                .thenThrow(new IllegalStateException("s3://bucket/key?secret=s3cr3t"));
        Assertions.assertEquals("Failed to read my_entries().",
                PluginMetadataTableValuedFunction.fetchRows(request("reader")).getStatus().getErrorMsgs().get(0));
        Assertions.assertEquals(5, rowScopes.size());
        for (ConnectorStatementScopeImpl rowScope : rowScopes) {
            Assertions.assertTrue(rowScope.isClosed());
        }
    }
}
