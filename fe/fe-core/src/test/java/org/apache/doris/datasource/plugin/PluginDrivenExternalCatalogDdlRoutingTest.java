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
import org.apache.doris.catalog.RefreshManager;
import org.apache.doris.catalog.Type;
import org.apache.doris.catalog.constraint.ConstraintManager;
import org.apache.doris.catalog.info.BranchOptions;
import org.apache.doris.catalog.info.ColumnPosition;
import org.apache.doris.catalog.info.PartitionNamesInfo;
import org.apache.doris.catalog.info.TableNameInfo;
import org.apache.doris.catalog.info.TagOptions;
import org.apache.doris.common.DdlException;
import org.apache.doris.common.ErrorCode;
import org.apache.doris.common.Pair;
import org.apache.doris.common.UserException;
import org.apache.doris.common.jmockit.Deencapsulation;
import org.apache.doris.common.util.Util;
import org.apache.doris.connector.ConnectorStatementScopeImpl;
import org.apache.doris.connector.ddl.CreateTableInfoToConnectorRequestConverter;
import org.apache.doris.connector.spi.Connector;
import org.apache.doris.connector.spi.ConnectorColumn;
import org.apache.doris.connector.spi.ConnectorMetadata;
import org.apache.doris.connector.spi.ConnectorSession;
import org.apache.doris.connector.spi.ConnectorStatementScope;
import org.apache.doris.connector.spi.ConnectorViewDialectChange;
import org.apache.doris.connector.spi.ConnectorViewMetadata;
import org.apache.doris.connector.spi.DorisConnectorException;
import org.apache.doris.connector.spi.ddl.BranchChange;
import org.apache.doris.connector.spi.ddl.ConnectorColumnPath;
import org.apache.doris.connector.spi.ddl.ConnectorColumnPosition;
import org.apache.doris.connector.spi.ddl.ConnectorCreateTableRequest;
import org.apache.doris.connector.spi.ddl.DropRefChange;
import org.apache.doris.connector.spi.ddl.PartitionFieldChange;
import org.apache.doris.connector.spi.ddl.TagChange;
import org.apache.doris.connector.spi.handle.ConnectorTableHandle;
import org.apache.doris.datasource.CatalogMgr;
import org.apache.doris.datasource.ExternalCatalog;
import org.apache.doris.datasource.ExternalDatabase;
import org.apache.doris.datasource.ExternalMetaCacheMgr;
import org.apache.doris.datasource.ExternalRowCountCache;
import org.apache.doris.datasource.ExternalTable;
import org.apache.doris.datasource.log.ExternalObjectLog;
import org.apache.doris.datasource.mvcc.PluginDrivenMvccExternalTable;
import org.apache.doris.nereids.trees.plans.commands.TruncateTableCommand;
import org.apache.doris.nereids.trees.plans.commands.info.AddColumnOp;
import org.apache.doris.nereids.trees.plans.commands.info.AddColumnsOp;
import org.apache.doris.nereids.trees.plans.commands.info.AddPartitionFieldOp;
import org.apache.doris.nereids.trees.plans.commands.info.CreateOrReplaceBranchOp;
import org.apache.doris.nereids.trees.plans.commands.info.CreateOrReplaceTagOp;
import org.apache.doris.nereids.trees.plans.commands.info.CreateTableInfo;
import org.apache.doris.nereids.trees.plans.commands.info.DropBranchOp;
import org.apache.doris.nereids.trees.plans.commands.info.DropColumnOp;
import org.apache.doris.nereids.trees.plans.commands.info.DropPartitionFieldOp;
import org.apache.doris.nereids.trees.plans.commands.info.DropTagOp;
import org.apache.doris.nereids.trees.plans.commands.info.ModifyColumnCommentOp;
import org.apache.doris.nereids.trees.plans.commands.info.ModifyColumnOp;
import org.apache.doris.nereids.trees.plans.commands.info.ModifyTablePropertiesOp;
import org.apache.doris.nereids.trees.plans.commands.info.RenameColumnOp;
import org.apache.doris.nereids.trees.plans.commands.info.RenameTableOp;
import org.apache.doris.nereids.trees.plans.commands.info.ReorderColumnsOp;
import org.apache.doris.nereids.trees.plans.commands.info.ReplacePartitionFieldOp;
import org.apache.doris.persist.CreateDbInfo;
import org.apache.doris.persist.EditLog;
import org.apache.doris.persist.ModifyTablePropertyOperationLog;
import org.apache.doris.persist.TruncateTableInfo;
import org.apache.doris.statistics.util.StatisticsUtil;

import com.google.common.util.concurrent.MoreExecutors;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;
import org.mockito.InOrder;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicLong;

/** Tests connector-routed external DDL, persistence, and local cache invalidation. */
public class PluginDrivenExternalCatalogDdlRoutingTest {

    private static final String CATALOG_NAME = "test-catalog";
    private static final String DATABASE_NAME = "db1";
    private static final long DATABASE_ID = Util.genIdByName(CATALOG_NAME, DATABASE_NAME);
    private static final long TABLE_ID = Util.genIdByName(CATALOG_NAME, DATABASE_NAME, "t1");
    private MockedStatic<Env> mockedEnv;
    private Env mockEnv;
    private EditLog mockEditLog;
    private RefreshManager mockRefreshManager;
    private ConstraintManager mockConstraintManager;
    private ExternalMetaCacheMgr mockMetaCacheMgr;
    private Connector connector;
    private ConnectorMetadata metadata;
    private ConnectorSession session;
    private TestablePluginCatalog catalog;

    @BeforeEach
    public void setUp() {
        connector = Mockito.mock(Connector.class);
        metadata = Mockito.mock(ConnectorMetadata.class);
        session = Mockito.mock(ConnectorSession.class);
        Mockito.when(metadata.tableExists(Mockito.any(), Mockito.anyString(), Mockito.anyString()))
                .thenCallRealMethod();
        Mockito.when(metadata.getTableHandleForDdl(Mockito.any(), Mockito.anyString(), Mockito.anyString()))
                .thenCallRealMethod();
        Mockito.when(session.getStatementScope()).thenReturn(ConnectorStatementScope.NONE);
        Mockito.when(connector.getMetadata(Mockito.any())).thenReturn(metadata);
        Mockito.when(metadata.fromRemoteDatabaseName(Mockito.eq(session), Mockito.anyString()))
                .thenAnswer(inv -> inv.getArgument(1));
        Mockito.when(metadata.fromRemoteTableName(Mockito.eq(session), Mockito.anyString(), Mockito.anyString()))
                .thenAnswer(inv -> inv.getArgument(2));

        // Construct with the real Env singleton (the constructor is Env-safe), then
        // activate the static Env mock so the DDL overrides' edit-log writes are no-ops.
        catalog = new TestablePluginCatalog(connector);
        catalog.sessionMock = session;

        mockEnv = Mockito.mock(Env.class, Mockito.CALLS_REAL_METHODS);
        CatalogMgr catalogMgr = Mockito.mock(CatalogMgr.class);
        Mockito.when(mockEnv.getCatalogMgr()).thenReturn(catalogMgr);
        Mockito.when(catalogMgr.getCatalogOrException(Mockito.eq(CATALOG_NAME), Mockito.any())).thenReturn(catalog);
        mockEditLog = Mockito.mock(EditLog.class);
        mockRefreshManager = Mockito.mock(RefreshManager.class);
        mockConstraintManager = Mockito.mock(ConstraintManager.class);
        mockMetaCacheMgr = Mockito.mock(ExternalMetaCacheMgr.class);
        mockedEnv = Mockito.mockStatic(Env.class);
        mockedEnv.when(Env::getCurrentEnv).thenReturn(mockEnv);
        Mockito.when(mockEnv.getEditLog()).thenReturn(mockEditLog);
        Mockito.when(mockEnv.getRefreshManager()).thenReturn(mockRefreshManager);
        Mockito.when(mockEnv.getConstraintManager()).thenReturn(mockConstraintManager);
        Mockito.when(mockEnv.getExtMetaCacheMgr()).thenReturn(mockMetaCacheMgr);
    }

    @AfterEach
    public void tearDown() {
        if (mockedEnv != null) {
            mockedEnv.close();
        }
    }

    // ==================== CREATE DATABASE ====================

    @Test
    public void testCreateDbRoutesToConnectorAndInvalidatesCache() throws Exception {
        Map<String, String> props = new HashMap<>();
        props.put("k", "v");

        catalog.createDb("db1", false, props);

        Mockito.verify(metadata).createDatabase(session, "db1", props);
        Mockito.verify(mockEditLog).logCreateDb(Mockito.any());
        Assertions.assertEquals(1, catalog.resetMetaCacheNamesCount);
        InOrder order = Mockito.inOrder(connector, mockMetaCacheMgr);
        order.verify(connector).invalidateDb("db1");
        order.verify(mockMetaCacheMgr).invalidateDb(
                1L, Util.genIdByName("test-catalog", "db1"), "db1");
    }

    @Test
    public void testCreateDbPersistsCanonicalLocalName() throws Exception {
        Mockito.when(metadata.fromRemoteDatabaseName(session, "REMOTE_DB")).thenReturn("local_db");

        catalog.createDb("REMOTE_DB", false, new HashMap<>());

        ArgumentCaptor<CreateDbInfo> log = ArgumentCaptor.forClass(CreateDbInfo.class);
        Mockito.verify(mockEditLog).logCreateDb(log.capture());
        Assertions.assertEquals("local_db", log.getValue().getDbName());
        Mockito.verify(connector).invalidateDb("REMOTE_DB");
        Mockito.verify(mockMetaCacheMgr).invalidateDb(
                1L, Util.genIdByName("test-catalog", "local_db"), "local_db");
    }

    @Test
    public void testCreateDbIfNotExistsRefreshesCachesWhenDbExists() throws Exception {
        catalog.dbNullableResult = mockExternalDatabase();

        catalog.createDb("db1", true, new HashMap<>());

        Mockito.verify(metadata, Mockito.never()).createDatabase(Mockito.any(), Mockito.any(), Mockito.any());
        Mockito.verify(mockEditLog, Mockito.never()).logCreateDb(Mockito.any());
        Mockito.verify(connector).invalidateDb("DB1");
        Assertions.assertEquals(1, catalog.resetMetaCacheNamesCount);
        Mockito.verify(mockMetaCacheMgr).invalidateDb(
                1L, Util.genIdByName("test-catalog", "db1"), "db1");
    }

    @Test
    public void testCreateDbWrapsConnectorException() {
        Mockito.doThrow(new DorisConnectorException("boom"))
                .when(metadata).createDatabase(Mockito.any(), Mockito.any(), Mockito.any());

        DdlException ex = Assertions.assertThrows(DdlException.class,
                () -> catalog.createDb("db1", false, new HashMap<>()));
        Assertions.assertTrue(ex.getMessage().contains("boom"));
    }

    @Test
    public void testCreateDbIfNotExistsSkipsWhenRemoteExists() throws Exception {
        catalog.dbNullableResult = null; // FE-cache miss
        Mockito.when(metadata.databaseExists(session, "db1")).thenReturn(true);

        catalog.createDb("db1", true, new HashMap<>());

        Mockito.verify(metadata).databaseExists(session, "db1");
        Mockito.verify(metadata, Mockito.never()).createDatabase(Mockito.any(), Mockito.any(), Mockito.any());
        Mockito.verify(mockEditLog, Mockito.never()).logCreateDb(Mockito.any());
        Assertions.assertEquals(1, catalog.resetMetaCacheNamesCount);
        Mockito.verify(mockMetaCacheMgr).invalidateDb(
                1L, Util.genIdByName("test-catalog", "db1"), "db1");
    }

    @Test
    public void testCreateDbIfNotExistsCreatesWhenRemoteAbsent() throws Exception {
        catalog.dbNullableResult = null; // FE-cache miss
        Mockito.when(metadata.databaseExists(session, "db1")).thenReturn(false); // absent remotely
        Map<String, String> props = new HashMap<>();

        catalog.createDb("db1", true, props);

        Mockito.verify(metadata).databaseExists(session, "db1");
        Mockito.verify(metadata).createDatabase(session, "db1", props);
        Mockito.verify(mockEditLog).logCreateDb(Mockito.any());
        Assertions.assertEquals(1, catalog.resetMetaCacheNamesCount);
    }

    @Test
    public void testCreateDbIfNotExistsLosingTheCreateRaceReturnsWithoutEditLog() throws Exception {
        Mockito.when(metadata.databaseExists(session, "db1")).thenReturn(false, true);
        Mockito.doThrow(new DorisConnectorException("database already exists"))
                .when(metadata).createDatabase(session, "db1", Collections.emptyMap());

        catalog.createDb("db1", true, Collections.emptyMap());

        Mockito.verify(metadata, Mockito.times(2)).databaseExists(session, "db1");
        Mockito.verify(mockEditLog, Mockito.never()).logCreateDb(Mockito.any());
        Mockito.verify(connector).invalidateDb("db1");
        Mockito.verify(mockMetaCacheMgr).invalidateDb(
                1L, Util.genIdByName("test-catalog", "db1"), "db1");
    }

    @Test
    public void testCreateDbIfNotExistsSucceedsWhenConnectorCannotCreateButDbExists() throws Exception {
        catalog.dbNullableResult = null; // FE-cache miss
        // A connector that cannot create databases (jdbc/es/trino): createDatabase throws the SPI
        // default, but the db is already there remotely.
        Mockito.when(metadata.databaseExists(session, "db1")).thenReturn(true);
        Mockito.doThrow(new DorisConnectorException("CREATE DATABASE not supported"))
                .when(metadata).createDatabase(Mockito.any(), Mockito.any(), Mockito.any());

        catalog.createDb("db1", true, new HashMap<>());

        Mockito.verify(metadata).databaseExists(session, "db1");
        Mockito.verify(metadata, Mockito.never()).createDatabase(Mockito.any(), Mockito.any(), Mockito.any());
        Mockito.verify(mockEditLog, Mockito.never()).logCreateDb(Mockito.any());
    }

    @Test
    public void testCreateDbIfNotExistsStillReachesConnectorWhenDbAbsent() throws Exception {
        catalog.dbNullableResult = null; // FE-cache miss
        // databaseExists defaults to false on the mock: a connector that answers neither question is
        // byte-identical to before -- it falls through to createDatabase ("not supported").
        Mockito.doThrow(new DorisConnectorException("CREATE DATABASE not supported"))
                .when(metadata).createDatabase(Mockito.any(), Mockito.any(), Mockito.any());

        DdlException ex = Assertions.assertThrows(DdlException.class,
                () -> catalog.createDb("db1", true, new HashMap<>()));

        Assertions.assertTrue(ex.getMessage().contains("CREATE DATABASE not supported"));
    }

    // ==================== DROP DATABASE ====================

    @Test
    public void testDropDbRoutesToConnectorAndUnregisters() throws Exception {
        ExternalDatabase db = mockExternalDatabase();
        Mockito.when(db.getRemoteName()).thenReturn("db1"); // non-mapped: LOCAL == REMOTE
        catalog.dbNullableResult = db;

        catalog.dropDb("db1", false, false);

        Mockito.verify(metadata).dropDatabase(session, "db1", false, false);
        Mockito.verify(mockEditLog).logDropDb(Mockito.any());
        Assertions.assertEquals("db1", catalog.unregisteredDb,
                "dropDb must remove the db from the cache (legacy afterDropDb parity)");
        Mockito.verify(mockMetaCacheMgr).invalidateDb(1L, DATABASE_ID, "db1");
    }

    @Test
    public void testDropDbIfExistsWhenMissingIsNoop() throws Exception {
        catalog.dbNullableResult = null; // db not present

        catalog.dropDb("missing", true, false);

        Mockito.verify(metadata, Mockito.never())
                .dropDatabase(Mockito.any(), Mockito.any(), Mockito.anyBoolean(), Mockito.anyBoolean());
        Assertions.assertNull(catalog.unregisteredDb);
    }

    @Test
    public void testDropDbMissingWithoutIfExistsThrows() {
        catalog.dbNullableResult = null;

        Assertions.assertThrows(DdlException.class, () -> catalog.dropDb("missing", false, false));
        Mockito.verifyNoInteractions(metadata);
    }

    @Test
    public void testDropDbWrapsConnectorException() {
        catalog.dbNullableResult = Mockito.mock(ExternalDatabase.class);
        Mockito.doThrow(new DorisConnectorException("boom"))
                .when(metadata).dropDatabase(Mockito.any(), Mockito.any(), Mockito.anyBoolean(), Mockito.anyBoolean());

        DdlException ex = Assertions.assertThrows(DdlException.class,
                () -> catalog.dropDb("db1", false, false));
        Assertions.assertTrue(ex.getMessage().contains("boom"));
    }

    @Test
    public void testMetadataAcquisitionFailureKeepsDdlErrorBoundary() {
        catalog.dbNullableResult = mockExternalDatabase();
        DorisConnectorException failure = new DorisConnectorException("metadata unavailable");
        Mockito.when(connector.getMetadata(session)).thenThrow(failure);

        DdlException drop = Assertions.assertThrows(DdlException.class, () -> catalog.dropDb("db1", false, false));
        Assertions.assertSame(failure, drop.getCause());
        Assertions.assertSame(failure, Assertions.assertThrows(DorisConnectorException.class,
                () -> ddlTable().alterTable(List.of(new DropColumnOp("age", null, null)))));
        Mockito.verifyNoInteractions(mockEditLog, mockRefreshManager);
    }

    @Test
    public void testDropDbForceForwardsForceTrueToConnector() throws Exception {
        ExternalDatabase db = mockExternalDatabase();
        Mockito.when(db.getRemoteName()).thenReturn("db1"); // non-mapped: LOCAL == REMOTE
        catalog.dbNullableResult = db;

        catalog.dropDb("db1", false, true);

        Mockito.verify(metadata).dropDatabase(session, "db1", false, true);
    }

    @Test
    public void testDropDbNonForceForwardsForceFalseToConnector() throws Exception {
        ExternalDatabase db = mockExternalDatabase();
        Mockito.when(db.getRemoteName()).thenReturn("db1"); // non-mapped: LOCAL == REMOTE
        catalog.dbNullableResult = db;

        catalog.dropDb("db1", false, false);

        Mockito.verify(metadata).dropDatabase(session, "db1", false, false);
    }

    @Test
    public void testDropDbResolvesRemoteNameRoutesAndUnregisters() throws Exception {
        // local "db1" maps to remote "REMOTE_DB1" (name mapping enabled).
        ExternalDatabase db = mockExternalDatabase();
        Mockito.when(db.getRemoteName()).thenReturn("REMOTE_DB1");
        catalog.dbNullableResult = db;

        catalog.dropDb("db1", false, true);

        Mockito.verify(metadata).dropDatabase(session, "REMOTE_DB1", false, true);
        // Connector calls use remote names; edit-log and FE cache identities stay local.
        ArgumentCaptor<org.apache.doris.persist.DropDbInfo> dropDbInfo =
                ArgumentCaptor.forClass(org.apache.doris.persist.DropDbInfo.class);
        Mockito.verify(mockEditLog).logDropDb(dropDbInfo.capture());
        Assertions.assertEquals("db1", dropDbInfo.getValue().getDbName(),
                "edit-log DropDbInfo must carry the LOCAL db name for follower replay");
        Assertions.assertEquals("db1", catalog.unregisteredDb,
                "cache invalidation must use the LOCAL db name");
        Mockito.verify(connector).invalidateDb("REMOTE_DB1");
    }

    // ==================== DROP TABLE ====================
    private void dropTable(String db, String table, boolean ifExists, boolean mustTemporary) throws DdlException {
        mockEnv.dropTable(CATALOG_NAME, db, table, false, false, false, ifExists, mustTemporary, false);
    }

    @Test
    public void testNonPluginCatalogRejectsDropBeforeDatabaseLookup() throws Exception {
        ExternalCatalog remote = Mockito.mock(ExternalCatalog.class);
        Mockito.when(remote.getName()).thenReturn("remote");
        Mockito.when(mockEnv.getCatalogMgr().getCatalogOrException(Mockito.eq("remote"), Mockito.any()))
                .thenReturn(remote);

        DdlException error = Assertions.assertThrows(DdlException.class,
                () -> mockEnv.dropView("remote", "missing", "v1", true));

        Assertions.assertTrue(error.getMessage().contains("Drop table is not supported for catalog: remote"));
        Mockito.verify(remote).makeSureInitialized();
        Mockito.verify(remote, Mockito.never()).getDbForDdl(Mockito.anyString());
    }

    @Test
    public void testDropTableKeepsExactCleanupAfterDatabaseCacheEviction() throws Exception {
        // local db1.t1 maps to remote DB1.TBL1 (name mapping enabled).
        ExternalDatabase db = ddlDatabase();   // resolution db (getDbNullable)
        ExternalTable table = Mockito.mock(ExternalTable.class);
        Mockito.when(table.getName()).thenReturn("t1");
        Mockito.when(table.getId()).thenReturn(TABLE_ID);
        Mockito.when(table.getRemoteDbName()).thenReturn("DB1");
        Mockito.when(table.getRemoteName()).thenReturn("TBL1");
        Mockito.doReturn(table).when(db).getTableNullable("T1");
        catalog.dbNullableResult = db;
        ExternalDatabase replayDb = mockExternalDatabase();
        catalog.dbForReplayResult = Optional.of(replayDb);

        ConnectorTableHandle handle = Mockito.mock(ConnectorTableHandle.class);
        Mockito.when(metadata.getTableHandle(session, "DB1", "TBL1")).thenReturn(Optional.of(handle));
        Mockito.doAnswer(inv -> {
            catalog.dbForReplayResult = Optional.empty();
            return null;
        }).when(metadata).dropTable(session, handle);

        dropTable("DB1", "T1", false, false);

        Mockito.verify(metadata, Mockito.times(2)).getTableHandle(session, "DB1", "TBL1");
        Mockito.verify(metadata).dropTable(session, handle);
        ArgumentCaptor<org.apache.doris.persist.DropInfo> dropInfo =
                ArgumentCaptor.forClass(org.apache.doris.persist.DropInfo.class);
        Mockito.verify(mockEditLog).logDropTable(dropInfo.capture());
        Assertions.assertEquals("db1", dropInfo.getValue().getDb(),
                "edit-log DropInfo must carry the LOCAL db name for follower replay");
        Assertions.assertEquals("t1", dropInfo.getValue().getTableName(),
                "edit-log DropInfo must carry the LOCAL table name for follower replay");
        Assertions.assertEquals("db1", catalog.lastGetDbForReplayArg);
        Mockito.verify(replayDb, Mockito.never()).unregisterTable(Mockito.anyString());
        Mockito.verify(db, Mockito.never()).unregisterTable(Mockito.anyString());
        Mockito.verify(mockMetaCacheMgr).invalidateTable(1L, DATABASE_ID, "db1", TABLE_ID, "t1");
        // Connector caches are keyed by the remote identity.
        Mockito.verify(connector).invalidateTable("DB1", "TBL1");
    }

    @Test
    public void testDropTableMissingDbThrowsEvenWithIfExists() {
        catalog.dbNullableResult = null; // db not present

        Assertions.assertThrows(DdlException.class,
                () -> dropTable("missing", "t1", true, false));
        Mockito.verifyNoInteractions(metadata);
    }

    @Test
    public void testDropTableIfExistsWhenMissingTableIsNoop() throws Exception {
        ExternalDatabase db = ddlDatabase();
        Mockito.doReturn(null).when(db).getTableNullable("missing");
        catalog.dbNullableResult = db;

        dropTable("db1", "missing", true, false);

        Mockito.verifyNoInteractions(metadata);
        Mockito.verify(mockEditLog, Mockito.never()).logDropTable(Mockito.any());
    }

    @Test
    public void testDropTableMissingTableWithoutIfExistsThrows() {
        ExternalDatabase db = ddlDatabase();
        Mockito.doReturn(null).when(db).getTableNullable("missing");
        catalog.dbNullableResult = db;

        DdlException error = Assertions.assertThrows(DdlException.class,
                () -> dropTable("DB1", "missing", false, false));
        Assertions.assertTrue(error.getMessage().contains("in database: DB1"));
        Mockito.verifyNoInteractions(metadata);
    }

    @Test
    public void testDropTemporaryTableNeverDropsPermanentExternalTable() {
        // An external catalog hosts no temporary tables, so the name resolves to the permanent table.
        // DROP TEMPORARY TABLE must report the missing temporary table and leave the permanent one alone.
        ExternalDatabase db = ddlDatabase();
        ExternalTable table = Mockito.mock(ExternalTable.class);
        Mockito.when(table.getName()).thenReturn("t1");
        Mockito.when(table.getRemoteDbName()).thenReturn("DB1");
        Mockito.when(table.getRemoteName()).thenReturn("TBL1");
        Mockito.doReturn(table).when(db).getTableNullable("t1");
        catalog.dbNullableResult = db;

        DdlException ex = Assertions.assertThrows(DdlException.class,
                () -> dropTable("db1", "t1", false, true));
        Assertions.assertTrue(ex.getMessage().contains("Unknown table"), ex.getMessage());
        Mockito.verifyNoInteractions(metadata);
        Mockito.verify(mockEditLog, Mockito.never()).logDropTable(Mockito.any());
        Mockito.verify(connector, Mockito.never()).invalidateTable(Mockito.any(), Mockito.any());
    }

    @Test
    public void testDropTemporaryTableIfExistsIsNoopAndKeepsPermanentExternalTable() throws Exception {
        // With IF EXISTS the missing temporary table is a no-op; the permanent table must survive.
        ExternalDatabase db = ddlDatabase();
        ExternalTable table = Mockito.mock(ExternalTable.class);
        Mockito.when(table.getName()).thenReturn("t1");
        Mockito.doReturn(table).when(db).getTableNullable("t1");
        catalog.dbNullableResult = db;

        dropTable("db1", "t1", true, true);

        Mockito.verifyNoInteractions(metadata);
        Mockito.verify(mockEditLog, Mockito.never()).logDropTable(Mockito.any());
        Mockito.verify(connector, Mockito.never()).invalidateTable(Mockito.any(), Mockito.any());
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    public void testDropTableIgnoresStaleReadHandleAfterRemoteDrop(boolean ifExists) throws Exception {
        ExternalDatabase db = ddlDatabase();
        ExternalTable table = Mockito.mock(ExternalTable.class);
        Mockito.when(table.getName()).thenReturn("t1");
        Mockito.when(table.getId()).thenReturn(TABLE_ID);
        Mockito.when(table.getRemoteDbName()).thenReturn("DB1");
        Mockito.when(table.getRemoteName()).thenReturn("TBL1");
        Mockito.doReturn(table).when(db).getTableNullable("t1");
        catalog.dbNullableResult = db;
        Mockito.when(metadata.getTableHandle(session, "DB1", "TBL1"))
                .thenReturn(Optional.of(Mockito.mock(ConnectorTableHandle.class)));
        Mockito.doReturn(false).when(metadata).tableExists(session, "DB1", "TBL1");

        if (ifExists) {
            dropTable("db1", "t1", true, false);
            Mockito.verify(connector).invalidateTable("DB1", "TBL1");
            Mockito.verify(mockEditLog).logDropTable(Mockito.any());
        } else {
            Assertions.assertThrows(DdlException.class,
                    () -> dropTable("db1", "t1", false, false));
            Mockito.verify(connector, Mockito.never()).invalidateTable(Mockito.any(), Mockito.any());
        }

        Mockito.verify(metadata, Mockito.never()).getTableHandle(session, "DB1", "TBL1");
        Mockito.verify(metadata, Mockito.never()).dropTable(Mockito.any(), Mockito.any());
    }

    @Test
    public void testDropTableHandleAbsentAfterLocalResolveCleansLocalStateWithIfExists() throws Exception {
        ExternalDatabase db = ddlDatabase();
        ExternalTable table = Mockito.mock(ExternalTable.class);
        Mockito.when(table.getName()).thenReturn("t1");
        Mockito.when(table.getId()).thenReturn(TABLE_ID);
        Mockito.when(table.getRemoteDbName()).thenReturn("DB1");
        Mockito.when(table.getRemoteName()).thenReturn("TBL1");
        Mockito.doReturn(table).when(db).getTableNullable("t1");
        catalog.dbNullableResult = db;
        Mockito.when(metadata.getTableHandle(session, "DB1", "TBL1")).thenReturn(Optional.empty());

        dropTable("db1", "t1", true, false);

        Mockito.verify(metadata).getTableHandle(session, "DB1", "TBL1");
        Mockito.verify(metadata, Mockito.never()).dropTable(Mockito.any(), Mockito.any());
        Mockito.verify(connector).invalidateTable("DB1", "TBL1");
        Mockito.verify(mockEditLog).logDropTable(Mockito.any());
        Mockito.verify(mockMetaCacheMgr).invalidateTable(1L, DATABASE_ID, "db1", TABLE_ID, "t1");
    }

    @Test
    public void testDropTableHandleAbsentAfterLocalResolveThrowsWithoutIfExists() {
        ExternalDatabase db = ddlDatabase();
        ExternalTable table = Mockito.mock(ExternalTable.class);
        Mockito.when(table.getRemoteDbName()).thenReturn("DB1");
        Mockito.when(table.getRemoteName()).thenReturn("TBL1");
        Mockito.doReturn(table).when(db).getTableNullable("t1");
        catalog.dbNullableResult = db;
        Mockito.when(metadata.getTableHandle(session, "DB1", "TBL1")).thenReturn(Optional.empty());

        Assertions.assertThrows(DdlException.class,
                () -> dropTable("db1", "t1", false, false));
        Mockito.verify(metadata, Mockito.never()).dropTable(Mockito.any(), Mockito.any());
    }

    @Test
    public void testDropTableWrapsConnectorException() {
        ExternalDatabase db = ddlDatabase();
        ExternalTable table = Mockito.mock(ExternalTable.class);
        Mockito.when(table.getRemoteDbName()).thenReturn("DB1");
        Mockito.when(table.getRemoteName()).thenReturn("TBL1");
        Mockito.doReturn(table).when(db).getTableNullable("t1");
        catalog.dbNullableResult = db;

        ConnectorTableHandle handle = Mockito.mock(ConnectorTableHandle.class);
        Mockito.when(metadata.getTableHandle(session, "DB1", "TBL1")).thenReturn(Optional.of(handle));
        Mockito.doThrow(new DorisConnectorException("boom"))
                .when(metadata).dropTable(session, handle);

        DdlException ex = Assertions.assertThrows(DdlException.class,
                () -> dropTable("db1", "t1", false, false));
        Assertions.assertTrue(ex.getMessage().contains("boom"));
        Mockito.verify(connector, Mockito.never()).invalidateTable(Mockito.any(), Mockito.any());
    }

    @Test
    public void testDropTableRoutesViewToDropViewAndUnregisters() throws Exception {
        ExternalDatabase db = ddlDatabase();
        ExternalTable view = Mockito.mock(ExternalTable.class);
        Mockito.when(view.getName()).thenReturn("v1");
        Mockito.when(view.getRemoteDbName()).thenReturn("DB1");
        Mockito.when(view.getRemoteName()).thenReturn("V1");
        Mockito.doReturn(view).when(db).getTableNullable("v1");
        catalog.dbNullableResult = db;
        ExternalDatabase replayDb = mockExternalDatabase();
        catalog.dbForReplayResult = Optional.of(replayDb);
        Mockito.when(metadata.viewExists(session, "DB1", "V1")).thenReturn(true);

        dropTable("db1", "v1", false, false);

        Mockito.verify(metadata).dropView(session, "DB1", "V1");
        Mockito.verify(metadata, Mockito.never()).getTableHandle(Mockito.any(), Mockito.any(), Mockito.any());
        Mockito.verify(metadata, Mockito.never()).dropTable(Mockito.any(), Mockito.any());
        ArgumentCaptor<org.apache.doris.persist.DropInfo> dropInfo =
                ArgumentCaptor.forClass(org.apache.doris.persist.DropInfo.class);
        Mockito.verify(mockEditLog).logDropTable(dropInfo.capture());
        Assertions.assertEquals("db1", dropInfo.getValue().getDb(),
                "edit-log DropInfo must carry the LOCAL db name for follower replay");
        Assertions.assertEquals("v1", dropInfo.getValue().getTableName(),
                "edit-log DropInfo must carry the LOCAL view name for follower replay");
        Assertions.assertEquals("db1", catalog.lastGetDbForReplayArg);
        Mockito.verify(replayDb).unregisterTable("v1");
        Mockito.verify(connector).invalidateTable("DB1", "V1");
    }

    @Test
    public void testDropViewWrapsConnectorException() {
        ExternalDatabase db = ddlDatabase();
        ExternalTable view = Mockito.mock(ExternalTable.class);
        Mockito.when(view.getRemoteDbName()).thenReturn("DB1");
        Mockito.when(view.getRemoteName()).thenReturn("V1");
        Mockito.doReturn(view).when(db).getTableNullable("v1");
        catalog.dbNullableResult = db;
        Mockito.when(metadata.viewExists(session, "DB1", "V1")).thenReturn(true);
        Mockito.doThrow(new DorisConnectorException("boom")).when(metadata).dropView(session, "DB1", "V1");

        DdlException ex = Assertions.assertThrows(DdlException.class,
                () -> mockEnv.dropView(CATALOG_NAME, "db1", "v1", false));
        Assertions.assertTrue(ex.getMessage().contains("boom"));
        Mockito.verify(mockEditLog, Mockito.never()).logDropTable(Mockito.any());
    }

    // ==================== ALTER VIEW ... ADD/MODIFY DIALECT ====================

    private static ConnectorViewDialectChange dialectChange() {
        return new ConnectorViewDialectChange(ConnectorViewDialectChange.Operation.ADD, "doris", "SELECT 1",
                new ConnectorViewMetadata.Version("uuid-1", 2, 0, "hdfs://w/v1/metadata/00002-a.metadata.json",
                        Map.of()), "doris", "doris-5.0.0-0123abc");
    }

    @Test
    public void testAlterViewDialectRoutesByRemoteNameAndRefreshesEveryFe() throws Exception {
        // WHY: the connector names the view by its REMOTE names, and every FE must drop what it cached of the view,
        // as after the other external DDL. MUTATION: pass the local names, or skip afterExternalDdl -> red.
        PluginDrivenExternalTable view = ddlTable();
        ConnectorViewDialectChange change = dialectChange();

        view.alterViewDialect(change);

        Mockito.verify(metadata).alterViewDialect(session, "DB1", "TBL1", change);
        ArgumentCaptor<ExternalObjectLog> logCap = ArgumentCaptor.forClass(ExternalObjectLog.class);
        Mockito.verify(mockEditLog).logRefreshExternalTable(logCap.capture());
        Assertions.assertEquals("db1", logCap.getValue().getDbName());
        Assertions.assertEquals("t1", logCap.getValue().getTableName());
        Mockito.verify(mockRefreshManager).refreshTableInternal(Mockito.any(), Mockito.eq(view), Mockito.anyLong());
    }

    @Test
    public void testAlterViewDialectFailureChangesNothingHere() {
        PluginDrivenExternalTable view = ddlTable();
        ConnectorViewDialectChange change = dialectChange();
        Mockito.doThrow(new DorisConnectorException("View db1.v1 changed after the query was validated"))
                .when(metadata).alterViewDialect(session, "DB1", "TBL1", change);

        DdlException ex = Assertions.assertThrows(DdlException.class, () -> view.alterViewDialect(change));
        Assertions.assertTrue(ex.getMessage().contains("View db1.v1 changed after the query was validated"),
                ex.getMessage());
        Mockito.verify(mockEditLog, Mockito.never()).logRefreshExternalTable(Mockito.any());
        Mockito.verify(mockRefreshManager, Mockito.never())
                .refreshTableInternal(Mockito.any(), Mockito.any(), Mockito.anyLong());
    }

    // ==================== RENAME TABLE ====================
    @Test
    public void testRenameTableKeepsCanonicalExactCleanupAfterDatabaseCacheEviction() throws Exception {
        // local db1.t1 maps to remote DB1.TBL1 (name mapping enabled).
        ExternalDatabase db = ddlDatabase();
        ExternalTable table = Mockito.mock(ExternalTable.class);
        Mockito.when(table.getName()).thenReturn("t1");
        Mockito.when(table.getId()).thenReturn(TABLE_ID);
        Mockito.when(table.getRemoteDbName()).thenReturn("DB1");
        Mockito.when(table.getRemoteName()).thenReturn("TBL1");
        Mockito.doReturn(table).when(db).getTableNullable("t1");
        Mockito.when(db.canonicalLocalTableNameFromRemote("REMOTE_T2")).thenReturn("local_t2");
        catalog.dbNullableResult = db;
        ExternalDatabase replayDb = mockExternalDatabase();
        catalog.dbForReplayResult = Optional.of(replayDb);
        ConnectorTableHandle handle = Mockito.mock(ConnectorTableHandle.class);
        Mockito.when(metadata.getTableHandle(session, "DB1", "TBL1")).thenReturn(Optional.of(handle));
        Mockito.doAnswer(inv -> {
            catalog.dbForReplayResult = Optional.empty();
            return null;
        }).when(metadata).renameTable(session, handle, "REMOTE_T2");

        ddlTable().alterTable(List.of(new RenameTableOp("REMOTE_T2")));

        Mockito.verify(metadata).getTableHandle(session, "DB1", "TBL1");
        Mockito.verify(metadata).renameTable(session, handle, "REMOTE_T2");
        Assertions.assertEquals("db1", catalog.lastGetDbForReplayArg);
        Mockito.verify(replayDb, Mockito.never()).invalidateTableRename(Mockito.anyString(), Mockito.anyString());
        ArgumentCaptor<TableNameInfo> oldName = ArgumentCaptor.forClass(TableNameInfo.class);
        ArgumentCaptor<TableNameInfo> newName = ArgumentCaptor.forClass(TableNameInfo.class);
        Mockito.verify(mockConstraintManager).renameTable(oldName.capture(), newName.capture());
        Assertions.assertEquals("t1", oldName.getValue().getTbl());
        Assertions.assertEquals("local_t2", newName.getValue().getTbl());
        ArgumentCaptor<ExternalObjectLog> logCap = ArgumentCaptor.forClass(ExternalObjectLog.class);
        Mockito.verify(mockEditLog).logRefreshExternalTable(logCap.capture());
        Assertions.assertEquals("db1", logCap.getValue().getDbName());
        Assertions.assertEquals("t1", logCap.getValue().getTableName());
        Assertions.assertEquals("local_t2", logCap.getValue().getNewTableName());
        // The destination has no pre-rename mapping, so its remote name is the requested new name.
        Mockito.verify(connector).invalidateTable("DB1", "TBL1");
        Mockito.verify(connector).invalidateTable("DB1", "REMOTE_T2");
        Mockito.verify(mockMetaCacheMgr).invalidateTableRename(
                1L, DATABASE_ID, "db1", TABLE_ID, "t1",
                Util.genIdByName("test-catalog", "db1", "local_t2"), "local_t2");
    }

    @Test
    public void testRenameResolvesDestinationIdentityBeforeRemoteMutation() throws Exception {
        ExternalDatabase db = ddlDatabase();
        ExternalTable table = Mockito.mock(ExternalTable.class);
        Mockito.when(table.getRemoteDbName()).thenReturn("DB1");
        Mockito.when(table.getRemoteName()).thenReturn("TBL1");
        Mockito.doReturn(table).when(db).getTableNullable("t1");
        Mockito.when(db.canonicalLocalTableNameFromRemote("TBL2"))
                .thenThrow(new IllegalStateException("name mapping failed"));
        catalog.dbNullableResult = db;
        ConnectorTableHandle handle = Mockito.mock(ConnectorTableHandle.class);
        Mockito.when(metadata.getTableHandle(session, "DB1", "TBL1")).thenReturn(Optional.of(handle));

        Assertions.assertThrows(IllegalStateException.class,
                () -> catalog.getDbForDdl("db1").renameTable("t1", "TBL2"));

        Mockito.verify(metadata, Mockito.never()).renameTable(Mockito.any(), Mockito.any(), Mockito.anyString());
        Mockito.verify(mockEditLog, Mockito.never()).logRefreshExternalTable(Mockito.any());
    }

    @Test
    public void testRenameTableUsesStructuralSourceInvalidationAndDestinationBarrier() throws Exception {
        ExternalDatabase db = ddlDatabase();
        ExternalTable table = Mockito.mock(ExternalTable.class);
        Mockito.when(table.getName()).thenReturn("t1");
        Mockito.when(table.getId()).thenReturn(TABLE_ID);
        Mockito.when(table.getRemoteDbName()).thenReturn("DB1");
        Mockito.when(table.getRemoteName()).thenReturn("TBL1");
        Mockito.doReturn(table).when(db).getTableNullable("t1");
        catalog.dbNullableResult = db;
        ExternalDatabase cachedDb = mockExternalDatabase();
        catalog.dbForReplayResult = Optional.of(cachedDb);
        ConnectorTableHandle handle = Mockito.mock(ConnectorTableHandle.class);
        Mockito.when(metadata.getTableHandle(session, "DB1", "TBL1")).thenReturn(Optional.of(handle));

        catalog.getDbForDdl("db1").renameTable("t1", "t2");

        long destinationId = Util.genIdByName("test-catalog", "db1", "t2");
        InOrder order = Mockito.inOrder(mockEditLog, connector, cachedDb, mockMetaCacheMgr);
        order.verify(mockEditLog).logRefreshExternalTable(Mockito.any());
        order.verify(connector).invalidateTable("DB1", "TBL1");
        order.verify(connector).invalidateTable("DB1", "t2");
        order.verify(cachedDb).invalidateTableRename("t1", "t2");
        order.verify(mockMetaCacheMgr).invalidateTableRename(
                1L, DATABASE_ID, "db1", TABLE_ID, "t1", destinationId, "t2");
    }

    @Test
    public void testRenameTableMissingDbThrows() {
        catalog.dbNullableResult = null;

        Assertions.assertThrows(DdlException.class, () -> catalog.getDbForDdl("missing").renameTable("t1", "t2"));
        Mockito.verifyNoInteractions(metadata);
    }

    @Test
    public void testRenameTableMissingTableThrows() {
        ExternalDatabase db = ddlDatabase();
        Mockito.doReturn(null).when(db).getTableNullable("t1");
        catalog.dbNullableResult = db;

        Assertions.assertThrows(DdlException.class, () -> catalog.getDbForDdl("db1").renameTable("t1", "t2"));
        Mockito.verifyNoInteractions(metadata);
    }

    @Test
    public void testRenameTableWrapsConnectorExceptionAndSkipsBookkeeping() {
        ExternalDatabase db = ddlDatabase();
        ExternalTable table = Mockito.mock(ExternalTable.class);
        Mockito.when(table.getRemoteDbName()).thenReturn("DB1");
        Mockito.when(table.getRemoteName()).thenReturn("TBL1");
        Mockito.doReturn(table).when(db).getTableNullable("t1");
        catalog.dbNullableResult = db;
        ExternalDatabase replayDb = mockExternalDatabase();
        catalog.dbForReplayResult = Optional.of(replayDb);
        ConnectorTableHandle handle = Mockito.mock(ConnectorTableHandle.class);
        Mockito.when(metadata.getTableHandle(session, "DB1", "TBL1")).thenReturn(Optional.of(handle));
        Mockito.doThrow(new DorisConnectorException("boom")).when(metadata).renameTable(session, handle, "t2");

        DdlException ex = Assertions.assertThrows(DdlException.class,
                () -> catalog.getDbForDdl("db1").renameTable("t1", "t2"));
        Assertions.assertTrue(ex.getMessage().contains("boom"));
        Mockito.verify(mockEditLog, Mockito.never()).logRefreshExternalTable(Mockito.any());
        Mockito.verifyNoInteractions(mockConstraintManager);
        Mockito.verify(connector, Mockito.never()).invalidateTable(Mockito.any(), Mockito.any());
    }

    // ==================== CREATE TABLE ====================

    private CreateTableInfo createTableInfo(String dbName, String tableName) {
        CreateTableInfo info = Mockito.mock(CreateTableInfo.class);
        Mockito.when(info.getCtlName()).thenReturn(CATALOG_NAME);
        Mockito.when(info.getDbName()).thenReturn(dbName);
        Mockito.when(info.getTableName()).thenReturn(tableName);
        return info;
    }

    @Test
    public void testCreateTablePassesRemoteDbNameToConverter() throws UserException {
        // local db1 maps to remote DB1.
        ExternalDatabase db = ddlDatabase();
        Mockito.when(db.getRemoteName()).thenReturn("DB1");
        catalog.dbNullableResult = db;
        ExternalDatabase replayDb = mockExternalDatabase();
        catalog.dbForReplayResult = Optional.of(replayDb);

        try (MockedStatic<CreateTableInfoToConnectorRequestConverter> conv =
                Mockito.mockStatic(CreateTableInfoToConnectorRequestConverter.class)) {
            ConnectorCreateTableRequest req = Mockito.mock(ConnectorCreateTableRequest.class);
            conv.when(() -> CreateTableInfoToConnectorRequestConverter.convert(Mockito.any(), Mockito.any()))
                    .thenReturn(req);
            CreateTableInfo info = createTableInfo("db1", "t1");

            mockEnv.createTable(info);

            conv.verify(() -> CreateTableInfoToConnectorRequestConverter.convert(info, "DB1"));
        }
    }

    @Test
    public void testCreateTableMissingDbThrows() {
        catalog.dbNullableResult = null; // db not present
        CreateTableInfo info = createTableInfo("missing", "t1");

        Assertions.assertThrows(DdlException.class, () -> mockEnv.createTable(info));
        Mockito.verifyNoInteractions(metadata);
    }

    @Test
    public void testCreateTableInvalidatesDbCacheUsingLocalNames() throws UserException {
        // remote DB1 != local db1, so the LOCAL-name assertions below are meaningful.
        ExternalDatabase db = ddlDatabase();
        Mockito.when(db.getRemoteName()).thenReturn("DB1");
        catalog.dbNullableResult = db;
        ExternalDatabase replayDb = mockExternalDatabase();
        catalog.dbForReplayResult = Optional.of(replayDb);

        try (MockedStatic<CreateTableInfoToConnectorRequestConverter> conv =
                Mockito.mockStatic(CreateTableInfoToConnectorRequestConverter.class)) {
            ConnectorCreateTableRequest req = Mockito.mock(ConnectorCreateTableRequest.class);
            conv.when(() -> CreateTableInfoToConnectorRequestConverter.convert(Mockito.any(), Mockito.any()))
                    .thenReturn(req);
            CreateTableInfo info = createTableInfo("db1", "t1");

            mockEnv.createTable(info);

            Mockito.verify(metadata).createTable(session, req);
            ArgumentCaptor<org.apache.doris.persist.CreateTableInfo> persist =
                    ArgumentCaptor.forClass(org.apache.doris.persist.CreateTableInfo.class);
            Mockito.verify(mockEditLog).logCreateTable(persist.capture());
            Assertions.assertEquals("db1", persist.getValue().getDbName(),
                    "edit-log CreateTableInfo must carry the LOCAL db name for follower replay");
            Assertions.assertEquals("t1", persist.getValue().getTblName(),
                    "edit-log CreateTableInfo must carry the LOCAL table name for follower replay");
            Mockito.verify(mockMetaCacheMgr).invalidateTable(
                    1L, DATABASE_ID, "db1", Util.genIdByName("test-catalog", "db1", "t1"), "t1");
            Mockito.verify(connector).invalidateTable("DB1", "t1");
        }
    }

    @Test
    public void testCreateTablePersistsCanonicalLocalTableName() throws UserException {
        ExternalDatabase db = ddlDatabase();
        Mockito.when(db.getRemoteName()).thenReturn("DB1");
        Mockito.when(db.canonicalLocalTableNameFromRemote("REMOTE_T1")).thenReturn("local_t1");
        catalog.dbNullableResult = db;

        try (MockedStatic<CreateTableInfoToConnectorRequestConverter> converter =
                Mockito.mockStatic(CreateTableInfoToConnectorRequestConverter.class)) {
            ConnectorCreateTableRequest request = Mockito.mock(ConnectorCreateTableRequest.class);
            CreateTableInfo info = createTableInfo("db1", "REMOTE_T1");
            converter.when(() -> CreateTableInfoToConnectorRequestConverter.convert(info, "DB1"))
                    .thenReturn(request);

            mockEnv.createTable(info);

            Mockito.verify(db).getTableNullable("local_t1");
            ArgumentCaptor<org.apache.doris.persist.CreateTableInfo> log =
                    ArgumentCaptor.forClass(org.apache.doris.persist.CreateTableInfo.class);
            Mockito.verify(mockEditLog).logCreateTable(log.capture());
            Assertions.assertEquals("db1", log.getValue().getDbName());
            Assertions.assertEquals("local_t1", log.getValue().getTblName());
            Mockito.verify(connector).invalidateTable("DB1", "REMOTE_T1");
            Mockito.verify(mockMetaCacheMgr).invalidateTable(
                    1L, DATABASE_ID, "db1", Util.genIdByName("test-catalog", "db1", "local_t1"), "local_t1");
        }
    }

    @Test
    public void testCreateTableIfNotExistsEvictsPreexistingRowCount() throws Exception {
        ExternalDatabase db = ddlDatabase();
        catalog.dbNullableResult = db;
        catalog.dbForReplayResult = Optional.of(db);
        ConnectorTableHandle handle = Mockito.mock(ConnectorTableHandle.class);
        Mockito.when(metadata.getTableHandle(session, "DB1", "t1")).thenReturn(Optional.of(handle));
        CreateTableInfo info = createTableInfo("db1", "t1");
        Mockito.when(info.isIfNotExists()).thenReturn(true);

        long tableId = Util.genIdByName("test-catalog", "db1", "t1");
        AtomicLong rowCount = new AtomicLong(100L);
        ExternalTable table = Mockito.mock(ExternalTable.class);
        Mockito.when(table.fetchRowCountWithMetaCache(false)).thenAnswer(inv -> rowCount.get());
        ExternalMetaCacheMgr realMetaCacheMgr = new ExternalMetaCacheMgr(true);
        ExternalRowCountCache rowCountCache = new ExternalRowCountCache(
                MoreExecutors.newDirectExecutorService());
        Deencapsulation.setField(realMetaCacheMgr, "rowCountCache", rowCountCache);
        Mockito.when(mockEnv.getExtMetaCacheMgr()).thenReturn(realMetaCacheMgr);

        try (MockedStatic<StatisticsUtil> statisticsUtil = Mockito.mockStatic(StatisticsUtil.class)) {
            statisticsUtil.when(() -> StatisticsUtil.findTable(1L, DATABASE_ID, tableId)).thenReturn(table);
            Assertions.assertEquals(100L, rowCountCache.getCachedRowCount(1L, DATABASE_ID, tableId, false));

            rowCount.set(200L);
            boolean result = mockEnv.createTable(info);

            Assertions.assertTrue(result);
            Mockito.verify(metadata, Mockito.never()).createTable(Mockito.any(), Mockito.any());
            Mockito.verify(mockEditLog, Mockito.never()).logCreateTable(Mockito.any());
            Mockito.verify(connector).invalidateTable("DB1", "t1");
            Assertions.assertEquals(200L, rowCountCache.getCachedRowCount(1L, DATABASE_ID, tableId, false));
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testCreateTableAfterExternalDropIgnoresCachedReadHandle(boolean ifNotExists) throws Exception {
        ExternalDatabase db = ddlDatabase();
        Mockito.when(db.getRemoteName()).thenReturn("DB1");
        catalog.dbNullableResult = db;
        // The engine name cache has expired, but the connector still holds the previous read handle.
        ConnectorTableHandle stale = Mockito.mock(ConnectorTableHandle.class);
        Mockito.when(metadata.getTableHandle(session, "DB1", "t1")).thenReturn(Optional.of(stale));
        Mockito.doReturn(false).when(metadata).tableExists(session, "DB1", "t1");
        CreateTableInfo info = createTableInfo("db1", "t1");
        Mockito.when(info.isIfNotExists()).thenReturn(ifNotExists);
        try (MockedStatic<CreateTableInfoToConnectorRequestConverter> converter =
                Mockito.mockStatic(CreateTableInfoToConnectorRequestConverter.class)) {
            ConnectorCreateTableRequest request = Mockito.mock(ConnectorCreateTableRequest.class);
            converter.when(() -> CreateTableInfoToConnectorRequestConverter.convert(info, "DB1"))
                    .thenReturn(request);
            Assertions.assertFalse(mockEnv.createTable(info));
            Mockito.verify(metadata).createTable(session, request);
            Mockito.verify(metadata, Mockito.never()).getTableHandle(session, "DB1", "t1");
            Mockito.verify(mockEditLog).logCreateTable(Mockito.any());
        }
    }

    @Test
    void testCreateFailureCannotUseCachedHandleAsConcurrentCreateProof() throws Exception {
        ExternalDatabase db = ddlDatabase();
        Mockito.when(db.getRemoteName()).thenReturn("DB1");
        catalog.dbNullableResult = db;
        ConnectorTableHandle stale = Mockito.mock(ConnectorTableHandle.class);
        Mockito.when(metadata.getTableHandle(session, "DB1", "t1")).thenReturn(Optional.of(stale));
        Mockito.doReturn(false).when(metadata).tableExists(session, "DB1", "t1");
        CreateTableInfo info = createTableInfo("db1", "t1");
        Mockito.when(info.isIfNotExists()).thenReturn(true);
        Mockito.doThrow(new DorisConnectorException("create rejected"))
                .when(metadata).createTable(Mockito.any(), Mockito.any());
        try (MockedStatic<CreateTableInfoToConnectorRequestConverter> converter =
                Mockito.mockStatic(CreateTableInfoToConnectorRequestConverter.class)) {
            converter.when(() -> CreateTableInfoToConnectorRequestConverter.convert(info, "DB1"))
                    .thenReturn(Mockito.mock(ConnectorCreateTableRequest.class));
            DdlException error = Assertions.assertThrows(DdlException.class, () -> mockEnv.createTable(info));
            Assertions.assertTrue(error.getMessage().contains("create rejected"));
            Mockito.verify(metadata, Mockito.times(2)).tableExists(session, "DB1", "t1");
            Mockito.verify(metadata, Mockito.never()).getTableHandle(session, "DB1", "t1");
            Mockito.verify(mockEditLog, Mockito.never()).logCreateTable(Mockito.any());
        }
    }

    @Test
    public void testCreateTableIfNotExistsLosingTheCreateRaceReturnsTrueWithoutEditLog() throws Exception {
        // The existence probe and the remote create are not atomic: here the probe says ABSENT and the
        // connector then fails because a concurrent creator won the race in between.
        ExternalDatabase db = ddlDatabase();
        Mockito.when(db.getRemoteName()).thenReturn("DB1");
        catalog.dbNullableResult = db;
        ExternalDatabase replayDb = mockExternalDatabase();
        catalog.dbForReplayResult = Optional.of(replayDb);
        ConnectorTableHandle handle = Mockito.mock(ConnectorTableHandle.class);
        // absent on the pre-probe, present on the post-failure re-probe.
        Mockito.when(metadata.getTableHandle(session, "DB1", "t1"))
                .thenReturn(Optional.empty(), Optional.of(handle));
        Mockito.doThrow(new DorisConnectorException("table already exists"))
                .when(metadata).createTable(Mockito.any(), Mockito.any());
        CreateTableInfo info = createTableInfo("db1", "t1");
        Mockito.when(info.isIfNotExists()).thenReturn(true);

        boolean res = mockEnv.createTable(info);

        Assertions.assertTrue(res, "losing the create race under IF NOT EXISTS must return true");
        Mockito.verify(mockEditLog, Mockito.never()).logCreateTable(Mockito.any());
        Mockito.verify(connector).invalidateTable("DB1", "t1");
        Mockito.verify(mockMetaCacheMgr).invalidateTable(
                1L, DATABASE_ID, "db1", Util.genIdByName("test-catalog", "db1", "t1"), "t1");
    }

    @Test
    public void testCreateTableWithoutIfNotExistsLosingTheCreateRaceStillThrows() {
        // Same race, but the user did NOT write IF NOT EXISTS: the failure must surface, never be
        // laundered into a success by the re-probe.
        ExternalDatabase db = ddlDatabase();
        Mockito.when(db.getRemoteName()).thenReturn("DB1");
        catalog.dbNullableResult = db;
        ConnectorTableHandle handle = Mockito.mock(ConnectorTableHandle.class);
        Mockito.when(metadata.getTableHandle(session, "DB1", "t1"))
                .thenReturn(Optional.empty(), Optional.of(handle));
        Mockito.doThrow(new DorisConnectorException("boom"))
                .when(metadata).createTable(Mockito.any(), Mockito.any());
        CreateTableInfo info = createTableInfo("db1", "t1");
        Mockito.when(info.isIfNotExists()).thenReturn(false);

        DdlException ex = Assertions.assertThrows(DdlException.class, () -> mockEnv.createTable(info));
        Assertions.assertTrue(ex.getMessage().contains("boom"));
        Mockito.verify(mockEditLog, Mockito.never()).logCreateTable(Mockito.any());
    }

    @Test
    public void testCreateTableIfNotExistsExistingLocalTableReturnsTrue() throws Exception {
        // Remote says absent (getTableHandle empty) but the FE cache HAS it -- the local arm of the
        // legacy OR (createTableImpl:189, the case-sensitivity / stale-remote guard).
        ExternalDatabase db = ddlDatabase();
        Mockito.when(db.getRemoteName()).thenReturn("DB1");
        Mockito.doReturn(Mockito.mock(ExternalTable.class)).when(db).getTableNullable("t1");
        catalog.dbNullableResult = db;
        Mockito.when(metadata.getTableHandle(session, "DB1", "t1")).thenReturn(Optional.empty());
        CreateTableInfo info = createTableInfo("db1", "t1");
        Mockito.when(info.isIfNotExists()).thenReturn(true);

        boolean res = mockEnv.createTable(info);

        Assertions.assertTrue(res, "existing local table + IF NOT EXISTS must return true");
        Assertions.assertEquals(0, catalog.createTableValidationCount,
                "an existing IF NOT EXISTS target must remain a no-op even if new validation rules exist");
        Mockito.verify(metadata, Mockito.never()).createTable(Mockito.any(), Mockito.any());
        Mockito.verify(mockEditLog, Mockito.never()).logCreateTable(Mockito.any());
        Mockito.verify(mockMetaCacheMgr).invalidateTable(
                1L, DATABASE_ID, "db1", Util.genIdByName("test-catalog", "db1", "t1"), "t1");
    }

    @Test
    public void testCreateTablePreflightRunsBeforeRemoteLookupWithoutIfNotExists() {
        catalog.createTableValidationFailure = new DdlException("unsupported catalog configuration");
        CreateTableInfo info = createTableInfo("db1", "t1");
        Mockito.when(info.isIfNotExists()).thenReturn(false);

        DdlException ex = Assertions.assertThrows(DdlException.class, () -> mockEnv.createTable(info));

        Assertions.assertTrue(ex.getMessage().contains("unsupported catalog configuration"));
        Assertions.assertEquals(1, catalog.createTableValidationCount);
        Mockito.verifyNoInteractions(metadata);
    }

    @Test
    public void testCreateTableIfNotExistsValidatesOnlyWhenTargetIsAbsent() {
        ExternalDatabase db = ddlDatabase();
        catalog.dbNullableResult = db;
        Mockito.when(metadata.getTableHandle(session, "DB1", "t1")).thenReturn(Optional.empty());
        catalog.createTableValidationFailure = new DdlException("unsupported catalog configuration");
        CreateTableInfo info = createTableInfo("db1", "t1");
        Mockito.when(info.isIfNotExists()).thenReturn(true);

        DdlException ex = Assertions.assertThrows(DdlException.class, () -> mockEnv.createTable(info));

        Assertions.assertTrue(ex.getMessage().contains("unsupported catalog configuration"));
        Assertions.assertEquals(1, catalog.createTableValidationCount);
        Mockito.verify(metadata, Mockito.never()).createTable(Mockito.any(), Mockito.any());
    }

    @Test
    public void testCreateTableExistingRemoteTableWithoutIfNotExistsReportsErrno1050() {
        ExternalDatabase db = ddlDatabase();
        Mockito.when(db.getRemoteName()).thenReturn("DB1");
        catalog.dbNullableResult = db;
        ConnectorTableHandle handle = Mockito.mock(ConnectorTableHandle.class);
        Mockito.when(metadata.getTableHandle(session, "DB1", "t1")).thenReturn(Optional.of(handle));
        CreateTableInfo info = createTableInfo("db1", "t1");
        Mockito.when(info.isIfNotExists()).thenReturn(false);

        DdlException ex = Assertions.assertThrows(DdlException.class, () -> mockEnv.createTable(info));
        Assertions.assertEquals(ErrorCode.ERR_TABLE_EXISTS_ERROR, ex.getMysqlErrorCode(),
                "remote-existing table without IF NOT EXISTS must surface MySQL errno 1050 (legacy parity)");
        Assertions.assertTrue(ex.getMessage().contains("already exists"));
        Mockito.verify(metadata, Mockito.never()).createTable(Mockito.any(), Mockito.any());
        Mockito.verify(mockEditLog, Mockito.never()).logCreateTable(Mockito.any());
    }

    @Test
    public void testCreateTableLocalConflictWithoutIfNotExistsRejects() throws Exception {
        // A case-folded local name may conflict even when the case-sensitive remote name is absent.
        ExternalDatabase db = ddlDatabase();
        Mockito.when(db.getRemoteName()).thenReturn("DB1");
        Mockito.doReturn(Mockito.mock(ExternalTable.class)).when(db).getTableNullable("t1");
        catalog.dbNullableResult = db;
        Mockito.when(metadata.getTableHandle(session, "DB1", "t1")).thenReturn(Optional.empty());

        try (MockedStatic<CreateTableInfoToConnectorRequestConverter> conv =
                Mockito.mockStatic(CreateTableInfoToConnectorRequestConverter.class)) {
            ConnectorCreateTableRequest req = Mockito.mock(ConnectorCreateTableRequest.class);
            conv.when(() -> CreateTableInfoToConnectorRequestConverter.convert(Mockito.any(), Mockito.any()))
                    .thenReturn(req);
            CreateTableInfo info = createTableInfo("db1", "t1");
            Mockito.when(info.isIfNotExists()).thenReturn(false);

            DdlException ex = Assertions.assertThrows(DdlException.class, () -> mockEnv.createTable(info));
            Assertions.assertEquals(ErrorCode.ERR_TABLE_EXISTS_ERROR, ex.getMysqlErrorCode(),
                    "local-cache conflict without IF NOT EXISTS must surface MySQL errno 1050");
            Assertions.assertTrue(ex.getMessage().contains("already exists"));
            Mockito.verify(metadata, Mockito.never()).createTable(Mockito.any(), Mockito.any());
            Mockito.verify(mockEditLog, Mockito.never()).logCreateTable(Mockito.any());
        }
    }

    // ==================== TRUNCATE TABLE ====================

    @Test
    public void testTruncateTablePersistsCanonicalLocalNames() throws Exception {
        ExternalDatabase db = ddlDatabase();
        Mockito.when(db.getId()).thenReturn(DATABASE_ID);
        ExternalTable table = new PluginDrivenExternalTable(TABLE_ID, "t1", "TBL1", catalog, db);
        Mockito.when(db.getFullName()).thenReturn("db1");
        Mockito.doReturn(table).when(db).getTableNullable("T1");
        catalog.dbNullableResult = db;
        ConnectorTableHandle handle = Mockito.mock(ConnectorTableHandle.class);
        Mockito.when(metadata.getTableHandle(session, "DB1", "TBL1")).thenReturn(Optional.of(handle));

        mockEnv.truncateTable(new TruncateTableCommand(
                new TableNameInfo(CATALOG_NAME, "DB1", "T1"), Optional.empty(), false));

        Mockito.verify(metadata).truncateTable(session, handle, null);
        ArgumentCaptor<TruncateTableInfo> log = ArgumentCaptor.forClass(TruncateTableInfo.class);
        Mockito.verify(mockEditLog).logTruncateTable(log.capture());
        Assertions.assertEquals("db1", log.getValue().getDb());
        Assertions.assertEquals("t1", log.getValue().getTable());
        Mockito.verify(mockRefreshManager).refreshTableInternal(Mockito.eq(db), Mockito.eq(table), Mockito.anyLong());
    }

    @Test
    public void testTruncatePartitionsUsesDdlHandleAndDedicatedLog() throws Exception {
        ExternalDatabase db = ddlDatabase();
        PluginDrivenExternalTable table = new PluginDrivenExternalTable(TABLE_ID, "t1", "TBL1", catalog, db);
        Mockito.doReturn(table).when(db).getTableNullable("t1");
        catalog.dbNullableResult = db;
        ConnectorTableHandle handle = stubAlterHandle();
        List<String> partitions = Arrays.asList("p1", "p2");

        mockEnv.truncateTable(new TruncateTableCommand(new TableNameInfo(CATALOG_NAME, "db1", "t1"),
                Optional.of(new PartitionNamesInfo(false, partitions)), false));

        InOrder order = Mockito.inOrder(metadata, mockEditLog, mockRefreshManager);
        order.verify(metadata).truncateTable(session, handle, partitions);
        ArgumentCaptor<TruncateTableInfo> log = ArgumentCaptor.forClass(TruncateTableInfo.class);
        order.verify(mockEditLog).logTruncateTable(log.capture());
        Assertions.assertEquals(partitions, log.getValue().getExtPartNames());
        order.verify(mockRefreshManager).refreshTableInternal(Mockito.eq(table.getDb()), Mockito.eq(table),
                Mockito.anyLong());
        Mockito.verify(mockEditLog, Mockito.never()).logRefreshExternalTable(Mockito.any());
    }

    @Test
    public void testTruncateFailureSkipsLogAndRefresh() {
        PluginDrivenExternalTable table = ddlTable();
        ConnectorTableHandle handle = stubAlterHandle();
        Mockito.doThrow(new DorisConnectorException("truncate rejected")).when(metadata)
                .truncateTable(session, handle, null);

        DdlException error = Assertions.assertThrows(DdlException.class, () -> table.truncateTable(null));
        Assertions.assertTrue(error.getMessage().contains("truncate rejected"));
        Mockito.verifyNoInteractions(mockEditLog, mockRefreshManager);
    }

    @Test
    public void testReplayTruncateUsesNormalRefreshWhenTableObjectIsCached() {
        ExternalDatabase db = mockExternalDatabase();
        ExternalTable table = mockAlterTable();
        Mockito.doReturn(Optional.of(table)).when(db).getTableForReplay("t1");
        catalog.dbForReplayResult = Optional.of(db);
        TruncateTableInfo info = new TruncateTableInfo("test-catalog", "db1", "t1", null, 123L);

        catalog.replayTruncateTable(info);

        Mockito.verify(mockRefreshManager).refreshTableInternal(db, table, 123L);
        Mockito.verifyNoInteractions(mockMetaCacheMgr);
    }

    @Test
    public void testReplayTruncateInvalidatesByCanonicalNameWhenTableObjectIsCold() {
        ExternalDatabase db = mockExternalDatabase();
        Mockito.when(db.getRemoteName()).thenReturn("DB1");
        Mockito.doReturn(Optional.empty()).when(db).getTableForReplay("t1");
        catalog.dbForReplayResult = Optional.of(db);

        catalog.replayTruncateTable(new TruncateTableInfo("test-catalog", "db1", "t1", null, 123L));

        InOrder order = Mockito.inOrder(connector, mockMetaCacheMgr);
        order.verify(connector).invalidateDb("DB1");
        order.verify(mockMetaCacheMgr).invalidateTable(
                1L, Util.genIdByName("test-catalog", "db1"), "db1",
                Util.genIdByName("test-catalog", "db1", "t1"), "t1");
    }

    @Test
    public void testReplayTruncateInvalidatesAllConnectorCachesWhenDatabaseObjectIsCold() {
        catalog.dbForReplayResult = Optional.empty();

        catalog.replayTruncateTable(new TruncateTableInfo("test-catalog", "db1", "t1", null, 123L));

        InOrder order = Mockito.inOrder(connector, mockMetaCacheMgr);
        order.verify(connector).invalidateAll();
        order.verify(mockMetaCacheMgr).invalidateTable(
                1L, Util.genIdByName("test-catalog", "db1"), "db1",
                Util.genIdByName("test-catalog", "db1", "t1"), "t1");
    }

    // ==================== EDIT-LOG REPLAY (follower / observer propagation) ====================
    @Test
    public void testReplayDropTableInvalidatesConnectorOnFollower() {
        // local db1.t1 maps to remote DB1.TBL1; the table is still in the replay cache when the drop replays.
        ExternalDatabase replayDb = mockExternalDatabase();
        Mockito.when(replayDb.getRemoteName()).thenReturn("DB1");
        ExternalTable cached = Mockito.mock(ExternalTable.class);
        Mockito.when(cached.getRemoteName()).thenReturn("TBL1");
        Mockito.doReturn(Optional.of(cached)).when(replayDb).getTableForReplay("t1");
        catalog.dbForReplayResult = Optional.of(replayDb);

        catalog.replayDropTable("db1", "t1");

        Mockito.verify(connector).invalidateTable("DB1", "TBL1");
        Mockito.verify(replayDb).unregisterTable("t1");
    }

    @Test
    public void testReplayDropTableDoesNotInitializeColdDatabase() {
        ExternalDatabase replayDb = mockExternalDatabase();
        Mockito.when(replayDb.isInitialized()).thenReturn(false);
        Mockito.doReturn(Optional.empty()).when(replayDb).getTableForReplay("t1");
        catalog.dbForReplayResult = Optional.of(replayDb);

        catalog.replayDropTable("db1", "t1");

        Mockito.verify(replayDb, Mockito.never()).unregisterTable(Mockito.anyString());
        verifyDeterministicTableInvalidation("db1", "t1");
    }

    @Test
    public void testReplayDropTableInvalidatesDatabaseConnectorCacheWhenTableObjectIsCold() {
        ExternalDatabase replayDb = mockExternalDatabase();
        Mockito.when(replayDb.getRemoteName()).thenReturn("DB1");
        Mockito.doReturn(Optional.empty()).when(replayDb).getTableForReplay("t1");
        catalog.dbForReplayResult = Optional.of(replayDb);

        catalog.replayDropTable("db1", "t1");

        Mockito.verify(connector).invalidateDb("DB1");
        Mockito.verify(replayDb).unregisterTable("t1");
    }

    @Test
    public void testReplayDropTableInvalidatesAllConnectorCachesWhenDatabaseObjectIsCold() {
        catalog.dbForReplayResult = Optional.empty();

        catalog.replayDropTable("db1", "t1");

        Mockito.verify(connector).invalidateAll();
        verifyDeterministicTableInvalidation("db1", "t1");
    }

    @Test
    public void testReplayDropTableUninitializedCatalogSkipsInvalidate() {
        // Replay must not initialize a catalog solely to invalidate connector state.
        catalog.setInitializedForTest(false);
        catalog.dbForReplayResult = Optional.empty();

        catalog.replayDropTable("db1", "t1");

        Mockito.verifyNoInteractions(connector);
        verifyDeterministicTableInvalidation("db1", "t1");
    }

    @Test
    public void testReplayDropDbInvalidatesConnectorOnFollower() {
        ExternalDatabase replayDb = mockExternalDatabase();
        Mockito.when(replayDb.getRemoteName()).thenReturn("DB1");
        catalog.dbForReplayResult = Optional.of(replayDb);

        catalog.replayDropDb("db1");

        Mockito.verify(connector).invalidateDb("DB1");
        Assertions.assertEquals("db1", catalog.unregisteredDb);
        verifyDeterministicDatabaseInvalidation("db1");
    }

    @Test
    public void testReplayDropDbInvalidatesAllWhenDatabaseObjectIsCold() {
        catalog.dbForReplayResult = Optional.empty();

        catalog.replayDropDb("db1");

        Mockito.verify(connector).invalidateAll();
        Assertions.assertEquals("db1", catalog.unregisteredDb);
        verifyDeterministicDatabaseInvalidation("db1");
    }

    @Test
    public void testReplayCreateTableInvalidatesConnectorOnFollower() {
        ExternalDatabase replayDb = mockExternalDatabase();
        Mockito.when(replayDb.getRemoteName()).thenReturn("DB1");
        catalog.dbForReplayResult = Optional.of(replayDb);

        catalog.replayCreateTable("db1", "t1");

        Mockito.verify(connector).invalidateDb("DB1");
        verifyDeterministicTableInvalidation("db1", "t1");
    }

    @Test
    public void testReplayCreateTableInvalidatesAllWhenDatabaseObjectIsCold() {
        catalog.dbForReplayResult = Optional.empty();

        catalog.replayCreateTable("db1", "t1");

        Mockito.verify(connector).invalidateAll();
        verifyDeterministicTableInvalidation("db1", "t1");
    }

    @Test
    public void testReplayCreateDbInvalidatesDatabaseCaches() {
        catalog.replayCreateDb("db1");

        Assertions.assertEquals(1, catalog.resetMetaCacheNamesCount);
        Mockito.verify(connector).invalidateAll();
        verifyDeterministicDatabaseInvalidation("db1");
    }

    // ==================== COLUMN EVOLUTION ====================

    @Test
    public void testAddColumnRoutesConvertsAndLogsRefresh() throws Exception {
        PluginDrivenExternalTable table = ddlTable();
        ConnectorTableHandle handle = stubAlterHandle();

        table.alterTable(List.of(addColumn(ColumnPath.of("age"), ColumnPosition.FIRST)));

        ArgumentCaptor<ConnectorColumn> colCap = ArgumentCaptor.forClass(ConnectorColumn.class);
        ArgumentCaptor<ConnectorColumnPosition> posCap = ArgumentCaptor.forClass(ConnectorColumnPosition.class);
        Mockito.verify(metadata).addColumn(Mockito.eq(session), Mockito.eq(handle),
                colCap.capture(), posCap.capture());
        Assertions.assertEquals("age", colCap.getValue().getName());
        Assertions.assertTrue(posCap.getValue().isFirst());
        ArgumentCaptor<ExternalObjectLog> logCap = ArgumentCaptor.forClass(ExternalObjectLog.class);
        Mockito.verify(mockEditLog).logRefreshExternalTable(logCap.capture());
        Assertions.assertEquals("db1", logCap.getValue().getDbName());
        Assertions.assertEquals("t1", logCap.getValue().getTableName());
    }

    @Test
    public void testAddColumnsRoutesConvertedList() throws Exception {
        PluginDrivenExternalTable table = ddlTable();
        ConnectorTableHandle handle = stubAlterHandle();

        table.alterTable(List.of(new AddColumnsOp(null, null,
                List.of(nullableIntColumn("a"), nullableIntColumn("b")))));

        ArgumentCaptor<java.util.List<ConnectorColumn>> cap = ArgumentCaptor.forClass(java.util.List.class);
        Mockito.verify(metadata).addColumns(Mockito.eq(session), Mockito.eq(handle), cap.capture());
        Assertions.assertEquals(2, cap.getValue().size());
        Assertions.assertEquals("a", cap.getValue().get(0).getName());
        Assertions.assertEquals("b", cap.getValue().get(1).getName());
    }

    @Test
    public void testDropColumnRoutes() throws Exception {
        PluginDrivenExternalTable table = ddlTable();
        ConnectorTableHandle handle = stubAlterHandle();

        table.alterTable(List.of(new DropColumnOp("age", null, null)));

        Mockito.verify(metadata).dropColumn(session, handle, "age");
        Mockito.verify(mockEditLog).logRefreshExternalTable(Mockito.any());
    }

    @Test
    public void testRenameColumnRoutes() throws Exception {
        PluginDrivenExternalTable table = ddlTable();
        ConnectorTableHandle handle = stubAlterHandle();

        table.alterTable(List.of(new RenameColumnOp("old", "new")));

        Mockito.verify(metadata).renameColumn(session, handle, "old", "new");
    }

    @Test
    public void testModifyColumnRoutesWithAfterPosition() throws Exception {
        PluginDrivenExternalTable table = ddlTable();
        ConnectorTableHandle handle = stubAlterHandle();

        table.alterTable(List.of(modifyColumn(ColumnPath.of("age"), new ColumnPosition("id"))));

        ArgumentCaptor<ConnectorColumnPosition> posCap = ArgumentCaptor.forClass(ConnectorColumnPosition.class);
        Mockito.verify(metadata).modifyColumn(Mockito.eq(session), Mockito.eq(handle),
                Mockito.any(ConnectorColumn.class), posCap.capture());
        Assertions.assertFalse(posCap.getValue().isFirst());
        Assertions.assertEquals("id", posCap.getValue().getAfterColumn());
    }

    @Test
    public void testReorderColumnsRoutes() throws Exception {
        PluginDrivenExternalTable table = ddlTable();
        ConnectorTableHandle handle = stubAlterHandle();

        table.alterTable(List.of(new ReorderColumnsOp(List.of("b", "a"), null, null)));

        Mockito.verify(metadata).reorderColumns(session, handle, Arrays.asList("b", "a"));
    }

    @Test
    public void testColumnOpNullPositionConvertedToNull() throws Exception {
        PluginDrivenExternalTable table = ddlTable();
        stubAlterHandle();

        table.alterTable(List.of(addColumn(ColumnPath.of("age"), null)));

        ArgumentCaptor<ConnectorColumnPosition> posCap = ArgumentCaptor.forClass(ConnectorColumnPosition.class);
        Mockito.verify(metadata).addColumn(Mockito.any(), Mockito.any(),
                Mockito.any(ConnectorColumn.class), posCap.capture());
        Assertions.assertNull(posCap.getValue());
    }

    @Test
    public void testColumnOpRefreshesTableCacheViaRefreshManager() throws Exception {
        PluginDrivenExternalTable table = ddlTable();
        stubAlterHandle();
        ExternalDatabase replayDb = mockExternalDatabase();
        ExternalTable cached = Mockito.mock(ExternalTable.class);
        Mockito.doReturn(replayDb).when(cached).getDb();
        Mockito.doReturn(Optional.of(cached)).when(replayDb).getTableForReplay("t1");
        catalog.dbForReplayResult = Optional.of(replayDb);

        table.alterTable(List.of(new DropColumnOp("age", null, null)));

        Assertions.assertEquals("db1", catalog.lastGetDbForReplayArg);
        Mockito.verify(replayDb).getTableForReplay("t1");
        Mockito.verify(mockRefreshManager)
                .refreshTableInternal(Mockito.eq(replayDb), Mockito.eq(cached), Mockito.anyLong());
    }

    @Test
    public void testColumnOpRefreshesTransientTableWhenSharedCacheIsCold() throws Exception {
        PluginDrivenExternalTable transientTable = ddlTable();
        stubAlterHandle();

        transientTable.alterTable(List.of(new DropColumnOp("age", null, null)));

        Assertions.assertEquals("db1", catalog.lastGetDbForReplayArg);
        Mockito.verify(mockRefreshManager).refreshTableInternal(
                Mockito.eq(transientTable.getDb()), Mockito.eq(transientTable), Mockito.anyLong());
    }

    @Test
    public void testColumnOpHandleAbsentThrows() {
        PluginDrivenExternalTable table = ddlTable();
        Mockito.when(metadata.getTableHandle(session, "DB1", "TBL1")).thenReturn(Optional.empty());

        DdlException ex = Assertions.assertThrows(DdlException.class,
                () -> table.alterTable(List.of(new DropColumnOp("age", null, null))));
        Assertions.assertTrue(ex.getMessage().contains("Failed to get table: 't1' in database: db1"));
        Mockito.verify(metadata, Mockito.never()).dropColumn(Mockito.any(), Mockito.any(), Mockito.any());
        Mockito.verifyNoInteractions(mockEditLog, mockRefreshManager);
    }

    @Test
    public void testColumnOpWrapsConnectorException() {
        PluginDrivenExternalTable table = ddlTable();
        ConnectorTableHandle handle = stubAlterHandle();
        DorisConnectorException failure = new DorisConnectorException("boom");
        Mockito.doThrow(failure).when(metadata).dropColumn(session, handle, "age");

        DdlException ex = Assertions.assertThrows(DdlException.class,
                () -> table.alterTable(List.of(new DropColumnOp("age", null, null))));
        Assertions.assertTrue(ex.getMessage().contains("boom"));
        Assertions.assertSame(failure, ex.getCause());
        Mockito.verifyNoInteractions(mockEditLog, mockRefreshManager);
    }

    @Test
    public void testNestedColumnChangesUseFullPathAndDdlHandle() throws Exception {
        PluginDrivenExternalTable table = new PluginDrivenMvccExternalTable(
                TABLE_ID, "t1", "TBL1", catalog, mockExternalDatabase());
        ConnectorTableHandle handle = stubAlterHandle();
        ColumnPath path = ColumnPath.of(Arrays.asList("profile", "address", "zip"));
        ConnectorColumnPath expected = ConnectorColumnPath.of(path.getParts());

        table.alterTable(List.of(addColumn(path, ColumnPosition.FIRST)));
        table.alterTable(List.of(modifyColumn(path, null)));
        table.alterTable(List.of(new RenameColumnOp(path, "postal_code")));
        table.alterTable(List.of(new DropColumnOp(ColumnPath.fromDotName("profile.address.postal_code"), null, null)));

        InOrder order = Mockito.inOrder(metadata, mockEditLog, mockRefreshManager);
        order.verify(metadata).addNestedColumn(Mockito.eq(session), Mockito.eq(handle), Mockito.eq(expected),
                Mockito.argThat(column -> column.getName().equals("zip")), Mockito.eq(ConnectorColumnPosition.FIRST));
        order.verify(mockEditLog).logRefreshExternalTable(Mockito.any());
        order.verify(mockRefreshManager).refreshTableInternal(Mockito.eq(table.getDb()), Mockito.eq(table),
                Mockito.anyLong());
        order.verify(metadata).modifyNestedColumn(Mockito.eq(session), Mockito.eq(handle), Mockito.eq(expected),
                Mockito.argThat(column -> column.getName().equals("zip")), Mockito.isNull());
        order.verify(metadata).renameNestedColumn(session, handle, expected, "postal_code");
        order.verify(metadata).dropNestedColumn(session, handle,
                ConnectorColumnPath.of(Arrays.asList("profile", "address", "postal_code")));
        Mockito.verify(mockEditLog, Mockito.times(4)).logRefreshExternalTable(Mockito.any());
        Mockito.verify(mockRefreshManager, Mockito.times(4)).refreshTableInternal(
                Mockito.eq(table.getDb()), Mockito.eq(table), Mockito.anyLong());
    }

    @ParameterizedTest
    @ValueSource(strings = {"age", "profile.age"})
    public void testColumnCommentUsesPathForTopLevelAndNestedFields(String name) throws Exception {
        PluginDrivenExternalTable table = ddlTable();
        ConnectorTableHandle handle = stubAlterHandle();
        ColumnPath path = ColumnPath.fromDotName(name);

        table.alterTable(List.of(new ModifyColumnCommentOp(path, "updated")));

        Mockito.verify(metadata).modifyColumnComment(session, handle,
                ConnectorColumnPath.of(path.getParts()), "updated");
        Mockito.verify(mockEditLog).logRefreshExternalTable(Mockito.any());
    }

    @Test
    public void testCreateOrReplaceBranchRoutesConvertsAndRefreshes() throws Exception {
        PluginDrivenExternalTable table = ddlTable();
        ConnectorTableHandle handle = stubAlterHandle();

        CreateOrReplaceBranchOp branch = new CreateOrReplaceBranchOp("b1", true, false, true,
                new BranchOptions(Optional.of(42L), Optional.of(86400000L),
                        Optional.of(5), Optional.of(172800000L)));
        table.alterTable(List.of(branch));

        ArgumentCaptor<BranchChange> cap = ArgumentCaptor.forClass(BranchChange.class);
        Mockito.verify(metadata).createOrReplaceBranch(Mockito.eq(session), Mockito.eq(handle), cap.capture());
        BranchChange b = cap.getValue();
        Assertions.assertEquals("b1", b.getName());
        Assertions.assertTrue(b.isCreate());
        Assertions.assertFalse(b.isReplace());
        Assertions.assertTrue(b.isIfNotExists());
        Assertions.assertEquals(42L, b.getSnapshotId().longValue());
        Assertions.assertEquals(86400000L, b.getMaxRefAgeMs().longValue());
        Assertions.assertEquals(5, b.getMinSnapshotsToKeep().intValue());
        Assertions.assertEquals(172800000L, b.getMaxSnapshotAgeMs().longValue());
        ArgumentCaptor<ExternalObjectLog> logCap = ArgumentCaptor.forClass(ExternalObjectLog.class);
        Mockito.verify(mockEditLog).logRefreshExternalTable(logCap.capture());
        Assertions.assertEquals("db1", logCap.getValue().getDbName());
        Assertions.assertEquals("t1", logCap.getValue().getTableName());
    }

    @Test
    public void testCreateOrReplaceBranchEmptyOptionsConvertToNulls() throws Exception {
        PluginDrivenExternalTable table = ddlTable();
        ConnectorTableHandle handle = stubAlterHandle();

        table.alterTable(List.of(new CreateOrReplaceBranchOp("b1", true, false, false,
                BranchOptions.EMPTY)));

        ArgumentCaptor<BranchChange> cap = ArgumentCaptor.forClass(BranchChange.class);
        Mockito.verify(metadata).createOrReplaceBranch(Mockito.eq(session), Mockito.eq(handle), cap.capture());
        BranchChange b = cap.getValue();
        // An absent SQL option must become a null carrier field (== "leave the snapshot/retention untouched").
        Assertions.assertNull(b.getSnapshotId());
        Assertions.assertNull(b.getMaxSnapshotAgeMs());
        Assertions.assertNull(b.getMinSnapshotsToKeep());
        Assertions.assertNull(b.getMaxRefAgeMs());
    }

    @Test
    public void testCreateOrReplaceBranchWrapsConnectorException() {
        PluginDrivenExternalTable table = ddlTable();
        ConnectorTableHandle handle = stubAlterHandle();
        Mockito.doThrow(new DorisConnectorException("boom"))
                .when(metadata).createOrReplaceBranch(Mockito.eq(session), Mockito.eq(handle), Mockito.any());

        DdlException ex = Assertions.assertThrows(DdlException.class, () -> table.alterTable(List.of(
                new CreateOrReplaceBranchOp("b1", true, false, false, BranchOptions.EMPTY))));
        Assertions.assertTrue(ex.getMessage().contains("boom"));
        Mockito.verifyNoInteractions(mockEditLog, mockRefreshManager);
    }

    @Test
    public void testCreateOrReplaceTagRoutesConvertsAndRefreshes() throws Exception {
        PluginDrivenExternalTable table = ddlTable();
        ConnectorTableHandle handle = stubAlterHandle();

        table.alterTable(List.of(new CreateOrReplaceTagOp("v1", false, true, false,
                new TagOptions(Optional.of(9L), Optional.of(99000L)))));

        ArgumentCaptor<TagChange> cap = ArgumentCaptor.forClass(TagChange.class);
        Mockito.verify(metadata).createOrReplaceTag(Mockito.eq(session), Mockito.eq(handle), cap.capture());
        TagChange t = cap.getValue();
        Assertions.assertEquals("v1", t.getName());
        Assertions.assertFalse(t.isCreate());
        Assertions.assertTrue(t.isReplace());
        Assertions.assertEquals(9L, t.getSnapshotId().longValue());
        Assertions.assertEquals(99000L, t.getMaxRefAgeMs().longValue());
        Mockito.verify(mockEditLog).logRefreshExternalTable(Mockito.any());
    }

    @Test
    public void testDropBranchRoutesConvertsAndRefreshes() throws Exception {
        PluginDrivenExternalTable table = ddlTable();
        ConnectorTableHandle handle = stubAlterHandle();

        table.alterTable(List.of(new DropBranchOp("b1", true)));

        ArgumentCaptor<DropRefChange> cap = ArgumentCaptor.forClass(DropRefChange.class);
        Mockito.verify(metadata).dropBranch(Mockito.eq(session), Mockito.eq(handle), cap.capture());
        Assertions.assertEquals("b1", cap.getValue().getName());
        Assertions.assertTrue(cap.getValue().isIfExists());
        Mockito.verify(mockEditLog).logRefreshExternalTable(Mockito.any());
    }

    @Test
    public void testDropTagRoutesConvertsAndRefreshes() throws Exception {
        PluginDrivenExternalTable table = ddlTable();
        ConnectorTableHandle handle = stubAlterHandle();

        table.alterTable(List.of(new DropTagOp("v1", false)));

        ArgumentCaptor<DropRefChange> cap = ArgumentCaptor.forClass(DropRefChange.class);
        Mockito.verify(metadata).dropTag(Mockito.eq(session), Mockito.eq(handle), cap.capture());
        Assertions.assertEquals("v1", cap.getValue().getName());
        Assertions.assertFalse(cap.getValue().isIfExists());
        Mockito.verify(mockEditLog).logRefreshExternalTable(Mockito.any());
    }

    @Test
    public void testBranchTagHandleAbsentThrows() {
        PluginDrivenExternalTable table = ddlTable();
        Mockito.when(metadata.getTableHandle(session, "DB1", "TBL1")).thenReturn(Optional.empty());

        Assertions.assertThrows(DdlException.class,
                () -> table.alterTable(List.of(new DropTagOp("v1", false))));
        Mockito.verify(metadata, Mockito.never())
                .dropTag(Mockito.any(), Mockito.any(), Mockito.any());
    }

    @Test
    public void testAddPartitionFieldRoutesConvertsAndRefreshes() throws Exception {
        PluginDrivenExternalTable table = ddlTable();
        ConnectorTableHandle handle = stubAlterHandle();

        table.alterTable(List.of(new AddPartitionFieldOp("bucket", 8, "id", "id_b")));

        ArgumentCaptor<PartitionFieldChange> cap = ArgumentCaptor.forClass(PartitionFieldChange.class);
        Mockito.verify(metadata).addPartitionField(Mockito.eq(session), Mockito.eq(handle), cap.capture());
        PartitionFieldChange c = cap.getValue();
        Assertions.assertEquals("bucket", c.getTransformName());
        Assertions.assertEquals(8, c.getTransformArg().intValue());
        Assertions.assertEquals("id", c.getColumnName());
        Assertions.assertEquals("id_b", c.getPartitionFieldName());
        Assertions.assertNull(c.getOldColumnName());
        ArgumentCaptor<ExternalObjectLog> logCap = ArgumentCaptor.forClass(ExternalObjectLog.class);
        Mockito.verify(mockEditLog).logRefreshExternalTable(logCap.capture());
        Assertions.assertEquals("db1", logCap.getValue().getDbName());
        Assertions.assertEquals("t1", logCap.getValue().getTableName());
    }

    @Test
    public void testDropPartitionFieldRoutesByName() throws Exception {
        PluginDrivenExternalTable table = ddlTable();
        ConnectorTableHandle handle = stubAlterHandle();

        table.alterTable(List.of(new DropPartitionFieldOp("p_id")));

        ArgumentCaptor<PartitionFieldChange> cap = ArgumentCaptor.forClass(PartitionFieldChange.class);
        Mockito.verify(metadata).dropPartitionField(Mockito.eq(session), Mockito.eq(handle), cap.capture());
        Assertions.assertEquals("p_id", cap.getValue().getPartitionFieldName());
        Assertions.assertNull(cap.getValue().getColumnName());
        Mockito.verify(mockEditLog).logRefreshExternalTable(Mockito.any());
    }

    @Test
    public void testReplacePartitionFieldRoutesMapsOldAndNew() throws Exception {
        PluginDrivenExternalTable table = ddlTable();
        ConnectorTableHandle handle = stubAlterHandle();

        table.alterTable(List.of(
                new ReplacePartitionFieldOp("p", null, null, null, "bucket", 4, "id", "p2")));

        ArgumentCaptor<PartitionFieldChange> cap = ArgumentCaptor.forClass(PartitionFieldChange.class);
        Mockito.verify(metadata).replacePartitionField(Mockito.eq(session), Mockito.eq(handle), cap.capture());
        PartitionFieldChange c = cap.getValue();
        Assertions.assertEquals("bucket", c.getTransformName());
        Assertions.assertEquals(4, c.getTransformArg().intValue());
        Assertions.assertEquals("id", c.getColumnName());
        Assertions.assertEquals("p2", c.getPartitionFieldName());
        Assertions.assertEquals("p", c.getOldPartitionFieldName());
        Mockito.verify(mockEditLog).logRefreshExternalTable(Mockito.any());
    }

    @Test
    public void testPartitionFieldWrapsConnectorException() {
        PluginDrivenExternalTable table = ddlTable();
        ConnectorTableHandle handle = stubAlterHandle();
        Mockito.doThrow(new DorisConnectorException("boom"))
                .when(metadata).addPartitionField(Mockito.eq(session), Mockito.eq(handle), Mockito.any());

        DdlException ex = Assertions.assertThrows(DdlException.class, () -> table.alterTable(List.of(
                new AddPartitionFieldOp(null, null, "id", null))));
        Assertions.assertTrue(ex.getMessage().contains("boom"));
        Mockito.verifyNoInteractions(mockEditLog, mockRefreshManager);
    }

    @Test
    public void testPartitionFieldHandleAbsentThrows() {
        PluginDrivenExternalTable table = ddlTable();
        Mockito.when(metadata.getTableHandle(session, "DB1", "TBL1")).thenReturn(Optional.empty());

        Assertions.assertThrows(DdlException.class,
                () -> table.alterTable(List.of(new AddPartitionFieldOp(null, null, "id", null))));
        Mockito.verify(metadata, Mockito.never())
                .addPartitionField(Mockito.any(), Mockito.any(), Mockito.any());
    }

    // ==================== SET TABLE PROPERTIES ====================

    @Test
    public void testUpdateTablePropertiesRoutesWholeMapAndRefreshes() throws Exception {
        PluginDrivenExternalTable table = ddlTable();
        ConnectorTableHandle handle = stubAlterHandle();
        Map<String, String> properties = new HashMap<>();
        properties.put("snapshot.num-retained.min", "2");
        properties.put("snapshot.num-retained.max", "5");

        table.alterTable(List.of(new ModifyTablePropertiesOp(properties)));

        // One connector call carries every property, so the connector can commit them as one change.
        InOrder order = Mockito.inOrder(metadata, mockEditLog, mockRefreshManager);
        order.verify(metadata).setTableProperties(session, handle, properties);
        ArgumentCaptor<ExternalObjectLog> logCap = ArgumentCaptor.forClass(ExternalObjectLog.class);
        order.verify(mockEditLog).logRefreshExternalTable(logCap.capture());
        Assertions.assertEquals("db1", logCap.getValue().getDbName());
        Assertions.assertEquals("t1", logCap.getValue().getTableName());
        order.verify(mockRefreshManager).refreshTableInternal(
                Mockito.eq(table.getDb()), Mockito.eq(table), Mockito.anyLong());
    }

    @Test
    public void testUpdateTablePropertiesFailureSkipsRefresh() {
        PluginDrivenExternalTable table = ddlTable();
        ConnectorTableHandle handle = stubAlterHandle();
        Mockito.doThrow(new DorisConnectorException("Cannot downgrade v2 table to v1"))
                .when(metadata).setTableProperties(Mockito.eq(session), Mockito.eq(handle), Mockito.any());

        DdlException ex = Assertions.assertThrows(DdlException.class,
                () -> table.alterTable(List.of(new ModifyTablePropertiesOp(
                        Collections.singletonMap("format-version", "1")))));
        Assertions.assertTrue(ex.getMessage().contains("Cannot downgrade"));
        // A rejected update changed nothing remotely: no refresh editlog, no cache refresh.
        Mockito.verify(mockEditLog, Mockito.never()).logRefreshExternalTable(Mockito.any());
        Mockito.verify(mockRefreshManager, Mockito.never())
                .refreshTableInternal(Mockito.any(), Mockito.any(), Mockito.anyLong());
    }

    @Test
    public void testUpdateTablePropertiesHandleAbsentThrows() {
        PluginDrivenExternalTable table = ddlTable();
        Mockito.when(metadata.getTableHandle(session, "DB1", "TBL1")).thenReturn(Optional.empty());

        Assertions.assertThrows(DdlException.class,
                () -> table.alterTable(List.of(new ModifyTablePropertiesOp(
                        Collections.singletonMap("snapshot.num-retained.max", "5")))));
        Mockito.verify(metadata, Mockito.never())
                .setTableProperties(Mockito.any(), Mockito.any(), Mockito.any());
    }

    @Test
    public void testAlterBorrowsStatementMetadataUntilStatementEnd() throws Exception {
        ConnectorStatementScopeImpl scope = new ConnectorStatementScopeImpl();
        Mockito.when(session.getStatementScope()).thenReturn(scope);
        PluginDrivenExternalTable table = ddlTable();
        stubAlterHandle();

        table.alterTable(List.of(new DropColumnOp("a", null, null), new DropColumnOp("b", null, null)));

        Mockito.verify(connector).getMetadata(session);
        Mockito.verify(metadata, Mockito.never()).close();
        scope.closeAll();
        Mockito.verify(metadata).close();
    }

    @Test
    public void testAlterStopsAfterFirstRejectedClause() {
        PluginDrivenExternalTable table = ddlTable();
        ConnectorTableHandle first = Mockito.mock(ConnectorTableHandle.class);
        ConnectorTableHandle second = Mockito.mock(ConnectorTableHandle.class);
        Mockito.doReturn(Optional.of(first), Optional.of(second))
                .when(metadata).getTableHandleForDdl(session, "DB1", "TBL1");
        Mockito.doThrow(new DorisConnectorException("rejected")).when(metadata).dropColumn(session, second, "b");

        DdlException failure = Assertions.assertThrows(DdlException.class, () -> table.alterTable(List.of(
                new DropColumnOp("a", null, null), new DropColumnOp("b", null, null),
                new DropColumnOp("c", null, null))));

        Assertions.assertTrue(failure.getMessage().contains("rejected"));
        InOrder order = Mockito.inOrder(metadata, mockEditLog, mockRefreshManager);
        order.verify(metadata).dropColumn(session, first, "a");
        order.verify(mockEditLog).logRefreshExternalTable(Mockito.any());
        order.verify(mockRefreshManager).refreshTableInternal(Mockito.eq(table.getDb()), Mockito.eq(table),
                Mockito.anyLong());
        order.verify(metadata).getTableHandleForDdl(session, "DB1", "TBL1");
        order.verify(metadata).dropColumn(session, second, "b");
        order.verifyNoMoreInteractions();
    }

    @Test
    public void testAutoAnalyzePolicyStaysLocal() throws Exception {
        PluginDrivenExternalTable table = ddlTable();
        Map<String, String> enable = Map.of("auto_analyze_policy", "enable");
        Map<String, String> reset = Map.of("auto_analyze_policy", "base_on_catalog");

        table.alterTable(List.of(new ModifyTablePropertiesOp(enable)));
        Assertions.assertEquals("enable", catalog.getTableAutoAnalyzePolicy().get(Pair.of("db1", "t1")));
        table.alterTable(List.of(new ModifyTablePropertiesOp(reset)));
        Assertions.assertTrue(catalog.getTableAutoAnalyzePolicy().isEmpty());

        ArgumentCaptor<ModifyTablePropertyOperationLog> logs =
                ArgumentCaptor.forClass(ModifyTablePropertyOperationLog.class);
        Mockito.verify(mockEditLog, Mockito.times(2)).logModifyTableProperties(logs.capture());
        Assertions.assertEquals(enable, logs.getAllValues().get(0).getProperties());
        Assertions.assertEquals(reset, logs.getValue().getProperties());
        Mockito.verifyNoInteractions(metadata, mockRefreshManager);
    }

    private static AddColumnOp addColumn(ColumnPath path, ColumnPosition position) {
        AddColumnOp op = new AddColumnOp(null, path, position, null, null);
        op.setColumn(nullableIntColumn(path.getLeafName()));
        return op;
    }

    private static ModifyColumnOp modifyColumn(ColumnPath path, ColumnPosition position) {
        ModifyColumnOp op = new ModifyColumnOp(null, path, position, null, null);
        op.setColumn(nullableIntColumn(path.getLeafName()));
        return op;
    }

    // ==================== helpers ====================

    /** A mock external table whose LOCAL names are db1.t1 and REMOTE names DB1.TBL1 (name mapping enabled). */
    private ExternalTable mockAlterTable() {
        ExternalTable table = Mockito.mock(ExternalTable.class);
        Mockito.when(table.getId()).thenReturn(TABLE_ID);
        Mockito.when(table.getDbName()).thenReturn("db1");
        Mockito.when(table.getName()).thenReturn("t1");
        Mockito.when(table.getRemoteDbName()).thenReturn("DB1");
        Mockito.when(table.getRemoteName()).thenReturn("TBL1");
        ExternalDatabase db = mockExternalDatabase();
        Mockito.doReturn(db).when(table).getDb();
        return table;
    }

    private PluginDrivenExternalTable ddlTable() {
        return new PluginDrivenExternalTable(TABLE_ID, "t1", "TBL1", catalog, mockExternalDatabase());
    }

    /** Only the DDL lookup by remote names returns a handle. */
    private ConnectorTableHandle stubAlterHandle() {
        ConnectorTableHandle handle = Mockito.mock(ConnectorTableHandle.class);
        Mockito.doReturn(Optional.of(handle)).when(metadata).getTableHandleForDdl(session, "DB1", "TBL1");
        return handle;
    }

    /** A nullable INT Doris column (iceberg add/modify reject non-nullable adds). */
    private void verifyDeterministicDatabaseInvalidation(String dbName) {
        Mockito.verify(mockMetaCacheMgr).invalidateDb(
                1L, Util.genIdByName("test-catalog", dbName), dbName);
    }

    private void verifyDeterministicTableInvalidation(String dbName, String tableName) {
        Mockito.verify(mockMetaCacheMgr).invalidateTable(
                1L, Util.genIdByName("test-catalog", dbName), dbName,
                Util.genIdByName("test-catalog", dbName, tableName), tableName);
    }

    private static Column nullableIntColumn(String name) {
        return new Column(name, Type.INT, false, null, true, null, "");
    }

    private PluginDrivenExternalDatabase ddlDatabase() {
        PluginDrivenExternalDatabase db = Mockito.spy(
                new PluginDrivenExternalDatabase(catalog, DATABASE_ID, "db1", "DB1"));
        Mockito.doReturn(null).when(db).getTableNullable(Mockito.anyString());
        Mockito.doAnswer(inv -> inv.getArgument(0)).when(db).canonicalLocalTableNameFromRemote(Mockito.anyString());
        return db;
    }

    private ExternalDatabase mockExternalDatabase() {
        ExternalDatabase db = Mockito.mock(ExternalDatabase.class);
        Mockito.when(db.getFullName()).thenReturn("db1");
        Mockito.when(db.getRemoteName()).thenReturn("DB1");
        Mockito.when(db.getId()).thenReturn(DATABASE_ID);
        Mockito.when(db.isInitialized()).thenReturn(true);
        Mockito.when(db.canonicalLocalTableNameFromRemote(Mockito.anyString()))
                .thenAnswer(inv -> inv.getArgument(0));
        return db;
    }

    /**
     * Testable subclass: injects a mock connector, neutralizes init machinery, and
     * makes the FE-cache hooks observable so DDL routing + cache invalidation can be
     * asserted without a full Doris environment.
     */
    private static class TestablePluginCatalog extends PluginDrivenExternalCatalog {
        ConnectorSession sessionMock;
        ExternalDatabase dbNullableResult;
        Optional<ExternalDatabase> dbForReplayResult = Optional.empty();
        int resetMetaCacheNamesCount;
        String unregisteredDb;
        String lastGetDbForReplayArg;
        int createTableValidationCount;
        DdlException createTableValidationFailure;

        TestablePluginCatalog(Connector initial) {
            super(1L, "test-catalog", null, testProps(), "", initial);
            this.initialized = true;
        }

        @Override
        protected void initLocalObjectsImpl() {
            // no-op: connector is injected via constructor; skip txn-manager/auth setup.
        }

        @Override
        public ConnectorSession buildConnectorSession() {
            return sessionMock;
        }

        @Override
        public ConnectorSession buildCrossStatementSession() {
            return buildConnectorSession();
        }

        @Override
        public void validateCreateTableProperties(CreateTableInfo createTableInfo) throws DdlException {
            createTableValidationCount++;
            if (createTableValidationFailure != null) {
                throw createTableValidationFailure;
            }
        }

        @Override
        public ExternalDatabase getDbNullable(String dbName) {
            return dbNullableResult;
        }

        @Override
        public Optional<ExternalDatabase> getDbForReplay(String dbName) {
            lastGetDbForReplayArg = dbName;
            return dbForReplayResult.filter(db -> dbName.equals(db.getFullName()));
        }

        @Override
        public void resetMetaCacheNames() {
            resetMetaCacheNamesCount++;
            super.resetMetaCacheNames();
        }

        @Override
        public void unregisterDatabase(String dbName) {
            unregisteredDb = dbName;
            super.unregisterDatabase(dbName);
        }

        private static Map<String, String> testProps() {
            Map<String, String> props = new HashMap<>();
            props.put("type", "test");
            return props;
        }
    }
}
