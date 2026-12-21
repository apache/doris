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
import org.apache.doris.catalog.EnvFactory;
import org.apache.doris.common.FeConstants;
import org.apache.doris.common.Status;
import org.apache.doris.common.UserException;
import org.apache.doris.common.jmockit.Deencapsulation;
import org.apache.doris.common.profile.ExecutionProfile;
import org.apache.doris.common.util.Util;
import org.apache.doris.connector.spi.Connector;
import org.apache.doris.connector.spi.ConnectorColumn;
import org.apache.doris.connector.spi.ConnectorMetadata;
import org.apache.doris.connector.spi.ConnectorSession;
import org.apache.doris.connector.spi.ConnectorStatementScope;
import org.apache.doris.connector.spi.ConnectorTableSchema;
import org.apache.doris.connector.spi.ConnectorType;
import org.apache.doris.connector.spi.DorisConnectorException;
import org.apache.doris.connector.spi.handle.ConnectorTableHandle;
import org.apache.doris.connector.spi.handle.ConnectorTransaction;
import org.apache.doris.connector.spi.handle.ConnectorWriteHandle;
import org.apache.doris.connector.spi.handle.WriteOperation;
import org.apache.doris.connector.spi.write.ConnectorSinkPlan;
import org.apache.doris.connector.spi.write.ConnectorWritePlanProvider;
import org.apache.doris.datasource.CatalogIf;
import org.apache.doris.datasource.CatalogMgr;
import org.apache.doris.datasource.ExternalCatalog;
import org.apache.doris.datasource.ExternalDatabase;
import org.apache.doris.datasource.ExternalTable;
import org.apache.doris.datasource.SessionContext;
import org.apache.doris.datasource.plugin.PluginDrivenExternalCatalog;
import org.apache.doris.datasource.plugin.PluginDrivenExternalTable;
import org.apache.doris.nereids.StatementContext;
import org.apache.doris.nereids.exceptions.AnalysisException;
import org.apache.doris.nereids.parser.NereidsParser;
import org.apache.doris.nereids.trees.plans.commands.info.CreateTableInfo;
import org.apache.doris.qe.Coordinator;
import org.apache.doris.qe.StmtExecutor;
import org.apache.doris.task.LoadEtlTask;
import org.apache.doris.thrift.TDataSink;
import org.apache.doris.thrift.TDataSinkType;
import org.apache.doris.thrift.TQueryOptions;
import org.apache.doris.thrift.TUniqueId;
import org.apache.doris.transaction.PluginDrivenTransactionManager;
import org.apache.doris.utframe.TestWithFeService;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.sql.SQLException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicReference;

/** Real CTAS command, insert planning, sink binding and transaction routing with a recording connector. */
public class CreateTableCommandCtasIdentityTest extends TestWithFeService {
    private final List<String> commits = new ArrayList<>();
    private final List<String> rollbacks = new ArrayList<>();
    private String currentId;
    private boolean replaceAfterCreate;
    private boolean replaceOnRetry;
    private boolean failIdentity;
    private boolean failAfterCreate;
    private DorisConnectorException createFailure;
    private boolean nullIdentity;
    private boolean noReceiptProvider;
    private String identityStyle;
    private ConnectorTableHandle creationReceipt;
    private int writeBindings;
    private int receiptIdentities;
    private final List<ConnectorStatementScope> bindingScopes = new ArrayList<>();
    private Connector connector;
    private RecordingCatalog catalog;

    private record Handle(String id) implements ConnectorTableHandle {
    }

    @BeforeEach
    void installCatalog() {
        currentId = null;
        replaceAfterCreate = false;
        replaceOnRetry = false;
        failIdentity = false;
        failAfterCreate = false;
        createFailure = null;
        nullIdentity = false;
        noReceiptProvider = false;
        identityStyle = "recording";
        creationReceipt = null;
        writeBindings = 0;
        receiptIdentities = 0;
        bindingScopes.clear();
        commits.clear();
        rollbacks.clear();
        connector = Mockito.mock(Connector.class, Mockito.CALLS_REAL_METHODS);
        Mockito.when(connector.getMetadata(Mockito.any())).thenAnswer(call -> metadata());
        Mockito.when(connector.getWritePlanProvider()).thenReturn(new RecordingWrites());
        Mockito.when(connector.getWritePlanProvider(Mockito.any())).thenAnswer(call ->
                noReceiptProvider && call.getArgument(0) == creationReceipt
                        ? null : connector.getWritePlanProvider());
        catalog = new RecordingCatalog();
        CatalogMgr manager = Env.getCurrentEnv().getCatalogMgr();
        manager.getIdToCatalog().put(catalog.getId(), catalog);
        Map<String, CatalogIf<?>> byName = Deencapsulation.getField(manager, "nameToCatalog");
        byName.put(catalog.getName(), catalog);
        connectContext.setThreadLocalInfo();
        connectContext.setQueryId(new TUniqueId(123, 456));
        connectContext.setStatementContext(new StatementContext(connectContext, null));
        connectContext.getState().reset();
    }

    @AfterEach
    void removeCatalog() {
        Env.getCurrentEnv().getExtMetaCacheMgr().removeCatalog(catalog.getId());
        CatalogMgr manager = Env.getCurrentEnv().getCatalogMgr();
        manager.getIdToCatalog().remove(catalog.getId());
        Map<String, CatalogIf<?>> byName = Deencapsulation.getField(manager, "nameToCatalog");
        byName.remove(catalog.getName());
    }

    @Test
    void rejectsReplacementBetweenCreateAndInnerInsert() throws Exception {
        replaceAfterCreate = true;
        AnalysisException failure = Assertions.assertThrows(AnalysisException.class, this::runCtas,
                () -> "CTAS commits " + commits + " after replacing the newly created table");
        Assertions.assertTrue(failure.getMessage().contains("CTAS target"), failure::getMessage);
        Assertions.assertTrue(commits.isEmpty(), "CTAS committed to replacement: " + commits);
        Assertions.assertEquals(List.of("created"), rollbacks);
        Assertions.assertEquals("replacement", currentId);
        Assertions.assertEquals(1, writeBindings);
    }

    @Test
    void retainsCreationIdentityAcrossTheActualInsertRetryLoop() throws Exception {
        replaceOnRetry = true;
        var failure = Assertions.assertThrows(AnalysisException.class, this::runCtas);
        Assertions.assertTrue(failure.getMessage().contains("CTAS target"), failure::getMessage);
        Assertions.assertEquals(2, writeBindings);
        Assertions.assertNotSame(bindingScopes.get(0), bindingScopes.get(1));
        Assertions.assertTrue(commits.isEmpty());
        Assertions.assertEquals(List.of("created"), rollbacks);
        Assertions.assertEquals("replacement", currentId);
    }

    @ParameterizedTest
    @ValueSource(strings = {"identity", "after-create"})
    void rollsBackWhenCreateFailsAfterRegisteringOwnership(String failurePoint) throws Exception {
        failIdentity = "identity".equals(failurePoint);
        failAfterCreate = "after-create".equals(failurePoint);
        var failure = Assertions.assertThrows(AnalysisException.class, this::runCtas);
        Assertions.assertTrue(failure.getMessage().contains("injected"), failure::getMessage);
        Assertions.assertEquals(List.of("created"), rollbacks);
        Assertions.assertNull(currentId);
        Assertions.assertTrue(commits.isEmpty());
        Assertions.assertEquals(0, writeBindings);
    }

    @ParameterizedTest
    @ValueSource(strings = {"recording", "iceberg-style", "hive-style", "null", "no-provider"})
    void normalCtasAcceptsMatchingAndOptionalIdentities(String style) throws Exception {
        identityStyle = style;
        nullIdentity = "null".equals(style);
        noReceiptProvider = "no-provider".equals(style);
        runCtas();
        Assertions.assertEquals(List.of("created"), commits);
        Assertions.assertTrue(rollbacks.isEmpty());
        Assertions.assertEquals(1, writeBindings);
        Assertions.assertEquals(noReceiptProvider ? 0 : 1, receiptIdentities);
    }

    @Test
    void existingIfNotExistsDoesNotExtractIdentityOrRunInsert() throws Exception {
        currentId = "existing";
        runCtas(true);
        Assertions.assertEquals("existing", currentId);
        Assertions.assertTrue(commits.isEmpty());
        Assertions.assertTrue(rollbacks.isEmpty());
        Assertions.assertEquals(0, receiptIdentities);
        Assertions.assertEquals(0, writeBindings);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void ifNotExistsCannotHideAResponseLostAfterCreatingTheTarget(boolean unknown) throws Exception {
        createFailure = unknown
                ? new DorisConnectorException("CREATE outcome is unknown", new SQLException("commit unknown", "08007"))
                : new DorisConnectorException("CREATE response was lost");
        var failure = Assertions.assertThrows(AnalysisException.class, () -> runCtas(true));
        Assertions.assertTrue(failure.getMessage().contains(createFailure.getMessage()), failure::getMessage);
        Assertions.assertEquals("created", currentId);
        Assertions.assertTrue(commits.isEmpty());
        Assertions.assertTrue(rollbacks.isEmpty(), "No ownership receipt was returned; cleanup cannot be assumed safe");
        Assertions.assertEquals(0, writeBindings);
        Assertions.assertEquals(0, receiptIdentities);
    }

    @Test
    void successfulIfNotExistsCreationStillInsertsOnce() throws Exception {
        runCtas(true);
        Assertions.assertEquals(List.of("created"), commits);
        Assertions.assertEquals(1, writeBindings);
        Assertions.assertTrue(rollbacks.isEmpty());
    }

    private void runCtas() throws Exception {
        runCtas(false);
    }

    private void runCtas(boolean ifNotExists) throws Exception {
        String sql = "CREATE TABLE " + (ifNotExists ? "IF NOT EXISTS " : "")
                + "ctas_recording.db.t AS SELECT 7 AS id";
        var command = (CreateTableCommand) new NereidsParser().parseSingle(sql);
        var executor = new StmtExecutor(connectContext, sql);
        Coordinator coordinator = Mockito.mock(Coordinator.class);
        Mockito.when(coordinator.getExecStatus()).thenReturn(Status.OK);
        Mockito.when(coordinator.getQueryOptions()).thenReturn(new TQueryOptions());
        Mockito.when(coordinator.isDone()).thenReturn(true);
        Mockito.when(coordinator.join(Mockito.anyInt())).thenReturn(true);
        Mockito.when(coordinator.getLoadCounters()).thenReturn(Map.of(LoadEtlTask.DPP_NORMAL_ALL, "1"));
        Mockito.when(coordinator.getExecutionProfile()).thenReturn(
                new ExecutionProfile(connectContext.queryId(), List.of(0)));
        EnvFactory factory = Mockito.mock(EnvFactory.class);
        Mockito.when(factory.createCoordinator(Mockito.any(), Mockito.any(), Mockito.any(), Mockito.anyLong()))
                .thenReturn(coordinator);
        boolean runningUnitTest = FeConstants.runningUnitTest;
        try (MockedStatic<EnvFactory> factories = Mockito.mockStatic(EnvFactory.class)) {
            factories.when(EnvFactory::getInstance).thenReturn(factory);
            FeConstants.runningUnitTest = false;
            command.run(connectContext, executor);
            Assertions.assertFalse(connectContext.getState().getStateType()
                    == org.apache.doris.qe.QueryState.MysqlStateType.ERR,
                    () -> connectContext.getState().getErrorMessage() + ", commits " + commits);
        } finally {
            FeConstants.runningUnitTest = runningUnitTest;
        }
    }

    private ConnectorMetadata metadata() {
        var metadata = Mockito.mock(ConnectorMetadata.class, Mockito.CALLS_REAL_METHODS);
        AtomicReference<Handle> receipt = new AtomicReference<>();
        Mockito.when(metadata.listDatabaseNames(Mockito.any())).thenReturn(List.of("db"));
        Mockito.when(metadata.listTableNames(Mockito.any(), Mockito.anyString()))
                .thenAnswer(call -> currentId == null ? List.of() : List.of("t"));
        Mockito.when(metadata.getTableHandle(Mockito.any(), Mockito.anyString(), Mockito.anyString()))
                .thenAnswer(call -> Optional.ofNullable(currentId).map(Handle::new));
        Mockito.when(metadata.getTableHandleForDdl(Mockito.any(), Mockito.anyString(), Mockito.anyString()))
                .thenAnswer(call -> Optional.ofNullable(receipt.get()));
        Mockito.doReturn(new ConnectorTableSchema("t", columns(), null, Map.of()))
                .when(metadata).getTableSchema(Mockito.any(), Mockito.any());
        Mockito.doAnswer(call -> {
            currentId = "created";
            receipt.set(new Handle(currentId));
            creationReceipt = receipt.get();
            if (createFailure != null) {
                throw createFailure;
            }
            return null;
        }).when(metadata).createTable(Mockito.any(), Mockito.any());
        Mockito.doAnswer(call -> {
            Handle handle = call.getArgument(1);
            rollbacks.add(handle.id());
            if (!handle.id().equals(currentId)) {
                throw new DorisConnectorException("retaining replacement table");
            }
            currentId = null;
            return null;
        }).when(metadata).dropTable(Mockito.any(), Mockito.any());
        Mockito.doAnswer(call -> new RecordingTransaction()).when(metadata).beginTransaction(Mockito.any());
        return metadata;
    }

    private static List<ConnectorColumn> columns() {
        return List.of(new ConnectorColumn("id", ConnectorType.of("INT"), "", true, null));
    }

    private final class RecordingWrites implements ConnectorWritePlanProvider {
        @Override
        public Set<WriteOperation> supportedOperations() {
            return Set.of(WriteOperation.INSERT);
        }

        @Override
        public Optional<List<ConnectorColumn>> getWriteColumns(ConnectorSession session, ConnectorTableHandle handle,
                Optional<String> branch) {
            bindingScopes.add(session.getStatementScope());
            if (++writeBindings == 1 && replaceOnRetry) {
                currentId = "replacement";
                try {
                    var constructor = Class.forName("org.apache.doris.nereids.trees.plans.commands.insert."
                            + "InsertIntoTableCommand$InsertTargetSchemaChangedException")
                            .getDeclaredConstructor(String.class);
                    constructor.setAccessible(true);
                    throw (RuntimeException) constructor.newInstance("t");
                } catch (ReflectiveOperationException e) {
                    throw new AssertionError(e);
                }
            }
            return Optional.of(columns());
        }

        @Override
        public String getWriteMetadataIdentity(ConnectorSession session, ConnectorTableHandle handle) {
            if (handle == creationReceipt) {
                receiptIdentities++;
                Assertions.assertSame(getClass().getClassLoader(), Thread.currentThread().getContextClassLoader());
                if (failIdentity) {
                    throw new DorisConnectorException("injected identity extraction failure");
                }
            }
            return nullIdentity ? null : identityStyle + ":" + ((Handle) handle).id();
        }

        @Override
        public ConnectorSinkPlan planWrite(ConnectorSession session, ConnectorWriteHandle handle) {
            ((RecordingTransaction) session.getCurrentTransaction().orElseThrow()).target =
                    ((Handle) handle.getTableHandle()).id();
            return new ConnectorSinkPlan(new TDataSink(TDataSinkType.HIVE_TABLE_SINK));
        }
    }

    private final class RecordingTransaction implements ConnectorTransaction {
        private String target;

        @Override
        public long getTransactionId() {
            return 12345;
        }

        @Override
        public void addCommitData(byte[] data) {
        }

        @Override
        public void commit() {
            commits.add(target);
        }

        @Override
        public void rollback() {
        }

        @Override
        public void close() {
        }
    }

    private final class RecordingCatalog extends PluginDrivenExternalCatalog {
        private final RecordingDatabase database;

        RecordingCatalog() {
            super(991122L, "ctas_recording", "", new HashMap<>(), "", connector);
            setInitializedForTest(true);
            transactionManager = new PluginDrivenTransactionManager();
            initPreExecutionAuthenticator();
            database = new RecordingDatabase(this);
            database.setInitializedForTest(true);
        }

        @Override
        protected void initLocalObjectsImpl() {
        }

        @Override
        public void validateCreateTableProperties(CreateTableInfo info) {
        }

        @Override
        public int getLowerCaseTableNames() {
            return 0;
        }

        @Override
        public ExternalDatabase<? extends ExternalTable> getDbNullable(String name) {
            return "db".equals(name) ? database : null;
        }

        @Override
        protected List<String> listTableNamesFromRemote(SessionContext context, String database) {
            return currentId == null ? List.of() : List.of("t");
        }

        @Override
        public boolean createTable(CreateTableInfo info) throws UserException {
            boolean existed = super.createTable(info);
            if (failAfterCreate) {
                throw new DorisConnectorException("injected failure after CREATE persistence");
            }
            if (replaceAfterCreate) {
                currentId = "replacement";
            }
            return existed;
        }
    }

    private final class RecordingDatabase extends ExternalDatabase<PluginDrivenExternalTable> {
        RecordingDatabase(RecordingCatalog owner) {
            super(owner, Util.genIdByName(owner.getName(), "db"), "db", "db");
        }

        @Override
        protected PluginDrivenExternalTable buildTableInternal(String remote, String local, long id,
                ExternalCatalog owner, ExternalDatabase db) {
            return new PluginDrivenExternalTable(id, local, remote, owner, db);
        }
    }
}
