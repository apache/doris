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

package org.apache.doris.nereids;

import org.apache.doris.analysis.TupleDescriptor;
import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.JdbcResource;
import org.apache.doris.catalog.JdbcTable;
import org.apache.doris.catalog.MaterializedIndexMeta;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.catalog.Table;
import org.apache.doris.catalog.Type;
import org.apache.doris.datasource.CatalogProperty;
import org.apache.doris.datasource.jdbc.JdbcExternalCatalog;
import org.apache.doris.datasource.jdbc.client.JdbcClient;
import org.apache.doris.datasource.jdbc.client.JdbcClientConfig;
import org.apache.doris.nereids.exceptions.AnalysisException;
import org.apache.doris.nereids.glue.LogicalPlanAdapter;
import org.apache.doris.nereids.parser.NereidsParser;
import org.apache.doris.nereids.properties.PhysicalProperties;
import org.apache.doris.nereids.trees.expressions.Properties;
import org.apache.doris.nereids.trees.plans.commands.ExplainCommand.ExplainLevel;
import org.apache.doris.nereids.trees.plans.commands.insert.InsertIntoTableCommand;
import org.apache.doris.qe.StmtExecutor;
import org.apache.doris.tablefunction.JdbcQueryTableValueFunction;
import org.apache.doris.tablefunction.QueryTableValueFunction;
import org.apache.doris.thrift.TUniqueId;
import org.apache.doris.utframe.TestWithFeService;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

public class QueryTableFunctionLockTest extends TestWithFeService {
    private static final String INSERT =
            "INSERT INTO sink SELECT k FROM query('catalog'='remote', 'query'='SELECT 1 AS k')";

    @Override
    protected void runBeforeAll() throws Exception {
        createDatabaseAndUse("query_planning");
        createTable("CREATE TABLE sink (k INT) DUPLICATE KEY(k) DISTRIBUTED BY HASH(k) BUCKETS 1 "
                + "PROPERTIES ('replication_num'='1')");
    }

    @Test
    public void resolveOnceBeforePlannerLocks() throws Exception {
        String sql = INSERT + " UNION ALL SELECT k FROM QUERY('catalog'='remote', 'query'='SELECT 2 AS k')";
        List<Boolean> writable = new ArrayList<>();
        try (MockedStatic<QueryTableValueFunction> ignored = mockQueries(writable, false);
                StatementContext statement = createStatementCtx(sql)) {
            InsertIntoTableCommand insert = (InsertIntoTableCommand) new NereidsParser().parseSingle(sql);
            new NereidsPlanner(statement).planWithLock(insert.getLogicalQuery(), PhysicalProperties.ANY,
                    ExplainLevel.ANALYZED_PLAN);
            Assertions.assertEquals(ImmutableList.of(true, true), writable);
        }
    }

    @Test
    public void metadataFailureDoesNotHoldOuterInsertLock() throws Exception {
        List<Boolean> writable = new ArrayList<>();
        try (MockedStatic<QueryTableValueFunction> ignored = mockQueries(writable, true)) {
            assertPrepareFails();
            Assertions.assertEquals(ImmutableList.of(true), writable);
        }
    }

    @Test
    public void doNotPrepareAgainstAReplacedCatalogUnderLock() throws Exception {
        JdbcExternalCatalog original = Mockito.mock(JdbcExternalCatalog.class);
        JdbcExternalCatalog replacement = Mockito.mock(JdbcExternalCatalog.class);
        Mockito.doReturn(Mockito.mock(JdbcClient.class)).when(original).getJdbcClient();
        assertCatalogChangeFails(original, replacement);
        Mockito.verify(replacement, Mockito.never()).getColumnsFromQuery(Mockito.anyString());
    }

    @Test
    public void rejectMissingClientBeforePrepare() throws Exception {
        JdbcExternalCatalog catalog = Mockito.mock(JdbcExternalCatalog.class);
        Mockito.when(catalog.getJdbcClient()).thenReturn(null);
        assertCatalogChangeFails(catalog, catalog);
        Mockito.verify(catalog, Mockito.never()).getColumnsFromQuery(Mockito.anyString());
    }

    @Test
    public void rejectColumnsFromARetiredClient() throws Exception {
        JdbcExternalCatalog catalog = Mockito.mock(JdbcExternalCatalog.class);
        JdbcClient first = Mockito.mock(JdbcClient.class);
        JdbcClient second = Mockito.mock(JdbcClient.class);
        Mockito.when(catalog.getJdbcClient()).thenReturn(first, second);
        assertCatalogChangeFails(catalog, catalog);
        Mockito.verify(catalog).getColumnsFromQuery(Mockito.anyString());
    }

    private void assertCatalogChangeFails(JdbcExternalCatalog original, JdbcExternalCatalog replacement)
            throws Exception {
        Mockito.when(original.getColumnsFromQuery(Mockito.anyString()))
                .thenReturn(ImmutableList.of(new Column("k", Type.INT)));
        try (MockedStatic<QueryTableValueFunction> factory = Mockito.mockStatic(QueryTableValueFunction.class);
                StatementContext statement = createStatementCtx(INSERT)) {
            factory.when(() -> QueryTableValueFunction.createQueryTableValueFunction(Mockito.anyMap()))
                    .thenAnswer(invocation -> new TestQuery(invocation.getArgument(0), original))
                    .thenAnswer(invocation -> new TestQuery(invocation.getArgument(0), replacement));
            InsertIntoTableCommand insert = (InsertIntoTableCommand) new NereidsParser().parseSingle(INSERT);
            Exception failure = Assertions.assertThrows(Exception.class,
                    () -> new NereidsPlanner(statement).planWithLock(insert.getLogicalQuery(),
                            PhysicalProperties.ANY, ExplainLevel.ANALYZED_PLAN));
            Assertions.assertTrue(failure.getMessage().contains("changed during planning"), failure::toString);
        }
    }

    @Test
    public void rollbackRetiresClientInitializedFromTentativeProperties() throws Exception {
        checkRollback(ImmutableMap.of(JdbcResource.JDBC_URL, "jdbc:mysql://example.invalid/other"));
        checkRollback(ImmutableMap.of(CatalogProperty.ENABLE_MAPPING_VARBINARY, "true"));
        checkRollback(ImmutableMap.of(CatalogProperty.ENABLE_MAPPING_TIMESTAMP_TZ, "true"));
    }

    private void checkRollback(Map<String, String> changes) throws Exception {
        JdbcExternalCatalog catalog = new JdbcExternalCatalog(902L, "remote", null,
                ImmutableMap.of(JdbcResource.JDBC_URL, "jdbc:mysql://example.invalid/source"), "");
        Map<String, String> original = catalog.getProperties();
        JdbcClient candidate = Mockito.mock(JdbcClient.class);
        JdbcClient restored = Mockito.mock(JdbcClient.class);
        Mockito.when(candidate.getDbType()).thenReturn("mysql");
        Mockito.when(restored.getDbType()).thenReturn("mysql");
        try (MockedStatic<JdbcClient> clients = Mockito.mockStatic(JdbcClient.class)) {
            clients.when(() -> JdbcClient.createJdbcClient(Mockito.any(JdbcClientConfig.class)))
                    .thenReturn(candidate, restored);
            catalog.tryModifyCatalogProps(changes);
            catalog.makeSureInitialized();
            Assertions.assertSame(candidate, catalog.getJdbcClient());
            catalog.rollBackCatalogProps(original);
            Mockito.verify(candidate).closeClient();
            JdbcTable table = new JdbcTable();
            catalog.configureJdbcTable(table, "source");
            Assertions.assertSame(restored, catalog.getJdbcClient());
            Assertions.assertEquals(original.get(JdbcResource.JDBC_URL), table.getJdbcUrl());
            Assertions.assertFalse(catalog.queryConnectionChanged(table));
        } finally {
            catalog.onClose();
        }
    }

    @Test
    public void rejectTentativeUrlBeforeClientReset() throws Exception {
        Table sink = Env.getCurrentInternalCatalog().getDbOrMetaException("query_planning")
                .getTableOrMetaException("sink");
        JdbcExternalCatalog catalog = new JdbcExternalCatalog(901L, "remote", null,
                ImmutableMap.of(JdbcResource.JDBC_URL, "jdbc:mysql://example.invalid/source"), "");
        JdbcClient client = Mockito.mock(JdbcClient.class);
        Mockito.when(client.getDbType()).thenReturn("mysql");
        Mockito.when(client.getColumnsFromQuery(Mockito.anyString()))
                .thenReturn(ImmutableList.of(new Column("k", Type.INT)));
        Map<String, String> params = ImmutableMap.of("catalog", "remote", "query", "SELECT 1 AS k");
        try (MockedStatic<JdbcClient> clients = Mockito.mockStatic(JdbcClient.class);
                MockedStatic<QueryTableValueFunction> ignored = useCatalog(catalog);
                StatementContext statement = createStatementCtx(INSERT)) {
            clients.when(() -> JdbcClient.createJdbcClient(Mockito.any(JdbcClientConfig.class))).thenReturn(client);
            statement.getInsertTargetTables().put(ImmutableList.of("sink"), sink);
            statement.registerQueryTableFunction(new Properties(params));
            statement.preloadQueryTableFunctionsBeforeLock();
            TestQuery bound = new TestQuery(params, catalog);
            Assertions.assertEquals(1, bound.getTableColumns().size());
            Map<String, String> properties = catalog.getProperties();
            JdbcTable original = new JdbcTable();
            catalog.configureJdbcTable(original, "source");
            Assertions.assertFalse(catalog.queryConnectionChanged(original));
            catalog.tryModifyCatalogProps(ImmutableMap.of(JdbcResource.JDBC_URL, "jdbc:mysql://example.invalid/other"));
            Assertions.assertSame(client, catalog.getJdbcClient());
            TupleDescriptor desc = Mockito.mock(TupleDescriptor.class, Mockito.RETURNS_DEEP_STUBS);
            Mockito.when(desc.getTable()).thenReturn(sink);
            Assertions.assertThrows(AnalysisException.class,
                    () -> bound.getScanNode(null, desc, connectContext.getSessionVariable()));
            Mockito.verify(desc, Mockito.never()).setTable(Mockito.any());
            catalog.rollBackCatalogProps(properties);
            Assertions.assertSame(client, catalog.getJdbcClient());
        } finally {
            catalog.onClose();
        }
    }

    @Test
    public void rejectClientChangeBetweenBindingAndScan() throws Exception {
        Table sink = Env.getCurrentInternalCatalog().getDbOrMetaException("query_planning")
                .getTableOrMetaException("sink");
        JdbcExternalCatalog catalog = Mockito.mock(JdbcExternalCatalog.class);
        JdbcClient original = Mockito.mock(JdbcClient.class);
        JdbcClient replacement = Mockito.mock(JdbcClient.class);
        Mockito.when(catalog.getJdbcClient()).thenReturn(original);
        Mockito.when(catalog.getColumnsFromQuery(Mockito.anyString()))
                .thenReturn(ImmutableList.of(new Column("k", Type.INT)));
        Map<String, String> params = ImmutableMap.of("catalog", "remote", "query", "SELECT 1 AS k");
        try (MockedStatic<QueryTableValueFunction> ignored = useCatalog(catalog);
                StatementContext statement = createStatementCtx(INSERT)) {
            statement.getInsertTargetTables().put(ImmutableList.of("sink"), sink);
            statement.registerQueryTableFunction(new Properties(params));
            statement.preloadQueryTableFunctionsBeforeLock();
            TestQuery bound = new TestQuery(params, catalog);
            Assertions.assertEquals(1, bound.getTableColumns().size());
            Mockito.when(catalog.getJdbcClient()).thenReturn(replacement);
            TupleDescriptor desc = Mockito.mock(TupleDescriptor.class, Mockito.RETURNS_DEEP_STUBS);
            Mockito.when(desc.getTable()).thenReturn(sink);
            Mockito.doThrow(new IllegalStateException("configured replacement client")).when(catalog)
                    .configureJdbcTable(Mockito.any(), Mockito.any());
            Assertions.assertThrows(AnalysisException.class,
                    () -> bound.getScanNode(null, desc, connectContext.getSessionVariable()));
            Mockito.verify(catalog, Mockito.never()).configureJdbcTable(Mockito.any(), Mockito.any());
        }
    }

    @Test
    public void targetChangeRetriesBeforeBinding() throws Exception {
        OlapTable sink = (OlapTable) Env.getCurrentInternalCatalog().getDbOrMetaException("query_planning")
                .getTableOrMetaException("sink");
        MaterializedIndexMeta index = sink.getIndexMetaByIndexId(sink.getBaseIndexId());
        int version = index.getSchemaVersion();
        AtomicInteger prepares = new AtomicInteger();
        JdbcExternalCatalog catalog = Mockito.mock(JdbcExternalCatalog.class);
        Mockito.doReturn(Mockito.mock(JdbcClient.class)).when(catalog).getJdbcClient();
        Mockito.when(catalog.getColumnsFromQuery(Mockito.anyString())).thenAnswer(invocation -> {
            Assertions.assertTrue(sink.tryWriteLock(0, TimeUnit.MILLISECONDS));
            try {
                if (prepares.incrementAndGet() == 1) {
                    index.setSchemaVersion(version + 1);
                    return ImmutableList.of(new Column("k", Type.INT));
                }
                throw new IllegalStateException("remote prepare failed");
            } finally {
                sink.writeUnlock();
            }
        });
        try (MockedStatic<QueryTableValueFunction> ignored = useCatalog(catalog)) {
            assertPrepareFails();
            Assertions.assertEquals(2, prepares.get());
        } finally {
            sink.writeLock();
            try {
                index.setSchemaVersion(version);
            } finally {
                sink.writeUnlock();
            }
        }
    }

    @Test
    public void valuesInsertStillPlans() throws Exception {
        planInsert("INSERT INTO sink VALUES (1)");
    }

    private void assertPrepareFails() {
        Exception failure = Assertions.assertThrows(Exception.class, () -> planInsert(INSERT));
        Assertions.assertTrue(failure.getMessage().contains("remote prepare failed"), failure::toString);
    }

    private void planInsert(String sql) throws Exception {
        try (StatementContext statement = createStatementCtx(sql)) {
            InsertIntoTableCommand insert = (InsertIntoTableCommand) new NereidsParser().parseSingle(sql);
            LogicalPlanAdapter adapter = new LogicalPlanAdapter(insert, statement);
            adapter.setOrigStmt(statement.getOriginStatement());
            StmtExecutor executor = new StmtExecutor(connectContext, adapter);
            connectContext.setStartTime();
            connectContext.setQueryId(new TUniqueId(1, 2));
            Assertions.assertNotNull(insert.initPlan(connectContext, executor, false));
        }
    }

    private MockedStatic<QueryTableValueFunction> mockQueries(List<Boolean> writable, boolean fail) throws Exception {
        Table sink = Env.getCurrentInternalCatalog().getDbOrMetaException("query_planning")
                .getTableOrMetaException("sink");
        JdbcExternalCatalog catalog = Mockito.mock(JdbcExternalCatalog.class);
        Mockito.doReturn(Mockito.mock(JdbcClient.class)).when(catalog).getJdbcClient();
        Mockito.when(catalog.getColumnsFromQuery(Mockito.anyString())).thenAnswer(invocation -> {
            boolean acquired = sink.tryWriteLock(0, TimeUnit.MILLISECONDS);
            if (acquired) {
                sink.writeUnlock();
            }
            writable.add(acquired);
            if (fail) {
                throw new IllegalStateException("remote prepare failed");
            }
            return ImmutableList.of(new Column("k", Type.INT));
        });
        return useCatalog(catalog);
    }

    private MockedStatic<QueryTableValueFunction> useCatalog(JdbcExternalCatalog catalog) throws Exception {
        MockedStatic<QueryTableValueFunction> factory = Mockito.mockStatic(QueryTableValueFunction.class);
        // Use a new function for each binding so its instance cache cannot mask a second remote prepare.
        factory.when(() -> QueryTableValueFunction.createQueryTableValueFunction(Mockito.anyMap()))
                .thenAnswer(invocation -> new TestQuery(invocation.getArgument(0), catalog));
        return factory;
    }

    private static class TestQuery extends JdbcQueryTableValueFunction {
        TestQuery(Map<String, String> properties, JdbcExternalCatalog catalog) throws Exception {
            super(properties);
            catalogIf = catalog;
        }
    }
}
