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

package org.apache.doris.job.extensions.insert.streaming;

import org.apache.doris.analysis.UserIdentity;
import org.apache.doris.catalog.Env;
import org.apache.doris.cloud.proto.Cloud;
import org.apache.doris.cloud.rpc.MetaServiceProxy;
import org.apache.doris.common.AnalysisException;
import org.apache.doris.common.Config;
import org.apache.doris.common.InternalErrorCode;
import org.apache.doris.common.cache.NereidsSqlCacheManager;
import org.apache.doris.common.jmockit.Deencapsulation;
import org.apache.doris.datasource.CatalogMgr;
import org.apache.doris.datasource.InternalCatalog;
import org.apache.doris.job.base.AbstractJob;
import org.apache.doris.job.cdc.DataSourceConfigKeys;
import org.apache.doris.job.cdc.request.CommitOffsetRequest;
import org.apache.doris.job.cdc.split.BinlogSplit;
import org.apache.doris.job.cdc.split.SnapshotSplit;
import org.apache.doris.job.common.DataSourceType;
import org.apache.doris.job.common.FailureReason;
import org.apache.doris.job.common.JobStatus;
import org.apache.doris.job.common.TaskStatus;
import org.apache.doris.job.common.TaskType;
import org.apache.doris.job.exception.JobException;
import org.apache.doris.job.manager.JobManager;
import org.apache.doris.job.manager.StreamingTaskManager;
import org.apache.doris.job.offset.SourceOffsetProvider;
import org.apache.doris.job.offset.jdbc.JdbcOffset;
import org.apache.doris.job.offset.jdbc.JdbcSourceOffsetProvider;
import org.apache.doris.job.offset.jdbc.JdbcTvfSourceOffsetProvider;
import org.apache.doris.job.offset.s3.S3Offset;
import org.apache.doris.job.offset.s3.S3SourceOffsetProvider;
import org.apache.doris.job.util.StreamingJobUtils;
import org.apache.doris.nereids.exceptions.ParseException;
import org.apache.doris.nereids.trees.plans.commands.AlterJobCommand;
import org.apache.doris.persist.gson.GsonUtils;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.qe.StmtExecutor;
import org.apache.doris.service.FrontendOptions;
import org.apache.doris.tablefunction.CdcStreamTableValuedFunction;
import org.apache.doris.tablefunction.S3TableValuedFunction;
import org.apache.doris.transaction.GlobalTransactionMgrIface;
import org.apache.doris.transaction.TransactionState;
import org.apache.doris.transaction.TxnStateCallbackFactory;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.locks.ReentrantReadWriteLock;

public class StreamingInsertJobOffsetPersistenceTest {

    @Test
    public void testAddedSchemasAreJournaledOnIncrementalCommit() throws Exception {
        JdbcSourceOffsetProvider provider = new JdbcSourceOffsetProvider(
                9001L, DataSourceType.POSTGRES, new HashMap<>());
        provider.updateOffset(new JdbcOffset(List.of(new BinlogSplit(Map.of("lsn", "100")))));
        provider.setTableSchemas("[{\"i\":\"public.retained\",\"c\":{}}]");
        provider.applyIncludeTablesChange(List.of("retained", "added"), List.of("added"));
        TestStreamingInsertJob job = newJob(provider, 1017L);
        job.setOffsetProviderPersist(provider.getPersistInfo());
        provider.markTableSchemasPersisted(provider.getTableSchemas());
        String schemas = "[{\"i\":\"public.retained\",\"c\":{}},{\"i\":\"public.added\",\"c\":{}}]";
        CommitOffsetRequest request = binlogRequest(1017L, "110");
        request.setTableSchemas(schemas);
        job.commitOffset(request);

        Assertions.assertEquals(1, job.journalCount);
        Assertions.assertFalse(provider.isTableSchemasDirty());
        JdbcSourceOffsetProvider persisted = GsonUtils.GSON.fromJson(job.getOffsetProviderPersist(),
                JdbcSourceOffsetProvider.class);
        Assertions.assertEquals(schemas, persisted.getTableSchemas());
        Assertions.assertEquals("110", persisted.getBinlogOffsetPersist().get("lsn"));
        Assertions.assertFalse(persisted.hasPendingIncludeTablesChange());
    }

    @Test
    public void testAlterTablesAndPropertiesUsesMergedConfiguration() throws Exception {
        SourceOffsetProvider provider = Mockito.mock(SourceOffsetProvider.class);
        Mockito.when(provider.getPersistInfo()).thenReturn("updated-state");
        TestStreamingInsertJob job = Mockito.spy(newJob(provider, 1017L));
        job.setJobStatus(JobStatus.PAUSED);
        Deencapsulation.setField(job, "dataSourceType", DataSourceType.MYSQL);
        Deencapsulation.setField(job, "syncTables", List.of("retained"));
        Map<String, String> original = Map.of(DataSourceConfigKeys.JDBC_URL,
                "jdbc:mysql://127.0.0.1:3306/source_db", DataSourceConfigKeys.INCLUDE_TABLES, "retained",
                DataSourceConfigKeys.USER, "old_user", DataSourceConfigKeys.PASSWORD, "old_password");
        Deencapsulation.setField(job, "sourceProperties", original);
        Map<String, String> propertiesBeforeAlter = job.getProperties();
        job.getTargetProperties().put("replication_num", "1");
        Map<String, String> sourceChanges = Map.of(DataSourceConfigKeys.INCLUDE_TABLES, "retained,added",
                DataSourceConfigKeys.USER, "new_user", DataSourceConfigKeys.PASSWORD, "new_password");
        Map<String, String> expectedSource = new HashMap<>(original);
        expectedSource.putAll(sourceChanges);
        Map<String, String> expectedConverted = new HashMap<>(expectedSource);
        expectedConverted.put(DataSourceConfigKeys.JDBC_URL, StreamingJdbcUrlNormalizer.normalize(
                DataSourceType.MYSQL, expectedSource.get(DataSourceConfigKeys.JDBC_URL)));
        Map<String, String> expectedTarget = Map.of("replication_num", "3");
        AlterJobCommand command = new AlterJobCommand("test_job",
                Map.of(StreamingJobProperties.MAX_INTERVAL_SECOND_PROPERTY, "20"), null,
                "mysql", null, sourceChanges, expectedTarget);

        try (MockedStatic<StreamingJobUtils> utilities = Mockito.mockStatic(StreamingJobUtils.class)) {
            utilities.when(() -> StreamingJobUtils.convertCertFile(Mockito.anyLong(), Mockito.anyMap()))
                    .thenAnswer(invocation -> new HashMap<>(invocation.<Map<String, String>>getArgument(1)));
            ReentrantReadWriteLock jobLock = Deencapsulation.getField(job, "lock");
            utilities.when(() -> StreamingJobUtils.validateAndCreateTables(Mockito.any(),
                    Mockito.any(), Mockito.anyMap(), Mockito.anyMap(), Mockito.anyList(), Mockito.anyList()))
                    .thenAnswer(invocation -> {
                        Assertions.assertFalse(jobLock.isWriteLockedByCurrentThread());
                        Assertions.assertEquals(List.of("retained"), job.getSyncTables());
                        Mockito.verify(provider).validateAlterIncludeTables(List.of("retained", "added"));
                        return null;
                    });
            job.prepareIncludeTables(command);
            Assertions.assertEquals(original, job.getSourceProperties());
            Assertions.assertEquals(0, job.journalCount);
            job.alterJob(command);
            utilities.verify(() -> StreamingJobUtils.upsertChunkList(
                    Mockito.anyLong(), Mockito.anyString(), Mockito.anyList()), Mockito.never());
            utilities.verify(() -> StreamingJobUtils.convertCertFile(Mockito.anyLong(), Mockito.eq(expectedSource)),
                    Mockito.times(2));
            utilities.verify(() -> StreamingJobUtils.validateAndCreateTables(Mockito.any(),
                    Mockito.eq(DataSourceType.MYSQL), Mockito.eq(expectedConverted), Mockito.eq(expectedTarget),
                    Mockito.eq(List.of("retained", "added")), Mockito.eq(List.of("added"))));
        }
        Mockito.verify(job, Mockito.never()).replayOffsetProviderIfNeed();
        Mockito.verify(provider, Mockito.times(2)).validateAlterIncludeTables(List.of("retained", "added"));
        Mockito.verify(provider).ensureInitialized(9001L, expectedConverted);
        Assertions.assertEquals(expectedSource, job.getSourceProperties());
        Assertions.assertEquals(expectedTarget, job.getTargetProperties());
        Assertions.assertEquals(List.of("retained", "added"), job.getSyncTables());
        Assertions.assertFalse(propertiesBeforeAlter.containsKey(StreamingJobProperties.MAX_INTERVAL_SECOND_PROPERTY));
        Assertions.assertEquals("20", job.getProperties().get(StreamingJobProperties.MAX_INTERVAL_SECOND_PROPERTY));
        Assertions.assertEquals("updated-state", job.getOffsetProviderPersist());
        Assertions.assertEquals(1, job.journalCount);
    }

    @Test
    public void testPrepareRejectsOffsetChangeBeforeResources() throws Exception {
        TestStreamingInsertJob job = newJob(new JdbcSourceOffsetProvider(), 1017L);
        job.setJobStatus(JobStatus.PAUSED);
        Deencapsulation.setField(job, "dataSourceType", DataSourceType.POSTGRES);
        Deencapsulation.setField(job, "sourceProperties", Map.of(DataSourceConfigKeys.INCLUDE_TABLES, "retained"));
        Deencapsulation.setField(job, "syncTables", List.of("retained"));
        AlterJobCommand command = new AlterJobCommand("test_job",
                Map.of(StreamingJobProperties.OFFSET_PROPERTY, "{\"lsn\":\"100\"}"), null,
                "postgres", null, Map.of(DataSourceConfigKeys.INCLUDE_TABLES, "retained,added"), Map.of());
        try (MockedStatic<StreamingJobUtils> utilities = Mockito.mockStatic(StreamingJobUtils.class);
                MockedStatic<PostgresResourceValidator> publications =
                        Mockito.mockStatic(PostgresResourceValidator.class)) {
            AnalysisException error = Assertions.assertThrows(AnalysisException.class,
                    () -> job.prepareIncludeTables(command));
            Assertions.assertEquals("Cannot alter include_tables and offset together", error.getDetailMessage());
            utilities.verifyNoInteractions();
            publications.verifyNoInteractions();
            Assertions.assertEquals(List.of("retained"), job.getSyncTables());
            Assertions.assertEquals(0, job.journalCount);
        }
    }

    @Test
    public void testPrepareChecksComputeGroupBeforeResources() {
        TestStreamingInsertJob job = newJob(new JdbcSourceOffsetProvider(), 1017L);
        job.setJobStatus(JobStatus.PAUSED);
        Deencapsulation.setField(job, "dataSourceType", DataSourceType.MYSQL);
        Deencapsulation.setField(job, "sourceProperties", Map.of(DataSourceConfigKeys.INCLUDE_TABLES, "retained"));
        Deencapsulation.setField(job, "syncTables", List.of("retained"));
        AlterJobCommand command = new AlterJobCommand("test_job",
                Map.of(StreamingJobProperties.COMPUTE_GROUP_PROPERTY, ""), null,
                "mysql", null, Map.of(DataSourceConfigKeys.INCLUDE_TABLES, "retained,added"), Map.of());
        try (MockedStatic<StreamingJobUtils> utilities = Mockito.mockStatic(StreamingJobUtils.class)) {
            AnalysisException error = Assertions.assertThrows(AnalysisException.class,
                    () -> job.prepareIncludeTables(command));
            Assertions.assertEquals("compute_group cannot be empty", error.getDetailMessage());
            utilities.verifyNoInteractions();
        }
    }

    @Test
    public void testPrepareRejectsMissingIncrementalOffsetBeforeResources() {
        TestStreamingInsertJob job = newJob(new JdbcSourceOffsetProvider(), 1017L);
        job.setJobStatus(JobStatus.PAUSED);
        Deencapsulation.setField(job, "dataSourceType", DataSourceType.POSTGRES);
        Deencapsulation.setField(job, "sourceProperties", Map.of(DataSourceConfigKeys.INCLUDE_TABLES, "retained"));
        Deencapsulation.setField(job, "syncTables", List.of("retained"));
        AlterJobCommand command = new AlterJobCommand("test_job", Map.of(), null,
                "postgres", null, Map.of(DataSourceConfigKeys.INCLUDE_TABLES, "retained,added"), Map.of());

        try (MockedStatic<StreamingJobUtils> utilities = Mockito.mockStatic(StreamingJobUtils.class);
                MockedStatic<PostgresResourceValidator> publications =
                        Mockito.mockStatic(PostgresResourceValidator.class)) {
            JobException error = Assertions.assertThrows(JobException.class, () -> job.prepareIncludeTables(command));
            Assertions.assertEquals("Cannot alter include_tables before an incremental offset is committed",
                    error.getMessage());
            utilities.verifyNoInteractions();
            publications.verifyNoInteractions();
            Assertions.assertEquals(List.of("retained"), job.getSyncTables());
            Assertions.assertEquals(0, job.journalCount);
        }
    }

    @Test
    public void testPrepareValidatesPersistedPendingTablesBeforeResources() throws Exception {
        JdbcSourceOffsetProvider persisted = new JdbcSourceOffsetProvider();
        persisted.updateOffset(new JdbcOffset(List.of(new BinlogSplit(Map.of("lsn", "100")))));
        persisted.applyIncludeTablesChange(List.of("retained", "added"), List.of("added"));
        TestStreamingInsertJob job = newJob(new JdbcSourceOffsetProvider(), 1017L);
        job.setJobStatus(JobStatus.PAUSED);
        job.setOffsetProviderPersist(persisted.getPersistInfo());
        Deencapsulation.setField(job, "dataSourceType", DataSourceType.POSTGRES);
        Deencapsulation.setField(job, "sourceProperties",
                Map.of(DataSourceConfigKeys.INCLUDE_TABLES, "retained,added"));
        Deencapsulation.setField(job, "syncTables", List.of("retained", "added"));
        AlterJobCommand command = new AlterJobCommand("test_job", Map.of(), null,
                "postgres", null, Map.of(DataSourceConfigKeys.INCLUDE_TABLES, "retained"), Map.of());

        try (MockedStatic<StreamingJobUtils> utilities = Mockito.mockStatic(StreamingJobUtils.class);
                MockedStatic<PostgresResourceValidator> publications =
                        Mockito.mockStatic(PostgresResourceValidator.class)) {
            JobException error = Assertions.assertThrows(JobException.class, () -> job.prepareIncludeTables(command));
            Assertions.assertEquals("Cannot remove newly added tables until incremental synchronization resumes",
                    error.getMessage());
            utilities.verifyNoInteractions();
            publications.verifyNoInteractions();
            Assertions.assertEquals(List.of("retained", "added"), job.getSyncTables());
            Assertions.assertEquals(0, job.journalCount);
        }
    }

    @Test
    public void testAlterChecksPublicationBeforeChangingTableSet() throws Exception {
        SourceOffsetProvider originalProvider = Mockito.mock(SourceOffsetProvider.class);
        TestStreamingInsertJob job = Mockito.spy(newJob(originalProvider, 1017L));
        job.setJobStatus(JobStatus.PAUSED);
        Map<String, String> originalProperties = Map.of(DataSourceConfigKeys.JDBC_URL,
                "jdbc:postgresql://127.0.0.1:5432/source_db", DataSourceConfigKeys.INCLUDE_TABLES, "retained");
        Deencapsulation.setField(job, "dataSourceType", DataSourceType.POSTGRES);
        Deencapsulation.setField(job, "sourceProperties", originalProperties);
        Deencapsulation.setField(job, "syncTables", Collections.singletonList("retained"));
        job.setOffsetProviderPersist("original-state");
        AlterJobCommand command = new AlterJobCommand("test_job", Collections.emptyMap(), null,
                "postgres", null, Collections.singletonMap(DataSourceConfigKeys.INCLUDE_TABLES, "retained,added"),
                Collections.emptyMap());

        try (MockedStatic<StreamingJobUtils> utilities = Mockito.mockStatic(StreamingJobUtils.class);
                MockedStatic<PostgresResourceValidator> publications =
                        Mockito.mockStatic(PostgresResourceValidator.class)) {
            publications.when(() -> PostgresResourceValidator.ensurePublicationCoversTables(
                    Mockito.anyMap(), Mockito.eq("9001"), Mockito.eq(List.of("retained", "added"))))
                    .thenThrow(new JobException("publication test_pub is missing required tables: [public.added]"));
            utilities.when(() -> StreamingJobUtils.convertCertFile(Mockito.anyLong(), Mockito.anyMap()))
                    .thenAnswer(invocation -> new HashMap<>(invocation.<Map<String, String>>getArgument(1)));

            JobException failure = Assertions.assertThrows(JobException.class, () -> job.prepareIncludeTables(command));
            Assertions.assertTrue(failure.getMessage().contains("is missing required tables: [public.added]"));
            Assertions.assertSame(originalProvider, job.offsetProvider);
            Assertions.assertEquals(originalProperties, job.getSourceProperties());
            Assertions.assertEquals(Collections.singletonList("retained"), job.getSyncTables());
            Assertions.assertEquals("original-state", job.getOffsetProviderPersist());
            Assertions.assertEquals(JobStatus.PAUSED, job.getJobStatus());
            Assertions.assertEquals(0, job.journalCount);
        }
    }

    @Test
    public void testAlterRejectsEmptyIncludeTablesWithoutMutation() {
        for (String includeTables : List.of("", " ", ",,")) {
            TestStreamingInsertJob job = newJob(new JdbcSourceOffsetProvider(), 1017L);
            job.setJobStatus(JobStatus.PAUSED);
            Map<String, String> sourceProperties = Map.of(DataSourceConfigKeys.INCLUDE_TABLES, "retained");
            Deencapsulation.setField(job, "sourceProperties", sourceProperties);
            AlterJobCommand command = new AlterJobCommand("test_job", Collections.emptyMap(), null,
                    "mysql", null, Map.of(DataSourceConfigKeys.INCLUDE_TABLES, includeTables),
                    Collections.emptyMap());
            AnalysisException error = Assertions.assertThrows(AnalysisException.class, () -> job.alterJob(command));
            Assertions.assertEquals("include_tables cannot be empty", error.getDetailMessage());
            Assertions.assertEquals(sourceProperties, job.getSourceProperties());
            Assertions.assertEquals(0, job.journalCount);
        }
    }

    @Test
    public void testAlterValidatesServerIdAgainstMergedParallelismBeforeMutation() {
        for (Map<String, String> update : List.of(
                Collections.singletonMap(DataSourceConfigKeys.SERVER_ID, "5400-5401"),
                Collections.singletonMap(DataSourceConfigKeys.SNAPSHOT_PARALLELISM, "5"))) {
            TestStreamingInsertJob job = newJob(new JdbcSourceOffsetProvider(), 1017L);
            job.setJobStatus(JobStatus.PAUSED);
            Map<String, String> original = new HashMap<>();
            original.put(DataSourceConfigKeys.SERVER_ID, "5400-5403");
            original.put(DataSourceConfigKeys.SNAPSHOT_PARALLELISM, "4");
            Deencapsulation.setField(job, "sourceProperties", original);
            Deencapsulation.setField(job, "syncTables", List.of("retained"));
            Map<String, String> sourceChanges = new HashMap<>(update);
            sourceChanges.put(DataSourceConfigKeys.INCLUDE_TABLES, "retained,added");
            AlterJobCommand prepareCommand = new AlterJobCommand("test_job", Collections.emptyMap(), null,
                    "mysql", null, sourceChanges, Collections.singletonMap("replication_num", "3"));
            try (MockedStatic<StreamingJobUtils> utilities = Mockito.mockStatic(StreamingJobUtils.class)) {
                IllegalArgumentException preparationError = Assertions.assertThrows(IllegalArgumentException.class,
                        () -> job.prepareIncludeTables(prepareCommand));
                Assertions.assertTrue(preparationError.getMessage().contains("server_id range size"));
                utilities.verifyNoInteractions();
            }

            AlterJobCommand command = new AlterJobCommand("test_job", Collections.emptyMap(), null,
                    "mysql", null, update, Collections.singletonMap("replication_num", "3"));
            IllegalArgumentException exception = Assertions.assertThrows(IllegalArgumentException.class,
                    () -> job.alterJob(command));

            Assertions.assertTrue(exception.getMessage().contains("server_id range size"));
            Assertions.assertEquals(original, job.getSourceProperties());
            Assertions.assertTrue(job.getTargetProperties().isEmpty());
            Assertions.assertEquals(0, job.journalCount);
            ReentrantReadWriteLock lock = Deencapsulation.getField(job, "lock");
            Assertions.assertFalse(lock.isWriteLocked());
        }
    }

    @Test
    public void testAlterChecksStatusAndPersistsUnderJobLock() throws Exception {
        TestStreamingInsertJob job = Mockito.spy(newJob(new JdbcSourceOffsetProvider(), 1017L));
        job.setJobStatus(JobStatus.PAUSED);
        ReentrantReadWriteLock jobLock = Deencapsulation.getField(job, "lock");
        Mockito.doAnswer(invocation -> {
            Assertions.assertTrue(jobLock.isWriteLockedByCurrentThread());
            return invocation.callRealMethod();
        }).when(job).getJobStatus();
        Mockito.doAnswer(invocation -> {
            Assertions.assertTrue(jobLock.isWriteLockedByCurrentThread());
            Assertions.assertEquals("1", job.getTargetProperties().get("replication_num"));
            return invocation.callRealMethod();
        }).when(job).logUpdateOperation();
        HashMap<String, String> targetProperties = new HashMap<>();
        targetProperties.put("replication_num", "1");
        AlterJobCommand command = new AlterJobCommand("test_job", Collections.emptyMap(), null,
                "mysql", null, Collections.emptyMap(), targetProperties);

        job.alterJob(command);

        Assertions.assertEquals(1, job.journalCount);
        Assertions.assertFalse(jobLock.isWriteLocked());

        // A resume between command validation and execution must reject ALTER without mutation.
        job.setJobStatus(JobStatus.PENDING);
        targetProperties.put("replication_num", "3");
        AnalysisException exception = Assertions.assertThrows(AnalysisException.class, () -> job.alterJob(command));
        Assertions.assertEquals("Only PAUSED job can be altered", exception.getDetailMessage());
        Assertions.assertEquals("1", job.getTargetProperties().get("replication_num"));
        Assertions.assertEquals(1, job.journalCount);
        Assertions.assertFalse(jobLock.isWriteLocked());
    }

    @Test
    public void testPausedTvfJobValidatesAlterOffsetAfterRestore() throws Exception {
        StreamingInsertJob job = new StreamingInsertJob();
        Deencapsulation.setField(job, "properties", Collections.emptyMap());
        Deencapsulation.setField(job, "jobId", 9001L);
        job.setJobStatus(JobStatus.PAUSED);
        Deencapsulation.setField(job, "tvfType", CdcStreamTableValuedFunction.NAME);
        Deencapsulation.setField(job, "createUser", UserIdentity.ROOT);
        job.setExecuteSql("INSERT INTO internal.test_db.target_table SELECT * FROM cdc_stream("
                + "\"type\"=\"postgres\", \"jdbc_url\"=\"jdbc:postgresql://127.0.0.1:5432/source_db\", "
                + "\"table\"=\"source_table\")");

        job.gsonPostProcess();
        JdbcTvfSourceOffsetProvider provider = Deencapsulation.getField(job, "offsetProvider");
        Assertions.assertNull(Deencapsulation.getField(provider, "sourceType"));

        ConnectContext previousContext = ConnectContext.get();
        try (MockedStatic<Env> envMockedStatic = Mockito.mockStatic(Env.class)) {
            Env env = Mockito.mock(Env.class);
            Mockito.when(env.getSqlCacheManager()).thenReturn(new NereidsSqlCacheManager());
            InternalCatalog catalog = Mockito.mock(InternalCatalog.class);
            CatalogMgr catalogMgr = Mockito.mock(CatalogMgr.class);
            Mockito.when(catalog.getName()).thenReturn(InternalCatalog.INTERNAL_CATALOG_NAME);
            Mockito.when(env.getInternalCatalog()).thenReturn(catalog);
            Mockito.when(env.getCatalogMgr()).thenReturn(catalogMgr);
            Mockito.when(catalogMgr.getCatalog(InternalCatalog.INTERNAL_CATALOG_NAME)).thenReturn(catalog);
            envMockedStatic.when(Env::getCurrentEnv).thenReturn(env);
            ConnectContext caller = new ConnectContext();
            caller.setCurrentUserIdentity(UserIdentity.createAnalyzedUserIdentWithIp("alter_user", "%"));
            caller.setAuthenticatedRoles(Collections.singleton("session_role"));
            caller.setThreadLocalInfo();

            // Restored jobs have no cached plan/TVF properties. Parsing must not replace the caller.
            job.validateAlterOffset("{\"lsn\":\"300\"}");

            Assertions.assertSame(caller, ConnectContext.get());
            Assertions.assertEquals(Collections.singleton("session_role"),
                    ConnectContext.get().getAuthenticatedRoles());
            Assertions.assertEquals(JobStatus.PAUSED, job.getJobStatus());
            Assertions.assertThrows(AnalysisException.class,
                    () -> job.validateAlterOffset("{\"file\":\"mysql-bin.000001\",\"pos\":\"154\"}"));

            job.setExecuteSql("INSERT INTO");
            Assertions.assertThrows(ParseException.class, () -> job.initLogicalPlan(true));
            Assertions.assertSame(caller, ConnectContext.get());
        } finally {
            ConnectContext.remove();
            if (previousContext != null) {
                previousContext.setThreadLocalInfo();
            }
        }
    }

    @Test
    public void testFirstSnapshotCommitPersistsImmediately() throws Exception {
        JdbcSourceOffsetProvider provider = new JdbcSourceOffsetProvider();
        provider.getRemainingSplits().add(snapshotSplit("source_table:0"));
        TestStreamingInsertJob job = newJob(provider, 1001L);

        job.commitOffset(snapshotRequest(1001L, "source_table:0", null));

        Assertions.assertEquals(1, job.journalCount);
        Assertions.assertNotNull(job.getOffsetProviderPersist());
    }

    @Test
    public void testSnapshotCommitWithinIntervalDoesNotPersistAgain() throws Exception {
        JdbcSourceOffsetProvider provider = new JdbcSourceOffsetProvider();
        provider.getRemainingSplits().add(snapshotSplit("source_table:0"));
        TestStreamingInsertJob job = newJob(provider, 1003L);
        job.commitOffset(snapshotRequest(1003L, "source_table:0", null));

        provider.getRemainingSplits().add(snapshotSplit("source_table:1"));
        job.commitOffset(snapshotRequest(1003L, "source_table:1", null));

        Assertions.assertEquals(1, job.journalCount);
        Assertions.assertNotNull(job.getOffsetProviderPersist());
    }

    @Test
    public void testBinlogCommitPersistsImmediately() throws Exception {
        JdbcSourceOffsetProvider provider = new JdbcSourceOffsetProvider();
        TestStreamingInsertJob job = newJob(provider, 1002L);

        job.commitOffset(binlogRequest(1002L, "100"));
        job.commitOffset(binlogRequest(1002L, "200"));

        Assertions.assertEquals(2, job.journalCount);
        Assertions.assertNotNull(job.getOffsetProviderPersist());
    }

    @Test
    public void testSnapshotToBinlogTransitionPersistsCompactedState() throws Exception {
        JdbcSourceOffsetProvider provider = new JdbcSourceOffsetProvider();
        provider.getRemainingSplits().add(snapshotSplit("source_table:0"));
        TestStreamingInsertJob job = newJob(provider, 1008L);
        job.commitOffset(snapshotRequest(1008L, "source_table:0", null));
        Assertions.assertEquals(1, job.journalCount);

        job.commitOffset(binlogRequest(1008L, "200"));

        Assertions.assertEquals(2, job.journalCount);
        Assertions.assertFalse(job.getOffsetProviderPersist().contains("source_table:0"));
        Assertions.assertTrue(provider.getFinishedSplits().isEmpty());
        Assertions.assertTrue(provider.getChunkHighWatermarkMap().isEmpty());
    }

    @Test
    public void testSnapshotOffsetPersistsOnNextCommitAfterInterval() throws Exception {
        int oldInterval = Config.streaming_job_snapshot_offset_persist_interval_sec;
        Config.streaming_job_snapshot_offset_persist_interval_sec = 300;
        try {
            JdbcSourceOffsetProvider provider = new JdbcSourceOffsetProvider();
            provider.getRemainingSplits().add(snapshotSplit("source_table:0"));
            TestStreamingInsertJob job = newJob(provider, 1011L);

            job.commitOffset(snapshotRequest(1011L, "source_table:0", null));
            Assertions.assertEquals(1, job.journalCount);
            Deencapsulation.setField(job, "lastOffsetPersistTimeMs",
                    System.currentTimeMillis() - 300_000L);
            provider.getRemainingSplits().add(snapshotSplit("source_table:1"));
            job.commitOffset(snapshotRequest(1011L, "source_table:1", null));

            Assertions.assertEquals(2, job.journalCount);
            Assertions.assertTrue((long) Deencapsulation.getField(job, "lastOffsetPersistTimeMs") > 0L);
        } finally {
            Config.streaming_job_snapshot_offset_persist_interval_sec = oldInterval;
        }
    }

    @Test
    public void testAlterOffsetReplacesSnapshotState() throws Exception {
        JdbcSourceOffsetProvider provider = new JdbcSourceOffsetProvider();
        provider.getRemainingSplits().add(snapshotSplit("source_table:0"));
        TestStreamingInsertJob job = newJob(provider, 1009L);
        job.commitOffset(snapshotRequest(1009L, "source_table:0", null));

        HashMap<String, String> properties = new HashMap<>();
        properties.put(StreamingJobProperties.OFFSET_PROPERTY, "{\"lsn\":\"300\"}");
        alterOffset(job, properties.get(StreamingJobProperties.OFFSET_PROPERTY));

        Assertions.assertTrue(job.getOffsetProviderPersist().contains("300"));
        Assertions.assertTrue(provider.getFinishedSplits().isEmpty());
        Assertions.assertTrue(provider.getChunkHighWatermarkMap().isEmpty());
    }

    @Test
    public void testRunningTaskCannotStartAgain() throws Exception {
        AbstractStreamingTask task = Mockito.spy(new NoopStreamingMultiTblTask(1017L));
        Mockito.doNothing().when(task).before();
        Mockito.doNothing().when(task).run();
        task.execute();
        Assertions.assertEquals(TaskStatus.RUNNING, task.getStatus());
        task.execute();
        Mockito.verify(task).run();
    }

    @Test
    public void testFailedTaskCannotRestartOrBeCanceledTwice() throws Exception {
        AbstractStreamingTask task = Mockito.spy(new NoopStreamingMultiTblTask(1017L));
        Assertions.assertTrue(task.cancel(true, new FailureReason("fetch failed")));
        Assertions.assertTrue(task.getIsCanceled().get());
        Assertions.assertFalse(task.cancel(true, null));
        Mockito.doThrow(new AssertionError("failed task started")).when(task).before();
        task.execute();
        Assertions.assertEquals(TaskStatus.FAILED, task.getStatus());
        Assertions.assertEquals("fetch failed", task.getErrMsg());
    }

    @Test
    public void testEmptyTvfSuccessCannotOverwriteFailure() throws Exception {
        TestStreamingInsertJob job = Mockito.spy(newJob(new S3SourceOffsetProvider(), 1017L));
        StreamingInsertTask task = newRunningTvfTask(job, 1017L);
        StmtExecutor executor = Mockito.mock(StmtExecutor.class);
        Deencapsulation.setField(task, "stmtExecutor", executor);
        FailureReason reason = new FailureReason(InternalErrorCode.GET_REMOTE_DATA_ERROR, "fetch failed");

        try (MockedStatic<Env> envMockedStatic = Mockito.mockStatic(Env.class)) {
            Env env = Mockito.mock(Env.class);
            JobManager<?, ?> manager = Mockito.mock(JobManager.class);
            StreamingTaskManager taskManager = new StreamingTaskManager();
            taskManager.addRunningTask(task);
            envMockedStatic.when(Env::getCurrentEnv).thenReturn(env);
            Mockito.when(env.getJobManager()).thenReturn(manager);
            Mockito.when(manager.getStreamingTaskManager()).thenReturn(taskManager);
            // An empty insert has no transaction lock. Pause while onSuccess is looking up its job.
            Mockito.doAnswer(invocation -> {
                Assertions.assertTrue(job.tryPauseJob(reason));
                return job;
            }).doReturn(job).when(manager).getJob(9001L);

            Assertions.assertFalse(task.onSuccess());
            Assertions.assertEquals(TaskStatus.FAILED, task.getStatus());
            Assertions.assertEquals(JobStatus.PAUSED, job.getJobStatus());
            Assertions.assertSame(reason, job.getFailureReason());
            Assertions.assertEquals(1, job.getFailedTaskCount().get());
            Assertions.assertEquals(0, job.getSucceedTaskCount().get());
            Assertions.assertEquals(0, job.getCanceledTaskCount().get());
            Assertions.assertNull(taskManager.getStreamingInsertTaskById(task.getTaskId()));
            Mockito.verify(executor).cancel(Mockito.any(), Mockito.eq(true));
            Mockito.verify(job, Mockito.never()).createStreamingTask();
        }
    }

    @Test
    public void testMetadataFailureFailsPendingTaskOnce() throws Exception {
        TestStreamingInsertJob job = newJob(new JdbcSourceOffsetProvider(), 1017L);
        AbstractStreamingTask task = new StreamingMultiTblTask(
                9001L, 1017L, null, null, null, null, null, null, null, null);
        job.runningStreamTask = task;
        Assertions.assertEquals(TaskStatus.PENDING, task.getStatus());
        FailureReason reason = new FailureReason(InternalErrorCode.GET_REMOTE_DATA_ERROR, "fetch meta failed");
        Assertions.assertTrue(job.tryPauseJob(reason));
        Assertions.assertFalse(job.tryPauseJob(new FailureReason("late failure")));
        task.before();
        Assertions.assertEquals(JobStatus.PAUSED, job.getJobStatus());
        Assertions.assertSame(reason, job.getFailureReason());
        Assertions.assertEquals(TaskStatus.FAILED, task.getStatus());
        Assertions.assertEquals(reason.getMsg(), task.getErrMsg());
        Assertions.assertNotNull(task.getFinishTimeMs());
        Assertions.assertEquals(1, job.getFailedTaskCount().get());
        Assertions.assertEquals(0, job.getCanceledTaskCount().get());
    }

    @Test
    public void testFilterRatioFailureRejectsLateCommit() throws Exception {
        TestStreamingInsertJob job = newJob(new JdbcSourceOffsetProvider(), 1017L);
        AbstractStreamingTask task = job.getRunningStreamTask();
        Deencapsulation.setField(job, "targetProperties", Map.of("load.max_filter_ratio", "0.1"));
        CommitOffsetRequest request = binlogRequest(1017L, "110");
        request.setScannedRows(10L);
        request.setFilteredRows(2L);
        Assertions.assertThrows(JobException.class, () -> job.commitOffset(request));
        job.commitOffset(request);
        Assertions.assertEquals(JobStatus.PAUSED, job.getJobStatus());
        Assertions.assertEquals(InternalErrorCode.TOO_MANY_FAILURE_ROWS_ERR, job.getFailureReason().getCode());
        Assertions.assertEquals(TaskStatus.FAILED, task.getStatus());
        Assertions.assertEquals(job.getFailureReason().getMsg(), task.getErrMsg());
        Assertions.assertEquals(1, job.getFailedTaskCount().get());
        Assertions.assertEquals(0, job.getCanceledTaskCount().get());
    }

    @Test
    public void testSchedulerFailurePausesActiveJob() throws Exception {
        TestStreamingInsertJob job = newJob(new JdbcSourceOffsetProvider(), 1017L);
        StreamingJobSchedulerTask scheduler = job.createTasks(TaskType.STREAMING, null).get(0);
        scheduler.setErrMsg("scheduler failed");
        job.onTaskFail(scheduler);

        Assertions.assertTrue(job.getRunningTasks().isEmpty());
        Assertions.assertEquals(JobStatus.PAUSED, job.getJobStatus());
        Assertions.assertEquals("scheduler failed", job.getFailureReason().getMsg());
        Assertions.assertEquals(TaskStatus.FAILED, job.getRunningStreamTask().getStatus());
        Assertions.assertEquals(1, job.getFailedTaskCount().get());
        Assertions.assertEquals(0, job.getCanceledTaskCount().get());
    }

    @Test
    public void testLateSchedulerFailureKeepsManualPause() throws Exception {
        TestStreamingInsertJob job = newJob(new JdbcSourceOffsetProvider(), 1017L);
        StreamingJobSchedulerTask scheduler = job.createTasks(TaskType.STREAMING, null).get(0);
        scheduler.before();
        FailureReason manual = new FailureReason(InternalErrorCode.MANUAL_PAUSE_ERR, "paused");
        job.alterJobStatusManually(JobStatus.PAUSED, manual);

        scheduler.setErrMsg("late scheduler failure");
        job.onTaskFail(scheduler);
        Assertions.assertTrue(job.getRunningTasks().isEmpty());
        new StreamingJobSchedulerTask(job).run();
        Assertions.assertSame(manual, job.getFailureReason());
        Assertions.assertEquals(JobStatus.PAUSED, job.getJobStatus());
        Assertions.assertEquals(0, job.getAutoResumeCount());
    }

    @Test
    public void testManualPauseWinsOverLateFailure() throws Exception {
        TestStreamingInsertJob job = Mockito.spy(newJob(new JdbcSourceOffsetProvider(), 1017L));
        AbstractStreamingTask task = Mockito.spy(job.getRunningStreamTask());
        job.runningStreamTask = task;
        job.setFailureReason(new FailureReason("connection reset"));
        FailureReason manual = new FailureReason(InternalErrorCode.MANUAL_PAUSE_ERR, "paused");
        Mockito.doAnswer(invocation -> {
            Mockito.verify(task, Mockito.never()).releaseRemoteReader();
            Assertions.assertSame(manual, job.getFailureReason());
            new StreamingJobSchedulerTask(job).run();
            return invocation.callRealMethod();
        }).doCallRealMethod().when(job).logUpdateOperation();

        job.alterJobStatusManually(JobStatus.PAUSED, manual);
        Assertions.assertEquals(1, job.journalCount);
        Mockito.verify(task).releaseRemoteReader();
        Assertions.assertEquals(JobStatus.PAUSED, job.getJobStatus());
        Assertions.assertEquals(0, job.getAutoResumeCount());
        assertLateFailureUnregistersTask(job, task);
        Assertions.assertSame(manual, job.getFailureReason());
        Assertions.assertEquals(TaskStatus.CANCELED, task.getStatus());
        Assertions.assertEquals(0, job.getFailedTaskCount().get());
        Assertions.assertEquals(1, job.getCanceledTaskCount().get());

        job.alterJobStatusManually(JobStatus.PENDING, null);
        Assertions.assertEquals(JobStatus.PENDING, job.getJobStatus());
        Assertions.assertNull(job.getFailureReason());
        FailureReason metadataError = new FailureReason(InternalErrorCode.GET_REMOTE_DATA_ERROR, "fetch failed");
        Assertions.assertTrue(job.tryPauseJob(metadataError));
        Assertions.assertSame(metadataError, job.getFailureReason());

        // The failure can win the job lock after the manual PAUSE passed JobManager's status check.
        job.alterJobStatusManually(JobStatus.PAUSED, manual);
        Assertions.assertSame(manual, job.getFailureReason());
    }

    @Test
    public void testLateFailureDoesNotPauseNextTask() throws Exception {
        TestStreamingInsertJob job = newJob(new JdbcSourceOffsetProvider(), 1018L);
        AbstractStreamingTask previous = Mockito.spy(new NoopStreamingMultiTblTask(1017L));
        Mockito.doNothing().when(previous).before();
        Mockito.doThrow(new JobException("timeout")).when(previous).run();
        Mockito.doAnswer(invocation -> {
            // The commit wins before the worker can report its dispatch failure.
            Assertions.assertTrue(previous.tryMarkSuccess());
            assertLateFailureUnregistersTask(job, previous);
            return null;
        }).when(previous).onFail("timeout");
        previous.execute();
        Assertions.assertEquals(TaskStatus.SUCCESS, previous.getStatus());
        Assertions.assertNull(previous.getErrMsg());
        Assertions.assertEquals(JobStatus.RUNNING, job.getJobStatus());
        Assertions.assertEquals(TaskStatus.RUNNING, job.getRunningStreamTask().getStatus());
        Assertions.assertEquals(0, job.getFailedTaskCount().get());
    }

    @Test
    public void testSuccessfulRetryLeavesTaskErrorEmpty() throws Exception {
        StreamingInsertTask task = Mockito.spy(new StreamingInsertTask(9001L, 1017L, "",
                new S3SourceOffsetProvider(), "test_db", null, Collections.emptyMap(), UserIdentity.ROOT, null));
        Mockito.doNothing().when(task).before();
        Mockito.doThrow(new JobException("transient failure")).doNothing().when(task).run();
        Mockito.doAnswer(invocation -> task.tryMarkSuccess()).when(task).onSuccess();

        task.execute();

        Mockito.verify(task, Mockito.times(2)).run();
        Assertions.assertEquals(TaskStatus.SUCCESS, task.getStatus());
        Assertions.assertNull(task.getErrMsg());
    }

    @Test
    public void testRetryErrorCannotOverwriteFailure() throws Exception {
        TestStreamingInsertJob job = newJob(new JdbcSourceOffsetProvider(), 1017L);
        AbstractStreamingTask task = Mockito.spy(new NoopStreamingMultiTblTask(1017L));
        job.runningStreamTask = task;
        task.noRetry = false;
        Mockito.doNothing().when(task).before();
        Mockito.doThrow(new JobException("retry")).doAnswer(invocation -> {
            Assertions.assertNull(task.getErrMsg());
            job.tryPauseJob(new FailureReason("fetch failed"));
            throw new JobException("late error");
        }).when(task).run();
        task.execute();
        Mockito.verify(task, Mockito.times(2)).closeOrReleaseResources(); // Once for retry and once for pause.
        Mockito.verify(task).releaseRemoteReader();
        Assertions.assertEquals(1, job.getFailedTaskCount().get());
        Assertions.assertEquals("fetch failed", task.getErrMsg());
        Assertions.assertEquals(TaskStatus.FAILED, task.getStatus());
    }

    @Test
    public void testFailureBeforeTaskCreationOnlyPausesJob() throws Exception {
        TestStreamingInsertJob job = newJob(new JdbcSourceOffsetProvider(), 1017L);
        job.setJobStatus(JobStatus.PENDING);
        Deencapsulation.setField(job, "runningStreamTask", null);
        Assertions.assertTrue(job.tryPauseJob(new FailureReason("advance splits failed")));
        Assertions.assertEquals(JobStatus.PAUSED, job.getJobStatus());
        Assertions.assertEquals(0, job.getFailedTaskCount().get());
        Assertions.assertEquals(0, job.getCanceledTaskCount().get());
    }

    @Test
    public void testNaturalFinishPersistsFinalState() throws Exception {
        TestStreamingInsertJob job = newJob(new EndJdbcSourceOffsetProvider(), 1012L);
        NoopStreamingMultiTblTask task =
                (NoopStreamingMultiTblTask) Deencapsulation.getField(job, "runningStreamTask");

        try (MockedStatic<Env> envMockedStatic = Mockito.mockStatic(Env.class)) {
            Env env = Mockito.mock(Env.class);
            JobManager<?, ?> jobManager = Mockito.mock(JobManager.class);
            StreamingTaskManager streamingTaskManager = Mockito.mock(StreamingTaskManager.class);
            GlobalTransactionMgrIface transactionMgr = Mockito.mock(GlobalTransactionMgrIface.class);
            TxnStateCallbackFactory callbackFactory = Mockito.mock(TxnStateCallbackFactory.class);
            envMockedStatic.when(Env::getCurrentEnv).thenReturn(env);
            envMockedStatic.when(Env::getCurrentGlobalTransactionMgr).thenReturn(transactionMgr);
            Mockito.when(env.getJobManager()).thenReturn(jobManager);
            Mockito.when(jobManager.getStreamingTaskManager()).thenReturn(streamingTaskManager);
            Mockito.when(transactionMgr.getCallbackFactory()).thenReturn(callbackFactory);

            long beforeFinish = System.currentTimeMillis();
            Deencapsulation.setField(job, "tolerateSchemaChange", true);
            job.onStreamTaskSuccess(task);

            Assertions.assertFalse(job.isTolerateSchemaChange());
            Assertions.assertEquals(JobStatus.FINISHED, job.getJobStatus());
            Assertions.assertTrue(job.getFinishTimeMs() >= beforeFinish);
            Assertions.assertEquals(1, job.journalCount);
            Mockito.verify(callbackFactory).removeCallback(9001L);
        }
    }

    @Test
    public void testSuccessfulTaskClearsSchemaChangeToleranceBeforeNextTask() throws Exception {
        TestStreamingInsertJob job = Mockito.spy(newJob(new S3SourceOffsetProvider(), 1017L));
        StreamingInsertTask task = newRunningTvfTask(job, 1017L);
        StreamingInsertTask nextTask = Mockito.mock(StreamingInsertTask.class);
        ReentrantReadWriteLock jobLock = Deencapsulation.getField(job, "lock");
        Mockito.doAnswer(invocation -> {
            Assertions.assertEquals(1, jobLock.getWriteHoldCount());
            Assertions.assertFalse(job.isTolerateSchemaChange());
            return nextTask;
        }).when(job).createStreamingTask();
        Deencapsulation.setField(job, "tolerateSchemaChange", true);

        try (MockedStatic<Env> envMockedStatic = Mockito.mockStatic(Env.class)) {
            Env env = Mockito.mock(Env.class);
            JobManager<?, ?> jobManager = Mockito.mock(JobManager.class);
            StreamingTaskManager streamingTaskManager = Mockito.mock(StreamingTaskManager.class);
            envMockedStatic.when(Env::getCurrentEnv).thenReturn(env);
            Mockito.when(env.getJobManager()).thenReturn(jobManager);
            Mockito.when(jobManager.getStreamingTaskManager()).thenReturn(streamingTaskManager);

            // A normal insert carries the write lock from beforeCommitted into the success callback.
            job.writeLock();
            Assertions.assertTrue(job.onStreamTaskSuccess(task));
            Assertions.assertEquals(0, jobLock.getWriteHoldCount());
            Assertions.assertEquals(TaskStatus.SUCCESS, task.getStatus());
            Assertions.assertFalse(job.isTolerateSchemaChange());
            Assertions.assertEquals(JobStatus.RUNNING, job.getJobStatus());
            Assertions.assertSame(nextTask, Deencapsulation.getField(job, "runningStreamTask"));
            Mockito.verify(streamingTaskManager).removeRunningTask(task);

            Assertions.assertFalse(job.onStreamTaskSuccess(task));
            Assertions.assertEquals(1, job.getSucceedTaskCount().get());
            Mockito.verify(streamingTaskManager, Mockito.never()).removeRunningTask(nextTask);
        }
    }

    @Test
    public void testS3OnceLastBatchFinishesOnlyAfterSuccess() throws Exception {
        StreamingJobProperties properties = new StreamingJobProperties(Map.of("s3.ingestion_mode", "ONE_TIME"));
        TestStreamingInsertJob failedJob = newJob(new S3SourceOffsetProvider(properties), 1017L);
        NoopStreamingMultiTblTask failedTask =
                (NoopStreamingMultiTblTask) Deencapsulation.getField(failedJob, "runningStreamTask");
        S3Offset failedOffset = new S3Offset();
        failedOffset.setLastBatch(true);
        Deencapsulation.setField(failedTask, "runningOffset", failedOffset);

        TestStreamingInsertJob succeededJob = newJob(new S3SourceOffsetProvider(properties), 1018L);
        NoopStreamingMultiTblTask succeededTask =
                (NoopStreamingMultiTblTask) Deencapsulation.getField(succeededJob, "runningStreamTask");
        S3Offset succeededOffset = new S3Offset();
        succeededOffset.setEndFile("data/b.csv");
        succeededOffset.setLastBatch(true);
        Deencapsulation.setField(succeededTask, "runningOffset", succeededOffset);

        try (MockedStatic<Env> envMockedStatic = Mockito.mockStatic(Env.class)) {
            Env env = Mockito.mock(Env.class);
            JobManager<?, ?> jobManager = Mockito.mock(JobManager.class);
            StreamingTaskManager streamingTaskManager = Mockito.mock(StreamingTaskManager.class);
            GlobalTransactionMgrIface transactionMgr = Mockito.mock(GlobalTransactionMgrIface.class);
            TxnStateCallbackFactory callbackFactory = Mockito.mock(TxnStateCallbackFactory.class);
            envMockedStatic.when(Env::getCurrentEnv).thenReturn(env);
            envMockedStatic.when(Env::getCurrentGlobalTransactionMgr).thenReturn(transactionMgr);
            Mockito.when(env.getJobManager()).thenReturn(jobManager);
            Mockito.when(jobManager.getStreamingTaskManager()).thenReturn(streamingTaskManager);
            Mockito.when(transactionMgr.getCallbackFactory()).thenReturn(callbackFactory);

            Assertions.assertEquals(JobStatus.RUNNING, failedJob.getJobStatus());
            Assertions.assertFalse(failedJob.hasReachedEnd());
            Mockito.doReturn(failedJob).when(jobManager).getJob(9001L);
            failedTask.onFail("failed");
            failedTask.onFail("duplicate");
            Assertions.assertEquals(TaskStatus.FAILED, failedTask.getStatus());
            Assertions.assertEquals("failed", failedTask.getErrMsg());
            Assertions.assertEquals(1, failedJob.getFailedTaskCount().get());
            Assertions.assertEquals(0, failedJob.getCanceledTaskCount().get());
            Assertions.assertEquals(JobStatus.PAUSED, failedJob.getJobStatus());
            Assertions.assertEquals(0, failedJob.journalCount);

            Assertions.assertEquals(JobStatus.RUNNING, succeededJob.getJobStatus());
            Assertions.assertFalse(succeededJob.hasReachedEnd());
            Deencapsulation.invoke(succeededJob, "updateJobStatisticAndOffset",
                    new StreamingTaskTxnCommitAttachment(9001L, 1018L, 0, 0, 0, 0, 0,
                            succeededOffset.toSerializedJson()), false);
            succeededJob.onStreamTaskSuccess(succeededTask);
            Assertions.assertEquals(JobStatus.FINISHED, succeededJob.getJobStatus());
            Assertions.assertEquals(1, succeededJob.journalCount);
        }
    }

    @Test
    public void testRecoveredSourceFinishesBeforeCreatingTask() throws Exception {
        TestStreamingInsertJob job = newJob(new EndJdbcSourceOffsetProvider(), 1019L);
        job.setJobStatus(JobStatus.PENDING);
        Deencapsulation.setField(job, "runningStreamTask", null);
        job.setJobRuntimeMsg("will retry");

        try (MockedStatic<Env> envMockedStatic = Mockito.mockStatic(Env.class)) {
            GlobalTransactionMgrIface transactionMgr = Mockito.mock(GlobalTransactionMgrIface.class);
            TxnStateCallbackFactory callbackFactory = Mockito.mock(TxnStateCallbackFactory.class);
            envMockedStatic.when(Env::getCurrentGlobalTransactionMgr).thenReturn(transactionMgr);
            Mockito.when(transactionMgr.getCallbackFactory()).thenReturn(callbackFactory);

            Assertions.assertTrue(job.tryFinishJob());
        }

        Assertions.assertEquals(JobStatus.FINISHED, job.getJobStatus());
        Assertions.assertNull(job.getRunningStreamTask());
        Assertions.assertEquals("", job.getJobRuntimeMsg());
        Assertions.assertEquals(1, job.journalCount);
    }

    @Test
    public void testCloudReplayRefreshesPersistedOffset() {
        Map<String, String> properties = Map.of("s3.ingestion_mode", "ONE_TIME");
        S3SourceOffsetProvider provider = new S3SourceOffsetProvider(new StreamingJobProperties(properties));
        StreamingInsertJob job = new StreamingInsertJob();
        job.offsetProvider = provider;
        job.setJobStatus(JobStatus.PENDING);
        Deencapsulation.setField(job, "properties", properties);
        Deencapsulation.setField(job, "tvfType", "s3");
        job.setOffsetProviderPersist("{\"endFile\":\"data/a.csv\"}");
        S3Offset offset = new S3Offset();
        offset.setEndFile("data/b.csv");
        offset.setLastBatch(true);
        StreamingTaskTxnCommitAttachment attachment = new StreamingTaskTxnCommitAttachment(
                9001L, 1020L, 0, 0, 0, 0, 0, offset.toSerializedJson());

        Deencapsulation.invoke(job, "updateCloudJobStatisticAndOffset", attachment, true);

        Assertions.assertEquals(provider.getPersistInfo(), job.getOffsetProviderPersist());
        Assertions.assertTrue(job.getOffsetProviderPersist().contains("data/b.csv"));
        StreamingInsertJob recovered = GsonUtils.GSON.fromJson(
                GsonUtils.GSON.toJson(job), StreamingInsertJob.class);
        Assertions.assertEquals(JobStatus.PENDING, recovered.getJobStatus());
        Assertions.assertTrue(recovered.hasReachedEnd());
        Assertions.assertFalse(recovered.hasMoreDataToConsume());
    }

    @Test
    public void testCloudReplayDoesNotFetchProgressAndPendingFailurePreventsDispatch() throws Exception {
        TestStreamingInsertJob job = Mockito.spy(newJob(new S3SourceOffsetProvider(), 1021L));
        Deencapsulation.setField(job, "tvfType", S3TableValuedFunction.NAME);
        Deencapsulation.setField(job, "runningStreamTask", null);
        job.offsetProvider.restoreFromPersistInfo("{\"endFile\":\"data/a.csv\"}");
        StreamingInsertJob replayJob = new StreamingInsertJob();
        Deencapsulation.setField(replayJob, "jobId", 9001L);
        Deencapsulation.setField(replayJob, "properties", new HashMap<String, String>());
        Deencapsulation.setField(replayJob, "tvfType", S3TableValuedFunction.NAME);
        replayJob.setJobStatus(JobStatus.PAUSED);
        replayJob.getProperties().put(StreamingJobProperties.OFFSET_PROPERTY, "{\"fileName\":\"data/b.csv\"}");
        replayJob.setOffsetProviderPersist("{\"endFile\":\"data/b.csv\"}");
        replayJob.getJobStatistic().setScannedRows(10);
        replayJob.getJobStatistic().setLoadBytes(218);
        replayJob.getJobStatistic().setFileNumber(1);
        replayJob.getJobStatistic().setFileSize(138);
        replayJob.getJobStatistic().setFilteredRows(2);
        StreamingInsertJob replayRecord = GsonUtils.GSON.fromJson(
                GsonUtils.GSON.toJson(replayJob, StreamingInsertJob.class), StreamingInsertJob.class);
        Mockito.doThrow(new JobException("MS unavailable")).when(job).replayOnCloudMode();

        try (MockedStatic<Config> config = Mockito.mockStatic(Config.class)) {
            config.when(Config::isCloudMode).thenReturn(true);

            job.replayOnUpdated(replayRecord);

            Mockito.verify(job, Mockito.never()).replayOnCloudMode();
            Assertions.assertEquals(JobStatus.PAUSED, job.getJobStatus());
            Assertions.assertEquals("{\"endFile\":\"data/b.csv\"}", job.getOffsetProviderPersist());
            Assertions.assertEquals("{\"fileName\":\"data/b.csv\"}", job.offsetProvider.getShowCurrentOffset());
            Assertions.assertEquals(replayJob.getJobStatistic().toJson(), job.getJobStatistic().toJson());

            job.setJobStatus(JobStatus.PENDING);
            new StreamingJobSchedulerTask(job).run();

            Mockito.verify(job).replayOnCloudMode();
            Assertions.assertEquals(JobStatus.PAUSED, job.getJobStatus());
            Assertions.assertTrue(job.getFailureReason().getMsg().contains("MS unavailable"));
            Mockito.verify(job, Mockito.never()).replayOffsetProviderIfNeed();
            Mockito.verify(job, Mockito.never()).createStreamingTask();
        }
    }

    @Test
    public void testReplayUpdatedRestoresFinalStateAndRemovesCallback() {
        TestStreamingInsertJob job = newJob(new JdbcSourceOffsetProvider(), 1013L);
        TestStreamingInsertJob replayJob = newJob(new JdbcSourceOffsetProvider(), 1014L);
        replayJob.setJobStatus(JobStatus.FINISHED);
        replayJob.setFinishTimeMs(1234L);

        try (MockedStatic<Env> envMockedStatic = Mockito.mockStatic(Env.class)) {
            GlobalTransactionMgrIface transactionMgr = Mockito.mock(GlobalTransactionMgrIface.class);
            TxnStateCallbackFactory callbackFactory = Mockito.mock(TxnStateCallbackFactory.class);
            envMockedStatic.when(Env::getCurrentGlobalTransactionMgr).thenReturn(transactionMgr);
            Mockito.when(transactionMgr.getCallbackFactory()).thenReturn(callbackFactory);

            job.replayOnUpdated(replayJob);

            Assertions.assertEquals(JobStatus.FINISHED, job.getJobStatus());
            Assertions.assertEquals(1234L, job.getFinishTimeMs());
            Mockito.verify(callbackFactory).removeCallback(9001L);
        }
    }

    @Test
    public void testReplayUpdatedRestoresStartTime() {
        TestStreamingInsertJob job = newJob(new JdbcSourceOffsetProvider(), 1015L);
        TestStreamingInsertJob replayJob = newJob(new JdbcSourceOffsetProvider(), 1016L);
        replayJob.setStartTimeMs(1234L);

        job.replayOnUpdated(replayJob);

        Assertions.assertEquals(1234L, job.getStartTimeMs());
    }

    @Test
    public void testTvfJobImageRestoresFirstBinlogAfterSnapshotCommit() throws Exception {
        Map<String, String> source = new HashMap<>();
        source.put(DataSourceConfigKeys.TYPE, "postgres");
        source.put(DataSourceConfigKeys.JDBC_URL, "jdbc:postgresql://127.0.0.1:5432/source_db");
        source.put(DataSourceConfigKeys.SCHEMA, "public");
        source.put(DataSourceConfigKeys.TABLE, "orders");
        source.put(DataSourceConfigKeys.OFFSET, DataSourceConfigKeys.OFFSET_INITIAL);
        for (boolean compact : new boolean[] {false, true}) {
            StreamingInsertJob job = new StreamingInsertJob();
            job.setJobId(9001L);
            job.setJobStatus(JobStatus.RUNNING);
            Deencapsulation.setField(job, "tvfType", CdcStreamTableValuedFunction.NAME);
            Deencapsulation.setField(job, "syncTables", Collections.singletonList("orders"));
            job.offsetProvider = new JdbcTvfSourceOffsetProvider();
            job.offsetProvider.ensureInitialized(job.getJobId(), source);

            String progress = compact ? "[{\"splitId\":\"public.orders:1\",\"lsn\":\"100\",\"_compact\":\"1\"}]"
                    : "[{\"splitId\":\"public.orders:0\",\"lsn\":\"100\"},"
                            + "{\"splitId\":\"public.orders:1\",\"lsn\":\"200\"}]";
            TransactionState txn = Mockito.mock(TransactionState.class);
            Mockito.when(txn.getTxnCommitAttachment()).thenReturn(new StreamingTaskTxnCommitAttachment(
                    job.getJobId(), 1017L, 2L, 0L, 0L, 0L, 0L, progress));
            job.replayOnCommitted(txn);

            ByteArrayOutputStream image = new ByteArrayOutputStream();
            job.write(new DataOutputStream(image));
            StreamingInsertJob restored = (StreamingInsertJob) AbstractJob.readFields(
                    new DataInputStream(new ByteArrayInputStream(image.toByteArray())));
            Assertions.assertEquals(job.getOffsetProviderPersist(), restored.getOffsetProviderPersist());
            JdbcTvfSourceOffsetProvider provider = (JdbcTvfSourceOffsetProvider) restored.offsetProvider;
            Assertions.assertNull(provider.getCurrentOffset());
            Deencapsulation.setField(restored, "originTvfProps", source);

            SnapshotSplit first = new SnapshotSplit("public.orders:0", "public.orders",
                    Collections.singletonList("id"), null, new Object[] {10}, null);
            SnapshotSplit last = new SnapshotSplit("public.orders:1", "public.orders",
                    Collections.singletonList("id"), new Object[] {10}, null, null);
            try (MockedStatic<StreamingJobUtils> utils = Mockito.mockStatic(StreamingJobUtils.class)) {
                utils.when(() -> StreamingJobUtils.restoreSplitsToJob(job.getJobId()))
                        .thenReturn(Collections.singletonMap("orders", Arrays.asList(first, last)));
                restored.replayOffsetProviderIfNeed();
            }

            JdbcOffset next = (JdbcOffset) provider.getNextOffset(null, source);
            Assertions.assertFalse(next.snapshotSplit());
            BinlogSplit binlog = (BinlogSplit) next.getSplits().get(0);
            List<SnapshotSplit> finished = binlog.getFinishedSplits();
            Assertions.assertNotNull(finished);
            Assertions.assertEquals(2, finished.size());
            Assertions.assertEquals("public.orders:0", finished.get(0).getSplitId());
            Assertions.assertArrayEquals(new Object[] {10}, finished.get(0).getSplitEnd());
            Assertions.assertEquals(Collections.singletonMap("lsn", "100"), finished.get(0).getHighWatermark());
            Assertions.assertEquals("public.orders:1", finished.get(1).getSplitId());
            Assertions.assertArrayEquals(new Object[] {10}, finished.get(1).getSplitStart());
            Assertions.assertEquals(Collections.singletonMap("lsn", compact ? "100" : "200"),
                    finished.get(1).getHighWatermark());
        }
    }

    @Test
    public void testReplayUpdatedPreservesTablesWhenMissing() {
        TestStreamingInsertJob job = newJob(new JdbcSourceOffsetProvider(), 1015L);
        Deencapsulation.setField(job, "syncTables", List.of("retained", "added"));
        TestStreamingInsertJob replayJob = newJob(new JdbcSourceOffsetProvider(), 1016L);

        job.replayOnUpdated(replayJob);
        Assertions.assertEquals(List.of("retained", "added"), job.getSyncTables());

        Deencapsulation.setField(replayJob, "syncTables", List.of("retained", "next"));
        job.replayOnUpdated(replayJob);
        Assertions.assertEquals(List.of("retained", "next"), job.getSyncTables());
    }

    @Test
    public void testReplayUpdatedRestoresProgressWithoutReapplyingAlterOffset() throws Exception {
        S3SourceOffsetProvider provider = new S3SourceOffsetProvider();
        StreamingInsertJob job = new StreamingInsertJob();
        Deencapsulation.setField(job, "jobId", 9001L);
        Deencapsulation.setField(job, "offsetProvider", provider);
        Deencapsulation.setField(job, "properties", new HashMap<String, String>());
        Deencapsulation.setField(job, "jobProperties", new StreamingJobProperties(job.getProperties()));
        Deencapsulation.setField(job, "tvfType", S3TableValuedFunction.NAME);
        alterOffset(job, "{\"fileName\":\"100.csv\"}");

        TransactionState txnState = Mockito.mock(TransactionState.class);
        Mockito.when(txnState.getTxnCommitAttachment()).thenReturn(new StreamingTaskTxnCommitAttachment(
                9001L, 1017L, 0L, 0L, 0L, 0L, 0L, "{\"endFile\":\"500.csv\"}"));
        job.replayOnCommitted(txnState);
        job.setJobStatus(JobStatus.PAUSED);
        StreamingInsertJob pauseRecord = GsonUtils.GSON.fromJson(GsonUtils.GSON.toJson(job), StreamingInsertJob.class);

        job.replayOnUpdated(pauseRecord);

        Assertions.assertEquals("{\"fileName\":\"500.csv\"}", provider.getShowCurrentOffset());
        Assertions.assertTrue(job.getOffsetProviderPersist().contains("500.csv"));
        StreamingInsertJob restored = GsonUtils.GSON.fromJson(GsonUtils.GSON.toJson(job), StreamingInsertJob.class);
        Assertions.assertTrue(restored.getOffsetProviderPersist().contains("500.csv"));
        SourceOffsetProvider restoredProvider = Deencapsulation.getField(restored, "offsetProvider");
        Assertions.assertEquals("{\"fileName\":\"500.csv\"}", restoredProvider.getShowCurrentOffset());

        alterOffset(pauseRecord, "{\"fileName\":\"100.csv\"}");
        job.replayOnUpdated(pauseRecord);
        Assertions.assertEquals("{\"fileName\":\"100.csv\"}", provider.getShowCurrentOffset());
    }


    @Test
    public void testCloudFromToAlterOffsetDoesNotResetMsProgress() throws Exception {
        JdbcSourceOffsetProvider provider = new JdbcSourceOffsetProvider(
                9001L, DataSourceType.POSTGRES, Collections.emptyMap());
        TestStreamingInsertJob job = newJob(provider, 1022L);
        Deencapsulation.setField(job, "dbId", 1L);
        MetaServiceProxy ms = Mockito.mock(MetaServiceProxy.class);
        Mockito.when(ms.resetStreamingJobOffset(Mockito.any())).thenReturn(
                Cloud.ResetStreamingJobOffsetResponse.newBuilder()
                        .setStatus(Cloud.MetaServiceResponseStatus.newBuilder().setCode(Cloud.MetaServiceCode.OK))
                        .build());
        try (MockedStatic<Config> config = Mockito.mockStatic(Config.class);
                MockedStatic<MetaServiceProxy> proxy = Mockito.mockStatic(MetaServiceProxy.class);
                MockedStatic<FrontendOptions> frontend = Mockito.mockStatic(FrontendOptions.class)) {
            config.when(Config::isCloudMode).thenReturn(true);
            proxy.when(MetaServiceProxy::getInstance).thenReturn(ms);
            frontend.when(FrontendOptions::getLocalHostAddressCached).thenReturn("127.0.0.1");

            alterOffset(job, "{\"lsn\":\"1001\"}");

            Assertions.assertEquals("1001", parsePersistedLsn(job));
            Assertions.assertEquals(1, job.journalCount);
            Mockito.verifyNoInteractions(ms);
        }
    }

    @Test
    public void testCloudFromToRecoveryIgnoresStaleMsProgress() throws Exception {
        for (int recovery = 0; recovery < 3; recovery++) {
            JdbcSourceOffsetProvider provider = new JdbcSourceOffsetProvider(
                    9001L, DataSourceType.POSTGRES, Collections.emptyMap());
            TestStreamingInsertJob job = newJob(provider, 1023L);
            Deencapsulation.setField(job, "dbId", 1L);
            Deencapsulation.setField(job, "dataSourceType", DataSourceType.POSTGRES);
            Deencapsulation.setField(job, "sourceProperties",
                    Map.of(DataSourceConfigKeys.JDBC_URL, "jdbc:postgresql://127.0.0.1:5432/source_db"));
            // Reproduce a historical ALTER checkpoint, followed by successful consumption.
            alterOffset(job, "{\"lsn\":\"1001\"}");
            job.setJobStatus(JobStatus.RUNNING);
            job.commitOffset(binlogRequest(1023L, "1100"));
            job.setJobStatus(JobStatus.PAUSED);
            String persisted = job.getOffsetProviderPersist();
            StreamingInsertJob imageJob = new StreamingInsertJob();
            Deencapsulation.setField(imageJob, "jobId", 9001L);
            Deencapsulation.setField(imageJob, "dbId", 1L);
            Deencapsulation.setField(imageJob, "dataSourceType", DataSourceType.POSTGRES);
            Deencapsulation.setField(imageJob, "sourceProperties", job.getSourceProperties());
            Deencapsulation.setField(imageJob, "properties", new HashMap<>(job.getProperties()));
            imageJob.setJobStatus(JobStatus.PAUSED);
            imageJob.setOffsetProviderPersist(persisted);
            StreamingInsertJob record = GsonUtils.GSON.fromJson(
                    GsonUtils.GSON.toJson(imageJob, StreamingInsertJob.class), StreamingInsertJob.class);
            StreamingInsertJob recovering;
            if (recovery == 0) {
                recovering = job;
            } else if (recovery == 1) {
                // Restart from an image containing the latest checkpoint and the old property.
                recovering = record;
            } else {
                // Replay an update journal onto an earlier job state.
                recovering = newJob(new JdbcSourceOffsetProvider(
                        9001L, DataSourceType.POSTGRES, Collections.emptyMap()), 1023L);
                Deencapsulation.setField(recovering, "dbId", 1L);
                recovering.replayOnUpdated(record);
            }
            StreamingInsertJob resumed = Mockito.spy(recovering);
            Deencapsulation.setField(resumed, "dataSourceType", DataSourceType.POSTGRES);
            Mockito.doNothing().when(resumed).advanceSplitsIfNeed();
            Mockito.doNothing().when(resumed).logUpdateOperation();
            Mockito.doReturn(new NoopStreamingMultiTblTask(1024L)).when(resumed).createStreamingTask();
            MetaServiceProxy ms = Mockito.mock(MetaServiceProxy.class);
            Mockito.when(ms.getStreamingTaskCommitAttach(Mockito.any())).thenReturn(
                    cloudProgress("[{\"splitId\":\"binlog-split\",\"lsn\":\"1001\"}]"));
            try (MockedStatic<Config> config = Mockito.mockStatic(Config.class);
                    MockedStatic<MetaServiceProxy> proxy = Mockito.mockStatic(MetaServiceProxy.class);
                    MockedStatic<FrontendOptions> frontend = Mockito.mockStatic(FrontendOptions.class)) {
                config.when(Config::isCloudMode).thenReturn(true);
                proxy.when(MetaServiceProxy::getInstance).thenReturn(ms);
                frontend.when(FrontendOptions::getLocalHostAddressCached).thenReturn("127.0.0.1");
                AlterJobCommand command = new AlterJobCommand("test_job", Map.of("max_interval", "60"),
                        null, null, null, Collections.emptyMap(), Collections.emptyMap());
                resumed.alterJob(command);
                resumed.setJobStatus(JobStatus.PENDING);

                new StreamingJobSchedulerTask(resumed).run();

                Assertions.assertEquals(JobStatus.RUNNING, resumed.getJobStatus());
                Assertions.assertEquals(persisted, resumed.getOffsetProviderPersist());
                JdbcSourceOffsetProvider restored = Deencapsulation.getField(resumed, "offsetProvider");
                Assertions.assertEquals("1100",
                        GsonUtils.GSON.fromJson(restored.getShowCurrentOffset(), Map.class).get("lsn"));
                Assertions.assertEquals("{\"lsn\":\"1001\"}",
                        resumed.getProperties().get(StreamingJobProperties.OFFSET_PROPERTY));
                Mockito.verifyNoInteractions(ms);
            }
        }
    }

    @Test
    public void testCloudTvfStillResetsAndRestoresMsProgress() throws Exception {
        TestStreamingInsertJob job = newJob(new S3SourceOffsetProvider(), 1025L);
        Deencapsulation.setField(job, "dbId", 1L);
        Deencapsulation.setField(job, "tvfType", S3TableValuedFunction.NAME);
        MetaServiceProxy ms = Mockito.mock(MetaServiceProxy.class);
        Mockito.when(ms.resetStreamingJobOffset(Mockito.any())).thenReturn(
                Cloud.ResetStreamingJobOffsetResponse.newBuilder()
                        .setStatus(Cloud.MetaServiceResponseStatus.newBuilder().setCode(Cloud.MetaServiceCode.OK))
                        .build());
        Mockito.when(ms.getStreamingTaskCommitAttach(Mockito.any())).thenReturn(
                cloudProgress("{\"endFile\":\"1100.csv\"}"));
        try (MockedStatic<Config> config = Mockito.mockStatic(Config.class);
                MockedStatic<MetaServiceProxy> proxy = Mockito.mockStatic(MetaServiceProxy.class);
                MockedStatic<FrontendOptions> frontend = Mockito.mockStatic(FrontendOptions.class)) {
            config.when(Config::isCloudMode).thenReturn(true);
            proxy.when(MetaServiceProxy::getInstance).thenReturn(ms);
            frontend.when(FrontendOptions::getLocalHostAddressCached).thenReturn("127.0.0.1");

            alterOffset(job, "{\"fileName\":\"1001.csv\"}");
            Assertions.assertEquals("{\"fileName\":\"1001.csv\"}", job.offsetProvider.getShowCurrentOffset());
            Mockito.verify(ms).resetStreamingJobOffset(Mockito.argThat(
                    request -> request.getJobId() == 9001L && request.getOffset().contains("1001.csv")));

            job.replayOnCloudMode();

            Assertions.assertEquals("{\"fileName\":\"1100.csv\"}", job.offsetProvider.getShowCurrentOffset());
            Assertions.assertTrue(job.getOffsetProviderPersist().contains("1100.csv"));
            Mockito.verify(ms).getStreamingTaskCommitAttach(Mockito.any());
        }
    }

    private static String parsePersistedLsn(StreamingInsertJob job) {
        JdbcSourceOffsetProvider persisted = GsonUtils.GSON.fromJson(
                job.getOffsetProviderPersist(), JdbcSourceOffsetProvider.class);
        return persisted.getBinlogOffsetPersist().get("lsn");
    }

    private static Cloud.GetStreamingTaskCommitAttachResponse cloudProgress(String offset) {
        return Cloud.GetStreamingTaskCommitAttachResponse.newBuilder()
                .setStatus(Cloud.MetaServiceResponseStatus.newBuilder().setCode(Cloud.MetaServiceCode.OK))
                .setCommitAttach(Cloud.StreamingTaskCommitAttachmentPB.newBuilder().setOffset(offset))
                .build();
    }

    private static void alterOffset(StreamingInsertJob job, String offset) throws Exception {
        job.setJobStatus(JobStatus.PAUSED);
        AlterJobCommand command = new AlterJobCommand("test_job",
                Collections.singletonMap(StreamingJobProperties.OFFSET_PROPERTY, offset),
                null, null, null, Collections.emptyMap(), Collections.emptyMap());
        try (MockedStatic<Env> envMockedStatic = Mockito.mockStatic(Env.class)) {
            Env env = Mockito.mock(Env.class, Mockito.RETURNS_DEEP_STUBS);
            envMockedStatic.when(Env::getCurrentEnv).thenReturn(env);
            job.alterJob(command);
        }
    }

    private static void assertLateFailureUnregistersTask(StreamingInsertJob job, AbstractStreamingTask task)
            throws JobException {
        try (MockedStatic<Env> mockedEnv = Mockito.mockStatic(Env.class)) {
            Env env = Mockito.mock(Env.class, Mockito.RETURNS_DEEP_STUBS);
            mockedEnv.when(Env::getCurrentEnv).thenReturn(env);
            StreamingTaskManager manager = new StreamingTaskManager();
            Mockito.when(env.getJobManager().getStreamingTaskManager()).thenReturn(manager);
            manager.addRunningTask(task);
            job.onStreamTaskFail(task, "timeout");
            Assertions.assertTrue(manager.getRunningTasks().isEmpty());
        }
    }

    private static StreamingInsertTask newRunningTvfTask(StreamingInsertJob job, long taskId) {
        StreamingInsertTask task = new StreamingInsertTask(job.getJobId(), taskId, "", job.offsetProvider,
                "test_db", null, Collections.emptyMap(), UserIdentity.ROOT, null);
        Deencapsulation.invoke(task, "tryStart");
        task.startTimeMs = System.currentTimeMillis();
        job.runningStreamTask = task;
        return task;
    }

    private static TestStreamingInsertJob newJob(SourceOffsetProvider provider, long taskId) {
        TestStreamingInsertJob job = new TestStreamingInsertJob();
        Deencapsulation.setField(job, "lock", new ReentrantReadWriteLock(true));
        Deencapsulation.setField(job, "jobId", 9001L);
        Deencapsulation.setField(job, "jobName", "test_job");
        Deencapsulation.setField(job, "jobStatus", JobStatus.RUNNING);
        Deencapsulation.setField(job, "offsetProvider", provider);
        HashMap<String, String> properties = new HashMap<>();
        Deencapsulation.setField(job, "properties", properties);
        Deencapsulation.setField(job, "jobProperties", new StreamingJobProperties(properties));
        Deencapsulation.setField(job, "targetProperties", new HashMap<String, String>());
        job.runningStreamTask = new NoopStreamingMultiTblTask(taskId);
        Deencapsulation.invoke(job.runningStreamTask, "tryStart");
        return job;
    }

    private static SnapshotSplit snapshotSplit(String splitId) {
        return new SnapshotSplit(
                splitId,
                "source_db.source_table",
                Collections.singletonList("id"),
                new Object[]{1L},
                new Object[]{2L},
                null);
    }

    private static CommitOffsetRequest snapshotRequest(long taskId, String splitId, String tableSchemas) {
        CommitOffsetRequest request = new CommitOffsetRequest();
        request.setTaskId(taskId);
        request.setOffset("[{\"splitId\":\"" + splitId + "\",\"lsn\":\"100\"}]");
        request.setTableSchemas(tableSchemas);
        return request;
    }

    private static CommitOffsetRequest binlogRequest(long taskId, String lsn) {
        CommitOffsetRequest request = new CommitOffsetRequest();
        request.setTaskId(taskId);
        request.setOffset("[{\"splitId\":\"binlog-split\",\"lsn\":\"" + lsn + "\"}]");
        return request;
    }

    private static class TestStreamingInsertJob extends StreamingInsertJob {
        private int journalCount;

        @Override
        protected void logUpdateOperation(String persistInfo) {
            journalCount++;
        }

        @Override
        public void logUpdateOperation() {
            journalCount++;
        }
    }

    private static class EndJdbcSourceOffsetProvider extends JdbcSourceOffsetProvider {
        @Override
        public boolean hasReachedEnd() {
            return true;
        }
    }

    private static class NoopStreamingMultiTblTask extends StreamingMultiTblTask {
        NoopStreamingMultiTblTask(long taskId) {
            super(9001L, taskId, null, null, null, null, null,
                    new StreamingJobProperties(new HashMap<>()), null, null);
        }

        @Override
        public void successCallback(CommitOffsetRequest offsetRequest) throws JobException {
        }
    }
}
