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

package org.apache.doris.job.manager;

import org.apache.doris.analysis.UserIdentity;
import org.apache.doris.catalog.Database;
import org.apache.doris.catalog.Env;
import org.apache.doris.datasource.InternalCatalog;
import org.apache.doris.common.AnalysisException;
import org.apache.doris.common.DdlException;
import org.apache.doris.common.ErrorCode;
import org.apache.doris.common.jmockit.Deencapsulation;
import org.apache.doris.job.base.AbstractJob;
import org.apache.doris.job.base.JobExecuteType;
import org.apache.doris.job.base.JobExecutionConfiguration;
import org.apache.doris.job.common.JobStatus;
import org.apache.doris.job.exception.JobException;
import org.apache.doris.job.extensions.insert.InsertJob;
import org.apache.doris.mysql.privilege.AccessControllerManager;
import org.apache.doris.mysql.privilege.PrivPredicate;
import org.apache.doris.nereids.jobs.load.LabelProcessor;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.qe.QueryState;
import org.apache.doris.utframe.TestWithFeService;

import com.google.common.collect.Lists;
import com.google.common.collect.Sets;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.io.IOException;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;

public class JobManagerTest {
    @Test
    public void testJobAuth() throws IOException, AnalysisException {
        UserIdentity user1 = new UserIdentity("testJobAuthUser", "%");
        user1.analyze();
        ConnectContext ctx = TestWithFeService.createCtx(user1, "%");
        try (MockedStatic<ConnectContext> mocked = Mockito.mockStatic(ConnectContext.class)) {
            mocked.when(ConnectContext::get).thenReturn(ctx);
            JobManager manager = new JobManager();
            HashSet<String> tableNames = Sets.newHashSet();
            try {
                // should check db auth
                manager.checkJobAuth("ctl1", "db1", tableNames);
                throw new RuntimeException("should exception");
            } catch (AnalysisException e) {
                Assertions.assertTrue(e.getMessage().contains("Admin_priv,Load_priv"));
                Assertions.assertTrue(e.getMessage().contains("db1"));
            }
            tableNames.add("table1");
            try {
                // should check db auth
                manager.checkJobAuth("ctl1", "db1", tableNames);
                throw new RuntimeException("should exception");
            } catch (AnalysisException e) {
                Assertions.assertTrue(e.getMessage().contains("Admin_priv,Load_priv"));
                Assertions.assertTrue(e.getMessage().contains("table1"));
            }
        }
    }

    @Test
    public void testCancelLoadJob() throws Exception {
        try (CancelLoadJobFixture fixture = new CancelLoadJobFixture()) {
            // A caller with LOAD privilege can cancel database- and table-level matching jobs.
            allowLoadPrivilege(fixture);
            fixture.manager.cancelLoadJob("db", "db_job", null, null);
            Mockito.verify(fixture.dbJob).updateJobStatus(JobStatus.STOPPED);

            fixture.manager.cancelLoadJob("db", "table_job", null, null);
            Mockito.verify(fixture.tableJob).updateJobStatus(JobStatus.STOPPED);
        }

        try (CancelLoadJobFixture fixture = new CancelLoadJobFixture()) {
            // A caller without LOAD privilege must fail at the JobManager authorization stage.
            denyLoadPrivilege(fixture);

            AnalysisException dbException = Assertions.assertThrows(AnalysisException.class,
                    () -> fixture.manager.cancelLoadJob("db", "db_job", null, null));
            Assertions.assertEquals(ErrorCode.ERR_DBACCESS_DENIED_ERROR, dbException.getMysqlErrorCode());
            Mockito.verify(fixture.dbJob, Mockito.never()).updateJobStatus(JobStatus.STOPPED);

            AnalysisException tableException = Assertions.assertThrows(AnalysisException.class,
                    () -> fixture.manager.cancelLoadJob("db", "table_job", null, null));
            Assertions.assertEquals(ErrorCode.ERR_TABLEACCESS_DENIED_ERROR, tableException.getMysqlErrorCode());
            Mockito.verify(fixture.tableJob, Mockito.never()).updateJobStatus(JobStatus.STOPPED);
        }
    }

    private static void allowLoadPrivilege(CancelLoadJobFixture fixture) {
        Mockito.when(fixture.accessManager.checkDbPriv(fixture.ctx, InternalCatalog.INTERNAL_CATALOG_NAME,
                "db", PrivPredicate.LOAD)).thenReturn(true);
        Mockito.when(fixture.accessManager.checkTblPriv(fixture.ctx, InternalCatalog.INTERNAL_CATALOG_NAME,
                "db", "table1", PrivPredicate.LOAD)).thenReturn(true);
    }

    private static void denyLoadPrivilege(CancelLoadJobFixture fixture) {
        Mockito.when(fixture.accessManager.checkDbPriv(fixture.ctx, InternalCatalog.INTERNAL_CATALOG_NAME,
                "db", PrivPredicate.LOAD)).thenReturn(false);
        Mockito.when(fixture.accessManager.checkTblPriv(fixture.ctx, InternalCatalog.INTERNAL_CATALOG_NAME,
                "db", "table1", PrivPredicate.LOAD)).thenReturn(false);
    }

    private static InsertJob mockInsertJob(long id, String label, Set<String> tableNames) {
        InsertJob job = Mockito.mock(InsertJob.class);
        Mockito.when(job.getJobId()).thenReturn(id);
        Mockito.when(job.getLabelName()).thenReturn(label);
        Mockito.when(job.getJobStatus()).thenReturn(JobStatus.RUNNING);
        Mockito.when(job.isCancelled()).thenReturn(false);
        Mockito.when(job.isRunning()).thenReturn(true);
        Mockito.when(job.getTableNames()).thenReturn(tableNames);
        return job;
    }

    private static final class CancelLoadJobFixture implements AutoCloseable {
        private final MockedStatic<ConnectContext> mockedContext;
        private final MockedStatic<Env> mockedEnv;
        private final ConnectContext ctx;
        private final AccessControllerManager accessManager;
        private final InsertJob dbJob;
        private final InsertJob tableJob;
        private final JobManager<InsertJob, Map<Object, Object>> manager;

        @SuppressWarnings("unchecked")
        private CancelLoadJobFixture() throws DdlException, JobException {
            Env env = Mockito.mock(Env.class);
            InternalCatalog catalog = Mockito.mock(InternalCatalog.class);
            Database db = Mockito.mock(Database.class);
            LabelProcessor labelProcessor = Mockito.mock(LabelProcessor.class);
            accessManager = Mockito.mock(AccessControllerManager.class);
            Mockito.when(catalog.getDbOrDdlException("db")).thenReturn(db);
            Mockito.when(env.getLabelProcessor()).thenReturn(labelProcessor);
            Mockito.when(env.getAccessManager()).thenReturn(accessManager);

            dbJob = mockInsertJob(1L, "db_job", Sets.newHashSet());
            tableJob = mockInsertJob(2L, "table_job", Sets.newHashSet("table1"));
            Mockito.when(labelProcessor.getJobs(db)).thenReturn(Lists.newArrayList(dbJob, tableJob));

            ctx = Mockito.mock(ConnectContext.class);
            Mockito.when(ctx.getQualifiedUser()).thenReturn("cancelLoadUser");
            Mockito.when(ctx.getRemoteIP()).thenReturn("%");
            Mockito.when(ctx.getState()).thenReturn(new QueryState());

            mockedContext = Mockito.mockStatic(ConnectContext.class);
            mockedContext.when(ConnectContext::get).thenReturn(ctx);
            mockedEnv = Mockito.mockStatic(Env.class);
            mockedEnv.when(Env::getCurrentEnv).thenReturn(env);
            mockedEnv.when(Env::getCurrentInternalCatalog).thenReturn(catalog);

            manager = new JobManager<>();
            Map<Long, InsertJob> jobMap = (Map<Long, InsertJob>) Deencapsulation.getField(manager, "jobMap");
            jobMap.put(1L, dbJob);
            jobMap.put(2L, tableJob);
        }

        @Override
        public void close() {
            mockedEnv.close();
            mockedContext.close();
        }
    }

    private static AbstractJob mockJob(long id, String name, JobExecuteType type) {
        AbstractJob job = Mockito.mock(AbstractJob.class);
        Mockito.when(job.getJobId()).thenReturn(id);
        Mockito.when(job.getJobName()).thenReturn(name);
        JobExecutionConfiguration cfg = new JobExecutionConfiguration();
        cfg.setExecuteType(type);
        Mockito.when(job.getJobConfig()).thenReturn(cfg);
        return job;
    }

    @Test
    @SuppressWarnings({"unchecked", "rawtypes"})
    public void testCancelTaskByIdNotBlockedByOtherStreamingJob() throws JobException {
        JobManager manager = new JobManager();
        AbstractJob streamingJob = mockJob(1L, "streaming_job", JobExecuteType.STREAMING);
        AbstractJob batchJob = mockJob(2L, "batch_job", JobExecuteType.RECURRING);
        Map<Long, AbstractJob> jobMap = (Map<Long, AbstractJob>) Deencapsulation.getField(manager, "jobMap");
        jobMap.put(1L, streamingJob);
        jobMap.put(2L, batchJob);

        // Cancelling the batch job must not be blocked by the unrelated streaming job in jobMap.
        manager.cancelTaskById("batch_job", 100L);
        Mockito.verify(batchJob).cancelTaskById(100L);

        // Cancelling the streaming job itself still rejected.
        try {
            manager.cancelTaskById("streaming_job", 100L);
            Assertions.fail("expected JobException for streaming job");
        } catch (JobException e) {
            Assertions.assertEquals("Streaming jobs do not support canceling individual tasks by ID.", e.getMessage());
        }
    }
}
