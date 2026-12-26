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
import org.apache.doris.catalog.TableIf;
import org.apache.doris.common.FeConstants;
import org.apache.doris.common.jmockit.Deencapsulation;
import org.apache.doris.datasource.CatalogIf;
import org.apache.doris.datasource.CatalogMgr;
import org.apache.doris.datasource.ExternalDatabase;
import org.apache.doris.datasource.ExternalTable;
import org.apache.doris.datasource.plugin.PluginDrivenExternalCatalog;
import org.apache.doris.job.common.JobStatus;
import org.apache.doris.job.common.TaskStatus;
import org.apache.doris.job.offset.SourceOffsetProvider;
import org.apache.doris.job.offset.s3.S3Offset;
import org.apache.doris.job.util.StreamingJobUtils;
import org.apache.doris.nereids.exceptions.AnalysisException;
import org.apache.doris.nereids.parser.NereidsParser;
import org.apache.doris.nereids.trees.plans.commands.AlterJobCommand;
import org.apache.doris.nereids.trees.plans.commands.CreateJobCommand;
import org.apache.doris.nereids.trees.plans.commands.insert.InsertIntoTableCommand;
import org.apache.doris.nereids.trees.plans.logical.LogicalPlan;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.qe.StmtExecutor;
import org.apache.doris.tablefunction.S3TableValuedFunction;
import org.apache.doris.utframe.TestWithFeService;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.lang.reflect.Field;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.ConcurrentMap;

public class StreamingInsertTargetValidationTest extends TestWithFeService {
    private static final String TARGET_DB = "streaming_target_db";
    private static final String EXTERNAL_CATALOG = "streaming_ext_catalog";
    private static final String EXTERNAL_DB = "streaming_ext_db";
    private static final String EXTERNAL_TABLE = "streaming_ext_table";
    private static final String S3_SOURCE = "S3(\"uri\" = \"s3://bucket/data/*.csv\", \"format\" = \"csv\", "
            + "\"s3.endpoint\" = \"s3.example.com\", \"s3.region\" = \"us-east-1\", "
            + "\"s3.access_key\" = \"ak\", \"s3.secret_key\" = \"sk\")";
    private static final String INTERNAL_INSERT = "INSERT INTO target SELECT * FROM " + S3_SOURCE;
    private static final String EXTERNAL_INSERT = "INSERT INTO " + EXTERNAL_CATALOG + "." + EXTERNAL_DB + "."
            + EXTERNAL_TABLE + " SELECT * FROM " + S3_SOURCE;
    private static final String TARGET_ERROR = "Streaming INSERT only supports internal OLAP tables";
    private static ExternalTargetCatalog externalCatalog;

    @Override
    protected void beforeCluster() {
        FeConstants.runningUnitTest = true;
    }

    @Override
    protected void runBeforeAll() throws Exception {
        createDatabaseAndUse(TARGET_DB);
        createTable("CREATE TABLE target (id INT) DISTRIBUTED BY HASH(id) BUCKETS 1 "
                + "PROPERTIES('replication_num'='1')");
        installExternalCatalog();
        connectContext.setDatabase(TARGET_DB);
    }

    @Override
    protected void runAfterAll() throws Exception {
        removeExternalCatalog();
    }

    private static class ExternalTargetCatalog extends PluginDrivenExternalCatalog {
        private final ExternalDatabase<? extends ExternalTable> database;

        ExternalTargetCatalog(ExternalDatabase<? extends ExternalTable> database) {
            super(990001L, EXTERNAL_CATALOG, null, Collections.singletonMap("type", "iceberg"), "", null);
            this.database = database;
        }

        @Override
        protected void initLocalObjectsImpl() {
        }

        @Override
        public ExternalDatabase<? extends ExternalTable> getDbNullable(String dbName) {
            return EXTERNAL_DB.equals(dbName) ? database : null;
        }
    }

    @SuppressWarnings("unchecked")
    private void installExternalCatalog() throws Exception {
        ExternalTable table = Mockito.mock(ExternalTable.class);
        ExternalDatabase<?> database = Mockito.mock(ExternalDatabase.class);
        externalCatalog = new ExternalTargetCatalog(database);
        Mockito.when(table.getName()).thenReturn(EXTERNAL_TABLE);
        Mockito.when(table.getType()).thenReturn(TableIf.TableType.PLUGIN_EXTERNAL_TABLE);
        Mockito.doReturn(database).when(table).getDatabase();
        Mockito.when(database.getFullName()).thenReturn(EXTERNAL_CATALOG + "." + EXTERNAL_DB);
        Mockito.when(database.getCatalog()).thenReturn(externalCatalog);
        Mockito.doReturn(table).when(database).getTableNullable(EXTERNAL_TABLE);

        CatalogMgr catalogMgr = Env.getCurrentEnv().getCatalogMgr();
        Field idField = CatalogMgr.class.getDeclaredField("idToCatalog");
        idField.setAccessible(true);
        ConcurrentMap<Long, CatalogIf<?>> idToCatalog =
                (ConcurrentMap<Long, CatalogIf<?>>) idField.get(catalogMgr);
        idToCatalog.put(externalCatalog.getId(), externalCatalog);
        Field nameField = CatalogMgr.class.getDeclaredField("nameToCatalog");
        nameField.setAccessible(true);
        Map<String, CatalogIf> nameToCatalog = (Map<String, CatalogIf>) nameField.get(catalogMgr);
        nameToCatalog.put(externalCatalog.getName(), externalCatalog);
    }

    @SuppressWarnings("unchecked")
    private void removeExternalCatalog() throws Exception {
        if (externalCatalog == null) {
            return;
        }
        CatalogMgr catalogMgr = Env.getCurrentEnv().getCatalogMgr();
        Field idField = CatalogMgr.class.getDeclaredField("idToCatalog");
        idField.setAccessible(true);
        ((ConcurrentMap<Long, CatalogIf<?>>) idField.get(catalogMgr)).remove(externalCatalog.getId());
        Field nameField = CatalogMgr.class.getDeclaredField("nameToCatalog");
        nameField.setAccessible(true);
        ((Map<String, CatalogIf>) nameField.get(catalogMgr)).remove(externalCatalog.getName());
    }

    @Test
    public void testTargetCheckRejectsExternalTableAndAcceptsInternalOlap() {
        ConnectContext ctx = connectContext;
        ctx.setDatabase(TARGET_DB);
        NereidsParser parser = new NereidsParser();

        LogicalPlan internalPlan = parser.parseSingle(INTERNAL_INSERT);
        Assertions.assertDoesNotThrow(() -> StreamingJobUtils.checkStreamingInsertTarget(ctx,
                ((InsertIntoTableCommand) internalPlan).getLogicalQuery()));

        LogicalPlan externalPlan = parser.parseSingle(EXTERNAL_INSERT);
        AnalysisException error = Assertions.assertThrows(AnalysisException.class,
                () -> StreamingJobUtils.checkStreamingInsertTarget(ctx,
                        ((InsertIntoTableCommand) externalPlan).getLogicalQuery()));
        Assertions.assertTrue(error.getMessage().contains(TARGET_ERROR), error.getMessage());
        Assertions.assertTrue(error.getMessage().contains(
                EXTERNAL_CATALOG + "." + EXTERNAL_DB + "." + EXTERNAL_TABLE), error.getMessage());
    }

    @Test
    public void testCreateStreamingJobRejectsExternalTarget() {
        connectContext.setDatabase(TARGET_DB);
        String sql = "CREATE JOB streaming_ext_target_job ON STREAMING DO " + EXTERNAL_INSERT;
        LogicalPlan plan = new NereidsParser().parseSingle(sql);
        Assertions.assertTrue(plan instanceof CreateJobCommand);
        Exception error = Assertions.assertThrows(Exception.class,
                () -> ((CreateJobCommand) plan).run(connectContext, new StmtExecutor(connectContext, sql)));
        Assertions.assertTrue(error.getMessage().contains(TARGET_ERROR), error.getMessage());
    }

    @Test
    public void testAlterStreamingJobRejectsExternalTarget() {
        StreamingInsertJob job = newJob(EXTERNAL_INSERT);
        String rotated = EXTERNAL_INSERT.replace("\"sk\"", "\"rotated\"");
        try {
            AnalysisException error = Assertions.assertThrows(AnalysisException.class,
                    () -> job.alterJob(alterCommand(rotated)));
            Assertions.assertTrue(error.getMessage().contains(TARGET_ERROR), error.getMessage());
            Assertions.assertEquals(EXTERNAL_INSERT, job.getExecuteSql());
        } finally {
            connectContext.setThreadLocalInfo();
        }
    }

    @Test
    public void testAlterStreamingJobAcceptsInternalOlapTarget() throws Exception {
        StreamingInsertJob job = newJob(INTERNAL_INSERT);
        String rotated = INTERNAL_INSERT.replace("\"sk\"", "\"rotated\"");
        try {
            job.alterJob(alterCommand(rotated));
            Assertions.assertEquals(rotated, job.getExecuteSql());
        } finally {
            connectContext.setThreadLocalInfo();
        }
    }

    @Test
    public void testStreamingTaskRejectsExternalTargetWithoutRetry() throws Exception {
        StreamingJobProperties jobProperties = new StreamingJobProperties(new HashMap<>());
        SourceOffsetProvider provider = Mockito.mock(SourceOffsetProvider.class);
        Mockito.when(provider.getSourceType()).thenReturn(S3TableValuedFunction.NAME);
        Mockito.when(provider.getNextOffset(Mockito.eq(jobProperties), Mockito.anyMap()))
                .thenReturn(new S3Offset());
        StreamingInsertTask task = new StreamingInsertTask(1L, 2L, EXTERNAL_INSERT, provider, TARGET_DB,
                jobProperties, Collections.singletonMap("uri", "s3://bucket/data/*.csv"), UserIdentity.ROOT, null);
        try {
            task.execute();
            Assertions.assertTrue(task.isNoRetry());
            Assertions.assertEquals(TaskStatus.FAILED, task.getStatus());
            Assertions.assertTrue(task.getErrMsg().contains(TARGET_ERROR), task.getErrMsg());
            Mockito.verify(provider, Mockito.times(1)).getNextOffset(Mockito.eq(jobProperties), Mockito.anyMap());
        } finally {
            connectContext.setThreadLocalInfo();
        }
    }

    private StreamingInsertJob newJob(String sql) {
        StreamingInsertJob job = Mockito.spy(Deencapsulation.newInstance(StreamingInsertJob.class));
        Mockito.doNothing().when(job).logUpdateOperation();
        job.setJobStatus(JobStatus.PAUSED);
        job.setCurrentDbName(TARGET_DB);
        job.setCreateUser(UserIdentity.ROOT);
        job.setExecuteSql(sql);
        Deencapsulation.setField(job, "properties", new HashMap<String, String>());
        Deencapsulation.setField(job, "jobProperties", new StreamingJobProperties(new HashMap<>()));
        Deencapsulation.setField(job, "tvfType", S3TableValuedFunction.NAME);
        Deencapsulation.setField(job, "offsetProvider", Mockito.mock(SourceOffsetProvider.class));
        return job;
    }

    private AlterJobCommand alterCommand(String sql) {
        return new AlterJobCommand("streaming_target_job", Collections.emptyMap(), sql, null, null,
                Collections.emptyMap(), Collections.emptyMap());
    }
}
