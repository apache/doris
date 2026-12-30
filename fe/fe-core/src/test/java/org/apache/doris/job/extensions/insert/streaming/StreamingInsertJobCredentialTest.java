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

import org.apache.doris.catalog.Database;
import org.apache.doris.catalog.Env;
import org.apache.doris.common.jmockit.Deencapsulation;
import org.apache.doris.common.util.PrintableMap;
import org.apache.doris.datasource.InternalCatalog;
import org.apache.doris.job.cdc.DataSourceConfigKeys;
import org.apache.doris.job.common.DataSourceType;
import org.apache.doris.job.common.JobStatus;
import org.apache.doris.mysql.authenticate.TestLogAppender;
import org.apache.doris.nereids.trees.plans.commands.AlterJobCommand;
import org.apache.doris.persist.EditLog;
import org.apache.doris.qe.ConnectContext;

import com.google.common.collect.ImmutableMap;
import org.apache.logging.log4j.Level;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.locks.ReentrantReadWriteLock;

/** The credentials of a job's source stay out of the FE log. */
public class StreamingInsertJobCredentialTest {

    @Test
    public void testAlterSourcePasswordIsNotLogged() throws Exception {
        Map<String, String> sourceProperties = new HashMap<>();
        sourceProperties.put(DataSourceConfigKeys.JDBC_URL, "jdbc:mysql://127.0.0.1:3306/db");
        sourceProperties.put(DataSourceConfigKeys.USER, "cdc");
        sourceProperties.put(DataSourceConfigKeys.PASSWORD, "old-private-value");
        StreamingInsertJob job = Deencapsulation.newInstance(StreamingInsertJob.class);
        Deencapsulation.setField(job, "lock", new ReentrantReadWriteLock(true));
        Deencapsulation.setField(job, "jobId", 8101L);
        Deencapsulation.setField(job, "jobStatus", JobStatus.PAUSED);
        Deencapsulation.setField(job, "dataSourceType", DataSourceType.MYSQL);
        Deencapsulation.setField(job, "sourceProperties", sourceProperties);
        Deencapsulation.setField(job, "currentDbName", "test_db");

        AlterJobCommand command = new AlterJobCommand("test_job", Collections.emptyMap(), "", "MYSQL", "test_db",
                ImmutableMap.of(DataSourceConfigKeys.PASSWORD, "new-private-value",
                        DataSourceConfigKeys.JDBC_URL, sourceProperties.get(DataSourceConfigKeys.JDBC_URL)),
                Collections.emptyMap());

        InternalCatalog catalog = Mockito.mock(InternalCatalog.class);
        Mockito.doReturn(new Database(1L, "test_db")).when(catalog).getDbOrAnalysisException("test_db");
        Env env = Mockito.mock(Env.class);
        Mockito.when(env.getEditLog()).thenReturn(Mockito.mock(EditLog.class));
        try (MockedStatic<Env> mockedEnv = Mockito.mockStatic(Env.class);
                TestLogAppender appender = TestLogAppender.attach(StreamingInsertJob.class)) {
            mockedEnv.when(Env::getCurrentEnv).thenReturn(env);
            mockedEnv.when(Env::getCurrentInternalCatalog).thenReturn(catalog);

            job.alterJob(command);

            Assertions.assertEquals("new-private-value",
                    job.getSourceProperties().get(DataSourceConfigKeys.PASSWORD));
            Assertions.assertEquals(sourceProperties.get(DataSourceConfigKeys.JDBC_URL),
                    job.getSourceProperties().get(DataSourceConfigKeys.JDBC_URL));
            Assertions.assertFalse(appender.contains(Level.INFO, "jdbc:mysql:"),
                    "the source JDBC URL was written to the FE log");
            Assertions.assertFalse(appender.contains(Level.INFO, "new-private-value"),
                    "the new source password was written to the FE log");
            Assertions.assertTrue(appender.contains(Level.INFO, "Alter streaming job 8101"),
                    "the ALTER must still be logged");
            Assertions.assertTrue(appender.contains(Level.INFO,
                    "\"password\" = \"" + PrintableMap.PASSWORD_MASK + "\""),
                    "the changed property must still be logged, with its value masked");
        }
    }

    /** The SQL of a job that reads through cdc_stream holds the credentials. */
    @Test
    public void testSqlOfFailedCreateIsLoggedMasked() {
        StreamingInsertJob job = Deencapsulation.newInstance(StreamingInsertJob.class);
        job.setJobName("failing_job");
        job.setExecuteSql("INSERT INTO t SELECT * FROM cdc_stream(\"password\" = \"private-value\")");
        // The session of the CREATE: masking parses the SQL with it, and resolves t in its database.
        ConnectContext previousContext = ConnectContext.get();
        ConnectContext session = new ConnectContext();
        session.setDatabase("test_db");
        session.setThreadLocalInfo();
        try (TestLogAppender appender = TestLogAppender.attach(StreamingInsertJob.class)) {
            // It has no properties, so it fails at the first step.
            Assertions.assertThrows(Throwable.class, () -> Deencapsulation.invoke(job, "initInsertJob"));

            Assertions.assertFalse(appender.contains(Level.WARN, "private-value"),
                    "the source password was written to the FE log");
            Assertions.assertTrue(appender.contains(Level.WARN, "init streaming insert job failing_job failed"),
                    "the failure must still be logged");
            Assertions.assertTrue(appender.contains(Level.WARN,
                    "cdc_stream(\"password\" = '" + PrintableMap.PASSWORD_MASK + "')"),
                    "the SQL must still be logged, with its password masked");
        } finally {
            ConnectContext.remove();
            if (previousContext != null) {
                previousContext.setThreadLocalInfo();
            }
        }
    }
}
