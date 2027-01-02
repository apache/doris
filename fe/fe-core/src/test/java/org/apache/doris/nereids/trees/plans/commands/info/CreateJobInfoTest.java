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

package org.apache.doris.nereids.trees.plans.commands.info;

import org.apache.doris.catalog.Env;
import org.apache.doris.cloud.catalog.CloudEnv;
import org.apache.doris.common.AnalysisException;
import org.apache.doris.common.Config;
import org.apache.doris.common.DdlException;
import org.apache.doris.common.jmockit.Deencapsulation;
import org.apache.doris.job.base.JobExecutionConfiguration;
import org.apache.doris.job.extensions.insert.streaming.StreamingInsertJob;
import org.apache.doris.job.extensions.insert.streaming.StreamingJobProperties;
import org.apache.doris.nereids.parser.NereidsParser;
import org.apache.doris.nereids.trees.plans.commands.insert.InsertIntoTableCommand;
import org.apache.doris.qe.ConnectContext;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.MockedConstruction;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.util.List;
import java.util.Map;
import java.util.Optional;

class CreateJobInfoTest {
    private static final String SQL = "INSERT INTO target SELECT * FROM cdc_stream()";

    @Test
    void testStreamingPlanUsesJobComputeGroupAndRestoresSession() throws Exception {
        for (String original : List.of("session_group", "")) {
            for (boolean fail : List.of(false, true)) {
                assertPlanningGroup(original, Map.of(StreamingJobProperties.COMPUTE_GROUP_PROPERTY, "job_group"),
                        "job_group", fail);
            }
        }
    }

    @Test
    void testStreamingPlanKeepsSessionGroupWithoutExplicitProperty() throws Exception {
        assertPlanningGroup("session_group", Map.of(), "session_group", false);
    }

    private void assertPlanningGroup(String original, Map<String, String> properties,
            String expected, boolean fail) throws Exception {
        ConnectContext ctx = new ConnectContext();
        ctx.getSessionVariable().setCloudCluster(original);
        CloudEnv cloudEnv = Mockito.mock(CloudEnv.class);
        InsertIntoTableCommand command = Mockito.mock(InsertIntoTableCommand.class);
        Mockito.doAnswer(invocation -> {
            Assertions.assertEquals(expected, ctx.getSessionVariable().getCloudCluster());
            if (fail) {
                throw new IllegalStateException("schema lookup failed");
            }
            return null;
        }).when(command).initPlan(ctx, ctx.getExecutor(), false);
        try (MockedStatic<Config> config = Mockito.mockStatic(Config.class);
                MockedStatic<Env> env = Mockito.mockStatic(Env.class);
                MockedStatic<ConnectContext> contexts = Mockito.mockStatic(ConnectContext.class);
                MockedConstruction<NereidsParser> parsers = Mockito.mockConstruction(NereidsParser.class,
                        (parser, construction) -> Mockito.when(parser.parseSingle(SQL)).thenReturn(command));
                MockedConstruction<StreamingInsertJob> jobs = Mockito.mockConstruction(StreamingInsertJob.class,
                        (job, construction) -> Assertions.assertEquals(expected,
                                ctx.getSessionVariable().getCloudCluster()))) {
            config.when(Config::isCloudMode).thenReturn(true);
            env.when(Env::getCurrentEnv).thenReturn(cloudEnv);
            contexts.when(ConnectContext::get).thenReturn(ctx);
            if (fail) {
                AnalysisException error = Assertions.assertThrows(AnalysisException.class,
                        () -> createStreamingJob(properties));
                Assertions.assertTrue(error.getMessage().contains("schema lookup failed"));
                Assertions.assertTrue(jobs.constructed().isEmpty());
            } else {
                StreamingInsertJob job = createStreamingJob(properties);
                Assertions.assertSame(jobs.constructed().get(0), job);
            }
            Mockito.verify(command).initPlan(ctx, ctx.getExecutor(), false);
            if (!properties.isEmpty()) {
                Mockito.verify(cloudEnv).checkCloudClusterPriv("job_group");
            }
            Assertions.assertEquals(original, ctx.getSessionVariable().getCloudCluster());
        }
    }

    @Test
    void testStreamingPlanChecksComputeGroupPrivilegeBeforeSourceLookup() throws Exception {
        ConnectContext ctx = new ConnectContext();
        ctx.getSessionVariable().setCloudCluster("session_group");
        CloudEnv cloudEnv = Mockito.mock(CloudEnv.class);
        Mockito.doThrow(new DdlException("compute group access denied"))
                .when(cloudEnv).checkCloudClusterPriv("job_group");
        InsertIntoTableCommand command = Mockito.mock(InsertIntoTableCommand.class);
        try (MockedStatic<Config> config = Mockito.mockStatic(Config.class);
                MockedStatic<Env> env = Mockito.mockStatic(Env.class);
                MockedStatic<ConnectContext> contexts = Mockito.mockStatic(ConnectContext.class);
                MockedConstruction<NereidsParser> parsers = Mockito.mockConstruction(NereidsParser.class,
                        (parser, construction) -> Mockito.when(parser.parseSingle(SQL)).thenReturn(command))) {
            config.when(Config::isCloudMode).thenReturn(true);
            env.when(Env::getCurrentEnv).thenReturn(cloudEnv);
            contexts.when(ConnectContext::get).thenReturn(ctx);
            AnalysisException error = Assertions.assertThrows(AnalysisException.class,
                    () -> createStreamingJob(Map.of(StreamingJobProperties.COMPUTE_GROUP_PROPERTY, "job_group")));
            Assertions.assertTrue(error.getMessage().contains("compute group access denied"));
            Mockito.verify(command, Mockito.never()).initPlan(Mockito.any(), Mockito.any(), Mockito.anyBoolean());
            Assertions.assertEquals("session_group", ctx.getSessionVariable().getCloudCluster());
        }
    }

    private StreamingInsertJob createStreamingJob(Map<String, String> properties) {
        CreateJobInfo info = new CreateJobInfo(Optional.of("test_job"), Optional.empty(), Optional.empty(),
                Optional.empty(), Optional.empty(), Optional.empty(), Optional.empty(), "", SQL, true, properties,
                null, null, null, null);
        return Deencapsulation.invoke(info, "analyzeAndCreateStreamingInsertJob", SQL, "test_db",
                new JobExecutionConfiguration(), properties);
    }
}
