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

package org.apache.doris.load.routineload;

import org.apache.doris.analysis.UserIdentity;
import org.apache.doris.catalog.Env;
import org.apache.doris.common.Config;
import org.apache.doris.common.UserException;
import org.apache.doris.common.jmockit.Deencapsulation;
import org.apache.doris.load.routineload.kinesis.KinesisConfiguration;
import org.apache.doris.load.routineload.kinesis.KinesisDataSourceProperties;
import org.apache.doris.load.routineload.kinesis.KinesisProgress;
import org.apache.doris.load.routineload.kinesis.KinesisRoutineLoadJob;
import org.apache.doris.load.routineload.kinesis.KinesisTaskInfo;
import org.apache.doris.mysql.authenticate.TestLogAppender;
import org.apache.doris.nereids.trees.plans.commands.AlterRoutineLoadCommand;
import org.apache.doris.nereids.trees.plans.commands.info.CreateRoutineLoadInfo;
import org.apache.doris.persist.AlterRoutineLoadJobOperationLog;
import org.apache.doris.persist.EditLog;

import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.google.gson.Gson;
import org.apache.logging.log4j.Level;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

public class KinesisRoutineLoadJobTest {

    @Test
    public void testRoutineLoadTaskConcurrentNum() {
        int oldMaxConcurrent = Config.max_routine_load_task_concurrent_num;
        try {
            Config.max_routine_load_task_concurrent_num = 6;
            KinesisRoutineLoadJob routineLoadJob =
                    new KinesisRoutineLoadJob(1L, "kinesis_routine_load_job", 1L,
                            1L, "ap-southeast-1", "stream-1", UserIdentity.ADMIN);
            Deencapsulation.setField(routineLoadJob, "openKinesisShards",
                    Lists.newArrayList("shard-0", "shard-1"));
            Deencapsulation.setField(routineLoadJob, "closedKinesisShards",
                    Lists.newArrayList("shard-2"));

            Assertions.assertEquals(3, routineLoadJob.calculateCurrentConcurrentTaskNum());

            Deencapsulation.setField(routineLoadJob, "desireTaskConcurrentNum", 2);
            Assertions.assertEquals(2, routineLoadJob.calculateCurrentConcurrentTaskNum());

            Config.max_routine_load_task_concurrent_num = 1;
            Assertions.assertEquals(1, routineLoadJob.calculateCurrentConcurrentTaskNum());
        } finally {
            Config.max_routine_load_task_concurrent_num = oldMaxConcurrent;
        }
    }

    @Test
    public void testGetStatisticContainsKinesisFields() {
        KinesisRoutineLoadJob routineLoadJob =
                new KinesisRoutineLoadJob(1L, "kinesis_routine_load_job", 1L,
                        1L, "ap-southeast-1", "stream-1", UserIdentity.ADMIN);

        Deencapsulation.setField(routineLoadJob, "openKinesisShards",
                Lists.newArrayList("shard-0", "shard-1"));
        Deencapsulation.setField(routineLoadJob, "closedKinesisShards",
                Lists.newArrayList("shard-2"));
        Map<String, String> shardToSeqNum = new HashMap<>();
        shardToSeqNum.put("shard-0", "100");
        shardToSeqNum.put("shard-1", "200");
        shardToSeqNum.put("shard-2", "300");
        shardToSeqNum.put("shard-3", "400");
        Deencapsulation.setField(routineLoadJob, "progress",
                new KinesisProgress(shardToSeqNum));
        Map<String, Long> shardToMillisBehindLatest = new HashMap<>();
        shardToMillisBehindLatest.put("shard-0", 100L);
        shardToMillisBehindLatest.put("shard-1", 0L);
        shardToMillisBehindLatest.put("shard-2", -1L);
        Deencapsulation.setField(routineLoadJob, "cachedShardWithMillsBehindLatest",
                shardToMillisBehindLatest);

        Gson gson = new Gson();
        Map<String, Object> statistic = gson.fromJson(routineLoadJob.getStatistic(), Map.class);

        Assertions.assertEquals(2L, ((Number) statistic.get("openShardNum")).longValue());
        Assertions.assertEquals(1L, ((Number) statistic.get("closedShardNum")).longValue());
        Assertions.assertEquals(4L, ((Number) statistic.get("trackedShardNum")).longValue());
        Assertions.assertEquals(3L, ((Number) statistic.get("cachedMillisBehindLatestShardNum")).longValue());
        Assertions.assertEquals(100L, ((Number) statistic.get("totalMillisBehindLatest")).longValue());
        Assertions.assertEquals(100L, ((Number) statistic.get("maxMillisBehindLatest")).longValue());
    }

    @Test
    public void testHasMoreDataToConsumeShouldKeepPollingWhenLagCacheIsZero() throws Exception {
        KinesisRoutineLoadJob routineLoadJob =
                new KinesisRoutineLoadJob(1L, "kinesis_routine_load_job", 1L,
                        1L, "ap-southeast-1", "stream-1", UserIdentity.ADMIN);

        Map<String, Long> shardToMillisBehindLatest = new HashMap<>();
        shardToMillisBehindLatest.put("shard-0", 0L);
        Deencapsulation.setField(routineLoadJob, "cachedShardWithMillsBehindLatest",
                shardToMillisBehindLatest);

        Map<String, String> shardToSeqNum = new HashMap<>();
        shardToSeqNum.put("shard-0", "100");
        Assertions.assertTrue(routineLoadJob.hasMoreDataToConsume(UUID.randomUUID(), shardToSeqNum));
    }

    @Test
    public void testLagCacheShouldUseLatestReportInsteadOfHistoricalMax() throws Exception {
        KinesisRoutineLoadJob routineLoadJob =
                new KinesisRoutineLoadJob(1L, "kinesis_routine_load_job", 1L,
                        1L, "ap-southeast-1", "stream-1", UserIdentity.ADMIN);

        Map<String, String> shardToSeqNum = new HashMap<>();
        shardToSeqNum.put("shard-0", "100");
        Deencapsulation.setField(routineLoadJob, "progress", new KinesisProgress(shardToSeqNum));

        Map<String, Long> cachedLag = new HashMap<>();
        cachedLag.put("shard-0", 60_000L);
        Deencapsulation.setField(routineLoadJob, "cachedShardWithMillsBehindLatest", cachedLag);

        Map<String, String> updatedSeqNum = new HashMap<>();
        updatedSeqNum.put("shard-0", "101");
        Map<String, Long> latestLag = new HashMap<>();
        latestLag.put("shard-0", 100L);
        RLTaskTxnCommitAttachment attachment =
                createCommitAttachment(createProgress(updatedSeqNum, latestLag));
        Deencapsulation.invoke(routineLoadJob, "updateProgressAndOffsetsCache", attachment);

        Map<String, Long> updatedLagCache = Deencapsulation.getField(routineLoadJob, "cachedShardWithMillsBehindLatest");
        Assertions.assertEquals(100L, updatedLagCache.get("shard-0").longValue());

        Gson gson = new Gson();
        Map<String, Object> statistic = gson.fromJson(routineLoadJob.getStatistic(), Map.class);
        Assertions.assertEquals(100L, ((Number) statistic.get("totalMillisBehindLatest")).longValue());
        Assertions.assertEquals(100L, ((Number) statistic.get("maxMillisBehindLatest")).longValue());

        Map<String, Object> lag = gson.fromJson(routineLoadJob.getLag(), Map.class);
        Assertions.assertEquals(100L, ((Number) lag.get("shard-0")).longValue());
    }

    @Test
    public void testModifyPropertiesShouldClearStaleCustomShardsWhenStreamChanges() throws Exception {
        KinesisRoutineLoadJob routineLoadJob =
                new KinesisRoutineLoadJob(1L, "kinesis_routine_load_job", 1L,
                        1L, "ap-southeast-1", "stream-1", UserIdentity.ADMIN);

        Deencapsulation.setField(routineLoadJob, "customKinesisShards",
                Lists.newArrayList("shard-old-0", "shard-old-1"));
        Deencapsulation.setField(routineLoadJob, "openKinesisShards",
                Lists.newArrayList("shard-old-0"));
        Deencapsulation.setField(routineLoadJob, "closedKinesisShards",
                Lists.newArrayList("shard-old-1"));
        Map<String, String> oldProgress = new HashMap<>();
        oldProgress.put("shard-old-0", "100");
        oldProgress.put("shard-old-1", "200");
        Deencapsulation.setField(routineLoadJob, "progress", new KinesisProgress(oldProgress));
        Map<String, Long> oldLag = new HashMap<>();
        oldLag.put("shard-old-0", 10L);
        Deencapsulation.setField(routineLoadJob, "cachedShardWithMillsBehindLatest", oldLag);

        Map<String, String> alterProps = new HashMap<>();
        alterProps.put(KinesisConfiguration.KINESIS_STREAM.getName(), "stream-2");
        KinesisDataSourceProperties dataSourceProperties = new KinesisDataSourceProperties(alterProps);
        dataSourceProperties.setAlter(true);
        dataSourceProperties.setTimezone("Asia/Shanghai");
        dataSourceProperties.analyze();

        Deencapsulation.invoke(routineLoadJob, "modifyPropertiesInternal",
                new HashMap<String, String>(), dataSourceProperties);

        Assertions.assertEquals("stream-2", Deencapsulation.getField(routineLoadJob, "stream"));

        List<String> customKinesisShards = Deencapsulation.getField(routineLoadJob, "customKinesisShards");
        Assertions.assertTrue(customKinesisShards.isEmpty());
        List<String> openKinesisShards = Deencapsulation.getField(routineLoadJob, "openKinesisShards");
        Assertions.assertTrue(openKinesisShards.isEmpty());
        List<String> closedKinesisShards = Deencapsulation.getField(routineLoadJob, "closedKinesisShards");
        Assertions.assertTrue(closedKinesisShards.isEmpty());

        KinesisProgress progress = Deencapsulation.getField(routineLoadJob, "progress");
        Assertions.assertFalse(progress.hasShards());
        Map<String, Long> cachedLag = Deencapsulation.getField(routineLoadJob, "cachedShardWithMillsBehindLatest");
        Assertions.assertTrue(cachedLag.isEmpty());
    }

    @Test
    public void testModifyPropertiesShouldReplaceCustomShardsWhenExplicitShardsProvided() throws Exception {
        KinesisRoutineLoadJob routineLoadJob =
                new KinesisRoutineLoadJob(1L, "kinesis_routine_load_job", 1L,
                        1L, "ap-southeast-1", "stream-1", UserIdentity.ADMIN);

        Deencapsulation.setField(routineLoadJob, "customKinesisShards",
                Lists.newArrayList("shard-0"));
        Map<String, String> oldProgress = new HashMap<>();
        oldProgress.put("shard-0", "10");
        oldProgress.put("shard-1", "20");
        oldProgress.put("shard-2", "30");
        Deencapsulation.setField(routineLoadJob, "progress", new KinesisProgress(oldProgress));

        Map<String, String> alterProps = new HashMap<>();
        alterProps.put(KinesisConfiguration.KINESIS_SHARDS.getName(), "shard-1,shard-2");
        alterProps.put(KinesisConfiguration.KINESIS_POSITIONS.getName(), "101,202");
        KinesisDataSourceProperties dataSourceProperties = new KinesisDataSourceProperties(alterProps);
        dataSourceProperties.setAlter(true);
        dataSourceProperties.setTimezone("Asia/Shanghai");
        dataSourceProperties.analyze();

        Deencapsulation.invoke(routineLoadJob, "modifyPropertiesInternal",
                new HashMap<String, String>(), dataSourceProperties);

        List<String> customKinesisShards = Deencapsulation.getField(routineLoadJob, "customKinesisShards");
        Assertions.assertEquals(Lists.newArrayList("shard-1", "shard-2"), customKinesisShards);

        KinesisProgress progress = Deencapsulation.getField(routineLoadJob, "progress");
        Assertions.assertEquals("101", progress.getSequenceNumberByShard("shard-1"));
        Assertions.assertEquals("202", progress.getSequenceNumberByShard("shard-2"));
    }

    @Test
    public void testShardRefreshShouldMoveRetiredParentToClosedUntilConsumed() throws Exception {
        KinesisRoutineLoadJob routineLoadJob =
                new KinesisRoutineLoadJob(1L, "kinesis_routine_load_job", 1L,
                        1L, "ap-southeast-1", "stream-1", UserIdentity.ADMIN);

        Map<String, String> shardToSeqNum = new HashMap<>();
        shardToSeqNum.put("shard-parent", "100");
        Deencapsulation.setField(routineLoadJob, "progress", new KinesisProgress(shardToSeqNum));
        Deencapsulation.setField(routineLoadJob, "openKinesisShards", Lists.newArrayList("shard-parent"));
        Deencapsulation.setField(routineLoadJob, "closedKinesisShards", Lists.newArrayList());
        Deencapsulation.setField(routineLoadJob, "newCurrentKinesisShards",
                Lists.newArrayList("shard-child-0", "shard-child-1"));

        Assertions.assertTrue((Boolean) Deencapsulation.invoke(routineLoadJob, "isKinesisShardsChanged"));
        List<String> openKinesisShards = Deencapsulation.getField(routineLoadJob, "openKinesisShards");
        List<String> closedKinesisShards = Deencapsulation.getField(routineLoadJob, "closedKinesisShards");
        Assertions.assertEquals(new HashSet<>(Lists.newArrayList("shard-child-0", "shard-child-1")),
                new HashSet<>(openKinesisShards));
        Assertions.assertEquals(new HashSet<>(Lists.newArrayList("shard-parent")),
                new HashSet<>(closedKinesisShards));

        Deencapsulation.invoke(routineLoadJob, "updateNewShardProgress");
        KinesisProgress progress = Deencapsulation.getField(routineLoadJob, "progress");
        Assertions.assertTrue(progress.containsShard("shard-parent"));
        Assertions.assertTrue(progress.containsShard("shard-child-0"));
        Assertions.assertTrue(progress.containsShard("shard-child-1"));

        Deencapsulation.setField(routineLoadJob, "state", RoutineLoadJob.JobState.NEED_SCHEDULE);
        routineLoadJob.divideRoutineLoadJob(2);
        Assertions.assertEquals(new HashSet<>(Lists.newArrayList("shard-parent", "shard-child-0", "shard-child-1")),
                collectAssignedShards(routineLoadJob));
    }

    @Test
    public void testFullyConsumedClosedParentShouldNotReappearOnRefresh() throws Exception {
        KinesisRoutineLoadJob routineLoadJob =
                new KinesisRoutineLoadJob(1L, "kinesis_routine_load_job", 1L,
                        1L, "ap-southeast-1", "stream-1", UserIdentity.ADMIN);

        Map<String, String> parentProgress = new HashMap<>();
        parentProgress.put("shard-parent", "100");
        Deencapsulation.setField(routineLoadJob, "progress", new KinesisProgress(parentProgress));
        Deencapsulation.setField(routineLoadJob, "openKinesisShards", Lists.newArrayList("shard-parent"));
        Deencapsulation.setField(routineLoadJob, "closedKinesisShards", Lists.newArrayList());
        Deencapsulation.setField(routineLoadJob, "newCurrentKinesisShards",
                Lists.newArrayList("shard-child-0", "shard-child-1"));

        Assertions.assertTrue((Boolean) Deencapsulation.invoke(routineLoadJob, "isKinesisShardsChanged"));
        Deencapsulation.invoke(routineLoadJob, "updateNewShardProgress");

        Map<String, String> childProgress = new HashMap<>();
        childProgress.put("shard-child-0", "200");
        childProgress.put("shard-child-1", "300");
        Map<String, Long> oldLag = new HashMap<>();
        oldLag.put("shard-parent", 60_000L);
        Deencapsulation.setField(routineLoadJob, "cachedShardWithMillsBehindLatest", oldLag);
        Map<String, Long> childLag = new HashMap<>();
        childLag.put("shard-child-0", 0L);
        childLag.put("shard-child-1", 100L);
        RLTaskTxnCommitAttachment attachment =
                createCommitAttachment(createProgress(childProgress, childLag, "shard-parent"));
        Deencapsulation.invoke(routineLoadJob, "updateProgressAndOffsetsCache", attachment);

        KinesisProgress progress = Deencapsulation.getField(routineLoadJob, "progress");
        Assertions.assertFalse(progress.containsShard("shard-parent"));
        Assertions.assertTrue(progress.containsShard("shard-child-0"));
        Assertions.assertTrue(progress.containsShard("shard-child-1"));
        List<String> openKinesisShards = Deencapsulation.getField(routineLoadJob, "openKinesisShards");
        Assertions.assertEquals(new HashSet<>(Lists.newArrayList("shard-child-0", "shard-child-1")),
                new HashSet<>(openKinesisShards));
        Assertions.assertTrue(((List<String>) Deencapsulation.getField(routineLoadJob, "closedKinesisShards")).isEmpty());
        Map<String, Long> cachedLag = Deencapsulation.getField(routineLoadJob, "cachedShardWithMillsBehindLatest");
        Assertions.assertFalse(cachedLag.containsKey("shard-parent"));
        Assertions.assertEquals(0L, cachedLag.get("shard-child-0").longValue());
        Assertions.assertEquals(100L, cachedLag.get("shard-child-1").longValue());

        Deencapsulation.setField(routineLoadJob, "newCurrentKinesisShards",
                Lists.newArrayList("shard-child-0", "shard-child-1"));
        Assertions.assertFalse((Boolean) Deencapsulation.invoke(routineLoadJob, "isKinesisShardsChanged"));
    }

    @Test
    public void testModifyAndReplayPropertiesMaskSecrets() throws UserException {
        Map<String, String> sensitiveProperties = Maps.newHashMap();
        sensitiveProperties.put(KinesisConfiguration.KINESIS_ACCESS_KEY.getName(), "synthetic-access-key");
        sensitiveProperties.put(KinesisConfiguration.KINESIS_SECRET_KEY.getName(), "synthetic-secret-key");
        sensitiveProperties.put(KinesisConfiguration.KINESIS_SESSION_TOKEN.getName(), "synthetic-session-key");
        Map<String, String> sourceProperties = Maps.newHashMap(sensitiveProperties);
        sourceProperties.put(KinesisConfiguration.KINESIS_REGION.getName(), "us-east-1");
        sourceProperties.put(KinesisConfiguration.KINESIS_STREAM.getName(), "updated-stream");
        sourceProperties.put(KinesisConfiguration.KINESIS_ROLE_ARN.getName(), "arn:aws:iam::123456789012:role/test");
        Map<String, String> originalProperties = Maps.newHashMap(sourceProperties);
        KinesisDataSourceProperties dataSourceProperties = new KinesisDataSourceProperties(sourceProperties);
        dataSourceProperties.setAlter(true);
        dataSourceProperties.setTimezone("UTC");
        dataSourceProperties.analyze();

        Map<String, String> jobProperties = Maps.newHashMap();
        jobProperties.put(CreateRoutineLoadInfo.DESIRED_CONCURRENT_NUMBER_PROPERTY, "2");
        AlterRoutineLoadCommand command = Mockito.mock(AlterRoutineLoadCommand.class);
        Mockito.when(command.getAnalyzedJobProperties()).thenReturn(jobProperties);
        Mockito.when(command.getDataSourceProperties()).thenReturn(dataSourceProperties);
        Env env = Mockito.mock(Env.class);
        EditLog editLog = Mockito.mock(EditLog.class);
        Mockito.when(env.getEditLog()).thenReturn(editLog);

        try (MockedStatic<Env> envStatic = Mockito.mockStatic(Env.class)) {
            envStatic.when(Env::getCurrentEnv).thenReturn(env);
            for (boolean replay : Arrays.asList(false, true)) {
                KinesisRoutineLoadJob job = new KinesisRoutineLoadJob(1L, "kinesis_routine_load_job", 1L,
                        1L, "ap-southeast-1", "stream-1", UserIdentity.ADMIN);
                Deencapsulation.setField(job, "state", RoutineLoadJob.JobState.PAUSED);

                try (TestLogAppender appender = TestLogAppender.attach(KinesisRoutineLoadJob.class, Level.INFO)) {
                    if (replay) {
                        job.replayModifyProperties(new AlterRoutineLoadJobOperationLog(1L,
                                jobProperties, dataSourceProperties));
                    } else {
                        job.modifyProperties(command);
                    }

                    Assertions.assertTrue(appender.contains(Level.INFO,
                            "modify the properties of kinesis routine load job: 1"));
                    Assertions.assertTrue(appender.contains(Level.INFO,
                            CreateRoutineLoadInfo.DESIRED_CONCURRENT_NUMBER_PROPERTY + "=2"));
                    for (Map.Entry<String, String> property : sensitiveProperties.entrySet()) {
                        Assertions.assertTrue(appender.contains(Level.INFO, property.getKey() + "=******"));
                        Assertions.assertFalse(appender.contains(Level.INFO, property.getValue()));
                        Assertions.assertEquals(property.getValue(),
                                job.getConvertedCustomProperties().get(property.getKey()));
                    }
                    Assertions.assertTrue(appender.contains(Level.INFO, "aws.region=us-east-1"));
                    Assertions.assertTrue(appender.contains(Level.INFO, "kinesis_stream=updated-stream"));
                    Assertions.assertTrue(appender.contains(Level.INFO,
                            "aws.role_arn=arn:aws:iam::123456789012:role/test"));
                    Assertions.assertEquals("us-east-1", job.getRegion());
                    Assertions.assertEquals("updated-stream", job.getStream());
                    Assertions.assertEquals(2, (int) Deencapsulation.getField(job, "desireTaskConcurrentNum"));
                }
            }
            Mockito.verify(editLog).logAlterRoutineLoadJob(Mockito.any(AlterRoutineLoadJobOperationLog.class));
        }
        Assertions.assertEquals(originalProperties, dataSourceProperties.getOriginalDataSourceProperties());
    }

    @Test
    public void testModifyJobPropertiesWithoutDataSource() {
        Map<String, String> jobProperties = Maps.newHashMap();
        jobProperties.put(CreateRoutineLoadInfo.DESIRED_CONCURRENT_NUMBER_PROPERTY, "2");

        for (KinesisDataSourceProperties dataSourceProperties : Arrays.asList(null,
                new KinesisDataSourceProperties(Maps.newHashMap()), new KinesisDataSourceProperties(null))) {
            KinesisRoutineLoadJob job = new KinesisRoutineLoadJob(1L, "kinesis_routine_load_job", 1L,
                    1L, "ap-southeast-1", "stream-1", UserIdentity.ADMIN);
            try (TestLogAppender appender = TestLogAppender.attach(KinesisRoutineLoadJob.class, Level.INFO)) {
                job.replayModifyProperties(new AlterRoutineLoadJobOperationLog(1L,
                        jobProperties, dataSourceProperties));

                Assertions.assertTrue(appender.contains(Level.INFO,
                        "modify the properties of kinesis routine load job: 1"));
                Assertions.assertTrue(appender.contains(Level.INFO, "datasource properties: {}"));
                Assertions.assertEquals(2, (int) Deencapsulation.getField(job, "desireTaskConcurrentNum"));
            }
        }
    }

    @Test
    public void testDisplayCustomPropertiesMasksKinesisSecrets() {
        KinesisRoutineLoadJob routineLoadJob =
                new KinesisRoutineLoadJob(1L, "kinesis_routine_load_job", 1L,
                        1L, "ap-southeast-1", "stream-1", UserIdentity.ADMIN);
        Map<String, String> customProperties = Maps.newHashMap();
        customProperties.put(KinesisConfiguration.KINESIS_ACCESS_KEY.getName(), "aws_access_key");
        customProperties.put(KinesisConfiguration.KINESIS_SECRET_KEY.getName(), "aws_secret");
        customProperties.put(KinesisConfiguration.KINESIS_SESSION_TOKEN.getName(), "aws_session_secret");
        customProperties.put("aws.role_arn", "role_arn_value");
        Deencapsulation.setField(routineLoadJob, "customProperties", customProperties);

        String customPropertiesJson = routineLoadJob.customPropertiesJsonToString();
        Map<String, String> showCreateCustomProperties = routineLoadJob.getCustomProperties();

        Assertions.assertFalse(customPropertiesJson.contains("aws_access_key"));
        Assertions.assertFalse(customPropertiesJson.contains("aws_secret"));
        Assertions.assertFalse(customPropertiesJson.contains("aws_session_secret"));
        Assertions.assertTrue(customPropertiesJson.contains("\"aws.access_key\":\"******\""));
        Assertions.assertTrue(customPropertiesJson.contains("\"aws.secret_key\":\"******\""));
        Assertions.assertTrue(customPropertiesJson.contains("\"aws.session_key\":\"******\""));
        Assertions.assertTrue(customPropertiesJson.contains("\"aws.role_arn\":\"role_arn_value\""));
        Assertions.assertEquals("******", showCreateCustomProperties.get("property.aws.access_key"));
        Assertions.assertEquals("******", showCreateCustomProperties.get("property.aws.secret_key"));
        Assertions.assertEquals("******", showCreateCustomProperties.get("property.aws.session_key"));
        Assertions.assertEquals("role_arn_value", showCreateCustomProperties.get("property.aws.role_arn"));
    }

    @Test
    public void testKinesisConfigurationMaskProperties() {
        Assertions.assertTrue(KinesisConfiguration.isSensitiveProperty("aws.access_key"));
        Assertions.assertTrue(KinesisConfiguration.isSensitiveProperty("property.aws.secret_key"));
        Assertions.assertTrue(KinesisConfiguration.isSensitiveProperty("PrOpErTy.AwS.SeSsIoN_kEy"));
        Assertions.assertFalse(KinesisConfiguration.isSensitiveProperty("aws.role_arn"));
        Assertions.assertTrue(KinesisConfiguration.maskProperties(null).isEmpty());
    }

    private Set<String> collectAssignedShards(KinesisRoutineLoadJob routineLoadJob) {
        List<RoutineLoadTaskInfo> routineLoadTaskInfoList =
                Deencapsulation.getField(routineLoadJob, "routineLoadTaskInfoList");
        Set<String> assignedShards = new HashSet<>();
        for (RoutineLoadTaskInfo taskInfo : routineLoadTaskInfoList) {
            assignedShards.addAll(((KinesisTaskInfo) taskInfo).getShards());
        }
        return assignedShards;
    }

    private RLTaskTxnCommitAttachment createCommitAttachment(KinesisProgress progress) {
        RLTaskTxnCommitAttachment attachment = new RLTaskTxnCommitAttachment();
        Deencapsulation.setField(attachment, "progress", progress);
        return attachment;
    }

    private KinesisProgress createProgress(Map<String, String> shardToSeqNum, Map<String, Long> lagMap,
            String... closedShards) {
        KinesisProgress progress = new KinesisProgress(shardToSeqNum);
        Map<String, Long> shardIdToMillsBehindLatest = Maps.newConcurrentMap();
        shardIdToMillsBehindLatest.putAll(lagMap);
        Deencapsulation.setField(progress, "shardIdToMillsBehindLatest", shardIdToMillsBehindLatest);
        Deencapsulation.setField(progress, "closedShardIds", new HashSet<>(Lists.newArrayList(closedShards)));
        return progress;
    }
}
