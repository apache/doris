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
import org.apache.doris.catalog.Database;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.Table;
import org.apache.doris.cloud.transaction.TxnUtil;
import org.apache.doris.common.Config;
import org.apache.doris.common.InternalErrorCode;
import org.apache.doris.common.Pair;
import org.apache.doris.common.UserException;
import org.apache.doris.common.jmockit.Deencapsulation;
import org.apache.doris.datasource.InternalCatalog;
import org.apache.doris.datasource.kafka.KafkaUtil;
import org.apache.doris.datasource.property.fileformat.CsvFileFormatProperties;
import org.apache.doris.load.routineload.kafka.KafkaProgress;
import org.apache.doris.load.routineload.kafka.KafkaRoutineLoadJob;
import org.apache.doris.load.routineload.kafka.KafkaTaskInfo;
import org.apache.doris.nereids.trees.plans.commands.info.CreateRoutineLoadInfo;
import org.apache.doris.persist.AlterRoutineLoadJobOperationLog;
import org.apache.doris.persist.EditLog;
import org.apache.doris.persist.RoutineLoadOperation;
import org.apache.doris.qe.OriginStatement;
import org.apache.doris.thrift.TKafkaRLTaskProgress;
import org.apache.doris.thrift.TLoadSourceType;
import org.apache.doris.thrift.TRLTaskTxnCommitAttachment;
import org.apache.doris.thrift.TUniqueId;
import org.apache.doris.thrift.TUniqueKeyUpdateMode;
import org.apache.doris.transaction.GlobalTransactionMgrIface;
import org.apache.doris.transaction.TransactionException;
import org.apache.doris.transaction.TransactionState;
import org.apache.doris.transaction.TxnStateCallbackFactory;

import com.google.common.base.Strings;
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import org.apache.kafka.common.PartitionInfo;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

public class RoutineLoadJobTest {
    @Test
    public void testFirstErrorMsgInTxnCommitAttachment() {
        String overlongFirstErrorMsg = Strings.repeat("x", Config.first_error_msg_max_length + 1);
        TRLTaskTxnCommitAttachment thriftAttachment = new TRLTaskTxnCommitAttachment();
        thriftAttachment.setLoadSourceType(TLoadSourceType.KAFKA);
        thriftAttachment.setId(new TUniqueId(1, 2));
        thriftAttachment.setJobId(3);
        thriftAttachment.setKafkaRLTaskProgress(new TKafkaRLTaskProgress(Maps.newHashMap()));
        thriftAttachment.setErrorLogUrl("http://127.0.0.1/error_log");
        thriftAttachment.setFirstErrorMsg(overlongFirstErrorMsg);

        RLTaskTxnCommitAttachment attachment = new RLTaskTxnCommitAttachment(thriftAttachment);
        Assertions.assertEquals(Config.first_error_msg_max_length, attachment.getFirstErrorMsg().length());
        Assertions.assertTrue(attachment.getFirstErrorMsg().endsWith("..."));

        RLTaskTxnCommitAttachment cloudAttachment = TxnUtil.rtTaskTxnCommitAttachmentFromPb(
                TxnUtil.rlTaskTxnCommitAttachmentToPb(attachment));
        Assertions.assertEquals("http://127.0.0.1/error_log", cloudAttachment.getErrorLogUrl());
        Assertions.assertEquals(attachment.getFirstErrorMsg(), cloudAttachment.getFirstErrorMsg());
    }

    @Test
    public void testAfterAbortedReasonOffsetOutOfRange() throws UserException {
        Env env = Mockito.mock(Env.class);
        EditLog editLog = Mockito.mock(EditLog.class);
        TransactionState transactionState = Mockito.mock(TransactionState.class);
        RoutineLoadTaskInfo routineLoadTaskInfo = Mockito.mock(RoutineLoadTaskInfo.class);

        List<RoutineLoadTaskInfo> routineLoadTaskInfoList = Lists.newArrayList();
        routineLoadTaskInfoList.add(routineLoadTaskInfo);
        long txnId = 1L;

        Mockito.when(transactionState.getTransactionId()).thenReturn(txnId);
        Mockito.when(routineLoadTaskInfo.getTxnId()).thenReturn(txnId);

        try (MockedStatic<Env> envStatic = Mockito.mockStatic(Env.class)) {
            envStatic.when(Env::getCurrentEnv).thenReturn(env);
            Mockito.when(env.getEditLog()).thenReturn(editLog);

            String txnStatusChangeReasonString = TransactionState.TxnStatusChangeReason.OFFSET_OUT_OF_RANGE.toString();
            RoutineLoadJob routineLoadJob = new KafkaRoutineLoadJob();
            Deencapsulation.setField(routineLoadJob, "routineLoadTaskInfoList", routineLoadTaskInfoList);
            routineLoadJob.writeLock();
            routineLoadJob.afterAborted(transactionState, true, txnStatusChangeReasonString);

            Assertions.assertEquals(RoutineLoadJob.JobState.PAUSED, routineLoadJob.getState());
        }
    }

    @Test
    public void testAfterAborted() throws UserException {
        TransactionState transactionState = Mockito.mock(TransactionState.class);
        KafkaTaskInfo routineLoadTaskInfo = Mockito.mock(KafkaTaskInfo.class);

        List<RoutineLoadTaskInfo> routineLoadTaskInfoList = Lists.newArrayList();
        routineLoadTaskInfoList.add(routineLoadTaskInfo);
        long txnId = 1L;

        RLTaskTxnCommitAttachment attachment = new RLTaskTxnCommitAttachment();
        TKafkaRLTaskProgress tKafkaRLTaskProgress = new TKafkaRLTaskProgress();
        tKafkaRLTaskProgress.partitionCmtOffset = Maps.newHashMap();
        KafkaProgress kafkaProgress = new KafkaProgress(tKafkaRLTaskProgress);
        Deencapsulation.setField(attachment, "progress", kafkaProgress);
        Deencapsulation.setField(attachment, "errorLogUrl", "http://127.0.0.1/error_log");
        Deencapsulation.setField(attachment, "firstErrorMsg", "invalid source row");

        KafkaProgress currentProgress = new KafkaProgress(tKafkaRLTaskProgress);

        Mockito.when(transactionState.getTransactionId()).thenReturn(txnId);
        Mockito.when(routineLoadTaskInfo.getTxnId()).thenReturn(txnId);
        Mockito.doReturn(attachment).when(transactionState).getTxnCommitAttachment();
        Mockito.when(routineLoadTaskInfo.getPartitions()).thenReturn(Lists.newArrayList());

        String txnStatusChangeReasonString = "no data";
        RoutineLoadJob routineLoadJob = new KafkaRoutineLoadJob();
        Deencapsulation.setField(routineLoadJob, "state", RoutineLoadJob.JobState.RUNNING);
        Deencapsulation.setField(routineLoadJob, "routineLoadTaskInfoList", routineLoadTaskInfoList);
        Deencapsulation.setField(routineLoadJob, "progress", currentProgress);
        routineLoadJob.writeLock();
        routineLoadJob.afterAborted(transactionState, true, txnStatusChangeReasonString);
        RoutineLoadStatistic jobStatistic = Deencapsulation.getField(routineLoadJob, "jobStatistic");

        Assertions.assertEquals(RoutineLoadJob.JobState.RUNNING, routineLoadJob.getState());
        Assertions.assertEquals(new Long(1), Deencapsulation.getField(jobStatistic, "abortedTaskNum"));
        Assertions.assertEquals("http://127.0.0.1/error_log", routineLoadJob.getErrorLogUrls().peek());
        Assertions.assertEquals("invalid source row", routineLoadJob.getFirstErrorMsg());
    }

    @Test
    public void testAfterCommittedWhileTaskAborted() throws UserException {
        Mockito.mock(Env.class);
        TransactionState transactionState = Mockito.mock(TransactionState.class);
        KafkaProgress progress = Mockito.mock(KafkaProgress.class);

        List<RoutineLoadTaskInfo> routineLoadTaskInfoList = Lists.newArrayList();
        long txnId = 1L;

        Mockito.when(transactionState.getTransactionId()).thenReturn(txnId);

        RoutineLoadJob routineLoadJob = new KafkaRoutineLoadJob();
        Deencapsulation.setField(routineLoadJob, "state", RoutineLoadJob.JobState.RUNNING);
        Deencapsulation.setField(routineLoadJob, "routineLoadTaskInfoList", routineLoadTaskInfoList);
        Deencapsulation.setField(routineLoadJob, "progress", progress);
        try {
            routineLoadJob.writeLock();
            routineLoadJob.afterCommitted(transactionState, true);
        } catch (TransactionException e) {
            Assertions.fail();
        }
    }

    @Test
    public void testGetShowInfo() {
        KafkaProgress kafkaProgress = Mockito.mock(KafkaProgress.class);
        UserIdentity userIdentity = Mockito.mock(UserIdentity.class);

        Mockito.when(userIdentity.getQualifiedUser()).thenReturn("root");

        RoutineLoadJob routineLoadJob = new KafkaRoutineLoadJob();
        Deencapsulation.setField(routineLoadJob, "state", RoutineLoadJob.JobState.PAUSED);
        ErrorReason errorReason = new ErrorReason(InternalErrorCode.INTERNAL_ERR,
                TransactionState.TxnStatusChangeReason.OFFSET_OUT_OF_RANGE.toString());
        Deencapsulation.setField(routineLoadJob, "pauseReason", errorReason);
        Deencapsulation.setField(routineLoadJob, "progress", kafkaProgress);
        Deencapsulation.setField(routineLoadJob, "userIdentity", userIdentity);
        Deencapsulation.setField(routineLoadJob, "firstErrorMsg", "invalid source row");

        List<String> showInfo = routineLoadJob.getShowInfo();
        Assertions.assertEquals(true, showInfo.stream().filter(entity -> !Strings.isNullOrEmpty(entity))
                .anyMatch(entity -> entity.equals(errorReason.toString())));
        Assertions.assertEquals(24, showInfo.size());
        Assertions.assertEquals("invalid source row", showInfo.get(23));
    }

    @Test
    public void testUpdateWhileDbDeleted() throws UserException {
        Env env = Mockito.mock(Env.class);
        InternalCatalog catalog = Mockito.mock(InternalCatalog.class);
        EditLog editLog = Mockito.mock(EditLog.class);
        GlobalTransactionMgrIface globalTxnMgr = Mockito.mock(GlobalTransactionMgrIface.class);
        TxnStateCallbackFactory callbackFactory = Mockito.mock(TxnStateCallbackFactory.class);

        try (MockedStatic<Env> envStatic = Mockito.mockStatic(Env.class)) {
            envStatic.when(Env::getCurrentEnv).thenReturn(env);
            envStatic.when(Env::getCurrentInternalCatalog).thenReturn(catalog);
            envStatic.when(Env::getCurrentGlobalTransactionMgr).thenReturn(globalTxnMgr);
            Mockito.when(env.getInternalCatalog()).thenReturn(catalog);
            Mockito.when(env.getEditLog()).thenReturn(editLog);
            Mockito.when(globalTxnMgr.getCallbackFactory()).thenReturn(callbackFactory);
            Mockito.doReturn(null).when(catalog).getDbNullable(Mockito.anyLong());

            RoutineLoadJob routineLoadJob = new KafkaRoutineLoadJob();
            routineLoadJob.update();

            Assertions.assertEquals(RoutineLoadJob.JobState.CANCELLED, routineLoadJob.getState());
        }
    }

    @Test
    public void testUpdateWhileTableDeleted() throws UserException {
        Env env = Mockito.mock(Env.class);
        InternalCatalog catalog = Mockito.mock(InternalCatalog.class);
        Database database = Mockito.mock(Database.class);
        EditLog editLog = Mockito.mock(EditLog.class);
        GlobalTransactionMgrIface globalTxnMgr = Mockito.mock(GlobalTransactionMgrIface.class);
        TxnStateCallbackFactory callbackFactory = Mockito.mock(TxnStateCallbackFactory.class);

        try (MockedStatic<Env> envStatic = Mockito.mockStatic(Env.class)) {
            envStatic.when(Env::getCurrentEnv).thenReturn(env);
            envStatic.when(Env::getCurrentInternalCatalog).thenReturn(catalog);
            envStatic.when(Env::getCurrentGlobalTransactionMgr).thenReturn(globalTxnMgr);
            Mockito.when(env.getInternalCatalog()).thenReturn(catalog);
            Mockito.when(env.getEditLog()).thenReturn(editLog);
            Mockito.when(globalTxnMgr.getCallbackFactory()).thenReturn(callbackFactory);
            Mockito.doReturn(database).when(catalog).getDbNullable(Mockito.anyLong());
            Mockito.doReturn(null).when(database).getTableNullable(Mockito.anyLong());

            RoutineLoadJob routineLoadJob = new KafkaRoutineLoadJob();
            routineLoadJob.update();

            Assertions.assertEquals(RoutineLoadJob.JobState.CANCELLED, routineLoadJob.getState());
        }
    }

    @Test
    public void testUpdateWhilePartitionChanged() throws UserException {
        Env env = Mockito.mock(Env.class);
        InternalCatalog catalog = Mockito.mock(InternalCatalog.class);
        Database database = Mockito.mock(Database.class);
        Table table = Mockito.mock(Table.class);
        PartitionInfo partitionInfo = Mockito.mock(PartitionInfo.class);
        KafkaProgress kafkaProgress = Mockito.mock(KafkaProgress.class);

        List<PartitionInfo> partitionInfoList = Lists.newArrayList();
        partitionInfoList.add(partitionInfo);

        try (MockedStatic<Env> envStatic = Mockito.mockStatic(Env.class);
                MockedStatic<KafkaUtil> kafkaUtilStatic = Mockito.mockStatic(KafkaUtil.class)) {
            envStatic.when(Env::getCurrentEnv).thenReturn(env);
            envStatic.when(Env::getCurrentInternalCatalog).thenReturn(catalog);
            Mockito.when(env.getInternalCatalog()).thenReturn(catalog);
            Mockito.doReturn(database).when(catalog).getDbNullable(Mockito.anyLong());
            Mockito.doReturn(table).when(database).getTableNullable(Mockito.anyLong());

            kafkaUtilStatic.when(() -> KafkaUtil.getAllKafkaPartitions(
                    Mockito.anyString(), Mockito.anyString(), Mockito.anyMap(), Mockito.nullable(String.class)))
                    .thenReturn(Lists.newArrayList(1, 2, 3));

            kafkaUtilStatic.when(() -> KafkaUtil.getRealOffsets(
                    Mockito.anyString(), Mockito.anyString(), Mockito.anyMap(), Mockito.anyList(),
                    Mockito.nullable(String.class)))
                    .thenAnswer(inv -> {
                        List<Pair<Integer, Long>> pairList = new ArrayList<>();
                        pairList.add(Pair.of(1, 0L));
                        return pairList;
                    });

            RoutineLoadJob routineLoadJob = new KafkaRoutineLoadJob();
            Deencapsulation.setField(routineLoadJob, "progress", kafkaProgress);
            routineLoadJob.update();

            Assertions.assertEquals(RoutineLoadJob.JobState.NEED_SCHEDULE, routineLoadJob.getState());
        }
    }

    @Test
    public void testUpdateNumOfDataErrorRowMoreThanMax() {
        Env env = Mockito.mock(Env.class);
        EditLog editLog = Mockito.mock(EditLog.class);

        try (MockedStatic<Env> envStatic = Mockito.mockStatic(Env.class)) {
            envStatic.when(Env::getCurrentEnv).thenReturn(env);
            Mockito.when(env.getEditLog()).thenReturn(editLog);

            RoutineLoadJob routineLoadJob = new KafkaRoutineLoadJob();
            Deencapsulation.setField(routineLoadJob, "maxErrorNum", 0);
            Deencapsulation.setField(routineLoadJob, "maxBatchRows", 0);
            Deencapsulation.invoke(routineLoadJob, "updateNumOfData", 1L, 1L, 0L, 1L, 1L, false);

            Assertions.assertEquals(RoutineLoadJob.JobState.PAUSED, Deencapsulation.getField(routineLoadJob, "state"));
        }
    }

    @Test
    public void testUpdateTotalMoreThanBatch() {
        RoutineLoadJob routineLoadJob = new KafkaRoutineLoadJob();
        Deencapsulation.setField(routineLoadJob, "state", RoutineLoadJob.JobState.RUNNING);
        Deencapsulation.setField(routineLoadJob, "maxErrorNum", 10);
        Deencapsulation.setField(routineLoadJob, "maxBatchRows", 10);
        RoutineLoadStatistic jobStatistic = Deencapsulation.getField(routineLoadJob, "jobStatistic");
        Deencapsulation.setField(jobStatistic, "currentErrorRows", 1);
        Deencapsulation.setField(jobStatistic, "currentTotalRows", 99);
        Deencapsulation.setField(routineLoadJob, "otherMsg", "previous warning");
        routineLoadJob.getErrorLogUrls().add("http://127.0.0.1/error_log");
        Deencapsulation.setField(routineLoadJob, "firstErrorMsg", "invalid source row");
        Deencapsulation.invoke(routineLoadJob, "updateNumOfData", 2L, 0L, 0L, 1L, 1L, false);

        Assertions.assertEquals(RoutineLoadJob.JobState.RUNNING, Deencapsulation.getField(routineLoadJob, "state"));
        Assertions.assertEquals(new Long(0), Deencapsulation.getField(jobStatistic, "currentErrorRows"));
        Assertions.assertEquals(new Long(0), Deencapsulation.getField(jobStatistic, "currentTotalRows"));
        Assertions.assertEquals("", Deencapsulation.getField(routineLoadJob, "otherMsg"));
        Assertions.assertTrue(routineLoadJob.getErrorLogUrls().isEmpty());
        Assertions.assertEquals("", routineLoadJob.getFirstErrorMsg());

    }

    @Test
    public void testGetBeIdToConcurrentTaskNum() {
        RoutineLoadTaskInfo routineLoadTaskInfo = Mockito.mock(RoutineLoadTaskInfo.class);
        RoutineLoadTaskInfo routineLoadTaskInfo1 = Mockito.mock(RoutineLoadTaskInfo.class);

        RoutineLoadJob routineLoadJob = new KafkaRoutineLoadJob();
        List<RoutineLoadTaskInfo> routineLoadTaskInfoList = Lists.newArrayList();
        routineLoadTaskInfoList.add(routineLoadTaskInfo);
        routineLoadTaskInfoList.add(routineLoadTaskInfo1);
        Deencapsulation.setField(routineLoadJob, "routineLoadTaskInfoList", routineLoadTaskInfoList);

        Mockito.when(routineLoadTaskInfo.getBeId()).thenReturn(1L);
        Mockito.when(routineLoadTaskInfo1.getBeId()).thenReturn(1L);

        Map<Long, Integer> beIdConcurrentTasksNum = routineLoadJob.getBeCurrentTasksNumMap();
        Assertions.assertEquals(2, (int) beIdConcurrentTasksNum.get(1L));
    }

    @Test
    public void testGetShowCreateInfo() throws UserException {
        KafkaRoutineLoadJob routineLoadJob = new KafkaRoutineLoadJob(111L, "test_load", 1,
                11, "localhost:9092", "test_topic", UserIdentity.ADMIN);
        Deencapsulation.setField(routineLoadJob, "maxErrorNum", 10);
        Deencapsulation.setField(routineLoadJob, "maxBatchRows", 10);
        String showCreateInfo = routineLoadJob.getShowCreateInfo();
        String expect = "CREATE ROUTINE LOAD test_load ON 11\n"
                + "WITH APPEND\n"
                + "PROPERTIES\n"
                + "(\n"
                + "\"desired_concurrent_number\" = \"0\",\n"
                + "\"max_error_number\" = \"10\",\n"
                + "\"max_filter_ratio\" = \"1.0\",\n"
                + "\"max_batch_interval\" = \"60\",\n"
                + "\"max_batch_rows\" = \"10\",\n"
                + "\"max_batch_size\" = \"1073741824\",\n"
                + "\"format\" = \"csv\",\n"
                + "\"strip_outer_array\" = \"false\",\n"
                + "\"num_as_string\" = \"false\",\n"
                + "\"fuzzy_parse\" = \"false\",\n"
                + "\"strict_mode\" = \"false\",\n"
                + "\"timezone\" = \"Asia/Shanghai\",\n"
                + "\"send_batch_parallelism\" = \"1\",\n"
                + "\"exec_mem_limit\" = \"2147483648\"\n"
                + ")\n"
                + "FROM KAFKA\n"
                + "(\n"
                + "\"kafka_broker_list\" = \"localhost:9092\",\n"
                + "\"kafka_topic\" = \"test_topic\"\n"
                + ");";
        System.out.println(showCreateInfo);
        Assertions.assertEquals(expect, showCreateInfo);
    }

    // The statement carries the compute group the job declares, as the last ALTER left it, so a job
    // recreated from it stays pinned instead of running in the recreating session's group.
    @Test
    public void testGetShowCreateInfoCarriesDeclaredComputeGroup() throws UserException {
        KafkaRoutineLoadJob routineLoadJob = new KafkaRoutineLoadJob(111L, "test_load", 1,
                11, "localhost:9092", "test_topic", UserIdentity.ADMIN);
        Deencapsulation.setField(routineLoadJob, "maxErrorNum", 10);
        Deencapsulation.setField(routineLoadJob, "maxBatchRows", 10);
        // what CREATE ROUTINE LOAD ... PROPERTIES("compute_group" = "cg_a") stores
        Map<String, String> jobProperties = Deencapsulation.getField(routineLoadJob, "jobProperties");
        jobProperties.put(RoutineLoadJob.COMPUTE_GROUP, "cg_a");
        // ALTER ROUTINE LOAD ... PROPERTIES("compute_group" = "cg_b"); modifyProperties and its replay
        // install the new properties through the same code, the replay only writes no edit log
        Map<String, String> alteredProperties = Maps.newHashMap();
        alteredProperties.put(CreateRoutineLoadInfo.COMPUTE_GROUP, "cg_b");
        routineLoadJob.replayModifyProperties(new AlterRoutineLoadJobOperationLog(111L, alteredProperties, null));

        String expect = "CREATE ROUTINE LOAD test_load ON 11\n"
                + "WITH APPEND\n"
                + "PROPERTIES\n"
                + "(\n"
                + "\"desired_concurrent_number\" = \"0\",\n"
                + "\"max_error_number\" = \"10\",\n"
                + "\"max_filter_ratio\" = \"1.0\",\n"
                + "\"max_batch_interval\" = \"60\",\n"
                + "\"max_batch_rows\" = \"10\",\n"
                + "\"max_batch_size\" = \"1073741824\",\n"
                + "\"format\" = \"csv\",\n"
                + "\"strip_outer_array\" = \"false\",\n"
                + "\"num_as_string\" = \"false\",\n"
                + "\"fuzzy_parse\" = \"false\",\n"
                + "\"strict_mode\" = \"false\",\n"
                + "\"timezone\" = \"Asia/Shanghai\",\n"
                + "\"send_batch_parallelism\" = \"1\",\n"
                + "\"compute_group\" = \"cg_b\",\n"
                + "\"exec_mem_limit\" = \"2147483648\"\n"
                + ")\n"
                + "FROM KAFKA\n"
                + "(\n"
                + "\"kafka_broker_list\" = \"localhost:9092\",\n"
                + "\"kafka_topic\" = \"test_topic\"\n"
                + ");";
        Assertions.assertEquals(expect, routineLoadJob.getShowCreateInfo());
    }

    // The properties that change how rows are parsed and written, printed as literals the statement parses back
    // from. RoutineLoadShowCreateRoundTripTest recreates jobs from the statement.
    @Test
    public void testGetShowCreateInfoCarriesWriteProperties() throws UserException {
        KafkaRoutineLoadJob routineLoadJob = new KafkaRoutineLoadJob(111L, "test_load", 1,
                11, "localhost:9092", "test_topic", UserIdentity.ADMIN);
        Deencapsulation.setField(routineLoadJob, "maxErrorNum", 10);
        Deencapsulation.setField(routineLoadJob, "maxBatchRows", 10);
        Deencapsulation.setField(routineLoadJob, "sendBatchParallelism", 3);
        Deencapsulation.setField(routineLoadJob, "loadToSingleTablet", true);
        Deencapsulation.setField(routineLoadJob, "enclose", (byte) '"');
        Deencapsulation.setField(routineLoadJob, "escape", (byte) '\\');
        Map<String, String> jobProperties = Deencapsulation.getField(routineLoadJob, "jobProperties");
        jobProperties.put(CreateRoutineLoadInfo.WORKLOAD_GROUP, "wg1");
        jobProperties.put(CsvFileFormatProperties.PROP_EMPTY_FIELD_AS_NULL, "true");
        routineLoadJob.setComment("the \"test\" job");

        String expect = "CREATE ROUTINE LOAD test_load ON 11\n"
                + "WITH APPEND\n"
                + "PROPERTIES\n"
                + "(\n"
                + "\"desired_concurrent_number\" = \"0\",\n"
                + "\"max_error_number\" = \"10\",\n"
                + "\"max_filter_ratio\" = \"1.0\",\n"
                + "\"max_batch_interval\" = \"60\",\n"
                + "\"max_batch_rows\" = \"10\",\n"
                + "\"max_batch_size\" = \"1073741824\",\n"
                + "\"format\" = \"csv\",\n"
                + "\"strip_outer_array\" = \"false\",\n"
                + "\"num_as_string\" = \"false\",\n"
                + "\"fuzzy_parse\" = \"false\",\n"
                + "\"enclose\" = \"\"\"\",\n"
                + "\"escape\" = \"\\\\\",\n"
                + "\"empty_field_as_null\" = \"true\",\n"
                + "\"strict_mode\" = \"false\",\n"
                + "\"timezone\" = \"Asia/Shanghai\",\n"
                + "\"send_batch_parallelism\" = \"3\",\n"
                + "\"load_to_single_tablet\" = \"true\",\n"
                + "\"workload_group\" = \"wg1\",\n"
                + "\"exec_mem_limit\" = \"2147483648\"\n"
                + ")\n"
                + "FROM KAFKA\n"
                + "(\n"
                + "\"kafka_broker_list\" = \"localhost:9092\",\n"
                + "\"kafka_topic\" = \"test_topic\"\n"
                + ")\n"
                + "COMMENT \"the \"\"test\"\" job\";";
        Assertions.assertEquals(expect, routineLoadJob.getShowCreateInfo());
    }

    @Test
    public void testParseUniqueKeyUpdateMode() {
        // Test valid mode strings
        Assertions.assertEquals(TUniqueKeyUpdateMode.UPSERT,
                CreateRoutineLoadInfo.parseUniqueKeyUpdateMode("UPSERT"));
        Assertions.assertEquals(TUniqueKeyUpdateMode.UPSERT,
                CreateRoutineLoadInfo.parseUniqueKeyUpdateMode("upsert"));
        Assertions.assertEquals(TUniqueKeyUpdateMode.UPDATE_FIXED_COLUMNS,
                CreateRoutineLoadInfo.parseUniqueKeyUpdateMode("UPDATE_FIXED_COLUMNS"));
        Assertions.assertEquals(TUniqueKeyUpdateMode.UPDATE_FIXED_COLUMNS,
                CreateRoutineLoadInfo.parseUniqueKeyUpdateMode("update_fixed_columns"));
        Assertions.assertEquals(TUniqueKeyUpdateMode.UPDATE_FLEXIBLE_COLUMNS,
                CreateRoutineLoadInfo.parseUniqueKeyUpdateMode("UPDATE_FLEXIBLE_COLUMNS"));
        Assertions.assertEquals(TUniqueKeyUpdateMode.UPDATE_FLEXIBLE_COLUMNS,
                CreateRoutineLoadInfo.parseUniqueKeyUpdateMode("Update_Flexible_Columns"));

        // Test invalid mode strings
        Assertions.assertNull(CreateRoutineLoadInfo.parseUniqueKeyUpdateMode(null));
        Assertions.assertNull(CreateRoutineLoadInfo.parseUniqueKeyUpdateMode("INVALID"));
        Assertions.assertNull(CreateRoutineLoadInfo.parseUniqueKeyUpdateMode(""));
        Assertions.assertNull(CreateRoutineLoadInfo.parseUniqueKeyUpdateMode("PARTIAL_UPDATE"));
    }

    @Test
    public void testParseAndValidateUniqueKeyUpdateMode() throws Exception {
        // Test valid mode strings
        Assertions.assertEquals(TUniqueKeyUpdateMode.UPSERT,
                CreateRoutineLoadInfo.parseAndValidateUniqueKeyUpdateMode("UPSERT"));
        Assertions.assertEquals(TUniqueKeyUpdateMode.UPDATE_FIXED_COLUMNS,
                CreateRoutineLoadInfo.parseAndValidateUniqueKeyUpdateMode("UPDATE_FIXED_COLUMNS"));
        Assertions.assertEquals(TUniqueKeyUpdateMode.UPDATE_FLEXIBLE_COLUMNS,
                CreateRoutineLoadInfo.parseAndValidateUniqueKeyUpdateMode("UPDATE_FLEXIBLE_COLUMNS"));

        // Test invalid mode string throws exception
        try {
            CreateRoutineLoadInfo.parseAndValidateUniqueKeyUpdateMode("INVALID_MODE");
            Assertions.fail("Expected AnalysisException");
        } catch (Exception e) {
            Assertions.assertTrue(e.getMessage().contains("unique_key_update_mode"));
            Assertions.assertTrue(e.getMessage().contains("INVALID_MODE"));
        }
    }

    @Test
    public void testUniqueKeyUpdateModeInJobProperties() {
        // Test that uniqueKeyUpdateMode is properly stored in jobProperties
        KafkaRoutineLoadJob job = new KafkaRoutineLoadJob();
        Map<String, String> jobProperties = Maps.newHashMap();
        jobProperties.put(CreateRoutineLoadInfo.UNIQUE_KEY_UPDATE_MODE, "UPDATE_FLEXIBLE_COLUMNS");
        Deencapsulation.setField(job, "jobProperties", jobProperties);
        Deencapsulation.setField(job, "uniqueKeyUpdateMode", TUniqueKeyUpdateMode.UPDATE_FLEXIBLE_COLUMNS);

        Assertions.assertEquals(TUniqueKeyUpdateMode.UPDATE_FLEXIBLE_COLUMNS, job.getUniqueKeyUpdateMode());
    }

    @Test
    public void testBackwardCompatibilityPartialColumnsToUniqueKeyUpdateMode() throws Exception {
        // Test backward compatibility: partial_columns=true should map to UPDATE_FIXED_COLUMNS
        // This tests the logic in gsonPostProcess without calling the full method
        KafkaRoutineLoadJob job = new KafkaRoutineLoadJob();
        Map<String, String> jobProperties = Maps.newHashMap();
        jobProperties.put(CreateRoutineLoadInfo.PARTIAL_COLUMNS, "true");
        // Note: UNIQUE_KEY_UPDATE_MODE is NOT set - testing backward compatibility
        Deencapsulation.setField(job, "jobProperties", jobProperties);
        Deencapsulation.setField(job, "uniqueKeyUpdateMode", TUniqueKeyUpdateMode.UPSERT);

        // Simulate the backward compatibility logic from gsonPostProcess
        TUniqueKeyUpdateMode uniqueKeyUpdateMode = Deencapsulation.getField(job, "uniqueKeyUpdateMode");
        boolean isPartialUpdate = false;

        // Process PARTIAL_COLUMNS when UNIQUE_KEY_UPDATE_MODE is not set
        if (uniqueKeyUpdateMode == TUniqueKeyUpdateMode.UPSERT) {
            String partialColumnsValue = jobProperties.get(CreateRoutineLoadInfo.PARTIAL_COLUMNS);
            isPartialUpdate = Boolean.parseBoolean(partialColumnsValue);
            if (isPartialUpdate) {
                uniqueKeyUpdateMode = TUniqueKeyUpdateMode.UPDATE_FIXED_COLUMNS;
            }
        }

        // Verify the backward compatibility logic
        Assertions.assertEquals(TUniqueKeyUpdateMode.UPDATE_FIXED_COLUMNS, uniqueKeyUpdateMode);
        Assertions.assertTrue(isPartialUpdate);
    }

    @Test
    public void testUniqueKeyUpdateModeTakesPrecedenceOverPartialColumns() throws Exception {
        // Test that unique_key_update_mode takes precedence over partial_columns
        // This tests the logic in gsonPostProcess without calling the full method
        KafkaRoutineLoadJob job = new KafkaRoutineLoadJob();
        Map<String, String> jobProperties = Maps.newHashMap();
        jobProperties.put(CreateRoutineLoadInfo.UNIQUE_KEY_UPDATE_MODE, "UPDATE_FLEXIBLE_COLUMNS");
        jobProperties.put(CreateRoutineLoadInfo.PARTIAL_COLUMNS, "true");
        Deencapsulation.setField(job, "jobProperties", jobProperties);

        // Simulate the precedence logic from gsonPostProcess
        TUniqueKeyUpdateMode uniqueKeyUpdateMode = TUniqueKeyUpdateMode.UPSERT;
        boolean isPartialUpdate = false;

        // Process UNIQUE_KEY_UPDATE_MODE first (takes precedence)
        if (jobProperties.containsKey(CreateRoutineLoadInfo.UNIQUE_KEY_UPDATE_MODE)) {
            String modeValue = jobProperties.get(CreateRoutineLoadInfo.UNIQUE_KEY_UPDATE_MODE);
            TUniqueKeyUpdateMode mode = CreateRoutineLoadInfo.parseUniqueKeyUpdateMode(modeValue);
            if (mode != null) {
                uniqueKeyUpdateMode = mode;
                isPartialUpdate = (uniqueKeyUpdateMode == TUniqueKeyUpdateMode.UPDATE_FIXED_COLUMNS);
            }
        }

        // Process PARTIAL_COLUMNS only if UNIQUE_KEY_UPDATE_MODE results in UPSERT
        if (uniqueKeyUpdateMode == TUniqueKeyUpdateMode.UPSERT) {
            String partialColumnsValue = jobProperties.get(CreateRoutineLoadInfo.PARTIAL_COLUMNS);
            isPartialUpdate = Boolean.parseBoolean(partialColumnsValue);
            if (isPartialUpdate) {
                uniqueKeyUpdateMode = TUniqueKeyUpdateMode.UPDATE_FIXED_COLUMNS;
            }
        }

        // unique_key_update_mode should take precedence
        Assertions.assertEquals(TUniqueKeyUpdateMode.UPDATE_FLEXIBLE_COLUMNS, uniqueKeyUpdateMode);
        // isPartialUpdate should be false for UPDATE_FLEXIBLE_COLUMNS
        Assertions.assertFalse(isPartialUpdate);
    }

    // When a job is cancelled, the CANCELLED operation persisted to edit log must carry the error reason,
    // so that followers replaying the log (and a promoted new master) keep the cancel reason.
    @Test
    public void testCancelledOperationCarriesReason() throws UserException {
        Env env = Mockito.mock(Env.class);
        InternalCatalog catalog = Mockito.mock(InternalCatalog.class);
        EditLog editLog = Mockito.mock(EditLog.class);
        GlobalTransactionMgrIface globalTxnMgr = Mockito.mock(GlobalTransactionMgrIface.class);
        TxnStateCallbackFactory callbackFactory = Mockito.mock(TxnStateCallbackFactory.class);

        try (MockedStatic<Env> envStatic = Mockito.mockStatic(Env.class)) {
            envStatic.when(Env::getCurrentEnv).thenReturn(env);
            envStatic.when(Env::getCurrentInternalCatalog).thenReturn(catalog);
            envStatic.when(Env::getCurrentGlobalTransactionMgr).thenReturn(globalTxnMgr);
            Mockito.when(env.getInternalCatalog()).thenReturn(catalog);
            Mockito.when(env.getEditLog()).thenReturn(editLog);
            Mockito.when(globalTxnMgr.getCallbackFactory()).thenReturn(callbackFactory);
            // db has been deleted, update() will cancel the job with a DB_ERR reason
            Mockito.doReturn(null).when(catalog).getDbNullable(Mockito.anyLong());

            RoutineLoadJob routineLoadJob = new KafkaRoutineLoadJob();
            routineLoadJob.update();

            Assertions.assertEquals(RoutineLoadJob.JobState.CANCELLED, routineLoadJob.getState());

            ArgumentCaptor<RoutineLoadOperation> captor = ArgumentCaptor.forClass(RoutineLoadOperation.class);
            Mockito.verify(editLog).logOpRoutineLoadJob(captor.capture());
            RoutineLoadOperation operation = captor.getValue();
            Assertions.assertEquals(RoutineLoadJob.JobState.CANCELLED, operation.getJobState());
            Assertions.assertNotNull(operation.getErrorReason(),
                    "cancel reason must be carried in the edit log operation");
        }
    }

    // On deserialize failure in gsonPostProcess, an active job should be terminalized via executeCancel:
    // state becomes CANCELLED, endTimestamp gets set (not -1) and a cancel reason is recorded.
    @Test
    public void testGsonPostProcessCancelOnDeserializeFailure() throws Exception {
        Env env = Mockito.mock(Env.class);
        InternalCatalog catalog = Mockito.mock(InternalCatalog.class);

        try (MockedStatic<Env> envStatic = Mockito.mockStatic(Env.class)) {
            envStatic.when(Env::getCurrentEnv).thenReturn(env);
            Mockito.when(env.getInternalCatalog()).thenReturn(catalog);
            // return empty so the orElseThrow inside gsonPostProcess fires and drops into the catch block
            Mockito.doReturn(java.util.Optional.empty()).when(catalog).getDb(Mockito.anyLong());

            RoutineLoadJob routineLoadJob = new KafkaRoutineLoadJob();
            Deencapsulation.setField(routineLoadJob, "state", RoutineLoadJob.JobState.RUNNING);
            // a non-parsable origin statement guarantees the parsing fails and falls into the catch block,
            // and also keeps origStmt non-null so the catch block's logging does not NPE
            Deencapsulation.setField(routineLoadJob, "origStmt", new OriginStatement("invalid stmt", 0));
            routineLoadJob.gsonPostProcess();

            Assertions.assertEquals(RoutineLoadJob.JobState.CANCELLED, routineLoadJob.getState());
            Assertions.assertTrue(routineLoadJob.getEndTimestamp() != -1,
                    "endTimestamp must be set when terminalizing the job");
            Assertions.assertNotNull(Deencapsulation.getField(routineLoadJob, "cancelReason"));
        }
    }

    // A final job whose endTimestamp is not yet set (e.g. cleanup racing with an in-progress
    // cancel/stop) must not be expired this round, and must not throw and break cleanup.
    @Test
    public void testIsExpiredSkipsWhenEndTimestampMissing() {
        RoutineLoadJob missingEndTs = new KafkaRoutineLoadJob();
        Deencapsulation.setField(missingEndTs, "state", RoutineLoadJob.JobState.CANCELLED);
        // endTimestamp keeps its default value -1
        Assertions.assertFalse(missingEndTs.isExpired());

        // a non-final job is never expired
        RoutineLoadJob running = new KafkaRoutineLoadJob();
        Deencapsulation.setField(running, "state", RoutineLoadJob.JobState.RUNNING);
        Assertions.assertFalse(running.isExpired());

        // a final job that ended long ago (epoch) is expired via the normal path
        RoutineLoadJob oldJob = new KafkaRoutineLoadJob();
        Deencapsulation.setField(oldJob, "state", RoutineLoadJob.JobState.CANCELLED);
        Deencapsulation.setField(oldJob, "endTimestamp", 0L);
        Assertions.assertTrue(oldJob.isExpired());
    }

    @Test
    public void testErrorLogUrlsSnapshotIsLockedCopy() {
        RoutineLoadJob job = new KafkaRoutineLoadJob();
        job.getErrorLogUrls().add("http://127.0.0.1/error_log_1");
        job.getErrorLogUrls().add("http://127.0.0.1/error_log_2");
        job.getErrorLogUrls().add("http://127.0.0.1/error_log_3");

        List<String> snapshot = job.getErrorLogUrlsSnapshot();
        Assertions.assertEquals(Lists.newArrayList(
                "http://127.0.0.1/error_log_1",
                "http://127.0.0.1/error_log_2",
                "http://127.0.0.1/error_log_3"), snapshot);

        // A fourth append evicts the oldest entry from the live queue, but not from the snapshot.
        job.getErrorLogUrls().add("http://127.0.0.1/error_log_4");
        Assertions.assertEquals(3, snapshot.size());
        Assertions.assertEquals(Lists.newArrayList(
                "http://127.0.0.1/error_log_2",
                "http://127.0.0.1/error_log_3",
                "http://127.0.0.1/error_log_4"), job.getErrorLogUrlsSnapshot());
    }

}
