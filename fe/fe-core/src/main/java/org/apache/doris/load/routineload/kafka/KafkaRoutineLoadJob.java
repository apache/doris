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

package org.apache.doris.load.routineload.kafka;

import org.apache.doris.analysis.ExprToSqlVisitor;
import org.apache.doris.analysis.ImportColumnDesc;
import org.apache.doris.analysis.ToSqlParams;
import org.apache.doris.analysis.UserIdentity;
import org.apache.doris.catalog.Database;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.catalog.RandomDistributionInfo;
import org.apache.doris.cloud.proto.Cloud;
import org.apache.doris.cloud.rpc.MetaServiceProxy;
import org.apache.doris.common.AnalysisException;
import org.apache.doris.common.Config;
import org.apache.doris.common.DdlException;
import org.apache.doris.common.InternalErrorCode;
import org.apache.doris.common.LoadException;
import org.apache.doris.common.Pair;
import org.apache.doris.common.UserException;
import org.apache.doris.common.util.DebugPointUtil;
import org.apache.doris.common.util.DebugUtil;
import org.apache.doris.common.util.LogBuilder;
import org.apache.doris.common.util.LogKey;
import org.apache.doris.common.util.SmallFileMgr;
import org.apache.doris.common.util.SmallFileMgr.SmallFile;
import org.apache.doris.common.util.TimeUtils;
import org.apache.doris.datasource.kafka.KafkaUtil;
import org.apache.doris.load.routineload.ErrorReason;
import org.apache.doris.load.routineload.LoadDataSourceType;
import org.apache.doris.load.routineload.RLTaskTxnCommitAttachment;
import org.apache.doris.load.routineload.RoutineLoadJob;
import org.apache.doris.load.routineload.RoutineLoadTaskInfo;
import org.apache.doris.load.routineload.ScheduleRule;
import org.apache.doris.nereids.load.NereidsImportColumnDesc;
import org.apache.doris.nereids.load.NereidsLoadTaskInfo;
import org.apache.doris.nereids.load.NereidsLoadUtils;
import org.apache.doris.nereids.load.NereidsRoutineLoadTaskInfo;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.plans.commands.AlterRoutineLoadCommand;
import org.apache.doris.nereids.trees.plans.commands.info.CreateRoutineLoadInfo;
import org.apache.doris.persist.AlterRoutineLoadJobOperationLog;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.resource.computegroup.ComputeGroupBindingUtil;
import org.apache.doris.rpc.RpcException;
import org.apache.doris.service.FrontendOptions;
import org.apache.doris.thrift.TFileCompressType;
import org.apache.doris.thrift.TPartialUpdateNewRowPolicy;
import org.apache.doris.transaction.TransactionState;
import org.apache.doris.transaction.TransactionStatus;

import com.google.common.base.Joiner;
import com.google.common.base.Preconditions;
import com.google.common.base.Strings;
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.google.gson.Gson;
import com.google.gson.GsonBuilder;
import com.google.gson.annotations.SerializedName;
import org.apache.commons.collections4.CollectionUtils;
import org.apache.commons.collections4.MapUtils;
import org.apache.commons.lang3.BooleanUtils;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.TimeZone;
import java.util.UUID;


/**
 * KafkaRoutineLoadJob is a kind of RoutineLoadJob which fetch data from kafka.
 * The progress which is super class property is seems like "{"partition1": offset1, "partition2": offset2}"
 */
public class KafkaRoutineLoadJob extends RoutineLoadJob {
    private static final Logger LOG = LogManager.getLogger(KafkaRoutineLoadJob.class);

    public static final String KAFKA_FILE_CATALOG = "kafka";
    public static final String PROP_GROUP_ID = "group.id";
    private static final String KAFKA_ISOLATION_LEVEL = "isolation.level";
    private static final String KAFKA_READ_COMMITTED = "read_committed";
    private static final String HAS_POSITIVE_LAG_DEBUG_POINT = "KafkaRoutineLoadJob.hasPositiveLagForTask";
    private static final String READ_COMMITTED_ZERO_ROWS_WITH_LAG_MESSAGE = "Kafka routine load consumed 0 rows "
            + "while lag is still positive under isolation.level=read_committed. If the upstream producer uses "
            + "Kafka transactions, some records may be in uncommitted transactions and are not visible yet.";
    private static final String SENSITIVE_PROPERTY_MASK = "******";

    @SerializedName("bl")
    private String brokerList;
    @SerializedName("tp")
    private String topic;
    // optional, user want to load partitions.
    @SerializedName("cskp")
    private List<Integer> customKafkaPartitions = Lists.newArrayList();
    // current kafka partitions is the actual partition which will be fetched
    private List<Integer> currentKafkaPartitions = Lists.newArrayList();
    // optional, user want to set default offset when new partition add or offset not set.
    // kafkaDefaultOffSet has two formats, one is the time format, eg: "2021-10-10 11:00:00",
    // the other is string value, including OFFSET_END and OFFSET_BEGINNING.
    // We should check it by calling isOffsetForTimes() method before use it.
    private String kafkaDefaultOffSet = "";
    // kafka properties ，property prefix will be mapped to kafka custom parameters, which can be extended in the future
    @SerializedName("prop")
    private Map<String, String> customProperties = Maps.newHashMap();
    private Map<String, String> convertedCustomProperties = Maps.newHashMap();

    // The latest offset of each partition fetched from kafka server.
    // Will be updated periodically by calling hasMoreDataToConsume()
    private Map<Integer, Long> cachedPartitionWithLatestOffsets = Maps.newConcurrentMap();

    // The kafka partition fetch from kafka server.
    // Will be updated periodically by calling updateKafkaPartitions();
    private List<Integer> newCurrentKafkaPartition = Lists.newArrayList();

    // Same as KafkaShareConsumerPool::LOCK_KEEP_MS in BE.
    private static final long SHARE_RETRY_DELAY_MS = 30_000L;

    @SerializedName(value = "useShareConsumer")
    private boolean useShareConsumer;

    public boolean isUseShareConsumer() {
        return useShareConsumer;
    }

    private static void checkShareJob(CreateRoutineLoadInfo info) throws DdlException {
        if (Config.isCloudMode()) {
            throw new DdlException("Share consumption is experimental and does not support cloud mode");
        }
        // The default is 256 tasks, which only the partition count limits. Kafka admits 200 share readers.
        if (!info.getJobProperties().containsKey(CreateRoutineLoadInfo.DESIRED_CONCURRENT_NUMBER_PROPERTY)) {
            throw new DdlException(CreateRoutineLoadInfo.DESIRED_CONCURRENT_NUMBER_PROPERTY
                    + " is required with share consumption");
        }
    }

    @Override
    protected TransactionState.TxnStatusChangeReason parseAbortReason(String reason) {
        // The reason also quotes the last error, which may contain another keyword such as TIMEOUT.
        if (useShareConsumer && reason.contains("PAUSE:")) {
            return TransactionState.TxnStatusChangeReason.PAUSE;
        }
        return super.parseAbortReason(reason);
    }

    public KafkaRoutineLoadJob() {
        // for serialization, id is dummy
        super(-1, LoadDataSourceType.KAFKA);
    }

    public KafkaRoutineLoadJob(Long id, String name,
                               long dbId, long tableId, String brokerList, String topic,
                               UserIdentity userIdentity) {
        super(id, name, dbId, tableId, LoadDataSourceType.KAFKA, userIdentity);
        this.brokerList = brokerList;
        this.topic = topic;
        this.progress = new KafkaProgress();
    }

    public KafkaRoutineLoadJob(Long id, String name,
                               long dbId, String brokerList, String topic,
                               UserIdentity userIdentity, boolean isMultiTable) {
        super(id, name, dbId, LoadDataSourceType.KAFKA, userIdentity);
        this.brokerList = brokerList;
        this.topic = topic;
        this.progress = new KafkaProgress();
        setMultiTable(isMultiTable);
    }

    public String getTopic() {
        return topic;
    }

    public String getBrokerList() {
        return brokerList;
    }

    public Map<String, String> getConvertedCustomProperties() {
        return convertedCustomProperties;
    }

    private boolean isOffsetForTimes() {
        long offset = TimeUtils.timeStringToLong(this.kafkaDefaultOffSet);
        return offset != -1;
    }

    private long convertedDefaultOffsetToTimestamp() {
        TimeZone timeZone = TimeUtils.getOrSystemTimeZone(getTimezone());
        return TimeUtils.timeStringToLong(this.kafkaDefaultOffSet, timeZone);
    }

    private long convertedDefaultOffsetToLong() {
        if (this.kafkaDefaultOffSet.isEmpty()) {
            return KafkaProgress.OFFSET_END_VAL;
        } else {
            if (isOffsetForTimes()) {
                return convertedDefaultOffsetToTimestamp();
            } else if (this.kafkaDefaultOffSet.equalsIgnoreCase(KafkaProgress.OFFSET_BEGINNING)) {
                return KafkaProgress.OFFSET_BEGINNING_VAL;
            } else if (this.kafkaDefaultOffSet.equalsIgnoreCase(KafkaProgress.OFFSET_END)) {
                return KafkaProgress.OFFSET_END_VAL;
            } else {
                return KafkaProgress.OFFSET_END_VAL;
            }
        }
    }

    private static void checkPropertyBlacklist(Map<String, String> properties) throws AnalysisException {
        if (MapUtils.isEmpty(properties)) {
            return;
        }
        List<String> blockedProperties = Arrays.asList(Config.routine_load_kafka_property_blacklist);
        for (String key : properties.keySet()) {
            // librdkafka reads the property name as a NUL-terminated string.
            int nul = key.indexOf('\0');
            String effectiveKey = nul < 0 ? key : key.substring(0, nul);
            if (blockedProperties.contains(effectiveKey)) {
                throw new AnalysisException("Kafka property '" + effectiveKey + "' is not allowed in Routine Load");
            }
        }
    }

    @Override
    public void prepare() throws UserException {
        writeLock();
        try {
            // should reset converted properties each time the job being prepared.
            // because the file info can be changed anytime.
            convertCustomProperties(true);
        } finally {
            writeUnlock();
        }
    }

    private void convertCustomProperties(boolean rebuild) throws DdlException {
        if (customProperties.isEmpty()) {
            return;
        }

        if (!rebuild && !convertedCustomProperties.isEmpty()) {
            return;
        }

        if (rebuild) {
            convertedCustomProperties.clear();
        }

        SmallFileMgr smallFileMgr = Env.getCurrentEnv().getSmallFileMgr();
        for (Map.Entry<String, String> entry : customProperties.entrySet()) {
            if (entry.getValue().startsWith("FILE:")) {
                // convert FILE:file_name -> FILE:file_id:md5
                String file = entry.getValue().substring(entry.getValue().indexOf(":") + 1);
                SmallFile smallFile = smallFileMgr.getSmallFile(dbId, KAFKA_FILE_CATALOG, file, true);
                convertedCustomProperties.put(entry.getKey(), "FILE:" + smallFile.id + ":" + smallFile.md5);
            } else {
                convertedCustomProperties.put(entry.getKey(), entry.getValue());
            }
        }

        // This is mainly for compatibility. In the previous version, we directly obtained the value of the
        // KAFKA_DEFAULT_OFFSETS attribute. In the new version, we support date time as the value of
        // KAFKA_DEFAULT_OFFSETS, and this attribute will be converted into a timestamp during the analyzing phase,
        // thus losing some information. So we use KAFKA_ORIGIN_DEFAULT_OFFSETS to store the original datetime
        // formatted KAFKA_DEFAULT_OFFSETS value
        if (convertedCustomProperties.containsKey(KafkaConfiguration.KAFKA_ORIGIN_DEFAULT_OFFSETS.getName())) {
            kafkaDefaultOffSet = convertedCustomProperties
                    .remove(KafkaConfiguration.KAFKA_ORIGIN_DEFAULT_OFFSETS.getName());
            return;
        }
        if (convertedCustomProperties.containsKey(KafkaConfiguration.KAFKA_DEFAULT_OFFSETS.getName())) {
            kafkaDefaultOffSet = convertedCustomProperties.remove(KafkaConfiguration.KAFKA_DEFAULT_OFFSETS.getName());
        }
    }

    @Override
    public void divideRoutineLoadJob(int currentConcurrentTaskNum) throws UserException {
        List<RoutineLoadTaskInfo> result = new ArrayList<>();
        writeLock();
        try {
            if (state == JobState.NEED_SCHEDULE) {
                // divide kafkaPartitions into tasks
                for (int i = 0; i < currentConcurrentTaskNum; i++) {
                    Map<Integer, Long> taskKafkaProgress = Maps.newHashMap();
                    for (int j = i; j < currentKafkaPartitions.size(); j = j + currentConcurrentTaskNum) {
                        int kafkaPartition = currentKafkaPartitions.get(j);
                        taskKafkaProgress.put(kafkaPartition,
                                ((KafkaProgress) progress).getOffsetByPartition(kafkaPartition));
                    }
                    KafkaTaskInfo kafkaTaskInfo = new KafkaTaskInfo(UUID.randomUUID(), id,
                            getTimeout() * 1000, taskKafkaProgress, isMultiTable(), -1, false);
                    routineLoadTaskInfoList.add(kafkaTaskInfo);
                    result.add(kafkaTaskInfo);
                }
                // change job state to running
                if (result.size() != 0) {
                    unprotectUpdateState(JobState.RUNNING, null, false);
                }
            } else {
                if (LOG.isDebugEnabled()) {
                    LOG.debug("Ignore to divide routine load job while job state {}", state);
                }
            }
            // save task into queue of needScheduleTasks
            Env.getCurrentEnv().getRoutineLoadTaskScheduler().addTasksInQueue(result);
        } finally {
            writeUnlock();
        }
    }

    @Override
    public void updateCloudProgress() throws UserException {
        Cloud.GetRLTaskCommitAttachRequest.Builder builder =
                Cloud.GetRLTaskCommitAttachRequest.newBuilder()
                        .setRequestIp(FrontendOptions.getLocalHostAddressCached());
        builder.setCloudUniqueId(Config.cloud_unique_id);
        builder.setDbId(dbId);
        builder.setJobId(id);

        Cloud.GetRLTaskCommitAttachResponse response;
        try {
            response = MetaServiceProxy.getInstance().getRLTaskCommitAttach(builder.build());
            if (response.getStatus().getCode() != Cloud.MetaServiceCode.OK) {
                LOG.warn("failed to get routine load commit attach, response: {}", response);
                if (response.getStatus().getCode() == Cloud.MetaServiceCode.ROUTINE_LOAD_PROGRESS_NOT_FOUND) {
                    LOG.warn("not found routine load progress, response: {}", response);
                    return;
                } else {
                    throw new UserException(response.getStatus().getMsg());
                }
            }
        } catch (RpcException e) {
            LOG.info("failed to get routine load commit attach {}", e);
            throw new UserException(e.getMessage());
        }

        RLTaskTxnCommitAttachment commitAttach = new RLTaskTxnCommitAttachment(response.getCommitAttach());
        updateCloudProgress(commitAttach);
    }

    @Override
    public int calculateCurrentConcurrentTaskNum() {
        int partitionNum = useShareConsumer ? Integer.MAX_VALUE : currentKafkaPartitions.size();
        if (desireTaskConcurrentNum == 0) {
            desireTaskConcurrentNum = Config.max_routine_load_task_concurrent_num;
        }

        if (LOG.isDebugEnabled()) {
            LOG.debug("current concurrent task number is min"
                            + "(partition num: {}, desire task concurrent num: {} config: {})",
                    partitionNum, desireTaskConcurrentNum, Config.max_routine_load_task_concurrent_num);
        }
        currentTaskConcurrentNum = Math.min(partitionNum, Math.min(desireTaskConcurrentNum,
                Config.max_routine_load_task_concurrent_num));
        return currentTaskConcurrentNum;
    }

    // Through the transaction status and attachment information, to determine whether the progress needs to be updated.
    @Override
    protected boolean checkCommitInfo(RLTaskTxnCommitAttachment rlTaskTxnCommitAttachment,
                                      TransactionState txnState,
                                      TransactionState.TxnStatusChangeReason txnStatusChangeReason) {
        if (txnState.getTransactionStatus() == TransactionStatus.COMMITTED
                    || txnState.getTransactionStatus() == TransactionStatus.VISIBLE) {
            // For committed txn, update the progress.
            return true;
        }

        // Running here, the status of the transaction should be ABORTED,
        // and it is caused by other errors. In this case, we should not update the offset.
        if (LOG.isDebugEnabled()) {
            LOG.debug("no need to update the progress of kafka routine load. txn status: {}, "
                            + "txnStatusChangeReason: {}, task: {}, job: {}",
                    txnState.getTransactionStatus(), txnStatusChangeReason,
                    DebugUtil.printId(rlTaskTxnCommitAttachment.getTaskId()), id);
        }
        return false;
    }

    private void updateProgressAndOffsetsCache(RLTaskTxnCommitAttachment attachment) {
        ((KafkaProgress) attachment.getProgress()).getOffsetByPartition().entrySet().stream()
                .forEach(entity -> cachedPartitionWithLatestOffsets.computeIfPresent(entity.getKey(),
                        (partitionId, cachedOffset) -> Math.max(cachedOffset, entity.getValue() + 1)));
        this.progress.update(attachment);
    }

    private void updateLatestOffsetsCache(List<Pair<Integer, Long>> latestOffsets, UUID taskId) {
        for (Pair<Integer, Long> pair : latestOffsets) {
            Long updatedOffset = cachedPartitionWithLatestOffsets.merge(pair.first, pair.second, Math::max);
            if (updatedOffset > pair.second) {
                LOG.warn("Kafka offset fallback. partition: {}, cache offset: {}"
                            + " get latest offset: {}, task {}, job {}",
                            pair.first, updatedOffset, pair.second, taskId, id);
            }
        }
    }

    @Override
    protected void updateProgress(RLTaskTxnCommitAttachment attachment) throws UserException {
        if (!useShareConsumer) {
            updateProgressAndOffsetsCache(attachment);
        }
        super.updateProgress(attachment);
        updateReadCommittedLagHint(attachment);
    }

    private void updateReadCommittedLagHint(RLTaskTxnCommitAttachment attachment) {
        if (shouldDelayScheduleForReadCommittedZeroRowsWithLag(attachment)) {
            setOtherMsg(READ_COMMITTED_ZERO_ROWS_WITH_LAG_MESSAGE);
        }
    }

    boolean shouldDelayScheduleForReadCommittedZeroRowsWithLag(RLTaskTxnCommitAttachment attachment) {
        return DebugPointUtil.isEnable(HAS_POSITIVE_LAG_DEBUG_POINT)
                || (attachment.getTotalRows() == 0 && isReadCommitted() && hasPositiveLagForTask(attachment));
    }

    private boolean isReadCommitted() {
        return KAFKA_READ_COMMITTED.equalsIgnoreCase(customProperties.get(KAFKA_ISOLATION_LEVEL));
    }

    private boolean hasPositiveLagForTask(RLTaskTxnCommitAttachment attachment) {
        Map<Integer, Long> partitionIdToOffset = ((KafkaProgress) attachment.getProgress()).getOffsetByPartition();
        for (Map.Entry<Integer, Long> entry : partitionIdToOffset.entrySet()) {
            Long latestOffset = cachedPartitionWithLatestOffsets.get(entry.getKey());
            if (latestOffset != null && latestOffset > entry.getValue() + 1) {
                return true;
            }
        }
        return false;
    }

    @Override
    protected void replayUpdateProgress(RLTaskTxnCommitAttachment attachment) {
        super.replayUpdateProgress(attachment);
        updateProgressAndOffsetsCache(attachment);
    }

    @Override
    protected void updateCloudProgress(RLTaskTxnCommitAttachment attachment) {
        super.updateCloudProgress(attachment);
        updateProgressAndOffsetsCache(attachment);
    }

    @Override
    protected RoutineLoadTaskInfo unprotectRenewTask(RoutineLoadTaskInfo routineLoadTaskInfo, boolean delaySchedule) {
        KafkaTaskInfo oldKafkaTaskInfo = (KafkaTaskInfo) routineLoadTaskInfo;
        // add new task
        KafkaTaskInfo kafkaTaskInfo = new KafkaTaskInfo(oldKafkaTaskInfo,
                ((KafkaProgress) progress).getPartitionIdToOffset(oldKafkaTaskInfo.getPartitions()), isMultiTable());
        kafkaTaskInfo.setDelaySchedule(delaySchedule || oldKafkaTaskInfo.isDelaySchedule());
        if (useShareConsumer && delaySchedule) {
            // The failed reader still holds its record locks, so an earlier retry only adds group members.
            kafkaTaskInfo.setLastScheduledTime(Math.max(kafkaTaskInfo.getLastScheduledTime(),
                    System.currentTimeMillis() + SHARE_RETRY_DELAY_MS - maxBatchIntervalS * 1000));
        }
        // remove old task
        routineLoadTaskInfoList.remove(routineLoadTaskInfo);
        // add new task
        routineLoadTaskInfoList.add(kafkaTaskInfo);
        return kafkaTaskInfo;
    }

    @Override
    protected void unprotectUpdateProgress() throws UserException {
        if (useShareConsumer) {
            return;
        }
        // For cloud mode, should update cloud progress from meta service,
        // then update progress with default offset from Kafka if necessary.
        if (Config.isCloudMode()) {
            updateCloudProgress();
        }
        updateNewPartitionProgress();
    }

    @Override
    protected boolean refreshKafkaPartitions(boolean needAutoResume) throws UserException {
        if (useShareConsumer) {
            return true;
        }
        // If user does not specify kafka partition,
        // We will fetch partition from kafka server periodically
        if (this.state == JobState.RUNNING || this.state == JobState.NEED_SCHEDULE || needAutoResume) {
            if (customKafkaPartitions != null && !customKafkaPartitions.isEmpty()) {
                return true;
            }
            return updateKafkaPartitions(needAutoResume);
        }
        return true;
    }

    private boolean updateKafkaPartitions(boolean needAutoResume) throws UserException {
        // The metadata request goes to the backends of the declared compute group, and after RESUME it runs
        // before any task, so check the group here as RoutineLoadTaskScheduler does before each task. A
        // dropped group would otherwise pause the job with "no alive backends" and the Kafka advice below.
        //
        // Not for an auto resume attempt, which is left to that check before the first task. The job is still
        // PAUSED during the attempt and can not be paused again with another reason, so a failure here would
        // keep its old, retryable one: a revoked USAGE would never become CANNOT_RESUME_ERR, and auto resume
        // would retry for good. Once the metadata request below succeeds, the attempt moves the job to
        // NEED_SCHEDULE, and the check before its first task records the failure.
        if (!needAutoResume) {
            try {
                ComputeGroupBindingUtil.checkComputeGroupBeforeTask(getUserIdentity(), getDeclaredComputeGroup());
            } catch (UserException e) {
                LOG.warn(new LogBuilder(LogKey.ROUTINE_LOAD_JOB, id)
                        .add("error_msg", e.getMessage())
                        .build());
                pauseIfNeedSchedule(new ErrorReason(e.getErrorCode(), e.getMessage()));
                return false;
            }
        }
        try {
            this.newCurrentKafkaPartition = getAllKafkaPartitions();
        } catch (Exception e) {
            String msg = e.getMessage()
                        + " may be Kafka properties set in job is error"
                        + " or no partition in this topic that should check Kafka";
            LOG.warn(new LogBuilder(LogKey.ROUTINE_LOAD_JOB, id)
                    .add("error_msg", msg)
                    .build(), e);
            pauseIfNeedSchedule(new ErrorReason(InternalErrorCode.PARTITIONS_ERR, msg));
            return false;
        }
        return true;
    }

    // if customKafkaPartition is not null, then return false immediately
    // else if kafka partitions of topic has been changed, return true.
    // else return false
    // update current kafka partition at the same time
    // current kafka partitions = customKafkaPartitions == 0 ? all partition of kafka topic : customKafkaPartitions
    @Override
    protected boolean unprotectNeedReschedule() throws UserException {
        if (useShareConsumer) {
            return false;
        }
        // only running and need_schedule job need to be changed current kafka partitions
        if (this.state == JobState.RUNNING || this.state == JobState.NEED_SCHEDULE) {
            return isKafkaPartitionsChanged();
        }
        return false;
    }

    private boolean isKafkaPartitionsChanged() throws UserException {
        if (CollectionUtils.isNotEmpty(customKafkaPartitions)) {
            // for the case where the currentKafkaPartitions has not been assigned,
            // we assume that the fe master has restarted or the job has been newly created,
            // in this case, we need to pull the saved progress from meta service once
            if (Config.isCloudMode() && (currentKafkaPartitions == null || currentKafkaPartitions.isEmpty())) {
                updateCloudProgress();
            }
            currentKafkaPartitions = customKafkaPartitions;
            return false;
        }
        // the newCurrentKafkaPartition should be already updated in preCheckNeedScheduler()
        Preconditions.checkNotNull(this.newCurrentKafkaPartition);
        if (new HashSet<>(currentKafkaPartitions).containsAll(this.newCurrentKafkaPartition)) {
            if (currentKafkaPartitions.size() > this.newCurrentKafkaPartition.size()) {
                currentKafkaPartitions = this.newCurrentKafkaPartition;
                if (LOG.isDebugEnabled()) {
                    LOG.debug(new LogBuilder(LogKey.ROUTINE_LOAD_JOB, id)
                            .add("current_kafka_partitions", Joiner.on(",").join(currentKafkaPartitions))
                            .add("msg", "current kafka partitions has been change")
                            .build());
                }
                return true;
            } else {
                // if the partitions of currentKafkaPartitions and progress are inconsistent,
                // We should also update the progress
                for (Integer kafkaPartition : currentKafkaPartitions) {
                    if (!((KafkaProgress) progress).containsPartition(kafkaPartition)) {
                        return true;
                    }
                }
                return false;
            }
        } else {
            currentKafkaPartitions = this.newCurrentKafkaPartition;
            if (LOG.isDebugEnabled()) {
                LOG.debug(new LogBuilder(LogKey.ROUTINE_LOAD_JOB, id)
                        .add("current_kafka_partitions", Joiner.on(",").join(currentKafkaPartitions))
                        .add("msg", "current kafka partitions has been change")
                        .build());
            }
            return true;
        }
    }

    @Override
    protected boolean needAutoResume() {
        writeLock();
        try {
            if (this.state == JobState.PAUSED) {
                return ScheduleRule.isNeedAutoSchedule(this);
            }
            return false;
        } finally {
            writeUnlock();
        }
    }

    @Override
    public String getStatistic() {
        Map<String, Object> summary = this.jobStatistic.summary();
        Gson gson = new GsonBuilder().disableHtmlEscaping().create();
        return gson.toJson(summary);
    }

    private List<Integer> getAllKafkaPartitions() throws UserException {
        convertCustomProperties(false);
        String computeGroupName = getComputeGroupName();
        return KafkaUtil.getAllKafkaPartitions(brokerList, topic, convertedCustomProperties, computeGroupName);
    }

    private String getComputeGroupName() {
        return Config.isCloudMode() ? getCloudCluster() : null;
    }

    public static KafkaRoutineLoadJob fromCreateInfo(CreateRoutineLoadInfo info, ConnectContext ctx)
            throws UserException {
        // check db and table
        Database db = Env.getCurrentInternalCatalog().getDbOrDdlException(info.getDBName());

        long id = Env.getCurrentEnv().getNextId();
        KafkaDataSourceProperties kafkaProperties = (KafkaDataSourceProperties) info.getDataSourceProperties();
        KafkaRoutineLoadJob kafkaRoutineLoadJob;
        if (kafkaProperties.isMultiTable()) {
            kafkaRoutineLoadJob = new KafkaRoutineLoadJob(id, info.getName(),
                db.getId(),
                kafkaProperties.getBrokerList(), kafkaProperties.getTopic(), ctx.getCurrentUserIdentity(), true);
        } else {
            OlapTable olapTable = db.getOlapTableOrDdlException(info.getTableName());
            checkMeta(olapTable, info.getRoutineLoadDesc());
            // check load_to_single_tablet compatibility with distribution type
            if (info.isLoadToSingleTablet()
                    && !(olapTable.getDefaultDistributionInfo() instanceof RandomDistributionInfo)) {
                throw new DdlException(
                        "if load_to_single_tablet set to true, the olap table must be with random distribution");
            }
            long tableId = olapTable.getId();
            // init kafka routine load job
            kafkaRoutineLoadJob = new KafkaRoutineLoadJob(id, info.getName(),
                db.getId(), tableId,
                kafkaProperties.getBrokerList(), kafkaProperties.getTopic(), ctx.getCurrentUserIdentity());
        }
        kafkaRoutineLoadJob.setOptional(info);
        kafkaRoutineLoadJob.checkCustomProperties();
        kafkaRoutineLoadJob.checkCustomPartition();

        return kafkaRoutineLoadJob;
    }

    private void checkCustomPartition() throws UserException {
        if (customKafkaPartitions.isEmpty()) {
            return;
        }
        List<Integer> allKafkaPartitions = getAllKafkaPartitions();
        for (Integer customPartition : customKafkaPartitions) {
            if (!allKafkaPartitions.contains(customPartition)) {
                throw new LoadException("there is a custom kafka partition " + customPartition
                        + " which is invalid for topic " + topic);
            }
        }
    }

    private void checkCustomProperties() throws DdlException {
        SmallFileMgr smallFileMgr = Env.getCurrentEnv().getSmallFileMgr();
        for (Map.Entry<String, String> entry : customProperties.entrySet()) {
            if (entry.getValue().startsWith("FILE:")) {
                String file = entry.getValue().substring(entry.getValue().indexOf(":") + 1);
                // check file
                if (!smallFileMgr.containsFile(dbId, KAFKA_FILE_CATALOG, file)) {
                    throw new DdlException("File " + file + " does not exist in db "
                            + dbId + " with catalog: " + KAFKA_FILE_CATALOG);
                }
            }
        }
    }

    private void updateNewPartitionProgress() throws UserException {
        // update the progress of new partitions
        try {
            for (Integer kafkaPartition : currentKafkaPartitions) {
                if (!((KafkaProgress) progress).containsPartition(kafkaPartition)) {
                    List<Integer> newPartitions = Lists.newArrayList();
                    newPartitions.add(kafkaPartition);
                    List<Pair<Integer, Long>> newPartitionsOffsets
                            = getNewPartitionOffsetsFromDefaultOffset(newPartitions);
                    Preconditions.checkState(newPartitionsOffsets.size() == 1);
                    for (Pair<Integer, Long> partitionOffset : newPartitionsOffsets) {
                        ((KafkaProgress) progress).addPartitionOffset(partitionOffset);
                        if (LOG.isDebugEnabled()) {
                            LOG.debug(new LogBuilder(LogKey.ROUTINE_LOAD_JOB, id)
                                    .add("kafka_partition_id", partitionOffset.first)
                                    .add("begin_offset", partitionOffset.second)
                                    .add("msg", "The new partition has been added in job"));
                        }
                    }
                }
            }
        } catch (UserException e) {
            unprotectUpdateState(JobState.PAUSED,
                    new ErrorReason(InternalErrorCode.PARTITIONS_ERR, e.getMessage()), false /* not replay */);
            throw e;
        }
    }

    private List<Pair<Integer, Long>> getNewPartitionOffsetsFromDefaultOffset(List<Integer> newPartitions)
            throws UserException {
        List<Pair<Integer, Long>> partitionOffsets = Lists.newArrayList();
        // get default offset
        long beginOffset = convertedDefaultOffsetToLong();
        for (Integer kafkaPartition : newPartitions) {
            partitionOffsets.add(Pair.of(kafkaPartition, beginOffset));
        }
        String computeGroupName = getComputeGroupName();
        try {
            if (isOffsetForTimes()) {
                partitionOffsets = KafkaUtil.getOffsetsForTimes(this.brokerList,
                        this.topic, convertedCustomProperties, partitionOffsets, computeGroupName);
            } else {
                partitionOffsets = KafkaUtil.getRealOffsets(this.brokerList,
                        this.topic, convertedCustomProperties, partitionOffsets, computeGroupName);
            }
        } catch (LoadException e) {
            LOG.warn(new LogBuilder(LogKey.ROUTINE_LOAD_JOB, id)
                    .add("partition:", Joiner.on(",").join(partitionOffsets))
                    .add("error_msg", "Job failed to fetch current offsets with error " + e.getMessage())
                    .build(), e);
            throw new UserException(e);
        }
        return partitionOffsets;
    }

    protected void setOptional(CreateRoutineLoadInfo info) throws UserException {
        super.setOptional(info);
        KafkaDataSourceProperties kafkaDataSourceProperties
                = (KafkaDataSourceProperties) info.getDataSourceProperties();
        useShareConsumer = kafkaDataSourceProperties.isUseShareConsumer();
        if (useShareConsumer) {
            checkShareJob(info);
        }
        if (MapUtils.isNotEmpty(kafkaDataSourceProperties.getCustomKafkaProperties())) {
            setCustomKafkaProperties(kafkaDataSourceProperties.getCustomKafkaProperties());
        }
        // set group id if not specified
        this.customProperties.putIfAbsent(PROP_GROUP_ID, name + "_" + UUID.randomUUID());
        checkPropertyBlacklist(customProperties);
        convertCustomProperties(true);
        if (CollectionUtils.isNotEmpty(kafkaDataSourceProperties.getKafkaPartitionOffsets())) {
            setCustomKafkaPartitions(kafkaDataSourceProperties);
        }
    }

    // this is an unprotected method which is called in the initialization function
    private void setCustomKafkaPartitions(KafkaDataSourceProperties kafkaDataSourceProperties) throws LoadException {

        List<Pair<Integer, Long>> kafkaPartitionOffsets = kafkaDataSourceProperties.getKafkaPartitionOffsets();
        boolean isForTimes = kafkaDataSourceProperties.isOffsetsForTimes();
        String computeGroupName = getComputeGroupName();
        if (isForTimes) {
            // the offset is set by date time, we need to get the real offset by time
            kafkaPartitionOffsets = KafkaUtil.getOffsetsForTimes(kafkaDataSourceProperties.getBrokerList(),
                    kafkaDataSourceProperties.getTopic(),
                    convertedCustomProperties, kafkaDataSourceProperties.getKafkaPartitionOffsets(),
                    computeGroupName);
        } else {
            kafkaPartitionOffsets = KafkaUtil.getRealOffsets(kafkaDataSourceProperties.getBrokerList(),
                    kafkaDataSourceProperties.getTopic(),
                    convertedCustomProperties, kafkaDataSourceProperties.getKafkaPartitionOffsets(),
                    computeGroupName);
        }

        for (Pair<Integer, Long> partitionOffset : kafkaPartitionOffsets) {
            this.customKafkaPartitions.add(partitionOffset.first);
            ((KafkaProgress) progress).addPartitionOffset(partitionOffset);
        }
    }

    private void setCustomKafkaProperties(Map<String, String> kafkaProperties) {
        this.customProperties = kafkaProperties;
    }

    @Override
    public String dataSourcePropertiesJsonToString() {
        Map<String, String> dataSourceProperties = Maps.newHashMap();
        dataSourceProperties.put("brokerList", brokerList);
        dataSourceProperties.put("topic", topic);
        if (useShareConsumer) {
            dataSourceProperties.put("consumerType", "share");
        }
        List<Integer> sortedPartitions = Lists.newArrayList(currentKafkaPartitions);
        Collections.sort(sortedPartitions);
        dataSourceProperties.put("currentKafkaPartitions", Joiner.on(",").join(sortedPartitions));
        Gson gson = new GsonBuilder().disableHtmlEscaping().create();
        return gson.toJson(dataSourceProperties);
    }

    @Override
    public String customPropertiesJsonToString() {
        Gson gson = new GsonBuilder().disableHtmlEscaping().create();
        return gson.toJson(getMaskedCustomProperties(""));
    }

    private Map<String, String> getMaskedCustomProperties(String keyPrefix) {
        Map<String, String> maskedProperties = new HashMap<>();
        customProperties.forEach((key, value) -> maskedProperties.put(
                keyPrefix + key, KafkaConfiguration.isSensitiveProperty(key) ? SENSITIVE_PROPERTY_MASK : value));
        return maskedProperties;
    }

    @Override
    public Map<String, String> getDataSourceProperties() {
        Map<String, String> dataSourceProperties = Maps.newHashMap();
        dataSourceProperties.put("kafka_broker_list", brokerList);
        dataSourceProperties.put("kafka_topic", topic);
        if (useShareConsumer) {
            dataSourceProperties.put(KafkaDataSourceProperties.KAFKA_CONSUMER_TYPE, "share");
        }
        return dataSourceProperties;
    }

    @Override
    public Map<String, String> getCustomProperties() {
        return getMaskedCustomProperties("property.");
    }

    @Override
    public void modifyProperties(AlterRoutineLoadCommand command) throws UserException {
        Map<String, String> jobProperties = command.getAnalyzedJobProperties();
        KafkaDataSourceProperties dataSourceProperties = (KafkaDataSourceProperties) command.getDataSourceProperties();
        if (useShareConsumer && dataSourceProperties != null
                && MapUtils.isNotEmpty(dataSourceProperties.getOriginalDataSourceProperties())) {
            throw new DdlException("Share consumer source properties cannot be altered; create a new job");
        }
        String declaredComputeGroup = jobProperties.get(CreateRoutineLoadInfo.COMPUTE_GROUP);
        if (null != dataSourceProperties) {
            checkPropertyBlacklist(dataSourceProperties.getCustomKafkaProperties());
            // The offsets are converted before modifyPropertiesInternal installs the new properties,
            // so a compute group this ALTER declares has to be used already: for
            // ALTER ... PROPERTIES("compute_group" = "cg_b") FROM KAFKA("kafka_offsets" = "OFFSET_END")
            // the job's current group may be gone, which is why it is being moved to cg_b.
            // if the partition offset is set by timestamp, convert it to real offset
            convertOffset(dataSourceProperties, Strings.isNullOrEmpty(declaredComputeGroup)
                    ? getComputeGroupName() : declaredComputeGroup);
        }

        writeLock();
        try {
            checkAlteredWorkloadGroup(jobProperties);
            if (getState() != JobState.PAUSED) {
                throw new DdlException("Only supports modification of PAUSED jobs");
            }

            modifyPropertiesInternal(jobProperties, dataSourceProperties);

            AlterRoutineLoadJobOperationLog log = new AlterRoutineLoadJobOperationLog(this.id,
                    jobProperties, dataSourceProperties);
            Env.getCurrentEnv().getEditLog().logAlterRoutineLoadJob(log);
        } finally {
            writeUnlock();
        }
    }

    private void convertOffset(KafkaDataSourceProperties dataSourceProperties, String computeGroupName)
            throws UserException {
        List<Pair<Integer, Long>> partitionOffsets = dataSourceProperties.getKafkaPartitionOffsets();
        if (partitionOffsets.isEmpty()) {
            return;
        }
        List<Pair<Integer, Long>> newOffsets;
        if (dataSourceProperties.isOffsetsForTimes()) {
            newOffsets = KafkaUtil.getOffsetsForTimes(
                    brokerList, topic, convertedCustomProperties, partitionOffsets, computeGroupName);
        } else {
            newOffsets = KafkaUtil.getRealOffsets(
                    brokerList, topic, convertedCustomProperties, partitionOffsets, computeGroupName);
        }
        dataSourceProperties.setKafkaPartitionOffsets(newOffsets);
    }

    private void modifyPropertiesInternal(Map<String, String> jobProperties,
                                          KafkaDataSourceProperties dataSourceProperties)
            throws UserException {
        if (null != dataSourceProperties) {
            List<Pair<Integer, Long>> kafkaPartitionOffsets = Lists.newArrayList();
            Map<String, String> customKafkaProperties = Maps.newHashMap();

            if (MapUtils.isNotEmpty(dataSourceProperties.getOriginalDataSourceProperties())) {
                kafkaPartitionOffsets = dataSourceProperties.getKafkaPartitionOffsets();
                customKafkaProperties = dataSourceProperties.getCustomKafkaProperties();
            }

            // convertCustomProperties and check partitions before reset progress to make modify operation atomic
            if (!customKafkaProperties.isEmpty()) {
                this.customProperties.putAll(customKafkaProperties);
                convertCustomProperties(true);
            }

            if (!kafkaPartitionOffsets.isEmpty()) {
                ((KafkaProgress) progress).checkPartitions(kafkaPartitionOffsets);
            }

            if (Config.isCloudMode()) {
                Cloud.ResetRLProgressRequest.Builder builder = Cloud.ResetRLProgressRequest.newBuilder()
                        .setRequestIp(FrontendOptions.getLocalHostAddressCached());
                builder.setCloudUniqueId(Config.cloud_unique_id);
                builder.setDbId(dbId);
                builder.setJobId(id);
                if (!kafkaPartitionOffsets.isEmpty()) {
                    Map<Integer, Long> partitionOffsetMap = new HashMap<>();
                    for (Pair<Integer, Long> pair : kafkaPartitionOffsets) {
                        // The reason why the value recorded in MS in cloud mode needs to be subtracted by one is
                        // this value will be incremented
                        // when pulling MS persistent progress data and updating memory
                        // in routineLoadJob.updateCloudProgress().
                        partitionOffsetMap.put(pair.first, pair.second - 1);
                    }
                    builder.putAllPartitionToOffset(partitionOffsetMap);
                }
                resetCloudProgress(builder);
            }

            // It is necessary to reset the Kafka progress cache if topic change,
            // and should reset cache before modifying partition offset.
            if (!Strings.isNullOrEmpty(dataSourceProperties.getTopic())) {
                this.topic = dataSourceProperties.getTopic();
                this.progress = new KafkaProgress();
            }

            // modify partition offset
            if (!kafkaPartitionOffsets.isEmpty()) {
                // we can only modify the partition that is being consumed
                ((KafkaProgress) progress).modifyOffset(kafkaPartitionOffsets);
            }

            // modify broker list
            if (!Strings.isNullOrEmpty(dataSourceProperties.getBrokerList())) {
                this.brokerList = dataSourceProperties.getBrokerList();
            }
        }
        if (!jobProperties.isEmpty()) {
            Map<String, String> copiedJobProperties = Maps.newHashMap(jobProperties);
            modifyCommonJobProperties(copiedJobProperties);
            this.jobProperties.putAll(copiedJobProperties);
            if (jobProperties.containsKey(CreateRoutineLoadInfo.PARTIAL_COLUMNS)) {
                this.isPartialUpdate = BooleanUtils.toBoolean(jobProperties.get(CreateRoutineLoadInfo.PARTIAL_COLUMNS));
            }
            if (jobProperties.containsKey(CreateRoutineLoadInfo.PARTIAL_UPDATE_NEW_KEY_POLICY)) {
                String policy = jobProperties.get(CreateRoutineLoadInfo.PARTIAL_UPDATE_NEW_KEY_POLICY);
                if ("ERROR".equalsIgnoreCase(policy)) {
                    this.partialUpdateNewKeyPolicy = TPartialUpdateNewRowPolicy.ERROR;
                } else {
                    this.partialUpdateNewKeyPolicy = TPartialUpdateNewRowPolicy.APPEND;
                }
            }
        }
        LOG.info("modify the properties of kafka routine load job: {}, jobProperties: {}, datasource properties: {}",
                this.id, jobProperties, dataSourceProperties);
    }

    private void resetCloudProgress(Cloud.ResetRLProgressRequest.Builder builder) throws DdlException {
        Cloud.ResetRLProgressResponse response;
        try {
            response = MetaServiceProxy.getInstance().resetRLProgress(builder.build());
            if (response.getStatus().getCode() != Cloud.MetaServiceCode.OK) {
                LOG.warn("failed to reset cloud progress, response: {}", response);
                if (response.getStatus().getCode() == Cloud.MetaServiceCode.ROUTINE_LOAD_PROGRESS_NOT_FOUND) {
                    LOG.warn("not found routine load progress, response: {}", response);
                    return;
                } else {
                    throw new DdlException(response.getStatus().getMsg());
                }
            }
        } catch (RpcException e) {
            LOG.info("failed to reset cloud progress {}", e);
            throw new DdlException(e.getMessage());
        }
    }

    @Override
    public void replayModifyProperties(AlterRoutineLoadJobOperationLog log) {
        try {
            modifyPropertiesInternal(log.getJobProperties(), (KafkaDataSourceProperties) log.getDataSourceProperties());
        } catch (UserException e) {
            // should not happen
            LOG.error("failed to replay modify kafka routine load job: {}", id, e);
        }
    }

    boolean isTaskLagGreaterThanMaxBatchRows(Map<Integer, Long> partitionIdToOffset) {
        long remainingRows = Math.max(maxBatchRows, RoutineLoadJob.DEFAULT_MAX_BATCH_ROWS);
        for (Map.Entry<Integer, Long> entry : partitionIdToOffset.entrySet()) {
            Long latestOffset = cachedPartitionWithLatestOffsets.get(entry.getKey());
            if (latestOffset == null) {
                continue;
            }
            long partitionLag = latestOffset - entry.getValue();
            if (partitionLag <= 0) {
                continue;
            }
            if (partitionLag > remainingRows) {
                return true;
            }
            remainingRows -= partitionLag;
        }
        return false;
    }

    // check if given partitions has more data to consume.
    // 'partitionIdToOffset' to the offset to be consumed.
    public boolean hasMoreDataToConsume(UUID taskId, Map<Integer, Long> partitionIdToOffset) throws UserException {
        if (useShareConsumer) {
            return true;
        }
        boolean needUpdateCache = false;
        // it is need check all partitions, for some partitions offset may be out of time
        for (Map.Entry<Integer, Long> entry : partitionIdToOffset.entrySet()) {
            if (cachedPartitionWithLatestOffsets.containsKey(entry.getKey())
                    && entry.getValue() < cachedPartitionWithLatestOffsets.get(entry.getKey())) {
                // "entry.getValue()" is the offset to be consumed.
                // "cachedPartitionWithLatestOffsets.get(entry.getKey())" is the "next" offset of this partition.
                // (because librdkafa's query_watermark_offsets() will return the next offset.
                //  For example, there 4 msg in partition with offset 0,1,2,3,
                //  query_watermark_offsets() will return 4.)
                if (LOG.isDebugEnabled()) {
                    LOG.debug("has more data to consume. offsets to be consumed: {}, "
                                    + "latest offsets: {}, task {}, job {}",
                            partitionIdToOffset, cachedPartitionWithLatestOffsets, taskId, id);
                }
            } else {
                needUpdateCache = true;
                break;
            }
        }
        if (needUpdateCache == false) {
            return true;
        }

        try {
            // all offsets to be consumed are newer than offsets in cachedPartitionWithLatestOffsets,
            // maybe the cached offset is out-of-date, fetch from kafka server again
            String brokerListSnapshot;
            String topicSnapshot;
            Map<String, String> customPropertiesSnapshot;
            writeLock();
            try {
                convertCustomProperties(false);
                brokerListSnapshot = brokerList;
                topicSnapshot = topic;
                customPropertiesSnapshot = Maps.newHashMap(convertedCustomProperties);
            } finally {
                writeUnlock();
            }
            String computeGroupName = getComputeGroupName();
            List<Pair<Integer, Long>> tmp = KafkaUtil.getLatestOffsets(id, taskId, brokerListSnapshot,
                    topicSnapshot, customPropertiesSnapshot, Lists.newArrayList(partitionIdToOffset.keySet()),
                    computeGroupName);
            updateLatestOffsetsCache(tmp, taskId);
        } catch (Exception e) {
            // It needs to pause job when can not get partition meta.
            // To ensure the stability of the routine load,
            // the scheduler will automatically pull up routine load job in this scenario,
            // to avoid some network and Kafka exceptions causing the routine load job to stop
            updateState(JobState.PAUSED, new ErrorReason(InternalErrorCode.PARTITIONS_ERR,
                        "failed to get latest partition offset. {}" + e.getMessage()),
                        false /* not replay */);
            return false;
        }

        // check again
        for (Map.Entry<Integer, Long> entry : partitionIdToOffset.entrySet()) {
            Integer partitionId = entry.getKey();
            if (cachedPartitionWithLatestOffsets.containsKey(partitionId)) {
                long partitionLatestOffset = cachedPartitionWithLatestOffsets.get(partitionId);
                long recordPartitionOffset = entry.getValue();
                if (recordPartitionOffset < partitionLatestOffset) {
                    if (LOG.isDebugEnabled()) {
                        LOG.debug("has more data to consume. offsets to be consumed: {},"
                                + " latest offsets: {}, task {}, job {}",
                                partitionIdToOffset, cachedPartitionWithLatestOffsets, taskId, id);
                    }
                    return true;
                } else if (recordPartitionOffset > partitionLatestOffset) {
                    String msg = "offset set in job: " + recordPartitionOffset
                                + " is greater than kafka latest offset: "
                                + partitionLatestOffset + " partition id: "
                                + partitionId;
                    throw new UserException(msg);
                }
            }
        }

        if (LOG.isDebugEnabled()) {
            LOG.debug("no more data to consume. offsets to be consumed: {}, latest offsets: {}, task {}, job {}",
                    partitionIdToOffset, cachedPartitionWithLatestOffsets, taskId, id);
        }
        return false;
    }

    @Override
    public void updateLag() throws UserException {
        List<Integer> partitionIds;
        String brokerListSnapshot;
        String topicSnapshot;
        Map<String, String> customPropertiesSnapshot;
        writeLock();
        try {
            convertCustomProperties(false);
            partitionIds = Lists.newArrayList(((KafkaProgress) progress).getOffsetByPartition().keySet());
            if (partitionIds.isEmpty()) {
                return;
            }
            brokerListSnapshot = brokerList;
            topicSnapshot = topic;
            customPropertiesSnapshot = Maps.newHashMap(convertedCustomProperties);
        } finally {
            writeUnlock();
        }
        UUID taskId = UUID.randomUUID();
        String computeGroupName = getComputeGroupName();
        List<Pair<Integer, Long>> latestOffsets = KafkaUtil.getLatestOffsets(id, taskId, brokerListSnapshot,
                topicSnapshot, customPropertiesSnapshot, partitionIds, computeGroupName);
        updateLatestOffsetsCache(latestOffsets, taskId);
    }

    @Override
    public String getLag() {
        if (useShareConsumer) {
            return "N/A (share acknowledgements)";
        }
        Map<Integer, Long> partitionIdToOffsetLag = ((KafkaProgress) progress).getLag(cachedPartitionWithLatestOffsets);
        Gson gson = new Gson();
        return gson.toJson(partitionIdToOffsetLag);
    }

    @Override
    public TFileCompressType getCompressType() {
        return TFileCompressType.PLAIN;
    }

    @Override
    public double getMaxFilterRatio() {
        return maxFilterRatio;
    }

    @Override
    public Long totalProgress() {
        return ((KafkaProgress) progress).totalProgress();
    }

    @Override
    public Long totalLag() {
        Map<Integer, Long> partitionIdToOffsetLag = ((KafkaProgress) progress).getLag(cachedPartitionWithLatestOffsets);
        return partitionIdToOffsetLag.values().stream()
                .filter(lag -> lag >= 0)
                .mapToLong(v -> v)
                .sum();
    }

    @Override
    public NereidsRoutineLoadTaskInfo toNereidsRoutineLoadTaskInfo(long txnId) throws UserException {
        Expression deleteCondition = getDeleteCondition() != null
                ? NereidsLoadUtils.parseExpressionSeq(
                        getDeleteCondition().accept(ExprToSqlVisitor.INSTANCE,
                                ToSqlParams.WITHOUT_TABLE)).get(0)
                : null;
        Expression precedingFilter = getPrecedingFilter() != null
                ? NereidsLoadUtils.parseExpressionSeq(
                        getPrecedingFilter().accept(ExprToSqlVisitor.INSTANCE,
                                ToSqlParams.WITHOUT_TABLE)).get(0)
                : null;
        Expression whereExpr = getWhereExpr() != null
                ? NereidsLoadUtils.parseExpressionSeq(getWhereExpr().accept(
                ExprToSqlVisitor.INSTANCE, ToSqlParams.WITHOUT_TABLE)).get(0)
                : null;
        NereidsLoadTaskInfo.NereidsImportColumnDescs importColumnDescs = null;
        if (columnDescs != null) {
            importColumnDescs = new NereidsLoadTaskInfo.NereidsImportColumnDescs();
            for (ImportColumnDesc desc : columnDescs.descs) {
                Expression expression = desc.getExpr() != null
                        ? NereidsLoadUtils.parseExpressionSeq(desc.getExpr().accept(
                        ExprToSqlVisitor.INSTANCE, ToSqlParams.WITHOUT_TABLE)).get(0)
                        : null;
                importColumnDescs.descs.add(new NereidsImportColumnDesc(desc.getColumnName(), expression));
            }
        }
        return new NereidsRoutineLoadTaskInfo(txnId, execMemLimit, new HashMap<>(jobProperties), maxBatchIntervalS,
                partitionNamesInfo, mergeType, deleteCondition, sequenceCol, maxFilterRatio, importColumnDescs,
                precedingFilter, whereExpr, columnSeparator, lineDelimiter, enclose, escape, sendBatchParallelism,
                loadToSingleTablet, uniqueKeyUpdateMode, partialUpdateNewKeyPolicy, memtableOnSinkNode);
    }
}
