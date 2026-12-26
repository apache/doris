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

package org.apache.doris.statistics.analysis;

import org.apache.doris.analysis.AnalyzeProperties;
import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.Database;
import org.apache.doris.catalog.DatabaseIf;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.MaterializedIndex;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.catalog.Partition;
import org.apache.doris.catalog.ScalarType;
import org.apache.doris.catalog.Table;
import org.apache.doris.catalog.TableIf;
import org.apache.doris.catalog.Tablet;
import org.apache.doris.catalog.TabletMeta;
import org.apache.doris.catalog.View;
import org.apache.doris.catalog.info.PartitionNamesInfo;
import org.apache.doris.catalog.info.TableNameInfo;
import org.apache.doris.common.AnalysisException;
import org.apache.doris.common.Config;
import org.apache.doris.common.DdlException;
import org.apache.doris.common.FeConstants;
import org.apache.doris.common.Pair;
import org.apache.doris.common.ThreadPoolManager;
import org.apache.doris.common.ThreadPoolManager.BlockedPolicy;
import org.apache.doris.common.io.Writable;
import org.apache.doris.common.util.MetaLockUtils;
import org.apache.doris.common.util.Util;
import org.apache.doris.datasource.CatalogIf;
import org.apache.doris.datasource.InternalCatalog;
import org.apache.doris.datasource.plugin.PluginDrivenExternalTable;
import org.apache.doris.info.TableNameInfoUtils;
import org.apache.doris.metric.MetricRepo;
import org.apache.doris.mysql.privilege.PrivPredicate;
import org.apache.doris.nereids.trees.expressions.Slot;
import org.apache.doris.nereids.trees.expressions.SlotReference;
import org.apache.doris.nereids.trees.plans.commands.AnalyzeCommand;
import org.apache.doris.nereids.trees.plans.commands.AnalyzeDatabaseCommand;
import org.apache.doris.nereids.trees.plans.commands.AnalyzeTableCommand;
import org.apache.doris.nereids.trees.plans.commands.DropAnalyzeJobCommand;
import org.apache.doris.nereids.trees.plans.commands.DropStatsCommand;
import org.apache.doris.nereids.trees.plans.commands.KillAnalyzeJobCommand;
import org.apache.doris.persist.AnalyzeDeletionLog;
import org.apache.doris.persist.TableStatsDeletionLog;
import org.apache.doris.persist.gson.GsonUtils;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.qe.ShowResultSet;
import org.apache.doris.qe.ShowResultSetMetaData;
import org.apache.doris.rpc.RpcException;
import org.apache.doris.statistics.StatisticConstants;
import org.apache.doris.statistics.analysis.AnalysisInfo.AnalysisMethod;
import org.apache.doris.statistics.analysis.AnalysisInfo.AnalysisType;
import org.apache.doris.statistics.analysis.AnalysisInfo.JobType;
import org.apache.doris.statistics.analysis.AnalysisInfo.ScheduleType;
import org.apache.doris.statistics.cache.InvalidateStatsTarget;
import org.apache.doris.statistics.cache.StatisticsCache;
import org.apache.doris.statistics.cache.UpdatePartitionStatsTarget;
import org.apache.doris.statistics.model.PartitionColumnStatistic;
import org.apache.doris.statistics.repository.ResultRow;
import org.apache.doris.statistics.repository.StatisticsRepository;
import org.apache.doris.statistics.util.DBObjects;
import org.apache.doris.statistics.util.StatisticsUtil;
import org.apache.doris.system.Frontend;
import org.apache.doris.system.SystemInfoService;
import org.apache.doris.thrift.TInvalidateFollowerStatsCacheRequest;
import org.apache.doris.thrift.TQueryColumn;
import org.apache.doris.thrift.TUpdateFollowerPartitionStatsCacheRequest;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.Lists;
import com.google.common.util.concurrent.ThreadFactoryBuilder;
import org.apache.commons.lang3.StringUtils;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.apache.logging.log4j.core.util.CronExpression;
import org.jetbrains.annotations.Nullable;

import java.io.DataInput;
import java.io.DataOutput;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import java.util.NavigableMap;
import java.util.Objects;
import java.util.Optional;
import java.util.Queue;
import java.util.Set;
import java.util.StringJoiner;
import java.util.TreeMap;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

public class AnalysisManager implements Writable {

    private static final Logger LOG = LogManager.getLogger(AnalysisManager.class);

    public static final int COLUMN_QUEUE_SIZE = 1000;
    public final Queue<QueryColumn> highPriorityColumns = new ArrayBlockingQueue<>(COLUMN_QUEUE_SIZE);
    public final Queue<QueryColumn> midPriorityColumns = new ArrayBlockingQueue<>(COLUMN_QUEUE_SIZE);
    // Map<TableName, Set<Pair<IndexName, ColumnName>>>
    public final Map<TableNameInfo, Set<Pair<String, String>>> highPriorityJobs = new LinkedHashMap<>();
    public final Map<TableNameInfo, Set<Pair<String, String>>> midPriorityJobs = new LinkedHashMap<>();
    public final Map<TableNameInfo, Set<Pair<String, String>>> lowPriorityJobs = new LinkedHashMap<>();
    public final Map<TableNameInfo, Set<Pair<String, String>>> veryLowPriorityJobs = new LinkedHashMap<>();

    // Tracking running manually submitted async tasks, keep in mem only
    protected final ConcurrentMap<Long, Map<Long, BaseAnalysisTask>> analysisJobIdToTaskMap = new ConcurrentHashMap<>();

    private StatisticsCache statisticsCache;

    private AnalysisTaskExecutor taskExecutor;
    private ThreadPoolExecutor dropStatsExecutors;

    // Store task information in metadata.
    protected final NavigableMap<Long, AnalysisInfo> analysisTaskInfoMap =
            Collections.synchronizedNavigableMap(new TreeMap<>());

    // Store job information in metadata.
    protected final NavigableMap<Long, AnalysisInfo> analysisJobInfoMap =
            Collections.synchronizedNavigableMap(new TreeMap<>());

    // Tracking and control sync analyze tasks, keep in mem only
    private final ConcurrentMap<ConnectContext, SyncTaskCollection> ctxToSyncTask = new ConcurrentHashMap<>();

    private final Map<Long, TableStatsMeta> idToTblStats = new ConcurrentHashMap<>();

    private final Map<Long, AnalysisJob> idToAnalysisJob = new ConcurrentHashMap<>();

    private final String progressDisplayTemplate = "%d Finished  |  %d Failed  |  %d In Progress  |  %d Total";

    public AnalysisManager() {
        if (!Env.isCheckpointThread()) {
            this.taskExecutor = new AnalysisTaskExecutor(Config.statistics_simultaneously_running_task_num,
                    Integer.MAX_VALUE, "Manual Analysis Job Executor");
            this.statisticsCache = new StatisticsCache();
            this.dropStatsExecutors = ThreadPoolManager.newDaemonThreadPool(
                1, 3, 10,
                TimeUnit.DAYS, new LinkedBlockingQueue<>(20),
                new ThreadPoolExecutor.DiscardPolicy(),
                "Drop stats executor", true);
        }
    }

    public StatisticsCache getStatisticsCache() {
        return statisticsCache;
    }

    // for nereids analyze database/table
    public void createAnalyze(AnalyzeCommand command, boolean proxy) throws DdlException, AnalysisException {
        if (!StatisticsUtil.statsTblAvailable() && !FeConstants.runningUnitTest) {
            throw new DdlException("Stats table not available, please make sure your cluster status is normal");
        }
        if (ConnectContext.get().getSessionVariable().forceSampleAnalyze) {
            command.checkAndSetSample();
        }
        if (command instanceof AnalyzeDatabaseCommand) {
            createAnalysisJobs((AnalyzeDatabaseCommand) command, proxy);
        } else if (command instanceof AnalyzeTableCommand) {
            createAnalysisJob((AnalyzeTableCommand) command, proxy);
        }
    }

    // for nereids analyze database/table
    public void createAnalysisJobs(AnalyzeDatabaseCommand command, boolean proxy) throws AnalysisException {
        DatabaseIf<TableIf> db = command.getDb();
        List<AnalysisInfo> analysisInfos = buildAnalysisInfosForNereidsDB(db, command.getAnalyzeProperties());
        if (!command.isSync()) {
            sendJobId(analysisInfos, proxy);
        }
    }

    // for nereids analyze database/table
    public void createAnalysisJob(AnalyzeTableCommand command, boolean proxy) throws DdlException {
        // Using auto analyzer if user specifies.
        if ("true".equalsIgnoreCase(command.getAnalyzeProperties()
                    .getProperties().get("use.auto.analyzer"))) {
            Env.getCurrentEnv().getStatisticsAutoCollector().processOneJob(command.getTable(),
                    command.getTable()
                            .getColumnIndexPairs(command.getColumnNames()), JobPriority.HIGH);
            return;
        }
        AnalysisInfo jobInfo = buildAndAssignJob(command);
        if (jobInfo == null) {
            return;
        }
        sendJobId(ImmutableList.of(jobInfo), proxy);
    }

    // for nereids analyze database/table
    @Nullable
    @VisibleForTesting
    protected AnalysisInfo buildAndAssignJob(AnalyzeTableCommand command) throws DdlException {
        AnalysisInfo jobInfo = buildAnalysisJobInfo(command);
        if (jobInfo.jobColumns == null || jobInfo.jobColumns.isEmpty()) {
            // No statistics need to be collected or updated
            LOG.info("Job columns are empty, skip analyze table {}", command.getTblName().toString());
            return null;
        }
        // Only OlapTable and Hive HMSExternalTable support sample analyze.
        if ((command.getSamplePercent() > 0 || command.getSampleRows() > 0) && !canSample(command.getTable())) {
            String message = String.format("Table %s doesn't support sample analyze.", command.getTable().getName());
            LOG.info(message);
            throw new DdlException(message);
        }

        boolean isSync = command.isSync();
        Map<Long, BaseAnalysisTask> analysisTaskInfos = new HashMap<>();
        createTaskForEachColumns(jobInfo, analysisTaskInfos, isSync);
        constructJob(jobInfo, analysisTaskInfos.values());
        if (isSync) {
            syncExecute(analysisTaskInfos.values());
            jobInfo.state = AnalysisState.FINISHED;
            updateTableStats(jobInfo);
            // Sync analyze never populates analysisJobIdToTaskMap, so updateTaskStatus
            // skip-message accumulation does not fire for it. Surface any per-task skip
            // reasons (e.g. long-string column skip) as an OK-packet info message so
            // the user still sees why a column was dropped from collection.
            List<String> skipMessages = analysisTaskInfos.values().stream()
                    .map(t -> t.info == null ? null : t.info.message)
                    .filter(m -> m != null && !m.isEmpty())
                    .collect(Collectors.toList());
            if (!skipMessages.isEmpty() && ConnectContext.get() != null) {
                ConnectContext.get().getState().setOk(0, skipMessages.size(),
                        String.join(" ", skipMessages));
            }
            return null;
        }
        recordAnalysisJob(jobInfo);
        analysisJobIdToTaskMap.put(jobInfo.jobId, analysisTaskInfos);
        if (!jobInfo.scheduleType.equals(ScheduleType.PERIOD)) {
            analysisTaskInfos.values().forEach(taskExecutor::submitTask);
        }
        return jobInfo;
    }

    // for nereids analyze database/table
    public List<AnalysisInfo> buildAnalysisInfosForNereidsDB(DatabaseIf<TableIf> db,
            AnalyzeProperties analyzeProperties) throws AnalysisException {
        List<TableIf> tbls = db.getTables();
        List<AnalysisInfo> analysisInfos = new ArrayList<>();
        List<AnalyzeTableCommand> commands = new ArrayList<>();
        for (TableIf table : tbls) {
            if (table instanceof View) {
                continue;
            }
            TableNameInfo tableNameInfo = TableNameInfoUtils.fromCatalogDb(db.getCatalog(),
                    db, table);
            // columnNames null means to add all visible columns.
            // Will get all the visible columns in analyzeTableOp.check()
            AnalyzeTableCommand command = new AnalyzeTableCommand(analyzeProperties, tableNameInfo,
                    null, db.getId(), table);
            try {
                command.check();
            } catch (AnalysisException analysisException) {
                LOG.warn("Failed to build analyze job: {}",
                        analysisException.getMessage(), analysisException);
            }
            commands.add(command);
        }
        for (AnalyzeTableCommand command : commands) {
            try {
                analysisInfos.add(buildAndAssignJob(command));
            } catch (DdlException e) {
                LOG.warn("Failed to build analyze job: {}",
                        e.getMessage(), e);
            }
        }
        return analysisInfos;
    }

    private void sendJobId(List<AnalysisInfo> analysisInfos, boolean proxy) {
        List<Column> columns = new ArrayList<>();
        columns.add(new Column("Job_Id", ScalarType.createVarchar(19)));
        columns.add(new Column("Catalog_Name", ScalarType.createVarchar(1024)));
        columns.add(new Column("DB_Name", ScalarType.createVarchar(1024)));
        columns.add(new Column("Table_Name", ScalarType.createVarchar(1024)));
        columns.add(new Column("Columns", ScalarType.createVarchar(1024)));
        ShowResultSetMetaData commonResultSetMetaData = new ShowResultSetMetaData(columns);
        List<List<String>> resultRows = new ArrayList<>();
        for (AnalysisInfo analysisInfo : analysisInfos) {
            if (analysisInfo == null) {
                continue;
            }
            List<String> row = new ArrayList<>();
            row.add(String.valueOf(analysisInfo.jobId));
            CatalogIf<? extends DatabaseIf<? extends TableIf>> c = StatisticsUtil.findCatalog(analysisInfo.catalogId);
            row.add(c.getName());
            Optional<? extends DatabaseIf<? extends TableIf>> databaseIf = c.getDb(analysisInfo.dbId);
            row.add(databaseIf.isPresent() ? databaseIf.get().getFullName() : "DB may get deleted");
            if (databaseIf.isPresent()) {
                Optional<? extends TableIf> table = databaseIf.get().getTable(analysisInfo.tblId);
                row.add(table.isPresent() ? Util.getTempTableDisplayName(table.get().getName())
                        : "Table may get deleted");
            } else {
                row.add("DB not exists anymore");
            }
            String colNames = analysisInfo.colName;
            StringBuffer sb = new StringBuffer();
            if (colNames != null) {
                for (String columnName : colNames.split(",")) {
                    String[] kv = columnName.split(":");
                    sb.append(Util.getTempTableDisplayName(kv[0]))
                        .append(":").append(kv[1]).append(",");
                }
            }
            String newColNames = sb.toString();
            newColNames = StringUtils.isEmpty(newColNames) ? "" : newColNames.substring(0, newColNames.length() - 1);
            row.add(newColNames);
            resultRows.add(row);
        }
        ShowResultSet commonResultSet = new ShowResultSet(commonResultSetMetaData, resultRows);
        try {
            if (!proxy) {
                ConnectContext.get().getExecutor().sendResultSet(commonResultSet);
            } else {
                ConnectContext.get().getExecutor().setProxyShowResultSet(commonResultSet);
            }
        } catch (Throwable t) {
            LOG.warn("Failed to send job id to user", t);
        }
    }

    // for nereids analyze database/table
    @VisibleForTesting
    public AnalysisInfo buildAnalysisJobInfo(AnalyzeTableCommand command) {
        AnalysisInfoBuilder infoBuilder = new AnalysisInfoBuilder();
        long jobId = Env.getCurrentEnv().getNextId();
        TableIf table = command.getTable();
        Set<String> columnNames = command.getColumnNames();
        boolean partitionOnly = command.isPartitionOnly();
        boolean isSamplingPartition = command.isSamplingPartition();
        boolean isAllPartition = command.isStarPartition();
        long partitionCount = command.getPartitionCount();
        int samplePercent = command.getSamplePercent();
        int sampleRows = command.getSampleRows();
        AnalysisType analysisType = command.getAnalysisType();
        AnalysisMethod analysisMethod = command.getAnalysisMethod();
        ScheduleType scheduleType = command.getScheduleType();
        CronExpression cronExpression = command.getCron();

        infoBuilder.setJobId(jobId);
        infoBuilder.setTaskId(-1);
        infoBuilder.setCatalogId(command.getCatalogId());
        infoBuilder.setDBId(command.getDbId());
        infoBuilder.setTblId(command.getTable().getId());
        infoBuilder.setPartitionNames(command.getPartitionNames());
        infoBuilder.setPartitionOnly(partitionOnly);
        infoBuilder.setSamplingPartition(isSamplingPartition);
        infoBuilder.setAllPartition(isAllPartition);
        infoBuilder.setPartitionCount(partitionCount);
        infoBuilder.setJobType(JobType.MANUAL);
        infoBuilder.setState(AnalysisState.PENDING);
        infoBuilder.setLastExecTimeInMs(System.currentTimeMillis());
        infoBuilder.setAnalysisType(analysisType);
        infoBuilder.setAnalysisMethod(analysisMethod);
        infoBuilder.setScheduleType(scheduleType);
        infoBuilder.setCronExpression(cronExpression);
        infoBuilder.setForceFull(command.forceFull());
        infoBuilder.setUsingSqlForExternalTable(command.usingSqlForExternalTable());
        AnalyzeProperties analyzeProperties = command.getAnalyzeProperties();
        infoBuilder.setCollectHotValue((analyzeProperties.hasCollectHotValue()
                && analyzeProperties.collectHotValue()) || analysisMethod == AnalysisMethod.SAMPLE);
        if (analysisMethod == AnalysisMethod.SAMPLE) {
            infoBuilder.setSamplePercent(samplePercent);
            infoBuilder.setSampleRows(sampleRows);
        }

        if (analysisType == AnalysisType.HISTOGRAM) {
            int numBuckets = command.getNumBuckets();
            int maxBucketNum = numBuckets > 0 ? numBuckets : StatisticConstants.HISTOGRAM_MAX_BUCKET_NUM;
            infoBuilder.setMaxBucketNum(maxBucketNum);
        }

        long periodTimeInMs = command.getPeriodTimeInMs();
        infoBuilder.setPeriodTimeInMs(periodTimeInMs);
        OlapTable olapTable = table instanceof OlapTable ? (OlapTable) table : null;
        boolean isSampleAnalyze = analysisMethod.equals(AnalysisMethod.SAMPLE);
        Set<Pair<String, String>> jobColumns = table.getColumnIndexPairs(columnNames).stream()
                .filter(c -> olapTable == null || StatisticsUtil.canCollectColumn(
                        olapTable.getIndexMetaByIndexId(olapTable.getIndexIdByName(c.first)).getColumnByName(c.second),
                        table, isSampleAnalyze, olapTable.getIndexIdByName(c.first)))
                .collect(Collectors.toSet());
        infoBuilder.setJobColumns(jobColumns);
        StringJoiner stringJoiner = new StringJoiner(",", "[", "]");
        for (Pair<String, String> pair : jobColumns) {
            stringJoiner.add(pair.toString());
        }
        infoBuilder.setColName(stringJoiner.toString());
        infoBuilder.setTaskIds(Lists.newArrayList());
        infoBuilder.setTblUpdateTime(table.getUpdateTime());
        // Empty table row count is 0. Call fetchRowCount() when getRowCount() returns <= 0,
        // because getRowCount may return <= 0 if cached is not loaded. This is mainly for external table.
        long rowCount = StatisticsUtil.isEmptyTable(table, analysisMethod) ? 0 :
                (table.getRowCount() <= 0 ? table.fetchRowCount() : table.getRowCount());
        infoBuilder.setRowCount(rowCount);
        TableStatsMeta tableStatsStatus = findTableStatsStatus(table.getId());
        infoBuilder.setUpdateRows(tableStatsStatus == null ? 0 : tableStatsStatus.updatedRows.get());
        long version = 0;
        try {
            if (table instanceof OlapTable) {
                version = ((OlapTable) table).getVisibleVersion();
            }
        } catch (RpcException e) {
            LOG.warn("table {}, in cloud getVisibleVersion exception", table.getName(), e);
        }
        infoBuilder.setTableVersion(version);
        infoBuilder.setPriority(JobPriority.MANUAL);
        // Must not alias TableStatsMeta.partitionUpdateRows: it is cleared at the job terminal state.
        infoBuilder.setPartitionUpdateRows(tableStatsStatus == null ? null
                : new ConcurrentHashMap<>(tableStatsStatus.partitionUpdateRows));
        infoBuilder.setEnablePartition(StatisticsUtil.enablePartitionAnalyze());
        return infoBuilder.build();
    }

    @VisibleForTesting
    public void recordAnalysisJob(AnalysisInfo jobInfo) {
        if (jobInfo.scheduleType == ScheduleType.PERIOD && jobInfo.lastExecTimeInMs > 0) {
            return;
        }
        replayCreateAnalysisJob(jobInfo);
    }

    public void createTaskForEachColumns(AnalysisInfo jobInfo, Map<Long, BaseAnalysisTask> analysisTasks,
            boolean isSync) throws DdlException {
        Set<Pair<String, String>> jobColumns = jobInfo.jobColumns;
        TableIf table = jobInfo.getTable();
        for (Pair<String, String> pair : jobColumns) {
            AnalysisInfoBuilder colTaskInfoBuilder = new AnalysisInfoBuilder(jobInfo);
            colTaskInfoBuilder.setAnalysisType(AnalysisType.FUNDAMENTALS);
            long taskId = Env.getCurrentEnv().getNextId();
            long indexId = -1;
            if (table instanceof OlapTable) {
                OlapTable olapTable = (OlapTable) table;
                indexId = olapTable.getIndexIdByName(pair.first);
                if (indexId == olapTable.getBaseIndexId()) {
                    indexId = -1;
                }
            }
            AnalysisInfo analysisInfo = colTaskInfoBuilder.setColName(pair.second).setIndexId(indexId)
                    .setTaskId(taskId).setLastExecTimeInMs(System.currentTimeMillis()).build();
            analysisTasks.put(taskId, createTask(analysisInfo));
            jobInfo.addTaskId(taskId);
            if (isSync) {
                continue;
            }
            replayCreateAnalysisTask(analysisInfo);
        }
    }

    // Change to public for unit test.
    public void logCreateAnalysisTask(AnalysisInfo analysisInfo) {
        replayCreateAnalysisTask(analysisInfo);
        Env.getCurrentEnv().getEditLog().logCreateAnalysisTasks(analysisInfo);
    }

    // Change to public for unit test.
    public void logCreateAnalysisJob(AnalysisInfo analysisJob) {
        replayCreateAnalysisJob(analysisJob);
        Env.getCurrentEnv().getEditLog().logCreateAnalysisJob(analysisJob);
    }

    public void updateTaskStatus(AnalysisInfo info, AnalysisState taskState, String message, long time) {
        if (analysisJobIdToTaskMap.get(info.jobId) == null) {
            return;
        }
        info.state = taskState;
        // Preserve the existing info.message when flushBuffer calls updateTaskState(FINISHED, "")
        // for already-finished tasks, so that a previously-set skip message (from
        // BaseAnalysisTask.handleSkip) is not wiped by the subsequent batch FINISHED update.
        if (!(taskState.equals(AnalysisState.FINISHED) && StringUtils.isEmpty(message))) {
            info.message = message;
        }
        // Update the task cost time when task finished or failed. And only log the final state.
        if (taskState.equals(AnalysisState.FINISHED) || taskState.equals(AnalysisState.FAILED)) {
            info.timeCostInMs = time - info.lastExecTimeInMs;
            info.lastExecTimeInMs = time;
            // Persist task info for manual job.
            if (info.jobType.equals(JobType.MANUAL)) {
                logCreateAnalysisTask(info);
            } else {
                replayCreateAnalysisTask(info);
            }
        }
        info.lastExecTimeInMs = time;
        AnalysisInfo job = analysisJobInfoMap.get(info.jobId);
        // Job may get deleted during execution.
        if (job == null) {
            return;
        }
        // Synchronize the job state change in job level.
        synchronized (job) {
            job.lastExecTimeInMs = time;
            if (taskState.equals(AnalysisState.FAILED)) {
                String errMessage = String.format("%s:[%s] ", info.colName, message);
                job.message = job.message == null ? errMessage : job.message + errMessage;
            }
            // Accumulate a non-empty FINISHED message (e.g. long-string skip reason) into
            // job.message so it is visible in SHOW ANALYZE at job level. Guard on the
            // incoming message being non-empty to avoid double-counting when flushBuffer
            // later calls updateTaskState(FINISHED, "") for the same already-skipped task.
            if (taskState.equals(AnalysisState.FINISHED) && !StringUtils.isEmpty(message)) {
                String skipMessage = String.format("%s:[%s] ", info.colName, message);
                job.message = job.message == null ? skipMessage : job.message + skipMessage;
            }
            // Set the job state to RUNNING when its first task becomes RUNNING.
            if (info.state.equals(AnalysisState.RUNNING) && job.state.equals(AnalysisState.PENDING)) {
                job.state = AnalysisState.RUNNING;
                job.markStartTime(System.currentTimeMillis());
                replayCreateAnalysisJob(job);
            }
            boolean allFinished = true;
            boolean hasFailure = false;
            for (BaseAnalysisTask task : analysisJobIdToTaskMap.get(info.jobId).values()) {
                AnalysisInfo taskInfo = task.info;
                if (taskInfo.state.equals(AnalysisState.RUNNING) || taskInfo.state.equals(AnalysisState.PENDING)) {
                    allFinished = false;
                    break;
                }
                if (taskInfo.state.equals(AnalysisState.FAILED)) {
                    hasFailure = true;
                }
            }
            if (allFinished) {
                if (hasFailure) {
                    job.markFailed();
                    job.clearCollectionTimes();
                    if (MetricRepo.isInit) {
                        MetricRepo.COUNTER_STATISTICS_FAILED_ANALYZE_JOB.increase(1L);
                    }
                    // The job reached a terminal state: all tasks share the job's
                    // partitionUpdateRows map, so clearing it here releases the memory
                    // retained by every task record in the history at once. The success
                    // path clears it inside updateTableStats.
                    if (job.partitionUpdateRows != null) {
                        job.partitionUpdateRows.clear();
                    }
                } else {
                    job.markFinished();
                    if (MetricRepo.isInit) {
                        MetricRepo.COUNTER_STATISTICS_SUCCEED_ANALYZE_JOB.increase(1L);
                    }
                    try {
                        updateTableStats(job);
                    } catch (Throwable e) {
                        LOG.warn("Failed to update Table statistics in job: {}", info.toString(), e);
                    }
                }
                logCreateAnalysisJob(job);
                analysisJobIdToTaskMap.remove(job.jobId);
            }
        }
    }

    @VisibleForTesting
    public void updateTableStats(AnalysisInfo jobInfo) {
        // Clear the shared maps even when the stats update fails, so the job and all its
        // task records release their memory once the job reaches a terminal state.
        try {
            TableIf tbl = StatisticsUtil.findTable(jobInfo.catalogId, jobInfo.dbId, jobInfo.tblId);
            TableStatsMeta tableStats = findTableStatsStatus(tbl.getId());
            if (tableStats == null) {
                updateTableStatsStatus(new TableStatsMeta(jobInfo.rowCount, jobInfo, tbl));
            } else {
                tableStats.update(jobInfo, tbl);
                logCreateTableStats(tableStats);
            }
        } finally {
            jobInfo.clearCollectionTimes();
            if (jobInfo.jobColumns != null) {
                jobInfo.jobColumns.clear();
            }
            if (jobInfo.partitionNames != null) {
                jobInfo.partitionNames.clear();
            }
            if (jobInfo.partitionUpdateRows != null) {
                jobInfo.partitionUpdateRows.clear();
            }
        }
    }

    @VisibleForTesting
    public void updateTableStatsForAlterStats(AnalysisInfo jobInfo, TableIf tbl) {
        TableStatsMeta tableStats = findTableStatsStatus(tbl.getId());
        if (tableStats == null) {
            updateTableStatsStatus(new TableStatsMeta(0, jobInfo, tbl));
        } else {
            tableStats.update(jobInfo, tbl);
            logCreateTableStats(tableStats);
        }
    }

    public List<AutoAnalysisPendingJob> showAutoPendingJobs(TableNameInfo tblName, String priority) {
        List<AutoAnalysisPendingJob> result = Lists.newArrayList();
        if (priority == null || priority.isEmpty()) {
            result.addAll(getPendingJobs(highPriorityJobs, JobPriority.HIGH, tblName));
            result.addAll(getPendingJobs(midPriorityJobs, JobPriority.MID, tblName));
            result.addAll(getPendingJobs(lowPriorityJobs, JobPriority.LOW, tblName));
            result.addAll(getPendingJobs(veryLowPriorityJobs, JobPriority.VERY_LOW, tblName));
        } else if (priority.equals(JobPriority.HIGH.name())) {
            result.addAll(getPendingJobs(highPriorityJobs, JobPriority.HIGH, tblName));
        } else if (priority.equals(JobPriority.MID.name())) {
            result.addAll(getPendingJobs(midPriorityJobs, JobPriority.MID, tblName));
        } else if (priority.equals(JobPriority.LOW.name())) {
            result.addAll(getPendingJobs(lowPriorityJobs, JobPriority.LOW, tblName));
        } else if (priority.equals(JobPriority.VERY_LOW.name())) {
            result.addAll(getPendingJobs(veryLowPriorityJobs, JobPriority.VERY_LOW, tblName));
        }
        return result;
    }

    protected List<AutoAnalysisPendingJob> getPendingJobs(Map<TableNameInfo, Set<Pair<String, String>>> jobMap,
            JobPriority priority, TableNameInfo tableNameInfo) {
        List<AutoAnalysisPendingJob> result = Lists.newArrayList();
        synchronized (jobMap) {
            for (Entry<TableNameInfo, Set<Pair<String, String>>> entry : jobMap.entrySet()) {
                TableNameInfo table = entry.getKey();
                if (tableNameInfo == null
                        || matchesFilter(tableNameInfo, table)) {
                    result.add(new AutoAnalysisPendingJob(table.getCtl(),
                            table.getDb(), table.getTbl(), entry.getValue(), priority));
                }
            }
        }
        return result;
    }

    private boolean matchesFilter(TableNameInfo filter, TableNameInfo target) {
        if (StringUtils.isEmpty(filter.getCtl())
                && StringUtils.isEmpty(filter.getDb())
                && StringUtils.isEmpty(filter.getTbl())) {
            return true;
        }

        if (!StringUtils.isEmpty(filter.getCtl())
                && !filter.getCtl().equals(target.getCtl())) {
            return false;
        }
        if (!StringUtils.isEmpty(filter.getDb())
                && !filter.getDb().equals(target.getDb())) {
            return false;
        }
        if (!StringUtils.isEmpty(filter.getTbl())
                && !filter.getTbl().equals(target.getTbl())) {
            return false;
        }

        return true;
    }

    public List<AnalysisInfo> findAnalysisJobs(String state, String ctl, String db,
            String table, long jobId, boolean isAuto) {
        TableIf tbl = null;
        boolean tableSpecified = ctl != null && db != null && table != null;
        if (tableSpecified) {
            tbl = StatisticsUtil.findTable(ctl, db, table);
        }
        long tblId = tbl == null ? -1 : tbl.getId();
        synchronized (analysisJobInfoMap) {
            return analysisJobInfoMap.values().stream()
                    .filter(a -> jobId == 0 || a.jobId == jobId)
                    .filter(a -> state == null || a.state.equals(AnalysisState.valueOf(state.toUpperCase())))
                    .filter(a -> !tableSpecified || a.tblId == tblId)
                    .filter(a -> isAuto && a.jobType.equals(JobType.SYSTEM)
                            || !isAuto && a.jobType.equals(JobType.MANUAL))
                    .sorted(Comparator.comparingLong(a -> a.jobId))
                    .collect(Collectors.toList());
        }
    }

    public String getJobProgress(long jobId) {
        List<AnalysisInfo> tasks = findTasksByTaskIds(jobId);
        if (tasks == null || tasks.isEmpty()) {
            return "N/A";
        }
        int finished = 0;
        int failed = 0;
        int inProgress = 0;
        int total = tasks.size();
        for (AnalysisInfo info : tasks) {
            switch (info.state) {
                case FINISHED:
                    finished++;
                    break;
                case FAILED:
                    failed++;
                    break;
                default:
                    inProgress++;
                    break;
            }
        }
        return String.format(progressDisplayTemplate, finished, failed, inProgress, total);
    }

    @VisibleForTesting
    public void syncExecute(Collection<BaseAnalysisTask> tasks) {
        SyncTaskCollection syncTaskCollection = new SyncTaskCollection(tasks);
        ConnectContext ctx = ConnectContext.get();
        ThreadPoolExecutor syncExecPool = createThreadPoolForSyncAnalyze();
        try {
            ctxToSyncTask.put(ctx, syncTaskCollection);
            syncTaskCollection.execute(syncExecPool);
        } finally {
            syncExecPool.shutdown();
            ctxToSyncTask.remove(ctx);
        }
    }

    private ThreadPoolExecutor createThreadPoolForSyncAnalyze() {
        String poolName = "SYNC ANALYZE THREAD POOL";
        return new ThreadPoolExecutor(0,
                ConnectContext.get().getSessionVariable().parallelSyncAnalyzeTaskNum,
                ThreadPoolManager.KEEP_ALIVE_TIME,
                TimeUnit.SECONDS,
                new LinkedBlockingQueue<>(),
                new ThreadFactoryBuilder().setDaemon(true).setNameFormat("SYNC ANALYZE" + "-%d")
                        .build(), new BlockedPolicy(poolName,
                StatisticsUtil.getAnalyzeTimeout()));
    }

    public void dropStats(DropStatsCommand dropStatsCommand) throws DdlException {
        TableStatsMeta tableStats = findTableStatsStatus(dropStatsCommand.getTblId());
        Set<String> cols = dropStatsCommand.getColumnNames();
        PartitionNamesInfo partitionNamesInfo = dropStatsCommand.getOpPartitionNamesInfo();
        long catalogId = dropStatsCommand.getCatalogId();
        long dbId = dropStatsCommand.getDbId();
        long tblId = dropStatsCommand.getTblId();
        TableIf table = StatisticsUtil.findTable(catalogId, dbId, tblId);
        // Remove tableMetaStats if drop whole table stats.
        if ((cols == null || cols.isEmpty()) && (!table.isPartitionedTable() || partitionNamesInfo == null
                || partitionNamesInfo.isStar() || partitionNamesInfo.getPartitionNames() == null)) {
            removeTableStatsAndLog(table);
        }
        invalidateLocalStats(catalogId, dbId, tblId, cols, tableStats, partitionNamesInfo);
        // Drop stats ddl is master only operation.
        Set<String> partitions = null;
        if (partitionNamesInfo != null && !partitionNamesInfo.isStar()
                && partitionNamesInfo.getPartitionNames() != null) {
            partitions = new HashSet<>(partitionNamesInfo.getPartitionNames());
        }
        invalidateRemoteStats(catalogId, dbId, tblId, cols, partitions, false);
        StatisticsRepository.dropStatistics(catalogId, dbId, tblId, cols, partitions);
    }

    public void dropExpiredStats() {
        Env.getCurrentEnv().getStatisticsCleaner().clear();
    }

    public void dropStats(TableIf table, PartitionNamesInfo partitionNames) {
        try {
            long catalogId = table.getDatabase().getCatalog().getId();
            long dbId = table.getDatabase().getId();
            long tableId = table.getId();
            submitAsyncDropStatsTask(catalogId, dbId, tableId, partitionNames, true);
        } catch (Throwable e) {
            LOG.warn("Failed to drop stats for table {}", table.getName(), e);
        }
    }

    class DropStatsTask implements Runnable {
        private final long catalogId;
        private final long dbId;
        private final long tableId;
        private final Set<String> columns;
        private final TableStatsMeta tableStats;
        private final PartitionNamesInfo partitionNames;
        private final boolean isMaster;

        public DropStatsTask(long catalogId, long dbId, long tableId, Set<String> columns,
                             TableStatsMeta tableStats, PartitionNamesInfo partitionNames, boolean isMaster) {
            this.catalogId = catalogId;
            this.dbId = dbId;
            this.tableId = tableId;
            this.columns = columns;
            this.tableStats = tableStats;
            this.partitionNames = partitionNames;
            this.isMaster = isMaster;
        }

        @Override
        public void run() {
            try {
                if (isMaster) {
                    // Drop stats ddl is master only operation.
                    Set<String> partitions = null;
                    if (partitionNames != null && !partitionNames.isStar()
                            && partitionNames.getPartitionNames() != null) {
                        partitions = new HashSet<>(partitionNames.getPartitionNames());
                    }
                    // Drop stats ddl is master only operation.
                    StatisticsRepository.dropStatistics(catalogId, dbId, tableId, null, partitions);
                    invalidateRemoteStats(catalogId, dbId, tableId, null, partitions, true);
                }
                invalidateLocalStats(catalogId, dbId, tableId, columns, tableStats, partitionNames);
            } catch (Throwable t) {
                LOG.info("Failed to async drop stats for table {}.{}.{}, reason: {}",
                        catalogId, dbId, tableId, t.getMessage());
            }
        }
    }

    public void submitAsyncDropStatsTask(long catalogId, long dbId, long tableId,
            PartitionNamesInfo partitionNames, boolean isMaster) {
        try {
            dropStatsExecutors.submit(new DropStatsTask(catalogId, dbId, tableId, null,
                    findTableStatsStatus(tableId), partitionNames, isMaster));
        } catch (Throwable t) {
            LOG.info("Failed to submit async drop stats job. reason: {}", t.getMessage());
        }
    }

    public void dropCachedStats(long catalogId, long dbId, long tableId) {
        TableIf table = StatisticsUtil.findTable(catalogId, dbId, tableId);
        StatisticsCache statsCache = Env.getCurrentEnv().getStatisticsCache();
        Set<String> columns = table.getSchemaAllIndexes(false)
                .stream().map(Column::getName).collect(Collectors.toSet());
        for (String column : columns) {
            List<Long> indexIds = Lists.newArrayList();
            if (table instanceof OlapTable) {
                indexIds = ((OlapTable) table).getMvColumnIndexIds(column);
            } else {
                indexIds.add(-1L);
            }
            for (long indexId : indexIds) {
                statsCache.invalidateColumnStatsCache(catalogId, dbId, tableId, indexId, column);
                for (String part : table.getPartitionNames()) {
                    statsCache.invalidatePartitionColumnStatsCache(catalogId, dbId, tableId, indexId, part, column);
                }
            }
        }
    }

    public void invalidateLocalStats(long catalogId, long dbId, long tableId, Set<String> columns,
                                     TableStatsMeta tableStats, PartitionNamesInfo partitionNames) {
        TableIf table = StatisticsUtil.findTable(catalogId, dbId, tableId);
        StatisticsCache statsCache = Env.getCurrentEnv().getStatisticsCache();
        if (columns == null || columns.isEmpty()) {
            columns = table.getSchemaAllIndexes(false)
                .stream().map(Column::getName).collect(Collectors.toSet());
        }

        Set<String> partNames = new HashSet<>();
        boolean allPartition = false;
        if (table.isPartitionedTable()) {
            if (partitionNames == null || partitionNames.isStar() || partitionNames.getPartitionNames() == null) {
                partNames = table.getPartitionNames();
                allPartition = true;
            } else {
                partNames = new HashSet<>(partitionNames.getPartitionNames());
            }
        } else {
            allPartition = true;
        }

        for (String column : columns) {
            List<Long> indexIds = Lists.newArrayList();
            if (table instanceof OlapTable) {
                indexIds = ((OlapTable) table).getMvColumnIndexIds(column);
            } else {
                indexIds.add(-1L);
            }
            for (long indexId : indexIds) {
                String indexName = table.getName();
                if (table instanceof OlapTable) {
                    OlapTable olapTable = (OlapTable) table;
                    if (indexId == -1) {
                        indexName = olapTable.getIndexNameById(olapTable.getBaseIndexId());
                    } else {
                        indexName = olapTable.getIndexNameById(indexId);
                    }
                }
                if (allPartition) {
                    statsCache.invalidateColumnStatsCache(catalogId, dbId, tableId, indexId, column);
                    if (tableStats != null) {
                        tableStats.removeColumn(indexName, column);
                    }
                }
                ColStatsMeta columnStatsMeta = null;
                if (tableStats != null) {
                    columnStatsMeta = tableStats.findColumnStatsMeta(indexName, column);
                }
                for (String part : partNames) {
                    statsCache.invalidatePartitionColumnStatsCache(catalogId, dbId, tableId, indexId, part, column);
                    if (columnStatsMeta != null && columnStatsMeta.partitionUpdateRows != null) {
                        Partition partition = table.getPartition(part);
                        if (partition != null) {
                            columnStatsMeta.partitionUpdateRows.remove(partition.getId());
                        }
                    }
                }
            }
        }
        if (tableStats != null) {
            tableStats.userInjected = false;
            tableStats.rowCount = table.getRowCount();
        }
    }

    public void invalidateRemoteStats(long catalogId, long dbId, long tableId,
                                      Set<String> columns, Set<String> partitions, boolean isTruncate) {
        InvalidateStatsTarget target = new InvalidateStatsTarget(
                catalogId, dbId, tableId, columns, partitions, isTruncate);
        TInvalidateFollowerStatsCacheRequest request = new TInvalidateFollowerStatsCacheRequest();
        request.key = GsonUtils.GSON.toJson(target);
        StatisticsCache statisticsCache = Env.getCurrentEnv().getStatisticsCache();
        SystemInfoService.HostInfo selfNode = Env.getCurrentEnv().getSelfNode();
        for (Frontend frontend : Env.getCurrentEnv().getFrontends(null)) {
            // Skip master
            if (selfNode.getHost().equals(frontend.getHost())) {
                continue;
            }
            statisticsCache.invalidateStats(frontend, request);
        }
        if (!isTruncate) {
            TableStatsMeta tableStats = findTableStatsStatus(tableId);
            if (tableStats != null) {
                logCreateTableStats(tableStats);
            }
        }
    }

    public void updatePartitionStatsCache(long catalogId, long dbId, long tableId, long indexId,
                                        Set<String> partNames, String colName) {
        updateLocalPartitionStatsCache(catalogId, dbId, tableId, indexId, partNames, colName);
        updateRemotePartitionStats(catalogId, dbId, tableId, indexId, partNames, colName);
    }

    public void updateLocalPartitionStatsCache(long catalogId, long dbId, long tableId, long indexId,
                                               Set<String> partNames, String colName) {
        if (partNames == null || partNames.isEmpty()) {
            return;
        }
        Iterator<String> iterator = partNames.iterator();
        StringBuilder partNamePredicate = new StringBuilder();
        while (iterator.hasNext()) {
            partNamePredicate.append("'");
            partNamePredicate.append(StatisticsUtil.escapeSQL(iterator.next()));
            partNamePredicate.append("'");
            partNamePredicate.append(",");
        }
        if (partNamePredicate.length() > 0) {
            partNamePredicate.delete(partNamePredicate.length() - 1, partNamePredicate.length());
        }
        List<ResultRow> resultRows = StatisticsRepository.loadPartitionColumnStats(
                catalogId, dbId, tableId, indexId, partNamePredicate.toString(), colName);
        // row : [catalog_id, db_id, tbl_id, idx_id, part_name, col_id,
        //        count, ndv, null_count, min, max, data_size, update_time]
        StatisticsCache cache = Env.getCurrentEnv().getStatisticsCache();
        for (ResultRow row : resultRows) {
            try {
                cache.updatePartitionColStatsCache(catalogId, dbId, tableId, indexId, row.get(4), colName,
                        PartitionColumnStatistic.fromResultRow(row));
            } catch (Exception e) {
                cache.invalidatePartitionColumnStatsCache(catalogId, dbId, tableId, indexId, row.get(4), colName);
            }
        }
    }

    public void updateRemotePartitionStats(long catalogId, long dbId, long tableId, long indexId,
                                           Set<String> partNames, String colName) {
        UpdatePartitionStatsTarget target = new UpdatePartitionStatsTarget(
                catalogId, dbId, tableId, indexId, colName, partNames);
        TUpdateFollowerPartitionStatsCacheRequest request = new TUpdateFollowerPartitionStatsCacheRequest();
        request.key = GsonUtils.GSON.toJson(target);
        StatisticsCache statisticsCache = Env.getCurrentEnv().getStatisticsCache();
        SystemInfoService.HostInfo selfNode = Env.getCurrentEnv().getSelfNode();
        for (Frontend frontend : Env.getCurrentEnv().getFrontends(null)) {
            // Skip master
            if (selfNode.getHost().equals(frontend.getHost())) {
                continue;
            }
            statisticsCache.updatePartitionStats(frontend, request);
        }
    }

    public void handleKillAnalyzeJob(KillAnalyzeJobCommand killAnalyzeJobCommand) throws DdlException {
        Map<Long, BaseAnalysisTask> analysisTaskMap = analysisJobIdToTaskMap.remove(killAnalyzeJobCommand.getJobId());
        if (analysisTaskMap == null) {
            throw new DdlException("Job not exists or already finished");
        }
        BaseAnalysisTask anyTask = analysisTaskMap.values().stream().findFirst().orElse(null);
        if (anyTask == null) {
            return;
        }
        checkPriv(anyTask);
        AnalysisInfo job = analysisJobInfoMap.get(anyTask.getJobId());
        // The job record may have been evicted from analysisJobInfoMap while the job was
        // still running; its shared partitionUpdateRows map was already cleared at
        // eviction time (see replayCreateAnalysisJob), so skip the job-level update.
        if (job != null) {
            logKilled(job);
            job.clearCollectionTimes();
        }
        for (BaseAnalysisTask taskInfo : analysisTaskMap.values()) {
            taskInfo.cancel();
            logKilled(taskInfo.info);
        }
        // The job reached a terminal state: all tasks share the job's partitionUpdateRows
        // map, so clearing it here releases the memory retained by every task record.
        if (job != null && job.partitionUpdateRows != null) {
            job.partitionUpdateRows.clear();
        }
    }

    private void logKilled(AnalysisInfo info) {
        info.state = AnalysisState.FAILED;
        info.message = "Killed by user: " + ConnectContext.get().getQualifiedUser();
        info.lastExecTimeInMs = System.currentTimeMillis();
        Env.getCurrentEnv().getEditLog().logCreateAnalysisTasks(info);
    }

    private void checkPriv(BaseAnalysisTask analysisTask) {
        checkPriv(analysisTask.info);
    }

    private void checkPriv(AnalysisInfo analysisInfo) {
        DBObjects dbObjects = StatisticsUtil.convertIdToObjects(analysisInfo.catalogId,
                analysisInfo.dbId, analysisInfo.tblId);
        if (!Env.getCurrentEnv().getAccessManager()
                .checkTblPriv(ConnectContext.get(), dbObjects.catalog.getName(), dbObjects.db.getFullName(),
                        dbObjects.table.getName(), PrivPredicate.SELECT)) {
            throw new RuntimeException("You need at least SELECT PRIV to corresponding table to kill this analyze"
                    + " job");
        }
    }

    private BaseAnalysisTask createTask(AnalysisInfo analysisInfo) throws DdlException {
        try {
            TableIf table = StatisticsUtil.findTable(analysisInfo.catalogId,
                    analysisInfo.dbId, analysisInfo.tblId);
            return table.createAnalysisTask(analysisInfo);
        } catch (Throwable t) {
            LOG.warn("Failed to create task.", t);
            throw new DdlException("Failed to create task", t);
        }
    }

    public void replayCreateAnalysisJob(AnalysisInfo jobInfo) {
        synchronized (analysisJobInfoMap) {
            while (analysisJobInfoMap.size() >= Config.analyze_record_limit) {
                // pollFirstEntry removes the oldest entry from the map.
                AnalysisInfo evicted = analysisJobInfoMap.pollFirstEntry().getValue();
                // The evicted job may still be running: its updateTaskStatus will return
                // early on the "job == null" guard and never reach the terminal-state
                // clear, so clear the shared partitionUpdateRows map here to release the
                // memory held by the evicted job and all its task records at once.
                if (evicted.partitionUpdateRows != null) {
                    evicted.partitionUpdateRows.clear();
                }
            }
            if (jobInfo.message != null && jobInfo.message.length() >= StatisticConstants.MSG_LEN_UPPER_BOUND) {
                jobInfo.message = jobInfo.message.substring(0, StatisticConstants.MSG_LEN_UPPER_BOUND);
            }
            this.analysisJobInfoMap.put(jobInfo.jobId, jobInfo);
        }
    }

    public void replayCreateAnalysisTask(AnalysisInfo taskInfo) {
        synchronized (analysisTaskInfoMap) {
            while (analysisTaskInfoMap.size() >= Config.analyze_record_limit) {
                analysisTaskInfoMap.remove(analysisTaskInfoMap.pollFirstEntry().getKey());
            }
            if (taskInfo.message != null && taskInfo.message.length() >= StatisticConstants.MSG_LEN_UPPER_BOUND) {
                taskInfo.message = taskInfo.message.substring(0, StatisticConstants.MSG_LEN_UPPER_BOUND);
            }
            this.analysisTaskInfoMap.put(taskInfo.taskId, taskInfo);
        }
    }

    public void replayDeleteAnalysisJob(AnalyzeDeletionLog log) {
        synchronized (analysisJobInfoMap) {
            this.analysisJobInfoMap.remove(log.id);
        }
    }

    public void replayDeleteAnalysisTask(AnalyzeDeletionLog log) {
        synchronized (analysisTaskInfoMap) {
            this.analysisTaskInfoMap.remove(log.id);
        }
    }

    private static class SyncTaskCollection {
        public volatile boolean cancelled;

        public final Collection<BaseAnalysisTask> tasks;

        public SyncTaskCollection(Collection<BaseAnalysisTask> tasks) {
            this.tasks = tasks;
        }

        public void cancel() {
            cancelled = true;
            tasks.forEach(BaseAnalysisTask::cancel);
        }

        public void execute(ThreadPoolExecutor executor) {
            List<String> colNames = Collections.synchronizedList(new ArrayList<>());
            List<String> errorMessages = Collections.synchronizedList(new ArrayList<>());
            CountDownLatch countDownLatch = new CountDownLatch(tasks.size());
            for (BaseAnalysisTask task : tasks) {
                executor.submit(() -> {
                    try {
                        if (cancelled) {
                            errorMessages.add("Query Timeout or user Cancelled."
                                    + "Could set analyze_timeout to a bigger value.");
                            return;
                        }
                        try {
                            task.execute();
                        } catch (Throwable t) {
                            colNames.add(task.info.colName);
                            errorMessages.add(Util.getRootCauseMessage(t));
                            LOG.warn("Failed to analyze, info: {}", task, t);
                        }
                    } finally {
                        countDownLatch.countDown();
                    }
                });
            }
            try {
                countDownLatch.await();
            } catch (InterruptedException t) {
                LOG.warn("Thread got interrupted when waiting sync analyze task execution finished", t);
            }
            if (!colNames.isEmpty()) {
                if (cancelled) {
                    throw new RuntimeException("User Cancelled or Timeout.");
                }
                throw new RuntimeException("Failed to analyze following columns:[" + String.join(",", colNames)
                        + "] Reasons: " + String.join(",", errorMessages));
            }
        }
    }

    public List<AnalysisInfo> findTasks(long jobId) {
        synchronized (analysisTaskInfoMap) {
            return analysisTaskInfoMap.values().stream().filter(i -> i.jobId == jobId).collect(Collectors.toList());
        }
    }

    public List<AnalysisInfo> findTasksByTaskIds(long jobId) {
        AnalysisInfo jobInfo = analysisJobInfoMap.get(jobId);
        if (jobInfo != null && jobInfo.taskIds != null) {
            return jobInfo.taskIds.stream().map(analysisTaskInfoMap::get).filter(Objects::nonNull)
                    .collect(Collectors.toList());
        }
        return null;
    }

    public void removeAll(List<AnalysisInfo> analysisInfos) {
        synchronized (analysisTaskInfoMap) {
            for (AnalysisInfo analysisInfo : analysisInfos) {
                analysisTaskInfoMap.remove(analysisInfo.taskId);
            }
        }
    }

    public void dropAnalyzeJob(DropAnalyzeJobCommand analyzeJobCommand) throws DdlException {
        AnalysisInfo jobInfo = analysisJobInfoMap.get(analyzeJobCommand.getJobId());
        if (jobInfo == null) {
            throw new DdlException(String.format("Analyze job [%d] not exists", analyzeJobCommand.getJobId()));
        }
        checkPriv(jobInfo);
        long jobId = analyzeJobCommand.getJobId();
        AnalyzeDeletionLog analyzeDeletionLog = new AnalyzeDeletionLog(jobId);
        Env.getCurrentEnv().getEditLog().logDeleteAnalysisJob(analyzeDeletionLog);
        replayDeleteAnalysisJob(analyzeDeletionLog);
        removeAll(findTasks(jobId));
    }

    public static AnalysisManager readFields(DataInput in) throws IOException {
        AnalysisManager analysisManager = new AnalysisManager();
        readAnalysisInfo(in, analysisManager.analysisJobInfoMap, true);
        readAnalysisInfo(in, analysisManager.analysisTaskInfoMap, false);
        readIdToTblStats(in, analysisManager.idToTblStats);
        return analysisManager;
    }

    private static void readAnalysisInfo(DataInput in, Map<Long, AnalysisInfo> map, boolean job) throws IOException {
        int size = in.readInt();
        for (int i = 0; i < size; i++) {
            // AnalysisInfo is compatible with AnalysisJobInfo and AnalysisTaskInfo.
            AnalysisInfo analysisInfo = AnalysisInfo.read(in);
            // Unfinished manual once job/tasks doesn't need to keep in memory anymore.
            if (needAbandon(analysisInfo)) {
                continue;
            }
            map.put(job ? analysisInfo.jobId : analysisInfo.taskId, analysisInfo);
        }
    }

    // Need to abandon the unfinished manual once jobs/tasks while loading image and replay journal.
    // Journal only store finished tasks and jobs.
    public static boolean needAbandon(AnalysisInfo analysisInfo) {
        if (analysisInfo == null) {
            return true;
        }
        if (analysisInfo.scheduleType == null || analysisInfo.jobType == null) {
            return true;
        }
        return (AnalysisState.PENDING.equals(analysisInfo.state) || AnalysisState.RUNNING.equals(analysisInfo.state))
                && ScheduleType.ONCE.equals(analysisInfo.scheduleType)
                && JobType.MANUAL.equals(analysisInfo.jobType);
    }

    private static void readIdToTblStats(DataInput in, Map<Long, TableStatsMeta> map) throws IOException {
        int size = in.readInt();
        for (int i = 0; i < size; i++) {
            TableStatsMeta tableStats = TableStatsMeta.read(in);
            map.put(tableStats.tblId, tableStats);
        }
    }

    @Override
    public void write(DataOutput out) throws IOException {
        synchronized (analysisJobInfoMap) {
            writeJobInfo(out, analysisJobInfoMap);
        }
        synchronized (analysisTaskInfoMap) {
            writeJobInfo(out, analysisTaskInfoMap);
        }
        writeTableStats(out);
    }

    private void writeJobInfo(DataOutput out, Map<Long, AnalysisInfo> infoMap) throws IOException {
        out.writeInt(infoMap.size());
        for (Entry<Long, AnalysisInfo> entry : infoMap.entrySet()) {
            entry.getValue().write(out);
        }
    }

    private void writeTableStats(DataOutput out) throws IOException {
        synchronized (idToTblStats) {
            out.writeInt(idToTblStats.size());
            for (Entry<Long, TableStatsMeta> entry : idToTblStats.entrySet()) {
                entry.getValue().write(out);
            }
        }
    }

    // For unit test use only.
    public void addToJobIdTasksMap(long jobId, Map<Long, BaseAnalysisTask> tasks) {
        analysisJobIdToTaskMap.put(jobId, tasks);
    }

    public TableStatsMeta findTableStatsStatus(long tblId) {
        return idToTblStats.get(tblId);
    }

    /**
     * The record of the table, created in the state of a table whose row count has never been collected when
     * it doesn't exist yet. A truncation, a whole table DROP STATS and a schema change remove the record, so
     * the rows which are loaded afterwards can only be turned into the row count of the table while the
     * record exists: the planner falls back to it exactly while the backends have not reported the row count
     * of the new tablets yet, which is the interval right after those operations.
     *
     * <p>Loads run this from the transaction visibility of the load, both on the master
     * ({@code DatabaseTransactionMgr.updateCatalogAfterVisible}) and while a follower replays the transaction
     * state, so the record exists on every frontend without a journal entry of its own.
     *
     * @return the existing or the created record, or null when the table cannot be resolved any more
     */
    private TableStatsMeta findOrCreateTableStats(InternalCatalog catalog, long dbId, long tableId) {
        TableStatsMeta tableStats = idToTblStats.get(tableId);
        if (tableStats != null) {
            return tableStats;
        }
        Optional<Database> dbOption = catalog.getDb(dbId);
        if (!dbOption.isPresent()) {
            return null;
        }
        Optional<Table> tableOption = dbOption.get().getTable(tableId);
        if (!tableOption.isPresent() || !(tableOption.get() instanceof OlapTable)) {
            return null;
        }
        return findOrCreateTableStats((OlapTable) tableOption.get());
    }

    private TableStatsMeta findOrCreateTableStats(OlapTable table) {
        TableStatsMeta tableStats = idToTblStats.get(table.getId());
        if (tableStats != null) {
            return tableStats;
        }
        TableStatsMeta created = new TableStatsMeta(table);
        // The insertion is published under the monitor {@link #writeTableStats} holds while it writes the
        // number of records and then the records themselves. A record which is inserted in between would be
        // written although the declared number excludes it, and the readers, which trust that number, would
        // take the extra record as the header of the next module of the image. The creation stays outside the
        // monitor: it only reads catalog metadata and must not be ordered with the catalog locks which the
        // image dump holds before it takes this monitor.
        synchronized (idToTblStats) {
            TableStatsMeta existing = idToTblStats.putIfAbsent(table.getId(), created);
            return existing == null ? created : existing;
        }
    }

    // Invoke this when load transaction finished.
    public void updateUpdatedRows(Map<Long, Map<Long, Long>> tabletRecords, long dbId, long txnId) {
        try {
            UpdateRowsEvent updateRowsEvent = new UpdateRowsEvent(tabletRecords, dbId);
            LOG.info("Update rows transactionId is {}", txnId);
            replayUpdateRowsRecord(updateRowsEvent);
        } catch (Throwable t) {
            LOG.warn("Failed to record update rows.", t);
        }
    }

    // Invoke this when load truncate table finished.
    public void updateUpdatedRows(Map<Long, Long> partitionToUpdateRows, long dbId, long tableId, long txnId) {
        try {
            UpdateRowsEvent updateRowsEvent = new UpdateRowsEvent(partitionToUpdateRows, dbId, tableId);
            replayUpdateRowsRecord(updateRowsEvent);
        } catch (Throwable t) {
            LOG.warn("Failed to record update rows.", t);
        }
    }

    public void updateRemovedRows(long tableId, long removedRows) {
        if (removedRows <= 0) {
            return;
        }
        TableStatsMeta statsStatus = idToTblStats.get(tableId);
        if (statsStatus != null) {
            statsStatus.updatedRows.addAndGet(-removedRows);
        }
    }

    // Invoke this for cloud version load.
    public void updateUpdatedRows(Map<Long, Long> updatedRows, long dbId) {
        updateUpdatedRows(updatedRows, dbId, Collections.emptyMap());
    }

    /**
     * Apply and journal the rows a cloud load reported.
     *
     * @param reportedPartitions the partitions each table's rows were loaded into, or an empty map when the
     *         caller has no partition information
     */
    public void updateUpdatedRows(Map<Long, Long> updatedRows, long dbId,
            Map<Long, List<Long>> reportedPartitions) {
        if (!Env.getCurrentEnv().isMaster() || Env.isCheckpointThread()) {
            return;
        }
        // The record of a table which has none is created while this event is applied, and the event is
        // journaled afterwards. A whole table DROP STATS removes the record and journals the deletion, so both
        // mutations have to be applied in the order their journal entries have: without the table lock the
        // deletion can be applied (and journaled) between the application of this event and its journal entry,
        // and a follower which replays "remove, then add" keeps a record which the master no longer has, which
        // makes the row count of the table differ between the master and its followers. The lock is the one
        // DROP STATS takes and the one finishTransaction holds while a local load recreates the record.
        List<Table> tableList = getTablesOnIdOrder(dbId, updatedRows.keySet());
        if (!MetaLockUtils.tryWriteLockTablesIfExist(tableList, 10, TimeUnit.SECONDS)) {
            LOG.warn("Failed to lock the tables {} of db {} to record the updated rows {}, the row counts stay "
                    + "unknown until the backends report them", updatedRows.keySet(), dbId, updatedRows);
            return;
        }
        try {
            // A report can arrive after the partitions it counted are gone: a stream load queues the report of
            // the rows it loaded (`send_stats_to_fe_async`) and can return before the frontend received it, and
            // a whole table TRUNCATE replaces the partitions while it keeps the id of the table. The rows of
            // such a report are the rows which were removed, so they are neither applied nor journaled: the
            // record which the next load recreates would otherwise report a table which holds 3 rows as if it
            // held 103 rows, until the backends report the new tablets.
            Map<Long, Long> recordedRows = new HashMap<>(updatedRows);
            recordedRows.keySet().removeIf(tableId -> !reportCountsCurrentPartitions(dbId, tableId,
                    reportedPartitions.getOrDefault(tableId, Collections.emptyList())));
            if (recordedRows.isEmpty()) {
                return;
            }
            UpdateRowsEvent updateRowsEvent = new UpdateRowsEvent(dbId, recordedRows);
            replayUpdateRowsRecord(updateRowsEvent);
            logUpdateRowsRecord(updateRowsEvent);
        } catch (Throwable t) {
            LOG.warn("Failed to record update rows.", t);
        } finally {
            MetaLockUtils.writeUnlockTables(tableList);
        }
    }

    /**
     * Whether the partitions which a cloud row count report counted still belong to the table.
     *
     * <p>A stream load queues the report of the rows it loaded and can return before the frontend received it,
     * so a report can arrive after the partitions it counted are gone: a whole table TRUNCATE replaces the
     * partitions of the table and keeps its id, so the rows of such a report are the rows the truncation
     * removed and must not be accumulated into the record which the next load recreates.
     */
    @VisibleForTesting
    static boolean reportCountsCurrentPartitions(OlapTable table, Collection<Long> reportedPartitionIds) {
        for (long partitionId : reportedPartitionIds) {
            if (table.getPartition(partitionId) == null) {
                return false;
            }
        }
        return true;
    }

    private static boolean reportCountsCurrentPartitions(long dbId, long tableId,
            Collection<Long> reportedPartitionIds) {
        if (reportedPartitionIds.isEmpty()) {
            return true;
        }
        return Env.getCurrentInternalCatalog().getDb(dbId)
                .flatMap(db -> db.getTable(tableId))
                .filter(table -> table instanceof OlapTable)
                .map(table -> reportCountsCurrentPartitions((OlapTable) table, reportedPartitionIds))
                .orElse(true);
    }

    private List<Table> getTablesOnIdOrder(long dbId, Collection<Long> tableIds) {
        Optional<Database> db = Env.getCurrentInternalCatalog().getDb(dbId);
        if (!db.isPresent()) {
            return Lists.newArrayList();
        }
        return db.get().getTablesOnIdOrderIfExist(Lists.newArrayList(tableIds));
    }

    // Set to true means new partition loaded data
    public void setNewPartitionLoaded(List<Long> tableIds) {
        if (tableIds == null || tableIds.isEmpty()) {
            return;
        }
        for (long tableId : tableIds) {
            TableStatsMeta statsStatus = idToTblStats.get(tableId);
            if (statsStatus != null) {
                statsStatus.partitionChanged.set(true);
            }
        }
        if (Config.isCloudMode() && Env.getCurrentEnv().isMaster() && !Env.isCheckpointThread()) {
            logNewPartitionLoadedEvent(new NewPartitionLoadedEvent(tableIds));
        }
    }

    public void updateTableStatsStatus(TableStatsMeta tableStats) {
        replayUpdateTableStatsStatus(tableStats);
        logCreateTableStats(tableStats);
    }

    public void replayUpdateTableStatsStatus(TableStatsMeta tableStats) {
        synchronized (idToTblStats) {
            idToTblStats.put(tableStats.tblId, tableStats);
        }
    }

    public void logCreateTableStats(TableStatsMeta tableStats) {
        Env.getCurrentEnv().getEditLog().logCreateTableStats(tableStats);
    }

    public void logUpdateRowsRecord(UpdateRowsEvent record) {
        Env.getCurrentEnv().getEditLog().logUpdateRowsRecord(record);
    }

    public void logNewPartitionLoadedEvent(NewPartitionLoadedEvent event) {
        Env.getCurrentEnv().getEditLog().logNewPartitionLoadedEvent(event);
    }

    public void replayUpdateRowsRecord(UpdateRowsEvent event) {
        // For older version compatible.
        InternalCatalog catalog = Env.getCurrentInternalCatalog();
        if (event.getRecords() != null) {
            for (Entry<Long, Long> record : event.getRecords().entrySet()) {
                TableStatsMeta statsStatus = findOrCreateTableStats(catalog, event.getDbId(), record.getKey());
                if (statsStatus != null) {
                    statsStatus.updatedRows.addAndGet(record.getValue());
                }
            }
            return;
        }

        // Record : TableId -> (TabletId -> update rows)
        if (event.getTabletRecords() != null) {
            for (Entry<Long, Map<Long, Long>> record : event.getTabletRecords().entrySet()) {
                Optional<Database> dbOption = catalog.getDb(event.getDbId());
                if (!dbOption.isPresent()) {
                    LOG.warn("Database {} does not exist.", event.getDbId());
                    continue;
                }
                Database database = dbOption.get();
                Optional<Table> tableOption = database.getTable(record.getKey());
                if (!tableOption.isPresent()) {
                    LOG.warn("Table {} does not exist in DB {}.", record.getKey(), event.getDbId());
                    continue;
                }
                Table table = tableOption.get();
                if (!(table instanceof OlapTable)) {
                    continue;
                }
                OlapTable olapTable = (OlapTable) table;
                olapTable.writeLock();
                try {
                    TableStatsMeta statsStatus = findOrCreateTableStats(olapTable);
                    short replicaNum = olapTable.getTableProperty().getReplicaAllocation().getTotalReplicaNum();
                    Map<Long, Long> tabletRows = record.getValue();
                    if (tabletRows == null || tabletRows.isEmpty()) {
                        LOG.info("Tablet row count map is empty");
                        continue;
                    }
                    long changelogIndexId = olapTable.hasChangelog()
                            ? olapTable.getChangelogIndexMeta().getIndexId() : -1;
                    long rowsForAllReplica = 0;
                    boolean enablePartitionAnalyze = StatisticsUtil.enablePartitionAnalyze();
                    Map<Long, Long> baseTabletRows = enablePartitionAnalyze ? new HashMap<>() : Collections.emptyMap();
                    for (Entry<Long, Long> entry : tabletRows.entrySet()) {
                        if (changelogIndexId > 0) {
                            TabletMeta tabletMeta = Env.getCurrentEnv().getTabletInvertedIndex()
                                    .getTabletMeta(entry.getKey());
                            // A partition can be force-dropped before the transaction becomes visible.
                            // Its changelog tablets must not be mistaken for base tablets after removal.
                            if (tabletMeta == null) {
                                continue;
                            }
                            Partition partition = olapTable.getPartition(tabletMeta.getPartitionId());
                            if (partition == null) {
                                continue;
                            }
                            if (tabletMeta.getIndexId() == changelogIndexId) {
                                short partitionReplicaNum = olapTable.getPartitionInfo()
                                        .getReplicaAllocation(tabletMeta.getPartitionId()).getTotalReplicaNum();
                                MaterializedIndex changelogIndex = partition.getIndex(changelogIndexId);
                                // Skip a delayed delta if the tablet no longer belongs to the current index.
                                if (changelogIndex == null || changelogIndex.getTablet(entry.getKey()) == null) {
                                    continue;
                                }
                                // Update the partition index that stream P/Q snapshots read. A periodic
                                // tablet report replaces this estimate with the retained row count, so
                                // TTL does not leave a lifetime accumulator behind. The transaction
                                // visibility path holds the table write lock, excluding tablet stats.
                                long deltaRows = entry.getValue() / partitionReplicaNum;
                                changelogIndex.addChangelogRowsFromPublish(partition.getVisibleVersion(), deltaRows);
                                continue;
                            }
                        }
                        rowsForAllReplica += entry.getValue();
                        if (enablePartitionAnalyze) {
                            // Partition accounting only matches base tablets. A changelog ID left in
                            // its pending map would force a scan of every partition under the table lock.
                            baseTabletRows.put(entry.getKey(), entry.getValue());
                        }
                        if (LOG.isDebugEnabled()) {
                            LOG.debug("Table id {}, tablet id {}, row count {}",
                                    record.getKey(), entry.getKey(), entry.getValue());
                        }
                    }
                    long tableUpdateRows = rowsForAllReplica / replicaNum;
                    LOG.info("Update rows for table {} is {}, replicaNum is {}, "
                            + "rows for all replica {}, tablets count {}",
                            olapTable.getName(), tableUpdateRows, replicaNum, rowsForAllReplica, tabletRows.size());
                    statsStatus.updatedRows.addAndGet(tableUpdateRows);
                    if (enablePartitionAnalyze) {
                        updatePartitionRows(olapTable, baseTabletRows, statsStatus, replicaNum);
                    }
                } finally {
                    olapTable.writeUnlock();
                }
            }
            return;
        }

        // Handle truncate table. A partition truncation is not a load: the rows it reports are the rows it
        // removed, so it must not create a record for a table which has none, and it can only be accumulated
        // into a record which was created by a load or an analyze. The row count is a signed net balance:
        // removals subtract from it so that the delta stays relative to the collected row count.
        if (event.getPartitionToUpdateRows() != null && event.getTableId() > 0) {
            Map<Long, Long> partRows = event.getPartitionToUpdateRows();
            long totalRows = partRows.values().stream().mapToLong(rows -> rows).sum();
            TableStatsMeta statsStatus = idToTblStats.get(event.getTableId());
            if (statsStatus != null) {
                statsStatus.updatedRows.addAndGet(-totalRows);
                if (StatisticsUtil.enablePartitionAnalyze()) {
                    for (Entry<Long, Long> entry : partRows.entrySet()) {
                        statsStatus.partitionUpdateRows.computeIfPresent(entry.getKey(),
                                (id, rows) -> rows -= entry.getValue());
                        statsStatus.partitionUpdateRows.putIfAbsent(entry.getKey(), -entry.getValue());
                    }
                }
            }
        }
    }

    protected void updatePartitionRows(OlapTable table, Map<Long, Long> originTabletToRows,
                                       TableStatsMeta tableStats, short replicaNum) {
        if (!table.isPartitionedTable()) {
            return;
        }
        List<Partition> partitions = table.getPartitions().stream().sorted(
                Comparator.comparing(Partition::getVisibleVersionTime).reversed()).collect(Collectors.toList());
        Map<Long, Long> tabletToRows = new HashMap<>(originTabletToRows);
        int tabletCount = tabletToRows.size();
        if (tableStats.partitionUpdateRows == null) {
            tableStats.partitionUpdateRows = new ConcurrentHashMap<>();
        }
        for (Partition p : partitions) {
            MaterializedIndex baseIndex = p.getBaseIndex();
            Iterator<Entry<Long, Long>> iterator = tabletToRows.entrySet().iterator();
            while (iterator.hasNext()) {
                Entry<Long, Long> entry = iterator.next();
                long tabletId = entry.getKey();
                Tablet tablet = baseIndex.getTablet(tabletId);
                if (tablet == null) {
                    continue;
                }
                long tabletRows = entry.getValue();
                tableStats.partitionUpdateRows.computeIfPresent(p.getId(),
                        (id, rows) -> rows += tabletRows / replicaNum);
                tableStats.partitionUpdateRows.putIfAbsent(p.getId(), tabletRows / replicaNum);
                iterator.remove();
                tabletCount--;
            }
            if (tabletCount <= 0) {
                break;
            }
        }
    }

    public void replayNewPartitionLoadedEvent(NewPartitionLoadedEvent event) {
        if (event == null || event.getTableIds() == null) {
            return;
        }
        for (long tableId : event.getTableIds()) {
            TableStatsMeta statsStatus = idToTblStats.get(tableId);
            if (statsStatus != null) {
                statsStatus.partitionChanged.set(true);
            }
        }
    }

    public void registerSysJob(AnalysisInfo jobInfo, Map<Long, BaseAnalysisTask> taskInfos) {
        recordAnalysisJob(jobInfo);
        analysisJobIdToTaskMap.put(jobInfo.jobId, taskInfos);
    }

    public void removeTableStats(long tableId) {
        synchronized (idToTblStats) {
            idToTblStats.remove(tableId);
        }
    }

    /**
     * Remove the statistics record of the table and journal the deletion, under the table write lock.
     *
     * <p>A load recreates the record of a table which has none while its transaction becomes visible: the
     * transaction is journaled as {@code VISIBLE} and the record is created by
     * {@code DatabaseTransactionMgr#updateCatalogAfterVisible} afterwards, both under the table write lock
     * which {@code finishTransaction} holds until that method returns. A deletion which is applied in
     * between is replayed by the followers after the creation (the journal order is "transaction, then
     * deletion") while the master applied it before the creation, so the master keeps the record the load
     * created and every follower, and every image built from a follower, ends up without it. Removing and
     * journaling the deletion under the same lock orders it either before the transaction was journaled or
     * after the record was created, which is the order the journal has as well, so all frontends agree.
     *
     * <p>The lock is deliberately held across the journal write: the record creation of a load which is
     * already past its own journal write must not slip in between the removal and its journal entry.
     */
    public void removeTableStatsAndLog(TableIf table) {
        if (!(table instanceof OlapTable)) {
            // Only a load into an OLAP table recreates the record of a table which has none, there is no
            // creation to be ordered with.
            removeTableStatsAndLog(table.getId());
            return;
        }
        table.writeLock();
        try {
            removeTableStatsAndLog(table.getId());
        } finally {
            table.writeUnlock();
        }
    }

    private void removeTableStatsAndLog(long tableId) {
        removeTableStats(tableId);
        Env.getCurrentEnv().getEditLog().logDeleteTableStats(new TableStatsDeletionLog(tableId));
    }

    public Set<Long> getIdToTblStatsKeys() {
        return new HashSet<>(idToTblStats.keySet());
    }

    public ColStatsMeta findColStatsMeta(long tblId, String indexName, String colName) {
        TableStatsMeta tableStats = findTableStatsStatus(tblId);
        if (tableStats == null) {
            return null;
        }
        return tableStats.findColumnStatsMeta(indexName, colName);
    }

    public AnalysisInfo findJobInfo(long id) {
        return analysisJobInfoMap.get(id);
    }

    public void constructJob(AnalysisInfo jobInfo, Collection<? extends BaseAnalysisTask> tasks) {
        AnalysisJob job = new AnalysisJob(jobInfo, tasks);
        idToAnalysisJob.put(jobInfo.jobId, job);
    }

    void removeJob(AnalysisInfo job) {
        idToAnalysisJob.remove(job.jobId);
        // A failed final flush deregisters before the wrapper reports FAILED. Keep the tasks
        // for updateTaskStatus unless history is gone. Sync jobs never register a task map.
        if (!analysisJobInfoMap.containsKey(job.jobId) && analysisJobIdToTaskMap.remove(job.jobId) != null) {
            job.clearCollectionTimes();
        }
    }

    /**
     * Only OlapTable and Hive HMSExternalTable can sample for now.
     * @param table Table to check
     * @return Return true if the given table can do sample analyze. False otherwise.
     */
    public boolean canSample(TableIf table) {
        if (table instanceof OlapTable) {
            return true;
        }
        // Additive: a flipped plain-hive table is a PluginDrivenExternalTable declaring SUPPORTS_SAMPLE_ANALYZE
        // per-table (iceberg/hudi-on-HMS and native iceberg/paimon do NOT declare it). Keeps the legacy
        // HMSExternalTable arm below live for the un-flipped path, like StatisticsUtil.supportAutoAnalyze.
        if (table instanceof PluginDrivenExternalTable
                && ((PluginDrivenExternalTable) table).supportsSampleAnalyze()) {
            return true;
        }
        return false;
    }


    public void updateHighPriorityColumn(Set<Slot> slotReferences) {
        updateColumn(slotReferences, highPriorityColumns);
    }

    public void updateMidPriorityColumn(Collection<Slot> slotReferences) {
        updateColumn(slotReferences, midPriorityColumns);
    }

    protected void updateColumn(Collection<Slot> slotReferences, Queue<QueryColumn> queue) {
        for (Slot s : slotReferences) {
            if (!(s instanceof SlotReference)) {
                return;
            }
            Optional<Column> optionalColumn = ((SlotReference) s).getOriginalColumn();
            Optional<TableIf> optionalTable = ((SlotReference) s).getOriginalTable();
            if (optionalColumn.isPresent() && optionalTable.isPresent()
                    && !StatisticsUtil.isUnsupportedType(optionalColumn.get().getType())) {
                TableIf table = optionalTable.get();
                DatabaseIf database = table.getDatabase();
                if (database != null) {
                    CatalogIf catalog = database.getCatalog();
                    if (catalog != null) {
                        queue.offer(new QueryColumn(catalog.getId(), database.getId(),
                                table.getId(), optionalColumn.get().getName()));
                        if (LOG.isDebugEnabled()) {
                            LOG.debug("Offer column " + table.getName() + "(" + table.getId() + ")."
                                    + optionalColumn.get().getName());
                        }
                    }
                }
            }
        }
    }

    public void mergeFollowerQueryColumns(Collection<TQueryColumn> highColumns,
            Collection<TQueryColumn> midColumns) {
        LOG.info("Received {} high columns and {} mid columns", highColumns.size(), midColumns.size());
        for (TQueryColumn c : highColumns) {
            if (!highPriorityColumns.offer(new QueryColumn(Long.parseLong(c.catalogId), Long.parseLong(c.dbId),
                    Long.parseLong(c.tblId), c.colName))) {
                break;
            }
        }
        for (TQueryColumn c : midColumns) {
            if (!midPriorityColumns.offer(new QueryColumn(Long.parseLong(c.catalogId), Long.parseLong(c.dbId),
                    Long.parseLong(c.tblId), c.colName))) {
                break;
            }
        }
    }
}
