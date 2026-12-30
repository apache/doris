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
import org.apache.doris.cloud.catalog.CloudEnv;
import org.apache.doris.cloud.proto.Cloud;
import org.apache.doris.cloud.qe.ComputeGroupException;
import org.apache.doris.cloud.rpc.MetaServiceProxy;
import org.apache.doris.common.AnalysisException;
import org.apache.doris.common.Config;
import org.apache.doris.common.DdlException;
import org.apache.doris.common.ErrorCode;
import org.apache.doris.common.ErrorReport;
import org.apache.doris.common.InternalErrorCode;
import org.apache.doris.common.Pair;
import org.apache.doris.common.UserException;
import org.apache.doris.common.io.Text;
import org.apache.doris.common.util.DatasourcePrintableMap;
import org.apache.doris.common.util.ExceptionDiagnosticUtils;
import org.apache.doris.common.util.TimeUtils;
import org.apache.doris.datasource.InternalCatalog;
import org.apache.doris.datasource.jdbc.client.JdbcClientException;
import org.apache.doris.job.base.AbstractJob;
import org.apache.doris.job.base.JobExecutionConfiguration;
import org.apache.doris.job.base.TimerDefinition;
import org.apache.doris.job.cdc.DataSourceConfigKeys;
import org.apache.doris.job.cdc.StreamingTaskStatus;
import org.apache.doris.job.cdc.request.CommitOffsetRequest;
import org.apache.doris.job.cdc.request.TaskFailureRequest;
import org.apache.doris.job.common.DataSourceType;
import org.apache.doris.job.common.FailureReason;
import org.apache.doris.job.common.IntervalUnit;
import org.apache.doris.job.common.JobStatus;
import org.apache.doris.job.common.JobType;
import org.apache.doris.job.common.TaskStatus;
import org.apache.doris.job.common.TaskType;
import org.apache.doris.job.exception.JobException;
import org.apache.doris.job.extensions.insert.InsertJob;
import org.apache.doris.job.extensions.insert.InsertTask;
import org.apache.doris.job.offset.Offset;
import org.apache.doris.job.offset.SourceOffsetProvider;
import org.apache.doris.job.offset.SourceOffsetProviderFactory;
import org.apache.doris.job.offset.jdbc.JdbcSourceOffsetProvider;
import org.apache.doris.job.util.StreamingJobUtils;
import org.apache.doris.load.loadv2.LoadJob;
import org.apache.doris.load.loadv2.LoadStatistic;
import org.apache.doris.metric.MetricRepo;
import org.apache.doris.mysql.privilege.PrivPredicate;
import org.apache.doris.nereids.StatementContext;
import org.apache.doris.nereids.analyzer.UnboundTVFRelation;
import org.apache.doris.nereids.parser.LogicalPlanBuilder;
import org.apache.doris.nereids.parser.NereidsParser;
import org.apache.doris.nereids.trees.plans.commands.AlterJobCommand;
import org.apache.doris.nereids.trees.plans.commands.CreateTableCommand;
import org.apache.doris.nereids.trees.plans.commands.LoadCommand;
import org.apache.doris.nereids.trees.plans.commands.NeedAuditEncryption;
import org.apache.doris.nereids.trees.plans.commands.info.BaseViewInfo;
import org.apache.doris.nereids.trees.plans.commands.insert.InsertIntoTableCommand;
import org.apache.doris.nereids.trees.plans.commands.insert.InsertUtils;
import org.apache.doris.nereids.trees.plans.logical.LogicalPlan;
import org.apache.doris.nereids.trees.plans.logical.UnboundLogicalSink;
import org.apache.doris.persist.gson.GsonPostProcessable;
import org.apache.doris.persist.gson.GsonUtils;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.qe.SessionVariable;
import org.apache.doris.qe.ShowResultSetMetaData;
import org.apache.doris.qe.SqlModeHelper;
import org.apache.doris.qe.VariableMgr;
import org.apache.doris.rpc.RpcException;
import org.apache.doris.service.FrontendOptions;
import org.apache.doris.system.Backend;
import org.apache.doris.tablefunction.CdcStreamTableValuedFunction;
import org.apache.doris.tablefunction.S3TableValuedFunction;
import org.apache.doris.thrift.TCell;
import org.apache.doris.thrift.TRow;
import org.apache.doris.transaction.TransactionException;
import org.apache.doris.transaction.TransactionState;
import org.apache.doris.transaction.TxnStateChangeCallback;

import com.google.common.base.Preconditions;
import com.google.gson.Gson;
import com.google.gson.JsonObject;
import com.google.gson.annotations.SerializedName;
import lombok.Getter;
import lombok.Setter;
import lombok.extern.log4j.Log4j2;
import org.apache.commons.collections4.CollectionUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.logging.log4j.Level;

import java.io.DataOutput;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.ReentrantReadWriteLock;

@Log4j2
public class StreamingInsertJob extends AbstractJob<StreamingJobSchedulerTask, Map<Object, Object>> implements
        TxnStateChangeCallback, GsonPostProcessable {
    public static final String JOB_FILE_CATALOG = "streaming_job";
    private static final Gson ERROR_MSG_GSON = GsonUtils.GSON.newBuilder().disableHtmlEscaping().create();
    private static final String MASKED_SQL_FALLBACK = "/* masked statement unavailable */";
    private long dbId;
    // Streaming job statistics, all persisted in txn attachment
    // when checkpoint image replay need Serialized
    @Getter
    @SerializedName("jstc")
    private StreamingJobStatistic jobStatistic = new StreamingJobStatistic();
    // Non-txn persisted statistics, used for streaming multi task
    @Getter
    @Setter
    @SerializedName("ntjs")
    private StreamingJobStatistic nonTxnJobStatistic = new StreamingJobStatistic();
    @Getter
    @Setter
    @SerializedName("fr")
    protected volatile FailureReason failureReason;
    @Getter
    @Setter
    protected long latestAutoResumeTimestamp;
    @Getter
    @Setter
    protected long autoResumeCount;
    @Getter
    @SerializedName("props")
    private volatile Map<String, String> properties;
    private StreamingJobProperties jobProperties;
    // Soft cap on produced-but-unconsumed splits buffered on FE; checked before each round,
    // so the actual backlog may overshoot by up to one fetch batch.
    private static final int MAX_PENDING_SPLITS = 512;
    @Getter
    @SerializedName("tvf")
    private String tvfType;
    private Map<String, String> originTvfProps;
    @Getter
    volatile AbstractStreamingTask runningStreamTask;
    SourceOffsetProvider offsetProvider;
    @Getter
    @Setter
    @SerializedName("opp")
    // The value to be persisted in offsetProvider
    private String offsetProviderPersist;
    private transient long lastOffsetPersistTimeMs;
    @Setter
    @Getter
    private long lastScheduleTaskTimestamp = -1L;
    private InsertIntoTableCommand baseCommand;
    private ReentrantReadWriteLock lock = new ReentrantReadWriteLock(true);
    private ConcurrentLinkedQueue<AbstractStreamingTask> streamInsertTaskQueue = new ConcurrentLinkedQueue<>();
    @Setter
    @Getter
    private String jobRuntimeMsg = "";

    @Getter
    @SerializedName("tdb")
    private String targetDb;
    @Getter
    @SerializedName("ds")
    private DataSourceType dataSourceType;
    @Getter
    @SerializedName("sprops")
    private Map<String, String> sourceProperties;
    @Getter
    @SerializedName("tprops")
    private Map<String, String> targetProperties;
    // Converted form of sourceProperties; must be refreshed whenever sourceProperties changes.
    private transient Map<String, String> convertedSourceProperties;

    @Getter
    @SerializedName("ccn")
    private volatile String cloudCluster;

    /** Source tables this job syncs. */
    @Getter
    @SerializedName("st")
    private List<String> syncTables;

    // Incremental(binlog) phase: bound BE for reader reuse; <=0 = unbound (replay-safe default).
    @Getter
    @SerializedName("bbe")
    private volatile long boundBackendId;

    // previous task ended abnormally (or FE restarted), next dispatch must rebuild the cdc reader
    @Getter
    @Setter
    private transient volatile boolean needRebuildReader = true;

    // Manual acceptance lasts until a task succeeds; restarting FE requires acceptance again.
    @Getter
    private transient volatile boolean tolerateSchemaChange;

    // The sampling window starts at the beginning of the sampling window.
    // If the error rate exceeds `max_filter_ratio` within the window, the sampling fails.
    @Setter
    private long sampleStartTime;
    private long sampleWindowMs;
    private long sampleWindowScannedRows;
    private long sampleWindowFilteredRows;

    protected StreamingInsertJob() {
        // for testing and gson deserialization
    }

    public StreamingInsertJob(String jobName,
            JobStatus jobStatus,
            String dbName,
            String comment,
            UserIdentity createUser,
            JobExecutionConfiguration jobConfig,
            Long createTimeMs,
            String executeSql,
            Map<String, String> properties) {
        super(Env.getCurrentEnv().getNextId(), jobName, jobStatus, dbName, comment, createUser,
                jobConfig, createTimeMs, executeSql);
        this.properties = properties;
        initInsertJob();
    }

    // for streaming job from...to database
    public StreamingInsertJob(String jobName,
            JobStatus jobStatus,
            String dbName,
            String comment,
            UserIdentity createUser,
            JobExecutionConfiguration jobConfig,
            Long createTimeMs,
            String executeSql,
            Map<String, String> properties,
            String targetDb,
            DataSourceType dataSourceType,
            Map<String, String> sourceProperties,
            Map<String, String> targetProperties) {
        super(Env.getCurrentEnv().getNextId(), jobName, jobStatus, dbName, comment, createUser,
                jobConfig, createTimeMs, executeSql);
        this.properties = properties;
        this.targetDb = targetDb;
        this.dataSourceType = dataSourceType;
        this.sourceProperties = sourceProperties;
        this.targetProperties = targetProperties;
        initSourceJob();
    }

    /**
     * Initialize a multi-table job from an external database source to Doris.
     * 1. get source connection info from sourceProperties
     * 2. fetch the source table list
     * 3. create doris table if not exists
     * 4. check whether need full data sync
     * 5. need => fetch split and write to system table
     */
    private void initSourceJob() {
        try {
            init();
            checkRequiredSourceProperties();
            StreamingJobUtils.checkCdcDriverPrivilege(ConnectContext.get(),
                    sourceProperties.get(DataSourceConfigKeys.DRIVER_URL));
            DataSourceConfigValidator.validateSourceBeforeTableCreation(
                    dataSourceType, sourceProperties);
            List<String> createTbls = createTableIfNotExists();
            this.syncTables = createTbls;
            if (sourceProperties.get(DataSourceConfigKeys.INCLUDE_TABLES) == null) {
                // cdc need the final includeTables
                String includeTables = String.join(",", createTbls);
                sourceProperties.put(DataSourceConfigKeys.INCLUDE_TABLES, includeTables);
            }
            StreamingJobUtils.resolveAndValidateSource(
                    dataSourceType, sourceProperties, String.valueOf(getJobId()), createTbls);
            this.offsetProvider = createOffsetProvider(getConvertedSourceProperties());
            this.offsetProvider.initOnCreate(this.syncTables);
        } catch (Exception ex) {
            JdbcClientException diagnostic = JdbcClientException.diagnostic(ex,
                    "init streaming job for " + dataSourceType + " failed",
                    sourceProperties.get(DataSourceConfigKeys.PASSWORD),
                    sourceProperties.get(DataSourceConfigKeys.JDBC_URL));
            ExceptionDiagnosticUtils.log(log, Level.WARN, "init streaming job for {} failed",
                    dataSourceType, diagnostic);
            throw new RuntimeException(diagnostic.getMessage(), diagnostic);
        }
    }

    private void checkRequiredSourceProperties() {
        Preconditions.checkArgument(sourceProperties.get(DataSourceConfigKeys.JDBC_URL) != null,
                "The 'jdbc_url' property is required.");
        Preconditions.checkArgument(sourceProperties.get(DataSourceConfigKeys.DRIVER_URL) != null,
                "The 'driver_url' property is required.");
        Preconditions.checkArgument(sourceProperties.get(DataSourceConfigKeys.DRIVER_CLASS) != null,
                "The 'driver_class' property is required.");
        Preconditions.checkArgument(sourceProperties.get(DataSourceConfigKeys.USER) != null,
                "The 'user' property is required.");
        Preconditions.checkArgument(sourceProperties.get(DataSourceConfigKeys.PASSWORD) != null,
                "The 'password' property is required.");
        Preconditions.checkArgument(sourceProperties.get(DataSourceConfigKeys.DATABASE) != null,
                "The 'database' property is required.");
        if (!sourceProperties.containsKey(DataSourceConfigKeys.OFFSET)) {
            sourceProperties.put(DataSourceConfigKeys.OFFSET, DataSourceConfigKeys.OFFSET_LATEST);
        }
        // from-to is at-least-once; default-skip in-snapshot backfill.
        sourceProperties.putIfAbsent(DataSourceConfigKeys.SKIP_SNAPSHOT_BACKFILL, "true");
    }

    private List<String> createTableIfNotExists() throws Exception {
        List<String> syncTbls = new ArrayList<>();
        Map<String, String> effectiveSourceProperties = buildConvertedSourceProperties(sourceProperties);
        // Key: source table name; Value: CREATE TABLE command, or empty if the target already exists.
        // The source and target table names differ when "table.<src>.target_table" is configured.
        LinkedHashMap<String, Optional<CreateTableCommand>> createTblCmds =
                StreamingJobUtils.generateCreateTableCmds(targetDb,
                        dataSourceType, effectiveSourceProperties, targetProperties);
        for (Map.Entry<String, Optional<CreateTableCommand>> entry : createTblCmds.entrySet()) {
            String srcTable = entry.getKey();
            if (entry.getValue().isPresent()) {
                entry.getValue().get().run(ConnectContext.get(), null);
            }
            // Use the upstream table name so CDC monitors the correct source table.
            syncTbls.add(srcTable);
        }
        return syncTbls;
    }

    private void init() {
        try {
            this.jobProperties = new StreamingJobProperties(properties);
            jobProperties.validate();
            resolveCloudCluster();
            // build time definition
            JobExecutionConfiguration execConfig = getJobConfig();
            TimerDefinition timerDefinition = new TimerDefinition();
            timerDefinition.setIntervalUnit(IntervalUnit.SECOND);
            timerDefinition.setStartTimeMs(execConfig.getTimerDefinition().getStartTimeMs());
            execConfig.setTimerDefinition(timerDefinition);
            recomputeDerivedFields();
        } catch (AnalysisException ae) {
            log.warn("parse streaming insert job failed, props: {}", properties, ae);
            throw new RuntimeException(ae.getMessage());
        }
    }

    private void recomputeDerivedFields() {
        if (jobProperties == null) {
            return;
        }
        long maxIntervalSec = jobProperties.getMaxIntervalSecond();
        this.sampleWindowMs = maxIntervalSec * 10 * 1000;
        JobExecutionConfiguration execConfig = getJobConfig();
        if (execConfig != null && execConfig.getTimerDefinition() != null) {
            execConfig.getTimerDefinition().setInterval(maxIntervalSec);
        }
        this.sampleStartTime = System.currentTimeMillis();
        this.sampleWindowScannedRows = 0L;
        this.sampleWindowFilteredRows = 0L;
    }

    private void resolveCloudCluster() throws AnalysisException {
        String requested = validateComputeGroupProperty(properties);
        if (requested != null) {
            this.cloudCluster = requested;
            return;
        }
        if (!Config.isCloudMode()) {
            return;
        }
        if (ConnectContext.get() == null) {
            throw new AnalysisException("compute_group must be specified when no active session is available");
        }
        String sessionCluster;
        try {
            sessionCluster = ConnectContext.get().getCloudCluster();
        } catch (ComputeGroupException e) {
            throw new AnalysisException("failed to resolve compute_group: " + e.getMessage());
        }
        if (StringUtils.isBlank(sessionCluster)) {
            throw new AnalysisException("compute_group is required in cloud mode; "
                    + "specify compute_group explicitly or bind a default cluster with USAGE");
        }
        try {
            ((CloudEnv) Env.getCurrentEnv()).checkCloudClusterPriv(sessionCluster);
        } catch (DdlException e) {
            throw new AnalysisException(e.getMessage());
        }
        this.cloudCluster = sessionCluster;
    }

    // returns the validated compute_group value, or null when the property is absent.
    // throws if the key is present but blank, non-cloud mode, or the user lacks USAGE on the cluster.
    private String validateComputeGroupProperty(Map<String, String> props) throws AnalysisException {
        if (props == null || !props.containsKey(StreamingJobProperties.COMPUTE_GROUP_PROPERTY)) {
            return null;
        }
        String value = props.get(StreamingJobProperties.COMPUTE_GROUP_PROPERTY);
        if (StringUtils.isBlank(value)) {
            throw new AnalysisException("compute_group cannot be empty");
        }
        if (!Config.isCloudMode()) {
            throw new AnalysisException("compute_group is only supported in cloud mode");
        }
        try {
            ((CloudEnv) Env.getCurrentEnv()).checkCloudClusterPriv(value);
        } catch (DdlException e) {
            throw new AnalysisException(e.getMessage());
        }
        return value;
    }

    public boolean isTvfJob() {
        return tvfType != null;
    }

    private SourceOffsetProvider createOffsetProvider(Map<String, String> jdbcSourceProps) {
        SourceOffsetProvider provider;
        if (isTvfJob()) {
            provider = SourceOffsetProviderFactory.createSourceOffsetProvider(tvfType, jobProperties);
        } else {
            provider = new JdbcSourceOffsetProvider(getJobId(), dataSourceType, jdbcSourceProps);
        }
        provider.setCloudCluster(this.cloudCluster);
        provider.setBoundBackendId(boundBackendId);
        return provider;
    }

    private void initInsertJob() {
        try {
            init();
            ConnectContext ctx = ConnectContext.get();
            UnboundTVFRelation currentTvf = getCurrentTvf();
            this.tvfType = currentTvf.getFunctionName();
            this.originTvfProps = currentTvf.getProperties().getMap();
            if (CdcStreamTableValuedFunction.NAME.equalsIgnoreCase(tvfType)) {
                StreamingJobUtils.checkCdcDriverPrivilege(ctx, originTvfProps.get(DataSourceConfigKeys.DRIVER_URL));
            }
            this.offsetProvider = createOffsetProvider(sourceProperties);
            this.offsetProvider.ensureInitialized(getJobId(), originTvfProps);
            // cdc_stream TVF has TABLE; S3 TVF doesn't, so syncTables stays null there.
            String tvfTable = originTvfProps.get(DataSourceConfigKeys.TABLE);
            this.syncTables = tvfTable == null ? null : Collections.singletonList(tvfTable);
            // Validate source-side resources (e.g. PG slot/publication ownership) once at job
            // creation so conflicts fail fast. No-op for standalone cdc_stream TVF (no job).
            StreamingJobUtils.validateTvfSource(tvfType, originTvfProps, String.valueOf(getJobId()));
            this.offsetProvider.initOnCreate(this.syncTables);
            // validate offset props, only for s3 cause s3 tvf no offset prop
            if (jobProperties.getOffsetProperty() != null
                    && S3TableValuedFunction.NAME.equalsIgnoreCase(tvfType)) {
                Offset offset = validateOffset(jobProperties.getOffsetProperty());
                this.offsetProvider.updateOffset(offset);
                this.offsetProviderPersist = offsetProvider.getPersistInfo();
            }
        } catch (Exception ex) {
            log.warn("init streaming insert job {} failed, sql: {}", getJobName(), maskedExecuteSqlForLog(), ex);
            throw new RuntimeException(ex.getMessage());
        }
    }

    private void readLock() {
        lock.readLock().lock();
    }

    private void readUnlock() {
        lock.readLock().unlock();
    }

    private void writeLock() {
        lock.writeLock().lock();
    }

    private void writeUnlock() {
        if (lock.writeLock().isHeldByCurrentThread()) {
            lock.writeLock().unlock();
        }
    }

    private UnboundTVFRelation getCurrentTvf() {
        initLogicalPlan(false);
        List<UnboundTVFRelation> allTVFRelation = baseCommand.getAllTVFRelation();
        Preconditions.checkArgument(allTVFRelation.size() == 1, "Only support one source in insert streaming job");
        UnboundTVFRelation unboundTVFRelation = allTVFRelation.get(0);
        return unboundTVFRelation;
    }

    private void makeConnectContext() {
        ConnectContext ctx = InsertTask.makeConnectContext(getCreateUser(), getCurrentDbName());
        StatementContext statementContext = new StatementContext();
        ctx.setStatementContext(statementContext);
    }

    public void initLogicalPlan(boolean regen) {
        if (regen || baseCommand == null) {
            this.baseCommand = null;
            ConnectContext previousContext = ConnectContext.get();
            try {
                makeConnectContext();
                long sqlMode = getSqlMode();
                LogicalPlan logicalPlan = SqlModeHelper.withSqlMode(sqlMode,
                        () -> new NereidsParser().parseSingle(getExecuteSql()));
                this.baseCommand = (InsertIntoTableCommand) logicalPlan;
            } catch (AnalysisException e) {
                throw new IllegalStateException("Invalid streaming job session variables", e);
            } finally {
                // Subsequent privilege checks must retain the caller's identity and session roles.
                ConnectContext.remove();
                if (previousContext != null) {
                    previousContext.setThreadLocalInfo();
                }
            }
        }
    }

    /**
     * Validate the offset format for ALTER JOB, delegating to the provider.
     */
    public void validateAlterOffset(String offset) throws AnalysisException {
        try {
            if (isTvfJob()) {
                offsetProvider.ensureInitialized(getJobId(), getOriginTvfProps());
            }
            offsetProvider.validateAlterOffset(offset);
        } catch (Exception ex) {
            throw new AnalysisException(ex.getMessage());
        }
    }

    /**
     * Check whether Offset can be serialized into the corresponding data source
     * */
    public Offset validateOffset(String offsetStr) throws AnalysisException {
        Offset offset;
        try {
            offset = offsetProvider.deserializeOffsetProperty(offsetStr);
        } catch (Exception ex) {
            log.info("initialize offset failed, offset: {}", offsetStr, ex);
            throw new AnalysisException("Failed to initialize offset, " + ex.getMessage());
        }
        if (offset == null || !offset.isValidOffset()) {
            throw new AnalysisException("Invalid format for offset: " + offsetStr);
        }
        return offset;
    }

    public void alterJob(AlterJobCommand alterJobCommand) throws AnalysisException, JobException {
        writeLock();
        try {
            if (!JobStatus.PAUSED.equals(getJobStatus())) {
                throw new AnalysisException("Only PAUSED job can be altered");
            }
            List<String> logParts = new ArrayList<>();

            validateComputeGroupProperty(alterJobCommand.getProperties());
            List<String> updatedTables = alterJobCommand.getIncludeTables();

            // Prepare the merged source properties before mutating the job.
            Map<String, String> mergedSourceProperties = null;
            Map<String, String> newConvertedSourceProperties = null;
            if (!alterJobCommand.getSourceProperties().isEmpty()) {
                mergedSourceProperties = new HashMap<>(this.sourceProperties);
                mergedSourceProperties.putAll(alterJobCommand.getSourceProperties());
                validateAlterSourceProperties(alterJobCommand, mergedSourceProperties);
                newConvertedSourceProperties = buildConvertedSourceProperties(mergedSourceProperties);
            }
            Map<String, String> mergedTargetProperties = targetProperties;
            if (!alterJobCommand.getTargetProperties().isEmpty()) {
                mergedTargetProperties = new HashMap<>(targetProperties);
                mergedTargetProperties.putAll(alterJobCommand.getTargetProperties());
            }
            alterIncludeTables(updatedTables, newConvertedSourceProperties);

            // update sql
            if (StringUtils.isNotEmpty(alterJobCommand.getSql())) {
                setExecuteSql(alterJobCommand.getSql());
                initLogicalPlan(true);
                // refresh cached TVF props so fetchMeta and createStreamingInsertTask
                // pick up the new credentials (e.g. aksk) from the updated SQL
                this.originTvfProps = getCurrentTvf().getProperties().getMap();
                String encryptedSql = generateEncryptedSql();
                logParts.add("sql: " + encryptedSql);
            }

            // update properties
            if (!alterJobCommand.getProperties().isEmpty()) {
                String offsetProperty = alterJobCommand.getProperties().get(StreamingJobProperties.OFFSET_PROPERTY);
                if (StringUtils.isNotEmpty(offsetProperty)) {
                    Offset offset = validateOffset(offsetProperty);
                    if (Config.isCloudMode() && isTvfJob()) {
                        resetCloudProgress(offset);
                    }
                    offsetProvider.updateOffset(offset);
                    offsetProvider.resetLag();
                    String persistInfo = offsetProvider.getPersistInfo();
                    // A paused provider may not have restored its schema from the image yet.
                    this.offsetProviderPersist = offsetProvider.mergePersistInfo(offsetProviderPersist, persistInfo);
                    log.info("Alter streaming job {} offset to {}", getJobId(), offsetProperty);
                }
                modifyPropertiesInternal(alterJobCommand.getProperties());
                logParts.add("properties: " + alterJobCommand.getProperties());
            }

            // update source properties
            if (mergedSourceProperties != null) {
                this.sourceProperties = mergedSourceProperties;
                this.convertedSourceProperties = newConvertedSourceProperties;
                logParts.add("source properties: " + maskedForLog(alterJobCommand.getSourceProperties()));
            }

            // update target properties
            if (!alterJobCommand.getTargetProperties().isEmpty()) {
                this.targetProperties = mergedTargetProperties;
                logParts.add("target properties: " + maskedForLog(alterJobCommand.getTargetProperties()));
            }
            log.info("Alter streaming job {}, {}", getJobId(), String.join(", ", logParts));
            logUpdateOperation();
        } finally {
            writeUnlock();
        }
    }

    public void prepareIncludeTables(AlterJobCommand command) throws AnalysisException, JobException {
        List<String> updatedTables = command.getIncludeTables();
        if (updatedTables == null) {
            return;
        }
        List<String> addedTables;
        Map<String, String> source;
        Map<String, String> target;
        writeLock();
        try {
            if (new HashSet<>(updatedTables).equals(new HashSet<>(syncTables))) {
                return;
            }
            if (!JobStatus.PAUSED.equals(getJobStatus())) {
                throw new AnalysisException("Only PAUSED job can be altered");
            }
            if (command.getProperties().containsKey(StreamingJobProperties.OFFSET_PROPERTY)) {
                throw new AnalysisException("Cannot alter include_tables and offset together");
            }
            validateComputeGroupProperty(command.getProperties());
            addedTables = new ArrayList<>(updatedTables);
            addedTables.removeAll(syncTables);
            source = new HashMap<>(sourceProperties);
            source.putAll(command.getSourceProperties());
            validateAlterSourceProperties(command, source);
            target = new HashMap<>(targetProperties);
            target.putAll(command.getTargetProperties());
            // Reject invalid changes before creating targets or expanding the publication.
            offsetProvider.restoreFromPersistInfo(offsetProviderPersist);
            offsetProvider.validateAlterIncludeTables(updatedTables);
        } finally {
            writeUnlock();
        }
        source = buildConvertedSourceProperties(source);
        try {
            // Prepare resources before entering JobManager's global write lock.
            StreamingJobUtils.validateAndCreateTables(targetDb, dataSourceType,
                    source, target, updatedTables, addedTables);
            if (dataSourceType == DataSourceType.POSTGRES) {
                PostgresResourceValidator.ensurePublicationCoversTables(
                        source, String.valueOf(getJobId()), updatedTables);
            }
        } catch (Exception e) {
            throw new JobException("Failed to prepare include_tables change: " + e.getMessage(), e);
        }
    }

    private void alterIncludeTables(List<String> updatedTables,
            Map<String, String> newConvertedSourceProperties) throws JobException {
        if (updatedTables == null || new HashSet<>(updatedTables).equals(new HashSet<>(syncTables))) {
            return;
        }
        // A paused job may not have restored its committed progress after an FE restart.
        // Restore metadata here; RESUME reloads split queues outside JobManager's lock.
        offsetProvider.restoreFromPersistInfo(offsetProviderPersist);
        offsetProvider.validateAlterIncludeTables(updatedTables);
        List<String> addedTables = new ArrayList<>(updatedTables);
        addedTables.removeAll(syncTables);

        offsetProvider.applyIncludeTablesChange(updatedTables, addedTables);
        offsetProvider.ensureInitialized(getJobId(), newConvertedSourceProperties);
        syncTables = updatedTables;
        offsetProviderPersist = offsetProvider.getPersistInfo();
        needRebuildReader = true;
    }

    private void validateAlterSourceProperties(AlterJobCommand command, Map<String, String> mergedSourceProperties) {
        if (command.getSourceProperties().containsKey(DataSourceConfigKeys.SERVER_ID)
                || command.getSourceProperties().containsKey(DataSourceConfigKeys.SNAPSHOT_PARALLELISM)) {
            DataSourceConfigValidator.validateServerIdConfig(mergedSourceProperties);
        }
    }

    @Override
    public void updateJobStatus(JobStatus status) throws JobException {
        lock.writeLock().lock();
        try {
            if (isFinalStatus() && !getJobStatus().equals(status)) {
                throw new JobException("Can't update final job status " + getJobStatus() + " to " + status);
            }
            prepareSchemaChangeResume(status);
            super.updateJobStatus(status);
            if (JobStatus.PAUSED.equals(getJobStatus())) {
                clearRunningStreamTask(status);
            }
            if (isFinalStatus()) {
                closeOffsetProvider();
                Env.getCurrentGlobalTransactionMgr().getCallbackFactory().removeCallback(getJobId());
            }
            log.info("Streaming insert job {} update status to {}", getJobId(), getJobStatus());
        } finally {
            lock.writeLock().unlock();
        }
    }

    private void prepareSchemaChangeResume(JobStatus status) {
        if (isTvfJob()) {
            return;
        }
        // Schema-change failures cannot auto-resume, so this transition confirms user acceptance.
        // Called under the job write lock, before publishing PENDING to the scheduler.
        if (JobStatus.PAUSED.equals(getJobStatus()) && JobStatus.PENDING.equals(status)
                && failureReason != null && failureReason.isUnsupportedSchemaChange()) {
            tolerateSchemaChange = true;
        }
    }

    /**
     * Move the job to {@code newStatus} only if it is still in {@code expectedStatus}.
     *
     * <p>{@link #createStreamingTask()} hands the task to {@code StreamingTaskScheduler} before the
     * caller has marked the job RUNNING, so that scheduler thread may already have failed the task
     * and paused the job. Writing RUNNING unconditionally would drop that PAUSED, and the job would
     * then sit in RUNNING with a canceled task forever: handleRunningState() never creates a task
     * for a TVF source, and the auto resume handler only runs while PAUSED.
     *
     * @return true when the status was updated, false when another thread already moved the job
     */
    public boolean updateJobStatusIfCurrent(JobStatus expectedStatus, JobStatus newStatus) throws JobException {
        lock.writeLock().lock();
        try {
            if (!expectedStatus.equals(getJobStatus())) {
                return false;
            }
            updateJobStatus(newStatus);
            return true;
        } finally {
            lock.writeLock().unlock();
        }
    }

    public boolean tryFinishJob() throws JobException {
        lock.writeLock().lock();
        try {
            if (!isActive()) {
                return false;
            }
            if (runningStreamTask != null && TaskStatus.PENDING.equals(runningStreamTask.getStatus())) {
                // Cancel the waiting task when a metadata scan detects the end of the source.
                cancelAllTasks(false);
            }
            resetFailureInfo(null);
            updateJobStatus(JobStatus.FINISHED);
            logUpdateOperation();
            return true;
        } finally {
            lock.writeLock().unlock();
        }
    }

    boolean tryPauseJob(FailureReason reason) throws JobException {
        lock.writeLock().lock();
        try {
            if (!isActive()
                    || (getFailureReason() != null
                    && InternalErrorCode.MANUAL_PAUSE_ERR.equals(getFailureReason().getCode()))) {
                return false;
            }
            updateJobStatus(JobStatus.PAUSED);
            setFailureReason(reason);
            return true;
        } finally {
            lock.writeLock().unlock();
        }
    }

    public void resetFailureInfo(FailureReason reason) {
        this.setFailureReason(reason);
        // Currently, only delayMsg is present here, which needs to be cleared when the status changes.
        this.setJobRuntimeMsg("");
        // Clearing the failure (reason == null) means either a task just succeeded
        // or the user is RESUME-ing the job — in both cases, the retry budget should
        // be restored so exponential backoff starts fresh, aligning with the
        // semantics of a fresh job's first failure.
        if (reason == null) {
            this.setAutoResumeCount(0);
            this.setLatestAutoResumeTimestamp(0);
        }
    }

    public long getMaxAutoResumeCount() {
        return Config.streaming_job_max_auto_resume_count;
    }

    @Override
    public void cancelAllTasks(boolean needWaitCancelComplete) throws JobException {
        lock.writeLock().lock();
        try {
            if (runningStreamTask == null) {
                return;
            }
            // Check status before cancel: if the task was still active (RUNNING or PENDING),
            // count it as canceled. If already in a terminal state (e.g. FAILED), it was
            // already counted by onStreamTaskFail(), so skip to avoid double-counting.
            boolean wasActive = TaskStatus.RUNNING.equals(runningStreamTask.getStatus())
                    || TaskStatus.PENDING.equals(runningStreamTask.getStatus());
            runningStreamTask.cancel(needWaitCancelComplete);
            if (wasActive) {
                canceledTaskCount.incrementAndGet();
            }
        } finally {
            lock.writeLock().unlock();
        }
    }

    @Override
    public JobType getJobType() {
        return JobType.INSERT;
    }

    @Override
    protected void checkJobParamsInternal() {
    }

    @Override
    public boolean isReadyForScheduling(Map<Object, Object> taskContext) {
        return CollectionUtils.isEmpty(getRunningTasks()) && !isFinalStatus();
    }

    @Override
    public boolean isJobRunning() {
        return !isFinalStatus();
    }

    private boolean isFinalStatus() {
        return getJobStatus().equals(JobStatus.STOPPED) || getJobStatus().equals(JobStatus.FINISHED);
    }

    @Override
    public List<StreamingJobSchedulerTask> createTasks(TaskType taskType, Map<Object, Object> taskContext) {
        List<StreamingJobSchedulerTask> newTasks = new ArrayList<>();
        StreamingJobSchedulerTask streamingJobSchedulerTask = new StreamingJobSchedulerTask(this);
        newTasks.add(streamingJobSchedulerTask);
        super.initTasks(newTasks, taskType);
        return newTasks;
    }

    protected AbstractStreamingTask createStreamingTask() throws JobException {
        if (isTvfJob()) {
            this.runningStreamTask = createStreamingInsertTask();
        } else {
            this.runningStreamTask = createStreamingMultiTblTask();
        }
        // Set PENDING before registering, else the scheduler thread may set RUNNING first and we clobber it.
        this.runningStreamTask.setStatus(TaskStatus.PENDING);
        Env.getCurrentEnv().getJobManager().getStreamingTaskManager().registerTask(runningStreamTask);
        log.info("create new streaming insert task for job {}, task {} ",
                getJobId(), runningStreamTask.getTaskId());
        recordTasks(runningStreamTask);
        return runningStreamTask;
    }

    /** Create a task for a FROM source TO DATABASE streaming job. */
    private AbstractStreamingTask createStreamingMultiTblTask() throws JobException {
        return new StreamingMultiTblTask(getJobId(), Env.getCurrentEnv().getNextId(), dataSourceType,
                offsetProvider, getConvertedSourceProperties(), targetDb, targetProperties, jobProperties,
                getCreateUser());
    }

    private CdcReaderBackendSelector getBackendSelector() {
        return Env.getCurrentEnv().getJobManager().getCdcReaderBackendSelector();
    }

    // A pending job can be dropped without canceling its task during backend lookup.
    private boolean isCurrentRunningTask(StreamingMultiTblTask task) {
        return runningStreamTask == task && task.isRunning() && isActive()
                && Env.getCurrentEnv().getJobManager().getJob(getJobId()) == this;
    }

    boolean resolveSnapshotBackend(StreamingMultiTblTask task) throws JobException {
        List<Backend> candidates = StreamingJobUtils.getCandidateBackends(cloudCluster);
        readLock();
        try {
            if (!isCurrentRunningTask(task)) {
                return false;
            }
            CdcReaderBackendSelector selector = getBackendSelector();
            synchronized (selector) {
                Backend backend = selector.selectBackend(candidates, true);
                task.assignBackend(backend);
            }
            return true;
        } finally {
            readUnlock();
        }
    }

    boolean resolveBoundBackend(StreamingMultiTblTask task) throws JobException {
        long previousBinding = boundBackendId;
        Backend backend = StreamingJobUtils.getAvailableBoundBackend(cloudCluster, previousBinding);
        List<Backend> candidates = backend == null
                ? StreamingJobUtils.getCandidateBackends(cloudCluster) : List.of();

        writeLock();
        try {
            if (!isCurrentRunningTask(task)) {
                return false;
            }

            if (backend == null) {
                CdcReaderBackendSelector selector = getBackendSelector();
                synchronized (selector) {
                    backend = selector.selectBackend(candidates, false);
                    boundBackendId = backend.getId();
                }
            }

            task.assignBackend(backend);
            if (backend.getId() != previousBinding) {
                log.info("bind job {} to backend {} (was {})", getJobId(), backend.getId(), previousBinding);
                logUpdateOperation();
            }
            offsetProvider.setBoundBackendId(boundBackendId);
            return true;
        } finally {
            writeUnlock();
        }
    }

    private Map<String, String> getConvertedSourceProperties() throws JobException {
        if (convertedSourceProperties == null) {
            this.convertedSourceProperties = buildConvertedSourceProperties(sourceProperties);
        }
        return convertedSourceProperties;
    }

    private Map<String, String> buildConvertedSourceProperties(Map<String, String> inputProperties)
            throws JobException {
        Map<String, String> convertedProperties =
                StreamingJobUtils.convertCertFile(getDbId(), inputProperties);
        convertedProperties.put(DataSourceConfigKeys.JDBC_URL,
                StreamingJdbcUrlNormalizer.normalize(dataSourceType,
                        convertedProperties.get(DataSourceConfigKeys.JDBC_URL)));
        return convertedProperties;
    }

    private Map<String, String> getOriginTvfProps() {
        if (originTvfProps == null) {
            this.originTvfProps = getCurrentTvf().getProperties().getMap();
        }
        return originTvfProps;
    }

    private Map<String, String> getProviderProps() throws JobException {
        return isTvfJob() ? getOriginTvfProps() : getConvertedSourceProperties();
    }

    protected AbstractStreamingTask createStreamingInsertTask() {
        return new StreamingInsertTask(getJobId(), Env.getCurrentEnv().getNextId(),
                getExecuteSql(),
                offsetProvider, getCurrentDbName(), jobProperties, getOriginTvfProps(),
                getCreateUser(), cloudCluster);
    }

    public void recordTasks(AbstractStreamingTask task) {
        if (Config.max_streaming_task_show_count < 1) {
            return;
        }
        streamInsertTaskQueue.add(task);

        while (streamInsertTaskQueue.size() > Config.max_streaming_task_show_count) {
            streamInsertTaskQueue.poll();
        }
    }

    /**
     * for show command to display all streaming insert tasks of this job.
     */
    public List<AbstractStreamingTask> queryAllStreamTasks() {
        if (CollectionUtils.isEmpty(streamInsertTaskQueue)) {
            return new ArrayList<>();
        }
        List<AbstractStreamingTask> tasks = new ArrayList<>(streamInsertTaskQueue);
        Comparator<AbstractStreamingTask> taskComparator =
                Comparator.comparingLong(AbstractStreamingTask::getCreateTimeMs).reversed();
        tasks.sort(taskComparator);
        return tasks;
    }

    protected void fetchMeta() throws JobException {
        long start = System.currentTimeMillis();
        try {
            // when fe restart, offsetProvider.jobId may be null
            Map<String, String> props = getProviderProps();
            offsetProvider.ensureInitialized(getJobId(), props);
            offsetProvider.fetchRemoteMeta(jobProperties, props);
        } catch (Exception ex) {
            log.warn("fetch remote meta failed, job id: {}", getJobId(), ex);
            if (tryPauseJob(new FailureReason(InternalErrorCode.GET_REMOTE_DATA_ERROR,
                    "Failed to fetch meta, " + ex.getMessage()))) {
                if (MetricRepo.isInit) {
                    MetricRepo.COUNTER_STREAMING_JOB_GET_META_FAIL_COUNT.increase(1L);
                }
            }
        } finally {
            long end = System.currentTimeMillis();
            if (MetricRepo.isInit) {
                MetricRepo.COUNTER_STREAMING_JOB_GET_META_LANTENCY.increase(end - start);
                MetricRepo.COUNTER_STREAMING_JOB_GET_META_COUNT.increase(1L);
            }
        }
    }

    /**
     * Advance one batch of split fetching if there are still tables to split.
     * Called by scheduler each tick (PENDING/RUNNING). Mirrors fetchMeta error handling.
     */
    public void advanceSplitsIfNeed() throws JobException {
        if (offsetProvider.noMoreSplits()) {
            return;
        }
        // Admit as many splits as possible this tick until the pending backlog hits the soft cap,
        // then yield before the next tick (deadline) which resumes the rest.
        long intervalMs = jobProperties.getMaxIntervalSecond() * 1000L;
        long deadline = System.currentTimeMillis() + intervalMs - Math.min(1000L, intervalMs / 10);
        try {
            while (!offsetProvider.noMoreSplits()
                    && offsetProvider.pendingSplitCount() < MAX_PENDING_SPLITS
                    && System.currentTimeMillis() < deadline) {
                int before = offsetProvider.pendingSplitCount();
                offsetProvider.advanceSplits();
                if (offsetProvider.pendingSplitCount() <= before) {
                    break; // nothing produced this round; avoid spin
                }
            }
        } catch (Exception ex) {
            log.warn("advance splits failed, job id: {}", getJobId(), ex);
            tryPauseJob(new FailureReason(InternalErrorCode.GET_REMOTE_DATA_ERROR,
                    "Failed to advance splits, " + ex.getMessage()));
        }
    }

    public boolean needScheduleTask() {
        readLock();
        try {
            return isActive();
        } finally {
            readUnlock();
        }
    }

    boolean isActive() {
        return JobStatus.isRunning(getJobStatus());
    }

    public void clearRunningStreamTask(JobStatus newJobStatus) {
        if (runningStreamTask != null) {
            log.info("clear running streaming insert task for job {}, task {}, status {} ",
                    getJobId(), runningStreamTask.getTaskId(), runningStreamTask.getStatus());
            runningStreamTask.cancel(JobStatus.STOPPED.equals(newJobStatus) ? false : true);
            runningStreamTask.closeOrReleaseResources();
        }
    }

    // Command entry for a manual status change: reset the failure/retry budget, and on manual pause
    // release the reader (keep slot). "Manual" is decided by the caller, never by reading failureReason.
    public void onManualStatusAltered(JobStatus newStatus, FailureReason reason) {
        AbstractStreamingTask taskToRelease = null;
        lock.writeLock().lock();
        try {
            resetFailureInfo(reason);
            if (JobStatus.PAUSED.equals(newStatus) && runningStreamTask != null) {
                // Force resume to swap in a fresh reader, in case the release RPC races or fails.
                this.needRebuildReader = true;
                taskToRelease = runningStreamTask;
            }
        } finally {
            lock.writeLock().unlock();
        }
        // Release outside the write lock: the RPC may block on first brpc connect and this is
        // best-effort (needRebuildReader already forces a fresh reader; a stale release is a no-op).
        if (taskToRelease != null) {
            taskToRelease.releaseRemoteReader();
        }
    }

    public boolean hasMoreDataToConsume() {
        return offsetProvider.hasMoreDataToConsume();
    }

    @Override
    public void onTaskFail(StreamingJobSchedulerTask task) throws JobException {
        if (task.getErrMsg() != null) {
            this.failureReason = new FailureReason(task.getErrMsg());
        }
        // Here is the failure of StreamingJobSchedulerTask, no processing is required
        getRunningTasks().remove(task);
    }

    @Override
    public void onTaskSuccess(StreamingJobSchedulerTask task) throws JobException {
        // Here is the success of StreamingJobSchedulerTask, no processing is required
        getRunningTasks().remove(task);
    }

    public void onStreamTaskFail(AbstractStreamingTask task) throws JobException {
        try {
            this.needRebuildReader = true;
            failedTaskCount.incrementAndGet();
            Env.getCurrentEnv().getJobManager().getStreamingTaskManager().removeRunningTask(task);
            // Don't overwrite a manual pause: a late failure callback would otherwise let auto resume wake it.
            if (this.getFailureReason() == null
                    || !InternalErrorCode.MANUAL_PAUSE_ERR.equals(this.getFailureReason().getCode())) {
                this.failureReason = new FailureReason(task.getErrMsg());
            }
            if (MetricRepo.isInit) {
                MetricRepo.COUNTER_STREAMING_JOB_TASK_FAILED_COUNT.increase(1L);
            }
        } finally {
            writeUnlock();
        }
        updateJobStatus(JobStatus.PAUSED);
    }

    public void onStreamTaskSuccess(AbstractStreamingTask task) throws JobException {
        try {
            this.needRebuildReader = false;
            this.tolerateSchemaChange = false;
            resetFailureInfo(null);
            succeedTaskCount.incrementAndGet();
            lastTaskSuccessTime = System.currentTimeMillis();
            //update metric
            if (MetricRepo.isInit) {
                MetricRepo.COUNTER_STREAMING_JOB_TASK_EXECUTE_COUNT.increase(1L);
                MetricRepo.COUNTER_STREAMING_JOB_TASK_EXECUTE_TIME.increase(
                        task.getFinishTimeMs() - task.getStartTimeMs());
            }

            Env.getCurrentEnv().getJobManager().getStreamingTaskManager().removeRunningTask(task);
            if (offsetProvider.hasReachedEnd()) {
                // offset provider has reached a natural end, mark job as finished
                log.info("Streaming insert job {} source data fully consumed, marking job as FINISHED", getJobId());
                updateJobStatus(JobStatus.FINISHED);
                logUpdateOperation();
                return;
            }
            AbstractStreamingTask nextTask = createStreamingTask();
            this.runningStreamTask = nextTask;
            log.info("Streaming insert job {} create next streaming insert task {} after task {} success",
                    getJobId(), nextTask.getTaskId(), task.getTaskId());
        } finally {
            writeUnlock();
        }
    }

    private void updateJobStatisticAndOffset(StreamingTaskTxnCommitAttachment attachment, boolean isReplay) {
        if (this.jobStatistic == null) {
            this.jobStatistic = new StreamingJobStatistic();
        }
        this.jobStatistic.setScannedRows(this.jobStatistic.getScannedRows() + attachment.getScannedRows());
        this.jobStatistic.setLoadBytes(this.jobStatistic.getLoadBytes() + attachment.getLoadBytes());
        this.jobStatistic.setFileNumber(this.jobStatistic.getFileNumber() + attachment.getNumFiles());
        this.jobStatistic.setFileSize(this.jobStatistic.getFileSize() + attachment.getFileBytes());
        this.jobStatistic.setFilteredRows(this.jobStatistic.getFilteredRows() + attachment.getFilteredRows());
        Offset endOffset = offsetProvider.deserializeOffset(attachment.getOffset());
        offsetProvider.updateOffset(endOffset);
        // Sync offsetProviderPersist after each offset update so the checkpoint thread
        // (which replays journals on its own Env) writes the latest offset into the image.
        this.offsetProviderPersist = offsetProvider.getPersistInfo();
        if (!isReplay) {
            offsetProvider.onTaskCommitted(attachment.getScannedRows(), attachment.getLoadBytes());
            if (runningStreamTask != null) {
                offsetProvider.applyEndOffsetToTask(runningStreamTask.getRunningOffset(), endOffset);
            }
        }

        //update metric
        if (MetricRepo.isInit && !isReplay) {
            MetricRepo.COUNTER_STREAMING_JOB_TOTAL_ROWS.increase(attachment.getScannedRows());
            MetricRepo.COUNTER_STREAMING_JOB_FILTER_ROWS.increase(attachment.getFilteredRows());
            MetricRepo.COUNTER_STREAMING_JOB_LOAD_BYTES.increase(attachment.getLoadBytes());
        }
    }

    private void updateCloudJobStatisticAndOffset(StreamingTaskTxnCommitAttachment attachment, boolean isReplay) {
        if (this.jobStatistic == null) {
            this.jobStatistic = new StreamingJobStatistic();
        }
        this.jobStatistic.setScannedRows(attachment.getScannedRows());
        this.jobStatistic.setLoadBytes(attachment.getLoadBytes());
        this.jobStatistic.setFileNumber(attachment.getNumFiles());
        this.jobStatistic.setFileSize(attachment.getFileBytes());
        this.jobStatistic.setFilteredRows(attachment.getFilteredRows());
        offsetProvider.updateOffset(offsetProvider.deserializeOffset(attachment.getOffset()));
        String persistInfo = offsetProvider.getPersistInfo();
        // Preserve cached schema until the provider is restored.
        this.offsetProviderPersist = offsetProvider.mergePersistInfo(offsetProviderPersist, persistInfo);

        //update metric
        if (MetricRepo.isInit && !isReplay) {
            MetricRepo.COUNTER_STREAMING_JOB_TOTAL_ROWS.update(attachment.getScannedRows());
            MetricRepo.COUNTER_STREAMING_JOB_FILTER_ROWS.update(attachment.getFilteredRows());
            MetricRepo.COUNTER_STREAMING_JOB_LOAD_BYTES.update(attachment.getLoadBytes());
        }
    }

    private void updateJobStatisticAndOffset(CommitOffsetRequest offsetRequest) {
        if (this.jobStatistic == null) {
            this.jobStatistic = new StreamingJobStatistic();
        }
        this.jobStatistic.setScannedRows(this.jobStatistic.getScannedRows() + offsetRequest.getScannedRows());
        this.jobStatistic.setLoadBytes(this.jobStatistic.getLoadBytes() + offsetRequest.getLoadBytes());
        offsetProvider.updateOffset(offsetProvider.deserializeOffset(offsetRequest.getOffset()));
    }

    private void updateNoTxnJobStatisticAndOffset(CommitOffsetRequest offsetRequest) {
        if (this.nonTxnJobStatistic == null) {
            this.nonTxnJobStatistic = new StreamingJobStatistic();
        }
        this.nonTxnJobStatistic
                .setScannedRows(this.nonTxnJobStatistic.getScannedRows() + offsetRequest.getScannedRows());
        this.nonTxnJobStatistic
                .setFilteredRows(this.nonTxnJobStatistic.getFilteredRows() + offsetRequest.getFilteredRows());
        this.nonTxnJobStatistic.setLoadBytes(this.nonTxnJobStatistic.getLoadBytes() + offsetRequest.getLoadBytes());
        offsetProvider.updateOffset(offsetProvider.deserializeOffset(offsetRequest.getOffset()));

        //update metric
        if (MetricRepo.isInit) {
            MetricRepo.COUNTER_STREAMING_JOB_TOTAL_ROWS.increase(offsetRequest.getScannedRows());
            MetricRepo.COUNTER_STREAMING_JOB_FILTER_ROWS.increase(offsetRequest.getFilteredRows());
            MetricRepo.COUNTER_STREAMING_JOB_LOAD_BYTES.increase(offsetRequest.getLoadBytes());
        }
    }

    @Override
    public void onRegister() throws JobException {
        Env.getCurrentGlobalTransactionMgr().getCallbackFactory().addCallback(this);
    }

    @Override
    public void onReplayCreate() throws JobException {
        onRegister();
        super.onReplayCreate();
    }

    public String getLag() {
        return offsetProvider != null ? offsetProvider.getLag() : "-1";
    }

    public long getLagBytes() {
        return offsetProvider != null ? offsetProvider.getLagBytes() : -1;
    }

    public long getLastSourceEventTimestampSeconds() {
        return offsetProvider != null ? offsetProvider.getLastSourceEventTimestampSeconds() : 0;
    }

    public long getLagMessages() {
        return offsetProvider != null ? offsetProvider.getLagMessages() : -1;
    }

    public long getLastTaskSuccessTimeSeconds() {
        return lastTaskSuccessTime / 1000L;
    }

    /**
     * Because the offset statistics of the streamingInsertJob are all stored in txn,
     * only some fields are replayed here.
     * @param replayJob
     */
    public void replayOnUpdated(StreamingInsertJob replayJob) {
        String replayPersistInfo = replayJob.getOffsetProviderPersist();
        if (replayPersistInfo != null) {
            replayPersistInfo = offsetProvider.mergePersistInfo(offsetProviderPersist, replayPersistInfo);
        }
        if (!JobStatus.RUNNING.equals(replayJob.getJobStatus())) {
            // No need to restore in the running state, as scheduling relies on pending states.
            // insert TVF does not persist the running state.
            // streaming multi task persists the running state when commitOffset() is called.
            setJobStatus(replayJob.getJobStatus());
            if (isFinalStatus()) {
                setFinishTimeMs(replayJob.getFinishTimeMs());
                Env.getCurrentGlobalTransactionMgr().getCallbackFactory().removeCallback(getJobId());
            }
        }
        try {
            modifyPropertiesInternal(replayJob.getProperties());
            if (replayPersistInfo != null) {
                setOffsetProviderPersist(replayPersistInfo);
                if (isTvfJob()) {
                    offsetProvider.restoreFromPersistInfo(offsetProviderPersist);
                }
            } else {
                // Legacy journals lack provider state; keep local offset replay without resetting MS.
                String offset = replayJob.getProperties().get(StreamingJobProperties.OFFSET_PROPERTY);
                if (StringUtils.isNotEmpty(offset)) {
                    offsetProvider.updateOffset(validateOffset(offset));
                    this.offsetProviderPersist = offsetProvider.mergePersistInfo(
                            offsetProviderPersist, offsetProvider.getPersistInfo());
                }
            }
            if (Config.isCloudMode()) {
                this.jobStatistic = replayJob.getJobStatistic();
            }
        } catch (Exception e) {
            // should not happen
            log.error("replay modify streaming insert job properties failed, job id: {}", getJobId(), e);
        }
        if (replayJob.getNonTxnJobStatistic() != null) {
            setNonTxnJobStatistic(replayJob.getNonTxnJobStatistic());
        }
        if (replayJob.getSourceProperties() != null) {
            this.sourceProperties = replayJob.getSourceProperties();
            // Drop caches a former-master role may have populated; lazy re-init on next access.
            this.convertedSourceProperties = null;
        }
        if (replayJob.getTargetProperties() != null) {
            this.targetProperties = replayJob.getTargetProperties();
        }
        if (replayJob.syncTables != null) {
            this.syncTables = replayJob.syncTables;
        }
        setExecuteSql(replayJob.getExecuteSql());
        // SQL-derived caches must be invalidated together so the next parse uses the replayed SQL.
        this.baseCommand = null;
        this.originTvfProps = null;
        setSucceedTaskCount(replayJob.getSucceedTaskCount());
        setFailedTaskCount(replayJob.getFailedTaskCount());
        setCanceledTaskCount(replayJob.getCanceledTaskCount());
        setLastTaskSuccessTime(replayJob.getLastTaskSuccessTime());
        setStartTimeMs(replayJob.getStartTimeMs());
        this.boundBackendId = replayJob.boundBackendId;
        offsetProvider.setBoundBackendId(boundBackendId);
    }

    /** Updates configuration without executing offset reset instructions retained in replayed properties. */
    private void modifyPropertiesInternal(Map<String, String> inputProperties) {
        if (inputProperties.containsKey(StreamingJobProperties.COMPUTE_GROUP_PROPERTY)) {
            this.cloudCluster = inputProperties.get(StreamingJobProperties.COMPUTE_GROUP_PROPERTY);
            offsetProvider.setCloudCluster(this.cloudCluster);
        }
        // Metadata readers may still be using the previous property map.
        Map<String, String> mergedProperties = new LinkedHashMap<>(properties);
        mergedProperties.putAll(inputProperties);
        this.jobProperties = new StreamingJobProperties(mergedProperties);
        this.properties = mergedProperties;
        recomputeDerivedFields();
    }

    private void resetCloudProgress(Offset offset) throws JobException {
        Cloud.ResetStreamingJobOffsetRequest.Builder builder = Cloud.ResetStreamingJobOffsetRequest.newBuilder()
                .setRequestIp(FrontendOptions.getLocalHostAddressCached());
        builder.setCloudUniqueId(Config.cloud_unique_id);
        builder.setDbId(getDbId());
        builder.setJobId(getJobId());
        builder.setOffset(offset.toSerializedJson());

        Cloud.ResetStreamingJobOffsetResponse response;
        try {
            response = MetaServiceProxy.getInstance().resetStreamingJobOffset(builder.build());
            if (response.getStatus().getCode() != Cloud.MetaServiceCode.OK) {
                log.warn("failed to reset streaming job cloud offset, response: {}", response);
                if (response.getStatus().getCode() == Cloud.MetaServiceCode.ROUTINE_LOAD_PROGRESS_NOT_FOUND) {
                    log.warn("not found streaming job offset, response: {}", response);
                    return;
                } else {
                    throw new JobException(response.getStatus().getMsg());
                }
            }
        } catch (RpcException e) {
            log.info("failed to reset cloud progress, ", e);
            throw new JobException(e.getMessage());
        }
    }

    @Override
    public ShowResultSetMetaData getTaskMetaData() {
        return InsertJob.TASK_META_DATA;
    }

    @Override
    public List<String> getShowInfo() {
        return getCommonShowInfo();
    }

    @Override
    public TRow getTvfInfo() {
        TRow trow = new TRow();
        trow.addToColumnValue(new TCell().setStringVal(String.valueOf(getJobId())));
        trow.addToColumnValue(new TCell().setStringVal(getJobName()));
        trow.addToColumnValue(new TCell().setStringVal(getCreateUser().getQualifiedUser()));
        trow.addToColumnValue(new TCell().setStringVal(getJobConfig().getExecuteType().name()));
        trow.addToColumnValue(new TCell().setStringVal(""));
        trow.addToColumnValue(new TCell().setStringVal(getJobStatus().name()));
        trow.addToColumnValue(new TCell().setStringVal(getShowSQL()));
        trow.addToColumnValue(new TCell().setStringVal(TimeUtils.longToTimeString(getCreateTimeMs())));
        trow.addToColumnValue(new TCell().setStringVal(String.valueOf(getSucceedTaskCount().get())));
        trow.addToColumnValue(new TCell().setStringVal(String.valueOf(getFailedTaskCount().get())));
        trow.addToColumnValue(new TCell().setStringVal(String.valueOf(getCanceledTaskCount().get())));
        trow.addToColumnValue(new TCell().setStringVal(getComment()));
        trow.addToColumnValue(new TCell().setStringVal(properties != null && !properties.isEmpty()
                ? GsonUtils.GSON.toJson(properties) : ""));

        if (offsetProvider != null && StringUtils.isNotEmpty(offsetProvider.getShowCurrentOffset())) {
            trow.addToColumnValue(new TCell().setStringVal(offsetProvider.getShowCurrentOffset()));
        } else {
            trow.addToColumnValue(new TCell().setStringVal(""));
        }

        if (offsetProvider != null && StringUtils.isNotEmpty(offsetProvider.getShowMaxOffset())) {
            trow.addToColumnValue(new TCell().setStringVal(offsetProvider.getShowMaxOffset()));
        } else {
            trow.addToColumnValue(new TCell().setStringVal(""));
        }
        if (isTvfJob()) {
            trow.addToColumnValue(new TCell().setStringVal(
                    jobStatistic == null ? "" : jobStatistic.toJson()));
        } else {
            trow.addToColumnValue(new TCell().setStringVal(
                    nonTxnJobStatistic == null ? "" : nonTxnJobStatistic.toJson()));
        }
        // ErrorMsg column returns the full FailureReason as JSON ({"code":"...","msg":"..."})
        // for streaming insert jobs only, so the frontend can switch on the structured code
        // instead of grepping the message. One-time insert jobs (InsertJob.getTvfInfo) keep
        // returning the plain FailMsg.msg string — they use a different error taxonomy
        // (FailMsg/CancelType) that is out of scope for this PR.
        trow.addToColumnValue(new TCell().setStringVal(failureReason == null
                ? "" : ERROR_MSG_GSON.toJson(failureReason)));
        trow.addToColumnValue(new TCell().setStringVal(jobRuntimeMsg == null
                ? "" : jobRuntimeMsg));
        trow.addToColumnValue(new TCell().setStringVal(getLag()));
        long lastSourceEventTimestampSeconds = getLastSourceEventTimestampSeconds();
        trow.addToColumnValue(new TCell().setStringVal(lastSourceEventTimestampSeconds > 0
                ? String.valueOf(lastSourceEventTimestampSeconds) : ""));
        trow.addToColumnValue(new TCell().setStringVal(lastTaskSuccessTime > 0
                ? TimeUtils.longToTimeString(lastTaskSuccessTime) : ""));
        return trow;
    }

    private String getShowSQL() {
        if (StringUtils.isNotEmpty(getExecuteSql())) {
            return StringUtils.isNotEmpty(getEncryptedSql())
                    ? getEncryptedSql() : generateEncryptedSql();
        } else {
            StringBuilder sb = new StringBuilder();
            sb.append("FROM ").append(dataSourceType.name());
            sb.append("(");
            for (Map.Entry<String, String> entry : sourceProperties.entrySet()) {
                if (entry.getKey().equalsIgnoreCase("password")) {
                    continue;
                }
                sb.append("'").append(entry.getKey())
                        .append("'='").append(entry.getValue()).append("',");
            }
            sb.deleteCharAt(sb.length() - 1);
            sb.append(" ) TO DATABASE ").append(targetDb);
            if (!targetProperties.isEmpty()) {
                sb.append(" (");
                for (Map.Entry<String, String> entry : targetProperties.entrySet()) {
                    sb.append("'").append(entry.getKey())
                            .append("'='").append(entry.getValue()).append("',");
                }
                sb.deleteCharAt(sb.length() - 1);
                sb.append(")");
            }
            return sb.toString();
        }
    }

    private static boolean checkInsertPrivilege(ConnectContext ctx, LogicalPlan logicalPlan, String currentDb)
            throws AnalysisException {
        if (!(logicalPlan instanceof InsertIntoTableCommand)) {
            throw new AnalysisException("Streaming jobs only support INSERT statements");
        }
        LogicalPlan logicalQuery = ((InsertIntoTableCommand) logicalPlan).getLogicalQuery();
        List<String> nameParts = ((UnboundLogicalSink<?>) logicalQuery).getNameParts();
        Preconditions.checkArgument(!nameParts.isEmpty() && nameParts.size() <= 3, "target table name is invalid");
        String database = nameParts.size() == 1 ? currentDb : nameParts.get(nameParts.size() - 2);
        String table = nameParts.get(nameParts.size() - 1);
        if (!Env.getCurrentEnv().getAccessManager().checkTblPriv(ctx,
                InternalCatalog.INTERNAL_CATALOG_NAME,
                database,
                table,
                PrivPredicate.LOAD)) {
            ErrorReport.reportAnalysisException(ErrorCode.ERR_TABLEACCESS_DENIED_ERROR, "LOAD",
                    ctx.getQualifiedUser(),
                    ctx.getRemoteIP(),
                    database,
                    table);
        }
        return true;
    }

    public static boolean checkPrivilege(ConnectContext ctx, String sql, String targetDb) throws AnalysisException {
        if (StringUtils.isNotEmpty(sql)) {
            return checkInsertPrivilege(ctx, new NereidsParser().parseSingle(sql), ctx.getDatabase());
        } else if (StringUtils.isNotEmpty(targetDb)) {
            return checkHasSourceJobPriv(ctx, targetDb);
        } else {
            log.info("insert sql and target db are both empty");
            return false;
        }
    }

    /** Return the SQL mode applied before a streaming task parses its INSERT. */
    public long getSqlMode() throws AnalysisException {
        String sqlMode = getProperties().get(StreamingJobProperties.SESSION_VAR_PREFIX + SessionVariable.SQL_MODE);
        if (sqlMode == null) {
            return VariableMgr.getDefaultSqlMode();
        }
        try {
            return Long.parseLong(sqlMode);
        } catch (NumberFormatException e) {
            throw new AnalysisException("Invalid streaming job session.sql_mode", e);
        }
    }

    public boolean checkPrivilege(ConnectContext ctx) throws AnalysisException {
        if (StringUtils.isNotEmpty(getExecuteSql())) {
            LogicalPlan plan = SqlModeHelper.withSqlMode(getSqlMode(), () -> new NereidsParser()
                    .parseSingle(getExecuteSql(), new LogicalPlanBuilder(Collections.emptyMap())));
            return checkInsertPrivilege(ctx, plan, getCurrentDbName());
        } else if (StringUtils.isNotEmpty(getTargetDb())) {
            return checkHasSourceJobPriv(ctx, targetDb);
        } else {
            log.info("insert sql and target db are both empty");
            return false;
        }
    }

    public boolean hasPrivilege(UserIdentity userIdentity) {
        ConnectContext ctx = InsertTask.makeConnectContext(userIdentity, getCurrentDbName());
        try {
            if (StringUtils.isNotEmpty(getExecuteSql())) {
                LogicalPlan logicalPlan = SqlModeHelper.withSqlMode(getSqlMode(),
                        () -> new NereidsParser().parseSingle(getExecuteSql()));
                LogicalPlan logicalQuery = ((InsertIntoTableCommand) logicalPlan).getLogicalQuery();
                List<String> targetTable = InsertUtils.getTargetTableQualified(logicalQuery, ctx);
                Preconditions.checkArgument(targetTable.size() == 3, "target table name is invalid");
                return Env.getCurrentEnv().getAccessManager().checkTblPriv(userIdentity,
                        InternalCatalog.INTERNAL_CATALOG_NAME,
                        targetTable.get(1),
                        targetTable.get(2),
                        PrivPredicate.LOAD);
            } else if (StringUtils.isNotEmpty(getTargetDb())) {
                return Env.getCurrentEnv().getAccessManager().checkDbPriv(ctx,
                        InternalCatalog.INTERNAL_CATALOG_NAME,
                        targetDb,
                        PrivPredicate.LOAD);
            } else {
                log.info("insert sql and target db are both empty");
                return false;
            }
        } catch (AnalysisException e) {
            throw new IllegalStateException("Invalid streaming job session variables", e);
        } finally {
            ctx.cleanup();
        }
    }

    private static boolean checkHasSourceJobPriv(ConnectContext ctx, String targetDb) throws AnalysisException {
        if (!Env.getCurrentEnv().getAccessManager().checkDbPriv(ctx,
                InternalCatalog.INTERNAL_CATALOG_NAME,
                targetDb,
                PrivPredicate.LOAD)) {
            ErrorReport.reportAnalysisException(ErrorCode.ERR_DB_ACCESS_DENIED_ERROR, "LOAD",
                    PrivPredicate.LOAD.getPrivs().toString(),
                    targetDb);
        }
        return true;
    }

    /**
     * The SQL of the job for the FE log, with its credentials masked as in the audit log. Not
     * {@link #generateEncryptedSql}: that replaces the ConnectContext of the thread, which runs the user's CREATE.
     */
    private String maskedExecuteSqlForLog() {
        try {
            return NeedAuditEncryption.maskSql(getExecuteSql(), true);
        } catch (Exception e) {
            // As StmtExecutor does: a log line must neither show the SQL nor replace the failure being logged.
            return MASKED_SQL_FALLBACK;
        }
    }

    /** Properties for the FE log: the values of sensitive keys, such as the source password, are masked. */
    private static String maskedForLog(Map<String, String> properties) {
        return new DatasourcePrintableMap<>(properties, "=", true, false, true, false).toString();
    }

    private String generateEncryptedSql() {
        makeConnectContext();
        TreeMap<Pair<Integer, Integer>, String> indexInSqlToString = new TreeMap<>(new Pair.PairComparator<>());
        try {
            SqlModeHelper.withSqlMode(getSqlMode(),
                    () -> new NereidsParser().parseForEncryption(getExecuteSql(), indexInSqlToString));
        } catch (AnalysisException e) {
            throw new IllegalStateException("Invalid streaming job session variables", e);
        }
        BaseViewInfo.rewriteSql(indexInSqlToString, getExecuteSql());
        String encryptSql = BaseViewInfo.rewriteSql(indexInSqlToString, getExecuteSql());
        setEncryptedSql(encryptSql);
        return encryptSql;
    }

    @Override
    public String formatMsgWhenExecuteQueueFull(Long taskId) {
        return commonFormatMsgWhenExecuteQueueFull(taskId, "streaming_task_queue_size",
                "job_streaming_task_consumer_thread_num");
    }

    @Override
    public List<StreamingJobSchedulerTask> queryTasks() {
        if (!getRunningTasks().isEmpty()) {
            return getRunningTasks();
        } else {
            return Arrays.asList(new StreamingJobSchedulerTask(this));
        }
    }

    @Override
    public void write(DataOutput out) throws IOException {
        Text.writeString(out, GsonUtils.GSON.toJson(this));
    }

    protected void logUpdateOperation(String persistInfo) {
        JsonObject journalJson = GsonUtils.GSON.toJsonTree(this, StreamingInsertJob.class).getAsJsonObject();
        journalJson.addProperty("opp", persistInfo);
        // Freeze only the journal payload; the job retains its complete state for images.
        Env.getCurrentEnv().getEditLog().logUpdateJob(GsonUtils.GSON.toJson(journalJson));
    }

    @Override
    public long getId() {
        return getJobId();
    }

    @Override
    public void beforeCommitted(TransactionState txnState) throws TransactionException {
        writeLock();
        boolean passCheck = false;
        try {
            if (runningStreamTask.getIsCanceled().get()) {
                throw new TransactionException("streaming insert job " + getJobId()
                        + " task " + runningStreamTask.getTaskId()
                        + " is canceled, txn " + txnState.getTransactionId() + " could not be committed");
            }

            ArrayList<Long> taskIds = new ArrayList<>();
            taskIds.add(runningStreamTask.getTaskId());
            // todo: Check whether the taskid of runningtask is consistent with the taskid associated with txn

            List<LoadJob> loadJobs = Env.getCurrentEnv().getLoadManager().queryLoadJobsByJobIds(taskIds);
            if (loadJobs.size() == 0) {
                throw new TransactionException("load job not found, insert job id is " + runningStreamTask.getTaskId());
            }
            LoadJob loadJob = loadJobs.get(0);
            LoadStatistic loadStatistic = loadJob.getLoadStatistic();

            String offsetJson = ((StreamingInsertTask) runningStreamTask).getCommitOffsetJson();
            txnState.setTxnCommitAttachment(new StreamingTaskTxnCommitAttachment(
                        getJobId(),
                        runningStreamTask.getTaskId(),
                        loadStatistic.getScannedRows(),
                        loadStatistic.getLoadBytes(),
                        loadStatistic.getFileNumber(),
                        loadStatistic.getTotalFileSizeB(),
                        loadStatistic.getFilteredRows(),
                        offsetJson));
            passCheck = true;
        } finally {
            if (!passCheck) {
                writeUnlock();
            }
        }
    }

    @Override
    public void beforeAborted(TransactionState txnState) throws TransactionException {
    }

    @Override
    public void afterCommitted(TransactionState txnState, boolean txnOperated) throws UserException {
        if (!txnOperated) {
            // Cloud commit failures (including unavailable TSO) have no transaction state.
            // Release beforeCommitted's lock before the task retries, without advancing offsets.
            writeUnlock();
            return;
        }
        Preconditions.checkNotNull(txnState.getTxnCommitAttachment(), txnState);
        StreamingTaskTxnCommitAttachment attachment =
                (StreamingTaskTxnCommitAttachment) txnState.getTxnCommitAttachment();
        updateJobStatisticAndOffset(attachment, false);
    }

    @Override
    public void replayOnCommitted(TransactionState txnState) {
        Preconditions.checkNotNull(txnState.getTxnCommitAttachment(), txnState);
        StreamingTaskTxnCommitAttachment attachment =
                (StreamingTaskTxnCommitAttachment) txnState.getTxnCommitAttachment();
        updateJobStatisticAndOffset(attachment, true);
        succeedTaskCount.incrementAndGet();
    }

    public long getDbId() {
        if (dbId <= 0) {
            try {
                this.dbId = Env.getCurrentInternalCatalog().getDbOrAnalysisException(getCurrentDbName()).getId();
            } catch (AnalysisException e) {
                log.warn("failed to get db id for streaming insert job {}, db name: {}, msg: {}",
                        getJobId(), getCurrentDbName(), e.getMessage());
                failureReason = new FailureReason(InternalErrorCode.DB_ERR, "Failed to get db id, " + e.getMessage());
            }
        }
        return dbId;
    }

    public void replayOnCloudMode() throws JobException {
        // FROM-TO jobs recover progress from FE checkpoints.
        if (!isTvfJob()) {
            return;
        }
        Cloud.GetStreamingTaskCommitAttachRequest.Builder builder =
                Cloud.GetStreamingTaskCommitAttachRequest.newBuilder()
                        .setRequestIp(FrontendOptions.getLocalHostAddressCached());
        builder.setCloudUniqueId(Config.cloud_unique_id);
        builder.setDbId(getDbId());
        builder.setJobId(getJobId());

        Cloud.GetStreamingTaskCommitAttachResponse response = null;
        try {
            response = MetaServiceProxy.getInstance().getStreamingTaskCommitAttach(builder.build());
            if (response.getStatus().getCode() != Cloud.MetaServiceCode.OK) {
                log.warn("failed to get streaming task commit attach, response: {}", response);
                if (response.getStatus().getCode() == Cloud.MetaServiceCode.STREAMING_JOB_PROGRESS_NOT_FOUND) {
                    log.warn("not found streaming job progress, response: {}", response);
                    return;
                } else {
                    throw new JobException(response.getStatus().getMsg());
                }
            }
        } catch (RpcException e) {
            log.info("failed to get streaming task commit attach {}", response, e);
            throw new JobException(e.getMessage());
        }

        StreamingTaskTxnCommitAttachment commitAttach =
                new StreamingTaskTxnCommitAttachment(response.getCommitAttach());
        updateCloudJobStatisticAndOffset(commitAttach, true);
    }

    @Override
    public void afterAborted(TransactionState txnState, boolean txnOperated, String txnStatusChangeReason)
            throws UserException {
    }

    @Override
    public void replayOnAborted(TransactionState txnState) {
    }

    @Override
    public void afterVisible(TransactionState txnState, boolean txnOperated) {
    }

    @Override
    public void replayOnVisible(TransactionState txnState) {
    }

    @Override
    public void gsonPostProcess() throws IOException {
        if (jobProperties == null && properties != null) {
            jobProperties = new StreamingJobProperties(properties);
        }
        if (offsetProvider == null) {
            offsetProvider = createOffsetProvider(sourceProperties);
            if (isTvfJob()) {
                offsetProvider.restoreFromPersistInfo(offsetProviderPersist);
            }
        }

        recomputeDerivedFields();

        if (null == getSucceedTaskCount()) {
            setSucceedTaskCount(new AtomicLong(0));
        }
        if (null == getFailedTaskCount()) {
            setFailedTaskCount(new AtomicLong(0));
        }
        if (null == getCanceledTaskCount()) {
            setCanceledTaskCount(new AtomicLong(0));
        }

        if (null == streamInsertTaskQueue) {
            streamInsertTaskQueue = new ConcurrentLinkedQueue<>();
        }

        if (null == lock) {
            this.lock = new ReentrantReadWriteLock(true);
        }

        // a stale reader may survive on the bound BE across FE restart/failover
        this.needRebuildReader = true;
    }

    /**
     * Push from cdc_client: fail the running task immediately on a hard write failure.
     * Reports whose taskId no longer matches the current running task are dropped.
     */
    public void reportTaskFailure(TaskFailureRequest request) throws JobException {
        AbstractStreamingTask task = this.runningStreamTask;
        if (!(task instanceof StreamingMultiTblTask)) {
            return;
        }
        StreamingMultiTblTask runningMultiTask = (StreamingMultiTblTask) task;
        if (runningMultiTask.getTaskId() != request.getTaskId()) {
            return;
        }
        writeLock();
        try {
            if (this.runningStreamTask == runningMultiTask
                    && runningMultiTask.getTaskId() == request.getTaskId()
                    && TaskStatus.RUNNING.equals(runningMultiTask.getStatus())) {
                runningMultiTask.onFail(request.getReason());
            }
        } finally {
            writeUnlock();
        }
    }

    /**
     * The current streamingTask times out; create a new streamingTask.
     * Only applies to StreamingMultiTask.
     */
    public void processTimeoutTasks() throws JobException {
        AbstractStreamingTask task = this.runningStreamTask;
        if (!(task instanceof StreamingMultiTblTask)) {
            return;
        }
        StreamingMultiTblTask runningMultiTask = (StreamingMultiTblTask) task;
        if (!runningMultiTask.isLocalTimeout()) {
            return;
        }
        StreamingTaskStatus status = runningMultiTask.fetchTaskStatus();
        writeLock();
        try {
            if (this.runningStreamTask == runningMultiTask
                    && TaskStatus.RUNNING.equals(runningMultiTask.getStatus())
                    && runningMultiTask.isTimeout(status)) {
                String timeoutReason = status == null ? "" : status.getFailReason();
                if (StringUtils.isEmpty(timeoutReason)) {
                    timeoutReason = "Streaming task " + runningMultiTask.getTaskId()
                            + " timed out because no progress was reported.";
                }
                runningMultiTask.onFail(timeoutReason);
                // renew streaming task by auto resume
            }
        } finally {
            writeUnlock();
        }
    }

    public void commitOffset(CommitOffsetRequest offsetRequest) throws JobException {
        if (!(offsetProvider instanceof JdbcSourceOffsetProvider)) {
            throw new JobException("Unsupported commit offset for offset provider type: "
                    + offsetProvider.getClass().getSimpleName());
        }
        JdbcSourceOffsetProvider jdbcOffsetProvider = (JdbcSourceOffsetProvider) offsetProvider;

        writeLock();
        try {
            if (this.runningStreamTask != null
                    && this.runningStreamTask instanceof StreamingMultiTblTask) {
                if (this.runningStreamTask.getIsCanceled().get()) {
                    log.info("Streaming multi table job {} skip late commit offset on canceled task "
                                    + "(expected: {}, actual: {})",
                            getJobId(), this.runningStreamTask.getTaskId(), offsetRequest.getTaskId());
                    return;
                }
                // Reject a late commit from an already-failed task (e.g. brpc timeout) reviving a paused job.
                if (!TaskStatus.RUNNING.equals(this.runningStreamTask.getStatus())) {
                    log.info("Streaming multi table job {} skip late commit offset on non-running task {} "
                                    + "(status: {}, actual: {})",
                            getJobId(), this.runningStreamTask.getTaskId(),
                            this.runningStreamTask.getStatus(), offsetRequest.getTaskId());
                    return;
                }
                if (this.runningStreamTask.getTaskId() != offsetRequest.getTaskId()) {
                    throw new JobException(
                            "Task ID mismatch when committing the offset. Expected %s, but received %s.",
                            this.runningStreamTask.getTaskId(), offsetRequest.getTaskId());
                }
                checkDataQuality(offsetRequest);
                updateNoTxnJobStatisticAndOffset(offsetRequest);
                offsetProvider.onTaskCommitted(offsetRequest.getScannedRows(), offsetRequest.getLoadBytes());
                if (offsetRequest.getTableSchemas() != null) {
                    jdbcOffsetProvider.setTableSchemas(offsetRequest.getTableSchemas());
                }
                persistOffsetProviderIfNeed(jdbcOffsetProvider, System.currentTimeMillis());
                log.info("Streaming multi table job {} task {} commit offset successfully, offset: {}",
                        getJobId(), offsetRequest.getTaskId(), offsetRequest.getOffset());
                ((StreamingMultiTblTask) this.runningStreamTask).successCallback(offsetRequest);
            }

        } finally {
            writeUnlock();
        }
    }

    /**
     * Check data quality before commit offset
     */
    private void checkDataQuality(CommitOffsetRequest offsetRequest) throws JobException {
        String maxFilterRatioStr =
                targetProperties.get(DataSourceConfigKeys.LOAD_PROPERTIES + LoadCommand.MAX_FILTER_RATIO_PROPERTY);
        if (maxFilterRatioStr == null) {
            return;
        }
        Double maxFilterRatio = Double.parseDouble(maxFilterRatioStr.trim());
        if (maxFilterRatio < 0 || maxFilterRatio > 1) {
            log.warn("invalid max filter ratio {}, skip data quality check", maxFilterRatio);
            return;
        }

        // Roll the window before accumulating, otherwise a boundary batch is merged into the expired window.
        long now = System.currentTimeMillis();
        if ((now - sampleStartTime) > sampleWindowMs) {
            this.sampleStartTime = now;
            this.sampleWindowScannedRows = 0L;
            this.sampleWindowFilteredRows = 0L;
            log.info("streaming multi table job {} enter next sample window, startTime={}",
                    getJobId(), TimeUtils.longToTimeString(sampleStartTime));
        }

        this.sampleWindowScannedRows += offsetRequest.getScannedRows();
        this.sampleWindowFilteredRows += offsetRequest.getFilteredRows();

        if (sampleWindowScannedRows <= 0) {
            return;
        }

        double ratio = (double) sampleWindowFilteredRows / (double) sampleWindowScannedRows;

        if (ratio > maxFilterRatio) {
            String msg = String.format(
                    "data quality check failed for streaming multi table job %d (within sample window): "
                            + "window filtered/scanned=%.6f > maxFilterRatio=%.6f "
                            + "(windowFiltered=%d, windowScanned=%d)",
                    getJobId(), ratio, maxFilterRatio, sampleWindowFilteredRows, sampleWindowScannedRows);
            log.error(msg);
            FailureReason failureReason = new FailureReason(InternalErrorCode.TOO_MANY_FAILURE_ROWS_ERR,
                    String.format(
                            "too many filtered rows: ratio %s exceeds load.max_filter_ratio %s. "
                                    + "Fix the source data or adjust the limit, then run RESUME JOB.",
                            ratio, maxFilterRatio));
            this.setFailureReason(failureReason);
            this.updateJobStatus(JobStatus.PAUSED);
            throw new JobException(failureReason.getMsg());
        }
    }

    private void persistOffsetProviderIfNeed(
            JdbcSourceOffsetProvider jdbcOffsetProvider, long currentTimeMs) {
        String schemas = jdbcOffsetProvider.getTableSchemas();
        this.offsetProviderPersist = jdbcOffsetProvider.getPersistInfo();
        if (this.offsetProviderPersist == null) {
            return;
        }

        if (!jdbcOffsetProvider.shouldPersistOffset(lastOffsetPersistTimeMs, currentTimeMs)) {
            return;
        }

        logUpdateOperation(jdbcOffsetProvider.isTableSchemasDirty()
                ? offsetProviderPersist : jdbcOffsetProvider.getPersistInfoWithoutTableSchemas());
        jdbcOffsetProvider.markTableSchemasPersisted(schemas);
        lastOffsetPersistTimeMs = currentTimeMs;
    }

    public void replayOffsetProviderIfNeed() throws JobException {
        if (offsetProvider != null) {
            // when fe restart, offsetProvider.jobId/sourceProperties may be null
            offsetProvider.ensureInitialized(getJobId(), getProviderProps());
            offsetProvider.replayIfNeed(this);
        }
    }

    public boolean hasReachedEnd() {
        return offsetProvider != null && offsetProvider.hasReachedEnd();
    }

    private void closeOffsetProvider() {
        if (offsetProvider != null) {
            offsetProvider.close();
        }
    }

    /**
     * 1. Clean offset info in ms (s3 tvf)
     * 2. Clean chunk info in meta table (jdbc)
     */
    public void cleanup() throws JobException {
        log.info("cleanup streaming job {}", getJobId());
        closeOffsetProvider();

        // s3 tvf clean offset
        if (isTvfJob() && Config.isCloudMode()) {
            Cloud.DeleteStreamingJobResponse resp = null;
            try {
                Cloud.DeleteStreamingJobRequest req = Cloud.DeleteStreamingJobRequest.newBuilder()
                        .setCloudUniqueId(Config.cloud_unique_id)
                        .setDbId(getDbId())
                        .setJobId(getJobId())
                        .build();
                resp = MetaServiceProxy.getInstance().deleteStreamingJob(req);
                if (resp.getStatus().getCode() != Cloud.MetaServiceCode.OK) {
                    log.warn("failed to delete streaming job, response: {}", resp);
                    throw new JobException("deleteJobKey failed for jobId=%s, dbId=%s, status=%s",
                            getJobId(), getDbId(), resp.getStatus());
                }
            } catch (RpcException e) {
                log.warn("failed to delete streaming job {}", resp, e);
            }
        }

        if (this.offsetProvider instanceof JdbcSourceOffsetProvider) {
            // Best-effort refresh; don't block DROP JOB if SSL cert resolution fails.
            try {
                offsetProvider.ensureInitialized(getJobId(), getProviderProps());
            } catch (JobException ex) {
                log.warn("refresh provider props before cleanMeta failed, job id: {}", getJobId(), ex);
            }
            long runtimeBackendId = runningStreamTask != null ? runningStreamTask.getRunningBackendId() : -1;
            ((JdbcSourceOffsetProvider) this.offsetProvider).cleanMeta(getJobId(), runtimeBackendId);
        }
    }
}
