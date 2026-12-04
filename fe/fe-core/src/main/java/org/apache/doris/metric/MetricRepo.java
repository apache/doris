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

package org.apache.doris.metric;

import org.apache.doris.alter.Alter;
import org.apache.doris.alter.AlterJobV2.JobType;
import org.apache.doris.catalog.Database;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.TabletSlidingWindowAccessStats;
import org.apache.doris.changelog.ChangelogMonitorSnapshot;
import org.apache.doris.cloud.CloudWarmUpJob;
import org.apache.doris.cloud.JobWarmUpStats;
import org.apache.doris.cloud.catalog.CloudTabletRebalancer;
import org.apache.doris.cloud.system.CloudSystemInfoService;
import org.apache.doris.common.Config;
import org.apache.doris.common.InternalErrorCode;
import org.apache.doris.common.Pair;
import org.apache.doris.common.ThreadPoolManager;
import org.apache.doris.common.Version;
import org.apache.doris.common.util.NetUtils;
import org.apache.doris.datasource.ExternalResourceReclaimer;
import org.apache.doris.job.common.JobStatus;
import org.apache.doris.job.common.TaskStatus;
import org.apache.doris.job.extensions.insert.streaming.StreamingInsertJob;
import org.apache.doris.job.extensions.insert.streaming.StreamingJobStatistic;
import org.apache.doris.job.extensions.mtmv.MTMVTask;
import org.apache.doris.load.EtlJobType;
import org.apache.doris.load.loadv2.JobState;
import org.apache.doris.load.loadv2.LoadManager;
import org.apache.doris.load.routineload.RoutineLoadJob;
import org.apache.doris.load.routineload.RoutineLoadManager;
import org.apache.doris.load.routineload.RoutineLoadStatistic;
import org.apache.doris.metric.Metric.MetricUnit;
import org.apache.doris.monitor.jvm.JvmService;
import org.apache.doris.monitor.jvm.JvmStats;
import org.apache.doris.mtmv.MTMVPartitionInfo.MTMVPartitionType;
import org.apache.doris.mtmv.MTMVRefreshEnum.RefreshMethod;
import org.apache.doris.mtmv.MTMVRefreshEnum.RefreshTrigger;
import org.apache.doris.mtmv.MTMVUtil;
import org.apache.doris.mtmv.ivm.IvmRefreshMethod;
import org.apache.doris.mysql.privilege.Auth;
import org.apache.doris.nereids.NereidsPlanner;
import org.apache.doris.persist.EditLog;
import org.apache.doris.qe.QeProcessorImpl;
import org.apache.doris.service.ExecuteEnv;
import org.apache.doris.system.Backend;
import org.apache.doris.system.SystemInfoService;
import org.apache.doris.transaction.TransactionStatus;

import com.codahale.metrics.Histogram;
import com.codahale.metrics.MetricRegistry;
import com.google.common.base.Strings;
import com.google.common.collect.Maps;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.SortedMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.function.Predicate;
import java.util.function.Supplier;
import java.util.function.ToLongFunction;

public final class MetricRepo {
    private static final Logger LOG = LogManager.getLogger(MetricRepo.class);

    // METRIC_REGISTER is only used for histogram metrics
    public static final MetricRegistry METRIC_REGISTER = new MetricRegistry();
    public static final DorisMetricRegistry DORIS_METRIC_REGISTER = new DorisMetricRegistry();

    public static volatile boolean isInit = false;
    public static final SystemMetrics SYSTEM_METRICS = new SystemMetrics();

    public static final String TABLET_NUM = "tablet_num";
    public static final String TABLET_MAX_COMPACTION_SCORE = "tablet_max_compaction_score";
    public static final String TABLET_ACCESS_RECENT = "tablet_access_recent";
    public static final String TABLET_ACCESS_TOTAL = "tablet_access_total";

    public static final String STREAMING_JOB_PER_JOB_SCANNED_ROWS = "streaming_job_per_job_scanned_rows";
    public static final String STREAMING_JOB_PER_JOB_LOAD_BYTES = "streaming_job_per_job_load_bytes";
    public static final String STREAMING_JOB_PER_JOB_FILTERED_ROWS = "streaming_job_per_job_filtered_rows";
    public static final String STREAMING_JOB_PER_JOB_SUCCEED_TASK_COUNT = "streaming_job_per_job_succeed_task_count";
    public static final String STREAMING_JOB_PER_JOB_FAILED_TASK_COUNT = "streaming_job_per_job_failed_task_count";
    public static final String STREAMING_JOB_PER_JOB_LAG_BYTES = "streaming_job_per_job_lag_bytes";
    public static final String STREAMING_JOB_PER_JOB_LAG_MESSAGES = "streaming_job_per_job_lag_messages";
    public static final String STREAMING_JOB_PER_JOB_LAST_SOURCE_EVENT_TIMESTAMP_SECONDS =
            "streaming_job_per_job_last_source_event_timestamp_seconds";
    public static final String STREAMING_JOB_PER_JOB_LAST_TASK_SUCCESS_TIME_SECONDS =
            "streaming_job_per_job_last_task_success_time_seconds";
    public static final String ROUTINE_LOAD_PER_JOB_TOTAL_ROWS = "routine_load_per_job_total_rows";
    public static final String ROUTINE_LOAD_PER_JOB_ERROR_ROWS = "routine_load_per_job_error_rows";
    public static final String ROUTINE_LOAD_PER_JOB_RECEIVED_BYTES = "routine_load_per_job_received_bytes";
    public static final String ROUTINE_LOAD_PER_JOB_TASK_EXECUTE_TIME =
            "routine_load_per_job_task_execute_time";
    public static final String ROUTINE_LOAD_PER_JOB_TASK_EXECUTE_COUNT =
            "routine_load_per_job_task_execute_count";
    public static final String ROUTINE_LOAD_PER_JOB_PROGRESS = "routine_load_per_job_progress";
    public static final String ROUTINE_LOAD_PER_JOB_LAG = "routine_load_per_job_lag";
    public static final String ROUTINE_LOAD_PER_JOB_ABORT_TASK_NUM = "routine_load_per_job_abort_task_num";
    public static final String CLOUD_TAG = "cloud";

    public static LongCounterMetric COUNTER_REQUEST_ALL;
    public static LongCounterMetric COUNTER_QUERY_ALL;
    public static LongCounterMetric COUNTER_QUERY_ERR;
    public static LongCounterMetric COUNTER_SECONDARY_PASSWORD_AUTH;
    public static LongCounterMetric COUNTER_SPARK_DIALECT_CONVERT_SUCCESS;
    public static LongCounterMetric COUNTER_SPARK_DIALECT_INVALID_SYNTAX;
    public static LongCounterMetric COUNTER_SPARK_DIALECT_UNSUPPORTED;
    public static LongCounterMetric COUNTER_SPARK_DIALECT_CONVERTER_ERROR;
    public static LongCounterMetric COUNTER_SPARK_DIALECT_NATIVE_ROUTE;
    public static LongCounterMetric COUNTER_QUERY_SLOW;
    public static LongCounterMetric COUNTER_QUERY_TABLE;
    public static LongCounterMetric COUNTER_QUERY_OLAP_TABLE;
    public static LongCounterMetric COUNTER_QUERY_HIVE_TABLE;
    public static LongCounterMetric COUNTER_CLONE_BYTES_LOCAL_AZ;
    public static LongCounterMetric COUNTER_CLONE_BYTES_CROSS_AZ;
    public static LongCounterMetric COUNTER_CLONE_CROSS_AZ_SLOT_FULL;
    public static LongCounterMetric COUNTER_CLONE_CROSS_AZ_NO_LOCAL;

    public static LongCounterMetric HTTP_COUNTER_COPY_INFO_UPLOAD_REQUEST;
    public static LongCounterMetric HTTP_COUNTER_COPY_INFO_UPLOAD_ERR;
    public static LongCounterMetric HTTP_COUNTER_COPY_INFO_QUERY_REQUEST;
    public static LongCounterMetric HTTP_COUNTER_COPY_INFO_QUERY_ERR;

    public static AutoMappedMetric<LongCounterMetric> USER_COUNTER_QUERY_ALL;
    public static AutoMappedMetric<LongCounterMetric> USER_COUNTER_QUERY_ERR;
    public static Histogram HISTO_QUERY_LATENCY;
    public static AutoMappedMetric<HistogramMetric> USER_HISTO_QUERY_LATENCY;
    public static AutoMappedMetric<GaugeMetricImpl<Long>> USER_GAUGE_QUERY_INSTANCE_NUM;
    public static AutoMappedMetric<GaugeMetricImpl<Integer>> USER_GAUGE_CONNECTIONS;
    public static AutoMappedMetric<GaugeMetricImpl<Long>> USER_GAUGE_CONNECTION_MAX;
    public static GaugeMetric<Integer> GAUGE_ARROW_FLIGHT_CONNECTIONS;
    public static GaugeMetric<Integer> GAUGE_ARROW_FLIGHT_CONNECTION_MAX;
    public static GaugeMetric<Integer> GAUGE_CONNECTION_MAX;
    public static AutoMappedMetric<LongCounterMetric> USER_COUNTER_QUERY_INSTANCE_BEGIN;
    public static AutoMappedMetric<LongCounterMetric> BE_COUNTER_QUERY_RPC_ALL;
    public static AutoMappedMetric<LongCounterMetric> BE_COUNTER_QUERY_RPC_FAILED;
    public static AutoMappedMetric<LongCounterMetric> BE_COUNTER_QUERY_RPC_SIZE;
    // sql cache
    public static GaugeMetric<Long> GAUGE_SQL_CACHE_NUM;
    public static LongCounterMetric COUNTER_SQL_CACHE_ADDED;
    public static LongCounterMetric COUNTER_SQL_CACHE_HIT;
    public static LongCounterMetric COUNTER_SQL_SQL_CACHE_TOTAL_SEARCH_TIMES;

    private static final Map<String, CloudWarmUpSyncJobGauge> CLOUD_WARM_UP_SYNC_JOB_METRICS =
            new ConcurrentHashMap<>();

    public static LongCounterMetric COUNTER_UPDATE_TABLET_STAT_FAILED;

    public static GaugeMetric<Long> GAUGE_TABLET_ACCESS_RECENT;
    public static GaugeMetric<Long> GAUGE_TABLET_ACCESS_TOTAL;

    public static LongCounterMetric COUNTER_EDIT_LOG_WRITE;
    public static LongCounterMetric COUNTER_EDIT_LOG_READ;
    public static LongCounterMetric COUNTER_EDIT_LOG_CURRENT;
    public static LongCounterMetric COUNTER_EDIT_LOG_SIZE_BYTES;
    public static LongCounterMetric COUNTER_CURRENT_EDIT_LOG_SIZE_BYTES;
    public static LongCounterMetric COUNTER_EDIT_LOG_CLEAN_SUCCESS;
    public static LongCounterMetric COUNTER_EDIT_LOG_CLEAN_FAILED;
    public static LongCounterMetric COUNTER_LARGE_EDIT_LOG;

    public static Histogram HISTO_EDIT_LOG_WRITE_LATENCY;
    public static Histogram HISTO_JOURNAL_WRITE_LATENCY;
    public static Histogram HISTO_JOURNAL_BATCH_SIZE;
    public static Histogram HISTO_JOURNAL_BATCH_DATA_SIZE;
    public static Histogram HISTO_HTTP_COPY_INTO_UPLOAD_LATENCY;
    public static Histogram HISTO_HTTP_COPY_INTO_QUERY_LATENCY;

    public static LongCounterMetric COUNTER_IMAGE_WRITE_SUCCESS;
    public static LongCounterMetric COUNTER_IMAGE_WRITE_FAILED;
    public static LongCounterMetric COUNTER_IMAGE_PUSH_SUCCESS;
    public static LongCounterMetric COUNTER_IMAGE_PUSH_FAILED;
    public static LongCounterMetric COUNTER_IMAGE_CLEAN_SUCCESS;
    public static LongCounterMetric COUNTER_IMAGE_CLEAN_FAILED;

    public static LongCounterMetric COUNTER_TXN_REJECT;
    public static LongCounterMetric COUNTER_TXN_BEGIN;
    public static LongCounterMetric COUNTER_TXN_FAILED;
    public static LongCounterMetric COUNTER_TXN_SUCCESS;
    public static Histogram HISTO_TXN_EXEC_LATENCY;
    public static Histogram HISTO_TXN_PUBLISH_LATENCY;
    public static AutoMappedMetric<GaugeMetricImpl<Long>> DB_GAUGE_TXN_NUM;
    public static AutoMappedMetric<GaugeMetricImpl<Long>> DB_GAUGE_PUBLISH_TXN_NUM;

    public static LongCounterMetric COUNTER_ROUTINE_LOAD_ROWS;
    public static LongCounterMetric COUNTER_ROUTINE_LOAD_RECEIVED_BYTES;
    public static LongCounterMetric COUNTER_ROUTINE_LOAD_ERROR_ROWS;

    public static GaugeMetric<Long> GAUGE_ROUTINE_LOAD_PROGRESS;
    public static GaugeMetric<Long> GAUGE_ROUTINE_LOAD_LAG;
    public static GaugeMetric<Long> GAUGE_ROUTINE_LOAD_ABORT_TASK_NUM;
    public static LongCounterMetric COUNTER_ROUTINE_LOAD_GET_META_LANTENCY;
    public static LongCounterMetric COUNTER_ROUTINE_LOAD_GET_META_COUNT;
    public static LongCounterMetric COUNTER_ROUTINE_LOAD_GET_META_FAIL_COUNT;
    public static LongCounterMetric COUNTER_ROUTINE_LOAD_TASK_EXECUTE_TIME;
    public static LongCounterMetric COUNTER_ROUTINE_LOAD_TASK_EXECUTE_COUNT;

    // Streaming job
    public static LongCounterMetric COUNTER_STREAMING_JOB_GET_META_LANTENCY;
    public static LongCounterMetric COUNTER_STREAMING_JOB_GET_META_COUNT;
    public static LongCounterMetric COUNTER_STREAMING_JOB_GET_META_FAIL_COUNT;
    public static LongCounterMetric COUNTER_STREAMING_JOB_TASK_EXECUTE_TIME;
    public static LongCounterMetric COUNTER_STREAMING_JOB_TASK_EXECUTE_COUNT;
    public static LongCounterMetric COUNTER_STREAMING_JOB_TASK_FAILED_COUNT;
    public static LongCounterMetric COUNTER_STREAMING_JOB_TOTAL_ROWS;
    public static LongCounterMetric COUNTER_STREAMING_JOB_FILTER_ROWS;
    public static LongCounterMetric COUNTER_STREAMING_JOB_LOAD_BYTES;

    public static LongCounterMetric COUNTER_HIT_SQL_BLOCK_RULE;

    public static AutoMappedMetric<LongCounterMetric> THRIFT_COUNTER_RPC_ALL;
    public static AutoMappedMetric<LongCounterMetric> THRIFT_COUNTER_RPC_LATENCY;

    // following metrics will be updated by metric calculator
    public static GaugeMetricImpl<Double> GAUGE_QUERY_PER_SECOND;
    public static GaugeMetricImpl<Double> GAUGE_REQUEST_PER_SECOND;
    public static GaugeMetricImpl<Double> GAUGE_QUERY_ERR_RATE;
    public static GaugeMetricImpl<Double> GAUGE_QUERY_SLOW_RATE;
    public static GaugeMetricImpl<Long> GAUGE_MAX_TABLET_COMPACTION_SCORE;

    public static Histogram HISTO_COMMIT_AND_PUBLISH_LATENCY;

    public static Histogram HISTO_GET_DELETE_BITMAP_UPDATE_LOCK_LATENCY;
    public static Histogram HISTO_GET_COMMIT_LOCK_LATENCY;
    public static Histogram HISTO_CALCULATE_DELETE_BITMAP_LATENCY;
    public static Histogram HISTO_COMMIT_TO_MS_LATENCY;

    // Catlaog/Database/Table num
    public static GaugeMetric<Integer> GAUGE_CATALOG_NUM;
    public static GaugeMetric<Integer> GAUGE_INTERNAL_DATABASE_NUM;
    public static GaugeMetric<Integer> GAUGE_INTERNAL_TABLE_NUM;

    // PLAN
    public static GaugeMetric<Long> GAUGE_PLAN_NUM;
    public static Histogram HISTO_PLAN_PARSE_DURATION;
    public static Histogram HISTO_PLAN_ANALYZE_DURATION;
    public static Histogram HISTO_PLAN_REWRITE_DURATION;
    public static Histogram HISTO_PLAN_FOLD_CONST_BY_BE_DURATION;
    public static Histogram HISTO_PLAN_OPTIMIZE_DURATION;
    public static Histogram HISTO_PLAN_TRANSLATE_DURATION;
    public static Histogram HISTO_PLAN_INIT_SCAN_NODE_DURATION;
    public static Histogram HISTO_PLAN_FINALIZE_SCAN_NODE_DURATION;
    public static Histogram HISTO_PLAN_CREATE_SCAN_RANGE_DURATION;
    public static Histogram HISTO_PLAN_DISTRIBUTE_DURATION;
    public static Histogram HISTO_PLAN_DURATION;
    public static Histogram HISTO_PLAN_EXTERNAL_CATALOG_META_DURATION;
    public static Histogram HISTO_PLAN_EXTERNAL_TVF_INIT_DURATION;
    public static Histogram HISTO_PLAN_LOCK_TABLES_DURATION;
    public static Histogram HISTO_PLAN_PARTITION_PRUNE_DURATION;
    public static Histogram HISTO_PLAN_CLOUD_META_DURATION;
    public static Histogram HISTO_PLAN_MATERIALIZED_VIEW_REWRITE_DURATION;

    // MTMV
    public static Histogram HISTO_ASYNC_MATERIALIZED_VIEW_TASK_DURATION;
    public static LongCounterMetric COUNTER_ASYNC_MATERIALIZED_VIEW_TASK_SUCCESS_NUM;
    public static LongCounterMetric COUNTER_ASYNC_MATERIALIZED_VIEW_TASK_FAILED_NUM;
    public static LongCounterMetric COUNTER_ASYNC_MATERIALIZED_VIEW_TASK_SKIP_NUM;
    public static GaugeMetric<Integer> GAUGE_ASYNC_MATERIALIZED_VIEW_TASK_RUNNING_NUM;
    public static GaugeMetric<Integer> GAUGE_ASYNC_MATERIALIZED_VIEW_TASK_PENDING_NUM;

    // The refresh tasks of IVM materialized views, counted on the Master as each one ends.
    // The result label of COUNTER_IVM_REFRESH_TASKS: no_change is a SUCCESS that committed nothing.
    public static final String IVM_REFRESH_RESULT_SUCCESS = "success";
    public static final String IVM_REFRESH_RESULT_NO_CHANGE = "no_change";
    public static final String IVM_REFRESH_RESULT_FAILED = "failed";
    public static final String IVM_REFRESH_RESULT_CANCELED = "canceled";
    // by result, then by IvmRefreshMethod
    public static Map<String, Map<IvmRefreshMethod, LongCounterMetric>> COUNTER_IVM_REFRESH_TASKS;
    public static Map<IvmRefreshMethod, DoubleCounterMetric> COUNTER_IVM_REFRESH_DURATION_SECONDS;
    // by MTMVTask.IVM_FALLBACK_REASONS and MTMVTask.IVM_FAILURE_REASONS
    public static Map<String, LongCounterMetric> COUNTER_IVM_FALLBACKS;
    public static Map<String, LongCounterMetric> COUNTER_IVM_REFRESH_FAILURES;
    public static LongCounterMetric COUNTER_IVM_SCHEDULE_REJECTED;

    // Statistics
    public static GaugeMetric<Double> GAUGE_STATISTICS_UNHEALTHY_TABLE_RATE;
    public static GaugeMetric<Double> GAUGE_STATISTICS_UNHEALTHY_COLUMN_RATE;
    public static GaugeMetric<Integer> GAUGE_STATISTICS_UNHEALTHY_TABLE_NUM;
    public static GaugeMetric<Integer> GAUGE_STATISTICS_UNHEALTHY_COLUMN_NUM;
    public static GaugeMetric<Integer> GAUGE_STATISTICS_HIGH_PRIORITY_QUEUE_LENGTH;
    public static GaugeMetric<Integer> GAUGE_STATISTICS_MID_PRIORITY_QUEUE_LENGTH;
    public static GaugeMetric<Integer> GAUGE_STATISTICS_LOW_PRIORITY_QUEUE_LENGTH;
    public static GaugeMetric<Integer> GAUGE_STATISTICS_VERY_LOW_PRIORITY_QUEUE_LENGTH;
    public static GaugeMetric<Integer> GAUGE_STATISTICS_NOT_ANALYZED_TABLE_NUM;
    public static GaugeMetric<Integer> GAUGE_STATISTICS_EMPTY_TABLE_NUM;
    public static LongCounterMetric COUNTER_STATISTICS_SUCCEED_ANALYZE_JOB;
    public static LongCounterMetric COUNTER_STATISTICS_FAILED_ANALYZE_JOB;
    public static LongCounterMetric COUNTER_STATISTICS_SUCCEED_ANALYZE_TASK;
    public static LongCounterMetric COUNTER_STATISTICS_FAILED_ANALYZE_TASK;
    public static LongCounterMetric COUNTER_STATISTICS_INVALID_STATS;

    // Table/Partition/Tablet DataSize
    public static GaugeMetricImpl<Long> GAUGE_MAX_TABLE_SIZE_BYTES;
    public static GaugeMetricImpl<Long> GAUGE_MAX_PARTITION_SIZE_BYTES;
    public static GaugeMetricImpl<Long> GAUGE_MAX_TABLET_SIZE_BYTES;
    public static GaugeMetricImpl<Long> GAUGE_MIN_TABLE_SIZE_BYTES;
    public static GaugeMetricImpl<Long> GAUGE_MIN_PARTITION_SIZE_BYTES;
    public static GaugeMetricImpl<Long> GAUGE_MIN_TABLET_SIZE_BYTES;
    public static GaugeMetricImpl<Long> GAUGE_AVG_TABLE_SIZE_BYTES;
    public static GaugeMetricImpl<Long> GAUGE_AVG_PARTITION_SIZE_BYTES;
    public static GaugeMetricImpl<Long> GAUGE_AVG_TABLET_SIZE_BYTES;

    // Partition near-limit warnings (gauges: current number of tables near the partition limit)
    public static GaugeMetricImpl<Long> GAUGE_AUTO_PARTITION_NEAR_LIMIT;
    public static GaugeMetricImpl<Long> GAUGE_DYNAMIC_PARTITION_NEAR_LIMIT;

    // Agent task
    public static LongCounterMetric COUNTER_AGENT_TASK_REQUEST_TOTAL;
    public static AutoMappedMetric<LongCounterMetric> COUNTER_AGENT_TASK_TOTAL;
    public static AutoMappedMetric<LongCounterMetric> COUNTER_AGENT_TASK_RESEND_TOTAL;

    public static AutoMappedMetric<LongCounterMetric> COUNTER_CONNECTOR_WRITE_EVENTS;

    // TSO
    public static LongCounterMetric COUNTER_TSO_CLOCK_DRIFT_DETECTED;
    public static LongCounterMetric COUNTER_TSO_CLOCK_BACKWARD_DETECTED;
    public static LongCounterMetric COUNTER_TSO_CLOCK_CALCULATED;
    public static LongCounterMetric COUNTER_TSO_CLOCK_UPDATED;
    public static LongCounterMetric COUNTER_TSO_CLOCK_UPDATE_FAILED;
    public static LongCounterMetric COUNTER_TSO_CLOCK_GET_SUCCESS;
    public static LongCounterMetric COUNTER_TSO_STATE_PERSISTED;
    public static LongCounterMetric COUNTER_TSO_STATE_PERSIST_FAILED;
    public static Histogram HISTO_TSO_STATE_PERSIST_LATENCY;

    private static Map<Pair<EtlJobType, JobState>, Long> loadJobNum = Maps.newHashMap();

    private static final ScheduledThreadPoolExecutor metricTimer = ThreadPoolManager.newDaemonScheduledThreadPool(1,
            "metric-timer-pool", true);
    private static final MetricCalculator metricCalculator = new MetricCalculator();
    private static final long VERSION_METRIC_COMPONENT_BASE = 100L;

    static long encodeVersionMetricValue(int major, int minor, int patch, int hotfix) {
        int[] components = {major, minor, patch, hotfix};
        for (int component : components) {
            if (component < 0 || component >= VERSION_METRIC_COMPONENT_BASE) {
                throw new IllegalArgumentException("version metric components must be between 0 and 99");
            }
        }

        // Each component is one base-100 digit: 26.0.1.0 becomes 26000100.
        return (((major * VERSION_METRIC_COMPONENT_BASE + minor) * VERSION_METRIC_COMPONENT_BASE + patch)
                * VERSION_METRIC_COMPONENT_BASE + hotfix);
    }

    private static void addExternalResourceCleanupGauge(String name, MetricUnit unit, Supplier<Long> value) {
        DORIS_METRIC_REGISTER.addMetrics(new GaugeMetric<Long>("external_resource_cleanup_" + name,
                unit, "External resource cleanup " + name) {
            @Override
            public Long getValue() {
                return value.get();
            }
        });
    }

    // init() should only be called after catalog is constructed.
    public static synchronized void init() {
        if (isInit) {
            return;
        }

        // version
        GaugeMetric<Long> feVersion = new GaugeMetric<Long>("version", MetricUnit.NOUNIT, "") {
            @Override
            public Long getValue() {
                try {
                    return encodeVersionMetricValue(Version.DORIS_BUILD_VERSION_MAJOR,
                            Version.DORIS_BUILD_VERSION_MINOR, Version.DORIS_BUILD_VERSION_PATCH,
                            Version.DORIS_BUILD_VERSION_HOTFIX);
                } catch (Throwable t) {
                    LOG.warn("failed to init version metrics", t);
                    return 0L;
                }
            }
        };
        feVersion.addLabel(new MetricLabel("version", Version.DORIS_BUILD_VERSION));
        feVersion.addLabel(new MetricLabel("major", String.valueOf(Version.DORIS_BUILD_VERSION_MAJOR)));
        feVersion.addLabel(new MetricLabel("minor", String.valueOf(Version.DORIS_BUILD_VERSION_MINOR)));
        feVersion.addLabel(new MetricLabel("patch", String.valueOf(Version.DORIS_BUILD_VERSION_PATCH)));
        feVersion.addLabel(new MetricLabel("hotfix", String.valueOf(Version.DORIS_BUILD_VERSION_HOTFIX)));
        feVersion.addLabel(new MetricLabel("short_hash", Version.DORIS_BUILD_SHORT_HASH));
        DORIS_METRIC_REGISTER.addMetrics(feVersion);

        // load jobs
        for (EtlJobType jobType : EtlJobType.values()) {
            if (jobType == EtlJobType.UNKNOWN) {
                continue;
            }
            for (JobState state : JobState.values()) {
                GaugeMetric<Long> gauge = new GaugeMetric<Long>("job", MetricUnit.NOUNIT, "job statistics") {
                    @Override
                    public Long getValue() {
                        if (!Env.getCurrentEnv().isMaster()) {
                            return 0L;
                        }
                        return MetricRepo.getLoadJobNum(jobType, state);
                    }
                };
                gauge.addLabel(new MetricLabel("job", "load")).addLabel(new MetricLabel("type", jobType.name()))
                        .addLabel(new MetricLabel("state", state.name()));
                DORIS_METRIC_REGISTER.addMetrics(gauge);
            }
        }

        initRoutineLoadJobMetrics();
        initStreamingJobMetrics();

        // running alter job
        Alter alter = Env.getCurrentEnv().getAlterInstance();
        for (JobType jobType : JobType.values()) {
            if (jobType != JobType.SCHEMA_CHANGE && jobType != JobType.ROLLUP) {
                continue;
            }

            GaugeMetric<Long> gauge = new GaugeMetric<Long>("job", MetricUnit.NOUNIT, "job statistics") {
                @Override
                public Long getValue() {
                    if (!Env.getCurrentEnv().isMaster()) {
                        return 0L;
                    }
                    if (jobType == JobType.SCHEMA_CHANGE) {
                        return alter.getSchemaChangeHandler()
                                .getAlterJobV2Num(org.apache.doris.alter.AlterJobV2.JobState.RUNNING);
                    } else {
                        return alter.getMaterializedViewHandler().getAlterJobV2Num(
                                org.apache.doris.alter.AlterJobV2.JobState.RUNNING);
                    }
                }
            };
            gauge.addLabel(new MetricLabel("job", "alter")).addLabel(new MetricLabel("type", jobType.name()))
                    .addLabel(new MetricLabel("state", "running"));
            DORIS_METRIC_REGISTER.addMetrics(gauge);
        }

        // capacity
        generateBackendsTabletMetrics();

        // tablet sliding window access stats
        GAUGE_TABLET_ACCESS_RECENT = new GaugeMetric<Long>(TABLET_ACCESS_RECENT, MetricUnit.REQUESTS,
                "total tablet access count within sliding window") {
            @Override
            public Long getValue() {
                if (!Env.getCurrentEnv().isMaster()) {
                    return 0L;
                }
                if (!Config.enable_active_tablet_sliding_window_access_stats) {
                    return 0L;
                }
                return TabletSlidingWindowAccessStats.getInstance().getRecentAccessCountInWindow();
            }
        };
        DORIS_METRIC_REGISTER.addMetrics(GAUGE_TABLET_ACCESS_RECENT);

        GAUGE_TABLET_ACCESS_TOTAL = new GaugeMetric<Long>(TABLET_ACCESS_TOTAL, MetricUnit.REQUESTS,
                "total tablet access count since FE start") {
            @Override
            public Long getValue() {
                if (!Env.getCurrentEnv().isMaster()) {
                    return 0L;
                }
                if (!Config.enable_active_tablet_sliding_window_access_stats) {
                    return 0L;
                }
                return TabletSlidingWindowAccessStats.getInstance().getTotalAccessCount();
            }
        };
        DORIS_METRIC_REGISTER.addMetrics(GAUGE_TABLET_ACCESS_TOTAL);

        // connections
        USER_GAUGE_CONNECTIONS = addLabeledMetrics("user", () ->
                new GaugeMetricImpl<>("connection_total", MetricUnit.CONNECTIONS,
                        "total connections", 0));
        USER_GAUGE_CONNECTION_MAX = addLabeledMetrics("user", () ->
                new GaugeMetricImpl<>("user_connection_max", MetricUnit.CONNECTIONS,
                        "max connections for single user", 0L));
        GaugeMetric<Integer> connections = new GaugeMetric<Integer>("connection_total",
                MetricUnit.CONNECTIONS, "total connections") {
            @Override
            public Integer getValue() {
                ExecuteEnv.getInstance().getScheduler().getUserConnectionMap()
                        .forEach((k, v) -> USER_GAUGE_CONNECTIONS.getOrAdd(k).setValue(v.get()));
                return ExecuteEnv.getInstance().getScheduler().getConnectionNum();
            }
        };
        DORIS_METRIC_REGISTER.addMetrics(connections);
        // Arrow Flight SQL sessions are connections of the one pool: they are counted in
        // connection_total and held to connection_max, and these two report their share of it.
        GAUGE_ARROW_FLIGHT_CONNECTIONS = new GaugeMetric<Integer>("arrow_flight_connection_total",
                MetricUnit.CONNECTIONS, "total arrow flight connections") {
            @Override
            public Integer getValue() {
                return ExecuteEnv.getInstance().getScheduler().getConnectPoolMgr().getFlightConnectionNum();
            }
        };
        DORIS_METRIC_REGISTER.addMetrics(GAUGE_ARROW_FLIGHT_CONNECTIONS);
        GAUGE_CONNECTION_MAX = new GaugeMetric<Integer>("connection_max",
                MetricUnit.CONNECTIONS, "max connections") {
            @Override
            public Integer getValue() {
                return ExecuteEnv.getInstance().getScheduler().getConnectPoolMgr().getMaxConnections();
            }
        };
        DORIS_METRIC_REGISTER.addMetrics(GAUGE_CONNECTION_MAX);
        GAUGE_ARROW_FLIGHT_CONNECTION_MAX = new GaugeMetric<Integer>("arrow_flight_connection_max",
                MetricUnit.CONNECTIONS, "max arrow flight connections") {
            @Override
            public Integer getValue() {
                return ExecuteEnv.getInstance().getScheduler().getConnectPoolMgr().getFlightMaxConnections();
            }
        };
        DORIS_METRIC_REGISTER.addMetrics(GAUGE_ARROW_FLIGHT_CONNECTION_MAX);
        syncUserConnectionMaxMetrics();

        // journal id
        GaugeMetric<Long> maxJournalId = new GaugeMetric<Long>("max_journal_id", MetricUnit.NOUNIT,
                "max journal id of this frontends") {
            @Override
            public Long getValue() {
                EditLog editLog = Env.getCurrentEnv().getEditLog();
                if (editLog == null) {
                    return -1L;
                }
                return editLog.getMaxJournalId();
            }
        };
        DORIS_METRIC_REGISTER.addMetrics(maxJournalId);

        // scheduled tablet num
        GaugeMetric<Long> scheduledTabletNum = new GaugeMetric<Long>("scheduled_tablet_num", MetricUnit.NOUNIT,
                "number of tablets being scheduled") {
            @Override
            public Long getValue() {
                if (!Env.getCurrentEnv().isMaster()) {
                    return 0L;
                }
                return (long) Env.getCurrentEnv().getTabletScheduler().getTotalNum();
            }
        };
        DORIS_METRIC_REGISTER.addMetrics(scheduledTabletNum);

        // txn status
        for (TransactionStatus status : TransactionStatus.values()) {
            GaugeMetric<Long> gauge = new GaugeMetric<Long>("txn_status", MetricUnit.NOUNIT, "txn statistics") {
                @Override
                public Long getValue() {
                    if (!Env.getCurrentEnv().isMaster()) {
                        return 0L;
                    }
                    return Env.getCurrentGlobalTransactionMgr().getTxnNumByStatus(status);
                }
            };
            gauge.addLabel(new MetricLabel("type", status.name().toLowerCase()));
            DORIS_METRIC_REGISTER.addMetrics(gauge);
        }

        // qps, rps and error rate
        // these metrics should be set an init value, in case that metric calculator is not running
        GAUGE_QUERY_PER_SECOND = new GaugeMetricImpl<>("qps", MetricUnit.NOUNIT, "query per second", 0.0);
        DORIS_METRIC_REGISTER.addMetrics(GAUGE_QUERY_PER_SECOND);
        GAUGE_REQUEST_PER_SECOND = new GaugeMetricImpl<>("rps", MetricUnit.NOUNIT, "request per second", 0.0);
        DORIS_METRIC_REGISTER.addMetrics(GAUGE_REQUEST_PER_SECOND);
        GAUGE_QUERY_ERR_RATE = new GaugeMetricImpl<>("query_err_rate", MetricUnit.NOUNIT, "query error rate", 0.0);
        DORIS_METRIC_REGISTER.addMetrics(GAUGE_QUERY_ERR_RATE);
        GAUGE_QUERY_SLOW_RATE = new GaugeMetricImpl<>("query_slow_rate", MetricUnit.NOUNIT, "query slow rate", 0.0);
        DORIS_METRIC_REGISTER.addMetrics(GAUGE_QUERY_SLOW_RATE);
        GAUGE_MAX_TABLET_COMPACTION_SCORE = new GaugeMetricImpl<>("max_tablet_compaction_score", MetricUnit.NOUNIT,
                "max tablet compaction score of all backends", 0L);
        DORIS_METRIC_REGISTER.addMetrics(GAUGE_MAX_TABLET_COMPACTION_SCORE);

        // query
        COUNTER_REQUEST_ALL = new LongCounterMetric("request_total", MetricUnit.REQUESTS, "total request");
        DORIS_METRIC_REGISTER.addMetrics(COUNTER_REQUEST_ALL);
        COUNTER_SPARK_DIALECT_CONVERT_SUCCESS = new LongCounterMetric("spark_dialect_convert_success",
                MetricUnit.REQUESTS, "successful Spark dialect conversions");
        DORIS_METRIC_REGISTER.addMetrics(COUNTER_SPARK_DIALECT_CONVERT_SUCCESS);
        COUNTER_SPARK_DIALECT_INVALID_SYNTAX = new LongCounterMetric("spark_dialect_invalid_syntax",
                MetricUnit.REQUESTS, "Spark dialect syntax failures");
        DORIS_METRIC_REGISTER.addMetrics(COUNTER_SPARK_DIALECT_INVALID_SYNTAX);
        COUNTER_SPARK_DIALECT_UNSUPPORTED = new LongCounterMetric("spark_dialect_unsupported",
                MetricUnit.REQUESTS, "unsupported Spark dialect features");
        DORIS_METRIC_REGISTER.addMetrics(COUNTER_SPARK_DIALECT_UNSUPPORTED);
        COUNTER_SPARK_DIALECT_CONVERTER_ERROR = new LongCounterMetric("spark_dialect_converter_error",
                MetricUnit.REQUESTS, "Spark dialect converter errors");
        DORIS_METRIC_REGISTER.addMetrics(COUNTER_SPARK_DIALECT_CONVERTER_ERROR);
        COUNTER_SPARK_DIALECT_NATIVE_ROUTE = new LongCounterMetric("spark_dialect_native_route",
                MetricUnit.REQUESTS, "statements routed to the native parser by Spark query-only dispatch");
        DORIS_METRIC_REGISTER.addMetrics(COUNTER_SPARK_DIALECT_NATIVE_ROUTE);
        COUNTER_QUERY_ALL = new LongCounterMetric("query_total", MetricUnit.REQUESTS, "total query");
        DORIS_METRIC_REGISTER.addMetrics(COUNTER_QUERY_ALL);
        COUNTER_QUERY_ERR = new LongCounterMetric("query_err", MetricUnit.REQUESTS, "total error query");
        DORIS_METRIC_REGISTER.addMetrics(COUNTER_QUERY_ERR);
        COUNTER_SECONDARY_PASSWORD_AUTH = new LongCounterMetric("secondary_password_auth_total",
                MetricUnit.REQUESTS, "total authentications with a retained secondary password");
        DORIS_METRIC_REGISTER.addMetrics(COUNTER_SECONDARY_PASSWORD_AUTH);
        COUNTER_QUERY_SLOW = new LongCounterMetric("query_slow", MetricUnit.REQUESTS, "total slow query");
        DORIS_METRIC_REGISTER.addMetrics(COUNTER_QUERY_SLOW);
        COUNTER_QUERY_TABLE = new LongCounterMetric("query_table", MetricUnit.REQUESTS, "total query from table");
        DORIS_METRIC_REGISTER.addMetrics(COUNTER_QUERY_TABLE);
        COUNTER_QUERY_OLAP_TABLE = new LongCounterMetric("query_olap_table", MetricUnit.REQUESTS,
                "total query from olap table");
        DORIS_METRIC_REGISTER.addMetrics(COUNTER_QUERY_OLAP_TABLE);
        COUNTER_QUERY_HIVE_TABLE = new LongCounterMetric("query_hive_table", MetricUnit.REQUESTS,
                "total query from hive table");
        DORIS_METRIC_REGISTER.addMetrics(COUNTER_QUERY_HIVE_TABLE);
        COUNTER_CLONE_BYTES_LOCAL_AZ = new LongCounterMetric("clone_bytes_local_az", MetricUnit.BYTES,
                "total clone bytes within the same tag.location");
        DORIS_METRIC_REGISTER.addMetrics(COUNTER_CLONE_BYTES_LOCAL_AZ);
        COUNTER_CLONE_BYTES_CROSS_AZ = new LongCounterMetric("clone_bytes_cross_az", MetricUnit.BYTES,
                "total clone bytes across different tag.location");
        DORIS_METRIC_REGISTER.addMetrics(COUNTER_CLONE_BYTES_CROSS_AZ);
        COUNTER_CLONE_CROSS_AZ_SLOT_FULL = new LongCounterMetric("clone_cross_az_slot_full", MetricUnit.BYTES,
                "total cross-AZ clone bytes caused by local source slot exhaustion");
        DORIS_METRIC_REGISTER.addMetrics(COUNTER_CLONE_CROSS_AZ_SLOT_FULL);
        COUNTER_CLONE_CROSS_AZ_NO_LOCAL = new LongCounterMetric("clone_cross_az_no_local", MetricUnit.BYTES,
                "total cross-AZ clone bytes caused by no local healthy source");
        DORIS_METRIC_REGISTER.addMetrics(COUNTER_CLONE_CROSS_AZ_NO_LOCAL);
        USER_COUNTER_QUERY_ALL = new AutoMappedMetric<>(name -> {
            LongCounterMetric userCountQueryAll = new LongCounterMetric("query_total", MetricUnit.REQUESTS,
                    "total query for single user");
            userCountQueryAll.addLabel(new MetricLabel("user", name));
            DORIS_METRIC_REGISTER.addMetrics(userCountQueryAll);
            return userCountQueryAll;
        });
        USER_COUNTER_QUERY_ERR = new AutoMappedMetric<>(name -> {
            LongCounterMetric userCountQueryErr = new LongCounterMetric("query_err", MetricUnit.REQUESTS,
                    "total error query for single user");
            userCountQueryErr.addLabel(new MetricLabel("user", name));
            DORIS_METRIC_REGISTER.addMetrics(userCountQueryErr);
            return userCountQueryErr;
        });
        HISTO_QUERY_LATENCY = METRIC_REGISTER.histogram(
                MetricRegistry.name("query", "latency", "ms"));
        USER_HISTO_QUERY_LATENCY = new AutoMappedMetric<>(name -> {
            List<MetricLabel> labels = Collections.singletonList(new MetricLabel("user", name));
            return new HistogramMetric(MetricRegistry.name("query", "latency", "ms"), labels);
        });
        DORIS_METRIC_REGISTER.addHistogramMetrics("user_query_latency", USER_HISTO_QUERY_LATENCY);
        USER_COUNTER_QUERY_INSTANCE_BEGIN = addLabeledMetrics("user", () ->
                new LongCounterMetric("query_instance_begin", MetricUnit.NOUNIT,
                        "number of query instance begin"));
        USER_GAUGE_QUERY_INSTANCE_NUM = addLabeledMetrics("user", () ->
                new GaugeMetricImpl<>("query_instance_num", MetricUnit.NOUNIT,
                        "number of running query instances of current user", 0L));
        GaugeMetric<Long> queryInstanceNum = new GaugeMetric<Long>("query_instance_num",
                MetricUnit.NOUNIT, "number of query instances of all current users") {
            @Override
            public Long getValue() {
                QeProcessorImpl qe = ((QeProcessorImpl) QeProcessorImpl.INSTANCE);
                long totalInstanceNum = 0;
                for (Map.Entry<String, Integer> e : qe.getInstancesNumPerUser().entrySet()) {
                    long value = e.getValue() == null ? 0L : e.getValue().longValue();
                    totalInstanceNum += value;
                    USER_GAUGE_QUERY_INSTANCE_NUM.getOrAdd(e.getKey()).setValue(value);
                }
                return totalInstanceNum;
            }
        };
        DORIS_METRIC_REGISTER.addMetrics(queryInstanceNum);
        BE_COUNTER_QUERY_RPC_ALL = addLabeledMetrics("be", () ->
                new LongCounterMetric("query_rpc_total", MetricUnit.NOUNIT, ""));
        BE_COUNTER_QUERY_RPC_FAILED = addLabeledMetrics("be", () ->
                new LongCounterMetric("query_rpc_failed", MetricUnit.NOUNIT, ""));
        BE_COUNTER_QUERY_RPC_SIZE = addLabeledMetrics("be", () ->
                new LongCounterMetric("query_rpc_size", MetricUnit.BYTES, ""));

        // sql cache
        GAUGE_SQL_CACHE_NUM = new GaugeMetric<Long>(
                "sql_cache_num",
                MetricUnit.NOUNIT, "Number of SQL cache") {
            @Override
            public Long getValue() {
                return Env.getCurrentEnv().getSqlCacheManager().getSqlCacheNum();
            }
        };
        DORIS_METRIC_REGISTER.addMetrics(GAUGE_SQL_CACHE_NUM);

        COUNTER_SQL_CACHE_ADDED = new LongCounterMetric("sql_cache_added", MetricUnit.REQUESTS,
                "Number of SQL cache added");
        DORIS_METRIC_REGISTER.addMetrics(COUNTER_SQL_CACHE_ADDED);

        COUNTER_SQL_CACHE_HIT = new LongCounterMetric("sql_cache_hit", MetricUnit.REQUESTS,
                "total hits query by sql cache");
        DORIS_METRIC_REGISTER.addMetrics(COUNTER_SQL_CACHE_HIT);

        COUNTER_SQL_SQL_CACHE_TOTAL_SEARCH_TIMES = new LongCounterMetric("sql_cache_total_search_times",
                MetricUnit.REQUESTS,
                "sql cache total search times");
        DORIS_METRIC_REGISTER.addMetrics(COUNTER_SQL_SQL_CACHE_TOTAL_SEARCH_TIMES);

        // edit log
        COUNTER_EDIT_LOG_WRITE = new LongCounterMetric("edit_log", MetricUnit.OPERATIONS,
                "counter of edit log write into bdbje");
        COUNTER_EDIT_LOG_WRITE.addLabel(new MetricLabel("type", "write"));
        DORIS_METRIC_REGISTER.addMetrics(COUNTER_EDIT_LOG_WRITE);
        COUNTER_EDIT_LOG_READ = new LongCounterMetric("edit_log", MetricUnit.OPERATIONS,
                "counter of edit log read from bdbje");
        COUNTER_EDIT_LOG_READ.addLabel(new MetricLabel("type", "read"));
        DORIS_METRIC_REGISTER.addMetrics(COUNTER_EDIT_LOG_READ);
        COUNTER_EDIT_LOG_CURRENT = new LongCounterMetric("edit_log", MetricUnit.OPERATIONS,
                "counter of current edit log in bdbje");
        COUNTER_EDIT_LOG_CURRENT.addLabel(new MetricLabel("type", "current"));
        DORIS_METRIC_REGISTER.addMetrics(COUNTER_EDIT_LOG_CURRENT);
        COUNTER_EDIT_LOG_SIZE_BYTES = new LongCounterMetric("edit_log", MetricUnit.BYTES,
                "size of accumulated edit log");
        COUNTER_EDIT_LOG_SIZE_BYTES.addLabel(new MetricLabel("type", "accumulated_bytes"));
        DORIS_METRIC_REGISTER.addMetrics(COUNTER_EDIT_LOG_SIZE_BYTES);
        COUNTER_CURRENT_EDIT_LOG_SIZE_BYTES = new LongCounterMetric("edit_log", MetricUnit.BYTES,
                "size of current edit log");
        COUNTER_CURRENT_EDIT_LOG_SIZE_BYTES.addLabel(new MetricLabel("type", "current_bytes"));
        DORIS_METRIC_REGISTER.addMetrics(COUNTER_CURRENT_EDIT_LOG_SIZE_BYTES);

        COUNTER_LARGE_EDIT_LOG = new LongCounterMetric("edit_log", MetricUnit.OPERATIONS,
                "counter of large edit log write into bdbje");
        COUNTER_LARGE_EDIT_LOG.addLabel(new MetricLabel("type", "large_write"));
        DORIS_METRIC_REGISTER.addMetrics(COUNTER_LARGE_EDIT_LOG);

        HISTO_EDIT_LOG_WRITE_LATENCY = METRIC_REGISTER.histogram(
                MetricRegistry.name("editlog", "write", "latency", "ms"));
        HISTO_JOURNAL_WRITE_LATENCY = METRIC_REGISTER.histogram(
                MetricRegistry.name("journal", "write", "latency", "ms"));
        HISTO_JOURNAL_BATCH_SIZE = METRIC_REGISTER.histogram(
                MetricRegistry.name("journal", "write", "batch_size"));
        HISTO_JOURNAL_BATCH_DATA_SIZE = METRIC_REGISTER.histogram(
                MetricRegistry.name("journal", "write", "batch_data_size"));

        // edit log clean
        COUNTER_EDIT_LOG_CLEAN_SUCCESS = new LongCounterMetric("edit_log_clean", MetricUnit.OPERATIONS,
                "counter of edit log succeed in cleaning");
        COUNTER_EDIT_LOG_CLEAN_SUCCESS.addLabel(new MetricLabel("type", "success"));
        DORIS_METRIC_REGISTER.addMetrics(COUNTER_EDIT_LOG_CLEAN_SUCCESS);
        COUNTER_EDIT_LOG_CLEAN_FAILED = new LongCounterMetric("edit_log_clean", MetricUnit.OPERATIONS,
                "counter of edit log failed to clean");
        COUNTER_EDIT_LOG_CLEAN_FAILED.addLabel(new MetricLabel("type", "failed"));
        DORIS_METRIC_REGISTER.addMetrics(COUNTER_EDIT_LOG_CLEAN_FAILED);

        // image generate
        COUNTER_IMAGE_WRITE_SUCCESS = new LongCounterMetric("image_write", MetricUnit.OPERATIONS,
                "counter of image succeed in write");
        COUNTER_IMAGE_WRITE_SUCCESS.addLabel(new MetricLabel("type", "success"));
        DORIS_METRIC_REGISTER.addMetrics(COUNTER_IMAGE_WRITE_SUCCESS);
        COUNTER_IMAGE_WRITE_FAILED = new LongCounterMetric("image_write", MetricUnit.OPERATIONS,
                "counter of image failed to write");
        COUNTER_IMAGE_WRITE_FAILED.addLabel(new MetricLabel("type", "failed"));
        DORIS_METRIC_REGISTER.addMetrics(COUNTER_IMAGE_WRITE_FAILED);

        COUNTER_IMAGE_PUSH_SUCCESS = new LongCounterMetric("image_push", MetricUnit.OPERATIONS,
                "counter of image succeeded in pushing to other frontends");
        COUNTER_IMAGE_PUSH_SUCCESS.addLabel(new MetricLabel("type", "success"));
        DORIS_METRIC_REGISTER.addMetrics(COUNTER_IMAGE_PUSH_SUCCESS);
        COUNTER_IMAGE_PUSH_FAILED = new LongCounterMetric("image_push", MetricUnit.OPERATIONS,
                "counter of image failed to other frontends");
        COUNTER_IMAGE_PUSH_FAILED.addLabel(new MetricLabel("type", "failed"));
        DORIS_METRIC_REGISTER.addMetrics(COUNTER_IMAGE_PUSH_FAILED);

        // image clean
        COUNTER_IMAGE_CLEAN_SUCCESS = new LongCounterMetric("image_clean", MetricUnit.OPERATIONS,
                "counter of image succeeded in cleaning");
        COUNTER_IMAGE_CLEAN_SUCCESS.addLabel(new MetricLabel("type", "success"));
        DORIS_METRIC_REGISTER.addMetrics(COUNTER_IMAGE_CLEAN_SUCCESS);
        COUNTER_IMAGE_CLEAN_FAILED = new LongCounterMetric("image_clean", MetricUnit.OPERATIONS,
                "counter of image failed to clean");
        COUNTER_IMAGE_CLEAN_FAILED.addLabel(new MetricLabel("type", "failed"));
        DORIS_METRIC_REGISTER.addMetrics(COUNTER_IMAGE_CLEAN_FAILED);

        // txn
        COUNTER_TXN_REJECT = new LongCounterMetric("txn_counter", MetricUnit.REQUESTS,
                "counter of rejected transactions");
        COUNTER_TXN_REJECT.addLabel(new MetricLabel("type", "reject"));
        DORIS_METRIC_REGISTER.addMetrics(COUNTER_TXN_REJECT);
        COUNTER_TXN_BEGIN = new LongCounterMetric("txn_counter", MetricUnit.REQUESTS,
                "counter of beginning transactions");
        COUNTER_TXN_BEGIN.addLabel(new MetricLabel("type", "begin"));
        DORIS_METRIC_REGISTER.addMetrics(COUNTER_TXN_BEGIN);
        COUNTER_TXN_SUCCESS = new LongCounterMetric("txn_counter", MetricUnit.REQUESTS,
                "counter of success transactions");
        COUNTER_TXN_SUCCESS.addLabel(new MetricLabel("type", "success"));
        DORIS_METRIC_REGISTER.addMetrics(COUNTER_TXN_SUCCESS);
        COUNTER_TXN_FAILED = new LongCounterMetric("txn_counter", MetricUnit.REQUESTS,
                "counter of failed transactions");
        COUNTER_TXN_FAILED.addLabel(new MetricLabel("type", "failed"));
        DORIS_METRIC_REGISTER.addMetrics(COUNTER_TXN_FAILED);
        COUNTER_UPDATE_TABLET_STAT_FAILED = new LongCounterMetric("update_tablet_stat_failed", MetricUnit.REQUESTS,
                "counter of failed to update tablet stat");
        COUNTER_UPDATE_TABLET_STAT_FAILED.addLabel(new MetricLabel("type", "failed"));
        DORIS_METRIC_REGISTER.addMetrics(COUNTER_UPDATE_TABLET_STAT_FAILED);
        HISTO_TXN_EXEC_LATENCY = METRIC_REGISTER.histogram(
                MetricRegistry.name("txn", "exec", "latency", "ms"));
        HISTO_TXN_PUBLISH_LATENCY = METRIC_REGISTER.histogram(
                MetricRegistry.name("txn", "publish", "latency", "ms"));
        GaugeMetric<Long> txnNum = new GaugeMetric<Long>("txn_num", MetricUnit.NOUNIT,
                "number of running transactions") {
            @Override
            public Long getValue() {
                return Env.getCurrentGlobalTransactionMgr().getAllRunningTxnNum();
            }
        };
        DORIS_METRIC_REGISTER.addMetrics(txnNum);
        DB_GAUGE_TXN_NUM = addLabeledMetrics("db", () ->
                new GaugeMetricImpl<>("txn_num", MetricUnit.NOUNIT, "number of running transactions", 0L));
        GaugeMetric<Long> publishTxnNum = new GaugeMetric<Long>("publish_txn_num", MetricUnit.NOUNIT,
                "number of publish transactions") {
            @Override
            public Long getValue() {
                return Env.getCurrentGlobalTransactionMgr().getAllPublishTxnNum();
            }
        };
        DORIS_METRIC_REGISTER.addMetrics(publishTxnNum);
        DB_GAUGE_PUBLISH_TXN_NUM = addLabeledMetrics("db",
                () -> new GaugeMetricImpl<>("publish_txn_num", MetricUnit.NOUNIT,
                        "number of publish transactions", 0L));
        COUNTER_ROUTINE_LOAD_ROWS = new LongCounterMetric("routine_load_rows", MetricUnit.ROWS,
                "total rows of routine load");
        DORIS_METRIC_REGISTER.addMetrics(COUNTER_ROUTINE_LOAD_ROWS);
        COUNTER_ROUTINE_LOAD_RECEIVED_BYTES = new LongCounterMetric("routine_load_receive_bytes", MetricUnit.BYTES,
                "total received bytes of routine load");
        DORIS_METRIC_REGISTER.addMetrics(COUNTER_ROUTINE_LOAD_RECEIVED_BYTES);
        COUNTER_ROUTINE_LOAD_ERROR_ROWS = new LongCounterMetric("routine_load_error_rows", MetricUnit.ROWS,
                "total error rows of routine load");
        DORIS_METRIC_REGISTER.addMetrics(COUNTER_ROUTINE_LOAD_ERROR_ROWS);
        COUNTER_ROUTINE_LOAD_GET_META_LANTENCY = new LongCounterMetric("routine_load_get_meta_latency",
                MetricUnit.MILLISECONDS, "get meta lantency of routine load");
        DORIS_METRIC_REGISTER.addMetrics(COUNTER_ROUTINE_LOAD_GET_META_LANTENCY);
        COUNTER_ROUTINE_LOAD_GET_META_COUNT = new LongCounterMetric("routine_load_get_meta_count", MetricUnit.NOUNIT,
                "get meta count of routine load");
        DORIS_METRIC_REGISTER.addMetrics(COUNTER_ROUTINE_LOAD_GET_META_COUNT);
        COUNTER_ROUTINE_LOAD_GET_META_FAIL_COUNT = new LongCounterMetric("routine_load_get_meta_fail_count",
                MetricUnit.NOUNIT, "get meta fail count of routine load");
        DORIS_METRIC_REGISTER.addMetrics(COUNTER_ROUTINE_LOAD_GET_META_FAIL_COUNT);
        COUNTER_ROUTINE_LOAD_TASK_EXECUTE_TIME = new LongCounterMetric("routine_load_task_execute_time",
                MetricUnit.MILLISECONDS, "task execute time of routine load");
        DORIS_METRIC_REGISTER.addMetrics(COUNTER_ROUTINE_LOAD_TASK_EXECUTE_TIME);
        COUNTER_ROUTINE_LOAD_TASK_EXECUTE_COUNT = new LongCounterMetric("routine_load_task_execute_count",
                MetricUnit.NOUNIT, "task execute count of routine load");
        DORIS_METRIC_REGISTER.addMetrics(COUNTER_ROUTINE_LOAD_TASK_EXECUTE_COUNT);

        // streaming job metrics
        COUNTER_STREAMING_JOB_GET_META_LANTENCY = new LongCounterMetric("streaming_job_get_meta_latency",
                MetricUnit.MILLISECONDS, "get meta lantency of streaming job");
        DORIS_METRIC_REGISTER.addMetrics(COUNTER_STREAMING_JOB_GET_META_LANTENCY);
        COUNTER_STREAMING_JOB_GET_META_COUNT = new LongCounterMetric("streaming_job_get_meta_count",
                MetricUnit.NOUNIT, "get meta count of streaming job");
        DORIS_METRIC_REGISTER.addMetrics(COUNTER_STREAMING_JOB_GET_META_COUNT);
        COUNTER_STREAMING_JOB_GET_META_FAIL_COUNT = new LongCounterMetric("streaming_job_get_meta_fail_count",
                MetricUnit.NOUNIT, "get meta fail count of streaming job");
        DORIS_METRIC_REGISTER.addMetrics(COUNTER_STREAMING_JOB_GET_META_FAIL_COUNT);
        COUNTER_STREAMING_JOB_TASK_EXECUTE_TIME = new LongCounterMetric("streaming_job_task_execute_time",
                MetricUnit.MILLISECONDS, "task execute time of streaming job");
        DORIS_METRIC_REGISTER.addMetrics(COUNTER_STREAMING_JOB_TASK_EXECUTE_TIME);
        COUNTER_STREAMING_JOB_TASK_EXECUTE_COUNT = new LongCounterMetric("streaming_job_task_execute_count",
                MetricUnit.NOUNIT, "task execute count of streaming job");
        DORIS_METRIC_REGISTER.addMetrics(COUNTER_STREAMING_JOB_TASK_EXECUTE_COUNT);
        COUNTER_STREAMING_JOB_TASK_FAILED_COUNT = new LongCounterMetric("streaming_job_task_failed_count",
                MetricUnit.NOUNIT, "task failed count of streaming job");
        DORIS_METRIC_REGISTER.addMetrics(COUNTER_STREAMING_JOB_TASK_FAILED_COUNT);
        COUNTER_STREAMING_JOB_TOTAL_ROWS = new LongCounterMetric("streaming_job_total_rows", MetricUnit.ROWS,
                "total rows of streaming job");
        DORIS_METRIC_REGISTER.addMetrics(COUNTER_STREAMING_JOB_TOTAL_ROWS);
        COUNTER_STREAMING_JOB_FILTER_ROWS = new LongCounterMetric("streaming_job_filter_rows", MetricUnit.ROWS,
                "filter rows of streaming job");
        DORIS_METRIC_REGISTER.addMetrics(COUNTER_STREAMING_JOB_FILTER_ROWS);
        COUNTER_STREAMING_JOB_LOAD_BYTES = new LongCounterMetric("streaming_job_load_bytes", MetricUnit.BYTES,
                "load bytes of streaming job");
        DORIS_METRIC_REGISTER.addMetrics(COUNTER_STREAMING_JOB_LOAD_BYTES);

        COUNTER_HIT_SQL_BLOCK_RULE = new LongCounterMetric("counter_hit_sql_block_rule", MetricUnit.ROWS,
                "total hit sql block rule query");
        DORIS_METRIC_REGISTER.addMetrics(COUNTER_HIT_SQL_BLOCK_RULE);

        THRIFT_COUNTER_RPC_ALL = addLabeledMetrics("method", () ->
                new LongCounterMetric("thrift_rpc_total", MetricUnit.NOUNIT, ""));
        THRIFT_COUNTER_RPC_LATENCY = addLabeledMetrics("method", () ->
                new LongCounterMetric("thrift_rpc_latency_ms", MetricUnit.MILLISECONDS, ""));

        // copy into
        HTTP_COUNTER_COPY_INFO_UPLOAD_REQUEST = new LongCounterMetric("http_copy_into_upload_request_total",
                MetricUnit.REQUESTS, "http copy into upload total request");
        DORIS_METRIC_REGISTER.addMetrics(HTTP_COUNTER_COPY_INFO_UPLOAD_REQUEST);
        HTTP_COUNTER_COPY_INFO_UPLOAD_ERR = new LongCounterMetric("http_copy_into_upload_err_total",
                MetricUnit.REQUESTS, "http copy into upload err request");
        DORIS_METRIC_REGISTER.addMetrics(HTTP_COUNTER_COPY_INFO_UPLOAD_ERR);
        HTTP_COUNTER_COPY_INFO_QUERY_REQUEST = new LongCounterMetric("http_copy_into_query_request_total",
                MetricUnit.REQUESTS, "http copy into total query request");
        DORIS_METRIC_REGISTER.addMetrics(HTTP_COUNTER_COPY_INFO_QUERY_REQUEST);
        HTTP_COUNTER_COPY_INFO_QUERY_ERR = new LongCounterMetric("http_copy_into_upload_err_total",
                MetricUnit.REQUESTS, "http copy into err query request");
        DORIS_METRIC_REGISTER.addMetrics(HTTP_COUNTER_COPY_INFO_QUERY_ERR);
        HISTO_HTTP_COPY_INTO_UPLOAD_LATENCY = METRIC_REGISTER.histogram(
                MetricRegistry.name("http_copy_into_upload", "latency", "ms"));
        HISTO_HTTP_COPY_INTO_QUERY_LATENCY = METRIC_REGISTER.histogram(
                MetricRegistry.name("http_copy_into_query", "latency", "ms"));

        HISTO_COMMIT_AND_PUBLISH_LATENCY = METRIC_REGISTER.histogram(
                MetricRegistry.name("txn_commit_and_publish", "latency", "ms"));

        GaugeMetric<Integer> commitQueueLength = new GaugeMetric<Integer>("commit_queue_length",
                MetricUnit.NOUNIT, "commit queue length") {
            @Override
            public Integer getValue() {
                return Env.getCurrentEnv().getGlobalTransactionMgr().getQueueLength();
            }
        };
        DORIS_METRIC_REGISTER.addMetrics(commitQueueLength);

        HISTO_GET_DELETE_BITMAP_UPDATE_LOCK_LATENCY = METRIC_REGISTER.histogram(
                MetricRegistry.name("get_delete_bitmap_update_lock", "latency", "ms"));
        HISTO_GET_COMMIT_LOCK_LATENCY = METRIC_REGISTER.histogram(
                MetricRegistry.name("get_commit_lock", "latency", "ms"));
        HISTO_CALCULATE_DELETE_BITMAP_LATENCY = METRIC_REGISTER.histogram(
                MetricRegistry.name("calculate_delete_bitmap", "latency", "ms"));
        HISTO_COMMIT_TO_MS_LATENCY = METRIC_REGISTER.histogram(
                MetricRegistry.name("commit_to_ms", "latency", "ms"));

        GAUGE_CATALOG_NUM = new GaugeMetric<Integer>("catalog_num",
                MetricUnit.NOUNIT, "total catalog num") {
            @Override
            public Integer getValue() {
                return Env.getCurrentEnv().getCatalogMgr().getCatalogNum();
            }
        };
        DORIS_METRIC_REGISTER.addMetrics(GAUGE_CATALOG_NUM);
        addExternalResourceCleanupGauge("pending", MetricUnit.NOUNIT,
                () -> ExternalResourceReclaimer.getInstance().pendingCount());
        addExternalResourceCleanupGauge("running", MetricUnit.NOUNIT,
                () -> ExternalResourceReclaimer.getInstance().runningCount());
        addExternalResourceCleanupGauge("failures", MetricUnit.NOUNIT,
                () -> ExternalResourceReclaimer.getInstance().failureCount());
        addExternalResourceCleanupGauge("oldest_age_ms", MetricUnit.MILLISECONDS,
                () -> ExternalResourceReclaimer.getInstance().oldestAgeMillis());
        addExternalResourceCleanupGauge("last_duration_ms", MetricUnit.MILLISECONDS,
                () -> ExternalResourceReclaimer.getInstance().lastDurationMillis());

        GAUGE_INTERNAL_DATABASE_NUM = new GaugeMetric<Integer>("internal_database_num",
                MetricUnit.NOUNIT, "total internal database num") {
            @Override
            public Integer getValue() {
                return Env.getCurrentEnv().getCatalogMgr().getInternalCatalog().getDbNum();
            }
        };
        DORIS_METRIC_REGISTER.addMetrics(GAUGE_INTERNAL_DATABASE_NUM);

        GAUGE_INTERNAL_TABLE_NUM = new GaugeMetric<Integer>("internal_table_num",
                MetricUnit.NOUNIT, "total internal table num") {
            @Override
            public Integer getValue() {
                return Env.getCurrentEnv().getCatalogMgr().getInternalCatalog().getAllDbs().stream()
                        .map(d -> (Database) d).map(Database::getTableNum).reduce(0, Integer::sum);
            }
        };
        DORIS_METRIC_REGISTER.addMetrics(GAUGE_INTERNAL_TABLE_NUM);

        // statistics
        // succeeed job num
        COUNTER_STATISTICS_SUCCEED_ANALYZE_JOB = new LongCounterMetric("statistics_succeed_analyze_job",
                MetricUnit.NOUNIT,
                "succeed analyze job num");
        DORIS_METRIC_REGISTER.addMetrics(COUNTER_STATISTICS_SUCCEED_ANALYZE_JOB);
        // failed job num
        COUNTER_STATISTICS_FAILED_ANALYZE_JOB = new LongCounterMetric("statistics_failed_analyze_job",
                MetricUnit.NOUNIT,
                "failed analyze job num");
        DORIS_METRIC_REGISTER.addMetrics(COUNTER_STATISTICS_FAILED_ANALYZE_JOB);
        // succeeed task num
        COUNTER_STATISTICS_SUCCEED_ANALYZE_TASK = new LongCounterMetric("statistics_succeed_analyze_task",
                MetricUnit.NOUNIT,
                "succeed analyze task num");
        DORIS_METRIC_REGISTER.addMetrics(COUNTER_STATISTICS_SUCCEED_ANALYZE_TASK);
        // failed task num
        COUNTER_STATISTICS_FAILED_ANALYZE_TASK = new LongCounterMetric("statistics_failed_analyze_task",
                MetricUnit.NOUNIT,
                "failed analyze task num");
        DORIS_METRIC_REGISTER.addMetrics(COUNTER_STATISTICS_FAILED_ANALYZE_TASK);
        // skip by ndv/count
        COUNTER_STATISTICS_INVALID_STATS = new LongCounterMetric("statistics_invalid_stats", MetricUnit.NOUNIT,
                "invalid stats");
        DORIS_METRIC_REGISTER.addMetrics(COUNTER_STATISTICS_INVALID_STATS);
        // unhealthy table rate
        GAUGE_STATISTICS_UNHEALTHY_TABLE_RATE = new GaugeMetric<Double>("statistics_unhealthy_table_rate",
                MetricUnit.NOUNIT, "unhealthy table rate") {
            @Override
            public Double getValue() {
                return Env.getCurrentEnv().getStatisticsMetricCollector().getUnhealthyTableRate();
            }
        };
        DORIS_METRIC_REGISTER.addMetrics(GAUGE_STATISTICS_UNHEALTHY_TABLE_RATE);
        // unhealthy column rate
        GAUGE_STATISTICS_UNHEALTHY_COLUMN_RATE = new GaugeMetric<Double>("statistics_unhealthy_column_rate",
                MetricUnit.NOUNIT, "unhealthy column rate") {
            @Override
            public Double getValue() {
                return Env.getCurrentEnv().getStatisticsMetricCollector().getUnhealthyColumnRate();
            }
        };
        DORIS_METRIC_REGISTER.addMetrics(GAUGE_STATISTICS_UNHEALTHY_COLUMN_RATE);
        // unhealthy table num
        GAUGE_STATISTICS_UNHEALTHY_TABLE_NUM = new GaugeMetric<Integer>("statistics_unhealthy_table_num",
                MetricUnit.NOUNIT, "unhealthy table num") {
            @Override
            public Integer getValue() {
                return Env.getCurrentEnv().getStatisticsMetricCollector().getUnhealthyTableCount();
            }
        };
        DORIS_METRIC_REGISTER.addMetrics(GAUGE_STATISTICS_UNHEALTHY_TABLE_NUM);
        // unhealthy column num
        GAUGE_STATISTICS_UNHEALTHY_COLUMN_NUM = new GaugeMetric<Integer>("statistics_unhealthy_column_num",
                MetricUnit.NOUNIT, "unhealthy column num") {
            @Override
            public Integer getValue() {
                return Env.getCurrentEnv().getStatisticsMetricCollector().getUnhealthyColumnCount();
            }
        };
        DORIS_METRIC_REGISTER.addMetrics(GAUGE_STATISTICS_UNHEALTHY_COLUMN_NUM);
        // not analyzed table num
        GAUGE_STATISTICS_NOT_ANALYZED_TABLE_NUM = new GaugeMetric<Integer>("statistics_not_analyzed_table_num",
                MetricUnit.NOUNIT, "not analyzed table num") {
            @Override
            public Integer getValue() {
                return Env.getCurrentEnv().getStatisticsMetricCollector().getNotAnalyzedTableCount();
            }
        };
        DORIS_METRIC_REGISTER.addMetrics(GAUGE_STATISTICS_NOT_ANALYZED_TABLE_NUM);
        // empty table num
        GAUGE_STATISTICS_EMPTY_TABLE_NUM = new GaugeMetric<Integer>("statistics_empty_table_num",
                MetricUnit.NOUNIT, "empty table num") {
            @Override
            public Integer getValue() {
                return Env.getCurrentEnv().getStatisticsMetricCollector().getEmptyTableCount();
            }
        };
        // high priority queue length
        DORIS_METRIC_REGISTER.addMetrics(GAUGE_STATISTICS_EMPTY_TABLE_NUM);
        GAUGE_STATISTICS_HIGH_PRIORITY_QUEUE_LENGTH = new GaugeMetric<Integer>("statistics_high_priority_queue_length",
                MetricUnit.NOUNIT, "high priority queue length") {
            @Override
            public Integer getValue() {
                return Env.getCurrentEnv().getAnalysisManager().highPriorityJobs.size();
            }
        };
        DORIS_METRIC_REGISTER.addMetrics(GAUGE_STATISTICS_HIGH_PRIORITY_QUEUE_LENGTH);
        // mid priority queue length
        GAUGE_STATISTICS_MID_PRIORITY_QUEUE_LENGTH = new GaugeMetric<Integer>("statistics_mid_priority_queue_length",
                MetricUnit.NOUNIT, "mid priority queue length") {
            @Override
            public Integer getValue() {
                return Env.getCurrentEnv().getAnalysisManager().midPriorityJobs.size();
            }
        };
        DORIS_METRIC_REGISTER.addMetrics(GAUGE_STATISTICS_MID_PRIORITY_QUEUE_LENGTH);
        // low priority queue length
        GAUGE_STATISTICS_LOW_PRIORITY_QUEUE_LENGTH = new GaugeMetric<Integer>("statistics_low_priority_queue_length",
                MetricUnit.NOUNIT, "low priority queue length") {
            @Override
            public Integer getValue() {
                return Env.getCurrentEnv().getAnalysisManager().lowPriorityJobs.size();
            }
        };
        DORIS_METRIC_REGISTER.addMetrics(GAUGE_STATISTICS_LOW_PRIORITY_QUEUE_LENGTH);
        // very low priority queue length
        GAUGE_STATISTICS_VERY_LOW_PRIORITY_QUEUE_LENGTH = new GaugeMetric<Integer>(
                "statistics_very_low_priority_queue_length",
                MetricUnit.NOUNIT, "very low priority queue length") {
            @Override
            public Integer getValue() {
                return Env.getCurrentEnv().getAnalysisManager().veryLowPriorityJobs.size();
            }
        };
        DORIS_METRIC_REGISTER.addMetrics(GAUGE_STATISTICS_VERY_LOW_PRIORITY_QUEUE_LENGTH);

        // PLAN
        GAUGE_PLAN_NUM = new GaugeMetric<Long>(
                "plan_num",
                MetricUnit.NOUNIT, "plan running num") {
            @Override
            public Long getValue() {
                return NereidsPlanner.runningPlanNum.get();
            }
        };
        DORIS_METRIC_REGISTER.addMetrics(GAUGE_PLAN_NUM);
        HISTO_PLAN_PARSE_DURATION = METRIC_REGISTER.histogram(MetricRegistry.name("plan_parse", "duration", "ms"));
        HISTO_PLAN_ANALYZE_DURATION = METRIC_REGISTER.histogram(MetricRegistry.name("plan_analyze", "duration", "ms"));
        HISTO_PLAN_REWRITE_DURATION = METRIC_REGISTER.histogram(MetricRegistry.name("plan_rewrite", "duration", "ms"));
        HISTO_PLAN_FOLD_CONST_BY_BE_DURATION = METRIC_REGISTER.histogram(
                MetricRegistry.name("plan_fold_const_by_be", "duration", "ms"));
        HISTO_PLAN_OPTIMIZE_DURATION = METRIC_REGISTER.histogram(
                MetricRegistry.name("plan_optimize", "duration", "ms"));
        HISTO_PLAN_TRANSLATE_DURATION = METRIC_REGISTER.histogram(
                MetricRegistry.name("plan_translate", "duration", "ms"));
        HISTO_PLAN_INIT_SCAN_NODE_DURATION = METRIC_REGISTER.histogram(
                MetricRegistry.name("plan_init_scan_node", "duration", "ms"));
        HISTO_PLAN_FINALIZE_SCAN_NODE_DURATION = METRIC_REGISTER.histogram(
                MetricRegistry.name("plan_finalize_scan_node", "duration", "ms"));
        HISTO_PLAN_CREATE_SCAN_RANGE_DURATION = METRIC_REGISTER.histogram(
                MetricRegistry.name("plan_create_scan_range", "duration", "ms"));
        HISTO_PLAN_DISTRIBUTE_DURATION = METRIC_REGISTER.histogram(
                MetricRegistry.name("plan_distribute", "duration", "ms"));
        HISTO_PLAN_DURATION = METRIC_REGISTER.histogram(MetricRegistry.name("plan", "duration", "ms"));
        HISTO_PLAN_EXTERNAL_CATALOG_META_DURATION = METRIC_REGISTER.histogram(
                MetricRegistry.name("plan_external_catalog_meta", "duration", "ms"));
        HISTO_PLAN_EXTERNAL_TVF_INIT_DURATION = METRIC_REGISTER.histogram(
                MetricRegistry.name("plan_external_tvf_init", "duration", "ms"));
        HISTO_PLAN_LOCK_TABLES_DURATION = METRIC_REGISTER.histogram(
                MetricRegistry.name("plan_lock_tables", "duration", "ms"));
        HISTO_PLAN_PARTITION_PRUNE_DURATION = METRIC_REGISTER.histogram(
                MetricRegistry.name("plan_partition_prune", "duration", "ms"));
        HISTO_PLAN_CLOUD_META_DURATION = METRIC_REGISTER.histogram(
                MetricRegistry.name("plan_cloud_meta", "duration", "ms"));
        HISTO_PLAN_MATERIALIZED_VIEW_REWRITE_DURATION = METRIC_REGISTER.histogram(
                MetricRegistry.name("plan_materialized_view_rewrite", "duration", "ms"));
        // MTMV
        // count
        for (RefreshTrigger trigger : RefreshTrigger.values()) {
            for (RefreshMethod method : RefreshMethod.values()) {
                for (MTMVPartitionType partitionType : MTMVPartitionType.values()) {
                    GaugeMetric<Integer> gauge = new GaugeMetric<Integer>("async_materialized_view_num",
                            MetricUnit.NOUNIT, "async materialized view num") {
                        @Override
                        public Integer getValue() {
                            return Env.getCurrentEnv().getCatalogMgr().getInternalCatalog().getAllDbs().stream()
                                    .map(d -> (Database) d).map(db -> db.getMTMVNum(trigger, method, partitionType))
                                    .reduce(0, Integer::sum);
                        }
                    };
                    gauge.addLabel(new MetricLabel("trigger", trigger.name()))
                            .addLabel(new MetricLabel("method", method.name()))
                            .addLabel(new MetricLabel("partitionType", partitionType.name()));
                    DORIS_METRIC_REGISTER.addMetrics(gauge);
                }
            }
        }

        // task duration
        HISTO_ASYNC_MATERIALIZED_VIEW_TASK_DURATION = METRIC_REGISTER.histogram(
                MetricRegistry.name("async_materialized_view_task", "duration", "ms"));

        // task success num
        COUNTER_ASYNC_MATERIALIZED_VIEW_TASK_SUCCESS_NUM = new LongCounterMetric(
                "async_materialized_view_task_success_num", MetricUnit.NOUNIT,
                "async materialized view task success num");
        DORIS_METRIC_REGISTER.addMetrics(COUNTER_ASYNC_MATERIALIZED_VIEW_TASK_SUCCESS_NUM);
        // task failed num
        COUNTER_ASYNC_MATERIALIZED_VIEW_TASK_FAILED_NUM = new LongCounterMetric(
                "async_materialized_view_task_failed_num", MetricUnit.NOUNIT,
                "async materialized view task failed num");
        DORIS_METRIC_REGISTER.addMetrics(COUNTER_ASYNC_MATERIALIZED_VIEW_TASK_FAILED_NUM);
        // task skip num
        COUNTER_ASYNC_MATERIALIZED_VIEW_TASK_SKIP_NUM = new LongCounterMetric("async_materialized_view_task_skip_num",
                MetricUnit.NOUNIT,
                "async materialized view task skip num");
        DORIS_METRIC_REGISTER.addMetrics(COUNTER_ASYNC_MATERIALIZED_VIEW_TASK_SKIP_NUM);
        // task running num
        GAUGE_ASYNC_MATERIALIZED_VIEW_TASK_RUNNING_NUM = new GaugeMetric<Integer>(
                "async_materialized_view_task_running_num",
                MetricUnit.NOUNIT, "async materialized view task running num") {
            @Override
            public Integer getValue() {
                return MTMVUtil.getTaskNum(TaskStatus.RUNNING);
            }
        };
        DORIS_METRIC_REGISTER.addMetrics(GAUGE_ASYNC_MATERIALIZED_VIEW_TASK_RUNNING_NUM);

        // task pending num
        GAUGE_ASYNC_MATERIALIZED_VIEW_TASK_PENDING_NUM = new GaugeMetric<Integer>(
                "async_materialized_view_task_pending_num",
                MetricUnit.NOUNIT, "async materialized view task pending num") {
            @Override
            public Integer getValue() {
                return MTMVUtil.getTaskNum(TaskStatus.PENDING);
            }
        };
        DORIS_METRIC_REGISTER.addMetrics(GAUGE_ASYNC_MATERIALIZED_VIEW_TASK_PENDING_NUM);

        // IVM refresh tasks, counted by MTMVTask as each task of an IVM MV ends. Every combination of labels is
        // registered here, so that each series exists from 0 rather than appearing with its first event.
        COUNTER_IVM_REFRESH_TASKS = Maps.newHashMap();
        for (String result : new String[] {IVM_REFRESH_RESULT_SUCCESS, IVM_REFRESH_RESULT_NO_CHANGE,
                IVM_REFRESH_RESULT_FAILED, IVM_REFRESH_RESULT_CANCELED}) {
            Map<IvmRefreshMethod, LongCounterMetric> byMethod = Maps.newEnumMap(IvmRefreshMethod.class);
            for (IvmRefreshMethod method : IvmRefreshMethod.values()) {
                LongCounterMetric counter = new LongCounterMetric("ivm_refresh_tasks_total", MetricUnit.NOUNIT,
                        "number of the refresh tasks of IVM materialized views that ended, by result and by the"
                                + " kinds of work that committed data");
                counter.addLabel(new MetricLabel("result", result))
                        .addLabel(new MetricLabel("method", method.name().toLowerCase()));
                DORIS_METRIC_REGISTER.addMetrics(counter);
                byMethod.put(method, counter);
            }
            COUNTER_IVM_REFRESH_TASKS.put(result, byMethod);
        }
        COUNTER_IVM_REFRESH_DURATION_SECONDS = Maps.newEnumMap(IvmRefreshMethod.class);
        for (IvmRefreshMethod method : IvmRefreshMethod.values()) {
            DoubleCounterMetric counter = new DoubleCounterMetric("ivm_refresh_duration_seconds_total",
                    MetricUnit.SECONDS, "how long the refresh tasks of IVM materialized views that succeeded or"
                            + " failed ran, from start to finish, in seconds");
            counter.addLabel(new MetricLabel("method", method.name().toLowerCase()));
            DORIS_METRIC_REGISTER.addMetrics(counter);
            COUNTER_IVM_REFRESH_DURATION_SECONDS.put(method, counter);
        }
        COUNTER_IVM_FALLBACKS = addIvmRefreshReasonCounters("ivm_fallbacks_total",
                "number of the refresh tasks of IVM materialized views that fell back from the incremental refresh"
                        + " and committed data in the refresh that replaced it, by the reason",
                MTMVTask.IVM_FALLBACK_REASONS);
        COUNTER_IVM_REFRESH_FAILURES = addIvmRefreshReasonCounters("ivm_refresh_failures_total",
                "number of the refresh tasks of IVM materialized views that failed, by the reason",
                MTMVTask.IVM_FAILURE_REASONS);
        COUNTER_IVM_SCHEDULE_REJECTED = new LongCounterMetric("ivm_schedule_rejected_total", MetricUnit.NOUNIT,
                "number of the refresh tasks of IVM materialized views that the full task queue turned away");
        DORIS_METRIC_REGISTER.addMetrics(COUNTER_IVM_SCHEDULE_REJECTED);

        GAUGE_MAX_TABLE_SIZE_BYTES = new GaugeMetricImpl<>("max_table_size_bytes", MetricUnit.BYTES, "", 0L);
        DORIS_METRIC_REGISTER.addMetrics(GAUGE_MAX_TABLE_SIZE_BYTES);

        GAUGE_MAX_PARTITION_SIZE_BYTES = new GaugeMetricImpl<>("max_partition_size_bytes", MetricUnit.BYTES, "", 0L);
        DORIS_METRIC_REGISTER.addMetrics(GAUGE_MAX_PARTITION_SIZE_BYTES);

        GAUGE_MAX_TABLET_SIZE_BYTES = new GaugeMetricImpl<>("max_tablet_size_bytes", MetricUnit.BYTES, "", 0L);
        DORIS_METRIC_REGISTER.addMetrics(GAUGE_MAX_TABLET_SIZE_BYTES);

        GAUGE_MIN_TABLE_SIZE_BYTES = new GaugeMetricImpl<>("min_table_size_bytes", MetricUnit.BYTES, "", 0L);
        DORIS_METRIC_REGISTER.addMetrics(GAUGE_MIN_TABLE_SIZE_BYTES);

        GAUGE_MIN_PARTITION_SIZE_BYTES = new GaugeMetricImpl<>("min_partition_size_bytes", MetricUnit.BYTES, "", 0L);
        DORIS_METRIC_REGISTER.addMetrics(GAUGE_MIN_PARTITION_SIZE_BYTES);

        GAUGE_MIN_TABLET_SIZE_BYTES = new GaugeMetricImpl<>("min_tablet_size_bytes", MetricUnit.BYTES, "", 0L);
        DORIS_METRIC_REGISTER.addMetrics(GAUGE_MIN_TABLET_SIZE_BYTES);

        GAUGE_AVG_TABLE_SIZE_BYTES = new GaugeMetricImpl<>("avg_table_size_bytes", MetricUnit.BYTES, "", 0L);
        DORIS_METRIC_REGISTER.addMetrics(GAUGE_AVG_TABLE_SIZE_BYTES);

        GAUGE_AVG_PARTITION_SIZE_BYTES = new GaugeMetricImpl<>("avg_partition_size_bytes", MetricUnit.BYTES, "", 0L);
        DORIS_METRIC_REGISTER.addMetrics(GAUGE_AVG_PARTITION_SIZE_BYTES);

        GAUGE_AVG_TABLET_SIZE_BYTES = new GaugeMetricImpl<>("avg_tablet_size_bytes", MetricUnit.BYTES, "", 0L);
        DORIS_METRIC_REGISTER.addMetrics(GAUGE_AVG_TABLET_SIZE_BYTES);

        // Partition near-limit warning gauges (updated by TabletStatMgr periodic scan)
        GAUGE_AUTO_PARTITION_NEAR_LIMIT = new GaugeMetricImpl<>("auto_partition_near_limit_count",
                MetricUnit.NOUNIT,
                "number of auto partition tables where partition count exceeded 80% of max_auto_partition_num", 0L);
        DORIS_METRIC_REGISTER.addMetrics(GAUGE_AUTO_PARTITION_NEAR_LIMIT);
        GAUGE_DYNAMIC_PARTITION_NEAR_LIMIT = new GaugeMetricImpl<>("dynamic_partition_near_limit_count",
                MetricUnit.NOUNIT,
                "number of dynamic partition tables where partition count exceeded 80% of max_dynamic_partition_num",
                0L);
        DORIS_METRIC_REGISTER.addMetrics(GAUGE_DYNAMIC_PARTITION_NEAR_LIMIT);

        COUNTER_CONNECTOR_WRITE_EVENTS = addLabeledMetrics("event", () ->
                new LongCounterMetric("connector_write_events_total", MetricUnit.NOUNIT,
                        "Connector write transaction events"));

        COUNTER_AGENT_TASK_REQUEST_TOTAL = new LongCounterMetric("agent_task_request_total", MetricUnit.NOUNIT,
                "total agent batch task request send to BE");
        DORIS_METRIC_REGISTER.addMetrics(COUNTER_AGENT_TASK_REQUEST_TOTAL);
        COUNTER_AGENT_TASK_TOTAL = addLabeledMetrics("task", () ->
                new LongCounterMetric("agent_task_total", MetricUnit.NOUNIT, "total agent task"));
        COUNTER_AGENT_TASK_RESEND_TOTAL = addLabeledMetrics("task", () ->
                new LongCounterMetric("agent_task_resend_total", MetricUnit.NOUNIT, "total agent task resend"));

        // TSO
        COUNTER_TSO_CLOCK_DRIFT_DETECTED = new LongCounterMetric("tso_clock_drift_detected", MetricUnit.NOUNIT,
                "counter of tso clock drift detected");
        DORIS_METRIC_REGISTER.addMetrics(COUNTER_TSO_CLOCK_DRIFT_DETECTED);
        COUNTER_TSO_CLOCK_BACKWARD_DETECTED = new LongCounterMetric("tso_clock_backward_detected", MetricUnit.NOUNIT,
                "counter of tso clock backward detected");
        DORIS_METRIC_REGISTER.addMetrics(COUNTER_TSO_CLOCK_BACKWARD_DETECTED);
        COUNTER_TSO_CLOCK_CALCULATED = new LongCounterMetric("tso_clock_calculated", MetricUnit.NOUNIT,
                "counter of tso clock calculated");
        DORIS_METRIC_REGISTER.addMetrics(COUNTER_TSO_CLOCK_CALCULATED);
        COUNTER_TSO_CLOCK_UPDATED = new LongCounterMetric("tso_clock_updated", MetricUnit.NOUNIT,
                "counter of tso clock updated");
        DORIS_METRIC_REGISTER.addMetrics(COUNTER_TSO_CLOCK_UPDATED);
        COUNTER_TSO_CLOCK_UPDATE_FAILED = new LongCounterMetric("tso_clock_update_failed", MetricUnit.NOUNIT,
                "counter of tso clock update failed");
        DORIS_METRIC_REGISTER.addMetrics(COUNTER_TSO_CLOCK_UPDATE_FAILED);
        COUNTER_TSO_CLOCK_GET_SUCCESS = new LongCounterMetric("tso_clock_get_success", MetricUnit.NOUNIT,
                "counter of tso clock get success");
        DORIS_METRIC_REGISTER.addMetrics(COUNTER_TSO_CLOCK_GET_SUCCESS);
        COUNTER_TSO_STATE_PERSISTED = new LongCounterMetric("tso_state_persisted", MetricUnit.NOUNIT,
                "successful combined committed TSO and window journal writes");
        DORIS_METRIC_REGISTER.addMetrics(COUNTER_TSO_STATE_PERSISTED);
        COUNTER_TSO_STATE_PERSIST_FAILED = new LongCounterMetric("tso_state_persist_failed", MetricUnit.NOUNIT,
                "failed TSO state journal writes");
        DORIS_METRIC_REGISTER.addMetrics(COUNTER_TSO_STATE_PERSIST_FAILED);
        HISTO_TSO_STATE_PERSIST_LATENCY = METRIC_REGISTER.histogram("tso_state_persist_latency_ms");
        Env.getCurrentEnv().getTSOService().registerMetrics();

        // init system metrics
        initSystemMetrics();
        CloudMetrics.init();

        updateMetrics();
        isInit = true;

        if (Config.enable_metric_calculator) {
            metricTimer.scheduleAtFixedRate(metricCalculator, 0, 15 * 1000L, TimeUnit.MILLISECONDS);
        }
    }

    private static void initRoutineLoadJobMetrics() {
        //  routine load jobs
        RoutineLoadManager routineLoadManager = Env.getCurrentEnv().getRoutineLoadManager();
        for (RoutineLoadJob.JobState jobState : RoutineLoadJob.JobState.values()) {
            if (jobState == RoutineLoadJob.JobState.PAUSED) {
                addRoutineLoadJobStateGaugeMetric(routineLoadManager, jobState, "USER_PAUSED",
                        job -> job.getPauseReason() != null
                                && job.getPauseReason().getCode() == InternalErrorCode.MANUAL_PAUSE_ERR);
                addRoutineLoadJobStateGaugeMetric(routineLoadManager, jobState, "ABNORMAL_PAUSED",
                        job -> job.getPauseReason() != null
                                && job.getPauseReason().getCode() != InternalErrorCode.MANUAL_PAUSE_ERR);
            }
            addRoutineLoadJobStateGaugeMetric(routineLoadManager, jobState, jobState.name(), job -> true);
        }
        GAUGE_ROUTINE_LOAD_PROGRESS = new GaugeMetric<Long>("routine_load_progress",
                MetricUnit.NOUNIT, "total routine load progress") {
            @Override
            public Long getValue() {
                if (!Env.getCurrentEnv().isMaster()) {
                    return 0L;
                }
                return routineLoadManager
                        .getActiveRoutineLoadJobs().stream()
                        .mapToLong(RoutineLoadJob::totalProgress)
                        .sum();
            }
        };
        DORIS_METRIC_REGISTER.addMetrics(GAUGE_ROUTINE_LOAD_PROGRESS);
        GAUGE_ROUTINE_LOAD_LAG = new GaugeMetric<Long>("routine_load_lag",
                MetricUnit.NOUNIT, "total routine load lag") {
            @Override
            public Long getValue() {
                if (!Env.getCurrentEnv().isMaster()) {
                    return 0L;
                }
                return routineLoadManager
                        .getActiveRoutineLoadJobs().stream()
                        .mapToLong(RoutineLoadJob::totalLag)
                        .sum();
            }
        };
        DORIS_METRIC_REGISTER.addMetrics(GAUGE_ROUTINE_LOAD_LAG);
        GAUGE_ROUTINE_LOAD_ABORT_TASK_NUM = new GaugeMetric<Long>("routine_load_abort_task_num",
                MetricUnit.NOUNIT, "total number of aborted tasks in active routine load jobs") {
            @Override
            public Long getValue() {
                if (!Env.getCurrentEnv().isMaster()) {
                    return 0L;
                }
                return routineLoadManager
                        .getActiveRoutineLoadJobs().stream()
                        .mapToLong(job -> job.getRoutineLoadStatistic().abortedTaskNum)
                        .sum();
            }
        };
        DORIS_METRIC_REGISTER.addMetrics(GAUGE_ROUTINE_LOAD_ABORT_TASK_NUM);
    }

    private static void addRoutineLoadJobStateGaugeMetric(RoutineLoadManager routineLoadManager,
            RoutineLoadJob.JobState jobState,
            String stateLabel, Predicate<RoutineLoadJob> filter) {
        GaugeMetric<Long> gauge = new GaugeMetric<Long>("job", MetricUnit.NOUNIT, "routine load job statistics") {
            @Override
            public Long getValue() {
                if (!Env.getCurrentEnv().isMaster()) {
                    return 0L;
                }
                return routineLoadManager
                        .getRoutineLoadJobByState(Collections.singleton(jobState))
                        .stream()
                        .filter(filter)
                        .count();
            }
        };
        gauge.addLabel(new MetricLabel("job", "load"))
                .addLabel(new MetricLabel("type", "ROUTINE_LOAD"))
                .addLabel(new MetricLabel("state", stateLabel));
        DORIS_METRIC_REGISTER.addMetrics(gauge);
    }

    public static void updateRoutineLoadJobPerJobMetrics() {
        // Clear previous per-job gauges before checking mastership. If this FE loses mastership,
        // the old gauges registered during the previous master epoch must not be exported.
        DORIS_METRIC_REGISTER.removeMetrics(ROUTINE_LOAD_PER_JOB_TOTAL_ROWS);
        DORIS_METRIC_REGISTER.removeMetrics(ROUTINE_LOAD_PER_JOB_ERROR_ROWS);
        DORIS_METRIC_REGISTER.removeMetrics(ROUTINE_LOAD_PER_JOB_RECEIVED_BYTES);
        DORIS_METRIC_REGISTER.removeMetrics(ROUTINE_LOAD_PER_JOB_TASK_EXECUTE_TIME);
        DORIS_METRIC_REGISTER.removeMetrics(ROUTINE_LOAD_PER_JOB_TASK_EXECUTE_COUNT);
        DORIS_METRIC_REGISTER.removeMetrics(ROUTINE_LOAD_PER_JOB_PROGRESS);
        DORIS_METRIC_REGISTER.removeMetrics(ROUTINE_LOAD_PER_JOB_LAG);
        DORIS_METRIC_REGISTER.removeMetrics(ROUTINE_LOAD_PER_JOB_ABORT_TASK_NUM);

        if (!Env.getCurrentEnv().isMaster()) {
            return;
        }

        try {
            RoutineLoadManager routineLoadManager = Env.getCurrentEnv().getRoutineLoadManager();
            for (RoutineLoadJob job : routineLoadManager.getActiveRoutineLoadJobs()) {
                String jobId = String.valueOf(job.getId());
                String jobName = job.getName();
                RoutineLoadStatistic stat = job.getRoutineLoadStatistic();

                addRoutineLoadPerJobGaugeMetric(ROUTINE_LOAD_PER_JOB_TOTAL_ROWS, MetricUnit.ROWS,
                        "per job total rows of routine load", jobId, jobName, () -> stat.totalRows);
                addRoutineLoadPerJobGaugeMetric(ROUTINE_LOAD_PER_JOB_ERROR_ROWS, MetricUnit.ROWS,
                        "per job error rows of routine load", jobId, jobName, () -> stat.errorRows);
                addRoutineLoadPerJobGaugeMetric(ROUTINE_LOAD_PER_JOB_RECEIVED_BYTES, MetricUnit.BYTES,
                        "per job received bytes of routine load", jobId, jobName, () -> stat.receivedBytes);
                addRoutineLoadPerJobGaugeMetric(ROUTINE_LOAD_PER_JOB_TASK_EXECUTE_TIME, MetricUnit.MILLISECONDS,
                        "per job task execute time of routine load", jobId, jobName,
                        () -> stat.totalTaskExcutionTimeMs);
                addRoutineLoadPerJobGaugeMetric(ROUTINE_LOAD_PER_JOB_TASK_EXECUTE_COUNT, MetricUnit.NOUNIT,
                        "per job task execute count of routine load", jobId, jobName, () -> stat.committedTaskNum);
                addRoutineLoadPerJobGaugeMetric(ROUTINE_LOAD_PER_JOB_PROGRESS, MetricUnit.NOUNIT,
                        "per job routine load progress", jobId, jobName, job::totalProgress);
                addRoutineLoadPerJobGaugeMetric(ROUTINE_LOAD_PER_JOB_LAG, MetricUnit.NOUNIT,
                        "per job routine load lag", jobId, jobName, job::totalLag);
                addRoutineLoadPerJobGaugeMetric(ROUTINE_LOAD_PER_JOB_ABORT_TASK_NUM, MetricUnit.NOUNIT,
                        "per job number of aborted tasks in routine load", jobId, jobName,
                        () -> stat.abortedTaskNum);
            }
        } catch (Throwable t) {
            LOG.warn("failed to update routine load per-job metrics", t);
        }
    }

    private static void addRoutineLoadPerJobGaugeMetric(String metricName, MetricUnit unit, String description,
            String jobId, String jobName, Supplier<Long> valueSupplier) {
        GaugeMetric<Long> gauge = new GaugeMetric<Long>(metricName, unit, description) {
            @Override
            public Long getValue() {
                return valueSupplier.get();
            }
        };
        gauge.addLabel(new MetricLabel("job_id", jobId))
                .addLabel(new MetricLabel("job_name", jobName));
        DORIS_METRIC_REGISTER.addMetrics(gauge);
    }

    private static void initStreamingJobMetrics() {
        // streaming insert jobs
        for (JobStatus jobStatus : JobStatus.values()) {
            if (jobStatus == JobStatus.PAUSED) {
                addStreamingJobStateGaugeMetric(jobStatus, "USER_PAUSED",
                        job -> job.getFailureReason() != null
                                && job.getFailureReason().getCode() == InternalErrorCode.MANUAL_PAUSE_ERR);
                addStreamingJobStateGaugeMetric(jobStatus, "ABNORMAL_PAUSED",
                        job -> job.getFailureReason() != null
                                && job.getFailureReason().getCode() != InternalErrorCode.MANUAL_PAUSE_ERR);
            }
            addStreamingJobStateGaugeMetric(jobStatus, jobStatus.name(), job -> true);
        }
    }

    private static void addStreamingJobStateGaugeMetric(
            JobStatus jobStatus, String stateLabel, Predicate<StreamingInsertJob> filter) {

        GaugeMetric<Long> gauge = new GaugeMetric<Long>(
                "job", MetricUnit.NOUNIT, "streaming job statistics") {
            @Override
            public Long getValue() {
                if (!Env.getCurrentEnv().isMaster()) {
                    return 0L;
                }
                List<org.apache.doris.job.base.AbstractJob> jobs =
                        Env.getCurrentEnv().getJobManager().queryJobs(org.apache.doris.job.common.JobType.INSERT);

                return jobs.stream()
                        .filter(job -> job instanceof StreamingInsertJob)
                        .map(job -> (StreamingInsertJob) job)
                        .filter(job -> job.getJobStatus() == jobStatus)
                        .filter(filter)
                        .count();
            }
        };

        gauge.addLabel(new MetricLabel("job", "load"))
                .addLabel(new MetricLabel("type", "STREAMING_JOB"))
                .addLabel(new MetricLabel("state", stateLabel));
        DORIS_METRIC_REGISTER.addMetrics(gauge);
    }

    // Generate per-job metrics for streaming insert jobs.
    // Called on every /metrics request to keep labels (including offset) up-to-date.
    // Pattern follows generateBackendsTabletMetrics(): remove all previous metrics, then re-register.
    public static void updateStreamingJobPerJobMetrics() {
        if (!Env.getCurrentEnv().isMaster()) {
            return;
        }

        DORIS_METRIC_REGISTER.removeMetrics(STREAMING_JOB_PER_JOB_SCANNED_ROWS);
        DORIS_METRIC_REGISTER.removeMetrics(STREAMING_JOB_PER_JOB_LOAD_BYTES);
        DORIS_METRIC_REGISTER.removeMetrics(STREAMING_JOB_PER_JOB_FILTERED_ROWS);
        DORIS_METRIC_REGISTER.removeMetrics(STREAMING_JOB_PER_JOB_SUCCEED_TASK_COUNT);
        DORIS_METRIC_REGISTER.removeMetrics(STREAMING_JOB_PER_JOB_FAILED_TASK_COUNT);
        DORIS_METRIC_REGISTER.removeMetrics(STREAMING_JOB_PER_JOB_LAG_BYTES);
        DORIS_METRIC_REGISTER.removeMetrics(STREAMING_JOB_PER_JOB_LAG_MESSAGES);
        DORIS_METRIC_REGISTER.removeMetrics(STREAMING_JOB_PER_JOB_LAST_SOURCE_EVENT_TIMESTAMP_SECONDS);
        DORIS_METRIC_REGISTER.removeMetrics(STREAMING_JOB_PER_JOB_LAST_TASK_SUCCESS_TIME_SECONDS);

        try {
            List<org.apache.doris.job.base.AbstractJob> jobs =
                    Env.getCurrentEnv().getJobManager().queryJobs(org.apache.doris.job.common.JobType.INSERT);

            for (org.apache.doris.job.base.AbstractJob job : jobs) {
                if (!(job instanceof StreamingInsertJob)) {
                    continue;
                }
                StreamingInsertJob sJob = (StreamingInsertJob) job;
                String jobId = String.valueOf(sJob.getJobId());
                String jobName = sJob.getJobName();

                final StreamingJobStatistic stat;
                if (sJob.isTvfJob()) {
                    stat = sJob.getJobStatistic() != null ? sJob.getJobStatistic() : new StreamingJobStatistic();
                } else {
                    stat = sJob.getNonTxnJobStatistic() != null
                            ? sJob.getNonTxnJobStatistic() : new StreamingJobStatistic();
                }

                GaugeMetric<Long> scannedRows = new GaugeMetric<Long>(
                        STREAMING_JOB_PER_JOB_SCANNED_ROWS, MetricUnit.ROWS,
                        "per job scanned rows of streaming job") {
                    @Override
                    public Long getValue() {
                        return stat.getScannedRows();
                    }
                };
                scannedRows.addLabel(new MetricLabel("job_id", jobId))
                        .addLabel(new MetricLabel("job_name", jobName));
                DORIS_METRIC_REGISTER.addMetrics(scannedRows);

                GaugeMetric<Long> loadBytes = new GaugeMetric<Long>(
                        STREAMING_JOB_PER_JOB_LOAD_BYTES, MetricUnit.BYTES,
                        "per job load bytes of streaming job") {
                    @Override
                    public Long getValue() {
                        return stat.getLoadBytes();
                    }
                };
                loadBytes.addLabel(new MetricLabel("job_id", jobId))
                        .addLabel(new MetricLabel("job_name", jobName));
                DORIS_METRIC_REGISTER.addMetrics(loadBytes);

                GaugeMetric<Long> filteredRows = new GaugeMetric<Long>(
                        STREAMING_JOB_PER_JOB_FILTERED_ROWS, MetricUnit.ROWS,
                        "per job filtered rows of streaming job") {
                    @Override
                    public Long getValue() {
                        return stat.getFilteredRows();
                    }
                };
                filteredRows.addLabel(new MetricLabel("job_id", jobId))
                        .addLabel(new MetricLabel("job_name", jobName));
                DORIS_METRIC_REGISTER.addMetrics(filteredRows);

                GaugeMetric<Long> succeedTaskCount = new GaugeMetric<Long>(
                        STREAMING_JOB_PER_JOB_SUCCEED_TASK_COUNT, MetricUnit.NOUNIT,
                        "per job succeed task count of streaming job") {
                    @Override
                    public Long getValue() {
                        return sJob.getSucceedTaskCount().get();
                    }
                };
                succeedTaskCount.addLabel(new MetricLabel("job_id", jobId))
                        .addLabel(new MetricLabel("job_name", jobName));
                DORIS_METRIC_REGISTER.addMetrics(succeedTaskCount);

                GaugeMetric<Long> failedTaskCount = new GaugeMetric<Long>(
                        STREAMING_JOB_PER_JOB_FAILED_TASK_COUNT, MetricUnit.NOUNIT,
                        "per job failed task count of streaming job") {
                    @Override
                    public Long getValue() {
                        return sJob.getFailedTaskCount().get();
                    }
                };
                failedTaskCount.addLabel(new MetricLabel("job_id", jobId))
                        .addLabel(new MetricLabel("job_name", jobName));
                DORIS_METRIC_REGISTER.addMetrics(failedTaskCount);

                GaugeMetric<Long> lag = new GaugeMetric<Long>(
                        STREAMING_JOB_PER_JOB_LAG_BYTES, MetricUnit.BYTES,
                        "latest successfully observed source log lag in bytes, -1 means no valid observation") {
                    @Override
                    public Long getValue() {
                        return sJob.getLagBytes();
                    }
                };
                lag.addLabel(new MetricLabel("job_id", jobId))
                        .addLabel(new MetricLabel("job_name", jobName));
                DORIS_METRIC_REGISTER.addMetrics(lag);

                long lagMessages = sJob.getLagMessages();
                if (lagMessages >= 0) {
                    GaugeMetric<Long> messageLag = new GaugeMetric<Long>(
                            STREAMING_JOB_PER_JOB_LAG_MESSAGES, MetricUnit.NOUNIT,
                            "last observed approximate visible message backlog, excluding in-flight messages") {
                        @Override
                        public Long getValue() {
                            return lagMessages;
                        }
                    };
                    messageLag.addLabel(new MetricLabel("job_id", jobId))
                            .addLabel(new MetricLabel("job_name", jobName));
                    DORIS_METRIC_REGISTER.addMetrics(messageLag);
                }

                long lastSourceEventTimestampSeconds = sJob.getLastSourceEventTimestampSeconds();
                GaugeMetric<Long> lastSourceEventTimestamp = new GaugeMetric<Long>(
                        STREAMING_JOB_PER_JOB_LAST_SOURCE_EVENT_TIMESTAMP_SECONDS, MetricUnit.SECONDS,
                        "source event timestamp of the latest committed batch"
                                + " as Unix seconds, 0 means unavailable") {
                    @Override
                    public Long getValue() {
                        return lastSourceEventTimestampSeconds;
                    }
                };
                lastSourceEventTimestamp.addLabel(new MetricLabel("job_id", jobId))
                        .addLabel(new MetricLabel("job_name", jobName));
                DORIS_METRIC_REGISTER.addMetrics(lastSourceEventTimestamp);

                long lastTaskSuccessTimeSeconds = sJob.getLastTaskSuccessTimeSeconds();
                GaugeMetric<Long> lastTaskSuccessTime = new GaugeMetric<Long>(
                        STREAMING_JOB_PER_JOB_LAST_TASK_SUCCESS_TIME_SECONDS, MetricUnit.SECONDS,
                        "timestamp of the latest successful task completion as Unix seconds,"
                                + " 0 means no successful task") {
                    @Override
                    public Long getValue() {
                        return lastTaskSuccessTimeSeconds;
                    }
                };
                lastTaskSuccessTime.addLabel(new MetricLabel("job_id", jobId))
                        .addLabel(new MetricLabel("job_name", jobName));
                DORIS_METRIC_REGISTER.addMetrics(lastTaskSuccessTime);
            }
        } catch (Throwable t) {
            LOG.warn("failed to update streaming job per-job metrics", t);
        }
    }

    private static void initSystemMetrics() {
        // TCP retransSegs
        GaugeMetric<Long> tcpRetransSegs = (GaugeMetric<Long>) new GaugeMetric<Long>(
                "snmp", MetricUnit.NOUNIT, "All TCP packets retransmitted") {
            @Override
            public Long getValue() {
                return SYSTEM_METRICS.tcpRetransSegs;
            }
        };
        tcpRetransSegs.addLabel(new MetricLabel("name", "tcp_retrans_segs"));
        DORIS_METRIC_REGISTER.addSystemMetrics(tcpRetransSegs);

        // TCP inErrs
        GaugeMetric<Long> tpcInErrs = (GaugeMetric<Long>) new GaugeMetric<Long>(
                "snmp", MetricUnit.NOUNIT, "The number of all problematic TCP packets received") {
            @Override
            public Long getValue() {
                return SYSTEM_METRICS.tcpInErrs;
            }
        };
        tpcInErrs.addLabel(new MetricLabel("name", "tcp_in_errs"));
        DORIS_METRIC_REGISTER.addSystemMetrics(tpcInErrs);

        // TCP inSegs
        GaugeMetric<Long> tpcInSegs = (GaugeMetric<Long>) new GaugeMetric<Long>(
                "snmp", MetricUnit.NOUNIT, "The number of all TCP packets received") {
            @Override
            public Long getValue() {
                return SYSTEM_METRICS.tcpInSegs;
            }
        };
        tpcInSegs.addLabel(new MetricLabel("name", "tcp_in_segs"));
        DORIS_METRIC_REGISTER.addSystemMetrics(tpcInSegs);

        // TCP outSegs
        GaugeMetric<Long> tpcOutSegs = (GaugeMetric<Long>) new GaugeMetric<Long>(
                "snmp", MetricUnit.NOUNIT, "The number of all TCP packets send with RST") {
            @Override
            public Long getValue() {
                return SYSTEM_METRICS.tcpOutSegs;
            }
        };
        tpcOutSegs.addLabel(new MetricLabel("name", "tcp_out_segs"));
        DORIS_METRIC_REGISTER.addSystemMetrics(tpcOutSegs);

        // Memory Total
        GaugeMetric<Long> memTotal = (GaugeMetric<Long>) new GaugeMetric<Long>(
                "meminfo", MetricUnit.BYTES, "Total usable memory") {
            @Override
            public Long getValue() {
                return SYSTEM_METRICS.memTotal;
            }
        };
        memTotal.addLabel(new MetricLabel("name", "memory_total"));
        DORIS_METRIC_REGISTER.addSystemMetrics(memTotal);

        // Memory Free
        GaugeMetric<Long> memFree = (GaugeMetric<Long>) new GaugeMetric<Long>(
                "meminfo", MetricUnit.BYTES, "The amount of physical memory not used by the system") {
            @Override
            public Long getValue() {
                return SYSTEM_METRICS.memFree;
            }
        };
        memFree.addLabel(new MetricLabel("name", "memory_free"));
        DORIS_METRIC_REGISTER.addSystemMetrics(memFree);

        // Memory Total
        GaugeMetric<Long> memAvailable = (GaugeMetric<Long>) new GaugeMetric<Long>("meminfo", MetricUnit.BYTES,
                "An estimate of how much memory is available for starting new applications, without swapping") {
            @Override
            public Long getValue() {
                return SYSTEM_METRICS.memAvailable;
            }
        };
        memAvailable.addLabel(new MetricLabel("name", "memory_available"));
        DORIS_METRIC_REGISTER.addSystemMetrics(memAvailable);

        // Buffers
        GaugeMetric<Long> buffers = (GaugeMetric<Long>) new GaugeMetric<Long>("meminfo", MetricUnit.BYTES,
                "Memory in buffer cache, so relatively temporary storage for raw disk blocks") {
            @Override
            public Long getValue() {
                return SYSTEM_METRICS.buffers;
            }
        };
        buffers.addLabel(new MetricLabel("name", "buffers"));
        DORIS_METRIC_REGISTER.addSystemMetrics(buffers);

        // Cached
        GaugeMetric<Long> cached = (GaugeMetric<Long>) new GaugeMetric<Long>(
                "meminfo", MetricUnit.BYTES, "Memory in the pagecache (Diskcache and Shared Memory)") {
            @Override
            public Long getValue() {
                return SYSTEM_METRICS.cached;
            }
        };
        cached.addLabel(new MetricLabel("name", "cached"));
        DORIS_METRIC_REGISTER.addSystemMetrics(cached);
    }

    // to generate the metrics related to tablets of each backends
    // this metric is reentrant, so that we can add or remove metric along with the backend add or remove
    // at runtime.
    public static void generateBackendsTabletMetrics() {
        // remove all previous 'tablet' metric
        DORIS_METRIC_REGISTER.removeMetrics(TABLET_NUM);
        DORIS_METRIC_REGISTER.removeMetrics(TABLET_MAX_COMPACTION_SCORE);

        SystemInfoService infoService = Env.getCurrentSystemInfo();

        for (Long beId : infoService.getAllBackendIds(false)) {
            Backend be = infoService.getBackend(beId);
            if (be == null) {
                continue;
            }

            // tablet number of each backends
            GaugeMetric<Long> tabletNum = new GaugeMetric<Long>(TABLET_NUM, MetricUnit.NOUNIT, "tablet number") {
                @Override
                public Long getValue() {
                    if (!Env.getCurrentEnv().isMaster()) {
                        return 0L;
                    }
                    return (long) infoService.getTabletNumByBackendId(beId);
                }
            };
            tabletNum.addLabel(new MetricLabel("backend",
                    NetUtils.getHostPortInAccessibleFormat(be.getHost(), be.getHeartbeatPort())));
            DORIS_METRIC_REGISTER.addMetrics(tabletNum);

            // max compaction score of tablets on each backends
            GaugeMetric<Long> tabletMaxCompactionScore = new GaugeMetric<Long>(TABLET_MAX_COMPACTION_SCORE,
                    MetricUnit.NOUNIT, "tablet max compaction score") {
                @Override
                public Long getValue() {
                    if (!Env.getCurrentEnv().isMaster()) {
                        return 0L;
                    }
                    return be.getTabletMaxCompactionScore();
                }
            };
            tabletMaxCompactionScore.addLabel(new MetricLabel("backend",
                    NetUtils.getHostPortInAccessibleFormat(be.getHost(), be.getHeartbeatPort())));
            DORIS_METRIC_REGISTER.addMetrics(tabletMaxCompactionScore);

        } // end for backends
    }

    public static synchronized String getMetric(MetricVisitor visitor) {
        if (!isInit) {
            return "";
        }

        // update the metrics first
        updateMetrics();

        // update load job metrics
        updateLoadJobMetrics();

        // update per-job routine load metrics
        updateRoutineLoadJobPerJobMetrics();

        // update per-job streaming job metrics
        updateStreamingJobPerJobMetrics();

        // jvm
        JvmService jvmService = new JvmService();
        JvmStats jvmStats = jvmService.stats();
        visitor.visitJvm(jvmStats);

        // doris metrics and system metrics.
        DORIS_METRIC_REGISTER.accept(visitor);

        // histogram
        visitHistograms(visitor);

        visitor.visitNodeInfo();

        visitor.visitCloudTableStats();

        visitor.visitWorkloadGroup();

        ChangelogMonitorSnapshot snapshot = Env.getCurrentEnv().getChangelogMonitor().getSnapshot();
        if (snapshot != null) {
            IvmRefreshSnapshotMetrics.visit(visitor, snapshot);
        }
        return visitor.finish();
    }

    // One counter per reason, keyed by the reason as the task records it and labeled with it in lower case.
    private static Map<String, LongCounterMetric> addIvmRefreshReasonCounters(String name, String description,
            List<String> reasons) {
        Map<String, LongCounterMetric> counters = Maps.newHashMap();
        for (String reason : reasons) {
            LongCounterMetric counter = new LongCounterMetric(name, MetricUnit.NOUNIT, description);
            counter.addLabel(new MetricLabel("reason", reason.toLowerCase()));
            DORIS_METRIC_REGISTER.addMetrics(counter);
            counters.put(reason, counter);
        }
        return counters;
    }

    public static <M extends Metric<?>> AutoMappedMetric<M> addLabeledMetrics(String label, Supplier<M> metric) {
        return new AutoMappedMetric<>(value -> {
            M m = metric.get();
            m.addLabel(new MetricLabel(label, value));
            MetricRepo.DORIS_METRIC_REGISTER.addMetrics(m);
            return m;
        });
    }

    public static void syncUserConnectionMaxMetrics() {
        if (USER_GAUGE_CONNECTION_MAX == null) {
            return;
        }
        Env.getServingEnv().getAuth().getMaxConnForAllUsers()
                .forEach(MetricRepo::updateUserConnectionMaxMetric);
    }

    public static void updateUserConnectionMaxMetric(Auth auth, String user, long maxConn) {
        if (USER_GAUGE_CONNECTION_MAX == null || Env.getServingEnv().getAuth() != auth) {
            return;
        }
        updateUserConnectionMaxMetric(user, maxConn);
    }

    public static void updateUserConnectionMaxMetric(String user, long maxConn) {
        if (USER_GAUGE_CONNECTION_MAX == null) {
            return;
        }
        USER_GAUGE_CONNECTION_MAX.getOrAdd(user).setValue(maxConn);
    }

    public static void removeUserConnectionMaxMetric(Auth auth, String user) {
        if (USER_GAUGE_CONNECTION_MAX == null || Env.getServingEnv().getAuth() != auth) {
            return;
        }
        removeUserConnectionMaxMetric(user);
    }

    public static void removeUserConnectionMaxMetric(String user) {
        if (USER_GAUGE_CONNECTION_MAX == null) {
            return;
        }
        GaugeMetricImpl<Long> metric = USER_GAUGE_CONNECTION_MAX.getMetrics().get(user);
        if (metric == null) {
            return;
        }
        DORIS_METRIC_REGISTER.removeMetricsByNameAndLabels(metric.getName(), metric.getLabels());
        USER_GAUGE_CONNECTION_MAX.remove(user);
    }

    public static void visitHistograms(MetricVisitor visitor) {
        SortedMap<String, Histogram> histograms = METRIC_REGISTER.getHistograms();
        for (Map.Entry<String, Histogram> entry : histograms.entrySet()) {
            visitor.visitHistogram(MetricVisitor.FE_PREFIX, entry.getKey(), entry.getValue());
        }

        DORIS_METRIC_REGISTER.acceptHistograms(visitor);
    }

    /*
     * Example Prometheus output for a running event-driven cluster warm-up job. MetricVisitor adds the
     * "doris_fe_" prefix to the metric names registered below.
     *
     * doris_fe_file_cache_warm_up_sync_job_info{
     *   job_id="1778211593204", job_type="CLUSTER", sync_mode="EVENT_DRIVEN",
     *   sync_event="LOAD", job_state="RUNNING", src_cluster_name="warmup_source",
     *   dst_cluster_name="warmup_target"
     * } 1
     * doris_fe_file_cache_warm_up_sync_job_size_bytes{
     *   job_id="1778211593204", job_type="CLUSTER", src_cluster_name="warmup_source",
     *   dst_cluster_name="warmup_target", side="src", window="5m"
     * } 113246208
     * doris_fe_file_cache_warm_up_sync_job_size_bytes{
     *   job_id="1778211593204", job_type="CLUSTER", src_cluster_name="warmup_source",
     *   dst_cluster_name="warmup_target", side="dst", window="5m"
     * } 100663296
     *
     * The size metric emits the same label shape for side=(src,dst) and window=(5m,30m,1h).
     */
    public static void syncCloudWarmUpSyncJobMetricDefinitions(Collection<CloudWarmUpJob> jobs) {
        if (!MetricRepo.isInit || Config.isNotCloudMode()) {
            clearCloudWarmUpSyncJobMetrics();
            return;
        }

        Collection<CloudWarmUpJob> currentJobs = jobs == null ? Collections.emptyList() : jobs;
        Set<String> currentMetricKeys = new HashSet<>();
        for (CloudWarmUpJob job : currentJobs) {
            if (job == null) {
                continue;
            }
            registerCloudWarmUpSyncJobMetrics(job, currentMetricKeys);
        }
        CLOUD_WARM_UP_SYNC_JOB_METRICS.entrySet().removeIf(entry -> {
            if (currentMetricKeys.contains(entry.getKey())) {
                return false;
            }
            CloudWarmUpSyncJobGauge metric = entry.getValue();
            DORIS_METRIC_REGISTER.removeMetricsByNameAndLabels(metric.getName(), metric.getLabels());
            return true;
        });
    }

    private static void clearCloudWarmUpSyncJobMetrics() {
        CLOUD_WARM_UP_SYNC_JOB_METRICS.forEach((key, metric) ->
                DORIS_METRIC_REGISTER.removeMetricsByNameAndLabels(metric.getName(), metric.getLabels()));
        CLOUD_WARM_UP_SYNC_JOB_METRICS.clear();
    }

    private static void registerCloudWarmUpSyncJobMetrics(CloudWarmUpJob job, Set<String> currentMetricKeys) {
        String jobId = String.valueOf(job.getJobId());
        String jobType = labelValue(job.getJobType());
        String srcClusterName = labelValue(job.getSrcClusterName());
        String dstClusterName = labelValue(job.getDstClusterName());

        List<MetricLabel> infoLabels = new ArrayList<>();
        infoLabels.add(new MetricLabel("job_id", jobId));
        infoLabels.add(new MetricLabel("job_type", jobType));
        infoLabels.add(new MetricLabel("sync_mode", labelValue(job.getSyncMode())));
        infoLabels.add(new MetricLabel("sync_event", labelValue(job.getSyncEvent())));
        infoLabels.add(new MetricLabel("job_state", labelValue(job.getJobState())));
        infoLabels.add(new MetricLabel("src_cluster_name", srcClusterName));
        infoLabels.add(new MetricLabel("dst_cluster_name", dstClusterName));
        addCloudWarmUpSyncJobGauge(currentMetricKeys, "file_cache_warm_up_sync_job_info", MetricUnit.NOUNIT,
                "warm up sync job info", infoLabels, job, currentJob -> 1L);

        if (!job.isEventDriven() || job.isDone()) {
            return;
        }

        for (String window : new String[] {"5m", "30m", "1h"}) {
            for (String side : new String[] {"src", "dst"}) {
                List<MetricLabel> labels = new ArrayList<>();
                labels.add(new MetricLabel("job_id", jobId));
                labels.add(new MetricLabel("job_type", jobType));
                labels.add(new MetricLabel("src_cluster_name", srcClusterName));
                labels.add(new MetricLabel("dst_cluster_name", dstClusterName));
                labels.add(new MetricLabel("side", side));
                labels.add(new MetricLabel("window", window));
                addCloudWarmUpSyncJobGauge(currentMetricKeys, "file_cache_warm_up_sync_job_size_bytes",
                        MetricUnit.BYTES, "warm up sync job source or target total size in bytes",
                        labels, job, currentJob -> getCloudWarmUpSyncJobSizeBytes(currentJob, side, window));
            }
        }

        List<MetricLabel> labels = new ArrayList<>();
        labels.add(new MetricLabel("job_id", jobId));
        labels.add(new MetricLabel("job_type", jobType));
        labels.add(new MetricLabel("src_cluster_name", srcClusterName));
        labels.add(new MetricLabel("dst_cluster_name", dstClusterName));
        // Trigger gap observes active event-driven warm-up lag in time: source latest trigger time
        // minus the target-side progress watermark collected from BEs.
        addCloudWarmUpSyncJobGauge(currentMetricKeys, "file_cache_warm_up_sync_job_trigger_gap_ms",
                MetricUnit.MILLISECONDS, "warm up sync job trigger progress gap in milliseconds",
                labels, job, MetricRepo::getCloudWarmUpSyncJobTriggerGapMs);
    }

    private static void addCloudWarmUpSyncJobGauge(Set<String> currentMetricKeys, String name, MetricUnit unit,
            String description, List<MetricLabel> labels, CloudWarmUpJob job,
            ToLongFunction<CloudWarmUpJob> valueFunction) {
        String key = metricKey(name, labels);
        currentMetricKeys.add(key);
        CloudWarmUpSyncJobGauge gauge = new CloudWarmUpSyncJobGauge(name, unit, description, labels, job,
                valueFunction);
        CloudWarmUpSyncJobGauge existingGauge = CLOUD_WARM_UP_SYNC_JOB_METRICS.putIfAbsent(key, gauge);
        if (existingGauge == null) {
            DORIS_METRIC_REGISTER.addMetrics(gauge);
        } else {
            existingGauge.setJob(job);
        }
    }

    private static class CloudWarmUpSyncJobGauge extends GaugeMetric<Long> {
        private volatile CloudWarmUpJob job;
        private final ToLongFunction<CloudWarmUpJob> valueFunction;

        CloudWarmUpSyncJobGauge(String name, MetricUnit unit, String description, List<MetricLabel> labels,
                CloudWarmUpJob job, ToLongFunction<CloudWarmUpJob> valueFunction) {
            super(name, unit, description);
            this.job = job;
            this.valueFunction = valueFunction;
            setLabels(labels);
        }

        void setJob(CloudWarmUpJob job) {
            this.job = job;
        }

        @Override
        public Long getValue() {
            CloudWarmUpJob currentJob = job;
            if (currentJob == null) {
                return 0L;
            }
            try {
                return valueFunction.applyAsLong(currentJob);
            } catch (Exception e) {
                return 0L;
            }
        }
    }

    private static String metricKey(String name, List<MetricLabel> labels) {
        StringBuilder sb = new StringBuilder(name);
        for (MetricLabel label : labels) {
            sb.append('|').append(label.getKey()).append('=').append(label.getValue());
        }
        return sb.toString();
    }

    private static String labelValue(Object value) {
        return value == null ? "" : value.toString();
    }

    private static JobWarmUpStats getCloudWarmUpSyncJobStats(CloudWarmUpJob job) {
        JobWarmUpStats stats = job.getSyncStats();
        return stats == null ? new JobWarmUpStats() : stats;
    }

    private static long getCloudWarmUpSyncJobSizeBytes(CloudWarmUpJob job, String side, String window) {
        JobWarmUpStats stats = getCloudWarmUpSyncJobStats(job);
        switch (side) {
            case "src":
                return byWindow(window, stats.requestedSegmentSize5m + stats.requestedIndexSize5m,
                        stats.requestedSegmentSize30m + stats.requestedIndexSize30m,
                        stats.requestedSegmentSize1h + stats.requestedIndexSize1h);
            case "dst":
                return byWindow(window, stats.finishSegmentSize5m + stats.finishIndexSize5m,
                        stats.finishSegmentSize30m + stats.finishIndexSize30m,
                        stats.finishSegmentSize1h + stats.finishIndexSize1h);
            default:
                return 0L;
        }
    }

    private static long getCloudWarmUpSyncJobTriggerGapMs(CloudWarmUpJob job) {
        return getCloudWarmUpSyncJobStats(job).triggerGapMs;
    }

    private static long byWindow(String window, long value5m, long value30m, long value1h) {
        switch (window) {
            case "5m":
                return value5m;
            case "30m":
                return value30m;
            case "1h":
                return value1h;
            default:
                return 0;
        }
    }

    // update some metrics to make a ready to be visited
    private static void updateMetrics() {
        SYSTEM_METRICS.update();
    }

    public static synchronized List<Metric> getMetricsByName(String name) {
        return DORIS_METRIC_REGISTER.getMetricsByName(name);
    }

    private static void updateLoadJobMetrics() {
        LoadManager loadManager = Env.getCurrentEnv().getLoadManager();
        MetricRepo.loadJobNum = loadManager.getLoadJobNum();
    }

    private static long getLoadJobNum(EtlJobType jobType, JobState jobState) {
        return MetricRepo.loadJobNum.getOrDefault(Pair.of(jobType, jobState), 0L);
    }

    public static void registerCloudMetrics(String clusterId, String clusterName) {
        if (!MetricRepo.isInit || Config.isNotCloudMode() || Strings.isNullOrEmpty(clusterName)
                || Strings.isNullOrEmpty(clusterId)) {
            return;
        }
        List<MetricLabel> labels = new ArrayList<>();
        labels.add(new MetricLabel("cluster_id", clusterId));
        labels.add(new MetricLabel("cluster_name", clusterName));

        LongCounterMetric requestAllCounter = CloudMetrics.CLUSTER_REQUEST_ALL_COUNTER.getOrAdd(clusterId);
        requestAllCounter.setLabels(labels);
        MetricRepo.DORIS_METRIC_REGISTER.addMetrics(requestAllCounter);

        LongCounterMetric queryAllCounter = CloudMetrics.CLUSTER_QUERY_ALL_COUNTER.getOrAdd(clusterId);
        queryAllCounter.setLabels(labels);
        MetricRepo.DORIS_METRIC_REGISTER.addMetrics(queryAllCounter);

        LongCounterMetric queryErrCounter = CloudMetrics.CLUSTER_QUERY_ERR_COUNTER.getOrAdd(clusterId);
        queryErrCounter.setLabels(labels);
        MetricRepo.DORIS_METRIC_REGISTER.addMetrics(queryErrCounter);

        LongCounterMetric warmUpJobExecCounter = CloudMetrics.CLUSTER_WARM_UP_JOB_EXEC_COUNT.getOrAdd(clusterId);
        warmUpJobExecCounter.setLabels(labels);
        MetricRepo.DORIS_METRIC_REGISTER.addMetrics(warmUpJobExecCounter);

        LongCounterMetric warmUpJobRequestedTablets =
                CloudMetrics.CLUSTER_WARM_UP_JOB_REQUESTED_TABLETS.getOrAdd(clusterId);
        warmUpJobRequestedTablets.setLabels(labels);
        MetricRepo.DORIS_METRIC_REGISTER.addMetrics(warmUpJobRequestedTablets);

        LongCounterMetric warmUpJobFinishedTablets =
                CloudMetrics.CLUSTER_WARM_UP_JOB_FINISHED_TABLETS.getOrAdd(clusterId);
        warmUpJobFinishedTablets.setLabels(labels);
        MetricRepo.DORIS_METRIC_REGISTER.addMetrics(warmUpJobFinishedTablets);

        GaugeMetricImpl<Double> requestPerSecondGauge = CloudMetrics.CLUSTER_REQUEST_PER_SECOND_GAUGE
                .getOrAdd(clusterId);
        requestPerSecondGauge.setLabels(labels);
        MetricRepo.DORIS_METRIC_REGISTER.addMetrics(requestPerSecondGauge);

        GaugeMetricImpl<Double> queryPerSecondGauge = CloudMetrics.CLUSTER_QUERY_PER_SECOND_GAUGE.getOrAdd(clusterId);
        queryPerSecondGauge.setLabels(labels);
        MetricRepo.DORIS_METRIC_REGISTER.addMetrics(queryPerSecondGauge);

        GaugeMetricImpl<Double> queryErrRateGauge = CloudMetrics.CLUSTER_QUERY_ERR_RATE_GAUGE.getOrAdd(clusterId);
        queryErrRateGauge.setLabels(labels);
        MetricRepo.DORIS_METRIC_REGISTER.addMetrics(queryErrRateGauge);

        String key = clusterId + CloudMetrics.CLOUD_CLUSTER_DELIMITER + clusterName;
        CloudMetrics.CLUSTER_QUERY_LATENCY_HISTO.getOrAdd(key);

        LongCounterMetric clusterCloudPartitionBalanceNum =
                CloudMetrics.CLUSTER_CLOUD_PARTITION_BALANCE_NUM.getOrAdd(clusterId);
        clusterCloudPartitionBalanceNum.setLabels(labels);
        MetricRepo.DORIS_METRIC_REGISTER.addMetrics(clusterCloudPartitionBalanceNum);

        LongCounterMetric clusterCloudTableBalanceNum =
                CloudMetrics.CLUSTER_CLOUD_TABLE_BALANCE_NUM.getOrAdd(clusterId);
        clusterCloudTableBalanceNum.setLabels(labels);
        MetricRepo.DORIS_METRIC_REGISTER.addMetrics(clusterCloudTableBalanceNum);

        LongCounterMetric clusterCloudGlobalBalanceNum =
                CloudMetrics.CLUSTER_CLOUD_GLOBAL_BALANCE_NUM.getOrAdd(clusterId);
        clusterCloudGlobalBalanceNum.setLabels(labels);
        MetricRepo.DORIS_METRIC_REGISTER.addMetrics(clusterCloudGlobalBalanceNum);

        LongCounterMetric clusterCloudSmoothUpgradeBalanceNum =
                CloudMetrics.CLUSTER_CLOUD_SMOOTH_UPGRADE_BALANCE_NUM.getOrAdd(clusterId);
        clusterCloudSmoothUpgradeBalanceNum.setLabels(labels);
        MetricRepo.DORIS_METRIC_REGISTER.addMetrics(clusterCloudSmoothUpgradeBalanceNum);

        LongCounterMetric clusterCloudWarmUpBalanceNum =
                CloudMetrics.CLUSTER_CLOUD_WARM_UP_CACHE_BALANCE_NUM.getOrAdd(clusterId);
        clusterCloudWarmUpBalanceNum.setLabels(labels);
        MetricRepo.DORIS_METRIC_REGISTER.addMetrics(clusterCloudWarmUpBalanceNum);

    }

    public static void increaseClusterRequestAll(String clusterName) {
        if (!MetricRepo.isInit || Config.isNotCloudMode() || Strings.isNullOrEmpty(clusterName)) {
            return;
        }
        String clusterId = ((CloudSystemInfoService) Env.getCurrentSystemInfo())
                .getCloudClusterNameToId(true).get(clusterName);
        if (Strings.isNullOrEmpty(clusterId)) {
            return;
        }
        LongCounterMetric counter = CloudMetrics.CLUSTER_REQUEST_ALL_COUNTER.getOrAdd(clusterId);
        List<MetricLabel> labels = new ArrayList<>();
        counter.increase(1L);
        labels.add(new MetricLabel("cluster_id", clusterId));
        labels.add(new MetricLabel("cluster_name", clusterName));
        counter.setLabels(labels);
        MetricRepo.DORIS_METRIC_REGISTER.addMetrics(counter);
    }

    public static void increaseClusterQueryAll(String clusterName) {
        if (!MetricRepo.isInit || Config.isNotCloudMode() || Strings.isNullOrEmpty(clusterName)) {
            return;
        }
        String clusterId = ((CloudSystemInfoService) Env.getCurrentSystemInfo())
                .getCloudClusterNameToId(true).get(clusterName);
        if (Strings.isNullOrEmpty(clusterId)) {
            return;
        }
        LongCounterMetric counter = CloudMetrics.CLUSTER_QUERY_ALL_COUNTER.getOrAdd(clusterId);
        List<MetricLabel> labels = new ArrayList<>();
        counter.increase(1L);
        labels.add(new MetricLabel("cluster_id", clusterId));
        labels.add(new MetricLabel("cluster_name", clusterName));
        counter.setLabels(labels);
        MetricRepo.DORIS_METRIC_REGISTER.addMetrics(counter);
    }

    public static void increaseClusterQueryErr(String clusterName) {
        if (!MetricRepo.isInit || Config.isNotCloudMode() || Strings.isNullOrEmpty(clusterName)) {
            return;
        }
        String clusterId = ((CloudSystemInfoService) Env.getCurrentSystemInfo())
                .getCloudClusterNameToId(true).get(clusterName);
        if (Strings.isNullOrEmpty(clusterId)) {
            return;
        }
        LongCounterMetric counter = CloudMetrics.CLUSTER_QUERY_ERR_COUNTER.getOrAdd(clusterId);
        List<MetricLabel> labels = new ArrayList<>();
        counter.increase(1L);
        labels.add(new MetricLabel("cluster_id", clusterId));
        labels.add(new MetricLabel("cluster_name", clusterName));
        counter.setLabels(labels);
        MetricRepo.DORIS_METRIC_REGISTER.addMetrics(counter);
    }

    public static void increaseClusterWarmUpJobExecCount(String clusterName) {
        if (!MetricRepo.isInit || Config.isNotCloudMode() || Strings.isNullOrEmpty(clusterName)) {
            return;
        }
        String clusterId = ((CloudSystemInfoService) Env.getCurrentSystemInfo())
                .getCloudClusterNameToId(true).get(clusterName);
        if (Strings.isNullOrEmpty(clusterId)) {
            return;
        }
        LongCounterMetric counter = CloudMetrics.CLUSTER_WARM_UP_JOB_EXEC_COUNT.getOrAdd(clusterId);
        List<MetricLabel> labels = new ArrayList<>();
        counter.increase(1L);
        labels.add(new MetricLabel("cluster_id", clusterId));
        labels.add(new MetricLabel("cluster_name", clusterName));
        counter.setLabels(labels);
        MetricRepo.DORIS_METRIC_REGISTER.addMetrics(counter);
    }

    public static void increaseClusterWarmUpJobRequestedTablets(String clusterName, long tablets) {
        if (!MetricRepo.isInit || Config.isNotCloudMode() || Strings.isNullOrEmpty(clusterName)) {
            return;
        }
        String clusterId = ((CloudSystemInfoService) Env.getCurrentSystemInfo())
                .getCloudClusterNameToId(true).get(clusterName);
        if (Strings.isNullOrEmpty(clusterId)) {
            return;
        }
        LongCounterMetric counter = CloudMetrics.CLUSTER_WARM_UP_JOB_REQUESTED_TABLETS.getOrAdd(clusterId);
        List<MetricLabel> labels = new ArrayList<>();
        counter.increase(tablets);
        labels.add(new MetricLabel("cluster_id", clusterId));
        labels.add(new MetricLabel("cluster_name", clusterName));
        counter.setLabels(labels);
        MetricRepo.DORIS_METRIC_REGISTER.addMetrics(counter);
    }

    public static void increaseClusterWarmUpJobFinishedTablets(String clusterName, long bytes) {
        if (!MetricRepo.isInit || Config.isNotCloudMode() || Strings.isNullOrEmpty(clusterName)) {
            return;
        }
        String clusterId = ((CloudSystemInfoService) Env.getCurrentSystemInfo())
                .getCloudClusterNameToId(true).get(clusterName);
        if (Strings.isNullOrEmpty(clusterId)) {
            return;
        }
        LongCounterMetric counter = CloudMetrics.CLUSTER_WARM_UP_JOB_FINISHED_TABLETS.getOrAdd(clusterId);
        List<MetricLabel> labels = new ArrayList<>();
        counter.increase(bytes);
        labels.add(new MetricLabel("cluster_id", clusterId));
        labels.add(new MetricLabel("cluster_name", clusterName));
        counter.setLabels(labels);
        MetricRepo.DORIS_METRIC_REGISTER.addMetrics(counter);
    }

    public static void updateClusterWarmUpJobLatestStartTime(
            String jobId, String srcClusterName, String dstClusterName, long timeMs) {
        if (!MetricRepo.isInit || Config.isNotCloudMode() || Strings.isNullOrEmpty(jobId)) {
            return;
        }
        LongCounterMetric time = CloudMetrics.CLUSTER_WARM_UP_JOB_LATEST_START_TIME.getOrAdd(jobId);
        List<MetricLabel> labels = new ArrayList<>();
        time.update(timeMs);
        labels.add(new MetricLabel("job_id", jobId));
        labels.add(new MetricLabel("src_cluster_name", srcClusterName));
        labels.add(new MetricLabel("dst_cluster_name", dstClusterName));
        time.setLabels(labels);
        MetricRepo.DORIS_METRIC_REGISTER.addMetrics(time);
    }

    public static void updateClusterWarmUpJobLastFinishTime(
            String jobId, String srcClusterName, String dstClusterName, long timeMs) {
        if (!MetricRepo.isInit || Config.isNotCloudMode() || Strings.isNullOrEmpty(jobId)) {
            return;
        }
        LongCounterMetric time = CloudMetrics.CLUSTER_WARM_UP_JOB_LAST_FINISH_TIME.getOrAdd(jobId);
        List<MetricLabel> labels = new ArrayList<>();
        time.update(timeMs);
        labels.add(new MetricLabel("job_id", jobId));
        labels.add(new MetricLabel("src_cluster_name", srcClusterName));
        labels.add(new MetricLabel("dst_cluster_name", dstClusterName));
        time.setLabels(labels);
        MetricRepo.DORIS_METRIC_REGISTER.addMetrics(time);
    }

    public static void updateClusterRequestPerSecond(String clusterId, double value, List<MetricLabel> labels) {
        if (!MetricRepo.isInit || Config.isNotCloudMode() || Strings.isNullOrEmpty(clusterId)) {
            return;
        }
        GaugeMetricImpl<Double> gauge = CloudMetrics.CLUSTER_REQUEST_PER_SECOND_GAUGE.getOrAdd(clusterId);
        gauge.setValue(value);
        gauge.setLabels(labels);
        MetricRepo.DORIS_METRIC_REGISTER.addMetrics(gauge);
    }

    public static void updateClusterQueryPerSecond(String clusterId, double value, List<MetricLabel> labels) {
        if (!MetricRepo.isInit || Config.isNotCloudMode() || Strings.isNullOrEmpty(clusterId)) {
            return;
        }
        GaugeMetricImpl<Double> gauge = CloudMetrics.CLUSTER_QUERY_PER_SECOND_GAUGE.getOrAdd(clusterId);
        gauge.setValue(value);
        gauge.setLabels(labels);
        MetricRepo.DORIS_METRIC_REGISTER.addMetrics(gauge);
    }

    public static void updateClusterQueryErrRate(String clusterId, double value, List<MetricLabel> labels) {
        if (!MetricRepo.isInit || Config.isNotCloudMode() || Strings.isNullOrEmpty(clusterId)) {
            return;
        }
        GaugeMetricImpl<Double> gauge = CloudMetrics.CLUSTER_QUERY_ERR_RATE_GAUGE.getOrAdd(clusterId);
        gauge.setValue(value);
        gauge.setLabels(labels);
        MetricRepo.DORIS_METRIC_REGISTER.addMetrics(gauge);
    }

    public static void updateMetaServiceRpcPerSecond(String methodName, double value, List<MetricLabel> labels) {
        if (!MetricRepo.isInit || Config.isNotCloudMode() || Strings.isNullOrEmpty(methodName)) {
            return;
        }
        GaugeMetricImpl<Double> gauge = CloudMetrics.META_SERVICE_RPC_PER_SECOND.getOrAdd(methodName);
        gauge.setValue(value);
        gauge.setLabels(labels);
        MetricRepo.DORIS_METRIC_REGISTER.addMetrics(gauge);
    }

    public static void updateClusterBackendAlive(String clusterName, String clusterId, String ipAddress,
            boolean alive) {
        if (!MetricRepo.isInit || Config.isNotCloudMode() || Strings.isNullOrEmpty(clusterName)
                || Strings.isNullOrEmpty(clusterId) || Strings.isNullOrEmpty(ipAddress)) {
            return;
        }
        String key = clusterId + "_" + ipAddress;
        GaugeMetricImpl<Integer> metric = CloudMetrics.CLUSTER_BACKEND_ALIVE.getOrAdd(key);
        metric.setValue(alive ? 1 : 0);
        List<MetricLabel> labels = new ArrayList<>();
        labels.add(new MetricLabel("cluster_id", clusterId));
        labels.add(new MetricLabel("cluster_name", clusterName));
        labels.add(new MetricLabel("address", ipAddress));
        metric.setLabels(labels);
        MetricRepo.DORIS_METRIC_REGISTER.addMetrics(metric);
    }

    public static void updateClusterBackendAliveTotal(String clusterName, String clusterId, int aliveNum) {
        if (!MetricRepo.isInit || Config.isNotCloudMode() || Strings.isNullOrEmpty(clusterName)
                || Strings.isNullOrEmpty(clusterId)) {
            return;
        }
        GaugeMetricImpl<Integer> gauge = CloudMetrics.CLUSTER_BACKEND_ALIVE_TOTAL.getOrAdd(clusterId);
        gauge.setValue(aliveNum);
        List<MetricLabel> labels = new ArrayList<>();
        labels.add(new MetricLabel("cluster_id", clusterId));
        labels.add(new MetricLabel("cluster_name", clusterName));
        gauge.setLabels(labels);
        MetricRepo.DORIS_METRIC_REGISTER.addMetrics(gauge);
    }

    public static void updateClusterQueryLatency(String clusterName, long elapseMs) {
        if (!MetricRepo.isInit || Config.isNotCloudMode() || Strings.isNullOrEmpty(clusterName)) {
            return;
        }
        String clusterId = ((CloudSystemInfoService) Env.getCurrentSystemInfo())
                .getCloudClusterNameToId(true).get(clusterName);
        if (Strings.isNullOrEmpty(clusterId)) {
            return;
        }
        String key = clusterId + CloudMetrics.CLOUD_CLUSTER_DELIMITER + clusterName;
        CloudMetrics.CLUSTER_QUERY_LATENCY_HISTO.getOrAdd(key).update(elapseMs);
    }

    public static void updateClusterCloudBalanceNum(String clusterName, String clusterId,
                                                    CloudTabletRebalancer.StatType type, long num) {
        if (!MetricRepo.isInit || Config.isNotCloudMode() || Strings.isNullOrEmpty(clusterName)
                || Strings.isNullOrEmpty(clusterId)) {
            return;
        }
        LongCounterMetric counter = null;
        switch (type) {
            case PARTITION:
                counter = CloudMetrics.CLUSTER_CLOUD_PARTITION_BALANCE_NUM.getOrAdd(clusterId);
                break;
            case TABLE:
                counter = CloudMetrics.CLUSTER_CLOUD_TABLE_BALANCE_NUM.getOrAdd(clusterId);
                break;
            case GLOBAL:
                counter = CloudMetrics.CLUSTER_CLOUD_GLOBAL_BALANCE_NUM.getOrAdd(clusterId);
                break;
            case SMOOTH_UPGRADE:
                counter = CloudMetrics.CLUSTER_CLOUD_SMOOTH_UPGRADE_BALANCE_NUM.getOrAdd(clusterId);
                break;
            case WARM_UP_CACHE:
                counter = CloudMetrics.CLUSTER_CLOUD_WARM_UP_CACHE_BALANCE_NUM.getOrAdd(clusterId);
                break;
            default:
                return;
        }
        List<MetricLabel> labels = new ArrayList<>();
        counter.update(num);
        labels.add(new MetricLabel("cluster_id", clusterId));
        labels.add(new MetricLabel("cluster_name", clusterName));
        counter.setLabels(labels);
        MetricRepo.DORIS_METRIC_REGISTER.addMetrics(counter);
    }

    public static void updateCloudTabletRebalancerMetrics(long durationMs, long allocatedBytes,
                                                           long tabletScanCount) {
        if (!MetricRepo.isInit || Config.isNotCloudMode()) {
            return;
        }
        CloudMetrics.CLOUD_TABLET_REBALANCER_ROUND_TOTAL.increase(1L);
        CloudMetrics.CLOUD_TABLET_REBALANCER_DURATION_MS_TOTAL.increase(durationMs);
        CloudMetrics.CLOUD_TABLET_REBALANCER_LAST_ROUND_DURATION_MS.setValue(durationMs);
        CloudMetrics.CLOUD_TABLET_REBALANCER_TABLET_SCAN_TOTAL.increase(tabletScanCount);
        CloudMetrics.CLOUD_TABLET_REBALANCER_LAST_ROUND_ALLOCATED_BYTES.setValue(allocatedBytes);
        if (allocatedBytes >= 0L) {
            CloudMetrics.CLOUD_TABLET_REBALANCER_ALLOCATED_BYTES_TOTAL.increase(allocatedBytes);
        }
    }

    public static void increaseVirtualComputeGroupSwitch(String virtualComputeGroupId, String virtualComputeGroupName,
                                                         String srcComputeGroupId, String srcComputeGroupName,
                                                         String dstComputeGroupId, String dstComputeGroupName) {
        if (!MetricRepo.isInit || Config.isNotCloudMode() || Strings.isNullOrEmpty(virtualComputeGroupId)
                || Strings.isNullOrEmpty(virtualComputeGroupName) || Strings.isNullOrEmpty(srcComputeGroupId)
                || Strings.isNullOrEmpty(srcComputeGroupName) || Strings.isNullOrEmpty(dstComputeGroupId)
                || Strings.isNullOrEmpty(dstComputeGroupName)) {
            return;
        }
        String key = virtualComputeGroupId + CloudMetrics.CLOUD_CLUSTER_DELIMITER + srcComputeGroupId
                + CloudMetrics.CLOUD_CLUSTER_DELIMITER + dstComputeGroupId;
        LongCounterMetric counter = CloudMetrics.VIRTUAL_COMPUTE_GROUP_SWITCH_COUNTER.getOrAdd(key);
        List<MetricLabel> labels = new ArrayList<>();
        counter.increase(1L);
        labels.add(new MetricLabel("virtual_compute_group_id", virtualComputeGroupId));
        labels.add(new MetricLabel("virtual_compute_group_name", virtualComputeGroupName));
        labels.add(new MetricLabel("src_compute_group_id", srcComputeGroupId));
        labels.add(new MetricLabel("src_compute_group_name", srcComputeGroupName));
        labels.add(new MetricLabel("dst_compute_group_id", dstComputeGroupId));
        labels.add(new MetricLabel("dst_compute_group_name", dstComputeGroupName));
        if (!counter.getLabels().isEmpty()) {
            MetricRepo.DORIS_METRIC_REGISTER.removeMetricsByNameAndLabels(counter.getName(), counter.getLabels());
        }
        counter.setLabels(labels);
        MetricRepo.DORIS_METRIC_REGISTER.addMetrics(counter);
    }

    public static void unregisterCloudMetrics(String clusterId, String clusterName, List<Backend> backends) {
        if (!MetricRepo.isInit || Config.isNotCloudMode() || Strings.isNullOrEmpty(clusterId)) {
            return;
        }
        LOG.debug("unregister cloud metrics for cluster {}", clusterId);
        try {
            List<MetricLabel> labels = new ArrayList<>();
            labels.add(new MetricLabel("cluster_id", clusterId));
            labels.add(new MetricLabel("cluster_name", clusterName));

            LongCounterMetric requestAllCounter = CloudMetrics.CLUSTER_REQUEST_ALL_COUNTER.getOrAdd(clusterId);
            CloudMetrics.CLUSTER_REQUEST_ALL_COUNTER.remove(clusterId);
            DORIS_METRIC_REGISTER.removeMetricsByNameAndLabels(requestAllCounter.getName(), labels);

            LongCounterMetric queryAllCounter = CloudMetrics.CLUSTER_QUERY_ALL_COUNTER.getOrAdd(clusterId);
            CloudMetrics.CLUSTER_QUERY_ALL_COUNTER.remove(clusterId);
            DORIS_METRIC_REGISTER.removeMetricsByNameAndLabels(queryAllCounter.getName(), labels);

            LongCounterMetric queryErrCounter = CloudMetrics.CLUSTER_QUERY_ERR_COUNTER.getOrAdd(clusterId);
            CloudMetrics.CLUSTER_QUERY_ERR_COUNTER.remove(clusterId);
            DORIS_METRIC_REGISTER.removeMetricsByNameAndLabels(queryErrCounter.getName(), labels);

            LongCounterMetric warmUpJobExecCounter = CloudMetrics.CLUSTER_WARM_UP_JOB_EXEC_COUNT.getOrAdd(clusterId);
            CloudMetrics.CLUSTER_WARM_UP_JOB_EXEC_COUNT.remove(clusterId);
            DORIS_METRIC_REGISTER.removeMetricsByNameAndLabels(warmUpJobExecCounter.getName(), labels);

            LongCounterMetric warmUpJobRequestedTablets =
                    CloudMetrics.CLUSTER_WARM_UP_JOB_REQUESTED_TABLETS.getOrAdd(clusterId);
            CloudMetrics.CLUSTER_WARM_UP_JOB_REQUESTED_TABLETS.remove(clusterId);
            DORIS_METRIC_REGISTER.removeMetricsByNameAndLabels(warmUpJobRequestedTablets.getName(), labels);

            LongCounterMetric warmUpJobFinishedTablets =
                    CloudMetrics.CLUSTER_WARM_UP_JOB_FINISHED_TABLETS.getOrAdd(clusterId);
            CloudMetrics.CLUSTER_WARM_UP_JOB_FINISHED_TABLETS.remove(clusterId);
            DORIS_METRIC_REGISTER.removeMetricsByNameAndLabels(warmUpJobFinishedTablets.getName(), labels);

            GaugeMetricImpl<Double> requestPerSecondGauge = CloudMetrics.CLUSTER_REQUEST_PER_SECOND_GAUGE
                    .getOrAdd(clusterId);
            CloudMetrics.CLUSTER_REQUEST_PER_SECOND_GAUGE.remove(clusterId);
            DORIS_METRIC_REGISTER.removeMetricsByNameAndLabels(requestPerSecondGauge.getName(), labels);

            GaugeMetricImpl<Double> queryPerSecondGauge = CloudMetrics.CLUSTER_QUERY_PER_SECOND_GAUGE
                    .getOrAdd(clusterId);
            CloudMetrics.CLUSTER_QUERY_PER_SECOND_GAUGE.remove(clusterId);
            DORIS_METRIC_REGISTER.removeMetricsByNameAndLabels(queryPerSecondGauge.getName(), labels);

            GaugeMetricImpl<Double> queryErrRateGauge = CloudMetrics.CLUSTER_QUERY_ERR_RATE_GAUGE.getOrAdd(clusterId);
            CloudMetrics.CLUSTER_QUERY_ERR_RATE_GAUGE.remove(clusterId);
            DORIS_METRIC_REGISTER.removeMetricsByNameAndLabels(queryErrRateGauge.getName(), labels);

            LongCounterMetric clusterCloudPartitionBalanceNum = CloudMetrics
                    .CLUSTER_CLOUD_PARTITION_BALANCE_NUM.getOrAdd(clusterId);
            CloudMetrics.CLUSTER_CLOUD_PARTITION_BALANCE_NUM.remove(clusterId);
            MetricRepo.DORIS_METRIC_REGISTER
                .removeMetricsByNameAndLabels(clusterCloudPartitionBalanceNum.getName(), labels);

            LongCounterMetric clusterCloudTableBalanceNum = CloudMetrics
                    .CLUSTER_CLOUD_TABLE_BALANCE_NUM.getOrAdd(clusterId);
            CloudMetrics.CLUSTER_CLOUD_TABLE_BALANCE_NUM.remove(clusterId);
            MetricRepo.DORIS_METRIC_REGISTER
                .removeMetricsByNameAndLabels(clusterCloudTableBalanceNum.getName(), labels);

            LongCounterMetric clusterCloudGlobalBalanceNum = CloudMetrics
                    .CLUSTER_CLOUD_GLOBAL_BALANCE_NUM.getOrAdd(clusterId);
            CloudMetrics.CLUSTER_CLOUD_GLOBAL_BALANCE_NUM.remove(clusterId);
            MetricRepo.DORIS_METRIC_REGISTER
                .removeMetricsByNameAndLabels(clusterCloudGlobalBalanceNum.getName(), labels);

            LongCounterMetric clusterCloudUpgradeBalanceNum = CloudMetrics
                    .CLUSTER_CLOUD_SMOOTH_UPGRADE_BALANCE_NUM.getOrAdd(clusterId);
            CloudMetrics.CLUSTER_CLOUD_SMOOTH_UPGRADE_BALANCE_NUM.remove(clusterId);
            MetricRepo.DORIS_METRIC_REGISTER
                .removeMetricsByNameAndLabels(clusterCloudUpgradeBalanceNum.getName(), labels);

            LongCounterMetric clusterCloudWarmUpBalanceNum = CloudMetrics
                    .CLUSTER_CLOUD_WARM_UP_CACHE_BALANCE_NUM.getOrAdd(clusterId);
            CloudMetrics.CLUSTER_CLOUD_WARM_UP_CACHE_BALANCE_NUM.remove(clusterId);
            MetricRepo.DORIS_METRIC_REGISTER
                .removeMetricsByNameAndLabels(clusterCloudWarmUpBalanceNum.getName(), labels);

            String delimiter = CloudMetrics.CLOUD_CLUSTER_DELIMITER;
            for (String key : new ArrayList<>(
                    CloudMetrics.VIRTUAL_COMPUTE_GROUP_SWITCH_COUNTER.getMetrics().keySet())) {
                if (key.startsWith(clusterId + delimiter) || key.contains(delimiter + clusterId + delimiter)
                        || key.endsWith(delimiter + clusterId)) {
                    LongCounterMetric switchCounter = CloudMetrics.VIRTUAL_COMPUTE_GROUP_SWITCH_COUNTER.getOrAdd(key);
                    CloudMetrics.VIRTUAL_COMPUTE_GROUP_SWITCH_COUNTER.remove(key);
                    MetricRepo.DORIS_METRIC_REGISTER
                        .removeMetricsByNameAndLabels(switchCounter.getName(), switchCounter.getLabels());
                }
            }

            CloudMetrics.CLUSTER_QUERY_LATENCY_HISTO.remove(clusterId + CloudMetrics.CLOUD_CLUSTER_DELIMITER
                    + clusterName);
            // Meta-service RPC latency is keyed by method name only, so it is not removed by cluster.

            for (Backend backend : backends) {
                List<MetricLabel> backendLabels = new ArrayList<>();
                backendLabels.add(new MetricLabel("cluster_id", clusterId));
                backendLabels.add(new MetricLabel("cluster_name", clusterName));
                backendLabels.add(new MetricLabel("address", backend.getAddress()));
                String key = clusterId + "_" + backend.getAddress();
                GaugeMetricImpl<Integer> metric = CloudMetrics.CLUSTER_BACKEND_ALIVE.getOrAdd(key);
                MetricRepo.DORIS_METRIC_REGISTER.removeMetricsByNameAndLabels(metric.getName(), backendLabels);
            }

            GaugeMetricImpl<Integer> backendAliveTotal = CloudMetrics.CLUSTER_BACKEND_ALIVE_TOTAL.getOrAdd(clusterId);
            CloudMetrics.CLUSTER_BACKEND_ALIVE_TOTAL.remove(clusterId);
            MetricRepo.DORIS_METRIC_REGISTER.removeMetricsByNameAndLabels(backendAliveTotal.getName(), labels);

        } catch (Throwable t) {
            LOG.warn("unregister cloud metrics for cluster {} failed", clusterId, t);
        }
    }
}
