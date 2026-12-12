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

package org.apache.doris.tablefunction;

import org.apache.doris.analysis.UserIdentity;
import org.apache.doris.authentication.AuthenticationIntegrationMeta;
import org.apache.doris.authentication.RoleMappingMeta;
import org.apache.doris.blockrule.SqlBlockRule;
import org.apache.doris.catalog.ChangelogConfig;
import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.DataProperty;
import org.apache.doris.catalog.DataSizeDisplayUtil;
import org.apache.doris.catalog.Database;
import org.apache.doris.catalog.DatabaseIf;
import org.apache.doris.catalog.DistributionInfo;
import org.apache.doris.catalog.DistributionInfo.DistributionInfoType;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.HashDistributionInfo;
import org.apache.doris.catalog.InfoSchemaDb;
import org.apache.doris.catalog.MTMV;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.catalog.Partition;
import org.apache.doris.catalog.PartitionInfo;
import org.apache.doris.catalog.PartitionItem;
import org.apache.doris.catalog.PartitionType;
import org.apache.doris.catalog.ScalarType;
import org.apache.doris.catalog.SchemaTable;
import org.apache.doris.catalog.Table;
import org.apache.doris.catalog.TableIf;
import org.apache.doris.catalog.TableIf.TableType;
import org.apache.doris.catalog.TableKeyMeta;
import org.apache.doris.catalog.TableProperty;
import org.apache.doris.catalog.Type;
import org.apache.doris.catalog.View;
import org.apache.doris.catalog.info.TableNameInfo;
import org.apache.doris.catalog.stream.BaseTableStream;
import org.apache.doris.catalog.stream.TableStreamManager;
import org.apache.doris.common.AnalysisException;
import org.apache.doris.common.ClientPool;
import org.apache.doris.common.Config;
import org.apache.doris.common.ErrorCode;
import org.apache.doris.common.FeConstants;
import org.apache.doris.common.Pair;
import org.apache.doris.common.UserException;
import org.apache.doris.common.proc.FrontendsProcNode;
import org.apache.doris.common.proc.PartitionsProcDir;
import org.apache.doris.common.profile.RuntimeProfile;
import org.apache.doris.common.util.DatasourcePrintableMap;
import org.apache.doris.common.util.DebugUtil;
import org.apache.doris.common.util.NetUtils;
import org.apache.doris.common.util.TimeUtils;
import org.apache.doris.common.util.Util;
import org.apache.doris.connector.spi.ConnectorMetadata;
import org.apache.doris.connector.spi.ConnectorSession;
import org.apache.doris.connector.spi.handle.ConnectorTableHandle;
import org.apache.doris.connector.spi.scan.ConnectorPartitionValues;
import org.apache.doris.datasource.CatalogIf;
import org.apache.doris.datasource.CatalogMgr;
import org.apache.doris.datasource.ExternalCatalog;
import org.apache.doris.datasource.ExternalMetaCacheMgr;
import org.apache.doris.datasource.ExternalTable;
import org.apache.doris.datasource.InternalCatalog;
import org.apache.doris.datasource.metacache.MetaCacheEntryStats;
import org.apache.doris.datasource.mvcc.MvccSnapshot;
import org.apache.doris.datasource.mvcc.MvccUtil;
import org.apache.doris.datasource.plugin.PluginDrivenExternalCatalog;
import org.apache.doris.datasource.plugin.PluginDrivenExternalTable;
import org.apache.doris.datasource.plugin.PluginDrivenMetadata;
import org.apache.doris.extension.loader.PluginRegistry;
import org.apache.doris.job.common.JobType;
import org.apache.doris.job.extensions.insert.streaming.AbstractStreamingTask;
import org.apache.doris.job.extensions.insert.streaming.StreamingInsertJob;
import org.apache.doris.job.extensions.mtmv.MTMVJob;
import org.apache.doris.job.task.AbstractTask;
import org.apache.doris.mtmv.BaseTableInfo;
import org.apache.doris.mtmv.MTMVPartitionUtil;
import org.apache.doris.mtmv.MTMVRelation;
import org.apache.doris.mtmv.MTMVStatus;
import org.apache.doris.mtmv.ivm.IvmUtil;
import org.apache.doris.mysql.privilege.PrivPredicate;
import org.apache.doris.nereids.analyzer.UnboundSlot;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.util.FrontendConjunctsUtils;
import org.apache.doris.nereids.util.PlanUtils;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.qe.QeProcessorImpl;
import org.apache.doris.qe.QeProcessorImpl.QueryInfo;
import org.apache.doris.qe.VariableMgr;
import org.apache.doris.resource.workloadgroup.WorkloadGroupMgr;
import org.apache.doris.service.ExecuteEnv;
import org.apache.doris.service.FrontendOptions;
import org.apache.doris.system.Backend;
import org.apache.doris.system.SystemInfoService;
import org.apache.doris.thrift.FrontendService;
import org.apache.doris.thrift.TBackendsMetadataParams;
import org.apache.doris.thrift.TCell;
import org.apache.doris.thrift.TFetchSchemaTableDataRequest;
import org.apache.doris.thrift.TFetchSchemaTableDataResult;
import org.apache.doris.thrift.TFrontendsMetadataParams;
import org.apache.doris.thrift.TJobsMetadataParams;
import org.apache.doris.thrift.TMaterializedViewsMetadataParams;
import org.apache.doris.thrift.TMetadataTableRequestParams;
import org.apache.doris.thrift.TMetadataType;
import org.apache.doris.thrift.TNetworkAddress;
import org.apache.doris.thrift.TPartitionValuesMetadataParams;
import org.apache.doris.thrift.TPartitionsMetadataParams;
import org.apache.doris.thrift.TPipelineWorkloadGroup;
import org.apache.doris.thrift.TRow;
import org.apache.doris.thrift.TSchemaTableRequestParams;
import org.apache.doris.thrift.TStatus;
import org.apache.doris.thrift.TStatusCode;
import org.apache.doris.thrift.TTasksMetadataParams;
import org.apache.doris.thrift.TUnit;
import org.apache.doris.thrift.TUserIdentity;
import org.apache.doris.tso.TSOService;
import org.apache.doris.tso.TSOTimestamp;

import com.codahale.metrics.Snapshot;
import com.google.common.base.Joiner;
import com.google.common.base.Stopwatch;
import com.google.common.base.Strings;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Lists;
import com.google.gson.Gson;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.apache.thrift.TException;
import org.jetbrains.annotations.NotNull;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;

public class MetadataGenerator {
    private static final Logger LOG = LogManager.getLogger(MetadataGenerator.class);
    private static final Set<String> STREAM_CONSUMPTION_STREAM_COLUMNS =
            Set.of("DB_NAME", "STREAM_NAME", "STREAM_ID");
    private static final Set<String> STREAM_CONSUMPTION_SELECTOR_COLUMNS =
            Set.of("DB_NAME", "STREAM_NAME", "STREAM_ID", "UNIT");

    private static final ImmutableMap<String, Integer> ACTIVE_QUERIES_COLUMN_TO_INDEX;

    private static final ImmutableMap<String, Integer> WORKLOAD_GROUPS_COLUMN_TO_INDEX;

    private static final ImmutableMap<String, Integer> WORKLOAD_SCHED_POLICY_COLUMN_TO_INDEX;

    private static final ImmutableMap<String, Integer> TABLE_OPTIONS_COLUMN_TO_INDEX;

    private static final ImmutableMap<String, Integer> WORKLOAD_GROUP_PRIVILEGES_COLUMN_TO_INDEX;

    private static final ImmutableMap<String, Integer> TABLE_PROPERTIES_COLUMN_TO_INDEX;

    private static final ImmutableMap<String, Integer> DATABASE_PROPERTIES_COLUMN_TO_INDEX;

    private static final ImmutableMap<String, Integer> META_CACHE_STATS_COLUMN_TO_INDEX;

    private static final ImmutableMap<String, Integer> PARTITIONS_COLUMN_TO_INDEX;

    private static final ImmutableMap<String, Integer> VIEW_DEPENDENCY_COLUMN_TO_INDEX;

    private static final ImmutableMap<String, Integer> SQL_BLOCK_RULE_STATUS_COLUMN_TO_INDEX;

    private static final ImmutableMap<String, Integer> AUTHENTICATION_INTEGRATIONS_COLUMN_TO_INDEX;

    private static final ImmutableMap<String, Integer> EXTENSIONS_COLUMN_TO_INDEX;

    private static final ImmutableMap<String, Integer> ROLE_MAPPINGS_COLUMN_TO_INDEX;

    private static final ImmutableMap<String, Integer> TABLE_STREAMS_COLUMN_TO_INDEX;

    private static final ImmutableMap<String, Integer> TABLE_STREAM_CONSUMPTION_COLUMN_TO_INDEX;

    private static final ImmutableMap<String, Integer> TSO_STATUS_COLUMN_TO_INDEX;

    private static final ImmutableMap<String, Integer> STATISTICS_COLUMN_TO_INDEX;

    private static final ImmutableMap<String, Integer> KEY_COLUMN_USAGE_COLUMN_TO_INDEX;

    private static final ImmutableMap<String, Integer> TABLE_CONSTRAINTS_COLUMN_TO_INDEX;

    static {
        ACTIVE_QUERIES_COLUMN_TO_INDEX = buildColumnToIndex("active_queries");
        WORKLOAD_GROUPS_COLUMN_TO_INDEX = buildColumnToIndex(WorkloadGroupMgr.WORKLOAD_GROUP_PROC_NODE_TITLE_NAMES);
        WORKLOAD_SCHED_POLICY_COLUMN_TO_INDEX = buildColumnToIndex("workload_policy");
        TABLE_OPTIONS_COLUMN_TO_INDEX = buildColumnToIndex("table_options");
        WORKLOAD_GROUP_PRIVILEGES_COLUMN_TO_INDEX = buildColumnToIndex("workload_group_privileges");
        TABLE_PROPERTIES_COLUMN_TO_INDEX = buildColumnToIndex("table_properties");
        DATABASE_PROPERTIES_COLUMN_TO_INDEX = buildColumnToIndex("database_properties");
        META_CACHE_STATS_COLUMN_TO_INDEX = buildColumnToIndex("catalog_meta_cache_statistics");
        PARTITIONS_COLUMN_TO_INDEX = buildColumnToIndex("partitions");
        VIEW_DEPENDENCY_COLUMN_TO_INDEX = buildColumnToIndex("view_dependency");
        SQL_BLOCK_RULE_STATUS_COLUMN_TO_INDEX = buildColumnToIndex("sql_block_rule_status");
        AUTHENTICATION_INTEGRATIONS_COLUMN_TO_INDEX = buildColumnToIndex("authentication_integrations");
        EXTENSIONS_COLUMN_TO_INDEX = buildColumnToIndex("extensions");
        ROLE_MAPPINGS_COLUMN_TO_INDEX = buildColumnToIndex("role_mappings");
        TABLE_STREAMS_COLUMN_TO_INDEX = buildColumnToIndex("table_streams");
        TABLE_STREAM_CONSUMPTION_COLUMN_TO_INDEX = buildColumnToIndex("table_stream_consumption");
        TSO_STATUS_COLUMN_TO_INDEX = buildColumnToIndex("tso_status");
        STATISTICS_COLUMN_TO_INDEX = buildColumnToIndex("statistics");
        KEY_COLUMN_USAGE_COLUMN_TO_INDEX = buildColumnToIndex("key_column_usage");
        TABLE_CONSTRAINTS_COLUMN_TO_INDEX = buildColumnToIndex("table_constraints");
    }

    // Maps each column of a schema table to its position in a row, so that filterColumns() can
    // pick out the columns the BE asked for.
    private static ImmutableMap<String, Integer> buildColumnToIndex(String schemaTableName) {
        List<Column> columns = SchemaTable.TABLE_MAP.get(schemaTableName).getFullSchema();
        ImmutableMap.Builder<String, Integer> builder = new ImmutableMap.Builder<>();
        for (int i = 0; i < columns.size(); i++) {
            builder.put(columns.get(i).getName().toLowerCase(), i);
        }
        return builder.build();
    }

    // For the tables whose columns are not declared in SchemaTable.TABLE_MAP.
    private static ImmutableMap<String, Integer> buildColumnToIndex(List<String> columnNames) {
        ImmutableMap.Builder<String, Integer> builder = new ImmutableMap.Builder<>();
        for (int i = 0; i < columnNames.size(); i++) {
            builder.put(columnNames.get(i).toLowerCase(), i);
        }
        return builder.build();
    }

    public static TFetchSchemaTableDataResult getMetadataTable(TFetchSchemaTableDataRequest request) throws TException {
        if (LOG.isDebugEnabled()) {
            LOG.debug("getMetadataTable() start.");
        }
        if (!request.isSetMetadaTableParams() || !request.getMetadaTableParams().isSetMetadataType()) {
            if (LOG.isDebugEnabled()) {
                LOG.debug("Metadata table params is not set.");
            }
            return errorResult("Metadata table params is not set. ");
        }
        TFetchSchemaTableDataResult result;
        TMetadataTableRequestParams params = request.getMetadaTableParams();
        TMetadataType metadataType = request.getMetadaTableParams().getMetadataType();
        switch (metadataType) {
            case BACKENDS:
                result = backendsMetadataResult(params);
                break;
            case FRONTENDS:
                result = frontendsMetadataResult(params);
                break;
            case FRONTENDS_DISKS:
                result = frontendsDisksMetadataResult(params);
                break;
            case CATALOGS:
                result = catalogsMetadataResult(params);
                break;
            case MATERIALIZED_VIEWS:
                result = mtmvMetadataResult(params);
                break;
            case PARTITIONS:
                result = partitionMetadataResult(params);
                break;
            case JOBS:
                result = jobMetadataResult(params);
                break;
            case TASKS:
                result = taskMetadataResult(params);
                break;
            case PARTITION_VALUES:
                result = partitionValuesMetadataResult(params);
                break;
            case CONNECTOR_TABLE_FUNCTION:
                result = PluginMetadataTableValuedFunction.fetchRows(params);
                break;
            default:
                return errorResult("Metadata table params is not set.");
        }
        if (result.getStatus().getStatusCode() == TStatusCode.OK) {
            if (metadataType != TMetadataType.PARTITION_VALUES) {
                // partition_values' result already sorted by column names
                filterColumns(result, params.getColumnsName(), params.getMetadataType(), params);
            }
        }
        if (LOG.isDebugEnabled()) {
            LOG.debug("getMetadataTable() end.");
        }
        return result;
    }

    public static TFetchSchemaTableDataResult getSchemaTableData(TFetchSchemaTableDataRequest request)
            throws TException {
        if (!request.isSetSchemaTableParams()) {
            return errorResult("schema table params is not set.");
        }
        TFetchSchemaTableDataResult result;
        TSchemaTableRequestParams schemaTableParams = request.getSchemaTableParams();
        ImmutableMap<String, Integer> columnIndex;
        switch (request.getSchemaTableName()) {
            case ACTIVE_QUERIES:
                result = queriesMetadataResult(schemaTableParams, request);
                columnIndex = ACTIVE_QUERIES_COLUMN_TO_INDEX;
                break;
            case WORKLOAD_GROUPS:
                result = workloadGroupsMetadataResult(schemaTableParams);
                columnIndex = WORKLOAD_GROUPS_COLUMN_TO_INDEX;
                break;
            case WORKLOAD_SCHEDULE_POLICY:
                result = workloadSchedPolicyMetadataResult(schemaTableParams);
                columnIndex = WORKLOAD_SCHED_POLICY_COLUMN_TO_INDEX;
                break;
            case TABLE_OPTIONS:
                result = tableOptionsMetadataResult(schemaTableParams);
                columnIndex = TABLE_OPTIONS_COLUMN_TO_INDEX;
                break;
            case WORKLOAD_GROUP_PRIVILEGES:
                result = workloadGroupPrivsMetadataResult(schemaTableParams);
                columnIndex = WORKLOAD_GROUP_PRIVILEGES_COLUMN_TO_INDEX;
                break;
            case TABLE_PROPERTIES:
                result = tablePropertiesMetadataResult(schemaTableParams);
                columnIndex = TABLE_PROPERTIES_COLUMN_TO_INDEX;
                break;
            case DATABASE_PROPERTIES:
                result = databasePropertiesMetadataResult(schemaTableParams);
                columnIndex = DATABASE_PROPERTIES_COLUMN_TO_INDEX;
                break;
            case CATALOG_META_CACHE_STATS:
                result = metaCacheStatsMetadataResult(schemaTableParams);
                columnIndex = META_CACHE_STATS_COLUMN_TO_INDEX;
                break;
            case PARTITIONS:
                result = partitionsMetadataResult(schemaTableParams);
                columnIndex = PARTITIONS_COLUMN_TO_INDEX;
                break;
            case VIEW_DEPENDENCY:
                result = viewDependencyMetadataResult(schemaTableParams);
                columnIndex = VIEW_DEPENDENCY_COLUMN_TO_INDEX;
                break;
            case SQL_BLOCK_RULE_STATUS:
                result = sqlBlockRuleStatusMetadataResult(schemaTableParams);
                columnIndex = SQL_BLOCK_RULE_STATUS_COLUMN_TO_INDEX;
                break;
            case AUTHENTICATION_INTEGRATIONS:
                result = authenticationIntegrationsMetadataResult(schemaTableParams);
                columnIndex = AUTHENTICATION_INTEGRATIONS_COLUMN_TO_INDEX;
                break;
            case EXTENSIONS:
                result = extensionsMetadataResult(schemaTableParams);
                columnIndex = EXTENSIONS_COLUMN_TO_INDEX;
                break;
            case ROLE_MAPPINGS:
                result = roleMappingsMetadataResult(schemaTableParams);
                columnIndex = ROLE_MAPPINGS_COLUMN_TO_INDEX;
                break;
            case TABLE_STREAMS:
                result = streamMetadataResult(schemaTableParams);
                columnIndex = TABLE_STREAMS_COLUMN_TO_INDEX;
                break;
            case TABLE_STREAM_CONSUMPTION:
                result = streamConsumptionMetadataResult(schemaTableParams);
                columnIndex = TABLE_STREAM_CONSUMPTION_COLUMN_TO_INDEX;
                break;
            case TSO_STATUS:
                result = tsoStatusMetadataResult(schemaTableParams.isSetColumnsName());
                columnIndex = TSO_STATUS_COLUMN_TO_INDEX;
                break;
            case STATISTICS:
                result = statisticsMetadataResult(schemaTableParams);
                columnIndex = STATISTICS_COLUMN_TO_INDEX;
                break;
            case KEY_COLUMN_USAGE:
                result = keyColumnUsageMetadataResult(schemaTableParams);
                columnIndex = KEY_COLUMN_USAGE_COLUMN_TO_INDEX;
                break;
            case TABLE_CONSTRAINTS:
                result = tableConstraintsMetadataResult(schemaTableParams);
                columnIndex = TABLE_CONSTRAINTS_COLUMN_TO_INDEX;
                break;
            default:
                return errorResult("invalid schema table name.");
        }
        if (schemaTableParams.isSetColumnsName() && result.getStatus().getStatusCode() == TStatusCode.OK) {
            filterColumns(result, schemaTableParams.getColumnsName(), columnIndex);
        }
        return result;
    }

    @NotNull
    public static TFetchSchemaTableDataResult errorResult(String msg) {
        TFetchSchemaTableDataResult result = new TFetchSchemaTableDataResult();
        result.setStatus(new TStatus(TStatusCode.INTERNAL_ERROR));
        result.status.addToErrorMsgs(msg);
        return result;
    }

    private static TFetchSchemaTableDataResult backendsMetadataResult(TMetadataTableRequestParams params) {
        if (!params.isSetBackendsMetadataParams()) {
            return errorResult("backends metadata param is not set.");
        }
        TBackendsMetadataParams backendsParam = params.getBackendsMetadataParams();
        final SystemInfoService systemInfoService = Env.getCurrentSystemInfo();
        List<Long> backendIds = systemInfoService.getAllBackendIds(false);

        TFetchSchemaTableDataResult result = new TFetchSchemaTableDataResult();
        long start = System.currentTimeMillis();
        Stopwatch watch = Stopwatch.createUnstarted();

        List<TRow> dataBatch = Lists.newArrayList();
        for (long backendId : backendIds) {
            Backend backend = systemInfoService.getBackend(backendId);
            if (backend == null) {
                continue;
            }

            watch.start();
            Integer tabletNum = systemInfoService.getTabletNumByBackendId(backendId);
            watch.stop();

            TRow trow = new TRow();
            trow.addToColumnValue(new TCell().setLongVal(backendId));
            trow.addToColumnValue(new TCell().setStringVal(backend.getHost()));
            if (Strings.isNullOrEmpty(backendsParam.cluster_name)) {
                trow.addToColumnValue(new TCell().setIntVal(backend.getHeartbeatPort()));
                trow.addToColumnValue(new TCell().setIntVal(backend.getBePort()));
                trow.addToColumnValue(new TCell().setIntVal(backend.getHttpPort()));
                trow.addToColumnValue(new TCell().setIntVal(backend.getBrpcPort()));
                trow.addToColumnValue(new TCell().setIntVal(backend.getArrowFlightSqlPort()));
            }
            trow.addToColumnValue(new TCell().setStringVal(TimeUtils.longToTimeString(backend.getLastStartTime())));
            trow.addToColumnValue(new TCell().setStringVal(TimeUtils.longToTimeString(backend.getLastUpdateMs())));
            trow.addToColumnValue(new TCell().setBoolVal(backend.isAlive()));
            trow.addToColumnValue(new TCell().setBoolVal(backend.isDecommissioned()));
            trow.addToColumnValue(new TCell().setLongVal(tabletNum));

            // capacity
            // data used
            trow.addToColumnValue(new TCell().setLongVal(backend.getDataUsedCapacityB()));

            // trash used
            trow.addToColumnValue(new TCell().setLongVal(backend.getTrashUsedCapacityB()));

            // available
            long availB = backend.getAvailableCapacityB();
            trow.addToColumnValue(new TCell().setLongVal(availB));

            // total
            long totalB = backend.getTotalCapacityB();
            trow.addToColumnValue(new TCell().setLongVal(totalB));

            // used percent
            double used = 0.0;
            if (totalB <= 0) {
                used = 0.0;
            } else {
                used = (double) (totalB - availB) * 100 / totalB;
            }
            trow.addToColumnValue(new TCell().setDoubleVal(used));
            trow.addToColumnValue(new TCell().setDoubleVal(backend.getMaxDiskUsedPct() * 100));

            // remote used capacity
            trow.addToColumnValue(new TCell().setLongVal(backend.getRemoteUsedCapacityB()));

            // tags
            trow.addToColumnValue(new TCell().setStringVal(backend.getTagMapString()));
            // err msg
            trow.addToColumnValue(new TCell().setStringVal(backend.getHeartbeatErrMsg()));
            // version
            trow.addToColumnValue(new TCell().setStringVal(backend.getVersion()));
            // status
            trow.addToColumnValue(new TCell().setStringVal(new Gson().toJson(backend.getBackendStatus())));
            // heartbeat failure counter
            trow.addToColumnValue(new TCell().setIntVal(backend.getHeartbeatFailureCounter()));
            // cpu cores
            trow.addToColumnValue(new TCell().setIntVal(backend.getCputCores()));
            // memory
            trow.addToColumnValue(new TCell()
                    .setStringVal(RuntimeProfile.printCounter(backend.getBeMemory(), TUnit.BYTES)));
            // live since
            trow.addToColumnValue(new TCell().setStringVal(TimeUtils.longToTimeString(backend.getLiveSince())));
            // running tasks
            trow.addToColumnValue(new TCell().setLongVal(backend.getRunningTasks()));

            // node role, show the value only when backend is alive.
            trow.addToColumnValue(new TCell().setStringVal(backend.isAlive() ? backend.getNodeRoleTag().value : ""));

            dataBatch.add(trow);
        }

        // backends proc node get result too slow, add log to observer.
        if (LOG.isDebugEnabled()) {
            LOG.debug("backends proc get tablet num cost: {}, total cost: {}",
                    watch.elapsed(TimeUnit.MILLISECONDS), (System.currentTimeMillis() - start));
        }

        result.setDataBatch(dataBatch);
        result.setStatus(new TStatus(TStatusCode.OK));
        return result;
    }

    private static TFetchSchemaTableDataResult frontendsMetadataResult(TMetadataTableRequestParams params) {
        if (!params.isSetFrontendsMetadataParams()) {
            return errorResult("frontends metadata param is not set.");
        }

        TFrontendsMetadataParams frontendsParam = params.getFrontendsMetadataParams();
        TFetchSchemaTableDataResult result = new TFetchSchemaTableDataResult();

        List<TRow> dataBatch = Lists.newArrayList();
        List<List<String>> infos = Lists.newArrayList();
        FrontendsProcNode.getFrontendsInfo(Env.getCurrentEnv(), infos, frontendsParam.getCurrentConnectedFeHost());
        for (List<String> info : infos) {
            TRow trow = new TRow();
            for (String item : info) {
                trow.addToColumnValue(new TCell().setStringVal(item));
            }
            dataBatch.add(trow);
        }

        result.setDataBatch(dataBatch);
        result.setStatus(new TStatus(TStatusCode.OK));
        return result;
    }

    private static TFetchSchemaTableDataResult frontendsDisksMetadataResult(TMetadataTableRequestParams params) {
        if (!params.isSetFrontendsMetadataParams()) {
            return errorResult("frontends metadata param is not set.");
        }

        TFetchSchemaTableDataResult result = new TFetchSchemaTableDataResult();

        List<TRow> dataBatch = Lists.newArrayList();
        List<List<String>> infos = Lists.newArrayList();
        FrontendsProcNode.getFrontendsDiskInfo(Env.getCurrentEnv(), infos);
        for (List<String> info : infos) {
            TRow trow = new TRow();
            for (String item : info) {
                trow.addToColumnValue(new TCell().setStringVal(item));
            }
            dataBatch.add(trow);
        }

        result.setDataBatch(dataBatch);
        result.setStatus(new TStatus(TStatusCode.OK));
        return result;
    }

    private static TFetchSchemaTableDataResult catalogsMetadataResult(TMetadataTableRequestParams params) {
        TFetchSchemaTableDataResult result = new TFetchSchemaTableDataResult();

        UserIdentity currentUserIdentity = UserIdentity.fromThrift(params.getCurrentUserIdent());
        List<CatalogIf> info = Env.getCurrentEnv().getCatalogMgr().listCatalogsWithCheckPriv(currentUserIdentity);
        List<TRow> dataBatch = Lists.newArrayList();
        for (CatalogIf catalog : info) {
            TRow trow = new TRow();
            trow.addToColumnValue(new TCell().setLongVal(catalog.getId()));
            trow.addToColumnValue(new TCell().setStringVal(catalog.getName()));
            trow.addToColumnValue(new TCell().setStringVal(catalog.getType()));

            Map<String, String> properties = CatalogMgr.getCatalogPropertiesWithPrintable(catalog);
            for (Map.Entry<String, String> entry : properties.entrySet()) {
                TRow subTrow = new TRow(trow);
                subTrow.addToColumnValue(new TCell().setStringVal(entry.getKey()));
                subTrow.addToColumnValue(new TCell().setStringVal(entry.getValue()));
                dataBatch.add(subTrow);
            }
            if (properties.isEmpty()) {
                trow.addToColumnValue(new TCell().setStringVal("NULL"));
                trow.addToColumnValue(new TCell().setStringVal("NULL"));
                dataBatch.add(trow);
            }
        }

        result.setDataBatch(dataBatch);
        result.setStatus(new TStatus(TStatusCode.OK));
        return result;
    }

    private static TFetchSchemaTableDataResult workloadGroupsMetadataResult(TSchemaTableRequestParams params) {
        if (!params.isSetCurrentUserIdent()) {
            return errorResult("current user ident is not set.");
        }

        TUserIdentity tcurrentUserIdentity = params.getCurrentUserIdent();
        List<List<String>> workloadGroupsInfo = Env.getCurrentEnv().getWorkloadGroupMgr()
                .getResourcesInfo(tcurrentUserIdentity);
        TFetchSchemaTableDataResult result = new TFetchSchemaTableDataResult();
        List<TRow> dataBatch = Lists.newArrayList();
        for (List<String> rGroupsInfo : workloadGroupsInfo) {
            TRow trow = new TRow();
            trow.addToColumnValue(new TCell().setLongVal(Long.valueOf(rGroupsInfo.get(0)))); // id
            trow.addToColumnValue(new TCell().setStringVal(rGroupsInfo.get(1))); // name
            trow.addToColumnValue(new TCell().setStringVal((rGroupsInfo.get(2)))); // min_cpu_percent
            trow.addToColumnValue(new TCell().setStringVal((rGroupsInfo.get(3)))); // max_cpu_percent
            trow.addToColumnValue(new TCell().setStringVal(rGroupsInfo.get(4))); // min_memory_percent
            trow.addToColumnValue(new TCell().setStringVal(rGroupsInfo.get(5))); // max_memory_percent
            trow.addToColumnValue(new TCell().setLongVal(Long.valueOf(rGroupsInfo.get(6)))); // max concurrent
            trow.addToColumnValue(new TCell().setLongVal(Long.valueOf(rGroupsInfo.get(7)))); // max queue size
            trow.addToColumnValue(new TCell().setLongVal(Long.valueOf(rGroupsInfo.get(8)))); // queue timeout
            trow.addToColumnValue(new TCell().setLongVal(Long.valueOf(rGroupsInfo.get(9)))); // scan thread num
            // max remote scan thread num
            trow.addToColumnValue(new TCell().setLongVal(Long.valueOf(rGroupsInfo.get(10))));
            // min remote scan thread num
            trow.addToColumnValue(new TCell().setLongVal(Long.valueOf(rGroupsInfo.get(11))));
            trow.addToColumnValue(new TCell().setStringVal(rGroupsInfo.get(12))); // spill low watermark
            trow.addToColumnValue(new TCell().setStringVal(rGroupsInfo.get(13))); // spill high watermark
            trow.addToColumnValue(new TCell().setStringVal(rGroupsInfo.get(14))); // compute group
            trow.addToColumnValue(new TCell().setLongVal(Long.valueOf(rGroupsInfo.get(15)))); // read bytes per second
            trow.addToColumnValue(
                    new TCell().setLongVal(Long.valueOf(rGroupsInfo.get(16)))); // remote read bytes per second
            dataBatch.add(trow);
        }

        result.setDataBatch(dataBatch);
        result.setStatus(new TStatus(TStatusCode.OK));
        return result;
    }

    private static TFetchSchemaTableDataResult sqlBlockRuleStatusMetadataResult(TSchemaTableRequestParams params) {
        if (!params.isSetCurrentUserIdent()) {
            return errorResult("current user ident is not set.");
        }
        UserIdentity currentUserIdentity = UserIdentity.fromThrift(params.getCurrentUserIdent());
        TFetchSchemaTableDataResult result = new TFetchSchemaTableDataResult();
        List<TRow> dataBatch = Lists.newArrayList();
        result.setDataBatch(dataBatch);
        result.setStatus(new TStatus(TStatusCode.OK));
        // check auth
        if (!Env.getCurrentEnv().getAccessManager().checkGlobalPriv(currentUserIdentity, PrivPredicate.ADMIN)) {
            return result;
        }
        List<Expression> conjuncts = Collections.EMPTY_LIST;
        if (params.isSetFrontendConjuncts()) {
            conjuncts = FrontendConjunctsUtils.convertToExpression(params.getFrontendConjuncts());
        }
        List<Expression> nameConjuncts = FrontendConjunctsUtils.filterBySlotName(conjuncts, "NAME");
        List<SqlBlockRule> sqlBlockRules = Env.getCurrentEnv().getSqlBlockRuleMgr().getSqlBlockRule(null);

        for (SqlBlockRule sqlBlockRule : sqlBlockRules) {
            TRow trow = new TRow();
            String name = sqlBlockRule.getName();
            if (FrontendConjunctsUtils.isFiltered(nameConjuncts, "NAME", name)) {
                continue;
            }
            trow.addToColumnValue(new TCell().setStringVal(name));
            trow.addToColumnValue(new TCell().setStringVal(sqlBlockRule.getSql()));
            trow.addToColumnValue(new TCell().setStringVal(sqlBlockRule.getSqlHash()));
            trow.addToColumnValue(new TCell().setLongVal(sqlBlockRule.getPartitionNum()));
            trow.addToColumnValue(new TCell().setLongVal(sqlBlockRule.getTabletNum()));
            trow.addToColumnValue(new TCell().setLongVal(sqlBlockRule.getCardinality()));
            trow.addToColumnValue(new TCell().setBoolVal(sqlBlockRule.getGlobal()));
            trow.addToColumnValue(new TCell().setBoolVal(sqlBlockRule.getEnable()));
            trow.addToColumnValue(new TCell().setBoolVal(sqlBlockRule.getRequirePartitionFilter()));
            trow.addToColumnValue(new TCell().setLongVal(sqlBlockRule.getBlockCount().getValue()));
            Snapshot snapshot = sqlBlockRule.getTryBlockHistogram().getSnapshot();
            trow.addToColumnValue(new TCell().setLongVal((long) snapshot.getMean()));
            trow.addToColumnValue(new TCell().setLongVal(snapshot.getMax()));
            trow.addToColumnValue(new TCell().setLongVal((long) snapshot.get99thPercentile()));
            dataBatch.add(trow);
        }
        return result;
    }

    private static TFetchSchemaTableDataResult authenticationIntegrationsMetadataResult(
            TSchemaTableRequestParams params) {
        if (!params.isSetCurrentUserIdent()) {
            return errorResult("current user ident is not set.");
        }
        UserIdentity currentUserIdentity = UserIdentity.fromThrift(params.getCurrentUserIdent());
        TFetchSchemaTableDataResult result = new TFetchSchemaTableDataResult();
        List<TRow> dataBatch = Lists.newArrayList();
        result.setDataBatch(dataBatch);
        result.setStatus(new TStatus(TStatusCode.OK));
        if (!Env.getCurrentEnv().getAccessManager().checkGlobalPriv(currentUserIdentity, PrivPredicate.ADMIN)) {
            return result;
        }

        List<Expression> conjuncts = Collections.EMPTY_LIST;
        if (params.isSetFrontendConjuncts()) {
            conjuncts = FrontendConjunctsUtils.convertToExpression(params.getFrontendConjuncts());
        }
        List<Expression> nameConjuncts = FrontendConjunctsUtils.filterBySlotName(conjuncts, "NAME");
        List<Expression> typeConjuncts = FrontendConjunctsUtils.filterBySlotName(conjuncts, "TYPE");

        for (AuthenticationIntegrationMeta meta : Env.getCurrentEnv().getAuthenticationIntegrationMgr()
                .getAuthenticationIntegrations().values()) {
            if (FrontendConjunctsUtils.isFiltered(nameConjuncts, "NAME", meta.getName())
                    || FrontendConjunctsUtils.isFiltered(typeConjuncts, "TYPE", meta.getType())) {
                continue;
            }
            TRow row = new TRow();
            row.addToColumnValue(new TCell().setStringVal(meta.getName()));
            row.addToColumnValue(new TCell().setStringVal(meta.getType()));
            row.addToColumnValue(new TCell().setStringVal(maskAuthenticationProperties(meta.getProperties())));
            if (meta.getComment() == null) {
                row.addToColumnValue(new TCell());
            } else {
                row.addToColumnValue(new TCell().setStringVal(meta.getComment()));
            }
            row.addToColumnValue(new TCell().setStringVal(meta.getCreateUser()));
            row.addToColumnValue(new TCell().setStringVal(meta.getCreateTimeString()));
            row.addToColumnValue(new TCell().setStringVal(meta.getAlterUser()));
            row.addToColumnValue(new TCell().setStringVal(meta.getModifyTimeString()));
            dataBatch.add(row);
        }
        return result;
    }

    private static TFetchSchemaTableDataResult extensionsMetadataResult(TSchemaTableRequestParams params) {
        TFetchSchemaTableDataResult result = new TFetchSchemaTableDataResult();
        List<TRow> dataBatch = Lists.newArrayList();
        result.setDataBatch(dataBatch);
        result.setStatus(new TStatus(TStatusCode.OK));

        // Readable by any authenticated user: a registry record only carries load-time
        // component identity, never extension configuration or credentials.
        // Registry rows are load-time snapshots of the current FE; no extension code runs here.
        for (PluginRegistry.PluginRecord record : PluginRegistry.getInstance().list()) {
            TRow row = new TRow();
            row.addToColumnValue(new TCell().setStringVal(record.getName()));
            row.addToColumnValue(new TCell().setStringVal(record.getType()));
            if (record.getVersion() == null) {
                row.addToColumnValue(new TCell());
            } else {
                row.addToColumnValue(new TCell().setStringVal(record.getVersion()));
            }
            row.addToColumnValue(new TCell().setStringVal(record.getSource().name()));
            row.addToColumnValue(new TCell().setStringVal(record.getDescription()));
            dataBatch.add(row);
        }
        return result;
    }

    private static TFetchSchemaTableDataResult roleMappingsMetadataResult(TSchemaTableRequestParams params) {
        if (!params.isSetCurrentUserIdent()) {
            return errorResult("current user ident is not set.");
        }
        UserIdentity currentUserIdentity = UserIdentity.fromThrift(params.getCurrentUserIdent());
        TFetchSchemaTableDataResult result = new TFetchSchemaTableDataResult();
        List<TRow> dataBatch = Lists.newArrayList();
        result.setDataBatch(dataBatch);
        result.setStatus(new TStatus(TStatusCode.OK));
        if (!Env.getCurrentEnv().getAccessManager().checkGlobalPriv(currentUserIdentity, PrivPredicate.ADMIN)) {
            return errorResult(ErrorCode.ERR_SPECIFIC_ACCESS_DENIED_ERROR.formatErrorMsg("ADMIN"));
        }

        List<Expression> conjuncts = Collections.EMPTY_LIST;
        if (params.isSetFrontendConjuncts()) {
            conjuncts = FrontendConjunctsUtils.convertToExpression(params.getFrontendConjuncts());
        }
        List<Expression> nameConjuncts = FrontendConjunctsUtils.filterBySlotName(conjuncts, "NAME");
        List<Expression> integrationNameConjuncts =
                FrontendConjunctsUtils.filterBySlotName(conjuncts, "INTEGRATION_NAME");

        for (RoleMappingMeta meta : Env.getCurrentEnv().getRoleMappingMgr().getRoleMappings().values()) {
            if (FrontendConjunctsUtils.isFiltered(nameConjuncts, "NAME", meta.getName())
                    || FrontendConjunctsUtils.isFiltered(
                    integrationNameConjuncts, "INTEGRATION_NAME", meta.getIntegrationName())) {
                continue;
            }
            TRow row = new TRow();
            row.addToColumnValue(new TCell().setStringVal(meta.getName()));
            row.addToColumnValue(new TCell().setStringVal(meta.getIntegrationName()));
            row.addToColumnValue(new TCell().setStringVal(formatRoleMappingRules(meta.getRules())));
            if (meta.getComment() == null) {
                row.addToColumnValue(new TCell());
            } else {
                row.addToColumnValue(new TCell().setStringVal(meta.getComment()));
            }
            row.addToColumnValue(new TCell().setStringVal(meta.getCreateUser()));
            row.addToColumnValue(new TCell().setStringVal(meta.getCreateTimeString()));
            row.addToColumnValue(new TCell().setStringVal(meta.getAlterUser()));
            row.addToColumnValue(new TCell().setStringVal(meta.getModifyTimeString()));
            dataBatch.add(row);
        }
        return result;
    }

    private static String formatRoleMappingRules(List<RoleMappingMeta.RuleMeta> rules) {
        List<String> serializedRules = Lists.newArrayListWithCapacity(rules.size());
        for (RoleMappingMeta.RuleMeta rule : rules) {
            serializedRules.add(formatRoleMappingRule(rule));
        }
        return Joiner.on("; ").join(serializedRules);
    }

    private static String formatRoleMappingRule(RoleMappingMeta.RuleMeta rule) {
        return "RULE (USING CEL '" + escapeRoleMappingCondition(rule.getCondition()) + "' GRANT ROLE "
                + Joiner.on(", ").join(rule.getGrantedRoles()) + ")";
    }

    private static String escapeRoleMappingCondition(String condition) {
        return condition.replace("'", "''");
    }

    private static String maskAuthenticationProperties(Map<String, String> properties) {
        Map<String, String> maskedProperties = new LinkedHashMap<>();
        for (Map.Entry<String, String> entry : properties.entrySet()) {
            if (shouldMaskAuthenticationProperty(entry.getKey())) {
                maskedProperties.put(entry.getKey(), DatasourcePrintableMap.PASSWORD_MASK);
            } else {
                maskedProperties.put(entry.getKey(), entry.getValue());
            }
        }
        return new DatasourcePrintableMap<>(maskedProperties, "=", true, false).toString();
    }

    private static boolean shouldMaskAuthenticationProperty(String key) {
        String lowerCaseKey = key.toLowerCase(Locale.ROOT);
        return DatasourcePrintableMap.isSensitiveKey(key)
                || lowerCaseKey.startsWith("secret.")
                || lowerCaseKey.endsWith(".password")
                || lowerCaseKey.endsWith("_password")
                || lowerCaseKey.equals("secret")
                || lowerCaseKey.endsWith(".secret")
                || lowerCaseKey.endsWith("_secret")
                || lowerCaseKey.endsWith(".secret_key")
                || lowerCaseKey.endsWith("_secret_key")
                || lowerCaseKey.endsWith(".token")
                || lowerCaseKey.endsWith("_token")
                || lowerCaseKey.endsWith(".credential")
                || lowerCaseKey.endsWith("_credential")
                || lowerCaseKey.endsWith(".keytab")
                || lowerCaseKey.endsWith("_keytab")
                || lowerCaseKey.endsWith("keytab_content");
    }

    private static TFetchSchemaTableDataResult viewDependencyMetadataResult(TSchemaTableRequestParams params) {
        if (!params.isSetCurrentUserIdent()) {
            return errorResult("current user ident is not set.");
        }
        List<Expression> conjuncts = Collections.EMPTY_LIST;
        if (params.isSetFrontendConjuncts()) {
            conjuncts = FrontendConjunctsUtils.convertToExpression(params.getFrontendConjuncts());
        }
        List<Expression> viewSchemaConjuncts = FrontendConjunctsUtils.filterBySlotName(conjuncts, "VIEW_SCHEMA");
        List<Expression> viewTypeConjuncts = FrontendConjunctsUtils.filterBySlotName(conjuncts, "VIEW_TYPE");
        List<Expression> viewNameConjuncts = FrontendConjunctsUtils.filterBySlotName(conjuncts, "VIEW_NAME");
        Collection<DatabaseIf<? extends TableIf>> allDbs = Env.getCurrentEnv().getInternalCatalog().getAllDbs();
        TFetchSchemaTableDataResult result = new TFetchSchemaTableDataResult();
        List<TRow> dataBatch = Lists.newArrayList();
        ConnectContext ctx = new ConnectContext();
        ctx.setEnv(Env.getCurrentEnv());
        for (DatabaseIf<? extends TableIf> db : allDbs) {
            String dbName = db.getFullName();
            if (FrontendConjunctsUtils.isFiltered(viewSchemaConjuncts, "VIEW_SCHEMA", dbName)) {
                continue;
            }
            List<? extends TableIf> tables = db.getTables();
            for (TableIf table : tables) {
                if (FrontendConjunctsUtils.isFiltered(viewTypeConjuncts, "VIEW_TYPE", table.getType().name())) {
                    continue;
                }
                if (table instanceof MTMV) {
                    String tableName = table.getName();
                    if (FrontendConjunctsUtils.isFiltered(viewNameConjuncts, "VIEW_NAME", tableName)) {
                        continue;
                    }
                    MTMVRelation relation = ((MTMV) table).getRelation();
                    Stream.concat(relation.getBaseTablesOneLevel().stream(), relation.getBaseViewsOneLevel().stream())
                            .forEach(info -> {
                                TRow trow = new TRow();
                                trow.addToColumnValue(new TCell().setStringVal(InternalCatalog.INTERNAL_CATALOG_NAME));
                                trow.addToColumnValue(new TCell().setStringVal(dbName));
                                trow.addToColumnValue(new TCell().setStringVal(tableName));
                                trow.addToColumnValue(new TCell().setStringVal(table.getType().name()));
                                trow.addToColumnValue(new TCell().setStringVal(info.getCtlName()));
                                trow.addToColumnValue(new TCell().setStringVal(info.getDbName()));
                                trow.addToColumnValue(new TCell().setStringVal(info.getTableName()));
                                trow.addToColumnValue(new TCell().setStringVal(info.getType()));
                                dataBatch.add(trow);
                            });
                } else if (table instanceof View) {
                    String tableName = table.getName();
                    if (FrontendConjunctsUtils.isFiltered(viewNameConjuncts, "VIEW_NAME", tableName)) {
                        continue;
                    }
                    String inlineViewDef = ((View) table).getInlineViewDef();
                    Map<List<String>, TableIf> tablesMap;
                    try {
                        tablesMap = PlanUtils.tableCollect(inlineViewDef, ctx);
                    } catch (Exception e) {
                        // A view may reference tables that no longer exist (dangling view).
                        // Skip it so the whole metadata query does not fail.
                        LOG.warn("Failed to collect base tables of view {} in database {}, skip it. exception: {}",
                                tableName, dbName, e);
                        continue;
                    }
                    for (Map.Entry<List<String>, TableIf> info : tablesMap.entrySet()) {
                        List<String> fullName = info.getKey();
                        TableIf tbl = info.getValue();
                        TRow trow = new TRow();
                        trow.addToColumnValue(new TCell().setStringVal("internal"));
                        trow.addToColumnValue(new TCell().setStringVal(dbName));
                        trow.addToColumnValue(new TCell().setStringVal(tableName));
                        trow.addToColumnValue(new TCell().setStringVal(table.getType().name()));
                        trow.addToColumnValue(new TCell().setStringVal(fullName.get(0)));
                        trow.addToColumnValue(new TCell().setStringVal(fullName.get(1)));
                        trow.addToColumnValue(new TCell().setStringVal(fullName.get(2)));
                        trow.addToColumnValue(new TCell().setStringVal(tbl.getType().name()));
                        dataBatch.add(trow);
                    }
                }
            }
        }
        result.setDataBatch(dataBatch);
        result.setStatus(new TStatus(TStatusCode.OK));
        return result;
    }

    private static TFetchSchemaTableDataResult workloadSchedPolicyMetadataResult(TSchemaTableRequestParams params) {
        if (!params.isSetCurrentUserIdent()) {
            return errorResult("current user ident is not set.");
        }

        TUserIdentity tcurrentUserIdentity = params.getCurrentUserIdent();
        List<List<String>> workloadPolicyList = Env.getCurrentEnv().getWorkloadSchedPolicyMgr()
                .getWorkloadSchedPolicyTvfInfo(tcurrentUserIdentity);
        TFetchSchemaTableDataResult result = new TFetchSchemaTableDataResult();
        List<TRow> dataBatch = Lists.newArrayList();
        for (List<String> policyRow : workloadPolicyList) {
            TRow trow = new TRow();
            trow.addToColumnValue(new TCell().setLongVal(Long.valueOf(policyRow.get(0)))); // id
            trow.addToColumnValue(new TCell().setStringVal(policyRow.get(1))); // name
            trow.addToColumnValue(new TCell().setStringVal(policyRow.get(2))); // condition
            trow.addToColumnValue(new TCell().setStringVal(policyRow.get(3))); // action
            trow.addToColumnValue(new TCell().setIntVal(Integer.valueOf(policyRow.get(4)))); // priority
            trow.addToColumnValue(new TCell().setBoolVal(Boolean.valueOf(policyRow.get(5)))); // enabled
            trow.addToColumnValue(new TCell().setIntVal(Integer.valueOf(policyRow.get(6)))); // version
            trow.addToColumnValue(new TCell().setStringVal(policyRow.get(7))); // workload group id
            dataBatch.add(trow);
        }

        result.setDataBatch(dataBatch);
        result.setStatus(new TStatus(TStatusCode.OK));
        return result;
    }

    private static TFetchSchemaTableDataResult workloadGroupPrivsMetadataResult(TSchemaTableRequestParams params) {
        if (!params.isSetCurrentUserIdent()) {
            return errorResult("current user ident is not set.");
        }
        UserIdentity currentUserIdentity = UserIdentity.fromThrift(params.getCurrentUserIdent());

        List<List<String>> rows = new ArrayList<>();
        Env.getCurrentEnv().getAuth().getUserRoleWorkloadGroupPrivs(rows, currentUserIdentity);
        List<TRow> dataBatch = Lists.newArrayList();
        for (List<String> privRow : rows) {
            TRow trow = new TRow();
            String workloadGroupName = privRow.get(1);
            trow.addToColumnValue(new TCell().setStringVal(privRow.get(0))); // GRANTEE
            trow.addToColumnValue(new TCell().setStringVal(workloadGroupName)); // WORKLOAD_GROUP_NAME
            trow.addToColumnValue(new TCell().setStringVal(privRow.get(2))); // PRIVILEGE_TYPE
            trow.addToColumnValue(new TCell().setStringVal(privRow.get(3))); // IS_GRANTABLE
            dataBatch.add(trow);
        }
        TFetchSchemaTableDataResult result = new TFetchSchemaTableDataResult();
        result.setDataBatch(dataBatch);
        result.setStatus(new TStatus(TStatusCode.OK));
        return result;
    }

    private static TFetchSchemaTableDataResult queriesMetadataResult(TSchemaTableRequestParams tSchemaTableParams,
            TFetchSchemaTableDataRequest parentRequest) {
        TFetchSchemaTableDataResult result = new TFetchSchemaTableDataResult();

        String selfNode = Env.getCurrentEnv().getSelfNode().getHost();
        if (ConnectContext.get() != null && !Strings.isNullOrEmpty(ConnectContext.get().getCurrentConnectedFEIp())) {
            selfNode = ConnectContext.get().getCurrentConnectedFEIp();
        }
        selfNode = NetUtils.getHostnameByIp(selfNode);

        List<TRow> dataBatch = Lists.newArrayList();
        Map<String, QueryInfo> queryInfoMap = QeProcessorImpl.INSTANCE.getQueryInfoMap();
        String timeZone = VariableMgr.getDefaultSessionVariable().getTimeZone();
        if (tSchemaTableParams.isSetTimeZone()) {
            timeZone = tSchemaTableParams.getTimeZone();
        }
        for (Map.Entry<String, QueryInfo> entry : queryInfoMap.entrySet()) {
            String queryId = entry.getKey();
            QueryInfo queryInfo = entry.getValue();

            TRow trow = new TRow();
            trow.addToColumnValue(new TCell().setStringVal(queryId));

            long queryStartTime = queryInfo.getStartExecTime();
            if (queryStartTime > 0) {
                trow.addToColumnValue(new TCell().setStringVal(
                        TimeUtils.longToTimeStringWithTimeZone(queryStartTime, timeZone)));
                trow.addToColumnValue(
                        new TCell().setLongVal(System.currentTimeMillis() - queryInfo.getStartExecTime()));
            } else {
                trow.addToColumnValue(new TCell());
                trow.addToColumnValue(new TCell().setLongVal(-1));
            }

            List<TPipelineWorkloadGroup> tgroupList = queryInfo.getCoord().getTWorkloadGroups();
            if (tgroupList != null && tgroupList.size() == 1) {
                trow.addToColumnValue(new TCell().setLongVal(tgroupList.get(0).id));
            } else {
                trow.addToColumnValue(new TCell().setLongVal(-1));
            }

            if (queryInfo.getConnectContext() != null) {
                trow.addToColumnValue(new TCell().setStringVal(queryInfo.getConnectContext().getDatabase()));
            } else {
                trow.addToColumnValue(new TCell().setStringVal(""));
            }
            trow.addToColumnValue(new TCell().setStringVal(selfNode));

            long queueStartTime = queryInfo.getQueueStartTime();
            if (queueStartTime > 0) {
                trow.addToColumnValue(new TCell().setStringVal(
                        TimeUtils.longToTimeStringWithTimeZone(queueStartTime, timeZone)));
            } else {
                trow.addToColumnValue(new TCell());
            }

            long queueEndTime = queryInfo.getQueueEndTime();
            if (queueEndTime > 0) {
                trow.addToColumnValue(new TCell().setStringVal(
                        TimeUtils.longToTimeStringWithTimeZone(queueEndTime, timeZone)));
            } else {
                trow.addToColumnValue(new TCell());
            }

            String queueMsg = queryInfo.getQueueStatus();
            trow.addToColumnValue(new TCell().setStringVal(queueMsg));

            if (queryInfo.getConnectContext() != null) {
                String user = queryInfo.getConnectContext().getQualifiedUser();
                trow.addToColumnValue(new TCell().setStringVal(user != null ? user : ""));
            } else {
                trow.addToColumnValue(new TCell().setStringVal(""));
            }

            trow.addToColumnValue(new TCell().setStringVal(queryInfo.getSql()));
            dataBatch.add(trow);
        }

        /* Get the query results from other FE also */
        if (tSchemaTableParams.isReplayToOtherFe()) {
            TSchemaTableRequestParams replaySchemaTableParams = new TSchemaTableRequestParams(tSchemaTableParams);
            replaySchemaTableParams.setReplayToOtherFe(false);

            TFetchSchemaTableDataRequest replayFetchSchemaTableReq = new TFetchSchemaTableDataRequest(parentRequest);
            replayFetchSchemaTableReq.setSchemaTableParams(replaySchemaTableParams);

            List<TFetchSchemaTableDataResult> relayResults = forwardToOtherFrontends(replayFetchSchemaTableReq);
            relayResults
                    .forEach(rs -> rs.getDataBatch()
                            .forEach(row -> dataBatch.add(row)));
        }

        result.setDataBatch(dataBatch);
        result.setStatus(new TStatus(TStatusCode.OK));
        return result;
    }

    private static List<TFetchSchemaTableDataResult> forwardToOtherFrontends(TFetchSchemaTableDataRequest request) {
        List<TFetchSchemaTableDataResult> results = new ArrayList<>();
        List<Pair<String, Integer>> frontends = FrontendsProcNode.getFrontendWithRpcPort(Env.getCurrentEnv(), false);

        FrontendService.Client client = null;
        int waitTimeOut = ConnectContext.get() == null ? 300 : ConnectContext.get().getExecTimeoutS();
        for (Pair<String, Integer> fe : frontends) {
            TNetworkAddress thriftAddress = new TNetworkAddress(fe.key(), fe.value());
            try {
                client = ClientPool.frontendPool.borrowObject(thriftAddress, waitTimeOut * 1000);
            } catch (Exception e) {
                LOG.warn("Failed to get frontend {} client. exception: {}", fe.key(), e);
                continue;
            }

            boolean isReturnToPool = false;
            try {
                TFetchSchemaTableDataResult result = client.fetchSchemaTableData(request);
                results.add(result);
                isReturnToPool = true;
            } catch (Exception e) {
                LOG.warn("Failed to finish forward fetch operation to fe: {} . exception: {}", fe.key(), e);
            } finally {
                if (isReturnToPool) {
                    ClientPool.frontendPool.returnObject(thriftAddress, client);
                } else {
                    ClientPool.frontendPool.invalidateObject(thriftAddress, client);
                }
            }
        }

        return results;
    }

    private static void filterColumns(TFetchSchemaTableDataResult result,
            List<String> columnNames, TMetadataType type, TMetadataTableRequestParams params) throws TException {
        if (LOG.isDebugEnabled()) {
            LOG.debug("filterColumns() start.");
        }
        List<TRow> fullColumnsRow = result.getDataBatch();
        List<TRow> filterColumnsRows = Lists.newArrayList();
        for (TRow row : fullColumnsRow) {
            TRow filterRow = new TRow();
            try {
                for (String columnName : columnNames) {
                    Integer index = MetadataTableValuedFunction.getColumnIndexFromColumnName(type, columnName, params);
                    filterRow.addToColumnValue(row.getColumnValue().get(index));
                }
            } catch (AnalysisException e) {
                throw new TException(e);
            }
            filterColumnsRows.add(filterRow);
        }
        result.setDataBatch(filterColumnsRows);
        if (LOG.isDebugEnabled()) {
            LOG.debug("filterColumns() end.");
        }
    }

    private static void filterColumns(TFetchSchemaTableDataResult result,
            List<String> columnNames,
            ImmutableMap<String, Integer> columnIndex) throws TException {
        List<TRow> fullColumnsRow = result.getDataBatch();
        List<TRow> filterColumnsRows = Lists.newArrayList();
        for (TRow row : fullColumnsRow) {
            TRow filterRow = new TRow();
            try {
                for (String columnName : columnNames) {
                    Integer index = columnIndex.get(columnName.toLowerCase());
                    filterRow.addToColumnValue(row.getColumnValue().get(index));
                }
            } catch (Throwable e) {
                LOG.info("error happens when filter columns.", e);
                throw new TException(e);
            }
            filterColumnsRows.add(filterRow);
        }
        result.setDataBatch(filterColumnsRows);
    }

    private static TFetchSchemaTableDataResult mtmvMetadataResult(TMetadataTableRequestParams params) {
        if (LOG.isDebugEnabled()) {
            LOG.debug("mtmvMetadataResult() start");
        }
        if (!params.isSetMaterializedViewsMetadataParams()) {
            if (LOG.isDebugEnabled()) {
                LOG.debug("MaterializedViews metadata params is not set.");
            }
            return errorResult("MaterializedViews metadata params is not set.");
        }

        TMaterializedViewsMetadataParams mtmvMetadataParams = params.getMaterializedViewsMetadataParams();
        String dbName = mtmvMetadataParams.getDatabase();
        if (LOG.isDebugEnabled()) {
            LOG.debug("dbName: " + dbName);
        }
        TUserIdentity currentUserIdent = mtmvMetadataParams.getCurrentUserIdent();
        UserIdentity userIdentity = UserIdentity.fromThrift(currentUserIdent);
        if (LOG.isDebugEnabled()) {
            LOG.debug("userIdentity: " + userIdentity);
        }
        List<TRow> dataBatch = Lists.newArrayList();
        TFetchSchemaTableDataResult result = new TFetchSchemaTableDataResult();
        List<Table> tables;
        DatabaseIf db;
        try {
            db = Env.getCurrentEnv().getCatalogMgr()
                    .getCatalogOrAnalysisException(InternalCatalog.INTERNAL_CATALOG_NAME)
                    .getDbOrAnalysisException(dbName);
            tables = db.getTables();
        } catch (AnalysisException e) {
            LOG.warn(e.getMessage());
            return errorResult(e.getMessage());
        }

        for (Table table : tables) {
            if (table instanceof MTMV) {
                if (!Env.getCurrentEnv().getAccessManager()
                        .checkTblPriv(userIdentity, InternalCatalog.INTERNAL_CATALOG_NAME,
                                table.getQualifiedDbName(), table.getName(),
                                PrivPredicate.SHOW)) {
                    continue;
                }
                MTMV mv = (MTMV) table;
                if (LOG.isDebugEnabled()) {
                    LOG.debug("mv: {}", mv.toInfoString());
                }

                boolean isSync = MTMVPartitionUtil.isMTMVSync(mv);

                MTMVStatus mtmvStatus = mv.getStatus();
                TRow trow = new TRow();
                trow.addToColumnValue(new TCell().setLongVal(mv.getId()));
                trow.addToColumnValue(new TCell().setStringVal(mv.getName()));
                trow.addToColumnValue(new TCell().setStringVal(mv.getJobInfo().getJobName()));
                trow.addToColumnValue(new TCell().setStringVal(mtmvStatus.getState().name()));
                trow.addToColumnValue(new TCell().setStringVal(mtmvStatus.getSchemaChangeDetail()));
                trow.addToColumnValue(new TCell().setStringVal(mtmvStatus.getRefreshState().name()));
                trow.addToColumnValue(new TCell().setStringVal(mv.getRefreshInfo().toString()));
                trow.addToColumnValue(new TCell().setStringVal(mv.getQuerySql()));
                trow.addToColumnValue(new TCell().setStringVal(mv.getMvProperties().toString()));
                trow.addToColumnValue(new TCell().setStringVal(mv.getMvPartitionInfo().toNameString()));
                trow.addToColumnValue(new TCell().setBoolVal(isSync));
                trow.addToColumnValue(new TCell().setStringVal(buildIvmStreams(db, mv)));
                if (LOG.isDebugEnabled()) {
                    LOG.debug("mv end: {}", mv.getName());
                }
                dataBatch.add(trow);
            }
        }
        result.setDataBatch(dataBatch);
        result.setStatus(new TStatus(TStatusCode.OK));
        if (LOG.isDebugEnabled()) {
            LOG.debug("mtmvMetadataResult() end");
        }
        return result;
    }

    /**
     * {@code {baseTableFullPath=streamFullPath, ...}} of the IVM streams backing this MV,
     * or empty string for non-IVM materialized views. Stream names are derived from
     * {@link IvmUtil#streamName}; only streams that actually exist are listed.
     */
    private static String buildIvmStreams(DatabaseIf db, MTMV mv) {
        if (!mv.isIvm()) {
            return "";
        }
        MTMVRelation relation = mv.getRelation();
        Set<BaseTableInfo> baseTables = relation == null ? null : relation.getBaseTables();
        Map<String, String> streams = new LinkedHashMap<>();
        if (baseTables != null && !baseTables.isEmpty()) {
            Set<TableNameInfo> excluded = mv.getExcludedTriggerTables();
            for (BaseTableInfo baseTableInfo : baseTables) {
                if (excluded != null && MTMVPartitionUtil.isTableExcluded(excluded,
                        new TableNameInfo(baseTableInfo.getCtlName(),
                                baseTableInfo.getDbName(), baseTableInfo.getTableName()))) {
                    continue;
                }
                List<String> qualifiers = baseTableInfo.toList();
                TableIf streamTable = db.getTableNullable(IvmUtil.streamName(mv.getId(), qualifiers));
                if (!(streamTable instanceof BaseTableStream)
                        || !IvmUtil.isStreamOwnedBy((BaseTableStream) streamTable, qualifiers)) {
                    continue;
                }
                String baseTableFullPath = String.join(".", qualifiers);
                String streamFullPath = String.join(".", streamTable.getFullQualifiers());
                streams.put(baseTableFullPath, streamFullPath);
            }
        }
        return streams.toString();
    }

    private static TFetchSchemaTableDataResult partitionMetadataResult(TMetadataTableRequestParams params) {
        if (LOG.isDebugEnabled()) {
            LOG.debug("partitionMetadataResult() start");
        }
        if (!params.isSetPartitionsMetadataParams()) {
            if (LOG.isDebugEnabled()) {
                LOG.debug("Partitions metadata params is not set.");
            }
            return errorResult("Partitions metadata params is not set.");
        }

        TPartitionsMetadataParams partitionsMetadataParams = params.getPartitionsMetadataParams();
        String catalogName = partitionsMetadataParams.getCatalog();
        if (LOG.isDebugEnabled()) {
            LOG.debug("catalogName: " + catalogName);
        }
        String dbName = partitionsMetadataParams.getDatabase();
        if (LOG.isDebugEnabled()) {
            LOG.debug("dbName: " + dbName);
        }
        String tableName = partitionsMetadataParams.getTable();
        if (LOG.isDebugEnabled()) {
            LOG.debug("tableName: " + tableName);
        }

        CatalogIf catalog;
        TableIf table;
        DatabaseIf db;
        try {
            catalog = Env.getCurrentEnv().getCatalogMgr()
                    .getCatalogOrAnalysisException(catalogName);
            db = catalog.getDbOrAnalysisException(dbName);
            table = db.getTableOrAnalysisException(tableName);
        } catch (AnalysisException e) {
            LOG.warn(e.getMessage());
            return errorResult(e.getMessage());
        }

        if (catalog instanceof InternalCatalog) {
            return dealInternalCatalog((Database) db, table);
        } else if (catalog instanceof PluginDrivenExternalCatalog) {
            return dealPluginDrivenCatalog((PluginDrivenExternalCatalog) catalog, (ExternalTable) table);
        }

        if (LOG.isDebugEnabled()) {
            LOG.debug("partitionMetadataResult() end");
        }
        return errorResult("not support catalog: " + catalogName);
    }

    private static TFetchSchemaTableDataResult dealPluginDrivenCatalog(PluginDrivenExternalCatalog catalog,
            ExternalTable table) {
        List<TRow> dataBatch = Lists.newArrayList();
        ConnectorSession session = catalog.buildCrossStatementSession();
        try {
            ConnectorMetadata metadata = PluginDrivenMetadata.get(session, catalog.getConnector());
            PluginDrivenExternalTable pluginTable = (PluginDrivenExternalTable) table;
            PluginDrivenExternalTable.MetadataRead read = pluginTable.observeConnectorMetadata(session, metadata);
            Optional<ConnectorTableHandle> handle = pluginTable.resolveConnectorTableHandle(session, metadata);
            if (handle.isPresent()) {
                for (String partition : read.execute(() -> metadata.listPartitionNames(session, handle.get()))) {
                    TRow trow = new TRow();
                    trow.addToColumnValue(new TCell().setStringVal(partition));
                    dataBatch.add(trow);
                }
            }
            TFetchSchemaTableDataResult result = new TFetchSchemaTableDataResult();
            result.setDataBatch(dataBatch);
            result.setStatus(new TStatus(TStatusCode.OK));
            return result;
        } finally {
            session.getStatementScope().closeAll();
        }
    }

    private static TFetchSchemaTableDataResult dealInternalCatalog(Database db, TableIf table) {
        TFetchSchemaTableDataResult result = new TFetchSchemaTableDataResult();
        if (!(table instanceof OlapTable)) {
            return errorResult("not olap table");
        }
        PartitionsProcDir dir = new PartitionsProcDir(db, (OlapTable) table, false);
        try {
            List<TRow> dataBatch = dir.getPartitionInfosForTvf();
            result.setDataBatch(dataBatch);
        } catch (AnalysisException e) {
            return errorResult(e.getMessage());
        }
        result.setStatus(new TStatus(TStatusCode.OK));
        return result;
    }

    private static TFetchSchemaTableDataResult jobMetadataResult(TMetadataTableRequestParams params) {
        if (!params.isSetJobsMetadataParams()) {
            return errorResult("Jobs metadata params is not set.");
        }

        TJobsMetadataParams jobsMetadataParams = params.getJobsMetadataParams();
        String type = jobsMetadataParams.getType();
        JobType jobType = JobType.valueOf(type);
        TUserIdentity currentUserIdent = jobsMetadataParams.getCurrentUserIdent();
        UserIdentity userIdentity = UserIdentity.fromThrift(currentUserIdent);
        List<TRow> dataBatch = Lists.newArrayList();
        TFetchSchemaTableDataResult result = new TFetchSchemaTableDataResult();

        List<org.apache.doris.job.base.AbstractJob> jobList = Env.getCurrentEnv().getJobManager().queryJobs(jobType);

        boolean hasAdmin = Env.getCurrentEnv().getAccessManager().checkGlobalPriv(userIdentity, PrivPredicate.ADMIN);
        for (org.apache.doris.job.base.AbstractJob job : jobList) {
            if (job instanceof MTMVJob) {
                MTMVJob mtmvJob = (MTMVJob) job;
                if (!mtmvJob.hasPriv(userIdentity, PrivPredicate.SHOW)) {
                    continue;
                }
            } else if (job instanceof StreamingInsertJob) {
                StreamingInsertJob streamingJob = (StreamingInsertJob) job;
                if (!streamingJob.hasPrivilege(userIdentity)) {
                    continue;
                }
            } else {
                // common insert job
                if (!hasAdmin) {
                    continue;
                }
            }
            dataBatch.add(job.getTvfInfo());
        }
        result.setDataBatch(dataBatch);
        result.setStatus(new TStatus(TStatusCode.OK));
        return result;
    }

    private static TFetchSchemaTableDataResult taskMetadataResult(TMetadataTableRequestParams params) {
        if (!params.isSetTasksMetadataParams()) {
            return errorResult("Tasks metadata params is not set.");
        }

        TTasksMetadataParams tasksMetadataParams = params.getTasksMetadataParams();
        String type = tasksMetadataParams.getType();
        JobType jobType = JobType.valueOf(type);
        TUserIdentity currentUserIdent = tasksMetadataParams.getCurrentUserIdent();
        UserIdentity userIdentity = UserIdentity.fromThrift(currentUserIdent);
        List<TRow> dataBatch = Lists.newArrayList();
        TFetchSchemaTableDataResult result = new TFetchSchemaTableDataResult();

        boolean hasAdmin = Env.getCurrentEnv().getAccessManager().checkGlobalPriv(userIdentity, PrivPredicate.ADMIN);
        List<org.apache.doris.job.base.AbstractJob> jobList = Env.getCurrentEnv().getJobManager().queryJobs(jobType);

        for (org.apache.doris.job.base.AbstractJob job : jobList) {
            if (job instanceof MTMVJob) {
                MTMVJob mtmvJob = (MTMVJob) job;
                if (!mtmvJob.hasPriv(userIdentity, PrivPredicate.SHOW)) {
                    continue;
                }
            } else if (job instanceof StreamingInsertJob) {
                StreamingInsertJob streamingJob = (StreamingInsertJob) job;
                if (!streamingJob.hasPrivilege(userIdentity)) {
                    continue;
                }
            } else {
                // common insert job
                if (!hasAdmin) {
                    continue;
                }
            }

            if (job instanceof StreamingInsertJob) {
                StreamingInsertJob streamingJob = (StreamingInsertJob) job;
                List<AbstractStreamingTask> streamingInsertTasks = streamingJob.queryAllStreamTasks();
                for (AbstractStreamingTask task : streamingInsertTasks) {
                    TRow tvfInfo = task.getTvfInfo(job.getJobName());
                    if (tvfInfo != null) {
                        dataBatch.add(tvfInfo);
                    }
                }
            } else {
                List<AbstractTask> tasks = job.queryAllTasks();
                for (AbstractTask task : tasks) {
                    TRow tvfInfo = task.getTvfInfo(job.getJobName());
                    if (tvfInfo != null) {
                        dataBatch.add(tvfInfo);
                    }
                }
            }
        }
        result.setDataBatch(dataBatch);
        result.setStatus(new TStatus(TStatusCode.OK));
        return result;
    }

    private static void tableOptionsForInternalCatalog(UserIdentity currentUserIdentity,
            CatalogIf catalog, DatabaseIf database, List<TableIf> tables, List<TRow> dataBatch) {
        for (TableIf table : tables) {
            if (!(table instanceof OlapTable)) {
                continue;
            }
            if (!Env.getCurrentEnv().getAccessManager().checkTblPriv(currentUserIdentity, catalog.getName(),
                    database.getFullName(), table.getName(), PrivPredicate.SHOW)) {
                continue;
            }
            OlapTable olapTable = (OlapTable) table;
            olapTable.readLock();
            try {
                Collection<Partition> allPartitions = olapTable.getAllPartitions();
                PartitionInfo partitionInfo = olapTable.getPartitionInfo();
                if (allPartitions.isEmpty()) {
                    // A RANGE or LIST table has no partition until one is added, for example an
                    // AUTO PARTITION table before its first load. It still gets one row, so that
                    // every OLAP table is listed.
                    TRow trow = newTableOptionsRow(catalog, database, olapTable, partitionInfo);
                    trow.addToColumnValue(new TCell().setStringVal(
                            partitionInfo.getDisplayPartitionColumns())); // PARTITION_EXPRESSION
                    trow.addToColumnValue(new TCell().setStringVal("")); // PARTITION_KEY
                    trow.addToColumnValue(new TCell().setStringVal("")); // RANGE
                    dataBatch.add(trow);
                }
                for (Partition partition : allPartitions) {
                    TRow trow = newTableOptionsRow(catalog, database, olapTable, partitionInfo);
                    long partitionId = partition.getId();
                    PartitionItem item = partitionInfo.getItem(partitionId);
                    if ((partitionInfo.getType() == PartitionType.UNPARTITIONED) || (item == null)) {
                        trow.addToColumnValue(new TCell().setStringVal("NULL")); // PARTITION_EXPRESSION
                    } else {
                        trow.addToColumnValue(new TCell().setStringVal(
                                partitionInfo.getDisplayPartitionColumns().toString())); // PARTITION_EXPRESSION
                    }
                    if (partitionInfo.getType() == PartitionType.RANGE
                            || partitionInfo.getType() == PartitionType.LIST) {
                        trow.addToColumnValue(new TCell().setStringVal(item.getItemsSql())); // PARTITION_KEY
                        trow.addToColumnValue(new TCell().setStringVal(partitionInfo
                                .getPartitionRangeString(partitionId))); // RANGE
                    } else {
                        trow.addToColumnValue(new TCell().setStringVal(""));  // PARTITION_KEY
                        trow.addToColumnValue(new TCell().setStringVal("")); // RANGE
                    }
                    dataBatch.add(trow);
                }
            } finally {
                olapTable.readUnlock();
            }
        }
    }

    /**
     * Starts a table_options row with the columns that describe the whole table, TABLE_CATALOG
     * through PARTITION_METHOD. The caller appends PARTITION_EXPRESSION, PARTITION_KEY and RANGE.
     */
    private static TRow newTableOptionsRow(CatalogIf catalog, DatabaseIf database, OlapTable olapTable,
            PartitionInfo partitionInfo) {
        TRow trow = new TRow();
        trow.addToColumnValue(new TCell().setStringVal(catalog.getName())); // TABLE_CATALOG
        trow.addToColumnValue(new TCell().setStringVal(database.getFullName())); // TABLE_SCHEMA
        trow.addToColumnValue(new TCell().setStringVal(olapTable.getName())); // TABLE_NAME
        trow.addToColumnValue(
                new TCell().setStringVal(olapTable.getKeysType().toMetadata())); // TABLE_MODEL
        trow.addToColumnValue(
                new TCell().setStringVal(olapTable.getKeyColAsString())); // TABLE_MODEL_KEY

        DistributionInfo distributionInfo = olapTable.getDefaultDistributionInfo();
        if (distributionInfo.getType() == DistributionInfoType.HASH) {
            HashDistributionInfo hashDistributionInfo = (HashDistributionInfo) distributionInfo;
            List<Column> distributionColumns = hashDistributionInfo.getDistributionColumns();
            StringBuilder distributeKey = new StringBuilder();
            for (Column c : distributionColumns) {
                if (distributeKey.length() != 0) {
                    distributeKey.append(",");
                }
                distributeKey.append(c.getName());
            }
            if (distributeKey.length() == 0) {
                trow.addToColumnValue(new TCell().setStringVal(""));
            } else {
                trow.addToColumnValue(
                        new TCell().setStringVal(distributeKey.toString()));
            }
            trow.addToColumnValue(new TCell().setStringVal("HASH")); // DISTRIBUTE_TYPE
        } else {
            trow.addToColumnValue(new TCell().setStringVal("RANDOM")); // DISTRIBUTE_KEY
            trow.addToColumnValue(new TCell().setStringVal("RANDOM")); // DISTRIBUTE_TYPE
        }
        trow.addToColumnValue(new TCell().setIntVal(distributionInfo.getBucketNum())); // BUCKETS_NUM
        trow.addToColumnValue(new TCell().setIntVal(olapTable.getPartitionNum())); // PARTITION_NUM
        trow.addToColumnValue(new TCell().setStringVal(
                partitionInfo.getType().toString())); // PARTITION_METHOD
        return trow;
    }

    private static void tableOptionsForExternalCatalog(UserIdentity currentUserIdentity,
            CatalogIf catalog, DatabaseIf database, List<TableIf> tables, List<TRow> dataBatch) {
        for (TableIf table : tables) {
            if (!Env.getCurrentEnv().getAccessManager().checkTblPriv(currentUserIdentity, catalog.getName(),
                    database.getFullName(), table.getName(), PrivPredicate.SHOW)) {
                continue;
            }
            TRow trow = new TRow();
            trow.addToColumnValue(new TCell().setStringVal(catalog.getName())); // TABLE_CATALOG
            trow.addToColumnValue(new TCell().setStringVal(database.getFullName())); // TABLE_SCHEMA
            trow.addToColumnValue(new TCell().setStringVal(table.getName())); // TABLE_NAME
            trow.addToColumnValue(
                    new TCell().setStringVal("")); // TABLE_MODEL
            trow.addToColumnValue(
                    new TCell().setStringVal("")); // key columTypes
            trow.addToColumnValue(new TCell().setStringVal("")); // DISTRIBUTE_KEY
            trow.addToColumnValue(new TCell().setStringVal("")); // DISTRIBUTE_TYPE
            trow.addToColumnValue(new TCell().setIntVal(0)); // BUCKETS_NUM
            trow.addToColumnValue(new TCell().setIntVal(0)); // PARTITION_NUM
            trow.addToColumnValue(new TCell().setStringVal("")); // PARTITION_METHOD
            trow.addToColumnValue(new TCell().setStringVal("")); // PARTITION_EXPRESSION
            trow.addToColumnValue(new TCell().setStringVal("")); // PARTITION_KEY
            trow.addToColumnValue(new TCell().setStringVal("")); // RANGE
            dataBatch.add(trow);
        }
    }

    private static TFetchSchemaTableDataResult tableOptionsMetadataResult(TSchemaTableRequestParams params) {
        if (!params.isSetCurrentUserIdent()) {
            return errorResult("current user ident is not set.");
        }
        if (!params.isSetDbId()) {
            return errorResult("current db id is not set.");
        }

        if (!params.isSetCatalog()) {
            return errorResult("current catalog is not set.");
        }

        TUserIdentity tcurrentUserIdentity = params.getCurrentUserIdent();
        UserIdentity currentUserIdentity = UserIdentity.fromThrift(tcurrentUserIdentity);
        TFetchSchemaTableDataResult result = new TFetchSchemaTableDataResult();
        List<TRow> dataBatch = Lists.newArrayList();
        Long dbId = params.getDbId();
        String clg = params.getCatalog();
        CatalogIf catalog = Env.getCurrentEnv().getCatalogMgr().getCatalog(clg);
        if (catalog == null) {
            // catalog is NULL let return empty to BE
            result.setDataBatch(dataBatch);
            result.setStatus(new TStatus(TStatusCode.OK));
            return result;
        }
        DatabaseIf database = catalog.getDbNullable(dbId);
        if (database == null) {
            // BE gets the database id list from FE and then invokes this interface
            // per database. there is a chance that in between database can be dropped.
            // so need to handle database not exist case and return ok so that BE continue
            // the
            // loop with next database.
            result.setDataBatch(dataBatch);
            result.setStatus(new TStatus(TStatusCode.OK));
            return result;
        }
        List<TableIf> tables = database.getTables();
        if (catalog instanceof InternalCatalog) {
            tableOptionsForInternalCatalog(currentUserIdentity, catalog, database, tables, dataBatch);
        } else if (catalog instanceof ExternalCatalog) {
            tableOptionsForExternalCatalog(currentUserIdentity, catalog, database, tables, dataBatch);
        }
        result.setDataBatch(dataBatch);
        result.setStatus(new TStatus(TStatusCode.OK));
        return result;
    }

    /**
     * Emits the rows one table contributes to a key metadata schema table. {@code schemaName}
     * is the name of the database as a MySQL client sees it, which is not always its full
     * name, so every emitted schema column has to use it rather than reach for the database.
     */
    private interface KeyMetadataRowEmitter {
        void emit(CatalogIf catalog, String schemaName, TableIf table, List<TRow> dataBatch);
    }

    /**
     * Walks the tables of one database and lets the caller turn each into rows. Shared by
     * STATISTICS, KEY_COLUMN_USAGE and TABLE_CONSTRAINTS so that the three of them agree on
     * what they can see and on how they lock.
     */
    private static TFetchSchemaTableDataResult keyMetadataResult(TSchemaTableRequestParams params,
            KeyMetadataRowEmitter emitter) {
        if (!params.isSetCurrentUserIdent()) {
            return errorResult("current user ident is not set.");
        }
        if (!params.isSetDbId()) {
            return errorResult("current db id is not set.");
        }
        if (!params.isSetCatalog()) {
            return errorResult("current catalog is not set.");
        }

        UserIdentity currentUserIdentity = UserIdentity.fromThrift(params.getCurrentUserIdent());
        TFetchSchemaTableDataResult result = new TFetchSchemaTableDataResult();
        List<TRow> dataBatch = Lists.newArrayList();
        CatalogIf catalog = Env.getCurrentEnv().getCatalogMgr().getCatalog(params.getCatalog());
        // The BE asks for one database at a time from a list it fetched earlier, so a catalog
        // or database that has since been dropped is an empty answer, not an error.
        DatabaseIf database = catalog == null ? null : catalog.getDbNullable(params.getDbId());
        if (database != null) {
            String schemaName = InfoSchemaDb.getMysqlTableSchema(catalog.getName(), database.getFullName());
            for (TableIf table : tablesToScan(database, params)) {
                // A temporary table belongs to the session that created it and is invisible
                // to every other one, its name included. It must not leak through here.
                if (table.isTemporary()) {
                    continue;
                }
                if (!Env.getCurrentEnv().getAccessManager().checkTblPriv(currentUserIdentity, catalog.getName(),
                        database.getFullName(), table.getName(), PrivPredicate.SHOW)) {
                    continue;
                }
                table.readLock();
                try {
                    emitter.emit(catalog, schemaName, table, dataBatch);
                } finally {
                    table.readUnlock();
                }
            }
        }
        result.setDataBatch(dataBatch);
        result.setStatus(new TStatus(TStatusCode.OK));
        return result;
    }

    /**
     * The tables a key metadata scan has to build rows for. A query that pinned one table
     * with {@code TABLE_NAME = '...'} sends that name down with the request, so answer from
     * that table alone: a JDBC driver looks up the primary key of a single table on every
     * connection, and walking every table of the database to then throw the rest away is
     * the difference between a constant and a linear cost on that path.
     */
    @SuppressWarnings({"unchecked", "rawtypes"})
    private static List<TableIf> tablesToScan(DatabaseIf database, TSchemaTableRequestParams params) {
        if (params.isSetTableName()) {
            TableIf table = (TableIf) database.getTableNullable(params.getTableName());
            return table == null ? Collections.emptyList() : Lists.newArrayList(table);
        }
        return (List<TableIf>) database.getTables();
    }

    private static TCell nullCell() {
        return new TCell().setIsNull(true);
    }

    private static TCell stringOrNull(String value) {
        return value == null ? nullCell() : new TCell().setStringVal(value);
    }

    private static TCell longOrNull(Long value) {
        return value == null ? nullCell() : new TCell().setLongVal(value);
    }

    private static TFetchSchemaTableDataResult statisticsMetadataResult(TSchemaTableRequestParams params) {
        return keyMetadataResult(params, (catalog, schemaName, table, dataBatch) -> {
            for (TableKeyMeta.KeyRow row : TableKeyMeta.buildKeyRows(table)) {
                TRow trow = new TRow();
                trow.addToColumnValue(new TCell().setStringVal(catalog.getName())); // TABLE_CATALOG
                trow.addToColumnValue(new TCell().setStringVal(schemaName)); // TABLE_SCHEMA
                trow.addToColumnValue(new TCell().setStringVal(row.getTableName())); // TABLE_NAME
                trow.addToColumnValue(new TCell().setLongVal(row.isNonUnique() ? 1 : 0)); // NON_UNIQUE
                trow.addToColumnValue(new TCell().setStringVal(schemaName)); // INDEX_SCHEMA
                trow.addToColumnValue(new TCell().setStringVal(row.getIndexName())); // INDEX_NAME
                trow.addToColumnValue(new TCell().setLongVal(row.getSeqInIndex())); // SEQ_IN_INDEX
                trow.addToColumnValue(new TCell().setStringVal(row.getColumnName())); // COLUMN_NAME
                trow.addToColumnValue(stringOrNull(row.getCollation())); // COLLATION
                trow.addToColumnValue(longOrNull(row.getCardinality())); // CARDINALITY
                trow.addToColumnValue(nullCell()); // SUB_PART, Doris indexes whole columns
                trow.addToColumnValue(nullCell()); // PACKED
                trow.addToColumnValue(new TCell().setStringVal(row.isNullable() ? "YES" : "")); // NULLABLE
                trow.addToColumnValue(new TCell().setStringVal(row.getIndexType())); // INDEX_TYPE
                trow.addToColumnValue(new TCell().setStringVal("")); // COMMENT
                trow.addToColumnValue(new TCell().setStringVal(
                        row.getComment() == null ? "" : row.getComment())); // INDEX_COMMENT
                trow.addToColumnValue(new TCell().setStringVal("YES")); // IS_VISIBLE
                trow.addToColumnValue(nullCell()); // EXPRESSION, Doris has no functional indexes
                dataBatch.add(trow);
            }
        });
    }

    private static TFetchSchemaTableDataResult keyColumnUsageMetadataResult(TSchemaTableRequestParams params) {
        return keyMetadataResult(params, (catalog, schemaName, table, dataBatch) -> {
            for (TableKeyMeta.KeyColumnUsageRow row : TableKeyMeta.buildKeyColumnUsageRows(table)) {
                TRow trow = new TRow();
                trow.addToColumnValue(new TCell().setStringVal(catalog.getName())); // CONSTRAINT_CATALOG
                trow.addToColumnValue(new TCell().setStringVal(schemaName)); // CONSTRAINT_SCHEMA
                trow.addToColumnValue(new TCell().setStringVal(row.getConstraintName())); // CONSTRAINT_NAME
                trow.addToColumnValue(new TCell().setStringVal(catalog.getName())); // TABLE_CATALOG
                trow.addToColumnValue(new TCell().setStringVal(schemaName)); // TABLE_SCHEMA
                trow.addToColumnValue(new TCell().setStringVal(table.getDisplayName())); // TABLE_NAME
                trow.addToColumnValue(new TCell().setStringVal(row.getColumnName())); // COLUMN_NAME
                trow.addToColumnValue(new TCell().setLongVal(row.getOrdinalPosition())); // ORDINAL_POSITION
                trow.addToColumnValue(row.getPositionInUniqueConstraint() == null ? nullCell()
                        : new TCell().setLongVal(row.getPositionInUniqueConstraint())); // POSITION_IN_UNIQUE_CONSTRAINT
                trow.addToColumnValue(stringOrNull(row.getReferencedTableSchema())); // REFERENCED_TABLE_SCHEMA
                trow.addToColumnValue(stringOrNull(row.getReferencedTableName())); // REFERENCED_TABLE_NAME
                trow.addToColumnValue(stringOrNull(row.getReferencedColumnName())); // REFERENCED_COLUMN_NAME
                dataBatch.add(trow);
            }
        });
    }

    private static TFetchSchemaTableDataResult tableConstraintsMetadataResult(TSchemaTableRequestParams params) {
        return keyMetadataResult(params, (catalog, schemaName, table, dataBatch) -> {
            for (TableKeyMeta.ConstraintRow row : TableKeyMeta.buildConstraintRows(table)) {
                TRow trow = new TRow();
                trow.addToColumnValue(new TCell().setStringVal(catalog.getName())); // CONSTRAINT_CATALOG
                trow.addToColumnValue(new TCell().setStringVal(schemaName)); // CONSTRAINT_SCHEMA
                trow.addToColumnValue(new TCell().setStringVal(row.getConstraintName())); // CONSTRAINT_NAME
                trow.addToColumnValue(new TCell().setStringVal(schemaName)); // TABLE_SCHEMA
                trow.addToColumnValue(new TCell().setStringVal(table.getDisplayName())); // TABLE_NAME
                trow.addToColumnValue(new TCell().setStringVal(row.getConstraintType())); // CONSTRAINT_TYPE
                dataBatch.add(trow);
            }
        });
    }

    private static void tablePropertiesForInternalCatalog(UserIdentity currentUserIdentity,
            CatalogIf catalog, DatabaseIf database, List<TableIf> tables, List<TRow> dataBatch) {
        for (TableIf table : tables) {
            if (!(table instanceof OlapTable)) {
                continue;
            }
            if (!Env.getCurrentEnv().getAccessManager().checkTblPriv(currentUserIdentity, catalog.getName(),
                    database.getFullName(), table.getName(), PrivPredicate.SHOW)) {
                continue;
            }
            OlapTable olapTable = (OlapTable) table;
            olapTable.readLock();
            try {
                TableProperty property = olapTable.getTableProperty();
                if (property == null) {
                    // if there is no properties, then write empty properties and check next table.
                    TRow trow = new TRow();
                    trow.addToColumnValue(new TCell().setStringVal(catalog.getName())); // TABLE_CATALOG
                    trow.addToColumnValue(new TCell().setStringVal(database.getFullName())); // TABLE_SCHEMA
                    trow.addToColumnValue(new TCell().setStringVal(table.getName())); // TABLE_NAME
                    trow.addToColumnValue(new TCell().setStringVal("")); // PROPERTIES_NAME
                    trow.addToColumnValue(new TCell().setStringVal("")); // PROPERTIES_VALUE
                    dataBatch.add(trow);
                    continue;
                }

                Map<String, String> propertiesMap = property.getProperties();
                propertiesMap.forEach((key, value) -> {
                    if (ChangelogConfig.CONFIG_VERSION.equals(key)) {
                        // internal persistence property, not a table property
                        return;
                    }
                    TRow trow = new TRow();
                    trow.addToColumnValue(new TCell().setStringVal(catalog.getName())); // TABLE_CATALOG
                    trow.addToColumnValue(new TCell().setStringVal(database.getFullName())); // TABLE_SCHEMA
                    trow.addToColumnValue(new TCell().setStringVal(table.getName())); // TABLE_NAME
                    trow.addToColumnValue(new TCell().setStringVal(key)); // PROPERTIES_NAME
                    trow.addToColumnValue(new TCell().setStringVal(value)); // PROPERTIES_VALUE
                    dataBatch.add(trow);
                });
            } finally {
                olapTable.readUnlock();
            }
        } // for table
    }

    private static void tablePropertiesForExternalCatalog(UserIdentity currentUserIdentity,
            CatalogIf catalog, DatabaseIf database, List<TableIf> tables, List<TRow> dataBatch) {
        for (TableIf table : tables) {
            if (!Env.getCurrentEnv().getAccessManager().checkTblPriv(currentUserIdentity, catalog.getName(),
                    database.getFullName(), table.getName(), PrivPredicate.SHOW)) {
                continue;
            }
            // Currently for external catalog, we put properties as empty, can extend in
            // future
            TRow trow = new TRow();
            trow.addToColumnValue(new TCell().setStringVal(catalog.getName())); // TABLE_CATALOG
            trow.addToColumnValue(new TCell().setStringVal(database.getFullName())); // TABLE_SCHEMA
            trow.addToColumnValue(new TCell().setStringVal(table.getName())); // TABLE_NAME
            trow.addToColumnValue(new TCell().setStringVal("")); // PROPERTIES_NAME
            trow.addToColumnValue(new TCell().setStringVal("")); // PROPERTIES_VALUE
            dataBatch.add(trow);
        } // for table
    }

    private static TFetchSchemaTableDataResult tablePropertiesMetadataResult(TSchemaTableRequestParams params) {
        if (!params.isSetCurrentUserIdent()) {
            return errorResult("current user ident is not set.");
        }

        if (!params.isSetDbId()) {
            return errorResult("current db id is not set.");
        }

        if (!params.isSetCatalog()) {
            return errorResult("current catalog is not set.");
        }

        TUserIdentity tcurrentUserIdentity = params.getCurrentUserIdent();
        UserIdentity currentUserIdentity = UserIdentity.fromThrift(tcurrentUserIdentity);
        TFetchSchemaTableDataResult result = new TFetchSchemaTableDataResult();
        Long dbId = params.getDbId();
        String clg = params.getCatalog();
        List<TRow> dataBatch = Lists.newArrayList();
        CatalogIf catalog = Env.getCurrentEnv().getCatalogMgr().getCatalog(clg);
        if (catalog == null) {
            // catalog is NULL let return empty to BE
            result.setDataBatch(dataBatch);
            result.setStatus(new TStatus(TStatusCode.OK));
            return result;
        }
        DatabaseIf database = catalog.getDbNullable(dbId);
        if (database == null) {
            // BE gets the database id list from FE and then invokes this interface
            // per database. there is a chance that in between database can be dropped.
            // so need to handle database not exist case and return ok so that BE continue
            // the loop with next database.
            result.setDataBatch(dataBatch);
            result.setStatus(new TStatus(TStatusCode.OK));
            return result;
        }
        List<TableIf> tables = database.getTables();
        if (catalog instanceof InternalCatalog) {
            tablePropertiesForInternalCatalog(currentUserIdentity, catalog, database, tables, dataBatch);
        } else if (catalog instanceof ExternalCatalog) {
            tablePropertiesForExternalCatalog(currentUserIdentity, catalog, database, tables, dataBatch);
        }
        result.setDataBatch(dataBatch);
        result.setStatus(new TStatus(TStatusCode.OK));
        return result;
    }

    private static TFetchSchemaTableDataResult databasePropertiesMetadataResult(TSchemaTableRequestParams params) {
        if (!params.isSetCurrentUserIdent()) {
            return errorResult("current user ident is not set.");
        }
        if (!params.isSetDbId()) {
            return errorResult("current db id is not set.");
        }
        if (!params.isSetCatalog()) {
            return errorResult("current catalog is not set.");
        }

        TUserIdentity tcurrentUserIdentity = params.getCurrentUserIdent();
        UserIdentity currentUserIdentity = UserIdentity.fromThrift(tcurrentUserIdentity);
        TFetchSchemaTableDataResult result = new TFetchSchemaTableDataResult();
        Long dbId = params.getDbId();
        String clg = params.getCatalog();
        List<TRow> dataBatch = Lists.newArrayList();
        CatalogIf catalog = Env.getCurrentEnv().getCatalogMgr().getCatalog(clg);
        if (catalog == null) {
            result.setDataBatch(dataBatch);
            result.setStatus(new TStatus(TStatusCode.OK));
            return result;
        }
        DatabaseIf databaseIf = catalog.getDbNullable(dbId);
        if (databaseIf == null) {
            result.setDataBatch(dataBatch);
            result.setStatus(new TStatus(TStatusCode.OK));
            return result;
        }

        if (!Env.getCurrentEnv().getAccessManager().checkDbPriv(currentUserIdentity, catalog.getName(),
                databaseIf.getFullName(), PrivPredicate.SHOW)) {
            result.setDataBatch(dataBatch);
            result.setStatus(new TStatus(TStatusCode.OK));
            return result;
        }
        Map<String, String> props = databaseIf.getDbProperties() == null
                ? null : databaseIf.getDbProperties().getProperties();
        if (props == null || props.isEmpty()) {
            TRow trow = new TRow();
            trow.addToColumnValue(new TCell().setStringVal(catalog.getName()));
            trow.addToColumnValue(new TCell().setStringVal(databaseIf.getFullName()));
            trow.addToColumnValue(new TCell().setStringVal(""));
            trow.addToColumnValue(new TCell().setStringVal(""));
            dataBatch.add(trow);
        } else {
            props.forEach((key, value) -> {
                TRow trow = new TRow();
                trow.addToColumnValue(new TCell().setStringVal(catalog.getName()));
                trow.addToColumnValue(new TCell().setStringVal(databaseIf.getFullName()));
                trow.addToColumnValue(new TCell().setStringVal(key));
                trow.addToColumnValue(new TCell().setStringVal(value));
                dataBatch.add(trow);
            });
        }
        result.setDataBatch(dataBatch);
        result.setStatus(new TStatus(TStatusCode.OK));
        return result;
    }

    private static TFetchSchemaTableDataResult metaCacheStatsMetadataResult(TSchemaTableRequestParams params) {
        List<TRow> dataBatch = Lists.newArrayList();
        TFetchSchemaTableDataResult result = new TFetchSchemaTableDataResult();
        ExternalMetaCacheMgr mgr = Env.getCurrentEnv().getExtMetaCacheMgr();
        String timeZone = VariableMgr.getDefaultSessionVariable().getTimeZone();
        if (params.isSetTimeZone()) {
            timeZone = params.getTimeZone();
        }
        String feHost = FrontendOptions.getLocalHostAddress();
        UserIdentity currentUserIdentity = params.isSetCurrentUserIdent()
                ? UserIdentity.fromThrift(params.getCurrentUserIdent())
                : null;

        List<CatalogIf> catalogs = Lists.newArrayList(Env.getCurrentEnv().getCatalogMgr().getCopyOfCatalog());
        catalogs.sort((left, right) -> left.getName().compareTo(right.getName()));
        for (CatalogIf catalogIf : catalogs) {
            if (catalogIf instanceof ExternalCatalog) {
                if (currentUserIdentity != null
                        && !Env.getCurrentEnv().getAccessManager().checkCtlPriv(
                                currentUserIdentity, catalogIf.getName(), PrivPredicate.SHOW)) {
                    continue;
                }
                for (ExternalMetaCacheMgr.CatalogMetaCacheStats cacheStats
                        : mgr.getCatalogCacheStats(catalogIf.getId())) {
                    MetaCacheEntryStats entryStats = cacheStats.getEntryStats();
                    TRow trow = new TRow();
                    trow.addToColumnValue(new TCell().setStringVal(feHost)); // FE_HOST
                    trow.addToColumnValue(new TCell().setStringVal(catalogIf.getName())); // CATALOG_NAME
                    trow.addToColumnValue(new TCell().setStringVal(cacheStats.getEngineName())); // ENGINE_NAME
                    trow.addToColumnValue(new TCell().setStringVal(cacheStats.getEntryName())); // ENTRY_NAME
                    trow.addToColumnValue(new TCell().setBoolVal(entryStats.isEffectiveEnabled())); // EFFECTIVE_ENABLED
                    trow.addToColumnValue(new TCell().setBoolVal(entryStats.isConfigEnabled())); // CONFIG_ENABLED
                    trow.addToColumnValue(new TCell().setBoolVal(entryStats.isAutoRefresh())); // AUTO_REFRESH
                    trow.addToColumnValue(new TCell().setLongVal(entryStats.getTtlSecond())); // TTL_SECOND
                    trow.addToColumnValue(new TCell().setLongVal(entryStats.getCapacity())); // CAPACITY
                    trow.addToColumnValue(new TCell().setLongVal(entryStats.getEstimatedSize())); // ESTIMATED_SIZE
                    trow.addToColumnValue(new TCell().setLongVal(entryStats.getRequestCount())); // REQUEST_COUNT
                    trow.addToColumnValue(new TCell().setLongVal(entryStats.getHitCount())); // HIT_COUNT
                    trow.addToColumnValue(new TCell().setLongVal(entryStats.getMissCount())); // MISS_COUNT
                    trow.addToColumnValue(new TCell().setDoubleVal(entryStats.getHitRate())); // HIT_RATE
                    trow.addToColumnValue(
                            new TCell().setLongVal(entryStats.getLoadSuccessCount())); // LOAD_SUCCESS_COUNT
                    trow.addToColumnValue(
                            new TCell().setLongVal(entryStats.getLoadFailureCount())); // LOAD_FAILURE_COUNT
                    trow.addToColumnValue(new TCell().setLongVal(
                            TimeUnit.NANOSECONDS.toMillis(entryStats.getTotalLoadTimeNanos()))); // TOTAL_LOAD_TIME_MS
                    trow.addToColumnValue(new TCell().setDoubleVal(
                            entryStats.getAverageLoadPenaltyNanos() / TimeUnit.MILLISECONDS.toNanos(1)));
                    trow.addToColumnValue(new TCell().setLongVal(entryStats.getEvictionCount())); // EVICTION_COUNT
                    trow.addToColumnValue(new TCell().setDoubleVal(entryStats.getEvictionRate())); // EVICTION_RATE
                    trow.addToColumnValue(new TCell().setLongVal(entryStats.getInvalidateCount())); // INVALIDATE_COUNT
                    trow.addToColumnValue(new TCell().setStringVal(
                            formatMetaCacheTime(entryStats.getLastLoadSuccessTimeMs(), timeZone)));
                    trow.addToColumnValue(new TCell().setStringVal(
                            formatMetaCacheTime(entryStats.getLastLoadFailureTimeMs(), timeZone)));
                    trow.addToColumnValue(new TCell().setStringVal(entryStats.getLastError())); // LAST_ERROR
                    trow.addToColumnValue(new TCell().setLongVal(entryStats.getMaxWeight()));
                    trow.addToColumnValue(new TCell().setLongVal(entryStats.getEstimatedWeight()));
                    trow.addToColumnValue(new TCell().setLongVal(entryStats.getWeightAdmissionRejectedCount()));
                    trow.addToColumnValue(new TCell().setStringVal(entryStats.getLastWeightRejectReason()));
                    trow.addToColumnValue(new TCell().setBoolVal(entryStats.isWeightBounded())); // WEIGHT_BOUNDED
                    trow.addToColumnValue(new TCell().setLongVal(entryStats.getEvictionWeight())); // EVICTION_WEIGHT
                    trow.addToColumnValue(
                            new TCell().setLongVal(entryStats.getCatalogMaxWeight())); // CATALOG_MAX_WEIGHT
                    trow.addToColumnValue(new TCell().setLongVal(
                            entryStats.getCatalogEstimatedWeight())); // CATALOG_ESTIMATED_WEIGHT
                    trow.addToColumnValue(
                            new TCell().setLongVal(entryStats.getGlobalMaxWeight())); // GLOBAL_MAX_WEIGHT
                    trow.addToColumnValue(new TCell().setLongVal(
                            entryStats.getGlobalEstimatedWeight())); // GLOBAL_ESTIMATED_WEIGHT
                    dataBatch.add(trow);
                }
            }
        }
        result.setDataBatch(dataBatch);
        result.setStatus(new TStatus(TStatusCode.OK));
        return result;
    }

    private static String formatMetaCacheTime(long eventTime, String timeZone) {
        if (eventTime < 0) {
            return "";
        }
        return TimeUtils.longToTimeStringWithTimeZone(eventTime, timeZone);
    }

    private static void partitionsForInternalCatalog(UserIdentity currentUserIdentity, CatalogIf catalog,
            DatabaseIf database, List<TableIf> tables, List<TRow> dataBatch, String timeZone, Long threadId) {
        for (TableIf table : tables) {
            if (!(table instanceof OlapTable)) {
                continue;
            }
            if (!Env.getCurrentEnv().getAccessManager().checkTblPriv(currentUserIdentity, catalog.getName(),
                    database.getFullName(), table.getName(), PrivPredicate.SHOW)) {
                continue;
            }

            OlapTable olapTable = (OlapTable) table;
            olapTable.readLock();
            try {
                Collection<Partition> allPartitions = olapTable.getAllPartitions();
                PartitionInfo partitionInfo = olapTable.getPartitionInfo();
                Joiner joiner = Joiner.on(", ");
                for (Partition partition : allPartitions) {
                    TRow trow = new TRow();
                    long partitionId = partition.getId();
                    trow.addToColumnValue(new TCell().setLongVal(partitionId)); // PARTITION_ID
                    trow.addToColumnValue(new TCell().setStringVal(catalog.getName())); // TABLE_CATALOG
                    trow.addToColumnValue(new TCell().setStringVal(database.getFullName())); // TABLE_SCHEMA
                    trow.addToColumnValue(new TCell().setStringVal(table.getName())); // TABLE_NAME
                    trow.addToColumnValue(new TCell().setStringVal(partition.getName())); // PARTITION_NAME
                    trow.addToColumnValue(new TCell().setStringVal("NULL")); // SUBPARTITION_NAME (always null)

                    trow.addToColumnValue(new TCell().setIntVal(0)); // PARTITION_ORDINAL_POSITION (not available)
                    trow.addToColumnValue(new TCell().setIntVal(0)); // SUBPARTITION_ORDINAL_POSITION (not available)
                    trow.addToColumnValue(new TCell().setStringVal(
                            partitionInfo.getType().toString())); // PARTITION_METHOD
                    trow.addToColumnValue(new TCell().setStringVal("NULL")); // SUBPARTITION_METHOD(always null)
                    PartitionItem item = partitionInfo.getItem(partitionId);
                    if ((partitionInfo.getType() == PartitionType.UNPARTITIONED) || (item == null)) {
                        trow.addToColumnValue(new TCell().setStringVal("NULL")); // if unpartitioned, its null
                        trow.addToColumnValue(
                                new TCell().setStringVal("NULL")); // SUBPARTITION_EXPRESSION (always null)
                        trow.addToColumnValue(new TCell().setStringVal("NULL")); // PARITION DESC, its null
                    } else {
                        trow.addToColumnValue(new TCell().setStringVal(
                                partitionInfo
                                        .getDisplayPartitionColumns().toString())); // PARTITION_EXPRESSION
                        trow.addToColumnValue(
                                new TCell().setStringVal("NULL")); // SUBPARTITION_EXPRESSION (always null)
                        trow.addToColumnValue(new TCell().setStringVal(
                                item.getItemsSql())); // PARITION DESC
                    }
                    trow.addToColumnValue(new TCell().setLongVal(partition.getRowCount())); // TABLE_ROWS (PARTITION)
                    trow.addToColumnValue(new TCell().setLongVal(partition.getAvgRowLength())); // AVG_ROW_LENGTH
                    trow.addToColumnValue(new TCell().setLongVal(partition.getDataLength())); // DATA_LENGTH
                    trow.addToColumnValue(new TCell().setIntVal(0)); // MAX_DATA_LENGTH (not available)
                    trow.addToColumnValue(new TCell().setIntVal(0)); // INDEX_LENGTH (not available)
                    trow.addToColumnValue(new TCell().setIntVal(0)); // DATA_FREE (not available)
                    trow.addToColumnValue(new TCell().setStringVal("NULL")); // CREATE_TIME (not available)
                    // UPDATE_TIME
                    trow.addToColumnValue(new TCell().setStringVal(
                            TimeUtils.longToTimeStringWithTimeZone(partition.getVisibleVersionTime(), timeZone)));
                    trow.addToColumnValue(new TCell().setStringVal("NULL")); // CHECK_TIME (not available)
                    trow.addToColumnValue(new TCell().setIntVal(0)); // CHECKSUM (not available)
                    trow.addToColumnValue(new TCell().setStringVal("")); // PARTITION_COMMENT (not available)
                    trow.addToColumnValue(new TCell().setStringVal("")); // NODEGROUP (not available)
                    trow.addToColumnValue(new TCell().setStringVal("")); // TABLESPACE_NAME (not available)

                    Pair<Long, Long> displayDataSize = DataSizeDisplayUtil.getDisplayDataSize(partition);
                    long localDataSize = displayDataSize.first;
                    long remoteDataSize = displayDataSize.second;
                    Pair<Double, String> sizePair = DebugUtil.getByteUint(localDataSize);
                    String readableDateSize = DebugUtil.DECIMAL_FORMAT_SCALE_3.format(sizePair.first) + " "
                            + sizePair.second;
                    trow.addToColumnValue(new TCell().setStringVal(readableDateSize));  // LOCAL_DATA_SIZE
                    sizePair = DebugUtil.getByteUint(remoteDataSize);
                    readableDateSize = DebugUtil.DECIMAL_FORMAT_SCALE_3.format(sizePair.first) + " "
                            + sizePair.second;
                    trow.addToColumnValue(new TCell().setStringVal(readableDateSize)); // REMOTE_DATA_SIZE
                    trow.addToColumnValue(new TCell().setStringVal(partition.getState().toString())); // STATE
                    String replicaAllocation = getPartitionsReplicaAllocationDisplay(
                            PartitionsProcDir.getReplicaAllocationDisplay(partitionInfo.getReplicaAllocation(
                                    partitionId).toCreateStmt()));
                    trow.addToColumnValue(new TCell().setStringVal(replicaAllocation)); // REPLICA_ALLOCATION
                    trow.addToColumnValue(new TCell().setIntVal(partitionInfo.getReplicaAllocation(partitionId)
                            .getTotalReplicaNum())); // REPLICA_NUM
                    trow.addToColumnValue(new TCell().setStringVal(partitionInfo
                            .getStoragePolicy(partitionId))); // STORAGE_POLICY
                    DataProperty dataProperty = partitionInfo.getDataProperty(partitionId);
                    String storageMedium = PartitionsProcDir
                            .getStorageMediumDisplay(dataProperty.getStorageMedium().name());
                    trow.addToColumnValue(new TCell().setStringVal(storageMedium)); // STORAGE_MEDIUM
                    trow.addToColumnValue(new TCell().setStringVal(TimeUtils.longToTimeString(dataProperty
                            .getCooldownTimeMs()))); // COOLDOWN_TIME_MS
                    trow.addToColumnValue(new TCell().setStringVal(TimeUtils.longToTimeString(partition
                            .getLastCheckTime()))); // LAST_CONSISTENCY_CHECK_TIME
                    trow.addToColumnValue(new TCell().setIntVal(partition.getDistributionInfo()
                            .getBucketNum())); // BUCKET_NUM
                    trow.addToColumnValue(new TCell().setLongVal(partition.getCommittedVersion())); // COMMITTED_VERSION
                    ConnectContext ctx =
                            ExecuteEnv.getInstance().getScheduler().getContext(threadId.intValue());
                    boolean useCachedVisibleVersion = ctx != null
                            && ctx.getSessionVariable().getCloudPartitionsTableUseCachedVisibleVersion();
                    if (useCachedVisibleVersion) {
                        trow.addToColumnValue(
                                new TCell().setLongVal(partition.getCachedVisibleVersion())); // VISIBLE_VERSION
                    } else {
                        trow.addToColumnValue(new TCell().setLongVal(partition.getVisibleVersion())); // VISIBLE_VERSION
                    }
                    if (partitionInfo.getType() == PartitionType.RANGE
                            || partitionInfo.getType() == PartitionType.LIST) {
                        List<Column> partitionColumns = partitionInfo.getPartitionColumns();
                        List<String> colNames = new ArrayList<>();
                        for (Column column : partitionColumns) {
                            colNames.add(column.getName());
                        }
                        String colNamesStr = joiner.join(colNames);
                        trow.addToColumnValue(new TCell().setStringVal(colNamesStr));  // PARTITION_KEY
                        trow.addToColumnValue(new TCell().setStringVal(partitionInfo
                                .getPartitionRangeString(partitionId))); // RANGE
                    } else {
                        trow.addToColumnValue(new TCell().setStringVal(""));  // PARTITION_KEY
                        trow.addToColumnValue(new TCell().setStringVal("")); // RANGE
                    }
                    DistributionInfo distributionInfo = partition.getDistributionInfo();
                    if (distributionInfo.getType() == DistributionInfoType.HASH) {
                        HashDistributionInfo hashDistributionInfo = (HashDistributionInfo) distributionInfo;
                        List<Column> distributionColumns = hashDistributionInfo.getDistributionColumns();
                        StringBuilder sb = new StringBuilder();
                        for (int i = 0; i < distributionColumns.size(); i++) {
                            if (i != 0) {
                                sb.append(", ");
                            }
                            sb.append(distributionColumns.get(i).getName());
                        }
                        trow.addToColumnValue(new TCell().setStringVal(sb.toString())); // DISTRIBUTION
                    } else {
                        trow.addToColumnValue(new TCell().setStringVal("RANDOM")); // DISTRIBUTION
                    }
                    dataBatch.add(trow);
                }
            } finally {
                olapTable.readUnlock();
            }
        } // for table
    }

    private static String getPartitionsReplicaAllocationDisplay(String replicaAllocation) {
        return FeConstants.null_string.equals(replicaAllocation) ? "NULL" : replicaAllocation;
    }

    private static void partitionsForExternalCatalog(UserIdentity currentUserIdentity,
            CatalogIf catalog, DatabaseIf database, List<TableIf> tables, List<TRow> dataBatch, String timeZone) {
        for (TableIf table : tables) {
            if (!Env.getCurrentEnv().getAccessManager().checkTblPriv(currentUserIdentity, catalog.getName(),
                    database.getFullName(), table.getName(), PrivPredicate.SHOW)) {
                continue;
            }
            // TODO
        } // for table
    }

    private static TFetchSchemaTableDataResult partitionsMetadataResult(TSchemaTableRequestParams params) {
        if (!params.isSetCurrentUserIdent()) {
            return errorResult("current user ident is not set.");
        }

        if (!params.isSetDbId()) {
            return errorResult("current db id is not set.");
        }

        if (!params.isSetCatalog()) {
            return errorResult("current catalog is not set.");
        }

        String timezone = VariableMgr.getDefaultSessionVariable().getTimeZone();
        if (params.isSetTimeZone()) {
            timezone = params.getTimeZone();
        }

        TUserIdentity tcurrentUserIdentity = params.getCurrentUserIdent();
        UserIdentity currentUserIdentity = UserIdentity.fromThrift(tcurrentUserIdentity);
        TFetchSchemaTableDataResult result = new TFetchSchemaTableDataResult();
        Long dbId = params.getDbId();
        String clg = params.getCatalog();
        Long threadId = params.getThreadId();
        List<TRow> dataBatch = Lists.newArrayList();
        CatalogIf catalog = Env.getCurrentEnv().getCatalogMgr().getCatalog(clg);
        if (catalog == null) {
            // catalog is NULL let return empty to BE
            result.setDataBatch(dataBatch);
            result.setStatus(new TStatus(TStatusCode.OK));
            return result;
        }
        DatabaseIf database = catalog.getDbNullable(dbId);
        if (database == null) {
            // BE gets the database id list from FE and then invokes this interface
            // per database. there is a chance that in between database can be dropped.
            // so need to handle database not exist case and return ok so that BE continue
            // the
            // loop with next database.
            result.setDataBatch(dataBatch);
            result.setStatus(new TStatus(TStatusCode.OK));
            return result;
        }
        List<TableIf> tables = database.getTables();
        if (catalog instanceof InternalCatalog) {
            // only olap tables
            partitionsForInternalCatalog(currentUserIdentity, catalog, database, tables, dataBatch, timezone, threadId);
        } else if (catalog instanceof ExternalCatalog) {
            partitionsForExternalCatalog(currentUserIdentity, catalog, database, tables, dataBatch, timezone);
        }
        result.setDataBatch(dataBatch);
        result.setStatus(new TStatus(TStatusCode.OK));
        return result;
    }

    private static TFetchSchemaTableDataResult partitionValuesMetadataResult(TMetadataTableRequestParams params) {
        if (!params.isSetPartitionValuesMetadataParams()) {
            return errorResult("partition values metadata params is not set.");
        }

        TPartitionValuesMetadataParams metaParams = params.getPartitionValuesMetadataParams();
        String ctlName = metaParams.getCatalog();
        String dbName = metaParams.getDatabase();
        String tblName = metaParams.getTable();
        List<TRow> dataBatch;
        try {
            TableIf table = PartitionValuesTableValuedFunction.analyzeAndGetTable(ctlName, dbName, tblName, false);
            TableType tableType = table.getType();
            switch (tableType) {
                case PLUGIN_EXTERNAL_TABLE:
                    dataBatch = partitionValuesMetadataResultForPluginTable((PluginDrivenExternalTable) table,
                            params.getColumnsName());
                    break;
                default:
                    return errorResult("not support table type " + tableType.name());
            }
            TFetchSchemaTableDataResult result = new TFetchSchemaTableDataResult();
            result.setDataBatch(dataBatch);
            result.setStatus(new TStatus(TStatusCode.OK));
            return result;
        } catch (Throwable t) {
            LOG.warn("error when get partition values metadata. {}.{}.{}", ctlName, dbName, tblName, t);
            return errorResult("error when get partition values metadata: " + Util.getRootCauseMessage(t));
        }
    }

    // A flipped hms table (and paimon/iceberg) is a PluginDrivenExternalTable, not an HMSExternalTable; the
    // partition values come from the connector's listPartitions via the generic SPI, then feed the same row
    // builder as the HMS path (identical typed-TCell rendering, including the canonical NULL partition name -> NULL).
    private static List<TRow> partitionValuesMetadataResultForPluginTable(PluginDrivenExternalTable tbl,
            List<String> colNames) throws AnalysisException {
        Optional<MvccSnapshot> snapshot = MvccUtil.getSnapshotFromContext(tbl);
        Map<String, List<String>> valuesMap = tbl.getNameToPartitionValues(snapshot);
        return partitionValuesRows(tbl.getPartitionColumns(snapshot), colNames, valuesMap, tbl.getName());
    }

    private static List<TRow> partitionValuesRows(List<Column> partitionCols, List<String> colNames,
            Map<String, List<String>> valuesMap, String tableName) throws AnalysisException {
        List<Integer> colIdxs = Lists.newArrayList();
        List<Type> types = Lists.newArrayList();
        for (String colName : colNames) {
            for (int i = 0; i < partitionCols.size(); ++i) {
                if (partitionCols.get(i).getName().equalsIgnoreCase(colName)) {
                    colIdxs.add(i);
                    types.add(partitionCols.get(i).getType());
                }
            }
        }
        if (colIdxs.size() != colNames.size()) {
            throw new AnalysisException(
                    "column " + colNames + " does not match partition columns of table " + tableName);
        }

        List<TRow> dataBatch = Lists.newArrayList();
        for (Map.Entry<String, List<String>> entry : valuesMap.entrySet()) {
            TRow trow = new TRow();
            List<String> values = entry.getValue();
            if (values.size() != partitionCols.size()) {
                continue;
            }

            for (int i = 0; i < colIdxs.size(); ++i) {
                int idx = colIdxs.get(i);
                String partitionValue = values.get(idx);
                if (partitionValue == null || partitionValue.equals(ConnectorPartitionValues.NULL_PARTITION_NAME)) {
                    trow.addToColumnValue(new TCell().setIsNull(true));
                } else {
                    Type type = types.get(i);
                    switch (type.getPrimitiveType()) {
                        case BOOLEAN:
                            trow.addToColumnValue(new TCell().setBoolVal(Boolean.valueOf(partitionValue)));
                            break;
                        case TINYINT:
                        case SMALLINT:
                        case INT:
                            trow.addToColumnValue(new TCell().setIntVal(Integer.valueOf(partitionValue)));
                            break;
                        case BIGINT:
                            trow.addToColumnValue(new TCell().setLongVal(Long.valueOf(partitionValue)));
                            break;
                        case FLOAT:
                            trow.addToColumnValue(new TCell().setDoubleVal(Float.valueOf(partitionValue)));
                            break;
                        case DOUBLE:
                            trow.addToColumnValue(new TCell().setDoubleVal(Double.valueOf(partitionValue)));
                            break;
                        case VARCHAR:
                        case CHAR:
                        case STRING:
                            trow.addToColumnValue(new TCell().setStringVal(partitionValue));
                            break;
                        case DATE:
                        case DATEV2:
                            trow.addToColumnValue(
                                    new TCell().setLongVal(TimeUtils.convertStringToDateV2(partitionValue)));
                            break;
                        case DATETIME:
                        case DATETIMEV2:
                            trow.addToColumnValue(
                                    new TCell().setLongVal(TimeUtils.convertStringToDateTimeV2(partitionValue,
                                            ((ScalarType) type).getScalarScale())));
                            break;
                        default:
                            throw new AnalysisException(
                                    "Unsupported partition column type for $partitions sys table " + type);
                    }
                }
            }
            dataBatch.add(trow);
        }
        return dataBatch;
    }

    private static boolean requestsStreamMonitoringColumns(List<String> columnsName) {
        if (columnsName == null) {
            return false;
        }
        for (String col : columnsName) {
            if ("pending_age_seconds".equalsIgnoreCase(col)
                    || "can_resume".equalsIgnoreCase(col)
                    || "unresumable_reason".equalsIgnoreCase(col)) {
                return true;
            }
        }
        return false;
    }

    private static TFetchSchemaTableDataResult streamMetadataResult(TSchemaTableRequestParams params) {
        TFetchSchemaTableDataResult result = new TFetchSchemaTableDataResult();
        List<TRow> dataBatch = Lists.newArrayList();
        Env.getCurrentEnv().getTableStreamManager().fillTableStreamValuesMetadataResult(dataBatch);
        result.setDataBatch(dataBatch);
        result.setStatus(new TStatus(TStatusCode.OK));
        return result;
    }

    private static TFetchSchemaTableDataResult streamConsumptionMetadataResult(TSchemaTableRequestParams params) {
        TFetchSchemaTableDataResult result = new TFetchSchemaTableDataResult();
        List<TRow> dataBatch = Lists.newArrayList();
        // Decode the planner predicates carried back by BE. Conversion failures only disable FE pruning.
        List<Expression> parsedConjuncts = Collections.emptyList();
        if (params.isSetFrontendConjuncts()) {
            try {
                parsedConjuncts = FrontendConjunctsUtils.convertToExpression(params.getFrontendConjuncts());
            } catch (RuntimeException e) {
                LOG.warn("Failed to convert frontend conjuncts for table_stream_consumption; skip FE pruning", e);
            }
        }
        List<Expression> conjuncts = parsedConjuncts;
        // Older BE scanners omit columns_name and require the original seven columns;
        // requests projecting only legacy columns also skip monitoring diagnostics.
        boolean includeMonitoringColumns = params.isSetColumnsName()
                && requestsStreamMonitoringColumns(params.getColumnsName());
        try {
            // Keep unfiltered scans on the direct path without allocating a selector or partition snapshots.
            if (conjuncts.isEmpty()) {
                if (includeMonitoringColumns) {
                    Env.getCurrentEnv().getTableStreamManager()
                            .fillStreamConsumptionValuesMetadataResult(dataBatch, null, true);
                } else {
                    Env.getCurrentEnv().getTableStreamManager().fillStreamConsumptionValuesMetadataResult(dataBatch);
                }
                result.setDataBatch(dataBatch);
                result.setStatus(new TStatus(TStatusCode.OK));
                return result;
            }
            // Split predicates by the earliest metadata level that has every referenced column.
            // Stream-only predicates run once per stream; predicates using UNIT run once per partition.
            List<Expression> streamConjuncts = Lists.newArrayList();
            List<Expression> unitConjuncts = Lists.newArrayList();
            for (Expression conjunct : conjuncts) {
                Set<String> referencedColumns = new HashSet<>();
                for (UnboundSlot slot : conjunct.<UnboundSlot>collectToList(UnboundSlot.class::isInstance)) {
                    List<String> nameParts = slot.getNameParts();
                    if (!nameParts.isEmpty()) {
                        referencedColumns.add(nameParts.get(nameParts.size() - 1).toUpperCase(Locale.ROOT));
                    }
                }
                // containsAll allows any subset, but rejects predicates that need unavailable columns.
                if (STREAM_CONSUMPTION_STREAM_COLUMNS.containsAll(referencedColumns)) {
                    streamConjuncts.add(conjunct);
                } else if (referencedColumns.contains("UNIT")
                        && STREAM_CONSUMPTION_SELECTOR_COLUMNS.containsAll(referencedColumns)) {
                    unitConjuncts.add(conjunct);
                }
            }
            // Bind each candidate's metadata values in the selector; unsupported predicates remain for BE filtering.
            TableStreamManager.StreamConsumptionSelector selector = new TableStreamManager.StreamConsumptionSelector() {
                @Override
                public boolean test(String dbName, String streamName, long streamId, String unit) {
                    List<Expression> currentConjuncts = unit == null ? streamConjuncts : unitConjuncts;
                    if (currentConjuncts.isEmpty()) {
                        return true;
                    }
                    TreeMap<String, Object> values = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
                    values.put("DB_NAME", dbName);
                    values.put("STREAM_NAME", streamName);
                    values.put("STREAM_ID", streamId);
                    if (unit != null) {
                        values.put("UNIT", unit);
                    }
                    return !FrontendConjunctsUtils.isFiltered(currentConjuncts, values);
                }

                @Override
                public boolean hasUnitFilter() {
                    return !unitConjuncts.isEmpty();
                }
            };
            if (includeMonitoringColumns) {
                Env.getCurrentEnv().getTableStreamManager().fillStreamConsumptionValuesMetadataResult(
                        dataBatch, selector, true);
            } else {
                Env.getCurrentEnv().getTableStreamManager().fillStreamConsumptionValuesMetadataResult(
                        dataBatch, selector);
            }
        } catch (UserException e) {
            return errorResult(e.getMessage());
        }
        result.setDataBatch(dataBatch);
        result.setStatus(new TStatus(TStatusCode.OK));
        return result;
    }

    private static TFetchSchemaTableDataResult tsoStatusMetadataResult(boolean includeCommittedTso) {
        if (!Config.enable_feature_changelog) {
            return errorResult("TSO feature is disabled, please check enable_feature_changelog");
        }

        TSOService.TSOStatusSnapshot statusSnapshot = Env.getCurrentEnv().getTSOService().getStatusSnapshot();
        if (!statusSnapshot.isInitialized()) {
            return errorResult("TSO timestamp is not calibrated, please check");
        }

        long currentTso = statusSnapshot.getCurrentTso();
        TRow row = new TRow();
        row.addToColumnValue(new TCell().setLongVal(statusSnapshot.getWindowEndPhysicalTimeMs()));
        row.addToColumnValue(new TCell().setLongVal(currentTso));
        row.addToColumnValue(new TCell().setLongVal(TSOTimestamp.extractPhysicalTime(currentTso)));
        row.addToColumnValue(new TCell().setLongVal(TSOTimestamp.extractLogicalCounter(currentTso)));
        // Older BE scanners omit columns_name and require exactly the original four columns.
        if (includeCommittedTso) {
            long committedTso = statusSnapshot.getCommittedTso();
            row.addToColumnValue(committedTso == 0 ? new TCell().setIsNull(true)
                    : new TCell().setLongVal(committedTso));
            row.addToColumnValue(committedTso == 0 ? new TCell().setIsNull(true)
                    : new TCell().setLongVal(TSOTimestamp.extractPhysicalTime(committedTso)));
        }

        TFetchSchemaTableDataResult result = new TFetchSchemaTableDataResult();
        result.setDataBatch(Lists.newArrayList(row));
        result.setStatus(new TStatus(TStatusCode.OK));
        return result;
    }
}
