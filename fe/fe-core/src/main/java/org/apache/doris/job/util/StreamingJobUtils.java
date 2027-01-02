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

package org.apache.doris.job.util;

import org.apache.doris.analysis.UserIdentity;
import org.apache.doris.catalog.Database;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.KeysType;
import org.apache.doris.catalog.Table;
import org.apache.doris.catalog.info.TableNameInfo;
import org.apache.doris.cloud.system.CloudSystemInfoService;
import org.apache.doris.common.Config;
import org.apache.doris.common.DdlException;
import org.apache.doris.common.FeConstants;
import org.apache.doris.common.util.SmallFileMgr.SmallFile;
import org.apache.doris.datasource.InternalCatalog;
import org.apache.doris.job.cdc.CdcColumn;
import org.apache.doris.job.cdc.CdcTableSchema;
import org.apache.doris.job.cdc.DataSourceConfigKeys;
import org.apache.doris.job.cdc.request.AlterTableRequest;
import org.apache.doris.job.cdc.request.GetTableSchemasRequest;
import org.apache.doris.job.cdc.split.SnapshotSplit;
import org.apache.doris.job.common.DataSourceType;
import org.apache.doris.job.exception.JobException;
import org.apache.doris.job.extensions.insert.streaming.StreamingInsertJob;
import org.apache.doris.job.extensions.insert.streaming.StreamingJdbcUrlNormalizer;
import org.apache.doris.nereids.trees.plans.commands.AlterTableCommand;
import org.apache.doris.nereids.trees.plans.commands.CreateTableCommand;
import org.apache.doris.nereids.trees.plans.commands.info.AddColumnOp;
import org.apache.doris.nereids.trees.plans.commands.info.ColumnDefinition;
import org.apache.doris.nereids.trees.plans.commands.info.CreateTableInfo;
import org.apache.doris.nereids.trees.plans.commands.info.DistributionDescriptor;
import org.apache.doris.nereids.trees.plans.commands.info.DropColumnOp;
import org.apache.doris.nereids.trees.plans.commands.info.PartitionTableInfo;
import org.apache.doris.nereids.types.DataType;
import org.apache.doris.qe.AutoCloseConnectContext;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.qe.QueryState;
import org.apache.doris.qe.SessionVariable;
import org.apache.doris.qe.SqlModeHelper;
import org.apache.doris.qe.StmtExecutor;
import org.apache.doris.statistics.repository.ResultRow;
import org.apache.doris.statistics.util.StatisticsUtil;
import org.apache.doris.system.Backend;
import org.apache.doris.system.BeSelectionPolicy;
import org.apache.doris.system.SystemInfoService;
import org.apache.doris.thrift.TUniqueId;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.common.base.Preconditions;
import com.google.common.base.Strings;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import lombok.extern.log4j.Log4j2;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.text.StringSubstitutor;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.stream.Collectors;

@Log4j2
public class StreamingJobUtils {
    public static ColumnDefinition toCdcColumnDefinition(CdcColumn column) {
        DataType type = parseCdcColumnType(column);
        return new ColumnDefinition(column.getName(), type, column.isNullable(),
                column.getComment() == null ? "" : column.getComment());
    }

    static DataType parseCdcColumnType(CdcColumn column) {
        if (column == null || Strings.isNullOrEmpty(column.getName())
                || Strings.isNullOrEmpty(column.getDorisType())) {
            throw new IllegalArgumentException("Missing CDC column name or Doris type");
        }
        try {
            // Match normal DDL type conversion before validating precision and nested element types.
            DataType type = DataType.convertFromString(column.getDorisType()).conversion();
            type.validateDataType();
            return type;
        } catch (Exception e) {
            throw new IllegalArgumentException("Invalid CDC type for column " + column.getName()
                    + ": " + column.getSourceType() + " -> " + column.getDorisType(), e);
        }
    }

    public static AlterTableCommand toCdcAlterTableCommand(String targetDb, AlterTableRequest request) {
        if (request == null || Strings.isNullOrEmpty(request.getTableName()) || request.getOperation() == null) {
            throw new IllegalArgumentException("Missing CDC table name or operation");
        }
        TableNameInfo table = new TableNameInfo(targetDb, request.getTableName());
        switch (request.getOperation()) {
            case ADD:
                return new AlterTableCommand(table, Collections.singletonList(
                        new AddColumnOp(toCdcColumnDefinition(request.getColumn()), null, null, null)));
            case DROP:
                if (Strings.isNullOrEmpty(request.getColumnName())) {
                    throw new IllegalArgumentException("DROP requires columnName");
                }
                return new AlterTableCommand(table, Collections.singletonList(
                        new DropColumnOp(request.getColumnName(), null, null)));
            default:
                throw new IllegalArgumentException("Unsupported CDC operation: " + request.getOperation());
        }
    }

    public static final String INTERNAL_STREAMING_JOB_META_TABLE_NAME = "streaming_job_meta";
    public static final String FULL_QUALIFIED_META_TBL_NAME = InternalCatalog.INTERNAL_CATALOG_NAME
            + "." + FeConstants.INTERNAL_DB_NAME + "." + INTERNAL_STREAMING_JOB_META_TABLE_NAME;
    private static final String CREATE_META_TABLE = "CREATE TABLE IF NOT EXISTS %s(\n"
            + "id         int,\n"
            + "job_id     bigint,\n"
            + "table_name string,\n"
            + "chunk_list json\n"
            + ")\n"
            + "UNIQUE KEY(id, job_id)\n"
            + "DISTRIBUTED BY HASH(job_id)\n"
            + "BUCKETS 2\n"
            + "PROPERTIES ('replication_num' = '1')"; // todo: modify replication num like statistic sys tbl
    private static final String BATCH_INSERT_INTO_META_TABLE_TEMPLATE =
            "INSERT INTO " + FULL_QUALIFIED_META_TBL_NAME + " values";

    private static final String INSERT_INTO_META_TABLE_TEMPLATE =
            "('${id}', '${job_id}', '${table_name}', '${chunk_list}')";

    private static final String SELECT_SPLITS_TABLE_TEMPLATE =
            "SELECT table_name, chunk_list FROM " + FULL_QUALIFIED_META_TBL_NAME + " WHERE job_id='%s' ORDER BY id ASC";

    private static final String SELECT_TABLE_ID_TEMPLATE =
            "SELECT id FROM " + FULL_QUALIFIED_META_TBL_NAME + " WHERE job_id='%s' AND table_name='%s'";

    private static final String SELECT_MAX_ID_TEMPLATE =
            "SELECT IFNULL(MAX(id), 0) FROM " + FULL_QUALIFIED_META_TBL_NAME + " WHERE job_id='%s'";

    private static final String DELETE_JOB_META_TEMPLATE =
            "DELETE FROM " + FULL_QUALIFIED_META_TBL_NAME + " WHERE job_id='%s'";

    private static final ObjectMapper objectMapper = new ObjectMapper();

    private static int lastSelectedBackendIndex = 0;

    public static void createMetaTableIfNotExist() throws Exception {
        Optional<Database> optionalDatabase =
                Env.getCurrentEnv().getInternalCatalog()
                        .getDb(FeConstants.INTERNAL_DB_NAME);
        if (!optionalDatabase.isPresent()) {
            // should not happen
            throw new JobException("Internal database does not exist");
        }
        Database database = optionalDatabase.get();
        Table t = database.getTableNullable(INTERNAL_STREAMING_JOB_META_TABLE_NAME);
        if (t == null) {
            execute(String.format(CREATE_META_TABLE, FULL_QUALIFIED_META_TBL_NAME));
            // double check
            t = database.getTableNullable(INTERNAL_STREAMING_JOB_META_TABLE_NAME);
            if (t == null) {
                throw new JobException(String.format("Table %s doesn't exist", FULL_QUALIFIED_META_TBL_NAME));
            }
        }
    }

    public static Map<String, List<SnapshotSplit>> restoreSplitsToJob(Long jobId) throws JobException {
        // Meta table is lazy-created on first upsert; skip the internal SQL when absent.
        Optional<Database> optionalDatabase =
                Env.getCurrentEnv().getInternalCatalog().getDb(FeConstants.INTERNAL_DB_NAME);
        if (!optionalDatabase.isPresent()
                || optionalDatabase.get().getTableNullable(INTERNAL_STREAMING_JOB_META_TABLE_NAME) == null) {
            return new LinkedHashMap<>();
        }
        List<ResultRow> resultRows;
        String sql = String.format(SELECT_SPLITS_TABLE_TEMPLATE, jobId);
        try (AutoCloseConnectContext context
                = new AutoCloseConnectContext(buildConnectContext())) {
            StmtExecutor stmtExecutor = new StmtExecutor(context.connectContext, sql);
            resultRows = stmtExecutor.executeInternalQuery();
        }

        Map<String, List<SnapshotSplit>> tableSplits = new LinkedHashMap<>();
        try {
            for (ResultRow row : resultRows) {
                String tableName = row.get(0);
                String chunkListStr = row.get(1);
                List<SnapshotSplit> splits =
                        new ArrayList<>(Arrays.asList(objectMapper.readValue(chunkListStr, SnapshotSplit[].class)));
                tableSplits.put(tableName, splits);
            }
        } catch (IOException ex) {
            log.warn("Failed to deserialize snapshot splits from job {} meta table: {}", jobId, ex.getMessage());
            throw new JobException(ex);
        }
        return tableSplits;
    }

    public static void deleteJobMeta(Long jobId) {
        String sql = String.format(DELETE_JOB_META_TEMPLATE, jobId);
        try {
            execute(sql);
        } catch (Exception e) {
            log.info("Failed to delete job meta for job id {}: {}",
                    jobId, e.getMessage(), e);
        }
    }

    /**
     * UPSERT a single table's chunk_list. id is reused if the table already has a row,
     * otherwise allocated as MAX(id)+1. Relies on UNIQUE KEY (id, job_id) for in-place override.
     */
    public static void upsertChunkList(Long jobId, String tableName, List<SnapshotSplit> chunks) throws Exception {
        createMetaTableIfNotExist();
        Integer id = querySingleTableId(jobId, tableName);
        if (id == null) {
            id = queryNextAvailableId(jobId);
        }
        Map<String, String> params = new HashMap<>();
        params.put("id", String.valueOf(id));
        params.put("job_id", String.valueOf(jobId));
        params.put("table_name", StatisticsUtil.escapeSQL(tableName));
        params.put("chunk_list", StatisticsUtil.escapeSQL(objectMapper.writeValueAsString(chunks)));
        StringSubstitutor sub = new StringSubstitutor(params);
        sub.setDisableSubstitutionInValues(true);
        String sql = sub.replace(INSERT_INTO_META_TABLE_TEMPLATE);
        batchInsert(Collections.singletonList(sql));
    }

    /** Returns id of the row matching (jobId, tableName), or null if no such row exists. */
    private static Integer querySingleTableId(Long jobId, String tableName) throws JobException {
        String sql = String.format(SELECT_TABLE_ID_TEMPLATE, jobId, StatisticsUtil.escapeSQL(tableName));
        try (AutoCloseConnectContext ctx = new AutoCloseConnectContext(buildConnectContext())) {
            StmtExecutor stmtExecutor = new StmtExecutor(ctx.connectContext, sql);
            List<ResultRow> rows = stmtExecutor.executeInternalQuery();
            if (rows == null || rows.isEmpty()) {
                return null;
            }
            return Integer.parseInt(rows.get(0).get(0));
        } catch (Exception e) {
            throw new JobException("query table id failed: " + e.getMessage());
        }
    }

    /** Returns MAX(id) + 1 for this job, or 1 if no rows yet. */
    private static int queryNextAvailableId(Long jobId) throws JobException {
        String sql = String.format(SELECT_MAX_ID_TEMPLATE, jobId);
        try (AutoCloseConnectContext ctx = new AutoCloseConnectContext(buildConnectContext())) {
            StmtExecutor stmtExecutor = new StmtExecutor(ctx.connectContext, sql);
            List<ResultRow> rows = stmtExecutor.executeInternalQuery();
            int max = (rows == null || rows.isEmpty()) ? 0 : Integer.parseInt(rows.get(0).get(0));
            return max + 1;
        } catch (Exception e) {
            throw new JobException("query next available id failed: " + e.getMessage());
        }
    }

    private static void batchInsert(List<String> values) throws Exception {
        if (values.isEmpty()) {
            return;
        }
        StringBuilder insertSQL = new StringBuilder(BATCH_INSERT_INTO_META_TABLE_TEMPLATE);
        for (int i = 0; i < values.size(); i++) {
            insertSQL.append(values.get(i));
            if (i + 1 != values.size()) {
                insertSQL.append(",");
            } else {
                insertSQL.append(";");
            }
        }
        execute(insertSQL.toString());
    }

    private static void execute(String sql) throws Exception {
        try (AutoCloseConnectContext context
                = new AutoCloseConnectContext(buildConnectContext())) {
            StmtExecutor stmtExecutor = new StmtExecutor(context.connectContext, sql);
            stmtExecutor.execute();
            QueryState state = context.connectContext.getState();
            if (state.getStateType() == QueryState.MysqlStateType.ERR) {
                throw new JobException(state.getErrorMessage());
            }
        }
    }

    private static ConnectContext buildConnectContext() {
        ConnectContext ctx = new ConnectContext();
        ctx.setEnv(Env.getCurrentEnv());
        ctx.setCurrentUserIdentity(UserIdentity.ADMIN);
        // escapeSQL doubles backslashes, so internal statements must parse backslash escapes.
        SessionVariable session = ctx.getSessionVariable();
        session.setSqlMode(session.getSqlMode() & ~SqlModeHelper.MODE_NO_BACKSLASH_ESCAPES);
        ctx.getState().reset();
        ctx.getState().setInternal(true);
        ctx.getState().setNereids(true);
        UUID uuid = UUID.randomUUID();
        TUniqueId queryId = new TUniqueId(uuid.getMostSignificantBits(), uuid.getLeastSignificantBits());
        ctx.setQueryId(queryId);
        return ctx;
    }

    public static Backend selectBackend(String cloudCluster) throws JobException {
        return selectBackend(cloudCluster, -1);
    }

    // Prefer preferredBackendId if it is in the cluster's available BEs (also enforces cloud group).
    public static Backend selectBackend(String cloudCluster, long preferredBackendId) throws JobException {
        if (Config.isCloudMode() && StringUtils.isNotEmpty(cloudCluster)) {
            List<Backend> bes = ((CloudSystemInfoService) Env.getCurrentSystemInfo())
                    .getBackendsByClusterName(cloudCluster)
                    .stream()
                    .filter(Backend::isLoadAvailable)
                    .filter(backend -> !backend.isDecommissioned() && !backend.isDecommissioning())
                    .collect(Collectors.toList());
            if (bes.isEmpty()) {
                throw new JobException(SystemInfoService.NO_BACKEND_LOAD_AVAILABLE_MSG
                        + ", compute_group: " + cloudCluster);
            }
            if (preferredBackendId > 0) {
                for (Backend be : bes) {
                    if (be.getId() == preferredBackendId) {
                        return be;
                    }
                }
            }
            int idx = getLastSelectedBackendIndexAndUpdate();
            return bes.get(Math.floorMod(idx, bes.size()));
        }

        if (preferredBackendId > 0) {
            Backend bound = Env.getCurrentSystemInfo().getBackend(preferredBackendId);
            if (bound != null && bound.isLoadAvailable()) {
                return bound;
            }
        }
        BeSelectionPolicy policy = new BeSelectionPolicy.Builder()
                .setEnableRoundRobin(true).needLoadAvailable().build();
        policy.nextRoundRobinIndex = getLastSelectedBackendIndexAndUpdate();
        List<Long> backendIds = Env.getCurrentSystemInfo().selectBackendIdsByPolicy(policy, 1);
        if (backendIds.isEmpty()) {
            throw new JobException(SystemInfoService.NO_BACKEND_LOAD_AVAILABLE_MSG + ", policy: " + policy);
        }
        Backend backend = Env.getCurrentSystemInfo().getBackend(backendIds.get(0));
        if (backend == null) {
            throw new JobException(SystemInfoService.NO_BACKEND_LOAD_AVAILABLE_MSG + ", policy: " + policy);
        }
        return backend;
    }

    private static synchronized int getLastSelectedBackendIndexAndUpdate() {
        int index = lastSelectedBackendIndex;
        lastSelectedBackendIndex = (index >= Integer.MAX_VALUE - 1) ? 0 : index + 1;
        return index;
    }

    /** Converts certificate file names to {@code FILE:<id>:<md5>} references for CDC. */
    public static Map<String, String> convertCertFile(long dbId, Map<String, String> sourceProperties)
            throws JobException {
        Map<String, String> converted = new HashMap<>(sourceProperties);
        if (converted.containsKey(DataSourceConfigKeys.SSL_ROOTCERT)) {
            String reference = converted.get(DataSourceConfigKeys.SSL_ROOTCERT);
            if (!reference.startsWith("FILE:")) {
                throw new JobException("ssl root cert is not in expected format, "
                        + "should start with FILE:, got " + reference);
            }
            String fileName = reference.substring("FILE:".length());
            try {
                SmallFile file = Env.getCurrentEnv().getSmallFileMgr()
                        .getSmallFile(dbId, StreamingInsertJob.JOB_FILE_CATALOG, fileName, true);
                converted.put(DataSourceConfigKeys.SSL_ROOTCERT, "FILE:" + file.id + ":" + file.md5);
            } catch (DdlException e) {
                throw new JobException("ssl root cert file not found: " + reference, e);
            }
        }
        return converted;
    }

    /**
     * Generate CREATE TABLE commands for the Doris target tables.
     *
     * <p>Returns a {@link LinkedHashMap} whose key is the <b>source</b> (upstream) table name and
     * whose value is the corresponding {@link CreateTableCommand} that creates the Doris target
     * table (which may have a different name when {@code table.<src>.target_table} is configured),
     * or empty when the target table already exists. Callers must use the map key as the upstream
     * source table identifier for CDC monitoring.
     */
    public static LinkedHashMap<String, Optional<CreateTableCommand>> generateCreateTableCmds(String targetDb,
            List<CdcTableSchema> tables, Map<String, String> properties, Map<String, String> targetProperties)
            throws JobException {
        Database targetDatabase = Env.getCurrentEnv().getInternalCatalog().getDbNullable(targetDb);
        Preconditions.checkNotNull(targetDatabase, "target database %s does not exist", targetDb);
        LinkedHashMap<String, Optional<CreateTableCommand>> commands = new LinkedHashMap<>();
        Set<String> targets = new java.util.HashSet<>();
        for (CdcTableSchema table : tables) {
            String sourceTable = table.getTableName();
            List<String> primaryKeys = table.getPrimaryKeys();
            if (primaryKeys.isEmpty()) {
                throw new JobException("Source tables require primary keys: " + sourceTable);
            }
            String target = resolveTargetTableName(targetDb, properties, sourceTable);
            Set<String> excluded = parseExcludeColumns(properties, sourceTable);
            validateExcludeColumns(excluded, sourceTable,
                    table.getColumns().stream().map(CdcColumn::getName).collect(Collectors.toSet()), primaryKeys);
            if (targetDatabase.isTableExist(target) || !targets.add(target)) {
                commands.put(sourceTable, Optional.empty());
                continue;
            }
            List<CdcColumn> columns = new ArrayList<>(table.getColumns());
            columns.removeIf(c -> excluded.contains(c.getName()));
            columns.sort(Comparator.comparing((CdcColumn c) -> !primaryKeys.contains(c.getName()))
                    .thenComparing(c -> primaryKeys.indexOf(c.getName())));
            List<ColumnDefinition> definitions = new ArrayList<>();
            for (CdcColumn column : columns) {
                if (table.getMappingErrors().containsKey(column.getName())) {
                    throw new JobException("Unsupported source column " + sourceTable + "." + column.getName()
                            + ": " + table.getMappingErrors().get(column.getName()));
                }
                definitions.add(toCdcColumnDefinition(column));
            }
            DistributionDescriptor distribution = new DistributionDescriptor(true, true,
                    FeConstants.default_bucket_num, primaryKeys);
            CreateTableInfo info = new CreateTableInfo(true, false, false, InternalCatalog.INTERNAL_CATALOG_NAME,
                    targetDb, target, definitions, ImmutableList.of(), "olap", KeysType.UNIQUE_KEYS, primaryKeys, "",
                    PartitionTableInfo.EMPTY, distribution, ImmutableList.of(),
                    getTableCreateProperties(targetProperties), ImmutableMap.of(), ImmutableList.of());
            commands.put(sourceTable, Optional.of(new CreateTableCommand(Optional.empty(), info)));
        }
        if (commands.isEmpty()) {
            throw new JobException("No matching source tables found");
        }
        return commands;
    }

    public static String resolveTargetTableName(String targetDb, Map<String, String> properties, String sourceTable) {
        String target = properties.getOrDefault(DataSourceConfigKeys.TABLE + "." + sourceTable + "."
                + DataSourceConfigKeys.TABLE_TARGET_TABLE_SUFFIX, sourceTable).trim();
        return new TableNameInfo(targetDb, target).getTbl();
    }

    public static void validateAndCreateTables(String targetDb, DataSourceType sourceType,
            Map<String, String> properties, Map<String, String> targetProperties,
            List<String> updatedTables, List<String> addedTables, String jobId, String computeGroup) throws Exception {
        List<CdcTableSchema> schemas = getTableSchemas(sourceType, properties, jobId, false, true, computeGroup);
        Map<String, Optional<CreateTableCommand>> commands = generateCreateTableCmds(
                targetDb, schemas, properties, targetProperties);
        for (String table : updatedTables) {
            if (!commands.containsKey(table)) {
                throw new JobException("Source table does not exist: " + table);
            }
        }
        for (String table : addedTables) {
            Optional<CreateTableCommand> command = commands.get(table);
            if (command.isPresent()) {
                command.get().run(ConnectContext.get(), null);
            }
        }
    }

    public static Map<String, String> normalizeSourceTableProperties(Map<String, String> properties) {
        Map<String, String> normalized = new HashMap<>(properties);
        normalized.computeIfPresent(DataSourceConfigKeys.TABLE, (key, value) -> value.trim());
        for (String key : List.of(DataSourceConfigKeys.INCLUDE_TABLES, DataSourceConfigKeys.EXCLUDE_TABLES)) {
            normalized.computeIfPresent(key, (name, value) -> Arrays.stream(value.split(","))
                    .map(String::trim).filter(table -> !table.isEmpty()).collect(Collectors.joining(",")));
        }
        return normalized;
    }

    public static List<CdcTableSchema> getTableSchemas(DataSourceType sourceType, Map<String, String> properties,
            String jobId, boolean createJob, String computeGroup) throws JobException {
        return getTableSchemas(sourceType, properties, jobId, createJob, false, computeGroup);
    }

    private static List<CdcTableSchema> getTableSchemas(DataSourceType sourceType, Map<String, String> properties,
            String jobId, boolean createJob, boolean alterTables, String computeGroup) throws JobException {
        String database = properties.get(DataSourceConfigKeys.DATABASE);
        if (sourceType == DataSourceType.POSTGRES && StringUtils.isNotBlank(database)) {
            // PostgreSQL measures identifier length in UTF-8 bytes, not characters.
            int bytes = database.getBytes(StandardCharsets.UTF_8).length;
            int maxLength = Config.streaming_pg_max_identifier_length;
            if (bytes > maxLength) {
                throw new JobException("database name '" + database + "' is " + bytes
                        + " bytes, exceeding " + maxLength + "; PostgreSQL truncates it and the"
                        + " replication-slot lookup would fail.");
            }
        }
        Map<String, String> config = normalizeSourceTableProperties(properties);
        // Only an omitted include_tables may default to all source tables.
        if (config.containsKey(DataSourceConfigKeys.INCLUDE_TABLES)
                && StringUtils.isBlank(config.get(DataSourceConfigKeys.INCLUDE_TABLES))) {
            throw new JobException("include_tables cannot be empty");
        }
        config.put(DataSourceConfigKeys.JDBC_URL, StreamingJdbcUrlNormalizer.normalize(sourceType,
                config.get(DataSourceConfigKeys.JDBC_URL)));
        GetTableSchemasRequest request = new GetTableSchemasRequest();
        request.setJobId(jobId);
        request.setDataSource(sourceType.name());
        request.setConfig(config);
        request.setCreateJob(createJob);
        request.setAlterTables(alterTables);
        request.setFrontendAddress(Env.getCurrentEnv().getMasterHost() + ":" + Env.getCurrentEnv().getMasterHttpPort());
        return CdcSchemaClient.getTableSchemas(request, computeGroup);
    }

    public static void validateTvfSource(String tvfType, Map<String, String> properties, String jobId,
            String computeGroup, long dbId) throws JobException {
        if (!"cdc_stream".equalsIgnoreCase(tvfType)) {
            return;
        }
        DataSourceType sourceType = DataSourceType.valueOf(properties.get(DataSourceConfigKeys.TYPE).toUpperCase());
        StreamingJdbcUrlNormalizer.validate(sourceType, properties.get(DataSourceConfigKeys.JDBC_URL));
        Map<String, String> effective = convertCertFile(dbId, properties);
        populateDefaultSourceProperties(sourceType, effective, jobId);
        getTableSchemas(sourceType, effective, jobId, true, computeGroup);
    }

    /** Persist resolved resource names so ownership is self-describing after restart. */
    public static void populateDefaultSourceProperties(DataSourceType sourceType,
                                                       Map<String, String> properties,
                                                       String jobId) {
        if (sourceType == DataSourceType.POSTGRES) {
            // PG slot/pub: values equal to default = Doris-owned; any other value = user-owned.
            // (users cannot specify default names since jobId is unknown pre-CREATE)
            properties.putIfAbsent(DataSourceConfigKeys.SLOT_NAME,
                    DataSourceConfigKeys.defaultSlotName(jobId));
            properties.putIfAbsent(DataSourceConfigKeys.PUBLICATION_NAME,
                    DataSourceConfigKeys.defaultPublicationName(jobId));
        }
    }

    /**
     * The remoteDB implementation differs for each data source;
     * refer to the hierarchical mapping in the JDBC catalog.
     */
    public static String getRemoteDbName(DataSourceType sourceType, Map<String, String> properties) {
        String remoteDb = null;
        switch (sourceType) {
            case MYSQL:
            case OCEANBASE:
                remoteDb = properties.get(DataSourceConfigKeys.DATABASE);
                Preconditions.checkArgument(StringUtils.isNotEmpty(remoteDb), "database is required");
                break;
            case POSTGRES:
                remoteDb = properties.get(DataSourceConfigKeys.SCHEMA);
                Preconditions.checkArgument(StringUtils.isNotEmpty(remoteDb), "schema is required");
                break;
            default:
                throw new RuntimeException("Unsupported source type " + sourceType);
        }
        return remoteDb;
    }

    private static Set<String> parseExcludeColumns(Map<String, String> properties, String tableName) {
        String key = DataSourceConfigKeys.TABLE + "." + tableName + "."
                + DataSourceConfigKeys.TABLE_EXCLUDE_COLUMNS_SUFFIX;
        String value = properties.get(key);
        if (StringUtils.isEmpty(value)) {
            return Collections.emptySet();
        }
        return Arrays.stream(value.split(","))
                .map(String::trim)
                .filter(s -> !s.isEmpty())
                .collect(Collectors.toSet());
    }

    private static void validateExcludeColumns(Set<String> excludeColumns, String tableName,
            Set<String> columnNames, List<String> primaryKeys) throws JobException {
        for (String col : excludeColumns) {
            if (!columnNames.contains(col)) {
                throw new JobException(String.format(
                        "exclude_columns validation failed: column '%s' does not exist in table '%s'",
                        col, tableName));
            }
            if (primaryKeys.contains(col)) {
                throw new JobException(String.format(
                        "exclude_columns validation failed: column '%s' in table '%s'"
                                + " is a primary key column and cannot be excluded",
                        col, tableName));
            }
        }
    }

    private static Map<String, String> getTableCreateProperties(Map<String, String> properties) {
        final Map<String, String> tableCreateProps = new HashMap<>();
        for (Map.Entry<String, String> entry : properties.entrySet()) {
            if (entry.getKey().startsWith(DataSourceConfigKeys.TABLE_PROPS_PREFIX)) {
                String subKey = entry.getKey().substring(DataSourceConfigKeys.TABLE_PROPS_PREFIX.length());
                tableCreateProps.put(subKey, entry.getValue());
            }
        }
        return tableCreateProps;
    }
}
