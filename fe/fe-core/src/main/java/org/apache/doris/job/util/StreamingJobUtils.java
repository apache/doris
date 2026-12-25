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
import org.apache.doris.catalog.ArrayType;
import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.Database;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.KeysType;
import org.apache.doris.catalog.PrimitiveType;
import org.apache.doris.catalog.ScalarType;
import org.apache.doris.catalog.Table;
import org.apache.doris.catalog.Type;
import org.apache.doris.catalog.info.TableNameInfo;
import org.apache.doris.cloud.system.CloudSystemInfoService;
import org.apache.doris.common.Config;
import org.apache.doris.common.DdlException;
import org.apache.doris.common.ErrorCode;
import org.apache.doris.common.FeConstants;
import org.apache.doris.common.util.SmallFileMgr;
import org.apache.doris.common.util.SmallFileMgr.SmallFile;
import org.apache.doris.datasource.InternalCatalog;
import org.apache.doris.datasource.jdbc.client.JdbcClient;
import org.apache.doris.datasource.jdbc.client.JdbcClientConfig;
import org.apache.doris.datasource.jdbc.client.JdbcMySQLClient;
import org.apache.doris.job.cdc.DataSourceConfigKeys;
import org.apache.doris.job.cdc.split.SnapshotSplit;
import org.apache.doris.job.common.DataSourceType;
import org.apache.doris.job.exception.JobException;
import org.apache.doris.job.extensions.insert.streaming.PostgresResourceValidator;
import org.apache.doris.job.extensions.insert.streaming.StreamingInsertJob;
import org.apache.doris.job.extensions.insert.streaming.StreamingJdbcUrlNormalizer;
import org.apache.doris.mysql.privilege.PrivPredicate;
import org.apache.doris.nereids.exceptions.AnalysisException;
import org.apache.doris.nereids.trees.plans.commands.CreateTableCommand;
import org.apache.doris.nereids.trees.plans.commands.info.ColumnDefinition;
import org.apache.doris.nereids.trees.plans.commands.info.CreateTableInfo;
import org.apache.doris.nereids.trees.plans.commands.info.DistributionDescriptor;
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
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import lombok.extern.log4j.Log4j2;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.text.StringSubstitutor;

import java.io.IOException;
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
import java.util.regex.Pattern;
import java.util.regex.PatternSyntaxException;
import java.util.stream.Collectors;

@Log4j2
public class StreamingJobUtils {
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

    public static void checkCdcDriverPrivilege(ConnectContext ctx, String driverUrl) {
        if ((StringUtils.startsWithIgnoreCase(driverUrl, "http://")
                || StringUtils.startsWithIgnoreCase(driverUrl, "https://"))
                && !Env.getCurrentEnv().getAccessManager().checkGlobalPriv(ctx, PrivPredicate.ADMIN)) {
            throw new AnalysisException(ErrorCode.ERR_SPECIFIC_ACCESS_DENIED_ERROR.formatErrorMsg("ADMIN")
                    + " HTTP/HTTPS CDC driver URLs require ADMIN privilege. Use a preinstalled JDBC driver instead.");
        }
    }

    public static JdbcClient getJdbcClient(DataSourceType sourceType, Map<String, String> properties) {
        JdbcClientConfig config = new JdbcClientConfig();
        config.setCatalog(sourceType.name());
        config.setUser(properties.get(DataSourceConfigKeys.USER));
        config.setPassword(properties.get(DataSourceConfigKeys.PASSWORD));
        config.setDriverClass(properties.get(DataSourceConfigKeys.DRIVER_CLASS));
        config.setDriverUrl(properties.get(DataSourceConfigKeys.DRIVER_URL));
        String jdbcUrl = properties.get(DataSourceConfigKeys.JDBC_URL);
        if (sourceType == DataSourceType.MYSQL) {
            // Discover native types such as VECTOR without changing the CDC reader's JDBC URL.
            jdbcUrl = StreamingJdbcUrlNormalizer.appendDefaultParam(jdbcUrl, "useInformationSchema", "true");
        }
        config.setJdbcUrl(jdbcUrl);
        JdbcClient jdbcClient = JdbcClient.createJdbcClient(config);
        if (sourceType == DataSourceType.MYSQL) {
            ((JdbcMySQLClient) jdbcClient).enableVectorMapping();
        }
        return jdbcClient;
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

    /**
     * When enabling SSL, you need to convert FILE:ca.pem to FILE:ca.pem:md5.
     */
    public static Map<String, String> convertCertFile(long dbId, Map<String, String> sourceProperties)
            throws JobException {
        SmallFileMgr smallFileMgr = Env.getCurrentEnv().getSmallFileMgr();
        Map<String, String> newProps = new HashMap<>(sourceProperties);
        if (sourceProperties.containsKey(DataSourceConfigKeys.SSL_ROOTCERT)) {
            String certFile = sourceProperties.get(DataSourceConfigKeys.SSL_ROOTCERT);
            if (certFile.startsWith("FILE:")) {
                String file = certFile.substring(certFile.indexOf(":") + 1);
                try {
                    SmallFile smallFile =
                            smallFileMgr.getSmallFile(dbId, StreamingInsertJob.JOB_FILE_CATALOG, file, true);
                    newProps.put(DataSourceConfigKeys.SSL_ROOTCERT, "FILE:" + smallFile.id + ":" + smallFile.md5);
                } catch (DdlException ex) {
                    throw new JobException("ssl root cert file not found: " + certFile, ex);
                }
            } else {
                throw new JobException("ssl root cert is not in expected format, "
                        + "should start with FILE:, got " + certFile);
            }
        }
        return newProps;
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
            DataSourceType sourceType,
            Map<String, String> properties, Map<String, String> targetProperties)
            throws JobException {
        LinkedHashMap<String, Optional<CreateTableCommand>> createtblCmds = new LinkedHashMap<>();
        String includeTables = properties.get(DataSourceConfigKeys.INCLUDE_TABLES);
        String excludeTables = properties.get(DataSourceConfigKeys.EXCLUDE_TABLES);
        List<Pattern> includeTablesPatterns = parseTablePatterns(includeTables);
        List<Pattern> excludeTablesPatterns = parseTablePatterns(excludeTables);

        JdbcClient jdbcClient = getJdbcClient(sourceType, properties);
        try {
            String database = getRemoteDbName(sourceType, properties);
            String sourceLocation = sourceType == DataSourceType.POSTGRES ? "schema" : "database";
            List<String> tablesNameList = jdbcClient.getTablesNameList(database);
            if (tablesNameList.isEmpty()) {
                throw new JobException("No source tables found in " + sourceLocation + " '" + database + "'");
            }
            Database targetDatabase = Env.getCurrentEnv().getInternalCatalog().getDbNullable(targetDb);
            Preconditions.checkNotNull(targetDatabase, "target database %s does not exist", targetDb);
            Map<String, String> tableCreateProperties = getTableCreateProperties(targetProperties);

            List<String> noPrimaryKeyTables = new ArrayList<>();
            for (String table : tablesNameList) {
                if (!includeTablesPatterns.isEmpty() && !matchesAnyPattern(includeTablesPatterns, table)) {
                    log.info("Skip table {} in database {} as it does not in include_tables {}", table, database,
                            includeTables);
                    continue;
                }

                // if set include_tables, exclude_tables is ignored
                if (includeTablesPatterns.isEmpty()
                        && !excludeTablesPatterns.isEmpty() && matchesAnyPattern(excludeTablesPatterns, table)) {
                    log.info("Skip table {} in database {} as it in exclude_tables {}", table, database,
                            excludeTables);
                    continue;
                }

                List<String> primaryKeys = jdbcClient.getPrimaryKeys(database, table);
                if (primaryKeys.isEmpty()) {
                    noPrimaryKeyTables.add(table);
                }

                // Resolve target (Doris) table name; defaults to source table name if not configured
                String targetTableName = new TableNameInfo(targetDb, properties.getOrDefault(
                        DataSourceConfigKeys.TABLE + "." + table + "."
                                + DataSourceConfigKeys.TABLE_TARGET_TABLE_SUFFIX,
                        table).trim()).getTbl();

                // Validate and apply exclude_columns for this table
                Set<String> excludeColumns = parseExcludeColumns(properties, table);
                if (targetDatabase.isTableExist(targetTableName)) {
                    if (!excludeColumns.isEmpty()) {
                        Set<String> columnNames = jdbcClient.getJdbcColumnsInfo(database, table).stream()
                                .map(field -> field.getColumnName())
                                .collect(Collectors.toSet());
                        validateExcludeColumns(excludeColumns, table, columnNames, primaryKeys);
                    }
                    createtblCmds.put(table, Optional.empty());
                    continue;
                }

                List<Column> columns = getColumns(jdbcClient, database, table, primaryKeys);
                if (!excludeColumns.isEmpty()) {
                    Set<String> columnNames = columns.stream().map(Column::getName).collect(Collectors.toSet());
                    validateExcludeColumns(excludeColumns, table, columnNames, primaryKeys);
                    columns = columns.stream()
                            .filter(col -> !excludeColumns.contains(col.getName()))
                            .collect(Collectors.toList());
                }

                // Convert Column to ColumnDefinition
                List<ColumnDefinition> columnDefinitions = columns.stream().map(col -> {
                    DataType dataType = DataType.fromCatalogType(col.getType());
                    return new ColumnDefinition(col.getName(), dataType, col.isAllowNull(), col.getComment());
                }).collect(Collectors.toList());

                // Create DistributionDescriptor
                DistributionDescriptor distribution = new DistributionDescriptor(
                        true, // isHash
                        true, // isAutoBucket
                        FeConstants.default_bucket_num,
                        primaryKeys
                );

                // Create CreateTableInfo
                CreateTableInfo createtblInfo = new CreateTableInfo(
                        true, // ifNotExists
                        false, // isExternal
                        false, // isTemp
                        InternalCatalog.INTERNAL_CATALOG_NAME, // ctlName
                        targetDb, // dbName
                        targetTableName, // tableName
                        columnDefinitions, // columns
                        ImmutableList.of(), // indexes
                        "olap", // engineName
                        KeysType.UNIQUE_KEYS, // keysType
                        primaryKeys, // keys
                        "", // comment
                        PartitionTableInfo.EMPTY, // partitionTableInfo
                        distribution, // distribution
                        ImmutableList.of(), // rollups
                        new HashMap<>(tableCreateProperties), // properties
                        ImmutableMap.of(), // extProperties
                        ImmutableList.of() // clusterKeyColumnNames
                );
                CreateTableCommand createtblCmd = new CreateTableCommand(Optional.empty(), createtblInfo);
                // Key: source (PG/MySQL) table name; Value: command that creates the Doris target table
                createtblCmds.put(table, Optional.of(createtblCmd));
            }
            if (createtblCmds.isEmpty()) {
                throw new JobException("No matching tables found in %s '%s'.", sourceLocation, database);
            }

            if (!noPrimaryKeyTables.isEmpty()) {
                throw new JobException("Source tables require primary keys: "
                        + String.join(", ", noPrimaryKeyTables)
                        + ". Add a primary key or exclude these tables.");
            }
            return createtblCmds;
        } finally {
            jdbcClient.closeClient();
        }
    }

    public static void validateAndCreateTables(String targetDb, DataSourceType sourceType,
            Map<String, String> properties, Map<String, String> targetProperties,
            List<String> updatedTables, List<String> addedTables) throws Exception {
        Map<String, Optional<CreateTableCommand>> commands = generateCreateTableCmds(
                targetDb, sourceType, properties, targetProperties);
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

    public static Type getCdcTransportType(Type sourceType) {
        // CDC JSON carries Base64 text, which the VARBINARY JSON reader would treat as raw bytes.
        if (sourceType.isVarbinaryType()) {
            return ScalarType.createStringType();
        }
        // CDC emits unzoned JSON text, unlike JDBC's instant-aware Arrow/JNI carrier.
        // Keep both the JSON reader and OLAP target on the existing wall-clock contract.
        if (sourceType.isTimeStampTz()) {
            return ScalarType.createDatetimeV2Type(((ScalarType) sourceType).getScalarScale());
        }
        if (sourceType.isArrayType()) {
            return new ArrayType(getCdcTransportType(((ArrayType) sourceType).getItemType()));
        }
        return sourceType;
    }

    public static List<Column> getColumns(JdbcClient jdbcClient,
            String database,
            String table,
            List<String> primaryKeys) {
        List<Column> columns = jdbcClient.getColumnsFromJdbc(database, table);
        columns.forEach(col -> {
            col.setType(getCdcTransportType(col.getType()));
            Preconditions.checkArgument(!col.getType().isUnsupported(),
                    "Unsupported column type for source column '%s.%s.%s'",
                    database, table, col.getName());
            if (col.getType().isVarchar()) {
                // The length of varchar needs to be multiplied by 3.
                int len = col.getType().getLength() * 3;
                if (len > ScalarType.MAX_VARCHAR_LENGTH) {
                    col.setType(ScalarType.createStringType());
                } else {
                    col.setType(ScalarType.createVarcharType(len));
                }
            } else if (col.getType().isChar()) {
                // The length of char needs to be multiplied by 3.
                int len = col.getType().getLength() * 3;
                if (len > ScalarType.MAX_CHAR_LENGTH) {
                    col.setType(ScalarType.createVarcharType(len));
                } else {
                    col.setType(ScalarType.createCharType(len));
                }
            }

            // string can not to be key
            if (primaryKeys.contains(col.getName())
                    && col.getDataType() == PrimitiveType.STRING) {
                col.setType(ScalarType.createVarcharType(ScalarType.MAX_VARCHAR_LENGTH));
            }
        });

        // sort columns for primary keys
        columns.sort(
                Comparator
                        .comparing((Column col) -> !primaryKeys.contains(col.getName()))
                        .thenComparing(
                                col -> primaryKeys.contains(col.getName())
                                        ? primaryKeys.indexOf(col.getName())
                                        : Integer.MAX_VALUE
                        )
        );

        return columns;
    }

    public static void resolveAndValidateSource(DataSourceType sourceType,
                                                Map<String, String> properties,
                                                String jobId,
                                                List<String> tables) throws JobException {
        if (sourceType == DataSourceType.POSTGRES) {
            // PG slot/pub: values equal to default = Doris-owned; any other value = user-owned.
            // (users cannot specify default names since jobId is unknown pre-CREATE)
            properties.putIfAbsent(DataSourceConfigKeys.SLOT_NAME,
                    DataSourceConfigKeys.defaultSlotName(jobId));
            properties.putIfAbsent(DataSourceConfigKeys.PUBLICATION_NAME,
                    DataSourceConfigKeys.defaultPublicationName(jobId));
            validateSource(sourceType, properties, jobId, tables);
        }
    }

    public static void validateSource(DataSourceType sourceType,
            Map<String, String> properties,
            String jobId,
            List<String> tables) throws JobException {
        if (sourceType == DataSourceType.POSTGRES) {
            PostgresResourceValidator.validate(properties, jobId, tables);
        }
    }

    /**
     * Validate source-side resources for a streaming job backed by a TVF. Only cdc_stream
     * TVF is subject to source validation (e.g. PG slot/publication ownership); other TVFs
     * (s3, ...) are no-ops.
     *
     * <p>originTvfProps is treated as read-only (Nereids may hand back an immutable map).
     * Defaults are populated into a temporary copy so ownership checks see the effective
     * slot/pub names without mutating the caller's map.
     */
    public static void validateTvfSource(String tvfType,
                                         Map<String, String> originTvfProps,
                                         String jobId) throws JobException {
        if (!"cdc_stream".equalsIgnoreCase(tvfType)) {
            return;
        }
        DataSourceType sourceType = DataSourceType.valueOf(
                originTvfProps.get(DataSourceConfigKeys.TYPE).toUpperCase());
        List<String> tables = Collections.singletonList(
                originTvfProps.get(DataSourceConfigKeys.TABLE));
        Map<String, String> effective = new HashMap<>(originTvfProps);
        populateDefaultSourceProperties(sourceType, effective, jobId);
        validateSource(sourceType, effective, jobId, tables);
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

    /**
     * Parse a comma-separated table pattern configuration (include_tables / exclude_tables) into
     * compiled regex patterns.
     *
     * <p>Each element is trimmed and empty elements are ignored, so {@code "a, b"} behaves the
     * same as {@code "a,b"}. Patterns are full-matched against the bare table name via
     * {@link Pattern#matches()}, which keeps backward compatibility: a pattern without any regex
     * metacharacter matches exactly one table, same as the previous exact-string {@code contains()}
     * behavior, while patterns like {@code sys_config_bak_.*} or {@code *_[0-9]+} are now supported.
     */
    private static List<Pattern> parseTablePatterns(String config) throws JobException {
        List<Pattern> patterns = new ArrayList<>();
        if (config == null || config.isEmpty()) {
            return patterns;
        }
        for (String pattern : config.split(",")) {
            String trimmed = pattern.trim();
            if (!trimmed.isEmpty()) {
                try {
                    patterns.add(Pattern.compile(trimmed));
                } catch (PatternSyntaxException e) {
                    throw new JobException(String.format(
                            "Invalid regular expression \"%s\" in include_tables/exclude_tables: %s",
                            trimmed, e.getMessage()), e);
                }
            }
        }
        return patterns;
    }

    private static boolean matchesAnyPattern(List<Pattern> patterns, String table) {
        for (Pattern pattern : patterns) {
            if (pattern.matcher(table).matches()) {
                return true;
            }
        }
        return false;
    }
}
