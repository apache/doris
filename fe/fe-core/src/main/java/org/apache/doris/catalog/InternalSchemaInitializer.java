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

package org.apache.doris.catalog;

import org.apache.doris.analysis.ColumnDef;
import org.apache.doris.analysis.ColumnNullableType;
import org.apache.doris.analysis.DbName;
import org.apache.doris.catalog.info.ColumnPosition;
import org.apache.doris.catalog.info.TableNameInfo;
import org.apache.doris.common.Config;
import org.apache.doris.common.DdlException;
import org.apache.doris.common.FeConstants;
import org.apache.doris.common.UserException;
import org.apache.doris.common.util.PropertyAnalyzer;
import org.apache.doris.datasource.InternalCatalog;
import org.apache.doris.ha.FrontendNodeType;
import org.apache.doris.nereids.parser.NereidsParser;
import org.apache.doris.nereids.trees.plans.commands.AlterTableCommand;
import org.apache.doris.nereids.trees.plans.commands.CreateDatabaseCommand;
import org.apache.doris.nereids.trees.plans.commands.CreateTableCommand;
import org.apache.doris.nereids.trees.plans.commands.info.AddColumnOp;
import org.apache.doris.nereids.trees.plans.commands.info.AddColumnsOp;
import org.apache.doris.nereids.trees.plans.commands.info.AlterTableOp;
import org.apache.doris.nereids.trees.plans.commands.info.ColumnDefinition;
import org.apache.doris.nereids.trees.plans.commands.info.ModifyColumnOp;
import org.apache.doris.nereids.trees.plans.commands.info.ModifyPartitionOp;
import org.apache.doris.nereids.trees.plans.commands.info.ReorderColumnsOp;
import org.apache.doris.nereids.trees.plans.logical.LogicalPlan;
import org.apache.doris.nereids.types.DataType;
import org.apache.doris.plugin.audit.AuditLoader;
import org.apache.doris.qe.AutoCloseConnectContext;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.qe.StmtExecutor;
import org.apache.doris.statistics.StatisticConstants;
import org.apache.doris.statistics.util.StatisticsUtil;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.google.common.collect.Sets;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;


public class InternalSchemaInitializer extends Thread {

    private static final Logger LOG = LogManager.getLogger(InternalSchemaInitializer.class);
    private static boolean StatsTableSchemaValid = false;

    public InternalSchemaInitializer() {
        super("InternalSchemaInitializer");
    }

    public void run() {
        if (!FeConstants.enableInternalSchemaDb) {
            return;
        }
        // Start independently even when a legacy ALTER is still retrying.
        startSpmSchemaInitializer();
        initializeLegacyTables();
    }

    void initializeLegacyTables() {
        modifyColumnStatsTblSchema();
        while (!created()) {
            try {
                FrontendNodeType feType = Env.getCurrentEnv().getFeType();
                if (feType.equals(FrontendNodeType.INIT) || feType.equals(FrontendNodeType.UNKNOWN)) {
                    LOG.warn("FE is not ready");
                    Thread.sleep(Config.resource_not_ready_sleep_seconds * 1000);
                    continue;
                }
                Thread.currentThread()
                        .join(Config.resource_not_ready_sleep_seconds * 1000L);
                createDb();
                createLegacyTables();
            } catch (Throwable e) {
                LOG.warn("Statistics storage initiated failed, will try again later", e);
                try {
                    Thread.sleep(Config.resource_not_ready_sleep_seconds * 1000);
                } catch (InterruptedException ex) {
                    LOG.info("Sleep interrupted. {}", ex.getMessage());
                }
            }
        }
        LOG.info("Internal schema is initialized");
        Optional<Database> op
                = Env.getCurrentEnv().getInternalCatalog().getDb(StatisticConstants.DB_NAME);
        if (!op.isPresent()) {
            LOG.warn("Internal DB got deleted!");
            return;
        }
        Database database = op.get();
        for (String tblName : REPLICA_UPGRADED_INTERNAL_TABLES) {
            if (!SPM_INTERNAL_TABLES.containsKey(tblName)) {
                modifyTblReplicaCount(database, tblName);
            }
        }
    }

    /** Starts the independent SPM initializer before any legacy ALTER or replica retry. */
    void startSpmSchemaInitializer() {
        Thread spmInitializer = new Thread(() -> {
            Optional<Database> db;
            while (!(db = findInternalDatabase()).isPresent()) {
                try {
                    Thread.sleep(Config.resource_not_ready_sleep_seconds * 1000L);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    return;
                }
            }
            initializeSpmTables(db.get());
        }, "SpmSchemaInitializer");
        spmInitializer.setDaemon(true);
        spmInitializer.start();
    }

    Optional<Database> findInternalDatabase() {
        return Env.getCurrentEnv().getInternalCatalog().getDb(StatisticConstants.DB_NAME);
    }

    void initializeSpmTables(Database database) {
        while (!ensureSpmTablesSchema()) {
            if (!isSpmBaselinesTableMissing(database) && !isSpmBaselinesSeqTableMissing(database)
                    && !isSpmBaselinesHwmTableMissing(database)) {
                // First release: a mismatched existing schema is not replaced.
                return;
            }
            try {
                Thread.sleep(Config.resource_not_ready_sleep_seconds * 1000L);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            }
        }
        for (String tblName : SPM_INTERNAL_TABLES.keySet()) {
            modifyTblReplicaCount(database, tblName);
        }
    }

    /**
     * Internal tables whose replica count is raised towards
     * StatisticConstants#STATISTIC_INTERNAL_TABLE_REPLICA_NUM. The SPM tables carry
     * cluster-wide state: with the default minimum replication of 1 they are created
     * single-replica, and losing the hosting BE would make every global baseline
     * unavailable, make the id watermark / every global CREATE BASELINE PLAN
     * unreadable, or silently drop the id reservation history of the whole cluster.
     */
    @VisibleForTesting
    static final List<String> REPLICA_UPGRADED_INTERNAL_TABLES = Lists.newArrayList(
            StatisticConstants.TABLE_STATISTIC_TBL_NAME,
            StatisticConstants.PARTITION_STATISTIC_TBL_NAME,
            AuditLoader.AUDIT_LOG_TABLE,
            InternalSchema.SPM_BASELINES_TBL_NAME,
            InternalSchema.SPM_BASELINES_SEQ_TBL_NAME,
            InternalSchema.SPM_BASELINES_HWM_TBL_NAME);

    public void modifyColumnStatsTblSchema() {
        while (true) {
            try {
                Table table = findStatsTable();
                if (table == null) {
                    break;
                }
                table.writeLock();
                try {
                    doSchemaChange(table);
                    break;
                } finally {
                    table.writeUnlock();
                }
            } catch (Throwable t) {
                LOG.warn("Failed to do schema change for stats table. Try again later.", t);
            }
            try {
                Thread.sleep(Config.resource_not_ready_sleep_seconds * 1000);
            } catch (InterruptedException t) {
                // IGNORE
            }
        }
        StatsTableSchemaValid = true;
    }

    public Table findStatsTable() {
        // 1. check database exist
        Optional<Database> dbOpt = Env.getCurrentEnv().getInternalCatalog().getDb(FeConstants.INTERNAL_DB_NAME);
        if (!dbOpt.isPresent()) {
            return null;
        }

        // 2. check table exist
        Database db = dbOpt.get();
        Optional<Table> tableOp = db.getTable(StatisticConstants.TABLE_STATISTIC_TBL_NAME);
        return tableOp.orElse(null);
    }

    public void doSchemaChange(Table table) throws Exception {
        List<AlterTableOp> ops = getModifyColumnOp(table);
        if (!ops.isEmpty()) {
            TableNameInfo tableNameInfo = new TableNameInfo(
                    InternalCatalog.INTERNAL_CATALOG_NAME,
                    StatisticConstants.DB_NAME,
                    table.getName());
            AlterTableCommand alterTableCommand = new AlterTableCommand(tableNameInfo, ops);
            Env.getCurrentEnv().alterTable(alterTableCommand);
        }
    }

    public List<AlterTableOp> getModifyColumnOp(Table table) throws UserException {
        List<AlterTableOp> alterTableOps = Lists.newArrayList();
        Set<String> currentColumnNames = table.getBaseSchema().stream()
                .map(Column::getName)
                .map(String::toLowerCase)
                .collect(Collectors.toSet());

        Set<String> clusterKeySet = Sets.newTreeSet(String.CASE_INSENSITIVE_ORDER);
        Set<String> keysSet = Sets.newTreeSet(String.CASE_INSENSITIVE_ORDER);
        boolean isEnableMergeOnWrite = ((OlapTable) table).getEnableUniqueKeyMergeOnWrite();

        if (!currentColumnNames.containsAll(InternalSchema.TABLE_STATS_SCHEMA.stream()
                .map(ColumnDef::getName)
                .map(String::toLowerCase)
                .collect(Collectors.toList()))) {
            for (ColumnDef expected : InternalSchema.TABLE_STATS_SCHEMA) {
                if (!currentColumnNames.contains(expected.getName().toLowerCase())) {
                    ColumnDefinition columnDefinition = expected.translateToColumnDefinition();

                    AddColumnOp addColumnOp = new AddColumnOp(
                            columnDefinition,
                            null,
                            null,
                            null);
                    addColumnOp.setColumn(columnDefinition.translateToCatalogStyleForSchemaChange());
                    alterTableOps.add(addColumnOp);
                }
            }
        }

        for (Column col : table.getFullSchema()) {
            if (col.isKey() && col.getType().isVarchar()
                    && col.getType().getLength() < StatisticConstants.MAX_NAME_LEN) {
                Type type = ScalarType.createVarchar(StatisticConstants.MAX_NAME_LEN);
                ColumnNullableType nullableType =
                        col.isAllowNull() ? ColumnNullableType.NULLABLE : ColumnNullableType.NOT_NULLABLE;

                ColumnDefinition columnDefinition = new ColumnDefinition(
                        col.getName(),
                        DataType.fromCatalogType(type),
                        true,
                        null,
                        nullableType,
                        -1,
                        Optional.empty(),
                        Optional.empty(),
                        "",
                        col.isVisible(),
                        Optional.empty());
                columnDefinition.validate(true, keysSet, clusterKeySet, isEnableMergeOnWrite, null);

                ModifyColumnOp modifyColumnOp = new ModifyColumnOp(
                        columnDefinition, null, null, Maps.newHashMap());
                modifyColumnOp.setColumn(columnDefinition.translateToCatalogStyleForSchemaChange());
                alterTableOps.add(modifyColumnOp);
            }
        }
        return alterTableOps;
    }

    @VisibleForTesting
    public static void modifyTblReplicaCount(Database database, String tblName) {
        if (Config.isCloudMode()
                || Config.min_replication_num_per_tablet >= StatisticConstants.STATISTIC_INTERNAL_TABLE_REPLICA_NUM
                || Config.max_replication_num_per_tablet < StatisticConstants.STATISTIC_INTERNAL_TABLE_REPLICA_NUM) {
            return;
        }
        while (true) {
            int backendNum = Env.getCurrentSystemInfo().getStorageBackendNumFromDiffHosts(true);
            if (FeConstants.runningUnitTest) {
                backendNum = Env.getCurrentSystemInfo().getAllBackendIds().size();
            }
            if (backendNum >= StatisticConstants.STATISTIC_INTERNAL_TABLE_REPLICA_NUM) {
                try {
                    OlapTable tbl = (OlapTable) StatisticsUtil.findTable(InternalCatalog.INTERNAL_CATALOG_NAME,
                            StatisticConstants.DB_NAME, tblName);
                    tbl.writeLock();
                    try {
                        if (tbl.getTableProperty().getReplicaAllocation().getTotalReplicaNum()
                                >= StatisticConstants.STATISTIC_INTERNAL_TABLE_REPLICA_NUM) {
                            return;
                        }
                        if (!tbl.isPartitionedTable()) {
                            Map<String, String> props = new HashMap<>();
                            props.put(PropertyAnalyzer.PROPERTIES_REPLICATION_ALLOCATION, "tag.location.default: "
                                    + StatisticConstants.STATISTIC_INTERNAL_TABLE_REPLICA_NUM);
                            Env.getCurrentEnv().modifyTableReplicaAllocation(database, tbl, props);
                        } else {
                            TableNameInfo tableNameInfo = new TableNameInfo(
                                    InternalCatalog.INTERNAL_CATALOG_NAME,
                                    StatisticConstants.DB_NAME,
                                    tbl.getName());
                            // 1. modify table's default replica allocation
                            Map<String, String> props = new HashMap<>();
                            ReplicaAllocation replicaAllocation = new ReplicaAllocation(
                                    (short) StatisticConstants.STATISTIC_INTERNAL_TABLE_REPLICA_NUM);
                            props.put("default." + PropertyAnalyzer.PROPERTIES_REPLICATION_ALLOCATION,
                                    replicaAllocation.toCreateStmt());
                            Env.getCurrentEnv().modifyTableDefaultReplicaAllocation(database, tbl, props);

                            // 2. modify each partition's replica num
                            List<AlterTableOp> ops = Lists.newArrayList();
                            props.clear();
                            props.put(PropertyAnalyzer.PROPERTIES_REPLICATION_NUM,
                                    "" + StatisticConstants.STATISTIC_INTERNAL_TABLE_REPLICA_NUM);

                            ops.add(new ModifyPartitionOp(Lists.newArrayList(tbl.getPartitionNames()), props, false));
                            AlterTableCommand alterTableCommand = new AlterTableCommand(tableNameInfo, ops);
                            alterTableCommand.run(ConnectContext.get(), null);
                        }
                    } finally {
                        tbl.writeUnlock();
                    }
                    break;
                } catch (Throwable t) {
                    LOG.warn("Failed to scale replica of stats tbl:{} to 3", tblName, t);
                }
            }
            try {
                Thread.sleep(Config.resource_not_ready_sleep_seconds * 1000);
            } catch (InterruptedException t) {
                // IGNORE
            }
        }
    }

    @VisibleForTesting
    public static void createTbl() throws UserException {
        createLegacyTables();
        createTable(getSpmBaselinesCreateSql());
        createTable(getSpmBaselinesSeqCreateSql());
        createTable(getSpmBaselinesHwmCreateSql());
    }

    private static void createLegacyTables() throws UserException {
        /**
         * CREATE TABLE IF NOT EXISTS `internal`.`__internal_schema`.`column_statistics` (
         *   `id` varchar(4096) NOT NULL COMMENT "",
         *   `catalog_id` varchar(1024) NOT NULL COMMENT "",
         *   `db_id` varchar(1024) NOT NULL COMMENT "",
         *   `tbl_id` varchar(1024) NOT NULL COMMENT "",
         *   `idx_id` varchar(1024) NOT NULL COMMENT "",
         *   `col_id` varchar(1024) NOT NULL COMMENT "",
         *   `part_id` varchar(1024) NULL COMMENT "",
         *   `count` bigint NULL COMMENT "",
         *   `ndv` bigint NULL COMMENT "",
         *   `null_count` bigint NULL COMMENT "",
         *   `min` varchar(65533) NULL COMMENT "",
         *   `max` varchar(65533) NULL COMMENT "",
         *   `data_size_in_bytes` bigint NULL COMMENT "",
         *   `update_time` datetime NOT NULL COMMENT "",
         *   `hot_value` text NULL COMMENT ""
         * ) ENGINE = olap
         * UNIQUE KEY(`id`, `catalog_id`, `db_id`, `tbl_id`, `idx_id`, `col_id`, `part_id`)
         * COMMENT "Doris internal statistics table, DO NOT MODIFY IT"
         * DISTRIBUTED BY HASH(`id`, `catalog_id`, `db_id`, `tbl_id`, `idx_id`, `col_id`, `part_id`)
         * BUCKETS 7
         * PROPERTIES ("replication_num"  =  "1")
         */
        createTable(getStatisticsCreateSql(StatisticConstants.TABLE_STATISTIC_TBL_NAME,
                Lists.newArrayList("id", "catalog_id", "db_id", "tbl_id", "idx_id", "col_id", "part_id")));
        /**
         *CREATE TABLE IF NOT EXISTS `internal`.`__internal_schema`.`partition_statistics` (
         *   `catalog_id` varchar(1024) NOT NULL COMMENT "",
         *   `db_id` varchar(1024) NOT NULL COMMENT "",
         *   `tbl_id` varchar(1024) NOT NULL COMMENT "",
         *   `idx_id` varchar(1024) NOT NULL COMMENT "",
         *   `part_name` varchar(1024) NOT NULL COMMENT "",
         *   `part_id` bigint NOT NULL COMMENT "",
         *   `col_id` varchar(1024) NOT NULL COMMENT "",
         *   `count` bigint NULL COMMENT "",
         *   `ndv` hll NOT NULL COMMENT "",
         *   `null_count` bigint NULL COMMENT "",
         *   `min` varchar(65533) NULL COMMENT "",
         *   `max` varchar(65533) NULL COMMENT "",
         *   `data_size_in_bytes` bigint NULL COMMENT "",
         *   `update_time` datetime NOT NULL COMMENT ""
         * ) ENGINE = olap
         * UNIQUE KEY(`catalog_id`, `db_id`, `tbl_id`, `idx_id`, `part_name`, `part_id`, `col_id`)
         * COMMENT "Doris internal statistics table, DO NOT MODIFY IT"
         * DISTRIBUTED BY HASH(`catalog_id`, `db_id`, `tbl_id`, `idx_id`, `part_name`, `part_id`, `col_id`)
         * BUCKETS 7
         * PROPERTIES ("replication_num" = "1")
         */
        createTable(getStatisticsCreateSql(StatisticConstants.PARTITION_STATISTIC_TBL_NAME,
                Lists.newArrayList("catalog_id", "db_id", "tbl_id", "idx_id", "part_name", "part_id", "col_id")));
        /**
         *CREATE TABLE IF NOT EXISTS `internal`.`__internal_schema`.`audit_log` (
         *   `query_id` varchar(48) NULL COMMENT "",
         *   `time` datetimev2(3) NULL COMMENT "",
         *   `client_ip` varchar(128) NULL COMMENT "",
         *   `user` varchar(128) NULL COMMENT "",
         *   `frontend_ip` varchar(1024) NULL COMMENT "",
         *   `catalog` varchar(128) NULL COMMENT "",
         *   `db` varchar(128) NULL COMMENT "",
         *   `state` varchar(128) NULL COMMENT "",
         *   `error_code` int NULL COMMENT "",
         *   `error_message` text NULL COMMENT "",
         *   `query_time` bigint NULL COMMENT "",
         *   `queue_time_ms` bigint NULL COMMENT "",
         *   `cpu_time_ms` bigint NULL COMMENT "",
         *   `peak_memory_bytes` bigint NULL COMMENT "",
         *   `scan_bytes` bigint NULL COMMENT "",
         *   `scan_rows` bigint NULL COMMENT "",
         *   `return_rows` bigint NULL COMMENT "",
         *   `shuffle_send_rows` bigint NULL COMMENT "",
         *   `shuffle_send_bytes` bigint NULL COMMENT "",
         *   `spill_write_bytes_from_local_storage` bigint NULL COMMENT "",
         *   `spill_read_bytes_from_local_storage` bigint NULL COMMENT "",
         *   `spill_write_bytes_to_remote_storage` bigint NULL COMMENT "",
         *   `spill_read_bytes_from_remote_storage` bigint NULL COMMENT "",
         *   `scan_bytes_from_local_storage` bigint NULL COMMENT "",
         *   `scan_bytes_from_remote_storage` bigint NULL COMMENT "",
         *   `parse_time_ms` int NULL COMMENT "",
         *   `plan_times_ms` map<text,int> NULL COMMENT "",
         *   `get_meta_times_ms` map<text,int> NULL COMMENT "",
         *   `schedule_times_ms` map<text,int> NULL COMMENT "",
         *   `hit_sql_cache` tinyint NULL COMMENT "",
         *   `handled_in_fe` tinyint NULL COMMENT "",
         *   `queried_tables_and_views` array<text> NULL COMMENT "",
         *   `chosen_m_views` array<text> NULL COMMENT "",
         *   `changed_variables` map<text,text> NULL COMMENT "",
         *   `sql_mode` text NULL COMMENT "",
         *   `stmt_type` varchar(48) NULL COMMENT "",
         *   `stmt_id` bigint NULL COMMENT "",
         *   `sql_hash` varchar(128) NULL COMMENT "",
         *   `sql_digest` varchar(128) NULL COMMENT "",
         *   `is_query` tinyint NULL COMMENT "",
         *   `is_nereids` tinyint NULL COMMENT "",
         *   `is_internal` tinyint NULL COMMENT "",
         *   `workload_group` text NULL COMMENT "",
         *   `compute_group` text NULL COMMENT "",
         *   `protocol` varchar(16) NULL COMMENT "",
         *   `stmt` text NULL COMMENT ""
         * ) ENGINE = olap
         * DUPLICATE KEY(`query_id`, `time`, `client_ip`)
         * COMMENT "Doris internal audit table, DO NOT MODIFY IT"
         * PARTITION BY RANGE(`time`)
         * (
         *
         * )
         * DISTRIBUTED BY HASH(`query_id`)
         * BUCKETS 2
         * PROPERTIES (
         *   "dynamic_partition.time_unit" = "DAY",
         *   "dynamic_partition.buckets" = "2",
         *   "dynamic_partition.end" = "3",
         *   "dynamic_partition.enable" = "true",
         *   "replication_num" = "1",
         *   "dynamic_partition.start" = "-30",
         *   "dynamic_partition.prefix" = "p"
         * )
         */
        createTable(getAuditLogCreateSql());
    }

    /** The three SPM internal tables and their first-release schemas. */
    @VisibleForTesting
    static final Map<String, List<ColumnDef>> SPM_INTERNAL_TABLES = new LinkedHashMap<>();

    static {
        SPM_INTERNAL_TABLES.put(InternalSchema.SPM_BASELINES_TBL_NAME,
                InternalSchema.SPM_BASELINES_SCHEMA);
        SPM_INTERNAL_TABLES.put(InternalSchema.SPM_BASELINES_SEQ_TBL_NAME,
                InternalSchema.SPM_BASELINES_SEQ_SCHEMA);
        SPM_INTERNAL_TABLES.put(InternalSchema.SPM_BASELINES_HWM_TBL_NAME,
                InternalSchema.SPM_BASELINES_HWM_SCHEMA);
    }

    /** Validates the first-release schemas without modifying any existing table. */
    static boolean ensureSpmTablesSchema() {
        boolean ready = true;
        for (Map.Entry<String, List<ColumnDef>> entry : SPM_INTERNAL_TABLES.entrySet()) {
            ready &= ensureSpmTableSchema(entry.getKey(), entry.getValue());
        }
        return ready;
    }

    /** Used by the GLOBAL store before loading durable rows. Missing or mismatched tables are unavailable. */
    public static boolean spmTablesMatchSchema() {
        return SPM_INTERNAL_TABLES.entrySet().stream()
                .allMatch(entry -> spmTableMatchesSchema(entry.getKey(), entry.getValue()));
    }

    @VisibleForTesting
    static boolean ensureSpmTableSchema(String tableName, List<ColumnDef> expected) {
        Optional<Database> db = Env.getCurrentEnv().getInternalCatalog().getDb(FeConstants.INTERNAL_DB_NAME);
        if (!db.isPresent() || !db.get().getTable(tableName).isPresent()) {
            try {
                createSpmTable(tableName);
            } catch (UserException e) {
                LOG.warn("SPM: failed to initialize {}", tableName, e);
                return false;
            }
        }
        if (!spmTableMatchesSchema(tableName, expected)) {
            LOG.error("SPM: initialization failed: {} is missing or does not match the declared schema;"
                    + " GLOBAL baselines are unavailable", tableName);
            return false;
        }
        return true;
    }

    /**
     * Whether one SPM table exists AND carries exactly the declared columns: same count,
     * same names in the same order, the declared types and the declared nullability.
     *
     * The NULLABILITY is part of the contract, not a detail: every column is NOT NULL
     * precisely so a writer that loses a value fails at the INSERT instead of storing a
     * NULL the readers would have to interpret - and a pre-release table's nullable
     * columns would silently accept exactly those rows again.
     *
     * @param tableName the table to inspect
     * @param expected  the declared column list
     * @return whether the table matches the declaration
     */
    @VisibleForTesting
    static boolean spmTableMatchesSchema(String tableName, List<ColumnDef> expected) {
        Optional<Database> dbOpt =
                Env.getCurrentEnv().getInternalCatalog().getDb(FeConstants.INTERNAL_DB_NAME);
        if (!dbOpt.isPresent()) {
            return false;
        }
        Table table = dbOpt.get().getTable(tableName).orElse(null);
        if (!(table instanceof OlapTable)) {
            return false;
        }
        table.readLock();
        try {
            // The durable protocol requires append-only DUPLICATE KEY rows, including
            // distinct versions with identical ids. Matching columns alone is insufficient.
            if (((OlapTable) table).getKeysType() != KeysType.DUP_KEYS) {
                return false;
            }
            List<Column> actual = table.getBaseSchema();
            if (actual.size() != expected.size()) {
                return false;
            }
            for (int i = 0; i < expected.size(); i++) {
                Column column = actual.get(i);
                ColumnDef declared = expected.get(i);
                if (!column.getName().equalsIgnoreCase(declared.getName())
                        || column.isKey() != (i == 0)
                        || column.isAllowNull() != declared.isAllowNull()
                        || !spmColumnTypeMatches(column.getType(), declared.getType())) {
                    return false;
                }
            }
            return true;
        } finally {
            table.readUnlock();
        }
    }

    /**
     * Whether an existing column's type IS the declared one.
     *
     * STRING and VARCHAR are the same column type spelled two ways (STRING is the
     * unlimited VARCHAR), so they compare equal - but the WIDTH is part of the type (a
     * VARCHAR(4096) canonical digest column failed its reservation INSERT while the
     * declared unlimited column accepts it), and so is the SCALE of a fractional-second
     * instant: a TIMESTAMPTZ column created at scale 0 accepts the same primitive but
     * silently ROUNDS AWAY the microseconds every writer / ordering comparison now
     * depends on (see InternalSchema#SPM_TIMESTAMP_SCALE).
     *
     * @param existing the column's current type
     * @param target   the declared type
     * @return whether they are the same type
     */
    @VisibleForTesting
    static boolean spmColumnTypeMatches(Type existing, Type target) {
        if (existing == null || target == null) {
            return false;
        }
        PrimitiveType existingType = existing.getPrimitiveType();
        PrimitiveType targetType = target.getPrimitiveType();
        if (isStringType(existingType) && isStringType(targetType)) {
            // ScalarType#getLength reports the unlimited width (MAX_STRING_LENGTH) for both
            // spellings of an unbounded type, so equal widths mean "the same type".
            return existing.getLength() == target.getLength();
        }
        if (existingType != targetType) {
            return false;
        }
        if (isFractionalSecondType(existingType)) {
            // A fractional-second primitive is always a ScalarType, and its SCALE is the
            // stored precision: TIMESTAMPTZ(0) and TIMESTAMPTZ(6) share the primitive but
            // not the digits they keep.
            return ((ScalarType) existing).getScalarScale() == ((ScalarType) target).getScalarScale();
        }
        return true;
    }

    /**
     * Whether one primitive carries a fractional-second SCALE (see spmColumnTypeMatches).
     *
     * @param type the primitive type
     * @return whether its scale decides the stored precision
     */
    private static boolean isFractionalSecondType(PrimitiveType type) {
        return type == PrimitiveType.TIMESTAMPTZ
                || type == PrimitiveType.DATETIMEV2
                || type == PrimitiveType.TIMEV2;
    }

    /** The two spellings of the unlimited string type (see spmColumnTypeMatches). */
    private static boolean isStringType(PrimitiveType type) {
        return type == PrimitiveType.STRING || type == PrimitiveType.VARCHAR;
    }

    /** Idempotently creates just the requested SPM table. */
    private static void createSpmTable(String tableName) throws UserException {
        String sql = switch (tableName) {
            case InternalSchema.SPM_BASELINES_TBL_NAME -> getSpmBaselinesCreateSql();
            case InternalSchema.SPM_BASELINES_SEQ_TBL_NAME -> getSpmBaselinesSeqCreateSql();
            case InternalSchema.SPM_BASELINES_HWM_TBL_NAME -> getSpmBaselinesHwmCreateSql();
            default -> throw new IllegalArgumentException("Unknown SPM table " + tableName);
        };
        createTable(sql);
    }

    private static String getStatisticsCreateSql(String tableName, List<String> uniqueKeys) throws UserException {
        String catalogName = InternalCatalog.INTERNAL_CATALOG_NAME;
        String dbName = FeConstants.INTERNAL_DB_NAME;
        int bucketNum = StatisticConstants.STATISTIC_TABLE_BUCKET_COUNT;
        Map<String, String> properties = new HashMap<String, String>() {
            {
                put(PropertyAnalyzer.PROPERTIES_REPLICATION_NUM, String.valueOf(
                        Math.max(1, Config.min_replication_num_per_tablet)));
            }
        };
        return getStatisticsCreateSql(catalogName, dbName, tableName, uniqueKeys, bucketNum, properties);
    }

    private static String getStatisticsCreateSql(String catalogName, String dbName, String tableName,
            List<String> uniqueKeys, int bucketNum,
            Map<String, String> properties) throws UserException {

        StringBuilder uniqueKeyStr = new StringBuilder();
        for (String key : uniqueKeys) {
            if (uniqueKeyStr.length() > 0) {
                uniqueKeyStr.append(", ");
            }
            uniqueKeyStr.append("`").append(key).append("`");
        }

        String template =
                "CREATE TABLE IF NOT EXISTS `%s`.`%s`.`%s` (\n"
                        + "%s\n"
                        + ") ENGINE = olap\n"
                        + "UNIQUE KEY(%s)\n"
                        + "COMMENT \"Doris internal statistics table, DO NOT MODIFY IT\"\n"
                        + "DISTRIBUTED BY HASH(%s)\n"
                        + "BUCKETS %d\n"
                        + "PROPERTIES (%s)";

        return String.format(template, catalogName, dbName, tableName,
                generateColumnDefinitions(InternalSchema.getCopiedSchema(tableName)), uniqueKeyStr, uniqueKeyStr,
                bucketNum, getPropertyStr(properties));
    }

    private static String getAuditLogCreateSql() throws UserException {
        String catalogName = InternalCatalog.INTERNAL_CATALOG_NAME;
        String dbName = FeConstants.INTERNAL_DB_NAME;
        String tableName = AuditLoader.AUDIT_LOG_TABLE;

        Map<String, String> properties = new HashMap<String, String>() {
            {
                put("dynamic_partition.time_unit", "DAY");
                put("dynamic_partition.start", "-30");
                put("dynamic_partition.end", "3");
                put("dynamic_partition.prefix", "p");
                put("dynamic_partition.buckets", "2");
                put("dynamic_partition.enable", "true");
                put("replication_num", String.valueOf(Math.max(1,
                        Config.min_replication_num_per_tablet)));
            }
        };

        String template =
                "CREATE TABLE IF NOT EXISTS `%s`.`%s`.`%s` (\n"
                        + "%s\n"
                        + ") ENGINE = olap\n"
                        + "DUPLICATE KEY(`query_id`, `time`, `client_ip`)\n"
                        + "COMMENT \"Doris internal audit table, DO NOT MODIFY IT\"\n"
                        + "PARTITION BY RANGE(`time`)\n"
                        + "(\n"
                        + "\n"
                        + ")\n"
                        + "DISTRIBUTED BY HASH(`query_id`)\n"
                        + "BUCKETS 2\n"
                        + "PROPERTIES (%s)";
        return String.format(template, catalogName, dbName, tableName,
                generateColumnDefinitions(InternalSchema.getCopiedSchema(tableName)), getPropertyStr(properties));
    }

    private static String getSpmBaselinesCreateSql() throws UserException {
        String catalogName = InternalCatalog.INTERNAL_CATALOG_NAME;
        String dbName = FeConstants.INTERNAL_DB_NAME;
        String tableName = InternalSchema.SPM_BASELINES_TBL_NAME;

        Map<String, String> properties = new HashMap<String, String>() {
            {
                put(PropertyAnalyzer.PROPERTIES_REPLICATION_NUM, String.valueOf(
                        Math.max(1, Config.min_replication_num_per_tablet)));
            }
        };

        String template =
                "CREATE TABLE IF NOT EXISTS `%s`.`%s`.`%s` (\n"
                        + "%s\n"
                        + ") ENGINE = olap\n"
                        + "DUPLICATE KEY(`id`)\n"
                        + "COMMENT \"Doris internal SPM baselines table, DO NOT MODIFY IT\"\n"
                        + "DISTRIBUTED BY HASH(`id`)\n"
                        + "BUCKETS 10\n"
                        + "PROPERTIES (%s)";
        return String.format(template, catalogName, dbName, tableName,
                generateColumnDefinitions(InternalSchema.getCopiedSchema(tableName)), getPropertyStr(properties));
    }

    /**
     * CREATE SQL of the SPM baseline id sequence table: append-only rows (id = 1) whose
     * MAX(last_id) is the id high-water mark of the create path. It must survive a DROP
     * of the baseline that held the highest id - the baselines table's own MAX(id) falls
     * back with the row, and a reused id would let a delayed DROP-by-id retry remove a
     * DIFFERENT baseline (see InternalSchema#SPM_BASELINES_SEQ_TBL_NAME).
     */
    private static String getSpmBaselinesSeqCreateSql() throws UserException {
        String catalogName = InternalCatalog.INTERNAL_CATALOG_NAME;
        String dbName = FeConstants.INTERNAL_DB_NAME;
        String tableName = InternalSchema.SPM_BASELINES_SEQ_TBL_NAME;

        Map<String, String> properties = new HashMap<String, String>() {
            {
                put(PropertyAnalyzer.PROPERTIES_REPLICATION_NUM, String.valueOf(
                        Math.max(1, Config.min_replication_num_per_tablet)));
            }
        };

        String template =
                "CREATE TABLE IF NOT EXISTS `%s`.`%s`.`%s` (\n"
                        + "%s\n"
                        + ") ENGINE = olap\n"
                        + "DUPLICATE KEY(`id`)\n"
                        + "COMMENT \"Doris internal SPM baseline id sequence table, DO NOT MODIFY IT\"\n"
                        + "DISTRIBUTED BY HASH(`id`)\n"
                        + "BUCKETS 1\n"
                        + "PROPERTIES (%s)";
        return String.format(template, catalogName, dbName, tableName,
                generateColumnDefinitions(InternalSchema.getCopiedSchema(tableName)), getPropertyStr(properties));
    }

    /**
     * CREATE SQL of the COMPACT SPM baseline id high-water-mark table:
     * append-only rows carrying the newest allocated id, pruned after every
     * write. It answers the id watermark read in one bounded scan however many creates
     * the cluster has served (see InternalSchema#SPM_BASELINES_HWM_TBL_NAME).
     */
    private static String getSpmBaselinesHwmCreateSql() throws UserException {
        String catalogName = InternalCatalog.INTERNAL_CATALOG_NAME;
        String dbName = FeConstants.INTERNAL_DB_NAME;
        String tableName = InternalSchema.SPM_BASELINES_HWM_TBL_NAME;

        Map<String, String> properties = new HashMap<String, String>() {
            {
                put(PropertyAnalyzer.PROPERTIES_REPLICATION_NUM, String.valueOf(
                        Math.max(1, Config.min_replication_num_per_tablet)));
            }
        };

        String template =
                "CREATE TABLE IF NOT EXISTS `%s`.`%s`.`%s` (\n"
                        + "%s\n"
                        + ") ENGINE = olap\n"
                        + "DUPLICATE KEY(`watermark`)\n"
                        + "COMMENT \"Doris internal SPM baseline id high-water mark table,"
                        + " DO NOT MODIFY IT\"\n"
                        + "DISTRIBUTED BY HASH(`watermark`)\n"
                        + "BUCKETS 1\n"
                        + "PROPERTIES (%s)";
        return String.format(template, catalogName, dbName, tableName,
                generateColumnDefinitions(InternalSchema.getCopiedSchema(tableName)), getPropertyStr(properties));
    }


    private static String getPropertyStr(Map<String, String> properties) {
        StringBuilder propertiesStr = new StringBuilder();
        for (Map.Entry<String, String> entry : properties.entrySet()) {
            if (propertiesStr.length() > 0) {
                propertiesStr.append(", ");
            }
            propertiesStr.append("\"").append(entry.getKey()).append("\" = \"").append(entry.getValue()).append("\"");
        }
        return propertiesStr.toString();
    }

    private static String generateColumnDefinitions(List<ColumnDef> schema) {
        StringBuilder sb = new StringBuilder();
        for (ColumnDef column : schema) {
            sb.append("  `").append(column.getName()).append("` ")
                    .append(column.getType().toSql())
                    .append(column.isAllowNull() ? " NULL" : " NOT NULL")
                    .append(" COMMENT \"\",\n");
        }
        if (!schema.isEmpty()) {
            sb.setLength(sb.length() - 2);
        }
        return sb.toString();
    }

    private static void createTable(String sql) {
        try (AutoCloseConnectContext r = StatisticsUtil.buildConnectContext(false)) {
            NereidsParser nereidsParser = new NereidsParser();
            LogicalPlan parsed = nereidsParser.parseSingle(sql);
            StmtExecutor stmtExecutor = new StmtExecutor(r.connectContext, sql);
            if (parsed instanceof CreateTableCommand) {
                ((CreateTableCommand) parsed).run(r.connectContext, stmtExecutor);
            }
        } catch (Exception e) {
            LOG.info("Failed to create table {}. Reason {}", sql, e.getMessage());
        }
    }

    @VisibleForTesting
    public static void createDb() {
        CreateDatabaseCommand command = new CreateDatabaseCommand(true,
                new DbName("internal", FeConstants.INTERNAL_DB_NAME), null);
        try {
            Env.getCurrentEnv().createDb(command);
        } catch (DdlException e) {
            LOG.warn("Failed to create database: {}, will try again later",
                    FeConstants.INTERNAL_DB_NAME, e);
        }
    }


    private boolean created() {
        // 1. check database exist
        Optional<Database> optionalDatabase =
                Env.getCurrentEnv().getInternalCatalog()
                        .getDb(FeConstants.INTERNAL_DB_NAME);
        if (!optionalDatabase.isPresent()) {
            return false;
        }
        Database db = optionalDatabase.get();
        Optional<Table> optionalTable = db.getTable(StatisticConstants.TABLE_STATISTIC_TBL_NAME);
        if (!optionalTable.isPresent()) {
            return false;
        }

        // 2. check statistic tables
        Table statsTbl = optionalTable.get();
        Optional<Column> optionalColumn =
                statsTbl.fullSchema.stream().filter(c -> c.getName().equals("count")).findFirst();
        if (!optionalColumn.isPresent() || !optionalColumn.get().isAllowNull()) {
            try {
                Env.getCurrentEnv().getInternalCatalog()
                        .dropTable(StatisticConstants.DB_NAME, StatisticConstants.TABLE_STATISTIC_TBL_NAME,
                                false, false, false, true, false, true);
            } catch (Exception e) {
                LOG.warn("Failed to drop outdated table", e);
            }
            return false;
        }
        optionalTable = db.getTable(StatisticConstants.PARTITION_STATISTIC_TBL_NAME);
        if (!optionalTable.isPresent()) {
            return false;
        }

        // 3. check audit table
        optionalTable = db.getTable(AuditLoader.AUDIT_LOG_TABLE);
        if (!optionalTable.isPresent()) {
            return false;
        }

        return alterAuditSchemaIfNeeded((OlapTable) optionalTable.get());
    }

    /**
     * Whether the SPM baselines internal table is absent. The SPM initialization
     * loop retries missing tables independently of legacy initialization.
     *
     * @param db the internal schema database
     * @return true when spm_baselines does not exist yet
     */
    @VisibleForTesting
    static boolean isSpmBaselinesTableMissing(Database db) {
        return !db.getTable(InternalSchema.SPM_BASELINES_TBL_NAME).isPresent();
    }


    /**
     * Whether the SPM baseline id sequence internal table is absent. Package-visible for
     * the upgrade test, exactly like isSpmBaselinesTableMissing.
     *
     * @param db the internal schema database
     * @return true when spm_baselines_seq does not exist yet
     */
    @VisibleForTesting
    static boolean isSpmBaselinesSeqTableMissing(Database db) {
        return !db.getTable(InternalSchema.SPM_BASELINES_SEQ_TBL_NAME).isPresent();
    }

    /**
     * Whether the compact SPM id high-water-mark internal table is absent. Package-visible
     * for the upgrade test, exactly like isSpmBaselinesTableMissing.
     *
     * @param db the internal schema database
     * @return true when spm_baselines_hwm does not exist yet
     */
    @VisibleForTesting
    static boolean isSpmBaselinesHwmTableMissing(Database db) {
        return !db.getTable(InternalSchema.SPM_BASELINES_HWM_TBL_NAME).isPresent();
    }


    @VisibleForTesting
    public static boolean alterAuditSchemaIfNeeded(OlapTable auditTable) {
        List<String> currentColumnNames = auditTable.getBaseSchema().stream()
                .map(Column::getName)
                .map(String::toLowerCase)
                .collect(Collectors.toList());
        List<AlterTableOp> alterOps = getAuditTableAlterOps(currentColumnNames, InternalSchema.AUDIT_SCHEMA);
        if (alterOps.isEmpty()) {
            return true;
        }
        TableNameInfo auditTableName = new TableNameInfo(InternalCatalog.INTERNAL_CATALOG_NAME,
                FeConstants.INTERNAL_DB_NAME, AuditLoader.AUDIT_LOG_TABLE);
        AlterTableCommand alterTableCommand = new AlterTableCommand(auditTableName, alterOps);
        // A schema change that rewrites the table creates a replica on a backend for every tablet, and in cloud
        // mode the backend comes from the compute group of the session. This daemon thread has no session.
        try (AutoCloseConnectContext r = StatisticsUtil.buildConnectContext(false)) {
            Env.getCurrentEnv().alterTable(alterTableCommand);
        } catch (Exception e) {
            LOG.warn("Failed to alter audit table schema", e);
            return false;
        }
        return true;
    }

    /**
     * The ops that bring an audit table whose columns are {@code currentColumnNames} (in lower case) to
     * {@code expectedSchema}, keeping the columns it has beyond the schema at the end; none when it is there.
     *
     * When the columns the table has of the schema are in the schema's order and come before any other column, as
     * in a table an earlier release created when the releases since only added columns, each missing column is
     * added right after the column before it in the schema: a light schema change, which rewrites nothing.
     * Otherwise the missing columns are appended and the table is reordered, which rewrites it.
     */
    @VisibleForTesting
    public static List<AlterTableOp> getAuditTableAlterOps(List<String> currentColumnNames,
            List<ColumnDef> expectedSchema) {
        List<String> expectedColumnNames = expectedSchema.stream()
                .map(ColumnDef::getName)
                .map(String::toLowerCase)
                .collect(Collectors.toList());
        // check if all expected columns are exists and in the right order
        if (currentColumnNames.size() >= expectedColumnNames.size()
                && expectedColumnNames.equals(currentColumnNames.subList(0, expectedColumnNames.size()))) {
            return Collections.emptyList();
        }

        List<String> presentColumnNames = expectedColumnNames.stream()
                .filter(currentColumnNames::contains)
                .collect(Collectors.toList());
        // With the first column of the schema there, every missing column has a column before it to follow: one
        // the table has, or one an earlier op of the same ALTER adds.
        if (currentColumnNames.contains(expectedColumnNames.get(0))
                && presentColumnNames.equals(currentColumnNames.subList(0, presentColumnNames.size()))) {
            List<AlterTableOp> addColumnOps = Lists.newArrayList();
            for (int i = 1; i < expectedSchema.size(); i++) {
                if (!presentColumnNames.contains(expectedColumnNames.get(i))) {
                    ColumnDefinition columnDefinition = expectedSchema.get(i).translateToColumnDefinition();
                    AddColumnOp addColumnOp = new AddColumnOp(columnDefinition,
                            new ColumnPosition(expectedSchema.get(i - 1).getName()), null, null);
                    addColumnOp.setColumn(columnDefinition.translateToCatalogStyleForSchemaChange());
                    addColumnOps.add(addColumnOp);
                }
            }
            return addColumnOps;
        }

        List<AlterTableOp> alterClauses = Lists.newArrayList();
        // add new columns
        List<Column> addColumns = Lists.newArrayList();
        for (ColumnDef expected : expectedSchema) {
            if (!currentColumnNames.contains(expected.getName().toLowerCase())) {
                addColumns.add(new Column(expected.getName(), expected.getType(), expected.isAllowNull()));
            }
        }
        if (!addColumns.isEmpty()) {
            AddColumnsOp addColumnsOp = new AddColumnsOp(null, Maps.newHashMap(), addColumns);
            alterClauses.add(addColumnsOp);
        }
        // reorder columns
        List<String> removedColumnNames = Lists.newArrayList(currentColumnNames);
        removedColumnNames.removeAll(expectedColumnNames);
        List<String> newColumnOrders = Lists.newArrayList(expectedColumnNames);
        newColumnOrders.addAll(removedColumnNames);
        ReorderColumnsOp reorderColumnsOp = new ReorderColumnsOp(newColumnOrders, null, Maps.newHashMap());
        alterClauses.add(reorderColumnsOp);
        return alterClauses;
    }

    public static boolean isStatsTableSchemaValid() {
        return StatsTableSchemaValid;
    }
}
