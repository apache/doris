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

package org.apache.doris.statistics.util;

import org.apache.doris.analysis.BoolLiteral;
import org.apache.doris.analysis.DateLiteralUtils;
import org.apache.doris.analysis.DecimalLiteral;
import org.apache.doris.analysis.DecimalLiteralUtils;
import org.apache.doris.analysis.FloatLiteral;
import org.apache.doris.analysis.IntLiteral;
import org.apache.doris.analysis.LargeIntLiteral;
import org.apache.doris.analysis.LiteralExpr;
import org.apache.doris.analysis.SetType;
import org.apache.doris.analysis.StringLiteral;
import org.apache.doris.analysis.UserIdentity;
import org.apache.doris.analysis.VariableExpr;
import org.apache.doris.catalog.AggStateType;
import org.apache.doris.catalog.ArrayType;
import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.DatabaseIf;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.InternalSchemaInitializer;
import org.apache.doris.catalog.KeysType;
import org.apache.doris.catalog.MapType;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.catalog.Partition;
import org.apache.doris.catalog.PrimitiveType;
import org.apache.doris.catalog.ScalarType;
import org.apache.doris.catalog.StructType;
import org.apache.doris.catalog.TableIf;
import org.apache.doris.catalog.Type;
import org.apache.doris.catalog.info.TableNameInfo;
import org.apache.doris.cloud.qe.ComputeGroupException;
import org.apache.doris.cloud.system.CloudSystemInfoService;
import org.apache.doris.common.AnalysisException;
import org.apache.doris.common.Config;
import org.apache.doris.common.FeConstants;
import org.apache.doris.common.Pair;
import org.apache.doris.common.util.TimeUtils;
import org.apache.doris.datasource.CatalogIf;
import org.apache.doris.datasource.InternalCatalog;
import org.apache.doris.datasource.plugin.PluginDrivenExternalTable;
import org.apache.doris.nereids.trees.expressions.literal.DateTimeLiteral;
import org.apache.doris.nereids.trees.expressions.literal.IPv4Literal;
import org.apache.doris.nereids.trees.expressions.literal.IPv6Literal;
import org.apache.doris.nereids.trees.expressions.literal.Literal;
import org.apache.doris.nereids.trees.expressions.literal.TimestampTzLiteral;
import org.apache.doris.nereids.trees.expressions.literal.UuidLiteral;
import org.apache.doris.nereids.trees.expressions.literal.VarcharLiteral;
import org.apache.doris.nereids.types.DataType;
import org.apache.doris.nereids.util.AggregateUtils;
import org.apache.doris.qe.AuditLogHelper;
import org.apache.doris.qe.AutoCloseConnectContext;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.qe.GlobalVariable;
import org.apache.doris.qe.QueryState;
import org.apache.doris.qe.SessionVariable;
import org.apache.doris.qe.SqlModeHelper;
import org.apache.doris.qe.StmtExecutor;
import org.apache.doris.qe.VariableMgr;
import org.apache.doris.rpc.RpcException;
import org.apache.doris.statistics.StatisticConstants;
import org.apache.doris.statistics.analysis.AnalysisInfo;
import org.apache.doris.statistics.analysis.AnalysisManager;
import org.apache.doris.statistics.analysis.ColStatsMeta;
import org.apache.doris.statistics.analysis.TableStatsMeta;
import org.apache.doris.statistics.model.ColumnStatistic;
import org.apache.doris.statistics.model.Histogram;
import org.apache.doris.statistics.model.PartitionColumnStatistic;
import org.apache.doris.statistics.repository.ResultRow;

import com.google.common.base.Preconditions;
import com.google.common.collect.Maps;
import org.apache.commons.collections4.CollectionUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.text.StringSubstitutor;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.io.IOException;
import java.text.SimpleDateFormat;
import java.time.LocalTime;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeParseException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.Date;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentMap;
import java.util.stream.Collectors;

public class StatisticsUtil {
    private static final Logger LOG = LogManager.getLogger(StatisticsUtil.class);

    private static final String DATE_FORMAT = "yyyy-MM-dd HH:mm:ss";
    public static final int UPDATED_PARTITION_THRESHOLD = 3;

    public static List<ResultRow> executeQuery(String template, Map<String, String> params) {
        return executeQuery(template, params, getAnalyzeTimeout());
    }

    /**
     * Same as {@link #executeQuery(String, Map)} but with an explicit statement timeout.
     * The temporary context otherwise inherits the analyze timeout (12h by default), which
     * is far too long for a latency-sensitive internal read such as the SPM baseline /
     * checkpoint lookup that must fail fast and retry later.
     *
     * @param timeoutSeconds the statement timeout in seconds
     */
    public static List<ResultRow> executeQuery(String template, Map<String, String> params,
            int timeoutSeconds) {
        StringSubstitutor stringSubstitutor = sqlSubstitutor(params);
        String sql = stringSubstitutor.replace(template);
        return execStatisticQuery(sql, true, timeoutSeconds);
    }

    /** Executes a persistence read without treating an unavailable compute group as an empty table. */
    public static List<ResultRow> executeQueryWithFreshCloudVersions(String template,
            Map<String, String> params, int timeoutSeconds) throws Exception {
        String sql = sqlSubstitutor(params).replace(template);
        return execStatisticQueryOrThrow(sql, timeoutSeconds, true);
    }

    /** Executes a persistence write, including its source scans, against fresh cloud versions. */
    public static QueryState execUpdateWithFreshCloudVersions(String template,
            Map<String, String> params, int timeoutSeconds) throws Exception {
        return execUpdate(sqlSubstitutor(params).replace(template), timeoutSeconds, true);
    }

    /**
     * Runs one parameterized internal write; the returned state carries the AFFECTED ROW
     * count - a conditional {@code INSERT ... SELECT ... WHERE ...} that matches no row
     * reports SQL OK with 0 affected rows, which is the only way a caller can tell "the
     * statement wrote nothing" from "the row is written but not yet readable" (see
     * BaselineManager's status flip).
     */
    public static QueryState execUpdate(String template, Map<String, String> params) throws Exception {
        StringSubstitutor stringSubstitutor = sqlSubstitutor(params);
        String sql = stringSubstitutor.replace(template);
        return execUpdate(sql);
    }

    /**
     * Same as {@link #execUpdate(String, Map)} with an explicit statement timeout: the
     * temporary context otherwise inherits the analyze timeout (12h by default), which is
     * far too long for a latency-sensitive internal write such as the SPM capture
     * checkpoint - a stalled tablet / BE would block the writing cycle instead of failing
     * fast and being retried by the next cycle.
     *
     * @param timeoutSeconds the statement timeout in seconds
     */
    public static QueryState execUpdate(String template, Map<String, String> params,
            int timeoutSeconds) throws Exception {
        StringSubstitutor stringSubstitutor = sqlSubstitutor(params);
        String sql = stringSubstitutor.replace(template);
        return execUpdate(sql, timeoutSeconds);
    }

    /**
     * The substitutor of every parameterized internal statement: substitution is DISABLED
     * INSIDE replacement VALUES. A value is SQL text (an escaped bind_sql / plan_sql) and
     * may legitimately contain the template syntax - "SELECT k AS `${id}` FROM t" keeps
     * that alias in its canonical digest - while the parameter map ALSO defines id: the
     * default recursive expansion replaced the alias with the numeric allocated id inside
     * bind SQL, digest and plan SQL, so the visibility confirmation compared the original
     * digest against the corrupted row and CREATE failed; a value containing
     * ${bindSqlDigest} could even cause a substitution cycle. The bytes of a value belong
     * to the caller (escaping is the caller's job), never to the renderer.
     */
    private static StringSubstitutor sqlSubstitutor(Map<String, String> params) {
        StringSubstitutor substitutor = new StringSubstitutor(params);
        substitutor.setDisableSubstitutionInValues(true);
        return substitutor;
    }

    public static List<ResultRow> execStatisticQuery(String sql) {
        return execStatisticQuery(sql, false);
    }

    public static List<ResultRow> execStatisticQuery(String sql, boolean enableFileCache) {
        return execStatisticQuery(sql, enableFileCache, getAnalyzeTimeout());
    }

    /** Same as {@link #execStatisticQuery(String, boolean)} with an explicit timeout. */
    public static List<ResultRow> execStatisticQuery(String sql, boolean enableFileCache,
            int timeoutSeconds) {
        if (!FeConstants.enableInternalSchemaDb) {
            return Collections.emptyList();
        }
        boolean useFileCacheForStat = (enableFileCache && Config.allow_analyze_statistics_info_polluting_file_cache);
        try (AutoCloseConnectContext r = StatisticsUtil.buildConnectContext(useFileCacheForStat, timeoutSeconds)) {
            if (Config.isCloudMode()) {
                try {
                    r.connectContext.getCloudCluster();
                } catch (ComputeGroupException e) {
                    LOG.warn("failed to connect to cloud cluster", e);
                    return Collections.emptyList();
                }
            }
            StmtExecutor stmtExecutor = new StmtExecutor(r.connectContext, sql);
            return stmtExecutor.executeInternalQuery();
        }
    }

    /**
     * Like {@link #execStatisticQuery(String)}, but an environment in which the query can not be run
     * at all (the internal schema database is disabled, or the cloud compute group is unreachable) is
     * reported as a failure instead of as an empty result. A caller which takes a decision from the
     * rows - e.g. "there is nothing stored" - must not mistake an unreadable table for an empty one.
     */
    public static List<ResultRow> execStatisticQueryOrThrow(String sql) throws Exception {
        return execStatisticQueryOrThrow(sql, getAnalyzeTimeout(), false);
    }

    private static List<ResultRow> execStatisticQueryOrThrow(String sql, int timeoutSeconds,
            boolean freshCloudVersions) throws Exception {
        if (!FeConstants.enableInternalSchemaDb) {
            throw new IllegalStateException("the internal schema database is disabled");
        }
        try (AutoCloseConnectContext r = StatisticsUtil.buildConnectContext(false, timeoutSeconds)) {
            if (Config.isCloudMode()) {
                // throws ComputeGroupException when no compute group is reachable
                r.connectContext.getCloudCluster();
                if (freshCloudVersions) {
                    disableCloudVersionCache(r.connectContext);
                }
            }
            StmtExecutor stmtExecutor = new StmtExecutor(r.connectContext, sql);
            return stmtExecutor.executeInternalQuery();
        }
    }

    public static QueryState execUpdate(String sql) throws Exception {
        return execUpdate(sql, getAnalyzeTimeout());
    }

    /** Same as {@link #execUpdate(String)} with an explicit statement timeout. */
    public static QueryState execUpdate(String sql, int timeoutSeconds) throws Exception {
        return execUpdate(sql, timeoutSeconds, false);
    }

    private static QueryState execUpdate(String sql, int timeoutSeconds, boolean freshCloudVersions)
            throws Exception {
        StmtExecutor stmtExecutor = null;
        AutoCloseConnectContext r = StatisticsUtil.buildConnectContext(false, timeoutSeconds);
        try {
            if (freshCloudVersions && Config.isCloudMode()) {
                r.connectContext.getCloudCluster();
                disableCloudVersionCache(r.connectContext);
            }
            stmtExecutor = new StmtExecutor(r.connectContext, sql);
            stmtExecutor.execute();
            QueryState state = r.connectContext.getState();
            if (state.getStateType().equals(QueryState.MysqlStateType.ERR)) {
                throw new Exception(state.getErrorMessage());
            }
            return state;
        } finally {
            r.close();
            if (stmtExecutor != null) {
                AuditLogHelper.logAuditLog(r.connectContext, stmtExecutor.getOriginStmt().originStmt,
                        stmtExecutor.getParsedStmt(), stmtExecutor.getQueryStatisticsForAuditLog(), true);
            }
        }
    }

    private static void disableCloudVersionCache(ConnectContext ctx) {
        SessionVariable session = ctx.getSessionVariable();
        session.cloudPartitionVersionCacheTtlMs = 0;
        session.cloudTableVersionCacheTtlMs = 0;
    }

    public static ColumnStatistic deserializeToColumnStatistics(List<ResultRow> resultBatches) {
        if (CollectionUtils.isEmpty(resultBatches)) {
            return null;
        }
        return ColumnStatistic.fromResultRowList(resultBatches);
    }

    public static List<Histogram> deserializeToHistogramStatistics(List<ResultRow> resultBatches) {
        return resultBatches.stream().map(Histogram::fromResultRow).collect(Collectors.toList());
    }

    public static PartitionColumnStatistic deserializeToPartitionStatistics(List<ResultRow> resultBatches)
            throws IOException {
        if (CollectionUtils.isEmpty(resultBatches)) {
            return null;
        }
        return PartitionColumnStatistic.fromResultRow(resultBatches);
    }

    public static AutoCloseConnectContext buildConnectContext(boolean useFileCacheForStat) {
        return buildConnectContext(useFileCacheForStat, getAnalyzeTimeout());
    }

    /**
     * Same as {@link #buildConnectContext(boolean)} with an explicit statement timeout:
     * latency-sensitive internal readers (SPM baselines / capture checkpoint) pass a short
     * one so an unavailable tablet / BE fails fast and can be retried by the caller.
     */
    public static AutoCloseConnectContext buildConnectContext(boolean useFileCacheForStat,
            int timeoutSeconds) {
        ConnectContext connectContext = new ConnectContext();
        connectContext.getState().setInternal(true);
        SessionVariable sessionVariable = connectContext.getSessionVariable();
        sessionVariable.setMaxExecMemByte(Config.statistics_sql_mem_limit_in_bytes);
        sessionVariable.cpuResourceLimit = Config.cpu_resource_limit_per_analyze_task;
        // every internal statement quotes its values with escapeSQL, which relies on the backslash
        // escapes of the standard sql mode; the global default may include NO_BACKSLASH_ESCAPES, which
        // would store the doubled backslashes verbatim (a pinned structure would no longer match its
        // live query after a restart)
        sessionVariable.setSqlMode(sessionVariable.getSqlMode() & ~SqlModeHelper.MODE_NO_BACKSLASH_ESCAPES);
        sessionVariable.setEnableInsertStrict(true);
        sessionVariable.setInsertMaxFilterRatio(1.0);
        sessionVariable.enablePageCache = false;
        sessionVariable.enableProfile = Config.enable_profile_when_analyze;
        sessionVariable.parallelExecInstanceNum = Config.statistics_sql_parallel_exec_instance_num;
        sessionVariable.parallelPipelineTaskNum = Config.statistics_sql_parallel_exec_instance_num;
        int maxScannersConcurrency = Config.statistics_sql_max_scanners_concurrency;
        if (maxScannersConcurrency > 0) {
            sessionVariable.setMaxScannersConcurrency(maxScannersConcurrency);
        }
        int maxFileScannersConcurrency = Config.statistics_sql_max_file_scanners_concurrency;
        if (maxFileScannersConcurrency > 0) {
            sessionVariable.maxFileScannersConcurrency = maxFileScannersConcurrency;
        }
        // Internal metadata queries must read complete row sets irrespective of GLOBAL defaults.
        sessionVariable.setSqlSelectLimit(Long.MAX_VALUE);
        sessionVariable.setDefaultOrderByLimit(-1);
        sessionVariable.setQueryTimeoutS(timeoutSeconds);
        sessionVariable.insertTimeoutS = timeoutSeconds;
        sessionVariable.enableFileCache = false;
        sessionVariable.forbidUnknownColStats = false;
        sessionVariable.enablePushDownMinMaxOnUnique = true;
        sessionVariable.forcePushDownZonemapMinMax = true;
        sessionVariable.enableUniqueKeyPartialUpdate = false;
        sessionVariable.enableMaterializedViewRewrite = false;
        sessionVariable.enableQueryCache = false;
        sessionVariable.enableSqlCache = false;
        connectContext.setEnv(Env.getCurrentEnv());
        connectContext.setDatabase(FeConstants.INTERNAL_DB_NAME);
        connectContext.setCurrentUserIdentity(UserIdentity.ADMIN);
        connectContext.setStartTime();
        if (Config.isCloudMode()) {
            AutoCloseConnectContext ctx = new AutoCloseConnectContext(connectContext);
            try {
                ctx.connectContext.getCloudCluster();
            } catch (ComputeGroupException e) {
                LOG.warn("failed to connect to cloud cluster", e);
                return ctx;
            }
            sessionVariable.disableFileCache = !useFileCacheForStat;
            return ctx;
        } else {
            return new AutoCloseConnectContext(connectContext);
        }
    }

    public static LiteralExpr readableValue(Type type, String columnValue) throws AnalysisException {
        Preconditions.checkArgument(type.isScalarType());
        ScalarType scalarType = (ScalarType) type;

        // check if default value is valid.
        // if not, some literal constructor will throw AnalysisException
        PrimitiveType primitiveType = scalarType.getPrimitiveType();
        switch (primitiveType) {
            case BOOLEAN:
                return new BoolLiteral(columnValue);
            case TINYINT:
            case SMALLINT:
            case INT:
            case BIGINT:
                return new IntLiteral(columnValue, type);
            case LARGEINT:
                return new LargeIntLiteral(columnValue);
            case FLOAT:
                // the min max value will loose precision when value type is double.
            case DOUBLE:
                return new FloatLiteral(columnValue);
            case DECIMALV2:
                // no need to check precision and scale, since V2 is fixed point
                return DecimalLiteralUtils.create(columnValue);
            case DECIMAL32:
            case DECIMAL64:
            case DECIMAL128:
            case DECIMAL256:
                DecimalLiteral decimalLiteral = DecimalLiteralUtils.create(columnValue);
                decimalLiteral.checkPrecisionAndScale(scalarType.getScalarPrecision(), scalarType.getScalarScale());
                return decimalLiteral;
            case DATE:
            case DATETIME:
            case DATEV2:
            case DATETIMEV2:
            case TIMESTAMP_NS:
            case TIMESTAMPTZ:
                return DateLiteralUtils.createLiteral(columnValue, type);
            case CHAR:
            case VARCHAR:
            case STRING:
                return new StringLiteral(columnValue);
            case IPV4:
                return new org.apache.doris.analysis.IPv4Literal(columnValue);
            case IPV6:
                return new org.apache.doris.analysis.IPv6Literal(columnValue);
            case UUID:
                return new org.apache.doris.analysis.UuidLiteral(columnValue);
            case HLL:
            case BITMAP:
            case ARRAY:
            case MAP:
            case STRUCT:
            default:
                throw new AnalysisException("Unsupported setting this type: " + type + " of min max value");
        }
    }

    public static double convertToDouble(Type type, String columnValue) throws AnalysisException {
        Preconditions.checkArgument(type.isScalarType());
        try {
            ScalarType scalarType = (ScalarType) type;

            // check if default value is valid.
            // if not, some literal constructor will throw AnalysisException
            PrimitiveType primitiveType = scalarType.getPrimitiveType();
            switch (primitiveType) {
                case BOOLEAN:
                    return Boolean.parseBoolean(columnValue) ? 1.0 : 0.0;
                case TINYINT:
                case SMALLINT:
                case INT:
                case BIGINT:
                case LARGEINT:
                case FLOAT:
                    // the min max value will loose precision when value type is double.
                case DOUBLE:
                case DECIMALV2:
                case DECIMAL32:
                case DECIMAL64:
                case DECIMAL128:
                case DECIMAL256:
                    return Double.parseDouble(columnValue);
                case DATE:
                case DATEV2:
                    org.apache.doris.nereids.trees.expressions.literal.DateLiteral literal =
                            new org.apache.doris.nereids.trees.expressions.literal.DateLiteral(columnValue);
                    return literal.getDouble();

                case DATETIMEV2:
                case TIMESTAMP_NS:
                case DATETIME:
                    DateTimeLiteral dateTimeLiteral = new DateTimeLiteral(columnValue);
                    return dateTimeLiteral.getDouble();
                case TIMESTAMPTZ:
                    TimestampTzLiteral timestampTzLiteral = new TimestampTzLiteral(columnValue);
                    return timestampTzLiteral.getDouble();
                case CHAR:
                case VARCHAR:
                case STRING:
                    VarcharLiteral varchar = new VarcharLiteral(columnValue);
                    return varchar.getDouble();
                case IPV4:
                    IPv4Literal ipv4 = new IPv4Literal(columnValue);
                    return ipv4.getDouble();
                case IPV6:
                    IPv6Literal ipv6 = new IPv6Literal(columnValue);
                    return ipv6.getDouble();
                case UUID:
                    UuidLiteral uuid = new UuidLiteral(columnValue);
                    return uuid.getDouble();
                case HLL:
                case BITMAP:
                case ARRAY:
                case MAP:
                case STRUCT:
                default:
                    throw new AnalysisException("Unsupported setting this type: " + type + " of min max value");
            }
        } catch (Exception e) {
            throw new AnalysisException(e.getMessage(), e);
        }

    }

    public static DBObjects convertTableNameToObjects(TableNameInfo tableNameInfo) {
        CatalogIf<? extends DatabaseIf<? extends TableIf>> catalogIf =
                Env.getCurrentEnv().getCatalogMgr().getCatalog(tableNameInfo.getCtl());
        if (catalogIf == null) {
            throw new IllegalStateException(String.format("Catalog:%s doesn't exist", tableNameInfo.getCtl()));
        }
        DatabaseIf<? extends TableIf> databaseIf = catalogIf.getDbNullable(tableNameInfo.getDb());
        if (databaseIf == null) {
            throw new IllegalStateException(String.format("DB:%s doesn't exist", tableNameInfo.getDb()));
        }
        TableIf tableIf = databaseIf.getTableNullable(tableNameInfo.getTbl());
        if (tableIf == null) {
            throw new IllegalStateException(String.format("Table:%s doesn't exist", tableNameInfo.getTbl()));
        }
        return new DBObjects(catalogIf, databaseIf, tableIf);
    }

    public static DBObjects convertIdToObjects(long catalogId, long dbId, long tblId) {
        return new DBObjects(findCatalog(catalogId), findDatabase(catalogId, dbId), findTable(catalogId, dbId, tblId));
    }

    public static Column findColumn(long catalogId, long dbId, long tblId, long idxId, String columnName) {
        CatalogIf<? extends DatabaseIf<? extends TableIf>> catalogIf =
                Env.getCurrentEnv().getCatalogMgr().getCatalog(catalogId);
        if (catalogIf == null) {
            return null;
        }
        DatabaseIf<? extends TableIf> db = catalogIf.getDb(dbId).orElse(null);
        if (db == null) {
            return null;
        }
        TableIf tblIf = db.getTable(tblId).orElse(null);
        if (tblIf == null) {
            return null;
        }
        if (idxId != -1) {
            if (tblIf instanceof OlapTable) {
                OlapTable olapTable = (OlapTable) tblIf;
                return olapTable.getIndexIdToMeta().get(idxId).getColumnByName(columnName);
            }
        }
        return tblIf.getColumn(columnName);
    }

    /**
     * Throw RuntimeException if table not exists.
     */
    @SuppressWarnings({"unchecked", "rawtypes"})
    public static TableIf findTable(String catalogName, String dbName, String tblName) {
        try {
            DatabaseIf db = findDatabase(catalogName, dbName);
            return db.getTableOrException(tblName,
                    t -> new RuntimeException("Table: " + t + " not exists"));
        } catch (Throwable t) {
            throw new RuntimeException("Table: `" + catalogName + "." + dbName + "." + tblName + "` not exists");
        }
    }

    public static TableIf findTable(long catalogId, long dbId, long tblId) {
        try {
            DatabaseIf<? extends TableIf> db = findDatabase(catalogId, dbId);
            return db.getTableOrException(tblId,
                    t -> new RuntimeException("Table: " + t + " not exists"));
        } catch (Throwable t) {
            throw new RuntimeException("Table: `" + catalogId + "." + dbId + "." + tblId + "` not exists");
        }
    }

    /**
     * Throw RuntimeException if database not exists.
     */
    @SuppressWarnings({"unchecked", "rawtypes"})
    private static DatabaseIf findDatabase(String catalogName, String dbName) throws Throwable {
        CatalogIf catalog = findCatalog(catalogName);
        return catalog.getDbOrException(dbName,
                d -> new RuntimeException("DB: " + d + " not exists"));
    }

    private static DatabaseIf<? extends TableIf> findDatabase(long catalogId, long dbId)  {
        CatalogIf<? extends DatabaseIf<? extends TableIf>> catalog = findCatalog(catalogId);
        return catalog.getDbOrException(dbId,
                d -> new RuntimeException("DB: " + d + " not exists"));
    }

    /**
     * Throw RuntimeException if catalog not exists.
     */
    @SuppressWarnings({"unchecked", "rawtypes"})
    public static CatalogIf findCatalog(String catalogName) {
        return Env.getCurrentEnv().getCatalogMgr()
                .getCatalogOrException(catalogName, c -> new RuntimeException("Catalog: " + c + " not exists"));
    }

    public static CatalogIf<? extends DatabaseIf<? extends TableIf>> findCatalog(long catalogId) {
        return Env.getCurrentEnv().getCatalogMgr().getCatalogOrException(catalogId,
                c -> new RuntimeException("Catalog: " + c + " not exists"));
    }

    public static boolean statsTblAvailable() {
        if (!InternalSchemaInitializer.isStatsTableSchemaValid()) {
            return false;
        }
        String dbName = FeConstants.INTERNAL_DB_NAME;
        List<OlapTable> statsTbls = new ArrayList<>();
        try {
            statsTbls.add(
                    (OlapTable) StatisticsUtil
                            .findTable(InternalCatalog.INTERNAL_CATALOG_NAME,
                                    dbName,
                                    StatisticConstants.TABLE_STATISTIC_TBL_NAME));
            // uncomment it when hist is available for user.
            // statsTbls.add(
            //         (OlapTable) StatisticsUtil
            //                 .findTable(InternalCatalog.INTERNAL_CATALOG_NAME,
            //                         dbName,
            //                         StatisticConstants.HISTOGRAM_TBL_NAME));
        } catch (Throwable t) {
            LOG.info("stat table does not exist, db_name: {}, table_name: {}", dbName,
                        StatisticConstants.TABLE_STATISTIC_TBL_NAME);
            return false;
        }
        if (Config.isCloudMode()) {
            if (!((CloudSystemInfoService) Env.getCurrentSystemInfo()).availableBackendsExists()) {
                LOG.info("there are no available backends");
                return false;
            }
            try (AutoCloseConnectContext r = buildConnectContext(false)) {
                try {
                    r.connectContext.getCloudCluster();
                } catch (ComputeGroupException e) {
                    LOG.warn("failed to connect to cloud cluster", e);
                    return false;
                }
                for (OlapTable table : statsTbls) {
                    for (Partition partition : table.getPartitions()) {
                        if (partition.getBaseIndex().getTablets().stream()
                                .anyMatch(t -> t.getNormalReplicaBackendIds().isEmpty())) {
                            return false;
                        }
                    }
                }
            }
        } else {
            for (OlapTable table : statsTbls) {
                for (Partition partition : table.getPartitions()) {
                    if (partition.getBaseIndex().getTablets().stream()
                            .anyMatch(t -> t.getNormalReplicaBackendIds().isEmpty())) {
                        return false;
                    }
                }
            }
        }
        return true;
    }

    public static String getReadableTime(long timeInMs) {
        if (timeInMs <= 0) {
            return "";
        }
        SimpleDateFormat format = new SimpleDateFormat(DATE_FORMAT);
        return format.format(new Date(timeInMs));
    }

    public static boolean isUnsupportedType(Type type) {
        if (ColumnStatistic.isUnsupportedType(type)) {
            return true;
        }
        return type instanceof ArrayType
                || type instanceof StructType
                || type instanceof MapType
                || type.isVariantType()
                || type instanceof AggStateType;
    }

    public static boolean canCollectColumn(Column c, TableIf table, boolean isSampleAnalyze, long indexId) {
        // Full analyze can collect all columns.
        if (!isSampleAnalyze) {
            return true;
        }
        // External table can collect all columns.
        if (!(table instanceof OlapTable)) {
            return true;
        }
        OlapTable olapTable = (OlapTable) table;
        // Skip agg table value columns
        KeysType keysType = olapTable.getIndexMetaByIndexId(indexId).getKeysType();
        if (KeysType.AGG_KEYS.equals(keysType) && !c.isKey()) {
            return false;
        }
        // Skip mor unique table value columns
        return !KeysType.UNIQUE_KEYS.equals(keysType) || olapTable.isUniqKeyMergeOnWrite() || c.isKey();
    }

    public static String quote(String str) {
        return "'" + str + "'";
    }

    public static String escapeSQL(String str) {
        if (str == null) {
            return null;
        }
        return str.replace("'", "''")
                .replace("\\", "\\\\");
    }

    public static String escapeColumnName(String str) {
        if (str == null) {
            return null;
        }
        return str.replace("`", "``");
    }

    public static boolean inAnalyzeTime(LocalTime now) {
        try {
            Pair<LocalTime, LocalTime> range = findConfigFromGlobalSessionVar();
            if (range == null) {
                return false;
            }
            LocalTime start = range.first;
            LocalTime end = range.second;
            if (start.isAfter(end) && (now.isAfter(start) || now.isBefore(end))) {
                return true;
            } else {
                return now.isAfter(start) && now.isBefore(end);
            }
        } catch (DateTimeParseException e) {
            LOG.warn("Parse analyze start/end time format fail", e);
            return true;
        }
    }

    private static Pair<LocalTime, LocalTime> findConfigFromGlobalSessionVar() {
        try {
            String startTime =
                    findConfigFromGlobalSessionVar(SessionVariable.AUTO_ANALYZE_START_TIME)
                            .autoAnalyzeStartTime;
            // For compatibility
            if (StringUtils.isEmpty(startTime)) {
                startTime = StatisticConstants.FULL_AUTO_ANALYZE_START_TIME;
            }
            String endTime = findConfigFromGlobalSessionVar(SessionVariable.AUTO_ANALYZE_END_TIME)
                    .autoAnalyzeEndTime;
            if (StringUtils.isEmpty(startTime)) {
                endTime = StatisticConstants.FULL_AUTO_ANALYZE_END_TIME;
            }
            DateTimeFormatter timeFormatter = DateTimeFormatter.ofPattern("HH:mm:ss");
            return Pair.of(LocalTime.parse(startTime, timeFormatter), LocalTime.parse(endTime, timeFormatter));
        } catch (Exception e) {
            return null;
        }
    }

    protected static SessionVariable findConfigFromGlobalSessionVar(String varName) throws Exception {
        SessionVariable sessionVariable =  VariableMgr.getDefaultSessionVariable();
        VariableExpr variableExpr = new VariableExpr(varName, SetType.GLOBAL);
        VariableMgr.getValue(sessionVariable, variableExpr);
        return sessionVariable;
    }

    public static boolean enableAutoAnalyze() {
        return VariableMgr.getDefaultSessionVariable().enableAutoAnalyze;
    }

    public static boolean enableAutoAnalyzeInternalCatalog() {
        try {
            return findConfigFromGlobalSessionVar(
                        SessionVariable.ENABLE_AUTO_ANALYZE_INTERNAL_CATALOG).enableAutoAnalyzeInternalCatalog;
        } catch (Exception e) {
            LOG.warn("Fail to get value of enable auto analyze internal catalog, return false by default", e);
        }
        return true;
    }

    public static boolean enablePartitionAnalyze() {
        try {
            return findConfigFromGlobalSessionVar(
                SessionVariable.ENABLE_PARTITION_ANALYZE).enablePartitionAnalyze;
        } catch (Exception e) {
            LOG.warn("Fail to get value of enable partition analyze, return false by default", e);
        }
        return false;
    }

    public static boolean isEnableHboInfoCollection() {
        try {
            return findConfigFromGlobalSessionVar(
                    SessionVariable.ENABLE_HBO_INFO_COLLECTION).isEnableHboInfoCollection();
        } catch (Exception e) {
            LOG.warn("Fail to get value of enable hbo optimization, return false by default", e);
        }
        return false;
    }

    public static int getInsertMergeCount() {
        try {
            return findConfigFromGlobalSessionVar(SessionVariable.STATS_INSERT_MERGE_ITEM_COUNT)
                    .statsInsertMergeItemCount;
        } catch (Exception e) {
            LOG.warn("Failed to get value of insert_merge_item_count, return default", e);
        }
        return StatisticConstants.INSERT_MERGE_ITEM_COUNT;
    }

    public static long getHugeTableSampleRows() {
        try {
            return findConfigFromGlobalSessionVar(SessionVariable.HUGE_TABLE_DEFAULT_SAMPLE_ROWS)
                    .hugeTableDefaultSampleRows;
        } catch (Exception e) {
            LOG.warn("Failed to get value of huge_table_default_sample_rows, return default", e);
        }
        return StatisticConstants.HUGE_TABLE_DEFAULT_SAMPLE_ROWS;
    }

    public static long getHugeTableLowerBoundSizeInBytes() {
        try {
            return findConfigFromGlobalSessionVar(SessionVariable.HUGE_TABLE_LOWER_BOUND_SIZE_IN_BYTES)
                    .hugeTableLowerBoundSizeInBytes;
        } catch (Exception e) {
            LOG.warn("Failed to get value of huge_table_lower_bound_size_in_bytes, return default", e);
        }
        return StatisticConstants.HUGE_TABLE_LOWER_BOUND_SIZE_IN_BYTES;
    }

    public static long getHugePartitionLowerBoundRows() {
        return GlobalVariable.hugePartitionLowerBoundRows;
    }

    public static int getPartitionAnalyzeBatchSize() {
        return GlobalVariable.partitionAnalyzeBatchSize;
    }

    public static long getExternalTableAutoAnalyzeIntervalInMillis() {
        try {
            return findConfigFromGlobalSessionVar(SessionVariable.EXTERNAL_TABLE_AUTO_ANALYZE_INTERVAL_IN_MILLIS)
                    .externalTableAutoAnalyzeIntervalInMillis;
        } catch (Exception e) {
            LOG.warn("Failed to get value of externalTableAutoAnalyzeIntervalInMillis, return default", e);
        }
        return StatisticConstants.EXTERNAL_TABLE_AUTO_ANALYZE_INTERVAL_IN_MILLIS;
    }

    public static long getTableStatsHealthThreshold() {
        try {
            return findConfigFromGlobalSessionVar(SessionVariable.TABLE_STATS_HEALTH_THRESHOLD)
                    .tableStatsHealthThreshold;
        } catch (Exception e) {
            LOG.warn("Failed to get value of table_stats_health_threshold, return default", e);
        }
        return StatisticConstants.TABLE_STATS_HEALTH_THRESHOLD;
    }

    public static int getAnalyzeTimeout() {
        try {
            return findConfigFromGlobalSessionVar(SessionVariable.ANALYZE_TIMEOUT)
                    .analyzeTimeoutS;
        } catch (Exception e) {
            LOG.warn("Failed to get value of table_stats_health_threshold, return default", e);
        }
        return StatisticConstants.ANALYZE_TIMEOUT_IN_SEC;
    }

    public static int getAutoAnalyzeTableWidthThreshold() {
        try {
            return findConfigFromGlobalSessionVar(SessionVariable.AUTO_ANALYZE_TABLE_WIDTH_THRESHOLD)
                    .autoAnalyzeTableWidthThreshold;
        } catch (Exception e) {
            LOG.warn("Failed to get value of auto_analyze_table_width_threshold, return default", e);
        }
        return StatisticConstants.AUTO_ANALYZE_TABLE_WIDTH_THRESHOLD;
    }

    public static int getPartitionSampleCount() {
        try {
            return findConfigFromGlobalSessionVar(SessionVariable.PARTITION_SAMPLE_COUNT).partitionSampleCount;
        } catch (Exception e) {
            LOG.warn("Fail to get value of partition_sample_count, return default", e);
        }
        return StatisticConstants.PARTITION_SAMPLE_COUNT;
    }

    public static long getPartitionSampleRowCount() {
        try {
            return findConfigFromGlobalSessionVar(SessionVariable.PARTITION_SAMPLE_ROW_COUNT).partitionSampleRowCount;
        } catch (Exception e) {
            LOG.warn("Fail to get value of partition_sample_row_count, return default", e);
        }
        return StatisticConstants.PARTITION_SAMPLE_ROW_COUNT;
    }

    /**
     * Check if the given column name is a materialized view column.
     * @param table
     * @param columnName
     * @return True for mv column.
     */
    public static boolean isMvColumn(TableIf table, String columnName) {
        return table instanceof OlapTable
                && table.getColumn(columnName).isMaterializedViewColumn();
    }

    public static boolean isEmptyTable(TableIf table, AnalysisInfo.AnalysisMethod method) {
        int waitRowCountReportedTime = 120;
        if (!(table instanceof OlapTable) || method.equals(AnalysisInfo.AnalysisMethod.FULL)) {
            return false;
        }
        OlapTable olapTable = (OlapTable) table;
        long rowCount = 0;
        for (int i = 0; i < waitRowCountReportedTime; i++) {
            rowCount = olapTable.getRowCountForIndex(olapTable.getBaseIndexId(), true);
            // rowCount == -1 means new table or first load row count not fully reported, need to wait.
            if (rowCount == -1) {
                try {
                    Thread.sleep(1000);
                } catch (InterruptedException e) {
                    LOG.info("Sleep interrupted.");
                }
                continue;
            }
            break;
        }
        return rowCount == 0;
    }

    public static boolean needAnalyzeColumn(TableIf table, Pair<String, String> column) {
        if (column == null) {
            return false;
        }
        if (!table.autoAnalyzeEnabled()) {
            return false;
        }
        AnalysisManager manager = Env.getServingEnv().getAnalysisManager();
        TableStatsMeta tableStatsStatus = manager.findTableStatsStatus(table.getId());
        // Table never been analyzed, need analyze.
        if (tableStatsStatus == null) {
            return true;
        } else {
            long ctlId = table.getDatabase().getCatalog().getId();
            //external catalog may have same table id. as the id is generated by genIdByName.
            if (ctlId != tableStatsStatus.ctlId) {
                return true;
            }
        }
        // User injected column stats, don't do auto analyze, avoid overwrite user injected stats.
        if (tableStatsStatus.userInjected) {
            return false;
        }
        ColStatsMeta columnStatsMeta = tableStatsStatus.findColumnStatsMeta(column.first, column.second);
        // Column never been analyzed, need analyze.
        if (columnStatsMeta == null) {
            return true;
        }
        // Partition table partition stats never been collected.
        if (StatisticsUtil.enablePartitionAnalyze() && table.isPartitionedTable()
                && columnStatsMeta.partitionUpdateRows == null) {
            return true;
        }
        if (table instanceof OlapTable) {
            OlapTable olapTable = (OlapTable) table;
            // 0. Check new partition first time loaded flag.
            if (tableStatsStatus.partitionChanged.get()) {
                return true;
            }
            // 1. Check row count.
            // TODO: One conner case. Last analyze row count is 0, but actually it's not 0 because isEmptyTable waiting.
            long currentRowCount = olapTable.getRowCount();
            long lastAnalyzeRowCount = columnStatsMeta.rowCount;
            // 1.1 Empty table -> non-empty table. Need analyze.
            if (currentRowCount != 0 && lastAnalyzeRowCount == 0) {
                return true;
            }
            // 1.2 Non-empty table -> empty table. Need analyze;
            if (currentRowCount == 0 && lastAnalyzeRowCount != 0) {
                return true;
            }
            // 1.3 Table is still empty. Not need to analyze. lastAnalyzeRowCount == 0 is always true here.
            if (currentRowCount == 0) {
                return false;
            }
            // 1.4 If row count changed more than the threshold, need analyze.
            // lastAnalyzeRowCount == 0 is always false here.
            double changeRate =
                    ((double) Math.abs(currentRowCount - lastAnalyzeRowCount) / lastAnalyzeRowCount) * 100.0;
            if (changeRate > (100 - StatisticsUtil.getTableStatsHealthThreshold())) {
                return true;
            }
            // 2. Check update rows.
            long currentUpdatedRows = tableStatsStatus.updatedRows.get();
            long lastAnalyzeUpdateRows = columnStatsMeta.updatedRows;
            changeRate = ((double) Math.abs(currentUpdatedRows - lastAnalyzeUpdateRows) / lastAnalyzeRowCount) * 100.0;
            if (changeRate > (100 - StatisticsUtil.getTableStatsHealthThreshold())) {
                return true;
            }
            // 3. Check partition
            return needAnalyzePartition(olapTable, tableStatsStatus, columnStatsMeta);
        } else {
            if (!StatisticsUtil.supportAutoAnalyze(table)) {
                return false;
            }
            // External is hard to calculate change rate, use time interval to control
            // analyze frequency.
            return System.currentTimeMillis()
                    - tableStatsStatus.lastAnalyzeTime > StatisticsUtil.getExternalTableAutoAnalyzeIntervalInMillis();
        }
    }

    /**
     * Check if the table supports auto analyze feature.
     * @param table The table to check
     * @return true if the table supports auto analyze, false otherwise
     */
    public static boolean supportAutoAnalyze(TableIf table) {
        if (table == null) {
            return false;
        }

        // Support OLAP table, except one that still enables changelog through "binlog.format" = "ROW": it can only
        // be dropped.
        if (table instanceof OlapTable) {
            return !((OlapTable) table).isLegacyChangelog();
        }

        // Support flipped plugin-driven external tables whose connector declares column auto-analyze
        // (post-cutover iceberg/paimon). Additive to the legacy arms above so pre-cutover behavior is
        // unchanged; the capability replaces the legacy iceberg-class discrimination once flipped.
        if (table instanceof PluginDrivenExternalTable
                && ((PluginDrivenExternalTable) table).supportsColumnAutoAnalyze()) {
            return true;
        }

        return false;
    }

    private static boolean needAnalyzePartition(OlapTable table, TableStatsMeta tableStatsStatus,
                                               ColStatsMeta columnStatsMeta) {
        if (!StatisticsUtil.enablePartitionAnalyze() || !table.isPartitionedTable()) {
            return false;
        }
        if (tableStatsStatus.partitionChanged != null && tableStatsStatus.partitionChanged.get()) {
            return true;
        }
        ConcurrentMap<Long, Long> partitionUpdateRows = columnStatsMeta.partitionUpdateRows;
        if (partitionUpdateRows == null) {
            return true;
        }
        Collection<Partition> partitions = table.getPartitions();
        // New partition added or old partition deleted.
        if (partitions.size() != partitionUpdateRows.size()) {
            return true;
        }
        int changedPartitions = 0;
        long hugePartitionLowerBoundRows = getHugePartitionLowerBoundRows();
        for (Partition p : partitions) {
            long id = p.getId();
            // Skip partition that is too large.
            if (p.getBaseIndex().getRowCount() > hugePartitionLowerBoundRows) {
                continue;
            }
            // New partition added.
            if (!partitionUpdateRows.containsKey(id)) {
                return true;
            }
            // Former skipped large partition is not large anymore. Need to analyze it.
            if (partitionUpdateRows.get(id) == -1) {
                return true;
            }
            long currentUpdateRows = tableStatsStatus.partitionUpdateRows.getOrDefault(id, 0L);
            long lastUpdateRows = partitionUpdateRows.get(id);
            long changedRows = currentUpdateRows - lastUpdateRows;
            if (changedRows > 0) {
                changedPartitions++;
                // Too much partition changed, need to reanalyze.
                if (changedPartitions >= UPDATED_PARTITION_THRESHOLD) {
                    return true;
                }
                double changeRate = (((double) changedRows) / currentUpdateRows) * 100;
                // One partition changed too much, need to reanalyze.
                if (changeRate > (100 - StatisticsUtil.getTableStatsHealthThreshold())) {
                    return true;
                }
            }
        }
        return false;
    }

    // This function return true means the column hasn't been analyzed for longer than the configured time.
    public static boolean isLongTimeColumn(TableIf table, Pair<String, String> column, long version) {
        if (column == null) {
            return false;
        }
        if (!table.autoAnalyzeEnabled()) {
            return false;
        }
        if (!(table instanceof OlapTable)) {
            return false;
        }
        AnalysisManager manager = Env.getServingEnv().getAnalysisManager();
        TableStatsMeta tblStats = manager.findTableStatsStatus(table.getId());
        // Table never been analyzed, skip it for higher priority jobs.
        if (tblStats == null) {
            LOG.warn("Table stats is null.");
            return false;
        }
        ColStatsMeta columnStats = tblStats.findColumnStatsMeta(column.first, column.second);
        if (columnStats == null) {
            // Column never been analyzed, skip it for higher priority jobs.
            return false;
        }
        // User injected column stats, don't do auto analyze, avoid overwrite user injected stats.
        if (tblStats.userInjected) {
            return false;
        }
        boolean isLongTime = Config.auto_analyze_interval_seconds > 0
                && System.currentTimeMillis() - columnStats.updatedTime > Config.auto_analyze_interval_seconds * 1000;
        if (!isLongTime) {
            return false;
        }
        // For olap table, if the table visible version and row count doesn't change since last analyze,
        // we don't need to analyze it because its data is not changed.
        return version != columnStats.tableVersion
                || table.getRowCount() != columnStats.rowCount;
    }

    public static long getOlapTableVersion(OlapTable olapTable) {
        if (olapTable == null) {
            return 0;
        }
        try {
            return olapTable.getVisibleVersion();
        } catch (RpcException e) {
            LOG.warn("table {}, in cloud getVisibleVersion exception", olapTable.getName(), e);
            return 0;
        }
    }

    public static boolean canCollect() {
        return enableAutoAnalyze() && inAnalyzeTime(LocalTime.now(TimeUtils.getTimeZone().toZoneId()));
    }

    /**
     * Get the map of column literal value and its row count percentage in the table.
     * Returns top hot values from statistics without threshold filtering. Each rule that uses
     * hot values can apply its own skew threshold (e.g. 5% for shuffle key prune).
     * The stringValues is like: value1 :percent1 ;value2 :percent2 ;value3 :percent3
     * @param stringValues null = not collected; "" = collected but no hot values;
     *                     "v1:0.1;v2:0.2" = collected with values
     * @return Map of LiteralExpr -> percentage.
     */
    public static LinkedHashMap<Literal, Float> getHotValues(String stringValues, Type type) {
        // not collect hot value
        if (stringValues == null || "null".equalsIgnoreCase(stringValues)) {
            return null;
        }
        // no hot value
        if (stringValues.isEmpty()) {
            return Maps.newLinkedHashMap();
        }
        try {
            LinkedHashMap<Literal, Float> ret = Maps.newLinkedHashMap();
            int maxCount = SessionVariable.getHotValueCollectCount();
            if (maxCount <= 0) {
                maxCount = 10;
            }
            for (String oneRow : stringValues.split(" ;")) {
                if (ret.size() >= maxCount) {
                    break;
                }
                String[] oneRowSplit = oneRow.split(" :");
                float value = Float.parseFloat(oneRowSplit[1]);
                org.apache.doris.nereids.trees.expressions.literal.StringLiteral stringLiteral =
                        new org.apache.doris.nereids.trees.expressions.literal.StringLiteral(
                                oneRowSplit[0].replaceAll("\\\\:", ":")
                                        .replaceAll("\\\\;", ";"));
                DataType dataType = DataType.legacyTypeToNereidsType().get(type.getPrimitiveType());
                if (dataType != null) {
                    try {
                        Literal hotValue = (Literal) stringLiteral.checkedCastTo(dataType);
                        ret.put(hotValue, value);
                    } catch (Exception e) {
                        LOG.info("Failed to parse hot value [{}]. {}", oneRowSplit[0], e.getMessage());
                    }
                }
            }
            if (!ret.isEmpty()) {
                return ret;
            }
        } catch (Exception e) {
            LOG.info("Failed to parse hot values [{}]. {}", stringValues, e.getMessage());
        }
        return null;
    }

    /**
     * Filter hot values by minimum ratio. Rules can use this to apply their own skew threshold.
     * @return Filtered map or null if empty.
     */
    public static Map<Literal, Float> getHotValuesAboveThreshold(Map<Literal, Float> hotValues, double minRatio) {
        if (hotValues == null || hotValues.isEmpty()) {
            return null;
        }
        Map<Literal, Float> filtered = Maps.newLinkedHashMap();
        for (Map.Entry<Literal, Float> entry : hotValues.entrySet()) {
            if (entry.getValue() >= minRatio) {
                filtered.put(entry.getKey(), entry.getValue());
            }
        }
        return filtered.isEmpty() ? null : filtered;
    }

    /**
     * Filter hot values by original threshold: ratio >= hotValueThreshold (10%) OR
     * ratio * ndv >= skewValueThreshold (10x average).
     * Used by ChildrenPropertiesRegulator, SkewJoin and other non-shuffle-prune rules.
     */
    public static Map<Literal, Float> getHotValuesWithOriginalThreshold(Map<Literal, Float> hotValues, double ndv) {
        if (hotValues == null || hotValues.isEmpty()) {
            return null;
        }
        double hotValueThreshold = SessionVariable.getHotValueThreshold();
        double skewValueThreshold = SessionVariable.getSkewValueThreshold();
        Map<Literal, Float> filtered = Maps.newLinkedHashMap();
        for (Map.Entry<Literal, Float> entry : hotValues.entrySet()) {
            float ratio = entry.getValue();
            if (ratio >= hotValueThreshold
                    || ratio * ndv >= skewValueThreshold) {
                filtered.put(entry.getKey(), ratio);
            }
        }
        return filtered.isEmpty() ? null : filtered;
    }

    /**
     * Check if column has significant hot values (any value with ratio >= minRatio).
     * Used by shuffle key prune and skew detection rules.
     * Returns false when hotValues is null (not collected) or empty (collected but no hot values).
     */
    public static boolean hasSignificantHotValues(ColumnStatistic columnStatistic, double minRatio, double rowCount,
            boolean strictWhenHotValueUnknow) {
        Map<Literal, Float> hotValues = columnStatistic.getHotValues();
        if (hotValues == null) {
            return strictWhenHotValueUnknow;
        }
        return columnStatistic.numNulls / rowCount > minRatio
                || hotValues.values().stream().anyMatch(ratio -> ratio >= minRatio);
    }

    public static boolean isBalanced(ColumnStatistic columnStatistic, int instanceNum, double minRatio,
            double rowCount) {
        double ndv = columnStatistic.ndv;
        return ndv > instanceNum * AggregateUtils.NDV_INSTANCE_BALANCE_MULTIPLIER
                && !hasSignificantHotValues(columnStatistic, minRatio, rowCount, true);
    }
}
