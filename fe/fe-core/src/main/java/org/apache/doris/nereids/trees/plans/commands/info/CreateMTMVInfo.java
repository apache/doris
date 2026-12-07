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

package org.apache.doris.nereids.trees.plans.commands.info;

import org.apache.doris.analysis.AllPartitionDesc;
import org.apache.doris.analysis.ListPartitionDesc;
import org.apache.doris.analysis.PartitionDesc;
import org.apache.doris.analysis.RangePartitionDesc;
import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.KeysType;
import org.apache.doris.catalog.PartitionType;
import org.apache.doris.catalog.TableIf;
import org.apache.doris.catalog.info.TableNameInfo;
import org.apache.doris.common.DdlException;
import org.apache.doris.common.ErrorCode;
import org.apache.doris.common.ErrorReport;
import org.apache.doris.common.FeConstants;
import org.apache.doris.common.FeNameFormat;
import org.apache.doris.common.Pair;
import org.apache.doris.common.UserException;
import org.apache.doris.common.util.DebugPointUtil;
import org.apache.doris.common.util.DynamicPartitionUtil;
import org.apache.doris.common.util.PropertyAnalyzer;
import org.apache.doris.common.util.TimeUtils;
import org.apache.doris.datasource.InternalCatalog;
import org.apache.doris.datasource.mvcc.MvccSnapshot;
import org.apache.doris.datasource.mvcc.MvccTableInfo;
import org.apache.doris.datasource.mvcc.MvccUtil;
import org.apache.doris.datasource.mvcc.PluginDrivenMvccExternalTable;
import org.apache.doris.mtmv.BaseTableInfo;
import org.apache.doris.mtmv.MTMVAnalyzeQueryInfo;
import org.apache.doris.mtmv.MTMVPartitionInfo;
import org.apache.doris.mtmv.MTMVPartitionInfo.MTMVPartitionType;
import org.apache.doris.mtmv.MTMVPartitionUtil;
import org.apache.doris.mtmv.MTMVPlanUtil;
import org.apache.doris.mtmv.MTMVPropertyUtil;
import org.apache.doris.mtmv.MTMVRefreshEnum.RefreshMethod;
import org.apache.doris.mtmv.MTMVRefreshInfo;
import org.apache.doris.mtmv.MTMVRelatedTableIf;
import org.apache.doris.mtmv.MTMVRelation;
import org.apache.doris.mtmv.MTMVUtil;
import org.apache.doris.mtmv.ivm.IvmException;
import org.apache.doris.mtmv.ivm.IvmFailureReason;
import org.apache.doris.mtmv.ivm.IvmRewriteContext;
import org.apache.doris.mtmv.ivm.IvmUtil;
import org.apache.doris.mysql.privilege.PrivPredicate;
import org.apache.doris.nereids.CascadesContext;
import org.apache.doris.nereids.StatementContext;
import org.apache.doris.nereids.analyzer.UnboundResultSink;
import org.apache.doris.nereids.exceptions.AnalysisException;
import org.apache.doris.nereids.parser.NereidsParser;
import org.apache.doris.nereids.properties.PhysicalProperties;
import org.apache.doris.nereids.properties.SelectHint;
import org.apache.doris.nereids.properties.SelectHintSetVar;
import org.apache.doris.nereids.rules.analysis.SessionVarGuardRewriter;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.SubqueryExpr;
import org.apache.doris.nereids.trees.plans.Plan;
import org.apache.doris.nereids.trees.plans.commands.info.BaseViewInfo.AnalyzerForCreateView;
import org.apache.doris.nereids.trees.plans.commands.info.BaseViewInfo.PlanSlotFinder;
import org.apache.doris.nereids.trees.plans.logical.LogicalCTE;
import org.apache.doris.nereids.trees.plans.logical.LogicalPlan;
import org.apache.doris.nereids.trees.plans.logical.LogicalSelectHint;
import org.apache.doris.nereids.types.BigIntType;
import org.apache.doris.nereids.types.DataType;
import org.apache.doris.nereids.types.LargeIntType;
import org.apache.doris.nereids.util.Utils;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.qe.SessionVariable;

import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.google.common.collect.Sets;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.stream.Collectors;

/**
 * MTMV info in creating MTMV.
 */
public class CreateMTMVInfo extends CreateTableInfo {
    public static final Logger LOG = LogManager.getLogger(CreateMTMVInfo.class);
    public static final String MTMV_PLANER_DISABLE_RULES = "OLAP_SCAN_PARTITION_PRUNE,PRUNE_EMPTY_PARTITION,"
                + "ELIMINATE_GROUP_BY_KEY_BY_UNIFORM, ELIMINATE_GROUP_BY_KEY";
    private LogicalPlan logicalQuery;
    private List<SimpleColumnDefinition> simpleColumnDefinitions;
    private MTMVPartitionDefinition mvPartitionDefinition;

    private String querySql;
    private Map<String, String> mvProperties = Maps.newHashMap();
    private final MTMVRefreshInfo refreshInfo;
    private MTMVRelation relation;
    private MTMVPartitionInfo mvPartitionInfo;
    private boolean enableIvm;
    private DataType sequenceDataType = BigIntType.INSTANCE;
    /**
     * Whether the MV being created is an append-only detail table, as the normalize settled it. The
     * distribution and table-information passes lay the MV out differently per table model.
     */
    private boolean ivmAppendOnlyDupModel;
    private Map<String, String> sessionVariables;
    // The plan the definition was analyzed into; nullptr-free only after analyzeQuery ran.
    private Plan analyzedPlan;

    /**
     * constructor for create MTMV
     */
    public CreateMTMVInfo(
            boolean ifNotExists,
            TableNameInfo mvName,
            List<String> keys,
            String comment,
            DistributionDescriptor distribution,
            Map<String, String> properties,
            LogicalPlan logicalQuery,
            String querySql,
            MTMVRefreshInfo refreshInfo,
            List<SimpleColumnDefinition> simpleColumnDefinitions,
            MTMVPartitionDefinition mvPartitionDefinition,
            Map<String, String> sessionVariables) {
        super(
                ifNotExists,
                mvName,
                Utils.copyRequiredList(keys),
                comment,
                distribution,
                properties);
        this.logicalQuery = Objects.requireNonNull(logicalQuery, "require logicalQuery object");
        this.querySql = Objects.requireNonNull(querySql, "require querySql object");
        this.refreshInfo = Objects.requireNonNull(refreshInfo, "require refreshInfo object");
        this.simpleColumnDefinitions = Objects
                .requireNonNull(simpleColumnDefinitions, "require simpleColumnDefinitions object");
        this.mvPartitionDefinition = Objects
                .requireNonNull(mvPartitionDefinition, "require mtmvPartitionInfo object");
        this.sessionVariables = sessionVariables;
        this.enableIvm = isExplicitIncremental();
    }

    /**
     * analyze create table info
     */
    public void analyze(ConnectContext ctx) throws Exception {
        // analyze table name
        tableNameInfo.analyze(ctx.getNameSpaceContext());
        if (!InternalCatalog.INTERNAL_CATALOG_NAME.equals(tableNameInfo.getCtl())) {
            throw new AnalysisException("Only support creating asynchronous materialized views in internal catalog");
        }
        if (ctx.getSessionVariable().isInDebugMode()) {
            throw new AnalysisException("Create materialized view fail, because is in debug mode");
        }
        try {
            FeNameFormat.checkTableName(tableNameInfo.getTbl());
        } catch (org.apache.doris.common.AnalysisException e) {
            throw new AnalysisException(e.getMessage(), e);
        }
        if (!Env.getCurrentEnv().getAccessManager().checkTblPriv(ctx, tableNameInfo.getCtl(), tableNameInfo.getDb(),
                tableNameInfo.getTbl(), PrivPredicate.CREATE)) {
            String message = ErrorCode.ERR_TABLEACCESS_DENIED_ERROR.formatErrorMsg("CREATE",
                    ctx.getQualifiedUser(), ctx.getRemoteIP(),
                    tableNameInfo.getDb() + ": " + tableNameInfo.getTbl());
            throw new AnalysisException(message);
        }
        analyzeProperties();
        // The analysis below is not repeatable in place: it consumes the parsed definition (a plain-column
        // partition is upgraded to an EXPR partition once the related table's date_trunc is found) and
        // replaces the derived state. Keep the pre-analysis inputs so the definition can be re-analyzed in
        // another session time zone without replaying a half-consumed state.
        AnalyzeQueryState creationState = AnalyzeQueryState.capture(this);
        if (isAutoRefresh()) {
            // AUTO probes IVM as an optimization. If IVM analysis cannot support
            // the query, creation may still succeed as a regular MTMV.
            analyzeAutoRefreshQuery(ctx);
        } else {
            // Explicit INCREMENTAL, including INCREMENTAL FALLBACK, is strict at
            // create time: FALLBACK only affects refresh execution, not whether
            // the MV is physically created with IVM metadata.
            enableIvm = isExplicitIncremental();
            analyzeQuery(ctx);
        }
        // For a TIMESTAMPTZ-partitioned MTMV (date_trunc on a timestamptz column) the derived partition
        // boundaries are UTC-aligned (see MTMVPartitionExprDateTrunc). Persist time_zone=UTC as the effective
        // creation zone so the background refresh evaluates the partition key in UTC (matching the UTC
        // boundaries) and the rewrite guard compares queries against the same UTC semantics. Without this,
        // content expressions would be materialized in a zone different from the persisted one, and queries
        // in the persisted (non-UTC) zone could rewrite against a cache built with different semantics.
        // This must run after EITHER analysis arm has finalized mvPartitionInfo: for REFRESH AUTO the IVM
        // probe may fall back to the regular path (an aliased date_trunc partition is an EXPR partition,
        // which the IVM probe rejects), and the persisted session map would otherwise keep the non-UTC DDL
        // zone while the physical boundaries stay UTC-aligned, so the refresh computes a day boundary that
        // falls into no MV partition (or into the preceding UTC one). The detection must use the analyzed
        // base partition column, not the MTMV output columns: an aliased definition projects only
        // date_trunc(ts, 'day') AS day_ts, so neither the source column name nor its type is visible there.
        preparePlanSessionVariables(ctx, creationState);
        validateRefreshStrategyForCreate();
        validateIvmOnlyProperties();
        // An omitted DISTRIBUTED BY is resolved below: an IVM (INCREMENTAL) MV auto-generates a HASH
        // distribution on its hidden row-id column, and any other MTMV falls back to RANDOM.
        this.partitionDesc = generatePartitionDesc(ctx);

        if (properties == null) {
            properties = Maps.newHashMap();
        }

        // analyze distribute
        Map<String, ColumnDefinition> columnMap = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
        columns.forEach(c -> columnMap.put(c.getName(), c));
        // Which key model the MV is built on settles its distribution: the unique-key model is maintained
        // through a row-id, so it is distributed on that unless the user hashed on something themselves,
        // while an append-only detail MV holds the query's own rows and is distributed like any other DUP
        // table -- which is what a non-IVM MV gets as well.
        boolean ivmUniqueKeyModel = isEnableIvm() && !ivmAppendOnlyDupModel;
        KeysType distributionKeysType = ivmUniqueKeyModel ? KeysType.UNIQUE_KEYS : KeysType.DUP_KEYS;
        boolean userHashDistributionForIvm = ivmUniqueKeyModel && distribution != null && distribution.isHash();
        if (ivmUniqueKeyModel) {
            if (!userHashDistributionForIvm) {
                distribution = buildIvmRowIdDistribution(distribution);
            }
        } else if (distribution == null) {
            distribution = new DistributionDescriptor(false, false, FeConstants.default_bucket_num, null);
        }

        properties = CreateTableInfo.maybeRewriteByAutoBucket(distribution, properties);
        distribution.updateCols(columns.get(0).getName());
        distribution.validate(columnMap, distributionKeysType);
        if (userHashDistributionForIvm) {
            validateUserDistributionForIvm(columnMap);
        }
        refreshInfo.validate();

        analyzeProperties();
        rewriteQuerySql(ctx);

        // set CreateTableInfo information
        setTableInformation(ctx);
    }

    private void validateIvmOnlyProperties() {
        if (!mvProperties.containsKey(PropertyAnalyzer.PROPERTIES_IVM_PARTITION_WINDOW_LIMIT)) {
            return;
        }
        // Creation does not reject the property on a non-IVM MV: REFRESH AUTO may probe IVM
        // and fall back to a regular MTMV, so rejecting here would break AUTO creation. The
        // property is simply ineffective on the non-IVM MV; ALTER is the enforcement point.
        if (relation == null || relation.getBaseTables() == null) {
            return;
        }
        Set<TableNameInfo> baseTableNames = relation.getBaseTables().stream()
                .map(baseTableInfo -> new TableNameInfo(baseTableInfo.getCtlName(),
                        baseTableInfo.getDbName(), baseTableInfo.getTableName()))
                .collect(Collectors.toSet());
        Map<TableNameInfo, Integer> windowLimits =
                MTMVPropertyUtil.getIvmPartitionWindowLimit(mvProperties);
        for (TableNameInfo configured : windowLimits.keySet()) {
            boolean matched = baseTableNames.stream()
                    .anyMatch(baseTableName -> MTMVPartitionUtil.isTableNamelike(configured, baseTableName));
            if (!matched) {
                throw new AnalysisException("valid " + PropertyAnalyzer.PROPERTIES_IVM_PARTITION_WINDOW_LIMIT
                        + ": table '" + configured.getTbl() + "' is not a base table of the materialized view");
            }
        }
        // Each base table may be configured at most once (e.g. 's' and 'db.s' together).
        for (TableNameInfo baseTableName : baseTableNames) {
            MTMVPropertyUtil.getPartitionWindowLimit(windowLimits, baseTableName);
        }
    }

    private void validateUserDistributionForIvm(Map<String, ColumnDefinition> columnMap) {
        for (String columnName : distribution.getCols()) {
            ColumnDefinition column = columnMap.get(columnName);
            if (!column.isVisible()) {
                throw new AnalysisException("IVM hidden column can not be distribution column: " + columnName);
            }
        }
    }

    /**
     * Build the physical IVM row-id distribution for omitted or RANDOM user distribution.
     */
    private DistributionDescriptor buildIvmRowIdDistribution(DistributionDescriptor sourceDistribution) {
        boolean isAutoBucket = sourceDistribution == null || sourceDistribution.isAutoBucket();
        int bucketNum = sourceDistribution == null ? FeConstants.default_bucket_num
                : sourceDistribution.translateToCatalogStyle().getBuckets();
        return new DistributionDescriptor(true, isAutoBucket, bucketNum,
                Lists.newArrayList(Column.IVM_ROW_ID_COL));
    }

    private void analyzeAutoRefreshQuery(ConnectContext ctx) throws UserException {
        AnalyzeQueryState origin = AnalyzeQueryState.capture(this);
        try {
            enableIvm = true;
            analyzeQuery(ctx);
        } catch (AnalysisException e) {
            // AUTO uses IVM analysis only as a capability probe. Most IVM unsupported cases are reported as
            // IvmException, but planner/PCT/nullable analysis can also throw a plain AnalysisException after
            // IVM rewrite changes the plan shape. Treat those as probe failures too: restore the original create
            // state and retry regular MTMV analysis. If the regular path also fails, that error is still returned
            // to the user. Explicit INCREMENTAL does not call this helper, so its strict failure semantics remain.
            LOG.info("REFRESH AUTO for {}: IVM probe failed, retrying as a regular asynchronous materialized view: {}",
                    tableNameInfo.toSql(), e.getMessage());
            origin.restore(this);
            logicalQuery = parseFreshLogicalQuery();
            resetStatementContext(ctx);
            enableIvm = false;
            analyzeQuery(ctx);
        }
    }

    private LogicalPlan parseFreshLogicalQuery() {
        return new NereidsParser().parseQuery(querySql);
    }

    private void resetStatementContext(ConnectContext ctx) {
        StatementContext oldStatementContext = ctx.getStatementContext();
        StatementContext statementContext = new StatementContext(ctx,
                oldStatementContext == null ? null : oldStatementContext.getOriginStatement());
        ctx.setStatementContext(statementContext);
    }

    private void rewriteQuerySql(ConnectContext ctx) {
        TreeMap<Pair<Integer, Integer>, String> rewriteMap = ctx.getStatementContext().getIndexInSqlToString();
        TreeMap<Pair<Integer, Integer>, String> snapshot = new TreeMap<>(rewriteMap);
        rewriteMap.clear();
        try {
            analyzeAndFillRewriteSqlMap(querySql, ctx);
            querySql = BaseViewInfo.rewriteSql(rewriteMap, querySql);
            if (isEnableIvm() && !simpleColumnDefinitions.isEmpty()) {
                querySql = BaseViewInfo.rewriteProjectsToUserDefineAlias(querySql, simpleColumnDefinitions.stream()
                        .map(SimpleColumnDefinition::getName)
                        .collect(Collectors.toList()));
            }
        } finally {
            rewriteMap.clear();
            rewriteMap.putAll(snapshot);
        }
    }

    private void analyzeAndFillRewriteSqlMap(String sql, ConnectContext ctx) {
        StatementContext stmtCtx = ctx.getStatementContext();
        LogicalPlan parsedViewPlan = new NereidsParser().parseForCreateView(sql);
        if (parsedViewPlan instanceof UnboundResultSink) {
            parsedViewPlan = (LogicalPlan) ((UnboundResultSink<?>) parsedViewPlan).child();
        }
        CascadesContext viewContextForStar = CascadesContext.initContext(
                stmtCtx, parsedViewPlan, PhysicalProperties.ANY);
        AnalyzerForCreateView analyzerForStar = new AnalyzerForCreateView(viewContextForStar);
        analyzerForStar.analyze();
        Plan analyzedPlan = viewContextForStar.getRewritePlan();
        // Traverse all slots in the plan, and add the slot's location information
        // and the fully qualified replacement string to the indexInSqlToString of the StatementContext.
        analyzedPlan.accept(PlanSlotFinder.INSTANCE, ctx.getStatementContext());
    }

    private void analyzeProperties() {
        properties = PropertyAnalyzer.getInstance().rewriteOlapProperties(
            tableNameInfo.getCtl(),
            tableNameInfo.getDb(),
            properties);
        if (DynamicPartitionUtil.checkDynamicPartitionPropertiesExist(properties)) {
            throw new AnalysisException("Not support dynamic partition properties on async materialized view");
        }
        for (String key : MTMVPropertyUtil.MV_PROPERTY_KEYS) {
            if (properties.containsKey(key)) {
                MTMVPropertyUtil.analyzeProperty(key, properties.get(key));
                mvProperties.put(key, properties.get(key));
                properties.remove(key);
            }
        }
    }

    /**
     * analyzeQuery
     */
    public void analyzeQuery(ConnectContext ctx) throws UserException {
        checkUserSpecifiedKeysForIvm();
        MTMVAnalyzeQueryInfo mtmvAnalyzeQueryInfo = MTMVPlanUtil.analyzeQuery(ctx, this.mvProperties,
                this.mvPartitionDefinition, this.distribution, this.simpleColumnDefinitions, this.properties, this.keys,
                this.logicalQuery, isEnableIvm() ? Optional.of(IvmRewriteContext.create(tableNameInfo.getTbl()))
                        : Optional.empty());
        if (isEnableIvm()) {
            validateIvmStreamPrerequisites(mtmvAnalyzeQueryInfo.getRelation());
        }
        this.mvPartitionInfo = mtmvAnalyzeQueryInfo.getMvPartitionInfo();
        this.analyzedPlan = mtmvAnalyzeQueryInfo.getAnalyzedPlan();
        this.columns = mtmvAnalyzeQueryInfo.getColumnDefinitions();
        this.keys = Utils.copyRequiredList(mtmvAnalyzeQueryInfo.getKeys());
        this.relation = mtmvAnalyzeQueryInfo.getRelation();
        this.properties = mtmvAnalyzeQueryInfo.getProperties();
        ivmAppendOnlyDupModel = isEnableIvm()
                && mtmvAnalyzeQueryInfo.getIvmRewriteResult().isAppendOnlyDupTable();
        if (isEnableIvm() && !ivmAppendOnlyDupModel) {
            // The unique-key model orders what its delta writes against what the MV already holds, so its
            // sequence column type is part of the MV's properties.
            sequenceDataType = calculateSequenceDataType(mtmvAnalyzeQueryInfo.getIvmNormalizedPlan());
            this.properties.put(PropertyAnalyzer.PROPERTIES_FUNCTION_COLUMN + "."
                    + PropertyAnalyzer.PROPERTIES_SEQUENCE_TYPE, sequenceDataType.toCatalogDataType().toSql());
        }
    }

    private void validateIvmStreamPrerequisites(MTMVRelation relation)
            throws org.apache.doris.common.AnalysisException {
        // CREATE IF NOT EXISTS skips stream creation when the name is already registered.
        if (isIfNotExists() && Env.getCurrentInternalCatalog().getDb(tableNameInfo.getDb())
                .map(db -> db.isTableExist(tableNameInfo.getTbl())).orElse(false)) {
            return;
        }
        Set<TableNameInfo> excludedTables = MTMVPropertyUtil.parseTableNameInfos(
                mvProperties.get(PropertyAnalyzer.PROPERTIES_EXCLUDED_TRIGGER_TABLES));
        try {
            for (BaseTableInfo base : relation.getBaseTables()) {
                if (MTMVPartitionUtil.isTableExcluded(excludedTables,
                        new TableNameInfo(base.getCtlName(), base.getDbName(), base.getTableName()))) {
                    continue;
                }
                InternalCatalog.checkTableStreamEnabled();
                TableIf table = MTMVUtil.getTable(base);
                table.readLock();
                try {
                    table.checkAsTableStreamBaseTable(IvmUtil.IVM_STREAM_SCAN_TYPE);
                } finally {
                    table.readUnlock();
                }
            }
        } catch (DdlException e) {
            // Let CREATE with AUTO retry regular MTMV analysis before any table or stream is created.
            throw new AnalysisException(e.getMessage(), e);
        }
    }

    private void checkUserSpecifiedKeysForIvm() {
        if (isEnableIvm() && keys.stream().anyMatch(Column.IVM_ROW_ID_COL::equalsIgnoreCase)) {
            throw new IvmException(IvmFailureReason.PLAN_PATTERN_UNSUPPORTED,
                    "Incremental materialized view does not allow specifying the hidden row-id column. "
                    + "The row-id column is managed by IVM.");
        }
    }

    /**
     * Finalizes the session variables the definition is persisted with.
     *
     * <p>A TIMESTAMPTZ-partitioned MTMV (date_trunc on a timestamptz column) derives UTC-aligned partition
     * boundaries, so its whole definition is materialized in UTC: the map is persisted with time_zone=UTC and
     * the stored schema is re-derived in that effective session, because {@code analyzeQuery} already folded
     * constants - and hence nullability - under the creation session, while the refresh and the rewrite cache
     * reparse the SQL in UTC. Any other definition that depends on the session time zone is only persisted
     * after the cluster fence check, because an older FE cannot interpret the time_zone plan variable at all.
     * A definition that pins its own zone with a SET_VAR hint is persisted with that zone, since every later
     * parse re-applies the hint whatever session the refresh or the cache is built in.
     *
     * @param creationState the inputs the first analysis consumed, restored before the re-derivation
     */
    private void preparePlanSessionVariables(ConnectContext ctx, AnalyzeQueryState creationState)
            throws UserException {
        String utcTimeZone = TimeUtils.getUTCTimeZone().getID();
        // A time_zone pinned by a SET_VAR hint inside the definition is applied while the definition is
        // analyzed and re-applied on every later parse (refresh command and rewrite cache), so it - not the
        // creating session - decides the zone the content is materialized in.
        String hintedTimeZone = hintedTimeZone();
        if (MTMVPlanUtil.usesUtcTimeStampTzPartition(mvPartitionInfo)) {
            // Persisting UTC only works if every FE can interpret it: an older FE does not know time_zone as
            // a plan variable and would refresh this MV in its own default zone.
            SessionVarGuardRewriter.checkClusterSupportsPlanTimeZoneFence();
            // A conflicting hint would silently override the UTC session the partition boundaries are
            // derived in whenever the SQL is parsed again, so it cannot be honoured.
            if (hintedTimeZone != null
                    && !SessionVarGuardRewriter.timeZonesEquivalent(hintedTimeZone, utcTimeZone)) {
                throw new AnalysisException("The materialized view definition pins time_zone='" + hintedTimeZone
                        + "' with a SET_VAR hint, but a time-zone dependent TIMESTAMPTZ partition key is"
                        + " materialized in UTC. Remove the hint or pin a UTC value.");
            }
            // Derive the stored schema in the effective (UTC) session, then restore the caller's zone. The
            // inputs are rewound first: the stored schema is whatever the definition yields in UTC, so the
            // re-analysis has to start from the parsed definition rather than from the state the previous
            // analysis left behind, and it needs a fresh parse because analysis binds the tree in place.
            String previousTimeZone = ctx.getSessionVariable().getTimeZone();
            // enableIvm is an input of the analysis rather than one of its outputs: the AUTO arm settles it
            // before the analysis runs, so it must survive the rewind.
            boolean effectiveIvm = isEnableIvm();
            try {
                creationState.restore(this);
                this.enableIvm = effectiveIvm;
                // The zone has to be in effect before parsing as well: typed timestamp literals with an
                // explicit offset are converted while parsing, so a literal parsed in the creation zone would
                // keep that zone's value and the derived schema would disagree with the refresh, which
                // reparses the definition in UTC.
                ctx.getSessionVariable().setTimeZone(utcTimeZone);
                this.logicalQuery = parseFreshLogicalQuery();
                resetStatementContext(ctx);
                analyzeQuery(ctx);
            } finally {
                ctx.getSessionVariable().setTimeZone(previousTimeZone);
            }
            Map<String, String> effectiveSessionVariables = Maps.newHashMap(sessionVariables);
            effectiveSessionVariables.put(SessionVariable.TIME_ZONE, utcTimeZone);
            this.sessionVariables = effectiveSessionVariables;
            return;
        }
        if (hintedTimeZone != null
                && !SessionVarGuardRewriter.timeZonesEquivalent(hintedTimeZone,
                        sessionVariables.get(SessionVariable.TIME_ZONE))) {
            // The definition pins a zone of its own, so the content is materialized in that zone even though
            // the creating session ran in another one. Persist the zone the content actually corresponds to:
            // otherwise a query in the creating zone matches the persisted map, takes the unguarded cache
            // and reads values truncated in the hinted zone.
            SessionVarGuardRewriter.checkClusterSupportsPlanTimeZoneFence();
            Map<String, String> effectiveSessionVariables = Maps.newHashMap(sessionVariables);
            effectiveSessionVariables.put(SessionVariable.TIME_ZONE, hintedTimeZone);
            this.sessionVariables = effectiveSessionVariables;
        }
        if (SessionVarGuardRewriter.containsTimeZoneSensitiveExpression(analyzedPlan)) {
            // The rewrite cache of such an MV carries time-zone guards, which only a fenced FE can interpret.
            SessionVarGuardRewriter.checkClusterSupportsPlanTimeZoneFence();
        }
    }

    /**
     * The time_zone pinned by SET_VAR hints inside the definition, null when it pins none.
     *
     * <p>Every hint nested anywhere in the definition is applied to the shared statement session while that
     * part of the query is analyzed, so a definition may pin the zone more than once. Only a single zone is
     * persisted for the whole definition, so hints that disagree cannot be represented: analysis order would
     * decide which branch is materialized in which zone and the stored map would claim one zone for content
     * produced in another. Such a definition is rejected instead.
     *
     * <p>The scan also covers CTE definitions and expression-owned subqueries, neither of which is a normal
     * child of its owning plan node. Their hints are applied during analysis even when the subquery folds
     * away to a constant. Hint parameter keys are compared case-insensitively, because
     * parsing preserves the spelling the user wrote and the variable lookup itself ignores case.
     */
    String hintedTimeZone() {
        return hintedTimeZoneOf(logicalQuery);
    }

    static String hintedTimeZoneOf(Plan definition) {
        Set<String> pinnedTimeZones = Sets.newLinkedHashSet();
        collectHintTimeZones(definition, pinnedTimeZones);
        if (pinnedTimeZones.isEmpty()) {
            return null;
        }
        if (pinnedTimeZones.size() > 1) {
            throw new AnalysisException("The materialized view definition pins conflicting time zones"
                    + " with SET_VAR hints " + pinnedTimeZones + ", but its content is materialized in a"
                    + " single time zone. Use the same time zone everywhere in the definition.");
        }
        return pinnedTimeZones.iterator().next();
    }

    private static void collectHintTimeZones(Plan root, Set<String> pinnedTimeZones) {
        for (Plan node : root.<Plan>collectToList(p -> true)) {
            if (node instanceof LogicalSelectHint) {
                for (SelectHint hint : ((LogicalSelectHint<?>) node).getHints()) {
                    if (!(hint instanceof SelectHintSetVar)) {
                        continue;
                    }
                    for (Map.Entry<String, Optional<String>> parameter
                            : ((SelectHintSetVar) hint).getParameters().entrySet()) {
                        if (!SessionVariable.TIME_ZONE.equalsIgnoreCase(parameter.getKey())) {
                            continue;
                        }
                        Optional<String> value = parameter.getValue();
                        if (value == null || !value.isPresent()) {
                            continue;
                        }
                        String hinted = value.get();
                        if (!pinnedTimeZones.contains(hinted)
                                && pinnedTimeZones.stream()
                                        .noneMatch(pinned -> SessionVarGuardRewriter.timeZonesEquivalent(
                                                pinned, hinted))) {
                            pinnedTimeZones.add(hinted);
                        }
                    }
                }
            }
            // CTE definitions live in aliasQueries rather than in children().
            if (node instanceof LogicalCTE) {
                for (Plan aliasQuery : ((LogicalCTE<?>) node).getAliasQueries()) {
                    collectHintTimeZones(aliasQuery, pinnedTimeZones);
                }
            }
            // A scalar subquery owns its plan on the expression, not as a child node, so its hints are only
            // reachable through the expressions of the node.
            for (Expression expression : node.getExpressions()) {
                for (SubqueryExpr subquery : expression.<SubqueryExpr>collectToSet(
                        SubqueryExpr.class::isInstance)) {
                    collectHintTimeZones(subquery.getQueryPlan(), pinnedTimeZones);
                }
            }
        }
    }

    private DataType calculateSequenceDataType(Plan normalizedPlan) {
        if (DebugPointUtil.isEnable("CreateMTMVInfo.forceLargeIntSequence")) {
            return LargeIntType.INSTANCE;
        }
        // Native-table streams use MIN_DELTA, which collapses one key to at most (-, +), so the
        // sequence does not need a source changelog sequence. When IVM supports external tables,
        // this method inspects normalizedPlan and returns LARGEINT if an external stream does not
        // support MIN_DELTA and therefore needs its 64-bit changelog sequence in the IVM sequence.
        return BigIntType.INSTANCE;
    }

    private List<Column> getPartitionColumn(String partitionColumnName) {
        for (ColumnDefinition columnDefinition : columns) {
            if (columnDefinition.getName().equalsIgnoreCase(partitionColumnName)) {
                // current only support one partition col
                return Lists.newArrayList(columnDefinition.translateToCatalogStyle());
            }
        }
        throw new AnalysisException("can not find partition column");
    }

    private PartitionDesc generatePartitionDesc(ConnectContext ctx) {
        if (mvPartitionInfo.getPartitionType() == MTMVPartitionType.SELF_MANAGE) {
            return null;
        }
        // all pct table partition type is same
        MTMVRelatedTableIf relatedTable = MTMVUtil.getRelatedTable(mvPartitionInfo.getPctInfos().get(0).getTableInfo());
        List<AllPartitionDesc> allPartitionDescs = null;
        try {
            preloadCreationPartitionViews(ctx, mvPartitionInfo);
            allPartitionDescs = MTMVPartitionUtil
                    .getPartitionDescsByRelatedTable(properties, mvPartitionInfo, mvProperties,
                            getPartitionColumn(mvPartitionInfo.getPartitionCol()));
        } catch (org.apache.doris.common.AnalysisException e) {
            throw new AnalysisException(e.getMessage(), e);
        }
        if (allPartitionDescs.size() > ctx.getSessionVariable().getCreateTablePartitionMaxNum()) {
            throw new AnalysisException(String.format(
                    "The number of partitions to be created is [%s], exceeding the maximum value of [%s]. "
                            + "Creating too many partitions can be time-consuming. If necessary, "
                            + "You can set the session variable 'create_table_partition_max_num' to a larger value.",
                    allPartitionDescs.size(), ctx.getSessionVariable().getCreateTablePartitionMaxNum()));
        }
        try {
            PartitionType type = relatedTable.getPartitionType(Optional.empty());
            if (type == PartitionType.RANGE) {
                return new RangePartitionDesc(Lists.newArrayList(mvPartitionInfo.getPartitionCol()),
                        allPartitionDescs);
            } else if (type == PartitionType.LIST) {
                return new ListPartitionDesc(Lists.newArrayList(mvPartitionInfo.getPartitionCol()),
                        allPartitionDescs);
            } else {
                return null;
            }
        } catch (org.apache.doris.common.AnalysisException e) {
            throw new AnalysisException(e.getMessage(), e);
        }
    }

    private static void preloadCreationPartitionViews(ConnectContext ctx, MTMVPartitionInfo partitionInfo)
            throws org.apache.doris.common.AnalysisException {
        for (MTMVRelatedTableIf relatedTable : partitionInfo.getPctTables()) {
            if (relatedTable instanceof PluginDrivenMvccExternalTable) {
                PluginDrivenMvccExternalTable table = (PluginDrivenMvccExternalTable) relatedTable;
                MvccSnapshot snapshot = MvccUtil.getSnapshotFromContext(table)
                        .orElseGet(() -> table.loadSnapshot(Optional.empty(), Optional.empty()));
                ctx.getStatementContext().setSnapshot(new MvccTableInfo(table),
                        table.materializePartitionViewForMtmv(snapshot));
            }
        }
    }

    /**
     * set CreateTableInfo Information
     */
    private void setTableInformation(ConnectContext ctx) {
        List<String> ctasColumns = simpleColumnDefinitions.stream()
                .map(SimpleColumnDefinition::getName)
                .collect(Collectors.toList());

        this.setCatalog(tableNameInfo.getCtl());
        this.setDbName(tableNameInfo.getDb());
        this.setTableName(tableNameInfo.getTbl());
        this.setCtasColumns(ctasColumns.isEmpty() ? null : ctasColumns);
        this.setEngineName(CreateTableInfo.ENGINE_OLAP);
        if (isEnableIvm() && !ivmAppendOnlyDupModel) {
            // The unique-key model merges on write, which is what its row-id, delete sign and sequence
            // column are for.
            this.setKeysType(KeysType.UNIQUE_KEYS);
            if (properties == null) {
                properties = Maps.newHashMap();
            }
            properties.put(PropertyAnalyzer.ENABLE_UNIQUE_KEY_MERGE_ON_WRITE, "true");
        } else {
            // A non-IVM MV and an append-only detail MV are both plain DUP tables: the detail one holds the
            // query's own rows and only appends them, so there is nothing for merge-on-write to do.
            this.setKeysType(KeysType.DUP_KEYS);
        }
        this.analyzeUniqueKeyMergeOnWrite();
        this.setPartitionTableInfo(partitionDesc == null
                ? PartitionTableInfo.EMPTY : partitionDesc.convertToPartitionTableInfo());
        this.setRollups(Lists.newArrayList());
        this.setSortOrderFields(Lists.newArrayList());
        this.setIndexes(Lists.newArrayList());

        this.analyzeEngine();

        validatePartitionInfo(ctx);
    }

    private void validatePartitionInfo(ConnectContext ctx) {
        Map<String, ColumnDefinition> columnMap = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
        columns.forEach(c -> {
            if (columnMap.put(c.getName(), c) != null) {
                try {
                    ErrorReport.reportAnalysisException(ErrorCode.ERR_DUP_FIELDNAME,
                            c.getName());
                } catch (Exception e) {
                    throw new AnalysisException(e.getMessage(), e.getCause());
                }
            }
        });

        // CreateMTMVInfo does not run CreateTableInfo.validate(), and the partition rule an MV is checked
        // against is the one its own table model has. The unique-key model is physically a MOW UNIQUE
        // table, so its partition columns must be key columns after the IVM key rewrite; an append-only
        // detail MV is a plain DUP table, whose partition column may be one of its value columns.
        boolean validateAsMow = isEnableIvm() ? !ivmAppendOnlyDupModel : isEnableMergeOnWrite();
        getPartitionTableInfo().validatePartitionInfo(
                columnMap,
                properties,
                ctx,
                validateAsMow,
                isExternal());
    }

    public String getQuerySql() {
        return querySql;
    }

    public Map<String, String> getMvProperties() {
        return mvProperties;
    }

    public MTMVRefreshInfo getRefreshInfo() {
        return refreshInfo;
    }

    public MTMVRelation getRelation() {
        return relation;
    }

    public boolean isEnableIvm() {
        return enableIvm;
    }

    private boolean isExplicitIncremental() {
        return refreshInfo.getRefreshMethod() == RefreshMethod.INCREMENTAL;
    }

    private boolean isAutoRefresh() {
        return refreshInfo.getRefreshMethod() == RefreshMethod.AUTO;
    }

    private boolean isPartitionsRefresh() {
        return refreshInfo.getRefreshMethod() == RefreshMethod.PARTITIONS;
    }

    private void validateRefreshStrategyForCreate() {
        if (isPartitionsRefresh()
                && mvPartitionInfo.getPartitionType() == MTMVPartitionType.SELF_MANAGE) {
            // A persisted PARTITIONS refresh policy must match the MV physical
            // partition definition. Manual PARTITIONS FALLBACK may recover to
            // COMPLETE at refresh time, but the default policy should not be
            // stored on a non-partitioned MV.
            throw new AnalysisException(
                    "REFRESH PARTITIONS requires PARTITION BY for materialized view");
        }
    }

    public MTMVPartitionInfo getMvPartitionInfo() {
        return mvPartitionInfo;
    }

    public Map<String, String> getSessionVariables() {
        return sessionVariables;
    }

    private static class AnalyzeQueryState {
        private final Map<String, String> properties;
        private final Map<String, String> mvProperties;
        private final List<ColumnDefinition> columns;
        private final List<String> keys;
        private final DistributionDescriptor distribution;
        private final PartitionDesc partitionDesc;
        private final LogicalPlan logicalQuery;
        private final MTMVRelation relation;
        private final MTMVPartitionInfo mvPartitionInfo;
        private final MTMVPartitionType mvPartitionType;
        private final Expression mvPartitionExpression;
        private final boolean enableIvm;

        private AnalyzeQueryState(CreateMTMVInfo info) {
            this.properties = info.properties == null ? null : Maps.newHashMap(info.properties);
            this.mvProperties = Maps.newHashMap(info.mvProperties);
            this.columns = info.columns;
            this.keys = Utils.copyRequiredList(info.keys);
            this.distribution = info.distribution;
            this.partitionDesc = info.partitionDesc;
            this.logicalQuery = info.logicalQuery;
            this.relation = info.relation;
            this.mvPartitionInfo = info.mvPartitionInfo;
            this.mvPartitionType = info.mvPartitionDefinition.getPartitionType();
            this.mvPartitionExpression = info.mvPartitionDefinition.getFunctionCallExpression();
            this.enableIvm = info.enableIvm;
        }

        private static AnalyzeQueryState capture(CreateMTMVInfo info) {
            return new AnalyzeQueryState(info);
        }

        private void restore(CreateMTMVInfo info) {
            info.properties = properties == null ? null : Maps.newHashMap(properties);
            info.mvProperties = Maps.newHashMap(mvProperties);
            info.columns = columns;
            info.keys = Utils.copyRequiredList(keys);
            info.distribution = distribution;
            info.partitionDesc = partitionDesc;
            info.logicalQuery = logicalQuery;
            info.relation = relation;
            info.mvPartitionInfo = mvPartitionInfo;
            info.mvPartitionDefinition.setPartitionType(mvPartitionType);
            info.mvPartitionDefinition.setFunctionCallExpression(mvPartitionExpression);
            info.enableIvm = enableIvm;
        }
    }
}
