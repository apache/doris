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

package org.apache.doris.nereids;

import org.apache.doris.analysis.StatementBase;
import org.apache.doris.analysis.TableScanParams;
import org.apache.doris.analysis.TableSnapshot;
import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.MTMV;
import org.apache.doris.catalog.MaterializedIndexMeta;
import org.apache.doris.catalog.Partition;
import org.apache.doris.catalog.TableIf;
import org.apache.doris.catalog.View;
import org.apache.doris.common.Id;
import org.apache.doris.common.IdGenerator;
import org.apache.doris.common.Pair;
import org.apache.doris.common.util.DebugUtil;
import org.apache.doris.datasource.ExternalScanTaskCacheKey;
import org.apache.doris.datasource.ExternalTable;
import org.apache.doris.datasource.ExternalUtil;
import org.apache.doris.datasource.iceberg.IcebergWriteSchemaContext;
import org.apache.doris.datasource.jdbc.JdbcExternalCatalog;
import org.apache.doris.datasource.jdbc.client.JdbcClient;
import org.apache.doris.datasource.mvcc.EmptyMvccSnapshot;
import org.apache.doris.datasource.mvcc.MvccSnapshot;
import org.apache.doris.datasource.mvcc.MvccTable;
import org.apache.doris.datasource.mvcc.MvccTableInfo;
import org.apache.doris.foundation.format.FormatOptions;
import org.apache.doris.mtmv.BaseTableInfo;
import org.apache.doris.mysql.MysqlCommand;
import org.apache.doris.nereids.analyzer.UnboundRelation;
import org.apache.doris.nereids.cost.CostWeight;
import org.apache.doris.nereids.exceptions.AnalysisException;
import org.apache.doris.nereids.hint.Hint;
import org.apache.doris.nereids.hint.UseMvHint;
import org.apache.doris.nereids.memo.Group;
import org.apache.doris.nereids.rules.RuleType;
import org.apache.doris.nereids.rules.analysis.ColumnAliasGenerator;
import org.apache.doris.nereids.trees.expressions.CTEId;
import org.apache.doris.nereids.trees.expressions.ExprId;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.Placeholder;
import org.apache.doris.nereids.trees.expressions.Properties;
import org.apache.doris.nereids.trees.expressions.Slot;
import org.apache.doris.nereids.trees.expressions.SlotReference;
import org.apache.doris.nereids.trees.expressions.StatementScopeIdGenerator;
import org.apache.doris.nereids.trees.expressions.functions.table.Query;
import org.apache.doris.nereids.trees.plans.ObjectId;
import org.apache.doris.nereids.trees.plans.PlaceholderId;
import org.apache.doris.nereids.trees.plans.Plan;
import org.apache.doris.nereids.trees.plans.RelationId;
import org.apache.doris.nereids.trees.plans.TableId;
import org.apache.doris.nereids.trees.plans.logical.LogicalCTEConsumer;
import org.apache.doris.nereids.trees.plans.logical.LogicalCTEProducer;
import org.apache.doris.nereids.trees.plans.logical.LogicalFileScan.SelectedPartitions;
import org.apache.doris.nereids.trees.plans.logical.LogicalPlan;
import org.apache.doris.nereids.util.RelationUtil;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.qe.GlobalVariable;
import org.apache.doris.qe.OriginStatement;
import org.apache.doris.qe.SessionVariable;
import org.apache.doris.qe.ShortCircuitQueryContext;
import org.apache.doris.qe.cache.CacheAnalyzer;
import org.apache.doris.statistics.Statistics;
import org.apache.doris.system.Backend;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Stopwatch;
import com.google.common.base.Strings;
import com.google.common.base.Supplier;
import com.google.common.base.Suppliers;
import com.google.common.base.Throwables;
import com.google.common.collect.HashMultimap;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.Maps;
import com.google.common.collect.Multimap;
import com.google.common.collect.Sets;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.io.Closeable;
import java.util.ArrayList;
import java.util.BitSet;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.PriorityQueue;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.function.ToLongFunction;
import java.util.stream.Collectors;
import javax.annotation.concurrent.GuardedBy;

/**
 * Statement context for nereids
 */
public class StatementContext implements Closeable {
    private static final Logger LOG = LogManager.getLogger(StatementContext.class);

    /**
     * indicate where the table come from.
     * QUERY: in query sql directly
     * INSERT_TARGET: the insert target table
     * MTMV: mtmv itself and its related tables witch do not belong to this sql, but
     * maybe used in rewrite by mtmv.
     */
    public enum TableFrom {
        QUERY,
        INSERT_TARGET,
        MTMV
    }

    private ConnectContext connectContext;
    // Initialized on first cost calculation so per-query SET_VAR hints have already taken effect.
    private CostWeight costWeight;

    private final Stopwatch stopwatch = Stopwatch.createUnstarted();
    private final Stopwatch materializedViewStopwatch = Stopwatch.createUnstarted();

    @GuardedBy("this")
    private final Map<String, Supplier<Object>> contextCacheMap = Maps.newLinkedHashMap();

    private OriginStatement originStatement;
    // NOTICE: we set the plan parsed by DorisParser to parsedStatement and if the
    // plan is command, create a
    // LogicalPlanAdapter with the logical plan in the command.
    private StatementBase parsedStatement;
    private ColumnAliasGenerator columnAliasGenerator;

    private int joinCount = 0;
    private int maxNAryInnerJoin = 0;

    private boolean isDpHyp = false;

    private boolean isDelete = false;
    private boolean hasNondeterministic = false;

    // Alias UDF calls disappear after expansion; retain their definition dependency.
    private boolean hasAliasUdf = false;

    // hasUnknownColStats true if any column stats in the tables used by this sql is
    // unknown
    // the algorithm to derive plan when column stats are unknown is implemented in
    // cascading framework, not in dphyper.
    // And hence, when column stats are unknown, even if the tables used by a sql is
    // more than
    // MAX_TABLE_COUNT_USE_CASCADES_JOIN_REORDER, join reorder should choose
    // cascading framework.
    // Thus hasUnknownColStats has higher priority than isDpHyp
    private boolean hasUnknownColStats = false;

    private final IdGenerator<ExprId> exprIdGenerator;
    private final IdGenerator<ObjectId> objectIdGenerator = ObjectId.createGenerator();
    private final IdGenerator<RelationId> relationIdGenerator = RelationId.createGenerator();
    private final IdGenerator<CTEId> cteIdGenerator = CTEId.createGenerator();
    private final IdGenerator<TableId> talbeIdGenerator = TableId.createGenerator();

    private final Map<CTEId, Set<LogicalCTEConsumer>> cteIdToConsumers = new HashMap<>();
    private final Map<CTEId, Set<Slot>> cteIdToOutputIds = new HashMap<>();

    private final Map<CTEId, LogicalCTEProducer<? extends Plan>> cteIdToProducer = new HashMap<>();

    private final Map<RelationId, Set<Expression>> consumerIdToFilters = new HashMap<>();
    private final Map<RelationId, Long> consumerIdToLimitRows = new HashMap<>();
    // Used to update consumer's stats
    private final Map<CTEId, List<Pair<Multimap<Slot, Slot>, Group>>> cteIdToConsumerGroup = new HashMap<>();
    private final Map<CTEId, LogicalPlan> rewrittenCteProducer = new HashMap<>();
    private final Map<CTEId, LogicalPlan> rewrittenCteConsumer = new HashMap<>();
    // The exprIds which a rule renamed while it rewrote the body of a CTE producer, keyed by the previous exprId.
    // The consumers of that CTE map their slots to the outputs of the producer by exprId and are rewritten before
    // the producer subtree, so every rule which renames an output of a producer body has to publish it here, and
    // RewriteCteChildren refreshes the consumer maps with it. ConstantPropagation is currently the only publisher.
    private final Map<CTEId, Map<ExprId, ExprId>> producerExprIdRemap = new HashMap<>();
    private final Set<String> viewDdlSqlSet = Sets.newHashSet();
    private final SqlCacheContext sqlCacheContext;
    private final boolean showQuery;

    // generate for next id for prepared statement's placeholders, which is
    // connection level
    private final IdGenerator<PlaceholderId> placeHolderIdGenerator = PlaceholderId.createGenerator();
    // relation id to placeholders for prepared statement, ordered by placeholder id
    private final Map<PlaceholderId, Expression> idToPlaceholderRealExpr = new TreeMap<>();
    // map placeholder id to comparison slot, which will used to replace conjuncts
    // directly
    private final Map<PlaceholderId, SlotReference> idToComparisonSlot = new TreeMap<>();

    // collect all hash join conditions to compute node connectivity in join graph
    private final List<Expression> joinFilters = new ArrayList<>();

    private final List<Hint> hints = new ArrayList<>();
    private boolean hintForcePreAggOn = false;

    // the columns in Plan.getExpressions(), such as columns in join condition or
    // filter condition, group by expression
    private final Set<SlotReference> keySlots = Sets.newHashSet();
    private BitSet disableRules;

    // table locks and other planner-scoped resources
    private final PlannerResourceGuard plannerResources = new PlannerResourceGuard();
    // Resources that must outlive planning and remain valid until the statement itself finishes.
    // Keep these separate from plannerResources: NereidsPlanner releases planner resources as soon as
    // physical planning completes, while external split planning can still use statement-scoped objects.
    private final Map<Object, CloseableResource> statementResources = new LinkedHashMap<>();
    private boolean statementResourcesClosed;

    // placeholder params for prepared statement
    private List<Placeholder> placeholders = new ArrayList<>();

    // all tables in query
    private boolean needLockTables = true;

    // tables in this query directly
    private final Map<List<String>, TableIf> tables = Maps.newHashMap();
    // onelevel tables in this query directly,
    // if
    // create v1 as select * from t1
    // create v2 as select * from v1
    // current query is: select * from v2 join t2
    // oneLevelTables will have two data: v2, t2,
    // tables will have 4 data: t1, v1, v2, t2
    private final Map<List<String>, TableIf> oneLevelTables = Maps.newHashMap();
    // tables maybe used by mtmv rewritten in this query,
    // this contains mvs which use table in tables and the tables in mvs
    // such as
    // mv1 use t1, t2.
    // mv2 use mv1, t3, t4.
    // mv3 use t3, t4, t5
    // if query is: select * from t2 join t5
    // mtmvRelatedTables is mv1, mv2, mv3, t1, t2, t3, t4, t5
    private final Map<List<String>, TableIf> mtmvRelatedTables = Maps.newHashMap();
    // collected async mvs
    private final Set<MTMV> candidateMTMVs = Sets.newHashSet();
    // collected sync mvs
    private final Set<MaterializedIndexMeta> candidateMVs = Sets.newHashSet();
    // insert into target tables
    private final Map<List<String>, TableIf> insertTargetTables = Maps.newHashMap();
    private final Set<Properties> queryTableFunctions = new LinkedHashSet<>();
    // Keep the JDBC client and its connection pool out of Gson journal serialization.
    private transient Map<JdbcExternalCatalog, Pair<JdbcClient, Map<String, List<Column>>>> querySchemas;
    private boolean preloadingQuerySchemas;
    // save view's def and sql mode to avoid them change before lock
    private final Map<List<String>, Pair<String, Map<String, String>>> viewInfos = Maps.newHashMap();
    // save insert into schema to avoid schema changed between two read locks
    private final List<Column> insertTargetSchema = new ArrayList<>();
    // for create view support in nereids
    // key is the start and end position of the sql substring that needs to be
    // replaced,
    // and value is the new string used for replacement.
    private final TreeMap<Pair<Integer, Integer>, String> indexInSqlToString = new TreeMap<>(
            new Pair.PairComparator<>());
    // Record table id mapping, the key is the hash code of union catalogId,
    // databaseId, tableId
    // the value is the auto-increment id in the cascades context
    private final Map<List<String>, TableId> tableIdMapping = new LinkedHashMap<>();
    // Record the materialization statistics by id which is used for cost
    // estimation.
    // Maybe return null, which means the id according statistics should calc
    // normally rather than getting
    // form this map
    private final Map<RelationId, Statistics> relationIdToStatisticsMap = new LinkedHashMap<>();

    // Indicates the query is short-circuited in both plan and execution phase,
    // typically
    // for high speed/concurrency point queries
    private boolean isShortCircuitQuery;

    private ShortCircuitQueryContext shortCircuitQueryContext;

    private FormatOptions formatOptions = FormatOptions.getDefault();

    private Set<PlannerHook> plannerHooks = new HashSet<>();

    private String disableJoinReorderReason;

    private Backend groupCommitMergeBackend;

    private final Map<MvccTableInfo, MvccSnapshot> snapshots = Maps.newHashMap();
    private final Map<MvccTableInfo, MvccSnapshot> injectedSnapshots = Maps.newHashMap();
    private final Map<MvccTableInfo, MvccSnapshot> latestSnapshots = Maps.newHashMap();
    private final Map<MvccTableInfo, MvccSnapshot> latestSnapshotFences = Maps.newHashMap();
    private final Map<MvccTableInfo, Map<String, String>> resolvedSnapshotScanParams = Maps.newHashMap();
    private final Map<MvccTableInfo, MvccSnapshot> tableMetadataSnapshots = Maps.newHashMap();
    // Record external tables that can be preloaded before internal table locks are acquired.
    private final Map<Long, ExternalTablePreloadInfo> externalTablePreloadInfos = new LinkedHashMap<>();
    private final Map<ExternalTable, Map<Optional<MvccSnapshot>, Pair<List<Column>, SelectedPartitions>>>
            externalPartitionViews = new IdentityHashMap<>();
    private ExternalMetadataPreloadResult externalMetadataPreloadResult;

    // Present while analyzing an Iceberg INSERT, UPDATE, or MERGE so DEFAULT(column)
    // resolves from the statement-pinned Iceberg write schema.
    private Optional<IcebergWriteSchemaContext> icebergWriteSchemaContext = Optional.empty();

    private boolean privChecked;

    // if greater than 0 means the duration has used
    private long materializedViewRewriteDuration = 0L;

    // Record used table and it's used partitions
    private final Multimap<List<String>, Pair<RelationId, Set<String>>> tableUsedPartitionNameMap =
            HashMultimap.create();
    // Record query common table id to relation id mapping, this is used for mv rewrite
    private final Multimap<Integer, Integer> commonTableIdToRelationIdToMap = HashMultimap.create();

    // Record mtmv and valid partitions map because this is time-consuming behavior
    private final Map<BaseTableInfo, Collection<Partition>> mvCanRewritePartitionsMap = new HashMap<>();

    /// for dictionary sink.
    private List<Backend> usedBackendsDistributing; // report used backends after done distribute planning.
    private long dictionaryUsedSrcVersion; // base table data version used in this refreshing.
    private boolean partialLoadDictionary = false; // really used partial load.

    private boolean prepareStage = false;

    // this record the tmp plan in RBO for later pre materialized view rewrite
    private final List<Plan> tmpPlanForMvRewrite = new ArrayList<>();
    // this record the rewritten plan by mv in RBO phase
    private final List<Plan> rewrittenPlansByMv = new ArrayList<>();
    private boolean forceRecordTmpPlan = false;
    // this record the rule in
    // PreMaterializedViewRewriter.NEED_PRE_REWRITE_RULE_TYPES if is applied
    // successfully
    // or not, if success and in PreRewriteStrategy.FOR_IN_ROB or
    // PreRewriteStrategy.TRY_IN_ROB, mv
    // would be written in RBO phase
    private final BitSet needPreMvRewriteRuleMasks = new BitSet(RuleType.SENTINEL.ordinal());
    // if needed to rewrite in RBO phase, this would be set true
    private boolean needPreMvRewrite = false;
    // mark is rewritten in RBO phase, if rewritten in RBO phase should set true
    private boolean preMvRewritten = false;

    private final Set<List<String>> materializationRewrittenSuccessSet = new HashSet<>();

    private boolean isInsert = false;
    private Optional<Map<TableIf, Set<Expression>>> mvRefreshPredicates = Optional.empty();

    // For Iceberg rewrite operations: store file scan tasks to be used by
    // IcebergScanNode
    // TODO: better solution?
    private List<org.apache.iceberg.FileScanTask> icebergRewriteFileScanTasks = null;
    private volatile ExternalScanTaskCache externalScanTaskCache = new ExternalScanTaskCache();
    // For Iceberg rewrite operations: control whether to use GATHER distribution
    // When true, data will be collected to a single node to avoid generating too many small files
    private boolean useGatherForIcebergRewrite = false;
    private boolean hasNestedColumns;

    private final Set<CTEId> mustInlineCTE = new HashSet<>();

    // CTEs that must be materialized (e.g., containing non-deterministic functions)
    private final Set<CTEId> forceMaterializeCTEs = new HashSet<>();
    private final Set<String> usedAIResourceNames = new LinkedHashSet<>();

    private final Map<String, Integer> lowerCaseTableNamesCache = Maps.newHashMap();
    private final Map<String, Integer> lowerCaseDatabaseNamesCache = Maps.newHashMap();

    public StatementContext() {
        this(ConnectContext.get(), null, 0);
    }

    // For StatementScopeIdGenerator; its fallback only allocates IDs and must not retain a connection.
    public StatementContext(int initialId) {
        this(null, null, initialId);
    }

    public StatementContext(ConnectContext connectContext, OriginStatement originStatement) {
        this(connectContext, originStatement, 0);
    }

    /**
     * StatementContext
     */
    private StatementContext(ConnectContext connectContext, OriginStatement originStatement, int initialId) {
        this(connectContext, originStatement, initialId, false);
    }

    private StatementContext(ConnectContext connectContext, OriginStatement originStatement, int initialId,
            boolean showQuery) {
        this.connectContext = connectContext;
        this.originStatement = originStatement;
        this.showQuery = showQuery;
        exprIdGenerator = ExprId.createGenerator(initialId);
        if (!showQuery && connectContext != null && connectContext.getSessionVariable() != null) {
            if (CacheAnalyzer.canUseSqlCache(connectContext.getSessionVariable())) {
                // cannot set the queryId here because the queryId for the current query is set
                // in the subsequent steps.
                this.sqlCacheContext = new SqlCacheContext(connectContext.getCurrentUserIdentity(),
                        Env.getCurrentEnv().getSqlCacheManager().newMetadataSnapshot());
                if (originStatement != null) {
                    this.sqlCacheContext.setOriginSql(originStatement.originStmt);
                }
            } else {
                this.sqlCacheContext = null;
            }
        } else {
            this.sqlCacheContext = null;
        }
    }

    /**
     * Create a fresh StatementContext for the next EXECUTE of a prepared statement.
     *
     * <p>A prepared statement keeps its StatementContext inside {@code PreparedStatementContext}
     * for the whole lifetime of the connection. Reusing the same object across executions makes
     * its per-statement state (bound tables, CTE maps, statistics, snapshots, connector scope,
     * ...) accumulate and it is only released when the connection closes, which can OOM
     * long-lived connections. Instead of clearing in place, allocate a brand-new context per
     * EXECUTE and copy over only the state that must survive between executions, so the previous
     * context becomes unreachable and is promptly GC'd.
     *
     * <p>Carried over:
     * <ul>
     *   <li>id generator positions, so ids generated during this execution never collide with
     *       ids already present in the cached analyzed plan from PREPARE;</li>
     *   <li>the placeholder real expressions bound by this EXECUTE (the protocol layer fills
     *       them on the previous context before this method runs) and the placeholder list;</li>
     *   <li>the placeholder to comparison-slot registry used by the short-circuit fast path;</li>
     *   <li>the short-circuit and nondeterministic flags that gate the short-circuit fast path
     *       before this execution re-plans.</li>
     * </ul>
     * Everything else (tables, CTEs, statistics, snapshots, planner resources, connector
     * scope, ...) starts empty/fresh on the new context.
     */
    public StatementContext createNextExecuteContext() {
        StatementContext next = copyExpressionState(connectContext, showQuery);
        // Carry over the short-circuit state used to execute the cached prepared plan.
        next.idToComparisonSlot.putAll(idToComparisonSlot);
        next.isShortCircuitQuery = isShortCircuitQuery;
        next.hasNondeterministic = hasNondeterministic;
        return next;
    }

    /**
     * Create a context for a query that filters SHOW output using the already parsed predicate.
     */
    public StatementContext createShowQueryContext(ConnectContext internalContext) {
        return copyExpressionState(internalContext, true);
    }

    public boolean isShowQuery() {
        return showQuery;
    }

    private StatementContext copyExpressionState(ConnectContext context, boolean showQuery) {
        // Already parsed or analyzed expressions may hold ids allocated by this context.
        StatementContext next = new StatementContext(context, originStatement,
                exprIdGenerator.getCurrentId(), showQuery);
        next.objectIdGenerator.resetId(objectIdGenerator.getCurrentId());
        next.relationIdGenerator.resetId(relationIdGenerator.getCurrentId());
        next.cteIdGenerator.resetId(cteIdGenerator.getCurrentId());
        next.talbeIdGenerator.resetId(talbeIdGenerator.getCurrentId());
        next.placeHolderIdGenerator.resetId(placeHolderIdGenerator.getCurrentId());
        next.idToPlaceholderRealExpr.putAll(idToPlaceholderRealExpr);
        next.placeholders = new ArrayList<>(placeholders);
        return next;
    }

    public void setNeedLockTables(boolean needLockTables) {
        this.needLockTables = needLockTables;
    }

    public void setHintForcePreAggOn(boolean preAggOn) {
        this.hintForcePreAggOn = preAggOn;
    }

    public boolean isHintForcePreAggOn() {
        return hintForcePreAggOn;
    }

    /**
     * cache view info to avoid view's def and sql mode changed before lock it.
     *
     * @param qualifiedViewName full qualified name of the view
     * @param view              view need to cache info
     *
     * @return view info, first is view's def sql, second is view's sql mode
     */
    public Pair<String, Map<String, String>> getAndCacheViewInfo(List<String> qualifiedViewName, View view) {
        return viewInfos.computeIfAbsent(qualifiedViewName, k -> {
            String viewDef;
            Map<String, String> sessionVariables;
            view.readLock();
            try {
                viewDef = view.getInlineViewDef();
                sessionVariables = view.getSessionVariables();
            } finally {
                view.readUnlock();
            }
            return Pair.of(viewDef, sessionVariables);
        });
    }

    public void registerQueryTableFunction(Properties properties) {
        queryTableFunctions.add(properties);
    }

    /** Resolve query() after collecting all relations, including insert targets and tables in later join inputs. */
    public void preloadQueryTableFunctionsBeforeLock() {
        if (queryTableFunctions.isEmpty() || !needLockTables || !hasAnyPlanReadLockTable()) {
            return;
        }
        // JDBC prepares the remote SQL to discover its columns. Warm the schema through the normal
        // privilege-checked path so a slow prepare cannot block partition writers during binding.
        querySchemas = new IdentityHashMap<>();
        preloadingQuerySchemas = true;
        try {
            for (Properties properties : queryTableFunctions) {
                new Query(properties).getTable();
            }
        } finally {
            preloadingQuerySchemas = false;
        }
    }

    /** Share only the current plan's schema, never columns from another catalog or execution. */
    public List<Column> getQueryTableColumns(JdbcExternalCatalog catalog, String query) {
        if (querySchemas == null) {
            return catalog.getColumnsFromQuery(query);
        }
        if (preloadingQuerySchemas) {
            return querySchemas.computeIfAbsent(catalog, key -> {
                key.makeSureInitialized();
                // A reset can clear the client after initialization. Two resets must never
                // make two missing client references look like a stable binding.
                JdbcClient client = key.getJdbcClient();
                if (client == null) {
                    throw new AnalysisException("JDBC query catalog changed during planning, please retry");
                }
                return Pair.of(client, new HashMap<>());
            }).second.computeIfAbsent(query, catalog::getColumnsFromQuery);
        }
        synchronized (catalog) {
            validateQueryBinding(catalog, query);
            return querySchemas.get(catalog).second.get(query);
        }
    }

    /** Call under the catalog monitor so reset cannot retire the client during binding or scan setup. */
    public void validateQueryBinding(JdbcExternalCatalog catalog, String query) {
        if (querySchemas == null) {
            return;
        }
        // DROP/CREATE can replace the catalog and ALTER can replace just its client. Never
        // prepare a cache miss under the planner's table locks or reuse the old client's columns.
        Pair<JdbcClient, Map<String, List<Column>>> cached = querySchemas.get(catalog);
        if (cached == null || cached.first != catalog.getJdbcClient() || !cached.second.containsKey(query)) {
            throw new AnalysisException("JDBC query catalog changed during planning, please retry");
        }
    }

    public Map<List<String>, TableIf> getInsertTargetTables() {
        return insertTargetTables;
    }

    public Map<List<String>, TableIf> getMtmvRelatedTables() {
        return mtmvRelatedTables;
    }

    public Map<List<String>, TableIf> getTables() {
        return tables;
    }

    public Map<List<String>, TableIf> getOneLevelTables() {
        return oneLevelTables;
    }

    public Set<MTMV> getCandidateMTMVs() {
        return candidateMTMVs;
    }

    public Set<MaterializedIndexMeta> getCandidateMVs() {
        return candidateMVs;
    }

    public List<Column> getInsertTargetSchema() {
        return insertTargetSchema;
    }

    public void setTables(Map<List<String>, TableIf> tables) {
        this.tables.clear();
        this.tables.putAll(tables);
    }

    /** get table by table name, try to get from information from dumpfile first */
    public TableIf getAndCacheTable(List<String> tableQualifier, TableFrom tableFrom,
            Optional<UnboundRelation> unboundRelation) {
        Map<List<String>, TableIf> tables;
        switch (tableFrom) {
            case QUERY:
                tables = this.tables;
                break;
            case INSERT_TARGET:
                tables = this.insertTargetTables;
                break;
            case MTMV:
                tables = this.mtmvRelatedTables;
                break;
            default:
                throw new AnalysisException("Unknown table from " + tableFrom);
        }
        return tables.computeIfAbsent(tableQualifier, k -> {
            // Register exact metadata revision cells before resolving the table so concurrent
            // invalidations (including cold external refreshes) hit an existing cell without
            // needing any global counter or cross-table fence.
            boolean watchSqlCache = tableFrom != TableFrom.INSERT_TARGET && shouldWatchSqlCacheMetadata();
            if (watchSqlCache) {
                watchTableNameBeforeResolve(k);
            }
            TableIf table = RelationUtil.getTable(k, connectContext.getEnv(), unboundRelation);
            TableIf resolved = tableFrom == TableFrom.QUERY ? ExternalUtil.resolveForRead(table) : table;
            if (watchSqlCache) {
                watchResolvedTable(k, resolved);
            }
            return resolved;
        });
    }

    private boolean shouldWatchSqlCacheMetadata() {
        if (sqlCacheContext == null || isInsert) {
            return false;
        }
        if (connectContext != null) {
            MysqlCommand command = connectContext.getCommand();
            if (command == MysqlCommand.COM_STMT_PREPARE || command == MysqlCommand.COM_STMT_EXECUTE) {
                return false;
            }
        }
        return true;
    }

    /** Pre-watch a resolved table or candidate MTMV before acquiring table read locks. */
    public void watchTableMetadata(TableIf table) {
        if (table != null && shouldWatchSqlCacheMetadata()) {
            sqlCacheContext.watchTable(table);
        }
    }

    private void watchResolvedTable(List<String> tableQualifier, TableIf table) {
        if (table == null || !shouldWatchSqlCacheMetadata()) {
            return;
        }
        if (tableQualifier != null && tableQualifier.size() == 3) {
            sqlCacheContext.watchTable(table, tableQualifier.get(0), tableQualifier.get(1), tableQualifier.get(2));
        } else {
            sqlCacheContext.watchTable(table);
        }
    }

    private void watchTableNameBeforeResolve(List<String> tableQualifier) {
        if (tableQualifier == null || tableQualifier.size() != 3 || !shouldWatchSqlCacheMetadata()) {
            return;
        }
        sqlCacheContext.watchTableNameBeforeResolve(
                tableQualifier.get(0), tableQualifier.get(1), tableQualifier.get(2));
    }

    public void setConnectContext(ConnectContext connectContext) {
        this.connectContext = connectContext;
        // Prepared statements reuse their StatementContext across executions. Each execution must
        // capture the weights currently effective in the owning ConnectContext.
        this.costWeight = null;
    }

    public void setHasNondeterministic(boolean hasNondeterministic) {
        this.hasNondeterministic = hasNondeterministic;
    }

    public boolean hasNondeterministic() {
        return hasNondeterministic;
    }

    public void recordAliasUdf() {
        hasAliasUdf = true;
    }

    public boolean hasAliasUdf() {
        return hasAliasUdf;
    }

    public ConnectContext getConnectContext() {
        return connectContext;
    }

    /** Get the cost weights shared by all cost calculations in this statement. */
    public CostWeight getCostWeight() {
        if (costWeight == null) {
            costWeight = CostWeight.get(connectContext.getSessionVariable());
        }
        return costWeight;
    }

    public Set<String> getUsedAIResourceNames() {
        return Collections.unmodifiableSet(usedAIResourceNames);
    }

    public void registerUsedAIResourceName(String resourceName) {
        if (Strings.isNullOrEmpty(resourceName)) {
            throw new AnalysisException("AI resource name can not be empty");
        }
        usedAIResourceNames.add(resourceName);
    }

    /**
     * Register an external relation that may preload metadata before internal table locks are acquired.
     *
     * @param table external table referenced by the relation
     * @param tableSnapshot optional explicit snapshot specification on the relation
     * @param scanParams optional relation scan parameters such as branch or tag
     */
    public void registerExternalTableForPreload(TableIf table, Optional<TableSnapshot> tableSnapshot,
            Optional<TableScanParams> scanParams) {
        if (!(table instanceof ExternalTable) || !table.supportsExternalMetadataPreload()) {
            return;
        }
        ExternalTablePreloadInfo preloadInfo = externalTablePreloadInfos.computeIfAbsent(table.getId(),
                id -> new ExternalTablePreloadInfo((ExternalTable) table));
        if (tableSnapshot.isPresent() || scanParams.isPresent()) {
            // Preload runs before binding has resolved relation options to an exact snapshot. Treat
            // every option-bearing relation as non-latest so warmup cannot pin another alias's state.
            preloadInfo.markNonLatestRelation();
        } else {
            preloadInfo.markLatestRelation();
        }
    }

    /**
     * Capture partition column types before materializing a complete view and validate them afterwards.
     * A metastore schema change during loading must not relabel old partition keys with the new types.
     */
    public SelectedPartitions preloadExternalPartitionView(ExternalTable table, Optional<MvccSnapshot> snapshot) {
        List<Column> partitionColumns = ImmutableList.copyOf(table.getPartitionColumns(snapshot).stream()
                .map(Column::new).collect(Collectors.toList()));
        SelectedPartitions partitions = table.preloadPartitionView(snapshot);
        com.google.common.base.Preconditions.checkState(
                partitionColumns.equals(table.getPartitionColumns(snapshot)),
                "External partition schema changed while preloading: %s", table.getName());
        externalPartitionViews.computeIfAbsent(table, ignored -> Maps.newHashMap())
                .put(partitionViewSnapshot(snapshot), Pair.of(partitionColumns, Objects.requireNonNull(partitions)));
        return partitions;
    }

    /**
     * Reuse a complete partition view captured before locking or during MV dependency collection.
     * Historical aliases must match their snapshot; an EmptyMvccSnapshot carries no version selector.
     * Reject a changed partition schema rather than pruning old partition keys with new column types.
     */
    public Optional<SelectedPartitions> getExternalPartitionView(
            ExternalTable table, Optional<MvccSnapshot> snapshot) {
        return Optional.ofNullable(externalPartitionViews.get(table))
                .map(views -> views.get(partitionViewSnapshot(snapshot)))
                .map(view -> {
                    com.google.common.base.Preconditions.checkState(
                            view.first.equals(table.getPartitionColumns(snapshot)),
                            "External partition schema changed after preloading: %s", table.getName());
                    return view.second;
                });
    }

    private Optional<MvccSnapshot> partitionViewSnapshot(Optional<MvccSnapshot> snapshot) {
        return snapshot.filter(value -> !(value instanceof EmptyMvccSnapshot));
    }

    public void setOriginStatement(OriginStatement originStatement) {
        this.originStatement = originStatement;
        if (originStatement != null && sqlCacheContext != null) {
            sqlCacheContext.setOriginSql(originStatement.originStmt.trim());
        }
    }

    public OriginStatement getOriginStatement() {
        return originStatement;
    }

    public Stopwatch getStopwatch() {
        return stopwatch;
    }

    public Stopwatch getMaterializedViewStopwatch() {
        return materializedViewStopwatch;
    }

    public long getMaterializedViewRewriteDuration() {
        return materializedViewRewriteDuration;
    }

    public void addMaterializedViewRewriteDuration(long millisecond) {
        materializedViewRewriteDuration += millisecond;
    }

    public void setMaxNAryInnerJoin(int maxNAryInnerJoin) {
        if (maxNAryInnerJoin > this.maxNAryInnerJoin) {
            this.maxNAryInnerJoin = maxNAryInnerJoin;
        }
    }

    public int getMaxNAryInnerJoin() {
        return maxNAryInnerJoin;
    }

    public void setMaxContinuousJoin(int joinCount) {
        if (joinCount > this.joinCount) {
            this.joinCount = joinCount;
        }
    }

    public boolean isShortCircuitQuery() {
        return isShortCircuitQuery;
    }

    public void setShortCircuitQuery(boolean shortCircuitQuery) {
        isShortCircuitQuery = shortCircuitQuery;
    }

    public ShortCircuitQueryContext getShortCircuitQueryContext() {
        return shortCircuitQueryContext;
    }

    public void setShortCircuitQueryContext(ShortCircuitQueryContext shortCircuitQueryContext) {
        this.shortCircuitQueryContext = shortCircuitQueryContext;
    }

    public Optional<SqlCacheContext> getSqlCacheContext() {
        return Optional.ofNullable(sqlCacheContext);
    }

    public boolean isDpHyp() {
        return isDpHyp;
    }

    public void setDpHyp(boolean dpHyp) {
        isDpHyp = dpHyp;
    }

    public ExprId getNextExprId() {
        return exprIdGenerator.getNextId();
    }

    public IdGenerator<ExprId> getExprIdGenerator() {
        return exprIdGenerator;
    }

    public CTEId getNextCTEId() {
        return cteIdGenerator.getNextId();
    }

    public ObjectId getNextObjectId() {
        return objectIdGenerator.getNextId();
    }

    public RelationId getNextRelationId() {
        return relationIdGenerator.getNextId();
    }

    public TableId getNextTableId() {
        return talbeIdGenerator.getNextId();
    }

    public void setParsedStatement(StatementBase parsedStatement) {
        this.parsedStatement = parsedStatement;
    }

    /** getOrRegisterCache */
    public synchronized <T> T getOrRegisterCache(String key, Supplier<T> cacheSupplier) {
        Supplier<T> supplier = (Supplier<T>) contextCacheMap.get(key);
        if (supplier == null) {
            contextCacheMap.put(key, (Supplier<Object>) Suppliers.memoize(cacheSupplier));
            supplier = cacheSupplier;
        }
        return supplier.get();
    }

    public synchronized BitSet getOrCacheDisableRules(SessionVariable sessionVariable) {
        if (this.disableRules != null) {
            return this.disableRules;
        }
        this.disableRules = sessionVariable.getDisableNereidsRules();
        return this.disableRules;
    }

    /**
     * Some value of the cacheKey may change, invalid cache when value change
     */
    public synchronized void invalidCache(String cacheKey) {
        contextCacheMap.remove(cacheKey);
        if (cacheKey.equalsIgnoreCase(SessionVariable.DISABLE_NEREIDS_RULES)) {
            this.disableRules = null;
        }
    }

    public ColumnAliasGenerator getColumnAliasGenerator() {
        return columnAliasGenerator == null
                ? columnAliasGenerator = new ColumnAliasGenerator()
                : columnAliasGenerator;
    }

    public String generateColumnName() {
        return getColumnAliasGenerator().getNextAlias();
    }

    public StatementBase getParsedStatement() {
        return parsedStatement;
    }

    public Map<CTEId, Set<LogicalCTEConsumer>> getCteIdToConsumers() {
        return cteIdToConsumers;
    }

    public Map<CTEId, Set<Slot>> getCteIdToOutputIds() {
        return cteIdToOutputIds;
    }

    public Map<RelationId, Set<Expression>> getConsumerIdToFilters() {
        return consumerIdToFilters;
    }

    public Map<RelationId, Long> getConsumerIdToLimitRows() {
        return consumerIdToLimitRows;
    }

    public PlaceholderId getNextPlaceholderId() {
        return placeHolderIdGenerator.getNextId();
    }

    public Map<PlaceholderId, Expression> getIdToPlaceholderRealExpr() {
        return idToPlaceholderRealExpr;
    }

    public Map<PlaceholderId, SlotReference> getIdToComparisonSlot() {
        return idToComparisonSlot;
    }

    public Map<CTEId, List<Pair<Multimap<Slot, Slot>, Group>>> getCteIdToConsumerGroup() {
        return cteIdToConsumerGroup;
    }

    public Map<CTEId, LogicalPlan> getRewrittenCteProducer() {
        return rewrittenCteProducer;
    }

    public Map<CTEId, LogicalPlan> getRewrittenCteConsumer() {
        return rewrittenCteConsumer;
    }

    /**
     * Record that a rule renamed exprIds while it rewrote the body of a CTE producer. Rules may rename more than
     * once, so the mappings are accumulated instead of replaced, and a reader has to follow the chain to its end.
     */
    public void addProducerExprIdRemap(CTEId cteId, Map<ExprId, ExprId> renamedExprIds) {
        producerExprIdRemap.computeIfAbsent(cteId, k -> new HashMap<>()).putAll(renamedExprIds);
    }

    /** The exprIds renamed while rewriting the body of a CTE producer, keyed by their previous exprId. */
    public Map<ExprId, ExprId> getProducerExprIdRemap(CTEId cteId) {
        return producerExprIdRemap.getOrDefault(cteId, Collections.emptyMap());
    }

    /** Clear CTE-related rewrite and memo state before rebuilding it from a new plan tree. */
    public void clearCteEnvironment() {
        cteIdToConsumers.clear();
        cteIdToOutputIds.clear();
        cteIdToProducer.clear();
        consumerIdToFilters.clear();
        consumerIdToLimitRows.clear();
        cteIdToConsumerGroup.clear();
        rewrittenCteProducer.clear();
        rewrittenCteConsumer.clear();
        producerExprIdRemap.clear();
    }

    /**
     * Snapshot current CTE-related environment for temporary rewrite/optimization.
     */
    public CteEnvironmentSnapshot cacheCteEnvironment() {
        return new CteEnvironmentSnapshot(
                copyMapOfSets(cteIdToConsumers),
                copyMapOfSets(cteIdToOutputIds),
                new HashMap<>(cteIdToProducer),
                copyMapOfSets(consumerIdToFilters),
                new HashMap<>(consumerIdToLimitRows),
                copyMapOfLists(cteIdToConsumerGroup),
                new HashMap<>(rewrittenCteProducer),
                new HashMap<>(rewrittenCteConsumer),
                copyMapOfMaps(producerExprIdRemap));
    }

    /** Restore CTE-related environment from snapshot. */
    public void restoreCteEnvironment(CteEnvironmentSnapshot snapshot) {
        cteIdToConsumers.clear();
        cteIdToConsumers.putAll(snapshot.cteIdToConsumers);

        cteIdToOutputIds.clear();
        cteIdToOutputIds.putAll(snapshot.cteIdToOutputIds);

        cteIdToProducer.clear();
        cteIdToProducer.putAll(snapshot.cteIdToProducer);

        consumerIdToFilters.clear();
        consumerIdToFilters.putAll(snapshot.consumerIdToFilters);

        consumerIdToLimitRows.clear();
        consumerIdToLimitRows.putAll(snapshot.consumerIdToLimitRows);

        cteIdToConsumerGroup.clear();
        cteIdToConsumerGroup.putAll(snapshot.cteIdToConsumerGroup);

        rewrittenCteProducer.clear();
        rewrittenCteProducer.putAll(snapshot.rewrittenCteProducer);

        rewrittenCteConsumer.clear();
        rewrittenCteConsumer.putAll(snapshot.rewrittenCteConsumer);

        producerExprIdRemap.clear();
        producerExprIdRemap.putAll(snapshot.producerExprIdRemap);
    }

    private static <K, V, W> Map<K, Map<V, W>> copyMapOfMaps(Map<K, Map<V, W>> source) {
        Map<K, Map<V, W>> copied = new HashMap<>();
        for (Map.Entry<K, Map<V, W>> entry : source.entrySet()) {
            copied.put(entry.getKey(), new HashMap<>(entry.getValue()));
        }
        return copied;
    }

    private static <K, V> Map<K, Set<V>> copyMapOfSets(Map<K, Set<V>> source) {
        Map<K, Set<V>> copied = new HashMap<>();
        for (Map.Entry<K, Set<V>> entry : source.entrySet()) {
            copied.put(entry.getKey(), new HashSet<>(entry.getValue()));
        }
        return copied;
    }

    private static <K, V> Map<K, List<V>> copyMapOfLists(Map<K, List<V>> source) {
        Map<K, List<V>> copied = new HashMap<>();
        for (Map.Entry<K, List<V>> entry : source.entrySet()) {
            copied.put(entry.getKey(), new ArrayList<>(entry.getValue()));
        }
        return copied;
    }

    /** Holder for cached CTE-related environment. */
    public static class CteEnvironmentSnapshot {
        private final Map<CTEId, Set<LogicalCTEConsumer>> cteIdToConsumers;
        private final Map<CTEId, Set<Slot>> cteIdToOutputIds;
        private final Map<CTEId, LogicalCTEProducer<? extends Plan>> cteIdToProducer;
        private final Map<RelationId, Set<Expression>> consumerIdToFilters;
        private final Map<RelationId, Long> consumerIdToLimitRows;
        private final Map<CTEId, List<Pair<Multimap<Slot, Slot>, Group>>> cteIdToConsumerGroup;
        private final Map<CTEId, LogicalPlan> rewrittenCteProducer;
        private final Map<CTEId, LogicalPlan> rewrittenCteConsumer;
        private final Map<CTEId, Map<ExprId, ExprId>> producerExprIdRemap;

        /**
         * cte related structures in StatementContext
         */
        public CteEnvironmentSnapshot(
                Map<CTEId, Set<LogicalCTEConsumer>> cteIdToConsumers,
                Map<CTEId, Set<Slot>> cteIdToOutputIds,
                Map<CTEId, LogicalCTEProducer<? extends Plan>> cteIdToProducer,
                Map<RelationId, Set<Expression>> consumerIdToFilters,
                Map<RelationId, Long> consumerIdToLimitRows,
                Map<CTEId, List<Pair<Multimap<Slot, Slot>, Group>>> cteIdToConsumerGroup,
                Map<CTEId, LogicalPlan> rewrittenCteProducer,
                Map<CTEId, LogicalPlan> rewrittenCteConsumer,
                Map<CTEId, Map<ExprId, ExprId>> producerExprIdRemap) {
            this.cteIdToConsumers = cteIdToConsumers;
            this.cteIdToOutputIds = cteIdToOutputIds;
            this.cteIdToProducer = cteIdToProducer;
            this.consumerIdToFilters = consumerIdToFilters;
            this.consumerIdToLimitRows = consumerIdToLimitRows;
            this.cteIdToConsumerGroup = cteIdToConsumerGroup;
            this.rewrittenCteProducer = rewrittenCteProducer;
            this.rewrittenCteConsumer = rewrittenCteConsumer;
            this.producerExprIdRemap = producerExprIdRemap;
        }
    }

    public void addViewDdlSql(String ddlSql) {
        this.viewDdlSqlSet.add(ddlSql);
    }

    public List<String> getViewDdlSqls() {
        return ImmutableList.copyOf(viewDdlSqlSet);
    }

    public void addHint(Hint hint) {
        this.hints.add(hint);
    }

    public List<Hint> getHints() {
        return ImmutableList.copyOf(hints);
    }

    public List<Expression> getJoinFilters() {
        return joinFilters;
    }

    public void addJoinFilters(Collection<Expression> newJoinFilters) {
        this.joinFilters.addAll(newJoinFilters);
    }

    public boolean isHasUnknownColStats() {
        return hasUnknownColStats;
    }

    public void setHasUnknownColStats(boolean hasUnknownColStats) {
        this.hasUnknownColStats = hasUnknownColStats;
    }

    public TreeMap<Pair<Integer, Integer>, String> getIndexInSqlToString() {
        return indexInSqlToString;
    }

    public void addIndexInSqlToString(Pair<Integer, Integer> pair, String replacement) {
        indexInSqlToString.put(pair, replacement);
    }

    public void addStatistics(Id id, Statistics statistics) {
        if (id instanceof RelationId) {
            this.relationIdToStatisticsMap.put((RelationId) id, statistics);
        }
    }

    /**
     * get used mv hint by hint name
     *
     * @param useMvName hint name, can either be USE_MV or NO_USE_MV
     * @return optional of useMvHint
     */
    public Optional<UseMvHint> getUseMvHint(String useMvName) {
        for (Hint hint : getHints()) {
            if (hint.isSyntaxError()) {
                continue;
            }
            if (hint.getHintName().equalsIgnoreCase(useMvName)) {
                return Optional.of((UseMvHint) hint);
            }
        }
        return Optional.empty();
    }

    public Optional<Statistics> getStatistics(Id id) {
        if (id instanceof RelationId) {
            return Optional.ofNullable(this.relationIdToStatisticsMap.get((RelationId) id));
        }
        return Optional.empty();
    }

    @VisibleForTesting
    public Map<RelationId, Statistics> getRelationIdToStatisticsMap() {
        return relationIdToStatisticsMap;
    }

    /**
     * lock all table collect by TableCollector
     */
    public synchronized void lock() {
        if (!needLockTables
                || (tables.isEmpty() && mtmvRelatedTables.isEmpty() && insertTargetTables.isEmpty())
                || !plannerResources.isEmpty()) {
            return;
        }
        PriorityQueue<TableIf> tableIfs = new PriorityQueue<>(
                tables.size() + mtmvRelatedTables.size() + insertTargetTables.size(),
                Comparator.comparing(TableIf::getId));
        tableIfs.addAll(tables.values());
        tableIfs.addAll(mtmvRelatedTables.values());
        tableIfs.addAll(insertTargetTables.values());
        String queryId = connectContext == null ? "" : DebugUtil.printId(connectContext.queryId());
        while (!tableIfs.isEmpty()) {
            TableIf tableIf = tableIfs.poll();
            if (!tableIf.needReadLockWhenPlan()) {
                continue;
            }
            if (!tableIf.tryReadLock(1, TimeUnit.MINUTES)) {
                close();
                throw new RuntimeException("Failed to get read lock on table:" + tableIf.getName());
            }
            plannerResources.add(tableIf::readUnlock, tableIf.getNameWithFullQualifiers(), queryId);
        }
    }

    /** releasePlannerResources */
    public synchronized void releasePlannerResources() {
        queryTableFunctions.clear();
        querySchemas = null;
        plannerResources.releaseAll();
    }

    /**
     * Returns one closeable resource per statement key and closes it when this statement is closed.
     * The supplier is invoked at most once for a key. This is intentionally independent from planner locks,
     * whose lifetime ends at the end of Nereids planning.
     */
    @SuppressWarnings("unchecked")
    public synchronized <T extends Closeable> T getOrRegisterStatementResource(
            Object resourceKey, java.util.function.Supplier<T> supplier) {
        if (statementResourcesClosed) {
            throw new IllegalStateException("Statement resources are already closed");
        }
        CloseableResource existing = statementResources.get(resourceKey);
        if (existing != null) {
            return (T) existing.resource;
        }
        T resource = supplier.get();
        statementResources.put(resourceKey, new CloseableResource(
                String.valueOf(resourceKey), Thread.currentThread().getName(),
                originStatement == null ? null : originStatement.originStmt, resource));
        return resource;
    }

    private synchronized void releaseStatementResources() {
        if (statementResourcesClosed) {
            return;
        }
        statementResourcesClosed = true;
        Throwable throwable = null;
        List<CloseableResource> resources = new ArrayList<>(statementResources.values());
        statementResources.clear();
        for (int i = resources.size() - 1; i >= 0; i--) {
            try {
                resources.get(i).close();
            } catch (Throwable t) {
                if (throwable == null) {
                    throwable = t;
                }
            }
        }
        if (throwable != null) {
            Throwables.throwIfInstanceOf(throwable, RuntimeException.class);
            throw new IllegalStateException("Release statement resource failed", throwable);
        }
    }

    @Override
    public void close() {
        clearExternalScanTasks();
        try {
            releaseStatementResources();
        } finally {
            releasePlannerResources();
            externalPartitionViews.clear();
            // Always release temporary pre-lookup watches at statement end. Remote Arrow Flight
            // queries (!isReturnResultFromLocal()) only defer coordinator/scan cleanup for DoGet
            // and never publish SQL cache entries after execute() returns.
            if (sqlCacheContext != null) {
                sqlCacheContext.clearWatchedMetadataVersions();
            }
        }
    }

    public List<Placeholder> getPlaceholders() {
        return placeholders;
    }

    public void setPlaceholders(List<Placeholder> placeholders) {
        this.placeholders = placeholders;
    }

    public void setFormatOptions(FormatOptions options) {
        this.formatOptions = options;
    }

    public FormatOptions getFormatOptions() {
        return formatOptions;
    }

    public Set<PlannerHook> getPlannerHooks() {
        return plannerHooks;
    }

    /**
     * Clear materialize hooks by targetHooks to control not rewritten by mv
     */
    public void clearMaterializedHooksBy(Set<PlannerHook> targetHooks) {
        this.plannerHooks = targetHooks;
    }

    public void addPlannerHook(PlannerHook plannerHook) {
        this.plannerHooks.add(plannerHook);
    }

    /**
     * Load snapshot information of mvcc for a specific table.
     *
     * @param specificTable specific table to load snapshot for.
     * @param tableSnapshot table snapshot info
     * @param scanParams table scan params (e.g., branch/tag for Iceberg tables)
     */
    public Optional<MvccSnapshot> loadSnapshots(TableIf specificTable, Optional<TableSnapshot> tableSnapshot,
            Optional<TableScanParams> scanParams) {
        if (!(specificTable instanceof MvccTable)) {
            return Optional.empty();
        }
        MvccTableInfo mvccTableInfo = new MvccTableInfo(specificTable,
                versionKeyOf(tableSnapshot, scanParams));
        MvccSnapshot snapshot;
        if (scanParams != null && scanParams.isPresent() && scanParams.get().isOptions()) {
            // OPTIONS defines a relation-scoped projection, so aliases with the same selector
            // reuse one handle while different selectors never overwrite each other.
            snapshot = snapshots.get(mvccTableInfo);
            if (snapshot == null) {
                MvccTable mvccTable = (MvccTable) specificTable;
                if (mvccTable.requiresLatestSnapshotFence(tableSnapshot, scanParams)) {
                    MvccTableInfo latestKey = new MvccTableInfo(specificTable);
                    MvccSnapshot latestFence = latestSnapshotFences.computeIfAbsent(latestKey,
                            key -> latestSnapshots.containsKey(key)
                                    ? latestSnapshots.get(key) : mvccTable.loadLatestSnapshotFence());
                    // Planning options still need separate projections, but their version selector
                    // must come from one statement fence rather than separate live latest reads.
                    snapshot = mvccTable.loadSnapshot(tableSnapshot, scanParams, Optional.of(latestFence));
                } else {
                    snapshot = mvccTable.loadSnapshot(tableSnapshot, scanParams);
                }
                snapshots.put(mvccTableInfo, snapshot);
                scanParams.flatMap(TableScanParams::getResolvedMapParams)
                        .ifPresent(params -> resolvedSnapshotScanParams.put(mvccTableInfo, params));
            } else if (resolvedSnapshotScanParams.containsKey(mvccTableInfo)) {
                // Snapshot de-duplication also de-duplicates dynamic option resolution. Seed later
                // aliases so their scan phase consumes the selector used by the cached snapshot.
                scanParams.get().reuseResolvedMapParams(resolvedSnapshotScanParams.get(mvccTableInfo));
            }
        } else if (tableSnapshot.isPresent() || scanParams.isPresent()) {
            snapshot = ((MvccTable) specificTable).loadSnapshot(tableSnapshot, scanParams);
        } else {
            // Keep latest metadata separate: a historical relation may temporarily become the
            // table-scoped snapshot, but it must not redefine what a later latest relation sees.
            snapshot = latestSnapshots.computeIfAbsent(mvccTableInfo,
                    key -> latestSnapshotFences.containsKey(key)
                            ? ((MvccTable) specificTable).loadSnapshot(tableSnapshot, scanParams,
                                    Optional.of(latestSnapshotFences.get(key)))
                            : ((MvccTable) specificTable).loadSnapshot(tableSnapshot, scanParams));
            // A full latest projection is also a valid version fence. Recording it makes
            // plain-first and options-first aliases pin the same statement version.
            latestSnapshotFences.putIfAbsent(mvccTableInfo, snapshot);
        }
        snapshots.put(mvccTableInfo, snapshot);
        tableMetadataSnapshots.putIfAbsent(new MvccTableInfo(specificTable), snapshot);
        return Optional.of(snapshot);
    }

    /**
     * Clear MVCC state retained by a prepared statement between executions. A snapshot fence belongs
     * to one EXECUTE only; carrying it forward would make a later commit permanently invisible.
     */
    public void resetMvccSnapshots() {
        externalPartitionViews.clear();
        injectedSnapshots.clear();
        snapshots.clear();
        latestSnapshots.clear();
        latestSnapshotFences.clear();
        resolvedSnapshotScanParams.clear();
        tableMetadataSnapshots.clear();
        ExternalScanTaskCache oldCache = externalScanTaskCache;
        externalScanTaskCache = new ExternalScanTaskCache();
        oldCache.invalidate();
        icebergWriteSchemaContext = Optional.empty();
        // PREPARE keeps preload candidates, but completion belongs to one analysis pass and must
        // not suppress preloading after the next EXECUTE resets its snapshot generation.
        externalMetadataPreloadResult = null;
    }

    public void resetMvccSnapshotsForRetry() {
        // MTMV refresh partitions and rewrite inputs were selected against these task-owned fences.
        // Only planner-loaded metadata may advance when the same execution retries planning.
        Map<MvccTableInfo, MvccSnapshot> preservedSnapshots = Maps.newHashMap(injectedSnapshots);
        resetMvccSnapshots();
        preservedSnapshots.forEach(this::setSnapshot);
    }

    /**
     * Obtain snapshot information of mvcc
     *
     * @param tableIf tableIf
     * @return MvccSnapshot
     */
    public Optional<MvccSnapshot> getSnapshot(TableIf tableIf) {
        if (!(tableIf instanceof MvccTable)) {
            return Optional.empty();
        }
        MvccTableInfo defaultKey = new MvccTableInfo(tableIf);
        MvccSnapshot defaultSnapshot = snapshots.get(defaultKey);
        if (defaultSnapshot != null) {
            return Optional.of(defaultSnapshot);
        }
        MvccSnapshot only = null;
        for (Map.Entry<MvccTableInfo, MvccSnapshot> entry : snapshots.entrySet()) {
            if (defaultKey.isSameTable(entry.getKey())) {
                if (only != null) {
                    return Optional.empty();
                }
                only = entry.getValue();
            }
        }
        return Optional.ofNullable(only);
    }

    public Optional<MvccSnapshot> getSnapshot(TableIf tableIf, Optional<TableSnapshot> tableSnapshot,
            Optional<TableScanParams> scanParams) {
        if (!(tableIf instanceof MvccTable)) {
            return Optional.empty();
        }
        return Optional.ofNullable(snapshots.get(
                new MvccTableInfo(tableIf, versionKeyOf(tableSnapshot, scanParams))));
    }

    /**
     * Return a validated statement projection for metadata consumers without relation identity.
     */
    public Optional<MvccSnapshot> getSnapshotForTableMetadata(TableIf tableIf) {
        Optional<MvccSnapshot> unambiguous = getSnapshot(tableIf);
        if (unambiguous.isPresent() || !(tableIf instanceof MvccTable)) {
            return unambiguous;
        }
        // Descriptor serialization has no relation key. Reuse a validated statement projection
        // instead of reopening a neutral handle after multiple OPTIONS aliases were bound.
        return Optional.ofNullable(tableMetadataSnapshots.get(new MvccTableInfo(tableIf)));
    }

    private static String versionKeyOf(Optional<TableSnapshot> tableSnapshot,
            Optional<TableScanParams> scanParams) {
        // Limit the backport to relation-scoped OPTIONS: branch-4.1's older Iceberg/Paimon
        // time-travel paths still resolve their handles outside this map, while OPTIONS needs an
        // exact content key shared by analysis and scan planning.
        if (scanParams != null && scanParams.isPresent() && scanParams.get().isOptions()) {
            TableScanParams params = scanParams.get();
            StringBuilder key = new StringBuilder("p");
            appendVersionKeyPart(key, params.getParamType());
            Map<String, String> sortedParams = new TreeMap<>(params.getMapParams());
            key.append('m').append(sortedParams.size()).append(':');
            for (Map.Entry<String, String> entry : sortedParams.entrySet()) {
                // Length prefixes preserve entry boundaries even when user values contain Map.toString()
                // delimiters; sorting separately keeps semantically identical maps order-independent.
                appendVersionKeyPart(key, entry.getKey());
                appendVersionKeyPart(key, entry.getValue());
            }
            key.append('l').append(params.getListParams().size()).append(':');
            for (String value : params.getListParams()) {
                appendVersionKeyPart(key, value);
            }
            return key.toString();
        }
        return "";
    }

    private static void appendVersionKeyPart(StringBuilder key, Object value) {
        String text = String.valueOf(value);
        key.append(text.length()).append(':').append(text);
    }

    /**
     * Obtain snapshot information of mvcc
     *
     * @param mvccTableInfo mvccTableInfo
     * @param snapshot      snapshot
     */
    public void setSnapshot(MvccTableInfo mvccTableInfo, MvccSnapshot snapshot) {
        injectedSnapshots.put(mvccTableInfo, snapshot);
        // Injected snapshots are execution fences (for example MTMV refresh); an unqualified
        // relation must reuse that fence instead of treating the latest-snapshot cache as empty.
        latestSnapshots.put(mvccTableInfo, snapshot);
        snapshots.put(mvccTableInfo, snapshot);
    }

    public Collection<ExternalTablePreloadInfo> getExternalTablePreloadInfos() {
        return Collections.unmodifiableCollection(externalTablePreloadInfos.values());
    }

    public int getExternalTablePreloadCandidateCount() {
        return externalTablePreloadInfos.size();
    }

    public boolean hasAnyPlanReadLockTable() {
        return containsPlanReadLockTable(tables.values())
                || containsPlanReadLockTable(mtmvRelatedTables.values())
                || containsPlanReadLockTable(insertTargetTables.values());
    }

    public Optional<ExternalMetadataPreloadResult> getExternalMetadataPreloadResult() {
        return Optional.ofNullable(externalMetadataPreloadResult);
    }

    public void setExternalMetadataPreloadResult(ExternalMetadataPreloadResult result) {
        this.externalMetadataPreloadResult = result;
    }

    private boolean containsPlanReadLockTable(Collection<TableIf> tableIfs) {
        for (TableIf tableIf : tableIfs) {
            if (tableIf.needReadLockWhenPlan()) {
                return true;
            }
        }
        return false;
    }

    private static class CloseableResource implements Closeable {
        public final String resourceName;
        public final String threadName;
        public final String sql;

        private final Closeable resource;

        private boolean closed;

        public CloseableResource(String resourceName, String threadName, String sql, Closeable resource) {
            this.resourceName = resourceName;
            this.threadName = threadName;
            this.sql = sql;
            this.resource = resource;
        }

        @Override
        public void close() {
            if (!closed) {
                try {
                    resource.close();
                } catch (Throwable t) {
                    Throwables.throwIfInstanceOf(t, RuntimeException.class);
                    throw new IllegalStateException("Close resource failed: " + t.getMessage(), t);
                }
                closed = true;
            }
        }

        @Override
        public String toString() {
            return "\nResource {\n  name: " + resourceName + ",\n  thread: " + threadName
                    + ",\n  sql:\n" + sql + "\n}";
        }
    }

    public void addKeySlot(SlotReference slot) {
        keySlots.add(slot);
    }

    public boolean isKeySlot(SlotReference slot) {
        return keySlots.contains(slot);
    }

    /** Get table id with lazy */
    public TableId getTableId(TableIf tableIf) {
        TableId tableId = this.tableIdMapping.get(tableIf.getFullQualifiers());
        if (tableId != null) {
            return tableId;
        }
        tableId = StatementScopeIdGenerator.newTableId();
        this.tableIdMapping.put(tableIf.getFullQualifiers(), tableId);
        return tableId;
    }

    public Optional<String> getDisableJoinReorderReason() {
        return Optional.ofNullable(disableJoinReorderReason);
    }

    public void setDisableJoinReorderReason(String disableJoinReorderReason) {
        this.disableJoinReorderReason = disableJoinReorderReason;
    }

    public Backend getGroupCommitMergeBackend() {
        return groupCommitMergeBackend;
    }

    public void setGroupCommitMergeBackend(
            Backend groupCommitMergeBackend) {
        this.groupCommitMergeBackend = groupCommitMergeBackend;
    }

    public boolean isPrivChecked() {
        return privChecked;
    }

    public void setPrivChecked(boolean privChecked) {
        this.privChecked = privChecked;
    }

    public List<Backend> getUsedBackendsDistributing() {
        return usedBackendsDistributing;
    }

    public void setUsedBackendsDistributing(List<Backend> usedBackends) {
        this.usedBackendsDistributing = usedBackends;
    }

    public long getDictionaryUsedSrcVersion() {
        return dictionaryUsedSrcVersion;
    }

    public void setDictionaryUsedSrcVersion(long dictionaryUsedSrcVersion) {
        this.dictionaryUsedSrcVersion = dictionaryUsedSrcVersion;
    }

    public boolean isPartialLoadDictionary() {
        return partialLoadDictionary;
    }

    public void setPartialLoadDictionary(boolean partialLoadDictionary) {
        this.partialLoadDictionary = partialLoadDictionary;
    }

    public List<Plan> getTmpPlanForMvRewrite() {
        return tmpPlanForMvRewrite;
    }

    public void addTmpPlanForMvRewrite(Plan tmpPlan) {
        this.tmpPlanForMvRewrite.add(tmpPlan);
    }

    public List<Plan> getRewrittenPlansByMv() {
        return rewrittenPlansByMv;
    }

    public void addRewrittenPlanByMv(Plan rewrittenPlanByMv) {
        this.rewrittenPlansByMv.add(rewrittenPlanByMv);
    }

    public boolean isForceRecordTmpPlan() {
        return forceRecordTmpPlan;
    }

    public void setForceRecordTmpPlan(boolean forceRecordTmpPlan) {
        this.forceRecordTmpPlan = forceRecordTmpPlan;
    }

    public void ruleSetApplied(RuleType ruleType) {
        needPreMvRewriteRuleMasks.set(ruleType.ordinal());
    }

    public BitSet getNeedPreMvRewriteRuleMasks() {
        return needPreMvRewriteRuleMasks;
    }

    public boolean isNeedPreMvRewrite() {
        return needPreMvRewrite;
    }

    public void setNeedPreMvRewrite(boolean needPreMvRewrite) {
        this.needPreMvRewrite = needPreMvRewrite;
    }

    public boolean isPreMvRewritten() {
        return preMvRewritten;
    }

    public void setPreMvRewritten(boolean preMvRewritten) {
        this.preMvRewritten = preMvRewritten;
    }

    public Set<List<String>> getMaterializationRewrittenSuccessSet() {
        return materializationRewrittenSuccessSet;
    }

    public void addMaterializationRewrittenSuccess(List<String> materializationQualifier) {
        this.materializationRewrittenSuccessSet.add(materializationQualifier);
    }

    public Multimap<List<String>, Pair<RelationId, Set<String>>> getTableUsedPartitionNameMap() {
        return tableUsedPartitionNameMap;
    }

    public Multimap<Integer, Integer> getCommonTableIdToRelationIdMap() {
        return commonTableIdToRelationIdToMap;
    }

    public Map<BaseTableInfo, Collection<Partition>> getMvCanRewritePartitionsMap() {
        return mvCanRewritePartitionsMap;
    }

    public void setPrepareStage(boolean isPrepare) {
        this.prepareStage = isPrepare;
    }

    public boolean isPrepareStage() {
        return prepareStage;
    }

    public LogicalCTEProducer<? extends Plan> getCteProducerByCteId(CTEId id) {
        return cteIdToProducer.get(id);
    }

    public void setCteProducer(CTEId id, LogicalCTEProducer<? extends Plan> producer) {
        cteIdToProducer.put(id, producer);
    }

    public void setIsInsert(boolean isInsert) {
        this.isInsert = isInsert;
    }

    public boolean isInsert() {
        return isInsert;
    }

    public Optional<Map<TableIf, Set<Expression>>> getMvRefreshPredicates() {
        return mvRefreshPredicates;
    }

    public void setMvRefreshPredicates(
            Map<TableIf, Set<Expression>> mvRefreshPredicates) {
        this.mvRefreshPredicates = Optional.of(mvRefreshPredicates);
    }

    /**
     * Set file scan tasks for Iceberg rewrite operations.
     * This allows IcebergScanNode to use specific file scan tasks instead of
     * scanning the full table.
     */
    public void setIcebergRewriteFileScanTasks(List<org.apache.iceberg.FileScanTask> tasks) {
        this.icebergRewriteFileScanTasks = tasks;
    }

    public List<org.apache.iceberg.FileScanTask> getIcebergRewriteFileScanTasks() {
        return icebergRewriteFileScanTasks;
    }

    /**
     * Get and consume file scan tasks for Iceberg rewrite operations.
     * Returns the tasks and clears the field to prevent reuse.
     */
    public List<org.apache.iceberg.FileScanTask> getAndClearIcebergRewriteFileScanTasks() {
        List<org.apache.iceberg.FileScanTask> tasks = this.icebergRewriteFileScanTasks;
        this.icebergRewriteFileScanTasks = null;
        return tasks;
    }

    public ExternalScanTaskCache getExternalScanTaskCache() {
        return externalScanTaskCache;
    }

    /**
     * Release scan tasks at the end of one execution without closing reusable prepared-statement
     * state. Delayed scan work retains only the invalidated generation and cannot repopulate this
     * StatementContext.
     */
    public void clearExternalScanTasks() {
        externalScanTaskCache.invalidate();
    }

    /**
     * One execution generation of statement-scoped external scan tasks.
     *
     * <p>Scan nodes capture this object when they are constructed. Resetting a prepared statement
     * swaps the generation before invalidating the old one, so a delayed asynchronous scan from
     * the previous execution cannot insert tasks into the next execution's cache.
     */
    public static final class ExternalScanTaskCache {
        /** Maximum number of connector tasks retained by one statement cache generation. */
        public static final long MAX_RETAINED_TASK_COUNT = 10_000;

        /** Loads a value using the weight atomically reserved for this cache entry. */
        @FunctionalInterface
        public interface WeightedLoader<T> {
            List<T> load(long reservedWeight) throws Exception;
        }

        /** Independent cumulative budgets used by task-count and serialized-byte retention. */
        public enum WeightBudget {
            TASK_COUNT,
            ICEBERG_SERIALIZED_BYTES,
            PAIMON_SERIALIZED_BYTES
        }

        private final Map<ExternalScanTaskCacheKey<?>, CompletableFuture<List<?>>> tasks =
                new ConcurrentHashMap<>();
        private long retainedTaskCount;
        private long retainedIcebergBytes;
        private long retainedPaimonBytes;
        private long reservedIcebergBytes;
        private long reservedPaimonBytes;
        private boolean invalidated;

        /**
         * Return the tasks for {@code key}, loading and publishing an immutable result once per
         * cache generation.
         */
        @SuppressWarnings("unchecked")
        public <T> List<T> getOrLoad(
                ExternalScanTaskCacheKey<T> key, Callable<List<T>> loader) throws Exception {
            return getOrLoad(key, ignored -> loader.call(), tasks -> Math.max(1, tasks.size()),
                    WeightBudget.TASK_COUNT, MAX_RETAINED_TASK_COUNT,
                    MAX_RETAINED_TASK_COUNT, false);
        }

        /**
         * Return the tasks for {@code key}, retaining the loaded result only when its weight fits
         * within the cache generation's cumulative limit.
         */
        @SuppressWarnings("unchecked")
        public <T> List<T> getOrLoad(
                ExternalScanTaskCacheKey<T> key, Callable<List<T>> loader,
                ToLongFunction<List<T>> weigher, long maxRetainedWeight) throws Exception {
            return getOrLoad(key, ignored -> loader.call(), weigher,
                    WeightBudget.TASK_COUNT, maxRetainedWeight, maxRetainedWeight, false);
        }

        /**
         * Return the tasks for {@code key}, optionally reserving an entry allowance before running
         * the loader. A reserving loader receives the remaining allowance so it can stop producing
         * a cache value early; other loaders are admitted atomically by their actual weight.
         */
        @SuppressWarnings("unchecked")
        public <T> List<T> getOrLoad(
                ExternalScanTaskCacheKey<T> key, WeightedLoader<T> loader,
                ToLongFunction<List<T>> weigher, WeightBudget weightBudget,
                long maxEntryWeight, long maxRetainedWeight,
                boolean reserveBeforeLoad) throws Exception {
            CompletableFuture<List<?>> newLoad = new CompletableFuture<>();
            CompletableFuture<List<?>> load;
            boolean cacheable;
            long reservedWeight = 0;
            synchronized (this) {
                cacheable = !invalidated;
                if (cacheable) {
                    load = tasks.putIfAbsent(key, newLoad);
                    if (load == null && reserveBeforeLoad) {
                        long retainedWeight = retainedWeight(weightBudget);
                        long alreadyReservedWeight = reservedWeight(weightBudget);
                        long availableWeight = Math.max(
                                0, maxRetainedWeight - retainedWeight - alreadyReservedWeight);
                        reservedWeight = Math.min(maxEntryWeight, availableWeight);
                        addReservedWeight(weightBudget, reservedWeight);
                    }
                } else {
                    load = null;
                }
            }
            if (!cacheable) {
                return immutableCopy(loader.load(0));
            }
            if (load == null) {
                List<T> loadedTasks;
                long weight;
                try {
                    loadedTasks = loader.load(reserveBeforeLoad ? reservedWeight : maxEntryWeight);
                    weight = weigher.applyAsLong(loadedTasks);
                } catch (Exception | Error throwable) {
                    synchronized (this) {
                        if (reserveBeforeLoad) {
                            releaseReservation(weightBudget, reservedWeight);
                        }
                        tasks.remove(key, newLoad);
                    }
                    newLoad.completeExceptionally(throwable);
                    throw throwable;
                }
                boolean mayRetain;
                synchronized (this) {
                    long availableWeight = Math.max(
                            0, maxRetainedWeight - retainedWeight(weightBudget));
                    mayRetain = !invalidated && weight <= availableWeight
                            && (!reserveBeforeLoad || weight <= reservedWeight);
                }
                List<T> retainedCopy = null;
                boolean reservationReleased = false;
                boolean retainedCommitted = false;
                try {
                    if (mayRetain) {
                        retainedCopy = immutableCopy(loadedTasks);
                    }
                    synchronized (this) {
                        if (reserveBeforeLoad) {
                            releaseReservation(weightBudget, reservedWeight);
                            reservationReleased = true;
                        }
                        long availableWeight = Math.max(
                                0, maxRetainedWeight - retainedWeight(weightBudget));
                        retainedCommitted = mayRetain && !invalidated && weight <= availableWeight;
                        if (retainedCommitted) {
                            addRetainedWeight(weightBudget, weight);
                        } else {
                            tasks.remove(key, newLoad);
                        }
                    }
                    List<T> result = retainedCommitted ? retainedCopy : loadedTasks;
                    newLoad.complete(result);
                    return result;
                } catch (Exception | Error throwable) {
                    synchronized (this) {
                        if (retainedCommitted) {
                            addRetainedWeight(weightBudget, -weight);
                        }
                        if (reserveBeforeLoad && !reservationReleased) {
                            releaseReservation(weightBudget, reservedWeight);
                        }
                        tasks.remove(key, newLoad);
                    }
                    newLoad.completeExceptionally(throwable);
                    throw throwable;
                }
            }
            try {
                return (List<T>) load.get();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw e;
            } catch (ExecutionException e) {
                Throwable cause = e.getCause();
                if (cause instanceof Exception) {
                    throw (Exception) cause;
                }
                throw (Error) cause;
            }
        }

        private synchronized void invalidate() {
            invalidated = true;
            tasks.clear();
            retainedTaskCount = 0;
            retainedIcebergBytes = 0;
            retainedPaimonBytes = 0;
            reservedIcebergBytes = 0;
            reservedPaimonBytes = 0;
        }

        private void releaseReservation(WeightBudget weightBudget, long reservedWeight) {
            addReservedWeight(weightBudget, -reservedWeight);
        }

        private long retainedWeight(WeightBudget weightBudget) {
            switch (weightBudget) {
                case TASK_COUNT:
                    return retainedTaskCount;
                case ICEBERG_SERIALIZED_BYTES:
                    return retainedIcebergBytes;
                case PAIMON_SERIALIZED_BYTES:
                    return retainedPaimonBytes;
                default:
                    throw new IllegalStateException("Unknown external scan task weight budget: " + weightBudget);
            }
        }

        private long reservedWeight(WeightBudget weightBudget) {
            switch (weightBudget) {
                case TASK_COUNT:
                    return 0;
                case ICEBERG_SERIALIZED_BYTES:
                    return reservedIcebergBytes;
                case PAIMON_SERIALIZED_BYTES:
                    return reservedPaimonBytes;
                default:
                    throw new IllegalStateException("Unknown external scan task weight budget: " + weightBudget);
            }
        }

        private void addRetainedWeight(WeightBudget weightBudget, long weight) {
            switch (weightBudget) {
                case TASK_COUNT:
                    retainedTaskCount += weight;
                    break;
                case ICEBERG_SERIALIZED_BYTES:
                    retainedIcebergBytes += weight;
                    break;
                case PAIMON_SERIALIZED_BYTES:
                    retainedPaimonBytes += weight;
                    break;
                default:
                    throw new IllegalStateException("Unknown external scan task weight budget: " + weightBudget);
            }
        }

        private void addReservedWeight(WeightBudget weightBudget, long weight) {
            switch (weightBudget) {
                case TASK_COUNT:
                    break;
                case ICEBERG_SERIALIZED_BYTES:
                    reservedIcebergBytes += weight;
                    break;
                case PAIMON_SERIALIZED_BYTES:
                    reservedPaimonBytes += weight;
                    break;
                default:
                    throw new IllegalStateException("Unknown external scan task weight budget: " + weightBudget);
            }
        }

        private static <T> List<T> immutableCopy(List<T> loadedTasks) {
            return Collections.unmodifiableList(new ArrayList<>(loadedTasks));
        }
    }

    /**
     * Set whether to use GATHER distribution for Iceberg rewrite operations.
     * When enabled, data will be collected to a single node to minimize output files.
     */
    public void setUseGatherForIcebergRewrite(boolean useGather) {
        this.useGatherForIcebergRewrite = useGather;
    }

    /**
     * Check if GATHER distribution should be used for Iceberg rewrite operations.
     */
    public boolean isUseGatherForIcebergRewrite() {
        return this.useGatherForIcebergRewrite;
    }

    public boolean hasNestedColumns() {
        return hasNestedColumns;
    }

    public void setHasNestedColumns(boolean hasNestedColumns) {
        this.hasNestedColumns = hasNestedColumns;
    }

    public int getLowerCaseTableNames(String catalogName) {
        if (catalogName == null) {
            return GlobalVariable.lowerCaseTableNames;
        }
        return lowerCaseTableNamesCache.computeIfAbsent(catalogName, Env::getLowerCaseTableNames);
    }

    public int getLowerCaseDatabaseNames(String catalogName) {
        if (catalogName == null) {
            return 0;
        }
        return lowerCaseDatabaseNamesCache.computeIfAbsent(catalogName, Env::getLowerCaseDatabaseNames);
    }

    public void addToMustLineCTEs(CTEId cteId) {
        mustInlineCTE.add(cteId);
    }

    public Set<CTEId> getMustInlineCTEs() {
        return mustInlineCTE;
    }

    public void addForceMaterializeCTE(CTEId cteId) {
        forceMaterializeCTEs.add(cteId);
    }

    public boolean isForceMaterializeCTE(CTEId cteId) {
        return forceMaterializeCTEs.contains(cteId);
    }

    public Set<CTEId> getForceMaterializeCTEs() {
        return forceMaterializeCTEs;
    }

    public Optional<IcebergWriteSchemaContext> getIcebergWriteSchemaContext() {
        return icebergWriteSchemaContext;
    }

    public boolean isDelete() {
        return isDelete;
    }

    public void setIsDelete(boolean del) {
        isDelete = del;
    }

    public void setIcebergWriteSchemaContext(
            Optional<IcebergWriteSchemaContext> icebergWriteSchemaContext) {
        this.icebergWriteSchemaContext = Objects.requireNonNull(
                icebergWriteSchemaContext, "icebergWriteSchemaContext should not be null");
    }
}
