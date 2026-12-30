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
import org.apache.doris.analysis.UserIdentity;
import org.apache.doris.authorization.DataMaskSpec;
import org.apache.doris.authorization.RowFilterSpec;
import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.MTMV;
import org.apache.doris.catalog.MaterializedIndexMeta;
import org.apache.doris.catalog.Partition;
import org.apache.doris.catalog.PartitionItem;
import org.apache.doris.catalog.TableIf;
import org.apache.doris.catalog.View;
import org.apache.doris.catalog.info.TableNameInfo;
import org.apache.doris.cloud.rpc.VersionHelper;
import org.apache.doris.cloud.rpc.VersionReadDeadline;
import org.apache.doris.common.DdlException;
import org.apache.doris.common.Id;
import org.apache.doris.common.IdGenerator;
import org.apache.doris.common.Pair;
import org.apache.doris.common.util.DebugUtil;
import org.apache.doris.connector.ConnectorStatementScopeImpl;
import org.apache.doris.connector.spi.ConnectorSession;
import org.apache.doris.connector.spi.ConnectorStatementScope;
import org.apache.doris.connector.spi.ConnectorViewDefinition;
import org.apache.doris.connector.spi.ConnectorViewMetadata;
import org.apache.doris.connector.spi.handle.ConnectorTransaction;
import org.apache.doris.connector.spi.pushdown.ConnectorExpression;
import org.apache.doris.datasource.ExternalCatalog;
import org.apache.doris.datasource.ExternalTable;
import org.apache.doris.datasource.SchemaCacheValue;
import org.apache.doris.datasource.connector.converter.NereidsToConnectorExpressionConverter;
import org.apache.doris.datasource.mvcc.MvccReadSelector;
import org.apache.doris.datasource.mvcc.MvccSnapshot;
import org.apache.doris.datasource.mvcc.MvccTable;
import org.apache.doris.datasource.mvcc.MvccTableInfo;
import org.apache.doris.datasource.plugin.PluginDrivenExternalCatalog;
import org.apache.doris.datasource.plugin.PluginDrivenExternalTable;
import org.apache.doris.datasource.plugin.PluginDrivenSchemaCacheValue;
import org.apache.doris.foundation.format.FormatOptions;
import org.apache.doris.mtmv.BaseTableInfo;
import org.apache.doris.mtmv.MTMVCache;
import org.apache.doris.mtmv.MTMVUtil;
import org.apache.doris.mtmv.ivm.IvmRewriteContext;
import org.apache.doris.mysql.MysqlCommand;
import org.apache.doris.mysql.privilege.AccessControllerManager;
import org.apache.doris.mysql.privilege.AccessControllerManager.DataPolicyContext;
import org.apache.doris.nereids.analyzer.UnboundRelation;
import org.apache.doris.nereids.analyzer.UnboundSlot;
import org.apache.doris.nereids.cost.CostWeight;
import org.apache.doris.nereids.exceptions.AnalysisException;
import org.apache.doris.nereids.hint.Hint;
import org.apache.doris.nereids.hint.LeadingHint;
import org.apache.doris.nereids.hint.OrderedHint;
import org.apache.doris.nereids.hint.UseMvHint;
import org.apache.doris.nereids.memo.Group;
import org.apache.doris.nereids.rules.RuleType;
import org.apache.doris.nereids.rules.analysis.ColumnAliasGenerator;
import org.apache.doris.nereids.rules.exploration.mv.InitConsistentMaterializationContextHook;
import org.apache.doris.nereids.rules.exploration.mv.InitMaterializationContextHook;
import org.apache.doris.nereids.spm.BaselinePlan;
import org.apache.doris.nereids.trees.expressions.CTEId;
import org.apache.doris.nereids.trees.expressions.EqualTo;
import org.apache.doris.nereids.trees.expressions.ExprId;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.InPredicate;
import org.apache.doris.nereids.trees.expressions.Placeholder;
import org.apache.doris.nereids.trees.expressions.Properties;
import org.apache.doris.nereids.trees.expressions.Slot;
import org.apache.doris.nereids.trees.expressions.SlotReference;
import org.apache.doris.nereids.trees.expressions.StatementScopeIdGenerator;
import org.apache.doris.nereids.trees.expressions.functions.table.Query;
import org.apache.doris.nereids.trees.expressions.literal.Literal;
import org.apache.doris.nereids.trees.plans.ObjectId;
import org.apache.doris.nereids.trees.plans.PlaceholderId;
import org.apache.doris.nereids.trees.plans.Plan;
import org.apache.doris.nereids.trees.plans.RelationId;
import org.apache.doris.nereids.trees.plans.TableId;
import org.apache.doris.nereids.trees.plans.logical.LogicalCTEConsumer;
import org.apache.doris.nereids.trees.plans.logical.LogicalCTEProducer;
import org.apache.doris.nereids.trees.plans.logical.LogicalPlan;
import org.apache.doris.nereids.types.DataType;
import org.apache.doris.nereids.util.ExpressionUtils;
import org.apache.doris.nereids.util.RelationUtil;
import org.apache.doris.planner.Planner;
import org.apache.doris.planner.ScanNode;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.qe.GlobalVariable;
import org.apache.doris.qe.OriginStatement;
import org.apache.doris.qe.SessionVariable;
import org.apache.doris.qe.ShortCircuitQueryContext;
import org.apache.doris.qe.VariableMgr;
import org.apache.doris.qe.cache.CacheAnalyzer;
import org.apache.doris.statistics.model.Statistics;
import org.apache.doris.system.Backend;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Preconditions;
import com.google.common.base.Stopwatch;
import com.google.common.base.Strings;
import com.google.common.base.Supplier;
import com.google.common.base.Suppliers;
import com.google.common.collect.ArrayListMultimap;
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
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.PriorityQueue;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import java.util.function.Function;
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
    // Immutable for one statement execution. PREPARE does not initialize this value: each EXECUTE
    // receives a fresh StatementContext and NereidsPlanner pins the query-option snapshot before
    // analysis starts.
    private Integer beExecVersion;
    // Initialized on first cost calculation so per-query SET_VAR hints have already taken effect.
    private CostWeight costWeight;
    private Optional<IvmRewriteContext> ivmRewriteContext = Optional.empty();

    private final Stopwatch stopwatch = Stopwatch.createUnstarted();
    private final Stopwatch materializedViewStopwatch = Stopwatch.createUnstarted();

    @GuardedBy("this")
    private final Map<String, Supplier<Object>> contextCacheMap = Maps.newLinkedHashMap();
    private boolean changelogReferenceTsoRequired;
    private Long changelogReferenceTso;
    private boolean skipUnpreloadedScanPartitionPruning;
    private final Map<DataPolicyContext, Map<String, DataMaskSpec>> dataMaskEvaluations = new HashMap<>();
    private final Set<Long> partitionPolicyObservedTables = new HashSet<>();
    private final Map<RelationId, UserIdentity> systemPartitionFilterUsers = new HashMap<>();
    private final Map<RelationId, PartitionPolicyProof> partitionPolicyProofs = new LinkedHashMap<>();
    private final Set<PartitionPolicyProof> usedPartitionPolicyProofs = new HashSet<>();
    private final Map<PartitionPolicyProof, List<RowFilterSpec>> partitionProofRowPolicies = new HashMap<>();
    private final Map<PartitionPolicyProof, DataPolicyContext> executionPolicyContexts = new HashMap<>();
    private boolean partitionPolicyPlanningInvalidated;
    private boolean partitionPolicyExecutionInvalidated;
    private boolean partitionPolicyRetryPending;
    private Planner partitionPolicyPlanner;
    private long partitionPolicyEpoch;

    private OriginStatement originStatement;
    private Long parsedSqlMode;
    // NOTICE: we set the plan parsed by DorisParser to parsedStatement and if the
    // plan is command, create a
    // LogicalPlanAdapter with the logical plan in the command.
    private StatementBase parsedStatement;
    private ColumnAliasGenerator columnAliasGenerator;

    private int joinCount = 0;
    private int maxNAryInnerJoin = 0;

    private boolean isDpHyp = false;
    private boolean isAfterDpHyper = false;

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
    // Cached union of the session's disabled rules and the statement's SPM exclusions.
    private BitSet disableRules;
    private BitSet spmExcludedRules;

    // A per-statement memoization arena for connectors: e.g. Iceberg loads a table once and shares that
    // single object across read + write resolvers within the statement. Lazily built (see
    // getOrCreateConnectorStatementScope), values stored opaquely by the connector. Like snapshots, it is
    // NOT cleared on close()/releasePlannerResources -- it survives to statement GC. A reused
    // prepared-statement context drops it per execution via resetConnectorStatementScope() (see
    // ExecuteCommand) so one execution's cached tables never leak into the next.
    private ConnectorStatementScopeImpl connectorStatementScope;
    private final ConnectorStatementScope borrowedConnectorStatementScope;
    // Connector exports are shared per SessionVariable instance until invalidation or an execution reset,
    // avoiding repeated reflection while observing hints parsed after a view metadata session was created.
    private Map<String, String> connectorSessionProperties;
    private SessionVariable connectorSessionPropertySource;

    // table locks and other planner-scoped resources
    private final PlannerResourceGuard plannerResources = new PlannerResourceGuard();

    // Scan nodes that hold something on this frontend for the backend (a remote Doris scan's Flight
    // SQL session on the other frontend) and release it in ScanNode.stop(), which the coordinator
    // of the statement calls when it closes. Not every plan gets a coordinator, and not every
    // coordinator is closed: a plan probed and discarded (INSERT OVERWRITE), a statement failing
    // between planning and dispatch (a SQL block rule on the scan, an INSERT whose transaction
    // cannot begin), a load job created from the plan. close() stops what is still registered here
    // as the fallback (stop() is idempotent, so a coordinator that already closed costs nothing).
    // A coordinator that outlives the statement on purpose - an Arrow Flight SQL query kept alive
    // until DoGet, StmtExecutor.deferForArrowFlight - takes its nodes out first
    // (handOverScanNodesToDeferredCoordinator). Guarded by its own monitor: registered on the
    // planning thread, closed on the statement's thread or the forwarded-request finally.
    private final Set<ScanNode> scanNodesToStopAtClose = Collections.newSetFromMap(new IdentityHashMap<>());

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
    // save view's def and sql mode to avoid them change before lock
    private final Map<List<String>, Pair<String, Map<String, String>>> viewInfos = Maps.newHashMap();
    private boolean inViewPrivilegeBoundary;
    private volatile Map<ExternalViewLookup, ConnectorViewMetadata> externalViews = new ConcurrentHashMap<>();
    // Per planning attempt, what the table collection decided before the read locks, so that binding expands the same
    // view bodies: each catalog's SUPPORTS_VIEW_METADATA answer, and whether each external relation is a view.
    private volatile Map<Long, Boolean> viewMetadataModes = new ConcurrentHashMap<>();
    private volatile Map<PluginDrivenExternalTable, Boolean> connectorViews =
            Collections.synchronizedMap(new IdentityHashMap<>());

    private final Set<String> activeExternalViews = new HashSet<>();
    private Function<List<String>, List<String>> externalViewQualifier;
    // The saved session variables of the innermost Doris view whose body the table collection is reading. Binding
    // analyzes that body, and the view bodies nested in it, under them.
    private Map<String, String> collectedViewSessionVariables;
    // True while the read locks that lock() took for the collected tables are held.
    private volatile boolean readLocksTaken;
    // The tables lock() read-locked, by identity. A table read inside an external view after the locks must be one.
    private final Set<TableIf> readLockedTables = Collections.newSetFromMap(new IdentityHashMap<>());

    // save insert into schema to avoid schema changed between two read locks
    private final List<Column> insertTargetSchema = new ArrayList<>();
    // Execution-scoped connector writer schemas. These are resolved before DEFAULT/omitted-column expansion,
    // intentionally separate from the cached table schema used by DESCRIBE/SHOW CREATE, and cleared together
    // with the connector statement scope when a prepared StatementContext starts its next execution.
    private final Map<Long, List<Column>> connectorWriteSchemas = new HashMap<>();
    // The identity is captured by the same provider call chain as connectorWriteSchemas. Keeping it alongside
    // the columns prevents bind-time expressions and the later sink fence from naming different generations.
    private final Map<Long, String> connectorWriteMetadataIdentities = new HashMap<>();
    // Connector targets of a DELETE. Their writer schema is pinned for the delete sink, but the statement writes no
    // row values, so a write-only default in that schema does not apply to DEFAULT(column) on them.
    private final Set<Long> connectorDeleteTargets = new HashSet<>();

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

    /**
     * The session's runtime_filter_wait_time_ms BEFORE NereidsPlanner assigned its
     * automatic value (see NereidsPlanner#configRuntimeFilterWaitTime); null while no
     * pass assigned one. Recorded so the SPM fallback replan can undo the abandoned
     * pass's assignment (see resetPlannerStateForReplan).
     */
    private Long runtimeFilterWaitTimeBeforePlannerSet;

    private FormatOptions formatOptions = FormatOptions.getDefault();

    private Set<PlannerHook> plannerHooks = new HashSet<>();

    private String disableJoinReorderReason;
    private boolean joinReorderDisabledByStats;

    private Backend groupCommitMergeBackend;

    private final Map<MvccTableInfo, MvccSnapshot> snapshots = Maps.newHashMap();
    private final Map<MvccTableInfo, MvccSnapshot> latestSnapshots = Maps.newHashMap();
    private final Map<MvccTableInfo, MvccSnapshot> latestSnapshotFences = Maps.newHashMap();
    private final Map<MvccTableInfo, Map<String, String>> resolvedSnapshotScanParams = Maps.newHashMap();
    // Record external tables that can be preloaded before internal table locks are acquired.
    private final Map<Long, ExternalTablePreloadInfo> externalTablePreloadInfos = new LinkedHashMap<>();
    private final Set<Properties> queryTableFunctions = new LinkedHashSet<>();
    private ExternalMetadataPreloadResult externalMetadataPreloadResult;

    private boolean privChecked;

    // if greater than 0 means the duration has used
    private long materializedViewRewriteDuration = 0L;

    // Records are consumed by iteration/union, not membership lookup. List values avoid hashing every
    // partition name inside Pair when recording a scan; repeated records do not change the union.
    private final Multimap<List<String>, Pair<RelationId, Set<String>>> tableUsedPartitionNameMap =
            ArrayListMultimap.create();
    // Record query common table id to relation id mapping, this is used for mv rewrite
    private final Multimap<Integer, Integer> commonTableIdToRelationIdToMap = HashMultimap.create();

    // Record mtmv and valid partitions map because this is time-consuming behavior
    private final Map<BaseTableInfo, Collection<Partition>> mvCanRewritePartitionsMap = new HashMap<>();

    // When the Env-wide MTMVCacheManager is disabled (mtmv_cache_manage_num=0), reuse rewrite plans
    // in the same statement so multiple rewrite paths do not rebuild the same MV plan. Each value
    // carries the MV's cache generation because a planning retry can reuse this statement context.
    private final Map<Pair<Long, Boolean>, Pair<Long, MTMVCache>> queryLocalMtmvCaches = new HashMap<>();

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

    // The RAW data-file paths a distributed rewrite_data_files group must scope its scan to.
    // PluginDrivenScanNode reads it and pins it onto the connector scan handle
    // (metadata.applyRewriteFileScope), the engine-neutral rewrite scoping path.
    private List<String> rewriteSourceFilePaths = null;
    // Post-flip neutral counterpart of the legacy shared rewrite transaction: the one connector transaction a
    // distributed rewrite_data_files driver opens and shares across the N per-group INSERT-SELECTs. The
    // neutral rewrite executor (ConnectorRewriteExecutor) reads it here and binds it onto its sink session so
    // the connector's planWrite resolves the SAME transaction (rather than each group opening its own).
    private ConnectorTransaction rewriteSharedTransaction = null;
    private boolean hasNestedColumns;
    private boolean queryStatsRecorded = false;

    private final Set<CTEId> mustInlineCTE = new HashSet<>();
    private final Set<CTEId> ivmGeneratedCteIds = new HashSet<>();
    private final Set<String> usedAIResourceNames = new LinkedHashSet<>();
    private final Set<TableNameInfo> excludedTriggerTables = new HashSet<>();

    private final Map<String, Integer> lowerCaseTableNamesCache = Maps.newHashMap();
    private final Map<String, Integer> lowerCaseDatabaseNamesCache = Maps.newHashMap();

    // CTEs that must be materialized (e.g., containing non-deterministic functions)
    private final Set<CTEId> forceMaterializeCTEs = new HashSet<>();

    // ==================== SPM (SQL Plan Management) rewrite state (Phase 1) ====================
    /** Whether the SPM rewrite replaced this query's plan with a matched baseline plan. */
    private boolean spmBaselineApplied = false;
    /** The baseline id used by the SPM rewrite (-1 when none). */
    private long spmUsedBaselineId = -1;
    private long spmCommittedUpdateTimeMicros;
    /**
     * The baseline OBJECT the match used: the post-plan replay validation must keep the
     * fingerprint of the SAME incarnation, which a concurrent DROP / refresh could
     * otherwise hide (see SPMPlanner#verifyReplayMetadata).
     */
    private BaselinePlan spmUsedBaseline;
    /**
     * The mode used to parse this statement, or -1 before a parser or SQL-mode hint records it.
     * The live session can already contain a SET_VAR assignment from this statement or an earlier statement
     * in the same parsed batch. Re-parsing and forwarding must use this captured mode instead.
     */
    private long spmOriginSqlMode = -1;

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

    /** Uses an enclosing connector scope for read-only analysis while the enclosing owner manages its lifetime. */
    public StatementContext(ConnectContext connectContext, OriginStatement originStatement,
            ConnectorStatementScope borrowedConnectorStatementScope) {
        this(connectContext, originStatement, 0, false, borrowedConnectorStatementScope);
    }

    /**
     * StatementContext
     */
    private StatementContext(ConnectContext connectContext, OriginStatement originStatement, int initialId) {
        this(connectContext, originStatement, initialId, false);
    }

    private StatementContext(ConnectContext connectContext, OriginStatement originStatement, int initialId,
            boolean showQuery) {
        this(connectContext, originStatement, initialId, showQuery, null);
    }

    private StatementContext(ConnectContext connectContext, OriginStatement originStatement, int initialId,
            boolean showQuery, ConnectorStatementScope borrowedConnectorStatementScope) {
        this.connectContext = connectContext;
        this.originStatement = originStatement;
        this.showQuery = showQuery;
        this.borrowedConnectorStatementScope = borrowedConnectorStatementScope;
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
     * Continues every id generator from {@code previous}, so ids allocated on THIS context can
     * never collide with the ids already present in a plan tree the caller carries over.
     *
     * <p>{@code ExprId} is the dangerous one: {@code SlotReference.equals} / {@code hashCode}
     * compare ONLY the exprId (see SlotReference), so two unrelated columns sharing one exprId are
     * conflated by every {@code Map<Slot, Expression>} substitution (projection merging, column
     * pruning) and one column silently takes the other's expression. The id-bearing nodes are
     * created at PARSE time - {@code LogicalPlanBuilder} builds a BOUND {@code Alias} for a
     * literal select item ({@code SELECT 7 AS b}) - so a caller that re-plans a parsed tree on a
     * fresh context (SPM capture, prepared-statement re-execution) MUST continue the generators
     * here: its own allocations then start above every id the tree already carries.
     *
     * @param previous the context whose generator positions to continue from
     */
    public void continueIdGeneratorsFrom(StatementContext previous) {
        exprIdGenerator.resetId(previous.exprIdGenerator.getCurrentId());
        objectIdGenerator.resetId(previous.objectIdGenerator.getCurrentId());
        relationIdGenerator.resetId(previous.relationIdGenerator.getCurrentId());
        cteIdGenerator.resetId(previous.cteIdGenerator.getCurrentId());
        talbeIdGenerator.resetId(previous.talbeIdGenerator.getCurrentId());
        placeHolderIdGenerator.resetId(previous.placeHolderIdGenerator.getCurrentId());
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
        next.spmOriginSqlMode = spmOriginSqlMode;
        return next;
    }

    /** Returns the first view definition read within this statement. */
    public ConnectorViewMetadata getOrLoadExternalView(ConnectorSession session, String dbName, String viewName,
            java.util.function.Supplier<ConnectorViewMetadata> loader) {
        ExternalViewLookup lookup = new ExternalViewLookup(
                session.getCatalogId(), session.getUser(), session.getQueryId(), dbName, viewName);
        return externalViews.computeIfAbsent(lookup, ignored -> loader.get());
    }

    /**
     * Whether a catalog reads views through SUPPORTS_VIEW_METADATA. The first answer holds for the rest of the planning
     * attempt, so that the table collection and binding take the same path even when ALTER CATALOG changes the switch
     * in between.
     */
    public boolean viewMetadataMode(long catalogId, BooleanSupplier current) {
        Boolean mode = viewMetadataModes.get(catalogId);
        if (mode == null) {
            boolean answer = current.getAsBoolean();
            mode = viewMetadataModes.putIfAbsent(catalogId, answer);
            return mode == null ? answer : mode;
        }
        return mode;
    }

    /**
     * Records whether an external relation the table collection reads is a view, and returns it. Binding follows the
     * record ({@link #isConnectorView}), so a REFRESH that lands between the two phases cannot make binding expand a
     * view body the collection did not read.
     */
    public boolean recordConnectorView(PluginDrivenExternalTable table) {
        Boolean recorded = connectorViews.get(table);
        if (recorded == null) {
            boolean view = table.isView();
            recorded = connectorViews.putIfAbsent(table, view);
            return recorded == null ? view : recorded;
        }
        return recorded;
    }

    /** Whether an external relation is a view: as the table collection recorded it, otherwise as the table says. */
    public boolean isConnectorView(PluginDrivenExternalTable table) {
        Boolean recorded = connectorViews.get(table);
        return recorded != null ? recorded : table.isView();
    }

    /**
     * Installs the saved session variables of the Doris view whose body the table collection reads, and returns the
     * previous ones. Only a view that saved variables replaces them, as
     * {@link org.apache.doris.qe.AutoCloseSessionVariable} does for binding.
     */
    public Map<String, String> exchangeCollectedViewSessionVariables(Map<String, String> variables) {
        Map<String, String> previous = collectedViewSessionVariables;
        collectedViewSessionVariables = variables;
        return previous;
    }

    /** The session variables binding analyzes the view body being collected under, or null for the session's own. */
    public Map<String, String> getCollectedViewSessionVariables() {
        return collectedViewSessionVariables;
    }

    /** Installs the namespace resolver for the current view body. */
    public Function<List<String>, List<String>> exchangeExternalViewQualifier(
            Function<List<String>, List<String>> qualifier) {
        Function<List<String>, List<String>> previous = externalViewQualifier;
        externalViewQualifier = qualifier;
        return previous;
    }

    /** Stored SQL only overrides the database for bare relations. Keep normal catalog lookup and function scope. */
    public Function<List<String>, List<String>> exchangeStoredViewQualifier(
            ExternalTable view, ConnectorViewDefinition definition) {
        return exchangeExternalViewQualifier(definition.getDefaultDatabase()
                .map(db -> new StoredViewQualifier(connectContext, view.getCatalog(), db)).orElse(null));
    }

    private record StoredViewQualifier(ConnectContext context, ExternalCatalog catalog, String database)
            implements Function<List<String>, List<String>> {
        @Override
        public List<String> apply(List<String> name) {
            if (name.size() != 1) {
                return RelationUtil.getQualifierName(context, name);
            }
            if (database.isEmpty()) {
                throw new AnalysisException("Saved view namespace in catalog '" + catalog.getName()
                        + "' does not resolve to a default database");
            }
            String lookupDatabase = catalog.getLowerCaseDatabaseNames() == 1
                    ? database.toLowerCase(Locale.ROOT) : database;
            return List.of(catalog.getName(), lookupDatabase, name.get(0));
        }

        // A case-insensitive lookup or a statement cache hit must still select the saved physical database.
        private void checkTable(TableIf table) {
            if (!(table instanceof PluginDrivenExternalTable external) || external.getCatalog() != catalog
                    || !database.equals(external.getRemoteDbName())) {
                throw new AnalysisException("Saved view namespace in catalog '" + catalog.getName()
                        + "' does not resolve to its physical database '" + database + "'");
            }
        }
    }

    /** Whether an enclosing persisted view is the authorization boundary for its definition. */
    public boolean isInViewPrivilegeBoundary() {
        return inViewPrivilegeBoundary;
    }

    public boolean exchangeViewPrivilegeBoundary(boolean insideBoundary) {
        boolean previous = inViewPrivilegeBoundary;
        inViewPrivilegeBoundary = insideBoundary;
        return previous;
    }

    /** Whether analysis is inside the body of an external view that is being expanded or collected. */
    public boolean inExternalViewExpansion() {
        return !activeExternalViews.isEmpty();
    }

    /** Only dialect-mode views change function lookup and allow multi-level names. */
    public boolean inExternalViewScope() {
        return externalViewQualifier != null && !(externalViewQualifier instanceof StoredViewQualifier);
    }

    /** Resolves a relation against the active view scope, when present. */
    public List<String> qualifyViewRelation(List<String> name) {
        return externalViewQualifier == null
                ? RelationUtil.getQualifierName(connectContext, name) : externalViewQualifier.apply(name);
    }

    /** Returns false when analysis encounters the same view on its current expansion path. */
    public boolean enterExternalView(String identity) {
        return activeExternalViews.add(identity);
    }

    /** Releases the identity after analysis of a view body. */
    public void leaveExternalView(String identity) {
        activeExternalViews.remove(identity);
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
        next.continueIdGeneratorsFrom(this);
        next.idToPlaceholderRealExpr.putAll(idToPlaceholderRealExpr);
        next.placeholders = new ArrayList<>(placeholders);
        return next;
    }

    public Map<String, DataMaskSpec> getOrEvaluateDataMasks(DataPolicyContext policy,
            java.util.function.Supplier<Map<String, DataMaskSpec>> evaluation) {
        return dataMaskEvaluations.computeIfAbsent(policy, key -> Map.copyOf(evaluation.get()));
    }

    private static List<String> policySchemaFingerprint(List<Column> schema) {
        return schema.stream().map(column -> column.getName().toLowerCase(Locale.ROOT) + ":"
                + DataType.fromCatalogType(column.getType()).toSql() + ":" + column.isAllowNull())
                .collect(Collectors.toList());
    }

    public void registerSystemPartitionFilter(RelationId relationId, UserIdentity user) {
        systemPartitionFilterUsers.put(relationId, user);
    }

    /** Establishes raw-value preservation from a complete, successful mask evaluation before locks. */
    public boolean proveInitialPartitionValues(UnboundRelation relation, TableIf table) {
        if (relation.getTableSnapshot().isPresent() || relation.getScanParams() != null
                || !(table instanceof PluginDrivenExternalTable)
                || !table.supportsExternalMetadataPreload()
                || !((PluginDrivenExternalTable) table).supportsConnectorPartitionPruning()
                || ((PluginDrivenExternalTable) table).isView()
                || table.getDatabase() == null || table.getDatabase().getCatalog() == null
                || !(((PluginDrivenExternalTable) table).getCatalog() instanceof PluginDrivenExternalCatalog)
                || mvRefreshPredicates.isPresent()) {
            return false;
        }
        requirePartitionPolicyPlanning();
        PluginDrivenExternalTable external = (PluginDrivenExternalTable) table;
        loadSnapshots(table, Optional.empty(), Optional.empty());
        Optional<MvccSnapshot> pin = getSnapshot(table, Optional.empty(), Optional.empty());
        List<Column> schema = external.getFullSchema(pin);
        if (schema == null || schema.isEmpty()) {
            return false;
        }
        Optional<SchemaCacheValue> schemaValue = external.getSchemaCacheValue(pin);
        if (schemaValue.isEmpty() || !(schemaValue.get() instanceof PluginDrivenSchemaCacheValue)) {
            return false;
        }
        DataPolicyContext policy = capturePartitionPolicy(external, schema);
        Map<String, DataMaskSpec> masks = connectContext.getEnv().getAccessManager()
                .evalDataMaskPolicies(policy, this);
        partitionPolicyObservedTables.add(table.getId());
        if (!masks.isEmpty()) {
            return false;
        }
        partitionPolicyProofs.putIfAbsent(relation.getRelationId(),
                new PartitionPolicyProof(external, policy, pin, policySchemaFingerprint(schema),
                        policySchemaFingerprint(external.getPartitionColumns(pin)),
                        ((PluginDrivenSchemaCacheValue) schemaValue.get()).getPartitionColumnRemoteNames()));
        return true;
    }

    private DataPolicyContext capturePartitionPolicy(PluginDrivenExternalTable table, List<Column> schema) {
        Set<String> columns = schema.stream().map(Column::getName).collect(Collectors.toCollection(LinkedHashSet::new));
        return capturePartitionPolicyColumns(table, columns);
    }

    private DataPolicyContext capturePartitionPolicyColumns(PluginDrivenExternalTable table, Set<String> columns) {
        return connectContext.getEnv().getAccessManager().captureDataPolicyContext(
                connectContext.getCurrentUserIdentity(), table.getDatabase().getCatalog().getName(),
                table.getDatabase().getFullName(), table.getName(), columns, this);
    }

    public boolean hasPartitionPolicyObservation(TableIf table) {
        return partitionPolicyObservedTables.contains(table.getId());
    }

    /** Refuses a bound relation whose actual policy scope or typed output no longer justifies its subset. */
    public DataPolicyContext validatePartitionPolicy(LogicalPlan relation) {
        requirePartitionPolicyPlanning();
        if (!(relation instanceof org.apache.doris.nereids.trees.plans.logical.LogicalFileScan)) {
            return null;
        }
        org.apache.doris.nereids.trees.plans.logical.LogicalFileScan scan =
                (org.apache.doris.nereids.trees.plans.logical.LogicalFileScan) relation;
        PartitionPolicyProof proof = partitionPolicyProofs.get(scan.getPreloadRelationId());
        if (proof == null || !usedPartitionPolicyProofs.contains(proof)) {
            return null;
        }
        Set<String> columns = scan.getOutput().stream().map(Slot::getName).collect(Collectors.toSet());
        List<String> output = scan.getOutput().stream().map(slot -> slot.getName().toLowerCase(Locale.ROOT)
                + ":" + slot.getDataType().toSql() + ":" + slot.nullable()).collect(Collectors.toList());
        try {
            DataPolicyContext actual = proof.systemUser == null
                    ? capturePartitionPolicyColumns(proof.table, columns) : null;
            if (proof.table != scan.getTable() || !proofMatches(proof, actual, false) || !proof.schema.equals(output)) {
                throw new AnalysisException("Partition policy proof changed before binding " + proof.table.getName());
            }
            return actual;
        } catch (RuntimeException failure) {
            invalidatePartitionPolicy(false);
            throw failure;
        }
    }

    /** Records the raw row-policy observation actually expanded into this relation's plan. */
    public void recordPartitionRowPolicies(LogicalPlan relation, List<RowFilterSpec> policies) {
        if (relation instanceof org.apache.doris.nereids.trees.plans.logical.LogicalFileScan) {
            PartitionPolicyProof proof = partitionPolicyProofs.get(
                    ((org.apache.doris.nereids.trees.plans.logical.LogicalFileScan) relation).getPreloadRelationId());
            if (proof != null) {
                List<RowFilterSpec> previous = partitionProofRowPolicies.putIfAbsent(proof, List.copyOf(policies));
                if (previous != null && !previous.equals(policies)) {
                    invalidatePartitionPolicy(false);
                    throw new AnalysisException("Row policy changed between aliases of " + proof.table.getName());
                }
            }
        }
    }

    private boolean proofMatches(PartitionPolicyProof proof, DataPolicyContext actual, boolean retry) {
        if (proof.systemUser != null) {
            return proof.systemUser.equals(connectContext.getCurrentUserIdentity())
                    && proof.table.getDatabase() != null && proof.table.getDatabase().getCatalog() != null
                    && ((PluginDrivenExternalCatalog) proof.table.getCatalog()).getConnector() == proof.connector
                    && proof.pin.orElse(null)
                    == getSnapshot(proof.table, Optional.empty(), Optional.empty()).orElse(null)
                    && proofSchemaMatches(proof);
        }
        DataPolicyContext expected = executionPolicyContexts.getOrDefault(proof, proof.policy);
        return proof.table.getDatabase() != null && proof.table.getDatabase().getCatalog() != null
                && ((PluginDrivenExternalCatalog) proof.table.getCatalog()).getConnector() == proof.connector
                && proof.pin.orElse(null) == getSnapshot(proof.table, Optional.empty(), Optional.empty()).orElse(null)
                && proofSchemaMatches(proof)
                && (retry ? expected.samePolicyScope(actual) : expected.equals(actual));
    }

    private boolean proofSchemaMatches(PartitionPolicyProof proof) {
        Optional<SchemaCacheValue> schema = proof.table.getSchemaCacheValue(proof.pin);
        if (schema.isEmpty() || !(schema.get() instanceof PluginDrivenSchemaCacheValue)) {
            return false;
        }
        PluginDrivenSchemaCacheValue actual = (PluginDrivenSchemaCacheValue) schema.get();
        return proof.schema.equals(policySchemaFingerprint(actual.getSchema()))
                && proof.partitions.equals(policySchemaFingerprint(actual.getPartitionColumns()))
                && proof.remotePartitions.equals(actual.getPartitionColumnRemoteNames());
    }

    private void requirePartitionPolicyPlanning() {
        if (partitionPolicyPlanningInvalidated) {
            throw new AnalysisException("Partition policy planning state was invalidated; replan in a fresh statement");
        }
    }

    private void invalidatePartitionPolicy(boolean retry) {
        partitionPolicyEpoch++;
        dataMaskEvaluations.clear();
        partitionPolicyObservedTables.clear();
        systemPartitionFilterUsers.clear();
        boolean used = !usedPartitionPolicyProofs.isEmpty();
        for (Map.Entry<RelationId, PartitionPolicyProof> entry : partitionPolicyProofs.entrySet()) {
            ExternalTablePreloadInfo info = externalTablePreloadInfos.get(entry.getValue().table.getId());
            if (info != null) {
                info.getInitialScanPredicates().remove(entry.getKey());
                info.markUnfilteredLatestRelation();
                info.clearPartitionViews();
            }
        }
        partitionPolicyPlanningInvalidated |= used;
        partitionPolicyExecutionInvalidated |= used && !retry;
        partitionPolicyRetryPending |= used && retry;
        partitionPolicyProofs.values().removeIf(proof -> !usedPartitionPolicyProofs.contains(proof));
    }

    /** Revalidates retained execution evidence after scope reset without reviving planning candidates. */
    public void validateOrRevalidatePartitionPoliciesForExecution(Planner planner) {
        List<PartitionPolicyProof> used = partitionPolicyProofs.values().stream()
                .filter(usedPartitionPolicyProofs::contains).collect(Collectors.toList());
        if (used.isEmpty()) {
            return;
        }
        if (partitionPolicyExecutionInvalidated
                || partitionPolicyPlanner != null && partitionPolicyPlanner != planner) {
            throw new AnalysisException("Partition policy execution proof was invalidated");
        }
        Preconditions.checkState(plannerResources.isEmpty(), "Policy revalidation requires released planner locks");
        long epoch = partitionPolicyEpoch;
        Map<DataPolicyContext, List<RowFilterSpec>> evaluated = new HashMap<>();
        Map<PartitionPolicyProof, DataPolicyContext> renewed = new LinkedHashMap<>();
        try {
            for (PartitionPolicyProof proof : used) {
                List<Column> schema = proof.table.getFullSchema(proof.pin);
                DataPolicyContext actual = proof.systemUser == null
                        ? capturePartitionPolicy(proof.table, schema) : null;
                List<RowFilterSpec> baselineRows = partitionProofRowPolicies.get(proof);
                if (proof.systemUser == null && baselineRows == null
                        || !proof.schema.equals(policySchemaFingerprint(schema))
                        || !proofMatches(proof, actual, partitionPolicyRetryPending)) {
                    throw new AnalysisException("Partition policy scope changed for " + proof.table.getName());
                }
                if (partitionPolicyRetryPending) {
                    PluginDrivenSchemaCacheValue fresh = (PluginDrivenSchemaCacheValue) proof.table.initSchema()
                            .orElseThrow(() -> new AnalysisException("Schema unavailable for policy revalidation"));
                    if (!proof.schema.equals(policySchemaFingerprint(fresh.getSchema()))
                            || !proof.partitions.equals(policySchemaFingerprint(fresh.getPartitionColumns()))
                            || !proof.remotePartitions.equals(fresh.getPartitionColumnRemoteNames())) {
                        throw new AnalysisException("Partition policy schema changed for " + proof.table.getName());
                    }
                    if (proof.systemUser == null) {
                        AccessControllerManager manager = connectContext.getEnv().getAccessManager();
                        List<RowFilterSpec> rows = evaluated.get(actual);
                        if (rows == null) {
                            if (!manager.evalDataMaskPolicies(actual).isEmpty()) {
                                throw new AnalysisException("Column masks changed for " + proof.table.getName());
                            }
                            rows = manager.evalRowFilterPolicies(actual);
                            evaluated.put(actual, rows);
                        }
                        if (!baselineRows.equals(rows)) {
                            throw new AnalysisException("Row policies changed for " + proof.table.getName());
                        }
                    }
                }
                if (proof.systemUser == null) {
                    if (!actual.equals(capturePartitionPolicy(proof.table, schema))) {
                        throw new AnalysisException("Partition policy context changed during revalidation");
                    }
                    renewed.put(proof, actual);
                }
            }
            if (epoch != partitionPolicyEpoch) {
                throw new AnalysisException("Partition policy epoch changed during revalidation");
            }
        } catch (RuntimeException failure) {
            invalidatePartitionPolicy(false);
            throw failure;
        }
        executionPolicyContexts.putAll(renewed);
        partitionPolicyRetryPending = false;
        partitionPolicyPlanner = planner;
    }

    private static final class PartitionPolicyProof {
        private final PluginDrivenExternalTable table;
        private final DataPolicyContext policy;
        private final UserIdentity systemUser;
        private final Optional<MvccSnapshot> pin;
        private final List<String> schema;
        private final List<String> partitions;
        private final List<String> remotePartitions;
        private final Object connector;

        private PartitionPolicyProof(PluginDrivenExternalTable table, DataPolicyContext policy,
                Optional<MvccSnapshot> pin, List<String> schema, List<String> partitions,
                List<String> remotePartitions) {
            this(table, policy, null, pin, schema, partitions, remotePartitions);
        }

        private PartitionPolicyProof(PluginDrivenExternalTable table, DataPolicyContext policy, UserIdentity systemUser,
                Optional<MvccSnapshot> pin, List<String> schema, List<String> partitions,
                List<String> remotePartitions) {
            this.table = table;
            this.policy = policy;
            this.systemUser = systemUser;
            this.pin = pin;
            this.schema = List.copyOf(schema);
            this.partitions = List.copyOf(partitions);
            this.remotePartitions = List.copyOf(remotePartitions);
            this.connector = ((PluginDrivenExternalCatalog) table.getCatalog()).getConnector();
        }
    }

    /** Pins the backend execution version selected for this statement execution. */
    public void initializeBeExecVersion(int beExecVersion) {
        Preconditions.checkState(this.beExecVersion == null || this.beExecVersion == beExecVersion,
                "BE execution version is already pinned to %s, cannot change it to %s",
                this.beExecVersion, beExecVersion);
        this.beExecVersion = beExecVersion;
    }

    /** Returns whether this context belongs to an execution whose query options have been pinned. */
    public boolean hasBeExecVersion() {
        return beExecVersion != null;
    }

    /** Returns the backend execution version pinned for this statement execution. */
    public int getBeExecVersion() {
        Preconditions.checkState(beExecVersion != null,
                "BE execution version must be initialized at the execution entry point");
        return beExecVersion;
    }

    public long getSpmCommittedUpdateTimeMicros() {
        return spmCommittedUpdateTimeMicros;
    }

    public void setSpmCommittedUpdateTimeMicros(long timeMicros) {
        spmCommittedUpdateTimeMicros = timeMicros;
    }

    public void setSpmBaselineApplied(boolean spmBaselineApplied) {
        this.spmBaselineApplied = spmBaselineApplied;
    }

    public boolean isSpmBaselineApplied() {
        return spmBaselineApplied;
    }

    public void setSpmUsedBaselineId(long spmUsedBaselineId) {
        this.spmUsedBaselineId = spmUsedBaselineId;
    }

    public long getSpmUsedBaselineId() {
        return spmUsedBaselineId;
    }

    /**
     * Records the actual parser mode once. Batch parsing records it before building each statement;
     * direct parsing can record it before the first SQL-mode hint. Later assignments must not replace it.
     */
    public void recordSpmOriginSqlMode(long sqlMode) {
        if (spmOriginSqlMode < 0) {
            spmOriginSqlMode = sqlMode;
        }
    }

    /**
     * Returns the captured parser mode, or -1 when no parser or SQL-mode hint recorded it.
     */
    public long getSpmOriginSqlMode() {
        return spmOriginSqlMode;
    }

    public BaselinePlan getSpmUsedBaseline() {
        return spmUsedBaseline;
    }

    public void setSpmUsedBaseline(BaselinePlan spmUsedBaseline) {
        this.spmUsedBaseline = spmUsedBaseline;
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
     * Clears the planner-owned per-pass state before REPLANNING the SAME statement (the
     * SPM fallback after a failed rewritten-plan pass): the rewritten pass may have set
     * hintForcePreAggOn from a plan-side PREAGGOPEN hint - the original
     * {@code t@incr(...)} query then fails with a spurious PREAGGOPEN error - and it
     * cached the tables IT resolved, so after its locks were released a concurrent
     * DROP / CREATE of t would let the fallback bind the old TableIf. The original
     * statement is analyzed / planned like a fresh execution: the hint flag returns to
     * its default and every resolved-table cache is dropped.
     *
     * Four further pass-owned states are reset:
     *
     * - isShortCircuitQuery: an independent frozen plan can be a point lookup even when
     *   the original statement is a join / external scan
     *   (LogicalResultSinkToShortCircuitPointQuery sets the flag for the REWRITTEN
     *   tree). The second plan cannot unset it, so StmtExecutor would select the
     *   PointQueryExecutor for a non-point plan (an external scan even fails the
     *   OlapScanNode cast);
     * - runtime_filter_wait_time_ms: the abandoned pass may have assigned an automatic
     *   wait derived from ITS scans (e.g. 50s for an external-table frozen plan), and
     *   the shared SessionVariable would otherwise leak it into the fallback - whose
     *   own configRuntimeFilterWaitTime skips recomputation because the value no
     *   longer equals the default. The pre-pass value (including an explicit user SET)
     *   is restored;
     * - the SPM replay rule mask ({@link #setSpmExcludedRules}, installed by
     *   SPMOptimizer#installSpmReplayRuleMask): it forbids the whole MATERIALIZED_VIEW
     *   family for the REPLAY only. Clearing it (together with the cached
     *   {@code disableRules} that already merged it) lets the fallback plan the
     *   ORIGINAL statement under the session's own rules - otherwise an original
     *   aggregate with an eligible refreshed MTMV would scan base tables instead of
     *   using ordinary MV planning;
     * - the session variables the abandoned pass changed for "this statement" (a
     *   plan-side ORDERED hint sets {@code disable_join_reorder}, the planner assigns
     *   runtime_filter_wait_time_ms, a plan-side SET_VAR sets its own key): they are
     *   recorded on the shared SessionVariable as single-set-var originals and are only
     *   reverted at statement END, so the fallback would run with the abandoned values -
     *   a leaked {@code disable_join_reorder} marks the CALLER's own
     *   {@code LEADING(a b)} hint UNUSED and the "ordinary" fallback picks another join
     *   order. Reverting here restores the pre-statement values; the fallback pass
     *   re-applies whatever ITS OWN hints ask for.
     *
     * Five further pass-owned states are reset:
     *
     * - the registered hints ({@link #addHint}): they are consumed by the MV / join-order
     *   rules of the pass that registered them, so a plan-side hint of the ABANDONED
     *   pass (e.g. {@code NO_USE_MV(mv1)} in a frozen baseline's plan text) kept excluding
     *   mv1 for the FALLBACK as well - although the fallback plans the original statement
     *   and the hint is not part of it (the original statement's own hints are registered
     *   again while it is analyzed);
     * - the MVCC snapshots / snapshot fences / snapshot scan params, the resolved view
     *   infos and the connector statement scope: all of them are pass-owned caches of the
     *   abandoned pass's BOUND relations. A replay that pinned table generation B and fell
     *   back after B was replaced by C would otherwise reuse B's snapshot / table handle
     *   (or B's view SQL and session variables after the fallback bound C as a view),
     *   serving a prior generation although the fallback resolved a fresh one - the same
     *   hazard the cleared table maps cover (the reviewer's C5 finding).
     */
    public void resetPlannerStateForReplan() {
        hintForcePreAggOn = false;
        tables.clear();
        oneLevelTables.clear();
        mtmvRelatedTables.clear();
        insertTargetTables.clear();
        // The caches below are NAME-KEYED (or hold the pass's bound table objects), exactly
        // like the table maps above, and they are just as pass-owned (the reviewer's C5
        // finding): a replay pass that pinned table generation B, failed the post-plan
        // fingerprint validation when B was replaced by C, and fell back would otherwise
        // reuse B's MVCC snapshot / B's resolved connector table after the fallback bound
        // C - or reuse B's view SQL / session variables after the fallback bound C as a
        // view. Clear (and, for the connector scope, close) them with the table caches so
        // the fallback resolves every relation freshly.
        snapshots.clear();
        latestSnapshots.clear();
        latestSnapshotFences.clear();
        resolvedSnapshotScanParams.clear();
        viewInfos.clear();
        resetConnectorStatementScope();
        // SPM fallback starts a new planning attempt after retiring the abandoned scope.
        beginPartitionPolicyReplan();
        isShortCircuitQuery = false;
        shortCircuitQueryContext = null;
        restoreRuntimeFilterWaitTime();
        spmExcludedRules = null;
        disableRules = null;
        restoreAbandonedSessionChanges();
        // drop the ABANDONED pass's hints: a plan-side hint it registered (NO_USE_MV /
        // ORDERED / LEADING / USE_MV / distribute) must not reach the fallback, which
        // plans the ORIGINAL statement - and re-registers exactly the ORIGINAL hints
        // while that statement is analyzed
        hints.clear();
    }

    /**
     * Reverts the session-variable changes a statement applied through the hint / planner
     * "single set var" mechanism (see {@link #resetPlannerStateForReplan}).
     */
    private void restoreAbandonedSessionChanges() {
        if (connectContext == null || connectContext.getSessionVariable() == null) {
            return;
        }
        SessionVariable sessionVariable = connectContext.getSessionVariable();
        if (sessionVariable.getSessionOriginValue() == null
                || sessionVariable.getSessionOriginValue().isEmpty()) {
            return;
        }
        try {
            VariableMgr.revertSessionValue(sessionVariable);
            sessionVariable.setIsSingleSetVar(false);
            sessionVariable.clearSessionOriginValue();
        } catch (DdlException e) {
            LOG.warn("failed to revert the abandoned pass's session variable changes: {}",
                    e.getMessage());
        }
    }

    /**
     * Records the session's runtime_filter_wait_time_ms BEFORE NereidsPlanner computes
     * the automatic wait of a pass. First-wins: every later pass of the same statement
     * sees the value a previous pass left behind, so only the ORIGINAL pre-statement
     * value is worth restoring (a user's explicit SET stays intact).
     *
     * @param value the value observed before the planner's assignment
     */
    public void recordRuntimeFilterWaitTimeBeforePlannerSet(int value) {
        if (runtimeFilterWaitTimeBeforePlannerSet == null) {
            runtimeFilterWaitTimeBeforePlannerSet = (long) value;
        }
    }

    /** Undoes the planner's automatic runtime_filter_wait_time_ms assignment (see above). */
    private void restoreRuntimeFilterWaitTime() {
        Long saved = runtimeFilterWaitTimeBeforePlannerSet;
        if (saved == null) {
            return;
        }
        runtimeFilterWaitTimeBeforePlannerSet = null;
        if (connectContext != null && connectContext.getSessionVariable() != null) {
            connectContext.getSessionVariable().setRuntimeFilterWaitTimeMs(saved.intValue());
        }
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

    public Set<TableNameInfo> getExcludedTriggerTables() {
        return excludedTriggerTables;
    }

    public void setExcludedTriggerTables(Set<TableNameInfo> excludedTriggerTables) {
        this.excludedTriggerTables.clear();
        if (excludedTriggerTables != null) {
            this.excludedTriggerTables.addAll(excludedTriggerTables);
        }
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

    public void setConnectorWriteSchema(long tableId, List<Column> columns) {
        connectorWriteSchemas.put(tableId, ImmutableList.copyOf(columns));
    }

    public Optional<List<Column>> getConnectorWriteSchema(long tableId) {
        return Optional.ofNullable(connectorWriteSchemas.get(tableId));
    }

    public void addConnectorDeleteTarget(long tableId) {
        connectorDeleteTargets.add(tableId);
    }

    public boolean isConnectorDeleteTarget(long tableId) {
        return connectorDeleteTargets.contains(tableId);
    }

    public void setConnectorWriteMetadataIdentity(long tableId, String identity) {
        connectorWriteMetadataIdentities.put(tableId, identity);
    }

    public Optional<String> getConnectorWriteMetadataIdentity(long tableId) {
        return Optional.ofNullable(connectorWriteMetadataIdentities.get(tableId));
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
        TableIf table = tables.computeIfAbsent(tableQualifier, k -> {
            // Register exact metadata revision cells before resolving the table so concurrent
            // invalidations (including cold external refreshes) hit an existing cell without
            // needing any global counter or cross-table fence.
            boolean watchSqlCache = tableFrom != TableFrom.INSERT_TARGET && shouldWatchSqlCacheMetadata();
            if (watchSqlCache) {
                watchTableNameBeforeResolve(k);
            }
            TableIf resolved = RelationUtil.getTable(k, connectContext.getEnv(), unboundRelation);
            if (watchSqlCache) {
                watchResolvedTable(k, resolved);
            }
            return resolved;
        });
        if (tableFrom == TableFrom.QUERY) {
            if (externalViewQualifier instanceof StoredViewQualifier qualifier
                    && unboundRelation.isPresent() && unboundRelation.get().getNameParts().size() == 1) {
                qualifier.checkTable(table);
            }
            requireCollectedBeforeLocks(tableQualifier, table);
        }
        return table;
    }

    /**
     * lock() takes the read locks of the tables collected before it. A table that binding reads while it expands an
     * external view after the locks must be one of them. Otherwise it holds no lock, whether binding resolves it for
     * the first time or finds it cached by an earlier resolution outside external views, so it is refused instead of
     * being planned without its lock. Outside external views later resolutions keep their existing behavior.
     */
    private void requireCollectedBeforeLocks(List<String> tableQualifier, TableIf table) {
        if (readLocksTaken && !activeExternalViews.isEmpty() && table.needReadLockWhenPlan()
                && !readLockedTables.contains(table)) {
            throw new AnalysisException("Cannot read table " + String.join(".", tableQualifier)
                    + " from an external view: it was not collected before the statement took its read locks. This "
                    + "happens when a view outside iceberg.view.dialect-mode reads a dialect-mode view, or when a "
                    + "catalog or view changed during planning");
        }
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

    /**
     * Resolves a table WITHOUT populating the per-statement resolved-table cache. The SPM
     * view guard runs BEFORE the planner binds / locks its relations: caching the pre-lock
     * TableIf would hand the later collectAndLockTable / BindRelation pass a detached
     * object that survives a concurrent DROP / CREATE t. Resolution errors propagate
     * exactly like getAndCacheTable.
     *
     * @param tableQualifier the table qualifier (catalog / db parts, as written)
     * @param unboundRelation the relation being resolved, for hint / index context
     * @return the resolved table
     */
    public TableIf resolveTableWithoutCache(List<String> tableQualifier,
            Optional<UnboundRelation> unboundRelation) {
        return RelationUtil.getTable(tableQualifier, connectContext.getEnv(), unboundRelation);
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

    public Optional<IvmRewriteContext> getIvmRewriteContext() {
        return ivmRewriteContext;
    }

    public void setIvmRewriteContext(Optional<IvmRewriteContext> ivmRewriteContext) {
        this.ivmRewriteContext = Objects.requireNonNull(ivmRewriteContext, "ivmRewriteContext can not be null");
    }

    public boolean isIvmMTMVRewrite() {
        return getIvmRewriteContext().isPresent();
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
        registerExternalTableForPreload(table, tableSnapshot, scanParams, false);
    }

    /**
     * Register an external relation for pre-lock metadata preload. {@code hasInitialFilter} records whether
     * this relation is below an effective LogicalFilter that remains selective after constant folding.
     */
    public void registerExternalTableForPreload(TableIf table, Optional<TableSnapshot> tableSnapshot,
            Optional<TableScanParams> scanParams, boolean hasInitialFilter) {
        if (!(table instanceof ExternalTable) || !table.supportsExternalMetadataPreload()) {
            return;
        }
        ExternalTablePreloadInfo preloadInfo = externalTablePreloadInfos.computeIfAbsent(table.getId(),
                id -> new ExternalTablePreloadInfo((ExternalTable) table));
        // Any relation-scoped selector (FOR VERSION/TIME AS OF, @branch/@tag/@incr/@options) makes this
        // reference non-latest, so the latest-schema warmup is skipped for it. An @options clause whose
        // options happen NOT to select a version could keep the warmup, but deciding that needs the
        // connector's option vocabulary, and this runs BEFORE binding resolves any pin. Skipping a warmup
        // only costs latency (the metadata is then loaded lazily under the lock), so the selector-blind
        // rule stays -- the same rule @branch/@tag/@incr already follow here.
        if (tableSnapshot.isPresent() || scanParams.isPresent()) {
            preloadInfo.markNonLatestRelation();
        } else {
            preloadInfo.markLatestRelation();
            if (!hasInitialFilter) {
                preloadInfo.markUnfilteredLatestRelation();
            }
        }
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

    public void setParsedSqlMode(long sqlMode) {
        parsedSqlMode = sqlMode;
    }

    /** Return the lexer mode, with a fallback for contexts created without the Nereids parser. */
    public long getParsedSqlMode(long fallback) {
        return parsedSqlMode == null ? fallback : parsedSqlMode;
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

    public boolean isAfterDpHyper() {
        return isAfterDpHyper;
    }

    public void setAfterDpHyper(boolean isAfterDpHyper) {
        this.isAfterDpHyper = isAfterDpHyper;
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

    public synchronized void requireChangelogReferenceTso() {
        changelogReferenceTsoRequired = true;
        getSqlCacheContext().ifPresent(cache -> cache.setHasUnsupportedTables(true));
    }

    public synchronized boolean isChangelogReferenceTsoRequired() {
        return changelogReferenceTsoRequired;
    }

    public synchronized long getOrRegisterChangelogReferenceTso(Supplier<Long> tsoSupplier) {
        if (changelogReferenceTso == null) {
            changelogReferenceTso = tsoSupplier.get();
        }
        return changelogReferenceTso;
    }

    public synchronized long getChangelogReferenceTso() {
        if (changelogReferenceTso == null) {
            throw new AnalysisException("Changelog reference TSO was not initialized");
        }
        return changelogReferenceTso;
    }

    /**
     * Installs capture or replay exclusions before this statement first consults its rule cache.
     */
    public synchronized void setSpmExcludedRules(BitSet spmExcludedRules) {
        this.spmExcludedRules = spmExcludedRules;
    }

    /**
     * Combines disable_nereids_rules with any SPM capture or replay exclusions.
     *
     * CHECK_PRIVILEGES / CHECK_ROW_POLICY are never gated by either source (privilege
     * and row-policy enforcement must always run; mirrors
     * SessionVariable#getDisableNereidsRules(), which refuses to disable them).
     */
    public synchronized BitSet getOrCacheDisableRules(SessionVariable sessionVariable) {
        if (this.disableRules != null) {
            return this.disableRules;
        }
        BitSet forbiddenRules = sessionVariable.getDisableNereidsRules();
        if (spmExcludedRules != null) {
            // clone before OR: the session's bitset is shared state
            forbiddenRules = (BitSet) forbiddenRules.clone();
            forbiddenRules.or(spmExcludedRules);
            forbiddenRules.clear(RuleType.CHECK_PRIVILEGES.type());
            forbiddenRules.clear(RuleType.CHECK_ROW_POLICY.type());
        }
        this.disableRules = forbiddenRules;
        return this.disableRules;
    }

    /** Reuses an immutable export for the same variable instance until invalidation or reset. */
    public synchronized Map<String, String> getOrComputeConnectorSessionProperties(
            SessionVariable sessionVariable, Supplier<Map<String, String>> compute) {
        // Internal-view guards replace and restore SessionVariable without invalidating individual keys.
        if (this.connectorSessionProperties == null || this.connectorSessionPropertySource != sessionVariable) {
            this.connectorSessionProperties = Collections.unmodifiableMap(compute.get());
            this.connectorSessionPropertySource = sessionVariable;
        }
        return this.connectorSessionProperties;
    }

    /**
     * Returns this statement's connector scope, lazily creating it on first use (mirrors
     * {@link #getOrCacheDisableRules}). A connector reaches it through
     * {@link org.apache.doris.connector.spi.ConnectorSession#getStatementScope()} to load a table once and
     * share it across the statement's read + write resolvers.
     */
    public synchronized ConnectorStatementScope getOrCreateConnectorStatementScope() {
        if (borrowedConnectorStatementScope != null) {
            return borrowedConnectorStatementScope;
        }
        if (this.connectorStatementScope == null) {
            this.connectorStatementScope = new ConnectorStatementScopeImpl();
        }
        return this.connectorStatementScope;
    }

    /**
     * The scope a connector session built now captures: {@link #getOrCreateConnectorStatementScope}, or
     * {@link ConnectorStatementScope#NONE} once that scope is closed. The statement has ended by then, and what
     * still builds a session on its context (the lineage of an INSERT, say) runs as offline work does instead of
     * failing in the closed scope. A session captured before the close keeps the closed scope, which refuses to
     * load, so a split producer that outlives the statement stops.
     */
    public synchronized ConnectorStatementScope getConnectorStatementScopeForNewSession() {
        ConnectorStatementScope scope = getOrCreateConnectorStatementScope();
        return scope instanceof ConnectorStatementScopeImpl impl && impl.isClosed() ? ConnectorStatementScope.NONE
                : scope;
    }

    /**
     * Drops the values of this statement's connector scope that only planning reads (see
     * {@link ConnectorStatementScope#endPlanning}), when a connector has opened the scope; unlike
     * {@link #getOrCreateConnectorStatementScope}, it never creates one. {@link #releasePlannerResources} calls it.
     */
    private synchronized void endConnectorPlanning() {
        if (this.connectorStatementScope != null) {
            this.connectorStatementScope.endPlanning();
        }
    }

    /** Closes a scope created during this attempt even if no scan registered a query-finish callback. */
    public synchronized void closeConnectorStatementScope() {
        if (this.connectorStatementScope != null) {
            this.connectorStatementScope.closeAll();
        }
    }

    /**
     * Requests closure of the old connector scope and drops it so the next execution/attempt starts fresh.
     * Prepared-statement EXECUTE reuses one StatementContext across executions (see
     * {@link org.apache.doris.nereids.trees.plans.commands.ExecuteCommand}) and a retry reuses it across attempts.
     * Old split producers and their cleanup retain the captured old scope until termination; closeAll defers
     * disposal while those users remain. New sessions obtain a fresh scope, so cached tables, pinned writer
     * schema, and closeable state cannot leak into the next attempt. Repeated close requests are idempotent.
     */
    public synchronized void resetConnectorStatementScope() {
        invalidatePartitionPolicy(true);
        closeConnectorStatementScope();
        this.connectorStatementScope = null;
        this.externalViews = new ConcurrentHashMap<>();
        this.viewMetadataModes = new ConcurrentHashMap<>();
        this.connectorViews = Collections.synchronizedMap(new IdentityHashMap<>());
        this.connectorSessionProperties = null;
        this.connectorSessionPropertySource = null;
        this.connectorWriteSchemas.clear();
        this.connectorWriteMetadataIdentities.clear();
        this.connectorDeleteTargets.clear();
        changelogReferenceTsoRequired = false;
        changelogReferenceTso = null;
    }

    /**
     * Starts a fresh planning attempt on a reused StatementContext after {@link #resetConnectorStatementScope}
     * revoked the replaced plan's partition-policy proofs.
     *
     * <p>The revocation must keep the discarded plan unusable, but a caller that replans from the logical
     * statement (a query replan retry, or {@code InsertIntoTableCommand}'s plan retry) needs fresh proof state.
     * Without it, every later collect/preload/lock/pre-explain step of the new attempt throws "Partition policy
     * planning state was invalidated; replan in a fresh statement" even though the replaced attempt's plan is
     * already gone. The preload candidates are dropped as well: their filtered views are pinned to the connector
     * scope that was just closed, and the new attempt registers and re-materializes them from its own scope.</p>
     */
    public synchronized void beginPartitionPolicyReplan() {
        dataMaskEvaluations.clear();
        partitionPolicyObservedTables.clear();
        systemPartitionFilterUsers.clear();
        partitionPolicyProofs.clear();
        usedPartitionPolicyProofs.clear();
        partitionProofRowPolicies.clear();
        executionPolicyContexts.clear();
        partitionPolicyPlanningInvalidated = false;
        partitionPolicyExecutionInvalidated = false;
        partitionPolicyRetryPending = false;
        partitionPolicyPlanner = null;
        partitionPolicyEpoch++;
        externalTablePreloadInfos.clear();
        queryTableFunctions.clear();
        // The next attempt re-runs collection and must run the metadata preload pass again; the replaced
        // attempt's completion latch would otherwise suppress it and push schema loading under planner locks.
        externalMetadataPreloadResult = null;
    }

    /**
     * Some value of the cacheKey may change, invalid cache when value change
     */
    public synchronized void invalidCache(String cacheKey) {
        contextCacheMap.remove(cacheKey);
        // External-view hints can change variables after metadata lookup captured a connector session.
        // Replace the next export while keeping already-built sessions and their statement scope intact.
        this.connectorSessionProperties = null;
        this.connectorSessionPropertySource = null;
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

    /** Whether the statement has a successful join-order hint. */
    public boolean hasSuccessfulJoinOrderHint() {
        return hints.stream().anyMatch(hint -> (hint instanceof OrderedHint || hint instanceof LeadingHint)
                && hint.isSuccess());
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

    public synchronized boolean hasTableLocks() {
        return !plannerResources.isEmpty();
    }

    /**
     * lock all table collect by TableCollector
     */
    public synchronized void lock() {
        requirePartitionPolicyPlanning();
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
            long deadline = VersionReadDeadline.currentReadDeadline();
            if (deadline == Long.MAX_VALUE) {
                lockTableForPlanning(tableIfs.poll(), 1, TimeUnit.MINUTES, queryId);
            } else {
                long timeout;
                try {
                    timeout = Math.min(TimeUnit.MINUTES.toMillis(1), VersionHelper.remainingMillis(deadline));
                } catch (RuntimeException e) {
                    close();
                    throw e;
                }
                lockTableForPlanning(tableIfs.poll(), timeout, TimeUnit.MILLISECONDS, queryId);
            }
        }
        readLocksTaken = true;
    }

    /** Acquires and registers one planning lock, also used for a table discovered during SPM analysis. */
    protected final synchronized void lockTableForPlanning(TableIf tableIf, long timeout, TimeUnit unit) {
        lockTableForPlanning(tableIf, timeout, unit,
                connectContext == null ? "" : DebugUtil.printId(connectContext.queryId()));
    }

    private void lockTableForPlanning(TableIf tableIf, long timeout, TimeUnit unit, String queryId) {
        if (!needLockTables || !tableIf.needReadLockWhenPlan()) {
            return;
        }
        if (!tableIf.tryReadLock(timeout, unit)) {
            close();
            throw new RuntimeException("Failed to get read lock on table:" + tableIf.getName());
        }
        readLockedTables.add(tableIf);
        plannerResources.add(tableIf::readUnlock, tableIf.getNameWithFullQualifiers(), queryId);
    }

    /** releasePlannerResources */
    public synchronized void releasePlannerResources() {
        queryTableFunctions.clear();
        readLocksTaken = false;
        readLockedTables.clear();
        try {
            plannerResources.releaseAll();
        } finally {
            // NereidsPlanner.planWithLock runs this once its plan is translated and the scans are finalized, so what
            // connectors kept only for planning, such as the ranges identical scans share, can go, also when a resource
            // failed to close.
            endConnectorPlanning();
        }
    }

    /**
     * Registers a scan node whose {@link ScanNode#stop()} must have run by the time this statement
     * ends: the coordinator of the statement runs it when it closes, and {@link #close()} runs it
     * for a plan that never got a coordinator or whose coordinator nobody closed (see
     * {@link #scanNodesToStopAtClose}).
     */
    public void stopScanNodeAtClose(ScanNode scanNode) {
        synchronized (scanNodesToStopAtClose) {
            scanNodesToStopAtClose.add(scanNode);
        }
    }

    /**
     * The coordinator of the statement outlives it on purpose (an Arrow Flight SQL query kept alive
     * until the client has pulled its result, see {@code StmtExecutor.deferForArrowFlight}) and
     * takes over these nodes: their {@link ScanNode#stop()} runs when that coordinator closes, not
     * when this statement ends.
     */
    public void handOverScanNodesToDeferredCoordinator(Collection<ScanNode> scanNodes) {
        synchronized (scanNodesToStopAtClose) {
            scanNodesToStopAtClose.removeAll(scanNodes);
        }
    }

    // The fallback of scanNodesToStopAtClose. Never throws: this runs on the statement's teardown
    // path, after the statement's outcome is decided, and one node failing to stop must not keep
    // the next from stopping.
    private void stopScanNodesLeftBehind() {
        List<ScanNode> leftBehind;
        synchronized (scanNodesToStopAtClose) {
            leftBehind = new ArrayList<>(scanNodesToStopAtClose);
            scanNodesToStopAtClose.clear();
        }
        for (ScanNode scanNode : leftBehind) {
            try {
                scanNode.stop();
            } catch (Throwable t) {
                LOG.warn("failed to stop scan node {} at the end of the statement", scanNode.getId(), t);
            }
        }
    }

    @Override
    public void close() {
        releasePlannerResources();
        // After the table locks: stopping a remote Doris scan's node sends a CloseSession to the other
        // frontend, which must not be waited for under a lock.
        stopScanNodesLeftBehind();
        // Fallback deterministic close of the per-statement connector scope, for statements that open it without
        // planning a scan, so no query-finish callback closes it: external DDL / SHOW / DESCRIBE run via
        // Command.run and only read metadata. (Every scan registers that callback when it starts planning splits,
        // also under EXPLAIN or a plan that fails later; StmtExecutor runs it when the attempt ends.) close() runs
        // in ConnectProcessor's per-statement finally (direct connection) and the forwarded-request finally (master
        // side), so it covers them. Guarded by isReturnResultFromLocal so an arrow-flight statement (which returns
        // results asynchronously and defers cleanup to its own query-finish close) is not closed early here.
        // Idempotent (closeAll is close-once), so a statement whose scope the callback already closed is a no-op;
        // a split producer still running after the close is refused by the closed scope.
        if (connectorStatementScope != null && connectContext != null && connectContext.isReturnResultFromLocal()) {
            connectorStatementScope.closeAll();
        }
        // Always release temporary pre-lookup watches at statement end. Remote Arrow Flight
        // queries (!isReturnResultFromLocal()) only defer coordinator/scan cleanup for DoGet
        // and never publish SQL cache entries after execute() returns.
        if (sqlCacheContext != null) {
            sqlCacheContext.clearWatchedMetadataVersions();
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
    public void loadSnapshots(TableIf specificTable, Optional<TableSnapshot> tableSnapshot,
            Optional<TableScanParams> scanParams) {
        if (specificTable instanceof MvccTable) {
            MvccTableInfo mvccTableInfo = new MvccTableInfo(specificTable,
                    versionKeyOf(tableSnapshot, scanParams));
            if (!snapshots.containsKey(mvccTableInfo)) {
                MvccTable mvccTable = (MvccTable) specificTable;
                MvccSnapshot snapshot;
                if (mvccTable.requiresLatestSnapshotFence(tableSnapshot, scanParams)) {
                    MvccTableInfo latestKey = new MvccTableInfo(specificTable);
                    MvccSnapshot latestFence = latestSnapshotFences.computeIfAbsent(latestKey,
                            key -> latestSnapshots.containsKey(key)
                                    ? latestSnapshots.get(key) : mvccTable.loadLatestSnapshotFence());
                    // Different planning projections remain separate, but their version selector
                    // comes from one statement fence instead of repeated mutable latest reads.
                    snapshot = mvccTable.loadSnapshot(tableSnapshot, scanParams, Optional.of(latestFence));
                } else if (!tableSnapshot.isPresent() && !scanParams.isPresent()) {
                    snapshot = latestSnapshots.computeIfAbsent(mvccTableInfo,
                            key -> latestSnapshotFences.containsKey(key)
                                    ? mvccTable.loadSnapshot(tableSnapshot, scanParams,
                                            Optional.of(latestSnapshotFences.get(key)))
                                    : mvccTable.loadSnapshot(tableSnapshot, scanParams));
                    // A full latest projection is also a valid version fence. Recording it makes
                    // plain-first and options-first aliases pin the same statement version.
                    latestSnapshotFences.putIfAbsent(mvccTableInfo, snapshot);
                } else {
                    snapshot = mvccTable.loadSnapshot(tableSnapshot, scanParams);
                }
                snapshots.put(mvccTableInfo, snapshot);
                scanParams.flatMap(TableScanParams::getResolvedMapParams)
                        .ifPresent(params -> resolvedSnapshotScanParams.put(mvccTableInfo, params));
            } else if (scanParams.isPresent() && resolvedSnapshotScanParams.containsKey(mvccTableInfo)) {
                // Snapshot de-duplication also de-duplicates dynamic option resolution. Seed later
                // aliases so their scan phase consumes the selector used by the cached snapshot.
                scanParams.get().reuseResolvedMapParams(resolvedSnapshotScanParams.get(mvccTableInfo));
            }
        }
    }

    /**
     * Clear MVCC state retained by a prepared statement between executions. A snapshot fence belongs
     * to one EXECUTE only; carrying it forward would make a later commit permanently invisible.
     */
    public void resetMvccSnapshots() {
        invalidatePartitionPolicy(false);
        snapshots.clear();
        latestSnapshots.clear();
        latestSnapshotFences.clear();
        resolvedSnapshotScanParams.clear();
        // A recorded scan partition view belongs to ONE execution: carrying it into the next one would pin a
        // stale partition set and, because the recorded value is what the warmup checks, also suppress warming
        // that execution. The preload CANDIDATES survive, exactly like the preload completion below.
        for (ExternalTablePreloadInfo preloadInfo : externalTablePreloadInfos.values()) {
            preloadInfo.clearPartitionViews();
        }
        // PREPARE keeps preload candidates, but completion belongs to one analysis pass and must
        // not suppress preloading after the next EXECUTE resets its snapshot generation.
        externalMetadataPreloadResult = null;
    }

    /**
     * Obtain snapshot information of mvcc, version-blind. Used by the metadata/schema/partition readers
     * that do not thread the per-reference version. Resolution order:
     * (1) the default ("" version) entry if present — covers a plain/latest reference, and is the
     * deterministic choice when a statement pins both main and {@code @branch}/{@code @tag} of one table;
     * (2) else, if EXACTLY ONE snapshot is pinned for this table (ignoring version) — e.g. a standalone
     * {@code @branch}/{@code @tag}/FOR-TIME read — that lone entry, so those readers still see the pinned
     * snapshot; (3) else (two or more non-default versions pinned and no default, e.g. {@code t@tag('v1')}
     * joined with {@code t@tag('v2')}) the version is ambiguous here, so empty and the caller falls back to
     * latest. The scan path always resolves the exact per-reference snapshot via
     * {@link #getSnapshot(TableIf, Optional, Optional)} regardless.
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

    /**
     * Obtain snapshot information of mvcc, version-aware: resolves the snapshot pinned for the SAME table
     * reference (same {@code @branch}/{@code @tag}/FOR-TIME selector) the scan carries, so a statement
     * mixing main and {@code @branch} of one table reads each at its own snapshot. Used by the scan path
     * ({@code PluginDrivenScanNode.pinMvccSnapshot}); the version key is computed identically to
     * {@link #loadSnapshots}, so a pinned reference always hits its own entry.
     *
     * @param tableIf       tableIf
     * @param tableSnapshot the reference's FOR VERSION/TIME AS OF selector (if any)
     * @param scanParams    the reference's {@code @branch}/{@code @tag} selector (if any)
     * @return MvccSnapshot
     */
    public Optional<MvccSnapshot> getSnapshot(TableIf tableIf, Optional<TableSnapshot> tableSnapshot,
            Optional<TableScanParams> scanParams) {
        if (!(tableIf instanceof MvccTable)) {
            return Optional.empty();
        }
        MvccTableInfo mvccTableInfo = new MvccTableInfo(tableIf, versionKeyOf(tableSnapshot, scanParams));
        return Optional.ofNullable(snapshots.get(mvccTableInfo));
    }

    /**
     * Derives the version key separating snapshots of the SAME table pinned at different selectors within
     * one statement. A FOR VERSION/TIME AS OF selector keys on its type+value; a
     * {@code @branch}/{@code @tag}/{@code @incr} selector keys on its paramType + map/list params; a plain
     * (latest) reference keys on "". MUST be a pure function of the selector so {@link #loadSnapshots}
     * (analysis) and the scan-time lookup compute the SAME key. (Not {@code TableSnapshot.toDigest}, which
     * redacts the value to '?'.)
     */
    private static String versionKeyOf(Optional<TableSnapshot> tableSnapshot,
            Optional<TableScanParams> scanParams) {
        return MvccReadSelector.of(tableSnapshot, scanParams).getKey();
    }

    /**
     * Resolves a GENUINE time-travel snapshot for this table &mdash; one pinned under a NON-default version
     * key (a FOR VERSION/TIME AS OF or {@code @branch}/{@code @tag} selector), if exactly one such versioned
     * reference is pinned. Returns empty for a plain/latest reference (version key {@code ""}) so the caller
     * keeps its latest path, and empty when the versioned pin is ambiguous (e.g. {@code t@tag('v1')} joined
     * with {@code t@tag('v2')}). Used by the row-count path to compute cardinality AT the pinned snapshot
     * (versus the latest-keyed cross-statement row-count cache) ONLY when the statement actually time-travels,
     * leaving the shared cache untouched for plain reads.
     */
    public Optional<MvccSnapshot> getVersionedSnapshot(TableIf tableIf) {
        if (!(tableIf instanceof MvccTable)) {
            return Optional.empty();
        }
        MvccTableInfo defaultKey = new MvccTableInfo(tableIf);
        MvccSnapshot only = null;
        for (Map.Entry<MvccTableInfo, MvccSnapshot> entry : snapshots.entrySet()) {
            MvccTableInfo key = entry.getKey();
            if (defaultKey.isSameTable(key) && !key.getVersion().isEmpty()) {
                if (only != null) {
                    return Optional.empty();
                }
                only = entry.getValue();
            }
        }
        return Optional.ofNullable(only);
    }

    /**
     * Obtain snapshot information of mvcc
     *
     * @param mvccTableInfo mvccTableInfo
     * @param snapshot      snapshot
     */
    public void setSnapshot(MvccTableInfo mvccTableInfo, MvccSnapshot snapshot) {
        // Injected snapshots are execution fences (for example MTMV refresh); an unqualified
        // relation and its option projections must not perform a newer live latest lookup.
        latestSnapshots.put(mvccTableInfo, snapshot);
        snapshots.put(mvccTableInfo, snapshot);
    }

    public Collection<ExternalTablePreloadInfo> getExternalTablePreloadInfos() {
        return Collections.unmodifiableCollection(externalTablePreloadInfos.values());
    }

    /** Marks collected view relations whose ids will be replaced when the definition is bound again. */
    public void markReparsedViewRelationsForPreload(Set<RelationId> relationIds) {
        externalTablePreloadInfos.values().forEach(info ->
                relationIds.forEach(info::markReparsedScanRelation));
    }

    public boolean shouldSkipUnpreloadedScanPartitionPruning() {
        return skipUnpreloadedScanPartitionPruning;
    }

    /**
     * The preload record of one external table, or empty when the table was never registered for preload.
     * Used by lock-sensitive consumers to reuse metadata the pre-lock preload pass already materialized.
     *
     * @param tableId the table's id, as used by {@link #registerExternalTableForPreload}
     * @return ExternalTablePreloadInfo
     */
    public Optional<ExternalTablePreloadInfo> getExternalTablePreloadInfo(long tableId) {
        return Optional.ofNullable(externalTablePreloadInfos.get(tableId));
    }

    /**
     * Materializes every deferred connector partition view that can be consumed while the internal table read
     * locks are held. This step is unconditional for physical finalization: it exists so the default
     * configuration gets the lock scope, not only the opt-in {@code enable_preload_external_metadata} pass.
     *
     * <p>WHY it is needed at all: {@code QueryPartitionCollector} runs from
     * {@code InitMaterializationContextHook.afterRewrite}, i.e. while {@link #lock()} is held, and an unfiltered
     * connector-pruning file scan is still {@code DEFERRED} at that point. Even with both MV rewrite switches
     * off, {@code PluginDrivenScanNode.doFinalize} still materializes a no-filter deferred scan before the
     * planner releases the internal read locks. Materializing the same view here moves both consumers outside
     * the lock window.</p>
     *
     * <p>Plan-only EXPLAIN still runs logical partition pruning, so relation-scoped filters must be resolved
     * before locking even when both MV rewrite switches are off. Only the unfiltered full-view warmup can
     * be skipped in that configuration. The MV gate is the OR of the query and DML rewrite switches because
     * either hook can consume a deferred view.</p>
     */
    public void preloadDeferredScanPartitionViewsBeforeLock(boolean willFinalizePhysicalPlan) {
        requirePartitionPolicyPlanning();
        ConnectContext connectContext = getConnectContext();
        if (connectContext == null || connectContext.getSessionVariable() == null) {
            return;
        }
        boolean mvCollectorWillRun = connectContext.getSessionVariable().isEnableMaterializedViewRewrite()
                || connectContext.getSessionVariable().isEnableDmlMaterializedViewRewrite();
        boolean needsUnfilteredScanView = willFinalizePhysicalPlan || mvCollectorWillRun;
        skipUnpreloadedScanPartitionPruning = !needsUnfilteredScanView;
        boolean hasPlanReadLockTable = hasAnyPlanReadLockTable();
        Set<BaseTableInfo> candidateMtmvPctTables = mvCollectorWillRun
                ? collectCandidateMtmvPctTables() : Collections.emptySet();
        for (ExternalTablePreloadInfo preloadInfo : externalTablePreloadInfos.values()) {
            if (hasPlanReadLockTable) {
                preloadFilteredScanPartitionViews(preloadInfo);
                if (needsUnfilteredScanView) {
                    preloadDeferredScanPartitionView(preloadInfo);
                }
            }
            preloadMtmvPartitionView(preloadInfo, candidateMtmvPctTables);
        }
    }

    /** Resolve relation-scoped filters before internal locks, never sharing one alias's subset with another. */
    private void preloadFilteredScanPartitionViews(ExternalTablePreloadInfo info) {
        ExternalTable table = info.getTable();
        if (!info.shouldPreloadLatestSnapshot() || !(table instanceof PluginDrivenExternalTable)
                || !((PluginDrivenExternalTable) table).supportsConnectorPartitionPruning()) {
            return;
        }
        loadSnapshots(table, Optional.empty(), Optional.empty());
        Optional<MvccSnapshot> snapshot = getSnapshot(table);
        List<Column> columns = table.getPartitionColumns(snapshot);
        for (Map.Entry<RelationId, Expression> entry : info.getInitialScanPredicates().entrySet()) {
            if (info.hasFilteredScanView(entry.getKey())) {
                continue;
            }
            PartitionPolicyProof proof = partitionPolicyProofs.get(entry.getKey());
            if (proof != null && !proofMatches(proof,
                    capturePartitionPolicy(proof.table, proof.table.getFullSchema(snapshot)), false)) {
                invalidatePartitionPolicy(false);
                throw new AnalysisException("Partition policy changed before selective preload");
            }
            // Only bind declared partition columns here. Full analysis, coercion, privileges and residual
            // evaluation remain in their normal stages; unsupported forms use the preloaded full view.
            Expression bound = entry.getValue().rewriteUp(expression -> {
                if (!(expression instanceof UnboundSlot)) {
                    return expression;
                }
                List<String> names = ((UnboundSlot) expression).getNameParts();
                String name = names.get(names.size() - 1);
                return columns.stream().filter(column -> column.getName().equalsIgnoreCase(name))
                        .findFirst().<Expression>map(column -> new SlotReference(column.getName(),
                                DataType.fromCatalogType(column.getType()), column.isAllowNull()))
                        .orElse(expression);
            });
            List<Expression> safeConjuncts = ExpressionUtils.extractConjunction(bound).stream()
                    .filter(StatementContext::isSafeInitialPartitionPredicate).collect(Collectors.toList());
            ConnectorExpression predicate = safeConjuncts.isEmpty() ? null
                    : NereidsToConnectorExpressionConverter.convert(ExpressionUtils.and(safeConjuncts));
            UserIdentity systemUser = systemPartitionFilterUsers.get(entry.getKey());
            if (predicate != null && proof == null && systemUser != null) {
                if (!systemUser.equals(connectContext.getCurrentUserIdentity())) {
                    throw new AnalysisException("Partition policy user changed before selective preload");
                }
                List<Column> schema = table.getFullSchema(snapshot);
                if (schema != null) {
                    List<String> remotePartitions = table.getSchemaCacheValue(snapshot)
                            .filter(PluginDrivenSchemaCacheValue.class::isInstance)
                            .map(value -> ((PluginDrivenSchemaCacheValue) value).getPartitionColumnRemoteNames())
                            .orElse(Collections.emptyList());
                    proof = new PartitionPolicyProof((PluginDrivenExternalTable) table, null, systemUser, snapshot,
                            policySchemaFingerprint(schema), policySchemaFingerprint(columns), remotePartitions);
                }
            }
            Optional<PluginDrivenExternalTable.ConnectorFilteredPartitionView> view = predicate == null
                    || systemUser != null && proof == null
                    ? Optional.empty()
                    : ((PluginDrivenExternalTable) table).applyPartitionFilterForScan(snapshot, predicate);
            info.setFilteredScanView(entry.getKey(), view, predicate);
            if (proof != null && view.isPresent()) {
                partitionPolicyProofs.putIfAbsent(entry.getKey(), proof);
                usedPartitionPolicyProofs.add(proof);
            }
            if (!view.isPresent() && !info.hasScanPartitionView()) {
                info.setScanPartitionView(((PluginDrivenExternalTable) table).getNameToPartitionItemsForScan(snapshot));
            }
        }
    }

    /** Only prefilter typed equality/IN whose later coercion cannot change partition-value semantics. */
    private static boolean isSafeInitialPartitionPredicate(Expression expression) {
        if (expression instanceof EqualTo) {
            Expression left = expression.child(0);
            Expression right = expression.child(1);
            return left instanceof SlotReference && right instanceof Literal
                    && compatibleInitialPartitionTypes(left.getDataType(), right.getDataType())
                    || right instanceof SlotReference && left instanceof Literal
                    && compatibleInitialPartitionTypes(right.getDataType(), left.getDataType());
        }
        if (expression instanceof InPredicate && expression.child(0) instanceof SlotReference) {
            DataType type = expression.child(0).getDataType();
            return expression.children().subList(1, expression.arity()).stream()
                    .allMatch(child -> child instanceof Literal
                            && compatibleInitialPartitionTypes(type, child.getDataType()));
        }
        return false;
    }

    private static boolean compatibleInitialPartitionTypes(DataType column, DataType literal) {
        // In particular, VARCHAR p = 1 is a numeric comparison, not textual p = '1': prefiltering it as
        // strings could drop p=01. Let full analysis/coercion handle mixed families on the warmed full view.
        return column.equals(literal) || column.isIntegralType() && literal.isIntegralType()
                || column.isStringLikeType() && literal.isStringLikeType();
    }

    /**
     * Takes a stable copy of the candidate MVs' PCT table identities without doing connector I/O while an MV lock
     * is held. The full external views are materialized only after every MV lock has been released.
     */
    private Set<BaseTableInfo> collectCandidateMtmvPctTables() {
        boolean queryHook = plannerHooks.contains(InitMaterializationContextHook.INSTANCE);
        boolean dmlHook = plannerHooks.contains(InitConsistentMaterializationContextHook.INSTANCE);
        if (!queryHook && !dmlHook) {
            return Collections.emptySet();
        }
        SessionVariable variables = getConnectContext().getSessionVariable();
        boolean externalMvEligible = queryHook && variables.isEnableMaterializedViewRewriteWhenBaseTableUnawareness()
                || dmlHook && variables.isEnableDmlMaterializedViewRewriteWhenBaseTableUnawareness();
        Set<BaseTableInfo> pctTables = new HashSet<>();
        for (MTMV mtmv : candidateMTMVs) {
            // Mirror the gates InitMaterializationContextHook / InitConsistentMaterializationContextHook apply
            // before MTMV partition validation: an ineligible candidate is discarded there, so its complete view
            // has no consumer. Warming it anyway would restore the O(all partitions) listing this pre-lock pass
            // exists to move out of the planner's lock window.
            if (!mtmv.isUseForRewrite() || (!externalMvEligible && MTMVUtil.mtmvContainsExternalTable(mtmv))) {
                continue;
            }
            mtmv.readMvLock();
            try {
                mtmv.getMvPartitionInfo().getPctInfos().forEach(
                        pctInfo -> pctTables.add(pctInfo.getTableInfo()));
            } finally {
                mtmv.readMvUnlock();
            }
        }
        return pctTables;
    }

    /**
     * Materializes the complete latest partition view needed by an async-MV candidate's partition mapping. This
     * is deliberately separate from the scan view: a filtered scan must retain connector predicate pruning, while
     * {@code MTMV.calculatePartitionMappings} still needs the full partition universe for union compensation.
     */
    private void preloadMtmvPartitionView(ExternalTablePreloadInfo preloadInfo,
            Set<BaseTableInfo> candidateMtmvPctTables) {
        if (preloadInfo.hasMtmvPartitionView() || !preloadInfo.shouldPreloadLatestSnapshot()
                || candidateMtmvPctTables.isEmpty()) {
            return;
        }
        ExternalTable table = preloadInfo.getTable();
        if (!(table instanceof PluginDrivenExternalTable)
                || !((PluginDrivenExternalTable) table).supportsConnectorPartitionPruning()
                || !candidateMtmvPctTables.contains(new BaseTableInfo(table))) {
            return;
        }
        if (preloadInfo.hasScanPartitionView()) {
            preloadInfo.setMtmvPartitionView(preloadInfo.getScanPartitionView());
            return;
        }
        // Pin the statement's latest generation BEFORE materializing. Without this, getNameToPartitionItemsForScan
        // materializes an unrecorded latest snapshot, binding later pins another one, and the warmed view is then
        // served for the bound pin - so MV compensation and the scan would describe two different generations.
        loadSnapshots(table, Optional.empty(), Optional.empty());
        preloadInfo.setMtmvPartitionView(
                ((PluginDrivenExternalTable) table).getNameToPartitionItemsForScan(getSnapshot(table)));
    }

    /**
     * Materializes one table's deferred scan partition view and records it on its preload entry. No-op when the
     * view is already materialized, when no latest reference is initially unfiltered, or when the connector
     * does not support deferred partition pruning: a filtered relation must let connector pruning avoid the
     * full view instead of eagerly enumerating it.
     */
    public void preloadDeferredScanPartitionView(ExternalTablePreloadInfo preloadInfo) {
        if (preloadInfo.hasScanPartitionView() || !preloadInfo.shouldPreloadLatestSnapshot()
                || !preloadInfo.shouldPreloadUnfilteredScanPartitionView()) {
            return;
        }
        ExternalTable table = preloadInfo.getTable();
        if (!(table instanceof PluginDrivenExternalTable)
                || !((PluginDrivenExternalTable) table).supportsConnectorPartitionPruning()) {
            return;
        }
        preloadInfo.setScanPartitionView(
                ((PluginDrivenExternalTable) table).getNameToPartitionItemsForScan(getSnapshot(table)));
    }

    /**
     * Resolves the scan-path partition view of ONE table reference for every consumer in this statement, from a
     * single generation.
     *
     * <p>WHY one generation: the MV partition compensator decides which base partitions a rewritten query still
     * has to read from the base table BY NAME - the compensation union branch is restricted to exactly the
     * recorded names - while the physical scan reads the partitions of its own, later, enumeration. Two
     * generations mean a partition added between them is read by neither branch, and its rows silently
     * disappear from a rewritten query. The first caller therefore materializes the view, every later caller in
     * the same statement reuses it, and the compensation decision and the data read describe the same partition
     * set. The pre-lock warmup ({@link #preloadDeferredScanPartitionViewsBeforeLock}) normally wins that race,
     * so the enumeration also stays outside the planner's lock window whenever that step ran.</p>
     *
     * <p>A reference carrying a version selector is NOT served from the record, and is not recorded: the record
     * is per table and the warmup materializes the LATEST generation only, so reusing it for e.g.
     * {@code @branch} would describe a partition set that reference never reads.</p>
     *
     * @param table       the external table the reference belongs to
     * @param tableSnapshot the reference's FOR VERSION/TIME AS OF selector (if any)
     * @param scanParams    the reference's {@code @branch}/{@code @tag} selector (if any)
     * @param enumeration   how to materialize the view when no recorded one applies; invoked at most once per
     *                      recorded table
     * @return the view; an {@link Optional#empty()} result means the connector view is UNAVAILABLE, which every
     *         caller must read as "read every partition", never as "read none"
     */
    public Optional<Map<String, PartitionItem>> resolveScanPartitionView(ExternalTable table,
            Optional<TableSnapshot> tableSnapshot, Optional<TableScanParams> scanParams,
            Supplier<Optional<Map<String, PartitionItem>>> enumeration) {
        if (tableSnapshot.isPresent() || scanParams.isPresent()) {
            return enumeration.get();
        }
        // The entry is created on demand rather than required to pre-exist: this is the first phase that runs
        // after the preload pass (which is done with the map by then, candidates and bookkeeping alike), so
        // recording here can neither pull the table into a preload nor mutate a finished result.
        ExternalTablePreloadInfo preloadInfo = externalTablePreloadInfos.computeIfAbsent(table.getId(),
                id -> new ExternalTablePreloadInfo(table));
        if (!preloadInfo.hasScanPartitionView()) {
            preloadInfo.setScanPartitionView(enumeration.get());
        }
        return preloadInfo.getScanPartitionView();
    }

    public int getExternalTablePreloadCandidateCount() {
        return externalTablePreloadInfos.size();
    }

    public void registerQueryTableFunction(Properties properties) {
        queryTableFunctions.add(properties);
    }

    /** Resolve query() after collecting all relations, including insert targets and tables in later join inputs. */
    public void preloadQueryTableFunctionsBeforeLock() {
        if (queryTableFunctions.isEmpty() || !needLockTables || !hasAnyPlanReadLockTable()) {
            return;
        }
        // JDBC prepares the remote SQL to discover its columns. Warm its statement-scoped schema through
        // the normal privilege-checked path so a slow prepare cannot block partition writers during binding.
        for (Properties properties : queryTableFunctions) {
            new Query(properties).getTable();
        }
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

    public boolean isJoinReorderDisabledByStats() {
        return joinReorderDisabledByStats;
    }

    public void markJoinReorderDisabledByStats() {
        joinReorderDisabledByStats = true;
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

    public MTMVCache getQueryLocalMtmvCache(long mtmvId, boolean guarded, long generation) {
        Pair<Long, MTMVCache> entry = queryLocalMtmvCaches.get(Pair.of(mtmvId, guarded));
        return entry != null && entry.first == generation ? entry.second : null;
    }

    public void putQueryLocalMtmvCache(long mtmvId, boolean guarded, long generation, MTMVCache cache) {
        queryLocalMtmvCaches.put(Pair.of(mtmvId, guarded), Pair.of(generation, cache));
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

    public boolean isQueryStatsRecorded() {
        return queryStatsRecorded;
    }

    public void markQueryStatsRecorded() {
        queryStatsRecorded = true;
    }

    public Optional<Map<TableIf, Set<Expression>>> getMvRefreshPredicates() {
        return mvRefreshPredicates;
    }

    public void setMvRefreshPredicates(
            Map<TableIf, Set<Expression>> mvRefreshPredicates) {
        this.mvRefreshPredicates = Optional.of(mvRefreshPredicates);
    }

    /**
     * Set the RAW data-file paths a distributed rewrite group must scope its scan to (post-flip neutral
     * path, consumed by {@link org.apache.doris.datasource.scan.PluginDrivenScanNode}).
     */
    public void setRewriteSourceFilePaths(List<String> paths) {
        this.rewriteSourceFilePaths = paths;
    }

    /**
     * Get the per-group rewrite scan scope. NON-consuming (unlike the legacy iceberg getAndClear): the pin is
     * applied at several scan-side handle-consumption points within one statement and must read the same scope
     * each time (mirrors the non-consuming MVCC snapshot pin); the per-group StatementContext is single-use, so
     * there is no stale-reuse risk. Returns {@code null} when no scope is set (full-table scan).
     */
    public List<String> getRewriteSourceFilePaths() {
        return this.rewriteSourceFilePaths;
    }

    /**
     * Set the shared connector transaction a distributed rewrite group's sink must bind onto its session.
     */
    public void setRewriteSharedTransaction(ConnectorTransaction transaction) {
        this.rewriteSharedTransaction = transaction;
    }

    /**
     * Get the shared connector transaction for the current rewrite group (null outside a distributed rewrite).
     */
    public ConnectorTransaction getRewriteSharedTransaction() {
        return this.rewriteSharedTransaction;
    }

    public boolean hasNestedColumns() {
        return hasNestedColumns;
    }

    public void setHasNestedColumns(boolean hasNestedColumns) {
        this.hasNestedColumns = hasNestedColumns;
    }

    public void addToMustLineCTEs(CTEId cteId) {
        mustInlineCTE.add(cteId);
    }

    public Set<CTEId> getMustInlineCTEs() {
        return mustInlineCTE;
    }

    public void addIvmGeneratedCteId(CTEId cteId) {
        ivmGeneratedCteIds.add(cteId);
    }

    public Set<CTEId> getIvmGeneratedCteIds() {
        return ivmGeneratedCteIds;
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

    public boolean isDelete() {
        return isDelete;
    }

    public void setIsDelete(boolean del) {
        isDelete = del;
    }

    private record ExternalViewLookup(long catalogId, String user, String queryId, String dbName, String name) {
    }
}
