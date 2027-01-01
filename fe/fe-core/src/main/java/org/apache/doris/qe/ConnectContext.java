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

package org.apache.doris.qe;

import org.apache.doris.analysis.BoolLiteral;
import org.apache.doris.analysis.DateLiteral;
import org.apache.doris.analysis.DecimalLiteral;
import org.apache.doris.analysis.FloatLiteral;
import org.apache.doris.analysis.IntLiteral;
import org.apache.doris.analysis.LargeIntLiteral;
import org.apache.doris.analysis.LiteralExpr;
import org.apache.doris.analysis.NullLiteral;
import org.apache.doris.analysis.RedirectStatus;
import org.apache.doris.analysis.ResourceTypeEnum;
import org.apache.doris.analysis.StringLiteral;
import org.apache.doris.analysis.TimeStampNsLiteral;
import org.apache.doris.analysis.UserIdentity;
import org.apache.doris.analysis.VariableExpr;
import org.apache.doris.authentication.Principal;
import org.apache.doris.catalog.Database;
import org.apache.doris.catalog.DatabaseIf;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.FunctionRegistry;
import org.apache.doris.catalog.Type;
import org.apache.doris.cloud.qe.ComputeGroupException;
import org.apache.doris.cloud.system.CloudSystemInfoService;
import org.apache.doris.cluster.ClusterNamespace;
import org.apache.doris.common.Config;
import org.apache.doris.common.DdlException;
import org.apache.doris.common.ErrorCode;
import org.apache.doris.common.FeConstants;
import org.apache.doris.common.Pair;
import org.apache.doris.common.Status;
import org.apache.doris.common.UserException;
import org.apache.doris.common.util.DebugUtil;
import org.apache.doris.common.util.TimeUtils;
import org.apache.doris.common.util.Util;
import org.apache.doris.datasource.CatalogIf;
import org.apache.doris.datasource.InternalCatalog;
import org.apache.doris.datasource.SessionContext;
import org.apache.doris.mysql.DummyMysqlChannel;
import org.apache.doris.mysql.MysqlCapability;
import org.apache.doris.mysql.MysqlChannel;
import org.apache.doris.mysql.MysqlCommand;
import org.apache.doris.mysql.MysqlHandshakePacket;
import org.apache.doris.mysql.MysqlSslContext;
import org.apache.doris.mysql.ProxyMysqlChannel;
import org.apache.doris.mysql.privilege.Auth;
import org.apache.doris.mysql.privilege.PrivPredicate;
import org.apache.doris.nereids.StatementContext;
import org.apache.doris.nereids.stats.StatsErrorEstimator;
import org.apache.doris.nereids.trees.expressions.literal.Literal;
import org.apache.doris.nereids.util.MoreFieldsThread;
import org.apache.doris.plsql.Exec;
import org.apache.doris.plsql.executor.PlSqlOperation;
import org.apache.doris.plugin.AuditEvent.AuditEventBuilder;
import org.apache.doris.resource.BackendSelection;
import org.apache.doris.resource.BackendSelectionManager;
import org.apache.doris.resource.BackendSelectionProfile;
import org.apache.doris.resource.Tag;
import org.apache.doris.resource.computegroup.ComputeGroup;
import org.apache.doris.resource.computegroup.ComputeGroupMgr;
import org.apache.doris.service.arrowflight.results.FlightSqlChannel;
import org.apache.doris.service.arrowflight.results.FlightSqlEndpointsLocation;
import org.apache.doris.statistics.ColumnStatistic;
import org.apache.doris.statistics.Histogram;
import org.apache.doris.system.Backend;
import org.apache.doris.task.LoadTaskInfo;
import org.apache.doris.thrift.TResultSinkType;
import org.apache.doris.thrift.TStatusCode;
import org.apache.doris.thrift.TUniqueId;
import org.apache.doris.transaction.TransactionEntry;
import org.apache.doris.transaction.TransactionStatus;

import com.google.common.base.Strings;
import com.google.common.base.Suppliers;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import lombok.Getter;
import lombok.Setter;
import org.apache.arrow.vector.types.pojo.Schema;
import org.apache.commons.lang3.StringUtils;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.json.JSONObject;
import org.xnio.StreamConnection;

import java.io.IOException;
import java.math.BigInteger;
import java.nio.ByteBuffer;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;
import javax.annotation.Nullable;


// When one client connect in, we create a connect context for it.
// We store session information here. Meanwhile ConnectScheduler all
// connect with its connection id.
// Use `volatile` to make the reference change atomic.
public class ConnectContext {
    private static final Logger LOG = LogManager.getLogger(ConnectContext.class);

    private static final String SSL_PROTOCOL = "TLS";
    private static final int INITIAL_PREPARED_STMT_ID = Integer.MIN_VALUE;

    public enum ConnectType {
        MYSQL,
        ARROW_FLIGHT_SQL
    }

    protected volatile ConnectType connectType;
    // set this id before analyze
    protected volatile long stmtId;
    protected volatile long forwardedStmtId;

    // set for http_stream
    protected volatile TUniqueId loadId;
    protected volatile long backendId;
    // range [Integer.MIN_VALUE, Integer.MAX_VALUE]
    protected int preparedStmtId = INITIAL_PREPARED_STMT_ID;
    protected volatile LoadTaskInfo streamLoadInfo;

    protected volatile TUniqueId queryId = null;
    // only be active one time. tell Coordinator to regenerate instance ids for certain query(when retry).
    protected volatile TUniqueId needRegenerateInstanceId = null;
    protected volatile AtomicInteger instanceIdGenerator = new AtomicInteger();
    protected volatile String traceId;
    protected volatile TUniqueId lastQueryId = null;
    // id for this connection
    protected volatile int connectionId;
    // Timestamp when the connection is make
    protected volatile long loginTime;
    // for arrow flight
    protected volatile String peerIdentity;
    private final Map<String, PreparedQuery> preparedQuerys = new HashMap<>();
    private static final long MAX_FLIGHT_PARAMETER_BYTES = 16L * 1024 * 1024;
    private long flightParameterBytes;
    private boolean flightPreparedQueriesClosed;

    private static class PreparedQuery {
        private final String sql;
        private String catalog;
        private String database;
        private Schema schema;
        private int parameterCount;
        private List<Literal> parameters;
        private long bindingVersion;
        private long parameterBytes;

        private PreparedQuery(String sql, String catalog, String database, Schema schema) {
            this.sql = sql;
            this.catalog = catalog;
            this.database = database;
            this.schema = schema;
        }
    }

    private String runningQuery;
    private final List<FlightSqlEndpointsLocation> flightSqlEndpointsLocations = Lists.newArrayList();
    private boolean returnResultFromLocal = true;
    // mysql net
    protected volatile MysqlChannel mysqlChannel;
    // state
    protected volatile QueryState state;
    protected volatile long returnRows;
    // the protocol capability which server say it can support
    protected volatile MysqlCapability serverCapability;
    // the protocol capability after server and client negotiate
    protected volatile MysqlCapability capability;
    // Indicate if this client is killed.
    protected volatile boolean isKilled;
    // Db
    protected volatile String currentDb = "";
    // Only the analyzing thread may consult its view's metadata using its catalog session.
    private final ThreadLocal<Pair<String, Supplier<String>>> viewNamespace = new ThreadLocal<>();
    protected volatile long currentDbId = -1;
    // Transaction
    protected volatile TransactionEntry txnEntry = null;
    // used for ShowSqlAction which don't allow a user account
    protected volatile boolean noAuth = false;
    // LDAP authenticated but the Doris account does not exist,
    // set the flag, and the user login Doris as Temporary user.
    protected volatile boolean isTempUser = false;
    // username@host combination for the Doris account
    // that the server used to authenticate the current client.
    // In other word, currentUserIdentity is the entry that matched in Doris auth table.
    // This account determines user's access privileges.
    protected volatile UserIdentity currentUserIdentity;
    // Authenticated external principal captured during the login flow.
    protected volatile Principal authenticatedPrincipal;
    // Roles granted during authentication and bound to the current session.
    protected volatile Set<String> authenticatedRoles = Collections.emptySet();
    // Variables belong to this session.
    protected volatile SessionVariable sessionVariable;
    // Store user variable in this connection
    private Map<String, LiteralExpr> userVars = new HashMap<>();
    // Connection attributes provided by the MySQL client during handshake.
    private Map<String, String> connectAttributes = new HashMap<>();
    // Scheduler this connection belongs to
    protected volatile ConnectScheduler connectScheduler;
    // Executor
    protected volatile StmtExecutor executor;
    // Command this connection is processing.
    protected volatile MysqlCommand command;
    // Timestamp in millisecond last command starts at
    protected volatile long startTime;
    // Timestamp with nanosecond precision when the current command starts.
    protected volatile Instant startTimeInstant = Instant.now();
    // Cache thread info for this connection.
    protected volatile ThreadInfo threadInfo;

    // Catalog: put catalog here is convenient for unit test,
    // because catalog is singleton, hard to mock
    protected Env env;
    protected String defaultCatalog = InternalCatalog.INTERNAL_CATALOG_NAME;
    protected boolean isSend;

    // record last used database of every catalog
    private final Map<String, String> lastDBOfCatalog = Maps.newConcurrentMap();

    protected AuditEventBuilder auditEventBuilder = new AuditEventBuilder();

    protected String remoteIP;

    // This is used to statistic the current query details.
    // This property will only be set when the query starts to execute.
    // So in the query planning stage, do not use any value in this attribute.
    protected QueryDetail queryDetail = null;

    // cloud cluster name
    protected volatile String cloudCluster = null;
    // The compute group selected for the statement currently being executed. Unlike cloudCluster,
    // this value is query-scoped and remains available after a per-query SET_VAR is reverted.
    protected volatile String effectiveCloudCluster = null;

    // If set to true, the nondeterministic function will not be rewrote to constant.
    private boolean notEvalNondeterministicFunction = false;
    // The compute group tag is used to limit the node resources that the user can use for query.
    // The default is empty, that is, unlimited.
    // This property is obtained from UserProperty when the client connection is created.
    // Only when the connection is created again, the new resource tags will be retrieved from the UserProperty
    private ComputeGroup computeGroup = null;

    private PlSqlOperation plSqlOperation = null;

    private String sqlHash;

    private JSONObject minidump = null;

    // The FE ip current connected
    private String currentConnectedFEIp = "";
    private transient String connectingFeLocalResourceGroup = "";

    private InsertResult insertResult;

    private SessionContext sessionContext = SessionContext.empty();


    // This context is used for SSL connection between server and mysql client.
    private final MysqlSslContext mysqlSslContext = new MysqlSslContext(SSL_PROTOCOL);

    private StatsErrorEstimator statsErrorEstimator;

    private List<Map<String, String>> resultAttachedInfo = Lists.newArrayList();

    private String workloadGroupName = "";
    private boolean isGroupCommit;
    private BackendSelection.SelectionHint queryBackendSelectionDecision;
    private BackendSelection.SelectionHint loadBackendSelectionDecision;
    // A replayed async load owns this hint independently of the statement lifecycle. The
    // statement-level decision is reset by setStartTime(), but the persisted load intent must
    // remain available while the load planner is being rebuilt.
    private BackendSelection.SelectionHint loadBackendSelectionHint;
    private final BackendSelectionProfile backendSelectionProfile = new BackendSelectionProfile();

    private TResultSinkType resultSinkType = TResultSinkType.MYSQL_PROTOCOL;

    private Map<String, Set<String>> dbToTempTableNamesMap = new HashMap<>();

    // unique session id in the doris cluster
    private String sessionId;

    // internal call like `insert overwrite` need skipAuth
    // For example, `insert overwrite` only requires load permission,
    // but the internal implementation will call the logic of `AlterTable`.
    // In this case, `skipAuth` needs to be set to `true` to skip the permission check of `AlterTable`
    private boolean skipAuth = false;
    private Exec exec;
    private boolean runProcedure = false;

    // isProxy used for forward request from other FE and used in one thread
    // it's default thread-safe
    private boolean isProxy = false;
    private boolean preparedAuditByReceiver;

    @Getter
    @Setter
    private ByteBuffer prepareExecuteBuffer;

    // Snapshot of cached types omitted by the current COM_STMT_EXECUTE packet.
    @Getter
    @Setter
    private int[] prepareExecuteTypeCodes;

    // Whether the current COM_STMT_EXECUTE requested a server-side read-only cursor.
    private boolean cursorFetchRequested;
    @Getter
    @Setter
    private boolean emptyCursorSupported = true;
    private boolean mysqlResultHasRows;
    @Getter
    private PreparedStatementContext executingPreparedStatement;

    private MysqlHandshakePacket mysqlHandshakePacket;

    // Set only by client authentication. Internal jobs construct unrestricted execution contexts.
    private boolean passwordResetRequired;

    public boolean isPasswordResetRequired() {
        return passwordResetRequired;
    }

    public void setPasswordResetRequired(boolean passwordResetRequired) {
        this.passwordResetRequired = passwordResetRequired;
    }

    public void setUserQueryTimeout(int queryTimeout) {
        if (queryTimeout > 0) {
            sessionVariable.setQueryTimeoutS(queryTimeout);
        }
    }

    public void setUserInsertTimeout(int insertTimeout) {
        if (insertTimeout > 0) {
            sessionVariable.setInsertTimeoutS(insertTimeout);
        }
    }

    private StatementContext statementContext;
    // internal flag to expose Iceberg rowid metadata during analysis/planning.
    // When set to a valid table ID (>= 0), only that specific table's getFullSchema()
    // will include __DORIS_ICEBERG_ROWID_COL__. This prevents ambiguity in MERGE INTO
    // when the source table is also an Iceberg table.
    private long icebergRowIdTargetTableId = -1;

    // new planner
    private Map<String, PreparedStatementContext> preparedStatementContextMap = Maps.newHashMap();

    private Map<String, ColumnStatistic> totalColumnStatisticMap = new HashMap<>();

    public Map<String, ColumnStatistic> getTotalColumnStatisticMap() {
        return totalColumnStatisticMap;
    }

    public void setTotalColumnStatisticMap(Map<String, ColumnStatistic> totalColumnStatisticMap) {
        this.totalColumnStatisticMap = totalColumnStatisticMap;
    }

    private Map<String, Histogram> totalHistogramMap = new HashMap<>();

    public Map<String, Histogram> getTotalHistogramMap() {
        return totalHistogramMap;
    }

    public void setTotalHistogramMap(Map<String, Histogram> totalHistogramMap) {
        this.totalHistogramMap = totalHistogramMap;
    }

    public SessionContext getSessionContext() {
        return sessionContext;
    }

    public void setSessionContext(SessionContext sessionContext) {
        this.sessionContext = sessionContext == null ? SessionContext.empty() : sessionContext;
    }

    public MysqlSslContext getMysqlSslContext() {
        return mysqlSslContext;
    }

    public TResultSinkType getResultSinkType() {
        return resultSinkType;
    }

    public void setOrUpdateInsertResult(long txnId, String label, String db, String tbl,
            TransactionStatus txnStatus, long loadedRows, int filteredRows) {
        if (isTxnModel() && insertResult != null) {
            insertResult.updateResult(txnStatus, loadedRows, filteredRows);
        } else {
            insertResult = new InsertResult(txnId, label, db, Util.getTempTableDisplayName(tbl),
                txnStatus, loadedRows, filteredRows);
        }
    }

    public InsertResult getInsertResult() {
        return insertResult;
    }

    public static ConnectContext get() {
        return MoreFieldsThread.getConnectContext();
    }

    public static void remove() {
        MoreFieldsThread.removeConnectContext();
    }

    public void setIsSend(boolean isSend) {
        this.isSend = isSend;
    }

    public boolean isSend() {
        return this.isSend;
    }

    public void addLastDBOfCatalog(String catalog, String db) {
        lastDBOfCatalog.put(catalog, db);
    }

    public String getLastDBOfCatalog(String catalog) {
        return lastDBOfCatalog.get(catalog);
    }

    public String removeLastDBOfCatalog(String catalog) {
        return lastDBOfCatalog.get(catalog);
    }

    // Used by COM_RESET_CONNECTION
    public void clearLastDBOfCatalog() {
        lastDBOfCatalog.clear();
    }

    public void resetConnection() throws UserException {
        closeTxnForConnectionReset();
        if (!dbToTempTableNamesMap.isEmpty()) {
            cleanupTemporaryTables(true);
            dbToTempTableNamesMap.clear();
        }
        resetSessionVariable();
        userVars = new HashMap<>();
        clearPreparedQueries();
        preparedStatementContextMap.clear();
        runningQuery = null;
        queryId = null;
        lastQueryId = null;
        setTraceId(null);
        insertResult = null;
        command = MysqlCommand.COM_SLEEP;
        returnRows = 0;
    }

    private void resetSessionVariable() {
        sessionVariable = VariableMgr.newSessionVariable();
        applyUserSessionVariableDefaults();
        if (Config.use_fuzzy_session_variable) {
            sessionVariable.initFuzzyModeVariables();
        }
    }

    private void applyUserSessionVariableDefaults() {
        String qualifiedUser = getQualifiedUser();
        if (Strings.isNullOrEmpty(qualifiedUser)) {
            return;
        }
        Env currentEnv = env == null ? Env.getCurrentEnv() : env;
        Auth auth = currentEnv == null ? null : currentEnv.getAuth();
        if (auth == null) {
            return;
        }
        setUserQueryTimeout(auth.getQueryTimeout(qualifiedUser));
        setUserInsertTimeout(auth.getInsertTimeout(qualifiedUser));
    }

    public void setNotEvalNondeterministicFunction(boolean notEvalNondeterministicFunction) {
        this.notEvalNondeterministicFunction = notEvalNondeterministicFunction;
    }

    public boolean notEvalNondeterministicFunction() {
        return notEvalNondeterministicFunction;
    }

    public ConnectType getConnectType() {
        return connectType;
    }

    public void init() {
        state = new QueryState();
        returnRows = 0;
        isKilled = false;
        resetSessionVariable();
        userVars = new HashMap<>();
        command = MysqlCommand.COM_SLEEP;

        sessionId = UUID.randomUUID().toString();
        if (!FeConstants.runningUnitTest) {
            Env.getCurrentEnv().registerSessionInfo(sessionId);
        }
    }

    public ConnectContext() {
        this((StreamConnection) null);
    }

    public ConnectContext(StreamConnection connection) {
        this(connection, false);
    }

    public ConnectContext(StreamConnection connection, boolean isProxy, String sessionId) {
        this(connection, isProxy);
        // used for binding new created temporary table with its original session
        this.sessionId = sessionId;
    }

    public ConnectContext(StreamConnection connection, boolean isProxy) {
        connectType = ConnectType.MYSQL;
        serverCapability = MysqlCapability.DEFAULT_CAPABILITY;
        if (connection != null) {
            mysqlChannel = new MysqlChannel(connection, this);
        } else if (isProxy) {
            mysqlChannel = new ProxyMysqlChannel();
            this.isProxy = isProxy;
        } else {
            mysqlChannel = new DummyMysqlChannel();
        }
        init();
    }

    public ConnectContext cloneContext() {
        ConnectContext context = new ConnectContext();
        context.mysqlChannel = mysqlChannel;
        context.setSessionVariable(VariableMgr.cloneSessionVariable(sessionVariable)); // deep copy
        context.setEnv(env);
        context.setDatabase(currentDb);
        context.setCurrentUserIdentity(currentUserIdentity);
        // Procedure statements must retain grants supplied by the login role mapping.
        context.setAuthenticatedRoles(authenticatedRoles);
        context.setProcedureExec(exec);
        context.setConnectAttributes(connectAttributes);
        return context;
    }

    /**
     * Isolate a read-only internal query from the client protocol and statement state while
     * retaining the caller's session identity, name resolution and variable values.
     * The caller still owns the session and its cleanup.
     */
    public ConnectContext createInternalQueryContext() {
        return new ConnectContext(this);
    }

    private ConnectContext(ConnectContext parent) {
        connectType = ConnectType.MYSQL;
        mysqlChannel = new DummyMysqlChannel();
        command = MysqlCommand.COM_QUERY;
        state = new QueryState();
        sessionVariable = VariableMgr.cloneSessionVariable(parent.sessionVariable);
        userVars.putAll(parent.userVars);
        env = parent.env;
        currentUserIdentity = parent.currentUserIdentity;
        authenticatedPrincipal = parent.authenticatedPrincipal;
        authenticatedRoles = parent.authenticatedRoles;
        sessionContext = parent.sessionContext;
        isTempUser = parent.isTempUser;
        remoteIP = parent.remoteIP;
        connectionId = parent.connectionId;
        startTime = parent.startTime;
        startTimeInstant = parent.startTimeInstant;
        lastQueryId = parent.lastQueryId;
        computeGroup = parent.computeGroup;
        cloudCluster = parent.cloudCluster;
        defaultCatalog = parent.defaultCatalog;
        currentDb = parent.currentDb;
        currentDbId = parent.currentDbId;
        // Borrow the caller's temporary-table namespace without registering a new session.
        sessionId = parent.sessionId;
    }

    public Map<String, String> getConnectAttributes() {
        return connectAttributes;
    }

    public void setConnectAttributes(Map<String, String> connectAttributes) {
        if (connectAttributes == null || connectAttributes.isEmpty()) {
            this.connectAttributes = new HashMap<>();
            return;
        }
        this.connectAttributes = new HashMap<>(connectAttributes);
    }

    public boolean isCursorFetchRequested() {
        return cursorFetchRequested;
    }

    public void setCursorFetchRequested(boolean cursorFetchRequested) {
        this.cursorFetchRequested = cursorFetchRequested;
    }

    public void beginPreparedExecute(PreparedStatementContext prepared) {
        executingPreparedStatement = prepared;
        prepared.setEmptyCursorOpen(false);
    }

    public boolean hasMysqlResultRows() {
        return mysqlResultHasRows;
    }

    public void recordMysqlResultRow() {
        mysqlResultHasRows = true;
    }

    public void resetMysqlResult() {
        mysqlResultHasRows = false;
        getMysqlChannel().reset();
    }

    public boolean isTxnModel() {
        return txnEntry != null && txnEntry.isTxnModel();
    }

    public boolean isInsertValuesTxnIniting() {
        return txnEntry != null && txnEntry.isInsertValuesTxnIniting();
    }

    public void addPreparedStatementContext(String stmtName, PreparedStatementContext ctx) throws UserException {
        if (!sessionVariable.enableServeSidePreparedStatement) {
            throw new UserException("Failed to do prepared command, server side prepared statement is disabled");
        }
        if (this.preparedStatementContextMap.size() > sessionVariable.maxPreparedStmtCount) {
            throw new UserException("Failed to create a server prepared statement"
                    + " possibly because there are too many active prepared statements on server already."
                    + "set max_prepared_stmt_count with larger number than " + sessionVariable.maxPreparedStmtCount);
        }
        this.preparedStatementContextMap.put(stmtName, ctx);
        incPreparedStmtId();
    }

    public void removePrepareStmt(String stmtName) {
        this.preparedStatementContextMap.remove(stmtName);
    }

    public PreparedStatementContext getPreparedStementContext(String stmtName) {
        return this.preparedStatementContextMap.get(stmtName);
    }

    public void closeTxn() {
        if (isTxnModel()) {
            try {
                txnEntry.abortTransaction();
            } catch (Exception e) {
                LOG.error("db: {}, txnId: {}, rollback error.", currentDb,
                        txnEntry.getTransactionId(), e);
            }
            txnEntry = null;
        }
    }

    private void closeTxnForConnectionReset() throws DdlException {
        if (isTxnModel()) {
            try {
                txnEntry.abortTransaction();
            } catch (Exception e) {
                throw new DdlException(String.format("rollback transaction failed, db: %s, txnId: %s",
                        currentDb, txnEntry.getTransactionId()), e);
            }
            txnEntry = null;
        }
    }

    public long getStmtId() {
        return stmtId;
    }

    public long getPreparedStmtId() {
        return preparedStmtId;
    }

    public void incPreparedStmtId() {
        ++preparedStmtId;
    }

    public long getBackendId() {
        return backendId;
    }

    public void setBackendId(long backendId) {
        this.backendId = backendId;
    }

    public TUniqueId getLoadId() {
        return loadId;
    }

    public void setLoadId(TUniqueId loadId) {
        this.loadId = loadId;
    }

    public void setStreamLoadInfo(LoadTaskInfo streamLoadInfo) {
        this.streamLoadInfo = streamLoadInfo;
    }

    public LoadTaskInfo getStreamLoadInfo() {
        return streamLoadInfo;
    }

    public void setStmtId(long stmtId) {
        this.stmtId = stmtId;
    }

    public long getForwardedStmtId() {
        return forwardedStmtId;
    }

    public void setForwardedStmtId(long forwardedStmtId) {
        this.forwardedStmtId = forwardedStmtId;
    }

    public String getRemoteIP() {
        return remoteIP;
    }

    public void setRemoteIP(String remoteIP) {
        this.remoteIP = remoteIP;
    }

    public void setQueryDetail(QueryDetail queryDetail) {
        this.queryDetail = queryDetail;
    }

    public QueryDetail getQueryDetail() {
        return queryDetail;
    }

    public AuditEventBuilder getAuditEventBuilder() {
        return auditEventBuilder;
    }

    public void setThreadLocalInfo() {
        MoreFieldsThread.setConnectContext(this);
    }

    public long getCurrentDbId() {
        if (viewNamespace.get() == null) {
            return currentDbId;
        }
        String database = getDatabase();
        if (database.isEmpty()) {
            return -1L;
        }
        Optional<DatabaseIf> resolved = getCurrentCatalog().getDb(database);
        return resolved.map(DatabaseIf::getId).orElse(-1L);
    }

    public TransactionEntry getTxnEntry() {
        return txnEntry;
    }

    public void setTxnEntry(TransactionEntry txnEntry) {
        this.txnEntry = txnEntry;
    }

    public void setEnv(Env env) {
        this.env = env;
        defaultCatalog = env.getInternalCatalog().getName();
    }

    public void setUserVar(String name, LiteralExpr value) {
        userVars.put(name.toLowerCase(), value);
    }

    public @Nullable Literal getLiteralForUserVar(String varName) {
        varName = varName.toLowerCase();
        if (userVars.containsKey(varName)) {
            LiteralExpr literalExpr = userVars.get(varName);
            if (literalExpr instanceof BoolLiteral) {
                return Literal.of(((BoolLiteral) literalExpr).getValue());
            } else if (literalExpr instanceof IntLiteral || literalExpr instanceof LargeIntLiteral) {
                // the value in the IntLiteral should be int, but now is long in old planner literalExpr
                // so type coercion to generate right new planner int Literal
                switch (literalExpr.getType().getPrimitiveType()) {
                    case LARGEINT:
                        return Literal.of(new BigInteger(literalExpr.getStringValue()));
                    case BIGINT:
                        return Literal.of(((IntLiteral) literalExpr).getValue());
                    case INT:
                        return Literal.of((int) ((IntLiteral) literalExpr).getValue());
                    case SMALLINT:
                        return Literal.of((short) ((IntLiteral) literalExpr).getValue());
                    case TINYINT:
                        return Literal.of((byte) ((IntLiteral) literalExpr).getValue());
                    default:
                        return Literal.of((int) ((IntLiteral) literalExpr).getValue());
                }
            } else if (literalExpr instanceof FloatLiteral) {
                return Literal.of(((FloatLiteral) literalExpr).getValue());
            } else if (literalExpr instanceof DecimalLiteral) {
                return Literal.of(((DecimalLiteral) literalExpr).getValue());
            } else if (literalExpr instanceof DateLiteral) {
                return Literal.fromLegacyLiteral(literalExpr, literalExpr.getType());
            } else if (literalExpr instanceof StringLiteral) {
                return Literal.of(((StringLiteral) literalExpr).getValue());
            } else if (literalExpr instanceof NullLiteral) {
                return Literal.of(null);
            } else if (literalExpr instanceof TimeStampNsLiteral) {
                return Literal.fromLegacyLiteral(literalExpr, literalExpr.getType());
            } else {
                return Literal.of(literalExpr.getStringValue());
            }
        } else {
            // If there are no such user defined var, just return the NULL value.
            return Literal.of(null);
        }
    }

    // Get variable value through variable name, used to satisfy statement like `SELECT @@comment_version`
    public void fillValueForUserDefinedVar(VariableExpr desc) {
        String varName = desc.getName().toLowerCase();
        if (userVars.containsKey(varName)) {
            LiteralExpr literalExpr = userVars.get(varName);
            desc.setType(literalExpr.getType());
            if (literalExpr instanceof BoolLiteral) {
                desc.setBoolValue(((BoolLiteral) literalExpr).getValue());
            } else if (literalExpr instanceof IntLiteral) {
                desc.setIntValue(((IntLiteral) literalExpr).getValue());
            } else if (literalExpr instanceof FloatLiteral) {
                desc.setFloatValue(((FloatLiteral) literalExpr).getValue());
            } else if (literalExpr instanceof DecimalLiteral) {
                desc.setDecimalValue(((DecimalLiteral) literalExpr).getValue());
            } else if (literalExpr instanceof StringLiteral) {
                desc.setStringValue(((StringLiteral) literalExpr).getValue());
            } else if (literalExpr instanceof NullLiteral) {
                desc.setType(Type.NULL);
                desc.setIsNull();
            } else {
                desc.setType(Type.VARCHAR);
                desc.setStringValue(literalExpr.getStringValue());
            }
        } else {
            // If there are no such user defined var, just fill the NULL value.
            desc.setType(Type.NULL);
            desc.setIsNull();
        }
    }

    public Env getEnv() {
        return env;
    }

    public boolean getNoAuth() {
        return noAuth;
    }

    public void setNoAuth(boolean noAuth) {
        this.noAuth = noAuth;
    }

    public String getQualifiedUser() {
        return currentUserIdentity == null ? null : currentUserIdentity.getQualifiedUser();
    }

    public boolean getIsTempUser() {
        return isTempUser;
    }

    public void setIsTempUser(boolean isTempUser) {
        this.isTempUser = isTempUser;
    }

    public UserIdentity getCurrentUserIdentity() {
        return currentUserIdentity;
    }

    public Principal getAuthenticatedPrincipal() {
        return authenticatedPrincipal;
    }

    public void setAuthenticatedPrincipal(Principal authenticatedPrincipal) {
        this.authenticatedPrincipal = authenticatedPrincipal;
    }

    public Set<String> getAuthenticatedRoles() {
        return authenticatedRoles;
    }

    public void setAuthenticatedRoles(Set<String> authenticatedRoles) {
        if (authenticatedRoles.isEmpty()) {
            this.authenticatedRoles = Collections.emptySet();
            return;
        }
        this.authenticatedRoles = Collections.unmodifiableSet(new HashSet<>(authenticatedRoles));
    }

    // used for select user(), select session_user();
    // return string similar with user@127.0.0.1
    public String getUserWithLoginRemoteIpString() {
        return UserIdentity.createAnalyzedUserIdentWithIp(getQualifiedUser(), remoteIP).toString();
    }

    public void setCurrentUserIdentity(UserIdentity currentUserIdentity) {
        this.currentUserIdentity = currentUserIdentity;
    }

    public SessionVariable getSessionVariable() {
        return sessionVariable;
    }

    public void setSessionVariable(SessionVariable sessionVariable) {
        this.sessionVariable = sessionVariable;
    }

    public ConnectScheduler getConnectScheduler() {
        return connectScheduler;
    }

    public void setConnectScheduler(ConnectScheduler connectScheduler) {
        this.connectScheduler = connectScheduler;
    }

    public MysqlCommand getCommand() {
        return command;
    }

    public void setCommand(MysqlCommand command) {
        this.command = command;
    }

    public long getStartTime() {
        return startTime;
    }

    public Instant getStartTimeInstant() {
        return startTimeInstant;
    }

    public void setStartTime() {
        startTimeInstant = Instant.now();
        startTime = startTimeInstant.toEpochMilli();
        returnRows = 0;
        queryBackendSelectionDecision = null;
        loadBackendSelectionDecision = null;
        backendSelectionProfile.reset();
    }

    public BackendSelection.SelectionHint getQueryBackendSelectionDecision() {
        if (queryBackendSelectionDecision == null) {
            queryBackendSelectionDecision = BackendSelectionManager.getQuerySelectionHint(this);
        }
        return queryBackendSelectionDecision;
    }

    // Audit runs for every statement type, so it must not create a query selection hint.
    public BackendSelection.SelectionHint getQueryBackendSelectionDecisionForAudit() {
        return queryBackendSelectionDecision == null
                ? BackendSelection.SelectionHint.noSelection()
                : queryBackendSelectionDecision;
    }

    // Load hints are resolved at several scheduling sites (sink, coordinator, group commit);
    // each records the statement-level hint here so the audit reflects the load decision
    // instead of the scan-side query decision.
    public void recordLoadBackendSelectionDecision(BackendSelection.SelectionHint hint) {
        loadBackendSelectionDecision = hint;
    }

    public void recordLoadBackendSelectionHint(BackendSelection.SelectionHint hint) {
        loadBackendSelectionHint = hint;
    }

    public BackendSelection.SelectionHint getLoadBackendSelectionHint() {
        return loadBackendSelectionHint;
    }

    public BackendSelection.SelectionHint getLoadBackendSelectionDecision() {
        return loadBackendSelectionDecision;
    }

    public BackendSelection.SelectionHint getLoadBackendSelectionDecisionForAudit() {
        return loadBackendSelectionDecision != null
                ? loadBackendSelectionDecision : loadBackendSelectionHint;
    }

    public BackendSelectionProfile getBackendSelectionProfile() {
        return backendSelectionProfile;
    }

    public void updateReturnRows(int returnRows) {
        this.returnRows += returnRows;
    }

    public long getReturnRows() {
        return returnRows;
    }

    public void resetReturnRows() {
        returnRows = 0;
    }

    public int getConnectionId() {
        return connectionId;
    }

    public void setConnectionId(int connectionId) {
        this.connectionId = connectionId;
    }

    public void resetLoginTime() {
        this.loginTime = System.currentTimeMillis();
    }

    public void addPreparedQuery(String preparedStatementId, String preparedQuery) {
        synchronized (preparedQuerys) {
            addPreparedQuery(preparedStatementId, preparedQuery, null);
        }
    }

    public void addPreparedQuery(String preparedStatementId, String preparedQuery, Schema schema) {
        synchronized (preparedQuerys) {
            if (flightPreparedQueriesClosed) {
                throw new IllegalStateException("Flight SQL session is closed");
            }
            removePreparedQuery(preparedStatementId);
            preparedQuerys.put(preparedStatementId,
                    new PreparedQuery(preparedQuery, getDefaultCatalog(), getDatabase(), schema));
        }
    }

    public void addPreparedQuery(String id, String sql, Schema schema, int parameterCount) {
        synchronized (preparedQuerys) {
            addPreparedQuery(id, sql, schema);
            preparedQuerys.get(id).parameterCount = parameterCount;
        }
    }

    public int getPreparedQueryParameterCount(String id) {
        synchronized (preparedQuerys) {
            PreparedQuery query = preparedQuerys.get(id);
            return query == null ? -1 : query.parameterCount;
        }
    }

    public List<Literal> getPreparedQueryParameters(String id) {
        synchronized (preparedQuerys) {
            PreparedQuery query = preparedQuerys.get(id);
            return query == null ? null : query.parameters;
        }
    }

    public long beginPreparedQueryBinding(String id) {
        synchronized (preparedQuerys) {
            PreparedQuery query = preparedQuerys.get(id);
            if (query == null) {
                return -1;
            }
            flightParameterBytes -= query.parameterBytes;
            query.parameterBytes = 0;
            query.parameters = null;
            return ++query.bindingVersion;
        }
    }

    public boolean isPreparedQueryBindingCurrent(String id, long version) {
        synchronized (preparedQuerys) {
            PreparedQuery query = preparedQuerys.get(id);
            return query != null && query.bindingVersion == version;
        }
    }

    public void setPreparedQueryParameters(String id, List<Literal> parameters, Schema schema) {
        synchronized (preparedQuerys) {
            PreparedQuery query = preparedQuerys.get(id);
            if (query == null) {
                throw new IllegalStateException("Prepared statement expired");
            }
            long bytes = parameters == null ? 0 : parameters.size() * 128L;
            if (parameters != null) {
                for (Literal parameter : parameters) {
                    if (parameter.getValue() instanceof String) {
                        bytes += 2L * ((String) parameter.getValue()).length();
                    }
                }
            }
            // A per-upload limit alone allows many handles to retain unbounded parameter memory in one session.
            if (flightParameterBytes - query.parameterBytes + bytes > MAX_FLIGHT_PARAMETER_BYTES) {
                throw new IllegalArgumentException("Prepared query parameters exceed the 16 MiB session limit");
            }
            flightParameterBytes += bytes - query.parameterBytes;
            query.parameterBytes = bytes;
            // Keep a detached immutable snapshot using a Java 8-compatible copy implementation.
            query.parameters = parameters == null ? null : ImmutableList.copyOf(parameters);
            query.schema = schema;
        }
    }

    public boolean setPreparedQueryParameters(String id, List<Literal> parameters, Schema schema, long version) {
        synchronized (preparedQuerys) {
            if (!isPreparedQueryBindingCurrent(id, version)) {
                return false;
            }
            setPreparedQueryParameters(id, parameters, schema);
            return true;
        }
    }

    public boolean refreshPreparedQueryNamespace(String id) {
        synchronized (preparedQuerys) {
            PreparedQuery query = preparedQuerys.get(id);
            if (query == null) {
                return false;
            }
            if (query.parameterCount == 0) {
                query.catalog = getDefaultCatalog();
                query.database = getDatabase();
            }
            return true;
        }
    }

    public Schema getPreparedQuerySchema(String preparedStatementId) {
        synchronized (preparedQuerys) {
            PreparedQuery query = preparedQuerys.get(preparedStatementId);
            return query == null ? null : query.schema;
        }
    }

    public String getPreparedQuery(String preparedStatementId) {
        synchronized (preparedQuerys) {
            PreparedQuery query = preparedQuerys.get(preparedStatementId);
            if (query == null) {
                return null;
            }
            // A handle must not execute unqualified SQL in a different namespace than its advertised schema.
            if (!Objects.equals(query.catalog, getDefaultCatalog()) || !Objects.equals(query.database, getDatabase())) {
                removePreparedQuery(preparedStatementId);
                return null;
            }
            return query.sql;
        }
    }

    public void closePreparedQueries() {
        synchronized (preparedQuerys) {
            flightPreparedQueriesClosed = true;
            clearPreparedQueries();
        }
    }

    public void clearPreparedQueries() {
        synchronized (preparedQuerys) {
            preparedQuerys.clear();
            flightParameterBytes = 0;
        }
    }

    public void removePreparedQuery(String preparedStatementId) {
        synchronized (preparedQuerys) {
            PreparedQuery query = preparedQuerys.remove(preparedStatementId);
            if (query != null) {
                flightParameterBytes -= query.parameterBytes;
            }
        }
    }

    public void setRunningQuery(String runningQuery) {
        this.runningQuery = runningQuery;
    }

    public String getRunningQuery() {
        return runningQuery;
    }

    public void addFlightSqlEndpointsLocation(FlightSqlEndpointsLocation flightSqlEndpointsLocation) {
        this.flightSqlEndpointsLocations.add(flightSqlEndpointsLocation);
    }

    public List<FlightSqlEndpointsLocation> getFlightSqlEndpointsLocations() {
        return flightSqlEndpointsLocations;
    }

    public void clearFlightSqlEndpointsLocations() {
        flightSqlEndpointsLocations.clear();
    }

    void prepareFlightSqlRemoteResult() {
        // Reject before OUTFILE cleanup or dispatch if this follower has not replayed a signing token.
        // Ticket issuance reads the latest snapshot again after execution and schema retrieval.
        if (getEnv().getTokenManager().getSnapshot() == null) {
            throw new IllegalStateException("Flight signing token is not ready");
        }
        setReturnResultFromLocal(false);
    }

    public void setReturnResultFromLocal(boolean returnResultFromLocal) {
        this.returnResultFromLocal = returnResultFromLocal;
    }

    public boolean isReturnResultFromLocal() {
        return returnResultFromLocal;
    }

    public String getPeerIdentity() {
        return peerIdentity;
    }

    public FlightSqlChannel getFlightSqlChannel() {
        throw new RuntimeException("getFlightSqlChannel not in flight sql connection");
    }

    public MysqlChannel getMysqlChannel() {
        return mysqlChannel;
    }

    public String getClientIP() {
        return getMysqlChannel().getRemoteHostPortString();
    }

    public QueryState getState() {
        return state;
    }

    public void setState(QueryState state) {
        this.state = state;
    }

    public MysqlCapability getCapability() {
        return capability;
    }

    public void setCapability(MysqlCapability capability) {
        this.capability = capability;
    }

    public MysqlCapability getServerCapability() {
        return serverCapability;
    }

    public String getDefaultCatalog() {
        Pair<String, Supplier<String>> view = viewNamespace.get();
        return view == null ? defaultCatalog : view.first;
    }

    public CatalogIf getCurrentCatalog() {
        // defaultCatalog is switched by SwitchStmt, so we don't need to check to exist of catalog.
        return getCatalog(getDefaultCatalog());
    }

    public String getSessionId() {
        return sessionId;
    }

    /**
     * Maybe return when catalogName is not exist. So need to check nullable.
     */
    public CatalogIf getCatalog(String catalogName) {
        String realCatalogName = catalogName == null ? getDefaultCatalog() : catalogName;
        if (env == null) {
            return Env.getCurrentEnv().getCatalogMgr().getCatalog(realCatalogName);
        }
        return env.getCatalogMgr().getCatalog(realCatalogName);
    }

    public FunctionRegistry getFunctionRegistry() {
        if (env == null) {
            return Env.getCurrentEnv().getFunctionRegistry();
        }
        return env.getFunctionRegistry();
    }

    public void changeDefaultCatalog(String catalogName) {
        defaultCatalog = catalogName;
        currentDb = "";
        currentDbId = -1;
    }

    /** Scope stored defaults to this analysis thread. Fully qualified names need neither default. */
    public <T> T withViewNamespace(String catalogName, Supplier<String> database, Supplier<T> action) {
        Pair<String, Supplier<String>> previous = viewNamespace.get();
        try {
            viewNamespace.set(Pair.of(catalogName, Suppliers.memoize(database::get)));
            return action.get();
        } finally {
            if (previous == null) {
                viewNamespace.remove();
            } else {
                viewNamespace.set(previous);
            }
        }
    }

    public String getDatabase() {
        Pair<String, Supplier<String>> view = viewNamespace.get();
        return view == null ? currentDb : view.second.get();
    }

    public void setDatabase(String db) {
        currentDb = db;
        Optional<DatabaseIf> dbInstance = getCurrentCatalog().getDb(db);
        currentDbId = dbInstance.map(DatabaseIf::getId).orElse(-1L);
    }

    public void setExecutor(StmtExecutor executor) {
        this.executor = executor;
    }

    public StmtExecutor getExecutor() {
        return executor;
    }

    public void clear() {
        executor = null;
        statementContext = null;
        loadBackendSelectionDecision = null;
        loadBackendSelectionHint = null;
        prepareExecuteBuffer = null;
        prepareExecuteTypeCodes = null;
        cursorFetchRequested = false;
        executingPreparedStatement = null;
        mysqlResultHasRows = false;
    }

    public PlSqlOperation getPlSqlOperation() {
        if (plSqlOperation == null) {
            plSqlOperation = new PlSqlOperation();
        }
        return plSqlOperation;
    }

    // Arrow Flight SQL only.
    // Executors of already-planned queries whose results are produced on the BE and pulled later
    // during the DoGet phase. Their coordinators must stay alive until the BE finishes scanning:
    // an external-table scan in batch mode lazily fetches splits from the FE (a batch SplitSource
    // held by the coordinator's scan nodes), so closing the coordinator at the end of
    // GetFlightInfo would release the SplitSource too early and make the BE's fetchSplitBatch fail
    // with "Split source X is released". These executors are finalized when the next query starts
    // on this connection, when the connection is torn down, or by the idle reaper in checkTimeout
    // once the connection has been sleeping for arrow_flight_deferred_query_idle_timeout_second.
    // See #62259 and #67503.
    private final List<StmtExecutor> flightSqlDeferredExecutors = new ArrayList<>();

    public void addFlightSqlDeferredExecutor(StmtExecutor executor) {
        synchronized (flightSqlDeferredExecutors) {
            flightSqlDeferredExecutors.add(executor);
        }
    }

    public void closeFlightSqlDeferredExecutors() {
        List<StmtExecutor> toClose;
        synchronized (flightSqlDeferredExecutors) {
            if (flightSqlDeferredExecutors.isEmpty()) {
                return;
            }
            toClose = new ArrayList<>(flightSqlDeferredExecutors);
            flightSqlDeferredExecutors.clear();
        }
        for (StmtExecutor deferredExecutor : toClose) {
            try {
                deferredExecutor.finalizeArrowFlightQuery();
            } catch (Throwable t) {
                LOG.warn("failed to finalize deferred arrow flight executor", t);
            }
        }
    }

    /**
     * How long, in seconds, a sleeping connection may keep its deferred Arrow Flight executors
     * before the timeout checker finalizes them without killing the connection
     * (Config.arrow_flight_deferred_query_idle_timeout_second). A Flight client that opens a
     * session per query and never closes it would otherwise pin each deferred query's query queue
     * slot and query registration until wait_timeout (8h by default). The bound is never shorter
     * than the execution timeout the deferred query was run with: the client may still be pulling
     * that query's results from the BE, which still needs the batch split source the coordinator
     * holds. Returns -1 when the bound is disabled or nothing is deferred.
     */
    public long getFlightSqlDeferredExecutorsIdleTimeoutS() {
        int configTimeoutS = Config.arrow_flight_deferred_query_idle_timeout_second;
        if (configTimeoutS <= 0) {
            return -1;
        }
        long execTimeoutS = -1;
        synchronized (flightSqlDeferredExecutors) {
            if (flightSqlDeferredExecutors.isEmpty()) {
                return -1;
            }
            for (StmtExecutor deferredExecutor : flightSqlDeferredExecutors) {
                execTimeoutS = Math.max(execTimeoutS, deferredExecutor.getDeferredExecTimeoutS());
            }
        }
        return Math.max(configTimeoutS, execTimeoutS);
    }

    // Called by the timeout checker for a sleeping connection that is not past wait_timeout yet.
    private void reapIdleFlightSqlDeferredExecutors(long idleMs) {
        long timeoutS = getFlightSqlDeferredExecutorsIdleTimeoutS();
        if (timeoutS < 0 || idleMs <= timeoutS * 1000L) {
            return;
        }
        LOG.warn("release deferred arrow flight query of idle connection, connectionId: {}, remote: {}, "
                        + "idle: {}ms, idle timeout: {}s",
                connectionId, getRemoteHostPortString(), idleMs, timeoutS);
        closeFlightSqlDeferredExecutors();
    }

    /**
     * This method is idempotent.
     */
    protected void closeChannel() {
        if (mysqlChannel != null) {
            mysqlChannel.close();
        }
    }

    /**
     * kill connection by other thread
     */
    protected void killConnection() {
        isKilled = true;
        // Close channel to break connection with client
        closeChannel();
        returnRows = 0;
        deleteTempTable();
        Env.getCurrentEnv().unregisterSessionInfo(this.sessionId);
    }

    /**
     * kill connection by self
     */
    public void cleanup() {
        closeChannel();
        MoreFieldsThread.removeConnectContext();
        returnRows = 0;
        deleteTempTable();
        Env.getCurrentEnv().unregisterSessionInfo(this.sessionId);
    }

    protected void deleteTempTable() {
        try {
            cleanupTemporaryTables(false);
        } catch (DdlException e) {
            LOG.error("drop temporary table error", e);
        }
    }

    private void cleanupTemporaryTables(boolean reportFailure) throws DdlException {
        // only delete temporary table in its creating session, not proxy session in master fe
        if (isProxy) {
            return;
        }

        Map<String, Set<String>> tempTables = new HashMap<>();
        for (Map.Entry<String, Set<String>> entry : dbToTempTableNamesMap.entrySet()) {
            tempTables.put(entry.getKey(), new HashSet<>(entry.getValue()));
        }

        // if current fe is master, delete temporary table directly
        if (Env.getCurrentEnv().isMaster()) {
            for (String dbName : tempTables.keySet()) {
                for (String tableName : tempTables.get(dbName)) {
                    LOG.info("try to drop temporary table: {}.{}", dbName, tableName);
                    try {
                        Database db = Env.getCurrentEnv().getInternalCatalog().getDb(dbName).get();
                        Env.getCurrentEnv().getInternalCatalog()
                            .dropTableWithoutCheck(db, db.getTable(tableName).get(), false, true);
                    } catch (Exception e) {
                        if (reportFailure) {
                            if (e instanceof DdlException) {
                                throw (DdlException) e;
                            }
                            throw new DdlException(String.format(
                                    "drop temporary table error: db: %s, table: %s", dbName, tableName), e);
                        }
                        LOG.error("drop temporary table error: {}.{}", dbName, tableName, e);
                    }
                }
            }
        } else {
            // forward to master fe to drop table
            RedirectStatus redirectStatus = new RedirectStatus(true, false);
            for (String dbName : tempTables.keySet()) {
                for (String tableName : tempTables.get(dbName)) {
                    LOG.info("request to delete temporary table: {}.{}", dbName, tableName);
                    String dropTableSql = String.format("drop table `%s`", tableName);
                    OriginStatement originStmt = new OriginStatement(dropTableSql, 0);
                    MasterOpExecutor masterOpExecutor = new MasterOpExecutor(originStmt, this, redirectStatus, false);
                    if (LOG.isDebugEnabled()) {
                        LOG.debug("need to transfer to Master. stmt: {}", this.getStmtId());
                    }
                    try {
                        masterOpExecutor.execute();
                    } catch (Exception e) {
                        if (reportFailure) {
                            throw new DdlException(String.format(
                                    "master FE drop temporary table error: db: %s, table: %s",
                                    dbName, tableName), e);
                        }
                        LOG.error("master FE drop temporary table error: db: {}, table: {}", dbName, tableName, e);
                    }
                }
            }
        }
    }

    public boolean isKilled() {
        return isKilled;
    }

    // Set kill flag to true;
    public void setKilled() {
        isKilled = true;
    }

    public void setQueryId(TUniqueId queryId) {
        if (this.queryId != null) {
            this.lastQueryId = this.queryId.deepCopy();
        }
        this.queryId = queryId;
        if (connectScheduler != null && !Strings.isNullOrEmpty(traceId)) {
            connectScheduler.getConnectPoolMgr().putTraceId2QueryId(traceId, queryId);
        }
    }

    public void resetQueryId() {
        if (this.queryId != null) {
            this.lastQueryId = this.queryId.deepCopy();
        }
        this.queryId = null;
    }

    public void setNeedRegenerateInstanceId(TUniqueId needRegenerateInstanceId) {
        this.needRegenerateInstanceId = needRegenerateInstanceId;
    }

    public void setTraceId(String traceId) {
        // When traceId is set, we need to remove the old traceId from connectScheduler.
        if (connectScheduler != null) {
            connectScheduler.removeOldTraceId(this.traceId);
        }
        this.traceId = traceId;
    }

    public String traceId() {
        return traceId;
    }

    public TUniqueId queryId() {
        return queryId;
    }

    public TUniqueId getLastQueryId() {
        return lastQueryId;
    }

    public TUniqueId nextInstanceId() {
        if (loadId != null) {
            return new TUniqueId(loadId.hi, loadId.lo + instanceIdGenerator.incrementAndGet());
        } else {
            return new TUniqueId(queryId.hi, queryId.lo + instanceIdGenerator.incrementAndGet());
        }
    }

    public boolean consumeNeedRegenerateQueryId() {
        if (needRegenerateInstanceId == queryId) {
            needRegenerateInstanceId = null; // consume it
            return true;
        }
        return false;
    }

    public String getSqlHash() {
        return sqlHash;
    }

    public void setSqlHash(String sqlHash) {
        this.sqlHash = sqlHash;
    }

    public JSONObject getMinidump() {
        return minidump;
    }

    public void setMinidump(JSONObject minidump) {
        this.minidump = minidump;
    }

    public StatementContext getStatementContext() {
        return statementContext;
    }

    public void setStatementContext(StatementContext statementContext) {
        this.statementContext = statementContext;
    }

    /** Backward-compatible: returns true if any Iceberg table is targeted for row_id injection. */
    public boolean needIcebergRowId() {
        return icebergRowIdTargetTableId >= 0;
    }

    /** Check if a specific table should include the hidden row_id column. */
    public boolean needIcebergRowIdForTable(long tableId) {
        return icebergRowIdTargetTableId >= 0 && icebergRowIdTargetTableId == tableId;
    }

    /** Set the target table ID for row_id injection. Use -1 to clear. */
    public void setIcebergRowIdTargetTableId(long tableId) {
        this.icebergRowIdTargetTableId = tableId;
    }

    /** Get the previously saved target table ID (for save/restore pattern). */
    public long getIcebergRowIdTargetTableId() {
        return icebergRowIdTargetTableId;
    }



    public void setResultSinkType(TResultSinkType resultSinkType) {
        this.resultSinkType = resultSinkType;
    }

    public String getRemoteHostPortString() {
        return getMysqlChannel().getRemoteHostPortString();
    }

    // kill operation with no protect.
    public void kill(boolean killConnection) {
        LOG.warn("kill query from {}, kill {} connection: {}", getRemoteHostPortString(), getConnectType(),
                killConnection);

        if (killConnection) {
            killConnection();
        }
        // Now, cancel running query.
        cancelQuery(new Status(TStatusCode.CANCELLED, "cancel query by user from " + getRemoteHostPortString()));
    }

    // kill operation with no protect by timeout.
    private void killByTimeout(boolean killConnection) {
        if (killConnection) {
            LOG.warn("kill wait timeout connection, connection type: {}, connectionId: {}, remote: {}, "
                            + "wait timeout: {}",
                    getConnectType(), connectionId, getRemoteHostPortString(), sessionVariable.getWaitTimeoutS());
            killConnection();
        }
        // Now, cancel running query.
        // cancelQuery by time out
        StmtExecutor executorRef = executor;
        if (executorRef != null) {
            LOG.warn("kill time out query, remote: {}, at the same time kill connection is {},"
                            + " connection type: {}, connectionId: {}",
                    getRemoteHostPortString(), killConnection,
                    getConnectType(), connectionId);
            executorRef.cancel(new Status(TStatusCode.TIMEOUT,
                    "query is timeout, killed by timeout checker"));
        }
    }

    public void cancelQuery(Status cancelReason) {
        StmtExecutor executorRef = executor;
        if (executorRef != null) {
            executorRef.cancel(cancelReason);
        }
    }

    public void checkTimeout(long now) {
        if (startTime <= 0) {
            return;
        }

        long delta = now - startTime;
        boolean killFlag = false;
        boolean killConnection = false;
        if (command == MysqlCommand.COM_SLEEP) {
            if (delta > sessionVariable.getWaitTimeoutS() * 1000L) {
                // Need kill this connection.
                killFlag = true;
                killConnection = true;
            } else {
                reapIdleFlightSqlDeferredExecutors(delta);
            }
        } else {
            String timeoutTag = "query";
            // insert stmt particularly
            if (executor != null && executor.isSyncLoadKindStmt()) {
                timeoutTag = "insert";
            }
            // to ms
            long timeout = getExecTimeoutS() * 1000L;
            if (delta > timeout) {
                LOG.warn("kill {} timeout, remote: {}, query timeout: {}ms, query id: {}",
                        timeoutTag, getRemoteHostPortString(), timeout, DebugUtil.printId(queryId));
                killFlag = true;
            }
        }

        if (killFlag) {
            killByTimeout(killConnection);
        }
    }

    // Helper to dump connection information.
    public ThreadInfo toThreadInfo(boolean isFull) {
        if (threadInfo == null) {
            threadInfo = new ThreadInfo();
        }
        threadInfo.isFull = isFull;
        return threadInfo;
    }

    public boolean isSetComputeGroup() {
        return computeGroup != null;
    }

    public void setComputeGroup(ComputeGroup computeGroup) {
        this.computeGroup = computeGroup;
    }

    public void setCurrentConnectedFEIp(String ip) {
        this.currentConnectedFEIp = ip;
    }

    public String getCurrentConnectedFEIp() {
        return currentConnectedFEIp;
    }

    public void setConnectingFeLocalResourceGroup(String connectingFeLocalResourceGroup) {
        this.connectingFeLocalResourceGroup = Strings.nullToEmpty(connectingFeLocalResourceGroup);
    }

    public String getConnectingFeLocalResourceGroup() {
        return connectingFeLocalResourceGroup;
    }

    /**
     * We calculate and get the exact execution timeout here, rather than setting
     * execution timeout in many other places.
     *
     * @return exact execution timeout
     */
    public int getExecTimeoutS() {
        if (executor != null && executor.isSyncLoadKindStmt()) {
            // particular for insert stmt, we can expand other type of timeout in the same way
            return Math.max(getInsertTimeoutS(), getQueryTimeoutS());
        } else {
            // normal query stmt
            return getQueryTimeoutS();
        }
    }

    /**
     * First, retrieve from the user's attributes. If not, retrieve from the session variable
     *
     * @return insertTimeoutS
     */
    public int getInsertTimeoutS() {
        int userInsertTimeout = getInsertTimeoutSFromProperty();
        if (userInsertTimeout > 0) {
            return userInsertTimeout;
        }
        return sessionVariable.getInsertTimeoutS();
    }

    private int getInsertTimeoutSFromProperty() {
        if (env == null || env.getAuth() == null || StringUtils.isEmpty(getQualifiedUser())) {
            return 0;
        }
        return env.getAuth().getInsertTimeout(getQualifiedUser());
    }

    /**
     * First, retrieve from the user's attributes. If not, retrieve from the session variable
     *
     * @return queryTimeoutS
     */
    public int getQueryTimeoutS() {
        int userQueryTimeout = getQueryTimeoutSFromProperty();
        if (userQueryTimeout > 0) {
            return userQueryTimeout;
        }
        return sessionVariable.getQueryTimeoutS();
    }

    private int getQueryTimeoutSFromProperty() {
        if (env == null || env.getAuth() == null || StringUtils.isEmpty(getQualifiedUser())) {
            return 0;
        }
        return env.getAuth().getQueryTimeout(getQualifiedUser());
    }

    /**
     * First, retrieve from the user's attributes. If not, retrieve from the session variable
     *
     * @return maxExecMemByte
     */
    public long getMaxExecMemByte() {
        long userLimit = getMaxExecMemByteFromProperty();
        if (userLimit > 0) {
            return userLimit;
        }
        return sessionVariable.getMaxExecMemByte();
    }

    private long getMaxExecMemByteFromProperty() {
        if (env == null || env.getAuth() == null || StringUtils.isEmpty(getQualifiedUser())) {
            return 0L;
        }
        return env.getAuth().getExecMemLimit(getQualifiedUser());
    }

    public void addResultAttachedInfo(Map<String, String> resultAttachedInfo) {
        this.resultAttachedInfo.add(resultAttachedInfo);
    }

    public List<Map<String, String>> getResultAttachedInfo() {
        return resultAttachedInfo;
    }

    public class ThreadInfo {
        public boolean isFull;

        public List<String> toRow(int connId, long nowMs, Optional<String> timeZone) {
            List<String> row = Lists.newArrayList();
            if (connId == connectionId) {
                row.add("Yes");
            } else {
                row.add("No");
            }
            row.add("" + connectionId);
            row.add(ClusterNamespace.getNameFromFullName(getQualifiedUser()));
            row.add(getRemoteHostPortString());
            if (timeZone.isPresent()) {
                row.add(TimeUtils.longToTimeStringWithTimeZone(loginTime, timeZone.get()));
            } else {
                row.add(TimeUtils.longToTimeString(loginTime));
            }
            row.add(defaultCatalog);
            row.add(ClusterNamespace.getNameFromFullName(currentDb));
            row.add(command.toString());
            row.add("" + (nowMs - startTime) / 1000);
            row.add(state.toString());
            row.add(DebugUtil.printId(queryId));
            row.add(Strings.nullToEmpty(traceId));
            if (state.getStateType() == QueryState.MysqlStateType.ERR) {
                row.add(state.getErrorMessage());
            } else if (executor != null) {
                String sql = executor.getOriginStmtInString();
                if (!isFull) {
                    sql = sql.substring(0, Math.min(sql.length(), 100));
                }
                row.add(sql);
            } else {
                row.add("");
            }

            row.add(Env.getCurrentEnv().getSelfNode().getHost());
            String currentCloudCluster = sessionVariable.getCloudCluster();
            if (Strings.isNullOrEmpty(currentCloudCluster)) {
                currentCloudCluster = cloudCluster;
            }
            if (currentCloudCluster == null) {
                row.add("NULL");
            } else {
                row.add(currentCloudCluster);
            }
            return row;
        }
    }

    public void startAcceptQuery(ConnectProcessor connectProcessor) {
        mysqlChannel.startAcceptQuery(this, connectProcessor);
    }

    public void suspendAcceptQuery() {
        mysqlChannel.suspendAcceptQuery();
    }

    public void resumeAcceptQuery() {
        mysqlChannel.resumeAcceptQuery();
    }

    public void stopAcceptQuery() throws IOException {
        mysqlChannel.stopAcceptQuery();
    }

    public String getQueryIdentifier() {
        return "stmt[" + stmtId + ", " + DebugUtil.printId(queryId) + "]";
    }

    public boolean supportHandleByFe() {
        return !getConnectType().equals(ConnectType.ARROW_FLIGHT_SQL) && getCommand() != MysqlCommand.COM_STMT_EXECUTE;
    }

    public void setCloudCluster(String cluster) {
        // A compute group only exists in cloud mode. Swallowing the call here instead of making
        // every caller wrap it in `if (Config.isCloudMode())` keeps that check in one place.
        if (!Config.isCloudMode()) {
            return;
        }
        this.getSessionVariable().setCloudCluster(cluster);
    }

    public String getEffectiveCloudCluster() {
        return effectiveCloudCluster;
    }

    public void setEffectiveCloudCluster(String cluster) {
        this.effectiveCloudCluster = cluster;
    }

    public String getCloudCluster() throws ComputeGroupException {
        return getCloudCluster(true);
    }

    public static class CloudClusterResult {
        public enum Comment {
            FOUND_BY_DEFAULT_CLUSTER,
            DEFAULT_CLUSTER_SET_BUT_NOT_EXIST,
            FOUND_BY_FIRST_CLUSTER_WITH_ALIVE_BE,
            FOUND_BY_FRIST_CLUSTER_HAS_AUTH,
        }

        public String clusterName;
        public Comment comment;

        public CloudClusterResult(final String name, Comment c) {
            this.clusterName = name;
            this.comment = c;
        }

        @Override
        public String toString() {
            return "CloudClusterResult{"
                + "clusterName='" + clusterName + '\''
                + ", comment=" + comment
                + '}';
        }
    }

    // can't get cluster from context, use the following strategy to obtain the cluster name
    // 当用户有多个集群的权限时，会按照如下策略进行拉取：
    // 如果当前mysql用户没有指定cluster(没有default 或者 use), 选择有权限的cluster。
    // 如果有多个cluster满足权限条件,优先选活的，按字母序选
    // 如果没有活的，则拉起一个，按字母序选
    public CloudClusterResult getCloudClusterByPolicy() {
        List<String> cloudClusterNames = ((CloudSystemInfoService) Env.getCurrentSystemInfo()).getCloudClusterNames();
        // try set default cluster
        String defaultCloudCluster = Env.getCurrentEnv().getAuth().getDefaultCloudCluster(getQualifiedUser());
        if (!Strings.isNullOrEmpty(defaultCloudCluster)) {
            // check cluster validity
            CloudClusterResult r;
            if (cloudClusterNames.contains(defaultCloudCluster)) {
                // valid
                r = new CloudClusterResult(defaultCloudCluster,
                    CloudClusterResult.Comment.FOUND_BY_DEFAULT_CLUSTER);
                LOG.info("use default compute group {}", defaultCloudCluster);
            } else {
                // invalid
                r = new CloudClusterResult(defaultCloudCluster,
                    CloudClusterResult.Comment.DEFAULT_CLUSTER_SET_BUT_NOT_EXIST);
                LOG.warn("default compute group {} current invalid, please change it", r);
            }
            return r;
        }

        List<String> hasAuthCluster = new ArrayList<>();
        // get all available cluster of the user
        for (String cloudClusterName : cloudClusterNames) {
            if (Env.getCurrentEnv().getAccessManager().checkCloudPriv(getCurrentUserIdentity(),
                    cloudClusterName, PrivPredicate.USAGE, ResourceTypeEnum.CLUSTER)) {
                if (((CloudSystemInfoService) Env.getCurrentSystemInfo()).isStandByComputeGroup(cloudClusterName)) {
                    continue;
                }

                hasAuthCluster.add(cloudClusterName);
                // find a cluster has more than one alive be
                List<Backend> bes = ((CloudSystemInfoService) Env.getCurrentSystemInfo())
                        .getBackendsByClusterName(cloudClusterName);
                AtomicBoolean hasAliveBe = new AtomicBoolean(false);
                bes.stream().filter(Backend::isAlive).findAny().ifPresent(backend -> {
                    LOG.debug("get a compute group {}, it's has more than one alive be {}", cloudCluster, backend);
                    hasAliveBe.set(true);
                });
                if (hasAliveBe.get()) {
                    // set a cluster to context cloudCluster
                    CloudClusterResult r = new CloudClusterResult(cloudClusterName,
                            CloudClusterResult.Comment.FOUND_BY_FIRST_CLUSTER_WITH_ALIVE_BE);
                    LOG.debug("set context {}", r);
                    return r;
                }
            }
        }
        return hasAuthCluster.isEmpty() ? null
            : new CloudClusterResult(hasAuthCluster.get(0), CloudClusterResult.Comment.FOUND_BY_FRIST_CLUSTER_HAS_AUTH);
    }

    public ComputeGroup getComputeGroupSafely() {
        try {
            return getComputeGroup();
        } catch (UserException e) {
            throw new RuntimeException(e);
        }
    }

    public ComputeGroup getComputeGroup() throws UserException {
        ComputeGroupMgr cgMgr = Env.getCurrentEnv().getComputeGroupMgr();
        if (Config.isCloudMode()) {
            return cgMgr.getComputeGroupByName(getCloudCluster());
        } else {
            // In order to be compatible with resource tag's old logic,
            // when a user login in FE by mysql client, then its tags are set in ConnectContext which
            // means isSetComputeGroup = true
            if (this.isSetComputeGroup()) {
                return computeGroup;
            } else {
                String currentUser = getQualifiedUser();
                if (!StringUtils.isEmpty(currentUser)) {
                    return Env.getCurrentEnv().getAuth().getComputeGroup(currentUser);
                } else {
                    return Env.getCurrentEnv().getComputeGroupMgr().getComputeGroupByName(Tag.VALUE_DEFAULT_TAG);
                }
            }
        }
    }

    /**
     * Tries to choose an available cluster in the following order:
     * 1. Get cluster from session variable (set by `use @` command or setCloudCluster())
     * 2. Get cluster from cached variable (this.cloudCluster) if available (from previous policy selection)
     * 3. Get cluster from user's default cluster property if set
     * 4. Choose an authorized cluster by policy if all preceding conditions failed
     *
     * @param updateErr whether set the connect state to error if the returned cluster is null or empty
     * @return non-empty cluster name if a cluster has been chosen otherwise null or empty string
     * @throws ComputeGroupException, outer get reason by exception
     */
    public String getCloudCluster(boolean updateErr) throws ComputeGroupException {
        if (!Config.isCloudMode()) {
            throw new ComputeGroupException("not cloud mode", ComputeGroupException.FailedTypeEnum.NOT_CLOUD_MODE);
        }

        String choseWay = null;
        // 1 get cluster from session
        String sessionCluster = getSessionVariable().getCloudCluster();
        if (!Strings.isNullOrEmpty(sessionCluster)) {
            choseWay = "use session";
            if (LOG.isDebugEnabled()) {
                LOG.debug("finally set context compute group name {} for user {} with chose way '{}'",
                        sessionCluster, getCurrentUserIdentity(), choseWay);
            }
            return sessionCluster;
        }

        // 2 get cluster from a cached variable in connect context
        // this value comes from a cluster selection policy
        if (!Strings.isNullOrEmpty(this.cloudCluster)) {
            choseWay = "user selection policy";
            if (LOG.isDebugEnabled()) {
                LOG.debug("finally set context compute group name {} for user {} with chose way '{}'",
                        cloudCluster, getCurrentUserIdentity(), choseWay);
            }
            return cloudCluster;
        }

        // 3 get cluster from user
        String userPropCluster = getDefaultCloudClusterFromUser(true);
        if (!StringUtils.isEmpty(userPropCluster)) {
            choseWay = "user property";
            if (LOG.isDebugEnabled()) {
                LOG.debug("finally set context compute group name {} for user {} with chose way '{}'", userPropCluster,
                        getCurrentUserIdentity(), choseWay);
            }
            this.cloudCluster = userPropCluster;
            return userPropCluster;
        }

        String policyCluster = "";
        CloudClusterResult cloudClusterTypeAndName = getCloudClusterByPolicy();
        if (cloudClusterTypeAndName != null && !Strings.isNullOrEmpty(cloudClusterTypeAndName.clusterName)) {
            policyCluster = cloudClusterTypeAndName.clusterName;
            choseWay = "by policy";
        }

        if (Strings.isNullOrEmpty(policyCluster)) {
            List<String> cloudClusterNames
                    = ((CloudSystemInfoService) Env.getCurrentSystemInfo()).getCloudClusterNames();
            LOG.warn("Can not get a valid compute group for user {} {} to use, all cluster: {}",
                    getCurrentUserIdentity(),
                    getQualifiedUser(), cloudClusterNames);
            ComputeGroupException exception = new ComputeGroupException(
                    "the user is not granted permission to the compute group",
                    ComputeGroupException.FailedTypeEnum.CURRENT_USER_NO_AUTH_TO_USE_ANY_COMPUTE_GROUP);
            if (updateErr) {
                getState().setError(ErrorCode.ERR_CLOUD_CLUSTER_ERROR, exception.getMessage());
            }
            throw exception;
        }
        this.cloudCluster = policyCluster;

        if (LOG.isDebugEnabled()) {
            LOG.debug("finally set context compute group name {} for user {} with chose way '{}'", this.cloudCluster,
                    getCurrentUserIdentity(), choseWay);
        }

        return this.cloudCluster;
    }

    private String getDefaultCloudClusterFromUser(boolean checkExist) {
        String defaultCluster = Env.getCurrentEnv().getAuth().getDefaultCloudCluster(getQualifiedUser());
        if (Strings.isNullOrEmpty(defaultCluster)) {
            return null;
        }
        if (!checkExist) {
            // default cluster may be dropped.
            return defaultCluster;
        }

        // Validate cluster existence
        List<String> cloudClusterNames = ((CloudSystemInfoService) Env.getCurrentSystemInfo()).getCloudClusterNames();
        if (cloudClusterNames.contains(defaultCluster)) {
            return defaultCluster;
        }
        LOG.warn("default compute group {} of user {} is invalid, all cluster: {}", defaultCluster,
                getQualifiedUser(), cloudClusterNames);
        return null;
    }

    // for log use, compute group name and the way to get it
    // the way may be context policy, session, default compute group from user
    public static Pair<String, String> computeGroupFromHintMsg() {
        String clusterName = "";
        try {
            if (ConnectContext.get() != null) {
                clusterName = ConnectContext.get().getCloudCluster();
            }
        } catch (Exception e) {
            clusterName = "ctx empty cant get clusterName";

        }
        String fromSession = ConnectContext.get().getSessionVariable().getCloudCluster();
        String fromDefaultComputeGroup = ConnectContext.get().getDefaultCloudClusterFromUser(false);
        String clusterFrom = "context policy";
        if (clusterName.equalsIgnoreCase(fromSession)) {
            clusterFrom = "session variable";
        } else if (clusterName.equalsIgnoreCase(fromDefaultComputeGroup)) {
            clusterFrom = "default compute group from user";
        }
        return Pair.of(clusterName, clusterFrom);
    }

    public StatsErrorEstimator getStatsErrorEstimator() {
        return statsErrorEstimator;
    }

    public void setStatsErrorEstimator(StatsErrorEstimator statsErrorEstimator) {
        this.statsErrorEstimator = statsErrorEstimator;
    }

    public void setWorkloadGroupName(String workloadGroupName) {
        this.workloadGroupName = workloadGroupName;
    }

    public String getWorkloadGroupName() {
        return this.workloadGroupName;
    }

    public boolean isSkipAuth() {
        return skipAuth;
    }

    public void setSkipAuth(boolean skipAuth) {
        this.skipAuth = skipAuth;
    }

    public boolean isRunProcedure() {
        return runProcedure;
    }

    public void setRunProcedure(boolean runProcedure) {
        this.runProcedure = runProcedure;
    }

    public void setProcedureExec(Exec exec) {
        this.exec = exec;
    }

    public Exec getProcedureExec() {
        return exec;
    }

    public int getNetReadTimeout() {
        return this.sessionVariable.getNetReadTimeout();
    }

    public int getNetWriteTimeout() {
        return this.sessionVariable.getNetWriteTimeout();
    }

    public boolean isGroupCommit() {
        return isGroupCommit;
    }

    public void setGroupCommit(boolean groupCommit) {
        isGroupCommit = groupCommit;
    }

    public Map<String, LiteralExpr> getUserVars() {
        return userVars;
    }

    public void setUserVars(Map<String, LiteralExpr> userVars) {
        this.userVars = userVars;
    }

    public boolean isPreparedAuditByReceiver() {
        return preparedAuditByReceiver;
    }

    public void setPreparedAuditByReceiver(boolean preparedAuditByReceiver) {
        this.preparedAuditByReceiver = preparedAuditByReceiver;
    }

    public boolean isProxy() {
        return isProxy;
    }

    public void setMysqlHandshakePacket(MysqlHandshakePacket mysqlHandshakePacket) {
        this.mysqlHandshakePacket = mysqlHandshakePacket;
    }

    public byte[] getAuthPluginData() {
        return mysqlHandshakePacket == null ? null : mysqlHandshakePacket.getAuthPluginData();
    }

    @Override
    public String toString() {
        return getClass().getName() + "@" + Integer.toHexString(hashCode()) + ":" + getQualifiedUser();
    }

    public Map<String, Set<String>> getDbToTempTableNamesMap() {
        return dbToTempTableNamesMap;
    }

    public void addTempTableToDB(String database, String tableName) {
        Set<String> tableNameSet = dbToTempTableNamesMap.get(database);
        if (tableNameSet == null) {
            tableNameSet = new HashSet<>();
            dbToTempTableNamesMap.put(database, tableNameSet);
        }

        tableNameSet.add(tableName);
    }

    public void removeTempTableFromDB(String database, String tableName) {
        Set<String> tableNameSet = dbToTempTableNamesMap.get(database);
        if (tableNameSet != null) {
            tableNameSet.remove(tableName);
        }
    }

    public int getAliveBeNumber() {
        return Math.max(1, this.getEnv().getClusterInfo().getBackendsNumber(true));
    }

    public int getParallelInstanceNum() {
        String clusterName = this.getSessionVariable().resolveCloudClusterName(this);
        return Math.max(1, this.getSessionVariable().getParallelExecInstanceNum(clusterName));
    }

    public int getTotalInstanceNum() {
        return getAliveBeNumber() * getParallelInstanceNum();
    }
}
