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

package org.apache.doris.arrowflight.protocol;

import org.apache.doris.arrowflight.auth2.FlightRemoteIpServerStreamTracer;
import org.apache.doris.arrowflight.results.FlightSqlChannel;
import org.apache.doris.common.Config;
import org.apache.doris.common.ErrorCode;
import org.apache.doris.common.Status;
import org.apache.doris.common.util.DebugUtil;
import org.apache.doris.common.util.TokenMasker;
import org.apache.doris.nereids.trees.expressions.literal.Literal;
import org.apache.doris.nereids.types.DataType;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.qe.ConnectContext.ConnectType;
import org.apache.doris.qe.QueryState;
import org.apache.doris.qe.ShowResultSet;
import org.apache.doris.qe.StmtExecutor;
import org.apache.doris.qe.protocol.BackendResult;
import org.apache.doris.qe.protocol.ProtocolAdapter;
import org.apache.doris.qe.protocol.ResultDelivery;
import org.apache.doris.thrift.TMasterOpRequest;
import org.apache.doris.thrift.TResultSinkType;
import org.apache.doris.thrift.TStatusCode;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Preconditions;
import com.google.common.base.Strings;
import com.google.common.collect.ImmutableList;
import org.apache.arrow.flight.CallStatus;
import org.apache.arrow.vector.types.pojo.Schema;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.io.IOException;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.BooleanSupplier;

/**
 * The Arrow Flight SQL side of a session: the bearer token it is known by, the cache of results
 * the frontend materialized itself, and the result the last request left on the backends.
 *
 * <p>Arrow Flight SQL has no connection in the MySQL sense: every gRPC call of a session may
 * arrive on its own thread, and nothing in the transport serializes them. {@link #runCommand}
 * does, so that a session's {@link ConnectContext}, which is not thread-safe, is only ever used
 * by one command at a time.
 *
 * <p>Nor does a query end where the frontend's command does. The client pulls the results from the
 * backends by itself (DoGet), and the frontend hears nothing of it -- not when it starts, not when
 * it is done -- so a query may still be running on the backends while the session runs its next
 * command here. Two things of a request therefore outlive the command that made them, and the
 * contract for both is that the command stream owns them and nothing else does: the result a
 * statement materialized on this frontend, cached on the channel until the client's DoGet takes it
 * or the next request drops it; and the {@link BackendResult} of a query whose rows stay on the
 * backends.
 *
 * <p>Most such results are closed by the command that left them, as soon as it has what it answers
 * the client with ({@link #endRequest}). One that the backends still need this frontend for stays
 * open, and the frontend has no signal for the moment they are done with it. The next request
 * stands in for that moment ({@link #beginRequest}), as it has since #62259; when none comes, the
 * timeout checker closes the result by its own deadline ({@link #onIdle}), and so does teardown
 * ({@link #tearDown}). They may do so at the same time: closing takes effect once. Teardown does
 * not wait for a running command, so a query may leave its result after teardown looked for one;
 * it is then closed on the spot by the command that ran it ({@link #acceptBackendResult}), since
 * nothing would close it later.
 */
public class FlightProtocolAdapter implements ProtocolAdapter {
    private static final Logger LOG = LogManager.getLogger(FlightProtocolAdapter.class);

    private static final long MAX_PREPARED_PARAMETER_BYTES = 16L * 1024 * 1024;

    private final String peerIdentity;
    private final FlightSqlChannel channel = new FlightSqlChannel();
    // Commands use their session lock; the map monitor also lets teardown drop bindings without waiting.
    private final Map<String, PreparedQuery> preparedQueries = new HashMap<>();
    private long preparedParameterBytes;
    private PreparedUpload activePreparedUpload;
    private String runningQuery;
    // The result the last request left on the backends, null when it left none. A request leaves one
    // at most: a query that is not its last statement is refused (finishStatement). Only a command of
    // the session replaces it; the timeout checker and teardown read it without the command lock.
    private volatile BackendResult requestResult;
    // Whether the session has been torn down (tearDown). Set before requestResult is read there, and
    // read after requestResult is set in acceptBackendResult, so that at least one of the two sees a
    // result that is left meanwhile. Read at the entry of every command as well.
    private volatile boolean closed = false;
    // Serializes the commands of this session, see runCommand.
    private final ReentrantLock commandLock = new ReentrantLock();

    public FlightProtocolAdapter(String peerIdentity) {
        this.peerIdentity = peerIdentity;
    }

    /** The Arrow Flight SQL side of {@code ctx}; throws if the connection speaks another protocol. */
    public static FlightProtocolAdapter of(ConnectContext ctx) {
        ProtocolAdapter adapter = ctx.getProtocolAdapter();
        if (adapter instanceof FlightProtocolAdapter) {
            return (FlightProtocolAdapter) adapter;
        }
        throw new IllegalStateException("not an Arrow Flight SQL connection: "
                + (adapter == null ? "no protocol adapter" : adapter.type()));
    }

    @Override
    public ConnectType type() {
        return ConnectType.ARROW_FLIGHT_SQL;
    }

    @Override
    public String remoteHostPortString(ConnectContext ctx) {
        // An Arrow Flight SQL session has no MysqlChannel. The client address is captured when the
        // bearer token is issued (FlightRemoteIpServerStreamTracer) and kept on the context. There is
        // no stable peer port to report: every gRPC call of a session may arrive on its own connection.
        return Strings.isNullOrEmpty(ctx.getRemoteIP())
                ? FlightRemoteIpServerStreamTracer.UNKNOWN_REMOTE_IP : ctx.getRemoteIP();
    }

    /** The bearer token, which is the peer identity of every call of the session. */
    @Override
    public String sessionKey() {
        return peerIdentity;
    }

    @Override
    public TResultSinkType resultSinkType() {
        return TResultSinkType.ARROW_FLIGHT_PROTOCOL;
    }

    @Override
    public FlightResultSender resultSender(ConnectContext ctx) {
        return new FlightResultSender(ctx, this);
    }

    /** The client pulls the rows from the backends with DoGet; GetFlightInfo tells it where they are. */
    @Override
    public ResultDelivery resultDelivery() {
        return ResultDelivery.PULLED;
    }

    /**
     * The SQL cache keeps the result rows in MySQL wire format, which cannot be turned into the
     * Arrow batches a Flight client needs; the cached rows would be wrong for it anyway (object
     * types such as HLL / BITMAP / QUANTILE_STATE were serialized as NULL under
     * return_object_data_as_binary=false). A Flight session always re-executes the query.
     */
    @Override
    public boolean supportsSqlCacheReplay() {
        return false;
    }

    /**
     * The master returns a query result as MySQL wire packets, which cannot be turned into the
     * Arrow batches a Flight client needs. The executor refuses to forward a query rather than
     * let the master build a result set this frontend would discard and answer the client with a
     * synthesized empty success.
     */
    @Override
    public boolean canReplayForwardedQueryResult() {
        return false;
    }

    /**
     * A result this frontend materializes is cached with every column as a Utf8 vector, whatever
     * its type ({@link FlightResultSender}). That is acceptable for the text a SHOW or an EXPLAIN
     * produces, not for a SELECT a client expects typed Arrow data from, so a query the planner
     * could answer here is run on a backend until the sender types its vectors.
     */
    @Override
    public boolean supportsFeSideResult() {
        return false;
    }

    /**
     * The short circuit produces no Arrow result at either end. PointQueryExecutor is not a
     * Coordinator, which alone knows where the rows of a query stay, so it has no
     * {@link BackendResult} to hand over; the backend side cannot be pointed at either, since the
     * lookup rpc serializes with VMysqlResultWriter into PTabletKeyLookupResponse.row_batch and
     * never creates the ArrowFlightResultBlockBuffer that fetch_arrow_flight_schema looks up.
     * Arrow Flight SQL stays on the normal execution path. See #67368.
     */
    @Override
    public boolean supportsShortCircuitPointQuery() {
        return false;
    }

    /**
     * A Flight session does not retry a failed query under a new query id within
     * {@code StmtExecutor.handleQueryWithRetry}, which finalizes a failed attempt before the next
     * one only when this frontend relays the rows. (The replan retry of
     * {@code StmtExecutor.queryRetry} is not asked.)
     */
    @Override
    public boolean canRetryQuery(ConnectContext ctx) {
        return false;
    }

    @Override
    public void beforeStatement(ConnectContext ctx) {
        // Nothing to drop: the statement that leaves a result ends the request, see finishStatement.
    }

    /** The tickets for the rows on the backends are signed, so without a token nobody could pull them. */
    @Override
    public void beforeQuery(ConnectContext ctx) {
        // A follower cannot sign BE result tickets until it replays its first token snapshot.
        // Reject the query before OUTFILE can delete existing files or the coordinator dispatches fragments.
        // Ticket issuance reads the snapshot again to pick up any token rotation during execution.
        if (ctx.getEnv().getTokenManager().getSnapshot() == null) {
            throw new IllegalStateException("Flight signing token is not ready");
        }
    }

    @Override
    public void acceptBackendResult(ConnectContext ctx, BackendResult result) {
        requestResult = result;
        if (closed && result.needsFrontend()) {
            // The session was torn down while the query was being dispatched. It runs no next request,
            // and the timeout checker no longer sees it.
            closeQuietly(result);
        }
    }

    /**
     * The master's response is consumed here as a status and, for a SHOW, a result set (see
     * {@link #carryForwardedOutcome}); it is never replayed to the client as packets, so the
     * master needs to know nothing about the client.
     */
    @Override
    public void fillForwardRequest(ConnectContext ctx, TMasterOpRequest request) {
    }

    /**
     * Every Flight SQL session teardown path - the idle timeout (wait_timeout), CloseSession, a
     * KILL CONNECTION from another connection - reaches here through the pool's
     * unregisterConnection. The channel-cached Arrow results go first, then the session is closed
     * for good ({@link #tearDown}).
     */
    @Override
    public void releaseSession(ConnectContext ctx) {
        try {
            channel.close();
        } catch (Throwable t) {
            // RootAllocator.close() marks the allocator closed before it reports outstanding
            // bytes. The error is actionable, but session teardown must still release the
            // coordinator, transaction and pool bookkeeping. The peer identity IS the bearer
            // token, so it is logged as a masked id, the same one the sessions manager uses.
            LOG.warn("failed to close Flight SQL channel while unregistering connection {}, peer identity {}",
                    ctx.getConnectionId(), TokenMasker.tokenId(peerIdentity), t);
        }
        tearDown();
    }

    /**
     * A statement forwarded to the master has its outcome carried into this session here, the
     * way {@code MysqlProtocolAdapter.finishCommand} replays it to a MySQL client. And of the
     * statements of one request only the last may produce a result: the FlightInfo returned for
     * the request describes exactly one, wherever it is. A result this frontend cached and one
     * left on the backends count the same -- the endpoints of two queries in one FlightInfo would
     * be read as the partitions of one result, and a query before a SET would have its endpoints
     * dropped for the SET's status.
     */
    @Override
    public boolean finishStatement(ConnectContext ctx, StmtExecutor executor, int stmtIndex, int stmtCount)
            throws IOException {
        if (executor.hasForwardedToMaster()) {
            carryForwardedOutcome(ctx, executor);
        }
        Preconditions.checkState(channel.resultNum() <= 1);
        BackendResult backendResult = requestResult;
        // A statement that succeeded produced a result when it cached one on the channel or left
        // one on the backends for the client to pull; one that failed produced none, and the
        // request stops with the statement's own error.
        boolean producedResult = ctx.getState().getStateType() != QueryState.MysqlStateType.ERR
                && (channel.resultNum() == 1 || backendResult != null);
        if (producedResult && stmtIndex != stmtCount - 1) {
            String errMsg = "Only be one stmt that returns the result and it is at the end. "
                    + "stmts.size(): " + stmtCount;
            LOG.warn(errMsg);
            if (backendResult != null) {
                // Nobody will pull this result: stop the query on the backends now rather than
                // leave it to the BE's result buffer timer (execution_timeout + 5s). A result this
                // frontend cached (a forwarded SHOW's) has nothing to cancel.
                backendResult.cancel(new Status(TStatusCode.CANCELLED, errMsg));
            }
            ctx.getState().setError(ErrorCode.ERR_ARROW_FLIGHT_SQL_MUST_ONLY_RESULT_STMT, errMsg);
            ctx.getState().setErrType(QueryState.ErrType.OTHER_ERR);
            return false;
        }
        return true;
    }

    // The master answers a forwarded statement with its status and, for a SHOW, its rows. Without
    // this a forwarded statement leaves ctx.getState() at the OK that executeQuery() set with
    // reset() and leaves the FlightSqlChannel empty, so DorisFlightSqlProducer answers with
    // addOKResult()'s synthesized StatusResult=0 -- reporting success for a statement that failed
    // on the master, and an empty status row instead of the rows a forwarded SHOW produced.
    @VisibleForTesting
    void carryForwardedOutcome(ConnectContext ctx, StmtExecutor executor) throws IOException {
        if (executor.getProxyStatusCode() != 0) {
            // The master rejected the statement, e.g. CREATE TABLE on a table that already exists.
            // TMasterOpResult carries the master's error code as a plain int and ErrorCode has no
            // reverse lookup, so the master's code travels in the message instead.
            String errMsg = "forwarded statement failed on master FE, error code: "
                    + executor.getProxyStatusCode() + ", error message: " + executor.getProxyErrMsg();
            LOG.warn(errMsg);
            ctx.getState().setError(ErrorCode.ERR_UNKNOWN_ERROR, errMsg);
            return;
        }
        // Set exactly when the forwarded statement produced rows: proxyExecute() fills
        // TMasterOpResult.resultSet from getProxyShowResultSet(). A forwarded DDL produces none,
        // and the synthesized StatusResult=0 is the right answer for it.
        ShowResultSet resultSet = executor.getShowResultSet();
        if (resultSet != null) {
            executor.sendResultSet(resultSet);
        }
    }

    @Override
    public void afterStatement(ConnectContext ctx) {
        // The channel keeps the statement's result until the client pulls it with DoGet, and the
        // next statement resets it; nothing to drop here.
    }

    @Override
    public void closeConnection(ConnectContext ctx) {
        // Releases the channel, a result still open on the backends and the transaction of the session.
        ctx.getConnectScheduler().getConnectPoolMgr().unregisterConnection(ctx);
    }

    public FlightSqlChannel getChannel() {
        return channel;
    }

    public void addPreparedQuery(String preparedStatementId, PreparedQuery preparedQuery) {
        synchronized (preparedQueries) {
            if (closed) {
                throw CallStatus.UNAUTHENTICATED.withDescription("The Flight SQL session was closed")
                        .toRuntimeException();
            }
            preparedQueries.put(preparedStatementId, preparedQuery);
        }
    }

    public PreparedQuery getPreparedQuery(String preparedStatementId) {
        synchronized (preparedQueries) {
            return preparedQueries.get(preparedStatementId);
        }
    }

    public void removePreparedQuery(String preparedStatementId) {
        synchronized (preparedQueries) {
            PreparedQuery removed = preparedQueries.remove(preparedStatementId);
            if (removed != null) {
                preparedParameterBytes -= removed.parameterBytes;
                if (activePreparedUpload != null && activePreparedUpload.prepared == removed) {
                    activePreparedUpload.cancel(CallStatus.CANCELLED.withDescription("Prepared statement was closed"));
                }
            }
        }
    }

    public PreparedUpload openPreparedUpload(String id, PreparedQuery prepared) {
        synchronized (preparedQueries) {
            requireCurrentBinding(id, prepared, prepared.bindingVersion);
            // Limit in-flight buffers before reading any batch. The retained-value budget applies after upload.
            if (activePreparedUpload != null) {
                throw CallStatus.RESOURCE_EXHAUSTED.withDescription("A parameter upload is already in progress")
                        .toRuntimeException();
            }
            PreparedUpload upload = new PreparedUpload(prepared, beginPreparedBinding(id, prepared));
            activePreparedUpload = upload;
            return upload;
        }
    }

    @VisibleForTesting
    public long beginPreparedBinding(String id, PreparedQuery prepared) {
        synchronized (preparedQueries) {
            requireCurrentBinding(id, prepared, prepared.bindingVersion);
            // A failed rebind must leave the handle unbound, even if the client disconnects mid-upload.
            preparedParameterBytes -= prepared.parameterBytes;
            prepared.parameterBytes = 0;
            prepared.parameters = null;
            prepared.boundMetadata = null;
            return ++prepared.bindingVersion;
        }
    }

    public void requireCurrentBinding(String id, PreparedQuery prepared, long version) {
        synchronized (preparedQueries) {
            if (closed || preparedQueries.get(id) != prepared || prepared.bindingVersion != version) {
                throw CallStatus.CANCELLED.withDescription("Prepared statement binding was superseded or closed")
                        .toRuntimeException();
            }
        }
    }

    @VisibleForTesting
    public void completePreparedBinding(String id, PreparedQuery prepared, long version,
            List<Literal> parameters, QueryMetadata metadata) {
        completePreparedBinding(id, prepared, version, parameters, metadata, null);
    }

    public void completePreparedBinding(String id, PreparedQuery prepared, long version,
            List<Literal> parameters, QueryMetadata metadata, UploadDeadline deadline) {
        long bytes = parameters.size() * 128L;
        for (Literal parameter : parameters) {
            if (parameter.getValue() instanceof String) {
                bytes += 2L * ((String) parameter.getValue()).length();
            }
        }
        synchronized (preparedQueries) {
            requireCurrentBinding(id, prepared, version);
            // A per-upload limit alone does not bound the values retained across handles in a session.
            long retainedBytes = preparedParameterBytes - prepared.parameterBytes + bytes;
            if (retainedBytes > MAX_PREPARED_PARAMETER_BYTES) {
                throw CallStatus.RESOURCE_EXHAUSTED.withDescription(
                        "Prepared query parameters exceed the 16 MiB session limit").toRuntimeException();
            }
            // Analysis can consume the remaining budget. Never publish a timed-out row.
            if (deadline != null) {
                deadline.remainingNanos();
            }
            prepared.parameters = ImmutableList.copyOf(parameters);
            prepared.parameterBytes = bytes;
            preparedParameterBytes = retainedBytes;
            prepared.boundMetadata = metadata;
        }
    }

    public void setRunningQuery(String runningQuery) {
        this.runningQuery = runningQuery;
    }

    public String getRunningQuery() {
        return runningQuery;
    }

    /** The result the last request, or the one that is running, left on the backends; null when it left none. */
    public BackendResult getRequestResult() {
        return requestResult;
    }

    /**
     * Starts a request of the session: whatever the previous request left behind is dropped. The
     * result it left on the backends is closed now if it still is open -- the previous DoGet is done
     * by the time the next request arrives (#62259) -- and the result it may have cached here and
     * never pulled with DoGet is released.
     */
    public void beginRequest() {
        BackendResult previous = requestResult;
        requestResult = null;
        if (previous != null) {
            closeQuietly(previous);
        }
        channel.reset();
    }

    /**
     * Ends the command of a request, which has all it needs to tell the client where the rows are:
     * the query is released now, the BE buffering its results by itself (#67503), unless the backends
     * still need this frontend for it (see the class comment).
     */
    public void endRequest() {
        BackendResult result = requestResult;
        if (result != null && !result.needsFrontend()) {
            result.close();
        }
    }

    /**
     * Gives up the result of a request that failed after its query was dispatched. No ticket names it,
     * so no DoGet will ever pull it: the query is cancelled on the backends first -- a query still
     * producing would otherwise run on until the BE's result buffer timer (execution_timeout + 5s) --
     * and the result is then closed.
     */
    public void abandonRequest(Status cancelReason) {
        BackendResult result = requestResult;
        if (result == null) {
            return;
        }
        try {
            result.cancel(cancelReason);
        } catch (Throwable t) {
            LOG.warn("failed to cancel deferred arrow flight query {}", DebugUtil.printId(result.queryId()), t);
        }
        closeQuietly(result);
    }

    /**
     * Tears the session down for good: closes a result that the backends still need this frontend for,
     * and drops the prepared statements. Teardown -- CloseSession, KILL, the timeout checker -- does
     * not wait for the command that may be running: that command closes the result it still leaves
     * ({@link #endRequest}, {@link #acceptBackendResult}), and a command that was waiting for the
     * session does not run on it ({@link #callCommand}). Reached through the pool's
     * unregisterConnection.
     */
    public void tearDown() {
        closed = true;
        synchronized (preparedQueries) {
            preparedQueries.clear();
            preparedParameterBytes = 0;
            if (activePreparedUpload != null) {
                activePreparedUpload.cancel(CallStatus.CANCELLED.withDescription("The Flight SQL session was closed"));
            }
        }
        BackendResult result = requestResult;
        if (result != null && result.needsFrontend()) {
            closeQuietly(result);
        }
    }

    /**
     * Closes a result that the backends still need this frontend for once its own bound has passed,
     * without killing the session. The bound is Config.arrow_flight_deferred_query_idle_timeout_second
     * (0 disables it) floored at the execution timeout the query runs with -- the client may still be
     * pulling its results from the BE, which still needs the batch split source the coordinator holds.
     * It counts from the query's own start, not from the session's last command: a session option or a
     * metadata request that came since neither finished the query nor may keep its coordinator alive
     * for another bound. A Flight client that opens a session per query and never closes it would
     * otherwise pin each such query's query queue slot and query registration until wait_timeout (8h by
     * default).
     */
    @Override
    public void onIdle(ConnectContext ctx, long nowMs) {
        BackendResult result = requestResult;
        int configTimeoutS = Config.arrow_flight_deferred_query_idle_timeout_second;
        if (result == null || !result.needsFrontend() || !result.isOpen() || configTimeoutS <= 0) {
            return;
        }
        long deferredMs = nowMs - result.startTimeMs();
        long boundMs = Math.max(configTimeoutS, result.execTimeoutS()) * 1000L;
        if (deferredMs > boundMs) {
            LOG.warn("release deferred arrow flight query {} of idle connection, connectionId: {}, remote: {}, "
                            + "deferred for: {}ms, bound: {}ms",
                    DebugUtil.printId(result.queryId()), ctx.getConnectionId(), remoteHostPortString(ctx),
                    deferredMs, boundMs);
            closeQuietly(result);
        }
    }

    // For whoever is not the command that left the result: its failure to release the query is not theirs.
    private static void closeQuietly(BackendResult result) {
        try {
            result.close();
        } catch (Throwable t) {
            LOG.warn("failed to finalize deferred arrow flight executor", t);
        }
    }

    /** One monotonic budget for both command waits, the stream read and publishing a binding. */
    public final class UploadDeadline {
        private final long endNanos;
        private final BooleanSupplier cancelled;

        public UploadDeadline(long timeoutNanos, BooleanSupplier cancelled) {
            this.endNanos = System.nanoTime() + timeoutNanos;
            this.cancelled = cancelled;
        }

        public long remainingNanos() {
            if (closed || cancelled.getAsBoolean()) {
                throw CallStatus.CANCELLED.withDescription("Prepared parameter upload cancelled").toRuntimeException();
            }
            long remaining = endNanos - System.nanoTime();
            if (remaining <= 0) {
                throw CallStatus.TIMED_OUT.withDescription("Prepared parameter upload timed out").toRuntimeException();
            }
            return remaining;
        }

        public <T> T call(ConnectContext ctx, SessionCommand<T, RuntimeException> command) {
            // CloseSession does not acquire the command lock. Observe cancellation even if a long
            // query still owns it, without interrupting that query or a planner running on this worker.
            try {
                while (!commandLock.tryLock(Math.min(remainingNanos(), TimeUnit.MILLISECONDS.toNanos(100)),
                        TimeUnit.NANOSECONDS)) {
                    // Recheck the remaining budget and cancellation on each wait.
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw CallStatus.CANCELLED.withCause(e).toRuntimeException();
            }
            return callLocked(ctx, () -> {
                remainingNanos();
                return command.call();
            });
        }
    }

    /** Release session admission before the terminal DoPut callback lets the client retry. */
    public final class PreparedUpload implements AutoCloseable {
        private final PreparedQuery prepared;
        private final long version;
        private Thread reader;
        private CallStatus failure;

        private PreparedUpload(PreparedQuery prepared, long version) {
            this.prepared = prepared;
            this.version = version;
        }

        public int parameterCount() {
            return prepared.getParameterSchema().getFields().size();
        }

        public PreparedQuery prepared() {
            return prepared;
        }

        public long version() {
            return version;
        }

        public synchronized void startReading() {
            if (failure != null) {
                throw failure.toRuntimeException();
            }
            reader = Thread.currentThread();
        }

        public synchronized void finishReading() {
            reader = null;
            if (failure != null) {
                // Consume our wakeup before returning this worker to Arrow's executor.
                Thread.interrupted();
                throw failure.toRuntimeException();
            }
        }

        public synchronized void timeOut() {
            if (reader != null) {
                cancel(CallStatus.TIMED_OUT.withDescription("Prepared parameter upload timed out"));
            }
        }

        private synchronized void cancel(CallStatus reason) {
            if (failure == null) {
                failure = reason;
                if (reader != null) {
                    // Arrow's server-side next() waits on an interruptible queue. The RPC worker
                    // closes the stream with its acknowledgement after that read unwinds.
                    reader.interrupt();
                }
            }
        }

        @Override
        public void close() {
            synchronized (preparedQueries) {
                if (activePreparedUpload == this) {
                    activePreparedUpload = null;
                }
            }
        }
    }

    /** Different SQL types can share one Arrow encoding, for example STRING and IPv4. */
    public record ParameterMetadata(Schema schema, List<DataType> types) {
        public static final ParameterMetadata EMPTY = new ParameterMetadata(new Schema(List.of()), List.of());

        public ParameterMetadata {
            types = List.copyOf(types);
        }
    }

    /** A null result means only execution can tell the output schema. Input metadata is still available. */
    public record QueryMetadata(Schema result, ParameterMetadata inputs) {
    }

    /**
     * A prepared statement of the session: its SQL, the namespace it was prepared in, and the result
     * schema advertised by Prepare. Parameterized queries also track the schema analyzed with
     * the latest binding, since the type of a result such as SELECT ? is determined by its input.
     */
    public static final class PreparedQuery {
        private final String sql;
        private final QueryMetadata metadata;
        private String catalog;
        private String database;
        private List<Literal> parameters;
        private QueryMetadata boundMetadata;
        private long bindingVersion;
        private long parameterBytes;

        public PreparedQuery(String sql, QueryMetadata metadata, String catalog, String database) {
            this.sql = sql;
            this.metadata = metadata;
            this.catalog = catalog;
            this.database = database;
        }

        public String getSql() {
            return sql;
        }

        public QueryMetadata getMetadata() {
            return metadata;
        }

        public Schema getSchema() {
            return metadata.result();
        }

        public Schema getParameterSchema() {
            return metadata.inputs().schema();
        }

        public List<Literal> getParameters() {
            return parameters;
        }

        public QueryMetadata getBoundMetadata() {
            return boundMetadata;
        }

        // Unqualified names in the SQL resolve against the session's namespace, so the schema holds
        // only where it was told.
        public boolean isPreparedIn(String catalog, String database) {
            return Objects.equals(this.catalog, catalog) && Objects.equals(this.database, database);
        }

        // A USE or SWITCH of the statement itself moves its namespace with it.
        public void rebind(String catalog, String database) {
            this.catalog = catalog;
            this.database = database;
        }
    }

    /** The body of a command run by {@link #runCommand}. */
    @FunctionalInterface
    public interface SessionAction<E extends Exception> {
        void run() throws E;
    }

    /** The body of a command run by {@link #callCommand}. */
    @FunctionalInterface
    public interface SessionCommand<T, E extends Exception> {
        T call() throws E;
    }

    /**
     * Runs one command of the session, and no other one at the same time: a statement, a prepared
     * statement action, a DoGet of a frontend-side result, a metadata request, a session option
     * action. The session's {@link ConnectContext} is the thread's current context while the
     * command runs, and the command counts as activity of the session's client: wait_timeout starts
     * over, for a command that runs no statement as much as for one that does. A command that
     * finds another one still running waits for it up to the session's execution timeout and then
     * fails with {@code UNAVAILABLE} instead of running concurrently on the same context.
     *
     * <p>Session teardown (CloseSession, KILL, the timeout checker) does not go through here and
     * does not wait for the running command ({@link #tearDown}); a command that gets its turn
     * after teardown fails with {@code UNAUTHENTICATED}, as any later call of the session would.
     */
    public <E extends Exception> void runCommand(ConnectContext ctx, SessionAction<E> action) throws E {
        this.<Void, E>callCommand(ctx, () -> {
            action.run();
            return null;
        });
    }

    /** {@link #runCommand} for a command that returns a value. */
    public <T, E extends Exception> T callCommand(ConnectContext ctx, SessionCommand<T, E> command) throws E {
        acquireCommandLock(ctx);
        return callLocked(ctx, command);
    }

    private <T, E extends Exception> T callLocked(ConnectContext ctx, SessionCommand<T, E> command) throws E {
        ConnectContext previous = ConnectContext.get();
        try {
            if (closed) {
                throw CallStatus.UNAUTHENTICATED.withDescription(String.format("this Arrow Flight SQL session "
                        + "was closed, connection id: %d; reconnect to run further commands", ctx.getConnectionId()))
                        .toRuntimeException();
            }
            ctx.refreshStartTime();
            ctx.setThreadLocalInfo();
            return command.call();
        } finally {
            if (previous == null) {
                ConnectContext.remove();
            } else {
                previous.setThreadLocalInfo();
            }
            commandLock.unlock();
        }
    }

    private void acquireCommandLock(ConnectContext ctx) {
        // Wait as long as the running command is allowed to run: for a synchronous load statement
        // that is max(insert_timeout, query_timeout), the bound the timeout checker applies to it.
        long waitS = ctx.getExecTimeoutS();
        boolean locked;
        try {
            locked = commandLock.tryLock(waitS, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            LOG.warn("interrupted while waiting for the running command of Arrow Flight SQL connection {}",
                    ctx.getConnectionId());
            throw CallStatus.CANCELLED.withDescription("interrupted while waiting for the previous command of "
                    + "this Arrow Flight SQL session to finish").withCause(e).toRuntimeException();
        }
        if (!locked) {
            LOG.warn("a command of Arrow Flight SQL connection {} gave up after waiting {}s for the running one",
                    ctx.getConnectionId(), waitS);
            throw CallStatus.UNAVAILABLE.withDescription(String.format("another command of this Arrow Flight SQL "
                    + "session is still running after %d seconds, connection id: %d", waitS, ctx.getConnectionId()))
                    .toRuntimeException();
        }
    }
}
