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

package org.apache.doris.mysql.protocol;

import org.apache.doris.analysis.StatementBase;
import org.apache.doris.analysis.UserIdentity;
import org.apache.doris.catalog.DatabaseIf;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.MysqlColType;
import org.apache.doris.catalog.TableIf;
import org.apache.doris.common.AnalysisException;
import org.apache.doris.common.AuthenticationException;
import org.apache.doris.common.ConnectionException;
import org.apache.doris.common.ErrorCode;
import org.apache.doris.common.ErrorReport;
import org.apache.doris.common.Pair;
import org.apache.doris.common.UserException;
import org.apache.doris.datasource.InternalCatalog;
import org.apache.doris.mysql.CachingSha2PasswordExchange;
import org.apache.doris.mysql.MysqlChannel;
import org.apache.doris.mysql.MysqlCommand;
import org.apache.doris.mysql.MysqlHandshakePacket;
import org.apache.doris.mysql.MysqlProto;
import org.apache.doris.mysql.MysqlSerializer;
import org.apache.doris.mysql.MysqlServerStatusFlag;
import org.apache.doris.mysql.privilege.Auth;
import org.apache.doris.mysql.privilege.AuthenticationProtocol;
import org.apache.doris.nereids.StatementContext;
import org.apache.doris.nereids.glue.LogicalPlanAdapter;
import org.apache.doris.nereids.trees.expressions.Cast;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.Placeholder;
import org.apache.doris.nereids.trees.expressions.literal.VarBinaryLiteral;
import org.apache.doris.nereids.trees.plans.PlaceholderId;
import org.apache.doris.nereids.trees.plans.commands.ExecuteCommand;
import org.apache.doris.nereids.trees.plans.commands.PrepareCommand;
import org.apache.doris.nereids.types.StringType;
import org.apache.doris.nereids.types.VarcharType;
import org.apache.doris.qe.AuditLogHelper;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.qe.ConnectContextUtil;
import org.apache.doris.qe.ConnectProcessor;
import org.apache.doris.qe.PreparedStatementContext;
import org.apache.doris.qe.QeProcessorImpl;
import org.apache.doris.qe.QueryAuditPolicy;
import org.apache.doris.qe.StmtExecutor;
import org.apache.doris.thrift.TMasterOpRequest;
import org.apache.doris.thrift.TMasterOpResult;
import org.apache.doris.thrift.TUniqueId;

import com.google.common.base.Preconditions;
import com.google.common.base.Strings;
import com.google.common.collect.Lists;
import org.apache.commons.codec.digest.DigestUtils;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.channels.AsynchronousCloseException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.function.Supplier;
import java.util.function.UnaryOperator;

/**
 * Process one mysql connection, receive one packet, process, send one packet.
 */
public class MysqlConnectProcessor extends ConnectProcessor {
    private static final Logger LOG = LogManager.getLogger(MysqlConnectProcessor.class);
    private static final int CURSOR_TYPE_READ_ONLY = 0x01;

    private ByteBuffer packetBuf;

    public MysqlConnectProcessor(ConnectContext context) {
        super(context);
    }

    // COM_INIT_DB: change current database of this session.
    private void handleInitDb() {
        String fullDbName = new String(packetBuf.array(), 1, packetBuf.limit() - 1);
        handleInitDb(fullDbName);
    }

    private void handleStmtClose() {
        packetBuf = packetBuf.order(ByteOrder.LITTLE_ENDIAN);
        int stmtId = packetBuf.getInt();
        handleStmtClose(stmtId);
    }

    private void handleStmtReset() {
        packetBuf = packetBuf.order(ByteOrder.LITTLE_ENDIAN);
        int stmtId = packetBuf.getInt();
        handleStmtResetById(stmtId);
    }

    protected void handleStmtResetById(int stmtId) {
        PreparedStatementContext prepared = ctx.getPreparedStementContext(String.valueOf(stmtId));
        if (prepared == null) {
            ctx.getState().setError(ErrorCode.ERR_UNKNOWN_STMT_HANDLER,
                    String.format("Unknown prepared statement handler (%s) given to mysqld_stmt_reset", stmtId));
            return;
        }
        prepared.clearLongData();
        prepared.setEmptyCursorOpen(false);
        ctx.getState().setOk();
    }

    protected void handleStmtClose(int stmtId) {
        if (LOG.isDebugEnabled()) {
            LOG.debug("close stmt id: {}", stmtId);
        }
        ConnectContext.get().removePrepareStmt(String.valueOf(stmtId));
        // No response packet is sent back to the client, see
        // https://dev.mysql.com/doc/dev/mysql-server/latest/page_protocol_com_stmt_close.html
        ctx.getState().setNoop();
    }

    private void handleSendLongData() {
        // This command never has a response, including when the upload fails. Report a known
        // statement's upload error on EXECUTE instead, otherwise the connection gets out of sync.
        ctx.getState().setNoop();
        packetBuf.order(ByteOrder.LITTLE_ENDIAN);
        if (packetBuf.remaining() < Integer.BYTES) {
            return;
        }
        int stmtId = packetBuf.getInt();
        PreparedStatementContext prepared = ctx.getPreparedStementContext(String.valueOf(stmtId));
        if (prepared == null) {
            return;
        }
        if (packetBuf.remaining() < Short.BYTES) {
            prepared.setLongDataError("Missing parameter index in COM_STMT_SEND_LONG_DATA");
            return;
        }
        int parameter = Short.toUnsignedInt(packetBuf.getShort());
        prepared.appendLongData(parameter, packetBuf, ctx.getSessionVariable().getMaxAllowedPacket());
    }

    private String getPacket() {
        byte[] bytes = packetBuf.array();
        StringBuilder printB = new StringBuilder();
        for (byte b : bytes) {
            if (Character.isLetterOrDigit((char) b & 0xFF)) {
                char x = (char) b;
                printB.append(x);
            } else {
                printB.append("0x" + Integer.toHexString(b & 0xFF));
            }
            printB.append(" ");
        }
        return printB.toString().substring(0, 200);
    }

    private void debugPacket() {
        if (LOG.isDebugEnabled()) {
            LOG.debug("debug packet {}", getPacket());
        }
    }

    private String getHexStr(ByteBuffer packetBuf) {
        byte[] bytes = packetBuf.array();
        StringBuilder hex = new StringBuilder();
        for (int i = packetBuf.position(); i < packetBuf.limit(); ++i) {
            hex.append(String.format("%02X ", bytes[i]));
        }
        return hex.toString();
    }

    private static boolean isNull(byte[] bitmap, int position) {
        return (bitmap[position / 8] & (1 << (position & 7))) != 0;
    }

    protected void handleExecute(PrepareCommand prepareCommand, long stmtId, PreparedStatementContext prepCtx,
            ByteBuffer packetBuf, TUniqueId queryId) {
        MysqlProtocolAdapter.of(ctx).beginPreparedExecute(prepCtx);
        int paramCount = prepareCommand.placeholderCount();
        LOG.debug("execute prepared statement {}, paramCount {}", stmtId, paramCount);
        ExecuteCommand auditedExecute = null;
        try {
            if (prepCtx.getLongDataError() != null) {
                ctx.getState().setError(ErrorCode.ERR_UNKNOWN_ERROR, prepCtx.getLongDataError());
                if (QueryAuditPolicy.isAlwaysOn()) {
                    auditExecute(null, prepCtx);
                }
                return;
            }
            ctx.getProtocolAdapter().beforeStatement(ctx);
            StatementContext statementContext = prepCtx.getStatementContext();
            if (!ctx.isProxy()) {
                // An empty buffer still identifies a zero-parameter COM_STMT_EXECUTE when forwarding.
                MysqlProtocolAdapter.of(ctx).setPrepareExecuteBuffer(packetBuf.duplicate());
            }
            if (paramCount > 0) {
                if (LOG.isDebugEnabled()) {
                    LOG.debug("execute param buf: {}, array: {}", packetBuf, getHexStr(packetBuf));
                }
                byte[] nullbitmapData = new byte[(paramCount + 7) / 8];
                packetBuf.get(nullbitmapData);
                // new_params_bind_flag
                boolean hasNewParameterTypes = packetBuf.get() != 0;
                if (hasNewParameterTypes) {
                    List<Placeholder> typedPlaceholders = new ArrayList<>();
                    // parse params's types
                    for (int i = 0; i < paramCount; ++i) {
                        int typeCode = packetBuf.getChar();
                        LOG.debug("code {}", typeCode);
                        // assign type to placeholders
                        typedPlaceholders.add(
                                prepareCommand.getPlaceholders().get(i).withNewMysqlColType(typeCode));
                    }
                    // rewrite with new prepared statment with type info in placeholders
                    prepCtx.command = prepareCommand.withPlaceholders(typedPlaceholders);
                    prepareCommand = (PrepareCommand) prepCtx.command;
                }
                // The master prepares each forwarded EXECUTE again without connection-local state.
                // Include cached parameter types and inline uploaded values so it can bind independently.
                MysqlSerializer forwarded = prepCtx.hasLongData() || !hasNewParameterTypes
                        ? MysqlSerializer.newInstance() : null;
                if (forwarded != null) {
                    for (int i = 0; i < paramCount; ++i) {
                        if (prepCtx.hasLongData(i)) {
                            nullbitmapData[i / 8] &= ~(1 << (i & 7));
                        }
                    }
                    forwarded.writeBytes(nullbitmapData);
                    forwarded.writeInt1(1);
                    for (Placeholder placeholder : prepareCommand.getPlaceholders()) {
                        forwarded.writeInt2(placeholder.getMysqlTypeCode());
                    }
                }
                // parse param data
                for (int i = 0; i < paramCount; ++i) {
                    PlaceholderId exprId = prepareCommand.getPlaceholders().get(i).getPlaceholderId();
                    if (isNull(nullbitmapData, i)) {
                        statementContext.getIdToPlaceholderRealExpr().put(exprId,
                                    new org.apache.doris.nereids.trees.expressions.literal.NullLiteral());
                        continue;
                    }
                    MysqlColType type = prepareCommand.getPlaceholders().get(i).getMysqlColType();
                    boolean isUnsigned = prepareCommand.getPlaceholders().get(i).isUnsigned();
                    byte[] longData = prepCtx.getLongData(i);
                    Expression l;
                    if (longData != null) {
                        switch (type) {
                            case MYSQL_TYPE_STRING:
                            case MYSQL_TYPE_VARSTRING:
                            case MYSQL_TYPE_VARCHAR:
                            case MYSQL_TYPE_TINY_BLOB:
                            case MYSQL_TYPE_MEDIUM_BLOB:
                            case MYSQL_TYPE_LONG_BLOB:
                            case MYSQL_TYPE_BLOB:
                                break;
                            default:
                                throw new AnalysisException("Invalid MySQL type for long data: " + type);
                        }
                        MysqlSerializer value = MysqlSerializer.newInstance();
                        value.writeLenEncodedBytes(longData);
                        l = MysqlBinaryParameters.getLiteralByMysqlType(type, isUnsigned, value.toByteBuffer());
                        forwarded.writeBytes(value.toArray());
                    } else {
                        int start = packetBuf.position();
                        l = MysqlBinaryParameters.getLiteralByMysqlType(type, isUnsigned, packetBuf);
                        if (forwarded != null) {
                            forwarded.writeBytes(packetBuf.array(), packetBuf.arrayOffset() + start,
                                    packetBuf.position() - start);
                        }
                    }
                    // A string wire type still has string semantics, including in predicates. BE can
                    // cast its original bytes to a string without the lossy Java UTF-8 decoding.
                    if (l instanceof VarBinaryLiteral binary) {
                        switch (type) {
                            case MYSQL_TYPE_STRING:
                            case MYSQL_TYPE_VARSTRING:
                                l = new Cast(binary, StringType.INSTANCE);
                                break;
                            case MYSQL_TYPE_VARCHAR:
                                l = new Cast(binary,
                                        VarcharType.createVarcharType(((byte[]) binary.getValue()).length));
                                break;
                            default:
                                break;
                        }
                    }
                    statementContext.getIdToPlaceholderRealExpr().put(exprId, l);
                }
                if (forwarded != null && !ctx.isProxy()) {
                    MysqlProtocolAdapter.of(ctx).setPrepareExecuteBuffer(forwarded.toByteBuffer());
                }
            }
            ExecuteCommand executeStmt = new ExecuteCommand(String.valueOf(stmtId), prepareCommand, statementContext);
            // TODO set real origin statement
            if (LOG.isDebugEnabled()) {
                LOG.debug("executeStmt {}", executeStmt);
            }
            StatementBase stmt = new LogicalPlanAdapter(executeStmt, statementContext);
            stmt.setOrigStmt(prepareCommand.getOriginalStmt());
            executor = new StmtExecutor(ctx, stmt, true);
            ctx.setExecutor(executor);
            try {
                if (null != queryId) {
                    executor.execute(queryId);
                } else {
                    executor.execute();
                }
            } finally {
                finishExecution(prepCtx);
            }
            auditedExecute = executeStmt;
        } catch (UserException e) {
            ctx.getState().setError(e.getMysqlErrorCode(), e.getMessage());
        } catch (Throwable e) {
            // Catch all throwable.
            // If reach here, maybe doris bug.
            LOG.warn("Process one query failed because unknown reason: ", e);
            ctx.getState().setError(ErrorCode.ERR_UNKNOWN_ERROR,
                    e.getClass().getSimpleName() + ", msg: " + e.getMessage());
        } finally {
            prepCtx.clearLongData();
        }
        auditExecute(auditedExecute, prepCtx);
    }

    // See QueryAuditPolicy.shouldAuditPreparedExecute: with query_audit_always_on, the FE that received the
    // COM_STMT_EXECUTE audits it, and the master leaves an execution forwarded to it to that FE.
    private boolean shouldAuditExecute() {
        return QueryAuditPolicy.shouldAuditPreparedExecute(ctx.getSessionVariable().isEnablePreparedStmtAuditLog(),
                ctx.isProxy());
    }

    private void auditExecute(ExecuteCommand executeStmt, PreparedStatementContext prepared) {
        boolean alwaysOn = QueryAuditPolicy.isAlwaysOn();
        if (!shouldAuditExecute() || (executor == null && !alwaysOn)) {
            // When audit log is disabled for prepared statements, still update QPS metrics.
            AuditLogHelper.updateMetrics(ctx);
            return;
        }
        String sqlHash = null;
        if (alwaysOn) {
            sqlHash = prepared.getSqlHash();
            if (sqlHash == null) {
                sqlHash = DigestUtils.md5Hex(Strings.nullToEmpty(prepared.getOriginalSql()));
            }
        }
        if (executor == null) {
            resetAuditStateWithoutExecutor();
        }
        // Audit the template before rendering any bound values.
        Supplier<String> executeDisplay = executeStmt == null || prepared.shouldMaskAuditTemplate()
                ? null : executeStmt::toSql;
        AuditLogHelper.logPreparedAuditLog(ctx, prepared,
                executor == null ? null : executor.getParsedStmt(),
                executor == null ? null : executor.getQueryStatisticsForAuditLog(), sqlHash, executeDisplay);
    }

    private void resetAuditStateWithoutExecutor() {
        // No executor assigned query/statement IDs, so do not retain the previous statement's IDs.
        ctx.resetQueryId();
        ctx.setStmtId(0);
        ctx.setExecutor(null);
        ctx.setEffectiveCloudCluster("");
    }

    /**
     * COM_STMT_EXECUTE has no per-statement close like the one COM_QUERY runs in its finally. An execution that
     * fails after its scans were planned, such as one a scan-level SQL block rule rejects or a prepared
     * INSERT ... SELECT whose transaction fails to begin, never reaches unregisterQuery: the query-finish callbacks
     * its scans registered (releasing a connector read transaction, closing the connector scope) would stay in the
     * registry for good, its connector scope would stay open until the statement's next EXECUTE, and scan nodes left
     * for the statement end would never stop. The context ExecuteCommand ran this execution with is the prepared
     * statement's current one (see PreparedStatementContext#nextStatementContext). Both calls are no-ops for an
     * execution that finished normally, which already unregistered its query and closed its scope.
     */
    private void finishExecution(PreparedStatementContext prepCtx) {
        QeProcessorImpl.INSTANCE.unregisterQuery(ctx.queryId());
        prepCtx.getStatementContext().close();
    }

    // process COM_EXECUTE, parse binary row data
    // https://dev.mysql.com/doc/dev/mysql-server/latest/page_protocol_com_stmt_execute.html
    private void handleExecute() {
        if (LOG.isDebugEnabled()) {
            debugPacket();
        }
        packetBuf = packetBuf.order(ByteOrder.LITTLE_ENDIAN);
        // parse stmt_id, flags, params
        int stmtId = packetBuf.getInt();
        int flags = Byte.toUnsignedInt(packetBuf.get());
        MysqlProtocolAdapter.of(ctx).setCursorFetchRequested((flags & CURSOR_TYPE_READ_ONLY) != 0);
        // iteration_count always 1,
        packetBuf.getInt();
        if (LOG.isDebugEnabled()) {
            LOG.debug("execute prepared statement {}", stmtId);
        }

        ctx.setStartTime();
        // nereids
        PreparedStatementContext preparedStatementContext = ctx.getPreparedStementContext(String.valueOf(stmtId));
        if (preparedStatementContext == null) {
            LOG.warn("No such statement in context, stmtId:{}", stmtId);
            ctx.getState().setError(ErrorCode.ERR_UNKNOWN_STMT_HANDLER,
                    String.format("Unknown prepared statement handler (%s) given to mysqld_stmt_execute", stmtId));
            if (QueryAuditPolicy.isAlwaysOn()) {
                String stmtStr = "EXECUTE `" + Integer.toUnsignedString(stmtId) + "`";
                resetAuditStateWithoutExecutor();
                // The audit label is constructed from the numeric handler ID.
                auditAfterExec(stmtStr, null, null, true, DigestUtils.md5Hex(stmtStr), UnaryOperator.identity());
            }
            return;
        }
        handleExecute(preparedStatementContext.command, stmtId, preparedStatementContext, packetBuf, null);
    }

    @Override
    protected void restoreForwardedClient(TMasterOpRequest request) {
        MysqlProtocolAdapter.of(ctx).restoreFromForwardRequest(ctx, request);
    }

    @Override
    protected void executeForwardedPrepared(StmtExecutor executor, TMasterOpRequest request, TUniqueId queryId)
            throws Exception {
        ctx.setCommand(MysqlCommand.COM_STMT_PREPARE);
        executor.execute();
        ctx.setCommand(MysqlCommand.COM_STMT_EXECUTE);
        String preparedStmtId = executor.getPrepareStmtName();
        PreparedStatementContext preparedStatementContext = ctx.getPreparedStementContext(preparedStmtId);
        if (preparedStatementContext == null) {
            if (LOG.isDebugEnabled()) {
                LOG.debug("Something error, just support nereids preparedStmtId:{}", preparedStmtId);
            }
            throw new RuntimeException("Prepare failed when proxy execute");
        }
        handleExecute(preparedStatementContext.command, Long.parseLong(preparedStmtId), preparedStatementContext,
                ByteBuffer.wrap(request.getPrepareExecuteBuffer()).order(ByteOrder.LITTLE_ENDIAN), queryId);
    }

    @Override
    protected void fillForwardedResponse(TMasterOpRequest request, TMasterOpResult result) {
        if (request.moreResultExists) {
            ctx.getState().serverStatus |= MysqlServerStatusFlag.SERVER_MORE_RESULTS_EXISTS;
        }
        MysqlProtocolAdapter mysqlAdapter = MysqlProtocolAdapter.of(ctx);
        result.setPacket(mysqlAdapter.responsePacket(ctx));
        result.setClientDeprecatedEofApplied(mysqlAdapter.getChannel().clientDeprecatedEOF());
    }

    @Override
    protected List<ByteBuffer> forwardedRows() {
        return MysqlProtocolAdapter.of(ctx).proxyResultPackets();
    }

    protected void handleStmtFetch(int stmtId) {
        PreparedStatementContext prepared = ctx.getPreparedStementContext(String.valueOf(stmtId));
        if (prepared == null) {
            ctx.getState().setError(ErrorCode.ERR_UNKNOWN_STMT_HANDLER,
                    String.format("Unknown prepared statement handler (%s) given to mysqld_stmt_fetch", stmtId));
            return;
        }
        if (!prepared.isEmptyCursorOpen()) {
            ctx.getState().setError(ErrorCode.ERR_STMT_HAS_NO_OPEN_CURSOR,
                    String.format("The statement (%d) has no open cursor.", stmtId));
            return;
        }
        prepared.setEmptyCursorOpen(false);
        ctx.getState().setEof();
        ctx.getState().serverStatus |= MysqlServerStatusFlag.SERVER_STATUS_LAST_ROW_SENT;
    }

    // Process COM_QUERY statement,
    private void handleQuery() throws ConnectionException {
        // convert statement to Java string
        byte[] bytes = packetBuf.array();
        int ending = packetBuf.limit() - 1;
        while (ending >= 1 && bytes[ending] == '\0') {
            ending--;
        }
        String originStmt = new String(bytes, 1, ending, StandardCharsets.UTF_8);

        handleQuery(originStmt);
    }

    private void dispatch() throws IOException {
        int code = packetBuf.get();
        MysqlCommand command = MysqlCommand.fromCode(code);
        if (command == null) {
            ErrorReport.report(ErrorCode.ERR_UNKNOWN_COM_ERROR);
            ctx.getState().setError(ErrorCode.ERR_UNKNOWN_COM_ERROR, "Unknown command(" + code + ")");
            LOG.warn("Unknown command({})", code);
            return;
        }
        if (LOG.isDebugEnabled()) {
            LOG.debug("handle command {}", command);
        }
        ctx.setCommand(command);
        if (ctx.isPasswordResetRequired() && !isAllowedBeforePasswordReset(command)) {
            ctx.getState().setError(ErrorCode.ERR_MUST_CHANGE_PASSWORD,
                    ErrorCode.ERR_MUST_CHANGE_PASSWORD.formatErrorMsg());
            return;
        }
        ctx.setStartTime();
        resolveWorkloadGroupName();

        switch (command) {
            case COM_INIT_DB:
                handleInitDb();
                break;
            case COM_QUIT:
                // COM_QUIT: set killed flag and then return OK packet.
                handleQuit();
                break;
            case COM_QUERY:
            case COM_STMT_PREPARE:
                handleQuery();
                break;
            case COM_STMT_EXECUTE:
                handleExecute();
                break;
            case COM_STMT_FETCH:
                packetBuf.order(ByteOrder.LITTLE_ENDIAN);
                int fetchStmtId = packetBuf.getInt();
                packetBuf.getInt(); // Requested row count; an empty cursor has no rows to return.
                handleStmtFetch(fetchStmtId);
                break;
            case COM_STMT_SEND_LONG_DATA:
                handleSendLongData();
                break;
            case COM_FIELD_LIST:
                handleFieldList();
                break;
            case COM_PING:
                // process COM_PING statement, do nothing, just return one OK packet.
                handlePing();
                break;
            case COM_STATISTICS:
                handleStatistics();
                break;
            case COM_DEBUG:
                handleDebug();
                break;
            case COM_CHANGE_USER:
                handleChangeUser();
                break;
            case COM_STMT_RESET:
                handleStmtReset();
                break;
            case COM_STMT_CLOSE:
                handleStmtClose();
                break;
            case COM_SET_OPTION:
                handleSetOption();
                break;
            case COM_RESET_CONNECTION:
                handleResetConnection();
                break;
            default:
                ctx.getState().setError(ErrorCode.ERR_UNKNOWN_COM_ERROR, "Unsupported command(" + command + ")");
                LOG.warn("Unsupported command(" + command + ")");
                if (command.equals(MysqlCommand.COM_SLEEP)) {
                    LOG.warn("COM_SLEEP packet: [{}]", getPacket());
                }
                break;
        }
    }

    // What a session may send while it still has to set its password; BootstrapPasswordGuard checks the statements.
    private static boolean isAllowedBeforePasswordReset(MysqlCommand command) {
        switch (command) {
            case COM_QUERY:
            case COM_QUIT:
            case COM_PING:
            case COM_CHANGE_USER:
            case COM_RESET_CONNECTION:
            case COM_SET_OPTION:
            case COM_STMT_PREPARE:
            case COM_STMT_EXECUTE:
            case COM_STMT_CLOSE:
            case COM_STMT_RESET:
            case COM_STMT_FETCH:
            case COM_STMT_SEND_LONG_DATA:
                return true;
            default:
                return false;
        }
    }

    private void handleFieldList() throws ConnectionException {
        String tableName = new String(MysqlProto.readNulTerminateString(packetBuf), StandardCharsets.UTF_8);
        handleFieldList(tableName);
    }

    // COM_FIELD_LIST: the column definitions of a table
    @SuppressWarnings("rawtypes")
    protected void handleFieldList(String tableName) throws ConnectionException {
        // Already get command code.
        if (Strings.isNullOrEmpty(tableName)) {
            ctx.getState().setError(ErrorCode.ERR_UNKNOWN_TABLE, "Empty tableName");
            return;
        }
        try {
            // Metadata lookup can fail before a table is locked; return an ERR packet instead of losing the session.
            DatabaseIf db = ctx.getCurrentCatalog().getDbNullable(ctx.getDatabase());
            if (db == null) {
                ctx.getState().setError(ErrorCode.ERR_BAD_DB_ERROR, "Unknown database(" + ctx.getDatabase() + ")");
                return;
            }
            TableIf table = db.getTableNullable(tableName);
            if (table == null) {
                ctx.getState().setError(ErrorCode.ERR_UNKNOWN_TABLE, "Unknown table(" + tableName + ")");
                return;
            }

            table.readLock();
            try {
                MysqlProtocolAdapter.of(ctx).resultSender(ctx)
                        // COM_FIELD_LIST is a metadata statement: it must agree with SHOW COLUMNS, so it serves
                        // the display schema (the nullability the source declares), not the read schema.
                        .sendFieldList(db.getFullName(), table.getName(), table.getBaseSchemaForDisplay());
            } finally {
                table.readUnlock();
            }
            ctx.getState().setEof();
        } catch (Throwable throwable) {
            handleQueryException(throwable, "", null, null);
        }
    }

    private void handleChangeUser() throws IOException {
        // Random bytes generated when creating connection.
        byte[] authPluginData = MysqlProtocolAdapter.of(ctx).getAuthPluginData();
        Preconditions.checkNotNull(authPluginData, "Auth plugin data is null.");
        String userName = new String(MysqlProto.readNulTerminateString(packetBuf));
        int passwordLen = MysqlProto.readInt1(packetBuf);
        byte[] password = MysqlProto.readFixedString(packetBuf, passwordLen);
        String db = new String(MysqlProto.readNulTerminateString(packetBuf));
        // Read the character set.
        MysqlProto.readInt2(packetBuf);
        String authPluginName = new String(MysqlProto.readNulTerminateString(packetBuf));

        // Send Protocol::AuthSwitchRequest to client if auth plugin name is not mysql_native_password
        if (!MysqlHandshakePacket.AUTH_PLUGIN_NAME.equals(authPluginName)) {
            MysqlChannel channel = MysqlProtocolAdapter.of(ctx).getChannel();
            MysqlSerializer serializer = MysqlSerializer.newInstance();
            if (CachingSha2PasswordExchange.serves(authPluginName, ctx.getConnectAttributes())) {
                // Same client class as at login (see MysqlCredentialExchange): full authentication,
                // then the plaintext is checked the native way below.
                String plainPassword;
                try {
                    plainPassword = CachingSha2PasswordExchange.exchange(channel, serializer,
                            authPluginData, channel.isSslMode());
                } catch (CachingSha2PasswordExchange.Rejected e) {
                    LOG.warn("caching_sha2_password exchange rejected on COM_CHANGE_USER: {}", e.getMessage());
                    plainPassword = null;
                }
                if (plainPassword == null) {
                    ctx.getState().setError(ErrorCode.ERR_ACCESS_DENIED_ERROR, "Authentication failed.");
                    return;
                }
                password = MysqlCredentialExchange.nativeScramble(plainPassword, authPluginData);
            } else {
                serializer.writeInt1((byte) 0xfe);
                serializer.writeNulTerminateString(MysqlHandshakePacket.AUTH_PLUGIN_NAME);
                serializer.writeBytes(authPluginData);
                serializer.writeInt1(0);
                channel.sendAndFlush(serializer.toByteBuffer());
                // Server receive auth switch response packet from client.
                ByteBuffer authSwitchResponse = channel.fetchOnePacket();
                int length = authSwitchResponse.limit();
                password = new byte[length];
                System.arraycopy(authSwitchResponse.array(), 0, password, 0, length);
            }
        }

        // For safety, not allowed to change to root or admin.
        if (Auth.ROOT_USER.equals(userName) || Auth.ADMIN_USER.equals(userName)) {
            ctx.getState().setError(ErrorCode.ERR_ACCESS_DENIED_ERROR, "Change to root or admin is forbidden");
            return;
        }

        // Check password.
        List<UserIdentity> currentUserIdentity = Lists.newArrayList();
        AuthenticationProtocol protocol = AuthenticationProtocol.MYSQL;
        if (MysqlProtocolAdapter.of(ctx).getChannel().isProxiedConnection()) {
            protocol = AuthenticationProtocol.PROXIED_MYSQL;
        }
        try {
            Env.getCurrentEnv().getAuth()
                .checkPassword(userName, ctx.getRemoteIP(), password, authPluginData, currentUserIdentity, protocol);
        } catch (AuthenticationException e) {
            ctx.getState().setError(ErrorCode.ERR_ACCESS_DENIED_ERROR, "Authentication failed.");
            return;
        }
        ctx.setCurrentUserIdentity(currentUserIdentity.get(0));
        ctx.setPasswordResetRequired(false);

        // Change default db if set.
        if (Strings.isNullOrEmpty(db)) {
            ctx.changeDefaultCatalog(InternalCatalog.INTERNAL_CATALOG_NAME);
        } else {
            Optional<Pair<ErrorCode, String>> res = ConnectContextUtil.initCatalogAndDb(ctx, db);
            if (res.isPresent()) {
                ctx.getState().setError(res.get().first, res.get().second);
                return;
            }
        }
        ctx.getState().setOk();
    }

    private void handleSetOption() {
        // https://dev.mysql.com/doc/dev/mysql-server/latest/page_protocol_com_set_option.html
        int optionOperation = MysqlProto.readInt2(packetBuf);
        LOG.debug("option_operation {}", optionOperation);
        // Do nothing for now.
        // https://dev.mysql.com/doc/c-api/8.0/en/mysql-set-server-option.html
        ctx.getState().setOk();
    }

    // Process a MySQL request
    public void processOnce() throws IOException {
        // set status of query to OK.
        ctx.getState().reset();
        ctx.setGroupCommit(false);
        executor = null;

        // reset sequence id of MySQL protocol
        final MysqlChannel channel = MysqlProtocolAdapter.of(ctx).getChannel();
        channel.setSequenceId(0);
        // read packet from channel
        try {
            packetBuf = channel.fetchOnePacket();
            if (packetBuf == null) {
                LOG.warn("Null packet received from network. remote: {}", channel.getRemoteHostPortString());
                throw new IOException("Error happened when receiving packet.");
            }
            if (!packetBuf.hasRemaining()) {
                LOG.info("No more data to be read. Close connection. remote={}", channel.getRemoteHostPortString());
                ctx.setKilled();
                return;
            }
        } catch (AsynchronousCloseException e) {
            // when this happened, timeout checker close this channel
            // killed flag in ctx has been already set, just return
            return;
        }

        // The executor changes between statements of a multi-statement command. Resolve it
        // when a write stalls, and never retain its cancellation state for the next command.
        channel.setQueryCancelReason(() -> executor == null ? null : executor.getPendingCancelReason());
        try {
            dispatch();
            finalizeCommand();
        } finally {
            channel.clearQueryCancelReason();
        }

        ctx.setCommand(MysqlCommand.COM_SLEEP);
        ctx.clear();
        executor = null;
    }

    // When any request is completed, it will generally need to send a response packet to the client
    // This method is used to send a response packet to the client
    public void finalizeCommand() throws IOException {
        MysqlProtocolAdapter.of(ctx).finishCommand(ctx, executor);
    }

    public void loop() {
        while (!ctx.isKilled()) {
            try {
                processOnce();
            } catch (Exception e) {
                // TODO(zhaochun): something wrong
                LOG.warn("Exception happened in one session(" + ctx + ").", e);
                ctx.setKilled();
                break;
            }
        }
    }
}
