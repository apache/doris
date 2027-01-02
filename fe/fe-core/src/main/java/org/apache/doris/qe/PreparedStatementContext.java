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

import org.apache.doris.nereids.StatementContext;
import org.apache.doris.nereids.parser.AuditSqlRedactor.RedactedCommand;
import org.apache.doris.nereids.trees.plans.commands.NeedAuditEncryption;
import org.apache.doris.nereids.trees.plans.commands.PrepareCommand;
import org.apache.doris.planner.GroupCommitPlanner;

import java.io.ByteArrayOutputStream;
import java.nio.ByteBuffer;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;

public class PreparedStatementContext {
    public PrepareCommand command;
    public ConnectContext ctx;
    private StatementContext statementContext;
    final long prepareSqlMode;
    private RedactedCommand redactedAuditTemplate;
    public String stmtString;
    // Preserve the effective PREPARE hash, including SQL conversion fallback, across connection commands.
    private final String sqlHash;
    public Optional<ShortCircuitQueryContext> shortCircuitQueryContext = Optional.empty();
    public Optional<GroupCommitPlanner> groupCommitPlanner = Optional.empty();
    // Long data belongs to a prepared statement and survives individual upload commands.
    private final Map<Integer, ByteArrayOutputStream> longData = new HashMap<>();
    private String longDataError;
    private boolean emptyCursorOpen;

    // Timestamp in millisecond last command starts at
    protected volatile long startTime;

    public PreparedStatementContext(PrepareCommand command,
                ConnectContext ctx, StatementContext statementContext, String stmtString) {
        this(command, ctx, statementContext, stmtString, statementContext == null
                ? ctx.getSessionVariable().getSqlMode()
                : statementContext.getParsedSqlMode(ctx.getSessionVariable().getSqlMode()));
    }

    public PreparedStatementContext(PrepareCommand command, ConnectContext ctx,
            StatementContext statementContext, String stmtString, long auditSqlMode) {
        this.command = command;
        this.ctx = ctx;
        this.statementContext = statementContext;
        this.prepareSqlMode = auditSqlMode;
        this.stmtString = stmtString;
        this.sqlHash = ctx.getSqlHash();
    }

    String getOriginalSql() {
        OriginStatement original = command.getOriginalStmt();
        return original == null ? null : original.originStmt;
    }

    RedactedCommand getRedactedAuditTemplate() {
        // Executions on this connection share the template, even when they update placeholder types.
        if (redactedAuditTemplate != null) {
            return redactedAuditTemplate;
        }
        RedactedCommand redacted = AuditLogHelper.redactPreparedAuditTemplate(getOriginalSql(), prepareSqlMode);
        // Datasource property masking follows operator settings that can change after PREPARE.
        if (!redacted.usesDynamicPropertyMasking()) {
            redactedAuditTemplate = redacted;
        }
        return redacted;
    }

    public boolean shouldMaskAuditTemplate() {
        return command.getLogicalPlan() instanceof NeedAuditEncryption redactor
                && redactor.needAuditEncryption();
    }

    public String getSqlHash() {
        return sqlHash;
    }

    public long getAuditSqlMode() {
        return auditSqlMode;
    }

    public boolean isEmptyCursorOpen() {
        return emptyCursorOpen;
    }

    public void setEmptyCursorOpen(boolean emptyCursorOpen) {
        this.emptyCursorOpen = emptyCursorOpen;
    }

    public long getStartTime() {
        return startTime;
    }

    public StatementContext getStatementContext() {
        return statementContext;
    }

    public void setStatementContext(StatementContext statementContext) {
        this.statementContext = statementContext;
    }

    /**
     * Allocate a fresh StatementContext for this EXECUTE and replace the previous one, so the
     * old context (with the per-statement state accumulated by prior executions: bound tables,
     * CTE maps, statistics, snapshots, ...) becomes unreachable and is promptly GC'd.
     *
     * <p>A prepared statement lives as long as its connection. Reusing one StatementContext
     * across all executions would keep growing those maps and could OOM long-lived connections,
     * so we create a new object per execution and carry over only the state that must survive
     * (placeholder bindings, comparison slots, id generator positions, short-circuit flags).
     *
     * @return the fresh StatementContext to use for the current execution
     */
    public StatementContext nextStatementContext() {
        // Close the outgoing context's per-statement connector scope before dropping it. The binary
        // COM_STMT_EXECUTE path has no per-statement StatementContext.close() finally (that only
        // runs for COM_QUERY), and coordinated scans may not have registered a query-finish
        // callback yet (connector commands and failures before scan registration have none).
        // Without this, the outgoing scope's closeable connector metadata / active connector
        // transactions would be abandoned, and GC cannot finalize them.
        statementContext.resetConnectorStatementScope();
        statementContext = statementContext.createNextExecuteContext();
        return statementContext;
    }

    public void setStartTime() {
        startTime = System.currentTimeMillis();
    }

    public void appendLongData(int parameter, ByteBuffer data, int maxAllowedPacket) {
        if (longDataError != null) {
            return;
        }
        if (parameter >= command.placeholderCount()) {
            setLongDataError("Invalid parameter index " + parameter + " in COM_STMT_SEND_LONG_DATA");
            return;
        }
        ByteArrayOutputStream value = longData.computeIfAbsent(parameter, key -> new ByteArrayOutputStream());
        if ((long) value.size() + data.remaining() > maxAllowedPacket) {
            setLongDataError("Parameter data in COM_STMT_SEND_LONG_DATA exceeds max_allowed_packet ("
                    + maxAllowedPacket + ")");
            return;
        }
        byte[] chunk = new byte[data.remaining()];
        data.get(chunk);
        value.write(chunk, 0, chunk.length);
    }

    public boolean hasLongData() {
        return !longData.isEmpty();
    }

    public boolean hasLongData(int parameter) {
        return longData.containsKey(parameter);
    }

    public byte[] getLongData(int parameter) {
        ByteArrayOutputStream value = longData.get(parameter);
        return value == null ? null : value.toByteArray();
    }

    public String getLongDataError() {
        return longDataError;
    }

    public void setLongDataError(String error) {
        longData.clear();
        longDataError = error;
    }

    public void clearLongData() {
        longData.clear();
        longDataError = null;
    }
}
