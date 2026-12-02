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
import org.apache.doris.nereids.parser.NereidsParser;
import org.apache.doris.nereids.trees.plans.commands.CreateEncryptkeyCommand;
import org.apache.doris.nereids.trees.plans.commands.NeedAuditEncryption;
import org.apache.doris.nereids.trees.plans.commands.PrepareCommand;
import org.apache.doris.nereids.trees.plans.logical.LogicalPlan;
import org.apache.doris.planner.GroupCommitPlanner;

import java.io.ByteArrayOutputStream;
import java.nio.ByteBuffer;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;

public class PreparedStatementContext {
    public PrepareCommand command;
    public ConnectContext ctx;
    StatementContext statementContext;
    public String stmtString;
    // Preserve the effective PREPARE hash, including SQL conversion fallback, across connection commands.
    private final String sqlHash;
    private final long auditSqlMode;
    private Boolean auditTemplateHasProperties;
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
        this(command, ctx, statementContext, stmtString, SqlModeHelper.MODE_DEFAULT);
    }

    public PreparedStatementContext(PrepareCommand command, ConnectContext ctx,
            StatementContext statementContext, String stmtString, long auditSqlMode) {
        this.command = command;
        this.ctx = ctx;
        this.statementContext = statementContext;
        this.stmtString = stmtString;
        this.sqlHash = ctx.getSqlHash();
        this.auditSqlMode = auditSqlMode;
    }

    /** Returns a masked template or the fallback marker only when audit text needs protection. */
    public String maskAuditTemplate() {
        LogicalPlan plan = command.getLogicalPlan();
        String sql = command.getOriginalStmt().originStmt;
        boolean sensitiveCommand = plan instanceof CreateEncryptkeyCommand
                || (plan instanceof NeedAuditEncryption && ((NeedAuditEncryption) plan).needAuditEncryption());
        if (!sensitiveCommand) {
            if (auditTemplateHasProperties == null) {
                // Each property uses '='. Inspect this immutable template at most once for property syntax.
                auditTemplateHasProperties = sql.indexOf('=') >= 0
                        && SqlModeHelper.withSqlMode(auditSqlMode, () -> NereidsParser.hasAuditProperties(sql));
            }
            if (!auditTemplateHasProperties) {
                return null;
            }
        }
        String masked = SqlModeHelper.withSqlMode(auditSqlMode, () -> NeedAuditEncryption.maskSqlForAudit(sql));
        return masked.equals(sql) ? null : masked;
    }

    public String getSqlHash() {
        return sqlHash;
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
