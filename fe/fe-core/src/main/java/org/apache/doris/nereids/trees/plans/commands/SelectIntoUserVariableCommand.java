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

package org.apache.doris.nereids.trees.plans.commands;

import org.apache.doris.analysis.FloatLiteral;
import org.apache.doris.analysis.LiteralExpr;
import org.apache.doris.analysis.LiteralExprUtils;
import org.apache.doris.analysis.NullLiteral;
import org.apache.doris.analysis.StmtType;
import org.apache.doris.analysis.StringLiteral;
import org.apache.doris.catalog.EnvFactory;
import org.apache.doris.catalog.Type;
import org.apache.doris.common.AnalysisException;
import org.apache.doris.common.ErrorCode;
import org.apache.doris.common.Status;
import org.apache.doris.common.UserException;
import org.apache.doris.nereids.NereidsPlanner;
import org.apache.doris.nereids.StatementContext;
import org.apache.doris.nereids.glue.LogicalPlanAdapter;
import org.apache.doris.nereids.trees.expressions.Slot;
import org.apache.doris.nereids.trees.plans.PlanType;
import org.apache.doris.nereids.trees.plans.logical.LogicalPlan;
import org.apache.doris.nereids.trees.plans.visitor.PlanVisitor;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.qe.CoordInterface;
import org.apache.doris.qe.Coordinator;
import org.apache.doris.qe.PointQueryExecutor;
import org.apache.doris.qe.QeProcessorImpl;
import org.apache.doris.qe.QeProcessorImpl.QueryInfo;
import org.apache.doris.qe.ResultSet;
import org.apache.doris.qe.RowBatch;
import org.apache.doris.qe.ShortCircuitQueryContext;
import org.apache.doris.qe.StmtExecutor;
import org.apache.doris.statistics.util.InternalQueryBuffer;
import org.apache.doris.thrift.TResultBatch;
import org.apache.doris.thrift.TStatusCode;

import com.google.common.base.Preconditions;
import com.google.common.collect.ImmutableList;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;

/**
 * Execute a SELECT query and assign its single result row into MySQL session user variables
 * ({@code SELECT expr1, expr2 ... INTO @var1, @var2}), returning an OK packet instead of a result set.
 */
public class SelectIntoUserVariableCommand extends Command {
    private final LogicalPlan query;
    private final List<String> variableNames;

    public SelectIntoUserVariableCommand(LogicalPlan query, List<String> variableNames) {
        super(PlanType.SELECT_INTO_USER_VARIABLE_COMMAND);
        this.query = Preconditions.checkNotNull(query, "query is null");
        this.variableNames = ImmutableList.copyOf(Preconditions.checkNotNull(variableNames, "variableNames is null"));
        Preconditions.checkArgument(!this.variableNames.isEmpty(), "variableNames must not be empty");
    }

    public LogicalPlan getQuery() {
        return query;
    }

    public List<String> getVariableNames() {
        return variableNames;
    }

    @Override
    public void run(ConnectContext ctx, StmtExecutor executor) throws Exception {
        StatementContext stmtCtx = ctx.getStatementContext();
        if (stmtCtx == null) {
            stmtCtx = new StatementContext(ctx, executor.getOriginStmt());
            ctx.setStatementContext(stmtCtx);
        }
        LogicalPlanAdapter adapter = new LogicalPlanAdapter(query, stmtCtx);
        NereidsPlanner planner = new NereidsPlanner(stmtCtx);
        planner.plan(adapter, ctx.getSessionVariable().toThrift());

        List<Slot> outputSlots = planner.getPhysicalPlan().getOutput();
        if (outputSlots.size() != variableNames.size()) {
            UserException e = new UserException("The used SELECT statements have a different number of columns");
            e.setMysqlErrorCode(ErrorCode.ERR_WRONG_NUMBER_OF_COLUMNS_IN_SELECT);
            throw e;
        }

        List<Type> outputTypes = new ArrayList<>(outputSlots.size());
        for (Slot slot : outputSlots) {
            outputTypes.add(slot.getDataType().toCatalogDataType());
        }

        List<String> singleRow = executeAndFetchAtMostOneRow(ctx, executor, stmtCtx, adapter, planner,
                outputTypes.size());
        if (singleRow != null) {
            for (int i = 0; i < variableNames.size(); i++) {
                LiteralExpr literal = toLiteralExpr(singleRow.get(i), outputTypes.get(i));
                ctx.setUserVar(variableNames.get(i), literal);
            }
        }
        ctx.getState().setOk();
    }

    private List<String> executeAndFetchAtMostOneRow(
            ConnectContext ctx,
            StmtExecutor executor,
            StatementContext stmtCtx,
            LogicalPlanAdapter adapter,
            NereidsPlanner planner,
            int columnCount) throws Exception {
        if (ctx.supportHandleByFe()) {
            Optional<ResultSet> resultSet = planner.handleQueryInFe(adapter);
            if (resultSet.isPresent()) {
                List<List<String>> rows = resultSet.get().getResultRows();
                if (rows.size() > 1) {
                    throw tooManyRowsException();
                }
                return rows.isEmpty() ? null : rows.get(0);
            }
        }

        CoordInterface coordBase;
        boolean registeredCoordinator = false;
        if (stmtCtx.isShortCircuitQuery()) {
            ShortCircuitQueryContext shortCircuitCtx = stmtCtx.getShortCircuitQueryContext() != null
                    ? stmtCtx.getShortCircuitQueryContext()
                    : new ShortCircuitQueryContext(planner, adapter, ctx.getSessionVariable().getLcTimeNames());
            coordBase = new PointQueryExecutor(shortCircuitCtx,
                    ctx.getSessionVariable().getMaxMsgSizeOfResultReceiver());
        } else {
            Coordinator coord = EnvFactory.getInstance().createCoordinator(
                    ctx, planner, ctx.getStatsErrorEstimator());
            executor.setCoord(coord);
            QeProcessorImpl.INSTANCE.registerQuery(ctx.queryId(),
                    new QueryInfo(ctx, executor.getOriginStmtInString(), coord));
            registeredCoordinator = true;
            coordBase = coord;
        }

        try {
            return collectAtMostOneRow(coordBase, columnCount);
        } finally {
            try {
                coordBase.close();
            } finally {
                if (registeredCoordinator) {
                    QeProcessorImpl.INSTANCE.unregisterQuery(ctx.queryId());
                    executor.setCoord(null);
                }
            }
        }
    }

    static List<String> collectAtMostOneRow(CoordInterface coordBase, int columnCount) throws Exception {
        List<String> firstRow = null;
        try {
            coordBase.exec();
            while (true) {
                RowBatch batch = coordBase.getNext();
                if (batch == null) {
                    break;
                }
                TResultBatch resultBatch = batch.getBatch();
                if (resultBatch != null && resultBatch.getRows() != null) {
                    for (ByteBuffer buffer : resultBatch.getRows()) {
                        if (firstRow != null) {
                            coordBase.cancel(new Status(TStatusCode.LIMIT_REACH,
                                    "Result consisted of more than one row"));
                            throw tooManyRowsException();
                        }
                        firstRow = decodeRow(buffer, columnCount);
                    }
                }
                if (batch.isEos()) {
                    break;
                }
            }
            return firstRow;
        } catch (UserException e) {
            throw e;
        } catch (Exception e) {
            coordBase.cancel(new Status(TStatusCode.INTERNAL_ERROR,
                    "cancel select into user variable cause " + e.getMessage()));
            throw e;
        }
    }

    private static List<String> decodeRow(ByteBuffer buffer, int columnCount) {
        List<String> values = new ArrayList<>(columnCount);
        InternalQueryBuffer queryBuffer = new InternalQueryBuffer(buffer.slice());
        for (int i = 0; i < columnCount; i++) {
            values.add(queryBuffer.readStringWithLength());
        }
        return values;
    }

    static LiteralExpr toLiteralExpr(String value, Type type) throws AnalysisException {
        if (value == null || type == null || type.isNull()) {
            return new NullLiteral();
        }
        if (type.isFloatingPointType()) {
            try {
                double parsed = Double.parseDouble(value);
                if (Double.isFinite(parsed)) {
                    return new FloatLiteral(parsed, type);
                }
            } catch (NumberFormatException ignored) {
                // Fall back to StringLiteral for non-finite / unparseable floating-point representations.
            }
            return new StringLiteral(value);
        }
        try {
            return LiteralExprUtils.createLiteral(value, type);
        } catch (AnalysisException e) {
            return new StringLiteral(value);
        }
    }

    private static UserException tooManyRowsException() {
        UserException e = new UserException("Result consisted of more than one row");
        e.setMysqlErrorCode(ErrorCode.ERR_TOO_MANY_ROWS);
        return e;
    }

    @Override
    public <R, C> R accept(PlanVisitor<R, C> visitor, C context) {
        return visitor.visitSelectIntoUserVariableCommand(this, context);
    }

    @Override
    public StmtType stmtType() {
        return StmtType.SELECT;
    }
}
