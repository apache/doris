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

import org.apache.doris.analysis.LimitElement;
import org.apache.doris.analysis.RedirectStatus;
import org.apache.doris.analysis.StmtType;
import org.apache.doris.common.AnalysisException;
import org.apache.doris.common.Status;
import org.apache.doris.common.UserException;
import org.apache.doris.common.util.OrderByPair;
import org.apache.doris.nereids.StatementContext;
import org.apache.doris.nereids.analyzer.UnboundSlot;
import org.apache.doris.nereids.glue.LogicalPlanAdapter;
import org.apache.doris.nereids.properties.OrderKey;
import org.apache.doris.nereids.trees.plans.PlanType;
import org.apache.doris.nereids.trees.plans.logical.LogicalPlan;
import org.apache.doris.qe.AutoCloseConnectContext;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.qe.ResultSetMetaData;
import org.apache.doris.qe.ShowResultSet;
import org.apache.doris.qe.ShowResultSetMetaData;
import org.apache.doris.qe.StmtExecutor;
import org.apache.doris.statistics.repository.ResultRow;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.Lists;

import java.util.ArrayList;
import java.util.List;
import java.util.function.Supplier;
import java.util.stream.Collectors;

/**
 * base class for all show commands
 */
public abstract class ShowCommand extends Command implements Redirect {
    public ShowCommand(PlanType type) {
        super(type);
    }

    @Override
    public StmtType stmtType() {
        return StmtType.SHOW;
    }

    @Override
    public void run(ConnectContext ctx, StmtExecutor executor) throws Exception {
        ShowResultSet resultSet = doRun(ctx, executor);
        if (resultSet != null) {
            if (executor.isProxy()) {
                executor.setProxyShowResultSet(resultSet);
            } else {
                executor.sendResultSet(resultSet);
            }
        }
    }

    public abstract ShowResultSetMetaData getMetaData();

    /** Run a SHOW's filter query with the caller's session and its own statement state. */
    protected List<List<String>> executeShowQuery(ConnectContext ctx, StmtExecutor executor,
            Supplier<LogicalPlan> planBuilder) throws UserException {
        try (AutoCloseConnectContext scope = new AutoCloseConnectContext(ctx.createInternalQueryContext());
                StatementContext statementContext = ctx.getStatementContext()
                        .createShowQueryContext(scope.connectContext)) {
            ConnectContext internalContext = scope.connectContext;
            internalContext.setStatementContext(statementContext);

            LogicalPlanAdapter adapter = new LogicalPlanAdapter(planBuilder.get(), statementContext);
            adapter.setOrigStmt(executor.getOriginStmt());
            StmtExecutor internalExecutor = new StmtExecutor(internalContext, adapter);
            internalContext.setExecutor(internalExecutor);
            executor.setCancelDelegate(internalExecutor::cancel);
            // Publish the delegate before checking for cancellation that arrived before publication.
            Status cancelReason = executor.getPendingCancelReason();
            if (cancelReason != null) {
                throw new UserException(cancelReason.getErrorMsg());
            }
            return internalExecutor.executeInternalQuery().stream()
                    .map(ResultRow::getValues)
                    .collect(Collectors.toList());
        } finally {
            executor.clearCancelDelegate();
        }
    }

    /**
     * get order by pairs in show command
     */
    public ArrayList<OrderByPair> getOrderByPairs(List<OrderKey> orderKeys,
                                                      ImmutableList<String> titles) throws AnalysisException {
        ArrayList<OrderByPair> orderByPairs = null;
        if (orderKeys != null && !orderKeys.isEmpty()) {
            orderByPairs = new ArrayList<>();
            for (OrderKey orderKey : orderKeys) {
                if (!(orderKey.getExpr() instanceof UnboundSlot)) {
                    throw new AnalysisException("Should order by column");
                }

                UnboundSlot slot = (UnboundSlot) orderKey.getExpr();
                if (slot != null) {
                    String colName = slot.getName();

                    // analyze column
                    int index = -1;
                    for (String title : titles) {
                        if (title.equalsIgnoreCase(colName)) {
                            index = titles.indexOf(title);
                        }
                    }
                    if (index == -1) {
                        throw new AnalysisException("Title name[" + colName + "] does not exist");
                    }

                    OrderByPair orderByPair = new OrderByPair(index, !orderKey.isAsc());
                    orderByPairs.add(orderByPair);
                }
            }
        }
        return orderByPairs;
    }

    /**
     * apply limit and offset in show command
     */
    public List<List<String>> applyLimit(long limit, long offset, List<List<String>> showResult) {
        if (showResult == null) {
            return Lists.newArrayList();
        }

        if (limit == -1L) {
            return showResult;
        }
        // offset and limit are 64-bit; LimitElement.applyTo saturates the window in long before
        // narrowing, so a value above Integer.MAX_VALUE cannot wrap into a bogus sub-list range.
        return new LimitElement(offset == -1L ? 0 : offset, limit).applyTo(showResult);
    }

    @Override
    public ResultSetMetaData getResultSetMetaData() {
        return getMetaData();
    }

    @Override
    public RedirectStatus toRedirectStatus() {
        return RedirectStatus.NO_FORWARD;
    }

    public abstract ShowResultSet doRun(ConnectContext ctx, StmtExecutor executor) throws Exception;

}
