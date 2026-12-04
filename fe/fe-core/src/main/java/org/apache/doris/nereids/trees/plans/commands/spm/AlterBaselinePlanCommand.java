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

package org.apache.doris.nereids.trees.plans.commands.spm;

import org.apache.doris.analysis.RedirectStatus;
import org.apache.doris.analysis.StmtType;
import org.apache.doris.catalog.Env;
import org.apache.doris.common.AnalysisException;
import org.apache.doris.common.ErrorCode;
import org.apache.doris.common.ErrorReport;
import org.apache.doris.mysql.privilege.PrivPredicate;
import org.apache.doris.nereids.parser.Origin;
import org.apache.doris.nereids.spm.BaselineScope;
import org.apache.doris.nereids.spm.BaselineStatus;
import org.apache.doris.nereids.spm.manager.BaselineManager;
import org.apache.doris.nereids.trees.plans.PlanType;
import org.apache.doris.nereids.trees.plans.commands.Command;
import org.apache.doris.nereids.trees.plans.commands.Forward;
import org.apache.doris.nereids.trees.plans.visitor.PlanVisitor;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.qe.StmtExecutor;

import java.util.Optional;

/**
 * ALTER BASELINE PLAN command (design doc 6.8 / 6.9 / 6.17).
 *
 * Syntax:
 *
 *   ALTER BASELINE PLAN baseline_id [ENABLE | DISABLE]
 *
 * Execution logic: the id itself decides the scope (BaselineScope.ofId), so the command
 * routes by id range instead of guessing from which store happens to contain the id: a
 * SESSION-range id is handled by the connection-local SessionBaselineStore (a miss means
 * "does not exist" and is NEVER resolved against the shared store), a GLOBAL-range id by
 * BaselineManager.getInstance(). A disabled baseline no longer participates in query
 * rewrite matching.
 *
 * Execution location: a SESSION-range id can only exist in this connection's FE-local
 * store and is altered locally; a GLOBAL-range id is cluster metadata, so the command
 * runs on the master FE (Redirect/Forward, single writer), like other DDL - even while
 * the local cache does not know the id yet.
 */
public class AlterBaselinePlanCommand extends Command implements Forward {

    /** The target baseline id. */
    private final long baselineId;

    /** The desired target status (ENABLED / DISABLED). */
    private final BaselineStatus status;

    public AlterBaselinePlanCommand(long baselineId, BaselineStatus status) {
        super(PlanType.ALTER_BASELINE_PLAN_COMMAND);
        this.baselineId = baselineId;
        this.status = status;
    }

    public long getBaselineId() {
        return baselineId;
    }

    @Override
    public Optional<Origin> getOrigin() {
        return super.getOrigin();
    }

    public BaselineStatus getStatus() {
        return status;
    }

    /**
     * The id range decides the execution location (BaselineScope.ofId) - never the local
     * store content: a session-range id can only be altered on this FE, a global-range id
     * always goes to the master FE (single writer). A stale / lagging local cache must
     * not make a global DDL run on a follower.
     */
    @Override
    public RedirectStatus toRedirectStatus() {
        return BaselineScope.ofId(baselineId) == BaselineScope.SESSION
                ? RedirectStatus.NO_FORWARD
                : RedirectStatus.FORWARD_NO_SYNC;
    }

    /**
     * Runs on the FE the user is connected to after the forwarded ALTER finished on the
     * master: refresh the local cache right away so the new status takes effect on this FE
     * without waiting for the next BaselineRefreshDaemon cycle. The refresh is CONFIRMED:
     * the local metadata is synchronized with the master first (the forward carries no
     * journal wait of its own), a pre-DDL in-flight load is fenced, the requested durable
     * STATUS is confirmed before the snapshot may publish (a DISABLE can
     * return success while its DISABLED row is committed but unreadable, and republishing
     * the old ENABLED snapshot kept replaying it) and an unconfirmable read surfaces as a
     * retryable failure instead of silently keeping the old status locally.
     */
    @Override
    public void afterForwardToMaster(ConnectContext ctx) {
        BaselineManager.getInstance().refreshAfterForwardedDdl(ctx,
                BaselineManager.ForwardedDdlExpectation.status(baselineId, status,
                        ctx.getStatementContext().getSpmCommittedUpdateTimeMicros()));
    }

    @Override
    public void run(ConnectContext ctx, StmtExecutor executor) throws Exception {
        // SPM management commands require ADMIN
        if (!Env.getCurrentEnv().getAccessManager().checkGlobalPriv(
                ConnectContext.get(), PrivPredicate.ADMIN)) {
            ErrorReport.reportAnalysisException(ErrorCode.ERR_SPECIFIC_ACCESS_DENIED_ERROR, "ADMIN");
        }

        // ids are self-describing: a session-range id can only exist in this
        // connection's own store (a miss is final - it is never resolved against the
        // shared store), a global-range id only in the shared manager
        boolean updated;
        if (BaselineScope.ofId(baselineId) == BaselineScope.SESSION) {
            updated = ctx.getSessionBaselineStore().updateStatus(baselineId, status);
        } else {
            long committedTime = BaselineManager.getInstance().updateStatusAndGetUpdateTime(baselineId, status);
            updated = committedTime >= 0;
            if (updated) {
                ctx.getStatementContext().setSpmCommittedUpdateTimeMicros(committedTime);
            }
        }
        if (!updated) {
            throw new AnalysisException("Baseline plan " + baselineId + " does not exist");
        }
        String message = "Baseline plan " + baselineId + " is " + status;
        ctx.getState().setOk(0, 0, message);
    }

    @Override
    public <R, C> R accept(PlanVisitor<R, C> visitor, C context) {
        return visitor.visitAlterBaselinePlanCommand(this, context);
    }

    @Override
    public StmtType stmtType() {
        return StmtType.ALTER;
    }
}
