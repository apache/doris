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

import org.apache.doris.analysis.RedirectStatus;
import org.apache.doris.catalog.Env;
import org.apache.doris.common.DdlException;
import org.apache.doris.common.LoadException;
import org.apache.doris.common.UserException;
import org.apache.doris.resource.BackendSelection;
import org.apache.doris.resource.BackendSelectionManager;
import org.apache.doris.thrift.TGroupCommitInfo;
import org.apache.doris.thrift.TMasterOpRequest;
import org.apache.doris.thrift.TMasterOpResult;
import org.apache.doris.thrift.TNetworkAddress;
import org.apache.doris.thrift.TStatusCode;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.concurrent.TimeUnit;

/**
 * MasterOpExecutor is used to send request to Master FE.
 * It is inherited from FEOpExecutor. The difference is that MasterOpExecutor may need to wait the journal being
 * synced before returning.
 */
public class MasterOpExecutor extends FEOpExecutor {
    private static final Logger LOG = LogManager.getLogger(MasterOpExecutor.class);
    private final int journalWaitTimeoutMs;

    public MasterOpExecutor(OriginStatement originStmt, ConnectContext ctx, RedirectStatus status, boolean isQuery) {
        super(new TNetworkAddress(ctx.getEnv().getMasterHost(), ctx.getEnv().getMasterRpcPort()),
                originStmt, ctx, isQuery);
        if (status.isNeedToWaitJournalSync()) {
            this.journalWaitTimeoutMs = (int) (ctx.getExecTimeoutS() * 1000 * RPC_TIMEOUT_COEFFICIENT);
        } else {
            this.journalWaitTimeoutMs = 0;
        }
    }

    /**
     * used for simply syncing journal with master under strong consistency mode
     */
    public MasterOpExecutor(ConnectContext ctx) {
        this(null, ctx, RedirectStatus.FORWARD_WITH_SYNC, true);
    }

    @Override
    public void execute() throws Exception {
        super.execute();
        waitOnReplaying(result);
    }

    @Override
    public void cancel() throws Exception {
        TMasterOpResult cancelResult = cancelForwardedQuery();
        if (cancelResult != null) {
            waitOnReplaying(cancelResult);
        }
    }

    private void waitOnReplaying(TMasterOpResult response) throws DdlException {
        LOG.info("forwarding to master get result max journal id: {}", response.maxJournalId);
        env.getJournalObservable().waitOn(response.maxJournalId, journalWaitTimeoutMs);
    }

    public void syncJournal() throws Exception {
        result = forward(buildSyncJournalParams());
        waitOnReplaying(result);
    }

    public long getGroupCommitLoadBeId(long tableId, String cluster) throws Exception {
        result = forward(buildGetGroupCommitLoadBeIdParmas(tableId, cluster));
        checkGroupCommitResult(result, "failed to select backend for group commit");
        return result.groupCommitLoadBeId;
    }

    public static void checkGroupCommitResult(TMasterOpResult result, String operation) throws LoadException {
        if (result.getStatusCode() != TStatusCode.OK.getValue() || result.isSetErrMessage()) {
            String message = result.getErrMessage();
            throw new LoadException(message == null || message.isEmpty()
                    ? operation + ", status code: " + result.getStatusCode() : message);
        }
    }

    public TMasterOpResult syncJournalAndGetGroupCommitTableStatus(String db, String table, int timeoutMs)
            throws UserException {
        if (timeoutMs <= 0) {
            throw new LoadException("Timed out checking Group Commit planning metadata");
        }
        TMasterOpRequest params = buildSyncJournalParams().setDb(db)
                .setGroupCommitInfo(new TGroupCommitInfo().setTableName(table).setCheckTableBlocked(true));
        long start = System.nanoTime();
        thriftTimeoutMs = timeoutMs;
        TMasterOpResult response;
        try {
            response = forward(params);
        } catch (Exception e) {
            throw new LoadException(
                    "Failed to check Group Commit metadata for " + db + "." + table + ": " + e.getMessage(), e);
        }
        // Older masters only acknowledge journal sync and leave statusCode unset.
        if (!response.isSetStatusCode()) {
            throw new LoadException("Master did not acknowledge Group Commit plan validation");
        }
        if (response.getMaxJournalId() < 0) {
            throw new LoadException("Master could not determine the Group Commit journal position");
        }
        if (ctx.getEnv().getReplayedJournalId() < response.getMaxJournalId()) {
            long remaining = timeoutMs - TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
            if (remaining <= 0) {
                throw new LoadException("Timed out syncing Group Commit metadata");
            }
            ctx.getEnv().getJournalObservable().waitOn(response.getMaxJournalId(), (int) remaining);
        }
        return response;
    }

    public void updateLoadData(long tableId, long receiveData) throws Exception {
        result = forward(buildUpdateLoadDataParams(tableId, receiveData));
    }

    private TMasterOpRequest buildSyncJournalParams() {
        final TMasterOpRequest params = new TMasterOpRequest();
        // node ident
        params.setClientNodeHost(Env.getCurrentEnv().getSelfNode().getHost());
        params.setClientNodePort(Env.getCurrentEnv().getSelfNode().getPort());
        params.setSyncJournalOnly(true);
        params.setDb(ctx.getDatabase());
        params.setUser(ctx.getQualifiedUser());
        // just make the protocol happy
        params.setSql("");
        return params;
    }

    private TMasterOpRequest buildGetGroupCommitLoadBeIdParmas(long tableId, String cluster) {
        final TGroupCommitInfo groupCommitParams = new TGroupCommitInfo();
        groupCommitParams.setGetGroupCommitLoadBeId(true);
        groupCommitParams.setGroupCommitLoadTableId(tableId);
        groupCommitParams.setCluster(cluster);
        groupCommitParams.setSupportsSelectionErrorResult(true);
        setGroupCommitLoadSelectionHint(groupCommitParams, ctx);
        return getMasterOpRequestForGroupCommit(groupCommitParams);
    }

    static void setGroupCommitLoadSelectionHint(TGroupCommitInfo groupCommitParams, ConnectContext context) {
        BackendSelection.SelectionHint decision = BackendSelectionManager.resolveLoadSelectionHint(context);
        if (decision == null) {
            return;
        }
        groupCommitParams.setLoadSelectionPreferredKey(decision.getPreferredKey());
        groupCommitParams.setLoadSelectionMode(decision.getMode().name());
    }

    private TMasterOpRequest buildUpdateLoadDataParams(long tableId, long receiveData) {
        final TGroupCommitInfo groupCommitParams = new TGroupCommitInfo();
        groupCommitParams.setUpdateLoadData(true);
        groupCommitParams.setTableId(tableId);
        groupCommitParams.setReceiveData(receiveData);
        return getMasterOpRequestForGroupCommit(groupCommitParams);
    }

    private TMasterOpRequest getMasterOpRequestForGroupCommit(TGroupCommitInfo groupCommitParams) {
        final TMasterOpRequest params = new TMasterOpRequest();
        // node ident
        params.setClientNodeHost(Env.getCurrentEnv().getSelfNode().getHost());
        params.setClientNodePort(Env.getCurrentEnv().getSelfNode().getPort());
        params.setGroupCommitInfo(groupCommitParams);
        params.setDb(ctx.getDatabase());
        params.setUser(ctx.getQualifiedUser());
        // just make the protocol happy
        params.setSql("");
        return params;
    }

}
