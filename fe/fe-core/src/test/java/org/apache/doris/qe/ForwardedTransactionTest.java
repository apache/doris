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

import org.apache.doris.catalog.Database;
import org.apache.doris.catalog.Env;
import org.apache.doris.common.ErrorCode;
import org.apache.doris.nereids.trees.plans.commands.TransactionBeginCommand;
import org.apache.doris.qe.QueryState.MysqlStateType;
import org.apache.doris.service.ExecuteEnv;
import org.apache.doris.thrift.TMasterOpRequest;
import org.apache.doris.thrift.TMasterOpResult;
import org.apache.doris.thrift.TSubTxnInfo;
import org.apache.doris.thrift.TSubTxnType;
import org.apache.doris.thrift.TTabletCommitInfo;
import org.apache.doris.thrift.TTxnLoadInfo;
import org.apache.doris.transaction.TransactionEntry;
import org.apache.doris.transaction.TransactionState.LoadJobSourceType;
import org.apache.doris.transaction.TransactionState.TxnCoordinator;
import org.apache.doris.transaction.TransactionState.TxnSourceType;
import org.apache.doris.transaction.TransactionStatus;
import org.apache.doris.utframe.TestWithFeService;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.List;

public class ForwardedTransactionTest extends TestWithFeService {
    private static final String DB_NAME = "forwarded_transaction_db";

    @Override
    protected void runBeforeAll() throws Exception {
        createDatabaseAndUse(DB_NAME);
        createTable("create table txn_tbl (k int) distributed by hash(k) buckets 1"
                + " properties ('replication_num' = '1')");
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testInvalidVariablePreservesTransaction(boolean begun) throws Exception {
        ConnectContext follower = createDefaultCtx();
        follower.setDatabase(DB_NAME);
        follower.setThreadLocalInfo();
        try {
            String label = "invalid_variable_" + begun;
            new TransactionBeginCommand(label).doRun(follower, null);
            TransactionEntry entry = follower.getTxnEntry();
            if (begun) {
                Database db = Env.getCurrentInternalCatalog().getDbOrDdlException(DB_NAME);
                long tableId = db.getTableOrDdlException("txn_tbl").getId();
                long txnId = Env.getCurrentGlobalTransactionMgr().beginTransaction(db.getId(), List.of(tableId),
                        label, new TxnCoordinator(TxnSourceType.FE, 0, "127.0.0.1", 0),
                        LoadJobSourceType.INSERT_STREAMING, 600);
                // Model a previously successful INSERT, including the metadata needed to finish it.
                entry.setTxnLoadInfoInObserver(new TTxnLoadInfo().setLabel(label).setDbId(db.getId()).setTxnId(txnId)
                        .setTimeoutTimestamp(System.currentTimeMillis() + 600_000).setAllSubTxnNum(1)
                        .setSubTxnInfos(List.of(new TSubTxnInfo().setSubTxnId(txnId).setTableId(tableId)
                                .setSubTxnType(TSubTxnType.INSERT)
                                .setTabletCommitInfos(List.of(new TTabletCommitInfo(1, 2))))));
            }
            TTxnLoadInfo before = entry.getTxnLoadInfoInObserver();
            // An older follower can already have this value when the master is upgraded.
            follower.getSessionVariable().dataQueueMaxBlocks = -1;

            TMasterOpResult rejected = forward(follower, "insert into txn_tbl select 1");

            Assertions.assertEquals(MysqlStateType.ERR.name(), rejected.getStatus());
            Assertions.assertEquals(ErrorCode.ERR_WRONG_VALUE_FOR_VAR.getCode(), rejected.getStatusCode());
            Assertions.assertTrue(rejected.getErrMessage().contains("data_queue_max_blocks"));
            Assertions.assertEquals(0, rejected.getQueryResultBufListSize());
            Assertions.assertSame(entry, follower.getTxnEntry());
            Assertions.assertTrue(follower.isTxnModel());
            Assertions.assertEquals(before, rejected.getTxnLoadInfo());
            Assertions.assertEquals(before, follower.getTxnEntry().getTxnLoadInfoInObserver());

            // Supply a valid value on the next forwarded request to exercise real rollback.
            follower.getSessionVariable().dataQueueMaxBlocks = 1;
            TMasterOpResult rolledBack = forward(follower, "rollback");
            Assertions.assertEquals(MysqlStateType.OK.name(), rolledBack.getStatus(), rolledBack.getErrMessage());
            Assertions.assertFalse(rolledBack.isSetTxnLoadInfo());
            Assertions.assertNull(follower.getTxnEntry());
            if (begun) {
                Assertions.assertEquals(TransactionStatus.ABORTED, Env.getCurrentGlobalTransactionMgr()
                        .getTransactionState(before.getDbId(), before.getTxnId()).getTransactionStatus());
            }
        } finally {
            connectContext.setThreadLocalInfo();
        }
    }

    @Test
    public void testCommitClearsPendingTransaction() throws Exception {
        ConnectContext follower = createDefaultCtx();
        follower.setDatabase(DB_NAME);
        follower.setThreadLocalInfo();
        try {
            new TransactionBeginCommand("forwarded_commit").doRun(follower, null);

            TMasterOpResult committed = forward(follower, "commit");

            Assertions.assertEquals(MysqlStateType.OK.name(), committed.getStatus(), committed.getErrMessage());
            Assertions.assertFalse(committed.isSetTxnLoadInfo());
            Assertions.assertNull(follower.getTxnEntry());
        } finally {
            connectContext.setThreadLocalInfo();
        }
    }

    private TMasterOpResult forward(ConnectContext follower, String sql) throws Exception {
        // Replace only the network hop: use the real request builder, master processor and response consumer.
        FEOpExecutor executor = new FEOpExecutor(null, new OriginStatement(sql, 0), follower, false) {
            @Override
            protected TMasterOpResult forward(TMasterOpRequest request) throws Exception {
                try {
                    return ExecuteEnv.getInstance().getClientProtocols().newForwardReplay(follower.getSessionId())
                            .proxyExecute(request);
                } finally {
                    follower.setThreadLocalInfo();
                }
            }
        };
        executor.execute();
        return executor.result;
    }
}
