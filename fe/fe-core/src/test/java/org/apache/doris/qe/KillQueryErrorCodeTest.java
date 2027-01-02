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

import org.apache.doris.common.ErrorCode;
import org.apache.doris.common.Status;
import org.apache.doris.common.UserException;
import org.apache.doris.common.jmockit.Deencapsulation;
import org.apache.doris.mysql.MysqlCapability;
import org.apache.doris.mysql.MysqlErrPacket;
import org.apache.doris.mysql.MysqlSerializer;
import org.apache.doris.planner.PlanFragment;
import org.apache.doris.planner.PlanNode;
import org.apache.doris.qe.runtime.QueryProcessor;
import org.apache.doris.thrift.TStatusCode;
import org.apache.doris.thrift.TUniqueId;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.Collections;

public class KillQueryErrorCodeTest {

    @Test
    public void testStatusPreservesMysqlErrorCodeOnCopyAndUpdate() {
        Status killed = new Status(TStatusCode.CANCELLED, "cancel query by user from 127.0.0.1:1234",
                ErrorCode.ERR_QUERY_INTERRUPTED);
        Assertions.assertEquals(ErrorCode.ERR_QUERY_INTERRUPTED, killed.getMysqlErrorCode());

        Status copied = new Status(killed);
        Assertions.assertEquals(ErrorCode.ERR_QUERY_INTERRUPTED, copied.getMysqlErrorCode());
        Assertions.assertEquals(ErrorCode.ERR_QUERY_INTERRUPTED, copied.toUserException().getMysqlErrorCode());

        Status target = new Status();
        target.updateStatus(killed);
        Assertions.assertEquals(ErrorCode.ERR_QUERY_INTERRUPTED, target.getMysqlErrorCode());
        Assertions.assertEquals(ErrorCode.ERR_QUERY_INTERRUPTED, target.toUserException().getMysqlErrorCode());

        // Plain updateStatus(code, msg) clears mysqlErrorCode so non-user errors stay ERR_UNKNOWN_ERROR.
        target.updateStatus(TStatusCode.TIMEOUT, "query is timeout");
        Assertions.assertNull(target.getMysqlErrorCode());
        Assertions.assertEquals(ErrorCode.ERR_UNKNOWN_ERROR, target.toUserException().getMysqlErrorCode());
    }

    @Test
    public void testConnectContextKillAttachesQueryInterruptedErrorCode() {
        ConnectContext ctx = new ConnectContext();
        StmtExecutor executor = new StmtExecutor(ctx, "SELECT SLEEP(10)");
        ctx.setExecutor(executor);

        ctx.kill(false);

        Status cancelReason = executor.getPendingCancelReason();
        Assertions.assertNotNull(cancelReason);
        Assertions.assertEquals(TStatusCode.CANCELLED, cancelReason.getErrorCode());
        Assertions.assertEquals(ErrorCode.ERR_QUERY_INTERRUPTED, cancelReason.getMysqlErrorCode());
        Assertions.assertTrue(cancelReason.getErrorMsg().contains("cancel query by user"));
    }

    @Test
    public void testQueryProcessorReturns1317OnUserKillAndKeeps1105OnOtherCancel() throws Exception {
        PlanNode mockPlanRoot = Mockito.mock(PlanNode.class);
        Mockito.when(mockPlanRoot.getLimit()).thenReturn(-1L);
        PlanFragment mockFragment = Mockito.mock(PlanFragment.class);
        Mockito.when(mockFragment.getPlanRoot()).thenReturn(mockPlanRoot);

        // 1. User KILL QUERY: coordinatorContext receives ERR_QUERY_INTERRUPTED first, then BE reports plain CANCELLED.
        Coordinator mockCoordinator = Mockito.mock(Coordinator.class);
        CoordinatorContext coordCtx = Mockito.mock(CoordinatorContext.class, Mockito.CALLS_REAL_METHODS);
        Deencapsulation.setField(coordCtx, "status", new Status());
        Deencapsulation.setField(coordCtx, "coordinator", mockCoordinator);
        Deencapsulation.setField(coordCtx, "queryId", new TUniqueId(1, 2));
        Deencapsulation.setField(coordCtx, "fragments", Collections.singletonList(mockFragment));

        Status userKill = new Status(TStatusCode.CANCELLED, "cancel query by user from 127.0.0.1:9999",
                ErrorCode.ERR_QUERY_INTERRUPTED);
        coordCtx.updateStatusIfOk(userKill);

        ResultReceiverConsumer consumer = Mockito.mock(ResultReceiverConsumer.class);
        Mockito.when(consumer.getNext(Mockito.any(Status.class))).thenAnswer(inv -> {
            Status status = inv.getArgument(0);
            // Simulate BE returning plain CANCELLED without mysqlErrorCode.
            status.updateStatus(TStatusCode.CANCELLED, "Cancelled");
            return null;
        });

        QueryProcessor processor = new QueryProcessor(coordCtx, consumer);
        UserException ex = Assertions.assertThrows(UserException.class, processor::getNext);
        Assertions.assertEquals(ErrorCode.ERR_QUERY_INTERRUPTED, ex.getMysqlErrorCode());
        Assertions.assertTrue(ex.getMessage().contains("cancel query by user"));

        // Verify MysqlErrPacket serializes 1317 / 70100.
        QueryState state = new QueryState();
        state.setError(ex.getMysqlErrorCode(), ex.getMessage());
        MysqlSerializer serializer = MysqlSerializer.newInstance(MysqlCapability.DEFAULT_CAPABILITY);
        new MysqlErrPacket(state).writeTo(serializer);
        ByteBuffer buf = serializer.toByteBuffer();
        Assertions.assertEquals((byte) 0xFF, buf.get());
        int errCode = (buf.get() & 0xFF) | ((buf.get() & 0xFF) << 8);
        Assertions.assertEquals(1317, errCode);
        Assertions.assertEquals((byte) '#', buf.get());
        byte[] sqlStateBytes = new byte[5];
        buf.get(sqlStateBytes);
        Assertions.assertEquals("70100", new String(sqlStateBytes, StandardCharsets.UTF_8));

        // 2. Non-user cancellation (e.g., timeout or BE crash) must remain 1105 / HY000.
        CoordinatorContext timeoutCtx = Mockito.mock(CoordinatorContext.class, Mockito.CALLS_REAL_METHODS);
        Deencapsulation.setField(timeoutCtx, "status", new Status());
        Deencapsulation.setField(timeoutCtx, "coordinator", mockCoordinator);
        Deencapsulation.setField(timeoutCtx, "queryId", new TUniqueId(3, 4));
        Deencapsulation.setField(timeoutCtx, "fragments", Collections.singletonList(mockFragment));
        timeoutCtx.updateStatusIfOk(new Status(TStatusCode.TIMEOUT, "query is timeout, killed by timeout checker"));

        QueryProcessor timeoutProcessor = new QueryProcessor(timeoutCtx, consumer);
        UserException timeoutEx = Assertions.assertThrows(UserException.class, timeoutProcessor::getNext);
        Assertions.assertEquals(ErrorCode.ERR_UNKNOWN_ERROR, timeoutEx.getMysqlErrorCode());
    }
}
