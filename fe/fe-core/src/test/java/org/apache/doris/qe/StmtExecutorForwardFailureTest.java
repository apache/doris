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

import org.apache.doris.analysis.StatementBase;
import org.apache.doris.catalog.Env;
import org.apache.doris.common.DdlException;
import org.apache.doris.common.jmockit.Deencapsulation;
import org.apache.doris.mysql.protocol.MysqlProtocolAdapter;
import org.apache.doris.nereids.glue.LogicalPlanAdapter;
import org.apache.doris.nereids.parser.NereidsParser;
import org.apache.doris.nereids.parser.SqlDialectHelper;
import org.apache.doris.nereids.trees.plans.commands.SetOptionsCommand;
import org.apache.doris.qe.protocol.RecordingMysqlChannel;
import org.apache.doris.utframe.TestWithFeService;

import org.apache.commons.codec.digest.DigestUtils;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.MockedConstruction;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;

public class StmtExecutorForwardFailureTest extends TestWithFeService {
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testRejectedForwardAfterRetryRespondsOnce(boolean batch) throws Exception {
        String first = "SET GLOBAL query_timeout=123";
        String original = batch ? first + ";SET sql_select_limit=456" : first;
        String converted = batch ? "SET GLOBAL query_timeout=789;INVALID SQL" : "INVALID SQL";
        RecordingMysqlChannel channel = new RecordingMysqlChannel();
        channel.setClientMultiStatements();
        ConnectContext ctx = new ConnectContext(new MysqlProtocolAdapter(channel));
        ctx.setCurrentUserIdentity(connectContext.getCurrentUserIdentity());
        ctx.setRemoteIP("127.0.0.1");
        ctx.setEnv(Env.getCurrentEnv());
        ctx.getSessionVariable().retryOriginSqlOnConvertFail = true;
        long initialLimit = ctx.getSessionVariable().getSqlSelectLimit();
        MysqlConnectProcessor processor = new MysqlConnectProcessor(ctx);
        Env follower = Mockito.spy(Env.getCurrentEnv());
        Mockito.doReturn(false).when(follower).isMaster();
        List<OriginStatement> forwarded = new ArrayList<>();
        byte[] error = {(byte) 0xff, 1, 2};
        ctx.setThreadLocalInfo();
        try (MockedStatic<Env> env = Mockito.mockStatic(Env.class, Mockito.CALLS_REAL_METHODS);
                MockedStatic<SqlDialectHelper> dialect = Mockito.mockStatic(SqlDialectHelper.class);
                MockedConstruction<MasterOpExecutor> masters = Mockito.mockConstruction(MasterOpExecutor.class,
                        (master, construction) -> {
                            forwarded.add((OriginStatement) construction.arguments().get(0));
                            Mockito.when(master.getProxyStatus()).thenReturn(QueryState.MysqlStateType.ERR.name());
                            Mockito.when(master.getStatusCode()).thenReturn(1105);
                            Mockito.when(master.getOutputPacket()).thenReturn(ByteBuffer.wrap(error));
                        })) {
            env.when(Env::getCurrentEnv).thenReturn(follower);
            dialect.when(() -> SqlDialectHelper.convertSqlByDialect(original, ctx.getSessionVariable()))
                    .thenReturn(converted);
            channel.queueRequest(("\003" + original).getBytes(StandardCharsets.UTF_8));
            processor.processOnce();
            Assertions.assertEquals(1, forwarded.size());
            Assertions.assertEquals(first, forwarded.get(0).originStmt);
            Assertions.assertEquals(0, forwarded.get(0).idx);
            Mockito.verify(masters.constructed().get(0)).setSqlHash(DigestUtils.md5Hex(first));
            Assertions.assertEquals(initialLimit, ctx.getSessionVariable().getSqlSelectLimit());
            Assertions.assertEquals(1, channel.getOutbound().size());
            Assertions.assertArrayEquals(error, channel.getOutbound().get(0).getPayload());

            channel.queueRequest(new byte[] {14 /* COM_PING */});
            processor.processOnce();
            Assertions.assertEquals(2, channel.getOutbound().size());
            Assertions.assertEquals(1, channel.getOutbound().get(1).getSequenceId());
            Assertions.assertEquals(0, channel.getOutbound().get(1).getPayload()[0]);
        } finally {
            connectContext.setThreadLocalInfo();
        }
    }

    @Test
    public void testFailedForwardDoesNotModifyReadOnlyVariable() throws Exception {
        String originalVersionComment = GlobalVariable.versionComment;
        String sql = "set global version_comment = 'rejected_forward'";
        StatementBase statement = new NereidsParser().parseSQL(sql).get(0);
        statement.setOrigStmt(new OriginStatement(sql, 0));
        StmtExecutor executor = new StmtExecutor(connectContext, statement);
        SetOptionsCommand command = (SetOptionsCommand) ((LogicalPlanAdapter) statement).getLogicalPlan();
        DdlException rejected = Assertions.assertThrows(DdlException.class,
                () -> command.run(connectContext, executor));
        Assertions.assertTrue(rejected.getMessage().contains("read only"));
        ByteBuffer errorPacket = ByteBuffer.wrap(new byte[] {(byte) 0xff, 1, 2});

        try (MockedConstruction<MasterOpExecutor> masters = Mockito.mockConstruction(MasterOpExecutor.class,
                (master, construction) -> {
                    Mockito.when(master.getProxyStatus()).thenReturn(QueryState.MysqlStateType.ERR.name());
                    Mockito.when(master.getErrMsg()).thenReturn(rejected.getMessage());
                    Mockito.when(master.getOutputPacket()).thenReturn(errorPacket);
                })) {
            Deencapsulation.invoke(executor, "forwardToMaster");

            Assertions.assertEquals(1, masters.constructed().size());
            Assertions.assertEquals(originalVersionComment, GlobalVariable.versionComment);
            Assertions.assertEquals(QueryState.MysqlStateType.ERR.name(), executor.getProxyStatus());
            Assertions.assertEquals(rejected.getMessage(), executor.getProxyErrMsg());
            Assertions.assertSame(errorPacket, executor.getOutputPacket());
        } finally {
            GlobalVariable.versionComment = originalVersionComment;
        }
    }

    @Test
    public void testForwardedViewDoesNotSendSetHash() throws Exception {
        String sql = "CREATE VIEW v AS SELECT 1 AS c";
        StatementBase statement = new NereidsParser().parseSQL(sql).get(0);
        statement.setOrigStmt(new OriginStatement(sql, 0));
        StmtExecutor executor = new StmtExecutor(connectContext, statement);
        try (MockedConstruction<MasterOpExecutor> masters = Mockito.mockConstruction(MasterOpExecutor.class)) {
            Deencapsulation.invoke(executor, "forwardToMaster");
            Mockito.verify(masters.constructed().get(0), Mockito.never()).setSqlHash(Mockito.any());
        }
    }

    @Test
    public void testSuccessfulForwardUpdatesSessionVariable() throws Exception {
        int originalTimeout = connectContext.getSessionVariable().getQueryTimeoutS();
        String originalHash = connectContext.getSqlHash();
        String sql = "set global query_timeout = 123";
        String sqlHash = DigestUtils.md5Hex(sql);
        StatementBase statement = new NereidsParser().parseSQL(sql).get(0);
        statement.setOrigStmt(new OriginStatement(sql, 0));
        StmtExecutor executor = new StmtExecutor(connectContext, statement);

        try (MockedConstruction<MasterOpExecutor> masters = Mockito.mockConstruction(MasterOpExecutor.class,
                (master, construction) -> Mockito.when(master.getProxyStatus())
                        .thenReturn(QueryState.MysqlStateType.OK.name()))) {
            connectContext.setSqlHash(sqlHash);
            Deencapsulation.invoke(executor, "forwardToMaster");

            Assertions.assertEquals(1, masters.constructed().size());
            Mockito.verify(masters.constructed().get(0)).setSqlHash(sqlHash);
            Assertions.assertEquals(123, connectContext.getSessionVariable().getQueryTimeoutS());
            Assertions.assertEquals(QueryState.MysqlStateType.OK.name(), executor.getProxyStatus());
        } finally {
            connectContext.getSessionVariable().setQueryTimeoutS(originalTimeout);
            connectContext.setSqlHash(originalHash);
        }
    }
}
