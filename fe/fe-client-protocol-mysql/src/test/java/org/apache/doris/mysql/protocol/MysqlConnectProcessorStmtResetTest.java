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

import org.apache.doris.common.ErrorCode;
import org.apache.doris.mysql.DummyMysqlChannel;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.qe.PreparedStatementContext;
import org.apache.doris.qe.QueryState.MysqlStateType;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

public class MysqlConnectProcessorStmtResetTest {
    @Test
    public void testHandleStmtResetReturnsOkForKnownStatement() throws Exception {
        ConnectContext ctx = new ConnectContext(new MysqlProtocolAdapter(new DummyMysqlChannel()));
        ctx.getSessionVariable().enableServeSidePreparedStatement = true;
        ctx.addPreparedStatementContext("1", new PreparedStatementContext(null, ctx, null, "select 1"));
        MysqlConnectProcessor processor = new MysqlConnectProcessor(ctx);

        ctx.getState().reset();
        processor.handleStmtResetById(1);

        Assertions.assertEquals(MysqlStateType.OK, ctx.getState().getStateType());
    }

    @Test
    public void testHandleStmtResetReturnsErrorForUnknownStatement() {
        ConnectContext ctx = new ConnectContext(new MysqlProtocolAdapter(new DummyMysqlChannel()));
        MysqlConnectProcessor processor = new MysqlConnectProcessor(ctx);

        ctx.getState().reset();
        processor.handleStmtResetById(1);

        Assertions.assertEquals(MysqlStateType.ERR, ctx.getState().getStateType());
        Assertions.assertEquals(ErrorCode.ERR_UNKNOWN_STMT_HANDLER, ctx.getState().getErrorCode());
        Assertions.assertTrue(ctx.getState().getErrorMessage().contains("mysqld_stmt_reset"));
    }
}
