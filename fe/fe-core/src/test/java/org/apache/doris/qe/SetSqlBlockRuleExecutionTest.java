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

import org.apache.doris.analysis.IntLiteral;
import org.apache.doris.analysis.SetType;
import org.apache.doris.analysis.SetVar;
import org.apache.doris.common.Config;
import org.apache.doris.mysql.MysqlCommand;
import org.apache.doris.thrift.TMasterOpRequest;
import org.apache.doris.thrift.TMasterOpResult;
import org.apache.doris.utframe.TestWithFeService;

import org.apache.commons.codec.digest.DigestUtils;
import org.apache.thrift.TDeserializer;
import org.apache.thrift.TSerializer;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.ByteBuffer;

public class SetSqlBlockRuleExecutionTest extends TestWithFeService {
    private static final String RULE = "test_set_execution_hash_rule";

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testForwardedGlobalSet(boolean legacyRequest) throws Exception {
        String sql = "SET GLOBAL query_timeout=123";
        String hash = DigestUtils.md5Hex(sql);
        int originalGlobal = VariableMgr.getDefaultSessionVariable().getQueryTimeoutS();
        boolean originalIgnoreAdmin = Config.sql_block_rule_ignore_admin;
        ConnectContext proxy = ConnectContext.forMysqlProxy("set-rule-forward");
        try {
            Config.sql_block_rule_ignore_admin = false;
            createHashRule(sql);
            FEOpExecutor forwarder = new FEOpExecutor(null, new OriginStatement(sql, 0), connectContext, false);
            if (!legacyRequest) {
                // The sending executor supplies the effective hash for a normal forward request.
                forwarder.setSqlHash(hash);
            }
            TMasterOpRequest request = forwarder.buildStmtForwardParams();
            TMasterOpRequest received = new TMasterOpRequest();
            new TDeserializer().deserialize(received, new TSerializer().serialize(request));
            Assertions.assertEquals(!legacyRequest, received.isSetSqlHash());

            TMasterOpResult result = new MysqlConnectProcessor(proxy).proxyExecute(received);
            Assertions.assertEquals(hash, proxy.getSqlHash());
            Assertions.assertEquals(QueryState.MysqlStateType.ERR.name(), result.getStatus());
            Assertions.assertTrue(result.getErrMessage().contains("sql match hash sql block rule: " + RULE));
            Assertions.assertEquals(originalGlobal, VariableMgr.getDefaultSessionVariable().getQueryTimeoutS());
        } finally {
            connectContext.setThreadLocalInfo();
            executeSql("DROP SQL_BLOCK_RULE IF EXISTS " + RULE);
            Config.sql_block_rule_ignore_admin = originalIgnoreAdmin;
            VariableMgr.setVar(connectContext.getSessionVariable(),
                    new SetVar(SetType.GLOBAL, SessionVariable.QUERY_TIMEOUT, new IntLiteral(originalGlobal)));
        }
    }

    @Test
    public void testPreparedSetUsesSavedHash() throws Exception {
        String blockedSql = "SET sql_select_limit=501";
        boolean originalIgnoreAdmin = Config.sql_block_rule_ignore_admin;
        try {
            Config.sql_block_rule_ignore_admin = false;
            createHashRule(blockedSql);
            ConnectContext context = createDefaultCtx();
            MysqlConnectProcessor processor = new MysqlConnectProcessor(context);
            context.setCommand(MysqlCommand.COM_QUERY);
            processor.executeQuery("SET sql_select_limit=100");
            Assertions.assertEquals(100, context.getSessionVariable().getSqlSelectLimit());

            PreparedStatementContext blocked = prepare(processor, context, blockedSql);
            PreparedStatementContext allowed = prepare(processor, context, "SET sql_select_limit=200");
            context.setCommand(MysqlCommand.COM_QUERY);
            processor.executeQuery("SET query_timeout=300");
            String previousHash = context.getSqlHash();

            execute(processor, context, blocked);
            Assertions.assertEquals(QueryState.MysqlStateType.ERR, context.getState().getStateType());
            Assertions.assertTrue(context.getState().getErrorMessage().contains("sql match hash sql block rule: " + RULE));
            Assertions.assertEquals(100, context.getSessionVariable().getSqlSelectLimit());
            Assertions.assertEquals(previousHash, context.getSqlHash());

            // The connection may also retain the hash of a rejected ordinary statement.
            context.setCommand(MysqlCommand.COM_QUERY);
            processor.executeQuery(blockedSql);
            Assertions.assertEquals(QueryState.MysqlStateType.ERR, context.getState().getStateType());
            previousHash = context.getSqlHash();
            execute(processor, context, allowed);
            Assertions.assertEquals(QueryState.MysqlStateType.OK, context.getState().getStateType(),
                    context.getState().getErrorMessage());
            Assertions.assertEquals(200, context.getSessionVariable().getSqlSelectLimit());
            Assertions.assertEquals(previousHash, context.getSqlHash());
        } finally {
            connectContext.setThreadLocalInfo();
            executeSql("DROP SQL_BLOCK_RULE IF EXISTS " + RULE);
            Config.sql_block_rule_ignore_admin = originalIgnoreAdmin;
        }
    }

    @Test
    public void testForwardedPreparedSetUsesSavedHash() throws Exception {
        String sql = "SET sql_select_limit=501";
        boolean originalIgnoreAdmin = Config.sql_block_rule_ignore_admin;
        ConnectContext proxy = ConnectContext.forMysqlProxy("set-rule-prepared-forward");
        try {
            Config.sql_block_rule_ignore_admin = false;
            createHashRule(sql);
            FEOpExecutor forwarder = new FEOpExecutor(null, new OriginStatement(sql, 0), connectContext, false);
            forwarder.setSqlHash(DigestUtils.md5Hex(sql));
            TMasterOpRequest request = forwarder.buildStmtForwardParams();
            request.setPrepareExecuteBuffer(new byte[0]);

            TMasterOpResult result = new MysqlConnectProcessor(proxy).proxyExecute(request);
            Assertions.assertEquals(QueryState.MysqlStateType.ERR.name(), result.getStatus());
            Assertions.assertTrue(result.getErrMessage().contains("sql match hash sql block rule: " + RULE));
            Assertions.assertEquals(connectContext.getSessionVariable().getSqlSelectLimit(),
                    proxy.getSessionVariable().getSqlSelectLimit());
        } finally {
            connectContext.setThreadLocalInfo();
            executeSql("DROP SQL_BLOCK_RULE IF EXISTS " + RULE);
            Config.sql_block_rule_ignore_admin = originalIgnoreAdmin;
        }
    }

    private void createHashRule(String sql) throws Exception {
        executeSql("CREATE SQL_BLOCK_RULE " + RULE + " PROPERTIES (\"sqlHash\"=\""
                + DigestUtils.md5Hex(sql) + "\", \"global\"=\"true\", \"enable\"=\"true\")");
    }

    private PreparedStatementContext prepare(MysqlConnectProcessor processor, ConnectContext context, String sql)
            throws Exception {
        context.setCommand(MysqlCommand.COM_STMT_PREPARE);
        processor.executeQuery(sql);
        Assertions.assertEquals(QueryState.MysqlStateType.NOOP, context.getState().getStateType(),
                context.getState().getErrorMessage());
        PreparedStatementContext prepared = context.getPreparedStementContext(context.getExecutor().getPrepareStmtName());
        Assertions.assertNotNull(prepared);
        Assertions.assertEquals(DigestUtils.md5Hex(sql), prepared.getSqlHash());
        return prepared;
    }

    private void execute(MysqlConnectProcessor processor, ConnectContext context, PreparedStatementContext prepared) {
        context.getState().reset();
        context.setCommand(MysqlCommand.COM_STMT_EXECUTE);
        processor.handleExecute(prepared.command, Long.parseLong(prepared.command.getName()), prepared,
                ByteBuffer.allocate(0), null);
    }
}
