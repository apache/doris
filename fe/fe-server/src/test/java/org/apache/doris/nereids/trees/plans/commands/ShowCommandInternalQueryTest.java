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

import org.apache.doris.analysis.UserIdentity;
import org.apache.doris.arrowflight.protocol.FlightProtocolAdapter;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.EnvFactory;
import org.apache.doris.common.Status;
import org.apache.doris.common.jmockit.Deencapsulation;
import org.apache.doris.mysql.MysqlCommand;
import org.apache.doris.nereids.StatementContext;
import org.apache.doris.nereids.parser.NereidsParser;
import org.apache.doris.planner.Planner;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.qe.Coordinator;
import org.apache.doris.qe.CoordinatorContext;
import org.apache.doris.qe.StmtExecutor;
import org.apache.doris.thrift.TExplainLevel;
import org.apache.doris.thrift.TResultSinkType;
import org.apache.doris.thrift.TStatusCode;
import org.apache.doris.thrift.TUniqueId;
import org.apache.doris.utframe.TestWithFeService;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;

/**
 * SHOW ... WHERE and every SHOW TABLE STATUS answer from a query of their own. The frontend reads the rows
 * of that query, not the client, so their format must not follow the client's protocol, and the query must
 * leave the client's session as it was. The mocked backend takes any plan and returns no rows.
 */
class ShowCommandInternalQueryTest extends TestWithFeService {
    private static final List<String> STATEMENTS = ImmutableList.of(
            "SHOW TABLES FROM show_query_db WHERE table_name = 't'",
            "SHOW FULL TABLES FROM show_query_db WHERE table_name = 't'",
            "SHOW VIEWS FROM show_query_db WHERE table_name = 't'",
            "SHOW DATABASES WHERE schema_name = 'show_query_db'",
            "SHOW COLUMNS FROM show_query_db.t WHERE Field = 'k'",
            "SHOW FULL COLUMNS FROM show_query_db.t WHERE Field = 'k'",
            "SHOW TABLE STATUS FROM show_query_db",
            "SHOW TABLE STATUS FROM show_query_db LIKE 't'",
            "SHOW TABLE STATUS FROM show_query_db WHERE Name = 't'",
            "SHOW CHARSET WHERE rand() >= 0");

    @Override
    protected void runBeforeAll() throws Exception {
        createDatabaseAndUse("show_query_db");
        createTable("CREATE TABLE show_query_db.t (k INT) DISTRIBUTED BY HASH(k) BUCKETS 1"
                + " PROPERTIES ('replication_num' = '1')");
    }

    @AfterEach
    void restoreThreadContext() {
        connectContext.setThreadLocalInfo();
    }

    @Test
    void testRowsAreTextWhateverTheClientSpeaks() throws Exception {
        for (Map.Entry<String, ConnectContext> client : clients().entrySet()) {
            for (String sql : STATEMENTS) {
                String message = client.getKey() + ": " + sql;
                Coordinator query = run(startStatement(client.getValue(), sql), sql, null);
                CoordinatorContext sent = Deencapsulation.getField(query, "coordinatorContext");
                String sink = sent.dataSink.getExplainString("", TExplainLevel.NORMAL);
                Assertions.assertTrue(sink.contains(TResultSinkType.MYSQL_PROTOCOL.name()), message + "\n" + sink);
                Assertions.assertFalse(sent.queryOptions.isMysqlRowBinaryFormat(), message);
            }
        }
    }

    @Test
    void testClientSessionIsLeftAsItWas() throws Exception {
        for (Map.Entry<String, ConnectContext> entry : clients().entrySet()) {
            ConnectContext client = entry.getValue();
            for (String sql : STATEMENTS) {
                String message = entry.getKey() + ": " + sql;
                StmtExecutor executor = startStatement(client, sql);
                StatementContext statementContext = client.getStatementContext();
                TUniqueId queryId = client.queryId();

                run(executor, sql, null);

                Assertions.assertSame(client, ConnectContext.get(), message);
                Assertions.assertSame(executor, client.getExecutor(), message);
                Assertions.assertSame(statementContext, client.getStatementContext(), message);
                Assertions.assertSame(queryId, client.queryId(), message);
                Assertions.assertFalse(client.getState().isInternal(), message);
                Assertions.assertFalse(client.getState().isQuery(), message);
            }
        }
    }

    // KILL QUERY and the timeout of the statement reach the executor of the client's session.
    @Test
    void testCancellingTheStatementCancelsItsQuery() throws Exception {
        Status reason = new Status(TStatusCode.CANCELLED, "killed while the rows are read");
        for (Map.Entry<String, ConnectContext> client : clients().entrySet()) {
            for (String sql : STATEMENTS) {
                StmtExecutor executor = startStatement(client.getValue(), sql);
                RuntimeException e = Assertions.assertThrows(RuntimeException.class,
                        () -> run(executor, sql, reason), client.getKey() + ": " + sql);
                Assertions.assertTrue(e.getMessage().contains(reason.getErrorMsg()), e.getMessage());
            }
        }
    }

    private static Map<String, ConnectContext> clients() throws Exception {
        ConnectContext prepared = createDefaultCtx();
        prepared.setCommand(MysqlCommand.COM_STMT_EXECUTE);
        ConnectContext flight = new ConnectContext(new FlightProtocolAdapter("show-query-peer"));
        flight.setCurrentUserIdentity(UserIdentity.ROOT);
        flight.setRemoteIP("127.0.0.1");
        flight.setEnv(Env.getCurrentEnv());
        return ImmutableMap.of("MySQL", createDefaultCtx(), "MySQL prepared statement", prepared,
                "Arrow Flight SQL", flight);
    }

    private static StmtExecutor startStatement(ConnectContext client, String sql) {
        client.setThreadLocalInfo();
        client.getState().reset();
        client.setQueryId(new TUniqueId(1, 2));
        return new StmtExecutor(client, sql);
    }

    /**
     * Runs the statement and returns the coordinator of the query it answers from. With a reason to cancel,
     * the statement is cancelled while it reads the rows.
     */
    private static Coordinator run(StmtExecutor executor, String sql, Status cancelReason) throws Exception {
        ShowCommand command = (ShowCommand) new NereidsParser().parseSingle(sql);
        AtomicReference<Coordinator> query = new AtomicReference<>();
        EnvFactory factory = Mockito.spy(EnvFactory.getInstance());
        Mockito.doAnswer(create -> {
            Coordinator coordinator = Mockito.spy((Coordinator) create.callRealMethod());
            if (cancelReason != null) {
                Mockito.doAnswer(next -> {
                    executor.cancel(cancelReason, false);
                    return next.callRealMethod();
                }).when(coordinator).getNext();
            }
            Assertions.assertTrue(query.compareAndSet(null, coordinator), "a statement runs one query");
            return coordinator;
        }).when(factory).createCoordinator(Mockito.any(ConnectContext.class), Mockito.any(Planner.class),
                Mockito.any());
        try (MockedStatic<EnvFactory> factories = Mockito.mockStatic(EnvFactory.class)) {
            factories.when(EnvFactory::getInstance).thenReturn(factory);
            command.doRun(executor.getContext(), executor);
        }
        return query.get();
    }
}
