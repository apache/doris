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

package org.apache.doris.nereids;

import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.Table;
import org.apache.doris.connector.ConnectorSessionBuilder;
import org.apache.doris.connector.jdbc.JdbcCatalogProperties;
import org.apache.doris.connector.jdbc.JdbcConnectorMetadata;
import org.apache.doris.connector.jdbc.client.JdbcConnectorClient;
import org.apache.doris.connector.jdbc.client.JdbcFieldInfo;
import org.apache.doris.connector.spi.ConnectorStatementScope;
import org.apache.doris.connector.spi.ConnectorType;
import org.apache.doris.datasource.connector.converter.ConnectorColumnConverter;
import org.apache.doris.nereids.glue.LogicalPlanAdapter;
import org.apache.doris.nereids.parser.NereidsParser;
import org.apache.doris.nereids.properties.PhysicalProperties;
import org.apache.doris.nereids.trees.plans.commands.ExplainCommand.ExplainLevel;
import org.apache.doris.nereids.trees.plans.commands.insert.InsertIntoTableCommand;
import org.apache.doris.tablefunction.QueryTableValueFunction;
import org.apache.doris.utframe.TestWithFeService;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

/** {@link NereidsPlanner#plan} ends the planning of the statement's connector scope. */
public class NereidsPlannerConnectorPlanningTest extends TestWithFeService {

    @Override
    protected void runBeforeAll() throws Exception {
        createDatabaseAndUse("connector_planning");
    }

    @Test
    public void planEndsConnectorPlanningWhetherItSucceedsOrFails() {
        // Identical scans share their planned ranges only within one plan, so what a connector keeps for planning
        // must not outlive the plan, whether the plan is complete or planning fails; the values the statement keeps
        // stay. MUTATION: planWithLock's cleanup (releasePlannerResources) not ending connector planning -> red for
        // both statements.
        assertPlanEndsConnectorPlanning("select 1", true);
        assertPlanEndsConnectorPlanning("select * from no_such_table", false);
    }

    @Test
    public void querySchemaIsResolvedBeforeLockingInsertTarget() throws Exception {
        createTable("CREATE TABLE sink (k INT) DUPLICATE KEY(k) DISTRIBUTED BY HASH(k) BUCKETS 1 "
                + "PROPERTIES ('replication_num'='1')");
        Table sink = Env.getCurrentInternalCatalog().getDbOrMetaException("connector_planning")
                .getTableOrMetaException("sink");
        List<Boolean> writableDuringLookup = new ArrayList<>();
        JdbcConnectorClient client = Mockito.mock(JdbcConnectorClient.class);
        JdbcFieldInfo field = Mockito.mock(JdbcFieldInfo.class);
        Mockito.when(field.getColumnName()).thenReturn("k");
        Mockito.when(client.jdbcTypeToConnectorType(field)).thenReturn(ConnectorType.of("INT"));
        Mockito.when(client.getColumnsFromQuery(Mockito.anyString())).thenAnswer(invocation -> {
            boolean writable = sink.tryWriteLock(0, TimeUnit.MILLISECONDS);
            if (writable) {
                sink.writeUnlock();
            }
            writableDuringLookup.add(writable);
            return List.of(field);
        });
        JdbcConnectorMetadata metadata = new JdbcConnectorMetadata(client, Mockito.mock(JdbcCatalogProperties.class));
        String sql = "INSERT INTO sink SELECT k FROM query('catalog'='remote', 'query'='SELECT 1 AS k')"
                + " UNION ALL SELECT k FROM QUERY('catalog'='remote', 'query'='SELECT 2 AS k')";
        try (MockedStatic<QueryTableValueFunction> factory = Mockito.mockStatic(QueryTableValueFunction.class);
                StatementContext statement = createStatementCtx(sql)) {
            // Preload and binding construct distinct TVFs. Only the connector's statement cache is shared.
            factory.when(() -> QueryTableValueFunction.createQueryTableValueFunction(Mockito.anyMap()))
                    .thenAnswer(invocation -> queryFunction(metadata, invocation.getArgument(0)));
            InsertIntoTableCommand insert = (InsertIntoTableCommand) new NereidsParser().parseSingle(sql);
            new NereidsPlanner(statement).planWithLock(insert.getLogicalQuery(), PhysicalProperties.ANY,
                    ExplainLevel.ANALYZED_PLAN);
            Assertions.assertEquals(List.of(true, true), writableDuringLookup);
        }
    }

    private QueryTableValueFunction queryFunction(JdbcConnectorMetadata metadata, Map<String, String> properties)
            throws Exception {
        QueryTableValueFunction tvf = Mockito.mock(QueryTableValueFunction.class, Mockito.CALLS_REAL_METHODS);
        Mockito.doAnswer(invocation -> ConnectorColumnConverter.convertColumns(metadata.getColumnsFromQuery(
                ConnectorSessionBuilder.from(connectContext).withCatalogId(1L).build(),
                properties.get("query")).getColumns())).when(tvf).getTableColumns();
        return tvf;
    }

    private void assertPlanEndsConnectorPlanning(String sql, boolean planned) {
        StatementContext statementContext = new StatementContext();
        ConnectorStatementScope scope = statementContext.getOrCreateConnectorStatementScope();
        Object memo = scope.computeIfAbsentForPlanning("memo", Object::new);
        Object table = scope.computeIfAbsent("table", Object::new);
        NereidsPlanner planner = new NereidsPlanner(statementContext);
        LogicalPlanAdapter statement = new LogicalPlanAdapter(new NereidsParser().parseSingle(sql), statementContext);

        if (planned) {
            planner.plan(statement);
        } else {
            Assertions.assertThrows(RuntimeException.class, () -> planner.plan(statement));
        }

        Assertions.assertNotSame(memo, scope.computeIfAbsentForPlanning("memo", Object::new), sql);
        Assertions.assertSame(table, scope.computeIfAbsent("table", Object::new), sql);
    }
}
