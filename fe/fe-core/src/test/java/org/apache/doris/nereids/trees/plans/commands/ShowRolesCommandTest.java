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

import org.apache.doris.catalog.Column;
import org.apache.doris.common.FeConstants;
import org.apache.doris.nereids.parser.NereidsParser;
import org.apache.doris.nereids.trees.plans.logical.LogicalPlan;
import org.apache.doris.qe.ShowResultSet;
import org.apache.doris.utframe.TestWithFeService;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;
import java.util.function.Function;
import java.util.stream.Collectors;

public class ShowRolesCommandTest extends TestWithFeService {

    private final String dbName = "test";
    private final String tableName = "test_table";

    @Override
    protected void runBeforeAll() throws Exception {
        FeConstants.runningUnitTest = true;

        createDatabase(dbName);
        String createTableSql = String.format("create table %s.%s(d1 date, k1 int, k2 bigint)"
            + "duplicate key(d1, k1) "
            + "distributed by hash(k1) buckets 1 "
            + "properties('replication_num' = '1');", dbName, tableName);
        createTable(createTableSql);
    }

    @Test
    public void testGetColPriv() throws Exception {
        String roleName = "test_role_col";
        createRole(roleName);
        grantPriv(String.format("grant select_priv(k1) on %s.%s to role %s", dbName, tableName, roleName));

        String sql = "show roles";
        LogicalPlan plan = new NereidsParser().parseSingle(sql);
        Assertions.assertInstanceOf(ShowRolesCommand.class, plan);
        ShowResultSet showResultSet = ((ShowRolesCommand) plan).doRun(connectContext, null);

        Assertions.assertEquals(14, showResultSet.getMetaData().getColumnCount());
        Assertions.assertEquals(showResultSet.getMetaData().getColumnCount(),
            showResultSet.getResultRows().get(0).size());

        Map<String, Column> columnMap = showResultSet
            .getMetaData()
            .getColumns()
            .stream()
            .collect(Collectors.toMap(Column::getName, Function.identity()));
        Assertions.assertTrue(columnMap.containsKey("ColPrivs"));

        boolean hasTestRole = false;
        List<List<String>> retRows = showResultSet.getResultRows();
        for (List<String> row : retRows) {
            if (row.get(0).equals(roleName)) {
                hasTestRole = true;
                Assertions.assertEquals(showResultSet.getMetaData().getColumnCount(), row.size());
                //TablePrivs should be null
                Assertions.assertEquals(FeConstants.null_string, row.get(6));
                //ColPrivs
                Assertions.assertEquals(String.format("internal.%s.%s: Select_priv[k1]", dbName, tableName),
                    row.get(13));
                break;
            }
        }
        Assertions.assertTrue(hasTestRole);
    }

    @Test
    public void testGetTablePriv() throws Exception {
        String roleName = "test_role_tbl";
        grantPriv(String.format("grant select_priv, load_priv on %s.%s to role %s", dbName, tableName, roleName));

        String sql = "show roles";
        LogicalPlan plan = new NereidsParser().parseSingle(sql);
        Assertions.assertInstanceOf(ShowRolesCommand.class, plan);
        ShowResultSet showResultSet = ((ShowRolesCommand) plan).doRun(connectContext, null);

        Assertions.assertEquals(14, showResultSet.getMetaData().getColumnCount());
        Assertions.assertEquals(showResultSet.getMetaData().getColumnCount(),
            showResultSet.getResultRows().get(0).size());

        Map<String, Column> columnMap = showResultSet
            .getMetaData()
            .getColumns()
            .stream()
            .collect(Collectors.toMap(Column::getName, Function.identity()));
        Assertions.assertTrue(columnMap.containsKey("ColPrivs"));

        boolean hasTestRole = false;
        List<List<String>> retRows = showResultSet.getResultRows();
        for (List<String> row : retRows) {
            if (row.get(0).equals(roleName)) {
                hasTestRole = true;
                Assertions.assertEquals(showResultSet.getMetaData().getColumnCount(), row.size());
                //TablePrivs
                Assertions.assertEquals(String.format("internal.%s.%s: Select_priv,Load_priv", dbName, tableName),
                    row.get(6));
                //ColPrivs should be null
                Assertions.assertEquals(FeConstants.null_string, row.get(13));
                break;
            }
        }
        Assertions.assertTrue(hasTestRole);
    }
}

