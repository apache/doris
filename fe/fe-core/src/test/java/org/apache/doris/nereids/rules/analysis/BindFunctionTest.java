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

package org.apache.doris.nereids.rules.analysis;

import org.apache.doris.common.Config;
import org.apache.doris.nereids.exceptions.AnalysisException;
import org.apache.doris.nereids.parser.NereidsParser;
import org.apache.doris.nereids.trees.expressions.LessThan;
import org.apache.doris.nereids.trees.expressions.literal.DateLiteral;
import org.apache.doris.nereids.util.MemoPatternMatchSupported;
import org.apache.doris.nereids.util.PlanChecker;
import org.apache.doris.utframe.TestWithFeService;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

public class BindFunctionTest extends TestWithFeService implements MemoPatternMatchSupported {

    private final NereidsParser parser = new NereidsParser();

    @Override
    protected void runBeforeAll() throws Exception {
        createDatabase("test");
        connectContext.setDatabase("test");
        connectContext.getSessionVariable().setDisableNereidsRules("PRUNE_EMPTY_PARTITION");
        createTables(
                "CREATE TABLE t1 (col1 date, col2 int) DISTRIBUTED BY HASH(col2)\n" + "BUCKETS 1\n" + "PROPERTIES(\n"
                        + "    \"replication_num\"=\"1\"\n" + ");",
                "CREATE TABLE t2 (col1 date, col2 int) DISTRIBUTED BY HASH(col2)\n" + "BUCKETS 1\n" + "PROPERTIES(\n"
                        + "    \"replication_num\"=\"1\"\n" + ");"
        );
        createTable("CREATE TABLE t_arr (id INT, arr2 ARRAY<INT>) DISTRIBUTED BY HASH(id) BUCKETS 1"
                + " PROPERTIES (\"replication_num\"=\"1\")");
    }

    @Test
    public void testTimeArithmExpr() {
        // TODO: need to fix the UT for datev2
        if (!Config.enable_date_conversion) {
            String sql = "SELECT * FROM t1 WHERE col1 < date '1994-01-01' + interval '1' year";

            PlanChecker.from(connectContext)
                    .analyze(sql)
                    .rewrite()
                    .matches(
                            logicalFilter(logicalOlapScan())
                                    .when(f -> ((LessThan) f.getPredicate()).right() instanceof DateLiteral)
                    );
        }
    }

    @Test
    void testJoinBindFunction() {
        String sql = "SELECT * FROM t1 LEFT JOIN t2 ON abs(t1.col2) = t2.col2 where t1.col2 > 10";

        PlanChecker.from(connectContext)
                .analyze(sql)
                .rewrite()
                .matches(
                        leftOuterLogicalJoin(
                                logicalProject(logicalFilter()),
                                logicalProject(logicalOlapScan())
                        ).when(join -> join.getHashJoinConjuncts().size() == 1)
                );
    }

    @Test
    void testRejectNonScalarFunctionsInLambda() {
        assertLambdaRejected("Window functions are not supported in lambda expressions",
                "SELECT array_map(x -> sum(x) OVER (), arr2) FROM t_arr",
                "SELECT array_filter(x -> row_number() OVER (ORDER BY x) > 0, arr2) FROM t_arr",
                "SELECT array_sort((x, y) -> row_number() OVER (ORDER BY x) - y, arr2) FROM t_arr");
        assertLambdaRejected("Aggregate functions are not supported in lambda expressions",
                "SELECT array_map(x -> abs(sum(x)), arr2) FROM t_arr",
                "SELECT array_exists(x -> count(*) > 0, arr2) FROM t_arr",
                "SELECT array_filter(x -> FALSE AND sum(x) > 0, arr2) FROM t_arr",
                "SELECT array_map(x -> max(id), arr2) FROM t_arr",
                "SELECT array_map(x -> array_map(y -> y + sum(x), [1]), arr2) FROM t_arr",
                "SELECT array_map(x -> array_map(y -> y, array_agg(x)), arr2) FROM t_arr");
        assertLambdaRejected("Function unnest is not supported in lambda expressions",
                "SELECT array_map(x -> unnest([1, 2]), arr2) FROM t_arr");
        assertLambdaRejected("Function Grouping is not supported in lambda expressions",
                "SELECT array_map(x -> grouping(x), arr2) FROM t_arr");
    }

    private void assertLambdaRejected(String message, String... sqls) {
        for (String sql : sqls) {
            AnalysisException exception = Assertions.assertThrows(AnalysisException.class,
                    () -> PlanChecker.from(connectContext).analyze(sql), sql);
            Assertions.assertEquals(message, exception.getMessage(), sql);
        }
    }

    @Test
    void testNonScalarInputsOutsideLambdaBody() {
        PlanChecker.from(connectContext).analyze("SELECT array_map(x -> abs(x), array_agg(col2)) FROM t1").rewrite();
        PlanChecker.from(connectContext).analyze(
                "SELECT array_map(x -> x + 1, array_agg(col2) OVER ()) FROM t1").rewrite();
    }

    @Test
    void testArraySortComparatorMustReturnInteger() {
        // The comparator returns -1, 0 or 1 for less than, equal to or greater than.
        String sql = "SELECT array_sort((x, y) -> x < y, arr2) FROM t_arr";
        AnalysisException exception = Assertions.assertThrows(AnalysisException.class,
                () -> PlanChecker.from(connectContext).analyze(sql));
        Assertions.assertTrue(exception.getMessage().contains("the lambda must return -1, 0 or 1 for less than,"
                + " equal to or greater than, but it returns BOOLEAN"), exception.getMessage());

        // Any integer type passes analysis. BE checks that the value is -1, 0 or 1.
        PlanChecker.from(connectContext).analyze("SELECT array_sort((x, y) -> x - y, arr2) FROM t_arr");
    }
}
