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
import org.apache.doris.nereids.trees.expressions.ArrayItemReference.ArrayItemSlot;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.LessThan;
import org.apache.doris.nereids.trees.expressions.Slot;
import org.apache.doris.nereids.trees.expressions.functions.scalar.Lambda;
import org.apache.doris.nereids.trees.expressions.literal.DateLiteral;
import org.apache.doris.nereids.trees.plans.Plan;
import org.apache.doris.nereids.types.ArrayType;
import org.apache.doris.nereids.types.UuidType;
import org.apache.doris.nereids.util.MemoPatternMatchSupported;
import org.apache.doris.nereids.util.PlanChecker;
import org.apache.doris.utframe.TestWithFeService;

import com.google.common.collect.ImmutableList;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;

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
                        + "    \"replication_num\"=\"1\"\n" + ");",
                "CREATE TABLE t_arr (id int, flag boolean, arr1 array<varchar(10)>, arr2 array<int>)\n"
                        + "DISTRIBUTED BY HASH(id) BUCKETS 1\n"
                        + "PROPERTIES(\n    \"replication_num\"=\"1\"\n);"
        );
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
    void testNestedLambdaCapturesOuterColumn() {
        List<String> sqls = ImmutableList.of(
                "SELECT array_map(a -> array_sum(array_map(b -> if(flag, b, 0), arr2)), arr1) FROM t_arr",
                "SELECT array_map(a -> array_sum(array_sortby(b -> if(flag, b, 0), arr2)), arr1) FROM t_arr",
                "SELECT array_map(a -> array_map(b -> array_map(c -> if(flag, b + c, id), arr2), arr2), arr1)"
                        + " FROM t_arr"
        );
        for (String sql : sqls) {
            Lambda innermostLambda = innermostLambda(PlanChecker.from(connectContext).analyze(sql).getPlan());
            // getInputSlots() never contains the lambda argument slots
            Set<String> capturedColumns = innermostLambda.getLambdaFunction().getInputSlots().stream()
                    .map(Slot::getName)
                    .collect(Collectors.toSet());
            Assertions.assertTrue(capturedColumns.contains("flag"), sql);
        }
    }

    @Test
    void testNestedLambdaSeesAllEnclosingLambdaArguments() {
        String sql = "SELECT array_map(a -> array_map(b -> array_map(c -> concat(a, b, c), arr1), arr1), arr1)"
                + " FROM t_arr";
        Lambda innermostLambda = innermostLambda(PlanChecker.from(connectContext).analyze(sql).getPlan());
        Set<ArrayItemSlot> lambdaArguments = innermostLambda.getLambdaFunction()
                .collect(ArrayItemSlot.class::isInstance);
        Assertions.assertEquals(ImmutableList.of("a", "b", "c"),
                lambdaArguments.stream().map(Slot::getName).sorted().collect(Collectors.toList()));
    }

    @Test
    void testNestedLambdaArgumentShadowsEnclosingArgument() {
        String sql = "SELECT array_map(x -> array_map(x -> x + 1, arr2), arr1) FROM t_arr";
        Lambda innermostLambda = innermostLambda(PlanChecker.from(connectContext).analyze(sql).getPlan());
        Set<ArrayItemSlot> bodySlots = innermostLambda.getLambdaFunction().collect(ArrayItemSlot.class::isInstance);
        Assertions.assertEquals(1, bodySlots.size());
        Assertions.assertEquals(innermostLambda.getLambdaArgument(0).getExprId(),
                bodySlots.iterator().next().getExprId());
        Assertions.assertTrue(innermostLambda.getLambdaFunction().getInputSlots().isEmpty());
    }

    @Test
    void testNestedLambdaUnknownColumn() {
        String sql = "SELECT array_map(a -> array_map(b -> unknown_col + b, arr2), arr1) FROM t_arr";
        AnalysisException exception = Assertions.assertThrows(AnalysisException.class,
                () -> PlanChecker.from(connectContext).analyze(sql));
        Assertions.assertTrue(exception.getMessage().contains("Unknown column 'unknown_col'"),
                exception.getMessage());
    }

    @Test
    void testArraySortLambdaAcceptsUuid() {
        String array = "ARRAY(CAST('00000000-0000-0000-0000-000000000002' AS UUID),"
                + " CAST('00000000-0000-0000-0000-000000000001' AS UUID))";
        for (String sql : List.of(
                "SELECT array_sort(" + array + ")",
                "SELECT array_sortby(x -> x, " + array + ")",
                "SELECT array_sort((a, b) -> CASE WHEN a < b THEN -1 WHEN a > b THEN 1 ELSE 0 END, "
                        + array + ")")) {
            Plan plan = PlanChecker.from(connectContext).analyze(sql).getPlan();
            Assertions.assertEquals(ArrayType.of(UuidType.INSTANCE), plan.getOutput().get(0).getDataType(), sql);
        }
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
        assertLambdaRejected("Aggregate functions are not supported in lambda expressions",
                "SELECT map_filter((k, v) -> sum(v) > k, map(1, 2))");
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

    @Test
    void testRejectDependentSubqueriesInLambda() {
        List<String> correlated = ImmutableList.of(
                "SELECT array_map(x -> (SELECT x), arr2) FROM t_arr",
                "SELECT array_exists(x -> EXISTS (SELECT 1 FROM t1 WHERE col2 = x), arr2) FROM t_arr",
                "SELECT array_exists(x -> NOT EXISTS (SELECT 1 FROM t1 WHERE col2 = x), arr2) FROM t_arr",
                "SELECT array_exists(x -> EXISTS (SELECT count(*) FROM t1 WHERE col2 = x), arr2) FROM t_arr",
                "SELECT array_map(x -> (SELECT max(col2) FROM t1 WHERE col2 = x), arr2) FROM t_arr",
                "SELECT array_map(x -> (SELECT max(col2) FROM t1 WHERE col2 > t_arr.id), arr2) FROM t_arr",
                "SELECT array_map(x -> array_map(y -> (SELECT x), [1]), [1])",
                "SELECT array_filter(x -> 1 IN (SELECT x), [1, 2])",
                "SELECT array_sort((x, y) -> (SELECT x - y), [1, 2])",
                "SELECT map_filter((k, v) -> EXISTS (SELECT 1 WHERE k = v), map(1, 2))"
        );
        for (String sql : correlated) {
            AnalysisException exception = Assertions.assertThrows(AnalysisException.class,
                    () -> PlanChecker.from(connectContext).analyze(sql), sql);
            Assertions.assertEquals("Correlated subqueries are not supported in lambda expressions",
                    exception.getMessage(), sql);
        }

        List<String> dependentIn = ImmutableList.of(
                "SELECT array_exists(x -> x IN (SELECT col2 FROM t1), arr2) FROM t_arr",
                "SELECT array_exists(x -> x NOT IN (SELECT col2 FROM t1), arr2) FROM t_arr",
                "SELECT array_filter(x -> abs(x) IN (SELECT col2 FROM t1), [1, 2])",
                "SELECT array_map(x -> array_map(y -> x IN (SELECT 1), [1]), [1])",
                "SELECT * FROM t_arr WHERE array_exists(x -> x IN (SELECT col2 FROM t1), arr2)"
        );
        for (String sql : dependentIn) {
            AnalysisException exception = Assertions.assertThrows(AnalysisException.class,
                    () -> PlanChecker.from(connectContext).analyze(sql), sql);
            Assertions.assertEquals("IN subqueries cannot compare lambda arguments", exception.getMessage(), sql);
        }
    }

    @Test
    void testIndependentSubqueriesInLambda() {
        List<String> sqls = ImmutableList.of(
                "SELECT array_map(x -> (SELECT 1), [1, 2])",
                "SELECT array_exists(x -> EXISTS (SELECT 1 FROM t1), arr2) FROM t_arr",
                "SELECT array_exists(x -> EXISTS (SELECT count(*) FROM t1), arr2) FROM t_arr",
                "SELECT array_map(x -> x + (SELECT max(col2) FROM t1), arr2) FROM t_arr",
                "SELECT array_map(x -> (SELECT x FROM (SELECT 3 AS x) t), [1, 2])",
                "SELECT array_filter(x -> 1 IN (SELECT 1), [1, 2])",
                "SELECT array_map(x -> if(false, (SELECT 1), x), [1, 2])",
                "SELECT array_map(x -> array_map(y -> y + (SELECT 1), [1]), [1])",
                "SELECT array_map(x -> array_map(y -> y, (SELECT [1])), [1])",
                "SELECT map_filter((k, v) -> EXISTS (SELECT 1), map(1, 2))",
                "SELECT array_sort((x, y) -> (SELECT 1), [1, 2])"
        );
        for (String sql : sqls) {
            PlanChecker.from(connectContext).analyze(sql).rewrite();
        }
    }

    @Test
    void testSubqueriesOutsideLambdaBody() {
        List<String> sqls = ImmutableList.of(
                "SELECT array_map(x -> x + 1, (SELECT array_agg(col2) FROM t1))",
                "SELECT array_filter(x -> x IN (1, 2), (SELECT array_agg(col2) FROM t1))",
                "SELECT (SELECT array_map(x -> x + 1, [1, 2]))",
                "SELECT array_map(x -> array_map(y -> x + y, [1]), [1])"
        );
        for (String sql : sqls) {
            PlanChecker.from(connectContext).analyze(sql).rewrite();
        }
    }

    private static Lambda innermostLambda(Plan plan) {
        List<Lambda> innermostLambdas = plan.<Plan>collect(node -> true).stream()
                .flatMap(node -> node.getExpressions().stream())
                .flatMap(expression -> expression.<Lambda>collect(Lambda.class::isInstance).stream())
                .filter(lambda -> lambda.getLambdaFunction().<Expression>collect(Lambda.class::isInstance).isEmpty())
                .collect(Collectors.toList());
        Assertions.assertEquals(1, innermostLambdas.size());
        return innermostLambdas.get(0);
    }
}
