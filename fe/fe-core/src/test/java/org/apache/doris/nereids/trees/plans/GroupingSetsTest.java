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

package org.apache.doris.nereids.trees.plans;

import org.apache.doris.nereids.exceptions.AnalysisException;
import org.apache.doris.nereids.rules.rewrite.ConstantPropagation;
import org.apache.doris.nereids.trees.expressions.Cast;
import org.apache.doris.nereids.trees.expressions.LessThan;
import org.apache.doris.nereids.trees.expressions.SlotReference;
import org.apache.doris.nereids.trees.expressions.literal.BooleanLiteral;
import org.apache.doris.nereids.trees.expressions.literal.DoubleLiteral;
import org.apache.doris.nereids.trees.plans.algebra.SetOperation;
import org.apache.doris.nereids.trees.plans.logical.LogicalAggregate;
import org.apache.doris.nereids.trees.plans.logical.LogicalFilter;
import org.apache.doris.nereids.trees.plans.logical.LogicalJoin;
import org.apache.doris.nereids.trees.plans.logical.LogicalRecursiveUnion;
import org.apache.doris.nereids.trees.plans.logical.LogicalRepeat;
import org.apache.doris.nereids.trees.plans.logical.LogicalUnion;
import org.apache.doris.nereids.types.DataType;
import org.apache.doris.nereids.types.DecimalV2Type;
import org.apache.doris.nereids.types.DoubleType;
import org.apache.doris.nereids.util.PlanChecker;
import org.apache.doris.qe.GlobalVariable;
import org.apache.doris.utframe.TestWithFeService;

import com.google.common.collect.ImmutableList;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

public class GroupingSetsTest extends TestWithFeService {
    @Override
    protected void runBeforeAll() throws Exception {
        createDatabase("test");
        useDatabase("test");

        createTable("CREATE TABLE `t1` (\n"
                + " `k1` bigint(20) NULL,\n"
                + " `k2` bigint(20) NULL,\n"
                + " `k3` bigint(20) not NULL,\n"
                + " `k4` bigint(20) not NULL,\n"
                + " `k5` bigint(20) NULL\n"
                + ") ENGINE=OLAP\n"
                + "DUPLICATE KEY(`k1`)\n"
                + "COMMENT 'OLAP'\n"
                + "DISTRIBUTED BY HASH(`k2`) BUCKETS 1\n"
                + "PROPERTIES (\n"
                + "\"replication_allocation\" = \"tag.location.default: 1\",\n"
                + "\"in_memory\" = \"false\",\n"
                + "\"storage_format\" = \"V2\",\n"
                + "\"disable_auto_compaction\" = \"false\"\n"
                + ");");
        createTable("CREATE TABLE t_decimal (id INT NOT NULL, v DECIMAL(38,37) NOT NULL) "
                + "ENGINE=OLAP DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1 "
                + "PROPERTIES ('replication_num' = '1')");
        createTable("CREATE TABLE t_decimal_pair (id INT NOT NULL, a DECIMAL(38,37) NULL, "
                + "v DECIMAL(38,37) NOT NULL) ENGINE=OLAP DUPLICATE KEY(id) "
                + "DISTRIBUTED BY HASH(id) BUCKETS 1 PROPERTIES ('replication_num' = '1')");
        createTable("CREATE TABLE t_decimal_narrow (id INT NOT NULL, a DECIMAL(38,37) NULL, "
                + "v DECIMAL(38,38) NOT NULL) ENGINE=OLAP DUPLICATE KEY(id) "
                + "DISTRIBUTED BY HASH(id) BUCKETS 1 PROPERTIES ('replication_num' = '1')");
        createTable("CREATE TABLE t_decimal_float_midpoint (id INT NOT NULL, a DECIMAL(26,25) NOT NULL) "
                + "ENGINE=OLAP DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1 "
                + "PROPERTIES ('replication_num' = '1')");
    }

    @Test
    public void testOutOfRangeDecimalPredicatesKeepGroupingNullability() {
        Plan plan = PlanChecker.from(connectContext).analyze("SELECT v, v = 10, v IN (10), "
                + "v BETWEEN 10 AND 11, v <=> 10 FROM t_decimal "
                + "GROUP BY GROUPING SETS ((v), ())").getPlan();
        // The empty grouping set makes the base column nullable after comparison binding.
        for (int i = 0; i < 4; i++) {
            Assertions.assertTrue(plan.getOutput().get(i).nullable());
        }
        Assertions.assertFalse(plan.getOutput().get(4).nullable());
    }

    @Test
    public void testInteriorDecimalComparisonMatchesExplicitGroup() {
        Assertions.assertDoesNotThrow(() -> PlanChecker.from(connectContext).analyze(
                "SELECT v < CAST(0 AS DECIMAL(38,35)), COUNT(*) FROM t_decimal "
                        + "GROUP BY CAST(v AS DECIMAL(38,35)) < CAST(0 AS DECIMAL(38,35))").getPlan());
        Assertions.assertDoesNotThrow(() -> PlanChecker.from(connectContext).analyze(
                "SELECT v < CAST(CAST(0 AS INT) AS DECIMAL(38,35)), COUNT(*) FROM t_decimal "
                        + "GROUP BY CAST(v AS DECIMAL(38,35)) < CAST(CAST(0 AS INT) AS DECIMAL(38,35))").getPlan());
        Assertions.assertDoesNotThrow(() -> PlanChecker.from(connectContext).analyze(
                "SELECT v < CAST(CAST(0 AS LARGEINT) AS DECIMAL(38,35)), COUNT(*) FROM t_decimal "
                        + "GROUP BY CAST(v AS DECIMAL(38,35)) < CAST(CAST(0 AS LARGEINT) AS DECIMAL(38,35))").getPlan());
        Assertions.assertDoesNotThrow(() -> PlanChecker.from(connectContext).analyze(
                "SELECT v < CAST('0' AS DECIMAL(38,35)), COUNT(*) FROM t_decimal "
                        + "GROUP BY CAST(v AS DECIMAL(38,35)) < CAST('0' AS DECIMAL(38,35))").getPlan());
        Assertions.assertDoesNotThrow(() -> PlanChecker.from(connectContext).analyze(
                "SELECT v < CAST(1 - 1 AS DECIMAL(38,35)), COUNT(*) FROM t_decimal "
                        + "GROUP BY CAST(v AS DECIMAL(38,35)) < CAST(1 - 1 AS DECIMAL(38,35))").getPlan());
        Assertions.assertDoesNotThrow(() -> PlanChecker.from(connectContext).analyze(
                "SELECT v < CAST(ABS(0) AS DECIMAL(38,35)), COUNT(*) FROM t_decimal "
                        + "GROUP BY CAST(v AS DECIMAL(38,35)) < CAST(ABS(0) AS DECIMAL(38,35))").getPlan());
        Assertions.assertDoesNotThrow(() -> PlanChecker.from(connectContext).analyze(
                "SELECT v < CAST(CASE WHEN TRUE THEN 0 ELSE 1 END AS DECIMAL(38,35)), COUNT(*) FROM t_decimal "
                        + "GROUP BY CAST(v AS DECIMAL(38,35)) "
                        + "< CAST(CASE WHEN TRUE THEN 0 ELSE 1 END AS DECIMAL(38,35))").getPlan());
        Assertions.assertDoesNotThrow(() -> PlanChecker.from(connectContext).analyze(
                "SELECT v < TRY_CAST(0 AS DECIMAL(38,35)), COUNT(*) FROM t_decimal "
                        + "GROUP BY CAST(v AS DECIMAL(38,35)) < TRY_CAST(0 AS DECIMAL(38,35))").getPlan());
        boolean previous = GlobalVariable.enableNewTypeCoercionBehavior;
        GlobalVariable.enableNewTypeCoercionBehavior = false;
        try {
            Assertions.assertDoesNotThrow(() -> PlanChecker.from(connectContext).analyze(
                    "SELECT v < CAST(0 AS DECIMAL(38,35)), COUNT(*) FROM t_decimal "
                            + "GROUP BY v < CAST(0 AS DECIMAL(38,35))").getPlan());
            Assertions.assertDoesNotThrow(() -> PlanChecker.from(connectContext).analyze(
                    "SELECT v < CAST(0 AS DECIMAL(38,35)), COUNT(*) FROM t_decimal "
                            + "GROUP BY CAST(v AS DOUBLE) < CAST(CAST(0 AS DECIMAL(38,35)) AS DOUBLE)").getPlan());
        } finally {
            GlobalVariable.enableNewTypeCoercionBehavior = previous;
        }
    }

    @Test
    public void testUnresolvedDecimalBoundRequiresSameGroupingExpression() {
        String bound = "CAST(CRC32('x') % 2 AS DECIMAL(38,35))";
        String implicit = "v < " + bound;
        String explicit = "CAST(v AS DECIMAL(38,35)) < " + bound;
        for (String key : new String[] {implicit, explicit}) {
            Assertions.assertDoesNotThrow(() -> PlanChecker.from(connectContext).analyze(
                    "SELECT " + key + ", COUNT(*) FROM t_decimal GROUP BY " + key).getPlan());
        }
        // A later bound substitution can distinguish the source range from the rounded CAST range.
        Assertions.assertThrows(AnalysisException.class, () -> PlanChecker.from(connectContext).analyze(
                "SELECT " + implicit + ", COUNT(*) FROM t_decimal GROUP BY " + explicit).getPlan());
        Assertions.assertThrows(AnalysisException.class, () -> PlanChecker.from(connectContext).analyze(
                "SELECT " + explicit + ", COUNT(*) FROM t_decimal GROUP BY " + implicit).getPlan());
        Assertions.assertThrows(AnalysisException.class, () -> PlanChecker.from(connectContext).analyze(
                "SELECT GROUPING(" + implicit + "), COUNT(*) FROM t_decimal "
                        + "GROUP BY GROUPING SETS ((" + explicit + "), ())").getPlan());
        String functionBound = "CAST(DAMERAU_LEVENSHTEIN_DISTANCE('a', 'b') AS DECIMAL(38,35))";
        AnalysisException error = Assertions.assertThrows(AnalysisException.class,
                () -> PlanChecker.from(connectContext).analyze(
                        "SELECT v < " + functionBound + ", COUNT(*) FROM t_decimal "
                                + "GROUP BY CAST(v AS DECIMAL(38,35)) < " + functionBound).getPlan());
        Assertions.assertTrue(error.getMessage().contains("GROUP BY"));
    }

    @Test
    public void testUnresolvedDecimalGroupKeysStayDistinct() {
        String bound = "CAST(CRC32('x') % 2 AS DECIMAL(38,35))";
        String implicit = "v < " + bound;
        String explicit = "CAST(v AS DECIMAL(38,35)) < " + bound;
        for (boolean reversed : new boolean[] {false, true}) {
            String first = reversed ? explicit : implicit;
            String second = reversed ? implicit : explicit;
            Plan plan = PlanChecker.from(connectContext).analyze(
                    "SELECT GROUPING(" + implicit + "), GROUPING(" + explicit + "), COUNT(*) "
                            + "FROM t_decimal GROUP BY GROUPING SETS ((" + first + "), (" + second + "))")
                    .getPlan();
            LogicalRepeat<?> repeat = (LogicalRepeat<?>) plan.collectFirst(
                    node -> node instanceof LogicalRepeat).get();
            Assertions.assertNotEquals(repeat.getGroupingSets().get(0).get(0),
                    repeat.getGroupingSets().get(1).get(0));
        }
        Plan plan = PlanChecker.from(connectContext).analyze(
                "SELECT " + implicit + ", " + explicit + ", COUNT(*) FROM t_decimal "
                        + "GROUP BY " + implicit + ", " + explicit).getPlan();
        LogicalAggregate<?> aggregate = (LogicalAggregate<?>) plan.collectFirst(
                node -> node instanceof LogicalAggregate).get();
        Assertions.assertEquals(2, aggregate.getGroupByExpressions().size());
    }

    @Test
    public void testVolatileDecimalGroupKeyMatchesItself() {
        String key = "v < CAST(RANDOM() AS DECIMAL(38,35))";
        Assertions.assertDoesNotThrow(() -> PlanChecker.from(connectContext).analyze(
                "SELECT " + key + ", SUM(IF(" + key + ", 1, 0)) FROM t_decimal GROUP BY " + key)
                .getPlan());
    }

    @Test
    public void testUniformDecimalGroupKeepsBeCasts() {
        for (String groupBy : new String[] {"a, v, id", "CAST(a AS DOUBLE), CAST(v AS DOUBLE), id"}) {
            PlanChecker checker = PlanChecker.from(connectContext).analyze(
                    "SELECT CAST(a AS DOUBLE) = CAST(v AS DOUBLE), COUNT(*) "
                            + "FROM t_decimal_pair WHERE a = 3 AND id = 1 GROUP BY " + groupBy);
            LogicalAggregate<?> original = (LogicalAggregate<?>) checker.getPlan().collectFirst(
                    node -> node instanceof LogicalAggregate).get();
            Plan plan = checker.applyCustom(new ConstantPropagation()).getPlan();
            LogicalAggregate<?> aggregate = (LogicalAggregate<?>) plan.collectFirst(
                    node -> node instanceof LogicalAggregate).get();
            Assertions.assertEquals(2, aggregate.getGroupByExpressions().size(), plan.treeString());
            Assertions.assertEquals(original.getGroupByExpressions().subList(0, 2),
                    aggregate.getGroupByExpressions(), plan.treeString());
        }
    }

    @Test
    public void testFinalIntegerCastAcrossProjectKeepsDecimalRange() {
        for (String integer : ImmutableList.of("CAST(x AS TINYINT)", "CAST(ABS(x) AS TINYINT)",
                "CAST(CAST(x AS TINYINT) AS SMALLINT)")) {
            String sql = "SELECT id FROM (SELECT id, v, CAST(a AS DOUBLE) AS x "
                    + "FROM t_decimal_narrow WHERE a = CAST(1.5 AS DECIMAL(38,37)) "
                    + "ORDER BY id LIMIT 2) p WHERE v < " + integer;
            Plan before = PlanChecker.from(connectContext).analyze(sql).getPlan();
            Assertions.assertTrue(before.collectFirst(node -> node instanceof LogicalFilter
                    && ((LogicalFilter<?>) node).getConjuncts().stream()
                        .anyMatch(predicate -> predicate instanceof LessThan)).isPresent());
            Plan after = PlanChecker.from(connectContext).analyze(sql)
                    .applyCustom(new ConstantPropagation()).getPlan();
            Assertions.assertFalse(after.collectFirst(node -> node instanceof LogicalFilter
                    && ((LogicalFilter<?>) node).getConjuncts().stream()
                        .anyMatch(predicate -> predicate instanceof LessThan)).isPresent(), after.treeString());
            Assertions.assertTrue(after.collectFirst(node -> node instanceof LogicalFilter
                    && ((LogicalFilter<?>) node).getConjuncts().contains(BooleanLiteral.TRUE)).isPresent(),
                    after.treeString());
        }
    }

    @Test
    public void testFinalIntegerCastAcrossJoinKeepsDecimalRange() {
        String sql = "SELECT l.id, r.id FROM t_decimal_narrow l LEFT JOIN "
                + "(SELECT id, CAST(a AS DOUBLE) x FROM t_decimal_narrow "
                + "WHERE a = CAST(1.5 AS DECIMAL(38,37)) ORDER BY id LIMIT 2) r "
                + "ON l.id = r.id AND l.v < CAST(r.x AS TINYINT)";
        Plan after = PlanChecker.from(connectContext).analyze(sql)
                .applyCustom(new ConstantPropagation()).getPlan();
        LogicalJoin<?, ?> join = (LogicalJoin<?, ?>) after.collectFirst(node -> node instanceof LogicalJoin).get();
        Assertions.assertTrue(join.getOtherJoinConjuncts().stream().noneMatch(
                predicate -> predicate instanceof LessThan), after.treeString());
        Assertions.assertTrue(join.getOtherJoinConjuncts().stream().noneMatch(
                predicate -> predicate.equals(BooleanLiteral.FALSE)), after.treeString());
    }

    @Test
    public void testUnionDoesNotPublishFeRoundedDecimalCast() {
        Plan projection = PlanChecker.from(connectContext).analyze(
                "SELECT CAST(a AS DOUBLE) x FROM t_decimal_pair WHERE a = 3").getPlan();
        Assertions.assertTrue(projection.getLogicalProperties().getTrait()
                .isUniformAndNotNull(projection.getOutput().get(0)));
        Assertions.assertTrue(projection.getLogicalProperties().getTrait().getUniformValue(
                projection.getOutput().get(0)).get().anyMatch(
                        node -> node instanceof Cast && ((Cast) node).requiresBeDecimalCast()));

        PlanChecker.from(connectContext).analyze(
                "SELECT x, id, COUNT(*) FROM (SELECT CAST(a AS DOUBLE) x, id "
                        + "FROM t_decimal_pair WHERE a = 3) p GROUP BY id");

        Plan plan = PlanChecker.from(connectContext).analyze(
                "SELECT x, v, COUNT(*) FROM ("
                        + "SELECT CAST(a AS DOUBLE) x, v FROM t_decimal_pair WHERE a = 3 "
                        + "UNION ALL SELECT CAST(3 AS DOUBLE) x, v FROM t_decimal_pair"
                        + ") u GROUP BY x, v").getPlan();
        LogicalUnion union = (LogicalUnion) plan.collectFirst(node -> node instanceof LogicalUnion).get();
        Assertions.assertFalse(union.getLogicalProperties().getTrait()
                .isUniformAndHasConstValue(union.getOutput().get(0)));

        Plan identical = PlanChecker.from(connectContext).analyze(
                "SELECT x, id, COUNT(*) FROM ("
                        + "SELECT CAST(a AS DOUBLE) x, id FROM t_decimal_pair WHERE a = 3 "
                        + "UNION ALL SELECT CAST(a AS DOUBLE) x, id FROM t_decimal_pair WHERE a = 3"
                        + ") u GROUP BY id").getPlan();
        LogicalUnion identicalUnion = (LogicalUnion) identical.collectFirst(
                node -> node instanceof LogicalUnion).get();
        Assertions.assertTrue(identicalUnion.getLogicalProperties().getTrait()
                .isUniformAndNotNull(identicalUnion.getOutput().get(0)));

        Plan identicalArithmetic = PlanChecker.from(connectContext).analyze(
                "SELECT y, id, COUNT(*) FROM ("
                        + "SELECT CAST(a AS DOUBLE) + 1 y, id FROM t_decimal_pair WHERE a = 3 "
                        + "UNION ALL SELECT CAST(a AS DOUBLE) + 1 y, id FROM t_decimal_pair WHERE a = 3"
                        + ") u GROUP BY id").getPlan();
        LogicalUnion arithmeticUnion = (LogicalUnion) identicalArithmetic.collectFirst(
                node -> node instanceof LogicalUnion).get();
        Assertions.assertTrue(arithmeticUnion.getLogicalProperties().getTrait()
                .isUniformAndNotNull(arithmeticUnion.getOutput().get(0)));

        Plan identicalAbs = PlanChecker.from(connectContext).analyze(
                "SELECT y, id, COUNT(*) FROM ("
                        + "SELECT ABS(CAST(a AS DOUBLE)) y, id FROM t_decimal_pair WHERE a = 3 "
                        + "UNION ALL SELECT ABS(CAST(a AS DOUBLE)) y, id FROM t_decimal_pair WHERE a = 3"
                        + ") u GROUP BY id").getPlan();
        LogicalUnion absUnion = (LogicalUnion) identicalAbs.collectFirst(
                node -> node instanceof LogicalUnion).get();
        Assertions.assertTrue(absUnion.getLogicalProperties().getTrait()
                .isUniformAndNotNull(absUnion.getOutput().get(0)));

        for (String booleanProjection : ImmutableList.of(
                "CAST(a AS DOUBLE) > CAST(0 AS DOUBLE)",
                "CAST(a AS DOUBLE) > CAST(0 AS DOUBLE) AND CAST(a AS DOUBLE) < CAST(4 AS DOUBLE)",
                "CAST(a AS DOUBLE) IS NOT NULL",
                "CAST(a AS DOUBLE) IN (CAST(0 AS DOUBLE), CAST(2 AS DOUBLE))")) {
            String branch = "SELECT " + booleanProjection + " x, id FROM t_decimal_pair WHERE a = 3";
            Plan identicalBoolean = PlanChecker.from(connectContext).analyze(
                    "SELECT x, id, COUNT(*) FROM (" + branch + " UNION ALL " + branch
                            + ") u GROUP BY id").getPlan();
            LogicalUnion booleanUnion = (LogicalUnion) identicalBoolean.collectFirst(
                    node -> node instanceof LogicalUnion).get();
            Assertions.assertTrue(booleanUnion.getLogicalProperties().getTrait()
                    .isUniformAndNotNull(booleanUnion.getOutput().get(0)), booleanProjection);
        }

        Plan matchingValue = PlanChecker.from(connectContext).analyze(
                "SELECT x, id, COUNT(*) FROM ("
                        + "SELECT CAST(a AS DOUBLE) x, id FROM t_decimal_pair WHERE a = 1 "
                        + "UNION ALL SELECT CAST(1 AS DOUBLE) x, id FROM t_decimal_pair"
                        + ") u GROUP BY id").getPlan();
        LogicalUnion matchingUnion = (LogicalUnion) matchingValue.collectFirst(
                node -> node instanceof LogicalUnion).get();
        Assertions.assertTrue(matchingUnion.getLogicalProperties().getTrait()
                .isUniformAndNotNull(matchingUnion.getOutput().get(0)));
    }

    @Test
    public void testUnionKeepsIdenticalFloatWideningUniform() {
        String branch = "SELECT id, CAST(CAST(a AS FLOAT) AS DOUBLE) x FROM t_decimal_float_midpoint "
                + "WHERE a = CAST(1.0000000596046447753906251 AS DECIMAL(26,25))";
        Plan plan = PlanChecker.from(connectContext).analyze(
                "SELECT id, x, COUNT(*) FROM (" + branch + " UNION ALL " + branch + ") u GROUP BY id").getPlan();
        LogicalUnion union = (LogicalUnion) plan.collectFirst(node -> node instanceof LogicalUnion).get();
        Assertions.assertTrue(union.getLogicalProperties().getTrait()
                .isUniformAndNotNull(union.getOutput().get(1)), plan.treeString());
    }

    @Test
    public void testUnionKeepsKnownBeFloatingDivision() {
        for (String value : ImmutableList.of("CAST(a AS DOUBLE) / CAST(2 AS DOUBLE)",
                "ABS(CAST(a AS DOUBLE) / CAST(2 AS DOUBLE))")) {
            String branch = "SELECT id, v, " + value + " x FROM t_decimal_narrow "
                    + "WHERE a = CAST(3 AS DECIMAL(38,37))";
            Plan grouped = PlanChecker.from(connectContext).analyze(
                    "SELECT id, x, COUNT(*) FROM (" + branch + " UNION ALL " + branch
                            + ") u GROUP BY id").getPlan();
            LogicalUnion union = (LogicalUnion) grouped.collectFirst(node -> node instanceof LogicalUnion).get();
            Assertions.assertEquals(new DoubleLiteral(1.5000000000000002),
                    union.getLogicalProperties().getTrait().getUniformValue(union.getOutput().get(2)).get());

            String filteredSql = "SELECT id FROM (" + branch + " UNION ALL " + branch
                    + " ORDER BY id LIMIT 2) u WHERE v < CAST(x AS TINYINT)";
            Plan filtered = PlanChecker.from(connectContext).analyze(filteredSql)
                    .applyCustom(new ConstantPropagation()).getPlan();
            Assertions.assertFalse(filtered.collectFirst(node -> node instanceof LogicalFilter
                    && ((LogicalFilter<?>) node).getConjuncts().stream()
                        .anyMatch(predicate -> predicate instanceof LessThan)).isPresent(), filtered.treeString());
        }
    }

    @Test
    public void testNativeConstantAndDerivedBeValueRemainDistinct() {
        String nativeBranch = "SELECT id, FLOOR(CAST(CAST(7 AS DECIMAL(38,36)) AS DOUBLE)) x "
                + "FROM t_decimal_narrow";
        String sixBranch = "SELECT id, CAST(6 AS DOUBLE) x FROM t_decimal_narrow";
        String sevenBranch = "SELECT id, CAST(7 AS DOUBLE) x FROM t_decimal_narrow";
        Assertions.assertThrows(AnalysisException.class, () -> PlanChecker.from(connectContext).analyze(
                "SELECT id, x, COUNT(*) FROM (" + nativeBranch + " UNION ALL " + sixBranch
                        + ") u GROUP BY id").getPlan());
        Assertions.assertDoesNotThrow(() -> PlanChecker.from(connectContext).analyze(
                "SELECT id, x, COUNT(*) FROM (" + nativeBranch + " UNION ALL " + sevenBranch
                        + ") u GROUP BY id").getPlan());

        String mixedBranch = "SELECT id, CAST(a AS DOUBLE) + "
                + "FLOOR(CAST(CAST(7 AS DECIMAL(38,36)) AS DOUBLE)) x "
                + "FROM t_decimal_narrow WHERE a = CAST(3 AS DECIMAL(38,37))";
        String tenBranch = "SELECT id, CAST(10 AS DOUBLE) x FROM t_decimal_narrow";
        Assertions.assertDoesNotThrow(() -> PlanChecker.from(connectContext).analyze(
                "SELECT id, x, COUNT(*) FROM (" + mixedBranch + " UNION ALL " + tenBranch
                        + ") u GROUP BY id").getPlan());
    }

    @Test
    public void testKnownBeValueThroughBooleanAndSignWrappers() {
        String branch = "SELECT id, (CAST(a AS DOUBLE) / CAST(2 AS DOUBLE) > CAST(1 AS DOUBLE)) b "
                + "FROM t_decimal_narrow WHERE a = CAST(3 AS DECIMAL(38,37))";
        Assertions.assertDoesNotThrow(() -> PlanChecker.from(connectContext).analyze(
                "SELECT id, b, COUNT(*) FROM (" + branch + " UNION ALL " + branch
                        + ") u GROUP BY id").getPlan());

        String sql = "SELECT id FROM (SELECT id, v, a FROM t_decimal_narrow "
                + "WHERE a = CAST(3 AS DECIMAL(38,37)) ORDER BY id LIMIT 2) p "
                + "WHERE v < SIGN(CAST(a AS DOUBLE))";
        Plan plan = PlanChecker.from(connectContext).analyze(sql)
                .applyCustom(new ConstantPropagation()).getPlan();
        Assertions.assertFalse(plan.collectFirst(node -> node instanceof LogicalFilter
                && ((LogicalFilter<?>) node).getConjuncts().stream()
                    .anyMatch(predicate -> predicate instanceof LessThan)).isPresent(), plan.treeString());

        String projectedSql = "SELECT id FROM (SELECT id, v, CAST(a AS DOUBLE) x "
                + "FROM t_decimal_narrow WHERE a = CAST(3 AS DECIMAL(38,37)) "
                + "ORDER BY id LIMIT 2) p WHERE v < SIGN(x)";
        Plan projected = PlanChecker.from(connectContext).analyze(projectedSql)
                .applyCustom(new ConstantPropagation()).getPlan();
        Assertions.assertFalse(projected.collectFirst(node -> node instanceof LogicalFilter
                && ((LogicalFilter<?>) node).getConjuncts().stream()
                    .anyMatch(predicate -> predicate instanceof LessThan)).isPresent(), projected.treeString());
    }

    @Test
    public void testKnownFloatingRoundingKeepsDecimalBound() {
        for (String function : ImmutableList.of("FLOOR(CAST(a AS DOUBLE))", "FLOOR(CAST(a AS DOUBLE), 0)",
                "CEIL(CAST(a AS DOUBLE))", "CEIL(CAST(a AS DOUBLE), 0)",
                "ROUND(CAST(a AS DOUBLE))", "ROUND(CAST(a AS DOUBLE), 0)")) {
            String sql = "SELECT id FROM (SELECT id, v, a FROM t_decimal_narrow "
                    + "WHERE a = CAST(1.5 AS DECIMAL(38,37)) ORDER BY id LIMIT 2) p "
                    + "WHERE v < CAST(" + function + " AS TINYINT)";
            Plan plan = PlanChecker.from(connectContext).analyze(sql)
                    .applyCustom(new ConstantPropagation()).getPlan();
            Assertions.assertFalse(plan.collectFirst(node -> node instanceof LogicalFilter
                    && ((LogicalFilter<?>) node).getConjuncts().stream()
                        .anyMatch(predicate -> predicate instanceof LessThan)).isPresent(), plan.treeString());
        }
    }

    @Test
    public void testRecursiveUnionPreservesIdenticalSymbolicDecimalCast() {
        Plan sameLeft = PlanChecker.from(connectContext).analyze(
                "SELECT CAST(a AS DOUBLE) x FROM t_decimal_pair WHERE a = 3").getPlan();
        Plan sameRight = PlanChecker.from(connectContext).analyze(
                "SELECT CAST(a AS DOUBLE) x FROM t_decimal_pair WHERE a = 3").getPlan();
        LogicalRecursiveUnion<?, ?> same = recursiveUnion(sameLeft, sameRight, DoubleType.INSTANCE);
        Assertions.assertTrue(same.getLogicalProperties().getTrait()
                .isUniformAndNotNull(same.getOutput().get(0)));

        Plan differentRight = PlanChecker.from(connectContext).analyze(
                "SELECT CAST(1 AS DOUBLE) x FROM t_decimal_pair").getPlan();
        LogicalRecursiveUnion<?, ?> different = recursiveUnion(sameLeft, differentRight, DoubleType.INSTANCE);
        Assertions.assertFalse(different.getLogicalProperties().getTrait()
                .isUniformAndHasConstValue(different.getOutput().get(0)));

        Plan errorLeft = PlanChecker.from(connectContext).analyze(
                "SELECT CAST(a AS DECIMALV2(27,9)) x FROM t_decimal_pair WHERE a = 3").getPlan();
        Plan errorRight = PlanChecker.from(connectContext).analyze(
                "SELECT CAST(a AS DECIMALV2(27,9)) x FROM t_decimal_pair WHERE a = 3").getPlan();
        LogicalRecursiveUnion<?, ?> error = recursiveUnion(errorLeft, errorRight, DecimalV2Type.SYSTEM_DEFAULT);
        Assertions.assertFalse(error.getLogicalProperties().getTrait()
                .isUniformAndHasConstValue(error.getOutput().get(0)));
    }

    private LogicalRecursiveUnion<?, ?> recursiveUnion(Plan left, Plan right, DataType type) {
        return new LogicalRecursiveUnion<>("recursive", SetOperation.Qualifier.ALL,
                ImmutableList.of(new SlotReference("x", type)),
                ImmutableList.of(ImmutableList.of((SlotReference) left.getOutput().get(0)),
                        ImmutableList.of((SlotReference) right.getOutput().get(0))),
                ImmutableList.of(left, right));
    }

    @Test
    public void testDecimalV2CastCannotHideBeErrorAsUniform() {
        Plan projection = PlanChecker.from(connectContext).analyze(
                "SELECT CAST(a AS DECIMALV2(27, 9)) x FROM t_decimal_pair WHERE a = 3").getPlan();
        Assertions.assertFalse(projection.getLogicalProperties().getTrait()
                .isUniformAndHasConstValue(projection.getOutput().get(0)));
    }

    // grouping sets
    // grouping
    @Test
    public void testGrouping1() {
        PlanChecker.from(connectContext)
                .checkPlannerResult("select k1+1, grouping(k1+1) from t1 group by grouping sets((k1+1));");
    }

    @Test
    public void testGrouping2() {
        PlanChecker.from(connectContext)
                .checkPlannerResult("select k1+1, grouping(k1) from t1 group by grouping sets((k1));");
    }

    @Test
    public void testGrouping3() {
        PlanChecker.from(connectContext)
                .checkPlannerResult("select sum(k2), grouping(k1) from t1 group by grouping sets((k1));");
    }

    @Test
    public void testGrouping4() {
        PlanChecker.from(connectContext)
                .checkPlannerResult("select sum(k2+1), grouping(k1+1) from t1 group by grouping sets((k1+1));");
    }

    @Test
    public void testGrouping5() {
        PlanChecker.from(connectContext)
                .checkPlannerResult("select sum(k2+1), grouping(k1+1) from t1 group by grouping sets((k1+1), (k1));");
    }

    @Test
    public void testGroupingWithHaving() {
        PlanChecker.from(connectContext)
                .checkPlannerResult("select sum(k2+1), grouping(k1+1) from t1 group by grouping sets((k1+1)) having (k1+1) > 1;");
    }

    //grouping_id
    @Test
    public void testGroupingId1() {
        PlanChecker.from(connectContext)
                .checkPlannerResult("select k1+1, grouping_id(k1+1) from t1 group by grouping sets((k1+1));");
    }

    @Test
    public void testGroupingId2() {
        PlanChecker.from(connectContext)
                .checkPlannerResult("select k1+1, grouping_id(k1, k2) from t1 group by grouping sets((k1), (k2));");
    }

    @Test
    public void testGroupingId3() {
        PlanChecker.from(connectContext)
                .checkPlannerResult("select sum(k2), grouping_id(k1) from t1 group by grouping sets((k1));");
    }

    @Test
    public void testGroupingId4() {
        PlanChecker.from(connectContext)
                .checkPlannerResult("select sum(k2+1), grouping_id(k1+1) from t1 group by grouping sets((k1+1));");
    }

    @Test
    public void testGroupingId5() {
        PlanChecker.from(connectContext)
                .checkPlannerResult("select sum(k2+1), grouping_id(k1+1) from t1 group by grouping sets((k1+1), (k1));");
    }

    @Test
    public void testGroupingIdWithHaving() {
        PlanChecker.from(connectContext)
                .checkPlannerResult("select sum(k2+1), grouping_id(k1+1) from t1 group by grouping sets((k1+1), (k1)) having (k1+1) > 1;");
    }

    @Test
    public void testGrouping6() {
        PlanChecker.from(connectContext)
                .checkPlannerResult("select k1+1, sum(k2+1), grouping(k1) from t1 group by grouping sets((k1))");
    }

    @Test
    public void testGrouping7() {
        PlanChecker.from(connectContext)
                .checkPlannerResult("select sum(k2) from t1 group by grouping sets((k1, k3, k4), (k3), (k4, k5));");
    }

    @Test
    public void testGroupingNullable() {
        PlanChecker.from(connectContext)
                .checkPlannerResult("select k3, k4 from t1 group by grouping sets((k1, k3, k4), (k2))");
    }

    @Test
    public void testAliasGrouping() {
        PlanChecker.from(connectContext)
                .checkPlannerResult("select (k1 + 1) k1_, k2, sum(k3) from t1 group by grouping sets((k1_, k2)) order by k1_, k2;");
    }

    @Test
    public void testLiteralGrouping() {
        PlanChecker.from(connectContext)
                .checkPlannerResult("select k2, sum(k3) from t1 group by cube(1, k2) order by k2;");
    }

    @Test
    public void testLiteralAliasGrouping() {
        PlanChecker.from(connectContext)
                .checkPlannerResult("select 1 as k1_, k2, sum(k3) from t1 group by cube(k1_, k2) order by k1_, k2;");
    }

    @Test
    public void testSubqueryAliasGrouping() {
        PlanChecker.from(connectContext)
                .checkPlannerResult("select k1_, k2_, sum(k3_) from (select (k1 + 1) k1_, k2 k2_, k3 k3_ from t1) as test"
                        + " group by grouping sets((k1_, k2_), (k2_)) order by k1_, k2_;");
    }

    @Test
    public void testIfGrouping() {
        PlanChecker.from(connectContext)
                .checkPlannerResult("select if(k1 = 1, 2, k1) k_if, k1, sum(k2) k2_sum from t1 where k3 is null or k2 = 1\n"
                        + " group by grouping sets((k_if, k1),()) order by k_if, k1, k2_sum");
    }

    @Test
    public void testNotNullGrouping() {
        PlanChecker.from(connectContext)
                .checkPlannerResult("select k3, sum(k2) from "
                        + "(select k3, k2, grouping(k1), grouping(k2) from t1 group by grouping sets((k1), (k2), (k3)))a group by k3");
    }

    @Test
    public void test() {
        PlanChecker.from(connectContext)
                .checkPlannerResult("select if(k1 = 1, 2, k1) k_if from t1");
    }

    @Test
    public void test1() {
        PlanChecker.from(connectContext)
                .checkPlannerResult("select coalesce(col1, 'all') as col1, count(*) as cnt from"
                        + " (select null as col1 union all select 'a' as col1 ) t group by grouping sets ((col1),());");
    }

    @Test
    public void test1_1() {
        PlanChecker.from(connectContext)
                .checkPlannerResult("select coalesce(col1, 'all') as col2, count(*) as cnt from"
                        + " (select null as col1 union all select 'a' as col1 ) t group by grouping sets ((col1),());");
    }

    @Test
    public void test1_2() {
        PlanChecker.from(connectContext)
                .checkPlannerResult("select coalesce(col1, 'all') as col2, count(*) as cnt from"
                        + " (select null as col1 union all select 'a' as col1 ) t group by grouping sets ((col2),());");
    }

    @Test
    public void test2() {
        PlanChecker.from(connectContext)
                .checkPlannerResult("select if(1 = null, 'all', 2) as col1, count(*) as cnt from"
                        + " (select null as col1 union all select 'a' as col1 ) t group by grouping sets ((col1),());");
    }

    @Test
    public void test2_1() {
        PlanChecker.from(connectContext)
                .checkPlannerResult("select if(col1 = null, 'all', 2) as col1, count(*) as cnt from"
                        + " (select null as col1 union all select 'a' as col1 ) t group by grouping sets ((col1),());");
    }

    @Test
    public void test2_2() {
        PlanChecker.from(connectContext)
                .checkPlannerResult("select if(col1 = null, 'all', 2) as col2, count(*) as cnt from"
                        + " (select null as col1 union all select 'a' as col1 ) t group by grouping sets ((col1),());");
    }

    @Test
    public void test2_3() {
        PlanChecker.from(connectContext)
                .checkPlannerResult("select if(col1 = null, 'all', 2) as col2, count(*) as cnt from"
                        + " (select null as col1 union all select 'a' as col1 ) t group by grouping sets ((col2),());");
    }
}
