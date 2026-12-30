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

package org.apache.doris.nereids.spm;

import org.apache.doris.common.QueryTimeoutException;
import org.apache.doris.nereids.parser.NereidsParser;
import org.apache.doris.nereids.spm.builder.SQLRelation;
import org.apache.doris.nereids.spm.matcher.SPMFrozenTreeReplacer;
import org.apache.doris.nereids.spm.matcher.SPMTypeAdmission;
import org.apache.doris.nereids.spm.placeholder.SpmConstList;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.literal.BigIntLiteral;
import org.apache.doris.nereids.trees.expressions.literal.DateV2Literal;
import org.apache.doris.nereids.trees.expressions.literal.DecimalV3Literal;
import org.apache.doris.nereids.trees.expressions.literal.DoubleLiteral;
import org.apache.doris.nereids.trees.expressions.literal.IntegerLiteral;
import org.apache.doris.nereids.trees.expressions.literal.NullLiteral;
import org.apache.doris.nereids.trees.expressions.literal.StringLiteral;
import org.apache.doris.nereids.types.DateTimeV2Type;
import org.apache.doris.nereids.types.DateV2Type;
import org.apache.doris.nereids.types.DecimalV3Type;
import org.apache.doris.nereids.types.DoubleType;
import org.apache.doris.nereids.types.IntegerType;
import org.apache.doris.nereids.types.LargeIntType;
import org.apache.doris.nereids.types.StringType;
import org.apache.doris.nereids.types.TinyIntType;
import org.apache.doris.nereids.types.VarcharType;
import org.apache.doris.qe.ConnectContext;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.util.List;
import java.util.Map;
import java.util.Set;

class SPMV1ContractTest {
    @Test
    void exactRepresentability() {
        Assertions.assertTrue(SPMTypeAdmission.admits(new BigIntLiteral(9007199254740992L), DoubleType.INSTANCE));
        Assertions.assertFalse(SPMTypeAdmission.admits(new BigIntLiteral(9007199254740993L), DoubleType.INSTANCE));
        Assertions.assertTrue(SPMTypeAdmission.admits(new DecimalV3Literal(new BigDecimal("0.5")),
                DoubleType.INSTANCE));
        Assertions.assertFalse(SPMTypeAdmission.admits(new DecimalV3Literal(new BigDecimal("0.1")),
                DoubleType.INSTANCE));
        Assertions.assertFalse(SPMTypeAdmission.admits(new DoubleLiteral(1.5), IntegerType.INSTANCE));
        Assertions.assertFalse(SPMTypeAdmission.admits(new BigIntLiteral(2147483648L), IntegerType.INSTANCE));
        Assertions.assertTrue(SPMTypeAdmission.admits(new BigIntLiteral(Integer.MIN_VALUE), IntegerType.INSTANCE));
        Assertions.assertTrue(SPMTypeAdmission.admits(new NullLiteral(), IntegerType.INSTANCE));
        Assertions.assertTrue(SPMTypeAdmission.admits(new DecimalV3Literal(new BigDecimal("1.20")),
                DecimalV3Type.createDecimalV3Type(4, 2)));
        Assertions.assertFalse(SPMTypeAdmission.admits(new DecimalV3Literal(new BigDecimal("1.201")),
                DecimalV3Type.createDecimalV3Type(4, 2)));
    }

    @Test
    void exactNumericTextAndDateTimeAdmission() {
        Assertions.assertTrue(SPMTypeAdmission.admits(new IntegerLiteral(-12), StringType.INSTANCE));
        Assertions.assertTrue(SPMTypeAdmission.admits(new DecimalV3Literal(new BigDecimal("1.50")),
                StringType.INSTANCE));
        Assertions.assertFalse(SPMTypeAdmission.admits(new DoubleLiteral(0.1), StringType.INSTANCE));
        var decimal = DecimalV3Type.createDecimalV3Type(5, 2);
        Assertions.assertTrue(SPMTypeAdmission.admits(new StringLiteral("02"), decimal));
        Assertions.assertTrue(SPMTypeAdmission.admits(new StringLiteral("1.230"), decimal));
        for (String value : List.of("1.231", "1000", "abc", "1e2")) {
            Assertions.assertFalse(SPMTypeAdmission.admits(new StringLiteral(value), decimal), value);
        }
        DateV2Literal date = new DateV2Literal("2000-02-29");
        Assertions.assertTrue(SPMTypeAdmission.admits(date, DateTimeV2Type.SYSTEM_DEFAULT));
        Assertions.assertTrue(SPMTypeAdmission.admits(new DateV2Literal("9999-12-31"),
                DateTimeV2Type.of(6)));
        Assertions.assertFalse(SPMTypeAdmission.sameDomain(date, new IntegerLiteral(20000229)));
    }

    @Test
    void boundedNumericTextAdmission() {
        var width = VarcharType.createVarcharType(3);
        Assertions.assertTrue(SPMTypeAdmission.admits(new IntegerLiteral(-12), width));
        Assertions.assertFalse(SPMTypeAdmission.admits(new IntegerLiteral(-123), width));
        Assertions.assertTrue(SPMTypeAdmission.admits(new DecimalV3Literal(new BigDecimal("1.5")), width));
        Assertions.assertFalse(SPMTypeAdmission.admits(new DecimalV3Literal(new BigDecimal("-1.5")), width));
        Assertions.assertFalse(SPMTypeAdmission.admits(new DoubleLiteral(1.5), width));
    }

    @Test
    void keepRoundingScaleFixedWhileParameterizingInput() {
        for (String function : List.of("round", "truncate", "ceil", "ceiling", "floor",
                "dround", "dceil", "dfloor", "round_bankers")) {
            for (String scale : List.of("2", "CAST(2 AS INT)", "1 + 1")) {
                String sql = "SELECT " + function + "(1.2345," + scale + ") AS v";
                var plan = SPMPlanner.rebuildParameterizedBindPlan(sql, 0);
                Assertions.assertEquals(Set.of(1L), SPMPlanTreeSupport.collectPlaceholderIds(plan), sql);
            }
        }
    }

    @Test
    void parameterizeDataButKeepLookupSelectorsAndStackShape() {
        for (String sql : List.of("SELECT dict_get('db.d','v',1) AS x",
                "SELECT dict_get_many('db.d',['v','s'],struct(1)) AS x")) {
            var plan = SPMPlanner.rebuildParameterizedBindPlan(sql, 0);
            Assertions.assertEquals(Set.of(1L), SPMPlanTreeSupport.collectPlaceholderIds(plan), sql);
        }
        String stack = "SELECT k,x,y FROM t LATERAL VIEW stack(2,1,2,3) a AS x,y";
        var plan = SPMPlanner.rebuildParameterizedBindPlan(stack, 0);
        Assertions.assertEquals(Set.of(1L, 2L, 3L), SPMPlanTreeSupport.collectPlaceholderIds(plan));
    }

    @Test
    void flatArrayMarkersKeepShapeAndSourceDomain() {
        NereidsParser parser = new NereidsParser();
        Expression array = parser.parseExpression("[1,NULL,2]");
        for (String sql : List.of("[3,NULL,4.5]", "[1,2,NULL]", "[1,3,2]", "[NULL,3,NULL]")) {
            Expression caller = parser.parseExpression(sql);
            Assertions.assertTrue(SPMTypeAdmission.sameDomain(array, caller), sql);
            Assertions.assertTrue(SPMTypeAdmission.sameDomain(caller, array), sql);
        }
        Assertions.assertFalse(SPMTypeAdmission.supportedLiteral(array));
        for (String sql : List.of("[1,2]", "[NULL,NULL,NULL]", "['1',NULL,'2']", "[NULL,'3',NULL]", "1", "NULL")) {
            Assertions.assertFalse(SPMTypeAdmission.sameDomain(array, parser.parseExpression(sql)), sql);
        }
        for (String sql : List.of("[]", "[NULL,NULL]", "[[1,2]]")) {
            Assertions.assertFalse(SPMTypeAdmission.supportedValue(parser.parseExpression(sql)), sql);
        }
        SPMFixedLiteralAssertions.assertFixedNull("SELECT array(NULL, NULL) AS v FROM t WHERE k > 0");
        String nested = "SELECT array(array(1,2)) AS v";
        String withColumn = "SELECT array(array(k,1)) AS v FROM t";
        Assertions.assertTrue(SPMPlanTreeSupport.collectPlaceholderIds(
                SPMPlanner.rebuildParameterizedBindPlan(nested, 0)).isEmpty());
        Assertions.assertEquals(Set.of(1L), SPMPlanTreeSupport.collectPlaceholderIds(
                SPMPlanner.rebuildParameterizedBindPlan(withColumn, 0)));
        String literal = "SELECT [1,2] AS v";
        String constructor = "SELECT array(1,2) AS v";
        Assertions.assertEquals(Set.of(1L), SPMPlanTreeSupport.collectPlaceholderIds(
                SPMPlanner.rebuildParameterizedBindPlan(literal, 0)));
        Assertions.assertEquals(Set.of(1L, 2L), SPMPlanTreeSupport.collectPlaceholderIds(
                SPMPlanner.rebuildParameterizedBindPlan(constructor, 0)));
    }

    @Test
    void parserSeedIsNotABusinessValue() {
        String select = "SELECT 0 AS v WHERE 1 = 2";
        var trees = SPMPlanner.rebuildParameterizedBindPlan(select, 0);
        Assertions.assertEquals(Set.of(1L, 2L, 3L),
                SPMPlanTreeSupport.collectPlaceholderIds(trees));
        String unnest = "SELECT u.x FROM unnest([1],[2]) AS u(x,y)";
        trees = SPMPlanner.rebuildParameterizedBindPlan(unnest, 0);
        Assertions.assertTrue(SPMPlanTreeSupport.collectPlaceholderIds(trees).isEmpty());
        String direct = "SELECT 0 AS v";
        trees = SPMPlanner.rebuildParameterizedBindPlan(direct, 0);
        Assertions.assertEquals(Set.of(1L), SPMPlanTreeSupport.collectPlaceholderIds(trees));
    }

    @Test
    void exactStringToIntegralAdmission() {
        ConnectContext previous = ConnectContext.get();
        ConnectContext context = new ConnectContext();
        context.setThreadLocalInfo();
        try {
            context.getSessionVariable().enableStrictCast = false;
            for (String value : new String[] {"90", "090", "+90", " 90 ", "90.0", "-2147483648"}) {
                Assertions.assertTrue(SPMTypeAdmission.admits(new StringLiteral(value), IntegerType.INSTANCE),
                        value);
            }
            for (String value : new String[] {"90.5", "9e1", "abc", "", "2147483648", "-2147483649"}) {
                Assertions.assertFalse(SPMTypeAdmission.admits(new StringLiteral(value), IntegerType.INSTANCE),
                        value);
            }
            Assertions.assertTrue(SPMTypeAdmission.admits(new StringLiteral("-128"), TinyIntType.INSTANCE));
            Assertions.assertFalse(SPMTypeAdmission.admits(new StringLiteral("128"), TinyIntType.INSTANCE));
            Assertions.assertTrue(SPMTypeAdmission.admits(
                    new StringLiteral("170141183460469231731687303715884105727"), LargeIntType.INSTANCE));
            Assertions.assertFalse(SPMTypeAdmission.admits(
                    new StringLiteral("170141183460469231731687303715884105728"), LargeIntType.INSTANCE));
            StringLiteral caller = new StringLiteral("090");
            Expression marker = new NereidsParser().parseExpression("_spm_const_var(1,'INT')");
            Assertions.assertSame(caller, marker.accept(new SPMFrozenTreeReplacer(), Map.of(1L, caller)));
            Assertions.assertFalse(SPMTypeAdmission.sameDomain(caller, new IntegerLiteral(90)));
            context.getSessionVariable().enableStrictCast = true;
            Assertions.assertTrue(SPMTypeAdmission.admits(caller, IntegerType.INSTANCE));
            Assertions.assertFalse(SPMTypeAdmission.admits(new StringLiteral("90.0"), IntegerType.INSTANCE));
        } finally {
            if (previous == null) {
                ConnectContext.remove();
            } else {
                previous.setThreadLocalInfo();
            }
        }
    }

    @Test
    void exactCalendarDateAdmission() {
        StringLiteral date = new StringLiteral("2000-02-29");
        Assertions.assertTrue(SPMTypeAdmission.admits(date, DateV2Type.INSTANCE));
        Assertions.assertTrue(SPMTypeAdmission.admits(date, DateTimeV2Type.SYSTEM_DEFAULT));
        Assertions.assertFalse(SPMTypeAdmission.admits(new StringLiteral("2001-02-29"), DateV2Type.INSTANCE));
        Assertions.assertFalse(SPMTypeAdmission.admits(
                new StringLiteral("2000-02-29 12:34:00"), DateV2Type.INSTANCE));
        Assertions.assertTrue(SPMTypeAdmission.admits(new StringLiteral("20000229"), DateV2Type.INSTANCE));
        Assertions.assertTrue(SPMTypeAdmission.admits(
                new StringLiteral("2000-02-29 12:34:00"), DateTimeV2Type.SYSTEM_DEFAULT));
        Assertions.assertFalse(SPMTypeAdmission.admits(
                new StringLiteral("2000-02-29 12:34:00.000001"), DateTimeV2Type.SYSTEM_DEFAULT));
        Assertions.assertFalse(SPMTypeAdmission.admits(
                new StringLiteral("2000-02-29 24:00:00"), DateTimeV2Type.SYSTEM_DEFAULT));
        Expression marker = new NereidsParser().parseExpression("_spm_const_var(1,'DATEV2')");
        Assertions.assertSame(date, marker.accept(new SPMFrozenTreeReplacer(), Map.of(1L, date)));
    }

    @Test
    void listCharacterDomainIsNotCapturedLength() {
        SpmConstList list = SpmConstList.of(1, List.of(new StringLiteral("a"), new StringLiteral("bc")));
        Assertions.assertEquals(StringType.INSTANCE, list.getDataType());
        Assertions.assertTrue(SPMTypeAdmission.admits(new StringLiteral("longer"), list.getDataType()));
        // A scalar conversion to TEXT is exact, but it must not widen the list contract.
        Assertions.assertTrue(SPMTypeAdmission.admits(new IntegerLiteral(1), list.getDataType()));
        Expression marker = new NereidsParser().parseExpression("k IN (_spm_const_list(1,'TEXT'))");
        var caller = new NereidsParser().parseExpression("k IN (1)");
        Expression rejected = marker.accept(new SPMFrozenTreeReplacer(), Map.of(1L, caller));
        Assertions.assertTrue(SPMPlanTreeSupport.containsFrozenPlaceholder(rejected));
    }

    @Test
    void annotationsDoNotConvertCaller() {
        Expression marker = new NereidsParser().parseExpression("_spm_const_var(1,'DOUBLE','INT')");
        Expression user = new DecimalV3Literal(new BigDecimal("1.0000"));
        Expression substituted = marker.accept(new SPMFrozenTreeReplacer(), Map.of(1L, user));
        Assertions.assertSame(user, substituted);
        Expression rejected = marker.accept(new SPMFrozenTreeReplacer(), Map.of(1L, new DoubleLiteral(0.1)));
        Assertions.assertTrue(SPMFrozenTreeReplacer.isUnsubstitutedPlaceholder(rejected));
        Expression malformed = new NereidsParser().parseExpression("_spm_const_var('x')");
        Assertions.assertTrue(SPMFrozenTreeReplacer.isUnsubstitutedPlaceholder(malformed));
        Expression incompatible = marker.accept(new SPMFrozenTreeReplacer(), Map.of(1L, new NullLiteral()));
        Assertions.assertTrue(incompatible instanceof NullLiteral);
        Expression integer = new IntegerLiteral(2);
        Assertions.assertSame(integer, marker.accept(new SPMFrozenTreeReplacer(), Map.of(1L, integer)));
    }

    @Test
    void wideDecimalMarkersCheckOriginalPrecisionAndScaleWithoutConvertingValues() {
        ConnectContext previous = ConnectContext.get();
        ConnectContext context = new ConnectContext();
        context.setThreadLocalInfo();
        try {
            context.getSessionVariable().enableDecimal256 = false;
            NereidsParser parser = new NereidsParser();
            Expression marker = parser.parseExpression("_spm_const_var(1, 'DECIMALV3(76, 10)')");
            Expression arrayMarker = parser.parseExpression("_spm_const_var(1,'ARRAY<DECIMALV3(76, 1)>')");
            Expression items = parser.parseExpression("[1.2,NULL,2.3]");
            Assertions.assertSame(items, arrayMarker.accept(new SPMFrozenTreeReplacer(), Map.of(1L, items)));
            Expression inexact = parser.parseExpression("[1.2,NULL,2.34]");
            Assertions.assertSame(arrayMarker, arrayMarker.accept(new SPMFrozenTreeReplacer(), Map.of(1L, inexact)));
            Assertions.assertSame(marker, marker.accept(new SPMFrozenTreeReplacer(), Map.of(1L, items)));
            // Thirty integer digits fit the captured target but would fail a clamp to (38, 10).
            Expression large = parser.parseExpression("123456789012345678901234567890");
            Assertions.assertSame(large, marker.accept(new SPMFrozenTreeReplacer(), Map.of(1L, large)));
            Expression exact = new StringLiteral("1.1234567890");
            Assertions.assertSame(exact, marker.accept(new SPMFrozenTreeReplacer(), Map.of(1L, exact)));
            for (String value : List.of("1.12345678901", "9".repeat(67))) {
                Assertions.assertSame(marker, marker.accept(new SPMFrozenTreeReplacer(),
                        Map.of(1L, new StringLiteral(value))), value);
            }
            for (String invalid : List.of("DECIMALV3(77, 1)", "DECIMALV3(40, 41)", "DECIMALV3(0, 0)")) {
                Expression bad = parser.parseExpression("_spm_const_var(1, '" + invalid + "')");
                Assertions.assertSame(bad, bad.accept(new SPMFrozenTreeReplacer(), Map.of(1L, large)), invalid);
            }
            Assertions.assertFalse(context.getSessionVariable().enableDecimal256);
        } finally {
            if (previous == null) {
                ConnectContext.remove();
            } else {
                previous.setThreadLocalInfo();
            }
        }
    }

    @Test
    void markerDiagnosticsDistinguishMissingAndRejected() {
        Set<Long> required = new java.util.HashSet<>(List.of(1L, 2L, 3L));
        SPMFrozenTreeReplacer replacer = new SPMFrozenTreeReplacer(required);
        NereidsParser parser = new NereidsParser();
        Expression bad = parser.parseExpression("_spm_const_var(1,'INT')");
        Assertions.assertSame(bad, bad.accept(replacer, Map.of(1L, new DoubleLiteral(1.5))));
        Expression good = parser.parseExpression("_spm_const_var(2,'INT')");
        Expression value = new IntegerLiteral(8);
        Assertions.assertSame(value, good.accept(replacer, Map.of(2L, value)));
        Assertions.assertEquals(Set.of(1L, 3L), required);
        Assertions.assertEquals(Set.of(3L), replacer.missingIds());
        Assertions.assertEquals(Map.of(1L, "TARGET_ADMISSION:INT"), replacer.rejectedIds());
    }

    @Test
    void separateInternalNamespaces() {
        try {
            SQLRelation.resetAliasCounter(Set.of("c_3"));
            Assertions.assertEquals("__spm_c_3", SQLRelation.columnAlias(3));
            Assertions.assertEquals("__spm_t_0", new SQLRelation().newAlias());
            Assertions.assertEquals("__spm_cte_0", SQLRelation.newCteAlias());
            SQLRelation.resetAliasCounter(Set.of("__SPM_C_3", "__spm_1_t_0"));
            Assertions.assertEquals("__spm_2_c_3", SQLRelation.columnAlias(3));
            Assertions.assertEquals("__spm_2_t_0", new SQLRelation().newAlias());
            Assertions.assertEquals("__spm_2_cte_0", SQLRelation.newCteAlias());
        } finally {
            SQLRelation.resetAliasCounter();
        }
    }

    @Test
    void candidateFailureIsNotExecutionRetry() {
        ConnectContext context = new ConnectContext();
        Assertions.assertTrue(SPMPlanner.canFallbackFromCandidatePlan(context,
                new IllegalArgumentException("candidate cannot be analyzed")));
        Assertions.assertFalse(SPMPlanner.canFallbackFromCandidatePlan(context,
                new RuntimeException(new QueryTimeoutException())));
        Assertions.assertFalse(SPMPlanner.canFallbackFromCandidatePlan(context,
                new java.util.concurrent.CancellationException()));
        Assertions.assertFalse(SPMPlanner.canFallbackFromCandidatePlan(context, new OutOfMemoryError()));
    }

}
