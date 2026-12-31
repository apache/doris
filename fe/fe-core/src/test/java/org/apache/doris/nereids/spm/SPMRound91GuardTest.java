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

import org.apache.doris.nereids.StatementContext;
import org.apache.doris.nereids.parser.NereidsParser;
import org.apache.doris.nereids.spm.placeholder.SpmConstVar;
import org.apache.doris.nereids.spm.placeholder.TestSPMPlaceholderBuilder;
import org.apache.doris.nereids.trees.expressions.Alias;
import org.apache.doris.nereids.trees.expressions.Cast;
import org.apache.doris.nereids.trees.expressions.ExprId;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.SlotReference;
import org.apache.doris.nereids.trees.expressions.functions.scalar.Abs;
import org.apache.doris.nereids.trees.expressions.functions.scalar.Concat;
import org.apache.doris.nereids.trees.expressions.functions.scalar.Hour;
import org.apache.doris.nereids.trees.expressions.literal.IntegerLiteral;
import org.apache.doris.nereids.trees.expressions.literal.StringLiteral;
import org.apache.doris.nereids.trees.plans.Plan;
import org.apache.doris.nereids.trees.plans.RelationId;
import org.apache.doris.nereids.trees.plans.logical.LogicalOneRowRelation;
import org.apache.doris.nereids.trees.plans.logical.LogicalPlan;
import org.apache.doris.nereids.types.BigIntType;
import org.apache.doris.nereids.types.DateTimeV2Type;
import org.apache.doris.nereids.types.IntegerType;
import org.apache.doris.nereids.types.LargeIntType;
import org.apache.doris.nereids.types.TimeStampTzType;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.qe.SessionVariable;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.List;

/**
 * Round-91 review fixes.
 *
 * <ul>
 *   <li>#1 {@code isAllNullMap} did not follow {@code map_filter} - a type-preserving MAP wrapper -
 *       so an all-NULL-valued MAP under it stayed a NullType producer and the Boolean consumer
 *       erased the whole {@code element_at} operand together with its markers.</li>
 *   <li>#4 {@code utc_time()} / {@code utc_date()} were missing from the replay-time context
 *       guard, so the optimizer folded the CREATE clock into the frozen planSql.</li>
 *   <li>#5 a session-time-zone dependent CAST CHAIN over literals slipped past the name-based
 *       guard, so an inline VALUES cell / generator argument / star REPLACE payload froze the
 *       creator's zone value.</li>
 * </ul>
 */
public class SPMRound91GuardTest {

    @Test
    public void testAiResourceInAsofUsingConditionPreventsFreezing() {
        String query = "SELECT l.k, r.ts FROM l ASOF LEFT JOIN r "
                + "MATCH_CONDITION(CAST(%s AS DATETIME) >= r.ts) USING(k)";
        Assertions.assertTrue(SPMPlanTreeSupport.requiresSessionSensitiveReplay(
                parse(String.format(query, "ai_generate(l.prompt)"))));
        Assertions.assertTrue(SPMPlanTreeSupport.requiresSessionSensitiveReplay(
                parse(String.format(query, "ai_generate('explicit_resource', l.prompt)"))));
    }

    @Test
    public void testMapFilterWrapperKeepsNullValueFixed() {
        String sql = "SELECT k, k > 0 OR element_at(map_filter(map('x', NULL),"
                + " (m_k, m_v) -> TRUE), 'x') AS c FROM t";
        assertFixedNullOperand(sql);
    }

    @Test
    public void testConditionalContainersAndNthValueKeepNullFixed() {
        for (String operand : List.of(
                "element_at(if(k > 0, array(NULL), array(NULL)), 1)",
                "element_at(case when k > 0 then [NULL] else [NULL] end, 1)",
                "element_at(coalesce(map('x', NULL), map('y', NULL)), 'x')",
                "nth_value(NULL, 1) OVER (ORDER BY k)")) {
            String query = "SELECT k, k > 0 OR " + operand + " AS c FROM t";
            assertFixedNullOperand(query);
        }
    }

    /** {@code utc_time()} and {@code utc_date()} read the statement clock like {@code now()}. */
    @Test
    public void testUtcClockFunctionsAreReplayContextExpressions() {
        Assertions.assertTrue(SPMPlanTreeSupport.containsCreatorContextExpression(
                firstProjection("SELECT utc_time() AS t")),
                "utc_time() is the statement clock evaluated in the UTC zone");
        Assertions.assertTrue(SPMPlanTreeSupport.containsCreatorContextExpression(
                firstProjection("SELECT utc_date() AS d")),
                "utc_date() is the statement clock evaluated in the UTC zone");
        // control: a pure function of its argument stays freezable
        Assertions.assertFalse(SPMPlanTreeSupport.containsCreatorContextExpression(
                firstProjection("SELECT unix_timestamp('2020-01-01 00:00:00') AS u")),
                "unix_timestamp(arg) is a pure function of the argument");
    }

    /**
     * The CAST-only chain: a TIMESTAMPTZ / zone-less transition over literals is folded in the
     * CREATOR's session zone, so an inline VALUES cell carrying it must not be frozen.
     */
    @Test
    public void testZoneSensitiveCastChainInValuesCellIsDetected() {
        String sql = "SELECT * REPLACE (CAST(CAST(CAST('2020-01-01 00:00:00+00:00'"
                + " AS TIMESTAMPTZ) AS DATETIME(6)) AS STRING) AS a) FROM t";
        Assertions.assertFalse(SPMPlanTreeSupport.requiresSessionSensitiveReplay(parse(sql)),
                "the explicit time-zone conversion chain can retain its calls");
    }

    /** Control: a CAST chain that stays inside zone-less types remains freezable. */
    @Test
    public void testZoneLessCastChainStaysFreezable() {
        String sql = "SELECT * REPLACE (CAST(CAST(1 AS BIGINT) AS STRING) AS a) FROM t";
        Assertions.assertFalse(
                SPMPlanTreeSupport.requiresSessionSensitiveReplay(parse(sql)),
                "a zone-less cast chain is session independent");
    }

    @Test
    public void testConcreteCastPreflightOnUnanalyzedChildren() {
        for (String child : List.of("k", "abs(k)")) {
            LogicalPlan query = parse("SELECT * REPLACE(CAST(" + child + " AS BIGINT) AS k) FROM t");
            Assertions.assertFalse(SPMPlanTreeSupport.requiresSessionSensitiveReplay(query));
        }
        Assertions.assertFalse(SPMPlanTreeSupport.requiresSessionSensitiveReplay(
                parse("SELECT * REPLACE(CAST('abc' AS INT) AS k) FROM t")));
        // The input type of ABS is decided after binding; no extra payload-only
        // preflight rejection is necessary.
        Assertions.assertFalse(SPMPlanTreeSupport.requiresSessionSensitiveReplay(
                parse("SELECT * REPLACE(CAST(abs(1) AS INT) AS k) FROM t")));
    }

    @Test
    public void testConcreteSessionCastCheckLeavesPlaceholderConversionsFreezable() {
        LogicalPlan query = parse("SELECT CAST('abc' AS DOUBLE)");
        Assertions.assertTrue(SPMPlanTreeSupport.containsConcreteSessionSensitiveExpression(query));
        LogicalPlan parameterized = SPMPlanTreeSupport.transform(query, new TestSPMPlaceholderBuilder());
        Assertions.assertFalse(SPMPlanTreeSupport.containsConcreteSessionSensitiveExpression(parameterized));
        Assertions.assertFalse(SPMPlanTreeSupport.containsConcreteSessionSensitiveExpression(
                parse("SELECT CAST(1 AS BIGINT)")));
    }

    @Test
    public void testFixedIntegerCastsDoNotDependOnStrictModeDuringCapture() {
        for (String target : List.of("TINYINT", "SMALLINT", "INT", "BIGINT", "LARGEINT")) {
            for (String value : List.of("'bad'", "'2147483648'", "1.0", "TRUE", "CAST(1 AS LARGEINT)")) {
                String sql = "SELECT CAST(" + value + " AS " + target + ")";
                LogicalPlan query = parse(sql);
                Assertions.assertTrue(SPMContextFunctions.counts(query).isEmpty(), sql);
                Assertions.assertFalse(SPMPlanTreeSupport.containsConcreteSessionSensitiveExpression(query), sql);
            }
        }
        // The implicit narrowing of an array index is also independent of the session.
        Assertions.assertFalse(containsAnalyzedSensitiveExpression(new Cast(
                new Cast(new StringLiteral("1"), LargeIntType.INSTANCE, true), BigIntType.INSTANCE, false)));
        // An explicit conversion survives replay. An implicit one can disappear during rendering.
        StringLiteral offset = new StringLiteral("2024-01-01 01:00:00+00:00");
        Cast explicit = new Cast(offset, DateTimeV2Type.SYSTEM_DEFAULT, true);
        Cast implicit = new Cast(offset, DateTimeV2Type.SYSTEM_DEFAULT, false);
        Assertions.assertFalse(containsAnalyzedSensitiveExpression(
                new Cast(new Hour(explicit), IntegerType.INSTANCE, true)));
        Assertions.assertTrue(containsAnalyzedSensitiveExpression(
                new Cast(new Hour(implicit), IntegerType.INSTANCE, true)));
    }

    @Test
    public void testFixedIntegerCastsDoNotRequireDeferredCalls() {
        for (String source : List.of("JSON", "VARIANT", "TIME(6)")) {
            for (String target : List.of("TINYINT", "SMALLINT", "INT", "BIGINT", "LARGEINT")) {
                for (String input : List.of("NULL", "'100000'", "'bad'")) {
                    String sql = "SELECT CAST(CAST(" + input + " AS " + source + ") AS " + target + ")";
                    LogicalPlan query = parse(sql);
                    Assertions.assertTrue(SPMContextFunctions.counts(query).isEmpty(), sql);
                    Assertions.assertFalse(SPMPlanTreeSupport.containsConcreteSessionSensitiveExpression(query), sql);
                }
            }
        }
        LogicalPlan zone = parse("SELECT CAST(CAST('2024-01-01 00:00:00+00:00' AS TIMESTAMPTZ) AS DATETIME)");
        Assertions.assertEquals(2, SPMContextFunctions.counts(zone).values().stream().mapToInt(i -> i).sum());
    }

    @Test
    public void testFixedCalendarCastsNeedNoDeferredConversion() {
        for (String input : List.of("DATE '2024-01-01' AS INT", "DATE '2024-01-01' AS BIGINT",
                "DATE '2024-01-01' AS LARGEINT", "TIMESTAMP '2024-01-01 00:00:01' AS BIGINT",
                "TIMESTAMP '2024-01-01 00:00:01' AS LARGEINT")) {
            LogicalPlan query = parse("SELECT CAST(" + input + ")");
            Assertions.assertTrue(SPMContextFunctions.counts(query).isEmpty(), input);
            Assertions.assertFalse(SPMPlanTreeSupport.containsConcreteSessionSensitiveExpression(query), input);
        }
        // The outer conversion is safe. Its input still has to interpret the offset in the session zone.
        Cast datetime = new Cast(new StringLiteral("2024-01-01 01:00:00+00:00"), DateTimeV2Type.SYSTEM_DEFAULT, true);
        Assertions.assertFalse(containsAnalyzedSensitiveExpression(new Cast(datetime, BigIntType.INSTANCE, true)));
        Assertions.assertTrue(SPMContextFunctions.isDeferredZoneCast(datetime));
    }

    @Test
    public void testFixedTemporalCastsPreserveOperatorAndInput() {
        for (String target : List.of("DATETIME", "TIMESTAMP_NS", "TIMESTAMPTZ")) {
            String query = "SELECT element_at([11,22], DAY(CAST('2024-01-01 23:00:00+00:00' AS " + target + ")))";
            LogicalPlan cast = SPMPlanTreeSupport.transform(parse(query), new TestSPMPlaceholderBuilder());
            LogicalPlan attempt = parse(query.replace("CAST(", "TRY_CAST("));
            Assertions.assertEquals(1, SPMPlanTreeSupport.collectPlaceholderIds(cast).size());
            Assertions.assertEquals(1, SPMContextFunctions.counts(cast).size());
            Assertions.assertFalse(SPMContextFunctions.preservesCalls(SPMContextFunctions.counts(cast), attempt));
            Assertions.assertFalse(SPMContextFunctions.preservesCalls(SPMContextFunctions.counts(attempt), cast));
            Assertions.assertNotEquals(SPMContextFunctions.signatures(cast), SPMContextFunctions.signatures(
                    parse(query.replace("23:00:00", "22:00:00"))));
        }
    }

    @Test
    public void testAnalyzedZoneSensitiveCastUsesBoundTypes() {
        Expression formatted = new Concat(new StringLiteral("2020-01-01"),
                new StringLiteral(" 00:00:00+00:00"));
        // Strict casts cannot rely on the independent non-strict-cast guard.
        Cast timestamp = new Cast(formatted, TimeStampTzType.SYSTEM_DEFAULT, true, true);
        Cast datetime = new Cast(timestamp, DateTimeV2Type.SYSTEM_DEFAULT, true, true);
        Assertions.assertTrue(containsAnalyzedSensitiveExpression(timestamp));
        Assertions.assertTrue(containsAnalyzedSensitiveExpression(datetime));

        Cast number = new Cast(new Abs(new IntegerLiteral(-7)), BigIntType.INSTANCE, true, true);
        Assertions.assertFalse(containsAnalyzedSensitiveExpression(number));
        Cast column = new Cast(new SlotReference("dt", DateTimeV2Type.SYSTEM_DEFAULT),
                TimeStampTzType.SYSTEM_DEFAULT, true, true);
        Assertions.assertFalse(containsAnalyzedSensitiveExpression(column));
        Cast marker = new Cast(SpmConstVar.of(1L, new StringLiteral("2020-01-01 00:00:00")),
                TimeStampTzType.SYSTEM_DEFAULT, true, true);
        Assertions.assertFalse(containsAnalyzedSensitiveExpression(marker));
    }

    private static boolean containsAnalyzedSensitiveExpression(Expression expression) {
        return SPMPlanTreeSupport.containsConcreteSessionSensitiveExpression(
                new LogicalOneRowRelation(new RelationId(1), List.of(new Alias(new ExprId(1), expression, "v"))));
    }

    @Test
    public void testTemporalBuiltinPayloadsRespectCallerSettings() {
        String uuid = "to_uuid_or_zero('00000000-0000-7000-8000-000000000000')";
        for (String value : List.of("from_second(0)", "from_millisecond(1)", "from_microsecond(1)",
                "hour_from_unixtime(0)", "monthname(DATE '2024-01-01')", "dayname(DATE '2024-01-01')")) {
            Assertions.assertFalse(SPMPlanTreeSupport.requiresSessionSensitiveReplay(
                    parse("SELECT * REPLACE(" + value + " AS k) FROM t")), value);
        }
        for (String name : List.of("uuid_v7_to_datetime", "UUIDv7ToDateTime")) {
            Assertions.assertFalse(SPMPlanTreeSupport.requiresSessionSensitiveReplay(
                    parse("SELECT * REPLACE(" + name + "(" + uuid + ") AS k) FROM t")));
        }
        Assertions.assertFalse(SPMPlanTreeSupport.requiresSessionSensitiveReplay(
                parse("SELECT * REPLACE(uuid_v7_to_datetime(" + uuid + ", 'UTC') AS k) FROM t")));
        Assertions.assertFalse(SPMPlanTreeSupport.requiresSessionSensitiveReplay(
                parse("SELECT * REPLACE(monthname(k) AS k) FROM t")));
    }

    @Test
    public void testImplicitEncryptionModeCanPreserveCall() {
        for (String function : List.of("aes_encrypt", "aes_decrypt", "sm4_encrypt", "sm4_decrypt")) {
            Assertions.assertFalse(SPMPlanTreeSupport.requiresSessionSensitiveReplay(
                    parse("SELECT hex(" + function + "(s, 'fixture-key')) FROM t")), function);
            Assertions.assertFalse(SPMPlanTreeSupport.requiresSessionSensitiveReplay(
                    parse("SELECT * REPLACE(" + function + "(s, 'fixture-key', 'fixture-iv') AS s) FROM t")),
                    function);
            Assertions.assertFalse(SPMPlanTreeSupport.requiresSessionSensitiveReplay(
                    parse("SELECT " + function + "(s, 'fixture-key', '', 'AES_128_ECB') FROM t")), function);
        }
        Assertions.assertFalse(SPMPlanTreeSupport.requiresSessionSensitiveReplay(
                parse("SELECT db1.aes_encrypt(s, 'fixture-key') FROM t")));
    }

    @Test
    public void testOmittedAiResourceCanPreserveDirectOutput() {
        for (String name : List.of("ai_filter", "ai_fixgrammar", "ai_generate", "ai_sentiment",
                "ai_summarize", "embed")) {
            assertAiResourceGuard(name, "s");
        }
        Assertions.assertTrue(SPMPlanTreeSupport.requiresSessionSensitiveReplay(
                parse("SELECT ai_agg(s, other) FROM t")));
        for (String name : List.of("ai_classify", "ai_extract", "ai_mask", "ai_similarity", "ai_translate")) {
            assertAiResourceGuard(name, "s, other");
        }
        Assertions.assertFalse(SPMPlanTreeSupport.requiresSessionSensitiveReplay(
                parse("SELECT db1.ai_sentiment(s) FROM t")));
        Assertions.assertTrue(SPMPlanTreeSupport.requiresSessionSensitiveReplay(
                parse("SELECT * REPLACE(ai_sentiment(s) AS s) FROM t")));
    }

    private static void assertAiResourceGuard(String name, String inputs) {
        Assertions.assertFalse(SPMPlanTreeSupport.requiresSessionSensitiveReplay(
                parse("SELECT " + name + "(" + inputs + ") FROM t")), name);
        Assertions.assertFalse(SPMPlanTreeSupport.requiresSessionSensitiveReplay(
                parse("SELECT " + name + "('resource', " + inputs + ") FROM t")), name);
    }

    @Test
    public void testConcreteDecimalArrayPayloadUsesBoundGuard() {
        for (String function : List.of("array_avg", "array_sum", "array_product", "array_cum_sum")) {
            // The common after-analysis guard decides based on the actual array type.
            Assertions.assertFalse(SPMPlanTreeSupport.requiresSessionSensitiveReplay(
                    parse("SELECT * REPLACE(" + function + "([1.2]) AS k) FROM t")), function);
            Assertions.assertFalse(SPMPlanTreeSupport.requiresSessionSensitiveReplay(
                    parse("SELECT * REPLACE(" + function + "([1]) AS k) FROM t")), function);
            Assertions.assertFalse(SPMPlanTreeSupport.requiresSessionSensitiveReplay(
                    parse("SELECT * REPLACE(" + function + "(a) AS k) FROM t")), function);
        }
    }

    @Test
    public void testCertifiedCompoundZonePayloadAndNarrowNumericCast() {
        LogicalPlan zone = parse("SELECT * REPLACE(CAST(CAST(CONCAT('1970-01-01',"
                + "' 00:00:00+00:00') AS TIMESTAMPTZ) AS DATETIME(6)) AS k) FROM t");
        Assertions.assertTrue(SPMFreezeShape.supports(zone));
        Assertions.assertFalse(SPMPlanTreeSupport.requiresSessionSensitiveReplay(zone));
        LogicalPlan templated = SPMPlanTreeSupport.transform(zone, new TestSPMPlaceholderBuilder());
        Assertions.assertEquals(2, SPMPlanTreeSupport.collectPlaceholderIds(templated).size());
        Assertions.assertTrue(SPMContextFunctions.counts(templated).isEmpty());
        LogicalPlan abs = parse("SELECT * REPLACE(CAST(abs(1) AS BIGINT) AS k) FROM t");
        Assertions.assertTrue(SPMFreezeShape.supports(abs));
        LogicalPlan parameterized = SPMPlanTreeSupport.transform(abs, new TestSPMPlaceholderBuilder());
        Assertions.assertFalse(SPMPlanTreeSupport.requiresSessionSensitiveReplay(parameterized));
    }

    private static void assertFixedNullOperand(String sql) {
        LogicalPlan bind = SPMPlanTreeSupport.transform(parse(sql), new TestSPMPlaceholderBuilder());
        // The comparison threshold is replaceable. NULL in the container or window value stays fixed.
        Assertions.assertTrue(SPMPlanTreeSupport.check(bind, parse(sql.replace("k > 0", "k > 2")),
                new HashMap<>()), sql);
        Assertions.assertFalse(SPMPlanTreeSupport.check(bind, parse(sql.replace("NULL", "TRUE")),
                new HashMap<>()), sql);
    }

    private static Expression firstProjection(String select) {
        Expression found = firstNodeExpression(parse(select));
        if (found == null) {
            throw new AssertionError("no expression in " + select);
        }
        return found;
    }

    private static Expression firstNodeExpression(Plan plan) {
        for (Expression expression : plan.getExpressions()) {
            return expression;
        }
        for (Plan child : plan.children()) {
            Expression found = firstNodeExpression(child);
            if (found != null) {
                return found;
            }
        }
        for (Plan extra : plan.extraPlans()) {
            Expression found = firstNodeExpression(extra);
            if (found != null) {
                return found;
            }
        }
        return null;
    }

    private static LogicalPlan parse(String sql) {
        context();
        Plan parsed = new NereidsParser().parseSingle(sql);
        Assertions.assertTrue(parsed instanceof LogicalPlan, "not a plan: " + sql);
        return (LogicalPlan) parsed;
    }

    private static ConnectContext context() {
        ConnectContext ctx = new ConnectContext();
        ctx.setStatementContext(new StatementContext());
        ctx.setSessionVariable(new SessionVariable());
        ctx.setDatabase("db1");
        ctx.setThreadLocalInfo();
        return ctx;
    }
}
