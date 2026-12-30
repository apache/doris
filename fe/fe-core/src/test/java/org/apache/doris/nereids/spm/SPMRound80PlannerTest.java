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

import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.Function.BinaryType;
import org.apache.doris.catalog.Function.NullableMode;
import org.apache.doris.catalog.FunctionRegistry;
import org.apache.doris.catalog.FunctionSignature;
import org.apache.doris.catalog.FunctionVolatility;
import org.apache.doris.nereids.StatementContext;
import org.apache.doris.nereids.exceptions.AnalysisException;
import org.apache.doris.nereids.parser.NereidsParser;
import org.apache.doris.nereids.spm.placeholder.TestSPMPlaceholderBuilder;
import org.apache.doris.nereids.trees.expressions.VolatileIdentity;
import org.apache.doris.nereids.trees.expressions.functions.FunctionBuilder;
import org.apache.doris.nereids.trees.expressions.functions.udf.JavaUdf;
import org.apache.doris.nereids.trees.expressions.functions.udf.JavaUdfBuilder;
import org.apache.doris.nereids.trees.plans.Plan;
import org.apache.doris.nereids.trees.plans.logical.LogicalPlan;
import org.apache.doris.nereids.types.IntegerType;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.qe.SessionVariable;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Round-80 review fixes on the capture / replay side.
 *
 * <ul>
 *   <li>#1 Literal map keys and values are fixed.</li>
 *   <li>#2 an output label a top-level ORDER BY key CONSUMES is semantic, not cosmetic: the
 *       sort resolves the block's output name before the base columns, so renaming the item
 *       changes what the sort reads;</li>
 *   <li>#4 Bracket arrays preserve their shape.</li>
 *   <li>#5 an ordinary (Java / Python) UDF's nullability is an INSTANCE property, and the
 *       dependency fingerprint has to include it;</li>
 *   <li>#7 QUALIFY is an alias consumer like HAVING: the predicates bind the block's output
 *       names first, so an alias permutation keeps both the text and the consumed-name set
 *       while binding the predicate to another expression;</li>
 *   <li>#8 the DECLARED RETURN TYPE of a UDF is part of its dependency identity: the frozen
 *       plan is optimized with it (a TINYINT return type folds a range comparison away);</li>
 *   <li>#9 the fingerprint / locked-table maps must key table names with the cluster's
 *       `lower_case_table_names` policy: with 0, `t` and `T` are two tables and lower-casing
 *       let the second overwrite the first;</li>
 *   <li>#12 the HAVING repair compares RESOLVED predicates, not the consumed alias NAMES: an
 *       alias permutation preserves the name set and binds the predicate to another column;</li>
 *   <li>#13 ARRAY_CONCAT preserves fixed NULL arguments.</li>
 * </ul>
 */
public class SPMRound80PlannerTest {

    // ==================== #1: MAP element producers ====================

    @Test
    public void testAllNullMapValueIsFixed() {
        SPMFixedLiteralAssertions.assertFixedNull(
                "SELECT k FROM t WHERE k > 0 OR element_at(map('x', NULL), 'x')");
    }

    @Test
    public void testAllNullMapKeyIsFixed() {
        SPMFixedLiteralAssertions.assertFixedNull(
                "SELECT k FROM t WHERE k > 0 OR element_at(map(NULL, NULL), 'x')");
    }

    @Test
    public void testConstantMapConstructorIsFixed() {
        String sql = "SELECT k FROM t WHERE k > 0 OR element_at(map('x', 1), 'x')";
        SPMFixedLiteralAssertions.assertFixed(sql, sql.replace("map('x', 1)", "map('x', 2)"));
    }

    // ==================== #4: bracket ARRAY containers ====================

    @Test
    public void testBracketAllNullArrayIsFixed() {
        SPMFixedLiteralAssertions.assertFixedNull(
                "SELECT k FROM t WHERE k > 0 OR element_at([NULL], 1)");
    }

    @Test
    public void testTypedBracketArrayAcceptsNewValuesOfTheSameShape() {
        String sql = "SELECT k FROM t WHERE k > 0 OR element_at([1], 1)";
        LogicalPlan bind = SPMPlanTreeSupport.transform(parse(sql), new TestSPMPlaceholderBuilder());
        Assertions.assertTrue(SPMPlanTreeSupport.check(bind, parse(sql.replace("[1]", "[2]")), new HashMap<>()));
        Assertions.assertFalse(SPMPlanTreeSupport.check(bind, parse(sql.replace("[1]", "[2,3]")), new HashMap<>()));
    }

    @Test
    public void testMapKeysThroughNestedContainersAreFixed() {
        for (String input : List.of("element_at([{NULL:1}], 1)", "element_at({'key':{NULL:1}}, 'key')")) {
            SPMFixedLiteralAssertions.assertFixedNull(
                    "SELECT k, k > 0 OR element_at(map_keys(" + input + "), 1) FROM t");
        }
    }

    // ==================== #2: ORDER BY consumes output aliases ====================

    /**
     * Bind {@code SELECT k AS x FROM t ORDER BY abs(x)} with plan {@code k AS y}: both sort
     * TEXTS are `abs(x)`, but the bind sorts the ALIASED value while the plan falls through to
     * the base column t.x - the replay returns the other row, with no error.
     */
    @Test
    public void testOrderByAliasRenameIsRejected() {
        String bind = "SELECT k AS x FROM t ORDER BY abs(x) LIMIT 1";
        String plan = "SELECT k AS y FROM t ORDER BY abs(x) LIMIT 1";
        Assertions.assertThrows(AnalysisException.class,
                () -> SPMPlanTreeSupport.rejectManualPlanMismatch(parse(bind), parse(plan), bind),
                "an ORDER BY name that addresses the block's output alias cannot be renamed");
    }

    /** The same statement on both sides stays accepted. */
    @Test
    public void testIdenticalOrderByAliasIsAccepted() {
        String bind = "SELECT k AS x FROM t ORDER BY abs(x) LIMIT 1";
        Assertions.assertDoesNotThrow(
                () -> SPMPlanTreeSupport.rejectManualPlanMismatch(parse(bind), parse(bind), bind));
    }

    @Test
    public void testOrderByOnABaseColumnStillRequiresMatchingAliases() {
        String bind = "SELECT k AS x FROM t ORDER BY abs(k) LIMIT 1";
        String plan = "SELECT k AS y FROM t ORDER BY abs(k) LIMIT 1";
        AnalysisException error = Assertions.assertThrows(AnalysisException.class,
                () -> SPMPlanTreeSupport.rejectManualPlanMismatch(parse(bind), parse(plan), bind));
        Assertions.assertTrue(error.getMessage().contains("explicit aliases must match"), error.getMessage());
    }

    @Test
    public void testOnlyDerivedHeaderTextMayVaryAtTheRoot() {
        String bind = "SELECT k+1 FROM t";
        Assertions.assertDoesNotThrow(() -> SPMPlanTreeSupport.rejectManualPlanMismatch(
                parse(bind), parse("SELECT k + 1 FROM t"), bind));
        Assertions.assertThrows(AnalysisException.class, () -> SPMPlanTreeSupport.rejectManualPlanMismatch(
                parse(bind), parse("SELECT k+1 AS `k+1` FROM t"), bind));
        String nested = "SELECT * FROM (SELECT k+1 FROM t) a";
        Assertions.assertThrows(AnalysisException.class, () -> SPMPlanTreeSupport.rejectManualPlanMismatch(
                parse(nested), parse("SELECT * FROM (SELECT k + 1 FROM t) a"), nested));
    }

    @Test
    public void testReferencedDerivedNamesMustAgreeDuringCreationAndLookup() {
        for (String sql : List.of(
                "SELECT k + 1 FROM t ORDER BY abs(`k + 1`)",
                "SELECT k + 1 FROM t HAVING `k + 1` > 2",
                "SELECT k + 1, row_number() OVER(ORDER BY k) AS rn FROM t QUALIFY `k + 1` > rn",
                "SELECT k + 1, count(*) AS n FROM t GROUP BY `k + 1`",
                "SELECT k + 1, count(*) AS n FROM t GROUP BY GROUPING SETS ((`k + 1`),())")) {
            LogicalPlan bind = parse(sql);
            String changed = sql.replace("SELECT k + 1", "SELECT k+1");
            LogicalPlan manual = parse(changed.replace("SELECT ", "SELECT /*+ ORDERED */ "));
            AnalysisException error = Assertions.assertThrows(AnalysisException.class,
                    () -> SPMPlanTreeSupport.rejectManualPlanMismatch(bind, manual, sql), sql);
            Assertions.assertTrue(error.getMessage().contains("referenced derived output"), error.getMessage());
            LogicalPlan parameterized = SPMPlanTreeSupport.transform(bind, new TestSPMPlaceholderBuilder());
            Assertions.assertTrue(SPMPlanTreeSupport.check(parameterized, parse(sql), new HashMap<>()), sql);
            Assertions.assertFalse(SPMPlanTreeSupport.check(parameterized, parse(changed), new HashMap<>()), sql);
        }
    }

    @Test
    public void testRestoredLabelDoesNotCaptureSortInput() {
        LogicalPlan replay = parse("SELECT v AS __add_0 FROM (SELECT v, `k + 1` FROM t) p"
                + " ORDER BY `k + 1` DESC NULLS LAST LIMIT 1");
        LogicalPlan caller = parse("SELECT k + 1 FROM t a ORDER BY a.`k + 1` DESC NULLS LAST LIMIT 1");
        LogicalPlan aligned = SPMPlanTreeSupport.alignRootOutputLabels(replay, caller);
        LogicalPlan expected = parse("SELECT v AS `k + 1` FROM (SELECT v, `k + 1` FROM t) p"
                + " ORDER BY p.`k + 1` DESC NULLS LAST LIMIT 1");
        Assertions.assertEquals(SPMPlanTreeSupport.rootOrderContract(expected),
                SPMPlanTreeSupport.rootOrderContract(aligned));
    }

    @Test
    public void testLabelRenameWithoutAnOrderByConsumerIsRejected() {
        String bind = "SELECT k AS x FROM t";
        String plan = "SELECT k AS y FROM t";
        AnalysisException error = Assertions.assertThrows(AnalysisException.class,
                () -> SPMPlanTreeSupport.rejectManualPlanMismatch(parse(bind), parse(plan), bind));
        Assertions.assertTrue(error.getMessage().contains("explicit aliases must match"), error.getMessage());
    }

    // ==================== #7: QUALIFY consumes output aliases ====================

    /**
     * Bind {@code SELECT k AS x, row_number() OVER(ORDER BY k) AS y FROM t QUALIFY x > y} with a
     * plan that SWAPS the two labels: the QUALIFY text is identical, the output expressions are
     * positionally equal (only the labels differ) and the consumed-name set is {x,y} on both
     * sides - but the bind filters `k > row_number()` while the plan filters
     * `row_number() > k`, so the frozen replay returns no row where the caller returns (10,1) and
     * (20,2).
     */
    @Test
    public void testQualifyAliasPermutationIsRejected() {
        String bind = "SELECT k AS x, row_number() OVER(ORDER BY k) AS y FROM t QUALIFY x > y";
        String plan = "SELECT k AS y, row_number() OVER(ORDER BY k) AS x FROM t QUALIFY x > y";
        Assertions.assertThrows(AnalysisException.class,
                () -> SPMPlanTreeSupport.rejectManualPlanMismatch(parse(bind), parse(plan), bind),
                "a QUALIFY name binds the block's OUTPUT column first, so swapping the labels"
                        + " binds the predicate to the other expression");
    }

    /** The same statement on both sides stays accepted. */
    @Test
    public void testIdenticalQualifyAliasesAreAccepted() {
        String bind = "SELECT k AS x, row_number() OVER(ORDER BY k) AS y FROM t QUALIFY x > y";
        Assertions.assertDoesNotThrow(
                () -> SPMPlanTreeSupport.rejectManualPlanMismatch(parse(bind), parse(bind), bind));
    }

    @Test
    public void testQualifyOnBaseColumnsStillRequiresMatchingAliases() {
        String bind = "SELECT k AS x, v AS y FROM t QUALIFY k > 0";
        String plan = "SELECT k AS y, v AS x FROM t QUALIFY k > 0";
        AnalysisException error = Assertions.assertThrows(AnalysisException.class,
                () -> SPMPlanTreeSupport.rejectManualPlanMismatch(parse(bind), parse(plan), bind));
        Assertions.assertTrue(error.getMessage().contains("explicit aliases must match"), error.getMessage());
    }

    // ==================== #12: HAVING compares RESOLVED predicates ====================

    /**
     * Bind {@code SELECT k AS x, v AS y FROM t HAVING x > 0} with a plan that swaps the labels:
     * both consume {x} and spell the same predicate, but the bind filters k while the plan
     * filters v - the replayed rows are the other column's.
     */
    @Test
    public void testHavingAliasPermutationIsRejected() {
        String bind = "SELECT k AS x, v AS y FROM t HAVING x > 0";
        String plan = "SELECT k AS y, v AS x FROM t HAVING x > 0";
        Assertions.assertThrows(AnalysisException.class,
                () -> SPMPlanTreeSupport.rejectManualPlanMismatch(parse(bind), parse(plan), bind),
                "the consumed alias NAMES match while the resolved predicates do not");
    }

    /** The same statement on both sides stays accepted. */
    @Test
    public void testIdenticalHavingAliasesAreAccepted() {
        String bind = "SELECT k AS x, v AS y FROM t HAVING x > 0";
        Assertions.assertDoesNotThrow(
                () -> SPMPlanTreeSupport.rejectManualPlanMismatch(parse(bind), parse(bind), bind));
    }

    // ==================== #13: ARRAY_CONCAT wrappers ====================

    @Test
    public void testArrayConcatAllNullArrayIsFixed() {
        SPMFixedLiteralAssertions.assertFixedNull(
                "SELECT k FROM t WHERE k > 0 OR element_at(array_concat(array(NULL), array(NULL)), 1)");
    }

    @Test
    public void testArrayConcatKeepsNullAlongsideTypedArray() {
        SPMFixedLiteralAssertions.assertFixedNull(
                "SELECT k FROM t WHERE k > 0 OR element_at(array_concat(array(NULL), array(1)), 1)");
    }

    // ==================== #8: the UDF's DECLARED RETURN TYPE ====================

    /**
     * Re-creating the SAME function with another DECLARED return type keeps name, arguments and
     * nullability identical, but the frozen plan was optimized with the old type: a TINYINT
     * return type folds `f(k) > 200` to FALSE (the range is [-128,127]) while an INT one keeps
     * the comparison. The dependency fingerprint must separate the two definitions.
     */
    @Test
    public void testUdfReturnTypeIsPartOfTheFingerprint() {
        ConnectContext ctx = context();
        try {
            String tinyint = fingerprint(ctx, "SELECT my_udf(1)",
                    udfRegistry("my_udf", NullableMode.ALWAYS_NOT_NULLABLE,
                            org.apache.doris.nereids.types.TinyIntType.INSTANCE));
            String sameAgain = fingerprint(ctx, "SELECT my_udf(1)",
                    udfRegistry("my_udf", NullableMode.ALWAYS_NOT_NULLABLE,
                            org.apache.doris.nereids.types.TinyIntType.INSTANCE));
            Assertions.assertEquals(tinyint, sameAgain, "the same definition keeps one identity");

            String asInt = fingerprint(ctx, "SELECT my_udf(1)",
                    udfRegistry("my_udf", NullableMode.ALWAYS_NOT_NULLABLE,
                            IntegerType.INSTANCE));
            Assertions.assertNotEquals(tinyint, asInt,
                    "the declared return type decides what the frozen plan may fold, so it must"
                            + " change the dependency identity: " + asInt);
        } finally {
            ConnectContext.remove();
        }
    }

    // ==================== #9: case-sensitive table identities ====================

    /**
     * With `lower_case_table_names = 0` the tables {@code t} and {@code T} coexist: both must keep
     * their OWN fingerprint entry. Lower-casing the keys let the second overwrite the first, the
     * stored dependency set was missing a table while the live pre-match fingerprint resolved
     * both to their own ids - the identical query then failed the containment check forever.
     */
    @Test
    public void testCaseSensitiveTableNamesKeepBothFingerprintEntries() {
        int original = org.apache.doris.qe.GlobalVariable.lowerCaseTableNames;
        try {
            org.apache.doris.qe.GlobalVariable.lowerCaseTableNames = 0;
            Map<String, String> entries = new HashMap<>();
            SPMPlanTreeSupport.recordTableFingerprint(entries, table("t", 1L),
                    List.of("spm_db", "t"));
            SPMPlanTreeSupport.recordTableFingerprint(entries, table("T", 2L),
                    List.of("spm_db", "T"));
            Assertions.assertNotNull(entries.get("t"), "the lower-case table has its own entry");
            Assertions.assertNotNull(entries.get("T"), "the upper-case table has its own entry");
            Assertions.assertNotEquals(entries.get("t"), entries.get("T"),
                    "two distinct tables must not share one fingerprint entry: " + entries);
            Assertions.assertNotNull(entries.get("spm_db.t"));
            Assertions.assertNotNull(entries.get("spm_db.T"));

            // a case-INSENSITIVE cluster folds both spellings onto one table, as before
            org.apache.doris.qe.GlobalVariable.lowerCaseTableNames = 1;
            Map<String, String> folded = new HashMap<>();
            SPMPlanTreeSupport.recordTableFingerprint(folded, table("t", 1L),
                    List.of("spm_db", "t"));
            SPMPlanTreeSupport.recordTableFingerprint(folded, table("T", 2L),
                    List.of("spm_db", "T"));
            Assertions.assertNotNull(folded.get("t"));
            Assertions.assertNull(folded.get("T"),
                    "under lower_case_table_names = 1 the two spellings are one table: " + folded);
        } finally {
            org.apache.doris.qe.GlobalVariable.lowerCaseTableNames = original;
        }
    }

    // ==================== #5: instance nullability of an ordinary UDF ====================

    /**
     * Re-creating the SAME Java UDF with another nullability keeps the class name and the
     * signature identical, but the optimizer treats it differently (an ALWAYS_NOT_NULLABLE UDF
     * removes a null-rejecting filter, an ALWAYS_NULLABLE one keeps an outer join alive). The
     * dependency fingerprint must separate the two definitions.
     */
    @Test
    public void testUdfInstanceNullableModeIsPartOfTheFingerprint() {
        ConnectContext ctx = context();
        try {
            FunctionRegistry registry = udfRegistry("my_udf", NullableMode.ALWAYS_NULLABLE);
            String nullable = fingerprint(ctx, "SELECT my_udf(1)", registry);
            FunctionRegistry sameAgain = udfRegistry("my_udf", NullableMode.ALWAYS_NULLABLE);
            Assertions.assertEquals(nullable, fingerprint(ctx, "SELECT my_udf(1)", sameAgain),
                    "the same definition keeps one identity");

            FunctionRegistry recreated = udfRegistry("my_udf", NullableMode.ALWAYS_NOT_NULLABLE);
            String notNullable = fingerprint(ctx, "SELECT my_udf(1)", recreated);
            Assertions.assertNotEquals(nullable, notNullable,
                    "the instance's nullability changes what the optimizer may do with the"
                            + " call, so it must change the dependency identity: " + notNullable);
        } finally {
            ConnectContext.remove();
        }
    }

    // ==================== helpers ====================

    private static LogicalPlan parse(String sql) {
        Plan parsed = new NereidsParser().parseSingle(sql);
        Assertions.assertTrue(parsed instanceof LogicalPlan, "not a plan: " + sql);
        return (LogicalPlan) parsed;
    }

    private static ConnectContext context() {
        ConnectContext ctx = new ConnectContext();
        ctx.setStatementContext(new StatementContext());
        ctx.setSessionVariable(new SessionVariable());
        ctx.setDatabase("spm_db");
        ctx.setThreadLocalInfo();
        return ctx;
    }

    /** A registry exposing ONE same-name Java UDF with the given instance nullability. */
    private static FunctionRegistry udfRegistry(String name, NullableMode mode) {
        return udfRegistry(name, mode, IntegerType.INSTANCE);
    }

    /** As udfRegistry(String, NullableMode), with an explicit DECLARED return type. */
    private static FunctionRegistry udfRegistry(String name, NullableMode mode,
            org.apache.doris.nereids.types.DataType returnType) {
        FunctionRegistry registry = Mockito.mock(FunctionRegistry.class);
        Map<String, List<FunctionBuilder>> builtins = new HashMap<>();
        Mockito.when(registry.getName2BuiltinBuilders()).thenReturn(builtins);
        Mockito.when(registry.findUdfBuilder(Mockito.any(), Mockito.any()))
                .thenReturn(List.of(javaUdf(name, mode, returnType)));
        return registry;
    }

    /** A mocked table for the name-keyed fingerprint maps (see recordTableFingerprint). */
    private static org.apache.doris.catalog.TableIf table(String name, long id) {
        org.apache.doris.catalog.TableIf table =
                Mockito.mock(org.apache.doris.catalog.TableIf.class);
        Mockito.when(table.getName()).thenReturn(name);
        Mockito.when(table.getId()).thenReturn(id);
        Mockito.when(table.getBaseSchema()).thenReturn(List.of());
        return table;
    }

    private static FunctionBuilder javaUdf(String name, NullableMode mode) {
        return javaUdf(name, mode, IntegerType.INSTANCE);
    }

    private static FunctionBuilder javaUdf(String name, NullableMode mode,
            org.apache.doris.nereids.types.DataType returnType) {
        FunctionSignature signature =
                FunctionSignature.of(returnType, List.of(IntegerType.INSTANCE));
        JavaUdf udf = new JavaUdf(name, 1L, "spm_db", BinaryType.JAVA_UDF, signature, mode,
                FunctionVolatility.IMMUTABLE, VolatileIdentity.NON_VOLATILE,
                "/tmp/udf.jar", "sym", "", "", "checksum", true, -1L);
        return new JavaUdfBuilder(udf);
    }

    private static String fingerprint(ConnectContext ctx, String sql, FunctionRegistry registry) {
        try (MockedStatic<Env> envStatic = Mockito.mockStatic(Env.class)) {
            Env env = Mockito.mock(Env.class);
            envStatic.when(Env::getCurrentEnv).thenReturn(env);
            Mockito.when(env.getFunctionRegistry()).thenReturn(registry);
            return SPMPlanTreeSupport.schemaFingerprint(ctx, parse(sql));
        }
    }
}
