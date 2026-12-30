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

import org.apache.doris.nereids.analyzer.UnboundFunction;
import org.apache.doris.nereids.analyzer.UnboundSlot;
import org.apache.doris.nereids.parser.NereidsParser;
import org.apache.doris.nereids.rules.expression.rules.NormalizeBinaryPredicatesRule;
import org.apache.doris.nereids.spm.matcher.SPMAstCheckVisitor;
import org.apache.doris.nereids.spm.matcher.SPMFrozenTreeReplacer;
import org.apache.doris.nereids.spm.placeholder.SpmConstList;
import org.apache.doris.nereids.spm.placeholder.SpmConstVar;
import org.apache.doris.nereids.spm.placeholder.TestSPMPlaceholderBuilder;
import org.apache.doris.nereids.trees.expressions.Add;
import org.apache.doris.nereids.trees.expressions.And;
import org.apache.doris.nereids.trees.expressions.Cast;
import org.apache.doris.nereids.trees.expressions.EqualTo;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.ExpressionEvaluator;
import org.apache.doris.nereids.trees.expressions.GreaterThan;
import org.apache.doris.nereids.trees.expressions.InPredicate;
import org.apache.doris.nereids.trees.expressions.InSubquery;
import org.apache.doris.nereids.trees.expressions.LessThan;
import org.apache.doris.nereids.trees.expressions.Like;
import org.apache.doris.nereids.trees.expressions.SlotReference;
import org.apache.doris.nereids.trees.expressions.functions.scalar.ArrayShuffle;
import org.apache.doris.nereids.trees.expressions.functions.scalar.ElementAt;
import org.apache.doris.nereids.trees.expressions.literal.ArrayLiteral;
import org.apache.doris.nereids.trees.expressions.literal.IntegerLiteral;
import org.apache.doris.nereids.trees.expressions.literal.NullLiteral;
import org.apache.doris.nereids.trees.expressions.literal.StringLiteral;
import org.apache.doris.nereids.trees.plans.logical.LogicalAggregate;
import org.apache.doris.nereids.trees.plans.logical.LogicalFilter;
import org.apache.doris.nereids.trees.plans.logical.LogicalHaving;
import org.apache.doris.nereids.trees.plans.logical.LogicalPlan;
import org.apache.doris.nereids.trees.plans.logical.LogicalProject;
import org.apache.doris.nereids.trees.plans.logical.LogicalSort;
import org.apache.doris.nereids.trees.plans.logical.LogicalSubQueryAlias;
import org.apache.doris.nereids.types.IntegerType;
import org.apache.doris.nereids.types.StringType;
import org.apache.doris.nereids.util.ExpressionUtils;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/**
 * M2 milestone test: the placeholder engine (TestSPMPlaceholderBuilder / SPMAstCheckVisitor /
 * SPMFrozenTreeReplacer).
 *
 * Verifies three core phases:
 *
 * 1. Parameterization: literal -> SpmConstVar, IN constant list -> SpmConstList
 * 2. AST match: bind expression vs user expression, structural consistency plus
 *    extracting the actual placeholder values
 * 3. Placeholder replacement: placeholders in planSql -> user actual values
 */
public class SPMPlaceholderEngineTest {

    // ==================== parameterization (TestSPMPlaceholderBuilder) ====================

    @Test
    public void testStructDereferenceRebuildsOnlyFieldValues() {
        NereidsParser parser = new NereidsParser();
        Expression bind = parser.parseExpression("named_struct('a',struct(2,2)).a.col2");
        Expression caller = parser.parseExpression("named_struct('a',struct(3,4)).a.col2");
        TestSPMPlaceholderBuilder builder = new TestSPMPlaceholderBuilder();
        Expression parameterized = builder.parameterizeExpressions(List.of(bind)).get(0);
        Assertions.assertEquals(2, builder.getPlaceholderExprs().size());
        Map<Long, Expression> values = new HashMap<>();
        SPMAstCheckVisitor matcher = new SPMAstCheckVisitor();
        Assertions.assertTrue(matcher.checkExpression(parameterized, caller, values));
        Expression frozen = parser.parseExpression("named_struct('a',struct(_spm_const_var(1),"
                + "_spm_const_var(2))).a.col2");
        Assertions.assertEquals(caller, frozen.accept(new SPMFrozenTreeReplacer(), values));
        for (String other : List.of("named_struct('a',struct(3,4)).a.col1",
                "named_struct('b',struct(3,4)).b.col2", "named_struct('a',struct(3,4,5)).a.col2",
                "named_struct('a',struct(3,'4')).a.col2")) {
            Assertions.assertFalse(matcher.checkExpression(parameterized, parser.parseExpression(other),
                    new HashMap<>()), other);
        }
    }

    @Test
    public void testParameterizeSingleLiteral() {
        // WHERE a = 100 -> WHERE a = _spm_const_var(1, 100)
        SlotReference a = new SlotReference("a", IntegerType.INSTANCE);
        Expression bind = new EqualTo(a, new IntegerLiteral(100));

        TestSPMPlaceholderBuilder builder = new TestSPMPlaceholderBuilder();
        Expression parameterized = builder.parameterizeExpressions(List.of(bind)).get(0);

        // The EqualTo structure is kept and the right child is replaced with SpmConstVar
        Assertions.assertTrue(parameterized instanceof EqualTo);
        Expression right = ((EqualTo) parameterized).right();
        Assertions.assertTrue(right instanceof SpmConstVar);
        SpmConstVar ph = (SpmConstVar) right;
        Assertions.assertEquals(1L, ph.getId());
        Assertions.assertEquals("_spm_const_var(1, 100)", ph.toSql());
        Assertions.assertEquals(1, builder.getPlaceholderExprs().size());
    }

    @Test
    public void testParameterizeDuplicateConjunctsGetDistinctOccurrences() {
        // WHERE a = 100 AND a = 100 -> same value AND same parent structure (a = 100), but
        // two INDEPENDENT occurrences of one query block. They used to reuse one placeholder
        // id (value + parent + child position + block + projection item), so a query that
        // varies them separately (a = 5 AND a = 7) was rejected by recordPlaceholderValue
        // and the saved baseline could never be used - the round-58 finding (the same class
        // as two structurally identical JOIN ON clauses).
        SlotReference a = new SlotReference("a", IntegerType.INSTANCE);
        Expression bind = new And(new EqualTo(a, new IntegerLiteral(100)),
                new EqualTo(a, new IntegerLiteral(100)));

        TestSPMPlaceholderBuilder builder = new TestSPMPlaceholderBuilder();
        Expression parameterized = builder.parameterizeExpressions(List.of(bind)).get(0);

        // TWO placeholder records: the two occurrences are independent slots
        Assertions.assertEquals(2, builder.getPlaceholderExprs().size());
        And and = (And) parameterized;
        SpmConstVar leftRight = (SpmConstVar) ((EqualTo) and.child(0)).right();
        SpmConstVar rightRight = (SpmConstVar) ((EqualTo) and.child(1)).right();
        Assertions.assertNotEquals(leftRight.getId(), rightRight.getId(),
                "two occurrences of one block must not share one placeholder id");
        // a query varying them SEPARATELY matches and extracts both values
        Map<Long, Expression> values = new HashMap<>();
        Expression user = new And(new EqualTo(a, new IntegerLiteral(5)),
                new EqualTo(a, new IntegerLiteral(7)));
        Assertions.assertTrue(new SPMAstCheckVisitor().checkExpression(parameterized, user, values));
        Assertions.assertEquals(new IntegerLiteral(5), values.get(leftRight.getId()));
        Assertions.assertEquals(new IntegerLiteral(7), values.get(rightRight.getId()));
    }

    @Test
    public void testParameterizeNoDedupDifferentParent() {
        // WHERE a = 100 AND b = 100 -> same value but different parent structures
        // (a = 100) vs (b = 100) get different ids; value-only dedup would wrongly share
        // one id and prevent "a = 5 AND b = 7" from matching (design doc 6.3)
        SlotReference a = new SlotReference("a", IntegerType.INSTANCE);
        SlotReference b = new SlotReference("b", IntegerType.INSTANCE);
        Expression bind = new And(new EqualTo(a, new IntegerLiteral(100)),
                new EqualTo(b, new IntegerLiteral(100)));

        TestSPMPlaceholderBuilder builder = new TestSPMPlaceholderBuilder();
        Expression parameterized = builder.parameterizeExpressions(List.of(bind)).get(0);

        Assertions.assertEquals(2, builder.getPlaceholderExprs().size());
        And and = (And) parameterized;
        SpmConstVar leftRight = (SpmConstVar) ((EqualTo) and.child(0)).right();
        SpmConstVar rightRight = (SpmConstVar) ((EqualTo) and.child(1)).right();
        Assertions.assertEquals(1L, leftRight.getId());
        Assertions.assertEquals(2L, rightRight.getId());
        // A user query "a = 5 AND b = 7" extracts distinct values per id and matches
        Map<Long, Expression> values = new HashMap<>();
        Expression user = new And(new EqualTo(a, new IntegerLiteral(5)),
                new EqualTo(b, new IntegerLiteral(7)));
        Assertions.assertTrue(new SPMAstCheckVisitor().checkExpression(parameterized, user, values));
        Assertions.assertEquals(new IntegerLiteral(5), values.get(1L));
        Assertions.assertEquals(new IntegerLiteral(7), values.get(2L));
    }

    @Test
    public void testParameterizeNoDedupSiblingLiterals() {
        // WHERE a = (1 + 1): the two operands are SIBLINGS - same value, same parent
        // structure, different positions. They must get distinct ids, otherwise a
        // similar query "a = (2 + 1)" could never match (every occurrence of one id
        // must resolve to the same user value).
        SlotReference a = new SlotReference("a", IntegerType.INSTANCE);
        Expression bind = new EqualTo(a, new Add(new IntegerLiteral(1), new IntegerLiteral(1)));

        TestSPMPlaceholderBuilder builder = new TestSPMPlaceholderBuilder();
        Expression parameterized = builder.parameterizeExpressions(List.of(bind)).get(0);

        Assertions.assertEquals(2, builder.getPlaceholderExprs().size());
        Add add = (Add) ((EqualTo) parameterized).right();
        SpmConstVar left = (SpmConstVar) add.child(0);
        SpmConstVar right = (SpmConstVar) add.child(1);
        Assertions.assertNotEquals(left.getId(), right.getId());
        // the similar query with different operand values still matches and extracts
        // each operand separately
        Map<Long, Expression> values = new HashMap<>();
        Expression user = new EqualTo(a, new Add(new IntegerLiteral(2), new IntegerLiteral(1)));
        Assertions.assertTrue(new SPMAstCheckVisitor().checkExpression(parameterized, user, values));
        Assertions.assertEquals(new IntegerLiteral(2), values.get(left.getId()));
        Assertions.assertEquals(new IntegerLiteral(1), values.get(right.getId()));
    }

    @Test
    public void testMixedInOptionsGetIndependentPositions() {
        // a IN (1, b, 1): the two repeated literal options are DIFFERENT positions under
        // the InPredicate. Visiting both with the same (stale outer) child index merged
        // them into ONE placeholder id, so a structurally matching a IN (2, b, 3) was
        // rejected by the one-id-one-value rule and the baseline could never hit.
        SlotReference a = new SlotReference("a", IntegerType.INSTANCE);
        SlotReference b = new SlotReference("b", IntegerType.INSTANCE);
        InPredicate bind = new InPredicate(a,
                List.of(new IntegerLiteral(1), b, new IntegerLiteral(1)));

        TestSPMPlaceholderBuilder builder = new TestSPMPlaceholderBuilder();
        Expression parameterized = builder.parameterizeExpressions(List.of(bind)).get(0);

        Assertions.assertEquals(2, builder.getPlaceholderExprs().size(),
                "the two repeated 1 positions must get independent placeholder ids");
        InPredicate parameterizedIn = (InPredicate) parameterized;
        SpmConstVar first = (SpmConstVar) parameterizedIn.getOptions().get(0);
        SpmConstVar second = (SpmConstVar) parameterizedIn.getOptions().get(2);
        Assertions.assertNotEquals(first.getId(), second.getId());

        // the structure-identical list with DISTINCT values extracts per position
        InPredicate user = new InPredicate(a,
                List.of(new IntegerLiteral(2), b, new IntegerLiteral(3)));
        Map<Long, Expression> extraction = new HashMap<>();
        Assertions.assertTrue(
                new SPMAstCheckVisitor().checkExpression(parameterized, user, extraction),
                "a IN (2, b, 3) must match the a IN (1, b, 1) baseline structurally");
        Assertions.assertEquals(2, extraction.size(),
                "each repeated position extracts its OWN value: " + extraction);
        Assertions.assertEquals(new IntegerLiteral(2), extraction.get(first.getId()));
        Assertions.assertEquals(new IntegerLiteral(3), extraction.get(second.getId()));
    }

    @Test
    public void testParameterizeInList() {
        // WHERE b IN (2, 3) -> WHERE b IN (_spm_const_list(1, 2, 3))
        SlotReference b = new SlotReference("b", IntegerType.INSTANCE);
        Expression bind = new InPredicate(b, List.of(new IntegerLiteral(2), new IntegerLiteral(3)));

        TestSPMPlaceholderBuilder builder = new TestSPMPlaceholderBuilder();
        Expression parameterized = builder.parameterizeExpressions(List.of(bind)).get(0);

        Assertions.assertTrue(parameterized instanceof InPredicate);
        InPredicate in = (InPredicate) parameterized;
        Assertions.assertEquals(1, in.getOptions().size());
        Assertions.assertTrue(in.getOptions().get(0) instanceof SpmConstList);
        SpmConstList list = (SpmConstList) in.getOptions().get(0);
        Assertions.assertEquals(1L, list.getId());
        Assertions.assertEquals("_spm_const_list(1, 2, 3)", list.toSql());
    }

    // ==================== AST match + value extraction (SPMAstCheckVisitor) ====================

    @Test
    public void testCheckMatchAndExtractValue() {
        // bind: WHERE a = _spm_const_var(1, 100); user: WHERE a = 42 -> match, extract 42
        SlotReference a = new SlotReference("a", IntegerType.INSTANCE);
        Expression bind = new EqualTo(a, new SpmConstVar(1L, new IntegerLiteral(100)));
        Expression user = new EqualTo(a, new IntegerLiteral(42));

        Map<Long, Expression> values = new HashMap<>();
        boolean matched = new SPMAstCheckVisitor()
                .checkExpression(bind, user, values);

        Assertions.assertTrue(matched);
        Assertions.assertEquals(new IntegerLiteral(42), values.get(1L));
    }

    @Test
    public void testCheckMismatchType() {
        // bind: a = _spm_const_var; user: a > 42 -> type mismatch, no match
        SlotReference a = new SlotReference("a", IntegerType.INSTANCE);
        Expression bind = new EqualTo(a, new SpmConstVar(1L, new IntegerLiteral(100)));
        Assertions.assertTrue(new SPMAstCheckVisitor().checkExpression(bind,
                new EqualTo(a, new IntegerLiteral(42)), new HashMap<>()));
        Expression user = new org.apache.doris.nereids.trees.expressions.GreaterThan(
                a, new IntegerLiteral(42));

        Map<Long, Expression> values = new HashMap<>();
        boolean matched = new SPMAstCheckVisitor()
                .checkExpression(bind, user, values);
        Assertions.assertFalse(matched);
    }

    @Test
    public void testCheckDuplicatePlaceholderValue() {
        // The same placeholder appears twice in bind; the user values must be consistent
        SlotReference a = new SlotReference("a", IntegerType.INSTANCE);
        SlotReference b = new SlotReference("b", IntegerType.INSTANCE);
        SpmConstVar ph = new SpmConstVar(1L, new IntegerLiteral(100));
        Expression bind = new And(new EqualTo(a, ph), new EqualTo(b, ph));
        Map<Long, Expression> control = new HashMap<>();
        IntegerLiteral same = new IntegerLiteral(42);
        Assertions.assertTrue(new SPMAstCheckVisitor().checkExpression(bind,
                new And(new EqualTo(a, same), new EqualTo(b, same)), control));
        Assertions.assertEquals(Map.of(1L, same), control);
        // The user side has inconsistent values -> no match
        Expression user = new And(new EqualTo(a, new IntegerLiteral(42)),
                new EqualTo(b, new IntegerLiteral(43)));

        Map<Long, Expression> values = new HashMap<>();
        boolean matched = new SPMAstCheckVisitor()
                .checkExpression(bind, user, values);
        Assertions.assertFalse(matched);
    }

    @Test
    public void testCheckInListMatch() {
        // bind: b IN (_spm_const_list(1, 2, 3)); user: b IN (9, 10) -> match
        SlotReference b = new SlotReference("b", IntegerType.INSTANCE);
        Expression bind = new InPredicate(b, List.of(new SpmConstList(1L,
                List.of(new IntegerLiteral(2), new IntegerLiteral(3)))));
        Expression user = new InPredicate(b, List.of(new IntegerLiteral(9), new IntegerLiteral(10)));

        Map<Long, Expression> values = new HashMap<>();
        boolean matched = new SPMAstCheckVisitor()
                .checkExpression(bind, user, values);
        Assertions.assertTrue(matched);
        // The extracted value is the whole user-side IN predicate
        Assertions.assertTrue(values.get(1L) instanceof InPredicate);
    }

    // ==================== placeholder replacement (SPMFrozenTreeReplacer) ====================

    @Test
    public void testConstantMarkerSurvivesFolding() {
        IntegerLiteral one = new IntegerLiteral(1);
        SpmConstVar scalar = new SpmConstVar(1L, one);
        SpmConstList list = new SpmConstList(2L, List.of(one, new IntegerLiteral(2)));
        Expression sum = new Add(scalar, one);
        SpmConstVar fixedNull = SpmConstVar.of(3, new NullLiteral());
        for (Expression expr : List.of(scalar, fixedNull, sum, new Cast(sum, IntegerType.INSTANCE))) {
            Assertions.assertTrue(expr.isConstant());
            Assertions.assertFalse(expr.foldable());
            Assertions.assertFalse(expr.isLiteral());
            Assertions.assertSame(expr, ExpressionEvaluator.INSTANCE.eval(expr));
            Assertions.assertSame(expr, ExpressionUtils.foldConstantArgument(expr));
        }
        Assertions.assertFalse(list.isConstant());
        Assertions.assertFalse(list.foldable());
        Assertions.assertFalse(list.isLiteral());
        SlotReference key = new SlotReference("k", IntegerType.INSTANCE);
        Expression comparison = new EqualTo(key, scalar);
        Assertions.assertFalse(comparison.isConstant());
        Assertions.assertFalse(comparison.foldable());
        Assertions.assertFalse(ExpressionUtils.isAllLiteral(comparison.getArguments()));
        Assertions.assertFalse(new InPredicate(key, List.of(list)).foldable());
        Assertions.assertTrue(new Add(one, one).foldable());
        ArrayLiteral array = new ArrayLiteral(List.of(one));
        Assertions.assertTrue(new ElementAt(array, one).foldable());
        Assertions.assertFalse(new ElementAt(array, scalar).foldable());
        Assertions.assertTrue(new ArrayShuffle(new NullLiteral(), one).foldable());
        Assertions.assertFalse(new ArrayShuffle(new NullLiteral(), scalar).foldable());
    }

    @Test
    public void testNormalizeMarkerPreservesOperandAndKeepsUniformValueUnknown() {
        IntegerLiteral one = new IntegerLiteral(1);
        SpmConstVar marker = new SpmConstVar(1L, one);
        SlotReference key = new SlotReference("k", IntegerType.INSTANCE);
        Expression bound = new Add(marker, one);
        Expression normalized = NormalizeBinaryPredicatesRule.normalize(new LessThan(bound, key));
        Assertions.assertEquals(new GreaterThan(key, bound), normalized);
        Assertions.assertSame(bound, normalized.child(1));
        Expression cast = new Cast(marker, IntegerType.INSTANCE);
        Assertions.assertEquals(new GreaterThan(key, cast),
                NormalizeBinaryPredicatesRule.normalize(new LessThan(cast, key)));
        LessThan constants = new LessThan(marker, one);
        LessThan slots = new LessThan(key, new SlotReference("v", IntegerType.INSTANCE));
        Assertions.assertSame(constants, NormalizeBinaryPredicatesRule.normalize(constants));
        Assertions.assertSame(slots, NormalizeBinaryPredicatesRule.normalize(slots));
        Assertions.assertTrue(ExpressionUtils.extractUniformSlot(new EqualTo(key, marker)).isEmpty());
        Assertions.assertTrue(ExpressionUtils.extractUniformSlot(new EqualTo(key, bound)).isEmpty());
        Assertions.assertEquals(one, ExpressionUtils.extractUniformSlot(new EqualTo(key, one)).get(key));
    }

    @Test
    public void testReplaceSinglePlaceholder() {
        // planSql: a = _spm_const_var(1); user value: 42 -> a = 42
        SlotReference a = new SlotReference("a", IntegerType.INSTANCE);
        Expression planExpr = new EqualTo(a, new NereidsParser().parseExpression("_spm_const_var(1)"));
        Map<Long, Expression> values = Map.of(1L, new IntegerLiteral(42));

        Expression replaced = planExpr.accept(new SPMFrozenTreeReplacer(), values);

        Assertions.assertTrue(replaced instanceof EqualTo);
        Assertions.assertEquals(new IntegerLiteral(42), ((EqualTo) replaced).right());
    }

    @Test
    public void testReplaceInList() {
        // planSql: b IN (_spm_const_list(1, 'INT')); user value: IN (9, 10) -> b IN (9, 10)
        SlotReference b = new SlotReference("b", IntegerType.INSTANCE);
        Expression planExpr = new InPredicate(b,
                List.of(new NereidsParser().parseExpression("_spm_const_list(1, 'INT')")));
        InPredicate userIn = new InPredicate(b, List.of(new IntegerLiteral(9), new IntegerLiteral(10)));
        Map<Long, Expression> values = Map.of(1L, userIn);

        Expression replaced = planExpr.accept(new SPMFrozenTreeReplacer(), values);

        Assertions.assertTrue(replaced instanceof InPredicate);
        InPredicate in = (InPredicate) replaced;
        Assertions.assertEquals(2, in.getOptions().size());
        Assertions.assertEquals(new IntegerLiteral(9), in.getOptions().get(0));
        Assertions.assertEquals(new IntegerLiteral(10), in.getOptions().get(1));
        // The compareExpr keeps the planSql side (b)
        Assertions.assertEquals(b, in.getCompareExpr());
    }

    @Test
    public void testToSpmDigestFullQueryValueIndependent() {
        // bindSqlDigest must be the FULL parameterized SQL (design doc 6.14): SELECT..
        // FROM.. WHERE.. with every literal normalized to "?" (value-independent).
        String sql = "select ca_zip, sum(cs_sales_price) from catalog_sales "
                + "where cs_bill_customer_sk = c_customer_sk and d_year = 2001 "
                + "and substr(ca_zip, 1, 5) in ('85669', '86197') group by ca_zip order by ca_zip limit 100";
        String digest = new NereidsParser().parseSingle(sql).toSpmDigest();

        Assertions.assertTrue(digest.startsWith("SELECT "), "full SQL digest expected: " + digest);
        Assertions.assertTrue(digest.contains("FROM catalog_sales"), digest);
        Assertions.assertTrue(digest.contains("d_year = ?"), "literal must be normalized: " + digest);
        Assertions.assertTrue(digest.contains("SUBSTR(ca_zip, ?, ?)"), digest);
        Assertions.assertFalse(digest.contains("2001"), "digest must not embed values: " + digest);
        Assertions.assertFalse(digest.contains("85669"), "digest must not embed IN-list values: " + digest);

        // value-independent: same structure with different literals -> identical digest
        String digest2 = new NereidsParser().parseSingle(
                "select ca_zip, sum(cs_sales_price) from catalog_sales "
                        + "where cs_bill_customer_sk = c_customer_sk and d_year = 1999 "
                        + "and substr(ca_zip, 1, 5) in ('11111') group by ca_zip order by ca_zip limit 10")
                .toSpmDigest();
        Assertions.assertEquals(digest, digest2,
                "structurally identical queries must share the SPM digest");
    }

    @Test
    public void testToSpmDigestWhitespaceInsensitive() {
        // The digest is rendered from the PARSED plan tree, never from the SQL text:
        // spaces / newlines / TABs / carriage returns are lexical separators consumed
        // by the parser and can never reach the digest, so a query differing only in
        // whitespace still produces the same digest / hash and matches the baseline.
        String canonical = "select k1, k2, sum(v) from ws_t "
                + "where k1 = 1 and k2 = 2 group by k1, k2 order by k1, k2";
        String spaced = "SELECT\n\tk1,\tk2,\n  SUM(v)\nFROM\t ws_t\n"
                + "WHERE\tk1\t=\t1\n   AND k2\t\t=   2\nGROUP BY\n k1,k2\n"
                + "ORDER BY\n k1 ,\tk2";
        String withComments = "select k1, k2, sum(v) /* agg */ from ws_t "
                + "where k1 = 1 -- first key\n and k2 = 2 group by k1, k2 "
                + "order by k1, k2";

        String d1 = new NereidsParser().parseSingle(canonical).toSpmDigest();
        String d2 = new NereidsParser().parseSingle(spaced).toSpmDigest();
        String d3 = new NereidsParser().parseSingle(withComments).toSpmDigest();
        Assertions.assertEquals(d1, d2,
                "whitespace-only differences must not change the SPM digest");
        Assertions.assertEquals(d1, d3,
                "comments must not change the SPM digest");
        // the Level 1 bucket key is derived from the digest -> identical too
        Assertions.assertEquals(SPMUtils.hashOf(d1), SPMUtils.hashOf(d2));
    }

    @Test
    public void testDigestValueIndependentInsideUnboundFunction() {
        // query15 scenario: substr(ca_zip, 1, 5) IN ('85669', '86197'). The function
        // arguments 1 and 5 are literals parameterized into _spm_const_var; the digest
        // must render them as the id-only placeholder (value-independent) instead of
        // leaking the embedded values via the toSql() fallback.
        SlotReference zip = new SlotReference("ca_zip", StringType.INSTANCE);
        Expression substr = new UnboundFunction("substr",
                List.of(zip, new IntegerLiteral(1), new IntegerLiteral(5)));
        Expression bind = new InPredicate(substr,
                List.of(new StringLiteral("85669"), new StringLiteral("86197")));

        Expression parameterized = new TestSPMPlaceholderBuilder()
                .parameterizeExpressions(List.of(bind)).get(0);
        String digest = SpmTreeTestAccess.digest(parameterized);

        Assertions.assertTrue(
                digest.contains("substr(ca_zip, _spm_const_var(1), _spm_const_var(2))"),
                "digest must keep function-argument placeholders value-independent: " + digest);
        Assertions.assertTrue(digest.contains("_spm_const_list(3, 'TEXT')"),
                "digest must keep the IN-list placeholder size-independent: " + digest);
        Assertions.assertFalse(digest.contains("_spm_const_var(1, "),
                "digest must not embed the captured values: " + digest);
    }

    @Test
    public void testReplaceInListReplacesCompareExprPlaceholders() {
        // Regression for the query15 unbound-placeholder bug: an IN list placeholder
        // whose compareExpr itself contains placeholders, e.g.
        //   substr(ca_zip, _spm_const_var(1), _spm_const_var(2)) IN (_spm_const_list(3, 'STRING'))
        // The replacer used to keep the compareExpr untouched, leaking _spm_const_var(1)
        // and _spm_const_var(2) into the rewritten query.
        SlotReference a = new SlotReference("a", IntegerType.INSTANCE);
        Expression compare = new Add(a, new NereidsParser().parseExpression("_spm_const_var(1)"));
        Expression planExpr = new InPredicate(compare,
                List.of(new NereidsParser().parseExpression("_spm_const_list(2, 'STRING')")));
        InPredicate userIn = new InPredicate(new Add(a, new IntegerLiteral(5)),
                List.of(new StringLiteral("p"), new StringLiteral("q")));
        Map<Long, Expression> values = Map.of(
                1L, new IntegerLiteral(5),
                2L, userIn);

        Expression replaced = planExpr.accept(new SPMFrozenTreeReplacer(), values);

        Assertions.assertTrue(replaced instanceof InPredicate);
        InPredicate in = (InPredicate) replaced;
        // The compareExpr placeholder is replaced: (a + 5), not (a + _spm_const_var(1))
        Assertions.assertEquals(new Add(a, new IntegerLiteral(5)), in.getCompareExpr());
        // The IN list is replaced with the user values
        Assertions.assertEquals(2, in.getOptions().size());
        Assertions.assertEquals(new StringLiteral("p"), in.getOptions().get(0));
        Assertions.assertEquals(new StringLiteral("q"), in.getOptions().get(1));
        // No placeholder may remain in the rewritten expression
        Assertions.assertFalse(containsPlaceholder(in));
    }

    // ==================== whole-tree subquery parameterization ====================

    @Test
    public void testParameterizeSubqueryConstant() throws Exception {
        // WHERE a = 100 AND t1.c IN (SELECT t2.c FROM t2 WHERE t2.b = 1)
        // the constant 1 inside the IN-subquery must be parameterized too:
        //   ... t2.b = _spm_const_var(2, 1)
        LogicalPlan bindPlan = parse(
                "SELECT * FROM t1 WHERE a = 100 "
                        + "AND t1.c IN (SELECT t2.c FROM t2 WHERE t2.b = 1)");
        TestSPMPlaceholderBuilder builder = new TestSPMPlaceholderBuilder();
        LogicalPlan parameterized = SPMPlanTreeSupport.transform(
                bindPlan, expr -> expr.accept(builder, null));

        // a = 100 -> id 1 (top-level), the subquery constant 1 -> id 2
        Assertions.assertEquals(2, builder.getPlaceholderExprs().size());
        String treeSql = allExprSqls(parameterized);
        Assertions.assertTrue(treeSql.contains("_spm_const_var(1, 100)"), treeSql);
        Assertions.assertTrue(treeSql.contains("_spm_const_var(2, 1)"),
                "the subquery constant must be parameterized: " + treeSql);
    }

    @Test
    public void testMatchSubqueryConstantExtractsValue() throws Exception {
        String bindSql = "SELECT * FROM t1 WHERE a = 100 "
                + "AND t1.c IN (SELECT t2.c FROM t2 WHERE t2.b = 1)";
        LogicalPlan parameterized = SPMPlanTreeSupport.transform(
                parse(bindSql), expr -> expr.accept(new TestSPMPlaceholderBuilder(), null));
        LogicalPlan userPlan = parse("SELECT * FROM t1 WHERE a = 42 "
                + "AND t1.c IN (SELECT t2.c FROM t2 WHERE t2.b = 2)");

        Map<Long, Expression> values = new HashMap<>();
        boolean matched = SPMPlanTreeSupport.check(parameterized, userPlan, values);
        Assertions.assertTrue(matched);
        // both the top-level (a) and the subquery (b) values are extracted (the parsed
        // literals may be TinyInt/Byte; compare numerically)
        Assertions.assertEquals(42,
                ((Number) ((org.apache.doris.nereids.trees.expressions.literal.Literal)
                        values.get(1L)).getValue()).intValue());
        Assertions.assertEquals(2,
                ((Number) ((org.apache.doris.nereids.trees.expressions.literal.Literal)
                        values.get(2L)).getValue()).intValue());
    }

    @Test
    public void testReplaceSubqueryConstant() throws Exception {
        String bindSql = "SELECT * FROM t1 WHERE a = 100 "
                + "AND t1.c IN (SELECT t2.c FROM t2 WHERE t2.b = 1)";
        LogicalPlan parameterized = parse(bindSql.replace("100", "_spm_const_var(1)")
                .replace("b = 1", "b = _spm_const_var(2)"));

        // user values: a = 42, b = 2
        Map<Long, Expression> values = new HashMap<>();
        values.put(1L, new IntegerLiteral(42));
        values.put(2L, new IntegerLiteral(2));
        LogicalPlan replaced = SPMPlanTreeSupport.transform(
                parameterized, expr -> expr.accept(new SPMFrozenTreeReplacer(), values));

        // both the top-level and the subquery constants are substituted, no placeholder
        // may remain anywhere in the tree
        Assertions.assertFalse(SPMPlanTreeSupport.containsPlaceholder(replaced),
                "no placeholder may remain: " + allExprSqls(replaced));
        String treeSql = allExprSqls(replaced);
        Assertions.assertTrue(treeSql.contains("= 42"), treeSql);
        Assertions.assertTrue(treeSql.contains("= 2"), treeSql);
    }

    private static LogicalPlan parse(String sql) {
        return (LogicalPlan) new NereidsParser().parseSingle(sql);
    }

    /** Concatenates the SQL text of every expression of the tree (for assertions). */
    private static String allExprSqls(LogicalPlan plan) {
        StringBuilder sb = new StringBuilder();
        collectExprSqls(plan, sb);
        return sb.toString();
    }

    private static void collectExprSqls(org.apache.doris.nereids.trees.plans.Plan plan, StringBuilder sb) {
        for (Expression expr : plan.getExpressions()) {
            sb.append(expr.toSql()).append('\n');
            collectSubqueryPlanExprSqls(expr, sb);
        }
        for (org.apache.doris.nereids.trees.plans.Plan child : plan.children()) {
            collectExprSqls(child, sb);
        }
    }

    /** Recurses into every subquery plan reachable from an expression tree. */
    private static void collectSubqueryPlanExprSqls(Expression expr, StringBuilder sb) {
        if (expr instanceof InSubquery || expr instanceof org.apache.doris.nereids.trees.expressions.SubqueryExpr) {
            collectExprSqls(((org.apache.doris.nereids.trees.expressions.SubqueryExpr) expr)
                    .getQueryPlan(), sb);
        }
        for (Expression child : expr.children()) {
            collectSubqueryPlanExprSqls(child, sb);
        }
    }

    // ==================== GROUP BY mirror (ORDER BY / HAVING) + LIKE ESCAPE ====================

    @Test
    public void testOrderByKeyReusesGroupByPlaceholderIds() {
        // GROUP BY substr(s, 1, 2) ORDER BY substr(s, 1, 2): independently parameterizing
        // the two copies (each occurrence is its own expression root) left them
        // structurally different, and the analyzer's ONLY_FULL_GROUP_BY check rejected
        // the parameterized tree ("SORT expression 's' must appear in the GROUP BY
        // clause") - every CREATE of such a query (tpcds q62) fell back to the raw
        // planSql. The ORDER BY copy must reuse the GROUP BY expression object (ids).
        LogicalPlan plan = new NereidsParser().parseSingle(
                "SELECT substr(s, 1, 2), count(*) FROM t GROUP BY substr(s, 1, 2)"
                        + " ORDER BY substr(s, 1, 2)");
        TestSPMPlaceholderBuilder builder = new TestSPMPlaceholderBuilder();
        LogicalPlan parameterized = SPMPlanTreeSupport.transform(plan, builder);

        LogicalSort<?> sort = (LogicalSort<?>) findNode(parameterized, LogicalSort.class);
        Assertions.assertNotNull(sort, "parameterized tree keeps the sort: " + parameterized);
        LogicalAggregate<?> aggregate = (LogicalAggregate<?>) findNode(sort.child(),
                LogicalAggregate.class);
        Assertions.assertNotNull(aggregate);
        Assertions.assertEquals(1, sort.getOrderKeys().size());
        Assertions.assertSame(aggregate.getGroupByExpressions().get(0),
                sort.getOrderKeys().get(0).getExpr(),
                "the ORDER BY copy must reuse the GROUP BY expression object (same ids)");
        // the two literals of the group-by substr are the ONLY placeholders: the mirrored
        // ORDER BY copy must not allocate ids of its own
        Assertions.assertEquals(2, builder.getPlaceholderExprs().size());
    }

    @Test
    public void testHavingConjunctReusesGroupByPlaceholderIds() {
        // "HAVING substr(s, 1, 2) = 'ab'": the NESTED substr must reuse the group-by copy,
        // or the analyzer resolves the conjunct down to the bare slot s and rejects the
        // parameterized tree under ONLY_FULL_GROUP_BY (the same failure class as ORDER BY).
        LogicalPlan plan = new NereidsParser().parseSingle(
                "SELECT substr(s, 1, 2), count(*) FROM t GROUP BY substr(s, 1, 2)"
                        + " HAVING substr(s, 1, 2) = 'ab'");
        TestSPMPlaceholderBuilder builder = new TestSPMPlaceholderBuilder();
        LogicalPlan parameterized = SPMPlanTreeSupport.transform(plan, builder);

        LogicalHaving<?> having = (LogicalHaving<?>) findNode(parameterized, LogicalHaving.class);
        Assertions.assertNotNull(having, "parameterized tree keeps the having: " + parameterized);
        LogicalAggregate<?> aggregate = (LogicalAggregate<?>) findNode(having.child(),
                LogicalAggregate.class);
        Assertions.assertNotNull(aggregate);
        Expression conjunct = having.getConjuncts().iterator().next();
        Assertions.assertTrue(conjunct instanceof EqualTo, "conjunct: " + conjunct);
        Assertions.assertSame(aggregate.getGroupByExpressions().get(0),
                ((EqualTo) conjunct).left(),
                "the HAVING copy must reuse the GROUP BY expression object (same ids)");
        // the HAVING literal 'ab' is parameterized as usual (the mirror only covers the
        // group-by copy)
        Assertions.assertTrue(((EqualTo) conjunct).right() instanceof SpmConstVar);
        Assertions.assertEquals(3, builder.getPlaceholderExprs().size());
    }

    @Test
    public void testLikeEscapeUsesIndependentMarker() {
        LogicalPlan plan = new NereidsParser().parseSingle(
                "SELECT k FROM t WHERE s LIKE '%a%' ESCAPE '!'");
        TestSPMPlaceholderBuilder builder = new TestSPMPlaceholderBuilder();
        LogicalPlan parameterized = SPMPlanTreeSupport.transform(plan, builder);

        LogicalFilter<?> filter = (LogicalFilter<?>) findNode(parameterized, LogicalFilter.class);
        Assertions.assertNotNull(filter);
        Expression conjunct = filter.getConjuncts().iterator().next();
        Assertions.assertTrue(conjunct instanceof Like, "conjunct: " + conjunct);
        Like like = (Like) conjunct;
        Assertions.assertTrue(like.child(1) instanceof SpmConstVar,
                "the LIKE pattern is parameterized: " + like);
        SpmConstVar escape = Assertions.assertInstanceOf(SpmConstVar.class, like.child(2));
        Assertions.assertNotEquals(((SpmConstVar) like.child(1)).getId(), escape.getId());
        Assertions.assertEquals("'!'", escape.getValue().toSql());
        Assertions.assertEquals(2, builder.getPlaceholderExprs().size());
    }

    private static org.apache.doris.nereids.trees.plans.Plan findNode(
            org.apache.doris.nereids.trees.plans.Plan root, Class<?> type) {
        if (type.isInstance(root)) {
            return root;
        }
        for (org.apache.doris.nereids.trees.plans.Plan child : root.children()) {
            org.apache.doris.nereids.trees.plans.Plan found = findNode(child, type);
            if (found != null) {
                return found;
            }
        }
        return null;
    }

    private static boolean containsPlaceholder(Expression expr) {
        if (expr instanceof SpmConstVar || expr instanceof SpmConstList) {
            return true;
        }
        for (Expression child : expr.children()) {
            if (containsPlaceholder(child)) {
                return true;
            }
        }
        return false;
    }

    @Test
    public void testDerivedAliasUsedByParentMustKeepItsBinding() {
        NereidsParser parser = new NereidsParser();
        String captured = "SELECT k + 1 FROM t ORDER BY `k + 1` LIMIT 1";
        String caller = "SELECT k + 2 FROM t ORDER BY `k + 1` LIMIT 1";
        LogicalPlan bind = SPMPlanTreeSupport.transform(parser.parseSingle(captured), new TestSPMPlaceholderBuilder());
        Assertions.assertTrue(SPMPlanTreeSupport.check(bind, parser.parseSingle(captured), new HashMap<>()));
        Assertions.assertFalse(SPMPlanTreeSupport.check(bind, parser.parseSingle(caller), new HashMap<>()));

        // A plain display-name variant, even with ORDER BY on a different key, remains eligible.
        String display = "SELECT k + 1 FROM t ORDER BY k LIMIT 1";
        LogicalPlan displayBind = SPMPlanTreeSupport.transform(parser.parseSingle(display),
                new TestSPMPlaceholderBuilder());
        Assertions.assertTrue(SPMPlanTreeSupport.check(displayBind, parser.parseSingle(display.replace("k + 1",
                "k + 2")), new HashMap<>()));

        String qualified = "SELECT k + 1 FROM t a ORDER BY a.`k + 1` LIMIT 1";
        LogicalPlan qualifiedBind = SPMPlanTreeSupport.transform(parser.parseSingle(qualified),
                new TestSPMPlaceholderBuilder());
        Assertions.assertTrue(SPMPlanTreeSupport.check(qualifiedBind,
                parser.parseSingle(qualified.replace("SELECT k + 1", "SELECT k + 2")), new HashMap<>()));

        String nested = "SELECT s.`k + 1` FROM (SELECT k + 1 FROM t) s";
        LogicalPlan nestedBind = SPMPlanTreeSupport.transform(parser.parseSingle(nested),
                new TestSPMPlaceholderBuilder());
        Assertions.assertFalse(SPMPlanTreeSupport.check(nestedBind,
                parser.parseSingle("SELECT s.`k + 1` FROM (SELECT k + 2 FROM t) s"), new HashMap<>()));
        String joined = "SELECT s.`k + 1` FROM (SELECT k + 1 FROM t) s JOIN u ON s.`k + 1` = u.k";
        LogicalPlan joinedBind = SPMPlanTreeSupport.transform(parser.parseSingle(joined),
                new TestSPMPlaceholderBuilder());
        Assertions.assertFalse(SPMPlanTreeSupport.check(joinedBind,
                parser.parseSingle(joined.replace("SELECT k + 1 FROM t", "SELECT k + 2 FROM t")),
                new HashMap<>()));
        // The logical alias node supports positional names (also used for CTE outputs);
        // the ordinary FROM alias-list syntax is not implemented by the parser.
        LogicalPlan positional = new LogicalProject<>(List.of(new UnboundSlot(List.of("s", "k + 1"))),
                new LogicalSubQueryAlias<>("s", Optional.of(List.of("k + 1")),
                        parser.parseSingle("SELECT k + 1 FROM t")));
        LogicalPlan positionalCaller = new LogicalProject<>(List.of(new UnboundSlot(List.of("s", "k + 1"))),
                new LogicalSubQueryAlias<>("s", Optional.of(List.of("k + 1")),
                        parser.parseSingle("SELECT k + 2 FROM t")));
        LogicalPlan positionalBind = SPMPlanTreeSupport.transform(positional, new TestSPMPlaceholderBuilder());
        Assertions.assertTrue(SPMPlanTreeSupport.check(positionalBind, positionalCaller, new HashMap<>()));
    }

}
