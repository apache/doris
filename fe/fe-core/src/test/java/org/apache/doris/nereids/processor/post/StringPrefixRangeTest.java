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

package org.apache.doris.nereids.processor.post;

import org.apache.doris.catalog.AggregateType;
import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.Index;
import org.apache.doris.catalog.KeysType;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.catalog.OlapTableWrapper;
import org.apache.doris.catalog.ScalarType;
import org.apache.doris.catalog.Type;
import org.apache.doris.catalog.info.IndexType;
import org.apache.doris.nereids.trees.expressions.EqualTo;
import org.apache.doris.nereids.trees.expressions.ExprId;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.GreaterThanEqual;
import org.apache.doris.nereids.trees.expressions.InPredicate;
import org.apache.doris.nereids.trees.expressions.LessThan;
import org.apache.doris.nereids.trees.expressions.Like;
import org.apache.doris.nereids.trees.expressions.Not;
import org.apache.doris.nereids.trees.expressions.SlotReference;
import org.apache.doris.nereids.trees.expressions.functions.scalar.StartsWith;
import org.apache.doris.nereids.trees.expressions.literal.IntegerLiteral;
import org.apache.doris.nereids.trees.expressions.literal.NullLiteral;
import org.apache.doris.nereids.trees.expressions.literal.VarcharLiteral;
import org.apache.doris.nereids.trees.plans.physical.PhysicalOlapScan;
import org.apache.doris.nereids.util.ExpressionUtils;
import org.apache.doris.thrift.TStorageType;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.util.List;

class StringPrefixRangeTest {
    private final OlapTable table = Mockito.mock(OlapTable.class);
    private final PhysicalOlapScan scan = Mockito.mock(PhysicalOlapScan.class);
    private final Column key = new Column("k", ScalarType.createVarcharType(256), true, AggregateType.NONE, "", "");
    private final SlotReference slot = SlotReference.fromColumn(new ExprId(1), table, key, ImmutableList.of());

    @BeforeEach
    void setup() {
        Mockito.when(scan.getTable()).thenReturn(table);
        Mockito.when(scan.getSelectedIndexId()).thenReturn(7L);
        Mockito.when(table.getSchemaByIndexId(7L, true)).thenReturn(ImmutableList.of(key));
    }

    private void check(Expression predicate, String lower, String upper, boolean residual, Expression... preceding) {
        Expression rewritten = StringPrefixRange.rewrite(predicate, scan, ImmutableSet.copyOf(preceding));
        List<Expression> bounds = ExpressionUtils.extractConjunction(rewritten);
        Assertions.assertEquals(residual, bounds.contains(predicate), rewritten::toSql);
        Assertions.assertEquals((residual ? 1 : 0) + (upper == null ? 1 : 2), bounds.size(), rewritten::toSql);
        Expression ge = bounds.get(residual ? 1 : 0);
        Assertions.assertInstanceOf(GreaterThanEqual.class, ge);
        Assertions.assertTrue(ge.isInferred());
        Assertions.assertEquals(predicate.child(0), ge.child(0));
        Assertions.assertEquals(new VarcharLiteral(lower), ge.child(1));
        if (upper != null) {
            Expression lt = bounds.get(bounds.size() - 1);
            Assertions.assertInstanceOf(LessThan.class, lt);
            Assertions.assertTrue(lt.isInferred());
            Assertions.assertEquals(predicate.child(0), lt.child(0));
            Assertions.assertEquals(new VarcharLiteral(upper), lt.child(1));
        }
    }

    @Test
    void distinguishNecessaryAndEquivalentRanges() {
        check(new Like(slot, new VarcharLiteral("abc%%%")), "abc", "abd", false);
        // starts_with retains the residual predicate to preserve pre-index segment ZoneMap pruning.
        check(new StartsWith(slot, new VarcharLiteral("a%_")), "a%_", "a%" + (char) 96, true);
        check(new Like(slot, new VarcharLiteral("abc%tail")), "abc", "abd", true);
        check(new Like(slot, new VarcharLiteral("ab_")), "ab", "ac", true);
        check(new Like(slot, new VarcharLiteral("é%")), "é", "ê", false);
        check(new Like(slot, new VarcharLiteral("ÿ%")), "ÿ", null, true);
        check(new StartsWith(slot, new VarcharLiteral("a\u007f")), "a\u007f", null, true);
        String prefix = "a".repeat(127);
        check(new StartsWith(slot, new VarcharLiteral(prefix + "é")), prefix, "a".repeat(126) + "b", true);
        check(new Like(slot, new VarcharLiteral(prefix + "b%")), prefix + "b", prefix + "c", false);
        check(new Like(slot, new VarcharLiteral(prefix + "bc%")), prefix + "b", prefix + "c", true);
    }

    @Test
    void skipUnsupportedShapes() {
        for (Expression predicate : ImmutableList.of(
                new Like(slot, new VarcharLiteral("abc%"), new VarcharLiteral("\\")),
                new Like(slot, new VarcharLiteral("a\\%b%")),
                new Like(slot, new VarcharLiteral("_x")),
                new Like(slot, new VarcharLiteral("%tail")),
                new Like(slot, new VarcharLiteral("literal")),
                new Like(slot, slot), new Like(slot, new NullLiteral()),
                new Not(new Like(slot, new VarcharLiteral("abc%"))),
                new StartsWith(slot, new VarcharLiteral("")),
                new StartsWith(slot, new VarcharLiteral("ab\0c")))) {
            Assertions.assertSame(predicate, StringPrefixRange.rewrite(predicate, scan, ImmutableSet.of()));
        }
    }

    @Test
    void respectPhysicalKeyLayout() {
        Expression like = new Like(slot, new VarcharLiteral("ab%"));
        Column tenant = new Column("tenant", Type.INT, true, AggregateType.NONE, "0", "");
        SlotReference leading = SlotReference.fromColumn(new ExprId(2), table, tenant, ImmutableList.of());
        Mockito.when(table.getSchemaByIndexId(7L, true)).thenReturn(ImmutableList.of(tenant, key));
        Assertions.assertSame(like, StringPrefixRange.rewrite(like, scan, ImmutableSet.of()));
        check(like, "ab", "ac", false, new EqualTo(leading, new IntegerLiteral(2)));
        check(like, "ab", "ac", false, new InPredicate(leading, ImmutableList.of(new IntegerLiteral(1),
                new IntegerLiteral(3))));
        Column c = new Column("c", ScalarType.createCharType(8), true, AggregateType.NONE, "", "");
        SlotReference fixed = SlotReference.fromColumn(new ExprId(3), table, c, ImmutableList.of());
        Mockito.when(table.getSchemaByIndexId(7L, true)).thenReturn(ImmutableList.of(c, key));
        check(new Like(fixed, new VarcharLiteral("ab%")), "ab", "ac", true);
        Assertions.assertSame(like, StringPrefixRange.rewrite(like, scan,
                ImmutableSet.of(new EqualTo(fixed, new VarcharLiteral("a")))));
    }

    private OlapTable indexedTable(Index... indexes) {
        OlapTable indexed = new OlapTable(1L, "t", ImmutableList.of(key), KeysType.DUP_KEYS, null, null);
        indexed.setBaseIndexId(7L);
        indexed.setIndexMeta(7L, "t", ImmutableList.of(key), 1, 1, (short) 1, TStorageType.COLUMN,
                KeysType.DUP_KEYS);
        indexed.setIndexes(ImmutableList.copyOf(indexes));
        return indexed;
    }

    private Index parserIndex() {
        return new Index(8L, "ordinary", ImmutableList.of("k"), IndexType.INVERTED,
                ImmutableMap.of("parser", "english"), "");
    }

    private Index analyzerIndex() {
        return new Index(9L, "custom", ImmutableList.of("k"), IndexType.INVERTED,
                ImmutableMap.of("analyzer", "custom_gram"), "");
    }

    @Test
    void keepLikeWithoutResolvingAnalyzerPolicy() {
        OlapTable indexed = indexedTable(parserIndex(), analyzerIndex());
        Mockito.when(scan.getTable()).thenReturn(indexed);
        try (MockedStatic<Env> env = Mockito.mockStatic(Env.class)) {
            env.when(Env::getCurrentEnv).thenThrow(new AssertionError("Prefix pruning must not resolve policies"));
            check(new Like(slot, new VarcharLiteral("needle%")), "needle", "needlf", true);
            check(new StartsWith(slot, new VarcharLiteral("needle")), "needle", "needlf", true);
        }
    }

    @Test
    void keepLikeForSnapshotWithNoLocalIndexes() {
        OlapTableWrapper snapshot = new OlapTableWrapper(indexedTable(analyzerIndex()), ImmutableMap.of());
        Mockito.when(scan.getTable()).thenReturn(snapshot);
        check(new Like(slot, new VarcharLiteral("needle%")), "needle", "needlf", true);
    }

    @Test
    void dropExactLikeForParserOnlyIndexAndItsSnapshot() {
        OlapTable indexed = indexedTable(parserIndex());
        Mockito.when(scan.getTable()).thenReturn(indexed);
        check(new Like(slot, new VarcharLiteral("ab%")), "ab", "ac", false);
        OlapTableWrapper snapshot = new OlapTableWrapper(indexed, ImmutableMap.of());
        Mockito.when(scan.getTable()).thenReturn(snapshot);
        check(new Like(slot, new VarcharLiteral("ab%")), "ab", "ac", false);
    }

    @Test
    void preserveIndexChecksAndSkipUnorderedLayouts() {
        Expression like = new Like(slot, new VarcharLiteral("ab%"));
        Mockito.when(table.hasIndexOfType(IndexType.NGRAM_BF)).thenReturn(true);
        check(like, "ab", "ac", true);
        Mockito.when(table.isUniqKeyMergeOnWrite()).thenReturn(true);
        check(new StartsWith(slot, new VarcharLiteral("ab")), "ab", "ac", true);
        Mockito.when(table.isUniqKeyMergeOnWriteWithClusterKeys()).thenReturn(true);
        Assertions.assertSame(like, StringPrefixRange.rewrite(like, scan, ImmutableSet.of()));
        Mockito.when(table.isUniqKeyMergeOnWriteWithClusterKeys()).thenReturn(false);
        Mockito.when(table.isZOrderSort()).thenReturn(true);
        Assertions.assertSame(like, StringPrefixRange.rewrite(like, scan, ImmutableSet.of()));
    }
}
